"""Observe every published revision across mixed-folder and split-file placement."""

import copy
import os
import shutil
import sys
import tempfile
import time
from pathlib import Path

import pytest

from controller import Controller
from controller.startup_resume import StartupRecovery
from controller.model_builder import ModelBuilder
from controller.model_query import render_model_records
from controller.staging_leaf_proof import verified_child_handoff
from lftp import LftpJobStatus
from model import ModelFile, VersionOnlyModelListener
from system import SystemFile
from tests.unittests.test_controller.test_independent_download_updates import _submit
from tests.unittests.test_controller.test_scan.test_partial_coverage import _controller, _denied


def _observe(owner, key):
    model = owner._Controller__model
    model.start_download_snapshots()
    versions = []

    class Reader(VersionOnlyModelListener):
        def model_version_published(self, scope_version, version, pair, file_id):
            if pair == "one" and file_id == key:
                snapshot = model.downloads
                versions.append((version, snapshot.version, snapshot.lookup(pair, key)))

    model.add_listener(Reader())
    return versions


def _record(owner, key):
    row, = owner.get_model_root_updates("one", [key])["records"]
    return row


def _assert_terminal_versions(versions, children, size, local_only=0):
    assert all(version == published and entry is not None for version, published, entry in versions)
    records = [entry.record() for _, _, entry in versions]
    render_model_records({"records": records})
    first = next(i for i, current in enumerate(records) if current["view"]["status"] == "moving")
    assert records[-1]["view"]["status"] == "downloaded"
    for current in records[first:]:
        assert current["view"]["status"] in ("moving", "downloaded")
        assert current["child_count"] == children and current["complete_local_coverage"]
        assert current["local_size"] == current["view"]["transferred"] == size + local_only
        assert current["transferred_size"] == size and current["view"]["percent"] == 100


def _queue(owner, scan, key, name, size, transferred):
    backend = owner._Controller__lftp
    scan()
    assert not owner.scans.reconciled("one")
    queued = _submit(owner, Controller.Command.Action.QUEUE, key)
    for _ in range(3):
        owner.process()
        if queued:
            break
        scan()
    assert queued == ["ok"] and backend.queue.call_count == 1
    running = LftpJobStatus(1, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, name, "")
    running.path_pair_id = "one"
    running.total_transfer_state = LftpJobStatus.TransferState(
        transferred, size, round(100 * transferred / size), 1, 1,
    )
    backend.status.return_value = [running]
    owner._lftp_status.next_poll_at = None
    owner.process()
    assert _record(owner, key)["state"] == "downloading"


def _retire(owner):
    owner._Controller__lftp.status.return_value = []
    owner._lftp_status.next_poll_at = None
    owner.process()


def _drive(owner, predicate):
    deadline = time.monotonic() + 5
    while not predicate() and time.monotonic() < deadline:
        owner.process()
        time.sleep(0.005)
    assert predicate()


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Linux placement")
@pytest.mark.parametrize("event", ["unchanged", "new_stage", "missing", "missing_small", "short", "remote_replaced", "final_replaced"])
def test_mixed_folder_terminal_scan_handoff(tmp_path, event):
    with _controller(tmp_path, tmp_path / "final") as (owner, scan):
        final = tmp_path / "final" / "one"
        owner._Controller__explicit_staging_path_configured = True
        stage = tmp_path / "one" / "stage"
        remote = tmp_path / "one" / "remote"
        for root in ((final, remote) if event == "new_stage" else (final, stage, remote)):
            (root / "mixed").mkdir()
        for index in range(85):
            (final / "mixed" / f"local-{index}").write_bytes(b"x" * 28)
        relative = "mixed/new.zip"
        payload = remote / relative
        # Local-only siblings can outweigh the whole missing download.
        size = 1190 if event == "missing_small" else 134217846
        removed = event in ("missing", "missing_small")
        with payload.open("wb") as stream:
            stream.truncate(size)
        os.utime(payload, ns=(1_700_000_000_000_000_000,) * 2)
        # A newer Remote folder normally causes Active to supersede Local.
        os.utime(final / "mixed", ns=(1_600_000_000_000_000_000,) * 2)
        key = ModelFile.build_file_id("mixed", "one")
        builder = owner._Controller__model_builder
        versions = _observe(owner, key)
        with _denied(final / "unrelated"):
            _queue(owner, scan, key, "mixed", payload.stat().st_size, 100204575 if event == "new_stage" else 8)
            if event == "new_stage":
                (stage / "mixed").mkdir()
            shutil.copy2(payload, stage / relative)
            _retire(owner)
            if event == "new_stage":
                # Final still shows the 85 existing siblings. The mirror has
                # already left a full payload in the newly created Stage.
                for _ in range(2):
                    builder.request_rebuild()
                    owner._lftp_status.next_poll_at = None
                    owner.process()
                records = [entry.record() for _, _, entry in versions]
                render_model_records({"records": records})
                first = next(i for i, row in enumerate(records) if row["state"] == "downloading")
                assert {r["view"]["status"] for r in records[first:]} == {"downloading"}
                assert records[-1]["transferred_size"] == 100204575
                assert not records[-1]["complete_local_coverage"] and not (final / relative).exists()
            # Adopt the mixed Local tree before Active observes the rename.
            owner._Controller__local_scan_process.run_loop()
            _drive(owner, lambda: not (stage / relative).exists())
            assert (final / relative).stat().st_size == size
            assert _record(owner, key)["view"]["status"] == "moving"
            local = builder.get_local_source_root(key)
            assert local.size == size + 2380
            owner._Controller__active_scan_process.run_loop()
            owner.process()
            # Presentation must never authorize a second physical move.
            assert builder.get_local_source_root(key) is local
            assert not builder.has_complete_local_coverage(key)
            assert _record(owner, key)["view"]["status"] == "moving"
            child = ModelFile.build_file_id(relative, "one")
            _drive(owner, lambda: child in owner._final_moves.published)
            # Publication precedes asynchronous journal settlement. The next
            # scan must start after that exact handoff, even on a busy host.
            _drive(owner, lambda: owner._Controller__native_children.find(child) is None)
            assert _record(owner, key)["view"]["status"] == "moving"
            progress = owner._Controller__pending_completion_progress
            if removed:
                assert progress.record(key).counters == (100, payload.stat().st_size)
                (final / relative).unlink()
                # Neither an idle poll nor the empty Stage result proves a
                # loss from Final. Even a denied selected scan must defer it.
                owner._lftp_status.next_poll_at = None
                owner.process()
                assert progress.record(key).counters == (100, payload.stat().st_size)
                with _denied(final / "mixed"):
                    scan()
                    for _ in range(3):
                        owner.process()
                    assert owner.scans.observation("local", "one", relative) is None
                    assert progress.record(key).counters == (100, payload.stat().st_size)
                peer_scan = owner._Controller__local_scan_process
                peer_scan.force_scan("two")
                peer_scan.run_loop()
                owner.process()
                assert owner.scans.observation("local", "one", relative) is None
                assert progress.record(key).counters == (100, payload.stat().st_size)
            elif event == "short":
                (final / relative).write_bytes(b"short")
            elif event in ("remote_replaced", "final_replaced"):
                changed = payload if event == "remote_replaced" else final / relative
                with changed.open("r+b") as stream:
                    stream.write(b"new")
                os.utime(changed, ns=(1_750_000_000_000_000_000,) * 2)
                if event == "remote_replaced":
                    owner._Controller__remote_scan_process.run_loop()
                    _drive(owner, lambda: not _record(owner, key)["complete_local_coverage"])
                    assert not _record(owner, key)["final_move_pending"]
            for _ in range(4):
                scan()
                time.sleep(0.01)
            assert owner._Controller__lftp.queue.call_count == 1
            assert all((final / "mixed" / f"local-{index}").read_bytes() == b"x" * 28 for index in range(85))
            row = _record(owner, key)
            if event not in ("unchanged", "new_stage"):
                assert row["state"] == "default" and not row["complete_local_coverage"]
                assert not row["final_move_pending"] and not row["final_move_active"]
                assert "queue" in row["view"]["actions"]
                if removed:
                    observed = owner.scans.observation("local", "one", relative)
                    assert observed is not None and observed.state == "absent"
                    assert not (final / relative).exists() and not (stage / relative).exists()
                    assert row["local_size"] == 2380
                    assert row["view"]["transferred"] == 2380
                    assert row["transferred_size"] == 0
                    assert row["view"]["percent"] == (67 if event == "missing_small" else 0)
                    assert progress.record(key).counters is None
                    assert progress.record(key).invalidated
                else:
                    child_row = next(file for file in owner._Controller__model.get_file(key).iter_children()
                                     if file.file_id == child)
                    assert child_row.state == ModelFile.State.DEFAULT and not child_row.final_move_succeeded
                    assert not child_row.complete_local_coverage
                return
            _assert_terminal_versions(versions, 86, 134217846, 2380)


@pytest.mark.skipif(not os.path.isdir("/dev/shm"), reason="requires separate Linux filesystems")
@pytest.mark.parametrize("placed,phase", [("a", "copy"), ("abc", "copy"), ("abc", "scan"), ("abc", "fallback")])
def test_restart_publishes_all_verified_parts_during_child_placement(tmp_path, monkeypatch, placed, phase):
    import errno
    from threading import Event
    from unittest.mock import Mock

    from controller import placement_publication
    from controller.retirement_journal import NativeRenameBinding
    from lftp import Lftp
    from model import Model

    # A same-device share can reject rename and require a verified private copy.
    device = tmp_path if phase == "fallback" else "/dev/shm"
    with tempfile.TemporaryDirectory(dir=device) as output, _controller(tmp_path, Path(output)) as (owner, scan):
        owner._Controller__explicit_staging_path_configured = True
        cfg = owner._Controller__context.config.lftp
        cfg.protocol, cfg.remote_address, cfg.remote_port, cfg.remote_username = "sftp", "test", 22, "test"
        cfg.num_max_connections_per_dir_file = 1
        owner._Controller__context.config.general.exclude_patterns = ""
        backend = owner._Controller__lftp = Mock(spec=Lftp)
        backend.last_status_poll_healthy = True
        backend._status_with_private_census.return_value = ([], True, True)
        backend.status.return_value = []

        final = Path(output) / "one" / "series"
        stage = tmp_path / "one" / "stage" / "series"
        remote = tmp_path / "one" / "remote" / "series"
        for root in (remote, final, stage):
            root.mkdir()
        for name, size in zip("abcd", (1, 3, 5, 7)):
            (remote / name).write_bytes(name.encode() * (size * 4096))
            os.utime(remote / name, ns=(1_700_000_000_000_000_000,) * 2)
        key = ModelFile.build_file_id("series", "one")
        owner._Controller__remote_scan_process.run_loop()
        owner.process()
        saved = owner._Controller__persist.folder_resume_intents
        saved[key] = owner._folder_resume().identity(owner._Controller__model.get_file(key))
        assert saved[key]

        # A fresh model starts with a saved Queue. Only the inventory can
        # establish which bytes are in Final and which are still in Stage.
        owner._Controller__model = Model(saved)
        owner._startup_recovery = StartupRecovery()
        versions = _observe(owner, key)
        for name in "abcd":
            shutil.copy2(remote / name, (final if name in placed else stage) / name)
            if phase != "copy":
                # The transfer engine retains whole seconds on each leaf.
                os.utime(remote / name, ns=(1_700_000_000_382_000_000,) * 2)
        if phase != "copy":
            os.utime(final, ns=(1_699_999_900_000_000_000,) * 2)
            os.utime(stage, ns=(1_699_999_900_000_000_000,) * 2)
        entered, release = Event(), Event()
        if phase == "fallback":
            monkeypatch.setattr(placement_publication, "strict_placement_rename",
                                lambda *_: OSError(errno.EXDEV, "copy required"))
            target, method = NativeRenameBinding, "copy_fallback_current"
        else:
            target, method = placement_publication, "copy_regular_file_to_temporary"
        native = getattr(target, method)

        def hold(*args, **kwargs):
            entered.set()
            assert release.wait(7)
            return native(*args, **kwargs)

        def refresh_stage():
            owner._Controller__active_scanner.set_active_files([("series", "one", "one")])
            owner._Controller__active_scan_process.run_loop()
            owner.process()

        monkeypatch.setattr(target, method, hold)
        with _denied(final.parent / "unrelated"):
            try:
                refresh_stage()
                assert _record(owner, key)["view"]["status"] == "queued"
                scan()
                _drive(owner, entered.is_set)
                if phase != "copy":
                    refresh_stage()
                    owner._Controller__local_scan_process.run_loop()
                    owner.process()
                    assert _record(owner, key)["view"]["status"] == "moving"
                    refresh_stage()
                    scan()
                row = _record(owner, key)
                assert row["view"]["status"] == "moving"
                assert row["view"]["transferred"] == 65536
                assert not row["final_move_succeeded"]
                assert all((stage / name).exists() for name in "abcd" if name not in placed)
            finally:
                release.set()
            for name in "abcd":
                if name not in placed:
                    _drive(owner, lambda: not (stage / name).exists())
                    refresh_stage()
                    scan()
            _drive(owner, lambda: _record(owner, key)["view"]["status"] == "downloaded")
            _assert_terminal_versions(versions, 4, 65536)
            for name in "abcd":
                assert (final / name).read_bytes() == (remote / name).read_bytes()
            assert not backend.queue.called


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Linux placement")
@pytest.mark.parametrize("remaining", [("a", "c", "d"), ("d",)])
def test_split_folder_keeps_renamed_child_during_active_stage_scan(tmp_path, remaining):
    with _controller(tmp_path, tmp_path / "final") as (owner, scan):
        owner._Controller__explicit_staging_path_configured = True
        final = tmp_path / "final" / "one" / "split"
        stage = tmp_path / "one" / "stage" / "split"
        remote = tmp_path / "one" / "remote" / "split"
        for root in (final, stage, remote):
            root.mkdir()
        # One part is already in Final. The first rename removes 7/16 of
        # the full size from Stage, followed by 1/16 and the last 5/16.
        sizes = {"a": 7, "b": 3, "c": 1, "d": 5}
        unit = 64 * 1024
        total = sum(sizes.values()) * unit
        for leaf, size in sizes.items():
            (remote / leaf).write_bytes(leaf.encode() * (size * unit))
            os.utime(remote / leaf, ns=(1_700_000_000_000_000_000,) * 2)
            if leaf not in remaining:
                shutil.copy2(remote / leaf, final / leaf)
        key = ModelFile.build_file_id("split", "one")
        versions = _observe(owner, key)
        with _denied(final.parent / "unrelated"):
            _queue(owner, scan, key, "split", total, total * 63 // 64)
            assert _record(owner, key)["view"]["percent"] == 98
            for name in remaining:
                shutil.copy2(remote / name, stage / name)
            _retire(owner)
            scan()
            for name in remaining:
                _drive(owner, lambda: not (stage / name).exists())
                assert (final / name).read_bytes() == (remote / name).read_bytes()
                owner._Controller__active_scan_process.run_loop()
                owner.process()
                child = ModelFile.build_file_id("split/" + name, "one")
                _drive(owner, lambda: child in owner._final_moves.published)
                for _ in range(3):
                    owner.process()
                assert _record(owner, key)["local_size"] == total
                scan()
                for _ in range(3):
                    owner.process()
            _drive(owner, lambda: _record(owner, key)["view"]["status"] == "downloaded")
            assert owner._Controller__lftp.queue.call_count == 1
            assert not stage.exists() or not list(stage.iterdir())
            _assert_terminal_versions(versions, 4, total)


@pytest.mark.skipif(sys.platform != "linux", reason="requires descriptor-anchored placement")
@pytest.mark.parametrize("already_final,protected", [(False, False), (True, False), (True, True)])
def test_moving_folder_rebuild_counts_confirmed_leaves_after_checkpoint_release(
        tmp_path, monkeypatch, already_final, protected):
    import errno
    from contextlib import ExitStack
    from threading import Event

    from controller import placement_publication
    from model import ActiveProgressOverlay

    with _controller(tmp_path, tmp_path / "final") as (owner, scan):
        owner._Controller__explicit_staging_path_configured = True
        remote = tmp_path / "one" / "remote" / "series"
        stage = tmp_path / "one" / "stage" / "series"
        final = tmp_path / "final" / "one" / "series"
        for root in (remote, stage, final):
            root.mkdir()
        for name, size in zip("abcd", (4096, 12288, 20480, 28672)):
            (remote / name).write_bytes(name.encode() * size)
            os.utime(remote / name, ns=(1_700_000_000_000_000_000,) * 2)
        (tmp_path / "two" / "remote" / "other.bin").write_bytes(b"x" * 100)
        if already_final:
            shutil.copy2(remote / "a", final / "a")
        key = ModelFile.build_file_id("series", "one")
        versions = _observe(owner, key)
        entered, release = Event(), Event()
        native = placement_publication.copy_regular_file_to_temporary

        def hold(*args, **kwargs):
            entered.set()
            assert release.wait(5)
            return native(*args, **kwargs)

        monkeypatch.setattr(placement_publication, "copy_regular_file_to_temporary", hold)
        monkeypatch.setattr(placement_publication, "strict_placement_rename",
                            lambda *_: OSError(errno.EXDEV, "copy required"))
        with ExitStack() as denial:
            denial.enter_context(_denied(final.parent / "unrelated"))
            _queue(owner, scan, key, "series", 65536, 65376)
            if protected:
                # The subsequent complete pair scan commits the partial tree.
                denial.close()
            for name in ("bc" if already_final else "abc"):
                shutil.copy2(remote / name, stage / name)
            partial = 26772 if protected else 7000
            (stage / "d").write_bytes(b"d" * partial)
            sidecar = stage / "d.lftp-pget-status"
            sidecar.write_text(f"size=28672\n0.pos={partial}\n0.limit=28672\n")
            try:
                scan()
                model = owner._Controller__model
                assert model.publish_active_lftp_root_counters(
                    {key: ActiveProgressOverlay(100, 65376, 1, 1)}, {key: (1, "mirror")}, lambda _: True,
                )[1] == "accepted"
                peer = LftpJobStatus(2, LftpJobStatus.Type.GET, LftpJobStatus.State.RUNNING, "other.bin", "")
                peer.path_pair_id = "two"
                peer.total_transfer_state = LftpJobStatus.TransferState(20, 100, 20, 1, 1)
                owner._Controller__lftp.status.return_value = [peer]
                owner._lftp_status.next_poll_at = None
                owner.process()
                _drive(owner, entered.is_set)
                assert _record(owner, key)["view"]["status"] == "moving"
                floor = owner._Controller__pending_completion_progress
                assert floor.record(key).counters == (100, 65376)
                versions.clear()

                if protected:
                    # An in-flight move fences the old partial inventory. The
                    # scan after retirement reads a complete last leaf, never
                    # the checkpoint retained in the pre-move inventory.
                    updater = owner._Controller__updater
                    local = owner._Controller__local_scan_process
                    token = updater.begin_final_move_local_root_invalidation("series", "one", local.generation)
                    assert token is not None
                    before = owner._Controller__model_builder.get_local_source_root(key)
                    assert before.size == 63636
                    sidecar.unlink()
                    shutil.copy2(remote / "d", stage / "d")
                    local.run_loop()
                    try:
                        for _ in range(4):
                            owner._Controller__model_builder.request_rebuild()
                            owner.process()
                        assert owner._Controller__model_builder.get_local_source_root(key) is before
                    finally:
                        updater.finish_final_move_local_root_invalidation("series", "one", token, False)
                    owner._Controller__model_builder.request_rebuild()
                    owner.process()
                    rows = [entry.record() for _, _, entry in versions]
                    render_model_records({"records": rows})
                    assert rows
                    for row in rows:
                        assert row["view"]["status"] == "moving"
                        assert row["view"]["percent"] == 100
                        assert row["transferred_size"] == row["view"]["transferred"] == 65376
                        assert not row["complete_local_coverage"] and not row["final_move_succeeded"]
                    assert floor.record(key).counters == (100, 65376)
                    return

                # The last leaf finishes after Local reads the valid short
                # checkpoint. Neither rounded progress nor disk size can
                # authorize its remaining bytes before another observation.
                owner._Controller__local_scan_process.run_loop()
                sidecar.unlink()
                shutil.copy2(remote / "d", stage / "d")
                for _ in range(5):
                    if not floor.record(key).invalidated:
                        versions.clear()
                    owner._Controller__model_builder.request_rebuild()
                    owner.process()
                assert floor.record(key).invalidated
                assert not model.active_progress_overlay(key)
                rows = [entry.record() for _, _, entry in versions]
                render_model_records({"records": rows})
                assert rows
                for row in rows:
                    assert row["view"]["status"] == "moving"
                    assert not row["complete_local_coverage"] and not row["final_move_succeeded"]
                    assert row["transferred_size"] == row["view"]["transferred"] == 43864
                    assert row["view"]["percent"] == 67
                assert not (final / "d").exists()
                epochs = owner.transfer_lifecycle.epochs
                with monkeypatch.context() as change:
                    change.setitem(epochs, key, epochs.get(key, 0) + 1)
                    assert not owner.placement_continuity.child_active(model.get_file(key))
                    owner._Controller__model_builder.request_rebuild()
                    owner.process()
                    current = _record(owner, key)
                    assert not current["final_move_active"] and not current["final_move_succeeded"]
                    assert (current["transferred_size"] or 0) <= (4096 if already_final else 0)
            finally:
                release.set()


@pytest.mark.skipif(not os.path.isdir("/dev/shm"), reason="requires separate Linux filesystems")
@pytest.mark.parametrize("last_in_final", [False, True])
@pytest.mark.parametrize("fallback", [False, True])
@pytest.mark.parametrize("rescan_remote", [False, True])
def test_folder_tracks_held_child_copy_after_retirement(tmp_path, monkeypatch, last_in_final, fallback, rescan_remote):
    from threading import Event
    from controller import placement_publication

    if fallback:
        import errno
        monkeypatch.setattr(placement_publication, "strict_placement_rename",
                            lambda *_: OSError(errno.EXDEV, "copy required"))
    device = tmp_path if fallback else "/dev/shm"
    with tempfile.TemporaryDirectory(dir=device) as output, _controller(tmp_path, Path(output)) as (owner, scan):
        owner._Controller__explicit_staging_path_configured = True
        final = Path(output) / "one" / "series"
        stage = tmp_path / "one" / "stage" / "series"
        remote = tmp_path / "one" / "remote" / "series"
        for root in (remote, final, stage):
            root.mkdir()
        for name in ("in-final", "copying", "last"):
            (remote / name).write_bytes(name.encode().ljust(4096, b"x"))
        shutil.copy2(remote / "in-final", final / "in-final")
        key = ModelFile.build_file_id("series", "one")
        versions = _observe(owner, key)

        def assert_moving(*, since_start=False, allow_completion=False):
            frames = [entry.record() for _, _, entry in versions if entry is not None]
            render_model_records({"records": frames})
            states = [frame["view"]["visible_status"] for frame in frames]
            if since_start:
                assert "stopped" not in states
                states = states[states.index("moving"):]
            if allow_completion:
                assert states and states[-1] == "downloaded"
            assert set(states) <= ({"moving", "downloaded"} if allow_completion else {"moving"}), states

        entered, release = Event(), Event()
        native = placement_publication.copy_regular_file_to_temporary

        def hold(*args, **kwargs):
            entered.set()
            assert release.wait(8)
            return native(*args, **kwargs)

        monkeypatch.setattr(placement_publication, "copy_regular_file_to_temporary", hold)
        with _denied(final.parent / "unrelated"):
            _queue(owner, scan, key, "series", 12288, 12160)
            shutil.copy2(remote / "copying", stage / "copying")
            if last_in_final:
                shutil.copy2(remote / "last", final / "last")
            else:
                (stage / "last").write_bytes(b"x" * 2048)
            try:
                _retire(owner)
                scan()
                _drive(owner, entered.is_set)
                # No later directory scan should be needed to see the copy.
                row = _record(owner, key)
                assert row["view"]["status"] == "moving"
                assert not row["view"]["actions"]
                assert_moving(since_start=True)
                versions.clear()
                # Rescanning can end the retirement wait while a private
                # worker still owns the other file in the same folder.
                for _ in range(3):
                    owner._lftp_status.next_poll_at = None
                    owner._Controller__local_scan_process.run_loop()
                    owner._Controller__active_scan_process.run_loop()
                    if rescan_remote:
                        owner._Controller__remote_scan_process.run_loop()
                        owner._Controller__model_builder.request_rebuild()
                    owner.process()
                row = _record(owner, key)
                assert row["view"]["status"] == "moving"
                assert row["complete_local_coverage"] is last_in_final
                assert_moving()
                if last_in_final:
                    assert row["local_size"] == 12288 and row["final_move_pending"]
                else:
                    assert all(entry.record()["state"] != "downloaded" for _, _, entry in versions)
                assert not (final / "copying").exists()
                root = owner._Controller__model.published_file(key)
                activity = owner.placement_continuity
                assert activity.child_active(root)
                assert activity.copies.copying_child("two", "series") is None
                assert activity.copies.copying_child("one", "another") is None
                for identity in (key, ModelFile.build_file_id("series/copying", "one")):
                    with monkeypatch.context() as change:
                        epochs = owner.transfer_lifecycle.epochs
                        change.setitem(epochs, identity, epochs.get(identity, 0) + 1)
                        assert not activity.child_active(root)
                with monkeypatch.context() as change:
                    change.setattr(activity, "_stopped", lambda path, pair: path == "series/copying")
                    assert not activity.child_active(root)
                with monkeypatch.context() as change:
                    # Equal counts do not make a replacement the admitted Remote root.
                    sources = owner._Controller__model_builder._ModelBuilder__remote_files_by_pair["one"]
                    change.setitem(sources, key, copy.deepcopy(sources[key]))
                    assert not activity.preparing_copy(root)
                if not last_in_final:
                    shutil.copy2(remote / "last", stage / "last")
            finally:
                release.set()
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline and _record(owner, key)["view"]["status"] != "downloaded":
                scan()
                for _ in range(4):
                    owner.process()
                    time.sleep(0.005)
            assert _record(owner, key)["view"]["status"] == "downloaded"
            assert_moving(allow_completion=True)
            assert not activity.child_active(root)
            assert owner._Controller__lftp.queue.call_count == 1
            for name in ("in-final", "copying", "last"):
                assert (final / name).read_bytes() == (remote / name).read_bytes()


@pytest.mark.skipif(sys.platform != "linux", reason="requires descriptor-anchored child placement")
@pytest.mark.parametrize("fallback", [False, True])
def test_preparing_child_defers_only_blocked_sibling_publication(tmp_path, monkeypatch, fallback):
    import errno
    from threading import Event
    from controller import placement_publication
    from controller.stage_execution import StageExecution

    if fallback:
        monkeypatch.setattr(placement_publication, "strict_placement_rename",
                            lambda *_: OSError(errno.EXDEV, "copy required"))
    device = tmp_path if fallback else "/dev/shm"
    with tempfile.TemporaryDirectory(dir=device) as output, _controller(tmp_path, Path(output)) as (owner, scan):
        owner._Controller__explicit_staging_path_configured = True
        final = Path(output) / "one" / "series"
        stage = tmp_path / "one" / "stage" / "series"
        remote = tmp_path / "one" / "remote" / "series"
        for root in (remote, final, stage):
            root.mkdir()
        children = ("copying", "sibling1", "sibling2")
        for name in ("in-final", *children, "last"):
            (remote / name).write_bytes(name.encode().ljust(4096, b"x"))
        shutil.copy2(remote / "in-final", final / "in-final")
        key = ModelFile.build_file_id("series", "one")
        entered, release = Event(), Event()
        native = placement_publication.copy_regular_file_to_temporary
        anchored = StageExecution.anchored
        attempts = []

        def hold(*args, **kwargs):
            entered.set()
            assert release.wait(8)
            return native(*args, **kwargs)

        def observe(self, scope, *args, **kwargs):
            attempts.append(scope.child)
            return anchored(self, scope, *args, **kwargs)

        def tick():
            owner._lftp_status.next_poll_at = None
            owner._Controller__local_scan_process.run_loop()
            owner._Controller__active_scan_process.run_loop()
            owner.process()

        monkeypatch.setattr(placement_publication, "copy_regular_file_to_temporary", hold)
        with _denied(final.parent / "unrelated"):
            _queue(owner, scan, key, "series", 20480, 20352)
            for name in children:
                shutil.copy2(remote / name, stage / name)
            (stage / "last").write_bytes(b"x" * 2048)
            try:
                _retire(owner)
                scan()
                _drive(owner, entered.is_set)
                copying = owner.placement_continuity.copies.copying_child("one", "series")
                assert copying in {"series/" + name for name in children}
                siblings = {"series/" + name for name in children} - {copying}
                monkeypatch.setattr(StageExecution, "anchored", observe)
                for _ in range(3):
                    tick()
                assert attempts == []
                assert all((stage / name).exists() and not (final / name).exists() for name in children)
                # Even a busy lane cannot hide an existing destination.
                collision = sorted(siblings)[0]
                destination = final.parent / collision
                destination.write_bytes(b"occupied")
                try:
                    owner._finalize_staging_child("series", destination.name, "one")
                    assert attempts == [collision]
                    assert destination.read_bytes() == b"occupied"
                finally:
                    destination.unlink()
                attempts.clear()
                # A changed owner must not suppress ordinary admission.
                with monkeypatch.context() as change:
                    epochs = owner.transfer_lifecycle.epochs
                    identity = ModelFile.build_file_id(copying, "one")
                    change.setitem(epochs, identity, epochs.get(identity, 0) + 1)
                    tick()
                    assert siblings.issubset(attempts)
                attempts.clear()
            finally:
                release.set()
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline and not all((final / name).exists() for name in children):
                scan()
                owner.process()
                time.sleep(0.005)
            assert siblings.issubset(attempts)
            assert owner._Controller__lftp.queue.call_count == 1
            for name in children:
                assert (final / name).read_bytes() == (remote / name).read_bytes()
                assert not (stage / name).exists()
            assert (stage / "last").stat().st_size == 2048
            assert not (final / "last").exists()


@pytest.mark.parametrize("risk", ["match", "wrong_move", "short", "sidecar", "extra", "missing", "collision"])
def test_handoff_requires_exact_stage_remainder(risk):
    def tree(names, staged, size=3):
        root = SystemFile("folder", size * len(names), True, is_staging=staged)
        for name in names:
            root.add_child(SystemFile(name, size, False, is_staging=staged, mtime_ns=1_700_000_000_000_000_000))
        return root

    remote, local = tree("ab", False), tree("ab", True)
    active = tree({"extra": "bc", "missing": ""}.get(risk, "b"), True)
    if risk == "short":
        active = tree("b", True, size=2)
    if risk == "sidecar":
        active.children[0].status_sidecar_ready = True
    if risk == "collision":
        active.children[0].has_staging_collision = True
    child = "folder/b" if risk == "wrong_move" else "folder/a"
    assert (verified_child_handoff(remote, local, active, child) is not None) == (risk == "match")


@pytest.mark.parametrize("risk", ["match", "missing", "extra", "short", "sidecar", "changed", "shadow", "partial"])
def test_scan_refresh_cannot_explain_away_a_missing_or_changed_stage_leaf(risk):
    epoch = 1_700_000_000_000_000_000
    remote = SystemFile("folder", 6, True)
    local = SystemFile("folder", 6, True)
    active = SystemFile("folder", 3, True, is_staging=True)
    for name in ("a", "b"):
        remote.add_child(SystemFile(name, 3, mtime_ns=epoch + 42))
        local.add_child(SystemFile(name, 3, mtime_ns=epoch, is_staging=name == "b"))
    if risk != "missing":
        leaf = SystemFile("b", 2 if risk == "short" else 3, is_staging=True,
                          mtime_ns=epoch + (1_000_000_000 if risk == "changed" else 0))
        leaf.status_sidecar_ready = risk == "sidecar"
        active.add_child(leaf)
    if risk in ("extra", "shadow"):
        active.add_child(SystemFile("a" if risk == "shadow" else "c", 3, mtime_ns=epoch, is_staging=True))
    if risk == "partial":
        active = active.copy(incomplete=True)
    result = verified_child_handoff(remote, local, active, None)
    assert result is (local if risk == "match" else None)


@pytest.mark.parametrize("case", ["match", "portable", "unknown", "changed", "larger", "unmarked"])
def test_only_contradictory_final_leaf_evidence_disproves_a_marker(case):
    stamp = 1_700_000_000_000_000_000
    remote = SystemFile("folder", 3, True)
    local = SystemFile("folder", 4 if case == "larger" else 3, True)
    remote.path_pair_id = local.path_pair_id = "one"
    remote.add_child(SystemFile("item", 3, False, mtime_ns=stamp + 123))
    local_time = {"portable": stamp, "unknown": None, "changed": stamp + 10_000_000_000,
                  "unmarked": stamp + 10_000_000_000}.get(case, stamp + 123)
    local.add_child(SystemFile("item", local.size, False, mtime_ns=local_time))
    key = ModelFile.build_file_id("folder", "one")
    child = ModelFile.build_file_id("folder/item", "one")
    builder = ModelBuilder()
    builder.set_remote_files([remote])
    builder.set_local_files([local])
    builder.set_downloaded_files({child})
    if case != "unmarked":
        builder.set_final_move_succeeded_files({child})
    root = builder.build_model().get_file(key)
    leaf, = root.iter_children()
    valid = case not in ("larger", "changed")
    assert root.complete_local_coverage is valid and leaf.complete_local_coverage is valid
    expected = ModelFile.State.DOWNLOADED if valid else ModelFile.State.DEFAULT
    assert root.state == leaf.state == expected
    assert leaf.final_move_succeeded is (valid and case != "unmarked")


@pytest.mark.skipif(not os.path.isdir("/dev/shm"), reason="requires separate Linux filesystems")
def test_copied_folder_reconciles_a_newer_stage_leaf_after_partial_scan(tmp_path):
    with tempfile.TemporaryDirectory(dir="/dev/shm") as output, _controller(tmp_path, Path(output)) as (owner, scan):
        owner._Controller__explicit_staging_path_configured = True
        owner._startup_recovery = StartupRecovery()
        final = Path(output) / "one" / "split"
        stage = tmp_path / "one" / "stage" / "split"
        remote = tmp_path / "one" / "remote" / "split"
        assert final.parent.stat().st_dev != stage.parent.stat().st_dev
        stage.mkdir()
        remote.mkdir()
        unit = 64 * 1024
        sizes = {"a": 5, "b": 1, "c": 3, "d": 7}
        total = sum(sizes.values()) * unit
        for leaf, size in sizes.items():
            (remote / leaf).write_bytes(leaf.encode() * (size * unit))
            os.utime(remote / leaf, ns=(1_700_000_000_000_000_000,) * 2)
        key = ModelFile.build_file_id("split", "one")
        versions = _observe(owner, key)
        with _denied(final.parent / "unrelated"):
            # First Local scan lacks 48 KiB. The last job poll reports a
            # 9,024-byte deficit before Active sees the remaining part complete.
            _queue(owner, scan, key, "split", total, total - 48 * 1024)
            for name in sizes:
                shutil.copy2(remote / name, stage / name)
            with (stage / "c").open("r+b") as stream:
                stream.truncate(3 * unit - 48 * 1024)
            scan()
            owner.process()
            running = copy.deepcopy(owner._Controller__lftp.status.return_value[0])
            running.total_transfer_state = LftpJobStatus.TransferState(total - 9024, total, 99, 1, 1)
            owner._Controller__lftp.status.return_value = [running]
            owner._lftp_status.next_poll_at = None
            owner.process()
            assert _record(owner, key)["view"]["percent"] == 99
            _retire(owner)
            for name in ("a", "b"):
                _drive(owner, lambda: not (stage / name).exists())
                assert (final / name).read_bytes() == (remote / name).read_bytes()
                if name == "b":
                    shutil.copy2(remote / "c", stage / "c")
                    versions.clear()
                owner._Controller__active_scan_process.run_loop()
                owner.process()
                child = ModelFile.build_file_id("split/" + name, "one")
                _drive(owner, lambda: child in owner._final_moves.published)
                for _ in range(3):
                    owner.process()
                if name == "b":
                    assert not owner.scans.reconciled("one")
                    assert not (final / "c").exists() and not (final / "d").exists()
                    record = _record(owner, key)
                    assert record["view"]["status"] == "moving"
                    assert record["local_size"] == record["transferred_size"] == total
                    assert record["view"]["percent"] == 100
                scan()
                for _ in range(3):
                    owner.process()
            # Either the verified whole folder or individual children can
            # finish the remaining split once Local reads the new bytes.
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline and _record(owner, key)["view"]["status"] != "downloaded":
                scan()
                for _ in range(5):
                    owner.process()
                    time.sleep(0.005)
            for leaf in sizes:
                assert (final / leaf).read_bytes() == (remote / leaf).read_bytes()
                assert not (stage / leaf).exists()
            assert owner._Controller__lftp.queue.call_count == 1
            _assert_terminal_versions(versions, 4, total)
