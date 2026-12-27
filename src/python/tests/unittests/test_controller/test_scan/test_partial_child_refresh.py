"""Verify independent Stage leaves during slow Local inventory collection."""

from contextlib import contextmanager, ExitStack
import os
from pathlib import Path
import shutil
import tempfile
from threading import Event
import time
from unittest.mock import patch

import pytest

from controller.scan import MultiPathLocalScanner
from model import ModelFile
from system import SystemScanner
from tests.unittests.test_controller.test_scan.test_partial_coverage import _controller, _denied, _during_local_scan


_NAMES = tuple(f"part-{index}.bin" for index in range(1, 5))
_ROOT = ModelFile.build_file_id("folder", "one")


@contextmanager
def _ready_folder(tmp_path, native=False, restored=False):
    with ExitStack() as context:
        output = tmp_path / "out" if native else Path(context.enter_context(tempfile.TemporaryDirectory(dir="/dev/shm")))
        controller, scan = context.enter_context(_controller(tmp_path, output))
        final = output / "one"
        stage = tmp_path / "one" / "stage" / "folder"
        remote = tmp_path / "one" / "remote" / "folder"
        with ExitStack() as denial:
            denial.enter_context(_denied(final / "denied"))
            remote.mkdir()
            stage.mkdir()
            for index, name in enumerate(_NAMES):
                (remote / name).write_bytes(bytes([65 + index]) * (index + 1))
            (final / "z-slow").mkdir()
            scan()
            if restored:
                denial.close()
            for name in _NAMES:
                shutil.copy2(remote / name, stage / name)
            local = controller._Controller__local_scan_process
            local.force_scan("one", caller="transfer_retirement", first=("folder",))
            yield controller, local, stage, final / "folder", remote


def _drive(controller, ready):
    deadline = time.monotonic() + 2
    while not ready() and time.monotonic() < deadline:
        controller.process()
        time.sleep(0.005)
    assert ready()


@pytest.mark.skipif(not os.path.isdir("/dev/shm"), reason="requires separate Linux filesystems")
@pytest.mark.parametrize("native", [True, False])
@pytest.mark.parametrize("restored", [True, False])
def test_four_placed_before_unrelated_traversal(tmp_path, native, restored):
    with _ready_folder(tmp_path, native, restored) as (controller, local, stage, final, remote):
        builder = controller._Controller__model_builder
        progress = controller.scans.evidence().progressive
        with _during_local_scan(local, "z-slow"):
            previous = local.generation
            controller.process()
            initial = builder.get_local_source_root(_ROOT)
            assert initial is not None
            assert not controller.scans.reconciled("one")
            _drive(controller, lambda: all((final / name).is_file() and not (stage / name).exists() for name in _NAMES))
            _drive(controller, lambda: not progress.has_root_move_invalidation("one", "folder"))
            root, session, generation = progress.current_root_scan_source_with_proof("one", "folder")
            assert previous == generation == local.generation and root is not initial
            assert session == local.session_token
            assert builder.has_current_local_root_scan_proof(_ROOT, session, generation, expected_source=root)
            assert all(not leaf.is_staging for leaf in root.iter_children())
            _drive(controller, lambda: not controller.get_model_root_updates("one", [_ROOT])["records"][0]["final_move_pending"])
            current, = controller.get_model_root_updates("one", [_ROOT])["records"]
            assert builder.has_verified_final_folder_identity(_ROOT)
            assert current["state"] == "downloaded"
            assert not current["final_move_pending"] and not current["final_move_active"]
            assert not controller.scans.reconciled("one")
            assert controller.scans.reconciled("two")
            assert controller.scans.observation("local", "one", "denied") is None
            assert local.current_targeted_scan_token("one") == (session, previous)
            latest = progress.current_root_scan_source_with_started_at("one", "folder", session, generation)
        controller.process()
        assert builder.get_local_source_root(_ROOT) is root
        assert latest is not None and latest[0] is root
        assert progress.current_root_scan_source_with_started_at("one", "folder", session, generation) == latest
        # The in-flight pair outcome remains valid. Its older view of the
        # moved folder must not undo the independently verified placement.
        assert controller.scans.reconciled("one") == restored
        if not restored:
            assert controller.scans.observation("local", "one", "folder").state == "present"
            assert controller.scans.observation("local", "one", "z-slow").state == "present"
            assert controller.scans.observation("local", "one", "denied") is None
        local.run_loop()
        controller.process()
        assert controller.scans.reconciled("one") == restored
        for name in _NAMES:
            assert (final / name).read_bytes() == (remote / name).read_bytes()
            assert not (stage / name).exists()
        assert not controller._Controller__lftp.queue.called


@pytest.mark.skipif(not os.path.isdir("/dev/shm"), reason="requires separate Linux filesystems")
@pytest.mark.parametrize("change", ["denied", "sidecar", "malformed", "alias", "changed", "new-scan", "shutdown"])
def test_scoped_revisit_cannot_clear_a_failed_or_stale_read(tmp_path, change):
    with _ready_folder(tmp_path) as (controller, local, stage, final, remote):
        entered, release, finished = Event(), Event(), Event()
        progress = controller.scans.evidence().progressive
        original = MultiPathLocalScanner.revisit_directory
        calls = []

        def hold(scanner, pair, name):
            calls.append((pair, name))
            try:
                if change in ("new-scan", "shutdown"):
                    value = original(scanner, pair, name)
                entered.set()
                assert release.wait(5)
                return value if change in ("new-scan", "shutdown") else original(scanner, pair, name)
            finally:
                finished.set()

        with patch.object(MultiPathLocalScanner, "revisit_directory", hold), ExitStack() as resources:
            try:
                with _during_local_scan(local, "z-slow"):
                    _drive(controller, entered.is_set)
                    destination, = final.glob("part-*.bin")
                    assert progress.has_root_move_invalidation("one", "folder")
                    remaining = sorted(stage.glob("part-*.bin"))
                    assert len(remaining) == 3
                    for _ in range(3):
                        controller.process()
                    assert calls == [("one", "folder")]
                    if change == "denied":
                        resources.enter_context(_denied(final))
                    if change in ("sidecar", "malformed"):
                        checkpoint = f"size={remaining[0].stat().st_size}\n0.pos=0\n"
                        Path(str(remaining[0]) + ".lftp-pget-status").write_text(
                            checkpoint if change == "sidecar" else "incomplete")
                    if change == "alias":
                        Path(str(remaining[0]) + ".lftp").write_bytes(b"in progress")
                    if change == "changed":
                        remaining[0].write_bytes(b"replaced while waiting")
                    if change == "shutdown":
                        local.terminate()
                    if change != "new-scan":
                        release.set()
                        assert finished.wait(2)
                        local.join(2)
                        for _ in range(4):
                            controller.process()
                            time.sleep(0.005)
                        if change in ("sidecar", "malformed", "alias", "changed"):
                            # An unreadable map or a competing temporary name can
                            # remain a scan candidate. The physical gate still vetoes it.
                            _drive(controller, lambda: all((final / p.name).is_file() for p in remaining[1:]))
                            assert remaining[0].is_file() and not (final / remaining[0].name).exists()
                            if change in ("sidecar", "changed"):
                                assert not controller.scans.child_covered("one", "folder/" + remaining[0].name)[0]
                            return
                        assert progress.has_root_move_invalidation("one", "folder")
                        assert all(path.is_file() for path in remaining)
                        return
                with _denied(final):
                    local.run_loop()
                    controller.process()
                    release.set()
                    assert finished.wait(2)
                    local.join(2)
                    for _ in range(3):
                        controller.process()
                    assert all(path.is_file() for path in remaining)
                    assert progress.has_root_move_invalidation("one", "folder")
                    assert not controller.scans.child_covered("one", "folder/" + remaining[0].name)[0]
                assert destination.read_bytes() == (remote / destination.name).read_bytes()
            finally:
                release.set()


@pytest.mark.skipif(not os.path.isdir("/dev/shm"), reason="requires separate Linux filesystems")
def test_running_coordinator_finishes_one_pair_census_after_early_refreshes(tmp_path):
    with _ready_folder(tmp_path) as (controller, local, stage, final, remote):
        entered, release = Event(), Event()
        reads = []
        scan = SystemScanner.scan_single_if_present

        def slow(owner, name):
            if name == "z-slow":
                reads.append(name)
                entered.set()
                assert release.wait(5)
            return scan(owner, name)

        local._ScannerProcess__interval_in_ms = 86400000
        local.force_scan("one", caller="transfer_retirement", first=("folder",))
        with patch.object(SystemScanner, "scan_single_if_present", slow):
            local.start()
            try:
                assert entered.wait(2)
                _drive(controller, lambda: all((final / name).is_file() and not (stage / name).exists() for name in _NAMES))
                progress = controller.scans.evidence().progressive
                _drive(controller, lambda: not progress.has_root_move_invalidation("one", "folder"))
                assert len(reads) == 1
                admitted = local.generation
                release.set()
                _drive(controller, lambda: controller.scans.observation("local", "one", "z-slow") is not None)
                assert admitted + 1 == local.generation and len(reads) == 2
                assert not controller.scans.reconciled("one") and controller.scans.reconciled("two")
                local.propagate_exception()
            finally:
                release.set()
                local.terminate()
                local.join(2)
                assert not local.is_alive()


@pytest.mark.skipif(not os.path.isdir("/dev/shm"), reason="requires separate Linux filesystems")
@pytest.mark.parametrize("peer_pair", ["one", "two"])
def test_held_revisit_leaves_other_directories_and_pair_census_current(tmp_path, peer_pair):
    with _ready_folder(tmp_path) as (controller, local, stage, final, remote), ExitStack() as context:
        peer = final.parent.parent / peer_pair / "peer"
        if peer_pair == "two":
            context.enter_context(_denied(peer.parent / "denied"))
            (peer.parent / "z-slow").mkdir()
        other_stage = tmp_path / peer_pair / "stage" / "peer"
        other_remote = tmp_path / peer_pair / "remote" / "peer"
        for root in (other_stage, other_remote):
            root.mkdir()
        (other_remote / "additional").write_bytes(b"pending")
        for n in ("one", "two"):
            (other_remote / n).write_bytes(n.encode())
            shutil.copy2(other_remote / n, other_stage / n)
        (final.parent / "stable").mkdir()
        (final.parent / "stable" / "keep").write_bytes(b"keep")
        controller._Controller__remote_scan_process.run_loop()
        controller.process()
        local.force_scan(None)
        entered, release, peer_seen = Event(), Event(), Event()
        original = MultiPathLocalScanner.revisit_directory

        def hold(scanner, pair, name):
            if name == "folder":
                entered.set()
                assert release.wait(5)
            if name == "peer":
                assert entered.wait(2)
                peer_seen.set()
            return original(scanner, pair, name)

        with patch.object(MultiPathLocalScanner, "revisit_directory", hold):
            try:
                with _during_local_scan(local, "z-slow"):
                    generation = local.generation
                    _drive(controller, entered.is_set)
                    evidence = controller.scans.evidence()
                    stable, session, receipt = evidence.progressive.current_root_scan_source_with_proof("one", "stable")
                    assert receipt == generation and session == local.session_token
                    _drive(controller, lambda: all((peer / n).is_file() for n in ("one", "two")))
                    assert peer_seen.is_set()
                    assert local.generation == generation
                    assert evidence.builder.has_current_local_root_scan_proof(
                        ModelFile.build_file_id("stable", "one"), session, receipt, expected_source=stable)
                    assert not release.is_set()
                    release.set()
                    _drive(controller, lambda: all((final / name).is_file() for name in _NAMES))
            finally:
                release.set()
        controller.process()
        assert controller.scans.observation("local", "one", "stable/keep").state == "present"
        assert controller.scans.observation("local", "one", "denied") is None
        assert controller.scans.reconciled("two") == (peer_pair != "two")
        assert controller.scans.observation("local", peer_pair, "peer/one").state == "present"
        assert all((peer / n).read_bytes() == n.encode() for n in ("one", "two"))


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX directory scans")
@pytest.mark.parametrize("held_pair", ["one", "two"])
@pytest.mark.parametrize("roots", [("folder",), ("folder", "second")])
@pytest.mark.parametrize("mixed", [False, True])
def test_retired_folders_reach_placement_before_an_unrelated_read_returns(tmp_path, held_pair, roots, mixed):
    from controller import Controller
    from lftp import LftpJobStatus
    from tests.unittests.test_controller.test_independent_download_updates import _submit

    with _controller(tmp_path, tmp_path / "out") as (controller, scan):
        local = controller._Controller__local_scan_process
        backend = controller._Controller__lftp
        stage, remote = (tmp_path / "one" / side for side in ("stage", "remote"))
        final = tmp_path / "out" / "one"
        keys = [ModelFile.build_file_id(root, "one") for root in roots]
        jobs = []
        for index, name in enumerate(roots, 1):
            (remote / name).mkdir()
            if mixed:
                (final / name).mkdir()
                (remote / name / "keep").write_bytes(b"matched")
                shutil.copy2(remote / name / "keep", final / name / "keep")
            (remote / name / "leaf").write_bytes(b"finished")
            job = LftpJobStatus(index, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, name, "")
            job.path_pair_id = "one"
            job.total_transfer_state = LftpJobStatus.TransferState(6, 8, 6, 8, 1)
            jobs.append(job)
        (tmp_path / "out" / held_pair / "a-slow").mkdir()
        scan()

        def records():
            return controller.get_model_root_updates("one", keys)["records"]

        def finished():
            rows = records()
            return len(rows) == len(roots) and all(
                row["state"] == "downloaded" and not row["final_move_pending"] and not row["final_move_active"]
                for row in rows
            )

        queued = [_submit(controller, Controller.Command.Action.QUEUE, key) for key in keys]
        _drive(controller, lambda: all(queued))
        assert all(reply == ["ok"] for reply in queued)
        backend.status.return_value = jobs
        controller._lftp_status.next_poll_at = None
        _drive(controller, lambda: len(records()) == len(keys) and all(r["state"] == "downloading" for r in records()))

        local.force_scan(held_pair)
        with _during_local_scan(local, "a-slow"):
            controller.process()
            for name in roots:
                (stage / name).mkdir()
                shutil.copy2(remote / name / "leaf", stage / name / "leaf")
            backend.status.return_value = []
            controller._lftp_status.next_poll_at = None
            controller.process()
            for name in roots:
                assert controller._pending_completions.contains_entry((name, "one", None))
            _drive(controller, lambda: all((final / name / "leaf").exists() for name in roots))
            _drive(controller, finished)
            for name in roots:
                assert not (stage / name / "leaf").exists()
                assert (final / name / "leaf").read_bytes() == b"finished"
                if mixed:
                    assert (final / name / "keep").read_bytes() == b"matched"
        controller.process()
        assert finished()


@pytest.mark.skipif(not os.path.isdir("/dev/shm"), reason="requires separate Linux filesystems")
@pytest.mark.parametrize("mixed", [False, True])
def test_placed_child_after_incomplete_census_does_not_wait_for_another_pair(tmp_path, mixed):
    with tempfile.TemporaryDirectory(dir="/dev/shm") as output, _controller(tmp_path, Path(output)) as (owner, scan):
        final = Path(output) / "one"
        stage, remote = (tmp_path / "one" / side for side in ("stage", "remote"))
        for base in (remote, final, stage):
            (base / "folder").mkdir()
        (Path(output) / "two" / "busy").mkdir()
        if mixed:
            (remote / "folder/keep").write_bytes(b"already placed")
            shutil.copy2(remote / "folder/keep", final / "folder/keep")
        leaf = "folder/leaf"
        (remote / leaf).write_bytes(b"finished")
        shutil.copy2(remote / leaf, stage / leaf)
        local = owner._Controller__local_scan_process
        progress = owner.scans.evidence().progressive
        with _denied(final / "unrelated"):
            scan()
            assert not owner.scans.reconciled("one")
            assert progress.partial_inventory("one") is not None
            assert not (final / leaf).exists()
            local.force_scan("two")
            with _during_local_scan(local, "busy"):
                _drive(owner, lambda: (final / leaf).exists() and not (stage / leaf).exists())
                assert (final / leaf).read_bytes() == b"finished"

                def finished():
                    row, = owner.get_model_root_updates("one", [_ROOT])["records"]
                    return row["view"]["visible_status"] == "downloaded" and not row["final_move_pending"]

                _drive(owner, finished)
                assert owner._Controller__model_builder.has_verified_final_folder_identity(_ROOT)
                assert not owner.scans.reconciled("one")
                assert owner.scans.observation("local", "one", "unrelated") is None
            owner.process()
            assert finished()
            assert not owner._Controller__lftp.queue.called


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX directory scans")
@pytest.mark.parametrize("receipt_first", [False, True])
@pytest.mark.parametrize("changed", [False, True])
def test_placed_peer_loses_stage_after_refresh_manifest(tmp_path, monkeypatch, receipt_first, changed):
    """Order the two receipts explicitly, independently of native worker scheduling."""
    from datetime import datetime

    with _controller(tmp_path, tmp_path / "out") as (controller, scan):
        stage = tmp_path / "one" / "stage"
        final = tmp_path / "out" / "one"
        local = controller._Controller__local_scan_process
        updater = controller._Controller__updater
        builder = controller._Controller__model_builder
        first, peer = "first", "peer"
        for root in (first, peer):
            (stage / root).mkdir()
            (stage / root / "leaf").write_bytes(b"finished")
            (final / root).mkdir()
            (final / root / "keep").write_bytes(b"matched")
        (tmp_path / "out" / "two" / "slow").mkdir()
        scan()
        progress = controller.scans.evidence().progressive
        assert controller.scans.reconciled("one")
        prior = progress.current_root_scan_source_with_proof("one", peer)
        assert prior and any(c.name == "leaf" and c.is_staging for c in prior[0].iter_children())

        # A real selected Local reader has already enumerated both directories
        # when this call begins. Hold it before it can stat the peer Stage root.
        arrived, release = Event(), Event()
        read = SystemScanner.scan_single_if_present
        visits = []

        def held_read(scanner, name):
            if Path(scanner.path_to_scan) == stage and name == peer:
                arrived.set()
                assert release.wait(2)
            if Path(scanner.path_to_scan) == final and name == peer:
                visits.append(name)
            return read(scanner, name)

        def move(root):
            token = updater.begin_final_move_local_root_invalidation(root, "one", local.generation)
            assert token is not None
            (stage / root / "leaf").rename(final / root / "leaf")
            (stage / root).rmdir()
            return token

        def finish(root, token):
            updater.finish_final_move_local_root_invalidation(
                root, "one", token, True, datetime.now(), child_path=root + "/leaf",
            )

        monkeypatch.setattr(SystemScanner, "scan_single_if_present", held_read)
        local.force_scan("two")
        with _during_local_scan(local, "slow"):
            controller.process()
            finish(first, move(first))
            try:
                controller.scans.refresh_after_child("one", first, just_placed=True)
                assert arrived.wait(1)
                generation = local.generation
                token = move(peer)
                if receipt_first:
                    finish(peer, token)
            finally:
                release.set()
            local.join(1)
            assert not local.is_alive()
            controller.process()
            assert not controller.scans.reconciled("one")
            assert progress.has_root_move_invalidation("one", peer)
            assert progress.current_root_scan_source_with_proof("one", peer) is None
            assert progress.current_root_scan_source_with_proof("one", first)
            if not receipt_first:
                finish(peer, token)
            if changed:
                (final / peer / "leaf").write_bytes(b"different")
            assert progress.child_refresh_token("one", peer) == (generation, token)
            controller.scans.refresh_after_child("one", peer, just_placed=not receipt_first)
            local.join(1)
            assert not local.is_alive()
            for _ in range(3):
                controller.process()
                controller.scans.refresh_after_child("one", peer)
            assert visits == [peer, peer]
            assert local.generation == generation and not controller.scans.reconciled("one")
            proof = progress.current_root_scan_source_with_proof("one", peer)
            assert progress.has_root_move_invalidation("one", peer) == changed
            if changed:
                assert proof is None
            else:
                assert proof and proof[1:] == (local.session_token, generation)
                assert proof[0] is builder.get_local_source_root(ModelFile.build_file_id(peer, "one"))
                assert all(not c.is_staging for c in proof[0].iter_children())
            assert (final / peer / "leaf").read_bytes() == (b"different" if changed else b"finished")
            assert (final / peer / "keep").read_bytes() == b"matched"
            assert not (stage / peer).exists() and not controller._Controller__lftp.queue.called
