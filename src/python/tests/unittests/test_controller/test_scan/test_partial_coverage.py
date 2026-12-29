"""Exercise partial traversal through the production scanner and controller."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
import hashlib
import os
from pathlib import Path
import shutil
import tempfile
import time
from threading import Event
from unittest.mock import patch

import pytest

from common.path_pair import PathPair
from controller import Controller, placement_publication
from tests.unittests.test_controller.test_independent_download_updates import _submit
from controller.child_trace import ChildTrace
from controller.private_move_copy import PrivateMoveCopy
from controller.scan import LocalScanner, MultiPathActiveScanner, MultiPathLocalScanner, ScannerProcess
from controller.startup_resume import StartupRecovery
from model import ModelFile
from system import SystemScanner
from lftp import LftpJobStatus
from tests.unittests.test_controller.test_private_copy_controller_isolation import _fixture_controller


@contextmanager
def _controller(tmp_path, final, *, pair_ids=("one", "two")):
    controller = _fixture_controller(tmp_path)
    controller._Controller__lftp.status.return_value = []
    pairs, stages, local, sources = {}, {}, [], []
    for pair in pair_ids:
        stage, remote, destination = tmp_path / pair / "stage", tmp_path / pair / "remote", final / pair
        for directory in (stage, remote, destination):
            directory.mkdir(parents=True, exist_ok=True)
        pairs[pair] = PathPair(str(remote), str(destination), name=pair, id=pair)
        stages[pair] = str(stage)
        local.append(LocalScanner(str(destination), False, staging_path=str(stage), path_pair_id=pair))
        sources.append(LocalScanner(str(remote), False, path_pair_id=pair))
    controller._Controller__path_pairs_by_id = pairs
    controller._Controller__path_pair_staging_paths = stages
    active = MultiPathActiveScanner(stages, use_temp_file=False)
    scans = [ScannerProcess(scanner, 0, False) for scanner in (
        active, MultiPathLocalScanner(local), MultiPathLocalScanner(sources),
    )]
    controller._Controller__active_scanner = active
    controller._Controller__active_scan_process, controller._Controller__local_scan_process, \
        controller._Controller__remote_scan_process = scans

    def scan():
        for scanner in scans:
            scanner.run_loop()
        controller.process()

    try:
        for scanner in scans:
            scanner.run_init()
        yield controller, scan
    finally:
        controller.exit()
        for scanner in scans:
            scanner.close_queues()


@contextmanager
def _denied(directory):
    directory.mkdir(parents=True, exist_ok=True)
    mode = directory.stat().st_mode
    if os.geteuid() == 0:
        original = os.scandir

        def scandir(path):
            if isinstance(path, (str, Path)) and Path(path) == directory:
                raise PermissionError(13, "access denied", path)
            return original(path)

        with patch("os.scandir", side_effect=scandir):
            yield
    else:
        directory.chmod(0)
        try:
            with pytest.raises(PermissionError):
                list(os.scandir(directory))
            yield
        finally:
            directory.chmod(mode)


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
@pytest.mark.parametrize("blocked", [None, "sibling", "other"])
def test_restart_places_verified_regular_stage_despite_unrelated_denial(tmp_path, blocked):
    with _controller(tmp_path, tmp_path / "final") as (controller, scan):
        final = tmp_path / "final" / "one"
        stage = tmp_path / "one" / "stage" / "other"
        remote = tmp_path / "one" / "remote" / "other"
        remote.write_bytes(b"fixture" * 24)
        shutil.copy2(remote, stage)
        key = ModelFile.build_file_id("other", "one")
        with _denied(final / blocked if blocked else tmp_path / "outside"):
            scan()
            assert controller.scans.reconciled("two")
            assert controller.scans.reconciled("one") == (blocked is None)
            if blocked == "other":
                assert controller.scans.observation("local", "one", "other") is None
                for _ in range(3):
                    controller.process()
                assert stage.read_bytes() == remote.read_bytes() and (final / "other").is_dir()
                assert not controller._Controller__lftp.queue.called
                return
            deadline = time.monotonic() + 2
            while stage.exists() and time.monotonic() < deadline:
                controller.process()
                time.sleep(.005)
            assert not stage.exists()
            assert (final / "other").read_bytes() == remote.read_bytes()
            scan()
            row = controller._Controller__model.get_file(key)
            assert row.state == ModelFile.State.DOWNLOADED and not row.final_move_pending
            assert not controller._Controller__lftp.queue.called


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
@pytest.mark.parametrize("obstacle", [None, "final", "stage", "sidecar", "denied"])
def test_manual_file_queue_while_refresh_supersedes_a_partial_scan(tmp_path, obstacle):
    with _controller(tmp_path, tmp_path / "final") as (controller, scan):
        final = tmp_path / "final" / "one"
        stage = tmp_path / "one" / "stage"
        remote = tmp_path / "one" / "remote"
        name = "target.bin"
        key = ModelFile.build_file_id(name, "one")
        (remote / name).write_bytes(b"source" * 24)
        (final / "a-hold").mkdir()
        local = controller._Controller__local_scan_process
        backend = controller._Controller__lftp
        with _denied(final / (name if obstacle == "denied" else "unrelated")):
            scan()
            row = controller._Controller__model.get_file(key)
            assert not controller.scans.reconciled("one")
            if obstacle != "denied":
                assert controller.scans.observation("local", "one", name).state == "absent"
            if obstacle == "final":
                (final / name).write_bytes(b"existing")
            elif obstacle == "stage":
                (stage / name).write_bytes(b"new")
            elif obstacle == "sidecar":
                (stage / (name + ".lftp-pget-status")).write_text("size=144\n0.pos=20\n")
            with _during_local_scan(local, "a-hold"):
                controller.process()
                assert controller.scans.blocked(row)
                replies = _submit(controller, Controller.Command.Action.QUEUE, key)
                deadline = time.monotonic() + 1
                while not replies and time.monotonic() < deadline:
                    controller.process()
                    time.sleep(.005)
                if obstacle is None:
                    assert replies == ["ok"]
                    assert backend.queue.call_count == 1
                else:
                    assert len(replies) == 1 and replies[0][1] == 409
                    assert not backend.queue.called


@pytest.mark.skipif(not os.path.isdir("/dev/shm"), reason="requires separate Linux filesystems")
@pytest.mark.parametrize("change", ["none", "in_progress", "context", "destination", "claim", "malformed"])
def test_manual_requeue_after_removing_a_placed_file_during_partial_refresh(tmp_path, change):
    from controller import retirement_journal

    with tempfile.TemporaryDirectory(dir="/dev/shm") as output, _controller(tmp_path, Path(output)) as (controller, scan):
        final, stage, remote = Path(output) / "one", tmp_path / "one" / "stage", tmp_path / "one" / "remote"
        name = "target.bin"
        key = ModelFile.build_file_id(name, "one")
        (remote / name).write_bytes(b"source" * 24)
        (final / "a-hold").mkdir()
        shutil.copy2(remote / name, stage / name)
        with _denied(final / "unrelated"):
            scan()
            deadline = time.monotonic() + 3
            while (stage / name).exists() and time.monotonic() < deadline:
                controller.process()
                time.sleep(.005)
            assert (final / name).read_bytes() == (remote / name).read_bytes()
            journal, context = controller._placement_paths.journal(
                name, "one", str(stage / name), str(final / name), (str(stage), str(final)),
            )
            previous = retirement_journal.read(journal)
            assert previous and previous["phase"] == "settled" and previous["context"] == context
            scan()
            (final / name).unlink()
            scan()
            row = controller._Controller__model.get_file(key)
            assert not row.local_present and not controller.scans.awaiting_local_scan(row)
            if change == "in_progress":
                retirement_journal.write(journal, {**previous, "phase": "deleting"})
            elif change == "context":
                retirement_journal.write(journal, {**previous, "context": ["other"]})
            elif change == "destination":
                retirement_journal.write(journal, {**previous, "destination": str(final / "elsewhere")})
            elif change == "claim":
                Path(previous["claim"]).write_bytes(b"occupied")
            elif change == "malformed":
                Path(journal).write_bytes(b"{")
            before = Path(journal).read_bytes()
            with _during_local_scan(controller._Controller__local_scan_process, "a-hold"):
                controller.process()
                assert controller.scans.blocked(row)
                assert (controller.scans.missing(row, probe=True) is not None) == (change == "none")
                assert Path(journal).read_bytes() == before
                replies = _submit(controller, Controller.Command.Action.QUEUE, key)
                deadline = time.monotonic() + 2
                while not replies and time.monotonic() < deadline:
                    controller.process()
                    time.sleep(.005)
                if change == "none":
                    assert replies == ["ok"]
                    assert controller._Controller__lftp.queue.call_count == 1
                else:
                    assert len(replies) == 1 and replies[0][1] == 409
                    assert not controller._Controller__lftp.queue.called
                    assert Path(journal).read_bytes() == before


@pytest.mark.skipif(not os.path.isdir("/dev/shm"), reason="requires separate Linux filesystems")
@pytest.mark.parametrize("blocked", [None, ".Trash", "mixed/private", "mixed"])
def test_scoped_child_placement(tmp_path, blocked):
    with tempfile.TemporaryDirectory(dir="/dev/shm") as output, _controller(tmp_path, Path(output)) as (controller, scan):
        final = Path(output) / "one"
        stage = tmp_path / "one" / "stage"
        remote = tmp_path / "one" / "remote"
        for root in (final, stage, remote):
            (root / "mixed").mkdir()
        (final / "mixed" / "existing").write_bytes(b"keep")
        relative = "mixed/new.zip"
        (remote / relative).write_bytes(b"verified payload")
        (remote / "mixed" / "remaining.bin").write_bytes(b"pending")
        shutil.copy2(remote / relative, stage / relative)
        expected = hashlib.sha256((stage / relative).read_bytes()).digest()
        key = ModelFile.build_file_id("mixed", "one")
        events = []
        with _denied(final / blocked if blocked else Path(output) / "outside"), \
                patch.object(ChildTrace, "authority", lambda _, row, decision: events.append(decision.reason)):
            scan()
            assert controller.scans.reconciled("two")
            assert controller.scans.reconciled("one") == (blocked is None)
            assert "one" in controller.scan_authority.remote
            if blocked == "mixed":
                assert (stage / relative).exists()
                assert "reconciled_both_sides" not in events
                return
            assert (key, "new.zip") in controller._Controller__model_builder.get_finalizable_staging_leaf_candidates()
            assert "reconciled_both_sides" in events
            deadline = time.monotonic() + 3
            while (stage / relative).exists() and time.monotonic() < deadline:
                controller.process()
                time.sleep(0.005)
            assert not (stage / relative).exists()
            assert hashlib.sha256((final / relative).read_bytes()).digest() == expected
            assert (final / "mixed" / "existing").read_bytes() == b"keep"

@pytest.mark.skipif(not os.path.isdir("/dev/shm"), reason="requires separate Linux filesystems")
@pytest.mark.parametrize("blocked,prepared", [(".Trash", False), ("ordinary", True), ("mixed/denied", False),
                                              ("blocked-peer", False)])
def test_mixed_folder_queue_through_private_copy(tmp_path, blocked, prepared):
    with tempfile.TemporaryDirectory(dir="/dev/shm") as output, _controller(tmp_path, Path(output)) as (controller, scan):
        final = Path(output) / "one"
        stage = tmp_path / "one" / "stage"
        remote = tmp_path / "one" / "remote"
        for root in (final, stage, remote):
            (root / "mixed").mkdir()
        for index in range(4):
            (final / "mixed" / f"existing-{index}").write_bytes(b"keep")
        relative = "mixed/new.zip"
        (remote / relative).write_bytes(b"verified payload")
        expected = hashlib.sha256((remote / relative).read_bytes()).digest()
        key = ModelFile.build_file_id("mixed", "one")
        events = []
        copy = placement_publication.copy_regular_file_to_temporary
        original = PrivateMoveCopy._finish_preparation
        ready = Event()

        def finished(owner, job, *args):
            original(owner, job, *args)
            if job.ready:
                ready.set()

        with _denied(final / blocked), patch.object(PrivateMoveCopy, "_finish_preparation", finished), \
                patch.object(ChildTrace, "authority",
                lambda _, row, decision: events.append(decision.reason)), \
                patch.object(placement_publication, "copy_regular_file_to_temporary", wraps=copy) as copies:
            scan()
            assert not controller.scans.reconciled("one")
            queue_id = key if "/" not in blocked else ModelFile.build_file_id(relative, "one")
            queued = _submit(controller, Controller.Command.Action.QUEUE, queue_id)
            for _ in range(3):
                controller.process()
                if queued:
                    break
                scan()
            assert queued == ["ok"]
            assert controller._Controller__lftp.queue.call_count == 1
            running = LftpJobStatus(1, LftpJobStatus.Type.MIRROR if queue_id == key else LftpJobStatus.Type.PGET,
                                    LftpJobStatus.State.RUNNING, "mixed" if queue_id == key else relative, "")
            running.path_pair_id = "one"
            running.total_transfer_state = LftpJobStatus.TransferState(8, 16, 8, 16, 1)
            controller._Controller__lftp.status.return_value = [running]
            controller._lftp_status.next_poll_at = None
            controller.process()
            parent = controller._Controller__model.get_file(key)
            row = parent if queue_id == key else next(row for row in parent.iter_children() if row.file_id == queue_id)
            assert row.state == ModelFile.State.DOWNLOADING
            shutil.copy2(remote / relative, stage / relative)
            controller._Controller__lftp.status.return_value = []
            controller._lftp_status.next_poll_at = None
            controller.process()
            scan()
            if prepared:
                deadline = time.monotonic() + 2
                while not ready.wait(0.01) and time.monotonic() < deadline:
                    controller.process()
                assert ready.is_set(), (events[:5], copies.call_count)
                payload, = (final / "mixed").glob("*/payload")
                assert not (final / relative).exists()
                assert hashlib.sha256(payload.read_bytes()).digest() == expected
                assert hashlib.sha256((stage / relative).read_bytes()).digest() == expected
                assert copies.call_count == 1
                scan()
            deadline = time.monotonic() + 3
            while (stage / relative).exists() and time.monotonic() < deadline:
                controller.process()
                time.sleep(0.005)
            assert not (stage / relative).exists(), (events[:5], copies.call_count)
            assert hashlib.sha256((final / relative).read_bytes()).digest() == expected
            assert copies.call_count == 1
            if blocked == "blocked-peer":
                (final / "a-slow").mkdir()
                scanner = controller._Controller__local_scan_process
                progress = controller.scans.evidence().progressive
                assert progress.has_root_move_invalidation("one", "mixed")
                with _during_local_scan(scanner, "a-slow"):
                    for _ in range(4):
                        controller.process()
                    current, = controller.get_model_root_updates("one", [key])["records"]
                    assert not controller.scans.reconciled("one")
                    assert not progress.has_root_move_invalidation("one", "mixed")
                    root, session, generation = progress.current_root_scan_source_with_proof("one", "mixed")
                    assert generation == scanner.generation and session == scanner.session_token
                    assert controller._Controller__model_builder.has_current_local_root_scan_proof(
                        key, session, generation, expected_source=root,
                    )
                    assert current["state"] == "downloaded"
                    assert not current["final_move_pending"] and not current["final_move_active"]
            for _ in range(2):
                scan()
            assert controller._Controller__lftp.queue.call_count == 1
            assert copies.call_count == 1
            for index in range(4):
                assert (final / "mixed" / f"existing-{index}").read_bytes() == b"keep"
            record, = controller.get_model_root_updates("one", [key])["records"]
            assert not record["final_move_pending"]
            assert not list((final / "mixed").glob("*/payload"))


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
@pytest.mark.parametrize("blocked, warning", [
    (".Trash", False), (".private", False), (".private/denied", False), ("folder/denied", True),
])
def test_readable_inventory_skips_local_gaps_without_granting_absence(tmp_path, caplog, blocked, warning):
    with _controller(tmp_path, tmp_path / "final") as (controller, scan):
        final = tmp_path / "final" / "one"
        denied = final / blocked
        denied.mkdir(parents=True)
        (denied / "item").write_bytes(b"old")
        (final / ".visible").write_bytes(b"ok")
        (final / "folder").mkdir(exist_ok=True)
        (final / "folder/readable").write_bytes(b"hello")
        remote = tmp_path / "one" / "remote" / blocked
        remote.mkdir(parents=True)
        (remote / "item").write_bytes(b"old")
        builder = controller._Controller__model_builder

        def verify_library(count, size):
            library = builder.local_library_inventory_snapshot()[1]["one"]
            assert (library.state, library.file_count, library.size) == ("up_to_date", count, size)
            assert controller.scans.reconciled("two")
            assert not controller._Controller__lftp.queue.called

        for _ in range(2):
            caplog.clear()
            with _denied(denied):
                for _ in range(2):
                    scan()
                    verify_library(2, 7)
                    assert not controller.scans.reconciled("one")
                    assert controller.scans.observation("local", "one", blocked + "/item") is None
                    assert controller.scans.observation("local", "one", "folder/readable").state == "present"
                    assert controller.scans.observation("local", "one", "folder/absent").state == "absent"
            messages = [row.getMessage() for row in caplog.records
                        if row.levelno >= 30 and "scanner" in row.name.lower()]
            assert messages == (["Permission denied while enumerating a scan directory"] if warning else [])
            scan()
            verify_library(3, 10)
            assert controller.scans.reconciled("one")


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
@pytest.mark.parametrize("blocked", [".Trash", "ordinary/denied"])
def test_scoped_refresh_never_publishes_a_provisional_denial(tmp_path, blocked):
    with _controller(tmp_path, tmp_path / "final") as (controller, scan):
        final = tmp_path / "final" / "one"
        (final / "item").write_bytes(b"old")
        (final / ".Recycle.Bin").mkdir()
        updater = controller._Controller__updater
        before_settlement = updater._apply_worker_results
        builder = controller._Controller__model_builder
        snapshots = []

        def observe(*args, **kwargs):
            snapshots.append(builder.local_library_inventory_snapshot()[1]["one"])
            return before_settlement(*args, **kwargs)

        with _denied(final / blocked):
            scan()
            with patch.object(updater, "_apply_worker_results", observe):
                for size in (5, 6):
                    (final / "item").write_bytes(b"x" * size)
                    controller.scans.prioritize_path_pair_scan("one")
                    scan()
                    current = builder.local_library_inventory_snapshot()[1]["one"]
                    assert (current.state, current.file_count, current.size) == ("up_to_date", 1, size)
                    assert not controller.scans.reconciled("one")
                    assert controller.scans.observation("local", "one", blocked + "/item") is None
            assert [(row.state, row.size) for row in snapshots] == [("up_to_date", 3), ("up_to_date", 5)]
            assert controller.scans.reconciled("two")
            assert not controller._Controller__lftp.queue.called


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
@pytest.mark.parametrize("failure", ["adoption", "superseded", "aborted"])
def test_unsettled_readable_survey_fails_closed_in_the_same_turn(tmp_path, failure):
    with _controller(tmp_path, tmp_path / "final") as (controller, scan):
        final = tmp_path / "final" / "one"
        (final / "item").write_bytes(b"old")
        scan()
        (final / "item").write_bytes(b"changed")
        builder = controller._Controller__model_builder
        updater = controller._Controller__updater
        with _denied(final / ".Trash"):
            if failure == "adoption":
                with patch.object(builder, "adopt_local_root_scan_sources", side_effect=RuntimeError("reject")):
                    scan()
            elif failure == "superseded":
                with patch("controller.scan_commit.current_pair_scan_cohort", return_value=None):
                    scan()
            else:
                controller._Controller__local_scan_process.run_loop()
                with patch.object(updater, "_apply_worker_results", side_effect=RuntimeError("abort")):
                    with pytest.raises(RuntimeError, match="abort"):
                        updater.update()
            current = builder.local_library_inventory_snapshot()[1]["one"]
            assert (current.state, current.file_count, current.size) == ("stale", 1, 3)
            assert not controller.scans.reconciled("one")
            assert not controller._Controller__lftp.queue.called
            scan()
            recovered = builder.local_library_inventory_snapshot()[1]["one"]
            assert (recovered.state, recovered.size) == ("up_to_date", 7)


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
def test_hidden_descendant_does_not_consume_the_ordinary_denial_warning(tmp_path, caplog):
    with _controller(tmp_path, tmp_path / "final") as (controller, scan):
        final = tmp_path / "final" / "one"
        hidden = final / ".private" / "readable"
        hidden.mkdir(parents=True)
        (hidden / "keep").write_bytes(b"keep")
        with _denied(hidden / "denied"):
            scan()
            assert controller.scans.observation("local", "one", ".private/readable/denied") is None
            assert controller.scans.observation("local", "one", ".private/readable/keep").state == "present"
            assert not [r for r in caplog.records if r.name == "SystemScanner"]
            with _denied(final / "ordinary"):
                scan()
                assert controller.scans.observation("local", "one", "ordinary") is None
                warnings = [r for r in caplog.records if r.name == "SystemScanner" and r.levelno >= 30]
                assert len(warnings) == 1
                assert warnings[0].getMessage() == "Permission denied while enumerating a scan directory"
                assert not controller.scans.reconciled("one")
                library = controller._Controller__model_builder.local_library_inventory_snapshot()[1]["one"]
                assert (library.file_count, library.size, library.state) == (1, 4, "up_to_date")


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
@pytest.mark.parametrize("obstacle", ["namespace", "root", "io"])
def test_incomplete_census_cannot_replace_verified_inventory(tmp_path, obstacle):
    with _controller(tmp_path, tmp_path / "final") as (controller, scan):
        final = tmp_path / "final" / "one"
        (final / "item").write_bytes(b"old")
        (final / ".private").mkdir()
        (final / "later").mkdir()
        scan()
        (final / "item").write_bytes(b"changed")
        original = os.scandir
        visits = 0

        def blocked(path):
            nonlocal visits
            if not isinstance(path, int):
                if Path(path) == final:
                    visits += 1
                    if obstacle == "root" or (obstacle == "namespace" and visits > 1):
                        raise PermissionError(13, "access denied", path)
                if Path(path) == final / ".private":
                    raise PermissionError(13, "access denied", path)
                if obstacle == "io" and Path(path) == final / "later":
                    raise OSError(5, "I/O error", path)
            return original(path)

        with patch("os.scandir", side_effect=blocked):
            scan()
        builder = controller._Controller__model_builder
        library = builder.local_library_inventory_snapshot()[1]["one"]
        assert library.size == 3 and library.state != "up_to_date"
        assert not controller.scans.reconciled("one")
        assert controller.scans.reconciled("two")
        assert controller.scans.observation("local", "one", "missing") is None
        scan()
        assert builder.local_library_inventory_snapshot()[1]["one"].size == 7
        assert controller.scans.reconciled("one")


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
def test_access_reversal_preserves_only_display_and_rejects_late_generations(tmp_path):
    with _controller(tmp_path, tmp_path / "final") as (controller, scan):
        final = tmp_path / "final" / "one"
        remote = tmp_path / "one" / "remote"
        for root in (".Trash", "ordinary", "also-denied"):
            for parent in (final, remote):
                (parent / root).mkdir()
                (parent / root / "item").write_bytes(b"old")
        scan()
        scanner = controller._Controller__local_scan_process
        scanner.run_loop()
        late = scanner.pop_results()
        assert late and late[-1].is_full_snapshot
        (final / ".Trash" / "item").write_bytes(b"fresh")
        with _denied(final / "ordinary"), _denied(final / "also-denied"):
            scan()
            scans = controller.scans
            key = ModelFile.build_file_id("ordinary", "one")
            builder = controller._Controller__model_builder
            library = builder.local_library_inventory_snapshot()[1]["one"]
            assert (library.state, library.file_count, library.size) == ("up_to_date", 1, 5)
            assert scans.reconciled("two") and not scans.reconciled("one")
            assert scans.observation("local", "one", ".Trash/item").state == "present"
            assert scans.observation("local", "one", ".Trash/missing").state == "absent"
            assert scans.observation("local", "one", "unlisted").state == "absent"
            assert scans.observation("local", "one", "also-denied/item") is None
            assert scans.observation("local", "one", "ordinary") is None
            assert scans.observation("local", "one", "ordinary/item") is None
            assert scans.observation("remote", "one", ".Trash") is None
            assert scans.observation("local", "two", ".Trash") is None
            assert builder.get_local_source_root(key).children[0].size == 3
            assert builder.get_local_source_root(ModelFile.build_file_id(".Trash", "one")).children[0].size == 5
            for event in late:
                scanner._ScannerProcess__publish_result(event)
            controller.process()
            assert not scans.reconciled("one")
            assert scans.observation("local", "one", "ordinary/item") is None
            for action, target in ((Controller.Command.Action.QUEUE, "ordinary/item"),
                                   (Controller.Command.Action.DELETE_LOCAL, "ordinary"),
                                   (Controller.Command.Action.DELETE_REMOTE, "ordinary")):
                replies = _submit(controller, action, ModelFile.build_file_id(target, "one"))
                controller.process()
                assert len(replies) == 1 and replies[0][1] == 409
            assert not controller._Controller__lftp.queue.called
        assert (final / "ordinary" / "item").read_bytes() == b"old"
        (final / "ordinary" / "item").write_bytes(b"changed")
        with _denied(final / ".Trash"):
            scan()
            assert scans.observation("local", "one", ".Trash/item") is None
            assert scans.observation("local", "one", "ordinary/item").state == "present"
            assert builder.get_local_source_root(key).children[0].size == 7
            assert builder.get_local_source_root(ModelFile.build_file_id(".Trash", "one")).children[0].size == 5
        scan()
        assert scans.reconciled("one")
        assert builder.local_library_inventory_snapshot()[1]["one"].state == "up_to_date"
        assert not controller._Controller__lftp.queue.called


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
@pytest.mark.parametrize("role", ["stage", "final"])
def test_failed_metadata_does_not_authorize_absence_or_hide_readable_siblings(tmp_path, role):
    with _controller(tmp_path, tmp_path / "final") as (controller, scan):
        parent = tmp_path / "final" / "one" if role == "final" else tmp_path / "one" / "stage"
        (parent / "nested").mkdir()
        for name in ("ordinary", "checkpoint", "nested/.hidden", "nested/visible", "nested/z-readable", "z-readable"):
            (parent / name).write_bytes(b"data")
        original = os.stat

        def stat(path, *args, **kwargs):
            if isinstance(path, str) and path in (str(parent / "ordinary"), str(parent / "checkpoint.lftp-pget-status")):
                raise PermissionError(13, "access denied", path)
            return original(path, *args, **kwargs)

        from system import SystemScanner
        entry = SystemScanner._SystemScanner__create_system_file

        def read(scanner, row):
            if row.name in (".hidden", "visible"):
                raise PermissionError(13, "access denied", row.path)
            return entry(scanner, row)

        with patch("os.stat", side_effect=stat), patch.object(SystemScanner, "_SystemScanner__create_system_file", read):
            scan()
        scans = controller.scans
        assert not scans.reconciled("one")
        for path in ("ordinary", "checkpoint", "nested/.hidden", "nested/visible", "nested"):
            assert scans.observation("local", "one", path) is None
        for path in ("z-readable", "nested/z-readable"):
            assert scans.observation("local", "one", path).state == "present"
        assert scans.observation("local", "one", "nested/missing").state == "absent"
        scan()
        assert scans.reconciled("one")


@pytest.mark.skipif(not os.path.isdir("/dev/shm"), reason="requires separate Linux filesystems")
def test_successive_children_under_one_incomplete_parent(tmp_path):
    with tempfile.TemporaryDirectory(dir="/dev/shm") as output, _controller(tmp_path, Path(output)) as (controller, scan):
        final = Path(output) / "one" / "mixed"
        stage = tmp_path / "one" / "stage" / "mixed"
        remote = tmp_path / "one" / "remote" / "mixed"
        for root in (final, stage, remote):
            root.mkdir()
        (remote / "remaining.bin").write_bytes(b"remaining")
        with _denied(final / "unknown"):
            for name in ("first", "next"):
                (remote / name).write_bytes(name.encode())
                stage.mkdir(exist_ok=True)
                shutil.copy2(remote / name, stage / name)
                scan()
                deadline = time.monotonic() + 2
                while (stage / name).exists() and time.monotonic() < deadline:
                    controller.process()
                    time.sleep(0.005)
                assert (final / name).is_file()
                assert not (stage / name).exists()
                scan()
                assert controller.scans.observation("local", "one", "mixed") is None
                proof = controller.scans.observation("local", "one", "mixed/" + name)
                assert proof and proof.state == "present"
                assert not next(item for item in proof.root.iter_children() if item.name == name).is_staging


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
def test_unknown_subtree_with_matching_visible_bytes_cannot_claim_completion(tmp_path):
    with _controller(tmp_path, tmp_path / "final") as (controller, scan):
        final = tmp_path / "final" / "one" / "folder"
        remote = tmp_path / "one" / "remote" / "folder"
        for root in (final, remote):
            root.mkdir()
        (remote / "visible").write_bytes(b"known")
        shutil.copy2(remote / "visible", final / "visible")
        key = ModelFile.build_file_id("folder", "one")
        with _denied(final / "unknown"):
            scan()
            controller.process()
            row = controller._Controller__model.get_file(key)
            assert not controller.scans.ready(row)
            assert not controller._Controller__model_builder.has_complete_local_coverage(key)
            assert not row.complete_local_coverage
            assert key not in controller._Controller__persist.downloaded_file_names
            assert key not in controller._Controller__persist.final_move_succeeded_file_names
        scan()
        assert controller._Controller__model_builder.has_complete_local_coverage(key)
        assert controller._Controller__model.get_file(key).complete_local_coverage


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
def test_auto_queue_rechecks_denied_root_once_after_access_returns(tmp_path):
    import logging
    from types import SimpleNamespace
    from common import Config
    from controller import AutoQueue, AutoQueuePersist

    with _controller(tmp_path, tmp_path / "final") as (controller, scan):
        for pair in ("one", "two"):
            (tmp_path / pair / "remote" / "readable").write_bytes(b"remote")
        remote = tmp_path / "one" / "remote" / "blocked"
        remote.mkdir()
        (remote / "item").write_bytes(b"remote")
        blocked = tmp_path / "final" / "one" / "blocked"
        config = Config()
        config.autoqueue.enabled = True
        config.autoqueue.patterns_only = False
        config.autoqueue.auto_extract = False
        config.autoqueue.auto_delete_remote = False
        auto = AutoQueue(SimpleNamespace(logger=logging.getLogger(__name__), config=config, path_pair_manager=None),
                         AutoQueuePersist(), controller)
        with patch.object(controller, "queue_command", wraps=controller.queue_command) as queued:
            with _denied(blocked):
                scan()
                auto.process()
                controller.process()
                auto.process()
                assert {call.args[0].filename for call in queued.call_args_list} == {
                    ModelFile.build_file_id("readable", pair) for pair in ("one", "two")
                }
                assert controller._Controller__lftp.queue.call_count == 2
            # The denied directory is now known to be present. Its initial
            # remote-only row cannot authorize re-downloading occupied paths.
            (blocked / "item").write_bytes(b"local contents")
            scan()
            auto.process()
            controller.process()
            assert queued.call_count == 2
            assert controller._Controller__lftp.queue.call_count == 2
            assert (blocked / "item").read_bytes() == b"local contents"


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
def test_restart_rejects_old_partial_and_requires_fresh_coverage(tmp_path):
    final = tmp_path / "final"
    with _controller(tmp_path, final) as (controller, scan):
        (final / "one" / "old").mkdir()
        (final / "one" / "old" / "payload").write_bytes(b"prior")
        with _denied(final / "one" / "other"):
            scan()
            scanner = controller._Controller__local_scan_process
            scanner.run_loop()
            late = scanner.pop_results()
            assert late[-1].partial["one"]
    with _controller(tmp_path, final) as (controller, scan), _denied(final / "one" / "old"):
        scanner = controller._Controller__local_scan_process
        assert scanner.session_token != late[-1].session_token
        scan()
        for event in late:
            scanner._ScannerProcess__publish_result(event)
        controller.process()
        assert controller.scans.observation("local", "one", "old/payload") is None
        assert controller.scans.observation("local", "one", "other").state == "present"
        assert not controller._Controller__lftp.queue.called


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
def test_active_scan_keeps_readable_progress_across_access_failures(tmp_path):
    scanner = MultiPathActiveScanner({"pair": str(tmp_path)}, use_temp_file=False)
    (tmp_path / "folder").mkdir()
    (tmp_path / "folder" / "visible").write_bytes(b"partial")
    (tmp_path / "sibling").write_bytes(b"active")
    (tmp_path / "blocked").write_bytes(b"active")
    scanner.set_active_files([(name, "pair", "pair") for name in ("folder", "sibling", "blocked")])
    original = os.stat

    def stat(path, *args, **kwargs):
        if path == str(tmp_path / "blocked.lftp-pget-status"):
            raise PermissionError(13, "access denied", path)
        return original(path, *args, **kwargs)

    with _denied(tmp_path / "folder" / "unreadable"), patch("os.stat", side_effect=stat):
        fresh = {row.name: row for row in scanner.scan()}
    assert set(fresh) == {"folder", "sibling"}
    assert fresh["folder"].scan_incomplete and fresh["folder"].size == 7
    assert not fresh["sibling"].scan_incomplete and fresh["sibling"].size == 6
    assert not scanner.pop_malformed_status_only_file_ids()
    recovered = {row.name: row for row in scanner.scan()}
    assert set(recovered) == {"folder", "sibling", "blocked"}
    assert not any(row.scan_incomplete for row in recovered.values())


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
def test_denied_progress_revokes_the_selected_path_before_terminal_failure(tmp_path):
    with _controller(tmp_path, tmp_path / "final") as (controller, scan):
        directory = tmp_path / "final" / "one" / "mixed"
        directory.mkdir()
        (directory / "local").write_bytes(b"keep")
        remote = tmp_path / "one" / "remote" / "mixed"
        remote.mkdir()
        (remote / "new").write_bytes(b"remote")
        scan()
        scanner = controller._Controller__local_scan_process
        with _denied(directory):
            scanner.run_loop()
            events = scanner.pop_results()
            assert events[-1].failed
            denied = next(event for event in events
                          if event.root_scan_outcomes_by_pair.get("one", {}).get("mixed") == (False, True))
            assert not denied.failed
            scanner._ScannerProcess__publish_result(denied)
            controller.process()
            row = controller._Controller__model.get_file(ModelFile.build_file_id("mixed", "one"))
            replies = _submit(controller, Controller.Command.Action.QUEUE, ModelFile.build_file_id("mixed/new", "one"))
            controller.process()
            assert controller.scans.blocked(row)
            assert not controller.scans.unresolved("one", "sibling")
            assert not controller._Controller__lftp.queue.called
            assert len(replies) == 1 and replies[0][1] == 409
            scanner._ScannerProcess__publish_result(events[-1])
            controller.process()
            assert controller.scans.blocked(row)
        scan()
        assert not controller.scans.blocked(row)


@contextmanager
def _during_local_scan(scanner, held_root):
    entered, release = Event(), Event()
    read = SystemScanner.scan_single_if_present

    def hold(owner, name):
        if name == held_root:
            entered.set()
            assert release.wait(5)
        return read(owner, name)

    with patch.object(SystemScanner, "scan_single_if_present", hold), ThreadPoolExecutor(1) as pool:
        future = pool.submit(scanner.run_loop)
        try:
            assert entered.wait(2)
            yield
            assert not future.done()
        finally:
            release.set()
            future.result(2)


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
@pytest.mark.parametrize("same_pair", [True, False], ids=["same", "other"])
def test_manual_folder_queue_during_broad_scan_does_not_wait_for_an_unrelated_root(tmp_path, same_pair):
    # Fill all four ordinary readers for the cross-pair case. Otherwise the
    # directory can complete before Queue, bypassing the wait being exercised.
    peers = ("two", "three", "four", "five")
    pairs = ("one", "two") if same_pair else (*peers, "one")
    with _controller(tmp_path, tmp_path / "final", pair_ids=pairs) as (controller, scan):
        final = tmp_path / "final" / "one"
        remote = tmp_path / "one" / "remote"
        (final / "target").mkdir()
        (final / "target" / "keep").write_bytes(b"untouched")
        (remote / "target").mkdir()
        (remote / "target" / "new").write_bytes(b"remote")
        for pair in (("one",) if same_pair else peers):
            (tmp_path / "final" / pair / "a-hold").mkdir()
        key = ModelFile.build_file_id("target", "one")
        local = controller._Controller__local_scan_process
        backend = controller._Controller__lftp
        with _denied(final / "z-denied"):
            scan()
            assert not controller.scans.reconciled("one")
            with _during_local_scan(local, "a-hold"):
                controller.process()
                row = controller._Controller__model.get_file(key)
                assert not controller.scans.has_proof(row)
                baseline = local.generation
                replies = _submit(controller, Controller.Command.Action.QUEUE, key)
                controller.process()
                assert not replies and not backend.queue.called
                controller._Controller__remote_scan_process.run_loop()
                deadline = time.monotonic() + 2
                while not replies and time.monotonic() < deadline:
                    controller.process()
                    time.sleep(.005)
                assert replies == ["ok"]
                assert local.generation == baseline + 1
                assert backend.queue.call_count == 1
                assert (final / "target" / "keep").read_bytes() == b"untouched"
            local.join(timeout=2)
            for _ in range(5):
                controller.process()
            assert backend.queue.call_count == 1
            assert not controller.scans.reconciled("one")


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
@pytest.mark.parametrize("event", ["denied", "stop"])
def test_selected_queue_scan_rechecks_access_and_cancellation(tmp_path, event):
    with _controller(tmp_path, tmp_path / "final") as (controller, scan):
        final = tmp_path / "final" / "one"
        remote = tmp_path / "one" / "remote"
        for root in (remote, final):
            (root / "target").mkdir()
        (remote / "target" / "new").write_bytes(b"remote")
        (final / "target" / "keep").write_bytes(b"untouched")
        (final / "a-hold").mkdir()
        key = ModelFile.build_file_id("target", "one")
        local = controller._Controller__local_scan_process
        denied = "target" if event == "denied" else "z-denied"
        with _denied(final / denied):
            scan()
            with _during_local_scan(local, "a-hold"):
                controller.process()
                replies = _submit(controller, Controller.Command.Action.QUEUE, key)
                controller.process()
                assert key in controller._Controller__deferred_queue_intents
                if event == "stop":
                    cancelled = _submit(controller, Controller.Command.Action.STOP, key)
                    controller.process()
                    assert cancelled == ["ok"]
                controller._Controller__remote_scan_process.run_loop()
            local.join(timeout=2)
            for _ in range(10):
                controller.process()
            assert len(replies) == 1 and replies[0][1] == 409
            assert not controller._Controller__lftp.queue.called
            assert not local.is_alive()
        assert (final / "target" / "keep").read_bytes() == b"untouched"


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
def test_late_broad_result_cannot_replace_the_selected_directory(tmp_path):
    with _controller(tmp_path, tmp_path / "final") as (controller, scan):
        final = tmp_path / "final" / "one"
        target = final / "first"
        target.mkdir()
        (target / "item").write_bytes(b"old")
        (final / "z-hold").mkdir()
        key = ModelFile.build_file_id("first", "one")
        scanner = controller._Controller__local_scan_process
        builder = controller._Controller__model_builder
        scan()
        with _during_local_scan(scanner, "z-hold"):
            controller.process()
            assert builder.get_local_source_root(key).size == 3
            (target / "item").write_bytes(b"replacement")
            assert scanner.prioritize_directory("one", "first")
            deadline = time.monotonic() + 2
            while time.monotonic() < deadline and builder.get_local_source_root(key).size != 11:
                controller.process()
                time.sleep(.005)
            assert builder.get_local_source_root(key).size == 11
        scanner.join(timeout=2)
        controller.process()
        assert builder.get_local_source_root(key).size == 11
        assert not controller._Controller__lftp.queue.called


@pytest.mark.skipif(not os.path.isdir("/dev/shm"), reason="requires separate Linux filesystems")
def test_prepared_child_settles_during_next_partial_scan(tmp_path):
    with tempfile.TemporaryDirectory(dir="/dev/shm") as output, _controller(tmp_path, Path(output)) as (controller, scan):
        controller._startup_recovery = StartupRecovery()
        final = Path(output) / "one"
        stage = tmp_path / "one" / "stage"
        remote = tmp_path / "one" / "remote"
        for root in (final, stage, remote):
            (root / "mixed").mkdir()
        (final / "z-last").mkdir()
        for index in range(85):
            (final / "mixed" / f"existing-{index}").write_bytes(b"keep")
        relative = "mixed/new.zip"
        (remote / relative).write_bytes(b"verified payload")
        shutil.copy2(remote / relative, stage / relative)
        key = ModelFile.build_file_id("mixed", "one")
        events, results = [], []
        scanner = controller._Controller__local_scan_process
        copy = placement_publication.copy_regular_file_to_temporary
        original = PrivateMoveCopy._finish_preparation
        ready = Event()

        def finished(owner, job, *args):
            original(owner, job, *args)
            if job.ready:
                ready.set()

        with _denied(final / "blocked"), patch.object(PrivateMoveCopy, "_finish_preparation", finished), \
                patch.object(ChildTrace, "authority", lambda _, row, decision: events.append(decision.reason)), \
                patch.object(ChildTrace, "result", lambda _, row, result, *args: results.append(result.name)), \
                patch.object(placement_publication, "copy_regular_file_to_temporary", wraps=copy) as copies:
            scan()
            assert not controller._startup_recovery.recovered("one")
            assert not controller.scans.reconciled("one")
            assert events == ["reconciled_both_sides"] and results == ["DEFERRED"]
            assert ready.wait(2)
            payload, = (final / "mixed").glob("*/payload")
            assert payload.read_bytes() == (stage / relative).read_bytes()
            assert not (final / relative).exists()
            with _during_local_scan(scanner, "z-last"):
                assert controller.scans.observation("local", "one", relative) is None
                controller.process()
                current = controller.scans.evidence()
                root, session, generation = current.progressive.current_root_scan_source_with_proof("one", "mixed")
                assert current.builder.has_current_local_root_scan_proof(key, session, generation, expected_source=root)
                assert generation == scanner.generation
                assert not controller.scans.reconciled("one")
                assert events[-1] == "reconciled_both_sides"
                assert not (stage / relative).exists()
            assert (final / relative).read_bytes() == b"verified payload"
            assert not payload.exists()
            for _ in range(2):
                scan()
            assert copies.call_count == 1
            assert not controller._Controller__lftp.queue.called
            assert all((final / "mixed" / f"existing-{index}").read_bytes() == b"keep" for index in range(85))
            record, = controller.get_model_root_updates("one", [key])["records"]
            assert not record["final_move_pending"]


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
def test_progressive_child_needs_current_proof_and_idle_leaf(tmp_path):
    _exercise_progressive_child_retirement(tmp_path, restore_before_read=False)


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
def test_retirement_reader_can_cover_the_child_after_access_returns(tmp_path):
    _exercise_progressive_child_retirement(tmp_path, restore_before_read=True)


def _exercise_progressive_child_retirement(tmp_path, *, restore_before_read):
    with _controller(tmp_path, tmp_path / "final") as (controller, scan):
        final = tmp_path / "final" / "one"
        stage = tmp_path / "one" / "stage"
        remote = tmp_path / "one" / "remote"
        for root in (final, stage, remote):
            (root / "mixed").mkdir()
        (final / "z-last").mkdir()
        relative = "mixed/new.zip"
        (remote / relative).write_bytes(b"verified payload")
        scanner = controller._Controller__local_scan_process
        running = LftpJobStatus(1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, relative, "")
        running.path_pair_id = "one"
        running.total_transfer_state = LftpJobStatus.TransferState(8, 16, 8, 16, 1)
        controller._Controller__lftp.status.return_value = [running]
        decisions = []
        scans = controller.scans
        with _denied(final / "blocked"), patch.object(
                ChildTrace, "authority", lambda _, row, decision: decisions.append(decision.reason)):
            scan()
            shutil.copy2(remote / relative, stage / relative)
            with _during_local_scan(scanner, "z-last"):
                controller.process()
                assert scans.child_covered("one", relative) == (True, True)
                assert scans.child_covered("one", "mixed/absent") == (False, True)
                assert not scans.path_ready("one", relative)
                assert decisions[-1] == "active_leaf_transfer"
                assert (stage / relative).exists() and not (final / relative).exists()
                local = scans.evidence().progressive
                token = local.begin_root_invalidation("one", "mixed", scanner.generation)
                assert scans.child_covered("one", relative) == (False, True)
                local.finish_root_invalidation("one", "mixed", token, False)
                assert scans.child_covered("one", relative) == (True, True)

            # Retiring the transfer starts a selected reader alongside the ordinary
            # scan. Finishing the ordinary scan alone does not drain that reader.
            entered, release = Event(), Event()
            select = MultiPathLocalScanner.selected_pair

            def delayed_select(owner, pair, roots):
                assert (pair, roots) == ("one", ("mixed",))
                entered.set()
                assert release.wait(5)
                return select(owner, pair, roots)

            with patch.object(MultiPathLocalScanner, "selected_pair", delayed_select), ExitStack() as denial:
                denial.enter_context(_denied(final / "mixed"))
                try:
                    with _during_local_scan(scanner, "z-last"):
                        generation = scanner.generation
                        assert scans.child_covered("one", relative) == (False, True)
                        controller._Controller__lftp.status.return_value = []
                        controller._lftp_status.next_poll_at = None
                        controller.process()
                        assert entered.wait(2)
                        assert scans.child_covered("one", relative) == (False, True)
                        assert decisions[-1] == "local_unreconciled"
                        assert (stage / relative).exists()
                    if restore_before_read:
                        denial.close()
                finally:
                    release.set()
                    scanner.join(2)
                assert not scanner.is_alive()
                assert scanner.generation == generation + 1

            assert not (final / relative).exists()
            controller.process()
            survey = scans.evidence().partial["local", "one"]
            assert survey.token == (scanner.session_token, generation + 1)
            assert scans.child_covered("one", relative) == (restore_before_read, True)
            assert (stage / relative).read_bytes() == (remote / relative).read_bytes() == b"verified payload"
            assert not (final / relative).exists()
            assert not controller._Controller__lftp.queue.called
