import errno
import os
from collections import Counter
from types import SimpleNamespace
import time
from unittest.mock import Mock

import pytest

from common.exclude_patterns import ExactPathExclusion
from common.path_pair import PathPair
from controller.controller_persist import ControllerPersist
from controller.startup_resume import (
    StartupCheckpointDecision, StartupRecovery, StartupRecoveryOwners, StartupRecoveryScope, StartupStageListing,
    recover_startup_scope, safe_recovery_staging_entry,
)
from model import ModelFile
from model.transfer import TransferCounters, TransferKind, TransferStatus
from system import SystemFile


def _source(name, pair, *, folder=False):
    source = SystemFile(name, 10, folder, mtime_ns=1_700_000_000_000_000_000)
    source.path_pair_id = pair
    return source


def test_startup_recovery_retries_one_scope_without_reopening_its_peer():
    recovery = StartupRecovery()
    selected, peer = _source("file", "selected"), _source("file", "peer")
    enabled = {"selected", "peer"}
    assert recovery.pending(enabled) == enabled
    assert recovery.inspect(enabled, (selected, peer), selected={"selected"}) == {"selected": [selected]}
    recovery.finish({"selected"})
    assert not recovery.complete
    assert recovery.inspect(enabled, (selected, peer)) == {"peer": [peer]}
    recovery.finish({"peer"})
    assert recovery.complete

    recovery.retry("selected")
    assert not recovery.complete
    assert recovery.recovered("peer")
    assert recovery.inspect(enabled, (selected, peer)) == {"selected": [selected]}
    recovery.finish({"selected"})
    assert recovery.complete


def test_startup_recovery_uses_the_legacy_scope_only_without_named_pairs():
    recovery = StartupRecovery()
    named, legacy = _source("file", "named"), _source("file", None)
    assert recovery.inspect((), (named, legacy), selected={"named"}) == {}
    assert not recovery.complete
    assert recovery.inspect((), (named, legacy)) == {None: [legacy]}
    recovery.finish({None})
    assert recovery.complete
    assert recovery.pending({"named"}) == {"named"}


@pytest.mark.parametrize("stage", ("awaiting", "error", "replaced"))
def test_unready_stage_does_not_expand_remote_descendants_or_read_ownership(tmp_path, stage):
    source = Mock(spec=SystemFile, name="selected")
    source.is_dir = True
    scope = StartupRecoveryScope("selected", [source], frozenset(), str(tmp_path), Mock(spec_set=[]), str(tmp_path))
    listings = {
        "awaiting": {},
        "error": {"selected": OSError("listing unavailable")},
        "replaced": {"selected": StartupStageListing(str(tmp_path / "old"), (0, 0, 0, 0), (), ())},
    }[stage]
    read_owned, safe_entry, folder, submit = (Mock() for _ in range(4))

    result = recover_startup_scope(
        scope, listings, ControllerPersist(), Counter(), read_owned=read_owned,
        safe_entry=safe_entry, saved_folder=folder, submit=submit,
    )

    assert result is False if stage == "awaiting" else isinstance(result, OSError)
    source.iter_children.assert_not_called()
    for callback in (read_owned, safe_entry, folder, submit):
        callback.assert_not_called()


def test_startup_scope_keeps_saved_folder_stop_and_transfer_ownership_exact(tmp_path):
    stage, final = tmp_path / "stage", tmp_path / "final"
    stage.mkdir()
    final.mkdir()
    selected = "selected"
    folders = ["saved", "stopped", "busy"]
    files = ["resume", "stopped-file", "busy-file", "finished"]
    roots = [_source(name, selected, folder=True) for name in folders]
    roots += [_source(name, selected) for name in files]
    for name in files:
        (stage / f"{name}.lftp").write_bytes(b"partial")
    markers = ControllerPersist()
    markers.stopped_file_names = {
        ModelFile.build_file_id("stopped/child", selected), ModelFile.build_file_id("stopped-file", selected),
        ModelFile.build_file_id("saved", "peer"), ModelFile.build_file_id("resume", "peer"),
    }
    markers.downloaded_file_names = {ModelFile.build_file_id("finished", selected)}
    pair_config = PathPair("/remote", str(final), name=selected, id=selected)
    scope = StartupRecoveryScope(selected, roots, frozenset(folders), str(stage), pair_config, str(final))
    folder, submit = Mock(), Mock(return_value=True)
    counts = Counter()

    assert recover_startup_scope(
        scope, None, markers, counts, read_owned=lambda pair: {"busy/child", "busy-file"},
        safe_entry=safe_recovery_staging_entry, saved_folder=folder, submit=submit,
    ) is True

    assert {call.args for call in folder.call_args_list} == {
        ("selected", "saved", True), ("selected", "stopped", False), ("selected", "busy", False),
    }
    submit.assert_called_once()
    checkpoint, pair, stage_path, remote = submit.call_args.args
    assert (checkpoint.target, pair, stage_path, remote) == ("resume", selected, str(stage), "/remote")
    assert counts == {
        StartupCheckpointDecision.ADMIT: 1, StartupCheckpointDecision.STOPPED: 1,
        StartupCheckpointDecision.OWNED: 1, StartupCheckpointDecision.SKIP: 1,
    }


@pytest.fixture
def saved_pairs(tmp_path, request):
    from lftp import Lftp
    from controller.scan.local_scanner import LocalScanner
    from controller.scan.multi_path_scanner import MultiPathLocalScanner
    from controller.scan.scanner_process import ScannerProcess
    from .test_private_copy_controller_isolation import _fixture_controller

    controller = _fixture_controller(tmp_path)
    updater = controller._Controller__updater
    builder = controller._Controller__model_builder
    placed_pair = getattr(request, "param", None)
    pairs, stages, local, remote = {}, {}, [], []
    for key in ("first", "second"):
        final, stage, source = (tmp_path / key / side for side in ("final", "stage", "remote"))
        for directory in (final, stage, source):
            (directory / "same").mkdir(parents=True)
        (source / "same" / "leaf").write_bytes(b"payload")
        if placed_pair == key:
            for root in (source, final):
                established = root / "same" / "placed"
                established.write_bytes(b"done")
                os.utime(established, (1700000200, 1700000200))
        (stage / "same" / "leaf.lftp").write_bytes(b"pa")
        pairs[key] = PathPair(str(source), str(final), name=key, id=key)
        stages[key] = str(stage)
        local.append(LocalScanner(str(final), False, staging_path=str(stage), path_pair_id=key))
        remote.append(LocalScanner(str(source), False, path_pair_id=key))
    controller._Controller__path_pairs_by_id = pairs
    controller._Controller__path_pair_staging_paths = stages
    cfg = controller._Controller__context.config.lftp
    cfg.use_temp_file = True
    cfg.num_max_connections_per_dir_file = 1
    cfg.protocol, cfg.remote_address, cfg.remote_port, cfg.remote_username = "sftp", "test", 22, "test"
    controller._Controller__context.config.general.exclude_patterns = ""
    controller._Controller__explicit_staging_path_configured = True
    backend = controller._Controller__lftp = Mock(spec=Lftp)
    backend.last_status_poll_healthy = True
    backend._status_with_private_census.return_value = ([], True, True)
    backend.status.return_value = []
    scans = [ScannerProcess(MultiPathLocalScanner(group), 0, False) for group in (local, remote)]
    controller._Controller__local_scan_process, controller._Controller__remote_scan_process = scans
    try:
        # Seed production accumulators and model with one real completed scan of both pairs.
        for scanner in scans:
            scanner.run_loop()
        updater.update()
        for key in pairs:
            assert controller.scans.reconciled(key)
            file_id = ModelFile.build_file_id("same", key)
            assert builder.get_remote_source_root(file_id).size == (11 if placed_pair == key else 7)
            identity = controller._folder_resume().identity(controller._Controller__model.get_file(file_id))
            assert identity is not None
            controller._Controller__persist.folder_resume_intents[file_id] = identity
        controller._startup_recovery = StartupRecovery()
        yield controller, scans
    finally:
        controller.exit()
        for scanner in scans:
            scanner.close_queues()


@pytest.mark.parametrize("wait", ["unknown", "binding", "superseded"])
def test_pair_recovery_rechecks_deferred_admission_without_another_scan(saved_pairs, monkeypatch, wait):
    """A missing wakeup cannot bypass the current pair generation or drop valid work."""
    controller, scans = saved_pairs
    updater = controller._Controller__updater
    builder = controller._Controller__model_builder
    pairs = controller._Controller__path_pairs_by_id
    recovery = controller._startup_recovery
    enqueued = []
    monkeypatch.setattr(controller, "queue_command", enqueued.append)
    if wait == "unknown":
        builder.set_unknown_local_path_pair_ids({"second"})
    wave = SimpleNamespace(drain=SimpleNamespace(local=None, remote=SimpleNamespace(failed=False)))
    updater._recover_startup(wave, set(pairs), None, builder)
    if wait == "binding":
        # The authority changed after the request but before starting the I/O.
        with monkeypatch.context() as context:
            context.setattr(controller._path_pair_refresh, "requested", True)
            updater._ModelUpdater__advance_startup_stage_reads()
    if wait == "superseded":
        with scans[1].root_scan_admission_lock:
            scans[1]._ScannerProcess__admit_scan_generation_locked({"second"})
    if wait == "unknown":
        builder.set_unknown_local_path_pair_ids(set())
    # No new scanner result arrives. Each turn must use current pair authority.
    deadline = time.monotonic() + 1
    while not recovery.complete and time.monotonic() < deadline:
        updater.update()
        if wait == "superseded" and recovery.recovered("first"):
            break
        time.sleep(0.005)
    for _ in range(2):
        updater.update()
    expected = {"first"} if wait == "superseded" else set(pairs)
    assert sorted(command.filename for command in enqueued) == sorted(
        ModelFile.build_file_id("same", key) for key in expected)
    assert all(command.origin == "startup_recovery" for command in enqueued)
    assert recovery.pending(pairs) == set(pairs) - expected


def test_second_saved_folder_reaches_engine_while_first_is_still_running(saved_pairs):
    """A two-slot engine can start both resumed folders with no further scan or completion."""
    controller, _ = saved_pairs
    backend = controller._Controller__lftp
    updater = controller._Controller__updater
    builder = controller._Controller__model_builder
    pairs = controller._Controller__path_pairs_by_id
    running = {}

    def start(name, is_dir, remote_base_dir_path, **_):
        assert is_dir and len(running) < 2
        pair = next(key for key, cfg in pairs.items() if cfg.remote_path == remote_base_dir_path)
        row = TransferStatus(len(running) + 1, TransferKind.FOLDER_WORK, TransferStatus.State.RUNNING, name)
        row.path_pair_id = pair
        row.total_transfer_state = TransferCounters(3, 7, 42, 1, 4)
        running[pair] = row
        return True

    backend.queue.side_effect = start
    backend._status_with_private_census.side_effect = lambda **_: (list(running.values()), True, True)
    builder.set_unknown_local_path_pair_ids({"second"})
    wave = SimpleNamespace(drain=SimpleNamespace(local=None, remote=SimpleNamespace(failed=False)))
    updater._recover_startup(wave, set(pairs), None, builder)

    def settle(count):
        deadline = time.monotonic() + 2
        while len(running) < count and time.monotonic() < deadline:
            controller.runtime_turn.run()
            time.sleep(0.005)

    settle(1)
    assert set(running) == {"first"}
    builder.set_unknown_local_path_pair_ids(set())
    settle(2)
    assert set(running) == set(pairs)
    assert backend.queue.call_count == 2
    assert controller._startup_recovery.complete


def test_admission_recheck_stops_at_inspection_and_never_uses_legacy_health_from_an_old_turn():
    recovery = StartupRecovery()
    enabled = {"ready", "waiting"}
    assert recovery.admissions(enabled, source_arrived=False) == set()
    assert recovery.admissions(enabled, source_arrived=True) == enabled
    assert recovery.admissions({"ready"}, source_arrived=False) == {"ready"}
    # Even on a failed listing, wait for a new scan before performing more I/O.
    recovery.inspect(enabled, (), selected={"ready"})
    assert recovery.admissions(enabled, source_arrived=False) == {"waiting"}
    assert recovery.admissions(enabled, source_arrived=True) == enabled
    assert recovery.admissions(set(), source_arrived=True) == {None}
    assert recovery.admissions(set(), source_arrived=False) == set()


@pytest.mark.parametrize("targeted_remote", [False, True])
def test_coalesced_final_scan_chunks_do_not_narrow_startup_recovery(saved_pairs, monkeypatch, targeted_remote):
    from controller import candidate_diff

    controller, (local, remote) = saved_pairs
    updater = controller._Controller__updater
    builder = controller._Controller__model_builder
    pairs = controller._Controller__path_pairs_by_id
    expected = {ModelFile.build_file_id("same", key) for key in pairs}
    seen = []
    enqueued = []
    completed = candidate_diff.completed_scopes

    def observe(enabled, *scans):
        covered = completed(enabled, *scans)
        seen.append((set(enabled), set(covered)))
        return covered

    monkeypatch.setattr(candidate_diff, "completed_scopes", observe)
    monkeypatch.setattr(controller, "queue_command", enqueued.append)
    local.force_scan("first")
    local.run_loop()
    if targeted_remote:
        remote.force_scan("second")
    remote.run_loop()
    builder.request_rebuild()
    updater.update()
    assert seen == [(set(pairs), set() if targeted_remote else {"first"})]
    assert all(controller.scans.reconciled(key) for key in pairs)
    deadline = time.monotonic() + 1
    while not controller._startup_recovery.complete and time.monotonic() < deadline:
        updater.update()
        time.sleep(0.005)
    assert sorted(command.filename for command in enqueued) == sorted(expected)
    assert controller._startup_recovery.complete


@pytest.mark.parametrize("saved_pairs", [None, "second"], indirect=True)
@pytest.mark.parametrize("blocked", ["sibling", "segmented", "damaged", "requested", "stopped", "changed"])
def test_saved_folder_restart_isolated_from_failed_local_sibling(saved_pairs, monkeypatch, tmp_path, blocked):
    """Use real scanner intake. A bad neighbor cannot authorize or block this folder."""
    controller, scans = saved_pairs
    local, remote = scans
    pair = "second"
    target = ModelFile.build_file_id("same", pair)
    persist = controller._Controller__persist
    stage = tmp_path / pair / "stage"
    final = tmp_path / pair / "final"
    other = final / "inaccessible"
    other.mkdir()
    denied = stage / "same" if blocked == "requested" else other
    if blocked == "stopped":
        persist.stopped_file_names.add(target)
    if blocked == "changed":
        (tmp_path / pair / "remote/same/leaf").write_bytes(b"changed content")
    if blocked in {"segmented", "damaged"}:
        controller._Controller__context.config.lftp.num_max_connections_per_dir_file = 4
        (stage / "same/leaf.lftp").write_bytes(b"pa" + bytes(5))
        sidecar = stage / "same/leaf.lftp.lftp-pget-status"
        sidecar.write_bytes(b"size=7\n0.pos=2\n0.limit=7\n" if blocked == "segmented" else b"invalid")
    original = os.scandir

    def selective_error(path):
        if not isinstance(path, int) and os.fsdecode(path) == str(denied):
            raise PermissionError(errno.EACCES, "access denied", str(denied))
        return original(path)

    monkeypatch.setattr(os, "scandir", selective_error)
    backend = controller._Controller__lftp
    calls = []

    def queue(name, is_dir, remote_base_dir_path, **_):
        if remote_base_dir_path == str(tmp_path / pair / "remote"):
            calls.append((name, is_dir, _.get("exclude_patterns")))
        return True

    backend.queue.side_effect = queue
    for scan in scans:
        scan.force_scan(pair)
        scan.run_loop()
    updater = controller._Controller__updater
    updater.update()
    assert not controller.scans.reconciled(pair)
    file = controller._Controller__model.get_file(target)
    assert controller.scans.has_proof(file) == (blocked != "requested")
    for _ in range(32):
        controller.runtime_turn.run()
        time.sleep(0.005)
    assert not controller._startup_recovery.recovered(pair)
    valid = blocked in {"sibling", "segmented"}
    exclusions = [ExactPathExclusion("placed")] if (final / "same/placed").exists() else None
    expected = [("same", True, exclusions)]
    assert calls == (expected if valid else [])
    if valid:
        # A later full scan must retire the pair without replaying this dispatch.
        monkeypatch.setattr(os, "scandir", original)
        local.force_scan(pair)
        local.run_loop()
        for _ in range(30):
            controller.runtime_turn.run()
            time.sleep(0.005)
        assert controller._startup_recovery.recovered(pair)
        assert calls == expected


def test_saved_folder_restarts_before_an_earlier_sibling_finishes_scanning(saved_pairs, tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from controller.scan.local_scanner import LocalScanner
    from controller.scan.multi_path_scanner import MultiPathLocalScanner
    from controller.scan.scanner_process import ScannerProcess
    from model import Model
    from .test_private_copy_controller_isolation import _fixture_controller

    previous, _ = saved_pairs
    controller = _fixture_controller(tmp_path)
    controller._Controller__context.config = previous._Controller__context.config
    controller._Controller__path_pairs_by_id = pairs = previous._Controller__path_pairs_by_id
    controller._Controller__path_pair_staging_paths = stages = previous._Controller__path_pair_staging_paths
    controller._Controller__explicit_staging_path_configured = True
    persist = controller._Controller__persist
    persist.folder_resume_intents.update(previous._Controller__persist.folder_resume_intents)
    controller._Controller__model = Model(persist.folder_resume_intents)
    controller._startup_recovery = StartupRecovery()
    controller._Controller__lftp = backend = previous._Controller__lftp
    backend.queue.return_value = True
    calls = []
    backend.queue.side_effect = lambda name, is_dir, remote_base_dir_path, **_: calls.append(
        (name, remote_base_dir_path)) or True
    local = controller._Controller__local_scan_process = ScannerProcess(MultiPathLocalScanner([
        LocalScanner(pair.local_path, False, staging_path=stages[key], path_pair_id=key) for key, pair in pairs.items()
    ]), 0, False)
    remote = controller._Controller__remote_scan_process = ScannerProcess(MultiPathLocalScanner([
        LocalScanner(str(tmp_path / key / "remote"), False, path_pair_id=key) for key in pairs
    ]), 0, False)
    # Drive the actual first generation explicitly, keeping the sibling blocked
    # while the controller consumes the target's partial scan proof.
    monkeypatch.setattr(controller._shutdown, "start_runtime", lambda *args: None)
    other = tmp_path / "first/final/aaa"
    other.mkdir()
    (other / "leaf").write_bytes(b"other")
    entered, release = Event(), Event()
    scan = os.scandir

    def held(path):
        if not isinstance(path, int) and os.fsdecode(path) == str(other):
            entered.set()
            assert release.wait(5)
        return scan(path)

    monkeypatch.setattr(os, "scandir", held)
    expected = [("same", str(tmp_path / key / "remote")) for key in sorted(pairs)]
    try:
        controller.start()
        remote.run_loop()
        controller.runtime_turn.run()
        assert not calls
        with ThreadPoolExecutor(max_workers=1) as pool:
            worker = pool.submit(local.run_loop)
            try:
                assert entered.wait(1)
                deadline = time.monotonic() + 2
                while len(calls) < 2 and time.monotonic() < deadline:
                    controller.runtime_turn.run()
                    time.sleep(0.005)
                assert sorted(calls) == expected
                assert not controller.scans.reconciled("first")
                assert controller._startup_recovery.admitted_early("first", "same")
            finally:
                release.set()
                worker.result(2)
        for _ in range(24):
            controller.runtime_turn.run()
            time.sleep(0.005)
        assert controller.scans.reconciled("first")
        assert controller._Controller__model.has_root_file(ModelFile.build_file_id("aaa", "first"))
        assert sorted(calls) == expected
    finally:
        controller.exit()
        local.close_queues()
        remote.close_queues()


@pytest.mark.parametrize("saved_pairs", ["second"], indirect=True)
def test_saved_folder_reserves_its_children_until_download_dispatch(saved_pairs, tmp_path, monkeypatch):
    from threading import Event
    from controller.queue_startup import QueueStartup

    controller, (local, remote) = saved_pairs
    controller._startup_recovery.finish({"first"})
    engine = controller._Controller__lftp
    engine.queue.return_value = True
    controller.decisions.start()
    target = ModelFile.build_file_id("same", "second")
    final = tmp_path / "second" / "final"
    placed = final / "same" / "placed"
    staged = tmp_path / "second" / "stage" / "same" / "placed"
    placed.rename(staged)
    entered, release = Event(), Event()
    authorize = QueueStartup.native_current
    outcomes = []

    def delayed(self, *args):
        entered.set()
        assert release.wait(6)
        result = authorize(self, *args)
        outcomes.append(result.value)
        return result

    monkeypatch.setattr(QueueStartup, "native_current", delayed)
    local.force_scan("second")
    local.run_loop()
    try:
        until = time.monotonic() + 3
        while not entered.is_set() and time.monotonic() < until:
            controller.runtime_turn.run()
            time.sleep(.005)
        assert entered.is_set()
        assert controller._pending_queue_attempts()[target].startup_folder_recovery
        for _ in range(12):
            controller.runtime_turn.run()
            time.sleep(.01)
        assert controller.startup_owns_child("second", "same")
        assert staged.read_bytes() == b"done" and not placed.exists()
        assert not controller.startup_owns_child("first", "same")
        assert not engine.queue.called
    finally:
        release.set()
    until = time.monotonic() + 2
    while not engine.queue.called and time.monotonic() < until:
        controller.runtime_turn.run()
        time.sleep(.005)
    assert outcomes == ["current"]
    assert engine.queue.call_count == 1
    until = time.monotonic() + 2
    while controller.startup_owns_child("second", "same") and time.monotonic() < until:
        controller.runtime_turn.run()
        time.sleep(.005)
    assert not controller.startup_owns_child("second", "same")


@pytest.mark.parametrize("reason", ["CHANGED", "WORK_LOCK_BUSY", "SCAN_PENDING", "EXPIRED"])
def test_startup_guard_reports_why_the_worker_did_not_send(reason):
    from controller.lftp_operation_settlement import LftpCompletion
    from controller.queue_admission import LftpQueueResult, QueueStagingAuthority

    guard = QueueStagingAuthority[reason]
    rejected = LftpCompletion("rejected", LftpQueueResult(False, False, staging_authority=guard))
    assert rejected.queue_trace()["outcome"] == "pre_dispatch_rejection"
    assert rejected.queue_trace()["dispatch_check"] == guard.value
    assert rejected.queue_trace()["future_outcome"] == "pre_dispatch_rejection"
    backend = LftpCompletion("rejected", LftpQueueResult(False, False))
    assert backend.queue_trace()["outcome"] == "backend_rejection"
    assert "dispatch_check" not in backend.queue_trace()

    from common import BreadcrumbTraceCollector
    from controller.queue_trace import bind_lifecycle_recorder

    logger = Mock()
    collector = BreadcrumbTraceCollector(lambda: True, max_entries=8)
    try:
        record = bind_lifecycle_recorder(collector, logger, "folder", 1, lambda *_: True)
        record("operation_retired", rejected.retirement_trace())
        assert logger.warning.call_args.args[1]["dispatch_check"] == guard.value
        assert collector.snapshot()["entries"][-1]["details"]["dispatch_check"] == guard.value
        record("operation_retired", {**backend.retirement_trace(), "dispatch_check": "sensitive-input"})
        assert "dispatch_check" not in logger.warning.call_args.args[1]
    finally:
        collector.close(timeout=2)


def test_retry_reopens_only_the_saved_folder_that_lost_scan_authority():
    recovery = StartupRecovery()
    recovery.admit_early("first", "one")
    recovery.admit_early("first", "two")
    recovery.admit_early("other", "one")
    recovery.retry("first", "one")
    assert not recovery.admitted_early("first", "one")
    assert recovery.admitted_early("first", "two")
    recovery.finish({"first"})
    assert not recovery.admitted_early("first", "two")
    assert recovery.admitted_early("other", "one")


def test_saved_folder_immediate_retry_is_scoped_and_bounded_until_a_new_scan():
    recovery = StartupRecovery()
    recovery.finish({"first", "second"})
    queued = []
    recovery.retry_unsent("first", "same", queued.append)
    recovery.retry_unsent("second", "same", queued.append)
    assert recovery.recovered("first") and recovery.recovered("second")
    assert [command.filename for command in queued] == [
        ModelFile.build_file_id("same", pair) for pair in ("first", "second")
    ]
    assert all(c.origin == "startup_recovery" and c.saved_folder_result is None for c in queued)
    recovery.retry_unsent("second", "same", queued.append)
    assert not recovery.recovered("second") and recovery.recovered("first")
    assert len(queued) == 2
    recovery.finish({"second"})
    recovery.retry_unsent("second", "same", queued.append)
    assert len(queued) == 3


def test_saved_folder_replans_if_local_source_changes_before_engine_handoff(saved_pairs, monkeypatch):
    from controller.queue_admission import QueueStagingAuthority
    from controller.queue_startup import QueueStartup

    controller, (scanner, _) = saved_pairs
    controller._startup_recovery.finish({"first"})
    engine = controller._Controller__lftp
    engine.queue.return_value = True
    current = QueueStartup.native_current
    decisions = []
    controller.decisions.start()

    def authorize(self, local, *args):
        if not decisions:
            assert local is not None
            def replace_source():
                self.readiness.builder.set_local_files([])
                return True

            assert self.decisions.decide(replace_source, False)
        result = current(self, local, *args)
        decisions.append(result)
        return result

    monkeypatch.setattr(QueueStartup, "native_current", authorize)
    wave = SimpleNamespace(drain=SimpleNamespace(local=None, remote=SimpleNamespace(failed=False)))
    controller._Controller__updater._recover_startup(
        wave, {"first", "second"}, None, controller._Controller__model_builder,
    )
    until = time.monotonic() + 3
    refreshed = False
    while not engine.queue.called and time.monotonic() < until:
        controller.runtime_turn.run()
        if decisions and not refreshed and not controller._pending_queue_attempts():
            assert not engine.queue.called
            assert ModelFile.build_file_id("same", "second") in controller._Controller__persist.folder_resume_intents
            scanner.force_scan("second")
            scanner.run_loop()
            refreshed = True
        time.sleep(0.005)
    assert decisions == [QueueStagingAuthority.SCAN_PENDING, QueueStagingAuthority.CURRENT]
    assert engine.queue.call_count == 1


@pytest.mark.parametrize("reason", ["SCAN_PENDING", "WORK_LOCK_BUSY", "CHANGED"])
def test_saved_folder_keeps_its_published_queue_during_a_guarded_retry(saved_pairs, monkeypatch, reason):
    from threading import Event
    from controller.queue_admission import QueueStagingAuthority
    from controller.queue_startup import QueueStartup
    from model import Model

    owner, (scanner, _) = saved_pairs
    generation = scanner.generation
    key = ModelFile.build_file_id("same", "second")
    persist = owner._Controller__persist
    model = Model(persist.folder_resume_intents)
    for root in owner._Controller__model.iter_files():
        model.add_file(root.detached_snapshot())
    owner._Controller__model = model
    model.start_download_snapshots()
    owner._startup_recovery.finish({"first"})
    engine = owner._Controller__lftp
    engine.queue.return_value = True
    owner.decisions.start()
    original = QueueStartup.native_current
    entered, release = Event(), Event()

    def authorize(self, *args):
        if not entered.is_set():
            entered.set()
            assert release.wait(5)
            return QueueStagingAuthority[reason]
        return original(self, *args)

    def state():
        return model.downloads.scope("second").get(key).record()["state"]

    def drive(until):
        deadline = time.monotonic() + 3
        while not until() and time.monotonic() < deadline:
            owner.runtime_turn.run()
            time.sleep(.005)
        assert until()

    monkeypatch.setattr(QueueStartup, "native_current", authorize)
    wave = SimpleNamespace(drain=SimpleNamespace(local=None, remote=SimpleNamespace(failed=False)))
    owner._Controller__updater._recover_startup(wave, {"first", "second"}, None, owner._Controller__model_builder)
    try:
        assert state() == "queued"
        drive(entered.is_set)
        # Expose an actual pending dispatch before its pre-send check returns.
        owner.runtime_turn.run()
        assert owner._pending_queue_attempts()[key].startup_folder_recovery
        assert model.get_file(key).state == ModelFile.State.QUEUED
        assert state() == "queued" and not engine.queue.called
    finally:
        release.set()
    drive(lambda: key not in owner._pending_queue_attempts())
    assert not engine.queue.called
    assert model.has_startup_folder_queue(ModelFile.build_file_id("same", "first"))
    if reason == "CHANGED":
        assert state() == "default" and not model.has_startup_folder_queue(key)
        return
    assert state() == "queued"
    assert key in persist.folder_resume_intents
    # Current evidence may still be sufficient. No unrelated scan or manual
    # Queue should be needed to retry this unsent request.
    drive(lambda: engine.queue.called)
    assert engine.queue.call_count == 1
    assert scanner.generation == generation
    assert state() == "queued"


def test_saved_folder_admission_gets_one_turn_before_wide_render(saved_pairs, monkeypatch):
    from threading import Event
    from controller.queue_startup import QueueStartup

    controller, _ = saved_pairs
    updater = controller._Controller__updater
    backend = controller._Controller__lftp
    backend.queue.return_value = True
    controller._startup_recovery.finish({"first"})
    wave = SimpleNamespace(drain=SimpleNamespace(local=None, remote=SimpleNamespace(failed=False)))
    updater._recover_startup(wave, {"first", "second"}, None, controller._Controller__model_builder)
    issued, release = Event(), Event()
    controller.decisions.start()
    current, render = QueueStartup.native_current, updater._update_once
    overlaps = []

    def authorize(self, *args):
        issued.set()
        assert release.wait(3)
        return current(self, *args)

    def expensive_render(**kwargs):
        if any(d.startup_folder_recovery for d in controller._pending_queue_attempts().values()):
            overlaps.append(not release.is_set())
        return render(**kwargs)

    monkeypatch.setattr(QueueStartup, "native_current", authorize)
    monkeypatch.setattr(updater, "_update_once", expensive_render)
    try:
        until = time.monotonic() + 2
        while not issued.is_set() and time.monotonic() < until:
            controller.runtime_turn.run()
            issued.wait(0.01)
        assert issued.is_set()
        assert not overlaps, "same-turn rebuild preempted the worker's admission"
        # A slow filesystem read must not hold subsequent controller turns.
        controller.runtime_turn.run()
        assert overlaps == [True]
    finally:
        release.set()
    until = time.monotonic() + 2
    while not backend.queue.called and time.monotonic() < until:
        controller.runtime_turn.run()
        time.sleep(0.005)
    assert backend.queue.call_count == 1


def test_only_handed_off_claims_retire_when_completion_finishes():
    owners = StartupRecoveryOwners()
    for key in ("active", "completed", "new", "pending", "resumed", "unowned"):
        owners.admit(key, key, None)
    owners.retain(["active", "pending"], ["new", "completed", "resumed", "pending"])
    assert "unowned" not in owners
    owners.admit("new", "new", None)
    owners.retain(["active", "pending", "resumed", "new"], ["completed"])
    owners.settle({"completed"})
    assert "completed" in owners
    owners.settle(set())
    assert set(owners) == {"active", "pending", "resumed", "new"}
    owners.retain(["active", "pending", "resumed"], ["new"])
    owners.admit("new", "new", None)
    owners.settle(set())
    assert "new" in owners


@pytest.mark.parametrize("reason,keep", [("WORK_LOCK_BUSY", True), ("SCAN_PENDING", True), ("CHANGED", False)])
def test_retryable_startup_guard_does_not_clear_saved_queue(reason, keep):
    from controller.lftp_operation_settlement import LftpCommandRollback, LftpCompletion
    from controller.queue_admission import LftpQueueResult, QueueStagingAuthority
    from controller.queue_dispatch_registry import PendingQueueDispatch

    pair, name = "second", "same"
    key = ModelFile.build_file_id(name, pair)
    owners = StartupRecoveryOwners()
    owners.admit(key, name, pair)
    recovery = StartupRecovery()
    recovery.admit_early(pair, name)
    receipt = LftpQueueResult(False, False, staging_authority=QueueStagingAuthority[reason])
    dispatch = PendingQueueDispatch(0, name, pair, is_dir=True, startup_folder_recovery=True)
    retire = Mock()
    enqueue = Mock()
    rollback = LftpCommandRollback(ControllerPersist(), None, Mock(), owners, recovery, Mock(), Mock(), Mock(), enqueue)
    rollback.apply(SimpleNamespace(file_id=key, action="queue"), LftpCompletion("rejected", receipt),
                   False, dispatch, queue_rollback=Mock(), park_stop_restore=Mock(),
                   stop_rollback=Mock(), settle_stop=Mock(), retire_startup=retire)
    enqueue.assert_not_called()
    assert retire.called is not keep
    assert recovery.admitted_early(pair, name) is not keep
    assert (key not in owners) is keep


@pytest.mark.parametrize("rescan", ["peer", "same", "full", "session", "replaced"])
def test_finish_folder_uses_only_scans_covering_its_pair(saved_pairs, monkeypatch, tmp_path, rescan):
    from controller.completion_gate import CompletionGate, CompletionPoll
    from controller.pending_completion_proof import CompletionBlocker, CompletionCandidateSources, CompletionRoute

    controller, (local, _) = saved_pairs
    controller._startup_recovery.finish({"first", "second"})
    controller._Controller__persist.folder_resume_intents.clear()
    pair = "first"
    key = ModelFile.build_file_id("same", pair)
    denied = tmp_path / pair / "final" / "denied"
    denied.mkdir()
    original = os.scandir

    def selective_error(path):
        if not isinstance(path, int) and os.fsdecode(path) == str(denied):
            raise PermissionError(errno.EACCES, "access denied", str(denied))
        return original(path)

    monkeypatch.setattr(os, "scandir", selective_error)
    source = tmp_path / pair / "remote/same/leaf"
    stage = tmp_path / pair / "stage/same/leaf"
    stage.with_suffix(".lftp").rename(stage)
    stage.write_bytes(source.read_bytes())
    os.utime(stage, ns=(source.stat().st_mtime_ns,) * 2)
    local.force_scan(pair)
    local.run_loop()
    controller._Controller__updater.update()
    file = controller._Controller__model.get_file(key)
    builder = controller._Controller__model_builder
    assert controller.scans.has_proof(file)
    assert not controller.scans.reconciled(pair)
    pending = controller._pending_completions
    pending.add(("same", pair, "test"))
    gate = CompletionGate(
        CompletionPoll(True, set(), set()), set(), {pair}, builder,
        lambda: (local, controller._Controller__progressive_local_scan_state),
        Mock(), lambda _: None, None, lambda: True, Mock(), None,
    )
    assert gate.read(file, key)[0].blocker is None
    local.force_scan("second")
    local.run_loop()
    if rescan == "session":
        monkeypatch.setattr(local, "_ScannerProcess__session_token", "different")
    elif rescan in {"same", "full"}:
        local.force_scan(pair if rescan == "same" else None)
        local.run_loop()
    elif rescan == "replaced":
        builder.set_local_files([])
    allowed = rescan == "peer"
    assert controller.scans.has_proof(file) is allowed
    authority, regular = gate.read(file, key)
    assert authority.blocker is (None if allowed else CompletionBlocker.LOCAL)
    if allowed:
        sources = CompletionCandidateSources(builder, None, {
            "local_scan_session": local.session_token, "local_scan_generation": local.generation,
            "reconciled_remote_path_pair_ids": {pair},
        })
        proof = sources.placement(pending, key, authority, regular, None, recovering=False)
        assert proof.route is CompletionRoute.ORDINARY


def test_saved_root_protects_only_its_own_staging_during_read_and_queue():
    from queue import Queue
    from controller.command import Command
    from controller.startup_resume import StartupStageReads, pending_saved_folder

    reads = StartupStageReads()
    key, peer = (ModelFile.build_file_id("same", pair) for pair in ("first", "second"))
    queue = Queue()
    saved = ("source", "scope")
    command = Command(Command.Action.QUEUE, key, origin="startup_recovery")
    queue.put(command)
    assert pending_saved_folder(key, saved, reads, queue)
    assert not pending_saved_folder(peer, saved, reads, queue)
    queue.get_nowait()
    assert not pending_saved_folder(key, saved, reads, queue)
    request = SimpleNamespace(source=SimpleNamespace(file_id=key), saved_identity=saved)
    reads.request_folder(command, request)
    assert pending_saved_folder(key, saved, reads, queue)
    assert not pending_saved_folder(key, ("replacement", "scope"), reads, queue)
    reads.close()
    assert not pending_saved_folder(key, saved, reads, queue)


def test_saved_folder_reserves_staging_while_initial_listing_is_pending():
    from queue import Queue
    from controller.startup_resume import StartupStageReads

    reads = StartupStageReads()
    key = ModelFile.build_file_id("same", "one")
    peer = ModelFile.build_file_id("same", "two")
    saved = {key: ("source", "scope"), peer: ("peer", "other")}
    reads.request("one", Mock())
    assert reads.protects_child("one", "same", saved, Queue())
    assert not reads.protects_child("one", "other", saved, Queue())
    assert not reads.protects_child("two", "same", saved, Queue())
    reads.close()
    assert not reads.protects_child("one", "same", saved, Queue())
