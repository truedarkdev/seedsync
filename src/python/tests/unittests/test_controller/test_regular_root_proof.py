"""Regular-root completion proof through the real progressive scanner path."""
from datetime import datetime, timedelta
from functools import partial
import os
import queue
import threading
from unittest.mock import Mock, patch

import pytest

from common.path_pair import PathPair
from controller import Controller
from controller.pending_completion import PendingCompletions
from controller.model_updater import ModelUpdater, _PendingCompletionPublication
from controller.scan import MultiPathActiveScanner, ScannerResult
from controller.scan import execution
from controller.scan.local_scanner import LocalScanner
from controller.scan.scanner_process import ScannerProcess
from lftp import LftpJobStatus
from model import ModelFile
from model.model import ActiveProgressOverlay
from system import SystemFile
from system.scanner import SystemScanner
from tests.private_capture_fixture import private_capture_paths, reset_private_capture
from tests.unittests.test_controller import test_model_updater as model_updater_cases
from tests.pending_completion_fixture import completion_progress_field, seed_completion_progress


def _running_regular(tmp_path, local_size, last_count, kind, *, total=10, checkpoint=False):
    pair = "selected"
    name = "pending.bin"
    key = ModelFile.build_file_id(name, pair)
    controller = model_updater_cases.TestModelUpdater()._make_v092_pending_completion_controller(
        path_pair_id=pair, complete=False,
    )
    final, staging = tmp_path / "final", tmp_path / "staging"
    final.mkdir()
    staging.mkdir()
    (staging / name).write_bytes(b"x" * total)
    os.utime(staging / name, ns=(1, 1))
    controller._Controller__path_pairs_by_id = {pair: PathPair("/source", str(final), name=pair, id=pair)}
    controller._Controller__path_pair_staging_paths = {pair: str(staging)}
    controller.scan_authority.local = set()
    builder = controller._Controller__model_builder
    if total != 10:
        remote = SystemFile(name, total, False, mtime_ns=1)
        remote.path_pair_id = pair
        builder.set_remote_files([remote])
    if local_size is None:
        builder.set_local_files([])
    else:
        old = SystemFile(name, local_size, False, is_staging=True, mtime_ns=1)
        old.path_pair_id = pair
        if checkpoint:
            old.status_sidecar_ready = True
            old.status_sidecar_coverage = (local_size, total)
        builder.adopt_local_root_scan_sources({key: (old, "local", 4)})
    controller._Controller__local_scan_process.session_token = "local"
    controller._Controller__local_scan_process.generation = 4
    scanner = controller._Controller__active_scanner = MultiPathActiveScanner({pair: str(staging)})
    controller._Controller__set_active_scanner_files = scanner.set_active_files
    controller._Controller__active_scan_process.session_token = "active"
    controller._Controller__active_scan_process.generation = 3
    job = LftpJobStatus(1, kind, LftpJobStatus.State.RUNNING, name, "")
    job.path_pair_id = pair
    if last_count is not None:
        job.total_transfer_state = LftpJobStatus.TransferState(last_count, total, last_count * 100 // total, 4, 1)
    builder.set_lftp_statuses([job])
    model = controller._Controller__model = builder.build_model()
    controller._Controller__lftp.last_status_poll_healthy = True
    controller._Controller__lftp.status.side_effect = [[job], [], [], []]
    updater = ModelUpdater(controller)
    updater.update()
    assert model.get_file(key).state == ModelFile.State.DOWNLOADING
    assert model.get_file(key).local_size == local_size
    controller._lftp_status.next_poll_at = datetime.min
    return controller, updater, key


@pytest.mark.parametrize("kind", [LftpJobStatus.Type.GET, LftpJobStatus.Type.PGET])
@pytest.mark.parametrize("local_size,last_count", [(0, None), (None, 10), (4, 9)])
def test_retired_file_does_not_return_to_remote_only_while_checking_its_staged_bytes(
        tmp_path, local_size, last_count, kind):
    controller, updater, key = _running_regular(tmp_path, local_size, last_count, kind)
    model = controller._Controller__model
    events = []
    listener = Mock()
    listener.file_updated.side_effect = lambda _, row: events.append(Controller._model_record_visible_state(row))
    model.add_listener(listener)
    before = model.get_file(key).transferred_size
    if last_count is not None:
        assert before == last_count
    updater.update()
    pending = controller._pending_completions.regular
    assert pending.record(key).job == (1, kind.value)
    assert pending.requested(pending.record(key)) is True
    row = model.get_file(key)
    assert row.state == ModelFile.State.DOWNLOADING
    assert row.transferred_size == before
    assert row.downloading_speed is None and row.eta is None
    assert not row.complete_local_coverage and not row.final_move_pending
    controller._Controller__move_from_staging.assert_not_called()

    # Supply the actual post-retirement probe before allowing placement.
    scanner = controller._Controller__active_scanner
    started = datetime.now()
    files = scanner.scan()
    proofs = scanner.pop_pending_regular_proofs()
    assert proofs[key]["root"].size == 10
    process = controller._Controller__active_scan_process
    process.generation = 4
    process.pop_latest_result.return_value = ScannerResult(
        datetime.now(), files, session_token="active", generation=4, scan_started_at=started,
        pending_regular_proofs=proofs, scanned_path_pair_ids={"selected"},
    )
    controller._lftp_status.next_poll_at = datetime.min
    updater.update()
    controller._Controller__move_from_staging.assert_called_once_with("pending.bin", "selected")
    assert events[-2:] == ["moving", "downloaded"], events
    assert set(events[:-2]) <= {"downloading"}, events


@pytest.mark.parametrize("kind", [LftpJobStatus.Type.GET, LftpJobStatus.Type.PGET])
@pytest.mark.parametrize("overlay_job", [1, 2])
def test_retired_file_publishes_only_matching_overlay_while_waiting_for_stage(tmp_path, kind, overlay_job):
    controller, updater, key = _running_regular(
        tmp_path, 80, 90, kind, total=100, checkpoint=kind == LftpJobStatus.Type.PGET,
    )
    model = controller._Controller__model
    identity = (overlay_job, kind.value)
    assert model.publish_active_lftp_root_counters(
        {key: ActiveProgressOverlay(99, 99, 4, 1)}, {key: identity}, lambda _: True,
    )[1] == "accepted"
    assert model.get_file(key).transferred_size == 90
    published, job = model.published_file_with_job_identity(key)
    assert job == identity and published.transferred_size == 99
    listener = Mock()
    observed = []
    listener.file_updated.side_effect = lambda _, row: observed.append(
        (row.transferred_size, row.download_progress, row.downloading_speed, row.eta)
    )
    model.add_listener(listener)
    updater.update()
    record = controller._pending_completions.regular.record(key)
    assert record.job == (1, kind.value)
    progress = controller._Controller__pending_completion_progress.record(key)
    assert (progress.publication is not None) == (overlay_job == 1)
    expected = 99 if overlay_job == 1 else 90
    row = model.published_file(key)
    assert row.state == ModelFile.State.DOWNLOADING and not row.complete_local_coverage
    assert row.transferred_size == expected and row.download_progress == expected
    assert row.downloading_speed is None and row.eta is None
    assert observed and all(event == (expected, expected, None, None) for event in observed)
    controller._Controller__move_from_staging.assert_not_called()


@pytest.mark.parametrize("event", ["zero", "counter_zero", "lost", "stop", "new_job"])
def test_overlay_handoff_does_not_override_a_new_owner_or_stage_reset(tmp_path, event):
    kind = LftpJobStatus.Type.GET
    controller, updater, key = _running_regular(tmp_path, 80, 90, kind, total=100)
    model = controller._Controller__model
    assert model.publish_active_lftp_root_counters(
        {key: ActiveProgressOverlay(99, 99, 4, 1)}, {key: (1, kind.value)}, lambda _: True,
    )[1] == "accepted"
    builder = controller._Controller__model_builder
    if event == "new_job":
        job = LftpJobStatus(2, kind, LftpJobStatus.State.RUNNING, "pending.bin", "")
        job.path_pair_id = "selected"
        job.total_transfer_state = LftpJobStatus.TransferState(81, 100, 81, 5, 2)
        controller._Controller__lftp.status.side_effect = [[job]]
    elif event == "stop":
        controller._Controller__is_explicitly_stopped.return_value = True
        controller._Controller__persist.stopped_file_names.add(key)
    elif event == "counter_zero":
        assert model.publish_active_lftp_root_counters(
            {key: ActiveProgressOverlay(0, 0, 0, None)}, {key: (1, kind.value)}, lambda _: True,
        )[1] == "accepted"
        assert model.published_file(key).transferred_size == 0
    elif event == "lost":
        builder.set_local_files([])
    else:
        zero = SystemFile("pending.bin", 0, False, is_staging=True, mtime_ns=1)
        zero.path_pair_id = "selected"
        builder.set_local_files([zero])
    updater.update()
    row = model.published_file(key)
    if event == "new_job":
        assert row.state == ModelFile.State.DOWNLOADING and row.transferred_size == 81
        assert row.downloading_speed == 5
    elif event == "zero":
        # A new empty Local reading invalidates the overlay independently
        # of any older measurement still retained by the builder.
        assert row.local_size == 0 and row.transferred_size != 99
        assert controller._Controller__pending_completion_progress.record(key).publication is None
    elif event == "counter_zero":
        assert row.transferred_size == row.download_progress == 0
    else:
        assert row.state == ModelFile.State.DEFAULT
    assert not row.final_move_pending and not row.complete_local_coverage
    controller._Controller__move_from_staging.assert_not_called()


@pytest.mark.parametrize("release", ["timeout", "failed", "absent", "session", "wrong_job", "short"])
@pytest.mark.parametrize("local_size", [0, 4])
def test_failed_or_missing_first_observation_releases_file_activity(tmp_path, release, local_size):
    controller, updater, key = _running_regular(tmp_path, local_size, None, LftpJobStatus.Type.GET)
    updater.update()
    model = controller._Controller__model
    assert model.get_file(key).state == ModelFile.State.DOWNLOADING
    process = controller._Controller__active_scan_process
    if release == "session":
        process.session_token = "replacement"
    if release in {"failed", "absent", "wrong_job", "short"}:
        process.generation = 4
        proofs = {}
        started = datetime.now()
        if release in {"wrong_job", "short"}:
            if release == "short":
                (tmp_path / "staging" / "pending.bin").write_bytes(b"partial")
            scanner = controller._Controller__active_scanner
            scanner.scan()
            proofs = scanner.pop_pending_regular_proofs()
            assert key in proofs
            if release == "wrong_job":
                proofs[key]["job"] = (7, "get")
        process.pop_latest_result.return_value = ScannerResult(
            datetime.now(), [], session_token="active", generation=4, scan_started_at=started,
            failed=release == "failed", scanned_path_pair_ids={"selected"}, pending_regular_proofs=proofs,
        )
    with patch("controller.pending_regular.monotonic", return_value=float("inf") if release == "timeout" else 0):
        updater.update()
    assert model.get_file(key).state == ModelFile.State.DEFAULT
    controller._Controller__move_from_staging.assert_not_called()


def test_retired_segmented_counter_does_not_authorize_a_short_probe(tmp_path):
    controller, updater, key = _running_regular(tmp_path, 4, 9, LftpJobStatus.Type.PGET)
    updater.update()
    path = tmp_path / "staging" / "pending.bin"
    path.write_bytes(b"012345678")
    os.utime(path, ns=(1, 1))
    scanner = controller._Controller__active_scanner
    started = datetime.now()
    files = scanner.scan()
    proofs = scanner.pop_pending_regular_proofs()
    assert proofs[key]["root"].size == 9
    process = controller._Controller__active_scan_process
    process.generation = 4
    process.pop_latest_result.return_value = ScannerResult(
        datetime.now(), files, session_token="active", generation=4, scan_started_at=started,
        pending_regular_proofs=proofs, scanned_path_pair_ids={"selected"},
    )
    controller._lftp_status.next_poll_at = datetime.min
    updater.update()
    row = controller._Controller__model.get_file(key)
    assert row.downloading_speed is None and row.eta is None
    assert row.transferred_size == 9 and not row.complete_local_coverage
    assert not row.final_move_succeeded and not row.final_move_active
    controller._Controller__move_from_staging.assert_not_called()


@pytest.mark.parametrize("change", ["stop", "new_remote", "lost_bytes"])
def test_first_observation_never_hides_stop_or_a_real_change(tmp_path, change):
    controller, updater, key = _running_regular(tmp_path, 4 if change == "lost_bytes" else 0, None,
                                                LftpJobStatus.Type.GET)
    builder = controller._Controller__model_builder
    if change == "stop":
        controller._Controller__is_explicitly_stopped.return_value = True
    elif change == "new_remote":
        other = SystemFile("pending.bin", 12, False, mtime_ns=2)
        other.path_pair_id = "selected"
        builder.set_remote_files([other])
    else:
        builder.set_local_files([])
    updater.update()
    assert controller._Controller__model.get_file(key).state == ModelFile.State.DEFAULT
    controller._Controller__move_from_staging.assert_not_called()


def test_regular_root_moves_while_unrelated_sibling_is_scanning(tmp_path):
    final = tmp_path / 'final'; final.mkdir()
    staging = tmp_path / 'staging'; staging.mkdir()
    for name in ('aa-earlier.bin', 'pending.bin', 'zz-slow.bin'):
        path = staging / name
        path.write_bytes(b'123' if name == 'aa-earlier.bin' else b'0123456789')
        os.utime(path, ns=(1, 1))
    pair = 'pair-b'
    file_id = ModelFile.build_file_id('pending.bin', pair)
    controller = model_updater_cases.TestModelUpdater()._make_v092_pending_completion_controller(path_pair_id=pair)
    builder = controller._Controller__model_builder
    remote = []
    for name in ('aa-earlier.bin', 'pending.bin', 'zz-slow.bin'):
        item = SystemFile(name, 10, False, mtime_ns=1); item.path_pair_id = pair; remote.append(item)
    builder.set_remote_files(remote)
    controller._Controller__model = builder.build_model()
    controller._Controller__path_pairs_by_id = {pair: PathPair('/remote', str(final), name=pair, id=pair)}
    controller._Controller__path_pair_staging_paths = {pair: str(staging)}
    controller.scan_authority.local = set()
    controller.scan_authority.remote = {pair}
    identity = (1, 'pget')
    from model import Model
    model = Model()
    active_root = ModelFile('pending.bin', False)
    active_root.path_pair_id = pair
    active_root.state = ModelFile.State.DOWNLOADING
    active_root.is_stoppable = True
    model.add_file(active_root)
    controller._Controller__model = model
    assert model.publish_active_lftp_root_counters(
        {file_id: ActiveProgressOverlay(100, 10, None, None)}, {file_id: identity}, lambda _: True,
    )[1] == 'accepted'
    controller._Controller__prev_downloading_file_names = {('pending.bin', pair, None)}
    entered = queue.Queue(); release = threading.Event(); release_early = threading.Event()
    original = SystemScanner.scan_single_if_present
    def block_sibling(scanner, name):
        if name == 'aa-earlier.bin':
            entered.put('early')
            assert release_early.wait(10)
        if name == 'zz-slow.bin':
            entered.put('late')
            assert release.wait(10)
        return original(scanner, name)
    scanner = LocalScanner(str(final), use_temp_file=False, staging_path=str(staging),
                           path_pair_id=pair, path_pair_name=pair)
    process = ScannerProcess(scanner, interval_in_ms=60000, verbose=False)
    controller._Controller__local_scan_process = process
    # Keep real reader barriers and proof admission, but advance the three
    # timestamps at those barriers instead of depending on wall-clock ticks.
    started = datetime.now()
    clock = Mock()
    clock.now.return_value = started
    try:
        with (
            patch.object(SystemScanner, 'scan_single_if_present', block_sibling),
            patch.object(execution, '_ScanRun', partial(execution._ScanRun, started=started)),
            patch('controller.scan.local_scanner.datetime', clock),
            patch('controller.pending_completion_floor.datetime', clock),
        ):
            process.start()
            assert entered.get(timeout=10) == 'early'
            clock.now.return_value += timedelta(microseconds=1)
            ModelUpdater(controller)._handle_lftp_completion_detection(
                [], True, retired_job_identities={file_id: identity},
                lftp_status_poll_authoritative=True, lftp_status_snapshot_fresh=True,
                lftp_status_poll_healthy=True, lftp_status_source='fresh_healthy',
            )
            publication = completion_progress_field(controller, 'publications')[file_id]
            assert publication.job_identity == identity and isinstance(publication.retired_at, datetime)
            assert publication.retired_at == clock.now.return_value
            clock.now.return_value += timedelta(microseconds=1)
            release_early.set()
            assert entered.get(timeout=10) == 'late'
            ModelUpdater(controller).update()
            ModelUpdater(controller).update()
            controller._Controller__move_from_staging.assert_called_once_with('pending.bin', pair)
            accumulator = controller._Controller__progressive_local_scan_state
            root, observed_at = accumulator.current_regular_root_observation(
                pair, 'pending.bin', process.session_token, process.generation)
            scan_started = accumulator.current_root_scan_source_started_at(
                pair, 'pending.bin', process.session_token, process.generation)
            assert (scan_started, observed_at) == (started, clock.now.return_value)
            assert scan_started < publication.retired_at < observed_at
            assert pair not in controller._Controller__reconciled_local_path_pair_ids
    finally:
        if process.is_alive():
            process.terminate(); release.set(); release_early.set(); process.join(10)
        process.close_queues()


def test_regular_root_pending_gate_rejects_stale_or_unsafe_evidence():
    _check_regular_gate("pget")


def test_single_stream_pending_gate_rejects_stale_or_unsafe_evidence():
    _check_regular_gate("get")


def _check_regular_gate(kind):
    from unittest.mock import MagicMock
    from controller.model_updater import _ProgressiveScanAccumulator
    from controller.scan.scanner_process import ScannerResult
    from lftp import LftpJobStatus

    for case in ('current', 'old_session', 'old_generation', 'before_retirement', 'same_time',
                 'sidecar', 'failed_root', 'changed_identity', 'stop', 'active', 'pending_fence'):
        controller = model_updater_cases.TestModelUpdater()._make_v092_pending_completion_controller(path_pair_id='pair-b')
        pair, name, session, generation = 'pair-b', 'pending.bin', 'scan-session', 4
        file_id = ModelFile.build_file_id(name, pair)
        retired_at = datetime.now() - timedelta(seconds=4)
        observed_at = retired_at if case == 'same_time' else retired_at + timedelta(seconds=-1 if case == 'before_retirement' else 1)
        root = SystemFile(name, 10, False, is_staging=True, mtime_ns=1)
        root.path_pair_id = pair
        root.status_sidecar_ready = case == 'sidecar'
        accumulator = _ProgressiveScanAccumulator()
        result = ScannerResult(datetime.now(), [root], scanned_path_pair_ids={pair}, generation=generation,
            is_progress=True, session_token=session,
            root_scan_outcomes_by_pair={pair: {name: (case != 'failed_root', True)}},
            regular_root_observed_at_by_pair={pair: {name: observed_at}})
        accumulator.apply([result], {pair})
        if case == 'pending_fence':
            assert accumulator.begin_root_invalidation(pair, name, generation) is not None
        builder = controller._Controller__model_builder
        remote = SystemFile(name, 10, False, mtime_ns=1); remote.path_pair_id = pair
        builder.set_remote_files([remote]); builder.set_local_files([root])
        builder.adopt_local_root_scan_sources(accumulator.current_root_scan_sources())
        builder.set_unknown_local_path_pair_ids({pair})
        controller._Controller__model = builder.build_model()
        controller._Controller__progressive_local_scan_state = accumulator
        controller._Controller__local_scan_process.session_token = 'different' if case == 'old_session' else session
        controller._Controller__local_scan_process.generation = 5 if case == 'old_generation' else generation
        controller.scan_authority.local = set()
        controller.scan_authority.remote = {pair}
        controller._Controller__prev_downloading_file_names = set()
        controller._pending_completions = PendingCompletions({(name, pair, None)})
        identity = (1, kind)
        seed_completion_progress(controller, floor_identities={
            file_id: (2, kind) if case == 'changed_identity' else identity})
        seed_completion_progress(controller, publications={
            file_id: _PendingCompletionPublication(ActiveProgressOverlay(100, 10, None, None), identity, retired_at)})
        controller._Controller__is_explicitly_stopped = MagicMock(return_value=case == 'stop')
        if case == 'active':
            status = LftpJobStatus(2, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, name, '')
            status.path_pair_id = pair
            status.total_transfer_state = LftpJobStatus.TransferState(1, 10, 10, 1, 9)
            controller._Controller__lftp.status.return_value = [status]
        with patch('controller.candidate_diff.ModelDiffUtil.diff_models', return_value=[]):
            ModelUpdater(controller).update()
        if case == 'current':
            controller._Controller__move_from_staging.assert_called_once_with(name, pair)
        else:
            assert not controller._Controller__move_from_staging.called, case


def test_regular_root_observation_requires_stable_nofollow_staging_file(tmp_path):
    final = tmp_path / 'final'; final.mkdir()
    staging = tmp_path / 'staging'; staging.mkdir()
    target = staging / 'pending.bin'
    target.write_bytes(b'payload')
    original = SystemScanner.scan_single_if_present
    def collect(mode):
        events = []
        scanner = LocalScanner(str(final), use_temp_file=False, staging_path=str(staging), path_pair_id='pair')
        scanner.set_progress_callback(lambda *args: events.append(args))
        def visit(system_scanner, name):
            result = original(system_scanner, name)
            if name == 'pending.bin' and result is not None:
                if mode == 'changed':
                    target.write_bytes(b'changed payload')
                elif mode == 'sidecar':
                    result.status_sidecar_ready = True
            return result
        with patch.object(SystemScanner, 'scan_single_if_present', visit):
            scanner.scan()
        return next(args[7] for args in events if args[0] and args[0][0].name == 'pending.bin')
    assert isinstance(collect('regular')['pending.bin'], datetime)
    assert collect('changed') is None
    assert collect('sidecar') is None
    sidecar = staging / 'pending.bin.lftp-pget-status'
    sidecar.write_bytes(b'malformed')
    assert collect('regular') is None
    sidecar.unlink()
    temporary = staging / 'pending.bin.lftp'
    temporary.write_bytes(b'partial')
    assert collect('regular') is None
    temporary.unlink()
    target.unlink()
    real = staging / 'actual'; real.write_bytes(b'payload')
    target.symlink_to(real)
    assert collect('symlink') is None


def test_regular_root_fence_never_combines_old_object_with_new_outcome():
    from controller.model_updater import _ProgressiveScanAccumulator
    from controller.scan.scanner_process import ScannerResult
    pair, name, session = 'pair', 'pending.bin', 'session'
    acc = _ProgressiveScanAccumulator()
    def apply(root, generation, scan_start, observed):
        root.path_pair_id = pair
        result = ScannerResult(datetime.now(), [root], scanned_path_pair_ids={pair}, generation=generation,
            is_progress=True, session_token=session, scan_started_at=scan_start,
            root_scan_outcomes_by_pair={pair: {name: (True, True)}},
            regular_root_observed_at_by_pair={pair: {name: observed}})
        acc.apply([result], {pair})
    old = SystemFile(name, 10, False, is_staging=True)
    before = datetime.now() - timedelta(seconds=5)
    apply(old, 1, before, before)
    assert acc.current_regular_root_observation(pair, name, session, 1) == (old, before)
    token = acc.begin_root_invalidation(pair, name, 1)
    newer = SystemFile(name, 10, False, is_staging=True)
    after = datetime.now()
    apply(newer, 2, after, after)
    assert acc.current_regular_root_observation(pair, name, session, 2) is None
    acc.finish_root_invalidation(pair, name, token, False)
    assert acc.current_regular_root_observation(pair, name, session, 2) is None
    # A fresh exact root, not the earlier fenced outcome, can be admitted.
    fresh = SystemFile(name, 10, False, is_staging=True)
    apply(fresh, 2, after, after)
    assert acc.current_regular_root_observation(pair, name, session, 2) == (fresh, after)
    token = acc.begin_root_invalidation(pair, name, 2)
    completed = datetime.now() - timedelta(seconds=1)
    acc.finish_root_invalidation(pair, name, token, True, completed)
    latest = SystemFile(name, 10, False, is_staging=True)
    after = datetime.now()
    apply(latest, 3, after, after)
    assert acc.current_regular_root_observation(pair, name, session, 3) == (latest, after)
    assert acc.confirm_local_deletion(pair, name, (), 3, session)
    assert acc.current_regular_root_observation(pair, name, session, 3) is None
    protected = SystemFile(name, 10, False, is_staging=True)
    apply(protected, 3, datetime.now(), datetime.now())
    assert acc.current_regular_root_observation(pair, name, session, 3) is None
    fresh_after_delete = SystemFile(name, 10, False, is_staging=True)
    after = datetime.now()
    apply(fresh_after_delete, 4, after, after)
    assert acc.current_regular_root_observation(pair, name, session, 4) == (fresh_after_delete, after)


def test_enumerated_regular_root_disappearing_before_observation_never_grants_move(tmp_path):
    final = tmp_path / 'final'; final.mkdir()
    staging = tmp_path / 'staging'; staging.mkdir()
    target = staging / 'pending.bin'
    target.write_bytes(b'0123456789')
    os.utime(target, ns=(1, 1))
    pair, name = 'pair-b', 'pending.bin'
    file_id = ModelFile.build_file_id(name, pair)
    controller = model_updater_cases.TestModelUpdater()._make_v092_pending_completion_controller(path_pair_id=pair)
    controller._Controller__path_pairs_by_id = {pair: PathPair('/remote', str(final), name=pair, id=pair)}
    controller._Controller__path_pair_staging_paths = {pair: str(staging)}
    controller.scan_authority.local = set()
    controller.scan_authority.remote = {pair}
    controller._Controller__prev_downloading_file_names = set()
    controller._pending_completions = PendingCompletions({(name, pair, None)})
    identity = (1, 'pget')
    seed_completion_progress(controller, floor_identities={file_id: identity})
    seed_completion_progress(controller, publications={
        file_id: _PendingCompletionPublication(ActiveProgressOverlay(100, 10, None, None),
                                               identity, datetime.now() - timedelta(seconds=2))})
    scanner = LocalScanner(str(final), use_temp_file=False, staging_path=str(staging), path_pair_id=pair)
    process = ScannerProcess(scanner, interval_in_ms=1, verbose=False)
    controller._Controller__local_scan_process = process
    original = SystemScanner.root_names
    removed = []
    def enumerate_then_remove(system_scanner, *args, **kwargs):
        names = original(system_scanner, *args, **kwargs)
        if name in names and not removed:
            removed.append(name)
            target.unlink()
        return names
    try:
        process.run_init()
        with patch.object(SystemScanner, 'root_names', enumerate_then_remove):
            process._ScannerProcess__run_inline_scan()
        assert removed == [name] and not target.exists()
        ModelUpdater(controller).update()
        ModelUpdater(controller).update()
        accumulator = controller._Controller__progressive_local_scan_state
        assert process._ScannerProcess__last_recoverable_error_message is not None
        assert accumulator._ProgressiveScanAccumulator__scans[pair].generation == process.generation
        assert pair in accumulator._ProgressiveScanAccumulator__incomplete_pairs
        assert accumulator.current_regular_root_observation(pair, name, process.session_token, process.generation) is None
        controller._Controller__move_from_staging.assert_not_called()
        assert (name, pair, None) in controller._pending_completions.snapshot().entries
    finally:
        process.close_queues()


def test_regular_lineage_real_callsite_is_observational_and_selected(tmp_path):
    import json
    pair = 'pair-b'
    for mode in ('off', 'on', 'failure', 'unselected'):
        base = tmp_path / mode; base.mkdir()
        journal = base / 'journal'
        if mode != 'failure':
            journal.mkdir()
        target = ModelFile.build_file_id('different.bin' if mode == 'unselected' else 'pending.bin', pair)
        env = {'SEEDSYNC_PRIVATE_TERMINAL_JOIN': '0' if mode == 'off' else '1',
               'SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID': target,
               'SEEDSYNC_PRIVATE_STATUS_JOIN_DIR': str(journal)}
        reset_private_capture()
        with patch.dict(os.environ, env):
            # This exercises the same actual scanner, admission, Builder, gate and move assertions in all modes.
            test_regular_root_moves_while_unrelated_sibling_is_scanning(base)
        records = [json.loads(line) for path in private_capture_paths(journal)
                   for line in path.read_text(encoding='utf-8').splitlines()] if journal.exists() else []
        if mode == 'on':
            events = [row for row in records if row['phase'] == 'terminal_scan_event']
            producer = [row['source'] for row in events if isinstance(row.get('source'), dict) and
                        isinstance(row['source'].get('regular_lineage'), dict) and
                        row['source']['regular_lineage'].get('state') == 'finished']
            assert producer
            witness = producer[-1]['regular_lineage']
            assert witness['witness_accepted'] is True
            assert witness['nofollow_regular'] == 'yes'
            assert witness['status_before'] == witness['status_after'] == 'absent'
            assert witness['temporary_before'] == witness['temporary_after'] == 'absent'
            assert witness['identity_after'] == 'match'
            assert int(witness['start_monotonic_ns']) <= int(witness['finish_monotonic_ns'])
            assert producer[-1]['producer_lineage']['order_basis'] == 'producer_native_time'
            assert int(witness['finish_monotonic_ns']) <= int(producer[-1]['producer_lineage']['emit_monotonic_ns'])
            assert not ({'path', 'name', 'inode', 'device'} & set(witness))
            admission = [row for row in records if row['phase'] == 'terminal_regular_admission']
            assert any(row['proof_present'] and row['proof_matches_offered_object'] and
                       row['proof_matches_authoritative_object'] for row in admission)
            assert any(row['phase'] == 'terminal_regular_builder' and row['builder_object_match'] is True
                       for row in records)
            assert any(row['phase'] == 'terminal_regular_gate' and row['reason'] == 'accepted'
                       and row['builder_object_match'] is True for row in records)
        elif mode == 'unselected':
            lineage = [row['source']['regular_lineage'] for row in records if row['phase'] == 'terminal_scan_event'
                       and isinstance(row.get('source'), dict) and isinstance(row['source'].get('regular_lineage'), dict)]
            assert lineage and all(item['state'] == 'not_visited' for item in lineage)
        elif mode == 'failure':
            assert not records
    reset_private_capture()


def test_regular_lineage_reports_missing_selected_root(tmp_path):
    import json
    pair, name = 'pair-b', 'pending.bin'
    capture = tmp_path / 'capture'; capture.mkdir()
    base = tmp_path / 'case'; base.mkdir()
    env = {'SEEDSYNC_PRIVATE_TERMINAL_JOIN': '1',
           'SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID': ModelFile.build_file_id(name, pair),
           'SEEDSYNC_PRIVATE_STATUS_JOIN_DIR': str(capture)}
    reset_private_capture()
    with patch.dict(os.environ, env):
        test_enumerated_regular_root_disappearing_before_observation_never_grants_move(base)
    rows = [json.loads(line) for path in private_capture_paths(capture)
            for line in path.read_text(encoding='utf-8').splitlines()]
    failures = [row['source']['regular_lineage'] for row in rows if row['phase'] == 'terminal_scan_event'
                and isinstance(row.get('source'), dict) and row['source'].get('outcome') == 'failure_lineage']
    assert any(item['state'] == 'failed' and item['root_outcome'] == 'missing_staging' and
               item['witness_accepted'] is False for item in failures)
    reset_private_capture()


def test_regular_lineage_reports_sidecar_and_protected_intake(tmp_path):
    import json
    from controller.model_updater import _ProgressiveScanAccumulator
    for mode in ('sidecar', 'temporary', 'changed', 'protected'):
        base = tmp_path / mode; base.mkdir()
        final = base / 'final'; final.mkdir()
        staging = base / 'staging'; staging.mkdir()
        capture = base / 'capture'; capture.mkdir()
        name, pair = 'pending.bin', 'pair-b'
        (staging / name).write_bytes(b'0123456789')
        if mode == 'sidecar':
            (staging / (name + '.lftp-pget-status')).write_bytes(b'malformed')
        if mode == 'temporary':
            (staging / (name + '.lftp')).write_bytes(b'partial')
        file_id = ModelFile.build_file_id(name, pair)
        env = {'SEEDSYNC_PRIVATE_TERMINAL_JOIN': '1',
               'SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID': file_id,
               'SEEDSYNC_PRIVATE_STATUS_JOIN_DIR': str(capture)}
        controller = model_updater_cases.TestModelUpdater()._make_v092_pending_completion_controller(path_pair_id=pair)
        controller._Controller__path_pairs_by_id = {pair: PathPair('/remote', str(final), name=pair, id=pair)}
        controller._Controller__path_pair_staging_paths = {pair: str(staging)}
        from controller.scan import MultiPathLocalScanner
        scanner = MultiPathLocalScanner([
            LocalScanner(str(final), use_temp_file=False, staging_path=str(staging), path_pair_id=pair),
        ])
        process = ScannerProcess(scanner, interval_in_ms=1, verbose=False)
        controller._Controller__local_scan_process = process
        reset_private_capture()
        try:
            with patch.dict(os.environ, env):
                process.run_init()
                original_scan = SystemScanner.scan_single_if_present
                def scan_then_change(system_scanner, candidate):
                    item = original_scan(system_scanner, candidate)
                    if mode == 'changed' and candidate == name and item is not None:
                        (staging / name).write_bytes(b'changed payload')
                    return item
                with patch.object(SystemScanner, 'scan_single_if_present', scan_then_change):
                    process._ScannerProcess__run_inline_scan()
                if mode == 'protected':
                    accumulator = _ProgressiveScanAccumulator()
                    accumulator.set_session_token(process.session_token)
                    accumulator.begin_root_invalidation(pair, name, process.generation)
                    controller._Controller__progressive_local_scan_state = accumulator
                ModelUpdater(controller).update()
            rows = [json.loads(line) for path in private_capture_paths(capture)
                    for line in path.read_text(encoding='utf-8').splitlines()]
            if mode in ('sidecar', 'temporary', 'changed'):
                lineage = [row['source']['regular_lineage'] for row in rows if row['phase'] == 'terminal_scan_event'
                           and isinstance(row.get('source'), dict) and isinstance(row['source'].get('regular_lineage'), dict)]
                expected_field = {'sidecar': 'status_before', 'temporary': 'temporary_before',
                                  'changed': 'identity_after'}[mode]
                expected_value = 'changed' if mode == 'changed' else 'present'
                assert any(item.get(expected_field) == expected_value and item['witness_accepted'] is False
                           for item in lineage)
            else:
                assert any(row['phase'] == 'terminal_regular_admission' and row['fence_present'] is True
                           and row['proof_present'] is False for row in rows)
                controller._Controller__move_from_staging.assert_not_called()
        finally:
            process.close_queues()
    reset_private_capture()


def test_regular_lineage_records_stale_gate_without_changing_outcomes(tmp_path):
    import json
    env = {'SEEDSYNC_PRIVATE_TERMINAL_JOIN': '1',
           'SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID': ModelFile.build_file_id('pending.bin', 'pair-b'),
           'SEEDSYNC_PRIVATE_STATUS_JOIN_DIR': str(tmp_path)}
    reset_private_capture()
    with patch.dict(os.environ, env):
        test_regular_root_pending_gate_rejects_stale_or_unsafe_evidence()
    rows = [json.loads(line) for path in private_capture_paths(tmp_path)
            for line in path.read_text(encoding='utf-8').splitlines()]
    gates = [row for row in rows if row['phase'] == 'terminal_regular_gate']
    assert any(row['reason'] == 'accepted' and row['builder_object_match'] is True for row in gates)
    assert any(row['reason'] == 'current_observation_unavailable' and row['decision'] == 'held' for row in gates)
    assert any(row['reason'] == 'observation_not_after_retirement' and row['decision'] == 'held' for row in gates)
    assert any(row['reason'] == 'retirement_identity_unavailable_or_mismatch' for row in gates)
    reset_private_capture()


def test_selected_post_start_scanner_errors_finish_lineage_without_changing_failure(tmp_path):
    import json
    import pytest
    from controller.scan.scanner_process import ScannerError
    from system.scanner import SystemScannerError
    pair, name = 'pair-b', 'pending.bin'
    target_id = ModelFile.build_file_id(name, pair)
    observed_results = {}
    for error_kind in ('os_error', 'scanner_error'):
        for mode in ('off', 'on', 'failure'):
            base = tmp_path / (error_kind + '-' + mode); base.mkdir()
            final = base / 'final'; final.mkdir()
            staging = base / 'staging'; staging.mkdir()
            (staging / name).write_bytes(b'payload')
            capture = base / 'capture'
            if mode != 'failure':
                capture.mkdir()
            env = {'SEEDSYNC_PRIVATE_TERMINAL_JOIN': '0' if mode == 'off' else '1',
                   'SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID': target_id,
                   'SEEDSYNC_PRIVATE_STATUS_JOIN_DIR': str(capture)}
            controller = model_updater_cases.TestModelUpdater()._make_v092_pending_completion_controller(path_pair_id=pair)
            controller._Controller__path_pairs_by_id = {pair: PathPair('/remote', str(final), name=pair, id=pair)}
            scanner = LocalScanner(str(final), use_temp_file=False, staging_path=str(staging), path_pair_id=pair)
            process = ScannerProcess(scanner, interval_in_ms=1, verbose=False)
            controller._Controller__local_scan_process = process
            original = SystemScanner.scan_single_if_present
            def fail_selected(system_scanner, root):
                if root == name:
                    if error_kind == 'os_error':
                        raise OSError('synthetic filesystem failure')
                    raise SystemScannerError('synthetic scanner failure')
                return original(system_scanner, root)
            reset_private_capture()
            try:
                with patch.dict(os.environ, env), patch.object(SystemScanner, 'scan_single_if_present', fail_selected):
                    process.run_init()
                    if error_kind == 'scanner_error':
                        with pytest.raises(ScannerError) as failure:
                            process._ScannerProcess__run_inline_scan()
                        result = ('raised', failure.value.recoverable)
                    else:
                        process._ScannerProcess__run_inline_scan()
                        result = ('returned', process._ScannerProcess__last_recoverable_error_message is not None)
                        ModelUpdater(controller).update()
                    lineage = scanner.private_terminal_regular_lineage(pair)
                observed_results.setdefault(error_kind, []).append(result)
                if mode == 'off':
                    assert lineage is None
                else:
                    assert lineage['state'] == 'failed'
                    assert lineage['root_outcome'] == ('filesystem_error' if error_kind == 'os_error' else 'system_scanner_error')
                    assert int(lineage['finish_monotonic_ns']) >= int(lineage['start_monotonic_ns'])
                    assert int(lineage['finish_wall_ns']) > 0
                    assert 'synthetic' not in json.dumps(lineage)
                if mode == 'on' and error_kind == 'os_error':
                    rows = [json.loads(line) for path in private_capture_paths(capture)
                            for line in path.read_text(encoding='utf-8').splitlines()]
                    assert any(row.get('source', {}).get('regular_lineage', {}).get('state') == 'failed'
                               for row in rows if row['phase'] == 'terminal_scan_event')
                    assert any(row['phase'] == 'terminal_regular_admission' and
                               row['witness_source_state'] == 'failed' and
                               row['witness_source_omitted'] is False for row in rows), [
                                   row for row in rows if row['phase'] == 'terminal_regular_admission']
                controller._Controller__move_from_staging.assert_not_called()
            finally:
                process.close_queues()
    assert observed_results['os_error'] == [('returned', True)] * 3
    assert observed_results['scanner_error'] == [('raised', False)] * 3
    reset_private_capture()


def test_regular_admission_distinguishes_incomplete_witness_from_absent(tmp_path):
    import json
    from controller.scan.scanner_process import ScannerResult
    pair, name = 'pair-b', 'pending.bin'
    env = {'SEEDSYNC_PRIVATE_TERMINAL_JOIN': '1',
           'SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID': ModelFile.build_file_id(name, pair),
           'SEEDSYNC_PRIVATE_STATUS_JOIN_DIR': str(tmp_path)}
    controller = model_updater_cases.TestModelUpdater()._make_v092_pending_completion_controller(path_pair_id=pair)
    scanner = LocalScanner(str(tmp_path), use_temp_file=False, path_pair_id=pair)
    process = ScannerProcess(scanner, interval_in_ms=1, verbose=False)
    controller._Controller__local_scan_process = process
    reset_private_capture()
    try:
        with patch.dict(os.environ, env):
            process.run_init()
            for state in ('observing', None):
                with process.root_scan_admission_lock:
                    generation = process._ScannerProcess__admit_scan_generation_locked(None)
                source = {'regular_lineage': {'state': state}} if state is not None else None
                event = ScannerResult(datetime.now(), [], scanned_path_pair_ids={pair}, generation=generation,
                    is_progress=True, session_token=process.session_token, diagnostic_terminal_source=source)
                process._ScannerProcess__publish_result(event)
                ModelUpdater(controller).update()
        rows = [json.loads(line) for path in private_capture_paths(tmp_path)
                for line in path.read_text(encoding='utf-8').splitlines()]
        admissions = [row for row in rows if row['phase'] == 'terminal_regular_admission']
        assert any(row['witness_source_state'] == 'observing' and row['witness_source_present'] is True and
                   row['witness_source_incomplete'] is True and row['witness_source_omitted'] is False
                   for row in admissions)
        assert any(row['witness_source_state'] == 'absent' and row['witness_source_present'] is False and
                   row['witness_source_incomplete'] is False and row['witness_source_omitted'] is True
                   for row in admissions)
    finally:
        process.close_queues()
        reset_private_capture()


def test_selected_failure_lineage_does_not_survive_new_requests(tmp_path):
    import json
    from controller.scan_drain import _pop_scan_updates
    from controller.scan import MultiPathLocalScanner
    from controller.scan.scanner_process import ScannerError
    modes = []
    for mode in ('off', 'on', 'failure'):
        base = tmp_path / mode; base.mkdir()
        capture = base / 'capture'
        if mode != 'failure':
            capture.mkdir()
        scanners = []
        for pair in ('pair-a', 'pair-b'):
            final = base / (pair + '-final'); final.mkdir()
            staging = base / (pair + '-staging'); staging.mkdir()
            (staging / 'pending.bin').write_bytes(b'payload')
            scanners.append(LocalScanner(str(final), use_temp_file=False, staging_path=str(staging), path_pair_id=pair))
        scanner = MultiPathLocalScanner(scanners)
        process = ScannerProcess(scanner, interval_in_ms=1, verbose=False)
        controller = model_updater_cases.TestModelUpdater()._make_v092_pending_completion_controller(path_pair_id='pair-a')
        controller._Controller__local_scan_process = process
        controller._Controller__path_pairs_by_id = {'pair-a': object(), 'pair-b': object()}
        env = {'SEEDSYNC_PRIVATE_TERMINAL_JOIN': '0' if mode == 'off' else '1',
               'SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID': ModelFile.build_file_id('pending.bin', 'pair-a'),
               'SEEDSYNC_PRIVATE_STATUS_JOIN_DIR': str(capture)}
        reset_private_capture()
        original_scan = SystemScanner.scan_single_if_present
        original_names = SystemScanner.root_names
        original_multi_scan = MultiPathLocalScanner.scan
        phase = ['selected']
        def fail_selected(scanning, name):
            if phase[0] == 'selected' and name == 'pending.bin':
                raise OSError('selected root failed')
            return original_scan(scanning, name)
        def fail_before_observation(scanning, *args, **kwargs):
            if phase[0] != 'selected':
                raise OSError('request failed before root observation')
            return original_names(scanning, *args, **kwargs)
        def fail_before_selected_scanner(multi):
            if phase[0] == 'same':
                multi._MultiPathLocalScanner__failed_path_pair_ids = {'pair-a'}
                raise ScannerError('same-pair setup failure', recoverable=True)
            return original_multi_scan(multi)
        try:
            with patch.dict(os.environ, env), patch.object(SystemScanner, 'scan_single_if_present', fail_selected), \
                    patch.object(SystemScanner, 'root_names', fail_before_observation), \
                    patch.object(MultiPathLocalScanner, 'scan', fail_before_selected_scanner):
                process.run_init()
                outcomes = []
                for request, selected_pair in (('selected', 'pair-a'), ('other', 'pair-b'), ('same', 'pair-a')):
                    phase[0] = request
                    process.force_scan(selected_pair)
                    process._ScannerProcess__run_inline_scan()
                    result = _pop_scan_updates(controller, 'local', process)
                    outcomes.append((result.failed, result.generation, selected_pair in result.unknown_path_pair_ids))
                if mode == 'on':
                    rows = [json.loads(line) for path in private_capture_paths(capture)
                            for line in path.read_text(encoding='utf-8').splitlines()]
                    admissions = [row for row in rows if row['phase'] == 'terminal_regular_admission']
                    assert any(row['generation'] == 1 and row['witness_source_state'] == 'failed' for row in admissions)
                    assert not any(row['generation'] == 2 for row in admissions)
                    assert all(row['witness_source_state'] != 'failed' for row in admissions if row['generation'] == 3)
                modes.append(outcomes)
        finally:
            process.close_queues()
    assert modes[0] == modes[1] == modes[2] == [(True, 1, True), (True, 2, True), (True, 3, True)]
    reset_private_capture()


def test_admission_does_not_attribute_unjoined_failure_lineage(tmp_path):
    import json
    from common.breadcrumb_trace import trace_session_digest
    from controller.scan_drain import _pop_scan_updates
    from controller.scan.scanner_process import ScannerResult
    pair = 'pair-a'
    controller = model_updater_cases.TestModelUpdater()._make_v092_pending_completion_controller(path_pair_id=pair)
    controller._Controller__path_pairs_by_id = {'pair-a': object(), 'pair-b': object()}
    process = ScannerProcess(LocalScanner(str(tmp_path), use_temp_file=False, path_pair_id=pair),
                             interval_in_ms=1, verbose=False)
    controller._Controller__local_scan_process = process
    env = {'SEEDSYNC_PRIVATE_TERMINAL_JOIN': '1',
           'SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID': ModelFile.build_file_id('pending.bin', pair),
           'SEEDSYNC_PRIVATE_STATUS_JOIN_DIR': str(tmp_path)}
    reset_private_capture()
    try:
        with patch.dict(os.environ, env):
            process.run_init()
            for case in ('other_scope', 'stale_generation', 'stale_session', 'explicit_other_pair'):
                with process.root_scan_admission_lock:
                    generation = process._ScannerProcess__admit_scan_generation_locked(None)
                lineage = {'outcome': 'failure_lineage', 'regular_lineage': {'state': 'failed'},
                           'producer_lineage': {
                               'request_scope': 'other_pair' if case == 'other_scope' else 'selected_pair',
                               'generation': generation - 1 if case == 'stale_generation' else generation,
                               'session': 'stale' if case == 'stale_session' else trace_session_digest(process.session_token)}}
                event_pair = 'pair-b' if case == 'explicit_other_pair' else None
                event = ScannerResult(datetime.now(), [], scanned_path_pair_ids={event_pair},
                    unknown_path_pair_ids={event_pair}, generation=generation, failed=True, is_progress=True,
                    session_token=process.session_token, diagnostic_terminal_source=lineage)
                process._ScannerProcess__publish_result(event)
                _pop_scan_updates(controller, 'local', process)
        rows = [json.loads(line) for path in private_capture_paths(tmp_path)
                for line in path.read_text(encoding='utf-8').splitlines()]
        assert not any(row['phase'] == 'terminal_regular_admission' for row in rows)
    finally:
        process.close_queues()
        reset_private_capture()
