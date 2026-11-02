"""Regular-root completion proof through the real progressive scanner path."""
from datetime import datetime, timedelta
import os
import queue
import threading
from unittest.mock import patch

from common.path_pair import PathPair
from controller.model_updater import ModelUpdater, _PendingCompletionPublication
from controller.scan.local_scanner import LocalScanner
from controller.scan.scanner_process import ScannerProcess
from model import ModelFile
from model.model import ActiveProgressOverlay
from system import SystemFile
from system.scanner import SystemScanner
from tests.unittests.test_controller.test_model_updater import TestModelUpdater as _Fixture


def test_regular_root_moves_while_unrelated_sibling_is_scanning(tmp_path):
    final = tmp_path / 'final'; final.mkdir()
    staging = tmp_path / 'staging'; staging.mkdir()
    for name in ('aa-earlier.bin', 'pending.bin', 'zz-slow.bin'):
        path = staging / name
        path.write_bytes(b'123' if name == 'aa-earlier.bin' else b'0123456789')
        os.utime(path, ns=(1, 1))
    pair = 'pair-b'
    file_id = ModelFile.build_file_id('pending.bin', pair)
    controller = _Fixture()._make_v092_pending_completion_controller(path_pair_id=pair)
    builder = controller._Controller__model_builder
    remote = []
    for name in ('aa-earlier.bin', 'pending.bin', 'zz-slow.bin'):
        item = SystemFile(name, 10, False, mtime_ns=1); item.path_pair_id = pair; remote.append(item)
    builder.set_remote_files(remote)
    controller._Controller__model = builder.build_model()
    controller._Controller__path_pairs_by_id = {pair: PathPair('/remote', str(final), name=pair, id=pair)}
    controller._Controller__path_pair_staging_paths = {pair: str(staging)}
    controller._Controller__reconciled_local_path_pair_ids = set()
    controller._Controller__reconciled_remote_path_pair_ids = {pair}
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
    try:
        with patch.object(SystemScanner, 'scan_single_if_present', block_sibling):
            process.start()
            assert entered.get(timeout=10) == 'early'
            ModelUpdater(controller)._handle_lftp_completion_detection(
                [], True, retired_job_identities={file_id: identity},
                lftp_status_poll_authoritative=True, lftp_status_snapshot_fresh=True,
                lftp_status_poll_healthy=True, lftp_status_source='fresh_healthy',
            )
            publication = controller._Controller__pending_completion_publications[file_id]
            assert publication.job_identity == identity and isinstance(publication.retired_at, datetime)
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
            assert scan_started < publication.retired_at < observed_at
            assert pair not in controller._Controller__reconciled_local_path_pair_ids
    finally:
        if process.is_alive():
            process.terminate(); release.set(); release_early.set(); process.join(10)
        process.close_queues()


def test_regular_root_pending_gate_rejects_stale_or_unsafe_evidence():
    from unittest.mock import MagicMock
    from controller.model_updater import _ProgressiveScanAccumulator
    from controller.scan.scanner_process import ScannerResult
    from lftp import LftpJobStatus

    for case in ('current', 'old_session', 'old_generation', 'before_retirement', 'same_time',
                 'sidecar', 'failed_root', 'changed_identity', 'stop', 'active', 'pending_fence'):
        controller = _Fixture()._make_v092_pending_completion_controller(path_pair_id='pair-b')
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
        controller._Controller__reconciled_local_path_pair_ids = set()
        controller._Controller__reconciled_remote_path_pair_ids = {pair}
        controller._Controller__prev_downloading_file_names = set()
        controller._Controller__pending_completion_file_names = {(name, pair, None)}
        identity = (1, 'pget')
        controller._Controller__pending_completion_progress_floor_identities = {
            file_id: (2, 'pget') if case == 'changed_identity' else identity}
        controller._Controller__pending_completion_publications = {
            file_id: _PendingCompletionPublication(ActiveProgressOverlay(100, 10, None, None), identity, retired_at)}
        controller._Controller__is_explicitly_stopped = MagicMock(return_value=case == 'stop')
        if case == 'active':
            status = LftpJobStatus(2, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, name, '')
            status.path_pair_id = pair
            status.total_transfer_state = LftpJobStatus.TransferState(1, 10, 10, 1, 9)
            controller._Controller__lftp.status.return_value = [status]
        with patch('controller.model_updater.ModelDiffUtil.diff_models', return_value=[]):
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
    controller = _Fixture()._make_v092_pending_completion_controller(path_pair_id=pair)
    controller._Controller__path_pairs_by_id = {pair: PathPair('/remote', str(final), name=pair, id=pair)}
    controller._Controller__path_pair_staging_paths = {pair: str(staging)}
    controller._Controller__reconciled_local_path_pair_ids = set()
    controller._Controller__reconciled_remote_path_pair_ids = {pair}
    controller._Controller__prev_downloading_file_names = set()
    controller._Controller__pending_completion_file_names = {(name, pair, None)}
    identity = (1, 'pget')
    controller._Controller__pending_completion_progress_floor_identities = {file_id: identity}
    controller._Controller__pending_completion_publications = {
        file_id: _PendingCompletionPublication(ActiveProgressOverlay(100, 10, None, None),
                                               identity, datetime.now() - timedelta(seconds=2))}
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
        assert accumulator._ProgressiveScanAccumulator__active_generation.get(pair) == process.generation
        assert pair in accumulator._ProgressiveScanAccumulator__incomplete_pairs
        assert accumulator.current_regular_root_observation(pair, name, process.session_token, process.generation) is None
        controller._Controller__move_from_staging.assert_not_called()
        assert (name, pair, None) in controller._Controller__pending_completion_file_names
    finally:
        process.close_queues()
