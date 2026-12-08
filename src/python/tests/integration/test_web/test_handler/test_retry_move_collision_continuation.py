from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
import errno
import hashlib
import json
import os
from pathlib import Path
from threading import Event, RLock, get_ident
import time
from types import SimpleNamespace
from urllib.parse import quote
from unittest.mock import Mock, patch

from controller import Controller
from controller.scan import LocalScanner, MultiPathLocalScanner, ScannerProcess
from lftp import Lftp
from model import Model, ModelFile
import pytest
from tests.integration.test_web.test_handler import test_controller as controller_tests
from tests.integration.test_web.test_handler.test_retry_move_finalized_root import _settle_request


def _advance_retry_collision_settlement(controller, scanner):
    controller._Controller__process_commands()
    settlement = controller._Controller__collision_settlement
    if settlement is not None and getattr(settlement.scope, "scan_deadline", None) is not None:
        scanner.run_loop()
        controller._Controller__updater.update()


@pytest.mark.parametrize('scenario', [
    'equal', 'unequal', 'changed', 'other-owner', 'source-changed', 'extra-stage', 'background-dirty',
    'renew-ui', 'renew-guard', 'renew-incomplete', 'renew-stale', 'renew-expired', 'renew-stop', 'renew-peer',
    'renew-guard-delayed', 'renew-cache-expired-after-poll', 'renew-guard-unrelated-scan-failure',
    'renew-guard-selected-scan-failure', 'renew-guard-held-expired', 'renew-guard-held-rotated',
    'renew-guard-no-idle-authority', 'renew-guard-no-idle-incomplete',
    'renew-guard-reuse-inflight', 'renew-guard-inflight-timeout', 'renew-guard-multi',
    'renew-ui-no-idle-authority', 'renew-ui-reuse-inflight',
    'renew-guard-terminal-markers',
    'renew-guard-three-pending-siblings', 'renew-ui-three-pending-siblings',
    'renew-guard-pending-overlap-case', 'renew-guard-same-id-reserved',
    'renew-guard-claim-scan-unavailable',
    'renew-guard-held-late-sibling-scan', 'renew-guard-held-late-target-scan',
    'renew-guard-held-late-stale-scan', 'renew-guard-held-late-overlap-scan',
    'renew-guard-held-late-ordinary-scan', 'renew-guard-held-late-incomplete-census',
])
def test_nested_collision_retries_through_authenticated_handler_and_scans(scenario, caplog):
    fixture = controller_tests.TestControllerHandler()
    fixture.setUp()
    try:
        controller, _, app = fixture._build_real_authority_controller_composition()
        del controller.get_model_file_command_identities
        del controller.get_model_summary
        controller._Controller__model = Model()
        controller._Controller__model_lock = RLock()
        builder = controller._Controller__model_builder
        builder.set_base_logger(controller.logger)
        updater = controller._Controller__updater
        local_scan = controller._Controller__local_scan_process
        remote_scan = controller._Controller__remote_scan_process

        def finish_collision_worker():
            executor = controller._Controller__collision_compare_executor
            controller._Controller__shutdown_collision_compare_worker()
            if executor is not None:
                executor.shutdown(wait=True)

        fixture.addCleanup(finish_collision_worker)

        pair = 'pair-a'
        name = 'Nested release'
        file_id = ModelFile.build_file_id(name, pair)
        paths = controller._Controller__path_pairs_by_id[pair]
        paths.enabled = True
        scoped_failure = scenario in ('renew-guard-unrelated-scan-failure', 'renew-guard-selected-scan-failure')
        peer = 'pair-b'
        if scenario != 'background-dirty':
            paths.local_path = str(Path(fixture.temp_dir) / 'selected-final')
            paths.remote_path = str(Path(fixture.temp_dir) / 'selected-remote')
            stage_path = str(Path(fixture.temp_dir) / 'selected-stage')
            controller._Controller__path_pair_staging_paths[pair] = stage_path
            local = LocalScanner(paths.local_path, use_temp_file=False, staging_path=stage_path, path_pair_id=pair)
            remote_reader = LocalScanner(paths.remote_path, use_temp_file=False, path_pair_id=pair)
            locals_to_scan, remotes_to_scan = [local], [remote_reader]
            if scoped_failure:
                peer_final = Path(fixture.temp_dir) / 'peer-final'
                blocked = peer_final / 'blocked'
                peer_remote = Path(fixture.temp_dir) / 'peer-remote'
                peer_stage = Path(fixture.temp_dir) / 'peer-stage'
                blocked.mkdir(parents=True)
                (blocked / 'peer.bin').write_bytes(b'peer payload')
                peer_remote.mkdir()
                peer_stage.mkdir()
                controller._Controller__path_pairs_by_id[peer] = SimpleNamespace(
                    local_path=str(peer_final), remote_path=str(peer_remote), enabled=True,
                )
                controller._Controller__path_pair_staging_paths[peer] = str(peer_stage)
                locals_to_scan.append(LocalScanner(str(peer_final), use_temp_file=False,
                                                   staging_path=str(peer_stage), path_pair_id=peer))
                remotes_to_scan.append(LocalScanner(str(peer_remote), use_temp_file=False, path_pair_id=peer))

            local_scan = ScannerProcess(MultiPathLocalScanner(locals_to_scan), interval_in_ms=0, verbose=False)
            remote_scan = ScannerProcess(MultiPathLocalScanner(remotes_to_scan), interval_in_ms=0, verbose=False)
            controller._Controller__local_scan_process = local_scan
            controller._Controller__remote_scan_process = remote_scan
            fixture.addCleanup(local_scan.close_queues)
            fixture.addCleanup(remote_scan.close_queues)
        final = Path(paths.local_path) / name
        remote = Path(paths.remote_path) / name
        stage = Path(controller._Controller__path_pair_staging_paths[pair]) / name
        for folder in (final, remote, stage):
            (folder / 'season/pack').mkdir(parents=True)
        base_ns = 1_786_400_003_000_000_000
        expected = {}
        renew = scenario.startswith('renew-')
        staged_count = 1 if renew and scenario != 'renew-guard-multi' else 22
        for index in range(36):
            relative = f'season/pack/episode-{index:02}.bin'
            payload = bytes([index]) * (128 + index)
            expected[relative] = payload
            for folder in (final, remote, stage) if index < staged_count else (final, remote):
                path = folder / relative
                path.write_bytes(bytes([255 - index]) * len(payload)
                                 if scenario == 'unequal' and folder == stage else payload)
                os.utime(path, ns=(base_ns, base_ns))

        persist = controller._Controller__persist
        terminal_count = Controller._Controller__MAX_MOVE_FAILURES
        persist.move_failure_counts[file_id] = terminal_count
        builder.set_move_failed_files({file_id})
        lftp = controller._Controller__lftp
        lftp.last_status_poll_healthy = True
        lftp.status.return_value = []
        controller._Controller__last_lftp_statuses = []
        controller._Controller__lftp_status_poll_retry_active = False
        controller._Controller__lftp_status_cache_expires_at = datetime.now() + timedelta(seconds=30)
        controller._Controller__next_lftp_status_poll_at = datetime.now() + timedelta(seconds=30)

        def local_tick(denied_path):
            if denied_path is None:
                local_scan.run_loop()
                return
            real_scandir = os.scandir

            def scan(path):
                if os.path.normcase(os.fspath(path)) == os.path.normcase(str(denied_path)):
                    raise PermissionError(errno.EACCES, 'fixture denied scan directory', path)
                return real_scandir(path)

            with patch('system.scanner.os.scandir', side_effect=scan):
                local_scan.run_loop()

        def rescan():
            remote_scan.run_loop()
            local_tick(blocked if scoped_failure else None)
            updater.update()
            updater.update()
            for _ in range(4):
                if not builder.has_changes():
                    break
                updater.update()
            assert controller.is_path_pair_reconciled(pair)
            if scoped_failure:
                assert not controller.is_path_pair_reconciled(peer)
                assert peer in builder.unknown_local_path_pair_ids_snapshot()
                assert not controller._Controller__last_local_reconciliation_healthy
            else:
                assert controller._Controller__last_local_reconciliation_healthy
                assert controller._Controller__last_remote_reconciliation_healthy
            published = controller._Controller__model.get_file(file_id)
            assert published.file_id == file_id and published.remote_present and published.local_present
            return published

        late_scan = scenario.startswith('renew-guard-held-late-')
        late_target_failure = scenario == 'renew-guard-held-late-target-scan'
        if late_scan:
            late_fault = final / 'season/pack' if late_target_failure else final.parent / 'Sibling' / 'blocked'
            if not late_target_failure:
                late_fault.mkdir(parents=True)
                (late_fault / 'sibling.bin').write_bytes(b'local-only sibling payload')

        def late_local_transition():
            assert late_scan and controller.is_path_pair_reconciled(pair)
            local_scan.force_scan(pair, caller='fixture_selected_pair_failure')
            local_tick(late_fault)
            updater.update()
            updater.update()
            assert not controller.is_path_pair_reconciled(pair)
            assert pair in builder.unknown_local_path_pair_ids_snapshot()
            assert pair in controller._Controller__reconciled_remote_path_pair_ids
            file = controller._Controller__model.get_file(file_id)
            proof = controller._Controller__current_local_root_scan_proof(file)
            assert (proof is not None) is not late_target_failure
            claim = controller._Controller__completed_manual_retry_collision_claim(file_id)
            paths = controller._Controller__manual_retry_collision_paths(file, claim)
            claimed_paths = paths.claimed if paths is not None else None
            assert claimed_paths is not None
            assert builder.has_verified_staging_collision_remote_identity(file_id, claimed_paths=claimed_paths)
            if proof is not None:
                _, session, generation = proof
                assert local_scan.root_scan_authority_snapshot(pair) == (session, generation, generation)

        model = rescan()
        assert model.state is ModelFile.State.MOVE_FAILED
        collision_paths = set(builder.get_staging_collision_relative_paths(file_id))
        initial = {
            'collision_paths': sorted(collision_paths),
            'unresolved': builder.has_unresolved_staging_collision(file_id),
            'terminalizable': file_id in builder.get_terminalizable_staging_collision_file_ids(),
            'raw_terminalizable': file_id in builder._ModelBuilder__cached_terminalizable_staging_collision_file_ids,
            'model_cached': builder._ModelBuilder__cached_model is not None,
            'pending_invalidations': builder._ModelBuilder__pending_invalidation_tokens,
            'verified': builder.has_verified_staging_collision_remote_identity(file_id),
            'fresh_status': datetime.now() <= controller._Controller__lftp_status_cache_expires_at,
            'remote_size': model.remote_size,
            'local_size': model.local_size,
        }
        print('initial exact-root authority', {key: value for key, value in initial.items() if key != 'collision_paths'})
        assert collision_paths == set(list(expected)[:staged_count]), initial
        assert len(list(final.rglob('*.bin'))) == 36
        assert len(list(stage.rglob('*.bin'))) == staged_count
        url = '/server/command/retry_move/{}?file_id={}'.format(quote(quote(name, safe=''), safe=''),
                                                              quote(file_id, safe=''))

        if renew:
            if scenario == 'renew-guard-selected-scan-failure':
                local_scan.force_scan(pair, caller='fixture_selected_pair_failure')
                local_tick(final)
                updater.update()
                updater.update()
                assert not controller.is_path_pair_reconciled(pair)
                assert pair in builder.unknown_local_path_pair_ids_snapshot()
            _exercise_expired_idle_retry(
                controller, app, url, file_id, scenario, final, stage, expected, rescan, late_local_transition,
            )
            if scenario == 'renew-guard-selected-scan-failure':
                assert 'retry_move_admission=selected_scan_unreconciled' in caplog.text
            if scenario == 'renew-guard-claim-scan-unavailable':
                assert 'Unable to schedule the local scan for a held Retry Move claim' in caplog.text
            if scenario in ('renew-guard-held-late-target-scan', 'renew-guard-held-late-stale-scan'):
                assert 'retry_move_admission=selected_scan_unreconciled' in caplog.text
            if scenario == 'renew-guard-held-late-overlap-scan':
                assert 'retry_move_admission=competing_work' in caplog.text
            if scenario == 'renew-guard-held-late-incomplete-census':
                assert 'retry_move_admission=native_membership_incomplete' in caplog.text
            if scenario in ('renew-guard-terminal-markers', 'renew-peer'):
                records = [record.getMessage().split(' retry_move_authority=', 1)[1].removesuffix(']')
                           for record in caplog.records if ' retry_move_authority=' in record.getMessage()]
                assert len(records) == 1
                assert name not in records[0] and pair not in records[0]
                authority = json.loads(records[0])
                if scenario == 'renew-guard-terminal-markers':
                    assert 'retry_move_admission=native_census_expired' in caplog.text
                    assert authority['renewal_due'] and authority['claim_can_renew']
                    assert authority['async_lftp_owner'] and authority['status_healthy']
                    assert not authority['eligible_to_renew'] and not authority['poll_requested']
                    assert not authority['poll_inflight'] and not authority['poll_result_observed']
                    assert authority['pending_completion'] == {
                        'total': 1, 'same_pair': 1, 'below_target': 0, 'exact': True,
                    }
                    assert authority['deferred_move'] == {
                        'total': 3, 'same_pair': 2, 'below_target': 1, 'exact': False,
                    }
                    assert authority['pair_busy_outside_completion_registries']['total'] == 0
                    assert authority['active_owners']['total'] == 0
                else:
                    assert authority['poll_requested'] and authority['poll_result_observed']
                    assert authority['replacement_complete_empty']
                    assert authority['pending_validation']['same_pair'] == 1
                    assert not authority['eligible_to_renew']
            return

        def retry_request(worker):
            return _settle_request(
                worker.submit(app.post, url, expect_errors=True),
                lambda: _advance_retry_collision_settlement(controller, local_scan),
            )

        if scenario == 'background-dirty':
            assert initial['raw_terminalizable'] and initial['fresh_status'] and not initial['model_cached'], initial
            assert initial['pending_invalidations'] and all(file_id not in row[1] for row in initial['pending_invalidations'].values())
            with ThreadPoolExecutor(max_workers=1) as request_worker:
                response = retry_request(request_worker)
            assert (response.status_code, response.text) == (409, 'Final move requires current collision-free coverage')
            assert controller._Controller__collision_compare_claim is None
            assert len(list(stage.rglob('*.bin'))) == 22
            assert persist.move_failure_counts[file_id] == terminal_count
            return

        emitted = []
        for step in range(23):
            if step:
                rescan()
                if step == 1:
                    active_claim = controller._Controller__collision_compare_claim
                    effective_root = builder._ModelBuilder__build_effective_local_files()[file_id]
                    observed_leaves = tuple(leaf.name for season in effective_root.iter_children()
                                            for release in season.iter_children() for leaf in release.iter_children())
                    assert Path(active_claim.private).name in observed_leaves
                    assert Path(active_claim.sidecar).is_file()
                    assert Path(active_claim.sidecar).name not in observed_leaves
                    assert file_id not in builder.get_terminalizable_staging_collision_file_ids()
            with ThreadPoolExecutor(max_workers=1) as request_worker:
                response = retry_request(request_worker)
            statuses = (response.status_code, response.text)
            emitted.append(statuses)
            if step == 1 and scenario != 'equal':
                source, private, destination, _, sidecar = active_claim[:5]
                assert Path(destination).read_bytes() == expected[Path(source).relative_to(stage).as_posix()]
                assert persist.move_failure_counts[file_id] == terminal_count
                if scenario in ('other-owner', 'source-changed', 'extra-stage'):
                    assert statuses == (409, 'Final move requires current collision-free coverage'), emitted
                    assert Path(private).is_file() and Path(sidecar).is_file() and not Path(source).exists()
                    assert controller._Controller__collision_compare_claim is active_claim
                else:
                    expected_status = (500, 'Final move failed') if scenario == 'unequal' else (409, 'Move retry is temporarily unavailable')
                    assert statuses == expected_status, emitted
                    assert controller._Controller__collision_compare_claim is None
                    assert Path(source).read_bytes() == staged_payload
                    assert not Path(private).exists() and not Path(sidecar).exists()
                    assert len(list(stage.rglob('*.bin'))) == 22
                lftp.queue.assert_not_called()
                return
            if response.status_code == 200:
                break
            assert statuses == (409, 'Move retry is temporarily unavailable'), (step, statuses, emitted, initial)
            assert persist.move_failure_counts[file_id] == terminal_count
            assert controller._Controller__collision_compare_claim is not None, (step, emitted)
            future = controller._Controller__collision_compare_future
            expected_comparison = 'mismatch' if scenario == 'unequal' else 'equal'
            assert future.result(timeout=8)[0] == expected_comparison
            controller._Controller__process_commands()
            assert controller._Controller__collision_compare_claim is not None
            assert file_id in persist.move_failure_counts
            if step == 0 and scenario != 'equal':
                source, private, _, _, _ = controller._Controller__collision_compare_claim[:5]
                mode_path = Path(private)
                staged_payload = mode_path.read_bytes()
                if scenario == 'other-owner':
                    controller._Controller__retry_moves.collision_claim = None
                elif scenario == 'source-changed':
                    origin_path = remote / Path(source).relative_to(stage)
                    os.utime(origin_path, ns=(base_ns + 2_000_000_000, base_ns + 2_000_000_000))
                elif scenario == 'extra-stage':
                    orphan = stage / 'season/pack/extra.bin'
                    orphan.write_bytes(b'independent staging data')
                elif scenario == 'changed':
                    staged_payload = bytes([99]) * len(staged_payload)
                    mode_path.write_bytes(staged_payload)
                    os.utime(mode_path, ns=(base_ns, base_ns))

        assert len(emitted) == 23 and emitted[-1] == (200, 'Move retry completed'), emitted
        assert not stage.exists()
        assert all((final / relative).read_bytes() == payload for relative, payload in expected.items())
        assert file_id not in persist.move_failure_counts
        assert file_id in persist.downloaded_file_names
        assert rescan().state is ModelFile.State.DOWNLOADED
        lftp.queue.assert_not_called()
    finally:
        try:
            fixture.doCleanups()
        finally:
            fixture.tearDown()


@pytest.mark.parametrize(('marker', 'target', 'overlap'), [
    ('Release/Season', 'Release/Season', True),
    ('release\\season', 'Release', True),
    ('Release', 'release/Season', True),
    ('Release/Season extras', 'release/Season', False),
    ('Another release/../Release', 'Release', True),
    ('Release. /Season', 'Release', True),
    ('D:Release', 'Release', True),
    (None, 'Release', True),
])
def test_retry_move_pending_completion_scope_is_conservative(marker, target, overlap):
    assert Controller._Controller__pending_completion_overlaps_scope(marker, target) is overlap


def _exercise_expired_idle_retry(
        controller, app, url, file_id, scenario, final, stage, expected, rescan, late_local_transition,
):
    updater = controller._Controller__updater
    builder = controller._Controller__model_builder
    held_renewal = scenario.startswith('renew-guard-held-')
    ordinary_held = scenario in ('renew-guard-held-late-ordinary-scan', 'renew-guard-held-late-incomplete-census')
    no_idle = '-no-idle-' in scenario or scenario == 'renew-guard-multi'
    incomplete = scenario in ('renew-incomplete', 'renew-guard-no-idle-incomplete')
    reuse_inflight = scenario.endswith('-reuse-inflight') or scenario == 'renew-guard-inflight-timeout'
    backend = Lftp.__new__(Lftp)
    backend._Lftp__last_status_poll_healthy = True
    backend._Lftp__net_socket_buffer = ''
    backend.queue = Mock()
    entered, release = Event(), Event()

    def poll(**_kwargs):
        entered.set()
        assert release.wait(5)
        return [], True, not incomplete

    backend._status_with_private_census = Mock(side_effect=poll)
    controller._Controller__lftp = backend
    prior_statuses = controller._Controller__last_lftp_statuses
    assert prior_statuses == []
    controller._Controller__lftp_idle_status_authoritative = True
    controller._Controller__lftp_status_cache_expires_at = datetime.now() - timedelta(seconds=1)
    controller._Controller__next_lftp_status_poll_at = None
    if scenario in ('renew-guard-delayed', 'renew-guard-multi'):
        controller._Controller__lftp_status_cache_max_age_seconds = 180
    # An ordinary updater cycle deliberately leaves an already-known idle
    # inventory alone, even though its action-authority cache has expired.
    updater.update()
    backend._status_with_private_census.assert_not_called()
    existing_poll = None
    if no_idle:
        # A healthy adapter with no current authoritative inventory exposes
        # the same expired cache reason as a previously confirmed idle one.
        controller._Controller__lftp_idle_status_authoritative = False
        controller._Controller__last_lftp_statuses = None
    elif reuse_inflight:
        controller._Controller__next_lftp_status_poll_at = datetime.now()
        updater.update()
        assert entered.wait(1)
        existing_poll = controller._Controller__lftp_owner.status_future
        assert existing_poll is not None
        assert not controller._Controller__lftp_idle_status_authoritative
    if no_idle or reuse_inflight:
        mirror = controller.get_performance_diagnostic_runtime_counts()
        assert mirror['lftp_status']['reason'] == 'status_cache_expired_or_missing'
        assert all(mirror[group]['known'] is True for group in ('command_queue', 'dispatch', 'active_commands'))
    if scenario == 'renew-guard-terminal-markers':
        pair, name = json.loads(file_id)
        controller._Controller__pending_completion_file_names.add((name, pair, None))
        controller._Controller__deferred_move_file_ids.add(ModelFile.build_file_id(name + '/marker.bin', pair))
        controller._Controller__deferred_move_file_ids.add(ModelFile.build_file_id('unrelated', 'another-pair'))
        controller._Controller__deferred_move_file_ids.add(json.dumps([pair, None]))
    pair, name = json.loads(file_id)
    sibling_markers = set()
    reservation = None
    sibling_scenario = scenario.endswith('-three-pending-siblings')
    if sibling_scenario or scenario == 'renew-guard-same-id-reserved':
        sibling_markers = {(name + ' extra', pair, None), (name + 's/episode.bin', pair, None),
                           ('Other release', pair, None)}
        controller._Controller__pending_completion_file_names.update(sibling_markers)
        if scenario == 'renew-guard-same-id-reserved':
            reserved_id = ModelFile.build_file_id('Other release', pair)
            reservation = controller._reserve_move_attempt(reserved_id)
            assert reservation is not None
    if scenario == 'renew-guard-pending-overlap-case':
        controller._Controller__pending_completion_file_names.add((name.swapcase() + '/season/episode.bin', pair, None))

    subject = hashlib.sha256(file_id.encode()).hexdigest()

    def headers():
        if not scenario.startswith('renew-guard') or ordinary_held:
            return {}
        claim = controller.get_retry_move_claim_observation(subject)
        token = claim['claim_token'] or 'initial'
        return {'X-SeedSync-Retry-Move-Guard': f"{claim['incarnation']}:{subject}:{token}"}

    original_queue = controller.queue_command
    callback_counts = []

    def drain(command):
        callback = command.callbacks[0]
        callback.on_success = Mock(wraps=callback.on_success)
        callback.on_failure = Mock(wraps=callback.on_failure)
        comparison_before = controller._Controller__collision_compare_claim
        statuses_before = controller._Controller__last_lftp_statuses
        if comparison_before is not None and ordinary_held:
            late_local_transition()
            if scenario == 'renew-guard-held-late-incomplete-census':
                controller._Controller__private_status_census_snapshot = None
        original_queue(command)
        controller._Controller__process_commands()
        if not callback.wait(0) and controller._Controller__retry_moves.census_owner is command:
            assert callback.on_success.call_count + callback.on_failure.call_count == 0
            assert controller._Controller__retry_moves.census_owner is command
            assert controller._Controller__collision_compare_claim is comparison_before
            assert stage.exists()
            if existing_poll is None:
                backend._status_with_private_census.assert_not_called()
            else:
                backend._status_with_private_census.assert_called_once()
                assert controller._Controller__lftp_owner.status_future is existing_poll
            updater.update()
            assert entered.wait(1)
            if existing_poll is not None:
                assert controller._Controller__lftp_owner.status_future is existing_poll
            controller._Controller__process_commands()
            assert not callback.wait(0)
            assert controller._Controller__retry_moves.census_owner is command
            updater.update()
            backend._status_with_private_census.assert_called_once()
            if scenario == 'renew-guard-inflight-timeout':
                command.retry_move_census_deadline = time.monotonic() - 1
                controller._Controller__process_commands()
                assert callback.wait(0)
                assert controller._Controller__retry_moves.census_owner is None
                assert controller._Controller__collision_compare_claim is None
                assert controller._Controller__lftp_owner.status_future is existing_poll
            release.set()
            future = controller._Controller__lftp_owner.status_future
            future.result(timeout=2)
            if scenario in ('renew-guard-delayed', 'renew-cache-expired-after-poll'):
                original_build = builder.build_model
                accepted = []

                def slow_build(**kwargs):
                    if not accepted:
                        hold = controller._Controller__work_state_lock._hold
                        assert hold is not None and hold.thread_id == get_ident()
                        assert controller._Controller__last_lftp_statuses is not statuses_before
                        accepted.append(controller._Controller__lftp_status_cache_expires_at)
                        time.sleep(5.1)
                    return original_build(**kwargs)

                builder.request_rebuild()
                builder.build_model = slow_build
                try:
                    updater.update()
                finally:
                    builder.build_model = original_build
                assert len(accepted) == 1
                assert (datetime.now() > accepted[0]) is (scenario == 'renew-cache-expired-after-poll')
            else:
                updater.update()
            if not incomplete:
                assert controller._Controller__last_lftp_statuses is not statuses_before
                assert controller._has_current_complete_lftp_membership(controller._Controller__last_lftp_statuses)
            if scenario == 'renew-stale':
                controller._Controller__advance_transfer_lifecycle(file_id)
            elif scenario == 'renew-expired':
                command.retry_move_census_deadline = time.monotonic() - 1
            elif scenario == 'renew-stop':
                controller._Controller__persist.stopped_file_names.add(file_id)
            elif scenario == 'renew-peer':
                controller._Controller__pending_validation_file_ids.add(ModelFile.build_file_id('peer', 'pair-a'))
            if comparison_before is not None and scenario.startswith('renew-guard-held-late-'):
                late_local_transition()
                assert controller._Controller__collision_compare_claim is comparison_before
                if scenario == 'renew-guard-held-late-overlap-scan':
                    controller._Controller__pending_completion_file_names.add((name + '/season', pair, None))
            if comparison_before is not None and scenario == 'renew-guard-held-rotated':
                controller._Controller__retry_move_incarnation = 'f' * 32
            if comparison_before is not None and scenario == 'renew-guard-held-late-stale-scan':
                original_check = controller._Controller__has_current_local_root_scan_proof
                checks = []

                def check_and_admit_next_scan(file):
                    current = original_check(file)
                    checks.append(current)
                    if len(checks) == 1:
                        assert current
                        with scanner.root_scan_admission_lock:
                            scanner._ScannerProcess__admit_scan_generation_locked({pair})
                    return current

                with patch.object(controller, '_Controller__has_current_local_root_scan_proof',
                                  side_effect=check_and_admit_next_scan):
                    controller._Controller__process_commands()
                assert checks == [True, False]
            else:
                controller._Controller__process_commands()
            assert controller._Controller__retry_moves.census_owner is None
        deadline = time.monotonic() + 2
        while not callback.wait(0) and time.monotonic() < deadline:
            _advance_retry_collision_settlement(controller, scanner)
            time.sleep(0.005)
        callback_counts.append(callback.on_success.call_count + callback.on_failure.call_count)

    controller.queue_command = drain
    try:
        scanner = controller._Controller__local_scan_process
        initial_headers = headers()
        failure = RuntimeError('fixture scanner unavailable') if scenario == 'renew-guard-claim-scan-unavailable' else None
        with patch.object(scanner, 'force_scan', wraps=scanner.force_scan, side_effect=failure) as requested_scan:
            response = app.post(url, headers=initial_headers, expect_errors=True)
        if scenario in ('renew-guard-multi', 'renew-ui', 'renew-guard-claim-scan-unavailable'):
            counted = [call for call in requested_scan.call_args_list
                       if call.kwargs.get('caller') == 'manual_move_retry']
            assert len(counted) == 1 and counted[0].args == (json.loads(file_id)[0],)
        if scenario == 'renew-guard-multi':
            with patch.object(scanner, 'force_scan', wraps=scanner.force_scan) as repeated_scan:
                replay = app.post(url, headers=initial_headers, expect_errors=True)
            assert (replay.status_code, replay.text) == (409, 'Retry Move comparison changed')
            assert not [call for call in repeated_scan.call_args_list
                        if call.kwargs.get('caller') == 'manual_move_retry']
            for index in range(22):
                assert (response.status_code, response.text) == (409, 'Move retry is temporarily unavailable')
                future = controller._Controller__collision_compare_future
                assert future.result(timeout=3)[0] == 'equal'
                assert rescan().state is ModelFile.State.MOVE_FAILED
                with patch.object(scanner, 'force_scan', wraps=scanner.force_scan) as requested_scan:
                    response = app.post(url, headers=headers(), expect_errors=True)
                if index < 21:
                    counted = [call for call in requested_scan.call_args_list
                               if call.kwargs.get('caller') == 'manual_move_retry']
                    assert len(counted) == 1 and counted[0].args == (json.loads(file_id)[0],)
            assert (response.status_code, response.text) == (200, 'Move retry completed')
            assert callback_counts == [1] * 24
            assert controller._Controller__collision_compare_claim is None and not stage.exists()
            assert file_id not in controller._Controller__persist.move_failure_counts
            assert rescan().state is ModelFile.State.DOWNLOADED
            backend._status_with_private_census.assert_called_once()
            backend.queue.assert_not_called()
            assert all((final / relative).read_bytes() == payload for relative, payload in expected.items())
            return
        if not held_renewal and scenario not in (
                'renew-ui', 'renew-guard', 'renew-guard-delayed', 'renew-guard-unrelated-scan-failure',
                'renew-guard-no-idle-authority', 'renew-guard-reuse-inflight', 'renew-ui-no-idle-authority',
                'renew-ui-reuse-inflight', 'renew-guard-three-pending-siblings', 'renew-ui-three-pending-siblings',
                'renew-guard-claim-scan-unavailable'):
            assert (response.status_code, response.text) == (409, 'Final move requires current collision-free coverage')
            assert callback_counts == [1]
            assert stage.exists() and controller._Controller__collision_compare_claim is None
            assert file_id in controller._Controller__persist.move_failure_counts
        else:
            assert (response.status_code, response.text) == (409, 'Move retry is temporarily unavailable')
            future = controller._Controller__collision_compare_future
            assert future.result(timeout=3)[0] == 'equal'
            rescan()
            if held_renewal:
                backend._status_with_private_census.assert_called_once()
                backend._status_with_private_census.reset_mock()
                entered.clear()
                release.clear()
                assert controller._has_current_complete_lftp_membership(controller._Controller__last_lftp_statuses)
                assert controller._Controller__lftp_idle_status_authoritative
                if not ordinary_held:
                    controller._Controller__lftp_status_cache_expires_at = datetime.now() - timedelta(seconds=1)
            response = app.post(url, headers=headers(), expect_errors=True)
            assert callback_counts == [1, 1]
            if scenario in ('renew-guard-held-late-target-scan', 'renew-guard-held-late-stale-scan',
                            'renew-guard-held-late-overlap-scan', 'renew-guard-held-late-incomplete-census'):
                assert (response.status_code, response.text) == (409, 'Final move requires current collision-free coverage')
                assert stage.exists() and file_id in controller._Controller__persist.move_failure_counts
                assert controller._Controller__collision_compare_future is future
            elif scenario == 'renew-guard-held-rotated':
                assert (response.status_code, response.text) == (409, 'Retry Move comparison changed')
                assert stage.exists() and file_id in controller._Controller__persist.move_failure_counts
                assert controller._Controller__collision_compare_future is future
            else:
                assert (response.status_code, response.text) == (200, 'Move retry completed')
                assert not stage.exists() and file_id not in controller._Controller__persist.move_failure_counts
                assert rescan().state is ModelFile.State.DOWNLOADED
        if scenario in ('renew-guard-selected-scan-failure', 'renew-guard-terminal-markers',
                        'renew-guard-pending-overlap-case', 'renew-guard-same-id-reserved') or ordinary_held:
            backend._status_with_private_census.assert_not_called()
        else:
            backend._status_with_private_census.assert_called_once()
        backend.queue.assert_not_called()
        assert sibling_markers <= controller._Controller__pending_completion_file_names
        assert all((final / relative).read_bytes() == payload for relative, payload in expected.items())
    finally:
        if reservation is not None:
            controller._release_move_attempt(reserved_id, reservation)
        release.set()
        executor = controller._Controller__lftp_owner._executor
        if executor is not None:
            executor.shutdown(wait=True)
