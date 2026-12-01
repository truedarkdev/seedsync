from datetime import datetime, timedelta
import os
from pathlib import Path
from threading import RLock
from urllib.parse import quote

from controller import Controller
from controller.scan import LocalScanner, MultiPathLocalScanner, ScannerProcess
from model import Model, ModelFile
import pytest
from tests.integration.test_web.test_handler import test_controller as controller_tests


@pytest.mark.parametrize('scenario', [
    'equal', 'unequal', 'changed', 'other-owner', 'source-changed', 'extra-stage', 'background-dirty',
])
def test_nested_collision_retries_through_authenticated_handler_and_scans(scenario):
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
        fixture.addCleanup(controller._Controller__shutdown_collision_compare_worker)

        pair = 'pair-a'
        name = 'Nested release'
        file_id = ModelFile.build_file_id(name, pair)
        paths = controller._Controller__path_pairs_by_id[pair]
        if scenario != 'background-dirty':
            paths.local_path = str(Path(fixture.temp_dir) / 'selected-final')
            paths.remote_path = str(Path(fixture.temp_dir) / 'selected-remote')
            stage_path = str(Path(fixture.temp_dir) / 'selected-stage')
            controller._Controller__path_pair_staging_paths[pair] = stage_path
            local = LocalScanner(paths.local_path, use_temp_file=False, staging_path=stage_path, path_pair_id=pair)
            remote_reader = LocalScanner(paths.remote_path, use_temp_file=False, path_pair_id=pair)
            local_scan = ScannerProcess(MultiPathLocalScanner([local]), interval_in_ms=0, verbose=False)
            remote_scan = ScannerProcess(MultiPathLocalScanner([remote_reader]), interval_in_ms=0, verbose=False)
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
        for index in range(36):
            relative = f'season/pack/episode-{index:02}.bin'
            payload = bytes([index]) * (128 + index)
            expected[relative] = payload
            for folder in (final, remote, stage) if index < 22 else (final, remote):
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

        def rescan():
            remote_scan.run_loop()
            local_scan.run_loop()
            updater.update()
            updater.update()
            for _ in range(4):
                if not builder.has_changes():
                    break
                updater.update()
            assert controller.is_path_pair_reconciled(pair)
            assert controller._Controller__last_local_reconciliation_healthy
            assert controller._Controller__last_remote_reconciliation_healthy
            published = controller._Controller__model.get_file(file_id)
            assert published.file_id == file_id and published.remote_present and published.local_present
            return published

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
        assert collision_paths == set(list(expected)[:22]), initial
        assert len(list(final.rglob('*.bin'))) == 36
        assert len(list(stage.rglob('*.bin'))) == 22
        url = '/server/command/retry_move/{}?file_id={}'.format(quote(quote(name, safe=''), safe=''),
                                                              quote(file_id, safe=''))
        original_queue = controller.queue_command

        def drain_local_command(command):
            original_queue(command)
            controller._Controller__process_commands()

        controller.queue_command = drain_local_command
        if scenario == 'background-dirty':
            assert initial['raw_terminalizable'] and initial['fresh_status'] and not initial['model_cached'], initial
            assert initial['pending_invalidations'] and all(file_id not in row[1] for row in initial['pending_invalidations'].values())
            response = app.post(url, expect_errors=True)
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
                    artifact_names = tuple(Path(active_claim[index]).name for index in (1, 4))
                    assert all(name in observed_leaves for name in artifact_names)
                    assert file_id not in builder.get_terminalizable_staging_collision_file_ids()
            response = app.post(url, expect_errors=True)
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
                    controller._Controller__manual_retry_collision_claim = None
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
