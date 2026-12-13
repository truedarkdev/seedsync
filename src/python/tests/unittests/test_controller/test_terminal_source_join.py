import hashlib
import json
import logging
import multiprocessing
import os
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace
from unittest.mock import patch
from threading import RLock
from wsgiref.util import setup_testing_defaults

import bottle
import pytest

import controller.model_updater as updater
from controller import private_observation
from controller.model_updater import _pop_scan_updates
from controller.scan import LocalScanner, MultiPathLocalScanner, MultiPathRemoteScanner, RemoteScanner, ScannerProcess
from controller.scan.scanner_process import _create_scanner_worker
from model import Model, ModelFile
from controller import ModelBuilder
from system import SystemFile
from web.handler.model_api import ModelApiHandler


def rows(directory):
    return [json.loads(line) for path in directory.glob('status-join-*.jsonl')
            for line in path.read_text(encoding='utf-8').splitlines()]


@pytest.mark.parametrize('side', ['local', 'remote'])
def test_nested_selected_tree_survives_scanner_intake(tmp_path, side):
    final, stage, capture = (tmp_path / part for part in ('final', 'stage', 'capture'))
    for directory in (final, stage, capture):
        directory.mkdir()
    pair = 'private-pair'
    leaf = final / 'root' / 'child.bin'
    leaf.parent.mkdir()
    leaf.write_bytes(b'payload')
    target = ModelFile.build_file_id('root/child.bin', pair)
    env = {'SEEDSYNC_PRIVATE_TERMINAL_JOIN': '1',
           'SEEDSYNC_PRIVATE_STATUS_JOIN_DIR': str(capture),
           'SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID': target}
    private_observation._PRIVATE_STATUS_JOIN_STATE.clear()
    with patch.dict(os.environ, env):
        scanner = MultiPathLocalScanner([LocalScanner(str(final), True, str(stage), path_pair_id=pair)])
        process = ScannerProcess(scanner, 0, False)
        controller = SimpleNamespace(logger=logging.getLogger('test'),
                                     _Controller__context=SimpleNamespace(breadcrumb_trace=None),
                                     _Controller__path_pairs_by_id={pair: object()})
        process.run_init()
        process._ScannerProcess__run_inline_scan()
        result = _pop_scan_updates(controller, side, process)
        assert result is not None
        private_observation.record_scan(result, side)
        process.close_queues()
    records = rows(capture)
    intake = next(row for row in records if row['phase'] == 'terminal_' + side + '_scan_intake')
    assert intake['selected_tree']['state'] == 'present'
    assert intake['selected_tree']['size'] == '7'
    assert str(leaf) not in repr(records) and pair not in repr(records)


def test_fingerprint_only_scan_does_not_claim_selected_leaf_absence(tmp_path):
    pair = 'private-pair'
    target = ModelFile.build_file_id('root/child.bin', pair)
    env = {'SEEDSYNC_PRIVATE_TERMINAL_JOIN': '1',
           'SEEDSYNC_PRIVATE_STATUS_JOIN_DIR': str(tmp_path),
           'SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID': target}
    scan = SimpleNamespace(files=[], scanned_path_pair_ids={pair}, unknown_path_pair_ids=set(),
                           completed_path_pair_ids={pair}, unchanged_root_fingerprints_by_pair={pair: {'root': 'digest'}})
    private_observation._PRIVATE_STATUS_JOIN_STATE.clear()
    with patch.dict(os.environ, env):
        private_observation.record_scan(scan, 'remote')
    intake = next(row for row in rows(tmp_path) if row['phase'] == 'terminal_remote_scan_intake')
    assert intake['selected_tree'] == {'state': 'unobserved', 'reason': 'fingerprint_only'}


def test_unknown_pair_without_root_is_not_absent(tmp_path):
    pair = 'private-pair'
    target = ModelFile.build_file_id('root/child.bin', pair)
    env = {'SEEDSYNC_PRIVATE_TERMINAL_JOIN': '1', 'SEEDSYNC_PRIVATE_STATUS_JOIN_DIR': str(tmp_path),
           'SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID': target}
    scan = SimpleNamespace(files=[], scanned_path_pair_ids={pair}, unknown_path_pair_ids={pair},
                           completed_path_pair_ids=set(), unchanged_root_fingerprints_by_pair={})
    private_observation._PRIVATE_STATUS_JOIN_STATE.clear()
    with patch.dict(os.environ, env):
        private_observation.record_scan(scan, 'local')
    intake = next(row for row in rows(tmp_path) if row['phase'] == 'terminal_local_scan_intake')
    assert intake['selected_tree']['state'] == 'unknown'


def test_unknown_pair_missing_nested_segments_remain_unknown():
    pair = 'private-pair'
    root = SystemFile('root', 0, True)
    root.path_pair_id = pair
    non_directory = SystemFile('file', 1, False)
    root.add_child(non_directory)
    for path in ('root/missing/child', 'root/file/child'):
        assert private_observation.tree_snapshot([root], pair, path, pair_unknown=True)['state'] == 'unknown'
        assert private_observation.tree_snapshot([root], pair, path, pair_unknown=False)['state'] == 'absent'


def test_scan_observer_failure_marks_capture_incomplete(tmp_path):
    final, stage, capture = (tmp_path / name for name in ('final', 'stage', 'capture'))
    for directory in (final, stage, capture):
        directory.mkdir()
    (final / 'root').write_bytes(b'payload')
    pair = 'private-pair'
    target = ModelFile.build_file_id('root', pair)
    env = {'SEEDSYNC_PRIVATE_TERMINAL_JOIN': '1', 'SEEDSYNC_PRIVATE_STATUS_JOIN_DIR': str(capture),
           'SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID': target}
    with patch.dict(os.environ, env), \
            patch.object(private_observation, 'tree_snapshot', side_effect=RuntimeError('synthetic')), \
            patch.object(private_observation, 'incomplete') as incomplete:
        scanner = MultiPathLocalScanner([LocalScanner(str(final), True, str(stage), path_pair_id=pair)])
        process = ScannerProcess(scanner, 0, False)
        controller = SimpleNamespace(logger=logging.getLogger('test'),
                                     _Controller__context=SimpleNamespace(breadcrumb_trace=None),
                                     _Controller__path_pairs_by_id={pair: object()})
        process.run_init()
        process._ScannerProcess__run_inline_scan()
        assert _pop_scan_updates(controller, 'local', process) is not None
        process.close_queues()
    assert any(call.args[1] == 'terminal_scan_event' for call in incomplete.call_args_list)


def test_reconciliation_observation_failure_marks_capture_incomplete(tmp_path):
    from tests.unittests.test_controller.test_model_updater import TestModelUpdater
    target = ModelFile.build_file_id('root', 'fixture-pair-a')
    env = {'SEEDSYNC_PRIVATE_TERMINAL_JOIN': '1', 'SEEDSYNC_PRIVATE_STATUS_JOIN_DIR': str(tmp_path),
           'SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID': target}
    fixture = TestModelUpdater('test_joint_noop_successor_records_fresh_pair_authority_tokens')
    with patch.dict(os.environ, env), \
            patch.object(private_observation, 'tree_snapshot', side_effect=RuntimeError('synthetic')), \
            patch.object(private_observation, 'incomplete') as incomplete:
        fixture.test_joint_noop_successor_records_fresh_pair_authority_tokens()
    assert any(call.args[1] == 'terminal_reconciliation' for call in incomplete.call_args_list)


def test_remote_scanner_actual_decode_through_process_intake(tmp_path):
    remote, capture = tmp_path / 'remote', tmp_path / 'capture'
    (remote / 'root').mkdir(parents=True)
    capture.mkdir()
    (remote / 'root' / 'child.bin').write_bytes(b'payload')
    pair = 'private-pair'
    target = ModelFile.build_file_id('root/child.bin', pair)
    scanfs = os.path.abspath(os.path.join(os.path.dirname(updater.__file__), '..', 'scan_fs.py'))
    output = subprocess.check_output([sys.executable, scanfs, str(remote)])
    env = {'SEEDSYNC_PRIVATE_TERMINAL_JOIN': '1', 'SEEDSYNC_PRIVATE_STATUS_JOIN_DIR': str(capture),
           'SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID': target}
    private_observation._PRIVATE_STATUS_JOIN_STATE.clear()
    with patch.dict(os.environ, env), patch('controller.scan.remote_scanner.Sshcp') as ssh:
        ssh.return_value.shell.return_value = output
        ssh.return_value.shell_stream = None
        scanner = RemoteScanner('fixture', 'fixture', None, 22, str(remote), scanfs, '/tmp/scan_fs.py',
                                path_pair_id=pair)
        scanner._RemoteScanner__first_run = False
        process = ScannerProcess(MultiPathRemoteScanner([scanner]), 0, False)
        controller = SimpleNamespace(logger=logging.getLogger('test'),
                                     _Controller__context=SimpleNamespace(breadcrumb_trace=None),
                                     _Controller__path_pairs_by_id={pair: object()})
        process.run_init()
        process._ScannerProcess__run_inline_scan()
        result = _pop_scan_updates(controller, 'remote', process)
        assert result is not None and not result.failed
        assert [(item.name, item.path_pair_id) for item in result.files] == [('root', pair)]
        private_observation.record_scan(result, 'remote')
        process.close_queues()
    intake = next(row for row in rows(capture) if row['phase'] == 'terminal_remote_scan_intake')
    assert intake['selected_tree']['state'] == 'present'
    assert intake['selected_tree']['size'] == '7'


def test_retained_sources_distinguish_missing_local_from_remote_only_publication():
    pair = 'private-pair'
    selected = (ModelFile.build_file_id('root/child.bin', pair), pair, 'root/child.bin')
    def source():
        root = SystemFile('root', 7, True)
        root.path_pair_id = pair
        root.add_child(SystemFile('child.bin', 7, False))
        return root
    builder = ModelBuilder()
    builder.set_remote_files([source()])
    unrelated = SystemFile('other', 1, False)
    unrelated.path_pair_id = pair
    builder.set_local_files([unrelated])
    published = ModelFile('root', True)
    published.path_pair_id = pair
    leaf = ModelFile('child.bin', False)
    leaf.path_pair_id = pair
    leaf.remote_size = 7
    published.add_child(leaf)
    model = Model()
    model.add_file(published)
    controller = SimpleNamespace(_Controller__model_lock=RLock(), _Controller__model=model,
                                 _model_file_page_record_with_overlay=lambda item: {
                                     'local_size': item.local_size, 'remote_size': item.remote_size})
    missing = private_observation.retained_snapshot(model, controller._model_file_page_record_with_overlay,
                                                    builder.retained_path_pair_sources, selected)
    assert missing['local']['state'] == 'absent'
    assert missing['remote']['state'] == 'present'
    assert missing['model_view']['local_size'] is None
    builder.set_local_files([source()])
    retained = private_observation.retained_snapshot(model, controller._model_file_page_record_with_overlay,
                                                    builder.retained_path_pair_sources, selected)
    assert retained['local']['state'] == 'present'
    assert retained['model_view']['local_size'] is None
    assert retained['model_view']['remote_size'] == 7


def test_nested_model_view_matches_actual_child_api_after_live_divergence():
    from tests.unittests.test_web.test_handler.test_model_api import TestModelApi
    fixture = TestModelApi()
    fixture.setUp()
    pair = 'pair-a'
    root = ModelFile('root', True)
    root.path_pair_id = pair
    child = ModelFile('child.bin', False)
    child.path_pair_id = pair
    child.remote_size = 7
    root.add_child(child)
    fixture.model.add_file(root)
    child.local_size = 3
    parent_id = ModelFile.build_file_id('root', pair)
    response = fixture.client.get('/server/model/v1/pairs/pair-a/children',
                                  params={'parent_file_id': parent_id})
    record = response.json['records'][0]
    selected = (child.file_id, pair, 'root/child.bin')
    snapshot = private_observation.retained_snapshot(
        fixture.model, fixture.controller._model_file_page_record_with_overlay,
        ModelBuilder().retained_path_pair_sources, selected,
    )
    assert snapshot['model_view']['basis'] == 'child_api_live'
    assert snapshot['model_view']['local_size'] == record['local_size'] == 3
    assert snapshot['model_view']['remote_size'] == record['remote_size'] == 7


def test_root_model_view_matches_actual_roots_api_after_live_divergence():
    from tests.unittests.test_web.test_handler.test_model_api import TestModelApi
    fixture = TestModelApi()
    fixture.setUp()
    pair = 'pair-a'
    root = ModelFile('root.bin', False)
    root.path_pair_id = pair
    root.remote_size = 7
    fixture.model.add_file(root)
    root.local_size = 3
    record = fixture.client.get('/server/model/v1/pairs/pair-a/roots').json['records'][0]
    snapshot = private_observation.retained_snapshot(
        fixture.model, fixture.controller._model_file_page_record_with_overlay,
        ModelBuilder().retained_path_pair_sources, (root.file_id, pair, 'root.bin'),
    )
    assert snapshot['model_view']['basis'] == 'root_api_live'
    assert snapshot['model_view']['local_size'] == record['local_size'] == 3
    assert snapshot['model_view']['remote_size'] == record['remote_size'] == 7


@pytest.mark.parametrize('mode', ['disabled', 'enabled', 'failure'])
@pytest.mark.parametrize('execution', ['inline', 'spawn'])
def test_real_scanner_ipc_and_parent_admission(tmp_path, mode, execution):
    final, stage, capture = (tmp_path / part for part in ('final', 'stage', 'capture'))
    for directory in (final, stage, capture):
        directory.mkdir()
    pair, name = 'private-pair', 'private-target'
    target = ModelFile.build_file_id(name, pair)
    (final / name).write_bytes(b'payload')
    (final / '.fuse_hidden00001').write_bytes(b'hidden')
    env = {'SEEDSYNC_PRIVATE_TERMINAL_JOIN': '0' if mode == 'disabled' else '1',
           'SEEDSYNC_PRIVATE_STATUS_JOIN_DIR': str(capture),
           'SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID': target}
    private_observation._PRIVATE_STATUS_JOIN_STATE.clear()
    with patch.dict(os.environ, env):
        local = LocalScanner(str(final), True, str(stage), path_pair_id=pair)
        scanner = MultiPathLocalScanner([local]) if execution == 'inline' else local
        process = ScannerProcess(scanner, 0, False)
        controller = SimpleNamespace(logger=logging.getLogger('test'),
                                     _Controller__context=SimpleNamespace(breadcrumb_trace=None),
                                     _Controller__path_pairs_by_id={pair: object()},
                                     _Controller__local_scan_process=process)
        if mode == 'failure':
            # A missing staging directory yields a bounded observation failure,
            # while scanning the valid final directory remains unchanged.
            local._LocalScanner__staging_path = str(tmp_path / 'absent-stage')
            local._LocalScanner__staging_scanner = None
        if execution == 'inline':
            process.run_init()
            process._ScannerProcess__run_inline_scan()
        else:
            with process.root_scan_admission_lock:
                generation = process._ScannerProcess__admit_scan_generation_locked(None)
            parent, child = multiprocessing.get_context('spawn').Pipe(duplex=True)
            worker = _create_scanner_worker(scanner, None, None, child, None, 'test', None, None,
                                            generation, process.session_token)
            worker.start()
            child.close()
            while True:
                assert parent.poll(10)
                message = parent.recv()
                if message[0] == 'result':
                    process._ScannerProcess__publish_result(message[1])
                else:
                    assert message[0] == 'success'
                    break
            worker.join(10)
            assert worker.exitcode == 0
            parent.close()
        result = _pop_scan_updates(controller, 'local', process)
        assert result is not None
        assert any(file.name == name for file in result.files)
        process.close_queues()
    actual = rows(capture)
    if mode == 'disabled':
        assert actual == []
    else:
        events = [row for row in actual if row['phase'] == 'terminal_scan_event']
        assert any(row['decision'] == 'admitted' and row['source'] is not None for row in events)
        finished = [row['source'] for row in events if isinstance(row.get('source'), dict) and
                    isinstance(row['source'].get('regular_lineage'), dict) and
                    row['source']['regular_lineage'].get('state') == 'finished']
        assert finished
        assert finished[-1]['regular_lineage']['witness_accepted'] is False
        assert finished[-1]['producer_lineage']['order_basis'] == 'producer_native_time'
        assert finished[-1]['producer_lineage']['inflight_visibility'] == 'unavailable_until_progress_or_failure'
        source = next(row['source'] for row in events if row['source'] is not None)
        assert source['final']['target']['size'] == '7'
        assert source['final']['hidden_candidates'][0]['size'] == '6'
        assert source['final']['candidates_omitted'] is False
        if mode == 'failure':
            assert source['staging']['candidate_outcome'] == 'not_observed'
        raw = json.dumps(actual)
        assert name not in raw and pair not in raw and str(tmp_path) not in raw
    private_observation._PRIVATE_STATUS_JOIN_STATE.clear()


def test_source_identity_keeps_wide_integers_and_reports_stat_failure(tmp_path):
    pair, name = 'pair', 'target'
    target = ModelFile.build_file_id(name, pair)
    (tmp_path / name).write_bytes(b'x')
    scanner = LocalScanner(str(tmp_path), True, path_pair_id=pair)
    env = {'SEEDSYNC_PRIVATE_TERMINAL_JOIN': '1', 'SEEDSYNC_PRIVATE_STATUS_JOIN_DIR': str(tmp_path),
           'SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID': target}
    real_lstat = os.lstat
    def wide(path):
        if str(path) == str(tmp_path / name):
            return SimpleNamespace(st_dev=2**53 + 1, st_ino=2**53 + 3, st_size=2**53 + 5, st_mode=0o100600)
        if str(path).endswith('.lftp'):
            raise PermissionError()
        return real_lstat(path)
    with patch.dict(os.environ, env), patch('controller.scan.local_scanner.os.lstat', side_effect=wide):
        source = scanner.private_terminal_source(pair)
    identity = source['final']['target']
    assert (identity['device'], identity['inode'], identity['size']) == tuple(str(2**53 + n) for n in (1, 3, 5))
    assert source['final']['temporary'] == {'present': None, 'error': 'stat_failed'}


@pytest.mark.parametrize('mode', ['disabled', 'enabled', 'overflow', 'failure', 'byte_budget', 'repeated_failure'])
def test_hidden_witness_uses_full_existing_manifest_only(tmp_path, mode):
    final, capture = tmp_path / 'final', tmp_path / 'capture'
    final.mkdir(); capture.mkdir()
    pair, name = 'private-pair', 'private-target'
    target = ModelFile.build_file_id(name, pair)
    for index in range(270):
        (final / ('normal-%03d' % index)).write_bytes(b'x')
    (final / name).write_bytes(b'payload')
    count = 8 if mode in ('byte_budget', 'repeated_failure') else 5 if mode == 'overflow' else 1
    for index in range(count):
        (final / ('.fuse_hidden%04d' % index)).write_bytes(b'hidden')
    real_scandir = os.scandir
    scans = []
    attempts = []
    class EntryProxy:
        def __init__(self, entry):
            self.entry = entry
        def __getattr__(self, name):
            return getattr(self.entry, name)
        def stat(self, *args, **kwargs):
            if self.entry.name.startswith('.fuse_hidden'):
                attempts.append(self.entry.name)
                if mode in ('failure', 'repeated_failure'):
                    raise OSError('synthetic')
                if mode == 'byte_budget':
                    return SimpleNamespace(st_dev=1, st_ino=10**1100, st_size=6, st_mode=0o100600)
            return self.entry.stat(*args, **kwargs)
    def counted_scandir(path):
        scans.append(str(path))
        with real_scandir(path) as entries:
            ordered = sorted(entries, key=lambda entry: entry.name.startswith('.fuse_hidden'))
            assert next(index for index, entry in enumerate(ordered)
                        if entry.name.startswith('.fuse_hidden')) > 256
            yield from (EntryProxy(entry) for entry in ordered)
    env = {'SEEDSYNC_PRIVATE_TERMINAL_JOIN': '0' if mode == 'disabled' else '1',
           'SEEDSYNC_PRIVATE_STATUS_JOIN_DIR': str(capture),
           'SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID': target}
    private_observation._PRIVATE_STATUS_JOIN_STATE.clear()
    with patch.dict(os.environ, env), patch('os.scandir', side_effect=counted_scandir):
        scanner = MultiPathLocalScanner([LocalScanner(str(final), True, path_pair_id=pair)])
        process = ScannerProcess(scanner, 0, False)
        controller = SimpleNamespace(logger=logging.getLogger('test'),
                                     _Controller__context=SimpleNamespace(breadcrumb_trace=None),
                                     _Controller__path_pairs_by_id={pair: object()},
                                     _Controller__local_scan_process=process)
        process.run_init()
        process._ScannerProcess__run_inline_scan()
        result = _pop_scan_updates(controller, 'local', process)
        process.close_queues()
    assert result is not None and len(result.files) == 271 + count
    assert scans == [str(final)]
    if mode == 'disabled':
        assert rows(capture) == []
    else:
        observed = [row['source']['final'] for row in rows(capture)
                    if row['phase'] == 'terminal_scan_event' and row.get('source')]
        assert observed
        witness = observed[-1]
        assert witness['identity_timing'] == 'progress_callback_resample_after_manifest'
        if mode in ('failure', 'repeated_failure'):
            assert witness['candidate_outcome'] == 'manifest_observation_failed'
            assert witness['candidates_omitted'] is True and witness['hidden_candidates'] == []
            assert len(attempts) == (4 if mode == 'repeated_failure' else 1)
        elif mode == 'byte_budget':
            assert witness['candidates_omitted'] is True and witness['hidden_candidates'] == []
            assert len(attempts) == 1
        else:
            assert witness['candidate_outcome'] == 'manifest_enumeration'
            assert len(witness['hidden_candidates']) == min(count, 4)
            assert witness['candidates_omitted'] is (mode == 'overflow')
            assert all(item['size'] == '6' for item in witness['hidden_candidates'])
            assert all(int(item['before_monotonic_ns']) <= int(item['after_monotonic_ns']) and
                       int(item['before_wall_ns']) > 0 and int(item['after_wall_ns']) > 0
                       for item in witness['hidden_candidates'])
            assert sum(len(json.dumps(item, separators=(',', ':')).encode('utf-8'))
                       for item in witness['hidden_candidates']) <= 1024
    if mode == 'disabled':
        assert attempts == []
    private_observation._PRIVATE_STATUS_JOIN_STATE.clear()


def test_sse_actual_rendered_envelope_survives_background_and_failure(tmp_path):
    pair, name = 'private-pair', 'private-target'
    target = ModelFile.build_file_id(name, pair)
    env = {'SEEDSYNC_PRIVATE_TERMINAL_JOIN': '1', 'SEEDSYNC_PRIVATE_STATUS_JOIN_DIR': str(tmp_path),
           'SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID': target}
    owner = SimpleNamespace(logger=logging.getLogger('test'))
    handler = ModelApiHandler(owner)
    payload = {'records': [{'file_id': target, 'path_pair_id': pair, 'state': 'downloaded',
                            'local_size': 2**53 + 1}], 'model_version': 3}
    private_observation._PRIVATE_STATUS_JOIN_STATE.clear()
    with patch.dict(os.environ, env):
        render = lambda: handler._ModelApiHandler__sse('scoped', 'model-page', payload, 3, 7, pair, 7)
        first = render()
        for _ in range(1000):
            private_observation.emit_terminal(target, 'background', {'size': 2**53 + 1})
        last = render()
        with patch('controller.private_observation.emit_terminal', side_effect=OSError('test')):
            assert render() == first
    result = rows(tmp_path)
    emitted = [row for row in result if row['phase'] == 'terminal_scoped_sse_produced']
    assert len(emitted) == 2 and emitted[0]['sequence'] < emitted[1]['sequence']
    assert all(row['bytes_sha256'] == hashlib.sha256(first.encode()).hexdigest() for row in emitted)
    assert all(row['local_size'] == str(2**53 + 1) and row['state'] == 'downloaded' for row in emitted)
    assert first == last and result[-1]['phase'] == 'capture_incomplete'
    assert name not in json.dumps(result) and pair not in json.dumps(result)
    private_observation._PRIVATE_STATUS_JOIN_STATE.clear()


@pytest.mark.parametrize('mode', ['disabled', 'enabled', 'failure', 'selector_failure'])
def test_real_scoped_stream_yield_matches_finalized_sink(tmp_path, mode):
    from tests.unittests.test_web.test_handler.test_model_api import TestModelApi
    final, capture = tmp_path / 'final', tmp_path / 'capture'
    final.mkdir(); capture.mkdir()
    pair, name = 'private-pair', 'private-target'
    target = ModelFile.build_file_id(name, pair)
    (final / name).write_bytes(b'payload')
    env = {'SEEDSYNC_PRIVATE_TERMINAL_JOIN': '0' if mode == 'disabled' else '1',
           'SEEDSYNC_PRIVATE_STATUS_JOIN_DIR': str(capture),
           'SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID': target}
    private_observation._PRIVATE_STATUS_JOIN_STATE.clear()
    fixture = TestModelApi()
    fixture.setUp()
    controller = fixture.controller
    controller._Controller__path_pairs_by_id = {pair: object()}
    with patch.dict(os.environ, env):
        scanner = MultiPathLocalScanner([LocalScanner(str(final), True, path_pair_id=pair)])
        process = ScannerProcess(scanner, 0, False)
        controller._Controller__local_scan_process = process
        process.run_init()
        process._ScannerProcess__run_inline_scan()
        admitted = _pop_scan_updates(controller, 'local', process)
        assert admitted is not None and any(item.name == name for item in admitted.files)
        process.close_queues()
        controller._Controller__local_scan_process = None

        # Model publication is constructed independently; this test joins the
        # same canonical selection and does not claim scanner-to-model causality.
        fixture.model.add_file(fixture._file(name, pair))
        environ = {}
        setup_testing_defaults(environ)
        bottle.request.bind(environ)
        bottle.response.bind()
        with patch.dict(os.environ, {'SEEDSYNC_PRIVATE_TERMINAL_JOIN': '0'}):
            reference = ModelApiHandler(controller)._ModelApiHandler__handle_stream(pair)
            reference_initial = next(reference)
        stream = ModelApiHandler(controller)._ModelApiHandler__handle_stream(pair)
        initial = next(stream)
        changed = fixture._file(name, pair)
        changed.state = ModelFile.State.DELETED
        fixture.model.update_file(changed)
        with patch.dict(os.environ, {'SEEDSYNC_PRIVATE_TERMINAL_JOIN': '0'}):
            reference_update = next(reference)
        if mode == 'failure':
            with patch('controller.private_observation.emit_terminal', side_effect=OSError('synthetic')):
                update = next(stream)
        elif mode == 'selector_failure':
            with patch.object(private_observation, 'terminal_target', side_effect=OSError('synthetic')):
                update = next(stream)
        else:
            update = next(stream)
        stream.close()
        reference.close()
    assert 'event: model-page\n' in initial
    assert 'event: model-invalidate\n' in update
    assert initial == reference_initial and update == reference_update
    initial_record = json.loads(initial.split('data: ', 1)[1])['records'][0]
    update_record = json.loads(update.split('data: ', 1)[1])['records'][0]
    assert (initial_record['file_id'], initial_record['path_pair_id'], initial_record['state']) == (target, pair, 'default')
    assert (update_record['file_id'], update_record['path_pair_id'], update_record['state']) == (target, pair, 'deleted')
    sink = rows(capture)
    if mode == 'disabled':
        assert sink == []
    else:
        admitted_rows = [row for row in sink if row['phase'] == 'terminal_scan_event' and
                         row['decision'] == 'admitted' and row['source'] is not None]
        sse_rows = [row for row in sink if row['phase'] == 'terminal_scoped_sse_produced']
        assert admitted_rows and sse_rows
        assert admitted_rows[0]['target_ref'] == sse_rows[0]['target_ref']
        assert admitted_rows[0]['source']['final']['target']['size'] == '7'
        assert sse_rows[0]['bytes_sha256'] == hashlib.sha256(initial.encode('utf-8')).hexdigest()
        assert sse_rows[0]['bytes_length'] == len(initial.encode('utf-8'))
        assert sse_rows[0]['target_count'] == 1
        assert sse_rows[0]['state'] == 'default'
        if mode == 'enabled':
            assert len(sse_rows) == 2
            assert sse_rows[1]['bytes_sha256'] == hashlib.sha256(update.encode('utf-8')).hexdigest()
            assert sse_rows[1]['bytes_length'] == len(update.encode('utf-8'))
            assert sse_rows[1]['target_count'] == 1
            assert sse_rows[1]['state'] == 'deleted'
        else:
            assert len(sse_rows) == 1 and sink[-1]['phase'] == 'capture_incomplete'
            assert sink[-1]['failed_phase'] == 'terminal_scoped_sse_produced'
        raw = json.dumps(sink)
        assert name not in raw and pair not in raw and str(tmp_path) not in raw
    private_observation._PRIVATE_STATUS_JOIN_STATE.clear()


@pytest.mark.parametrize("mode", ["enabled", "failure", "disabled"])
def test_selected_effective_build_records_nested_source_and_publication(tmp_path, mode):
    from controller import Controller
    from common.path_pair import PathPair
    from tests.unittests.test_controller.test_model_updater import TestModelUpdater
    from types import MethodType
    pair = "fixture-pair"
    target = ModelFile.build_file_id("root/child.bin", pair)
    final, stage, remote, capture = (tmp_path / name for name in ("final", "stage", "remote", "capture"))
    for path in (final, stage, remote, capture):
        path.mkdir()
    (final / "root").mkdir()
    (remote / "root").mkdir()
    (final / "root" / "child.bin").write_bytes(b"payload")
    (remote / "root" / "child.bin").write_bytes(b"payload")

    scan_fs = Path(updater.__file__).resolve().parent.parent / "scan_fs.py"
    remote_bytes = subprocess.check_output([
        sys.executable, str(scan_fs), str(remote), "--stream", "--stream-batch-size", "64",
    ])
    local_scanner = MultiPathLocalScanner([
        LocalScanner(str(final), False, str(stage), path_pair_id=pair, path_pair_name=pair),
    ])
    local_process = ScannerProcess(local_scanner, 0, False)
    local_admitted = []
    original_local_pop = local_process.pop_results
    def pop_local(*args, **kwargs):
        result = original_local_pop(*args, **kwargs)
        local_admitted.extend(result)
        return result
    local_process.pop_results = pop_local

    fixture = TestModelUpdater("test_joint_noop_successor_records_fresh_pair_authority_tokens")
    controller = fixture._make_v092_pending_completion_controller(path_pair_id=pair)
    builder = controller._Controller__model_builder
    controller._Controller__path_pairs_by_id = {pair: PathPair(str(remote), str(final), name=pair, id=pair)}
    controller._Controller__path_pair_staging_paths = {pair: str(stage)}
    controller._Controller__reconciled_local_path_pair_ids = set()
    controller._Controller__reconciled_remote_path_pair_ids = {pair}
    controller._Controller__local_scan_process = local_process
    controller._model_file_page_record = Controller._model_file_page_record
    controller._model_file_progress_presentation = MethodType(Controller._model_file_progress_presentation, controller)
    controller._model_file_page_record_with_overlay = MethodType(Controller._model_file_page_record_with_overlay, controller)
    env = {
        "SEEDSYNC_PRIVATE_TERMINAL_JOIN": "0" if mode == "disabled" else "1",
        "SEEDSYNC_PRIVATE_STATUS_JOIN_DIR": str(capture),
        "SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID": target,
    }
    private_observation._PRIVATE_STATUS_JOIN_STATE.clear()
    remote_process = None
    stream_calls = []
    try:
        original_emit = private_observation.emit_terminal
        def emit(target_id, phase, details, **options):
            if mode == "failure" and phase == "effective_build":
                raise OSError("synthetic recorder failure")
            return original_emit(target_id, phase, details, **options)
        with patch("controller.scan.remote_scanner.Sshcp") as ssh, patch.dict(os.environ, env), \
                patch.object(private_observation, "emit_terminal", side_effect=emit):
            ssh.return_value.shell.return_value = b""

            def shell_stream(command, on_chunk, *, retain_output=True):
                assert "--stream" in command
                assert "--stream-batch-size 64" in command
                assert retain_output is False
                stream_calls.append(command)
                for offset in range(0, len(remote_bytes), 37):
                    on_chunk(remote_bytes[offset:offset + 37])
                return b""

            ssh.return_value.shell_stream = shell_stream
            remote_scanner = RemoteScanner("fixture", "fixture", None, 22, str(remote), str(scan_fs), "/tmp/scan_fs.py",
                                           path_pair_id=pair, path_pair_name=pair)
            remote_scanner._RemoteScanner__first_run = False
            remote_process = ScannerProcess(MultiPathRemoteScanner([remote_scanner]), 0, False)
            remote_admitted = []
            original_remote_pop = remote_process.pop_results
            def pop_remote(*args, **kwargs):
                result = original_remote_pop(*args, **kwargs)
                remote_admitted.extend(result)
                return result
            remote_process.pop_results = pop_remote
            controller._Controller__remote_scan_process = remote_process
            local_process.run_init()
            remote_process.run_init()
            local_process._ScannerProcess__run_inline_scan()
            remote_process._ScannerProcess__run_inline_scan()
            assert local_process.has_pending_results()
            assert remote_process.has_pending_results()
            updater.ModelUpdater(controller).update()
            assert len(stream_calls) == 1
    finally:
        local_process.close_queues()
        if remote_process is not None:
            remote_process.close_queues()

    assert local_admitted and remote_admitted
    final_results = {"local": local_admitted[-1], "remote": remote_admitted[-1]}
    for side, result in final_results.items():
        assert result.is_scan_final is True
        assert result.scanned_path_pair_ids == {pair}
        assert result.completed_path_pair_ids == {pair}
        assert len(result.files) == 1 and result.files[0].name == "root"
        assert result.files[0].is_dir is True
        assert result.files[0].size == 7
        assert any(child.name == "child.bin" and child.size == 7 for child in result.files[0].iter_children())

    records = rows(capture)
    root_id = ModelFile.build_file_id("root", pair)
    final_root = controller._Controller__model.get_file(root_id)
    assert final_root.name == "root" and final_root.is_dir
    final_leaf = next(child for child in final_root.iter_children() if child.name == "child.bin")
    assert final_leaf.local_size == 7 and final_leaf.remote_size == 7
    if mode == "disabled":
        assert not any(row["phase"].startswith("terminal_effective_") for row in records)
        return
    if mode == "failure":
        assert any(row["phase"] == "capture_incomplete" and
                   row.get("failed_phase") == "terminal_effective_build" for row in records)
        return
    intake = {row["phase"]: row for row in records if row["phase"] in {
        "terminal_local_scan_intake", "terminal_remote_scan_intake",
    }}
    assert intake["terminal_local_scan_intake"]["selected_tree"]["state"] == "present"
    assert intake["terminal_local_scan_intake"]["selected_tree"]["size"] == "7"
    assert intake["terminal_remote_scan_intake"]["selected_tree"]["state"] == "present"
    assert intake["terminal_remote_scan_intake"]["selected_tree"]["size"] == "7"

    effective = [row for row in records if row["phase"] == "terminal_effective_build"]
    after = [row for row in records if row["phase"] == "terminal_effective_after"]
    assert len(effective) == 1, [row["phase"] for row in records]
    assert len(after) == 1, [row["phase"] for row in records]
    before = effective[0]
    assert before["selection"] != "root_unobserved", before
    assert before["local_leaf"]["size"] == "7"
    assert before["remote_leaf"]["size"] == "7"
    assert before["built_leaf"]["local_size"] == "7"
    assert before["built_leaf"]["remote_size"] == "7"
    assert after[0]["join"] == before["join"]
    after_view = after[0]["after"]
    assert type(after_view["version"]) is int
    assert after_view["version"] >= before["built_version"]
    after_leaf = after_view["leaf"]
    assert after_leaf["state"] == "present"
    assert after_leaf["basis"] == "child_api_live"
    assert after_leaf["local_size"] == "7"
    assert after_leaf["remote_size"] == "7"


@pytest.mark.parametrize("mode", ["enabled", "failure", "disabled", "unselected", "malformed", "stat_failure", "hook_failure", "wide", "collision", "collision_failed_stage"])
def test_selected_regular_scanner_stat_to_publication(tmp_path, mode):
    from controller import Controller
    from common.path_pair import PathPair
    from tests.unittests.test_controller.test_model_updater import TestModelUpdater
    from types import MethodType
    pair = "fixture-pair"
    target = ModelFile.build_file_id("root", pair)
    final, stage, remote, capture = (tmp_path / name for name in ("final", "stage", "remote", "capture"))
    for path in (final, stage, remote, capture):
        path.mkdir()
    (final / "root").write_bytes(b"payload")
    (remote / "root").write_bytes(b"payload")
    if mode in ("collision", "collision_failed_stage"):
        (stage / "root").write_bytes(b"staged!")

    scan_fs = Path(updater.__file__).resolve().parent.parent / "scan_fs.py"
    remote_bytes = subprocess.check_output([
        sys.executable, str(scan_fs), str(remote), "--stream", "--stream-batch-size", "64",
    ])
    local_scanner = MultiPathLocalScanner([
        LocalScanner(str(final), False, str(stage), path_pair_id=pair, path_pair_name=pair),
    ])
    local_process = ScannerProcess(local_scanner, 0, False)
    local_admitted = []
    original_local_pop = local_process.pop_results
    def pop_local(*args, **kwargs):
        result = original_local_pop(*args, **kwargs)
        local_admitted.extend(result)
        return result
    local_process.pop_results = pop_local

    fixture = TestModelUpdater("test_joint_noop_successor_records_fresh_pair_authority_tokens")
    controller = fixture._make_v092_pending_completion_controller(path_pair_id=pair)
    builder = controller._Controller__model_builder
    controller._Controller__path_pairs_by_id = {pair: PathPair(str(remote), str(final), name=pair, id=pair)}
    controller._Controller__path_pair_staging_paths = {pair: str(stage)}
    controller._Controller__reconciled_local_path_pair_ids = set()
    controller._Controller__reconciled_remote_path_pair_ids = {pair}
    controller._Controller__local_scan_process = local_process
    controller._has_active_collision_comparison = lambda *_args: False
    controller._model_file_page_record = Controller._model_file_page_record
    controller._model_file_progress_presentation = MethodType(Controller._model_file_progress_presentation, controller)
    controller._model_file_page_record_with_overlay = MethodType(Controller._model_file_page_record_with_overlay, controller)
    env = {
        "SEEDSYNC_PRIVATE_TERMINAL_JOIN": "0" if mode == "disabled" else "1",
        "SEEDSYNC_PRIVATE_STATUS_JOIN_DIR": str(capture),
        "SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID": (ModelFile.build_file_id("root", "other-pair")
            if mode == "unselected" else "invalid" if mode == "malformed" else target),
    }
    private_observation._PRIVATE_STATUS_JOIN_STATE.clear()
    remote_process = None
    stream_calls = []
    try:
        original_emit = private_observation.emit_terminal
        def emit(target_id, phase, details, **options):
            if mode == "failure" and phase == "effective_build":
                raise OSError("synthetic recorder failure")
            return original_emit(target_id, phase, details, **options)
        from system import SystemScanner
        original_create = SystemScanner._SystemScanner__create_system_file
        class StatProxy:
            def __init__(self, wrapped):
                self.wrapped = wrapped
            def __getattr__(self, name):
                if name == "st_ino":
                    if mode == "hook_failure":
                        raise ValueError("synthetic diagnostic observation failure")
                    if mode == "wide":
                        return 2 ** 53 + 13
                return getattr(self.wrapped, name)
        class EntryProxy:
            def __init__(self, wrapped):
                self.wrapped = wrapped
            def __getattr__(self, name):
                return getattr(self.wrapped, name)
            def stat(self, *args, **kwargs):
                return StatProxy(self.wrapped.stat(*args, **kwargs))
        def create(scanner, entry):
            if mode in ("hook_failure", "wide") and os.path.dirname(entry.path) == str(final):
                entry = EntryProxy(entry)
            return original_create(scanner, entry)
        original_stat = SystemScanner.private_terminal_stat
        def stat_observation(scanner):
            if mode == "stat_failure":
                raise OSError("synthetic diagnostic failure")
            if mode == "collision_failed_stage" and scanner.path_to_scan == str(stage):
                return {"state": "observation_failed"}
            return original_stat(scanner)
        with patch("controller.scan.remote_scanner.Sshcp") as ssh, patch.dict(os.environ, env), \
                patch.object(private_observation, "emit_terminal", side_effect=emit), \
                patch.object(SystemScanner, "private_terminal_stat", stat_observation), \
                patch.object(SystemScanner, "_SystemScanner__create_system_file", create):
            ssh.return_value.shell.return_value = b""

            def shell_stream(command, on_chunk, *, retain_output=True):
                assert "--stream" in command
                assert "--stream-batch-size 64" in command
                assert retain_output is False
                stream_calls.append(command)
                for offset in range(0, len(remote_bytes), 37):
                    on_chunk(remote_bytes[offset:offset + 37])
                return b""

            ssh.return_value.shell_stream = shell_stream
            remote_scanner = RemoteScanner("fixture", "fixture", None, 22, str(remote), str(scan_fs), "/tmp/scan_fs.py",
                                           path_pair_id=pair, path_pair_name=pair)
            remote_scanner._RemoteScanner__first_run = False
            remote_process = ScannerProcess(MultiPathRemoteScanner([remote_scanner]), 0, False)
            remote_admitted = []
            original_remote_pop = remote_process.pop_results
            def pop_remote(*args, **kwargs):
                result = original_remote_pop(*args, **kwargs)
                remote_admitted.extend(result)
                return result
            remote_process.pop_results = pop_remote
            controller._Controller__remote_scan_process = remote_process
            local_process.run_init()
            remote_process.run_init()
            local_process._ScannerProcess__run_inline_scan()
            remote_process._ScannerProcess__run_inline_scan()
            assert local_process.has_pending_results()
            assert remote_process.has_pending_results()
            updater.ModelUpdater(controller).update()
            assert len(stream_calls) == 1
    finally:
        local_process.close_queues()
        if remote_process is not None:
            remote_process.close_queues()

    assert local_admitted and remote_admitted
    final_results = {"local": local_admitted[-1], "remote": remote_admitted[-1]}
    for side, result in final_results.items():
        assert result.is_scan_final is True
        assert result.scanned_path_pair_ids == {pair}
        assert result.completed_path_pair_ids == {pair}
        assert len(result.files) == 1 and result.files[0].name == "root"
        assert result.files[0].is_dir is False
        assert result.files[0].size == 7
        assert result.files[0].is_staging is False
        assert result.files[0].status_sidecar_ready is False
        if side == "local":
            assert result.files[0].has_staging_collision is (mode in ("collision", "collision_failed_stage"))
        assert result.files[0].path_pair_id == pair

    records = rows(capture)
    assert str(final) not in repr(records) and pair not in repr(records)
    root_id = ModelFile.build_file_id("root", pair)
    final_root = controller._Controller__model.get_file(root_id)
    assert final_root.name == "root" and not final_root.is_dir
    final_leaf = final_root
    assert final_leaf.local_size == 7 and final_leaf.remote_size == 7
    if mode in ("collision", "collision_failed_stage"):
        assert final_leaf.state != ModelFile.State.DOWNLOADED
        selected = [row["source"] for row in records if row.get("phase") == "terminal_scan_event" and
                    isinstance(row.get("source"), dict) and
                    isinstance(row["source"].get("scanner_merge"), dict)]
        assert selected
        merge = selected[-1]["scanner_merge"]
        assert merge["state"] == ("final_clone_collision" if mode == "collision" else "unknown")
        assert merge["staging_presence"] == "present"
        assert merge["builder_source_identity"] == "not_established"
        builder_rows = [row for row in records if row.get("phase") == "terminal_regular_builder"]
        scan_rows = [row for row in records if row.get("phase") == "terminal_scan_event" and
                     isinstance(row.get("source"), dict) and row["source"].get("scanner_merge") == merge]
        assert scan_rows
        assert builder_rows, [(row.get("phase"), row.get("decision")) for row in records]
        joined = builder_rows[-1]
        assert joined.get("source_session") == scan_rows[-1]["scan_session"]
        assert joined.get("source_generation") == scan_rows[-1]["generation"]
        assert joined.get("builder_object_match") in (True, None)
        return
    assert final_leaf.state == ModelFile.State.DOWNLOADED
    assert final_leaf.complete_local_coverage is True
    if mode in ("disabled", "unselected", "malformed"):
        assert not any(isinstance(row.get("source"), dict) and
                       isinstance(row["source"].get("scanner_stat"), dict) and
                       row["source"]["scanner_stat"].get("state") == "present" for row in records)
        return
    if mode == "failure":
        assert any(row["phase"] == "capture_incomplete" and
                   row.get("failed_phase") == "terminal_effective_build" for row in records)
        return
    if mode == "hook_failure":
        assert any(row.get("phase") == "terminal_scan_event" and
                   isinstance(row.get("source"), dict) and
                   row["source"].get("scanner_stat", {}).get("state") == "observation_failed"
                   for row in records)
        return
    if mode == "stat_failure":
        assert any(row.get("phase") == "terminal_scan_event" and
                   row.get("source", {}).get("outcome") == "capture_failed" for row in records
                   if isinstance(row.get("source"), dict))
        return
    intake = {row["phase"]: row for row in records if row["phase"] in {
        "terminal_local_scan_intake", "terminal_remote_scan_intake",
    }}
    assert intake["terminal_local_scan_intake"]["selected_tree"]["state"] == "present"
    assert intake["terminal_local_scan_intake"]["selected_tree"]["size"] == "7"
    assert intake["terminal_remote_scan_intake"]["selected_tree"]["state"] == "present"
    assert intake["terminal_remote_scan_intake"]["selected_tree"]["size"] == "7"

    effective = [row for row in records if row["phase"] == "terminal_effective_build"]
    after = [row for row in records if row["phase"] == "terminal_effective_after"]
    assert len(effective) == 1, [row["phase"] for row in records]
    assert len(after) == 1, [row["phase"] for row in records]
    before = effective[0]
    assert before["selection"] != "root_unobserved", before
    assert before["local_leaf"]["size"] == "7"
    assert before["remote_leaf"]["size"] == "7"
    assert before["built_leaf"]["local_size"] == "7"
    assert before["built_leaf"]["remote_size"] == "7"
    assert after[0]["join"] == before["join"]
    after_view = after[0]["after"]
    assert type(after_view["version"]) is int
    assert after_view["version"] >= before["built_version"]
    after_leaf = after_view["leaf"]
    assert after_leaf["state"] == "present"
    assert after_leaf["local_size"] == "7"
    assert after_leaf["remote_size"] == "7"

    observed = [row for row in records if row.get("phase") == "terminal_scan_event" and
                isinstance(row.get("source"), dict) and
                isinstance(row["source"].get("scanner_stat"), dict) and
                row["source"]["scanner_stat"].get("state") == "present"]
    assert observed
    record = observed[-1]
    expected = os.stat(final / "root")
    assert record["source"]["scanner_stat"]["inode"] == str(2 ** 53 + 13 if mode == "wide" else expected.st_ino)
    assert record["source"]["scanner_stat"]["device"] == str(expected.st_dev)
    assert record["source"]["scanner_stat"]["size"] == str(expected.st_size)
    assert record["source"]["scanner_stat"]["mtime_ns"] == str(expected.st_mtime_ns)
    assert record["decision"] == "admitted"
    assert record["source"]["producer_lineage"]["generation"] == record["generation"]
    assert record["source"]["producer_lineage"]["session"] == record["scan_session"]
    assert any(row.get("phase") == "terminal_regular_builder" and row.get("builder_object_match") is True and
               row.get("source_generation") == record["generation"] and
               row.get("source_session") == record["scan_session"] for row in records)
    assert any(row.get("phase") == "terminal_publication" and row.get("published_present") is True
               for row in records)


@pytest.mark.parametrize("kind", ["both", "stage_only", "stage_wide"])
def test_selected_regular_final_and_staging_stat_at_actual_admission(tmp_path, kind):
    final, stage, capture = (tmp_path / name for name in ("final", "stage", "capture"))
    for directory in (final, stage, capture):
        directory.mkdir()
    if kind == "both":
        (final / "root").write_bytes(b"final")
    (stage / "root").write_bytes(b"stage-data")
    pair = "fixture-pair"
    target = ModelFile.build_file_id("root", pair)
    env = {"SEEDSYNC_PRIVATE_TERMINAL_JOIN": "1", "SEEDSYNC_PRIVATE_STATUS_JOIN_DIR": str(capture),
           "SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID": target}
    scanner = MultiPathLocalScanner([LocalScanner(str(final), False, str(stage), path_pair_id=pair)])
    process = ScannerProcess(scanner, 0, False)
    controller = SimpleNamespace(logger=logging.getLogger("test"),
        _Controller__context=SimpleNamespace(breadcrumb_trace=None),
        _Controller__path_pairs_by_id={pair: object()})
    private_observation._PRIVATE_STATUS_JOIN_STATE.clear()
    from system import SystemScanner
    original_create = SystemScanner._SystemScanner__create_system_file
    class WideStat:
        def __init__(self, value): self.value = value
        def __getattr__(self, name):
            return 2 ** 53 + 21 if name == "st_ino" else getattr(self.value, name)
    class WideEntry:
        def __init__(self, value): self.value = value
        def __getattr__(self, name): return getattr(self.value, name)
        def stat(self, *args, **kwargs): return WideStat(self.value.stat(*args, **kwargs))
    def create(owner, entry):
        return original_create(owner, WideEntry(entry) if kind == "stage_wide" and
                               os.path.dirname(entry.path) == str(stage) else entry)
    try:
        with patch.dict(os.environ, env), patch.object(
                SystemScanner, "_SystemScanner__create_system_file", create):
            process.run_init()
            process._ScannerProcess__run_inline_scan()
            result = _pop_scan_updates(controller, "local", process)
            assert result is not None
    finally:
        process.close_queues()
    records = rows(capture)
    source = next(row["source"] for row in records if row.get("phase") == "terminal_scan_event"
                  and isinstance(row.get("source"), dict)
                  and row["source"].get("scanner_staging_stat", {}).get("state") == "present")
    staged = os.stat(stage / "root")
    assert source["scanner_staging_stat"]["inode"] == str(2 ** 53 + 21 if kind == "stage_wide" else staged.st_ino)
    assert source["scanner_staging_stat"]["size"] == str(staged.st_size)
    assert source["scanner_staging_stat"]["alias"] == "direct"
    if kind == "both":
        assert source["scanner_stat"]["inode"] == str(os.stat(final / "root").st_ino)
        assert source["scanner_merge"]["state"] == "final_clone_collision"
    else:
        assert source["scanner_stat"]["state"] == "unobserved"
        assert source["scanner_merge"]["state"] == "staging_only"
    assert source["scanner_merge"]["builder_source_identity"] == "not_established"
    assert str(final) not in repr(records) and pair not in repr(records)
