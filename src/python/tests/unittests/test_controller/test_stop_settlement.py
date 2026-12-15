"""Stop HTTP settlement through the controller's actual executor and status seam."""
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from webtest import TestApp as _WebTestApp
from web import WebAppBuilder
from web.handler.controller import ControllerHandler
from controller import Controller
from controller.lftp_status_intake import StatusReceipt
from controller.controller import _LftpOperation
from controller.controller_persist import ControllerPersist
from controller.folder_write_lifecycle import FolderWrites
from controller.stop_command import StopLaunch, StopRoute
from controller.stop_settlement import StopAdmission, StopRestore, StopSettlement
from lftp import Lftp, LftpJobStatus, LftpJobStatusParser
from model import ModelFile
import tests.unittests.test_controller.test_controller as controller_fixture
import tests.integration.test_web.test_handler.test_controller as handler_fixture


def _settle(controller, statuses, healthy, epoch, _parse_outcome, membership_complete):
    controller._Controller__path_pair_staging_paths = {'pair-a': '/stage/a'}
    rows = tuple((s.file_id, s.path_pair_id, s.remote_path, s.local_path,
                  s.type, s.state, s.job_correlation) for s in statuses)
    controller._Controller__settle_stops_from_snapshot(rows, healthy, epoch, membership_complete)


@pytest.mark.parametrize('outcome,expected', [(True, 200), (False, 409), (RuntimeError('failure'), 500)])
def test_stop_handler_waits_for_backend_and_exact_post_stop_status(outcome, expected):
    ct = controller_fixture.TestController()
    ct.setUp()
    ht = handler_fixture.TestControllerHandler()
    ht.setUp()
    controller = ct.controller
    persist = ControllerPersist()
    controller._Controller__persist = persist
    controller._Controller__started = True

    def operation_count():
        census = controller.get_performance_diagnostic_runtime_counts()['lftp_operations']
        assert census['known'] is True
        return census['count']

    file = ModelFile('target.bin', False)
    file.path_pair_id = 'pair-a'
    file.state = ModelFile.State.DOWNLOADING
    file.is_stoppable = True
    file.remote_size = 100
    controller._Controller__model.get_file.return_value = file
    controller._install_owner_model_file_command_identities_locked(((file.file_id, file.name, file.path_pair_id),))
    controller._Controller__path_pairs_by_id = {'pair-a': SimpleNamespace(remote_path='/remote/a', local_path='/local/a')}
    controller._Controller__path_pair_staging_paths = {'pair-a': '/stage/a'}
    backend = Lftp.__new__(Lftp)
    backend.kill = MagicMock()
    controller._Controller__lftp = backend
    entered, release = threading.Event(), threading.Event()
    def kill(*_args, **_kwargs):
        entered.set()
        assert release.wait(3)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome
    backend.kill.side_effect = kill
    peer = LftpJobStatus(1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING,
                         'peer.bin', '', remote_path='/remote/a/peer.bin', local_path='/stage/a/peer.bin')
    peer.path_pair_id = 'pair-a'
    backend._status_with_private_census = MagicMock(return_value=([peer], True, True))
    app = WebAppBuilder(ht.context, controller, ht.auto_queue_persist, ht.auth_store).build()
    client = _WebTestApp(app, extra_environ={'HTTP_AUTHORIZATION': 'Bearer ' + ht.integration_admin_secret})
    replies = []
    thread = threading.Thread(target=lambda: replies.append(client.post(
        '/server/command/stop/target.bin', params={'file_id': file.file_id, 'path_pair_id': 'pair-a'},
        expect_errors=True)))
    try:
        with patch.object(ControllerHandler, '_ACTION_TIMEOUT', 2):
            thread.start()
            for _ in range(200):
                if not controller._Controller__command_queue.empty():
                    break
                time.sleep(.005)
            with persist.state_transaction():
                controller._Controller__process_commands()
            assert entered.wait(1) and thread.is_alive()
            assert operation_count() == 1
            controller.get_model_summary = lambda *, lock_timeout=None: {'model_version': 1}
            summary = client.get('/server/model/v1/summary')
            assert summary.status_code == 200 and summary.json['model_version'] == 1
            release.set()
            operation = controller._Controller__lftp_owner._operations[0]
            try:
                operation.future.result(timeout=1)
            except RuntimeError:
                pass
            assert operation_count() == 1
            with persist.state_transaction():
                controller._Controller__drain_lftp_operations()
            if outcome is True:
                assert thread.is_alive()
                assert operation_count() == 1
                assert controller._get_lftp_status_snapshot() is None
                controller._Controller__lftp_owner.status_future.result(timeout=1)
                # The normal process drains the executor before ModelUpdater
                # considers whether to consume this completed status future.
                with persist.state_transaction():
                    controller._Controller__drain_lftp_operations()
                assert controller._lftp_status.next_poll_at is None
                assert controller._get_lftp_status_snapshot()[1] is True
            thread.join(1)
            assert not thread.is_alive()
            assert replies[0].status_code == expected
            with persist.state_transaction():
                controller._Controller__drain_lftp_operations()
            assert operation_count() == 0
    finally:
        release.set()
        thread.join(3)
        executor = controller._Controller__lftp_owner._executor
        if executor is not None:
            executor.shutdown(wait=True)
        ht.tearDown()
        ct.doCleanups()


@pytest.mark.parametrize('case', ['stale', 'unhealthy', 'unscoped', 'ancestor', 'duplicate'])
def test_stop_snapshot_retains_uncertain_target(case):
    ct = controller_fixture.TestController()
    ct.setUp()
    controller = ct.controller
    file_id = ModelFile.build_file_id('root/target.bin', 'pair-a')
    callback = SimpleNamespace(on_success=lambda: pytest.fail('uncertain status settled Stop'),
                               on_failure=lambda *_args: pytest.fail('unexpected failure'))
    future = Future()
    future.set_result(True)
    operation = _LftpOperation('stop', future, file_id, 1, stop=StopSettlement(
                                                               callbacks=[callback],
                                                               remote_path='/remote/a/root/target.bin',
                                                               pair_id='pair-a',
                                                               epoch=3,
                                                               waiting=True,
                                                           ))
    controller._Controller__pending_queues._revisions = {file_id: 1}
    controller._Controller__lftp_owner._operations = [operation]
    controller._Controller__path_pairs_by_id = {'pair-a': SimpleNamespace(remote_path='/remote/a', local_path='/local/a')}
    row = LftpJobStatus(1, LftpJobStatus.Type.MIRROR if case == 'ancestor' else LftpJobStatus.Type.GET,
                        LftpJobStatus.State.RUNNING, 'root' if case == 'ancestor' else 'root/peer.bin', '',
                        remote_path='/remote/a/root' if case == 'ancestor' else '/remote/a/root/peer.bin',
                        local_path='/stage/a/root')
    row.path_pair_id = None if case == 'unscoped' else 'pair-a'
    statuses = [row, row] if case == 'duplicate' else [row]
    _settle(controller, statuses, case != 'unhealthy', 2 if case == 'stale' else 3, 'complete_success', True)
    assert operation.stop.callbacks is not None


def test_superseded_stop_does_not_undo_newer_lifecycle():
    ct = controller_fixture.TestController()
    ct.setUp()
    controller = ct.controller
    file_id = ModelFile.build_file_id('root/target.bin', 'pair-a')
    received = []
    callback = SimpleNamespace(on_success=lambda: received.append('success'),
                               on_failure=lambda _message, status: received.append(status))
    future = Future()
    future.set_result(True)
    operation = _LftpOperation('stop', future, file_id, 1, stop=StopSettlement(callbacks=[callback], epoch=3, waiting=True))
    controller._Controller__pending_queues._revisions = {file_id: 2}
    controller._Controller__lftp_owner._operations = [operation]
    controller._Controller__persist.stopped_file_names = {file_id}
    controller._Controller__drain_lftp_operations()
    assert received == [409]
    assert file_id in controller._Controller__persist.stopped_file_names
    assert controller._Controller__lftp_owner._operations == []


def test_unknown_status_can_retry_and_settle_exactly_once():
    ct = controller_fixture.TestController()
    ct.setUp()
    controller = ct.controller
    file_id = ModelFile.build_file_id('root/target.bin', 'pair-a')
    received = []
    callback = SimpleNamespace(on_success=lambda: received.append('success'),
                               on_failure=lambda _message, status: received.append(status))
    future = Future()
    future.set_result(True)
    operation = _LftpOperation('stop', future, file_id, 1, stop=StopSettlement(
                                                               callbacks=[callback],
                                                               remote_path='/remote/a/root/target.bin',
                                                               pair_id='pair-a',
                                                               epoch=3,
                                                               waiting=True,
                                                           ))
    controller._Controller__pending_queues._revisions = {file_id: 1}
    controller._Controller__lftp_owner._operations = [operation]
    controller._Controller__path_pairs_by_id = {'pair-a': SimpleNamespace(remote_path='/remote/a', local_path='/local/a')}
    unknown = LftpJobStatus(1, LftpJobStatus.Type.GET, LftpJobStatus.State.RUNNING, 'target.bin', '',
                            remote_path='/unknown/target.bin', local_path='/stage/a')
    _settle(controller, [unknown], True, 3, 'complete_success', True)
    assert received == []
    controller._lftp_status.next_poll_at = None
    controller._lftp_status.idle_authoritative = True
    controller._Controller__drain_lftp_operations()
    assert controller._lftp_status.next_poll_at is not None
    assert controller._lftp_status.idle_authoritative is True
    _settle(controller, [], True, 3, 'blank_empty', True)
    _settle(controller, [], True, 3, 'blank_empty', True)
    controller._Controller__drain_lftp_operations()
    assert received == ['success']


@pytest.mark.parametrize('frame,settles,outcome', [
    ('', True, 'blank_empty'),
    ('jobs -v\n[0] queue (sftp://u:@host)\n', False, 'partial_queue'),
    ('[2] unexpected-command /remote/a/root/target.bin\njobs -v\n', False, 'blank_empty'),
    ('jobs -v\n[0] queue (sftp://u:@host)\nsftp://u:@host/remote\nQueue is running.\n'
     '/s eta:25m [Receiving data]\n', False, 'blank_empty'),
    ('jobs -v\n[0] queue (sftp://u:@host)\nsftp://u:@host/remote\nQueue is running.\n'
     'mirror: Access failed: temporary failure\n', False, 'blank_empty'),
    ('jobs -v\n[0] queue (sftp://u:@host)\nsftp://u:@host/remote\n'
     'Now executing: [9] get -c /remote/a/root/target.bin -o /stage/a/root/\n', False, 'blank_empty'),
    ('jobs -v\n[0] queue (sftp://u:@host)\nsftp://u:@host/remote\nQueue is running.\n'
     'Commands queued:\n1. get -c /remote/a/root/target.bin -o /stage/a/root/\n'
     'get: Access failed: Wrong type\n', False, 'hard_error'),
    ('jobs -v\n[0] queue (sftp://u:@host)\nsftp://u:@host/remote\nQueue is running.\n'
     '[1] mirror -c /remote/a/peer /stage/a/ -- 1/2 (50%)\n', True, 'complete_success'),
    ('jobs -v\n[0] queue (sftp://u:@host)\nsftp://u:@host/remote\nQueue is running.\n'
     '[1] mirror -c /remote/a/peer /stage/a/ -- 1/2 (50%)\n'
     '[2] unexpected-command /remote/a/root/target.bin\n', False, 'complete_success'),
    ('[0] queue (sftp://u:@host)\nsftp://u:@host/remote\n'
     'Now executing: [2] mirror -c /remote/a/peer /stage/a/ -- 1/2 (50%)\n'
     '[2] mirror -c /remote/a/peer /stage/a/  -- 1/2 (50%)\n', True, 'complete_success'),
    ('[0] queue (sftp://u:@host)\nsftp://u:@host/remote\n'
     'Now executing: [2] mirror -c /remote/a/peer /stage/a/ -- 1/2 (50%)\n'
     '-[2] mirror -c /remote/a/peer /stage/a/  -- 1/2 (50%)\n'
     '[2] mirror -c /remote/a/peer /stage/a/  -- 1/2 (50%)\n', False, 'complete_success'),
    ('[0] queue (sftp://u:@host)\nsftp://u:@host/remote\n'
     'Now executing: [2] mirror -c /remote/a/peer /stage/a/ -- 1/2 (50%)\n'
     'Commands queued:\n1. get -c /remote/a/root/target.bin -o /stage/a/root/\n'
     '[2] mirror -c /remote/a/peer /stage/a/  -- 1/2 (50%)\n', False, 'complete_success'),
    ('[0] queue (sftp://u:@host)\nsftp://u:@host/remote\n'
     'Now executing: [2] mirror -c /remote/a/root/target.bin /stage/a/ -- 1/2 (50%)\n'
     '[2] mirror -c /remote/a/peer /stage/a/  -- 1/2 (50%)\n', False, 'complete_success'),
])
def test_real_parser_and_status_gate_stop_membership(frame, settles, outcome):
    from tests.unittests.test_lftp.test_lftp_status_diagnostics import TestLftpStatusDiagnostics
    ct = controller_fixture.TestController()
    ct.setUp()
    controller = ct.controller
    backend = TestLftpStatusDiagnostics._build_lftp()
    backend._Lftp__job_status_parser = LftpJobStatusParser()
    backend._Lftp__run_command = MagicMock(return_value=frame)
    backend._Lftp__path_pairs_by_id = {
        'pair-a': {'name': 'A', 'remote_path': '/remote/a', 'local_path': '/library/a'},
    }
    controller._Controller__lftp = backend
    controller._Controller__path_pairs_by_id = {'pair-a': SimpleNamespace(remote_path='/remote/a', local_path='/local/a')}
    controller._Controller__path_pair_staging_paths = {'pair-a': '/stage/a'}
    file_id = ModelFile.build_file_id('root/target.bin', 'pair-a')
    received = []
    callback = SimpleNamespace(on_success=lambda: received.append('success'),
                               on_failure=lambda _message, status: received.append(status))
    future = Future()
    future.set_result(True)
    operation = _LftpOperation('stop', future, file_id, 1, stop=StopSettlement(
                                                               callbacks=[callback],
                                                               remote_path='/remote/a/root/target.bin',
                                                               pair_id='pair-a',
                                                               epoch=0,
                                                               waiting=True,
                                                           ))
    controller._Controller__pending_queues._revisions = {file_id: 1}
    controller._Controller__lftp_owner._operations = [operation]
    try:
        assert controller._get_lftp_status_snapshot() is None
        controller._Controller__lftp_owner.status_future.result(timeout=2)
        with patch.object(
            controller._Controller__child_resumes, 'observe_census',
            wraps=controller._Controller__child_resumes.observe_census,
        ) as child_observer:
            snapshot = controller._get_lftp_status_snapshot()
        assert snapshot is not None
        census = controller._lftp_status.census
        child_observer.assert_called_once()
        assert child_observer.call_args.args[0] is snapshot[0]
        assert child_observer.call_args.args[1] is census
        assert census[1] is snapshot[1]
        if settles:
            assert census[2] is True
        assert backend.last_status_parse_outcome == outcome
        if outcome == 'hard_error':
            assert snapshot == ([], True)  # Preserve the existing general status contract.
        if 'unexpected-command' in frame and outcome == 'complete_success':
            assert snapshot[1] is True and len(snapshot[0]) == 1
            assert controller._lftp_status.census[2] is False
        assert (received == ['success']) is settles
    finally:
        controller._Controller__lftp_owner._executor.shutdown(wait=True)


def test_pending_stop_keeps_waiter_and_worker_ownership():
    ct = controller_fixture.TestController()
    ct.setUp()
    controller = ct.controller
    file_id = 'target.bin'
    future = Future()
    operation = _LftpOperation('stop', future, file_id, 1, stop=StopSettlement(callbacks=[object()]))
    controller._Controller__pending_queues._revisions = {file_id: 1}
    controller._Controller__persist.stopped_file_names = {file_id}
    controller._Controller__lftp_owner._operations = [operation]
    controller._Controller__drain_lftp_operations()
    assert operation.stop.callbacks is not None
    assert controller._Controller__lftp_owner._operations == [operation]
    future.set_result(False)
    controller._Controller__drain_lftp_operations()
    assert file_id not in controller._Controller__persist.stopped_file_names


def test_cancelled_stop_rolls_back_and_reports_unavailable():
    ct = controller_fixture.TestController()
    ct.setUp()
    controller = ct.controller
    file_id = 'target.bin'
    received = []
    callback = SimpleNamespace(on_success=lambda: received.append('success'),
                               on_failure=lambda _message, status: received.append(status))
    future = Future()
    assert future.cancel()
    controller._Controller__lftp_owner._operations = [_LftpOperation('stop', future, file_id, 1,
                                                              stop=StopSettlement(callbacks=[callback]))]
    controller._Controller__pending_queues._revisions = {file_id: 1}
    controller._Controller__persist.stopped_file_names = {file_id}
    controller._Controller__drain_lftp_operations()
    assert received == [503]
    assert file_id not in controller._Controller__persist.stopped_file_names


@pytest.mark.parametrize(('outcome', 'newer_intent', 'marked', 'predecessor_failed'), [
    ('rejected', False, False, False),
    ('rejected', True, True, False),
    ('rejected', False, True, True),
    ('error', False, False, False),
])
def test_current_stop_failure_restores_only_owned_admission(outcome, newer_intent, marked, predecessor_failed):
    from controller.controller import PendingQueueDispatch

    ct = controller_fixture.TestController()
    ct.setUp()
    controller = ct.controller
    target = ModelFile('target', True)
    owner = controller._Controller__lftp_owner
    target.path_pair_id = 'pair-a'
    target.state = ModelFile.State.DOWNLOADING
    target.is_stoppable = True
    file_id = target.file_id
    peer_id = ModelFile.build_file_id(target.name, 'pair-b')
    old, newer = ('a' * 64, 'b' * 64), ('c' * 64, 'd' * 64)
    persist = ControllerPersist()
    persist.folder_resume_intents = {file_id: old, peer_id: newer}
    if marked:
        persist.stopped_file_names.add(file_id)
    controller._Controller__persist = persist
    controller._Controller__persist_controller_state = MagicMock()
    controller._Controller__model.get_file.return_value = target
    controller._Controller__lftp.backend_name = 'lftp'
    registry = controller._Controller__pending_queues
    sequence = registry.next_sequence(file_id)
    prior = PendingQueueDispatch(0.0, target.name, operation_sequence=sequence)
    registry.admit(file_id, prior)
    controller._download_starts.arm(file_id)
    original_lifecycle = controller._download_starts.snapshot(file_id)
    entered, release = threading.Event(), threading.Event()

    def kill(*_args, **_kwargs):
        entered.set()
        assert release.wait(5)
        if outcome == 'error':
            raise RuntimeError('backend did not confirm the Stop')
        return False

    controller._Controller__lftp.kill.side_effect = kill
    command = Controller.Command(Controller.Command.Action.STOP, file_id)
    callback = MagicMock()
    command.add_callback(callback)
    try:
        controller.queue_command(command)
        controller._Controller__process_commands()
        assert entered.wait(1)
        operation, = owner.operations()
        assert persist.folder_resume_intents == {peer_id: newer}
        assert file_id in persist.stopped_file_names
        assert registry.get(file_id) is None
        callback.on_failure.assert_not_called()
        if newer_intent:
            persist.folder_resume_intents[file_id] = newer
        if predecessor_failed:
            registry.record_failure(file_id, sequence)
        release.set()
        if outcome == 'error':
            with pytest.raises(RuntimeError, match='backend did not confirm'):
                operation.future.result(timeout=1)
        else:
            assert operation.future.result(timeout=1) is False
        controller._Controller__drain_lftp_operations()
        controller._Controller__drain_lftp_operations()
        if outcome == 'error':
            callback.on_failure.assert_called_once_with('Transfer backend error', 500)
        else:
            callback.on_failure.assert_called_once_with('File could not be stopped', 409)
        callback.on_success.assert_not_called()
        assert (file_id in persist.stopped_file_names) is marked
        assert persist.folder_resume_intents[peer_id] == newer
        expected = newer if newer_intent else None
        if not newer_intent and outcome == 'rejected' and not predecessor_failed:
            expected = old
        assert persist.folder_resume_intents.get(file_id) == expected
        assert registry.get(file_id) is (None if predecessor_failed else prior)
        assert controller._download_starts.snapshot(file_id) == original_lifecycle
    finally:
        release.set()
        if owner._executor is not None:
            owner._executor.shutdown(wait=True)
        ct.doCleanups()


def test_shutdown_settles_pending_stop_as_unavailable_once():
    ct = controller_fixture.TestController()
    ct.setUp()
    controller = ct.controller
    controller._Controller__started = True
    ct._set_exit_worker_processes_not_alive()
    received = []
    callback = SimpleNamespace(on_success=lambda: received.append('success'),
                               on_failure=lambda _message, status: received.append(status))
    future = Future()
    operation = _LftpOperation('stop', future, 'target.bin', 1, stop=StopSettlement(callbacks=[callback]))
    controller._Controller__lftp_owner._operations = [operation]
    controller._Controller__lftp_owner._executor = None
    controller.exit()
    assert received == [503]
    assert operation.stop.callbacks is None


def test_shutdown_joins_queued_stop_restore_and_replies_once(tmp_path):
    ct = controller_fixture.TestController()
    ct.setUp()
    controller = ct.controller
    path = str(tmp_path / "controller.json")
    file = ModelFile("target", True)
    selected = file.file_id
    identity = ("a" * 64, "b" * 64)
    persist = controller._Controller__persist = ControllerPersist()
    persist.stopped_file_names.add(selected)
    persist.to_file(path)
    persist.stopped_file_names.discard(selected)
    controller._Controller__persist_controller_path = path
    writes = controller._Controller__folder_writes = FolderWrites(persist, controller.wake_process, controller.logger)
    callback = MagicMock()
    command = Controller.Command(Controller.Command.Action.STOP, selected)
    command.add_callback(callback)
    admission = StopAdmission(False, (selected, identity), durable_folder_stop=True)
    stop = StopSettlement([callback], admission)
    launch = StopLaunch(command, file, StopRoute.TRANSFER, admission)
    restore = StopRestore.prepare(selected, controller._Controller__pending_queues.next_sequence(selected),
                                  stop, admission, ("Transfer backend is shutting down", 503), launch)
    release, closing = threading.Event(), threading.Event()
    begin_shutdown = writes.begin_shutdown

    def observe_shutdown():
        begin_shutdown()
        closing.set()

    try:
        with ThreadPoolExecutor(max_workers=1) as writer, ThreadPoolExecutor(max_workers=1) as shutdown:
            writes._executor = writer
            writer.submit(release.wait, 5)
            assert controller._Controller__park_stop_restore(restore)
            with patch.object(writes, "begin_shutdown", observe_shutdown):
                result = shutdown.submit(controller._Controller__close_folder_queue_writes)
                try:
                    assert closing.wait(2)
                    callback.on_success.assert_not_called()
                    assert not result.done()
                finally:
                    release.set()
                result.result(timeout=3)
        stop.settle(controller.logger, True)
        callback.on_failure.assert_called_once_with("Stop outcome unavailable during shutdown", 503)
        callback.on_success.assert_not_called()
        saved = ControllerPersist.from_file(path)
        assert saved.folder_resume_intents == {selected: identity}
        assert selected not in saved.stopped_file_names
        assert selected not in controller._pair_work.dispatching
    finally:
        release.set()
        ct.doCleanups()


def test_stop_handler_receives_shutdown_failure_while_worker_is_blocked():
    ct = controller_fixture.TestController()
    ct.setUp()
    ht = handler_fixture.TestControllerHandler()
    ht.setUp()
    controller = ct.controller
    file = ModelFile('target.bin', False)
    file.state = ModelFile.State.DOWNLOADING
    file.is_stoppable = True
    controller._Controller__model.get_file.return_value = file
    controller._install_owner_model_file_command_identities_locked(((file.file_id, file.name, None),))
    controller._Controller__lftp.backend_name = 'lftp'
    entered, release = threading.Event(), threading.Event()
    def kill(*_args, **_kwargs):
        entered.set()
        assert release.wait(4)
        return False
    controller._Controller__lftp.kill.side_effect = kill
    app = WebAppBuilder(ht.context, controller, ht.auto_queue_persist, ht.auth_store).build()
    client = _WebTestApp(app, extra_environ={'HTTP_AUTHORIZATION': 'Bearer ' + ht.integration_admin_secret})
    replies = []
    thread = threading.Thread(target=lambda: replies.append(client.post('/server/command/stop/target.bin',
                                                                         expect_errors=True)))
    executor = None
    try:
        with patch.object(ControllerHandler, '_ACTION_TIMEOUT', 3):
            thread.start()
            for _ in range(100):
                if not controller._Controller__command_queue.empty():
                    break
                time.sleep(.005)
            controller._Controller__process_commands()
            assert entered.wait(1)
            executor = controller._Controller__lftp_owner._executor
            controller._Controller__started = True
            controller._shutdown.timeout = .01
            ct._set_exit_worker_processes_not_alive()
            controller.exit()
            thread.join(1)
            assert replies[0].status_code == 503
    finally:
        release.set()
        thread.join(4)
        if executor is not None:
            executor.shutdown(wait=True)
        ht.tearDown()
        ct.doCleanups()


def test_actual_queue_supersedes_inflight_stop_without_stale_rollback():
    ct = controller_fixture.TestController()
    ct.setUp()
    ht = handler_fixture.TestControllerHandler()
    ht.setUp()
    controller = ct.controller
    file = ModelFile('target.bin', False)
    file.state = ModelFile.State.DOWNLOADING
    file.is_stoppable = True
    file.remote_size = 100
    controller._Controller__model.get_file.return_value = file
    controller._install_owner_model_file_command_identities_locked(((file.file_id, file.name, None),))
    backend = controller._Controller__lftp
    backend.backend_name = 'lftp'
    entered, release = threading.Event(), threading.Event()
    def kill(*_args, **_kwargs):
        entered.set()
        assert release.wait(4)
        return False
    backend.kill.side_effect = kill
    app = WebAppBuilder(ht.context, controller, ht.auto_queue_persist, ht.auth_store).build()
    client = _WebTestApp(app, extra_environ={'HTTP_AUTHORIZATION': 'Bearer ' + ht.integration_admin_secret})
    replies = {}
    def post(key, path):
        replies[key] = client.post(path, expect_errors=True)
    stop_thread = threading.Thread(target=post, args=('stop', '/server/command/stop/target.bin'))
    queue_thread = threading.Thread(target=post, args=('queue', '/server/command/queue/target.bin'))
    try:
        stop_thread.start()
        for _ in range(100):
            if not controller._Controller__command_queue.empty(): break
            time.sleep(.005)
        controller._Controller__process_commands()
        assert entered.wait(1)
        stop_op = controller._Controller__lftp_owner._operations[0]
        queue_thread.start()
        for _ in range(100):
            if not controller._Controller__command_queue.empty(): break
            time.sleep(.005)
        controller._Controller__process_commands()
        queue_thread.join(1)
        assert replies['queue'].status_code == 200
        assert controller._Controller__pending_queues._revisions[file.file_id] > stop_op.operation_sequence
        assert file.file_id not in controller._Controller__persist.stopped_file_names
        release.set()
        stop_op.future.result(timeout=1)
        controller._Controller__drain_lftp_operations()
        stop_thread.join(1)
        assert replies['stop'].status_code == 409
        assert file.file_id not in controller._Controller__persist.stopped_file_names
    finally:
        release.set()
        stop_thread.join(4)
        queue_thread.join(4)
        executor = controller._Controller__lftp_owner._executor
        if executor is not None: executor.shutdown(wait=True)
        ht.tearDown()
        ct.doCleanups()


def test_bulk_duplicate_stop_settles_once_after_status():
    ct = controller_fixture.TestController()
    ct.setUp()
    ht = handler_fixture.TestControllerHandler()
    ht.setUp()
    controller = ct.controller
    file = ModelFile('target.bin', False)
    file.state = ModelFile.State.DOWNLOADING
    file.is_stoppable = True
    controller._Controller__model.get_file.return_value = file
    controller._install_owner_model_file_command_identities_locked(((file.file_id, file.name, None),))
    backend = Lftp.__new__(Lftp)
    backend.kill = MagicMock(return_value=True)
    backend._status_with_private_census = MagicMock(return_value=([], True, True))
    controller._Controller__lftp = backend
    app = WebAppBuilder(ht.context, controller, ht.auto_queue_persist, ht.auth_store).build()
    client = _WebTestApp(app, extra_environ={'HTTP_AUTHORIZATION': 'Bearer ' + ht.integration_admin_secret})
    replies = []
    thread = threading.Thread(target=lambda: replies.append(client.post_json(
        '/server/command/bulk/stop', {'filenames': ['target.bin', 'target.bin']}, expect_errors=True)))
    try:
        thread.start()
        for _ in range(100):
            if not controller._Controller__command_queue.empty(): break
            time.sleep(.005)
        controller._Controller__process_commands()
        operation = controller._Controller__lftp_owner._operations[0]
        operation.future.result(timeout=1)
        controller._Controller__drain_lftp_operations()
        assert thread.is_alive()
        assert controller._get_lftp_status_snapshot() is None
        controller._Controller__lftp_owner.status_future.result(timeout=1)
        assert controller._get_lftp_status_snapshot()[1] is True
        thread.join(1)
        assert replies[0].status_code == 200 and '1 succeeded, 0 failed' in replies[0].text
        assert backend.kill.call_count == 1
    finally:
        thread.join(4)
        executor = controller._Controller__lftp_owner._executor
        if executor is not None: executor.shutdown(wait=True)
        ht.tearDown()
        ct.doCleanups()


@pytest.mark.parametrize('dispatch_before_timeout', [False, True])
def test_stop_handler_timeout_remains_unknown_and_late_failure_rolls_back(dispatch_before_timeout):
    ct = controller_fixture.TestController()
    ct.setUp()
    ht = handler_fixture.TestControllerHandler()
    ht.setUp()
    controller = ct.controller
    file = ModelFile('target.bin', False)
    file.state = ModelFile.State.DOWNLOADING
    file.is_stoppable = True
    controller._Controller__model.get_file.return_value = file
    controller._install_owner_model_file_command_identities_locked(((file.file_id, file.name, None),))
    backend = controller._Controller__lftp
    backend.backend_name = 'lftp'
    entered, release = threading.Event(), threading.Event()
    def kill(*_args, **_kwargs):
        entered.set()
        assert release.wait(3)
        return False
    backend.kill.side_effect = kill
    app = WebAppBuilder(ht.context, controller, ht.auto_queue_persist, ht.auth_store).build()
    client = _WebTestApp(app, extra_environ={'HTTP_AUTHORIZATION': 'Bearer ' + ht.integration_admin_secret})
    replies = []
    thread = threading.Thread(target=lambda: replies.append(client.post('/server/command/stop/target.bin',
                                                                         expect_errors=True)))
    try:
        with patch.object(ControllerHandler, '_ACTION_TIMEOUT', .2):
            thread.start()
            for _ in range(100):
                if not controller._Controller__command_queue.empty():
                    break
                time.sleep(.005)
            if dispatch_before_timeout:
                controller._Controller__process_commands()
                assert entered.wait(1)
            thread.join(1)
            assert replies[0].status_code == 504
            if not dispatch_before_timeout:
                controller._Controller__process_commands()
                assert entered.wait(1)
            assert file.file_id in controller._Controller__persist.stopped_file_names
            release.set()
            controller._Controller__lftp_owner._operations[0].future.result(timeout=1)
            controller._Controller__drain_lftp_operations()
            assert file.file_id not in controller._Controller__persist.stopped_file_names
            assert len(replies) == 1
    finally:
        release.set()
        thread.join(3)
        executor = controller._Controller__lftp_owner._executor
        if executor is not None:
            executor.shutdown(wait=True)
        ht.tearDown()
        ct.doCleanups()


@pytest.mark.parametrize('proof,expected', [(True, 200), (False, 409)])
def test_actual_stop_pending_completion_requires_current_idle_census(proof, expected):
    ct = controller_fixture.TestController()
    ct.setUp()
    ht = handler_fixture.TestControllerHandler()
    ht.setUp()
    controller = ct.controller
    file = ModelFile('terminal.bin', False)
    file.state = ModelFile.State.DEFAULT
    controller._Controller__model.get_file.return_value = file
    controller._install_owner_model_file_command_identities_locked(((file.file_id, file.name, None),))
    controller._Controller__has_pending_completion_transaction = MagicMock(return_value=True)
    controller._Controller__persist.stopped_file_names = set()
    controller._Controller__lftp.backend_name = 'lftp'
    controller._Controller__lftp.kill.return_value = False
    controller._Controller__progress_publication_epoch = 4
    controller._lftp_status.idle_authoritative = proof
    controller._lftp_status.latest = StatusReceipt([], 4, None, ((), True, True, 4 if proof else 3, None))
    app = WebAppBuilder(ht.context, controller, ht.auto_queue_persist, ht.auth_store).build()
    client = _WebTestApp(app, extra_environ={'HTTP_AUTHORIZATION': 'Bearer ' + ht.integration_admin_secret})
    replies = []
    thread = threading.Thread(target=lambda: replies.append(client.post(
        '/server/command/stop/terminal.bin', expect_errors=True)))
    try:
        thread.start()
        for _ in range(100):
            if not controller._Controller__command_queue.empty():
                break
            time.sleep(.005)
        controller._Controller__process_commands()
        if not proof:
            controller._Controller__lftp_owner._operations[0].future.result(timeout=2)
            controller._Controller__drain_lftp_operations()
        thread.join(2)
        assert replies[0].status_code == expected
        if proof:
            controller._Controller__lftp.kill.assert_not_called()
        else:
            controller._Controller__lftp.kill.assert_called_once()
    finally:
        thread.join(3)
        executor = controller._Controller__lftp_owner._executor
        if executor is not None:
            executor.shutdown(wait=True)
        ht.tearDown()
        ct.doCleanups()


def test_handler_timeout_after_kill_keeps_target_owner_until_later_census():
    ct = controller_fixture.TestController()
    ct.setUp()
    ht = handler_fixture.TestControllerHandler()
    ht.setUp()
    controller = ct.controller
    file = ModelFile('target.bin', False)
    file.state = ModelFile.State.DOWNLOADING
    file.is_stoppable = True
    controller._Controller__model.get_file.return_value = file
    controller._install_owner_model_file_command_identities_locked(((file.file_id, file.name, None),))
    backend = Lftp.__new__(Lftp)
    backend.kill = MagicMock(return_value=True)
    backend._status_with_private_census = MagicMock(return_value=([], True, False))
    controller._Controller__lftp = backend
    app = WebAppBuilder(ht.context, controller, ht.auto_queue_persist, ht.auth_store).build()
    client = _WebTestApp(app, extra_environ={'HTTP_AUTHORIZATION': 'Bearer ' + ht.integration_admin_secret})
    replies = []
    thread = threading.Thread(target=lambda: replies.append(client.post('/server/command/stop/target.bin', expect_errors=True)))
    try:
        with patch.object(ControllerHandler, '_ACTION_TIMEOUT', .25):
            thread.start()
            for _ in range(100):
                if not controller._Controller__command_queue.empty():
                    break
                time.sleep(.005)
            controller._Controller__process_commands()
            controller._Controller__lftp_owner._operations[0].future.result(timeout=1)
            controller._Controller__drain_lftp_operations()
            assert controller._get_lftp_status_snapshot() is None
            controller._Controller__lftp_owner.status_future.result(timeout=1)
            controller._get_lftp_status_snapshot()
            thread.join(1)
            assert replies[0].status_code == 504
            controller._Controller__drain_lftp_operations()
            assert len(controller._Controller__lftp_owner._operations) == 1
            backend._status_with_private_census.return_value = ([], True, True)
            assert controller._get_lftp_status_snapshot() is None
            controller._Controller__lftp_owner.status_future.result(timeout=1)
            controller._get_lftp_status_snapshot()
            controller._Controller__drain_lftp_operations()
            assert controller._Controller__lftp_owner._operations == []
            assert len(replies) == 1 and replies[0].status_code == 504
    finally:
        thread.join(3)
        executor = controller._Controller__lftp_owner._executor
        if executor is not None:
            executor.shutdown(wait=True)
        ht.tearDown()
        ct.doCleanups()

@pytest.mark.parametrize('wrong_local', [False, True])
def test_attributable_other_pair_peer_does_not_hide_target_absence(wrong_local):
    ct = controller_fixture.TestController()
    ct.setUp()
    controller = ct.controller
    file_id = ModelFile.build_file_id('target.bin', 'pair-a')
    received = []
    callback = SimpleNamespace(on_success=lambda: received.append('success'),
                               on_failure=lambda *_args: pytest.fail('unexpected failure'))
    future = Future()
    future.set_result(True)
    operation = _LftpOperation('stop', future, file_id, 1, stop=StopSettlement(
                                                               callbacks=[callback],
                                                               remote_path='/remote/a/target.bin',
                                                               pair_id='pair-a',
                                                               epoch=3,
                                                               waiting=True,
                                                           ))
    controller._Controller__pending_queues._revisions = {file_id: 1}
    controller._Controller__lftp_owner._operations = [operation]
    controller._Controller__path_pairs_by_id = {
        'pair-a': SimpleNamespace(remote_path='/remote/a', local_path='/local/a'),
        'pair-b': SimpleNamespace(remote_path='/remote/b', local_path='/local/b'),
    }
    controller._Controller__path_pair_staging_paths = {'pair-a': '/stage/a', 'pair-b': '/stage/b'}
    peer = LftpJobStatus(1, LftpJobStatus.Type.GET, LftpJobStatus.State.RUNNING, 'peer.bin', '',
                         remote_path='/remote/b/peer.bin',
                         local_path='/stage/a/peer.bin' if wrong_local else '/stage/b/peer.bin')
    peer.path_pair_id = 'pair-b'
    rows = ((peer.file_id, peer.path_pair_id, peer.remote_path, peer.local_path,
             peer.type, peer.state, peer.job_correlation),)
    controller._Controller__settle_stops_from_snapshot(rows, True, 3, True)
    assert received == ([] if wrong_local else ['success'])
    ct.doCleanups()


@pytest.mark.parametrize(("callbackless", "user_waiter", "accepted"), [
    (False, True, True),
    (True, True, True),
    (True, False, True),
    (True, True, False),
    (True, False, False),
])
def test_actual_stop_pending_completion_consumed_only_after_confirmed_census(callbackless, user_waiter, accepted):
    from controller.controller import PendingQueueDispatch
    ct = controller_fixture.TestController()
    ct.setUp()
    ht = handler_fixture.TestControllerHandler()
    ht.setUp()
    controller = ct.controller
    file = ModelFile('target', True)
    file.state = ModelFile.State.DOWNLOADING
    file.is_stoppable = True
    controller._Controller__model.get_file.return_value = file
    controller._install_owner_model_file_command_identities_locked(((file.file_id, file.name, None),))
    controller._Controller__has_pending_completion_transaction = MagicMock(return_value=True)
    controller._Controller__consume_pending_completion_transaction = MagicMock()
    registry = controller._Controller__pending_queues
    prior = PendingQueueDispatch(time.monotonic(), file.full_path, operation_sequence=registry.next_sequence(file.file_id))
    registry.admit(file.file_id, prior)
    saved = ('a' * 64, 'b' * 64)
    persist = controller._Controller__persist = ControllerPersist()
    persist.folder_resume_intents[file.file_id] = saved
    controller._Controller__persist_controller_state = MagicMock()
    backend = Lftp.__new__(Lftp)
    entered, release = threading.Event(), threading.Event()

    def kill(*_args, **_kwargs):
        entered.set()
        assert release.wait(5)
        return accepted

    backend.kill = MagicMock(side_effect=kill)
    backend._status_with_private_census = MagicMock(return_value=([], True, False))
    controller._Controller__lftp = backend
    app = WebAppBuilder(ht.context, controller, ht.auto_queue_persist, ht.auth_store).build()
    client = _WebTestApp(app, extra_environ={'HTTP_AUTHORIZATION': 'Bearer ' + ht.integration_admin_secret})
    replies = []
    thread = threading.Thread(target=lambda: replies.append(client.post('/server/command/stop/target', expect_errors=True)))
    try:
        with patch.object(ControllerHandler, '_ACTION_TIMEOUT', 2):
            owner = controller._Controller__lftp_owner
            if callbackless:
                controller.queue_command(Controller.Command(Controller.Command.Action.STOP, file.file_id))
                controller._Controller__process_commands()
                assert entered.wait(1)
                initial, = owner.operations()
            if user_waiter:
                thread.start()
                for _ in range(100):
                    if not controller._Controller__command_queue.empty():
                        break
                    time.sleep(.005)
                assert not controller._Controller__command_queue.empty()
                controller._Controller__process_commands()
            assert entered.wait(1)
            operation, = owner.operations()
            if callbackless:
                assert operation is initial
            backend.kill.assert_called_once()
            assert file.file_id not in persist.folder_resume_intents
            assert file.file_id in persist.stopped_file_names
            assert file.file_id not in registry
            release.set()
            assert operation.future.result(timeout=1) is accepted
            controller._Controller__drain_lftp_operations()
            if accepted:
                assert controller._get_lftp_status_snapshot() is None
                owner.status_future.result(timeout=1)
                controller._get_lftp_status_snapshot()
                controller._Controller__consume_pending_completion_transaction.assert_not_called()
                if user_waiter:
                    assert thread.is_alive()
                backend._status_with_private_census.return_value = ([], True, True)
                assert controller._get_lftp_status_snapshot() is None
                owner.status_future.result(timeout=1)
                controller._get_lftp_status_snapshot()
                controller._Controller__consume_pending_completion_transaction.assert_called_once_with(file.file_id)
                assert file.file_id not in persist.folder_resume_intents
            else:
                controller._Controller__consume_pending_completion_transaction.assert_not_called()
                assert persist.folder_resume_intents[file.file_id] == saved
                assert file.file_id not in persist.stopped_file_names
                assert registry[file.file_id] is prior
            if user_waiter:
                thread.join(1)
                assert [reply.status_code for reply in replies] == [200 if accepted else 409]
        controller._Controller__drain_lftp_operations()
        backend.kill.assert_called_once()
        assert not tuple(controller._Controller__lftp_owner.operations())
        assert controller._Controller__consume_pending_completion_transaction.call_count == int(accepted)
    finally:
        release.set()
        if thread.ident is not None:
            thread.join(3)
        executor = controller._Controller__lftp_owner._executor
        if executor is not None: executor.shutdown(wait=True)
        ht.tearDown()
        ct.doCleanups()


def test_pending_stop_waiter_cap_does_not_block_unrelated_requests():
    ct = controller_fixture.TestController()
    ct.setUp()
    ht = handler_fixture.TestControllerHandler()
    ht.setUp()
    controller = ct.controller
    target = ModelFile('target.bin', False)
    target.state = ModelFile.State.DOWNLOADING
    target.is_stoppable = True
    other = ModelFile('other.bin', False)
    other.remote_size = 100
    controller._Controller__model.get_file.side_effect = lambda file_id: {'target.bin': target, 'other.bin': other}[file_id]
    controller._install_owner_model_file_command_identities_locked(((target.file_id, target.name, None), (other.file_id, other.name, None)))
    backend = Lftp.__new__(Lftp)
    backend.kill = MagicMock(return_value=True)
    backend.queue = MagicMock(return_value=True)
    backend._Lftp__last_command_timed_out = False
    controller._Controller__lftp = backend
    controller.get_model_summary = lambda *, lock_timeout=None: {'model_version': 1}
    app = WebAppBuilder(ht.context, controller, ht.auto_queue_persist, ht.auth_store).build()
    client = _WebTestApp(app, extra_environ={'HTTP_AUTHORIZATION': 'Bearer ' + ht.integration_admin_secret})
    replies = {}
    threads = []
    def stop(index):
        replies[index] = client.post('/server/command/stop/target.bin', expect_errors=True)
    try:
        with patch.object(ControllerHandler, '_ACTION_TIMEOUT', 1.0):
            for index in range(9):
                thread = threading.Thread(target=stop, args=(index,))
                threads.append(thread)
                thread.start()
                for _ in range(100):
                    if not controller._Controller__command_queue.empty(): break
                    time.sleep(.005)
                controller._Controller__process_commands()
                if index == 0:
                    controller._Controller__lftp_owner._operations[0].future.result(timeout=1)
                    controller._Controller__drain_lftp_operations()
            threads[8].join(1)
            assert replies[8].status_code == 503
            assert len(controller._Controller__lftp_owner._operations[0].stop.callbacks) == 8
            assert client.get('/server/model/v1/summary').json['model_version'] == 1
            queue_replies = []
            queue_thread = threading.Thread(target=lambda: queue_replies.append(
                client.post('/server/command/queue/other.bin', expect_errors=True)))
            queue_thread.start()
            for _ in range(100):
                if not controller._Controller__command_queue.empty(): break
                time.sleep(.005)
            controller._Controller__process_commands()
            queue_thread.join(1)
            assert queue_replies[0].status_code == 200
            for thread in threads[:8]: thread.join(2)
            assert all(replies[index].status_code == 504 for index in range(8))
            operation = controller._Controller__lftp_owner._operations[0]
            controller._Controller__settle_stop_callbacks(operation, False, "Stop unavailable", 503)
            assert operation.stop.callbacks is None
            assert all(replies[index].status_code == 504 for index in range(8))
    finally:
        for thread in threads: thread.join(3)
        executor = controller._Controller__lftp_owner._executor
        if executor is not None: executor.shutdown(wait=True)
        ht.tearDown()
        ct.doCleanups()


def test_expired_unknown_stop_allows_exact_retry_without_stale_rollback():
    ct = controller_fixture.TestController()
    ct.setUp()
    ht = handler_fixture.TestControllerHandler()
    ht.setUp()
    controller = ct.controller
    target = ModelFile('target.bin', False)
    target.state = ModelFile.State.DOWNLOADING
    target.is_stoppable = True
    other = ModelFile('other.bin', False)
    other.remote_size = 100
    controller._Controller__model.get_file.side_effect = lambda key: {'target.bin': target, 'other.bin': other}[key]
    controller._install_owner_model_file_command_identities_locked(((target.file_id, target.name, None), (other.file_id, other.name, None)))
    controller.get_model_summary = lambda *, lock_timeout=None: {'model_version': 1}
    backend = Lftp.__new__(Lftp)
    backend.kill = MagicMock(side_effect=[True, False])
    backend.queue = MagicMock(return_value=True)
    backend._Lftp__last_command_timed_out = False
    controller._Controller__lftp = backend
    app = WebAppBuilder(ht.context, controller, ht.auto_queue_persist, ht.auth_store).build()
    client = _WebTestApp(app, extra_environ={'HTTP_AUTHORIZATION': 'Bearer ' + ht.integration_admin_secret})
    replies = {}
    def post(key, path):
        replies[key] = client.post(path, expect_errors=True)
    def submit(key, path):
        thread = threading.Thread(target=post, args=(key, path))
        thread.start()
        for _ in range(100):
            if not controller._Controller__command_queue.empty(): break
            time.sleep(.005)
        controller._Controller__process_commands()
        return thread
    threads = []
    try:
        with patch.object(ControllerHandler, '_ACTION_TIMEOUT', .2):
            first = submit('first', '/server/command/stop/target.bin')
            threads.append(first)
            controller._Controller__lftp_owner._operations[0].future.result(timeout=1)
            controller._Controller__drain_lftp_operations()
            operation = controller._Controller__lftp_owner._operations[0]
            assert operation.stop.waiting and operation.stop.deadline > time.monotonic()
            first.join(1)
            assert replies['first'].status_code == 504
        controller._Controller__drain_lftp_operations()
        assert operation in controller._Controller__lftp_owner._operations
        assert client.get('/server/model/v1/summary').json['model_version'] == 1
        queue = submit('queue', '/server/command/queue/other.bin')
        threads.append(queue)
        queue.join(1)
        assert replies['queue'].status_code == 200
        operation.stop.deadline = time.monotonic() - 1
        controller._Controller__drain_lftp_operations()
        assert operation not in controller._Controller__lftp_owner._operations
        assert operation.stop.callbacks is None
        assert replies['first'].status_code == 504
        target.state = ModelFile.State.DEFAULT
        target.is_stoppable = False
        retry = submit('retry', '/server/command/stop/target.bin')
        threads.append(retry)
        retry_op = next(op for op in controller._Controller__lftp_owner._operations if op.action == 'stop')
        retry_op.future.result(timeout=1)
        controller._Controller__drain_lftp_operations()
        retry.join(1)
        assert replies['retry'].status_code == 409
        assert target.file_id in controller._Controller__persist.stopped_file_names
        assert backend.kill.call_count == 2
    finally:
        for thread in threads: thread.join(3)
        executor = controller._Controller__lftp_owner._executor
        if executor is not None: executor.shutdown(wait=True)
        ht.tearDown()
        ct.doCleanups()


def test_expired_stop_retry_orders_behind_inflight_old_poll():
    ct = controller_fixture.TestController()
    ct.setUp()
    controller = ct.controller
    file = ModelFile('target.bin', False)
    file.state = ModelFile.State.DOWNLOADING
    file.is_stoppable = True
    controller._Controller__model.get_file.return_value = file
    backend = Lftp.__new__(Lftp)
    backend.kill = MagicMock(side_effect=[True, False])
    entered, release = threading.Event(), threading.Event()
    def poll(**_kwargs):
        entered.set()
        assert release.wait(3)
        return [], True, True
    backend._status_with_private_census = MagicMock(side_effect=poll)
    controller._Controller__lftp = backend
    first_callback, retry_callback = MagicMock(), MagicMock()
    first = Controller.Command(Controller.Command.Action.STOP, file.file_id)
    first.add_callback(first_callback)
    retry = Controller.Command(Controller.Command.Action.STOP, file.file_id)
    retry.add_callback(retry_callback)
    try:
        controller.queue_command(first)
        controller._Controller__process_commands()
        controller._Controller__lftp_owner._operations[0].future.result(timeout=1)
        controller._Controller__drain_lftp_operations()
        first_op = controller._Controller__lftp_owner._operations[0]
        assert controller._get_lftp_status_snapshot() is None and entered.wait(1)
        first_op.stop.deadline = time.monotonic() - 1
        controller._Controller__drain_lftp_operations()
        first_callback.on_failure.assert_called_once_with('Stop outcome remains unknown; retry Stop', 504)
        controller.queue_command(retry)
        controller._Controller__process_commands()
        retry_op = controller._Controller__lftp_owner._operations[0]
        assert backend.kill.call_count == 1 and not retry_op.future.done()
        release.set()
        retry_op.future.result(timeout=1)
        controller._Controller__drain_lftp_operations()
        retry_callback.on_failure.assert_called_once()
        first_callback.on_success.assert_not_called()
        assert file.file_id in controller._Controller__persist.stopped_file_names
        assert backend.kill.call_count == 2
    finally:
        release.set()
        executor = controller._Controller__lftp_owner._executor
        if executor is not None: executor.shutdown(wait=True)
        ct.doCleanups()


def test_expired_unknown_stop_restores_prior_pending_intent_once():
    from controller.controller import PendingQueueDispatch
    ct = controller_fixture.TestController()
    ct.setUp()
    controller = ct.controller
    future = Future()
    future.set_result(True)
    callback = MagicMock()
    pending = PendingQueueDispatch(time.monotonic(), 'target.bin', None, False, 1)
    operation = _LftpOperation('stop', future, 'target.bin', 2, stop=StopSettlement(
        [callback], StopAdmission(False, dispatch=pending), waiting=True, deadline=time.monotonic() - 1,
    ))
    controller._Controller__lftp_owner._operations = [operation]
    controller._Controller__pending_queues._revisions = {'target.bin': 2}
    controller._Controller__pending_queues._pending = {}
    controller._Controller__consume_pending_completion_transaction = MagicMock()
    controller._Controller__drain_lftp_operations()
    assert controller._Controller__pending_queues._pending['target.bin'] is pending
    controller._Controller__consume_pending_completion_transaction.assert_not_called()
    callback.on_failure.assert_called_once_with('Stop outcome remains unknown; retry Stop', 504)
    controller._Controller__drain_lftp_operations()
    callback.on_failure.assert_called_once()
    ct.doCleanups()


def test_census_after_deadline_cannot_turn_unknown_into_success():
    ct = controller_fixture.TestController()
    ct.setUp()
    controller = ct.controller
    callback = MagicMock()
    future = Future()
    future.set_result(True)
    operation = _LftpOperation('stop', future, 'target.bin', 1, stop=StopSettlement(
                                                                    callbacks=[callback],
                                                                    pending_completion=True,
                                                                    waiting=True,
                                                                    epoch=2,
                                                                    deadline=time.monotonic() - 1,
                                                                ))
    controller._Controller__lftp_owner._operations = [operation]
    controller._Controller__pending_queues._revisions = {'target.bin': 1}
    controller._Controller__consume_pending_completion_transaction = MagicMock()
    controller._Controller__settle_stops_from_snapshot((), True, 2, True)
    controller._Controller__settle_stops_from_snapshot((), True, 2, True)
    callback.on_failure.assert_called_once_with('Stop outcome remains unknown; retry Stop', 504)
    callback.on_success.assert_not_called()
    controller._Controller__consume_pending_completion_transaction.assert_not_called()
    ct.doCleanups()
