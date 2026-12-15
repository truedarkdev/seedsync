import logging
import multiprocessing
import os
import struct
import time
from concurrent.futures import Future, ThreadPoolExecutor
from multiprocessing.process import BaseProcess
from threading import Event, RLock
from unittest.mock import Mock, patch

import pytest

from controller import Controller
from controller.command_cleanup import CommandProcess, CommandProcessCleanup, CommandProcesses
from controller.delete_ingress import AutoPurgeRequest, DeleteAdmissionKind
from controller.delete.delete_plan import LocalDeleteProof, LocalDeleteScope
from controller.delete.delete_process import DeleteLocalProcess
from lftp import LftpError
from model import ModelFile
from ssh import RemoteRemovePermissionError


class ReportWriter(DeleteLocalProcess):
    def __init__(self, path, mode, ready, release, result_writer=None):
        super().__init__(path, "selected", result_writer=result_writer)
        self.mode = mode
        self.ready = ready
        self.release = release

    def run_init(self):
        if self.mode == "startup":
            raise FileNotFoundError("startup path")

    def run_once(self):
        if self.mode == "partial":
            self._report_writer.sendall(b"\x80\x04\x95")
            os.write(self._result_writer.fileno(), struct.pack("!i", 32) + b"x")
        self.ready.set()
        if not self.release.wait(25):
            raise RuntimeError("Test did not release the report writer")
        if self.mode == "large":
            raise RemoteRemovePermissionError("permission detail " * 65536)


def _register(processes, process, file_id, result=None):
    command = Controller.Command(Controller.Command.Action.DELETE_LOCAL, file_id)
    callback = Mock()
    command.add_callback(callback)
    owner = CommandProcess(command, file_id, file_id, process, Mock(), True)
    if result is not None:
        owner.delete_local_result = result
        owner.delete_local_planned_location_count = 2
    assert processes.admissions.admit(command, file_id, waiter_limit=2, backlog_limit=32).kind is DeleteAdmissionKind.ENQUEUE
    assert processes.admissions.claim(command)
    assert processes.start(owner)
    return owner, callback


def _teardown(label, process, *, terminate=True):
    if terminate and process.is_alive():
        process.kill()
    if process.pid is not None:
        process.join(3)
        assert not process.is_alive(), label
    process.close_queues()
    return True


def _cleanup(lock, record):
    return CommandProcessCleanup(
        logger=logging.getLogger(__name__), diagnostics=None, command_lock=lock,
        stale_timeout=30, record_command=record, record_timing=Mock(),
        complete_local=Mock(return_value=0), complete_remote=Mock(), rollback_stop=Mock(),
        teardown=_teardown,
    )


def _run_cleanup(cleanup, processes):
    deliveries = []
    cleanup.run(processes, deliveries)
    for deliver in deliveries:
        deliver()


def _until(cleanup, processes, done):
    deadline = time.monotonic() + 6
    while not done() and time.monotonic() < deadline:
        _run_cleanup(cleanup, processes)
        time.sleep(0.01)
    assert done()


def test_thread_refusal_after_inline_start_preserves_the_native_report(tmp_path):
    file = ModelFile("selected", False)
    command = Controller.Command(Controller.Command.Action.DELETE_LOCAL, file.file_id)
    processes = CommandProcesses(lambda: None, 2)
    lock = RLock()
    admission = processes.admissions.admit(command, file.file_id, waiter_limit=2, backlog_limit=4)
    assert admission.kind is DeleteAdmissionKind.ENQUEUE
    assert processes.admissions.claim(command)
    process = DeleteLocalProcess(str(tmp_path), file.name)

    def accepted_then_refused(work):
        work()
        raise RuntimeError("thread unavailable after dispatch")

    try:
        with (patch.object(processes, "submit", side_effect=accepted_then_refused),
              patch.object(process, "start", side_effect=OSError("native startup unavailable")) as start):
            owner = processes.launch(command, file, lambda: process, Mock(), Mock(), lock)
        assert owner is not None and list(processes) == [owner]
        start.assert_called_once_with()
        assert isinstance(owner.startup.result(timeout=1).error, OSError)
        assert owner.worker_receipt.result(timeout=1) is None
    finally:
        processes.close(_teardown, lock)
        process.close_queues()


@pytest.mark.parametrize("queued", [False, True])
def test_refused_native_submission_releases_delete_lease_and_both_result_ends(tmp_path, queued):
    final, stage = tmp_path / "final", tmp_path / "stage"
    final.mkdir()
    stage.mkdir()
    for root in (final, stage):
        (root / "selected").write_bytes(b"selected")
    file = ModelFile("selected", False)
    command = Controller.Command(Controller.Command.Action.DELETE_LOCAL, file.file_id)
    callback = Mock()
    command.add_callback(callback)
    processes = CommandProcesses(lambda: None, 2)
    lock = RLock()
    admission = processes.admissions.admit(command, file.file_id, waiter_limit=2, backlog_limit=4)
    assert admission.kind is DeleteAdmissionKind.ENQUEUE
    assert processes.admissions.claim(command)
    scope = LocalDeleteScope(str(final), str(stage), str(stage), "selected", False, True, False)
    receipt = LocalDeleteProof(scope, scope.prepare())
    reader, writer = multiprocessing.Pipe(duplex=False)
    process = DeleteLocalProcess(proof=receipt, result_writer=writer)
    submitted = []

    def refuse(work):
        if queued:
            submitted.append(work)
        raise RuntimeError("executor refused")

    try:
        with (patch("controller.command_cleanup.Pipe", return_value=(reader, writer)),
              patch("controller.command_cleanup.DeleteLocalProcess", return_value=process),
              patch.object(processes, "submit", side_effect=refuse)):
            assert processes.launch(command, file, receipt, Mock(), Mock(), lock) is None
            if queued:
                assert submitted[0]() is None
            assert process.pid is None
        assert not processes.admissions.pending(file.file_id, command.action)
        assert not processes
        assert reader.closed and writer.closed
        callback.on_failure.assert_called_once_with("Controller is busy", 503)
        callback.on_success.assert_not_called()
        assert (final / "selected").is_file() and (stage / "selected").is_file()
    finally:
        processes.close(_teardown, lock)
        process.close_queues()
        reader.close()
        writer.close()


@pytest.mark.parametrize("refresh", [False, True])
def test_superseded_delete_proof_still_preserves_one_native_worker_slot(refresh):
    lock = RLock()
    owner = CommandProcesses(lambda: None, 2)
    action = Controller.Command.Action.DELETE_LOCAL
    stale = Controller.Command(action, "target", origin="auto_purge")
    stale.auto_purge = AutoPurgeRequest(None, Mock())
    selected = Controller.Command(action, "target")
    peer = Controller.Command(action, "peer")
    receipt = Future()
    assert receipt.set_running_or_notify_cancel()

    def admit(command):
        result = owner.admissions.admit(command, command.filename, waiter_limit=2, backlog_limit=4)
        assert result.kind is DeleteAdmissionKind.ENQUEUE

    try:
        with lock:
            admit(stale)
            assert owner.admissions.claim(stale)
        with patch.object(owner, "submit", return_value=receipt):
            assert owner.prepare_local_delete(stale, "target", lock, [], Mock(), 4) is None
        deferred = []
        with lock:
            if refresh:
                assert owner.admissions.take_proofs(resume=False) == ((stale, stale.local_delete_preparation),)
            admit(selected)
            admit(peer)
            assert not owner.admissions.owns(stale)
            assert owner.admissions.owns(selected)
            assert owner.admissions.parked_commands() == ()
            assert not owner.defer_delete_worker(selected, deferred, lock, physical_file_id="target")
            assert owner.defer_delete_worker(peer, deferred, lock)
            assert deferred == [peer]
            owner.admissions.release(peer)
            receipt.set_result(None)
            assert not owner.defer_delete_worker(selected, deferred, lock)
    finally:
        owner.close(_teardown, lock)


def test_unfinished_local_proof_keeps_the_same_parked_lease_and_reader():
    lock = RLock()
    owner = CommandProcesses(lambda: None, 2)
    command = Controller.Command(Controller.Command.Action.DELETE_LOCAL, "target")
    receipt = Future()
    scope, plan = Mock(), Mock()
    try:
        with lock:
            assert owner.admissions.admit(
                command, "target", waiter_limit=2, backlog_limit=4,
            ).kind is DeleteAdmissionKind.ENQUEUE
            assert owner.admissions.claim(command)
        with patch.object(owner, "submit", return_value=receipt) as submit, \
                patch.object(receipt, "result", side_effect=AssertionError("unfinished proof was read")):
            assert owner.prepare_local_delete(command, "target", lock, [], scope, 4) is None
            assert owner.prepare_local_delete(command, "target", lock, [], scope, 4) is None
            submit.assert_called_once_with(scope.prepare)
        assert owner.admissions.parked_commands() == (command,)
        receipt.set_result(plan)
        with lock:
            assert owner.admissions.take_proofs(resume=True) == ((command, command.local_delete_preparation),)
            assert owner.admissions.claim(command)
        with patch.object(receipt, "result", side_effect=AssertionError("stale proof was read")):
            for binding in (("other", scope, 4), ("target", Mock(), 4), ("target", scope, 5)):
                file_id, selected_scope, lifecycle = binding
                with pytest.raises(LftpError, match="Delete Local target could not be verified"):
                    owner.prepare_local_delete(command, file_id, lock, [], selected_scope, lifecycle)
        proof = owner.prepare_local_delete(command, "target", lock, [], scope, 4)
        assert proof.scope is scope and proof.plan is plan
    finally:
        owner.close(_teardown, lock)


@pytest.fixture(params=("forkserver", "spawn"))
def native_context(request):
    if os.name != "posix" or request.param not in multiprocessing.get_all_start_methods():
        pytest.skip("Requires native POSIX process and pipe ownership")
    previous = multiprocessing.get_start_method()
    multiprocessing.set_start_method(request.param, force=True)
    try:
        yield multiprocessing.get_context()
    finally:
        multiprocessing.set_start_method(previous, force=True)


@pytest.mark.timeout(30)
def test_killed_writer_leaves_only_incomplete_reports_and_one_failure(native_context, tmp_path):
    lock, record = RLock(), Mock()
    processes = CommandProcesses(lambda: None, Controller._MAX_CONCURRENT_COMMAND_PROCESSES)
    cleanup = _cleanup(lock, record)
    ready, release = native_context.Event(), native_context.Event()
    result, result_writer = native_context.Pipe(duplex=False)
    process = ReportWriter(tmp_path, "partial", ready, release, result_writer)
    try:
        owner, callback = _register(processes, process, "selected", result)
        assert owner.startup.result(5).error is None
        assert process._report_writer.fileno() == -1
        assert result_writer.closed
        assert ready.wait(5)
        assert process.is_alive() and not owner.worker_receipt.done()
        process.kill()
        process.join(3)
        assert process.exitcode < 0
        assert "incomplete terminal report" in str(owner.worker_receipt.result(3))
        _until(cleanup, processes, lambda: not len(processes))
        callback.on_failure.assert_called_once_with("Failed to delete local file 'selected'", 500)
        callback.on_success.assert_not_called()
        failure, = (call.kwargs["details"] for call in record.call_args_list
                    if call.kwargs["message"] == "command_failed")
        assert failure["delete_local_result_known"] is False
        assert failure["delete_local_removed_location_count"] is None
        assert failure["delete_local_partial_failure"] is None
        assert result.closed
    finally:
        processes.close(_teardown, lock)


@pytest.mark.timeout(45)
def test_large_report_disposes_while_all_other_reader_slots_are_reserved(native_context, tmp_path):
    lock = RLock()
    limit = Controller._MAX_CONCURRENT_COMMAND_PROCESSES
    processes = CommandProcesses(lambda: None, limit)
    cleanup = _cleanup(lock, Mock())
    owners = []
    try:
        for index in range(limit):
            ready, release = native_context.Event(), native_context.Event()
            mode = "large" if index == 0 else "success"
            process = ReportWriter(tmp_path, mode, ready, release)
            owners.append(_register(processes, process, str(index)))
        deadline = time.monotonic() + 18
        for owner, _ in owners:
            assert owner.startup.result(max(0, deadline - time.monotonic())).error is None
            assert owner.process.ready.wait(max(0, deadline - time.monotonic())), (
                owner.file_id, owner.process.exitcode
            )
        large, failed = owners[0]
        large.process.release.set()
        error = large.worker_receipt.result(5)
        assert type(error) is RemoteRemovePermissionError
        assert str(error) == "permission detail " * 65536
        _until(cleanup, processes, lambda: large not in processes)
        failed.on_failure.assert_called_once_with("Failed to delete local file '0'", 500)
        assert len(processes) == limit - 1
        for owner, _ in owners[1:]:
            assert owner.process.is_alive() and not owner.worker_receipt.done()
            owner.process.release.set()
        _until(cleanup, processes, lambda: not len(processes))
        for _, callback in owners[1:]:
            callback.on_success.assert_called_once_with()
            callback.on_failure.assert_not_called()
    finally:
        processes.close(_teardown, lock)


@pytest.mark.timeout(20)
def test_parent_and_child_start_failures_settle_through_delete_owner(native_context, tmp_path):
    lock = RLock()
    processes = CommandProcesses(lambda: None, 2)
    cleanup = _cleanup(lock, Mock())
    ready, release = native_context.Event(), native_context.Event()
    result, result_writer = native_context.Pipe(duplex=False)
    parent = ReportWriter(tmp_path, "success", ready, release, result_writer)
    child = ReportWriter(tmp_path, "startup", ready, release)
    try:
        with patch("multiprocessing.process.BaseProcess.start", side_effect=OSError("could not start")):
            owner, first = _register(processes, parent, "parent", result)
            assert isinstance(owner.startup.result(4).error, OSError)
        assert parent.pid is None
        assert parent._report_writer.fileno() == -1
        assert result_writer.closed
        assert owner.worker_receipt.result(2) is None
        owner, second = _register(processes, child, "child")
        assert owner.startup.result(4).error is None
        assert isinstance(owner.worker_receipt.result(4), FileNotFoundError)
        _until(cleanup, processes, lambda: not len(processes))
        first.on_failure.assert_called_once_with("Failed to delete local file 'parent'", 500)
        second.on_failure.assert_called_once_with("File 'child' does not exist locally", 404)
        first.on_success.assert_not_called()
        second.on_success.assert_not_called()
        assert result.closed
    finally:
        processes.close(_teardown, lock)


@pytest.mark.timeout(20)
def test_shutdown_interrupts_exact_partial_reader_before_waiting_for_live_child(native_context, tmp_path):
    lock = RLock()
    processes = CommandProcesses(lambda: None, 1)
    ready, release = native_context.Event(), native_context.Event()
    result, result_writer = native_context.Pipe(duplex=False)
    process = ReportWriter(tmp_path, "partial", ready, release, result_writer)
    owner, callback = _register(processes, process, "selected", result)
    assert owner.startup.result(5).error is None
    assert ready.wait(5)
    assert process.is_alive() and not owner.worker_receipt.done()

    def teardown(label, child, **kwargs):
        assert child is process and child.is_alive()
        assert "incomplete terminal report" in str(owner.worker_receipt.result(0))
        return _teardown(label, child, **kwargs)

    processes.close(teardown, lock)
    assert result.closed
    assert not len(processes)
    callback.on_success.assert_not_called()
    callback.on_failure.assert_not_called()


@pytest.mark.timeout(25)
def test_shutdown_cancels_the_queued_start_and_waits_only_for_the_committed_start(native_context, tmp_path):
    lock = RLock()
    processes = CommandProcesses(lambda: None, 1)
    release_child = native_context.Event()
    release_child.set()
    committed = ReportWriter(tmp_path, "success", native_context.Event(), release_child)
    queued = ReportWriter(tmp_path, "success", native_context.Event(), release_child)
    entered, release_start, cancelled = Event(), Event(), Event()
    native_start = BaseProcess.start
    starts = []

    def hold_start(child):
        starts.append(child)
        if child is committed:
            entered.set()
            assert release_start.wait(8)
        native_start(child)

    with patch.object(BaseProcess, "start", hold_start), ThreadPoolExecutor(max_workers=1) as waiter:
        with lock:
            running, first = _register(processes, committed, "committed")
            pending, second = _register(processes, queued, "queued")
            duplicate = Mock()
            pending.command.add_callback(duplicate)
            second.on_failure.side_effect = lambda *_: cancelled.set()
        assert entered.wait(4)
        assert running.startup.running() and not pending.startup.running()
        closing = waiter.submit(processes.close, _teardown, lock)
        try:
            assert cancelled.wait(4)
            assert pending.startup.cancelled()
            assert queued.pid is None
            assert not closing.done()
            assert lock.acquire(blocking=False)
            lock.release()
        finally:
            release_start.set()
        closing.result(8)
    assert starts == [committed]
    assert committed.pid is not None and not committed.is_alive()
    assert not queued.ready.is_set()
    assert queued._report_writer.fileno() == -1
    assert not len(processes)
    first.on_success.assert_not_called()
    first.on_failure.assert_not_called()
    for callback in (second, duplicate):
        callback.on_failure.assert_called_once_with("Controller is busy", 503)
        callback.on_success.assert_not_called()


@pytest.mark.timeout(25)
def test_late_start_failure_fences_exact_child_until_native_exit(native_context, tmp_path):
    lock = RLock()
    processes = CommandProcesses(lambda: None, 1)
    cleanup = _cleanup(lock, Mock())
    process = ReportWriter(tmp_path, "success", native_context.Event(), native_context.Event())
    native_start = BaseProcess.start

    def late_start_error(child):
        native_start(child)
        raise OSError("parent-side failure after publishing child")

    try:
        with patch.object(BaseProcess, "start", late_start_error):
            owner, callback = _register(processes, process, "selected")
            assert isinstance(owner.startup.result(5).error, OSError)
        assert process.pid is not None and process.ready.wait(5)
        _run_cleanup(cleanup, processes)
        assert owner in processes and process.is_alive()
        assert not owner.worker_receipt.done()
        callback.on_failure.assert_not_called()
        callback.on_success.assert_not_called()
        process.release.set()
        _until(cleanup, processes, lambda: not len(processes))
        assert owner.worker_receipt.result(0) is None
        callback.on_failure.assert_called_once_with("Failed to delete local file 'selected'", 500)
        callback.on_success.assert_not_called()
    finally:
        processes.close(_teardown, lock)
