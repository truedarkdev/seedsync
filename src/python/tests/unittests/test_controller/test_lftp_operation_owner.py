import logging
from threading import Event, get_ident

from controller.lftp_operation_owner import LftpCommand, LftpExecutionTrace, LftpOperationOwner
from controller.lftp_operation_settlement import LftpCompletion, LftpQueueResult


def test_replacing_a_running_status_receipt_keeps_transport_order():
    admitted = Event()
    release = Event()
    sent = []

    def held_status():
        admitted.set()
        assert release.wait(3)
        sent.append("old status")
        return "old status"

    owner = LftpOperationOwner(lambda: None)
    trace = LftpExecutionTrace()
    try:
        assert owner.submit(LftpCommand("status", held_status), trace)
        assert admitted.wait(3)
        previous = owner.status_future
        assert owner.status_state() == "pending"
        assert not owner.submit(LftpCommand("status", lambda: None), trace)
        owner.discard_status(cancel=True)
        assert not previous.cancelled()
        assert owner.submit(LftpCommand("queue", lambda: sent.append("queue"), "file", 7), trace)
        assert owner.submit(LftpCommand("status", lambda: sent.append("current status")), trace)
        current = owner.status_future

        release.set()
        assert previous.result(timeout=3) == "old status"
        assert current.result(timeout=3) is None
        assert sent == ["old status", "queue", "current status"]
        assert owner.status_future is current and owner.status_state() == "done"
        assert next(owner.operations()).operation_sequence == 7
    finally:
        release.set()
        owner.shutdown(lambda: None, None, 3, logging.getLogger(__name__))


def test_native_owner_ids_ignore_only_the_requested_scope_queue():
    owner = LftpOperationOwner(lambda: None)
    trace = LftpExecutionTrace()
    try:
        assert owner.submit(LftpCommand("status", lambda: None), trace)
        assert owner.submit(LftpCommand("queue", lambda: None, "selected"), trace)
        assert owner.submit(LftpCommand("stop", lambda: None, "selected"), trace)
        assert owner.submit(LftpCommand("queue", lambda: None, "peer"), trace)
        assert owner.submit(LftpCommand("reconfigure", lambda: None), trace)
        assert list(owner.non_status_file_ids()) == ["selected", "selected", "peer", None]
        assert list(owner.non_status_file_ids(except_queue="selected")) == ["selected", "peer", None]
    finally:
        owner.shutdown(lambda: None, None, 3, logging.getLogger(__name__))


def test_cancelled_and_failed_operations_keep_exact_receipts_with_bad_diagnostics():
    running, release, notified = Event(), Event(), Event()
    cancelled = []

    def first():
        running.set()
        assert release.wait(3)
        return LftpQueueResult(False, False)

    def fail():
        raise ValueError("backend failure")

    owner = LftpOperationOwner(notified.set)
    trace = LftpExecutionTrace(observe=lambda *_args, **_kwargs: fail(), cancelled=lambda: cancelled.append(True))
    try:
        assert owner.submit(LftpCommand("queue", first, "first", 1, can_retry=True), trace)
        assert running.wait(3)
        assert owner.submit(LftpCommand("stop", lambda: True, "second", 2), trace)
        assert list(owner.operations())[1].future.cancel()
        assert notified.wait(3) and cancelled == [True]
        assert owner.submit(LftpCommand("stop", fail, "third", 3), trace)
        release.set()

        receipt, cancelled_receipt, failed = owner.operations()
        assert receipt.future.result(timeout=3) == LftpQueueResult(False, False)
        assert LftpCompletion.harvest(receipt).outcome == "rejected"
        assert LftpCompletion.harvest(cancelled_receipt).stop_failure(True) == ("Stop was cancelled", 503)
        assert isinstance(failed.future.exception(timeout=3), ValueError)
        assert LftpCompletion.harvest(failed).stop_failure(False) == ("Transfer backend error", 500)
        assert receipt.retry_staged_queue().result(timeout=3) == LftpQueueResult(False, False)
        assert [operation.operation_sequence for operation in owner.operations()] == [1, 2, 3]
    finally:
        release.set()
        owner.shutdown(lambda: None, None, 3, logging.getLogger(__name__))


def test_shutdown_closes_once_on_the_same_transport_after_interrupting_a_held_command():
    entered, release = Event(), Event()
    threads = []
    owner = LftpOperationOwner(lambda: None)
    trace = LftpExecutionTrace()

    def held():
        threads.append(get_ident())
        entered.set()
        assert release.wait(3)

    def close():
        threads.append(get_ident())

    try:
        assert owner.submit(LftpCommand("status", held), trace)
        assert entered.wait(3)
        owner.shutdown(close, release.set, 0, logging.getLogger(__name__))
        owner.shutdown(close, release.set, 0, logging.getLogger(__name__))
        first, last = threads
        assert first == last and first != get_ident()
        assert owner._executor is None and owner.closing
        assert not owner.submit(LftpCommand("reconfigure", close), trace)
    finally:
        release.set()
        owner.shutdown(close, None, 3, logging.getLogger(__name__))
