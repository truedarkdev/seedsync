import logging
from concurrent.futures import CancelledError
from datetime import datetime, timedelta
from threading import Event, get_ident

import pytest

from controller.lftp_operation_owner import LftpCommand, LftpExecutionTrace, LftpOperationOwner
from controller.lftp_operation_settlement import LftpCompletion, LftpQueueResult
from controller.lftp_status_intake import LftpStatusObservation
from lftp import LftpJobStatus


@pytest.mark.parametrize("pending", [True, False])
def test_first_ambiguous_empty_census_does_not_delay_queue_confirmation_or_prove_idle(pending):
    state = LftpOperationOwner(lambda: None).status
    state.configure(60_000)
    start = datetime(2026, 1, 1)
    for index, seconds in enumerate((0.25, 1)):
        at = start + timedelta(seconds=index)
        poll = LftpStatusObservation("incomplete_membership", [], True, at)
        result = state.consume(poll, 4, current_epoch=4, awaiting_file=pending)
        assert not result.healthy and not state.can_observe_absence(result, 4)
        assert not state.idle_authoritative
        assert state.next_poll_at == at + timedelta(seconds=seconds if pending else 60)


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
        assert owner.submit(LftpCommand("status", held_status), trace, status_binding=(3, "old"))
        assert admitted.wait(3)
        previous = owner.status_future
        assert owner.status_state() == "pending"
        assert owner.completed_status() is None
        assert owner.status_correlation == "old"
        assert not owner.submit(LftpCommand("status", lambda: None), trace)
        owner.discard_status(cancel=True)
        assert owner.status_correlation is None
        assert not previous.cancelled()
        assert owner.submit(LftpCommand("queue", lambda: sent.append("queue"), "file", 7), trace)
        assert owner.submit(LftpCommand("status", lambda: sent.append("current status")), trace,
                            status_binding=(4, "current"))
        current = owner.status_future

        release.set()
        assert previous.result(timeout=3) == "old status"
        assert current.result(timeout=3) is None
        assert sent == ["old status", "queue", "current status"]
        assert owner.status_future is current and owner.status_state() == "done"
        completed = owner.completed_status()
        assert completed.future is current and completed.correlation == "current"
        assert owner.take_status(completed, 4) == "accepted"
        assert owner.take_status(completed, 4) == "retired"
        assert owner.status_future is None and owner.status_correlation is None
        assert next(owner.operations()).operation_sequence == 7
    finally:
        release.set()
        owner.shutdown(lambda: None, None, 3, logging.getLogger(__name__))


@pytest.mark.parametrize("saved", [False, True])
def test_guarded_folders_share_one_handoff_and_cannot_starve_the_next_render(saved):
    from controller.queue_dispatch_registry import PendingQueueDispatch

    owner = LftpOperationOwner(lambda: None)
    dispatch = PendingQueueDispatch(0, is_dir=True, startup_folder_recovery=saved)
    command = LftpCommand("queue", lambda: True, dispatch=dispatch, can_retry=not saved)
    try:
        for expected in (True, False, True):
            assert owner.submit(command, LftpExecutionTrace())
            assert owner.submit(command, LftpExecutionTrace())
            assert owner.take_guarded_handoff() is expected
        assert not owner.take_guarded_handoff()
        assert owner.submit(LftpCommand("queue", lambda: True, dispatch=PendingQueueDispatch(0)), LftpExecutionTrace())
        assert not owner.take_guarded_handoff()
    finally:
        owner.shutdown(lambda: None, None, 3, logging.getLogger(__name__))


def test_completed_status_from_an_older_epoch_cannot_be_taken_again():
    owner = LftpOperationOwner(lambda: None)
    try:
        trace = LftpExecutionTrace()
        assert owner.submit(LftpCommand("status", lambda: "stale"), trace, status_binding=(7, "stale"))
        owner.status_future.result(timeout=3)
        completed = owner.completed_status()
        assert owner.take_status(completed, 8) == "epoch_rejected"

        assert owner.submit(LftpCommand("status", lambda: "current"), trace, status_binding=(8, "current"))
        assert owner.take_status(completed, 8) == "retired"
        assert owner.status_correlation == "current"
        owner.status_future.result(timeout=3)
        assert owner.take_status(owner.completed_status(), 8) == "accepted"
    finally:
        owner.shutdown(lambda: None, None, 3, logging.getLogger(__name__))


def test_status_owner_keeps_healthy_rows_and_renews_only_current_poll_authority():
    owner = LftpOperationOwner(lambda: None)
    state = owner.status
    state.configure(10_000)
    observed_at = datetime(2026, 1, 1)
    running = [LftpJobStatus(1, LftpJobStatus.Type.GET, LftpJobStatus.State.RUNNING, "file", "")]
    state.consume(LftpStatusObservation("healthy", running, True, observed_at), 1, current_epoch=1)
    assert state.rows is running
    assert state.next_poll_at == observed_at + timedelta(milliseconds=100)
    assert state.healthy_lease == (observed_at + timedelta(seconds=30), 1)

    owner.discard_status(refresh=True)
    assert state.next_poll_at is None and not state.idle_authoritative
    stale = state.consume(LftpStatusObservation("healthy", [], True, observed_at), 1, current_epoch=2)
    assert stale.source == "cached_inflight" and state.rows is running

    failed = state.consume(LftpStatusObservation("unhealthy", [], True, observed_at), 2, current_epoch=2)
    assert failed.source == "cached_unhealthy" and failed.retry_delay == timedelta(seconds=5)
    assert state.rows is running and state.retry_active
    fresh = state.consume(LftpStatusObservation("healthy", [], True, observed_at), 2, current_epoch=2)
    assert fresh.accepted_snapshot and fresh.recovered
    assert state.idle_authoritative and not state.retry_active


@pytest.mark.parametrize("kind", ["unhealthy", "error", "incomplete_membership"])
def test_current_running_poll_retries_promptly_without_extending_authority(kind):
    state = LftpOperationOwner(lambda: None).status
    state.configure(60_000)
    start = datetime(2026, 1, 1)
    rows = [LftpJobStatus(1, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "folder", "")]
    state.consume(LftpStatusObservation("healthy", rows, True, start), 4, current_epoch=4)
    expiry = state.expires_at
    assert expiry == start + timedelta(seconds=180)

    def fail(at, epoch=4):
        error = RuntimeError("poll failed") if kind == "error" else None
        observation = LftpStatusObservation(kind, [], error is None, at, error)
        return state.consume(observation, epoch, current_epoch=epoch)

    for offset, delay in [(100, 250), (350, 1000), (1350, 1000)]:
        now = start + timedelta(milliseconds=offset)
        result = fail(now)
        assert not result.accepted_snapshot and not state.idle_authoritative
        assert state.rows is rows and state.expires_at == expiry
        assert result.retry_delay == timedelta(milliseconds=delay)
        due = now + result.retry_delay
        options = dict(manual_refresh=False, scan_wake=False, backend_healthy=False)
        assert not state.request(due - timedelta(microseconds=1), **options).due
        assert state.request(due, **options).due

    assert fail(start + timedelta(seconds=4), epoch=5).retry_delay == timedelta(seconds=60)
    assert fail(expiry - timedelta(milliseconds=100)).retry_delay == timedelta(seconds=60)
    assert fail(expiry).retry_delay == timedelta(seconds=60)
    assert state.expires_at == expiry and not state.idle_authoritative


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
        assert receipt.retry_folder_queue().result(timeout=3) == LftpQueueResult(False, False)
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

def test_shutdown_cancels_waiting_queue_before_settling_while_running_work_finishes():
    started, release = Event(), Event()
    observed = []
    owner = LftpOperationOwner(lambda: None)

    def closed():
        observed.append("backend closed")


    def running():
        started.set()
        assert release.wait(3)
        observed.append("running transfer finished")

    try:
        assert owner.submit(LftpCommand("queue", running, "running"), LftpExecutionTrace())
        assert started.wait(3)
        assert owner.submit(LftpCommand("queue", lambda: observed.append("waiting transfer ran"), "waiting"),
                            LftpExecutionTrace(cancelled=lambda: observed.append("waiting cancelled")))
        active, queued = list(owner.operations())
        owner.begin_closing()
        observed.append("callers settled")
        release.set()
        owner.shutdown(closed, None, 3, logging.getLogger(__name__))

        assert queued.future.cancelled()
        assert not active.future.cancelled()
        assert active.future.result(timeout=3) is None
        assert observed == ["waiting cancelled", "callers settled", "running transfer finished", "backend closed"]
        assert not owner.submit(LftpCommand("queue", running), LftpExecutionTrace())
    finally:
        release.set()
        owner.shutdown(closed, None, 3, logging.getLogger(__name__))

def test_shutdown_fences_running_future_that_has_not_started_native_work():
    entered, release = Event(), Event()
    called = []
    owner = LftpOperationOwner(lambda: None)

    def watch(stage, outcome, **details):
        if stage == "worker_enter":
            entered.set()
            assert release.wait(3)

    try:
        assert owner.submit(LftpCommand("queue", lambda: called.append("native"), "target"),
                            LftpExecutionTrace(observe=watch))
        assert entered.wait(3)
        operation, = owner.operations()
        assert operation.future.running()
        owner.begin_closing()
        assert not operation.future.cancelled()
        release.set()
        with pytest.raises(CancelledError):
            operation.future.result(timeout=3)
        assert not called
    finally:
        release.set()
        owner.shutdown(lambda: None, None, 3, logging.getLogger(__name__))
