from concurrent.futures import Future
from unittest.mock import Mock

from controller.lftp_operation_settlement import LftpOperation
from controller.queue_dispatch_registry import PendingQueueDispatch, QueueDispatchRegistry
from controller.queue_status_reconciliation import QueueDisposition, QueueStatusPoll
from lftp import LftpJobStatus
from model import Model, ModelFile


def _admit(registry, pair, name="shared"):
    file_id = ModelFile.build_file_id(name, pair)
    dispatch = PendingQueueDispatch(0, name, pair, operation_sequence=registry.next_sequence(file_id))
    registry.admit(file_id, dispatch)
    return file_id, dispatch


def _status(dispatch, state):
    row = LftpJobStatus(1, LftpJobStatus.Type.PGET, state, dispatch.name, "")
    row.path_pair_id = dispatch.path_pair_id
    return row


def test_queue_status_is_pair_scoped_and_fast_completion_is_consumed_once():
    registry = QueueDispatchRegistry()
    first, first_dispatch = _admit(registry, "pair-a")
    second, second_dispatch = _admit(registry, "pair-b")
    queued = QueueStatusPoll.capture([_status(first_dispatch, LftpJobStatus.State.QUEUED)], None)
    first_status, other_work = registry.observe(queued, (), {second})
    assert first_status.disposition is QueueDisposition.QUEUED
    assert other_work.disposition is QueueDisposition.OTHER_ACTIVE_WORK
    assert registry.settle_status(first_status) and registry.settle_status(other_work)

    running = QueueStatusPoll.capture([_status(first_dispatch, LftpJobStatus.State.RUNNING)], None)
    first_status, _ = registry.observe(running, (), {second})
    assert first_status.disposition is QueueDisposition.RUNNING
    assert registry.settle_status(first_status)
    assert first not in registry and registry.get(second) is second_dispatch

    idle = QueueStatusPoll.capture([], None)
    waiting, = registry.observe(idle, (), set())
    assert waiting.disposition is QueueDisposition.COMPLETION_UNPROVEN
    assert registry.settle_status(waiting) and second in registry
    completed, = registry.observe(idle, (), {second})
    assert completed.disposition is QueueDisposition.IDLE_COMPLETION
    assert registry.settle_status(completed) and not registry.settle_status(completed)
    assert not registry


def test_filtered_poll_keeps_raw_pair_membership_separate_from_running_authority():
    registry = QueueDispatchRegistry()
    file_id, dispatch = _admit(registry, "pair-a")
    peer_id, peer = _admit(registry, "pair-b")
    running = _status(dispatch, LftpJobStatus.State.RUNNING)
    held = _status(dispatch, LftpJobStatus.State.QUEUED)
    peer_running = _status(peer, LftpJobStatus.State.RUNNING)
    raw = [running, held, peer_running]
    poll = QueueStatusPoll.capture([running], raw)
    observed, other = registry.observe(poll, (), set(), recovering={file_id, peer_id})
    assert observed.disposition is QueueDisposition.RUNNING
    assert (observed.membership_status, observed.membership_count, observed.startup_status) == (held, 2, None)
    assert other.disposition is QueueDisposition.OTHER_ACTIVE_WORK
    assert (other.membership_status, other.membership_count, other.startup_status) == (peer_running, 1, None)

    unique = [running, peer_running]
    shared = QueueStatusPoll.capture(unique, unique)
    observed, other = registry.observe(shared, (), set(), recovering={file_id})
    assert shared.operational is shared.membership
    assert (observed.membership_status, observed.membership_count, observed.startup_status) == (running, 1, running)
    assert other.startup_status is None


def test_missing_receipt_retires_only_in_its_selected_model_scope():
    registry = QueueDispatchRegistry()
    model = Model()
    root = ModelFile("root", True)
    root.path_pair_id = "pair-b"
    leaf = ModelFile("shared", False)
    leaf.path_pair_id = "pair-b"
    root.add_child(leaf)
    model.add_file(root)
    first, absent = _admit(registry, "pair-a", "root/shared")
    second, present = _admit(registry, "pair-b", "root/shared")

    assert list(registry.retire_missing_targets(model)) == [(first, absent)]
    assert registry[second] is present
    assert not list(registry.retire_missing_targets(model))


def test_late_status_or_failure_cannot_retire_a_replacement_attempt():
    registry = QueueDispatchRegistry()
    file_id, previous = _admit(registry, "pair-a")
    running = QueueStatusPoll.capture([_status(previous, LftpJobStatus.State.RUNNING)], None)
    outdated, = registry.observe(running, (), None)
    assert registry.detach(file_id) is previous
    stop_sequence = registry.next_sequence(file_id)
    _, replacement = _admit(registry, "pair-a")
    registry.restore(file_id, previous)

    assert replacement.operation_sequence == stop_sequence + 1
    assert registry.owns(file_id, replacement) and not registry.owns(file_id, previous)
    assert not registry.settle_status(outdated)
    assert not registry.retire(file_id, previous)
    assert not registry.record_membership(file_id, previous.operation_sequence)
    assert registry.record_membership(file_id, replacement.operation_sequence)
    assert not registry.record_membership(file_id, replacement.operation_sequence)
    assert registry[file_id] is replacement


def test_idle_status_does_not_consume_a_working_or_rejected_receipt_as_completion():
    registry = QueueDispatchRegistry()
    file_id, dispatch = _admit(registry, "pair-a")
    future = Future()
    operation = LftpOperation("queue", future, file_id, dispatch.operation_sequence)
    idle = QueueStatusPoll.capture([], None)
    waiting, = registry.observe(idle, [operation], {file_id})
    assert waiting.disposition is QueueDisposition.FUTURE_PENDING
    assert registry.settle_status(waiting) and file_id in registry

    future.set_result(False)
    rejected, = registry.observe(idle, [operation], {file_id})
    assert rejected.disposition is QueueDisposition.FUTURE_REJECTED
    assert registry.settle_status(rejected) and not registry.settle_status(rejected)
    assert not registry


def test_idle_status_cannot_use_an_explicitly_mismatched_native_receipt():
    registry = QueueDispatchRegistry()
    file_id, dispatch = _admit(registry, "pair-a")
    outdated = PendingQueueDispatch(0, dispatch.name, dispatch.path_pair_id, operation_sequence=dispatch.operation_sequence)
    rejected = Future()
    rejected.set_result(False)
    other = LftpOperation("queue", rejected, file_id, dispatch.operation_sequence, outdated)
    idle = QueueStatusPoll.capture([], None)
    observed, = registry.observe(idle, [other], set())
    assert observed.disposition is QueueDisposition.COMPLETION_UNPROVEN
    assert registry.settle_status(observed) and registry[file_id] is dispatch

    pending = Future()
    exact = LftpOperation("queue", pending, file_id, dispatch.operation_sequence, dispatch)
    observed, = registry.observe(idle, [exact, other], {file_id})
    assert observed.disposition is QueueDisposition.FUTURE_PENDING
    pending.set_result(False)
    observed, = registry.observe(idle, [exact, other], {file_id})
    assert observed.disposition is QueueDisposition.FUTURE_REJECTED
    assert registry.settle_status(observed) and file_id not in registry


def test_failed_stop_can_restore_the_exact_attempt_and_consume_only_its_failed_predecessor():
    registry = QueueDispatchRegistry()
    file_id, dispatch = _admit(registry, "pair-a")
    peer_id, peer = _admit(registry, "pair-b")
    assert registry.detach(file_id) is dispatch
    assert registry.next_sequence(file_id) == dispatch.operation_sequence + 1
    registry.restore(file_id, dispatch)
    assert registry.get(file_id) is dispatch

    registry.record_failure(file_id, dispatch.operation_sequence - 1)
    registry.record_failure(file_id, dispatch.operation_sequence)
    registry.record_failure(peer_id, peer.operation_sequence)
    assert not registry.take_failure(file_id, dispatch.operation_sequence - 1)
    assert registry.take_failure(file_id, dispatch.operation_sequence)
    assert not registry.take_failure(file_id, dispatch.operation_sequence)
    assert registry.take_failure(peer_id, peer.operation_sequence)


def test_restored_queue_requires_status_observed_after_stop_advanced_the_revision():
    registry = QueueDispatchRegistry()
    peer_id, peer = _admit(registry, "pair-b")
    file_id, dispatch = _admit(registry, "pair-a")
    running = QueueStatusPoll.capture([_status(owner, LftpJobStatus.State.RUNNING) for owner in (peer, dispatch)], None)
    observations = registry.observe(running, (), None)
    assert registry.settle_status(next(observations))
    assert peer_id not in registry
    assert registry.detach(file_id) is dispatch
    registry.next_sequence(file_id)
    registry.restore(file_id, dispatch)

    stale, = observations
    publish = Mock()
    assert not registry.settle_status(stale, publish)
    publish.assert_not_called()
    assert registry[file_id] is dispatch
    fresh, = registry.observe(running, (), None)
    assert registry.settle_status(fresh, publish)
    publish.assert_called_once_with(fresh)
    assert file_id not in registry


def test_failed_dispatch_rolls_back_after_status_retirement_but_preserves_a_replacement():
    registry = QueueDispatchRegistry()
    file_id, attempt = _admit(registry, "pair-a")
    starts = Mock()

    assert registry.retire(file_id, attempt)
    assert not registry.rollback_failed(file_id, attempt, starts)
    starts.rollback_queue.assert_called_once_with(file_id, attempt.download_start_before)

    replacement = PendingQueueDispatch(0.0, operation_sequence=attempt.operation_sequence)
    registry.admit(file_id, replacement)
    assert not registry.rollback_failed(file_id, attempt, starts)
    assert registry[file_id] is replacement
    starts.rollback_queue.assert_called_once()
    assert registry.rollback_failed(file_id, replacement, None)
    assert file_id not in registry
    starts.rollback_queue.assert_called_once()


def test_queue_retry_waits_for_exact_unharvested_native_attempt(monkeypatch):
    from controller import queue_dispatch_registry

    monkeypatch.setattr(queue_dispatch_registry, "monotonic", lambda: 20.0)
    registry = QueueDispatchRegistry()
    file_id, dispatch = _admit(registry, "pair-a")
    file = ModelFile(dispatch.name, False)
    file.path_pair_id = dispatch.path_pair_id
    future = Future()
    exact = LftpOperation("queue", future, file_id, dispatch.operation_sequence, dispatch)
    unrelated = LftpOperation("queue", future, file_id, dispatch.operation_sequence, PendingQueueDispatch(0))

    def ownership(operations):
        return registry.ownership(file, operations, recovering=False, stop_boundary=False,
                                  pending_completion=False, pending_timeout=3)

    assert not ownership([exact]).retry_after_ambiguity
    future.set_result(True)
    assert not ownership([exact]).retry_after_ambiguity
    assert ownership([unrelated]).retry_after_ambiguity
    assert ownership([]).retry_after_ambiguity
