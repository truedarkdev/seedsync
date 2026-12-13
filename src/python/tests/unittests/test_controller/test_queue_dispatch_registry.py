from concurrent.futures import Future

from controller.lftp_operation_settlement import LftpOperation
from controller.queue_dispatch_registry import (
    PendingQueueDispatch, QueueDispatchRegistry, QueueStatusRows, revoke_child_resume_receipts,
)
from controller.queue_status_reconciliation import QueueDisposition
from lftp import LftpJobStatus
from model import ModelFile


def _admit(registry, pair, name="shared"):
    file_id = ModelFile.build_file_id(name, pair)
    dispatch = PendingQueueDispatch(0, name, pair, operation_sequence=registry.next_sequence(file_id))
    registry.admit(file_id, dispatch)
    return file_id, dispatch


def _status(dispatch, state):
    row = LftpJobStatus(1, LftpJobStatus.Type.PGET, state, dispatch.name, "")
    row.path_pair_id = dispatch.path_pair_id
    return row


def test_control_revokes_ingress_and_resolved_children_in_one_receipt_walk():
    class Receipts(dict):
        walks = 0

        def items(self):
            self.walks += 1
            return super().items()

    lexical = PendingQueueDispatch(0, "alias/child", "pair-a", child_resume_parent="alias")
    resolved = PendingQueueDispatch(0, "canonical/child", "pair-a", child_resume_parent="canonical")
    peer = PendingQueueDispatch(0, "canonical/child", "pair-b", child_resume_parent="canonical")
    pending = Receipts(resolved=resolved, peer=peer)
    accepted = Receipts(lexical=lexical, resolved=resolved, peer=peer)
    alias = ModelFile.build_file_id("alias", "pair-a")

    revoke_child_resume_receipts(accepted, pending, ("STOP", alias, alias), ("canonical", "pair-a"))

    assert accepted == {"peer": peer}
    assert pending == {"resolved": resolved, "peer": peer}
    assert lexical.child_resume_parent is None and resolved.child_resume_parent is None
    assert peer.child_resume_parent == "canonical"
    assert accepted.walks == pending.walks == 1


def test_queue_status_is_pair_scoped_and_fast_completion_is_consumed_once():
    registry = QueueDispatchRegistry()
    first, first_dispatch = _admit(registry, "pair-a")
    second, second_dispatch = _admit(registry, "pair-b")
    queued = QueueStatusRows.bind([_status(first_dispatch, LftpJobStatus.State.QUEUED)])
    first_status, other_work = registry.observe(queued, (), {second})
    assert first_status.acknowledgement.disposition is QueueDisposition.QUEUED
    assert other_work.acknowledgement.disposition is QueueDisposition.OTHER_ACTIVE_WORK
    assert registry.settle_status(first_status) and registry.settle_status(other_work)

    running = QueueStatusRows.bind([_status(first_dispatch, LftpJobStatus.State.RUNNING)])
    first_status, _ = registry.observe(running, (), {second})
    assert first_status.acknowledgement.disposition is QueueDisposition.RUNNING
    assert registry.settle_status(first_status)
    assert first not in registry and registry.get(second) is second_dispatch

    idle = QueueStatusRows.bind([])
    waiting, = registry.observe(idle, (), set())
    assert waiting.acknowledgement.disposition is QueueDisposition.COMPLETION_UNPROVEN
    assert registry.settle_status(waiting) and second in registry
    completed, = registry.observe(idle, (), {second})
    assert completed.acknowledgement.disposition is QueueDisposition.IDLE_COMPLETION
    assert registry.settle_status(completed) and not registry.settle_status(completed)
    assert not registry


def test_late_status_or_failure_cannot_retire_a_replacement_attempt():
    registry = QueueDispatchRegistry()
    file_id, previous = _admit(registry, "pair-a")
    running = QueueStatusRows.bind([_status(previous, LftpJobStatus.State.RUNNING)])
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
    idle = QueueStatusRows.bind([])
    waiting, = registry.observe(idle, [operation], {file_id})
    assert waiting.acknowledgement.disposition is QueueDisposition.FUTURE_PENDING
    assert registry.settle_status(waiting) and file_id in registry

    future.set_result(False)
    rejected, = registry.observe(idle, [operation], {file_id})
    assert rejected.acknowledgement.disposition is QueueDisposition.FUTURE_REJECTED
    assert registry.settle_status(rejected) and not registry.settle_status(rejected)
    assert not registry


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
