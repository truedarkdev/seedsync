from concurrent.futures import Future
from unittest.mock import Mock

import pytest

from controller.lftp_operation_settlement import LftpCompletion, LftpOperation
from controller.queue_admission import LftpQueueResult
from controller.queue_dispatch_registry import PendingQueueDispatch, QueueDispatchRegistry, pending_queue_observation
from controller.queue_status_reconciliation import QueueDisposition, QueueStatusPoll
from controller.startup_resume import FolderResumeProgress
from lftp import LftpJobStatus
from model import Model, ModelFile
from model.transfer import TransferExit, TransferJob, TransferKind
from system import SystemFile


def _admit(registry, pair, name="shared"):
    file_id = ModelFile.build_file_id(name, pair)
    dispatch = PendingQueueDispatch(0, name, pair, operation_sequence=registry.next_sequence(file_id))
    registry.admit(file_id, dispatch)
    return file_id, dispatch


def _status(dispatch, state):
    row = LftpJobStatus(1, LftpJobStatus.Type.PGET, state, dispatch.name, "")
    row.path_pair_id = dispatch.path_pair_id
    return row


@pytest.mark.parametrize("stale_first", [False, True])
def test_exit_order_does_not_change_ownership_of_a_pending_dispatch(stale_first):
    registry = QueueDispatchRegistry()
    key, dispatch = _admit(registry, "one")
    peer, other = _admit(registry, "two")
    dispatch.job = TransferJob(7, TransferKind.MEASURED_FILE.value)
    current = TransferExit(dispatch.name, "one", None, dispatch.job, "succeeded")
    stale = current._replace(identity=(6, dispatch.job.kind), outcome="failed")
    outcomes = (stale, current) if stale_first else (current, stale)
    assert registry.accept_exits(outcomes) == (current,)
    assert key not in registry
    assert registry[peer] is other


@pytest.mark.parametrize("pair", ["one", "two"])
def test_running_peer_settles_without_consuming_the_launch_awaiting_reset(pair):
    registry = QueueDispatchRegistry()
    key, dispatch = _admit(registry, "one")
    other, peer = _admit(registry, pair, "other")
    dispatch.awaiting_journal = True
    running = QueueStatusPoll.capture([_status(job, LftpJobStatus.State.RUNNING) for job in (dispatch, peer)], None)
    observed = list(registry.reconcile_status(running, (), set()))
    assert [row.disposition for row in observed] == [QueueDisposition.RUNNING] * 2
    assert other not in registry and registry.get(key) is dispatch
    dispatch.awaiting_journal = False
    settled, = registry.reconcile_status(running, (), set())
    assert settled.dispatch is dispatch and not registry


def test_empty_queue_poll_requests_local_evidence_only_for_submitted_pairs():
    registry = QueueDispatchRegistry()
    for pair, name in (("a", "one"), ("a", "two"), ("b", "one"), ("c", "parked")):
        file_id, dispatch = _admit(registry, pair, name)
        if pair != "c":
            assert registry.begin_submission(file_id, dispatch)

    def observe(now, empty=True):
        return pending_queue_observation(registry.values(), transport_empty=empty, now=now)

    assert observe(0) == (0.1, set())
    assert observe(2, empty=False) == (0.1, set())
    assert observe(2) == (0.1, {"a", "b"})
    assert observe(3) == (0.1, set())
    assert observe(11) == (1.0, {"a", "b"})
    assert observe(20) == (1.0, set())
    assert observe(22) == (1.0, {"a", "b"})


def test_queue_status_is_pair_scoped_and_fast_completion_is_consumed_once():
    registry = QueueDispatchRegistry()
    first, first_dispatch = _admit(registry, "pair-a")
    second, second_dispatch = _admit(registry, "pair-b")
    queued = QueueStatusPoll.capture([_status(first_dispatch, LftpJobStatus.State.QUEUED)], None)
    first_status, other_work = registry.reconcile_status(queued, (), {second})
    assert first_status.disposition is QueueDisposition.QUEUED
    assert other_work.disposition is QueueDisposition.OTHER_ACTIVE_WORK
    assert len(registry) == 2

    running = QueueStatusPoll.capture([_status(first_dispatch, LftpJobStatus.State.RUNNING)], None)
    first_status, _ = registry.reconcile_status(running, (), {second})
    assert first_status.disposition is QueueDisposition.RUNNING
    assert first not in registry and registry.get(second) is second_dispatch

    idle = QueueStatusPoll.capture([], None)
    waiting, = registry.reconcile_status(idle, (), set())
    assert waiting.disposition is QueueDisposition.COMPLETION_UNPROVEN
    assert second in registry
    completed, = registry.reconcile_status(idle, (), {second})
    assert completed.disposition is QueueDisposition.IDLE_COMPLETION
    assert list(registry.reconcile_status(idle, (), {second})) == []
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
    membership = Mock()
    observed, other = registry.reconcile_status(
        poll, (), set(), recovering={file_id, peer_id}, record_membership=membership,
    )
    assert observed.disposition is QueueDisposition.RUNNING
    assert observed.startup_status is None
    assert other.disposition is QueueDisposition.OTHER_ACTIVE_WORK
    assert other.startup_status is None
    assert [call.args for call in membership.call_args_list] == [
        (file_id, dispatch.operation_sequence, held, 2), (peer_id, peer.operation_sequence, peer_running, 1),
    ]

    registry.restore(file_id, dispatch)
    unique = [running, peer_running]
    shared = QueueStatusPoll.capture(unique, unique)
    settlements = {row.file_id: row for row in registry.reconcile_status(shared, (), set(), recovering={file_id})}
    assert shared.operational is shared.membership
    assert settlements[file_id].startup_status is running
    assert settlements[peer_id].startup_status is None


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

    def replace_in_turn(*_args):
        registry.detach(file_id)
        registry.next_sequence(file_id)
        _admit(registry, "pair-a")
        registry.restore(file_id, previous)

    assert list(registry.reconcile_status(running, (), None, record_membership=replace_in_turn)) == []
    replacement = registry[file_id]
    assert replacement.operation_sequence == previous.operation_sequence + 2
    assert registry.owns(file_id, replacement) and not registry.owns(file_id, previous)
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
    waiting, = registry.reconcile_status(idle, [operation], {file_id})
    assert waiting.disposition is QueueDisposition.FUTURE_PENDING
    assert file_id in registry

    future.set_result(False)
    rejected, = registry.reconcile_status(idle, [operation], {file_id})
    assert rejected.disposition is QueueDisposition.FUTURE_REJECTED
    assert file_id not in registry
    assert not registry


def test_idle_status_cannot_use_an_explicitly_mismatched_native_receipt():
    registry = QueueDispatchRegistry()
    file_id, dispatch = _admit(registry, "pair-a")
    outdated = PendingQueueDispatch(0, dispatch.name, dispatch.path_pair_id, operation_sequence=dispatch.operation_sequence)
    rejected = Future()
    rejected.set_result(False)
    other = LftpOperation("queue", rejected, file_id, dispatch.operation_sequence, outdated)
    idle = QueueStatusPoll.capture([], None)
    observed, = registry.reconcile_status(idle, [other], set())
    assert observed.disposition is QueueDisposition.COMPLETION_UNPROVEN
    assert registry[file_id] is dispatch

    pending = Future()
    exact = LftpOperation("queue", pending, file_id, dispatch.operation_sequence, dispatch)
    observed, = registry.reconcile_status(idle, [exact, other], {file_id})
    assert observed.disposition is QueueDisposition.FUTURE_PENDING
    pending.set_result(False)
    observed, = registry.reconcile_status(idle, [exact, other], {file_id})
    assert observed.disposition is QueueDisposition.FUTURE_REJECTED
    assert file_id not in registry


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
    membership = Mock()
    settlements = registry.reconcile_status(running, (), None, record_membership=membership)
    assert next(settlements).file_id == peer_id
    assert peer_id not in registry
    assert registry.detach(file_id) is dispatch
    registry.next_sequence(file_id)
    registry.restore(file_id, dispatch)

    assert list(settlements) == []
    membership.assert_called_once_with(peer_id, peer.operation_sequence, running.membership[peer_id][0], 1)
    assert registry[file_id] is dispatch
    fresh, = registry.reconcile_status(running, (), None)
    assert fresh.file_id == file_id and fresh.disposition is QueueDisposition.RUNNING
    assert file_id not in registry


@pytest.mark.parametrize("release_startup", [False, True])
def test_failing_membership_recorder_cannot_block_current_attempts(release_startup):
    registry = QueueDispatchRegistry()
    file_id, dispatch = _admit(registry, "pair-a")
    peer_id, peer = _admit(registry, "pair-b")
    progress = FolderResumeProgress(SystemFile("shared", 100, True), "source", 31, None, 0)
    dispatch.startup_folder_progress = progress
    mirror = LftpJobStatus(7, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, dispatch.name, "")
    mirror.path_pair_id = dispatch.path_pair_id
    future = Future()
    future.set_result(True)
    receipt = LftpOperation("queue", future, file_id, dispatch.operation_sequence, dispatch)
    poll = QueueStatusPoll.capture([mirror, _status(peer, LftpJobStatus.State.RUNNING)], None)
    recovering = {file_id}

    def fail_or_record(candidate, *_args):
        if candidate == file_id:
            if release_startup:
                recovering.remove(file_id)
            raise RuntimeError("trace sink failed")

    settled, other = registry.reconcile_status(
        poll, (receipt,), None, recovering=recovering, record_membership=fail_or_record,
    )
    assert settled.startup_status is (None if release_startup else mirror)
    assert settled.saved_progress is (None if release_startup else progress)
    assert other.file_id == peer_id and other.saved_progress is None
    assert not registry
    assert registry.acknowledge_queue(file_id, dispatch, LftpCompletion.harvest(receipt)) is None


def test_timed_out_native_receipt_follows_only_the_exact_attempt_restored_by_stop():
    registry = QueueDispatchRegistry()
    file_id, attempt = _admit(registry, "pair-a")
    progress = FolderResumeProgress(SystemFile("shared", 100, True), "source", 31, None, 0)
    attempt.startup_folder_progress = progress
    assert registry.detach(file_id) is attempt
    registry.next_sequence(file_id)
    timeout = LftpCompletion("accepted", LftpQueueResult(True, command_prompt_timed_out=True))
    assert registry.acknowledge_queue(file_id, attempt, timeout) is None

    mirror = LftpJobStatus(7, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, attempt.name, "")
    mirror.path_pair_id = attempt.path_pair_id
    poll = QueueStatusPoll.capture([mirror], None)
    assert list(registry.reconcile_status(poll, (), None, recovering={file_id})) == []
    registry.restore(file_id, attempt)
    settled, = registry.reconcile_status(poll, (), None, recovering={file_id})
    assert settled.saved_progress is progress
    assert attempt.startup_folder_progress is None and not attempt.startup_folder_ack_pending
    assert list(registry.reconcile_status(poll, (), None, recovering={file_id})) == []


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
