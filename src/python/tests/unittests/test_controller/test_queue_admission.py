from unittest.mock import Mock

import pytest

from controller.queue_admission import (
    QueueCollisionObservation, QueueRoute, QueueStagingAuthority, QueueSubmission, invoke_queue,
    observe_queue_collision, plan_queue, queue_transport_refusal,
)
from lftp import LftpError
from transfer import RcloneTransferError


@pytest.mark.parametrize(("unresolved", "terminalizable_ids", "expected"), [
    (False, set(), QueueCollisionObservation("absent", False, False, "owned")),
    (True, {"owned"}, QueueCollisionObservation("present", True, True, "owned")),
    (0, set(), QueueCollisionObservation("absent")),
    (False, [], QueueCollisionObservation("absent")),
    (False, RuntimeError("unavailable"), QueueCollisionObservation()),
    (True, RuntimeError("unavailable"), QueueCollisionObservation(unresolved=True)),
])
def test_queue_collision_observation_distinguishes_authority_from_diagnostics(
        unresolved, terminalizable_ids, expected,
):
    builder = Mock()
    builder.has_unresolved_staging_collision.return_value = unresolved
    if isinstance(terminalizable_ids, Exception):
        builder.get_terminalizable_staging_collision_file_ids.side_effect = terminalizable_ids
    else:
        builder.get_terminalizable_staging_collision_file_ids.return_value = terminalizable_ids

    assert observe_queue_collision("owned", builder) == expected
    builder.has_unresolved_staging_collision.assert_called_once_with("owned")
    builder.get_terminalizable_staging_collision_file_ids.assert_called_once_with()


def test_plan_queue_uses_captured_authority_in_route_order():
    facts = dict(already_active=True, already_dispatched=True, stop_boundary=True, retry_after_ambiguity=True,
                 remote_available=False, remote_transferable=False, is_dir=True, root_directory=False,
                 directory_ready=False)
    assert plan_queue(**facts) is QueueRoute.ALREADY_ACCEPTED
    facts.update(already_dispatched=False)
    assert plan_queue(**facts) is QueueRoute.REMOTE_MISSING
    facts.update(remote_available=True)
    assert plan_queue(**facts) is QueueRoute.REMOTE_EMPTY
    facts.update(remote_transferable=True)
    assert plan_queue(**facts) is QueueRoute.NEEDS_SCAN
    facts.update(directory_ready=True)
    assert plan_queue(**facts) is QueueRoute.NESTED_DIRECTORY
    facts.update(root_directory=True)
    assert plan_queue(**facts) is QueueRoute.COLLISION_PREFLIGHT


@pytest.mark.parametrize(("asynchronous", "returned", "expected"), [
    (True, True, QueueSubmission.ASYNC_SUBMITTED),
    (True, False, QueueSubmission.EXECUTOR_UNAVAILABLE),
    (False, None, QueueSubmission.INLINE_SUBMITTED),
    (False, False, QueueSubmission.INLINE_REJECTED),
    (True, LftpError("transport error"), QueueSubmission.ASYNC_ERROR),
    (False, RcloneTransferError("transport error"), QueueSubmission.INLINE_ERROR),
])
def test_invoke_queue_uses_only_the_selected_call(asynchronous, returned, expected):
    invoke = Mock(side_effect=returned) if isinstance(returned, Exception) else Mock(return_value=returned)
    error = "transport error" if isinstance(returned, Exception) else None
    assert invoke_queue(invoke, asynchronous=asynchronous) == (expected, error)
    invoke.assert_called_once_with()


@pytest.mark.parametrize(("parked_status", "stage_status", "reason"), [
    (QueueStagingAuthority.CHANGED, QueueStagingAuthority.CURRENT, "Folder Queue authority changed"),
    (QueueStagingAuthority.WORK_LOCK_BUSY, QueueStagingAuthority.CURRENT, "Folder Queue authority changed"),
    (QueueStagingAuthority.CURRENT, QueueStagingAuthority.CHANGED,
     "staging custody or controller authority changed; retry Queue"),
    (QueueStagingAuthority.CURRENT, QueueStagingAuthority.WORK_LOCK_BUSY, "Controller is busy"),
    (QueueStagingAuthority.CURRENT, QueueStagingAuthority.EXPIRED, "Controller is busy"),
    (QueueStagingAuthority.CURRENT, QueueStagingAuthority.CURRENT, None),
    (None, QueueStagingAuthority.CURRENT, None),
    (None, None, None),
])
def test_transport_refusal_keeps_parked_proof_before_stage(parked_status, stage_status, reason):
    parked_authority = Mock() if parked_status else None
    calls = Mock()
    calls.parked.return_value = parked_status
    calls.staged.return_value = stage_status

    receipt = queue_transport_refusal(parked_authority, calls.parked, calls.staged if stage_status else None)

    parked_failed = parked_status not in (None, QueueStagingAuthority.CURRENT)
    expected_order = (["parked"] if parked_status else []) + (["staged"] if stage_status and not parked_failed else [])
    assert [call[0] for call in calls.mock_calls] == expected_order
    if reason is None:
        assert receipt is None
    else:
        assert receipt.result is False
        assert receipt.command_prompt_timed_out is False
        assert receipt.staging_authority is (parked_status if parked_failed else stage_status)
        assert receipt.refusal == reason
