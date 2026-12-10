from unittest.mock import Mock

import pytest

from controller.queue_admission import QueueStagingAuthority, QueueSubmission, invoke_queue, queue_transport_refusal
from lftp import LftpError
from transfer import RcloneTransferError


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
