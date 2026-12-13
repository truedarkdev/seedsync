from unittest.mock import Mock

import pytest

from common.exclude_patterns import ExactPathExclusion
from controller.queue_admission import (
    QueueCollisionObservation, QueueRoute, QueueStagingAuthority, QueueSubmission, bind_queue_transport,
    invoke_queue, observe_queue_collision, plan_queue,
)
from controller.startup_resume import FileResumePermission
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
    (False, 0, QueueSubmission.INLINE_SUBMITTED),
    (False, False, QueueSubmission.INLINE_REJECTED),
    (True, LftpError("transport error"), QueueSubmission.ASYNC_ERROR),
    (False, RcloneTransferError("transport error"), QueueSubmission.INLINE_ERROR),
])
def test_invoke_queue_uses_only_the_selected_call(asynchronous, returned, expected):
    invoke = Mock(side_effect=returned) if isinstance(returned, Exception) else Mock(return_value=returned)
    error = "transport error" if isinstance(returned, Exception) else None
    assert invoke_queue(invoke, asynchronous=asynchronous) == (expected, error)
    invoke.assert_called_once_with()


def test_invoke_queue_preserves_unexpected_backend_errors():
    error = OSError("backend failed")
    invoke = Mock(side_effect=error)
    with pytest.raises(OSError) as raised:
        invoke_queue(invoke, asynchronous=False)
    assert raised.value is error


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
    calls = Mock()
    calls.parked.return_value = parked_status
    calls.staged.return_value = stage_status
    send = bind_queue_transport(
        calls.backend, "selected", True, "/remote", "/staging", "",
        asynchronous=True, source_identity=None, permission=FileResumePermission.NONE,
        check_parked=calls.parked if parked_status else None,
        check_staged=calls.staged if stage_status else None,
    )
    assert not calls.mock_calls

    receipt = send()
    parked_failed = parked_status not in (None, QueueStagingAuthority.CURRENT)
    expected_order = (["parked"] if parked_status else []) + (["staged"] if stage_status and not parked_failed else [])
    if reason is None:
        expected_order.append("backend.queue")
        assert receipt is calls.backend.queue.return_value
    else:
        assert receipt.result is False
        assert receipt.command_prompt_timed_out is False
        assert receipt.staging_authority is (parked_status if parked_failed else stage_status)
        assert receipt.refusal == reason
    assert [call[0] for call in calls.mock_calls] == expected_order


@pytest.mark.parametrize(("asynchronous", "is_dir", "permission", "identity", "options"), [
    (False, False, FileResumePermission.SOURCE_BOUND, (112, 7), {}),
    (True, True, FileResumePermission.NONE, None, {}),
    (True, False, FileResumePermission.NONE, None, {"allow_resume": False}),
    (True, False, FileResumePermission.SOURCE_BOUND, (112, 7), {"allow_resume": True, "expected_size": 112}),
    (True, False, FileResumePermission.LEGACY_GET, (112, 7),
     {"allow_resume": False, "expected_size": 112, "allow_legacy_get_resume": True}),
])
@pytest.mark.parametrize("exclusions", (None, "", []))
def test_transport_emits_only_applicable_backend_options(asynchronous, is_dir, permission, identity, options, exclusions):
    backend, recorder = Mock(), Mock()
    send = bind_queue_transport(
        backend, "selected", is_dir, None, "/staging", exclusions,
        asynchronous=asynchronous, source_identity=identity, permission=permission,
        trace_flow_id="flow", diagnostic_recorder=recorder,
    )

    assert send() is backend.queue.return_value
    if asynchronous:
        options = dict(options, trace_flow_id="flow", diagnostic_recorder=recorder)
    backend.queue.assert_called_once_with("selected", is_dir, remote_base_dir_path=None,
                                          local_base_dir_path="/staging", **options)


def test_transport_binds_exact_exclusions_but_checks_authority_at_send():
    backend = Mock()
    exclusions = ["*.tmp", ExactPathExclusion("nested/retained.bin")]
    expected = exclusions.copy()
    parked = Mock(return_value=QueueStagingAuthority.CURRENT)
    send = bind_queue_transport(
        backend, "selected", True, "/remote", "/staging", exclusions,
        asynchronous=True, source_identity=None, permission=FileResumePermission.NONE, check_parked=parked,
    )
    exclusions.clear()
    parked.return_value = QueueStagingAuthority.CHANGED

    assert send().staging_authority is QueueStagingAuthority.CHANGED
    backend.queue.assert_not_called()
    parked.return_value = QueueStagingAuthority.CURRENT
    send()
    backend.queue.assert_called_once_with("selected", True, remote_base_dir_path="/remote",
                                          local_base_dir_path="/staging", exclude_patterns=expected)
