from dataclasses import replace
from unittest.mock import Mock

import pytest

from common.exclude_patterns import ExactPathExclusion
from controller import queue_dispatch_registry
from controller.queue_admission import (
    QueueCollisionObservation, QueueOwnership, QueueRoute, QueueStagingAuthority, QueueSubmission,
    invoke_queue, observe_queue_collision,
)
from controller.queue_dispatch import QueueTransfer
from controller.queue_dispatch_registry import PendingQueueDispatch, QueueDispatchRegistry
from controller.startup_resume import FileResumePermission
from lftp import LftpError
from model import ModelFile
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
    ownership = QueueOwnership(already_active=True, already_dispatched=True, stop_boundary=True, retry_after_ambiguity=True)
    folder = ModelFile("folder", True)
    evidence = Mock(return_value=(False, False))
    assert ownership.plan(folder, evidence) == (QueueRoute.ALREADY_ACCEPTED, False)
    ownership = replace(ownership, already_dispatched=False)
    assert ownership.plan(folder, evidence) == (QueueRoute.REMOTE_MISSING, False)
    folder.remote_size = 0
    folder.remote_has_transferable_content = False
    assert ownership.plan(folder, evidence) == (QueueRoute.REMOTE_EMPTY, False)
    leaf = ModelFile("leaf", False)
    leaf.remote_size = 0
    leaf.remote_has_transferable_content = True
    assert ownership.plan(leaf, evidence) == (QueueRoute.COLLISION_PREFLIGHT, False)
    evidence.assert_not_called()

    folder.remote_has_transferable_content = True
    assert ownership.plan(folder, evidence) == (QueueRoute.NEEDS_SCAN, False)
    evidence.return_value = (True, True)
    assert ownership.plan(folder, evidence) == (QueueRoute.COLLISION_PREFLIGHT, True)
    ModelFile("container", True).add_child(folder)
    assert ownership.plan(folder, evidence) == (QueueRoute.NESTED_DIRECTORY, True)


def test_queue_ownership_separates_exact_attempt_age_startup_and_stop(monkeypatch):
    monkeypatch.setattr(queue_dispatch_registry, "monotonic", lambda: 10.0)
    selected = ModelFile("folder", True)
    selected.state = ModelFile.State.DOWNLOADING
    pending = PendingQueueDispatch(7.0, selected.full_path, selected.path_pair_id, True, 1)
    registry = QueueDispatchRegistry()
    registry.admit(selected.file_id, pending)
    active = registry.ownership(selected, (), recovering=False, stop_boundary=False,
                                pending_completion=False, pending_timeout=3)
    assert active == QueueOwnership(True, False, False, True)
    assert not active.starts_lifecycle(saved_folder_resume=False)
    assert registry.ownership(selected, (), recovering=False, stop_boundary=False,
                              pending_completion=True, pending_timeout=4) == QueueOwnership(False, True, False, False)
    assert registry.ownership(selected, (), recovering=True, stop_boundary=False,
                              pending_completion=False, pending_timeout=3) == QueueOwnership(True, True, False, False)
    registry.detach(selected.file_id)
    assert registry.ownership(selected, (), recovering=True, stop_boundary=True,
                              pending_completion=False, pending_timeout=3) == QueueOwnership(True, False, True, False)
    stopped = replace(active, stop_boundary=True)
    assert stopped.starts_lifecycle(saved_folder_resume=False)
    assert not stopped.starts_lifecycle(saved_folder_resume=True)


@pytest.mark.parametrize("route,reason,status,transport_reason", [
    (QueueRoute.REMOTE_MISSING, "remote_unavailable", 404, "remote_unavailable"),
    (QueueRoute.REMOTE_EMPTY, "remote_content_unavailable", 409, "remote_has_no_transferable_content"),
    (QueueRoute.NESTED_DIRECTORY, "directory_root_invalid", 409, None),
])
def test_queue_refusal_uses_existing_caller_status_and_transport_reason(route, reason, status, transport_reason):
    assert (route.refusal.reason, route.refusal.status, route.refusal.transport_reason) == (reason, status, transport_reason)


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
    transfer = QueueTransfer("selected", True, "/remote", "/staging", None, FileResumePermission.NONE, True)
    send = transfer.bind(
        calls.backend, "",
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
    transfer = QueueTransfer("selected", is_dir, None, "/staging", identity, permission, asynchronous)
    send = transfer.bind(backend, exclusions, trace_flow_id="flow", diagnostic_recorder=recorder)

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
    transfer = QueueTransfer("selected", True, "/remote", "/staging", None, FileResumePermission.NONE, True)
    send = transfer.bind(backend, exclusions, check_parked=parked)
    exclusions.clear()
    parked.return_value = QueueStagingAuthority.CHANGED

    assert send().staging_authority is QueueStagingAuthority.CHANGED
    backend.queue.assert_not_called()
    parked.return_value = QueueStagingAuthority.CURRENT
    send()
    backend.queue.assert_called_once_with("selected", True, remote_base_dir_path="/remote",
                                          local_base_dir_path="/staging", exclude_patterns=expected)
