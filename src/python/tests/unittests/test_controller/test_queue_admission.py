from dataclasses import replace
from unittest.mock import Mock

import pytest

from common.exclude_patterns import ExactPathExclusion
from controller import queue_dispatch_registry
from controller.command import Command
from controller.queue_admission import (
    QueueAdmission, QueueCollisionObservation, QueueOwnership, QueuePreflightHold, QueueRoute, QueueStagingAuthority, QueueSubmission,
    invoke_queue, observe_queue_collision,
)
from controller.queue_dispatch import QueueTransfer
from controller.queue_dispatch_registry import PendingQueueDispatch, QueueDispatchRegistry
from controller.queue_retry import DeferredQueueIntent, DeferredQueueOwner, DeferredQueueRetirement, DeferredQueueWaiter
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
    assert ownership.plan(folder, evidence) == (QueueRoute.ALREADY_ACCEPTED, None)
    ownership = replace(ownership, already_dispatched=False)
    assert ownership.plan(folder, evidence) == (QueueRoute.REMOTE_MISSING, None)
    folder.remote_size = 0
    folder.remote_has_transferable_content = False
    assert ownership.plan(folder, evidence) == (QueueRoute.REMOTE_EMPTY, None)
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


def test_queue_admission_coalesces_after_releasing_only_its_stop_boundary():
    file = ModelFile("same-name", True)
    file.path_pair_id = "one"
    peer_id = ModelFile.build_file_id(file.name, "two")
    pending = QueueDispatchRegistry()
    predecessor, peer = PendingQueueDispatch(0), PendingQueueDispatch(0)
    pending.admit(file.file_id, predecessor)
    pending.admit(peer_id, peer)
    original = Command(Command.Action.QUEUE, file.file_id, origin="auto_queue")
    request = Command(Command.Action.QUEUE, file.file_id)
    callback = Mock()
    request.add_callback(callback)
    intent = DeferredQueueIntent(original, file.file_id, file.path_pair_id)

    assert QueueAdmission.coalesce(request, file.file_id, intent, pending, stop_boundary=True) is DeferredQueueWaiter.ATTACH
    assert file.file_id not in pending and pending[peer_id] is peer
    assert original.origin == "manual" and original.callbacks == [callback]
    intent.reserve_failure_delivery()
    assert QueueAdmission.coalesce(request, file.file_id, intent, pending, stop_boundary=False) is DeferredQueueWaiter.ALREADY_REJECTED
    assert original.callbacks == [callback]


def test_stage_admission_checks_exact_current_route_before_querying_physical_collision():
    file = ModelFile("folder", True)
    file.remote_size, file.remote_has_transferable_content = 64, True
    intent = DeferredQueueIntent(Command(Command.Action.QUEUE, file.file_id), file.file_id, file.path_pair_id, Mock())
    active_comparison = Mock(return_value=False)
    read_directory = Mock(return_value=(True, True))
    read_collision = Mock(return_value=QueueCollisionObservation("absent", verified_file_id=file.file_id))
    ownership = QueueOwnership(False, False, False, False)

    selection = QueueAdmission.select(file, intent, ownership, saved_folder=False,
                                      read_directory=read_directory, read_collision=read_collision)
    assert selection.staging_owner is intent and selection.collision_intent is None
    assert selection.route_after_stage_check(active_comparison) is QueueRoute.COLLISION_PREFLIGHT
    active_comparison.assert_called_once_with()
    read_directory.assert_called_once_with()
    read_collision.assert_called_once_with()
    active_comparison.reset_mock()
    assert replace(selection, route=QueueRoute.ALREADY_ACCEPTED).route_after_stage_check(active_comparison) is QueueRoute.STAGING_CHANGED
    assert replace(selection, ownership=replace(ownership, stop_boundary=True)).route_after_stage_check(active_comparison) is QueueRoute.STAGING_CHANGED
    assert replace(selection, collision=QueueCollisionObservation()).route_after_stage_check(active_comparison) is QueueRoute.STAGING_CHANGED
    active_comparison.assert_not_called()


def test_queue_admission_defers_the_same_carrier_and_gives_new_stage_wait_the_ingress_deadline():
    folder, peer = ModelFile("same-name", True), ModelFile("same-name", True)
    folder.path_pair_id, peer.path_pair_id = "one", "two"
    original = Command(Command.Action.QUEUE, folder.file_id)
    queued_stage = Command(Command.Action.QUEUE, peer.file_id)
    queued_stage.queue_deadline_monotonic = 100.0
    owner = DeferredQueueOwner()

    initial = QueueAdmission.defer_scan(owner, original, folder, stopped=True)
    assert initial.phase == "initial_rescan" and initial.stop_marker_at_defer and not initial.rescan_requested
    assert QueueAdmission.defer_scan(owner, original, folder, initial) is initial
    wait = Mock()
    staged = QueueAdmission.defer_scan(owner, queued_stage, peer, stage_wait=wait, timeout=5.0)
    assert staged.rescan_requested and staged.staging_scan_wait is wait
    assert staged.initial_scan_deadline.hard_at == 100.0
    assert owner[folder.file_id] is initial and owner[peer.file_id] is staged


def test_collision_admission_retains_a_wait_and_retires_only_the_exact_failed_carrier():
    file = ModelFile("folder", True)
    command = Command(Command.Action.QUEUE, file.file_id)
    intent = DeferredQueueIntent(command, file.file_id, file.path_pair_id)
    collision = QueueCollisionObservation("present", unresolved=True, verified_file_id=file.file_id)
    admission = QueueAdmission(None, QueueOwnership(False, False, False, False), QueueRoute.COLLISION_PREFLIGHT, True, collision)
    owner, retire = DeferredQueueOwner(), Mock(return_value=DeferredQueueRetirement.RETIRED)

    def complete(outcome, caller=command, observed=None):
        return admission.complete_preflight((outcome, "test", intent, observed), caller, file.file_id, owner, None,
                                            claim_present=True, comparison_present=False, retire=retire)

    waiting = complete("deferred")
    assert isinstance(waiting, QueuePreflightHold) and waiting.outcome == "deferred"
    assert owner[file.file_id] is intent
    retire.assert_not_called()
    unrelated = Command(Command.Action.QUEUE, file.file_id)
    failure = complete("reject", caller=unrelated)
    assert failure.outcome == "rejected" and failure.details["intent_retired"] is False
    retire.assert_called_once_with(None, "test")
    failure = complete("reject")
    assert failure.details["intent_retired"] is True
    assert retire.call_args.args == (intent, "test")
    refreshed = QueueCollisionObservation("absent", verified_file_id=file.file_id)
    transport, resumed = complete("clear", observed=refreshed)
    assert transport.collision is refreshed and transport.local_root_proven and resumed is intent


def test_collision_admission_refuses_incomplete_unknown_or_unselected_clear_results():
    file = ModelFile("same-name", True)
    file.path_pair_id = "selected"
    peer_id = ModelFile.build_file_id(file.name, "peer")
    command = Command(Command.Action.QUEUE, file.file_id)
    intent = DeferredQueueIntent(command, file.file_id, file.path_pair_id)
    peer_intent = DeferredQueueIntent(command, peer_id, "peer")
    clear = QueueCollisionObservation("absent", verified_file_id=file.file_id)
    admission = QueueAdmission(None, QueueOwnership(False, False, False, False), QueueRoute.COLLISION_PREFLIGHT, True, clear)
    owner = DeferredQueueOwner((intent,))
    for receipt in (
            ("clear", "partial"), ("deferred", "missing_intent", None, clear), ("advance", "invalid", intent, clear),
            ("clear", "missing", intent, None), ("clear", "other_pair", intent, clear._replace(verified_file_id=peer_id)),
            ("clear", "unresolved", intent, clear._replace(state="present", unresolved=True)),
            ("clear", "wrong_intent", peer_intent, clear), ("deferred", "wrong_intent", peer_intent, clear),
    ):
        retire = Mock(return_value=DeferredQueueRetirement.BLOCKED)
        result = admission.complete_preflight(receipt, command, file.file_id, owner, None,
                                              claim_present=False, comparison_present=False, retire=retire)
        assert isinstance(result, QueuePreflightHold)
        assert (result.outcome, result.reason) == ("rejected", "collision_authority_unknown")
        retire.assert_called_once_with(intent, "collision_authority_unknown")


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
