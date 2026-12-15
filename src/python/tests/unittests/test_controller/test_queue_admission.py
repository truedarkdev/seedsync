from dataclasses import replace
from datetime import datetime
from unittest.mock import Mock

import pytest

from common.exclude_patterns import ExactPathExclusion
from common.path_pair import PathPair
from controller import queue_dispatch_registry
from controller.command import Command
from controller.queue_admission import (
    QueueCollisionObservation, QueueOwnership, QueueRoute, QueueStagingAuthority, QueueStagingPlan, QueueSubmission,
    invoke_queue, observe_queue_collision,
)
from controller.queue_command import AdmittedQueueLaunch, QueueCommand, QueueDirectoryEvidence, QueueStageEvidence, QueueTarget
from controller.queue_dispatch import QueueTransfer
from controller.queue_dispatch_registry import PendingQueueDispatch, QueueDispatchRegistry
from controller.queue_retry import (
    DeferredQueueIntent, DeferredQueueOwner, DeferredQueueRetirement, DeferredQueueWaiter, StagingQueueScanWait,
)
from controller.queue_staging import QueueStagingLeaf
from controller.startup_resume import FileResumePermission
from lftp import LftpError
from model import ModelFile
from system import SystemFile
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


def _queue_authority(file):
    return {
        "builder": Mock(),
        "directory": QueueDirectoryEvidence(Mock(return_value=True), Mock(), Mock(), Mock(return_value=True), Mock()),
        "stage": QueueStageEvidence(Mock(return_value=QueueTarget(file.name, None, None, False, False, False)), Mock(), Mock()),
        "intent": None,
        "stopped": False,
        "stopped_before": False,
        "saved": None,
        "ownership": Mock(return_value=QueueOwnership(False, False, False, False)),
        "collisions": Mock(claim=None, comparison=None, active_at=Mock(return_value=False)),
        "preflight": Mock(return_value=("clear", "test", None, QueueCollisionObservation("absent", verified_file_id=file.file_id))),
        "resolve_paths": Mock(),
        "retire": Mock(return_value=DeferredQueueRetirement.RETIRED),
    }


def test_queue_command_coalesces_after_releasing_only_its_stop_boundary():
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
    turn = QueueCommand(request, file, DeferredQueueOwner((intent,)), pending, Mock())
    authority = _queue_authority(file)

    assert turn.admit(**dict(authority, intent=intent, stopped_before=True)) is DeferredQueueWaiter.ATTACH
    assert file.file_id not in pending and pending[peer_id] is peer
    assert original.origin == "manual" and original.callbacks == [callback]
    intent.reserve_failure_delivery()
    assert turn.admit(**dict(authority, intent=intent)) is DeferredQueueWaiter.ALREADY_REJECTED
    assert original.callbacks == [callback]
    authority["ownership"].assert_not_called()
    authority["preflight"].assert_not_called()
    authority["stage"].target.assert_not_called()


def test_stage_admission_checks_exact_current_route_before_querying_physical_collision():
    file = ModelFile("folder", True)
    file.path_pair_id = "selected"
    file.remote_size, file.remote_has_transferable_content = 64, True
    command = Command(Command.Action.QUEUE, file.file_id)
    leaf = QueueStagingLeaf("placed.bin", 64, 1, 1, datetime(2026, 1, 1))
    plan = QueueStagingPlan(SystemFile("folder", 64, True), (leaf,), "current")
    wait = StagingQueueScanWait(plan, ("/remote", "/final", "/stage"), (), ("local", 1))
    intent = DeferredQueueIntent(command, file.file_id, file.path_pair_id, wait)
    turn = QueueCommand(command, file, DeferredQueueOwner((intent,)), QueueDispatchRegistry(), Mock())
    authority = _queue_authority(file)
    builder = authority["builder"]
    builder.has_unresolved_staging_collision.return_value = False
    builder.get_terminalizable_staging_collision_file_ids.return_value = set()
    pair = PathPair(id="selected", name="Selected", local_path="/final", remote_path="/remote", enabled=True)
    stage = QueueStageEvidence(
        Mock(return_value=QueueTarget(file.name, pair, "/stage", False, True, True)), Mock(return_value=plan), Mock(),
    )

    selection = turn.admit(**dict(authority, intent=intent, stage=stage))
    assert isinstance(selection, AdmittedQueueLaunch) and selection.staging is plan
    selected_source = Mock()
    _, dispatch, exclusions = selection.prepare(5, None, FileResumePermission.NONE, None, "*.tmp", selected_source)
    assert dispatch.queue_guard.plan is plan and dispatch.queue_guard.command is command
    assert dispatch.queue_guard.refresh_generation == 5 and dispatch.operation_sequence == selection.operation_sequence == 1
    assert dispatch.final_folder.source is plan.source and dispatch.final_folder.fingerprint == "current"
    assert exclusions == ["*.tmp", ExactPathExclusion(leaf.relative_path)]
    selected_source.assert_not_called()
    authority["collisions"].active_at.assert_called_once_with(file.full_path, file.path_pair_id, authority["resolve_paths"])
    authority["directory"].current.assert_called_once_with()
    builder.has_unresolved_staging_collision.assert_called_once_with(file.file_id)
    authority["preflight"].assert_called_once_with(None, QueueCollisionObservation("absent", verified_file_id=file.file_id))
    authority["collisions"].active_at.reset_mock()
    authority["ownership"].return_value = QueueOwnership(False, True, False, False)
    turn = QueueCommand(command, file, turn.intents, turn.dispatches, turn.trace)
    assert turn.admit(**dict(authority, intent=intent, stage=stage)) is None
    authority["ownership"].return_value = QueueOwnership(False, False, True, False)
    assert turn.admit(**dict(authority, intent=intent, stage=stage, stopped=True)) is None
    builder.has_unresolved_staging_collision.side_effect = OSError
    authority["ownership"].return_value = QueueOwnership(False, False, False, False)
    assert turn.admit(**dict(authority, intent=intent, stage=stage)) is None
    authority["retire"].assert_called_with(intent, "staging_ownership_changed", reply=True)
    authority["collisions"].active_at.assert_not_called()


def test_queue_command_honors_a_stop_seen_after_preflight_before_reusing_stage():
    file = ModelFile("folder", True)
    file.path_pair_id, file.remote_size, file.remote_has_transferable_content = "selected", 64, True
    command = Command(Command.Action.QUEUE, file.file_id)
    plan = QueueStagingPlan(SystemFile("folder", 64, True), (), "current")
    wait = StagingQueueScanWait(plan, ("/remote", "/final", "/stage"), (), ("local", 1))
    intent = DeferredQueueIntent(command, file.file_id, file.path_pair_id, wait)
    turn = QueueCommand(command, file, DeferredQueueOwner((intent,)), QueueDispatchRegistry(), Mock())
    authority = _queue_authority(file)
    authority["builder"].has_unresolved_staging_collision.return_value = False
    authority["builder"].get_terminalizable_staging_collision_file_ids.return_value = set()
    pair = PathPair(id="selected", name="Selected", local_path="/final", remote_path="/remote", enabled=True)
    stage = QueueStageEvidence(Mock(return_value=QueueTarget(file.name, pair, "/stage", True, True, True)), Mock(), Mock())

    outcome = turn.admit(**dict(authority, intent=intent, stage=stage))
    assert (outcome.reason, outcome.status) == ("staging_plan_unavailable", 409)
    authority["preflight"].assert_called_once()
    stage.inspect.assert_not_called()
    authority["retire"].assert_called_once_with(intent, "staging_plan_unavailable")


def test_queue_command_parks_then_joins_the_same_initial_scan_without_a_second_probe():
    folder = ModelFile("selected", True)
    folder.remote_size, folder.remote_has_transferable_content = 64, True
    command = Command(Command.Action.QUEUE, folder.file_id)
    owner = DeferredQueueOwner()
    turn = QueueCommand(command, folder, owner, QueueDispatchRegistry(), Mock())
    authority = _queue_authority(folder)
    directory = authority["directory"]
    directory.current.return_value = directory.reconciled.return_value = directory.missing.return_value = False

    assert turn.admit(**authority) is None
    intent = owner[folder.file_id]
    assert intent.command is command and intent.phase == "initial_rescan"
    duplicate = QueueCommand(Command(Command.Action.QUEUE, folder.file_id), folder, owner, turn.dispatches, turn.trace)
    assert duplicate.admit(**dict(authority, intent=intent)) is DeferredQueueWaiter.ATTACH
    directory.request.assert_called_once_with(intent)
    directory.missing.assert_called_once_with()
    authority["preflight"].assert_not_called()
    authority["stage"].target.assert_not_called()


def test_queue_owner_parks_the_same_carrier_and_gives_new_stage_wait_the_ingress_deadline():
    folder, peer = ModelFile("same-name", True), ModelFile("same-name", True)
    folder.path_pair_id, peer.path_pair_id = "one", "two"
    original = Command(Command.Action.QUEUE, folder.file_id)
    queued_stage = Command(Command.Action.QUEUE, peer.file_id)
    queued_stage.queue_deadline_monotonic = 100.0
    owner = DeferredQueueOwner()

    initial = owner.park_scan(original, folder, stopped=True)
    assert initial.phase == "initial_rescan" and initial.stop_marker_at_defer and not initial.rescan_requested
    assert owner.park_scan(original, folder, initial) is initial
    wait = Mock()
    staged = owner.park_scan(queued_stage, peer, stage_wait=wait, timeout=5.0)
    assert staged.rescan_requested and staged.staging_scan_wait is wait
    assert staged.initial_scan_deadline.hard_at == 100.0
    assert owner[folder.file_id] is initial and owner[peer.file_id] is staged


def test_collision_admission_retains_a_wait_and_retires_only_the_exact_failed_carrier():
    file = ModelFile("folder", True)
    file.remote_size, file.remote_has_transferable_content = 64, True
    command = Command(Command.Action.QUEUE, file.file_id)
    intent = DeferredQueueIntent(command, file.file_id, file.path_pair_id)
    owner, trace = DeferredQueueOwner(), Mock()
    turn = QueueCommand(command, file, owner, QueueDispatchRegistry(), trace)
    authority = _queue_authority(file)
    retire = authority["retire"]
    authority["preflight"].return_value = ("deferred", "test", intent, None)
    assert turn.admit(**authority) is None
    assert trace.decision.call_args.args[2:] == ("deferred", "test")
    assert owner[file.file_id] is intent
    retire.assert_not_called()

    # Settlement may find a replacement owner after the physical preflight.
    replacement = DeferredQueueIntent(Command(Command.Action.QUEUE, file.file_id), file.file_id, file.path_pair_id)
    def replace_before_refusal(_intent, _collision):
        owner.retain(replacement)
        return "reject", "test", intent, None

    result = turn.admit(**dict(authority, intent=intent, preflight=replace_before_refusal))
    assert result.status == 409 and trace.decision.call_args.kwargs["intent_retired"] is False
    retire.assert_called_once_with(None, "test")
    assert owner[file.file_id] is replacement

    owner.retain(intent)
    authority["preflight"].return_value = ("reject", "test", intent, None)
    assert turn.admit(**dict(authority, intent=intent)).status == 409
    assert trace.decision.call_args.kwargs["intent_retired"] is True
    assert retire.call_args.args == (intent, "test")
    refreshed = QueueCollisionObservation("absent", verified_file_id=file.file_id)
    authority["preflight"].return_value = ("clear", "test", intent, refreshed)
    admitted = turn.admit(**dict(authority, intent=intent))
    assert admitted.transport.collision is refreshed and admitted.transport.local_root_proven
    authority["stage"].target.assert_called_once_with(intent)


def test_collision_admission_refuses_incomplete_unknown_or_unselected_clear_results():
    file = ModelFile("same-name", True)
    file.path_pair_id = "selected"
    file.remote_size, file.remote_has_transferable_content = 64, True
    peer_id = ModelFile.build_file_id(file.name, "peer")
    command = Command(Command.Action.QUEUE, file.file_id)
    intent = DeferredQueueIntent(command, file.file_id, file.path_pair_id)
    peer_intent = DeferredQueueIntent(command, peer_id, "peer")
    other_command = DeferredQueueIntent(Command(Command.Action.QUEUE, file.file_id), file.file_id, file.path_pair_id)
    clear = QueueCollisionObservation("absent", verified_file_id=file.file_id)
    owner = DeferredQueueOwner((intent,))
    turn = QueueCommand(command, file, owner, QueueDispatchRegistry(), Mock())
    authority = _queue_authority(file)
    for receipt in (
            ("clear", "partial"), ("deferred", "missing_intent", None, clear), ("advance", "invalid", intent, clear),
            ("clear", "missing", intent, None), ("clear", "other_pair", intent, clear._replace(verified_file_id=peer_id)),
            ("clear", "unresolved", intent, clear._replace(state="present", unresolved=True)),
            ("clear", "wrong_intent", peer_intent, clear), ("deferred", "wrong_intent", peer_intent, clear),
            ("clear", "wrong_command", other_command, clear), ("deferred", "wrong_command", other_command, clear),
    ):
        authority["preflight"].return_value = receipt
        retire = Mock(return_value=DeferredQueueRetirement.BLOCKED)
        result = turn.admit(**dict(authority, intent=intent, retire=retire))
        assert (result.status, result.reason) == (409, "collision_authority_unknown")
        retire.assert_called_once_with(intent, "collision_authority_unknown")
    authority["stage"].target.assert_not_called()


@pytest.mark.parametrize("outcome", ("clear", "deferred"))
@pytest.mark.parametrize("change", ("stop", "new_command", "same_command"))
def test_collision_admission_cannot_publish_after_its_preflight_owner_changes(outcome, change):
    file = ModelFile("folder", True)
    file.path_pair_id = "selected"
    file.remote_size, file.remote_has_transferable_content = 64, True
    command = Command(Command.Action.QUEUE, file.file_id)
    original = DeferredQueueIntent(command, file.file_id, file.path_pair_id)
    replacement_command = Command(Command.Action.QUEUE, file.file_id) if change == "new_command" else command
    replacement = DeferredQueueIntent(replacement_command, file.file_id, file.path_pair_id)
    owner = DeferredQueueOwner((original,))
    turn = QueueCommand(command, file, owner, QueueDispatchRegistry(), Mock())
    authority = _queue_authority(file)
    clear = QueueCollisionObservation("absent", verified_file_id=file.file_id)

    def preflight(carrier, _observation):
        assert carrier is original
        if change == "stop":
            original.begin_retirement("stopped")
        else:
            owner.retain(replacement)
        return outcome, "test", original, clear

    result = turn.admit(**dict(authority, intent=original, preflight=preflight))
    if change == "new_command":
        assert result.status == 409
        authority["retire"].assert_called_once_with(None, "collision_authority_unknown")
    else:
        assert result is None
        authority["retire"].assert_not_called()
    assert owner[file.file_id] is (original if change == "stop" else replacement)
    authority["stage"].target.assert_not_called()


@pytest.mark.parametrize("changed", ("selected", "peer"))
def test_queue_reserves_only_the_revision_it_planned(changed):
    file = ModelFile("same-name", False)
    file.path_pair_id, file.remote_size, file.remote_has_transferable_content = "selected", 64, True
    peer_id = ModelFile.build_file_id(file.name, "peer")
    pending = QueueDispatchRegistry()
    command = Command(Command.Action.QUEUE, file.file_id)
    turn = QueueCommand(command, file, DeferredQueueOwner(), pending, Mock())
    authority = _queue_authority(file)
    clear = QueueCollisionObservation("absent", verified_file_id=file.file_id)

    def preflight(*_args):
        target = file.file_id if changed == "selected" else peer_id
        pending.admit(target, PendingQueueDispatch(0, operation_sequence=pending.next_sequence(target)))
        return "clear", "test", None, clear

    result = turn.admit(**dict(authority, preflight=preflight))
    if changed == "selected":
        assert result.status == 409
        assert pending.sequence(file.file_id) == pending[file.file_id].operation_sequence == 1
    else:
        assert result.operation_sequence == 1
        assert pending[peer_id].operation_sequence == 1


def test_queue_plan_preserves_the_terminal_reply_of_its_late_carrier():
    file = ModelFile("folder", True)
    file.remote_size, file.remote_has_transferable_content = 64, True
    command = Command(Command.Action.QUEUE, file.file_id)
    pending = QueueDispatchRegistry()
    carrier = DeferredQueueIntent(command, file.file_id, file.path_pair_id)
    turn = QueueCommand(command, file, DeferredQueueOwner(), pending, Mock())
    authority = _queue_authority(file)
    clear = QueueCollisionObservation("absent", verified_file_id=file.file_id)
    authority["preflight"].return_value = ("clear", "test", carrier, clear)
    target = authority["stage"].target.return_value

    def interrupt(*_args):
        assert carrier.reserve_failure_delivery()
        pending.next_sequence(file.file_id)
        return target

    authority["stage"].target.side_effect = interrupt
    assert turn.admit(**authority) is None
    assert pending.sequence(file.file_id) == 1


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


@pytest.mark.parametrize(("status", "authority_refusal", "reason"), [
    (QueueStagingAuthority.CHANGED, "Folder Queue authority changed", "Folder Queue authority changed"),
    (QueueStagingAuthority.WORK_LOCK_BUSY, "Folder Queue authority changed", "Folder Queue authority changed"),
    (QueueStagingAuthority.CHANGED, None, "staging custody or controller authority changed; retry Queue"),
    (QueueStagingAuthority.WORK_LOCK_BUSY, None, "Controller is busy"),
    (QueueStagingAuthority.EXPIRED, None, "Controller is busy"),
    (QueueStagingAuthority.CURRENT, "Folder Queue authority changed", None),
    (QueueStagingAuthority.CURRENT, None, None),
    (None, None, None),
])
def test_transport_uses_one_selected_authority_before_the_backend(status, authority_refusal, reason):
    calls = Mock()
    calls.authority.return_value = status
    transfer = QueueTransfer("selected", True, "/remote", "/staging", None, FileResumePermission.NONE, True)
    send = transfer.bind(
        calls.backend, "", check_authority=calls.authority if status else None, authority_refusal=authority_refusal,
    )
    assert not calls.mock_calls

    receipt = send()
    expected_order = ["authority"] if status else []
    if reason is None:
        expected_order.append("backend.queue")
        assert receipt is calls.backend.queue.return_value
    else:
        assert receipt.result is False
        assert receipt.command_prompt_timed_out is False
        assert receipt.staging_authority is status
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
    send = transfer.bind(backend, exclusions, check_authority=parked)
    exclusions.clear()
    parked.return_value = QueueStagingAuthority.CHANGED

    assert send().staging_authority is QueueStagingAuthority.CHANGED
    backend.queue.assert_not_called()
    parked.return_value = QueueStagingAuthority.CURRENT
    send()
    backend.queue.assert_called_once_with("selected", True, remote_base_dir_path="/remote",
                                          local_base_dir_path="/staging", exclude_patterns=expected)
