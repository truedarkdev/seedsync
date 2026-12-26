from dataclasses import replace
from datetime import datetime
from functools import partial
from unittest.mock import Mock, patch

import pytest

from common.exclude_patterns import ExactPathExclusion
from controller.command import Command
from controller.controller_persist import ControllerPersist, FolderIntentWrite
from controller.final_leaf_inventory import FinalLeafInventory
from controller.folder_write_lifecycle import FolderWriteResult
from controller.queue_admission import (
    QueueCollisionObservation, QueuePublication, QueueStageRoute, QueueStagingPlan, QueueSubmission, QueueTransportAdmission,
    StagingQueueGuard, invoke_queue, plan_queue_staging,
)
from controller.queue_dispatch import submit_queue
from controller.queue_dispatch import FOLDER_QUEUE_SUPERSEDED, FOLDER_WRITE_FAILED, QueueLaunch, QueueReservation, QueueTransfer
from controller.queue_dispatch_registry import PendingQueueDispatch, QueueDispatchRegistry
from controller.queue_retry import DeferredQueueIntent, DeferredQueueOwner, JoinedQueueHandoff, StagingQueueScanWait
from controller.queue_staging import QueueStagingLeaf
from controller.startup_resume import (
    FileResumePermission, FolderStageProof, SavedFolderProof, SavedFolderProofWait, SavedFolderReadResult, SavedFolderRequest, SavedFolderSource,
    read_saved_folder_proof,
)
from model import ModelFile
from system import SystemFile


def _launch(registry, *, invoke, asynchronous=False):
    file = ModelFile("folder", True)
    file.path_pair_id = "pair-a"
    command = Command(Command.Action.QUEUE, file.file_id)
    dispatch = PendingQueueDispatch(0.0, operation_sequence=registry.next_sequence(file.file_id))
    admission = QueueTransportAdmission(None, True, False, QueueCollisionObservation())
    transfer = QueueTransfer(file.name, file.is_dir, None, None, None, FileResumePermission.NONE, asynchronous)
    return QueueLaunch(command, file, dispatch, partial(invoke_queue, invoke, asynchronous=asynchronous),
                       transfer, False, admission, [])


def _submit_without_failure(launch, pending, local_source):
    unexpected = Mock(side_effect=AssertionError("Unexpected launch failure settlement"))
    return launch.submit(pending, local_source, rollback=unexpected, retire=unexpected)


def test_staging_wait_requires_the_same_admitted_inventory_and_retains_its_original_deadline():
    source = SystemFile("folder", 8, True)
    selected = (QueueStagingLeaf("leaf.bin", 8, 1, 1, datetime(2026, 1, 1)),)
    ready = QueueStagingPlan(source, selected, "admitted-inventory")
    previous = StagingQueueScanWait(ready, ("/remote", "/final", "/stage"), (), ("scan", 1))
    command = Command(Command.Action.QUEUE, "folder")
    file = ModelFile("folder", True)
    intent = DeferredQueueIntent(command, "folder", "pair", previous)
    read = Mock(return_value=replace(previous, scan_floor=("scan", 2)))
    assert plan_queue_staging(intent, command, file, native_pair=True, stopped=False, read=read) is None
    read.assert_called_once_with(True)
    assert intent.staging_scan_wait is previous

    replacement = SystemFile("folder", 8, True)
    equivalent = ready._replace(source=replacement)
    for candidate in (ready, equivalent):
        assert plan_queue_staging(intent, command, file, native_pair=True, stopped=False, read=Mock(return_value=candidate)) is candidate
    for candidate in (equivalent._replace(fingerprint=None), equivalent._replace(fingerprint="changed"),
                      ready._replace(leaves=()), QueueStageRoute.UNGUARDED):
        assert plan_queue_staging(intent, command, file, native_pair=True, stopped=False, read=Mock(return_value=candidate)) is QueueStageRoute.REFUSED
    read.reset_mock()
    assert plan_queue_staging(intent, command, file, native_pair=False, stopped=False, read=read) is QueueStageRoute.REFUSED
    assert plan_queue_staging(None, command, file, native_pair=True, stopped=True, read=read) is QueueStageRoute.UNGUARDED
    read.assert_not_called()


def test_queue_reservation_stays_inside_fence_and_a_stale_parked_launch_cannot_submit():
    pending = QueueDispatchRegistry()
    invoke = Mock(return_value=True)
    launch = _launch(pending, invoke=invoke)
    local_source = Mock()
    file_id = launch.file.file_id
    assert _submit_without_failure(launch, pending, local_source) is None

    def reserve_under_fence(reserve):
        assert file_id not in pending
        assert reserve()
        assert pending.owns(file_id, launch.dispatch)
        return True

    assert not pending.reserve(file_id, launch.dispatch, fence=lambda _: False)
    assert pending.reserve(file_id, launch.dispatch, fence=reserve_under_fence)
    assert pending.retire(file_id, launch.dispatch)
    assert file_id not in pending
    assert pending.reserve(file_id, launch.dispatch, resumed_at=10.0)
    assert launch.dispatch.accepted_at_monotonic == 10.0
    assert _submit_without_failure(launch, pending, local_source).submission is QueueSubmission.INLINE_SUBMITTED
    assert _submit_without_failure(launch, pending, local_source) is None

    replacement = _launch(pending, invoke=Mock())
    assert pending.reserve(file_id, replacement.dispatch)
    assert not pending.reserve(file_id, launch.dispatch, resumed_at=20.0)
    assert launch.dispatch.accepted_at_monotonic == 10.0
    assert _submit_without_failure(launch, pending, local_source) is None
    invoke.assert_called_once_with()
    local_source.assert_not_called()
    assert pending[file_id] is replacement.dispatch


def test_queue_reservation_rechecks_revision_inside_the_fence():
    pending = QueueDispatchRegistry()
    launch = _launch(pending, invoke=Mock())
    file_id = launch.file.file_id
    replacement = None

    def reserve_after_replacement(reserve):
        nonlocal replacement
        replacement = _launch(pending, invoke=Mock())
        assert pending.reserve(file_id, replacement.dispatch)
        assert not reserve()
        return True

    assert not pending.reserve(file_id, launch.dispatch, fence=reserve_after_replacement)
    assert pending[file_id] is replacement.dispatch


@pytest.mark.parametrize("written", [True, False])
def test_parked_queue_resume_binds_only_its_current_durable_receipt(tmp_path, written):
    pending = QueueDispatchRegistry()
    launch = _launch(pending, invoke=Mock(return_value=True))
    file_id = launch.file.file_id
    previous = ("prior-source", "prior-root")
    stage, final = tmp_path / "stage", tmp_path / "final"
    stage.mkdir()
    final.mkdir()
    source = SavedFolderSource(file_id, launch.file.name, SystemFile("folder", 8, True), "/remote",
                               str(stage), str(final), ("sftp", False), "", False)
    assert launch.reserve(pending, DeferredQueueOwner(), None, None) is QueueReservation.RESERVED
    unexpected_write = Mock()
    with patch.object(SavedFolderSource, "identity_for_current_roots", autospec=True) as inspect_roots:
        assert not launch.defer_for_restart(pending, replace(source, file_id="peer"), "current-source", previous,
                                            unexpected_write, durable=True)
    inspect_roots.assert_not_called()
    unexpected_write.assert_not_called()
    scheduled = []

    def schedule(edit, current):
        assert pending.owns(file_id, launch.dispatch) and current()
        scheduled.append(edit)
        return True

    assert launch.defer_for_restart(pending, source, "current-source", previous, schedule, durable=True)
    receipt, = scheduled
    join = FolderWriteResult.JOINED
    for wrong in (FolderIntentWrite("peer", receipt.identity), FolderIntentWrite(file_id, previous), replace(receipt), None):
        assert launch.settle_restart_write(pending, join, wrong, previous) == FOLDER_QUEUE_SUPERSEDED
        assert not launch.owns_restart_edit(wrong)
    assert launch.settle_restart_write(pending, FolderWriteResult.FAILED, None, previous) == FOLDER_WRITE_FAILED
    assert file_id not in pending
    expected_write = (receipt, previous) if written else None
    outcome = join if written else FolderWriteResult.UNWRITTEN
    assert launch.settle_restart_write(pending, outcome, receipt if written else None, previous) is None
    assert launch.dispatch.joined_folder_write == expected_write
    assert launch.dispatch.folder_resume_intent == (receipt.identity if written else None)
    assert pending[file_id] is launch.dispatch
    assert _submit_without_failure(launch, pending, Mock()).submission is QueueSubmission.INLINE_SUBMITTED
    assert launch.settle_restart_write(pending, join, receipt, None) == FOLDER_QUEUE_SUPERSEDED

    replacement = _launch(pending, invoke=Mock())
    assert pending.reserve(file_id, replacement.dispatch)
    assert launch.settle_restart_write(pending, join, receipt, None) == FOLDER_QUEUE_SUPERSEDED
    assert launch.dispatch.joined_folder_write == expected_write
    assert pending[file_id] is replacement.dispatch


def test_declined_launch_distinguishes_local_requeue_joined_wait_and_terminal_reply():
    pending = QueueDispatchRegistry()
    send = Mock()
    launch = _launch(pending, invoke=send)
    intent = DeferredQueueIntent(launch.command, launch.file.file_id, launch.file.path_pair_id)
    owner = DeferredQueueOwner((intent,))
    joined = JoinedQueueHandoff(intent, False)
    decline = Mock(return_value=False)
    assert launch.reserve(pending, owner, None, decline) is QueueReservation.RETRY_LOCAL
    assert launch.reserve(pending, owner, joined, decline) is QueueReservation.WAIT_JOINED
    assert owner.discard(intent)
    assert launch.reserve(pending, owner, joined, decline) is QueueReservation.REFUSED
    assert intent.reserve_failure_delivery()
    assert launch.reserve(pending, owner, joined, decline) is QueueReservation.ALREADY_REPLIED
    assert not pending
    send.assert_not_called()


@pytest.mark.parametrize("raises", [False, True])
def test_declined_queue_fence_releases_only_its_provisional_dispatch(raises):
    pending = QueueDispatchRegistry()
    send = Mock()
    launch = _launch(pending, invoke=send)
    file_id = launch.file.file_id

    def decline(reserve):
        assert reserve()
        assert pending.owns(file_id, launch.dispatch)
        if raises:
            raise RuntimeError("queue authority unavailable")
        return False

    if raises:
        with pytest.raises(RuntimeError, match="queue authority unavailable"):
            pending.reserve(file_id, launch.dispatch, fence=decline)
    else:
        assert not pending.reserve(file_id, launch.dispatch, fence=decline)
    assert file_id not in pending
    assert _submit_without_failure(launch, pending, Mock()) is None
    send.assert_not_called()


def test_declined_queue_fence_preserves_a_replacement_dispatch():
    pending = QueueDispatchRegistry()
    send = Mock()
    launch = _launch(pending, invoke=send)
    file_id = launch.file.file_id

    def replace_before_refusal(reserve):
        assert reserve()
        replacement = _launch(pending, invoke=Mock())
        assert pending.reserve(file_id, replacement.dispatch)
        return False

    assert not pending.reserve(file_id, launch.dispatch, fence=replace_before_refusal)
    assert pending[file_id] is not launch.dispatch
    send.assert_not_called()


def test_declined_queue_fence_restores_the_displaced_predecessor():
    pending = QueueDispatchRegistry()
    predecessor = _launch(pending, invoke=Mock())
    file_id = predecessor.file.file_id
    assert pending.reserve(file_id, predecessor.dispatch)
    launch = _launch(pending, invoke=Mock())

    def decline(reserve):
        assert reserve()
        assert pending[file_id] is launch.dispatch
        return False

    assert not pending.reserve(file_id, launch.dispatch, fence=decline)
    assert pending[file_id] is predecessor.dispatch
    assert pending.can_reserve(file_id, launch.dispatch)


@pytest.mark.parametrize("outcome", [True, False, "error"])
def test_queue_fence_cannot_leave_or_restore_a_provisional_row_after_sequence_advance(outcome):
    pending = QueueDispatchRegistry()
    file_id = "folder"
    predecessor = PendingQueueDispatch(0.0, operation_sequence=pending.next_sequence(file_id))
    assert pending.reserve(file_id, predecessor)
    dispatch = PendingQueueDispatch(0.0, operation_sequence=pending.next_sequence(file_id))

    def fence(install):
        assert install()
        newer_sequence = pending.next_sequence(file_id)
        assert newer_sequence != dispatch.operation_sequence
        assert not install()
        if outcome == "error":
            raise RuntimeError("queue authority expired")
        return outcome

    if outcome == "error":
        with pytest.raises(RuntimeError, match="queue authority expired"):
            pending.reserve(file_id, dispatch, fence=fence)
    else:
        assert not pending.reserve(file_id, dispatch, fence=fence)
    assert file_id not in pending
    assert not pending.begin_submission(file_id, dispatch)


def test_queue_fence_does_not_remove_an_already_installed_dispatch():
    pending = QueueDispatchRegistry()
    file_id = "folder"
    dispatch = PendingQueueDispatch(0.0, operation_sequence=pending.next_sequence(file_id))
    assert pending.reserve(file_id, dispatch)

    def decline(install):
        assert install()
        return False

    assert not pending.reserve(file_id, dispatch, fence=decline)
    assert not pending.reserve(file_id, dispatch, fence=lambda _: True)
    assert pending.owns(file_id, dispatch)


def test_saved_folder_queue_reads_only_after_current_scan_and_source_agree():
    source = SavedFolderSource("folder", "folder", SystemFile("folder", 8, True), "/remote", "/stage", "/final", (), "", False)
    request = SavedFolderRequest(source, "pair", ("digest", "binding"), ("local",), 1, 0)
    proof = SavedFolderProof(request, (), FolderStageProof((), (("leaf", 5),)))
    completed = SavedFolderReadResult(request, proof)
    waiting = replace(request, scans=None)
    changed = replace(request, saved_identity=("changed", "binding"))

    with patch.object(SavedFolderRequest, "read", autospec=True, return_value=proof) as read:
        assert read_saved_folder_proof(None, completed, asynchronous=True) is None
        assert read_saved_folder_proof(waiting, completed, asynchronous=True) is SavedFolderProofWait.REFRESH
        assert read_saved_folder_proof(replace(changed, scans=None), completed, asynchronous=True) is None
        assert read_saved_folder_proof(request, None, asynchronous=True) is SavedFolderProofWait.READ
        assert read_saved_folder_proof(request, completed, asynchronous=True) == proof
        assert read_saved_folder_proof(changed, completed, asynchronous=True) is None
        bad_read = SavedFolderReadResult(request, OSError("read unavailable"))
        assert read_saved_folder_proof(request, bad_read, asynchronous=True) is SavedFolderProofWait.REFRESH
        read.assert_not_called()
        assert read_saved_folder_proof(request, None, asynchronous=False) is proof
        read.assert_called_once_with(request)
        read.side_effect = OSError("read unavailable")
        assert read_saved_folder_proof(request, None, asynchronous=False) is SavedFolderProofWait.REFRESH


def test_saved_folder_coverage_is_bound_before_submission_and_counts_only_admitted_leaves():
    pending = QueueDispatchRegistry()
    send = Mock(return_value=True)
    launch = _launch(pending, invoke=send)
    remote, local = SystemFile("folder", 24, True), SystemFile("folder", 15, True)
    binding = SavedFolderSource(launch.file.file_id, "folder", remote, "/remote", "/stage", "/final", (), "", False)
    request = SavedFolderRequest(binding, "pair-a", ("source-digest", "binding"), ("local",), 1, 0)
    stage = FolderStageProof((), (("arrived", 7), ("placed", 4)), frozenset({"arrived", "placed"}))
    proof = SavedFolderProof(request, (), stage)
    launch = replace(launch, admission=replace(launch.admission, folder_resume_progress=proof),
                     exclude_patterns=[ExactPathExclusion("placed")],
                     startup_final=FinalLeafInventory(("placed",), 8))

    def sent():
        progress = launch.dispatch.startup_folder_progress
        assert progress is not None
        assert (progress.stage_bytes, progress.final_bytes, progress.local) == (7, 8, local)
        assert progress.counted_stage_bytes == 7
        return True

    send.side_effect = sent
    assert pending.reserve(launch.file.file_id, launch.dispatch)
    assert _submit_without_failure(launch, pending, lambda: local).submission is QueueSubmission.INLINE_SUBMITTED
    send.assert_called_once_with()


@pytest.mark.parametrize(
    ("asynchronous", "guarded", "reason", "failure", "retired_before_rollback", "revoke_resume"),
    (
        (True, True, "backend_shutting_down", 503, False, False),
        (True, False, "backend_shutting_down", 503, False, True),
        (False, False, "backend_error", 500, True, True),
    ),
)
def test_submission_settlement_preserves_rollback_order_and_restart_custody(
        asynchronous, guarded, reason, failure, retired_before_rollback, revoke_resume,
):
    pending = QueueDispatchRegistry()
    launch = _launch(pending, invoke=Mock(return_value=False), asynchronous=asynchronous)
    file_id = launch.file.file_id
    if guarded:
        plan = QueueStagingPlan(SystemFile("folder", 0, True), (), None)
        launch.dispatch.queue_guard = StagingQueueGuard(launch.command, launch.file, False, True, plan, 1, None, "/final")
    assert pending.reserve(file_id, launch.dispatch)
    rollback_args, retire_args = [], []

    def rollback(**kwargs):
        rollback_args.append(kwargs)
        assert pending.rollback_failed(file_id, launch.dispatch, None)

    def retire(retirement_reason):
        retire_args.append((retirement_reason, file_id in pending))

    result = launch.submit(pending, Mock(), rollback=rollback, retire=retire)

    assert result.failure[1] == failure and result.publication is None
    assert retire_args == [(reason, retired_before_rollback)]
    assert rollback_args == [{"revoke_resume": revoke_resume, "restore_start": retired_before_rollback}]
    assert file_id not in pending


@pytest.mark.parametrize("guarded", [False, True])
def test_submission_defers_publication_when_native_guard_owns_acknowledgement(guarded):
    pending = QueueDispatchRegistry()
    send = Mock(return_value=True)
    launch = _launch(pending, invoke=send, asynchronous=True)
    if guarded:
        plan = QueueStagingPlan(SystemFile("folder", 0, True), (), None)
        launch.dispatch.queue_guard = StagingQueueGuard(launch.command, launch.file, False, True, plan, 1, None, "/final")
    assert pending.reserve(launch.file.file_id, launch.dispatch)
    rollback, retire = Mock(), Mock()
    result = launch.submit(pending, Mock(), rollback=rollback, retire=retire)
    assert result.submission is QueueSubmission.ASYNC_SUBMITTED and result.failure is None
    if guarded:
        assert result.publication is None
    else:
        assert result.publication == QueuePublication(launch.command, launch.file, False, True)
    rollback.assert_not_called()
    retire.assert_not_called()
    send.assert_called_once_with()


def test_accepted_queue_clears_only_the_authorized_stop_scope():
    pending = QueueDispatchRegistry()
    launch = _launch(pending, invoke=Mock())
    file, command = launch.file, launch.command
    publication = QueuePublication(command, file, True, True)
    selected_child = ModelFile.build_file_id("folder/child.bin", file.path_pair_id)
    peer_child = ModelFile.build_file_id("folder/child.bin", "pair-b")
    sibling = ModelFile.build_file_id("folder-copy/child.bin", file.path_pair_id)
    persist = ControllerPersist()
    persist.stopped_file_names.update({file.file_id, selected_child, peer_child, sibling})
    persist.folder_resume_intents[file.file_id] = ("source", "paths")

    assert publication.clear_stop_markers(persist, dispatched=False) == (None, False)
    assert persist.stopped_file_names == {selected_child, peer_child, sibling}
    assert publication.clear_stop_markers(persist, dispatched=True) == (1, True)
    assert persist.stopped_file_names == {peer_child, sibling}


@pytest.mark.parametrize("asynchronous", [False, True])
def test_prepared_transfer_selects_exactly_one_submission_route(asynchronous):
    file_id = '["pair","folder"]'
    dispatch = PendingQueueDispatch(0.0, name="folder", path_pair_id="pair", operation_sequence=9)
    send, enqueue, recorder = Mock(return_value=True), Mock(return_value=False), Mock()
    submission = submit_queue(send, file_id, dispatch if asynchronous else None, enqueue, recorder)
    if asynchronous:
        assert submission == (QueueSubmission.EXECUTOR_UNAVAILABLE, None)
        send.assert_not_called()
        enqueue.assert_called_once_with("queue", send, file_id, 9, pending_dispatch=dispatch,
                                        diagnostic_admission_attempted=True, diagnostic_recorder=recorder)
    else:
        assert submission == (QueueSubmission.INLINE_SUBMITTED, None)
        send.assert_called_once_with()
        enqueue.assert_not_called()


@pytest.mark.parametrize("authorized, accepted, expected", [
    (True, True, ["send", "observe", "publish", "retire", "acknowledge"]),
    (True, False, ["send", "retire", "rollback", "observe", "reject"]),
    (False, True, ["reject"]),
])
def test_queue_launch_owns_terminal_handoff(authorized, accepted, expected):
    pending = QueueDispatchRegistry()
    calls = []

    def sent():
        calls.append("send")
        return accepted

    launch = _launch(pending, invoke=sent)
    if authorized:
        assert pending.reserve(launch.file.file_id, launch.dispatch)

    def effect(name):
        return lambda *args, **kwargs: calls.append(name)

    launch.settle(pending, Mock(), rollback=effect("rollback"), retire=effect("retire"), reject=effect("reject"),
                  observe=effect("observe"), publish=effect("publish"), acknowledge=effect("acknowledge"))
    assert calls == expected


def test_staging_guard_never_probes_scope_for_replaced_dispatch():
    pending = QueueDispatchRegistry()
    launch = _launch(pending, invoke=Mock())
    file_id = launch.file.file_id
    plan = Mock()
    guard = StagingQueueGuard(launch.command, launch.file, False, False, plan, 3, None, "/final")
    newer = _launch(pending, invoke=Mock())
    assert pending.reserve(file_id, newer.dispatch)
    no_read = Mock(side_effect=AssertionError("stale dispatch must not inspect source or Stage"))
    assert not guard.selection_is_current(file_id, launch.dispatch, pending, generation=3, refreshing=False,
                                          closing=False, reconciled={"pair-a"}, source=no_read, scope_clear=no_read)
    no_read.assert_not_called()


def test_staging_guard_rechecks_expiry_at_controller_decision():
    from controller.queue_admission import QueueStagingAuthority

    pending = QueueDispatchRegistry()
    launch = _launch(pending, invoke=Mock())
    plan = Mock()
    guard = StagingQueueGuard(launch.command, launch.file, False, False, plan, 3, 10.0, "/final")
    with patch("controller.queue_admission.time.monotonic", side_effect=[8.0, 9.0, 10.0]),             patch("controller.queue_staging.has_custody", return_value=True) as custody:
        decisions, current = Mock(), Mock()
        decisions.decide.side_effect = lambda decide, unavailable, wait, *, pre_send: decide()
        result = guard.authorize("/stage", "folder", decisions, 4.0, current)
    assert result is QueueStagingAuthority.EXPIRED
    custody.assert_called_once_with("/stage", "/final", "folder", plan.leaves)
    decisions.decide.assert_called_once()
    assert decisions.decide.call_args.args[1:] == (QueueStagingAuthority.WORK_LOCK_BUSY, 1.0)
    assert decisions.decide.call_args.kwargs == {"pre_send": True}
    current.assert_not_called()
