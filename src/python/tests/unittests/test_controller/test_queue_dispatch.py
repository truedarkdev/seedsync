from dataclasses import replace
from datetime import datetime
from functools import partial
from unittest.mock import Mock, patch

import pytest

from common.exclude_patterns import ExactPathExclusion
from controller.command import Command
from controller.controller import Controller
from controller.controller_persist import FolderIntentWrite
from controller.final_leaf_inventory import FinalLeafInventory
from controller.queue_admission import (
    QueueCollisionObservation, QueueStageRoute, QueueStagingPlan, QueueSubmission, QueueTransportAdmission,
    StagingQueueGuard, invoke_queue, plan_queue_staging,
)
from controller.queue_dispatch import QueueLaunch
from controller.queue_dispatch_registry import PendingQueueDispatch, QueueDispatchRegistry
from controller.queue_retry import DeferredQueueIntent, StagingQueueScanWait
from controller.queue_staging import QueueStagingLeaf
from controller.startup_resume import (
    FolderStageProof, SavedFolderProof, SavedFolderProofWait, SavedFolderReadResult, SavedFolderRequest, SavedFolderSource,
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
    return QueueLaunch(command, file, dispatch, partial(invoke_queue, invoke, asynchronous=asynchronous),
                       asynchronous, False, admission, [])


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
    assert launch.submit(pending, local_source) is None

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
    assert launch.submit(pending, local_source) == (QueueSubmission.INLINE_SUBMITTED, None)
    assert launch.submit(pending, local_source) is None

    replacement = _launch(pending, invoke=Mock())
    assert pending.reserve(file_id, replacement.dispatch)
    assert not pending.reserve(file_id, launch.dispatch, resumed_at=20.0)
    assert launch.dispatch.accepted_at_monotonic == 10.0
    assert launch.submit(pending, local_source) is None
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


def test_parked_queue_resume_binds_only_its_current_durable_receipt():
    pending = QueueDispatchRegistry()
    launch = _launch(pending, invoke=Mock(return_value=True))
    file_id = launch.file.file_id
    previous, identity = ("prior-source", "prior-root"), ("current-source", "current-root")
    receipt = FolderIntentWrite(file_id, identity)

    assert not launch.resume(pending, FolderIntentWrite("peer", identity), previous)
    assert not launch.resume(pending, FolderIntentWrite(file_id, None), previous)
    assert file_id not in pending
    assert launch.resume(pending, receipt, previous)
    assert launch.dispatch.joined_folder_write == (receipt, previous)
    assert launch.dispatch.folder_resume_intent == identity
    assert pending[file_id] is launch.dispatch
    assert launch.submit(pending, Mock()) == (QueueSubmission.INLINE_SUBMITTED, None)
    assert not launch.resume(pending, FolderIntentWrite(file_id, previous), None)

    replacement = _launch(pending, invoke=Mock())
    assert pending.reserve(file_id, replacement.dispatch)
    assert not launch.resume(pending, FolderIntentWrite(file_id, previous), None)
    assert launch.dispatch.joined_folder_write == (receipt, previous)
    assert pending[file_id] is replacement.dispatch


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
    assert launch.submit(pending, Mock()) is None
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
    proof = SavedFolderProof(request, (), FolderStageProof((), (("arrived", 7), ("placed", 4))))
    launch = replace(launch, admission=replace(launch.admission, folder_resume_progress=proof),
                     exclude_patterns=[ExactPathExclusion("placed")],
                     startup_final=FinalLeafInventory(("placed",), 8))

    def sent():
        progress = launch.dispatch.startup_folder_progress
        assert progress is not None
        assert (progress.stage_bytes, progress.final_bytes, progress.local) == (7, 8, local)
        return True

    send.side_effect = sent
    assert pending.reserve(launch.file.file_id, launch.dispatch)
    assert launch.submit(pending, lambda: local) == (QueueSubmission.INLINE_SUBMITTED, None)
    send.assert_called_once_with()


def test_executor_refusal_distinguishes_guarded_stage_from_an_unwritten_launch():
    pending = QueueDispatchRegistry()
    launch = _launch(pending, invoke=Mock(return_value=False), asynchronous=True)
    plan = QueueStagingPlan(SystemFile("folder", 0, True), (), None)
    launch.dispatch.queue_guard = StagingQueueGuard(launch.command, launch.file, False, True, plan, 1, None, "/final")
    assert pending.reserve(launch.file.file_id, launch.dispatch)
    submission, error = launch.submit(pending, Mock())
    assert submission is QueueSubmission.EXECUTOR_UNAVAILABLE and error is None
    assert submission.failure_response(error)[1] == 503
    assert not submission.revokes_resume(launch.dispatch.queue_guard)
    assert submission.revokes_resume(None)


@pytest.mark.parametrize("asynchronous", [False, True])
def test_prepared_transfer_selects_exactly_one_submission_route(asynchronous):
    file_id = '["pair","folder"]'
    dispatch = PendingQueueDispatch(0.0, name="folder", path_pair_id="pair", operation_sequence=9)
    send, enqueue, recorder = Mock(return_value=True), Mock(return_value=False), Mock()
    controller = Mock(_Controller__submit_lftp_operation=enqueue)
    submission = Controller._Controller__queue_submission(
        controller, send, file_id, dispatch if asynchronous else None, recorder,
    )
    if asynchronous:
        assert submission == (QueueSubmission.EXECUTOR_UNAVAILABLE, None)
        send.assert_not_called()
        enqueue.assert_called_once_with("queue", send, file_id, 9, pending_dispatch=dispatch,
                                        diagnostic_admission_attempted=True, diagnostic_recorder=recorder)
    else:
        assert submission == (QueueSubmission.INLINE_SUBMITTED, None)
        send.assert_called_once_with()
        enqueue.assert_not_called()
