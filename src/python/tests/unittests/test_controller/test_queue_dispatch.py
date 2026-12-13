from dataclasses import replace
from datetime import datetime
from unittest.mock import Mock

from common.exclude_patterns import ExactPathExclusion
from controller.command import Command
from controller.final_leaf_inventory import FinalLeafInventory
from controller.queue_admission import QueueCollisionObservation, QueueSubmission, StagingQueueGuard
from controller.queue_dispatch import QueueLaunch, QueueReservation, QueueStageRoute, QueueStagingPlan, QueueTransportAdmission
from controller.queue_dispatch_registry import PendingQueueDispatch, QueueDispatchRegistry
from controller.queue_retry import DeferredQueueIntent, StagingQueueScanWait
from controller.queue_staging import QueueStagingLeaf
from controller.startup_resume import FolderStageProof, SavedFolderProof, SavedFolderRequest, SavedFolderSource
from model import ModelFile
from system import SystemFile


def _launch(registry, *, invoke, asynchronous=False):
    file = ModelFile("folder", True)
    file.path_pair_id = "pair-a"
    command = Command(Command.Action.QUEUE, file.file_id)
    dispatch = PendingQueueDispatch(0.0, operation_sequence=registry.next_sequence(file.file_id))
    return QueueLaunch(command, file, dispatch, invoke, asynchronous, False, True, None, QueueCollisionObservation(), [])


def test_staging_wait_requires_the_same_admitted_inventory_and_retains_its_original_deadline():
    source = SystemFile("folder", 8, True)
    selected = (QueueStagingLeaf("leaf.bin", 8, 1, 1, datetime(2026, 1, 1)),)
    ready = QueueStagingPlan(source, selected, "admitted-inventory")
    previous = StagingQueueScanWait(ready, ("/remote", "/final", "/stage"), (), ("scan", 1))
    command = Command(Command.Action.QUEUE, "folder")
    intent = DeferredQueueIntent(command, "folder", "pair", previous)
    admission = QueueTransportAdmission(None, True, True, QueueCollisionObservation(), intent)
    read = Mock(return_value=replace(previous, scan_floor=("scan", 2)))
    assert admission.staging_plan(eligible=True, read=read) is QueueStageRoute.WAITING
    read.assert_called_once_with(True)
    assert intent.staging_scan_wait is previous

    replacement = SystemFile("folder", 8, True)
    equivalent = ready._replace(source=replacement)
    for candidate in (ready, equivalent):
        assert admission.staging_plan(eligible=True, read=Mock(return_value=candidate)) is candidate
    for candidate in (equivalent._replace(fingerprint=None), equivalent._replace(fingerprint="changed"),
                      ready._replace(leaves=()), QueueStageRoute.UNGUARDED):
        assert admission.staging_plan(eligible=True, read=Mock(return_value=candidate)) is QueueStageRoute.REFUSED
    read.reset_mock()
    assert admission.staging_plan(eligible=False, read=read) is QueueStageRoute.REFUSED
    assert replace(admission, deferred_intent=None).staging_plan(eligible=False, read=read) is QueueStageRoute.UNGUARDED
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

    assert launch.reserve(pending, lambda _: False) is QueueReservation.WAIT
    assert launch.reserve(pending, reserve_under_fence) is QueueReservation.RESERVED
    assert pending.retire(file_id, launch.dispatch)
    assert file_id not in pending
    assert pending.reserve(file_id, launch.dispatch, resumed_at=10.0)
    assert launch.dispatch.accepted_at_monotonic == 10.0
    assert launch.submit(pending, local_source) == (QueueSubmission.INLINE_SUBMITTED, None)
    assert launch.submit(pending, local_source) is None

    replacement = _launch(pending, invoke=Mock())
    assert replacement.reserve(pending) is QueueReservation.RESERVED
    assert not pending.reserve(file_id, launch.dispatch, resumed_at=20.0)
    assert launch.dispatch.accepted_at_monotonic == 10.0
    assert launch.submit(pending, local_source) is None
    invoke.assert_called_once_with()
    local_source.assert_not_called()
    assert pending[file_id] is replacement.dispatch


def test_queue_reservation_rechecks_revision_inside_the_fence():
    pending = QueueDispatchRegistry()
    launch = _launch(pending, invoke=Mock())
    replacement = None

    def reserve_after_replacement(reserve):
        nonlocal replacement
        replacement = _launch(pending, invoke=Mock())
        assert replacement.reserve(pending) is QueueReservation.RESERVED
        assert not reserve()
        return True

    assert launch.reserve(pending, reserve_after_replacement) is QueueReservation.SUPERSEDED
    assert pending[launch.file.file_id] is replacement.dispatch


def test_saved_folder_coverage_is_bound_before_submission_and_counts_only_admitted_leaves():
    pending = QueueDispatchRegistry()
    send = Mock(return_value=True)
    launch = _launch(pending, invoke=send)
    remote, local = SystemFile("folder", 24, True), SystemFile("folder", 15, True)
    binding = SavedFolderSource(launch.file.file_id, "folder", remote, "/remote", "/stage", "/final", (), "", False)
    request = SavedFolderRequest(binding, "pair-a", ("source-digest", "binding"), ("local",), 1, 0)
    proof = SavedFolderProof(request, (), FolderStageProof((), (("arrived", 7), ("placed", 4))))
    launch = replace(launch, folder_resume_progress=proof, exclude_patterns=[ExactPathExclusion("placed")],
                     startup_final=FinalLeafInventory(("placed",), 8))

    def sent():
        progress = launch.dispatch.startup_folder_progress
        assert progress is not None
        assert (progress.stage_bytes, progress.final_bytes, progress.local) == (7, 8, local)
        return True

    send.side_effect = sent
    assert launch.reserve(pending) is QueueReservation.RESERVED
    assert launch.submit(pending, lambda: local) == (QueueSubmission.INLINE_SUBMITTED, None)
    send.assert_called_once_with()


def test_executor_refusal_distinguishes_guarded_stage_from_an_unwritten_launch():
    pending = QueueDispatchRegistry()
    launch = _launch(pending, invoke=Mock(return_value=False), asynchronous=True)
    plan = QueueStagingPlan(SystemFile("folder", 0, True), (), None)
    launch.dispatch.queue_guard = StagingQueueGuard(launch.command, launch.file, False, True, plan, 1, None, "/final")
    assert launch.reserve(pending) is QueueReservation.RESERVED
    submission, error = launch.submit(pending, Mock())
    assert submission is QueueSubmission.EXECUTOR_UNAVAILABLE and error is None
    assert submission.failure_response(error)[1] == 503
    assert not submission.revokes_resume(launch.dispatch.queue_guard)
    assert submission.revokes_resume(None)
