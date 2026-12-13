from concurrent.futures import Future
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from controller import Controller
from controller.collision_claim import CollisionSettlement, path_signature
from controller.collision_work import CollisionPreparation, RetryFirstClaim
from controller.placement_observation import _MoveMutationTracker
from controller.placement_publication import MergedDirectorySync
from controller.queue_collision import CollisionLeafTrace
from controller.retry_move import RetainCollisionClaim, RetiredRetryCollision, RetryCollisionSettlement
from tests.unittests.test_controller.test_private_copy_controller_isolation import _collision_controller


def _settlement(command=None, **state):
    retired = RetiredRetryCollision(Mock(), Mock(), frozenset(), ("leaf",))
    return RetryCollisionSettlement(
        root="folder", pair_id="pair-a", scanner=Mock(), invalidation=1, tracker=Mock(),
        command=command, retired=retired, **state,
    )


@pytest.mark.parametrize(("disposition", "decision"), (
    ("equal", None),
    ("terminal", RetryCollisionSettlement.IO_FAILURE),
    ("retry", RetryCollisionSettlement.RETRY_LATER),
    ("fallback", RetainCollisionClaim.FALLBACK),
    ("proof_refused", RetainCollisionClaim.PROOF_UNAVAILABLE),
))
def test_comparison_decision_does_not_transfer_the_retry_command(disposition, decision):
    command = Controller.Command(Controller.Command.Action.RETRY_MOVE, "folder")
    owner = _settlement(command)
    comparison = CollisionSettlement(disposition)
    assert owner.after_comparison(comparison, False) is decision
    assert owner.after_comparison(comparison, True) is owner.SUPERSEDED
    assert owner.command is command and command.retry_collision_result is None


def test_successor_scan_waits_for_current_coverage_until_the_original_cutoff():
    command = Controller.Command(Controller.Command.Action.RETRY_MOVE, "folder")
    owner = _settlement(command, scan_deadline=5)
    assert owner.after_verification(superseded=False, confirmed=False, now=4) is None
    assert owner.after_verification(superseded=False, confirmed=False, now=5) is owner.SCAN_UNAVAILABLE
    assert owner.after_verification(superseded=True, confirmed=True, now=4) is owner.SUPERSEDED
    decision = owner.after_verification(superseded=False, confirmed=True, now=5)
    assert decision is owner.retired
    assert owner.take_command(decision) is command
    assert command.retry_collision_result is decision
    assert owner.take_command(owner.IO_FAILURE) is None
    assert command.retry_collision_result is decision


def test_merge_confirmation_forwards_only_the_original_bound_sync_receipt():
    sync = MergedDirectorySync("stage/folder", "final/folder", (1, 2), (1, 3))
    command = Controller.Command(Controller.Command.Action.RETRY_MOVE, "folder")
    owner = _settlement(command, merge_sync=sync)
    assert owner.after_verification(superseded=True, confirmed=True, now=0) is owner.SUPERSEDED
    assert owner.after_verification(superseded=False, confirmed=False, now=0) is owner.IO_FAILURE
    decision = owner.after_verification(superseded=False, confirmed=True, now=0)
    assert isinstance(decision, RetiredRetryCollision) and decision.merge_receipt is sync
    assert decision.authority is owner.retired.authority and decision.claim is owner.retired.claim
    assert owner.take_command(owner.RETRY_LATER) is command
    assert owner.after_verification(superseded=False, confirmed=True, now=0) is owner.RETRY_LATER


@pytest.mark.parametrize("stop_queued", [False, True])
def test_shutdown_resolves_a_queued_preparation_handoff_once(tmp_path, stop_queued):
    controller, scans, _, source, final, _, target, _ = _collision_controller(tmp_path, "pair-a")
    command = Controller.Command(Controller.Command.Action.RETRY_MOVE, target)
    callback = Mock()
    command.add_callback(callback)
    owner = RetryFirstClaim(command, SimpleNamespace(file_id=target, pair_id="pair-a"), scans[1], None, 0)
    collisions = controller._collisions
    ready = Future()
    ready.set_result(None)
    collisions.preparation = CollisionPreparation(
        owner, "collision", str(source), str(final), path_signature(source), path_signature(final),
        collisions.epoch, 0, ("scan", 1), None, _MoveMutationTracker(target), CollisionLeafTrace(), future=ready,
    )
    if stop_queued:
        controller._Controller__command_queue.put(Controller.Command(Controller.Command.Action.STOP, target))
    with patch.object(controller, "_Controller__retry_first_claim_current", return_value=True):
        controller._Controller__settle_collision_preparation()
    expected = RetryCollisionSettlement.SUPERSEDED if stop_queued else RetainCollisionClaim.FALLBACK
    assert command.retry_collision_result is expected
    try:
        controller.exit()
        callback.on_failure.assert_called_once_with("Move retry outcome unavailable during shutdown", 503)
        callback.on_success.assert_not_called()
        assert owner.command is None
    finally:
        for scan in scans:
            scan.close_queues()
