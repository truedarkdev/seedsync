import logging
from queue import Queue
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from controller.collision_claim import CollisionClaim
from controller.collision_work import CollisionWork, PendingSettlement, RetryFirstClaim
from controller.command import Command
from controller.placement_completion import DownloadCompletion, PlacementCompletion, PlacementHistory
from controller.retry_move import RetiredRetryCollision, RetryCollisionSettlement, RetryMoveCoordinator
from controller.retry_root_proof import RootProofTarget
from model import ModelFile
from system import SystemFile


@pytest.mark.parametrize("fail_first", [False, True])
def test_shutdown_releases_all_retry_move_reservations_before_notifying_waiters(fail_first):
    retained = {"first", "second"}
    discarded = set()

    coordinator = RetryMoveCoordinator(
        lambda: None, logging.getLogger(__name__),
        SimpleNamespace(release=lambda file_id, _: retained.remove(file_id)),
        CollisionWork(lambda: None, logging.getLogger(__name__)),
    )
    attempts = []

    def cleanup(file_id):
        discarded.add(file_id)
        if file_id == "first" and fail_first:
            raise OSError("private copy cleanup failed")

    for file_id in sorted(retained):
        command = SimpleNamespace(filename=file_id)
        copy = SimpleNamespace(
            command=command,
            authority=SimpleNamespace(target=SimpleNamespace(file_id=file_id)),
            finish_prepared_copy=lambda selected=file_id: cleanup(selected),
        )
        command.retry_move_copy = copy
        attempts.append(copy)

    notified = []
    for command in coordinator.close(attempts):
        assert not retained
        assert discarded == {"first", "second"}
        assert command.retry_move_copy is None
        notified.append(command.filename)
    assert notified == ["first", "second"]


def test_retry_cleanup_failure_releases_the_exact_reservation():
    released = []
    coordinator = RetryMoveCoordinator(
        lambda: None, logging.getLogger(__name__), SimpleNamespace(release=lambda *args: released.append(args)),
        CollisionWork(lambda: None, logging.getLogger(__name__)),
    )

    def fail_cleanup():
        raise OSError("private copy cleanup failed")

    copy = SimpleNamespace(
        authority=SimpleNamespace(target=SimpleNamespace(file_id="selected")), finish_prepared_copy=fail_cleanup,
    )
    command = SimpleNamespace(retry_move_copy=copy)

    with pytest.raises(OSError, match="private copy cleanup failed"):
        coordinator.finish(command)

    assert released == [("selected", copy)]
    assert command.retry_move_copy is None


def test_shutdown_detaches_only_collision_retry_replies_and_keeps_physical_owners():
    logger = logging.getLogger(__name__)
    collisions = CollisionWork(lambda: None, logger)
    inbox, released = Queue(), []

    def release(file_id, authority):
        assert not inbox.mutex.locked()
        assert not collisions.lock.locked()
        released.append((file_id, authority))

    coordinator = RetryMoveCoordinator(lambda: None, logger, SimpleNamespace(release=release), collisions)
    preparing, settling, retired, refused = (
        Command(Command.Action.RETRY_MOVE, name) for name in ("preparing", "settling", "retired", "refused")
    )
    ordinary = [Command(Command.Action.QUEUE, name) for name in ("first", "second", "third")]

    def target(name):
        return SimpleNamespace(file_id=name)

    first = RetryFirstClaim(preparing, target("preparing"), None, None, 0)
    collisions.preparation = preparation = SimpleNamespace(intent=first, cancelled=Event())
    claim = CollisionClaim("source", "private", "final", (), "sidecar", "pair", "selected")
    settling_authority = SimpleNamespace(target=target("settling"))
    queued_authority = SimpleNamespace(target=target("retired"))
    scope = RetryCollisionSettlement(
        root="selected", pair_id="pair", scanner=None, invalidation=1, tracker=None, command=settling,
        retired=RetiredRetryCollision(claim, settling_authority, frozenset(), ()),
    )
    collisions.settlement = settlement = PendingSettlement(claim=claim, epoch=0, scope=scope)
    retired.retry_collision_result = RetiredRetryCollision(claim, queued_authority, frozenset(), ())
    refused.retry_collision_result = scope.RETRY_LATER
    for command in (ordinary[0], retired, ordinary[1], refused, ordinary[2]):
        inbox.put(command)

    assert coordinator.close_collision_requests(inbox) == [preparing, settling, retired, refused]
    assert list(inbox.queue) == ordinary
    assert first.command is scope.command is retired.retry_collision_result is refused.retry_collision_result is None
    assert collisions.preparation is preparation and preparation.cancelled.is_set()
    assert collisions.settlement is settlement and settlement.cancelled.is_set()
    assert released == [("settling", settling_authority), ("retired", queued_authority)]


def test_retry_claim_adoption_ignores_replaced_comparison_and_exact_forget():
    logger = logging.getLogger(__name__)
    owner = CollisionWork(lambda: None, logger)
    reported = []
    coordinator = RetryMoveCoordinator(
        lambda: None, logger, SimpleNamespace(claim_adopted=lambda *args: reported.append(args)), owner,
    )
    selected, replacement = (CollisionClaim("source", path, "final", (), "sidecar", "pair", "selected")
                             for path in ("private-one", "private-two"))
    command = object()
    owner.claim = selected
    coordinator.adopt_claim(command, selected)
    assert coordinator.held_claim() is selected
    owner.claim = replacement
    coordinator.adopt_claim(command, selected)
    assert coordinator.held_claim() is None
    coordinator.adopt_claim(command, replacement)
    coordinator.forget_claim(selected)
    assert coordinator.held_claim() is replacement
    assert reported == [(command, selected), (command, replacement)]


def test_retry_remote_successor_requires_equal_source_and_same_session():
    tree = SystemFile("folder", 0, True)
    target = RootProofTarget("selected", "folder", "/stage", "/final", None, "pair", "/remote", (), ("folder",),
                            tree, ("session", 3), (0, 0), False, ("local", 2))
    copy = SystemFile("folder", 0, True)
    assert target.remote_is_current(tree, ("session", 3), allow_successor=False)
    assert not target.remote_is_current(copy, ("session", 4), allow_successor=False)
    assert target.remote_is_current(copy, ("session", 4), allow_successor=True)
    assert not target.remote_is_current(copy, ("replacement", 4), allow_successor=True)
    assert not target.remote_is_current(copy, ("session", 2), allow_successor=True)
    assert not target.remote_is_current(SystemFile("folder", 1, True), ("session", 4), allow_successor=True)


def test_retry_completion_distinguishes_existing_final_new_publication_and_recovery():
    existing = PlacementCompletion.retry(published=False, already_final=True)
    assert existing.marker is DownloadCompletion.ALREADY_PLACED and existing.history is PlacementHistory.RETAIN
    assert not existing.published and not existing.rescan_local
    current = PlacementCompletion.retry(published=True, already_final=False)
    assert current.published and current.history is PlacementHistory.RECORD and current.rescan_local
    recovered = PlacementCompletion.durable_publication(project_history=False)
    assert recovered.published and recovered.history is PlacementHistory.RETAIN and not recovered.request_scans
    assert PlacementCompletion.durable_publication(project_history=True).history is PlacementHistory.PROJECT


def test_retry_move_owner_refuses_nonterminal_command_with_one_reply():
    logger = logging.getLogger(__name__)
    operations = SimpleNamespace(has_failed_move=Mock(return_value=False), inspect_collision=Mock())
    moves = RetryMoveCoordinator(lambda: None, logger, operations, CollisionWork(lambda: None, logger))
    file = ModelFile("folder", True)
    command = Command(Command.Action.RETRY_MOVE, file.file_id)
    callback, record = Mock(), Mock()
    command.add_callback(callback)
    moves.dispatch(command, file, [], record)

    callback.on_failure.assert_called_once_with("Final move is not failed for this file", 409)
    callback.on_success.assert_not_called()
    operations.inspect_collision.assert_not_called()
    assert record.call_args.kwargs["details"]["retry_move_admission_reason"] == "terminal_state_unavailable"


@pytest.mark.parametrize("raises", [False, True])
def test_retry_terminal_launch_releases_exact_invalidation_and_reservation_after_rejection(raises):
    from controller.retry_move import RetryCollisionSettlement
    from threading import Lock

    file = ModelFile("folder", True)
    file.path_pair_id = "selected"
    command = Command(Command.Action.RETRY_MOVE, file.file_id)
    target = RootProofTarget(
        file.file_id, file.name, "/stage", "/final", None, "selected", "/remote", (), ("folder",),
        SystemFile("folder", 4, True), ("remote-scan", 1), (0, 0), False, ("local-scan", 3),
    )
    scanner = SimpleNamespace(root_scan_admission_lock=Lock())
    invalidations = Mock()
    invalidations.begin_final_move_local_root_invalidation.return_value = 7
    claim, tracker, reserve, release = Mock(), Mock(), Mock(), Mock()
    start = Mock(side_effect=OSError("terminal worker failed") if raises else None, return_value=False)
    if raises:
        with pytest.raises(OSError, match="terminal worker failed"):
            RetryCollisionSettlement.launch(command, scanner, claim, (frozenset(), None), ("source",), lambda: target,
                                            tracker, reserve, release, invalidations, start)
    else:
        assert not RetryCollisionSettlement.launch(command, scanner, claim, (frozenset(), None), ("source",), lambda: target,
                                                  tracker, reserve, release, invalidations, start)
    _, authority = reserve.call_args.args
    assert start.call_args.args[1].retired.authority is authority
    invalidations.finish_final_move_local_root_invalidation.assert_called_once_with("folder", "selected", 7, False)
    release.assert_called_once_with(file.file_id, authority)
