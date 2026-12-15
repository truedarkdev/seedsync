import logging
from queue import Queue
from threading import Lock
from types import SimpleNamespace
from unittest.mock import Mock

from model import ModelFile

from controller.command_cleanup import CommandProcesses
from controller.controller_persist import ControllerPersist
from controller.copy_recovery_execution import CopyRecoveryResumes
from controller.move_reservations import MoveReservations
from controller.path_pair_refresh import PathPairRefreshRequests
from controller.placement_authority import PlacementAuthority, PlacementCommands
from controller.placement_commands import PlacementCommandScope
from controller.placement_projection import PlacementProjection


def test_placement_permit_does_not_leak_a_partial_lock_acquisition():
    commands = PlacementCommands(Queue(), CommandProcesses(lambda: None, 1), Lock(), lambda *_: False)
    work, refresh, moves = Lock(), PathPairRefreshRequests(), MoveReservations()
    authority = PlacementAuthority(lambda: commands, refresh, ControllerPersist(), moves, work, dict)
    held_in_order = work, refresh.lock, commands.lock, commands.queue.mutex, moves.lock

    for blocked in held_in_order:
        with blocked:
            with authority.try_commit() as controls:
                assert controls is None
            for lock in held_in_order:
                if lock is not blocked:
                    assert lock.acquire(blocking=False)
                    lock.release()

    with authority.try_commit() as controls:
        assert controls.queued is commands.queue.queue
        assert controls.stopped("leaf", "pair") is False
        assert all(lock.locked() for lock in held_in_order)
    assert not any(lock.locked() for lock in held_in_order)


def test_child_permit_fences_only_the_selected_root_and_leaf():
    epochs = {}
    requests = PathPairRefreshRequests()
    authority = PlacementAuthority(Mock(), requests, ControllerPersist(), MoveReservations(), Lock(), lambda: epochs)
    scope = PlacementCommandScope("release", "release/leaf", "active")
    fence = authority.fence(scope)
    assert fence.is_current()
    epochs[ModelFile.build_file_id(scope.root, "peer")] = 1
    assert fence.is_current()
    epochs[fence.child_id] = 1
    assert not fence.is_current()

    current = authority.fence(scope)
    assert current.lifecycle_epochs == (0, 1)
    requests.generation += 1
    assert not current.is_current()


def test_copy_recovery_only_ignores_the_exact_saved_record():
    scope = PlacementCommandScope.retry("release", "active", ("release",))
    saved = ModelFile.build_file_id("release", "active")
    child = ModelFile.build_file_id("release/leaf", "active")
    peer = ModelFile.build_file_id("release/leaf", "peer")
    active = []
    writes = []
    startup_read = Mock(return_value=False)
    resumes = CopyRecoveryResumes(lambda: "persist", lambda: writes, startup_read, tuple, tuple, lambda: active)

    assert not resumes.overlaps(scope, (saved, peer), saved)
    assert resumes.overlaps(scope, (saved, child), saved)
    active.extend([SimpleNamespace(action="status", file_id=child), SimpleNamespace(action="queue", file_id=peer)])
    assert not resumes.overlaps(scope, (saved, peer), saved)
    active.append(SimpleNamespace(action="queue", file_id=child))
    assert resumes.overlaps(scope, (saved, peer), saved)
    writes.append(child)
    assert resumes.overlaps(scope, (), None)


def test_post_publication_wake_cannot_target_a_replacement_scanner():
    previous, replacement = Mock(), Mock()
    observed = [previous]
    projection = PlacementProjection(Mock(), Mock(), Mock(), lambda: observed[0], logging.getLogger(__name__))
    wake = projection.wake_effect()
    observed[0] = replacement
    wake()
    previous.force_scan.assert_not_called()
    replacement.force_scan.assert_not_called()

    projection.wake_effect()()
    replacement.force_scan.assert_called_once_with()
