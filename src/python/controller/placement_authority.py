"""Acquire scoped placement permits without holding locks during storage work."""

from __future__ import annotations

from collections.abc import Callable, Generator, Mapping
from contextlib import AbstractContextManager, ExitStack, contextmanager
from dataclasses import dataclass
from queue import Queue
from typing import TYPE_CHECKING, TypeVar

from model import ModelFile

from .observed_lock import ObservedLock, defer_lock_observations
from .placement_boundary import PlacementControls, PlacementFence
from .owner_decisions import OwnerDecisions

_Result = TypeVar("_Result")

if TYPE_CHECKING:
    from .child_placement import ChildPlacementSource
    from .command_cleanup import CommandProcesses
    from .controller_persist import ControllerPersist
    from .move_reservations import MoveReservations
    from .path_pair_refresh import PathPairRefreshRequests
    from .placement_commands import PlacementCommandScope


@dataclass(frozen=True)
class PlacementCommands:
    queue: Queue
    processes: CommandProcesses
    lock: ObservedLock
    stopped: Callable[[str, str | None], bool]

    def _snapshot(self) -> PlacementControls:
        return PlacementControls(self.queue.queue, self.processes, self.processes.admissions.parked_commands(), self.stopped)

    @contextmanager
    def controls(self) -> Generator[PlacementControls, None, None]:
        with self.lock, self.queue.mutex:
            yield self._snapshot()


@dataclass
class PlacementAuthority:
    commands: Callable[[], PlacementCommands]
    refresh: PathPairRefreshRequests
    persist: ControllerPersist
    moves: MoveReservations
    work_lock: ObservedLock
    file_epochs: Callable[[], Mapping[str, int]]
    decisions: OwnerDecisions

    def epochs(self, root_id: str, child_id: str) -> tuple[int, int]:
        current = self.file_epochs()
        return current.get(root_id, 0), current.get(child_id, 0)

    def commands_only(self) -> AbstractContextManager[PlacementControls]:
        return self.commands().controls()

    @contextmanager
    def controls(self) -> Generator[PlacementControls, None, None]:
        with self.refresh.lock, self.commands_only() as controls:
            yield controls

    def fence(
            self, scope: PlacementCommandScope, stage_source: ChildPlacementSource | None = None,
    ) -> PlacementFence:
        root_id = ModelFile.build_file_id(scope.root, scope.pair_id)
        child_id = root_id if scope.child == scope.root else ModelFile.build_file_id(scope.child, scope.pair_id)
        generation = self.refresh.generation if stage_source is None else stage_source.refresh_generation
        epochs = self.epochs(root_id, child_id) if stage_source is None else stage_source.lifecycle_epochs

        def is_current() -> bool:
            return (self.refresh.generation == generation and not self.refresh.requested
                    and self.epochs(root_id, child_id) == epochs)

        return PlacementFence(scope, child_id, generation, epochs, is_current, self.controls)

    def decide(self, admit: Callable[[PlacementControls], _Result], unavailable: _Result) -> _Result:
        """Check concurrent controls and install just the file's claim on the writer."""
        def check() -> _Result:
            with self._try_controls() as controls:
                return unavailable if controls is None else admit(controls)

        return self.decisions.decide(check, unavailable)

    @contextmanager
    def try_commit(self) -> Generator[PlacementControls | None, None, None]:
        with defer_lock_observations(), self.persist.try_state_transaction() as acquired:
            if not acquired or not self.work_lock.acquire(blocking=False):
                yield None
                return
            try:
                with self._try_controls() as controls:
                    yield controls
            finally:
                self.work_lock.release()

    @contextmanager
    def _try_controls(self) -> Generator[PlacementControls | None, None, None]:
        with defer_lock_observations(), ExitStack() as held:
            commands = self.commands()
            # Match the blocking preflight order. Release all partial acquisitions before retrying.
            for lock in (self.refresh.lock, commands.lock, commands.queue.mutex, self.moves.lock):
                if not lock.acquire(blocking=False):
                    yield None
                    return
                held.callback(lock.release)
            yield commands._snapshot()
