"""Collect the owners of one path pair at a controller decision boundary."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from contextlib import AbstractContextManager, nullcontext
from dataclasses import dataclass
from itertools import chain
from queue import Queue
from typing import TYPE_CHECKING

from common import PathPairError
from model.transfer import TransferStatus
from model import ModelFile

from .delete_ingress import DELETE_ACTIONS
from .pair_work import PairWork, pair_path
from .path_pair_runtime import PathPairRelocation
from .placement_commands import retry_paths_overlap

if TYPE_CHECKING:
    from .command import Command
    from .owner_decisions import OwnerDecisions
    from common import PathPair
    from .command_cleanup import CommandProcess, CommandProcesses
    from .move_reservations import MoveReservations
    from .completion_retirement import CompletionEntry
    from .pending_completion import PendingCompletionSnapshot


class PairActivity:
    """One read, with no references retained to workers, queues or scan trees."""

    def __init__(self, pair: str | None, *, collected: set[str] | None = None) -> None:
        self.pair = pair
        self.ids = set() if collected is None else collected

    def include(self, keys: Iterable[str]) -> None:
        self.ids.update(key for key in keys if pair_path(key, self.pair) is not None)

    def running(self, active: Iterable[CompletionEntry], statuses: Iterable[TransferStatus]) -> None:
        self.ids.update(ModelFile.build_file_id(name, pair) for name, pair, _ in active if pair == self.pair)
        for row in statuses:
            if (getattr(row, "path_pair_id", None) == self.pair
                    and getattr(row, "state", None) in (TransferStatus.State.QUEUED, TransferStatus.State.RUNNING)):
                self.ids.add(row.file_id)

    def completing(self, snapshot: PendingCompletionSnapshot, scope: str | None, ignore: str | None) -> None:
        for name, file_id in snapshot.by_pair.get(self.pair, {}).items():
            if file_id != ignore and (scope is None or retry_paths_overlap(name, scope)):
                self.ids.add(file_id)

    def workers(self, processes: Iterable[CommandProcess]) -> None:
        for worker in processes:
            if (getattr(worker.event_file, "path_pair_id", None) == self.pair
                    or pair_path(worker.file_id, self.pair) is not None):
                self.ids.add(worker.file_id)

    def commands(self, commands: Iterable[Command], lookup: Callable[[str], ModelFile]) -> None:
        for command in commands:
            target = command.delete_identity if command.action in DELETE_ACTIONS else command.filename
            if pair_path(target, self.pair) is None:
                try:
                    file = lookup(target)
                except Exception:
                    continue
                if getattr(file, "path_pair_id", None) != self.pair:
                    continue
            self.ids.add(target)

    def protected_roots(self, operations: Iterable[str | None]) -> set[str] | None:
        """Unattributed operations or unresolved names preclude a partial scan."""
        roots = set()
        for key in operations:
            if key is None:
                return None
            path = pair_path(key, self.pair)
            if path is not None:
                if not path:
                    return None
                roots.add(path.replace("\\", "/").split("/", 1)[0])
        for key in self.ids:
            path = pair_path(key, self.pair)
            if not path:
                return None
            roots.add(path.replace("\\", "/").split("/", 1)[0])
        return roots



@dataclass(frozen=True)
class PlacementActivity:
    moves: MoveReservations
    deferred_moves: Callable[[], Iterable[str]]
    auto_purge: Callable[[str | None], Iterable[str]]


@dataclass(frozen=True)
class CommandActivity:
    lock: Callable[[], AbstractContextManager]
    workers: Callable[[], CommandProcesses]
    ingress: Callable[[], Queue]
    model_file: Callable[[str], ModelFile]


@dataclass(frozen=True)
class PairActivityReader:
    running: Callable[[], tuple[Iterable[CompletionEntry], Iterable[TransferStatus]]]
    completions: Callable[[], PendingCompletionSnapshot]
    direct_dispatches: Callable[[], Iterable[str]]
    work: PairWork
    placement: PlacementActivity
    commands: CommandActivity

    def busy_ids(
            self, pair_id: str | None, ignored_dispatch_file_id: str | None = None, *,
            pending_completion_scope: str | None = None, ignored_pending_completion_file_id: str | None = None,
            ignored_move_attempt: object | None = None, ignored_deferred_move_file_id: str | None = None,
            publication_controls=None,
    ) -> set[str]:
        activity = PairActivity(pair_id)
        activity.running(*self.running())
        activity.completing(self.completions(), pending_completion_scope, ignored_pending_completion_file_id)
        activity.include(chain(self.direct_dispatches(), self.work.owners(ignored_dispatch_file_id)))
        # A detached publication has already acquired these locks together.
        with self.placement.moves.lock if publication_controls is None else nullcontext():
            pending = {key for key, owner in self.placement.moves.entries.items()
                       if ignored_move_attempt is None or owner is not ignored_move_attempt}
            pending.update(key for key in self.placement.deferred_moves() if key != ignored_deferred_move_file_id)
            pending.update(self.placement.auto_purge(pair_id))
        activity.include(pending)
        commands = self.commands
        with commands.lock() if publication_controls is None else nullcontext():
            processes = commands.workers()
            activity.workers(processes)
            if publication_controls is None:
                queue = commands.ingress()
                with queue.mutex:
                    queued = tuple(queue.queue)
                deferred = processes.admissions.parked_commands()
            else:
                queued, deferred = publication_controls.queued, publication_controls.deferred
            activity.commands(chain(queued, deferred), commands.model_file)
        return activity.ids


@dataclass(frozen=True)
class PairRelocations:
    work: PairWork
    decisions: OwnerDecisions
    activity: Callable[[], PairActivityReader]
    current: Callable[[], Mapping[str, PathPair]]

    def _check(self, existing: PathPair, updated: PathPair, *, reserve: bool) -> None:
        # Keep directory identity checks on the caller. Re-read active work
        # and the selected configuration after that potentially slow probe.
        proof = PathPairRelocation.prove(existing, updated)
        if proof is None:
            return

        def admit() -> bool:
            busy = self.activity().busy_ids(existing.id)
            if reserve:
                self.work.reserve(existing, self.current().get(existing.id), proof, busy)
            else:
                self.work.require_idle(existing, busy)
            return True

        if not self.decisions.decide(admit, False):
            raise PathPairError(f"Path pair '{existing.name}' is busy; wait for active work to finish before relocating")

    def validate(self, existing: PathPair, updated: PathPair) -> None:
        self._check(existing, updated, reserve=False)

    def reserve(self, existing: PathPair, updated: PathPair) -> None:
        self._check(existing, updated, reserve=True)

    def release(self, pair_id: str) -> None:
        self.work.release(pair_id)
