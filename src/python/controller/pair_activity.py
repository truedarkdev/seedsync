"""Collect the owners of one path pair using an existing controller transaction."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from typing import TYPE_CHECKING

from lftp import LftpJobStatus
from model import ModelFile

from .delete_ingress import DELETE_ACTIONS
from .pair_work import pair_path
from .placement_commands import retry_paths_overlap

if TYPE_CHECKING:
    from .command import Command
    from .command_cleanup import CommandProcess
    from .completion_retirement import CompletionEntry
    from .pending_completion import PendingCompletionSnapshot


class PairActivity:
    """One read, with no references retained to workers, queues or scan trees."""

    def __init__(self, pair: str | None, *, collected: set[str] | None = None) -> None:
        self.pair = pair
        self.ids = set() if collected is None else collected

    def include(self, keys: Iterable[str]) -> None:
        self.ids.update(key for key in keys if pair_path(key, self.pair) is not None)

    def running(self, active: Iterable[CompletionEntry], statuses: Iterable[LftpJobStatus]) -> None:
        self.ids.update(ModelFile.build_file_id(name, pair) for name, pair, _ in active if pair == self.pair)
        for row in statuses:
            if (getattr(row, "path_pair_id", None) == self.pair
                    and getattr(row, "state", None) in (LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING)):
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
