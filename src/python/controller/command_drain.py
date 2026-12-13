'''Own the commands and temporary file reservations for one scheduler turn.'''

from __future__ import annotations

from dataclasses import dataclass, field
from queue import Empty, Queue
from time import monotonic
from typing import TYPE_CHECKING, Callable, ContextManager, Iterable, Iterator

from .command import Command
from .delete_ingress import DELETE_ACTIONS

if TYPE_CHECKING:
    from model import ModelFile

    from .auxiliary_process import PendingAuxiliaryStarts
    from .delete_ingress import DeleteAdmissions


MIN_BATCH_SIZE = 64


@dataclass
class CommandDrain:
    queue: Queue[Command]
    lock: ContextManager
    admissions: DeleteAdmissions
    starts: PendingAuxiliaryStarts[Command]
    file_ids: set[str] = field(default_factory=set, init=False)
    deferred: list[Command] = field(default_factory=list, init=False)
    stopped: set[str] = field(default_factory=set, init=False)
    _deletes: list[Command] = field(default_factory=list, init=False)

    def claim(self, command: Command) -> bool:
        if command.action in DELETE_ACTIONS:
            with self.lock:
                if not self.admissions.claim(command):
                    return False
            self._deletes.append(command)
        return True

    def bind_target(
            self, command: Command, target: str, file: ModelFile | None,
    ) -> tuple[ModelFile | None, bool]:
        if file is None or command.action not in DELETE_ACTIONS:
            return file, True
        if command.delete_guard_name is not None and (
                file.name != command.delete_guard_name or file.file_id != target):
            return None, True
        with self.lock:
            return file, self.admissions.matches(command, file.file_id)

    def release(self, command: Command) -> None:
        if command.action in DELETE_ACTIONS:
            with self.lock:
                self.admissions.release(command)

    def resume_delete_proofs(self) -> None:
        with self.lock:
            for command, proof in self.admissions.take_proofs(resume=True):
                self.file_ids.add(proof.file_id)
                self.queue.put(command)

    def commands(self, reject: Callable[[Command], None]) -> Iterator[tuple[Command, str | None]]:
        # Process the prepared handoffs and allow short reentrant chains to
        # settle. Continuous refills must still yield to the model.
        for _ in range(max(self.queue.qsize(), MIN_BATCH_SIZE)):
            try:
                command = self.queue.get_nowait()
            except Empty:
                break
            yield command, None
        # A Stop admitted during the batch precedes only overlapping starts.
        if self.starts.file_ids():
            with self.queue.mutex:
                stops = tuple(cmd.filename for cmd in self.queue.queue if cmd.action is Command.Action.STOP)
            yield from self.starts.resume(monotonic(), self.file_ids, reject, stops=stops)

    def finish(self, pending: set[str], folder_writes: Iterable[str]) -> None:
        '''Return deferred work even when a later command or callback raised.'''
        parked = self.starts.file_ids()
        parked.update(folder_writes)
        with self.lock:
            for command in self.deferred:
                self.admissions.requeue(command)
                self.queue.put(command)
            parked.update(proof.file_id for command, proof in self.admissions.parked_proofs()
                          if command.auto_purge is None)
            for command in self._deletes:
                self.admissions.release(command, dispatch_only=True)
        pending.difference_update(self.file_ids - parked)
