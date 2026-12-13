'''Own the commands and temporary file reservations for one scheduler turn.'''

from __future__ import annotations

from dataclasses import dataclass, field
from queue import Empty, Queue
from time import monotonic
from typing import TYPE_CHECKING, Callable, ContextManager, Iterable, Iterator

from .command import Command

if TYPE_CHECKING:
    from .auxiliary_process import PendingAuxiliaryStarts
    from .delete_ingress import DeleteAdmissions


@dataclass
class CommandDrain:
    queue: Queue[Command]
    lock: ContextManager
    admissions: DeleteAdmissions
    starts: PendingAuxiliaryStarts[Command]
    file_ids: set[str] = field(default_factory=set, init=False)
    deferred: list[Command] = field(default_factory=list, init=False)
    stopped: set[str] = field(default_factory=set, init=False)

    def resume_delete_proofs(self) -> None:
        with self.lock:
            for command, proof in self.admissions.take_proofs(resume=True):
                self.file_ids.add(proof.file_id)
                self.queue.put(command)

    def commands(self, reject: Callable[[Command], None]) -> Iterator[tuple[Command, str | None]]:
        # Ingress Stops must precede newly ready starts. Commands arriving
        # while we resume starts belong to the next turn.
        while True:
            try:
                command = self.queue.get_nowait()
            except Empty:
                break
            yield command, None
        yield from self.starts.resume(monotonic(), self.file_ids, reject)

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
            self.admissions.release_dispatches()
        pending.difference_update(self.file_ids - parked)
