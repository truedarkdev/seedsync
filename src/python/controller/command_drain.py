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
            self.admissions.release_dispatches()
        pending.difference_update(self.file_ids - parked)
