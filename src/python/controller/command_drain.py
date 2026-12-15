'''Own the commands and temporary file reservations for one scheduler turn.'''

from __future__ import annotations

from dataclasses import dataclass, field
from queue import Empty, Queue
from threading import Event
from time import monotonic
from typing import TYPE_CHECKING, Callable, ContextManager, Generic, Iterator, TypeVar

from model import ModelFile

from .collision_work import RetryFirstClaim
from .command import Command
from .delete_ingress import DELETE_ACTIONS

if TYPE_CHECKING:
    from .auxiliary_process import PendingAuxiliaryStarts
    from .collision_work import CollisionWork
    from .delete_ingress import DeleteAdmissions
    from .folder_write_lifecycle import FolderWrites
    from .pair_work import PairWork


MIN_BATCH_SIZE = 64
AUXILIARY_ACTIONS = (Command.Action.EXTRACT, Command.Action.VALIDATE)
_FolderLaunch = TypeVar("_FolderLaunch")


@dataclass(frozen=True)
class CommandAdmission:
    failure: tuple[str, int] | None = None
    deferred: bool = False
    cancel_retry_claim: Event | None = None


@dataclass
class CommandDrain(Generic[_FolderLaunch]):
    queue: Queue[Command]
    lock: ContextManager
    admissions: DeleteAdmissions
    starts: PendingAuxiliaryStarts[Command]
    read_target: Callable[[str], ModelFile | None]
    work: PairWork
    collisions: CollisionWork
    placement_busy: Callable[[Command, ModelFile], bool]
    collision_overlaps: Callable[[str, str | None], bool]
    folder_writes: FolderWrites[_FolderLaunch, Command] | None = None
    file_ids: set[str] = field(default_factory=set, init=False)
    deferred: list[Command] = field(default_factory=list, init=False)
    stopped: set[str] = field(default_factory=set, init=False)
    _deletes: list[Command] = field(default_factory=list, init=False)
    _target: tuple[str, int | None, ModelFile | None] = field(default=("", None, None), init=False)

    def claim(self, command: Command, generation: int) -> bool:
        if self.folder_writes and (file := self.resolve_target(generation)) is not None:
            root = ModelFile.build_file_id(file.full_path.split("/", 1)[0], file.path_pair_id)
            if self.folder_writes.park(root, command, stop=command.action is Command.Action.STOP):
                return False
        if command.action in DELETE_ACTIONS:
            with self.lock:
                if not self.admissions.claim(command):
                    return False
            self._deletes.append(command)
        return True

    def resolve_target(self, generation: int, *, exact: str | None = None) -> ModelFile | None:
        """Reuse this command's lookup and check the reserved identity at dispatch."""
        name, observed_generation, file = self._target
        if observed_generation != generation:
            file = self.read_target(name)
            self._target = name, generation, file
        return file if exact is None or (file is not None and file.file_id == exact) else None

    def bind_target(self, command: Command, generation: int) -> tuple[ModelFile | None, bool]:
        file = self.resolve_target(generation)
        if file is None or command.action not in DELETE_ACTIONS:
            return file, True
        if command.delete_guard_name is not None and (
                file.name != command.delete_guard_name or file.file_id != self._target[0]):
            return None, True
        with self.lock:
            return file, self.admissions.matches(command, file.file_id)

    def admit_selected(
            self, command: Command, file: ModelFile, resumed_id: str | None, reject_start: Callable[[Command], None], *,
            refreshing: bool,
    ) -> CommandAdmission:
        """Apply turn-owned gates in order, reading physical authority only when needed."""
        action, file_id, pair_id = command.action, file.file_id, file.path_pair_id
        stop = action is Command.Action.STOP
        if refreshing and action is Command.Action.QUEUE and command.origin == "manual" and file.is_dir:
            self.deferred.append(command)
            return CommandAdmission(deferred=True)
        if not stop and self.placement_busy(command, file):
            return CommandAdmission(("A child move is awaiting durable settlement", 409))
        if not self.work.begin_dispatch(file_id, pair_id, self.file_ids):
            return CommandAdmission(("Path pair relocation is in progress", 409))
        preparation, settlement = self.collisions.preparation, self.collisions.settlement
        owner = preparation.intent.file_id if preparation is not None else settlement.claim.file_id if settlement is not None else None
        if (owner is not None and action not in (Command.Action.QUEUE, Command.Action.RETRY_MOVE)
                and (not stop or owner != file_id) and (action is not Command.Action.DELETE_LOCAL or preparation is not None)
                and self.collision_overlaps(file.full_path, pair_id)):
            return CommandAdmission(("Collision custody is still pending", 409))
        if ((resumed_id is not None and file_id != resumed_id) or
                (action not in AUXILIARY_ACTIONS and self.starts.control_scope(file, self.file_ids, reject_start, stop=stop))):
            return CommandAdmission(("Controller is busy", 503))
        if stop and preparation is not None and isinstance(preparation.intent, RetryFirstClaim) and owner == file_id:
            return CommandAdmission(cancel_retry_claim=preparation.cancelled)
        return CommandAdmission()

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
            name = command.delete_identity if command.action in DELETE_ACTIONS else command.filename
            self._target = name, None, None
            yield command, None
        # A Stop admitted during the batch precedes only overlapping starts.
        if self.starts.file_ids():
            with self.queue.mutex:
                stops = tuple(cmd.filename for cmd in self.queue.queue if cmd.action is Command.Action.STOP)
            for command, resumed_id in self.starts.resume(monotonic(), self.file_ids, reject, stops=stops):
                self._target = command.filename, None, None
                yield command, resumed_id

    def finish(self) -> None:
        '''Return deferred work even when a later command or callback raised.'''
        parked = self.starts.file_ids() | set(self.folder_writes or ())
        with self.lock:
            for command in self.deferred:
                self.admissions.requeue(command)
                self.queue.put(command)
            parked.update(proof.file_id for command, proof in self.admissions.parked_proofs()
                          if command.auto_purge is None)
            for command in self._deletes:
                self.admissions.release(command, dispatch_only=True)
        self.work.dispatching.difference_update(self.file_ids - parked)
