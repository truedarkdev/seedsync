'''Own the commands and temporary file reservations for one scheduler turn.'''

from __future__ import annotations

from contextlib import contextmanager, suppress
from dataclasses import dataclass, field
from queue import Empty, Queue
from threading import Event
from time import monotonic
from typing import TYPE_CHECKING, Callable, ContextManager, Generic, Iterable, Iterator, Protocol, TypeVar

from model import ModelFile

from .observed_lock import HOLD_LIMIT_NS, ObservedLock
from .queue_trace import readiness_fields

from . import command_trace
from .auxiliary_process import auxiliary_unavailable
from .collision_work import RetryFirstClaim
from .command import Command
from .command_reply import (CallbackObservation, CommandRecorder, CommandReject, CommandReply,
                            command_dequeued_details)
from .delete_ingress import DELETE_ACTIONS, DeleteAdmissionKind, canonical_delete_identity, publish_delete_ingress_decision
from .placement_commands import command_affects_transfer_paths
from .pair_work import scoped_id
from .queue_admission import QUEUE_ADMISSION_CHANGED, RootQueueGuard

if TYPE_CHECKING:
    from logging import Logger

    from .auxiliary_process import PendingAuxiliaryStarts
    from .child_resume import ChildResumeOwner
    from .collision_work import CollisionWork
    from .delete_ingress import DeleteAdmissions
    from .delete.auto_purge import AutoPurgeCandidates
    from .folder_write_lifecycle import FolderWrites
    from .pair_work import PairWork
    from .queue_dispatch_registry import QueueDispatchRegistry
    from .queue_resets import QueueResets
    from .queue_retry import DeferredQueueRetries, JoinedQueueHandoff
    from .queue_retry_scheduler import QueueRetryScheduler
    from .retry_move import RetryMoveCoordinator
    from .startup_resume import StartupRecoveryOwners


MIN_BATCH_SIZE = 64
AUXILIARY_ACTIONS = (Command.Action.EXTRACT, Command.Action.VALIDATE)
_FolderLaunch = TypeVar("_FolderLaunch")
_Failure = tuple[str, int]
_BUSY = ("Controller is busy", 503)


@dataclass(frozen=True, slots=True)
class SelectedCommand:
    command: Command
    file: ModelFile
    file_id: str
    joined: JoinedQueueHandoff | None
    cancel_retry_claim: Event | None


@dataclass
class CommandDrain(Generic[_FolderLaunch]):
    queue: Queue[Command]
    lock: ContextManager
    admissions: DeleteAdmissions
    starts: PendingAuxiliaryStarts[Command]
    read_target: Callable[[str], ModelFile | None]
    read_generation: Callable[[], int]
    work: PairWork
    collisions: CollisionWork
    placement_busy: Callable[[Command, ModelFile], bool]
    collision_overlaps: Callable[[str, str | None], bool]
    folder_writes: FolderWrites[_FolderLaunch, Command] | None = None
    resets: QueueResets | None = None
    link_reserved: Callable[[object], bool] | None = None
    pending_stage: Callable[[Command, ModelFile], bool] | None = None
    file_ids: set[str] = field(default_factory=set, init=False)
    deferred: list[Command] = field(default_factory=list, init=False)
    stopped: set[str] = field(default_factory=set, init=False)
    _deletes: list[Command] = field(default_factory=list, init=False)
    _target: tuple[str, int | None, ModelFile | None] = field(default=("", None, None), init=False)

    def claim(self, command: Command) -> bool:
        if self.resets is not None and self.resets.pending and (file := self.resolve_target()) is not None:
            if self.resets.overlaps(file.full_path, file.path_pair_id):
                self.deferred.append(command)
                return False
        if self.folder_writes and (file := self.resolve_target()) is not None:
            root = ModelFile.build_file_id(file.full_path.split("/", 1)[0], file.path_pair_id)
            if self.folder_writes.park(root, command, stop=command.action is Command.Action.STOP):
                return False
        if command.action in DELETE_ACTIONS:
            with self.lock:
                if not self.admissions.claim(command):
                    return False
            self._deletes.append(command)
        return True

    def resolve_target(self, *, exact: str | None = None) -> ModelFile | None:
        """Reuse this command's lookup and check the reserved identity at dispatch."""
        generation = self.read_generation()
        name, observed_generation, file = self._target
        if observed_generation != generation:
            file = self.read_target(name)
            self._target = name, generation, file
        return file if exact is None or (file is not None and file.file_id == exact) else None

    @staticmethod
    def guarded_queue(file_id: str, pending: QueueDispatchRegistry) -> _Failure | None:
        dispatch = pending.get(file_id) if pending else None
        if dispatch is not None and (guard := dispatch.queue_guard) is not None:
            return f"This {guard.target} Queue is already awaiting transfer admission", 409
        return None

    def bind_target(
        self, command: Command, children: ChildResumeOwner,
        pending: QueueDispatchRegistry, *, logger: Logger | None = None,
    ) -> tuple[ModelFile | None, _Failure | None]:
        """Bind the current target before revoking any overlapping resume custody."""
        startup_queue = command.action is Command.Action.QUEUE and command.origin == "startup_recovery"
        ingress = ((command.action.name, command.filename, command.delete_identity)
                   if not startup_queue and command_affects_transfer_paths(command) else None)
        resolved = None
        try:
            timing = None
            with suppress(Exception):
                timing = command_trace.dequeue(command, None, None)
            if logger is not None:
                with suppress(Exception):
                    logger.info("Received command {} for file {}".format(str(command.action), command.filename))
            file = self.resolve_target()
            if file is not None and command.action in DELETE_ACTIONS:
                file_id = file.file_id
                if command.delete_guard_name is not None and (
                        file.name != command.delete_guard_name or file_id != self._target[0]):
                    file = None
                else:
                    with self.lock:
                        if not self.admissions.matches(command, file_id):
                            return file, _BUSY
            elif (file is not None and command.action is Command.Action.QUEUE and pending
                    and (failure := self.guarded_queue(file.file_id, pending)) is not None):
                ingress = None
                return file, failure
            command_trace.stamp(timing, "model_resolved_ns")
            if ingress is not None and file is not None:
                resolved = file.full_path, file.path_pair_id
            return file, None
        finally:
            # Unresolved commands and failed Delete binds still revoke the captured lexical scope.
            if ingress is not None:
                children.revoke(pending, ingress, resolved)

    def queue_target(
        self, selected: SelectedCommand, pending: QueueDispatchRegistry, retries: DeferredQueueRetries,
    ) -> tuple[ModelFile | None, _Failure | None]:
        if selected.joined is not None and not retries.can_resume(selected.joined):
            return None, None
        file = self.resolve_target(exact=selected.file_id)
        if file is None:
            return None, (f"File '{selected.command.filename}' not found", 404)
        return file, self.guarded_queue(selected.file_id, pending)

    def queue_conflict(self, file: ModelFile, recovering: StartupRecoveryOwners) -> _Failure | None:
        if recovering.conflicts(file.file_id, file.full_path, file.path_pair_id):
            return QUEUE_ADMISSION_CHANGED.message, QUEUE_ADMISSION_CHANGED.status
        # A manual deletion keeps the selected physical target until its
        # outcome is joined. Auto-purge is cancelled before Queue can proceed.
        action = Command.Action.DELETE_LOCAL
        if not self.admissions.pending(file.file_id, action):
            return None
        with self.lock:
            self.admissions.cancel_auto_purge(file.file_id, action)
            if self.admissions.pending(file.file_id, action):
                return "Local deletion is still pending; Queue was rejected", 409
        return None

    def selections(
            self, children: ChildResumeOwner, pending: QueueDispatchRegistry, retries: DeferredQueueRetries, *,
            reject: Callable[[Command, str, int, ModelFile | None], None], retry_ready: Callable[[Command], bool],
            refreshing: bool, read_runtime_error: Callable[[], str | None],
            record: CommandRecorder, record_ingress: Callable[[object, str], None], logger: Logger | None = None,
    ) -> Iterator[SelectedCommand]:
        """Claim and reserve each current selection before yielding its action to dispatch."""
        def reject_start(command: Command) -> None:
            reject(command, auxiliary_unavailable(command), 503, None)

        for command, resumed_id in self.commands(reject_start):
            action = command.action
            if self.link_reserved is not None and (
                    self.link_reserved(self._target[0]) or self.link_reserved(command.filename)
                    or ((target := self.resolve_target()) is not None and self.link_reserved(target.file_id))):
                if command.origin == "startup_recovery":
                    self.deferred.append(command)
                else:
                    reject(command, *_BUSY, self.resolve_target())
                continue
            if action is Command.Action.STOP and pending and (file := self.resolve_target()) is not None:
                # Keep Stop behind its root's admission, including a file
                # awaiting an independent storage check on the worker.
                root = ModelFile.build_file_id(file.full_path.split("/", 1)[0], file.path_pair_id)
                earlier = pending.get(root)
                if earlier is not None and isinstance(earlier.queue_guard, RootQueueGuard):
                    self.deferred.append(command)
                    continue
            if action is Command.Action.RETRY_MOVE and not retry_ready(command):
                continue
            joined = None
            if action is Command.Action.QUEUE:
                joined = retries.handoff(command)
                if joined is not None and not retries.can_resume(joined):
                    continue
                if (failure := self.guarded_queue(command.filename, pending)) is not None:
                    reject(command, *failure, None)
                    continue
                # Optional ingress tracing must not interfere with target binding.
                with suppress(BaseException):
                    record_ingress(getattr(command, "queue_ingress_token", None), "dequeued")
            file, failure = self.bind_target(command, children, pending, logger=logger)
            if failure is not None:
                reject(command, *failure, file)
                continue
            with suppress(Exception):
                size = None
                with suppress(AttributeError, NotImplementedError):
                    size = self.queue.qsize()
                record(command, "command_dequeued", command_dequeued_details(command, file, size), file=file)
            if joined is not None and not retries.can_resume(joined):
                continue
            runtime_error = read_runtime_error()
            if file is None:
                reject(command, f"File '{command.filename}' not found", 404, None)
                continue
            if runtime_error is not None:
                reject(command, runtime_error, 503, file)
                continue
            if refreshing and action is Command.Action.QUEUE and command.origin == "manual" and file.is_dir:
                self.deferred.append(command)
                continue
            file_id, pair_id = file.file_id, file.path_pair_id
            stop = action is Command.Action.STOP
            if (not stop and action is not Command.Action.RETRY_MOVE and self.pending_stage is not None
                    and self.pending_stage(command, file)):
                # Refuse before a replay can supersede an existing move claim.
                verb = action.name.replace("_", " ").title()
                reject(command, f"Transfer is still pending or active; {verb} was rejected", 409, file)
                continue
            if not stop and self.placement_busy(command, file):
                if action is Command.Action.QUEUE and command.origin == "startup_recovery" and file.is_dir:
                    # An internal Queue has no caller to retry a 409. Join the
                    # next drain and read Stage and Final again after settlement.
                    command.saved_folder_result = None
                    self.deferred.append(command)
                    continue
                reject(command, "A child move is awaiting durable settlement", 409, file)
                continue
            if not self.work.begin_dispatch(file_id, pair_id, self.file_ids):
                reject(command, "Path pair relocation is in progress", 409, file)
                continue
            preparation, settlement = self.collisions.preparation, self.collisions.settlement
            owner = preparation.intent.file_id if preparation is not None else settlement.claim.file_id if settlement is not None else None
            if (owner is not None and action not in (Command.Action.QUEUE, Command.Action.RETRY_MOVE)
                    and (not stop or owner != file_id) and (action is not Command.Action.DELETE_LOCAL or preparation is not None)
                    and self.collision_overlaps(file.full_path, pair_id)):
                reject(command, "Collision custody is still pending", 409, file)
                continue
            if ((resumed_id is not None and file_id != resumed_id) or
                    (action not in AUXILIARY_ACTIONS and self.starts.control_scope(file, self.file_ids, reject_start, stop=stop))):
                reject(command, *_BUSY, file)
                continue
            cancel_retry = None
            if stop and preparation is not None and isinstance(preparation.intent, RetryFirstClaim) and owner == file_id:
                cancel_retry = preparation.cancelled
            yield SelectedCommand(command, file, file_id, joined, cancel_retry)

    @staticmethod
    def cancel_selected_retry(selected: SelectedCommand, supersede: Callable[[str], None]) -> None:
        if selected.command.action is not Command.Action.RETRY_MOVE:
            supersede(selected.file_id)
        if selected.cancel_retry_claim is not None:
            selected.cancel_retry_claim.set()

    def reject(self, command: Command, *, queue_failed: Callable[[], None], retry_cancel: Callable[[Command], None]) -> None:
        action = command.action
        if action in DELETE_ACTIONS:
            self.release(command)
        elif action is Command.Action.RETRY_MOVE:
            retry_cancel(command)
        elif action is Command.Action.QUEUE:
            queue_failed()

    def release(self, command: Command) -> None:
        if command.action in DELETE_ACTIONS:
            with self.lock:
                self.admissions.release(command)

    def resume_delete_proofs(self) -> None:
        if not self.admissions.has_waiters():
            return
        with self.lock:
            for command, proof in self.admissions.take_proofs(resume=True):
                self.file_ids.add(proof.file_id)
                self.queue.put(command)

    def commands(self, reject: Callable[[Command], None]) -> Iterator[tuple[Command, str | None]]:
        """Yield commands after claiming their turn, including resumed starts."""
        for _ in range(max(self.queue.qsize(), MIN_BATCH_SIZE)):
            try:
                command = self.queue.get_nowait()
            except Empty:
                break
            name = command.delete_identity if command.action in DELETE_ACTIONS else command.filename
            self._target = name, None, None
            if self.claim(command):
                yield command, None
        # A Stop admitted during the batch precedes only overlapping starts.
        if self.starts.file_ids():
            with self.queue.mutex:
                stops = tuple(cmd.filename for cmd in self.queue.queue if cmd.action is Command.Action.STOP)
            for command, resumed_id in self.starts.resume(monotonic(), self.file_ids, reject, stops=stops):
                self._target = command.filename, None, None
                if self.claim(command):
                    yield command, resumed_id

    def finish(self) -> None:
        '''Return deferred work even when a later command or callback raised.'''
        if not (self.file_ids or self.deferred or self._deletes):
            return
        parked = self.starts.file_ids() | set(self.folder_writes or ())
        if self.resets is not None:
            parked.update(self.resets.pending)
        if self.deferred or self._deletes or self.admissions.has_waiters():
            self._finish_deletes(parked)
        self.work.dispatching.difference_update(self.file_ids - parked)

    def _finish_deletes(self, parked: set[str]) -> None:
        with self.lock:
            for command in self.deferred:
                self.admissions.requeue(command)
                self.queue.put(command)
            parked.update(proof.file_id for command, proof in self.admissions.parked_proofs()
                          if command.auto_purge is None)
            for command in self._deletes:
                self.admissions.release(command, dispatch_only=True)


def ingress_refusal(command: Command, startup_error: str | None, runtime_error: Callable[[], str | None],
                    observed_locks: Iterable[object], logger: Logger) -> CommandReply | None:
    if startup_error is not None:
        with suppress(Exception):
            logger.warning("Rejecting command because controller startup config is incomplete: %s", startup_error)
        return CommandReply(startup_error, 400)
    if (error := runtime_error()) is not None:
        return CommandReply(error, 503)
    if command.callbacks and any(isinstance(lock, ObservedLock) and lock.overdue_for_caller()
                                 for lock in observed_locks):
        return CommandReply(*_BUSY)
    return None



@dataclass
class CommandSequence:
    """A monotonic invalidation witness shared by admission and peer progress."""

    value: int = 0


@dataclass(frozen=True)
class CommandIngress:
    sequence: CommandSequence
    lock: ContextManager
    queue: Queue[Command]
    work: PairWork
    deletes: DeleteAdmissions
    purge: AutoPurgeCandidates
    logger: Logger
    waiter_limit: int
    backlog_limit: int

    def admit(
            self, command: Command, timing: dict[str, object] | None, *,
            read_target: Callable[[str], ModelFile],
            phase: Callable, readiness: Callable,
            wake: Callable[[], None], record: CommandRecorder,
            trace_reply: Callable[[CallbackObservation], None],
    ) -> None:
        if getattr(command, "flow_id", None) is None:
            command_trace.stamp(timing, "flow_id_lock_attempt_ns")
            with self._admission(command, trace_reply) as admitted:
                if not admitted:
                    return
                command_trace.stamp(timing, "flow_id_lock_acquired_ns")
                self.sequence.value += 1
                action = getattr(command.action, "name", str(command.action)).lower()
                command.flow_id = f"cmd:{action}:{command.filename}:{self.sequence.value}"
        deletion = command.action in DELETE_ACTIONS
        identity = canonical_delete_identity(command, read_target) if deletion else command.filename
        scope = scoped_id(identity)
        if scope is not None and self.work.reserved(scope[0]):
            CommandReply("Path pair relocation is in progress", 409).notify(command, trace_reply)
            return
        if deletion:
            command_trace.stamp(timing, "flow_lock_attempt_ns")
            with self._admission(command, trace_reply) as admitted:
                if not admitted:
                    return
                command_trace.stamp(timing, "flow_lock_acquired_ns")
                decision = self.deletes.admit(
                    command, identity, waiter_limit=self.waiter_limit, backlog_limit=self.backlog_limit,
                )
                if decision.kind is DeleteAdmissionKind.ENQUEUE:
                    depth = self._put(command, timing, phase, readiness)
            if decision.kind is not DeleteAdmissionKind.ENQUEUE:
                command_trace.stamp(timing, "admission_complete_ns")
                if command.auto_purge is not None and decision.kind is DeleteAdmissionKind.BACKLOG_FULL:
                    self.purge.defer(command.auto_purge.pair, command.delete_identity)
                publish_delete_ingress_decision(command, decision, self._size, self.logger, record)
                return
        else:
            depth = self._put(command, timing, phase, readiness)
        command_trace.stamp(timing, "admission_complete_ns")
        wake()
        with suppress(Exception):
            record(command, "command_queued", {
                "command": command.action.name, "origin": command.origin, "file_name": command.filename,
                "queue_size": depth,
            })

    @contextmanager
    def _admission(self, command: Command, trace_reply: Callable[[CallbackObservation], None]) -> Iterator[bool]:
        if not command.callbacks or not isinstance(self.lock, ObservedLock):
            with self.lock:
                yield True
            return
        if not self.lock.acquire(timeout=HOLD_LIMIT_NS / 1_000_000_000):
            CommandReply("Controller is busy", 503).notify(command, trace_reply)
            yield False
            return
        try:
            yield True
        finally:
            self.lock.release()

    def _size(self) -> int | None:
        with suppress(NotImplementedError, AttributeError):
            return self.queue.qsize()
        return None

    def _put(self, command: Command, timing: dict[str, object] | None,
             phase: Callable, readiness: Callable) -> int | None:
        if command.action is Command.Action.STOP:
            # Placement checks the captured identity while holding queue.mutex.
            _ = command.placement_command
        command_trace.stamp(timing, "queue_put_start_ns")
        self.queue.put(command)
        try:
            queued = command.action is Command.Action.QUEUE
            if queued:
                with suppress(BaseException):
                    phase(getattr(command, "queue_ingress_token", None), "queue_put")
            command_trace.stamp(timing, "queue_put_ns")
            depth = self._size()
            if queued:
                with command_trace.recording(timing, "queue_readiness"):
                    readiness(command.filename, "queue_admission", readiness_fields(
                        "admission", origin="auto_queue" if command.origin == "auto_queue" else "manual",
                        accepted=True, queue_depth=depth if type(depth) is int else 0,
                        queue_depth_known=type(depth) is int,
                    ))
            return depth
        except Exception:
            return self._size()


class ResumeFolderWrites(Protocol):
    def __call__(self, file_ids: set[str], stopped: set[str], deliveries: list[Callable[[], None]],
                 reject: CommandReject) -> None: ...


class CommandDispatch(Protocol):
    def __call__(self, selected: SelectedCommand, drain: CommandDrain, retries: DeferredQueueRetries,
                 reject: CommandReject) -> None: ...


@dataclass(frozen=True)
class CommandTurn(Generic[_FolderLaunch]):
    """Give admitted commands precedence over resumed copies and parked starts."""

    drain: CommandDrain[_FolderLaunch]
    queues: QueueRetryScheduler
    pending: QueueDispatchRegistry
    children: ChildResumeOwner
    retry_moves: RetryMoveCoordinator
    record: CommandRecorder

    def execute(
            self, deliveries: list[Callable[[], None]], *,
            runtime_error: Callable[[], str | None], retire_startup: Callable[[str], None],
            resume_folders: ResumeFolderWrites, reconcile_pending: Callable[[], None],
            retry_ready: Callable[[Command], bool], resume_retries: Callable[[], Iterable[Command]],
            refresh_pending: Callable[[], bool], supersede_copy: Callable[[str], None],
            record_ingress: Callable[..., None], dispatch: CommandDispatch, join_proofs: Callable[[], None],
    ) -> None:
        drain, queues = self.drain, self.queues

        def reject(command: Command, message: str, status: int = 400, file: ModelFile | None = None) -> None:
            def retire_queue() -> None:
                if command.origin == "startup_recovery":
                    retire_startup(command.filename)
                retries.reject(command, file.file_id if file else None, status, queues.retire)

            drain.reject(command, queue_failed=retire_queue, retry_cancel=self.retry_moves.reject)
            CommandReply(message, status).reject_dispatch(
                command, file, queues.logger, self.record, trace=queues.replies.observation,
                callback_failed=queues.replies.callback_failed,
            )

        try:
            join_proofs()
            reconcile_pending()
            retries = queues.prepare()
            drain.resume_delete_proofs()
            refreshing = refresh_pending()
            resume_folders(drain.file_ids, drain.stopped, deliveries, reject)
            for continuation in resume_retries():
                drain.queue.put(continuation)
            for selected in drain.selections(
                    self.children, self.pending, retries, reject=reject, retry_ready=retry_ready,
                    refreshing=refreshing, read_runtime_error=runtime_error, record=self.record,
                    record_ingress=record_ingress, logger=queues.logger,
            ):
                drain.cancel_selected_retry(selected, supersede_copy)
                dispatch(selected, drain, retries, reject)
        finally:
            drain.finish()
