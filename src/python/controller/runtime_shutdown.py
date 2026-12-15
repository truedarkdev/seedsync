"""Close worker admission and settle accepted work in ownership order."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from contextlib import AbstractContextManager
from dataclasses import dataclass
from queue import Queue
from typing import TYPE_CHECKING

from .auxiliary_process import auxiliary_unavailable
from .queue_dispatch_registry import PendingQueueDispatch

if TYPE_CHECKING:
    from common import MultiprocessingLogger
    from .command import Command
    from .command_cleanup import CommandProcess, CommandProcesses
    from .lftp_operation_owner import LftpOperationOwner
    from .lftp_operation_settlement import LftpOperation
    from .move_reservations import MoveReservations
    from .observed_lock import ControllerLockMonitor
    from .path_pair_runtime import PathPairRuntime, RetiredPathPairScanners
    from .process_shutdown import ProcessShutdown, _AuxiliaryShutdown, _Closeable, _NativeOwner, _TransferBackend
    from .queue_retry import DeferredQueueIntent
    from .retry_move import RetryMoveCoordinator


STOP_UNAVAILABLE = "Stop outcome unavailable during shutdown"
QUEUE_UNAVAILABLE = "transfer backend is shutting down"
RETRY_UNAVAILABLE = "Move retry outcome unavailable during shutdown"


@dataclass(frozen=True)
class TransferShutdown:
    owner: LftpOperationOwner
    backend: Callable[[], _TransferBackend]
    deferred: Callable[[], Mapping[str, DeferredQueueIntent]]
    settle_stop: Callable[[LftpOperation, bool, str, int], None]
    reject_queue: Callable[[Command, str, int], None]

    def _settle(self, shutdown: ProcessShutdown) -> None:
        for intent in tuple(self.deferred().values()):
            if intent.stop_settlement is not None:
                intent.stop_settlement.settle(shutdown.logger, False, STOP_UNAVAILABLE, 503)
        for operation in self.owner.operations():
            if getattr(operation, "stop", None) is not None:
                self.settle_stop(operation, False, STOP_UNAVAILABLE, 503)
            dispatch = getattr(operation, "pending_dispatch", None)
            if operation.action == "queue" and isinstance(dispatch, PendingQueueDispatch):
                if (guarded := dispatch.take_guard()) is not None:
                    self.reject_queue(guarded.command, QUEUE_UNAVAILABLE, 503)

    def close(self, shutdown: ProcessShutdown) -> None:
        shutdown.drain_transfer(self.owner, self.backend(), lambda: self._settle(shutdown))


@dataclass(frozen=True)
class PendingRuntimeCommands:
    processes: CommandProcesses
    lock: Callable[[], AbstractContextManager]
    rollback_delete_stop: Callable[[CommandProcess], None]
    close_folders: Callable[[], None]
    cancel_proofs: Callable[[], None]
    retries: Callable[[], RetryMoveCoordinator]
    attempts: Callable[[], MoveReservations]
    ingress: Callable[[], Queue]
    auxiliary: Callable[[], Iterable[Command]]
    native_directories: Callable[[], list[Command]]

    def seal(self) -> None:
        self.processes.begin_close(self.lock(), self.rollback_delete_stop)

    def settle(
            self, shutdown: ProcessShutdown, work_lock: AbstractContextManager, invalidate_progress: Callable[[], None],
    ) -> None:
        retries = self.retries()
        commands = retries.close(self.attempts().manual())
        invalidate_progress()
        with work_lock:
            commands.extend(self.native_directories())
            commands.extend(retries.close_collision_requests(self.ingress()))
            auxiliary = self.auxiliary()
        for pending, label, error in (
                (commands, "Retry Move callback", lambda _: RETRY_UNAVAILABLE),
                (auxiliary, "auxiliary start callback", auxiliary_unavailable),
        ):
            for command in pending:
                for callback in command.callbacks:
                    shutdown.attempt(label, lambda: callback.on_failure(error(command), 503))

    def close(self, shutdown: ProcessShutdown) -> None:
        shutdown.attempt("local delete proofs", self.cancel_proofs)
        shutdown.attempt("command processes", self.processes.close, shutdown.stop, self.lock())


@dataclass(frozen=True)
class RuntimeWorkClose:
    lock: Callable[[], AbstractContextManager]
    children: Callable[[], _NativeOwner]
    settled_copies: Callable[[], _Closeable]
    stage_reads: Callable[[], _Closeable | None]
    copies: Callable[[], _Closeable | None]
    close_collisions: Callable[[], None]
    invalidate_progress: Callable[[], None]


@dataclass(frozen=True)
class RuntimeWorkersClose:
    capture: Callable[[], PathPairRuntime]
    auxiliary: Callable[[], tuple[_AuxiliaryShutdown | None, _AuxiliaryShutdown | None]]
    retirement: Callable[[], RetiredPathPairScanners | None]
    logs: Callable[[], MultiprocessingLogger | None]
    monitor: Callable[[], ControllerLockMonitor | None]


@dataclass(frozen=True)
class RuntimeShutdown:
    process: ProcessShutdown
    close_refresh: Callable[[], None]
    sampler: Callable[[], _Closeable | None]
    work: RuntimeWorkClose
    commands: PendingRuntimeCommands
    transfer: TransferShutdown
    workers: RuntimeWorkersClose

    def close(self) -> None:
        self.process.exit_runtime(self.close_refresh, self._quiesce, self._close_workers)

    def _quiesce(self, allocated: bool) -> None:
        if (sampler := self.sampler()) is not None:
            self.process.attempt("boundary sampler", sampler.close)
        work = self.work
        children = work.children()

        def seal() -> None:
            if allocated:
                self.commands.seal()

        first_error = None
        for action in (
                seal,
                lambda: self.process.seal_runtime_work(work.lock(), children, work.settled_copies(), work.stage_reads()),
                self.commands.close_folders,
                lambda: self.process.drain_runtime_work(work.copies(), children),
                lambda: self.commands.settle(self.process, work.lock(), work.invalidate_progress),
                work.close_collisions,
        ):
            try:
                action()
            except Exception as error:
                if first_error is None:
                    first_error = error
                else:
                    self.process.logger.exception("Additional runtime shutdown failure")
        if first_error is not None:
            raise first_error

    def _close_workers(self) -> None:
        workers = self.workers
        try:
            self.transfer.close(self.process)
        finally:
            self.commands.close(self.process)
            self.process.close_runtime(
                workers.capture(), *workers.auxiliary(), workers.retirement(), workers.logs(), workers.monitor(),
            )
