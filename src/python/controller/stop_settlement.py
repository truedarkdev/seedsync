"""Own one Stop result and the transfer evidence required to settle it."""

from __future__ import annotations

from contextlib import suppress
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from functools import partial
import time
from typing import TYPE_CHECKING, Callable, Iterable, Mapping, Optional, Protocol, Sequence

from . import stop_trace
from .controller_persist import FolderIntentWrite
from .transfer_inventory import StopCensus

if TYPE_CHECKING:
    from logging import Logger

    from model import ModelFile

    from .command_reply import CommandRecorder
    from .command import Command

    from .download_start_lifecycle import DownloadStartLifecycle, DownloadStartLifecycleEntry
    from .lftp_operation_settlement import LftpOperation
    from .queue_dispatch_registry import PendingQueueDispatch, QueueDispatchRegistry
    from .stop_command import StopLaunch


class StopCallback(Protocol):
    def on_success(self) -> None: ...

    def on_failure(self, error: str, error_code: int = 400) -> None: ...


@dataclass(frozen=True)
class StopAdmission:
    """The exact state displaced when a Stop takes ownership of its target."""

    marker_before: bool
    folder_resume: Optional[tuple[str, tuple[str, str]]] = None
    dispatch: Optional[PendingQueueDispatch] = None
    download_start: Optional[DownloadStartLifecycleEntry] = None
    predecessor_sequence: int | None = None
    durable_folder_stop: bool = False

    def rollback(
            self, file_id: str, sequence: int, markers: set[str], pending: QueueDispatchRegistry,
            starts: DownloadStartLifecycle, write_resume: Callable[[str, tuple[str, str]], bool],
    ) -> tuple[bool, bool]:
        before = file_id in markers
        if not self.marker_before:
            markers.discard(file_id)
        if self.folder_resume is not None:
            write_resume(*self.folder_resume)
        if self.dispatch is not None:
            pending.restore(file_id, self.dispatch, rejected_stop=sequence)
        starts.restore_stop(file_id, self.download_start)
        return before, file_id in markers

    def completed_rollback(
            self, intents: Mapping[str, tuple[str, str]], *, backend_outcome: str,
            predecessor_failed: bool,
    ) -> StopAdmission:
        folder = self.folder_resume
        if predecessor_failed:
            return replace(self, dispatch=None, folder_resume=None)
        if folder is not None and (backend_outcome != "rejected" or folder[0] in intents):
            return replace(self, folder_resume=None)
        return self


@dataclass
class StopSettlement:
    # An empty list still owns an unfinished Stop. None marks a consumed result.
    callbacks: Optional[list[StopCallback]]
    admission: StopAdmission = StopAdmission(False)
    remote_path: Optional[str] = None
    pair_id: Optional[str] = None
    is_dir: bool = False
    pending_completion: bool = False
    deadline: Optional[float] = None
    epoch: Optional[int] = None
    waiting: bool = False
    refresh_generation: Optional[int] = None
    lifecycle_epoch: int = 0

    @staticmethod
    def pending_for(
            file_id: str, operations: Iterable[LftpOperation], pending: QueueDispatchRegistry,
            parked: StopSettlement | None,
    ) -> StopSettlement | None:
        for operation in operations:
            if (operation.file_id == file_id and (stop := getattr(operation, "stop", None)) is not None
                    and stop.callbacks is not None and pending.operation_is_current(operation)):
                return stop
        return parked if parked is not None and parked.callbacks is not None else None

    @staticmethod
    def admit_callbacks(callbacks: Sequence[StopCallback],
                        existing: Optional[StopSettlement]) -> tuple[list[StopCallback] | None, list[StopCallback]]:
        """Join an existing Stop or identify the callback owner of a new one."""
        count = len(existing.callbacks or ()) if existing is not None else 0
        available = max(0, 8 - count)
        accepted, rejected = list(callbacks[:available]), list(callbacks[available:])
        if existing is None:
            return accepted, rejected
        if existing.callbacks is not None:
            existing.callbacks.extend(accepted)
        return None, rejected

    @classmethod
    def join_pending(cls, command: Command, file_id: str, operations: Iterable[LftpOperation],
                     pending: QueueDispatchRegistry, parked: StopSettlement | None, logger: Logger) -> bool:
        accepted, rejected = cls.admit_callbacks(command.callbacks, cls.pending_for(file_id, operations, pending, parked))
        cls.notify(rejected, logger, False, "Stop is already pending; retry later", 503)
        if accepted is None:
            return False
        command.callbacks = accepted
        return True

    def take_callbacks(self) -> Optional[list[StopCallback]]:
        callbacks, self.callbacks = self.callbacks, None
        return callbacks

    @staticmethod
    def notify(callbacks: Sequence[StopCallback], logger: Logger, success: bool, message: str = "", status: int = 409) -> None:
        for callback in callbacks:
            try:
                if success:
                    callback.on_success()
                else:
                    callback.on_failure(message, status)
            except Exception:
                with suppress(Exception):
                    logger.warning("Stop callback failed", exc_info=True)

    def settle(
            self, logger: Logger, success: bool, message: str = "", status: int = 409, *,
            finalize_completion: Callable[[], None] | None = None,
    ) -> None:
        callbacks = self.take_callbacks()
        if callbacks is None:
            return
        if success and self.pending_completion and finalize_completion is not None:
            try:
                finalize_completion()
            except Exception:
                success, message, status = False, "Stop outcome could not be finalized", 500
                with suppress(Exception):
                    logger.exception("Unable to finalize stopped completion transaction")
        self.notify(callbacks, logger, success, message, status)

    def deferred_result(
            self, refresh_generation: int | None, lifecycle_epoch: int, refreshing: bool,
    ) -> tuple[list[StopCallback] | None, tuple[str, int] | None]:
        callbacks = self.take_callbacks()
        if refreshing or self.refresh_generation != refresh_generation or self.lifecycle_epoch != lifecycle_epoch:
            return callbacks, ("Stop was superseded", 409)
        return callbacks, None

    def finish_deferred(
            self, file_id: str, refresh_generation: int | None, lifecycle_epoch: int, refreshing: bool,
            context: object, logger: Logger, record: CommandRecorder, clear_validation: Callable[[str], None],
            trace: tuple[Command, ModelFile] | None,
    ) -> None:
        callbacks, failure = self.deferred_result(refresh_generation, lifecycle_epoch, refreshing)
        if callbacks is None:
            return
        if failure is not None:
            self.notify(callbacks, logger, False, *failure)
            return
        stop_trace.transition(
            context, file_id, source="stop", marker_before=self.admission.marker_before, marker_after=True,
            backend_outcome="success", marker_observed=True, rejection_reason="none",
            message="transfer_stop_marker_transition",
        )
        clear_validation(file_id)
        self.publish_success(callbacks, logger, record, trace)

    @classmethod
    def publish_success(cls, callbacks: Sequence[StopCallback], logger: Logger, record: CommandRecorder,
                        trace: tuple[Command, ModelFile] | None = None, mode: str | None = None) -> None:
        cls.notify(callbacks, logger, True)
        if trace is not None:
            command, file = trace
            details = {"command": "STOP", "lifecycle_phase": "dispatch", "completion": "accepted"}
            if mode is not None:
                details["mode"] = mode
            with suppress(Exception):
                record(command, "command_finished", details, file=file)

    def begin_observing(self, epoch: int, now: float) -> None:
        self.waiting = True
        self.deadline = now + 30.0
        self.epoch = epoch

    def expired(self, now: float) -> bool:
        return self.deadline is not None and now >= self.deadline

    def observation_retry_at(self, next_poll_at: Optional[datetime], poll_inflight: bool,
                             retry_seconds: object, now: datetime) -> Optional[datetime]:
        # A submitted poll must be promptly consumed even if its native
        # worker has already returned. A retry applies only after consumption.
        if next_poll_at is not None or poll_inflight:
            return next_poll_at
        if not isinstance(retry_seconds, (int, float)) or retry_seconds <= 0:
            retry_seconds = 1
        return now + timedelta(seconds=retry_seconds)


@dataclass(frozen=True)
class StopRestore:
    """Keep the original Stop result pending while its durable inverse joins."""

    file_id: str
    sequence: int
    stop: StopSettlement
    edit: FolderIntentWrite
    failure: tuple[str, int]
    failed_launch: StopLaunch | None

    @classmethod
    def prepare(
            cls, file_id: str, sequence: int, stop: StopSettlement, admission: StopAdmission,
            failure: tuple[str, int], failed_launch: StopLaunch | None = None,
    ) -> StopRestore | None:
        if not admission.durable_folder_stop or admission.folder_resume is None:
            return None
        folder_id, identity = admission.folder_resume
        edit = FolderIntentWrite(folder_id, identity, (file_id, admission.marker_before))
        return cls(file_id, sequence, stop, edit, failure, failed_launch)

    def is_current(
            self, pending: QueueDispatchRegistry, intents: Mapping[str, tuple[str, str]], markers: set[str],
    ) -> bool:
        return (
            self.edit.file_id not in intents and (self.file_id in markers) == self.stop.admission.marker_before
            and pending.sequence(self.file_id) == self.sequence
        )


@dataclass(frozen=True, slots=True)
class StopObserver:
    """Apply the same ownership and deadline rules at poll scheduling and consumption."""

    current: Callable[[LftpOperation], bool]
    expire: Callable[[LftpOperation], None]
    settle: Callable[[LftpOperation, bool, str, int], None]


    @classmethod
    def bind(
            cls, pending: QueueDispatchRegistry, logger: Logger, consume_completion: Callable[[str], None],
    ) -> StopObserver:
        """One settlement path for poll, command rollback, timeout and shutdown."""
        def settle(operation: LftpOperation, success: bool, message: str = "", status: int = 409) -> None:
            if operation.stop is None:
                return
            finalize = (partial(consume_completion, operation.file_id)
                        if success and operation.file_id is not None else None)
            operation.stop.settle(logger, success, message, status, finalize_completion=finalize)

        def expire(operation: LftpOperation) -> None:
            dispatch = operation.stop.admission.dispatch
            if dispatch is not None and operation.file_id is not None:
                pending.restore(operation.file_id, dispatch)
            settle(operation, False, "Stop outcome remains unknown; retry Stop", 504)

        return cls(pending.operation_is_current, expire, settle)

    def waiting(self, operation: LftpOperation) -> bool:
        stop = getattr(operation, "stop", None)
        if stop is None or not stop.waiting or stop.callbacks is None:
            return False
        if not self.current(operation):
            self.settle(operation, False, "Stop was superseded", 409)
        elif stop.expired(time.monotonic()):
            self.expire(operation)
        else:
            return True
        return False

    def observe(
            self, operations: Iterable[LftpOperation], rows: tuple, healthy: bool, epoch: int,
            complete: object, read_roots: Callable[[], dict[str, tuple[object, object]]],
    ) -> None:
        if healthy is not True or complete is not True or not isinstance(rows, tuple):
            return
        census = None
        bind = bool(rows)
        for operation in operations:
            if not self.waiting(operation):
                continue
            stop = operation.stop
            if stop.epoch is None or epoch < stop.epoch:
                continue
            if bind:
                census = StopCensus.bind(rows, read_roots())
                bind = False
            if not rows or (census is not None and census.proves_absence(stop)):
                self.settle(operation, True, "", 409)
