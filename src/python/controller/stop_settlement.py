"""Own one Stop result and the transfer evidence required to settle it."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timedelta
import time
from typing import TYPE_CHECKING, Callable, Iterable, Mapping, Optional, Protocol, Sequence

from .transfer_inventory import StopCensus

if TYPE_CHECKING:
    from .lftp_operation_settlement import LftpOperation
    from .download_start_lifecycle import DownloadStartLifecycleEntry
    from .queue_dispatch_registry import PendingQueueDispatch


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

    def take_callbacks(self) -> Optional[list[StopCallback]]:
        callbacks, self.callbacks = self.callbacks, None
        return callbacks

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


@dataclass(frozen=True, slots=True)
class StopObserver:
    """Apply the same ownership and deadline rules at poll scheduling and consumption."""

    current: Callable[[LftpOperation], bool]
    expire: Callable[[LftpOperation], None]
    settle: Callable[[LftpOperation, bool, str, int], None]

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
