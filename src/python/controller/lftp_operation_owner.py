"""Own the single LFTP executor and the receipts it has accepted."""

from __future__ import annotations

from concurrent.futures import CancelledError, Executor, Future, ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime
from logging import Logger
from threading import Lock
from time import monotonic_ns
from typing import TYPE_CHECKING, Callable, Iterator, Literal

import pexpect

from common import native_poll
from lftp import Lftp, LftpError, LftpJobStatusParserError
from transfer.observation import poll_transfers

from .lftp_operation_settlement import (
    LftpCompletion, LftpOperation, LftpSettlementActions, SettledQueueOperation, drain_lftp_operations,
)
from .lftp_status_intake import LftpStatusResult, LftpStatusState
from .lock_observation import status_entry
from .queue_admission import RootQueueGuard

if TYPE_CHECKING:
    from model import ActiveProgressOverlay
    from model.transfer import TransferStatus
    from transfer import RcloneTransferBackend
    from .queue_dispatch_registry import PendingQueueDispatch, QueueDispatchRegistry
    from .stop_settlement import StopSettlement


LftpAction = Literal["queue", "stop", "status", "reconfigure"]


@dataclass(frozen=True)
class LftpCommand:
    action: LftpAction
    run: Callable[[], object]
    file_id: str | None = None
    sequence: int = 0
    dispatch: PendingQueueDispatch | None = None
    stop: StopSettlement | None = None
    can_retry: bool = False


@dataclass(frozen=True)
class LftpExecutionTrace:
    correlation: str | None = None
    observe: Callable[..., None] | None = None
    submitted: Callable[[int | None, RuntimeError | None], None] | None = None
    cancelled: Callable[[], None] | None = None


def _emit(callback: Callable[..., None], *args: object, **kwargs: object) -> None:
    try:
        callback(*args, **kwargs)
    except Exception:
        pass


def poll_lftp_status(backend: Lftp | RcloneTransferBackend, *, private_census: bool, command_correlation: str | None,
                     observe: Callable[..., None] | None) -> LftpStatusResult:
    """Capture status and positive/membership evidence in the same transport turn."""
    if observe is not None:
        _emit(observe, "status_start")
    try:
        result = poll_transfers(backend, private_census, command_correlation)
    except Exception:
        if private_census and observe is not None:
            _emit(observe, "status_finish", {"outcome": "exception"})
        raise
    if observe is not None:
        _emit(observe, "status_finish")
    return result


@dataclass(frozen=True)
class LftpStatusPoll:
    future: Future[object]
    epoch: int | None = None
    correlation: str | None = None
    timing: dict | None = field(default=None, compare=False, repr=False)

    def read(self) -> LftpStatusResult | Exception:
        """Read outside the model lock. A retired failure has no authority either."""
        try:
            result = self.future.result()
            if isinstance(result, LftpStatusResult):
                return result
            return ValueError("Invalid LFTP status result")
        except Exception as error:
            return error


def lftp_executor_exception_family(error: object) -> str:
    if isinstance(error, pexpect.exceptions.TIMEOUT):
        return "timeout"
    if isinstance(error, pexpect.exceptions.EOF):
        return "eof"
    if isinstance(error, TimeoutError):
        return "timeout"
    if isinstance(error, OSError):
        return "os_error"
    if isinstance(error, LftpJobStatusParserError):
        return "parser"
    if isinstance(error, CancelledError):
        return "cancelled"
    if isinstance(error, (RuntimeError, LftpError)):
        return "runtime"
    return "unknown"


@dataclass(frozen=True)
class LftpQueueEvents:
    """Optional observations of one Queue operation through the executor."""

    edge: Callable[..., None] | None
    recovery: Callable[[str, dict[str, object]], None] | None

    def lifecycle(self, event: str) -> None:
        if self.recovery is not None:
            fields = {"classification": "command_error"} if event == "executor_error" else {}
            _emit(self.recovery, event, fields)

    def submitted(self, before: int | None, error: RuntimeError | None, *, unavailable: bool = False) -> None:
        rejected = unavailable or error is not None
        if self.edge is not None and unavailable:
            before = monotonic_ns()
        if self.edge is not None and before is not None:
            _emit(
                self.edge, "submit", "rejected" if rejected else "accepted", monotonic_ns=before,
                submit_return_monotonic_ns=before if unavailable else monotonic_ns(),
                exception_family=lftp_executor_exception_family(error) if error is not None else None,
            )
        self.lifecycle("executor_error" if rejected else "operation_scheduled")

    def worker_started(self) -> None:
        if self.edge is not None:
            _emit(self.edge, "worker_start", "started")
        self.lifecycle("executor_start")

    def worker_terminal(self, outcome: Literal["returned", "error", "cancelled"], error: BaseException | None = None) -> None:
        if self.edge is not None:
            family = "cancelled" if outcome == "cancelled" else None
            if outcome == "error":
                try:
                    family = lftp_executor_exception_family(error)
                except BaseException:
                    family = "unknown"
            _emit(self.edge, "worker_terminal", outcome, exception_family=family)
        self.lifecycle("executor_return" if outcome == "returned" else "executor_error")


class LftpOperationOwner:
    """The controller thread changes ownership; executor callbacks wake it."""

    def __init__(self, wake: Callable[[], None], *, start_fence=None, request_observer=None):
        self._wake = wake
        self.request_observer = request_observer
        self._executor: Executor | None = None
        self._closing = False
        self._start_fence = Lock() if start_fence is None else start_fence
        self._shutdown_started = False
        self._operations: list[LftpOperation] = []
        self._guard_submitted = False
        self._render_due = False
        self._status: LftpStatusPoll | None = None
        self._early_read: LftpStatusPoll | None = None
        self._queue_previews: dict[str, tuple[TransferStatus, ActiveProgressOverlay]] = {}
        self._discarded_previews: tuple[int, dict[str, tuple[TransferStatus, ActiveProgressOverlay]]] | None = None
        self.placement_turn_due = False
        # One weak scheduling witness, never a status or a placement proof.
        self.placement_preview = None
        self.status = LftpStatusState()

    @property
    def closing(self) -> bool:
        return self._closing

    def begin_closing(self) -> None:
        with self._start_fence:
            if self._closing:
                return
            self._closing = True
        # A cancelled Future still belongs to the normal receipt settlement.
        # Neither the executor shutdown nor a callback can start its command.
        for operation in tuple(self._operations):
            operation.future.cancel()
        poll = self._status
        if poll is not None:
            poll.future.cancel()

    def operations(self) -> Iterator[LftpOperation]:
        return iter(self._operations)

    def non_status_file_ids(self, *, except_queue: str | None = None) -> Iterator[str | None]:
        """Yield the native owners, including global operations without a file ID."""
        for operation in self._operations:
            if operation.action != "status" and not (
                    except_queue is not None and operation.action == "queue" and operation.file_id == except_queue
            ):
                yield operation.file_id

    def operation_count(self) -> int:
        return len(self._operations)

    def start_overdue_read(self, start_peer_poll: Callable[[], bool]) -> None:
        """Overlap a due read with the wake following a slow placement turn."""
        if not self._render_due and not self._guard_submitted and self.status.render_overrun is not None:
            if start_peer_poll():
                self._early_read = self._status
                _emit(native_poll.stamp, self.status.native_observation, "overdue_ns")

    def take_guarded_handoff(self, start_peer_poll: Callable[[], bool] | None = None) -> bool:
        """A root Queue guard and a peer poll share one turn before a mandatory render."""
        early, self._early_read = self._early_read, None
        mandatory = self._render_due
        self._render_due = not self._render_due and (
            self._guard_submitted or (early is not None and early is self._status and not early.future.done())
            or (start_peer_poll is not None and start_peer_poll())
        )
        if self._status is not None:
            if mandatory:
                _emit(native_poll.stamp, self.status.native_observation, "mandatory_ns")
            elif self._render_due:
                _emit(native_poll.stamp, self.status.native_observation, "handoff_ns")
        self._guard_submitted = False
        return self._render_due

    def start(self) -> None:
        if self._executor is None and not self.closing:
            self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="seedsync-lftp")

    def submit(self, command: LftpCommand, trace: LftpExecutionTrace, *,
               status_binding: tuple[int, str | None] | None = None) -> bool:
        if self.closing or (command.action == "status" and self._status is not None):
            return False
        self.start()
        executor = self._executor
        if executor is None:
            return False
        # A reset can replace the observation while a retired read still runs.
        timing = self.status.native_observation if command.action == "status" else None

        def start_command() -> object:
            # Future.running() can become true before this invocation enters.
            # Only the worker that crossed this fence may run while closing.
            with status_entry(timing, self._start_fence), self._start_fence:
                if self._closing:
                    raise CancelledError("LFTP operation closed before execution")
            result = command.run()
            if timing is not None:
                _emit(native_poll.stamp, timing, "worker_return_ns")
            return result

        observe = trace.observe
        run = start_command
        if observe is not None:
            def observed_run() -> object:
                _emit(observe, "worker_enter", "running")
                try:
                    result = start_command()
                except BaseException as error:
                    _emit(observe, "worker_exception", "exception", error=error)
                    raise
                _emit(observe, "worker_return", "returned")
                return result

            run = observed_run

        def completed(future: Future[object]) -> None:
            try:
                if timing is not None:
                    _emit(native_poll.stamp, timing, "callback_ns")
                if future.cancelled() and trace.cancelled is not None:
                    _emit(trace.cancelled)
                if command.action == "status" and observe is not None:
                    if future.cancelled():
                        _emit(observe, "harvest", "cancelled", exception_family="cancelled")
                    else:
                        try:
                            error = future.exception()
                        except BaseException as exc:
                            error = exc
                        _emit(observe, "harvest", "error" if error is not None else "accepted", error=error)
            finally:
                self._wake()

        def attempt(*, initial: bool = False) -> Future[object]:
            if self.closing:
                raise RuntimeError("LFTP executor is closing")
            submit = trace.submitted if initial else None
            before = monotonic_ns() if submit is not None else None
            try:
                future = executor.submit(run)
            except RuntimeError as error:
                if submit is not None:
                    _emit(submit, before, error)
                if initial and observe is not None:
                    _emit(observe, "enqueue_failed", "failed", error=error)
                raise
            if submit is not None:
                _emit(submit, before, None)
            if initial and observe is not None:
                _emit(observe, "enqueue_returned", "enqueued")
            future.add_done_callback(completed)
            if command.action == "queue" and command.dispatch is not None and (
                    command.can_retry or command.dispatch.startup_folder_recovery
                    or isinstance(command.dispatch.queue_guard, RootQueueGuard)):
                # Root acceptance retires a pre-confirmation poll. Give the
                # worker one turn before submitting that read or rendering
                # cached peers. A slow send cannot defer another render.
                self._guard_submitted = True
            return future

        if observe is not None:
            _emit(observe, "enqueue_attempt", "attempted")
        try:
            future = attempt(initial=True)
        except RuntimeError:
            return False
        if command.action == "status":
            self.placement_preview = None
            self._queue_previews.clear()
            self._status = LftpStatusPoll(future, *(status_binding or ()), timing=timing)
            if self._discarded_previews is not None and self._discarded_previews[0] != self._status.epoch:
                self._discarded_previews = None
            if timing is not None and self.request_observer is not None:
                _emit(self.request_observer, timing, self._status.epoch, "submitted")
        else:
            self._operations.append(LftpOperation(
                command.action, future, file_id=command.file_id, operation_sequence=command.sequence,
                pending_dispatch=command.dispatch,
                executor_correlation=trace.correlation, stop=command.stop,
                retry_folder_queue=attempt if command.can_retry else None,
            ))
        return True

    def remember_queue_preview(self, poll: LftpStatusPoll, prior: TransferStatus, overlay: ActiveProgressOverlay) -> None:
        """Bind only the already published counter, never the unadopted census."""
        if poll is self._status:
            self._queue_previews[prior.file_id] = prior, overlay

    def discarded_queue_preview(self, key: str, epoch: int) -> tuple[TransferStatus, ActiveProgressOverlay] | None:
        saved = self._discarded_previews
        if not self.closing and saved is not None and saved[0] == epoch:
            return saved[1].get(key)
        return None

    def discard_status(self, *, cancel: bool = False, refresh: bool = False) -> None:
        poll, self._status = self._status, None
        # A replacement poll may start before Queue confirmation. Its
        # submission cannot invalidate a measurement already on screen.
        # Keep that exact preview separate until intake, another discard
        # or cancellation. Never transfer its membership to the new poll.
        self._discarded_previews = None
        if refresh and not cancel and poll is not None and poll.epoch is not None and self._queue_previews:
            self._discarded_previews = poll.epoch, self._queue_previews
        self._queue_previews = {}
        self.placement_preview = None
        self._early_read = None
        if refresh:
            self.status.refresh_at()
        if cancel and poll is not None:
            poll.future.cancel()
        if self.request_observer is not None and poll is not None and poll.timing is not None:
            _emit(self.request_observer, poll.timing, poll.epoch, "cancel_requested" if cancel else "discarded")

    def pending_read(self, epoch: int) -> LftpStatusPoll | None:
        """Observe the binding without claiming a result or marking it harvested."""
        poll = self._status
        return poll if not self.closing and poll is not None and poll.epoch == epoch else None

    def completed_status(self) -> LftpStatusPoll | None:
        poll = self._status
        if poll is None or not poll.future.done() or self._status is not poll:
            if poll is not None and self._status is poll:
                _emit(native_poll.stamp, self.status.native_observation, "pending_ns")
            return None
        # A saved folder can be refused after this turn's command phase.
        # Leave an idle result with its owner until that refusal can retire
        # the saved row or schedule an unsent retry. Keep peer updates live.
        if self._operations and any(
                op.action == "queue" and op.pending_dispatch is not None
                and op.pending_dispatch.startup_folder_recovery and op.future.done()
                and LftpCompletion.harvest(op).failed for op in self._operations):
            result = poll.read()
            if isinstance(result, LftpStatusResult) and result.healthy and result.complete and not result.statuses:
                return None
        _emit(native_poll.stamp, self.status.native_observation, "harvest_ns")
        return poll

    def take_status(self, completed: LftpStatusPoll, epoch: int) -> Literal["accepted", "retired", "epoch_rejected"]:
        """Consume only the completed receipt still owned at the publication fence."""
        if completed is not self._status:
            return "retired"
        self._status = None
        self._queue_previews.clear()
        self._discarded_previews = None
        if self.request_observer is not None and completed.timing is not None:
            _emit(self.request_observer, completed.timing, completed.epoch,
                  "taken" if completed.epoch in (None, epoch) else "epoch_rejected")
        return "accepted" if completed.epoch in (None, epoch) else "epoch_rejected"

    @property
    def status_future(self) -> Future[object] | None:
        poll = self._status
        return poll.future if poll is not None else None

    @property
    def status_correlation(self) -> str | None:
        poll = self._status
        return poll.correlation if poll is not None else None

    def poll_delay(self, now: datetime, *, active: bool, can_poll: bool) -> float | None:
        deadline = self.status.next_poll_at
        if not active:
            if deadline is None:
                return None if self.status.idle_authoritative else 0.0
            return max(0.0, (deadline - now).total_seconds())
        if (deadline is None or self.status.idle_authoritative or self.status.retry_active
                or not can_poll or self.status_future is not None):
            return None
        # A missed poll that could not run this turn must not cause a busy loop.
        return (deadline - now).total_seconds() if deadline > now else None

    def has_pending_work(self) -> bool:
        return self.status_state() == "pending" or any(not item.future.done() for item in self._operations)

    def status_observation(self, poll_due: bool, dispatch_count: int) -> dict[str, object]:
        """Diagnostic counts only. Capture membership before inspecting individual futures."""
        limit = 32
        pending = done = 0
        for operation in tuple(self._operations):
            if operation.action != "queue":
                continue
            try:
                completed = operation.future.done() is True
            except Exception:
                completed = False
            if completed:
                done = min(limit, done + 1)
            else:
                pending = min(limit, pending + 1)
            if pending == done == limit:
                break
        return {
            "poll_due": bool(poll_due),
            "status_future_state": self.status_state(),
            "queue_dispatch_pending_count": min(dispatch_count, limit),
            "lftp_queue_operation_pending_count": pending,
            "lftp_queue_operation_done_count": done,
        }

    def status_state(self) -> Literal["none", "pending", "done"]:
        future = self.status_future
        if future is None:
            return "none"
        try:
            return "done" if future.done() is True else "pending"
        except Exception:
            return "pending"

    def settle(
            self, registry: QueueDispatchRegistry, actions: LftpSettlementActions,
    ) -> list[SettledQueueOperation]:
        self._operations, retired = drain_lftp_operations(self._operations, registry, actions)
        return retired

    def shutdown(
            self, close: Callable[[], object], force_close: Callable[[], object] | None,
            timeout: float, logger: Logger,
    ) -> None:
        if self._shutdown_started:
            return
        self.begin_closing()
        self._shutdown_started = True
        executor, self._executor = self._executor, None
        if executor is None:
            close()
            return
        try:
            try:
                future = executor.submit(close)
            except RuntimeError:
                logger.warning("Lftp executor was already closed during teardown")
                return
            try:
                future.result(timeout=timeout)
            except TimeoutError:
                logger.warning("Lftp executor did not exit within %ss; continuing teardown", timeout)
                if force_close is not None:
                    force_close()
                try:
                    future.result(timeout=0.5)
                except TimeoutError:
                    logger.warning("Lftp executor remained blocked after forced close")
        finally:
            executor.shutdown(wait=False, cancel_futures=True)
