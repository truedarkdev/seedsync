"""Own active one-shot Delete processes and settle their exact receipts."""

from __future__ import annotations

from concurrent.futures import CancelledError, Future, ThreadPoolExecutor
from contextlib import contextmanager, suppress
from dataclasses import dataclass, replace
from functools import partial
from logging import Logger
from multiprocessing import Pipe
from multiprocessing.connection import Connection
from threading import Lock
from time import monotonic
from typing import TYPE_CHECKING, Callable, ContextManager, Iterator, TypeVar

from common import AppOneShotProcess
from common.performance_diagnostics import (
    DURATION_CONTROLLER_CLEANUP_CALLBACKS,
    DURATION_CONTROLLER_CLEANUP_DELETE_LIFECYCLE,
    DURATION_CONTROLLER_CLEANUP_POST_CALLBACK,
    DURATION_CONTROLLER_CLEANUP_PROCESS_PROPAGATION,
    PerformanceDiagnosticsCollector,
)
from lftp import LftpError
from model import ModelFile
from ssh import RemoteRemovePermissionError

from .command import Command
from .command_reply import CommandRecorder, CommandReject, CommandReply
from .file_event import FileEvent
from .command_trace import timing_correlation
from .delete.delete_plan import LocalDeleteProof, local_delete_collision
from .delete.delete_process import DeleteLocalProcess, DeleteProcess
from .delete_ingress import DELETE_ACTIONS, DeleteAdmissions, LocalDeletePreparation

if TYPE_CHECKING:
    from common import MultiprocessingLogger
    from .collision_work import CollisionWork
    from .delete.delete_plan import LocalDeleteScope


_RESULT_TIMEOUT_SECONDS = 0.5
_Receipt = TypeVar("_Receipt")


@dataclass
class _TerminalOutcome:
    details: dict[str, object]
    failure: tuple[str, str, int] | None = None


@dataclass(frozen=True)
class _DeleteStartReceipt:
    entered_at: float
    error: Exception | None


@dataclass(eq=False)
class CommandProcess:
    command: Command
    file_id: str
    file_name: str
    process: AppOneShotProcess
    post_callback: Callable[[], None]
    await_completion: bool
    started_at_monotonic: float | None = None
    event_file: FileEvent | None = None
    delete_local_result: Connection | None = None
    delete_local_planned_location_count: int | None = None
    result_deadline: float | None = None
    stale_elapsed: float | None = None
    force_termination_at: float | None = None
    accepts_callback_waiters: bool = True
    outcome: _TerminalOutcome | None = None
    callbacks_signaled: int = 0
    terminal_observed: bool = False
    provisional_stop_epoch: int | None = None
    startup: Future[_DeleteStartReceipt] | None = None
    worker_receipt: Future[Exception | None] | None = None
    result_receipt: Future[dict[str, object] | None] | None = None
    disposal: Future[bool] | None = None
    local_scope: tuple[str | None, str] | None = None

    def __post_init__(self) -> None:
        if self.started_at_monotonic is None:
            self.started_at_monotonic = monotonic()

    @property
    def next_result_poll_deadline(self) -> float | None:
        if self.disposal is not None or self.result_receipt is not None:
            return None
        return self.result_deadline

    def owns_stop(self, current_epoch: int | None) -> bool:
        return self.provisional_stop_epoch is not None and self.provisional_stop_epoch == current_epoch

    def close_result(self) -> None:
        result = self.delete_local_result
        self.delete_local_result = None
        if result is not None:
            try:
                result.close()
            except OSError:
                pass

    def reserve_callbacks(self, final: bool) -> tuple[Command.ICallback, ...]:
        if final:
            self.accepts_callback_waiters = False
        callbacks = tuple(self.command.callbacks[self.callbacks_signaled:])
        self.callbacks_signaled += len(callbacks)
        return callbacks

    @staticmethod
    def notify_unstarted(callbacks: tuple[Command.ICallback, ...]) -> None:
        for callback in callbacks:
            try:
                callback.on_failure("Controller is busy", 503)
            except Exception:
                continue

    def result_fields(self, removed: int | None = None, known: bool = False,
                      partial: bool | None = None) -> dict[str, object]:
        if self.delete_local_planned_location_count is None:
            return {}
        return {
            "delete_local_planned_location_count": self.delete_local_planned_location_count,
            "delete_local_removed_location_count": removed,
            "delete_local_result_known": known,
            "delete_local_partial_failure": partial,
        }

    def poll_result(self) -> dict[str, object] | None:
        """Return a diagnostic result, or None while its existing grace window is open."""
        planned = self.delete_local_planned_location_count
        result = self.delete_local_result
        if type(planned) is not int or not 0 <= planned <= 2 or result is None:
            return {}
        now = monotonic()
        if self.result_deadline is None:
            self.result_deadline = now + _RESULT_TIMEOUT_SECONDS
        outcome = None
        if now < self.result_deadline:
            try:
                if not result.poll():
                    return None
                outcome = result.recv()
            except (OSError, EOFError, ValueError):
                pass
        self.close_result()
        removed = outcome.get("removed") if isinstance(outcome, dict) else None
        known = isinstance(outcome, dict) and outcome.get("known") is True and \
            type(removed) is int and 0 <= removed <= planned
        partial = outcome.get("partial") if known else None
        return self.result_fields(removed if known else None, known, partial if type(partial) is bool else None)


class CommandProcesses:
    """Track physical ownership until the exact native disposal is confirmed."""

    def __init__(self, wake: Callable[[], None], limit: int) -> None:
        self.admissions = DeleteAdmissions()
        self._closing = False
        self._limit = limit
        self._wake = wake
        self._remote_success_listeners: tuple[Callable[[FileEvent], None], ...] = ()
        self._listener_lock = Lock()
        self._executor = ThreadPoolExecutor(max_workers=limit, thread_name_prefix="seedsync-delete-cleanup")

    def __len__(self) -> int:
        return self.admissions.native_count()

    def __iter__(self) -> Iterator[CommandProcess]:
        return iter(self.admissions.native())

    def result_delay(self, now: float) -> float | None:
        deadline = min((due for owner in self if isinstance(owner, CommandProcess)
                        if (due := owner.next_result_poll_deadline) is not None), default=None)
        return None if deadline is None else max(0.0, deadline - now)

    def add_remote_success_listener(self, listener: Callable[[FileEvent], None]) -> None:
        with self._listener_lock:
            if listener not in self._remote_success_listeners:
                self._remote_success_listeners += (listener,)

    def remove_remote_success_listener(self, listener: Callable[[FileEvent], None]) -> None:
        with self._listener_lock:
            self._remote_success_listeners = tuple(item for item in self._remote_success_listeners if item != listener)

    def remote_success(self, file: FileEvent) -> tuple[Callable[[], None], ...]:
        with self._listener_lock:
            listeners = self._remote_success_listeners
        return tuple(partial(listener, file) for listener in listeners)

    def defer_delete_worker(
            self, command: Command, deferred_commands: list[Command],
            command_lock: ContextManager[object], *, logger: Logger | None = None,
            physical_file_id: str | None = None,
    ) -> bool:
        """Park an exact request behind worker capacity or an existing native owner."""
        with command_lock:
            preparations = self.admissions.proof_count()
            active = len(self) + preparations
            # A new proof must leave a reader slot for collection or disposal.
            at_capacity = active >= self._limit or (physical_file_id is None and preparations >= self._limit - 1)
            if not at_capacity and (physical_file_id is None or
                                    not self.admissions.native_for(physical_file_id, command.action)):
                return False
            self.admissions.park(command, deferred_commands)
        if at_capacity and logger is not None:
            logger.debug("Deferring %s for '%s': %d active processes at cap", command.action, command.filename, active)
        return True

    def prepare_local_delete(
            self, command: Command, file_id: str, command_lock: ContextManager[object],
            deferred_commands: list[Command], scope: LocalDeleteScope, lifecycle: int, *,
            logger: Logger | None = None,
    ) -> LocalDeleteProof | None:
        preparation = command.local_delete_preparation
        if preparation is None:
            if self.defer_delete_worker(command, deferred_commands, command_lock, logger=logger):
                return None
            prepare = scope.prepare if command.auto_purge is None else lambda: scope.prepare(auto_purge=True)
            preparation = LocalDeletePreparation(file_id, scope, lifecycle, self.submit(prepare))
            command.local_delete_preparation = preparation
        if (preparation.file_id, preparation.scope, preparation.lifecycle) != (file_id, scope, lifecycle):
            raise LftpError("Delete Local target could not be verified")
        if preparation.future.done():
            return LocalDeleteProof(preparation.scope, preparation.future.result())
        with command_lock:
            if not self.admissions.park(command):
                self.admissions.cancel_proof(preparation)
        return None

    def launch(
            self, command: Command, file: ModelFile,
            target: LocalDeleteProof | Callable[[], AppOneShotProcess],
            post_callback: Callable[[], None], logger: MultiprocessingLogger, command_lock: ContextManager[object],
            *, provisional_stop_epoch: int | None = None,
    ) -> CommandProcess | None:
        """Keep the launch assets until the exact native lease is accepted or refused."""
        result = planned = local_scope = event_file = None
        if isinstance(target, LocalDeleteProof):
            count = int(target.plan.delete_primary) + len(target.plan.additional_targets)
            result, writer = Pipe(duplex=False) if count > 1 else (None, None)
            process = DeleteLocalProcess(proof=target, result_writer=writer)
            planned = count if result is not None else None
            local_scope = file.path_pair_id, file.full_path
        else:
            event_file = FileEvent.capture(file)
            process = target()
        process.set_mp_log_queue(logger.queue, logger.log_level)
        owner = CommandProcess(
            command, file.file_id, file.name, process, post_callback, local_scope is not None, event_file=event_file,
            delete_local_result=result, delete_local_planned_location_count=planned,
            provisional_stop_epoch=provisional_stop_epoch, local_scope=local_scope,
        )
        with command_lock:
            if self.start(owner):
                return owner
            callbacks = owner.reserve_callbacks(final=True)
        # A refused launch has no child or feeder to join.
        try:
            process.close_queues()
        except Exception:
            process.logger.exception("Ignoring unstarted Delete process closure failure")
        owner.close_result()
        owner.notify_unstarted(callbacks)
        return None

    def start(self, owner: CommandProcess) -> bool:
        if self._closing or not self.admissions.launch(owner):
            self.admissions.release(owner.command)
            return False
        startup: Future[_DeleteStartReceipt] = Future()
        owner.startup = startup
        # A pool can enqueue the callable, even run it, before submit
        # reports a thread-start failure. Keep the receipt independently.
        receipt: Future[Exception | None] = Future()

        def run() -> None:
            try:
                receipt.set_result(self._start_and_read(owner.process, startup))
            except BaseException as error:
                receipt.set_exception(error)

        try:
            self.submit(run)
        except RuntimeError:
            if startup.cancel():
                self.admissions.retire_process(owner)
                return False
            # Native start won the race. Keep the lease until its report.
        if isinstance(owner.process, DeleteProcess):
            owner.worker_receipt = receipt
        return True

    def _start_and_read(self, process: AppOneShotProcess, startup: Future[_DeleteStartReceipt]) -> Exception | None:
        # Cancellation and the commitment to enter native start share this
        # single transition. Nothing can recall the child after it succeeds.
        if not startup.set_running_or_notify_cancel():
            return None
        entered_at = monotonic()
        start_error = None
        try:
            process.start()
        except Exception as error:
            start_error = error
        startup.set_result(_DeleteStartReceipt(entered_at, start_error))
        self._wake()
        if isinstance(process, DeleteProcess) and process.pid is not None:
            # A late start error can still leave an exact child with a writer.
            return process.read_report()
        return None

    def submit(self, collect: Callable[[], _Receipt], *, wake: bool = True) -> Future[_Receipt]:
        future = self._executor.submit(collect)
        if wake:
            future.add_done_callback(lambda _: self._wake())
        return future

    def preserve_stop_marker(self, file_id: str) -> None:
        for owner in self.admissions.native_for(file_id):
            owner.provisional_stop_epoch = None

    def begin_close(
            self, command_lock: ContextManager[object],
            rollback_stop: Callable[[CommandProcess], None] | None = None,
    ) -> None:
        with command_lock:
            if self._closing:
                return
            self._closing = True
            owners = tuple(self)
            cancelled = tuple(
                (owner, owner.reserve_callbacks(final=True))
                for owner in owners if owner.startup is not None and owner.startup.cancel()
            )
        for owner in owners:
            if isinstance(owner.process, DeleteProcess):
                owner.process.interrupt_report()
        for owner, callbacks in cancelled:
            if rollback_stop is not None:
                rollback_stop(owner)
            owner.notify_unstarted(callbacks)

    def close(self, teardown: Callable[..., bool], command_lock: ContextManager[object]) -> None:
        self.begin_close(command_lock)
        self._executor.shutdown(wait=True)
        for owner in self:
            if owner.disposal is None or not owner.disposal.result():
                teardown(f"active command process {getattr(owner.process, 'name', '?')}", owner.process)
                owner.close_result()
        with command_lock:
            self.admissions.clear()


class CommandProcessCleanup:
    """Own process retirement, terminal notification, and bounded result collection."""

    def __init__(
        self, *, logger: Logger, diagnostics: PerformanceDiagnosticsCollector | None,
        command_lock: ContextManager[object], stale_timeout: float,
        record_command: Callable[..., None], record_timing: Callable[..., None],
        complete_local: Callable[[str, str | None, str, str | None], int],
        complete_remote: Callable[[str, FileEvent | None], None],
        rollback_stop: Callable[[CommandProcess], None], teardown: Callable[..., bool],
    ) -> None:
        self._logger = logger
        self._diagnostics = diagnostics
        self._command_lock = command_lock
        self._stale_timeout = stale_timeout
        self._record_command = record_command
        self._record_timing = record_timing
        self._complete_local = complete_local
        self._complete_remote = complete_remote
        self._rollback_stop = rollback_stop
        self._teardown = teardown

    def run(self, active: CommandProcesses, deliveries: list[Callable[[], None]]) -> None:
        now = monotonic()
        with self._command_lock:
            snapshot = tuple(active)
        for owner in snapshot:
            if owner.disposal is not None:
                if owner.disposal.done():
                    if owner.disposal.result():
                        with self._command_lock:
                            active.admissions.retire_process(owner)
                    else:
                        owner.disposal = active.submit(lambda owner=owner: self._dispose(owner), wake=False)
                continue
            start = None
            if owner.startup is not None:
                if not owner.startup.done() or owner.startup.cancelled():
                    continue
                start = owner.startup.result()
            first_terminal_observation = not owner.terminal_observed
            if first_terminal_observation:
                if not self._observe_terminal(owner, now, start.entered_at if start else owner.started_at_monotonic):
                    continue
                owner.terminal_observed = True
            finished = True
            try:
                if first_terminal_observation and owner.stale_elapsed is None and not owner.await_completion:
                    self._post_callback(owner)
                if owner.outcome is None:
                    worker_error = None
                    if owner.stale_elapsed is None:
                        worker_error = start.error if start is not None else None
                        if owner.worker_receipt is None and worker_error is None:
                            owner.worker_receipt = active.submit(lambda owner=owner: self._collect_worker_error(owner))
                        if owner.worker_receipt is not None:
                            if not owner.worker_receipt.done():
                                finished = False
                                continue
                            worker_error = self._collect_worker_error(owner, owner.worker_receipt, worker_error) \
                                if isinstance(owner.process, DeleteProcess) else owner.worker_receipt.result()
                    owner.outcome = self._prepare_outcome(owner, worker_error)
                    if owner.outcome.failure is None:
                        # As before, a successful delete signals its outcome
                        # before reading the optional physical-result report.
                        if owner.event_file is not None and owner.command.action.name == "DELETE_REMOTE":
                            deliveries.extend(active.remote_success(owner.event_file))
                        self._signal(deliveries, owner, final=False)
                result = self._collect_result(owner, active)
                if result is None:
                    # Preserve the selected transfer fence and coalesced waiters
                    # while the controller dispatches and publishes other paths.
                    finished = False
                    continue
                owner.outcome.details.update(result)
                if owner.outcome.failure is not None:
                    self._fail(deliveries, owner, owner.outcome.details, *owner.outcome.failure)
                else:
                    self._signal(deliveries, owner)
                    self._record_command(command=owner.command, message="command_finished", details=owner.outcome.details)
            finally:
                if finished:
                    with self._command_lock:
                        owner.accepts_callback_waiters = False
                    owner.disposal = active.submit(lambda owner=owner: self._dispose(owner), wake=False)
                    if owner.disposal.done() and owner.disposal.result():
                        with self._command_lock:
                            active.admissions.retire_process(owner)

    def _collect_result(self, owner: CommandProcess, active: CommandProcesses) -> dict[str, object] | None:
        if owner.result_receipt is None:
            if owner.delete_local_result is None:
                return {}
            # An empty poll uses the ordinary ControllerJob cadence rather
            # than waking immediately and spinning until the result deadline.
            owner.result_receipt = active.submit(owner.poll_result, wake=False)
        if not owner.result_receipt.done():
            return None
        result = owner.result_receipt.result()
        owner.result_receipt = None
        return result

    def _dispose(self, owner: CommandProcess) -> bool:
        label = "completed command process" if owner.stale_elapsed is None else "stale delete command process"
        owner.close_result()
        try:
            return self._teardown(label, owner.process, terminate=False)
        except Exception:
            self._logger.exception("Could not dispose of %s", label)
            return False

    def _observe_terminal(self, owner: CommandProcess, now: float, started: float | None) -> bool:
        if not owner.process.is_alive():
            if owner.stale_elapsed is None:
                self._timing(owner, "child_complete", "completed")
                self._diagnostic("increment", "controller_cleanup_process_completed")
            return True
        if owner.stale_elapsed is not None:
            if owner.force_termination_at is not None and now >= owner.force_termination_at:
                owner.force_termination_at = None
                self._signal_stale_process(owner, owner.process.force_termination)
            return False
        if started is None or owner.command.action.name not in {"DELETE_LOCAL", "DELETE_REMOTE"}:
            return False
        elapsed = now - started
        if elapsed < self._stale_timeout:
            return False
        owner.stale_elapsed = elapsed
        owner.force_termination_at = now + AppOneShotProcess.TERMINATION_GRACE_SECONDS
        self._logger.warning(
            "Stale delete command %s for file %s timed out after %.1fs; terminating",
            owner.command.action, owner.file_name, elapsed,
        )
        self._signal_stale_process(owner, owner.process.request_termination)
        return False

    def _signal_stale_process(self, owner: CommandProcess, signal: Callable[[], None]) -> None:
        try:
            signal()
        except Exception as error:
            self._logger.warning(
                "Failed to terminate stale delete command %s for file %s: %s",
                owner.command.action, owner.file_name, error, exc_info=True,
            )

    def _collect_worker_error(
            self, owner: CommandProcess, receipt: Future[Exception | None] | None = None,
            startup_error: Exception | None = None,
    ) -> Exception | None:
        try:
            with self._stage(owner, "worker_propagation", DURATION_CONTROLLER_CLEANUP_PROCESS_PROPAGATION,
                             "controller_cleanup_worker_exceptions"):
                if startup_error is not None:
                    raise startup_error
                if receipt is None:
                    owner.process.propagate_exception()
                else:
                    error = receipt.result()
                    if error is not None:
                        raise error
                    if owner.process.exitcode != 0:
                        raise RuntimeError("Delete worker exited unsuccessfully")
        except Exception as error:
            return error
        return None

    def _prepare_outcome(self, owner: CommandProcess, worker_error: Exception | None) -> _TerminalOutcome:
        action = owner.command.action.name
        details: dict[str, object] = {"command": action, "lifecycle_phase": "cleanup"}
        if owner.stale_elapsed is not None:
            details.update(completion="timed_out", timeout_seconds=self._stale_timeout,
                           elapsed_seconds=owner.stale_elapsed)
            return _TerminalOutcome(details, ("Delete command timed out",
                                   f"Delete command for file '{owner.file_name}' timed out", 504))

        if worker_error is not None:
            return _TerminalOutcome(details, self._worker_failure(owner, worker_error))

        if owner.await_completion:
            self._post_callback(owner)
            if action == "DELETE_LOCAL" and owner.command.auto_purge is None:
                with self._stage(owner, "delete_lifecycle", DURATION_CONTROLLER_CLEANUP_DELETE_LIFECYCLE,
                                 "controller_cleanup_delete_lifecycle_exceptions"):
                    pair_id, full_path = owner.local_scope or (None, None)
                    details["invalidated_ancestor_count"] = self._complete_local(
                        owner.file_id, pair_id, owner.file_name, full_path,
                    )
        elif action == "DELETE_REMOTE":
            self._complete_remote(owner.file_id, owner.event_file)
        details["completion"] = "completed"
        return _TerminalOutcome(details)

    def _worker_failure(self, owner: CommandProcess, error: Exception) -> tuple[str, str, int]:
        code = 500
        if owner.await_completion:
            self._logger.warning("Command {} for file {} failed: {}".format(
                owner.command.action, owner.file_name, error,
            ))
            if isinstance(error, FileNotFoundError):
                message = f"File '{owner.file_name}' does not exist locally"
                code = 404
            else:
                message = f"Failed to delete local file '{owner.file_name}'"
        else:
            self._logger.warning("Command process failed: %s", owner.process.name, exc_info=True)
            if owner.command.action.name == "DELETE_REMOTE" and isinstance(error, RemoteRemovePermissionError):
                message = "Failed to delete remote file: permission denied on the remote server."
            else:
                message = f"Failed to delete remote file '{owner.file_name}'"
        breadcrumb = "Delete Local failed" if self._is_multi_location_delete(owner) else str(error)
        return breadcrumb, message, code

    def _fail(self, deliveries: list[Callable[[], None]], owner: CommandProcess, details: dict[str, object],
              breadcrumb: str, message: str, code: int) -> None:
        details.update(message=breadcrumb, error_code=code, file_name=owner.file_name)
        self._record_command(command=owner.command, message="command_failed", details=details, event_type="failure")
        if owner.await_completion:
            self._rollback_stop(owner)
            if self._is_multi_location_delete(owner):
                try:
                    self._post_callback(owner)
                except Exception:
                    self._logger.warning("Delete Local post-failure rescan callback failed", exc_info=True)
        self._signal(deliveries, owner, message, code)

    @staticmethod
    def _is_multi_location_delete(owner: CommandProcess) -> bool:
        planned = owner.delete_local_planned_location_count
        return owner.command.action.name == "DELETE_LOCAL" and type(planned) is int and 1 < planned <= 2

    def _post_callback(self, owner: CommandProcess) -> None:
        with self._stage(owner, "post_callback", DURATION_CONTROLLER_CLEANUP_POST_CALLBACK,
                         "controller_cleanup_post_callback_exceptions"):
            owner.post_callback()

    def _signal(self, deliveries: list[Callable[[], None]], owner: CommandProcess,
                failure: str | None = None, code: int = 0, *, final: bool = True) -> None:
        with self._command_lock:
            callbacks = owner.reserve_callbacks(final)
        if not callbacks:
            return

        def notify() -> None:
            with self._stage(owner, "callback_signal", DURATION_CONTROLLER_CLEANUP_CALLBACKS,
                             "controller_cleanup_callback_exceptions"):
                first_error = None
                for callback in callbacks:
                    try:
                        if failure is None:
                            callback.on_success()
                        else:
                            callback.on_failure(failure, code)
                    except Exception as error:
                        if first_error is None:
                            first_error = error
                if first_error is not None:
                    raise first_error

        deliveries.append(notify)

    def _diagnostic(self, method: str, *args):
        try:
            if self._diagnostics is not None:
                return getattr(self._diagnostics, method)(*args)
        except Exception:
            pass
        return None

    @contextmanager
    def _stage(self, owner: CommandProcess, phase: str, metric: str, failure_counter: str):
        started = self._diagnostic("begin_duration", metric)
        outcome = None
        try:
            yield
        except Exception:
            outcome = "failed"
            self._diagnostic("increment", failure_counter)
            raise
        else:
            outcome = "completed"
        finally:
            self._diagnostic("finish_duration", metric, started)
            if outcome is not None:
                self._timing(owner, phase, outcome)

    def _timing(self, owner: CommandProcess, phase: str, outcome: str) -> None:
        try:
            correlation = timing_correlation(owner.command.action.name, getattr(owner.command, "flow_id", None))
            if correlation is None:
                return
            started = owner.started_at_monotonic
            elapsed_ms = max(0, int((monotonic() - started) * 1000)) if isinstance(started, (int, float)) else 0
            self._record_timing(
                stage="command", message="delete_local_cleanup_timing",
                details={"action": "DELETE_LOCAL", "phase": phase, "outcome": outcome, "elapsed_ms": elapsed_ms},
                corr_id=correlation, flow_id=correlation, category="controller", level="info",
                event_type="failure" if outcome == "failed" else "state_transition",
            )
        except Exception:
            # Timing evidence must never change cleanup or callback behavior.
            pass


_DELETE_READY_STATES = (ModelFile.State.DEFAULT, ModelFile.State.DOWNLOADED, ModelFile.State.EXTRACTED)


@dataclass(frozen=True)
class DeleteCommand:
    command: Command
    file: ModelFile
    processes: CommandProcesses
    lock: ContextManager[object]
    deferred: list[Command]
    logger: Logger
    reject: CommandReject

    def refuse(self, message: str, status: int = 409) -> None:
        self.reject(self.command, message, status, self.file)

    def verify_auto_purge(self, *, eligible: bool, enabled: bool, refreshing: bool,
                          lifecycle_current: Callable[[], bool], remote_covered: Callable[[], bool],
                          defer: Callable[[str | None, str], None]) -> bool:
        purge = self.command.auto_purge
        assert purge is not None
        if (not eligible or self.file.local_modified_timestamp != purge.modified_at or self.file.path_pair_id != purge.pair
                or refreshing or not lifecycle_current() or not enabled):
            self.refuse("Auto-purge no longer has current local and remote authority")
        elif not remote_covered():
            defer(self.file.path_pair_id, self.file.file_id)
            self.refuse("Auto-purge is waiting for remote reconciliation")
        else:
            return True
        return False

    def verify_local(self, *, busy: bool, completion: bool, auxiliary: bool) -> bool:
        if busy or (self.command.auto_purge is not None and (completion or auxiliary)):
            self.refuse("Transfer is still pending or active; Delete Local was rejected")
            return False
        state = self.file.state
        if not completion and state not in (*_DELETE_READY_STATES, ModelFile.State.MOVE_FAILED):
            self.refuse(f"Local file '{self.command.filename}' cannot be deleted in state {state}")
            return False
        return True

    def verify_remote(self, authorized: Callable[[object], bool]) -> bool:
        with self.lock:
            origin, token = self.command.origin, self.command.lifecycle_token
        if origin == "auto_queue" and not authorized(token):
            with self.lock:
                refused = self.processes.admissions.refuse_auto_queue(self.command)
            if refused:
                self.refuse("Auto-queue remote delete no longer has current lifecycle authority")
                return False
        state = self.file.state
        if state not in (*_DELETE_READY_STATES, ModelFile.State.DELETED):
            self.refuse(f"Remote file '{self.command.filename}' cannot be deleted in state {state}")
            return False
        if self.file.remote_size is None:
            self.refuse(f"File '{self.command.filename}' does not exist remotely", 404)
            return False
        return True

    def _park(self) -> None:
        with self.lock:
            self.processes.admissions.park(self.command, self.deferred)

    def wait_for_repair_scan(self) -> bool:
        """Retain this exact proof and its callbacks for at most one second."""
        proof = self.command.local_delete_preparation
        if proof is None:
            return False
        now = monotonic()
        if proof.refresh_deadline is None:
            self.command.local_delete_preparation = replace(proof, refresh_deadline=now + 1.0)
        elif now >= proof.refresh_deadline:
            return False
        self._park()
        return True

    def prepare_local(
            self, collisions: CollisionWork, active: Callable[[], bool], colliding: Callable[[], bool],
            read_scope: Callable[[], LocalDeleteScope], lifecycle: Callable[[], int],
    ) -> LocalDeleteProof | None:
        file_id = self.file.file_id
        if active():
            self._park()
            return None
        try:
            collision = local_delete_collision(collisions, colliding=colliding(), can_cancel=self.command.auto_purge is None)
            if collision == "waiting":
                self._park()
                return None
            if collision != "ready":
                self.refuse("Local file is still being compared; Delete Local was rejected")
                return None
            scope = read_scope()
            proof = self.processes.prepare_local_delete(
                self.command, file_id, self.lock, self.deferred, scope, lifecycle(), logger=self.logger,
            )
        except CancelledError:
            CommandProcess.notify_unstarted(tuple(self.command.callbacks))
            return None
        except (LftpError, OSError) as error:
            self.refuse(str(error))
            return None
        return proof

    def reserve_worker(
            self, local_proof: LocalDeleteProof | None, revoke_folder: Callable[[], bool],
            advance_lifecycle: Callable[[str], None],
    ) -> bool:
        action = self.command.action
        if action not in DELETE_ACTIONS or (action is Command.Action.DELETE_LOCAL) != (local_proof is not None):
            self.refuse("Delete target could not be verified")
            return False
        file_id = self.file.file_id
        if self.processes.defer_delete_worker(
                self.command, self.deferred, self.lock, logger=self.logger, physical_file_id=file_id,
        ):
            return False
        if self.command.auto_purge is None:
            if not revoke_folder():
                self.refuse("Folder restart intent could not be revoked", 503)
                return False
            # Later commands cannot use authority from before this Delete.
            advance_lifecycle(file_id)
        return True

    def start_worker(
            self, target: LocalDeleteProof | Callable[[], AppOneShotProcess], *, post_callback: Callable[[], None],
            logger: MultiprocessingLogger, markers: set[str], lifecycle: Callable[[str], int | None],
            clear_validation: Callable[[str], None], record: CommandRecorder,
    ) -> None:
        local = isinstance(target, LocalDeleteProof)
        file_id = self.file.file_id
        mark_stopped = local and self.command.auto_purge is None
        owner = self.processes.launch(
            self.command, self.file, target, post_callback, logger, self.lock,
            provisional_stop_epoch=lifecycle(file_id) if mark_stopped and file_id not in markers else None,
        )
        if owner is None:
            return
        if mark_stopped:
            markers.add(file_id)
        if mark_stopped or not local:
            clear_validation(file_id)
        details: dict[str, object] = {
            "command": self.command.action.name, "await_completion": local,
            "mode": target.plan.mode.value if local else "delete_remote_process",
        }
        details.update(owner.result_fields())
        with suppress(Exception):
            record(self.command, "command_dispatched", details, file=self.file)

    def complete_metadata(self, mode: str, record: CommandRecorder) -> None:
        with self.lock:
            self.processes.admissions.release(self.command)
        CommandReply().notify(self.command, callback_failed=partial(self.logger.warning, "Delete callback failed",
                                                                    exc_info=True))
        with suppress(Exception):
            record(self.command, "command_finished", {
                "command": "DELETE_LOCAL", "mode": mode, "lifecycle_phase": "dispatch",
                "completion": "completed", "invalidated_ancestor_count": 0,
            }, file=self.file)
