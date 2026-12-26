"""Worker activation and bounded shutdown for the controller runtime."""

from __future__ import annotations

from _thread import LockType
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from logging import Logger
from threading import Lock
from typing import TYPE_CHECKING, Callable, Protocol

from lftp import LftpError
from transfer import RcloneTransferError
from .errors import ControllerError
from .scan.scanner_process import ScannerProcess, has_started_worker

if TYPE_CHECKING:
    from common import Config, MultiprocessingLogger
    from common.app_process import AppProcess
    from .lftp_operation_owner import LftpOperationOwner
    from .observed_lock import ControllerLockMonitor
    from .path_pair_runtime import PathPairRuntime, RetiredPathPairScanners


class _Worker(Protocol):
    def propagate_exception(self) -> None: ...


class _AuxiliaryShutdown(Protocol):
    def begin_close(self) -> None: ...

    def close(self) -> None: ...


class _Closeable(Protocol):
    def close(self) -> None: ...


class _NativeOwner(_Closeable, Protocol):
    def stop_admitting(self) -> None: ...


class _TransferBackend(Protocol):
    def raise_pending_error(self) -> None: ...

    def exit(self) -> None: ...


@dataclass(frozen=True)
class WorkerHealth:
    transfer: _TransferBackend
    active: _Worker
    local: _Worker
    remote: _Worker
    logs: _Worker
    auxiliary: tuple[Callable[[], None], ...]
    remote_failed: Callable[[str], None]


@dataclass
class ProcessShutdown:
    logger: Logger
    timeout: float = 2
    _closing: bool = field(default=False, init=False)
    prepared: bool = field(default=False, init=False)
    started: bool = field(default=False, init=False)
    failed: bool = field(default=False, init=False)
    startup_error: str | None = field(default=None, init=False)
    _close_lock: LockType = field(default_factory=Lock, init=False, repr=False)

    def require_available(self, operation: str, *, running: bool = False) -> None:
        if self.startup_error is not None:
            raise ControllerError(self.startup_error)
        if self.failed:
            raise ControllerError(f"Cannot {operation}, controller startup failed")
        if running and not self.started:
            raise ControllerError(f"Cannot {operation}, controller is not started")

    def activate(self, prepare: Callable[[], None], start: Callable[[], None], record_started: Callable[[], None]) -> None:
        if self.startup_error is not None:
            raise ControllerError(self.startup_error)
        if self._closing:
            raise ControllerError("Cannot start, controller is shutting down")
        self.logger.debug("Starting controller")
        try:
            prepare()
            start()
        except Exception:
            self.failed = True
            raise
        self.started, self.failed = True, False
        record_started()

    def exit_runtime(
            self, close_refresh: Callable[[], None], quiesce: Callable[[bool], None], close: Callable[[], None],
    ) -> None:
        if not self.begin_close():
            return
        self.logger.debug("Exiting controller")
        close_refresh()
        allocated = self.prepared or self.started or self.failed
        try:
            quiesce(allocated)
        finally:
            if allocated:
                close()
                self.started = self.failed = False
                self.logger.info("Exited controller")

    @staticmethod
    def start_runtime(
            runtime: PathPairRuntime, config: Config.Controller, logs: MultiprocessingLogger,
            monitor: ControllerLockMonitor | None, lftp: LftpOperationOwner | None,
    ) -> None:
        runtime.paths.preflight(config)
        runtime.start()
        logs.start()
        if monitor is not None:
            monitor.start()
        if lftp is not None:
            lftp.start()

    def observe_workers(self, workers: WorkerHealth) -> None:
        try:
            workers.transfer.raise_pending_error()
        except (LftpError, RcloneTransferError) as error:
            self.logger.warning("Caught transfer backend error: %s", error)
        workers.active.propagate_exception()
        workers.local.propagate_exception()
        try:
            workers.remote.propagate_exception()
        except Exception as error:
            workers.remote_failed(str(error))
            raise
        workers.logs.propagate_exception()
        for observe in workers.auxiliary:
            observe()

    def mark_prepared(self) -> None:
        self.prepared = True

    def begin_close(self) -> bool:
        with self._close_lock:
            if self._closing:
                return False
            self._closing = True
            return True

    def seal_runtime_work(
            self, lock: AbstractContextManager[object], native_children: _NativeOwner, settled_copies: _Closeable,
            stage_reads: _Closeable | None,
    ) -> None:
        # Seal intake under the work lock before any native joins or callbacks.
        steps = [("native child admission", native_children.stop_admitting),
                 ("settled copy admission", settled_copies.close)]
        if stage_reads is not None:
            steps.append(("startup staging reads", stage_reads.close))
        failures = []
        with lock:
            for label, action in steps:
                try:
                    action()
                except Exception as exc:
                    failures.append((label, exc))
        for label, error in failures:
            self.logger.error("Ignoring controller teardown failure during %s; continuing shutdown", label,
                              exc_info=error)

    def drain_runtime_work(self, copies: _Closeable | None, native_children: _NativeOwner) -> None:
        if copies is not None:
            self.attempt("copy ownership", copies.close)
        self.attempt("native child ownership", native_children.close)

    def drain_transfer(
            self, owner: LftpOperationOwner, backend: _TransferBackend, settle_pending: Callable[[], None],
    ) -> None:
        self.attempt("transfer admission", owner.begin_closing)
        self.attempt("transfer outcomes", settle_pending)
        try:
            forced = getattr(backend, "force_close", None)
            owner.shutdown(
                backend.exit, (lambda: self.attempt("lftp forced close", forced)) if callable(forced) else None,
                self.timeout, self.logger,
            )
        except LftpError as exc:
            self.logger.warning("Ignoring lftp teardown failure: %s", exc)
        except Exception:
            self.logger.exception("Ignoring lftp teardown failure; continuing shutdown")

    def close_runtime(
            self, runtime: PathPairRuntime, extract: _AuxiliaryShutdown | None, validate: _AuxiliaryShutdown | None,
            retirement: RetiredPathPairScanners | None, logs: MultiprocessingLogger | None,
            monitor: ControllerLockMonitor | None,
    ) -> None:
        if monitor is not None:
            self.attempt("lock monitor stop", monitor.stop)
        active_stopped = self.scanners(runtime.active_process, runtime.local_process, runtime.remote_process)
        self.close_auxiliary(extract, validate)
        self._close_active_scanner(runtime, active_stopped)
        if retirement is not None:
            self.attempt("retired scan close", retirement.close, self.timeout * 3)
        if logs is not None:
            self.attempt("mp logger stop", logs.stop)

    def close_scanners(self, runtime: PathPairRuntime) -> None:
        active_stopped = self.scanners(runtime.active_process, runtime.local_process, runtime.remote_process)
        self._close_active_scanner(runtime, active_stopped)

    def _close_active_scanner(self, runtime: PathPairRuntime, stopped: bool) -> None:
        if stopped and runtime.active_scanner is not None:
            self.attempt("active scanner close", runtime.active_scanner.close)

    def close_auxiliary(
            self, extract: _AuxiliaryShutdown | None, validate: _AuxiliaryShutdown | None,
    ) -> None:
        auxiliary = (("extract", extract), ("validate", validate))
        for label, worker in auxiliary:
            if worker is not None:
                self.attempt(f"{label} worker begin close", worker.begin_close)
        for label, worker in auxiliary:
            if worker is not None:
                self.attempt(f"{label} worker close", worker.close)

    def attempt(self, label: str, action: Callable[..., object], *args: object) -> None:
        try:
            action(*args)
        except Exception:
            self.logger.exception("Ignoring controller teardown failure during %s; continuing shutdown", label)

    def stop(self, label: str, process: AppProcess | ScannerProcess | None, *,
             terminate: bool = True, close_queues: bool = True) -> bool:
        if process is None:
            return True
        if has_started_worker(process):
            if terminate:
                self.attempt(f"{label} terminate", process.terminate)
            self.attempt(f"{label} join", process.join, self.timeout)
            try:
                if process.is_alive():
                    self.logger.warning("Worker %s did not exit within %ss; continuing teardown",
                                        getattr(process, "name", "?"), self.timeout)
                    return False
            except Exception:
                self.logger.exception("Cannot confirm %s stopped; retaining its queues", label)
                return False
        if close_queues:
            self.attempt(f"{label} close_queues", process.close_queues)
        return True

    def scanners(self, active: ScannerProcess | None, local: ScannerProcess | None, remote: ScannerProcess | None) -> bool:
        """Signal every producer before a join can block. Only the active one owns the active scanner."""
        workers = (("active scan process", active), ("local scan process", local), ("remote scan process", remote))
        for label, worker in workers:
            if worker is not None and has_started_worker(worker):
                self.attempt(f"{label} terminate", worker.terminate)
        stopped = [self.stop(label, worker, terminate=False) for label, worker in workers]
        return stopped[0]
