"""Worker activation and bounded shutdown for the controller runtime."""

from __future__ import annotations

from _thread import LockType
from dataclasses import dataclass, field
from logging import Logger
from threading import Lock
from typing import TYPE_CHECKING, Callable, Protocol

if TYPE_CHECKING:
    from common import AppProcess, Config, MultiprocessingLogger
    from .lftp_operation_owner import LftpOperationOwner
    from .observed_lock import ControllerLockMonitor
    from .path_pair_runtime import PathPairRuntime, RetiredPathPairScanners
    from .scan import ScannerProcess


class _AuxiliaryShutdown(Protocol):
    def begin_close(self) -> None: ...

    def close(self) -> None: ...


@dataclass
class ProcessShutdown:
    logger: Logger
    timeout: float = 2
    _closing: bool = field(default=False, init=False)
    _close_lock: LockType = field(default_factory=Lock, init=False, repr=False)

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

    def begin_close(self) -> bool:
        with self._close_lock:
            if self._closing:
                return False
            self._closing = True
            return True

    def close_runtime(
            self, runtime: PathPairRuntime, extract: _AuxiliaryShutdown, validate: _AuxiliaryShutdown,
            retirement: RetiredPathPairScanners | None, logs: MultiprocessingLogger, monitor: ControllerLockMonitor | None,
    ) -> None:
        if monitor is not None:
            self.attempt("lock monitor stop", monitor.stop)
        active_stopped = self.scanners(runtime.active_process, runtime.local_process, runtime.remote_process)
        auxiliary = (("extract", extract), ("validate", validate))
        for label, worker in auxiliary:
            self.attempt(f"{label} worker begin close", worker.begin_close)
        for label, worker in auxiliary:
            self.attempt(f"{label} worker close", worker.close)
        if active_stopped and runtime.active_scanner is not None:
            self.attempt("active scanner close", runtime.active_scanner.close)
        if retirement is not None:
            self.attempt("retired scan close", retirement.close, self.timeout * 3)
        self.attempt("mp logger stop", logs.stop)

    def attempt(self, label: str, action: Callable, *args: object) -> None:
        try:
            action(*args)
        except Exception:
            self.logger.exception("Ignoring controller teardown failure during %s; continuing shutdown", label)

    def stop(self, label: str, process: AppProcess | ScannerProcess | None, *,
             terminate: bool = True, close_queues: bool = True) -> bool:
        if process is None:
            return True
        if process.pid is not None:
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
            if worker is not None and worker.pid is not None:
                self.attempt(f"{label} terminate", worker.terminate)
        stopped = [self.stop(label, worker, terminate=False) for label, worker in workers]
        return stopped[0]
