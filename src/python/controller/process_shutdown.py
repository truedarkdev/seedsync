"""Bounded shutdown shared by command, scanner and auxiliary workers."""

from __future__ import annotations

from dataclasses import dataclass
from logging import Logger
from typing import TYPE_CHECKING, Callable

if TYPE_CHECKING:
    from common import AppProcess
    from .scan import ScannerProcess


@dataclass
class ProcessShutdown:
    logger: Logger
    timeout: float = 2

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
