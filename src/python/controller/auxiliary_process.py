"""Own one replaceable Extract or Validate process generation."""

from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import AbstractContextManager
from dataclasses import dataclass
from logging import Logger
from typing import Callable, Generic, Protocol, TypeVar

from common import AppProcess, MultiprocessingLogger

_Process = TypeVar("_Process", bound=AppProcess)
ProcessWindow = Callable[[], AbstractContextManager[None]]


class IdleReapInProgress(RuntimeError):
    """The idle generation still owns process or queue teardown."""


class _Teardown(Protocol):
    def __call__(self, label: str, process: AppProcess, *, close_queues: bool = True) -> bool: ...


@dataclass
class _IdleReap(Generic[_Process]):
    old: _Process
    replacement: _Process
    stop: Future[bool]
    stop_observed: bool = False
    disposal: Future[bool] | None = None


class AuxiliaryProcess(Generic[_Process]):
    """The ControllerJob calls lifecycle methods serially and owns pending IDs."""

    def __init__(
            self, name: str, build: Callable[[], _Process], logs: MultiprocessingLogger,
            teardown: _Teardown, logger: Logger, wake: Callable[[], None],
    ) -> None:
        self._name = name
        self._build = build
        self._logs = logs
        self._teardown = teardown
        self._logger = logger
        self._wake = wake
        self._process = self._new_process()
        self._deadline: float | None = None
        self._dead = False
        self._retiring = False
        self._idle_reap: _IdleReap[_Process] | None = None
        self._idle_executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix=f"seedsync-idle-{name}")

    @property
    def process(self) -> _Process:
        return self._process

    @property
    def control_process(self) -> _Process:
        reap = self._idle_reap
        return reap.replacement if reap is not None else self._process

    @property
    def idle_deadline(self) -> float | None:
        return self._deadline

    def _new_process(self) -> _Process:
        process = self._build()
        try:
            process.set_mp_log_queue(self._logs.queue, self._logs.log_level)
        except Exception:
            self._teardown(f"{self._name} process", process)
            raise
        return process

    def ready(self, pending: bool, process_window: ProcessWindow) -> _Process:
        if self._idle_reap is not None:
            raise IdleReapInProgress(f"{self._name} worker is retiring")
        replace = self._dead or self._retiring
        if not replace and self._process.pid is not None:
            return self._process
        if replace and pending:
            raise RuntimeError(f"{self._name} process still owns pending work")
        with process_window():
            if replace and not self._replace(f"{self._name} process"):
                raise RuntimeError(f"{self._name} process has not exited")
            try:
                self._process.start()
            except Exception:
                self._retiring = True
                raise
        self._deadline = None
        return self._process

    def observe(self) -> None:
        reap = self._idle_reap
        if reap is not None:
            # Observe the stop before ModelUpdater takes its final read.
            if reap.disposal is not None:
                return
            reap.stop_observed = reap.stop.done() and reap.stop.result()
        process = self._process
        if process.pid is None:
            return
        try:
            process.propagate_exception()
        except Exception as exc:
            self._logger.warning(f"Ignoring {self._name} worker failure during controller loop: {exc}", exc_info=True)
        if self._dead or reap is not None:
            return
        try:
            alive = process.is_alive()
        except (AssertionError, ValueError):
            alive = False
        if not alive:
            self._dead = True
            self._logger.error("%s worker has died", self._name)

    def reap(self, pending: bool, now: float, grace: float) -> None:
        reap = self._idle_reap
        if reap is not None:
            self._advance_idle_reap(reap, now, grace)
        elif pending or self._process.pid is None:
            self._deadline = None
        elif self._deadline is None:
            self._deadline = now + grace
        elif now >= self._deadline:
            replacement = self._new_process()
            self._idle_reap = _IdleReap(self._process, replacement, self._submit_idle_stop(self._process))
            self._deadline = None

    def _submit_idle_stop(self, process: _Process) -> Future[bool]:
        future = self._idle_executor.submit(self._stop_idle_process, process)
        future.add_done_callback(lambda _: self._wake())
        return future

    def _stop_idle_process(self, process: _Process) -> bool:
        try:
            return self._teardown(f"idle {self._name} process", process, close_queues=False)
        except Exception:
            self._logger.exception("Could not stop idle %s process", self._name)
            return False

    def _close_idle_queues(self, process: _Process) -> bool:
        try:
            process.close_queues()
        except Exception:
            self._logger.exception("Could not close idle %s process queues", self._name)
            return False
        return True

    def _submit_idle_disposal(self, process: _Process) -> Future[bool]:
        future = self._idle_executor.submit(self._close_idle_queues, process)
        future.add_done_callback(lambda _: self._wake())
        return future

    def _idle_retry_due(self, now: float, grace: float) -> bool:
        if self._deadline is None:
            self._deadline = now + grace
        elif now >= self._deadline:
            self._deadline = None
            return True
        return False

    def _advance_idle_reap(self, reap: _IdleReap[_Process], now: float, grace: float) -> None:
        if reap.disposal is not None:
            if reap.disposal.done():
                if reap.disposal.result():
                    self._idle_reap = None
                    self._dead = self._retiring = False
                elif self._idle_retry_due(now, grace):
                    reap.disposal = self._submit_idle_disposal(reap.old)
        elif reap.stop_observed:
            self._process = reap.replacement
            reap.disposal = self._submit_idle_disposal(reap.old)
        elif reap.stop.done() and not reap.stop.result() and self._idle_retry_due(now, grace):
            reap.stop = self._submit_idle_stop(reap.old)

    def _replace(self, label: str) -> bool:
        # A failed build leaves the current generation readable. A timed-out
        # teardown retains that generation and forbids dispatch to it.
        replacement = self._new_process()
        self._retiring = True
        if not self._teardown(label, self._process):
            self._teardown(f"{self._name} replacement process", replacement)
            return False
        self._process = replacement
        self._deadline = None
        self._dead = False
        self._retiring = False
        return True

    def close(self) -> None:
        self._idle_executor.shutdown(wait=True)
        reap = self._idle_reap
        label = f"{self._name} process"
        if reap is None:
            self._teardown(label, self._process)
        else:
            if reap.disposal is None:
                if reap.stop.result():
                    self._close_idle_queues(reap.old)
                else:
                    self._teardown(label, reap.old)
            elif not reap.disposal.result():
                self._close_idle_queues(reap.old)
            self._teardown(label, reap.replacement)
