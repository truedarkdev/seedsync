"""Own one replaceable Extract or Validate process generation."""

from contextlib import AbstractContextManager
from logging import Logger
from typing import Callable, Generic, TypeVar

from common import AppProcess, MultiprocessingLogger

_Process = TypeVar("_Process", bound=AppProcess)
ProcessWindow = Callable[[], AbstractContextManager[None]]


class AuxiliaryProcess(Generic[_Process]):
    """The ControllerJob calls lifecycle methods serially and owns pending IDs."""

    def __init__(
            self, name: str, build: Callable[[], _Process], logs: MultiprocessingLogger,
            teardown: Callable[[str, AppProcess], bool], logger: Logger,
    ) -> None:
        self._name = name
        self._build = build
        self._logs = logs
        self._teardown = teardown
        self._logger = logger
        self._process = self._new_process()
        self._deadline: float | None = None
        self._dead = False
        self._retiring = False

    @property
    def process(self) -> _Process:
        return self._process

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
        process = self._process
        if process.pid is None:
            return
        try:
            process.propagate_exception()
        except Exception as exc:
            self._logger.warning(f"Ignoring {self._name} worker failure during controller loop: {exc}", exc_info=True)
        if self._dead:
            return
        try:
            alive = process.is_alive()
        except (AssertionError, ValueError):
            alive = False
        if not alive:
            self._dead = True
            self._logger.error("%s worker has died", self._name)

    def reap(self, pending: bool, now: float, grace: float, process_window: ProcessWindow) -> None:
        if pending or self._process.pid is None:
            self._deadline = None
        elif self._deadline is None:
            self._deadline = now + grace
        elif now >= self._deadline:
            with process_window():
                self._replace(f"idle {self._name} process")
            self._deadline = None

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
        self._teardown(f"{self._name} process", self._process)
