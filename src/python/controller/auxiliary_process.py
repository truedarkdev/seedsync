"""Own one replaceable Extract or Validate process generation."""

from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from enum import IntEnum
from logging import Logger
from typing import Callable, Generic, Protocol, TypeVar

from common import AppProcess, MultiprocessingLogger

_Process = TypeVar("_Process", bound=AppProcess)


class IdleReapInProgress(RuntimeError):
    """The idle generation still owns process or queue teardown."""


class AuxiliaryDispatchStatus(IntEnum):
    DISPATCHED = 200
    FAILED = 500
    UNAVAILABLE = 503


@dataclass(frozen=True)
class AuxiliaryStartReceipt:
    process: AppProcess
    finished: Future[bool]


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
        self._start: AuxiliaryStartReceipt | None = None
        self._start_controls: dict[str, Callable[[_Process], None]] = {}
        self._idle_reap: _IdleReap[_Process] | None = None
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix=f"seedsync-{name}-lifecycle")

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

    def configure(self, kind: str, update: Callable[[_Process], None]) -> None:
        # Native spawn can serialize the process while the Controller accepts a
        # path refresh. Apply only the latest snapshots before the first work.
        if self._start is not None:
            self._start_controls[kind] = update
        else:
            update(self.control_process)

    def ready(self, pending: bool) -> _Process | AuxiliaryStartReceipt:
        if self._idle_reap is not None:
            raise IdleReapInProgress(f"{self._name} worker is retiring")
        if self._start is not None:
            return self._start
        if self._dead or self._retiring:
            if pending:
                raise RuntimeError(f"{self._name} process still owns pending work")
            self._retiring = True
            raise IdleReapInProgress(f"{self._name} worker is retiring")
        if self._process.pid is not None:
            return self._process
        process = self._process
        self._start = AuxiliaryStartReceipt(process, self._submit(self._start_process, process))
        return self._start

    def dispatch(
            self, file_id: str, pending: set[str], send: Callable[[_Process], None],
    ) -> AuxiliaryStartReceipt | AuxiliaryDispatchStatus:
        """Queue one worker request under the caller's existing work lock."""
        was_pending = file_id in pending
        try:
            process = self.ready(bool(pending))
            if isinstance(process, AuxiliaryStartReceipt):
                return process
            pending.add(file_id)
            send(process)
        except IdleReapInProgress:
            return AuxiliaryDispatchStatus.UNAVAILABLE
        except Exception:
            if not was_pending:
                pending.discard(file_id)
            self._logger.warning(f"{self._name.capitalize()} worker dispatch failed for %s", file_id, exc_info=True)
            return AuxiliaryDispatchStatus.FAILED
        return AuxiliaryDispatchStatus.DISPATCHED

    def started(self, receipt: AuxiliaryStartReceipt) -> bool | None:
        if self._start is receipt:
            return None
        return (self._process is receipt.process and receipt.finished.done() and receipt.finished.result()
                and not (self._dead or self._retiring or self._idle_reap))

    def _submit(self, operation: Callable[[_Process], bool], process: _Process) -> Future[bool]:
        future = self._executor.submit(operation, process)
        future.add_done_callback(lambda _: self._wake())
        return future

    def _start_process(self, process: _Process) -> bool:
        try:
            process.start()
        except Exception:
            self._logger.exception("Could not start %s process", self._name)
            return False
        return True

    def observe(self) -> None:
        start = self._start
        if start is not None:
            if not start.finished.done():
                return
            self._start = None
            updates, self._start_controls = self._start_controls, {}
            self._deadline = None
            self._retiring = not start.finished.result()
            try:
                if not self._retiring:
                    for update in updates.values():
                        update(self._process)
            except Exception:
                self._logger.exception("Could not configure started %s process", self._name)
                self._retiring = True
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
        elif self._start is not None:
            return
        elif self._retiring and not pending:
            self._begin_reap()
        elif pending or self._process.pid is None:
            self._deadline = None
        elif self._deadline is None:
            self._deadline = now + grace
        elif now >= self._deadline:
            self._begin_reap()

    def _begin_reap(self) -> None:
        replacement = self._new_process()
        self._idle_reap = _IdleReap(self._process, replacement, self._submit(self._stop_idle_process, self._process))
        self._deadline = None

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
                    reap.disposal = self._submit(self._close_idle_queues, reap.old)
        elif reap.stop_observed:
            self._process = reap.replacement
            reap.disposal = self._submit(self._close_idle_queues, reap.old)
        elif reap.stop.done() and not reap.stop.result() and self._idle_retry_due(now, grace):
            reap.stop = self._submit(self._stop_idle_process, reap.old)

    def close(self) -> None:
        self._executor.shutdown(wait=True)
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
