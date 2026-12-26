"""Own auxiliary process generations and the commands waiting for startup."""

from __future__ import annotations

from collections.abc import Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from enum import IntEnum
from functools import partial
from contextlib import suppress
from logging import Logger
from time import monotonic
from typing import TYPE_CHECKING, Callable, Generic, Protocol, TypeVar

from common import AppProcess, MultiprocessingLogger
from model import ModelFile

from .command import Command
from .command_reply import CommandRecorder, CommandReject
from .placement_commands import PlacementCommandScope, retry_paths_overlap

if TYPE_CHECKING:
    from extract import ExtractProcess, ExtractRequest
    from validate import ValidateProcess

    from .archive_trace import ArchiveTrace
    from .pair_work import PairWork

_Process = TypeVar("_Process", bound=AppProcess)
_Command = TypeVar("_Command")


def auxiliary_unavailable(command: Command) -> str:
    return f"{command.action.name.capitalize()} worker unavailable"


def auxiliary_preflight(file: ModelFile, filename: str, *, extracting: bool) -> tuple[str, int, str] | None:
    states = ((ModelFile.State.DEFAULT, ModelFile.State.DOWNLOADED, ModelFile.State.EXTRACTED) if extracting else
              (ModelFile.State.DOWNLOADED, ModelFile.State.EXTRACTED, ModelFile.State.VALIDATED, ModelFile.State.CORRUPT))
    if file.state not in states:
        requested = "extracted" if extracting else "validated"
        return f"File '{filename}' in state {file.state} cannot be {requested}", 409, "state_not_allowed"
    # Staged bytes alone cannot authorize a worker to read a moving source.
    if file.final_move_active or file.final_move_pending:
        return "File placement is still in progress", 409, "state_not_allowed"
    if file.local_size is None:
        return f"File '{filename}' does not exist locally", 404, "missing_local_file"
    if not extracting and file.remote_size is None:
        return f"File '{filename}' does not exist remotely", 404, "missing_remote_file"
    return None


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


@dataclass(frozen=True)
class _PendingAuxiliaryStart:
    file_id: str
    full_path: str
    path_pair_id: str | None
    deadline: float
    ready: Callable[[], bool | None]


class PendingAuxiliaryStarts(Generic[_Command]):
    """Own parked commands under the controller work lock until their start settles."""

    def __init__(self) -> None:
        self._pending: dict[_Command, _PendingAuxiliaryStart] = {}

    def offer(
            self, command: _Command, file: ModelFile, worker: AuxiliaryProcess[_Process],
            pending_ids: set[str], send: Callable[[_Process], None], *, timeout: float,
    ) -> AuxiliaryDispatchStatus | None:
        """Return the dispatch result or park for a fresh dispatch after native startup."""
        outcome = worker.dispatch(file.file_id, pending_ids, send)
        if not isinstance(outcome, AuxiliaryStartReceipt):
            return outcome
        self._pending[command] = _PendingAuxiliaryStart(
            file.file_id, file.full_path, file.path_pair_id, monotonic() + timeout, partial(worker.started, outcome),
        )
        return None

    def file_ids(self) -> set[str]:
        return {start.file_id for start in self._pending.values()}

    def resume(
            self, now: float, drain_ids: set[str], reject: Callable[[_Command], None],
            *, stops: tuple[str, ...] = (),
    ) -> Iterator[tuple[_Command, str]]:
        """Report start failures before offering ready attempts for canonical re-resolution."""
        resumed = []
        for command, start in tuple(self._pending.items()):
            if stops:
                scope = PlacementCommandScope.retry(start.full_path, start.path_pair_id, (start.full_path,))
                if any(stop == start.file_id or scope.overlaps_path(stop) for stop in stops):
                    continue
            ready = False if now >= start.deadline else start.ready()
            if ready is None:
                continue
            if ready:
                resumed.append((command, start))
            else:
                del self._pending[command]
                drain_ids.add(start.file_id)
                reject(command)

        def take_ready():
            for command, start in resumed:
                if self._pending.get(command) is start:
                    del self._pending[command]
                    drain_ids.add(start.file_id)
                    yield command, start.file_id

        return take_ready()

    def control_scope(
            self, file: ModelFile, drain_ids: set[str], reject: Callable[[_Command], None], *, stop: bool,
    ) -> bool:
        """Tell a competing command whether startup blocks it, or let a Stop retire the overlap."""
        overlapping = ((command, start) for command, start in self._pending.items()
                       if start.path_pair_id == file.path_pair_id and retry_paths_overlap(start.full_path, file.full_path))
        if not stop:
            return next(overlapping, None) is not None
        for command, start in tuple(overlapping):
            del self._pending[command]
            drain_ids.add(start.file_id)
            reject(command)
        return False

    def take_all(self, dispatch_ids: set[str]) -> tuple[_Command, ...]:
        dispatch_ids.difference_update(self.file_ids())
        commands = tuple(self._pending)
        self._pending.clear()
        return commands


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
        self._closing = False
        self._closed = False
        self._close_future: Future[None] | None = None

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
        if self._closing:
            raise IdleReapInProgress(f"{self._name} worker is closing")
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

    def begin_close(self) -> None:
        if self._closing:
            return
        self._closing = True
        # A late start or existing reap keeps ownership until its lane
        # settles. Other auxiliary workers can close on their own lanes.
        try:
            self._close_future = self._executor.submit(self._dispose)
        except RuntimeError:
            # If the lane is already shut down, dispose after joining it.
            pass

    def close(self) -> None:
        if self._closed:
            return
        self.begin_close()
        try:
            self._executor.shutdown(wait=True)
            if self._close_future is None:
                self._dispose()
            else:
                self._close_future.result()
        finally:
            self._closed = True

    def _dispose(self) -> None:
        reap = self._idle_reap
        label = f"{self._name} process"
        if reap is None:
            self._teardown(label, self._process)
            return
        try:
            if reap.disposal is None:
                if reap.stop.result():
                    self._close_idle_queues(reap.old)
                else:
                    self._teardown(label, reap.old)
            elif not reap.disposal.result():
                self._close_idle_queues(reap.old)
        finally:
            self._teardown(label, reap.replacement)


class AuxiliaryCommands:
    """Own extraction and validation startup, reservations and dispatch."""

    def __init__(self) -> None:
        self.starts = PendingAuxiliaryStarts[Command]()
        self.extract: AuxiliaryProcess[ExtractProcess] | None = None
        self.validate: AuxiliaryProcess[ValidateProcess] | None = None

    def dispatch(
            self, command: Command, file: ModelFile, work: PairWork, *,
            request: Callable[[ModelFile], ExtractRequest | None], timeout: float,
            archive: ArchiveTrace, record: CommandRecorder, temporary: Callable[..., None],
            reject: CommandReject, logger: Logger,
    ) -> bool:
        extracting = command.action is Command.Action.EXTRACT

        def observe(event: str, traced: bool = False, **details: object) -> None:
            with suppress(Exception):
                temporary(event, file_id=file.file_id, file_name=file.name,
                          state=getattr(file.state, "name", file.state), **details)
            if traced:
                archive.file_event(event, file, **details)

        if extracting:
            observe("extract_command_evaluating", local_size=file.local_size, remote_size=file.remote_size)
        traced = extracting and archive.matches(file.name, file.file_id)
        if (error := auxiliary_preflight(file, command.filename, extracting=extracting)) is not None:
            message, status, reason = error
            if extracting:
                observe("extract_command_blocked", traced, reason=reason)
            reject(command, message, status, file)
            return False

        if extracting:
            assert self.extract is not None
            observe("extract_command_queued", traced)
            try:
                extraction = request(file)
            except Exception:
                logger.warning("Extract worker dispatch failed for %s", file.file_id, exc_info=True)
                reject(command, auxiliary_unavailable(command), 500, file)
                return False
            if extraction is None:
                reject(command, f"Path pair '{file.path_pair_id}' is unavailable for extraction", 404, file)
                return False
            outcome = self.starts.offer(
                command, file, self.extract, work.extracting,
                lambda process: process.extract(extraction, flow_id=command.flow_id), timeout=timeout,
            )
        else:
            assert self.validate is not None
            outcome = self.starts.offer(
                command, file, self.validate, work.validating, lambda process: process.validate(file), timeout=timeout,
            )

        if outcome is None:
            return False
        if outcome is not AuxiliaryDispatchStatus.DISPATCHED:
            reject(command, auxiliary_unavailable(command), outcome.value, file)
            return False
        if extracting:
            observe("extract_command_dispatched")
        with suppress(Exception):
            record(command, "command_dispatched",
                   {"command": command.action.name, "mode": f"{command.action.name.lower()}_process_queue"}, file=file)
        return True
