"""Own path-pair refresh admission, its generation fence, and waiting callers."""

from __future__ import annotations

from _thread import LockType, RLock
from concurrent.futures import Future
from collections.abc import Mapping
from contextlib import AbstractContextManager
from dataclasses import dataclass
from logging import Logger
from threading import Condition, Lock
from time import monotonic, monotonic_ns
from typing import TYPE_CHECKING, Callable

from common import Constants
from .errors import ControllerError
from .lftp_status_intake import LftpStatusState, PositiveStatusRows
from .path_pair_activation import PathPairActivation, PathPairRuntimeRestoreError
from .path_pair_runtime import PathPairProgressHandoff, PathPairRuntime

if TYPE_CHECKING:
    from model import Model, ModelFile



class PathPairRefreshRequests:
    def __init__(self, lock: LockType | RLock | None = None) -> None:
        self.lock = Lock() if lock is None else lock
        self._changed = Condition(self.lock)
        self.requested = False
        self.generation = 0
        self.completed = 0
        self.deferred: Future[int] | None = None
        self._closed = False

    def run_cold(self, activate: Callable[[], None]) -> None:
        with self.lock:
            self._require_open()
        activate()
        self.complete()

    def run_ready(
            self, can_prepare: Callable[[], bool], can_activate: Callable[[], bool],
            activate: Callable[[], None], logger: Logger,
    ) -> None:
        generation = self.take(can_prepare, can_activate)
        if generation is not None:
            try:
                activate()
            except Exception:
                logger.exception("Ignoring path pair refresh failure")
            finally:
                self.complete(generation)

    def request(self, can_prepare: Callable[[], bool]) -> int | Future[int]:
        with self.lock:
            self._require_open()
            if self.requested or self._can_prepare(can_prepare):
                return self._admit()
            if self.deferred is None:
                self.deferred = Future()
            return self.deferred

    def take(self, can_prepare: Callable[[], bool], can_activate: Callable[[], bool]) -> int | None:
        with self.lock:
            if self._closed:
                return None
            if not self.requested:
                if self.deferred is None or not self._can_prepare(can_prepare):
                    return None
                self._admit()
            if not can_activate():
                return None
            self.requested = False
            return self.generation

    def complete(self, generation: int | None = None) -> None:
        with self._changed:
            settled = self.generation if generation is None else generation
            self.completed = max(self.completed, settled)
            self._changed.notify_all()

    def wait(self, request: int | Future[int], timeout: float) -> None:
        with self._changed:
            deadline = monotonic() + timeout
            while True:
                if isinstance(request, Future) and request.done():
                    request = request.result()
                if isinstance(request, int) and self.completed >= request:
                    return
                self._require_open()
                remaining = deadline - monotonic()
                if remaining <= 0:
                    raise ControllerError("Timed out waiting for path pair refresh")
                self._changed.wait(remaining)

    def close(self) -> None:
        with self._changed:
            self._closed = True
            deferred, self.deferred = self.deferred, None
            if deferred is not None:
                deferred.set_exception(ControllerError("Path pair refresh cancelled during shutdown"))
            self._changed.notify_all()

    def _require_open(self) -> None:
        if self._closed:
            raise ControllerError("Path pair refresh cancelled during shutdown")

    def _can_prepare(self, ready: Callable[[], bool]) -> bool:
        return self.completed >= self.generation and ready()

    def _admit(self) -> int:
        self.generation += 1
        self.requested = True
        deferred, self.deferred = self.deferred, None
        if deferred is not None:
            deferred.set_result(self.generation)
        return self.generation



@dataclass(frozen=True)
class RefreshRuntimeState:
    started: Callable[[], bool]
    startup_failure: Callable[[], bool]
    startup_error: Callable[[], str | None]


@dataclass(frozen=True)
class RefreshWork:
    prepare_slots: tuple[Callable[[], bool], ...]
    cancel_collisions: Callable[[], bool]
    retire_deferred_queues: Callable[[], None]
    reset_authority: Callable[[], None]
    active_files: Callable[[], list[tuple[str, str | None, str | None]]]


@dataclass(frozen=True)
class RefreshProgress:
    lock: Callable[[], AbstractContextManager]
    model: Callable[[], Model]
    status: LftpStatusState
    epoch: Callable[[], int]
    invalidate_polls: Callable[[], None]
    file_epoch: Callable[[str], int]
    is_stopped: Callable[[ModelFile], bool]
    completing: Callable[[str], bool]


class PathPairRefresh:
    """Guard path rotation and retain display evidence through a successful remap."""

    def __init__(
            self, requests: PathPairRefreshRequests, activation: PathPairActivation, state: RefreshRuntimeState,
            work: RefreshWork, progress: RefreshProgress, wake: Callable[[], None], logger: Logger,
    ) -> None:
        self.requests, self._activation, self._state = requests, activation, state
        self._work, self._progress, self._wake, self._logger = work, progress, wake, logger
        self.handoff: PathPairProgressHandoff | None = None

    def available(self) -> bool:
        return self._activation.available() and all(ready() for ready in self._work.prepare_slots)

    def refresh(self, wait: bool = False, timeout_secs: float | None = None) -> None:
        if (error := self._state.startup_error()) is not None:
            raise ControllerError(error)
        if self._state.startup_failure():
            raise ControllerError("Cannot refresh path pairs, controller startup failed")
        if not self._state.started():
            self.requests.run_cold(self.apply)
        else:
            request = self.requests.request(self.available)
            self._wake()
            if not wait:
                return
            timeout = Constants.CONTROLLER_SETUP_TIMEOUT_IN_SECS if timeout_secs is None else timeout_secs
            self.requests.wait(request, timeout)
        if (error := self._activation.error) is not None:
            raise ControllerError(error)

    def turn(self, can_activate: Callable[[], bool]) -> None:
        self.requests.run_ready(self.available, can_activate, self.apply, self._logger)

    def owners(self) -> dict[str, tuple[int, str]]:
        handoff = self.handoff
        if handoff is None:
            return {}
        progress = self._progress
        model = progress.model()
        candidates = handoff.current_owners(
            model, progress.status.rows, progress.epoch(), monotonic_ns(), progress.file_epoch,
        )
        owners = {
            file_id: identity for file_id, identity in candidates.items()
            if not progress.is_stopped(model.get_file(file_id)) and not progress.completing(file_id)
        }
        if not owners:
            self.handoff = None
        return owners

    def apply(self) -> None:
        progress = self._progress
        with progress.lock():
            previous_epoch, evidence = progress.epoch(), progress.status.positive
            self.handoff = None
            progress.invalidate_polls()
        previous = None
        try:
            previous = self.replace()
        finally:
            # Until activation settles readers still see the prior Model generation.
            # Compare the paths actually installed before carrying any published owner.
            with progress.lock():
                model = progress.model()
                if (isinstance(previous, PathPairRuntime) and isinstance(evidence, PositiveStatusRows)
                        and evidence.publication_epoch == previous_epoch and evidence.statuses is progress.status.rows):
                    self.handoff = PathPairProgressHandoff.capture(
                        evidence, evidence.accepted_ns + progress.status.max_age_seconds * 1_000_000_000,
                        model, previous.paths, self._activation.paths(),
                    )
                owners = self.owners()
                if owners:
                    model.clear_active_progress_overlays_except(owners.keys())
                else:
                    model.clear_active_progress_overlays()

    def replace(self) -> PathPairRuntime | None:
        if not self._work.cancel_collisions():
            raise ControllerError("Path-pair refresh deferred until collision comparison claim is restored")
        self._work.retire_deferred_queues()
        self._work.reset_authority()
        self._activation.begin_inventory(self._activation.paths().path_pairs)
        active_files = self._work.active_files()
        try:
            previous = self._activation.activate(active_files=active_files)
        except PathPairRuntimeRestoreError:
            self._logger.exception("Path pair runtime restoration failed")
            return None
        except Exception as error:
            self._logger.exception("Path pair runtime activation failed")
            self._activation.mark_error(f"Path pair runtime activation failed: {error}")
            return None
        self._activation.clear_error()
        return previous
