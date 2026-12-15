"""Own path-pair refresh admission, its generation fence, and waiting callers."""

from __future__ import annotations

from _thread import LockType, RLock
from concurrent.futures import Future
from logging import Logger
from threading import Condition, Lock
from time import monotonic
from typing import Callable

from .errors import ControllerError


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
