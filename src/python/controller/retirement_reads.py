"""Run read-only checks of already placed files without occupying a controller turn."""

from __future__ import annotations

from collections.abc import Callable
from concurrent.futures import Future
from contextlib import suppress
from dataclasses import dataclass
from enum import Enum
from queue import SimpleQueue
from threading import Event, Thread

from .folder_storage import FolderStorageCheck
from .placement_paths import RegularFinalCheck
from .retirement_directory import ChangedMarker


class Checking(Enum):
    PENDING = "pending"


@dataclass(frozen=True)
class _Request:
    check: RegularFinalCheck | FolderStorageCheck
    result: Future[bool | None | Checking]


def _serve(queue: SimpleQueue[_Request | None], ready: Event, closed: Event, wake: Callable[[], None]) -> None:
    while (request := queue.get()) is not None:
        if not request.result.set_running_or_notify_cancel():
            continue
        try:
            result = request.check.read()
        except ChangedMarker:
            # The next inventory pass rebinds the request. This is neither
            # authority to complete nor a failed move to fall back from.
            result = Checking.PENDING
        except Exception:
            # Unknown proof must take the ordinary guarded recovery path.
            result = None
        request.result.set_result(result)
        if closed.is_set():
            return
        ready.set()
        with suppress(Exception):
            wake()


class RetirementReads:
    """Only the controller owns the index. Readers receive frozen paths and sizes."""

    def __init__(self, wake: Callable[[], None]) -> None:
        self._wake = wake
        self._queue: SimpleQueue[_Request | None] = SimpleQueue()
        self._workers = 0
        self._requests: dict[str, _Request] = {}
        self._ready = Event()
        self._closed = Event()

    def take_ready(self) -> bool:
        if not self._ready.is_set():
            return False
        self._ready.clear()
        return any(request.result.done() for request in self._requests.values())

    def discard(self, key: str) -> None:
        request = self._requests.pop(key, None)
        if request is not None:
            request.result.cancel()

    def waiting(self, key: str) -> bool:
        request = self._requests.get(key)
        return request is not None and not request.result.done()

    def resolve(self, key: str, check: RegularFinalCheck | FolderStorageCheck) -> bool | None | Checking:
        if self._closed.is_set():
            return Checking.PENDING
        prior = self._requests.get(key)
        if prior is not None:
            if prior.check == check:
                if not prior.result.done():
                    return Checking.PENDING
                del self._requests[key]
                return prior.result.result()
            self.discard(key)
        if self._workers < 2:
            try:
                Thread(target=_serve, args=(self._queue, self._ready, self._closed, self._wake),
                       name="SeedSyncHistory", daemon=True).start()
                self._workers += 1
            except RuntimeError:
                if not self._workers:
                    return None
        request = _Request(check, Future())
        self._requests[key] = request
        self._queue.put(request)
        return Checking.PENDING

    def close(self) -> None:
        if self._closed.is_set():
            return
        self._closed.set()
        for key in tuple(self._requests):
            self.discard(key)
        for _ in range(self._workers):
            self._queue.put(None)
