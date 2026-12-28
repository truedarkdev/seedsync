"""Short ownership checks requested by transport and administrative threads.

A worker probes storage first, then submits just its in-memory decision. The
controller serves pending requests between mutations. It never waits for a
worker and a timed-out request cannot admit a late operation.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Callable, Generator
from contextlib import contextmanager
from concurrent.futures import Future, TimeoutError
from logging import getLogger
from threading import Thread, current_thread
from time import monotonic
from typing import TypeVar

from .observed_lock import HOLD_LIMIT_NS, ObservedLock


_Result = TypeVar("_Result")
DECISION_TIMEOUT = HOLD_LIMIT_NS / 1_000_000_000


class OwnerDecisions:
    def __init__(self, wake: Callable[[], None]):
        self._wake = wake
        self._owner: Thread | None = None
        self._scheduled = False
        self._turn_number = 0
        self.admission = ObservedLock("turn_admission", getLogger(__name__))
        self._pending: deque[tuple[bool, Callable[[], bool]]] = deque()
        self._closed = False

    def start(self, *, scheduled: bool = False) -> None:
        """A scheduled controller can be driven by a different thread after startup."""
        if self._closed or self._scheduled or self._owner is not None and self._owner is not current_thread():
            raise RuntimeError("Controller decisions already owned or closed")
        self._scheduled = scheduled
        self._owner = None if scheduled else current_thread()

    @contextmanager
    def turn(self) -> Generator[None, None, None]:
        if not self._scheduled:
            yield
            return
        # The scheduler only reserves a writer. Nothing here covers the
        # work itself, and no reader or worker ever takes this mutex.
        if not self.admission.acquire(blocking=False):
            raise RuntimeError("Concurrent controller updates")
        try:
            if self._owner is not None:
                raise RuntimeError("Concurrent controller updates")
            self._owner = current_thread()
            self._turn_number += 1
        finally:
            self.admission.release()
        try:
            yield
        finally:
            self._owner = None

    def decide(self, check: Callable[[], _Result], unavailable: _Result,
               timeout: float = DECISION_TIMEOUT, *, pre_send: bool = False) -> _Result:
        return self._request(check, unavailable, timeout, pre_send=pre_send)

    def decide_reserved(self, check: Callable[[], bool], *, pending: Callable[[], bool] | None = None) -> bool:
        """A reserved background worker waits for the writer or shutdown.

        No user request or shared lock may wait on this path. The reservation
        protects the worker's intent, never the freshness of its evidence.
        """
        return self._request(check, False, None, pre_send=False, pending=pending)

    def _request(self, check: Callable[[], _Result], unavailable: _Result,
                 timeout: float | None, *, pre_send: bool, pending: Callable[[], bool] | None = None) -> _Result:
        if self._closed or (timeout is not None and timeout <= 0):
            return unavailable
        if (self._owner is None and not self._scheduled) or self._owner is current_thread():
            return check()

        deadline = None if timeout is None else monotonic() + timeout
        result: Future[_Result] = Future()
        last_turn: int | None = None

        def run() -> bool:
            nonlocal last_turn
            # The first checks can precede status harvest. Give the scheduled
            # writer through its next update to adopt that poll. A stalled
            # transport cannot keep the reservation across further turns.
            if pending is not None and self._scheduled and not self._closed:
                try:
                    if last_turn is None:
                        last_turn = self._turn_number + 1
                    if self._turn_number <= last_turn and pending():
                        return False
                except Exception:
                    # The normal authority check still decides the request.
                    pass
            if not result.set_running_or_notify_cancel():
                return True
            try:
                expired = deadline is not None and monotonic() >= deadline
                result.set_result(unavailable if self._closed or expired else check())
            except BaseException as error:
                result.set_exception(error)
            return True

        self._pending.append((pre_send, run))
        # Close can race the append. Either the owner drains this request or
        # the caller joins the refusal after the controller has closed.
        if self._closed:
            self._drain()
        elif not result.done():
            try:
                self._wake()
            except Exception:
                if result.cancel():
                    return unavailable
        if deadline is None:
            return result.result()
        try:
            return result.result(timeout=max(0.0, deadline - monotonic()))
        except TimeoutError:
            if result.cancel():
                return unavailable
            # A started decision owns its result, including a TimeoutError
            # raised by the check itself. Never abandon an accepted mutation.
            return result.result()

    def serve(self) -> None:
        if not self._pending:
            return
        if self._owner is not current_thread():
            raise RuntimeError("Only the controller can resolve pending decisions")
        self._drain()

    def serve_pre_send(self) -> None:
        """Only the writer can verify folder sends between private candidate rows."""
        if self._pending and self._owner is current_thread():
            self._drain(pre_send_only=True)

    def _drain(self, *, pre_send_only: bool = False) -> None:
        # A new arrival wakes the next turn. Do not starve other files.
        for _ in range(len(self._pending)):
            try:
                # Never run an unrelated mutation mid-render or bypass one
                # that arrived before a folder's ownership check.
                if pre_send_only and not self._pending[0][0]:
                    return
                pre_send, run = self._pending.popleft()
            except IndexError:  # Shutdown has already refused this batch.
                break
            if not run():
                self._pending.append((pre_send, run))
                # Close may have drained the queue while this check ran.
                if self._closed:
                    self._drain()
                    return

    def close(self) -> None:
        self._closed = True
        self._drain()
