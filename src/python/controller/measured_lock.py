"""Report update lock ownership while keeping optional trace sinks outside it."""

from __future__ import annotations

from contextlib import suppress
import sys
import time
from typing import Callable, TypeVar

from common.performance_diagnostics import (
    DURATION_MODEL_UPDATE_FINALIZATION_MODEL_LOCK_HOLD,
    DURATION_MODEL_UPDATE_FINALIZATION_MODEL_LOCK_WAIT,
    DURATION_MODEL_UPDATE_LOCK_HOLD,
    DURATION_MODEL_UPDATE_LOCK_WAIT,
)


_Result = TypeVar("_Result")
_OK = (None, None, None)


def _boundary():
    wall = cpu = None
    with suppress(BaseException):
        wall = time.monotonic_ns()
    with suppress(BaseException):
        cpu = time.thread_time_ns()
    return dict(boundary_ns=wall, boundary_cpu_ns=cpu)


class DurationSpan:
    """Best-effort fixed-name span for nested finalization attribution."""

    def __init__(self, diagnostics: object | None, metric: str) -> None:
        self.__diagnostics = diagnostics
        self.__metric = metric
        self.__started_at: object = None

    def __enter__(self) -> "DurationSpan":
        diagnostics = self.__diagnostics
        if diagnostics is None:
            return self
        try:
            self.__started_at = diagnostics.begin_duration(self.__metric)
        except Exception:
            self.__started_at = None
        return self

    def __exit__(self, exc_type: object, exc_value: object, traceback: object) -> bool:
        diagnostics = self.__diagnostics
        started_at = self.__started_at
        self.__started_at = None
        if diagnostics is not None and started_at is not None:
            try:
                diagnostics.finish_duration(self.__metric, started_at)
            except Exception:
                pass
        return False


class MeasuredLock:
    """One raw lock and its wait, hold and release observations.

    The work lock uses acquire/release and covers the whole update. Only
    model locks permit private work between segments. Never publish a
    pending observation until the underlying lock has actually released.
    """

    def __init__(self, lock, diagnostics, span, *, work=False, correlation_at_release=None):
        self._lock = lock
        self._work = work
        self._correlation = correlation_at_release
        if work:
            name = "update_lock"
            wait, hold = DURATION_MODEL_UPDATE_LOCK_WAIT, DURATION_MODEL_UPDATE_LOCK_HOLD
        else:
            name = "model_lock"
            wait = DURATION_MODEL_UPDATE_FINALIZATION_MODEL_LOCK_WAIT
            hold = DURATION_MODEL_UPDATE_FINALIZATION_MODEL_LOCK_HOLD
        self._wait_metric = DurationSpan(diagnostics, wait)
        self._hold_metric = DurationSpan(diagnostics, hold)
        self._wait = span(name + "_wait", defer_recording=True, eager_entry=True)
        self._hold = span(name + "_hold", defer_recording=True)
        self._release = span(name + "_release", defer_recording=True)
        self._segments = []
        self._owned = self.released = False

    def __enter__(self):
        for span in (self._wait, self._hold, self._release):
            span.prepare()
        self._wait.__enter__()
        self._wait_metric.__enter__()
        try:
            value = self._lock.acquire() if self._work else self._lock.__enter__()
        except BaseException:
            self._wait.__exit__(*sys.exc_info())
            self._wait.flush()
            self._wait_metric.__exit__(*sys.exc_info())
            raise
        self._owned = True
        try:
            acquired = _boundary()
            self._wait.__exit__(*_OK, **acquired)
            self._segments.append(self._wait)
            self._wait_metric.__exit__(*_OK)
            self._hold_metric.__enter__()
            self._hold.__enter__(**acquired)
        except BaseException:
            self._unlock(sys.exc_info())
            raise
        return value

    def _unlock(self, error):
        # If a wrapper raises while reporting an unlock, a successor
        # may already own the raw lock. Never try the same exit twice.
        self._owned = False
        if self._work:
            self._lock.release()
            return False
        return self._lock.__exit__(*error)

    def run_unlocked(self, operation: Callable[[], _Result]) -> _Result:
        """Yield just the model lock and reclaim it even after a copy error."""
        if self._work or not self._owned:
            raise RuntimeError("model lock is not currently owned")
        with suppress(BaseException):
            self._hold_metric.__exit__(*_OK)
        self._hold.__exit__(*_OK)
        self._segments.append(self._hold)
        self._unlock(_OK)
        try:
            return operation()
        finally:
            # Reuse prepared policy. No gate or sink runs on reacquisition.
            started = _boundary()
            self._lock.__enter__()
            self._owned = True
            acquired = _boundary()
            wait = self._release.continuation("model_lock_wait")
            wait.__enter__(**started)
            wait.__exit__(*_OK, **acquired)
            self._segments.append(wait)
            self._hold = self._release.continuation("model_lock_hold")
            self._hold.__enter__(**acquired)
            with suppress(BaseException):
                self._hold_metric.__enter__()

    def __exit__(self, *error):
        if not self._owned:
            return False
        try:
            if not self._work:
                self._hold_metric.__exit__(*error)
                self._hold.__exit__(*error)
        finally:
            with suppress(BaseException):
                self._release.__enter__()
            correlation = None
            if self._correlation is not None:
                with suppress(BaseException):
                    correlation = self._correlation()
            try:
                suppressed = self._unlock(error)
            except BaseException:
                self._release.__exit__(*sys.exc_info())
                raise
            self.released = True
            released = _boundary()
            if self._work:
                self._release.set_correlation_snapshot(correlation)
                self._hold.__exit__(*error, **released)
                self._hold_metric.__exit__(*error)
            self._release.__exit__(*_OK, **released)
            for span in (*self._segments, self._hold, self._release):
                with suppress(BaseException):
                    span.flush()
        return suppressed
