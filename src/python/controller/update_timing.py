# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Measure model finalization and lock holds without extending the measured operation."""

from __future__ import annotations

import time
from functools import partial
from typing import Callable, Optional

from common.breadcrumb_trace import model_trace_enabled as _breadcrumb_effectively_enabled
from common.breadcrumb_trace import safe_lftp_poll_correlation as _safe_lftp_status_poll_correlation

from .measured_lock import MeasuredLock


def _controller_breadcrumb_effectively_enabled(
        controller: object, category: str, level: str = "info",
) -> bool:
    context = getattr(controller, "_Controller__context", None)
    return _breadcrumb_effectively_enabled(
        getattr(context, "breadcrumb_trace", None), category, level,
    )
_MODEL_FINALIZATION_TRACE_CATEGORY = "model.finalization"
_MODEL_FINALIZATION_TRACE_STAGE = "model_finalization"
_MODEL_FINALIZATION_TRACE_SCHEMA = "model_finalization.v2"
_MODEL_FINALIZATION_TRACE_STAGES = frozenset({
    "update_lock_wait", "update_lock_hold", "update_lock_release",
    "model_lock_wait", "model_lock_hold", "model_lock_release",
    "model_build", "candidate_composition", "diff_construction",
    "diff_application", "completion_gate", "marker_reconciliation",
    "pair_adoption", "full_adoption", "final_publication",
    "summary_publication",
})
_MODEL_FINALIZATION_TRACE_MAX_DURATION_MS = 86_400_000


def _bounded_model_finalization_duration_ms(value: object) -> int:
    """Return a finite duration for the fixed breadcrumb schema."""
    if type(value) is not int:
        return 0
    return max(0, min(value, _MODEL_FINALIZATION_TRACE_MAX_DURATION_MS))


class _ModelFinalizationBreadcrumbSpan:
    """Record a bounded entry/terminal pair for one model stage.

    Entries normally precede their operation. Lock-sensitive stages instead
    retain fixed entry and terminal records until the raw lock is released;
    the wait entry remains eager to identify a blocked acquire. CPU time uses
    ``thread_time_ns`` when available. Breadcrumb failures do not affect the
    wrapped operation.
    """

    def __init__(
        self, controller: object, stage: str,
            correlation: Optional[str] = None,
            *, defer_recording: bool = False, eager_entry: bool = False,
    ) -> None:
        self.__controller = controller
        self.__stage = stage if (
            isinstance(stage, str) and stage in _MODEL_FINALIZATION_TRACE_STAGES
        ) else "unknown"
        self.__correlation = _safe_lftp_status_poll_correlation(correlation)
        self.__effective_correlation: Optional[str] = None
        self.__enabled = False
        self.__started_wall_ns: Optional[int] = None
        self.__started_cpu_ns: Optional[int] = None
        self.__cpu_clock: Optional[Callable[[], int]] = None
        self.__cpu_clock_name = "unavailable"
        self.__boundary_ns: Optional[int] = None
        self.__prepared = False
        self.__defer_recording = defer_recording is True
        self.__eager_entry = eager_entry is True
        self.__pending_entry: Optional[tuple[object, ...]] = None
        self.__pending_terminal: Optional[tuple[object, ...]] = None

    def prepare(self) -> None:
        """Resolve the gate and correlation before entering a sensitive lock."""
        if self.__prepared:
            return
        self.__prepared = True
        controller = self.__controller
        try:
            self.__enabled = _controller_breadcrumb_effectively_enabled(
                controller, _MODEL_FINALIZATION_TRACE_CATEGORY, "info",
            )
        except BaseException:
            self.__enabled = False
        if self.__enabled:
            self.__effective_correlation = self.__resolve_correlation()

    def __enter__(
            self, *, boundary_ns: Optional[int] = None,
            boundary_cpu_ns: Optional[int] = None,
    ) -> "_ModelFinalizationBreadcrumbSpan":
        self.prepare()
        if not self.__enabled:
            return self
        try:
            self.__started_wall_ns = (
                boundary_ns if type(boundary_ns) is int else time.monotonic_ns()
            )
            self.__boundary_ns = self.__started_wall_ns
        except BaseException:
            self.__enabled = False
            return self
        try:
            cpu_clock = getattr(time, "thread_time_ns", None)
            if callable(cpu_clock):
                started_cpu_ns = (
                    boundary_cpu_ns if type(boundary_cpu_ns) is int else cpu_clock()
                )
                if type(started_cpu_ns) is int:
                    self.__cpu_clock = cpu_clock
                    self.__started_cpu_ns = started_cpu_ns
                    self.__cpu_clock_name = "thread_time_ns"
        except BaseException:
            self.__cpu_clock = None
            self.__started_cpu_ns = None
        self.__record(
            "entry", "started", 0,
            0 if self.__cpu_clock is not None else None,
            lock_wait_ms=None, lock_hold_ms=None,
        )
        return self

    def __exit__(
            self, exc_type: object, exc_value: object, traceback: object,
            *, boundary_ns: Optional[int] = None,
            boundary_cpu_ns: Optional[int] = None,
    ) -> bool:
        if not self.__enabled:
            return False
        if type(boundary_ns) is not int:
            try:
                boundary_ns = time.monotonic_ns()
            except BaseException:
                boundary_ns = None
        if boundary_cpu_ns is None and self.__cpu_clock is not None:
            try:
                boundary_cpu_ns = self.__cpu_clock()
            except BaseException:
                boundary_cpu_ns = None
        wall_ms, thread_cpu_ms = self.__elapsed_ms(boundary_ns, boundary_cpu_ns)
        failed = exc_type is not None
        lock_wait_ms = wall_ms if self.__stage.endswith("_lock_wait") else None
        lock_hold_ms = wall_ms if self.__stage.endswith("_lock_hold") else None
        self.__record(
            "error" if failed else "complete",
            "failed" if failed else "completed",
            wall_ms,
            thread_cpu_ms,
            lock_wait_ms=lock_wait_ms,
            lock_hold_ms=lock_hold_ms,
            boundary_ns=boundary_ns,
        )
        return False

    def __elapsed_ms(
            self, boundary_ns: Optional[int] = None,
            boundary_cpu_ns: Optional[int] = None,
    ) -> tuple[int, Optional[int]]:
        try:
            started_wall_ns = self.__started_wall_ns
            if type(started_wall_ns) is not int:
                return 0, None
            ended_wall_ns = boundary_ns if type(boundary_ns) is int else time.monotonic_ns()
            wall_ns = ended_wall_ns - started_wall_ns
        except BaseException:
            return 0, None
        thread_cpu_ms: Optional[int] = None
        cpu_clock = self.__cpu_clock
        started_cpu_ns = self.__started_cpu_ns
        if cpu_clock is not None and type(started_cpu_ns) is int:
            try:
                ended_cpu_ns = boundary_cpu_ns if type(boundary_cpu_ns) is int else cpu_clock()
                cpu_ns = ended_cpu_ns - started_cpu_ns
                thread_cpu_ms = _bounded_model_finalization_duration_ms(
                    max(0, cpu_ns // 1_000_000),
                )
            except BaseException:
                self.__cpu_clock = None
                self.__cpu_clock_name = "unavailable"
        return (
            _bounded_model_finalization_duration_ms(max(0, wall_ns // 1_000_000)),
            thread_cpu_ms,
        )

    def __record(
            self, phase: str, outcome: str, wall_ms: int, thread_cpu_ms: Optional[int],
            *, lock_wait_ms: Optional[int], lock_hold_ms: Optional[int],
            boundary_ns: Optional[int] = None,
    ) -> None:
        if self.__defer_recording and not (self.__eager_entry and phase == "entry"):
            event = (
                phase, outcome, wall_ms, thread_cpu_ms, lock_wait_ms, lock_hold_ms,
                boundary_ns if type(boundary_ns) is int else self.__boundary_ns,
            )
            if phase == "entry":
                self.__pending_entry = event
            else:
                self.__pending_terminal = event
            return
        self.__emit(phase, outcome, wall_ms, thread_cpu_ms, lock_wait_ms, lock_hold_ms,
                    boundary_ns if type(boundary_ns) is int else self.__boundary_ns)

    def flush(self) -> None:
        """Emit this span's bounded captured events after the raw lock releases."""
        pending_entry = self.__pending_entry
        self.__pending_entry = None
        if pending_entry is not None:
            self.__emit(*pending_entry)
        pending_terminal = self.__pending_terminal
        self.__pending_terminal = None
        if pending_terminal is not None:
            self.__emit(*pending_terminal)

    def continuation(self, stage: str) -> "_ModelFinalizationBreadcrumbSpan":
        """Reuse the gate resolved before the original acquire for a later lock segment."""
        span = _ModelFinalizationBreadcrumbSpan(self.__controller, stage, self.__correlation, defer_recording=True)
        span.__prepared = True
        span.__enabled = self.__enabled
        span.__effective_correlation = self.__effective_correlation
        return span

    def set_correlation_snapshot(self, value: object) -> None:
        """Sanitize a raw boundary snapshot after leaving the sensitive lock."""
        self.__effective_correlation = _safe_lftp_status_poll_correlation(value)

    def __emit(
            self, phase: str, outcome: str, wall_ms: int, thread_cpu_ms: Optional[int],
            lock_wait_ms: Optional[int], lock_hold_ms: Optional[int],
            boundary_ns: Optional[int],
    ) -> None:
        controller = self.__controller
        try:
            recorder = getattr(getattr(controller, "events", None), "record", None)
        except BaseException:
            return
        if not callable(recorder):
            return
        correlation = self.__effective_correlation
        if correlation is None:
            # Directly invoking __record is not part of the public seam, but
            # retain the fixed fallback if a future caller bypasses __enter__.
            correlation = self.__correlation
        if correlation is None:
            correlation = "model-update:aggregate"
        details = {
            "schema": _MODEL_FINALIZATION_TRACE_SCHEMA,
            "phase": phase,
            "stage": self.__stage,
            "outcome": outcome,
            "wall_ms": wall_ms,
            "thread_cpu_ms": thread_cpu_ms,
            "cpu_clock": self.__cpu_clock_name,
            "lock_wait_ms": lock_wait_ms,
            "lock_hold_ms": lock_hold_ms,
            "boundary_monotonic_ns": boundary_ns,
        }
        try:
            recorder(
                stage=_MODEL_FINALIZATION_TRACE_STAGE,
                message="model_finalization_{}".format(phase),
                details=details,
                event_type="failure" if phase == "error" else "state_transition",
                category=_MODEL_FINALIZATION_TRACE_CATEGORY,
                level="info",
                corr_id=correlation,
                flow_id=correlation,
                trace_scope="aggregate",
            )
        except BaseException:
            try:
                logger = getattr(controller, "logger", None)
            except BaseException:
                logger = None
            if logger is not None:
                try:
                    logger.debug("Ignoring model finalization breadcrumb failure", exc_info=True)
                except BaseException:
                    pass

    def __resolve_correlation(self) -> str:
        if self.__correlation is not None:
            return self.__correlation
        try:
            correlation = _safe_lftp_status_poll_correlation(
                getattr(getattr(self.__controller, "_poll_trace", None), "correlation", None),
            )
        except BaseException:
            correlation = None
        return correlation if correlation is not None else "model-update:aggregate"


def _ModelUpdateTimedModelLock(model_lock, diagnostics, controller=None, correlation=None) -> MeasuredLock:
    return MeasuredLock(
        model_lock, diagnostics, partial(_ModelFinalizationBreadcrumbSpan, controller, correlation=correlation),
    )
