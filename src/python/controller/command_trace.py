"""Own per-command timing and bounded Queue ingress events across thread handoffs."""

from __future__ import annotations

from contextlib import contextmanager, suppress
import re
import secrets
import time
from typing import Callable, Iterator, Protocol

from common.breadcrumb_trace import breadcrumb_effectively_enabled, opaque_trace_correlation


from .command import Command


Timing = dict[str, object]
_TIMING_FIELDS = (
    "handler_entry_ns", "handler_resolved_ns", "admission_attempt_ns",
    "flow_id_lock_attempt_ns", "flow_id_lock_acquired_ns",
    "flow_lock_attempt_ns", "flow_lock_acquired_ns", "queue_put_start_ns", "queue_put_ns",
    "admission_complete_ns", "work_lock_attempt_ns", "work_lock_acquired_ns",
    "queue_get_ns", "model_resolved_ns", "previous_record_timing",
)
_TIMING_KEYS = frozenset(_TIMING_FIELDS)
_HANDLER_FIELDS = frozenset(("handler_entry_ns", "handler_resolved_ns"))
_PHASES = frozenset(("handler_enter", "queue_put", "before_wait", "dequeued", "callback", "wait_return"))
_OUTCOMES = {
    "callback": ("success", "failure"),
    "wait_return": ("success", "failure", "timeout", "unknown"),
}


class TimedCommand(Protocol):
    diagnostic_timing: Timing | None


def bind_queue_callbacks(command: Command, file_id: str, flow_id: str | None) -> None:
    """Carry both correlations beyond dispatch retirement, even for partial callback interfaces."""
    command.queue_trace_flow_id = flow_id
    command.completion_trace_correlation = None
    with suppress(Exception):
        command.completion_trace_correlation = "completion:" + opaque_trace_correlation(file_id)
    for callback in command.callbacks:
        with suppress(Exception):
            callback.queue_trace_flow_id = flow_id
        with suppress(Exception):
            callback.completion_trace_correlation = command.completion_trace_correlation


def now_ns() -> int | None:
    try:
        return time.monotonic_ns()
    except BaseException:
        return None


def timing_for(command: TimedCommand) -> Timing | None:
    try:
        timing = getattr(command, "diagnostic_timing", None)
        if type(timing) is dict and timing.keys() == _TIMING_KEYS:
            return timing
    except Exception:
        pass
    return None


def begin_admission(command: TimedCommand, enabled: Callable[[], bool]) -> Timing | None:
    # Include the diagnostic gate itself in admission latency.
    started = now_ns()
    try:
        if enabled():
            supplied = getattr(command, "diagnostic_timing", None)
            if supplied is None or (isinstance(supplied, dict) and supplied.keys() == _HANDLER_FIELDS):
                timing: Timing = dict.fromkeys(_TIMING_FIELDS)
                for key, value in (supplied or {}).items():
                    if type(value) is int and value >= 0:
                        timing[key] = value
                command.diagnostic_timing = timing
        timing = timing_for(command)
        if timing is not None:
            timing["admission_attempt_ns"] = started
        return timing
    except Exception:
        return None


def stamp(timing: Timing | None, field: str) -> None:
    if timing is not None:
        timing[field] = now_ns()


def dequeue(command: TimedCommand, attempted: int | None, acquired: int | None) -> Timing | None:
    timing = timing_for(command)
    if timing is not None:
        timing["work_lock_attempt_ns"] = attempted
        timing["work_lock_acquired_ns"] = acquired
        stamp(timing, "queue_get_ns")
    return timing


@contextmanager
def recording(timing: Timing | None, message: str) -> Iterator[None]:
    """Expose the in-flight write to concurrent readers and settle it even on failure."""
    if timing is None:
        yield
        return
    start = now_ns()
    timing["previous_record_timing"] = (message if start is not None else "unknown", start, None, None)
    try:
        yield
    finally:
        end = now_ns()
        timing["previous_record_timing"] = (
            (message, start, end, max(0, end - start))
            if start is not None and end is not None else ("unknown", None, None, None)
        )


def timing_correlation(action: str, flow_id: str | None, *, timed: bool = False) -> str | None:
    if isinstance(flow_id, str) and (timed or action == "DELETE_LOCAL"):
        try:
            return opaque_trace_correlation(flow_id)
        except Exception:
            pass
    return None


def event_details(
        details: dict[str, object], timing: Timing | None, message: str,
        flow_id: str | None, action: str, queue_flow: str | None,
) -> dict[str, object]:
    terminal = message in ("command_dispatched", "command_finished")
    extra: dict[str, object] = {}
    correlation = timing_correlation(action, flow_id, timed=timing is not None)
    if timing is not None:
        extra["admission_timing"] = {"schema": "command_admission_timing.v1", "correlation": correlation, **timing}
    if terminal and correlation is not None:
        extra["timing_correlation"] = correlation
    if terminal and action == "QUEUE" and isinstance(queue_flow, str) and re.fullmatch(
            r"fractional-queue:[0-9a-f]{16}", queue_flow):
        extra["queue_operation_flow"] = queue_flow
    return {**details, **extra} if extra else details


def _ingress_enabled(trace: object) -> bool:
    explicit = getattr(trace, "is_explicitly_configured", None)
    return (callable(explicit) and explicit("queue.admission") is True
            and breadcrumb_effectively_enabled(trace, "queue.admission", "info"))


def begin_ingress(trace: object) -> str | None:
    try:
        if _ingress_enabled(trace):
            token = secrets.token_hex(16)
            record_ingress(trace, token, "handler_enter")
            return token
    except BaseException:
        pass
    return None


def record_ingress(trace: object, token: object, phase: str, outcome: str | None = None) -> None:
    try:
        if type(token) is not str or re.fullmatch(r"[0-9a-f]{32}", token) is None or phase not in _PHASES:
            return
        if phase in _OUTCOMES and outcome not in _OUTCOMES[phase]:
            return
        if not _ingress_enabled(trace):
            return
        now = now_ns()
        if type(now) is not int or now < 0:
            return
        details: dict[str, object] = {"schema": "queue_ingress.v1", "phase": phase, "monotonic_ns": now}
        if phase in _OUTCOMES:
            details["outcome"] = outcome
        record = getattr(trace, "record")
        record("controller", "queue_ingress", details, stage="queue_ingress", category="queue.admission",
               level="info", event_type="diagnostic", corr_id="queue-ingress:" + token, trace_scope="flow")
    except BaseException:
        pass
