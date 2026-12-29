"""Worker-local, opt-in observations. Never include a command, path or response."""

from contextlib import suppress
from contextvars import ContextVar
from time import monotonic_ns
from typing import Callable, TypeVar


_current: ContextVar[dict | None] = ContextVar("native_poll", default=None)
_T = TypeVar("_T")


def stamp(event: dict | None, key: str) -> None:
    """Keep the first occurrence of a fixed scheduling boundary for this poll."""
    if event is not None:
        with suppress(Exception):
            event.setdefault(key, str(monotonic_ns()))


def reset_frame() -> None:
    """A connection-grace retry may replace an empty first reply."""
    with suppress(Exception):
        current = _current.get()
        if current is not None:
            current.pop("reason", None)


def note(reason: str) -> None:
    """The first structural refusal is the most specific."""
    with suppress(Exception):
        current = _current.get()
        if current is not None:
            current.setdefault("reason", reason)


def measure(read: Callable[[], _T], event: dict) -> _T:
    try:
        token = _current.set(event)
    except Exception:
        return read()
    try:
        with suppress(Exception):
            event["start_ns"] = str(monotonic_ns())
        return read()
    finally:
        with suppress(Exception):
            _current.reset(token)
        with suppress(Exception):
            event["end_ns"] = str(monotonic_ns())


def note_stage(event: dict, key: str, outcome: str) -> None:
    """Attach the subsequent worker check without replacing the parser's reason."""
    from common.breadcrumb_trace import opaque_trace_correlation

    checks = event.setdefault("stage_checks", [])
    if len(checks) < 32:
        checks.append({
            "completion_correlation": "completion:" + opaque_trace_correlation(key),
            "outcome": outcome,
            "checked_ns": str(monotonic_ns()),
        })


def note_candidate(event: dict, key: str, reason: str) -> None:
    """Bound pre-poll evidence separately from checks performed by the worker."""
    from common.breadcrumb_trace import opaque_trace_correlation

    entries = event.setdefault("stage_candidates", [])
    if len(entries) >= 32:
        event["stage_candidates_truncated"] = True
        return
    entries.append({"completion_correlation": "completion:" + opaque_trace_correlation(key), "outcome": reason})
