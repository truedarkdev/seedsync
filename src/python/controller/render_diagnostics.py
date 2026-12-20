"""Report detached render observations after the controller releases shared state."""

from contextlib import contextmanager, suppress
from threading import local
from time import time_ns
from typing import Any, Generator, NamedTuple

from common.breadcrumb_trace import BreadcrumbTraceEmitter


class _Record(NamedTuple):
    emitter: BreadcrumbTraceEmitter
    observed_ns: int
    message: str
    details: object
    metadata: dict[str, Any]


_current = local()
_LIMIT = 8192
# These producers transfer fresh, bounded scalar dictionaries. Never queue a
# live model, scanner object, mutable context, or caller-supplied payload.
_DETACHED = frozenset({
    "model_candidate", "model_live_publication", "model_presentation_anomaly",
    "mixed_root_decision", "root_default_decision",
})


def _send(records: list[_Record]) -> None:
    for event in records:
        with suppress(Exception):
            event.emitter.record_observation(
                event.observed_ns, "model_builder", event.message, event.details, event.metadata,
            )
    records.clear()


@contextmanager
def render_observations() -> Generator[None, None, None]:
    """Only the outer turn drains. A thread outside that turn emits normally."""
    if getattr(_current, "pending", None) is not None:
        yield
        return
    records: list[_Record] = []
    _current.pending = records
    try:
        yield
    finally:
        del _current.pending
        _send(records)


def record_render(emitter: BreadcrumbTraceEmitter, message: str, details: object, **metadata: Any) -> str:
    pending: list[_Record] | None = getattr(_current, "pending", None)
    if pending is None or type(emitter) is not BreadcrumbTraceEmitter or message not in _DETACHED:
        return emitter.record("model_builder", message, details, **metadata)
    if len(pending) >= _LIMIT:
        # Keep the original delivery path available even on oversized updates.
        _send(pending)
    pending.append(_Record(emitter, time_ns(), message, details, metadata))
    return "deferred"
