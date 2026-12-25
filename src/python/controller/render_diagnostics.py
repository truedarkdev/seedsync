"""Report detached render observations after the controller releases shared state."""

import json
from contextlib import contextmanager, suppress
from threading import local
from time import monotonic_ns, time_ns
from typing import Any, Generator, Mapping, NamedTuple, cast

from common.breadcrumb_trace import BreadcrumbTraceEmitter, opaque_trace_correlation
from common.performance_diagnostics import DURATION_CONTROLLER_RENDER_DRAIN, StageTimer


class _Record(NamedTuple):
    emitter: BreadcrumbTraceEmitter
    observed_ns: int
    message: str
    details: object
    metadata: dict[str, Any]
    publication: bool = False


_current = local()
_LIMIT = 8192
# These producers transfer fresh, bounded scalar dictionaries. Never queue a
# live model, scanner object, mutable context, or caller-supplied payload.
_DETACHED = frozenset({
    "model_candidate", "model_live_publication", "model_presentation_anomaly",
    "mixed_root_decision", "root_default_decision",
})


def coalesce_key(event: str, stage: str, correlation: str, details: Mapping[str, object]) -> str:
    payload = {"event": event, "stage": stage, "corr_id": correlation, "details": details}
    return opaque_trace_correlation(json.dumps(payload, sort_keys=True, default=str))


def defer_publication(emitter: BreadcrumbTraceEmitter | None, event: str, file_id: str,
                      details: dict[str, object]) -> bool:
    """The real asynchronous emitter cannot acknowledge retention at enqueue time."""
    pending: list[_Record] | None = getattr(_current, "pending", None)
    if pending is None or type(emitter) is not BreadcrumbTraceEmitter:
        return False
    if len(pending) >= _LIMIT:
        _send(pending)
    pending.append(_Record(emitter, time_ns(), event, {**details, "monotonic_ms": monotonic_ns() // 1_000_000}, {
        "stage": "persist_authority", "event_type": "diagnostic", "category": "lifecycle.persist", "level": "info",
        "corr_id": opaque_trace_correlation(file_id), "trace_scope": "flow",
    }, publication=True))
    return True


def _send(records: list[_Record]) -> None:
    for event in records:
        with suppress(Exception):
            if event.publication:
                details = cast(dict[str, object], event.details)
                semantic = {key: value for key, value in details.items()
                            if key not in ("candidate_version", "live_version", "monotonic_ms")}
                event.metadata["_coalesce_key"] = coalesce_key(
                    event.message, event.metadata["stage"], event.metadata["corr_id"], semantic,
                )
            event.emitter.record_observation(
                event.observed_ns, "model_builder", event.message, event.details, event.metadata,
            )
    records.clear()


@contextmanager
def render_observations(timer: StageTimer | None = None) -> Generator[None, None, None]:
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
        if records:
            # Only the final flush is outside the controller's existing stages.
            if timer is not None:
                timer.switch(DURATION_CONTROLLER_RENDER_DRAIN)
            try:
                _send(records)
            finally:
                if timer is not None:
                    timer.finish()


def record_render(emitter: BreadcrumbTraceEmitter, message: str, details: object, **metadata: Any) -> str:
    pending: list[_Record] | None = getattr(_current, "pending", None)
    if pending is None or type(emitter) is not BreadcrumbTraceEmitter or message not in _DETACHED:
        return emitter.record("model_builder", message, details, **metadata)
    if len(pending) >= _LIMIT:
        # Keep the original delivery path available even on oversized updates.
        _send(pending)
    pending.append(_Record(emitter, time_ns(), message, details, metadata))
    return "deferred"
