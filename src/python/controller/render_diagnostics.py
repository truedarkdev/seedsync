"""Report detached render observations after the controller releases shared state."""

import json
from collections import Counter
from contextlib import contextmanager, suppress
from threading import Lock, Thread, local
from time import monotonic_ns, time_ns
from typing import Any, Generator, Mapping, NamedTuple, cast

from common.breadcrumb_trace import BreadcrumbTraceEmitter, is_critical_breadcrumb, opaque_trace_correlation
from common.performance_diagnostics import (
    DURATION_CONTROLLER_RENDER_DRAIN, DURATION_RENDER_OBSERVER_DELIVERY, DURATION_RENDER_OBSERVER_FALLBACK, StageTimer,
)


class _Record(NamedTuple):
    emitter: BreadcrumbTraceEmitter
    observed_ns: int
    message: str
    details: object
    metadata: dict[str, Any]
    publication: bool = False


_current = local()
_LIMIT = 8192
_BULK = 128
# These producers transfer fresh, bounded scalar dictionaries. Never queue a
# live model, scanner object, mutable context, or caller-supplied payload.
_DETACHED = frozenset({
    "model_candidate", "model_live_publication", "model_presentation_anomaly",
    "persist_authority_before", "persist_authority_after",
    "mixed_root_decision", "root_default_decision",
})


def coalesce_key(event: str, stage: str, correlation: str, details: Mapping[str, object]) -> str:
    payload = {"event": event, "stage": stage, "corr_id": correlation, "details": details}
    return opaque_trace_correlation(json.dumps(payload, sort_keys=True, default=str))


def defer_publication(emitter: BreadcrumbTraceEmitter | None, event: str, file_id: str,
                      details: dict[str, object]) -> bool:
    """The real asynchronous emitter cannot acknowledge retention at enqueue time."""
    pending: _TurnBuffer | None = getattr(_current, "pending", None)
    if pending is None or type(emitter) is not BreadcrumbTraceEmitter:
        return False
    pending.append(_Record(emitter, time_ns(), event, {**details, "monotonic_ms": monotonic_ns() // 1_000_000}, {
        "stage": "persist_authority", "event_type": "diagnostic", "category": "lifecycle.persist", "level": "info",
        "corr_id": opaque_trace_correlation(file_id), "trace_scope": "flow",
    }, publication=True))
    return True


def _full_prefix(records: list[_Record], start: int) -> int:
    """Keep critical and progress records on their own admission paths."""
    emitter = records[start].emitter
    gates = []
    for event in records[start:start + 64]:
        meta = event.metadata
        if (event.emitter is not emitter or "_root_progress" in meta
                or is_critical_breadcrumb("model_builder", event.message, event.details, meta)):
            break
        gates.append((meta.get("category", "model_builder"), meta.get("level", "info")))
    return emitter.reject_full_render_prefix(gates) if gates else 0


def _send(records: list[_Record]) -> None:
    dropped = False
    index = 0
    retry = 0
    while index < len(records):
        if dropped and index >= retry:
            # A policy refusal may also report "dropped". Bound speculative
            # work when there is no confirmed pressure.
            retry = index + 64
            with suppress(Exception):
                rejected = _full_prefix(records, index)
                if rejected:
                    index += rejected
                    retry = index
                    if index == len(records):
                        break
        event = records[index]
        index += 1
        dropped = False
        with suppress(Exception):
            if event.publication:
                details = cast(dict[str, object], event.details)
                semantic = {key: value for key, value in details.items()
                            if key not in ("candidate_version", "live_version", "monotonic_ms")}
                event.metadata["_coalesce_key"] = coalesce_key(
                    event.message, event.metadata["stage"], event.metadata["corr_id"], semantic,
                )
            dropped = event.emitter.record_observation(
                event.observed_ns, "model_builder", event.message, event.details, event.metadata,
            ) == "dropped"
            if not dropped:
                retry = index
    records.clear()


def _overflow(records: list[_Record], diagnostics: object | None) -> None:
    """Account for a full local backlog without preparing a second batch on the controller."""
    counts: Counter[tuple[BreadcrumbTraceEmitter, str, str]] = Counter()
    for event in records:
        meta = event.metadata
        if "_root_progress" in meta or is_critical_breadcrumb("model_builder", event.message, event.details, meta):
            # Critical observations retain their independent process queue.
            _send([event])
        else:
            counts[event.emitter, meta.get("category", "model_builder"), meta.get("level", "info")] += 1
    rejected = sum(emitter.reject_render_overflow(category, level, n)
                   for (emitter, category, level), n in counts.items())
    increment = getattr(diagnostics, "increment", None)
    if rejected and callable(increment):
        increment("render_observer_overflow", rejected)


class RenderDelivery:
    """One bounded sender for large bursts of detached render observations."""

    def __init__(self) -> None:
        self._guard = Lock()
        self._worker: Thread | None = None
        self._pending: list[_Record] = []
        self._closed = False

    def offer(self, records: list[_Record], diagnostics: object | None) -> bool:
        # Ordinary small turns stay inline. Once a send is active, append
        # subsequent turns in order without ever waiting on the emitter.
        if len(records) < _BULK and self._worker is None:
            return False
        with self._guard:
            if self._closed:
                return False
            if self._worker is None:
                worker = Thread(target=self._drain, args=(diagnostics,), name="SeedSyncRenderTrace", daemon=True)
                worker.start()
                self._worker = worker
            # Reserve one small turn beyond the bulk limit. A wide refresh
            # must not crowd out the next ordinary progress observation.
            limit = _LIMIT + (_BULK if len(records) < _BULK else 0)
            available = max(0, limit - len(self._pending))
            self._pending.extend(records[:available])
        if available < len(records):
            # The accepted prefix belongs to the sender even if accounting fails.
            with suppress(Exception):
                _overflow(records[available:], diagnostics)
        return True

    def _drain(self, diagnostics: object | None) -> None:
        timer = StageTimer(diagnostics)
        while True:
            with self._guard:
                if not self._pending:
                    self._worker = None
                    return
                records, self._pending = self._pending, []
            timer.switch(DURATION_RENDER_OBSERVER_DELIVERY)
            try:
                _send(records)
            finally:
                timer.finish()

    def close(self) -> None:
        with self._guard:
            self._closed = True
            worker = self._worker
        if worker is not None:
            worker.join(timeout=2)
            if worker.is_alive():
                raise TimeoutError("Render diagnostics still pending at shutdown")


class _TurnBuffer:
    def __init__(self, delivery: RenderDelivery | None, diagnostics: object | None) -> None:
        self.records: list[_Record] = []
        self._delivery, self._diagnostics = delivery, diagnostics

    def append(self, record: _Record) -> None:
        if len(self.records) >= _LIMIT:
            self.flush()
        self.records.append(record)

    def flush(self) -> None:
        if self._delivery is not None:
            with suppress(Exception):
                if self._delivery.offer(self.records, self._diagnostics):
                    self.records.clear()
                    return
        # Small turns without an active worker and failed launches still use
        # normal policy, redaction and loss accounting.
        if self._delivery is None or len(self.records) < _BULK:
            _send(self.records)
            return
        timer = StageTimer(self._diagnostics)
        timer.switch(DURATION_RENDER_OBSERVER_FALLBACK)
        try:
            _send(self.records)
        finally:
            timer.finish()


@contextmanager
def render_observations(timer: StageTimer | None = None, delivery: RenderDelivery | None = None,
                        diagnostics: object | None = None) -> Generator[None, None, None]:
    """Only the outer turn drains. A thread outside that turn emits normally."""
    if getattr(_current, "pending", None) is not None:
        yield
        return
    pending = _TurnBuffer(delivery, diagnostics)
    _current.pending = pending
    try:
        yield
    finally:
        del _current.pending
        if pending.records:
            # Only the final flush is outside the controller's existing stages.
            if timer is not None:
                timer.switch(DURATION_CONTROLLER_RENDER_DRAIN)
            try:
                pending.flush()
            finally:
                if timer is not None:
                    timer.finish()


def record_render(emitter: BreadcrumbTraceEmitter, message: str, details: object, **metadata: Any) -> str:
    pending: _TurnBuffer | None = getattr(_current, "pending", None)
    if pending is None or type(emitter) is not BreadcrumbTraceEmitter or message not in _DETACHED:
        return emitter.record("model_builder", message, details, **metadata)
    pending.append(_Record(emitter, time_ns(), message, details, metadata))
    return "deferred"
