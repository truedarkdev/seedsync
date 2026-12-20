"""Optional, identity-free diagnostics for model reads and scoped streams."""

from __future__ import annotations

import time
from contextlib import suppress
from dataclasses import dataclass

from common.breadcrumb_trace import breadcrumb_effectively_enabled, opaque_trace_correlation
from model import ModelError


_PAGE_TRACE = "model_page_snapshot"
_MAX_COUNTER = 2_147_483_647
SCAN_AUTHORITY_PROJECTION = "_scan_authority_projection"
_STREAM_SNAPSHOT_PHASES = frozenset({"atomic_registered", "initial_page_emitted"})
_STREAM_TIMING_PHASES = frozenset({
    "handler_entry", "priority", "page_listener_snapshot", "initial_sse_preparation", "generator_finally",
})
_STREAM_TIMING_OUTCOMES = frozenset({"started", "completed", "error", "cancelled", "unavailable"})
_SCAN_OUTCOMES = frozenset({"adopt", "publish", "reject", "no_op"})
_SCAN_REASONS = frozenset({
    "no_scan_event", "pair_delta_adopted", "source_buckets_adopted", "source_buckets_adopted_after_pair_fallback",
    "published_after_active_delta_rejection", "published_after_pair_fallback", "published",
    "active_delta_rejected", "pair_delta_fallback", "joint_not_final", "comparison_proven_noop",
    "unknown_overlay_retained", "no_change",
})


def _counter(value: object, *, bounded: bool = True) -> int | None:
    return value if type(value) is int and value >= 0 and (not bounded or value <= _MAX_COUNTER) else None


def _enum(value: object, allowed: frozenset[str]) -> str:
    return value if type(value) is str and value in allowed else "unknown"


def scan_authority_projection(snapshot: object) -> dict[str, object]:
    source = snapshot if isinstance(snapshot, dict) else {}
    return {
        **{key: _counter(source.get(key)) for key in
           ("publication_id", "model_version", "local_scan_generation", "remote_scan_generation")},
        "outcome": _enum(source.get("outcome"), _SCAN_OUTCOMES),
        "reason": _enum(source.get("reason"), _SCAN_REASONS),
    }


def scoped_stream_trace_enabled(trace: object) -> bool:
    return breadcrumb_effectively_enabled(trace, "model_stream", "debug")


def record_scoped_stream(trace: object, phase: str, scope_id: object, page: object, timing: object, *, legacy: bool) -> None:
    """Emit the fixed model stream schema outside the model transaction."""
    with suppress(Exception):
        if not scoped_stream_trace_enabled(trace):
            return
        if phase not in _STREAM_SNAPSHOT_PHASES and phase not in _STREAM_TIMING_PHASES:
            return
        if not isinstance(page, dict):
            if phase in _STREAM_SNAPSHOT_PHASES:
                return
            page = {}
        records = page.get("records")
        count = len(records) if isinstance(records, list) else 0
        version = _counter(page.get("model_version"), bounded=phase not in _STREAM_SNAPSHOT_PHASES)
        details: dict[str, object] = {
            "phase": phase, "scope_kind": "legacy" if legacy else "scoped",
            "record_count_bucket": "0" if count == 0 else "1" if count == 1 else "2-4" if count <= 4 else "5+",
            "model_version": version, "next_page": type(page.get("next_cursor")) is str,
        }
        if phase in _STREAM_SNAPSHOT_PHASES:
            authority = scan_authority_projection(page.get(SCAN_AUTHORITY_PROJECTION))
            details.update(
                stream_linkage="linked" if version is not None else "unlinked",
                scan_publication_id=authority["publication_id"], scan_global_version=authority["model_version"],
                scan_local_generation=authority["local_scan_generation"], scan_remote_generation=authority["remote_scan_generation"],
                scan_outcome=authority["outcome"], scan_reason=authority["reason"],
            )
        else:
            timing = timing if isinstance(timing, dict) else {}
            duration = _counter(timing.get("duration_ms"), bounded=False)
            duration = min(duration, _MAX_COUNTER) if duration is not None else None
            details.update(outcome=_enum(timing.get("outcome"), _STREAM_TIMING_OUTCOMES), duration_ms=duration,
                           duration_bucket=_duration_bucket(duration), scope_version=version,
                           browser_correlation="opaque_scope_time_version", correlation_ambiguity="unresolved",
                           timestamp_basis="collector_utc")
            if phase == "initial_sse_preparation":
                details["delivery_semantic"] = "prepared_before_yield_not_sent"
        record = getattr(trace, "record", None)
        if callable(record):
            record("model_stream", f"scoped_stream_{phase}", details, stage="scoped_model_stream",
                   event_type="diagnostic", corr_id=opaque_trace_correlation(scope_id), trace_scope="flow",
                   category="model_stream", level="debug")


def _duration_bucket(duration: int | None) -> str:
    if duration is None:
        return "unknown"
    return next((bucket for limit, bucket in ((5, "0-4"), (20, "5-19"), (100, "20-99"),
                                              (500, "100-499"), (2000, "500-1999")) if duration < limit), "2000+")


def _clock() -> int | None:
    with suppress(Exception):
        return time.monotonic_ns()
    return None


def _elapsed(start: int | None, end: int | None) -> int | None:
    return min(_MAX_COUNTER, max(0, (end - start) // 1_000_000)) if start is not None and end is not None else None


@dataclass
class PageTiming:
    started: int | None
    acquired: int | None = None
    finished: int | None = None
    unavailable: bool = False
    detached: bool = False

    @classmethod
    def begin(cls, trace: object) -> PageTiming | None:
        with suppress(Exception):
            configured = getattr(trace, "is_explicitly_configured", None)
            if breadcrumb_effectively_enabled(trace, _PAGE_TRACE, "debug") and callable(configured) and configured(_PAGE_TRACE) is True:
                return cls(_clock())
        return None

    def entered(self) -> None:
        self.acquired = _clock()

    def released(self) -> None:
        self.finished = _clock()

    def emit(self, trace: object, scope: str, page: dict[str, object] | None, error: BaseException | None) -> None:
        with suppress(Exception):
            captured = page or {}
            elapsed = _elapsed(self.acquired, self.finished)
            details = {
                "scope_version": _counter(captured.get("model_version")),
                "global_version": _counter(captured.get("_global_model_version")),
                "lock_wait_ms": 0 if self.detached else _elapsed(self.started, self.acquired),
                "lock_hold_ms": 0 if self.detached else elapsed, "snapshot_elapsed_ms": elapsed,
                "outcome": "success" if error is None else "error",
            }
            if error is not None:
                details["error_class"] = _page_error_kind(error) if not self.unavailable else "unknown"
            record = getattr(trace, "record", None)
            if callable(record):
                record("controller", _PAGE_TRACE, details, stage=_PAGE_TRACE, event_type="diagnostic",
                       corr_id=opaque_trace_correlation(scope), trace_scope="flow", category=_PAGE_TRACE, level="debug")


def _page_error_kind(error: BaseException) -> str:
    if isinstance(error, (KeyboardInterrupt, SystemExit)):
        return "cancelled"
    if isinstance(error, ModelError):
        return "model_error"
    return "runtime_error" if isinstance(error, RuntimeError) else "unknown"
