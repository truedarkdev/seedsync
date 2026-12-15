"""One correlation per status poll, independent of transport and model authority."""

from __future__ import annotations

from contextlib import contextmanager, suppress
from contextvars import ContextVar
from dataclasses import dataclass
import time
from functools import partial
import secrets
from typing import Callable, Mapping, Sized

from common.breadcrumb_trace import BreadcrumbTraceCollector, breadcrumb_effectively_enabled, safe_lftp_poll_correlation
from .active_progress_trace import CATEGORY as ACTIVE_PROGRESS


_STATUS = "transfer.lftp.status"
_CONSUMERS = (
    ("model.progress", "debug"), (ACTIVE_PROGRESS, "info"),
    (_STATUS, "debug"), (_STATUS, "warning"),
    ("transfer.lftp", "debug"), ("transfer.lftp", "warning"), ("completion.gate", "info"),
)


def enabled(trace: object, gate: Callable[[object, str, str], bool] = breadcrumb_effectively_enabled) -> bool:
    return any(gate(trace, category, level) for category, level in _CONSUMERS)


# Only the calling context participates. Other pairs publishing on another
# thread keep their own clocks and never wait for this transaction to drain.
_pending = ContextVar("pending_progress_steps", default=None)


@contextmanager
def deferred_publications():
    """Defer this transaction's lineage writes until the model lock is free."""
    if _pending.get() is not None:
        yield
        return
    steps = []
    token = _pending.set(steps)
    try:
        yield
    finally:
        _pending.reset(token)
        for trace, correlation, phase, details, stamp in steps:
            with suppress(Exception):
                emit = getattr(trace, "record_progress_lineage", None)
                if isinstance(trace, BreadcrumbTraceCollector):
                    emit(correlation, phase, details, observed_ns=stamp)
                elif callable(emit):
                    emit(correlation, phase, details)


def record(trace: object, correlation: object, phase: str, details: Mapping[str, object] | None = None) -> None:
    try:
        if safe_lftp_poll_correlation(correlation) is not None:
            steps = _pending.get()
            if steps is not None:
                # The updater supplies small immutable scalars in fresh detail dictionaries.
                steps.append((trace, correlation, phase, details, time.monotonic_ns()))
                return
            emit = getattr(trace, "record_progress_lineage", None)
            if callable(emit):
                emit(correlation, phase, details)
    except Exception:
        pass


@dataclass
class PollTrace:
    correlation: str | None = None
    _signature: tuple | None = None

    def take(self) -> str | None:
        token, self.correlation = self.correlation, None
        return safe_lftp_poll_correlation(token)

    def begin(self, context: object, backend: object) -> tuple[str | None, str | None, Callable[..., None] | None]:
        """Bind worker callbacks to the submitted token even if the current token is retired."""
        self.correlation = None
        try:
            trace = getattr(context, "breadcrumb_trace", None)
            if getattr(backend, "backend_name", "lftp") != "rclone" and enabled(trace):
                command = any(breadcrumb_effectively_enabled(trace, _STATUS, level) for level in ("debug", "warning"))
                token = self.correlation = "lftp-poll:" + secrets.token_hex(8)
                observe = partial(record, trace, token)
                observe("status_submit")
                return token, token if command else None, observe
        except Exception:
            self.correlation = None
        return None, None, None

    def snapshot(self, context: object, backend: object, token: str | None,
                 statuses: Sized, healthy: bool, disposition: str) -> None:
        try:
            from lftp.lftp import _record_lftp_status_poll_breadcrumb, _lftp_trace_count_bucket
            trace = getattr(context, "breadcrumb_trace", None)
            if not breadcrumb_effectively_enabled(trace, _STATUS, "info" if healthy else "warning"):
                return
            observed = getattr(backend, "_last_status_diagnostic_input", None)
            known = isinstance(observed, dict) and observed.get("poll_correlation") == token
            phase = observed.get("input_phase") if known else "unknown"
            outcome = observed.get("parser_outcome") if known else "not_attempted"
            count = len(statuses)
            signature = (healthy, _lftp_trace_count_bucket(count), phase, outcome, disposition)
            if signature != self._signature:
                _record_lftp_status_poll_breadcrumb(
                    trace, token, "snapshot", process_alive=None, status_count=count, healthy=healthy,
                    input_phase=phase, parser_outcome=outcome, snapshot_disposition=disposition,
                )
                self._signature = signature
        except Exception:
            pass
