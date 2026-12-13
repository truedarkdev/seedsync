"""Bind optional LFTP executor observations without changing command admission."""

from __future__ import annotations

import re
import secrets
import time
from contextlib import suppress
from functools import partial
from typing import Callable

from common.breadcrumb_trace import breadcrumb_effectively_enabled as enabled

from .lftp_operation_owner import LftpExecutionTrace, LftpQueueEvents, lftp_executor_exception_family
from .queue_trace import QUEUE_LIFECYCLE_CATEGORY, queue_operation_flow_id


_EXECUTOR = "transfer.lftp.executor"
_COMMAND = "transfer.lftp.command"
_PHASES = {"enqueue_attempt", "enqueue_returned", "enqueue_failed", "worker_enter",
           "worker_return", "worker_exception", "harvest"}
_ACTIONS = {"queue", "stop", "status", "reconfigure"}
_OUTCOMES = {"attempted", "enqueued", "failed", "running", "returned", "exception",
             "accepted", "rejected", "error", "cancelled"}
_FAMILIES = {"timeout", "os_error", "eof", "parser", "runtime", "cancelled"}
_EDGE_OUTCOMES = {"accepted", "rejected", "started", "returned", "error", "cancelled"}


def _explicit(trace, category, levels) -> bool:
    with suppress(Exception):
        return trace.is_explicitly_configured(category) is True and any(enabled(trace, category, v) for v in levels)
    return False


def executor_enabled(trace, level: str | None = None) -> bool:
    return _explicit(trace, _EXECUTOR, (level,) if level is not None else ("debug", "info", "warning"))


def command_enabled(trace) -> bool:
    return _explicit(trace, _COMMAND, ("debug", "warning"))


def forward_queue_flow(trace) -> bool:
    return command_enabled(trace) or any(enabled(trace, "lftp.sidecar", level) for level in ("info", "warning"))


def queue_flow(trace, file_id: str, sequence: object) -> str | None:
    if type(sequence) is not int or sequence < 1:
        return None
    if enabled(trace, "queue.exclusion", "info") or forward_queue_flow(trace) or any(
        enabled(trace, category, level)
        for category, levels in (
            (QUEUE_LIFECYCLE_CATEGORY, ("info", "warning", "debug")),
            ("queue.readiness", ("info",)), (_EXECUTOR, ("info", "warning")),
            ("transfer.lftp.membership", ("info", "warning")), ("model.update", ("info",)),
        ) for level in levels
    ):
        return queue_operation_flow_id(file_id, sequence)
    return None


def observe(trace, correlation, action, phase, outcome, *, error=None, exception_family=None, flow_id=None) -> None:
    """The detailed stream accepts only opaque executor IDs and bounded values."""
    with suppress(Exception):
        if not isinstance(correlation, str) or not re.fullmatch(r"lftp-executor:[0-9a-f]{16}", correlation):
            return
        warning = phase in {"enqueue_failed", "worker_exception"}
        level = "warning" if warning else "debug"
        if phase not in _PHASES or not executor_enabled(trace, level):
            return
        details = {
            "schema": "lftp.executor.v1", "phase": phase,
            "action": action if isinstance(action, str) and action in _ACTIONS else "unknown",
            "outcome": outcome if isinstance(outcome, str) and outcome in _OUTCOMES else "unknown",
        }
        if error is not None or exception_family is not None:
            family = exception_family or lftp_executor_exception_family(error)
            details["exception_family"] = family if family in _FAMILIES else "unknown"
        trace.record(
            "controller", "lftp_executor_observation", details, stage="lftp_executor",
            event_type="failure" if warning else "diagnostic", category=_EXECUTOR, level=level,
            corr_id=correlation, flow_id=flow_id, trace_scope="flow",
        )


def emitter_for(trace):
    with suppress(Exception):
        return trace.create_emitter()
    return None


def _edge(emitter, flow_id, phase, outcome, *, monotonic_ns=None, submit_return_monotonic_ns=None,
          exception_family=None) -> None:
    with suppress(Exception):
        if not isinstance(flow_id, str) or not flow_id or outcome not in _EDGE_OUTCOMES:
            return
        started = time.monotonic_ns() if monotonic_ns is None else monotonic_ns
        if phase not in {"submit", "worker_start", "worker_terminal"} or type(started) is not int or started < 0:
            return
        warning = outcome in {"rejected", "error", "cancelled"}
        level = "warning" if warning else "info"
        if not enabled(emitter, QUEUE_LIFECYCLE_CATEGORY, level):
            return
        details = {"schema": "queue.executor_info.v1", "phase": phase, "outcome": outcome, "monotonic_ns": started}
        if phase == "submit":
            if type(submit_return_monotonic_ns) is not int or submit_return_monotonic_ns < started:
                return
            details["submit_return_monotonic_ns"] = submit_return_monotonic_ns
        if exception_family is not None:
            details["exception_family"] = exception_family if exception_family in _FAMILIES else "unknown"
        emitter.record(
            "controller", "queue_executor_edge", details, stage="queue_executor",
            event_type="failure" if warning else "state_transition", category=QUEUE_LIFECYCLE_CATEGORY,
            level=level, corr_id=flow_id, flow_id=flow_id, trace_scope="flow",
        )


def queue_events(emitter, flow_id: str | None, recovery: Callable | None) -> LftpQueueEvents | None:
    if flow_id is None and recovery is None:
        return None
    return LftpQueueEvents(partial(_edge, emitter, flow_id) if flow_id is not None else None, recovery)


def bind(trace, action: str, flow_id: str | None, events: LftpQueueEvents | None) -> LftpExecutionTrace:
    correlation = observer = None
    if executor_enabled(trace):
        with suppress(Exception):
            correlation = "lftp-executor:" + secrets.token_hex(8)
            observer = partial(observe, trace, correlation, action, flow_id=flow_id)
    return LftpExecutionTrace(
        correlation, observer, events.submitted if events is not None else None,
        partial(events.worker_terminal, "cancelled") if events is not None and action == "queue" else None,
    )
