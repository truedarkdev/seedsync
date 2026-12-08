"""Publish Queue readiness and exclusion breadcrumbs with opaque identities."""

from collections.abc import Callable
from logging import Logger

from common.breadcrumb_trace import breadcrumb_effectively_enabled, opaque_trace_correlation


def queue_trace_correlation(file_id: str) -> str:
    return "fractional-mtime:{}".format(opaque_trace_correlation(file_id))


def queue_operation_flow_id(file_id: str, sequence: int) -> str:
    return "fractional-queue:{}".format(opaque_trace_correlation("queue:{}:{}".format(file_id, sequence)))


def readiness_fields(phase: str, /, **fields: object) -> dict[str, object]:
    return {"schema": "queue_readiness.v1", "phase": phase, **fields}


def dispatch_fields(
        mode: str, future: str, acknowledgement: str, result: str, *,
        outcome: str | None = None, exclusions: bool | None = None, reason: str | None = None,
) -> dict[str, object]:
    fields: dict[str, object] = {"schema": "fractional_mtime_redownload.queue_dispatch.v2", "dispatch_mode": mode}
    if outcome is not None:
        fields["outcome"] = outcome
    fields.update(future_outcome=future, status_acknowledgement=acknowledgement)
    if exclusions is not None:
        fields["exclusions_present"] = exclusions
    fields["result"] = result
    if reason is not None:
        fields["reason"] = reason
    return fields


def record_queue_trace(
        trace: object, logger: Logger | None, file_id: str, event: str,
        details: dict[str, object] | Callable[[], dict[str, object]], *,
        flow_id: str | None = None, exclusion: bool = False,
) -> None:
    category, stage = ("queue.exclusion", "queue_fractional_mtime") if exclusion else (
        "queue.readiness", "queue_readiness",
    )
    if not breadcrumb_effectively_enabled(trace, category, "info"):
        return
    try:
        payload = details() if callable(details) else details
        outcome = payload.get("outcome") if not exclusion and isinstance(payload, dict) else None
        event_type = "failure" if outcome in ("rejected", "failed", "failure") else "diagnostic"
        recorder = getattr(trace, "record")
        recorder("controller", event, payload, stage=stage, event_type=event_type,
                 category=category, level="info", corr_id=queue_trace_correlation(file_id), flow_id=flow_id,
                 trace_scope="flow")
    except Exception:
        if logger is not None:
            try:
                message = (
                    "Ignoring fractional-mtime Queue breadcrumb failure" if exclusion
                    else "Ignoring Queue readiness breadcrumb failure"
                )
                logger.debug(message, exc_info=True)
            except Exception:
                pass
