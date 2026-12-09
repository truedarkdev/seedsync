"""Publish Queue readiness and exclusion breadcrumbs with opaque identities."""

import re
from collections.abc import Callable
from logging import Logger

from common.breadcrumb_trace import breadcrumb_effectively_enabled, opaque_trace_correlation
from lftp import LftpJobStatus

from .queue_admission import QueueSubmission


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


def queue_submission_fields(submission: QueueSubmission, exclusions: bool) -> dict[str, object]:
    mode = "async_future" if submission.asynchronous else "sync_backend"
    if submission.submitted:
        return dispatch_fields(mode, "pending" if submission.asynchronous else "not_applicable", "pending", "submitted",
                               exclusions=exclusions)
    error = submission in (QueueSubmission.ASYNC_ERROR, QueueSubmission.INLINE_ERROR)
    reason = "backend_error" if error else (
        "backend_shutting_down" if submission is QueueSubmission.EXECUTOR_UNAVAILABLE else "backend_rejected"
    )
    return dispatch_fields(mode, "error" if error else "backend_rejection", "not_applicable", "rejected",
                           outcome="exception" if error else "backend_rejection", exclusions=exclusions, reason=reason)


def status_membership_fields(
        status: LftpJobStatus | None, count: int, *, raw_available: bool, filtered: bool,
        poll_correlation: str | None,
) -> dict[str, object]:
    """Describe membership from one fresh, healthy poll for an exact Queue target."""
    membership, reason, state = "unknown", "unknown", "unknown"
    count_bucket = "unknown"
    if raw_available:
        count_bucket = str(count) if count in (0, 1) else "2+"
        if filtered:
            reason = "filtered"
        elif count == 0:
            membership, reason, state = "absent", "none", "none"
        elif count != 1:
            membership = "ambiguous"
        elif status is not None:
            if status.state == LftpJobStatus.State.QUEUED:
                membership, reason, state = "present", "none", "queued"
            elif status.state == LftpJobStatus.State.RUNNING:
                membership, reason, state = "present", "none", "running"

    fields: dict[str, object] = {
        "phase": "status", "status_health": "healthy", "membership": membership, "membership_reason": reason,
        "status_state": state, "status_count_bucket": count_bucket,
        "fresh": True, "healthy": True,
    }
    if membership == "present" and status is not None:
        try:
            status_type = status.type
            if isinstance(status_type, LftpJobStatus.Type):
                fields["job_type"] = status_type.value
            job_correlation = status.job_correlation
        except Exception:
            job_correlation = None
        if type(job_correlation) is str and re.fullmatch(r"lftp-job:[0-9a-f]{16}", job_correlation):
            fields["job_correlation"] = job_correlation
        if type(poll_correlation) is str and re.fullmatch(r"lftp-poll:[0-9a-f]{16}", poll_correlation):
            fields["poll_correlation"] = poll_correlation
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
