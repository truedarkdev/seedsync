"""Publish Queue readiness, lifecycle, and exclusion events with opaque identities."""

import re
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass
from logging import Logger

from common.breadcrumb_trace import breadcrumb_effectively_enabled, opaque_trace_correlation
from model.transfer import TransferKind, TransferStatus

from .command_reply import CallbackObservation
from .command_trace import record_ingress
from .queue_admission import QueueStagingAuthority, QueueSubmission


QUEUE_LIFECYCLE_CATEGORY = "queue.lifecycle"
_QUEUE_LIFECYCLE_TRACE_SCHEMA = "queue.lifecycle.v1"
_QUEUE_LIFECYCLE_PHASES = frozenset({
    "admission", "executor", "lftp", "status", "publication", "retirement",
    "teardown", "precheck", "drain", "send", "prompt", "connecting",
    "error_recovery", "unknown",
})
_QUEUE_LIFECYCLE_OUTCOMES = frozenset({
    "accepted", "entered", "returned", "success", "observed", "present", "absent",
    "ambiguous", "published", "retired", "scheduled", "error", "unknown",
})
_QUEUE_LIFECYCLE_ERROR_CLASSES = frozenset({
    "none", "eof", "exit", "signal", "timeout", "command_error",
    "parser_error", "terminal_backlog", "unhealthy_snapshot", "unknown",
})
_QUEUE_LIFECYCLE_JOB_TYPES = frozenset({"mirror", "pget", "get"})
_QUEUE_LIFECYCLE_COMMAND_KINDS = frozenset({"queue", "status", "unknown"})
_QUEUE_LIFECYCLE_COMMAND_OUTCOMES = frozenset({
    "success", "prompt_timeout", "eof", "error", "unknown",
})
_QUEUE_LIFECYCLE_ENUM_FIELDS = {
    "status_health": frozenset({"healthy", "unhealthy", "unknown"}),
    "membership": frozenset({"present", "absent", "ambiguous", "unknown"}),
    "status_parse": frozenset({"accepted_empty", "unknown"}),
    "status_result_shape": frozenset({
        "empty_or_prompt", "queue_done", "job_present", "ambiguous", "parse_error", "unknown",
    }),
    "status_recovery": frozenset({"none", "connection_grace", "unknown"}),
    "status_state": frozenset({"queued", "running", "none", "unknown"}),
    "membership_reason": frozenset({"filtered", "none", "unknown"}),
    "root_state": frozenset({"default", "unknown"}),
    "coverage": frozenset({"incomplete", "unknown"}),
    "publication_outcome": frozenset({"default_incomplete", "unknown"}),
    "read_buffer_source": frozenset({"public_buffer", "private_buffer", "unavailable"}),
    "duration_bucket": frozenset({"0-4", "5-19", "20-99", "100-499", "500-1999", "2000+", "unknown"}),
    "read_buffer_byte_length_bucket": frozenset({
        "0", "1-64", "65-1024", "1025-16384", "16385-65536", "65537+", "unknown",
    }),
    "status_count_bucket": frozenset({"0", "1", "2+", "unknown"}),
    "command_kind": _QUEUE_LIFECYCLE_COMMAND_KINDS,
    "command_outcome": _QUEUE_LIFECYCLE_COMMAND_OUTCOMES,
    "dispatch_check": frozenset(check.value for check in QueueStagingAuthority),
    "reaped": frozenset({"signal", "exit", "alive", "not_alive", "unknown"}),
    # Future state is the only terminal fact not already expressed by the
    # existing Queue lifecycle event names.  It retains no Future object.
    "future_state": frozenset({"finalized", "pending", "unknown"}),
}
_QUEUE_LIFECYCLE_BOOL_FIELDS = frozenset({
    "fresh", "healthy", "process_alive_before", "process_alive_after", "process_alive",
    "pre_send_drain_queue_done", "pre_send_drain_job_or_progress", "pre_send_drain_prompt_or_echo",
})
_QUEUE_LIFECYCLE_EVENTS = {
    # Event: (default phase, default outcome, boundary)
    "queue_admitted": ("admission", "accepted", "queue_admission"),
    "executor_start": ("executor", "entered", "executor"),
    "executor_return": ("executor", "returned", "executor"),
    "executor_error": ("executor", "error", "executor"),
    "operation_scheduled": ("executor", "scheduled", "executor"),
    "operation_retired": ("retirement", "retired", "retirement"),
    "lftp_child": ("unknown", "observed", "lftp_command"),
    "status_membership": ("status", "unknown", "status_membership"),
    "root_default": ("publication", "published", "root_publication"),
    "queue_retired": ("retirement", "retired", "queue_retirement"),
    "controller_force_close": ("teardown", "error", "teardown"),
}


def _queue_lifecycle_project(event: object, fields: object) -> dict[str, object] | None:
    """Project Queue lifecycle evidence before it reaches the breadcrumb sink."""
    if not isinstance(event, str) or (rule := _QUEUE_LIFECYCLE_EVENTS.get(event)) is None:
        return None
    phase, outcome, boundary = rule
    source_fields = fields if isinstance(fields, dict) else {}
    if event == "lftp_child":
        observed_phase = source_fields.get("phase")
        if type(observed_phase) is str and observed_phase in _QUEUE_LIFECYCLE_PHASES:
            phase = observed_phase
    command_outcome = source_fields.get("command_outcome")
    safe_command_outcome = command_outcome if (
        type(command_outcome) is str and command_outcome in _QUEUE_LIFECYCLE_COMMAND_OUTCOMES
    ) else "unknown"
    classification = source_fields.get("classification")
    if classification is None:
        error_class = "none"
    elif type(classification) is str and classification in _QUEUE_LIFECYCLE_ERROR_CLASSES:
        error_class = classification
    else:
        error_class = "unknown"
    if error_class == "none" and safe_command_outcome in {"prompt_timeout", "eof", "error"}:
        error_class = {
            "prompt_timeout": "timeout", "eof": "eof", "error": "command_error",
        }[safe_command_outcome]
    if event == "lftp_child" and type(command_outcome) is str:
        outcome = safe_command_outcome
    elif event == "status_membership":
        membership = source_fields.get("membership")
        if type(membership) is str and membership in _QUEUE_LIFECYCLE_ENUM_FIELDS["membership"]:
            outcome = membership
    if outcome not in _QUEUE_LIFECYCLE_OUTCOMES:
        outcome = "unknown"
    if event == "lftp_child" and outcome in {"prompt_timeout", "eof", "error"}:
        outcome = "error"
    if event == "status_membership" and outcome not in {"present", "absent", "ambiguous"}:
        outcome = "unknown"
    projected: dict[str, object] = {
        "schema": _QUEUE_LIFECYCLE_TRACE_SCHEMA,
        "event": event,
        "source": "lftp" if event == "lftp_child" else "controller",
        "phase": phase,
        "outcome": outcome,
        "error_class": error_class,
        "boundary": boundary,
    }
    for key, allowed in _QUEUE_LIFECYCLE_ENUM_FIELDS.items():
        value = source_fields.get(key)
        if isinstance(value, str) and value in allowed:
            projected[key] = value
    for key in _QUEUE_LIFECYCLE_BOOL_FIELDS:
        value = source_fields.get(key)
        if type(value) is bool:
            projected[key] = value
    if event == "status_membership":
        job_type = source_fields.get("job_type")
        if type(job_type) is str and job_type in _QUEUE_LIFECYCLE_JOB_TYPES:
            projected["job_type"] = job_type
        for key, prefix in (
            ("job_correlation", "lftp-job:"),
            ("poll_correlation", "lftp-poll:"),
        ):
            value = source_fields.get(key)
            if type(value) is str and re.fullmatch(re.escape(prefix) + r"[0-9a-f]{16}", value):
                projected[key] = value
    return projected

def bind_lifecycle_recorder(
        breadcrumb_trace: object, logger: Logger | None, file_id: object, operation_sequence: object,
        record_membership: Callable[[str, int], bool],
) -> Callable[[str, dict[str, object]], None] | None:
    if not isinstance(file_id, str) or type(operation_sequence) is not int or operation_sequence < 1:
        return None
    try:
        if not any(breadcrumb_effectively_enabled(breadcrumb_trace, QUEUE_LIFECYCLE_CATEGORY, level)
                   for level in ("debug", "info", "warning")):
            return None
        flow_id = queue_operation_flow_id(file_id, operation_sequence)
    except Exception:
        return None

    def record(event: str, fields: dict[str, object]) -> None:
        if not isinstance(event, str) or not isinstance(fields, dict):
            return
        detail_event = event in {"executor_start", "executor_return"}
        if event == "lftp_child" and fields.get("phase") != "status":
            detail_event = True
        initial_failure = event in {"executor_error", "controller_force_close"}
        try:
            details = _queue_lifecycle_project(event, fields)
            if details is None:
                return
            failure = initial_failure or details["error_class"] not in {"none", "unknown"}
            if event == "lftp_child" and details["outcome"] == "error":
                failure = True
            # Retirement is the normal successful end of a Queue lifecycle.
            # Keep it informational unless the handoff carries an actual
            # backend/transport failure classification.
            level = "warning" if failure else "debug" if detail_event else "info"
            breadcrumb_enabled = breadcrumb_effectively_enabled(
                breadcrumb_trace, QUEUE_LIFECYCLE_CATEGORY, level,
            )
            ordinary_log_enabled = breadcrumb_effectively_enabled(
                breadcrumb_trace,
                QUEUE_LIFECYCLE_CATEGORY,
                "warning" if failure else "info",
            )
            if not breadcrumb_enabled and not ordinary_log_enabled:
                return
            recorder = getattr(breadcrumb_trace, "record", None)
            if breadcrumb_enabled and breadcrumb_effectively_enabled(
                    breadcrumb_trace, QUEUE_LIFECYCLE_CATEGORY, level,
            ) and callable(recorder):
                recorder(
                    "controller",
                    "queue_lifecycle_{}".format(event),
                    details,
                    stage="queue_lifecycle",
                    event_type="failure" if failure else "state_transition",
                    category=QUEUE_LIFECYCLE_CATEGORY,
                    level=level,
                    corr_id=flow_id,
                    flow_id=flow_id,
                    trace_scope="flow",
                )
            # BreadcrumbTrace is intentionally bounded and in-memory. Keep
            # the same fixed projection in ordinary logs so historical log
            # collection can retain the sparse info/warning boundaries.
            ordinary_log_allowed = ordinary_log_enabled and breadcrumb_effectively_enabled(
                breadcrumb_trace,
                QUEUE_LIFECYCLE_CATEGORY,
                "warning" if failure else "info",
            )
            if ordinary_log_allowed and event == "status_membership":
                ordinary_log_allowed = record_membership(file_id, operation_sequence)
            if ordinary_log_allowed:
                log_method = getattr(logger, "warning" if level == "warning" else "info", None)
                if callable(log_method):
                    # Ordinary history retains only ``details``. Copy the
                    # already-opaque Queue flow correlation into that
                    # projection so restart-retrieved logs remain
                    # joinable without exposing the source file identity.
                    ordinary_details = dict(details)
                    ordinary_details["flow_id"] = flow_id
                    log_method("Queue lifecycle %s", ordinary_details)
        except Exception:
            # Breadcrumb evidence is strictly best effort and must not
            # affect Queue, LFTP, model, or teardown ownership.
            try:
                if logger is not None:
                    logger.debug("Ignoring Queue lifecycle breadcrumb failure")
            except Exception:
                pass

    return record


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


def queue_submission_fields(submission: QueueSubmission, exclusions: bool | None) -> dict[str, object]:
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


def startup_dispatch_trace(submission: QueueSubmission) -> dict[str, object]:
    fields = queue_submission_fields(submission, None)
    fields["schema"] = "fractional_mtime_redownload.startup_recovery_queue_dispatch.v2"
    if submission is not QueueSubmission.EXECUTOR_UNAVAILABLE:
        fields.pop("outcome", None)
    if submission is QueueSubmission.INLINE_REJECTED:
        del fields["reason"]
    return fields


def status_membership_fields(
        status: TransferStatus | None, count: int, *, raw_available: bool, filtered: bool,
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
            if status.state == TransferStatus.State.QUEUED:
                membership, reason, state = "present", "none", "queued"
            elif status.state == TransferStatus.State.RUNNING:
                membership, reason, state = "present", "none", "running"

    fields: dict[str, object] = {
        "phase": "status", "status_health": "healthy", "membership": membership, "membership_reason": reason,
        "status_state": state, "status_count_bucket": count_bucket,
        "fresh": True, "healthy": True,
    }
    if membership == "present" and status is not None:
        try:
            status_type = getattr(status, 'type', None)
            if isinstance(status_type, TransferKind):
                fields["job_type"] = status_type.value
            job_correlation = status.job_correlation
        except Exception:
            job_correlation = None
        if type(job_correlation) is str and re.fullmatch(r"lftp-job:[0-9a-f]{16}", job_correlation):
            fields["job_correlation"] = job_correlation
        if type(poll_correlation) is str and re.fullmatch(r"lftp-poll:[0-9a-f]{16}", poll_correlation):
            fields["poll_correlation"] = poll_correlation
    return fields


@dataclass(frozen=True)
class QueueTrace:
    sink: object
    logger: Logger | None = None

    def decision(self, file_id: str, origin: str, outcome: str, reason: str, *,
                 dispatch_attempted: bool = False, **details: object) -> None:
        self.record(file_id, "queue_final_decision", readiness_fields(
            "final_decision", origin=origin, outcome=outcome, reason=reason,
            dispatch_attempted=dispatch_attempted, **details,
        ))

    def readiness_enabled(self) -> bool:
        with suppress(Exception):
            return breadcrumb_effectively_enabled(self.sink, "queue.readiness", "info")
        return False

    def record(
            self, file_id: str, event: str, details: dict[str, object] | Callable[[], dict[str, object]], *,
            flow_id: str | None = None, exclusion: bool = False,
    ) -> None:
        category, stage = ("queue.exclusion", "queue_fractional_mtime") if exclusion else (
            "queue.readiness", "queue_readiness",
        )
        try:
            if not breadcrumb_effectively_enabled(self.sink, category, "info"):
                return
            payload = details() if callable(details) else details
            outcome = payload.get("outcome") if not exclusion and isinstance(payload, dict) else None
            event_type = "failure" if outcome in ("rejected", "failed", "failure") else "diagnostic"
            recorder = getattr(self.sink, "record")
            recorder("controller", event, payload, stage=stage, event_type=event_type,
                     category=category, level="info", corr_id=queue_trace_correlation(file_id),
                     flow_id=flow_id, trace_scope="flow")
        except Exception:
            if self.logger is not None:
                with suppress(Exception):
                    message = ("Ignoring fractional-mtime Queue breadcrumb failure" if exclusion
                               else "Ignoring Queue readiness breadcrumb failure")
                    self.logger.debug(message, exc_info=True)

    def exclusion(
            self, file_id: str, event: str, details: dict[str, object] | Callable[[], dict[str, object]], *,
            flow_id: str | None = None,
    ) -> None:
        self.record(file_id, event, details, flow_id=flow_id, exclusion=True)

    def lifecycle_reset(
            self, file_id: str, flow_id: str | None, *, marker_before: bool, marker_after: bool,
            epoch_before: object, epoch_after: object,
    ) -> None:
        def epoch(value: object) -> int | None:
            return value if type(value) is int and 0 <= value <= 2_147_483_647 else None

        self.exclusion(file_id, "queue_lifecycle_reset", lambda: {
            "schema": "fractional_mtime_redownload.queue_lifecycle_reset.v1",
            "phase": "lifecycle_reset",
            "outcome": "accepted",
            "reason": "new_transfer_lifecycle",
            "marker_name": "final_move_succeeded",
            "target_correlation": "child:{}".format(opaque_trace_correlation(file_id)),
            "marker_before": marker_before,
            "marker_after": marker_after,
            "transfer_lifecycle_epoch_before": epoch(epoch_before),
            "transfer_lifecycle_epoch_after": epoch(epoch_after),
        }, flow_id=flow_id)

    def callback(self, observation: CallbackObservation, flow_id: str | None) -> None:
        callback = observation.callback
        with suppress(BaseException):
            record_ingress(self.sink, getattr(callback, "queue_ingress_token", None), "callback", observation.outcome)
        with suppress(Exception):
            setattr(callback, "queue_trace_flow_id", flow_id)
        self.record(observation.command.filename, "queue_callback", lambda: readiness_fields(
            "entry", outcome=observation.outcome, callback_index=observation.index,
            callback_count=observation.count, error_code=observation.status if type(observation.status) is int else 0,
        ), flow_id=flow_id)

    def http_wait(
            self, file_id: str, completed: bool, success: object, flow_id: str | None, duration_ms: object,
    ) -> None:
        def details() -> dict[str, object]:
            outcome = "timeout" if not completed else "success" if success is True else \
                "failure" if success is False else "unknown"
            fields = readiness_fields("wait_return", outcome=outcome)
            if type(duration_ms) is int and 0 <= duration_ms <= 2**31 - 1:
                fields["duration_ms"] = duration_ms
            return fields

        self.record(file_id, "queue_http_wait", details, flow_id=flow_id)

    def exclusion_serialization(
            self, file_id: str, flow_id: str | None, *, configured: bool, candidates: bool, count: int, skipped: bool,
    ) -> None:
        self.exclusion(file_id, "queue_exclusion_serialization", lambda: {
            "schema": "fractional_mtime_redownload.queue_exclusion_serialization.v2",
            "configured_patterns_present": configured,
            "exact_leaf_candidates_present": candidates,
            "exact_exclusions_serialized": count > 0,
            "exact_exclusion_count": count,
            "serialization_skipped": skipped,
            "serialized_exclusions_present": configured or count > 0,
            "result": "configured_plus_exact" if count else "configured_only",
        }, flow_id=flow_id)
