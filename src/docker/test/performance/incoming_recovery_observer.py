"""Schema-safe, side-effect-gated observer support for Incoming recovery runs.

This module intentionally has no SeedSync application dependency.  Operators inject an
HTTP transport; `preflight` performs only GETs and `queue` refuses to invoke a
POST transport until the exact same gate instance has passed validation.
"""
from __future__ import annotations

from dataclasses import dataclass
import math
import os
from pathlib import Path
import re
import threading
import time
from typing import Any, Callable, Mapping, Sequence
from urllib.error import HTTPError
from urllib.parse import parse_qsl, quote, urlencode, urlsplit
import json


class ObserverSchemaError(ValueError):
    """A supported API response did not meet the observer contract."""


class ObserverCaptureError(ObserverSchemaError):
    """The observer could not persist a required capture boundary."""


@dataclass(frozen=True)
class QueueTransportResponse:
    """Status-bearing Queue transport result; its body is private input only."""

    status: int
    body: bytes = b""
    transport_timing: Mapping[str, object] | None = None

    def __post_init__(self) -> None:
        if type(self.status) is not int or not 100 <= self.status <= 599:
            raise ObserverSchemaError("Queue transport status is invalid")
        if not isinstance(self.body, bytes):
            raise ObserverSchemaError("Queue transport body must be bytes")
        if self.transport_timing is not None and not isinstance(self.transport_timing, Mapping):
            raise ObserverSchemaError("Queue transport timing must be a mapping")


@dataclass
class GuardedQueueRunner:
    """Run one preflighted Queue POST with a bounded passive observer.

    The caller owns transport construction, including its 35-second timeout;
    this small coordinator makes the one-shot gate and observer ordering
    testable without retaining credentials or response bodies.
    """

    gate: "QueueGate"
    get: Callable[[str], object]
    send: Callable[[str], object]
    start_passive: Callable[[], Callable[[], None]]
    environment: Mapping[str, str]
    client_timeout_seconds: int = 35

    def run(self) -> object:
        if self.environment.get("INCOMING_RECOVERY_ALLOW_QUEUE") != "1":
            raise ObserverSchemaError("Queue gate environment is not enabled")
        if self.client_timeout_seconds < 35:
            raise ObserverSchemaError("Queue client timeout must cover the handler budget")
        self.gate.preflight(self.get)
        stop_passive = self.start_passive()
        if not callable(stop_passive):
            raise ObserverCaptureError("passive observer did not provide a stop boundary")
        try:
            result = self.gate.queue(self.send)
        except BaseException as queue_error:
            try:
                stop_passive()
            except BaseException as stop_error:
                # The Queue outcome is the primary operation evidence.  Keep a
                # passive-capture failure as its cause without replacing it.
                raise queue_error from stop_error
            raise
        try:
            stop_passive()
        except BaseException:
            # A successful Queue cannot be accepted without its required
            # concurrent capture boundary.
            raise
        return result


@dataclass
class PassiveQueueCaller:
    """Source-controlled adapter that keeps sequential GET observation alive during Queue."""

    gate: "QueueGate"
    get: Callable[[str], object]
    send: Callable[[str], object]
    passive_paths: Sequence[str]
    artifact_path: str | os.PathLike[str]
    environment: Mapping[str, str]
    client_timeout_seconds: int = 35
    passive_sample_interval_seconds: float = 0.0
    artifact_sink: object | None = None

    def run(self) -> object:
        stop = threading.Event()
        started = threading.Event()
        failures: list[BaseException] = []

        def collect(
            started_boundary: threading.Event | None = None,
            stop_event: threading.Event | None = None,
        ) -> None:
            try:
                first_sample = True
                while True:
                    sampler = FixedGetSampler(
                        self.passive_paths,
                        artifact_path=self.artifact_path if self.artifact_sink is None else None,
                        artifact_sink=self.artifact_sink,
                        continue_on_error=False,
                    )
                    sampler.sample(
                        self.get,
                        before_request=started_boundary.set if first_sample and started_boundary is not None else None,
                        stop_event=stop_event,
                    )
                    first_sample = False
                    if self.passive_sample_interval_seconds <= 0 or stop_event is None or \
                            stop_event.wait(self.passive_sample_interval_seconds):
                        return
            except BaseException as exc:
                failures.append(exc)

        def start_passive() -> Callable[[], None]:
            # Complete one sequential GET sample before the POST boundary, then
            # continue a bounded second sample concurrently with that request.
            collect()
            if failures:
                raise ObserverCaptureError("passive sample failed before Queue")
            # The second observer cannot authorize Queue merely because its
            # thread was scheduled: it first persists its own GET boundary.
            thread = threading.Thread(
                target=collect, args=(started, stop), name="incoming-queue-passive",
            )
            thread.start()
            if not started.wait(1):
                thread.join()
                if failures:
                    raise ObserverCaptureError("passive sample failed before Queue") from failures[0]
                raise ObserverCaptureError("passive observer did not start")
            def finish() -> None:
                stop.set()
                # The injected live GET has its own five-second transport
                # bound.  Never return while a daemon observer could still
                # modify evidence after the Queue outcome is reported.
                thread.join()
                if failures:
                    raise ObserverCaptureError("passive sample failed during Queue")
            return finish

        runner = GuardedQueueRunner(self.gate, self.get, self.send, start_passive,
                                    self.environment, self.client_timeout_seconds)
        return runner.run()


_SCAN_AUTHORITY_OUTCOMES = frozenset({"adopt", "publish", "reject", "no_op"})
_SCAN_AUTHORITY_REASONS = frozenset({
    "no_scan_event", "pair_delta_adopted", "source_buckets_adopted",
    "source_buckets_adopted_after_pair_fallback",
    "published_after_active_delta_rejection", "published_after_pair_fallback",
    "published", "active_delta_rejected", "pair_delta_fallback", "joint_not_final",
    "comparison_proven_noop", "unknown_overlay_retained", "no_change",
})
_QUEUE_PREFLIGHT_REASONS = frozenset({
    "initial_scan_authority_deadline",
    "initial_local_scan_unknown", "initial_remote_scan_unknown",
    "initial_local_scan_token_missing", "initial_remote_scan_token_missing",
    "initial_local_scan_failed", "initial_remote_scan_failed",
    "initial_local_scan_session_changed", "initial_remote_scan_session_changed",
    "initial_local_scan_generation_reset", "initial_remote_scan_generation_reset",
    "scoped_rescan_token_unknown", "scoped_rescan_request_failed",
    "stopped", "file_missing", "stop_state_unknown", "path_pair_refresh",
})

# These are intentionally small, fixed vocabularies. The observer may receive
# an arbitrary URL from a caller, but no URL or caller-provided route is ever
# written to an artifact or returned by the discriminator.
_ENDPOINT_CLASSES = frozenset({
    "path_pairs", "config", "model_summary", "model_roots", "status",
    "performance_diagnostics", "auth", "unknown",
})
_ARTIFACT_PHASES = frozenset({"before", "after"})
_MAX_REQUEST_LATENCY_MS = 7 * 24 * 60 * 60 * 1000.0
_SLOW_REQUEST_LATENCY_MS = 5000.0
_HIGH_CPU_PERCENT = 75.0
_LOW_CPU_PERCENT = 25.0
_ACTIVE_STAGE_WALL_SECONDS = 0.5

_SCAN_STAGES = frozenset({
    "local_scan_filesystem_traversal", "local_scan_managed_extract",
    "local_scan_staging_merge", "local_scan_aggregation",
    "local_scan_progress_publication", "remote_scan_transport_read",
    "remote_scan_stream_parsing", "remote_scan_aggregation",
    "remote_scan_progress_publication", "model_update_scan_intake",
})
_SERIALIZATION_STAGES = frozenset({
    "model_summary_serialization", "model_scoped_serialization",
    "model_summary_sse_emission", "model_scoped_sse_emission",
})
_LOCK_STAGES = frozenset({
    "model_update_lock_wait", "model_update_lock_hold",
    "model_update_finalization_model_lock_wait", "model_update_finalization_model_lock_hold",
})
_KNOWN_DIAGNOSTIC_STAGES = frozenset({
    *_SCAN_STAGES, *_SERIALIZATION_STAGES,
    "model_update_lock_wait", "model_update_lock_hold",
    "model_update_finalization_model_lock_wait", "model_update_finalization_model_lock_hold",
    "model_update_state_preparation", "model_update_status_ingestion",
    "model_update_builder_sync", "model_update_lifecycle_maintenance",
    "model_update_build_finalization", "model_builder_set_local_files",
    "model_builder_set_remote_files", "model_builder_set_active_files",
    "model_builder_set_lftp_statuses", "model_builder_set_stopped_files",
    "controller_process", "controller_job", "model_build",
})

def _mapping(payload: object, name: str) -> Mapping[str, Any]:
    if not isinstance(payload, Mapping):
        raise ObserverSchemaError(f"{name} must be an object")
    return payload


def endpoint_class(path: object) -> str:
    """Return a fixed public class for a probe route without retaining its URL."""
    if not isinstance(path, str) or not path:
        return "unknown"
    try:
        parsed = urlsplit(path)
    except ValueError:
        return "unknown"
    route = parsed.path if parsed.path else path.split("?", 1)[0]
    if route == "/server/path-pairs":
        return "path_pairs"
    if route == "/server/config/get":
        return "config"
    if route == "/server/model/v1/summary":
        return "model_summary"
    if route == "/server/status":
        return "status"
    if route == "/server/admin/performance-diagnostics/v1":
        return "performance_diagnostics"
    if route.startswith("/server/auth/"):
        return "auth"
    if route.startswith("/server/model/v1/pairs/") and route.endswith("/roots"):
        query = parse_qsl(parsed.query, keep_blank_values=True)
        if query == [("limit", "200")]:
            return "model_roots"
    return "unknown"


def _status_code(value: object) -> int | None:
    status = getattr(value, "status", getattr(value, "code", None))
    return status if type(status) is int and 100 <= status <= 599 else None


def _request_latency_ms(start_ns: object, end_ns: object) -> float | None:
    """Convert monotonic clock boundaries to a bounded, safe millisecond value."""
    if type(start_ns) is not int or type(end_ns) is not int or end_ns < start_ns:
        return None
    elapsed_ms = (end_ns - start_ns) / 1_000_000.0
    if not math.isfinite(elapsed_ms) or elapsed_ms < 0 or elapsed_ms > _MAX_REQUEST_LATENCY_MS:
        return None
    return round(elapsed_ms, 3)


def path_pairs(payload: object) -> Sequence[Mapping[str, Any]]:
    data = _mapping(payload, "path-pairs").get("data")
    if not isinstance(data, list) or not all(isinstance(item, Mapping) for item in data):
        raise ObserverSchemaError("path-pairs.data must be a list of objects")
    return data


def model_roots(payload: object) -> Sequence[Mapping[str, Any]]:
    records = _mapping(payload, "model roots").get("records")
    if not isinstance(records, list) or not all(isinstance(item, Mapping) for item in records):
        raise ObserverSchemaError("model-roots.records must be a list of objects")
    return records


def autoqueue_enabled(payload: object) -> bool:
    autoqueue = _mapping(payload, "config").get("autoqueue")
    if not isinstance(autoqueue, Mapping) or not isinstance(autoqueue.get("enabled"), bool):
        raise ObserverSchemaError("config.autoqueue.enabled must be a boolean")
    return autoqueue["enabled"]


def controller_status(payload: object) -> Mapping[str, Any]:
    controller = _mapping(payload, "status").get("controller")
    if not isinstance(controller, Mapping):
        raise ObserverSchemaError("status.controller must be an object")
    return controller


def scan_authority_evidence(payload: object) -> Mapping[str, object]:
    """Return the public, aggregate scan lifecycle needed to explain Queue."""
    authority = _mapping(payload, "model summary").get("scan_authority")
    if not isinstance(authority, Mapping):
        raise ObserverSchemaError("model summary.scan_authority must be an object")

    integer_keys = (
        "publication_id", "model_version", "local_scan_generation",
        "remote_scan_generation", "scanned_pair_count", "completed_pair_count",
        "unknown_pair_count",
    )
    boolean_keys = ("final", "joint_final", "joint_authoritative", "joint_authoritative_after")
    evidence: dict[str, object] = {"schema": "incoming-recovery-scan-lifecycle.v1"}
    for key in integer_keys:
        value = authority.get(key)
        evidence[key] = value if type(value) is int and 0 <= value <= 2_147_483_647 else None
    for key in boolean_keys:
        value = authority.get(key)
        evidence[key] = value if type(value) is bool else None
    # These fixed controller enums explain publication state without exposing
    # path-pair identity, scanner session tokens, request identity, or payloads.
    outcome = authority.get("outcome")
    reason = authority.get("reason")
    evidence["outcome"] = outcome if isinstance(outcome, str) and outcome in _SCAN_AUTHORITY_OUTCOMES else "unknown"
    evidence["reason"] = reason if isinstance(reason, str) and reason in _SCAN_AUTHORITY_REASONS else "unknown"
    return evidence


def queue_response_evidence(status_code: object, body: object) -> Mapping[str, object]:
    """Classify Queue HTTP responses without retaining untrusted response text."""
    status = status_code if type(status_code) is int and 100 <= status_code <= 599 else None
    text = body.decode("utf-8", "replace") if isinstance(body, bytes) else body if isinstance(body, str) else ""
    normalized = " ".join(text.split())
    reason = "response_unavailable"
    if status == 200:
        reason = "queue_accepted" if normalized.startswith("Queued file '") else "success_response"
    elif status == 409:
        prefix = "Queue preflight cancelled: "
        if normalized.startswith(prefix):
            candidate = normalized[len(prefix):]
            reason = candidate if candidate in _QUEUE_PREFLIGHT_REASONS else "preflight_cancelled_unrecognized"
        elif normalized == "Path pair relocation is in progress":
            reason = "path_pair_relocation"
        elif normalized == "Local deletion is still pending; Queue was rejected":
            reason = "local_delete_pending"
        elif normalized == "Queue collision cleanup is still pending; Queue was rejected":
            reason = "collision_cleanup_pending"
        elif normalized == "Queue preflight is not safe":
            reason = "queue_preflight_unsafe"
        elif normalized == "Queue stop state is unavailable; Queue was rejected":
            reason = "stop_state_unknown"
        elif "has no transferable remote content" in normalized:
            reason = "remote_content_unavailable"
        elif normalized == "Queue supports directory roots only; queue the containing directory":
            reason = "directory_root_invalid"
        else:
            reason = "unrecognized_409_response"
    elif status is not None:
        reason = "http_{}".format(status)
    return {
        "schema": "incoming-recovery-queue-response.v1",
        "status_code": status,
        "body_reason": reason,
    }


def _safe_error_type(exc: BaseException) -> str:
    """Return a fixed public category; never expose a custom class name."""
    if isinstance(exc, HTTPError):
        if exc.code in (401, 403):
            return "auth_error"
        return "http_error"
    if isinstance(exc, TimeoutError):
        return "timeout"
    if isinstance(exc, (ConnectionError, OSError)):
        return "transport_error"
    return "observer_error"


def error_artifact(exc: Exception) -> Mapping[str, object]:
    """Return a bounded JSON-safe error record without request or payload details."""
    artifact: dict[str, object] = {
        "schema": "incoming-recovery-observer-error.v1", "kind": "preflight_error",
        "error_type": _safe_error_type(exc),
    }
    if isinstance(exc, HTTPError):
        status = exc.code if type(exc.code) is int and 100 <= exc.code <= 599 else None
        artifact["status_code"] = status
    return artifact


_ARTIFACT_PRIVATE_KEYS = frozenset({
    "url", "request_url", "path", "request_path", "headers", "header",
    "body", "response_body", "payload", "credentials", "credential", "token",
    "password", "secret", "message", "detail", "file_id", "pair_id", "root_id",
})
_ARTIFACT_ROOT_STATES = frozenset({"default", "active", "queued", "stopped", "complete", "unknown"})
_ARTIFACT_MODEL_STATES = _ARTIFACT_ROOT_STATES | frozenset({
    "downloading", "downloaded", "deleted", "extracting", "extracted",
    "validating", "validated", "corrupt", "move_failed", "move_succeeded",
    "local_only",
})
_ARTIFACT_ALLOWED_KEYS = frozenset({
    "schema", "event", "phase", "outcome", "success", "kind", "error_type",
    "status_code", "body_reason", "request_index", "response_kind", "root_state",
    "root_found", "target_verified", "root_verified", "first_failure", "evidence",
    "error", "failure", "capture_failure", "queue_evidence", "scan_lifecycle", "sample_index",
    "endpoint_class", "request_latency_ms", "classification", "reason", "request", "diagnostics", "capture",
    "utc_ms", "monotonic_ms", "timeout_seconds", "timeout", "invocation_utc_ms", "invocation_monotonic_ms",
    "response_utc_ms", "response_monotonic_ms", "timeout_utc_ms", "timeout_monotonic_ms", "completion_proven", "response_outcome", "physical_outcome",
    "capture_start_utc_ms", "capture_start_monotonic_ms", "capture_end_utc_ms", "capture_end_monotonic_ms",
    "model_outcome", "reader_outcome", "timed_out", "config_hash", "runtime_hash", "workload_hash",
    "selector_hash", "leaf_hash", "model_version",
    "model_snapshot", "target_outcome", "target_visible_state", "target_explicitly_stopped", "target_gap_count",
    "target_max_observed_gap_ms", "target_expected_interval_ms", "target_max_gap_ms",
    "target_first_sample_monotonic_ms", "target_last_sample_monotonic_ms",
    "transport_timing",
    "runtime_version", "custody",
})
_ARTIFACT_SAFE_REASONS = _QUEUE_PREFLIGHT_REASONS | frozenset({
    "queue_accepted", "success_response", "response_unavailable", "path_pair_relocation",
    "local_delete_pending", "collision_cleanup_pending", "queue_preflight_unsafe",
    "remote_content_unavailable", "directory_root_invalid", "unrecognized_409_response",
    "preflight_cancelled_unrecognized", "first_failure", "get_failed", "get_succeeded",
})
_ARTIFACT_ERROR_TYPES = frozenset({
    "auth_error", "http_error", "timeout", "transport_error", "observer_error", "selector_error",
})
_TRANSPORT_TIMESTAMP_FIELDS = (
    "start_utc_ns", "end_utc_ns", "start_monotonic_ns", "end_monotonic_ns",
)
_ARTIFACT_TARGET_OUTCOMES = frozenset({
    "completed", "stopped", "rollback", "deadline", "read_failure", "selector_unknown", "unknown",
})
_ARTIFACT_RESPONSE_KINDS = frozenset({"none", "mapping", "bytes", "text", "number", "object"})


def _safe_body_reason(value: object) -> str:
    if isinstance(value, str) and value in _ARTIFACT_SAFE_REASONS:
        return value
    if isinstance(value, str) and value.startswith("http_"):
        code = value[5:]
        if len(code) == 3 and code.isdigit() and 100 <= int(code) <= 599:
            return value
    return "unknown"


_CAPTURE_SOURCES = frozenset({
    "root_progress",
    "controller", "model_updater", "model_builder", "status", "scanner", "scanner_process", "lftp", "web", "system", "unknown",
})
_CAPTURE_EVENTS = frozenset({
    "queue", "callback", "status", "completion", "progress", "state_transition", "failure", "diagnostic", "breadcrumb", "unknown",
})
_CAPTURE_CATEGORIES = frozenset({
    "queue.lifecycle", "queue.admission", "queue.executor", "queue.authority", "queue.readiness", "queue.exclusion", "model_page_snapshot",
    "model.lifecycle", "model.progress", "model.candidate", "model.publication", "model.finalization", "model.root_progress", "model.progress.owners", "lifecycle.persist", "status",
    "transfer.lftp", "transfer.lftp.executor", "transfer.lftp.membership", "transfer.lftp.status", "transfer.stop",
    "scan.authority", "scan.adoption", "scan.failure", "scan.result", "scan.lifecycle", "scan.root_shape", "scan.terminal_publication", "final_move.publication",
    "finalization.child", "controller", "scanner_process", "lftp.sidecar", "lftp.command", "lftp.status",
    "completion.gate", "transfer.lftp.command", "root.progress", "unknown",
})
_CAPTURE_STAGES = frozenset({
    "root_progress_numeric_status", "root_progress_numeric_builder", "root_progress_numeric_builder_leaf",
    "root_progress_numeric_publication", "root_progress_numeric_json", "root_progress_numeric_sse",
    "admission", "dispatch", "publication", "terminal", "queue_lifecycle", "queue_authority_handoff", "queue_readiness", "queue_ingress",
    "queue_exclusion", "model", "model_progress", "model_delta", "model_update", "model_publication", "model_summary",
    "model_arbitration", "model_builder_input_arbitration", "remote_scanner_stream",
    "model_finalization", "model_page_snapshot", "scan", "scan_adoption", "scan_authority", "scan_accumulator", "extract", "controller",
    "controller_boundary", "persist_transaction", "lifecycle", "completion_gate", "final_move_publication",
    "finalization_child", "transfer_stop", "command", "lftp_executor", "lftp_sidecar_validation",
    "lftp_path_pair_annotation", "lftp_status_poll", "lftp_command_boundary", "scoped_model_stream", "retirement_cleanup",
    "path_pair_runtime", "root_progress_status", "completion_gate", "model_builder_local_root_proof_transition", "persist_authority", "lftp_command_boundary", "ordinary", "refresh", "finish", "transfer", "unknown",
})
_CAPTURE_KINDS = frozenset({"event", "progress", "status", "completion", "unknown"})
_CAPTURE_LEVELS = frozenset({"info", "warning", "error", "critical", "debug", "unknown"})
_CAPTURE_NUMBER_KEYS = frozenset({
    "attempt", "accepted", "age_ms", "bytes", "bytes_done", "bytes_total", "completed", "count", "duration_ms",
    "elapsed_ms", "expected_size", "files", "files_done", "files_total", "generation", "matched", "pending",
    "percent", "processed", "progress", "queue_depth", "retries", "scanned", "size", "status_code", "total",
    "transferred", "unknown", "unresolved", "version", "written",
})
_CAPTURE_COMMAND_ADMISSION_TIMING_FIELDS = (
    "handler_entry_ns", "handler_resolved_ns", "admission_attempt_ns",
    "flow_id_lock_attempt_ns", "flow_id_lock_acquired_ns",
    "flow_lock_attempt_ns", "flow_lock_acquired_ns", "queue_put_start_ns",
    "queue_put_ns", "admission_complete_ns", "work_lock_attempt_ns",
    "work_lock_acquired_ns", "queue_get_ns", "model_resolved_ns",
)
_CAPTURE_COMMAND_ADMISSION_TIMING_SCHEMA = "command_admission_timing.v1"
_CAPTURE_AUTOMATIC_MOVE_PHASE_DECISIONS = {
    "prepublish_gate": frozenset({"deferred", "failed", "published"}),
    "copy_yield": frozenset({"started"}),
    "copy_reacquired": frozenset({"ready", "failed"}),
}
_CAPTURE_AUTOMATIC_MOVE_REASONS = frozenset({
    "stale_authority", "stop_or_delete_pending", "copy_failed", "published", "publication_failed",
})
_CAPTURE_AUTOMATIC_MOVE_DIMENSIONS = frozenset({
    "progress_epoch", "refresh", "active_paths", "scan_publication",
    "scanner_authority", "pending_job", "published_snapshot", "candidate_file",
})
_CAPTURE_AUTOMATIC_MOVE_DIMENSIONS_MAX = 8
_CAPTURE_LIFECYCLE_EVENTS = frozenset({
    "queue_admitted", "executor_start", "executor_return", "executor_error", "lftp_child", "status_membership",
    "root_default", "queue_retired", "controller_force_close", "operation_scheduled", "operation_retired", "unknown",
})
_CAPTURE_LIFECYCLE_PHASES = frozenset({
    "admission", "executor", "lftp", "status", "publication", "retirement", "teardown", "precheck", "drain", "send",
    "prompt", "connecting", "error_recovery", "unknown",
})
_CAPTURE_LIFECYCLE_OUTCOMES = frozenset({
    "accepted", "entered", "returned", "success", "observed", "present", "absent", "ambiguous", "published", "retired",
    "scheduled", "error", "unknown",
})
_CAPTURE_LIFECYCLE_ERRORS = frozenset({
    "none", "eof", "exit", "signal", "timeout", "command_error", "parser_error", "terminal_backlog", "unhealthy_snapshot", "unknown",
})
_CAPTURE_LIFECYCLE_BOUNDARIES = frozenset({
    "queue_admission", "executor", "retirement", "lftp_command", "status_membership", "root_publication", "queue_retirement", "teardown", "unknown",
})
_CAPTURE_LIFECYCLE_ENUMS = {
    "status_health": {"healthy", "unhealthy", "unknown"}, "membership": {"present", "absent", "ambiguous", "unknown"},
    "status_parse": {"accepted_empty", "unknown"}, "status_result_shape": {"empty_or_prompt", "queue_done", "job_present", "ambiguous", "parse_error", "unknown"},
    "status_recovery": {"none", "connection_grace", "unknown"}, "status_state": {"queued", "running", "none", "unknown"},
    "membership_reason": {"filtered", "none", "unknown"}, "root_state": {"default", "unknown"}, "coverage": {"incomplete", "unknown"},
    "publication_outcome": {"default_incomplete", "unknown"}, "read_buffer_source": {"public_buffer", "private_buffer", "unavailable"},
    "duration_bucket": {"0-4", "5-19", "20-99", "100-499", "500-1999", "2000+", "unknown"},
    "read_buffer_byte_length_bucket": {"0", "1-64", "65-1024", "1025-16384", "16385-65536", "65537+", "unknown"},
    "status_count_bucket": {"0", "1", "2+", "unknown"}, "command_kind": {"queue", "status", "unknown"},
    "command_outcome": {"success", "prompt_timeout", "eof", "error", "unknown"}, "reaped": {"signal", "exit", "alive", "not_alive", "unknown"},
    "future_state": {"finalized", "pending", "unknown"},
}
_CAPTURE_LIFECYCLE_JOB_TYPES = {"mirror", "pget", "get"}
_CAPTURE_LIFECYCLE_JOB_CORRELATION = re.compile(r"^lftp-job:[0-9a-f]{16}$")
_CAPTURE_LIFECYCLE_POLL_CORRELATION = re.compile(r"^lftp-poll:[0-9a-f]{16}$")
_CAPTURE_LFTP_STATUS_AUTHORITY_SCHEMA = "lftp_status_authority.v1"
_CAPTURE_LFTP_STATUS_MEMBERSHIP_SCHEMA = "lftp_status_membership.v2"
_CAPTURE_LFTP_STATUS_SOURCES = {
    "cached_error", "cached_idle", "cached_inflight", "cached_retry", "cached_unhealthy",
    "error_empty", "fresh_healthy", "fresh_unhealthy", "inflight_empty", "retry_empty",
    "unhealthy_empty", "unknown",
}
_CAPTURE_LFTP_STATUS_OUTCOMES = _CAPTURE_LFTP_STATUS_SOURCES | {"inflight", "fresh_healthy_empty"}
_CAPTURE_LFTP_STATUS_PARSER_OUTCOMES = {
    "complete_success", "blank_empty", "partial_queue", "hard_error", "not_attempted", "unknown",
}
_CAPTURE_LFTP_STATUS_FAILURES = {
    "none", "inflight", "retry_pending", "parser_error", "command_error", "timeout", "eof",
    "terminal_backlog", "unhealthy_snapshot", "unknown",
}
_CAPTURE_LFTP_STATUS_FUTURE_STATES = {"none", "pending", "done", "unknown"}
_CAPTURE_LFTP_STATUS_COUNT_MAX = 128
_CAPTURE_LFTP_STATUS_MEMBERSHIP_COUNT_MAX = 2048
_CAPTURE_LIFECYCLE_BOOLS = {
    "fresh", "healthy", "process_alive_before", "process_alive_after", "process_alive", "pre_send_drain_queue_done",
    "pre_send_drain_job_or_progress", "pre_send_drain_prompt_or_echo",
}
_CAPTURE_READINESS_SCHEMAS = {"queue_readiness.v1", "queue_readiness.v2"}
_CAPTURE_AUTHORITY_INTAKE_SCHEMA = "queue_authority_scan_intake.v1"
_CAPTURE_AUTHORITY_INTAKE_DISPOSITIONS = {
    "aggregate_incomplete", "failed_ignored", "failed_recorded", "failed_scope_empty", "unknown_ignored",
    "invalid_result", "out_of_scope", "pair_token_invalid", "pair_unknown",
    "token_not_fresh", "token_recorded", "unknown_recorded",
}
_CAPTURE_READINESS_EVENTS = {
    "queue_admission", "queue_callback", "queue_dispatch_boundary", "queue_final_decision",
    "queue_http_wait", "queue_model_boundary", "queue_preflight_outcome", "queue_rescan_readiness",
}
_CAPTURE_READINESS_PHASES = {
    "admission", "dispatch_boundary", "entry", "final_decision", "model_boundary", "preflight",
    "rescan_deadline", "rescan_deadline_grace", "rescan_ready", "rescan_request", "rescan_unknown",
    "retained_intent_wait", "wait_return", "unknown",
}
_CAPTURE_READINESS_OUTCOMES = {
    "accepted", "clear", "deferred", "dispatched", "failed", "failure", "pending", "ready",
    "rejected", "success", "timeout", "unknown",
}
_CAPTURE_READINESS_ORIGINS = {"auto_queue", "manual", "unknown"}
_CAPTURE_READINESS_REASONS = {
    "none", "awaiting_scan_publication", "initial_scan_authority_deadline", "comparison_pending",
    "scoped_rescan_token_unknown", "scoped_rescan_request_failed", "scoped_rescan_requested", "unknown",
    "authoritative_local_root", "authoritative_scoped_scan", "collision_equal_scoped_rescan",
    "collision_authority_stale", "collision_not_terminalizable", "collision_preflight_error",
    "collision_deferred_terminal", "collision_authority_unknown", "no_unresolved_collision",
    "duplicate_waiter_coalesced", "idempotent_claim_settlement_pending", "initial_scan_authority_pending",
    "initial_local_scan_failed", "initial_local_scan_unknown", "initial_remote_scan_failed",
    "initial_remote_scan_unknown", "initial_local_scan_session_changed", "initial_remote_scan_session_changed",
    "initial_local_scan_generation_reset", "initial_remote_scan_generation_reset",
    "collision_initial_local_scan_failed", "collision_initial_local_scan_unknown",
    "collision_initial_remote_scan_failed", "collision_initial_remote_scan_unknown",
    "collision_initial_local_scan_session_changed", "collision_initial_remote_scan_session_changed",
    "collision_initial_local_scan_generation_reset", "collision_initial_remote_scan_generation_reset",
    "deferred_intent_waiting",
}
_CAPTURE_READINESS_BOOLEANS = {"ready"}
_CAPTURE_READINESS_BOOLEAN_FIELDS = {
    "accepted", "already_active", "already_dispatched", "collision_terminalizable", "collision_unresolved",
    "collision_claim_present", "collision_future_present",
    "dispatch_attempted", "exclusions_present", "explicit_stop", "is_dir", "local_reconciled",
    "intent_retired", "intent_settlement_succeeded", "intent_was_present",
    "local_root_scan_proof_current", "operation_sequence_present", "path_pair_scope_configured",
    "queue_depth_known", "remote_available", "remote_reconciled", "retry_after_ambiguity",
    "stop_boundary", "transferable_remote_content", "unknown_local_overlay",
}
_CAPTURE_READINESS_EXTRA_ENUMS = {
    "collision_gate": {
        "owner_identity", "root_resolution", "safe_roots", "authority", "snapshot", "mount_boundary",
        "relative_path", "candidate_path", "source_signature", "destination_signature", "temp_artifact",
        "source_identity", "remote_signature", "byte_budget", "retained_batch", "remote_token",
        "revalidation", "scoped_rescan", "claim_owner", "settlement", "cached_conflict", "claim",
    },
    "collision_snapshot": {"unknown", "not_tuple", "empty", "over_limit", "valid"},
    "collision_source_kind": {"unknown", "file", "absent", "directory"},
    "collision_exception": {"none", "missing", "type", "not_regular", "permission", "filesystem", "shape", "other"},
    "collision_claim_step": {"not_started", "busy", "reserve", "preclaim_source", "preclaim_destination", "sidecar_create", "claim_rename", "claim_sync", "postclaim_source", "postclaim_destination", "postclaim_source_validation", "postclaim_destination_validation", "restore_rename", "restore_sync", "sidecar_cleanup", "cache_key", "executor_create", "executor_submit", "executor_callbacks"},
    "collision_claim_exception": {"none", "missing", "type", "permission", "filesystem", "other"},
    "collision_claim_cleanup": {"not_attempted", "pending", "completed", "failed"},
    "collision_claim_restore": {"not_attempted", "pending", "completed", "failed"},
    "decision_boundary": {"scan_authority"},
    "decision": {"defer"},
    "collision_observation": {"absent", "not_applicable", "present", "unknown"},
    "dispatch_mode": {"async", "sync"},
    "local_scope_basis": {"pair", "selected_root"},
    "intent_phase": {"collision", "initial_rescan", "none", "rescan"},
}
_CAPTURE_SCAN_FAILURE_SIDES = {"local", "remote", "unknown"}
_CAPTURE_SCAN_FAILURE_KINDS = {"failed", "unknown"}
_CAPTURE_SCAN_FAILURE_SCOPES = {"targeted", "non_targeted", "unknown"}
_CAPTURE_SCAN_GENERATION_RELATIONS = {"newer", "equal", "older", "unknown"}
_CAPTURE_FAILURE_GENERATION_SOURCES = {"pair", "aggregate_compatibility", "unknown"}
_CAPTURE_FAILURE_IGNORED_REASONS = {"missing", "invalid", "older", "equal", "session_mismatch"}
_CAPTURE_FRESH_ROOT_RESULTS = {"accepted", "rejected", "unknown"}
_CAPTURE_FRESH_ROOT_REASONS = {
    "accepted", "root_shape", "remote_not_ready", "builder_reader_unavailable",
    "overlay_unknown_unavailable", "overlay_not_unknown", "scan_reader_unavailable",
    "scan_snapshot_unknown", "source_absent", "source_shape_unknown", "run_mismatch",
    "below_work_floor", "ahead_of_process", "builder_proof_mismatch", "inspection_error",
    "baseline_unavailable", "baseline_run_mismatch", "baseline_not_newer", "unknown",
}
_CAPTURE_ROOT_PROOF_GATES = {
    "invalid_root", "no_active_generation", "no_current_outcome", "outcome_generation_mismatch",
    "root_outcome_missing", "root_outcome_invalid", "root_incomplete", "confirmed_delete",
    "source_absent", "source_shape", "accepted",
}
_CAPTURE_ROOT_PROOF_GATE_BOOLEANS = (
    "root_final_complete", "root_staging_complete", "source_root_present", "source_root_matches",
)
_CAPTURE_ROOT_PROOF_GATE_GENERATIONS = (
    "active_generation", "outcome_generation", "confirmed_delete_generation",
)
_CAPTURE_FRESH_ROOT_FLOOR_RELATIONS = {"at_or_above", "below", "unknown"}
_CAPTURE_FRESH_ROOT_PROCESS_RELATIONS = {"at_or_below", "ahead", "unknown"}
_CAPTURE_SCAN_GENERATION_MAX = 2**63 - 1
_CAPTURE_NESTED_DIAGNOSTIC_FIELDS = {
    "scan_failure": (
        {"side": _CAPTURE_SCAN_FAILURE_SIDES, "kind": _CAPTURE_SCAN_FAILURE_KINDS,
         "scope": _CAPTURE_SCAN_FAILURE_SCOPES,
         "generation_vs_baseline": _CAPTURE_SCAN_GENERATION_RELATIONS,
         "failure_generation_source": _CAPTURE_FAILURE_GENERATION_SOURCES,
         "failure_generation_vs_baseline": _CAPTURE_SCAN_GENERATION_RELATIONS,
         "failure_ignored_reason": _CAPTURE_FAILURE_IGNORED_REASONS},
        ("target_covered", "terminal", "recoverable", "run_matches_baseline"),
        ("result_generation", "failure_generation", "baseline_generation"),
    ),
    "fresh_root_proof": (
        {"result": _CAPTURE_FRESH_ROOT_RESULTS, "reason": _CAPTURE_FRESH_ROOT_REASONS,
         "root_vs_work_floor": _CAPTURE_FRESH_ROOT_FLOOR_RELATIONS,
         "root_vs_process_generation": _CAPTURE_FRESH_ROOT_PROCESS_RELATIONS,
         "generation_vs_baseline": _CAPTURE_SCAN_GENERATION_RELATIONS},
        ("root_shape_ok", "remote_ready", "overlay_unknown", "source_present",
         "run_matches_current", "builder_proof_matches_source", "run_matches_baseline"),
        ("process_generation", "effective_work_floor", "root_generation"),
    ),
    "deferred_intent": (
        {"phase": {"collision", "rescan", "initial_rescan", "unknown"},
         "reason": {
             "not_requested", "fence_unknown", "token_store_unknown", "remote_process_mismatch",
             "local_ack_missing", "local_ack_invalid", "local_run_mismatch", "local_ack_newer",
             "local_ack_equal", "local_ack_older", "remote_ack_missing", "remote_ack_invalid",
             "remote_run_mismatch", "remote_ack_newer", "remote_ack_equal", "remote_ack_older",
             "pair_unreconciled", "comparison_pending", "unknown",
         },
         "decision": {"waiting", "unknown"},
         "local_ack_state": {"missing", "invalid", "run_mismatch", "newer", "equal", "older", "unknown"},
         "remote_ack_state": {"missing", "invalid", "run_mismatch", "newer", "equal", "older", "unknown"},
         "proof": {"not_checked", "fresh", "rejected", "unknown"},
         "claim_state": {"global_absent", "global_present", "unknown"},
         "failure": {
             "none", "initial_local_scan_failed", "initial_local_scan_unknown",
             "initial_local_scan_session_changed", "initial_local_scan_generation_reset",
             "initial_remote_scan_failed", "initial_remote_scan_unknown",
             "initial_remote_scan_session_changed", "initial_remote_scan_generation_reset",
         }},
        ("rescan_requested", "fence_known", "pair_ready", "stop_requested", "grace_consumed"),
        ("local_base", "remote_base", "local_ack_generation", "remote_ack_generation", "callback_count", "retry_count"),
    ),
}
_CAPTURE_MODEL_PAGE_SNAPSHOT_OUTCOMES = {"success", "error", "unknown"}
_CAPTURE_MODEL_PAGE_SNAPSHOT_ERRORS = {"cancelled", "model_error", "runtime_error", "unknown"}
_CAPTURE_MODEL_FINALIZATION_PHASES = {"entry", "complete", "error", "unknown"}
_CAPTURE_MODEL_FINALIZATION_STAGES = {
    "unknown", "update_lock_wait", "update_lock_hold", "update_lock_release",
    "model_lock_wait", "model_lock_hold", "model_lock_release", "model_build",
    "candidate_composition", "diff_construction", "diff_application", "completion_gate",
    "marker_reconciliation", "pair_adoption", "full_adoption", "final_publication",
    "summary_publication",
}
_CAPTURE_MODEL_FINALIZATION_OUTCOMES = {"started", "completed", "failed", "unknown"}
_CAPTURE_MODEL_FINALIZATION_DURATION_MAX_MS = 86_400_000
_CAPTURE_MODEL_FINALIZATION_DURATION_KEYS = ("wall_ms", "thread_cpu_ms", "lock_wait_ms", "lock_hold_ms")
_CAPTURE_MODEL_FINALIZATION_BOUNDARY_MAX_NS = 2**63 - 1
_CAPTURE_MODEL_FINALIZATION_BOUNDARY_TEXT = re.compile(r"^(?:0|[1-9][0-9]{0,18})$")
_CAPTURE_MODEL_PUBLICATION_RETRY_SCHEMA = "model_publication_retry.v1"
_CAPTURE_MODEL_PUBLICATION_RETRY_OUTCOMES = {
    "retry_admitted", "retry_rearmed", "retry_adopted",
}
_CAPTURE_PROGRESS_LINEAGE_SCHEMA = "model_progress_lineage_summary.v1"
_CAPTURE_PROGRESS_LINEAGE_MAX_VERSION_RANGES = 8
_CAPTURE_PROGRESS_LINEAGE_SOURCES = {
    "fresh_healthy", "fresh_unhealthy", "cached_retry", "cached_idle", "retry_empty",
    "cached_inflight", "inflight_empty", "cached_unhealthy", "unhealthy_empty",
    "cached_error", "error_empty",
}
_CAPTURE_PROGRESS_LINEAGE_DECISIONS = {"full_build", "active_delta", "cached"}
_CAPTURE_PROGRESS_LINEAGE_BUILD_KINDS = {"candidate", "full", "none"}
_CAPTURE_PROGRESS_LINEAGE_STATUS_COUNT_BUCKETS = {"0", "1", "2-4", "5+"}
_CAPTURE_PROGRESS_LINEAGE_DURATION_BUCKETS = {"0-4", "5-19", "20-99", "100-499", "500-1999", "2000+"}
_CAPTURE_PROGRESS_LINEAGE_MISSING_PHASES = {"none", "status_consume", "model_mutation", "updater_decision", "multiple"}
_CAPTURE_GATE_DECISIONS = {"blocked", "no_retirement", "excluded", "pending", "attempt_eligible", "deferred", "skipped", "result", "cancelled", "unknown"}
_CAPTURE_CONFIRMED_LOCAL_DELETE_MESSAGE = "confirmed_local_delete_source"
_CAPTURE_CONFIRMED_LOCAL_DELETE_SCHEMA = "confirmed_local_delete_source.v1"
_CAPTURE_CONFIRMED_DELETE_FENCE_MESSAGE = "confirmed_delete_fence_disposition"
_CAPTURE_CONFIRMED_DELETE_FENCE_SCHEMA = "confirmed_delete_fence_disposition.v1"
_CAPTURE_MOVE_ROOT_LIFECYCLE_MESSAGE = "move_root_invalidation_lifecycle"
_CAPTURE_MOVE_ROOT_LIFECYCLE_SCHEMA = "move_root_invalidation_lifecycle.v1"
_CAPTURE_MOVE_ROOT_LIFECYCLE_PHASES = {"created", "committed", "cancelled", "released", "protected", "evaluated"}
_CAPTURE_MOVE_ROOT_LIFECYCLE_REASONS = {
    "move_pending", "confirmed_delete", "pre_move_generation", "scan_incomplete",
    "healthy_full_snapshot", "root_incomplete", "root_absent", "unknown",
}
_CAPTURE_CONFIRMED_DELETE_TARGET_SCOPES = {"exact_root", "nested_path"}
_CAPTURE_CONFIRMED_DELETE_FENCE_DECISIONS = {"released", "reset"}
_CAPTURE_CONFIRMED_DELETE_RELEASE_BASES = {"current_root", "healthy_full_snapshot", "session_reset"}
_CAPTURE_CONFIRMED_DELETE_DECIMAL = re.compile(r"^(?:0|[1-9][0-9]{0,18})$")
_CAPTURE_GATE_REASONS = {
    "completion_detection_not_authoritative", "still_active", "explicit_stop", "lftp_job_finished", "candidate_pair_unselected",
    "no_model_diff", "candidate_authorized", "adopted", "retry_or_failure_limit", "completion_evidence_missing", "completion_authority_missing", "complete_local_coverage", "unknown",
    "not_pending", "explicitly_stopped", "discarded_missing_local", "terminal_state", "model_missing",
    "local_scope_unreconciled", "remote_scope_unreconciled", "poll_unhealthy", "idle_unauthoritative",
    "active_exact_owner", "active_unscoped_owner", "staging_identity_unverified", "local_coverage_incomplete",
    "move_completed", "move_already_completed", "move_deferred", "move_failed", "move_no_applicable", "move_conflict",
    "move_boundary_unavailable", "move_reservation_unavailable", "candidate_pair_unselected", "already_attempted",
    "retry_limit_reached", "retry_not_due", "explicit_stop",
}
_CAPTURE_GATE_OUTCOMES = {"stopped", "deferred", "downloaded", "unknown"}
_CAPTURE_PENDING_MOVE_MESSAGES = {"pending_completion_move_decision"}
_CAPTURE_GATE_DECISION_MESSAGES = {"completion_gate_decision"}
_CAPTURE_PENDING_COMPLETION_AUTHORITY_WAKE_MESSAGE = "pending_completion_authority_wake"
_CAPTURE_LOCAL_ROOT_PROOF_TRANSITION_SCHEMA = "local_root_proof_transition.v1"
_CAPTURE_LOCAL_ROOT_PROOF_TRANSITION_MAX_TARGETS = 8
_CAPTURE_LOCAL_ROOT_PROOF_TRANSITION_RELATIONS = {"match", "mismatch", "unknown", "not_checked"}
_CAPTURE_LOCAL_ROOT_PROOF_TRANSITION_ENTRIES = {"absent", "malformed", "present", "unknown"}
_CAPTURE_LOCAL_ROOT_PROOF_TRANSITION_WRITERS = {"set_local_files", "adopt_local_root_scan_sources", "unknown"}
_CAPTURE_LOCAL_ROOT_PROOF_TRANSITION_ROUTES = {
    "legacy_scan_final", "progressive_pair_fallback", "progressive_joint_no_delta",
    "progressive_root_sources", "progressive_root_sources_empty", "nonprogressive_empty",
    "accumulator_missing", "source_collection_failed", "unknown",
}
_CAPTURE_LOCAL_ROOT_PROOF_TRANSITION_STATES = {
    "completed", "failed", "pruned", "cleared", "bound", "rebound", "retained", "absent", "unknown",
}
_CAPTURE_LOCAL_ROOT_PROOF_RELATIONS = {"match", "mismatch", "unknown"}
_CAPTURE_LOCAL_ROOT_PROOF_ENTRIES = {"absent", "malformed", "present", "unknown"}
_CAPTURE_LOCAL_ROOT_PROOF_EXPECTED = _CAPTURE_LOCAL_ROOT_PROOF_RELATIONS | {"not_checked"}
_CAPTURE_PENDING_MOVE_PHASES = {"authority", "move", "candidate"}
_CAPTURE_PENDING_MOVE_PROOF_SOURCES = {
    "model_lookup", "local_scan_scope", "remote_scan_scope", "lftp_status",
    "staging_remote_identity", "complete_local_coverage", "move_result", "move_reservation",
    "candidate_scope", "explicit_stop",
}
_CAPTURE_PENDING_MOVE_RESULTS = {
    "not_attempted", "completed", "already_completed", "deferred", "failed",
    "no_move_applicable", "conflict", "unknown",
}
_CAPTURE_FINAL_MOVE_RENAME_METHODS = {"native_no_replace", "owned_directory_reservation"}
_CAPTURE_FINAL_MOVE_RENAME_OUTCOMES = {"succeeded", "unsupported", "failed"}
_CAPTURE_FINAL_MOVE_RETIREMENT_PHASES = {"none", "outer_source_recheck", "source_identity_check", "claim_reserve", "claim_rename", "claim_parent_sync", "claimed_identity_tree_validation", "claim_delete", "claim_final_sync", "caller_parent_sync"}
_CAPTURE_FINAL_MOVE_RESIDUE_COUNTS = {"retirement_residue_entries", "retirement_residue_directories", "retirement_residue_files", "retirement_residue_symlinks", "retirement_residue_other"}
_CAPTURE_FINAL_MOVE_RESIDUE_BOOLS = {"retirement_residue_unknown", "retirement_residue_truncated", "retirement_fuse_hidden_present"}
_CAPTURE_FINAL_MOVE_MESSAGES = {"final_move_publication"}
_CAPTURE_FINAL_MOVE_PHASES = {
    "cleanup", "copy", "copy_complete", "copy_failure", "create_temporary",
    "fallback", "publish", "remove_source", "rename_attempt", "reserve_start", "verify",
}
_CAPTURE_FINAL_MOVE_OPERATIONS = {
    "cleanup", "copy", "create_temporary", "fallback", "publish", "remove_source", "reserve", "verify",
}
_CAPTURE_FINAL_MOVE_SIDES = {"destination", "destination_parent", "source", "temporary"}
_CAPTURE_FINAL_MOVE_ERRNOS = {
    "none", "enoent", "eexist", "permission", "enospc", "exdev", "einval", "enosys",
    "eio", "eagain", "eloop", "eisdir", "enotempty", "ecanceled", "enotsup", "unknown",
}
_CAPTURE_FINAL_MOVE_MUTATIONS = {"no_mutation", "mutated", "uncertain"}
_CAPTURE_FINAL_MOVE_EXISTS_FIELDS = {
    "temporary_created", "residue_present", "source_exists", "destination_parent_exists", "destination_exists",
}
_CAPTURE_FINAL_MOVE_COPY_METRICS = {"copy_bytes_ns", "temporary_fsync_ns", "metadata_copy_ns"}
_CAPTURE_FINAL_MOVE_REMOVE_SOURCE_METRICS = {
    "outer_source_recheck_ns", "source_identity_check_ns", "claim_rename_ns",
    "claim_parent_sync_ns", "claimed_identity_tree_validation_ns", "claim_delete_ns",
    "claim_final_sync_ns", "caller_parent_sync_ns",
}
_CAPTURE_COMMAND_KINDS = {"get", "mirror", "pget"}
_CAPTURE_COMMAND_PHASES = {"submitted", "prompt_ready", "prompt_timeout", "process_eof", "backend_error"}
_CAPTURE_COMMAND_OUTPUTS = {"empty", "connecting", "backend_error", "other"}
_CAPTURE_COMMAND_COUNT_BUCKETS = {"0", "1", "2-4", "5-16", "17-64", "65-256", "257+", "unknown"}
_CAPTURE_COMMAND_BYTE_BUCKETS = {"0", "1-127", "128-511", "512-2047", "2048-8191", "8192-32767", "32768+", "unknown"}
_CAPTURE_INPUT_ARBITRATION_SCHEMA = "model_input_arbitration.v1"
_CAPTURE_INPUT_ARBITRATION_PHASES = {"summary", "root_fill", "remote_leaf_fill", "root_source"}
_CAPTURE_INPUT_ARBITRATION_SUBJECTS = {"summary", "root", "remote_leaf"}
_CAPTURE_INPUT_ARBITRATION_SCOPES = {"root"}
_CAPTURE_INPUT_ARBITRATION_SELECTIONS = {"absent", "local", "active", "split", "unknown"}
_CAPTURE_INPUT_ARBITRATION_STATES = {"queued", "downloading", "default", "downloaded", "move_failed", "unknown"}
_CAPTURE_INPUT_ARBITRATION_SELECTION_REASONS = {
    "nested_active_omitted", "split_merge", "local_staging_retained",
    "local_retained_over_active_staging", "active_selected", "local_selected",
    "absent", "unknown",
}
_CAPTURE_INPUT_ARBITRATION_SPLIT_PROVENANCE = {
    "split_candidate_local", "split_candidate_local_staging", "cached_effective_input",
}
_CAPTURE_STAGING_COLLISION_ADMISSION_SCHEMA = "staging_collision_admission.v1"
_CAPTURE_STAGING_COLLISION_ADMISSION_SITES = {"cached_rebuild_gate", "candidate_park_gate"}
_CAPTURE_STAGING_COLLISION_ADMISSION_DISPOSITIONS = {
    "skip_status_unhealthy", "skip_status_not_fresh", "skip_live_owner", "skip_max_failures",
    "skip_model_missing", "skip_terminal_state", "skip_not_lifecycle_candidate",
    "skip_not_terminalizable", "skip_explicit_stop", "skip_collision_comparison",
    "rebuild_requested", "parked",
}
_CAPTURE_INPUT_ARBITRATION_OPAQUE = re.compile(r"^[0-9a-f]{16}$")
_CAPTURE_INPUT_ARBITRATION_DECIMAL_IDENTITY = re.compile(r"^(?:0|[1-9][0-9]{0,18})$")
_CAPTURE_COMPLETION_SCAN_JOIN_SCHEMA = "completion_scan_join.v1"
_CAPTURE_COMPLETION_SCAN_JOIN_MODES = {"legacy", "progressive", "unknown"}
_CAPTURE_SCAN_TICK_MODES = {"legacy", "progressive"}
_CAPTURE_SCAN_SESSION_DIGEST = re.compile(r"^[0-9a-f]{12}$")
_CAPTURE_SCAN_LIFECYCLE_MESSAGES = {"scan_accumulator_before_apply", "scan_accumulator_after_apply"}
_CAPTURE_SCAN_LIFECYCLE_COUNTERS = (
    "event_count", "full_event_count", "distinct_generation_count", "min_generation", "max_generation",
    "scanned_pair_count", "completed_pair_count", "unknown_pair_count", "root_count", "file_count",
    "monotonic_ms", "accumulator_working_root_count", "accumulator_committed_root_count",
    "accumulator_authoritative_root_count", "accumulator_touched_root_count",
)
_CAPTURE_SCANNER_PROCESS_MESSAGES = {
    "force_scan", "scan_priority_requested", "scan_started", "scan_completed", "scan_failed",
    "scan_result_published", "scan_result_dropped",
}
_CAPTURE_SCANNER_PROCESS_DECISIONS = {
    "queued", "full_replaced", "coalesced_full", "coalesced_pair",
    "coalesced_pending", "coalesced_active",
}
_CAPTURE_SCANNER_PROCESS_FAILURE_SITES = {
    "missing_final_root", "missing_staging_root", "scan_had_errors",
    "system_scanner_error", "filesystem_error", "invalid_scan_path",
}
_CAPTURE_SCANNER_PROCESS_FAILURE_EXCEPTIONS = {
    "permission_error", "system_scanner_error", "os_error", "scanner_error", "unknown",
}
_CAPTURE_SCANNER_PAIR_REF_LIMIT = 8
_CAPTURE_LIFECYCLE_PERSIST_MESSAGES = {
    "persist_authority_before", "persist_authority_after", "model_candidate", "model_live_publication",
}
_CAPTURE_LIFECYCLE_PERSIST_STATES = {
    "default", "downloading", "queued", "downloaded", "deleted", "extracting", "extracted",
    "validating", "validated", "corrupt", "move_failed", "unknown",
}
_CAPTURE_LIFECYCLE_PERSIST_PUBLICATION_STATES = _CAPTURE_LIFECYCLE_PERSIST_STATES | {"absent"}
_CAPTURE_LIFECYCLE_PERSIST_BUILDS = {"full_build", "authoritative_pair_candidate"}
_CAPTURE_LIFECYCLE_PERSIST_ADOPTIONS = {
    "authoritative_pair_adopted", "full_model_adopted", "candidate_not_adopted",
}
_CAPTURE_LIFECYCLE_FLOW_SCHEMA = "exact_local_flow_join.v1"
_CAPTURE_LIFECYCLE_FLOW_INPUTS = {"member", "no_member", "unknown"}
_CAPTURE_LIFECYCLE_FLOW_BASES = {"accepted_current", "unknown"}
_CAPTURE_LIFECYCLE_FLOW_BUCKETS = {"member", "no_member", "unknown"}
_CAPTURE_LIFECYCLE_FLOW_AUTHORITY_ENTRIES = {
    "present", "known_none", "absent_complete", "absent_incomplete", "absent_unknown", "malformed", "unknown",
}
_CAPTURE_LIFECYCLE_PERSIST_BOOLEANS = (
    "local_present", "remote_present", "local_size_present", "downloaded_marker_present",
    "final_move_marker_present", "unknown_local",
)


def _sanitize_input_arbitration(value: Mapping[str, object]) -> Mapping[str, object] | None:
    if value.get("schema") != _CAPTURE_INPUT_ARBITRATION_SCHEMA:
        return None
    source_inputs = value.get("source_inputs")
    source_inputs = source_inputs if isinstance(source_inputs, Mapping) else value
    selection_guards = value.get("selection_guards")
    selection_guards = selection_guards if isinstance(selection_guards, Mapping) else value
    split_candidate = value.get("split_candidate")
    split_candidate = split_candidate if isinstance(split_candidate, Mapping) else value

    def compact_key(source: Mapping[str, object], *keys: str) -> str:
        return next((key for key in keys if key in source), keys[-1])

    def fixed(key: str, allowed: set[str]) -> str:
        item = value.get(key)
        return item if isinstance(item, str) and item in allowed else "unknown"

    def opaque(key: str) -> str:
        item = value.get(key)
        return item if isinstance(item, str) and _CAPTURE_INPUT_ARBITRATION_OPAQUE.fullmatch(item) else "unknown"

    def integer(key: str, source: Mapping[str, object] | None = None) -> int | None | str:
        source = value if source is None else source
        if key not in source:
            return "unknown"
        item = source[key]
        if item is None:
            return None
        return item if type(item) is int and 0 <= item <= 2**63 - 1 else "unknown"

    def boolean(key: str, source: Mapping[str, object] | None = None) -> bool | None | str:
        source = value if source is None else source
        if key not in source:
            return "unknown"
        item = source[key]
        if item is None:
            return None
        return item if type(item) is bool else "unknown"

    def decimal_identity(key: str, source: Mapping[str, object], raw_key: str) -> str | None:
        if raw_key not in source:
            return "unknown"
        item = source[raw_key]
        if item is None:
            return None
        if not isinstance(item, str) or not _CAPTURE_INPUT_ARBITRATION_DECIMAL_IDENTITY.fullmatch(item):
            return "unknown"
        return item if int(item) <= 2**63 - 1 else "unknown"

    result: dict[str, object] = {
        "schema": _CAPTURE_INPUT_ARBITRATION_SCHEMA,
        "phase": fixed("phase", _CAPTURE_INPUT_ARBITRATION_PHASES),
        "subject_kind": fixed("subject_kind", _CAPTURE_INPUT_ARBITRATION_SUBJECTS),
        "build_token": opaque("build_token"),
        "root_id": opaque("root_id"),
        "subject_id": opaque("subject_id"),
        "input_scope": fixed("input_scope", _CAPTURE_INPUT_ARBITRATION_SCOPES),
        "selection": fixed("selection", _CAPTURE_INPUT_ARBITRATION_SELECTIONS),
    }
    if "selection_reason" not in value:
        result["selection_reason"] = "unknown"
    elif value["selection_reason"] is None:
        result["selection_reason"] = None
    else:
        reason = value["selection_reason"]
        result["selection_reason"] = (
            reason if isinstance(reason, str) and reason in _CAPTURE_INPUT_ARBITRATION_SELECTION_REASONS
            else "unknown"
        )
    for key in ("root_rows_sampled", "root_rows_omitted", "remote_leaf_rows_sampled", "remote_leaf_rows_omitted",
                "local_proof_generation", "filled_local_size", "filled_remote_size", "filled_transferred_size"):
        result[key] = integer(key)
    for key, compact in (("local_input_size", "lb"), ("active_input_size", "ab"),
                         ("remote_input_size", "rb")):
        result[key] = integer(compact_key(source_inputs, compact, key), source_inputs)
    for key in (
        "local_proof_generation_known", "active_generation_known", "filled_local_present", "filled_remote_present",
        "filled_remote_transferable",
    ):
        result[key] = boolean(key)
    for key, compact in (("local_input_present", "lp"), ("local_input_is_staging", "ls"),
                         ("active_input_present", "ap"), ("active_input_is_staging", "as"),
                         ("remote_input_present", "rp"), ("remote_input_is_dir", "rd")):
        result[key] = boolean(compact_key(source_inputs, compact, key), source_inputs)
    for key, compact, previous_nested in (
        ("local_staging_descendant", "sd", "staging_descendant"),
        ("local_staging_collision_descendant", "cd", "collision_descendant"),
        ("split_has_verified_leaf", "sv", "verified_split_leaf"),
        ("local_candidate_eligible", "lce", "local_candidate_eligible"),
        ("local_size_ge_active", "sga", "size_ge_active"),
        ("remote_indicates_newer", "rn", "remote_newer"),
    ):
        result[key] = boolean(compact_key(selection_guards, compact, previous_nested, key), selection_guards)
    for output_key, nested_key in (
        ("split_candidate_local_present", "local_present"),
        ("split_candidate_local_mtime_known", "local_mtime_known"),
        ("split_candidate_remote_mtime_known", "remote_mtime_known"),
        ("split_candidate_strict_verified", "strict_verified"),
        ("split_candidate_portable_queue_exclusion_match", "portable_queue_exclusion_match"),
    ):
        raw_key = nested_key if split_candidate is not value else output_key
        result[output_key] = boolean(raw_key, split_candidate)
    for output_key, nested_key in (("split_candidate_local_mtime_ns", "local_mtime_ns"),
                                   ("split_candidate_remote_mtime_ns", "remote_mtime_ns")):
        raw_key = nested_key if split_candidate is not value else output_key
        result[output_key] = decimal_identity(output_key, split_candidate, raw_key)
    for output_key, nested_key in (("split_candidate_local_size", "local_size"),
                                   ("split_candidate_remote_size", "remote_size"),
                                   ("split_candidate_active_size", "active_size")):
        raw_key = nested_key if split_candidate is not value else output_key
        result[output_key] = decimal_identity(output_key, split_candidate, raw_key)
    for output_key, nested_key in (
        ("split_candidate_local_object_ref", "local_object_ref"),
        ("split_candidate_active_object_ref", "active_object_ref"),
    ):
        raw_key = nested_key if split_candidate is not value else output_key
        item = split_candidate.get(raw_key)
        result[output_key] = item if isinstance(item, str) and _CAPTURE_INPUT_ARBITRATION_OPAQUE.fullmatch(item) else (
            None if item is None else "unknown"
        )
    for output_key, nested_key in (
        ("split_candidate_local_is_staging", "local_is_staging"),
        ("split_candidate_local_has_staging_origin", "local_has_staging_origin"),
        ("split_candidate_local_has_staging_collision", "local_has_staging_collision"),
        ("split_candidate_active_present", "active_present"),
        ("split_candidate_active_is_staging", "active_is_staging"),
        ("split_candidate_active_has_staging_origin", "active_has_staging_origin"),
        ("split_candidate_active_has_staging_collision", "active_has_staging_collision"),
        ("split_candidate_active_matches_remote_identity", "active_matches_remote_identity"),
    ):
        raw_key = nested_key if split_candidate is not value else output_key
        result[output_key] = boolean(raw_key, split_candidate)
    collision_scope_key = "local_collision_scope" if split_candidate is not value else "split_candidate_local_collision_scope"
    collision_scope = split_candidate.get(collision_scope_key)
    result["split_candidate_local_collision_scope"] = (
        collision_scope if isinstance(collision_scope, str) and collision_scope in {"leaf", "ancestor", "none", "unknown"}
        else "unknown"
    )
    raw_key = "active_mtime_ns" if split_candidate is not value else "split_candidate_active_mtime_ns"
    result["split_candidate_active_mtime_ns"] = decimal_identity(
        "split_candidate_active_mtime_ns", split_candidate, raw_key,
    )
    provenance_key = "provenance" if split_candidate is not value else "split_candidate_provenance"
    if provenance_key not in split_candidate:
        result["split_candidate_provenance"] = "unknown"
    elif split_candidate[provenance_key] is None:
        result["split_candidate_provenance"] = None
    else:
        provenance = split_candidate[provenance_key]
        result["split_candidate_provenance"] = (
            provenance if isinstance(provenance, str) and provenance in _CAPTURE_INPUT_ARBITRATION_SPLIT_PROVENANCE
            else "unknown"
        )
    state = value.get("filled_state")
    result["filled_state"] = state if isinstance(state, str) and state in _CAPTURE_INPUT_ARBITRATION_STATES else "unknown"
    if result["phase"] == "root_source":
        for key in ("local_root_object_digest", "local_proof_session_digest"):
            item = value.get(key, "unknown")
            result[key] = item if item is None or (
                isinstance(item, str) and _CAPTURE_INPUT_ARBITRATION_OPAQUE.fullmatch(item)
            ) else "unknown"
        item = value.get("local_proof_object_bound", "unknown")
        result["local_proof_object_bound"] = item if item is None or type(item) is bool else "unknown"
    return result


def _sanitize_scan_join(value: Mapping[str, object]) -> Mapping[str, object] | None:
    if value.get("schema") != _CAPTURE_COMPLETION_SCAN_JOIN_SCHEMA:
        return None
    mode = value.get("local_scan_mode")
    result: dict[str, object] = {
        "schema": _CAPTURE_COMPLETION_SCAN_JOIN_SCHEMA,
        "local_scan_mode": mode if isinstance(mode, str) and mode in _CAPTURE_COMPLETION_SCAN_JOIN_MODES else "unknown",
    }
    for key in ("scan_source_root_object_digest", "accepted_root_object_digest"):
        item = value.get(key, "unknown")
        result[key] = item if item is None or (
            isinstance(item, str) and _CAPTURE_INPUT_ARBITRATION_OPAQUE.fullmatch(item)
        ) else "unknown"
    for key in (
        "source_pair_scanned", "source_pair_completed", "source_pair_unknown",
        "source_pair_targeted", "target_pair_covered",
    ):
        item = value.get(key, "unknown")
        result[key] = item if item is None or type(item) is bool else "unknown"
    outcome = value.get("root_scan_outcome")
    result["root_scan_outcome"] = outcome if isinstance(outcome, str) and outcome in {
        "complete", "incomplete", "missing", "unknown",
    } else "unknown"
    coverage = value.get("root_outcome_coverage")
    result["root_outcome_coverage"] = coverage if isinstance(coverage, str) and coverage in {
        "complete", "omitted", "unknown",
    } else "unknown"
    for key in ("root_final_complete", "root_staging_complete"):
        item = value.get(key)
        result[key] = item if item is None or type(item) is bool else "unknown"
    root_ref = value.get("selected_root_ref")
    result["selected_root_ref"] = root_ref if isinstance(root_ref, str) and \
        _CAPTURE_INPUT_ARBITRATION_OPAQUE.fullmatch(root_ref) else None
    for key in (
        "root_in_scan_result", "root_in_setter_input", "root_is_staging", "scan_started_at_known", "handoff_suppressed",
        "current_process_final_publication", "scan_final", "scan_failed",
        "scanned_pair", "completed_pair", "unknown_pair", "selected_root_omissions",
    ):
        item = value.get(key)
        result[key] = item if type(item) is bool else None
    active_digest = value.get("active_scan_digest")
    result["active_scan_digest"] = active_digest if isinstance(active_digest, str) and \
        _CAPTURE_SCAN_SESSION_DIGEST.fullmatch(active_digest) else None
    for key in ("scan_generation", "scan_started_at_ms"):
        result[key] = _queue_readiness_decimal(value.get(key))
    return result


def _sanitize_local_scan_tick(value: Mapping[str, object]) -> Mapping[str, object] | None:
    result: dict[str, object] = {}
    for key in ("present", "progress", "final", "failed", "full", "new_authority"):
        if key not in value:
            result[key] = "unknown"
        else:
            item = value[key]
            result[key] = item if item is None or type(item) is bool else "unknown"
    mode = value.get("mode")
    result["mode"] = mode if isinstance(mode, str) and mode in _CAPTURE_SCAN_TICK_MODES else "unknown"
    session = value.get("session_digest", "unknown")
    result["session_digest"] = (
        session if session is None or (
            isinstance(session, str) and _CAPTURE_SCAN_SESSION_DIGEST.fullmatch(session)
        ) else "unknown"
    )
    generation = value.get("generation", "unknown")
    result["generation"] = (
        generation if generation == "unknown" or generation is None or
        (type(generation) is int and 0 <= generation <= 2**63 - 1) else "unknown"
    )
    return result


def _sanitize_scan_lifecycle_event(value: Mapping[str, object]) -> Mapping[str, object] | None:
    message = value.get("message")
    if not isinstance(message, str) or message not in _CAPTURE_SCAN_LIFECYCLE_MESSAGES:
        return None
    result: dict[str, object] = {"message": message}
    side = value.get("scanner_side")
    result["scanner_side"] = side if isinstance(side, str) and side in {"local", "remote"} else "unknown"
    session = value.get("session_digest", "unknown")
    result["session_digest"] = (
        session if session is None or (
            isinstance(session, str) and _CAPTURE_SCAN_SESSION_DIGEST.fullmatch(session)
        ) else "unknown"
    )
    for key in _CAPTURE_SCAN_LIFECYCLE_COUNTERS:
        item = value.get(key, "unknown")
        result[key] = (
            item if item == "unknown" or item is None or
            (type(item) is int and 0 <= item <= 2**63 - 1) else "unknown"
        )
    for key in ("targeted", "final", "full", "progress", "failed", "handoff_root_present"):
        if key not in value:
            result[key] = "unknown"
        else:
            item = value[key]
            result[key] = item if item is None or type(item) is bool else "unknown"
    fence = value.get("fence")
    result["fence"] = fence if fence == "none" else "unknown"
    return result


def _sanitize_scan_failure_origin(value: Mapping[str, object]) -> dict[str, object]:
    failure_site = value.get("failure_site")
    failure_recoverable = value.get("failure_recoverable")
    failure_errno = value.get("failure_errno")
    failure_exception = value.get("failure_exception")
    result: dict[str, object] = {
        "failure_site": (
            failure_site if isinstance(failure_site, str) and failure_site in _CAPTURE_SCANNER_PROCESS_FAILURE_SITES
            else None
        ),
        "failure_recoverable": (
            failure_recoverable if failure_recoverable is None or type(failure_recoverable) is bool else None
        ),
        "failure_errno": (
            failure_errno if failure_errno is None or type(failure_errno) is int and 0 <= failure_errno <= 65535
            else None
        ),
        "failure_exception": (
            failure_exception if failure_exception is None or isinstance(failure_exception, str)
            and failure_exception in _CAPTURE_SCANNER_PROCESS_FAILURE_EXCEPTIONS else None
        ),
    }
    for field in ("failure_root_ref", "failure_pair_ref"):
        reference = value.get(field)
        result[field] = (
            reference if reference is None or isinstance(reference, str)
            and _CAPTURE_INPUT_ARBITRATION_OPAQUE.fullmatch(reference) else None
        )
    run_ref = value.get("failure_run_ref")
    result["failure_run_ref"] = (
        run_ref if run_ref is None or isinstance(run_ref, str) and _CAPTURE_SCAN_SESSION_DIGEST.fullmatch(run_ref)
        else None
    )
    return result


def _sanitize_scanner_process_event(value: Mapping[str, object]) -> Mapping[str, object] | None:
    message = value.get("message")
    if not isinstance(message, str) or message not in _CAPTURE_SCANNER_PROCESS_MESSAGES:
        return None

    def decimal(key: str) -> str | None:
        item = value.get(key)
        if item is None:
            return None
        if item == "unknown":
            return "unknown"
        return item if isinstance(item, str) and _CAPTURE_INPUT_ARBITRATION_DECIMAL_IDENTITY.fullmatch(item) \
            and int(item) <= 2**63 - 1 else "unknown"

    def pair_ref(item: object) -> bool:
        return item == "full" or isinstance(item, str) and _CAPTURE_INPUT_ARBITRATION_OPAQUE.fullmatch(item)

    def refs(key: str) -> list[str] | None:
        if key not in value or value.get(key) is None:
            return None
        raw = value.get(key)
        if not isinstance(raw, list) or len(raw) > _CAPTURE_SCANNER_PAIR_REF_LIMIT or not all(pair_ref(item) for item in raw):
            return None
        return list(raw)

    result: dict[str, object] = {
        "message": message,
        "side": value.get("side") if isinstance(value.get("side"), str) and
        value.get("side") in {"local", "remote", "unknown"} else "unknown",
        "run_digest": value.get("run_digest") if value.get("run_digest") == "unknown" or
        value.get("run_digest") is None or isinstance(value.get("run_digest"), str) and
        _CAPTURE_SCAN_SESSION_DIGEST.fullmatch(value.get("run_digest")) else "unknown",
        "scan_run_ref": value.get("scan_run_ref") if value.get("scan_run_ref") == "unknown" or
        value.get("scan_run_ref") is None or isinstance(value.get("scan_run_ref"), str) and
        _CAPTURE_SCAN_SESSION_DIGEST.fullmatch(value.get("scan_run_ref")) else "unknown",
        "generation": decimal("generation") if value.get("generation") is not None else value.get("generation"),
        "current_generation": decimal("current_generation"),
        "scanner_ref": value.get("scanner_ref") if pair_ref(value.get("scanner_ref")) else
        ("unknown" if value.get("scanner_ref") is not None else None),
        "request_ref": value.get("request_ref") if pair_ref(value.get("request_ref")) else
        ("unknown" if value.get("request_ref") is not None else None),
        "decision": value.get("decision") if isinstance(value.get("decision"), str) and
        value.get("decision") in _CAPTURE_SCANNER_PROCESS_DECISIONS else
        ("unknown" if value.get("decision") is not None else None),
        "utc": value.get("utc") if isinstance(value.get("utc"), str) and
        re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?\+00:00", value.get("utc")) else None,
        "monotonic_ms": decimal("monotonic_ms"),
    }
    for key in (
        "targeted", "final", "full", "progress", "failed",
        "require_successor", "queue_published",
    ):
        item = value.get(key)
        result[key] = item if item is None or item == "unknown" or type(item) is bool else "unknown"
    for prefix in ("requested", "scanned", "completed", "unknown"):
        result[prefix + "_refs"] = refs(prefix + "_refs")
        result[prefix + "_count"] = decimal(prefix + "_count")
        item = value.get(prefix + "_truncated")
        result[prefix + "_truncated"] = item if item is None or item == "unknown" or type(item) is bool else "unknown"
    if message == "scan_failed":
        result.update(_sanitize_scan_failure_origin(value))
    return result


def _sanitize_lifecycle_persist(value: Mapping[str, object]) -> Mapping[str, object] | None:
    event = value.get("event")
    if not isinstance(event, str) or event not in _CAPTURE_LIFECYCLE_PERSIST_MESSAGES:
        return None
    corr_ref = value.get("corr_ref")
    result: dict[str, object] = {
        "event": event,
        "corr_ref": corr_ref if isinstance(corr_ref, str) and _CAPTURE_INPUT_ARBITRATION_OPAQUE.fullmatch(corr_ref) else None,
    }
    if event == "persist_authority_before":
        result["fence"] = value.get("fence") if value.get("fence") == "none" else "unknown"
        state = value.get("pre_state")
        result["pre_state"] = state if isinstance(state, str) and state in _CAPTURE_LIFECYCLE_PERSIST_STATES else "unknown"
        for key in _CAPTURE_LIFECYCLE_PERSIST_BOOLEANS:
            item = value.get(key)
            result[key] = item if type(item) is bool else None
        return result
    if event == "persist_authority_after":
        result["fence"] = value.get("fence") if value.get("fence") == "none" else "unknown"
        state = value.get("state_category")
        result["state_category"] = state if isinstance(state, str) and state in _CAPTURE_LIFECYCLE_PERSIST_STATES else "unknown"
        return result

    candidate_state = value.get("candidate_state")
    selected_root_ref = value.get("selected_root_ref")
    result["selected_root_ref"] = selected_root_ref if isinstance(selected_root_ref, str) and \
        _CAPTURE_INPUT_ARBITRATION_OPAQUE.fullmatch(selected_root_ref) else None
    result["candidate_state"] = candidate_state if isinstance(candidate_state, str) and \
        candidate_state in _CAPTURE_LIFECYCLE_PERSIST_PUBLICATION_STATES else "unknown"
    if event == "model_live_publication":
        live_state = value.get("live_state")
        result["live_state"] = live_state if isinstance(live_state, str) and \
            live_state in _CAPTURE_LIFECYCLE_PERSIST_PUBLICATION_STATES else "unknown"
    for key in ("candidate_local_present", "candidate_complete_local_coverage", "current_process_final_publication"):
        result[key] = value.get(key) if type(value.get(key)) is bool else None
    result["candidate_local_size"] = _queue_readiness_decimal(value.get("candidate_local_size"))
    if event == "model_live_publication":
        for key in ("live_local_present", "live_complete_local_coverage"):
            result[key] = value.get(key) if type(value.get(key)) is bool else None
    for key, allowed in (
            ("build_kind", _CAPTURE_LIFECYCLE_PERSIST_BUILDS),
            ("adoption_kind", _CAPTURE_LIFECYCLE_PERSIST_ADOPTIONS)):
        item = value.get(key)
        result[key] = item if isinstance(item, str) and item in allowed else "unknown"
    for key in ("candidate_version", "live_version"):
        result[key] = _queue_readiness_decimal(value.get(key))

    flow = value.get("exact_local_flow_join")
    flow = flow if isinstance(flow, Mapping) else {}
    flow_input = flow.get("input")
    flow_basis = flow.get("basis")
    flow_bucket = flow.get("bucket")
    flow_authority_entry = flow.get("authority_entry")
    result["exact_local_flow_join"] = {
        "schema": _CAPTURE_LIFECYCLE_FLOW_SCHEMA
        if flow.get("schema") == _CAPTURE_LIFECYCLE_FLOW_SCHEMA else "unknown",
        "pre_poll_selected": flow.get("pre_poll_selected")
        if type(flow.get("pre_poll_selected")) is bool else None,
        "input": flow_input if isinstance(flow_input, str) and flow_input in _CAPTURE_LIFECYCLE_FLOW_INPUTS else "unknown",
        "basis": flow_basis if isinstance(flow_basis, str) and flow_basis in _CAPTURE_LIFECYCLE_FLOW_BASES else "unknown",
        "authority_entry": flow_authority_entry if isinstance(flow_authority_entry, str)
        and flow_authority_entry in _CAPTURE_LIFECYCLE_FLOW_AUTHORITY_ENTRIES else "unknown",
        "pair_complete": flow.get("pair_complete") if type(flow.get("pair_complete")) is bool else None,
        "pair_incomplete": flow.get("pair_incomplete") if type(flow.get("pair_incomplete")) is bool else None,
        "generation": _queue_readiness_decimal(flow.get("generation")),
        "bucket": flow_bucket if isinstance(flow_bucket, str) and flow_bucket in _CAPTURE_LIFECYCLE_FLOW_BUCKETS else "unknown",
    }
    if event == "model_live_publication":
        for key in ("scope_version", "local_size", "child_count"):
            result[key] = _queue_readiness_decimal(value.get(key))
    return result


def _sanitize_lftp_status_authority(value: object) -> Mapping[str, object] | None:
    if not isinstance(value, Mapping):
        return None
    if value.get("schema") == "lftp.status_poll.v1":
        result = {"schema": "lftp.status_poll.v1"}
        for key, allowed in (
            ("phase", {"submitted", "jobs_read", "prompt_ready", "prompt_timeout", "process_eof", "command_error", "backend_error", "terminal_backlog", "parse_started", "parse_complete", "parse_error", "health", "snapshot"}),
            ("input_phase", {"primary", "connection_grace", "timeout_tail"}),
            ("parser_outcome", _CAPTURE_LFTP_STATUS_PARSER_OUTCOMES),
            ("snapshot_disposition", {"accepted", "epoch_rejected"}),
            ("status_count_bucket", {"0", "1", "2-4", "5-16", "17-64", "65+"}),
        ):
            item = value.get(key)
            result[key] = item if isinstance(item, str) and item in allowed else None if key == "snapshot_disposition" else "unknown"
        result["healthy"] = value.get("healthy") if type(value.get("healthy")) is bool else None
        for key, allowed in (
            ("failure_reason", {"none", "timeout", "eof", "command_error", "parser_error", "terminal_backlog", "unhealthy_snapshot", "unknown"}),
            ("prompt_outcome", {"not_attempted", "ready", "empty", "timeout", "eof", "error", "unknown"}),
            ("error_class", {"none", "timeout", "eof", "command_error", "parser_error", "terminal_backlog", "unhealthy_snapshot", "unknown"}),
        ):
            item = value.get(key)
            result[key] = item if isinstance(item, str) and item in allowed else "unknown"
        byte_buckets = {"0", "1-127", "128-511", "512-2047", "2048-8191", "8192-32767", "32768+", "unknown"}
        count_buckets = {"0", "1", "2-4", "5-16", "17-64", "65-256", "257+", "unknown"}
        for key, allowed in (
            ("read_buffer_byte_length_bucket", byte_buckets), ("raw_before_byte_length_bucket", byte_buckets),
            ("raw_before_line_count_bucket", count_buckets), ("retained_byte_length_bucket", byte_buckets),
            ("retained_line_count_bucket", count_buckets), ("normalized_byte_length_bucket", byte_buckets),
            ("normalized_line_count_bucket", count_buckets),
        ):
            item = value.get(key)
            result[key] = item if isinstance(item, str) and item in allowed else "unknown"
        correlation = value.get("poll_correlation")
        if isinstance(correlation, str) and re.fullmatch(r"lftp-poll:[0-9a-f]{16}", correlation):
            result["poll_correlation"] = correlation
        for key in ("monotonic_time_ns", "wall_time_ns"):
            item = value.get(key)
            result[key] = item if isinstance(item, str) and re.fullmatch(r"(?:0|[1-9][0-9]{0,18})", item) and int(item) <= 2**63 - 1 else None
        raw_metrics = value.get("post_send_metrics")
        raw_metrics = raw_metrics if isinstance(raw_metrics, Mapping) else {}
        metrics = {}
        for key in ("post_send_zero_timeout_expect_iterations", "post_send_productive_count",
                    "post_send_no_progress_count", "post_send_unknown_count", "post_send_sleep_requested_ns",
                    "post_send_sleep_actual_ns", "post_send_loop_elapsed_ns"):
            item = raw_metrics.get(key)
            metrics[key] = item if isinstance(item, str) and re.fullmatch(r"(?:0|[1-9][0-9]{0,9})", item) and int(item) <= 2_147_483_647 else None
        progress = raw_metrics.get("post_send_buffer_progress")
        metrics["post_send_buffer_progress"] = progress if isinstance(progress, str) and progress in {"progress", "no_progress", "unknown"} else "unknown"
        result["post_send_metrics"] = metrics
        return result
    result: dict[str, object] = {
        "schema": _CAPTURE_LFTP_STATUS_AUTHORITY_SCHEMA
        if value.get("schema") == _CAPTURE_LFTP_STATUS_AUTHORITY_SCHEMA else "unknown",
    }
    for key, allowed in (
        ("phase", {"status_inlet", "unknown"}),
        ("outcome", _CAPTURE_LFTP_STATUS_OUTCOMES),
        ("parser_outcome", _CAPTURE_LFTP_STATUS_PARSER_OUTCOMES),
        ("source", _CAPTURE_LFTP_STATUS_SOURCES),
        ("failure_reason", _CAPTURE_LFTP_STATUS_FAILURES),
    ):
        item = value.get(key)
        result[key] = item if item is None or (isinstance(item, str) and item in allowed) else "unknown"
    future_state = value.get("status_future_state")
    result["status_future_state"] = (
        future_state if isinstance(future_state, str) and future_state in _CAPTURE_LFTP_STATUS_FUTURE_STATES else
        ("unknown" if future_state is not None else None)
    )
    for key in ("fresh", "healthy", "cache_present", "retry_active", "idle_authoritative", "poll_due"):
        item = value.get(key)
        result[key] = item if item is None or type(item) is bool else None
    for key in (
        "status_count", "active_count", "raw_status_count", "filtered_status_count",
        "queue_dispatch_pending_count", "lftp_queue_operation_pending_count", "lftp_queue_operation_done_count",
    ):
        item = value.get(key)
        result[key] = item if item is None or (type(item) is int and 0 <= item <= _CAPTURE_LFTP_STATUS_COUNT_MAX) else None
    return result


def _sanitize_lftp_status_membership(value: object) -> Mapping[str, object] | None:
    if not isinstance(value, Mapping):
        return None
    result: dict[str, object] = {
        "schema": _CAPTURE_LFTP_STATUS_MEMBERSHIP_SCHEMA
        if value.get("schema") == _CAPTURE_LFTP_STATUS_MEMBERSHIP_SCHEMA else "unknown",
    }
    for key, allowed in (("phase", {"status_membership", "unknown"}), ("source", _CAPTURE_LFTP_STATUS_SOURCES)):
        item = value.get(key)
        result[key] = item if item is None or (isinstance(item, str) and item in allowed) else "unknown"
    for key in ("fresh", "healthy", "idle_authoritative", "raw_status_count_overflow", "filtered_status_count_overflow"):
        item = value.get(key)
        result[key] = item if item is None or type(item) is bool else None
    for key in ("chunk_index", "chunk_count", "transition_count", "raw_status_count", "filtered_status_count"):
        item = value.get(key)
        result[key] = item if item is None or (type(item) is int and 0 <= item <= _CAPTURE_LFTP_STATUS_MEMBERSHIP_COUNT_MAX) else None
    digest = value.get("transition_set_digest")
    result["transition_set_digest"] = (
        digest if isinstance(digest, str) and re.fullmatch(r"[0-9a-f]{16}", digest) else "unknown"
    )
    return result


def _queue_readiness_decimal(value: object) -> str | None:
    if not isinstance(value, str) or not _CAPTURE_CONFIRMED_DELETE_DECIMAL.fullmatch(value):
        return None
    return value if int(value) <= _CAPTURE_SCAN_GENERATION_MAX else None


def _queue_readiness_nested_diagnostic(value: object, fields: tuple[object, object, object]) -> dict[str, object]:
    source = value if isinstance(value, Mapping) else {}
    enum_fields, boolean_fields, integer_fields = fields
    result: dict[str, object] = {}
    for key, allowed in enum_fields.items():
        item = source.get(key)
        result[key] = item if isinstance(item, str) and item in allowed else "unknown"
    for key in boolean_fields:
        item = source.get(key)
        result[key] = item if type(item) is bool else None
    for key in integer_fields:
        result[key] = _queue_readiness_decimal(source.get(key))
    return result


def _queue_root_proof_gate_facts(value: object) -> dict[str, object]:
    source = value if isinstance(value, Mapping) else {}
    gate = source.get("gate")
    result: dict[str, object] = {
        "gate": gate if isinstance(gate, str) and gate in _CAPTURE_ROOT_PROOF_GATES else "unknown",
    }
    for key in _CAPTURE_ROOT_PROOF_GATE_BOOLEANS:
        item = source.get(key)
        result[key] = item if type(item) is bool else None
    for key in _CAPTURE_ROOT_PROOF_GATE_GENERATIONS:
        result[key] = _queue_readiness_decimal(source.get(key))
    return result


def _sanitize_active_owner_progress(details: object, *, include_counters: bool) -> dict[str, object] | None:
    if not isinstance(details, Mapping) or details.get("schema") != "active_progress_owner.v1":
        return None
    identity = details.get("owner_digest")
    status, published = details.get("status"), details.get("publication")
    if not isinstance(identity, str) or not re.fullmatch(r"[0-9a-f]{16}", identity) or \
            not isinstance(status, Mapping) or not isinstance(published, Mapping):
        return None

    def enum(fields, name, allowed):
        value = fields.get(name)
        return value if isinstance(value, str) and value in allowed else None

    def decimal(fields, name):
        value = fields.get(name)
        if type(value) is int:
            value = str(value)
        return value if isinstance(value, str) and re.fullmatch(r"(?:0|[1-9][0-9]{0,18})", value) and int(value) < 2**63 else None

    def counter(fields, name):
        value = fields.get(name)
        return value if isinstance(value, str) and re.fullmatch(r"(?:0|[1-9][0-9]{0,18})", value) and int(value) < 2**63 else None

    def boolean(fields, name):
        value = fields.get(name)
        return value if type(value) is bool else None

    def correlation(fields, name, pattern):
        value = fields.get(name)
        return value if isinstance(value, str) and re.fullmatch(pattern, value) else None

    records = {"running", "queued", "not_observed", "absent_in_census", "duplicate", "unknown"}
    relations = {"advance", "regress", "same", "unknown"}
    status_facts = {name: decimal(status, name) for name in (
        "epoch", "monotonic_ms", "input_age_ms", "owners_omitted", "retiring_omitted", "status_rows_omitted",
    )}
    status_facts.update({name: boolean(status, name) for name in ("fresh", "healthy", "has_counter")})
    status_facts.update({name: correlation(status, name, r"lftp-poll:[0-9a-f]{16}")
                         for name in ("poll", "input_poll", "inflight_poll")})
    status_facts.update({name: enum(status, name, records) for name in ("polled_record", "intake_record", "filtered_record")})
    status_facts["source"] = enum(status, "source", _CAPTURE_PROGRESS_LINEAGE_SOURCES)
    status_facts["poll_census"] = enum(status, "poll_census", {"complete", "incomplete", "unavailable"})
    status_facts["input_age_band"] = enum(status, "input_age_band", {"unknown", "recent", "over_5s", "over_30s"})
    status_facts["counter_delta"] = enum(status, "counter_delta", relations)

    publication_facts = {name: decimal(published, name) for name in (
        "monotonic_ms", "model_before", "model_version", "scope_version",
    )}
    publication_facts.update({name: boolean(published, name) for name in ("has_counter", "move_pending", "job_match")})
    publication_facts["state"] = enum(published, "state", {"default", "downloading", "queued", "downloaded",
        "deleted", "extracting", "extracted", "validating", "validated", "corrupt", "move_failed"})
    publication_facts["binding"] = enum(published, "binding", {"intake", "polled_only", "prior_only", "unknown"})
    publication_facts["counter_delta"] = enum(published, "counter_delta", relations)
    publication_facts["outcome"] = enum(published, "outcome", {"observed", "unavailable", "epoch_changed", "missing", "update_failed"})
    if include_counters:
        status_facts.update({name: counter(status, name) for name in ("polled_bytes", "intake_bytes", "filtered_bytes")})
        publication_facts["bytes"] = counter(published, "bytes")

    return {"schema": "active_progress_owner.v1", "owner_digest": identity,
             "collector_version": decimal(details, "collector_version"),
             "process_ref": correlation(details, "process_ref", r"[0-9a-f]{16}"),
             "job": correlation(details, "job", r"[0-9a-f]{16}"),
             "owner": enum(details, "owner", {"owner_active", "awaiting_terminal", "terminal", "retention_expired", "unconfirmed"}),
             "producer_rejected": decimal(details, "producer_rejected"),
             "status": status_facts, "publication": publication_facts}


def _sanitize_numeric_progress(value: object) -> Optional[dict[str, object]]:
    if not isinstance(value, Mapping) or value.get("schema") != "model_numeric_progress.v1":
        return None
    phase = value.get("phase")
    if phase not in {"status", "builder", "builder_leaf", "publication", "json", "sse", "active_scan"}:
        return None
    raw_values = value.get("values")
    raw_values = raw_values if isinstance(raw_values, Mapping) else {}
    def decimal(item: object) -> Optional[str]:
        return item if isinstance(item, str) and len(item) <= 19 and \
            re.fullmatch(r"(?:0|[1-9][0-9]{0,18})", item) and int(item) <= 2**63 - 1 else None
    result: dict[str, object] = {
        "schema": "model_numeric_progress.v1", "phase": phase,
        "values": {key: decimal(raw_values.get(key)) for key in (
            "status_bytes", "status_total", "selected_bytes", "local_bytes", "remote_bytes",
            "ancestor_bytes", "serialized_bytes", "serialized_total", "epoch", "model_version",
            "live_root_bytes", "live_descendant_bytes", "nonlive_descendant_bytes", "blocked_descendant_bytes",
            "status_age_ms", "input_epoch", "active_bytes", "active_generation", "active_produced_ms", "active_admitted_ms",
        )},
    }
    for key, pattern in (("job_digest", r"[0-9a-f]{16}"), ("poll_correlation", r"lftp-poll:[0-9a-f]{16}"), ("input_correlation", r"lftp-poll:[0-9a-f]{16}")):
        item = value.get(key)
        result[key] = item if isinstance(item, str) and re.fullmatch(pattern, item) else None
    for key in ("observed_ms", "monotonic_ms", "sequence"):
        item = value.get(key)
        result[key] = item if type(item) is int and 0 <= item <= 2**63 - 1 else None
    for key in ("status_fresh", "status_healthy", "live_credit", "overlay_deferred", "builder_cache_present", "active_adopted"):
        item = value.get(key)
        result[key] = item if type(item) is bool else None
    shape, source = value.get("record_shape"), value.get("status_source")
    result["record_shape"] = shape if shape in ("at", "got", "none") else "none"
    result["status_source"] = source if source in (
        "fresh_healthy", "fresh_unhealthy", "cached_inflight", "inflight_empty", "cached_retry", "retry_empty",
        "cached_error", "error_empty", "cached_unhealthy", "unhealthy_empty", "cached_idle", "unknown",
    ) else "unknown"
    return result


def _sanitize_capture_projection(value: object) -> Mapping[str, object]:
    if not isinstance(value, Mapping):
        return {"kind": "unknown"}
    result: dict[str, object] = {}
    numeric = _sanitize_numeric_progress(value.get("numeric_progress"))
    if numeric is not None:
        result["numeric_progress"] = numeric
    for key, allowed in (
        ("kind", _CAPTURE_KINDS), ("source", _CAPTURE_SOURCES), ("category", _CAPTURE_CATEGORIES),
        ("event_type", _CAPTURE_EVENTS), ("stage", _CAPTURE_STAGES), ("level", _CAPTURE_LEVELS),
    ):
        item = value.get(key)
        result[key] = item if isinstance(item, str) and item in allowed else "unknown"
    ingress = value.get("queue_ingress")
    if result["source"] == "controller" and result["category"] == "queue.admission" and \
            result["stage"] == "queue_ingress" and result["event_type"] == "diagnostic" and \
            result["level"] == "info" and isinstance(ingress, Mapping) and \
            ingress.get("schema") == "queue_ingress.v1":
        phase = ingress.get("phase")
        timestamp = ingress.get("monotonic_ns")
        if isinstance(phase, str) and phase in {"handler_enter", "queue_put", "before_wait", "dequeued", "callback", "wait_return"} and \
                isinstance(timestamp, str) and len(timestamp) <= 19 and \
                re.fullmatch(r"(?:0|[1-9][0-9]{0,18})", timestamp) and int(timestamp) <= 2**63 - 1:
            safe_ingress = {
                "schema": "queue_ingress.v1", "phase": phase, "monotonic_ns": timestamp,
            }
            outcome = ingress.get("outcome")
            if phase in {"callback", "wait_return"}:
                allowed = {"success", "failure"} if phase == "callback" else {"success", "failure", "timeout", "unknown"}
                if isinstance(outcome, str) and outcome in allowed:
                    safe_ingress["outcome"] = outcome
                    result["queue_ingress"] = safe_ingress
            else:
                result["queue_ingress"] = safe_ingress
    numbers = value.get("numbers")
    if isinstance(numbers, Mapping):
        bounded: dict[str, int | float] = {}
        for key in _CAPTURE_NUMBER_KEYS:
            item = numbers.get(key)
            if isinstance(item, bool) or not isinstance(item, (int, float)):
                continue
            if isinstance(item, float) and (not math.isfinite(item) or abs(item) > 2 ** 63 - 1):
                continue
            if abs(item) <= 2 ** 63 - 1:
                bounded[key] = item
        inherited_count = numbers.get("inherited_remote_queued_child_count")
        if result["source"] == "model_builder" and result["category"] == "model.lifecycle" and \
                result["stage"] == "model_arbitration" and result["event_type"] == "diagnostic" and \
                result["level"] == "info" and type(inherited_count) is int and 0 <= inherited_count <= 2**31 - 1:
            bounded["inherited_remote_queued_child_count"] = inherited_count
        if bounded:
            result["numbers"] = bounded
    admission_timing = value.get("command_admission_timing")
    if isinstance(admission_timing, Mapping):
        schema_known = admission_timing.get("schema") == _CAPTURE_COMMAND_ADMISSION_TIMING_SCHEMA
        correlation = admission_timing.get("correlation")
        safe_timing: dict[str, object] = {
            "schema": _CAPTURE_COMMAND_ADMISSION_TIMING_SCHEMA if schema_known else "unknown",
            "correlation": (
                correlation if isinstance(correlation, str) and len(correlation) == 16
                and re.fullmatch(r"[0-9a-f]{16}", correlation)
                else "unknown"
            ),
        }
        for key in _CAPTURE_COMMAND_ADMISSION_TIMING_FIELDS:
            item = admission_timing.get(key)
            safe_timing[key] = (
                item
                if schema_known and isinstance(item, str)
                and len(item) <= 19
                and re.fullmatch(r"(?:0|[1-9][0-9]{0,18})", item)
                and int(item) <= 2**63 - 1
                else None
            )
        result["command_admission_timing"] = safe_timing
    for key in ("flow_hash", "corr_hash", "file_hash", "pair_hash"):
        item = value.get(key)
        if isinstance(item, str) and len(item) == 16 and all(char in "0123456789abcdef" for char in item):
            result[key] = item
    for key in ("delete_local_planned_location_count", "delete_local_removed_location_count"):
        if key not in value:
            continue
        item = value[key]
        if item is None or (type(item) is int and 0 <= item <= 2):
            result[key] = item
    item = value.get("delete_local_result_known")
    if type(item) is bool:
        result["delete_local_result_known"] = item
    item = value.get("delete_local_partial_failure")
    if item is None or type(item) is bool:
        if "delete_local_partial_failure" in value:
            result["delete_local_partial_failure"] = item
    boundary = value.get("automatic_move_copy_boundary")
    if isinstance(boundary, Mapping):
        phase = boundary.get("phase")
        decision = boundary.get("decision")
        allowed_decisions = _CAPTURE_AUTOMATIC_MOVE_PHASE_DECISIONS.get(phase) if isinstance(phase, str) else None
        if boundary.get("schema") == "automatic_move_copy_boundary.v1" and allowed_decisions is not None and isinstance(decision, str) and decision in allowed_decisions:
            safe_boundary: dict[str, object] = {
                "schema": "automatic_move_copy_boundary.v1", "phase": phase, "decision": decision,
            }
            reason = boundary.get("reason")
            if isinstance(reason, str) and reason in _CAPTURE_AUTOMATIC_MOVE_REASONS:
                safe_boundary["reason"] = reason
            dimensions = boundary.get("changed_dimensions")
            if reason == "stale_authority" and isinstance(dimensions, list):
                bounded: list[str] = []
                for dimension in dimensions:
                    if isinstance(dimension, str) and dimension in _CAPTURE_AUTOMATIC_MOVE_DIMENSIONS and dimension not in bounded:
                        bounded.append(dimension)
                        if len(bounded) >= _CAPTURE_AUTOMATIC_MOVE_DIMENSIONS_MAX:
                            break
                safe_boundary["changed_dimensions"] = bounded
            result["automatic_move_copy_boundary"] = safe_boundary
    lifecycle = value.get("lifecycle")
    if isinstance(lifecycle, Mapping):
        safe: dict[str, object] = {"schema": "queue.lifecycle.v1"} if lifecycle.get("schema") == "queue.lifecycle.v1" else {}
        for key, allowed in (("event", _CAPTURE_LIFECYCLE_EVENTS), ("phase", _CAPTURE_LIFECYCLE_PHASES), ("boundary", _CAPTURE_LIFECYCLE_BOUNDARIES), ("outcome", _CAPTURE_LIFECYCLE_OUTCOMES), ("error_class", _CAPTURE_LIFECYCLE_ERRORS)):
            item = lifecycle.get(key)
            safe[key] = item if isinstance(item, str) and item in allowed else "unknown"
        for key, allowed in _CAPTURE_LIFECYCLE_ENUMS.items():
            item = lifecycle.get(key)
            if isinstance(item, str) and item in allowed:
                safe[key] = item
        for key in _CAPTURE_LIFECYCLE_BOOLS:
            item = lifecycle.get(key)
            if type(item) is bool:
                safe[key] = item
        if safe.get("event") == "status_membership":
            job_type = lifecycle.get("job_type")
            if isinstance(job_type, str) and job_type in _CAPTURE_LIFECYCLE_JOB_TYPES:
                safe["job_type"] = job_type
            for key, pattern in (
                ("job_correlation", _CAPTURE_LIFECYCLE_JOB_CORRELATION),
                ("poll_correlation", _CAPTURE_LIFECYCLE_POLL_CORRELATION),
            ):
                item = lifecycle.get(key)
                if isinstance(item, str) and pattern.fullmatch(item):
                    safe[key] = item
        result["lifecycle"] = safe
    lftp_status_authority = _sanitize_lftp_status_authority(value.get("lftp_status_authority"))
    if lftp_status_authority is not None:
        result["lftp_status_authority"] = lftp_status_authority
    lftp_status_membership = _sanitize_lftp_status_membership(value.get("lftp_status_membership"))
    if lftp_status_membership is not None:
        result["lftp_status_membership"] = lftp_status_membership
    gate = value.get("completion_gate")
    if isinstance(gate, Mapping):
        safe_gate: dict[str, object] = {"boundary": "completion_gate"}
        for key, allowed in (("decision", _CAPTURE_GATE_DECISIONS), ("reason", _CAPTURE_GATE_REASONS), ("terminal_outcome", _CAPTURE_GATE_OUTCOMES)):
            item = gate.get(key)
            if isinstance(item, str) and item in allowed:
                safe_gate[key] = item
        if isinstance(gate.get("pending_transition"), str) and gate["pending_transition"] in {"registered", "cleared", "retained"}:
            safe_gate["pending_transition"] = gate["pending_transition"]
        for key in {"poll_eligible", "poll_fresh", "poll_healthy", "previous_active", "current_active", "marker_observed", "local_scan_forced", "explicit_stop", "build_ran", "candidate_present", "live_present", "local_size_present", "remote_size_present", "complete_local_coverage", "exact_final_file_proof", "model_diff_present", "completion_proved"}:
            if type(gate.get(key)) is bool:
                safe_gate[key] = gate[key]
        pair_ref = gate.get("scan_pair_ref")
        if pair_ref is not None:
            safe_gate["scan_pair_ref"] = pair_ref if pair_ref == "full" or isinstance(pair_ref, str) and \
                _CAPTURE_INPUT_ARBITRATION_OPAQUE.fullmatch(pair_ref) else "unknown"
        message = gate.get("message")
        if message == "staging_collision_admission":
            collision_schema_known = gate.get("schema") == _CAPTURE_STAGING_COLLISION_ADMISSION_SCHEMA
            safe_gate["message"] = message
            safe_gate["schema"] = _CAPTURE_STAGING_COLLISION_ADMISSION_SCHEMA if collision_schema_known else "unknown"
            for key, allowed in (
                ("site", _CAPTURE_STAGING_COLLISION_ADMISSION_SITES),
                ("disposition", _CAPTURE_STAGING_COLLISION_ADMISSION_DISPOSITIONS),
                ("status_source", _CAPTURE_PROGRESS_LINEAGE_SOURCES | {"unknown"}),
            ):
                item = gate.get(key)
                safe_gate[key] = item if collision_schema_known and isinstance(item, str) and item in allowed else "unknown"
            for key in (
                "status_healthy", "status_fresh", "local_reconciled", "remote_reconciled",
                "candidate_member", "lifecycle_allowed", "terminalizable_member", "live_owner",
                "explicit_stop", "comparison_active", "max_failures",
            ):
                item = gate.get(key)
                safe_gate[key] = item if collision_schema_known and type(item) is bool else None
        elif isinstance(message, str) and message in {
            _CAPTURE_CONFIRMED_LOCAL_DELETE_MESSAGE, _CAPTURE_CONFIRMED_DELETE_FENCE_MESSAGE,
        }:
            confirmed_delete = message == _CAPTURE_CONFIRMED_LOCAL_DELETE_MESSAGE
            schema = _CAPTURE_CONFIRMED_LOCAL_DELETE_SCHEMA if confirmed_delete else _CAPTURE_CONFIRMED_DELETE_FENCE_SCHEMA
            safe_gate["message"] = message
            schema_known = gate.get("schema") == schema
            safe_gate["schema"] = schema if schema_known else "unknown"
            if confirmed_delete:
                for key in ("delete_confirmed", "fence_result", "local_scan_binding_known", "local_generation_known"):
                    item = gate.get(key)
                    safe_gate[key] = item if schema_known and type(item) is bool else None
                scope = gate.get("target_scope")
                safe_gate["target_scope"] = (
                    scope if schema_known and isinstance(scope, str) and scope in _CAPTURE_CONFIRMED_DELETE_TARGET_SCOPES
                    else ("unknown" if scope is not None or not schema_known else None)
                )
                generation = gate.get("local_generation")
                safe_gate["local_generation"] = (
                    generation if schema_known and isinstance(generation, str)
                    and _CAPTURE_CONFIRMED_DELETE_DECIMAL.fullmatch(generation)
                    and int(generation) <= 2**63 - 1
                    else (None if generation is None else "unknown")
                )
            else:
                decision = gate.get("decision")
                safe_gate["decision"] = (
                    decision if schema_known and isinstance(decision, str) and decision in _CAPTURE_CONFIRMED_DELETE_FENCE_DECISIONS
                    else ("unknown" if decision is not None or not schema_known else None)
                )
                basis = gate.get("release_basis")
                safe_gate["release_basis"] = (
                    basis if schema_known and isinstance(basis, str) and basis in _CAPTURE_CONFIRMED_DELETE_RELEASE_BASES
                    else ("unknown" if basis is not None or not schema_known else None)
                )
                for key in (
                    "captured_generation_known", "event_generation_known", "local_scan_binding_known",
                    "scan_started_at_known", "root_present", "root_final_complete", "root_staging_complete", "root_is_dir",
                ):
                    item = gate.get(key)
                    safe_gate[key] = item if schema_known and type(item) is bool else None
                for key in ("captured_generation", "event_generation", "scan_started_at_ms", "root_size"):
                    item = gate.get(key)
                    safe_gate[key] = (
                        item if schema_known and isinstance(item, str)
                        and _CAPTURE_CONFIRMED_DELETE_DECIMAL.fullmatch(item)
                        and int(item) <= 2**63 - 1
                        else (None if item is None else "unknown")
                    )
        elif message == _CAPTURE_MOVE_ROOT_LIFECYCLE_MESSAGE:
            safe_gate["message"] = _CAPTURE_MOVE_ROOT_LIFECYCLE_MESSAGE
            schema_known = gate.get("schema") == _CAPTURE_MOVE_ROOT_LIFECYCLE_SCHEMA
            safe_gate["schema"] = _CAPTURE_MOVE_ROOT_LIFECYCLE_SCHEMA if schema_known else "unknown"
            phase = gate.get("phase")
            safe_gate["phase"] = (
                phase if schema_known and isinstance(phase, str) and phase in _CAPTURE_MOVE_ROOT_LIFECYCLE_PHASES
                else "unknown"
            )
            reason = gate.get("protection_reason")
            safe_gate["protection_reason"] = reason if isinstance(reason, str) and reason in _CAPTURE_MOVE_ROOT_LIFECYCLE_REASONS else None
            for key in (
                "completion_known", "scan_started_after_completion", "root_present",
                "root_final_complete", "root_staging_complete", "root_protected",
            ):
                item = gate.get(key)
                safe_gate[key] = item if schema_known and type(item) is bool else None
            for key in ("captured_generation", "event_generation"):
                item = gate.get(key)
                safe_gate[key] = (
                    item if schema_known and isinstance(item, str)
                    and _CAPTURE_CONFIRMED_DELETE_DECIMAL.fullmatch(item)
                    and int(item) <= 2**63 - 1
                    else (None if item is None else "unknown")
                )
        elif isinstance(message, str) and message in _CAPTURE_PENDING_MOVE_MESSAGES:
            safe_gate["message"] = message
            schema = gate.get("schema")
            safe_gate["schema"] = schema if schema == "pending_completion_move_decision.v1" else "unknown"
            for key, allowed in (
                ("phase", _CAPTURE_PENDING_MOVE_PHASES),
                ("decision", _CAPTURE_GATE_DECISIONS),
                ("reason", _CAPTURE_GATE_REASONS),
                ("proof_source", _CAPTURE_PENDING_MOVE_PROOF_SOURCES),
                ("move_result", _CAPTURE_PENDING_MOVE_RESULTS),
            ):
                item = gate.get(key, "unknown")
                safe_gate[key] = item if item is None or (isinstance(item, str) and item in allowed) else "unknown"
        elif isinstance(message, str) and message in _CAPTURE_GATE_DECISION_MESSAGES:
            safe_gate["message"] = message
            physical_proof = gate.get("physical_proof", "unknown")
            safe_gate["physical_proof"] = (
                physical_proof if physical_proof is None or (isinstance(physical_proof, str) and physical_proof in {"proven", "missing", "unknown"})
                else "unknown"
            )
            exact_final = gate.get("exact_final_file_proof")
            safe_gate["exact_final_file_proof"] = exact_final if type(exact_final) is bool else None
        elif message == _CAPTURE_PENDING_COMPLETION_AUTHORITY_WAKE_MESSAGE:
            safe_gate["message"] = message
            safe_gate["schema"] = (
                "pending_completion_authority_wake.v1"
                if gate.get("schema") == "pending_completion_authority_wake.v1" else "unknown"
            )
            proof = gate.get("local_root_proof")
            proof = proof if isinstance(proof, Mapping) else {}
            shape = proof.get("shape")
            relation = proof.get("start_relation")
            safe_gate["local_root_proof"] = {
                "shape": shape if isinstance(shape, str) and shape in {"directory_root", "non_directory", "unknown"} else "unknown",
                "inputs_known": proof.get("inputs_known") if type(proof.get("inputs_known")) is bool else None,
                "checker_available": proof.get("checker_available") if type(proof.get("checker_available")) is bool else None,
                "result": proof.get("result") if type(proof.get("result")) is bool else None,
                "start_relation": relation if isinstance(relation, str) and relation in {"before", "after", "unknown"} else "unknown",
                "entry": proof.get("entry") if isinstance(proof.get("entry"), str) and proof.get("entry") in _CAPTURE_LOCAL_ROOT_PROOF_ENTRIES else "unknown",
                "run": proof.get("run") if isinstance(proof.get("run"), str) and proof.get("run") in _CAPTURE_LOCAL_ROOT_PROOF_RELATIONS else "unknown",
                "generation": proof.get("generation") if isinstance(proof.get("generation"), str) and proof.get("generation") in _CAPTURE_LOCAL_ROOT_PROOF_RELATIONS else "unknown",
                "builder": proof.get("builder") if isinstance(proof.get("builder"), str) and proof.get("builder") in _CAPTURE_LOCAL_ROOT_PROOF_RELATIONS else "unknown",
                "expected": proof.get("expected") if isinstance(proof.get("expected"), str) and proof.get("expected") in _CAPTURE_LOCAL_ROOT_PROOF_EXPECTED else "unknown",
            }
            if "local_scan_alignment" in gate:
                authority = gate.get("local_scan_alignment")
                authority = authority if isinstance(authority, Mapping) else {}

                def authority_decimal(key: str) -> str | None:
                    value = authority.get(key)
                    return value if isinstance(value, str) and len(value) <= 19 and \
                        _CAPTURE_CONFIRMED_DELETE_DECIMAL.fullmatch(value) and int(value) <= 2**63 - 1 else None

                def authority_bool(key: str) -> bool | None:
                    value = authority.get(key)
                    return value if type(value) is bool else None

                floor_relation = authority.get("root_vs_work_floor")
                retired_relation = authority.get("root_start_vs_retired")
                safe_gate["local_scan_alignment"] = {
                    "process_generation": authority_decimal("process_generation"),
                    "effective_work_floor": authority_decimal("effective_work_floor"),
                    "builder_proof_generation": authority_decimal("builder_proof_generation"),
                    "accumulator_root_generation": authority_decimal("accumulator_root_generation"),
                    "accumulator_root_present": authority_bool("accumulator_root_present"),
                    "root_run_matches_process": authority_bool("root_run_matches_process"),
                    "builder_source_matches_accumulator": authority_bool("builder_source_matches_accumulator"),
                    "root_start_known": authority_bool("root_start_known"),
                    "publication_retired_known": authority_bool("publication_retired_known"),
                    "root_vs_work_floor": floor_relation
                    if isinstance(floor_relation, str) and floor_relation in {"at_or_above", "below", "unknown"}
                    else "unknown",
                    "root_start_vs_retired": retired_relation
                    if isinstance(retired_relation, str) and retired_relation in {"before", "equal", "after", "unknown"}
                    else "unknown",
                    "request_baseline_known": None,
                    "root_start_vs_request": "unknown",
                }
        result["completion_gate"] = safe_gate
    proof_transition = value.get("local_root_proof_transition")
    if isinstance(proof_transition, Mapping):
        safe_transition: dict[str, object] = {
            "schema": _CAPTURE_LOCAL_ROOT_PROOF_TRANSITION_SCHEMA
            if proof_transition.get("schema") == _CAPTURE_LOCAL_ROOT_PROOF_TRANSITION_SCHEMA else "unknown",
            "root_corr": proof_transition.get("root_corr") if isinstance(proof_transition.get("root_corr"), str)
            and re.fullmatch(r"completion:[0-9a-f]{16}", proof_transition["root_corr"]) else None,
        }
        for key, allowed in (
            ("writer", _CAPTURE_LOCAL_ROOT_PROOF_TRANSITION_WRITERS),
            ("route", _CAPTURE_LOCAL_ROOT_PROOF_TRANSITION_ROUTES),
            ("transition", _CAPTURE_LOCAL_ROOT_PROOF_TRANSITION_STATES),
            ("before_proof", _CAPTURE_LOCAL_ROOT_PROOF_TRANSITION_ENTRIES),
            ("after_proof", _CAPTURE_LOCAL_ROOT_PROOF_TRANSITION_ENTRIES),
            ("before_source", _CAPTURE_LOCAL_ROOT_PROOF_TRANSITION_RELATIONS),
            ("after_source", _CAPTURE_LOCAL_ROOT_PROOF_TRANSITION_RELATIONS),
            ("before_expected", _CAPTURE_LOCAL_ROOT_PROOF_TRANSITION_RELATIONS),
            ("after_expected", _CAPTURE_LOCAL_ROOT_PROOF_TRANSITION_RELATIONS),
            ("coverage", {"complete", "partial", "omitted", "unknown"}),
            ("input_presence", {"present", "absent", "invalid", "not_applicable", "unknown"}),
            ("outcome", {"completed", "failed", "unknown"}),
        ):
            item = proof_transition.get(key)
            safe_transition[key] = item if isinstance(item, str) and item in allowed else "unknown"
        for key in ("selected_count", "omitted_count", "target_index"):
            item = proof_transition.get(key)
            maximum = _CAPTURE_LOCAL_ROOT_PROOF_TRANSITION_MAX_TARGETS - 1 if key == "target_index" else 2 ** 31 - 1
            safe_transition[key] = item if type(item) is int and 0 <= item <= maximum else None
        result["local_root_proof_transition"] = safe_transition
    final_move = value.get("final_move_publication")
    if isinstance(final_move, Mapping):
        message = final_move.get("message")
        if isinstance(message, str) and message in _CAPTURE_FINAL_MOVE_MESSAGES:
            safe_final_move: dict[str, object] = {"message": message}
            for key, allowed in (
                ("phase", _CAPTURE_FINAL_MOVE_PHASES),
                ("operation", _CAPTURE_FINAL_MOVE_OPERATIONS),
                ("side", _CAPTURE_FINAL_MOVE_SIDES),
                ("errno_class", _CAPTURE_FINAL_MOVE_ERRNOS),
                ("mutation_state", _CAPTURE_FINAL_MOVE_MUTATIONS),
            ):
                item = final_move.get(key, "unknown")
                safe_final_move[key] = item if item is None or (isinstance(item, str) and item in allowed) else "unknown"
            for key in _CAPTURE_FINAL_MOVE_EXISTS_FIELDS:
                item = final_move.get(key)
                safe_final_move[key] = item if item is None or type(item) is bool else None
            for key in _CAPTURE_FINAL_MOVE_COPY_METRICS:
                item = final_move.get(key)
                if type(item) is int and 0 <= item < 2**63:
                    safe_final_move[key] = item
            for key in _CAPTURE_FINAL_MOVE_REMOVE_SOURCE_METRICS:
                if key not in final_move:
                    continue
                item = final_move.get(key)
                safe_final_move[key] = (
                    item if item is None or (type(item) is int and 0 <= item < 2**63) else None
                )
            if final_move.get("phase") == "rename_attempt":
                for key, allowed in (("rename_method", _CAPTURE_FINAL_MOVE_RENAME_METHODS),
                                     ("rename_outcome", _CAPTURE_FINAL_MOVE_RENAME_OUTCOMES)):
                    item = final_move.get(key)
                    safe_final_move[key] = item if isinstance(item, str) and item in allowed else "unknown"
                attempt = final_move.get("rename_attempt")
                safe_final_move["rename_attempt"] = attempt if type(attempt) is int and attempt in (1, 2) else None
                duration = final_move.get("rename_duration_ns")
                safe_final_move["rename_duration_ns"] = duration if type(duration) is int and 0 <= duration < 2**63 else None
                fallback = final_move.get("copy_fallback")
                safe_final_move["copy_fallback"] = fallback if type(fallback) is bool else None
            if "retirement_failure_phase" in final_move:
                item = final_move["retirement_failure_phase"]
                safe_final_move["retirement_failure_phase"] = item if isinstance(item, str) and item in _CAPTURE_FINAL_MOVE_RETIREMENT_PHASES else "unknown"
            for key in _CAPTURE_FINAL_MOVE_RESIDUE_COUNTS:
                if key in final_move:
                    item = final_move[key]
                    safe_final_move[key] = item if type(item) is int and 0 <= item <= 32 else None
            for key in _CAPTURE_FINAL_MOVE_RESIDUE_BOOLS:
                if key in final_move:
                    item = final_move[key]
                    safe_final_move[key] = item if type(item) is bool else None
            result["final_move_publication"] = safe_final_move
    command = value.get("lftp_command")
    if isinstance(command, Mapping):
        safe_command: dict[str, object] = {"schema": "lftp.command_boundary.v1"} if command.get("schema") == "lftp.command_boundary.v1" else {}
        for key, allowed in (("transfer_kind", _CAPTURE_COMMAND_KINDS), ("phase", _CAPTURE_COMMAND_PHASES), ("output_class", _CAPTURE_COMMAND_OUTPUTS), ("argument_count_bucket", _CAPTURE_COMMAND_COUNT_BUCKETS), ("exclude_count_bucket", _CAPTURE_COMMAND_COUNT_BUCKETS), ("submission_byte_length_bucket", _CAPTURE_COMMAND_BYTE_BUCKETS)):
            item = command.get(key)
            if isinstance(item, str) and item in allowed:
                safe_command[key] = item
        if type(command.get("process_alive")) is bool:
            safe_command["process_alive"] = command["process_alive"]
        result["lftp_command"] = safe_command
    readiness = value.get("queue_readiness")
    if isinstance(readiness, Mapping):
        safe_readiness: dict[str, object] = {}
        schema = readiness.get("schema")
        safe_readiness["schema"] = schema if isinstance(schema, str) and schema in _CAPTURE_READINESS_SCHEMAS else "queue_readiness.v1"
        event = readiness.get("event")
        safe_readiness["event"] = event if isinstance(event, str) and event in _CAPTURE_READINESS_EVENTS else "unknown"
        for key, allowed in (
            ("phase", _CAPTURE_READINESS_PHASES),
            ("outcome", _CAPTURE_READINESS_OUTCOMES),
            ("origin", _CAPTURE_READINESS_ORIGINS),
            ("reason", _CAPTURE_READINESS_REASONS),
        ):
            item = readiness.get(key)
            safe_readiness[key] = item if isinstance(item, str) and item in allowed else "unknown"
        for key in _CAPTURE_READINESS_BOOLEANS:
            if type(readiness.get(key)) is bool:
                safe_readiness[key] = readiness[key]
        for key in _CAPTURE_READINESS_BOOLEAN_FIELDS | {"collision_sizes_match", "collision_mtimes_match"}:
            if key in readiness:
                item = readiness[key]
                safe_readiness[key] = item if type(item) is bool else None
        for key, allowed in _CAPTURE_READINESS_EXTRA_ENUMS.items():
            if key in readiness:
                item = readiness[key]
                safe_readiness[key] = item if isinstance(item, str) and item in allowed else "unknown"
        for key in ("callback_index", "callback_count", "error_code", "queue_depth", "intent_scoped_rescan_attempts",
                    "collision_path_count", "collision_examined_count", "collision_checked_count", "collision_total_bytes"):
            item = readiness.get(key)
            if type(item) is int and 0 <= item <= 2**63 - 1:
                safe_readiness[key] = item
            elif key in readiness:
                safe_readiness[key] = None
        for key in ("collision_claim_errno", "collision_claim_cleanup_errno", "collision_claim_restore_errno"):
            if key in readiness:
                item = readiness.get(key)
                safe_readiness[key] = item if type(item) is int and 0 <= item <= 65535 else None
        for key in ("publication_id", "model_version"):
            if key in readiness:
                item = readiness[key]
                safe_readiness[key] = item if type(item) is int and 0 <= item <= 2**31 - 1 else None
        for key, fields in _CAPTURE_NESTED_DIAGNOSTIC_FIELDS.items():
            if key in readiness:
                nested = readiness.get(key)
                facts = _queue_readiness_nested_diagnostic(nested, fields)
                if key == "scan_failure":
                    facts.update(_sanitize_scan_failure_origin(nested if isinstance(nested, Mapping) else {}))
                elif key == "fresh_root_proof" and isinstance(nested, Mapping) and "root_proof_gate" in nested:
                    facts["root_proof_gate"] = _queue_root_proof_gate_facts(nested.get("root_proof_gate"))
                safe_readiness[key] = facts
        result["queue_readiness"] = safe_readiness
    authority_handoff = value.get("queue_authority_handoff")
    if isinstance(authority_handoff, Mapping) and \
            authority_handoff.get("schema") == _CAPTURE_AUTHORITY_INTAKE_SCHEMA and \
            authority_handoff.get("event") == "scan_intake":
        safe_authority: dict[str, object] = {
            "schema": _CAPTURE_AUTHORITY_INTAKE_SCHEMA,
            "event": "scan_intake",
        }
        for key, allowed in (
            ("side", {"local", "remote", "unknown"}),
            ("outcome", {"failed", "observed", "unknown"}),
            ("pair_marker_state", {"absent", "invalid", "valid", "unknown"}),
            ("generation_relation", {"newer", "equal", "older", "unknown"}),
            ("record_disposition", _CAPTURE_AUTHORITY_INTAKE_DISPOSITIONS),
        ):
            item = authority_handoff.get(key)
            safe_authority[key] = item if isinstance(item, str) and item in allowed else "unknown"
        for key in (
            "fresh", "covered", "scan_final", "result_failed", "selected_scanned", "selected_completed",
            "selected_unknown", "selected_failed", "failed_root_is_selected", "selected_recoverable",
            "selected_terminal", "run_match",
        ):
            item = authority_handoff.get(key)
            safe_authority[key] = item if type(item) is bool else None
        result["queue_authority_handoff"] = safe_authority
    model_page_snapshot = value.get("model_page_snapshot")
    if isinstance(model_page_snapshot, Mapping):
        safe_snapshot: dict[str, object] = {}
        outcome = model_page_snapshot.get("outcome")
        safe_snapshot["outcome"] = outcome if isinstance(outcome, str) and outcome in _CAPTURE_MODEL_PAGE_SNAPSHOT_OUTCOMES else "unknown"
        if safe_snapshot["outcome"] == "error":
            error_class = model_page_snapshot.get("error_class")
            safe_snapshot["error_class"] = error_class if isinstance(error_class, str) and error_class in _CAPTURE_MODEL_PAGE_SNAPSHOT_ERRORS else "unknown"
        for key in ("scope_version", "global_version", "lock_wait_ms", "lock_hold_ms", "snapshot_elapsed_ms"):
            item = model_page_snapshot.get(key)
            if type(item) is int and 0 <= item <= 2**31 - 1:
                safe_snapshot[key] = item
        result["model_page_snapshot"] = safe_snapshot
    model_finalization = value.get("model_finalization")
    if isinstance(model_finalization, Mapping):
        safe_finalization: dict[str, object] = {
            "schema": "model_finalization.v2" if model_finalization.get("schema") == "model_finalization.v2" else "unknown",
        }
        for key, allowed in (
            ("phase", _CAPTURE_MODEL_FINALIZATION_PHASES),
            ("stage", _CAPTURE_MODEL_FINALIZATION_STAGES),
            ("outcome", _CAPTURE_MODEL_FINALIZATION_OUTCOMES),
        ):
            item = model_finalization.get(key)
            safe_finalization[key] = item if isinstance(item, str) and item in allowed else "unknown"
        for key in _CAPTURE_MODEL_FINALIZATION_DURATION_KEYS:
            item = model_finalization.get(key)
            safe_finalization[key] = (
                item if type(item) is int and 0 <= item <= _CAPTURE_MODEL_FINALIZATION_DURATION_MAX_MS
                else None
            )
        boundary_ns = model_finalization.get("boundary_monotonic_ns")
        safe_finalization["boundary_monotonic_ns"] = (
            boundary_ns
            if isinstance(boundary_ns, str)
            and _CAPTURE_MODEL_FINALIZATION_BOUNDARY_TEXT.fullmatch(boundary_ns)
            and int(boundary_ns) <= _CAPTURE_MODEL_FINALIZATION_BOUNDARY_MAX_NS
            else None
        )
        result["model_finalization"] = safe_finalization
    publication_retry = value.get("model_publication_retry")
    if (result.get("source") == "controller" and result.get("category") == "model.candidate"
            and result.get("event_type") == "state_transition" and result.get("stage") == "model"
            and isinstance(publication_retry, Mapping)):
        schema_known = publication_retry.get("schema") == _CAPTURE_MODEL_PUBLICATION_RETRY_SCHEMA
        outcome = publication_retry.get("outcome")
        result["model_publication_retry"] = {
            "schema": _CAPTURE_MODEL_PUBLICATION_RETRY_SCHEMA if schema_known else "unknown",
            "outcome": outcome if schema_known and isinstance(outcome, str)
            and outcome in _CAPTURE_MODEL_PUBLICATION_RETRY_OUTCOMES else "unknown",
        }
    if result.get("category") == "model.progress.owners" and result.get("source") == "model_updater" and \
            result.get("stage") == "publication":
        active_owner = _sanitize_active_owner_progress(
            value.get("active_owner_progress"), include_counters=result.get("level") == "debug",
        )
        if active_owner is not None:
            result["active_owner_progress"] = active_owner
    lineage = value.get("model_progress_lineage")
    if isinstance(lineage, Mapping):
        safe_lineage = _sanitize_progress_lineage(lineage)
        if safe_lineage is not None:
            result["model_progress_lineage"] = safe_lineage
    input_arbitration = value.get("input_arbitration")
    if isinstance(input_arbitration, Mapping):
        safe_input_arbitration = _sanitize_input_arbitration(input_arbitration)
        if safe_input_arbitration is not None:
            result["input_arbitration"] = safe_input_arbitration
    scan_join = value.get("scan_join")
    if isinstance(scan_join, Mapping):
        safe_scan_join = _sanitize_scan_join(scan_join)
        if safe_scan_join is not None:
            result["scan_join"] = safe_scan_join
    postmove_reconcile = value.get("postmove_reconcile")
    if (result.get("source") == "model_updater" and result.get("category") == "scan.root_shape"
            and result.get("stage") == "remote_scanner_stream"
            and isinstance(postmove_reconcile, Mapping)):
        phase = postmove_reconcile.get("phase")
        root_ref = postmove_reconcile.get("root_ref")
        if phase in {"reconcile_delta_input", "reconcile_delta_output", "reconcile_final_input", "reconcile_final_output"} \
                and isinstance(root_ref, str) and _CAPTURE_INPUT_ARBITRATION_OPAQUE.fullmatch(root_ref):
            entry = postmove_reconcile.get("local_input_entry")
            local_pair = postmove_reconcile.get("local_pair")
            remote_pair = postmove_reconcile.get("remote_pair")
            result["postmove_reconcile"] = {
                "phase": phase,
                "root_ref": root_ref,
                "local_input_entry": entry if isinstance(entry, str)
                and entry in _CAPTURE_LIFECYCLE_FLOW_AUTHORITY_ENTRIES else "unknown",
                "local_pair": local_pair if isinstance(local_pair, str)
                and local_pair in {"complete", "incomplete", "unknown"} else "unknown",
                "remote_pair": remote_pair if isinstance(remote_pair, str)
                and remote_pair in {"complete", "incomplete", "unknown"} else "unknown",
                "local_member": postmove_reconcile.get("local_member")
                if type(postmove_reconcile.get("local_member")) is bool else None,
                "omitted": postmove_reconcile.get("omitted")
                if type(postmove_reconcile.get("omitted")) is bool else None,
            }
    local_scan_tick = value.get("local_scan_tick")
    if isinstance(local_scan_tick, Mapping):
        result["local_scan_tick"] = _sanitize_local_scan_tick(local_scan_tick)
    scan_lifecycle_event = value.get("scan_lifecycle")
    if isinstance(scan_lifecycle_event, Mapping):
        safe_scan_lifecycle_event = _sanitize_scan_lifecycle_event(scan_lifecycle_event)
        if safe_scan_lifecycle_event is not None:
            result["scan_lifecycle"] = safe_scan_lifecycle_event
    scanner_process_event = value.get("scanner_process_event")
    if (result.get("source") == "scanner_process" and result.get("category") == "scanner_process"
            and result.get("stage") == "scan" and isinstance(scanner_process_event, Mapping)):
        safe_scanner_process_event = _sanitize_scanner_process_event(scanner_process_event)
        if safe_scanner_process_event is not None:
            result["scanner_process_event"] = safe_scanner_process_event
    lifecycle_persist = value.get("lifecycle_persist")
    if (result.get("source") == "model_builder" and result.get("category") == "lifecycle.persist"
            and result.get("stage") == "persist_authority" and isinstance(lifecycle_persist, Mapping)):
        safe_lifecycle_persist = _sanitize_lifecycle_persist(lifecycle_persist)
        if safe_lifecycle_persist is not None:
            result["lifecycle_persist"] = safe_lifecycle_persist
    source_adoption = value.get("source_adoption")
    if (result.get("source") == "model_builder" and result.get("category") == "scan.root_shape"
            and isinstance(source_adoption, Mapping)):
        schema_known = source_adoption.get("schema") == "model_builder.local_source_adoption.v1"
        phase = source_adoption.get("phase")
        pair_correlation = source_adoption.get("path_pair_correlation")
        selected_root_ref = source_adoption.get("selected_root_ref")
        safe_adoption: dict[str, object] = {
            "schema": "model_builder.local_source_adoption.v1" if schema_known else "unknown",
            "phase": phase if isinstance(phase, str) and phase in {
                "local_files_set", "authoritative_pair_commit", "root_scan_proof_adoption",
            } else "unknown",
            "path_pair_correlation": pair_correlation if isinstance(pair_correlation, str)
            and re.fullmatch(r"[0-9a-f]{16}", pair_correlation) else "unknown",
            "selected_root_ref": selected_root_ref if isinstance(selected_root_ref, str)
            and re.fullmatch(r"[0-9a-f]{16}", selected_root_ref) else None,
            "source_generation_known": source_adoption.get("source_generation_known")
            if type(source_adoption.get("source_generation_known")) is bool else None,
        }
        for prefix in ("current", "incoming", "committed"):
            for suffix in ("root_count", "file_root_count", "directory_root_count"):
                item = source_adoption.get(prefix + "_" + suffix)
                safe_adoption[prefix + "_" + suffix] = (
                    item if isinstance(item, str) and item.isdigit() and int(item) < 2**63 else None
                )
            present = source_adoption.get("selected_" + prefix + "_present")
            safe_adoption["selected_" + prefix + "_present"] = present if type(present) is bool else None
            size = source_adoption.get("selected_" + prefix + "_size")
            safe_adoption["selected_" + prefix + "_size"] = (
                size if isinstance(size, str) and size.isdigit() and int(size) < 2**63 else None
            )
        for left, right in (("current", "incoming"), ("current", "committed"), ("incoming", "committed")):
            key = "selected_" + left + "_same_" + right
            item = source_adoption.get(key)
            safe_adoption[key] = item if type(item) is bool else None
        result["source_adoption"] = safe_adoption
    candidate_fallback = value.get("candidate_pair_fallback")
    if (result.get("source") == "model_updater" and result.get("category") == "model.candidate"
            and result.get("stage") == "model" and isinstance(candidate_fallback, Mapping)):
        reason = candidate_fallback.get("reason")
        count = candidate_fallback.get("staged_pair_count")
        committer_available = candidate_fallback.get("committer_available")
        accepted = candidate_fallback.get("source_commit_accepted")
        result["candidate_pair_fallback"] = {
            "reason": reason if isinstance(reason, str) and reason in {
                "authorization_rejected", "exception", "missing_model", "prerequisites",
            } else "unknown",
            "staged_pair_count": count if isinstance(count, str) and count.isdigit() and len(count) <= 10 else None,
            "committer_available": committer_available if type(committer_available) is bool else None,
            "source_commit_accepted": accepted if type(accepted) is bool else None,
        }
    return result


def _sanitize_progress_lineage(value: Mapping[str, object]) -> Mapping[str, object] | None:
    if value.get("schema") != _CAPTURE_PROGRESS_LINEAGE_SCHEMA:
        return None
    missing_phase = value.get("missing_phase")
    if not isinstance(missing_phase, str) or missing_phase not in _CAPTURE_PROGRESS_LINEAGE_MISSING_PHASES:
        return None
    result: dict[str, object] = {
        "schema": _CAPTURE_PROGRESS_LINEAGE_SCHEMA,
        "missing_phase": missing_phase,
    }
    status = value.get("status_consume")
    if status is not None:
        if not isinstance(status, Mapping):
            return None
        source = status.get("source")
        monotonic_ms = status.get("monotonic_ms")
        if not isinstance(source, str) or source not in _CAPTURE_PROGRESS_LINEAGE_SOURCES:
            return None
        if type(status.get("fresh")) is not bool or type(status.get("healthy")) is not bool:
            return None
        if type(monotonic_ms) is not int or not 0 <= monotonic_ms <= 2**63 - 1:
            return None
        result["status_consume"] = {
            "source": source,
            "fresh": status["fresh"],
            "healthy": status["healthy"],
            "monotonic_ms": monotonic_ms,
        }
    mutation = value.get("model_mutation")
    if mutation is not None:
        if not isinstance(mutation, Mapping):
            return None
        safe_mutation: dict[str, object] = {}
        for key in ("model_version_first", "model_version_last", "scope_version", "monotonic_ms"):
            item = mutation.get(key)
            if type(item) is not int or not 0 <= item <= 2**63 - 1:
                return None
            safe_mutation[key] = item
        ranges = mutation.get("mutation_version_ranges")
        if ranges is not None:
            if not isinstance(ranges, list) or len(ranges) > _CAPTURE_PROGRESS_LINEAGE_MAX_VERSION_RANGES:
                return None
            safe_ranges: list[list[int]] = []
            for version_range in ranges:
                if not isinstance(version_range, list) or len(version_range) != 2:
                    return None
                start, end = version_range
                if type(start) is not int or type(end) is not int or not 0 <= start <= end <= 2**63 - 1:
                    return None
                safe_ranges.append([start, end])
            safe_mutation["mutation_version_ranges"] = safe_ranges
        truncated = mutation.get("mutation_ranges_truncated")
        if truncated is not None:
            if type(truncated) is not bool:
                return None
            safe_mutation["mutation_ranges_truncated"] = truncated
        omitted_count = mutation.get("mutation_ranges_omitted_count")
        if omitted_count is not None:
            if type(omitted_count) is not int or not 0 <= omitted_count <= 2_147_483_647:
                return None
            safe_mutation["mutation_ranges_omitted_count"] = omitted_count
        result["model_mutation"] = safe_mutation
    decision = value.get("updater_decision")
    if decision is not None:
        if not isinstance(decision, Mapping):
            return None
        safe_decision: dict[str, object] = {}
        for key, allowed in (
                ("decision", _CAPTURE_PROGRESS_LINEAGE_DECISIONS),
                ("build_kind", _CAPTURE_PROGRESS_LINEAGE_BUILD_KINDS),
                ("status_count_bucket", _CAPTURE_PROGRESS_LINEAGE_STATUS_COUNT_BUCKETS),
                ("updater_cycle_duration_bucket", _CAPTURE_PROGRESS_LINEAGE_DURATION_BUCKETS),
        ):
            item = decision.get(key)
            if item is not None:
                if not isinstance(item, str) or item not in allowed:
                    return None
                safe_decision[key] = item
        monotonic_ms = decision.get("monotonic_ms")
        if type(monotonic_ms) is not int or not 0 <= monotonic_ms <= 2**63 - 1:
            return None
        safe_decision["monotonic_ms"] = monotonic_ms
        result["updater_decision"] = safe_decision
    return result


def _sanitize_capture(value: object) -> Mapping[str, object]:
    """Keep bounded, typed, correlation-safe incremental spool receipts only."""
    if not isinstance(value, Mapping):
        return {"state": "invalid"}
    result: dict[str, object] = {}
    allowed = {
        "state": {"armed", "record", "loss", "stopped", "unsupported"},
        "source": _CAPTURE_SOURCES,
        "event_type": _CAPTURE_EVENTS,
        "category": _CAPTURE_CATEGORIES,
        "stage": _CAPTURE_STAGES,
        "level": _CAPTURE_LEVELS,
        "reason": {"session", "marker", "cursor", "unseen_rotation", "budget", "partial", "unsupported", "output", "health", "malformed", "oversized", "unread", "missing", "prune", "unknown"},
    }
    for key, values in allowed.items():
        item = value.get(key)
        if item in values:
            result[key] = item
    for key in ("utc_ms", "created_ms", "created_ns", "monotonic_ms", "cursor_start", "cursor_end", "bytes_read", "records", "lost", "rotation_count", "health_lost", "health_critical_lost", "health_normal_lost", "health_unknown", "health_unresolved", "health_critical_ingress_rejected", "health_normal_ingress_rejected", "irrelevant", "unsupported", "discarded"):
        item = value.get(key)
        if type(item) is int and 0 <= item <= 2 ** 63 - 1:
            result[key] = item
    for key in ("flow_hash", "corr_hash", "file_hash", "pair_hash", "session_hash"):
        item = value.get(key)
        if isinstance(item, str) and len(item) == 16 and all(char in "0123456789abcdef" for char in item):
            result[key] = item
    if result.get("state") == "stopped":
        capture_ref = value.get("block_capture_ref")
        count = value.get("committed_blocks")
        digest = value.get("committed_block_sha256")
        if (isinstance(capture_ref, str) and re.fullmatch(r"[0-9a-f]{32}", capture_ref)
                and type(count) is int and 0 <= count <= 2**63 - 1
                and ((count == 0 and digest is None) or
                     (count > 0 and isinstance(digest, str) and re.fullmatch(r"[0-9a-f]{64}", digest)))):
            result.update(block_capture_ref=capture_ref, committed_blocks=count, committed_block_sha256=digest)
    if "projection" in value:
        result["projection"] = _sanitize_capture_projection(value.get("projection"))
    budget = value.get("budget")
    if isinstance(budget, Mapping):
        bounded_budget: dict[str, int] = {}
        for key in ("max_bytes", "max_millis", "max_records", "max_output_bytes", "bytes_read", "elapsed_ms"):
            item = budget.get(key)
            if type(item) is int and 0 <= item <= 2 ** 63 - 1:
                bounded_budget[key] = item
        if bounded_budget:
            result["budget"] = bounded_budget
    return result or {"state": "invalid"}


def _sanitize_scan_lifecycle(value: object) -> Mapping[str, object]:
    if not isinstance(value, Mapping):
        return {"schema": "incoming-recovery-scan-lifecycle.v1"}
    sanitized: dict[str, object] = {"schema": "incoming-recovery-scan-lifecycle.v1"}
    for key in (
        "publication_id", "model_version", "local_scan_generation", "remote_scan_generation",
        "scanned_pair_count", "completed_pair_count", "unknown_pair_count",
    ):
        item = value.get(key)
        sanitized[key] = item if type(item) is int and 0 <= item <= 2_147_483_647 else None
    for key in ("final", "joint_final", "joint_authoritative", "joint_authoritative_after"):
        item = value.get(key)
        sanitized[key] = item if type(item) is bool else None
    outcome = value.get("outcome")
    reason = value.get("reason")
    sanitized["outcome"] = outcome if isinstance(outcome, str) and outcome in _SCAN_AUTHORITY_OUTCOMES else "unknown"
    sanitized["reason"] = reason if isinstance(reason, str) and reason in _SCAN_AUTHORITY_REASONS else "unknown"
    return sanitized


def _sanitize_transport_timing(value: object) -> Mapping[str, object]:
    """Retain only exact bounded transport boundaries and fixed classifications."""
    source = value if isinstance(value, Mapping) else {}
    request_kind = source.get("request_kind")
    endpoint_class = source.get("endpoint_class")
    outcome = source.get("outcome")
    error_type = source.get("error_type")
    result: dict[str, object] = {
        "schema": "incoming-recovery-transport-timing.v1",
        "request_kind": request_kind if isinstance(request_kind, str) and request_kind in {"get", "queue_post"} else "unknown",
        "endpoint_class": endpoint_class if isinstance(endpoint_class, str) and endpoint_class in (_ENDPOINT_CLASSES | {"queue"}) else "unknown",
        "outcome": outcome if isinstance(outcome, str) and outcome in {"success", "http_error", "transport_error"} else "unknown",
        "status_code": source.get("status_code")
        if type(source.get("status_code")) is int and 100 <= source.get("status_code") <= 599 else None,
        "error_type": error_type if isinstance(error_type, str) and error_type in _ARTIFACT_ERROR_TYPES else None,
    }
    for key in _TRANSPORT_TIMESTAMP_FIELDS:
        item = source.get(key)
        result[key] = (
            item if isinstance(item, str) and re.fullmatch(r"(?:0|[1-9][0-9]{0,18})", item)
            and int(item) <= 2**63 - 1 else None
        )
    elapsed = source.get("elapsed_ns")
    result["elapsed_ns"] = elapsed if type(elapsed) is int and 0 <= elapsed <= 604_800_000_000_000 else None
    return result


def _sanitize_artifact(value: object) -> Mapping[str, object]:
    """Allow-list artifact fields so injected sinks cannot retain HTTP/private data."""
    if not isinstance(value, Mapping):
        return {"schema": "incoming-recovery-observer-artifact.v1", "outcome": "invalid"}

    sanitized: dict[str, object] = {}
    for key, item in value.items():
        if not isinstance(key, str) or key in _ARTIFACT_PRIVATE_KEYS or key not in _ARTIFACT_ALLOWED_KEYS:
            continue
        if key in {"evidence", "queue_evidence", "failure", "capture_failure"}:
            nested = _sanitize_artifact(item)
            sanitized[key] = nested
        elif key == "error":
            nested = _sanitize_artifact(item)
            sanitized[key] = nested
        elif key == "scan_lifecycle":
            sanitized[key] = _sanitize_scan_lifecycle(item)
        elif key == "custody" and value.get("event") in {
            "owner_window_custody_arm", "owner_window_custody_block", "owner_window_ready", "terminal",
        }:
            if isinstance(item, Mapping) and item.get("schema") == "owner-window-custody.v1":
                receipt = {"schema": "owner-window-custody.v1"}
                for field, width in (("admission_ref", 32), ("capture_ref", 32), ("config_sha256", 64),
                                     ("writer_session_sha256", 64), ("block_sha256", 64), ("control_sha256", 64)):
                    token = item.get(field)
                    if isinstance(token, str) and re.fullmatch(r"[0-9a-f]{" + str(width) + r"}", token):
                        receipt[field] = token
                for field in ("device", "inode"):
                    token = item.get(field)
                    if isinstance(token, str) and re.fullmatch(r"[0-9]{1,20}", token):
                        receipt[field] = token
                for field in ("index", "cursor"):
                    number = item.get(field)
                    if type(number) is int and 0 <= number <= 2**63 - 1:
                        receipt[field] = number
                sanitized[key] = receipt
        elif key == "root_state":
            sanitized[key] = item if isinstance(item, str) and item in _ARTIFACT_ROOT_STATES else "unknown"
        elif key == "body_reason":
            sanitized[key] = _safe_body_reason(item)
        elif key == "error_type":
            sanitized[key] = item if isinstance(item, str) and item in _ARTIFACT_ERROR_TYPES else "observer_error"
        elif key == "status_code":
            sanitized[key] = item if type(item) is int and 100 <= item <= 599 else None
        elif key == "request_latency_ms":
            sanitized[key] = (
                round(float(item), 3)
                if type(item) in (int, float) and math.isfinite(float(item))
                and 0 <= float(item) <= _MAX_REQUEST_LATENCY_MS else None
            )
        elif key in {"utc_ms", "monotonic_ms", "invocation_utc_ms", "invocation_monotonic_ms", "response_utc_ms", "response_monotonic_ms", "timeout_utc_ms", "timeout_monotonic_ms", "capture_start_utc_ms", "capture_start_monotonic_ms", "capture_end_utc_ms", "capture_end_monotonic_ms", "target_first_sample_monotonic_ms", "target_last_sample_monotonic_ms", "target_expected_interval_ms", "target_max_gap_ms", "target_max_observed_gap_ms", "target_gap_count"}:
            sanitized[key] = item if type(item) is int and 0 <= item <= 2**63 - 1 else None
        elif key in {"timeout_seconds", "timeout"}:
            sanitized[key] = item if type(item) in (int, float) and math.isfinite(float(item)) and 0 <= float(item) <= _MAX_REQUEST_LATENCY_MS / 1000 else None
        elif key in {"config_hash", "runtime_hash", "workload_hash"}:
            sanitized[key] = item if isinstance(item, str) and len(item) == 16 and all(char in "0123456789abcdef" for char in item) else None
        elif key in {"selector_hash", "leaf_hash"}:
            sanitized[key] = item if isinstance(item, str) and len(item) == 16 and all(char in "0123456789abcdef" for char in item) else None
        elif key == "model_version":
            sanitized[key] = item if type(item) is int and 0 <= item <= 2**31 - 1 else None
        elif key == "runtime_version":
            sanitized[key] = item if isinstance(item, str) and len(item) <= 32 and all(char.isdigit() or char == "." for char in item) else "unknown"
        elif key in {"completion_proven", "timed_out"}:
            sanitized[key] = item if type(item) is bool else False
        elif key in {"response_outcome", "physical_outcome", "model_outcome", "reader_outcome"}:
            sanitized[key] = item if isinstance(item, str) and len(item) <= 64 and item.replace("_", "").isalnum() else "unknown"
        elif key == "endpoint_class":
            sanitized[key] = item if isinstance(item, str) and item in _ENDPOINT_CLASSES else "unknown"
        elif key == "target_outcome":
            sanitized[key] = item if isinstance(item, str) and item in _ARTIFACT_TARGET_OUTCOMES else "unknown"
        elif key == "target_visible_state":
            sanitized[key] = item if isinstance(item, str) and item in _ARTIFACT_MODEL_STATES else "unknown"
        elif key == "target_explicitly_stopped":
            sanitized[key] = item if type(item) is bool else None
        elif key in {"classification", "reason"}:
            allowed = _DISCRIMINATOR_LABELS if key == "classification" else _DISCRIMINATOR_REASONS
            sanitized[key] = item if isinstance(item, str) and item in allowed else "inconclusive"
        elif key == "request":
            sanitized[key] = _sanitize_discriminator_request(item)
        elif key == "diagnostics":
            sanitized[key] = _sanitize_discriminator_diagnostics(item)
        elif key == "capture":
            sanitized[key] = _sanitize_capture(item)
        elif key == "transport_timing":
            sanitized[key] = _sanitize_transport_timing(item)
        elif key == "model_snapshot":
            if isinstance(item, Mapping):
                safe_snapshot: dict[str, object] = {
                    "schema": "incoming-recovery-model-snapshot.v1", "kind": "leaf",
                }
                leaf_hash = item.get("leaf_hash")
                safe_snapshot["leaf_hash"] = (
                    leaf_hash
                    if isinstance(leaf_hash, str) and len(leaf_hash) == 16
                    and all(char in "0123456789abcdef" for char in leaf_hash)
                    else "unknown"
                )
                state = item.get("state")
                safe_snapshot["state"] = state if isinstance(state, str) and state in _ARTIFACT_MODEL_STATES else "unknown"
                visible_state = item.get("visible_state")
                safe_snapshot["visible_state"] = visible_state if isinstance(visible_state, str) and visible_state in _ARTIFACT_MODEL_STATES else "unknown"
                for field in (
                    "size", "local_size", "remote_size", "transferred_size",
                    "display_size_total", "display_transferred_size", "downloading_speed", "eta",
                ):
                    number = item.get(field)
                    if type(number) is int and 0 <= number <= 2**63 - 1:
                        safe_snapshot[field] = number
                download_progress = item.get("download_progress")
                if type(download_progress) is int and 0 <= download_progress <= 100:
                    safe_snapshot["download_progress"] = download_progress
                model_version = item.get("model_version")
                if type(model_version) is int and 0 <= model_version <= 2**31 - 1:
                    safe_snapshot["model_version"] = model_version
                for field in ("remote_present", "remote_has_transferable_content", "local_present", "complete_local_coverage", "final_move_succeeded", "explicitly_stopped"):
                    boolean = item.get(field)
                    if type(boolean) is bool:
                        safe_snapshot[field] = boolean
                sanitized[key] = safe_snapshot
            else:
                sanitized[key] = {
                    "schema": "incoming-recovery-model-snapshot.v1", "kind": "leaf",
                    "leaf_hash": "unknown", "state": "unknown",
                }
        elif key in {"request_index", "sample_index"}:
            sanitized[key] = item if type(item) is int and item >= 0 else None
        elif key in {"root_found", "target_verified", "root_verified", "first_failure", "success"}:
            sanitized[key] = item if type(item) is bool else False
        elif key in {"schema", "event", "phase", "outcome", "kind", "response_kind"}:
            if key == "response_kind":
                sanitized[key] = item if isinstance(item, str) and item in _ARTIFACT_RESPONSE_KINDS else "object"
            else:
                sanitized[key] = item if isinstance(item, str) else "unknown"
    return sanitized


class JsonArtifactSink:
    """Append newline-delimited JSON artifacts and flush each one durably."""

    def __init__(self, path: str | os.PathLike[str]):
        self.path = Path(path)
        self._lock = threading.Lock()

    def persist(self, artifact: Mapping[str, object]) -> None:
        record = _sanitize_artifact(artifact)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self._lock:
            with self.path.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(record, sort_keys=True, separators=(",", ":")) + "\n")
                handle.flush()
                os.fsync(handle.fileno())

    append = persist

    def __call__(self, artifact: Mapping[str, object]) -> None:
        self.persist(artifact)


def _persist_artifact(sink: object | None, artifact: Mapping[str, object]) -> None:
    if sink is None:
        return
    record = _sanitize_artifact(artifact)
    if hasattr(sink, "persist"):
        sink.persist(record)  # type: ignore[attr-defined]
    elif hasattr(sink, "append"):
        sink.append(record)  # type: ignore[attr-defined]
    elif callable(sink):
        sink(record)
    else:
        raise TypeError("artifact sink must be callable or expose persist/append")


def _response_kind(response: object) -> str:
    """Classify a response using fixed categories rather than its class name."""
    if response is None:
        return "none"
    if isinstance(response, Mapping):
        return "mapping"
    if isinstance(response, (bytes, bytearray)):
        return "bytes"
    if isinstance(response, str):
        return "text"
    if isinstance(response, (int, float)) and not isinstance(response, bool):
        return "number"
    return "object"


class FixedGetSampler:
    """Run a fixed GET list synchronously, persisting each boundary in order.

    Request timing starts after the ``before`` artifact is persisted and ends
    immediately when the injected GET returns or raises. This keeps artifact
    sink latency out of the request measurement.
    """

    def __init__(
        self,
        paths: Sequence[str],
        artifact_sink: object | None = None,
        *,
        continue_on_error: bool = True,
        clock: Callable[[], int] | None = None,
        artifact_path: str | os.PathLike[str] | None = None,
    ):
        if isinstance(paths, (str, bytes)) or not all(isinstance(path, str) and path for path in paths):
            raise ValueError("sampler paths must be non-empty strings")
        if artifact_sink is not None and artifact_path is not None:
            raise ValueError("provide artifact_sink or artifact_path, not both")
        self.paths = tuple(paths)
        if artifact_path is not None:
            artifact_sink = JsonArtifactSink(artifact_path)
        self.artifact_sink = (
            JsonArtifactSink(artifact_sink)
            if isinstance(artifact_sink, (str, os.PathLike)) else artifact_sink
        )
        self.continue_on_error = continue_on_error
        self.clock = clock or time.monotonic_ns
        self.first_failure: Mapping[str, object] | None = None
        self.capture_failure: Mapping[str, object] | None = None
        self.last_records: list[Mapping[str, object]] = []

    def _persist(self, artifact: Mapping[str, object], phase: str) -> bool:
        try:
            _persist_artifact(self.artifact_sink, artifact)
        except Exception:
            self.capture_failure = {
                "schema": "incoming-recovery-observer-capture-failure.v1",
                "phase": phase, "kind": "artifact_sink_failure",
            }
            return False
        return True

    def sample(
        self,
        get: Callable[[str], object],
        *,
        before_request: Callable[[], None] | None = None,
        stop_event: threading.Event | None = None,
    ) -> list[Mapping[str, object]]:
        records: list[Mapping[str, object]] = []
        self.last_records = records
        for index, path in enumerate(self.paths):
            if stop_event is not None and stop_event.is_set():
                break
            safe_endpoint = endpoint_class(path)
            # The next GET cannot begin until this record has been persisted.
            before_persisted = self._persist({
                "schema": "incoming-recovery-observer-sample.v1", "event": "get",
                "phase": "before", "request_index": index,
                "endpoint_class": safe_endpoint,
            }, "get_before")
            if not before_persisted:
                raise ObserverCaptureError("GET sampler artifact capture failed before request")
            if before_request is not None:
                before_request()
            started_ns = self.clock()
            try:
                response = get(path)
            except Exception as exc:
                ended_ns = self.clock()
                failure = {
                    "schema": "incoming-recovery-observer-sample.v1", "event": "get",
                    "phase": "after", "outcome": "failure", "request_index": index,
                    "endpoint_class": safe_endpoint,
                    "request_latency_ms": _request_latency_ms(started_ns, ended_ns),
                    "error": {**error_artifact(exc), "kind": "get_error"},
                }
                if self.first_failure is None:
                    failure = {**failure, "first_failure": True}
                    self.first_failure = failure
                persisted = self._persist(failure, "get_failure")
                if not persisted:
                    failure = {
                        **failure, "outcome": "capture_failure", "capture_failure": self.capture_failure,
                    }
                public_failure = _sanitize_artifact(failure)
                if not persisted:
                    # Keep the historical return shape when the sink itself
                    # fails; the richer timing remains in ``last_records``.
                    public_failure = {
                        key: value for key, value in public_failure.items()
                        if key not in {"endpoint_class", "request_latency_ms"}
                    }
                records.append(public_failure)
                if not persisted:
                    self.last_records = records
                    return records
                if not self.continue_on_error:
                    self.last_records = records
                    raise
                continue
            ended_ns = self.clock()
            status = _status_code(response)
            if status is not None and status >= 400:
                error_type = "auth_error" if status in (401, 403) else "http_error"
                failure = {
                    "schema": "incoming-recovery-observer-sample.v1", "event": "get",
                    "phase": "after", "outcome": "failure", "request_index": index,
                    "endpoint_class": safe_endpoint,
                    "request_latency_ms": _request_latency_ms(started_ns, ended_ns),
                    "error": {
                        "schema": "incoming-recovery-observer-error.v1",
                        "kind": "get_error", "error_type": error_type,
                        "status_code": status,
                    },
                }
                if self.first_failure is None:
                    failure = {**failure, "first_failure": True}
                    self.first_failure = failure
                persisted = self._persist(failure, "get_failure")
                if not persisted:
                    failure = {
                        **failure, "outcome": "capture_failure", "capture_failure": self.capture_failure,
                    }
                public_failure = _sanitize_artifact(failure)
                if not persisted:
                    public_failure = {
                        key: value for key, value in public_failure.items()
                        if key not in {"endpoint_class", "request_latency_ms"}
                    }
                records.append(public_failure)
                if not persisted:
                    self.last_records = records
                    return records
                if not self.continue_on_error:
                    self.last_records = records
                    raise ObserverSchemaError("GET returned an HTTP error")
                continue
            success = {
                "schema": "incoming-recovery-observer-sample.v1", "event": "get",
                "phase": "after", "outcome": "success", "request_index": index,
                "endpoint_class": safe_endpoint,
                "request_latency_ms": _request_latency_ms(started_ns, ended_ns),
                "response_kind": _response_kind(response),
            }
            persisted = self._persist(success, "get_success")
            if not persisted:
                # The response was obtained, but its durable boundary was not.
                # Return that distinction and stop before starting another GET.
                success = {
                    **success, "outcome": "capture_failure", "capture_failure": self.capture_failure,
                }
            records.append(_sanitize_artifact(success))
            if not persisted:
                self.last_records = records
                return records
        self.last_records = records
        return records

    collect = sample

    def discriminate(self, diagnostics: object | None = None) -> Mapping[str, object]:
        """Classify the most recent fixed probe using sanitized diagnostics."""
        return discriminate_api_responsiveness(self.last_records, diagnostics)


_DISCRIMINATOR_LABELS = frozenset({
    "responsive", "likely_gil_or_cpu", "lock_wait_or_hold",
    "scan_traversal_or_intake", "model_serialization_or_sse",
    "observer_interference", "inconclusive",
})
_FAILURE_REASONS = frozenset({
    "auth_error", "timeout", "http_error", "transport_error",
    "observer_error", "mixed_request_failure", "malformed_request_evidence",
    "malformed_diagnostics", "diagnostics_unavailable", "slow_without_signal",
    "capture_failure",
})
_DISCRIMINATOR_REASONS = _FAILURE_REASONS | frozenset({
    "request_latency_within_bound", "serialization_stage_or_counter",
    "scan_stage_or_duration", "high_cpu_with_slow_request",
    "long_active_stage_with_low_cpu",
})
_DIAGNOSTIC_SCHEMA = "seedsync.performance-diagnostics.v1"
_DISCRIMINATOR_SCHEMA = "incoming-recovery-api-discriminator.v1"


def _finite_nonnegative(value: object) -> float | None:
    if type(value) not in (int, float):
        return None
    number = float(value)
    return number if math.isfinite(number) and number >= 0 else None


def _percentile(values: Sequence[float], rank: float = 0.95) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    index = max(0, min(len(ordered) - 1, int(len(ordered) * rank + 0.999999) - 1))
    return round(ordered[index], 3)


def _empty_diagnostics(available: bool = False) -> dict[str, object]:
    return {
        "available": available,
        "sample_count": 0,
        "cpu_average_percent_one_core": None,
        "cpu_peak_percent_one_core": None,
        "active_stage": None,
        "active_stage_wall_seconds": None,
        "active_scanner_stage": None,
        "active_scanner_stage_wall_seconds": None,
        "duration_stages": [],
        "duration_wall_seconds": {},
        "duration_cpu_seconds": {},
        "serialization_counter_total": 0,
    }


def _sanitize_discriminator_request(value: object) -> Mapping[str, object]:
    if not isinstance(value, Mapping):
        return {}
    result: dict[str, object] = {}
    for key in (
        "sample_count", "success_count", "failure_count", "auth_error_count",
        "timeout_count",
    ):
        item = value.get(key)
        result[key] = item if type(item) is int and item >= 0 else 0
    for key in ("max_latency_ms", "p95_latency_ms"):
        item = value.get(key)
        result[key] = (
            round(float(item), 3)
            if item is not None and type(item) in (int, float)
            and math.isfinite(float(item)) and 0 <= float(item) <= _MAX_REQUEST_LATENCY_MS
            else None
        )
    reason = value.get("failure_reason")
    result["failure_reason"] = reason if isinstance(reason, str) and reason in _FAILURE_REASONS else None
    classes = value.get("endpoint_classes")
    result["endpoint_classes"] = sorted({
        item for item in classes if isinstance(item, str) and item in _ENDPOINT_CLASSES
    }) if isinstance(classes, list) else []
    return result


def _sanitize_discriminator_diagnostics(value: object) -> Mapping[str, object]:
    if not isinstance(value, Mapping):
        return _empty_diagnostics()
    result = _empty_diagnostics(bool(value.get("available")))
    result["sample_count"] = value.get("sample_count") if type(value.get("sample_count")) is int \
        and value.get("sample_count") >= 0 else 0
    for key in ("cpu_average_percent_one_core", "cpu_peak_percent_one_core"):
        item = value.get(key)
        result[key] = round(float(item), 3) if type(item) in (int, float) \
            and math.isfinite(float(item)) and float(item) >= 0 else None
    for key in ("active_stage", "active_scanner_stage"):
        result[key] = _safe_stage(value.get(key))
        wall = value.get(f"{key}_wall_seconds")
        result[f"{key}_wall_seconds"] = round(float(wall), 6) if type(wall) in (int, float) \
            and math.isfinite(float(wall)) and float(wall) >= 0 else None
    stages = value.get("duration_stages")
    result["duration_stages"] = sorted({
        item for item in stages if isinstance(item, str) and item in _KNOWN_DIAGNOSTIC_STAGES
    }) if isinstance(stages, list) else []
    for source_key, target_key in (("duration_wall_seconds", "duration_wall_seconds"),
                                   ("duration_cpu_seconds", "duration_cpu_seconds")):
        source = value.get(source_key)
        result[target_key] = {
            metric: round(float(item), 6)
            for metric, item in source.items()
            if isinstance(metric, str) and metric in _KNOWN_DIAGNOSTIC_STAGES
            and type(item) in (int, float) and math.isfinite(float(item)) and float(item) >= 0
        } if isinstance(source, Mapping) else {}
    counter = value.get("serialization_counter_total")
    result["serialization_counter_total"] = counter if type(counter) is int and counter >= 0 else 0
    return result


def _safe_stage(value: object) -> str | None:
    return value if isinstance(value, str) and value in _KNOWN_DIAGNOSTIC_STAGES else None


def _diagnostic_stage_value(value: object, field: str) -> tuple[str | None, float | None, bool]:
    if not isinstance(value, Mapping):
        return None, None, False
    name = value.get("name")
    if name is not None and not isinstance(name, str):
        return None, None, False
    wall = value.get(field)
    if wall is None:
        return _safe_stage(name), None, True
    number = _finite_nonnegative(wall)
    return _safe_stage(name), number, number is not None


def _sanitize_diagnostics(diagnostics: object | None) -> tuple[dict[str, object], bool, str | None]:
    """Reduce the known diagnostics snapshot to a fixed, public evidence shape."""
    if diagnostics is None:
        return _empty_diagnostics(False), True, "diagnostics_unavailable"
    if not isinstance(diagnostics, Mapping):
        return _empty_diagnostics(), False, "malformed_diagnostics"
    if diagnostics.get("schema") != _DIAGNOSTIC_SCHEMA:
        return _empty_diagnostics(), False, "malformed_diagnostics"

    result = _empty_diagnostics(True)
    cpu_values: list[float] = []
    samples = diagnostics.get("samples", [])
    if not isinstance(samples, list) or not all(isinstance(sample, Mapping) for sample in samples):
        return _empty_diagnostics(), False, "malformed_diagnostics"
    current = diagnostics.get("current", {})
    if current is not None and not isinstance(current, Mapping):
        return _empty_diagnostics(), False, "malformed_diagnostics"
    # ``current`` is the only CPU evidence used for classification. Retained
    # samples are historical and cannot establish causality for this probe.
    cpu_source = current if isinstance(current, Mapping) else {}
    for field in ("process_cpu_percent_one_core", "cgroup_cpu_percent_one_core"):
        if field not in cpu_source:
            continue
        value = cpu_source[field]
        if value is None:
            continue
        number = _finite_nonnegative(value)
        if number is None:
            return _empty_diagnostics(), False, "malformed_diagnostics"
        cpu_values.append(number)
    if cpu_values:
        result["sample_count"] = len(samples)
        result["cpu_average_percent_one_core"] = round(sum(cpu_values) / len(cpu_values), 3)
        result["cpu_peak_percent_one_core"] = round(max(cpu_values), 3)

    for key, output_key, field in (
        ("active_stage", "active_stage", "wall_seconds"),
        ("active_scanner_stage", "active_scanner_stage", "wall_seconds"),
    ):
        if key not in diagnostics:
            continue
        name, wall, valid = _diagnostic_stage_value(diagnostics[key], field)
        if not valid:
            return _empty_diagnostics(), False, "malformed_diagnostics"
        result[output_key] = name
        result[f"{output_key}_wall_seconds"] = wall

    duration_wall: dict[str, float] = {}
    duration_cpu: dict[str, float] = {}

    def add_duration(metric: object, values: object, *, active: bool = False) -> bool:
        if not isinstance(metric, str) or metric not in _KNOWN_DIAGNOSTIC_STAGES:
            return True
        if not isinstance(values, Mapping):
            return False
        wall_key = "max_wall_seconds" if active else "total_wall_seconds"
        wall_value = values.get(wall_key)
        cpu_value = values.get("total_cpu_seconds")
        if wall_value is not None:
            wall = _finite_nonnegative(wall_value)
            if wall is None:
                return False
            duration_wall[metric] = max(duration_wall.get(metric, 0.0), wall)
        if cpu_value is not None:
            cpu = _finite_nonnegative(cpu_value)
            if cpu is None:
                return False
            duration_cpu[metric] = max(duration_cpu.get(metric, 0.0), cpu)
        return True

    for field, active in (("durations", False), ("active_stages", True)):
        values = diagnostics.get(field, {})
        if values is not None and not isinstance(values, Mapping):
            return _empty_diagnostics(), False, "malformed_diagnostics"
        for metric, item in values.items() if isinstance(values, Mapping) else ():
            if not add_duration(metric, item, active=active):
                return _empty_diagnostics(), False, "malformed_diagnostics"

    for sample in samples:
        window = sample.get("stage_window")
        if window is None:
            continue
        if not isinstance(window, Mapping):
            return _empty_diagnostics(), False, "malformed_diagnostics"
        metrics = window.get("metrics", {})
        if metrics is not None and not isinstance(metrics, Mapping):
            return _empty_diagnostics(), False, "malformed_diagnostics"
        for metric, item in metrics.items() if isinstance(metrics, Mapping) else ():
            if not add_duration(metric, item):
                return _empty_diagnostics(), False, "malformed_diagnostics"

    counters = diagnostics.get("counters", {})
    if counters is not None and not isinstance(counters, Mapping):
        return _empty_diagnostics(), False, "malformed_diagnostics"
    serialization_total = 0
    for metric in _SERIALIZATION_STAGES:
        if not isinstance(counters, Mapping) or metric not in counters:
            continue
        value = counters[metric]
        if type(value) is not int or value < 0:
            return _empty_diagnostics(), False, "malformed_diagnostics"
        serialization_total += value

    result["duration_wall_seconds"] = {
        metric: round(duration_wall[metric], 6) for metric in sorted(duration_wall)
    }
    result["duration_cpu_seconds"] = {
        metric: round(duration_cpu[metric], 6) for metric in sorted(duration_cpu)
    }
    result["duration_stages"] = sorted(set(duration_wall) | set(duration_cpu))
    result["serialization_counter_total"] = serialization_total
    return result, True, None


def _request_evidence(records: object) -> tuple[dict[str, object], bool, str | None]:
    if isinstance(records, FixedGetSampler):
        records = records.last_records
    if isinstance(records, Mapping):
        records = records.get("samples")
    if not isinstance(records, list) or not records:
        return {}, False, "malformed_request_evidence"

    after: list[Mapping[str, object]] = []
    phases: dict[int, set[str]] = {}
    endpoints: dict[int, str] = {}
    for record in records:
        if not isinstance(record, Mapping):
            return {}, False, "malformed_request_evidence"
        if record.get("schema") != "incoming-recovery-observer-sample.v1" \
                or record.get("event") != "get":
            return {}, False, "malformed_request_evidence"
        index = record.get("request_index")
        phase = record.get("phase")
        endpoint = record.get("endpoint_class")
        if type(index) is not int or index < 0 or not isinstance(phase, str) \
                or phase not in _ARTIFACT_PHASES or not isinstance(endpoint, str) \
                or endpoint not in _ENDPOINT_CLASSES:
            return {}, False, "malformed_request_evidence"
        index_phases = phases.setdefault(index, set())
        if phase in index_phases or (index in endpoints and endpoints[index] != endpoint):
            return {}, False, "malformed_request_evidence"
        index_phases.add(phase)
        endpoints[index] = endpoint
        if phase != "after":
            continue
        outcome = record.get("outcome")
        if not isinstance(outcome, str) or outcome not in {"success", "failure", "capture_failure"}:
            return {}, False, "malformed_request_evidence"
        latency = record.get("request_latency_ms")
        if latency is None:
            return {}, False, "malformed_request_evidence"
        safe_latency = _finite_nonnegative(latency)
        if safe_latency is None or safe_latency > _MAX_REQUEST_LATENCY_MS:
            return {}, False, "malformed_request_evidence"
        after.append(record)
        if outcome == "success":
            if "error" in record or "capture_failure" in record:
                return {}, False, "malformed_request_evidence"
        elif outcome == "failure":
            error = record.get("error")
            if not isinstance(error, Mapping) or error.get("schema") != "incoming-recovery-observer-error.v1":
                return {}, False, "malformed_request_evidence"
            error_type = error.get("error_type")
            if not isinstance(error_type, str) or error_type not in _ARTIFACT_ERROR_TYPES:
                return {}, False, "malformed_request_evidence"
            status = error.get("status_code")
            if status is not None and (type(status) is not int or not 100 <= status <= 599):
                return {}, False, "malformed_request_evidence"
            if "capture_failure" in record:
                return {}, False, "malformed_request_evidence"
        else:
            capture_failure = record.get("capture_failure")
            if not isinstance(capture_failure, Mapping) \
                    or capture_failure.get("schema") != "incoming-recovery-observer-capture-failure.v1" \
                    or capture_failure.get("kind") != "artifact_sink_failure" \
                    or not isinstance(capture_failure.get("phase"), str):
                return {}, False, "malformed_request_evidence"

    if not after or sorted(phases) != list(range(len(phases))):
        return {}, False, "malformed_request_evidence"
    # ``FixedGetSampler.sample`` deliberately returns only post-request
    # records, while its durable artifact contains both boundaries.  Accept
    # either representation, but reject a mixed/partial artifact.
    phase_shapes = set(tuple(sorted(value)) for value in phases.values())
    if phase_shapes not in ({("after",)}, {("after", "before")}):
        return {}, False, "malformed_request_evidence"

    latencies = [round(float(record["request_latency_ms"]), 3) for record in after]
    failures = [record for record in after if record.get("outcome") != "success"]
    failure_types = []
    for record in failures:
        error = record.get("error")
        if isinstance(error, Mapping) and isinstance(error.get("error_type"), str):
            failure_types.append(error["error_type"])
    unique_failures = set(failure_types)
    if len(unique_failures) == 1:
        failure_reason = next(iter(unique_failures))
    elif unique_failures:
        failure_reason = "mixed_request_failure"
    else:
        failure_reason = "capture_failure" if failures else None
    return {
        "sample_count": len(after),
        "success_count": sum(record.get("outcome") == "success" for record in after),
        "failure_count": len(failures),
        "auth_error_count": failure_types.count("auth_error"),
        "timeout_count": failure_types.count("timeout"),
        "failure_reason": failure_reason,
        "max_latency_ms": round(max(latencies), 3),
        "p95_latency_ms": _percentile(latencies),
        "endpoint_classes": sorted({record["endpoint_class"] for record in after}),
    }, True, None


def _inconclusive(reason: str, request: Mapping[str, object] | None = None,
                  diagnostics: Mapping[str, object] | None = None) -> Mapping[str, object]:
    safe_reason = reason if reason in _FAILURE_REASONS else "malformed_request_evidence"
    return {
        "schema": _DISCRIMINATOR_SCHEMA,
        "classification": "inconclusive",
        "reason": safe_reason,
        "request": dict(request or {}),
        "diagnostics": dict(diagnostics or _empty_diagnostics()),
    }


def discriminate_api_responsiveness(
    records: object, diagnostics: object | None = None,
) -> Mapping[str, object]:
    """Classify a fixed authenticated GET probe against sanitized diagnostics.

    This function is deliberately total: malformed or incomplete evidence
    yields ``inconclusive`` and never causes an operational decision from
    untrusted input. Auth failures and timeouts remain separate in ``reason``.
    """
    request, request_valid, request_reason = _request_evidence(records)
    if not request_valid:
        return _inconclusive(request_reason or "malformed_request_evidence")
    safe_diagnostics, diagnostics_valid, diagnostics_reason = _sanitize_diagnostics(diagnostics)
    if not diagnostics_valid:
        return _inconclusive(diagnostics_reason or "malformed_diagnostics", request, safe_diagnostics)

    failure_reason = request.get("failure_reason")
    if failure_reason is not None:
        return _inconclusive(str(failure_reason), request, safe_diagnostics)
    if diagnostics_reason == "diagnostics_unavailable" and request["max_latency_ms"] >= _SLOW_REQUEST_LATENCY_MS:
        return _inconclusive("diagnostics_unavailable", request, safe_diagnostics)

    max_latency = float(request["max_latency_ms"])
    slow = max_latency >= _SLOW_REQUEST_LATENCY_MS
    if not slow:
        return {
            "schema": _DISCRIMINATOR_SCHEMA,
            "classification": "responsive",
            "reason": "request_latency_within_bound",
            "request": dict(request),
            "diagnostics": dict(safe_diagnostics),
        }

    # A failed artifact boundary is a direct signal that observer work altered
    # the probe. It is evaluated before application-side diagnoses.
    if request.get("failure_count", 0) and request.get("failure_reason") == "capture_failure":
        classification = "observer_interference"
        reason = "capture_failure"
    else:
        active_stage = safe_diagnostics.get("active_stage")
        active_scanner_stage = safe_diagnostics.get("active_scanner_stage")
        active_stages = set()
        raw_active_stages = diagnostics.get("active_stages") if isinstance(diagnostics, Mapping) else None
        if isinstance(raw_active_stages, Mapping):
            for name, values in raw_active_stages.items():
                if name not in _KNOWN_DIAGNOSTIC_STAGES or not isinstance(values, Mapping):
                    continue
                count = values.get("count")
                wall = values.get("max_wall_seconds")
                if type(count) is int and count > 0 and type(wall) in (int, float) \
                        and math.isfinite(float(wall)) and float(wall) >= _ACTIVE_STAGE_WALL_SECONDS:
                    active_stages.add(name)
        scan_signal = active_scanner_stage in _SCAN_STAGES or bool(active_stages & _SCAN_STAGES)
        serialization_signal = (
            bool(active_stages & _SERIALIZATION_STAGES)
            or active_stage in _SERIALIZATION_STAGES
        )
        cpu_peak = safe_diagnostics.get("cpu_peak_percent_one_core")
        active_wall = safe_diagnostics.get("active_stage_wall_seconds")
        lock_signal = (
            isinstance(active_stage, str)
            and active_stage not in _SCAN_STAGES
            and active_stage not in _SERIALIZATION_STAGES
            and type(active_wall) in (int, float)
            and float(active_wall) >= _ACTIVE_STAGE_WALL_SECONDS
            and (cpu_peak is None or float(cpu_peak) <= _LOW_CPU_PERCENT)
        )
        lock_signal = lock_signal or bool(active_stages & _LOCK_STAGES)
        if serialization_signal:
            classification, reason = "model_serialization_or_sse", "serialization_stage_or_counter"
        elif scan_signal:
            classification, reason = "scan_traversal_or_intake", "scan_stage_or_duration"
        elif type(cpu_peak) in (int, float) and float(cpu_peak) >= _HIGH_CPU_PERCENT:
            classification, reason = "likely_gil_or_cpu", "high_cpu_with_slow_request"
        elif lock_signal:
            classification, reason = "lock_wait_or_hold", "long_active_stage_with_low_cpu"
        else:
            classification, reason = "inconclusive", "slow_without_signal"

    return {
        "schema": _DISCRIMINATOR_SCHEMA,
        "classification": classification,
        "reason": reason,
        "request": dict(request),
        "diagnostics": dict(safe_diagnostics),
    }


classify_api_responsiveness = discriminate_api_responsiveness


SequentialGetSampler = FixedGetSampler
SynchronousGetSampler = FixedGetSampler


def sample_gets(
    get: Callable[[str], object], paths: Sequence[str], artifact_sink: object | None = None,
) -> list[Mapping[str, object]]:
    return FixedGetSampler(paths, artifact_sink).sample(get)

def queue_path(file_name: str, file_id: str, path_pair_id: str) -> str:
    if not all(isinstance(value, str) and value for value in (file_name, file_id, path_pair_id)):
        raise ObserverSchemaError("queue identity must contain non-empty strings")
    return "/server/command/queue/{}?{}".format(
        quote(file_name, safe=""), urlencode({"file_id": file_id, "path_pair_id": path_pair_id}))


@dataclass
class QueueGate:
    target_pair_id: str
    target_pair_name: str
    target_root_id: str
    target_root_name: str
    expected_pair_local_path: str | None = None
    expected_root_relative_path: str | None = None
    require_pending_transfer: bool = False
    require_remote_only: bool = False
    passed: bool = False
    scan_lifecycle: Mapping[str, object] | None = None
    last_queue_evidence: Mapping[str, object] | None = None
    first_failure_evidence: Mapping[str, object] | None = None
    queue_attempted: bool = False
    artifact_sink: object | None = None
    artifact_path: str | os.PathLike[str] | None = None
    attempt_state_path: str | os.PathLike[str] | None = None
    capture_failure: Mapping[str, object] | None = None
    expected_explicitly_stopped: bool = False

    def _consume_durable_attempt(self) -> None:
        if self.attempt_state_path is None:
            return
        path = Path(self.attempt_state_path)
        try:
            descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except FileExistsError as exc:
            raise ObserverSchemaError("Queue durable attempt is already consumed") from exc
        try:
            with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
                handle.write('{"schema":"incoming-recovery-queue-attempt.v1","state":"queue_attempt_started"}\n')
                handle.flush()
                os.fsync(handle.fileno())
            if os.name == "posix":
                directory = os.open(str(path.parent), os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
                try:
                    os.fsync(directory)
                finally:
                    os.close(directory)
        except Exception as exc:
            # Never remove an exclusive marker after any persistence failure.
            # An incomplete marker is intentionally consumed and makes a
            # restart fail closed rather than risking a second Queue POST.
            raise ObserverCaptureError("Queue durable attempt marker persistence failed") from exc

    def __post_init__(self) -> None:
        if (type(self.require_pending_transfer) is not bool
                or type(self.require_remote_only) is not bool
                or type(self.expected_explicitly_stopped) is not bool):
            raise ObserverSchemaError("Queue lifecycle mode must be boolean")
        if self.require_pending_transfer and self.require_remote_only:
            raise ObserverSchemaError("Queue lifecycle modes are mutually exclusive")
        if self.artifact_sink is not None and self.artifact_path is not None:
            raise ValueError("provide artifact_sink or artifact_path, not both")
        if self.artifact_path is not None:
            self.artifact_sink = JsonArtifactSink(self.artifact_path)
        elif isinstance(self.artifact_sink, (str, os.PathLike)):
            self.artifact_sink = JsonArtifactSink(self.artifact_sink)

    def _persist(self, artifact: Mapping[str, object], phase: str) -> bool:
        try:
            _persist_artifact(self.artifact_sink, artifact)
        except Exception:
            # Do not let a diagnostic sink replace the application/API failure.
            self.capture_failure = {
                "schema": "incoming-recovery-observer-capture-failure.v1",
                "phase": phase, "kind": "artifact_sink_failure",
            }
            return False
        return True

    def preflight(self, get: Callable[[str], object]) -> Mapping[str, object]:
        """Validate the live API envelopes with GET-only transport; never sends Queue."""
        self.passed = False
        try:
            pairs = path_pairs(get("/server/path-pairs"))
            pair = next((item for item in pairs if item.get("id") == self.target_pair_id), None)
            if pair is None or pair.get("name") != self.target_pair_name or pair.get("auto_queue") is not False:
                raise ObserverSchemaError("target pair is not isolated")
            if self.expected_pair_local_path is not None and pair.get("local_path") != self.expected_pair_local_path:
                raise ObserverSchemaError("target pair local path changed")
            if any(item.get("auto_queue") is True for item in pairs):
                raise ObserverSchemaError("a competing pair has AutoQueue enabled")
            if autoqueue_enabled(get("/server/config/get")):
                raise ObserverSchemaError("global AutoQueue is enabled")
            scan_lifecycle = scan_authority_evidence(get("/server/model/v1/summary"))
            roots = model_roots(get("/server/model/v1/pairs/{}/roots?limit=200".format(quote(self.target_pair_id, safe=""))))
            root = next((item for item in roots if str(item.get("file_id")) == self.target_root_id), None)
            if root is None or root.get("name") != self.target_root_name:
                raise ObserverSchemaError("target root identity changed")
            if self.expected_root_relative_path is not None and root.get("full_path") != self.expected_root_relative_path:
                raise ObserverSchemaError("target root relative path changed")
            if self.require_pending_transfer or self.require_remote_only:
                expected_flags = {
                    "remote_present": True,
                    "remote_has_transferable_content": True,
                    "complete_local_coverage": False,
                    "final_move_succeeded": False,
                    "explicitly_stopped": self.expected_explicitly_stopped,
                }
                expected_flags["local_present"] = not self.require_remote_only
                for field_name, expected_value in expected_flags.items():
                    if root.get(field_name) is not expected_value:
                        raise ObserverSchemaError("target lifecycle is not queue-ready: {}".format(field_name))
                if self.expected_explicitly_stopped and (
                    root.get("state") != "default" or root.get("is_stoppable") is not False
                ):
                    raise ObserverSchemaError("target stopped state is not canonical")
            status = controller_status(get("/server/status"))
            # Keep identities only in process memory; the persisted packet is redacted.
            evidence = {"pair_id": self.target_pair_id, "root_found": True,
                        "root_state": root.get("state"),
                        "controller_keys": sorted(str(key) for key in status.keys()),
                        "scan_lifecycle": scan_lifecycle}
            json.dumps(evidence, sort_keys=True)
            self.scan_lifecycle = scan_lifecycle
            captured = self._persist({
                "schema": "incoming-recovery-observer-event.v1", "event": "preflight",
                "outcome": "success", "target_verified": True, "root_verified": True,
                "evidence": evidence,
            }, "preflight_success")
            if not captured:
                raise ObserverSchemaError("preflight artifact capture failed")
            self.passed = True
            return evidence
        except Exception as exc:
            # Preserve the original API/schema failure for the caller after capture.
            self._persist({
                "schema": "incoming-recovery-observer-event.v1", "event": "preflight",
                "outcome": "failure", "error": error_artifact(exc),
            }, "preflight_failure")
            raise

    def queue(self, send: Callable[[str], object]) -> object:
        if not self.passed:
            raise ObserverSchemaError("Queue blocked until preflight passes")
        if self.queue_attempted:
            raise ObserverSchemaError("Queue already attempted for this gate")
        # Set before invoking the injected transport so re-entry or any exception
        # cannot cause a second POST, including after a repeated preflight.
        self.queue_attempted = True
        try:
            self._consume_durable_attempt()
            if not self._persist({"schema": "incoming-recovery-observer-event.v1", "event": "queue_attempt_started", "outcome": "success"}, "queue_attempt_started"):
                raise ObserverCaptureError("Queue attempt marker capture failed")
        except Exception:
            raise
        try:
            response = send(queue_path(self.target_root_name, self.target_root_id, self.target_pair_id))
        except HTTPError as exc:
            try:
                body = exc.read()
            except Exception:
                body = b""
            self.last_queue_evidence = {
                **queue_response_evidence(exc.code, body),
                "scan_lifecycle": self.scan_lifecycle,
            }
            if self.first_failure_evidence is None:
                self.first_failure_evidence = self.last_queue_evidence
            self._persist({
                "schema": "incoming-recovery-observer-event.v1", "event": "queue",
                "outcome": "failure", "first_failure": self.first_failure_evidence is self.last_queue_evidence,
                "queue_evidence": self.last_queue_evidence,
            }, "queue_failure")
            raise
        except Exception as exc:
            self.last_queue_evidence = {
                "schema": "incoming-recovery-queue-error.v1", "kind": "queue_error",
                "error_type": _safe_error_type(exc), "scan_lifecycle": self.scan_lifecycle,
            }
            transport_timing = getattr(exc, "queue_transport_timing", None)
            if isinstance(transport_timing, Mapping):
                self.last_queue_evidence["transport_timing"] = transport_timing
            if self.first_failure_evidence is None:
                self.first_failure_evidence = self.last_queue_evidence
            self._persist({
                "schema": "incoming-recovery-observer-event.v1", "event": "queue",
                "outcome": "failure", "first_failure": self.first_failure_evidence is self.last_queue_evidence,
                "failure": self.last_queue_evidence,
            }, "queue_failure")
            raise
        if isinstance(response, tuple):
            raise ObserverSchemaError("Queue transport tuple is incompatible; return QueueTransportResponse")
        status = getattr(response, "status", getattr(response, "code", None))
        if type(status) is not int or not 100 <= status <= 599:
            raise ObserverSchemaError("Queue transport did not return a status-bearing response")
        body = getattr(response, "body", b"")
        if not isinstance(body, bytes):
            raise ObserverSchemaError("Queue transport response body must be bytes")
        self.last_queue_evidence = {
            **queue_response_evidence(status, body),
            "scan_lifecycle": self.scan_lifecycle,
        }
        transport_timing = getattr(response, "transport_timing", None)
        if isinstance(transport_timing, Mapping):
            self.last_queue_evidence["transport_timing"] = transport_timing
        status_failure = not 200 <= status < 300
        first_failure = False
        if status_failure:
            if self.first_failure_evidence is None:
                self.first_failure_evidence = self.last_queue_evidence
                first_failure = True
            self._persist({
                "schema": "incoming-recovery-observer-event.v1", "event": "queue",
                "outcome": "failure", "first_failure": first_failure,
                "queue_evidence": self.last_queue_evidence,
            }, "queue_failure")
        else:
            self._persist({
                "schema": "incoming-recovery-observer-event.v1", "event": "queue",
                "outcome": "success", "queue_evidence": self.last_queue_evidence,
            }, "queue_success")
        return response
