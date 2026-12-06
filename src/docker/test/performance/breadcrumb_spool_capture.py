"""Evidence-only, descriptor-relative reader for the durable breadcrumb spool.

The reader is deliberately a small Linux primitive.  It never creates, writes,
renames, or deletes anything below the application spool.  A verified directory
descriptor is the authority for all spool reads; the path accepted by the
constructor is only a compatibility convenience for opening that descriptor.
"""
from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass
import hashlib
import json
import math
import os
from pathlib import Path
import re
import stat
import time
from typing import Mapping

from incoming_recovery_observer import (
    JsonArtifactSink, ObserverCaptureError, _sanitize_active_owner_progress, _sanitize_artifact, _sanitize_numeric_progress,
)


_ACTIVE_NAME = "breadcrumbs.jsonl"
_HEALTH_NAME = "breadcrumbs.health.json"
_MARKER_NAME = "breadcrumbs.health.invalid"
_ROTATED_NAME = re.compile(r"^breadcrumbs-(\d+)-(\d+)\.jsonl$")
_MAX_HEALTH_BYTES = 256 * 1024
_READ_CHUNK_BYTES = 8192

# These are the fields emitted by the maintained breadcrumb producers.  The
# reader intentionally does not copy arbitrary metadata, message text, or
# labels into the evidence artifact.
_CATEGORIES = frozenset(
    {
        "queue.lifecycle", "queue.admission", "queue.executor", "queue.authority",
        "queue.readiness", "queue.exclusion", "model.lifecycle", "model.progress", "model.candidate", "model_page_snapshot",
        "model.publication", "model.finalization", "model.root_progress", "model.progress.owners", "lifecycle.persist", "status",
        "transfer.lftp", "transfer.lftp.executor", "transfer.lftp.membership",
        "transfer.lftp.status", "transfer.stop", "scan.authority", "scan.adoption", "scan.failure",
        "scan.result", "scan.terminal_publication", "scan.lifecycle", "scan.root_shape", "final_move.publication",
        "finalization.child", "controller", "scanner_process", "lftp.sidecar",
        "lftp.command", "lftp.status", "completion.gate", "transfer.lftp.command", "root.progress",
    }
)
_SOURCES = frozenset(
    {"controller", "model_updater", "model_builder", "status", "scanner", "scanner_process", "lftp", "web", "system", "root_progress"}
)
_EVENT_TYPES = frozenset(
    {"queue", "callback", "status", "completion", "progress", "state_transition", "failure", "diagnostic", "breadcrumb"}
)
_STAGES = frozenset(
    {
        "root_progress_numeric_status", "root_progress_numeric_builder", "root_progress_numeric_builder_leaf",
        "root_progress_numeric_publication", "root_progress_numeric_json", "root_progress_numeric_sse",
        "admission", "dispatch", "publication", "terminal", "queue_lifecycle", "queue_authority_handoff",
        "queue_readiness", "queue_ingress", "queue_exclusion", "model", "model_progress", "model_delta", "model_update",
        "model_publication", "model_summary", "model_finalization", "scan", "scan_adoption", "scan_authority",
        "model_arbitration", "model_builder_input_arbitration", "remote_scanner_stream",
        "scan_accumulator", "extract", "controller", "controller_boundary", "persist_transaction", "lifecycle",
        "completion_gate", "final_move_publication", "finalization_child", "transfer_stop", "command",
        "lftp_executor", "lftp_sidecar_validation", "lftp_path_pair_annotation", "lftp_status_poll",
        "lftp_command_boundary", "scoped_model_stream", "retirement_cleanup", "path_pair_runtime",
        "root_progress_status", "completion_gate", "model_builder_local_root_proof_transition", "persist_authority", "ordinary", "refresh", "finish", "transfer", "model_page_snapshot",
    }
)
_LEVELS = frozenset({"info", "warning", "error", "critical", "debug"})
_NUMERIC_KEYS = frozenset(
    {
        "attempt", "accepted", "age_ms", "bytes", "bytes_done", "bytes_total", "completed", "count",
        "duration_ms", "elapsed_ms", "expected_size", "files", "files_done", "files_total", "generation",
        "matched", "pending", "percent", "processed", "progress", "queue_depth", "retries", "scanned",
        "size", "status_code", "total", "transferred", "unknown", "unresolved", "version", "written",
    }
)
_HEALTH_COUNTERS = (
    "lost", "critical_lost", "normal_lost", "unknown", "unresolved", "writer_failures", "flush_failures",
    "partial_write_failures", "health_publish_failures", "retention_prune_failures",
    "upstream_critical_ingress_rejected", "upstream_normal_ingress_rejected",
)

_QUEUE_LIFECYCLE_EVENTS = frozenset({
    "queue_admitted", "executor_start", "executor_return", "executor_error", "lftp_child", "status_membership",
    "root_default", "queue_retired", "controller_force_close", "operation_scheduled", "operation_retired",
})
_QUEUE_LIFECYCLE_PHASES = frozenset({
    "admission", "executor", "lftp", "status", "publication", "retirement", "teardown", "precheck", "drain",
    "send", "prompt", "connecting", "error_recovery", "unknown",
})
_QUEUE_LIFECYCLE_OUTCOMES = frozenset({
    "accepted", "entered", "returned", "success", "observed", "present", "absent", "ambiguous", "published",
    "retired", "scheduled", "error", "unknown",
})
_QUEUE_LIFECYCLE_ERRORS = frozenset({
    "none", "eof", "exit", "signal", "timeout", "command_error", "parser_error", "terminal_backlog",
    "unhealthy_snapshot", "unknown",
})
_QUEUE_LIFECYCLE_BOUNDARIES = frozenset({
    "queue_admission", "executor", "retirement", "lftp_command", "status_membership", "root_publication",
    "queue_retirement", "teardown",
})
_QUEUE_LIFECYCLE_ENUMS = {
    "status_health": frozenset({"healthy", "unhealthy", "unknown"}),
    "membership": frozenset({"present", "absent", "ambiguous", "unknown"}),
    "status_parse": frozenset({"accepted_empty", "unknown"}),
    "status_result_shape": frozenset({"empty_or_prompt", "queue_done", "job_present", "ambiguous", "parse_error", "unknown"}),
    "status_recovery": frozenset({"none", "connection_grace", "unknown"}),
    "status_state": frozenset({"queued", "running", "none", "unknown"}),
    "membership_reason": frozenset({"filtered", "none", "unknown"}),
    "root_state": frozenset({"default", "unknown"}),
    "coverage": frozenset({"incomplete", "unknown"}),
    "publication_outcome": frozenset({"default_incomplete", "unknown"}),
    "read_buffer_source": frozenset({"public_buffer", "private_buffer", "unavailable"}),
    "duration_bucket": frozenset({"0-4", "5-19", "20-99", "100-499", "500-1999", "2000+", "unknown"}),
    "read_buffer_byte_length_bucket": frozenset({"0", "1-64", "65-1024", "1025-16384", "16385-65536", "65537+", "unknown"}),
    "status_count_bucket": frozenset({"0", "1", "2+", "unknown"}),
    "command_kind": frozenset({"queue", "status", "unknown"}),
    "command_outcome": frozenset({"success", "prompt_timeout", "eof", "error", "unknown"}),
    "reaped": frozenset({"signal", "exit", "alive", "not_alive", "unknown"}),
    "future_state": frozenset({"finalized", "pending", "unknown"}),
}
_QUEUE_LIFECYCLE_JOB_TYPES = frozenset({"mirror", "pget", "get"})
_QUEUE_LIFECYCLE_JOB_CORRELATION = re.compile(r"^lftp-job:[0-9a-f]{16}$")
_QUEUE_LIFECYCLE_POLL_CORRELATION = re.compile(r"^lftp-poll:[0-9a-f]{16}$")
_LFTP_STATUS_POLL_MESSAGE = "lftp_status_poll"
_LFTP_STATUS_MEMBERSHIP_MESSAGE = "lftp_status_membership_transition"
_LFTP_STATUS_AUTHORITY_SCHEMA = "lftp_status_authority.v1"
_LFTP_STATUS_MEMBERSHIP_SCHEMA = "lftp_status_membership.v2"
_LFTP_STATUS_SOURCES = frozenset({
    "cached_error", "cached_idle", "cached_inflight", "cached_retry", "cached_unhealthy",
    "error_empty", "fresh_healthy", "fresh_unhealthy", "inflight_empty", "retry_empty",
    "unhealthy_empty", "unknown",
})
_LFTP_STATUS_OUTCOMES = _LFTP_STATUS_SOURCES | frozenset({"inflight", "fresh_healthy_empty"})
_LFTP_STATUS_PARSER_OUTCOMES = frozenset({
    "complete_success", "blank_empty", "partial_queue", "hard_error", "not_attempted", "unknown",
})
_LFTP_STATUS_FAILURES = frozenset({
    "none", "inflight", "retry_pending", "parser_error", "command_error", "timeout", "eof",
    "terminal_backlog", "unhealthy_snapshot", "unknown",
})
_LFTP_STATUS_FUTURE_STATES = frozenset({"none", "pending", "done", "unknown"})
_LFTP_STATUS_COUNT_MAX = 128
_LFTP_STATUS_MEMBERSHIP_COUNT_MAX = 2048
_QUEUE_READINESS_SCHEMAS = frozenset({"queue_readiness.v1", "queue_readiness.v2"})
_QUEUE_AUTHORITY_INTAKE_SCHEMA = "queue_authority_scan_intake.v1"
_QUEUE_AUTHORITY_INTAKE_DISPOSITIONS = frozenset({
    "aggregate_incomplete", "failed_ignored", "failed_recorded", "failed_scope_empty", "unknown_ignored",
    "invalid_result", "out_of_scope", "pair_token_invalid", "pair_unknown",
    "token_not_fresh", "token_recorded", "unknown_recorded",
})
_QUEUE_READINESS_EVENTS = frozenset({
    "queue_admission", "queue_callback", "queue_dispatch_boundary", "queue_final_decision",
    "queue_http_wait", "queue_model_boundary", "queue_preflight_outcome", "queue_rescan_readiness",
})
_QUEUE_READINESS_PHASES = frozenset({
    "admission", "dispatch_boundary", "entry", "final_decision", "model_boundary", "preflight",
    "rescan_deadline", "rescan_deadline_grace", "rescan_ready", "rescan_request", "rescan_unknown",
    "retained_intent_wait", "wait_return", "unknown",
})
_QUEUE_READINESS_OUTCOMES = frozenset({
    "accepted", "clear", "deferred", "dispatched", "failed", "failure", "pending", "ready",
    "rejected", "success", "timeout", "unknown",
})
_QUEUE_READINESS_ORIGINS = frozenset({"auto_queue", "manual", "unknown"})
_QUEUE_READINESS_REASONS = frozenset({
    "none", "awaiting_scan_publication", "initial_scan_authority_deadline", "comparison_pending",
    "scoped_rescan_token_unknown", "scoped_rescan_request_failed", "scoped_rescan_requested", "unknown",
    "authoritative_local_root", "authoritative_scoped_scan", "collision_equal_scoped_rescan",
    "collision_authority_stale", "collision_not_terminalizable", "collision_preflight_error",
    "collision_deferred_terminal", "collision_authority_unknown", "no_unresolved_collision",
    "duplicate_waiter_coalesced", "idempotent_claim_settlement_pending", "initial_scan_authority_pending",
    "initial_local_scan_failed", "initial_local_scan_unknown", "initial_remote_scan_failed",
    "initial_remote_scan_unknown", "initial_local_scan_session_changed", "initial_remote_scan_session_changed",
    "initial_local_scan_generation_reset", "initial_remote_scan_generation_reset",
    "deferred_intent_waiting",
    "collision_initial_local_scan_failed", "collision_initial_local_scan_unknown",
    "collision_initial_remote_scan_failed", "collision_initial_remote_scan_unknown",
    "collision_initial_local_scan_session_changed", "collision_initial_remote_scan_session_changed",
    "collision_initial_local_scan_generation_reset", "collision_initial_remote_scan_generation_reset",
})
_QUEUE_READINESS_BOOLEANS = frozenset({"ready"})
_QUEUE_READINESS_BOOLEAN_FIELDS = frozenset({
    "accepted", "already_active", "already_dispatched", "collision_terminalizable", "collision_unresolved",
    "collision_claim_present", "collision_future_present",
    "dispatch_attempted", "exclusions_present", "explicit_stop", "is_dir", "local_reconciled",
    "intent_retired", "intent_settlement_succeeded", "intent_was_present",
    "local_root_scan_proof_current", "operation_sequence_present", "path_pair_scope_configured",
    "queue_depth_known", "remote_available", "remote_reconciled", "retry_after_ambiguity",
    "stop_boundary", "transferable_remote_content", "unknown_local_overlay",
})
_QUEUE_READINESS_EXTRA_ENUMS = {
    "collision_gate": frozenset({
        "owner_identity", "root_resolution", "safe_roots", "authority", "snapshot", "mount_boundary",
        "relative_path", "candidate_path", "source_signature", "destination_signature", "temp_artifact",
        "source_identity", "remote_signature", "byte_budget", "retained_batch", "remote_token",
        "revalidation", "scoped_rescan", "claim_owner", "settlement", "cached_conflict", "claim",
    }),
    "collision_snapshot": frozenset({"unknown", "not_tuple", "empty", "over_limit", "valid"}),
    "collision_source_kind": frozenset({"unknown", "file", "absent", "directory"}),
    "collision_exception": frozenset({"none", "missing", "type", "not_regular", "permission", "filesystem", "shape", "other"}),
    "collision_claim_step": {"not_started", "busy", "reserve", "preclaim_source", "preclaim_destination", "sidecar_create", "claim_rename", "claim_sync", "postclaim_source", "postclaim_destination", "postclaim_source_validation", "postclaim_destination_validation", "restore_rename", "restore_sync", "sidecar_cleanup", "cache_key", "executor_create", "executor_submit", "executor_callbacks"},
    "collision_claim_exception": {"none", "missing", "type", "permission", "filesystem", "other"},
    "collision_claim_cleanup": {"not_attempted", "pending", "completed", "failed"},
    "collision_claim_restore": {"not_attempted", "pending", "completed", "failed"},
    "decision_boundary": frozenset({"scan_authority"}),
    "decision": frozenset({"defer"}),
    "collision_observation": frozenset({"absent", "not_applicable", "present", "unknown"}),
    "dispatch_mode": frozenset({"async", "sync"}),
    "local_scope_basis": frozenset({"pair", "selected_root"}),
    "intent_phase": frozenset({"collision", "initial_rescan", "none", "rescan"}),
}
_QUEUE_SCAN_FAILURE_SIDES = frozenset({"local", "remote", "unknown"})
_QUEUE_SCAN_FAILURE_KINDS = frozenset({"failed", "unknown"})
_QUEUE_SCAN_FAILURE_SCOPES = frozenset({"targeted", "non_targeted", "unknown"})
_QUEUE_SCAN_GENERATION_RELATIONS = frozenset({"newer", "equal", "older", "unknown"})
_QUEUE_FAILURE_GENERATION_SOURCES = frozenset({"pair", "aggregate_compatibility", "unknown"})
_QUEUE_FAILURE_IGNORED_REASONS = frozenset({"missing", "invalid", "older", "equal", "session_mismatch"})
_QUEUE_FRESH_ROOT_RESULTS = frozenset({"accepted", "rejected", "unknown"})
_QUEUE_FRESH_ROOT_REASONS = frozenset({
    "accepted", "root_shape", "remote_not_ready", "builder_reader_unavailable",
    "overlay_unknown_unavailable", "overlay_not_unknown", "scan_reader_unavailable",
    "scan_snapshot_unknown", "source_absent", "source_shape_unknown", "run_mismatch",
    "below_work_floor", "ahead_of_process", "builder_proof_mismatch", "inspection_error",
    "baseline_unavailable", "baseline_run_mismatch", "baseline_not_newer", "unknown",
})
_QUEUE_ROOT_PROOF_GATES = frozenset({
    "invalid_root", "no_active_generation", "no_current_outcome", "outcome_generation_mismatch",
    "root_outcome_missing", "root_outcome_invalid", "root_incomplete", "confirmed_delete",
    "source_absent", "source_shape", "accepted",
})
_QUEUE_ROOT_PROOF_GATE_BOOLEANS = (
    "root_final_complete", "root_staging_complete", "source_root_present", "source_root_matches",
)
_QUEUE_ROOT_PROOF_GATE_GENERATIONS = (
    "active_generation", "outcome_generation", "confirmed_delete_generation",
)
_QUEUE_FRESH_ROOT_FLOOR_RELATIONS = frozenset({"at_or_above", "below", "unknown"})
_QUEUE_FRESH_ROOT_PROCESS_RELATIONS = frozenset({"at_or_below", "ahead", "unknown"})
_QUEUE_SCAN_FAILURE_INTEGER_MAX = 2**63 - 1
_QUEUE_NESTED_DIAGNOSTIC_FIELDS = {
    "scan_failure": (
        {"side": _QUEUE_SCAN_FAILURE_SIDES, "kind": _QUEUE_SCAN_FAILURE_KINDS,
         "scope": _QUEUE_SCAN_FAILURE_SCOPES, "generation_vs_baseline": _QUEUE_SCAN_GENERATION_RELATIONS,
         "failure_generation_source": _QUEUE_FAILURE_GENERATION_SOURCES,
         "failure_generation_vs_baseline": _QUEUE_SCAN_GENERATION_RELATIONS,
         "failure_ignored_reason": _QUEUE_FAILURE_IGNORED_REASONS},
        ("target_covered", "terminal", "recoverable", "run_matches_baseline"),
        ("result_generation", "failure_generation", "baseline_generation"),
    ),
    "fresh_root_proof": (
        {"result": _QUEUE_FRESH_ROOT_RESULTS, "reason": _QUEUE_FRESH_ROOT_REASONS,
         "root_vs_work_floor": _QUEUE_FRESH_ROOT_FLOOR_RELATIONS,
         "root_vs_process_generation": _QUEUE_FRESH_ROOT_PROCESS_RELATIONS,
         "generation_vs_baseline": _QUEUE_SCAN_GENERATION_RELATIONS},
        ("root_shape_ok", "remote_ready", "overlay_unknown", "source_present",
         "run_matches_current", "builder_proof_matches_source", "run_matches_baseline"),
        ("process_generation", "effective_work_floor", "root_generation"),
    ),
    "deferred_intent": (
        {"phase": frozenset({"collision", "rescan", "initial_rescan", "unknown"}),
         "reason": frozenset({
             "not_requested", "fence_unknown", "token_store_unknown", "remote_process_mismatch",
             "local_ack_missing", "local_ack_invalid", "local_run_mismatch", "local_ack_newer",
             "local_ack_equal", "local_ack_older", "remote_ack_missing", "remote_ack_invalid",
             "remote_run_mismatch", "remote_ack_newer", "remote_ack_equal", "remote_ack_older",
             "pair_unreconciled", "comparison_pending", "unknown",
         }),
         "decision": frozenset({"waiting", "unknown"}),
         "local_ack_state": frozenset({"missing", "invalid", "run_mismatch", "newer", "equal", "older", "unknown"}),
         "remote_ack_state": frozenset({"missing", "invalid", "run_mismatch", "newer", "equal", "older", "unknown"}),
         "proof": frozenset({"not_checked", "fresh", "rejected", "unknown"}),
         "claim_state": frozenset({"global_absent", "global_present", "unknown"}),
         "failure": frozenset({
             "none", "initial_local_scan_failed", "initial_local_scan_unknown",
             "initial_local_scan_session_changed", "initial_local_scan_generation_reset",
             "initial_remote_scan_failed", "initial_remote_scan_unknown",
             "initial_remote_scan_session_changed", "initial_remote_scan_generation_reset",
         })},
        ("rescan_requested", "fence_known", "pair_ready", "stop_requested", "grace_consumed"),
        ("local_base", "remote_base", "local_ack_generation", "remote_ack_generation", "callback_count", "retry_count"),
    ),
}
_MODEL_PAGE_SNAPSHOT_OUTCOMES = frozenset({"success", "error"})
_MODEL_PAGE_SNAPSHOT_ERRORS = frozenset({"cancelled", "model_error", "runtime_error", "unknown"})
_MODEL_PAGE_SNAPSHOT_NUMBERS = frozenset({
    "scope_version", "global_version", "lock_wait_ms", "lock_hold_ms", "snapshot_elapsed_ms",
})
_MODEL_FINALIZATION_SCHEMA = "model_finalization.v2"
_MODEL_FINALIZATION_PHASES = frozenset({"entry", "complete", "error"})
_MODEL_FINALIZATION_OUTCOMES = frozenset({"started", "completed", "failed"})
_MODEL_FINALIZATION_STAGES = frozenset({
    "unknown", "update_lock_wait", "update_lock_hold", "update_lock_release",
    "model_lock_wait", "model_lock_hold", "model_lock_release", "model_build",
    "candidate_composition", "diff_construction", "diff_application", "completion_gate",
    "marker_reconciliation", "pair_adoption", "full_adoption", "final_publication",
    "summary_publication",
})
_MODEL_FINALIZATION_DURATION_MAX_MS = 86_400_000
_MODEL_FINALIZATION_DURATION_KEYS = ("wall_ms", "thread_cpu_ms", "lock_wait_ms", "lock_hold_ms")
_MODEL_FINALIZATION_BOUNDARY_MAX_NS = 2**63 - 1
_MODEL_PUBLICATION_RETRY_SCHEMA = "model_publication_retry.v1"
_MODEL_PUBLICATION_RETRY_OUTCOMES = frozenset({"retry_admitted", "retry_rearmed", "retry_adopted"})
_MODEL_PROGRESS_LINEAGE_SCHEMA = "model_progress_lineage_summary.v1"
_MODEL_PROGRESS_LINEAGE_MAX_VERSION_RANGES = 8
_MODEL_PROGRESS_LINEAGE_SOURCES = frozenset({
    "fresh_healthy", "fresh_unhealthy", "cached_retry", "cached_idle", "retry_empty",
    "cached_inflight", "inflight_empty", "cached_unhealthy", "unhealthy_empty",
    "cached_error", "error_empty",
})
_MODEL_PROGRESS_LINEAGE_DECISIONS = frozenset({"full_build", "active_delta", "cached"})
_MODEL_PROGRESS_LINEAGE_BUILD_KINDS = frozenset({"candidate", "full", "none"})
_MODEL_PROGRESS_LINEAGE_STATUS_COUNT_BUCKETS = frozenset({"0", "1", "2-4", "5+"})
_MODEL_PROGRESS_LINEAGE_DURATION_BUCKETS = frozenset({
    "0-4", "5-19", "20-99", "100-499", "500-1999", "2000+",
})
_MODEL_PROGRESS_LINEAGE_MISSING_PHASES = frozenset({
    "none", "status_consume", "model_mutation", "updater_decision", "multiple",
})
_MODEL_INPUT_ARBITRATION_SCHEMA = "model_input_arbitration.v1"
_MODEL_INPUT_ARBITRATION_PHASES = frozenset({"summary", "root_fill", "remote_leaf_fill", "root_source"})
_MODEL_INPUT_ARBITRATION_SUBJECTS = frozenset({"summary", "root", "remote_leaf"})
_MODEL_INPUT_ARBITRATION_SCOPES = frozenset({"root"})
_MODEL_INPUT_ARBITRATION_SELECTIONS = frozenset({"absent", "local", "active", "split", "unknown"})
_MODEL_INPUT_ARBITRATION_STATES = frozenset({"queued", "downloading", "default", "downloaded", "move_failed"})
_MODEL_INPUT_ARBITRATION_SELECTION_REASONS = frozenset({
    "nested_active_omitted", "split_merge", "local_staging_retained",
    "local_retained_over_active_staging", "active_selected", "local_selected",
    "absent", "unknown",
})
_MODEL_INPUT_ARBITRATION_SPLIT_PROVENANCE = frozenset({
    "split_candidate_local", "split_candidate_local_staging", "cached_effective_input",
})
_STAGING_COLLISION_ADMISSION_SCHEMA = "staging_collision_admission.v1"
_STAGING_COLLISION_ADMISSION_SITES = frozenset({"cached_rebuild_gate", "candidate_park_gate"})
_STAGING_COLLISION_ADMISSION_DISPOSITIONS = frozenset({
    "skip_status_unhealthy", "skip_status_not_fresh", "skip_live_owner", "skip_max_failures",
    "skip_model_missing", "skip_terminal_state", "skip_not_lifecycle_candidate",
    "skip_not_terminalizable", "skip_explicit_stop", "skip_collision_comparison",
    "rebuild_requested", "parked",
})
_COMPLETION_SCAN_JOIN_SCHEMA = "completion_scan_join.v1"
_COMMAND_ADMISSION_TIMING_SCHEMA = "command_admission_timing.v1"
_COMMAND_ADMISSION_TIMING_FIELDS = (
    "handler_entry_ns", "handler_resolved_ns", "admission_attempt_ns",
    "flow_id_lock_attempt_ns", "flow_id_lock_acquired_ns",
    "flow_lock_attempt_ns", "flow_lock_acquired_ns", "queue_put_start_ns",
    "queue_put_ns", "admission_complete_ns", "work_lock_attempt_ns",
    "work_lock_acquired_ns", "queue_get_ns", "model_resolved_ns",
)
_COMPLETION_SCAN_JOIN_MODES = frozenset({"legacy", "progressive", "unknown"})
_SCAN_TICK_MODES = frozenset({"legacy", "progressive"})
_SCAN_LIFECYCLE_MESSAGES = frozenset({"scan_accumulator_before_apply", "scan_accumulator_after_apply"})
_SCAN_LIFECYCLE_COUNTERS = (
    "event_count", "full_event_count", "distinct_generation_count", "min_generation", "max_generation",
    "scanned_pair_count", "completed_pair_count", "unknown_pair_count", "root_count", "file_count",
    "monotonic_ms", "accumulator_working_root_count", "accumulator_committed_root_count",
    "accumulator_authoritative_root_count", "accumulator_touched_root_count",
)
_SCANNER_PROCESS_MESSAGES = frozenset({
    "force_scan", "scan_priority_requested", "scan_started", "scan_completed", "scan_failed",
    "scan_result_published", "scan_result_dropped",
})
_SCANNER_PROCESS_DECISIONS = frozenset({
    "queued", "full_replaced", "coalesced_full", "coalesced_pair",
    "coalesced_pending", "coalesced_active",
})
_SCANNER_PROCESS_FAILURE_SITES = frozenset({
    "missing_final_root", "missing_staging_root", "scan_had_errors",
    "system_scanner_error", "filesystem_error", "invalid_scan_path",
})
_SCANNER_PROCESS_FAILURE_EXCEPTIONS = frozenset({
    "permission_error", "system_scanner_error", "os_error", "scanner_error", "unknown",
})
_SCANNER_PROCESS_PAIR_REF_LIMIT = 8
_LIFECYCLE_PERSIST_MESSAGES = frozenset({
    "persist_authority_before", "persist_authority_after", "model_candidate", "model_live_publication",
})
_LIFECYCLE_PERSIST_STATES = frozenset({
    "default", "downloading", "queued", "downloaded", "deleted", "extracting", "extracted",
    "validating", "validated", "corrupt", "move_failed", "unknown",
})
_LIFECYCLE_PERSIST_PUBLICATION_STATES = _LIFECYCLE_PERSIST_STATES | frozenset({"absent"})
_LIFECYCLE_PERSIST_BUILDS = frozenset({"full_build", "authoritative_pair_candidate"})
_LIFECYCLE_PERSIST_ADOPTIONS = frozenset({
    "authoritative_pair_adopted", "full_model_adopted", "candidate_not_adopted",
})
_LIFECYCLE_FLOW_INPUTS = frozenset({"member", "no_member", "unknown"})
_LIFECYCLE_FLOW_BASES = frozenset({"accepted_current", "unknown"})
_LIFECYCLE_FLOW_BUCKETS = frozenset({"member", "no_member", "unknown"})
_LIFECYCLE_FLOW_AUTHORITY_ENTRIES = frozenset({
    "present", "known_none", "absent_complete", "absent_incomplete", "absent_unknown", "malformed", "unknown",
})
_LIFECYCLE_FLOW_SCHEMA = "exact_local_flow_join.v1"
_LIFECYCLE_PERSIST_FENCES = frozenset({"none"})
_LIFECYCLE_PERSIST_BOOLEANS = (
    "local_present", "remote_present", "local_size_present", "downloaded_marker_present",
    "final_move_marker_present", "unknown_local",
)
_SCAN_TICK_BOOLEAN_KEYS = {
    "present": "p", "progress": "pr", "final": "f", "failed": "fa", "full": "fu",
    "new_authority": "na",
}
_DECIMAL_IDENTITY = re.compile(r"^(?:0|[1-9][0-9]{0,18})$")
_OPAQUE_TOKEN = re.compile(r"^[0-9a-f]{16}$")
_SCAN_SESSION_DIGEST = re.compile(r"^[0-9a-f]{12}$")
_INPUT_ARBITRATION_BUILD_TOKEN = re.compile(r"^input-arbitration:([0-9a-f]{16})$")
_QUEUE_LIFECYCLE_BOOLS = frozenset({
    "fresh", "healthy", "process_alive_before", "process_alive_after", "process_alive",
    "pre_send_drain_queue_done", "pre_send_drain_job_or_progress", "pre_send_drain_prompt_or_echo",
})
_COMPLETION_GATE_DECISIONS = frozenset({"blocked", "no_retirement", "excluded", "pending", "attempt_eligible", "deferred", "skipped", "result", "cancelled", "unknown"})
_CONFIRMED_LOCAL_DELETE_MESSAGE = "confirmed_local_delete_source"
_CONFIRMED_LOCAL_DELETE_SCHEMA = "confirmed_local_delete_source.v1"
_CONFIRMED_DELETE_FENCE_MESSAGE = "confirmed_delete_fence_disposition"
_CONFIRMED_DELETE_FENCE_SCHEMA = "confirmed_delete_fence_disposition.v1"
_MOVE_ROOT_LIFECYCLE_MESSAGE = "move_root_invalidation_lifecycle"
_MOVE_ROOT_LIFECYCLE_SCHEMA = "move_root_invalidation_lifecycle.v1"
_MOVE_ROOT_LIFECYCLE_PHASES = frozenset({"created", "committed", "cancelled", "released", "protected", "evaluated"})
_MOVE_ROOT_LIFECYCLE_REASONS = frozenset({
    "move_pending", "confirmed_delete", "pre_move_generation", "scan_incomplete",
    "healthy_full_snapshot", "root_incomplete", "root_absent", "unknown",
})
_CONFIRMED_DELETE_TARGET_SCOPES = frozenset({"exact_root", "nested_path"})
_CONFIRMED_DELETE_FENCE_DECISIONS = frozenset({"released", "reset"})
_CONFIRMED_DELETE_RELEASE_BASES = frozenset({"current_root", "healthy_full_snapshot", "session_reset"})
_COMPLETION_GATE_REASONS = frozenset({
    "completion_detection_not_authoritative", "still_active", "explicit_stop", "lftp_job_finished", "candidate_pair_unselected",
    "no_model_diff", "candidate_authorized", "adopted", "retry_or_failure_limit", "completion_evidence_missing",
    "completion_authority_missing", "complete_local_coverage", "not_pending", "explicitly_stopped",
    "discarded_missing_local", "terminal_state", "model_missing", "local_scope_unreconciled",
    "remote_scope_unreconciled", "poll_unhealthy", "idle_unauthoritative", "active_exact_owner",
    "active_unscoped_owner", "staging_identity_unverified", "local_coverage_incomplete",
    "move_completed", "move_already_completed", "move_deferred", "move_failed",
    "move_no_applicable", "move_conflict", "move_boundary_unavailable", "move_reservation_unavailable",
    "candidate_pair_unselected", "already_attempted", "retry_limit_reached", "retry_not_due",
    "explicit_stop", "unknown",
})
_COMPLETION_GATE_OUTCOMES = frozenset({"stopped", "deferred", "downloaded", "unknown"})
_PENDING_COMPLETION_MOVE_MESSAGES = frozenset({"pending_completion_move_decision"})
_COMPLETION_GATE_DECISION_MESSAGES = frozenset({"completion_gate_decision"})
_PENDING_COMPLETION_AUTHORITY_WAKE_MESSAGE = "pending_completion_authority_wake"
_LOCAL_ROOT_PROOF_TRANSITION_MESSAGE = "local_root_proof_transition"
_LOCAL_ROOT_PROOF_TRANSITION_SCHEMA = "local_root_proof_transition.v1"
_LOCAL_SOURCE_ADOPTION_SCHEMA = "model_builder.local_source_adoption.v1"
_CANDIDATE_PAIR_FALLBACK_REASONS = frozenset({"authorization_rejected", "exception", "missing_model", "prerequisites"})
_LOCAL_ROOT_PROOF_TRANSITION_MAX_TARGETS = 8
_LOCAL_ROOT_PROOF_TRANSITION_RELATIONS = frozenset({"match", "mismatch", "unknown", "not_checked"})
_LOCAL_ROOT_PROOF_TRANSITION_ENTRIES = frozenset({"absent", "malformed", "present", "unknown"})
_LOCAL_ROOT_PROOF_TRANSITION_WRITERS = frozenset({"set_local_files", "adopt_local_root_scan_sources", "unknown"})
_LOCAL_ROOT_PROOF_TRANSITION_ROUTES = frozenset({
    "legacy_scan_final", "progressive_pair_fallback", "progressive_joint_no_delta",
    "progressive_root_sources", "progressive_root_sources_empty", "nonprogressive_empty",
    "accumulator_missing", "source_collection_failed", "unknown",
})
_LOCAL_ROOT_PROOF_TRANSITION_STATES = frozenset({
    "completed", "failed", "pruned", "cleared", "bound", "rebound", "retained", "absent", "unknown",
})
_LOCAL_ROOT_PROOF_SHAPES = frozenset({"directory_root", "non_directory", "unknown"})
_LOCAL_ROOT_PROOF_RELATIONS = frozenset({"match", "mismatch", "unknown"})
_LOCAL_ROOT_PROOF_ENTRIES = frozenset({"absent", "malformed", "present", "unknown"})
_LOCAL_ROOT_PROOF_EXPECTED = _LOCAL_ROOT_PROOF_RELATIONS | frozenset({"not_checked"})
_PENDING_COMPLETION_MOVE_PHASES = frozenset({"authority", "move", "candidate"})
_PENDING_COMPLETION_MOVE_PROOF_SOURCES = frozenset({
    "model_lookup", "local_scan_scope", "remote_scan_scope", "lftp_status",
    "staging_remote_identity", "complete_local_coverage", "move_result", "move_reservation",
    "candidate_scope", "explicit_stop",
})
_PENDING_COMPLETION_MOVE_RESULTS = frozenset({
    "not_attempted", "completed", "already_completed", "deferred", "failed",
    "no_move_applicable", "conflict", "unknown",
})
_FINAL_MOVE_RENAME_METHODS = {"native_no_replace", "owned_directory_reservation"}
_FINAL_MOVE_RENAME_OUTCOMES = {"succeeded", "unsupported", "failed"}
_FINAL_MOVE_RETIREMENT_PHASES = {"none", "outer_source_recheck", "source_identity_check", "claim_reserve", "claim_rename", "claim_parent_sync", "claimed_identity_tree_validation", "claim_delete", "claim_final_sync", "caller_parent_sync"}
_FINAL_MOVE_RESIDUE_COUNTS = {"retirement_residue_entries", "retirement_residue_directories", "retirement_residue_files", "retirement_residue_symlinks", "retirement_residue_other"}
_FINAL_MOVE_RESIDUE_BOOLS = {"retirement_residue_unknown", "retirement_residue_truncated", "retirement_fuse_hidden_present"}
_FINAL_MOVE_PUBLICATION_MESSAGES = frozenset({"final_move_publication"})
_FINAL_MOVE_PUBLICATION_PHASES = frozenset({
    "cleanup", "copy", "copy_complete", "copy_failure", "create_temporary",
    "fallback", "publish", "remove_source", "rename_attempt", "reserve_start", "verify",
})
_FINAL_MOVE_PUBLICATION_OPERATIONS = frozenset({
    "cleanup", "copy", "create_temporary", "fallback", "publish", "remove_source", "reserve", "verify",
})
_FINAL_MOVE_PUBLICATION_SIDES = frozenset({"destination", "destination_parent", "source", "temporary"})
_FINAL_MOVE_ERRNO_CLASSES = frozenset({
    "none", "enoent", "eexist", "permission", "enospc", "exdev", "einval", "enosys",
    "eio", "eagain", "eloop", "eisdir", "enotempty", "ecanceled", "enotsup", "unknown",
})
_FINAL_MOVE_MUTATION_STATES = frozenset({"no_mutation", "mutated", "uncertain"})
_FINAL_MOVE_EXISTS_FIELDS = frozenset({
    "temporary_created", "residue_present", "source_exists", "destination_parent_exists", "destination_exists",
})
_FINAL_MOVE_COPY_METRICS = frozenset({"copy_bytes_ns", "temporary_fsync_ns", "metadata_copy_ns"})
_FINAL_MOVE_REMOVE_SOURCE_METRICS = frozenset({
    "outer_source_recheck_ns", "source_identity_check_ns", "claim_rename_ns",
    "claim_parent_sync_ns", "claimed_identity_tree_validation_ns", "claim_delete_ns",
    "claim_final_sync_ns", "caller_parent_sync_ns",
})
_AUTOMATIC_MOVE_BOUNDARY_SCHEMA = "automatic_move_copy_boundary.v1"
_AUTOMATIC_MOVE_BOUNDARY_PHASE_DECISIONS = {
    "prepublish_gate": frozenset({"deferred", "failed", "published"}),
    "copy_yield": frozenset({"started"}),
    "copy_reacquired": frozenset({"ready", "failed"}),
}
_AUTOMATIC_MOVE_BOUNDARY_REASONS = frozenset({
    "stale_authority", "stop_or_delete_pending", "copy_failed", "published", "publication_failed",
})
_AUTOMATIC_MOVE_CHANGED_DIMENSIONS = frozenset({
    "progress_epoch", "refresh", "active_paths", "scan_publication",
    "scanner_authority", "pending_job", "published_snapshot", "candidate_file",
})
_AUTOMATIC_MOVE_CHANGED_DIMENSIONS_MAX = 8
_COMPLETION_GATE_BOOLS = frozenset({
    "poll_eligible", "poll_fresh", "poll_healthy", "previous_active", "current_active", "marker_observed", "local_scan_forced",
    "explicit_stop", "build_ran", "candidate_present", "live_present", "local_size_present", "remote_size_present",
    "complete_local_coverage", "exact_final_file_proof", "model_diff_present", "completion_proved", "physical_proof",
})
_LFTP_COMMAND_KINDS = frozenset({"get", "mirror", "pget"})
_LFTP_COMMAND_PHASES = frozenset({"submitted", "prompt_ready", "prompt_timeout", "process_eof", "backend_error"})
_LFTP_COMMAND_OUTPUTS = frozenset({"empty", "connecting", "backend_error", "other"})
_LFTP_COMMAND_COUNT_BUCKETS = frozenset({"0", "1", "2-4", "5-16", "17-64", "65-256", "257+", "unknown"})
_LFTP_COMMAND_BYTE_BUCKETS = frozenset({"0", "1-127", "128-511", "512-2047", "2048-8191", "8192-32767", "32768+", "unknown"})


def _hash(value: object) -> str:
    """Return a fixed, non-reversible correlation token."""
    if not isinstance(value, str):
        value = ""
    return hashlib.sha256(value.encode("utf-8", "replace")).hexdigest()[:16]


def _counter(value: object) -> int:
    return value if type(value) is int and 0 <= value <= 2**63 - 1 else 0


def _loss_snapshot(health: Mapping[str, object]) -> dict[str, int]:
    return {key: _counter(health.get(key)) for key in _HEALTH_COUNTERS}


def _deltas(current: Mapping[str, object], baseline: Mapping[str, int]) -> dict[str, int]:
    values: dict[str, int] = {}
    for key in _HEALTH_COUNTERS:
        now = _counter(current.get(key))
        old = baseline.get(key, 0)
        values[key] = now - old if now >= old else -1
    return values


def _has_unaccounted_health_loss(deltas: Mapping[str, int]) -> bool:
    """Reject unknown/critical health loss while allowing explicit normal-only loss."""
    if any(value < 0 for value in deltas.values()):
        return True
    lost = deltas["lost"]
    critical_lost = deltas["critical_lost"]
    normal_lost = deltas["normal_lost"]
    normal_only_loss = lost == normal_lost > 0 and critical_lost == 0
    if lost != critical_lost + normal_lost and not normal_only_loss:
        return True
    if critical_lost > 0 or deltas["upstream_critical_ingress_rejected"] > 0:
        return True
    return any(deltas[key] > 0 for key in (
        "unknown", "unresolved", "writer_failures", "flush_failures", "partial_write_failures",
        "health_publish_failures", "retention_prune_failures",
    ))


def _numeric_values(row: Mapping[str, object], metadata: Mapping[str, object], details: Mapping[str, object]) -> dict[str, int | float]:
    result: dict[str, int | float] = {}
    for source in (row, metadata, details):
        for key in _NUMERIC_KEYS:
            value = source.get(key)
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                continue
            if isinstance(value, float) and (not math.isfinite(value) or abs(value) > 2**63 - 1):
                continue
            if abs(value) > 2**63 - 1:
                continue
            result[key] = value
    return result


def _allowed_field(
    row: Mapping[str, object], metadata: Mapping[str, object], key: str, allowed: frozenset[str],
) -> str:
    """Read durable-envelope fields first, with bounded legacy compatibility."""
    for source in (row, metadata):
        value = source.get(key)
        if isinstance(value, str) and value in allowed:
            return value
    return "unknown"


def _queue_lifecycle_facts(details: Mapping[str, object]) -> dict[str, object] | None:
    if details.get("schema") != "queue.lifecycle.v1":
        return None
    def fixed(key: str, allowed: frozenset[str]) -> str:
        value = details.get(key)
        return value if isinstance(value, str) and value in allowed else "unknown"

    facts: dict[str, object] = {
        "schema": "queue.lifecycle.v1",
        "event": fixed("event", _QUEUE_LIFECYCLE_EVENTS),
        "phase": fixed("phase", _QUEUE_LIFECYCLE_PHASES),
        "boundary": fixed("boundary", _QUEUE_LIFECYCLE_BOUNDARIES),
        "outcome": fixed("outcome", _QUEUE_LIFECYCLE_OUTCOMES),
        "error_class": fixed("error_class", _QUEUE_LIFECYCLE_ERRORS),
    }
    for key, allowed in _QUEUE_LIFECYCLE_ENUMS.items():
        value = details.get(key)
        if isinstance(value, str) and value in allowed:
            facts[key] = value
    for key in _QUEUE_LIFECYCLE_BOOLS:
        value = details.get(key)
        if type(value) is bool:
            facts[key] = value
    if facts["event"] == "status_membership":
        job_type = details.get("job_type")
        if isinstance(job_type, str) and job_type in _QUEUE_LIFECYCLE_JOB_TYPES:
            facts["job_type"] = job_type
        for key, pattern in (
            ("job_correlation", _QUEUE_LIFECYCLE_JOB_CORRELATION),
            ("poll_correlation", _QUEUE_LIFECYCLE_POLL_CORRELATION),
        ):
            value = details.get(key)
            if isinstance(value, str) and pattern.fullmatch(value):
                facts[key] = value
    return facts


def _lftp_status_authority_facts(details: Mapping[str, object], message: object, correlation: object = None) -> dict[str, object] | None:
    if message == _LFTP_STATUS_POLL_MESSAGE and details.get("schema") == "lftp.status_poll.v1":
        result = {
            "schema": "lftp.status_poll.v1",
            "phase": details.get("phase") if details.get("phase") in {"submitted", "jobs_read", "prompt_ready", "prompt_timeout", "process_eof", "command_error", "backend_error", "terminal_backlog", "parse_started", "parse_complete", "parse_error", "health", "snapshot"} else "unknown",
            "input_phase": details.get("input_phase") if details.get("input_phase") in {"primary", "connection_grace", "timeout_tail"} else "unknown",
            "parser_outcome": details.get("parser_outcome") if details.get("parser_outcome") in _LFTP_STATUS_PARSER_OUTCOMES else "unknown",
            "snapshot_disposition": details.get("snapshot_disposition") if details.get("snapshot_disposition") in {"accepted", "epoch_rejected"} else None,
            "healthy": details.get("healthy") if type(details.get("healthy")) is bool else None,
            "status_count_bucket": details.get("status_count_bucket") if details.get("status_count_bucket") in {"0", "1", "2-4", "5-16", "17-64", "65+"} else "unknown",
        }
        # Preserve only existing emitted framing facts; raw payload never enters this projection.
        from incoming_recovery_observer import _sanitize_lftp_status_authority
        for key in ("failure_reason", "prompt_outcome", "error_class", "read_buffer_byte_length_bucket",
                    "raw_before_byte_length_bucket", "raw_before_line_count_bucket", "retained_byte_length_bucket",
                    "retained_line_count_bucket", "normalized_byte_length_bucket", "normalized_line_count_bucket"):
            result[key] = details.get(key)
        result["poll_correlation"] = correlation
        for key in ("monotonic_time_ns", "wall_time_ns"):
            value = details.get(key)
            result[key] = str(value) if type(value) is int and 0 <= value <= 2**63 - 1 else None
        raw_metrics = details.get("post_send_metrics")
        raw_metrics = raw_metrics if isinstance(raw_metrics, Mapping) else {}
        result["post_send_metrics"] = {
            key: str(value) if type(value) is int and 0 <= value <= 2_147_483_647 else value if key == "post_send_buffer_progress" else None
            for key, value in raw_metrics.items() if key in {
                "post_send_zero_timeout_expect_iterations", "post_send_productive_count", "post_send_no_progress_count",
                "post_send_unknown_count", "post_send_sleep_requested_ns", "post_send_sleep_actual_ns",
                "post_send_loop_elapsed_ns", "post_send_buffer_progress",
            }
        }
        return _sanitize_lftp_status_authority(result)

    if message != _LFTP_STATUS_POLL_MESSAGE or details.get("schema") != _LFTP_STATUS_AUTHORITY_SCHEMA:
        return None

    def fixed(key: str, allowed: frozenset[str]) -> str | None:
        value = details.get(key)
        if value is None:
            return None if key in details else "unknown"
        return value if isinstance(value, str) and value in allowed else "unknown"

    def boolean(key: str) -> bool | None:
        value = details.get(key)
        return value if type(value) is bool else None

    result: dict[str, object] = {
        "schema": _LFTP_STATUS_AUTHORITY_SCHEMA,
        "phase": fixed("phase", frozenset({"status_inlet", "unknown"})),
        "outcome": fixed("outcome", _LFTP_STATUS_OUTCOMES),
        "parser_outcome": fixed("parser_outcome", _LFTP_STATUS_PARSER_OUTCOMES),
        "source": fixed("source", _LFTP_STATUS_SOURCES),
        "failure_reason": fixed("failure_reason", _LFTP_STATUS_FAILURES),
    }
    for key in ("fresh", "healthy", "cache_present", "retry_active", "idle_authoritative", "poll_due"):
        result[key] = boolean(key)
    for key in (
        "status_count", "active_count", "raw_status_count", "filtered_status_count",
        "queue_dispatch_pending_count", "lftp_queue_operation_pending_count", "lftp_queue_operation_done_count",
    ):
        value = details.get(key)
        result[key] = value if type(value) is int and 0 <= value <= _LFTP_STATUS_COUNT_MAX else None
    future_state = details.get("status_future_state")
    result["status_future_state"] = (
        future_state if isinstance(future_state, str) and future_state in _LFTP_STATUS_FUTURE_STATES else
        ("unknown" if future_state is not None else None)
    )
    return result


def _lftp_status_membership_facts(details: Mapping[str, object], message: object) -> dict[str, object] | None:
    if message != _LFTP_STATUS_MEMBERSHIP_MESSAGE or details.get("schema") != _LFTP_STATUS_MEMBERSHIP_SCHEMA:
        return None

    def fixed(key: str, allowed: frozenset[str]) -> str | None:
        value = details.get(key)
        if value is None:
            return None if key in details else "unknown"
        return value if isinstance(value, str) and value in allowed else "unknown"

    def boolean(key: str) -> bool | None:
        value = details.get(key)
        return value if type(value) is bool else None

    result: dict[str, object] = {
        "schema": _LFTP_STATUS_MEMBERSHIP_SCHEMA,
        "phase": fixed("phase", frozenset({"status_membership", "unknown"})),
        "source": fixed("source", _LFTP_STATUS_SOURCES),
    }
    for key in ("fresh", "healthy", "idle_authoritative", "raw_status_count_overflow", "filtered_status_count_overflow"):
        result[key] = boolean(key)
    for key in ("chunk_index", "chunk_count", "transition_count", "raw_status_count", "filtered_status_count"):
        value = details.get(key)
        result[key] = value if type(value) is int and 0 <= value <= _LFTP_STATUS_MEMBERSHIP_COUNT_MAX else None
    digest = details.get("transition_set_digest")
    result["transition_set_digest"] = (
        digest if isinstance(digest, str) and re.fullmatch(r"[0-9a-f]{16}", digest) else "unknown"
    )
    return result


def _completion_gate_facts(details: Mapping[str, object], message: object = None,
                           source: object = None, stage: object = None) -> dict[str, object] | None:
    if message == "staging_collision_admission":
        if source != "model_updater" or stage != "completion_gate":
            return None
        schema_known = details.get("schema") == _STAGING_COLLISION_ADMISSION_SCHEMA
        result = {
            "boundary": "completion_gate",
            "message": message,
            "schema": _STAGING_COLLISION_ADMISSION_SCHEMA if schema_known else "unknown",
        }
        site = details.get("site")
        result["site"] = site if schema_known and isinstance(site, str) and site in _STAGING_COLLISION_ADMISSION_SITES else "unknown"
        disposition = details.get("disposition")
        result["disposition"] = disposition if schema_known and isinstance(disposition, str) and \
            disposition in _STAGING_COLLISION_ADMISSION_DISPOSITIONS else "unknown"
        source = details.get("status_source")
        result["status_source"] = source if schema_known and isinstance(source, str) and \
            source in _MODEL_PROGRESS_LINEAGE_SOURCES else "unknown"
        for key in (
            "status_healthy", "status_fresh", "local_reconciled", "remote_reconciled",
            "candidate_member", "lifecycle_allowed", "terminalizable_member", "live_owner",
            "explicit_stop", "comparison_active", "max_failures",
        ):
            value = details.get(key)
            result[key] = value if schema_known and type(value) is bool else None
        return result

    if message == _CONFIRMED_LOCAL_DELETE_MESSAGE:
        schema_known = details.get("schema") == _CONFIRMED_LOCAL_DELETE_SCHEMA
        result: dict[str, object] = {
            "boundary": "completion_gate",
            "message": _CONFIRMED_LOCAL_DELETE_MESSAGE,
            "schema": _CONFIRMED_LOCAL_DELETE_SCHEMA if schema_known else "unknown",
        }
        for key in ("delete_confirmed", "fence_result", "local_scan_binding_known", "local_generation_known"):
            value = details.get(key)
            result[key] = value if schema_known and type(value) is bool else None
        scope = details.get("target_scope")
        result["target_scope"] = (
            scope if schema_known and isinstance(scope, str) and scope in _CONFIRMED_DELETE_TARGET_SCOPES
            else ("unknown" if scope is not None or not schema_known else None)
        )
        generation = details.get("local_generation")
        result["local_generation"] = (
            str(generation) if schema_known and type(generation) is int and 0 <= generation <= 2**63 - 1
            else (None if generation is None else "unknown")
        )
        return result

    if message == _CONFIRMED_DELETE_FENCE_MESSAGE:
        schema_known = details.get("schema") == _CONFIRMED_DELETE_FENCE_SCHEMA
        result = {
            "boundary": "completion_gate",
            "message": _CONFIRMED_DELETE_FENCE_MESSAGE,
            "schema": _CONFIRMED_DELETE_FENCE_SCHEMA if schema_known else "unknown",
        }
        decision = details.get("decision")
        result["decision"] = (
            decision if schema_known and isinstance(decision, str) and decision in _CONFIRMED_DELETE_FENCE_DECISIONS
            else ("unknown" if decision is not None or not schema_known else None)
        )
        basis = details.get("release_basis")
        result["release_basis"] = (
            basis if schema_known and isinstance(basis, str) and basis in _CONFIRMED_DELETE_RELEASE_BASES
            else ("unknown" if basis is not None or not schema_known else None)
        )
        for key in (
            "captured_generation_known", "event_generation_known", "local_scan_binding_known",
            "scan_started_at_known", "root_present", "root_final_complete", "root_staging_complete", "root_is_dir",
        ):
            value = details.get(key)
            result[key] = value if schema_known and type(value) is bool else None
        for key in ("captured_generation", "event_generation", "scan_started_at_ms", "root_size"):
            value = details.get(key)
            result[key] = (
                str(value) if schema_known and type(value) is int and 0 <= value <= 2**63 - 1
                else (None if value is None else "unknown")
            )
        return result

    if message == _MOVE_ROOT_LIFECYCLE_MESSAGE:
        schema_known = details.get("schema") == _MOVE_ROOT_LIFECYCLE_SCHEMA
        result = {
            "boundary": "completion_gate",
            "message": _MOVE_ROOT_LIFECYCLE_MESSAGE,
            "schema": _MOVE_ROOT_LIFECYCLE_SCHEMA if schema_known else "unknown",
        }
        phase = details.get("phase")
        result["phase"] = (
            phase if schema_known and isinstance(phase, str) and phase in _MOVE_ROOT_LIFECYCLE_PHASES
            else "unknown"
        )
        reason = details.get("protection_reason")
        result["protection_reason"] = reason if isinstance(reason, str) and reason in _MOVE_ROOT_LIFECYCLE_REASONS else None
        for key in (
            "completion_known", "scan_started_after_completion", "root_present",
            "root_final_complete", "root_staging_complete", "root_protected",
        ):
            value = details.get(key)
            result[key] = value if schema_known and type(value) is bool else None
        for key in ("captured_generation", "event_generation"):
            value = details.get(key)
            result[key] = (
                str(value) if schema_known and type(value) is int and 0 <= value <= 2**63 - 1
                else (None if value is None else "unknown")
            )
        return result

    if isinstance(message, str) and message in _PENDING_COMPLETION_MOVE_MESSAGES:
        result: dict[str, object] = {
            "boundary": "completion_gate",
            "message": message,
            "schema": details.get("schema") if details.get("schema") == "pending_completion_move_decision.v1" else "unknown",
        }
        for key, allowed in (
            ("phase", _PENDING_COMPLETION_MOVE_PHASES),
            ("decision", _COMPLETION_GATE_DECISIONS),
            ("reason", _COMPLETION_GATE_REASONS),
            ("proof_source", _PENDING_COMPLETION_MOVE_PROOF_SOURCES),
            ("move_result", _PENDING_COMPLETION_MOVE_RESULTS),
        ):
            value = details.get("stage") if key == "phase" else details.get(key)
            result[key] = value if isinstance(value, str) and value in allowed else (None if value is None else "unknown")
        return result

    fields = {"decision", "reason", "terminal_outcome", "pending_transition", "explicit_stop"}
    if not fields.intersection(details):
        return None
    result: dict[str, object] = {"boundary": "completion_gate"}
    if isinstance(message, str) and message in _COMPLETION_GATE_DECISION_MESSAGES:
        result["message"] = message
    for key, allowed in (("decision", _COMPLETION_GATE_DECISIONS), ("reason", _COMPLETION_GATE_REASONS), ("terminal_outcome", _COMPLETION_GATE_OUTCOMES)):
        value = details.get(key)
        if isinstance(value, str) and value in allowed:
            result[key] = value
    if message == _PENDING_COMPLETION_AUTHORITY_WAKE_MESSAGE:
        result["message"] = message
        result["schema"] = (
            "pending_completion_authority_wake.v1"
            if details.get("schema") == "pending_completion_authority_wake.v1" else "unknown"
        )
        shape = details.get("local_root_proof_shape")
        start_relation = details.get("local_root_scan_start_relation")
        checks = details.get("local_root_proof_checks")
        checks = checks if isinstance(checks, Mapping) else {}
        result["local_root_proof"] = {
            "shape": shape if isinstance(shape, str) and shape in _LOCAL_ROOT_PROOF_SHAPES else "unknown",
            "inputs_known": details.get("local_root_proof_inputs_known")
            if type(details.get("local_root_proof_inputs_known")) is bool else None,
            "checker_available": details.get("local_root_proof_checker_available")
            if type(details.get("local_root_proof_checker_available")) is bool else None,
            "result": details.get("local_root_proof_result")
            if type(details.get("local_root_proof_result")) is bool else None,
            "start_relation": start_relation
            if isinstance(start_relation, str) and start_relation in {"before", "after"} else "unknown",
            "entry": checks.get("entry")
            if isinstance(checks.get("entry"), str) and checks.get("entry") in _LOCAL_ROOT_PROOF_ENTRIES else "unknown",
            "run": checks.get("run")
            if isinstance(checks.get("run"), str) and checks.get("run") in _LOCAL_ROOT_PROOF_RELATIONS else "unknown",
            "generation": checks.get("generation")
            if isinstance(checks.get("generation"), str) and checks.get("generation") in _LOCAL_ROOT_PROOF_RELATIONS else "unknown",
            "builder": checks.get("builder")
            if isinstance(checks.get("builder"), str) and checks.get("builder") in _LOCAL_ROOT_PROOF_RELATIONS else "unknown",
            "expected": checks.get("expected")
            if isinstance(checks.get("expected"), str) and checks.get("expected") in _LOCAL_ROOT_PROOF_EXPECTED else "unknown",
        }
        if "local_scan_alignment" in details:
            authority = details.get("local_scan_alignment")
            authority = authority if isinstance(authority, Mapping) else {}

            def authority_decimal(key: str) -> str | None:
                value = authority.get(key)
                return str(value) if type(value) is int and 0 <= value <= 2**63 - 1 else None

            def authority_bool(key: str) -> bool | None:
                value = authority.get(key)
                return value if type(value) is bool else None

            floor_relation = authority.get("root_vs_work_floor")
            retired_relation = authority.get("root_start_vs_retired")
            result["local_scan_alignment"] = {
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
    value = details.get("pending_transition")
    if isinstance(value, str) and value in {"registered", "cleared", "retained"}:
        result["pending_transition"] = value
    for key in _COMPLETION_GATE_BOOLS:
        value = details.get(key)
        if type(value) is bool:
            result[key] = value
    if isinstance(message, str) and message in _COMPLETION_GATE_DECISION_MESSAGES:
        physical_proof = details.get("physical_proof")
        result["physical_proof"] = (
            physical_proof if isinstance(physical_proof, str) and physical_proof in {"proven", "missing", "unknown"}
            else (None if physical_proof is None else "unknown")
        )
        result["exact_final_file_proof"] = (
            details.get("exact_final_file_proof") if type(details.get("exact_final_file_proof")) is bool else None
        )
    if message == "completion_pending_registered" and "scan_pair_ref" in details:
        pair_ref = details.get("scan_pair_ref")
        result["scan_pair_ref"] = (
            pair_ref if pair_ref == "full" or isinstance(pair_ref, str) and _OPAQUE_TOKEN.fullmatch(pair_ref)
            else "unknown"
        )
    return result


def _local_root_proof_transition_facts(details: Mapping[str, object], message: object = None) -> dict[str, object] | None:
    if message != _LOCAL_ROOT_PROOF_TRANSITION_MESSAGE:
        return None
    result: dict[str, object] = {
        "schema": _LOCAL_ROOT_PROOF_TRANSITION_SCHEMA if details.get("schema") == _LOCAL_ROOT_PROOF_TRANSITION_SCHEMA else "unknown",
        "root_corr": details.get("root_corr") if isinstance(details.get("root_corr"), str)
        and re.fullmatch(r"completion:[0-9a-f]{16}", details["root_corr"]) else None,
    }
    for key, allowed in (
        ("writer", _LOCAL_ROOT_PROOF_TRANSITION_WRITERS),
        ("route", _LOCAL_ROOT_PROOF_TRANSITION_ROUTES),
        ("transition", _LOCAL_ROOT_PROOF_TRANSITION_STATES),
        ("before_proof", _LOCAL_ROOT_PROOF_TRANSITION_ENTRIES),
        ("after_proof", _LOCAL_ROOT_PROOF_TRANSITION_ENTRIES),
        ("before_source", _LOCAL_ROOT_PROOF_TRANSITION_RELATIONS),
        ("after_source", _LOCAL_ROOT_PROOF_TRANSITION_RELATIONS),
        ("before_expected", _LOCAL_ROOT_PROOF_TRANSITION_RELATIONS),
        ("after_expected", _LOCAL_ROOT_PROOF_TRANSITION_RELATIONS),
        ("coverage", frozenset({"complete", "partial", "omitted", "unknown"})),
        ("input_presence", frozenset({"present", "absent", "invalid", "not_applicable", "unknown"})),
        ("outcome", frozenset({"completed", "failed", "unknown"})),
    ):
        value = details.get(key)
        result[key] = value if isinstance(value, str) and value in allowed else "unknown"
    for key in ("selected_count", "omitted_count", "target_index"):
        value = details.get(key)
        maximum = _LOCAL_ROOT_PROOF_TRANSITION_MAX_TARGETS - 1 if key == "target_index" else 2 ** 31 - 1
        result[key] = value if type(value) is int and 0 <= value <= maximum else None
    return result


def _local_source_adoption_facts(details: Mapping[str, object], message: object) -> dict[str, object] | None:
    if message != "local_source_adoption" or details.get("schema") != _LOCAL_SOURCE_ADOPTION_SCHEMA:
        return None
    pair_correlation = details.get("path_pair_correlation")
    selected_root_ref = details.get("selected_root_ref")
    phase = details.get("phase")
    result: dict[str, object] = {
        "schema": _LOCAL_SOURCE_ADOPTION_SCHEMA,
        "phase": phase if isinstance(phase, str) and phase in {
            "local_files_set", "authoritative_pair_commit", "root_scan_proof_adoption",
        } else "unknown",
        "path_pair_correlation": pair_correlation if isinstance(pair_correlation, str)
        and re.fullmatch(r"[0-9a-f]{16}", pair_correlation) else "unknown",
        "selected_root_ref": selected_root_ref if isinstance(selected_root_ref, str)
        and re.fullmatch(r"[0-9a-f]{16}", selected_root_ref) else None,
        "source_generation_known": details.get("source_generation_known")
        if type(details.get("source_generation_known")) is bool else None,
    }
    for prefix in ("current", "incoming", "committed"):
        for suffix in ("root_count", "file_root_count", "directory_root_count"):
            item = details.get(prefix + "_" + suffix)
            result[prefix + "_" + suffix] = str(item) if type(item) is int and 0 <= item < 2**63 else None
        present = details.get("selected_" + prefix + "_present")
        result["selected_" + prefix + "_present"] = present if type(present) is bool else None
        size = details.get("selected_" + prefix + "_size")
        result["selected_" + prefix + "_size"] = str(size) if type(size) is int and 0 <= size < 2**63 else None
    for left, right in (("current", "incoming"), ("current", "committed"), ("incoming", "committed")):
        key = "selected_" + left + "_same_" + right
        item = details.get(key)
        result[key] = item if type(item) is bool else None
    return result


def _candidate_pair_fallback_facts(details: Mapping[str, object], message: object) -> dict[str, object] | None:
    if message != "candidate_pair_fallback":
        return None
    reason = details.get("reason")
    staged_count = details.get("staged_pair_count")
    committer_available = details.get("committer_available")
    accepted = details.get("source_commit_accepted")
    return {
        "reason": reason if isinstance(reason, str) and reason in _CANDIDATE_PAIR_FALLBACK_REASONS else "unknown",
        "staged_pair_count": str(staged_count)
        if type(staged_count) is int and 0 <= staged_count < 2**31 else None,
        "committer_available": committer_available if type(committer_available) is bool else None,
        "source_commit_accepted": accepted if type(accepted) is bool else None,
    }


def _final_move_publication_facts(details: Mapping[str, object], message: object) -> dict[str, object] | None:
    if not isinstance(message, str) or message not in _FINAL_MOVE_PUBLICATION_MESSAGES:
        return None
    result: dict[str, object] = {"message": message}
    for key, allowed in (
        ("phase", _FINAL_MOVE_PUBLICATION_PHASES),
        ("operation", _FINAL_MOVE_PUBLICATION_OPERATIONS),
        ("side", _FINAL_MOVE_PUBLICATION_SIDES),
        ("errno_class", _FINAL_MOVE_ERRNO_CLASSES),
        ("mutation_state", _FINAL_MOVE_MUTATION_STATES),
    ):
        value = details.get(key)
        result[key] = value if isinstance(value, str) and value in allowed else (None if value is None else "unknown")
    for key in _FINAL_MOVE_EXISTS_FIELDS:
        value = details.get(key)
        result[key] = value if type(value) is bool else None
    for key in _FINAL_MOVE_COPY_METRICS:
        value = details.get(key)
        if type(value) is int and 0 <= value < 2**63:
            result[key] = value
    for key in _FINAL_MOVE_REMOVE_SOURCE_METRICS:
        value = details.get(key)
        if key in details:
            result[key] = value if value is None or (type(value) is int and 0 <= value < 2**63) else None
    if details.get("phase") == "rename_attempt":
        for key, allowed in (("rename_method", _FINAL_MOVE_RENAME_METHODS),
                             ("rename_outcome", _FINAL_MOVE_RENAME_OUTCOMES)):
            value = details.get(key)
            result[key] = value if isinstance(value, str) and value in allowed else "unknown"
        attempt = details.get("rename_attempt")
        result["rename_attempt"] = attempt if type(attempt) is int and attempt in (1, 2) else None
        duration = details.get("rename_duration_ns")
        result["rename_duration_ns"] = duration if type(duration) is int and 0 <= duration < 2**63 else None
        fallback = details.get("copy_fallback")
        result["copy_fallback"] = fallback if type(fallback) is bool else None
    if "retirement_failure_phase" in details:
        value = details.get("retirement_failure_phase")
        result["retirement_failure_phase"] = value if isinstance(value, str) and value in _FINAL_MOVE_RETIREMENT_PHASES else "unknown"
    residue = details.get("retirement_residue")
    if not isinstance(residue, Mapping):
        residue = {}
    for key in _FINAL_MOVE_RESIDUE_COUNTS:
        if key in residue:
            value = residue[key]
            result[key] = value if type(value) is int and 0 <= value <= 32 else None
    for key in _FINAL_MOVE_RESIDUE_BOOLS:
        if key in residue:
            value = residue[key]
            result[key] = value if type(value) is bool else None
    return result


def _automatic_move_copy_boundary_facts(
    message: object, details: Mapping[str, object],
) -> dict[str, object] | None:
    """Project the finalized, finite automatic-move copy boundary envelope."""
    if message != "automatic_move_copy_boundary" or details.get("schema") != _AUTOMATIC_MOVE_BOUNDARY_SCHEMA:
        return None
    phase = details.get("phase")
    decision = details.get("decision")
    allowed_decisions = _AUTOMATIC_MOVE_BOUNDARY_PHASE_DECISIONS.get(phase) if isinstance(phase, str) else None
    if allowed_decisions is None or not isinstance(decision, str) or decision not in allowed_decisions:
        return None
    result: dict[str, object] = {
        "schema": _AUTOMATIC_MOVE_BOUNDARY_SCHEMA,
        "phase": phase,
        "decision": decision,
    }
    reason = details.get("reason")
    if isinstance(reason, str) and reason in _AUTOMATIC_MOVE_BOUNDARY_REASONS:
        result["reason"] = reason
    duration = details.get("duration_ms")
    if phase == "copy_reacquired" and type(duration) is int and 0 <= duration <= 600_000:
        result["duration_ms"] = duration
    dimensions = details.get("changed_dimensions")
    if reason == "stale_authority" and isinstance(dimensions, list):
        bounded: list[str] = []
        for item in dimensions:
            if isinstance(item, str) and item in _AUTOMATIC_MOVE_CHANGED_DIMENSIONS and item not in bounded:
                bounded.append(item)
                if len(bounded) >= _AUTOMATIC_MOVE_CHANGED_DIMENSIONS_MAX:
                    break
        result["changed_dimensions"] = bounded
    return result


def _lftp_command_facts(details: Mapping[str, object]) -> dict[str, object] | None:
    if details.get("schema") != "lftp.command_boundary.v1":
        return None
    result: dict[str, object] = {"schema": "lftp.command_boundary.v1"}
    for key, allowed in (("transfer_kind", _LFTP_COMMAND_KINDS), ("phase", _LFTP_COMMAND_PHASES), ("output_class", _LFTP_COMMAND_OUTPUTS), ("argument_count_bucket", _LFTP_COMMAND_COUNT_BUCKETS), ("exclude_count_bucket", _LFTP_COMMAND_COUNT_BUCKETS), ("submission_byte_length_bucket", _LFTP_COMMAND_BYTE_BUCKETS)):
        value = details.get(key)
        if isinstance(value, str) and value in allowed:
            result[key] = value
    if type(details.get("process_alive")) is bool:
        result["process_alive"] = details["process_alive"]
    return result


def _delete_local_command_facts(
    row: Mapping[str, object], metadata: Mapping[str, object], details: Mapping[str, object],
) -> dict[str, object] | None:
    """Project only bounded Delete Local outcome facts from command breadcrumbs."""
    if _allowed_field(row, metadata, "category", _CATEGORIES) != "controller":
        return None
    if _allowed_field(row, metadata, "stage", _STAGES) != "command":
        return None
    message = row.get("message", metadata.get("message"))
    if not isinstance(message, str) or message not in {"command_dispatched", "command_finished", "command_failed"}:
        return None
    facts: dict[str, object] = {}
    for key, minimum in (
        ("delete_local_planned_location_count", 0),
        ("delete_local_removed_location_count", 0),
    ):
        if key not in details:
            continue
        value = details[key]
        if value is None or (type(value) is int and minimum <= value <= 2):
            facts[key] = value
    value = details.get("delete_local_result_known")
    if type(value) is bool:
        facts["delete_local_result_known"] = value
    value = details.get("delete_local_partial_failure")
    if value is None or type(value) is bool:
        if "delete_local_partial_failure" in details:
            facts["delete_local_partial_failure"] = value
    return facts or None


def _scan_failure_origin_facts(source: Mapping[str, object]) -> dict[str, object]:
    failure_site = source.get("failure_site")
    failure_recoverable = source.get("failure_recoverable")
    failure_errno = source.get("failure_errno")
    failure_exception = source.get("failure_exception")
    result: dict[str, object] = {
        "failure_site": (
            failure_site if isinstance(failure_site, str) and failure_site in _SCANNER_PROCESS_FAILURE_SITES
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
            and failure_exception in _SCANNER_PROCESS_FAILURE_EXCEPTIONS else None
        ),
    }
    for field in ("failure_root_ref", "failure_pair_ref"):
        reference = source.get(field)
        result[field] = (
            reference if reference is None or isinstance(reference, str)
            and _OPAQUE_TOKEN.fullmatch(reference) else None
        )
    run_ref = source.get("failure_run_ref")
    result["failure_run_ref"] = (
        run_ref if run_ref is None or isinstance(run_ref, str) and _SCAN_SESSION_DIGEST.fullmatch(run_ref) else None
    )
    return result


def _queue_nested_diagnostic_facts(value: object, fields: tuple[object, object, object]) -> dict[str, object]:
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
        item = source.get(key)
        result[key] = str(item) if type(item) is int and 0 <= item <= _QUEUE_SCAN_FAILURE_INTEGER_MAX else None
    return result


def _queue_root_proof_gate_facts(value: object) -> dict[str, object]:
    source = value if isinstance(value, Mapping) else {}
    gate = source.get("gate")
    result: dict[str, object] = {
        "gate": gate if isinstance(gate, str) and gate in _QUEUE_ROOT_PROOF_GATES else "unknown",
    }
    for key in _QUEUE_ROOT_PROOF_GATE_BOOLEANS:
        item = source.get(key)
        result[key] = item if type(item) is bool else None
    for key in _QUEUE_ROOT_PROOF_GATE_GENERATIONS:
        item = source.get(key)
        result[key] = str(item) if type(item) is int and 0 <= item <= _QUEUE_SCAN_FAILURE_INTEGER_MAX else None
    return result


def _queue_readiness_facts(message: object, details: Mapping[str, object]) -> dict[str, object] | None:
    """Project only the finite, source-shaped Queue readiness discriminator."""
    schema = details.get("schema")
    # The maintained producer writes the event discriminator in row.message;
    # details are the finite v1 payload and are not authoritative for it.
    if schema not in _QUEUE_READINESS_SCHEMAS or message not in _QUEUE_READINESS_EVENTS:
        return None
    event = message
    result: dict[str, object] = {"schema": schema, "event": event}
    for key, allowed in (
        ("phase", _QUEUE_READINESS_PHASES),
        ("outcome", _QUEUE_READINESS_OUTCOMES),
        ("origin", _QUEUE_READINESS_ORIGINS),
        ("reason", _QUEUE_READINESS_REASONS),
    ):
        value = details.get(key)
        if isinstance(value, str) and value in allowed:
            result[key] = value
        else:
            result[key] = "unknown"
    for key in _QUEUE_READINESS_BOOLEANS:
        value = details.get(key)
        if type(value) is bool:
            result[key] = value
    for key, allowed in _QUEUE_READINESS_EXTRA_ENUMS.items():
        value = details.get(key)
        if key in details:
            result[key] = value if isinstance(value, str) and value in allowed else "unknown"
    for key in _QUEUE_READINESS_BOOLEAN_FIELDS | {"collision_sizes_match", "collision_mtimes_match"}:
        value = details.get(key)
        if key in details:
            result[key] = value if type(value) is bool else None
    for key in ("callback_index", "callback_count", "error_code", "queue_depth", "intent_scoped_rescan_attempts",
                "collision_path_count", "collision_examined_count", "collision_checked_count", "collision_total_bytes"):
        value = details.get(key)
        if type(value) is int and 0 <= value <= 2**63 - 1:
            result[key] = value
        elif key in details:
            result[key] = None
    for key in ("collision_claim_errno", "collision_claim_cleanup_errno", "collision_claim_restore_errno"):
        if key in details:
            value = details.get(key)
            result[key] = value if type(value) is int and 0 <= value <= 65535 else None
    for key in ("publication_id", "model_version"):
        value = details.get(key)
        if key in details:
            result[key] = value if type(value) is int and 0 <= value <= 2**31 - 1 else None
    for key, fields in _QUEUE_NESTED_DIAGNOSTIC_FIELDS.items():
        if key in details:
            nested = details.get(key)
            facts = _queue_nested_diagnostic_facts(nested, fields)
            if key == "scan_failure":
                facts.update(_scan_failure_origin_facts(nested if isinstance(nested, Mapping) else {}))
            elif key == "fresh_root_proof" and isinstance(nested, Mapping) and "root_proof_gate" in nested:
                facts["root_proof_gate"] = _queue_root_proof_gate_facts(nested.get("root_proof_gate"))
            result[key] = facts
    return result


def _queue_authority_handoff_facts(
        row: Mapping[str, object], details: Mapping[str, object],
        source: str, category: str, event_type: str, stage: str,
) -> dict[str, object] | None:
    if not (source == "controller" and category == "queue.authority" and
            event_type in {"state_transition", "failure"} and stage == "queue_authority_handoff" and
            row.get("message") == "queue_authority_handoff" and
            details.get("schema") == _QUEUE_AUTHORITY_INTAKE_SCHEMA and
            details.get("event") == "scan_intake"):
        return None
    if event_type == "failure" and not (
            details.get("scan_final") is True and details.get("result_failed") is True and
            details.get("selected_failed") is True):
        return None
    side = details.get("side")
    outcome = details.get("outcome")
    facts: dict[str, object] = {
        "schema": _QUEUE_AUTHORITY_INTAKE_SCHEMA,
        "event": "scan_intake",
        "side": side if isinstance(side, str) and side in {"local", "remote"} else "unknown",
        "outcome": outcome if isinstance(outcome, str) and outcome in {"failed", "observed", "unknown"} else "unknown",
        "fresh": details.get("fresh") if type(details.get("fresh")) is bool else None,
        "covered": details.get("covered") if type(details.get("covered")) is bool else None,
    }
    for key in (
        "scan_final", "result_failed", "selected_scanned", "selected_completed", "selected_unknown",
        "selected_failed", "failed_root_is_selected", "selected_recoverable", "selected_terminal", "run_match",
    ):
        facts[key] = details.get(key) if type(details.get(key)) is bool else None
    marker = details.get("pair_marker_state")
    facts["pair_marker_state"] = marker if isinstance(marker, str) and marker in {"absent", "invalid", "valid", "unknown"} else "unknown"
    relation = details.get("generation_relation")
    facts["generation_relation"] = relation if isinstance(relation, str) and relation in _QUEUE_SCAN_GENERATION_RELATIONS else "unknown"
    disposition = details.get("record_disposition")
    facts["record_disposition"] = disposition if isinstance(disposition, str) and disposition in _QUEUE_AUTHORITY_INTAKE_DISPOSITIONS else "unknown"
    return facts


def _model_page_snapshot_facts(details: Mapping[str, object]) -> dict[str, object] | None:
    """Project the maintained model-page diagnostic's finite source fields."""
    outcome = details.get("outcome")
    if not isinstance(outcome, str) or outcome not in _MODEL_PAGE_SNAPSHOT_OUTCOMES:
        return None
    result: dict[str, object] = {"outcome": outcome}
    if outcome == "error":
        error_class = details.get("error_class")
        result["error_class"] = error_class if isinstance(error_class, str) and error_class in _MODEL_PAGE_SNAPSHOT_ERRORS else "unknown"
    for key in _MODEL_PAGE_SNAPSHOT_NUMBERS:
        value = details.get(key)
        if type(value) is int and 0 <= value <= 2**31 - 1:
            result[key] = value
    return result


def _model_finalization_facts(details: Mapping[str, object]) -> dict[str, object] | None:
    """Project the updater's fixed, bounded model-finalization span schema."""
    if details.get("schema") != _MODEL_FINALIZATION_SCHEMA:
        return None
    phase = details.get("phase")
    stage = details.get("stage")
    outcome = details.get("outcome")
    if not (
        isinstance(phase, str) and phase in _MODEL_FINALIZATION_PHASES
        and isinstance(stage, str) and stage in _MODEL_FINALIZATION_STAGES
        and isinstance(outcome, str) and outcome in _MODEL_FINALIZATION_OUTCOMES
    ):
        return None
    result: dict[str, object] = {
        "schema": _MODEL_FINALIZATION_SCHEMA,
        "phase": phase,
        "stage": stage,
        "outcome": outcome,
    }
    for key in _MODEL_FINALIZATION_DURATION_KEYS:
        value = details.get(key)
        result[key] = value if type(value) is int and 0 <= value <= _MODEL_FINALIZATION_DURATION_MAX_MS else None
    boundary_ns = details.get("boundary_monotonic_ns")
    result["boundary_monotonic_ns"] = (
        str(boundary_ns)
        if type(boundary_ns) is int and 0 <= boundary_ns <= _MODEL_FINALIZATION_BOUNDARY_MAX_NS
        else None
    )
    return result


def _model_publication_retry_facts(details: Mapping[str, object]) -> dict[str, str]:
    """Project only the updater's fixed publication-retry vocabulary."""
    schema_known = details.get("schema") == _MODEL_PUBLICATION_RETRY_SCHEMA
    outcome = details.get("outcome")
    return {
        "schema": _MODEL_PUBLICATION_RETRY_SCHEMA if schema_known else "unknown",
        "outcome": outcome if schema_known and isinstance(outcome, str)
        and outcome in _MODEL_PUBLICATION_RETRY_OUTCOMES else "unknown",
    }


def _model_progress_lineage_facts(details: Mapping[str, object]) -> dict[str, object] | None:
    """Project the fixed durable updater-lineage summary vocabulary."""
    if details.get("schema") != _MODEL_PROGRESS_LINEAGE_SCHEMA:
        return None
    missing_phase = details.get("missing_phase")
    if not isinstance(missing_phase, str) or missing_phase not in _MODEL_PROGRESS_LINEAGE_MISSING_PHASES:
        return None
    result: dict[str, object] = {
        "schema": _MODEL_PROGRESS_LINEAGE_SCHEMA,
        "missing_phase": missing_phase,
    }

    status = details.get("status_consume")
    if status is not None:
        if not isinstance(status, Mapping):
            return None
        projected_status: dict[str, object] = {}
        source = status.get("source")
        if isinstance(source, str) and source in _MODEL_PROGRESS_LINEAGE_SOURCES:
            projected_status["source"] = source
        else:
            return None
        for key in ("fresh", "healthy"):
            value = status.get(key)
            if type(value) is bool:
                projected_status[key] = value
            else:
                return None
        monotonic_ms = status.get("monotonic_ms")
        if type(monotonic_ms) is not int or monotonic_ms < 0 or monotonic_ms > 2**63 - 1:
            return None
        projected_status["monotonic_ms"] = monotonic_ms
        result["status_consume"] = projected_status

    mutation = details.get("model_mutation")
    if mutation is not None:
        if not isinstance(mutation, Mapping):
            return None
        projected_mutation: dict[str, object] = {}
        for key in ("model_version_first", "model_version_last", "scope_version", "monotonic_ms"):
            value = mutation.get(key)
            if type(value) is not int or value < 0 or value > 2**63 - 1:
                return None
            projected_mutation[key] = value
        ranges = mutation.get("mutation_version_ranges")
        if ranges is not None:
            if not isinstance(ranges, list) or len(ranges) > _MODEL_PROGRESS_LINEAGE_MAX_VERSION_RANGES:
                return None
            projected_ranges: list[list[int]] = []
            for version_range in ranges:
                if not isinstance(version_range, list) or len(version_range) != 2:
                    return None
                start, end = version_range
                if type(start) is not int or type(end) is not int or not 0 <= start <= end <= 2**63 - 1:
                    return None
                projected_ranges.append([start, end])
            projected_mutation["mutation_version_ranges"] = projected_ranges
        truncated = mutation.get("mutation_ranges_truncated")
        if truncated is not None:
            if type(truncated) is not bool:
                return None
            projected_mutation["mutation_ranges_truncated"] = truncated
        omitted_count = mutation.get("mutation_ranges_omitted_count")
        if omitted_count is not None:
            if type(omitted_count) is not int or not 0 <= omitted_count <= 2_147_483_647:
                return None
            projected_mutation["mutation_ranges_omitted_count"] = omitted_count
        result["model_mutation"] = projected_mutation

    decision = details.get("updater_decision")
    if decision is not None:
        if not isinstance(decision, Mapping):
            return None
        projected_decision: dict[str, object] = {}
        value = decision.get("decision")
        if value is not None:
            if not isinstance(value, str) or value not in _MODEL_PROGRESS_LINEAGE_DECISIONS:
                return None
            projected_decision["decision"] = value
        value = decision.get("build_kind")
        if value is not None:
            if not isinstance(value, str) or value not in _MODEL_PROGRESS_LINEAGE_BUILD_KINDS:
                return None
            projected_decision["build_kind"] = value
        value = decision.get("status_count_bucket")
        if value is not None:
            if not isinstance(value, str) or value not in _MODEL_PROGRESS_LINEAGE_STATUS_COUNT_BUCKETS:
                return None
            projected_decision["status_count_bucket"] = value
        value = decision.get("updater_cycle_duration_bucket")
        if value is not None:
            if not isinstance(value, str) or value not in _MODEL_PROGRESS_LINEAGE_DURATION_BUCKETS:
                return None
            projected_decision["updater_cycle_duration_bucket"] = value
        monotonic_ms = decision.get("monotonic_ms")
        if type(monotonic_ms) is not int or monotonic_ms < 0 or monotonic_ms > 2**63 - 1:
            return None
        projected_decision["monotonic_ms"] = monotonic_ms
        result["updater_decision"] = projected_decision
    return result


def _input_arbitration_facts(row: Mapping[str, object], metadata: Mapping[str, object],
                             details: Mapping[str, object]) -> dict[str, object] | None:
    """Project the producer's capped, finalized input-arbitration envelope."""
    if details.get("schema") != _MODEL_INPUT_ARBITRATION_SCHEMA:
        return None
    source_inputs = details.get("source_inputs")
    source_inputs = source_inputs if isinstance(source_inputs, Mapping) else details
    selection_guards = details.get("selection_guards")
    selection_guards = selection_guards if isinstance(selection_guards, Mapping) else details
    split_candidate = details.get("split_candidate")
    split_candidate = split_candidate if isinstance(split_candidate, Mapping) else details

    def compact_key(source: Mapping[str, object], *keys: str) -> str:
        return next((key for key in keys if key in source), keys[-1])

    def fixed(key: str, allowed: frozenset[str]) -> str:
        value = details.get(key)
        return value if isinstance(value, str) and value in allowed else "unknown"

    def optional_fixed(key: str, allowed: frozenset[str]) -> str | None:
        if key not in details:
            return "unknown"
        value = details[key]
        if value is None:
            return None
        return value if isinstance(value, str) and value in allowed else "unknown"

    def opaque(key: str) -> str:
        value = details.get(key)
        return value if isinstance(value, str) and _OPAQUE_TOKEN.fullmatch(value) else "unknown"

    def integer(key: str, source: Mapping[str, object] | None = None) -> int | None | str:
        source = details if source is None else source
        if key not in source:
            return "unknown"
        value = source[key]
        if value is None:
            return None
        return value if type(value) is int and 0 <= value <= 2**63 - 1 else "unknown"

    def boolean(key: str, source: Mapping[str, object] | None = None) -> bool | None | str:
        source = details if source is None else source
        if key not in source:
            return "unknown"
        value = source[key]
        if value is None:
            return None
        return value if type(value) is bool else "unknown"

    def decimal_identity(key: str, source: Mapping[str, object], raw_key: str | None = None) -> str | None:
        raw_key = key if raw_key is None else raw_key
        """Keep wide nanosecond identities exact through JSON projection."""
        if raw_key not in source:
            return "unknown"
        value = source[raw_key]
        if value is None:
            return None
        if not isinstance(value, str) or not _DECIMAL_IDENTITY.fullmatch(value):
            return "unknown"
        return value if int(value) <= 2**63 - 1 else "unknown"

    def decimal_size(key: str, source: Mapping[str, object]) -> str | None:
        if key not in source:
            return "unknown"
        value = source[key]
        if value is None:
            return None
        if type(value) is int and 0 <= value <= 2**63 - 1:
            return str(value)
        if isinstance(value, str) and _DECIMAL_IDENTITY.fullmatch(value) and int(value) <= 2**63 - 1:
            return value
        return "unknown"

    corr_id = row.get("corr_id", metadata.get("corr_id"))
    flow_id = row.get("flow_id", metadata.get("flow_id"))
    trace_scope = row.get("trace_scope", metadata.get("trace_scope"))
    match = _INPUT_ARBITRATION_BUILD_TOKEN.fullmatch(corr_id) if isinstance(corr_id, str) else None
    build_token = match.group(1) if match and flow_id == corr_id and trace_scope == "flow" else "unknown"

    result: dict[str, object] = {
        "schema": _MODEL_INPUT_ARBITRATION_SCHEMA,
        "phase": fixed("phase", _MODEL_INPUT_ARBITRATION_PHASES),
        "subject_kind": fixed("subject_kind", _MODEL_INPUT_ARBITRATION_SUBJECTS),
        "build_token": build_token,
        "root_id": opaque("root_id"),
        "subject_id": opaque("subject_id"),
        "input_scope": fixed("input_scope", _MODEL_INPUT_ARBITRATION_SCOPES),
        "selection": fixed("selection", _MODEL_INPUT_ARBITRATION_SELECTIONS),
        "selection_reason": optional_fixed("selection_reason", _MODEL_INPUT_ARBITRATION_SELECTION_REASONS),
    }
    for key in ("root_rows_sampled", "root_rows_omitted", "remote_leaf_rows_sampled", "remote_leaf_rows_omitted"):
        value = integer(key)
        result[key] = value
    result["local_proof_generation"] = integer("local_proof_generation")
    for key, compact in (("local_input_size", "lb"), ("active_input_size", "ab"),
                         ("remote_input_size", "rb")):
        result[key] = integer(compact_key(source_inputs, compact, key), source_inputs)
    for key in ("filled_local_size", "filled_remote_size", "filled_transferred_size"):
        result[key] = integer(key)
    for key, compact in (("local_input_present", "lp"), ("local_input_is_staging", "ls"),
                         ("active_input_present", "ap"), ("active_input_is_staging", "as"),
                         ("remote_input_present", "rp"), ("remote_input_is_dir", "rd")):
        result[key] = boolean(compact_key(source_inputs, compact, key), source_inputs)
    for key in ("local_proof_generation_known", "active_generation_known", "filled_local_present",
                "filled_remote_present", "filled_remote_transferable"):
        result[key] = boolean(key)
    for key, compact, previous_nested in (
        ("local_staging_descendant", "sd", "staging_descendant"),
        ("local_staging_collision_descendant", "cd", "collision_descendant"),
        ("split_has_verified_leaf", "sv", "verified_split_leaf"),
        ("local_candidate_eligible", "lce", "local_candidate_eligible"),
        ("local_size_ge_active", "sga", "size_ge_active"),
        ("remote_indicates_newer", "rn", "remote_newer"),
    ):
        result[key] = boolean(compact_key(selection_guards, compact, previous_nested, key), selection_guards)

    split_boolean_fields = {
        "split_candidate_local_present": "local_present",
        "split_candidate_local_mtime_known": "local_mtime_known",
        "split_candidate_remote_mtime_known": "remote_mtime_known",
        "split_candidate_strict_verified": "strict_verified",
        "split_candidate_portable_queue_exclusion_match": "portable_queue_exclusion_match",
    }
    for output_key, nested_key in split_boolean_fields.items():
        raw_key = nested_key if split_candidate is not details else output_key
        result[output_key] = boolean(raw_key, split_candidate)
    for output_key, nested_key in (("split_candidate_local_size", "local_size"),
                                   ("split_candidate_remote_size", "remote_size"),
                                   ("split_candidate_active_size", "active_size")):
        raw_key = nested_key if split_candidate is not details else output_key
        result[output_key] = decimal_size(raw_key, split_candidate)
    for output_key, nested_key in (("split_candidate_local_mtime_ns", "local_mtime_ns"),
                                   ("split_candidate_remote_mtime_ns", "remote_mtime_ns")):
        raw_key = nested_key if split_candidate is not details else output_key
        result[output_key] = decimal_identity(output_key, split_candidate, raw_key)
    for output_key, nested_key in (
        ("split_candidate_local_object_ref", "local_object_ref"),
        ("split_candidate_active_object_ref", "active_object_ref"),
    ):
        raw_key = nested_key if split_candidate is not details else output_key
        value = split_candidate.get(raw_key)
        result[output_key] = value if isinstance(value, str) and _OPAQUE_TOKEN.fullmatch(value) else (
            None if value is None else "unknown"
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
        raw_key = nested_key if split_candidate is not details else output_key
        result[output_key] = boolean(raw_key, split_candidate)
    collision_scope_key = "local_collision_scope" if split_candidate is not details else "split_candidate_local_collision_scope"
    collision_scope = split_candidate.get(collision_scope_key)
    result["split_candidate_local_collision_scope"] = (
        collision_scope if isinstance(collision_scope, str) and collision_scope in {"leaf", "ancestor", "none", "unknown"}
        else "unknown"
    )
    for output_key, nested_key in (("split_candidate_active_mtime_ns", "active_mtime_ns"),):
        raw_key = nested_key if split_candidate is not details else output_key
        result[output_key] = decimal_identity(output_key, split_candidate, raw_key)
    provenance_key = "provenance" if split_candidate is not details else "split_candidate_provenance"
    if provenance_key not in split_candidate:
        result["split_candidate_provenance"] = "unknown"
    elif split_candidate[provenance_key] is None:
        result["split_candidate_provenance"] = None
    else:
        provenance = split_candidate[provenance_key]
        result["split_candidate_provenance"] = (
            provenance if isinstance(provenance, str) and provenance in _MODEL_INPUT_ARBITRATION_SPLIT_PROVENANCE
            else "unknown"
        )
    state = details.get("filled_state")
    result["filled_state"] = state if isinstance(state, str) and state in _MODEL_INPUT_ARBITRATION_STATES else "unknown"
    if result["phase"] == "root_source":
        provenance = details.get("root_source")
        provenance = provenance if isinstance(provenance, Mapping) else details.get("p")
        provenance = provenance if isinstance(provenance, Mapping) else {}

        def nested_opaque(key: str) -> str | None:
            if key not in provenance:
                return "unknown"
            value = provenance[key]
            if value is None:
                return None
            return value if isinstance(value, str) and _OPAQUE_TOKEN.fullmatch(value) else "unknown"

        result["local_root_object_digest"] = (
            nested_opaque("lo") if "lo" in provenance else nested_opaque("local_root_object_digest")
        )
        result["local_proof_session_digest"] = (
            nested_opaque("ps") if "ps" in provenance else nested_opaque("local_proof_session_digest")
        )
        proof_bound_key = "pb" if "pb" in provenance else "local_proof_object_bound"
        result["local_proof_object_bound"] = boolean(proof_bound_key, provenance)
    return result


def _completion_scan_join_facts(details: Mapping[str, object], message: object) -> dict[str, object] | None:
    if details.get("schema") != _COMPLETION_SCAN_JOIN_SCHEMA or message not in {
            "scan_root_adopted", "active_scan_root_adopted"}:
        return None
    active = message == "active_scan_root_adopted"
    payload = details if active else details.get("p")
    payload = payload if isinstance(payload, Mapping) else {}

    def lookup(compact: str, canonical: str) -> str:
        return compact if compact in payload else canonical

    def opaque(compact: str, canonical: str) -> str | None:
        key = lookup(compact, canonical)
        if key not in payload:
            return "unknown"
        value = payload[key]
        if value is None:
            return None
        return value if isinstance(value, str) and _OPAQUE_TOKEN.fullmatch(value) else "unknown"

    def boolean(compact: str, canonical: str) -> bool | None | str:
        key = lookup(compact, canonical)
        if key not in payload:
            return "unknown"
        value = payload[key]
        return value if value is None or type(value) is bool else "unknown"

    mode = payload.get("m", payload.get("local_scan_mode"))
    result = {
        "schema": _COMPLETION_SCAN_JOIN_SCHEMA,
        "local_scan_mode": mode if isinstance(mode, str) and mode in _COMPLETION_SCAN_JOIN_MODES else "unknown",
        "scan_source_root_object_digest": opaque("so", "scan_source_root_object_digest"),
        "accepted_root_object_digest": opaque("ao", "accepted_root_object_digest"),
        "source_pair_scanned": boolean("sp", "source_pair_scanned"),
        "source_pair_completed": boolean("cp", "source_pair_completed"),
        "source_pair_unknown": boolean("up", "source_pair_unknown"),
        "source_pair_targeted": boolean("tp", "source_pair_targeted"),
        "target_pair_covered": boolean("tc", "target_pair_covered"),
    }
    outcome = payload.get("ro", payload.get("root_scan_outcome"))
    result["root_scan_outcome"] = outcome if isinstance(outcome, str) and outcome in {
        "complete", "incomplete", "missing", "unknown",
    } else "unknown"
    coverage = payload.get("rc", payload.get("root_outcome_coverage"))
    result["root_outcome_coverage"] = coverage if isinstance(coverage, str) and coverage in {
        "complete", "omitted", "unknown",
    } else "unknown"
    for compact, canonical in (("rf", "root_final_complete"), ("rs", "root_staging_complete")):
        result[canonical] = boolean(compact, canonical)
    if active:
        selected_root_ref = payload.get("selected_root_ref")
        result["selected_root_ref"] = (
            selected_root_ref if isinstance(selected_root_ref, str)
            and re.fullmatch(r"[0-9a-f]{16}", selected_root_ref) else None
        )
        for key in (
            "root_in_scan_result", "root_in_setter_input", "root_is_staging",
            "handoff_suppressed", "current_process_final_publication", "scan_final", "scan_failed",
            "scanned_pair", "completed_pair", "unknown_pair", "scan_started_at_known",
            "selected_root_omissions",
        ):
            value = payload.get(key)
            result[key] = value if type(value) is bool else None
        result["active_scan_digest"] = (
            payload.get("active_scan_digest")
            if isinstance(payload.get("active_scan_digest"), str)
            and re.fullmatch(r"[0-9a-f]{12}", payload["active_scan_digest"]) else None
        )
        for key in ("scan_generation", "scan_started_at_ms"):
            value = payload.get(key)
            result[key] = str(value) if type(value) is int and 0 <= value <= 2**63 - 1 else None
    return result


def _local_scan_tick_facts(details: Mapping[str, object]) -> dict[str, object] | None:
    payload = details.get("local_scan_tick")
    if not isinstance(payload, Mapping):
        return None

    def boolean(key: str) -> bool | None | str:
        if key not in payload:
            return "unknown"
        value = payload[key]
        return value if value is None or type(value) is bool else "unknown"

    mode = payload.get("m")
    session = payload.get("s")
    generation = payload.get("g")
    result: dict[str, object] = {
        "present": boolean("p"),
        "mode": mode if isinstance(mode, str) and mode in _SCAN_TICK_MODES else "unknown",
        "session_digest": (
            "unknown" if "s" not in payload else
            session if session is None or (isinstance(session, str) and _SCAN_SESSION_DIGEST.fullmatch(session)) else "unknown"
        ),
        "generation": (
            "unknown" if "g" not in payload else
            generation if generation is None or (type(generation) is int and 0 <= generation <= 2**63 - 1)
            else "unknown"
        ),
    }
    for field, compact in _SCAN_TICK_BOOLEAN_KEYS.items():
        if field == "present":
            continue
        result[field] = boolean(compact)
    return result


def _scan_lifecycle_facts(
        details: Mapping[str, object], message: object, corr_id: object,
) -> dict[str, object] | None:
    if not isinstance(message, str) or message not in _SCAN_LIFECYCLE_MESSAGES:
        return None
    result: dict[str, object] = {"message": message}
    side = details.get("scanner_side")
    result["scanner_side"] = side if isinstance(side, str) and side in {"local", "remote"} else "unknown"
    session_match = (
        re.fullmatch(r"(?:local|remote):([0-9a-f]{12})", corr_id)
        if result["scanner_side"] in {"local", "remote"} and isinstance(corr_id, str) else None
    )
    if session_match is not None and corr_id.startswith(result["scanner_side"] + ":"):
        result["session_digest"] = session_match.group(1)
    else:
        result["session_digest"] = "unknown"
    for key in _SCAN_LIFECYCLE_COUNTERS:
        value = details.get(key)
        result[key] = (
            "unknown" if key not in details else
            value if value is None or (type(value) is int and 0 <= value <= 2**63 - 1) else "unknown"
        )
    for key in ("targeted", "final", "full", "progress", "failed", "handoff_root_present"):
        if key not in details:
            result[key] = "unknown"
        else:
            value = details[key]
            result[key] = value if value is None or type(value) is bool else "unknown"
    fence = details.get("fence")
    result["fence"] = fence if fence == "none" else "unknown"
    return result


def _scanner_process_facts(
        details: Mapping[str, object], message: object, corr_id: object,
) -> dict[str, object] | None:
    if not isinstance(message, str) or message not in _SCANNER_PROCESS_MESSAGES:
        return None

    corr = re.fullmatch(r"(local|remote):([0-9a-f]{12}):((?:0|[1-9][0-9]{0,18}))", corr_id) \
        if isinstance(corr_id, str) else None
    corr_side = corr.group(1) if corr is not None else None
    corr_generation = corr.group(3) if corr is not None and int(corr.group(3)) <= 2**63 - 1 else None
    detail_side = details.get("scanner_side")
    side = detail_side if isinstance(detail_side, str) and detail_side in {"local", "remote"} else corr_side
    if side not in {"local", "remote"} or corr_side is not None and corr_side != side:
        side = "unknown"

    def exact_bool(key: str) -> bool | None | str:
        if key not in details:
            return None
        value = details.get(key)
        return value if value is None or type(value) is bool else "unknown"

    def decimal(key: str) -> str | None | str:
        if key not in details:
            return None
        value = details.get(key)
        return str(value) if type(value) is int and 0 <= value <= 2**63 - 1 else "unknown"

    result: dict[str, object] = {
        "message": message,
        "side": side,
        "run_digest": corr.group(2) if corr is not None and side != "unknown" else "unknown",
        "scan_run_ref": None,
        "generation": corr_generation if side != "unknown" else "unknown",
        "current_generation": decimal("current_generation"),
        "scanner_ref": corr_id if message == "force_scan" and isinstance(corr_id, str)
        and _OPAQUE_TOKEN.fullmatch(corr_id) else None,
        "request_ref": None,
        "decision": None,
        "targeted": exact_bool("targeted"),
        "final": exact_bool("final"),
        "full": exact_bool("full"),
        "progress": exact_bool("progress"),
        "failed": exact_bool("failed"),
        "require_successor": exact_bool("require_successor"),
        "queue_published": exact_bool("queue_published"),
        "monotonic_ms": decimal("monotonic_ms"),
        "utc": details.get("utc") if isinstance(details.get("utc"), str) and re.fullmatch(
            r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?\+00:00", details["utc"],
        ) else None,
    }
    if message == "force_scan" and "scan_run_ref" in details:
        scan_run_ref = details.get("scan_run_ref")
        result["scan_run_ref"] = (
            scan_run_ref if isinstance(scan_run_ref, str) and _SCAN_SESSION_DIGEST.fullmatch(scan_run_ref)
            else "unknown"
        )
    detail_generation = details.get("generation")
    if type(detail_generation) is int and 0 <= detail_generation <= 2**63 - 1:
        detail_generation_text = str(detail_generation)
        if corr_generation is None or detail_generation_text == corr_generation:
            result["generation"] = detail_generation_text
        else:
            result["generation"] = "unknown"
    elif "generation" in details:
        result["generation"] = "unknown"

    if "decision" in details:
        decision = details.get("decision")
        result["decision"] = decision if isinstance(decision, str) and decision in _SCANNER_PROCESS_DECISIONS else "unknown"
    if "request_correlation" in details:
        request_ref = details.get("request_correlation")
        result["request_ref"] = (
            request_ref if request_ref == "full" or isinstance(request_ref, str) and _OPAQUE_TOKEN.fullmatch(request_ref)
            else "unknown"
        )

    for prefix in ("requested", "scanned", "completed", "unknown"):
        members_key = prefix + "_members"
        raw_members = details.get(members_key)
        members: list[str] | None
        if members_key not in details:
            members = None
        elif isinstance(raw_members, (list, tuple)) and len(raw_members) <= _SCANNER_PROCESS_PAIR_REF_LIMIT:
            if all(item == "full" or isinstance(item, str) and _OPAQUE_TOKEN.fullmatch(item)
                   for item in raw_members):
                members = list(raw_members)
            else:
                members = None
        else:
            members = None
        result[prefix + "_refs"] = members
        result[prefix + "_count"] = decimal(prefix + "_pair_count")
        result[prefix + "_truncated"] = exact_bool(prefix + "_truncated")
    if message == "scan_failed":
        result.update(_scan_failure_origin_facts(details))
    return result


def _lifecycle_persist_facts(
        details: Mapping[str, object], message: object, corr_id: object,
) -> dict[str, object] | None:
    if not isinstance(message, str) or message not in _LIFECYCLE_PERSIST_MESSAGES:
        return None
    result: dict[str, object] = {
        "event": message,
        "corr_ref": corr_id if isinstance(corr_id, str) and _OPAQUE_TOKEN.fullmatch(corr_id) else None,
    }
    if message == "persist_authority_before":
        fence = details.get("fence")
        result["fence"] = fence if isinstance(fence, str) and fence in _LIFECYCLE_PERSIST_FENCES else "unknown"
        state = details.get("pre_state")
        result["pre_state"] = state if isinstance(state, str) and state in _LIFECYCLE_PERSIST_STATES else "unknown"
        for key in _LIFECYCLE_PERSIST_BOOLEANS:
            value = details.get(key)
            result[key] = value if type(value) is bool else None
        return result
    if message == "persist_authority_after":
        fence = details.get("fence")
        result["fence"] = fence if isinstance(fence, str) and fence in _LIFECYCLE_PERSIST_FENCES else "unknown"
        state = details.get("state_category")
        result["state_category"] = state if isinstance(state, str) and state in _LIFECYCLE_PERSIST_STATES else "unknown"
        return result

    def enum(key: str, allowed: frozenset[str]) -> str:
        value = details.get(key)
        return value if isinstance(value, str) and value in allowed else "unknown"

    def decimal(key: str) -> str | None:
        value = details.get(key)
        return str(value) if type(value) is int and 0 <= value <= 2**63 - 1 else None

    selected_root_ref = details.get("selected_root_ref")
    result["selected_root_ref"] = selected_root_ref if isinstance(selected_root_ref, str) and \
        _OPAQUE_TOKEN.fullmatch(selected_root_ref) else None
    result["candidate_state"] = enum("candidate_state", _LIFECYCLE_PERSIST_PUBLICATION_STATES)
    if message == "model_live_publication":
        result["live_state"] = enum("live_state", _LIFECYCLE_PERSIST_PUBLICATION_STATES)
    for key in ("candidate_local_present", "candidate_complete_local_coverage", "current_process_final_publication"):
        value = details.get(key)
        result[key] = value if type(value) is bool else None
    result["candidate_local_size"] = decimal("candidate_local_size")
    result["build_kind"] = enum("build_kind", _LIFECYCLE_PERSIST_BUILDS)
    result["adoption_kind"] = enum("adoption_kind", _LIFECYCLE_PERSIST_ADOPTIONS)
    result["candidate_version"] = decimal("candidate_version")
    result["live_version"] = decimal("live_version")
    flow_schema = details.get("local_flow_schema")
    result["exact_local_flow_join"] = {
        "schema": _LIFECYCLE_FLOW_SCHEMA if flow_schema == _LIFECYCLE_FLOW_SCHEMA else "unknown",
        "pre_poll_selected": details.get("local_flow_pre_poll_selected")
        if type(details.get("local_flow_pre_poll_selected")) is bool else None,
        "input": enum("local_flow_input", _LIFECYCLE_FLOW_INPUTS),
        "basis": enum("local_flow_basis", _LIFECYCLE_FLOW_BASES),
        "authority_entry": enum("local_flow_input_entry", _LIFECYCLE_FLOW_AUTHORITY_ENTRIES),
        "pair_complete": details.get("local_flow_pair_complete")
        if type(details.get("local_flow_pair_complete")) is bool else None,
        "pair_incomplete": details.get("local_flow_pair_incomplete")
        if type(details.get("local_flow_pair_incomplete")) is bool else None,
        "generation": decimal("local_flow_generation"),
        "bucket": enum("local_flow_bucket", _LIFECYCLE_FLOW_BUCKETS),
    }
    if message == "model_live_publication":
        result["live_local_present"] = details.get("live_local_present") \
            if type(details.get("live_local_present")) is bool else None
        result["live_complete_local_coverage"] = details.get("live_complete_local_coverage") \
            if type(details.get("live_complete_local_coverage")) is bool else None
        for key in ("scope_version", "local_size", "child_count"):
            result[key] = decimal(key)
    return result


def select_input_arbitration_rows(records: object, root_id: object) -> dict[str, object]:
    """Select app-emitted root rows and their same-build leaf/summary rows.

    ``root_id`` must be the opaque token read from a finalized app record.  An
    empty result is deliberately ``unknown``: it cannot prove the root was
    absent from an incomplete or lossy capture.
    """
    if not isinstance(root_id, str) or not _OPAQUE_TOKEN.fullmatch(root_id) or not isinstance(records, list):
        return {"state": "unknown", "build_tokens": [], "records": []}
    token_rows: set[str] = set()
    for record in records:
        if not isinstance(record, Mapping):
            continue
        facts = record.get("input_arbitration")
        if not isinstance(facts, Mapping) or facts.get("root_id") != root_id:
            continue
        token = facts.get("build_token")
        if isinstance(token, str) and _OPAQUE_TOKEN.fullmatch(token):
            token_rows.add(token)
    if not token_rows:
        return {"state": "unknown", "build_tokens": [], "records": []}
    selected = []
    for record in records:
        if not isinstance(record, Mapping):
            continue
        facts = record.get("input_arbitration")
        if not isinstance(facts, Mapping) or facts.get("build_token") not in token_rows:
            continue
        if facts.get("root_id") == root_id or facts.get("subject_kind") == "summary":
            selected.append(record)
    return {"state": "selected", "build_tokens": sorted(token_rows), "records": selected}


def _command_admission_timing_facts(details: Mapping[str, object]) -> dict[str, object] | None:
    if "admission_timing" not in details:
        return None
    timing = details.get("admission_timing")
    timing = timing if isinstance(timing, Mapping) else {}
    schema_known = timing.get("schema") == _COMMAND_ADMISSION_TIMING_SCHEMA
    correlation = timing.get("correlation")
    facts: dict[str, object] = {
        "schema": _COMMAND_ADMISSION_TIMING_SCHEMA if schema_known else "unknown",
        "correlation": (
            correlation
            if isinstance(correlation, str) and len(correlation) == 16 and re.fullmatch(r"[0-9a-f]{16}", correlation)
            else "unknown"
        ),
    }
    for key in _COMMAND_ADMISSION_TIMING_FIELDS:
        item = timing.get(key)
        facts[key] = (
            str(item)
            if schema_known and type(item) is int and 0 <= item <= 2**63 - 1
            else None
        )
    return facts


def _queue_ingress_facts(details: Mapping[str, object]) -> dict[str, object] | None:
    if details.get("schema") != "queue_ingress.v1":
        return None
    phase = details.get("phase")
    timestamp = details.get("monotonic_ns")
    if not isinstance(phase, str) or phase not in {"handler_enter", "queue_put", "before_wait", "dequeued", "callback", "wait_return"} or \
            type(timestamp) is not int or not 0 <= timestamp <= 2**63 - 1:
        return None
    result = {"schema": "queue_ingress.v1", "phase": phase, "monotonic_ns": str(timestamp)}
    if phase in {"callback", "wait_return"}:
        allowed = {"success", "failure"} if phase == "callback" else {"success", "failure", "timeout", "unknown"}
        outcome = details.get("outcome")
        if not isinstance(outcome, str) or outcome not in allowed:
            return None
        result["outcome"] = outcome
    return result


def _active_owner_progress(row: Mapping[str, object], details: Mapping[str, object],
                           source: str, stage: str, level: str, message: object) -> tuple[dict[str, object] | None, bool]:
    events = {"active_owner_progress": "info", "active_owner_terminal": "info", "active_owner_detail": "debug"}
    if source != "model_updater" or stage != "publication" or not isinstance(message, str) or events.get(message) != level:
        return None, True
    identity = details.get("owner_digest")
    status, published = details.get("status"), details.get("publication")
    if details.get("schema") != "active_progress_owner.v1" or not isinstance(identity, str) or \
            not _OPAQUE_TOKEN.fullmatch(identity) or identity != row.get("corr_id") or \
            not isinstance(status, Mapping) or not isinstance(published, Mapping):
        return None, True

    facts = _sanitize_active_owner_progress(details, include_counters=level == "debug")
    version = row.get("version")
    if facts is None or type(version) is not int or not 0 < version < 2**63:
        return None, True
    facts["collector_version"] = str(version)
    return {"kind": "completion" if message == "active_owner_terminal" else "progress", "source": source,
            "category": "model.progress.owners", "event_type": "breadcrumb", "stage": stage, "level": level,
            "numbers": {}, "active_owner_progress": facts}, False


def _projection(row: Mapping[str, object], *,
                owner_bindings: Mapping[str, str] | None = None) -> tuple[dict[str, object] | None, bool]:
    metadata = row.get("metadata") if isinstance(row.get("metadata"), Mapping) else {}
    details = row.get("details") if isinstance(row.get("details"), Mapping) else {}
    assert isinstance(metadata, Mapping) and isinstance(details, Mapping)
    category = _allowed_field(row, metadata, "category", _CATEGORIES)
    if category == "unknown":
        return None, True
    source = _allowed_field(row, metadata, "source", _SOURCES)
    event_type = _allowed_field(row, metadata, "event_type", _EVENT_TYPES)
    stage = _allowed_field(row, metadata, "stage", _STAGES)
    level = _allowed_field(row, metadata, "level", _LEVELS)
    message = row.get("message", metadata.get("message"))
    if category == "model.progress.owners":
        owner_ref = details.get("owner_digest")
        process_ref = owner_bindings.get(owner_ref) if owner_bindings and isinstance(owner_ref, str) else None
        if process_ref is None or details.get("process_ref") != process_ref:
            return None, True
        return _active_owner_progress(row, details, source, stage, level, message)
    queue_ingress = (
        _queue_ingress_facts(details)
        if source == "controller" and category == "queue.admission" and stage == "queue_ingress"
        and event_type == "diagnostic" and level == "info" and message == "queue_ingress" else None
    )
    if details.get("schema") == "queue_ingress.v1" and queue_ingress is None:
        return None, True
    numbers = _numeric_values(row, metadata, details)
    inherited_count = details.get("inherited_remote_queued_child_count")
    if source == "model_builder" and category == "model.lifecycle" and stage == "model_arbitration" and \
            event_type == "diagnostic" and level == "info" and message == "stop_resume_trace" and \
            details.get("event") == "arbitration" and type(inherited_count) is int and 0 <= inherited_count <= 2**31 - 1:
        numbers["inherited_remote_queued_child_count"] = inherited_count
    scanner_process_event = (
        _scanner_process_facts(details, message, row.get("corr_id", metadata.get("corr_id")))
        if source == "scanner_process" and category == "scanner_process" and stage == "scan" else None
    )
    lifecycle_persist = (
        _lifecycle_persist_facts(details, message, row.get("corr_id", metadata.get("corr_id")))
        if source == "model_builder" and category == "lifecycle.persist" and stage == "persist_authority" else None
    )
    if scanner_process_event is not None:
        # Keep generation only in the decimal-string projection below; the
        # generic numeric map is consumed by JavaScript clients.
        numbers.pop("generation", None)
    lifecycle = _queue_lifecycle_facts(details) if category == "queue.lifecycle" else None
    lftp_status_authority = (
        _lftp_status_authority_facts(details, message, row.get("corr_id", metadata.get("corr_id")))
        if category == "transfer.lftp.status" else None
    )
    lftp_status_membership = (
        _lftp_status_membership_facts(details, message)
        if category == "transfer.lftp.membership" else None
    )
    gate = _completion_gate_facts(details, message, source, stage) if category == "completion.gate" else None
    proof_transition = (
        _local_root_proof_transition_facts(details, message)
        if category == "scan.root_shape" else None
    )
    source_adoption = (
        _local_source_adoption_facts(details, message)
        if source == "model_builder" and category == "scan.root_shape" else None
    )
    candidate_pair_fallback = (
        _candidate_pair_fallback_facts(details, message)
        if source == "model_updater" and category == "model.candidate" and stage == "model" else None
    )
    final_move = (
        _final_move_publication_facts(details, message) if category == "final_move.publication" else None
    )
    automatic_move_boundary = (
        _automatic_move_copy_boundary_facts(message, details)
        if category == "completion.gate" else None
    )
    command = _lftp_command_facts(details) if category == "transfer.lftp.command" else None
    delete_local = _delete_local_command_facts(row, metadata, details)
    readiness = _queue_readiness_facts(row.get("message"), details) if category == "queue.readiness" else None
    authority_handoff = _queue_authority_handoff_facts(
        row, details, source, category, event_type, stage,
    )
    model_page_snapshot = _model_page_snapshot_facts(details) if category == "model_page_snapshot" else None
    model_finalization = _model_finalization_facts(details) if category == "model.finalization" else None
    model_progress_lineage = _model_progress_lineage_facts(details) if category == "model.progress" else None
    model_publication_retry = (
        _model_publication_retry_facts(details)
        if source == "controller" and category == "model.candidate" and event_type == "state_transition"
        and stage == "model" and level == "info" and message == "model_publication_retry" else None
    )
    command_admission_timing = (
        _command_admission_timing_facts(details)
        if source == "controller" and category == "controller" and stage == "command" else None
    )
    input_arbitration = _input_arbitration_facts(row, metadata, details)
    scan_join = (
        _completion_scan_join_facts(details, message)
        if category == "scan.authority" and message in {"scan_root_adopted", "active_scan_root_adopted"} else None
    )
    postmove_reconcile = None
    if source == "model_updater" and category == "scan.root_shape" and \
            stage == "remote_scanner_stream" and message == "root_shape" and \
            details.get("schema") == "scan.root_shape.v1" and details.get("scanner_side") == "local":
        phase = details.get("postmove_reconcile_phase")
        root_ref = details.get("selected_root_ref")
        if phase in {"reconcile_delta_input", "reconcile_delta_output", "reconcile_final_input", "reconcile_final_output"} \
                and isinstance(root_ref, str) and re.fullmatch(r"[0-9a-f]{16}", root_ref):
            entry = details.get("local_input_entry")
            local_pair = details.get("local_pair_state")
            remote_pair = details.get("remote_pair_state")
            postmove_reconcile = {
                "phase": phase,
                "root_ref": root_ref,
                "local_input_entry": entry if isinstance(entry, str)
                and entry in _LIFECYCLE_FLOW_AUTHORITY_ENTRIES else "unknown",
                "local_pair": local_pair if isinstance(local_pair, str) and local_pair in {"complete", "incomplete", "unknown"} else "unknown",
                "remote_pair": remote_pair if isinstance(remote_pair, str) and remote_pair in {"complete", "incomplete", "unknown"} else "unknown",
                "local_member": details.get("local_member") if type(details.get("local_member")) is bool else None,
                "omitted": details.get("postmove_reconcile_omitted")
                if type(details.get("postmove_reconcile_omitted")) is bool else None,
            }
    has_local_scan_tick = category == "scan.adoption" or (
        category == "scan.authority" and details.get("schema") == _MODEL_INPUT_ARBITRATION_SCHEMA
        and details.get("phase") == "root_source"
    )
    local_scan_tick = _local_scan_tick_facts(details) if has_local_scan_tick else None
    scan_lifecycle = _scan_lifecycle_facts(details, message, row.get("corr_id")) if category == "scan.lifecycle" else None
    if category == "final_move.publication" and isinstance(message, str) and message in _FINAL_MOVE_PUBLICATION_MESSAGES and final_move is None:
        return None, True
    if category == "queue.readiness" and readiness is None:
        return None, True
    if details.get("schema") == _QUEUE_AUTHORITY_INTAKE_SCHEMA and authority_handoff is None:
        return None, True
    if category == "model_page_snapshot" and model_page_snapshot is None:
        return None, True
    if category == "model.finalization" and model_finalization is None:
        return None, True
    if details.get("schema") == _MODEL_PROGRESS_LINEAGE_SCHEMA and model_progress_lineage is None:
        return None, True
    if details.get("schema") == _MODEL_PUBLICATION_RETRY_SCHEMA and (
        source != "controller" or category != "model.candidate" or event_type != "state_transition"
        or stage != "model" or level != "info" or message != "model_publication_retry"
    ):
        return None, True
    if details.get("schema") == _MODEL_INPUT_ARBITRATION_SCHEMA and (
        category != "scan.authority" or row.get("message", metadata.get("message")) != "input_arbitration_witness"
    ):
        return None, True
    if details.get("schema") == _COMPLETION_SCAN_JOIN_SCHEMA and (
        category != "scan.authority" or message not in {"scan_root_adopted", "active_scan_root_adopted"}
        or scan_join is None
    ):
        return None, True
    lifecycle_event = lifecycle.get("event") if lifecycle else None
    if event_type == "completion" or stage == "terminal" or lifecycle_event in {"queue_retired", "operation_retired"} or details.get("final") is True or details.get("completed") is True:
        kind = "completion"
    elif category == "model.progress" or event_type == "progress" or lifecycle_event == "status_membership" or any(key in numbers for key in ("progress", "percent", "processed")):
        kind = "progress"
    elif category in {"status", "transfer.lftp.status", "lftp.status"} or event_type == "status":
        kind = "status"
    else:
        kind = "event"
    result = {
        "kind": kind,
        "source": source,
        "category": category,
        "event_type": event_type,
        "stage": stage,
        "level": level,
        "numbers": numbers,
    }
    if lifecycle is not None:
        result["lifecycle"] = lifecycle
    if queue_ingress is not None:
        result["queue_ingress"] = queue_ingress
    if lftp_status_authority is not None:
        result["lftp_status_authority"] = lftp_status_authority
    if lftp_status_membership is not None:
        result["lftp_status_membership"] = lftp_status_membership
    if gate is not None:
        result["completion_gate"] = gate
    if proof_transition is not None:
        result["local_root_proof_transition"] = proof_transition
    if source_adoption is not None:
        result["source_adoption"] = source_adoption
    if candidate_pair_fallback is not None:
        result["candidate_pair_fallback"] = candidate_pair_fallback
    if final_move is not None:
        result["final_move_publication"] = final_move
    if automatic_move_boundary is not None:
        result["automatic_move_copy_boundary"] = automatic_move_boundary
    if command is not None:
        result["lftp_command"] = command
    if delete_local is not None:
        result.update(delete_local)
    if readiness is not None:
        result["queue_readiness"] = readiness
    if authority_handoff is not None:
        result["queue_authority_handoff"] = authority_handoff
    if model_page_snapshot is not None:
        result["model_page_snapshot"] = model_page_snapshot
    if model_finalization is not None:
        result["model_finalization"] = model_finalization
    if model_progress_lineage is not None:
        result["model_progress_lineage"] = model_progress_lineage
    numeric_progress = _sanitize_numeric_progress(details) if category in {"model.progress", "scan.authority"} else None
    if numeric_progress is not None:
        result["numeric_progress"] = numeric_progress
    if model_publication_retry is not None:
        result["model_publication_retry"] = model_publication_retry
    if command_admission_timing is not None:
        result["command_admission_timing"] = command_admission_timing
    if input_arbitration is not None:
        result["input_arbitration"] = input_arbitration
    if scan_join is not None:
        result["scan_join"] = scan_join
    if postmove_reconcile is not None:
        result["postmove_reconcile"] = postmove_reconcile
    if local_scan_tick is not None:
        result["local_scan_tick"] = local_scan_tick
    if scan_lifecycle is not None:
        result["scan_lifecycle"] = scan_lifecycle
    if scanner_process_event is not None:
        result["scanner_process_event"] = scanner_process_event
    if lifecycle_persist is not None:
        result["lifecycle_persist"] = lifecycle_persist
    return result, False


@dataclass
class _FileState:
    fd: int
    dev: int
    ino: int
    name: str
    cursor: int
    tail: bytes
    active: bool
    last_seen: int
    committed_cursor: int
    predecessor: tuple[int, int] | None = None


@dataclass
class _BlockRange:
    source: _FileState
    start: int
    end: int
    count: int


@dataclass
class _PendingBlock:
    ranges: list[_BlockRange]
    rows: list[bytes]
    row_bytes: int = 0
    has_owner: bool = False


class BreadcrumbSpoolCapture:
    """Read a bounded, typed projection from an already verified spool FD."""

    def __init__(
        self,
        spool: int | str | os.PathLike[str],
        sink: JsonArtifactSink,
        *,
        max_bytes: int = 131072,
        max_millis: int = 250,
        max_records: int = 128,
        max_tail_bytes: int = 65536,
        max_files: int = 32,
        max_output_bytes: int = 262144,
        block_directory: str | os.PathLike[str] | None = None,
        max_blocks: int = 2,
        max_health_age_ms: int = 2000,
        pack_rotated_ranges: bool = False,
        owner_bindings: Mapping[str, str] | None = None,
    ) -> None:
        if type(max_bytes) is not int or not 1 <= max_bytes <= 1048576:
            raise ObserverCaptureError("capture byte bound is invalid")
        if type(max_millis) is not int or not 1 <= max_millis <= 2000:
            raise ObserverCaptureError("capture time bound is invalid")
        if type(max_records) is not int or not 4 <= max_records <= 4096:
            raise ObserverCaptureError("capture record bound is invalid")
        if type(max_tail_bytes) is not int or not 1 <= max_tail_bytes <= 65536:
            raise ObserverCaptureError("capture partial-line bound is invalid")
        if type(max_files) is not int or not 2 <= max_files <= 256:
            raise ObserverCaptureError("capture file bound is invalid")
        if type(max_output_bytes) is not int or not 1024 <= max_output_bytes <= 4 * 1024 * 1024:
            raise ObserverCaptureError("capture output bound is invalid")
        if block_directory is not None and (type(max_blocks) is not int or max_blocks < 1
                or type(max_health_age_ms) is not int or max_health_age_ms < 1):
            raise ObserverCaptureError("capture block bounds are invalid")
        if owner_bindings and block_directory is None:
            raise ObserverCaptureError("selected owner projection requires capture blocks")
        self.sink = sink
        self._owner_bindings = dict(owner_bindings or {})
        self.max_bytes = max_bytes
        self.max_millis = max_millis
        self.max_records = max_records
        self.max_tail_bytes = max_tail_bytes
        self.max_files = max_files
        self.max_output_bytes = max_output_bytes
        self._directory_fd = self._take_directory_fd(spool)
        self._owns_directory_fd = True
        self._block_fd: int | None = None
        if block_directory is not None:
            try:
                self._block_fd = self._take_directory_fd(block_directory)
                directory_info = os.fstat(self._block_fd)
                source_info = os.fstat(self._directory_fd)
                if stat.S_IMODE(directory_info.st_mode) & 0o077 or (
                    directory_info.st_dev, directory_info.st_ino
                ) == (source_info.st_dev, source_info.st_ino):
                    raise ObserverCaptureError("capture block directory is not private and separate")
            except BaseException:
                if self._block_fd is not None:
                    os.close(self._block_fd)
                os.close(self._directory_fd)
                raise
        self._block_count = 0
        self._block_digest: str | None = None
        self._block_has_owner = False
        self._max_blocks = max_blocks
        self._max_health_age_ms = max_health_age_ms
        self._pack_rotated_ranges = pack_rotated_ranges and block_directory is not None
        self._verified_rotation_count = 0
        self._block_capture_ref = os.urandom(16).hex() if self._block_fd is not None else None
        self._pending_block: _PendingBlock | None = None
        self._files: OrderedDict[tuple[int, int], _FileState] = OrderedDict()
        self._session: str | None = None
        self._health_baseline: dict[str, int] = {}
        self._last_health: dict[str, object] = {}
        self._active_key: tuple[int, int] | None = None
        self._armed = False
        self._terminal = False
        self._poll_index = 0
        self._emitted_records = 0
        self._emitted_bytes = 0
        self._source_bytes = 0
        self._unsupported_records = 0
        self._loss_reason: str | None = None
        self._loss_count = 0

    @classmethod
    def from_verified_directory_fd(cls, directory_fd: int, sink: JsonArtifactSink, **kwargs: object) -> "BreadcrumbSpoolCapture":
        return cls(directory_fd, sink, **kwargs)

    @staticmethod
    def _take_directory_fd(spool: int | str | os.PathLike[str]) -> int:
        if isinstance(spool, int):
            try:
                info = os.fstat(spool)
            except OSError as exc:
                raise ObserverCaptureError("verified spool directory FD is unavailable") from exc
            if not stat.S_ISDIR(info.st_mode):
                raise ObserverCaptureError("verified spool directory FD is not a directory")
            try:
                return os.dup(spool)
            except OSError as exc:
                raise ObserverCaptureError("verified spool directory FD cannot be held") from exc
        path = Path(spool)
        try:
            before = path.lstat()
            if stat.S_ISLNK(before.st_mode) or not stat.S_ISDIR(before.st_mode):
                raise ObserverCaptureError("spool path is not a real directory")
            flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
            descriptor = os.open(path, flags)
            after = os.fstat(descriptor)
            if (int(before.st_dev), int(before.st_ino)) != (int(after.st_dev), int(after.st_ino)):
                os.close(descriptor)
                raise ObserverCaptureError("spool directory changed while opening")
            return descriptor
        except ObserverCaptureError:
            raise
        except OSError as exc:
            raise ObserverCaptureError("spool directory cannot be opened safely") from exc

    def close(self) -> None:
        for state in list(self._files.values()):
            try:
                os.close(state.fd)
            except OSError:
                pass
        self._files.clear()
        if self._owns_directory_fd:
            try:
                os.close(self._directory_fd)
            except OSError:
                pass
            self._owns_directory_fd = False
        if self._block_fd is not None:
            os.close(self._block_fd)
            self._block_fd = None

    def __enter__(self) -> "BreadcrumbSpoolCapture":
        return self

    def __exit__(self, *_args: object) -> None:
        self.close()

    def _marker_present(self) -> bool:
        try:
            info = os.stat(_MARKER_NAME, dir_fd=self._directory_fd, follow_symlinks=False)
        except FileNotFoundError:
            return False
        except OSError as exc:
            raise ObserverCaptureError("spool marker cannot be inspected") from exc
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
            raise ObserverCaptureError("spool marker is unsafe")
        return True

    def _read_health(self) -> dict[str, object]:
        flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
        try:
            fd = os.open(_HEALTH_NAME, flags, dir_fd=self._directory_fd)
        except OSError as exc:
            raise ObserverCaptureError("spool health is unavailable") from exc
        try:
            info = os.fstat(fd)
            if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
                raise ObserverCaptureError("spool health is unsafe")
            if info.st_size > _MAX_HEALTH_BYTES:
                raise ObserverCaptureError("spool health is oversized")
            chunks: list[bytes] = []
            remaining = int(info.st_size)
            while remaining:
                chunk = os.read(fd, min(65536, remaining))
                if not chunk:
                    break
                chunks.append(chunk)
                remaining -= len(chunk)
            try:
                value = json.loads(b"".join(chunks).decode("utf-8"))
            except (UnicodeError, json.JSONDecodeError) as exc:
                raise ObserverCaptureError("spool health is unreadable") from exc
        except ObserverCaptureError:
            raise
        except OSError as exc:
            raise ObserverCaptureError("spool health is unreadable") from exc
        finally:
            os.close(fd)
        if not isinstance(value, dict) or value.get("schema") != "breadcrumb_durable_health.v1":
            raise ObserverCaptureError("spool health schema is invalid")
        session = value.get("session_id")
        if not isinstance(session, str) or not session:
            raise ObserverCaptureError("spool session is invalid")
        if value.get("offline_retrieval") != "valid" or value.get("session_boundary_written") is not True:
            raise ObserverCaptureError("spool health is not armable")
        if value.get("health_publish_ok") is not True:
            raise ObserverCaptureError("spool health publication is invalid")
        for key in (*_HEALTH_COUNTERS, "rotation_count"):
            counter = value.get(key)
            if type(counter) is not int or not 0 <= counter <= 2**63 - 1:
                raise ObserverCaptureError("spool health counter is invalid")
        return value

    def _inventory(self) -> dict[str, tuple[int, int, int]]:
        result: dict[str, tuple[int, int, int]] = {}
        try:
            entries = os.scandir(self._directory_fd)
        except OSError as exc:
            raise ObserverCaptureError("spool directory cannot be inventoried") from exc
        try:
            for entry in entries:
                name = entry.name
                if name != _ACTIVE_NAME and _ROTATED_NAME.fullmatch(name) is None:
                    continue
                try:
                    info = entry.stat(follow_symlinks=False)
                except OSError as exc:
                    raise ObserverCaptureError("spool file cannot be inspected") from exc
                if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
                    raise ObserverCaptureError("spool file is not a regular file")
                result[name] = (int(info.st_dev), int(info.st_ino), int(info.st_size))
        finally:
            entries.close()
        return result

    def _open_file(self, name: str, *, cursor: int, active: bool) -> _FileState:
        flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
        fd = -1
        try:
            fd = os.open(name, flags, dir_fd=self._directory_fd)
            info = os.fstat(fd)
        except OSError as exc:
            if fd >= 0:
                try:
                    os.close(fd)
                except OSError:
                    pass
            raise ObserverCaptureError("spool file cannot be opened") from exc
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
            os.close(fd)
            raise ObserverCaptureError("spool file is not a regular file")
        if cursor < 0 or cursor > int(info.st_size):
            os.close(fd)
            raise ObserverCaptureError("spool cursor is invalid")
        key = (int(info.st_dev), int(info.st_ino))
        return _FileState(fd, key[0], key[1], name, cursor, b"", active, self._poll_index, cursor)

    def _close_file(self, key: tuple[int, int]) -> None:
        state = self._files.pop(key, None)
        if state is not None:
            try:
                os.close(state.fd)
            except OSError:
                pass

    def _emit(self, state: str, *, cursor_start: int = 0, cursor_end: int = 0, bytes_read: int = 0,
              records: int = 0, reason: str | None = None, projection: Mapping[str, object] | None = None,
              health: Mapping[str, object] | None = None, budget: Mapping[str, object] | None = None,
              input_file: _FileState | None = None,
              **extra: object) -> bool:
        if self._terminal and state != "stopped":
            return False
        current_health = health or {}
        delta = _deltas(current_health, self._health_baseline)
        capture: dict[str, object] = {
            "state": state,
            "utc_ms": int(time.time_ns() // 1_000_000),
            "monotonic_ms": int(time.monotonic() * 1000),
            "cursor_start": max(0, int(cursor_start)),
            "cursor_end": max(0, int(cursor_end)),
            "bytes_read": max(0, int(bytes_read)),
            "records": max(0, int(records)),
            "lost": max(0, delta.get("lost", 0)),
            "health_lost": max(0, delta.get("lost", 0)),
            "health_critical_lost": max(0, delta.get("critical_lost", 0)),
            "health_normal_lost": max(0, delta.get("normal_lost", 0)),
            "health_unknown": max(0, delta.get("unknown", 0)),
            "health_unresolved": max(0, delta.get("unresolved", 0)),
            "health_critical_ingress_rejected": max(0, delta.get("upstream_critical_ingress_rejected", 0)),
            "health_normal_ingress_rejected": max(0, delta.get("upstream_normal_ingress_rejected", 0)),
            "session_hash": _hash(self._session),
            "rotation_count": _counter(current_health.get("rotation_count")),
        }
        if reason is not None:
            capture["reason"] = reason
        if projection is not None:
            capture["projection"] = dict(projection)
        if budget is not None:
            capture["budget"] = dict(budget)
        capture.update(extra)
        artifact = {"schema": "breadcrumb-spool-capture.v1", "event": "spool", "phase": state, "outcome": "success", "capture": capture}
        if input_file is not None:
            self._buffer_block_row(input_file, cursor_start, cursor_end, artifact,
                                   projection is not None and "active_owner_progress" in projection)
            return True
        encoded_size = len(json.dumps(artifact, sort_keys=True, separators=(",", ":")).encode("utf-8"))
        # Leave room for one terminal receipt.  A minimal loss/terminal receipt
        # is still attempted when the ordinary output budget is exhausted.
        if state not in {"loss", "stopped"} and (
            self._emitted_records >= self.max_records - 2 or self._emitted_bytes + encoded_size > self.max_output_bytes
        ):
            return False
        try:
            self.sink.persist(artifact)
        except Exception as exc:
            raise ObserverCaptureError("capture artifact cannot be persisted") from exc
        self._emitted_records += 1
        self._emitted_bytes += encoded_size
        if state == "stopped":
            self._terminal = True
        return True

    def _loss(self, reason: str, health: Mapping[str, object], **fields: object) -> None:
        self._loss_reason = reason
        self._loss_count += 1
        self._emit("loss", reason=reason, health=health, **fields)
        self._terminal = True

    def _block_health(self, health: Mapping[str, object], *, starting: bool = False) -> None:
        updated = health.get("updated_ms")
        states = {"RUNNING"} if starting else {"RUNNING", "TERMINAL"}
        if health.get("state") not in states or type(updated) is not int or not (
            0 <= time.time_ns() // 1_000_000 - updated <= self._max_health_age_ms
        ):
            raise ObserverCaptureError("capture block writer health is stale or unavailable")

    def _block_writer_health(self) -> dict[str, object]:
        health = self._read_health()
        self._block_health(health)
        if (self._marker_present() or health.get("session_id") != self._session
                or _has_unaccounted_health_loss(_deltas(health, self._health_baseline))):
            raise ObserverCaptureError("capture block writer session or loss changed")
        return health

    def _adopt_block_rotation(self, source: _FileState, inventory: Mapping[str, tuple[int, int, int]],
                              health: Mapping[str, object]) -> tuple[int, int, int]:
        source_key = (source.dev, source.ino)
        active = inventory.get(_ACTIVE_NAME)
        predecessors = [name for name, info in inventory.items()
                        if _ROTATED_NAME.fullmatch(name) and info[:2] == source_key]
        previous_rotation = (self._verified_rotation_count if self._pack_rotated_ranges else
                             _counter(self._last_health.get("rotation_count")))
        if (source.name != _ACTIVE_NAME or not source.active or self._active_key != source_key
                or active is None or active[:2] in self._files or len(predecessors) != 1
                or len(self._files) >= self.max_files
                or _counter(health.get("rotation_count")) != previous_rotation + 1):
            raise ObserverCaptureError("capture block rotation has no verified successor")
        predecessor = predecessors[0]
        for name, info in inventory.items():
            if name in {_ACTIVE_NAME, predecessor}:
                continue
            previous = self._files.get(info[:2])
            if previous is None or previous.name != name:
                raise ObserverCaptureError("capture block rotation has an unobserved predecessor")
        for previous in self._files.values():
            if previous is not source and previous.name not in inventory:
                if previous.tail or previous.committed_cursor != os.fstat(previous.fd).st_size:
                    raise ObserverCaptureError("capture block rotation lost unread source")

        successor = self._open_file(_ACTIVE_NAME, cursor=0, active=True)
        try:
            successor_info = os.fstat(successor.fd)
            if (successor.dev, successor.ino, successor_info.st_size) != active or successor_info.st_nlink == 0:
                raise ObserverCaptureError("capture block successor identity changed")
            data = os.pread(successor.fd, min(active[2], self.max_tail_bytes + 1), 0)
            first, separator, _ = data.partition(b"\n")
            if not separator:
                raise ObserverCaptureError("capture block successor has no complete row")
            try:
                row = json.loads(first.decode("utf-8"))
            except (UnicodeError, json.JSONDecodeError) as exc:
                raise ObserverCaptureError("capture block successor row is invalid") from exc
            if not isinstance(row, Mapping) or row.get("session_id") != self._session or _counter(row.get("version")) < 1:
                raise ObserverCaptureError("capture block successor row does not match the writer")
            confirmed = self._block_writer_health()
            retained = os.fstat(source.fd)
            if (confirmed.get("rotation_count") != health.get("rotation_count")
                    or inventory != self._inventory() or retained.st_nlink == 0
                    or (retained.st_dev, retained.st_ino, retained.st_size) != inventory[predecessor]):
                raise ObserverCaptureError("capture block rotation changed during verification")
        except BaseException:
            os.close(successor.fd)
            raise

        source.name = predecessor
        source.active = False
        successor.predecessor = source_key
        self._active_key = (successor.dev, successor.ino)
        self._files[self._active_key] = successor
        self._last_health = confirmed
        self._verified_rotation_count = _counter(confirmed.get("rotation_count"))
        return inventory[predecessor]

    def _block_fence(self, block: _PendingBlock) -> None:
        health = self._block_writer_health()
        inventory = self._inventory()
        for index, span in enumerate(block.ranges):
            source = span.source
            held = os.fstat(source.fd)
            key = (source.dev, source.ino)
            if (not stat.S_ISREG(held.st_mode) or held.st_nlink == 0 or (held.st_dev, held.st_ino) != key
                    or held.st_size < max(span.end, source.cursor) or span.start != source.committed_cursor):
                raise ObserverCaptureError("capture block source replaced, truncated or unavailable")
            present = inventory.get(source.name)
            if present is None or present[:2] != key:
                present = self._adopt_block_rotation(source, inventory, health)
            if present[2] < max(span.end, source.cursor):
                raise ObserverCaptureError("capture block source replaced, truncated or unavailable")
            if index + 1 < len(block.ranges):
                following = block.ranges[index + 1]
                if (source.active or source.tail or present[2] != held.st_size or held.st_size != span.end
                        or following.start != 0 or following.source.predecessor != key):
                    raise ObserverCaptureError("capture block ranges do not meet at a verified rotation")

    def _block_prefix(self, ranges: list[_BlockRange]) -> bytes:
        sources = [{"device": str(span.source.dev), "inode": str(span.source.ino),
                    "start": span.start, "end": span.end, "count": span.count} for span in ranges]
        schema = "breadcrumb-spool-block.v1"
        if len(sources) == 1:
            limits = sources[0]
            del limits["count"]
        else:
            schema = "breadcrumb-spool-block.v2"
            limits = {"ranges": sources}
        header = {
            "schema": schema, "capture_ref": self._block_capture_ref,
            "block": self._block_count + 1, "previous_sha256": self._block_digest,
            "session_hash": _hash(self._session), **limits,
        }
        return json.dumps(header, sort_keys=True, separators=(",", ":")).encode("utf-8")[:-1] + b',"records":['

    def _buffer_block_row(self, source: _FileState, start: int, end: int,
                          artifact: Mapping[str, object], has_owner: bool) -> None:
        encoded = json.dumps(_sanitize_artifact(artifact), sort_keys=True, separators=(",", ":")).encode("utf-8")
        block = self._pending_block
        if end <= start:
            raise ObserverCaptureError("capture block row is not contiguous")
        first = _BlockRange(source, start, end, 1)
        ranges = [first]
        if block is not None:
            previous = block.ranges[-1]
            if previous.source is source:
                if start != previous.end:
                    raise ObserverCaptureError("capture block row is not contiguous")
                ranges = [*block.ranges[:-1], _BlockRange(source, previous.start, end, previous.count + 1)]
            elif self._pack_rotated_ranges:
                predecessor = previous.source
                if (source.predecessor != (predecessor.dev, predecessor.ino) or start != 0
                        or predecessor.active or predecessor.tail or previous.end != os.fstat(predecessor.fd).st_size):
                    raise ObserverCaptureError("capture block source continuation is unverified")
                if len(block.ranges) == 1:
                    ranges = [previous, first]
            if (ranges[0] is first or len(block.rows) >= self.max_records or
                    len(self._block_prefix(ranges)) + block.row_bytes + len(block.rows) + len(encoded) + 3
                    > self.max_output_bytes):
                self._seal_block()
                block = None
                ranges = [first]
        if block is None:
            if start != source.committed_cursor:
                raise ObserverCaptureError("capture block row is not contiguous")
            block = _PendingBlock(ranges, [])
        if self._block_count >= self._max_blocks or len(self._block_prefix(ranges)) + len(encoded) + 3 > self.max_output_bytes:
            raise ObserverCaptureError("capture block output bound exhausted")
        block.rows.append(encoded)
        block.row_bytes += len(encoded)
        block.ranges = ranges
        block.has_owner = block.has_owner or has_owner
        self._pending_block = block

    def _seal_block(self) -> None:
        block = self._pending_block
        if block is None:
            return
        directory = self._block_fd
        assert directory is not None and self._block_capture_ref is not None
        payload = self._block_prefix(block.ranges) + b",".join(block.rows) + b"]}\n"
        if len(payload) > self.max_output_bytes:
            raise ObserverCaptureError("capture block payload exceeds output bound")
        name = f"{self._block_capture_ref}-{self._block_count + 1:04d}.json"
        temporary = name + ".partial"
        self._block_fence(block)
        created = linked = False
        try:
            fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=directory)
            created = True
            with os.fdopen(fd, "wb") as handle:
                handle.write(payload)
                handle.flush()
                os.fsync(handle.fileno())
            self._block_fence(block)
            os.link(temporary, name, src_dir_fd=directory, dst_dir_fd=directory, follow_symlinks=False)
            linked = True
            os.unlink(temporary, dir_fd=directory)
            created = False
            os.fsync(directory)
            self._block_fence(block)
        except Exception as exc:
            for entry, owned in ((name, linked), (temporary, created)):
                if owned:
                    try:
                        os.unlink(entry, dir_fd=directory)
                    except OSError:
                        pass
            if linked:
                try:
                    os.fsync(directory)
                except OSError:
                    pass
            raise ObserverCaptureError("capture block could not be committed") from exc
        for span in block.ranges:
            span.source.committed_cursor = span.end
        self._block_count += 1
        self._block_digest = hashlib.sha256(payload).hexdigest()
        self._block_has_owner = self._block_has_owner or block.has_owner
        self._pending_block = None

    def _fail_blocks(self, health: Mapping[str, object]) -> None:
        if not self._terminal:
            try:
                self._loss("unknown", health)
            finally:
                self._terminal = True

    def start(self) -> None:
        if self._armed:
            raise ObserverCaptureError("capture is already armed")
        if self._marker_present():
            raise ObserverCaptureError("spool marker is present")
        h0 = self._read_health()
        if self._block_fd is not None:
            self._block_health(h0, starting=True)
        i0 = self._inventory()
        if _ACTIVE_NAME not in i0:
            raise ObserverCaptureError("active spool file is missing")
        if len(i0) > self.max_files:
            raise ObserverCaptureError("spool file inventory exceeds capture FD bound")
        opened: list[_FileState] = []
        try:
            for name in sorted(i0, key=lambda item: (item != _ACTIVE_NAME, item)):
                dev, ino, size = i0[name]
                state = self._open_file(name, cursor=size, active=name == _ACTIVE_NAME)
                if (state.dev, state.ino) != (dev, ino):
                    raise ObserverCaptureError("spool file changed while arming")
                opened.append(state)
            # The descriptor, rather than a pathname stat, defines the arm
            # boundary.  Recheck EOF after all opens so rows written while the
            # inventory was being acquired remain pre-arm data.
            for state in opened:
                size = int(os.fstat(state.fd).st_size)
                if size < state.cursor:
                    raise ObserverCaptureError("spool file changed while arming")
                state.cursor = size
                state.committed_cursor = size
            h1 = self._read_health()
            if self._block_fd is not None:
                self._block_health(h1, starting=True)
            i1 = self._inventory()
            if self._marker_present() or h1.get("session_id") != h0.get("session_id") or _loss_snapshot(h1) != _loss_snapshot(h0):
                raise ObserverCaptureError("spool health changed while arming")
            if set(i1) != set(i0) or any(i1[name][:2] != i0[name][:2] for name in i0):
                raise ObserverCaptureError("spool inventory changed while arming")
            self._files = OrderedDict(((state.dev, state.ino), state) for state in opened)
            self._active_key = next(key for key, state in self._files.items() if state.active)
            self._session = str(h1["session_id"])
            self._health_baseline = _loss_snapshot(h1)
            self._last_health = dict(h1)
            self._verified_rotation_count = _counter(h1.get("rotation_count"))
            self._armed = True
            self._emit("armed", health=h1, budget=self._budget_snapshot())
        except Exception:
            for state in opened:
                try:
                    os.close(state.fd)
                except OSError:
                    pass
            raise

    def _budget_snapshot(self, *, bytes_read: int = 0, elapsed_ms: int = 0) -> dict[str, object]:
        return {
            "max_bytes": self.max_bytes,
            "max_millis": self.max_millis,
            "max_records": self.max_records,
            "max_output_bytes": self.max_output_bytes,
            "bytes_read": max(0, bytes_read),
            "elapsed_ms": max(0, elapsed_ms),
        }

    def _discover(self, inventory: Mapping[str, tuple[int, int, int]], health: Mapping[str, object]) -> None:
        active_info = inventory.get(_ACTIVE_NAME)
        if active_info is None:
            self._loss("missing", health)
            raise ObserverCaptureError("active spool file disappeared")
        current_active = (active_info[0], active_info[1])
        if self._pack_rotated_ranges and current_active not in self._files:
            predecessor = self._files.get(self._active_key)
            if predecessor is None:
                raise ObserverCaptureError("capture block rotation has no held predecessor")
            self._adopt_block_rotation(predecessor, inventory, health)
        known_keys = set(self._files)
        # Existing descriptors are authoritative even after rename.  Refresh
        # their display names without reopening a path.
        for name, (dev, ino, _size) in inventory.items():
            key = (dev, ino)
            state = self._files.get(key)
            if state is not None:
                state.name = name
                state.active = name == _ACTIVE_NAME
                state.last_seen = self._poll_index
        if current_active not in known_keys:
            if self._active_key is None or self._active_key not in self._files:
                self._loss("unknown", health)
                raise ObserverCaptureError("new active has no known predecessor")
            # The previous active must still be visible under an app-owned
            # rotated name.  A vanished descriptor or an arbitrary rename is
            # not enough evidence to call the replacement an unambiguous
            # rotation, so never begin such a file at offset zero.
            if self._active_key not in {(dev, ino) for dev, ino, _size in inventory.values()}:
                self._loss("unknown", health)
                raise ObserverCaptureError("new active rotation is ambiguous")
            unknown_rotated = [
                name for name, (dev, ino, _size) in inventory.items()
                if name != _ACTIVE_NAME and (dev, ino) not in known_keys
            ]
            if unknown_rotated:
                self._loss("unseen_rotation", health)
                raise ObserverCaptureError("rotated spool file was not observed")
            state = self._open_file(_ACTIVE_NAME, cursor=0, active=True)
            self._files[(state.dev, state.ino)] = state
        self._active_key = current_active
        # A new rotated path that was not held from arm/previous poll cannot be
        # attributed without risking a gap, even if its name looks app-owned.
        for name, (dev, ino, _size) in inventory.items():
            if name != _ACTIVE_NAME and (dev, ino) not in self._files:
                self._loss("unseen_rotation", health)
                raise ObserverCaptureError("unseen rotated spool file")
        self._prune(health)

    def _prune(self, health: Mapping[str, object]) -> None:
        if len(self._files) <= self.max_files:
            return
        candidates = sorted(
            (state for key, state in self._files.items() if key != self._active_key),
            key=lambda item: item.last_seen,
        )
        for state in candidates:
            try:
                size = int(os.fstat(state.fd).st_size)
            except OSError as exc:
                self._loss("unread", health)
                raise ObserverCaptureError("held spool file cannot be inspected") from exc
            if state.cursor < size or state.tail or (
                self._block_fd is not None and state.committed_cursor < size
            ):
                self._loss("prune", health)
                raise ObserverCaptureError("file cap would prune unread spool data")
            self._close_file((state.dev, state.ino))
            if len(self._files) <= self.max_files:
                break

    def _read_state(self, state: _FileState, remaining: int, started: float, health: Mapping[str, object]) -> tuple[int, int, int, bool]:
        try:
            info = os.fstat(state.fd)
        except OSError as exc:
            self._loss("unread", health)
            raise ObserverCaptureError("held spool file cannot be inspected") from exc
        if not stat.S_ISREG(info.st_mode):
            self._loss("unknown", health)
            raise ObserverCaptureError("held spool descriptor changed type")
        size = int(info.st_size)
        if size < state.cursor:
            self._loss("cursor", health, cursor_start=state.cursor, cursor_end=size)
            raise ObserverCaptureError("spool file was truncated")
        available = size - state.cursor
        if available <= 0:
            state.last_seen = self._poll_index
            return 0, 0, 0, False
        if remaining <= 0 or (time.monotonic() - started) * 1000 >= self.max_millis:
            return 0, 0, 0, True
        # Keep one descriptor read/parse unit small enough that the monotonic
        # poll deadline remains meaningful even when a single file is large.
        amount = min(available, remaining, _READ_CHUNK_BYTES)
        try:
            data = os.pread(state.fd, amount, state.cursor)
        except (AttributeError, OSError) as exc:
            self._loss("unread", health)
            raise ObserverCaptureError("spool file cannot be read") from exc
        if not data and amount:
            self._loss("unread", health)
            raise ObserverCaptureError("spool file read made no progress")
        start = state.cursor - len(state.tail)
        state.cursor += len(data)
        combined = state.tail + data
        chunks = combined.split(b"\n")
        tail = chunks.pop() if chunks else b""
        if len(tail) > self.max_tail_bytes:
            self._loss("oversized", health, cursor_start=start, cursor_end=state.cursor, bytes_read=len(data))
            raise ObserverCaptureError("partial breadcrumb exceeds bound")
        state.tail = tail
        state.last_seen = self._poll_index
        parsed = emitted = irrelevant = 0
        row_offset = start
        for raw in chunks:
            row_start = row_offset
            row_offset += len(raw) + 1
            line = raw[:-1] if raw.endswith(b"\r") else raw
            if not line:
                if self._block_fd is not None:
                    raise ObserverCaptureError("capture block source contains an empty row")
                continue
            try:
                value = json.loads(line.decode("utf-8"))
            except (UnicodeError, json.JSONDecodeError):
                self._loss("malformed", health, cursor_start=start, cursor_end=state.cursor, bytes_read=len(data))
                raise ObserverCaptureError("malformed breadcrumb row")
            if not isinstance(value, Mapping):
                self._loss("malformed", health, cursor_start=start, cursor_end=state.cursor, bytes_read=len(data))
                raise ObserverCaptureError("breadcrumb row is not an object")
            input_file = state if self._block_fd is not None else None
            if input_file is not None and value.get("session_id") != self._session:
                raise ObserverCaptureError("capture block row writer session does not match")
            typed, is_irrelevant = _projection(value, owner_bindings=self._owner_bindings)
            if is_irrelevant or typed is None:
                if input_file is None:
                    irrelevant += 1
                else:
                    self._emit("unsupported", reason="unsupported", cursor_start=row_start, cursor_end=row_offset,
                               records=1, health=health, irrelevant=1, input_file=input_file)
                    self._unsupported_records += 1
                continue
            metadata = value.get("metadata") if isinstance(value.get("metadata"), Mapping) else {}
            details = value.get("details") if isinstance(value.get("details"), Mapping) else {}
            assert isinstance(metadata, Mapping) and isinstance(details, Mapping)
            projection = dict(typed)
            projection.update(
                {
                    "flow_hash": _hash(value.get("flow_id", metadata.get("flow_id"))),
                    "corr_hash": _hash(value.get("corr_id", value.get("correlation_id", metadata.get("corr_id", metadata.get("correlation_id"))))),
                    "file_hash": _hash(value.get("file_id", metadata.get("file_id"))),
                    "pair_hash": _hash(value.get("path_pair_id", metadata.get("path_pair_id"))),
                }
            )
            if not self._emit(
                "record", cursor_start=start if input_file is None else row_start,
                cursor_end=state.cursor if input_file is None else row_offset,
                bytes_read=len(data) if input_file is None else len(raw) + 1, records=1,
                health=health, projection=projection,
                input_file=input_file,
                created_ms=_counter(value.get("created_ms")),
                created_ns=_counter(value.get("created_ns")),
            ):
                self._loss("output", health, cursor_start=start, cursor_end=state.cursor, bytes_read=len(data), records=1)
                raise ObserverCaptureError("capture output cap refused a parsed row")
            parsed += 1
            emitted += 1
        if irrelevant:
            self._unsupported_records += irrelevant
            if not self._emit(
                "unsupported", cursor_start=start, cursor_end=state.cursor, bytes_read=len(data), records=irrelevant,
                reason="unsupported", health=health, irrelevant=irrelevant,
            ):
                self._loss("output", health, cursor_start=start, cursor_end=state.cursor, bytes_read=len(data), records=irrelevant)
                raise ObserverCaptureError("capture output cap refused unsupported rows")
        return len(data), emitted, irrelevant, False

    def poll(self) -> int:
        try:
            return self._poll()
        except (ObserverCaptureError, OSError):
            if self._block_fd is not None:
                self._fail_blocks(self._last_health)
            raise

    def _poll(self) -> int:
        if not self._armed:
            raise ObserverCaptureError("capture is not armed")
        if self._terminal:
            return 0
        self._poll_index += 1
        started = time.monotonic()
        try:
            h0 = self._read_health()
        except ObserverCaptureError:
            self._loss("unread", self._last_health)
            raise
        try:
            marker_before = self._marker_present()
        except ObserverCaptureError:
            self._loss("marker", h0)
            raise
        if marker_before:
            self._loss("marker", h0)
            raise ObserverCaptureError("spool marker appeared")
        if h0.get("session_id") != self._session:
            self._loss("session", h0)
            raise ObserverCaptureError("spool session changed")
        if self._block_fd is not None:
            self._block_health(h0)
        deltas = _deltas(h0, self._health_baseline)
        if _has_unaccounted_health_loss(deltas):
            self._loss("health", h0)
            raise ObserverCaptureError("spool health reports new loss")
        self._last_health = dict(h0)
        try:
            inventory = self._inventory()
            self._discover(inventory, h0)
        except ObserverCaptureError:
            if not self._terminal:
                self._loss("unknown", h0)
            raise
        total = emitted = 0
        budget_hit = False
        # A single read is deliberately capped at 8 KiB, but a poll must keep
        # draining until its configured byte/time budget is reached.  Without
        # this loop a nominal 256 KiB poll silently became an 8 KiB poll.
        for state in list(self._files.values()):
            while True:
                remaining = self.max_bytes - total
                read, count, _irrelevant, hit = self._read_state(state, remaining, started, h0)
                total += read
                self._source_bytes += read
                emitted += count
                budget_hit = budget_hit or hit
                if (
                    budget_hit
                    or total >= self.max_bytes
                    or (time.monotonic() - started) * 1000 >= self.max_millis
                    or read == 0
                ):
                    if total >= self.max_bytes or (time.monotonic() - started) * 1000 >= self.max_millis:
                        budget_hit = True
                    break
        try:
            h1 = self._read_health()
        except ObserverCaptureError:
            self._loss("unread", self._last_health, bytes_read=total)
            raise
        try:
            marker_after = self._marker_present()
        except ObserverCaptureError:
            self._loss("marker", h1, bytes_read=total)
            raise
        if marker_after or h1.get("session_id") != self._session:
            self._loss("marker" if marker_after else "session", h1, bytes_read=total)
            raise ObserverCaptureError("spool changed while reading")
        if self._block_fd is not None:
            self._block_health(h1)
        post_deltas = _deltas(h1, self._health_baseline)
        if _has_unaccounted_health_loss(post_deltas):
            self._loss("health", h1, bytes_read=total)
            raise ObserverCaptureError("spool health reports new loss")
        self._last_health = dict(h1)
        if budget_hit:
            elapsed = int((time.monotonic() - started) * 1000)
            self._emit(
                "unsupported", reason="budget", bytes_read=total, records=emitted, health=h1,
                budget=self._budget_snapshot(bytes_read=total, elapsed_ms=elapsed),
            )
        return emitted

    def projection(self) -> dict[str, object]:
        """Return bounded reader state without exposing source labels or paths."""
        result = {
            "armed": self._armed,
            "terminal": self._terminal,
            "session_hash": _hash(self._session),
            "polls": self._poll_index,
            "records": self._emitted_records,
            "bytes": self._emitted_bytes,
            "source_bytes": self._source_bytes,
            "unsupported": self._unsupported_records,
            "discarded": self._unsupported_records,
            "loss": {"count": self._loss_count, "reason": self._loss_reason},
            "budget": self._budget_snapshot(),
            "health": {
                key: _counter(self._last_health.get(key))
                for key in ("lost", "unknown", "unresolved", "rotation_count")
            },
        }
        if self._block_capture_ref is not None:
            result.update(committed_blocks=self._block_count, committed_block_sha256=self._block_digest,
                          block_ready=self._block_has_owner and not self._terminal)
        return result

    def stop(self, *, health: Mapping[str, object] | None = None) -> None:
        try:
            self._stop(health=health)
        except (ObserverCaptureError, OSError):
            if self._block_fd is not None:
                try:
                    self._fail_blocks(self._last_health)
                finally:
                    self.close()
            raise

    def _stop(self, *, health: Mapping[str, object] | None = None) -> None:
        if self._terminal:
            self.close()
            return
        if not self._armed:
            self.close()
            return
        # ``health`` remains a source-compatible argument for old callers but
        # is intentionally ignored.  A caller-supplied snapshot cannot prove
        # the marker/session/loss/state boundary at terminal publication.
        del health
        try:
            final_health = self._read_health()
        except ObserverCaptureError:
            self._loss("unread", self._last_health)
            self.close()
            raise
        try:
            marker = self._marker_present()
        except ObserverCaptureError:
            self._loss("marker", final_health)
            self.close()
            raise
        if marker:
            self._loss("marker", final_health)
            self.close()
            raise ObserverCaptureError("spool marker appeared while stopping")
        if final_health.get("session_id") != self._session:
            self._loss("session", final_health)
            self.close()
            raise ObserverCaptureError("spool session changed while stopping")
        deltas = _deltas(final_health, self._health_baseline)
        if _has_unaccounted_health_loss(deltas):
            self._loss("health", final_health)
            self.close()
            raise ObserverCaptureError("spool health reports new loss while stopping")
        if final_health.get("state") not in {"RUNNING", "TERMINAL"}:
            self._loss("unknown", final_health)
            self.close()
            raise ObserverCaptureError("spool health state is invalid while stopping")
        if self._block_fd is not None:
            self._block_health(final_health)
            self._discover(self._inventory(), final_health)
        for state in self._files.values():
            try:
                size = int(os.fstat(state.fd).st_size)
            except OSError as exc:
                self._loss("unread", final_health)
                self.close()
                raise ObserverCaptureError("spool data cannot be inspected while stopping") from exc
            if state.cursor < size:
                self._loss("unread", final_health, cursor_start=state.cursor, cursor_end=size)
                self.close()
                raise ObserverCaptureError("spool data remains unread while stopping")
            if state.tail:
                self._loss("partial", final_health, cursor_start=max(0, state.cursor - len(state.tail)), cursor_end=state.cursor)
                self.close()
                raise ObserverCaptureError("partial spool data remains while stopping")
        self._last_health = dict(final_health)
        block_stop: dict[str, object] = {}
        if self._block_fd is not None:
            self._seal_block()
            final_health = self._block_writer_health()
            self._discover(self._inventory(), final_health)
            for state in self._files.values():
                if state.tail or state.committed_cursor != os.fstat(state.fd).st_size:
                    raise ObserverCaptureError("capture block stop found unread source")
            block_stop = {"block_capture_ref": self._block_capture_ref, "committed_blocks": self._block_count,
                          "committed_block_sha256": self._block_digest}
        try:
            self._emit("stopped", health=final_health, budget=self._budget_snapshot(), **block_stop)
        finally:
            self.close()
