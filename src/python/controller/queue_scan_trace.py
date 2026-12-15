"""Build bounded reports for Queue scan requests without controlling scan admission."""

from collections.abc import Mapping
from logging import Logger

from common.breadcrumb_trace import breadcrumb_effectively_enabled

from .queue_retry import DeferredQueueIntent
from .scan.queue_rescan import QueueScanBlocked, read_rescan_baselines
from .queue_trace import queue_trace_correlation
from .scan.authority import external_scan_failure_reason


AUTHORITY = "queue.authority"
_DISPOSITIONS = frozenset({
    "aggregate_incomplete", "failed_ignored", "failed_recorded", "failed_scope_empty", "unknown_ignored",
    "invalid_result", "out_of_scope", "pair_token_invalid", "pair_unknown",
    "token_not_fresh", "token_recorded", "unknown_recorded",
})
_SCAN_FLAGS = (
    "scan_final", "result_failed", "selected_scanned", "selected_completed", "selected_unknown",
    "selected_failed", "failed_root_is_selected", "selected_recoverable", "selected_terminal", "run_match",
)
_RELATIONS = ("newer", "equal", "older")
_FAILURES = frozenset("""
initial_local_scan_failed initial_local_scan_generation_reset initial_local_scan_session_changed
initial_local_scan_unknown initial_remote_scan_failed initial_remote_scan_generation_reset
initial_remote_scan_session_changed initial_remote_scan_unknown
""".split())
_WAIT_REASONS = frozenset("""
comparison_pending fence_unknown joined_local_root_unproven local_ack_equal local_ack_invalid
local_ack_missing local_ack_newer local_ack_older local_joined_scan_not_current local_run_mismatch
not_requested pair_unreconciled remote_ack_equal remote_ack_invalid remote_ack_missing remote_ack_newer
remote_ack_older remote_joined_scan_not_current remote_process_mismatch remote_run_mismatch
token_store_unknown
""".split())
_REJECTIONS = _FAILURES | {"initial_local_scan_recoverable_failed", "initial_local_scan_recoverable_unknown"}
_PROOF_REASONS = frozenset("""
accepted ahead_of_process baseline_not_newer baseline_run_mismatch baseline_unavailable below_work_floor
builder_proof_mismatch builder_reader_unavailable inspection_error overlay_not_unknown
overlay_unknown_unavailable remote_not_ready root_shape run_mismatch scan_reader_unavailable
scan_snapshot_unknown source_absent source_shape_unknown
""".split())
_GATES = frozenset("""
accepted confirmed_delete invalid_root no_active_generation no_current_outcome
outcome_generation_mismatch root_incomplete root_outcome_invalid root_outcome_missing source_absent
source_shape
""".split())


def _flag(value, default=None):
    return value if type(value) is bool else default


def _choice(value, allowed, default="unknown"):
    return value if type(value) is str and value in allowed else default


def _count(value, maximum=2**31 - 1, default=None):
    return value if type(value) is int and 0 <= value <= maximum else default


def initial_wait_fields(local_reconciled: bool, remote_reconciled: bool, local_root_proven: bool,
                        unknown_overlay: bool | None, configured: bool, authority: object,
                        model_version: object) -> dict[str, object]:
    versions = authority if isinstance(authority, dict) else {}
    version = _count(versions.get("model_version"))
    return dict(
        schema="queue_readiness.v2", phase="final_decision", decision_boundary="scan_authority", origin="manual",
        outcome="deferred", decision="defer", reason="initial_scan_authority_pending", dispatch_attempted=False,
        local_reconciled=local_reconciled, remote_reconciled=remote_reconciled,
        local_root_scan_proof_current=local_root_proven, unknown_local_overlay=unknown_overlay,
        path_pair_scope_configured=configured, publication_id=_count(versions.get("publication_id")),
        model_version=version if version is not None else _count(model_version),
    )


def record_authority(
        trace: object, logger: Logger | None, file_id: object, *, event: str,
        side: str = "none", outcome: str = "unknown", fresh: object = None, covered: object = None,
        scan_facts: Mapping[str, object] | None = None,
) -> bool:
    try:
        if not isinstance(file_id, str) or not breadcrumb_effectively_enabled(trace, AUTHORITY, "info"):
            return False
        details = dict(event=event, side=side, outcome=outcome, fresh=_flag(fresh), covered=_flag(covered))
        if scan_facts is not None:
            details.update({name: _flag(scan_facts.get(name)) for name in _SCAN_FLAGS})
            details.update(
                schema="queue_authority_scan_intake.v1",
                pair_marker_state=_choice(scan_facts.get("pair_marker_state"), ("absent", "invalid", "valid")),
                generation_relation=_choice(scan_facts.get("generation_relation"), _RELATIONS),
                record_disposition=_choice(scan_facts.get("record_disposition"), _DISPOSITIONS),
            )
        failed = all(details.get(name) is True for name in ("scan_final", "result_failed", "selected_failed"))
        return trace.record(
            "controller", "queue_authority_handoff", details, stage="queue_authority_handoff",
            event_type="failure" if failed else "state_transition", category=AUTHORITY,
            level="info", corr_id=queue_trace_correlation(file_id), trace_scope="flow",
        ) in ("retained", "enqueued")
    except Exception:
        try:
            if logger is not None:
                logger.debug("Ignoring Queue authority handoff breadcrumb failure", exc_info=True)
        except Exception:
            pass
        return False


def wait_fields(intent: DeferredQueueIntent, observation: QueueScanBlocked | Mapping[str, object], claim: object) -> dict[str, object]:
    callbacks = getattr(intent.command, "callbacks", None)
    failure = intent.rescan_failure_reason
    local, remote = read_rescan_baselines(intent.rescan_generations)
    fence = all(token is not None and 0 <= token[1] < 2**63 for token in (local, remote))
    if isinstance(observation, QueueScanBlocked):
        fields = dict(reason=observation.reason, proof=observation.proof, pair_ready=observation.pair_ready)
        if intent.rescan_requested and local is not None and remote is not None:
            fields.update(fence_known=True, local_base=local[1], remote_base=remote[1])
        if (refusal := observation.refusal) is not None:
            fields[refusal.side + "_ack_state"] = refusal.ack_state
            fields[refusal.side + "_ack_generation"] = refusal.token[1] if refusal.token is not None else None
        observation = fields
    facts = dict(
        phase=_choice(intent.phase, ("collision", "rescan", "initial_rescan")),
        reason=_choice(observation.get("reason"), _WAIT_REASONS), decision="waiting",
        rescan_requested=_flag(intent.rescan_requested), fence_known=_flag(observation.get("fence_known"), fence),
        proof=observation.get("proof", "unknown"), pair_ready=observation.get("pair_ready"),
        claim_state="global_absent" if claim is None else "global_present" if isinstance(claim, tuple) else "unknown",
        callback_count=_count(len(callbacks)) if isinstance(callbacks, list) else None,
        retry_count=_count(intent.scoped_rescan_attempts),
        failure=_choice(external_scan_failure_reason(failure) if failure is not None else None, _FAILURES, "none"),
        stop_requested=_flag(intent.stop_requested), grace_consumed=_flag(intent.initial_scan_deadline.grace_consumed),
    )
    for side in ("local", "remote"):
        for suffix in ("_base", "_ack_generation", "_ack_state"):
            facts[side + suffix] = observation.get(side + suffix, "unknown" if suffix == "_ack_state" else None)
    details = dict(
        schema="queue_readiness.v2", phase="retained_intent_wait", outcome="pending",
        origin="auto_queue" if getattr(intent.command, "origin", "manual") == "auto_queue" else "manual",
        reason="deferred_intent_waiting", ready=False, deferred_intent=facts,
    )
    return details


def record_rejection(logger: Logger, intent: DeferredQueueIntent, failure: str, proof: dict[str, object]) -> None:
    def generation(value):
        return _count(value, 2**63 - 1, "unknown")

    try:
        tokens = intent.rescan_generations
        baseline = tokens[0] if isinstance(tokens, tuple) and len(tokens) == 2 else None
        local = baseline[1] if isinstance(baseline, tuple) and len(baseline) == 2 else None
        gate = proof.get("root_proof_gate")
        gate = gate if isinstance(gate, dict) else {}
        logger.warning(
            "Deferred Queue final rejection corr=%s reason=%s proof=%s proof_reason=%s "
            "accumulator_gate=%s accumulator_generation=%s outcome_generation=%s "
            "root_final_complete=%s root_staging_complete=%s delete_fence_generation=%s "
            "baseline_generation=%s root_generation=%s process_generation=%s "
            "work_floor=%s generation_vs_baseline=%s remote_ready=%s "
            "run_matches_current=%s builder_proof_matches_source=%s",
            queue_trace_correlation(intent.file_id), _choice(failure, _REJECTIONS),
            _choice(proof.get("result"), ("accepted", "rejected")), _choice(proof.get("reason"), _PROOF_REASONS),
            _choice(gate.get("gate"), _GATES), generation(gate.get("active_generation")),
            generation(gate.get("outcome_generation")), _flag(gate.get("root_final_complete"), "unknown"),
            _flag(gate.get("root_staging_complete"), "unknown"), generation(gate.get("confirmed_delete_generation")),
            generation(local), generation(proof.get("root_generation")), generation(proof.get("process_generation")),
            generation(proof.get("effective_work_floor")), _choice(proof.get("generation_vs_baseline"), _RELATIONS),
            _flag(proof.get("remote_ready"), "unknown"), _flag(proof.get("run_matches_current"), "unknown"),
            _flag(proof.get("builder_proof_matches_source"), "unknown"),
        )
    except Exception:
        pass
