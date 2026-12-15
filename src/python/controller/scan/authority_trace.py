"""Optional diagnostics for a decided scan intake result."""

from __future__ import annotations

from contextlib import contextmanager
import math
import time
from itertools import islice
from logging import Logger
from typing import TYPE_CHECKING, Callable, Iterator, Mapping, NamedTuple

from common.breadcrumb_trace import opaque_trace_correlation, trace_session_digest
from model import ModelFile
from system import SystemFile

from .authority_state import scan_read
from .authority import (
    ScanAuthorityIntake, ScanIntentDecision, bounded_generation, external_scan_failure_reason,
    generation_order, scan_baseline, token_parts,
)
from .publication import SettledScanPublication, scan_authority_identity, scan_generation

if TYPE_CHECKING:
    from ..queue_retry import DeferredQueueIntent
    from .scanner_process import ScannerResult


# The collector retains a bounded prefix. Do not reorder these fields.
_SETTLED_AUTHORITY_EVENT_FIELDS = (
    "final", "full", "local_final", "remote_final", "local_full", "remote_full",
    "scanned_pair_count", "completed_pair_count", "unknown_pair_count",
    "local_scanned_pair_count", "remote_scanned_pair_count", "local_completed_pair_count",
    "remote_completed_pair_count", "local_unknown_pair_count", "remote_unknown_pair_count",
    "joint_final", "joint_authoritative_before", "joint_authoritative_after",
    "joint_authoritative", "publication_required", "outcome", "reason",
    "comparison_proven_count", "delta_count", "staged_bucket_count", "adopted_bucket_count",
    "staged_pair_count", "adopted_pair_count", "pair_delta_allowed", "pair_delta_fallback",
    "local_noop_count", "unknown_overlay_before_count", "unknown_overlay_current_count",
    "unknown_overlay_after_count", "raw_local_reconciliation_before_count",
    "raw_local_reconciliation_after_count", "effective_local_reconciliation_after_count",
)


def record_settled_scan_authority(
        publication: SettledScanPublication, standing: Mapping[str, object],
        *, local_result: ScannerResult | None, remote_result: ScannerResult | None,
        local_process: object, remote_process: object, recovery_gates: Mapping[str, int] | None,
        record: Callable[..., object], logger: Logger | None,
) -> None:
    """Write the canonical facts and identity of an already settled publication."""
    facts, local, remote = publication.facts, publication.local, publication.remote
    fields = {
        **publication.snapshot(),
        "local_final": local.final, "remote_final": remote.final,
        "local_full": local.full, "remote_full": remote.full,
        "local_scanned_pair_count": local.scanned_count, "remote_scanned_pair_count": remote.scanned_count,
        "local_completed_pair_count": local.completed_count, "remote_completed_pair_count": remote.completed_count,
        "local_unknown_pair_count": local.unknown_count, "remote_unknown_pair_count": remote.unknown_count,
        "joint_authoritative_before": facts.joint_authoritative_before,
        "staged_pair_count": facts.staged_pair_count,
        "adopted_pair_count": facts.staged_pair_count if facts.source_buckets_adopted or facts.pair_delta_applied else 0,
        "unknown_overlay_before_count": facts.unknown_overlay_before_count,
        "unknown_overlay_current_count": facts.unknown_overlay_current_count,
        "raw_local_reconciliation_before_count": facts.raw_local_reconciliation_before_count,
    }
    identity = scan_authority_identity(standing)
    details = {**{field: fields[field] for field in _SETTLED_AUTHORITY_EVENT_FIELDS}, **identity}
    try:
        parts = []
        for side, result, process in (("local", local_result, local_process), ("remote", remote_result, remote_process)):
            if result is None:
                continue
            session = getattr(result, "session_token", None)
            if not isinstance(session, str):
                session = getattr(process, "session_token", None)
            parts.append(f"{side}:{trace_session_digest(session)}:{scan_generation(result)}:{getattr(result, 'timestamp', '')}")
        correlation = opaque_trace_correlation("scan_authority|" + ("|".join(parts) or "aggregate"))
        record(stage="scan_authority", message="scan_authority", details=details, event_type="diagnostic",
               category="scan.authority", level="info", corr_id=correlation, flow_id=correlation, trace_scope="aggregate")
        if recovery_gates:
            record(stage="scan_authority", message="startup_recovery_authority",
                   details={"gates": dict(recovery_gates), **identity}, category="scan.authority", level="info",
                   corr_id=correlation, flow_id=correlation, trace_scope="aggregate")
    except Exception:
        if logger is not None:
            try:
                logger.debug("Ignoring scan authority breadcrumb failure", exc_info=True)
            except Exception:
                pass


def record_scan_join(emitter: object, message: str, details: dict[str, object], correlation: str) -> None:
    emitter.record(
        "model_updater", message, details, stage="scan_authority", event_type="state_transition",
        category="scan.pair_join", level="info", corr_id=correlation, flow_id=correlation, trace_scope="flow",
    )


@contextmanager
def matching_scan_publication(
        controller: object, authority: Mapping[str, object], *, require_publication_id: bool = False,
) -> Iterator[object | None]:
    """Lease the model for bounded reads of the specified settled publication."""
    model = getattr(controller, "_Controller__model", None)
    lock = getattr(controller, "_Controller__model_lock", None)
    publication_id = authority.get("publication_id")
    expected_version = authority.get("model_version")

    def snapshot_matches() -> bool:
        snapshot = scan_read(controller, "snapshot", "_Controller__scan_authority_snapshot", None)
        if not isinstance(snapshot, dict):
            return False
        current_id = snapshot.get("publication_id")
        return (not require_publication_id or type(current_id) is int) and current_id == publication_id

    if model is None or lock is None or type(expected_version) is not int or (
            require_publication_id and (type(publication_id) is not int or publication_id < 0)
    ) or not snapshot_matches():
        yield None
        return
    with lock:
        matches = (snapshot_matches() and getattr(controller, "_Controller__model", None) is model
                   and getattr(model, "version", None) == expected_version)
        yield model if matches else None


class RemoteRootJoin(NamedTuple):
    pair_index: int
    key: tuple[str, str]
    file_id: str
    source: SystemFile

    @property
    def model_file_id(self) -> str:
        # A mismatched input key still uses the source name for the Model lookup.
        pair_id, name = self.key
        source_name = self.source.name
        return self.file_id if source_name == name else ModelFile.build_file_id(source_name, pair_id)


def select_remote_root_joins(snapshot: Mapping[object, object], pairs: Mapping[str, str]) -> list[RemoteRootJoin]:
    """Take the first eight input slots, retaining only roots in selected pairs."""
    indexes = {pair_id: index for index, pair_id in enumerate(pairs)}
    selected = []
    for key, root in islice(snapshot.items(), 8):
        if not isinstance(key, tuple) or len(key) != 2 or not isinstance(root, SystemFile):
            continue
        pair_id, name = key
        if not isinstance(pair_id, str) or pair_id not in indexes or not isinstance(name, str) or not name:
            continue
        selected.append(RemoteRootJoin(indexes[pair_id], (pair_id, name), ModelFile.build_file_id(name, pair_id), root))
    return selected


def record_remote_root_membership(
        emitter: object, authority: Mapping[str, object], pair_correlations: Mapping[str, str],
        roots: list[RemoteRootJoin], root_total: int, *,
        filtered: object, delta: object, reconciled: object, builder_lookup: object,
        model_codes: Mapping[tuple[str, str], str], remote_authority: object,
) -> None:
    reconciled_keys = {(root.path_pair_id, root.name) for root in islice(reconciled, 8)
                       if isinstance(root, SystemFile)} if isinstance(reconciled, (list, tuple)) else set()
    codes = []
    for row in roots:
        # Schema v1 columns: filtered, delta, reconciled, Builder, Model, remote-pair authority.
        filtered_code = ("p" if row.key in filtered else "a") if isinstance(filtered, Mapping) else "u"
        delta_code = "p" if isinstance(delta, (set, frozenset, list, tuple)) and row.key in delta else "u"
        reconciled_code = "p" if row.key in reconciled_keys else "u"
        builder_code = "u"
        if callable(builder_lookup):
            try:
                builder_code = "p" if builder_lookup(row.file_id) is not None else "m"
            except Exception:
                pass
        pair_code = ("t" if row.key[0] in remote_authority else "f") \
            if isinstance(remote_authority, (set, frozenset, list, tuple)) else "u"
        codes.append(filtered_code + delta_code + reconciled_code + builder_code + model_codes.get(row.key, "u") + pair_code)

    publication_id = authority.get("publication_id")
    correlation = opaque_trace_correlation("scan-root-set|{}".format(publication_id))
    # Compact columns keep all eight rows and event metadata within the ingress byte cap.
    record_scan_join(emitter, "scan_root_membership_join", {
        "schema": "scan_remote_root_membership.v1",
        "target_correlation": correlation,
        "publication_id": publication_id,
        "model_version": authority.get("model_version"),
        "scoped_root_total": root_total,
        "selected_root_count": len(roots),
        "omitted_root_count": max(0, root_total - len(roots)),
        "omitted_scope": "prefix_or_unselected_pairs",
        "selection": "scoped_iteration_prefix_8",
        "reconciled_scope": "delta_output",
        "pair_correlations": "".join(pair_correlations.values()),
        "root_pair_indexes": "".join(format(row.pair_index, "x") for row in roots),
        "root_correlations": "".join(opaque_trace_correlation("scan-root|" + row.file_id) for row in roots),
        "root_state_codes": "".join(codes),
    }, correlation)


def _token_facts(token: object, baseline: object) -> tuple[bool | None, str]:
    session, generation = token_parts(token)
    previous_session, previous_generation = token_parts(baseline)
    if type(session) is not str or not session or type(previous_session) is not str or not previous_session:
        return None, "unknown"
    matches = session == previous_session
    current = bounded_generation(generation)
    prior = bounded_generation(previous_generation)
    return matches, generation_order(current, prior) if matches and current is not None and prior is not None \
        else "unknown"


def _session_ref(session: object) -> str | None:
    return trace_session_digest(session) if type(session) is str and session else None


def record_scan_handoff(intake: ScanAuthorityIntake, intent: DeferredQueueIntent,
                        decision: ScanIntentDecision, record: Callable[..., object]) -> None:
    """Record bounded handoff observations without changing the decision."""
    try:
        marker = intake.intake_marker(intent.path_pair_id, decision)
        session, generation = token_parts(marker.value)
        session_ref = _session_ref(session)
        baseline = scan_baseline(intent.rescan_generations, intake.side)
        run_match, relation = _token_facts(marker.value, baseline)
        failed = intake.failed
        facts = {
            "schema": "queue_authority_scan_intake.v1",
            "scan_final": intake.final if type(intake.final) is bool else None,
            "result_failed": failed if type(failed) is bool else None,
            "selected_scanned": intake.membership("scanned", intent.path_pair_id),
            "selected_completed": intake.membership("completed", intent.path_pair_id),
            "selected_unknown": intake.membership("unknown", intent.path_pair_id),
            "selected_failed": decision.selected_failure,
            # The worker-local opaque failure root cannot identify a selected
            # controller root without shared namespace provenance.
            "failed_root_is_selected": None,
            "selected_recoverable": intake.membership("recoverable", intent.path_pair_id),
            "selected_terminal": intake.membership("terminal", intent.path_pair_id),
            "pair_marker_state": marker.state,
            "run_match": run_match,
            "generation_relation": relation,
            "record_disposition": decision.disposition,
        }
        signature = (intake.side, intent.phase, decision.disposition, tuple(facts.values()), session_ref, generation)
        now = time.monotonic()
        previous = intent.diagnostic_last_scan_record
        if math.isfinite(now) and not (
                isinstance(previous, tuple) and len(previous) == 2 and previous[1] == signature and
                type(previous[0]) in (int, float) and math.isfinite(previous[0]) and 0 <= now - previous[0] < 10.0):
            recorded = record(
                intent.file_id, event="scan_intake", side=intake.side,
                outcome="failed" if failed is True else "unknown" if failed is None else "observed",
                fresh=False if run_match is False else
                relation == "newer" if run_match is True and relation != "unknown" else None,
                scan_facts=facts,
            )
            if recorded is True:
                intent.diagnostic_last_scan_record = (now, signature)
    except Exception:
        pass

    if decision.receipt is not None:
        try:
            record(intent.file_id, event="token_receipt", side=intake.side, outcome="fresh", fresh=True)
        except Exception:
            pass


def record_scan_readiness(intake: ScanAuthorityIntake, intent: DeferredQueueIntent,
                          decision: ScanIntentDecision, record: Callable[..., object],
                          warning: Callable[..., object] | None) -> None:
    """Mirror exact, legacy and rejected failure witnesses without owning Queue."""
    try:
        ignored = decision.ignored_failure
        reason = decision.failure_reason if ignored is None else f"initial_{intake.side}_scan_unknown"
        kind = "failed" if intake.mode == "failed" and ignored is None else "unknown"
        details = {
            "schema": "queue_readiness.v1",
            "phase": "rescan_unknown",
            "origin": "auto_queue" if getattr(intent.command, "origin", "manual") == "auto_queue" else "manual",
            "outcome": kind,
            "reason": external_scan_failure_reason(reason),
            "ready": False,
        }
        baseline = scan_baseline(intent.rescan_generations, intake.side)
        result_session, result_generation = intake.aggregate
        run_matches, generation_relation = _token_facts(intake.aggregate, baseline)
        marker = decision.failure_marker
        failure_session, failure_generation = token_parts(marker.value)
        _, failure_generation_relation = _token_facts(marker.value, baseline)
        failure_run_ref = _session_ref(failure_session if marker.value is not None else result_session)
        if ignored in ("missing", "invalid"):
            # The aggregate session may not own the failed pair.
            run_matches, generation_relation, failure_run_ref = None, "unknown", None

        failure_origin = selected_scan_failure_origin(intake.result, intent.path_pair_id) \
            if intake.side == "local" else {}
        targeted = intake.targeted
        scan_failure = {
            "side": intake.side,
            "kind": kind,
            "scope": "targeted" if targeted is True else "non_targeted" if targeted is False else "unknown",
            "target_covered": True,
            "terminal": intake.membership("terminal", intent.path_pair_id),
            "recoverable": intake.membership("recoverable", intent.path_pair_id),
            "result_generation": bounded_generation(result_generation),
            "run_matches_baseline": run_matches,
            "generation_vs_baseline": generation_relation,
            "failure_generation_source": marker.source,
            "failure_generation": bounded_generation(failure_generation),
            "failure_generation_vs_baseline": failure_generation_relation,
            "failure_run_ref": failure_run_ref,
            **failure_origin,
        }
        if ignored is not None:
            scan_failure["failure_ignored_reason"] = ignored
            scan_failure["baseline_generation"] = bounded_generation(token_parts(baseline)[1])
        details["scan_failure"] = scan_failure
        if warning is not None and failure_origin and ignored is None:
            try:
                session, generation = token_parts(marker.value if marker.source == "pair" else intake.aggregate)
                session_ref = _session_ref(session)
                safe_generation = bounded_generation(generation)
                warning(
                    "Deferred Queue selected scan failure corr=%s generation=%s site=%s "
                    "recoverable=%s errno=%s class=%s pair=%s root=%s",
                    f"local:{session_ref}:{safe_generation}" if session_ref and safe_generation is not None else "unknown",
                    safe_generation if safe_generation is not None else "unknown",
                    failure_origin["failure_site"], failure_origin["failure_recoverable"],
                    failure_origin["failure_errno"], failure_origin["failure_exception"],
                    failure_origin["failure_pair_ref"], failure_origin["failure_root_ref"],
                )
            except Exception:
                pass
        record(intent.file_id, "queue_rescan_readiness", details)
    except Exception:
        # A diagnostic projection or sink cannot suppress a Queue decision.
        pass


_LOCAL_SCAN_FAILURE_SITES = frozenset({
    "missing_final_root", "missing_staging_root", "scan_had_errors",
    "system_scanner_error", "filesystem_error", "invalid_scan_path",
})
_LOCAL_SCAN_FAILURE_CLASSES = frozenset({
    "permission_error", "system_scanner_error", "os_error", "scanner_error", "unknown",
})


def selected_scan_failure_origin(
        result: object, path_pair_id: object, selected_root_file_id: object = None,
) -> dict[str, object]:
    """Project LocalScanner origin only onto the exact same selected pair."""
    try:
        if type(path_pair_id) is not str or not path_pair_id:
            return {}
        origin = getattr(result, "failure_origin", None)
        if not isinstance(origin, dict):
            return {}
        pair_ref = origin.get("failure_pair_ref")
        if type(pair_ref) is not str or len(pair_ref) != 16 or any(
                character not in "0123456789abcdef" for character in pair_ref):
            return {}
        failed_pair_ids: set[str] = set()
        for attribute in ("recoverable_failure_path_pair_ids", "terminal_failure_path_pair_ids"):
            values = getattr(result, attribute, None)
            if isinstance(values, (set, frozenset, list, tuple)):
                failed_pair_ids.update(value for value in values if type(value) is str)
        # The result's native failed-scope IDs establish ownership here. Never
        # recompute a worker-local opaque token in the controller process.
        if failed_pair_ids != {path_pair_id}:
            return {}

        def digest(value: object) -> str | None:
            if type(value) is str and len(value) == 16 and all(
                    character in "0123456789abcdef" for character in value):
                return value
            return None

        site = origin.get("failure_site")
        exception_class = origin.get("failure_exception")
        root_ref = origin.get("failure_root_ref")
        error_number = origin.get("failure_errno")
        recoverable = origin.get("failure_recoverable")
        facts = {
            "failure_site": site if type(site) is str and site in _LOCAL_SCAN_FAILURE_SITES else "unknown",
            "failure_recoverable": recoverable if type(recoverable) is bool else None,
            "failure_errno": error_number if type(error_number) is int and 0 <= error_number <= 65535 else None,
            "failure_exception": exception_class if type(exception_class) is str and
            exception_class in _LOCAL_SCAN_FAILURE_CLASSES else None,
            "failure_root_ref": digest(root_ref),
            "failure_pair_ref": pair_ref,
        }
        if type(selected_root_file_id) is str and selected_root_file_id:
            # ``failure_root_ref`` is produced inside the scanner worker, while
            # this selected-root projection runs in the controller process.
            # Opaque correlations use a process-local key, so equality here
            # cannot establish whether the failed root was selected.
            facts["failed_root_is_selected"] = None
        return facts
    except Exception:
        # Diagnostic projection cannot change failed-result or Queue handling.
        return {}
