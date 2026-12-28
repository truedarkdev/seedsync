# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Maintain scanner session state and drain progressive results for reconciliation."""

from __future__ import annotations

from datetime import datetime
from functools import partial
from typing import Callable, Optional, Sequence, TYPE_CHECKING, cast

from common.breadcrumb_trace import model_trace_enabled as _breadcrumb_effectively_enabled
from common.breadcrumb_trace import trace_session_digest
from model import ModelFile
from system import SystemFile

from .final_folder_presentation import final_presentation_sources
from . import private_observation
from .completion_trace import CompletionTrace
from .model_builder import ModelBuilder
from .placement_recovery import NativeRecovery
from .scan.scanner_process import ScannerProcess
from .scan.contract import ScannerResult
from .scan.intake import (
    ProgressiveScanIntake, ScanSessionBinding, confirmed_failed_local_absences,
    scan_session_token,
)
from .scan.progressive import _ProgressiveScanAccumulator
from .scan.reconciliation import JointScanReconciler
from .scan.producer_trace import record_root_shape_breadcrumb as _record_root_shape_breadcrumb

from .scan_observation import (
    _SCAN_MARKER_TRACE_CATEGORY, _lifecycle_scan_details, _lifecycle_scan_transition_is_meaningful,
    _record_lifecycle_scan_breadcrumb, _record_scan_marker_breadcrumb,
)

if TYPE_CHECKING:
    from .controller import Controller


def _retire_failed_local_scan_absences(
        controller: "Controller", scan: Optional[ScannerResult],
        builder: ModelBuilder, reconciler: JointScanReconciler,
) -> None:
    namespaces = getattr(scan, "admitted_local_namespaces", None)
    if scan is None or not namespaces or not isinstance(builder, ModelBuilder):
        return
    process = controller._Controller__local_scan_process
    accumulator = controller._Controller__progressive_local_scan_state
    if not isinstance(process, ScannerProcess) or not isinstance(accumulator, _ProgressiveScanAccumulator):
        return

    roots = builder.local_source_roots_snapshot()
    custody = controller._completion_custody()
    sources = custody.presentation_sources
    completed = sources.post_move_candidates(namespaces) if sources else {}
    completed = {key: receipt for key, receipt in completed.items() if accumulator.awaits_post_move_scan(
        *receipt.scope.fence, receipt.completed_at, allow_released=True,
    )}
    protected = partial(custody.protected_roots, superseded_presentations=frozenset(
        ModelFile.build_file_id(name, pair) for pair, name in completed
    ))
    with confirmed_failed_local_absences(
            process, accumulator, scan, roots, protected, completed,
    ) as retired:
        if retired:
            builder.set_local_files([root for root in roots if (root.path_pair_id, root.name) not in retired])
            for pair_id, root_name in retired:
                if (receipt := completed.get((pair_id, root_name))) is not None:
                    accumulator.release_absent_move(*receipt.scope.fence, receipt.completed_at)
                accumulator.prune_confirmed_local_deletion(pair_id, root_name, ())
                reconciler.prune_confirmed_local_deletion(pair_id, root_name, ())
            if sources:
                sources.discard_absent(retired.intersection(completed))
    _record_lifecycle_scan_breadcrumb(controller, "local", scan.session_token, "failed_local_namespace_reconciled", {
        "pair_count": len(namespaces), "retired_root_count": len(retired),
    })


def _current_scan_session_token(controller: "Controller", side: str) -> Optional[str]:
    """Read the current process identity without creating scan work."""
    process = getattr(controller, "_Controller__{}_scan_process".format(side), None)
    return scan_session_token(process)


def file_inventory(controller: "Controller") -> JointScanReconciler:
    inventory = getattr(controller, "_Controller__progressive_joint_reconciler", None)
    if not isinstance(inventory, JointScanReconciler):
        inventory = JointScanReconciler()
        setattr(controller, "_Controller__progressive_joint_reconciler", inventory)
    return inventory


def _ensure_progressive_scan_state(
        controller: "Controller", side: str, *, bind_current_session: bool = True,
) -> _ProgressiveScanAccumulator:
    """Own one progressive accumulator before either scan intake or a move fence."""
    state_name = "_Controller__progressive_{}_scan_state".format(side)
    accumulator = getattr(controller, state_name, None)
    if not isinstance(accumulator, _ProgressiveScanAccumulator):
        accumulator = _ProgressiveScanAccumulator(
            retain_remote_fingerprints=side == "remote", inventory=file_inventory(controller),
        )
        setattr(controller, state_name, accumulator)
    updater = getattr(controller, "_Controller__updater", None)
    trace = getattr(updater, "completion_trace", None)
    if side == "local" and isinstance(trace, CompletionTrace):
        def record_fence_diagnostic(pair_id, root_name, details):
            payload = dict(details)
            message = payload.pop("message", "confirmed_delete_fence_disposition")
            file_id = ModelFile.build_file_id(root_name, pair_id)
            if trace.enabled():
                trace.record(file_id, message, payload)
            selected = private_observation.terminal_target()
            if selected is not None and selected[0] == file_id:
                safe = dict(payload)
                if type(safe.get("root_size")) is int:
                    safe["root_size"] = str(safe["root_size"])
                private_observation.emit_terminal(file_id, "fence", {"kind": message, **safe})

        accumulator.set_fence_diagnostic_callbacks(
            lambda: trace.enabled() or private_observation.terminal_target() is not None,
            record_fence_diagnostic,
        )
    if bind_current_session:
        process = getattr(controller, "_Controller__{}_scan_process".format(side), None)
        # A move can begin before this process emits its first result. Bind its
        # identity now so a replacement cannot later inherit a fence captured
        # for the old scanner session.
        if isinstance(process, ScannerProcess):
            accumulator.set_session_token(scan_session_token(process))
    return accumulator


def _pop_scan_updates(controller: "Controller", side: str, process: object) -> Optional[ScannerResult]:
    """Drain progressive events when available; preserve legacy mock behavior."""
    if not isinstance(process, ScannerProcess):
        # A placeholder with no bound session or fence has no progressive
        # evidence to contribute to the legacy result.
        state_name = "_Controller__progressive_{}_scan_state".format(side)
        accumulator = getattr(controller, state_name, None)
        if isinstance(accumulator, _ProgressiveScanAccumulator) and \
                not accumulator.has_move_invalidations() and accumulator.session_token is None:
            delattr(controller, state_name)
        pop_latest = getattr(process, "pop_latest_result", None)
        return cast(Callable[[], ScannerResult | None], pop_latest)() if callable(pop_latest) else None
    return _drain_progressive_scan_updates(controller, side, process)


def _drain_progressive_scan_updates(
        controller: "Controller", side: str, process: ScannerProcess,
) -> Optional[ScannerResult]:
    intake = ProgressiveScanIntake(process, side)
    events = intake.events
    breadcrumb_trace = getattr(
        getattr(controller, "_Controller__context", None), "breadcrumb_trace", None,
    )
    trace_enabled = bool(events) and _breadcrumb_effectively_enabled(
        breadcrumb_trace, "scan.lifecycle", "info",
    )
    root_shape_trace_enabled = _breadcrumb_effectively_enabled(
        breadcrumb_trace, "scan.root_shape", "info",
    )
    scan_marker_trace_enabled = _breadcrumb_effectively_enabled(
        breadcrumb_trace, _SCAN_MARKER_TRACE_CATEGORY, "info",
    )
    # Detect the replacement before binding it; this keeps the lifecycle
    # transition observable while eager/begin callers still synchronize
    # immediately with the current process.
    accumulator = _ensure_progressive_scan_state(controller, side, bind_current_session=False)
    session_token = scan_session_token(process)
    binding = ScanSessionBinding(session_token, accumulator.session_token)
    session_changed = binding.replaced
    before_details: Optional[dict[str, object]] = None
    before_authority_state: Optional[object] = None
    if trace_enabled:
        handoff_file_ids = getattr(getattr(controller, "_final_moves", None), "awaiting_scan", set())
        before_details = _lifecycle_scan_details(events, accumulator, handoff_file_ids)
        before_authority_state = accumulator.lifecycle_trace_transition_token()
    if session_changed:
        setattr(controller, "_Controller__progressive_scan_session_changed", True)
        setattr(controller, "_Controller__progressive_{}_scan_session_changed".format(side), True)
    def read_configured_pairs() -> Optional[set[str]]:
        bindings = getattr(controller, "_Controller__path_pairs_by_id", {})
        return set(bindings) if isinstance(bindings, dict) else None

    def record_ingress(events: list[ScannerResult]) -> None:
        event_generations = [
            int(getattr(event, "generation", 0)) for event in events
            if isinstance(getattr(event, "generation", None), int)
        ]
        incoming_files = [
            file for event in events for file in getattr(event, "files", ())
        ]
        _record_root_shape_breadcrumb(
            breadcrumb_trace,
            incoming_files,
            any(bool(getattr(event, "is_scan_final", False)) for event in events),
            "progressive",
            "model_updater",
            scanner_side=side,
            generation=max(event_generations, default=0),
            session_token=session_token,
            progressive=True,
            phase="accumulator_ingress",
            flow_id="scan-accumulator:{}".format(side),
        )

    terminal_selected: private_observation.TerminalSelection | None = None

    def read_terminal_observer():
        nonlocal terminal_selected
        terminal_selected = private_observation.terminal_target()
        return private_observation.scan_observer(side, terminal_selected)

    guard = None
    if side == "local":
        native = getattr(controller, "native_recovery", None)
        guard = (native.guard_scan if isinstance(native, NativeRecovery)
                 else getattr(controller, "_guard_native_child_local_scan", None))
    final_sources = final_presentation_sources(controller) if side == "local" else None
    completions: list[tuple[str | None, object, set[str]]] = []

    def remember_completion(pair: str | None, started: object, protected: set[str]) -> None:
        completions.append((pair, started, protected))

    result = intake.apply(
        accumulator, binding, read_configured_pairs,
        local_guard=guard if callable(guard) else None,
        record_ingress=record_ingress if root_shape_trace_enabled else None,
        marker_trace=scan_marker_trace_enabled, root_trace=root_shape_trace_enabled,
        terminal_observer=read_terminal_observer,
        local_pair_observer=remember_completion if final_sources else None,
    )
    if final_sources:
        # A later manifest in this drain can revoke the earlier completion
        # for pair adoption. Resolve presentation against the final scan cut.
        final_sources.release_confirmed(session_token, accumulator.refreshing_final)
        for pair, started, protected in completions:
            final_sources.retire_after_local_scan(
                pair, started, protected, session=session_token, refreshing=accumulator.refreshing_final,
            )
    events = intake.events
    if terminal_selected is not None:
        with private_observation.observe_phase(terminal_selected[0], "terminal_regular_admission"):
            target, selected_pair, selected_name = terminal_selected
            relevant = [event for event in events if selected_pair in (
                getattr(event, "scanned_path_pair_ids", set()) | getattr(event, "unknown_path_pair_ids", set())) or
                (isinstance(getattr(event, "diagnostic_terminal_source", None), dict) and
                 event.diagnostic_terminal_source.get("outcome") == "failure_lineage" and
                 isinstance(event.diagnostic_terminal_source.get("regular_lineage"), dict) and
                 event.diagnostic_terminal_source["regular_lineage"].get("state") == "failed" and
                 (not (getattr(event, "scanned_path_pair_ids", set()) | getattr(event, "unknown_path_pair_ids", set())) or
                  (getattr(event, "scanned_path_pair_ids", set()) | getattr(event, "unknown_path_pair_ids", set())) == {None}) and
                 isinstance(event.diagnostic_terminal_source.get("producer_lineage"), dict) and
                 event.diagnostic_terminal_source["producer_lineage"].get("request_scope") in ("full", "selected_pair") and
                 event.diagnostic_terminal_source["producer_lineage"].get("generation") == event.generation and
                 event.diagnostic_terminal_source["producer_lineage"].get("session") ==
                     trace_session_digest(event.session_token))]
            if relevant:
                proof, current = accumulator.regular_trace_inputs(selected_pair, selected_name)
                root = proof[0] if isinstance(proof, tuple) and len(proof) == 4 else None
                event_root_present = any(item.path_pair_id == selected_pair
                                         and item.name == selected_name for event in relevant for item in event.files)
                proof_time = proof[3] if isinstance(proof, tuple) and len(proof) == 4 else None
                witness_states = [event.diagnostic_terminal_source["regular_lineage"].get("state")
                    for event in relevant
                    if isinstance(getattr(event, "diagnostic_terminal_source", None), dict) and
                    isinstance(event.diagnostic_terminal_source.get("regular_lineage"), dict)]
                witness_source_present = bool(witness_states)
                witness_source_state = witness_states[-1] if witness_states else "absent"
                if witness_source_state not in ("finished", "failed", "observing", "not_visited"):
                    witness_source_state = "unknown" if witness_states else "absent"
                private_observation.emit_terminal(target, "regular_admission", {
                    "scan_session": trace_session_digest(getattr(relevant[-1], "session_token", None)),
                    "generation": getattr(relevant[-1], "generation", None),
                    "event_root_present": event_root_present, "proof_present": root is not None,
                    "witness_source_present": witness_source_present,
                    "witness_source_omitted": not witness_source_present,
                    "witness_source_state": witness_source_state,
                    "witness_source_incomplete": witness_source_state in ("observing", "unknown"),
                    "proof_session": trace_session_digest(proof[1]) if proof is not None else None,
                    "proof_generation": proof[2] if proof is not None else None,
                    "proof_matches_offered_object": any(root is item for event in relevant for item in event.files)
                        if root is not None else None,
                    "proof_matches_authoritative_object": root is current if root else None,
                    "proof_start_wall_us": str(int(proof_time.timestamp() * 1_000_000))
                        if isinstance(proof_time, datetime) else None,
                    "fence_present": accumulator.has_root_move_invalidation(selected_pair, selected_name),
                    "event_failed": bool(getattr(relevant[-1], "failed", False)),
                    "order_basis": "accumulator_intake",
                }, deduplicate=True)
    if root_shape_trace_enabled and events:
        result_files: list[SystemFile] = result.files if result is not None else []
        raw_result_generation = getattr(result, "generation", 0) if result is not None else 0
        result_generation = raw_result_generation if type(raw_result_generation) is int else 0
        _record_root_shape_breadcrumb(
            breadcrumb_trace,
            result_files,
            bool(getattr(result, "is_scan_final", False)) if result is not None else False,
            "progressive",
            "model_updater",
            scanner_side=side,
            generation=result_generation,
            session_token=session_token,
            progressive=True,
            phase="accumulator_commit",
            flow_id="scan-accumulator:{}".format(side),
            extra_details=dict(accumulator.root_shape_trace()),
        )
    if scan_marker_trace_enabled:
        # The accumulator may reject every queued row as stale.  Emit the
        # gated provenance here so that rejection remains observable even
        # when there is no result for the later model-update boundary.
        for details in accumulator.scan_marker_trace():
            _record_scan_marker_breadcrumb(controller, side, details)
    if trace_enabled:
        after_details = _lifecycle_scan_details(events, accumulator, handoff_file_ids)
        authority_state_changed = before_authority_state != accumulator.lifecycle_trace_transition_token()
        if _lifecycle_scan_transition_is_meaningful(
                events, before_details, after_details, session_changed, authority_state_changed,
        ):
            _record_lifecycle_scan_breadcrumb(
                controller, side, session_token, "scan_accumulator_before_apply", before_details,
            )
            _record_lifecycle_scan_breadcrumb(
                controller, side, session_token, "scan_accumulator_after_apply",
                after_details,
            )
    return result


def _merge_targeted_legacy_scan_files(
    controller: "Controller", side: str, result: ScannerResult, files: Sequence[SystemFile],
) -> list[SystemFile]:
    """Retain unselected roots when a legacy scanner returns one target pair."""
    # Real scanner drains already include retained roots from the inventory.
    # An unbound one-shot producer needs the same per-pair replacement here.
    evidence = getattr(controller, "_Controller__progressive_{}_scan_state".format(side), None)
    if isinstance(evidence, _ProgressiveScanAccumulator) and evidence.session_token == result.session_token:
        return list(files)
    inventory = file_inventory(controller)
    return inventory.replace_legacy("local" if side == "local" else "remote", result, files)
