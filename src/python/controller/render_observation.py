# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Observe full and incremental publications without participating in selection."""

from __future__ import annotations

from contextlib import suppress

from typing import Sequence, TYPE_CHECKING

from common.breadcrumb_trace import trace_session_digest
from model import ModelDiff, ModelError
from model.file_record import MODEL_FILE_STATE_NAMES

from .scan.authority_state import scan_read
from . import private_observation
from .completion_trace import CompletionTrace
from .active_progress_trace import direct_counter_details
from .build_route import BuildRoute
from .model_builder import ModelBuilder
from .pending_completion_proof import (
    CompletionCandidateSources,
)

from . import update_timing
from .progress_observation import (
    _queue_flow_ids_for_files,
    _record_progress_lineage,
)
from .scan_drain import (
    _current_scan_session_token,
)

from .update_scans import UpdateScans
from .transfer_update import TransferUpdate

from dataclasses import dataclass, field
from .render_choice import RenderChoice
from .candidate_publication import CandidatePublication
from .pending_observation import PendingObservation

if TYPE_CHECKING:
    from .controller import Controller


@dataclass
class RenderObservation:
    """Keep observation-only joins off the model and the placement path."""

    pending: PendingObservation
    subjects: set[str] = field(default_factory=set)
    joins: dict[str, object] = field(default_factory=dict)

    def capture(self, candidate: CandidatePublication) -> None:
        # The shared lifecycle has now applied its selected-root diff.
        # Markers can be added while resolving completion, so sample this
        # candidate at the publication boundary rather than at build
        # start; otherwise a final-move subject has no trace identity.
        lifecycle_join_enabled = update_timing._controller_breadcrumb_effectively_enabled(
            candidate.folders.controller, "lifecycle.persist", "info",
        )
        lifecycle_join_kwargs: dict[str, object] = {}
        if lifecycle_join_enabled:
            try:
                local_accumulator = getattr(candidate.folders.controller, "_Controller__progressive_local_scan_state", None)
                authority_tokens = scan_read(candidate.folders.controller, "tokens", "_Controller__scan_authority_tokens", {})
                local_pair_authority_tokens = authority_tokens.get("local") \
                    if isinstance(authority_tokens, dict) else None
                local_process = getattr(candidate.folders.controller, "_Controller__local_scan_process", None)
                lifecycle_join_kwargs = {
                    "local_scan_snapshot": candidate.scan_wave.local_snapshot,
                    "local_scan_authority": candidate.scan_wave.local_authority,
                    "local_pair_authority_tokens": local_pair_authority_tokens,
                    "local_completed_pair_ids": candidate.scan_wave.local_completed,
                    "local_incomplete_pair_ids": candidate.scan_wave.local_incomplete,
                    "local_process_session": _current_scan_session_token(candidate.folders.controller, "local"),
                    "local_accumulator_session": getattr(local_accumulator, "session_token", None),
                    "local_process_generation": getattr(local_process, "generation", None),
                    "pre_poll_file_ids": candidate.transfer.rows.prior_active,
                    "current_process_final_publication_file_ids": candidate.folders.controller._final_moves.published,
                }
            except Exception:
                lifecycle_join_kwargs = {}
        candidate_recorder = getattr(candidate.model_builder, "record_lifecycle_candidate_publication", None)
        if candidate.choice.route.required and candidate.transfer.observations.selected:
            private_observation.record_model_join(
                candidate.transfer.observations.selected, "model_candidate", candidate.new_model, candidate.folders.controller._Controller__model,
                poll=candidate.transfer.observations.correlation, epoch=getattr(candidate.folders.controller, "_Controller__progress_publication_epoch", None),
                build_kind=candidate.kind,
            )
        if candidate.choice.route.required and callable(candidate_recorder):
            try:
                recorded_ids = candidate_recorder(
                    candidate.new_model, candidate.kind,
                    live=candidate.folders.controller._Controller__model,
                    **lifecycle_join_kwargs,
                )
                if isinstance(recorded_ids, set) and all(isinstance(file_id, str) for file_id in recorded_ids):
                    self.subjects = recorded_ids
            except Exception:
                candidate.folders.controller.logger.debug("Ignoring lifecycle candidate breadcrumb failure", exc_info=True)

        self.joins = lifecycle_join_kwargs

    def finish(self, controller: Controller, model_builder: ModelBuilder, scan_wave: UpdateScans,
               transfer: TransferUpdate, choice: RenderChoice, candidate: CandidatePublication | None) -> None:
        diagnostics = getattr(getattr(controller, "_Controller__context", None), "performance_diagnostics", None)
        effective_observation = candidate.observation if candidate is not None else None
        new_model = candidate.new_model if candidate is not None else None
        lifecycle_publication_build_kind = candidate.kind if candidate is not None else "none"
        # Observe only the settled model, since adoption may replace the direct publication.
        if update_timing._controller_breadcrumb_effectively_enabled(controller, "model.progress", "debug"):
            with suppress(Exception):
                _record_progress_lineage(
                    controller, transfer.observations.correlation, "direct_root_counter_publish",
                    direct_counter_details(transfer.progress.direct, controller._Controller__model_lock,
                                           lambda: controller._Controller__model, choice.retired_counter),
                )
        self.pending.finish(controller)
        terminal_selected = private_observation.terminal_target()
        if effective_observation is not None:
            try:
                with controller._Controller__model_lock:
                    after = effective_observation.live_snapshot(
                        controller._Controller__model, getattr(controller, "_model_file_page_record_with_overlay", None),
                    )
                effective_observation.published(after)
            except Exception:
                effective_observation.incomplete("terminal_effective_after")
        if terminal_selected is not None:
            terminal_target, terminal_pair, _terminal_name = terminal_selected
            try:
                published = controller._Controller__model.published_file(terminal_target)
                state = getattr(published, "state", None)
                serialized_state = MODEL_FILE_STATE_NAMES.get(state)
                pending = controller._pending_completions.snapshot().entries
                reservations = getattr(getattr(controller, "_move_attempts", None), "entries", {})
                private_observation.emit_terminal(terminal_target, "publication", {
                    "build_kind": lifecycle_publication_build_kind,
                    "full": choice.route.required, "pair_adopted": choice.pair.published,
                    "progressive_applied": choice.roots.applied,
                    "active_applied": choice.delta.applied,
                    "local_scan_arrived": scan_wave.drain.local is not None,
                    "local_generation": getattr(scan_wave.drain.local, "generation", None),
                    "local_session": trace_session_digest(getattr(scan_wave.drain.local, "session_token", None)),
                    "unknown_local": terminal_pair in model_builder.unknown_local_path_pair_ids_snapshot(),
                    "live": private_observation.model_snapshot(controller._Controller__model, terminal_target),
                    "published_present": published is not None,
                    "published_state": getattr(state, "name", None),
                    "serialized_state": serialized_state,
                    "serialized_state_basis": "serializer_state_mapping",
                    "published_local_size": getattr(published, "local_size", None),
                    "published_coverage": getattr(published, "complete_local_coverage", None),
                    "pending_completion": private_observation.contains_pending(terminal_selected, pending),
                    "move_reserved": terminal_target in reservations,
                })
            except ModelError:
                private_observation.emit_terminal(terminal_target, "publication", {"published_present": False})
            except Exception:
                private_observation.incomplete(terminal_target, "terminal_publication")
        if choice.route.required and transfer.observations.selected:
            private_observation.record_model_join(
                transfer.observations.selected, "model_live_publication", new_model, controller._Controller__model,
                poll=transfer.observations.correlation, epoch=getattr(controller, "_Controller__progress_publication_epoch", None),
                adoption="pair" if choice.pair.published else
                         "full" if choice.route is BuildRoute.FULL else "not_adopted",
            )
        if choice.route.required and self.subjects:
            live_recorder = getattr(model_builder, "record_lifecycle_live_publication", None)
            if callable(live_recorder):
                try:
                    live_recorder(
                        new_model, controller._Controller__model, self.subjects,
                        lifecycle_publication_build_kind,
                        "authoritative_pair_adopted" if choice.pair.published else (
                            "full_model_adopted" if choice.route is BuildRoute.FULL else "candidate_not_adopted"
                        ),
                        **self.joins,
                    )
                except Exception:
                    controller.logger.debug("Ignoring lifecycle live-publication breadcrumb failure", exc_info=True)
        if choice.route.required and update_timing._controller_breadcrumb_effectively_enabled(
                controller, "model.update", "info",
        ):
            try:
                model_version = getattr(controller._Controller__model, "version", None)
                if isinstance(model_version, int):
                    publication_flow_ids = _queue_flow_ids_for_files(
                        controller,
                        self.subjects or (
                            [transfer.progress.direct.target] if transfer.progress.direct.target is not None else
                            [choice.retired_counter[0]] if choice.retired_counter is not None else []
                        ),
                    )
                    correlation = "model_version:{}".format(model_version)
                    details = {
                        "model_version": model_version,
                        "model_root_count": getattr(controller._Controller__model, "file_count", 0),
                        "model_tree_file_count": getattr(controller._Controller__model, "tree_file_count", 0),
                    }
                    controller.events.record(
                        stage="model_update",
                        message="model_build_completed",
                        details=details,
                        event_type="state_transition",
                        category="model.update",
                        level="info",
                        corr_id=correlation,
                        flow_id=publication_flow_ids[0] if publication_flow_ids else correlation,
                        trace_scope="flow" if publication_flow_ids else "aggregate",
                    )
            except Exception:
                pass
        diagnostics_enabled = False
        if diagnostics is not None:
            try:
                diagnostics_enabled = bool(diagnostics.is_enabled())
            except Exception:
                diagnostics_enabled = False
        if diagnostics_enabled:
            try:
                if choice.route is BuildRoute.FULL:
                    metric = "full"
                elif choice.route is BuildRoute.PAIR or choice.roots.applied or choice.pair.published:
                    metric = "progressive"
                elif choice.delta.applied:
                    metric = "active"
                else:
                    metric = "noop"
                with controller._Controller__model_lock:
                    output_root_count = getattr(controller._Controller__model, "file_count", 0)
                    output_tree_file_count = getattr(controller._Controller__model, "tree_file_count", 0)
                diagnostics.increment({
                    "full": "model_update_choice_full",
                    "progressive": "model_update_choice_progressive",
                    "active": "model_update_choice_active",
                    "noop": "model_update_choice_noop",
                }[metric])
                diagnostics.set_gauges({
                    "model_update_output_root_count": output_root_count,
                    "model_update_output_tree_file_count": output_tree_file_count,
                })
            except Exception:
                pass


def trace_candidates(candidate: CandidatePublication, trace: CompletionTrace, completion_sources: CompletionCandidateSources,
                     model_diff: Sequence[ModelDiff], pending_candidate_file_ids: set[str]) -> None:
    diff_file_ids = {
        candidate.file_id
        for diff in model_diff
        for candidate in (
            getattr(diff, "old_file", None), getattr(diff, "new_file", None),
        )
        if candidate is not None
    }
    # Completion registration is intentionally decoupled from a
    # model diff. Capture the candidate gate for every pending
    # subject before diff processing so a quiet candidate build is
    # distinguishable from a deferred or incomplete one.
    for pending_file_id in pending_candidate_file_ids:
        lifecycle_allowed = candidate.allows(pending_file_id)
        if candidate.choice.pair.build is None:
            pair_relation = "global"
        elif lifecycle_allowed:
            pair_relation = "selected"
        else:
            pair_relation = "unselected"
        try:
            candidate_file = candidate.new_model.get_file(pending_file_id)
        except ModelError:
            candidate_file = None
        try:
            live_file = candidate.folders.model.get_file(pending_file_id)
        except ModelError:
            live_file = None
        coverage = completion_sources.complete_coverage(pending_file_id)
        trace.record(
            pending_file_id,
            "completion_gate_candidate",
            {
                "build_kind": candidate.kind,
                "candidate_lifecycle": "allowed" if lifecycle_allowed else "deferred",
                "candidate_pair_relation": pair_relation,
                "candidate_present": candidate_file is not None,
                "live_present": live_file is not None,
                "candidate_state": (
                    getattr(getattr(candidate_file, "state", None), "name", "absent").lower()
                    if candidate_file is not None else "absent"
                ),
                "local_size_present": (
                    getattr(candidate_file, "local_size", None) is not None
                    if candidate_file is not None else False
                ),
                "remote_size_present": (
                    getattr(candidate_file, "remote_size", None) is not None
                    if candidate_file is not None else False
                ),
                "complete_local_coverage": coverage,
                "physical_proof": "proven" if coverage else "missing",
                "exact_final_file_proof": coverage,
                "scan_health": "healthy" if candidate.scan_wave.drain.local is not None and
                not bool(getattr(candidate.scan_wave.drain.local, "failed", False)) else "unknown",
                "scan_freshness": "fresh" if candidate.scan_wave.drain.local is not None else "unknown",
                "pending_transition": "retained",
                "explicit_stop": bool(
                    getattr(candidate_file, "explicitly_stopped", False)
                ) if candidate_file is not None else False,
                "model_diff_present": pending_file_id in diff_file_ids,
            },
            poll_correlation=candidate.transfer.observations.correlation,
        )
        if not lifecycle_allowed:
            trace.record(
                pending_file_id,
                "completion_gate_decision",
                {
                    "completion_proved": False,
                    "decision": "deferred",
                    "reason": "candidate_pair_unselected",
                },
                poll_correlation=candidate.transfer.observations.correlation,
            )
        elif pending_file_id not in diff_file_ids:
            trace.record(
                pending_file_id,
                "completion_gate_decision",
                {
                    "completion_proved": False,
                    "decision": "deferred",
                    "reason": "no_model_diff",
                },
                poll_correlation=candidate.transfer.observations.correlation,
            )
