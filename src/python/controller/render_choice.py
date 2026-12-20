# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Choose one publication route for scanner changes and active transfers."""

from __future__ import annotations

from contextlib import suppress

from functools import partial
from typing import Callable, Optional, TYPE_CHECKING

from common.performance_diagnostics import (
    CANDIDATE_PAIR_FALLBACK_REASON_AUTHORIZATION_REJECTED,
    CANDIDATE_PAIR_FALLBACK_REASON_EXCEPTION,
    CANDIDATE_PAIR_FALLBACK_REASON_MISSING_MODEL,
    CANDIDATE_PAIR_FALLBACK_REASON_PREREQUISITES,
    COUNTER_CANDIDATE_PAIR_FALLBACK,
    DURATION_MODEL_UPDATE_FINALIZATION_PAIR_CANDIDATE_COMPOSITION,
)
from model import Model, ModelError, ModelFile

from . import private_observation
from .completion_trace import CompletionTrace
from .active_progress_trace import retiring_counter
from .measured_lock import DurationSpan as _ModelUpdateDurationSpan
from .build_route import BuildInputs, BuildRoute
from .root_publication import (
    StructuralRootInstall, current_tree_file_count, rendered_node_count, selected_root_membership,
)
from .model_builder import ModelBuilder, _AuthoritativePairBuild
from .pending_completion_proof import TERMINAL_COMPLETION_STATES
from .completion_gate import CompletionGate, CompletionPoll
from .collision_admission import CollisionAdmission

from . import update_timing
from .progress_observation import (
    _active_delta_diagnostics_snapshot, _active_delta_rejection_trace_enabled, _active_delta_status_match_evidence, _active_delta_status_missing_provenance,
    _pending_queue_attempts, _record_active_delta_rejection_summary, _record_progress_lineage,
)
from .scan_drain import (
    _current_scan_session_token,
)
from .update_timing import _ModelFinalizationBreadcrumbSpan, _ModelUpdateTimedModelLock

from dataclasses import dataclass
from .active_delta import DeltaResult
from .transfer_update import TransferUpdate
from .source_update import SourceUpdate
from .update_scans import FolderPublication, UpdateScans

if TYPE_CHECKING:
    pass


@dataclass(frozen=True, slots=True)
class RebuildEvidence:
    """Path-pair and transfer observations fixed at the build decision."""

    gate: CompletionGate
    poll: CompletionPoll
    collisions: CollisionAdmission
    local_scope: dict[str, object]
    render_scope: dict[str, object]
    local_pairs: set[str | None]
    remote_pairs: set[str | None]
    session: str | None
    generation: int | None
    healthy: bool
    remote_established: bool
    purge_pairs: set[str | None]
    enabled: set[str]


@dataclass(slots=True)
class ProgressiveRoots:
    """Publish changed roots only while this scan still owns them."""

    eligible: bool
    applied: bool = False

    def publish(
            self, keys: set[tuple[str | None, str]], *,
            folders: FolderPublication, scan_wave: UpdateScans, transfer: TransferUpdate,
            model_builder: ModelBuilder, evidence: RebuildEvidence, after_full_build: bool = False,
    ) -> None:
        model, controller = folders.model, folders.controller
        diagnostics = getattr(getattr(controller, "_Controller__context", None), "performance_diagnostics", None)
        pending_completions = controller._pending_completions
        annotate_folder_move = partial(folders.annotate, scan_wave)
        progressive_local_delta_files = [
            file for file in scan_wave.result.local_files
            if (file.path_pair_id, file.name) in keys
        ]
        progressive_remote_delta_files = [
            file for file in scan_wave.result.remote_files
            if (file.path_pair_id, file.name) in keys
        ]
        delta_file_ids = {
            ModelFile.build_file_id(name, path_pair_id)
            for path_pair_id, name in keys
        }
        held_delta_keys = folders.holds.selected_keys(delta_file_ids)
        held_local_sources = {
            (file.path_pair_id, file.name): file for file in progressive_local_delta_files
            if (file.path_pair_id, file.name) in held_delta_keys
        } if held_delta_keys else {}
        partial_diagnostic_ids = transfer.observations.roots(
            delta_file_ids, current_active_ids=evidence.poll.active,
        )
        partial_diagnostic_kwargs = {"diagnostic_target_root_ids": partial_diagnostic_ids} \
            if partial_diagnostic_ids else {}
        partial_model = model_builder.build_progressive_roots(
            progressive_local_delta_files,
            progressive_remote_delta_files,
            scan_wave.before.local_unknown.union(scan_wave.result.unknown),
            **partial_diagnostic_kwargs,
        )

        with controller._Controller__model_lock:
            local_evidence, remote_evidence = scan_wave.intake.local.accumulator, scan_wave.intake.remote.accumulator
            if after_full_build and (
                    local_evidence is None or local_evidence is not folders.local_scans()
                    or local_evidence.session_token != _current_scan_session_token(controller, "local")
                    or remote_evidence is None
                    or remote_evidence.session_token != _current_scan_session_token(controller, "remote")
            ):
                return
            publication = StructuralRootInstall(model)
            partial_file_ids = selected_root_membership(partial_model, delta_file_ids)
            model_file_ids = selected_root_membership(model, delta_file_ids)

            def apply_progressive_delta() -> None:
                for file_id in delta_file_ids:
                    # ``Model.get_file`` retains unique bare-name lookup
                    # compatibility for legacy callers.  A progressive
                    # delta is canonical path-pair authority, though: it
                    # may only update the exact root it selected.  Let
                    # the ordinary full reconciliation own any partial
                    # candidate that cannot prove that identity.
                    if file_id not in partial_file_ids:
                        self.eligible = False
                        model_builder.request_rebuild()
                        continue
                    try:
                        new_file = partial_model.get_file(file_id)
                    except ModelError:
                        # Partial authority may add or update roots, never
                        # prove their absence. Final reconciliation owns
                        # removals and marker pruning.
                        continue
                    if new_file.file_id != file_id:
                        self.eligible = False
                        model_builder.request_rebuild()
                        continue
                    # Presence-only updates precede Local adoption. A terminal
                    # pending row must pass the ordinary placement gate first.
                    if file_id in pending_completions and (after_full_build or new_file.state in TERMINAL_COMPLETION_STATES):
                        continue
                    if after_full_build and (
                            new_file.explicitly_stopped
                            or model.active_progress_overlay(file_id) is not None
                            or controller._Controller__is_explicitly_stopped(new_file.full_path, new_file.path_pair_id)
                            or local_evidence is None or scan_wave.result.local is None
                            or not local_evidence.has_authoritative_presence(
                                scan_wave.result.local.authority.get((new_file.path_pair_id, new_file.name)),
                            )
                    ):
                        continue
                    if file_id not in model_file_ids:
                        annotate_folder_move(new_file)
                        publication.add(new_file, transfer.progress.structural_identity(new_file))
                    else:
                        old_file = model.get_file(file_id)
                        annotate_folder_move(new_file, old_file)
                        if file_id in folders.holds:
                            key = (new_file.path_pair_id, new_file.name)
                            # A presence-only delta can carry a filtered
                            # clone. Only completed Remote adoption can
                            # supersede the admitted terminal source.
                            if folders.retain(
                                old_file, new_file, model_builder.get_remote_source_root(file_id),
                                held_local_sources.get(key),
                            ):
                                continue
                        floor_disposition, _ = transfer.progress.apply_floor(new_file)
                        if old_file != new_file:
                            structural_identity = transfer.progress.structural_identity(new_file)
                            publication.update(
                                old_file, new_file, structural_identity,
                                transfer.progress.floor_context(
                                    new_file, "progressive_root", structural_identity,
                                    floor_disposition,
                                ),
                            )
            transfer.progress.replace_scan_delta(apply_progressive_delta, after_full_build=after_full_build)
            self.applied = transfer.progress.finish_install(publication)
        if diagnostics is not None:
            try:
                diagnostics.increment("progressive_delta_root_visits", len(delta_file_ids))
                if self.applied:
                    diagnostics.increment("progressive_delta_publications")
            except Exception:
                pass


@dataclass(slots=True)
class PairRender:
    """A selected pair can be adopted once or fall back to its exact source buckets."""

    adopted: bool
    fallback: str | None
    commit: Callable | None
    adopt: Callable | None
    candidate: Model | None = None
    build: _AuthoritativePairBuild | None = None
    published: bool = False


@dataclass(frozen=True, slots=True)
class RenderChoice:
    route: BuildRoute
    delta: DeltaResult
    roots: ProgressiveRoots
    pair: PairRender
    retired_counter: tuple | None

    @property
    def changed(self) -> bool:
        return self.route.required or self.roots.applied or self.pair.published or self.delta.applied


def record_candidate_attribution(controller, diagnostics,
        counter: str, message: str, reason: str, *,
        staged_pair_count: int = 0, committer_available: bool = False,
        source_commit_accepted: Optional[bool] = None,
) -> None:
    """Publish only closed-world candidate control-flow attribution."""
    try:
        diagnostics.increment(counter)
    except Exception:
        pass
    if not update_timing._controller_breadcrumb_effectively_enabled(
            controller, "model.candidate", "info",
    ):
        return
    recorder = getattr(getattr(controller, "events", None), "record", None)
    if callable(recorder):
        try:
            recorder(
                stage="model",
                message=message,
                details={
                    "reason": reason,
                    "staged_pair_count": staged_pair_count,
                    "committer_available": committer_available,
                    **({"source_commit_accepted": source_commit_accepted}
                       if type(source_commit_accepted) is bool else {}),
                },
                event_type="state_transition",
                category="model.candidate",
                level="info",
                corr_id="model_update:aggregate",
                trace_scope="aggregate",
            )
        except Exception:
            pass


def choose_pair(
        folders: FolderPublication, model_builder: ModelBuilder, sources: SourceUpdate, transfer: TransferUpdate,
) -> PairRender:
    model, controller = folders.model, folders.controller
    diagnostics = getattr(getattr(controller, "_Controller__context", None), "performance_diagnostics", None)
    pending_completions = controller._pending_completions
    pair_fallback_committer = getattr(
        model_builder, "commit_authoritative_pair_sources_for_full_rebuild", None
    )
    if callable(pair_fallback_committer):
        raw_pair_fallback_committer = pair_fallback_committer
        pair_source_lock = getattr(controller, "_Controller__model_lock", None)
        if pair_source_lock is not None:
            def pair_fallback_committer(pair_build: object) -> object:
                with pair_source_lock:
                    return raw_pair_fallback_committer(pair_build)
    pair_authorizer = getattr(model_builder, "authorize_authoritative_pair_delta", None)
    pair_adopter = getattr(model_builder, "adopt_authoritative_pair_delta", None)
    selection = PairRender(sources.adopted, sources.fallback, pair_fallback_committer, pair_adopter)
    authoritative_pair_delta_staged_count = int(sources.staged is not None)
    if sources.staged is not None:
        # Until startup recovery has inspected enabled pairs, use the normal full build.
        pair_build = sources.staged
        pair_fallback_reason = CANDIDATE_PAIR_FALLBACK_REASON_PREREQUISITES
        pair_safe = pair_build.path_pair_id is not None and \
            not transfer.retired_folders and \
            (bool(getattr(getattr(controller, "_startup_recovery", None), "complete", False)) or
             bool(pending_completions)) and \
            callable(pair_authorizer) and callable(pair_adopter)

        if pair_safe:
            try:
                if sources.finish_render is not None:
                    sources.finish_render(pair_build)
                with _ModelUpdateTimedModelLock(
                        controller._Controller__model_lock, diagnostics,
                        controller, transfer.observations.correlation,
                ):
                    def root_exists(file_id: str) -> bool:
                        try:
                            model.get_file(file_id)
                            return True
                        except ModelError:
                            return False

                    if not pair_authorizer(root_exists, pair_build):
                        pair_safe = False
                        pair_fallback_reason = CANDIDATE_PAIR_FALLBACK_REASON_AUTHORIZATION_REJECTED
                    elif pair_build.model is None:
                        pair_safe = False
                        pair_fallback_reason = CANDIDATE_PAIR_FALLBACK_REASON_MISSING_MODEL
                    else:
                        previous_root_ids = set(pair_build.previous_local_files).union(
                            pair_build.previous_remote_files
                        )
                        selected_roots = tuple(pair_build.model.iter_files())
                        next_tree_count = current_tree_file_count(model)
                        for file_id in previous_root_ids:
                            next_tree_count -= rendered_node_count(model.get_file(file_id))
                        next_tree_count += sum(rendered_node_count(file) for file in selected_roots)
                        with _ModelFinalizationBreadcrumbSpan(
                                controller, "candidate_composition", transfer.observations.correlation,
                        ), _ModelUpdateDurationSpan(
                                diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_PAIR_CANDIDATE_COMPOSITION,
                        ):
                            selection.candidate = Model.compose_candidate(
                                model, previous_root_ids, selected_roots, max(0, next_tree_count),
                                pair_build.model.downloaded_timestamp_overlay_generation,
                            )
                        selection.build = pair_build
            except Exception:
                pair_safe = False
                pair_fallback_reason = CANDIDATE_PAIR_FALLBACK_REASON_EXCEPTION
                selection.candidate = None
                selection.build = None
        if not pair_safe:
            selection.fallback = pair_fallback_reason
            source_commit_accepted: Optional[bool] = None
            if callable(pair_fallback_committer):
                # The fallback adopts the exact staged pair's source buckets.
                source_commit_accepted = pair_fallback_committer(pair_build) is not False
                selection.adopted = source_commit_accepted
            else:
                model_builder.request_rebuild()
            record_candidate_attribution(controller, diagnostics,
                COUNTER_CANDIDATE_PAIR_FALLBACK,
                "candidate_pair_fallback",
                pair_fallback_reason,
                staged_pair_count=authoritative_pair_delta_staged_count,
                committer_available=callable(pair_fallback_committer),
                source_commit_accepted=source_commit_accepted,
            )
    return selection


def select_render(
        folders: FolderPublication, model_builder: ModelBuilder, scan_wave: UpdateScans,
        transfer: TransferUpdate, sources: SourceUpdate, evidence: RebuildEvidence, trace: CompletionTrace,
) -> RenderChoice:
    model, controller = folders.model, folders.controller
    diagnostics = getattr(getattr(controller, "_Controller__context", None), "performance_diagnostics", None)
    pending_completions = controller._pending_completions
    annotate_folder_move = partial(folders.annotate, scan_wave)
    build_inputs = BuildInputs(model_builder, scan_wave.result.plan)
    roots = ProgressiveRoots(build_inputs.allows_progressive(bool(transfer.rows.consumed)))
    if roots.eligible:
        roots.publish(scan_wave.result.touched, folders=folders, scan_wave=scan_wave, transfer=transfer,
                      model_builder=model_builder, evidence=evidence)
    pair = choose_pair(folders, model_builder, sources, transfer)
    # A live transfer status is the only input that can safely repaint an
    # already-visible root without walking the rest of the model.  The
    # builder owns the invalidation contract; any scan, marker, lifecycle,
    # completion, extraction, validation, or ambiguous status condition
    # returns no ids here and retains the ordinary full-build path.
    _record_progress_lineage(
        controller, transfer.observations.correlation, "pre_active_delta",
    )
    retired_counter = None
    if not transfer.rows.consumed and transfer.rows.intake.fresh_healthy and \
            update_timing._controller_breadcrumb_effectively_enabled(controller, "model.progress", "debug"):
        with suppress(Exception):
            retired_counter = retiring_counter(model, controller._Controller__model_lock)
    transfer.progress.publish_direct(
        model_builder, transfer.rows.consumed, len(transfer.rows.intake.rows), controller._Controller__malformed_status_only_file_ids,
    )
    direct = transfer.progress.direct
    if transfer.observations.selected:
        with private_observation.observe_phase(transfer.observations.selected, "terminal_overlay_admission"):
            selected_overlay = direct.published.get(transfer.observations.selected)
            private_observation.emit_terminal(transfer.observations.selected, "overlay_admission", {
                "poll": transfer.observations.correlation, "outcome": direct.outcome,
                "selected_accepted": selected_overlay is not None,
                "progress": getattr(selected_overlay, "download_progress", None),
                "transferred_size": getattr(selected_overlay, "transferred_size", None),
            }, deduplicate=True)
    if update_timing._controller_breadcrumb_effectively_enabled(controller, "model.progress", "debug"):
        _record_progress_lineage(
            controller, transfer.observations.correlation, "active_progress_overlay_admission",
            {"overlay_admission": direct.outcome},
        )

    trace_delta = _active_delta_rejection_trace_enabled(controller)
    delta = transfer.progress.reconcile_delta(
        model_builder, scoped_candidate=pair.candidate is not None,
        annotate=annotate_folder_move, trace=trace_delta,
        lineage=partial(_record_progress_lineage, controller, transfer.observations.correlation),
    )
    if delta.selection_rejected:
        selector_details = {}
        if trace_delta:
            with suppress(Exception):
                provenance = _active_delta_status_missing_provenance(
                    controller, source=transfer.rows.intake.source, fresh=transfer.rows.intake.fresh,
                    healthy=transfer.rows.intake.healthy, poll_error=transfer.rows.intake.observation.error,
                    raw_count=len(transfer.rows.intake.rows), filtered_count=len(transfer.rows.filtered),
                    active_scan_root_present=bool(scan_wave.drain.active is not None and scan_wave.drain.active.files),
                    poll_decision=transfer.observations.decision,
                )
                if delta.missing_status is not None:
                    with suppress(Exception):
                        project = _active_delta_status_match_evidence(transfer.rows.intake.rows, transfer.rows.filtered)
                        provenance.update(project(*delta.missing_status))
                selector_details = _active_delta_diagnostics_snapshot(
                    getattr(model_builder, "active_transfer_delta_diagnostics", None),
                    status_missing_provenance=provenance,
                )
        _record_active_delta_rejection_summary(
            controller, model, "active_delta_selector_rejected", selector_details,
        )
        with suppress(Exception):
            if trace.enabled():
                reader = getattr(model_builder, "active_transfer_delta_diagnostics", None)
                controller.events.record(
                    stage="model_delta", message="active_transfer_delta_rejected",
                    details=reader() if callable(reader) else {}, event_type="diagnostic",
                    category="completion.gate", level="info", corr_id="model_update:aggregate",
                    trace_scope="aggregate",
                )
    if delta.file_ids:
        if delta.rejected:
            with suppress(Exception):
                details = _active_delta_diagnostics_snapshot(
                    getattr(model_builder, "active_transfer_delta_diagnostics", None), delta.file_ids,
                ) if trace_delta else {}
                _record_active_delta_rejection_summary(
                    controller, model, "active_delta_authorization_rejected", details, delta.file_ids,
                )
        if diagnostics is not None:
            with suppress(Exception):
                diagnostics.increment("active_transfer_delta_root_visits", len(delta.file_ids))
                if delta.applied:
                    diagnostics.increment("active_transfer_delta_publications")

    build_route = transfer.progress.select_build(
        build_inputs, delta, candidate=pair.candidate is not None, retired=bool(transfer.retired_folders),
        progressive=roots.eligible,
        has_pending=lambda: pending_completions or _pending_queue_attempts(controller),
    )
    return RenderChoice(build_route, delta, roots, pair, retired_counter)
