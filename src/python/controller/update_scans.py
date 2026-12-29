# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Pair the current scanner intake with folder move presentation."""

from __future__ import annotations

import hashlib
from contextlib import suppress
from functools import cache
from typing import Callable, Optional, TYPE_CHECKING

from common.breadcrumb_trace import opaque_trace_correlation, trace_session_digest
from model import Model, ModelFile
from system import SystemFile

from . import private_observation
from .child_finalization import ChildFinalizationCandidate
from .final_folder_presentation import FinalFolderPresentationHolds, final_presentation_sources
from .model_builder import ModelBuilder
from .completion_trace import CompletionTrace
from .pending_folder import MirrorRetirement, active_mirror_decision, credit_retired_children
from .placement_commands import retry_paths_overlap
from .scan.contract import ScannerResult
from .scan.scanner_process import ScannerProcess
from .scan.intake import (
    ScannerDrain, current_pair_scan_cohort, scan_session_token,
)
from .scan.progressive import _ProgressiveScanAccumulator
from .scan.trace_targets import (
    sample_local_roots,
)
from .scan.reconciliation import JointScanReconciler, ReconciliationIntake
from .scan.reconciliation_trace import record_reconciliation
from .scan.settled_publication import ScanPublicationBaseline
from .placement_completion import MoveBinding

from . import update_timing
from .automatic_placement import (
    _copy_publication_source, move_publication_binding,
)
from .progress_observation import (
    _pending_queue_attempts,
)
from .scan_drain import (
    _pop_scan_updates, file_inventory,
)

from dataclasses import dataclass
from .final_folder_presentation import FinalPresentationSources
from .scan.reconciliation import ReconciledScan

if TYPE_CHECKING:
    from .controller import Controller
    from .pending_completion import PendingCompletionSnapshot


@dataclass(frozen=True, slots=True)
class FolderPublication:
    """Keep the current physical move visible until a fresh scan supersedes it."""

    controller: Controller
    model: Model
    holds: FinalFolderPresentationHolds
    binding: Callable[[str, str | None], MoveBinding | None]
    trace: CompletionTrace | None = None

    def local_scans(self) -> Optional[_ProgressiveScanAccumulator]:
        scans = getattr(self.controller, "_Controller__progressive_local_scan_state", None)
        return scans if isinstance(scans, _ProgressiveScanAccumulator) else None

    def moving_child(self, file_id: str, *, include_copy: bool = False) -> str | None:
        """A live copy can show Moving but cannot explain a leaf missing from Stage."""
        row = self.model.published_file(file_id)
        if (row is None or not row.is_dir or row.path_pair_id is None or row.parent is not None
                or not (row.state == ModelFile.State.DOWNLOADING
                        or (row.state == ModelFile.State.DEFAULT and row.final_move_active)
                        or (row.state == ModelFile.State.DOWNLOADED and row.complete_local_coverage))
                or row.explicitly_stopped or not row.remote_present
                or getattr(getattr(self.controller, "_path_pair_refresh", None), "requested", False)):
            return None
        stopped = self.controller._Controller__is_explicitly_stopped
        if stopped(row.name, row.path_pair_id):
            return None
        activity = self.controller.placement_continuity
        if include_copy and (copying := activity.copying_child(row)) is not None:
            return copying
        return activity.native_child(row) or self.holds.moving_child(
            row.path_pair_id, row.name, self.local_scans(), stopped,
        )

    def retain(self, old: ModelFile, candidate: ModelFile,
                              remote: Optional[SystemFile], local: Optional[SystemFile]) -> bool:
        return self.holds.should_keep(
            old, candidate, self.model.published_file(candidate.file_id), remote, local,
            scans=self.local_scans(), current_binding=self.binding,
            explicitly_stopped=self.controller._Controller__is_explicitly_stopped(
                candidate.full_path, candidate.path_pair_id,
            ),
        )

    def publish_child_copies(
            self, rows: tuple[ChildFinalizationCandidate, ...], pending: PendingCompletionSnapshot,
    ) -> None:
        """A child can start after structural publication, with no later scan to refresh its parent."""
        if not pending.by_pair:
            return
        for pair, name in {(row.path_pair_id, row.root_name) for row in rows}:
            key = pending.by_pair.get(pair, {}).get(name)
            if key is None:
                continue
            current = self.model.published_file(key)
            if current is not None and not current.final_move_active and self._preparing_copy(current):
                self.model.publish_child_move(key)

    def _preparing_copy(self, file: ModelFile) -> bool:
        return (not file.current_child_active and not file.is_stoppable
                and self.controller.placement_continuity.preparing_copy(file) is True)

    def retired_children(self, file: ModelFile, *, recovery: bool = False) -> bool:
        if not file.final_move_pending or file.state != ModelFile.State.DOWNLOADED:
            return False
        retired = self.controller._pending_completions.folders.mirror(file.file_id)
        if retired is None:
            return False
        decision = self._retired_children(file, retired)
        with suppress(Exception):
            if self.trace is not None and self.trace.enabled():
                receipt = self.controller._lftp_status.adopted
                self.trace.record(file.file_id, "completion_mirror_children", {
                    "schema": "completion_mirror_children.v1",
                    "decision": decision,
                    "retired_job_correlation": opaque_trace_correlation("{}:{}".format(*retired.identity)),
                    "model_version_before": self.model.version,
                    "scope_version_before": self.model.scope_version(file.path_pair_id),
                    "has_custody": retired.custody is not None,
                    "stage_adopted": retired.stage_adopted,
                    "recovery": recovery,
                }, poll_correlation=receipt.poll if receipt else None)
        return decision in ("credited", "partial_credit")

    def _retired_children(self, file: ModelFile, retired: MirrorRetirement) -> str:
        """A delta can install the new Local tree just before the builder adopts it."""
        key, pair = file.file_id, file.path_pair_id
        controller = self.controller
        pending = controller._pending_completions
        if file.current_child_active or file.is_stoppable:
            return "transfer_active"
        if not file.complete_local_coverage:
            return "incomplete"
        if (pair is None or not pending.contains_scope(file.name, pair)
                or retired.binding != move_publication_binding(controller, key, pair)
                or controller._Controller__is_explicitly_stopped(file.name, pair)):
            return "owner_changed"
        if not controller._completion_custody().census_current():
            return "census_unavailable"
        status = controller._lftp_status
        receipt = status.origin(controller._Controller__progress_publication_epoch)
        if receipt is None or receipt is not status.latest or receipt.unobserved:
            return "census_unbound"
        if any(job.path_pair_id in (None, pair) and retry_paths_overlap(job.name, file.name)
               for job in receipt.statuses):
            return "overlap"
        state = controller.scans.evidence()
        scans, scanner = state.progressive, state.local_scan
        if scans is None or scanner is None or state.builder is None:
            return "local_unavailable"
        if scans.has_root_move_invalidation(pair, file.name):
            return "local_invalidated"
        if scans.failure_pending(pair, file.name):
            return "local_failed"
        source = scans.current_root_scan_source_with_proof(pair, file.name)
        if source is None:
            return "local_proof_missing"
        if source[1] != retired.baseline[0] or source[2] <= retired.baseline[1]:
            return "local_stale"
        if current_pair_scan_cohort(scanner, pair, source[1:]) is None:
            return "local_superseded"
        remote = state.builder.get_remote_source_root(key)
        if not retired.matches_source(remote, state.remote_progressive, controller._Controller__remote_scan_process):
            return "remote_unverified"
        decision = active_mirror_decision(retired.custody, file, remote, state.builder.get_active_source_root(key))
        return credit_retired_children(file, remote, source[0]) if decision == "verified" else decision

    def annotate(self, scans: UpdateScans, file: ModelFile, previous: Optional[ModelFile] = None) -> None:
        file.final_move_active = False
        if (not file.is_dir or file.parent is not None or file.path_pair_id is None
                or not file.remote_present or file.explicitly_stopped or file.final_move_succeeded
                or getattr(getattr(self.controller, "_path_pair_refresh", None), "requested", False)):
            return
        self.retired_children(file)
        moving = (getattr(getattr(self.controller, "placement_continuity", None), "has_active", None) or getattr(self.controller, "_has_active_root_copy", None))
        if callable(moving):
            file.final_move_active = moving(
                file, move_publication_binding(self.controller, file.file_id, file.path_pair_id),
                _copy_publication_source(file),
            ) is True
        if (file.final_move_active or previous is None or previous.file_id != file.file_id
                or file.state not in (ModelFile.State.DEFAULT, ModelFile.State.DOWNLOADING)
                or file.complete_local_coverage or not file.local_size
                or _copy_publication_source(previous) != _copy_publication_source(file)):
            return
        pending = self.controller._pending_completions
        if (not pending.contains_entry((file.name, file.path_pair_id, file.path_pair_name))
                or self.controller._Controller__is_explicitly_stopped(file.full_path, file.path_pair_id)):
            return
        if ((scans.drain.remote is not None and not scans.intake.progressive)
                or (file.path_pair_id, file.name) in scans.result.remote_touched):
            # A rescan invalidates historical presentation evidence. The live
            # copy checks its own source object and lifecycle before reporting.
            file.final_move_active = self._preparing_copy(file)
            return
        if previous.final_move_active and pending.folders.retains_move(
                previous, file, anchored=self.controller.placement_continuity.anchored_child(file) is True,
        ) is True:
            file.final_move_active = True
            return
        settling = (getattr(getattr(self.controller, "placement_continuity", None), "child_active", None)
                    or getattr(self.controller, "_has_current_native_child_settlement", None))
        if callable(settling):
            # Only a current worker or a bound journal can own this phase.
            file.final_move_active = settling(file) is True
        if not file.final_move_active:
            file.final_move_active = self.holds.keep_moving(
                file.path_pair_id, file.name, self.local_scans(), self.controller._Controller__is_explicitly_stopped,
            )


@dataclass(frozen=True, slots=True)
class UpdateScans:
    """One reconciliation result and the exact sources from which it was built."""

    before: ScanPublicationBaseline
    drain: ScannerDrain
    intake: ReconciliationIntake
    result: ReconciledScan
    reconciler: JointScanReconciler | None
    authoritative: bool
    presentations: FinalPresentationSources | None
    render_pair: Callable | None
    replace_pair: Callable | None
    sample_roots: Callable[[], tuple[tuple[str, str | None], ...]]

    @property
    def local_snapshot(self):
        side = self.result.local
        return side.snapshot if side is not None else None

    @property
    def local_authority(self):
        side = self.result.local
        return side.authority if side is not None else None

    @property
    def local_incomplete(self):
        side = self.result.local
        return side.incomplete if side is not None else None

    @property
    def local_completed(self):
        side = self.result.local
        return side.completed if side is not None else None

    @property
    def remote_snapshot(self):
        side = self.result.remote
        return side.snapshot if side is not None else None

    @property
    def remote_incomplete(self):
        return self.result.remote_incomplete


def reconcile_scans(
        controller: Controller, model_builder: ModelBuilder, folders: FolderPublication,
        baseline: ScanPublicationBaseline,
) -> UpdateScans:
    final_sources = final_presentation_sources(controller)
    if final_sources is not None:
        final_sources.synchronize()

    def sources_drained(remote: Optional[ScannerResult], local: Optional[ScannerResult]) -> None:
        if folders.holds and folders.holds.retire(
            folders.local_scans(), folders.binding,
        ):
            # Fresh Local can match the pre-move partial scan.
            model_builder.request_rebuild()
        private_observation.record_scan(remote, "remote")
        private_observation.record_scan(local)

    inventory = file_inventory(controller)

    def drain_active() -> ScannerResult | None:
        process: ScannerProcess = getattr(controller, "_Controller__active_scan_process")
        return inventory.active_result(process.pop_latest_result(), scan_session_token(process))

    drained = ScannerDrain.take(
        lambda side: _pop_scan_updates(controller, side, getattr(controller, f"_Controller__{side}_scan_process")),
        drain_active, sources_drained=sources_drained,
    )
    latest_remote_scan, latest_local_scan, latest_active_scan = drained.remote, drained.local, drained.active
    try:
        selected = private_observation.terminal_target()
    except Exception:
        selected = None
    if selected is not None and latest_active_scan is not None:
        with private_observation.observe_phase(selected[0], "terminal_active_sidecar"):
            sidecar = getattr(latest_active_scan, "diagnostic_sidecar", None)
            expected = hashlib.sha256(selected[0].encode("utf-8")).hexdigest()
            if isinstance(sidecar, dict) and sidecar.get("selector_digest") == expected:
                sidecar = {key: value for key, value in sidecar.items() if key != "selector_digest"}
            else:
                sidecar = {"state": "omitted_or_selector_changed"}
            private_observation.emit_terminal(selected[0], "active_sidecar", {
                "scan_session": trace_session_digest(getattr(latest_active_scan, "session_token", None)),
                "generation": getattr(latest_active_scan, "generation", None),
                "failed": bool(getattr(latest_active_scan, "failed", False)),
                "observation": sidecar,
            }, deduplicate=True)
    session_replaced = bool(getattr(controller, "_Controller__progressive_scan_session_changed", False))
    prior_reconciler = getattr(controller, "_Controller__progressive_joint_reconciler", None)
    scan_intake = ReconciliationIntake.observe(
        drained, getattr(controller, "_Controller__progressive_local_scan_state", None),
        getattr(controller, "_Controller__progressive_remote_scan_state", None),
        prior_reconciler=prior_reconciler,
        progressive=bool(getattr(controller, "_Controller__progressive_joint_mode", False)),
        authoritative=bool(getattr(controller, "_Controller__progressive_joint_authoritative", False)),
        first_published=bool(getattr(controller, "_Controller__progressive_joint_first_publication", False)),
        session_replaced=session_replaced,
    )
    progressive_mode, progressive_scan_event_arrived = scan_intake.progressive, drained.source_arrived
    if progressive_mode:
        controller._Controller__progressive_joint_mode = True
        if scan_intake.reconciler is not prior_reconciler:
            controller._Controller__progressive_joint_reconciler = scan_intake.reconciler
    if session_replaced:
        controller._Controller__progressive_joint_authoritative = scan_intake.authoritative
        controller._Controller__progressive_joint_first_publication = scan_intake.first_published
        controller._active_demand.await_status()
    joint_reconciler = scan_intake.reconciler if progressive_mode else prior_reconciler
    local_scan_input = scan_intake.local
    if progressive_mode and progressive_scan_event_arrived:
        revoke_saved_progress = getattr(controller, "_revoke_changed_saved_folder_queue_progress", None)
        if callable(revoke_saved_progress) and (_pending_queue_attempts(controller) or (
                isinstance(model_builder, ModelBuilder) and model_builder.has_startup_folder_final_progress())):
            for keys in scan_intake.changed_source_keys():
                revoke_saved_progress(keys)

    @cache
    def current_local_scan_root_targets() -> tuple[tuple[str, Optional[str]], ...]:
        try:
            if update_timing._controller_breadcrumb_effectively_enabled(controller, "scan.authority", "info"):
                return sample_local_roots(
                    local_scan_input, progressive_mode, getattr(controller, "_Controller__deferred_queue_intents", None),
                )
        except Exception:
            # A failed sample must not interrupt publication or consume a Queue intent.
            pass
        return ()

    replace_pair_sources = None
    render_pair_sources = None
    if progressive_mode and callable(getattr(type(model_builder), "replace_completed_pair_sources_for_full_rebuild", None)):
        replace_pair_sources = getattr(model_builder, "replace_completed_pair_sources_for_full_rebuild", None)
        # A scoped result needs a scope-preserving source fallback if rendering declines it.
        if callable(replace_pair_sources) and callable(getattr(type(model_builder), "build_authoritative_pair_roots", None)):
            render_pair_sources = getattr(model_builder, "build_authoritative_pair_roots", None)
    scan = scan_intake.reconcile(
        set(getattr(controller, "_Controller__path_pairs_by_id", {})),
        lambda: controller._transfer_settings.exclude_patterns,
        pair_delta=callable(render_pair_sources),
    )
    scan_plan = scan.plan
    joint_local_files, joint_remote_files, joint_unknown_local_ids = scan.local_files, scan.remote_files, scan.unknown
    remote_side = scan.remote
    lifecycle_remote_incomplete = remote_side.incomplete if remote_side is not None else None
    if progressive_mode:
        record_reconciliation(
            getattr(getattr(controller, "_Controller__context", None), "breadcrumb_trace", None),
            scan, latest_local_scan, latest_remote_scan,
            controller._pending_completions.snapshot().entries,
            controller._final_moves.published,
            controller._final_moves.awaiting_scan,
        )
    selected = None
    try:
        selected = private_observation.terminal_target()
        if selected is not None and progressive_scan_event_arrived:
            private_observation.emit_terminal(selected[0], "reconciliation", {
                "progressive": progressive_mode, "joint_final": scan_plan.final,
                "publication_required": scan_plan.required,
                "publication_allowed": scan_plan.allowed,
                "local_pair_unknown": selected[1] in joint_unknown_local_ids,
                "local_tree": private_observation.tree_snapshot(joint_local_files, selected[1], selected[2],
                                                                  pair_unknown=selected[1] in joint_unknown_local_ids),
                "remote_tree": private_observation.tree_snapshot(joint_remote_files, selected[1], selected[2],
                    pair_unknown=not isinstance(lifecycle_remote_incomplete, (set, frozenset)) or
                    selected[1] in lifecycle_remote_incomplete),
            })
    except Exception:
        if selected is not None:
            private_observation.incomplete(selected[0], "terminal_reconciliation")
    # Report the effective authority for this tick.  A final progressive
    # result becomes authoritative immediately after this publication
    # bracket, so expose that outcome in the breadcrumb without retaining
    # any file identity or path data.
    joint_authoritative_for_breadcrumb = (
        bool(getattr(controller, "_Controller__progressive_joint_authoritative", False))
        or (progressive_mode and scan_plan.final)
    )
    return UpdateScans(
        baseline, drained, scan_intake, scan, joint_reconciler, joint_authoritative_for_breadcrumb,
        final_sources, render_pair_sources, replace_pair_sources, current_local_scan_root_targets,
    )
