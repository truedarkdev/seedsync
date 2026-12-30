# Copyright 2017, Inderpreet Singh, All rights reserved.

import os
import logging
from datetime import datetime, timezone
from copy import copy, deepcopy
from dataclasses import replace
from functools import cache
from typing import AbstractSet, Callable, Dict, Iterable, List, Mapping, Optional, Set, Tuple
import json
import time
from itertools import islice

# my libs
from system import SystemFile
from model.transfer import FILE_KINDS, TransferKind, TransferStatus
from model import ActiveProgressOverlay, ModelFile, Model, ModelError
from common.breadcrumb_trace import model_trace_enabled as _breadcrumb_effectively_enabled
from common.breadcrumb_trace import BreadcrumbTraceEmitter, opaque_trace_correlation
from common.root_progress_trace import RootProgressTrace
from common.performance_diagnostics import (
    begin_optional_duration,
    finish_optional_duration,
    DURATION_MODEL_BUILDER_SET_ACTIVE_FILES,
    DURATION_MODEL_BUILDER_SET_LFTP_STATUSES,
    DURATION_MODEL_BUILDER_SET_LOCAL_FILES,
    DURATION_MODEL_BUILDER_SET_REMOTE_FILES,
    DURATION_MODEL_BUILDER_SET_STOPPED_FILES,
    MODEL_BUILDER_INVALIDATION_ACTIVE_FILES,
    MODEL_BUILDER_INVALIDATION_CONFIRMED_LOCAL_DELETIONS,
    MODEL_BUILDER_INVALIDATION_CLEAR,
    MODEL_BUILDER_INVALIDATION_DOWNLOADED_FILES,
    MODEL_BUILDER_INVALIDATION_DOWNLOADED_TIMESTAMPS,
    MODEL_BUILDER_INVALIDATION_EXPLICIT,
    MODEL_BUILDER_INVALIDATION_EXTRACTED_FILES,
    MODEL_BUILDER_INVALIDATION_EXTRACT_STATUSES,
    MODEL_BUILDER_INVALIDATION_FINAL_MOVE_SUCCEEDED_FILES,
    MODEL_BUILDER_INVALIDATION_LFTP_STATUSES,
    MODEL_BUILDER_INVALIDATION_LOCAL_FILES,
    MODEL_BUILDER_INVALIDATION_LOCAL_ROOT_PATHS,
    MODEL_BUILDER_INVALIDATION_MOVE_FAILED_FILES,
    MODEL_BUILDER_INVALIDATION_REMOTE_FILES,
    MODEL_BUILDER_INVALIDATION_STOPPED_FILES,
    MODEL_BUILDER_INVALIDATION_UNKNOWN_LOCAL_PAIRS,
    MODEL_BUILDER_INVALIDATION_VALIDATION_STATUSES,
)
from .active_scan_sources import ActiveScanSources, collect_active_file_ids
from .archive_trace import ArchiveTrace
from .child_renderer import ChildArbitration, ChildMarkers, ChildRenderer, ChildTransfers
from .local_folder_rows import LocalFolderRows
from . import render_costs
from .effective_local_source import (
    effective_local_covers_completion, has_staging_collision_descendant,
)
from .extract import ExtractStatus
from .queue_staging import QueueStagingLeaf
from .placement_completion import PreMoveStage
from .staging_leaf_proof import (
    finalizable_staging_paths, has_staging_ambiguity_descendant,
    queue_staging_leaves, remote_resume_identity, resolve_scan_path,
    staging_collision_child, staging_collision_paths, staging_leaf_reason, verified_complete_transfer_tree,
    verified_final_folder, verified_staging_collision_identity,
)
from .final_leaf_inventory import (
    FinalLeafInventory, QueueExclusionObservations,
    matches_portable_final_identity,
)
from .input_arbitration_witness import (
    InputArbitrationWitness, InputWitnessSources, InputWitnessTelemetry,
)
from .lifecycle_publication_trace import LifecyclePublicationTrace
from .lftp_status_intake import PendingMeasurement
from .live_progress_projection import LiveProgressSources, known_roots
from .local_library_inventory import LocalInventory, LocalLibraryInventory
from .local_render_sources import (
    LocalRenderSources, StagePlacementProof, _LocalScanAuthority, _LocalScanScope,
    normalize_scan_authority, selected_local_source_current,
)
from .local_scan_sources import LocalRootProof, LocalScanSources, LocalScanToken, SourceBuckets
from .local_source_trace import record_adoption
from .mirror_final_credit import MirrorFinalCredit
from .mirror_refresh import MirrorRefresh
from .model_render_trace import ModelRenderTrace
from .model_row_projection import (
    _RenderedTransfer, completion_file_path, fill_model_file, staged_remote_leaf_bytes,
)
from .ownership_census import OwnershipRoot, snapshot_container
from .pending_completion_floor import completion_job_identity
from .pget_display_progress import Floor, PgetDisplayProgress
from .recent_transfer_evidence import (
    RecentTransferEvidence, RecentTransferReuse, find_snapshot, snapshot_root_aliases,
)
from .render_arbitration_trace import ArbitrationDecision, rendered_row_details
from .render_invalidations import RenderInvalidations
from .render_inputs import _ActiveTransferRootBuild, _AuthoritativePairBuild, _terminalizable_collision_ids, snapshot_render_sources
from .rendered_lifecycle import FileLifecycleRows
from .retained_transfer_progress import (
    _RecentLiveTransferSnapshot, _TransferState, LiveTransferObservation, SourceVersion, completed_snapshot_handoffs,
    snapshot_matches_job,
)
from .root_decision_trace import ROOT_DEFAULT_CATEGORY, TRACE_SIGNATURE_LIMIT, RootDecisionTrace
from .root_render_plan import RootRenderInput, RootRenderPlan
from .root_renderer import RootLocalFacts, RootRenderer, RootRenderResult
from .root_visibility import RenderedRoot, RenderedRoots, RootVisibility, visible_roots
from .root_transfer_selection import (
    RootTransferAdmission, RootTransferSelection, admit_root_transfer, counterless_transfer, observed_stop,
    queued_transfer, running_transfer, status_without_observation, stopped_without_status, transfer_without_status,
)
from .scan.scanner_process import _record_root_shape_breadcrumb
from .split_root_progress import project_transfer, transfer_with_root_bytes
from .startup_folder_progress import StartupFolderProgresses
from .startup_resume import SavedFolderQueueStatus
from .transfer_retention import (
    SourceChanges, TransferRetention, local_transfer_snapshot_is_caught_up, read_transfer_state, stopped_stage_transfer,
)
from .validate import ValidateStatus


class ModelBuilder:
    """Combine active, Local, Remote and transfer sources into a model."""

    # Bound diagnostic dedupe independently and evict oldest signatures first.
    # A production-shaped model can legitimately emit several lifecycle
    # stages for each retained subject. Keep enough signatures for the whole
    # bounded breadcrumb window so stable subjects do not churn the cache and
    # evict the rare transition being diagnosed.
    __STOP_RESUME_TRACE_SIGNATURE_CACHE_SIZE = TRACE_SIGNATURE_LIMIT

    __QUEUE_EXCLUSION_TRACE_SCHEMA = "fractional_mtime_redownload.queue_exclusion.v2"

    def __init__(self, *, publish_rendered_roots: bool = True):
        self.logger = logging.getLogger("ModelBuilder")
        self.between_roots: Callable[[], None] | None = None
        # Controller renders are private candidates for its separate live Model.
        self.__publish_rendered_roots = publish_rendered_roots
        self.__local_folders = LocalFolderRows() if not publish_rendered_roots else None
        self.__archive_trace = ArchiveTrace(self.logger, "model_builder")
        # Scan authority is partitioned by path pair.  The previous flat maps
        # made an authoritative final scan of one pair walk every unrelated
        # pair merely to discover removals.  These are the only local/remote
        # source maps; full reconciliation deliberately flattens them at its
        # existing global-build boundary.
        self.__local_sources = LocalScanSources()
        # Verified current-process final publications, used only for rendering
        # while local scan authority catches up; never used by move proofs.
        self.__transient_final_sources: dict[str, SystemFile] = {}
        self.__pre_move_stages: dict[str, PreMoveStage] = {}
        self.__child_handoffs: dict[str, str] = {}
        self.__mirror_refresh = MirrorRefresh()
        # This is derived while authoritative local source trees are replaced.
        # It deliberately never participates in model rendering or tree
        # traversal on the web-summary path.
        self.__local_inventory = LocalLibraryInventory()
        self.__active_sources = ActiveScanSources()
        self.__remote_files_by_pair: dict[Optional[str], dict[str, SystemFile]] = {}
        self.__lftp_statuses: dict[str, TransferStatus] = {}
        # Raw duplicate rows are retained only as an ambiguity marker.  The
        # canonical status map deliberately excludes them, and any live
        # snapshot for that root is retired at the same boundary.
        self.__ambiguous_lftp_status_file_ids: set[str] = set()
        self.__transfer_retention = TransferRetention()
        # Restart handoff only: these are display floors persisted by the
        # controller, never lifecycle/completion evidence.
        self.__startup_progress = StartupFolderProgresses()
        self.__pget_display = PgetDisplayProgress()
        # One builder-owned revision identifies all roots rendered from the
        # current persisted timestamp overlay.
        self.__lifecycle = FileLifecycleRows()
        self.__downloaded_timestamp_overlay_generation = 0
        self.__mirror_final_credit = MirrorFinalCredit()
        self.__stage_placement = StagePlacementProof()
        # This is only the input key for the cached render; proof eligibility
        # is rechecked against the current proof map and exact source each use.
        self.__cached_model_local_scan_authority: Optional[_LocalScanAuthority] = None
        self.__rendered_unknown_pairs: frozenset[Optional[str]] = frozenset()
        self.__local_staging_paths: dict[Optional[str], str] = {}
        self.__cached_model: Optional[Model] = None
        # A cache miss by itself does not say whether rebuilding one root is
        # sound.  Keep the input categories that caused it until an
        # authoritative full build (or a proven active-transfer delta) has
        # been applied.  This deliberately fails closed: a new setter must be
        # explicitly classified before it can participate in a partial build.
        self.__invalidations = RenderInvalidations()
        self.__repaint_scan_token: int | None = None
        self.__current_child_ownership: set[str] = set()
        self.__current_child_directories: set[str] = set()
        # A same-tick active scan may advance only the root byte counter while
        # LFTP remains the authoritative running counter.  Keep that narrow
        # classification separate from a normal active-scan invalidation.
        # Diagnostic-only reason why an active scan could not share the old
        # strict same-tick projection.  This is an identity-free enum; it
        # must never grant authority or affect invalidation consumption.
        self.__visibility = RootVisibility()
        self.__cached_staging_collision_coverage: dict[str, bool] = {}
        self.__render_trace = ModelRenderTrace(self.logger)
        self.__performance_diagnostics: object | None = None

    def set_base_logger(self, base_logger: logging.Logger) -> None:
        self.logger = base_logger.getChild("ModelBuilder")
        self.__archive_trace.logger = self.logger.getChild("TargetArchiveTrace")
        self.__render_trace.logger = self.logger

    def set_performance_diagnostics(self, diagnostics: object | None) -> None:
        """Attach the shared fixed-counter diagnostics collector."""
        self.__performance_diagnostics = diagnostics

    def __record_cache_invalidation(self, counter: str) -> None:
        diagnostics = self.__performance_diagnostics
        if diagnostics is None:
            return
        try:
            diagnostics.increment(counter)
        except Exception:
            pass

    def __reject_pair_safety(self, counter: str) -> bool:
        """Record one fixed fail-closed pair-delta category and reject it."""
        self.__record_cache_invalidation(counter)
        return False

    @staticmethod
    def __file_id_path_pair_id(file_id: str) -> Optional[str]:
        """Recover the canonical root's pair without inspecting other roots."""
        try:
            value = json.loads(file_id)
        except (TypeError, ValueError):
            return None
        return value[0] if isinstance(value, list) and len(value) == 2 and \
            isinstance(value[0], str) and isinstance(value[1], str) else None

    @staticmethod
    def __bucket_files(files: Iterable[SystemFile]) -> dict[Optional[str], dict[str, SystemFile]]:
        buckets: dict[Optional[str], dict[str, SystemFile]] = {}
        for file in files:
            pair_id = file.path_pair_id
            bucket = buckets.setdefault(pair_id, {})
            root_id = ModelBuilder.__root_file_id(file.name, pair_id)
            if root_id in bucket:
                # The display still has one root per ID. An input that
                # collapsed two scan entries cannot prove a native path.
                file = file.copy()
                file.name_lossy = True
            bucket[root_id] = file
        return buckets

    @staticmethod
    def __flatten_buckets(
            buckets: dict[Optional[str], dict[str, SystemFile]],
    ) -> dict[str, SystemFile]:
        return {
            file_id: file
            for files in buckets.values()
            for file_id, file in files.items()
        }

    @property
    def __local_files_by_pair(self) -> SourceBuckets:
        return self.__local_sources.buckets

    def __local_file(self, file_id: str) -> Optional[SystemFile]:
        return self.__local_sources.get(self.__file_id_path_pair_id(file_id), file_id)

    def __local_root_proof(self, file_id: str) -> LocalRootProof | None:
        return self.__local_sources.proof(self.__file_id_path_pair_id(file_id), file_id)

    def __remote_file(self, file_id: str) -> Optional[SystemFile]:
        return self.__remote_files_by_pair.get(self.__file_id_path_pair_id(file_id), {}).get(file_id)

    def get_remote_source_root(self, file_id: str) -> Optional[SystemFile]:
        """Return the scanner's exact root, without a model or progress overlay."""
        return self.__remote_file(file_id)

    def get_local_source_root(self, file_id: str) -> Optional[SystemFile]:
        """Return the admitted Local root without substituting Active or Final presentation."""
        return self.__local_file(file_id)

    def get_lftp_status(self, file_id: str) -> Optional[TransferStatus]:
        """Return the Builder's exact consumed status row for this file ID."""
        return self.__lftp_statuses.get(file_id)

    def retained_path_pair_sources(self, pair: str, root_id: str) -> dict[str, Optional[SystemFile]]:
        """Look up one exact root on each retained side; an unavailable side has no key."""
        return {side: buckets[pair].get(root_id) for side, buckets in
                (("local", self.__local_files_by_pair), ("remote", self.__remote_files_by_pair)) if pair in buckets}

    def has_verified_final_folder_identity(self, file_id: str) -> bool:
        """Prove all remote leaves are in Final using the authoritative local scan."""
        return verified_final_folder(self.__remote_file(file_id), self.__local_file(file_id))

    def get_remote_resume_source_identity(
            self, full_path: str, path_pair_id: Optional[str],
    ) -> tuple[int, int] | None:
        """Return the portable remote identity that can authorize file resume.

        The raw scanner epoch is intentionally used instead of ModelFile's
        display datetime.  LFTP preserves source mtimes at whole-second
        precision, so a finer value would reject legitimate continuations
        while a missing raw value must fail closed.
        """
        if not isinstance(full_path, str):
            return None
        sources = self.__remote_files_by_pair.get(path_pair_id, {})
        root = sources.get(ModelFile.build_file_id(full_path, path_pair_id))
        if root is not None:
            return remote_resume_identity(root, ())
        root_name, *relative_parts = full_path.split("/")
        if not relative_parts:
            return None
        return remote_resume_identity(
            sources.get(ModelFile.build_file_id(root_name, path_pair_id)), tuple(relative_parts),
        )

    def __local_files(self) -> dict[str, SystemFile]:
        """Flatten only callers that already need global authority."""
        return self.__flatten_buckets(self.__local_files_by_pair)

    def __remote_files(self) -> dict[str, SystemFile]:
        """Flatten only callers that already need global authority."""
        return self.__flatten_buckets(self.__remote_files_by_pair)

    def local_source_roots_snapshot(self) -> tuple[SystemFile, ...]:
        """Return an on-demand ownership-census snapshot of local roots."""
        return tuple(
            file for files in self.__local_files_by_pair.values() for file in files.values()
        )

    def local_source_root_sample(self, limit: int) -> tuple[SystemFile, ...]:
        """Return at most ``limit + 1`` roots for bounded diagnostics only."""
        if type(limit) is not int or limit < 1:
            return ()
        roots: list[SystemFile] = []
        for files in self.__local_files_by_pair.values():
            for file in files.values():
                roots.append(file)
                if len(roots) > limit:
                    return tuple(roots)
        return tuple(roots)

    def local_library_inventory_snapshot(self) -> tuple[int, dict[Optional[str], LocalInventory]]:
        return self.__local_inventory.snapshot

    def local_library_inventory_revision(self) -> int:
        return self.__local_inventory.revision

    def begin_local_inventory_runtime_generation(self, enabled_path_pair_ids: Set[Optional[str]]) -> None:
        self.__local_inventory.begin_generation(enabled_path_pair_ids)

    def observe_local_scan_result(
            self, scanned_path_pair_ids: Set[Optional[str]], completed_path_pair_ids: Set[Optional[str]],
            unknown_path_pair_ids: Set[Optional[str]], failed: bool,
            enabled_path_pair_ids: Optional[Set[Optional[str]]] = None,
            recoverable_failure_path_pair_ids: Optional[Set[Optional[str]]] = None,
            terminal_failure_path_pair_ids: Optional[Set[Optional[str]]] = None,
            local_access_denied_pairs: Optional[Set[Optional[str]]] = None,
    ) -> None:
        self.__local_inventory.observe(
            scanned_path_pair_ids, completed_path_pair_ids, unknown_path_pair_ids, failed,
            recoverable_failure_path_pair_ids or set(), terminal_failure_path_pair_ids,
            local_access_denied_pairs or set(),
        )

    def record_local_inventory_completion(self, path_pair_ids: Set[Optional[str]]) -> None:
        self.__local_inventory.complete(path_pair_ids, self.__local_files_by_pair)

    def defer_local_inventory_denial(self, pair: str | None) -> None:
        self.__local_inventory.defer_denial(pair)

    def finish_local_inventory_denials(self) -> None:
        self.__local_inventory.finish_denials()

    def settle_local_inventory(self, pair: str | None, totals: tuple[int, int] | None) -> None:
        self.__local_inventory.settle_readable(pair, totals)

    def __record_local_inventory_after_pair_source_commit(
            self, path_pair_id: Optional[str], local_sources_changed: bool,
    ) -> None:
        inventory = self.__local_inventory.get(path_pair_id)
        if local_sources_changed or inventory is None or inventory.state != "up_to_date":
            self.record_local_inventory_completion({path_pair_id})

    def remote_source_roots_snapshot(
            self, pair_ids: Optional[AbstractSet[Optional[str]]] = None,
    ) -> tuple[SystemFile, ...]:
        """Return the retained remote roots for the requested recovery scopes."""
        return tuple(
            file for pair_id, files in self.__remote_files_by_pair.items()
            if pair_ids is None or pair_id in pair_ids
            for file in files.values()
        )

    def __invalidate_cache(
            self, counter: str, touched_lftp_root_file_ids: Optional[Set[str]] = None,
            touched_active_root_file_ids: Optional[Set[str]] = None, affected_file_ids: Optional[Set[str]] = None,
    ) -> int:
        self.__cached_model = None
        token = self.__invalidations.add(counter, touched_lftp_root_file_ids, touched_active_root_file_ids, affected_file_ids)
        self.__record_cache_invalidation(counter)
        return token

    def __has_scan_source(self, file_id: str) -> bool:
        return self.__local_file(file_id) is not None or self.__remote_file(file_id) is not None

    def __refresh_source_name_counts(self) -> None:
        self.__visibility.refresh_sources(self.__local_files(), self.__remote_files(), self.__lftp_statuses,
                                          self.__active_sources.roots, self.__has_scan_source)

    def __refresh_local_root_name_counts(self) -> None:
        self.__visibility.refresh_local(self.__local_files_by_pair)
        self.__mirror_final_credit.forget_missing(self.__local_file, self.__remote_file)

    def __update_status_only_name_count(self, file_id: str) -> None:
        status = self.__lftp_statuses.get(file_id)
        name = status.name if status is not None and not self.__has_scan_source(file_id) else None
        self.__visibility.status_without_source(file_id, name)

    def __update_active_only_name_count(self, file_id: str) -> None:
        active = self.__active_sources.roots.get(file_id)
        name = active.name if active is not None and not self.__has_scan_source(file_id) else None
        self.__visibility.active_without_source(file_id, name)

    def __pair_delta_is_globally_safe(
            self, pair: str | None, local_files: dict[str, SystemFile], remote_files: dict[str, SystemFile],
            unknown_local_path_pair_ids: set[str | None],
    ) -> bool:
        refusal = self.__visibility.pair_refusal(
            pair, local_files, remote_files, unknown_local_path_pair_ids,
            previous_local=self.__local_files_by_pair.get(pair, {}), previous_remote=self.__remote_files_by_pair.get(pair, {}),
            unknown_before=self.__lifecycle.unknown_pairs, extracted=self.__lifecycle.extracted,
            statuses=self.__lftp_statuses, active=self.__active_sources.roots, reasons=self.__invalidations.reasons,
            touched=self.__invalidations.status_touched | self.__invalidations.active_touched,
        )
        return refusal is None or self.__reject_pair_safety(refusal)

    def __active_transfer_delta_global_state_is_safe(self, root_file_ids: Set[str]) -> bool:
        return self.__visibility.active_delta_safe(root_file_ids,
                                                   lambda file_id: self.__remote_file(file_id) or self.__local_file(file_id),
                                                   self.__lifecycle.extracted)

    @staticmethod
    def __build_dummy_model_logger() -> logging.Logger:
        logger = logging.Logger("dummy.Model")
        logger.addHandler(logging.NullHandler())
        logger.propagate = False
        return logger

    def __lifecycle_local_flow_details(self, file_id: str, **facts: object) -> dict[str, object]:
        return LifecyclePublicationTrace(self.__render_trace).local_flow_details(file_id, self.__local_file, **facts)

    def record_lifecycle_candidate_publication(self, candidate: Model, build_kind: str, **facts: object) -> set[str]:
        return LifecyclePublicationTrace(self.__render_trace).candidate(
            candidate, build_kind, source_lookup=self.__local_file,
            downloaded=self.__lifecycle.downloaded, finalized=self.__lifecycle.finalized, **facts,
        )

    def record_lifecycle_live_publication(
            self, candidate: Model, live: Model, subject_ids: set[str], build_kind: str, adoption_kind: str,
            **facts: object,
    ) -> None:
        LifecyclePublicationTrace(self.__render_trace).live_publication(
            candidate, live, subject_ids, build_kind, adoption_kind, source_lookup=self.__local_file, **facts,
        )

    def record_lifecycle_completion_arbitration(
            self, file_id: str, completion_outcome: str, current_process_final_publication: bool,
    ) -> None:
        LifecyclePublicationTrace(self.__render_trace).completed(
            file_id, completion_outcome, current_process_final_publication,
            downloaded=self.__lifecycle.downloaded, finalized=self.__lifecycle.finalized,
            cached_model=self.__cached_model, statuses=self.__lftp_statuses, retention=self.__transfer_retention,
            local_lookup=self.__local_file, remote_lookup=self.__remote_file,
        )

    def set_stop_resume_trace_breadcrumb(self, emitter: Optional[BreadcrumbTraceEmitter]) -> None:
        self.__render_trace.set_emitter(emitter)

    def set_stop_resume_trace_cycle_context(self, context: Optional[dict[str, object]]) -> None:
        self.__render_trace.set_cycle_context(context)

    def begin_stop_resume_trace_cycle(self, cycle_id: int) -> None:
        self.__render_trace.begin_cycle(cycle_id)

    def is_stop_resume_trace_enabled(self) -> bool:
        """Expose the current fail-closed diagnostic gate to stream emitters."""
        return self.__render_trace.lifecycle_enabled()

    def stop_resume_trace_metadata_for_file(self, model_file: Optional[ModelFile]) -> Optional[dict[str, object]]:
        """Return metadata for active/recent transfer SSE correlation."""
        if model_file is None or not self.__render_trace.lifecycle_enabled("model.lifecycle", "info") or \
                not self.__is_relevant_trace_file(model_file):
            return None
        cycle = self.__render_trace.cycle_id
        if cycle is None:
            return None
        return {
            "cycle": cycle,
            "corr_id": "stop-resume:{}:{}".format(model_file.file_id, cycle),
            "file_id": model_file.file_id,
            "context": dict(self.__render_trace.context),
            "backend_timestamp_ms": int(time.time_ns() / 1_000_000),
        }

    def __is_relevant_trace_file(
            self, model_file: ModelFile, is_stopped: Optional[bool] = None, *, file_id: Optional[str] = None,
    ) -> bool:
        """Keep tracing focused on transfer state, not every scanned file."""
        if file_id is None:
            file_id = model_file.file_id
        if file_id in self.__transfer_retention.recent or file_id in self.__transfer_retention.stopped:
            return True
        # A live LFTP root can reconcile to a terminal model state before its
        # transfer snapshot is evicted.  Keep that canonical status membership
        # traceable without treating every active-scan child as a transfer.
        if file_id in self.__lftp_statuses:
            return True
        if is_stopped is None:
            is_stopped = self.__is_stopped_file(file_id)
        if is_stopped:
            return True
        return model_file.state in (ModelFile.State.QUEUED, ModelFile.State.DOWNLOADING)

    def finish_stop_resume_trace_cycle(self, model: Model, build_triggered: bool) -> None:
        if not self.__render_trace.lifecycle_enabled() or build_triggered:
            return
        # Every relevant trace subject is already owned by one of these
        # runtime sets. Walking the complete model here made a no-rebuild
        # breadcrumb cycle O(all scanned roots) even when no transfer existed.
        candidate_file_ids = set(self.__transfer_retention.recent)
        candidate_file_ids.update(self.__transfer_retention.stopped)
        candidate_file_ids.update(self.__lftp_statuses)
        candidate_file_ids.update(self.__lifecycle.stopped)
        candidate_file_ids.update(self.__active_sources.file_ids)
        for file_id in candidate_file_ids:
            try:
                model_file = model.get_file(file_id)
            except ModelError:
                continue
            if not self.__is_relevant_trace_file(model_file):
                continue
            self.__render_trace.cycle_event("no_rebuild", {
                "model_source": "cached",
                "file_id": model_file.file_id,
                "final_model": rendered_row_details(model_file),
                "update_context": dict(self.__render_trace.context),
            })

    @staticmethod
    def __root_file_id(name: str, path_pair_id: Optional[str]) -> str:
        return ModelFile.build_file_id(name, path_pair_id)

    def set_current_child_ownership(self, file_ids: set[str]) -> None:
        """Publish only changed ancestor membership as presentation evidence."""
        self.__current_child_ownership = set(file_ids)
        directories: set[str] = set()
        for file_id in file_ids:
            status = self.__lftp_statuses.get(file_id)
            if status is None or status.state != TransferStatus.State.RUNNING or \
                    status.type not in FILE_KINDS or \
                    "\\" in status.name:
                continue
            parts = status.name.split("/")
            if len(parts) < 2 or any(part in ("", ".", "..") for part in parts):
                continue
            root_id = ModelFile.build_file_id(parts[0], status.path_pair_id)
            source = self.__remote_file(root_id)
            if source is None or not source.is_dir:
                continue
            ancestors = [root_id]
            path = parts[0]
            for part in parts[1:]:
                matches = [child for child in source.iter_children() if child.name == part] if source.is_dir else []
                if len(matches) != 1:
                    break
                source = matches[0]
                path += "/" + part
                if source.is_dir:
                    ancestors.append(ModelFile.build_file_id(path, status.path_pair_id))
            else:
                if source.is_dir or self.__is_stopped_file(file_id, status=status) or \
                        any(self.__is_stopped_file(item) for item in ancestors):
                    continue
                directories.update(ancestors)
        if directories != self.__current_child_directories:
            self.__current_child_directories = directories
            self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_EXPLICIT)

    def __apply_current_child_presentation(self, root: ModelFile) -> None:
        if root.file_id not in self.__current_child_directories:
            return
        frontier = [root]
        while frontier:
            current = frontier.pop()
            if current.is_dir and current.file_id in self.__current_child_directories and \
                    current.state == ModelFile.State.DEFAULT:
                current.current_child_active = True
            frontier.extend(child for child in current.iter_children() if child.is_dir and
                            child.file_id in self.__current_child_directories)

    @staticmethod
    def __extract_status_key(status: ExtractStatus) -> str:
        if status.file_id is not None:
            return status.file_id
        return ModelFile.build_file_id(status.name, status.path_pair_id)

    @property
    def __extract_statuses(self) -> dict[str, ExtractStatus]:
        return self.__lifecycle.extract_statuses

    @property
    def __validation_statuses(self) -> dict[str, ValidateStatus]:
        return self.__lifecycle.validation_statuses

    def __is_stopped_file(self, file_id: str, remote: SystemFile | None = None, local: SystemFile | None = None,
                          status: TransferStatus | None = None) -> bool:
        return self.__lifecycle.is_stopped(file_id, remote, local, status, remote_for=self.__remote_file,
                                           local_for=self.__local_file, status_for=self.__lftp_statuses.get)

    def set_local_root_paths(self,
                             local_root_paths: Dict[Optional[str], str],
                             local_staging_paths: Optional[Dict[Optional[str], str]] = None) -> None:
        next_local_root_paths = {path_pair_id: path for path_pair_id, path in local_root_paths.items() if path}
        next_local_staging_paths = {
            path_pair_id: path for path_pair_id, path in (local_staging_paths or {}).items() if path
        }
        if next_local_root_paths != self.__visibility.local_paths or next_local_staging_paths != self.__local_staging_paths:
            for file_id in tuple(self.__startup_progress.entries):
                pair_id = self.__file_id_path_pair_id(file_id)
                if next_local_root_paths.get(pair_id) != self.__visibility.local_paths.get(pair_id) or \
                        next_local_staging_paths.get(pair_id) != self.__local_staging_paths.get(pair_id):
                    self.clear_startup_folder_progress(file_id)
            self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_LOCAL_ROOT_PATHS)
            self.__mirror_final_credit.clear()
            self.__mirror_refresh = MirrorRefresh()
            self.__stage_placement.clear()
        self.__visibility.local_paths = next_local_root_paths
        self.__local_staging_paths = next_local_staging_paths
        self.__refresh_local_root_name_counts()

    def __resolve_local_disk_path(self,
                                  model_file: ModelFile,
                                  local_file: Optional[SystemFile]) -> Optional[str]:
        if local_file is None:
            return None
        root_paths = self.__local_staging_paths if getattr(local_file, "is_staging", False) else self.__visibility.local_paths
        resolved_root = root_paths.get(model_file.path_pair_id)
        if resolved_root is None:
            return None
        return os.path.join(resolved_root, model_file.full_path)

    def __get_allocated_local_size(self, model_file: ModelFile, local_file: Optional[SystemFile]) -> Optional[int]:
        local_path = self.__resolve_local_disk_path(model_file, local_file)
        if local_path is None or not os.path.exists(local_path):
            return None
        try:
            stat_result = os.stat(local_path)
        except (OSError, TypeError, ValueError):
            return None
        blocks = getattr(stat_result, "st_blocks", None)
        if blocks is None:
            return None
        try:
            return int(blocks) * 512
        except (TypeError, ValueError, OverflowError):
            return None

    @property
    def __recent_live_transfer_snapshots(self) -> RecentTransferEvidence:
        return self.__transfer_retention.recent

    @property
    def __retained_stopped_transfer_snapshots(self) -> dict[str, _RecentLiveTransferSnapshot]:
        return self.__transfer_retention.stopped

    __leaf_matches_remote_queue_exclusion_identity = staticmethod(matches_portable_final_identity)

    def __running_mirror_final_bytes(
            self, file_id: str, remote: Optional[SystemFile], status: Optional[TransferStatus],
            *, verify_counterless: bool = False,
    ) -> Optional[int]:
        pair_id = status.path_pair_id if status is not None else None
        local_roots = self.__local_files_by_pair.get(pair_id)
        return self.__mirror_final_credit.running_bytes(
            file_id, remote, local_roots.get(file_id) if local_roots is not None else None,
            self.__active_sources.roots.get(file_id), status,
            local_refreshing=pair_id in self.__lifecycle.unknown_pairs,
            verify_counterless=verify_counterless,
        )

    def adopt_local_root_scan_sources(
            self, sources: object, *,
            completed_pair_token: Callable[[Optional[str]], tuple[str, int] | None] | None = None,
    ) -> None:
        """Adopt exact Local sources and invalidate consumers of changed scan proof."""
        trace_enabled = _breadcrumb_effectively_enabled(self.__render_trace.emitter, "scan.root_shape", "info")
        cached_authority = self.__cached_model_local_scan_authority
        try:
            adoption = self.__local_sources.adopt(
                sources, publish_sources=self.__publish_adopted_local_sources,
                observe_proof_changes=trace_enabled or (self.__cached_model is not None and cached_authority is not None),
                completed_pair_token=completed_pair_token,
            )
        except Exception:
            self.__local_sources.revoke_proofs()
            if self.__cached_model is not None and cached_authority is not None:
                self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_LOCAL_FILES)
            raise
        if resets := self.__transfer_retention.recent.refreshed_local_zeros(adoption.previous, adoption.incoming):
            self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_LOCAL_FILES, affected_file_ids=resets)
        if self.__cached_model is not None and any(
                prior.includes(adoption.previous.get(prior.leaf.path_pair_id, {}).get(key))
                and not prior.includes(self.__local_file(key))
                for key, prior in self.__pre_move_stages.items()
        ):
            self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_LOCAL_FILES)
        if self.__cached_model is not None and cached_authority is not None:
            affected = {
                file_id
                for pair, file_ids in adoption.changed_proofs.items()
                if pair in self.__lifecycle.unknown_pairs and pair in cached_authority[2]
                for file_id in file_ids
                # A proof alone can only change a rendered folder through a
                # Remote comparison. Actual source changes invalidate separately.
                if self.__remote_file(file_id) is not None
            }
            if affected:
                self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_LOCAL_FILES, affected_file_ids=affected)
        if trace_enabled and adoption.changed_proofs and any(
            root.is_dir for roots in adoption.incoming.values() for root in roots.values()
        ):
            pairs = adoption.changed_proofs
            self.__record_local_source_adoption(
                {pair: adoption.previous.get(pair, {}) for pair in pairs},
                {pair: adoption.incoming.get(pair, {}) for pair in pairs},
                {pair: self.__local_files_by_pair.get(pair, {}) for pair in pairs},
                "root_scan_proof_adoption",
            )

    def __publish_adopted_local_sources(
            self, previous: SourceBuckets, removed: SourceBuckets, added: SourceBuckets,
    ) -> None:
        """Publish Builder-owned dependency changes for the roots already adopted."""
        changed_pairs = removed.keys() | added.keys()
        if None in previous or None in self.__local_files_by_pair:
            self.__refresh_source_name_counts()
            self.__refresh_local_root_name_counts()
        else:
            for pair in changed_pairs:
                old, new = removed.get(pair, {}), added.get(pair, {})
                remote = self.__remote_files_by_pair.get(pair, {})
                for file_id in old.keys() | new.keys():
                    before, after = old.get(file_id), new.get(file_id)
                    if before is not None:
                        self.__visibility.adjust_local(before, pair, -1)
                    if after is not None:
                        self.__visibility.adjust_local(after, pair, 1)
                    if file_id not in remote and (before is None) != (after is None):
                        source = before if before is not None else after
                        assert source is not None
                        count = self.__visibility.source_names.get(source.name, 0) + (1 if after is not None else -1)
                        if count > 0:
                            self.__visibility.source_names[source.name] = count
                        else:
                            self.__visibility.source_names.pop(source.name, None)
                    self.__update_status_only_name_count(file_id)
                    self.__update_active_only_name_count(file_id)
            self.__mirror_final_credit.forget_missing(self.__local_file, self.__remote_file)
        changed_checkpoints = self.__pget_display.adopt_local_checkpoints(
            self.__lftp_statuses, removed, added, self.__remote_files_by_pair, sources_already_compared=True,
        )
        self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_LOCAL_FILES, affected_file_ids=changed_checkpoints)
        self.__record_local_source_adoption(
            {pair: previous.get(pair, {}) for pair in changed_pairs},
            {pair: self.__local_files_by_pair.get(pair, {}) for pair in changed_pairs},
            {pair: self.__local_files_by_pair.get(pair, {}) for pair in changed_pairs},
            "local_files_set",
        )

    def has_current_regular_local_root_source(self, file_id: str, expected_source: SystemFile) -> bool:
        """Check the exact adopted regular source; grants no directory/Queue proof."""
        return isinstance(expected_source, SystemFile) and not expected_source.is_dir and \
            self.__local_file(file_id) is expected_source

    def has_current_local_root_scan_proof(
            self, file_id: str, session_token: object, generation: object,
            *, expected_source: Optional[SystemFile] = None,
    ) -> bool:
        """Check scanner token and exact builder-owned source for one root proof."""
        return self.__local_sources.has_proof(
            self.__file_id_path_pair_id(file_id), file_id, session_token, generation, expected_source,
        )

    def local_root_scan_proof_generation(self, file_id: str) -> Optional[int]:
        """Read a bounded stored proof generation for optional diagnostics only."""
        try:
            proof = self.__local_root_proof(file_id)
        except Exception:
            return None
        if not isinstance(proof, tuple) or len(proof) != 3 or \
                type(proof[0]) is not str or not proof[0] or \
                type(proof[1]) is not int or proof[1] < 0 or proof[1] > 2**63 - 1 or \
                not isinstance(proof[2], SystemFile):
            return None
        return proof[1]

    def local_root_scan_proof_comparison_details(
            self, file_id: str, session_token: object, generation: object,
            *, expected_source: Optional[SystemFile] = None,
    ) -> dict[str, str]:
        """Return finite diagnostic comparisons without changing proof authority."""
        details = {
            "entry": "unknown", "run": "unknown", "generation": "unknown",
            "builder": "unknown", "expected": "not_checked" if expected_source is None else "unknown",
        }
        try:
            proof = self.__local_root_proof(file_id)
        except Exception:
            return details
        if proof is None:
            details["entry"] = "absent"
            if expected_source is None:
                details["expected"] = "not_checked"
            return details
        if not isinstance(proof, tuple) or len(proof) != 3 or \
                type(proof[0]) is not str or not proof[0] or \
                type(proof[1]) is not int or proof[1] < 0 or \
                not isinstance(proof[2], SystemFile):
            details["entry"] = "malformed"
            if expected_source is None:
                details["expected"] = "not_checked"
            return details

        details["entry"] = "present"
        if type(session_token) is str and session_token:
            details["run"] = "match" if proof[0] == session_token else "mismatch"
        if type(generation) is int and generation >= 0:
            details["generation"] = "match" if proof[1] == generation else "mismatch"
        try:
            current_source = self.__local_file(file_id)
            details["builder"] = "match" if current_source is proof[2] else "mismatch"
        except Exception:
            pass
        if expected_source is None:
            details["expected"] = "not_checked"
        else:
            details["expected"] = "match" if proof[2] is expected_source else "mismatch"
        return details

    def get_trusted_final_leaf_paths(
            self, file_id: str, *, local_scan_session: object = None,
            local_scan_generation: object = None, remote_path_pair_ready: bool = False,
    ) -> tuple[str, ...]:
        """Return portable Final paths from the admitted pair or exact target scan."""
        return self.get_trusted_final_leaf_inventory(
            file_id, local_scan_session=local_scan_session, local_scan_generation=local_scan_generation,
            remote_path_pair_ready=remote_path_pair_ready,
        ).paths

    def get_trusted_final_leaf_inventory(
            self, file_id: str, *, local_scan_session: object = None,
            local_scan_generation: object = None, remote_path_pair_ready: bool = False,
    ) -> FinalLeafInventory:
        trace_enabled = self.__render_trace.lifecycle_enabled("queue.exclusion", "info")
        remote_root = self.__remote_file(file_id)
        local_root = self.__local_file(file_id)
        pair_id = self.__file_id_path_pair_id(file_id)
        pair_local_unknown = pair_id in self.__lifecycle.unknown_pairs
        root_proof_current = (
            pair_local_unknown and remote_path_pair_ready is True and
            self.has_current_local_root_scan_proof(file_id, local_scan_session, local_scan_generation)
        )
        unknown_local = pair_local_unknown and not root_proof_current
        observations = QueueExclusionObservations() if trace_enabled else None
        inventory = FinalLeafInventory((), 0)
        if remote_root is not None and local_root is not None and remote_root.is_dir and local_root.is_dir:
            if not unknown_local:
                inventory = self.__mirror_final_credit.queue_inventory(
                    file_id, remote_root, local_root, observations=observations,
                )
            elif observations is not None:
                observations.remote_subtree(remote_root, "not_ready")
        if observations is not None:
            if remote_root is None:
                readiness_reason = "remote"
            elif root_proof_current and local_root is not None:
                readiness_reason = "target_root_proven"
            else:
                readiness_reason = "unknown" if unknown_local else "local"
            self.__render_trace.queue_exclusion(file_id, {
                "schema": self.__QUEUE_EXCLUSION_TRACE_SCHEMA,
                "readiness_reason": readiness_reason,
                "readiness": {
                    "local_present": local_root is not None,
                    "remote_present": remote_root is not None,
                    "local_readiness_unknown": unknown_local,
                    "pair_local_readiness_unknown": pair_local_unknown,
                    "target_root_proof_current": root_proof_current,
                },
                **observations.details(has_paths=bool(inventory.paths)),
            })
        return inventory

    def has_complete_local_coverage(
            self, file_id: str, *, local_scan_session: object = None,
            local_scan_generation: object = None,
            reconciled_remote_path_pair_ids: object = None,
            local_scan_scope_tokens: Optional[Mapping[str, _LocalScanScope]] = None,
    ) -> bool:
        """Whether the current remote/effective-local tree proves completion.

        This is intentionally narrower than model state: pending completion
        needs to recognize a fully staged directory after LFTP status has
        disappeared, while still rejecting collisions, partial leaves, and
        active-only paths that only inflate aggregate directory size.
        """
        remote_file = self.__remote_file(file_id)
        local_scan_authority = normalize_scan_authority(
            local_scan_session, local_scan_generation, reconciled_remote_path_pair_ids,
            local_scan_scope_tokens,
        )
        local_file = self.__build_effective_local_files(
            local_scan_authority=local_scan_authority, only_file_id=file_id,
        ).get(file_id)
        scanned = self.__local_file(file_id)
        return not (scanned is not None and scanned.scan_incomplete) and effective_local_covers_completion(remote_file, local_file)

    def allows_saved_folder_resume(self, file_id: str) -> bool:
        """Use one effective Local root for both completion and collision proof."""
        local = self.__build_effective_local_files(only_file_id=file_id).get(file_id)
        return local is None or (not effective_local_covers_completion(self.__remote_file(file_id), local)
                                 and not has_staging_collision_descendant(local))

    def has_complete_staging_folder_scan(self, file_id: str) -> bool:
        """Reserve the same Local tree used by child discovery, without Active overlays."""
        remote = self.__remote_file(file_id)
        return (remote is not None and remote.is_dir
                and verified_complete_transfer_tree(remote, self.__local_file(file_id)) is not None)

    def has_split_staging_leaves(self, file_id: str) -> bool:
        """Only remote leaves split between Final and Stage require child handoffs."""
        local = self.__local_file(file_id)
        if local is None or not local.is_dir or local.is_staging or local.has_staging_origin is not True:
            return False
        remote = self.__remote_file(file_id)
        return verified_complete_transfer_tree(remote, local, require_final_leaf=True) is not None

    def get_finalizable_staging_leaf_candidates(
            self, *, reserved: AbstractSet[str] = frozenset(),
    ) -> tuple[tuple[str, str], ...]:
        """Return exact-identity staging leaves safe to publish independently."""
        candidates: list[tuple[str, str]] = []

        for root_file_id, remote_root in self.__remote_files().items():
            if not remote_root.is_dir or root_file_id in reserved:
                continue
            # Use only the authoritative local scanner tree. Active-transfer
            # presentation overlays must not authorize a physical move.
            local_root = self.__local_file(root_file_id)
            if local_root is not None:
                candidates.extend((root_file_id, relative) for relative in
                                  finalizable_staging_paths(remote_root, local_root))
        return tuple(sorted(candidates))

    def get_queue_staging_leaves(
            self, file_id: str, expected_source: Optional[SystemFile] = None,
    ) -> Optional[tuple[QueueStagingLeaf, ...]]:
        """List complete staging candidates from the selected scanner tree only."""
        remote_root = self.__remote_file(file_id)
        local_root = self.__local_file(file_id)
        if expected_source is not None and local_root is not expected_source:
            return None
        if remote_root is None or local_root is None or not remote_root.is_dir:
            return ()
        return queue_staging_leaves(remote_root, local_root)

    def get_finalizable_staging_leaf_candidate_reason(
            self, root_file_id: str, relative_path: str,
    ) -> Optional[str]:
        """Explain the staging predicate for one unambiguous regular remote leaf."""
        if not isinstance(root_file_id, str) or not isinstance(relative_path, str):
            return None
        return staging_leaf_reason(
            self.__remote_file(root_file_id), self.__local_file(root_file_id), relative_path,
        )

    def has_verified_complete_staging_remote_identity(
            self, file_id: str, *, local_scan_session: object = None,
            local_scan_generation: object = None,
            reconciled_remote_path_pair_ids: object = None,
    ) -> bool:
        """Prove a pending automatic move has exact staged source identity.

        ``has_complete_local_coverage`` intentionally remains a compatibility
        predicate for existing lifecycle decisions: it may accept complete
        staging sizes without scanner mtimes.  A quiet automatic move
        has a narrower trust boundary.  Walk the current effective local tree
        against the current remote tree, require every staged leaf to match
        exact size and the portable whole-second raw mtime LFTP preserves,
        and reject every extra or collision.  Legitimate split roots may
        retain already-final leaves, but those require the stricter final-leaf
        identity and the root still needs at least one verified staged leaf.
        This derives proof from existing scan inputs only; it stores no new
        state.
        """
        local_scan_authority = normalize_scan_authority(
            local_scan_session, local_scan_generation, reconciled_remote_path_pair_ids,
        )
        scanned = self.__local_file(file_id)
        if scanned is not None and scanned.scan_incomplete:
            return False
        return self.__trees_have_verified_complete_remote_identity(
            self.__remote_file(file_id),
            self.__build_effective_local_files(
                local_scan_authority=local_scan_authority, only_file_id=file_id,
            ).get(file_id),
        )

    def has_verified_pending_regular_source(self, file_id: str, source: SystemFile) -> bool:
        """Apply the existing completion and identity predicates to one exact root."""
        remote = self.__remote_file(file_id)
        return isinstance(source, SystemFile) and not source.is_dir and \
            ModelFile.build_file_id(source.name, source.path_pair_id) == file_id and \
            self.__trees_have_verified_complete_remote_identity(remote, source) and \
            effective_local_covers_completion(remote, source)

    def has_verified_complete_staging_remote_identity_for_authoritative_pair(
            self, file_id: str, pair_build: _AuthoritativePairBuild,
    ) -> bool:
        """Apply the quiet-move proof to a staged final Path Pair source.

        A selected final pair is deliberately rendered before its source bucket
        is adopted.  Its candidate must therefore be able to prove the same
        physical staging identity from those staged scanner inputs, rather than
        consulting the unrelated live source bucket and waiting for a later
        incidental update.
        """
        if pair_build.path_pair_id in pair_build.unknown_local_path_pair_ids:
            return False
        return self.__trees_have_verified_complete_remote_identity(
            pair_build.remote_files.get(file_id), pair_build.local_files.get(file_id),
        )

    @staticmethod
    def __trees_have_verified_complete_remote_identity(
            remote_root: Optional[SystemFile], effective_root: Optional[SystemFile], *, require_staging: bool = True,
            allow_final_scaffolding: bool = False,
    ) -> bool:
        return verified_complete_transfer_tree(
            remote_root, effective_root, require_staging=require_staging, allow_final_scaffolding=allow_final_scaffolding,
        ) is not None

    __has_staging_ambiguity_descendant = staticmethod(has_staging_ambiguity_descendant)

    def has_unresolved_staging_collision(self, file_id: str) -> bool:
        """Whether the effective root still has an unproven staging collision."""
        local_file = self.__build_effective_local_files(only_file_id=file_id).get(file_id)
        if local_file is None:
            return False
        return has_staging_collision_descendant(local_file)

    def get_unresolved_staging_collision_file_ids(self) -> set[str]:
        """Return a copy of collision roots computed for the cached model."""
        return set(self.__cached_staging_collision_coverage) if self.__cached_model is not None else set()

    def get_terminalizable_staging_collision_file_ids(self) -> set[str]:
        """Return cached collision roots with complete remote leaf coverage."""
        return _terminalizable_collision_ids(self.__cached_staging_collision_coverage) \
            if self.__cached_model is not None else set()

    def has_verified_staging_collision_remote_identity(
            self, file_id: str, *, claimed_paths: Optional[tuple[str, ...]] = None,
            retired_original: bool = False,
    ) -> bool:
        """Apply collision identity proof using the current selected scan sources."""
        if not retired_original and (self.__cached_model is None or
                (claimed_paths is None and not self.__cached_staging_collision_coverage.get(file_id))):
            return False
        return verified_staging_collision_identity(
            self.__remote_file(file_id), self.__build_effective_local_files(only_file_id=file_id).get(file_id),
            self.__active_sources.roots.get(file_id), claimed_paths=claimed_paths, retired_original=retired_original,
        )

    def get_staging_collision_relative_paths(self, file_id: str) -> tuple[str, ...]:
        return staging_collision_paths(self.__build_effective_local_files(only_file_id=file_id).get(file_id))

    def has_staging_collision_child(self, name: str, pair_id: str | None) -> bool | None:
        root, *children = name.split("/")
        if not children or any(part in ("", ".", "..") or "\\" in part for part in (root, *children)):
            return None
        root_id = ModelFile.build_file_id(root, pair_id)
        return staging_collision_child(self.__build_effective_local_files(only_file_id=root_id).get(root_id), children)

    def get_queue_collision_source_identity(
            self, file_id: str, relative_path: str,
            reconciled_remote_path_pair_ids: frozenset[Optional[str]],
    ) -> tuple[str, Optional[int], Optional[int]]:
        """Distinguish source absence from unknown authority for leaf cleanup.

        This is not completion or an exclusion proof. Physical staging identity
        and the controller's byte comparison remain required independently.
        """
        pair_id = self.__file_id_path_pair_id(file_id)
        if not isinstance(reconciled_remote_path_pair_ids, frozenset) or \
                pair_id not in reconciled_remote_path_pair_ids:
            return "unknown", None, None
        root = self.__remote_file(file_id)
        if root is None or not root.is_dir or not relative_path:
            return "unknown", None, None
        current, resolved = resolve_scan_path(root, tuple(relative_path.split("/")))
        if current is None:
            return ("absent" if resolved else "unknown"), None, None
        if current.is_dir:
            return "directory", None, None
        if type(current.mtime_ns) is not int or type(current.size) is not int:
            return "unknown", None, None
        return "file", current.size, current.mtime_ns

    def is_remote_leaf_path(self, file_id: str, relative_path: str) -> bool:
        """Whether an unambiguous source-root-relative leaf is remote-listed."""
        if not relative_path:
            return False
        current, _ = resolve_scan_path(self.__remote_file(file_id), tuple(relative_path.split("/")))
        return current is not None and not current.is_dir

    def __get_recent_live_transfer_state(
            self, file_id: str, remote: SystemFile | None, local: SystemFile | None,
            root_remote: SystemFile | None = None, root_local: SystemFile | None = None,
            observation: LiveTransferObservation | None = None, *,
            child_root_scope: tuple[str, tuple[str, ...]] | None = None,
    ) -> RecentTransferReuse | None:
        return self.__transfer_retention.recent_transfer(
            file_id, remote, local, root_remote, root_local, observation,
            statuses=self.__lftp_statuses, is_stopped=self.__is_stopped_file,
            child_root_scope=child_root_scope,
        )

    def __stop_status(self, file_id: str, status: TransferStatus | None) -> bool:
        return self.__is_stopped_file(file_id, status=status)

    def __store_recent_live_transfer_snapshot(
            self, file_id: str, root_file_id: str, transfer_state: _TransferState,
            raw_transfer_state: Optional[_TransferState] = None, lftp_job_id: Optional[int] = None,
            lftp_job_type: Optional[str] = None, merge_matching_subset_floor: bool = True,
            resolve_root_alias: bool = True) -> Optional[_RecentLiveTransferSnapshot]:
        remote = self.__remote_file(file_id)
        snapshot = self.__transfer_retention.recent.record(
            file_id, root_file_id, transfer_state, raw_transfer_state, lftp_job_id, lftp_job_type,
            self.__transfer_retention.revoked, merge_matching_subset_floor=merge_matching_subset_floor,
            resolve_root_alias=resolve_root_alias, source=SourceVersion.of(remote) if remote is not None else None,
        )
        if snapshot is not None:
            self.__promote_recent_live_pget_snapshot_to_display_floor(file_id, root_file_id, snapshot, raw_transfer_state)
        return snapshot

    __candidate_snapshot_root_aliases = staticmethod(snapshot_root_aliases)
    __resolve_transfer_snapshot = staticmethod(find_snapshot)

    @property
    def __active_files(self) -> dict[str, SystemFile]:
        return self.__active_sources.roots

    def active_file_ids_memory_snapshot(self) -> OwnershipRoot:
        """Capture the active identity index while the caller owns the model state lock."""
        return snapshot_container("builder_active_file_ids", self.__active_sources.file_ids)

    def set_active_files(self, active_files: List[SystemFile], *, check_layout: bool = False) -> None:
        started_at = begin_optional_duration(self.__performance_diagnostics, DURATION_MODEL_BUILDER_SET_ACTIVE_FILES)
        try:
            previous = self.__active_sources.roots
            change = self.__active_sources.adopt(
                active_files, self.__lftp_statuses, self.__invalidations.status_touched, check_layout=check_layout,
                recent=self.__transfer_retention.recent,
            )
            if not self.__active_sources.same_layout:
                self.__repaint_scan_token = None
            if change is not None:
                for file_id in change.touched:
                    self.__update_active_only_name_count(file_id)
                    self.__pget_display.admit_checkpoint(
                        file_id, self.__lftp_statuses.get(file_id), self.__remote_file(file_id),
                        previous.get(file_id), self.__active_sources.roots.get(file_id),
                    )
                if change.strict_progress:
                    self.__invalidations.strict_progress = set(change.touched)
                else:
                    self.__invalidations.strict_progress.clear()
                    token = self.__invalidate_cache(
                        MODEL_BUILDER_INVALIDATION_ACTIVE_FILES, touched_active_root_file_ids=change.touched,
                    )
                    # The counter overlay's root_set rejection also covers
                    # scans that arrived before their poll. Check the actual
                    # scan layout independently for scheduling only.
                    self.__repaint_scan_token = token if self.__active_sources.same_layout else None
                self.__invalidations.direct_failure = change.direct_failure
                if change.direct_failure is None:
                    self.__invalidations.direct_progress = set(change.touched)
                    self.__invalidations.deferred_active = change.deferred_roots
                else:
                    self.__invalidations.blocked_active.update(change.touched)
                    if change.direct_failure in {"type", "pair", "sidecar", "collision", "topology"}:
                        self.__invalidations.structural_blocked_active.update(change.touched)
                    self.__invalidations.direct_progress.clear()
                    self.__invalidations.deferred_active.clear()
            self.__record_active_scan_numeric(active_files)
        finally:
            finish_optional_duration(self.__performance_diagnostics, DURATION_MODEL_BUILDER_SET_ACTIVE_FILES, started_at)

    def __record_active_scan_numeric(self, active_files: list[SystemFile]) -> None:
        tracer = getattr(self, "_ModelBuilder__numeric_progress_trace", None)
        if tracer is None:
            return
        recorded = 0
        for file in active_files:
            try:
                digest = opaque_trace_correlation(ModelFile.build_file_id(file.name, file.path_pair_id))
                if tracer.numeric_subject_selected(digest):
                    cycle = self.__render_trace.context
                    tracer.record_numeric(digest, "active_scan", {
                        "active_bytes": file.size, "active_adopted": True,
                        **cycle.get("active_scan_provenance", {}), **cycle.get("input_provenance", {}),
                    })
                    recorded += 1
                    if recorded == 8:
                        return
            except Exception:
                pass

    def direct_progress_active_scan_equivalence_failure(self) -> Optional[str]:
        """Return the last fixed active-scan comparator classification."""
        return self.__invalidations.direct_failure

    def evict_active_file_ids(self, file_ids: Set[str]) -> None:
        """Drop exact active-scan roots during a completed move handoff."""
        if not file_ids:
            return
        removed_active_file_ids = set(self.__active_sources.roots).intersection(file_ids)
        retained_active_files = {
            root_file_id: active_file
            for root_file_id, active_file in self.__active_sources.roots.items()
            if root_file_id not in file_ids
        }
        if len(retained_active_files) == len(self.__active_sources.roots):
            return
        self.__active_sources.roots = retained_active_files
        self.__active_sources.file_ids = set()
        for active_file in retained_active_files.values():
            collect_active_file_ids(active_file, self.__active_sources.file_ids)
        self.__invalidate_cache(
            MODEL_BUILDER_INVALIDATION_ACTIVE_FILES,
            touched_active_root_file_ids=removed_active_file_ids,
        )
        for file_id in removed_active_file_ids:
            self.__update_active_only_name_count(file_id)

    @staticmethod
    def __completion_relative_path_segments(
            file_id: str, root: SystemFile, path_pair_id: Optional[str],
    ) -> Optional[Tuple[str, ...]]:
        """Resolve a model ID under one exact root without scanning other branches."""
        target_path, target_pair_id = completion_file_path(file_id)
        if not isinstance(target_path, str) or target_pair_id != path_pair_id:
            return None
        separator = os.sep
        prefix = root.name + separator
        if not target_path.startswith(prefix):
            return None
        segments = tuple(target_path[len(prefix):].split(separator))
        if not segments or any(segment in ("", ".", "..") for segment in segments):
            return None
        return segments

    def confirm_local_deletions(self, file_ids: Set[str], *, scan_cut: LocalScanToken | None = None) -> None:
        """Apply exact local absence after a successful delete process.

        The delete worker is authoritative for the concrete target it just
        removed. Reflect that bounded mutation immediately instead of keeping
        stale local/active transfer snapshots until an unrelated active-scan
        cadence happens to evict them. The targeted local rescan still runs as
        the filesystem confirmation path.
        """
        changed_file_ids: set[str] = set()
        for file_id in file_ids:
            pair_id = self.__file_id_path_pair_id(file_id)
            target_path, _ = completion_file_path(file_id)
            local_changed, removed_paths = self.__local_sources.confirm_delete(pair_id, file_id, target_path, scan_cut)
            if local_changed:
                changed_file_ids.add(file_id)
            for root_file_id, path_segments in removed_paths:
                self.__mirror_final_credit.forget_path(root_file_id, path_segments)

            active_root = self.__active_sources.roots.pop(file_id, None)
            if active_root is not None:
                changed_file_ids.add(file_id)
            else:
                for root_file_id, root in tuple(self.__active_sources.roots.items()):
                    if root.path_pair_id != pair_id:
                        continue
                    path_segments = self.__completion_relative_path_segments(
                        file_id, root, pair_id,
                    )
                    if path_segments is None:
                        continue
                    updated_root = root.without_confirmed_path(path_segments)
                    if updated_root is not None and updated_root is not root:
                        self.__active_sources.roots[root_file_id] = updated_root
                        changed_file_ids.add(file_id)
                        break
            for snapshots in (
                self.__transfer_retention.recent,
                self.__transfer_retention.stopped,
            ):
                for snapshot_id, snapshot in list(snapshots.items()):
                    if snapshot_id == file_id or snapshot.root_file_id == file_id:
                        snapshots.pop(snapshot_id, None)
                        changed_file_ids.add(file_id)
        if not changed_file_ids:
            return
        self.__active_sources.file_ids = set()
        for active_file in self.__active_sources.roots.values():
            collect_active_file_ids(active_file, self.__active_sources.file_ids)
        self.__refresh_source_name_counts()
        self.__refresh_local_root_name_counts()
        self.__invalidate_cache(
            MODEL_BUILDER_INVALIDATION_CONFIRMED_LOCAL_DELETIONS,
            affected_file_ids=changed_file_ids,
        )

    def __build_effective_local_files(
            self, input_witness: InputArbitrationWitness | None = None, *,
            local_scan_authority: _LocalScanAuthority | None = None, private_selection: dict | None = None,
            retain_final_for_model: bool = False, only_file_id: str | None = None,
            completion_active_sources: dict[str, SystemFile] | None = None, root_plan: RootRenderPlan | None = None,
    ) -> dict[str, SystemFile]:
        return LocalRenderSources(
            self.__local_sources, self.__remote_files_by_pair, self.__active_sources.roots, self.__lftp_statuses,
            unknown_pairs=self.__lifecycle.unknown_pairs, child_owned=self.__current_child_directories,
            is_stopped=self.__is_stopped_file, mirror_credit=self.__mirror_final_credit,
            child_handoffs=self.__child_handoffs, refresh=self.__mirror_refresh,
            downloaded=self.__lifecycle.downloaded, finalized=self.__lifecycle.finalized, stopped=self.__lifecycle.stopped,
        ).select(input_witness, local_scan_authority=local_scan_authority, private_selection=private_selection,
                 retain_final_for_model=retain_final_for_model, only_file_id=only_file_id,
                 completion_active_sources=completion_active_sources, root_plan=root_plan)

    def __fresh_checkpoint_bytes(self, file_id: str, remote, local, raw: _TransferState) -> int:
        if raw.size_local != 0:
            if raw.size_local is not None or raw.percent_local is not None:
                return 0
            status = self.__lftp_statuses.get(file_id)
            if (status is None or status.type is not TransferKind.SEGMENTED
                    or isinstance(status, PendingMeasurement)
                    or self.__transfer_retention.revoked_identity(file_id, status.id, status.type)
                    or self.__is_stopped_file(file_id, remote, local, status)):
                return 0
            return self.__pget_display.checkpoint_bytes(
                file_id, status, remote, local, self.__active_sources.roots.get(file_id),
            )
        if remote is not None and not remote.is_dir:
            admitted = any(reason == MODEL_BUILDER_INVALIDATION_LOCAL_FILES and
                affected is not None and file_id in affected
                for reason, affected in self.__invalidations.tokens.values())
            return staged_remote_leaf_bytes(remote, local) if admitted else 0
        selected = set().union(*(
            affected or frozenset()
            for reason, affected in self.__invalidations.tokens.values()
            if reason == MODEL_BUILDER_INVALIDATION_LOCAL_FILES
        ))
        path, pair_id = completion_file_path(file_id)
        if not selected or path is None:
            return 0
        selected = {candidate for candidate in selected
            if completion_file_path(candidate)[1] == pair_id and (
                completion_file_path(candidate)[0] == path or
                (completion_file_path(candidate)[0] or "").startswith(path + "/"))}
        if not selected:
            return 0
        return staged_remote_leaf_bytes(remote, local, selected, file_id)

    def __stage_checkpoint_invalidations(self, partial: "ModelBuilder") -> None:
        # A staged render reads the same evidence without consuming its owner.
        partial.__invalidations.tokens = {
            token: event for token, event in self.__invalidations.tokens.items()
            if event[0] == MODEL_BUILDER_INVALIDATION_LOCAL_FILES
        }
        partial.__invalidations.next_token = self.__invalidations.next_token
        changed = partial.__pget_display.adopt_local_checkpoints(
            partial.__lftp_statuses, self.__local_files_by_pair, partial.__local_files_by_pair, partial.__remote_files_by_pair,
        )
        if changed:
            partial.__invalidate_cache(MODEL_BUILDER_INVALIDATION_LOCAL_FILES, affected_file_ids=changed)

    def sync_mirror_refresh(
            self, session: str | None, remote_pairs: Set[str | None], epochs: Mapping[str, int],
            standing: Callable[[SystemFile], tuple[SystemFile, bool] | None] | None,
    ) -> None:
        previous = self.__mirror_refresh
        self.__mirror_refresh = previous.sync(
            self.__active_sources.roots, self.__lftp_statuses, self.__local_file, session, remote_pairs, epochs, standing,
            self.__lifecycle.unknown_pairs, self.__transfer_retention.revoked,
        )
        changed = previous.refreshing ^ self.__mirror_refresh.refreshing
        changed |= {key for key in previous.refreshing & self.__mirror_refresh.refreshing
                    if previous.bound[key].observed is not self.__mirror_refresh.bound[key].observed}
        if changed:
            self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_LOCAL_FILES, affected_file_ids=changed)

    def sync_child_handoffs(self, moving_child: Callable[[str], str | None] | None) -> None:
        """Snapshot controller ownership before any partial or off-thread render."""
        if moving_child is None and not self.__child_handoffs:
            return
        current = {} if moving_child is None else {
            key: path for key, active in self.__active_sources.roots.items()
            if active.is_dir and (path := moving_child(key)) is not None
        }
        if self.__child_handoffs != current:
            affected = self.__child_handoffs.keys() | current.keys()
            self.__child_handoffs = current
            self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_EXPLICIT, affected_file_ids=affected)

    def set_transient_final_sources(
            self, sources: dict[str, SystemFile], *, pre_move_stages: dict[str, PreMoveStage] | None = None,
    ) -> None:
        stages = pre_move_stages or {}
        if (self.__transient_final_sources == sources and self.__pre_move_stages.keys() == stages.keys()
                and all(previous is stages[key] for key, previous in self.__pre_move_stages.items())):
            return
        affected = set(self.__transient_final_sources).union(sources)
        self.__pre_move_stages = dict(stages)
        self.__transient_final_sources = dict(sources)
        self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_LOCAL_FILES, affected_file_ids=affected)

    def set_local_files(self, local_files: List[SystemFile]) -> None:
        started_at = begin_optional_duration(self.__performance_diagnostics, DURATION_MODEL_BUILDER_SET_LOCAL_FILES)
        try:
            previous_local_files = self.__local_files_by_pair
            next_local_files = self.__bucket_files(local_files)
            # Equal scan metadata can describe a newly created Stage. The
            # pre-move observation is valid only for its original object.
            changed = next_local_files != previous_local_files or any(
                prior.includes(self.__local_file(key))
                and not prior.includes(next_local_files.get(prior.leaf.path_pair_id, {}).get(key))
                for key, prior in self.__pre_move_stages.items()
            )
            if changed:
                self.__local_sources.replace_snapshot(next_local_files)
                self.__refresh_source_name_counts()
                self.__refresh_local_root_name_counts()
                changed_checkpoints = self.__pget_display.adopt_local_checkpoints(
                    self.__lftp_statuses, previous_local_files, next_local_files, self.__remote_files_by_pair,
                )
                self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_LOCAL_FILES,
                    affected_file_ids=changed_checkpoints)
                self.__record_local_source_adoption(
                    previous_local_files, next_local_files, self.__local_files_by_pair, "local_files_set",
                )
            elif resets := self.__transfer_retention.recent.refreshed_local_zeros(previous_local_files, next_local_files):
                self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_LOCAL_FILES, affected_file_ids=resets)
        finally:
            finish_optional_duration(self.__performance_diagnostics, DURATION_MODEL_BUILDER_SET_LOCAL_FILES, started_at)

    def __record_local_source_adoption(
            self, current: SourceBuckets, incoming: SourceBuckets, committed: SourceBuckets, stage: str,
    ) -> None:
        record_adoption(self.__render_trace, stage, current, incoming, committed,
                        proof=self.__local_root_proof, selected=self.__archive_trace.selector)

    def set_remote_files(self, remote_files: List[SystemFile]) -> None:
        started_at = begin_optional_duration(self.__performance_diagnostics, DURATION_MODEL_BUILDER_SET_REMOTE_FILES)
        try:
            breadcrumb = self.__render_trace.emitter
            root_shape_trace_enabled = _breadcrumb_effectively_enabled(
                breadcrumb, "scan.root_shape", "info",
            )
            if root_shape_trace_enabled:
                _record_root_shape_breadcrumb(
                    breadcrumb,
                    remote_files,
                    True,
                    "model_builder",
                    "model_builder",
                    scanner_side="remote",
                    progressive=True,
                    phase="model_builder_remote_input",
                    flow_id="model-builder:remote",
                )
            next_remote_files = self.__bucket_files(remote_files)
            # Invalidate the cache
            if next_remote_files != self.__remote_files_by_pair:
                for pair in self.__remote_files_by_pair.keys() | next_remote_files.keys():
                    self.__replace_progress_sources(self.__source_changes(pair, next_remote_files.get(pair, {})))
                self.__remote_files_by_pair = next_remote_files
                self.__mirror_final_credit.forget_missing(self.__local_file, self.__remote_file)
                # Unchanged scanner roots retain their admitted object. A
                # different source needs a new validated staging proof.
                for file_id, progress in tuple(self.__startup_progress.entries.items()):
                    if not progress.matches_source(self.__remote_file(file_id)):
                        self.__startup_progress.entries.pop(file_id)
                self.__refresh_source_name_counts()
                self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_REMOTE_FILES)
            if root_shape_trace_enabled:
                committed_remote_files = [
                    file
                    for files_by_id in next_remote_files.values()
                    for file in files_by_id.values()
                ]
                _record_root_shape_breadcrumb(
                    breadcrumb,
                    committed_remote_files,
                    True,
                    "model_builder",
                    "model_builder",
                    scanner_side="remote",
                    progressive=True,
                    phase="model_builder_remote_committed",
                    flow_id="model-builder:remote",
                )
        finally:
            finish_optional_duration(self.__performance_diagnostics, DURATION_MODEL_BUILDER_SET_REMOTE_FILES, started_at)

    def __new_partial_builder(self) -> "ModelBuilder":
        """Use the same ownership and tracing context for each partial render."""
        partial = ModelBuilder(publish_rendered_roots=self.__publish_rendered_roots)
        partial.__current_child_ownership = set(self.__current_child_ownership)
        partial.__current_child_directories = set(self.__current_child_directories)
        partial.__child_handoffs = self.__child_handoffs
        partial.__mirror_refresh = self.__mirror_refresh
        partial.__pre_move_stages = self.__pre_move_stages
        partial.logger = self.logger
        partial.__archive_trace.logger = self.__archive_trace.logger
        partial.__render_trace = self.__render_trace.fork(partial.logger)
        return partial

    def __progress_scope(self, roots: set[str]) -> set[str]:
        """Include only separately owned jobs nested beneath the selected roots."""
        if not self.__current_child_ownership:
            return roots
        scope = roots.copy()
        for key in self.__current_child_ownership:
            path, pair = completion_file_path(key)
            if path and ModelFile.build_file_id(path.split("/")[0], pair) in roots:
                scope.add(key)
        return scope

    def __copy_partial_projection_inputs(
            self, partial: "ModelBuilder", root_ids: Set[str], unknown_local_path_pair_ids: Set[Optional[str]],
            *, status_pair_ids: Optional[Set[Optional[str]]] = None,
    ) -> None:
        """Bind retained counters and lifecycle inputs after selecting source roots."""
        partial.__mirror_final_credit = self.__mirror_final_credit.copy_for_roots(root_ids)
        partial.__transfer_retention = self.__transfer_retention.copy_for_roots(self.__progress_scope(root_ids))
        partial.__pget_display = self.__pget_display.copy_for_roots(root_ids, partial.__lftp_statuses)
        partial.__startup_progress.entries = {
            file_id: progress for file_id, progress in self.__startup_progress.entries.items()
            if progress.matches_source(partial.__remote_file(file_id))
        }
        partial.__lifecycle.downloaded = None if self.__lifecycle.downloaded is None else set(self.__lifecycle.downloaded)
        partial.__lifecycle.downloaded_timestamps = dict(self.__lifecycle.downloaded_timestamps)
        partial.__downloaded_timestamp_overlay_generation = self.__downloaded_timestamp_overlay_generation
        partial.__lifecycle.extracted = set(self.__lifecycle.extracted)
        partial.__lifecycle.stopped = set(self.__lifecycle.stopped)
        if status_pair_ids is None:
            partial.__lifecycle.extract_statuses = dict(self.__lifecycle.extract_statuses)
            partial.__lifecycle.validation_statuses = dict(self.__lifecycle.validation_statuses)
        else:
            partial.__lifecycle.extract_statuses = {
                file_id: status for file_id, status in self.__lifecycle.extract_statuses.items()
                if getattr(status, "path_pair_id", None) in status_pair_ids
            }
            partial.__lifecycle.validation_statuses = {
                file_id: status for file_id, status in self.__lifecycle.validation_statuses.items()
                if getattr(status, "path_pair_id", None) in status_pair_ids
            }
        partial.__lifecycle.move_failed = set(self.__lifecycle.move_failed)
        partial.__lifecycle.finalized = set(self.__lifecycle.finalized)
        partial.__lifecycle.unknown_pairs = set(unknown_local_path_pair_ids)
        partial.__visibility.local_paths = dict(self.__visibility.local_paths)
        partial.__local_staging_paths = dict(self.__local_staging_paths)

    def build_progressive_roots(
        self,
        local_files: List[SystemFile],
        remote_files: List[SystemFile],
        unknown_local_path_pair_ids: Set[Optional[str]],
        diagnostic_target_root_ids: object = None,
    ) -> Model:
        """Render a progressive root delta without walking retained roots.

        Partial scan publications are presence-only hints; destructive
        authority remains with ``build_model`` at the final reconciliation
        boundary.  A short-lived builder reuses the standing non-scan inputs
        while its local/remote maps contain only roots touched by this wave.
        """
        partial = self.__new_partial_builder()
        selected_pair_ids = {
            file.path_pair_id for file in local_files + remote_files
        }
        selected_file_ids = {
            self.__root_file_id(file.name, file.path_pair_id)
            for file in local_files + remote_files
        }

        partial.__local_sources.replace_snapshot(partial.__bucket_files(local_files))
        partial.__transient_final_sources = {
            key: source for key, source in self.__transient_final_sources.items() if key in selected_file_ids
        }
        partial.__remote_files_by_pair = partial.__bucket_files(remote_files)
        partial.__active_sources.roots = {
            file_id: file for file_id, file in self.__active_sources.roots.items()
            if file_id in selected_file_ids or file.path_pair_id in selected_pair_ids
        }
        partial.__active_sources.file_ids = set(self.__active_sources.file_ids).intersection(selected_file_ids)
        partial.__lftp_statuses = {
            file_id: status for file_id, status in self.__lftp_statuses.items()
            if file_id in selected_file_ids or status.path_pair_id in selected_pair_ids
        }
        partial.__ambiguous_lftp_status_file_ids = {
            file_id for file_id in self.__ambiguous_lftp_status_file_ids
            if file_id in selected_file_ids or
            self.__file_id_path_pair_id(file_id) in selected_pair_ids
        }
        self.__copy_partial_projection_inputs(
            partial, selected_file_ids, unknown_local_path_pair_ids, status_pair_ids=selected_pair_ids,
        )
        for pair, current in partial.__remote_files_by_pair.items():
            partial.__replace_progress_sources(self.__source_changes(pair, current, complete=False))
        self.__stage_checkpoint_invalidations(partial)
        return partial.build_model(diagnostic_target_root_ids=diagnostic_target_root_ids)

    @staticmethod
    def __completed_pair_bucket(
            pair_id: Optional[str], files: Optional[list[SystemFile]],
            standing: dict[Optional[str], dict[str, SystemFile]],
    ) -> dict[str, SystemFile]:
        if files is None:
            return dict(standing.get(pair_id, {}))
        return ModelBuilder.__bucket_files(file for file in files if file.path_pair_id == pair_id).get(pair_id, {})

    def __source_changes(
            self, pair: str | None, incoming: Mapping[str, SystemFile], *, complete: bool = True,
    ) -> SourceChanges:
        return self.__transfer_retention.source_changes(
            self.__remote_files_by_pair.get(pair, {}), incoming,
            self.__pget_display.floors.keys() | self.__pget_display.checkpoints.keys(), complete=complete,
        )

    def __replace_progress_sources(self, changes: SourceChanges) -> None:
        self.__transfer_retention.remember_missing(changes.missing)
        for key in changes.replaced:
            status = self.__lftp_statuses.get(key)
            prior = self.__transfer_retention.recent.get(key) or self.__transfer_retention.stopped.get(key)
            if (prior is not None and status is not None and status.state == TransferStatus.State.RUNNING
                    and snapshot_matches_job(prior, status.id, status.type.value)
                    and prior.measurement is status.total_transfer_state):
                self.__lftp_statuses[key] = PendingMeasurement(status)
        self.__discard_progress(changes.replaced)

    def __discard_progress(self, roots: set[str]) -> bool:
        removed = self.__transfer_retention.discard_roots(roots)
        for key in roots:
            if self.__pget_display.checkpoints.pop(key, None) is not None:
                removed = True
            if self.__pget_display.floors.pop(key, None) is not None:
                removed = True
        return removed

    def __capture_pair_replacement(
            self, pair_id: Optional[str], local_files: dict[str, SystemFile], remote_files: dict[str, SystemFile],
            unknown_local_ids: set[Optional[str]], *, invalidation_tokens: frozenset[int] = frozenset(),
    ) -> _AuthoritativePairBuild:
        return _AuthoritativePairBuild(
            pair_id, dict(self.__local_files_by_pair.get(pair_id, {})),
            dict(self.__remote_files_by_pair.get(pair_id, {})), local_files, remote_files,
            unknown_local_ids, self.__downloaded_timestamp_overlay_generation, invalidation_tokens,
            source_changes=self.__source_changes(pair_id, remote_files),
        )

    def build_authoritative_pair_roots(
            self, path_pair_id: Optional[str], local_files: List[SystemFile],
            remote_files: List[SystemFile], unknown_local_path_pair_ids: Set[Optional[str]],
            diagnostic_target_root_ids: object = None, *, defer_render: bool = False,
    ) -> Optional[_AuthoritativePairBuild]:
        """Stage a complete pair replacement without mutating authoritative maps."""
        next_local = self.__completed_pair_bucket(path_pair_id, local_files, self.__local_files_by_pair)
        next_remote = self.__completed_pair_bucket(path_pair_id, remote_files, self.__remote_files_by_pair)
        current_unknown_ids = set(unknown_local_path_pair_ids)
        if not self.__pair_delta_is_globally_safe(
                path_pair_id, next_local, next_remote, current_unknown_ids,
        ):
            return None
        selected_root_ids = next_local.keys() | next_remote.keys()
        partial = self.__new_partial_builder()
        if self.__local_folders is not None:
            partial.__local_folders = self.__local_folders.fork()
        partial.__archive_trace = copy(self.__archive_trace)
        partial.__performance_diagnostics = self.__performance_diagnostics
        partial.__local_sources.replace_pair(path_pair_id, next_local)
        partial.__transient_final_sources = {
            key: source for key, source in self.__transient_final_sources.items()
            if source.path_pair_id == path_pair_id and key in selected_root_ids
        }
        partial.__remote_files_by_pair = {path_pair_id: dict(next_remote)}
        partial.__active_sources.roots = {
            file_id: file for file_id, file in self.__active_sources.roots.items()
            if file.path_pair_id == path_pair_id
        }
        partial.__active_sources.file_ids = self.__active_sources.file_ids.intersection(selected_root_ids)
        partial.__lftp_statuses = {
            file_id: status for file_id, status in self.__lftp_statuses.items()
            if status.path_pair_id == path_pair_id
        }
        partial.__ambiguous_lftp_status_file_ids = {
            file_id for file_id in self.__ambiguous_lftp_status_file_ids
            if self.__file_id_path_pair_id(file_id) == path_pair_id
        }
        self.__copy_partial_projection_inputs(
            partial, selected_root_ids, current_unknown_ids,
        )
        self.__stage_checkpoint_invalidations(partial)
        pair_build = self.__capture_pair_replacement(
            path_pair_id, next_local, next_remote, current_unknown_ids,
            invalidation_tokens=frozenset(self.__invalidations.tokens),
        )

        partial.__replace_progress_sources(pair_build.source_changes)

        def render(staged: _AuthoritativePairBuild) -> None:
            staged.model = partial.build_model(
                diagnostic_target_root_ids=diagnostic_target_root_ids,
                private_completion_coverage=staged.complete_local_coverage_file_ids,
            )
            staged.staging_collision_coverage = partial.__cached_staging_collision_coverage.copy() \
                if partial.__cached_model is not None else {}
            staged.recent_live_transfer_snapshots = dict(partial.__transfer_retention.recent)
            staged.retained_stopped_transfer_snapshots = dict(partial.__transfer_retention.stopped)

        if defer_render:
            pair_build.render = render
        else:
            render(pair_build)
        return pair_build

    def render_authoritative_pair_if_current(self, pair_build: _AuthoritativePairBuild) -> None:
        """Skip a deferred render if input intake already invalidated its stage."""
        render = pair_build.render
        pair_build.render = None
        if render is not None and pair_build.invalidation_tokens == frozenset(self.__invalidations.tokens):
            render(pair_build)

    def authorize_authoritative_pair_delta(
            self, root_exists: Callable[[str], bool], pair_build: _AuthoritativePairBuild,
    ) -> bool:
        """Recheck staged source identity and live roots immediately before publication."""
        pair_id = pair_build.path_pair_id
        if not self.__same_source_bucket_by_identity(
                self.__local_files_by_pair.get(pair_id, {}), pair_build.previous_local_files,
        ) or self.__remote_files_by_pair.get(pair_id, {}) != pair_build.previous_remote_files:
            return False
        if frozenset(self.__invalidations.tokens) != pair_build.invalidation_tokens:
            return False
        if not self.__pair_delta_is_globally_safe(
                pair_id, pair_build.local_files, pair_build.remote_files,
                pair_build.unknown_local_path_pair_ids,
        ):
            return False
        previous_root_ids = set(pair_build.previous_local_files).union(pair_build.previous_remote_files)
        try:
            return all(root_exists(file_id) for file_id in previous_root_ids)
        except Exception:
            return False

    @staticmethod
    def __same_source_bucket_by_identity(
            current: object, previous: object,
    ) -> bool:
        """Compare a staged source bucket without descending into file trees."""
        if current is previous:
            return True
        if not isinstance(current, dict) or not isinstance(previous, dict) or \
                len(current) != len(previous):
            return False
        for file_id, source in previous.items():
            if file_id not in current or current[file_id] is not source:
                return False
        return True

    def adopt_authoritative_pair_delta(
            self, applied_model: Model, pair_build: _AuthoritativePairBuild,
            applied_invalidation_tokens: Optional[Set[int]] = None,
    ) -> None:
        """Commit staged pair authority only after the live model accepted it."""
        local_sources_changed = self.__replace_authoritative_pair_sources(pair_build)
        self.__record_local_inventory_after_pair_source_commit(
            pair_build.path_pair_id, local_sources_changed,
        )
        selected_root_ids = set(pair_build.previous_local_files).union(pair_build.previous_remote_files)
        selected_root_ids.update(pair_build.local_files)
        selected_root_ids.update(pair_build.remote_files)
        self.__transfer_retention.adopt(
            self.__progress_scope(selected_root_ids), pair_build.recent_live_transfer_snapshots,
            pair_build.retained_stopped_transfer_snapshots,
        )
        self.__cached_staging_collision_coverage = {
            file_id: complete for file_id, complete in self.__cached_staging_collision_coverage.items()
            if self.__file_id_path_pair_id(file_id) != pair_build.path_pair_id
        } | pair_build.staging_collision_coverage
        self.__lifecycle.unknown_pairs = set(pair_build.unknown_local_path_pair_ids)
        # A completed pair can regain authority without a full model render.
        self.__rendered_unknown_pairs = self.__rendered_unknown_pairs.intersection(self.__lifecycle.unknown_pairs)
        consumed_tokens = set(pair_build.invalidation_tokens)
        consumed_tokens.update(applied_invalidation_tokens or set())
        self.__invalidations.consume(consumed_tokens)
        self.__cached_model = applied_model if not self.__invalidations.tokens else None
        self.__invalidations.blocked_active.difference_update(
            selected_root_ids.difference(self.__invalidations.active_touched),
        )
        self.__invalidations.structural_blocked_active.difference_update(
            selected_root_ids.difference(self.__invalidations.active_touched),
        )

    def commit_authoritative_pair_sources_for_full_rebuild(
            self, pair_build: _AuthoritativePairBuild,
    ) -> bool:
        """Keep a final scan authoritative when its live delta is rejected."""
        pair_id = pair_build.path_pair_id
        if not self.__same_source_bucket_by_identity(
                self.__local_files_by_pair.get(pair_id, {}), pair_build.previous_local_files,
        ) or not self.__same_source_bucket_by_identity(
                self.__remote_files_by_pair.get(pair_id, {}), pair_build.previous_remote_files,
        ):
            self.request_rebuild()
            return False
        local_sources_changed = self.__replace_authoritative_pair_sources(pair_build)
        self.__record_local_inventory_after_pair_source_commit(
            pair_build.path_pair_id, local_sources_changed,
        )
        self.__lifecycle.unknown_pairs = set(pair_build.unknown_local_path_pair_ids)
        self.request_rebuild()
        return True

    def replace_completed_pair_sources_for_full_rebuild(
            self, path_pair_id: Optional[str], local_files: Optional[List[SystemFile]],
            remote_files: Optional[List[SystemFile]],
            unknown_local_path_pair_ids: Optional[Set[Optional[str]]],
            *, revalidated_model: Optional[Model] = None,
    ) -> bool:
        """Adopt both source and authority before deciding if the live render still matches.

        None preserves the standing side or overlay. Empty lists clear a side.
        A Remote completion never certifies Local inventory.
        """
        next_local = self.__completed_pair_bucket(path_pair_id, local_files, self.__local_files_by_pair)
        next_remote = self.__completed_pair_bucket(path_pair_id, remote_files, self.__remote_files_by_pair)
        next_unknown_local_path_pair_ids = set(self.__lifecycle.unknown_pairs) \
            if unknown_local_path_pair_ids is None else set(unknown_local_path_pair_ids)
        replacement = self.__capture_pair_replacement(
            path_pair_id, next_local, next_remote, next_unknown_local_path_pair_ids,
        )
        local_sources_changed = self.__replace_authoritative_pair_sources(replacement)
        if local_files is not None:
            self.__record_local_inventory_after_pair_source_commit(path_pair_id, local_sources_changed)
        self.__lifecycle.unknown_pairs = next_unknown_local_path_pair_ids
        if (revalidated_model is not None and self.__cached_model is revalidated_model
                and not self.__invalidations.tokens and local_files is None and unknown_local_path_pair_ids is None
                and not replacement.source_changes.replaced and not replacement.source_changes.missing
                and remote_files is not None and replacement.previous_remote_files == next_remote):
            return True
        self.request_rebuild()
        return False

    def __replace_authoritative_pair_sources(self, pair_build: _AuthoritativePairBuild) -> bool:
        """Replace one source bucket and maintain bounded global name counts."""
        pair_id = pair_build.path_pair_id
        previous_local = self.__local_files_by_pair.get(pair_id, {})
        previous_remote = self.__remote_files_by_pair.get(pair_id, {})
        breadcrumb = self.__render_trace.emitter
        root_shape_trace_enabled = _breadcrumb_effectively_enabled(
            breadcrumb, "scan.root_shape", "info",
        )
        local_source_changed = False
        if root_shape_trace_enabled:
            _record_root_shape_breadcrumb(
                breadcrumb,
                list(previous_remote.values()),
                True,
                "model_builder_pair",
                "model_builder",
                scanner_side="remote",
                progressive=True,
                phase="model_builder_pair_adoption_input",
                flow_id="model-builder:remote-pair",
            )
        old_sources = {
            file_id: previous_local.get(file_id) or previous_remote.get(file_id)
            for file_id in set(previous_local).union(previous_remote)
        }
        next_sources = {
            file_id: pair_build.local_files.get(file_id) or pair_build.remote_files.get(file_id)
            for file_id in set(pair_build.local_files).union(pair_build.remote_files)
        }
        for source in old_sources.values():
            if source is not None:
                remaining = self.__visibility.source_names.get(source.name, 0) - 1
                if remaining > 0:
                    self.__visibility.source_names[source.name] = remaining
                else:
                    self.__visibility.source_names.pop(source.name, None)
        for source in next_sources.values():
            if source is not None:
                self.__visibility.source_names[source.name] = self.__visibility.source_names.get(source.name, 0) + 1
        for local_file in previous_local.values():
            self.__visibility.adjust_local(local_file, pair_id, -1)
        for local_file in pair_build.local_files.values():
            self.__visibility.adjust_local(local_file, pair_id, 1)
        self.__local_sources.replace_pair(pair_id, pair_build.local_files)
        self.__replace_progress_sources(pair_build.source_changes)
        if pair_build.remote_files:
            self.__remote_files_by_pair[pair_id] = dict(pair_build.remote_files)
        else:
            self.__remote_files_by_pair.pop(pair_id, None)
        self.__mirror_final_credit.forget_missing(self.__local_file, self.__remote_file)
        affected_ids = set(old_sources).union(next_sources)
        for file_id in affected_ids:
            if not local_source_changed and \
                    previous_local.get(file_id) is not pair_build.local_files.get(file_id):
                local_source_changed = True
            self.__update_status_only_name_count(file_id)
            self.__update_active_only_name_count(file_id)
        if root_shape_trace_enabled:
            _record_root_shape_breadcrumb(
                breadcrumb,
                list(self.__remote_files_by_pair.get(pair_id, {}).values()),
                True,
                "model_builder_pair",
                "model_builder",
                scanner_side="remote",
                progressive=True,
                phase="model_builder_pair_adoption_committed",
                flow_id="model-builder:remote-pair",
            )
        if local_source_changed:
            self.__record_local_source_adoption(
                {pair_id: previous_local},
                {pair_id: pair_build.local_files},
                {pair_id: self.__local_files_by_pair.get(pair_id, {})},
                "authoritative_pair_commit",
            )
        return local_source_changed

    def has_pending_active_transfer_delta(self) -> bool:
        return self.__invalidations.has_active_inputs()

    def has_only_live_progress_inputs(self) -> bool:
        return self.__invalidations.only_live_progress()

    def has_only_live_progress_with_active_scan(self) -> bool:
        return self.__invalidations.only_live_progress_with_active_scan()

    def active_scan_repaint_roots(self, *, fresh: bool) -> frozenset[str]:
        """Identify a scan and its next poll without consuming invalidations."""
        changes = self.__invalidations
        keys = changes.active_touched | changes.status_touched
        if (not changes.only_live_progress_with_active_scan() or not changes.active_touched
                or changes.status_regressed or (changes.status_touched and not fresh)
                or changes.structural_blocked_active.intersection(keys)
                or any(token != self.__repaint_scan_token for token, (reason, _) in changes.tokens.items()
                       if reason == MODEL_BUILDER_INVALIDATION_ACTIVE_FILES)
                or not self.__active_transfer_delta_global_state_is_safe(keys)):
            return frozenset()
        return frozenset(keys)

    def can_publish_during_rebuild(self, key: str) -> bool:
        """A requested refresh is still due, but neither scan nor lifecycle inputs changed."""
        changes = self.__invalidations
        pair = self.__file_id_path_pair_id(key)
        return (
            changes.reasons == {MODEL_BUILDER_INVALIDATION_EXPLICIT, MODEL_BUILDER_INVALIDATION_LFTP_STATUSES}
            and key in changes.status_touched and key not in changes.status_regressed
            and key not in changes.structural_blocked_active
            # A change in scan authority must be rendered first. A continuing
            # gap elsewhere in the pair cannot invalidate the same job receipt.
            and (pair not in self.__lifecycle.unknown_pairs or pair in self.__rendered_unknown_pairs)
            and self.__active_transfer_delta_global_state_is_safe({key})
        )

    def has_only_pending_active_transfer_delta(self) -> bool:
        return self.__invalidations.only_active_inputs()

    def retain_initial_pget_measurement(self, row: TransferStatus) -> None:
        recent = self.__transfer_retention.recent
        recent[row.file_id] = replace(recent[row.file_id], measurement=row.total_transfer_state)

    def continuing_regular_counter(self, row: TransferStatus, prior: TransferStatus, shown: ModelFile, *,
                                   retiring_peer: bool = False) -> bool:
        key = row.file_id
        return (self.__lftp_statuses.get(key) is row and self.__invalidations.regular_rebuild(key, retiring_peer=retiring_peer)
                and self.__active_transfer_delta_global_state_is_safe({key}) and self.__live_progress_sources().continues(
                    row, prior, shown, self.__pget_local_source(key, key), self.__transfer_retention.recent.get(key)))

    @property
    def __pending_invalidation_tokens(self) -> dict[int, tuple[str, frozenset[str] | None]]:
        return self.__invalidations.tokens

    def __split_running_transfer_state(
            self, file_id: str, status: TransferStatus, remote: Optional[SystemFile],
            local: Optional[SystemFile], source: _TransferState,
    ) -> _TransferState:
        _, previous = self.__transfer_retention.resolve_checkpoint(file_id, status.file_id, status.id, status.type, source.size_local)
        if status.type is TransferKind.SEGMENTED and source.size_local is None and source.percent_local is None:
            previous = LiveProgressSources.counterless_pget(previous, status, remote, self.__active_sources.roots.get(file_id))
        resumed = self.__startup_progress.entries.get(file_id)
        resumed_bytes = resumed.stage_bytes if resumed is not None and resumed.matches_source(remote) and \
            status.file_id == file_id and status.type == TransferKind.FOLDER_WORK and resumed.job_id == status.id else 0
        transfer = project_transfer(
            source, remote, local, previous, status.id, status.type,
            self.__fresh_checkpoint_bytes(file_id, remote, local, source),
            self.__running_mirror_final_bytes(file_id, remote, status),
            resumed_bytes=resumed_bytes, counted_stage_bytes=resumed.counted_stage_bytes if resumed else 0,
        )
        if (resumed_bytes and resumed is not None and resumed.queued_final_bytes and not resumed.positive_counter_seen
                and source.size_local in (None, 0) and file_id not in self.__cached_staging_collision_coverage):
            return transfer_with_root_bytes(
                transfer, remote.size, max(transfer.size_local or 0, resumed_bytes + resumed.queued_final_bytes),
            )
        return transfer

    def __project_running_overlay_transfer(
            self, file_id: str, status: TransferStatus, remote: Optional[SystemFile],
            local: Optional[SystemFile],
    ) -> tuple[_TransferState, _TransferState]:
        source = read_transfer_state(status.total_transfer_state)
        selected = self.__resolve_root_transfer_state(
            file_id, file_id, remote, local, status, LiveTransferObservation(status, status.file_id, source),
            is_stopped=False,
        )
        return selected.displayed or source, source

    def __live_progress_sources(self) -> LiveProgressSources:
        return LiveProgressSources(self.__lftp_statuses, self.__remote_file, self.__local_file, self.__is_stopped_file)

    def build_read_only_lftp_root_counter_overlays(
            self, known_root_file_ids: Set[str] | Callable[[str], bool],
            display_transfer_safe: Optional[Callable[[str], bool]] = None,
            *, selected: Set[str] | None = None,
    ) -> Optional[dict[str, ActiveProgressOverlay]]:
        """Normalize fresh LFTP root counters without consuming invalidations."""
        root_ids = set(self.__invalidations.status_touched)
        if selected is not None:
            if not selected.issubset(root_ids):
                return None
            root_ids = set(selected)
        if not root_ids or self.__invalidations.structural_blocked_active.intersection(root_ids) or \
                not known_roots(root_ids, known_root_file_ids):
            return None
        projected, _ = self.__live_progress_sources().project(
            root_ids, self.__project_running_overlay_transfer, display_transfer_safe, retain_receipts=False,
        )
        return projected.overlays if projected is not None else None

    def record_read_only_lftp_root_counter_overlays(self, overlays: dict[str, ActiveProgressOverlay]) -> bool:
        receipts = self.__live_progress_sources().published_receipts(overlays)
        if receipts is None:
            return False
        for receipt in receipts:
            self.__store_recent_live_transfer_snapshot(*receipt)
        return True

    def build_active_progress_overlays(
            self, known_root_file_ids: Set[str] | Callable[[str], bool],
            display_transfer_safe: Optional[Callable[[str], bool]] = None,
    ) -> Optional[dict[str, ActiveProgressOverlay]]:
        root_ids = self.__invalidations.overlay_roots(known_root_file_ids, self.__active_transfer_delta_global_state_is_safe)
        if root_ids is None:
            return None
        projected, outcome = self.__live_progress_sources().project(
            root_ids, self.__project_running_overlay_transfer, display_transfer_safe,
        )
        self.__invalidations.overlay_admission = outcome
        if projected is None:
            return None
        for receipt in projected.receipts:
            self.__store_recent_live_transfer_snapshot(*receipt)
        return projected.overlays

    def active_progress_overlay_admission_outcome(self) -> str:
        """Return the last fixed, identity-free overlay admission outcome."""
        return self.__invalidations.overlay_admission

    def adopt_active_progress_overlays(self, applied_model: Optional[Model] = None) -> None:
        """Commit only the consumed status invalidation after projection."""
        preserve_active_scan = MODEL_BUILDER_INVALIDATION_ACTIVE_FILES in self.__invalidations.reasons and \
            bool(self.__invalidations.deferred_active)
        try:
            tracer = getattr(self, "_ModelBuilder__numeric_progress_trace", None)
            if tracer is not None and preserve_active_scan:
                for file_id in islice(self.__invalidations.deferred_active, 8):
                    digest = opaque_trace_correlation(file_id)
                    if tracer.numeric_subject_selected(digest):
                        tracer.record_numeric(digest, "builder", {
                            "overlay_deferred": True, "builder_cache_present": self.__cached_model is not None,
                            **self.__render_trace.context.get("input_provenance", {}),
                        })
        except Exception:
            pass
        if applied_model is not None and not preserve_active_scan:
            self.__cached_model = applied_model
        self.__invalidations.consume_overlay(preserve_active_scan=preserve_active_scan)

    def unknown_local_path_pair_ids_snapshot(self) -> frozenset[Optional[str]]:
        """Return the derived unknown-pair overlay without transferring ownership."""
        return frozenset(self.__lifecycle.unknown_pairs)

    def has_only_pending_unknown_local_path_pairs(self) -> bool:
        """Whether the derived safety overlay is the only pending render input."""
        return self.__invalidations.reasons == {
            MODEL_BUILDER_INVALIDATION_UNKNOWN_LOCAL_PAIRS,
        }

    def active_transfer_delta_diagnostics(
            self, root_file_ids: Optional[Set[str]] = None,
            status_missing_provenance: Optional[dict[str, object]] = None,
    ) -> dict[str, object]:
        return self.__invalidations.diagnostics(root_file_ids, status_missing_provenance,
                                                globally_safe=self.__active_transfer_delta_global_state_is_safe)

    def active_transfer_delta_poll_decision_diagnostics(self) -> dict[str, object]:
        return self.__invalidations.poll_receipt()

    def active_transfer_delta_file_ids(
            self, known_root_file_ids: Set[str] | Callable[[str], bool], *,
            status_match_evidence: Optional[Callable[[str, Optional[str]], Mapping[str, object]]] = None,
    ) -> Optional[set[str]]:
        return self.__invalidations.select_roots(
            known_root_file_ids, status_match_evidence=status_match_evidence,
            statuses=self.__lftp_statuses, stopped=self.__lifecycle.stopped,
            root_pair=lambda file_id: getattr(self.__remote_file(file_id) or self.__local_file(file_id)
                                              or self.__active_sources.roots.get(file_id), "path_pair_id", None),
            globally_safe=self.__active_transfer_delta_global_state_is_safe,
        )

    def build_active_transfer_roots(
            self, root_file_ids: Set[str], timing: Optional[Callable[[str, int], None]] = None,
    ) -> _ActiveTransferRootBuild:
        """Build only existing roots whose live transfer inputs changed.

        The sibling API intentionally filters by canonical root id rather
        than path pair.  A pair may legitimately contain multiple roots (and
        path-pair names can repeat), so widening to a pair would defeat the
        bounded work guarantee.
        """
        input_revision = self.__invalidations.next_token

        def timed(phase: str, started_ns: int) -> None:
            if timing is not None:
                try:
                    timing(phase, max(0, (time.monotonic_ns() - started_ns) // 1_000_000))
                except Exception:
                    pass

        started_ns = time.monotonic_ns() if timing is not None else 0
        partial = self.__new_partial_builder()
        selected_pair_ids = {
            self.__file_id_path_pair_id(file_id) for file_id in root_file_ids
        }
        distinct_pairs = len(selected_pair_ids) == len(root_file_ids)
        timed("selected_pair", started_ns)
        started_ns = time.monotonic_ns() if timing is not None else 0

        def selected_sources(
                buckets: Mapping[Optional[str], dict[str, SystemFile]],
        ) -> dict[Optional[str], dict[str, SystemFile]]:
            selected = {}
            for pair_id in selected_pair_ids:
                files = buckets.get(pair_id)
                if not files:
                    continue
                if distinct_pairs and len(root_file_ids) < len(files):
                    matches = [file_id for file_id in root_file_ids if file_id in files]
                    if len(matches) <= 1:
                        selected[pair_id] = {file_id: files[file_id] for file_id in matches}
                        continue
                # Preserve scanner order where more than one source can match.
                selected[pair_id] = {file_id: file for file_id, file in files.items() if file_id in root_file_ids}
            return selected

        partial.__local_sources.replace_snapshot(selected_sources(self.__local_files_by_pair))
        partial.__transient_final_sources = {
            key: source for key, source in self.__transient_final_sources.items() if key in root_file_ids
        }
        partial.__remote_files_by_pair = selected_sources(self.__remote_files_by_pair)
        partial.__active_sources.roots = {
            file_id: file for file_id, file in self.__active_sources.roots.items()
            if file_id in root_file_ids
        }
        partial.__active_sources.file_ids = set()
        for active_file in partial.__active_sources.roots.values():
                collect_active_file_ids(active_file, partial.__active_sources.file_ids)
        root_plan = RootRenderPlan(self.__remote_files_by_pair)
        partial.__lftp_statuses = {
            file_id: status for file_id, status in self.__lftp_statuses.items()
            if file_id in root_file_ids or (
                file_id in self.__current_child_ownership and
                root_plan.status_owner(status) in root_file_ids
            )
        }
        partial.__ambiguous_lftp_status_file_ids = {
            file_id for file_id in self.__ambiguous_lftp_status_file_ids
            if file_id in root_file_ids
        }
        self.__copy_partial_projection_inputs(partial, root_file_ids, self.__lifecycle.unknown_pairs)
        timed("global_copy", started_ns)
        started_ns = time.monotonic_ns() if timing is not None else 0
        self.__stage_checkpoint_invalidations(partial)
        built_model = partial.build_model()
        timed("partial_build", started_ns)
        return _ActiveTransferRootBuild(
            input_revision=input_revision,
            model=built_model,
            recent_live_transfer_snapshots=dict(partial.__transfer_retention.recent),
            retained_stopped_transfer_snapshots=dict(partial.__transfer_retention.stopped),
        )

    def set_startup_folder_progress(
            self, file_id: str, source: SystemFile, fingerprint: str, stage_bytes: int, *,
            queued_final_bytes: int = 0, counted_stage_bytes: int = 0,
    ) -> None:
        if self.__startup_progress.install(
                file_id, source, fingerprint, stage_bytes, queued_final_bytes=queued_final_bytes,
                current=self.__remote_file(file_id), stopped=file_id in self.__lifecycle.stopped,
                counted_stage_bytes=counted_stage_bytes):
            self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_LFTP_STATUSES, {file_id})

    def has_startup_folder_final_progress(self) -> bool:
        return self.__startup_progress.has_final_bytes()

    def revoke_changed_startup_folder_final_progress(self, changed_roots: set[tuple[Optional[str], str]]) -> None:
        if revoked := self.__startup_progress.revoke_final_bytes(changed_roots):
            self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_LFTP_STATUSES, revoked)

    def rebind_startup_folder_progress_sources(
            self, accepted_root: Callable[[Optional[str], str], Optional[tuple[SystemFile, str]]],
    ) -> None:
        for file_id in self.__startup_progress.rebind(accepted_root, self.__remote_file):
            self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_LFTP_STATUSES, {file_id})

    def confirm_startup_folder_progress(self, file_id: str, status: TransferStatus) -> None:
        if self.__startup_progress.confirm_job(file_id, status):
            self.__transfer_retention.revoked.pop(file_id, None)

    def clear_startup_folder_progress(self, file_id: str) -> None:
        if self.__startup_progress.discard(file_id):
            self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_LFTP_STATUSES, {file_id})

    def __observe_startup_folder_jobs(self) -> None:
        gone, retired_recent = self.__startup_progress.observe_jobs(self.__lftp_statuses, self.__ambiguous_lftp_status_file_ids)
        for file_id in gone:
            self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_LFTP_STATUSES, {file_id})
        for file_id in retired_recent:
            self.__transfer_retention.recent.evict_root(file_id)

    def set_lftp_statuses(self, lftp_statuses: List[TransferStatus], *,
                          retired_final_folder_file_ids: Iterable[str] = ()) -> None:
        started_at = begin_optional_duration(self.__performance_diagnostics, DURATION_MODEL_BUILDER_SET_LFTP_STATUSES)
        try:
            prev_lftp_statuses = self.__lftp_statuses
            prev_ambiguous_lftp_status_file_ids = self.__ambiguous_lftp_status_file_ids
            # A status poll is authoritative only when it supplies one
            # unambiguous row per root.  Do not collapse duplicate raw rows
            # into a dict: the last row is not evidence that it supersedes
            # the first, and choosing it would let full reconciliation
            # publish an arbitrary counter/state after direct projection has
            # correctly rejected the same input.
            status_counts: dict[str, int] = {}
            for file in lftp_statuses:
                status_counts[file.file_id] = status_counts.get(file.file_id, 0) + 1
            self.__ambiguous_lftp_status_file_ids = {
                file_id for file_id, count in status_counts.items() if count > 1
            }
            self.__lftp_statuses = {
                file.file_id: PendingMeasurement.accept(file, prev_lftp_statuses.get(file.file_id)) for file in lftp_statuses
                if status_counts[file.file_id] == 1
            }
            self.__pget_display.reconcile_jobs(self.__lftp_statuses)
            self.__observe_startup_folder_jobs()
            # A Queue/Stop lifecycle can observe the previous RUNNING row for
            # one final poll.  Only a different (id, type) proves the new
            # lifecycle is current and may publish fresh snapshots again.
            for file_id, revoked_identity in list(self.__transfer_retention.revoked.items()):
                status = self.__lftp_statuses.get(file_id)
                if status is not None and (status.id, status.type.value) != revoked_identity:
                    self.__transfer_retention.revoked.pop(file_id, None)
            # A duplicate poll is not a status retirement.  It is an
            # ambiguous replacement, so do not let a previously published
            # live snapshot silently become the full-build fallback.
            self.__transfer_retention.discard_roots(self.__ambiguous_lftp_status_file_ids)
            # Invalidate the cache
            if retired_final_folder_file_ids or self.__lftp_statuses != prev_lftp_statuses or \
                    self.__ambiguous_lftp_status_file_ids != prev_ambiguous_lftp_status_file_ids:
                touched_file_ids = set(retired_final_folder_file_ids) | {
                    file_id for file_id in set(prev_lftp_statuses).union(self.__lftp_statuses).union(
                        prev_ambiguous_lftp_status_file_ids,
                        self.__ambiguous_lftp_status_file_ids,
                    )
                    if prev_lftp_statuses.get(file_id) != self.__lftp_statuses.get(file_id) or \
                    (file_id in prev_ambiguous_lftp_status_file_ids) != \
                    (file_id in self.__ambiguous_lftp_status_file_ids)
                }
                self.__invalidations.status_regressed.update({
                    file_id for file_id in touched_file_ids
                    if prev_lftp_statuses.get(file_id) is not None and
                    prev_lftp_statuses[file_id].state == TransferStatus.State.RUNNING and
                    (self.__lftp_statuses.get(file_id) is None or
                     self.__lftp_statuses[file_id].state != TransferStatus.State.RUNNING)
                })
                for file_id in touched_file_ids:
                    self.__update_status_only_name_count(file_id)
                self.__invalidate_cache(
                    MODEL_BUILDER_INVALIDATION_LFTP_STATUSES,
                    touched_file_ids,
                )
        finally:
            finish_optional_duration(self.__performance_diagnostics, DURATION_MODEL_BUILDER_SET_LFTP_STATUSES, started_at)

    def __pget_local_source(self, file_id: str, root_file_id: str) -> SystemFile | None:
        return self.__active_sources.roots.get(root_file_id) or self.__local_file(file_id)

    def __promote_recent_live_pget_snapshot_to_display_floor(
            self, file_id: str, root_file_id: str, snapshot: _RecentLiveTransferSnapshot, raw: _TransferState | None,
    ) -> None:
        status = self.__lftp_statuses.get(root_file_id)
        remote, local = self.__remote_file(file_id), self.__pget_local_source(file_id, root_file_id)
        self.__pget_display.observe(file_id, snapshot, raw, status=status, remote=remote, local=local,
                                    stopped=self.__is_stopped_file(file_id, remote, local, status))

    def set_persisted_display_progress_floors(self, floors: Mapping[str, Floor]) -> None:
        self.__pget_display.install(floors, self.__lifecycle.stopped)

    def persisted_display_progress_floors(self) -> dict[str, Floor]:
        return self.__pget_display.harvest(self.__lftp_statuses, self.__transfer_retention,
                                           stopped_files=self.__lifecycle.stopped, stopped=self.__is_stopped_file,
                                           remote_for=self.__remote_file, local_for=self.__pget_local_source)

    def __apply_persisted_display_progress_floor(
            self, file_id: str, state: _TransferState, raw: _TransferState,
            remote: SystemFile | None, local: SystemFile | None, status: TransferStatus | None,
    ) -> _TransferState:
        if local is None and status is not None:
            local = self.__active_sources.roots.get(status.file_id)
        return self.__pget_display.apply(file_id, state, raw, remote, local, status, self.__transfer_retention)

    def evict_ambiguous_lftp_status_snapshots(self, file_ids: Set[str]) -> None:
        """Retire live floors for raw status roots rejected before intake.

        The updater may discard malformed status-only rows before calling
        ``set_lftp_statuses``.  If those rows were duplicated, the builder
        must still fail closed rather than treating the resulting empty
        status list as ordinary status retirement and reusing a stale floor.
        """
        ambiguous_file_ids = {
            file_id for file_id in file_ids if isinstance(file_id, str)
        }
        if not ambiguous_file_ids:
            return
        for file_id in ambiguous_file_ids:
            self.clear_startup_folder_progress(file_id)
        if self.__transfer_retention.discard_roots(ambiguous_file_ids):
            self.__invalidate_cache(
                MODEL_BUILDER_INVALIDATION_LFTP_STATUSES,
                touched_lftp_root_file_ids=ambiguous_file_ids,
                affected_file_ids=ambiguous_file_ids,
            )

    def evict_recent_live_transfer_snapshots_missing_roots(self, active_root_file_ids: Set[str]) -> None:
        removed = False
        for file_id, snapshot in list(self.__transfer_retention.recent.items()):
            if snapshot.root_file_id in active_root_file_ids:
                continue
            root_status = self.__lftp_statuses.get(snapshot.root_file_id)
            if self.__is_stopped_file(file_id) or self.__is_stopped_file(snapshot.root_file_id, status=root_status):
                continue
            self.__transfer_retention.recent.pop(file_id, None)
            removed = True
        if removed:
            self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_LFTP_STATUSES)

    def evict_recent_live_transfer_snapshots_for_completed_file_ids(
            self, completed_file_ids: Set[str],
            preserve_file_ids: Optional[Set[str]] = None,
            retired_job_identities: Optional[Mapping[str, tuple[int, str]]] = None,
            release_resumable_checkpoint_file_ids: Optional[Set[str]] = None,
    ) -> None:
        """Discard live progress only after an authoritative completion handoff.

        A fresh LFTP status can disappear before a local scan catches up with
        its final checkpoint. That disappearance is distinct from ordinary
        transient status loss, whose snapshots remain available until local
        scan evidence catches up. The completion handoff supplies canonical
        file ids, so it can safely evict just those live snapshots without
        affecting stopped-transfer floors or unrelated roots. A root that is
        still represented by a live Model overlay may be preserved by the
        caller so this handoff cannot discard a just-published direct counter.
        ``retired_job_identities=None`` preserves the legacy compatibility
        behavior; a supplied mapping, including ``{}``, requires identity
        evidence and fails closed when that evidence is unavailable.
        """
        handoffs = completed_snapshot_handoffs(completed_file_ids, retired_job_identities)
        if not handoffs or not self.__transfer_retention.recent:
            return
        root_snapshots: dict[str, _RecentLiveTransferSnapshot] = {}
        for snapshot in self.__transfer_retention.recent.values():
            root_snapshots.setdefault(snapshot.root_file_id, snapshot)
        canonical_claims_by_legacy_root = None
        preserved_file_ids = {
            file_id for file_id in (preserve_file_ids or set())
            if isinstance(file_id, str)
        }
        release_checkpoint_file_ids = {
            file_id for file_id in (release_resumable_checkpoint_file_ids or set())
            if isinstance(file_id, str)
        }
        retired_identities_by_root: dict[str, set[tuple[int, str]]] = {}
        for completed_file_id, identity in handoffs.items():
            _, snapshot = self.__resolve_transfer_snapshot(
                root_snapshots, completed_file_id, completed_file_id,
            )
            if snapshot is None:
                continue
            root_file_id = snapshot.root_file_id
            if completed_file_id in preserved_file_ids or root_file_id in preserved_file_ids:
                continue
            if root_file_id != completed_file_id or self.__file_id_path_pair_id(completed_file_id) is None:
                if canonical_claims_by_legacy_root is None:
                    canonical_claims_by_legacy_root = self.__completion_snapshot_canonical_claims(completed_file_ids)
                if canonical_claims_by_legacy_root.get(root_file_id) != {completed_file_id}:
                    continue
            expected = retired_identities_by_root.setdefault(root_file_id, set())
            if identity is not None:
                expected.add(identity)

        preserved_jobs = {key: job for key, job in handoffs.items()
                          if key in preserved_file_ids and job is not None}
        if self.__transfer_retention.retire_snapshots(
                retired_identities_by_root, preserved_jobs, release_checkpoint_file_ids,
                self.__is_pending_staging_pget_snapshot,
        ):
            self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_LFTP_STATUSES)

    def recent_live_transfer_snapshot_identities(
            self, file_ids: Set[str],
    ) -> dict[str, tuple[int, str]]:
        """Return completion identity evidence before status replacement."""
        identities: dict[str, tuple[int, str]] = {}
        for file_id in file_ids:
            _, snapshot = self.__transfer_retention.resolve_recent(file_id, file_id)
            if snapshot is not None:
                identity = completion_job_identity((snapshot.lftp_job_id, snapshot.lftp_job_type))
                if identity is not None:
                    identities[file_id] = identity
        return identities

    def __is_pending_staging_pget_snapshot(
            self, file_id: str, snapshot: _RecentLiveTransferSnapshot,
    ) -> bool:
        """Whether a retired PGET snapshot still guards incomplete staging."""
        if type(snapshot.lftp_job_id) is not int or snapshot.lftp_job_id < 0 or \
                snapshot.lftp_job_type != TransferKind.SEGMENTED.value:
            return False
        current_status = self.__lftp_statuses.get(snapshot.root_file_id) or self.__lftp_statuses.get(file_id)
        if current_status is not None and (
                current_status.id, current_status.type.value,
        ) != (snapshot.lftp_job_id, snapshot.lftp_job_type):
            return False
        source_unavailable = False
        for candidate_id in (file_id, snapshot.root_file_id):
            remote = self.__remote_file(candidate_id)
            local = self.__active_sources.roots.get(candidate_id) or self.__local_file(candidate_id)
            if remote is None or local is None or not getattr(local, "is_staging", False):
                source_unavailable = source_unavailable or remote is None or local is None
                continue
            if self.__is_stopped_file(candidate_id, remote, local):
                return False
            if not local.is_dir and local.size == 0:
                # A zero-byte staging scan is the explicit reset boundary;
                # retaining the retired floor would resurrect the old job.
                return False
            return not effective_local_covers_completion(remote, local)
        # Completion/reset evidence is not available yet. Keep the retired
        # same-job floor until an authoritative source supplies either proof.
        return source_unavailable

    def owns_folder_progress(self, file_id: str, identity: tuple[int, str], overlay: ActiveProgressOverlay) -> bool:
        """Distinguish a stale zero base from the live job explicitly reporting zero."""
        status = self.__lftp_statuses.get(file_id)
        if (status is None or (status.id, status.type.value) != identity or self.__stop_status(file_id, status)
                or (status.total_transfer_state.size_local or 0) <= 0):
            return False
        current = self.__transfer_retention.freeze_folder(file_id, self.__remote_file(file_id), status, stopping=True)
        return current is not None and current.size_local == overlay.transferred_size

    def transition_folder_progress(self, file_id: str, stopping: bool) -> None:
        remote = self.__remote_file(file_id)
        handoff = self.__transfer_retention.freeze_folder(
            file_id, remote, self.__lftp_statuses.get(file_id), stopping=stopping,
        )
        self.evict_transfer_progress_for_lifecycle({file_id})
        if handoff is not None:
            self.__transfer_retention.stopped[file_id] = handoff

    def stopped_folder_source(self, file_id: str) -> SystemFile | None:
        remote = self.__remote_file(file_id)
        frozen = self.__transfer_retention.freeze_folder(file_id, remote, None, stopping=False)
        return remote if frozen is not None else None

    def evict_transfer_progress_for_lifecycle(self, file_ids: Set[str], *, queued: ModelFile | None = None) -> None:
        """Revoke even same-source snapshots so they cannot recreate a retired progress floor."""
        if not file_ids:
            return
        previous_refresh = self.__mirror_refresh
        self.__mirror_refresh = previous_refresh.revoke(file_ids)
        if changed := previous_refresh.refreshing - self.__mirror_refresh.refreshing:
            self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_LOCAL_FILES, affected_file_ids=changed)
        for file_id in file_ids:
            status = self.__lftp_statuses.get(file_id)
            if status is not None and status.state == TransferStatus.State.RUNNING:
                self.__transfer_retention.revoked[file_id] = (status.id, status.type.value)
                if not isinstance(status, PendingMeasurement):
                    self.__lftp_statuses[file_id] = PendingMeasurement(status)
        removed = self.__discard_progress(file_ids)
        for file_id in file_ids:
            self.clear_startup_folder_progress(file_id)
        cached = self.__cached_model
        if (not removed and queued is not None and queued.fresh_queue and not queued.is_dir
                and file_ids == {queued.file_id} and cached is not None
                and not self.__invalidations.tokens and cached.has_root_file(queued.file_id)
                and cached.get_file(queued.file_id) == queued):
            # Fence prepared renders even though the accepted intent is already visible.
            self.__invalidations.next_token += 1
            return
        if removed or any(key in self.__lftp_statuses or key in self.__invalidations.active_touched for key in file_ids):
            self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_LFTP_STATUSES, affected_file_ids=file_ids)

    def __completion_snapshot_canonical_claims(
            self,
            completed_file_ids: Set[str],
    ) -> dict[str, set[str]]:
        """Build one completion-local census of canonical legacy-alias claims."""
        authoritative_file_ids = completed_file_ids.union(
            self.__active_sources.roots, self.__lftp_statuses, self.__lifecycle.stopped,
            *self.__local_files_by_pair.values(), *self.__remote_files_by_pair.values(),
        )
        candidate_file_ids = set(authoritative_file_ids)
        for snapshots in (self.__transfer_retention.recent, self.__transfer_retention.stopped):
            for file_id, snapshot in snapshots.items():
                candidate_file_ids.add(file_id)
                if self.__file_id_path_pair_id(snapshot.root_file_id) is not None:
                    candidate_file_ids.add(snapshot.root_file_id)

        claims_by_legacy_root: dict[str, set[str]] = {}
        for file_id in candidate_file_ids:
            path_pair_id = self.__file_id_path_pair_id(file_id)
            if path_pair_id is None:
                if file_id in authoritative_file_ids:
                    claims_by_legacy_root.setdefault(file_id, set()).add(file_id)
                continue
            aliases = self.__candidate_snapshot_root_aliases(file_id)
            if len(aliases) < 2:
                continue
            claims_by_legacy_root.setdefault(aliases[-1], set()).add(file_id)
        return claims_by_legacy_root

    def set_downloaded_files(self, downloaded_files: Set[str]) -> Optional[int]:
        prev_downloaded_files = self.__lifecycle.downloaded
        self.__lifecycle.downloaded = set(downloaded_files)
        # Invalidate the cache
        if self.__lifecycle.downloaded != prev_downloaded_files:
            changed_file_ids = set(self.__lifecycle.downloaded or set())
            changed_file_ids.update(prev_downloaded_files or set())
            changed_file_ids = {
                file_id for file_id in changed_file_ids
                if (file_id in (self.__lifecycle.downloaded or set())) !=
                (file_id in (prev_downloaded_files or set()))
            }
            return self.__invalidate_cache(
                MODEL_BUILDER_INVALIDATION_DOWNLOADED_FILES,
                affected_file_ids=changed_file_ids,
            )
        return None

    def set_unknown_local_path_pair_ids(
            self, path_pair_ids: Set[Optional[str]], *, standing_local_progress_model: Optional[Model] = None,
    ) -> None:
        """Keep persisted markers from becoming Deleted while local evidence is incomplete."""
        normalized = set(path_pair_ids)
        previous = self.__lifecycle.unknown_pairs
        if normalized == previous:
            return
        added = normalized.difference(previous)
        removed = previous.difference(normalized)
        self.__lifecycle.unknown_pairs = normalized
        cached_model = self.__cached_model
        if cached_model is None and not removed and len(added) == 1 and standing_local_progress_model is not None:
            # A Remote refresh can invalidate Queue authority while leaving
            # the running mirror's current presentation eligible for the
            # normal active delta. ModelUpdater supplies the published view
            # under the model lock only when Local authority is still current.
            if self.__has_same_running_mirror_delta(next(iter(added)), standing_local_progress_model):
                cached_model = standing_local_progress_model
        # Queue safety and model summaries read this overlay directly.  An
        # added pair requires a rebuild when it hides a Deleted root or when
        # local and active roots exist for it and trusted-final merging can change.
        added_hides_deleted = cached_model is not None and any(
            (model_file := cached_model.get_file(file_id)).path_pair_id in added and
            model_file.state == ModelFile.State.DELETED
            for file_id in cached_model.get_file_ids()
        )
        added_has_local_active_root = cached_model is not None and any(
            file_id in self.__active_sources.roots
            for path_pair_id in added
            for file_id in self.__local_files_by_pair.get(path_pair_id, {})
        )
        if cached_model is None or removed or added_hides_deleted or added_has_local_active_root:
            self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_UNKNOWN_LOCAL_PAIRS)

    def __has_same_running_mirror_delta(self, path_pair_id: Optional[str], model: Model) -> bool:
        if not self.__invalidations.reasons or not self.__invalidations.reasons <= {
                MODEL_BUILDER_INVALIDATION_ACTIVE_FILES, MODEL_BUILDER_INVALIDATION_LFTP_STATUSES,
        }:
            return False
        touched = self.__invalidations.active_touched | self.__invalidations.status_touched
        if len(touched) != 1:
            return False
        file_id = next(iter(touched))
        status = self.__lftp_statuses.get(file_id)
        staged = self.__active_sources.roots.get(file_id)
        if status is None or status.path_pair_id != path_pair_id or staged is None or not staged.is_dir or \
                status.type != TransferKind.FOLDER_WORK or status.state != TransferStatus.State.RUNNING or \
                self.__transfer_retention.revoked_identity(file_id, status.id, status.type.value):
            return False
        size = getattr(status.total_transfer_state, "size_local", None)
        if type(size) is not int or size <= 0:
            return False
        published, owner = model.published_file_with_job_identity(file_id)
        return published is not None and owner == (status.id, status.type.value) and \
            published.path_pair_id == path_pair_id and published.is_dir and \
            published.state == ModelFile.State.DOWNLOADING and published.is_stoppable and \
            bool(published.transferred_size) and \
            not (published.explicitly_stopped or published.final_move_pending or published.final_move_succeeded)

    def set_downloaded_timestamps(self, downloaded_timestamps: Dict[str, float]) -> None:
        previous = self.__lifecycle.downloaded_timestamps
        self.__lifecycle.downloaded_timestamps = dict(downloaded_timestamps)
        if self.__lifecycle.downloaded_timestamps != previous:
            self.__downloaded_timestamp_overlay_generation += 1
            changed_file_ids = {
                file_id for file_id in set(previous).union(self.__lifecycle.downloaded_timestamps)
                if previous.get(file_id) != self.__lifecycle.downloaded_timestamps.get(file_id)
            }
            self.__invalidate_cache(
                MODEL_BUILDER_INVALIDATION_DOWNLOADED_TIMESTAMPS,
                affected_file_ids=changed_file_ids,
            )

    @property
    def downloaded_timestamp_overlay_generation(self) -> int:
        return self.__downloaded_timestamp_overlay_generation

    def set_extract_statuses(self, extract_statuses: List[ExtractStatus]) -> None:
        prev_extract_statuses = self.__lifecycle.extract_statuses
        self.__lifecycle.extract_statuses = {
            self.__extract_status_key(status): status for status in extract_statuses
        }
        # Invalidate the cache
        if self.__lifecycle.extract_statuses != prev_extract_statuses:
            self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_EXTRACT_STATUSES)

    def set_extracted_files(self, extracted_files: Set[str]) -> None:
        prev_extracted_files = self.__lifecycle.extracted
        self.__lifecycle.extracted = set(extracted_files)
        # Invalidate the cache
        if self.__lifecycle.extracted != prev_extracted_files:
            self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_EXTRACTED_FILES)

    def set_stopped_files(self, stopped_files: Set[str]) -> None:
        started_at = begin_optional_duration(self.__performance_diagnostics, DURATION_MODEL_BUILDER_SET_STOPPED_FILES)
        try:
            prev_stopped_files = self.__lifecycle.stopped
            self.__lifecycle.stopped = set(stopped_files)
            for file_id in self.__lifecycle.stopped:
                self.__pget_display.floors.pop(file_id, None)
                self.clear_startup_folder_progress(file_id)
            self.__transfer_retention.sweep_recent(self.__lftp_statuses, self.__stop_status)
            # Invalidate the cache
            if self.__lifecycle.stopped != prev_stopped_files:
                self.__invalidate_cache(
                    MODEL_BUILDER_INVALIDATION_STOPPED_FILES,
                    affected_file_ids=self.__lifecycle.stopped.symmetric_difference(prev_stopped_files),
                )
        finally:
            finish_optional_duration(self.__performance_diagnostics, DURATION_MODEL_BUILDER_SET_STOPPED_FILES, started_at)

    def set_move_failed_files(self, move_failed_files: Set[str]) -> Optional[int]:
        previous = self.__lifecycle.move_failed
        self.__lifecycle.move_failed = set(move_failed_files)
        if self.__lifecycle.move_failed != previous:
            changed_file_ids = self.__lifecycle.move_failed.symmetric_difference(previous)
            return self.__invalidate_cache(
                MODEL_BUILDER_INVALIDATION_MOVE_FAILED_FILES,
                affected_file_ids=changed_file_ids,
            )
        return None

    def set_final_move_succeeded_files(self, file_ids: Set[str]) -> None:
        previous = self.__lifecycle.finalized
        self.__lifecycle.finalized = set(file_ids)
        if self.__lifecycle.finalized != previous:
            self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_FINAL_MOVE_SUCCEEDED_FILES)

    def set_validation_statuses(self, validation_statuses: List[ValidateStatus]) -> None:
        prev_validation_statuses = self.__lifecycle.validation_statuses
        self.__lifecycle.validation_statuses = {status.file_id: status for status in validation_statuses}
        if self.__lifecycle.validation_statuses != prev_validation_statuses:
            self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_VALIDATION_STATUSES)

    def clear(self) -> None:
        self.__stage_placement.clear()
        if self.__local_folders is not None:
            self.__local_folders = LocalFolderRows()
        self.__invalidations.selector_failure = None
        self.__invalidations.missing_status_match = None
        self.__local_sources.clear()
        self.__rendered_unknown_pairs = frozenset()
        self.__transient_final_sources.clear()
        self.__pre_move_stages = {}
        self.__child_handoffs = {}
        self.__mirror_refresh = MirrorRefresh()
        self.__local_inventory.clear()
        self.__active_sources.roots.clear()
        self.__remote_files_by_pair.clear()
        self.__visibility.clear()
        self.__active_sources.file_ids.clear()
        self.__lftp_statuses.clear()
        self.__current_child_ownership.clear()
        self.__current_child_directories.clear()
        self.__ambiguous_lftp_status_file_ids.clear()
        self.__transfer_retention.recent.clear()
        self.__transfer_retention.stopped.clear()
        self.__pget_display.floors.clear()
        self.__pget_display.checkpoints.clear()
        self.__startup_progress.entries.clear()
        self.__transfer_retention.revoked.clear()
        self.__lifecycle.downloaded = None
        if self.__lifecycle.downloaded_timestamps:
            self.__downloaded_timestamp_overlay_generation += 1
        self.__lifecycle.downloaded_timestamps = {}
        self.__lifecycle.extract_statuses.clear()
        self.__lifecycle.extracted = set()
        self.__lifecycle.stopped.clear()
        self.__lifecycle.validation_statuses.clear()
        self.__lifecycle.move_failed.clear()
        self.__lifecycle.finalized = set()
        self.__render_trace.signatures.clear()
        self.__invalidations.deferred_active.clear()
        self.__invalidations.blocked_active.clear()
        self.__invalidations.structural_blocked_active.clear()
        self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_CLEAR)
        self.__cached_staging_collision_coverage.clear()

    def has_changes(self) -> bool:
        """
        Returns true is model has changes and requires rebuild
        :return:
        """
        # A retained live-progress floor is rendered into the cached model.
        # It is continuity evidence, not an input change: rebuilding every
        # controller tick would traverse every unrelated root until the next
        # local scan catches up.  Source setters and snapshot eviction already
        # invalidate this cache when the rendered value can actually change.
        return self.__cached_model is None

    def request_rebuild(self) -> None:
        self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_EXPLICIT)

    def pending_invalidation_token_ids(self) -> frozenset[int]:
        return frozenset(self.__invalidations.tokens)

    def invalidation_token_matches_file(self, token: int, file_id: str) -> bool:
        """Return whether a token changed exactly one known file identity."""
        event = self.__invalidations.tokens.get(token)
        return event is not None and event[1] == frozenset({file_id})

    def get_active_source_root(self, file_id: str) -> SystemFile | None:
        return self.__active_sources.roots.get(file_id)

    def active_staging_custody(self, file_id: str) -> Optional[tuple]:
        return self.scanned_staging_custody(self.get_active_source_root(file_id))

    @staticmethod
    def scanned_staging_custody(root: Optional[SystemFile]) -> Optional[tuple]:
        """Return the bounded inode membership from the supplied scan root."""
        if root is None:
            return None
        work = [((), root)]
        identities, entries = set(), []
        while work:
            path, node = work.pop()
            witness = node.active_stat_witness
            if (not node.is_staging or node.has_staging_collision or witness is None
                    or witness[:2] in identities or len(entries) + len(work) >= 64):
                return None
            identities.add(witness[:2])
            entries.append((path, witness))
            children = tuple(islice(node.iter_children(), 64 - len(entries) - len(work) + 1))
            if len(entries) + len(work) + len(children) > 64:
                return None
            work.extend(((*path, child.name), child) for child in children)
        return tuple(sorted(entries))

    def __owner_source_context_clear(self, pair: str) -> bool:
        dynamic = (self.__active_sources.roots, self.__lftp_statuses, self.__transient_final_sources)
        return (pair not in self.__lifecycle.unknown_pairs
                and len(self.__visibility.local_paths) <= 16 and len(self.__local_staging_paths) <= 16
                and sum(map(len, dynamic)) <= 64
                and not any(self.__file_id_path_pair_id(key) in (None, pair)
                            for group in dynamic for key in group))

    def __owner_source_marker_clear(self, pair: str, path: str) -> bool:
        file_id = ModelFile.build_file_id(path, pair)
        groups = (
            self.__lifecycle.downloaded or set(), self.__lifecycle.downloaded_timestamps, self.__lifecycle.extracted,
            self.__lifecycle.stopped, self.__lifecycle.move_failed, self.__lifecycle.finalized,
            self.__lifecycle.extract_statuses, self.__lifecycle.validation_statuses, self.__pget_display.floors,
            self.__transfer_retention.revoked,
        )
        return not any(file_id in group or path in group for group in groups)

    def can_adopt_new_local_file(self, source: SystemFile, live: Model | None = None) -> bool:
        """Check the selected, previously absent regular file against live Builder state."""
        pair, name = source.path_pair_id, source.name
        if (type(source) is not SystemFile or not isinstance(pair, str)
                or source.is_dir or source.size <= 0 or source.is_staging or source.has_staging_origin
                or source.has_staging_collision or source.status_sidecar_ready
                or name in ("", ".", "..") or "/" in name or "\\" in name
                or not self.__owner_source_context_clear(pair)
                or live is not None and self.__cached_model not in (None, live)):
            return False
        key = self.__visibility.local_key(source, pair)
        inventory = self.__local_inventory.get(pair)
        return (key is not None and not self.__visibility.local_names.get(key)
                and not self.__visibility.source_names.get(name)
                and not self.__visibility.active_names.get(name)
                and not self.__visibility.status_names.get(name)
                and self.__owner_source_marker_clear(pair, name)
                and inventory is not None and inventory.state in ("scanning", "up_to_date")
                and inventory.file_count is not None and inventory.size is not None)

    def snapshot_new_local_file_renderer(self, source: SystemFile) -> Optional[tuple["ModelBuilder", SystemFile]]:
        if not self.can_adopt_new_local_file(source):
            return None
        # A regular scanner leaf can share immutable scalars with the owner.
        # Anything richer stays on the ordinary reconciliation path.
        if (source.has_children or type(source.name) is not str or type(source.size) is not int
                or source.mtime_ns is not None and type(source.mtime_ns) is not int
                or any(value is not None and
                       (type(value) is not datetime or value.tzinfo is not None and type(value.tzinfo) is not timezone)
                       for value in (source.timestamp_created, source.timestamp_modified))):
            return None
        witness = source.active_stat_witness
        if witness is not None and (type(witness) is not tuple or len(witness) != 5
                                    or any(type(value) is not int for value in witness[:4])
                                    or type(witness[4]) is not str):
            return None
        captured = source.copy()
        captured.active_stat_witness = witness
        pair = source.path_pair_id
        file_id = ModelFile.build_file_id(source.name, pair)
        renderer = ModelBuilder(publish_rendered_roots=self.__publish_rendered_roots)
        renderer.logger = self.__build_dummy_model_logger()
        renderer.__archive_trace.logger = renderer.logger
        renderer.__visibility.local_paths = dict(self.__visibility.local_paths)
        renderer.__local_staging_paths = dict(self.__local_staging_paths)
        renderer.__downloaded_timestamp_overlay_generation = self.__downloaded_timestamp_overlay_generation
        renderer.__local_sources.replace_pair(pair, {file_id: captured})
        renderer.__refresh_local_root_name_counts()
        return renderer, captured

    def install_new_local_file(self, source: SystemFile) -> None:
        """Install the prevalidated source as one owner transaction with model publication."""
        pair = source.path_pair_id
        file_id = ModelFile.build_file_id(source.name, pair)
        previous = self.__local_files_by_pair.get(pair, {})
        current = dict(previous)
        current[file_id] = source
        self.__local_sources.replace_pair(pair, current)
        self.__visibility.source_names[source.name] = 1
        self.__visibility.adjust_local(source, pair, 1)
        self.__local_inventory.add_regular_file(pair, source.size)
        self.__record_local_source_adoption(
            {pair: previous}, {pair: current}, {pair: current}, "authoritative_pair_commit",
        )

    @staticmethod
    def new_local_render_matches(source: SystemFile, captured: SystemFile, rendered: Model) -> bool:
        file_id = ModelFile.build_file_id(source.name, source.path_pair_id)
        return (captured.same_entry_metadata(source)
                and getattr(rendered, "_model_builder_candidate_local_source_origins", {}).get(file_id) == "final")

    def adopt_applied_model(
            self,
            built_model: Model,
            applied_model: Model,
            applied_invalidation_tokens: Optional[Set[int]] = None,
    ) -> None:
        """Alias the cache to the controller's live model after a successful diff.

        Source setters may invalidate the cache while the updater is applying
        side effects from a build.  Only the exact model returned by this
        build may be replaced.  The updater may additionally identify exact
        invalidation tokens whose side effect was applied directly to the live
        model; unrelated or later invalidations remain dirty for the next
        update cycle.
        """
        if self.__cached_model is built_model:
            self.__cached_model = applied_model
            self.__invalidations.tokens.clear()
            self.__invalidations.deferred_active.clear()
            self.__invalidations.blocked_active.clear()
            self.__invalidations.structural_blocked_active.clear()
            self.__invalidations.selector_failure = None
            self.__invalidations.missing_status_match = None
            return
        if not self.__invalidations.tokens or not applied_invalidation_tokens:
            return
        if not set(self.__invalidations.tokens).issubset(applied_invalidation_tokens):
            return
        self.__cached_model = applied_model
        self.__invalidations.reasons.clear()
        self.__invalidations.tokens.clear()
        self.__invalidations.status_touched.clear()
        self.__invalidations.active_touched.clear()
        self.__invalidations.strict_progress.clear()
        self.__invalidations.deferred_active.clear()
        self.__invalidations.blocked_active.clear()
        self.__invalidations.structural_blocked_active.clear()
        self.__invalidations.status_regressed.clear()
        self.__invalidations.selector_failure = None
        self.__invalidations.missing_status_match = None

    def authorize_active_transfer_delta(
            self, known_root_file_ids: Set[str] | Callable[[str], bool], root_file_ids: Set[str],
            partial_build: _ActiveTransferRootBuild, live_model: Optional[Model] = None,
    ) -> bool:
        """Validate a staged delta before it can mutate the live Model."""
        # Reusing a path or job number cannot authorize an older render.
        if not self.__invalidations.current_for(partial_build.input_revision, root_file_ids):
            return False
        return self.active_transfer_delta_file_ids(known_root_file_ids) == set(root_file_ids) and \
            partial_build.model.get_file_ids() == set(root_file_ids) and \
            (live_model is None or
             partial_build.model.downloaded_timestamp_overlay_generation ==
             live_model.downloaded_timestamp_overlay_generation)

    def adopt_active_transfer_delta(
            self, applied_model: Model, root_file_ids: Set[str],
            partial_build: _ActiveTransferRootBuild,
    ) -> None:
        """Commit staged transfer floors after an authorized live publication."""
        self.__transfer_retention.adopt(
            self.__progress_scope(root_file_ids), partial_build.recent_live_transfer_snapshots,
            partial_build.retained_stopped_transfer_snapshots,
        )
        changes = self.__invalidations
        changes.consume({token for token in changes.tokens if token <= partial_build.input_revision})
        self.__cached_model = applied_model if not changes.tokens else None
        changes.strict_progress.difference_update(root_file_ids)
        changes.deferred_active.difference_update(root_file_ids)
        changes.blocked_active.difference_update(root_file_ids)
        changes.structural_blocked_active.difference_update(root_file_ids)

    def __begin_input_witness(self, target_ids: object = None) -> InputArbitrationWitness | None:
        if not self.__render_trace.lifecycle_enabled("scan.authority", "info"):
            return None
        try:
            return InputArbitrationWitness(
                self.__render_trace.emitter, target_ids,
                InputWitnessSources(self.__local_file, self.__active_sources.roots, self.__local_root_proof),
                InputWitnessTelemetry(
                    self.__render_trace.context, getattr(self, "_ModelBuilder__numeric_progress_trace", None),
                    self.__lftp_statuses.get, self.__invalidations.deferred_active,
                    self.__cached_model is not None,
                ),
            )
        except Exception:
            return None

    def set_numeric_progress_trace(self, tracer: Optional[RootProgressTrace]) -> None:
        """Share diagnostic coalescing only; no model or transfer ownership."""
        self.__numeric_progress_trace = tracer

    def fork_render(self) -> "ModelBuilder":
        """Share immutable scan trees, isolate all mutable products of one full render."""
        fork = copy(self)
        fork.between_roots = None
        fork.__local_sources, fork.__active_sources, fork.__remote_files_by_pair = snapshot_render_sources(
            self.__local_sources, self.__active_sources, self.__remote_files_by_pair)
        fork.__render_trace = self.__render_trace.fork(self.logger)
        fork.__render_trace.build_kind = self.__render_trace.build_kind
        fork.__archive_trace = copy(self.__archive_trace)
        fork.__local_folders = self.__local_folders.fork() if self.__local_folders else None
        fork.__lftp_statuses = self.__lftp_statuses.copy()
        fork.__invalidations = deepcopy(self.__invalidations)
        fork.__lifecycle = copy(self.__lifecycle)
        for name, value in vars(self.__lifecycle).items():
            setattr(fork.__lifecycle, name, copy(value))
        fork.__stage_placement = copy(self.__stage_placement)
        fork.__stage_placement._verified = self.__stage_placement._verified.copy()
        fork.__mirror_final_credit = copy(self.__mirror_final_credit)
        fork.__mirror_final_credit._verified = self.__mirror_final_credit._verified.copy()
        retained = self.__transfer_retention
        fork.__transfer_retention = retained.copy_for_roots(
            set(retained.recent.root_ids()) | retained.stopped.keys() | retained.revoked.keys())
        fork.__pget_display = self.__pget_display.copy_for_roots(
            set(self.__pget_display.floors), self.__lftp_statuses)
        return fork

    def adopt_render(self, fork: "ModelBuilder") -> None:
        self.__cached_model = fork.__cached_model
        self.__cached_model_local_scan_authority = fork.__cached_model_local_scan_authority
        self.__rendered_unknown_pairs = fork.__rendered_unknown_pairs
        self.__cached_staging_collision_coverage = fork.__cached_staging_collision_coverage
        self.__invalidations = fork.__invalidations
        self.__local_folders = fork.__local_folders
        self.__stage_placement = fork.__stage_placement
        self.__mirror_final_credit = fork.__mirror_final_credit
        self.__transfer_retention = fork.__transfer_retention
        self.__pget_display = fork.__pget_display
        self.__render_trace = fork.__render_trace

    def preview_regular(self, row: TransferStatus, prior: TransferStatus, shown: ModelFile, *, retained=None, initial=None) -> bool:
        return ((key := row.file_id) not in self.__invalidations.structural_blocked_active
                and self.__active_transfer_delta_global_state_is_safe({key})
                and self.__live_progress_sources().continues(
                    row, prior, shown, self.__pget_local_source(key, key),
                    self.__transfer_retention.recent.get(key), preview=True, retained=retained, initial=initial))

    def build_model(
            self, *, local_scan_session: object = None, local_scan_generation: object = None,
            reconciled_remote_path_pair_ids: object = None,
            local_scan_scope_tokens: Optional[Mapping[str, _LocalScanScope]] = None,
            diagnostic_target_root_ids: object = None,
            private_selected_root_id: Optional[str] = None,
            private_selected_callback: Optional[Callable[[
                Optional[SystemFile], Optional[SystemFile], Optional[SystemFile], str,
            ], None]] = None,
            private_completion_coverage: Optional[set[str]] = None,
    ) -> Model:
        local_scan_authority = normalize_scan_authority(
            local_scan_session, local_scan_generation, reconciled_remote_path_pair_ids,
            local_scan_scope_tokens,
        )
        if self.__cached_model is not None:
            if self.__cached_model_local_scan_authority == local_scan_authority and private_completion_coverage is None:
                if isinstance(diagnostic_target_root_ids, (tuple, list, set, frozenset)) and \
                        diagnostic_target_root_ids:
                    witness = self.__begin_input_witness(diagnostic_target_root_ids)
                    if witness is not None:
                        if witness.needs_active_targets:
                            root_plan = RootRenderPlan(self.__remote_files_by_pair)
                            for file_id, active in self.__active_sources.roots.items():
                                if root_plan.active_owner(active) is None:
                                    witness.observe_active_target(file_id)
                                    if not witness.needs_active_targets:
                                        break
                        witness.record_cached_sources()
                if private_selected_callback is not None:
                    try:
                        private_selected_callback(None, None, None, "cached_unknown")
                    except Exception:
                        pass
                return self.__cached_model
            self.__cached_model = None

        model = Model()
        model.logger = self.__build_dummy_model_logger()  # ignore the logs for this temp model
        model.set_downloaded_timestamp_overlay_generation(
            self.__downloaded_timestamp_overlay_generation
        )
        # Model publication is a high-volume diagnostic. Snapshot its explicit
        # opt-in once so a disabled build does not enter per-node trace code.
        model_publication_trace_enabled = self.__render_trace.publication_enabled()
        root_trace = RootDecisionTrace.begin(
            self.__render_trace.emitter, self.__render_trace.signatures,
            self.__local_inventory, self.__render_trace.cycle_id,
        )
        input_witness = self.__begin_input_witness(diagnostic_target_root_ids)
        private_selection = None
        if private_selected_root_id is not None and private_selected_callback is not None:
            private_selection = {"root_id": private_selected_root_id, "reason": "retained_or_transient"}
        completion_active_sources = {} if private_completion_coverage is not None else None
        root_plan = RootRenderPlan(self.__remote_files_by_pair)
        effective_local_files = self.__build_effective_local_files(
            input_witness, local_scan_authority=local_scan_authority, private_selection=private_selection,
            retain_final_for_model=True, completion_active_sources=completion_active_sources, root_plan=root_plan,
        )
        if private_completion_coverage is not None:
            # The pair receipt uses the same scan cut with conservative Local
            # selection. Presentation-only retention and transient Final
            # sources must not become lifecycle coverage.
            assert completion_active_sources is not None
            private_completion_coverage.update(
                file_id for file_id, remote in root_plan.remote_files.items()
                if effective_local_covers_completion(
                    remote, completion_active_sources.get(file_id) or effective_local_files.get(file_id),
                )
            )
        for file_id, final_source in self.__transient_final_sources.items():
            # The old Stage scan and retained transfer counters can outlive
            # the move. Substitute only for display, after computing scan proof.
            local = effective_local_files.get(file_id)
            if local is None or self.__superseded_stage(file_id, local, final_source):
                effective_local_files[file_id] = final_source
        render_costs.split("prepare")
        roots = self.__render_model_roots(
            root_plan, effective_local_files, input_witness, root_trace, local_scan_authority,
            private_selection, private_selected_callback, model_publication_trace_enabled,
        )
        render_costs.split("bookkeeping")
        self.__publish_model_rows(model, roots, model_publication_trace_enabled)
        render_costs.split("publish")
        self.__cached_model = model
        self.__cached_model_local_scan_authority = local_scan_authority
        self.__rendered_unknown_pairs = frozenset(self.__lifecycle.unknown_pairs)
        self.__invalidations.reasons.clear()
        self.__invalidations.tokens.clear()
        self.__invalidations.status_touched.clear()
        self.__invalidations.active_touched.clear()
        self.__invalidations.deferred_active.clear()
        self.__invalidations.blocked_active.clear()
        self.__invalidations.structural_blocked_active.clear()
        self.__invalidations.status_regressed.clear()
        self.__invalidations.selector_failure = None
        self.__invalidations.missing_status_match = None
        if input_witness is not None:
            input_witness.finish()
        return model

    def __superseded_stage(self, key: str, local: SystemFile, final: SystemFile) -> bool:
        prior = self.__pre_move_stages.get(key)
        if (prior is None or not prior.matches(local, final.size) or key not in (self.__lifecycle.downloaded or ())
                or key in self.__active_sources.file_ids or key in self.__lftp_statuses
                or key in self.__ambiguous_lftp_status_file_ids or key in self.__lifecycle.move_failed):
            return False
        recent = self.__transfer_retention.recent.get(key)
        if recent is not None and (recent.lftp_job_id, recent.lftp_job_type) != prior.job:
            return False
        remote = self.__remote_file(key)
        return (remote is not None and remote.name == final.name == local.name
                and remote.path_pair_id == final.path_pair_id == local.path_pair_id
                and not (remote.name_lossy or remote.scan_incomplete or final.status_sidecar_ready)
                and not self.__is_stopped_file(key, remote, local)
                and matches_portable_final_identity(remote, final))

    def __render_model_roots(
            self, plan: RootRenderPlan, local_files: Mapping[str, SystemFile],
            witness: InputArbitrationWitness | None, trace: RootDecisionTrace | None,
            authority: _LocalScanAuthority | None, private_selection: Mapping[str, str] | None,
            private_selected_callback: Callable[[SystemFile | None, SystemFile | None, SystemFile | None, str], None] | None,
            publication_trace_enabled: bool,
    ) -> RenderedRoots:
        renderer = RootRenderer(
            ChildRenderer(
                ChildMarkers(self.__lifecycle.stopped, self.__lifecycle.downloaded, self.__lifecycle.finalized),
                ChildTransfers(
                    self.__lftp_statuses, self.__is_stopped_file, self.__transfer_retention,
                    self.__fresh_checkpoint_bytes, self.__lifecycle.downloaded_timestamps,
                    self.__promote_recent_live_pget_snapshot_to_display_floor,
                ),
            ), self.__active_sources.roots, self.__transfer_retention,
            lambda key, root: selected_local_source_current(self.__local_sources, key, root, authority),
        )
        local_rows = self.__local_folders.begin(
            renderer.children, self.__lifecycle, self.__active_sources.file_ids,
            self.__local_sources, authority,
        ) if self.__local_folders else None
        roots = RenderedRoots([], {}, {})
        self.__cached_staging_collision_coverage = {}
        for selected in plan.roots(local_files, self.__lftp_statuses):
            # The scan sources are fixed here. No candidate row is live yet.
            if self.between_roots is not None:
                self.between_roots()
            file_id, remote, local, status = selected
            if private_selection is not None and private_selected_callback is not None and \
                    file_id == private_selection["root_id"]:
                try:
                    private_selected_callback(remote, local, self.__active_sources.roots.get(file_id), private_selection["reason"])
                except Exception:
                    pass
            facts = RootLocalFacts(
                self.__local_file(file_id), self.__is_stopped_file(file_id, remote, local),
                local is not None and local.path_pair_id in self.__lifecycle.unknown_pairs,
                file_id in self.__current_child_directories,
                file_id in self.__lifecycle.move_failed or file_id in self.__lifecycle.finalized,
                self.__lifecycle.downloaded, file_id in self.__active_sources.file_ids,
                self.__transient_final_sources.get(file_id),
            )
            inputs = local_rows.inputs(selected, facts) if local_rows is not None else None
            settled_children = None
            if inputs is not None and local_rows is not None:
                reused = local_rows.restore(file_id, inputs)
                if reused is not None and (remote is not None or inputs.refresh is not None):
                    # The root still needs fresh coverage, lifecycle and placement checks.
                    settled_children = reused
                elif reused is not None:
                    row, children = reused
                    self.__stage_placement.forget(file_id)
                    roots.local_source_origins[file_id] = "final"
                    roots.rows.append(RenderedRoot(
                        row, self.__visibility.normalized_path(local, row.path_pair_id), True, children,
                    ))
                    if witness is not None:
                        witness.record_root(witness.begin_root(file_id, remote, local), row)
                    continue
            root_observation = None

            def observe_completion(sources, row, completion):
                nonlocal root_observation
                if trace is not None and sources.coverage_observation is not None:
                    root_observation = trace.observe(
                        selected, sources.coverage_observation,
                        presentation_coverage=row.complete_local_coverage, explicitly_stopped=facts.stopped,
                    )
                    if root_observation is not None:
                        root_observation.coverage(self.__render_trace.emitter)
                        root_observation.promotion(self.__render_trace.emitter, completion, row.state)

            result = renderer.render(
                selected, facts, self.__choose_render_transfer, self.__fill_root_model_file,
                lambda row, local: self.__lifecycle.apply(row, local, self.__render_trace, self.__remote_file),
                lambda: self.__stage_placement.verify(
                    self.__local_sources, file_id, remote, authority, unknown_pairs=self.__lifecycle.unknown_pairs,
                    stopped=self.__lifecycle.stopped, statuses=self.__lftp_statuses,
                    ambiguous_status=self.__ambiguous_lftp_status_file_ids,
                ),
                settled_children=settled_children,
                witness=witness, observe_completion=observe_completion if trace is not None else None,
                observe_child=(lambda child: self.__observe_rendered_child(file_id, child))
                if self.__render_trace.lifecycle_enabled() else None,
            )
            model_file = result.row
            roots.local_source_origins[file_id] = result.local_origin
            if result.final_mtime is not None:
                roots.regular_final_mtimes[file_id] = result.final_mtime
            if not result.retain_independent_stage:
                self.__stage_placement.forget(file_id)
            self.__apply_current_child_presentation(model_file)
            if witness is not None:
                witness.record_root(result.witness, model_file)
            if self.__render_trace.lifecycle_enabled(ROOT_DEFAULT_CATEGORY, "info") and root_observation is not None:
                root_observation.default(
                    self.__render_trace.emitter, model_file.state,
                    lifecycle_marker=self.__lifecycle.has_root_marker(file_id),
                    move_failed_marker=file_id in self.__lifecycle.move_failed,
                    transfer_hint=status is not None or result.transfer.displayed is not None,
                )
            if result.hidden_reason == "remote_empty_tree" and publication_trace_enabled:
                self.__render_trace.publication(file_id, model_file, "suppressed", result.hidden_reason)
            if result.hidden_reason is not None:
                continue
            if inputs is not None and local_rows is not None:
                local_rows.remember(file_id, inputs, result)
            self.__observe_root_arbitration(selected, result)
            roots.rows.append(RenderedRoot(
                model_file, self.__visibility.normalized_path(local, model_file.path_pair_id),
                local is not None and not model_file.remote_has_transferable_content and status is None,
                result.seen_file_ids,
            ))
        if local_rows is not None and local_rows.reused:
            self.__render_trace.reused_local_rows(local_rows.reused)
        render_costs.report_settled(self.__performance_diagnostics, renderer.children.settled_rows)
        return roots

    def __choose_render_transfer(
            self, selected: RootRenderInput, row: ModelFile, observation: LiveTransferObservation | None,
            collision_coverage: bool | None,
    ) -> RootTransferSelection:
        file_id, remote, local, status = selected
        if collision_coverage is not None:
            self.__cached_staging_collision_coverage[file_id] = collision_coverage
        return self.__resolve_root_transfer_state(
            file_id, row.file_id if row.explicitly_stopped else file_id, remote, local,
            status, observation, is_stopped=row.explicitly_stopped,
        )

    def __fill_root_model_file(
            self, row: ModelFile, selected: RootRenderInput, transfer: RootTransferSelection,
            observation: LiveTransferObservation | None, remote_has_content: bool,
    ) -> _RenderedTransfer:
        return self.__fill_model_file(
            row, selected.remote, selected.local, transfer.displayed, remote_has_content=remote_has_content,
            live_observation=observation if transfer.current is not None else None, file_id=selected.file_id,
        )

    def __observe_root_arbitration(self, selected: RootRenderInput, result: RootRenderResult) -> None:
        _, remote, local, status = selected
        row = result.row
        record_lifecycle = self.__render_trace.lifecycle_enabled()
        record_archive = self.__archive_trace.enabled()
        if not (record_lifecycle or record_archive):
            return
        file_id = row.file_id
        decision = ArbitrationDecision(row, file_id, status.file_id if status is not None else file_id,
                                       remote is not None, local, file_id in self.__active_sources.file_ids, status,
                                       result.transfer.projected, result.arbitration_source,
                                       result.inherited_remote_queued_child_count)
        if record_lifecycle:
            self.__observe_arbitration_decision(decision)
        if record_archive:
            try:
                decision.archive(self.__archive_trace, lambda: self.__get_allocated_local_size(row, local),
                                 lambda: self.__resolve_local_disk_path(row, local),
                                 self.__lifecycle.downloaded, self.__lifecycle.extracted)
            except Exception:
                pass

    def __observe_arbitration_decision(self, decision: ArbitrationDecision) -> None:
        if self.__render_trace.lifecycle_enabled() and self.__is_relevant_trace_file(
                decision.row, decision.row.explicitly_stopped, file_id=decision.file_id,
        ):
            decision.lifecycle(self.__render_trace, lambda: self.__get_allocated_local_size(decision.row, decision.local))

    def __publish_model_rows(
            self, model: Model, roots: RenderedRoots, model_publication_trace_enabled: bool,
    ) -> None:
        visible_root_files = visible_roots(roots.rows)

        if self.__render_trace.presentation_enabled():
            for built_root_file in visible_root_files:
                self.__render_trace.presentation_anomaly(built_root_file.model_file)

        seen_file_ids: set[str] = set()
        add_root = model.add_file if self.__publish_rendered_roots else model.add_unpublished_candidate_root
        for built_root_file in visible_root_files:
            seen_file_ids.add(built_root_file.model_file.file_id)
            seen_file_ids.update(built_root_file.seen_file_ids)
            add_root(built_root_file.model_file)
            if model_publication_trace_enabled:
                self.__render_trace.published_root(built_root_file.model_file)

        self.__transfer_retention.sweep_recent(self.__lftp_statuses, self.__stop_status, seen_file_ids)
        model.set_tree_file_count(len(seen_file_ids))
        # Keep this source fact only on the temporary candidate consumed by
        # ModelUpdater. ModelFile/API and persisted records remain unchanged.
        model._model_builder_candidate_local_source_origins = roots.local_source_origins
        model._model_builder_candidate_regular_final_mtimes = roots.regular_final_mtimes

    def __resolve_root_transfer_state(
            self, file_id: str, model_root_id: str, remote: Optional[SystemFile], local: Optional[SystemFile],
            status: Optional[TransferStatus], observation: LiveTransferObservation | None, *, is_stopped: bool,
    ) -> RootTransferSelection:
        # A late poll from the stopped job cannot thaw the display. This
        # handoff is a display floor only, never a new job's byte offset.
        if remote is not None and remote.is_dir and (is_stopped or
                status is not None and status.state == TransferStatus.State.QUEUED):
            snapshot = self.__transfer_retention.freeze_folder(file_id, remote, None, stopping=False)
            if snapshot is not None and not local_transfer_snapshot_is_caught_up(local, remote):
                frozen = _TransferState(snapshot.size_local, remote.size, snapshot.percent_local, None, None)
                if is_stopped:
                    return observed_stop(frozen, remote.size)
                return queued_transfer(frozen, frozen)
        projected = None
        if observation is not None:
            current = self.__split_running_transfer_state(
                file_id, observation.status, remote, local, observation.raw,
            )
            projected = self.__apply_persisted_display_progress_floor(
                file_id, current, observation.raw, remote, local, observation.status,
            )
        admission = admit_root_transfer(status, projected, explicitly_stopped=is_stopped)

        if admission is RootTransferAdmission.STOPPED_NO_STATUS:
            return self.__read_stopped_root_after_status_loss(file_id, model_root_id, remote, local)
        if admission is RootTransferAdmission.NO_STATUS:
            return transfer_without_status(self.__get_recent_live_transfer_state(file_id, remote, local))

        if admission is RootTransferAdmission.STOPPED_OBSERVED:
            assert observation is not None and projected is not None
            selection = observed_stop(projected, remote.size if remote is not None else None)
            snapshot = (
                model_root_id, observation.file_id, projected, observation.raw,
                observation.status.id, observation.status.type.value,
            )
            retained = self.__store_recent_live_transfer_snapshot(*snapshot, merge_matching_subset_floor=False)
            if retained is not None:
                self.__transfer_retention.stopped[model_root_id] = retained
            return selection
        if admission is RootTransferAdmission.RUNNING:
            assert observation is not None and projected is not None
            current = self.__transfer_retention.coalesce_running(
                file_id, observation.file_id, remote, projected, observation.raw,
                observation.status.id, observation.status.type,
            )
            return running_transfer(projected, current)

        # A status without usable counters first checks the exact job's retained floor.
        # This also retires stale records before a recent or startup candidate wins.
        assert status is not None
        retained = self.__transfer_retention.retained_on_stop(
            file_id, status.file_id, remote, local, preserve_when_local_growth_only=is_stopped,
            lftp_job_id=status.id, lftp_job_type=status.type.value,
        )
        if admission is RootTransferAdmission.COUNTERLESS:
            assert projected is not None
            recent = self.__get_recent_live_transfer_state(file_id, remote, local, observation=observation)
            return counterless_transfer(projected, recent, retained)
        if admission is RootTransferAdmission.QUEUED:
            self.__transfer_retention.recent.evict_root(status.file_id)
            return queued_transfer(retained, self.__queued_root_progress(file_id, remote, status, retained))
        return status_without_observation(retained, stopped=is_stopped)

    def __queued_root_progress(
            self, file_id: str, remote: Optional[SystemFile], status: TransferStatus,
            retained: Optional[_TransferState],
    ) -> Optional[_TransferState]:
        collided = file_id in self.__cached_staging_collision_coverage
        if isinstance(status, SavedFolderQueueStatus):
            progress = status.progress
            if (progress is not None and remote is progress.request.source.source and not collided
                    and (status.path_pair_id is not None or self.__local_file(file_id) is progress.local)):
                return transfer_with_root_bytes(
                    _TransferState(None, None, None, None, None), remote.size,
                    progress.stage_bytes + progress.final_bytes,
                )
            return None
        resumed = self.__startup_progress.entries.get(file_id)
        if resumed is not None and resumed.matches_source(remote) and status.type == TransferKind.FOLDER_WORK:
            return transfer_with_root_bytes(
                _TransferState(None, None, None, None, None), remote.size,
                resumed.stage_bytes + (0 if collided else resumed.queued_final_bytes),
            )
        return retained

    def __read_stopped_root_after_status_loss(
            self, file_id: str, model_root_id: str, remote: Optional[SystemFile], local: Optional[SystemFile],
    ) -> RootTransferSelection:
        @cache
        def final_proven() -> bool:
            return local_transfer_snapshot_is_caught_up(local, remote)

        return stopped_without_status(
            lambda: self.__transfer_retention.retained_on_stop(
                file_id, model_root_id, remote, local,
                preserve_when_local_growth_only=True, final_proof=final_proven,
            ),
            lambda: self.__transfer_retention.handoff_stop(file_id, model_root_id, remote, local, final_proven),
            lambda: stopped_stage_transfer(remote, local, final_proven),
        )

    def __observe_rendered_child(self, root_file_id: str, observation: ChildArbitration) -> bool:
        (_child_model_file, _child_file_id, _remote_child, _local_child, _child_status,
         _child_live_status, _child_current_transfer_state, _child_arbitration_source) = observation
        downloaded_files = self.__lifecycle.downloaded
        # The root row covers leaves that only inherited its
        # queue state. Keep individual evidence for any child
        # selected or observed independently of that state.
        inherits_queue_only = (
            _child_arbitration_source == "queued_by_root_state"
            and _local_child is None
            and _child_status is None
            and _child_file_id != self.__archive_trace.selector
            and _child_file_id not in self.__active_sources.file_ids
            and _child_file_id not in self.__ambiguous_lftp_status_file_ids
            and _child_file_id not in self.__transfer_retention.recent
            and _child_file_id not in self.__transfer_retention.stopped
            and _child_file_id not in self.__current_child_ownership
            and not _child_model_file.final_move_succeeded
            and (downloaded_files is None or _child_file_id not in downloaded_files)
            and _child_file_id not in self.__lifecycle.move_failed
            and (_child_file_id, "arbitration") not in self.__render_trace.signatures
        )
        if inherits_queue_only:
            return True
        else:
            self.__observe_arbitration_decision(ArbitrationDecision(
                _child_model_file, _child_file_id, root_file_id, _remote_child is not None, _local_child,
                _child_file_id in self.__active_sources.file_ids, _child_live_status, _child_current_transfer_state,
                _child_arbitration_source,
            ))
        return False

    def __fill_model_file(
            self, model_file: ModelFile, remote: SystemFile | None, local: SystemFile | None,
            transfer_state: _TransferState | None, *, remote_has_content: bool,
            live_observation: LiveTransferObservation | None = None,
            file_id: str | None = None, is_child: bool = False,
    ) -> _RenderedTransfer:
        effective_file_id = file_id if file_id is not None else model_file.file_id
        if transfer_state is not None and live_observation is not None:
            self.__store_recent_live_transfer_snapshot(
                effective_file_id, live_observation.file_id, transfer_state, live_observation.raw,
                live_observation.status.id, live_observation.status.type.value, resolve_root_alias=not is_child,
            )
        return fill_model_file(
            model_file, remote, local, transfer_state, remote_has_content=remote_has_content,
            downloaded_timestamp=self.__lifecycle.downloaded_timestamps.get(effective_file_id),
        )
