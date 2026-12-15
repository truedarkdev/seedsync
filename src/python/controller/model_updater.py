# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Coordinate scanner, transfer and publication work for one model update."""

from __future__ import annotations

from contextlib import ExitStack, closing, nullcontext, suppress

import copy
import hashlib
import json
import time
from collections import Counter
from functools import cache, partial
from itertools import chain, islice
from types import SimpleNamespace
from threading import Lock
from datetime import datetime, timedelta
from typing import Callable, Iterable, Mapping, Optional, Sequence, TYPE_CHECKING, cast

from common.breadcrumb_trace import opaque_trace_correlation, trace_session_digest
from common.breadcrumb_trace import safe_lftp_poll_correlation as _safe_lftp_status_poll_correlation
from common.root_progress_trace import (
    duration_bucket,
    root_progress_tracer,
)
from common.performance_diagnostics import (
    StageTimer,
    CANDIDATE_LIFECYCLE_FALLBACK_REASON_EXCEPTION,
    CANDIDATE_PAIR_FALLBACK_REASON_AUTHORIZATION_REJECTED,
    CANDIDATE_PAIR_FALLBACK_REASON_EXCEPTION,
    CANDIDATE_PAIR_FALLBACK_REASON_MISSING_MODEL,
    CANDIDATE_PAIR_FALLBACK_REASON_PREREQUISITES,
    COUNTER_CANDIDATE_LIFECYCLE_FALLBACK,
    COUNTER_CANDIDATE_PAIR_FALLBACK,
    COUNTER_UNRELATED_CANDIDATE_LIFECYCLE_DEFERRED,
    DURATION_MODEL_BUILD,
    DURATION_MODEL_UPDATE_BUILD_FINALIZATION,
    DURATION_MODEL_UPDATE_BUILDER_SYNC,
    DURATION_MODEL_UPDATE_LIFECYCLE_MAINTENANCE,
    DURATION_MODEL_UPDATE_FINALIZATION_COMMAND_IDENTITY_REFRESH,
    DURATION_MODEL_UPDATE_FINALIZATION_COMPLETION_GATE_PHYSICAL_PROOF,
    DURATION_MODEL_UPDATE_FINALIZATION_FULL_ADOPTION,
    DURATION_MODEL_UPDATE_FINALIZATION_LIFECYCLE_DIFF,
    DURATION_MODEL_UPDATE_FINALIZATION_LIFECYCLE_DIFF_APPLICATION,
    DURATION_MODEL_UPDATE_FINALIZATION_LIFECYCLE_DIFF_CONSTRUCTION,
    DURATION_MODEL_UPDATE_FINALIZATION_MARKER_RECONCILIATION,
    DURATION_MODEL_UPDATE_FINALIZATION_OVERLAY_CLEAR,
    DURATION_MODEL_UPDATE_FINALIZATION_OVERLAY_REBASE,
    DURATION_MODEL_UPDATE_FINALIZATION_PAIR_ADOPTION,
    DURATION_MODEL_UPDATE_FINALIZATION_PAIR_CANDIDATE_COMPOSITION,
    DURATION_MODEL_UPDATE_SCAN_INTAKE,
    DURATION_MODEL_UPDATE_STATE_PREPARATION,
    DURATION_MODEL_UPDATE_STATUS_INGESTION,
    DURATION_MODEL_UPDATE_TRACE_FINALIZATION,
    DURATION_MODEL_UPDATE_TRACE_SETUP,
    MODEL_REBUILD_REASON_COLLISION_RETRY,
    MODEL_REBUILD_REASON_DEFERRED_MOVE_PENDING,
    MODEL_REBUILD_REASON_MOVE_RETRY_DUE,
    MODEL_REBUILD_REASON_TERMINALIZABLE_COLLISION,
)
from lftp import Lftp, LftpJobStatus
from model import ActiveProgressOverlay, Model, ModelDiff, ModelDiffUtil, ModelError, ModelFile
from model.file_record import MODEL_FILE_STATE_NAMES
from system import SystemFile

from common.exclude_patterns import filter_excluded_files

from . import private_observation, retirement_trace
from .retirement_trace import Outcome as RetirementOutcome
from .root_move_retries import RootMoveRetries
from .archive_trace import ArchiveTrace
from .child_reconciliation import ChildCandidates, ChildReconciliation
from .delete.auto_purge import AutoPurgeCandidates
from .completion_trace import CompletionTrace
from .model_diff_publication import (
    CompletionDiffProbe, ModelDiffCompletion, ModelDiffPublisher, PreparedDiff, prepare_diff_floor,
)
from .child_trace import ChildTrace, ChildTraceHistory
from .stage_publication import request_final_move_scan
from .active_progress_trace import ActiveProgressTrace, direct_counter_details, retiring_counter
from .measured_lock import DurationSpan as _ModelUpdateDurationSpan, MeasuredLock
from .transfer_progress_publication import (
    ProgressAuthority, ProgressPoll, ProgressPublication, healthy_mirror_sources,
)
from .build_route import BuildInputs, BuildRoute
from .active_progress_publication import status_rows_by_file_id
from .root_publication import (
    StructuralRootInstall, current_tree_file_count, rendered_node_count, selected_root_membership,
)
from .extract.observations import ExtractionBatch, trace_results
from .final_folder_presentation import ChildScanWait, FinalFolderPresentationHolds
from .bounded_render import OrdinaryLocalAdditionRender
from .child_finalization import active_child_transfers
from .lftp_status_intake import (
    LFTP_STATUS_SOURCES as _COMPLETION_GATE_LFTP_SOURCES,
    LftpStatusObservation, observe_status_poll,
)
from .completion_retirement import (
    CompletionEntry, CompletionRetirement, CompletionSnapshotEviction, resolve_retired_jobs,
)
from .local_scan_sources import LocalScanToken
from .model_builder import ModelBuilder, _AuthoritativePairBuild
from .model_summary import model_record_visible_state
from .status_observation import (
    failure_reason as _lftp_status_poll_failure_reason,
)
from .pending_completion_floor import (
    CapturedCompletionFloor,
    PendingCompletionPublication as _PendingCompletionPublication,
    PendingFloorProvenance, completion_job_identity,
)
from .pending_folder import FolderEvidence, retains_activity, staged_partial_folders
from .completion_floor_selection import select_floor
from .completion_gate import CompletionGate, CompletionPoll
from .pending_completion_proof import (
    CompletionCandidateSources, CompletionPlacement,
    CompletionRoute,
    pending_completion_subject,
)
from .checkpoint_release import CheckpointSources
from .checkpoint_ownership import CheckpointOwnership, CheckpointScope
from .scan import ScannerProcess, ScannerResult
from .scan.authority import ScanToken
from .scan.intake import (
    ActiveScanAdmission, ScannerDrain, adopt_active_scan,
    current_pair_scan_cohort, scan_session_token,
)
from .scan.progressive import _ProgressiveScanAccumulator
from .scan.active_demand import ActiveScanDemand
from .scan.trace_targets import (
    SCAN_ROOT_LIMIT as _SCAN_ADOPTION_TRACE_ROOT_SAMPLE_LIMIT, sample_local_roots, sample_update_roots,
)
from .scan.final_visibility import FinalMoveVisibility
from .scan.reconciliation import JointScanReconciler, ReconciliationIntake
from .scan.reconciliation_trace import record_reconciliation
from .scan.authority_trace import record_settled_scan_authority
from .scan.publication_trace import ScanPublicationTrace
from .scan.status_publication_trace import StatusPublication
from .scan.publication import (
    scan_generation, scan_pair_count,
)
from .scan.scanner_process import force_scan_with_caller
from .scan.settled_publication import ScanModelCommit, ScanPublicationBaseline, SettledScanWave, publish_settled_scan
from .scan.source_settlement import (
    OverlayScans, PairSourceAdoption, RemoteRefreshOverlay, SourceSettlementWave,
    collect_local_root_sources,
)
from .persist_keys import model_marker_ids, model_marker_parts
from .collision_admission import CollisionAdmission
from .completion_history import CompletionHistory, completed_scopes
from .placement_cycle import PlacementCycle
from .startup_resume import StartupStageBinding, StartupStageReads
from .automatic_move import AutomaticMoveAttempts, AutomaticMoveMarkers, AutomaticMoveOutcome, MoveExecution, MoveReservationDenial
from .placement_completion import MoveBinding
from .retry_move import MoveFromStagingResult

from . import update_timing
from .automatic_placement import (
    _AutomaticMoveBoundary, _copy_publication_source, _current_final_presentation_binding,
    _move_publication_binding, _pending_regular_proof_current, _regular_authority,
)
from .progress_observation import (
    _active_delta_diagnostics_snapshot, _active_delta_poll_decision_diagnostics,
    _active_delta_rejection_trace_enabled, _active_delta_status_count_bucket,
    _active_delta_status_match_evidence, _active_delta_status_missing_provenance,
    _lftp_status_lineage_trace_enabled, _pending_queue_attempts, _queue_flow_ids_for_files,
    _record_active_delta_rejection_summary, _record_lftp_poll_join_breadcrumb, _record_lftp_status_breadcrumb,
    _record_lftp_status_membership_transition, _record_pending_queue_overlay_publications,
    _record_progress_lineage, _record_progress_lineage_summary, _status_input_provenance,
)
from .scan_drain import (
    _current_scan_session_token, _ensure_progressive_scan_state, _merge_targeted_legacy_scan_files,
    _pop_scan_updates, _retire_failed_local_scan_absences,
)
from .scan_observation import (
    _SCAN_ADOPTION_TRACE_CATEGORY, _local_scan_tick_details, _record_active_scan_adoption_join,
    _record_scan_adoption_breadcrumb, _record_selected_root_scan_join, _run_local_root_proof_writer,
    _sample_pre_poll_active_scan_targets,
)
from .update_timing import _ModelFinalizationBreadcrumbSpan, _ModelUpdateTimedModelLock

if TYPE_CHECKING:
    from .controller import Controller


def _completion_optional_sort_key(value: Optional[str]) -> tuple[int, str]:
    """Provide a total order for optional Path Pair fields."""
    return (0, "") if value is None else (1, value)


def _completion_entry_sort_key(
        entry: tuple[str, Optional[str], Optional[str]],
) -> tuple[tuple[int, str], ...]:
    """Sort completion targets without comparing None to string values."""
    return tuple(_completion_optional_sort_key(value) for value in entry)


def _completion_job_correlation(value: object) -> Optional[str]:
    identity = completion_job_identity(value)
    return opaque_trace_correlation("{}:{}".format(identity[0], identity[1])) if identity else None


def _checkpoint_scope(controller: object) -> CheckpointScope:
    scanner = controller._Controller__active_scan_process
    status = controller._lftp_status
    return CheckpointScope(
        getattr(scanner, "session_token", None), getattr(scanner, "generation", None),
        getattr(controller, "_Controller__progress_publication_epoch", 0),
        getattr(controller, "_Controller__transfer_lifecycle_epochs", {}), status.expires_at, status.retry_active,
        datetime.now(), controller._Controller__prev_downloading_file_names,
        controller._Controller__malformed_status_only_file_ids, getattr(controller, "_Controller__is_explicitly_stopped", None),
    )
_MODEL_REBUILD_REASON_COUNTERS = {
    MODEL_REBUILD_REASON_TERMINALIZABLE_COLLISION: "model_rebuild_terminalizable_collision",
    MODEL_REBUILD_REASON_MOVE_RETRY_DUE: "model_rebuild_move_retry_due",
    MODEL_REBUILD_REASON_COLLISION_RETRY: "model_rebuild_collision_retry",
    MODEL_REBUILD_REASON_DEFERRED_MOVE_PENDING: "model_rebuild_deferred_move_pending",
}


class _CandidateLifecycleFallback:
    """Make staged pair authority durable if its shared lifecycle raises."""

    def __init__(
            self, model_builder: ModelBuilder, pair_build: object, committer: object,
            attribution: Optional[Callable[[], None]] = None,
    ):
        self._model_builder = model_builder
        self._pair_build = pair_build
        self._committer = committer
        self._attribution = attribution

    def __enter__(self) -> "_CandidateLifecycleFallback":
        return self

    def __exit__(self, exc_type: object, exc_value: object, traceback: object) -> bool:
        if exc_type is None or self._pair_build is None:
            return False
        try:
            if callable(self._attribution):
                try:
                    self._attribution()
                except Exception:
                    pass
            if callable(self._committer):
                self._committer(self._pair_build)
            else:
                self._model_builder.request_rebuild()
        except Exception:
            # Preserve the original lifecycle exception and its traceback.
            pass
        return False


def _request_model_rebuild(model_builder: ModelBuilder, diagnostics: object, reason: str) -> None:
    """Invalidate the builder and increment one fixed, bounded reason counter."""
    model_builder.request_rebuild()
    counter = _MODEL_REBUILD_REASON_COUNTERS.get(reason)
    if counter is None:
        return
    try:
        diagnostics.increment(counter)
    except Exception:
        pass


def _filter_actionable_move_retry_ids(
        model_builder: ModelBuilder,
        due_retry_ids: Sequence[str],
) -> tuple[list[str], set[str]]:
    """Keep due markers whose current builder sources prove retry work.

    Durable move-failure markers can outlive the model root that created them.
    A marker is actionable only when the current canonical root is either fully
    covered by the effective local source or still has an unresolved staging
    collision.  Source lookups intentionally happen before invalidating the
    global model cache so stale/non-root markers remain no-ops.
    """
    actionable_ids: list[str] = []
    collision_ids: set[str] = set()
    for file_id in due_retry_ids:
        if model_builder.has_unresolved_staging_collision(file_id):
            actionable_ids.append(file_id)
            collision_ids.add(file_id)
        elif model_builder.has_complete_local_coverage(file_id):
            actionable_ids.append(file_id)
    return actionable_ids, collision_ids


def _remote_reconciliation_established(
    latest_remote_scan: Optional[ScannerResult],
    scan_final_relevant: bool,
) -> bool:
    """Gate remote lifecycle operations on a result-bearing final tick."""
    return latest_remote_scan is not None and scan_final_relevant


def _lifecycle_scanned_path_pair_ids(
    remote_scan: ScannerResult, enabled_path_pair_ids: set[str],
) -> set[str | None]:
    """Limit lifecycle pruning to roots the arriving scan actually covered."""
    if bool(getattr(remote_scan, "is_progress", False)):
        return set(getattr(remote_scan, "completed_path_pair_ids", set()))
    if bool(getattr(remote_scan, "is_targeted_scan", False)):
        raw_ids = getattr(remote_scan, "scanned_path_pair_ids", set())
        return set(raw_ids) if isinstance(raw_ids, set) else set()
    return set(enabled_path_pair_ids) if enabled_path_pair_ids else {None}


class ModelUpdater:
    """Runs the per-tick model update loop for a controller instance."""

    # Allow a few ordinary controller health ticks without scheduling scans.
    _REMOTE_OVERLAY_RECHECK_SECONDS = 30.0
    def __init__(self, controller: object, *, archive_trace: ArchiveTrace | None = None) -> None:
        self.__archive_trace = archive_trace
        from .controller import Controller as ControllerType
        if not isinstance(controller, (ControllerType, SimpleNamespace)):
            raise TypeError("ModelUpdater requires the controller core runtime boundary")
        self._controller = cast(ControllerType, controller)
        if not hasattr(controller, "_active_demand"):
            self._controller._active_demand = ActiveScanDemand()
        if not hasattr(controller, "_final_moves"):
            self._controller._final_moves = FinalMoveVisibility()
        _ensure_progressive_scan_state(self._controller, "local")
        self.completion_trace = CompletionTrace(
            lambda: getattr(getattr(controller, "_Controller__context", None), "breadcrumb_trace", None)
        )
        self.__child_history = ChildTraceHistory()
        self.__publication_retry_pending = False
        self.__final_folder_presentations = FinalFolderPresentationHolds()
        self.__local_addition_render = OrdinaryLocalAdditionRender()
        self.__children = ChildReconciliation(
            self.__child_reconcile_scan_tokens,
            lambda pair: request_final_move_scan(controller._Controller__local_scan_process, pair, controller.logger),
        )
        self.__remote_refresh_overlay = RemoteRefreshOverlay()
        self.__startup_local_refresh_remote_tokens: dict[str, tuple[str, int]] = {}
        self.startup_stage_reads = StartupStageReads()
        self._checkpoint_ownership = CheckpointOwnership()
        self.__healthy_mirror_sources: dict[str, SystemFile] = {}
        breadcrumb_trace = getattr(
            getattr(self._controller, "_Controller__context", None),
            "breadcrumb_trace", None,
        )
        emitter_factory = getattr(breadcrumb_trace, "create_emitter", None)
        try:
            self.__trace_emitter = emitter_factory() if callable(emitter_factory) else None
        except Exception:
            self.__trace_emitter = None
        self.__active_progress_trace = ActiveProgressTrace(self.__trace_emitter)
        self.__scan_publication_trace = ScanPublicationTrace(self.__trace_emitter)

    def _completed_folder_move_binding(self, file_id: str, pair_id: Optional[str]) -> Optional[MoveBinding]:
        return _current_final_presentation_binding(self._controller, file_id, pair_id)

    @staticmethod
    def _current_pair_scan_token(process: ScannerProcess, pair_id: str, token: object) -> bool:
        return current_pair_scan_cohort(process, pair_id, token) is not None

    def __startup_scan_token(
            self, side: str, process: object, pair_id: Optional[str],
    ) -> Optional[ScanToken]:
        if not isinstance(process, ScannerProcess):
            return None
        if pair_id is None:
            return process.session_token, process.generation
        accumulator = getattr(self._controller, f"_Controller__progressive_{side}_scan_state", None)
        if not isinstance(accumulator, _ProgressiveScanAccumulator):
            return None
        token = accumulator.completed_pair_token(pair_id)
        return token if self._current_pair_scan_token(process, pair_id, token) else None

    def saved_folder_scan_authority(self, pair_id: Optional[str]) -> tuple[object, ...] | None:
        controller = self._controller
        if not controller.is_path_pair_reconciled(pair_id):
            return None
        local, local_session, remote, remote_session = self.saved_folder_scan_sessions()
        if pair_id is not None:
            for process, session, state in (
                    (local, local_session, controller._Controller__progressive_local_scan_state),
                    (remote, remote_session, controller._Controller__progressive_remote_scan_state)):
                if isinstance(process, ScannerProcess):
                    admitted = state.completed_pair_token(pair_id)
                    if admitted is None or admitted[0] != session:
                        return None
        # A newer scan in flight does not invalidate the admitted pair or its
        # exact retained Remote root. Queue checks both again at native handoff.
        return (local, local_session, remote, remote_session)

    def saved_folder_scan_sessions(self) -> tuple[object, ...]:
        local = self._controller._Controller__local_scan_process
        remote = self._controller._Controller__remote_scan_process
        return local, scan_session_token(local), remote, scan_session_token(remote)

    def __startup_stage_binding(
            self, pair_id: Optional[str], *,
            captured: tuple[ScanToken | None, ScanToken | None] | None = None,
    ) -> Optional[StartupStageBinding]:
        controller = self._controller
        if (controller._startup_recovery.recovered(pair_id)
                or getattr(controller, "_Controller__path_pair_refresh_requested", False)):
            return None
        path = controller._startup_recovery_stage_path(pair_id)
        if path is None:
            return None
        local = controller._Controller__local_scan_process
        remote = controller._Controller__remote_scan_process
        if captured is None:
            remote_token = self.__startup_scan_token("remote", remote, pair_id)
            if isinstance(remote, ScannerProcess) and remote_token is None:
                return None
            local_token = self.__startup_scan_token("local", local, pair_id)
            eligible = controller.is_path_pair_reconciled(pair_id) and (
                local_token is not None or not isinstance(local, ScannerProcess)
            )
        else:
            # StageReads checks the current binding independently before starting or adopting a read.
            local_token, remote_token = captured
            eligible = True
        if pair_id is None and not eligible:
            return None
        # A scoped Local scan authorizes apply. Its generation does not bind
        # the Stage listing. Legacy recovery retains its generation binding.
        legacy_generation = local_token[1] if pair_id is None and local_token is not None else None
        return StartupStageBinding(
            path, getattr(controller, "_Controller__path_pair_refresh_generation", None),
            (local, scan_session_token(local), legacy_generation), (remote, remote_token), local_token, eligible,
            controller._startup_recovery_saved_folders(pair_id),
        )

    def __request_startup_recovery(
            self, roots: list[SystemFile],
            scopes: Mapping[Optional[str], tuple[ScanToken | None, ScanToken | None] | None],
    ) -> None:
        controller = self._controller
        has_source = {root.path_pair_id for root in roots}
        immediate = set()
        for pair_id, tokens in scopes.items():
            if pair_id not in has_source or controller._startup_recovery_stage_path(pair_id) is None:
                immediate.add(pair_id)
            elif (binding := self.__startup_stage_binding(pair_id, captured=tokens)) is not None and binding.eligible:
                self.startup_stage_reads.request(pair_id, binding)
        if immediate:
            controller._Controller__recover_interrupted_downloads(roots, path_pair_ids=immediate, stage_listings={})

    def __advance_startup_stage_reads(self) -> None:
        controller = self._controller
        ready = self.startup_stage_reads.advance(self.__startup_stage_binding, controller.wake_process)
        if ready:
            scopes = set(ready)
            roots = controller._Controller__model_builder.remote_source_roots_snapshot(scopes)
            controller._Controller__recover_interrupted_downloads(
                list(roots), path_pair_ids=scopes, stage_listings=ready,
            )

    def __request_startup_local_refresh(self, pair_id: Optional[str], builder: ModelBuilder) -> bool:
        """Revalidate saved folders when an adopted remote refresh leaves local authority unknown."""
        controller = self._controller
        if pair_id is None or pair_id not in controller._Controller__reconciled_remote_path_pair_ids or \
                pair_id not in builder.unknown_local_path_pair_ids_snapshot():
            return False
        local = controller._Controller__local_scan_process
        remote = controller._Controller__remote_scan_process
        if not isinstance(local, ScannerProcess) or not isinstance(remote, ScannerProcess):
            return False
        tokens = getattr(controller, "_Controller__scan_authority_tokens", {})
        local_token = tokens.get("local", {}).get(pair_id)
        remote_token = tokens.get("remote", {}).get(pair_id)
        if remote_token is None or self.__startup_local_refresh_remote_tokens.get(pair_id) == remote_token or \
                not self._current_pair_scan_token(local, pair_id, local_token) or \
                not self._current_pair_scan_token(remote, pair_id, remote_token):
            return False
        for file_id in controller._Controller__persist.folder_resume_intents:
            source = builder.get_remote_source_root(file_id)
            if source is not None and source.is_dir and source.path_pair_id == pair_id:
                force_scan_with_caller(local, pair_id, caller="startup_recovery")
                self.__startup_local_refresh_remote_tokens[pair_id] = remote_token
                return True
        return False

    def next_child_reconcile_deadline(self) -> Optional[float]:
        return self.__children.next_deadline()

    def __child_reconcile_scan_tokens(self, pair_id: str) -> Optional[tuple[tuple[str, int], tuple[str, int]]]:
        controller = self._controller
        if pair_id not in controller._Controller__reconciled_local_path_pair_ids or \
                pair_id not in controller._Controller__reconciled_remote_path_pair_ids:
            return None
        tokens = getattr(controller, "_Controller__scan_authority_tokens", {})
        local = tokens.get("local", {}).get(pair_id)
        remote = tokens.get("remote", {}).get(pair_id)
        local_scan = controller._Controller__local_scan_process
        remote_scan = controller._Controller__remote_scan_process
        with ExitStack() as scanner_admission:
            for scanner, token in ((local_scan, local), (remote_scan, remote)):
                if not isinstance(scanner, ScannerProcess) or \
                        not scanner.root_scan_admission_lock.acquire(blocking=False):
                    return None
                scanner_admission.callback(scanner.root_scan_admission_lock.release)
                if not self._current_pair_scan_token(scanner, pair_id, token):
                    return None
        return local, remote

    def __record_publication_retry(self, outcome: str) -> None:
        """Record fixed, privacy-safe outcomes for failed model publication recovery."""
        if outcome not in {"retry_admitted", "retry_rearmed", "retry_adopted"}:
            return
        controller = self._controller
        try:
            if not update_timing._controller_breadcrumb_effectively_enabled(
                    controller, "model.candidate", "info",
            ):
                return
            recorder = getattr(controller, "_Controller__record_breadcrumb", None)
            if callable(recorder):
                recorder(
                    stage="model",
                    message="model_publication_retry",
                    details={
                        "schema": "model_publication_retry.v1",
                        "outcome": outcome,
                    },
                    event_type="state_transition",
                    category="model.candidate",
                    level="info",
                    corr_id="model_update:aggregate",
                    trace_scope="aggregate",
                )
        except Exception:
            # Retry diagnostics are optional and cannot affect publication.
            return

    def __complete_publication_retry(self) -> None:
        """Clear retry state only after a data candidate was actually adopted."""
        if not self.__publication_retry_pending:
            return
        self.__publication_retry_pending = False
        self.__record_publication_retry("retry_adopted")

    def _evict_recent_completion_snapshots(
            self, evict_snapshots: Callable[..., object], completed_file_ids: set[str], *,
            reason: str, poll_correlation: Optional[str] = None,
            retired_identity_sources: Optional[Mapping[str, str]] = None,
            checkpoint_scan: object = None,
            checkpoint_retired_at: Optional[Mapping[str, datetime | None]] = None,
            **eviction_kwargs: object,
    ) -> None:
        """Run the existing completion eviction and report its bounded evidence."""
        trace_enabled = False
        try:
            trace_enabled = self.completion_trace.enabled()
        except Exception:
            pass

        def read_snapshot_identities() -> tuple[str, Optional[dict[str, object]]]:
            if not trace_enabled:
                return "disabled", None
            try:
                model_builder = getattr(self._controller, "_Controller__model_builder", None)
                reader = getattr(model_builder, "recent_live_transfer_snapshot_identities", None)
                if not callable(reader):
                    return "unavailable", None
                result = reader(completed_file_ids)
            except Exception:
                return "read_error", None
            if not isinstance(result, dict):
                return "invalid_result", None
            return "succeeded", result

        before_status, before = read_snapshot_identities()
        eviction_failed = False
        try:
            evict_snapshots(completed_file_ids, **eviction_kwargs)
        except Exception:
            eviction_failed = True
            raise
        finally:
            if trace_enabled:
                try:
                    after_status, after = read_snapshot_identities()
                    retired_identities = eviction_kwargs.get("retired_job_identities")
                    preserve_file_ids = eviction_kwargs.get("preserve_file_ids")
                    release_file_ids = eviction_kwargs.get("release_resumable_checkpoint_file_ids")

                    def identity_state(
                            status: str, identities: Optional[dict[str, object]], file_id: str,
                    ) -> str:
                        if status != "succeeded" or identities is None:
                            return "unknown"
                        return "present" if file_id in identities else "not_reported"

                    def identity_relation(
                            status: str, identities: Optional[dict[str, object]], file_id: str,
                            expected: object,
                    ) -> str:
                        if status != "succeeded" or identities is None:
                            return "unknown"
                        observed = identities.get(file_id)
                        if observed is None:
                            return "not_reported"
                        if completion_job_identity(expected) is None:
                            return "retired_identity_unavailable"
                        return "matching" if observed == expected else "different"

                    for file_id in sorted(completed_file_ids):
                        expected = retired_identities.get(file_id) \
                            if isinstance(retired_identities, dict) else None
                        identity_source = retired_identity_sources.get(file_id) \
                            if isinstance(retired_identity_sources, Mapping) else None
                        if identity_source not in {
                                "pre_poll_status", "builder_snapshot", "caller_provided",
                        }:
                            identity_source = "unknown"
                        checkpoint_state, checkpoint_freshness = self._completion_root_checkpoint(
                            file_id, checkpoint_scan, checkpoint_retired_at.get(file_id) if checkpoint_retired_at else None,
                        )
                        if reason == "lifecycle_release" and isinstance(release_file_ids, set) and \
                                file_id in release_file_ids:
                            # This path is reached only after the existing
                            # fresh active-scan predicate accepted the exact
                            # pending root's sidecar.
                            checkpoint_state = "sidecar_ready"
                        before_presence = identity_state(before_status, before, file_id)
                        after_presence = identity_state(after_status, after, file_id)
                        before_relation = identity_relation(before_status, before, file_id, expected)
                        after_relation = identity_relation(after_status, after, file_id, expected)
                        if eviction_failed:
                            outcome = "failed"
                        elif before_status != "succeeded" or after_status != "succeeded":
                            outcome = "unknown"
                        elif before_relation == "matching" and after_presence == "not_reported":
                            outcome = "matching_snapshot_removed"
                        elif before_relation == "matching" and after_relation == "matching":
                            outcome = "matching_snapshot_retained"
                        elif before_relation == "different" and after_relation == "different":
                            outcome = "different_job_retained"
                        elif before_presence == "not_reported":
                            outcome = "no_snapshot_identity_reported"
                        else:
                            outcome = "state_observed"

                        self.completion_trace.record(
                            file_id,
                            "completion_live_snapshot_eviction",
                            {
                                "schema": "completion_live_snapshot_eviction.v1",
                                "reason": reason,
                                "snapshot_read_before": before_status,
                                "snapshot_before": before_presence,
                                "retired_job_relation_before": before_relation,
                                "snapshot_read_after": after_status,
                                "snapshot_after": after_presence,
                                "retired_job_relation_after": after_relation,
                                "eviction_result": "failed" if eviction_failed else "completed",
                                "outcome": outcome,
                                "preserve_requested": isinstance(preserve_file_ids, set) and
                                file_id in preserve_file_ids,
                                "release_requested": isinstance(release_file_ids, set) and
                                file_id in release_file_ids,
                                "retired_job_type": self._completion_retired_job_type(expected),
                                "retired_identity_source": identity_source,
                                "root_checkpoint_state": checkpoint_state,
                                "root_checkpoint_freshness": checkpoint_freshness,
                                "retired_job_correlation": _completion_job_correlation(expected),
                            },
                            poll_correlation=poll_correlation,
                        )
                except Exception:
                    pass

    @staticmethod
    def _completion_retired_job_type(identity: object) -> str:
        if not isinstance(identity, tuple) or len(identity) != 2 or \
                type(identity[0]) is not int or identity[0] < 0 or \
                not isinstance(identity[1], str) or not identity[1]:
            return "unknown"
        known_types = {
            LftpJobStatus.Type.PGET.value: "pget",
            LftpJobStatus.Type.GET.value: "get",
            LftpJobStatus.Type.MIRROR.value: "mirror",
        }
        return known_types.get(identity[1], "other")

    @staticmethod
    def _completion_root_checkpoint(
            file_id: str, scan: object, retired_at: Optional[datetime] = None,
    ) -> tuple[str, str]:
        """Summarize only an exact root row from the already-consumed scan."""
        if scan is None:
            return "unknown", "unknown"
        failed = getattr(scan, "failed", None)
        if type(failed) is not bool:
            return "unknown", "unknown"
        if failed:
            return "unknown", "failed"
        scan_time = getattr(scan, "scan_started_at", None)
        if not isinstance(scan_time, datetime):
            return "unknown", "unknown"
        if not isinstance(retired_at, datetime):
            freshness = "unknown"
        else:
            freshness = "stale" if scan_time <= retired_at else "fresh"
        rows = getattr(scan, "files", None)
        if not isinstance(rows, (list, tuple)):
            return "unknown", freshness
        if len(rows) > 4:
            return "unknown", freshness
        matches = []
        for index, row in enumerate(rows):
            if index >= 4:
                break
            name = getattr(row, "name", None)
            pair_id = getattr(row, "path_pair_id", None)
            if isinstance(name, str) and (pair_id is None or isinstance(pair_id, str)) and \
                    ModelFile.build_file_id(name, pair_id) == file_id:
                matches.append(row)
                if len(matches) > 1:
                    return "unknown", freshness
        if len(matches) != 1:
            return "unknown", freshness
        sidecar = getattr(matches[0], "status_sidecar_ready", None)
        if type(sidecar) is not bool:
            return "unknown", freshness
        return ("sidecar_ready" if sidecar else "no_sidecar"), freshness

    def _record_root_progress_decision(
            self, identity: object, *, outcome: str, reason: str,
            decision: str, target_count: int = 0,
    ) -> None:
        """Record one deduplicated active-delta/full-build decision."""
        context = getattr(self._controller, "_Controller__context", None)
        tracer = root_progress_tracer(getattr(context, "breadcrumb_trace", None))
        if tracer is None or not tracer.enabled("debug"):
            return
        model = getattr(self._controller, "_Controller__model", None)
        model_version = getattr(model, "version", None)
        tracer.record(
            identity,
            "decision",
            {
                "decision": decision,
                "outcome": outcome,
                "reason": reason,
                "target_count": max(0, min(target_count, 128)),
                "model_version": model_version if type(model_version) is int else None,
            },
        )

    def begin_final_move_local_root_invalidation(
            self, root_name: str, path_pair_id: Optional[str], generation: int,
    ) -> Optional[int]:
        """Open a local-root invalidation for one physical move attempt."""
        accumulator = _ensure_progressive_scan_state(self._controller, "local")
        return accumulator.begin_root_invalidation(path_pair_id, root_name, generation)

    def finish_final_move_local_root_invalidation(
            self, root_name: str, path_pair_id: Optional[str], token: int, mutated: bool,
            completed_at: Optional[datetime] = None,
    ) -> None:
        """Commit or cancel exactly one local-root physical move attempt."""
        accumulator = _ensure_progressive_scan_state(self._controller, "local")
        accumulator.finish_root_invalidation(path_pair_id, root_name, token, mutated, completed_at)

    def await_native_child_scan(
            self, pair_id: str, root: str, child: str, session: str, token: int, current: Callable[[], bool],
    ) -> None:
        self.__final_folder_presentations.await_child_scan(pair_id, root, ChildScanWait(session, token, child, current))

    def confirm_local_delete(self, file_id: str, path_pair_id: Optional[str]) -> bool:
        """Fence one confirmed delete against the scanner's current session/work."""
        return self.confirm_local_delete_cut(file_id, path_pair_id) is not None

    def confirm_local_delete_cut(self, file_id: str, path_pair_id: Optional[str]) -> LocalScanToken | None:
        """Return the actual scanner cut only after fencing the confirmed delete."""
        process = getattr(self._controller, "_Controller__local_scan_process", None)
        session_token = getattr(process, "session_token", None)
        generation = getattr(process, "generation", None)

        def observed(cut: LocalScanToken | None) -> LocalScanToken | None:
            try:
                if not self.completion_trace.enabled():
                    return cut
                identity = json.loads(file_id)
                if not isinstance(identity, list) or len(identity) != 2 or \
                        identity[0] != path_pair_id or not isinstance(identity[1], str) or \
                        ModelFile.build_file_id(identity[1], identity[0]) != file_id:
                    return cut
                segments = identity[1].replace("\\", "/").split("/")
                if any(segment in ("", ".", "..") for segment in segments):
                    return cut
                known_generation = type(generation) is int and generation >= 0
                self.completion_trace.record(
                    ModelFile.build_file_id(segments[0], path_pair_id),
                    "confirmed_local_delete_source",
                    {
                        "schema": "confirmed_local_delete_source.v1",
                        "delete_confirmed": True,
                        "fence_result": cut is not None,
                        "target_scope": "exact_root" if len(segments) == 1 else "nested_path",
                        "local_scan_binding_known": isinstance(session_token, str) and bool(session_token),
                        "local_generation_known": known_generation,
                        "local_generation": generation if known_generation else None,
                    },
                )
            except Exception:
                pass
            return cut

        try:
            identity = json.loads(file_id)
        except (TypeError, ValueError):
            return observed(None)
        if not isinstance(identity, list) or len(identity) != 2 or \
                identity[0] != path_pair_id or not isinstance(identity[1], str) or \
                ModelFile.build_file_id(identity[1], identity[0]) != file_id:
            return observed(None)
        relative_path = identity[1].replace("\\", "/")
        path_segments = tuple(relative_path.split("/"))
        if not path_segments or any(segment in ("", ".", "..") for segment in path_segments):
            return observed(None)
        root_name = path_segments[0]
        descendant_segments = path_segments[1:]
        existing_accumulator = getattr(
            self._controller, "_Controller__progressive_local_scan_state", None,
        )
        if isinstance(existing_accumulator, _ProgressiveScanAccumulator):
            existing_accumulator.prune_confirmed_local_deletion(
                path_pair_id, root_name, descendant_segments,
            )
        reconciler = getattr(self._controller, "_Controller__progressive_joint_reconciler", None)
        if isinstance(reconciler, JointScanReconciler):
            reconciler.prune_confirmed_local_deletion(
                path_pair_id, root_name, descendant_segments,
            )

        if not isinstance(session_token, str) or not session_token or \
                type(generation) is not int or generation < 0:
            return observed(None)
        accumulator = _ensure_progressive_scan_state(self._controller, "local")
        confirmed = accumulator.confirm_local_deletion(
            path_pair_id, root_name, descendant_segments, generation, session_token,
        )
        return observed(LocalScanToken(session_token, generation) if confirmed else None)

    @staticmethod
    def _pending_completion_provenance(
        controller: Controller, file_id: str,
    ) -> PendingFloorProvenance:
        return controller._Controller__pending_completion_progress.record(file_id).provenance()

    @staticmethod
    def _clear_pending_completion_progress_floor(
        controller: Controller, file_id: str, *, invalidate: bool = False,
    ) -> None:
        """Consume the exact floor, optionally fencing later old-model counter seeding."""
        expected_identity = controller._Controller__pending_completion_progress.clear(file_id, invalidate=invalidate)
        if expected_identity is None:
            return
        model = getattr(controller, "_Controller__model", None)
        clear_provenance = getattr(model, "clear_published_file_job_identity_if_matches", None)
        if callable(clear_provenance):
            model_lock = getattr(controller, "_Controller__model_lock", None)
            try:
                if model_lock is not None and callable(getattr(model_lock, "__enter__", None)):
                    with model_lock:
                        clear_provenance(file_id, expected_identity)
                else:
                    clear_provenance(file_id, expected_identity)
            except (AttributeError, TypeError):
                pass

    @staticmethod
    def _invalidate_pending_completion_progress_floor(
        controller: Controller, file_id: str,
    ) -> None:
        ModelUpdater._clear_pending_completion_progress_floor(controller, file_id, invalidate=True)

    def _capture_pending_completion_progress_floor(
        self,
        file_id: str,
        retired_job_identity: Optional[tuple[int, str]],
        overlays: Mapping[str, ActiveProgressOverlay],
        overlay_identities: Mapping[str, tuple[int, str]],
        *,
        poll_correlation: Optional[str] = None,
        poll_source: str = "unknown",
        retired_identity_resolution: str = "caller_provided",
        retired_identity_source: Optional[str] = None,
        latest_active_scan: object = None,
    ) -> Optional[CapturedCompletionFloor]:
        """Capture accepted live counters before retirement evicts their source."""
        overlay = overlays.get(file_id)
        reader = getattr(getattr(self._controller, "_Controller__model", None), "published_file_with_job_identity", None)

        def read(root_id):
            lock = getattr(self._controller, "_Controller__model_lock", None)
            with lock if callable(getattr(lock, "__enter__", None)) else nullcontext():
                return reader(root_id)

        selected = select_floor(
            file_id, retired_job_identity, overlay,
            overlay_identities.get(file_id) if isinstance(overlay, ActiveProgressOverlay) else None,
            read if callable(reader) else None,
            lookup_failed=retired_identity_resolution == "snapshot_lookup_failed",
        )
        with suppress(Exception):
            if self.completion_trace.enabled():
                publication = self._controller._Controller__pending_completion_progress.record(file_id).publication
                retired_at = publication.retired_at if isinstance(publication, _PendingCompletionPublication) else None
                state, freshness = self._completion_root_checkpoint(file_id, latest_active_scan, retired_at)
                self.completion_trace.record(file_id, "completion_progress_floor_capture", {
                    "schema": "completion_progress_floor_capture.v1",
                    "poll_source": poll_source if poll_source in _COMPLETION_GATE_LFTP_SOURCES else "unknown",
                    "retired_identity_resolution": retired_identity_resolution if retired_identity_resolution in (
                        "caller_provided", "snapshot_reader_unavailable", "snapshot_lookup_succeeded", "snapshot_lookup_failed",
                    ) else "unknown",
                    "retired_job_type": self._completion_retired_job_type(retired_job_identity),
                    "retired_identity_source": retired_identity_source if retired_identity_source in (
                        "pre_poll_status", "builder_snapshot", "caller_provided",
                    ) else "unknown",
                    "root_checkpoint_state": state, "root_checkpoint_freshness": freshness,
                    "retired_job_correlation": _completion_job_correlation(retired_job_identity),
                    "published_job_correlation": _completion_job_correlation(selected.identity),
                    **selected.evidence(file_id, retired_job_identity, retired_identity_resolution),
                }, poll_correlation=poll_correlation)
        return selected.floor

    def _clear_replaced_pending_completion_floors(
        self, statuses: Iterable[LftpJobStatus],
        poll_correlation: Optional[str] = None,
    ) -> None:
        """Drop a retired floor when a distinct active LFTP identity returns."""
        controller = self._controller
        if not isinstance(statuses, (list, tuple)):
            statuses = tuple(statuses)
        final_sources = getattr(controller, "_final_presentation_sources", None)
        if final_sources:
            owners = [status for status in statuses
                      if status.state in (LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING)]
            exact_ids = {getattr(status, "file_id", None) for status in owners}
            unscoped_names = {getattr(status, "name", None) for status in owners
                              if getattr(status, "path_pair_id", None) is None}
            final_sources.transfer_takeover(exact_ids, unscoped_names)
        progress = controller._Controller__pending_completion_progress
        pending = controller._pending_completions
        for status in statuses:
            if status.state not in (LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING):
                continue
            file_id = getattr(status, "file_id", None)
            pending.regular.take_over(file_id, status.id)
            if file_id not in pending:
                continue
            record = progress.record(file_id)
            retired_identity = record.floor_identity
            if not isinstance(retired_identity, tuple) or len(retired_identity) != 2 or \
                    type(retired_identity[0]) is not int or not isinstance(retired_identity[1], str):
                continue
            if type(status.id) is not int or status.id <= retired_identity[0]:
                # LFTP status IDs are monotonic for real jobs.  In particular,
                # a late older row must not revoke the retired job's floor.
                # Synthetic queued rows use negative IDs and are not proof of
                # a replacement; wait for the acknowledged job identity.
                continue
            self.completion_trace.floor(
                file_id, "invalidated", "replacement_identity", record.counters is not None,
                poll_correlation=poll_correlation,
            )
            self._invalidate_pending_completion_progress_floor(controller, file_id)

    def _revoke_stale_model_published_provenance(
            self, statuses_by_file_id: Mapping[str, object],
    ) -> None:
        """Revoke older Model publication identities before retirement capture."""
        model = getattr(self._controller, "_Controller__model", None)
        revoke = getattr(model, "clear_published_file_job_identity_if_replaced", None)
        if not callable(revoke):
            return
        model_lock = getattr(self._controller, "_Controller__model_lock", None)

        def revoke_statuses() -> None:
            for file_id, status in statuses_by_file_id.items():
                if not isinstance(file_id, str) or getattr(status, "state", None) not in (
                        LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING,
                ):
                    continue
                status_id = getattr(status, "id", None)
                status_type = getattr(getattr(status, "type", None), "value", None)
                if type(status_id) is not int or status_id < 0 or \
                        not isinstance(status_type, str) or not status_type:
                    continue
                revoke(file_id, (status_id, status_type))

        try:
            if model_lock is not None and callable(getattr(model_lock, "__enter__", None)):
                with model_lock:
                    revoke_statuses()
            else:
                revoke_statuses()
        except (AttributeError, TypeError):
            pass

    def sync_persist_to_all_builders(self):
        controller = self._controller
        persist = controller._Controller__persist
        move_failure_counts = getattr(persist, "move_failure_counts", {})
        max_move_failures = getattr(controller, "_Controller__MAX_MOVE_FAILURES", 4)
        path_pair_ids = set(getattr(controller, "_Controller__path_pairs_by_id", {}).keys())
        controller._Controller__model_builder.set_downloaded_files(
            model_marker_ids(controller._Controller__persist.downloaded_file_names, path_pair_ids)
        )
        downloaded_timestamps = getattr(persist, "downloaded_timestamps", {})
        controller._Controller__model_builder.set_downloaded_timestamps({
            file_id: timestamp
            for file_id, timestamp in downloaded_timestamps.items()
            if model_marker_parts(file_id, path_pair_ids) is not None
        })
        controller._Controller__model_builder.set_extracted_files(
            model_marker_ids(
                controller._Controller__persist.extracted_file_names,
                path_pair_ids,
            )
        )
        controller._Controller__model_builder.set_stopped_files(
            model_marker_ids(
                controller._Controller__persist.stopped_file_names,
                path_pair_ids,
            )
        )
        persisted_display_floors = getattr(persist, "display_progress_floors", None)
        set_display_floors = getattr(
            controller._Controller__model_builder, "set_persisted_display_progress_floors", None,
        )
        if isinstance(controller._Controller__model_builder, ModelBuilder) and \
                isinstance(persisted_display_floors, dict) and callable(set_display_floors):
            set_display_floors({
                file_id: floor
                for file_id, floor in persisted_display_floors.items()
                if model_marker_parts(file_id, path_pair_ids) is not None
            })
        if hasattr(persist, "move_failure_counts"):
            canonical_move_failure_ids = model_marker_ids(
                set(move_failure_counts), path_pair_ids
            )
            controller._Controller__model_builder.set_move_failed_files(
                {
                    file_id for file_id, count in move_failure_counts.items()
                    if file_id in canonical_move_failure_ids and count >= max_move_failures
                }
            )
        if hasattr(persist, "final_move_succeeded_file_names"):
            controller._Controller__model_builder.set_final_move_succeeded_files(
                model_marker_ids(
                    controller._final_move_succeeded_files_for_model(),
                    path_pair_ids,
                )
            )

    def _evict_completed_snapshot_batch(
            self, model_builder: ModelBuilder, batch: CompletionSnapshotEviction, *,
            reason: str, poll_correlation: str | None,
            retired_identity_sources: Mapping[str, str] | None, checkpoint_scan: object,
    ) -> None:
        evict_snapshots = getattr(model_builder, "evict_recent_live_transfer_snapshots_for_completed_file_ids", None)
        if not callable(evict_snapshots):
            return
        # An empty identity map is meaningful. Unknown ownership cannot
        # authorize name-only eviction of an accepted live snapshot.
        options: dict[str, object] = {"retired_job_identities": batch.retired_identities}
        if batch.preserved_overlay_ids:
            options["preserve_file_ids"] = batch.preserved_overlay_ids
        self._evict_recent_completion_snapshots(
            evict_snapshots, batch.file_ids, reason=reason, poll_correlation=poll_correlation,
            retired_identity_sources=retired_identity_sources, checkpoint_scan=checkpoint_scan,
            **options,
        )

    def _handle_lftp_completion_detection(
        self,
        current_downloading_file_names: list[CompletionEntry],
        should_process_completion_detection: bool,
        retired_queue_dispatches: set[CompletionEntry] | None = None,
        *,
        defer_snapshot_eviction: bool = False,
        retired_job_identities: Optional[Mapping[str, tuple[int, str]]] = None,
        retired_identity_resolution: str = "caller_provided",
        lftp_status_poll_authoritative: Optional[bool] = None,
        lftp_status_snapshot_fresh: Optional[bool] = None,
        lftp_status_poll_healthy: Optional[bool] = None,
        lftp_status_source: Optional[str] = None,
        lftp_status_poll_correlation: Optional[str] = None,
        completion_status_membership_by_file_id: Optional[Mapping[str, Mapping[str, object]]] = None,
        retired_identity_sources: Optional[Mapping[str, str]] = None,
        latest_active_scan: object = None,
    ) -> CompletionSnapshotEviction | None:
        controller = self._controller
        retirement = CompletionRetirement(
            controller._Controller__prev_downloading_file_names, current_downloading_file_names,
            retired_queue_dispatches or (),
        )
        completion_trace_enabled = False
        with suppress(Exception):
            completion_trace_enabled = self.completion_trace.enabled()
        poll_authoritative = bool(
            should_process_completion_detection
            if lftp_status_poll_authoritative is None
            else lftp_status_poll_authoritative
        )
        poll_snapshot_fresh = bool(
            True if lftp_status_snapshot_fresh is None else lftp_status_snapshot_fresh
        )
        poll_healthy = bool(
            should_process_completion_detection
            if lftp_status_poll_healthy is None
            else lftp_status_poll_healthy
        )
        poll_source = (
            lftp_status_source
            if lftp_status_source in _COMPLETION_GATE_LFTP_SOURCES
            else "unknown"
        )
        poll_correlation = _safe_lftp_status_poll_correlation(
            lftp_status_poll_correlation,
        )

        poll = retirement_trace.Poll(poll_authoritative, poll_snapshot_fresh, poll_healthy, poll_source)

        def record_decision(entry: CompletionEntry, outcome: RetirementOutcome, file_id: str | None = None) -> None:
            # Optional observations must not change registration or force a scan.
            with suppress(Exception):
                private_target = private_observation.status_target()
                if not private_target and not completion_trace_enabled:
                    return
                name, pair_id, _ = entry
                if file_id is None:
                    file_id = ModelFile.build_file_id(name, pair_id)
                activity = poll.details(outcome, entry in retirement.previous, entry in retirement.continuing)
                if private_target == file_id:
                    with private_observation.observe_phase(private_target, "completion_decision"):
                        private_observation.emit_status(file_id, "completion_decision", {
                            **activity, "poll": poll_correlation, "poll_authoritative": poll_authoritative,
                            "epoch": getattr(controller, "_Controller__progress_publication_epoch", None),
                            "pair_ref": opaque_trace_correlation(pair_id),
                        })
                if not completion_trace_enabled:
                    return
                stopped = False
                with suppress(Exception):
                    stopped = bool(controller._Controller__is_explicitly_stopped(name, pair_id))
                membership = (completion_status_membership_by_file_id or {}).get(file_id)
                self.completion_trace.record(
                    file_id, outcome.value[0], poll.breadcrumb(outcome, activity, stopped, pair_id, membership),
                    poll_correlation=poll_correlation,
                )

        if not should_process_completion_detection or not poll_authoritative:
            for entry in sorted(retirement.missing, key=_completion_entry_sort_key):
                record_decision(entry, RetirementOutcome.BLOCKED)
            return None

        for entry in sorted(retirement.continuing, key=_completion_entry_sort_key):
            record_decision(entry, RetirementOutcome.RUNNING)
        stopped, pending = retirement.select(
            lambda name, pair: controller._Controller__is_explicitly_stopped(name, pair),
        )
        for entry in sorted(stopped, key=_completion_entry_sort_key):
            record_decision(entry, RetirementOutcome.STOPPED)
        deferred_snapshot_eviction = None
        if pending:
            completed_path_pair_ids = {pair for _, pair, _ in pending}
            completed_file_ids = set(pending.values())
            retired_jobs = retired_job_identities or {}
            for entry in sorted(pending, key=_completion_entry_sort_key):
                file_id = pending[entry]
                controller.logger.info(
                    "Download completion pending (LFTP job finished): {}".format(
                        file_id
                    )
                )
                record_decision(entry, RetirementOutcome.PENDING, file_id)
            controller._pending_completions.register_retirements(pending)
            # Exact retired job authority is independent of whether a UI floor
            # or overlay happened to be available at this transition.
            if poll_authoritative and poll_snapshot_fresh and poll_healthy and poll_source == "fresh_healthy":
                for (name, pair_id, _), file_id in pending.items():
                    controller._pending_completions.regular.retire(
                        file_id, name, pair_id, retired_jobs.get(file_id),
                        _move_publication_binding(controller, file_id, pair_id),
                    )
            live_model = getattr(controller, "_Controller__model", None)
            overlay_snapshot_reader = getattr(live_model, "active_progress_overlays_snapshot", None)
            live_overlay_snapshot: dict[str, ActiveProgressOverlay] = {}
            live_overlay_identity_snapshot: dict[str, tuple[int, str]] = {}
            if callable(overlay_snapshot_reader):
                try:
                    model_lock = getattr(controller, "_Controller__model_lock", None)
                    with model_lock if callable(getattr(model_lock, "__enter__", None)) else nullcontext():
                        snapshot = overlay_snapshot_reader()
                        identity_reader = getattr(
                            live_model, "active_progress_overlay_job_identities_snapshot", None,
                        )
                        identity_snapshot = identity_reader() \
                            if callable(identity_reader) else {}
                    if isinstance(snapshot, dict):
                        live_overlay_snapshot = snapshot
                    if isinstance(identity_snapshot, dict):
                        live_overlay_identity_snapshot = identity_snapshot
                except Exception:
                    live_overlay_snapshot = {}
                    live_overlay_identity_snapshot = {}
            preserve_overlay_file_ids = {
                file_id for file_id in completed_file_ids
                if isinstance(live_overlay_snapshot.get(file_id), ActiveProgressOverlay)
            }
            progress = controller._Controller__pending_completion_progress
            for file_id in pending.values():
                retired_identity = retired_jobs.get(file_id)
                retired_identity_source = retired_identity_sources.get(file_id) \
                    if completion_trace_enabled and isinstance(retired_identity_sources, Mapping) else None
                capture = self._capture_pending_completion_progress_floor(
                    file_id,
                    retired_identity,
                    live_overlay_snapshot,
                    live_overlay_identity_snapshot,
                    poll_correlation=poll_correlation,
                    poll_source=poll_source,
                    retired_identity_resolution=retired_identity_resolution,
                    retired_identity_source=retired_identity_source,
                    latest_active_scan=latest_active_scan if completion_trace_enabled else None,
                )
                if capture is not None:
                    progress.register(file_id, capture)
            eviction = CompletionSnapshotEviction(completed_file_ids, preserve_overlay_file_ids, dict(retired_jobs))
            if defer_snapshot_eviction:
                deferred_snapshot_eviction = eviction
            else:
                self._evict_completed_snapshot_batch(
                    controller._Controller__model_builder, eviction,
                    reason="retirement_immediate",
                    poll_correlation=poll_correlation,
                    retired_identity_sources=retired_identity_sources,
                    checkpoint_scan=latest_active_scan if completion_trace_enabled else None,
                )
            if None in completed_path_pair_ids:
                force_scan_with_caller(controller._Controller__local_scan_process, caller="transfer_retirement")
            else:
                for path_pair_id in sorted(
                        completed_path_pair_ids, key=_completion_optional_sort_key,
                ):
                    force_scan_with_caller(controller._Controller__local_scan_process, path_pair_id, caller="transfer_retirement")
        controller._Controller__prev_downloading_file_names = retirement.current
        return deferred_snapshot_eviction

    def _force_active_scan_for_stoppability(
        self,
        active_file_names: list[tuple[str, Optional[str], Optional[str]]],
        latest_active_scan: object = None,
        now: Optional[datetime] = None,
    ) -> None:
        controller = self._controller
        # Rclone never writes LFTP pget checkpoints.
        backend = getattr(controller, "_Controller__lftp", None)
        active = set() if getattr(backend, "backend_name", "lftp") == "rclone" else {
            ModelFile.build_file_id(name, pair) for name, pair, _ in active_file_names
        }
        controller._active_demand.check_stoppability(
            active, latest_active_scan if active else None, getattr(controller, "_Controller__model", None),
            lambda: controller._Controller__active_scan_process.force_scan(), now or datetime.now(),
        )

    def update(self) -> None:
        """Run one model refresh bracketed by the optional trace cycle."""
        controller = self._controller
        child_trace = ChildTrace(
            self.__child_history, getattr(getattr(controller, "_Controller__context", None), "breadcrumb_trace", None),
            getattr(controller, "_Controller__record_breadcrumb", None), self.__trace_emitter,
        )
        diagnostics = getattr(getattr(controller, "_Controller__context", None), "performance_diagnostics", None)
        model_builder = controller._Controller__model_builder
        with _ModelUpdateDurationSpan(diagnostics, DURATION_MODEL_UPDATE_TRACE_SETUP):
            cycle_id = getattr(controller, "_Controller__stop_resume_trace_cycle_id", 0) + 1
            controller._Controller__stop_resume_trace_cycle_id = cycle_id
            model_builder.begin_stop_resume_trace_cycle(cycle_id)
        build_triggered = False
        lineage_cycle_enabled = update_timing._controller_breadcrumb_effectively_enabled(controller, "model.progress", "debug")
        lineage_cycle_started_ns = time.monotonic_ns() if lineage_cycle_enabled else None
        lineage_cycle_correlation = _safe_lftp_status_poll_correlation(
            getattr(getattr(controller, "_poll_trace", None), "correlation", None)
        ) if lineage_cycle_enabled else None
        update_succeeded = False
        self.__progress_lineage_correlation = None
        set_publication_callback = getattr(controller._Controller__model, "set_version_publication_callback", None)
        if callable(set_publication_callback):
            set_publication_callback(None)
        work_state_lock = getattr(controller, "_Controller__work_state_lock", None)
        # Relocation must observe a consistent scan/status transition.
        guard = None if work_state_lock is None else MeasuredLock(
            work_state_lock, diagnostics,
            partial(_ModelFinalizationBreadcrumbSpan, controller, correlation=lineage_cycle_correlation),
            work=True, correlation_at_release=lambda: getattr(getattr(controller, "_poll_trace", None), "correlation", None),
        )
        try:
            with guard if guard is not None else nullcontext():
                build_triggered = self._update_once(child_trace=child_trace)
                update_succeeded = True
        finally:
            self._checkpoint_ownership.finish(update_succeeded)
            if guard is None or guard.released:
                with suppress(Exception):
                    self.__active_progress_trace.flush()
                child_trace.flush()
            # Keep the no-rebuild case observable and finish only after all
            # model listeners have seen the applied diff.
            try:
                with _ModelUpdateDurationSpan(diagnostics, DURATION_MODEL_UPDATE_TRACE_FINALIZATION):
                    with _ModelFinalizationBreadcrumbSpan(controller, "final_publication", lineage_cycle_correlation):
                        model_builder.finish_stop_resume_trace_cycle(controller._Controller__model, build_triggered)
            except Exception:
                with suppress(Exception):
                    controller.logger.debug("Ignoring stop/resume trace finalization failure", exc_info=True)
            finally:
                current_lineage_correlation = self.__progress_lineage_correlation
                if current_lineage_correlation is not None:
                    try:
                        raw_model_version = getattr(
                            controller._Controller__model, "version", None,
                        )
                        final_details: dict[str, object] = {
                            "outcome": "success" if update_succeeded else "failure",
                        }
                        if type(raw_model_version) is int and raw_model_version >= 0:
                            final_details["model_version"] = raw_model_version
                        _record_lftp_poll_join_breadcrumb(
                            controller, current_lineage_correlation,
                            "updater_finished", final_details,
                        )
                    except Exception:
                        pass
                if lineage_cycle_started_ns is not None and current_lineage_correlation is not None:
                    _record_progress_lineage_summary(
                        controller, current_lineage_correlation,
                        {"updater_cycle_duration_bucket": duration_bucket(
                            max(0, (time.monotonic_ns() - lineage_cycle_started_ns) // 1_000_000),
                        )},
                    )
                # Clear only after the summary has consumed the current span;
                # a stale token must never label the next updater cycle.
                self.__progress_lineage_correlation = None
                if callable(set_publication_callback):
                    try:
                        set_publication_callback(None)
                    except Exception:
                        pass

    def _update_once(self, *, child_trace: ChildTrace) -> bool:
        diagnostics = getattr(getattr(self._controller, "_Controller__context", None), "performance_diagnostics", None)
        stage_timer = StageTimer(diagnostics)
        stage_timer.switch(DURATION_MODEL_UPDATE_STATE_PREPARATION)
        succeeded = False
        try:
            self.__children.begin_update(getattr(self._controller, "_Controller__path_pairs_by_id", ()))
            result = self._update_once_impl(stage_timer, child_trace)
            if self.startup_stage_reads:
                self.__advance_startup_stage_reads()
            succeeded = True
            return result
        finally:
            try:
                self.__active_progress_trace.finish(self._controller, succeeded)
            except Exception:
                pass
            stage_timer.finish()

    def _update_once_impl(self, stage_timer: StageTimer, child_trace: ChildTrace) -> bool:
        controller = self._controller
        diagnostics = getattr(getattr(controller, "_Controller__context", None), "performance_diagnostics", None)
        model_builder = controller._Controller__model_builder
        inventory_revision_getter = getattr(model_builder, "local_library_inventory_revision", None)
        local_inventory_revision_before = inventory_revision_getter() if callable(inventory_revision_getter) else None
        persist = controller._Controller__persist
        model = controller._Controller__model
        completion_progress = controller._Controller__pending_completion_progress
        pending_completions = controller._pending_completions
        scan_publication_before = ScanPublicationBaseline.capture(controller)
        previous_scan_authority_snapshot = scan_publication_before.snapshot
        local_reconciled_before_ids = scan_publication_before.local_reconciled
        joint_authoritative_before_event = scan_publication_before.joint_authoritative

        def annotate_folder_move(file: ModelFile, previous: Optional[ModelFile] = None) -> None:
            file.final_move_active = False
            if (not file.is_dir or file.parent is not None or file.path_pair_id is None
                    or not file.remote_present or file.explicitly_stopped or file.final_move_succeeded
                    or getattr(controller, "_Controller__path_pair_refresh_requested", False)):
                return
            moving = getattr(controller, "_has_active_root_copy", None)
            if callable(moving):
                file.final_move_active = moving(
                    file, _move_publication_binding(controller, file.file_id, file.path_pair_id),
                    _copy_publication_source(file),
                ) is True
            if (file.final_move_active or previous is None or previous.file_id != file.file_id
                    or file.state not in (ModelFile.State.DEFAULT, ModelFile.State.DOWNLOADING)
                    or file.complete_local_coverage or not file.local_size
                    or model_record_visible_state(previous) != "moving"
                    or _copy_publication_source(previous) != _copy_publication_source(file)
                    or not pending_completions.contains_entry((file.name, file.path_pair_id, file.path_pair_name))
                    or (latest_remote_scan is not None and not progressive_mode)
                    or (file.path_pair_id, file.name) in progressive_remote_delta_keys
                    or controller._Controller__is_explicitly_stopped(file.full_path, file.path_pair_id)):
                return
            settling = getattr(controller, "_has_current_native_child_settlement", None)
            if callable(settling):
                # The child owns physical publication and its journal. This
                # only keeps the existing Moving phase across a stale root diff.
                file.final_move_active = settling(file) is True
            if not file.final_move_active:
                file.final_move_active = self.__final_folder_presentations.keep_moving(
                    file.path_pair_id, file.name, local_move_scans(), controller._Controller__is_explicitly_stopped,
                )

        def local_move_scans() -> Optional[_ProgressiveScanAccumulator]:
            scans = getattr(controller, "_Controller__progressive_local_scan_state", None)
            return scans if isinstance(scans, _ProgressiveScanAccumulator) else None

        def keep_completed_folder(old: ModelFile, candidate: ModelFile,
                                  remote: Optional[SystemFile], local: Optional[SystemFile]) -> bool:
            return self.__final_folder_presentations.should_keep(
                old, candidate, model.published_file(candidate.file_id), remote, local,
                scans=local_move_scans(), current_binding=self._completed_folder_move_binding,
                explicitly_stopped=controller._Controller__is_explicitly_stopped(
                    candidate.full_path, candidate.path_pair_id,
                ),
            )

        if not isinstance(getattr(persist, "move_failure_counts", None), dict):
            persist.move_failure_counts = {}
        if not isinstance(getattr(persist, "final_move_succeeded_file_names", None), set):
            persist.final_move_succeeded_file_names = set()
        if not isinstance(getattr(persist, "downloaded_timestamps", None), dict):
            persist.downloaded_timestamps = {}

        if not hasattr(controller, "_Controller__malformed_status_only_file_ids"):
            controller._Controller__malformed_status_only_file_ids = set()
        if not hasattr(controller, "_auto_purge"):
            controller._auto_purge = AutoPurgeCandidates()
        if not hasattr(controller, "_Controller__prev_downloading_file_names"):
            controller._Controller__prev_downloading_file_names = set()
        controller._final_moves.awaiting_scan.intersection_update(persist.final_move_succeeded_file_names)
        pending_completion_ids = pending_completions.snapshot().file_ids
        completion_progress.prune(pending_completion_ids)
        if not hasattr(controller, "_root_retries"):
            controller._root_retries = RootMoveRetries()
        if not hasattr(controller, "_Controller__move_attempt_reservations"):
            controller._Controller__move_attempt_reservations = {}
        if not hasattr(controller, "_Controller__move_attempt_lock"):
            controller._Controller__move_attempt_lock = Lock()
        if not hasattr(controller, "_Controller__last_remote_reconciliation_healthy"):
            controller._Controller__last_remote_reconciliation_healthy = False
        if not hasattr(controller, "_Controller__last_local_reconciliation_healthy"):
            controller._Controller__last_local_reconciliation_healthy = False
        # Progressive scans stream their first authoritative baseline so a
        # new controller/session can populate the model promptly.  Once that
        # baseline exists, partial refresh chunks stay in the reconciler until
        # both sides reach their authority boundary; active LFTP/status inputs
        # continue to update the builder independently below.
        if not hasattr(controller, "_Controller__progressive_joint_authoritative"):
            controller._Controller__progressive_joint_authoritative = False
        if not hasattr(controller, "_Controller__progressive_joint_first_publication"):
            controller._Controller__progressive_joint_first_publication = False
        controller._Controller__progressive_scan_session_changed = False
        controller._Controller__progressive_local_scan_session_changed = False
        controller._Controller__progressive_remote_scan_session_changed = False

        stage_timer.switch(DURATION_MODEL_UPDATE_SCAN_INTAKE)
        final_sources = getattr(controller, "_final_presentation_sources", None)
        if final_sources is not None:
            final_sources.synchronize()

        def sources_drained(remote: Optional[ScannerResult], local: Optional[ScannerResult]) -> None:
            if self.__final_folder_presentations and self.__final_folder_presentations.retire(
                local_move_scans(), self._completed_folder_move_binding,
            ):
                # Fresh Local can match the pre-move partial scan.
                model_builder.request_rebuild()
            private_observation.record_scan(remote, "remote")
            private_observation.record_scan(local)

        drained = ScannerDrain.take(
            lambda side: _pop_scan_updates(controller, side, getattr(controller, f"_Controller__{side}_scan_process")),
            lambda: controller._Controller__active_scan_process.pop_latest_result(), sources_drained=sources_drained,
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
        local_scan_input, remote_scan_input = scan_intake.local, scan_intake.remote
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

        unknown_overlay_changed = False
        # The reconciler owns uncertainty.  The builder only retains its
        # published safety overlay, which may shrink only with source-bucket
        # adoption in this update.
        progressive_source_buckets_adopted = False
        progressive_unknown_before_event = set(scan_publication_before.local_unknown)
        progressive_unknown_after_event = set(progressive_unknown_before_event)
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
        scan_plan, scoped_final_pair_ids = scan.plan, scan.selected_pairs
        joint_local_files, joint_remote_files, joint_unknown_local_ids = scan.local_files, scan.remote_files, scan.unknown
        progressive_joint_delta_keys, progressive_remote_delta_keys = scan.touched, scan.remote_touched
        local_side, remote_side = scan.local, scan.remote
        lifecycle_local_snapshot = local_side.snapshot if local_side is not None else None
        lifecycle_local_authority = local_side.authority if local_side is not None else None
        lifecycle_local_incomplete = local_side.incomplete if local_side is not None else None
        lifecycle_local_completed = local_side.completed if local_side is not None else None
        lifecycle_remote_incomplete = remote_side.incomplete if remote_side is not None else None
        remote_scoped_snapshot = scan.remote_before_exclusions
        remote_filtered_snapshot = remote_side.snapshot if remote_side is not None else None
        if progressive_mode:
            record_reconciliation(
                getattr(getattr(controller, "_Controller__context", None), "breadcrumb_trace", None),
                scan, latest_local_scan, latest_remote_scan,
                pending_completions.snapshot().entries,
                controller._final_moves.published,
                controller._final_moves.awaiting_scan,
            )
        local_noop_inventory_completion_ids = set(scan_plan.local_noop_completion_pairs)
        local_accumulator = local_scan_input.accumulator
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

        def record_scan_result_attribution(source: str, result: ScannerResult) -> None:
            """Expose fixed scan cardinalities without retaining scan identities."""
            if diagnostics is None:
                return
            try:
                if not diagnostics.is_enabled():
                    return
            except Exception:
                return
            metrics = {
                "local": (
                    "local_scan_result_observations", "local_scan_result_root_count",
                    "local_scan_result_scanned_pair_count", "local_scan_result_completed_pair_count",
                    "local_scan_result_unknown_pair_count",
                ),
                "remote": (
                    "remote_scan_result_observations", "remote_scan_result_root_count",
                    "remote_scan_result_scanned_pair_count", "remote_scan_result_completed_pair_count",
                    "remote_scan_result_unknown_pair_count",
                ),
                "active": (
                    "active_scan_result_observations", "active_scan_result_root_count",
                    "active_scan_result_scanned_pair_count", "active_scan_result_completed_pair_count",
                    "active_scan_result_unknown_pair_count",
                ),
            }
            metric_names = metrics.get(source)
            if metric_names is None:
                return
            observations, root_count, scanned_pair_count, completed_pair_count, unknown_pair_count = metric_names
            try:
                diagnostics.increment(observations)
                diagnostics.set_gauges({
                    root_count: len(result.files),
                    scanned_pair_count: scan_pair_count(result, "scanned_path_pair_ids"),
                    completed_pair_count: scan_pair_count(result, "completed_path_pair_ids"),
                    unknown_pair_count: scan_pair_count(result, "unknown_path_pair_ids"),
                })
            except Exception:
                pass

        # Report the effective authority for this tick.  A final progressive
        # result becomes authoritative immediately after this publication
        # bracket, so expose that outcome in the breadcrumb without retaining
        # any file identity or path data.
        joint_authoritative_for_breadcrumb = (
            bool(getattr(controller, "_Controller__progressive_joint_authoritative", False))
            or (progressive_mode and scan_plan.final)
        )

        stage_timer.switch(DURATION_MODEL_UPDATE_STATUS_INGESTION)
        lftp_status_poll_correlation: Optional[str] = None
        status_state = controller._lftp_status
        pre_poll_lftp_statuses = list(status_state.rows or [])
        # Fence a status request at submission time.  A Queue/Stop/reconfigure
        # can complete while an async owner is still obtaining this snapshot.
        with controller._Controller__model_lock:
            lftp_status_publication_epoch = getattr(
                controller, "_Controller__progress_publication_epoch", 0,
            )
        poll_decision_diagnostics: dict[str, object] = {}
        now = datetime.now()
        current_lftp_status_poll_healthy = getattr(controller._Controller__lftp, "last_status_poll_healthy", True)
        # Capture the controller's active LFTP identity before a fresh empty
        # status can retire it below. The active scanner also receives
        # extracting and pending-completion roots, so only this bounded
        # handoff can later authorize a delayed scan to wake an idle poller.
        pre_poll_active_lftp_file_ids = {
            ModelFile.build_file_id(file_name, path_pair_id)
            for file_name, path_pair_id, _ in (
                list(controller._Controller__active_downloading_file_names) +
                list(controller._Controller__prev_downloading_file_names)
            )
        }
        pre_poll_active_lftp_file_ids.update({
            status.file_id
            for status in pre_poll_lftp_statuses
            if status.state in (LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING)
        })
        active_scan_trace_enabled = latest_active_scan is not None and \
            update_timing._controller_breadcrumb_effectively_enabled(controller, "scan.authority", "info")
        pre_poll_active_scan_targets: list[tuple[str, str, Optional[str]]] = []
        pre_poll_active_scan_targets_incomplete = False
        if active_scan_trace_enabled:
            try:
                (
                    pre_poll_active_scan_targets,
                    pre_poll_active_scan_targets_incomplete,
                ) = _sample_pre_poll_active_scan_targets(
                    controller, pre_poll_active_lftp_file_ids,
                )
            except Exception:
                # Diagnostics must not change the active scan or polling path.
                pre_poll_active_scan_targets_incomplete = True
        active_scan_poll_wakeup = controller._active_demand.needs_status(
            latest_active_scan, idle=status_state.idle_authoritative, retry=status_state.retry_active,
        )
        take_manual_refresh = getattr(controller, "take_manual_retry_status_refresh", None)
        manual_refresh_due = callable(take_manual_refresh) and take_manual_refresh(now) is True
        request = status_state.request(
            now, manual_refresh=manual_refresh_due, scan_wake=active_scan_poll_wakeup,
            backend_healthy=current_lftp_status_poll_healthy,
        )
        # Snapshot the decision inputs before a fresh poll can change cache,
        # idle authority, retry state, or its next cadence.  This remains
        # diagnostic-only and is built only under the existing debug gate.
        if _active_delta_rejection_trace_enabled(controller):
            poll_decision_diagnostics = _active_delta_poll_decision_diagnostics(
                controller, model_builder, latest_active_scan, poll_due=request.due,
                poll_due_reason=request.reason,
            )
        observation = LftpStatusObservation("not_due")
        if request.due:
            observation = observe_status_poll(
                controller._get_lftp_status_snapshot, datetime.now,
                verify_native_empty=controller._has_current_complete_lftp_membership
                if isinstance(controller._Controller__lftp, Lftp) else None,
            )
            if observation.error is not None:
                controller.logger.warning("Caught transfer backend error: {}".format(str(observation.error)))
                observation = observation._replace(finished_at=datetime.now())

        # Native status consumption may settle an operation. Bind retry to the epoch after that handoff.
        with controller._Controller__model_lock if observation.settled else nullcontext():
            intake = status_state.consume(
                observation, lftp_status_publication_epoch,
                current_epoch=getattr(controller, "_Controller__progress_publication_epoch", 0),
                is_stopped=getattr(controller, "_Controller__is_explicitly_stopped", None),
            )
        lftp_statuses = intake.rows
        lftp_status_snapshot_fresh = intake.fresh
        lftp_status_poll_healthy = intake.healthy
        fresh_healthy_status = intake.fresh_healthy
        accepted_status_snapshot = intake.accepted_snapshot
        lftp_status_retry_delay = intake.retry_delay
        recovering_from_unhealthy_poll = intake.recovered
        if intake.observation.kind == "healthy":
            # A Remote replacement changes the admitted source reference even if the rendered root matches.
            self.__healthy_mirror_sources = healthy_mirror_sources(
                lftp_statuses, model_builder.get_remote_source_root,
            ) if isinstance(model_builder, ModelBuilder) else {}
            if not lftp_statuses and pre_poll_active_lftp_file_ids:
                controller._active_demand.await_status(pre_poll_active_lftp_file_ids)

        if intake.observation.settled:
            accept_display_status = getattr(controller, "_accept_ordinary_stop_display_status", None)
            if callable(accept_display_status):
                accept_display_status(lftp_statuses if intake.source == "fresh_healthy" else None)
        if intake.observation.completed and _lftp_status_lineage_trace_enabled(controller):
            poll_correlation_reader = getattr(
                controller, "_take_lftp_status_poll_correlation", None,
            )
            if callable(poll_correlation_reader):
                try:
                    lftp_status_poll_correlation = _safe_lftp_status_poll_correlation(
                        poll_correlation_reader()
                    )
                except Exception:
                    lftp_status_poll_correlation = None
            _record_lftp_poll_join_breadcrumb(
                controller, lftp_status_poll_correlation,
                "status_consumed",
                {
                    "source": intake.source
                    if intake.source in _COMPLETION_GATE_LFTP_SOURCES else "unknown",
                    "fresh": bool(lftp_status_snapshot_fresh),
                    "healthy": bool(lftp_status_poll_healthy),
                },
            )
            _record_progress_lineage(
                controller, lftp_status_poll_correlation, "status_consume",
                {"source": intake.source, "fresh": lftp_status_snapshot_fresh,
                 "healthy": lftp_status_poll_healthy},
            )
            self.__progress_lineage_correlation = lftp_status_poll_correlation
            set_publication_callback = getattr(model, "set_version_publication_callback", None)
            if callable(set_publication_callback) and lftp_status_poll_correlation is not None:
                def record_publication(global_version: int, scope_version: int) -> None:
                    _record_progress_lineage(
                        controller, lftp_status_poll_correlation, "model_mutation",
                        {"outcome": "mutated", "model_version": global_version,
                         "scope_version": scope_version},
                    )
                set_publication_callback(record_publication)

        # Grab the latest extract results.
        latest_extract_statuses = controller.extract_process.pop_latest_statuses()
        latest_validation_statuses = controller.validate_process.pop_latest_statuses()

        extraction = ExtractionBatch.observe(
            latest_extract_statuses, controller.extract_process.pop_completed(), controller.extract_process.pop_failed(),
        )
        previous_malformed_status_only_file_ids = set(controller._Controller__malformed_status_only_file_ids)
        if latest_active_scan is not None:
            controller._Controller__malformed_status_only_file_ids.update(latest_active_scan.malformed_status_only_file_ids)

        # Update list of active file names.
        raw_lftp_statuses = lftp_statuses
        raw_lftp_status_count = len(raw_lftp_statuses)
        raw_status_rows = status_rows_by_file_id(raw_lftp_statuses)
        raw_status_id_counts = {file_id: len(rows) for file_id, rows in raw_status_rows.items()}
        raw_duplicate_status_file_ids = {
            file_id for file_id, count in raw_status_id_counts.items() if count > 1
        }
        evict_ambiguous_status_snapshots = getattr(
            model_builder, "evict_ambiguous_lftp_status_snapshots", None,
        )
        if raw_duplicate_status_file_ids and callable(evict_ambiguous_status_snapshots):
            evict_ambiguous_status_snapshots(raw_duplicate_status_file_ids)
        active_status_file_ids = set(raw_status_rows)
        # Only a fresh healthy snapshot can prove a marked job disappeared.
        # An empty error or an in-flight poll is not a lifecycle transition.
        if accepted_status_snapshot:
            controller._Controller__malformed_status_only_file_ids.intersection_update(active_status_file_ids)
        ownership_only_statuses = self._checkpoint_ownership.reconcile(
            _checkpoint_scope(controller), pre_poll_lftp_statuses, raw_status_rows, previous_malformed_status_only_file_ids,
            latest_active_scan, intake.source, accepted_status_snapshot,
        )
        lftp_statuses = [
            ownership_only_statuses.get(status.file_id, status) for status in lftp_statuses
            if status.file_id not in controller._Controller__malformed_status_only_file_ids or
            status.file_id in ownership_only_statuses
        ]
        # Keep this authoritative post-filter intake count before display-only
        # pending-dispatch augmentation can add synthetic queued statuses.
        post_filter_lftp_statuses = lftp_statuses
        post_filter_lftp_status_count = len(post_filter_lftp_statuses)

        try:
            self.__active_progress_trace.intake(
                controller, pre_poll_active_lftp_file_ids, raw_lftp_statuses, post_filter_lftp_statuses,
                polled=intake.observation.polled_rows, source=intake.source, fresh=lftp_status_snapshot_fresh,
                healthy=lftp_status_poll_healthy, correlation=lftp_status_poll_correlation,
                epoch=lftp_status_publication_epoch,
            )
        except Exception:
            pass

        private_target = private_observation.status_target()
        if private_target:
            with private_observation.observe_phase(private_target, "status_intake"):
                private_observation.record_status_intake(private_target, {
                    "poll": lftp_status_poll_correlation,
                    "poll_timing": "intake_only", "job_process_pid": "unavailable",
                    "job_exit": "unavailable",
                    "epoch": getattr(controller, "_Controller__progress_publication_epoch", None),
                    "source": intake.source, "fresh": bool(lftp_status_snapshot_fresh),
                    "healthy": bool(lftp_status_poll_healthy),
                    "retry_active": bool(controller._lftp_status.retry_active),
                    "scheduled_retry_ms": int(lftp_status_retry_delay.total_seconds() * 1000)
                    if lftp_status_retry_delay is not None else None,
                    "failure_reason": _lftp_status_poll_failure_reason(controller._Controller__lftp, intake.observation.error)
                    if lftp_status_retry_delay is not None else None,
                }, previous=pre_poll_lftp_statuses, raw=raw_lftp_statuses, filtered=post_filter_lftp_statuses)

        _record_lftp_status_membership_transition(
            controller, pre_poll_lftp_statuses, raw_lftp_statuses,
            post_filter_lftp_statuses,
            previous_malformed_ids=previous_malformed_status_only_file_ids,
            current_malformed_ids=controller._Controller__malformed_status_only_file_ids,
            source=intake.source, fresh=lftp_status_snapshot_fresh,
            healthy=lftp_status_poll_healthy,
            poll_correlation=lftp_status_poll_correlation,
        )

        progress = ProgressPublication(
            model, controller._Controller__model_lock,
            ProgressPoll(intake, status_state, lftp_status_publication_epoch, raw_status_rows,
                         post_filter_lftp_statuses, pre_poll_lftp_statuses, self.__healthy_mirror_sources),
            ProgressAuthority(
                current_model=lambda: controller._Controller__model is model,
                read_epoch=lambda default: getattr(controller, "_Controller__progress_publication_epoch", default),
                root_epoch=lambda file_id: getattr(controller, "_Controller__transfer_lifecycle_epochs", {}).get(file_id, 0),
                stopped=getattr(controller, "_Controller__is_explicitly_stopped", lambda name, pair: False),
                ordinary_peers=getattr(controller, "_ordinary_stop_display_overlays", None),
                refresh_owners=getattr(controller, "_path_pair_refresh_display_owners", None),
                refresh_command_targets=getattr(controller, "_refresh_model_file_command_identities_locked", None),
            ),
            pending=pending_completions, floors=completion_progress,
            clear_floor=partial(self._clear_pending_completion_progress_floor, controller),
            trace=self.completion_trace, poll_correlation=lftp_status_poll_correlation,
        )

        def diagnostic_target_root_ids(
                extra_ids: object = (), *, root_proof: bool = False,
                current_active_ids: Optional[Iterable[str]] = None,
        ) -> tuple[str, ...]:
            """Prioritize roots already selected by this update's bounded work."""
            try:
                category = "scan.root_shape" if root_proof else "scan.authority"
                if not update_timing._controller_breadcrumb_effectively_enabled(controller, category, "info"):
                    return ()
                if current_active_ids is None:
                    current_active_ids = (
                        status.file_id for status in post_filter_lftp_statuses
                        if status.state in (
                            LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING,
                        ) and isinstance(status.file_id, str)
                    )
                intents = getattr(controller, "_Controller__deferred_queue_intents", None)
                return sample_update_roots(
                    pending_completions.snapshot().file_ids, current_active_ids, pre_poll_active_lftp_file_ids,
                    intents.keys() if isinstance(intents, Mapping) else (), extra_ids,
                    (file_id for file_id, _ in current_local_scan_root_targets()),
                    final_pairs=scoped_final_pair_ids, local=joint_local_files, remote=joint_remote_files,
                )
            except Exception:
                # Optional selection must not change model route or eligibility.
                return ()

        _record_lftp_status_breadcrumb(
            controller,
            lftp_statuses,
            source=intake.source,
            fresh=lftp_status_snapshot_fresh,
            healthy=lftp_status_poll_healthy,
            poll_due=request.due,
            poll_error=intake.observation.error,
            poll_correlation=lftp_status_poll_correlation,
            raw_status_count=raw_lftp_status_count,
        )
        # Render Queue intent for this already-started tick before the fresh
        # reconciliation below transfers an absent fast GET to completion
        # ownership. The synthetic row is display-only; all reconciliation and
        # authorization keeps using the raw authoritative status snapshot.
        pending_statuses = getattr(controller, "_lftp_statuses_with_pending_dispatches", None)
        displayed_lftp_statuses = pending_statuses(lftp_statuses) \
            if callable(pending_statuses) else lftp_statuses
        _record_pending_queue_overlay_publications(
            controller, lftp_statuses, displayed_lftp_statuses,
        )
        retired_queue_dispatches: set[tuple[str, Optional[str], Optional[str]]] = set()
        retired_final_folder_file_ids: set[str] = set()
        if fresh_healthy_status:
            reconcile_pending_queues = getattr(
                controller, "_reconcile_pending_queue_dispatches_from_fresh_status", None
            )
            if callable(reconcile_pending_queues):
                idle_completion_proven_file_ids: Optional[set[str]] = None
                if not lftp_statuses:
                    pending_dispatches = _pending_queue_attempts(controller)
                    idle_completion_proven_file_ids = set()
                    is_reconciled = getattr(controller, "is_path_pair_reconciled", None)
                    has_complete_coverage = getattr(model_builder, "has_complete_local_coverage", None)
                    has_verified_staging_identity = getattr(
                        model_builder, "has_verified_complete_staging_remote_identity", None,
                    )
                    # Rows filtered for publication cannot certify an idle transport.
                    if not raw_lftp_statuses and callable(is_reconciled) and callable(has_complete_coverage) and \
                            callable(has_verified_staging_identity):
                        for file_id, dispatch in pending_dispatches.items():
                            if not isinstance(file_id, str):
                                continue
                            path_pair_id = getattr(dispatch, "path_pair_id", None)
                            try:
                                if is_reconciled(path_pair_id) and \
                                        has_complete_coverage(file_id) is True and \
                                        has_verified_staging_identity(file_id) is True:
                                    idle_completion_proven_file_ids.add(file_id)
                            except Exception:
                                continue
                reconciled_dispatches = reconcile_pending_queues(
                    lftp_statuses, idle_completion_proven_file_ids,
                    diagnostic_statuses=raw_lftp_statuses,
                    filtered_status_file_ids=getattr(
                        controller, "_Controller__malformed_status_only_file_ids", set(),
                    ),
                    poll_correlation=lftp_status_poll_correlation,
                    retired_final_folder_file_ids=retired_final_folder_file_ids,
                )
                if isinstance(reconciled_dispatches, set):
                    retired_queue_dispatches = {
                        entry for entry in reconciled_dispatches
                        if isinstance(entry, tuple) and len(entry) == 3 and
                        isinstance(entry[0], str)
                    }
                if not lftp_statuses and pending_dispatches:
                    # No completion proof means the optimistic Queue remains
                    # the owner. Reuse the existing status cadence until LFTP
                    # reports a lifecycle row or scanners prove completion.
                    status_state.refresh_at(datetime.now() + timedelta(seconds=status_state.retry_seconds))
            confirm_download_starts = getattr(controller, "_confirm_fresh_healthy_download_starts", None)
            if callable(confirm_download_starts):
                confirm_download_starts(lftp_statuses)
        if retired_final_folder_file_ids:
            displayed_lftp_statuses = [
                status for status in displayed_lftp_statuses
                if status.file_id not in retired_final_folder_file_ids
            ]
        # When this same tick also carries both final scan sides, do not keep
        # a synthetic Queue row in front of the newly handed-off completion:
        # it would delay an otherwise exact fast GET by one extra idle update.
        # Without that scan authority, retain the one-tick Queue display while
        # the pending-completion owner waits for its proof.
        lftp_statuses = lftp_statuses if retired_queue_dispatches and scan_plan.final \
            else displayed_lftp_statuses
        current_downloading_file_names = [
            (s.name, s.path_pair_id, s.path_pair_name)
            for s in lftp_statuses if s.state == LftpJobStatus.State.RUNNING
        ]
        # Duplicate rows are ambiguous, not a proved transfer retirement.
        # Keep their running identities in completion detection only, so an
        # invalid filtered poll cannot turn a live floor into a completion.
        completion_downloading_file_names = list(current_downloading_file_names)
        if raw_duplicate_status_file_ids:
            completion_downloading_file_names.extend(
                (s.name, s.path_pair_id, s.path_pair_name)
                for s in raw_lftp_statuses
                if s.file_id in raw_duplicate_status_file_ids and
                s.state == LftpJobStatus.State.RUNNING
            )
        snapshot_identity_reader = getattr(
            type(model_builder), "recent_live_transfer_snapshot_identities", None,
        )
        try:
            trace_retirement = self.completion_trace.enabled()
        except Exception:
            trace_retirement = False
        retired_job_identities, retired_identity_resolution, retired_identity_sources = resolve_retired_jobs(
            controller._Controller__prev_downloading_file_names | retired_queue_dispatches,
            pre_poll_lftp_statuses,
            (lambda ids: model_builder.recent_live_transfer_snapshot_identities(ids))
            if callable(snapshot_identity_reader) else None,
            trace_sources=trace_retirement,
        )

        completion_status_membership_by_file_id = None
        if trace_retirement:
            with suppress(Exception):
                completion_status_membership_by_file_id = retirement_trace.status_membership(
                    controller._Controller__prev_downloading_file_names, completion_downloading_file_names,
                    raw_lftp_statuses, post_filter_lftp_statuses, displayed_lftp_statuses,
                    _pending_queue_attempts(controller), raw_duplicate_status_file_ids,
                )
        self._revoke_stale_model_published_provenance(
            progress.statuses,
        )
        completion_snapshot_evictions = self._handle_lftp_completion_detection(
            completion_downloading_file_names,
            lftp_status_poll_healthy or bool(lftp_statuses),
            retired_queue_dispatches,
            defer_snapshot_eviction=True,
            retired_job_identities=retired_job_identities,
            retired_identity_resolution=retired_identity_resolution,
            lftp_status_snapshot_fresh=lftp_status_snapshot_fresh,
            lftp_status_poll_healthy=lftp_status_poll_healthy,
            lftp_status_source=intake.source,
            lftp_status_poll_correlation=lftp_status_poll_correlation,
            completion_status_membership_by_file_id=completion_status_membership_by_file_id,
            retired_identity_sources=retired_identity_sources,
            latest_active_scan=latest_active_scan,
        )
        self._clear_replaced_pending_completion_floors(
            raw_lftp_statuses, poll_correlation=lftp_status_poll_correlation,
        )
        controller._Controller__active_downloading_file_names = current_downloading_file_names
        if controller._Controller__malformed_status_only_file_ids != previous_malformed_status_only_file_ids:
            status_state.refresh_at()
        if extraction.statuses is not None:
            controller._Controller__active_extracting_file_names = extraction.active(lambda pair: controller._Controller__get_path_pair(pair))
        controller._Controller__temp_diag(
            "update_model",
            lftp_status_source=intake.source,
            lftp_status_poll_healthy=lftp_status_poll_healthy,
            lftp_status_snapshot_fresh=lftp_status_snapshot_fresh,
            lftp_status_count=len(lftp_statuses),
            active_downloading_count=len(controller._Controller__active_downloading_file_names),
            active_extracting_count=len(controller._Controller__active_extracting_file_names),
            last_lftp_status_count=(
                len(controller._lftp_status.rows)
                if controller._lftp_status.rows is not None
                else None
            ),
            next_lftp_status_poll_at=controller._lftp_status.next_poll_at,
            lftp_status_cache_expires_at=controller._lftp_status.expires_at,
        )

        # Pending proof results are separate from active presentation. They
        # are accepted only for this exact current scanner and retirement.
        regular_checks = pending_completions.regular
        authority = _regular_authority(controller, pending_completions)
        active_process = controller._Controller__active_scan_process
        regular_checks.observe(latest_active_scan, getattr(active_process, "generation", -1), authority)

        # Update the active scanner's state.
        controller._Controller__set_active_scanner_files(
            controller._Controller__active_downloading_file_names
            + controller._Controller__active_extracting_file_names
            + list(pending_completions.snapshot().entries)
        )
        self._force_active_scan_for_stoppability(
            controller._Controller__active_downloading_file_names,
            latest_active_scan,
        )
        scanner = getattr(controller, "_Controller__active_scanner", None)
        request_setter = getattr(scanner, "set_pending_regular_requests", None)
        if callable(request_setter):
            regular_checks.schedule(authority, request_setter, active_process.force_scan)

        stage_timer.switch(DURATION_MODEL_UPDATE_BUILDER_SYNC)
        scan_adoption_trace_enabled = update_timing._controller_breadcrumb_effectively_enabled(
            controller, _SCAN_ADOPTION_TRACE_CATEGORY, "info",
        )
        previous_local_scan_generation = previous_scan_authority_snapshot.get(
            "local_scan_generation",
        )
        local_scan_new_authority = latest_local_scan is not None and (
            not progressive_mode
            or bool(getattr(controller, "_Controller__progressive_local_scan_session_changed", False))
            or type(previous_local_scan_generation) is not int
            or scan_generation(latest_local_scan) != previous_local_scan_generation
        )
        current_local_scan_tick = None
        if scan_adoption_trace_enabled or update_timing._controller_breadcrumb_effectively_enabled(
                controller, "scan.authority", "info",
        ):
            current_local_scan_tick = _local_scan_tick_details(
                latest_local_scan, progressive_mode=progressive_mode,
                new_authority=bool(local_scan_new_authority),
            )
        try:
            numeric_setter = getattr(model_builder, "set_numeric_progress_trace", None)
            if callable(numeric_setter):
                numeric_setter(root_progress_tracer(getattr(controller._Controller__context, "breadcrumb_trace", None)))
        except Exception:
            pass
        active_scan_numeric_provenance = {}
        try:
            if latest_active_scan is not None:
                active_scan_numeric_provenance = {
                    "active_generation": scan_generation(latest_active_scan),
                    "active_produced_ms": int(latest_active_scan.timestamp.timestamp() * 1000),
                    "active_admitted_ms": int(time.time_ns() // 1_000_000),
                }
        except Exception:
            pass
        model_builder.set_stop_resume_trace_cycle_context({
            "lftp_status_source": intake.source,
            "lftp_poll_correlation": lftp_status_poll_correlation,
            "lftp_status_healthy": lftp_status_poll_healthy,
            "lftp_status_fresh": lftp_status_snapshot_fresh,
            "lftp_status_count": len(lftp_statuses),
            "input_provenance": _status_input_provenance(controller),
            "active_scan_provenance": active_scan_numeric_provenance,
            "active_scan_arrived": latest_active_scan is not None,
            "local_scan_arrived": latest_local_scan is not None,
            "remote_scan_arrived": latest_remote_scan is not None,
            "local_scan_tick": current_local_scan_tick,
        })
        # Update model builder state.
        pair_source_adoptions: dict[Optional[str], PairSourceAdoption] = {}

        staged_pair_build: Optional[_AuthoritativePairBuild] = None
        finish_pair_render = None
        authoritative_pair_fallback_reason: Optional[str] = None
        added_local_source_pair = None
        local_source_render_waiting = False
        local_source_render = self.__local_addition_render
        if local_source_render.pending is not None:
            if scan_plan.allowed or joint_unknown_local_ids:
                # Changed/incomplete structural work keeps its ordinary route.
                local_source_render.abandon(controller)
            else:
                added_local_source_pair = local_source_render.settle(controller, model, model_builder)
                if local_source_render.pending is not None:
                    local_noop_inventory_completion_ids.discard(local_source_render.pending.file.path_pair_id)
        elif (type(model_builder) is ModelBuilder and progressive_mode
                and joint_authoritative_before_event and scan_plan.final
                and scan_plan.allowed and scan_plan.comparison_proven
                and latest_local_scan is not None and latest_remote_scan is None
                and not joint_unknown_local_ids
                and len(progressive_joint_delta_keys) == 1):
            (addition_pair, addition_name), = progressive_joint_delta_keys
            additions = [source for source in joint_local_files
                         if (source.path_pair_id, source.name) == (addition_pair, addition_name)]
            if (isinstance(addition_pair, str) and addition_pair in local_reconciled_before_ids
                    and addition_pair not in scan_publication_before.local_unknown
                    and len(additions) == 1 and not any(
                        (source.path_pair_id, source.name) == (addition_pair, addition_name)
                        for source in joint_remote_files
                    )):
                local_source_render_waiting = local_source_render.start(
                    controller, model, model_builder, additions[0], latest_local_scan, raw_lftp_statuses,
                )
                if local_source_render_waiting:
                    local_noop_inventory_completion_ids.update(local_scan_input.final_event_pairs)
                    local_noop_inventory_completion_ids.discard(addition_pair)
        local_scan_failed = False
        remote_files: list[SystemFile] = []
        if latest_remote_scan is not None:
            record_scan_result_attribution("remote", latest_remote_scan)
            remote_scan_failed = bool(getattr(latest_remote_scan, "failed", False))
            if progressive_mode:
                remote_files = joint_remote_files
                remote_accumulator = getattr(controller, "_Controller__progressive_remote_scan_state", None)
                if not remote_scan_failed and isinstance(model_builder, ModelBuilder) and \
                        isinstance(remote_accumulator, _ProgressiveScanAccumulator) and \
                        remote_accumulator.session_token == getattr(latest_remote_scan, "session_token", None):
                    model_builder.rebind_startup_folder_progress_sources(remote_accumulator.accepted_root_source)
            else:
                remote_files = _merge_targeted_legacy_scan_files(
                    controller,
                    "remote",
                    latest_remote_scan,
                    filter_excluded_files(latest_remote_scan.files, controller._transfer_settings.exclude_patterns),
                )
            remote_final = bool(getattr(latest_remote_scan, "is_scan_final", True)) and \
                not bool(getattr(latest_remote_scan, "unknown_path_pair_ids", set()))
            if remote_final and not progressive_mode:
                controller._Controller__last_remote_reconciliation_healthy = not remote_scan_failed
            if not remote_scan_failed and not progressive_mode:
                model_builder.set_remote_files(remote_files)
            if not remote_scan_failed:
                _record_selected_root_scan_join(
                    controller, latest_remote_scan, side="remote",
                    pending_targets=pending_completions.snapshot().entries,
                )
            if update_timing._controller_breadcrumb_effectively_enabled(controller, "scan.result", "info"):
                controller._Controller__record_breadcrumb(
                    stage="scan",
                    message="remote_scan_result",
                    details={
                        "file_count": len(remote_files),
                        "failed": remote_scan_failed,
                        "error_message": latest_remote_scan.error_message,
                        "is_progress": bool(getattr(latest_remote_scan, "is_progress", False)),
                        "is_scan_final": bool(getattr(latest_remote_scan, "is_scan_final", True)),
                        "generation": scan_generation(latest_remote_scan),
                        "scanned_pair_count": scan_pair_count(latest_remote_scan, "scanned_path_pair_ids"),
                        "completed_pair_count": scan_pair_count(latest_remote_scan, "completed_path_pair_ids"),
                        "unknown_pair_count": scan_pair_count(latest_remote_scan, "unknown_path_pair_ids"),
                        "joint_publication_allowed": scan_plan.allowed,
                        "joint_authoritative": joint_authoritative_for_breadcrumb,
                        "joint_local_root_count": len(joint_local_files),
                        "joint_remote_root_count": len(joint_remote_files),
                    },
                    event_type="failure" if remote_scan_failed else "state_transition",
                    category="scan.result",
                    level="info",
                    corr_id=controller._Controller__trace_corr_id_from_files(remote_files, "remote_scan"),
                )
        if latest_local_scan is not None:
            record_scan_result_attribution("local", latest_local_scan)
            # A failed local scan may contain a partial/empty result. Keep the
            # last authoritative local snapshot and its history until a
            # healthy scan proves absence.
            local_scan_failed = bool(getattr(latest_local_scan, "failed", False))
            local_final = bool(getattr(latest_local_scan, "is_scan_final", True)) and \
                not bool(getattr(latest_local_scan, "unknown_path_pair_ids", set()))
            inventory_observer = getattr(model_builder, "observe_local_scan_result", None)
            if callable(inventory_observer):
                raw_scanned_ids = getattr(latest_local_scan, "scanned_path_pair_ids", set())
                raw_completed_ids = getattr(latest_local_scan, "completed_path_pair_ids", set())
                raw_unknown_ids = getattr(latest_local_scan, "unknown_path_pair_ids", set())
                inventory_observer(
                    set(raw_scanned_ids) if isinstance(raw_scanned_ids, set) else set(),
                    set(raw_completed_ids) if isinstance(raw_completed_ids, set) else set(),
                    set(raw_unknown_ids) if isinstance(raw_unknown_ids, set) else set(),
                    local_scan_failed,
                    set(getattr(controller, "_Controller__path_pairs_by_id", {}).keys()) or {None},
                    set(getattr(latest_local_scan, "recoverable_failure_path_pair_ids", set()) or set()),
                    getattr(latest_local_scan, "terminal_failure_path_pair_ids", None),
                    getattr(latest_local_scan, "local_access_denied_pairs", None),
                )
            if local_final and not progressive_mode:
                controller._Controller__last_local_reconciliation_healthy = not local_scan_failed
            recovered_extracted_file_ids = []
            if not local_scan_failed and local_final:
                if not progressive_mode:
                    accepted_local_files = _merge_targeted_legacy_scan_files(
                        controller, "local", latest_local_scan, latest_local_scan.files,
                    )
                    _run_local_root_proof_writer(
                        controller, model_builder, "set_local_files", "legacy_scan_final",
                        lambda: model_builder.set_local_files(accepted_local_files),
                        target_ids=lambda: diagnostic_target_root_ids(
                            (ModelFile.build_file_id(file.name, file.path_pair_id) for file in accepted_local_files),
                            root_proof=True,
                        ),
                    )
                    _record_selected_root_scan_join(
                        controller, latest_local_scan, side="local",
                        pending_targets=pending_completions.snapshot().entries,
                        local_scan_mode="legacy", accepted_local_roots=accepted_local_files,
                        selected_root_targets=current_local_scan_root_targets(),
                    )
                    inventory_completion = getattr(model_builder, "record_local_inventory_completion", None)
                    if callable(inventory_completion):
                        completed_ids = set(getattr(latest_local_scan, "completed_path_pair_ids", set()))
                        if not completed_ids:
                            completed_ids = set(getattr(latest_local_scan, "scanned_path_pair_ids", {None}))
                        inventory_completion(completed_ids)
                if scan_adoption_trace_enabled and local_scan_new_authority:
                    try:
                        _record_scan_adoption_breadcrumb(
                            controller,
                            local_scan_generation=scan_generation(latest_local_scan),
                            local_scan_final=local_final,
                            local_scan_healthy=True,
                            phase="source_accepted",
                            source_roots=latest_local_scan.files,
                            source_adoption=(
                                "awaiting_joint" if progressive_mode else "accepted_current"
                            ),
                            local_scan_tick=current_local_scan_tick,
                        )
                    except Exception:
                        controller.logger.debug("Ignoring scan adoption breadcrumb failure", exc_info=True)
                raw_recovered_ids = getattr(latest_local_scan, "managed_extract_file_ids", [])
                if isinstance(raw_recovered_ids, (list, tuple, set)):
                    recovered_items = cast(list[object] | tuple[object, ...] | set[object], raw_recovered_ids)
                    recovery_pair_ids = set(getattr(controller, "_Controller__path_pairs_by_id", {}))
                    recovered_extracted_file_ids = [
                        file_id for file_id in recovered_items
                        if isinstance(file_id, str) and model_marker_parts(file_id, recovery_pair_ids) is not None
                    ]
                persist.extracted_file_names.update(recovered_extracted_file_ids)
            if update_timing._controller_breadcrumb_effectively_enabled(controller, "scan.result", "info"):
                controller._Controller__record_breadcrumb(
                    stage="scan",
                    message="local_scan_result",
                    details={
                        "file_count": len(latest_local_scan.files),
                        "managed_extract_file_count": len(recovered_extracted_file_ids),
                        "is_progress": bool(getattr(latest_local_scan, "is_progress", False)),
                        "is_scan_final": bool(getattr(latest_local_scan, "is_scan_final", True)),
                        "generation": scan_generation(latest_local_scan),
                        "scanned_pair_count": scan_pair_count(latest_local_scan, "scanned_path_pair_ids"),
                        "completed_pair_count": scan_pair_count(latest_local_scan, "completed_path_pair_ids"),
                        "unknown_pair_count": scan_pair_count(latest_local_scan, "unknown_path_pair_ids"),
                        "joint_publication_allowed": scan_plan.allowed,
                        "joint_authoritative": joint_authoritative_for_breadcrumb,
                        "joint_local_root_count": len(joint_local_files),
                        "joint_remote_root_count": len(joint_remote_files),
                    },
                    event_type="state_transition",
                    category="scan.result",
                    level="info",
                    corr_id=controller._Controller__trace_corr_id_from_files(latest_local_scan.files, "local_scan"),
                )
            unknown_local_ids = joint_unknown_local_ids if progressive_mode else set(
                getattr(latest_local_scan, "unknown_path_pair_ids", set())
            )
            if local_scan_failed and not unknown_local_ids:
                unknown_local_ids = set(getattr(latest_local_scan, "scanned_path_pair_ids", {None}))
            setter_unknown_local = getattr(model_builder, "set_unknown_local_path_pair_ids", None)
            if callable(setter_unknown_local) and not progressive_mode:
                unknown_snapshotter = getattr(model_builder, "unknown_local_path_pair_ids_snapshot", None)
                unknown_before_setter = set(unknown_snapshotter()) if callable(unknown_snapshotter) else set()
                setter_unknown_local(unknown_local_ids)
                unknown_overlay_changed = unknown_before_setter != set(unknown_local_ids)
        unknown_snapshotter = getattr(model_builder, "unknown_local_path_pair_ids_snapshot", None)
        source_plan = scan_intake.source_plan(
            scan, waiting=local_source_render_waiting, replace_completed=callable(replace_pair_sources),
            read_session=partial(_current_scan_session_token, controller),
            read_unknown=unknown_snapshotter if callable(unknown_snapshotter) else None,
        )
        scoped = source_plan.scoped
        if scoped is not None:
            assert callable(render_pair_sources) and scoped.local is not None and scoped.remote is not None
            try:
                target_ids = {
                    file_id for (_, target_pair, _), file_id in pending_completions.snapshot().targets.items()
                    if target_pair == scoped.pair_id
                }
                target_ids.update(ModelFile.build_file_id(file.name, scoped.pair_id) for file in chain(scoped.local, scoped.remote))
                diagnostic_ids = diagnostic_target_root_ids(target_ids)
                build_kwargs = {"diagnostic_target_root_ids": diagnostic_ids} if diagnostic_ids else {}
                if latest_active_scan is not None and callable(getattr(type(model_builder), "render_authoritative_pair_if_current", None)):
                    finish_pair_render = model_builder.render_authoritative_pair_if_current
                    build_kwargs["defer_render"] = True
                staged_pair_build = render_pair_sources(
                    scoped.pair_id, scoped.local, scoped.remote, scoped.unknown_local, **build_kwargs,
                )
            except Exception:
                staged_pair_build = None
            if staged_pair_build is None:
                authoritative_pair_fallback_reason = CANDIDATE_PAIR_FALLBACK_REASON_EXCEPTION
        for change in source_plan.pair_changes(staged_pair_build is not None):
            assert callable(replace_pair_sources)
            replace_pair_sources(change.pair_id, change.local, change.remote, change.unknown_local)
            if change.adoption is None:
                progressive_source_buckets_adopted = True
            else:
                pair_source_adoptions[change.pair_id] = change.adoption
        inventory_completion = None
        if source_plan.whole:
            _run_local_root_proof_writer(
                controller, model_builder, "set_local_files", "progressive_joint_no_delta",
                lambda: model_builder.set_local_files(joint_local_files),
                target_ids=lambda: diagnostic_target_root_ids(
                    (ModelFile.build_file_id(file.name, file.path_pair_id) for file in joint_local_files), root_proof=True,
                ),
            )
            model_builder.set_remote_files(joint_remote_files)
            progressive_source_buckets_adopted = True
            inventory_completion = getattr(model_builder, "record_local_inventory_completion", None)
            if callable(inventory_completion):
                inventory_snapshotter = getattr(model_builder, "local_library_inventory_snapshot", None)
                inventory_completion(source_plan.pending_inventory(inventory_snapshotter() if callable(inventory_snapshotter) else None))
        if source_plan.first_published:
            controller._Controller__progressive_joint_first_publication = True
        if source_plan.authoritative:
            controller._Controller__last_local_reconciliation_healthy = True
            controller._Controller__last_remote_reconciliation_healthy = True
            controller._Controller__progressive_joint_authoritative = True
        if local_noop_inventory_completion_ids:
            if not source_plan.whole:
                inventory_completion = getattr(model_builder, "record_local_inventory_completion", None)
            if callable(inventory_completion):
                inventory_completion(local_noop_inventory_completion_ids)
        local_reconciled_ids, remote_reconciled_ids = scan_intake.reconciled_pairs(
            getattr(controller, "_Controller__reconciled_local_path_pair_ids", ()),
            getattr(controller, "_Controller__reconciled_remote_path_pair_ids", ()),
            local_replaced=bool(getattr(controller, "_Controller__progressive_local_scan_session_changed", False)),
            remote_replaced=bool(getattr(controller, "_Controller__progressive_remote_scan_session_changed", False)),
        )
        if local_reconciled_ids is not None or remote_reconciled_ids is not None:
            recorder = getattr(controller, "_record_path_pair_reconciliation", None)
            if callable(recorder):
                recorder(local_reconciled_ids, remote_reconciled_ids)
            token_recorder = getattr(controller, "_record_path_pair_scan_tokens", None)
            if callable(token_recorder):
                token_recorder(latest_local_scan, latest_remote_scan)
        # Status identities scope active scanner roots.  Publish them to the
        # builder first so a same-tick active result cannot create an unscoped
        # alias beside an already-scoped model root.
        if retired_final_folder_file_ids:
            model_builder.set_lftp_statuses(
                lftp_statuses, retired_final_folder_file_ids=retired_final_folder_file_ids,
            )
        else:
            model_builder.set_lftp_statuses(lftp_statuses)
        persisted_display_floors = getattr(controller._Controller__persist, "display_progress_floors", None)
        persisted_floors_setter = getattr(model_builder, "set_persisted_display_progress_floors", None)
        if isinstance(model_builder, ModelBuilder) and isinstance(persisted_display_floors, dict) and \
                callable(persisted_floors_setter):
            persisted_floors_setter(persisted_display_floors)
        if latest_active_scan is not None:
            record_scan_result_attribution("active", latest_active_scan)
            def record_active_scan_setter_outcome(admission: ActiveScanAdmission, succeeded: bool) -> None:
                _record_active_scan_adoption_join(
                    controller, latest_active_scan,
                    pre_poll_targets=pre_poll_active_scan_targets,
                    pre_poll_targets_incomplete=pre_poll_active_scan_targets_incomplete,
                    pending_targets=pending_completions.snapshot().entries,
                    active_files=admission.visible, setter_succeeded=succeeded,
                    poll_correlation=lftp_status_poll_correlation,
                    raw_active_files=admission.raw, handoff_file_ids=admission.suppressed,
                    current_process_final_file_ids=controller._final_moves.published,
                )

            adopt_active_scan(
                latest_active_scan, controller._final_moves, model_builder.set_active_files,
                observe=record_active_scan_setter_outcome if active_scan_trace_enabled else None,
            )
            accept_display_scan = getattr(controller, "_accept_ordinary_stop_display_scan", None)
            if callable(accept_display_scan):
                accept_display_scan(latest_active_scan)
            if update_timing._controller_breadcrumb_effectively_enabled(controller, "scan.result", "info"):
                controller._Controller__record_breadcrumb(
                    stage="scan",
                    message="active_scan_result",
                    details={
                        "file_count": len(latest_active_scan.files),
                        "malformed_status_only_file_count": len(latest_active_scan.malformed_status_only_file_ids),
                    },
                    event_type="state_transition",
                    category="scan.result",
                    level="info",
                    corr_id=controller._Controller__trace_corr_id_from_files(latest_active_scan.files, "active_scan"),
                )
        if completion_snapshot_evictions is not None:
            self._evict_completed_snapshot_batch(
                model_builder, completion_snapshot_evictions, reason="retirement_deferred",
                poll_correlation=lftp_status_poll_correlation, retired_identity_sources=retired_identity_sources,
                checkpoint_scan=latest_active_scan if self.completion_trace.enabled() else None,
            )
        if lftp_status_snapshot_fresh and not lftp_status_poll_healthy and not lftp_statuses:
            model_builder.evict_recent_live_transfer_snapshots_missing_roots(
                {status.file_id for status in lftp_statuses}
            )
        if extraction.statuses is not None:
            model_builder.set_extract_statuses(extraction.statuses)
            if update_timing._controller_breadcrumb_effectively_enabled(controller, "extract.result", "info"):
                controller._Controller__record_breadcrumb(
                    stage="extract", message="extract_status_result",
                    details={"status_count": len(extraction.statuses),
                             "extracting_count": len(controller._Controller__active_extracting_file_names)},
                    event_type="state_transition", category="extract.result", level="info",
                    corr_id="extract:aggregate", trace_scope="aggregate",
                )
            if self.__archive_trace is not None and self.__archive_trace.enabled():
                for status in extraction.statuses:
                    self.__archive_trace.extraction(controller._Controller__model, status.name, status.is_dir, state=status.state)
        if latest_validation_statuses is not None:
            model_builder.set_validation_statuses(latest_validation_statuses.statuses)
            terminal_validation_ids = {
                status.file_id for status in latest_validation_statuses.statuses
                if status.state in (ModelFile.State.VALIDATED, ModelFile.State.CORRUPT)
            }
            recorder = getattr(controller, "_record_worker_terminal_ids", None)
            if callable(recorder) and terminal_validation_ids:
                recorder(set(), terminal_validation_ids)
        if extraction.completed or extraction.failed:
            completed, failed = extraction.apply_results(
                persist.extracted_file_names, lambda pair: controller._Controller__get_path_pair(pair),
                lambda *args: controller.logger.warning(*args),
            )
            if extraction.completed:
                if self.__archive_trace is not None:
                    for result in completed:
                        self.__archive_trace.extraction(
                            controller._Controller__model, result.name, result.is_dir, file_id=result.file_id,
                        )
                model_builder.set_extracted_files(persist.extracted_file_names)
            recorder = getattr(controller, "_record_worker_terminal_ids", None)
            if callable(recorder):
                recorder(extraction.terminal_ids(), set())
            if (completed or failed) and update_timing._controller_breadcrumb_effectively_enabled(controller, "extract.result", "info"):
                trace_results(completed, failed, controller._Controller__record_breadcrumb,
                              controller._Controller__trace_corr_id_from_files)
        model_builder.set_stopped_files(
            model_marker_ids(
                persist.stopped_file_names,
                set(getattr(controller, "_Controller__path_pairs_by_id", {}).keys()),
            )
        )

        try:
            presentation_children = self._checkpoint_ownership.presentation(
                _checkpoint_scope(controller), lftp_statuses, post_filter_lftp_statuses, raw_status_id_counts,
                lftp_status_publication_epoch, intake.source, accepted_status_snapshot,
            )
        except Exception:
            presentation_children = set()
        presentation_setter = getattr(model_builder, "set_current_child_ownership", None)
        if callable(presentation_setter):
            presentation_setter(presentation_children)

        stage_timer.switch(DURATION_MODEL_UPDATE_LIFECYCLE_MAINTENANCE)
        # A local/active scan can cache a collision while status polling is in
        # its idle cooldown.  The next fresh healthy empty poll is new
        # arbitration evidence, but the unchanged status list does not by
        # itself invalidate the model.  Request exactly one build for a
        # complete, actionable cached collision so pre-diff terminalization
        # can publish MOVE_FAILED; terminal/stopped/live/incomplete roots do
        # not keep waking the idle loop.
        retry_now = datetime.now()
        # A pending completion can become move-authoritative without changing
        # the rendered model: for example, the physical scan proof may arrive
        # before the matching Path Pair reconciliation is recorded.  Wake a
        # full build on that false-to-true edge so the pending lifecycle pass
        # can re-evaluate it.  The retained ids are acknowledgements from that
        # lifecycle pass, not from this pre-build observation: authority can
        # change while the candidate is being built, and acknowledging the
        # wake early would suppress the one later build that sees its stable
        # authority snapshot.
        reconciled_local_path_pair_ids = set(getattr(
            controller, "_Controller__reconciled_local_path_pair_ids", set()
        ))
        reconciled_remote_path_pair_ids = set(getattr(
            controller, "_Controller__reconciled_remote_path_pair_ids", set()
        ))
        local_scan_process = getattr(controller, "_Controller__local_scan_process", None)
        local_scan_session = getattr(local_scan_process, "session_token", None)
        local_scan_generation = getattr(local_scan_process, "generation", None)
        current_local_scan_authority_kwargs: dict[str, object] = {}
        scope_tokens = {}
        if type(local_scan_session) is str and local_scan_session and \
                type(local_scan_generation) is int and local_scan_generation >= 0:
            scope_snapshot = getattr(local_scan_process, "root_scan_authority_snapshot", None)
            if isinstance(model_builder, ModelBuilder) and callable(scope_snapshot):
                for pair_id in model_builder.unknown_local_path_pair_ids_snapshot().intersection(
                        reconciled_remote_path_pair_ids):
                    if not isinstance(pair_id, str):
                        continue
                    scope = scope_snapshot(pair_id)
                    if isinstance(scope, tuple) and len(scope) == 3 and scope[0] == local_scan_session and \
                            type(scope[1]) is int and type(scope[2]) is int and 0 <= scope[2] <= scope[1]:
                        scope_tokens[pair_id] = scope
            current_local_scan_authority_kwargs = {
                "local_scan_session": local_scan_session,
                "local_scan_generation": local_scan_generation,
                "reconciled_remote_path_pair_ids": frozenset(reconciled_remote_path_pair_ids),
            }
        current_local_render_authority_kwargs = (
            {**current_local_scan_authority_kwargs, "local_scan_scope_tokens": scope_tokens}
            if scope_tokens else current_local_scan_authority_kwargs
        )
        completion_poll = CompletionPoll.capture(lftp_status_poll_healthy, lftp_statuses)
        completion_gate = CompletionGate(
            completion_poll, reconciled_local_path_pair_ids, reconciled_remote_path_pair_ids, model_builder,
            scans=lambda: (getattr(controller, "_Controller__local_scan_process", None),
                           getattr(controller, "_Controller__progressive_local_scan_state", None)),
            provenance=partial(self._pending_completion_provenance, controller),
            receipt=partial(_pending_regular_proof_current, controller),
            ownership_clear=getattr(controller, "_pending_regular_completion_ownership_clear", None),
            idle=lambda: bool(getattr(getattr(controller, "_lftp_status", None), "idle_authoritative", False)),
            trace=self.completion_trace, correlation=lftp_status_poll_correlation,
        )
        if completion_gate.needs_rebuild(
                pending_completions, model, scoped_final_pair_ids,
                lambda name, pair: controller._Controller__is_explicitly_stopped(name, pair),
                getattr(controller, "_take_root_copy_ready_signal", None),
        ):
            _request_model_rebuild(
                model_builder, diagnostics, MODEL_REBUILD_REASON_DEFERRED_MOVE_PENDING,
            )
        if recovering_from_unhealthy_poll and fresh_healthy_status:
            deferred_recovery_ids = controller._root_retries.deferred_recovery_ids(
                persist.move_failure_counts,
                pending_completion_ids,
                getattr(controller, "_Controller__MAX_MOVE_FAILURES", 4),
                retry_now,
            )
            if deferred_recovery_ids:
                _request_model_rebuild(
                    model_builder,
                    diagnostics,
                    MODEL_REBUILD_REASON_DEFERRED_MOVE_PENDING,
                )
        collisions = CollisionAdmission(
            {status.file_id for status in lftp_statuses} if fresh_healthy_status else set(),
            persist.move_failure_counts, getattr(controller, "_Controller__MAX_MOVE_FAILURES", 4),
            lambda path, pair: controller._Controller__is_explicitly_stopped(path, pair), intake,
            getattr(controller, "_Controller__last_local_reconciliation_healthy", None),
            getattr(controller, "_Controller__last_remote_reconciliation_healthy", None),
            self.completion_trace,
        )
        if collisions.needs_rebuild(
            lambda: model_builder.get_terminalizable_staging_collision_file_ids(),
            model, controller._Controller__model_lock,
        ):
            _request_model_rebuild(model_builder, diagnostics, MODEL_REBUILD_REASON_TERMINALIZABLE_COLLISION)

        due_retry_ids = controller._root_retries.due_ids(
            persist.move_failure_counts,
            getattr(controller, "_Controller__MAX_MOVE_FAILURES", 4),
            retry_now,
        )
        actionable_due_retry_ids, collision_due_retry_ids = _filter_actionable_move_retry_ids(
            model_builder,
            due_retry_ids,
        )
        if actionable_due_retry_ids:
            reason = MODEL_REBUILD_REASON_COLLISION_RETRY if collision_due_retry_ids \
                else MODEL_REBUILD_REASON_MOVE_RETRY_DUE
            _request_model_rebuild(model_builder, diagnostics, reason)

        stage_timer.switch(DURATION_MODEL_UPDATE_BUILD_FINALIZATION)
        # Build the new model, if needed.
        if isinstance(joint_reconciler, JointScanReconciler):
            _retire_failed_local_scan_absences(controller, latest_local_scan, model_builder, joint_reconciler)
        # Result-dependent remote lifecycle work must only run on a tick that
        # actually delivered a remote result.  Accumulator state can remain
        # final across no-event ticks, but there is no timestamp/files payload
        # to prune or reconcile on those ticks.
        remote_reconciliation_established = _remote_reconciliation_established(
            latest_remote_scan,
            remote_scan_input.final,
        )
        reconciliation_healthy = (
            controller._Controller__last_remote_reconciliation_healthy
            and controller._Controller__last_local_reconciliation_healthy
            and (scan_plan.final if progressive_mode else True)
        )
        # A zero-byte local-only row is retained until this tick establishes
        # healthy remote authority for its absence and covers its path pair.
        # Local scan health is not part of that remote reconciliation decision.
        remote_auto_purge_reconciliation_healthy = (
            remote_reconciliation_established
            and controller._Controller__last_remote_reconciliation_healthy
        )
        enabled_path_pair_ids = set(
            getattr(controller, "_Controller__path_pairs_by_id", {}).keys()
        )
        remote_auto_purge_path_pair_ids = (
            _lifecycle_scanned_path_pair_ids(latest_remote_scan, enabled_path_pair_ids)
            if remote_auto_purge_reconciliation_healthy and latest_remote_scan is not None
            else set()
        )
        if remote_reconciliation_established:
            remote_scan = latest_remote_scan
            if remote_scan is None:
                raise RuntimeError("Remote reconciliation requires a scan result")
            scanned_path_pair_ids = _lifecycle_scanned_path_pair_ids(
                remote_scan, enabled_path_pair_ids,
            )
            remote_file_ids = {
                ModelFile.build_file_id(file.name, getattr(file, "path_pair_id", None))
                for file in remote_scan.files
            }
            protected_file_ids = {
                status.file_id for status in (lftp_statuses or [])
                if status.state in (LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING)
            }
            protected_file_ids.update(pending_completions.snapshot().file_ids)
            protected_file_ids.update(
                model_marker_ids(
                    persist.stopped_file_names,
                    enabled_path_pair_ids,
                )
            )
            snapshot_delete_ids = getattr(controller, "_snapshot_delete_command_file_ids", None)
            if callable(snapshot_delete_ids):
                delete_ids = snapshot_delete_ids()
                if isinstance(delete_ids, set):
                    delete_items = cast(set[object], delete_ids)
                    protected_file_ids.update(
                        file_id for file_id in delete_items if isinstance(file_id, str)
                    )
            download_starts = getattr(controller, "_download_starts", None)
            prune_lifecycles = getattr(download_starts, "prune", None)
            # Download-start lifecycle pruning establishes remote absence. It
            # requires this remote scan's authoritative coverage, but a
            # concurrent local scan outage must not retain stale remote
            # lifecycle entries indefinitely.
            if controller._Controller__last_remote_reconciliation_healthy \
                    and callable(prune_lifecycles) and scanned_path_pair_ids:
                prune_lifecycles(
                    remote_scan.timestamp,
                    scanned_path_pair_ids,
                    remote_file_ids,
                    protected_file_ids,
                )

        progressive_delta_applied = False
        build_inputs = BuildInputs(model_builder, scan_plan)
        progressive_delta_eligible = build_inputs.allows_progressive(bool(lftp_statuses))

        def publish_progressive_roots(keys: set[tuple[Optional[str], str]], *, after_full_build: bool = False) -> None:
            nonlocal progressive_delta_applied
            progressive_local_delta_files = [
                file for file in joint_local_files
                if (file.path_pair_id, file.name) in keys
            ]
            progressive_remote_delta_files = [
                file for file in joint_remote_files
                if (file.path_pair_id, file.name) in keys
            ]
            delta_file_ids = {
                ModelFile.build_file_id(name, path_pair_id)
                for path_pair_id, name in keys
            }
            held_delta_keys = self.__final_folder_presentations.selected_keys(delta_file_ids)
            held_local_sources = {
                (file.path_pair_id, file.name): file for file in progressive_local_delta_files
                if (file.path_pair_id, file.name) in held_delta_keys
            } if held_delta_keys else {}
            partial_diagnostic_ids = diagnostic_target_root_ids(
                delta_file_ids, current_active_ids=completion_poll.active,
            )
            partial_diagnostic_kwargs = {"diagnostic_target_root_ids": partial_diagnostic_ids} \
                if partial_diagnostic_ids else {}
            partial_model = model_builder.build_progressive_roots(
                progressive_local_delta_files,
                progressive_remote_delta_files,
                progressive_unknown_before_event.union(joint_unknown_local_ids),
                **partial_diagnostic_kwargs,
            )

            with controller._Controller__model_lock:
                local_evidence, remote_evidence = local_scan_input.accumulator, remote_scan_input.accumulator
                if after_full_build and (
                        local_evidence is None or local_evidence is not local_move_scans()
                        or local_evidence.session_token != _current_scan_session_token(controller, "local")
                        or remote_evidence is None
                        or remote_evidence.session_token != _current_scan_session_token(controller, "remote")
                ):
                    return
                publication = StructuralRootInstall(model)
                pending = pending_completions.snapshot().file_ids if after_full_build else set()
                partial_file_ids = selected_root_membership(partial_model, delta_file_ids)
                model_file_ids = selected_root_membership(model, delta_file_ids)

                def apply_progressive_delta() -> None:
                    nonlocal progressive_delta_eligible
                    for file_id in delta_file_ids:
                        # ``Model.get_file`` retains unique bare-name lookup
                        # compatibility for legacy callers.  A progressive
                        # delta is canonical path-pair authority, though: it
                        # may only update the exact root it selected.  Let
                        # the ordinary full reconciliation own any partial
                        # candidate that cannot prove that identity.
                        if file_id not in partial_file_ids:
                            progressive_delta_eligible = False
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
                            progressive_delta_eligible = False
                            model_builder.request_rebuild()
                            continue
                        if after_full_build and (
                                file_id in pending or new_file.explicitly_stopped
                                or model.active_progress_overlay(file_id) is not None
                                or controller._Controller__is_explicitly_stopped(new_file.full_path, new_file.path_pair_id)
                                or local_evidence is None or scan.local is None
                                or not local_evidence.has_authoritative_presence(
                                    scan.local.authority.get((new_file.path_pair_id, new_file.name)),
                                )
                        ):
                            continue
                        if file_id not in model_file_ids:
                            annotate_folder_move(new_file)
                            publication.add(new_file, progress.structural_identity(new_file))
                        else:
                            old_file = model.get_file(file_id)
                            annotate_folder_move(new_file, old_file)
                            if file_id in self.__final_folder_presentations:
                                key = (new_file.path_pair_id, new_file.name)
                                # A presence-only delta can carry a filtered
                                # clone. Only completed Remote adoption can
                                # supersede the admitted terminal source.
                                if keep_completed_folder(
                                    old_file, new_file, model_builder.get_remote_source_root(file_id),
                                    held_local_sources.get(key),
                                ):
                                    continue
                            floor_disposition, _ = progress.apply_floor(new_file)
                            if old_file != new_file:
                                structural_identity = progress.structural_identity(new_file)
                                publication.update(
                                    old_file, new_file, structural_identity,
                                    progress.floor_context(
                                        new_file, "progressive_root", structural_identity,
                                        floor_disposition,
                                    ),
                                )
                progress.replace_scan_delta(apply_progressive_delta, after_full_build=after_full_build)
                progressive_delta_applied = progress.finish_install(publication)
            if diagnostics is not None:
                try:
                    diagnostics.increment("progressive_delta_root_visits", len(delta_file_ids))
                    if progressive_delta_applied:
                        diagnostics.increment("progressive_delta_publications")
                except Exception:
                    pass

        if progressive_delta_eligible:
            publish_progressive_roots(progressive_joint_delta_keys)

        # A completed progressive pair may replace roots, so render it in
        # isolation and compose a temporary complete candidate from the live
        # unrelated root objects.  The established full lifecycle below then
        # owns every publication side effect; this path only changes how its
        # candidate is rendered.
        authoritative_pair_delta_applied = False
        authoritative_pair_candidate = None
        authoritative_pair_build = None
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

        def record_candidate_attribution(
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
            recorder = getattr(controller, "_Controller__record_breadcrumb", None)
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

        def record_candidate_lifecycle_fallback() -> None:
            record_candidate_attribution(
                COUNTER_CANDIDATE_LIFECYCLE_FALLBACK,
                "candidate_lifecycle_fallback",
                CANDIDATE_LIFECYCLE_FALLBACK_REASON_EXCEPTION,
                staged_pair_count=1,
                committer_available=callable(pair_fallback_committer),
            )

        authoritative_pair_delta_staged_count = int(staged_pair_build is not None)
        if staged_pair_build is not None:
            # Until startup recovery has inspected enabled pairs, use the normal full build.
            pair_build = staged_pair_build
            pair_fallback_reason = CANDIDATE_PAIR_FALLBACK_REASON_PREREQUISITES
            pair_safe = pair_build.path_pair_id is not None and \
                not retired_final_folder_file_ids and \
                (bool(getattr(getattr(controller, "_startup_recovery", None), "complete", False)) or
                 bool(pending_completions)) and \
                callable(pair_authorizer) and callable(pair_adopter)

            if pair_safe:
                try:
                    if finish_pair_render is not None:
                        finish_pair_render(pair_build)
                    with _ModelUpdateTimedModelLock(
                            controller._Controller__model_lock, diagnostics,
                            controller, lftp_status_poll_correlation,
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
                                    controller, "candidate_composition", lftp_status_poll_correlation,
                            ), _ModelUpdateDurationSpan(
                                    diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_PAIR_CANDIDATE_COMPOSITION,
                            ):
                                authoritative_pair_candidate = Model.compose_candidate(
                                    model, previous_root_ids, selected_roots, max(0, next_tree_count),
                                    pair_build.model.downloaded_timestamp_overlay_generation,
                                )
                            authoritative_pair_build = pair_build
                except Exception:
                    pair_safe = False
                    pair_fallback_reason = CANDIDATE_PAIR_FALLBACK_REASON_EXCEPTION
                    authoritative_pair_candidate = None
                    authoritative_pair_build = None
            if not pair_safe:
                authoritative_pair_fallback_reason = pair_fallback_reason
                source_commit_accepted: Optional[bool] = None
                if callable(pair_fallback_committer):
                    # The fallback adopts the exact staged pair's source buckets.
                    source_commit_accepted = pair_fallback_committer(pair_build) is not False
                    progressive_source_buckets_adopted = source_commit_accepted
                else:
                    model_builder.request_rebuild()
                record_candidate_attribution(
                    COUNTER_CANDIDATE_PAIR_FALLBACK,
                    "candidate_pair_fallback",
                    pair_fallback_reason,
                    staged_pair_count=authoritative_pair_delta_staged_count,
                    committer_available=callable(pair_fallback_committer),
                    source_commit_accepted=source_commit_accepted,
                )

        # A live transfer status is the only input that can safely repaint an
        # already-visible root without walking the rest of the model.  The
        # builder owns the invalidation contract; any scan, marker, lifecycle,
        # completion, extraction, validation, or ambiguous status condition
        # returns no ids here and retains the ordinary full-build path.
        _record_progress_lineage(
            controller, lftp_status_poll_correlation, "pre_active_delta",
        )
        retired_counter = None
        if not lftp_statuses and fresh_healthy_status and \
                update_timing._controller_breadcrumb_effectively_enabled(controller, "model.progress", "debug"):
            with suppress(Exception):
                retired_counter = retiring_counter(model, controller._Controller__model_lock)
        progress.publish_direct(
            model_builder, lftp_statuses, raw_lftp_status_count, controller._Controller__malformed_status_only_file_ids,
        )
        direct = progress.direct
        if private_target:
            with private_observation.observe_phase(private_target, "terminal_overlay_admission"):
                selected_overlay = direct.published.get(private_target)
                private_observation.emit_terminal(private_target, "overlay_admission", {
                    "poll": lftp_status_poll_correlation, "outcome": direct.outcome,
                    "selected_accepted": selected_overlay is not None,
                    "progress": getattr(selected_overlay, "download_progress", None),
                    "transferred_size": getattr(selected_overlay, "transferred_size", None),
                }, deduplicate=True)
        if update_timing._controller_breadcrumb_effectively_enabled(controller, "model.progress", "debug"):
            _record_progress_lineage(
                controller, lftp_status_poll_correlation, "active_progress_overlay_admission",
                {"overlay_admission": direct.outcome},
            )

        trace_delta = _active_delta_rejection_trace_enabled(controller)
        delta = progress.reconcile_delta(
            model_builder, scoped_candidate=authoritative_pair_candidate is not None,
            annotate=annotate_folder_move, trace=trace_delta,
            lineage=partial(_record_progress_lineage, controller, lftp_status_poll_correlation),
        )
        if delta.selection_rejected:
            selector_details = {}
            if trace_delta:
                with suppress(Exception):
                    provenance = _active_delta_status_missing_provenance(
                        controller, source=intake.source, fresh=lftp_status_snapshot_fresh,
                        healthy=lftp_status_poll_healthy, poll_error=intake.observation.error,
                        raw_count=raw_lftp_status_count, filtered_count=post_filter_lftp_status_count,
                        active_scan_root_present=bool(latest_active_scan is not None and latest_active_scan.files),
                        poll_decision=poll_decision_diagnostics,
                    )
                    if delta.missing_status is not None:
                        with suppress(Exception):
                            project = _active_delta_status_match_evidence(raw_lftp_statuses, post_filter_lftp_statuses)
                            provenance.update(project(*delta.missing_status))
                    selector_details = _active_delta_diagnostics_snapshot(
                        getattr(model_builder, "active_transfer_delta_diagnostics", None),
                        status_missing_provenance=provenance,
                    )
            _record_active_delta_rejection_summary(
                controller, model, "active_delta_selector_rejected", selector_details,
            )
            with suppress(Exception):
                if self.completion_trace.enabled():
                    reader = getattr(model_builder, "active_transfer_delta_diagnostics", None)
                    controller._Controller__record_breadcrumb(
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

        build_route = progress.select_build(
            build_inputs, delta, candidate=authoritative_pair_candidate is not None, retired=bool(retired_final_folder_file_ids),
            progressive=progressive_delta_eligible,
            has_pending=lambda: pending_completions or _pending_queue_attempts(controller),
        )
        selected_pending = private_observation.terminal_target()
        selected_pending_id = selected_pending[0] if selected_pending is not None else None
        selected_pending_join: Optional[dict[str, object]] = None
        if selected_pending is not None:
            try:
                selected_id, selected_pair, selected_name = selected_pending
                remote_process = getattr(controller, "_Controller__remote_scan_process", None)
                accumulator = getattr(controller, "_Controller__progressive_local_scan_state", None)
                fences = getattr(accumulator, "_ProgressiveScanAccumulator__move_invalidations_by_root", None)
                selected_fences = fences.get((selected_pair, selected_name), {}) if isinstance(fences, dict) else None
                fence_entries = islice(selected_fences.values(), 32) if isinstance(selected_fences, dict) else ()
                fence_states = sorted({entry[1] for entry in fence_entries if isinstance(entry, tuple) and len(entry) == 3
                                       and entry[1] in ("pending", "committed", "confirmed_delete")})
                remote_session = getattr(remote_process, "session_token", None)
                remote_generation = getattr(remote_process, "generation", None)
                selected_pending_join = {
                    "poll": lftp_status_poll_correlation,
                    "pending_present": private_observation.contains_pending(
                        selected_pending, pending_completions.snapshot().entries,
                    ),
                    "full_build": build_route.required,
                    "candidate_scope": "global" if authoritative_pair_build is None else
                        "selected" if authoritative_pair_build.path_pair_id == selected_pair else "other_pair",
                    "local_reconciled": selected_pair in reconciled_local_path_pair_ids,
                    "remote_reconciled": selected_pair in reconciled_remote_path_pair_ids,
                    "local_session": trace_session_digest(local_scan_session),
                    "local_session_known": isinstance(local_scan_session, str) and bool(local_scan_session),
                    "local_generation": local_scan_generation if type(local_scan_generation) is int else None,
                    "remote_session": trace_session_digest(remote_session),
                    "remote_session_known": isinstance(remote_session, str) and bool(remote_session),
                    "remote_generation": remote_generation if type(remote_generation) is int else None,
                    "local_scan_known": latest_local_scan is not None,
                    "remote_scan_known": latest_remote_scan is not None,
                    "local_scan_unknown": selected_pair in getattr(latest_local_scan, "unknown_path_pair_ids", set())
                        if latest_local_scan is not None else None,
                    "remote_scan_unknown": selected_pair in getattr(latest_remote_scan, "unknown_path_pair_ids", set())
                        if latest_remote_scan is not None else None,
                    "poll_healthy": lftp_status_poll_healthy,
                    "poll_fresh": lftp_status_snapshot_fresh,
                    "idle_authoritative": bool(getattr(getattr(controller, "_lftp_status", None), "idle_authoritative", False)),
                    "active_exact_owner": selected_id in completion_poll.active,
                    "active_unscoped_owner": selected_name in completion_poll.unscoped,
                    "fence_known": isinstance(selected_fences, dict),
                    "fence_count": len(selected_fences) if isinstance(selected_fences, dict) else None,
                    "fence_states": fence_states,
                    "fence_states_truncated": len(selected_fences) > 32 if isinstance(selected_fences, dict) else None,
                    "diff_visited": False, "candidate_visited": False, "pre_admitted": False,
                    "authority_visited": False, "move_visited": False,
                    "events": [], "events_truncated": False,
                }
                private_observation.emit_terminal(selected_id, "pending_scope", selected_pending_join, deduplicate=True)
            except Exception:
                private_observation.incomplete(selected_id, "terminal_pending_scope")
                selected_pending_join = None

        def selected_pending_event(file_id: str, stage: str, decision: str, reason: str,
                                   proof_source: str, move_result: str = "not_attempted") -> None:
            if selected_pending_join is None or file_id != selected_pending_id:
                return
            with private_observation.observe_phase(file_id, "terminal_pending_event"):
                events = selected_pending_join["events"]
                if not isinstance(events, list):
                    raise ValueError("invalid pending event state")
                event = {"stage": stage, "decision": decision, "reason": reason,
                         "proof_source": proof_source, "move_result": move_result}
                if event not in events:
                    if len(events) < 16:
                        events.append(event)
                    else:
                        selected_pending_join["events_truncated"] = True

        completion_trace_enabled = self.completion_trace.enabled()
        completion_transition_warning_enabled = self.completion_trace.enabled("warning")
        if not build_route.required and completion_trace_enabled:
            pending_view = pending_completions.snapshot()
            for entry in pending_view.entries:
                self.completion_trace.record(
                    pending_view.targets[entry],
                    "completion_gate_build_deferred",
                    {"build_ran": False, "reason": "no_model_build"},
                    poll_correlation=lftp_status_poll_correlation,
                )

        if not build_route.required:
            progress.retire_rejected()
        build_route.trace(delta, self._record_root_progress_decision)
        _record_progress_lineage(
            controller, lftp_status_poll_correlation, "updater_decision",
            {
                "decision": "full_build" if build_route.required else
                "active_delta" if delta.adopted else "cached",
                "build_kind": build_route.value,
                "model_version": getattr(model, "version", None),
                "status_count_bucket": _active_delta_status_count_bucket(len(lftp_statuses)),
            },
        )
        lifecycle_publication_subject_ids: set[str] = set()
        lifecycle_publication_build_kind = "none"
        effective_observation = None
        if build_route.required:
            diagnostics = getattr(getattr(controller, "_Controller__context", None), "performance_diagnostics", None)
            if build_route is BuildRoute.PAIR:
                new_model = authoritative_pair_candidate
            else:
                with _ModelFinalizationBreadcrumbSpan(
                        controller, "model_build", lftp_status_poll_correlation,
                ):
                    try:
                        started_at = diagnostics.begin_duration(DURATION_MODEL_BUILD) if diagnostics is not None else None
                    except Exception:
                        started_at = None
                    try:
                        full_diagnostic_ids = diagnostic_target_root_ids(
                            current_active_ids=completion_poll.active,
                        )
                        full_diagnostic_kwargs = {"diagnostic_target_root_ids": full_diagnostic_ids} \
                            if full_diagnostic_ids else {}
                        effective_observation = private_observation.EffectiveBuildObservation.start()
                        if effective_observation is not None:
                            full_diagnostic_kwargs.update(private_selected_root_id=effective_observation.root_id,
                                                          private_selected_callback=effective_observation.observe_inputs)
                        new_model = model_builder.build_model(
                            **current_local_render_authority_kwargs,
                            **full_diagnostic_kwargs,
                        )
                        if effective_observation is not None:
                            try:
                                with controller._Controller__model_lock:
                                    before = effective_observation.live_snapshot(
                                        controller._Controller__model, getattr(controller, "_model_file_page_record_with_overlay", None),
                                    )
                                effective_observation.built(new_model, before, latest_local_scan, latest_remote_scan)
                            except Exception:
                                effective_observation.incomplete("terminal_effective_build")
                    except Exception:
                        progress.retire_rejected()
                        raise
                    finally:
                        if diagnostics is not None:
                            try:
                                diagnostics.finish_duration(DURATION_MODEL_BUILD, started_at)
                            except Exception:
                                pass
            lifecycle_publication_build_kind = (
                "authoritative_pair_candidate" if build_route is BuildRoute.PAIR else "full_build"
            )
            def apply_model_replacement(
                    operation: Callable[[], object], *, reservation_file: Optional[ModelFile] = None,
            ) -> object:
                """Use the Model's one progress-provenance publication boundary."""
                try:
                    return progress.replace(operation)
                except Exception:
                    retry_was_pending = self.__publication_retry_pending
                    try:
                        model_builder.request_rebuild()
                    except Exception:
                        # Preserve the original publication exception and never
                        # let optional recovery machinery replace it.
                        pass
                    else:
                        self.__publication_retry_pending = True
                        self.__record_publication_retry(
                            "retry_rearmed" if retry_was_pending else "retry_admitted",
                        )
                    if reservation_file is not None:
                        moves.cancel_pre_admission(reservation_file)
                    raise

            def publish_final_move_pending(file: ModelFile, pending: bool) -> None:
                """Publish move entry from its candidate and exit from the live root."""
                try:
                    current = model.get_file(file.file_id)
                    if pending:
                        if current is file and current.final_move_pending:
                            return
                        # Entry publishes the candidate whose physical proof
                        # admitted this move. The live root may still be an
                        # older partial snapshot on the quiet completion path.
                        phase_source = file
                    else:
                        # Copy may have released the model lock. Clear only the
                        # phase on the root that is current now, preserving any
                        # Stop/reset or newer lifecycle publication made while
                        # the physical copy was in flight.
                        if not current.final_move_pending and not current.final_move_active:
                            return
                        phase_source = current
                    replacement = copy.deepcopy(phase_source)
                    replacement.final_move_pending = pending
                    annotate_folder_move(replacement)
                    apply_model_replacement(lambda: model.update_file(replacement))
                except Exception:
                    # Presentation must not change move authorization or its
                    # result. Keep the in-memory phase truthful if publication fails.
                    try:
                        if isinstance(model, Model):
                            model.retain_unpublished_move_pending(file.file_id, pending)
                        else:
                            model.get_file(file.file_id).final_move_pending = pending
                    except Exception:
                        pass

            def adopt_rendered_model(pair_build: Optional[_AuthoritativePairBuild] = None) -> None:
                nonlocal authoritative_pair_delta_applied, progressive_source_buckets_adopted
                try:
                    if pair_build is None:
                        phase, duration = "full_adoption", DURATION_MODEL_UPDATE_FINALIZATION_FULL_ADOPTION
                        fallback = nullcontext()
                    else:
                        phase, duration = "pair_adoption", DURATION_MODEL_UPDATE_FINALIZATION_PAIR_ADOPTION
                        fallback = _CandidateLifecycleFallback(
                            model_builder, pair_build, pair_fallback_committer, record_candidate_lifecycle_fallback,
                        )
                    with fallback, _ModelUpdateTimedModelLock(
                            controller._Controller__model_lock, diagnostics, controller, lftp_status_poll_correlation,
                    ), _ModelFinalizationBreadcrumbSpan(
                            controller, phase, lftp_status_poll_correlation,
                    ), _ModelUpdateDurationSpan(diagnostics, duration):
                        with _ModelUpdateDurationSpan(diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_OVERLAY_CLEAR):
                            progress.clear_before_adoption(apply_model_replacement)
                        model.set_tree_file_count(new_model.tree_file_count)
                        if pair_build is None:
                            model_builder.adopt_applied_model(new_model, model, applied_builder_invalidation_tokens)
                        else:
                            pair_adopter(model, pair_build, applied_builder_invalidation_tokens)

                        # Render metadata is adopted without advancing the live version.
                        generation = getattr(new_model, "downloaded_timestamp_overlay_generation", None)
                        setter = getattr(model, "set_downloaded_timestamp_overlay_generation", None)
                        if type(generation) is int and generation >= 0 and callable(setter):
                            with _ModelUpdateDurationSpan(diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_OVERLAY_REBASE):
                                setter(generation)
                        if pair_build is None:
                            self.__complete_publication_retry()
                        else:
                            authoritative_pair_delta_applied = progressive_source_buckets_adopted = True
                        refresh = getattr(controller, "_refresh_model_file_command_identities_locked", None)
                        if callable(refresh):
                            with _ModelUpdateDurationSpan(diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_COMMAND_IDENTITY_REFRESH):
                                refresh()
                except Exception:
                    progress.retire_rejected()
                    raise

            # A small set of completion side effects is applied directly to
            # the model objects from this build.  If those setters invalidate
            # the builder cache, retain their exact event tokens for adoption;
            # every other invalidation remains a required catch-up build.
            applied_builder_invalidation_tokens: set[int] = set()
            token_matches_file = getattr(
                model_builder, "invalidation_token_matches_file", None
            )

            def candidate_pair_id(file_id: str) -> Optional[str]:
                try:
                    value = json.loads(file_id)
                except (TypeError, ValueError):
                    return None
                return value[0] if isinstance(value, list) and len(value) == 2 and \
                    isinstance(value[0], str) and isinstance(value[1], str) else None

            def candidate_source_roots(file: ModelFile) -> tuple[Optional[SystemFile], Optional[SystemFile]]:
                if authoritative_pair_build is not None and file.path_pair_id == authoritative_pair_build.path_pair_id:
                    return (authoritative_pair_build.remote_files.get(file.file_id),
                            authoritative_pair_build.local_files.get(file.file_id))
                return (model_builder.get_remote_source_root(file.file_id), model_builder.get_local_source_root(file.file_id))

            def candidate_local_source(
                    file_id: str, candidate_file: ModelFile,
            ) -> tuple[str, Optional[int]]:
                """Read placement origin and verified mtime from the exact candidate."""
                source_model = new_model
                if authoritative_pair_build is not None and \
                        candidate_pair_id(file_id) == authoritative_pair_build.path_pair_id:
                    source_model = authoritative_pair_build.model
                if source_model is None:
                    return "unknown", None
                try:
                    if source_model.get_file(file_id) is not candidate_file:
                        return "unknown", None
                except ModelError:
                    return "unknown", None
                origins = getattr(source_model, "_model_builder_candidate_local_source_origins", None)
                origin = origins.get(file_id) if isinstance(origins, dict) else None
                if origin not in ("final", "staging"):
                    return "unknown", None
                if (
                    candidate_file.path_pair_id not in reconciled_local_path_pair_ids
                    or candidate_file.path_pair_id not in reconciled_remote_path_pair_ids
                ):
                    return origin, None
                mtimes = getattr(source_model, "_model_builder_candidate_regular_final_mtimes", None)
                mtime = mtimes.get(file_id) if isinstance(mtimes, dict) else None
                return origin, mtime if type(mtime) is int else None

            completion_sources = CompletionCandidateSources(
                model_builder, authoritative_pair_build, current_local_scan_authority_kwargs,
            )

            def candidate_lifecycle_allows(file_id: str) -> bool:
                return authoritative_pair_build is None or \
                    candidate_pair_id(file_id) == authoritative_pair_build.path_pair_id

            def record_pending_completion_move_decision(
                    file_id: str, stage: str, decision: str, reason: str,
                    proof_source: str, move_result: str = "not_attempted",
            ) -> None:
                selected_pending_event(file_id, stage, decision, reason, proof_source, move_result)
                try:
                    if not self.completion_trace.enabled():
                        return
                    self.completion_trace.record(
                        file_id,
                        "pending_completion_move_decision",
                        {
                            "schema": "pending_completion_move_decision.v1",
                            "stage": stage,
                            "decision": decision,
                            "reason": reason,
                            "proof_source": proof_source,
                            "move_result": move_result,
                        },
                        poll_correlation=lftp_status_poll_correlation,
                    )
                except Exception:
                    # Diagnostic emission is optional and cannot affect the
                    # existing completion predicate or move outcome.
                    return

            def record_pending_completion_move_result(file_id: str, move_result: object) -> None:
                try:
                    selected = selected_pending_join is not None and file_id == selected_pending_id
                    if not selected and not self.completion_trace.enabled():
                        return
                    move_result_name = getattr(move_result, "name", "unknown").lower()
                    move_result_values = {
                        "completed": ("result", "move_completed", "completed"),
                        "already_completed": ("result", "move_already_completed", "already_completed"),
                        "deferred": ("result", "move_deferred", "deferred"),
                        "failed": ("result", "move_failed", "failed"),
                        "no_move_applicable": ("result", "move_no_applicable", "no_move_applicable"),
                        "conflict": ("result", "move_conflict", "conflict"),
                    }
                    decision, reason, bounded_result = move_result_values.get(
                        move_result_name, ("result", "move_deferred", "unknown"),
                    )
                    record_pending_completion_move_decision(
                        file_id, "move", decision, reason, "move_result", bounded_result,
                    )
                except Exception:
                    # Result classification is diagnostic-only; preserve the
                    # move's actual result if its optional projection fails.
                    return

            retirement_reader = getattr(controller, "_retirement_recovery_file_ids", None)
            retirement_recovery_ids = retirement_reader(new_model) if callable(retirement_reader) else set()
            retirement_discovery_unknown = retirement_recovery_ids is None
            if retirement_discovery_unknown:
                retirement_recovery_ids = set(new_model.get_file_ids())
            elif not isinstance(retirement_recovery_ids, set):
                retirement_recovery_ids = set()

            def selected_completion_proof_path(file_id: str, path: str,
                                               evaluated_proof: object = None) -> None:
                """Describe the selected branch using existing evaluated evidence only."""
                if selected_pending_join is None or file_id != selected_pending_id:
                    return
                with private_observation.observe_phase(file_id, "terminal_completion_proof_path"):
                    record = regular_checks.record(file_id)
                    proof = evaluated_proof if isinstance(evaluated_proof, dict) else None
                    job = record.job if record is not None else None
                    job_ref = None
                    if isinstance(job, tuple) and len(job) == 2 and type(job[0]) is int and \
                            isinstance(job[1], str):
                        job_ref = "lftp-job:" + opaque_trace_correlation(
                            "lftp.job.v1|{}|{}".format(job[0], job[1]))
                    process = getattr(controller, "_Controller__active_scan_process", None)
                    private_observation.emit_terminal(file_id, "completion_proof_path", {
                        "path": path, "poll": lftp_status_poll_correlation,
                        "retirement_present": record is not None,
                        "retired_at": record.retired_at.isoformat() if record is not None else None,
                        "job": job_ref,
                        "lifecycle": record.lifecycle if record is not None else None,
                        "request_present": regular_checks.requested(record),
                        "stored_proof_present": regular_checks.has_proof(file_id),
                        "proof_evaluated": path != "journal",
                        "proof_current": proof is not None if path != "journal" else None,
                        "proof_session": trace_session_digest(proof.get("scan_session")) if proof else None,
                        "proof_generation": proof.get("scan_generation") if proof and
                            type(proof.get("scan_generation")) is int else None,
                        "active_session": trace_session_digest(getattr(process, "session_token", None)),
                        "active_generation": getattr(process, "generation", None) if
                            type(getattr(process, "generation", None)) is int else None,
                    }, deduplicate=True)

            def pending_completion_route(
                    file_id: str, trace_pending_decision: bool = False, *, observed: ModelFile | None = None,
            ) -> CompletionRoute | None:
                with _ModelFinalizationBreadcrumbSpan(
                        controller, "completion_gate", lftp_status_poll_correlation,
                ), _ModelUpdateDurationSpan(
                        diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_COMPLETION_GATE_PHYSICAL_PROOF,
                ):
                    if selected_pending_join is not None and file_id == selected_pending_id:
                        selected_pending_join["authority_visited"] = True
                    file = observed if observed is not None else pending_completion_subject(pending_completions, new_model, file_id)
                    recovering = file_id in retirement_recovery_ids
                    if file is None:
                        pending_completions.invalidate_authority(file_id)
                        placement = CompletionPlacement(None, "model_missing", "model_lookup")
                    else:
                        authority, regular = completion_gate.read(file, file_id, journal_recovery=recovering)
                        receipt = None
                        if authority.blocker is None and not recovering:
                            receipt = regular.receipt if regular is not None else _pending_regular_proof_current(controller, file_id)
                        placement = completion_sources.placement(
                            pending_completions, file_id, authority, regular, receipt, recovering=recovering,
                        )
                    route, reason, proof, receipt = placement
                    if route is None:
                        if trace_pending_decision:
                            record_pending_completion_move_decision(file_id, "authority", "skipped", reason, proof)
                        else:
                            selected_pending_event(file_id, "authority", "skipped", reason, proof)
                    else:
                        path = "independent" if route is CompletionRoute.PEER else route.value
                        selected_completion_proof_path(file_id, path, receipt)
                        selected_pending_event(file_id, "authority", "allowed", reason, proof)
                    return route

            def candidate_has_actionable_unrelated_retry(file_id: str) -> bool:
                """Keep a stale durable marker from invalidating a pair candidate.

                Candidate composition reuses unrelated live roots, so real
                retry work must return to the ordinary global lifecycle.  A
                durable failure count by itself is not work: it can outlive
                the root or its complete/collision source proof.  Reuse the
                same source-authority predicate as the normal retry gate.
                """
                actionable_ids, _ = _filter_actionable_move_retry_ids(
                    model_builder, [file_id],
                )
                return bool(actionable_ids)

            resolve_folder = getattr(controller, "_Controller__resolve_safe_final_move_paths", None)
            staged_partial = staged_partial_folders(
                new_model, pending_completions.snapshot().file_ids - retirement_recovery_ids,
                candidate_lifecycle_allows, resolve_folder,
            ) if new_model is not model else set()
            timed_model_lock = _ModelUpdateTimedModelLock(
                controller._Controller__model_lock, diagnostics,
                controller, lftp_status_poll_correlation,
            )
            move_from_staging = getattr(controller, "_Controller__move_from_staging", None)
            reserve_move = getattr(controller, "_reserve_move_attempt", None)
            release_move = getattr(controller, "_release_move_attempt", None)
            confirm_retirement = getattr(controller, "_settled_regular_retirement_final_outcome", None)
            moves = AutomaticMoveAttempts(
                reserve_move if callable(reserve_move) and callable(move_from_staging) else None,
                release_move if callable(release_move) else None,
                publish_final_move_pending, lambda file_id: model.get_file(file_id),
                lambda name, pair_id: controller._Controller__is_explicitly_stopped(name, pair_id),
                persist.final_move_succeeded_file_names,
            )
            move_markers = AutomaticMoveMarkers(
                persist, controller._root_retries, pending_completions, controller._final_moves,
                controller._Controller__MAX_MOVE_FAILURES, controller._Controller__MOVE_RETRY_DELAYS,
            )
            placements = PlacementCycle(
                new_model, move_markers, moves, retirement_recovery_ids,
                candidate_lifecycle_allows, candidate_has_actionable_unrelated_retry,
                lambda path, pair: controller._Controller__is_explicitly_stopped(path, pair),
            )
            with _CandidateLifecycleFallback(
                    model_builder, authoritative_pair_build, pair_fallback_committer,
                    record_candidate_lifecycle_fallback,
            ), timed_model_lock, _ModelUpdateDurationSpan(
                    diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_LIFECYCLE_DIFF,
            ), closing(moves):

                def discard_pending_completion_file(file_id: str) -> None:
                    pending_completions.discard(file_id)
                    self._clear_pending_completion_progress_floor(controller, file_id)

                def accepted_active_progress_overlay(file: ModelFile) -> Optional[ActiveProgressOverlay]:
                    """Return an identity-paired live projection, if one was accepted.

                    The base ``ModelFile`` can lag a direct LFTP projection until
                    the replacement model is adopted.  Only the updater's
                    identity-paired snapshots represent an accepted overlay;
                    arbitrary overlay-shaped values must not seed a floor.
                    """
                    if getattr(file, "explicitly_stopped", False):
                        return None
                    is_explicitly_stopped = getattr(
                        controller, "_Controller__is_explicitly_stopped", None,
                    )
                    if callable(is_explicitly_stopped):
                        try:
                            if is_explicitly_stopped(file.full_path, file.path_pair_id):
                                return None
                        except (AttributeError, TypeError):
                            return None
                    for overlays, identities in (
                            (direct.published, direct.published_jobs),
                            (direct.prior, direct.prior_jobs),
                    ):
                        overlay = overlays.get(file.file_id)
                        identity = identities.get(file.file_id)
                        if not isinstance(overlay, ActiveProgressOverlay) or completion_job_identity(identity) is None:
                            continue
                        return overlay
                    overlay_reader = getattr(model, "active_progress_overlay", None)
                    identity_reader = getattr(
                        model, "active_progress_overlay_job_identities_snapshot", None,
                    )
                    if callable(overlay_reader) and callable(identity_reader):
                        try:
                            overlay = overlay_reader(file.file_id)
                            identities = identity_reader()
                            identity = identities.get(file.file_id) \
                                if isinstance(identities, dict) else None
                        except (AttributeError, TypeError):
                            return None
                        if isinstance(overlay, ActiveProgressOverlay) and completion_job_identity(identity) is not None:
                            return overlay
                    return None

                def remember_pending_completion_floor(file: ModelFile) -> None:
                    if file.file_id not in pending_completions:
                        return
                    if completion_progress.record(file.file_id).invalidated:
                        return
                    overlay = accepted_active_progress_overlay(file)
                    current = (
                        (overlay.download_progress, overlay.transferred_size)
                        if overlay is not None else
                        (file.download_progress, file.transferred_size)
                    )
                    completion_progress.remember(file.file_id, current, overlay_sourced=overlay is not None)

                def retain_pending_move(file: ModelFile, outcome: AutomaticMoveOutcome) -> None:
                    pair_name = file.path_pair_name
                    if pair_name is None:
                        pair_name = getattr(controller._Controller__get_path_pair(file.path_pair_id), "name", None)
                    request_rescan = move_markers.retain(file.file_id, (file.name, file.path_pair_id, pair_name), outcome)
                    controller._sync_final_move_succeeded_files_to_model()
                    remember_pending_completion_floor(file)
                    if outcome is AutomaticMoveOutcome.RETRY:
                        model_builder.set_move_failed_files(move_markers.failed_files())
                        with suppress(Exception):
                            controller.logger.warning(
                                "Keeping download completion pending after failed staging move: %s", file.file_id,
                            )
                    if request_rescan:
                        scope = () if file.path_pair_id is None else (file.path_pair_id,)
                        force_scan_with_caller(controller._Controller__local_scan_process, *scope, caller="failed_completion_move")

                def publish_completed_download(file: ModelFile, outcome: AutomaticMoveOutcome) -> None:
                    controller._record_download_completion(file)
                    model_builder.set_move_failed_files(move_markers.clear_retry(file.file_id))
                    inserted = move_markers.complete(file.file_id, outcome)
                    controller._sync_final_move_succeeded_files_to_model()
                    if outcome.placed:
                        controller._mark_successful_final_move_handoff(file.file_id)
                    if outcome is AutomaticMoveOutcome.PUBLISHED_FINAL:
                        controller._mark_current_process_final_publication(file.file_id)
                    if inserted:
                        if file.parent is None:
                            with suppress(Exception):
                                controller._record_completion_scan_join_breadcrumb(
                                    file.file_id, "downloaded_marker_added",
                                    {"marker_mutation": "inserted", "captured_monotonic_ns": time.monotonic_ns()},
                                )
                        invalidation_token = model_builder.set_downloaded_files(
                            persist.downloaded_file_names
                        )
                        if isinstance(invalidation_token, int) and callable(token_matches_file) and \
                                token_matches_file(invalidation_token, file.file_id):
                            applied_builder_invalidation_tokens.add(invalidation_token)
                    controller._download_starts.complete(file.file_id)
                    controller.clear_extracted_marker(file)
                    discard_pending_completion_file(file.file_id)
                    if self.__archive_trace is not None:
                        with suppress(Exception):
                            self.__archive_trace.file_event("downloaded_marker_added", file)

                def record_prepublication_completion_deferred(
                        file: ModelFile, reason: str,
                ) -> None:
                    selected_pending_event(file.file_id, "candidate", "deferred", reason, "prepublication")
                    if completion_trace_enabled:
                        try:
                            self.completion_trace.record(
                                file.file_id,
                                "completion_gate_decision",
                                {
                                    "completion_proved": False,
                                    "decision": "deferred",
                                    "reason": reason,
                                    "physical_proof": "missing",
                                    "exact_final_file_proof": False,
                                    "pending_transition": "retained",
                                    "explicit_stop": False,
                                    "terminal_outcome": "deferred",
                                },
                                poll_correlation=lftp_status_poll_correlation,
                            )
                        except Exception:
                            # Optional trace output cannot change model publication.
                            pass

                def execute_automatic_move(
                        file: ModelFile, route: CompletionRoute, trace_completion_gate: bool, quiet: bool,
                ) -> MoveExecution:
                    assert callable(move_from_staging)
                    if trace_completion_gate:
                        with suppress(Exception):
                            self.completion_trace.record(
                                file.file_id, "completion_gate_move_attempted", {"attempted": True},
                                poll_correlation=lftp_status_poll_correlation,
                            )
                    move_callable = getattr(move_from_staging, "__func__", move_from_staging)
                    boundary = None
                    if retirement_discovery_unknown:
                        move_result = MoveFromStagingResult.DEFERRED
                    elif getattr(move_callable, "__qualname__", "").endswith(
                            "Controller.__move_from_staging"):
                        require_pending_regular = route in (CompletionRoute.REGULAR, CompletionRoute.PEER)
                        if selected_pending_join is not None and file.file_id == selected_pending_id:
                            try:
                                private_observation.emit_terminal(file.file_id, "completion_move_boundary", {
                                    "require_pending_regular": require_pending_regular,
                                    "poll": lftp_status_poll_correlation,
                                }, deduplicate=True)
                            except Exception:
                                pass
                        boundary = _AutomaticMoveBoundary(
                            self.completion_trace, controller, timed_model_lock, file,
                            lftp_status_poll_correlation,
                            require_pending_regular=require_pending_regular,
                            native_only=route is CompletionRoute.PEER,
                        )
                        move_result = move_from_staging(file.name, file.path_pair_id, automatic_move_boundary=boundary)
                    else:
                        move_result = move_from_staging(file.name, file.path_pair_id)
                    if move_result == MoveFromStagingResult.COMPLETED and boundary is not None:
                        try:
                            receipt = boundary.final_publication
                            if receipt is not None and final_sources is not None:
                                final_sources.record(file.file_id, receipt)
                        except Exception:
                            # Presentation metadata is optional after a successful move.
                            pass
                        if file.is_dir and file.parent is None and isinstance(model, Model):
                            try:
                                move = boundary.publication_scope
                                scans = local_move_scans()
                                if move is not None and scans is not None:
                                    remote, local = candidate_source_roots(file)
                                    self.__final_folder_presentations.record_completed(
                                        file.file_id, model.published_file(file.file_id), remote, local, move, scans,
                                    )
                            except Exception:
                                controller.logger.debug("Ignoring completed folder presentation failure", exc_info=True)
                    if quiet or file.file_id == selected_pending_id:
                        record_pending_completion_move_result(file.file_id, move_result)
                    if trace_completion_gate:
                        try:
                            self.completion_trace.record(
                                file.file_id, "completion_gate_move_result",
                                {
                                    "attempted": True,
                                    "result": getattr(move_result, "name", "unknown").lower(),
                                },
                                poll_correlation=lftp_status_poll_correlation,
                            )
                        except Exception:
                            # Optional result metadata cannot change move ownership.
                            pass
                    return MoveExecution(move_result, boundary is None or boundary.lifecycle_current())

                def run_reserved_automatic_move(
                        file: ModelFile, route: CompletionRoute, trace_completion_gate: bool = False, *, quiet: bool = False,
                ) -> None:
                    if selected_pending_join is not None and file.file_id == selected_pending_id:
                        selected_pending_join["move_visited"] = True
                    existing_final = moves.existing_final(
                        file, candidate_local_source, confirm_retirement if callable(confirm_retirement) else None,
                        retirement_known=not retirement_discovery_unknown, recovering=file.file_id in retirement_recovery_ids,
                    )
                    if existing_final is not None:
                        publish_completed_download(file, existing_final)
                        publish_final_move_pending(file, False)
                        return
                    place = partial(execute_automatic_move, file, route, trace_completion_gate, quiet)
                    with moves.execute(file, place, quiet=quiet) as outcome:
                        if isinstance(outcome, MoveReservationDenial):
                            reason = outcome.value
                            if trace_completion_gate:
                                self.completion_trace.record(
                                    file.file_id, "completion_gate_move_deferred", {"reason": reason},
                                    poll_correlation=lftp_status_poll_correlation,
                                )
                            if quiet:
                                record_pending_completion_move_decision(
                                    file.file_id, "move", "skipped", reason, "move_reservation",
                                )
                            elif file.file_id == selected_pending_id:
                                selected_pending_event(file.file_id, "move", "skipped", reason, "move_reservation")
                            return
                        if outcome in (AutomaticMoveOutcome.DEFER, AutomaticMoveOutcome.RETRY):
                            retain_pending_move(file, outcome)
                        elif outcome is not None:
                            publish_completed_download(file, outcome)

                terminalized_collision_file_ids: set[str] = set()

                def terminalize_unresolved_staging_collision(file: ModelFile) -> None:
                    """Park an unprovable split-root collision for manual retry."""
                    move_markers.park_collision(file.file_id, (file.name, file.path_pair_id, file.path_pair_name))
                    self._clear_pending_completion_progress_floor(controller, file.file_id)
                    terminalized_collision_file_ids.add(file.file_id)
                    invalidation_token = model_builder.set_move_failed_files(move_markers.failed_files())
                    if isinstance(invalidation_token, int) and callable(token_matches_file) and \
                            token_matches_file(invalidation_token, file.file_id):
                        applied_builder_invalidation_tokens.add(invalidation_token)
                    controller._sync_final_move_succeeded_files_to_model()
                    file.state = ModelFile.State.MOVE_FAILED
                    file.download_progress = None
                    file.downloading_speed = None
                    file.eta = None
                    controller.logger.warning(
                        "Staging collision requires manual resolution before final move: %s",
                        file.file_id,
                    )

                # Candidate collisions must be visible to the diff even on a quiet tick.
                collisions.park(
                    new_model, model_builder.get_terminalizable_staging_collision_file_ids()
                    if authoritative_pair_build is None else set(authoritative_pair_build.terminalizable_staging_collision_file_ids),
                    pending_completions.snapshot().file_ids, selected=candidate_lifecycle_allows,
                    comparing=lambda name, pair: controller._has_active_collision_comparison(name, pair),
                    apply=terminalize_unresolved_staging_collision,
                )

                # Release only retired jobs with physical proof, before diffing the candidate.
                releases = CheckpointSources(
                    new_model, model_builder, latest_active_scan, completion_gate.current_scan()[0],
                    getattr(controller, "_Controller__progressive_local_scan_state", None), reconciled_remote_path_pair_ids,
                ).releases(
                    pending_completions, completion_progress, retired_job_identities,
                    raw_status_rows, displayed_lftp_statuses,
                )
                for key in releases:
                    had_floor = completion_progress.record(key).counters is not None if completion_trace_enabled else None
                    self._invalidate_pending_completion_progress_floor(controller, key)
                    if completion_trace_enabled:
                        self.completion_trace.floor(
                            key, "invalidated", "lifecycle_release", had_floor,
                            poll_correlation=lftp_status_poll_correlation,
                        )
                if releases:
                    evict = getattr(model_builder, "evict_recent_live_transfer_snapshots_for_completed_file_ids", None)
                    if callable(evict):
                        self._evict_recent_completion_snapshots(
                            evict, set(releases), reason="lifecycle_release",
                            poll_correlation=lftp_status_poll_correlation, retired_identity_sources=retired_identity_sources,
                            checkpoint_scan=latest_active_scan,
                            checkpoint_retired_at={k: item.retired_at for k, item in releases.items()},
                            retired_job_identities={k: item.identity for k, item in releases.items()},
                            release_resumable_checkpoint_file_ids=set(releases),
                        )
                    for release in releases.values():
                        release.clear_live_progress()

                # Diff the new model with old model.
                with _ModelFinalizationBreadcrumbSpan(
                        controller, "diff_construction", lftp_status_poll_correlation,
                ), _ModelUpdateDurationSpan(
                        diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_LIFECYCLE_DIFF_CONSTRUCTION,
                ):
                    model_diff = ModelDiffUtil.diff_models(model, new_model)
                pending_candidate_file_ids = pending_completions.snapshot().file_ids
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
                if completion_trace_enabled:
                    for pending_file_id in pending_candidate_file_ids:
                        lifecycle_allowed = candidate_lifecycle_allows(pending_file_id)
                        if authoritative_pair_build is None:
                            pair_relation = "global"
                        elif lifecycle_allowed:
                            pair_relation = "selected"
                        else:
                            pair_relation = "unselected"
                        try:
                            candidate_file = new_model.get_file(pending_file_id)
                        except ModelError:
                            candidate_file = None
                        try:
                            live_file = model.get_file(pending_file_id)
                        except ModelError:
                            live_file = None
                        coverage = completion_sources.complete_coverage(pending_file_id)
                        self.completion_trace.record(
                            pending_file_id,
                            "completion_gate_candidate",
                            {
                                "build_kind": lifecycle_publication_build_kind,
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
                                "scan_health": "healthy" if latest_local_scan is not None and
                                not bool(getattr(latest_local_scan, "failed", False)) else "unknown",
                                "scan_freshness": "fresh" if latest_local_scan is not None else "unknown",
                                "pending_transition": "retained",
                                "explicit_stop": bool(
                                    getattr(candidate_file, "explicitly_stopped", False)
                                ) if candidate_file is not None else False,
                                "model_diff_present": pending_file_id in diff_file_ids,
                            },
                            poll_correlation=lftp_status_poll_correlation,
                        )
                        if not lifecycle_allowed:
                            self.completion_trace.record(
                                pending_file_id,
                                "completion_gate_decision",
                                {
                                    "completion_proved": False,
                                    "decision": "deferred",
                                    "reason": "candidate_pair_unselected",
                                },
                                poll_correlation=lftp_status_poll_correlation,
                            )
                        elif pending_file_id not in diff_file_ids:
                            self.completion_trace.record(
                                pending_file_id,
                                "completion_gate_decision",
                                {
                                    "completion_proved": False,
                                    "decision": "deferred",
                                    "reason": "no_model_diff",
                                },
                                poll_correlation=lftp_status_poll_correlation,
                            )

                placements.restore()

                def timed_model_diff_application():
                    with _ModelFinalizationBreadcrumbSpan(
                            controller, "diff_application", lftp_status_poll_correlation,
                    ), _ModelUpdateDurationSpan(
                            diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_LIFECYCLE_DIFF_APPLICATION,
                    ):
                        yield from model_diff

                clear_diff_floor = partial(self._clear_pending_completion_progress_floor, controller)

                def prepare_model_diff(
                        change: ModelDiff.Change, old_file: Optional[ModelFile], new_file: Optional[ModelFile],
                ) -> Optional[PreparedDiff]:
                    folder_missing_from_scan = (
                        isinstance(new_file, ModelFile) and new_file.parent is None and new_file.is_dir
                        and new_file.state == ModelFile.State.DEFAULT and new_file.local_size is None
                        and candidate_lifecycle_allows(new_file.file_id)
                        and pending_completions.contains_scope(new_file.full_path, new_file.path_pair_id)
                        and new_file.file_id not in retirement_recovery_ids
                    )
                    folder_evidence = (
                        FolderEvidence.read(new_file, resolve_folder) if folder_missing_from_scan else FolderEvidence.UNKNOWN
                    )
                    if retains_activity(
                        old_file, new_file, folder_evidence,
                        new_file is not None and new_file.file_id in staged_partial
                        and new_file.file_id not in terminalized_collision_file_ids
                        and pending_completions.contains_scope(new_file.full_path, new_file.path_pair_id),
                        lambda path, pair: controller._Controller__is_explicitly_stopped(path, pair),
                    ):
                        new_file.state = ModelFile.State.DOWNLOADING

                    floor_disposition, floor_reset = prepare_diff_floor(
                        change, old_file, new_file, terminalized=terminalized_collision_file_ids,
                        remember=remember_pending_completion_floor, clear=clear_diff_floor,
                        apply=progress.apply_floor,
                    )

                    if selected_pending_join is not None and isinstance(new_file, ModelFile) and \
                            new_file.file_id == selected_pending_id:
                        selected_pending_join["diff_visited"] = True

                    reason = placements.before_publication(
                        change, new_file, origin=candidate_local_source,
                        route=partial(pending_completion_route, trace_pending_decision=completion_trace_enabled),
                    )
                    if reason is not None:
                        record_prepublication_completion_deferred(new_file, reason)
                        return None
                    if (selected_pending_join is not None and new_file is not None
                            and new_file.file_id == selected_pending_id and moves.pre_admitted(new_file.file_id)):
                        selected_pending_join["pre_admitted"] = True

                    if isinstance(new_file, ModelFile):
                        annotate_folder_move(new_file, old_file if isinstance(old_file, ModelFile) else None)
                    return PreparedDiff(
                        floor_disposition, floor_reset,
                        folder_missing_from_scan and folder_evidence is not FolderEvidence.ABSENT,
                    )

                def diff_publication_metadata(change: ModelDiff.Change, file: ModelFile, floor: str):
                    if change == ModelDiff.Change.ADDED:
                        return progress.structural_identity(file), None
                    try:
                        identity = progress.replacement_identity(
                            file, lambda root: candidate_source_roots(root)[0],
                            remote_session_replaced=lambda: bool(getattr(controller, "_Controller__progressive_remote_scan_session_changed", False)),
                            remote_changed=progressive_remote_delta_keys, remote_incomplete=lifecycle_remote_incomplete,
                        )
                        return identity, progress.floor_context(file, "full_diff", identity, floor)
                    except Exception:
                        moves.cancel_pre_admission(file)
                        raise

                def read_diff_publication(file_id: str):
                    read = getattr(model, "published_file", None)
                    # Publication already holds timed_model_lock at both read points.
                    if not callable(read):
                        raise ModelError("Published root is unavailable")
                    return read(file_id), getattr(model, "version", None)

                def diff_trace_details() -> dict[str, object]:
                    local_failed = getattr(latest_local_scan, "failed", None)
                    remote_failed = getattr(latest_remote_scan, "failed", None)
                    return {
                        "status_snapshot_fresh": lftp_status_snapshot_fresh,
                        "status_healthy": lftp_status_poll_healthy,
                        "local_scan_present": latest_local_scan is not None,
                        "remote_scan_present": latest_remote_scan is not None,
                        "local_scan_healthy": not local_failed if type(local_failed) is bool else None,
                        "remote_scan_healthy": not remote_failed if type(remote_failed) is bool else None,
                        "local_scan_final_relevant": local_scan_input.final,
                        "remote_scan_final_relevant": remote_scan_input.final,
                        "joint_reconciliation_final": scan_plan.final,
                    }

                publication_probe = CompletionDiffProbe(
                    read_diff_publication, self.completion_trace, pending_completions, completion_progress,
                    direct, diff_trace_details, lftp_status_poll_correlation,
                ) if completion_trace_enabled or completion_transition_warning_enabled else None
                publisher = ModelDiffPublisher(model, apply_model_replacement, diff_publication_metadata, publication_probe)
                def retain_diff(change: ModelDiff.Change, old_file: Optional[ModelFile], new_file: Optional[ModelFile]) -> bool:
                    # Preserve the committed terminal row until Local catches up.
                    return (change == ModelDiff.Change.UPDATED and isinstance(old_file, ModelFile)
                            and isinstance(new_file, ModelFile) and new_file.file_id in self.__final_folder_presentations
                            and keep_completed_folder(old_file, new_file, *candidate_source_roots(new_file)))

                def move_after_diff(new_file: ModelFile, route: CompletionRoute, pending: bool) -> None:
                    if not pending:
                        run_reserved_automatic_move(new_file, route)
                        return
                    retry_blockers = placements.after_publication(new_file)
                    if retry_blockers is not None:
                        if completion_trace_enabled:
                            self.completion_trace.record(
                                new_file.file_id, "completion_gate_move_deferred",
                                {
                                    "reason": "retry_or_failure_limit",
                                    "failure_limit_reached": retry_blockers.failure_limit_reached,
                                    "retry_waiting": retry_blockers.retry_waiting,
                                },
                                poll_correlation=lftp_status_poll_correlation,
                            )
                        return
                    run_reserved_automatic_move(new_file, route, trace_completion_gate=completion_trace_enabled)

                stale_diff_rebuild_requested = False

                def stale_diff(file: ModelFile, prepared: bool) -> None:
                    nonlocal stale_diff_rebuild_requested
                    if prepared:
                        moves.cancel_pre_admission(file)
                    placements.deferred.add(file.file_id)
                    if not stale_diff_rebuild_requested:
                        with suppress(Exception):
                            model_builder.request_rebuild()
                            stale_diff_rebuild_requested = True

                completion = ModelDiffCompletion(
                    pending_completions, moves, retirement_recovery_ids,
                    downloaded=lambda file_id: file_id in persist.downloaded_file_names,
                    discard=discard_pending_completion_file,
                    stopped=lambda path, pair: controller._Controller__is_explicitly_stopped(path, pair),
                    route=pending_completion_route, move=move_after_diff,
                    trace=self.completion_trace if completion_trace_enabled else None,
                    trace_candidates=pending_candidate_file_ids, poll_correlation=lftp_status_poll_correlation,
                    local_scan_present=latest_local_scan is not None,
                )
                publisher.apply_ordered(
                    timed_model_diff_application(), model_current=lambda: controller._Controller__model is model,
                    retain=retain_diff, prepare=prepare_model_diff, finish=completion.finish, stale=stale_diff,
                )

                def visit_pending(file_id: str) -> None:
                    if selected_pending_join is not None and file_id == selected_pending_id:
                        selected_pending_join["candidate_visited"] = True
                        selected_pending_join["pre_admitted"] = bool(selected_pending_join["pre_admitted"]) or moves.pre_admitted(file_id)

                for pending_file, route in placements.pending_moves(
                    route=pending_completion_route, discard=discard_pending_completion_file,
                    decision=record_pending_completion_move_decision,
                    visit=visit_pending if selected_pending_join is not None else None,
                ):
                    run_reserved_automatic_move(pending_file, route, quiet=True)

                if model_diff:
                    controller._auto_purge.observe(model_diff, controller._Controller__should_auto_purge_local_file)


                if reconciliation_healthy:
                    enabled_path_pair_ids = completed_scopes(
                        set(getattr(controller, "_Controller__path_pairs_by_id", {})),
                        latest_remote_scan, latest_local_scan,
                    )
                    with _ModelFinalizationBreadcrumbSpan(
                        controller, "marker_reconciliation", lftp_status_poll_correlation,
                    ), _ModelUpdateDurationSpan(
                        diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_MARKER_RECONCILIATION,
                    ):
                        history = CompletionHistory.reconcile(new_model, move_markers, enabled_path_pair_ids)
                        history.apply(move_markers, model_builder)
                        if history.final or history.downloaded:
                            controller._sync_final_move_succeeded_files_to_model()
                        if self.__archive_trace is not None:
                            if history.deleted:
                                self.__archive_trace.markers_removed("extracted_marker_removed", history.deleted)
                            if history.downloaded:
                                self.__archive_trace.markers_removed("downloaded_marker_removed", history.downloaded)

            # The shared lifecycle has now applied its selected-root diff.
            # Markers can be added while resolving completion, so sample this
            # candidate at the publication boundary rather than at build
            # start; otherwise a final-move subject has no trace identity.
            lifecycle_join_enabled = update_timing._controller_breadcrumb_effectively_enabled(
                controller, "lifecycle.persist", "info",
            )
            lifecycle_join_kwargs: dict[str, object] = {}
            if lifecycle_join_enabled:
                try:
                    local_accumulator = getattr(controller, "_Controller__progressive_local_scan_state", None)
                    authority_tokens = getattr(controller, "_Controller__scan_authority_tokens", {})
                    local_pair_authority_tokens = authority_tokens.get("local") \
                        if isinstance(authority_tokens, dict) else None
                    local_process = getattr(controller, "_Controller__local_scan_process", None)
                    lifecycle_join_kwargs = {
                        "local_scan_snapshot": lifecycle_local_snapshot,
                        "local_scan_authority": lifecycle_local_authority,
                        "local_pair_authority_tokens": local_pair_authority_tokens,
                        "local_completed_pair_ids": lifecycle_local_completed,
                        "local_incomplete_pair_ids": lifecycle_local_incomplete,
                        "local_process_session": _current_scan_session_token(controller, "local"),
                        "local_accumulator_session": getattr(local_accumulator, "session_token", None),
                        "local_process_generation": getattr(local_process, "generation", None),
                        "pre_poll_file_ids": pre_poll_active_lftp_file_ids,
                        "current_process_final_publication_file_ids": controller._final_moves.published,
                    }
                except Exception:
                    lifecycle_join_kwargs = {}
            candidate_recorder = getattr(model_builder, "record_lifecycle_candidate_publication", None)
            if build_route.required and private_target:
                private_observation.record_model_join(
                    private_target, "model_candidate", new_model, controller._Controller__model,
                    poll=lftp_status_poll_correlation, epoch=getattr(controller, "_Controller__progress_publication_epoch", None),
                    build_kind=lifecycle_publication_build_kind,
                )
            if build_route.required and callable(candidate_recorder):
                try:
                    recorded_ids = candidate_recorder(
                        new_model, lifecycle_publication_build_kind,
                        live=controller._Controller__model,
                        **lifecycle_join_kwargs,
                    )
                    if isinstance(recorded_ids, set) and all(isinstance(file_id, str) for file_id in recorded_ids):
                        lifecycle_publication_subject_ids = recorded_ids
                except Exception:
                    controller.logger.debug("Ignoring lifecycle candidate breadcrumb failure", exc_info=True)
            # Commit candidate authority before later external queues/status
            # work, so an unrelated post-lifecycle failure cannot strand the
            # only authoritative final scan in a temporary candidate.
            if authoritative_pair_build is not None:
                adopt_rendered_model(authoritative_pair_build)
                reason = placements.rebuild_reason
                if reason is not None:
                    # Rebuild after adoption so token cleanup cannot consume this request.
                    record_candidate_attribution(
                        COUNTER_UNRELATED_CANDIDATE_LIFECYCLE_DEFERRED,
                        "unrelated_candidate_lifecycle_deferred",
                        reason,
                        staged_pair_count=1,
                    )
                    model_builder.request_rebuild()

        if controller._auto_purge and remote_auto_purge_path_pair_ids:
            for file in controller._auto_purge.ready(
                    remote_auto_purge_path_pair_ids, model.get_file, controller._Controller__should_auto_purge_local_file,
            ):
                controller._Controller__queue_delete_local_process(
                    file,
                    lambda path_pair_id=file.path_pair_id: (
                        force_scan_with_caller(controller._Controller__local_scan_process, caller="auto_purge")
                        if path_pair_id is None
                        else force_scan_with_caller(controller._Controller__local_scan_process, path_pair_id, caller="auto_purge")
                    ),
                )

        # Update the controller status.
        if latest_remote_scan is not None:
            remote_scan_failed = bool(getattr(latest_remote_scan, "failed", False))
            controller._Controller__context.status.controller.latest_remote_scan_time = latest_remote_scan.timestamp
            controller._Controller__context.status.controller.latest_remote_scan_failed = remote_scan_failed
            controller._Controller__context.status.controller.latest_remote_scan_error = latest_remote_scan.error_message
        if latest_local_scan is not None:
            controller._Controller__context.status.controller.latest_local_scan_time = latest_local_scan.timestamp
        if build_route is BuildRoute.FULL:
            adopt_rendered_model()
            # The full candidate owns the completed buckets. A disjoint Local
            # presence wave can still update the live model from its own proof.
            if (not progressive_delta_eligible and isinstance(model, Model)
                    and any(adoption.remote is not None for adoption in pair_source_adoptions.values())
                    and latest_local_scan is not None and not latest_local_scan.failed and not latest_local_scan.is_scan_final):
                peer_keys = {
                    (pair_id, name) for pair_id, name in scan.disjoint_local_presence(pair_source_adoptions)
                    if ModelFile.build_file_id(name, pair_id) not in active_status_file_ids
                    and name not in completion_poll.unscoped
                }
                if peer_keys:
                    publish_progressive_roots(peer_keys, after_full_build=True)
        # Observe only the settled model, since adoption may replace the direct publication.
        if update_timing._controller_breadcrumb_effectively_enabled(controller, "model.progress", "debug"):
            with suppress(Exception):
                _record_progress_lineage(
                    controller, lftp_status_poll_correlation, "direct_root_counter_publish",
                    direct_counter_details(direct, controller._Controller__model_lock,
                                           lambda: controller._Controller__model, retired_counter),
                )
        if selected_pending_join is not None and selected_pending is not None:
            selected_pending_id = selected_pending[0]
            with private_observation.observe_phase(selected_pending_id, "terminal_pending_outcome"):
                selected_pending_join["pending_after"] = private_observation.contains_pending(
                    selected_pending, pending_completions.snapshot().entries,
                )
                selected_pending_join["move_reserved"] = selected_pending_id in getattr(
                    controller, "_Controller__move_attempt_reservations", set())
                private_observation.emit_terminal(selected_pending_id, "pending_outcome", selected_pending_join, deduplicate=True)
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
                pending = pending_completions.snapshot().entries
                reservations = getattr(controller, "_Controller__move_attempt_reservations", set())
                private_observation.emit_terminal(terminal_target, "publication", {
                    "build_kind": lifecycle_publication_build_kind,
                    "full": build_route.required, "pair_adopted": authoritative_pair_delta_applied,
                    "progressive_applied": progressive_delta_applied,
                    "active_applied": delta.applied,
                    "local_scan_arrived": latest_local_scan is not None,
                    "local_generation": getattr(latest_local_scan, "generation", None),
                    "local_session": trace_session_digest(getattr(latest_local_scan, "session_token", None)),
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
        if build_route.required and private_target:
            private_observation.record_model_join(
                private_target, "model_live_publication", new_model, controller._Controller__model,
                poll=lftp_status_poll_correlation, epoch=getattr(controller, "_Controller__progress_publication_epoch", None),
                adoption="pair" if authoritative_pair_delta_applied else
                         "full" if build_route is BuildRoute.FULL else "not_adopted",
            )
        if build_route.required and lifecycle_publication_subject_ids:
            live_recorder = getattr(model_builder, "record_lifecycle_live_publication", None)
            if callable(live_recorder):
                try:
                    live_recorder(
                        new_model, controller._Controller__model, lifecycle_publication_subject_ids,
                        lifecycle_publication_build_kind,
                        "authoritative_pair_adopted" if authoritative_pair_delta_applied else (
                            "full_model_adopted" if build_route is BuildRoute.FULL else "candidate_not_adopted"
                        ),
                        **lifecycle_join_kwargs,
                    )
                except Exception:
                    controller.logger.debug("Ignoring lifecycle live-publication breadcrumb failure", exc_info=True)
        if build_route.required and update_timing._controller_breadcrumb_effectively_enabled(
                controller, "model.update", "info",
        ):
            try:
                model_version = getattr(controller._Controller__model, "version", None)
                if isinstance(model_version, int):
                    publication_flow_ids = _queue_flow_ids_for_files(
                        controller,
                        lifecycle_publication_subject_ids or (
                            [direct.target] if direct.target is not None else
                            [retired_counter[0]] if retired_counter is not None else []
                        ),
                    )
                    correlation = "model_version:{}".format(model_version)
                    details = {
                        "model_version": model_version,
                        "model_root_count": getattr(controller._Controller__model, "file_count", 0),
                        "model_tree_file_count": getattr(controller._Controller__model, "tree_file_count", 0),
                    }
                    controller._Controller__record_breadcrumb(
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
        summary_notified = False
        scan_authority_snapshot_changed = False
        diagnostics_enabled = False
        if diagnostics is not None:
            try:
                diagnostics_enabled = bool(diagnostics.is_enabled())
            except Exception:
                diagnostics_enabled = False
        if diagnostics_enabled:
            try:
                if build_route is BuildRoute.FULL:
                    choice = "full"
                elif build_route is BuildRoute.PAIR or progressive_delta_applied or authoritative_pair_delta_applied:
                    choice = "progressive"
                elif delta.applied:
                    choice = "active"
                else:
                    choice = "noop"
                with controller._Controller__model_lock:
                    output_root_count = getattr(controller._Controller__model, "file_count", 0)
                    output_tree_file_count = getattr(controller._Controller__model, "tree_file_count", 0)
                diagnostics.increment({
                    "full": "model_update_choice_full",
                    "progressive": "model_update_choice_progressive",
                    "active": "model_update_choice_active",
                    "noop": "model_update_choice_noop",
                }[choice])
                diagnostics.set_gauges({
                    "model_update_output_root_count": output_root_count,
                    "model_update_output_tree_file_count": output_tree_file_count,
                })
            except Exception:
                pass
        # Publish the reconciler's authority after the current source/model
        # adoption work.  A partial or failed wave can have no changed roots;
        # it must grow the existing safety overlay, never clear a retained
        # pair merely because another pair is complete.  Exact reconciliation
        # is safe only when this transition adopted the source buckets that
        # the builder will expose to Queue, or when an unchanged authoritative
        # local final explicitly revalidated that pair.
        setter_unknown_local = getattr(model_builder, "set_unknown_local_path_pair_ids", None)
        remote_refresh = self.__remote_refresh_overlay
        if (progressive_mode and joint_reconciler is not None
                and callable(setter_unknown_local) and (progressive_scan_event_arrived or remote_refresh.has_rechecks())):
            with controller._Controller__model_lock, ExitStack() as scan_admission:
                wave = SourceSettlementWave(
                    progressive_scan_event_arrived, joint_unknown_local_ids, local_reconciled_before_ids,
                    local_noop_inventory_completion_ids, pair_source_adoptions, progressive_source_buckets_adopted,
                )
                scans = OverlayScans(
                    controller._Controller__local_scan_process, controller._Controller__remote_scan_process,
                    local_accumulator, getattr(controller, "_Controller__progressive_remote_scan_state", None),
                    getattr(controller, "_Controller__scan_authority_tokens", {}), latest_local_scan, latest_remote_scan,
                )
                publication = remote_refresh.settle(
                    progressive_unknown_before_event, wave, controller._Controller__path_pairs_by_id.keys(),
                    scans, scan_admission, recheck_seconds=self._REMOTE_OVERLAY_RECHECK_SECONDS,
                )
                overlay = publication.unknown
                unknown_overlay_changed = overlay != progressive_unknown_before_event
                progressive_unknown_after_event = set(overlay)
                if publication.retain_standing_local_progress and isinstance(model_builder, ModelBuilder):
                    model_builder.set_unknown_local_path_pair_ids(overlay, standing_local_progress_model=model)
                else:
                    setter_unknown_local(overlay)

        # A root is Queue-authoritative only after its exact source has been
        # adopted into the builder that owns the local bucket. Pair-level
        # unknown authority remains unchanged; healthy roots can advance while
        # an unreadable sibling keeps that pair overlaid as unknown.
        local_root_source_adopter = getattr(model_builder, "adopt_local_root_scan_sources", None)
        if callable(local_root_source_adopter):
            pending_local_addition = local_source_render.pending
            local_accumulator = getattr(controller, "_Controller__progressive_local_scan_state", None)
            # The root proof writer may also adopt regular sources. Exclude
            # the exact source already reserved by detached Local addition.
            proof_inputs = collect_local_root_sources(
                progressive_mode, local_accumulator,
                pending_local_addition.file_id if pending_local_addition is not None else None,
            )
            local_root_sources = proof_inputs.sources

            def adopt_local_root_sources() -> None:
                if type(model_builder) is ModelBuilder and proof_inputs.input_known and \
                        isinstance(local_accumulator, _ProgressiveScanAccumulator):
                    model_builder.adopt_local_root_scan_sources(
                        local_root_sources, completed_pair_token=local_accumulator.completed_pair_token,
                    )
                else:
                    local_root_source_adopter(local_root_sources)

            try:
                with controller._Controller__model_lock:
                    _run_local_root_proof_writer(
                        controller, model_builder, "adopt_local_root_scan_sources", proof_inputs.route,
                        adopt_local_root_sources,
                        target_ids=lambda: diagnostic_target_root_ids(
                            local_root_sources.keys(), root_proof=True,
                            current_active_ids=completion_poll.active,
                        ),
                        input_sources=local_root_sources if proof_inputs.input_known else None,
                        input_presence="absent" if proof_inputs.input_known else "unknown",
                    )
            except Exception:
                # Failed source adoption must not publish Queue proof or fail
                # the ordinary model-update cycle.
                local_root_source_adoption_succeeded = False
                controller.logger.debug("Ignoring local root source adoption failure", exc_info=True)
            else:
                local_root_source_adoption_succeeded = True
            if progressive_mode and local_root_source_adoption_succeeded:
                _record_selected_root_scan_join(
                    controller, latest_local_scan, side="local",
                    pending_targets=pending_completions.snapshot().entries,
                    local_scan_mode="progressive", accepted_local_roots=local_root_sources,
                    local_source=model_builder.get_local_source_root,
                    selected_root_targets=current_local_scan_root_targets() if latest_local_scan is not None else (),
                )

        startup_recovery_gates = None
        if (latest_local_scan is not None or latest_remote_scan is not None) \
                and not controller._startup_recovery.complete:
            unrecovered_scopes = controller._startup_recovery.pending(enabled_path_pair_ids)
            is_path_pair_reconciled = getattr(controller, "is_path_pair_reconciled", None)

            def recovery_scope_gate(pair_id: Optional[str]) -> tuple[str, tuple[ScanToken | None, ScanToken | None] | None]:
                if not callable(is_path_pair_reconciled) or not is_path_pair_reconciled(pair_id):
                    return "pair_reconciliation", None
                if pair_id is None:
                    legacy_ready = remote_reconciliation_established and reconciliation_healthy and not remote_scan_failed
                    return ("ready" if legacy_ready else "legacy_remote_authority"), None
                tokens = []
                for side in ("local", "remote"):
                    process = getattr(controller, f"_Controller__{side}_scan_process")
                    token = self.__startup_scan_token(side, process, pair_id)
                    if isinstance(process, ScannerProcess) and token is None:
                        return f"{side}_scan_generation", None
                    tokens.append(token)
                return "ready", (tokens[0], tokens[1])

            recovery_scopes = {}
            startup_recovery_gates = Counter()
            for pair_id in unrecovered_scopes:
                gate, tokens = recovery_scope_gate(pair_id)
                if gate == "pair_reconciliation" and self.__request_startup_local_refresh(pair_id, model_builder):
                    gate = "local_refresh_requested"
                startup_recovery_gates[gate] += 1
                if gate == "ready":
                    recovery_scopes[pair_id] = tokens
            if recovery_scopes:
                self.__request_startup_recovery(
                    list(model_builder.remote_source_roots_snapshot(set(recovery_scopes))),
                    recovery_scopes,
                )

        # Publish only after the selected sources, safety overlay, and exact
        # Local root proof have settled for this wave.
        published_scan = publish_settled_scan(
            controller, scan_publication_before,
            SettledScanWave(
                latest_local_scan, latest_remote_scan, scan,
                progressive_unknown_after_event if progressive_mode else None,
                local_noop_inventory_completion_ids,
            ),
            ScanModelCommit(
                detached_local="adopted" if added_local_source_pair is not None else
                "pending" if local_source_render_waiting else "unchanged",
                pair="adopted" if authoritative_pair_delta_applied else
                "candidate" if authoritative_pair_candidate is not None else "unchanged",
                sources_adopted=progressive_source_buckets_adopted,
                model="full" if build_route.required else "partial" if progressive_delta_applied else "unchanged",
                pair_fallback=authoritative_pair_fallback_reason is not None,
                active_rejection="authorization" if delta.requires_full_build else
                "progress" if delta.rejected else "none",
                staged_pair=bool(authoritative_pair_delta_staged_count),
            ),
            legacy_model=model,
        )
        if published_scan is not None:
            standing_snapshot = published_scan.snapshot
            settled = published_scan.decision
            scan_authority_snapshot_changed = published_scan.changed
            with suppress(Exception):
                self.__scan_publication_trace.record(
                    controller, latest_local_scan, latest_remote_scan, standing_snapshot,
                    effective_local_reconciled_ids=published_scan.effective_local_reconciled,
                    builder_unknown_local_ids=published_scan.unknown_local,
                    remote_scoped_snapshot=remote_scoped_snapshot,
                    remote_filtered_snapshot=remote_filtered_snapshot,
                    progressive_delta_keys=progressive_joint_delta_keys,
                    reconciled_remote_roots=joint_remote_files,
                    model_builder=model_builder,
                    statuses=StatusPublication(
                        raw_statuses=raw_lftp_statuses,
                        filtered_statuses=post_filter_lftp_statuses,
                        consumed_statuses=lftp_statuses,
                        raw_status_id_counts=raw_status_id_counts,
                        active_status_file_ids=active_status_file_ids,
                        malformed_status_file_ids=controller._Controller__malformed_status_only_file_ids,
                        status_source=intake.source,
                        status_fresh=lftp_status_snapshot_fresh,
                        status_healthy=lftp_status_poll_healthy,
                        poll_correlation=getattr(self, "_ModelUpdater__progress_lineage_correlation", None),
                    ),
                )
            authority_publication_recorder = getattr(
                controller, "_record_authority_handoff_publication", None,
            )
            if standing_snapshot.get("final") is True and \
                    callable(authority_publication_recorder) and \
                    update_timing._controller_breadcrumb_effectively_enabled(
                        controller, "queue.authority", "info",
                    ):
                local_coverage = local_reconciled_ids
                if not isinstance(local_coverage, (set, frozenset)):
                    local_coverage = getattr(
                        controller, "_Controller__reconciled_local_path_pair_ids", (),
                    )
                remote_coverage = remote_reconciled_ids
                if not isinstance(remote_coverage, (set, frozenset)):
                    remote_coverage = getattr(
                        controller, "_Controller__reconciled_remote_path_pair_ids", (),
                    )
                try:
                    covered_path_pair_ids = frozenset(local_coverage).intersection(remote_coverage)
                except (TypeError, ValueError):
                    covered_path_pair_ids = frozenset()
                try:
                    authority_publication_recorder(
                        dict(standing_snapshot),
                        covered_path_pair_ids=covered_path_pair_ids,
                    )
                except Exception:
                    with suppress(Exception):
                        controller.logger.debug(
                            "Ignoring Queue authority publication breadcrumb failure", exc_info=True,
                        )
            if scan_adoption_trace_enabled and (
                    build_route is BuildRoute.FULL or authoritative_pair_delta_applied
                    or progressive_source_buckets_adopted
            ):
                try:
                    root_sampler = getattr(model_builder, "local_source_root_sample", None)
                    builder_roots = root_sampler(_SCAN_ADOPTION_TRACE_ROOT_SAMPLE_LIMIT) \
                        if callable(root_sampler) else ()
                    with controller._Controller__model_lock:
                        model_roots = tuple(islice(
                            controller._Controller__model.iter_files(),
                            _SCAN_ADOPTION_TRACE_ROOT_SAMPLE_LIMIT + 1,
                        ))
                    fast_path_rejection_reason = "active_delta" if delta.rejected else (
                        "pair_fallback" if settled.facts.pair_delta_fallback else None
                    )
                    _record_scan_adoption_breadcrumb(
                        controller,
                        local_scan_generation=standing_snapshot["local_scan_generation"],
                        local_scan_final=standing_snapshot["final"],
                        local_scan_healthy=(not local_scan_failed if local_scan_new_authority else None),
                        phase="published",
                        builder_roots=builder_roots,
                        model_roots=model_roots,
                        model_version=standing_snapshot["model_version"],
                        source_adoption="accepted_current" if local_scan_new_authority \
                        and settled.local.final and not local_scan_failed else "prior_authority",
                        publication_outcome=settled.outcome,
                        fast_path_rejection_reason=fast_path_rejection_reason,
                        local_scan_tick=current_local_scan_tick,
                    )
                except Exception:
                    with suppress(Exception):
                        controller.logger.debug("Ignoring scan adoption breadcrumb failure", exc_info=True)
            if update_timing._controller_breadcrumb_effectively_enabled(controller, "scan.authority", "info"):
                record_settled_scan_authority(
                    settled, standing_snapshot, local_result=latest_local_scan, remote_result=latest_remote_scan,
                    local_process=getattr(controller, "_Controller__local_scan_process", None),
                    remote_process=getattr(controller, "_Controller__remote_scan_process", None),
                    recovery_gates=startup_recovery_gates,
                    record=lambda **fields: controller._Controller__record_breadcrumb(**fields),
                    logger=getattr(controller, "logger", None),
                )
        inventory_revision_changed = (
            local_inventory_revision_before is not None
            and callable(inventory_revision_getter)
            and inventory_revision_getter() != local_inventory_revision_before
        )
        if (
            scan_authority_snapshot_changed or inventory_revision_changed or unknown_overlay_changed
        ) and not summary_notified:
            summary_notifier = getattr(controller, "notify_model_summary_changed", None)
            if callable(summary_notifier):
                with _ModelFinalizationBreadcrumbSpan(
                        controller, "summary_publication", lftp_status_poll_correlation,
                ):
                    summary_notifier()
                summary_notified = True

        # A mirror/directory job owns only its root lifecycle.  Its scanner
        # tree can nevertheless prove one staging leaf complete while another
        # child remains active.  Publish those leaves through the controller's
        # contained no-replace boundary without creating any root completion
        # marker or waiting for the directory job to retire.
        leaf_candidates = getattr(model_builder, "get_finalizable_staging_leaf_candidates", None)
        finalize_child = getattr(controller, "_finalize_staging_child", None)
        # A queued/running directory mirror can keep unrelated global
        # reconciliation work unhealthy. Child publication needs only the
        # exact Path Pair checks below; its scanner identity proof is already
        # independent of the root's presentation state.
        if callable(leaf_candidates) and callable(finalize_child):
            child_trace.epochs(
                scan_generation(latest_local_scan), scan_generation(latest_remote_scan),
                getattr(controller, "_Controller__progress_publication_epoch", None),
            )
            active_leaf_transfers = active_child_transfers(raw_lftp_statuses)
            omitted = child_trace.gates(
                getattr(model_builder, "get_finalizable_staging_leaf_candidate_reason", None),
                active_leaf_transfers, lambda: controller._pending_completions.snapshot().entries,
                source=intake.source if intake.source in _COMPLETION_GATE_LFTP_SOURCES else "unknown",
                fresh=bool(lftp_status_snapshot_fresh), healthy=bool(lftp_status_poll_healthy),
            )
            candidates = ChildCandidates.read(leaf_candidates, active_leaf_transfers)
            child_trace.discovery(candidates.reason, candidates.observed, len(candidates.file_ids), omitted)
            proof = getattr(controller, "_child_placement_source_proof", None)
            self.__children.dispatch(
                candidates, finalize_child, pairs=getattr(controller, "_Controller__path_pairs_by_id", ()),
                proof=proof if callable(proof) and isinstance(controller._Controller__local_scan_process, ScannerProcess) else None,
                reconciled=lambda pair: (
                    pair in controller._Controller__reconciled_local_path_pair_ids,
                    pair in controller._Controller__reconciled_remote_path_pair_ids,
                ),
                resume=getattr(controller, "_has_retired_child_resume_route", None),
                prune=getattr(controller, "_prune_child_finalization_retry_state", None),
                stopped=getattr(controller, "_Controller__is_explicitly_stopped", None), trace=child_trace,
            )
        persisted_floors_getter = getattr(model_builder, "persisted_display_progress_floors", None)
        if callable(persisted_floors_getter):
            # This is intentionally a presentation handoff only.  Harvesting
            # current running sidecar-backed snapshots naturally clears a
            # floor on Stop, terminal completion, sidecar reset, or a new
            # source identity without granting any lifecycle authority.
            current_display_floors = persisted_floors_getter()
            if isinstance(current_display_floors, dict):
                controller._Controller__persist.display_progress_floors = current_display_floors
        self._checkpoint_ownership.stage(
            _checkpoint_scope(controller), post_filter_lftp_statuses, raw_status_id_counts,
            lftp_status_publication_epoch, intake.source, accepted_status_snapshot,
        )
        selected = private_observation.terminal_target()
        if selected is not None:
            with private_observation.observe_phase(selected[0], "terminal_retained_sources"):
                with controller._Controller__model_lock:
                    snapshot = private_observation.retained_snapshot(
                        controller._Controller__model, getattr(controller, "_model_file_page_record_with_overlay", None),
                        model_builder.retained_path_pair_sources, selected,
                    )
                private_observation.record_retained(selected[0], snapshot, latest_local_scan, latest_remote_scan)
        return added_local_source_pair is not None or build_route.required or progressive_delta_applied or authoritative_pair_delta_applied or \
            delta.applied
