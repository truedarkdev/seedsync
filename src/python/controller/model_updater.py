# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Coordinate scanner, transfer and publication work for one model update."""

from __future__ import annotations

from contextlib import ExitStack, suppress
from dataclasses import replace

import json
import time
from collections import Counter
from functools import partial
from types import SimpleNamespace
from datetime import datetime, timedelta
from typing import Callable, Iterable, Mapping, Optional, TYPE_CHECKING, cast

from common import native_poll
from common.breadcrumb_trace import opaque_trace_correlation
from common.breadcrumb_trace import safe_lftp_poll_correlation as _safe_lftp_status_poll_correlation
from common.root_progress_trace import (
    duration_bucket,
    root_progress_tracer,
)
from common.performance_diagnostics import (
    StageTimer,
    DURATION_MODEL_UPDATE_BUILD_FINALIZATION,
    DURATION_MODEL_UPDATE_BUILDER_SYNC,
    DURATION_MODEL_UPDATE_LIFECYCLE_MAINTENANCE,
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
from transfer.observation import requires_census, uses_checkpoint_files
from model.transfer import TransferExit, TransferKind, TransferStatus
from model import ActiveProgressOverlay, Model, ModelFile
from system import SystemFile

from .download_start_lifecycle import DownloadStartLifecycle
from .download_history import DownloadHistory
from .final_folder_presentation import final_presentation_sources, final_projection
from .transfer_lifecycle import read_lifecycle_epochs
from .scan.authority_state import scan_read
from .scan.access import ScanAccess
from . import private_observation, retirement_trace
from .retirement_trace import Outcome as RetirementOutcome
from .root_move_retries import RootMoveRetries
from .archive_trace import ArchiveTrace
from .child_reconciliation import ChildCandidates, ChildReconciliation
from .delete.auto_purge import AutoPurgeCandidates
from .completion_trace import CompletionTrace
from .child_trace import ChildTrace, ChildTraceHistory
from .queue_dispatch_registry import PendingQueueDispatch, QueueDispatchRegistry, pending_queue_observation
from .queue_file_check import check_unseen_file
from .pending_completion import PendingCompletions
from .stage_publication import request_final_move_scan
from .active_progress_trace import ActiveProgressTrace
from .measured_lock import DurationSpan as _ModelUpdateDurationSpan
from .transfer_progress_publication import (
    ProgressAuthority, ProgressPoll, ProgressPublication, healthy_mirror_sources,
)
from .peer_observation import observe_cached_build, observe_deferred_rebuild, observe_native_poll
from . import render_costs
from .transfer_poll import PollMembership, PollScope, QueueProjection, RunningOwners, idle_completions
from .extract.observations import ExtractionBatch, trace_results
from .final_folder_presentation import ChildScanWait, FinalFolderPresentationHolds
from .bounded_render import OrdinaryLocalAdditionRender
from .child_finalization import active_child_transfers
from .lftp_status_intake import (
    LFTP_STATUS_SOURCES as _COMPLETION_GATE_LFTP_SOURCES,
    LftpStatusIntake, LftpStatusObservation, LftpStatusPollRequest, LftpStatusState, observe_status_poll,
)
from .completion_retirement import (
    CompletionEntry, CompletionRetirement, CompletionSnapshotEviction, RetiredJobs, resolve_retired_jobs,
)
from .local_scan_sources import LocalScanToken
from .model_builder import ModelBuilder
from .pending_completion_floor import (
    CapturedCompletionFloor,
    PendingCompletionPublication as _PendingCompletionPublication,
    PendingFloorProvenance, completion_job_identity,
)
from .completion_floor_selection import select_floor
from .completion_floor_recovery import contradicted_floors
from .completion_gate import CompletionGate, CompletionPoll
from .checkpoint_ownership import CheckpointOwnership, CheckpointScope
from .scan import ScannerProcess, ScannerResult
from .scan.authority import ScanToken
from .scan.dispatch import prefer_moved_root, scan_retired_roots
from .scan.intake import (
    ActiveScanAdmission, adopt_active_scan,
    current_pair_scan_cohort, scan_session_token,
)
from .scan.progressive import _ProgressiveScanAccumulator
from .scan.active_demand import ActiveScanDemand
from .scan.trace_targets import (
    sample_update_roots,
)
from .scan.final_visibility import FinalMoveVisibility
from .scan.reconciliation import JointScanReconciler
from .scan.publication_trace import ScanPublicationTrace
from .scan.publication import (
    scan_generation,
)
from .scan.scanner_process import force_scan_with_caller
from .scan.settled_publication import ScanPublicationBaseline
from .scan.source_settlement import (
    RemoteRefreshOverlay,
)
from .persist_keys import model_marker_ids, model_marker_parts
from .collision_admission import CollisionAdmission
from .startup_resume import StartupStageBinding, StartupStageReads
from .placement_completion import MoveBinding

from . import update_timing
from .automatic_placement import (
    _current_final_presentation_binding,
    move_publication_binding, _pending_regular_proof_current, regular_authority,
)
from .progress_observation import (
    observe_file_check,
    _active_delta_poll_decision_diagnostics,
    _active_delta_rejection_trace_enabled, _active_delta_status_count_bucket,
    record_poll_consumption, record_private_poll, _pending_queue_attempts, _record_lftp_poll_join_breadcrumb, _record_lftp_status_breadcrumb,
    _record_lftp_status_membership_transition, _record_pending_queue_overlay_publications,
    _record_progress_lineage, _record_progress_lineage_summary,
)
from .scan_drain import (
    _ensure_progressive_scan_state, _retire_failed_local_scan_absences,
)
from .scan_observation import (
    _record_active_scan_adoption_join,
    _sample_pre_poll_active_scan_targets,
)
from .update_timing import _ModelFinalizationBreadcrumbSpan

from .update_scans import FolderPublication, UpdateScans, reconcile_scans
from .transfer_update import AuxiliaryResults, PollObservations, PollTraceInputs, TransferRows, TransferUpdate
from .scan_observation import record_scan_result_attribution
from .source_update import adopt_sources
from .render_choice import RebuildEvidence, select_render
from .render_progress import RenderProgress, RenderSuperseded
from .queue_render import QueuePollReady

from .render_choice import RenderChoice
from .build_route import BuildRoute
from .candidate_publication import CandidatePublication, PublicationRetry, clear_floor
from .retirement_history import RetirementHistory
from .omitted_stage import needs_stage_display
from .pending_observation import PendingObservation
from .render_observation import RenderObservation
from .candidate_publication import _filter_actionable_move_retry_ids
from .candidate_diff import publish_candidate, finish_adoption
from .scan_commit import publish_scan, settle_sources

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


def _checkpoint_scope(controller: object, *, read_generation: bool = True) -> CheckpointScope:
    scanner = controller._Controller__active_scan_process
    status = controller._lftp_status
    return CheckpointScope(
        getattr(scanner, "session_token", None), getattr(scanner, "generation", None) if read_generation else None,
        getattr(controller, "_Controller__progress_publication_epoch", 0),
        read_lifecycle_epochs(controller), status.expires_at, status.retry_active,
        datetime.now(), controller._Controller__prev_downloading_file_names,
        controller._Controller__malformed_status_only_file_ids, getattr(controller, "_Controller__is_explicitly_stopped", None),
    )
_MODEL_REBUILD_REASON_COUNTERS = {
    MODEL_REBUILD_REASON_TERMINALIZABLE_COLLISION: "model_rebuild_terminalizable_collision",
    MODEL_REBUILD_REASON_MOVE_RETRY_DUE: "model_rebuild_move_retry_due",
    MODEL_REBUILD_REASON_COLLISION_RETRY: "model_rebuild_collision_retry",
    MODEL_REBUILD_REASON_DEFERRED_MOVE_PENDING: "model_rebuild_deferred_move_pending",
}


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
        self.__publication_retry = PublicationRetry(controller)
        self.__retirement_history = RetirementHistory(getattr(controller, "wake_process", None))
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

    def saved_folder_scan_authority(
            self, pair_id: Optional[str], file: ModelFile | None = None,
    ) -> tuple[object, ...] | None:
        controller = self._controller
        local, local_session, remote, remote_session = self.saved_folder_scan_sessions()
        if not controller.scans.reconciled(pair_id):
            # A complete, current root proof covers both Stage and Final.
            # Neither a partial sibling nor a stale pair-wide cache can supply it.
            if (pair_id is None or file is None or file.path_pair_id != pair_id
                    or self.__startup_scan_token("remote", remote, pair_id) is None
                    or not controller.scans.has_proof(file)):
                return None
            return local, local_session, remote, remote_session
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
                or getattr(getattr(controller, "_path_pair_refresh", None), "requested", False)):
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
            eligible = controller.scans.reconciled(pair_id) and (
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
            path, getattr(getattr(controller, "_path_pair_refresh", None), "generation", None),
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
        if pair_id is None or pair_id not in scan_read(controller, "remote", "_Controller__reconciled_remote_path_pair_ids", ()) or \
                pair_id not in builder.unknown_local_path_pair_ids_snapshot():
            return False
        local = controller._Controller__local_scan_process
        remote = controller._Controller__remote_scan_process
        if not isinstance(local, ScannerProcess) or not isinstance(remote, ScannerProcess):
            return False
        tokens = scan_read(controller, "tokens", "_Controller__scan_authority_tokens", {})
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
        if pair_id not in scan_read(controller, "local", "_Controller__reconciled_local_path_pair_ids", ()) or \
                pair_id not in scan_read(controller, "remote", "_Controller__reconciled_remote_path_pair_ids", ()):
            return None
        tokens = scan_read(controller, "tokens", "_Controller__scan_authority_tokens", {})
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
            TransferKind.SEGMENTED.value: "pget",
            TransferKind.STREAM.value: "get",
            TransferKind.FOLDER_WORK.value: "mirror",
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
            completed_at: Optional[datetime] = None, *, child_path: str | None = None,
            child_current: Callable[[], bool] | None = None,
    ) -> None:
        """Commit or cancel exactly one local-root physical move attempt."""
        accumulator = _ensure_progressive_scan_state(self._controller, "local")
        accumulator.finish_root_invalidation(path_pair_id, root_name, token, mutated, completed_at, child_path=child_path)
        if mutated and completed_at is not None and path_pair_id:
            prefer_moved_root(getattr(self._controller, "_Controller__local_scan_process", None), path_pair_id,
                              root_name, accumulator, token if child_path is None else None)
        # A private copy can settle directly in dispatch without a native
        # rename worker. Its exact epoch and published receipt own the same
        # scan handoff, but an uncertain mutation must never supply one.
        session = accumulator.session_token
        if (mutated and completed_at is not None and child_path and child_current is not None and path_pair_id
                and session and accumulator.committed_root_move(path_pair_id, root_name, token) is not None):
            builder = self._controller._Controller__model_builder
            root_id = ModelFile.build_file_id(root_name, path_pair_id)
            child_id = ModelFile.build_file_id(child_path, path_pair_id)
            remote = builder.get_remote_source_root(root_id)

            def current() -> bool:
                return (child_current() and remote is not None and builder.get_remote_source_root(root_id) is remote
                        and self._completed_folder_move_binding(child_id, path_pair_id) is not None)

            self.await_native_child_scan(path_pair_id, root_name, child_path, session, token, current)

    def await_native_child_scan(
            self, pair_id: str, root: str, child: str, session: str, token: int, current: Callable[[], bool],
    ) -> None:
        scans = _ensure_progressive_scan_state(self._controller, "local")
        if scans.session_token == session:
            scans.bind_completed_child(pair_id, root, token, child)
        remote = self._controller._Controller__model_builder.get_remote_source_root(ModelFile.build_file_id(root, pair_id))
        self.__final_folder_presentations.await_child_scan(
            pair_id, root, ChildScanWait(session, token, child, current, remote=remote), scans,
        )
        access = getattr(self._controller, "scans", None)
        if scans.session_token == session and isinstance(access, ScanAccess):
            # The normal successor still covers the move if the optional
            # directory reader cannot start after publication.
            try:
                access.refresh_after_child(pair_id, root, just_placed=True)
            except Exception:
                self._controller.logger.warning("Could not request an early scan after placing a child", exc_info=True)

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

    _clear_pending_completion_progress_floor = staticmethod(clear_floor)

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

        selected = select_floor(
            file_id, retired_job_identity, overlay,
            overlay_identities.get(file_id) if isinstance(overlay, ActiveProgressOverlay) else None,
            reader if callable(reader) else None,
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
        self, statuses: Iterable[TransferStatus],
        poll_correlation: Optional[str] = None,
    ) -> None:
        """Drop a retired floor when a distinct active LFTP identity returns."""
        controller = self._controller
        if not isinstance(statuses, (list, tuple)):
            statuses = tuple(statuses)
        final_sources = final_presentation_sources(controller)
        if final_sources:
            owners = [status for status in statuses
                      if status.state in (TransferStatus.State.QUEUED, TransferStatus.State.RUNNING)]
            exact_ids = {getattr(status, "file_id", None) for status in owners}
            unscoped_names = {getattr(status, "name", None) for status in owners
                              if getattr(status, "path_pair_id", None) is None}
            final_sources.transfer_takeover(exact_ids, unscoped_names)
        progress = controller._Controller__pending_completion_progress
        pending = controller._pending_completions
        for status in statuses:
            if status.state not in (TransferStatus.State.QUEUED, TransferStatus.State.RUNNING):
                continue
            file_id = getattr(status, "file_id", None)
            pending.regular.take_over(file_id, status.id)
            if not isinstance(file_id, str) or file_id not in pending:
                continue
            pending.folders.discard(file_id)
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
        try:
            for file_id, status in statuses_by_file_id.items():
                if not isinstance(file_id, str) or getattr(status, "state", None) not in (
                        TransferStatus.State.QUEUED, TransferStatus.State.RUNNING,
                ):
                    continue
                status_id = getattr(status, "id", None)
                status_type = getattr(getattr(status, "type", None), "value", None)
                if type(status_id) is not int or status_id < 0 or \
                        not isinstance(status_type, str) or not status_type:
                    continue
                revoke(file_id, (status_id, status_type))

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
                    final_projection(controller, "model_markers", "_final_move_succeeded_files_for_model")(),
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
        exits: tuple[TransferExit, ...] = (),
        absence_proven: bool = True,
    ) -> CompletionSnapshotEviction | None:
        controller = self._controller
        retirement = CompletionRetirement(
            controller._Controller__prev_downloading_file_names, current_downloading_file_names,
            retired_queue_dispatches or (), exits=exits, owners=retired_job_identities,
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

        if not should_process_completion_detection or not poll_authoritative or not absence_proven:
            for entry in sorted(retirement.missing, key=_completion_entry_sort_key):
                record_decision(entry, RetirementOutcome.BLOCKED)
            if not should_process_completion_detection or not poll_authoritative:
                return None
            retirement.retain_unobserved()

        for entry in sorted(retirement.continuing, key=_completion_entry_sort_key):
            record_decision(entry, RetirementOutcome.RUNNING)
        stopped, pending = retirement.select(
            lambda name, pair: controller._Controller__is_explicitly_stopped(name, pair),
        )
        for entry in sorted(stopped, key=_completion_entry_sort_key):
            record_decision(entry, RetirementOutcome.STOPPED)
        deferred_snapshot_eviction = None
        if pending:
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
            completions = controller._pending_completions
            completions.register_retirements(pending, exits=exits)
            local_process = getattr(controller, "_Controller__local_scan_process", None)
            # Exact retired job authority is independent of whether a UI floor
            # or overlay happened to be available at this transition.
            if poll_authoritative and poll_snapshot_fresh and poll_healthy and poll_source == "fresh_healthy":
                for (name, pair_id, _), file_id in pending.items():
                    binding = move_publication_binding(controller, file_id, pair_id)
                    completions.folders.retire(
                        file_id, name, pair_id, retired_jobs.get(file_id), local_process, binding,
                        remote_scans=getattr(controller, "_Controller__progressive_remote_scan_state", None),
                        builder=getattr(controller, "_Controller__model_builder", None),
                    )
                    completions.regular.retire(
                        file_id, name, pair_id, retired_jobs.get(file_id), binding, local_process=local_process,
                    )
            live_model = getattr(controller, "_Controller__model", None)
            overlay_snapshot_reader = getattr(live_model, "active_progress_overlays_snapshot", None)
            live_overlay_snapshot: dict[str, ActiveProgressOverlay] = {}
            live_overlay_identity_snapshot: dict[str, tuple[int, str]] = {}
            if callable(overlay_snapshot_reader):
                try:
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
            scan_retired_roots(local_process, pending)
        controller._Controller__prev_downloading_file_names = retirement.current
        return deferred_snapshot_eviction

    def _force_active_scan_for_stoppability(
        self,
        active_file_names: list[tuple[str, Optional[str], Optional[str]]],
        latest_active_scan: object = None,
        now: Optional[datetime] = None,
    ) -> None:
        controller = self._controller
        backend = getattr(controller, "_Controller__lftp", None)
        active = set() if not uses_checkpoint_files(backend) else {
            ModelFile.build_file_id(name, pair) for name, pair, _ in active_file_names
        }
        controller._active_demand.check_stoppability(
            active, latest_active_scan if active else None, getattr(controller, "_Controller__model", None),
            lambda: controller._Controller__active_scan_process.force_scan(), now or datetime.now(),
        )

    def start_history(self, config: str | None) -> None:
        """Discover pre-existing attempts before starting the runtime workers."""
        self.__retirement_history.start(config, self._controller.wake_process)

    def close(self) -> None:
        self.startup_stage_reads.close()
        self.__retirement_history.close()

    def update(self) -> None:
        """Run one model refresh bracketed by the optional trace cycle."""
        controller = self._controller
        child_trace = ChildTrace(
            self.__child_history, getattr(getattr(controller, "_Controller__context", None), "breadcrumb_trace", None),
            getattr(getattr(controller, "events", None), "record", None), self.__trace_emitter,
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
        # The controller is the sole writer. Storage workers request decisions
        # at turn boundaries and readers retain complete published snapshots.
        try:
            build_triggered = self._update_once(child_trace=child_trace)
            update_succeeded = True
        finally:
            if not update_succeeded and isinstance(model_builder, ModelBuilder):
                model_builder.finish_local_inventory_denials()
            self._checkpoint_ownership.finish(update_succeeded)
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
                self.__active_progress_trace.finish(
                    getattr(self._controller, "_Controller__model"),
                    getattr(self._controller, "_Controller__progress_publication_epoch", None), succeeded,
                )
            except Exception:
                pass
            stage_timer.finish()

    def _ingest_status(self, scan_wave: UpdateScans) -> tuple[TransferUpdate, AuxiliaryResults]:
        controller = self._controller
        state, builder = controller._lftp_status, controller._Controller__model_builder
        model, pending = controller._Controller__model, controller._pending_completions
        scope = self._capture_poll_scope(state)
        request = self._request_status(scan_wave, state)
        initial = PollTraceInputs(False, [], False, {})
        with suppress(Exception):
            initial = self._observe_poll_request(scope, scan_wave, request, builder)
        intake = self._read_status(scope, request, state, builder)
        correlation = record_poll_consumption(controller, model, intake)
        self.__progress_lineage_correlation = correlation
        auxiliary = self._take_auxiliary_results()
        membership = PollMembership.capture(intake, state.can_observe_absence(intake, scope.epoch))
        previous = set(controller._Controller__malformed_status_only_file_ids)
        filtered = self._filter_status(scope, scan_wave, membership, previous, builder)
        observations = self._observe_status(scope, scan_wave, membership, filtered, previous,
                                            initial, correlation, request.due, pending)
        progress = self._progress_publication(scope, membership, filtered, correlation, model, pending, builder)
        projection = self._project_queue(scope, membership, filtered, correlation, builder, state,
                                         final=scan_wave.result.plan.final)
        owners = RunningOwners.compare(intake.rows, projection.consumed, scope.previous)
        retired, evictions = self._retire_jobs(
            scope, membership, filtered, projection, owners, progress, correlation, scan_wave.drain.active, builder,
        )
        with suppress(Exception):
            observe_native_poll(controller, scope, membership)
        controller._Controller__active_downloading_file_names = owners.visible
        if controller._Controller__malformed_status_only_file_ids != previous:
            state.refresh_at()
        if auxiliary.extraction.statuses is not None:
            controller._Controller__active_extracting_file_names = auxiliary.extraction.active(
                lambda pair: controller._Controller__get_path_pair(pair))
        with suppress(Exception):
            self._observe_active_jobs(intake, projection, state)
        released = self._schedule_active_scan(scan_wave, pending)
        if released or needs_stage_display(state, intake, scope.epoch, model):
            diagnostics = getattr(getattr(controller, "_Controller__context", None), "performance_diagnostics", None)
            _request_model_rebuild(builder, diagnostics, MODEL_REBUILD_REASON_DEFERRED_MOVE_PENDING)
            observe_deferred_rebuild(controller, scope.epoch, intake, regular_release=released, omitted_stage=not released)
        rows = TransferRows(intake, scope.epoch, scope.active, membership.index, membership.counts,
                            set(membership.index), filtered, projection.displayed, projection.consumed)
        return TransferUpdate(rows, progress, retired, projection.folders, evictions,
                              intake.recovered, observations), auxiliary

    def _capture_poll_scope(self, state: LftpStatusState) -> PollScope:
        controller = self._controller
        epoch = getattr(controller, "_Controller__progress_publication_epoch", 0)
        return PollScope.capture(epoch, state.known_rows(epoch),
                                 controller._Controller__active_downloading_file_names,
                                 controller._Controller__prev_downloading_file_names)

    def _request_status(self, scan_wave: UpdateScans, status_state: LftpStatusState) -> LftpStatusPollRequest:
        controller = self._controller
        now = datetime.now()
        current_lftp_status_poll_healthy = getattr(controller._Controller__lftp, "last_status_poll_healthy", True)
        active_scan_poll_wakeup = controller._active_demand.needs_status(
            scan_wave.drain.active, idle=status_state.idle_authoritative, retry=status_state.retry_active,
        )
        take_manual_refresh = getattr(controller, "take_manual_retry_status_refresh", None)
        manual_refresh_due = callable(take_manual_refresh) and take_manual_refresh(now) is True
        return status_state.request(
            now, manual_refresh=manual_refresh_due, scan_wake=active_scan_poll_wakeup,
            backend_healthy=current_lftp_status_poll_healthy,
        )

    def _read_status(self, scope: PollScope, request: LftpStatusPollRequest,
                     status_state: LftpStatusState, builder: ModelBuilder) -> LftpStatusIntake:
        controller = self._controller
        observation = LftpStatusObservation("not_due")
        if request.due:
            observation = observe_status_poll(
                controller._get_lftp_status_snapshot, datetime.now,
                verify_native_empty=controller._has_current_complete_lftp_membership
                if requires_census(controller._Controller__lftp) else None,
            )
            if observation.error is not None:
                controller.logger.warning("Caught transfer backend error: {}".format(str(observation.error)))
                observation = observation._replace(finished_at=datetime.now())

        # Native status consumption may settle an operation. Bind retry to the epoch after that handoff.
        dispatches = getattr(controller, "_Controller__pending_queues", None)
        awaiting_file = (observation.completed and not observation.polled_rows
                         and isinstance(dispatches, QueueDispatchRegistry)
                         and any(item.awaiting_file for item in dispatches.values()))
        intake = status_state.consume(
            observation, scope.epoch, awaiting_file=awaiting_file,
            current_epoch=getattr(controller, "_Controller__progress_publication_epoch", 0),
            is_stopped=getattr(controller, "_Controller__is_explicitly_stopped", None),
        )
        if intake.observation.kind == "healthy":
            # A Remote replacement changes the admitted source reference even if the rendered root matches.
            self.__healthy_mirror_sources = healthy_mirror_sources(
                intake.rows, builder.get_remote_source_root,
            ) if isinstance(builder, ModelBuilder) else {}
            if not intake.rows and scope.active:
                controller._active_demand.await_status(scope.active)

        if intake.observation.settled:
            accept_display_status = getattr(getattr(controller, "stop_display", None), "accept_status", None)
            if callable(accept_display_status):
                accept_display_status(intake.rows if intake.source == "fresh_healthy" else None)
        return intake

    def _take_auxiliary_results(self) -> AuxiliaryResults:
        controller = self._controller
        latest_extract_statuses = controller.extract_process.pop_latest_statuses()
        latest_validation_statuses = controller.validate_process.pop_latest_statuses()

        extraction = ExtractionBatch.observe(
            latest_extract_statuses, controller.extract_process.pop_completed(), controller.extract_process.pop_failed(),
        )
        return AuxiliaryResults(extraction, latest_validation_statuses)

    def witnessed_queue_peer(self, peer: ModelFile) -> bool:
        """Only preserve a measured temporary peer; grant no Local scan or action authority."""
        controller = self._controller
        builder = controller._Controller__model_builder
        state = controller._lftp_status
        key = peer.file_id
        epoch = controller._Controller__progress_publication_epoch
        receipt = state.origin(epoch)
        if (type(builder) is not ModelBuilder or peer.is_dir or not peer.is_stoppable
                or receipt is None or not receipt.complete or receipt.unobserved or receipt.exits
                or state.healthy_lease != (state.expires_at, epoch) or key in controller._pending_completions
                or builder.get_local_source_root(key) is not None or not controller.scans.remote_covered(peer)
                or controller.scans.resume_blocked(peer.path_pair_id, peer.full_path)
                or controller.scans.awaiting_local_scan(peer)):
            return False
        stage = builder.get_active_source_root(key)
        if stage is None or not stage.active_stat_witness or stage.active_stat_witness[3:] != (1, "temporary_ctime"):
            return False
        row = builder.get_lftp_status(key)
        rows = [item for item in receipt.statuses if item.file_id == key]
        if (row is None or row.type is not TransferKind.SEGMENTED
                or len(rows) != 1 or rows[0] is not row
                or not self._continues_regular_counter(row, True)):
            return False
        model = controller._Controller__model
        overlay = model.active_progress_overlay(key)
        count = row.total_transfer_state.size_local
        return (overlay is not None and type(count) is int and type(overlay.transferred_size) is int
                and count < overlay.transferred_size == peer.transferred_size
                and model.published_file_job_identity(key) == (row.id, row.type.value)
                and builder.preview_regular(row, row, model.get_file(key), retained=overlay))

    def carry_queue_checkpoints(self, target: ModelFile, previous_epoch: int) -> None:
        controller = self._controller
        self._checkpoint_ownership.carry_queue_peers(
            target, controller._Controller__model, controller._placement_paths,
            _checkpoint_scope(controller, read_generation=False), controller._lftp_status.rows or (), previous_epoch,
        )

    def _filter_status(self, scope: PollScope, scan_wave: UpdateScans, membership: PollMembership,
                       previous: set[str], builder: ModelBuilder) -> list[TransferStatus]:
        controller = self._controller
        malformed = controller._Controller__malformed_status_only_file_ids
        if scan_wave.drain.active is not None:
            malformed.update(scan_wave.drain.active.malformed_status_only_file_ids)
        if membership.duplicates:
            evict = getattr(builder, "evict_ambiguous_lftp_status_snapshots", None)
            if callable(evict):
                evict(membership.duplicates)
        intake = membership.intake
        if intake.accepted_snapshot and membership.complete:
            malformed.intersection_update(membership.index)
        owners = self._checkpoint_ownership.reconcile(
            _checkpoint_scope(controller, read_generation=scan_wave.drain.active is not None),
            scope.prior, membership.index, previous,
            scan_wave.drain.active, intake.source, intake.accepted_snapshot,
        )
        return membership.filter(malformed, owners)

    def _progress_publication(self, scope: PollScope, membership: PollMembership, filtered: list[TransferStatus],
                              correlation: str | None, model: Model, pending_completions: PendingCompletions,
                              builder: ModelBuilder) -> ProgressPublication:
        controller = self._controller
        state, intake = controller._lftp_status, membership.intake
        completion_progress = controller._Controller__pending_completion_progress
        return ProgressPublication(
            model,
            ProgressPoll(intake, state, scope.epoch, membership.index,
                         filtered, scope.prior, self.__healthy_mirror_sources),
            ProgressAuthority(
                current_model=lambda: controller._Controller__model is model and getattr(
                    getattr(controller, "_transfer_settings", None), "awaiting_invalidation", False,
                ) is not True,
                read_epoch=lambda default: getattr(controller, "_Controller__progress_publication_epoch", default),
                root_epoch=lambda file_id: read_lifecycle_epochs(controller).get(file_id, 0),
                stopped=getattr(controller, "_Controller__is_explicitly_stopped", lambda name, pair: False),
                ordinary_peers=getattr(getattr(controller, "stop_display", None), "overlays", None),
                refresh_owners=getattr(getattr(controller, "path_refresh", None), "owners", None),
                refresh_command_targets=getattr(getattr(controller, "command_targets", None), "refresh", None),
                witnessed=getattr(builder, "owns_folder_progress", None),
            ),
            pending=pending_completions, floors=completion_progress,
            clear_floor=partial(self._clear_pending_completion_progress_floor, controller),
            trace=self.completion_trace, poll_correlation=correlation,
        )

    def _project_queue(self, scope: PollScope, membership: PollMembership, filtered: list[TransferStatus],
                       correlation: str | None, builder: ModelBuilder, state: LftpStatusState, *, final: bool) -> QueueProjection:
        controller = self._controller
        exits = membership.exits(state.origin(scope.epoch))
        dispatches = getattr(controller, "_Controller__pending_queues", None)
        if exits and isinstance(dispatches, QueueDispatchRegistry):
            exits = dispatches.accept_exits(exits)
        overlay = getattr(controller, "_lftp_statuses_with_pending_dispatches", None)
        shown = cast(list[TransferStatus], overlay(filtered)) if callable(overlay) else filtered
        with suppress(Exception):
            _record_pending_queue_overlay_publications(controller, filtered, shown)
        folders: set[str] = set()
        handoffs: set[CompletionEntry] = set()
        if membership.intake.fresh_healthy:
            handoffs = self._settle_queues(membership, filtered, correlation, folders, builder, state)
            starts = getattr(controller, "download_starts", None)
            history = getattr(controller, "download_history", None)
            if isinstance(starts, DownloadStartLifecycle) and isinstance(history, DownloadHistory):
                starts.confirm_running(filtered, controller._Controller__model.get_file, history.started, controller.logger)
        projection = QueueProjection.select(filtered, shown, handoffs, folders, exits, final_scan=final)
        return projection._replace(consumed=state.include_unobserved(
            projection.consumed, scope.epoch, getattr(controller, "_Controller__malformed_status_only_file_ids", set()),
            getattr(controller, "_Controller__is_explicitly_stopped", lambda name, pair: False),
        ))

    def _settle_queues(self, membership: PollMembership, filtered: list[TransferStatus],
                       correlation: str | None, folders: set[str], builder: ModelBuilder,
                       state: LftpStatusState) -> set[CompletionEntry]:
        controller = self._controller
        reconcile = getattr(controller, "_reconcile_pending_queue_dispatches_from_fresh_status", None)
        if not callable(reconcile):
            return set()
        pending = cast(Mapping[str, PendingQueueDispatch], _pending_queue_attempts(controller))
        configured = getattr(controller, "_Controller__path_pairs_by_id", {})
        idle_pairs = membership.idle_peers(filtered, configured) if pending and filtered else frozenset[str]()

        def check_file(key: str, dispatch: PendingQueueDispatch) -> bool:
            completions = controller._pending_completions
            reason = check_unseen_file(
                key, dispatch, getattr(controller, "scans", None), builder, completions.regular,
                regular_authority(controller, completions), controller._Controller__is_explicitly_stopped,
            )
            observe_file_check(controller, key, dispatch.operation_sequence, reason)
            return reason == "verified"

        proven = None if filtered and not idle_pairs else idle_completions(
            membership, pending, getattr(getattr(controller, "scans", None), "reconciled", None),
            getattr(builder, "has_complete_local_coverage", None),
            getattr(builder, "has_verified_complete_staging_remote_identity", None), idle_pairs=idle_pairs,
            path_ready=controller.scans.path_ready if isinstance(getattr(controller, "scans", None), ScanAccess) else None,
            check_file=check_file,
        )
        result = reconcile(
            filtered, proven, diagnostic_statuses=membership.intake.rows,
            filtered_status_file_ids=getattr(controller, "_Controller__malformed_status_only_file_ids", set()),
            poll_correlation=correlation, retired_final_folder_file_ids=folders,
        )
        if pending and (not filtered or idle_pairs):
            delay, pairs = pending_queue_observation(
                pending.values(), transport_empty=not membership.intake.rows, now=time.monotonic(), idle_pairs=idle_pairs,
            )
            if not filtered:
                state.refresh_at(datetime.now() + timedelta(seconds=delay))
            for pair in pairs:
                force_scan_with_caller(controller._Controller__local_scan_process, pair, caller="queue_rescan")
        if not isinstance(result, set):
            return set()
        return {entry for entry in result if isinstance(entry, tuple) and len(entry) == 3 and isinstance(entry[0], str)}

    def _retire_jobs(self, scope: PollScope, membership: PollMembership, filtered: list[TransferStatus],
                     projection: QueueProjection, owners: RunningOwners, progress: ProgressPublication,
                     correlation: str | None, active_scan: object,
                     builder: ModelBuilder) -> tuple[RetiredJobs, CompletionSnapshotEviction | None]:
        controller, intake = self._controller, membership.intake
        snapshot_identity_reader = getattr(
            type(builder), "recent_live_transfer_snapshot_identities", None,
        )
        try:
            trace_retirement = self.completion_trace.enabled()
        except Exception:
            trace_retirement = False
        retired = resolve_retired_jobs(
            scope.previous | projection.handoffs,
            scope.prior,
            (lambda ids: builder.recent_live_transfer_snapshot_identities(ids))
            if callable(snapshot_identity_reader) else None,
            trace_sources=trace_retirement,
        )

        completion_status_membership_by_file_id = None
        if trace_retirement:
            with suppress(Exception):
                completion_status_membership_by_file_id = retirement_trace.status_membership(
                    scope.previous, owners.continuing,
                    intake.rows, filtered, projection.displayed,
                    _pending_queue_attempts(controller), membership.duplicates,
                )
        self._revoke_stale_model_published_provenance(
            progress.statuses,
        )
        completion_snapshot_evictions = self._handle_lftp_completion_detection(
            owners.continuing,
            intake.healthy or bool(projection.consumed),
            projection.handoffs,
            exits=projection.exits,
            absence_proven=membership.complete,
            defer_snapshot_eviction=True,
            retired_job_identities=retired.identities,
            retired_identity_resolution=retired.resolution,
            lftp_status_snapshot_fresh=intake.fresh,
            lftp_status_poll_healthy=intake.healthy,
            lftp_status_source=intake.source,
            lftp_status_poll_correlation=correlation,
            completion_status_membership_by_file_id=completion_status_membership_by_file_id,
            retired_identity_sources=retired.sources,
            latest_active_scan=active_scan,
        )
        self._clear_replaced_pending_completion_floors(
            intake.rows, poll_correlation=correlation,
        )
        return retired, completion_snapshot_evictions

    def _schedule_active_scan(self, scan_wave: UpdateScans, pending_completions: PendingCompletions) -> bool:
        """Return whether a previously held file needs to be rendered again."""
        controller = self._controller
        # Pending proof results are separate from active presentation. They
        # are accepted only for this exact current scanner and retirement.
        regular_checks = pending_completions.regular
        authority = regular_authority(controller, pending_completions)
        active_process = controller._Controller__active_scan_process
        released = regular_checks.observe(scan_wave.drain.active, getattr(active_process, "generation", -1), authority)

        # Update the active scanner's state.
        controller._Controller__set_active_scanner_files(
            controller._Controller__active_downloading_file_names
            + controller._Controller__active_extracting_file_names
            + list(pending_completions.snapshot().entries)
        )
        self._force_active_scan_for_stoppability(
            controller._Controller__active_downloading_file_names,
            scan_wave.drain.active,
        )
        scanner = getattr(controller, "_Controller__active_scanner", None)
        request_setter = getattr(scanner, "set_pending_regular_requests", None)
        if callable(request_setter):
            regular_checks.schedule(authority, request_setter, active_process.force_scan)
        return released

    def _observe_poll_request(self, scope: PollScope, scan_wave: UpdateScans,
                              request: LftpStatusPollRequest, model_builder: ModelBuilder) -> PollTraceInputs:
        controller = self._controller
        poll_decision_diagnostics: dict[str, object] = {}
        active_scan_trace_enabled = scan_wave.drain.active is not None and \
            update_timing._controller_breadcrumb_effectively_enabled(controller, "scan.authority", "info")
        pre_poll_active_scan_targets: list[tuple[str, str, Optional[str]]] = []
        pre_poll_active_scan_targets_incomplete = False
        if active_scan_trace_enabled:
            try:
                (
                    pre_poll_active_scan_targets,
                    pre_poll_active_scan_targets_incomplete,
                ) = _sample_pre_poll_active_scan_targets(
                    controller, scope.active,
                )
            except Exception:
                # Diagnostics must not change the active scan or polling path.
                pre_poll_active_scan_targets_incomplete = True
        if _active_delta_rejection_trace_enabled(controller):
            poll_decision_diagnostics = _active_delta_poll_decision_diagnostics(
                controller, model_builder, scan_wave.drain.active, poll_due=request.due,
                poll_due_reason=request.reason,
            )
        return PollTraceInputs(active_scan_trace_enabled, pre_poll_active_scan_targets,
                               pre_poll_active_scan_targets_incomplete, poll_decision_diagnostics)

    def _observe_status(self, scope: PollScope, scan_wave: UpdateScans, membership: PollMembership,
                        filtered: list[TransferStatus], previous: set[str], initial: PollTraceInputs,
                        correlation: str | None, due: bool, pending: PendingCompletions) -> PollObservations:
        controller, intake = self._controller, membership.intake
        try:
            self.__active_progress_trace.intake(
                getattr(controller, "_Controller__model"), getattr(controller, "_lftp_status"), scope.active, intake.rows, filtered,
                polled=intake.observation.polled_rows, source=intake.source, fresh=intake.fresh,
                healthy=intake.healthy, correlation=correlation, epoch=scope.epoch,
                model_epoch=getattr(controller, "_Controller__progress_publication_epoch", None),
                inflight_poll=getattr(getattr(controller, "_Controller__lftp_owner", None), "status_correlation", None),
            )
        except Exception:
            pass

        private_target = record_private_poll(
            intake, scope.prior, filtered, correlation, controller._Controller__lftp,
            getattr(controller, "_Controller__progress_publication_epoch", None), controller._lftp_status.retry_active,
        )
        with suppress(Exception):
            _record_lftp_status_membership_transition(
                controller, scope.prior, intake.rows,
                filtered,
                previous_malformed_ids=previous,
                current_malformed_ids=controller._Controller__malformed_status_only_file_ids,
                source=intake.source, fresh=intake.fresh,
                healthy=intake.healthy,
                poll_correlation=correlation,
            )

        with suppress(Exception):
            _record_lftp_status_breadcrumb(
                controller, filtered, source=intake.source, fresh=intake.fresh, healthy=intake.healthy,
                poll_due=due, poll_error=intake.observation.error, poll_correlation=correlation, raw_status_count=len(intake.rows),
            )
        return PollObservations(initial.active, initial.targets, initial.incomplete, private_target,
                                correlation, initial.decision, partial(self._sample_transfer_roots, scope, scan_wave, filtered, pending))

    def _sample_transfer_roots(
            self, scope: PollScope, scan_wave: UpdateScans, filtered: list[TransferStatus],
            pending_completions: PendingCompletions, extra_ids: object = (), *, root_proof: bool = False,
            current_active_ids: Optional[Iterable[str]] = None,
    ) -> tuple[str, ...]:
        """Prioritize roots already selected by this update's bounded work."""
        controller = self._controller
        try:
            category = "scan.root_shape" if root_proof else "scan.authority"
            if not update_timing._controller_breadcrumb_effectively_enabled(controller, category, "info"):
                return ()
            if current_active_ids is None:
                current_active_ids = (
                    status.file_id for status in filtered
                    if status.state in (
                        TransferStatus.State.QUEUED, TransferStatus.State.RUNNING,
                    ) and isinstance(status.file_id, str)
                )
            intents = getattr(controller, "_Controller__deferred_queue_intents", None)
            return sample_update_roots(
                pending_completions.snapshot().file_ids, current_active_ids, scope.active,
                intents.keys() if isinstance(intents, Mapping) else (), extra_ids,
                (file_id for file_id, _ in scan_wave.sample_roots()),
                final_pairs=scan_wave.result.selected_pairs, local=scan_wave.result.local_files, remote=scan_wave.result.remote_files,
            )
        except Exception:
            # Optional selection must not change model route or eligibility.
            return ()

    def _observe_active_jobs(self, intake: LftpStatusIntake, projection: QueueProjection, state: LftpStatusState) -> None:
        controller = self._controller
        controller.events.temporary(
            "update_model",
            lftp_status_source=intake.source,
            lftp_status_poll_healthy=intake.healthy,
            lftp_status_snapshot_fresh=intake.fresh,
            lftp_status_count=len(projection.consumed),
            active_downloading_count=len(controller._Controller__active_downloading_file_names),
            active_extracting_count=len(controller._Controller__active_extracting_file_names),
            last_lftp_status_count=(
                len(state.rows)
                if state.rows is not None
                else None
            ),
            next_lftp_status_poll_at=state.next_poll_at,
            lftp_status_cache_expires_at=state.expires_at,
        )

    def _apply_worker_results(
            self, scan_wave: UpdateScans, transfer: TransferUpdate, auxiliary: AuxiliaryResults,
    ) -> None:
        controller = self._controller
        model_builder, persist = controller._Controller__model_builder, controller._Controller__persist
        pending_completions = controller._pending_completions
        diagnostics = getattr(getattr(controller, "_Controller__context", None), "performance_diagnostics", None)
        # Status identities scope active scanner roots.  Publish them to the
        # builder first so a same-tick active result cannot create an unscoped
        # alias beside an already-scoped model root.
        if transfer.retired_folders:
            model_builder.set_lftp_statuses(
                transfer.rows.consumed, retired_final_folder_file_ids=transfer.retired_folders,
            )
        else:
            model_builder.set_lftp_statuses(transfer.rows.consumed)
        persisted_display_floors = getattr(controller._Controller__persist, "display_progress_floors", None)
        persisted_floors_setter = getattr(model_builder, "set_persisted_display_progress_floors", None)
        if isinstance(model_builder, ModelBuilder) and isinstance(persisted_display_floors, dict) and \
                callable(persisted_floors_setter):
            persisted_floors_setter(persisted_display_floors)
        if scan_wave.drain.active is not None:
            record_scan_result_attribution(diagnostics, "active", scan_wave.drain.active)
            def record_active_scan_setter_outcome(admission: ActiveScanAdmission, succeeded: bool) -> None:
                _record_active_scan_adoption_join(
                    controller, scan_wave.drain.active,
                    pre_poll_targets=transfer.observations.targets,
                    pre_poll_targets_incomplete=transfer.observations.incomplete,
                    pending_targets=pending_completions.snapshot().entries,
                    active_files=admission.visible, setter_succeeded=succeeded,
                    poll_correlation=transfer.observations.correlation,
                    raw_active_files=admission.raw, handoff_file_ids=admission.suppressed,
                    current_process_final_file_ids=controller._final_moves.published,
                )

            set_active = model_builder.set_active_files
            if pending_completions and type(model_builder) is ModelBuilder:
                set_active = partial(set_active, check_layout=True)
            adopt_active_scan(
                scan_wave.drain.active, controller._final_moves, set_active,
                observe=record_active_scan_setter_outcome if transfer.observations.active_scan else None,
            )
            accept_display_scan = getattr(getattr(controller, "stop_display", None), "accept_scan", None)
            if callable(accept_display_scan):
                accept_display_scan(scan_wave.drain.active)
            if update_timing._controller_breadcrumb_effectively_enabled(controller, "scan.result", "info"):
                controller.events.record(
                    stage="scan",
                    message="active_scan_result",
                    details={
                        "file_count": len(scan_wave.drain.active.files),
                        "malformed_status_only_file_count": len(scan_wave.drain.active.malformed_status_only_file_ids),
                    },
                    event_type="state_transition",
                    category="scan.result",
                    level="info",
                    corr_id=controller.events.correlation(scan_wave.drain.active.files, "active_scan"),
                )
        if transfer.evictions is not None:
            self._evict_completed_snapshot_batch(
                model_builder, transfer.evictions, reason="retirement_deferred",
                poll_correlation=transfer.observations.correlation, retired_identity_sources=transfer.retired.sources,
                checkpoint_scan=scan_wave.drain.active if self.completion_trace.enabled() else None,
            )
        if transfer.rows.intake.fresh and not transfer.rows.intake.healthy and not transfer.rows.consumed:
            model_builder.evict_recent_live_transfer_snapshots_missing_roots(
                {status.file_id for status in transfer.rows.consumed}
            )
        if auxiliary.extraction.statuses is not None:
            model_builder.set_extract_statuses(auxiliary.extraction.statuses)
            if update_timing._controller_breadcrumb_effectively_enabled(controller, "extract.result", "info"):
                controller.events.record(
                    stage="extract", message="extract_status_result",
                    details={"status_count": len(auxiliary.extraction.statuses),
                             "extracting_count": len(controller._Controller__active_extracting_file_names)},
                    event_type="state_transition", category="extract.result", level="info",
                    corr_id="extract:aggregate", trace_scope="aggregate",
                )
            if self.__archive_trace is not None and self.__archive_trace.enabled():
                for status in auxiliary.extraction.statuses:
                    self.__archive_trace.extraction(controller._Controller__model, status.name, status.is_dir, state=status.state)
        work = getattr(controller, "_pair_work", None)
        if auxiliary.validation is not None:
            model_builder.set_validation_statuses(auxiliary.validation.statuses)
            terminal_validation_ids = {
                status.file_id for status in auxiliary.validation.statuses
                if status.state in (ModelFile.State.VALIDATED, ModelFile.State.CORRUPT)
            }
            if work is not None and terminal_validation_ids:
                work.finish_workers(set(), terminal_validation_ids)
        if auxiliary.extraction.completed or auxiliary.extraction.failed:
            completed, failed = auxiliary.extraction.apply_results(
                persist.extracted_file_names, lambda pair: controller._Controller__get_path_pair(pair),
                lambda *args: controller.logger.warning(*args),
            )
            if auxiliary.extraction.completed:
                if self.__archive_trace is not None:
                    for result in completed:
                        self.__archive_trace.extraction(
                            controller._Controller__model, result.name, result.is_dir, file_id=result.file_id,
                        )
                model_builder.set_extracted_files(persist.extracted_file_names)
            if work is not None:
                work.finish_workers(auxiliary.extraction.terminal_ids(), set())
            if (completed or failed) and update_timing._controller_breadcrumb_effectively_enabled(controller, "extract.result", "info"):
                trace_results(completed, failed, controller.events.record,
                              controller.events.correlation)
        model_builder.set_stopped_files(
            model_marker_ids(
                persist.stopped_file_names,
                set(getattr(controller, "_Controller__path_pairs_by_id", {}).keys()),
            )
        )

        try:
            presentation_children = self._checkpoint_ownership.presentation(
                _checkpoint_scope(controller, read_generation=False),
                transfer.rows.consumed, transfer.rows.filtered, transfer.rows.counts,
                transfer.rows.epoch, transfer.rows.intake.source, transfer.rows.intake.accepted_snapshot,
            )
        except Exception:
            presentation_children = set()
        presentation_setter = getattr(model_builder, "set_current_child_ownership", None)
        if callable(presentation_setter):
            presentation_setter(presentation_children)

    def _prepare_rebuild(
            self, scan_wave: UpdateScans, transfer: TransferUpdate, pending_completion_ids: frozenset[str],
            stage_timer: StageTimer,
    ) -> RebuildEvidence:
        controller = self._controller
        diagnostics = getattr(getattr(controller, "_Controller__context", None), "performance_diagnostics", None)
        model, model_builder = controller._Controller__model, controller._Controller__model_builder
        pending_completions, persist = controller._pending_completions, controller._Controller__persist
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
        reconciled_local_path_pair_ids = set(scan_read(controller, "local", "_Controller__reconciled_local_path_pair_ids", set()))
        reconciled_remote_path_pair_ids = set(scan_read(controller, "remote", "_Controller__reconciled_remote_path_pair_ids", set()))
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
        if isinstance(model_builder, ModelBuilder):
            scans = getattr(controller, "_Controller__progressive_local_scan_state", None)
            model_builder.sync_mirror_refresh(
                local_scan_session, reconciled_remote_path_pair_ids, read_lifecycle_epochs(controller),
                scans.standing_directory if isinstance(scans, _ProgressiveScanAccumulator)
                and scans.session_token == local_scan_session else None,
            )
        current_local_render_authority_kwargs = (
            {**current_local_scan_authority_kwargs, "local_scan_scope_tokens": scope_tokens}
            if scope_tokens else current_local_scan_authority_kwargs
        )
        intake = transfer.rows.intake
        status = getattr(controller, "_lftp_status", None)
        # A previous positive row may still be displayed during a failed
        # poll's cooldown. It supplies no new evidence for a pending move.
        retrying = (intake.source == "cached_retry" and isinstance(status, LftpStatusState)
                    and status.retry_active)
        completion_poll = CompletionPoll.capture(
            intake.healthy and not retrying, transfer.rows.consumed,
            between_empty_polls=(intake.source == "retry_empty" and intake.observation.kind == "not_due"
                                 and not intake.rows and bool(transfer.rows.consumed)),
        )
        access = getattr(controller, "scans", None)
        completion_gate = CompletionGate(
            completion_poll, reconciled_local_path_pair_ids, reconciled_remote_path_pair_ids, model_builder,
            scans=lambda: (getattr(controller, "_Controller__local_scan_process", None),
                           getattr(controller, "_Controller__progressive_local_scan_state", None)),
            provenance=partial(self._pending_completion_provenance, controller),
            receipt=partial(_pending_regular_proof_current, controller),
            ownership_clear=(lambda file: controller._completion_custody().root_ownership_clear(file))
            if hasattr(controller, "_completion_custody") else None,
            idle=lambda: bool(getattr(getattr(controller, "_lftp_status", None), "idle_authoritative", False)),
            trace=self.completion_trace, correlation=transfer.observations.correlation,
            remote_covered=access.remote_covered if isinstance(access, ScanAccess) else None,
            discovered_regular=(lambda file: pending_completions.discovered(file.file_id) and access.staged_regular(file))
            if isinstance(access, ScanAccess) else None,
        )
        handoff_released = pending_completions.folders.reconcile(
            local_scan_session, local_scan_generation, getattr(controller, "_Controller__progressive_local_scan_state", None),
            lambda key: model_builder.get_local_source_root(key),
        )
        refreshing = isinstance(status, LftpStatusState) and status.refreshing_current(
            intake, transfer.rows.epoch, getattr(controller, "_Controller__progress_publication_epoch", 0), retry_now,
        )
        directory, folder, regular = self.__retirement_history.take_ready_signals(refreshing=refreshing)
        if directory or folder or regular:
            _request_model_rebuild(model_builder, diagnostics, MODEL_REBUILD_REASON_DEFERRED_MOVE_PENDING)
            observe_deferred_rebuild(controller, transfer.rows.epoch, intake,
                                     history_directory=directory, history_folder=folder, history_regular=regular)
        gate_ready = completion_gate.needs_rebuild(
                pending_completions, model, scan_wave.result.selected_pairs,
                lambda name, pair: controller._Controller__is_explicitly_stopped(name, pair),
                (getattr(getattr(controller, "placement_continuity", None), "take_root_ready", None) or getattr(controller, "_take_root_copy_ready_signal", None)),
                refreshing=refreshing,
                prepare_folders=partial(
                    self.__retirement_history.prepare_splits, controller, model_builder, transfer.rows.epoch,
                ) if intake.fresh_healthy and type(model_builder) is ModelBuilder else None,
        )
        if gate_ready or handoff_released:
            _request_model_rebuild(
                model_builder, diagnostics, MODEL_REBUILD_REASON_DEFERRED_MOVE_PENDING,
            )
            observe_deferred_rebuild(controller, transfer.rows.epoch, intake,
                                     completion_gate=gate_ready, folder_handoff=handoff_released)
        if transfer.recovered and transfer.rows.intake.fresh_healthy:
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
                observe_deferred_rebuild(controller, transfer.rows.epoch, intake, recovery_retry=True)
        collisions = CollisionAdmission(
            {status.file_id for status in transfer.rows.consumed} if transfer.rows.intake.fresh_healthy else set(),
            persist.move_failure_counts, getattr(controller, "_Controller__MAX_MOVE_FAILURES", 4),
            lambda path, pair: controller._Controller__is_explicitly_stopped(path, pair), transfer.rows.intake,
            getattr(controller, "_Controller__last_local_reconciliation_healthy", None),
            getattr(controller, "_Controller__last_remote_reconciliation_healthy", None),
            self.completion_trace,
        )
        if collisions.needs_rebuild(
            lambda: model_builder.get_terminalizable_staging_collision_file_ids(),
            model,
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
        if isinstance(scan_wave.reconciler, JointScanReconciler):
            _retire_failed_local_scan_absences(controller, scan_wave.drain.local, model_builder, scan_wave.reconciler)
        # Result-dependent remote lifecycle work must only run on a tick that
        # actually delivered a remote result.  Accumulator state can remain
        # final across no-event ticks, but there is no timestamp/files payload
        # to prune or reconcile on those ticks.
        remote_reconciliation_established = _remote_reconciliation_established(
            scan_wave.drain.remote,
            scan_wave.intake.remote.final,
        )
        reconciliation_healthy = (
            controller._Controller__last_remote_reconciliation_healthy
            and controller._Controller__last_local_reconciliation_healthy
            and (scan_wave.result.plan.final if scan_wave.intake.progressive else True)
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
            _lifecycle_scanned_path_pair_ids(scan_wave.drain.remote, enabled_path_pair_ids)
            if remote_auto_purge_reconciliation_healthy and scan_wave.drain.remote is not None
            else set()
        )
        if remote_reconciliation_established:
            remote_scan = scan_wave.drain.remote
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
                status.file_id for status in (transfer.rows.consumed or [])
                if status.state in (TransferStatus.State.QUEUED, TransferStatus.State.RUNNING)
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
            download_starts = getattr(controller, "download_starts", None)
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

        return RebuildEvidence(
            completion_gate, completion_poll, collisions, current_local_scan_authority_kwargs,
            current_local_render_authority_kwargs, reconciled_local_path_pair_ids, reconciled_remote_path_pair_ids,
            local_scan_session, local_scan_generation, reconciliation_healthy, remote_reconciliation_established,
            remote_auto_purge_path_pair_ids, enabled_path_pair_ids,
        )


    def _reset_scan_wave(self, controller: Controller, persist) -> set[str]:
        pending_completions = controller._pending_completions
        completion_progress = controller._Controller__pending_completion_progress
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
        return pending_completion_ids

    def __recover_partial_folders(self, pair_id: str, gates: Counter[str]) -> None:
        controller = self._controller
        local = getattr(controller, "_Controller__progressive_local_scan_state", None)
        if not isinstance(local, _ProgressiveScanAccumulator) or not local.pair_scan_membership(pair_id)[1]:
            return
        if started := controller.recover_verified_startup_folders(pair_id):
            gates["saved_root_admitted"] += started

    def _recover_startup(self, scan_wave: UpdateScans, enabled_path_pair_ids: set[str],
                         evidence: RebuildEvidence, model_builder: ModelBuilder) -> Counter[str] | None:
        controller = self._controller
        remote_scan_failed = bool(getattr(scan_wave.drain.remote, "failed", False))
        startup_recovery_gates = None
        source_arrived = scan_wave.drain.local is not None or scan_wave.drain.remote is not None
        unrecovered_scopes = controller._startup_recovery.admissions(
            enabled_path_pair_ids, source_arrived=source_arrived,
        )
        if unrecovered_scopes:
            is_path_pair_reconciled = getattr(getattr(controller, "scans", None), "reconciled", None)

            def recovery_scope_gate(pair_id: Optional[str]) -> tuple[str, tuple[ScanToken | None, ScanToken | None] | None]:
                if not callable(is_path_pair_reconciled) or not is_path_pair_reconciled(pair_id):
                    return "pair_reconciliation", None
                if pair_id is None:
                    legacy_ready = evidence.remote_established and evidence.healthy and not remote_scan_failed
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
            startup_recovery_gates = Counter[str]()
            for pair_id in unrecovered_scopes:
                if not source_arrived and self.startup_stage_reads.requested(pair_id):
                    continue
                gate, tokens = recovery_scope_gate(pair_id)
                if gate == "pair_reconciliation":
                    if pair_id is not None and source_arrived:
                        self.__recover_partial_folders(pair_id, startup_recovery_gates)
                    if self.__request_startup_local_refresh(pair_id, model_builder):
                        gate = "local_refresh_requested"
                startup_recovery_gates[gate] += 1
                if gate == "ready":
                    recovery_scopes[pair_id] = tokens
            if recovery_scopes:
                self.__request_startup_recovery(
                    list(model_builder.remote_source_roots_snapshot(set(recovery_scopes))),
                    recovery_scopes,
                )
        return startup_recovery_gates

    def _settle_children(self, model_builder: ModelBuilder, scan_wave: UpdateScans, transfer: TransferUpdate,
                         child_trace: ChildTrace, folders: FolderPublication) -> bool:
        controller = self._controller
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
                scan_generation(scan_wave.drain.local), scan_generation(scan_wave.drain.remote),
                getattr(controller, "_Controller__progress_publication_epoch", None),
            )
            completions = controller._pending_completions
            active_leaf_transfers = active_child_transfers(transfer.rows.intake.rows)
            omitted = child_trace.gates(
                getattr(model_builder, "get_finalizable_staging_leaf_candidate_reason", None),
                active_leaf_transfers, lambda: completions.snapshot().entries,
                source=transfer.rows.intake.source if transfer.rows.intake.source in _COMPLETION_GATE_LFTP_SOURCES else "unknown",
                fresh=bool(transfer.rows.intake.fresh), healthy=bool(transfer.rows.intake.healthy),
            )
            reserved = self.__retirement_history.reserved_folders(
                controller, model_builder, completions.snapshot().file_ids,
            )
            prune = getattr(controller, "_prune_child_finalization_retry_state", None)
            if reserved:
                leaf_candidates = partial(leaf_candidates, reserved=reserved.keys())
                if callable(prune):
                    # Preserve existing copy and retry owners for the skipped leaves.
                    original_prune = prune

                    def prune(keys):
                        original_prune(keys.union(*reserved.values()))
            candidates = ChildCandidates.read(leaf_candidates, active_leaf_transfers)
            scans = getattr(controller, "scans", None)
            if candidates.rows:
                def verified_folder(key: str) -> bool:
                    if isinstance(scans, ScanAccess):
                        root = model_builder.get_remote_source_root(key)
                        if (root is not None and root.path_pair_id not in scans.evidence().local_pairs
                                and model_builder.has_split_staging_leaves(key) is True):
                            return False
                        if root is not None and scans.unresolved(root.path_pair_id, root.name):
                            return False
                    return model_builder.has_complete_staging_folder_scan(key)

                copies = controller.placement_continuity.copies
                candidates.reserve_complete_folders(
                    transfer.rows.consumed, completions.snapshot().file_ids, verified_folder,
                    copying_child=copies.copying_child if copies is not None else None,
                )
            # Do not let a new leaf move invalidate a saved folder's proof
            # while the Queue is being verified. Other roots remain eligible.
            owns = getattr(controller, "startup_owns_child", None)
            resets = getattr(controller, "_queue_resets", None)
            if callable(owns):
                for child in candidates.rows:
                    if (owns(child.path_pair_id, child.root_name) is True or
                            (resets is not None and resets.overlaps(child.child_name, child.path_pair_id))):
                        candidates.active.add(child.file_id)
            child_trace.discovery(candidates.reason, candidates.observed, len(candidates.file_ids), omitted)
            proof = getattr(controller, "_child_placement_source_proof", None)
            attempted = self.__children.dispatch(
                candidates, finalize_child, pairs=getattr(controller, "_Controller__path_pairs_by_id", ()),
                proof=proof if callable(proof) and isinstance(controller._Controller__local_scan_process, ScannerProcess) else None,
                reconciled=lambda pair: (
                    pair in scan_read(controller, "local", "_Controller__reconciled_local_path_pair_ids", ()),
                    pair in scan_read(controller, "remote", "_Controller__reconciled_remote_path_pair_ids", ()),
                ),
                scoped=scans if isinstance(scans, ScanAccess) else None,
                resume=getattr(controller, "_has_retired_child_resume_route", None),
                prune=prune,
                stopped=getattr(controller, "_Controller__is_explicitly_stopped", None), trace=child_trace,
            )
            if candidates.rows:
                folders.publish_child_copies(candidates.rows, completions.snapshot())
            return attempted
        return False

    def _retain_progress(self, model_builder: ModelBuilder, scan_wave: UpdateScans, transfer: TransferUpdate) -> None:
        controller = self._controller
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
            _checkpoint_scope(controller, read_generation=transfer.rows.intake.accepted_snapshot),
            transfer.rows.filtered, transfer.rows.counts,
            transfer.rows.epoch, transfer.rows.intake.source, transfer.rows.intake.accepted_snapshot,
            builder=model_builder if type(model_builder) is ModelBuilder else None,
        )
        selected = private_observation.terminal_target()
        if selected is not None:
            with private_observation.observe_phase(selected[0], "terminal_retained_sources"):
                snapshot = private_observation.retained_snapshot(
                    controller._Controller__model, private_observation.page_reader(controller._Controller__model),
                    model_builder.retained_path_pair_sources, selected,
                )
                private_observation.record_retained(selected[0], snapshot, scan_wave.drain.local, scan_wave.drain.remote)

    def _observe_choice(self, choice: RenderChoice, transfer: TransferUpdate, tracing: bool) -> None:
        controller = self._controller
        model = controller._Controller__model
        pending_completions = controller._pending_completions
        if not choice.route.required and tracing:
            pending_view = pending_completions.snapshot()
            for entry in pending_view.entries:
                self.completion_trace.record(
                    pending_view.targets[entry],
                    "completion_gate_build_deferred",
                    {"build_ran": False, "reason": "no_model_build"},
                    poll_correlation=transfer.observations.correlation,
                )

        choice.route.trace(choice.delta, self._record_root_progress_decision)
        _record_progress_lineage(
            controller, transfer.observations.correlation, "updater_decision",
            {
                "decision": "full_build" if choice.route.required else
                "active_delta" if choice.delta.adopted else "cached",
                "build_kind": choice.route.value,
                "model_version": getattr(model, "version", None),
                "status_count_bucket": _active_delta_status_count_bucket(len(transfer.rows.consumed)),
            },
        )

    def _continues_regular_counter(self, row: TransferStatus, require_current_scan: bool, *, initial=None) -> bool:
        scope = _checkpoint_scope(self._controller, read_generation=False)
        if require_current_scan:
            # The preview cannot wait for scanner admission inside publication.
            # Only startup and Queue turnover need the current generation.
            if initial is None and not self._checkpoint_ownership.same_queue_stage(
                    self._controller._Controller__model_builder, row.file_id):
                return False
            scanner = self._controller._Controller__active_scan_process
            lock = scanner.root_scan_admission_lock
            if not lock.acquire(blocking=False):
                return False
            try:
                scope = replace(scope, generation=scanner.generation)
            finally:
                lock.release()
        return self._checkpoint_ownership.continues(scope, row, require_current_scan, initial=initial)

    def _update_once_impl(self, stage_timer: StageTimer, child_trace: ChildTrace, *, resumed=None) -> bool:
        controller = self._controller
        model_builder = controller._Controller__model_builder
        inventory_revision_getter = getattr(model_builder, "local_library_inventory_revision", None)
        local_inventory_revision_before = inventory_revision_getter() if callable(inventory_revision_getter) else None
        persist = controller._Controller__persist
        model = controller._Controller__model
        folders = FolderPublication(controller, model, self.__final_folder_presentations,
                                    self._completed_folder_move_binding, self.completion_trace)
        stage_timer.switch(DURATION_MODEL_UPDATE_SCAN_INTAKE)
        if resumed is None:
            baseline = ScanPublicationBaseline.capture(controller)
            pending_completion_ids = self._reset_scan_wave(controller, persist)
            scan_wave = reconcile_scans(controller, model_builder, folders, baseline)
        else:
            scan_wave, sources, interrupted, local_inventory_revision_before = resumed
            pending_completion_ids = controller._pending_completions.snapshot().file_ids
            scan_wave = replace(scan_wave, drain=replace(scan_wave.drain, active=None))
        stage_timer.switch(DURATION_MODEL_UPDATE_STATUS_INGESTION)
        transfer, auxiliary = self._ingest_status(scan_wave)

        stage_timer.switch(DURATION_MODEL_UPDATE_BUILDER_SYNC)
        if resumed is None:
            sources = adopt_sources(controller, model, model_builder, scan_wave, transfer, self.__local_addition_render)
        self._apply_worker_results(scan_wave, transfer, auxiliary)
        if type(model_builder) is ModelBuilder:
            transfer.progress.preserve_queue_peers(
                model_builder, transfer.rows.consumed, self._continues_regular_counter,
                self._checkpoint_ownership.same_queue_stage,
            )
        if resumed is not None and interrupted is not None:
            interrupted.preserve_disjoint(transfer)
        if isinstance(model_builder, ModelBuilder):
            scans = folders.local_scans()
            handing_off = folders.holds or (scans is not None and scans.has_move_invalidations())
            model_builder.sync_child_handoffs(folders.moving_child if handing_off else None)

        evidence = self._prepare_rebuild(scan_wave, transfer, pending_completion_ids, stage_timer)
        choice = select_render(folders, model_builder, scan_wave, transfer, sources, evidence, self.completion_trace)

        pending = PendingObservation.begin(controller, scan_wave, choice, evidence, transfer, self.completion_trace)
        observation = RenderObservation(pending)
        tracing = self.completion_trace.enabled()
        warnings = self.completion_trace.enabled("warning")
        if not choice.route.required:
            transfer.progress.retire_rejected()
        self._observe_choice(choice, transfer, tracing)
        candidate = None
        if choice.route.required:
            if (choice.route is BuildRoute.FULL and not choice.delta.applied and not choice.roots.applied
                    and isinstance(model_builder, ModelBuilder) and transfer.rows.intake.fresh_healthy
                    and not controller._Controller__malformed_status_only_file_ids
                    and not getattr(controller, "_Controller__pending_queues", None)
                    and getattr(getattr(controller, "_path_pair_refresh", None), "requested", None) is False):
                transfer.progress.publish_rebuilding_files(
                    model_builder, transfer.rows.consumed,
                    self._continues_regular_counter,
                )
            timing = None
            with suppress(Exception):
                timing = observe_cached_build(
                    controller, transfer.rows.intake.source, choice.route.value, scan_wave.drain.active is not None,
                )
            lane = None
            if choice.route is BuildRoute.FULL and resumed is None:
                lane = RenderProgress.capture(controller, model_builder, transfer, self._continues_regular_counter)
            try:
                with render_costs.measure(timing if lane is None else None):
                    candidate = CandidatePublication.render(
                        folders, model_builder, choice, transfer, scan_wave, evidence, self.__publication_retry,
                        self.__retirement_history, lane=lane, timing=timing,
                    )
            except QueuePollReady:
                model_builder.request_rebuild()
                return self._update_once_impl(stage_timer, child_trace, resumed=(
                    scan_wave, sources, None, local_inventory_revision_before,
                ))
            except RenderSuperseded:
                self.__publication_retry.rearm(model_builder)
                if scan_wave.drain.source_arrived:
                    # The exact reconciled scan still needs settlement. Keep
                    # its adopted buckets, refresh transfer state once and
                    # finish this scan before draining another one.
                    return self._update_once_impl(stage_timer, child_trace, resumed=(
                        scan_wave, sources, lane, local_inventory_revision_before,
                    ))
                model_builder.finish_local_inventory_denials()
                controller.wake_process()
                return False
            with suppress(Exception):
                native_poll.stamp(timing, "cached_rendered_ns")
            publish_candidate(
                candidate, observation, self._evict_recent_completion_snapshots,
                self.completion_trace, self.__archive_trace, tracing, warnings,
            )
            with suppress(Exception):
                native_poll.stamp(timing, "cached_published_ns")
            if choice.route is BuildRoute.FULL:
                transfer.progress.reconcile_initial_measurements(candidate.new_model)
        finish_adoption(candidate, sources, folders, evidence, scan_wave, transfer, choice)
        observation.finish(controller, model_builder, scan_wave, transfer, choice, candidate)

        authority = settle_sources(
            folders, model_builder, scan_wave, sources, choice, self.__remote_refresh_overlay,
            self._REMOTE_OVERLAY_RECHECK_SECONDS, self.__local_addition_render, transfer, evidence,
        )
        if isinstance(model_builder, ModelBuilder):
            model_builder.finish_local_inventory_denials()
        # Recovery checks each enabled pair's standing, current scan tokens.
        recovery = self._recover_startup(scan_wave, evidence.enabled, evidence, model_builder)
        publish_scan(folders, model_builder, scan_wave, sources, choice, transfer, authority,
                     recovery, self.__scan_publication_trace, self.__progress_lineage_correlation,
                     local_inventory_revision_before)
        local = scan_wave.drain.local
        scans = getattr(controller, "scans", None)
        published = getattr(getattr(controller, "_final_moves", None), "published", None)
        if local is not None and isinstance(scans, ScanAccess) and isinstance(published, set) and published:
            for key in contradicted_floors(
                    local, transfer.rows, scans, model, controller._pending_completions,
                    controller._Controller__pending_completion_progress, published, self._completed_folder_move_binding):
                self._invalidate_pending_completion_progress_floor(controller, key)
                model_builder.request_rebuild()
        attempted = self._settle_children(model_builder, scan_wave, transfer, child_trace, folders)
        self._retain_progress(model_builder, scan_wave, transfer)
        # Child placement also runs after progress-only updates. An admitted
        # attempt can cross the same deadline without a structural render.
        state = controller._lftp_status
        child_overrun = attempted and transfer.rows.intake.fresh_healthy and bool(controller._pending_completions)
        if ((choice.route.required or child_overrun) and isinstance(state, LftpStatusState)
                and state.next_poll_at is not None and datetime.now() >= state.next_poll_at):
            intake = transfer.rows.intake
            receipt = state.origin(transfer.rows.epoch)
            # A placement wake can enter just before the deadline and
            # finish well past it. Only schedule a read from that same
            # healthy snapshot, never from a retry or an outstanding poll.
            if intake.fresh_healthy or (
                    intake.observation.kind == "not_due" and intake.source == "cached_retry"
                    and not state.retry_active and receipt is not None and receipt is state.latest
                    and receipt.statuses is intake.rows and receipt.complete and not receipt.unobserved):
                state.render_overrun = receipt
        return sources.added_pair is not None or choice.route.required or choice.roots.applied or choice.pair.published or \
            choice.delta.applied
