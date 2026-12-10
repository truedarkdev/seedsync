# Copyright 2017, Inderpreet Singh, All rights reserved.

from __future__ import annotations

from abc import ABC, abstractmethod
from contextlib import ExitStack, contextmanager, nullcontext
from functools import partial
from types import MappingProxyType
from typing import Callable, Dict, Iterable, Iterator, List, Mapping, Optional, Protocol, Sequence, Set, Tuple, cast
from threading import Condition, Event, Lock, RLock, get_ident
from concurrent.futures import CancelledError, Future, ThreadPoolExecutor, TimeoutError
from queue import Queue
from enum import Enum
from datetime import datetime, timedelta, timezone
import hashlib
import json
import math
import os
import posixpath
import stat
import time
import errno
import tempfile
import secrets
import re
import sys
from dataclasses import dataclass, field, replace

# my libs
from .scan.scanner_process import force_scan_with_caller
from .scan.authority import (
    ScanAuthorityIntake, ScanSide, external_scan_failure_reason, generation_order, read_scan_token, scan_baseline,
)
from .scan.authority_trace import record_scan_handoff, record_scan_readiness
from .scan.intake import current_pair_scan_cohort, scan_session_token
from .scan.publication import stamp_scan_authority_snapshot
from . import collision_claim, directory_merge, retirement_journal
from .collision_claim import CollisionClaim
from .scan import (
    ScannerProcess,
    ActiveScanner,
    LocalScanner,
    RemoteScanner,
    RemoteScanLease,
    MultiPathActiveScanner,
    MultiPathLocalScanner,
    MultiPathRemoteScanner,
)
from .auxiliary_process import AuxiliaryDispatchStatus, AuxiliaryProcess, AuxiliaryStartReceipt, PendingAuxiliaryStarts
from .delete_ingress import AutoPurgeRequest, DeleteAdmission, DeleteAdmissionKind, LocalDeletePreparation
from .download_start_lifecycle import (
    DownloadStartLifecycle, DownloadStartLifecycleEntry, DownloadStartListener, DownloadStartMetadata,
    DownloadStartMetadataListener,
)
from .extract import ExtractFailedResult, ExtractProcess, ExtractRequest, ExtractStatus
from .move_copy_ownership import MoveCopyAttempt, MoveCopyOwnership
from .native_child_placement import (
    DamagedNativeRoot, NativeChildAttempt, NativeChildInventoryChange, NativeChildPlacement, NativeChildRecovery,
    NativeChildRuntime, NativeChildScanFence, NativeChildScope, NativeChildStep,
)
from . import placement_publication
from .placement_artifacts import StagingArtifactBlocked, StagingArtifactScope, is_lftp_artifact
from .placement_boundary import (
    AutomaticPlacementAuthority, PublishedPlacementSnapshot, placement_file_snapshot,
    ChildPublicationBoundary as _ChildPublicationBoundary, ManualRetryMove as _ManualRetryMove,
    PlacementControls as _PlacementControls, PlacementFence as _PlacementFence,
)
from .placement_completion import DownloadCompletion, commit_terminal_markers
from .settled_copy_recovery import CopyRecoveryPaths, CopyRecoverySavedIntent, CopyRecoverySource, SettledCopyRecovery
from .placement_commands import (
    PlacementCommand, PlacementCommandScope, ScopedOwnerOverlap, command_affects_transfer_paths, retry_paths_overlap,
)
from .placement_publication import MovePublicationDeferred as _MovePublicationDeferred
from .placement_observation import (
    _MoveMutationOutcome, _MoveMutationTracker,
)
from .queue_admission import (
    ChildQueueGuard, LftpQueueResult as _LftpQueueResult, QueueCollisionObservation, QueueGuard, QueueRoute,
    QueueStagingAuthority as _QueueStagingAuthority, QueueSubmission, StagingQueueGuard, invoke_queue,
    observe_queue_collision, plan_queue, queue_transport_refusal, submit_queue,
)
from .queue_retry import (
    DeferredQueueRetirement, DeferredQueueState, DeferredQueueWaiter, InitialScanHandoff, InitialScanWait,
    decide_scoped_rescan,
    is_recoverable_initial_local_failure, read_rescan_baselines, scoped_rescan_ack,
)
from .queue_dispatch_registry import PendingFinalFolderQueue, PendingQueueDispatch, QueueDispatchRegistry, QueueStatusRows
from .queue_status_reconciliation import QueueDisposition
from .queue_trace import (
    QUEUE_LIFECYCLE_CATEGORY, bind_lifecycle_recorder, dispatch_fields, queue_operation_flow_id,
    queue_submission_fields, queue_trace_correlation,
    readiness_fields, record_queue_trace, startup_dispatch_trace, status_membership_fields,
)
from .queue_collision import CollisionLeafReaders, CollisionLeafTrace, CollisionRefusal, QueueCollisionBatch, Signature
from .retry_collision_admission import RetryCollisionAdmission, RetryCollisionPaths, equivalent_leaf
from .observed_lock import ControllerLockMonitor, HOLD_LIMIT_NS, ObservedLock, defer_lock_observations
from .path_pair_runtime import (
    PathPairProgressHandoff, PathPairRelocation, PathPairRuntime, PathPairRuntimePaths, RetiredPathPairScanners,
)
from .retry_move import (
    MoveFromStagingResult, RetainCollisionClaim, RetiredRetryCollision, RetryCollisionDecision, RetryCollisionSettlement,
    RetryMoveCensus, RetryMoveCollision, RetryMoveCollisionEvidence,
    RetryMoveAdmissionSnapshot, RetryMoveCoordinator, RetryMoveFailure, RetryMoveOperations,
)
from .retry_root_proof import (
    RetryStageRename, RootProof, RootProofAuthority, RootProofKind, RootProofTarget, inspect_completed_root,
)
from .storage_geometry import (
    backing_directory, configured_transfer_paths, configured_transfers_overlap,
    linux_mountinfo_roots, local_path_pairs_overlap, path_contains, path_is_within,
    move_path_parts, retry_root_layout_is_disjoint, retry_root_logical_scopes, safe_local_candidate,
)
from .stop_command import StopDispatch, StopRoute, dispatch_stop, idle_stop_confirmed, paired_stop_paths, plan_stop
from .stop_settlement import StopAdmission, StopCallback, StopCensus, StopSettlement
from .startup_resume import (
    FileResumePermission, FolderResumeProgress, SavedFolderProof, SavedFolderReadResult, SavedFolderRequest,
    SavedFolderQueueStatus, SavedFolderSource, StartupCheckpoint, StartupCheckpointDecision, StartupStageListing,
    VerifiedSavedFolderProgress,
    eligible_saved_folder, file_resume_permission, file_resume_queue_options, index_startup_sources,
    plan_startup_checkpoints, safe_recovery_staging_entry, startup_recovery_paths,
)
from .command_cleanup import CommandProcess, CommandProcessCleanup, CommandProcesses, delete_local_timing_correlation
from .command_reply import CommandReply, command_dequeued_details
from .lftp_operation_owner import (
    LftpAction, LftpCommand, LftpExecutionTrace, LftpOperationOwner, LftpQueueEvents, lftp_executor_exception_family,
)
from .lftp_operation_settlement import (
    LftpCompletion, LftpOperation as _LftpOperation, LftpSettlementActions,
)
from .validate import ValidateProcess
from .bounded_render import OrdinaryStopPeerProgress, _PositiveStatusRows
from .model_updater import (
    ModelUpdater, _AutomaticMoveBoundary, _ChildPlacementSource, _private_terminal_target, _private_terminal_emit,
    _private_status_join_incomplete,
)
from .active_progress_trace import CATEGORY as ACTIVE_PROGRESS_TRACE_CATEGORY
from .final_leaf_inventory import FinalLeafInventory
from .model_builder import ModelBuilder, QueueStagingLeaf
from .pending_completion_floor import PendingCompletionProgress
from .memory_monitor import ControllerMemoryMonitor
from .ownership_census import (
    OwnershipRoot, build_ownership_census, disabled_ownership_census,
    ownership_failure_kind, release_ownership_census_working_memory, snapshot_container,
    unavailable_ownership_census,
)
from common import (
    AppProcess, Args, Config, Constants, Context,
    Localization, MultiprocessingLogger, PathPair, PathPairManager, PathPairError,
)
from common.performance_diagnostics import (
    DURATION_CONTROLLER_AUXILIARY_REAP,
    DURATION_CONTROLLER_CLEANUP_COMMANDS,
    DURATION_CONTROLLER_CONFIGURATION,
    DURATION_CONTROLLER_DIAGNOSTICS,
    DURATION_CONTROLLER_PROCESS,
    DURATION_CONTROLLER_PROCESS_COMMANDS,
    DURATION_CONTROLLER_PROPAGATE_EXCEPTIONS,
    DURATION_MODEL_UPDATE,
)
from common.exclude_patterns import ExactPathExclusion, parse_exclude_patterns, partition_transfer_exclusions
from common.breadcrumb_trace import (
    breadcrumb_effectively_enabled as _breadcrumb_effectively_enabled,
    opaque_trace_correlation,
)
from common.status import TransferIssue
from model import ModelError, ModelFile, Model, IModelListener
from model.file import rendered_descendant_matches
from .errors import ControllerError, ModelPageBusyError, ModelPageCursorError
from .model_query import (
    MODEL_LEGACY_SCOPE_ID, model_file_progress_presentation, model_page_record, model_scope_pair_id,
    prepare_model_root_updates, query_model_page, query_model_root_updates, resolve_scoped_model_file,
    scoped_file_path, startup_folder_is_published_queued,
)
from model.model import ModelFileCommandIdentity
from lftp import Lftp, LftpError, LftpJobStatus, LftpJobStatusParserError
from lftp.job_status_parser import LftpRunningRowProvenance
from transfer import RcloneTransferBackend, create_transfer_backend, RcloneTransferError
from .controller_persist import ControllerPersist, FolderIntentWrite
from .model_summary import (
    ModelProgressPresentation, ModelSummary, ModelSummaryInputs, ModelSummaryRoot,
    ModelSummarySnapshot, model_record_visible_state,
)
from .delete import DeleteRemoteProcess
from .delete.delete_plan import LocalDeleteMode, LocalDeleteProof, LocalDeleteScope
from system import SystemFile
from scan_fs import stream_root_fingerprint


_QUEUE_EXECUTOR_INFO_SCHEMA = "queue.executor_info.v1"
_QUEUE_EXECUTOR_INFO_PHASES = frozenset({"submit", "worker_start", "worker_terminal"})
_QUEUE_EXECUTOR_INFO_OUTCOMES = frozenset({
    "accepted", "rejected", "started", "returned", "error", "cancelled",
})
_COMMAND_ADMISSION_TIMING_FIELDS = (
    "handler_entry_ns", "handler_resolved_ns", "admission_attempt_ns",
    "flow_id_lock_attempt_ns", "flow_id_lock_acquired_ns",
    "flow_lock_attempt_ns", "flow_lock_acquired_ns", "queue_put_start_ns", "queue_put_ns",
    "admission_complete_ns", "work_lock_attempt_ns", "work_lock_acquired_ns",
    "queue_get_ns", "model_resolved_ns", "previous_record_timing",
)


_AUTHORITY_HANDOFF_TRACE_CATEGORY = "queue.authority"
_AUTHORITY_HANDOFF_MAX_INTENTS = 16
_AUTHORITY_HANDOFF_INTAKE_DISPOSITIONS = frozenset({
    "aggregate_incomplete", "failed_ignored", "failed_recorded", "failed_scope_empty", "unknown_ignored",
    "invalid_result", "out_of_scope", "pair_token_invalid", "pair_unknown",
    "token_not_fresh", "token_recorded", "unknown_recorded",
})


ActiveScannerRuntime = ActiveScanner | MultiPathActiveScanner
LocalScannerRuntime = LocalScanner | MultiPathLocalScanner
RemoteScannerRuntime = RemoteScanner | MultiPathRemoteScanner


_MODEL_PAGE_SNAPSHOT_TRACE_CATEGORY = "model_page_snapshot"
_MODEL_PAGE_SNAPSHOT_TRACE_LEVEL = "debug"
_MODEL_PAGE_SNAPSHOT_MAX_DURATION_MS = 2_147_483_647
_MODEL_PAGE_SNAPSHOT_ERROR_CLASSES = frozenset({
    "cancelled", "model_error", "runtime_error", "unknown",
})


def _model_page_snapshot_trace_enabled(controller: object) -> bool:
    """Require an explicit opt-in for the per-page snapshot diagnostic."""
    context = getattr(controller, "_Controller__context", None)
    trace = getattr(context, "breadcrumb_trace", None)
    if not _breadcrumb_effectively_enabled(
            trace, _MODEL_PAGE_SNAPSHOT_TRACE_CATEGORY, _MODEL_PAGE_SNAPSHOT_TRACE_LEVEL):
        return False
    explicitly_configured = getattr(trace, "is_explicitly_configured", None)
    if not callable(explicitly_configured):
        return False
    try:
        return explicitly_configured(_MODEL_PAGE_SNAPSHOT_TRACE_CATEGORY) is True
    except Exception:
        return False


def _model_page_snapshot_error_class(error: BaseException) -> str:
    """Project page failures to a fixed, privacy-safe diagnostic enum."""
    if isinstance(error, (KeyboardInterrupt, SystemExit)):
        return "cancelled"
    if isinstance(error, ModelError):
        return "model_error"
    if isinstance(error, RuntimeError):
        return "runtime_error"
    return "unknown"


def _model_page_snapshot_duration_ms(started_ns: Optional[int], ended_ns: Optional[int]) -> Optional[int]:
    if type(started_ns) is not int or type(ended_ns) is not int:
        return None
    return min(
        _MODEL_PAGE_SNAPSHOT_MAX_DURATION_MS,
        max(0, (ended_ns - started_ns) // 1_000_000),
    )


def _model_page_snapshot_time() -> Optional[int]:
    try:
        return time.monotonic_ns()
    except Exception:
        return None


def _record_model_page_snapshot(
        controller: object,
        scope_id: object,
        page: Optional[dict[str, object]],
        wait_started_ns: Optional[int],
        acquired_ns: Optional[int],
        finished_ns: Optional[int],
        error_class: Optional[str],
) -> None:
    """Emit one fixed-schema page snapshot record after model-lock release."""
    try:
        context = getattr(controller, "_Controller__context", None)
        trace = getattr(context, "breadcrumb_trace", None)
        scope_version = page.get("model_version") if isinstance(page, dict) else None
        global_version = page.get("_global_model_version") if isinstance(page, dict) else None
        capture_ms = _model_page_snapshot_duration_ms(acquired_ns, finished_ns)
        details: dict[str, object] = {
            "scope_version": scope_version
            if type(scope_version) is int and 0 <= scope_version <= _MODEL_PAGE_SNAPSHOT_MAX_DURATION_MS
            else None,
            "global_version": global_version
            if type(global_version) is int and 0 <= global_version <= _MODEL_PAGE_SNAPSHOT_MAX_DURATION_MS
            else None,
            "lock_wait_ms": _model_page_snapshot_duration_ms(wait_started_ns, acquired_ns),
            "lock_hold_ms": capture_ms,
            "snapshot_elapsed_ms": capture_ms,
            "outcome": "success" if error_class is None else "error",
        }
        if error_class is not None:
            details["error_class"] = error_class if error_class in _MODEL_PAGE_SNAPSHOT_ERROR_CLASSES else "unknown"
        trace.record(
            "controller", "model_page_snapshot", details,
            stage="model_page_snapshot", event_type="diagnostic",
            corr_id=opaque_trace_correlation(scope_id), trace_scope="flow",
            category=_MODEL_PAGE_SNAPSHOT_TRACE_CATEGORY,
            level=_MODEL_PAGE_SNAPSHOT_TRACE_LEVEL,
        )
    except Exception:
        # Diagnostics must never affect page delivery or its production error.
        return


def _authority_handoff_trace_enabled(controller: object) -> bool:
    context = getattr(controller, "_Controller__context", None)
    return _breadcrumb_effectively_enabled(
        getattr(context, "breadcrumb_trace", None),
        _AUTHORITY_HANDOFF_TRACE_CATEGORY,
        "info",
    )


_SCAN_AUTHORITY_STREAM_PROJECTION_KEY = "_scan_authority_projection"
_SCAN_AUTHORITY_STREAM_MAX_COUNTER = 2_147_483_647
_SCAN_AUTHORITY_STREAM_OUTCOMES = frozenset({
    "adopt", "publish", "reject", "no_op",
})
_SCAN_AUTHORITY_STREAM_REASONS = frozenset({
    "no_scan_event",
    "pair_delta_adopted",
    "source_buckets_adopted",
    "source_buckets_adopted_after_pair_fallback",
    "published_after_active_delta_rejection",
    "published_after_pair_fallback",
    "published",
    "active_delta_rejected",
    "pair_delta_fallback",
    "joint_not_final",
    "comparison_proven_noop",
    "unknown_overlay_retained",
    "no_change",
})

_SCOPED_MODEL_STREAM_TIMING_PHASES = frozenset({
    "handler_entry", "priority", "page_listener_snapshot", "initial_sse_preparation",
    "generator_finally",
})
_SCOPED_MODEL_STREAM_TIMING_OUTCOMES = frozenset({
    "started", "completed", "error", "cancelled", "unavailable",
})
_SCOPED_MODEL_STREAM_TIMING_DURATION_MAX_MS = 2_147_483_647
_SCOPED_MODEL_STREAM_TIMING_CORRELATION = "opaque_scope_time_version"


def _scoped_model_stream_duration_bucket(duration_ms: object) -> str:
    if type(duration_ms) is not int or duration_ms < 0:
        return "unknown"
    if duration_ms < 5:
        return "0-4"
    if duration_ms < 20:
        return "5-19"
    if duration_ms < 100:
        return "20-99"
    if duration_ms < 500:
        return "100-499"
    if duration_ms < 2000:
        return "500-1999"
    return "2000+"


def _bounded_scan_authority_stream_projection(snapshot: object) -> dict[str, object]:
    """Return the bounded, identity-free scan authority stream projection."""
    source = snapshot if isinstance(snapshot, dict) else {}

    def bounded_counter(value: object) -> Optional[int]:
        return value if type(value) is int and 0 <= value <= _SCAN_AUTHORITY_STREAM_MAX_COUNTER else None

    def bounded_enum(value: object, allowed: frozenset[str]) -> str:
        return value if type(value) is str and value in allowed else "unknown"

    return {
        "publication_id": bounded_counter(source.get("publication_id")),
        "model_version": bounded_counter(source.get("model_version")),
        "local_scan_generation": bounded_counter(source.get("local_scan_generation")),
        "remote_scan_generation": bounded_counter(source.get("remote_scan_generation")),
        "outcome": bounded_enum(source.get("outcome"), _SCAN_AUTHORITY_STREAM_OUTCOMES),
        "reason": bounded_enum(source.get("reason"), _SCAN_AUTHORITY_STREAM_REASONS),
    }


def _fractional_queue_trace_enabled(controller: object) -> bool:
    """Read the optional Queue trace hook without requiring a full Controller."""
    checker = getattr(controller, "_Controller__fractional_queue_trace_is_enabled", None)
    if not callable(checker):
        return False
    try:
        return bool(checker())
    except Exception:
        return False


def _record_fractional_queue_trace(
        controller: object, file_id: str, event: str,
        details: dict[str, object] | Callable[[], dict[str, object]],
        flow_id: Optional[str] = None,
) -> None:
    """Route optional Queue trace evidence through a callable compatibility hook."""
    recorder = getattr(controller, "_Controller__record_fractional_queue_trace", None)
    if not callable(recorder):
        return
    try:
        recorder(file_id, event, details, flow_id=flow_id)
    except Exception:
        logger = getattr(controller, "logger", None)
        if logger is not None:
            try:
                logger.debug("Ignoring fractional-mtime Queue breadcrumb failure", exc_info=True)
            except Exception:
                pass


def _fractional_queue_flow_id(
        controller: object, file_id: str, operation_sequence: object,
) -> Optional[str]:
    """Read the optional Queue flow hook without requiring a full Controller."""
    factory = getattr(controller, "_Controller__fractional_queue_flow_id", None)
    if not callable(factory):
        return None
    try:
        result = factory(file_id, operation_sequence)
    except Exception:
        return None
    return result if isinstance(result, str) else None


def _incoming_recovery_debug_enabled(controller: object) -> bool:
    """Read the exact debug gate without requiring a full Controller core."""
    checker = getattr(controller, "_incoming_recovery_debug_enabled", None)
    if not callable(checker):
        return False
    try:
        return checker() is True
    except Exception:
        return False


class _PathPairTransferBackend(Protocol):
    def set_path_pairs(self, path_pairs: list[PathPair]) -> None: ...


def _child_census_inventory(statuses: object, roots: dict) -> Optional[dict]:
    """Index a complete raw census; unknown path ownership is not absence."""
    if not isinstance(statuses, list) or not isinstance(roots, dict):
        return None
    inventory: dict[tuple[Optional[str], str], list] = {}
    for status in statuses:
        if not isinstance(status, LftpJobStatus) or type(status.id) is not int or status.id < 0 or \
                status.type not in (LftpJobStatus.Type.GET, LftpJobStatus.Type.PGET, LftpJobStatus.Type.MIRROR) or \
                status.state not in (LftpJobStatus.State.RUNNING, LftpJobStatus.State.QUEUED):
            return None
        remote, local = status.remote_path, status.local_path
        if not isinstance(remote, str) or not posixpath.isabs(remote) or \
                not isinstance(local, str) or not posixpath.isabs(local):
            return None
        remote, local = posixpath.normpath(remote), posixpath.normpath(local)
        try:
            owners = [key for key, (rr, _) in roots.items()
                      if posixpath.commonpath((remote, rr)) == rr]
            if len(owners) != 1 or owners[0] != status.path_pair_id:
                return None
            rr, sr = roots[owners[0]]
            local_owners = [key for key, (_, staging) in roots.items()
                            if posixpath.commonpath((local, staging)) == staging]
            if local_owners != owners or posixpath.commonpath((local, sr)) != sr:
                return None
            relative = posixpath.relpath(remote, rr)
        except (TypeError, ValueError):
            return None
        if status.file_id != ModelFile.build_file_id(relative, owners[0]):
            return None
        inventory.setdefault((owners[0], relative), []).append(status)
    return inventory


def _child_census_matches_from_inventory(inventory: dict, child: str, pair_id: Optional[str]) -> list:
    matches = list(inventory.get((pair_id, child), ()))
    parts = child.split("/")
    for index in range(1, len(parts)):
        matches.extend(status for status in inventory.get((pair_id, "/".join(parts[:index])), ())
                       if status.type == LftpJobStatus.Type.MIRROR)
    return matches


def _child_census_matches(statuses: object, roots: dict, child: str, pair_id: Optional[str]) -> Optional[list]:
    if pair_id not in roots:
        return None
    inventory = _child_census_inventory(statuses, roots)
    return None if inventory is None else _child_census_matches_from_inventory(inventory, child, pair_id)


@dataclass(frozen=True)
class _NativeChildAuthority:
    boundary: _ChildPublicationBoundary
    child_resume: PendingQueueDispatch | None = None


class _PathPairRuntimeRestoreError(ControllerError):
    """Activation failed and the previous collaborators could not be restored."""


class _ControllerProcessStageTimer:
    """Attribute one controller tick to fixed, sequential child stages."""

    def __init__(self, diagnostics: object | None) -> None:
        self.__diagnostics = diagnostics
        self.__metric: Optional[str] = None
        self.__started_at: object = None

    def switch(self, metric: str) -> None:
        self.finish()
        self.__metric = metric
        try:
            self.__started_at = self.__diagnostics.begin_duration(metric) \
                if self.__diagnostics is not None else None
        except Exception:
            self.__started_at = None

    def finish(self) -> None:
        diagnostics, metric, started_at = self.__diagnostics, self.__metric, self.__started_at
        self.__metric = None
        self.__started_at = None
        if diagnostics is None or metric is None or started_at is None:
            return
        try:
            diagnostics.finish_duration(metric, started_at)
        except Exception:
            pass


@dataclass(frozen=True)
class _QueueLaunch:
    command: Controller.Command
    file: ModelFile
    dispatch: PendingQueueDispatch
    invoke: Callable[[], object]
    asynchronous: bool
    stopped_marked: bool
    new_lifecycle: bool
    transport: _QueueTransportAdmission
    exclude_patterns: str | Iterable[str | ExactPathExclusion]
    startup_final: FinalLeafInventory | None = None


@dataclass
class _PendingFolderIntentWrite:
    launch: _FolderWriteCommand
    future: Future[tuple[FolderIntentWrite | None, bool]]
    waiters: list[Controller.Command] = field(default_factory=list)
    cleanup: Future[None] | None = None
    retire_previous: bool = False


@dataclass(frozen=True)
class _FolderQueueSource:
    file_id: str
    path_pair_id: str | None
    source: SystemFile
    source_digest: str
    paths: tuple[str, str, str | None]
    endpoint: tuple[object, ...]


@dataclass(frozen=True)
class _StagingQueueScanWait:
    source: SystemFile
    paths: tuple[str, str, str | None]
    endpoint: tuple[object, ...]
    leaves: tuple[QueueStagingLeaf, ...]
    scan_floor: tuple[str, int]


@dataclass(frozen=True)
class _FolderQueueAuthority:
    source: _FolderQueueSource
    exclusions: tuple[list[str], list[ExactPathExclusion]]
    check_staging: bool


@dataclass(frozen=True)
class _AcceptedGuardedFolderQueue:
    command: Controller.Command
    file: ModelFile
    dispatch: PendingQueueDispatch
    source: _FolderQueueSource
    leaves: tuple[QueueStagingLeaf, ...]


@dataclass(frozen=True)
class _FolderStop:
    command: Controller.Command
    file: ModelFile
    route: StopRoute
    deferred: DeferredQueueIntent | None
    completion: bool
    folder_resume: tuple[str, tuple[str, str]] | None
    marker_before: bool
    predecessor_sequence: int | None
    transfer_paths: tuple[str | None, str | None, str | None, str | None] | None = None
    durable: bool = False


@dataclass(frozen=True)
class _StopRestore:
    operation: _LftpOperation
    completion: LftpCompletion


@dataclass(frozen=True)
class _NativeFolderRetirement:
    attempt: NativeChildAttempt[_NativeChildAuthority]
    identity: tuple[str, str]
    refresh_generation: int
    endpoint: tuple[object, ...]


@dataclass(frozen=True)
class _NativePlacementPublication:
    runtime: NativeChildRuntime
    fence: _PlacementFence
    controls: PlacementCommandScope
    reservation: object
    command: Controller.Command | None
    local_scan: NativeChildScanFence | None
    resume_intent: tuple[str, str] | None
    child_boundary: _ChildPublicationBoundary | None = None


_FolderWriteCommand = _QueueLaunch | _AcceptedGuardedFolderQueue | _FolderStop | _StopRestore | _NativeFolderRetirement
_FOLDER_WRITE_FAILED = ("Folder restart intent could not be revoked", 503)


class _FolderWriteResult(Enum):
    JOINED = "joined"
    UNWRITTEN = "unwritten"
    SUPERSEDED = "superseded"
    FAILED = "failed"

    def failure(self, launch: _FolderWriteCommand) -> tuple[str, int] | None:
        if self is self.FAILED:
            return _FOLDER_WRITE_FAILED
        if self is not self.SUPERSEDED:
            return None
        if isinstance(launch, _NativeFolderRetirement):
            return "Move retry is temporarily unavailable", 409
        if isinstance(launch, (_FolderStop, _StopRestore)):
            return "Stop was superseded", 409
        return "Folder Queue was superseded; retry Queue", 409


@dataclass
class DeferredQueueIntent(DeferredQueueState):
    """Controller-owned Queue intent while scan or collision work settles."""

    command: "Controller.Command"
    file_id: str
    path_pair_id: Optional[str]
    staging_scan_wait: _StagingQueueScanWait | None = None
    # Runtime-only, root-owned comparison batch. Each entry retains the
    # independent physical twins and source authority before any claim.
    collision_leaf_batch: QueueCollisionBatch | None = None
    collision_claim_fallback: bool = False
    collision_claim_failure: CollisionLeafTrace | None = None
    prepared_collision_claim: CollisionClaim | None = field(default=None, repr=False, compare=False)
    collision_terminal_reason: str | None = None
    stop_marker_at_defer: bool = False
    stop_settlement: Optional[StopSettlement] = None
    # Diagnostic-only rate limit for retained Queue wait snapshots. It never
    # participates in retry/admission decisions and is not persisted.
    diagnostic_last_wait_monotonic: Optional[float] = field(default=None, repr=False, compare=False)
    # Diagnostic-only deduplication/throttle for scan-result intake. These
    # values never participate in Queue authority or survive persistence.
    diagnostic_last_scan_record: object = field(default=None, repr=False, compare=False)


@dataclass(slots=True)
class _RetryFirstClaim:
    command: Controller.Command | None
    target: RootProofTarget
    scanner: ScannerProcess
    admitted_statuses: list[LftpJobStatus] | None
    publication_epoch: int
    requested_census: bool = False

    @property
    def file_id(self) -> str:
        return self.target.file_id

    @property
    def path_pair_id(self) -> str:
        return self.target.pair_id


@dataclass(slots=True)
class _CollisionPreparation:
    intent: DeferredQueueIntent | _RetryFirstClaim
    root: str
    source: str
    destination: str
    source_signature: Signature
    destination_signature: Signature
    epoch: int
    lifecycle: int
    scan_token: tuple[str, int]
    invalidation: int | None
    tracker: _MoveMutationTracker
    trace: CollisionLeafTrace
    cancelled: Event = field(default_factory=Event)
    future: Future[collision_claim.PreparedCollisionSidecar | CollisionClaim | None] | None = None
    sidecar: collision_claim.PreparedCollisionSidecar | None = None
    restore: Future[None] | None = None
    retry_restore_at: float = 0.0
    merge_roots: tuple[str, str] | None = None
    prefix_tracker: _MoveMutationTracker | None = None
    rename_admitted: bool = False


@dataclass(slots=True, kw_only=True)
class _QueueCollisionTerminal(collision_claim.CollisionTerminalFence):
    intent: DeferredQueueIntent
    lifecycle: int
    batch: QueueCollisionBatch
    index: int


@dataclass(slots=True)
class _CollisionSettlement:
    claim: CollisionClaim
    epoch: int
    settled: Future[None] = field(default_factory=Future)
    attempt: Future[collision_claim.CollisionSettlement | bool | None] | None = None
    retry_at: float = 0.0
    scope: collision_claim.CollisionTerminalFence | None = None
    cancelled: Event = field(default_factory=Event)
    synchronous: bool = False


@dataclass(frozen=True)
class _QueueTransportAdmission:
    folder_resume_progress: SavedFolderProof | None
    pending_completion: bool
    stop_boundary: bool
    local_root_proven: bool
    collision: QueueCollisionObservation
    deferred_intent: DeferredQueueIntent | None


_LFTP_STATUS_AUTHORITY_COUNT_LIMIT = 32
_PERFORMANCE_DIAGNOSTIC_STATUS_SCAN_LIMIT = 10000

_LFTP_EXECUTOR_TRACE_CATEGORY = "transfer.lftp.executor"
_LFTP_EXECUTOR_TRACE_SCHEMA = "lftp.executor.v1"
_LFTP_EXECUTOR_ACTIONS = frozenset({"queue", "stop", "status", "reconfigure", "unknown"})
_LFTP_EXECUTOR_OUTCOMES = frozenset({
    "attempted", "enqueued", "failed", "running", "returned", "exception",
    "accepted", "rejected", "error", "cancelled", "unknown",
})
_LFTP_EXECUTOR_EXCEPTION_FAMILIES = frozenset({
    "timeout", "os_error", "eof", "parser", "runtime", "cancelled", "unknown",
})
_LFTP_EXECUTOR_PHASES = frozenset({
    "enqueue_attempt", "enqueue_returned", "enqueue_failed", "worker_enter",
    "worker_return", "worker_exception", "harvest",
})


def _lftp_executor_trace_enabled(trace: object, level: Optional[str] = None) -> bool:
    """Use existing explicit policy controls for detailed executor records.

    The detailed executor stream remains controlled by its existing category
    and level policy. Queue lifecycle info/warning observations are emitted by
    the ordinary flow recorder and do not require this detailed stream.
    """
    try:
        explicitly_configured = getattr(trace, "is_explicitly_configured", None)
        if not callable(explicitly_configured) or explicitly_configured(
                _LFTP_EXECUTOR_TRACE_CATEGORY
        ) is not True:
            return False
        if level is not None:
            return _breadcrumb_effectively_enabled(trace, _LFTP_EXECUTOR_TRACE_CATEGORY, level)
        return any(
            _breadcrumb_effectively_enabled(trace, _LFTP_EXECUTOR_TRACE_CATEGORY, candidate)
            for candidate in ("debug", "info", "warning")
        )
    except Exception:
        return False


def _lftp_executor_action(value: object) -> str:
    return value if isinstance(value, str) and value in _LFTP_EXECUTOR_ACTIONS else "unknown"


def _lftp_executor_outcome(value: object) -> str:
    return value if isinstance(value, str) and value in _LFTP_EXECUTOR_OUTCOMES else "unknown"


def _lftp_executor_correlation(value: object) -> Optional[str]:
    prefix = "lftp-executor:"
    if not isinstance(value, str) or not value.startswith(prefix):
        return None
    suffix = value[len(prefix):]
    if len(suffix) != 16 or any(character not in "0123456789abcdef" for character in suffix):
        return None
    return value

_TRANSFER_STOP_TRACE_CATEGORY = "transfer.stop"
_TRANSFER_STOP_TRACE_SCHEMA = "transfer_stop.v1"
_TRANSFER_STOP_TRACE_SOURCES = frozenset({"stop", "queue", "rollback"})
_TRANSFER_STOP_TRACE_OUTCOMES = frozenset({"pending", "success", "error", "rejected"})
_TRANSFER_STOP_TRACE_REASONS = frozenset({
    "none", "backend_error", "backend_rejected", "executor_unavailable",
    "stale_operation", "marker_not_observed",
})
_QUEUE_LIFECYCLE_RESET_TRACE_SCHEMA = "fractional_mtime_redownload.queue_lifecycle_reset.v1"
_QUEUE_TRACE_MAX_EPOCH = 2_147_483_647


_COLLISION_CLAIM_SCAN_LIMIT = 128
_EMPTY_RETIRED_DIRECTORY_SCAN_LIMIT = 128
_EMPTY_RETIRED_DIRECTORY_TREE_LIMIT = 1024
_RETIREMENT_CLEANUP_OUTCOMES = frozenset(("removed", "retained", "skipped", "bounded"))
_RETIREMENT_CLEANUP_REASONS = frozenset((
    "empty_tree", "sidecar", "not_directory", "symlink_reparse", "mount",
    "cross_device", "nonempty", "scan_bound", "tree_bound", "scan_error",
    "race", "rmdir_error",
))


class _PlacementHistory(Enum):
    RETAIN = "retain"
    CLEAR_EXTRACTED = "clear_extracted"
    PROJECT = "project"


class Controller:
    """
    Top-level class that controls the behaviour of the app
    """
    MoveFromStagingResult = MoveFromStagingResult

    __MAX_MOVE_FAILURES = 4
    __MOVE_RETRY_DELAYS = (2, 10, 30)
    # The HTTP caller may stop waiting at 30 seconds. Bound renewal from the
    # time the command is created, including time spent waiting for dispatch.
    _RETRY_MOVE_CENSUS_TIMEOUT_SECONDS = 20.0
    _FINALIZED_RETRY_MAX_ENTRIES = 4096
    _FINALIZED_RETRY_MAX_DEPTH = 64
    _FINALIZED_RETRY_INSPECTION_SECONDS = 1.0
    __AUXILIARY_WORKER_IDLE_GRACE_IN_SECS = 2.0
    __AUXILIARY_START_TIMEOUT_IN_SECS = 5.0
    _ACTIVE_PROCESS_INTERVAL_SECONDS = 0.1
    _IDLE_HEALTH_INTERVAL_SECONDS = 10.0
    # The initial scan-authority handoff has its own normal bound.  A later
    # collision rescan keeps its existing generation/failure policy and is
    # intentionally not covered here.
    _DEFERRED_INITIAL_RESCAN_TIMEOUT_IN_SECS = Constants.INITIAL_SCAN_AUTHORITY_TIMEOUT_IN_SECS
    _EXPERIMENTAL_AUTHORITY_TIMEOUT_ENV = "INCOMING_RECOVERY_EXPERIMENTAL_AUTHORITY_TIMEOUT_SECS"
    _FULL_SCAN_OPERATION = "full_scan"
    _FULL_SCAN_SCHEMA = "full_scan.v1"
    _FULL_SCAN_MAX_GENERATION = 2_147_483_647

    @classmethod
    def _incoming_recovery_debug_enabled(cls) -> bool:
        """Return true only for the exact maintainer-authorized debug image gate."""
        return os.environ.get(cls._EXPERIMENTAL_AUTHORITY_TIMEOUT_ENV) == "600"

    @classmethod
    def _initial_rescan_timeout_seconds(cls) -> float:
        """Return the normal initial scan-authority fence."""
        return float(cls._DEFERRED_INITIAL_RESCAN_TIMEOUT_IN_SECS)

    @classmethod
    def _full_scan_result(
            cls,
            accepted: bool,
            local_generation: object,
            remote_generation: object,
            dispatch: str,
            reason: str,
    ) -> dict[str, object]:
        def bounded_generation(generation: object) -> int | None:
            return generation if type(generation) is int and \
                0 <= generation <= cls._FULL_SCAN_MAX_GENERATION else None

        return {
            "schema": cls._FULL_SCAN_SCHEMA,
            "accepted": accepted,
            "rejected": not accepted,
            "operation": cls._FULL_SCAN_OPERATION,
            "local_generation": bounded_generation(local_generation),
            "remote_generation": bounded_generation(remote_generation),
            "dispatch": dispatch,
            "reason": reason,
        }

    @classmethod
    def _full_scan_generation(cls, scan_process: object) -> int | None:
        try:
            generation = getattr(scan_process, "generation", None)
        except Exception:
            return None
        return generation if type(generation) is int and \
            0 <= generation <= cls._FULL_SCAN_MAX_GENERATION else None

    __context: Context
    __persist: ControllerPersist
    __command_queue: Queue[Controller.Command]
    __model: Model
    __model_file_command_identities: tuple[ModelFileCommandIdentity, ...]
    __model_builder: ModelBuilder
    __updater: ModelUpdater
    __path_pairs_by_id: dict[str, PathPair]
    __path_pair_staging_paths: dict[str, str]
    __explicit_staging_path_configured: bool
    __active_scanner: ActiveScannerRuntime
    __local_scanner: LocalScannerRuntime
    __remote_scanner: RemoteScannerRuntime
    __active_scan_process: ScannerProcess
    __local_scan_process: ScannerProcess
    __remote_scan_process: ScannerProcess
    __remote_scan_lease: Optional[RemoteScanLease]
    __extract_worker: AuxiliaryProcess[ExtractProcess]
    __validate_worker: AuxiliaryProcess[ValidateProcess]
    __lftp: Lftp | RcloneTransferBackend
    __mp_logger: MultiprocessingLogger
    __active_downloading_file_names: list[tuple[str, Optional[str], Optional[str]]]
    __active_extracting_file_names: list[tuple[str, Optional[str], Optional[str]]]
    __prev_downloading_file_names: set[tuple[str, Optional[str], Optional[str]]]
    __pending_completion_file_names: set[tuple[str, Optional[str], Optional[str]]]
    __pending_completion_authority_rebuild_ids: set[str]
    __pending_completion_progress: PendingCompletionProgress
    __move_retry_due: dict[str, datetime]
    __move_attempt_reservations: dict[str, object]
    __deferred_move_file_ids: set[str]
    __malformed_status_only_file_ids: set[str]
    __pending_auto_purge_file_ids: set[str]
    __last_lftp_statuses: Optional[list[LftpJobStatus]]
    __next_lftp_status_poll_at: Optional[datetime]
    __lftp_idle_status_authoritative: bool
    __lftp_status_cache_expires_at: Optional[datetime]
    __command_processes: CommandProcesses
    __remote_delete_success_listeners: list[Callable[[ModelFile], None]]
    _download_starts: DownloadStartLifecycle
    __startup_validation_error: Optional[str]
    __path_pair_runtime_error: Optional[str]
    __stop_resume_trace_cycle_id: int
    __target_archive_trace_file_id: Optional[str]
    __target_archive_trace_last_signature: Optional[str]
    __temp_diag_file_id: Optional[str]
    __temp_diag_last_signature: Optional[str]

    # ModelUpdater intentionally shares this controller-owned runtime state.
    # The explicit mangled aliases describe that combined strict boundary
    # without adding a public interface or changing the runtime representation.
    _Controller__context: Context
    _Controller__persist: ControllerPersist
    _Controller__model: Model
    _Controller__model_file_command_identities: tuple[ModelFileCommandIdentity, ...]
    _Controller__model_builder: ModelBuilder
    _Controller__path_pairs_by_id: dict[str, PathPair]
    _Controller__active_scan_process: ScannerProcess
    _Controller__local_scan_process: ScannerProcess
    _Controller__remote_scan_process: ScannerProcess
    _Controller__lftp: Lftp | RcloneTransferBackend
    _Controller__active_downloading_file_names: list[tuple[str, Optional[str], Optional[str]]]
    _Controller__active_extracting_file_names: list[tuple[str, Optional[str], Optional[str]]]
    _Controller__prev_downloading_file_names: set[tuple[str, Optional[str], Optional[str]]]
    _Controller__pending_completion_file_names: set[tuple[str, Optional[str], Optional[str]]]
    _Controller__pending_completion_authority_rebuild_ids: set[str]
    _Controller__pending_completion_progress: PendingCompletionProgress
    _Controller__move_retry_due: dict[str, datetime]
    _Controller__move_attempt_lock: Lock
    __copy_ownership: Optional[MoveCopyOwnership] = None
    _Controller__move_attempt_reservations: dict[str, object]
    _Controller__deferred_move_file_ids: set[str]
    _Controller__malformed_status_only_file_ids: set[str]
    _Controller__pending_auto_purge_file_ids: set[str]
    _Controller__last_lftp_statuses: Optional[list[LftpJobStatus]]
    _Controller__next_lftp_status_poll_at: Optional[datetime]
    _Controller__lftp_status_poll_retry_seconds: int
    _Controller__lftp_status_cache_expires_at: Optional[datetime]
    _Controller__lftp_status_cache_max_age_seconds: int
    _Controller__lftp_status_poll_retry_active: bool
    _Controller__startup_recovery_done: bool
    _Controller__startup_recovered_path_pair_ids: set[Optional[str]]
    _Controller__exclude_patterns: str
    _Controller__model_lock: RLock
    _Controller__MAX_MOVE_FAILURES: int
    _Controller__MOVE_RETRY_DELAYS: tuple[int, ...]

    class Command:
        """
        Class by which clients of Controller can request Actions to be executed
        Supports callbacks by which clients can be notified of action success/failure
        Note: callbacks will be executed in Controller thread, so any heavy computation
              should be moved out of the callback
        """
        class Action(Enum):
            QUEUE = 0
            STOP = 1
            EXTRACT = 2
            DELETE_LOCAL = 3
            DELETE_REMOTE = 4
            VALIDATE = 5
            RETRY_MOVE = 6

        class ICallback(ABC):
            """Command callback interface"""
            @abstractmethod
            def on_success(self) -> None:
                """Called on successful completion of action"""
                pass

            @abstractmethod
            def on_failure(self, error: str, error_code: int = 400) -> None:
                """Called on action failure"""
                pass

        def __init__(self,
                     action: Action,
                     filename: str,
                     flow_id: Optional[str] = None,
                     origin: str = "manual"):
            self.action = action
            self.filename = filename
            self.flow_id = flow_id
            # Diagnostic-only identity for the admitted Queue operation.  It
            # is assigned once an operation sequence exists so callbacks can
            # still join the same opaque flow after pending dispatch state is
            # retired; it never participates in Queue decisions.
            self.queue_trace_flow_id: Optional[str] = None
            self.queue_deadline_monotonic: Optional[float] = None
            # Diagnostic-only completion correlation for the admitted Queue
            # operation.  This uses the same process-local opaque file identity
            # as ModelUpdater's completion emitter and is never persisted.
            self.completion_trace_correlation: Optional[str] = None
            # Optional fixed-shape source timing for existing command INFO
            # breadcrumbs. It never participates in command decisions.
            self.diagnostic_timing: Optional[dict[str, object]] = None
            self.origin = origin
            self.saved_folder_result: SavedFolderReadResult | None = None
            self.callbacks: List[Controller.Command.ICallback] = []
            self.duplicate_waiter_count = 0
            self.delete_identity = filename
            self._placement_command: Optional[PlacementCommand] = None
            self.auto_purge: AutoPurgeRequest | None = None
            self.local_delete_preparation: LocalDeletePreparation | None = None
            self.lifecycle_token: Optional[tuple[int, int]] = None
            self.retry_move_guard: Optional[str] = None
            self.retry_collision_result: RetryCollisionDecision | None = None
            self.retry_collision_fallback = False
            self.retry_move_census_deadline = (
                time.monotonic() + Controller._RETRY_MOVE_CENSUS_TIMEOUT_SECONDS
                if action == Controller.Command.Action.RETRY_MOVE else 0.0
            )
            self.retry_move_census: Optional[RetryMoveCensus] = None
            self.retry_root_result: Optional[tuple[RootProofAuthority, Optional[RootProof]]] = None
            self.retry_move_copy: Optional[_ManualRetryMove[Controller.Command]] = None

        def add_callback(self, callback: ICallback) -> None:
            self.callbacks.append(callback)

        @property
        def placement_command(self) -> PlacementCommand:
            captured = self._placement_command
            action = getattr(self.action, "name", None)
            if (captured is None or captured.action != action or captured.filename != self.filename
                    or captured.delete_identity != self.delete_identity):
                captured = PlacementCommand.capture(action, self.filename, self.delete_identity)
                self._placement_command = captured
            return captured

    CommandProcessWrapper = CommandProcess

    _MAX_CONCURRENT_COMMAND_PROCESSES = 8
    _MAX_PENDING_DELETE_COMMANDS = _MAX_CONCURRENT_COMMAND_PROCESSES * 2
    _MAX_DUPLICATE_DELETE_WAITERS = _MAX_CONCURRENT_COMMAND_PROCESSES
    _DELETE_COMMAND_STALE_TIMEOUT_IN_SECS = 10 * 60

    @staticmethod
    def __lftp_status_refresh_timing(interval_ms_downloading_scan: int) -> tuple[int, int]:
        # Keep the unhealthy retry window close to the downloading scan
        # cadence so a brief lftp hiccup does not pin a finished transfer in
        # a stale state.
        lftp_status_poll_retry_seconds = max(1, int(interval_ms_downloading_scan / 1000))
        lftp_status_cache_max_age_seconds = max(3, lftp_status_poll_retry_seconds * 3)
        return lftp_status_poll_retry_seconds, lftp_status_cache_max_age_seconds

    @staticmethod
    def _is_missing_startup_value(value: object) -> bool:
        return value is None or (
            isinstance(value, str) and (value.strip() == "" or value == "<replace me>")
        )

    @staticmethod
    def __require_runtime_path(value: object, field_name: str) -> str:
        if not isinstance(value, str) or not value:
            raise ControllerError("Missing validated runtime path: {}".format(field_name))
        return value

    @staticmethod
    def __require_runtime_int(value: object, field_name: str) -> int:
        if type(value) is not int:
            raise ControllerError("Missing validated runtime integer: {}".format(field_name))
        return value

    @staticmethod
    def __require_runtime_bool(value: object, field_name: str) -> bool:
        if type(value) is not bool:
            raise ControllerError("Missing validated runtime boolean: {}".format(field_name))
        return value

    @staticmethod
    def __runtime_int_or_default(value: object, default: int) -> int:
        return value if type(value) is int else default

    @staticmethod
    def __runtime_bool_or_default(value: object, default: bool) -> bool:
        return value if type(value) is bool else default

    @staticmethod
    def __runtime_str_or_default(value: object, default: str) -> str:
        return value if isinstance(value, str) else default

    def __set_transfer_path_pairs(self, path_pairs: list[PathPair]) -> None:
        backend = cast(_PathPairTransferBackend, self.__lftp)
        backend.set_path_pairs(path_pairs)

    @staticmethod
    def __get_exclude_patterns(config: object) -> str:
        controller_exclude_patterns = getattr(config, "_Controller__exclude_patterns", None)
        if isinstance(controller_exclude_patterns, str):
            return controller_exclude_patterns
        config_obj = getattr(config, "config", config)
        general_cfg = getattr(config_obj, "general", None)
        exclude_patterns = getattr(general_cfg, "exclude_patterns", "")
        return exclude_patterns if isinstance(exclude_patterns, str) else ""

    def __transfer_exclude_patterns(
            self, file_id: str, is_dir: bool, flow_id: Optional[str] = None,
            path_pair_id: Optional[str] = None,
            local_root_proof: Optional[tuple[SystemFile, str, int]] = None,
            startup_final: FinalLeafInventory | None = None,
    ) -> str | list[str | ExactPathExclusion]:
        configured_patterns = Controller.__get_exclude_patterns(self)
        patterns = parse_exclude_patterns(configured_patterns)
        trace_enabled = _fractional_queue_trace_enabled(self)
        if not is_dir:
            _record_fractional_queue_trace(self, file_id, "queue_exclusion_serialization", lambda: {
                "schema": "fractional_mtime_redownload.queue_exclusion_serialization.v2",
                "configured_patterns_present": bool(patterns),
                "exact_leaf_candidates_present": False,
                "exact_exclusions_serialized": False,
                "exact_exclusion_count": 0,
                "serialization_skipped": False,
                "serialized_exclusions_present": bool(patterns),
                "result": "configured_only",
            }, flow_id=flow_id)
            return configured_patterns
        trusted_patterns: list[ExactPathExclusion] = []
        remote_reconciled = getattr(self, "_Controller__reconciled_remote_path_pair_ids", set())
        # A newer scan in another pair does not invalidate this admitted root.
        # Use the same scoped proof for exclusion that authorizes Queue.
        _, local_session, local_generation = local_root_proof or (None, None, None)
        trusted_paths = startup_final.paths if startup_final is not None else self.__model_builder.get_trusted_final_leaf_paths(
            file_id,
            local_scan_session=local_session,
            local_scan_generation=local_generation,
            remote_path_pair_ready=isinstance(remote_reconciled, set) and path_pair_id in remote_reconciled,
        )
        serialization_skipped = 0
        for relative_path in trusted_paths:
            try:
                exact_path = ExactPathExclusion(relative_path)
            except (TypeError, ValueError):
                # A Linux filename can contain control characters which neither
                # transport can safely encode in its command grammar.  Keep
                # user globs and redownload that uncertain leaf instead.
                if trace_enabled:
                    serialization_skipped += 1
                continue
            if exact_path not in trusted_patterns:
                trusted_patterns.append(exact_path)
        if not trusted_patterns:
            _record_fractional_queue_trace(self, file_id, "queue_exclusion_serialization", lambda: {
                "schema": "fractional_mtime_redownload.queue_exclusion_serialization.v2",
                "configured_patterns_present": bool(patterns),
                "exact_leaf_candidates_present": bool(trusted_paths),
                "exact_exclusions_serialized": False,
                "exact_exclusion_count": 0,
                "serialization_skipped": serialization_skipped > 0,
                "serialized_exclusions_present": bool(patterns),
                "result": "configured_only",
            }, flow_id=flow_id)
            return configured_patterns
        result = [*patterns, *trusted_patterns]
        _record_fractional_queue_trace(self, file_id, "queue_exclusion_serialization", lambda: {
            "schema": "fractional_mtime_redownload.queue_exclusion_serialization.v2",
            "configured_patterns_present": bool(patterns),
            "exact_leaf_candidates_present": bool(trusted_paths),
            "exact_exclusions_serialized": bool(trusted_patterns),
            "exact_exclusion_count": len(trusted_patterns),
            "serialization_skipped": serialization_skipped > 0,
            "serialized_exclusions_present": bool(result),
            "result": "configured_plus_exact",
        }, flow_id=flow_id)
        return result

    def __queue_staging_plan(
            self, file: ModelFile, *, wait_for_local_scan: bool = False,
    ) -> tuple[QueueStagingLeaf, ...] | _StagingQueueScanWait | None:
        """Freeze complete leaves of this root before native mirror enumeration."""
        proof = self.__current_local_root_scan_proof(file, allow_reconciled=True)
        candidates = self.__model_builder.get_queue_staging_leaves(file.file_id, expected_source=proof[0] if proof else None)
        if candidates is None:
            return None
        if not isinstance(candidates, tuple) or not candidates:
            return ()
        if (proof is None and not wait_for_local_scan) or not self.__has_current_lftp_ownership_census() or \
                not self.__queue_staging_scope_clear(file.full_path, file.path_pair_id, file.file_id, candidates):
            return None
        if proof is not None:
            return candidates
        observations: dict[str, object] = {}
        self.__current_local_root_scan_proof(file, observations, allow_reconciled=True)
        if observations.get("reason") != "below_work_floor":
            return None
        snapshot = self.__local_scan_process.root_scan_authority_snapshot(file.path_pair_id)
        source = self.__model_builder.get_remote_source_root(file.file_id)
        paths = self.__folder_queue_paths(file.path_pair_id)
        if snapshot is None or paths is None or source is None:
            return None
        return _StagingQueueScanWait(
            source, paths, self.__folder_queue_endpoint(), candidates, (snapshot[0], snapshot[2]),
        )

    def __queue_staging_scope_clear(
            self, name: str, pair_id: Optional[str], file_id: str, leaves: tuple[QueueStagingLeaf, ...],
            *, own_dispatch: bool = False, coalescing: bool = False,
    ) -> bool:
        overlaps = ScopedOwnerOverlap(pair_id, (name,), include_unscoped=True)
        owner_ids = set(self.__deferred_queue_intents) | self.__pending_command_dispatch_file_ids
        owner_ids.discard(file_id)
        owner_ids.update(self.__pending_queues, self.__accepted_child_resumes)
        if own_dispatch:
            owner_ids.discard(file_id)
        with self.__command_queue.mutex:
            for command in self.__command_queue.queue:
                if command_affects_transfer_paths(command) and \
                        not (coalescing and command.action is Controller.Command.Action.QUEUE and command.filename == file_id):
                    owner_ids.add(command.filename)
        owner_ids.update(wrapper.file_id for wrapper in self.__command_processes)
        native_ids = self.__lftp_owner.non_status_file_ids(except_queue=file_id if own_dispatch else None)
        if any(map(overlaps, owner_ids)) or any(overlaps(status.file_id) for status in self.__last_lftp_statuses) or \
                any(native_id is None or overlaps(native_id) for native_id in native_ids):
            return False
        return not self.__is_explicitly_stopped(name, pair_id) and not any(
            self.__is_explicitly_stopped(name + "/" + leaf.relative_path, pair_id) for leaf in leaves
        )

    def __queue_staging_dispatch_current(
            self, file_id: str, pending: PendingQueueDispatch, guard: StagingQueueGuard,
            staging_path: str | None, relative_path: str,
    ) -> _QueueStagingAuthority:
        deadline = guard.deadline
        if deadline is not None and time.monotonic() >= deadline:
            return _QueueStagingAuthority.EXPIRED
        if staging_path is None or guard.final_path is None or not self.__queue_staging_plan_has_custody(
                staging_path, guard.final_path, relative_path, guard.leaves,
        ):
            return _QueueStagingAuthority.CHANGED
        # Only the small authority snapshot needs the work lock. The storage
        # checks and backend prompt run outside it.
        lock = self.__work_state_lock
        wait = HOLD_LIMIT_NS / 1_000_000_000
        if deadline is not None:
            wait = min(wait, deadline - time.monotonic())
        if wait <= 0:
            return _QueueStagingAuthority.EXPIRED
        if not lock.acquire(timeout=wait):
            return _QueueStagingAuthority.WORK_LOCK_BUSY
        try:
            if deadline is not None and time.monotonic() >= deadline:
                return _QueueStagingAuthority.EXPIRED
            current = self.__pending_queues.owns(file_id, pending) and \
                self.__path_pair_refresh_generation == guard.refresh_generation and not self.__path_pair_refresh_requested and \
                not self.__lftp_owner.closing and \
                pending.path_pair_id in self.__reconciled_remote_path_pair_ids and \
                self.__model_builder.get_remote_source_root(file_id) is guard.remote_root and \
                self.__queue_staging_scope_clear(pending.name, pending.path_pair_id, file_id, guard.leaves, own_dispatch=True)
            return _QueueStagingAuthority.CURRENT if current else _QueueStagingAuthority.CHANGED
        finally:
            lock.release()

    def __queue_staging_plan_has_custody(
            self, staging: str, final: str, name: str, leaves: tuple[QueueStagingLeaf, ...],
    ) -> bool:
        """Check only planned paths in the transfer worker using no-follow descriptors."""
        if staging == final or os.name != "posix" or os.stat not in os.supports_dir_fd:
            return False
        flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW

        def stable_leaf(directory: str, parts: list[str], stage: bool) -> Optional[os.stat_result]:
            parent = os.open(directory, flags)
            leaf = parts[-1]
            opened = directory
            try:
                for component in parts[:-1]:
                    try:
                        child = os.open(component, flags, dir_fd=parent)
                    except FileNotFoundError:
                        # Only absence under the still-named, anchored parent
                        # is evidence that a placed child left this tree.
                        if os.path.samestat(os.fstat(parent), os.lstat(opened)):
                            return None
                        raise OSError("Queue plan parent changed")
                    os.close(parent)
                    parent = child
                    opened = os.path.join(opened, component)

                def named(entry: str) -> Optional[os.stat_result]:
                    try:
                        return os.stat(entry, dir_fd=parent, follow_symlinks=False)
                    except FileNotFoundError:
                        return None

                initial = named(leaf)
                if stage and any(named(leaf + suffix) is not None for suffix in (
                        Constants.LFTP_TEMP_FILE_SUFFIX, ".lftp-pget-status",
                        Constants.LFTP_TEMP_FILE_SUFFIX + ".lftp-pget-status",
                )):
                    raise OSError("Queue plan staging checkpoint changed")
                current = named(leaf)
                if initial != current or (initial is not None and current is not None and (
                        initial.st_mtime_ns != current.st_mtime_ns or initial.st_ctime_ns != current.st_ctime_ns
                )):
                    raise OSError("Queue plan leaf changed")
                if not os.path.samestat(os.fstat(parent), os.lstat(opened)):
                    raise OSError("Queue plan parent changed")
                return current
            finally:
                os.close(parent)

        try:
            for leaf in leaves:
                parts = [name, *leaf.relative_path.split("/")]
                if any(part in ("", ".", "..") or "/" in part or "\\" in part or "\x00" in part
                       for part in parts):
                    return False
                staged = stable_leaf(staging, parts, True)
                placed = stable_leaf(final, parts, False)
                if staged is not None:
                    if placed is not None or not stat.S_ISREG(staged.st_mode) or \
                            staged.st_nlink != 1 or staged.st_size != leaf.size or \
                            staged.st_mtime_ns != leaf.staging_mtime_ns or \
                            datetime.fromtimestamp(staged.st_ctime) != leaf.staging_created_at:
                        return False
                else:
                    if placed is None or not stat.S_ISREG(placed.st_mode) or placed.st_size != leaf.size or \
                            (placed.st_mtime_ns != leaf.remote_mtime_ns and (
                                placed.st_mtime_ns % 1_000_000_000 != 0 or
                                placed.st_mtime_ns // 1_000_000_000 != leaf.remote_mtime_ns // 1_000_000_000
                            )):
                        return False
        except (OSError, ValueError, OverflowError):
            return False
        return True

    @staticmethod
    def collect_missing_startup_fields(
        config: Config,
        args: Optional[Args] = None,
        path_pair_manager: Optional[PathPairManager] = None,
    ) -> List[str]:
        def _append_missing(section_name: str, field_name: str, value: object) -> None:
            if Controller._is_missing_startup_value(value):
                missing_fields.append("{}.{}".format(section_name, field_name))

        missing_fields: List[str] = []
        enabled_path_pairs = []
        if path_pair_manager is not None:
            try:
                enabled_path_pairs = list(path_pair_manager.get_enabled_pairs() or [])
            except Exception:
                enabled_path_pairs = []
        require_legacy_paths = len(enabled_path_pairs) == 0

        lftp_cfg = getattr(config, "lftp", None)
        controller_cfg = getattr(config, "controller", None)
        general_cfg = getattr(config, "general", None)
        autoqueue_cfg = getattr(config, "autoqueue", None)

        transfer_backend = getattr(lftp_cfg, "transfer_backend", "lftp")
        # The controller always starts Lftp, so the username remains required
        # even when key-based auth is enabled. Password auth is conditional.
        _append_missing("Lftp", "remote_address", getattr(lftp_cfg, "remote_address", None))
        _append_missing("Lftp", "remote_username", getattr(lftp_cfg, "remote_username", None))
        transfer_protocol = getattr(lftp_cfg, "protocol", "sftp")
        _append_missing("Lftp", "protocol", transfer_protocol)
        if getattr(lftp_cfg, "use_ssh_key", None) is False or (
            transfer_backend == "lftp" and transfer_protocol == "ftps"
        ):
            _append_missing("Lftp", "remote_password", getattr(lftp_cfg, "remote_password", None))
        if transfer_backend == "lftp" and transfer_protocol == "ftps":
            _append_missing("Lftp", "remote_ftp_port", getattr(lftp_cfg, "remote_ftp_port", None))
        for field_name in (
            "remote_port",
            "remote_path_to_scan_script",
            "use_ssh_key",
            "use_temp_file",
            "num_max_parallel_downloads",
            "num_max_parallel_files_per_download",
            "num_max_connections_per_root_file",
            "num_max_connections_per_dir_file",
            "num_max_total_connections",
        ):
            _append_missing("Lftp", field_name, getattr(lftp_cfg, field_name, None))

        if require_legacy_paths:
            for field_name in ("remote_path", "local_path"):
                _append_missing("Lftp", field_name, getattr(lftp_cfg, field_name, None))

        for field_name in (
            "interval_ms_remote_scan",
            "interval_ms_local_scan",
            "interval_ms_downloading_scan",
        ):
            _append_missing("Controller", field_name, getattr(controller_cfg, field_name, None))

        controller_use_local_path_as_extract_path = getattr(
            controller_cfg,
            "use_local_path_as_extract_path",
            None,
        )
        _append_missing(
            "Controller",
            "use_local_path_as_extract_path",
            controller_use_local_path_as_extract_path,
        )
        if controller_use_local_path_as_extract_path is False:
            _append_missing("Controller", "extract_path", getattr(controller_cfg, "extract_path", None))

        _append_missing("General", "verbose", getattr(general_cfg, "verbose", None))
        _append_missing("AutoQueue", "auto_delete_remote", getattr(autoqueue_cfg, "auto_delete_remote", None))

        if args is not None:
            _append_missing("Args", "local_path_to_scanfs", getattr(args, "local_path_to_scanfs", None))

        return missing_fields

    def __initialize_startup_validation_failure(self, missing_fields: List[str]) -> None:
        error_message = Localization.Error.SETTINGS_INCOMPLETE_FIELDS.format(", ".join(missing_fields))
        self.__initialize_startup_failure(error_message)

    def __initialize_startup_failure(self, error_message: str) -> None:
        self.__startup_validation_error = error_message
        self.__context.status.server.up = False
        self.__context.status.server.error_msg = error_message
        self.logger.error(error_message)
        self.__password = None
        self.__ssh_password = None
        self.__transfer_password = None
        self.__staging_path = ""
        self.__explicit_staging_path_configured = False
        # These attributes are unavailable only in the explicit failed-startup
        # state. Keep that exceptional runtime representation out of their
        # normal operational types; public lifecycle methods gate this state.
        failed_startup_attributes = (
            "__lftp",
            "__legacy_local_path",
            "__legacy_remote_path",
            "__active_scanner",
            "__local_scanner",
            "__remote_scanner",
            "__active_scan_process",
            "__local_scan_process",
            "__remote_scan_process",
            "__remote_scan_lease",
            "__extract_worker",
            "__validate_worker",
            "__mp_logger",
        )
        for attribute_name in failed_startup_attributes:
            object.__setattr__(self, "_Controller{}".format(attribute_name), None)
        self.__active_downloading_file_names = []
        self.__active_extracting_file_names = []
        self.__deferred_queue_intents = {}
        self.__scan_authority_tokens = {"local": {}, "remote": {}}
        self.__active_scan_force_file_ids = set()
        self.__active_scan_ready_file_ids = set()
        self.__next_active_scan_force_at = None
        self.__prev_downloading_file_names = set()
        self.__pending_completion_file_names = set()
        self.__pending_completion_authority_rebuild_ids = set()
        self.__active_scan_lftp_roots_awaiting = set()
        self.__active_scan_lftp_roots_seen = set()
        self.__pending_completion_progress = PendingCompletionProgress()
        self.__collision_compare_lock = Lock()
        self.__collision_compare_executor = None
        self.__collision_compare_future = None
        self.__collision_compare_key = None
        self.__collision_compare_result = None
        self.__collision_compare_claim = None
        self.__collision_compare_cancel_event = None
        self.__collision_preparation: _CollisionPreparation | None = None
        self.__collision_settlement: _CollisionSettlement | None = None
        self.__collision_compare_epoch = 0
        self.__move_retry_due = {}
        self.__child_final_move_retry_due = {}
        self.__child_final_move_failure_counts = {}
        self.__move_attempt_reservations = {}
        self.__move_attempt_lock = Lock()
        self.__deferred_move_file_ids = set()
        self.__malformed_status_only_file_ids = set()
        self.__pending_auto_purge_file_ids = set()
        self.__exclude_patterns = ""
        self.__last_lftp_statuses = []
        self.__status_diagnostic_cache = None
        self.__status_diagnostic_snapshot = None
        self.__next_lftp_status_poll_at = None
        self.__lftp_idle_status_authoritative = False
        self.__lftp_status_poll_retry_seconds = 1
        self.__lftp_status_cache_expires_at = None
        self.__lftp_status_poll_retry_active = False
        # Diagnostic-only lineage for the current PTY status poll.  It is
        # intentionally ephemeral and never participates in transfer state.
        self.__lftp_status_poll_correlation = None
        self.__startup_recovery_done = False
        self.__startup_recovered_path_pair_ids = set()
        self.__startup_recovery_owners: dict[str, tuple[str, Optional[str]]] = {}
        self.__memory_monitor = ControllerMemoryMonitor(self.logger.getChild("MemoryMonitor"))
        self.__started = False
        self.__startup_failed = False
        self.__lftp_reconfigure_lock = Lock()
        self.__lftp_reconfigure_requested = False
        self.__lftp_status_future_correlation: Optional[str] = None
        self.__lftp_status_future_publication_epoch: Optional[int] = None

    def __init__(self,
                 context: Context,
                 persist: ControllerPersist, *,
                 persist_controller_state: Optional[Callable[[], None]] = None,
                 controller_persist_path: str | None = None):
        self.__context = context
        self.__persist = persist
        self.__persist_controller_path = controller_persist_path
        self.__persist_controller_state = (partial(persist.to_file, controller_persist_path)
                                           if controller_persist_path is not None else persist_controller_state)
        self.__folder_queue_writer: ThreadPoolExecutor | None = None
        self.__pending_folder_queue_writes: dict[str, _PendingFolderIntentWrite] = {}
        self.__settled_copy_recovery = SettledCopyRecovery()
        self.logger = context.logger.getChild("Controller")
        self.__process_wake_condition = Condition()
        self.__process_wake_generation = 0
        self.__command_processes = CommandProcesses(self.wake_process, self._MAX_CONCURRENT_COMMAND_PROCESSES)
        self.__lftp_owner = LftpOperationOwner(lambda: self.wake_process())
        self.__pending_queues = QueueDispatchRegistry()
        self.__native_child_recovery = NativeChildRecovery[_NativeChildAuthority](self.wake_process)
        self.__target_archive_trace_logger = self.logger.getChild("TargetArchiveTrace")
        self.__target_archive_trace_file_id = os.environ.get("SEEDSYNC_TARGET_ARCHIVE_TRACE_FILE_ID")
        if self.__target_archive_trace_file_id is not None and not self.__target_archive_trace_file_id.strip():
            self.__target_archive_trace_file_id = None
        self.__target_archive_trace_last_signature = None
        self.__temp_diag_file_id = os.environ.get("SEEDSYNC_TEMP_DIAG_FILE_ID")
        if self.__temp_diag_file_id is not None and not self.__temp_diag_file_id.strip():
            self.__temp_diag_file_id = None
        self.__temp_diag_last_signature = None
        trace = getattr(self.__context, "breadcrumb_trace", None)
        create_emitter = getattr(trace, "create_emitter", None)
        try:
            self.__queue_executor_info_emitter = create_emitter() if callable(create_emitter) else None
        except Exception:
            self.__queue_executor_info_emitter = None

        # The command queue
        self.__command_queue = Queue()
        self.__command_flow_sequence = 0
        self.__command_flow_lock = ObservedLock("command_flow", self.logger)
        # Runtime-only Queue intents waiting for collision comparison or a
        # generation-fenced scoped rescan.  The map is bounded by file id and
        # is never persisted as transfer intent.
        self.__deferred_queue_intents: dict[str, DeferredQueueIntent] = {}
        # A dequeued command remains reserved until its drain finishes or
        # releases its parked proof, start, or folder write.
        self.__pending_command_dispatch_file_ids: set[str] = set()
        self.__auxiliary_starts = PendingAuxiliaryStarts()
        self.__pending_extract_file_ids: set[str] = set()
        self.__pending_validation_file_ids: set[str] = set()
        self.__work_state_lock = ObservedLock("work_state", self.logger, reentrant=True)
        self.__retry_move_incarnation = secrets.token_hex(16)
        self.__retry_moves = self.__make_retry_moves()
        self.__path_pair_relocation_reservations: dict[str, PathPairRelocation] = {}

        # The model
        self.__model = Model(self.__persist.folder_resume_intents)
        self.__model.set_base_logger(self.logger)
        self.__model.set_completion_provenance_diagnostics(
            self._completion_provenance_trace_enabled,
            self._record_model_completion_provenance,
        )
        # Lock for the model. Listeners may re-enter controller model access
        # while the model updater is mutating the model, so this must be reentrant.
        self.__model_lock = ObservedLock("model", self.logger, reentrant=True)
        self.__persist_state_lock = persist.state_lock_for_monitor(self.logger)
        self.__lock_monitor = ControllerLockMonitor((self.__work_state_lock, self.__model_lock,
                                                      self.__command_flow_lock, self.__persist_state_lock))
        self.__progress_publication_epoch = 0
        # Immutable root identity snapshot for command resolution.  Readers
        # return this tuple without taking the model lock; the model updater
        # replaces it atomically after each authoritative publication.
        self.__model_file_command_identities = ()
        self.__model_file_command_identity_generation = None
        # Monotonic diagnostic identity for the standing scan-authority
        # publication.  This is deliberately separate from scanner result
        # sequence numbers, which identify collector activity rather than the
        # authority snapshot exposed by the model summary.
        self.__scan_authority_publication_id = 0
        self.__scan_authority_snapshot: dict[str, object] = {
            "publication_id": 0,
            "model_version": 0,
            "final": False,
            "full": False,
            "scanned_pair_count": 0,
            "completed_pair_count": 0,
            "unknown_pair_count": 0,
            "joint_final": False,
            "joint_authoritative_after": False,
            "joint_authoritative": False,
            "publication_required": False,
            "outcome": "no_op",
            "reason": "no_scan_event",
            "comparison_proven_count": 0,
            "delta_count": 0,
            "staged_bucket_count": 0,
            "adopted_bucket_count": 0,
            "local_noop_count": 0,
            "unknown_overlay_after_count": 0,
            "raw_local_reconciliation_after_count": 0,
            "effective_local_reconciliation_after_count": 0,
            "pair_delta_allowed": False,
            "pair_delta_fallback": False,
        }
        self.__remote_delete_success_listeners = []
        self.__remote_delete_success_listeners_lock = Lock()
        self._download_starts = DownloadStartLifecycle()
        self.__path_pair_refresh_lock = Lock()
        self.__path_pair_refresh_requested = False
        self.__path_pair_refresh_generation = 0
        self.__path_pair_refresh_completed_generation = 0
        self.__deferred_path_pair_refresh: Future[int] | None = None
        self.__reconciled_local_path_pair_ids: set[str | None] = set()
        self.__reconciled_remote_path_pair_ids: set[str | None] = set()
        self.__scan_authority_tokens: dict[
            str, dict[str | None, tuple[str, int]]
        ] = {"local": {}, "remote": {}}
        self.__path_pair_runtime_error = None
        self.__lftp_reconfigure_lock = Lock()
        self.__lftp_reconfigure_requested = False

        # Model builder
        self.__model_builder = ModelBuilder(publish_rendered_roots=False)
        self.__model_builder.set_base_logger(self.logger)
        self.__model_builder.set_performance_diagnostics(
            getattr(self.__context, "performance_diagnostics", None)
        )
        # Keep one shared emitter wired at all times; its process-safe gate
        # makes disabled tracing effectively free and enables hot settings
        # changes without restarting workers or selecting a file.
        self.__model_builder.set_stop_resume_trace_breadcrumb(
            self.__context.breadcrumb_trace.create_emitter()
        )
        self.__stop_resume_trace_cycle_id = 0

        self.__path_pairs_by_id: Dict[str, PathPair] = {}
        self.__path_pair_staging_paths: Dict[str, str] = {}

        config = self.__context.config
        self.__exclude_patterns = Controller.__get_exclude_patterns(config)
        startup_args = getattr(self.__context, "args", None)
        if startup_args is None:
            startup_args = Args()
        missing_startup_fields = Controller.collect_missing_startup_fields(
            config,
            startup_args,
            getattr(self.__context, "path_pair_manager", None),
        )
        self.__startup_validation_error = None
        if missing_startup_fields:
            self.__initialize_startup_validation_failure(missing_startup_fields)
            return

        # Decide the password here
        lftp_cfg = config.lftp
        controller_cfg = config.controller
        self.__ssh_password = lftp_cfg.remote_password if not lftp_cfg.use_ssh_key else None
        self.__transfer_password = (
            lftp_cfg.remote_password if lftp_cfg.transfer_backend == "lftp" and lftp_cfg.protocol == "ftps"
            else self.__ssh_password
        )
        self.__password = self.__ssh_password

        self.__remote_scan_lease = RemoteScanLease.create()

        # Preserve the configured legacy roots independently from the runtime
        # fallback. The latter follows the first enabled pair and must return
        # to these configured values when no pairs remain enabled.
        self.__configured_legacy_local_path = lftp_cfg.local_path
        self.__configured_legacy_remote_path = lftp_cfg.remote_path
        enabled_path_pairs = self.__get_enabled_path_pairs()
        self.__legacy_local_path, self.__legacy_remote_path = \
            self.__resolve_runtime_fallback_paths(enabled_path_pairs)

        self.__explicit_staging_path_configured = bool(
            isinstance(lftp_cfg.staging_path, str) and lftp_cfg.staging_path.strip()
        )
        self.__staging_path = self.__build_staging_path(
            self.__legacy_local_path,
            lftp_cfg.staging_path
        )

        # Lftp
        try:
            self.__lftp = create_transfer_backend(lftp_cfg, self.__transfer_password, self.__ssh_password)
            self.__lftp.set_base_logger(self.logger)
            breadcrumb_setter = getattr(self.__lftp, "set_breadcrumb_trace", None)
            if callable(breadcrumb_setter):
                breadcrumb_setter(self.__context.breadcrumb_trace.create_emitter())
            self.__lftp.set_base_remote_dir_path(self.__legacy_remote_path)
            self.__lftp.set_base_local_dir_path(self.__staging_path)
            self.__configure_lftp()
        except (LftpError, RcloneTransferError) as exc:
            self.__initialize_startup_failure(str(exc))
            return

        try:
            self.__refresh_path_pair_runtime_state()
        except Exception as exc:
            self.__record_path_pair_runtime_error(
                "Path pair runtime activation failed: {}".format(exc)
            )
            self.logger.exception(
                "Path pair runtime activation failed during controller initialization; "
                "continuing without enabled path pairs"
            )
            self.__refresh_path_pair_runtime_state([])

        # Setup multiprocess logging
        self.__mp_logger = MultiprocessingLogger(self.logger)
        self.__capture_path_pair_runtime().set_mp_log_queue(self.__mp_logger.queue, self.__mp_logger.log_level)
        self.__extract_worker = AuxiliaryProcess(
            "extract", self.__build_extract_process, self.__mp_logger, self.__teardown_process, self.logger,
            self.wake_process,
        )
        self.__validate_worker = AuxiliaryProcess(
            "validate", self.__build_validate_process, self.__mp_logger, self.__teardown_process, self.logger,
            self.wake_process,
        )

        # Keep track of active files
        self.__active_downloading_file_names = []
        self.__active_extracting_file_names = []
        self.__active_scan_force_file_ids = set()
        self.__active_scan_ready_file_ids = set()
        self.__next_active_scan_force_at = None
        # Path-pair aware completion tracking so a finished download stays
        # visible until the model reaches a terminal state.
        self.__prev_downloading_file_names = set()
        self.__pending_completion_file_names = set()
        self.__pending_completion_authority_rebuild_ids = set()
        self.__pending_completion_progress = PendingCompletionProgress()
        self.__shutdown_collision_compare_worker()
        self.__collision_compare_epoch = getattr(self, "_Controller__collision_compare_epoch", 0) + 1
        self.__collision_compare_lock = Lock()
        self.__collision_compare_executor = None
        self.__clear_collision_comparison()
        self.__move_retry_due = {}
        self.__child_final_move_retry_due = {}
        self.__child_final_move_failure_counts = {}
        self.__move_attempt_reservations = {}
        self.__move_attempt_lock = Lock()
        self.__deferred_move_file_ids = set()
        self.__malformed_status_only_file_ids = set()
        self.__pending_auto_purge_file_ids = set()
        self.__last_lftp_statuses = []
        self.__status_diagnostic_cache = None
        self.__status_diagnostic_snapshot = None
        self.__next_lftp_status_poll_at = None
        self.__lftp_idle_status_authoritative = False
        (
            self.__lftp_status_poll_retry_seconds,
            self.__lftp_status_cache_max_age_seconds
        ) = Controller.__lftp_status_refresh_timing(Controller.__require_runtime_int(
            controller_cfg.interval_ms_downloading_scan, "Controller.interval_ms_downloading_scan"
        ))
        self.__lftp_status_cache_expires_at = None
        self.__lftp_status_poll_retry_active = False
        # Diagnostic-only lineage for the current PTY status poll.  It is
        # intentionally ephemeral and never participates in transfer state.
        self.__lftp_status_poll_correlation = None
        self.__accepted_child_resumes: dict[str, PendingQueueDispatch] = {}
        self.__lftp_status_future_correlation = None

        # Keep track of active command processes
        self.__startup_recovery_done = False
        self.__startup_recovered_path_pair_ids = set()
        self.__startup_recovery_owners = {}
        self.__memory_monitor = ControllerMemoryMonitor(self.logger.getChild("MemoryMonitor"))
        self.__updater = ModelUpdater(self)
        self.__updater.sync_persist_to_all_builders()

        self.__started = False
        self.__startup_failed = False

    def __build_extract_process(self) -> ExtractProcess:
        controller_cfg = self.__context.config.controller
        out_dir_path = self.__legacy_local_path if controller_cfg.use_local_path_as_extract_path else \
            Controller.__require_runtime_path(controller_cfg.extract_path, "Controller.extract_path")
        return ExtractProcess(
            out_dir_path=out_dir_path,
            local_path=self.__legacy_local_path,
            local_path_fallback=self.__staging_path,
            managed_extract_folders_enabled=controller_cfg.managed_extract_folders_enabled,
            breadcrumb_trace=self.__context.breadcrumb_trace.create_emitter(),
        )

    def __build_validate_process(self) -> ValidateProcess:
        lftp_cfg = self.__context.config.lftp
        return ValidateProcess(
            remote_address=Controller.__require_runtime_path(lftp_cfg.remote_address, "Lftp.remote_address"),
            remote_username=Controller.__require_runtime_path(lftp_cfg.remote_username, "Lftp.remote_username"),
            remote_password=self.__ssh_password,
            remote_port=Controller.__require_runtime_int(lftp_cfg.remote_port, "Lftp.remote_port"),
            local_path=self.__legacy_local_path,
            remote_path=self.__legacy_remote_path,
            path_pairs_by_id=dict(self.__path_pairs_by_id),
        )

    @property
    def extract_process(self) -> ExtractProcess:
        return self.__extract_worker.process

    @property
    def validate_process(self) -> ValidateProcess:
        return self.__validate_worker.process

    def __reap_idle_auxiliary_workers(self) -> None:
        now = time.monotonic()
        with self.__work_state_lock:
            extract_pending = bool(self.__pending_extract_file_ids)
            validate_pending = bool(self.__pending_validation_file_ids)
        grace = self.__AUXILIARY_WORKER_IDLE_GRACE_IN_SECS
        self.__extract_worker.reap(extract_pending, now, grace)
        self.__validate_worker.reap(validate_pending, now, grace)

    def __configure_lftp(self, runtime_reconfigure: bool = False):
        # Configure the active transfer backend while preserving the legacy lftp
        # runtime path unchanged when lftp remains selected.
        config = self.__context.config
        lftp_cfg = config.lftp
        validate_cfg = getattr(config, "validate", None)
        general_cfg = config.general
        self.__lftp.num_parallel_jobs = Controller.__runtime_int_or_default(
            lftp_cfg.num_max_parallel_downloads, 1
        )
        self.__lftp.num_parallel_files = Controller.__runtime_int_or_default(
            lftp_cfg.num_max_parallel_files_per_download, 1
        )
        self.__lftp.num_connections_per_root_file = Controller.__runtime_int_or_default(
            lftp_cfg.num_max_connections_per_root_file, 1
        )
        self.__lftp.num_connections_per_dir_file = Controller.__runtime_int_or_default(
            lftp_cfg.num_max_connections_per_dir_file, 1
        )
        self.__lftp.num_max_total_connections = Controller.__runtime_int_or_default(
            lftp_cfg.num_max_total_connections, 0
        )
        if not runtime_reconfigure:
            # Scanners capture this setting when they are built.  It is
            # restart-required, so a runtime reconfigure must not make the
            # transfer backend disagree with the existing scanners.
            self.__lftp.use_temp_file = Controller.__runtime_bool_or_default(lftp_cfg.use_temp_file, False)
        rate_limit = lftp_cfg.rate_limit
        self.__lftp.rate_limit = 0 if rate_limit in (None, "") else rate_limit
        net_socket_buffer = lftp_cfg.net_socket_buffer
        self.__lftp.net_socket_buffer = 0 if net_socket_buffer in (None, "") else net_socket_buffer
        if getattr(self.__lftp, "backend_name", "lftp") != "rclone":
            self.__lftp.temp_file_name = "*" + Constants.LFTP_TEMP_FILE_SUFFIX
            if getattr(validate_cfg, "xfer_verify", True):
                self.__lftp.xfer_verify = True
                self.__lftp.xfer_verify_command = ValidateProcess.HASH_COMMAND
            else:
                self.__lftp.xfer_verify = False
        self.__lftp.set_verbose_logging(Controller.__runtime_bool_or_default(general_cfg.verbose, False))

    def __uses_async_lftp_owner(self) -> bool:
        """Only the real LFTP backend owns its PTY through this executor."""
        backend_name = getattr(self.__lftp, "backend_name", None)
        return isinstance(self.__lftp, Lftp) or backend_name == "lftp"

    def __record_lftp_executor_observation(
            self,
            correlation: object,
            action: object,
            phase: object,
            outcome: object,
            *,
            error: object = None,
            exception_family: Optional[str] = None,
            flow_id: Optional[str] = None,
    ) -> None:
        """Record executor lifecycle without carrying transfer identities."""
        safe_correlation = _lftp_executor_correlation(correlation)
        if safe_correlation is None or phase not in _LFTP_EXECUTOR_PHASES:
            return
        level = "warning" if phase in {"enqueue_failed", "worker_exception"} else "debug"
        context = getattr(self, "_Controller__context", None)
        breadcrumb_trace = getattr(context, "breadcrumb_trace", None)
        if not _lftp_executor_trace_enabled(breadcrumb_trace, level):
            return
        try:
            if error is not None or exception_family is not None:
                exception_family = exception_family or lftp_executor_exception_family(error)
                if exception_family not in _LFTP_EXECUTOR_EXCEPTION_FAMILIES:
                    exception_family = "unknown"
            recorder = getattr(breadcrumb_trace, "record", None)
            if not callable(recorder):
                return
            details = {
                "schema": _LFTP_EXECUTOR_TRACE_SCHEMA,
                "phase": phase,
                "action": _lftp_executor_action(action),
                "outcome": _lftp_executor_outcome(outcome),
            }
            if exception_family is not None:
                details["exception_family"] = exception_family
            recorder(
                "controller",
                "lftp_executor_observation",
                details,
                stage="lftp_executor",
                event_type="failure" if level == "warning" else "diagnostic",
                category=_LFTP_EXECUTOR_TRACE_CATEGORY,
                level=level,
                corr_id=safe_correlation,
                flow_id=flow_id,
                trace_scope="flow",
            )
        except Exception:
            # Executor diagnostics must never affect PTY ownership or transfer state.
            return

    def __record_queue_executor_info(
            self, flow_id: Optional[str], phase: str, outcome: str,
            *, monotonic_ns: Optional[int] = None,
            submit_return_monotonic_ns: Optional[int] = None,
            exception_family: Optional[str] = None,
    ) -> None:
        """Record one bounded Queue executor edge through the owned emitter."""
        if not isinstance(flow_id, str) or not flow_id:
            return
        if phase not in _QUEUE_EXECUTOR_INFO_PHASES or outcome not in _QUEUE_EXECUTOR_INFO_OUTCOMES:
            return
        try:
            source_monotonic_ns = time.monotonic_ns() if monotonic_ns is None else monotonic_ns
            if type(source_monotonic_ns) is not int or source_monotonic_ns < 0:
                return
            emitter = getattr(self, "_Controller__queue_executor_info_emitter", None)
            level = "warning" if outcome in {"rejected", "error", "cancelled"} else "info"
            if not _breadcrumb_effectively_enabled(emitter, QUEUE_LIFECYCLE_CATEGORY, level):
                return
            details: dict[str, object] = {
                "schema": _QUEUE_EXECUTOR_INFO_SCHEMA,
                "phase": phase,
                "outcome": outcome,
                "monotonic_ns": source_monotonic_ns,
            }
            if phase == "submit":
                if type(submit_return_monotonic_ns) is not int or submit_return_monotonic_ns < source_monotonic_ns:
                    return
                details["submit_return_monotonic_ns"] = submit_return_monotonic_ns
            if exception_family is not None:
                details["exception_family"] = (
                    exception_family if exception_family in _LFTP_EXECUTOR_EXCEPTION_FAMILIES else "unknown"
                )
            emitter.record(
                "controller", "queue_executor_edge", details,
                stage="queue_executor", event_type="failure" if level == "warning" else "state_transition",
                category=QUEUE_LIFECYCLE_CATEGORY, level=level,
                corr_id=flow_id, flow_id=flow_id, trace_scope="flow",
            )
        except Exception:
            # Queue diagnostics cannot affect executor admission or ownership.
            return

    def __submit_lftp_operation(
            self,
            action: LftpAction,
            operation: Callable[[], object],
            file_id: Optional[str] = None,
            operation_sequence: int = 0,
            pending_dispatch: Optional[PendingQueueDispatch] = None,
            diagnostic_recorder: Optional[Callable[[str, dict[str, object]], None]] = None,
            diagnostic_admission_attempted: bool = False,
            stop_poll_correlation: Optional[str] = None,
            stop: Optional[StopSettlement] = None,
    ) -> bool:
        if action == "queue" and diagnostic_recorder is None and not diagnostic_admission_attempted:
            diagnostic_recorder = self.__incoming_recovery_flow_recorder(
                file_id, operation_sequence,
            )
        queue_flow_id = _fractional_queue_flow_id(
            self, file_id, operation_sequence,
        ) if action == "queue" and isinstance(file_id, str) else None
        events = LftpQueueEvents(
            partial(self.__record_queue_executor_info, queue_flow_id) if queue_flow_id is not None else None,
            diagnostic_recorder,
        ) if queue_flow_id is not None or diagnostic_recorder is not None else None
        owner = self.__lftp_owner
        if not self.__uses_async_lftp_owner() or owner.closing:
            if events is not None:
                events.submitted(None, None, unavailable=True)
            return False
        if events is not None:
            events.lifecycle("queue_admitted")

        submitted_operation = operation
        guard = pending_dispatch.queue_guard if pending_dispatch is not None else None
        child_context = None
        if action == "queue" and isinstance(pending_dispatch, PendingQueueDispatch) and \
                pending_dispatch.child_resume_parent is not None:
            try:
                child_context = (self.__child_census_roots(), pending_dispatch.name,
                                 pending_dispatch.path_pair_id)
            except Exception:
                pass
        if action == "queue":
            def queue_operation() -> _LftpQueueResult:
                if events is not None:
                    events.worker_started()
                if isinstance(file_id, str):
                    _record_fractional_queue_trace(
                        self, file_id, "queue_worker_start", lambda: {
                            "schema": "fractional_mtime_redownload.queue_worker.v1",
                            "phase": "executor_start",
                            "dispatch_mode": "async_future",
                            "operation_sequence_present": type(operation_sequence) is int and
                            operation_sequence > 0,
                        }, flow_id=queue_flow_id,
                    )
                pre_census_clear = False
                if child_context is not None and isinstance(self.__lftp, Lftp):
                    try:
                        statuses, healthy, complete = self.__lftp._status_with_private_census()
                        matches = _child_census_matches(statuses, *child_context)
                        pre_census_clear = healthy is True and complete is True and matches == []
                    except Exception:
                        pass
                if isinstance(guard, ChildQueueGuard):
                    assert pending_dispatch is not None and file_id is not None
                    if not pre_census_clear:
                        return _LftpQueueResult(False, False, refusal=(
                            "a complete transfer census did not exclude this child and its ancestors"
                        ))
                    if not self.__guarded_child_queue_current(file_id, pending_dispatch, guard):
                        return _LftpQueueResult(False, False, refusal=(
                            "the child Queue was superseded or its authority expired"
                        ))
                try:
                    result = operation()
                except BaseException as exc:
                    if events is not None:
                        events.worker_terminal("error", exc)
                    raise
                if events is not None:
                    events.worker_terminal("returned")
                if isinstance(result, _LftpQueueResult):
                    return result
                # Capture before this worker future completes. A later PTY
                # operation must not overwrite the Queue breadcrumb outcome.
                return _LftpQueueResult(
                    result,
                    getattr(self.__lftp, "last_command_timed_out", False) is True,
                    pre_census_clear,
                )
            submitted_operation = queue_operation

        context = getattr(self, "_Controller__context", None)
        observer = None
        correlation = None
        if _lftp_executor_trace_enabled(getattr(context, "breadcrumb_trace", None)):
            try:
                correlation = "lftp-executor:{}".format(secrets.token_hex(8))
            except Exception:
                pass
            else:
                observer = partial(
                    self.__record_lftp_executor_observation, correlation, action,
                    flow_id=stop_poll_correlation if action == "stop" else queue_flow_id,
                )

        accepted = owner.submit(
            LftpCommand(
                action, submitted_operation, file_id=file_id, sequence=operation_sequence,
                dispatch=pending_dispatch, stop=stop,
                can_retry=isinstance(guard, StagingQueueGuard),
            ),
            LftpExecutionTrace(
                correlation, observer, events.submitted if events is not None else None,
                partial(events.worker_terminal, "cancelled") if events is not None and action == "queue" else None,
            ),
        )
        if accepted and action == "queue":
            self.__invalidate_lftp_status_for_queue()
        return accepted

    def __invalidate_lftp_status_for_queue(self) -> None:
        # Let any old poll finish in PTY order, but use a poll submitted behind
        # this Queue to observe its lifecycle.
        self.__lftp_owner.discard_status()
        self.__lftp_status_future_correlation = None
        self.__lftp_status_poll_correlation = None
        self.__next_lftp_status_poll_at = None
        self.__lftp_idle_status_authoritative = False

    def __incoming_recovery_flow_recorder(
            self, file_id: object, operation_sequence: object,
    ) -> Callable[[str, dict[str, object]], None] | None:
        trace = getattr(getattr(self, "_Controller__context", None), "breadcrumb_trace", None)
        return bind_lifecycle_recorder(
            trace, getattr(self, "logger", None), file_id, operation_sequence,
            lambda identity, sequence: self.__pending_queues.record_membership(identity, sequence),
        )

    def __guarded_child_queue_current(
            self, file_id: str, dispatch: PendingQueueDispatch,
            guarded: ChildQueueGuard,
    ) -> bool:
        # The controller owns source and lifecycle mutations under this lock.
        # Keep the check short and release it before the backend can block.
        # This is the dispatch boundary: no other operation can introduce
        # a job between this worker's complete census and its dispatch.
        # Later controls queue behind this operation on the same executor.
        with self.__persist.state_transaction():
            deadline = guarded.command.queue_deadline_monotonic
            return (
                self.__pending_queues.owns(file_id, dispatch)
                and dispatch.queue_guard is guarded
                and dispatch.child_resume_parent is not None
                and self.__is_explicitly_stopped(dispatch.child_resume_parent, dispatch.path_pair_id)
                and self.__model_builder.get_remote_resume_source_identity(dispatch.name, dispatch.path_pair_id)
                    == dispatch.child_resume_source_identity
                and self.__allow_file_resume(file_id, False, dispatch.child_resume_source_identity)
                and guarded.boundary.run_if_scope_current()
                and not self.__lftp_owner.closing
                and (deadline is None or time.monotonic() < deadline)
            )

    def __lftp_operation_is_current(self, operation: _LftpOperation) -> bool:
        return operation.file_id is None or (
            self.__pending_queues.sequence(operation.file_id) == operation.operation_sequence
        )

    def __child_census_roots(self) -> dict:
        pairs = self.__path_pairs_by_id
        roots = {key: (getattr(pair, "remote_path", None), self.__get_staging_path(key))
                 for key, pair in pairs.items()}
        if not roots:
            roots = {None: (self.__legacy_remote_path, self.__staging_path)}
        if any(not isinstance(remote, str) or not posixpath.isabs(remote) or
               not isinstance(staging, str) or not posixpath.isabs(staging)
               for remote, staging in roots.values()):
            raise ValueError("Incomplete child census roots")
        return {key: (posixpath.normpath(remote), posixpath.normpath(staging))
                for key, (remote, staging) in roots.items()}

    def __observe_child_resume_census(self, statuses: object, healthy: object, complete: object) -> None:
        """Advance only receipts with an attributable running job then complete absence."""
        intents = getattr(self, "_Controller__accepted_child_resumes", None)
        if not isinstance(intents, dict) or not intents:
            return
        try:
            roots = self.__child_census_roots()
        except Exception:
            intents.clear()
            return
        inventory = _child_census_inventory(statuses, roots) if healthy is True and complete is True else None
        for file_id, dispatch in tuple(intents.items()):
            matches = _child_census_matches_from_inventory(inventory, dispatch.name, dispatch.path_pair_id) \
                if inventory is not None and dispatch.path_pair_id in roots else None
            if matches is None or self.__pending_queues.sequence(file_id) != dispatch.operation_sequence or \
                    time.monotonic() - dispatch.accepted_at_monotonic > 3600:
                intents.pop(file_id, None)
                continue
            if dispatch.child_resume_phase == "admitted":
                if len(matches) == 1 and matches[0].type in (LftpJobStatus.Type.GET, LftpJobStatus.Type.PGET):
                    identity = (matches[0].id, matches[0].type.value)
                    if dispatch.child_resume_job is not None and dispatch.child_resume_job != identity:
                        intents.pop(file_id, None)
                        continue
                    dispatch.child_resume_job = identity
                    if matches[0].state == LftpJobStatus.State.RUNNING:
                        dispatch.child_resume_phase = "running"
                elif matches:
                    intents.pop(file_id, None)
            elif dispatch.child_resume_phase == "running":
                if not matches:
                    dispatch.child_resume_phase = "retired"
                    dispatch.child_resume_retired_at = datetime.now()
                elif len(matches) != 1 or matches[0].state != LftpJobStatus.State.RUNNING or \
                        (matches[0].id, matches[0].type.value) != dispatch.child_resume_job:
                    intents.pop(file_id, None)
            elif matches:
                intents.pop(file_id, None)

    def __accept_child_resume(self, file_id: str, dispatch: Optional[PendingQueueDispatch]) -> None:
        """Retain only an accepted, still-current explicit child Queue in memory."""
        if not isinstance(dispatch, PendingQueueDispatch) or dispatch.child_resume_parent is None or \
                type(dispatch.child_resume_parent_epoch) is not int or \
                dispatch.child_resume_source_identity is None:
            return
        epochs = getattr(self, "_Controller__transfer_lifecycle_epochs", {})
        parent_id = ModelFile.build_file_id(dispatch.child_resume_parent, dispatch.path_pair_id)
        if (not self.__pending_queues.owns(file_id, dispatch) or
                epochs.get(parent_id, 0) != dispatch.child_resume_parent_epoch or
                getattr(self, "_Controller__path_pair_refresh_generation", None) != dispatch.child_resume_refresh_generation or
                not self.__is_explicitly_stopped(dispatch.child_resume_parent, dispatch.path_pair_id)):
            return
        tokens = getattr(self, "_Controller__scan_authority_tokens", {})
        local_tokens = tokens.get("local") if isinstance(tokens, dict) else None
        remote_tokens = tokens.get("remote") if isinstance(tokens, dict) else None
        local = local_tokens.get(dispatch.path_pair_id) if isinstance(local_tokens, dict) else None
        remote = remote_tokens.get(dispatch.path_pair_id) if isinstance(remote_tokens, dict) else None
        if local is None:
            # A sibling scan error at startup can leave the pair without an
            # acknowledgement. An exact parent proof supplies the generation
            # floor. Finalization still requires a newer, post-retirement scan.
            try:
                root = self.__model.get_file(parent_id)
            except ModelError:
                return
            root_proof = self.__current_local_root_scan_proof(root)
            if root_proof is None:
                return
            local = root_proof[1:]
        if not all(isinstance(token, tuple) and len(token) == 2 and type(token[0]) is str and
                   bool(token[0]) and type(token[1]) is int for token in (local, remote)):
            return
        dispatch.child_resume_scan_tokens = (local, remote)
        dispatch.child_resume_accepted_at = datetime.now()
        intents = getattr(self, "_Controller__accepted_child_resumes", None)
        if not isinstance(intents, dict):
            intents = {}
            self.__accepted_child_resumes = intents
        now = time.monotonic()
        for old_id, old in tuple(intents.items()):
            if now - old.accepted_at_monotonic > 3600:
                intents.pop(old_id, None)
        if len(intents) >= 1024 and file_id not in intents:
            intents.pop(min(intents, key=lambda key: intents[key].accepted_at_monotonic), None)
        intents[file_id] = dispatch

    def __invalidate_child_resumes_for(self, file: ModelFile) -> None:
        """A later control supersedes matching accepted and pending child intent."""
        path = file.full_path
        pair_id = file.path_pair_id
        if not isinstance(path, str):
            return
        accepted = getattr(self, "_Controller__accepted_child_resumes", {})
        pending = self.__pending_queues
        for mapping in (accepted, pending):
            if not isinstance(mapping, Mapping):
                continue
            for child_id, dispatch in tuple(mapping.items()):
                if (not isinstance(dispatch, PendingQueueDispatch) or dispatch.path_pair_id != pair_id or
                        not isinstance(dispatch.name, str)):
                    continue
                if dispatch.name == path or dispatch.name.startswith(path.rstrip("/") + "/"):
                    dispatch.child_resume_parent = None
                    if mapping is accepted:
                        accepted.pop(child_id, None)

    def _observe_automatic_placement(
            self, file: ModelFile, regular_proof: dict[str, object] | None,
    ) -> AutomaticPlacementAuthority:
        """Capture the selected publication while the model and refresh locks are held."""
        file_id, pair_id = file.file_id, file.path_pair_id
        pair = self.__get_path_pair(pair_id)
        paths = (pair_id, pair.local_path if pair is not None else self.__legacy_local_path,
                 pair.remote_path if pair is not None else self.__legacy_remote_path,
                 self.__staging_path if pair_id is None else self.__path_pair_staging_paths.get(pair_id),
                 pair_id is None or pair is not None)

        # A scan starting does not change placement authority. Take the live
        # sessions and their adopted result tokens for this pair only.
        tokens = self.__scan_authority_tokens
        scans = (("active", scan_session_token(self.__active_scan_process)),
                 ("local", scan_session_token(self.__local_scan_process)), ("local", tokens["local"].get(pair_id)),
                 ("remote", scan_session_token(self.__remote_scan_process)), ("remote", tokens["remote"].get(pair_id)))
        pending = self.__pending_completion_progress.record(file_id).publication
        job: object = pending.job_identity if pending is not None else None
        if regular_proof is not None:
            job = (job, self.__pending_regular_retirements.get(file_id), id(regular_proof),
                   regular_proof.get("source_identity"), regular_proof.get("scan_session"),
                   regular_proof.get("scan_generation"))

        return AutomaticPlacementAuthority(
            self.__progress_publication_epoch, (self.__path_pair_refresh_requested, self.__path_pair_refresh_generation),
            paths, self.__scan_authority_publication_id, scans, job,
            PublishedPlacementSnapshot.observe(self.__model, file_id), placement_file_snapshot(file), regular_proof,
        )

    def _placement_fence(self, scope: PlacementCommandScope,
                         stage_source: Optional[_ChildPlacementSource] = None) -> _PlacementFence:
        root_id = ModelFile.build_file_id(scope.root, scope.pair_id)
        child_id = ModelFile.build_file_id(scope.child, scope.pair_id)

        def epochs() -> tuple[int, int]:
            # A staged child can be ready before the first transfer command.
            epochs_by_file = getattr(self, "_Controller__transfer_lifecycle_epochs", {})
            return (epochs_by_file.get(root_id, 0), epochs_by_file.get(child_id, 0))

        generation = self.__path_pair_refresh_generation if stage_source is None else stage_source.refresh_generation
        lifecycle = epochs() if stage_source is None else stage_source.lifecycle_epochs

        def is_current() -> bool:
            return (self.__path_pair_refresh_generation == generation and not self.__path_pair_refresh_requested
                    and epochs() == lifecycle)

        return _PlacementFence(scope, child_id, generation, lifecycle, is_current, self.__placement_controls)

    @contextmanager
    def __placement_controls(self) -> Iterator[_PlacementControls]:
        with self.__path_pair_refresh_lock, self._placement_command_controls() as controls:
            yield controls

    @contextmanager
    def _placement_command_controls(self) -> Iterator[_PlacementControls]:
        with self.__command_flow_lock, self.__command_queue.mutex:
            processes = self.__command_processes
            yield _PlacementControls(self.__command_queue.queue, processes, processes.admissions.parked_commands(),
                                     self.__is_explicitly_stopped)

    def __invalidate_child_resumes_for_command(self, command: "Controller.Command") -> None:
        """A dequeued control supersedes even if model resolution later fails."""
        if not command_affects_transfer_paths(command):
            return
        accepted = getattr(self, "_Controller__accepted_child_resumes", {})
        pending = self.__pending_queues
        placement = None
        for mapping in (accepted, pending):
            if not isinstance(mapping, Mapping):
                continue
            for child_id, dispatch in tuple(mapping.items()):
                if not isinstance(dispatch, PendingQueueDispatch) or not isinstance(dispatch.child_resume_parent, str):
                    continue
                if placement is None:
                    placement = PlacementCommand.observe(command)
                scope = PlacementCommandScope(dispatch.child_resume_parent, dispatch.name, dispatch.path_pair_id)
                if scope.overlaps(placement):
                    dispatch.child_resume_parent = None
                    if mapping is accepted:
                        accepted.pop(child_id, None)

    def __child_resume_root_proof(
            self, root: str, pair_id: Optional[str], dispatch: PendingQueueDispatch,
    ) -> Optional[tuple[SystemFile, str, int, datetime]]:
        """Return the exact post-retirement root witness for a stopped child receipt."""
        baseline = dispatch.child_resume_scan_tokens
        retired = dispatch.child_resume_retired_at
        if (not isinstance(baseline, tuple) or len(baseline) != 2 or
                not isinstance(baseline[0], tuple) or len(baseline[0]) != 2 or
                not isinstance(retired, datetime)):
            return None
        try:
            parent_id = ModelFile.build_file_id(root, pair_id)
            parent = self.__model.get_file(parent_id)
            proof = self.__current_local_root_scan_proof(parent)
            if not isinstance(proof, tuple) or len(proof) != 3:
                return None
            source, session, generation = proof
            scanner = self.__local_scan_process
            if (session != baseline[0][0] or type(generation) is not int or
                    type(baseline[0][1]) is not int or generation <= baseline[0][1] or
                    scanner.session_token != session or scanner.generation != generation):
                return None
            current = self.__progressive_local_scan_state.current_root_scan_source_with_started_at(
                pair_id, root, session, generation,
            )
            if (not isinstance(current, tuple) or len(current) != 2 or current[0] is not source or
                    not isinstance(current[1], datetime) or current[1].tzinfo is not None or
                    current[1] > datetime.now() or current[1] <= retired):
                return None
            return source, session, generation, current[1]
        except Exception:
            return None

    def _has_retired_child_resume_route(
            self, root: str, child: str, pair_id: Optional[str],
    ) -> bool:
        """Route only an exact retired manual child receipt to the guarded finalizer."""
        dispatch = getattr(self, "_Controller__accepted_child_resumes", {}).get(
            ModelFile.build_file_id(child, pair_id),
        )
        return (isinstance(dispatch, PendingQueueDispatch) and
                dispatch.child_resume_parent == root and dispatch.name == child and
                dispatch.path_pair_id == pair_id and dispatch.child_resume_phase == "retired" and
                self.__is_explicitly_stopped(root, pair_id))

    def __child_resume_current(
            self, root: str, child: str, pair_id: Optional[str], dispatch: PendingQueueDispatch,
            *, require_candidate: bool,
    ) -> bool:
        """Fail closed unless accepted child ownership and source proof remain current."""
        file_id = ModelFile.build_file_id(child, pair_id)
        parent_id = ModelFile.build_file_id(root, pair_id)
        intents = getattr(self, "_Controller__accepted_child_resumes", {})
        epochs = getattr(self, "_Controller__transfer_lifecycle_epochs", {})
        pending = self.__pending_queues
        deferred = getattr(self, "_Controller__deferred_queue_intents", {})
        command_pending = getattr(self, "_Controller__pending_command_dispatch_file_ids", set())
        statuses = getattr(self, "_Controller__last_lftp_statuses", None)
        census = getattr(self, "_Controller__private_status_census_snapshot", None)
        expires = getattr(self, "_Controller__lftp_status_cache_expires_at", None)
        if (not isinstance(intents, dict) or intents.get(file_id) is not dispatch or
                dispatch.child_resume_parent != root or dispatch.name != child or dispatch.path_pair_id != pair_id or
                self.__pending_queues.sequence(file_id) != dispatch.operation_sequence or
                epochs.get(parent_id, 0) != dispatch.child_resume_parent_epoch or
                getattr(self, "_Controller__path_pair_refresh_generation", None) != dispatch.child_resume_refresh_generation or
                not self.__is_explicitly_stopped(root, pair_id) or self.__is_explicitly_stopped(child, pair_id) or
                file_id in pending or
                not isinstance(deferred, dict) or file_id in deferred or
                not isinstance(command_pending, set) or file_id in command_pending or statuses is None or
                pair_id not in self.__reconciled_remote_path_pair_ids or
                getattr(self.__lftp, "last_status_poll_healthy", False) is not True or
                getattr(self, "_Controller__lftp_status_poll_retry_active", False) or
                not isinstance(census, tuple) or len(census) != 5 or not isinstance(census[0], tuple) or
                census[1] is not True or census[2] is not True or
                census[3] != getattr(self, "_Controller__progress_publication_epoch", 0) or
                not isinstance(expires, datetime) or datetime.now() > expires):
            return False
        baseline = dispatch.child_resume_scan_tokens
        tokens = getattr(self, "_Controller__scan_authority_tokens", {})
        if not isinstance(baseline, tuple) or len(baseline) != 2 or not isinstance(tokens, dict):
            return False
        local = tokens.get("local", {}).get(pair_id)
        remote = tokens.get("remote", {}).get(pair_id)
        previous = baseline[0]
        pair_local = pair_id in self.__reconciled_local_path_pair_ids
        root_proof = None if pair_local else self.__child_resume_root_proof(root, pair_id, dispatch)
        if ((pair_local and (not isinstance(local, tuple) or len(local) != 2 or
                             local[0] != previous[0] or type(local[1]) is not int or
                             local[1] <= previous[1])) or
                (not pair_local and root_proof is None) or
                not isinstance(remote, tuple) or len(remote) != 2 or not isinstance(remote[0], str) or
                not remote[0] or type(remote[1]) is not int or
                dispatch.child_resume_phase != "retired" or
                not isinstance(dispatch.child_resume_retired_at, datetime) or
                time.monotonic() - dispatch.accepted_at_monotonic > 3600):
            return False
        matches = _child_census_matches(statuses, self.__child_census_roots(), child, pair_id)
        if matches != [] or self.__model_builder.get_remote_resume_source_identity(child, pair_id) != \
                dispatch.child_resume_source_identity:
            return False
        builder = self.__model_builder
        local_scanner = getattr(self, "_Controller__local_scan_process", None)
        session = getattr(local_scanner, "session_token", None)
        generation = getattr(local_scanner, "generation", None)
        accumulator = getattr(self, "_Controller__progressive_local_scan_state", None)
        read_source = getattr(accumulator, "current_root_scan_source_with_started_at", None)
        if (type(session) is not str or not session or type(generation) is not int or
                (pair_local and local != (session, generation)) or not callable(read_source)):
            return False
        source = read_source(pair_id, root, session, generation)
        if (not isinstance(source, tuple) or len(source) != 2 or
                not isinstance(source[1], datetime) or source[1].tzinfo is not None or
                source[1] > datetime.now() or source[1] <= dispatch.child_resume_retired_at or
                builder.has_current_local_root_scan_proof(parent_id, session, generation,
                                                          expected_source=source[0]) is not True):
            return False
        if require_candidate:
            relative = child[len(root) + 1:]
            if builder.get_finalizable_staging_leaf_candidate_reason(parent_id, relative) != "match":
                return False
        return True

    def __child_resume_receipt(self, child: str, pair_id: Optional[str], dispatch: PendingQueueDispatch) -> tuple:
        """Snapshot already-validated ownership and scan witnesses before copy."""
        tokens = self.__scan_authority_tokens
        scanner = self.__local_scan_process
        return (
            self.__private_status_census_snapshot, self.__last_lftp_statuses,
            self.__lftp_status_cache_expires_at, self.__progress_publication_epoch,
            tokens["local"].get(pair_id), tokens["remote"][pair_id],
            scanner.session_token, scanner.generation, dispatch.child_resume_retired_at,
            pair_id not in self.__reconciled_local_path_pair_ids,
            None if pair_id in self.__reconciled_local_path_pair_ids else
            self.__child_resume_root_proof(dispatch.child_resume_parent, pair_id, dispatch),
        )

    def __child_resume_receipt_current(
            self, root: str, child: str, pair_id: Optional[str],
            dispatch: PendingQueueDispatch, receipt: tuple,
    ) -> bool:
        """Recheck bounded identities under the publication lock without a census walk."""
        file_id = ModelFile.build_file_id(child, pair_id)
        parent_id = ModelFile.build_file_id(root, pair_id)
        (census, statuses, expires, epoch, local_token, remote_token,
         session, generation, retired_at, root_mode, root_proof) = receipt
        tokens = self.__scan_authority_tokens
        scanner = self.__local_scan_process
        if (self.__accepted_child_resumes.get(file_id) is not dispatch or
                self.__pending_queues.sequence(file_id) != dispatch.operation_sequence or
                self.__transfer_lifecycle_epochs.get(parent_id, 0) != dispatch.child_resume_parent_epoch or
                self.__path_pair_refresh_generation != dispatch.child_resume_refresh_generation or
                self.__private_status_census_snapshot is not census or self.__last_lftp_statuses is not statuses or
                self.__lftp_status_cache_expires_at != expires or datetime.now() > expires or
                self.__progress_publication_epoch != epoch or
                tokens["local"].get(pair_id) != local_token or tokens["remote"].get(pair_id) != remote_token or
                dispatch.child_resume_phase != "retired" or dispatch.child_resume_retired_at != retired_at or
                time.monotonic() - dispatch.accepted_at_monotonic > 3600 or
                scanner.session_token != session or scanner.generation != generation or
                file_id in self.__pending_queues or file_id in self.__deferred_queue_intents or
                file_id in self.__pending_command_dispatch_file_ids or
                pair_id not in self.__reconciled_remote_path_pair_ids or
                getattr(self.__lftp, "last_status_poll_healthy", False) is not True or
                getattr(self, "_Controller__lftp_status_poll_retry_active", False)):
            return False
        if root_mode:
            current_proof = self.__child_resume_root_proof(root, pair_id, dispatch)
            if (root_proof is None or current_proof is None or current_proof[0] is not root_proof[0] or
                    current_proof[1:] != root_proof[1:]):
                return False
        elif pair_id not in self.__reconciled_local_path_pair_ids:
            return False
        source = self.__progressive_local_scan_state.current_root_scan_source_with_started_at(
            pair_id, root, session, generation,
        )
        return (isinstance(source, tuple) and len(source) == 2 and
                isinstance(source[1], datetime) and source[1] > retired_at and
                self.__model_builder.has_current_local_root_scan_proof(
                    parent_id, session, generation, expected_source=source[0],
                ) is True)

    def __clear_accepted_queue_stop(
            self, file: ModelFile, stopped_marked: bool, *, operation_sequence: int | None = None,
            clear_descendants: bool = False,
    ) -> None:
        file_id = file.file_id
        idempotent = operation_sequence is None
        # A transport-less acknowledgement preserves descendant Stop markers.
        stop_key = ModelFile.build_file_id(file.name, file.path_pair_id) if idempotent else file_id
        stopped = self.__persist.stopped_file_names
        stopped.discard(stop_key)
        cleared = None if idempotent else 0
        if clear_descendants:
            cleared = self.__clear_stopped_subtree(file)
            writer = getattr(self, "_Controller__persist_controller_state", None)
            if writer is not None and (stopped_marked or cleared) and \
                    file_id in getattr(self.__persist, "folder_resume_intents", {}):
                try:
                    writer()
                except (OSError, ValueError, TypeError):
                    self.logger.warning("Could not save folder restart after clearing Stop markers", exc_info=True)
        marked = stop_key in stopped
        self.__record_transfer_stop_breadcrumb(
            file_id, source="queue", marker_before=stopped_marked, marker_after=marked,
            backend_outcome="pending" if not idempotent and self.__uses_async_lftp_owner() else "success",
            marker_observed=not idempotent and marked, operation_sequence=operation_sequence,
            descendant_stop_markers_cleared=cleared, message="transfer_stop_queue_marker_clear",
        )

    def __publish_accepted_queue(
            self, file: ModelFile, command: Command, operation_sequence: int,
            stopped_marked: bool, is_new_transfer_lifecycle: bool,
    ) -> None:
        # A successful Queue changes the transfer state even
        # when the previous idle poll is still within its
        # cooldown.  Retire that cached deadline so the next
        # model update observes the new LFTP state promptly.
        self.__next_lftp_status_poll_at = None
        self.__lftp_idle_status_authoritative = False
        # If the prior acknowledgement was never observable,
        # this successful explicit retry resets the bounded
        # ambiguity window. Beyond that window Queue is
        # intentionally at-least-once: LFTP acknowledgement is
        # not transactional with controller model observation.
        if is_new_transfer_lifecycle:
            self.__persist.move_failure_counts.pop(file.file_id, None)
            self._reset_move_retry_rebuild_gate(file.file_id)
            self.__move_retry_due.pop(file.file_id, None)
            self.__deferred_move_file_ids.discard(file.file_id)
            self.__consume_pending_completion_transaction(file.file_id)
            self.__model_builder.set_move_failed_files({
                file_id for file_id, count in self.__persist.move_failure_counts.items()
                if count >= Controller.__MAX_MOVE_FAILURES
            })
            self._download_starts.arm(
                file.file_id, file.path_pair_id, is_resume=stopped_marked,
                previously_downloaded=self.__is_previously_downloaded(file.full_path, file.path_pair_id),
            )
        self.__clear_accepted_queue_stop(
            file, stopped_marked, operation_sequence=operation_sequence,
            clear_descendants=file.is_dir and getattr(command, "origin", "manual") == "manual",
        )
        if is_new_transfer_lifecycle:
            self.__reset_settled_retirement(file.full_path, file.path_pair_id)
            # A genuinely new queue invalidates all final-move
            # identity from the prior transfer lifecycle.
            final_move_marker_before = file.file_id in self.__persist.final_move_succeeded_file_names
            lifecycle_epoch_before = getattr(
                self, "_Controller__transfer_lifecycle_epochs", {}
            ).get(file.file_id)
            self.__persist.final_move_succeeded_file_names.discard(file.file_id)
            self.__advance_transfer_lifecycle(file.file_id, queued_file=file)
            final_move_marker_after = file.file_id in self.__persist.final_move_succeeded_file_names
            lifecycle_epoch_after = getattr(
                self, "_Controller__transfer_lifecycle_epochs", {}
            ).get(file.file_id)
            _record_fractional_queue_trace(
                self, file.file_id, "queue_lifecycle_reset", lambda: {
                    "schema": _QUEUE_LIFECYCLE_RESET_TRACE_SCHEMA,
                    "phase": "lifecycle_reset",
                    "outcome": "accepted",
                    "reason": "new_transfer_lifecycle",
                    "marker_name": "final_move_succeeded",
                    "target_correlation": "child:{}".format(
                        opaque_trace_correlation(file.file_id)
                    ),
                    "marker_before": final_move_marker_before,
                    "marker_after": final_move_marker_after,
                    "transfer_lifecycle_epoch_before": (
                        lifecycle_epoch_before
                        if type(lifecycle_epoch_before) is int and
                        0 <= lifecycle_epoch_before <= _QUEUE_TRACE_MAX_EPOCH
                        else None
                    ),
                    "transfer_lifecycle_epoch_after": (
                        lifecycle_epoch_after
                        if type(lifecycle_epoch_after) is int and
                        0 <= lifecycle_epoch_after <= _QUEUE_TRACE_MAX_EPOCH
                        else None
                    ),
                }, flow_id=_fractional_queue_flow_id(
                    self, file.file_id, operation_sequence,
                ),
            )
            getattr(self, "_Controller__current_process_final_publication_file_ids", set()).discard(file.file_id)
            self._sync_final_move_succeeded_files_to_model()

    def __rollback_queue_dispatch(
            self, file_id: str, attempt: PendingQueueDispatch, *,
            revoke_resume: bool, restore_start: bool = True,
    ) -> None:
        if self.__pending_queues.sequence(file_id) != attempt.operation_sequence:
            return
        retired = self.__pending_queues.retire(file_id, attempt)
        if revoke_resume and retired and attempt.folder_resume_intent is not None:
            self.__retire_folder_resume(file_id)
        if not restore_start:
            return

        # Status may already have retired the row. Preserve noneligible state
        # from the original attempt so a failed Queue cannot rearm it.
        self._download_starts.rollback_queue(file_id, attempt.download_start_before)

    def __rollback_stop_admission(
            self, file_id: str, admission: StopAdmission, *, backend_outcome: str,
            rejection_reason: str, sequence: int, poll_correlation: Optional[str] = None,
            completed: bool = False, predecessor_failed: bool = False, restore_attempted: bool = False,
    ) -> None:
        stopped = self.__persist.stopped_file_names
        marker_before = file_id in stopped if completed else True
        if not admission.marker_before:
            stopped.discard(file_id)
        if not predecessor_failed:
            folder = admission.folder_to_restore(
                getattr(self.__persist, "folder_resume_intents", {}), backend_outcome=backend_outcome,
                completed=completed, predecessor_failed=False,
            )
            if folder is not None and not restore_attempted:
                self.__write_folder_resume_intent(*folder)
            if admission.dispatch is not None:
                self.__pending_queues.restore(file_id, admission.dispatch)
        self._download_starts.restore_stop(file_id, admission.download_start)
        marker_after = file_id in stopped
        self.__record_transfer_stop_breadcrumb(
            file_id, source="rollback", marker_before=marker_before, marker_after=marker_after,
            backend_outcome=backend_outcome, marker_observed=marker_after, operation_sequence=sequence,
            rejection_reason=rejection_reason, message="transfer_stop_marker_rollback",
            stop_poll_correlation=poll_correlation,
        )

    def __record_transfer_stop_breadcrumb(
            self,
            file_id: Optional[str],
            *,
            source: str,
            marker_before: bool,
            marker_after: bool,
            backend_outcome: str,
            marker_observed: Optional[bool] = None,
            operation_sequence: Optional[int] = None,
            descendant_stop_markers_cleared: Optional[int] = None,
            rejection_reason: str = "none",
            message: str = "transfer_stop_transition",
            stop_poll_correlation: Optional[str] = None,
    ) -> None:
        """Record identity-free Stop/Queue marker ordering evidence."""
        breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
        level = "warning" if source == "rollback" else "info"
        if not _breadcrumb_effectively_enabled(
                breadcrumb_trace, _TRANSFER_STOP_TRACE_CATEGORY, level,
        ):
            return
        if source not in _TRANSFER_STOP_TRACE_SOURCES or \
                backend_outcome not in _TRANSFER_STOP_TRACE_OUTCOMES or \
                rejection_reason not in _TRANSFER_STOP_TRACE_REASONS:
            return
        try:
            # Correlation and all diagnostic payload work stay behind the
            # complete category/level gate.  The file identity is never
            # passed to the collector; only a process-local opaque digest is.
            operation_correlation = None
            if isinstance(file_id, str):
                correlation_seed = file_id
                if type(operation_sequence) is int and operation_sequence > 0:
                    correlation_seed = "{}:{}".format(file_id, operation_sequence)
                    operation_correlation = opaque_trace_correlation(correlation_seed)
                else:
                    operation_correlation = opaque_trace_correlation(correlation_seed)
            details = {
                "schema": _TRANSFER_STOP_TRACE_SCHEMA,
                "transition_source": source,
                "marker_before": bool(marker_before),
                "marker_after": bool(marker_after),
                "backend_outcome": backend_outcome,
                "marker_observed": (
                    marker_observed if isinstance(marker_observed, bool) else None
                ),
                "operation_correlation": operation_correlation,
                "operation_sequence": (
                    operation_sequence
                    if type(operation_sequence) is int and operation_sequence > 0
                    else None
                ),
                "rejection_reason": rejection_reason,
            }
            if type(descendant_stop_markers_cleared) is int and \
                    0 <= descendant_stop_markers_cleared <= 2_147_483_647:
                details["descendant_stop_markers_cleared"] = descendant_stop_markers_cleared
            self.__record_breadcrumb(
                stage="transfer_stop",
                message=message,
                details=details,
                event_type="state_transition",
                corr_id=(
                    "transfer-stop:{}".format(operation_correlation)
                    if operation_correlation is not None
                    else "transfer-stop:aggregate"
                ),
                flow_id=(stop_poll_correlation if isinstance(stop_poll_correlation, str) and
                         re.fullmatch(r"lftp-poll:[0-9a-f]{16}", stop_poll_correlation) else None),
                trace_scope="flow" if operation_correlation is not None else "aggregate",
                category=_TRANSFER_STOP_TRACE_CATEGORY,
                level=level,
            )
        except Exception:
            # Diagnostics must never affect marker/lifecycle or backend work.
            self.logger.debug("Ignoring transfer Stop breadcrumb failure", exc_info=True)

    def __notify_stop_callbacks(self, callbacks: Sequence[StopCallback], success: bool,
                                message: str = "", status: int = 409) -> None:
        for callback in callbacks:
            try:
                if success:
                    callback.on_success()
                else:
                    callback.on_failure(message, status)
            except Exception:
                self.logger.warning("Stop callback failed", exc_info=True)

    def __settle_stop_callbacks(self, operation: _LftpOperation, success: bool,
                                message: str = "", status: int = 409) -> None:
        stop = operation.stop
        callbacks = stop.take_callbacks() if stop is not None else None
        if callbacks is None:
            return
        if success and stop is not None and stop.pending_completion and operation.file_id is not None:
            try:
                self.__consume_pending_completion_transaction(operation.file_id)
            except Exception:
                self.logger.exception("Unable to finalize stopped completion transaction")
                success, message, status = False, "Stop outcome could not be finalized", 500
        self.__notify_stop_callbacks(callbacks, success, message, status)

    def __finish_stop_success(
            self, file_id: str, callbacks: Sequence[StopCallback],
            trace: tuple[Command, ModelFile] | None = None, mode: str | None = None,
    ) -> None:
        self.__validate_worker.control_process.clear(file_id)
        self.__notify_stop_callbacks(callbacks, True)
        if trace is None:
            return
        command, file = trace
        details = {"command": "STOP", "lifecycle_phase": "dispatch", "completion": "accepted"}
        if mode is not None:
            details["mode"] = mode
        self.__record_command_breadcrumb(command, "command_finished", details, file=file)

    def __finish_deferred_stop(
            self, intent: DeferredQueueIntent, trace: tuple[Command, ModelFile] | None = None,
    ) -> None:
        self.__notify_deferred_queue_failure(intent, *intent.queue_failure)
        stop = intent.stop_settlement
        if stop is None:
            return
        callbacks = stop.take_callbacks() or []
        epochs = getattr(self, "_Controller__transfer_lifecycle_epochs", {})
        if stop.refresh_generation != getattr(self, "_Controller__path_pair_refresh_generation", None) or \
                stop.lifecycle_epoch != epochs.get(intent.file_id, 0) or \
                getattr(self, "_Controller__path_pair_refresh_requested", False):
            self.__notify_stop_callbacks(callbacks, False, "Stop was superseded", 409)
            return
        self.__record_transfer_stop_breadcrumb(
            intent.file_id, source="stop", marker_before=stop.admission.marker_before,
            marker_after=True, backend_outcome="success", marker_observed=True,
            rejection_reason="none", message="transfer_stop_marker_transition",
        )
        self.__finish_stop_success(intent.file_id, callbacks, trace)

    def __expire_stop_observation(self, operation: _LftpOperation) -> None:
        dispatch = operation.stop.admission.dispatch if operation.stop is not None else None
        if dispatch is not None and operation.file_id is not None:
            self.__pending_queues.restore(operation.file_id, dispatch)
        self.__settle_stop_callbacks(operation, False, "Stop outcome remains unknown; retry Stop", 504)

    def __settle_stops_from_snapshot(self, rows: tuple, healthy: bool,
                                     epoch: int, membership_complete: object) -> None:
        if healthy is not True or membership_complete is not True or not isinstance(rows, tuple):
            return
        census = None
        census_bound = False
        for operation in self.__lftp_owner.operations():
            stop = getattr(operation, "stop", None)
            if stop is None or not stop.waiting or stop.callbacks is None:
                continue
            if not self.__lftp_operation_is_current(operation):
                self.__settle_stop_callbacks(operation, False, "Stop was superseded", 409)
                continue
            if stop.expired(time.monotonic()):
                self.__expire_stop_observation(operation)
                continue
            if stop.epoch is None or epoch < stop.epoch:
                continue
            if not rows:
                self.__settle_stop_callbacks(operation, True)
                continue
            if not census_bound:
                pairs = getattr(self, "_Controller__path_pairs_by_id", None)
                if isinstance(pairs, dict):
                    roots = {pair_id: (getattr(pair, "remote_path", None), self.__get_staging_path(pair_id))
                             for pair_id, pair in pairs.items()}
                    census = StopCensus.bind(rows, roots)
                census_bound = True
            if census is not None and census.proves_absence(stop):
                self.__settle_stop_callbacks(operation, True)

    def __drain_lftp_operations(self) -> None:
        actions = LftpSettlementActions(
            is_current=self.__lftp_operation_is_current,
            read_dispatch=Controller.__lftp_completion_dispatch,
            executor_closing=lambda: self.__lftp_owner.closing,
            invalidate_queue_status=lambda: self.__invalidate_lftp_status_for_queue(),
            report=partial(Controller.__report_lftp_completion, self),
            publish_guarded=partial(Controller.__publish_lftp_guarded_queue, self),
            notify_queue_failure=partial(Controller.__notify_queue_failure_callbacks, self),
            accept_child=partial(Controller.__retain_lftp_child_resume, self),
            schedule_stop_poll=partial(Controller.__schedule_lftp_stop_poll, self),
            begin_stop_poll=partial(Controller.__begin_lftp_stop_poll, self),
            expire_stop=lambda operation: self.__expire_stop_observation(operation),
            settle_stop=lambda operation, success, message, status: self.__settle_stop_callbacks(
                operation, success, message, status,
            ),
            rollback=partial(Controller.__rollback_lftp_operation, self),
        )
        retired = self.__lftp_owner.settle(self.__pending_queues, actions)
        for operation, completion in retired:
            dispatch = Controller.__lftp_completion_dispatch(operation)
            if operation.action == "queue" and operation.file_id is not None and dispatch is not None:
                if completion.definitively_accepted:
                    self.__pending_queues.acknowledge_final_folder(operation.file_id, dispatch)
                    if dispatch.startup_folder_progress is not None:
                        self.__publish_saved_folder_progress(operation.file_id, dispatch)
                elif not completion.failed and completion.prompt_timed_out and dispatch.startup_folder_progress is not None:
                    dispatch.startup_folder_ack_pending = True
            recorder = self.__incoming_recovery_flow_recorder(operation.file_id, operation.operation_sequence)
            if recorder is not None:
                recorder("operation_retired", completion.retirement_trace())

    @staticmethod
    def __lftp_completion_dispatch(operation: _LftpOperation) -> Optional[PendingQueueDispatch]:
        dispatch = getattr(operation, "pending_dispatch", None)
        return dispatch if isinstance(dispatch, PendingQueueDispatch) else None

    def __publish_saved_folder_progress(self, file_id: str, dispatch: PendingQueueDispatch) -> None:
        resume = dispatch.startup_folder_progress
        if resume is None or not self.__pending_queues.owns(file_id, dispatch):
            return
        dispatch.startup_folder_progress = None
        dispatch.startup_folder_ack_pending = False
        source = self.__model_builder.get_remote_source_root(file_id)
        if source is not resume.source:
            accepted = self.__progressive_remote_scan_state.accepted_root_source(dispatch.path_pair_id, dispatch.name)
            if accepted is None or accepted[0] is not source or accepted[1] != resume.fingerprint:
                return
        progress = Controller.__current_saved_folder_queue_progress(self, file_id, dispatch)
        self.__model_builder.set_startup_folder_progress(
            file_id, source, resume.fingerprint, resume.stage_bytes,
            queued_final_bytes=progress.final_bytes if progress is not None else 0,
        )

    def __report_lftp_completion(self, operation: _LftpOperation, completion: LftpCompletion,
                                 authority: Optional[_QueueStagingAuthority]) -> None:
        action, file_id = operation.action, getattr(operation, "file_id", None)
        if completion.error is not None:
            self.logger.warning("Asynchronous lftp %s failed: %s", action, completion.error)
        if authority is not None:
            self.logger.info("Folder Queue declined before download: %s", authority.value)
        flow_id = _fractional_queue_flow_id(self, file_id, operation.operation_sequence) \
            if action == "queue" and isinstance(file_id, str) else None
        self.__record_lftp_executor_observation(
            getattr(operation, "executor_correlation", None), action, "harvest", completion.outcome,
            error=completion.error, exception_family=None, flow_id=flow_id,
        )
        if file_id is None or action not in ("queue", "stop"):
            return
        marked = file_id in self.__persist.stopped_file_names
        if action == "stop" or marked:
            self.__record_transfer_stop_breadcrumb(
                file_id, source=action, marker_before=marked, marker_after=marked, marker_observed=marked,
                backend_outcome=completion.outcome if completion.failed else "success",
                operation_sequence=getattr(operation, "operation_sequence", None),
                rejection_reason=completion.rejection_reason,
                message="transfer_stop_backend_outcome" if action == "stop" else "transfer_stop_queue_backend_outcome",
            )
        if action == "queue":
            _record_fractional_queue_trace(self, file_id, "queue_future_outcome", completion.queue_trace, flow_id=flow_id)

    def __publish_lftp_guarded_queue(
            self, operation: _LftpOperation, dispatch: PendingQueueDispatch, guarded: QueueGuard,
    ) -> None:
        file_id = operation.file_id
        assert file_id is not None
        saving = False
        if isinstance(guarded, StagingQueueGuard) and (identity := dispatch.folder_resume_intent) is not None:
            target = getattr(self, "_Controller__persist_controller_path", None)
            if target is None:
                if not self.__write_folder_resume_intent(file_id, identity):
                    dispatch.folder_resume_intent = None
            elif self.__persist.folder_resume_intents.get(file_id) != identity:
                source = dispatch.folder_restart_source
                if source is not None and self.__folder_queue_source_current(source) is not None:
                    accepted = _AcceptedGuardedFolderQueue(guarded.command, guarded.file, dispatch, source, guarded.leaves)
                    with self.__work_state_lock:
                        saving = self.__schedule_folder_write(
                            accepted, target, FolderIntentWrite(file_id, identity),
                            custody=partial(self.__accepted_guarded_stage_has_custody, accepted),
                        )
                dispatch.folder_resume_intent = None
        self.__publish_accepted_queue(
            guarded.file, guarded.command, operation.operation_sequence, guarded.stopped_marked, guarded.new_lifecycle,
        )
        if isinstance(guarded, ChildQueueGuard):
            Controller.__retain_lftp_child_resume(self, file_id, dispatch)
        if not saving:
            self.__reply_to_accepted_guarded_queue(guarded.command, guarded.file)

    def __reply_to_accepted_guarded_queue(self, command: Command, file: ModelFile) -> None:
        self.__validate_worker.control_process.clear(file.file_id)
        self.__record_command_breadcrumb(
            command=command, message="command_finished", file=file,
            details={"command": "QUEUE", "lifecycle_phase": "dispatch", "completion": "accepted"},
        )
        for index, callback in enumerate(command.callbacks):
            self.__record_queue_callback_trace(command, index, "success")
            try:
                callback.on_success()
            except Exception:
                self.logger.warning("Guarded Queue callback failed", exc_info=True)

    def __retain_lftp_child_resume(self, file_id: str, dispatch: PendingQueueDispatch) -> None:
        try:
            self.__accept_child_resume(file_id, dispatch)
        except Exception:
            self.logger.warning("Unable to retain child resume authority", exc_info=True)

    def __schedule_lftp_stop_poll(self, stop: StopSettlement) -> None:
        self.__next_lftp_status_poll_at = stop.observation_retry_at(
            self.__next_lftp_status_poll_at, self.__lftp_owner.status_future is not None,
            getattr(self, "_Controller__lftp_status_poll_retry_seconds", 1), datetime.now(),
        )

    def __begin_lftp_stop_poll(self, stop: StopSettlement) -> None:
        now = time.monotonic()
        with self.__model_lock:
            self.__progress_publication_epoch = getattr(self, "_Controller__progress_publication_epoch", 0) + 1
            self.__retire_lftp_status_future_locked()
            stop.begin_observing(self.__progress_publication_epoch, now)
        self.__next_lftp_status_poll_at = None
        self.__lftp_idle_status_authoritative = False

    def __rollback_lftp_operation(self, operation: _LftpOperation, completion: LftpCompletion,
                                  predecessor_failed: bool) -> None:
        file_id, stop = getattr(operation, "file_id", None), getattr(operation, "stop", None)
        restore_pending = False
        if operation.action == "queue" and file_id is not None:
            if (dispatch := Controller.__lftp_completion_dispatch(operation)) is not None:
                stale_folder = dispatch.folder_queue_authority is not None and \
                    completion.queue_result is not None and completion.queue_result.staging_authority is not None
                if stale_folder:
                    self.__discard_joined_folder_queue_write(dispatch)
                Controller.__rollback_queue_dispatch(
                    self, file_id, dispatch, revoke_resume=completion.outcome == "rejected" and not stale_folder,
                )
            if file_id in getattr(self, "_Controller__startup_recovery_owners", ()):
                self.__retire_startup_folder_presentation(file_id)
                receipt = completion.queue_result
                if dispatch is not None and receipt is not None and receipt.staging_authority in (
                        _QueueStagingAuthority.WORK_LOCK_BUSY, _QueueStagingAuthority.SCAN_PENDING,
                ):
                    # The saved Queue did not send a PTY command.
                    # A new current scan can retry without reusing the old proof.
                    self.__startup_recovery_owners.pop(file_id, None)
                    self.__retry_startup_recovery_scope(dispatch.path_pair_id)
        elif operation.action == "stop" and file_id is not None and stop is not None:
            restore_attempted = False
            if stop.admission.durable_folder_stop:
                folder = stop.admission.folder_to_restore(
                    self.__persist.folder_resume_intents, backend_outcome=completion.outcome,
                    completed=True, predecessor_failed=predecessor_failed,
                )
                if folder is not None:
                    restore_attempted = True
                    restore_pending = self.__park_stop_restore(folder, operation, completion)
            self.__rollback_stop_admission(
                file_id, stop.admission, backend_outcome=completion.outcome,
                rejection_reason=completion.rejection_reason,
                sequence=operation.operation_sequence, completed=True, predecessor_failed=predecessor_failed,
                **({"restore_attempted": True} if restore_attempted else {}),
            )
        elif operation.action == "reconfigure":
            self.__restore_lftp_reconfigure_request()
        if stop is not None and stop.callbacks is not None and not restore_pending:
            self.__settle_stop_callbacks(operation, False, *completion.stop_failure(operation.future.cancelled()))
        self.__next_lftp_status_poll_at = None
        self.__lftp_status_poll_correlation = None
        self.__lftp_idle_status_authoritative = False

    def __lftp_status_lineage_enabled(self) -> bool:
        """Check diagnostic policy before creating a poll correlation."""
        trace = getattr(getattr(self, "_Controller__context", None), "breadcrumb_trace", None)
        return any(
            _breadcrumb_effectively_enabled(trace, category, level)
            for category, level in (
                ("model.progress", "debug"),
                (ACTIVE_PROGRESS_TRACE_CATEGORY, "info"),
                ("transfer.lftp.status", "debug"),
                ("transfer.lftp.status", "warning"),
                ("transfer.lftp", "debug"),
                ("transfer.lftp", "warning"),
                ("completion.gate", "info"),
            )
        )

    def __lftp_status_poll_command_trace_enabled(self) -> bool:
        """Keep PTY phase tracing opt-in independently from model lineage."""
        trace = getattr(getattr(self, "_Controller__context", None), "breadcrumb_trace", None)
        return any(
            _breadcrumb_effectively_enabled(trace, "transfer.lftp.status", level)
            for level in ("debug", "warning")
        )

    def __begin_lftp_status_poll_lineage(self) -> Optional[str]:
        """Start one bounded, opaque lineage for a submitted PTY status poll."""
        if getattr(self.__lftp, "backend_name", "lftp") == "rclone":
            self.__lftp_status_poll_correlation = None
            return None
        if not self.__lftp_status_lineage_enabled():
            self.__lftp_status_poll_correlation = None
            return None
        self.__lftp_status_poll_correlation = "lftp-poll:{}".format(secrets.token_hex(8))
        return self.__lftp_status_poll_correlation

    def __record_lftp_status_poll_lineage(
            self, correlation: object, phase: str, details: Optional[dict[str, object]] = None,
    ) -> None:
        """Best-effort timing marker; never participates in LFTP ownership."""
        if not isinstance(correlation, str) or not correlation.startswith("lftp-poll:") or \
                len(correlation) != len("lftp-poll:") + 16 or \
                any(character not in "0123456789abcdef" for character in correlation[len("lftp-poll:"):]):
            return
        trace = getattr(getattr(self, "_Controller__context", None), "breadcrumb_trace", None)
        recorder = getattr(trace, "record_progress_lineage", None)
        if callable(recorder):
            try:
                recorder(correlation, phase, details)
            except Exception:
                pass

    def _take_lftp_status_poll_correlation(self) -> Optional[str]:
        """Consume the current diagnostic-only status poll lineage."""
        correlation = getattr(self, "_Controller__lftp_status_poll_correlation", None)
        self.__lftp_status_poll_correlation = None
        return correlation if isinstance(correlation, str) and correlation else None

    def _get_lftp_status_snapshot(self) -> Optional[tuple[list[LftpJobStatus], bool]]:
        """Return a completed snapshot, or None while the one PTY poll is in flight."""
        def completed_snapshot(statuses, healthy, correlation, disposition="accepted"):
            if disposition == "accepted":
                issue = getattr(self.__lftp, "last_transfer_issue", None)
                if isinstance(issue, TransferIssue):
                    status = self.__context.status.controller
                    if status.latest_transfer_issue != issue:
                        status.latest_transfer_issue = issue
            # Read immutable diagnostic scalars inside this completion; never a later poll's state.
            if disposition == "accepted":
                self.__status_diagnostic_snapshot = {
                    "statuses": statuses, "poll": correlation,
                    "membership_census": getattr(self, "_Controller__private_status_census_snapshot", None),
                    "accepted_monotonic_ns": time.monotonic_ns(),
                    "epoch": getattr(self, "_Controller__progress_publication_epoch", None),
                }
            try:
                from lftp.lftp import _record_lftp_status_poll_breadcrumb, _lftp_trace_count_bucket
                observation = getattr(self.__lftp, "_last_status_diagnostic_input", {})
                observation = observation if isinstance(observation, dict) else {}
                input_known = observation.get("poll_correlation") == correlation
                input_phase = observation.get("input_phase") if input_known else "unknown"
                parser_outcome = observation.get("parser_outcome") if input_known else "not_attempted"
                trace = getattr(getattr(self, "_Controller__context", None), "breadcrumb_trace", None)
                if not _breadcrumb_effectively_enabled(trace, "transfer.lftp.status", "info" if healthy else "warning"):
                    return (statuses, healthy)
                signature = (healthy, _lftp_trace_count_bucket(len(statuses)), input_phase, parser_outcome, disposition)
                if signature != getattr(self, "_Controller__status_snapshot_witness_signature", None):
                    _record_lftp_status_poll_breadcrumb(
                        getattr(getattr(self, "_Controller__context", None), "breadcrumb_trace", None),
                        correlation, "snapshot", process_alive=None, status_count=len(statuses), healthy=healthy,
                        input_phase=input_phase, parser_outcome=parser_outcome, snapshot_disposition=disposition,
                    )
                    self.__status_snapshot_witness_signature = signature
            except Exception:
                pass
            return (statuses, healthy)

        begin_lineage = getattr(self, "_Controller__begin_lftp_status_poll_lineage", None)
        record_lineage = getattr(self, "_Controller__record_lftp_status_poll_lineage", None)
        if not self.__uses_async_lftp_owner():
            self.__private_status_census_snapshot = None
            self.__positive_status_rows = None
            if callable(begin_lineage):
                correlation = begin_lineage()
            else:
                correlation = None
            if callable(record_lineage):
                record_lineage(correlation, "status_submit")
            try:
                if callable(record_lineage):
                    record_lineage(correlation, "status_start")
                if isinstance(self.__lftp, Lftp):
                    status_kwargs: dict[str, object] = {}
                    if isinstance(correlation, str) and self.__lftp_status_poll_command_trace_enabled():
                        status_kwargs["trace_poll_correlation"] = correlation
                    statuses = self.__lftp.status(**status_kwargs)
                else:
                    statuses = self.__lftp.status()
                if callable(record_lineage):
                    record_lineage(correlation, "status_finish")
            except Exception:
                # A failed synchronous poll has no completed snapshot for the
                # updater to consume, so do not let its lineage leak into a
                # later cached tick.
                self.__lftp_status_poll_correlation = None
                raise
            return completed_snapshot(list(statuses or []), bool(getattr(self.__lftp, "last_status_poll_healthy", True)), correlation)
        future = self.__lftp_owner.status_future
        if future is None:
            self.__private_status_census_snapshot = None
            if callable(begin_lineage):
                correlation = begin_lineage()
            else:
                correlation = None
            if callable(record_lineage):
                record_lineage(correlation, "status_submit")
            # Narrow controller fixtures bind this snapshot seam without the
            # diagnostic helper.  Missing instrumentation must retain the
            # legacy, argument-free status poll rather than failing a poll.
            trace_enabled = getattr(
                self, "_Controller__lftp_status_poll_command_trace_enabled", None,
            )
            command_trace_enabled = bool(trace_enabled()) if callable(trace_enabled) else False
            def poll() -> tuple[list[LftpJobStatus], bool, bool, tuple, bool]:
                if callable(record_lineage):
                    record_lineage(correlation, "status_start")
                try:
                    positive = False
                    if isinstance(self.__lftp, Lftp):
                        status_kwargs: dict[str, object] = {}
                        if isinstance(correlation, str) and command_trace_enabled:
                            status_kwargs["trace_poll_correlation"] = correlation
                        statuses, healthy, census = self.__lftp._status_with_private_census(
                            settle_timed_out_reply=True, **status_kwargs,
                        )
                        positive = (statuses is not None and
                                    self.__lftp._running_row_provenance(statuses) is
                                    LftpRunningRowProvenance.UNAMBIGUOUS)
                    else:
                        statuses = self.__lftp.status()
                        healthy = bool(getattr(self.__lftp, "last_status_poll_healthy", True))
                        census = False
                    rows = ()
                    if census or positive:
                        try:
                            rows = tuple((status.file_id, status.path_pair_id, status.remote_path,
                                          status.local_path, status.type, status.state,
                                          status.job_correlation) for status in statuses)
                        except Exception:
                            census = positive = False
                    if callable(record_lineage):
                        record_lineage(correlation, "status_finish")
                    return (list(statuses or []), healthy, census, rows, positive)
                except Exception:
                    if callable(record_lineage):
                        record_lineage(correlation, "status_finish", {"outcome": "exception"})
                    raise
            with self.__model_lock:
                submission_epoch = getattr(self, "_Controller__progress_publication_epoch", 0)
            if not self.__submit_lftp_operation("status", poll):
                self.__lftp_status_poll_correlation = None
                return None
            self.__lftp_status_future_correlation = correlation if isinstance(correlation, str) else None
            self.__lftp_status_future_publication_epoch = submission_epoch
            return None
        if not future.done():
            return None
        with self.__model_lock:
            if future is not self.__lftp_owner.status_future:
                return None
            self.__lftp_owner.discard_status()
            completed_correlation = getattr(self, "_Controller__lftp_status_future_correlation", None)
            self.__lftp_status_future_correlation = None
            submitted_epoch = getattr(self, "_Controller__lftp_status_future_publication_epoch", None)
            self.__lftp_status_future_publication_epoch = None
            if submitted_epoch is None:
                submitted_epoch = getattr(self, "_Controller__progress_publication_epoch", 0)
            epoch_matches = submitted_epoch == getattr(self, "_Controller__progress_publication_epoch", 0)
        if not epoch_matches:
            self.__private_status_census_snapshot = None
            self.__positive_status_rows = None
            intents = getattr(self, "_Controller__accepted_child_resumes", None)
            if isinstance(intents, dict):
                intents.clear()
            completed_snapshot([], False, completed_correlation, "epoch_rejected")
            self.__lftp_status_poll_correlation = None
            return None
        if completed_correlation != getattr(self, "_Controller__lftp_status_poll_correlation", None):
            # The reference may have been retired by Queue/reconfigure. The
            # snapshot remains useful, but it must not consume a newer token.
            self.__lftp_status_poll_correlation = None
        try:
            result = future.result()
            complete = len(result) in (4, 5) and result[2] is True
            self.__private_status_census_snapshot = (
                result[3] if complete else (), result[1], complete, submitted_epoch, completed_correlation,
            )
            self.__positive_status_rows = (
                _PositiveStatusRows(result[0], result[3], submitted_epoch)
                if len(result) == 5 and result[1] is True and result[4] is True else None
            )
            try:
                self.__observe_child_resume_census(result[0], result[1], complete)
            except Exception:
                # Receipt bookkeeping is optional and must not suppress Stop settlement.
                intents = getattr(self, "_Controller__accepted_child_resumes", None)
                if isinstance(intents, dict):
                    intents.clear()
                self.logger.warning("Unable to update child receipt from status census", exc_info=True)
            try:
                self.__settle_stops_from_snapshot(
                    self.__private_status_census_snapshot[0], result[1], submitted_epoch,
                    self.__private_status_census_snapshot[2],
                )
            except Exception:
                self.logger.warning("Unable to settle Stop from status census", exc_info=True)
            return completed_snapshot(result[0], result[1], completed_correlation)
        except Exception as exc:
            self.__private_status_census_snapshot = None
            self.__positive_status_rows = None
            intents = getattr(self, "_Controller__accepted_child_resumes", None)
            if isinstance(intents, dict):
                intents.clear()
            # A worker-side status exception must become an unhealthy poll,
            # not an exception escaping the controller loop.  The updater
            # applies its normal bounded retry cadence to this snapshot.
            self.logger.warning("Asynchronous lftp status poll failed: %s", exc)
            return (list(getattr(self, "_Controller__last_lftp_statuses", None) or []), False)

    def _lftp_status_future_state(self) -> str:
        return self.__lftp_owner.status_state()

    def _lftp_status_authority_context(self, poll_due: bool) -> dict[str, object]:
        """Return bounded, identity-free Queue/LFTP poll authority context."""
        status_future_state = self._lftp_status_future_state()

        pending_dispatch_count = 0
        lftp_queue_operation_pending_count = 0
        lftp_queue_operation_done_count = 0

        def collect_counts() -> None:
            nonlocal pending_dispatch_count
            nonlocal lftp_queue_operation_pending_count
            nonlocal lftp_queue_operation_done_count
            pending_dispatch_count = min(len(self.__pending_queues), _LFTP_STATUS_AUTHORITY_COUNT_LIMIT)

            for operation in self.__lftp_owner.operations():
                if getattr(operation, "action", None) != "queue":
                    continue
                future = getattr(operation, "future", None)
                try:
                    completed = future is not None and future.done() is True
                except Exception:
                    completed = False
                if completed:
                    if lftp_queue_operation_done_count < _LFTP_STATUS_AUTHORITY_COUNT_LIMIT:
                        lftp_queue_operation_done_count += 1
                elif lftp_queue_operation_pending_count < _LFTP_STATUS_AUTHORITY_COUNT_LIMIT:
                    lftp_queue_operation_pending_count += 1
                if (
                    lftp_queue_operation_pending_count >= _LFTP_STATUS_AUTHORITY_COUNT_LIMIT
                    and lftp_queue_operation_done_count >= _LFTP_STATUS_AUTHORITY_COUNT_LIMIT
                ):
                    break

        work_state_lock = getattr(self, "_Controller__work_state_lock", None)
        if work_state_lock is None:
            collect_counts()
        else:
            with work_state_lock:
                collect_counts()
        return {
            "poll_due": bool(poll_due),
            "status_future_state": status_future_state,
            "queue_dispatch_pending_count": pending_dispatch_count,
            "lftp_queue_operation_pending_count": lftp_queue_operation_pending_count,
            "lftp_queue_operation_done_count": lftp_queue_operation_done_count,
        }

    def _lftp_statuses_with_pending_dispatches(
            self, statuses: list[LftpJobStatus]
    ) -> list[LftpJobStatus]:
        """Make accepted queue intent visible before LFTP can acknowledge its prompt."""
        result = list(statuses)
        seen = {status.file_id for status in result}
        for file_id, dispatch in self.__pending_queues.items():
            if file_id in seen or self.__is_explicitly_stopped(dispatch.name, dispatch.path_pair_id):
                continue
            if dispatch.startup_folder_recovery:
                progress = Controller.__current_saved_folder_queue_progress(self, file_id, dispatch)
                status = SavedFolderQueueStatus(dispatch.operation_sequence, dispatch.name, progress)
            else:
                status = LftpJobStatus(
                    -dispatch.operation_sequence,
                    LftpJobStatus.Type.MIRROR if dispatch.is_dir else LftpJobStatus.Type.PGET,
                    LftpJobStatus.State.QUEUED,
                    dispatch.name,
                    "",
                )
            status.path_pair_id = dispatch.path_pair_id
            path_pair = self.__get_path_pair(dispatch.path_pair_id)
            status.path_pair_name = path_pair.name if path_pair is not None else None
            result.append(status)
        return result

    def __current_saved_folder_queue_progress(
            self, file_id: str, dispatch: PendingQueueDispatch,
    ) -> VerifiedSavedFolderProgress | None:
        progress = dispatch.startup_folder_verified_progress
        if progress is None:
            return None
        if dispatch.path_pair_id is None and self.__model_builder.get_local_source_root(file_id) is not progress.local:
            dispatch.startup_folder_verified_progress = None
            return None
        try:
            file = self.__model.get_file(file_id)
        except ModelError:
            return None
        current = self.__saved_folder_request(file, set())
        if (current is None or not progress.request.matches_binding(current)
                or progress.request.scans != self.__updater.saved_folder_scan_sessions()):
            dispatch.startup_folder_verified_progress = None
            return None
        # A new scan can temporarily lose its completed token while the same
        # exact Remote source, physical proof and scanner sessions still stand.
        if current.scans is None:
            return progress if current.source.source is progress.request.source.source else None
        if current.source.source is not progress.request.source.source:
            progress = replace(progress, request=current)
            dispatch.startup_folder_verified_progress = progress
        return progress

    def __has_unharvested_saved_folder_acceptance(self, file_id: str, dispatch: PendingQueueDispatch) -> bool:
        operations = [operation for operation in self.__lftp_owner.operations()
                      if operation.action == "queue" and operation.file_id == file_id
                      and operation.operation_sequence == dispatch.operation_sequence
                      and operation.pending_dispatch is dispatch]
        return len(operations) == 1 and operations[0].future.done() and not LftpCompletion.harvest(operations[0]).failed

    def _revoke_changed_saved_folder_queue_progress(self, changed_roots: set[tuple[Optional[str], str]]) -> None:
        if not changed_roots:
            return
        for dispatch in self.__pending_queues.values():
            if dispatch.startup_folder_recovery and (dispatch.path_pair_id, dispatch.name) in changed_roots:
                dispatch.startup_folder_source_changed = True
                dispatch.startup_folder_verified_progress = None
        self.__model_builder.revoke_changed_startup_folder_final_progress(changed_roots)

    def __get_enabled_path_pairs(self) -> List[PathPair]:
        if self.__context.path_pair_manager is None:
            return []
        return self.__context.path_pair_manager.get_enabled_pairs()

    def __resolve_runtime_fallback_paths(self, enabled_path_pairs: Sequence[PathPair]) -> tuple[str, str]:
        first_path_pair = enabled_path_pairs[0] if enabled_path_pairs else None
        local_path = first_path_pair.local_path if first_path_pair is not None else self.__configured_legacy_local_path
        remote_path = first_path_pair.remote_path if first_path_pair is not None else self.__configured_legacy_remote_path
        return (
            Controller.__require_runtime_path(local_path, "Lftp.local_path"),
            Controller.__require_runtime_path(remote_path, "Lftp.remote_path"),
        )

    def __apply_runtime_fallback_paths(self,
                                       local_path: str,
                                       remote_path: str,
                                       staging_path: str) -> None:
        """Apply the no-path-pair fallback consistently across collaborators."""
        self.__legacy_local_path = local_path
        self.__legacy_remote_path = remote_path
        self.__staging_path = staging_path
        self.__lftp.set_base_remote_dir_path(remote_path)
        self.__lftp.set_base_local_dir_path(staging_path)

        extract_worker = getattr(self, "_Controller__extract_worker", None)
        if extract_worker is not None:
            controller_cfg = self.__context.config.controller
            extract_out_dir = local_path if getattr(controller_cfg, "use_local_path_as_extract_path", True) else \
                Controller.__require_runtime_path(controller_cfg.extract_path, "Controller.extract_path")
            extract_worker.configure("paths", lambda worker: worker.set_base_paths(
                out_dir_path=extract_out_dir, local_path=local_path, local_path_fallback=staging_path,
            ))

        validate_worker = getattr(self, "_Controller__validate_worker", None)
        if validate_worker is not None:
            validate_worker.configure("paths", lambda worker: worker.set_base_paths(local_path, remote_path))

    def __preflight_runtime_storage_roots(
            self,
            enabled_path_pairs: Sequence[PathPair],
            path_pair_staging_paths: Dict[str, str],
            fallback_local_path: Optional[str] = None,
            fallback_staging_path: Optional[str] = None) -> None:
        """Fail before workers use configured storage roots.

        Staging and explicit extraction directories retain the existing
        controller/extractor creation behavior. Final roots are probed after
        those creation steps so a new pair's staging child can establish its
        previously-created parent root.
        """
        config = self.__context.config
        controller_cfg = config.controller
        roots: list[tuple[str, str, bool]] = []
        if enabled_path_pairs:
            for pair in enabled_path_pairs:
                roots.append((pair.local_path, "path pair '{}' local root".format(pair.name), False))
                roots.append((
                    path_pair_staging_paths[pair.id],
                    "path pair '{}' staging root".format(pair.name),
                    True,
                ))
        else:
            roots.extend((
                (fallback_local_path or self.__legacy_local_path, "legacy local root", False),
                (fallback_staging_path or self.__staging_path, "legacy staging root", True),
            ))

        if controller_cfg.use_local_path_as_extract_path is False:
            extract_path = Controller.__require_runtime_path(
                controller_cfg.extract_path,
                "Controller.extract_path",
            )
            roots.append((extract_path, "explicit extraction root", True))

        deduplicated_roots: dict[str, tuple[str, str, bool]] = {}
        for root, label, create_if_staging in roots:
            root_key = os.path.normcase(os.path.abspath(root))
            if root_key in deduplicated_roots:
                previous_root, previous_label, previous_create = deduplicated_roots[root_key]
                deduplicated_roots[root_key] = (previous_root, previous_label, previous_create or create_if_staging)
            else:
                deduplicated_roots[root_key] = (root, label, create_if_staging)

        for root, _, create_if_staging in deduplicated_roots.values():
            if create_if_staging:
                try:
                    os.makedirs(root, exist_ok=True)
                except OSError as exc:
                    raise ControllerError(
                        "Required runtime storage root '{}' is not creatable: {}".format(root, exc)
                    ) from exc

        for root, label, _ in deduplicated_roots.values():
            probe_path = None
            try:
                descriptor, probe_path = tempfile.mkstemp(prefix=".seedsync_write_test.", dir=root)
                os.close(descriptor)
                os.unlink(probe_path)
                probe_path = None
            except OSError as exc:
                raise ControllerError(
                    "Required runtime storage root '{}' ({}) is not writable: {}".format(root, label, exc)
                ) from exc
            finally:
                if probe_path is not None:
                    try:
                        os.unlink(probe_path)
                    except OSError:
                        pass

    def __capture_path_pair_runtime(self) -> PathPairRuntime:
        return PathPairRuntime(
            PathPairRuntimePaths(
                self.__path_pairs_by_id, self.__path_pair_staging_paths,
                (self.__legacy_local_path, self.__legacy_remote_path, self.__staging_path),
            ),
            getattr(self, "_Controller__active_scanner", None),
            getattr(self, "_Controller__local_scanner", None),
            getattr(self, "_Controller__remote_scanner", None),
            getattr(self, "_Controller__active_scan_process", None),
            getattr(self, "_Controller__local_scan_process", None),
            getattr(self, "_Controller__remote_scan_process", None),
        )

    def __publish_path_pair_runtime_references(self, runtime: PathPairRuntime) -> None:
        self.__path_pairs_by_id = runtime.paths.path_pairs
        self.__path_pair_staging_paths = runtime.paths.staging_paths
        self.__legacy_local_path, self.__legacy_remote_path, self.__staging_path = runtime.paths.fallback_paths
        self.__active_scanner = runtime.active_scanner
        self.__local_scanner = runtime.local_scanner
        self.__remote_scanner = runtime.remote_scanner
        self.__active_scan_process = runtime.active_process
        self.__local_scan_process = runtime.local_process
        self.__remote_scan_process = runtime.remote_process

    def __prepare_path_pair_runtime(self, enabled_path_pairs: list[PathPair], cleanup: ExitStack) -> PathPairRuntime:
        config = self.__context.config
        controller_cfg = config.controller
        fallback_local_path, fallback_remote_path = self.__resolve_runtime_fallback_paths(enabled_path_pairs)
        fallback_staging_path = self.__build_staging_path(fallback_local_path, config.lftp.staging_path)
        path_pairs_by_id = {pair.id: pair for pair in enabled_path_pairs}
        path_pair_staging_paths = {pair.id: self.__build_path_pair_staging_path(pair) for pair in enabled_path_pairs}

        if getattr(self, "_Controller__started", False):
            # Storage preparation creates staging directories and probes
            # writability. Reject a repointed alias before either operation.
            self.__validate_reserved_relocation_identities(path_pairs_by_id)
            self.__preflight_runtime_storage_roots(
                enabled_path_pairs, path_pair_staging_paths, fallback_local_path, fallback_staging_path,
            )

        active_scanner = self.__build_active_scanner(
            enabled_path_pairs, path_pair_staging_paths, fallback_staging_path
        )
        local_scanner = self.__build_local_scanner(
            enabled_path_pairs, path_pair_staging_paths, fallback_local_path, fallback_staging_path
        )
        remote_scanner = self.__build_remote_scanner(enabled_path_pairs, fallback_remote_path)
        def prepare_process(
                role: str, scanner: ActiveScannerRuntime | LocalScannerRuntime | RemoteScannerRuntime,
                interval_attr: str, *, recycle: bool, **options,
        ) -> ScannerProcess:
            process = ScannerProcess(
                scanner=scanner,
                interval_in_ms=Controller.__require_runtime_int(getattr(controller_cfg, interval_attr),
                                                               f"Controller.{interval_attr}"),
                breadcrumb_trace=self.__context.breadcrumb_trace.create_emitter(),
                recycle_scan_worker=recycle,
                result_available_callback=self.wake_process,
                **options,
            )
            cleanup.callback(self.__best_effort_teardown, f"unstarted {role} scan queues", process.close_queues)
            return process

        active_scan_process = prepare_process(
            "active", active_scanner, "interval_ms_downloading_scan", recycle=False, verbose=False,
        )
        # Local scanning keeps its retained graph inline. Only the remote
        # scanner benefits from recycling a serialized scanfs response.
        local_scan_process = prepare_process("local", local_scanner, "interval_ms_local_scan", recycle=False)
        remote_scan_process = prepare_process(
            "remote", remote_scanner, "interval_ms_remote_scan", recycle=True,
            performance_diagnostics=getattr(self.__context, "performance_diagnostics", None),
        )
        return PathPairRuntime(
            PathPairRuntimePaths(
                path_pairs_by_id, path_pair_staging_paths,
                (fallback_local_path, fallback_remote_path, fallback_staging_path),
            ),
            active_scanner, local_scanner, remote_scanner,
            active_scan_process, local_scan_process, remote_scan_process,
        )

    def __refresh_path_pair_runtime_state(
            self, enabled_path_pairs: Optional[List[PathPair]] = None,
            *, active_files: list[tuple[str, Optional[str], Optional[str]]] | None = None,
    ) -> PathPairRuntime:
        if enabled_path_pairs is None:
            enabled_path_pairs = self.__get_enabled_path_pairs()
        retirement = None
        if active_files is not None and self.__started:
            retirement = getattr(self, "_Controller__retired_path_pair_scanners", None)
            if retirement is None:
                retirement = self.__retired_path_pair_scanners = RetiredPathPairScanners(
                    lambda process: self.__teardown_process("retired scanner", process, terminate=False),
                    self.wake_process, self.logger,
                )
            if not retirement.available():
                raise ControllerError("Path pair refresh is waiting for retired scanners")
        with ExitStack() as cleanup:
            replacement = self.__prepare_path_pair_runtime(enabled_path_pairs, cleanup)
            previous = self.__capture_path_pair_runtime()
            paths = replacement.paths
            # An alias can change after the HTTP reservation. Recheck immediately
            # before mutating any collaborator; a rejection needs no runtime rollback.
            self.__validate_reserved_relocation_identities(paths.path_pairs)
            activating_scanners = False
            try:
                self.__configure_path_pair_runtime_paths(paths)
                self.__publish_path_pair_runtime_references(replacement)
                self.__sync_persist_to_model_builder_if_ready()
                self.__begin_local_inventory_runtime_generation(paths.path_pairs)
                if active_files is not None:
                    activating_scanners = True
                    # The exact prepared bundle owns these same queues after
                    # start, but partially started processes now need joining.
                    cleanup.pop_all()
                    cleanup.callback(self.__teardown_path_pair_runtime_scanners, replacement)
                    self.__configure_path_pair_validation(paths)
                    if self.__started:
                        replacement.set_mp_log_queue(self.__mp_logger.queue, self.__mp_logger.log_level)
                        replacement.start()
                        self.__set_active_scanner_files(active_files)
                        self.__active_scan_process.force_scan()
                        force_scan_with_caller(self.__local_scan_process, caller="path_pair_refresh")
                        self.__remote_scan_process.force_scan()
                        self.__next_lftp_status_poll_at = None
                        self.__lftp_status_poll_correlation = None
                        self.__lftp_idle_status_authoritative = False
            except Exception:
                if activating_scanners:
                    cleanup.close()
                # Marker replay reads Controller pair IDs, so republish the old
                # references before restoring and synchronizing the old mapping.
                self.__publish_path_pair_runtime_references(previous)
                try:
                    self.__restore_path_pair_runtime_state(previous, restore_validation=activating_scanners)
                except Exception as restore_exc:
                    message = "Path pair runtime consistency restore failed: {}".format(restore_exc)
                    self.__record_path_pair_runtime_error(message)
                    raise _PathPairRuntimeRestoreError(message) from restore_exc
                raise
            cleanup.pop_all()
        if retirement is not None:
            retirement.retire(previous)
        return previous

    def __configure_path_pair_runtime_paths(self, paths: PathPairRuntimePaths, *, transfer_first: bool = False) -> None:
        if not transfer_first:
            self.__apply_runtime_fallback_paths(*paths.fallback_paths)
        self.__set_transfer_path_pairs(paths.transfer_pairs())
        if transfer_first:
            self.__apply_runtime_fallback_paths(*paths.fallback_paths)
        self.__refresh_model_builder_local_paths(paths.path_pairs, paths.staging_paths)

    def __refresh_model_builder_local_paths(
            self,
            path_pairs_by_id: Optional[Dict[str, PathPair]] = None,
            path_pair_staging_paths: Optional[Dict[str, str]] = None,
            fallback_local_path: Optional[str] = None,
            fallback_staging_path: Optional[str] = None):
        if path_pairs_by_id is None:
            path_pairs_by_id = self.__path_pairs_by_id
        if path_pair_staging_paths is None:
            path_pair_staging_paths = self.__path_pair_staging_paths

        local_root_paths: Dict[Optional[str], str] = {None: fallback_local_path or self.__legacy_local_path}
        local_staging_paths: Dict[Optional[str], str] = {None: fallback_staging_path or self.__staging_path}
        for pair_id, pair in path_pairs_by_id.items():
            local_root_paths[pair_id] = pair.local_path
            local_staging_paths[pair_id] = path_pair_staging_paths.get(
                pair_id, fallback_staging_path or self.__staging_path
            )
        self.__model_builder.set_local_root_paths(local_root_paths, local_staging_paths)

    def __begin_local_inventory_runtime_generation(self, path_pairs: Mapping[str, PathPair]) -> None:
        """Delegate inventory freshness to the existing path-pair runtime transition."""
        builder = self.__model_builder
        begin = getattr(type(builder), "begin_local_inventory_runtime_generation", None)
        revision_getter = getattr(type(builder), "local_library_inventory_revision", None)
        if not callable(begin) or not callable(revision_getter):
            return
        enabled_scopes: set[Optional[str]] = set(path_pairs) or {None}
        before = revision_getter(builder)
        begin(builder, enabled_scopes)
        if revision_getter(builder) != before:
            self.notify_model_summary_changed()

    def __record_path_pair_runtime_error(self, error_msg: str):
        self.__path_pair_runtime_error = error_msg
        self.__context.status.server.up = False
        self.__context.status.server.error_msg = error_msg
        self.__record_breadcrumb(
            stage="path_pair_runtime",
            message="path_pair_runtime_error",
            details={
                "error_message": error_msg,
            },
            event_type="failure",
            corr_id="path_pair_runtime",
        )

    def __clear_path_pair_runtime_error(self):
        if self.__path_pair_runtime_error is None:
            return
        if self.__context.status.server.error_msg == self.__path_pair_runtime_error:
            self.__context.status.server.up = True
            self.__context.status.server.error_msg = None
        self.__path_pair_runtime_error = None

    def __build_active_scanner(
        self,
        enabled_path_pairs: List[PathPair],
        path_pair_staging_paths: dict[str, str],
        fallback_staging_path: Optional[str] = None,
    ) -> ActiveScannerRuntime:
        config = self.__context.config
        if enabled_path_pairs:
            return MultiPathActiveScanner({
                pair.id: path_pair_staging_paths[pair.id] for pair in enabled_path_pairs
            }, use_temp_file=Controller.__require_runtime_bool(config.lftp.use_temp_file, "Lftp.use_temp_file"))
        return ActiveScanner(
            fallback_staging_path or self.__staging_path,
            use_temp_file=Controller.__require_runtime_bool(config.lftp.use_temp_file, "Lftp.use_temp_file")
        )

    def __build_local_scanner(
        self,
        enabled_path_pairs: List[PathPair],
        path_pair_staging_paths: dict[str, str],
        fallback_local_path: Optional[str] = None,
        fallback_staging_path: Optional[str] = None,
    ) -> LocalScannerRuntime:
        config = self.__context.config
        performance_diagnostics = getattr(self.__context, "performance_diagnostics", None)
        if enabled_path_pairs:
            return MultiPathLocalScanner([
                LocalScanner(
                    local_path=pair.local_path,
                    use_temp_file=Controller.__require_runtime_bool(config.lftp.use_temp_file, "Lftp.use_temp_file"),
                    staging_path=path_pair_staging_paths[pair.id],
                    managed_extract_folders_enabled=Controller.__require_runtime_bool(
                        config.controller.managed_extract_folders_enabled,
                        "Controller.managed_extract_folders_enabled",
                    ),
                    path_pair_id=pair.id,
                    path_pair_name=pair.name,
                    performance_diagnostics=performance_diagnostics,
                ) for pair in enabled_path_pairs
            ], performance_diagnostics=performance_diagnostics)
        return LocalScanner(
            local_path=fallback_local_path or self.__legacy_local_path,
            use_temp_file=Controller.__require_runtime_bool(config.lftp.use_temp_file, "Lftp.use_temp_file"),
            staging_path=fallback_staging_path or self.__staging_path,
            managed_extract_folders_enabled=Controller.__require_runtime_bool(
                config.controller.managed_extract_folders_enabled,
                "Controller.managed_extract_folders_enabled",
            ),
            performance_diagnostics=performance_diagnostics,
        )

    def __build_remote_scanner(
            self,
            enabled_path_pairs: List[PathPair],
            fallback_remote_path: Optional[str] = None) -> RemoteScannerRuntime:
        config = self.__context.config
        performance_diagnostics = getattr(self.__context, "performance_diagnostics", None)
        remote_python_path = getattr(config.lftp, "remote_python_path", None)
        if not isinstance(remote_python_path, str):
            remote_python_path = None
        remote_scan_lease = getattr(self, "_Controller__remote_scan_lease", None)
        remote_scan_lease_kwargs = {} if remote_scan_lease is None else {
            "remote_scan_lease": remote_scan_lease,
        }
        if enabled_path_pairs:
            return MultiPathRemoteScanner([
                RemoteScanner(
                    remote_address=Controller.__require_runtime_path(config.lftp.remote_address, "Lftp.remote_address"),
                    remote_username=Controller.__require_runtime_path(config.lftp.remote_username, "Lftp.remote_username"),
                    remote_password=self.__ssh_password,
                    remote_port=Controller.__require_runtime_int(config.lftp.remote_port, "Lftp.remote_port"),
                    remote_path_to_scan=pair.remote_path,
                    local_path_to_scan_script=Controller.__require_runtime_path(
                        self.__context.args.local_path_to_scanfs, "Args.local_path_to_scanfs"
                    ),
                    remote_path_to_scan_script=Controller.__require_runtime_path(
                        config.lftp.remote_path_to_scan_script, "Lftp.remote_path_to_scan_script"
                    ),
                    remote_python_path=remote_python_path,
                    path_pair_id=pair.id,
                    path_pair_name=pair.name,
                    performance_diagnostics=performance_diagnostics,
                    **remote_scan_lease_kwargs,
                ) for pair in enabled_path_pairs
            ], performance_diagnostics=performance_diagnostics)
        return RemoteScanner(
            remote_address=Controller.__require_runtime_path(config.lftp.remote_address, "Lftp.remote_address"),
            remote_username=Controller.__require_runtime_path(config.lftp.remote_username, "Lftp.remote_username"),
            remote_password=self.__ssh_password,
            remote_port=Controller.__require_runtime_int(config.lftp.remote_port, "Lftp.remote_port"),
            remote_path_to_scan=fallback_remote_path or self.__legacy_remote_path,
            local_path_to_scan_script=Controller.__require_runtime_path(
                self.__context.args.local_path_to_scanfs, "Args.local_path_to_scanfs"
            ),
            remote_path_to_scan_script=Controller.__require_runtime_path(
                config.lftp.remote_path_to_scan_script, "Lftp.remote_path_to_scan_script"
            ),
            remote_python_path=remote_python_path,
            performance_diagnostics=performance_diagnostics,
            **remote_scan_lease_kwargs,
        )

    def __mark_path_pair_refresh_completed(self, generation: Optional[int] = None):
        if generation is None:
            generation = self.__path_pair_refresh_generation
        with self.__path_pair_refresh_lock:
            self.__path_pair_refresh_completed_generation = max(
                self.__path_pair_refresh_completed_generation,
                generation
            )

    def is_path_pair_reconciled(self, path_pair_id: Optional[str]) -> bool:
        """True only after scans covered this root and no local authority is unknown."""
        with self.__model_lock:
            local_reconciled = path_pair_id in getattr(
                self, "_Controller__reconciled_local_path_pair_ids", set()
            )
            remote_reconciled = path_pair_id in getattr(
                self, "_Controller__reconciled_remote_path_pair_ids", set()
            )
            if not local_reconciled or not remote_reconciled:
                return False
            unknown_snapshotter = getattr(
                getattr(self, "_Controller__model_builder", None),
                "unknown_local_path_pair_ids_snapshot",
                None,
            )
            unknown_path_pair_ids = unknown_snapshotter() if callable(unknown_snapshotter) else ()
            return path_pair_id not in unknown_path_pair_ids

    def __current_local_root_scan_proof(
            self, file: ModelFile, diagnostic: Optional[dict[str, object]] = None, *,
            allow_reconciled: bool = False,
    ) -> Optional[tuple[SystemFile, str, int]]:
        """Return exact current root proof only above its pair/full work floor."""
        def record_diagnostic(**facts: object) -> None:
            if diagnostic is None:
                return
            try:
                diagnostic.update(facts)
            except Exception:
                # Optional observation must never change the authority result.
                pass

        def reject(reason: str, result: str = "rejected") -> None:
            record_diagnostic(result=result, reason=reason)

        if not file.is_dir or file.full_path != file.name:
            reject("root_shape")
            return None
        remote_reconciled = getattr(self, "_Controller__reconciled_remote_path_pair_ids", set())
        remote_ready = isinstance(remote_reconciled, set) and file.path_pair_id in remote_reconciled
        record_diagnostic(remote_ready=remote_ready)
        if not remote_ready:
            reject("remote_not_ready")
            return None
        builder = getattr(self, "_Controller__model_builder", None)
        unknown_snapshotter = getattr(builder, "unknown_local_path_pair_ids_snapshot", None)
        checker = getattr(builder, "has_current_local_root_scan_proof", None)
        if not callable(unknown_snapshotter) or not callable(checker):
            reject("builder_reader_unavailable", "unknown")
            return None
        try:
            unknown_pairs = unknown_snapshotter()
            if not isinstance(unknown_pairs, (set, frozenset, list, tuple)):
                reject("overlay_unknown_unavailable", "unknown")
                return None
            overlay_unknown = file.path_pair_id in unknown_pairs
            record_diagnostic(overlay_unknown=overlay_unknown)
            if not overlay_unknown and not (allow_reconciled and
                    file.path_pair_id in self.__reconciled_local_path_pair_ids):
                reject("overlay_not_unknown")
                return None
            process = getattr(self, "_Controller__local_scan_process", None)
            snapshotter = getattr(process, "root_scan_authority_snapshot", None)
            accumulator = getattr(self, "_Controller__progressive_local_scan_state", None)
            source_reader = getattr(accumulator, "current_root_scan_source_with_proof", None)
            if not callable(snapshotter) or not callable(source_reader):
                reject("scan_reader_unavailable", "unknown")
                return None
            snapshot = snapshotter(file.path_pair_id)
            snapshot_valid = isinstance(snapshot, tuple) and len(snapshot) == 3 and \
                type(snapshot[0]) is str and bool(snapshot[0]) and \
                type(snapshot[1]) is int and snapshot[1] >= 0 and \
                type(snapshot[2]) is int and snapshot[2] >= 0
            if snapshot_valid and diagnostic is not None:
                record_diagnostic(
                    process_generation=snapshot[1] if snapshot[1] <= 2**63 - 1 else None,
                    effective_work_floor=snapshot[2] if snapshot[2] <= 2**63 - 1 else None,
                )
            source = source_reader(file.path_pair_id, file.name)
            if diagnostic is not None:
                try:
                    diagnostic_reader = getattr(
                        type(accumulator), "current_root_scan_source_with_proof_diagnostic", None,
                    )
                    if callable(diagnostic_reader):
                        _, companion_diagnostic = diagnostic_reader(
                            accumulator, file.path_pair_id, file.name,
                        )
                        if isinstance(companion_diagnostic, dict):
                            root_proof_gate = companion_diagnostic.get("root_proof_gate")
                            if isinstance(root_proof_gate, dict):
                                record_diagnostic(root_proof_gate=root_proof_gate)
                except Exception:
                    # Optional proof-gate detail cannot change source authority.
                    pass
            if not snapshot_valid:
                reject("scan_snapshot_unknown", "unknown")
                return None
            if source is None:
                record_diagnostic(source_present=False)
                reject("source_absent")
                return None
            if not isinstance(source, tuple) or len(source) != 3:
                reject("source_shape_unknown", "unknown")
                return None
            root, root_session, root_generation = source
            if not isinstance(root, SystemFile):
                reject("source_shape_unknown", "unknown")
                return None
            run_mismatch = root_session != snapshot[0]
            if run_mismatch:
                if diagnostic is not None:
                    valid_generation = type(root_generation) is int and 0 <= root_generation <= 2**63 - 1
                    record_diagnostic(
                        source_present=True,
                        run_matches_current=False,
                        root_generation=root_generation if valid_generation else None,
                        root_vs_work_floor=(
                            "at_or_above" if root_generation >= snapshot[2] else "below"
                        ) if valid_generation and snapshot[2] <= 2**63 - 1 else "unknown",
                        root_vs_process_generation=(
                            "at_or_below" if root_generation <= snapshot[1] else "ahead"
                        ) if valid_generation and snapshot[1] <= 2**63 - 1 else "unknown",
                    )
                reject("run_mismatch")
                return None
            if type(root_generation) is not int:
                if diagnostic is not None:
                    record_diagnostic(
                        source_present=True,
                        run_matches_current=True,
                        root_generation=None,
                        root_vs_work_floor="unknown",
                        root_vs_process_generation="unknown",
                    )
                reject("source_shape_unknown", "unknown")
                return None
            if diagnostic is not None:
                record_diagnostic(
                    source_present=True,
                    run_matches_current=True,
                    root_generation=root_generation if 0 <= root_generation <= 2**63 - 1 else None,
                    root_vs_work_floor=(
                        "at_or_above" if root_generation >= snapshot[2] else "below"
                    ) if 0 <= root_generation <= 2**63 - 1 and snapshot[2] <= 2**63 - 1 else "unknown",
                    root_vs_process_generation=(
                        "at_or_below" if root_generation <= snapshot[1] else "ahead"
                    ) if 0 <= root_generation <= 2**63 - 1 and snapshot[1] <= 2**63 - 1 else "unknown",
                )
            if root_generation < snapshot[2]:
                reject("below_work_floor")
                return None
            if root_generation > snapshot[1]:
                reject("ahead_of_process")
                return None
            builder_matches = checker(
                file.file_id, root_session, root_generation, expected_source=root,
            ) is True
            record_diagnostic(builder_proof_matches_source=builder_matches)
            if not builder_matches:
                reject("builder_proof_mismatch")
                return None
            record_diagnostic(result="accepted", reason="accepted")
            return root, root_session, root_generation
        except Exception:
            # Queue authority is fail-closed if optional proof inspection fails.
            reject("inspection_error", "unknown")
            return None

    def __has_current_local_root_scan_proof(self, file: ModelFile) -> bool:
        """Whether this exact directory root has current local and remote evidence."""
        return self.__current_local_root_scan_proof(file) is not None

    def __queue_missing_root_token(
            self, file: ModelFile, *, probe: bool,
    ) -> Optional[tuple[str, int]]:
        """Bind a fresh remote-only directory to exact local absence for manual Queue."""
        pair_id = file.path_pair_id
        if (
            not pair_id or not file.is_dir or file.full_path != file.name
            or "/" in file.name or "\\" in file.name
            or file.state != ModelFile.State.DEFAULT or file.local_size is not None or file.local_present
            or not file.remote_has_transferable_content or file.explicitly_stopped or file.final_move_pending
            or (file.name, pair_id, file.path_pair_name) in
            getattr(self, "_Controller__pending_completion_file_names", ())
            or pair_id not in getattr(self, "_Controller__reconciled_remote_path_pair_ids", ())
            or os.stat not in os.supports_dir_fd or not hasattr(os, "O_NOFOLLOW") or not hasattr(os, "O_DIRECTORY")
        ):
            return None
        scanner = getattr(self, "_Controller__local_scan_process", None)
        read_scope = getattr(scanner, "root_scan_authority_snapshot", None)
        scope = read_scope(pair_id) if callable(read_scope) else None
        if not isinstance(scope, tuple) or len(scope) != 3:
            return None
        # Use the current scanner identity to fence admission. Only the
        # no-follow filesystem checks below prove absence for the selected root.
        token = scope[:2]
        if not probe:
            return token
        try:
            paths = self.__resolve_safe_final_move_paths(file.name, pair_id)
            if paths is None:
                return None
            staging_root, final_root, staging, final = paths
            journal, _ = self.__retirement_binding(file.name, pair_id, staging, final, paths[:2])
            if retirement_journal.path_exists(journal):
                return None
            names = (file.name, file.name + Constants.LFTP_TEMP_FILE_SUFFIX,
                     file.name + ".lftp-pget-status",
                     file.name + Constants.LFTP_TEMP_FILE_SUFFIX + ".lftp-pget-status")
            for root in (staging_root, final_root):
                fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
                try:
                    for name in names:
                        try:
                            os.stat(name, dir_fd=fd, follow_symlinks=False)
                        except FileNotFoundError:
                            continue
                        return None
                finally:
                    os.close(fd)
            return token
        except OSError:
            return None

    def __has_fresh_local_root_scan_proof(
            self, file: ModelFile, intent: DeferredQueueIntent,
            diagnostic: Optional[dict[str, object]] = None,
    ) -> bool:
        """Whether the selected directory root was proved after this rescan began."""
        def record_diagnostic(**facts: object) -> None:
            if diagnostic is None:
                return
            try:
                diagnostic.update(facts)
            except Exception:
                # Optional observation must never change the authority result.
                pass

        def reject(reason: str) -> bool:
            record_diagnostic(result="rejected", reason=reason)
            return False

        if not isinstance(file, ModelFile) or file.file_id != intent.file_id or \
                file.path_pair_id != intent.path_pair_id or not file.is_dir or file.full_path != file.name:
            record_diagnostic(root_shape_ok=False)
            return reject("root_shape")
        record_diagnostic(root_shape_ok=True)
        baseline = read_scan_token(scan_baseline(intent.rescan_generations, "local"))
        if baseline is None or baseline[1] < 0:
            return reject("baseline_unavailable")
        baseline_session, baseline_generation = baseline
        proof = self.__current_local_root_scan_proof(file, diagnostic)
        inspect_absence = proof is None and intent.phase == "initial_rescan"
        token = proof[1:] if proof is not None else None
        if inspect_absence:
            token = self.__queue_missing_root_token(file, probe=True)
        if token is None:
            return False
        run_matches = token[0] == baseline_session
        if diagnostic is not None:
            record_diagnostic(
                run_matches_baseline=run_matches,
                generation_vs_baseline=(
                    generation_order(token[1], baseline_generation)
                ) if 0 <= token[1] <= 2**63 - 1 and 0 <= baseline_generation <= 2**63 - 1 else "unknown",
            )
        if not run_matches:
            return reject("baseline_run_mismatch")
        if token[1] <= baseline_generation:
            # A new no-follow check of both namespaces can prove absence
            # before the Local successor publishes. Use it only on the
            # unreconciled path, which repeats the check at dispatch.
            if (not inspect_absence or token[1] != baseline_generation or intent.joined_rescan_tokens or
                    intent.rescan_failure_reason is not None or
                    self.is_path_pair_reconciled(file.path_pair_id) or
                    token != self.__queue_missing_root_token(file, probe=False)):
                return reject("baseline_not_newer")
        record_diagnostic(result="accepted", reason="accepted")
        return True

    def is_remote_delete_eligible(self, file: ModelFile) -> bool:
        """Require final publication proof before deleting staged remote data."""
        if file.path_pair_id is None:
            staging_root = self.__staging_path
            final_root = self.__legacy_local_path
        else:
            path_pair = self.__get_path_pair(file.path_pair_id)
            staging_root = self.__get_staging_path(file.path_pair_id)
            final_root = path_pair.local_path if path_pair is not None else None
        try:
            requires_final_move = (
                not isinstance(staging_root, str) or not isinstance(final_root, str)
                or os.path.normcase(os.path.realpath(staging_root)) != os.path.normcase(os.path.realpath(final_root))
            )
        except OSError:
            requires_final_move = True
        return not requires_final_move or file.file_id in self.__persist.final_move_succeeded_file_names

    def has_current_process_final_publication(self, file: ModelFile) -> bool:
        return file.file_id in getattr(self, "_Controller__current_process_final_publication_file_ids", set())

    def remote_delete_lifecycle_token(self, file: ModelFile) -> tuple[int, int]:
        return (
            getattr(self, "_Controller__path_pair_refresh_generation", 0),
            getattr(self, "_Controller__transfer_lifecycle_epochs", {}).get(file.file_id, 0),
        )

    def _accept_ordinary_stop_display_status(self, statuses: Optional[list[LftpJobStatus]]) -> None:
        """Bind peer display evidence at the existing async status intake."""
        if not isinstance(self.__lftp, Lftp):
            return
        witness = getattr(self, "_Controller__ordinary_stop_peer_progress", None)
        evidence = getattr(self, "_Controller__positive_status_rows", None)
        if witness is None:
            if evidence is None:
                return
            witness = self.__ordinary_stop_peer_progress = OrdinaryStopPeerProgress(self)
        try:
            witness.accept_status(statuses, evidence)
        except Exception:
            witness.invalidate()

    def _accept_ordinary_stop_display_scan(self, result: object) -> None:
        witness = getattr(self, "_Controller__ordinary_stop_peer_progress", None)
        if witness is not None:
            try:
                witness.accept_active_scan(self.__active_scan_process, result)
            except Exception:
                witness.invalidate()

    def _ordinary_stop_display_overlays(self) -> dict:
        witness = getattr(self, "_Controller__ordinary_stop_peer_progress", None)
        if witness is not None:
            try:
                return witness.overlays(self.__model, self.__model_builder)
            except Exception:
                witness.invalidate()
        return {}

    def __queue_progress_peers(self, queued_file: ModelFile) -> set[str]:
        model = self.__model
        overlays = model.active_progress_overlays_snapshot()
        if not isinstance(overlays, dict) or not overlays:
            return set()

        def paths(file: ModelFile) -> Optional[tuple[str, str, str]]:
            pair_id = file.path_pair_id
            pair = self.__get_path_pair(pair_id)
            if pair is None and (pair_id is not None or self.__path_pairs_by_id):
                return None
            if pair is not None and not getattr(pair, "enabled", False):
                return None
            try:
                relative = self.__canonical_relative_transfer_path(file)
            except LftpError:
                return None
            return configured_transfer_paths(
                relative, self.__legacy_remote_path if pair is None else pair.remote_path,
                self.__get_staging_path(pair_id), self.__legacy_local_path if pair is None else pair.local_path,
            )

        target = paths(queued_file)
        if target is None:
            return set()
        identities = model.active_progress_overlay_job_identities_snapshot()
        snapshots = {}
        for file_id, overlay in overlays.items():
            peer = model.published_file(file_id)
            if peer is None or file_id not in identities or not self.is_path_pair_reconciled(peer.path_pair_id):
                continue
            source = paths(peer)
            if source is not None and not configured_transfers_overlap(target, source):
                snapshots[file_id] = (overlay, identities[file_id])
        epochs = getattr(self, "_Controller__transfer_lifecycle_epochs", {})
        return model.matching_active_progress_overlays(
            snapshots, lambda file_id: epochs.get(file_id, 0), counterless_base_file_ids=snapshots.keys(),
        )

    def __advance_transfer_lifecycle(
            self, file_id: str, *, explicit_stop: bool = False, queued_file: Optional[ModelFile] = None,
    ) -> None:
        owner = getattr(self, "_Controller__copy_ownership", None)
        if owner is not None:
            owner.discard(file_id)
        getattr(self, "_Controller__pending_regular_retirements", {}).pop(file_id, None)
        getattr(self, "_Controller__pending_regular_proofs", {}).pop(file_id, None)
        retained = getattr(self, "_Controller__transient_final_sources", None)
        if isinstance(retained, dict) and file_id in retained:
            retained.pop(file_id, None)
            setter = getattr(getattr(self, "_Controller__model_builder", None), "set_transient_final_sources", None)
            if callable(setter):
                try:
                    setter({key: item[0] for key, item in retained.items()})
                except Exception:
                    pass
        # Revoke the target immediately. Only an independently witnessed
        # peer may retain its last published counter.
        self.__persist.display_progress_floors.pop(file_id, None)
        evict_transfer_progress = getattr(
            getattr(self, "_Controller__model_builder", None), "evict_transfer_progress_for_lifecycle", None,
        )
        if callable(evict_transfer_progress):
            evict_transfer_progress({file_id})
        with self.__model_lock:
            peers = set()
            ordinary = getattr(self, "_Controller__ordinary_stop_peer_progress", None)
            if ordinary is not None:
                try:
                    if explicit_stop:
                        peers = ordinary.prepare(self.__model, self.__model_builder, file_id)
                    else:
                        ordinary.invalidate()
                except Exception:
                    ordinary.invalidate()
            if explicit_stop:
                self.__model.withdraw_folder_progress_for_stop(
                    file_id, getattr(self, "_Controller__transfer_lifecycle_epochs", {}).get(file_id, 0),
                )
            elif queued_file is not None:
                peers = self.__queue_progress_peers(queued_file)
            if peers:
                self.__model.clear_active_progress_overlays_except(peers)
            else:
                self.__model.clear_active_progress_overlays()
            self.__progress_publication_epoch = getattr(self, "_Controller__progress_publication_epoch", 0) + 1
            self.__retire_lftp_status_future_locked()
        if not hasattr(self, "_Controller__transfer_lifecycle_epochs"):
            self.__transfer_lifecycle_epochs = {}
        self.__transfer_lifecycle_epochs[file_id] = self.__transfer_lifecycle_epochs.get(file_id, 0) + 1
        def belongs(child_id: str) -> bool:
            if child_id.startswith(file_id + "/"):
                return True
            try:
                root = json.loads(file_id)
                child = json.loads(child_id)
            except (TypeError, ValueError):
                return False
            return isinstance(root, list) and isinstance(child, list) and len(root) == len(child) == 2 and \
                root[0] == child[0] and isinstance(root[1], str) and isinstance(child[1], str) and \
                child[1].startswith(root[1] + "/")
        intents = getattr(self, "_Controller__accepted_child_resumes", {})
        if isinstance(intents, dict):
            for child_id in tuple(intents):
                if child_id == file_id or belongs(child_id):
                    intents.pop(child_id, None)
        counts = getattr(self, "_Controller__child_final_move_failure_counts", {})
        due = getattr(self, "_Controller__child_final_move_retry_due", {})
        if not isinstance(counts, dict) or not isinstance(due, dict):
            return
        for child_id in set(counts).union(due):
            if belongs(child_id):
                counts.pop(child_id, None)
                due.pop(child_id, None)

    def __retire_lftp_status_future_locked(self) -> None:
        """Invalidate the one in-flight status snapshot at a fence boundary."""
        self.__private_status_census_snapshot = None
        self.__positive_status_rows = None
        self.__lftp_owner.discard_status(cancel=True)
        self.__lftp_status_future_correlation = None
        self.__lftp_status_future_publication_epoch = None
        self.__lftp_status_poll_correlation = None

    def _record_path_pair_reconciliation(
            self,
            local_path_pair_ids: Optional[set[str | None]],
            remote_path_pair_ids: Optional[set[str | None]],
    ) -> None:
        """Replace standing per-side authority after a scan-side event."""
        if not hasattr(self, "_Controller__reconciled_local_path_pair_ids"):
            self.__reconciled_local_path_pair_ids = set()
            self.__reconciled_remote_path_pair_ids = set()
        if local_path_pair_ids is not None:
            self.__reconciled_local_path_pair_ids = set(local_path_pair_ids)
        if remote_path_pair_ids is not None:
            self.__reconciled_remote_path_pair_ids = set(remote_path_pair_ids)

    def _record_path_pair_scan_tokens(
            self, local_result: Optional[object], remote_result: Optional[object],
    ) -> None:
        """Apply per-pair scan authority to the existing tokens and Queue intents."""
        tokens = getattr(self, "_Controller__scan_authority_tokens", None)
        if not isinstance(tokens, dict):
            tokens = {"local": {}, "remote": {}}
            self.__scan_authority_tokens = tokens

        for side, result in (("local", local_result), ("remote", remote_result)):
            if result is None:
                continue
            intake = ScanAuthorityIntake(side, result)
            current = tokens.get(side, {})
            if not isinstance(current, dict):
                current = {}
            if intake.updates is not None:
                current.update(intake.updates)
                tokens[side] = current

            handoff = None
            selected = {}
            try:
                if _authority_handoff_trace_enabled(self):
                    handoff = getattr(self, "_record_authority_handoff_breadcrumb", None)
                    intents = getattr(self, "_Controller__deferred_queue_intents", None)
                    for index, intent in enumerate(intents.values() if isinstance(intents, dict) else ()):
                        if index >= _AUTHORITY_HANDOFF_MAX_INTENTS:
                            break
                        if (isinstance(intent, DeferredQueueIntent) and type(intent.phase) is str and
                                intent.phase in ("initial_rescan", "rescan") and type(intent.file_id) is str):
                            selected[id(intent)] = intent
            except Exception:
                selected.clear()

            read_trace = None
            warning = None
            if intake.may_fail_intents:
                try:
                    if self.queue_http_wait_trace_enabled():
                        read_trace = self.__record_queue_readiness_trace
                        warning = self.logger.warning
                except Exception:
                    pass
                for intent in self.__deferred_queue_intents.values():
                    decision = intake.decide(
                        intent.path_pair_id, intent.phase, intent.rescan_generations,
                        intent.rescan_failure_reason,
                        current.get(intent.path_pair_id) if intake.missing and
                        (intent.path_pair_id is None or type(intent.path_pair_id) is str) else None,
                    )
                    if decision.failure_reason is not None:
                        intent.rescan_failure_reason = decision.failure_reason
                    target = selected.pop(id(intent), None)
                    if callable(read_trace) and (decision.failure_reason or decision.ignored_failure):
                        record_scan_readiness(intake, intent, decision, read_trace, warning)
                    if target is not None and callable(handoff):
                        record_scan_handoff(intake, target, decision, handoff)

            if callable(handoff):
                for intent in selected.values():
                    try:
                        decision = intake.decide(
                            intent.path_pair_id, intent.phase, intent.rescan_generations,
                            intent.rescan_failure_reason, current.get(intent.path_pair_id),
                        )
                        record_scan_handoff(intake, intent, decision, handoff)
                    except Exception:
                        # Optional handoff evidence cannot affect token admission.
                        pass

    def validate_path_pair_relocation(self, existing: PathPair, updated: PathPair) -> None:
        """Preflight an enabled-pair alias switch without moving user data."""
        if PathPairRelocation.prove(existing, updated) is not None:
            with self.__work_state_lock:
                self.__require_idle_relocation_pair(existing)

    def reserve_path_pair_relocation(self, existing: PathPair, updated: PathPair) -> None:
        """Prove aliases outside shared state, then reserve the exact idle pair."""
        proof = PathPairRelocation.prove(existing, updated)
        if proof is None:
            return
        with self.__work_state_lock:
            self.__require_idle_relocation_pair(existing)
            reservations = self.__path_pair_relocation_reservations
            if existing.id in reservations:
                raise PathPairError("Path pair '{}' is already being relocated".format(existing.name))
            current = self.__path_pairs_by_id.get(existing.id)
            if current is None or not current.enabled or current.local_path != proof.old_path:
                raise PathPairError("Enabled path pair relocation directory identity changed during preflight")
            self.__path_pair_relocation_reservations = {**reservations, existing.id: proof}

    def release_path_pair_relocation(self, pair_id: str) -> None:
        with self.__work_state_lock:
            remaining = dict(self.__path_pair_relocation_reservations)
            remaining.pop(pair_id, None)
            self.__path_pair_relocation_reservations = remaining

    def __validate_reserved_relocation_identities(self, path_pairs_by_id: Dict[str, PathPair]) -> None:
        for pair_id, proof in self.__path_pair_relocation_reservations.items():
            proof.verify_activation(path_pairs_by_id.get(pair_id))

    def __path_pair_relocation_reserved(self, path_pair_id: Optional[str]) -> bool:
        # Admission reads the copy-on-write reservation snapshot. Dispatch
        # checks again atomically with work registration.
        return path_pair_id is not None and path_pair_id in self.__path_pair_relocation_reservations

    def __require_idle_relocation_pair(self, pair: PathPair) -> None:
        if self.__path_pair_busy_file_ids_locked(pair.id):
            raise PathPairError("Path pair '{}' is busy; wait for active work to finish before relocating".format(pair.name))

    __pending_completion_overlaps_scope = staticmethod(retry_paths_overlap)

    def __path_pair_busy_file_ids_locked(
            self, pair_id: Optional[str], ignored_dispatch_file_id: Optional[str] = None,
            *, pending_completion_scope: Optional[str] = None,
            ignored_pending_completion_file_id: Optional[str] = None,
            ignored_move_attempt: Optional[_ManualRetryMove[Controller.Command]] = None,
            ignored_deferred_move_file_id: Optional[str] = None,
            publication_controls: Optional[_PlacementControls] = None) -> set[str]:
        """Snapshot parent-owned dispatch and worker state without reading subprocess queues."""
        file_ids: set[str] = set()
        for name, entry_pair_id, _ in (
            list(self.__active_downloading_file_names) +
            list(self.__active_extracting_file_names)
        ):
            if entry_pair_id == pair_id:
                file_ids.add(ModelFile.build_file_id(name, entry_pair_id))
        for name, entry_pair_id, _ in list(self.__pending_completion_file_names):
            if entry_pair_id == pair_id and (
                    pending_completion_scope is None or
                    self.__pending_completion_overlaps_scope(name, pending_completion_scope)):
                file_id = ModelFile.build_file_id(name, entry_pair_id)
                if file_id != ignored_pending_completion_file_id:
                    file_ids.add(file_id)
        file_ids.update(file_id for file_id in self.__pending_queues if self.__file_id_targets_path_pair(file_id, pair_id))
        file_ids.update(
            file_id for file_id in getattr(self, "_Controller__pending_command_dispatch_file_ids", set())
            if file_id != ignored_dispatch_file_id and self.__file_id_targets_path_pair(file_id, pair_id)
        )
        file_ids.update(file_id for file_id in getattr(self, "_Controller__pending_extract_file_ids", set()) if self.__file_id_targets_path_pair(file_id, pair_id))
        file_ids.update(file_id for file_id in getattr(self, "_Controller__pending_validation_file_ids", set()) if self.__file_id_targets_path_pair(file_id, pair_id))
        # A detached publication has already acquired these locks together.
        with self.__move_attempt_lock if publication_controls is None else nullcontext():
            pending_ids = {file_id for file_id, owner in self.__move_attempt_reservations.items()
                           if ignored_move_attempt is None or owner is not ignored_move_attempt}
            pending_ids.update(file_id for file_id in self.__deferred_move_file_ids
                               if file_id != ignored_deferred_move_file_id)
            pending_ids.update(self.__pending_auto_purge_file_ids)
        file_ids.update(file_id for file_id in pending_ids if self.__file_id_targets_path_pair(file_id, pair_id))
        for status in self.__last_lftp_statuses or []:
            if getattr(status, "path_pair_id", None) == pair_id and getattr(status, "state", None) in (LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING):
                file_ids.add(status.file_id)
        with self.__command_state_lock() if publication_controls is None else nullcontext():
            processes = self.__command_processes
            for wrapper in processes:
                if getattr(wrapper.event_file, "path_pair_id", None) == pair_id or self.__file_id_targets_path_pair(wrapper.file_id, pair_id):
                    file_ids.add(wrapper.file_id)
            if publication_controls is None:
                with self.__command_queue.mutex:
                    queued = tuple(self.__command_queue.queue)
            else:
                queued = publication_controls.queued
            for command in queued:
                if self.__command_targets_path_pair(command, pair_id):
                    file_ids.add(command.filename)
            deferred = processes.admissions.parked_commands() if publication_controls is None else publication_controls.deferred
            for command in deferred:
                if self.__command_targets_path_pair(command, pair_id):
                    file_ids.add(command.delete_identity)
        return file_ids

    def _record_worker_terminal_ids(self, extract_ids: set[str], validation_ids: set[str]) -> None:
        with self.__work_state_lock:
            self.__pending_extract_file_ids.difference_update(extract_ids)
            self.__pending_validation_file_ids.difference_update(validation_ids)

    def __begin_command_dispatch(self, file_id: str, path_pair_id: Optional[str], drain_ids: set[str]) -> bool:
        """Admit a dequeued command while the drain holds the work lock."""
        if path_pair_id is not None and path_pair_id in self.__path_pair_relocation_reservations:
            return False
        self.__pending_command_dispatch_file_ids.add(file_id)
        drain_ids.add(file_id)
        return True

    def __command_targets_path_pair(self, command: "Controller.Command", pair_id: Optional[str]) -> bool:
        if self.__file_id_targets_path_pair(command.filename, pair_id):
            return True
        try:
            file = self.__model.get_file(command.filename)
        except Exception:
            return False
        return getattr(file, "path_pair_id", None) == pair_id

    @staticmethod
    def __file_id_targets_path_pair(file_id: object, pair_id: Optional[str]) -> bool:
        if not isinstance(file_id, str):
            return False
        try:
            decoded = json.loads(file_id)
        except (TypeError, ValueError, json.JSONDecodeError):
            return False
        return isinstance(decoded, list) and len(decoded) == 2 and decoded[0] == pair_id

    def refresh_path_pairs(self, wait: bool = False, timeout_secs: Optional[float] = None):
        startup_validation_error = getattr(self, "_Controller__startup_validation_error", None)
        if startup_validation_error is not None:
            raise ControllerError(startup_validation_error)
        if getattr(self, "_Controller__startup_failed", False):
            raise ControllerError("Cannot refresh path pairs, controller startup failed")
        if not self.__started:
            self.__apply_path_pair_refresh()
            self.__mark_path_pair_refresh_completed(self.__path_pair_refresh_generation)
            if self.__path_pair_runtime_error is not None:
                raise ControllerError(self.__path_pair_runtime_error)
            return
        with self.__path_pair_refresh_lock:
            request: int | Future[int]
            if self.__path_pair_refresh_requested or self.__path_pair_refresh_has_capacity_locked():
                request = self.__admit_path_pair_refresh_locked()
            else:
                # Waiting for the previous activation or retired scanners
                # changes no current placement authority until admission.
                request = getattr(self, "_Controller__deferred_path_pair_refresh", None) or Future()
                self.__deferred_path_pair_refresh = request
        self.wake_process()

        if not wait:
            return

        if timeout_secs is None:
            timeout_secs = Constants.CONTROLLER_SETUP_TIMEOUT_IN_SECS
        deadline = time.monotonic() + timeout_secs
        while time.monotonic() < deadline:
            with self.__path_pair_refresh_lock:
                if isinstance(request, Future) and request.done():
                    request = request.result()
                if isinstance(request, int) and self.__path_pair_refresh_completed_generation >= request:
                    break
            time.sleep(Constants.MAIN_THREAD_SLEEP_INTERVAL_IN_SECS)
        else:
            raise ControllerError("Timed out waiting for path pair refresh")

        if self.__path_pair_runtime_error is not None:
            raise ControllerError(self.__path_pair_runtime_error)

    def __path_pair_refresh_has_capacity_locked(self) -> bool:
        retirement = getattr(self, "_Controller__retired_path_pair_scanners", None)
        native_children = getattr(self, "_Controller__native_child_recovery", None)
        return (self.__path_pair_refresh_completed_generation >= self.__path_pair_refresh_generation and
                (retirement is None or retirement.available()) and
                (native_children is None or not native_children.has_rename_permits()) and
                not self.__settled_copies.projection_due and
                not self.__copy_marker_commit_scopes() and
                not any(move.retirement_admitted for move in self.__manual_retry_moves()))

    def __admit_path_pair_refresh_locked(self) -> int:
        self.__path_pair_refresh_requested = True
        self.__path_pair_refresh_generation += 1
        generation = self.__path_pair_refresh_generation
        deferred = getattr(self, "_Controller__deferred_path_pair_refresh", None)
        if deferred is not None:
            self.__deferred_path_pair_refresh = None
            deferred.set_result(generation)
        return generation

    def request_lftp_reconfigure(self):
        with self.__model_lock:
            self.__model.clear_active_progress_overlays()
            self.__progress_publication_epoch = getattr(self, "_Controller__progress_publication_epoch", 0) + 1
            self.__retire_lftp_status_future_locked()
        with self.__lftp_reconfigure_lock:
            self.__lftp_reconfigure_requested = True
        self.__lftp_status_poll_correlation = None
        self.__lftp_idle_status_authoritative = False
        self.__next_lftp_status_poll_at = None
        self.wake_process()

    def wake_process(self) -> None:
        """Notify the controller job that new runtime work is available."""
        condition = getattr(self, "_Controller__process_wake_condition", None)
        if condition is None:
            condition = Condition()
            self.__process_wake_condition = condition
            self.__process_wake_generation = 0
        with condition:
            self.__process_wake_generation = getattr(self, "_Controller__process_wake_generation", 0) + 1
            condition.notify_all()

    def __sync_private_move_copies(self) -> None:
        config = getattr(getattr(self, "_Controller__context", None), "config", None)
        config_path = getattr(config, "file_path", None)
        if not isinstance(config_path, str) or not config_path:
            return
        staging = self.__path_pair_staging_paths
        pairs = {
            pair_id: (pair.local_path, staging[pair_id] if pair_id in staging else self.__get_staging_path(pair_id))
            for pair_id, pair in self.__path_pairs_by_id.items()
        }
        if not pairs and self.__legacy_local_path:
            pairs[None] = (self.__legacy_local_path, self.__staging_path)
        if self.__copy_ownership is None:
            self.__copy_ownership = MoveCopyOwnership(
                self.wake_process, placement_publication.has_linux_mountpoint_at_or_below, self.logger,
            )
        self.__copy_ownership.configure(config_path, pairs)

    def _automatic_root_copy_attempt(self, pair_id: str, file_id: str) -> Optional[MoveCopyAttempt]:
        owner = self.__copy_ownership
        return owner.root_attempt(pair_id, file_id) if owner is not None else None

    def _has_active_root_copy(self, file: ModelFile, binding: tuple[object, ...],
                              source: tuple[object, ...]) -> bool:
        owner = self.__copy_ownership
        pair_id = file.path_pair_id
        return (owner is not None and pair_id is not None and
                owner.has_current_root(pair_id, file.file_id, binding, source) and
                not self.__is_explicitly_stopped(file.full_path, pair_id))

    def _has_current_native_child_settlement(self, file: ModelFile) -> bool:
        pair_id = file.path_pair_id
        owner = getattr(self, "_Controller__native_child_recovery", None)
        scanner = self.__local_scan_process
        scans = self.__progressive_local_scan_state
        if pair_id is None or owner is None or not isinstance(scanner, ScannerProcess) or scans is None:
            return False
        session = scanner.session_token
        if scans.session_token != session:
            return False
        now = time.monotonic()
        for attempt in owner.live_child_settlements(pair_id, file.name):
            fence, authority = attempt.fence, attempt.authority
            if (attempt.retry_at <= now and authority is not None and fence is not None and fence.token is not None
                    and fence.matches(scanner, session) and scans.has_pending_root_move(pair_id, file.name, fence.token)
                    and authority.boundary._scope_epoch_current()
                    and not self.__is_explicitly_stopped(attempt.scope.child, pair_id)):
                return True
        return False

    def _take_root_copy_ready_signal(self, pair_id: Optional[str], file_id: str) -> bool:
        owner = self.__copy_ownership
        return owner is not None and owner.take_root_ready_signal(pair_id, file_id)

    def process_wake_generation(self) -> int:
        condition = getattr(self, "_Controller__process_wake_condition", None)
        if condition is None:
            self.__process_wake_condition = Condition()
            self.__process_wake_generation = 0
            return 0
        with condition:
            return getattr(self, "_Controller__process_wake_generation", 0)

    def wait_for_process_wake(self, observed_generation: int, timeout: float) -> bool:
        """Wait without losing a notification that races with controller work."""
        condition = getattr(self, "_Controller__process_wake_condition", None)
        if condition is None:
            condition = Condition()
            self.__process_wake_condition = condition
            self.__process_wake_generation = 0
        with condition:
            return condition.wait_for(
                lambda: getattr(self, "_Controller__process_wake_generation", 0) != observed_generation,
                timeout=max(0.0, timeout),
            )

    def has_active_runtime_work(self) -> bool:
        """Return whether progress or command state needs the 100 ms cadence."""
        try:
            with self.__work_state_lock:
                if self.__pending_completion_file_names or self.__pending_queues or \
                        self.__pending_command_dispatch_file_ids or self.__pending_extract_file_ids or \
                        self.__pending_validation_file_ids or self.__move_attempt_reservations:
                    return True
            if self.__active_downloading_file_names or self.__active_extracting_file_names or \
                    self.__command_processes or not self.__command_queue.empty():
                return True
            for scan_process in (
                    self.__active_scan_process, self.__local_scan_process, self.__remote_scan_process):
                has_pending_results = getattr(scan_process, "has_pending_results", None)
                if callable(has_pending_results):
                    try:
                        pending = has_pending_results()
                    except Exception:
                        pending = False
                    if isinstance(pending, bool) and pending:
                        return True
            if any(
                status.state in (LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING)
                for status in (self.__last_lftp_statuses or [])
            ):
                return True
            # A real-LFTP status poll owns the PTY until its future settles.
            # Keep the controller on the bounded active cadence while it is
            # pending; the future completion callback wakes it immediately.
            status_future = self.__lftp_owner.status_future
            if status_future is not None and not status_future.done():
                return True
            if any(not operation.future.done() for operation in self.__lftp_owner.operations()
            ):
                return True
            future = self.__collision_compare_future
            if (future is not None and not future.done()) or \
                    getattr(self, "_Controller__collision_preparation", None) is not None or \
                    getattr(self, "_Controller__collision_settlement", None) is not None:
                return True
            with self.__path_pair_refresh_lock:
                if self.__path_pair_refresh_requested:
                    return True
            with self.__lftp_reconfigure_lock:
                return self.__lftp_reconfigure_requested
        except Exception:
            return True

    def next_process_delay_seconds(self) -> float:
        """Return the nearest real runtime or bounded health deadline."""
        if self.has_active_runtime_work():
            delay = self._ACTIVE_PROCESS_INTERVAL_SECONDS
            deadline = min(
                (deadline for owner in self.__command_processes if isinstance(owner, CommandProcess)
                 if (deadline := owner.next_result_poll_deadline) is not None),
                default=None,
            )
            if deadline is not None:
                delay = min(delay, max(0.0, deadline - time.monotonic()))
            next_lftp_poll = self.__next_lftp_status_poll_at
            if next_lftp_poll is not None and not self.__lftp_idle_status_authoritative and \
                    not self.__lftp_status_poll_retry_active and not self.__lftp_reconfigure_requested and \
                    self.__lftp_owner.status_future is None and self.__uses_async_lftp_owner():
                # Another active wake can arrive just before a healthy poll is
                # due. Wait only for the remaining time without spinning on
                # an overdue poll that the current turn could not service.
                remaining = (next_lftp_poll - datetime.now()).total_seconds()
                if 0 < remaining < delay:
                    delay = remaining
            return delay
        now = datetime.now()
        now_monotonic = time.monotonic()
        delays = [self._IDLE_HEALTH_INTERVAL_SECONDS]
        next_lftp_poll = self.__next_lftp_status_poll_at
        if next_lftp_poll is None:
            if not self.__lftp_idle_status_authoritative:
                delays.append(0.0)
        else:
            delays.append(max(0.0, (next_lftp_poll - now).total_seconds()))
        retry_moves = getattr(self, "_Controller__retry_moves", None)
        retry_poll = retry_moves.pending_poll_delay(now, now_monotonic) if retry_moves is not None else None
        if retry_poll is not None:
            delays.append(retry_poll)
        next_active_scan = getattr(self, "_Controller__next_active_scan_force_at", None)
        if isinstance(next_active_scan, datetime):
            delays.append(max(0.0, (next_active_scan - now).total_seconds()))
        retry_delays = [
            max(0.0, (due_at - now).total_seconds())
            for due_at in getattr(self, "_Controller__move_retry_due", {}).values()
            if isinstance(due_at, datetime)
        ]
        if retry_delays:
            delays.append(min(retry_delays))
        for deadline in (
            getattr(self.__extract_worker, "idle_deadline", None),
            getattr(self.__validate_worker, "idle_deadline", None),
            self.__updater.next_child_reconcile_deadline() if isinstance(
                getattr(self, "_Controller__updater", None), ModelUpdater,
            ) else None,
        ):
            if isinstance(deadline, (int, float)):
                delays.append(max(0.0, float(deadline) - now_monotonic))
        # Deferred initial rescans are runtime-only, but their retained Queue
        # callbacks still need a scheduler wake at the terminal deadline when
        # neither scanner publishes a result nor another command arrives.
        intents = getattr(self, "_Controller__deferred_queue_intents", None)
        if isinstance(intents, dict):
            for intent in intents.values():
                if not isinstance(intent, DeferredQueueIntent) or intent.phase != "initial_rescan":
                    continue
                wait = intent.initial_scan_deadline.wake_delay(
                    now_monotonic, self._DEFERRED_INITIAL_RESCAN_TIMEOUT_IN_SECS, intent.rescan_requested,
                )
                if wait is not None:
                    delays.append(wait)
        return min(delays)

    def __has_pending_folder_write_admission(self) -> bool:
        return any(not isinstance(owner.launch, _NativeFolderRetirement)
                   for owner in getattr(self, "_Controller__pending_folder_queue_writes", {}).values())

    def __consume_lftp_reconfigure_request(self) -> bool:
        if self.__has_pending_folder_write_admission():
            return False
        with self.__lftp_reconfigure_lock:
            if not self.__lftp_reconfigure_requested:
                return False
            self.__lftp_reconfigure_requested = False
            return True

    def __restore_lftp_reconfigure_request(self):
        with self.__lftp_reconfigure_lock:
            self.__lftp_reconfigure_requested = True

    def __consume_path_pair_refresh_request(self):
        # A reserved Queue must submit against the mapping it proved. Continue
        # status and disjoint commands while that write is outstanding.
        if self.__has_pending_folder_write_admission():
            return None
        with self.__path_pair_refresh_lock:
            if not self.__path_pair_refresh_requested:
                if getattr(self, "_Controller__deferred_path_pair_refresh", None) is None or \
                        not self.__path_pair_refresh_has_capacity_locked():
                    return None
                self.__admit_path_pair_refresh_locked()
            if (getattr(self, "_Controller__collision_preparation", None) is not None or
                    getattr(self, "_Controller__collision_compare_claim", None) is not None) and \
                    not self.__cancel_and_settle_collision_claim_for_refresh():
                return None
            self.__path_pair_refresh_requested = False
            return self.__path_pair_refresh_generation

    def __configure_path_pair_validation(self, paths: PathPairRuntimePaths) -> None:
        validation_path_pairs: dict[str, object] = dict(paths.path_pairs)
        self.__validate_worker.configure("pairs", lambda worker: worker.set_path_pairs_by_id(validation_path_pairs))

    def __restore_path_pair_runtime_state(self, runtime: PathPairRuntime, *, restore_validation: bool) -> None:
        paths = runtime.paths
        # A failed mapping install restores transfer ownership before adjusting
        # the fallback. After activation begins restore every collaborator in
        # its normal mapping order, then replay markers against the old roots.
        self.__configure_path_pair_runtime_paths(paths, transfer_first=not restore_validation)
        if restore_validation:
            self.__configure_path_pair_validation(paths)
        self.__sync_persist_to_model_builder_if_ready()
        if not restore_validation:
            return
        self.__record_breadcrumb(
            stage="path_pair_runtime",
            message="path_pair_runtime_refreshed",
            details={
                "path_pair_count": len(paths.path_pairs),
                "staging_path_count": len(paths.staging_paths),
            },
            event_type="state_transition",
            corr_id="path_pair_runtime",
        )

    def __teardown_path_pair_runtime_scanners(self, runtime: PathPairRuntime) -> None:
        self.__teardown_process("refresh active scanner", runtime.active_process)
        self.__teardown_process("refresh local scanner", runtime.local_process)
        self.__teardown_process("refresh remote scanner", runtime.remote_process)

    def __sync_persist_to_model_builder_if_ready(self) -> None:
        """Refresh marker/timestamp overlays after runtime pair identity changes."""
        updater = getattr(self, "_Controller__updater", None)
        if updater is not None:
            updater.sync_persist_to_all_builders()

    def _path_pair_refresh_display_owners(self) -> dict[str, tuple[int, str]]:
        """Return only previously published owners while their refreshed poll is pending."""
        handoff = getattr(self, "_Controller__path_pair_progress_handoff", None)
        if handoff is None:
            return {}
        lifecycle_epochs = getattr(self, "_Controller__transfer_lifecycle_epochs", {})
        candidates = handoff.current_owners(
            self.__model, self.__last_lftp_statuses, self.__progress_publication_epoch,
            time.monotonic_ns(), lambda file_id: lifecycle_epochs.get(file_id, 0),
        )
        owners = {}
        for file_id, identity in candidates.items():
            file = self.__model.get_file(file_id)
            if not self.__is_explicitly_stopped(file.full_path, file.path_pair_id) and \
                    not self.__has_pending_completion_transaction(file_id):
                owners[file_id] = identity
        if not owners:
            self.__path_pair_progress_handoff = None
        return owners

    def __apply_path_pair_refresh(self):
        with self.__model_lock:
            previous_epoch = getattr(self, "_Controller__progress_publication_epoch", 0)
            evidence = getattr(self, "_Controller__positive_status_rows", None)
            self.__path_pair_progress_handoff = None
            self.__progress_publication_epoch = previous_epoch + 1
            self.__retire_lftp_status_future_locked()
        previous = None
        try:
            previous = self.__replace_path_pair_runtime()
        finally:
            # Until activation settles readers still see the prior Model generation.
            # Compare the paths actually installed before carrying any published owner.
            with self.__model_lock:
                if isinstance(previous, PathPairRuntime) and isinstance(evidence, _PositiveStatusRows) and \
                        evidence.publication_epoch == previous_epoch and evidence.statuses is self.__last_lftp_statuses:
                    self.__path_pair_progress_handoff = PathPairProgressHandoff.capture(
                        evidence, evidence.accepted_ns + self.__lftp_status_cache_max_age_seconds * 1_000_000_000,
                        self.__model, previous.paths, self.__capture_path_pair_runtime().paths,
                    )
                owners = self._path_pair_refresh_display_owners()
                if owners:
                    self.__model.clear_active_progress_overlays_except(owners.keys())
                else:
                    self.__model.clear_active_progress_overlays()

    def __replace_path_pair_runtime(self) -> PathPairRuntime | None:
        if not self.__cancel_and_settle_collision_claim_for_refresh():
            raise ControllerError("Path-pair refresh deferred until collision comparison claim is restored")
        self.__retire_deferred_queues_for_refresh()
        self.__collision_compare_epoch = getattr(self, "_Controller__collision_compare_epoch", 0) + 1
        # A path-pair refresh starts a new scan generation. Any prior scan
        # health evidence belongs to the old roots and must not authorize
        # marker pruning before both refreshed scanners report healthy.
        self._Controller__last_remote_reconciliation_healthy = False
        self._Controller__last_local_reconciliation_healthy = False
        self.__reconciled_local_path_pair_ids = set()
        self.__reconciled_remote_path_pair_ids = set()
        self.__current_process_final_publication_file_ids = set()
        self.__active_scan_lftp_roots_awaiting = set()
        self.__active_scan_lftp_roots_seen = set()
        self.__begin_local_inventory_runtime_generation(self.__path_pairs_by_id)
        with self.__work_state_lock:
            active_files = list(
                getattr(self, "_Controller__active_downloading_file_names", []) +
                getattr(self, "_Controller__active_extracting_file_names", []) +
                list(getattr(self, "_Controller__pending_completion_file_names", []))
            )
        # The replacement scanner starts with a new root set; readiness from
        # the previous process must not authorize STOP before it reports a
        # fresh checkpoint for the active transfer.
        self.__active_scan_force_file_ids = set(
            getattr(self, "_Controller__active_scan_force_file_ids", set())
        )
        self.__active_scan_ready_file_ids = set(
            getattr(self, "_Controller__active_scan_ready_file_ids", set())
        )
        self.__active_scan_force_file_ids.clear()
        self.__active_scan_ready_file_ids.clear()
        self.__next_active_scan_force_at = None
        try:
            previous_runtime = self.__refresh_path_pair_runtime_state(active_files=active_files)
        except _PathPairRuntimeRestoreError:
            self.logger.exception("Path pair runtime restoration failed")
            return None
        except Exception as exc:
            self.logger.exception("Path pair runtime activation failed")
            self.__record_path_pair_runtime_error("Path pair runtime activation failed: {}".format(exc))
            return None
        self.__clear_path_pair_runtime_error()
        return previous_runtime

    def start(self):
        """
        Start the controller
        Must be called after ctor and before process()
        :return:
        """
        startup_validation_error = getattr(self, "_Controller__startup_validation_error", None)
        if startup_validation_error is not None:
            raise ControllerError(startup_validation_error)
        self.logger.debug("Starting controller")
        # A restarted controller must not reuse scan authority from an earlier
        # process generation.
        self.__accepted_child_resumes = {}
        self.__reconciled_local_path_pair_ids = set()
        self.__reconciled_remote_path_pair_ids = set()
        self.__current_process_final_publication_file_ids = set()
        self.__active_scan_lftp_roots_awaiting = set()
        self.__active_scan_lftp_roots_seen = set()
        self.__begin_local_inventory_runtime_generation(self.__path_pairs_by_id)
        self.__preflight_runtime_storage_roots(
            list(self.__path_pairs_by_id.values()),
            self.__path_pair_staging_paths,
        )
        # Keep partial startup failure separate so exit() can clean up already
        # started workers without making process() look fully live.
        self.__startup_failed = False
        try:
            self.__capture_path_pair_runtime().start()
            self.__mp_logger.start()
        except Exception:
            self.__startup_failed = True
            raise
        self.__started = True
        lock_monitor = getattr(self, "_Controller__lock_monitor", None)
        if lock_monitor is not None:
            lock_monitor.start()
        # Startup configuration is intentionally synchronous. From here on,
        # every LFTP PTY interaction is serialized by this sole owner.
        if self.__uses_async_lftp_owner():
            self.__lftp_owner.start()
        self.__record_breadcrumb(
            stage="controller",
            message="start",
            details={
                "path_pair_count": len(self.__path_pairs_by_id),
                "staging_path_count": len(self.__path_pair_staging_paths),
            },
            event_type="state_transition",
            corr_id="controller",
        )

    def process(self):
        diagnostics = getattr(self.__context, "performance_diagnostics", None)
        lineage_correlation = getattr(self, "_Controller__lftp_status_poll_correlation", None)
        lineage_started_ns = time.monotonic_ns()
        try:
            started_at = diagnostics.begin_duration(DURATION_CONTROLLER_PROCESS) if diagnostics is not None else None
        except Exception:
            started_at = None
        try:
            native_publications: list[Callable[[], None]] = []
            persist_wait_started = time.monotonic()
            with self.__persist.state_transaction():
                persist_wait_ms = int((time.monotonic() - persist_wait_started) * 1000)
                if persist_wait_ms >= 100:
                    self.__record_breadcrumb(
                        stage="persist_transaction",
                        message="persist_transaction_lock_acquired",
                        details={"wait_ms": persist_wait_ms},
                        event_type="diagnostic",
                        corr_id="controller-persist",
                    )
                self.__process_persist_transaction(native_publications)
            for submit in native_publications:
                submit()
        finally:
            trace = getattr(self.__context, "breadcrumb_trace", None)
            recorder = getattr(trace, "record_progress_lineage", None)
            enabled = getattr(trace, "is_effectively_enabled", None)
            if callable(recorder) and callable(enabled) and enabled("model.progress", "debug") and \
                    isinstance(lineage_correlation, str) and lineage_correlation.startswith("lftp-poll:") and \
                    len(lineage_correlation) == len("lftp-poll:") + 16 and \
                    all(character in "0123456789abcdef" for character in lineage_correlation[len("lftp-poll:"):]):
                elapsed_ms = max(0, (time.monotonic_ns() - lineage_started_ns) // 1_000_000)
                bucket = "0-4" if elapsed_ms <= 4 else "5-19" if elapsed_ms <= 19 else \
                    "20-99" if elapsed_ms <= 99 else "100-499" if elapsed_ms <= 499 else \
                    "500-1999" if elapsed_ms <= 1999 else "2000+"
                try:
                    recorder(lineage_correlation, "updater_decision", {"controller_cycle_duration_bucket": bucket})
                except Exception:
                    pass
            if diagnostics is not None:
                try:
                    diagnostics.finish_duration(DURATION_CONTROLLER_PROCESS, started_at)
                except Exception:
                    pass

    def __process_persist_transaction(self, native_publications: list[Callable[[], None]]):
        """
        Advance the controller state
        This method should return relatively quickly as the heavy lifting is done by concurrent tasks
        :return:
        """
        diagnostics = getattr(self.__context, "performance_diagnostics", None)
        stage_timer = _ControllerProcessStageTimer(diagnostics)
        try:
            stage_timer.switch(DURATION_CONTROLLER_PROPAGATE_EXCEPTIONS)
            startup_validation_error = getattr(self, "_Controller__startup_validation_error", None)
            if startup_validation_error is not None:
                raise ControllerError(startup_validation_error)
            if getattr(self, "_Controller__startup_failed", False):
                raise ControllerError("Cannot process, controller startup failed")
            if not self.__started:
                raise ControllerError("Cannot process, controller is not started")
            self.__propagate_exceptions()
            self.__drain_lftp_operations()
            stage_timer.switch(DURATION_CONTROLLER_CLEANUP_COMMANDS)
            self.__cleanup_commands()
            stage_timer.switch(DURATION_CONTROLLER_PROCESS_COMMANDS)
            self.__process_commands()
            stage_timer.switch(DURATION_CONTROLLER_CONFIGURATION)
            refresh_generation = self.__consume_path_pair_refresh_request()
            if refresh_generation is not None:
                try:
                    self.__apply_path_pair_refresh()
                except Exception:
                    self.logger.exception("Ignoring path pair refresh failure")
                finally:
                    self.__mark_path_pair_refresh_completed(refresh_generation)
            lftp_reconfigure_requested = self.__consume_lftp_reconfigure_request()
            if lftp_reconfigure_requested:
                if self.__uses_async_lftp_owner():
                    def reconfigure_lftp() -> object:
                        # Publish the derived exclusion state only after all
                        # PTY-backed settings have been accepted.  A failure
                        # therefore leaves both runtime and controller state
                        # on the previous configuration until the request is
                        # retried.
                        self.__configure_lftp(runtime_reconfigure=True)
                        self.__exclude_patterns = Controller.__get_exclude_patterns(self.__context)
                        return None

                    if not self.__submit_lftp_operation("reconfigure", reconfigure_lftp):
                        self.__restore_lftp_reconfigure_request()
                else:
                    try:
                        self.__configure_lftp(runtime_reconfigure=True)
                        self.__exclude_patterns = Controller.__get_exclude_patterns(self.__context)
                    except Exception:
                        self.__restore_lftp_reconfigure_request()
                        self.logger.exception("Ignoring lftp reconfigure failure")
            stage_timer.switch(DURATION_MODEL_UPDATE)
            self.__sync_private_move_copies()
            self.__recover_native_child_renames(native_publications)
            self.__project_automatic_copy_recoveries(native_publications)
            trace = getattr(self.__context, "breadcrumb_trace", None)
            diagnostic_roots = (self.__incoming_recovery_downloading_roots()
                                if _breadcrumb_effectively_enabled(trace, QUEUE_LIFECYCLE_CATEGORY, "info")
                                else [])
            self.__updater.update()
            self.__retire_verified_final_folder_resumes()
            if diagnostic_roots:
                self.__record_incoming_recovery_root_defaults(diagnostic_roots)
            stage_timer.switch(DURATION_CONTROLLER_AUXILIARY_REAP)
            self.__reap_idle_auxiliary_workers()
            stage_timer.switch(DURATION_CONTROLLER_DIAGNOSTICS)
            self.__log_memory_usage()
        finally:
            stage_timer.finish()

    def __best_effort_teardown(self, label: str, teardown: Callable[[], object]):
        try:
            teardown()
        except Exception:
            self.logger.exception(
                "Ignoring controller teardown failure during %s; continuing shutdown",
                label
            )

    __JOIN_TIMEOUT_IN_SECS = 2

    def __bounded_join(self, label: str, process: AppProcess) -> bool:
        self.__best_effort_teardown(label, lambda: process.join(self.__JOIN_TIMEOUT_IN_SECS))
        try:
            still_alive = process.is_alive()
        except (AssertionError, ValueError):
            still_alive = False
        if still_alive:
            self.logger.warning(
                "Worker %s did not exit within %ss; continuing teardown",
                getattr(process, "name", "?"),
                self.__JOIN_TIMEOUT_IN_SECS,
            )
        return not still_alive

    def __teardown_process(self,
                           label: str,
                           process: AppProcess | None,
                           *,
                            terminate: bool = True,
                            close_queues: bool = True) -> bool:
        if process is None:
            return True
        if process.pid is None:
            # start() never succeeded; there is no child to terminate or join,
            # but parent-owned queues still need deterministic cleanup.
            if close_queues:
                self.__best_effort_teardown("{} close_queues".format(label), process.close_queues)
            return True
        if terminate:
            self.__best_effort_teardown("{} terminate".format(label), process.terminate)
        process_stopped = self.__bounded_join("{} join".format(label), process)
        if process_stopped and close_queues:
            self.__best_effort_teardown("{} close_queues".format(label), process.close_queues)
        return process_stopped

    def exit(self):
        self.logger.debug("Exiting controller")
        if self.__started or getattr(self, "_Controller__startup_failed", False):
            self.__command_processes.begin_close(self.__command_state_lock(), self.__clear_cancelled_delete_stop)
        with self.__work_state_lock:
            self.__native_children.stop_admitting()
            self.__settled_copies.close()
            updater = getattr(self, "_Controller__updater", None)
            if isinstance(updater, ModelUpdater):
                updater.startup_stage_reads.close()
        self.__close_folder_queue_writes()
        lock_monitor = getattr(self, "_Controller__lock_monitor", None)
        if lock_monitor is not None:
            lock_monitor.stop()
        if self.__copy_ownership is not None:
            self.__copy_ownership.close()
        self.__native_children.close()
        retry_commands = self.__retry_moves.close(self.__manual_retry_moves())
        with self.__model_lock:
            # The web job can still serve the last published progress while Controller exits.
            self.__progress_publication_epoch = getattr(self, "_Controller__progress_publication_epoch", 0) + 1
            self.__retire_lftp_status_future_locked()
        with self.__work_state_lock:
            for _, attempt in self.__native_children.snapshot():
                if (command := attempt.take_directory_command()) is not None:
                    retry_commands.append(command)
            preparation = getattr(self, "_Controller__collision_preparation", None)
            if preparation is not None and isinstance(preparation.intent, _RetryFirstClaim):
                preparation.cancelled.set()
                if preparation.intent.command is not None:
                    retry_commands.append(preparation.intent.command)
                    preparation.intent.command = None
            settlement = getattr(self, "_Controller__collision_settlement", None)
            if settlement is not None and isinstance(settlement.scope, RetryCollisionSettlement):
                settlement.cancelled.set()
                scope = settlement.scope
                self._release_move_attempt(scope.retired.authority.target.file_id, scope.retired.authority)
                if (command := scope.take_command()) is not None:
                    retry_commands.append(command)
            with self.__command_queue.mutex:
                for command in tuple(self.__command_queue.queue):
                    receipt = command.retry_collision_result
                    if receipt is not None:
                        self.__command_queue.queue.remove(command)
                        command.retry_collision_result = None
                        retry_commands.append(command)
                        if isinstance(receipt, RetiredRetryCollision):
                            self._release_move_attempt(receipt.authority.target.file_id, receipt.authority)
            starting = self.__auxiliary_starts.take_all(self.__pending_command_dispatch_file_ids)
        for command in retry_commands:
            for callback in command.callbacks:
                self.__best_effort_teardown(
                    "Retry Move callback",
                    lambda: callback.on_failure("Move retry outcome unavailable during shutdown", 503),
                )
        for command in starting:
            for callback in command.callbacks:
                self.__best_effort_teardown(
                    "auxiliary start callback", lambda: callback.on_failure(self.__auxiliary_unavailable(command), 503),
                )
        self.__shutdown_collision_compare_worker()
        if self.__started or getattr(self, "_Controller__startup_failed", False):
            try:
                self.__lftp_owner.begin_closing()
                for intent in tuple(self.__deferred_queue_intents.values()):
                    if intent.stop_settlement is not None:
                        self.__notify_stop_callbacks(
                            intent.stop_settlement.take_callbacks() or [], False,
                            "Stop outcome unavailable during shutdown", 503,
                        )
                for operation in self.__lftp_owner.operations():
                    if getattr(operation, "stop", None) is not None:
                        self.__settle_stop_callbacks(operation, False, "Stop outcome unavailable during shutdown", 503)
                    dispatch = getattr(operation, "pending_dispatch", None)
                    if operation.action == "queue" and isinstance(dispatch, PendingQueueDispatch) and \
                            (guarded := dispatch.take_guard()) is not None:
                        self.__notify_queue_failure_callbacks(guarded.command, "transfer backend is shutting down", 503)
                forced = getattr(self.__lftp, "force_close", None)
                self.__lftp_owner.shutdown(
                    self.__lftp.exit, partial(self.__best_effort_teardown, "lftp forced close", forced)
                    if callable(forced) else None, self.__JOIN_TIMEOUT_IN_SECS, self.logger,
                )
            except LftpError as exc:
                self.logger.warning("Ignoring lftp teardown failure: {}".format(exc))
            except Exception:
                self.logger.exception("Ignoring lftp teardown failure; continuing shutdown")
            finally:
                self.__cancel_local_delete_proofs()
                self.__command_processes.close(self.__teardown_process, self.__command_state_lock())
                active_scan_process_stopped = self.__teardown_process("active scan process", self.__active_scan_process)
                self.__teardown_process("local scan process", self.__local_scan_process)
                self.__teardown_process("remote scan process", self.__remote_scan_process)
                self.__extract_worker.close()
                self.__validate_worker.close()
                if active_scan_process_stopped:
                    self.__best_effort_teardown("active scanner close", self.__active_scanner.close)
                retirement = getattr(self, "_Controller__retired_path_pair_scanners", None)
                if retirement is not None:
                    retirement.close(self.__JOIN_TIMEOUT_IN_SECS * 3)
                self.__best_effort_teardown("mp logger stop", self.__mp_logger.stop)
                self.__started = False
                self.__startup_failed = False
                self.logger.info("Exited controller")

    def get_model_files(self) -> List[ModelFile]:
        """
        Returns a copy of all the model files
        :return:
        """
        with self.__model_lock:
            model_files = self.__get_model_files()
        return model_files

    def get_model_file_command_identities(self) -> tuple[ModelFileCommandIdentity, ...]:
        """Return immutable rendered identities needed to resolve commands.

        Unlike :meth:`get_model_files`, this API never copies a ``ModelFile``
        tree.  The tuple is replaced only after an authoritative model
        publication, so each HTTP read sees one coherent snapshot without
        retaining model references.
        """
        return getattr(self, "_Controller__model_file_command_identities", ())

    def _prepare_owner_command_additions(self, additions: Model, live: Model):
        """Splice changed roots into the current immutable command order."""
        if getattr(self, "_Controller__model_file_command_identity_generation", None) != live.structure_generation:
            return None
        inserted = additions.rendered_command_identities(limit=64)
        if not inserted:
            return None
        previous = self.get_model_file_command_identities()

        def root_id(identity):
            file_id, _, pair_id = identity
            if pair_id is None:
                raise ModelPageCursorError("Detached commands require a path-pair identity")
            path = scoped_file_path(pair_id, file_id)
            return ModelFile.build_file_id(path.split(os.sep, 1)[0], pair_id)

        # The ordinary snapshot visits canonical roots in descending order,
        # keeping all descendants of one root consecutive. Binary searches
        # find insertion points without revisiting unaffected model trees.
        try:
            branches = {}
            for identity in inserted:
                branches.setdefault(root_id(identity), []).append(identity)
            at = {}
            for root, branch in branches.items():
                low, high = 0, len(previous)
                while low < high:
                    position = (low + high) // 2
                    current = root_id(previous[position])
                    if current == root:
                        return None
                    if current > root:
                        low = position + 1
                    else:
                        high = position
                at.setdefault(low, []).extend(branch)
        except ModelPageCursorError:
            return None
        merged = []
        applied = 0
        for index, branch in sorted(at.items()):
            merged.extend(previous[applied:index])
            merged.extend(branch)
            applied = index
        merged.extend(previous[applied:])
        return tuple(merged)

    def _install_owner_model_file_command_identities_locked(self, identities) -> None:
        """Install an owner-prevalidated command snapshot before notifications."""
        self.__model_file_command_identities = identities
        self.__model_file_command_identity_generation = self.__model.structure_generation

    def _refresh_model_file_command_identities_locked(self) -> None:
        """Publish all rendered command identities while the model lock is held."""
        identities = self.__model.rendered_command_identities()
        assert identities is not None
        Controller._install_owner_model_file_command_identities_locked(self, identities)

    def __find_command_model_file(self, file_id: str) -> ModelFile | None:
        """Resolve a root directly, or an exact rendered descendant for commands."""
        try:
            return self.__model.get_file(file_id)
        except ModelError:
            pass
        if isinstance(file_id, str) and file_id.startswith("[") and isinstance(self.__model, Model) and getattr(
                self, "_Controller__model_file_command_identity_generation", None) == self.__model.structure_generation:
            try:
                scope, path = json.loads(file_id)
                if isinstance(scope, str) and scope and isinstance(path, str) and os.sep in path:
                    candidates = (key for key, _, _ in self.get_model_file_command_identities() if key == file_id)
                    if next(candidates, None) is not None and next(candidates, None) is None:
                        return resolve_scoped_model_file(self.__model, scope, file_id)
            except (TypeError, ValueError, RecursionError, ModelPageCursorError):
                pass
        # Older unscoped or unusual rendered shapes still use their historic order.
        frontier = list(self.__model.iter_files_by_id())
        while frontier:
            file = frontier.pop()
            if file.file_id == file_id:
                return file
            frontier.extend(file.get_children())
        return None

    def _get_model_root_references(self) -> List[ModelFile]:
        """Shallow, controller-internal root snapshot for same-process consumers.

        Callers must treat returned files as read-only.  Public model APIs
        continue to return deep copies for isolation across their boundary.
        """
        with self.__model_lock:
            return list(self.__model.iter_files_by_id())

    @staticmethod
    def _model_scope_id(path_pair_id: Optional[str]) -> str:
        return path_pair_id if path_pair_id is not None else MODEL_LEGACY_SCOPE_ID

    _model_file_page_record = staticmethod(model_page_record)
    _model_record_visible_state = staticmethod(model_record_visible_state)

    def _model_file_page_record_with_overlay(
            self, file: ModelFile, file_id: Optional[str] = None,
    ) -> dict[str, object]:
        return model_page_record(file, file_id, model=self.__model)

    def _model_file_progress_presentation(
            self, file: ModelFile, file_id: Optional[str] = None,
    ) -> ModelProgressPresentation:
        return model_file_progress_presentation(self.__model, file, file_id)

    def __get_model_page_locked(
        self, scope_id: str, limit: int, cursor_file_id: str | None,
        cursor_sort_key: tuple[object, ...] | None, parent_file_id: str | None,
    ) -> dict[str, object]:
        page = query_model_page(self.__model, scope_id, limit, cursor_file_id, cursor_sort_key, parent_file_id)
        breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
        if _breadcrumb_effectively_enabled(breadcrumb_trace, "model_stream", "debug"):
            # Capture only the standing aggregate authority projection while
            # this page still shares the controller model-lock snapshot.  It
            # remains an internal breadcrumb handoff and is never transported.
            page[_SCAN_AUTHORITY_STREAM_PROJECTION_KEY] = \
                _bounded_scan_authority_stream_projection(
                    getattr(self, "_Controller__scan_authority_snapshot", {}),
                )
        return page

    def get_model_page(
        self,
        scope_id: str,
        limit: int,
        cursor_file_id: Optional[str] = None,
        cursor_version: Optional[int] = None,
        cursor_sort_key: Optional[tuple[object, ...]] = None,
        parent_file_id: Optional[str] = None, sort_mode: int = 1, status_filter: Optional[str] = None,
        name_filter: Optional[str] = None, *, lock_timeout: Optional[float] = None,
    ) -> dict[str, object]:
        traced = _model_page_snapshot_trace_enabled(self)
        wait_started_ns = _model_page_snapshot_time() if traced else None
        acquired_ns = finished_ns = None
        page = None
        error_class = None
        lock = self.__model_lock
        try:
            acquired = lock.acquire() if lock_timeout is None else lock.acquire(timeout=lock_timeout)
            if not acquired:
                error_class = "unknown"
                if traced and lock_timeout is None:
                    raise RuntimeError("model lock acquisition failed")
                raise ModelPageBusyError("model lock acquisition timed out")
            snapshot_failed = False
            try:
                if traced:
                    acquired_ns = _model_page_snapshot_time()
                page = self.__get_model_page_locked(
                    scope_id, limit, cursor_file_id, cursor_sort_key, parent_file_id,
                )
                return page
            except BaseException:
                snapshot_failed = True
                raise
            finally:
                try:
                    if traced:
                        finished_ns = _model_page_snapshot_time()
                finally:
                    try:
                        lock.release()
                    except Exception:
                        if not snapshot_failed:
                            raise
        except BaseException as error:
            if traced and error_class is None:
                error_class = _model_page_snapshot_error_class(error)
            raise
        finally:
            if traced:
                _record_model_page_snapshot(self, scope_id, page, wait_started_ns, acquired_ns, finished_ns, error_class)

    def get_model_page_and_add_listener(
        self,
        listener: IModelListener,
        scope_id: str,
        limit: int,
        cursor_file_id: Optional[str] = None,
        cursor_version: Optional[int] = None,
        cursor_sort_key: Optional[tuple[object, ...]] = None,
        parent_file_id: Optional[str] = None, sort_mode: int = 1, status_filter: Optional[str] = None,
        name_filter: Optional[str] = None,
    ) -> dict[str, object]:
        """Atomically register a scoped listener and return its initial page."""
        diagnostics = getattr(self.__context, "performance_diagnostics", None)
        if diagnostics is not None:
            diagnostics.increment("model_scoped_snapshot_registrations")
        with self.__model_lock:
            page = self.__get_model_page_locked(
                scope_id, limit, cursor_file_id, cursor_sort_key, parent_file_id,
            )
            self.__model.add_listener(listener)
            return page

    def get_model_root_updates(self, scope_id: str, file_ids: Iterable[str]) -> dict[str, object]:
        """Map primitive changed identities to bounded shallow root patches.

        Listener queues deliberately retain no ModelFile references.  A child
        identity maps to its root at emission time so dashboard rows can patch
        without rescanning the selected scope.
        """
        try:
            selected = _private_terminal_target()
        except Exception:
            selected = None
        root_ids = prepare_model_root_updates(scope_id, file_ids)
        with self.__model_lock:
            result, diagnostic_source = query_model_root_updates(
                self.__model, scope_id, root_ids, selected[0] if selected is not None else None,
            )
        if diagnostic_source is not None and selected is not None:
            try:
                projection_ref = secrets.token_hex(12)
                result["_private_projection_ref"] = projection_ref
                _private_terminal_emit(self, selected[0], "scoped_projection", {
                    "source": diagnostic_source, "projection_ref": projection_ref,
                    "scope_version": result["model_version"],
                    "global_version": result["_global_model_version"],
                })
            except Exception:
                pass
        return result

    def get_model_scope_version_snapshot(self, scope_id: str) -> dict[str, int]:
        """Capture scoped and global versions atomically for an SSE reset."""
        with self.__model_lock:
            return {
                "model_version": self.__model.scope_version(model_scope_pair_id(scope_id)),
                "_global_model_version": self.__model.version,
            }

    def _publish_scan_authority_snapshot(self, snapshot: dict[str, object]) -> dict[str, object]:
        """Atomically publish the diagnostic scan-authority identity.

        The updater calls this after source adoption and the unknown overlay
        have settled.  Keeping the identity and model version assignment under
        the model lock makes a summary read either the prior authority
        snapshot or this complete publication, never a mixed projection.
        """
        with self.__model_lock:
            published = stamp_scan_authority_snapshot(
                snapshot, getattr(self, "_Controller__scan_authority_publication_id", 0),
                getattr(self, "_Controller__scan_authority_snapshot", {}),
                getattr(self.__model, "version", None), retain_model_version=True,
            )
            self.__scan_authority_publication_id = cast(int, published["publication_id"])
            self.__scan_authority_snapshot = published
            return dict(published)

    def _record_authority_handoff_publication(
            self, snapshot: object,
            covered_path_pair_ids: object = None,
    ) -> None:
        """Link one final model publication to retained Queue authority intent."""
        if not isinstance(snapshot, dict) or snapshot.get("final") is not True:
            return
        if not _authority_handoff_trace_enabled(self):
            return
        if not isinstance(covered_path_pair_ids, (set, frozenset)):
            return
        deferred_intents = getattr(self, "_Controller__deferred_queue_intents", None)
        deferred_values = deferred_intents.values() if isinstance(deferred_intents, dict) else ()
        for index, intent in enumerate(deferred_values):
            if index >= _AUTHORITY_HANDOFF_MAX_INTENTS:
                break
            if not isinstance(intent, DeferredQueueIntent) or \
                    type(intent.phase) is not str or intent.phase not in ("initial_rescan", "rescan") or \
                    intent.path_pair_id not in covered_path_pair_ids:
                continue
            self._record_authority_handoff_breadcrumb(
                intent.file_id,
                event="publication",
                side="both",
                outcome="published",
                covered=True,
            )

    def __capture_model_summary(
            self, max_age_seconds: float,
    ) -> tuple[Model, int, ModelSummary, ModelSummaryInputs | ModelSummarySnapshot]:
        now = time.monotonic()
        model = self.__model
        builder = getattr(self, "_Controller__model_builder", None)
        inventory_snapshot = getattr(builder, "local_library_inventory_snapshot", None)
        revision, inventory = inventory_snapshot() if callable(inventory_snapshot) else (0, {})
        unknown_snapshot = getattr(builder, "unknown_local_path_pair_ids_snapshot", None)
        summary = getattr(self, "_Controller__model_summary", None)
        if summary is None:
            summary = self.__model_summary = ModelSummary(MODEL_LEGACY_SCOPE_ID)

        def roots() -> Iterator[ModelSummaryRoot]:
            for file_id, file in model.iter_file_items():
                published = model.published_file(file_id)
                counters = published if published is not None else file
                startup_queued = published is not None and startup_folder_is_published_queued(
                    model, file, published, file_id,
                )
                yield ModelSummaryRoot(
                    file.path_pair_id, file.path_pair_name, file.state, file.is_dir,
                    file.final_move_active, file.final_move_pending, file.final_move_succeeded,
                    file.complete_local_coverage, file.explicitly_stopped, file.local_present,
                    file.remote_has_transferable_content, file.display_size_total, file.display_transferred_size,
                    file.remote_size, file.transferred_size, file.download_progress, file.current_child_active,
                    file.local_size, startup_queued, counters.transferred_size, counters.downloading_speed, counters.eta,
                )

        captured = summary.capture(
            model_version=model.version, now=now, max_age_seconds=max_age_seconds,
            inventory_revision=revision, inventory=inventory,
            configured_pairs=getattr(self, "_Controller__path_pairs_by_id", {}),
            reconciled_local=self.__reconciled_local_path_pair_ids,
            reconciled_remote=self.__reconciled_remote_path_pair_ids,
            unknown_local=unknown_snapshot() if callable(unknown_snapshot) else (),
            scan_authority=getattr(self, "_Controller__scan_authority_snapshot", {}),
            roots=roots,
        )
        return model, model.structure_generation, summary, captured

    def __render_model_summary(
            self, captured: tuple[Model, int, ModelSummary, ModelSummaryInputs | ModelSummarySnapshot],
    ) -> dict[str, object]:
        model, generation, owner, inputs = captured
        if isinstance(inputs, ModelSummarySnapshot):
            return inputs.payload()
        snapshot = owner.aggregate(inputs)
        # A newer model transaction need not wait for this read, and a
        # completed read need not wait to cache an already captured result.
        lock = self.__model_lock
        if lock.acquire(blocking=False):
            try:
                if self.__model is model and model.version == snapshot.model_version and \
                        model.structure_generation == generation:
                    owner.remember(inputs, snapshot)
            finally:
                lock.release()
        return snapshot.payload()

    def get_model_summary(
            self, max_age_seconds: float = 0.0, *, lock_timeout: float | None = None,
    ) -> dict[str, object]:
        """Return compact root-only counts from one model snapshot."""
        lock = self.__model_lock
        acquired = lock.acquire() if lock_timeout is None else lock.acquire(timeout=lock_timeout)
        if not acquired:
            raise ModelPageBusyError("model summary lock acquisition timed out")
        try:
            captured = Controller.__capture_model_summary(self, max_age_seconds)
        finally:
            lock.release()
        return Controller.__render_model_summary(self, captured)

    def notify_model_summary_changed(self) -> None:
        """Publish a bounded summary-only state change without altering roots."""
        with self.__model_lock:
            self.__model.notify_summary_changed()

    def get_model_summary_and_add_listener(self, listener: IModelListener) -> dict[str, object]:
        """Atomically subscribe a compact-summary stream after its snapshot."""
        diagnostics = getattr(self.__context, "performance_diagnostics", None)
        if diagnostics is not None:
            diagnostics.increment("model_summary_snapshot_registrations")
        with self.__model_lock:
            captured = Controller.__capture_model_summary(self, 0.0)
            model = captured[0]
            model.add_listener(listener)
        try:
            return Controller.__render_model_summary(self, captured)
        except BaseException:
            with self.__model_lock:
                model.remove_listener(listener)
            raise

    def is_scoped_model_stream_breadcrumb_enabled(self) -> bool:
        """Return the fail-closed gate for opt-in scoped-stream timing."""
        breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
        return _breadcrumb_effectively_enabled(breadcrumb_trace, "model_stream", "debug")

    def record_scoped_model_stream_breadcrumb(
            self, phase: str, scope_id: object, page: object = None,
            details: Optional[dict[str, object]] = None,
    ) -> None:
        """Record bounded, identity-free scoped-stream handshake/timing evidence.

        Timing records intentionally carry only an opaque scope correlation,
        the collector's UTC timestamp, bounded model versions, and monotonic
        duration buckets.  Browser joins therefore remain temporal and
        scope/version based, with ambiguity unresolved; no browser/session
        identity is accepted here.
        """
        breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
        if not _breadcrumb_effectively_enabled(breadcrumb_trace, "model_stream", "debug"):
            return
        if phase not in {"atomic_registered", "initial_page_emitted"} and \
                phase not in _SCOPED_MODEL_STREAM_TIMING_PHASES:
            return
        if phase in {"atomic_registered", "initial_page_emitted"} and not isinstance(page, dict):
            return
        if not isinstance(page, dict):
            page = {}
        records = page.get("records")
        record_count = len(records) if isinstance(records, list) else 0
        version = page.get("model_version")
        authority = _bounded_scan_authority_stream_projection(
            page.get(_SCAN_AUTHORITY_STREAM_PROJECTION_KEY),
        )
        try:
            if phase in {"atomic_registered", "initial_page_emitted"}:
                details = {
                    "phase": phase,
                    "scope_kind": "legacy" if scope_id == MODEL_LEGACY_SCOPE_ID else "scoped",
                    "record_count_bucket": "0" if record_count < 1 else "1" if record_count == 1 else "2-4" if record_count <= 4 else "5+",
                    "model_version": version if type(version) is int and version >= 0 else None,
                    "next_page": type(page.get("next_cursor")) is str,
                    # Preserve the scoped-page version separately from the
                    # aggregate scan publication, without retaining scope or
                    # record identities.
                    "stream_linkage": "linked" if type(version) is int and version >= 0 else "unlinked",
                    "scan_publication_id": authority["publication_id"],
                    "scan_global_version": authority["model_version"],
                    "scan_local_generation": authority["local_scan_generation"],
                    "scan_remote_generation": authority["remote_scan_generation"],
                    "scan_outcome": authority["outcome"],
                    "scan_reason": authority["reason"],
                }
            else:
                supplied = details if isinstance(details, dict) else {}
                supplied_outcome = supplied.get("outcome")
                outcome = supplied_outcome if (
                    type(supplied_outcome) is str and
                    supplied_outcome in _SCOPED_MODEL_STREAM_TIMING_OUTCOMES
                ) else "unknown"
                supplied_duration = supplied.get("duration_ms")
                duration_ms = (
                    min(_SCOPED_MODEL_STREAM_TIMING_DURATION_MAX_MS, supplied_duration)
                    if type(supplied_duration) is int and supplied_duration >= 0
                    else None
                )
                details = {
                    "phase": phase,
                    "outcome": outcome,
                    "duration_ms": duration_ms,
                    "duration_bucket": _scoped_model_stream_duration_bucket(duration_ms),
                    "scope_kind": "legacy" if scope_id == MODEL_LEGACY_SCOPE_ID else "scoped",
                    "record_count_bucket": "0" if record_count < 1 else "1" if record_count == 1 else "2-4" if record_count <= 4 else "5+",
                    "model_version": version if type(version) is int and 0 <= version <= _SCOPED_MODEL_STREAM_TIMING_DURATION_MAX_MS else None,
                    "scope_version": version if type(version) is int and 0 <= version <= _SCOPED_MODEL_STREAM_TIMING_DURATION_MAX_MS else None,
                    "next_page": type(page.get("next_cursor")) is str,
                    "browser_correlation": _SCOPED_MODEL_STREAM_TIMING_CORRELATION,
                    "correlation_ambiguity": "unresolved",
                    "timestamp_basis": "collector_utc",
                }
                if phase == "initial_sse_preparation":
                    details["delivery_semantic"] = "prepared_before_yield_not_sent"
            breadcrumb_trace.record(
                "model_stream", "scoped_stream_{}".format(phase), details,
                stage="scoped_model_stream", event_type="diagnostic",
                corr_id=opaque_trace_correlation(scope_id), trace_scope="flow",
                category="model_stream", level="debug",
            )
        except Exception:
            self.logger.debug("Ignoring scoped model stream breadcrumb failure", exc_info=True)

    def is_file_stopped(self, filename: str) -> bool:
        return filename in self.__persist.stopped_file_names

    def is_owned_incomplete_transfer(self, file: ModelFile) -> bool:
        """Return whether a partial directory belongs to a finished transfer.

        A pending completion identity is controller-owned evidence that an
        earlier LFTP lifecycle reached its end without publishing a complete
        local tree.  It is deliberately narrower than local presence: files,
        arbitrary partial directories, active transfers, and explicitly
        stopped subjects remain ineligible for automatic reconciliation.
        """
        if not isinstance(file, ModelFile) or not file.is_dir or \
                file.state != ModelFile.State.DEFAULT or \
                self.__is_explicitly_stopped(file.full_path, file.path_pair_id):
            return False
        pending_completion = getattr(self, "_Controller__pending_completion_file_names", set())
        if not any(
                ModelFile.build_file_id(name, path_pair_id) == file.file_id
                for name, path_pair_id, _ in pending_completion
        ):
            return False
        work_state_lock = getattr(self, "_Controller__work_state_lock", None)
        if work_state_lock is None:
            return True
        with work_state_lock:
            pending_dispatches = self.__pending_queues
            return file.file_id not in pending_dispatches

    def get_stop_resume_trace_metadata(self, file: Optional[ModelFile]) -> Optional[dict[str, object]]:
        """Return active-transfer model stream metadata for this refresh cycle."""
        return self.__model_builder.stop_resume_trace_metadata_for_file(file)

    def is_stop_resume_trace_enabled(self) -> bool:
        """Return the current breadcrumb gate for late SSE emission checks."""
        try:
            return bool(self.__model_builder.is_stop_resume_trace_enabled())
        except Exception:
            return False

    def record_stop_resume_trace_breadcrumb(
        self,
        stage: str,
        file: Optional[ModelFile],
        details: Optional[dict[str, object]] = None,
    ) -> None:
        """Record stream breadcrumbs without exposing local/remote paths."""
        breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
        if not _breadcrumb_effectively_enabled(breadcrumb_trace, "model_stream", "info"):
            return
        metadata = self.get_stop_resume_trace_metadata(file)
        if not isinstance(metadata, dict):
            return
        supplied_details = details if isinstance(details, dict) else {}
        supplied_corr_id = supplied_details.get("corr_id")
        supplied_file_id = supplied_details.get("file_id")
        corr_id = supplied_corr_id if isinstance(supplied_corr_id, str) else (
            metadata.get("corr_id") if isinstance(metadata.get("corr_id"), str) else None
        )
        file_id = supplied_file_id if isinstance(supplied_file_id, str) else (
            metadata.get("file_id") if isinstance(metadata.get("file_id"), str) else None
        )
        safe_details: dict[str, object] = {
            "cycle": supplied_details.get("cycle", metadata.get("cycle")),
            "corr_id": corr_id,
            "file_id": file_id,
        }
        safe_details.update(supplied_details)
        try:
            breadcrumb_trace.record(
                "model_stream",
                "stop_resume_trace_{}".format(stage),
                safe_details,
                stage="model_stream_{}".format(stage),
                event_type="diagnostic",
                corr_id=corr_id,
                file_id=file_id,
                trace_scope="flow",
                category="model_stream",
                level="info",
            )
        except Exception:
            # Diagnostics must never affect SSE/model delivery.
            self.logger.debug("Ignoring model stream breadcrumb failure", exc_info=True)

    def add_model_listener(self, listener: IModelListener):
        """
        Adds a listener to the controller's model
        :param listener:
        :return:
        """
        with self.__model_lock:
            self.__model.add_listener(listener)

    def remove_model_listener(self, listener: IModelListener):
        """
        Removes a listener from the controller's model
        :param listener:
        :return:
        """
        with self.__model_lock:
            self.__model.remove_listener(listener)

    def request_full_scan(self) -> dict[str, object]:
        """Enqueue one gated local/remote full scan without asserting completion.

        The local scanner is dispatched before the remote scanner in a fixed
        order.  Both callables are checked before either one is invoked so a
        missing scanner cannot produce a one-sided request accidentally.
        """
        if not self._incoming_recovery_debug_enabled():
            return self._full_scan_result(False, None, None, "none", "debug_gate_off")

        local_scan_process = getattr(self, "_Controller__local_scan_process", None)
        remote_scan_process = getattr(self, "_Controller__remote_scan_process", None)
        try:
            local_force_scan = getattr(local_scan_process, "force_scan", None)
            remote_force_scan = getattr(remote_scan_process, "force_scan", None)
        except Exception:
            return self._full_scan_result(False, None, None, "none", "scanner_unavailable")
        if not callable(local_force_scan) or not callable(remote_force_scan):
            return self._full_scan_result(False, None, None, "none", "scanner_unavailable")

        local_dispatched = False
        remote_dispatched = False
        try:
            force_scan_with_caller(local_scan_process, None, caller="debug_full_scan")
            local_dispatched = True
        except Exception:
            pass

        try:
            remote_force_scan(None)
            remote_dispatched = True
        except Exception:
            pass

        dispatch = (
            "both" if local_dispatched and remote_dispatched else
            "local" if local_dispatched else
            "remote" if remote_dispatched else
            "none"
        )
        return self._full_scan_result(
            local_dispatched and remote_dispatched,
            self._full_scan_generation(local_scan_process),
            self._full_scan_generation(remote_scan_process),
            dispatch,
            "enqueued" if dispatch == "both" else (
                "partial_dispatch" if dispatch != "none" else "dispatch_failed"
            ),
        )

    def prioritize_path_pair_scan(self, path_pair_id: str) -> None:
        """Move the browser-selected pair ahead of an in-flight full scan."""
        path_pairs_by_id = getattr(self, "_Controller__path_pairs_by_id", {})
        if not isinstance(path_pair_id, str) or not path_pair_id or (
            path_pairs_by_id and path_pair_id not in path_pairs_by_id
        ):
            return
        scan_processes = (
            getattr(self, "_Controller__local_scan_process", None),
            getattr(self, "_Controller__remote_scan_process", None),
        )
        for scan_process in scan_processes:
            if scan_process is None:
                continue
            prioritize = getattr(scan_process, "prioritize_scan", None)
            if callable(prioritize):
                prioritize(path_pair_id)
            elif scan_process is scan_processes[0]:
                force_scan_with_caller(scan_process, path_pair_id, caller="priority_fallback")
            else:
                scan_process.force_scan(path_pair_id)

    def add_remote_delete_success_listener(self, listener: Callable[[ModelFile], None]):
        with self.__remote_delete_success_listeners_lock:
            if listener not in self.__remote_delete_success_listeners:
                self.__remote_delete_success_listeners.append(listener)

    def add_download_start_listener(self, listener: DownloadStartListener) -> None:
        self._download_starts.add_listener(listener)

    def remove_download_start_listener(self, listener: DownloadStartListener) -> None:
        self._download_starts.remove_listener(listener)

    @staticmethod
    def _download_timestamp_clock() -> datetime:
        """Single clock source for persisted download-recency timestamps."""
        return datetime.now()

    def _record_download_start(self, file_id: str) -> None:
        """Record a confirmed fresh start using the canonical path-pair identity."""
        timestamp = self._download_timestamp_clock().timestamp()
        if not isinstance(getattr(self.__persist, "downloaded_timestamps", None), dict):
            self.__persist.downloaded_timestamps = {}
        self.__persist.downloaded_timestamps[file_id] = timestamp
        self.__model_builder.set_downloaded_timestamps(self.__persist.downloaded_timestamps)

    def _record_download_completion(self, file: ModelFile, *, resume_retirement_handled: bool = False) -> None:
        """Backfill recency when a start was not observed before completion."""
        # This is the shared durable terminal boundary for direct moves,
        # child finalization, and ALREADY_COMPLETED outcomes.
        self.__persist.display_progress_floors.pop(file.file_id, None)
        if file.is_dir and not resume_retirement_handled:
            self.__retire_folder_resume(file.file_id)
        self.__backfill_download_completion_timestamp(file.file_id)
        self.__model_builder.set_downloaded_timestamps(self.__persist.downloaded_timestamps)

    def __backfill_download_completion_timestamp(self, file_id: str) -> None:
        if not isinstance(getattr(self.__persist, "downloaded_timestamps", None), dict):
            self.__persist.downloaded_timestamps = {}
        if file_id not in self.__persist.downloaded_timestamps:
            self.__persist.downloaded_timestamps[file_id] = self._download_timestamp_clock().timestamp()

    def _mark_successful_final_move_handoff(self, file_id: str) -> None:
        """Quarantine a stale active-scan root while a completed move settles."""
        if not hasattr(self, "_Controller__successful_final_move_handoff_file_ids"):
            self.__successful_final_move_handoff_file_ids = set()
        self.__successful_final_move_handoff_file_ids.add(file_id)

    def _mark_current_process_final_publication(self, file_id: str) -> None:
        self.__record_current_process_final_publication(file_id)
        self.__active_scan_process.force_scan()

    def __record_current_process_final_publication(self, file_id: str) -> None:
        if not hasattr(self, "_Controller__current_process_final_publication_file_ids"):
            self.__current_process_final_publication_file_ids = set()
        self.__current_process_final_publication_file_ids.add(file_id)
        evict_active_file_ids = getattr(self.__model_builder, "evict_active_file_ids", None)
        if callable(evict_active_file_ids):
            evict_active_file_ids({file_id})

    def _final_move_succeeded_files_for_model(self) -> set[str]:
        """Return move markers that represent a user-selected staging workflow."""
        if not self.__explicit_staging_path_configured:
            return set()
        markers = set(self.__persist.final_move_succeeded_file_names)
        recovery = getattr(self, "_Controller__native_child_recovery", None)
        if recovery is not None:
            # A native marker authorizes journal handoff. It becomes a
            # model completion only after that exact handoff has been checked.
            markers.difference_update(recovery.unconfirmed_files())
        return markers

    def _sync_final_move_succeeded_files_to_model(self) -> None:
        self.__model_builder.set_final_move_succeeded_files(
            self._final_move_succeeded_files_for_model()
        )

    def _snapshot_delete_command_file_ids(self) -> Set[str]:
        with self.__command_state_lock():
            return self.__command_processes.admissions.file_ids()

    def _confirm_fresh_healthy_download_starts(self, statuses: List[LftpJobStatus]) -> None:
        # Controller.process and ModelUpdater serialize base-model updates and
        # recency writes with the outer Persist and Work locks. Capture listener
        # payloads before any callback can re-enter that update.
        listeners, candidates = self._download_starts.confirmation_candidates(
            status.file_id for status in statuses if status.state == LftpJobStatus.State.RUNNING
        )
        needs_snapshot = any(not isinstance(listener, DownloadStartMetadataListener) for listener in listeners)
        needs_metadata = any(isinstance(listener, DownloadStartMetadataListener) for listener in listeners)
        notifications: list[tuple[DownloadStartMetadata | None, ModelFile | None]] = []
        for file_id, entry in candidates:
            try:
                file = self.__model.get_file(file_id)
            except ModelError:
                continue
            if not self._download_starts.confirm(file_id, entry):
                continue
            self._record_download_start(file.file_id)
            if not listeners:
                continue
            metadata = DownloadStartMetadata(file.name, file.path_pair_id, file.path_pair_name) if needs_metadata else None
            snapshot = None
            if needs_snapshot:
                try:
                    snapshot = file.detached_snapshot()
                except Exception:
                    self.logger.warning("Download start listener snapshot failed", exc_info=True)
            notifications.append((metadata, snapshot))
        for metadata, snapshot in notifications:
            for listener in listeners:
                try:
                    if isinstance(listener, DownloadStartMetadataListener):
                        assert metadata is not None
                        listener.notify(metadata)
                    elif snapshot is not None:
                        listener(snapshot)
                except Exception:
                    self.logger.warning("Download start listener failed", exc_info=True)

    def __file_resume_permission(
            self, file_id: str, is_dir: bool, source_identity: Optional[tuple[int, int]],
    ) -> FileResumePermission:
        return file_resume_permission(
            file_id, is_dir, source_identity, self.__persist.resume_source_identities,
            self.__persist.downloaded_timestamps,
        )

    def __allow_file_resume(
            self, file_id: str, is_dir: bool, source_identity: Optional[tuple[int, int]],
    ) -> bool:
        return file_resume_permission(
            file_id, is_dir, source_identity, self.__persist.resume_source_identities,
        ) is FileResumePermission.SOURCE_BOUND

    def __allow_legacy_file_resume(
            self, file_id: str, is_dir: bool, source_identity: Optional[tuple[int, int]],
    ) -> bool:
        return self.__file_resume_permission(file_id, is_dir, source_identity) is FileResumePermission.LEGACY_GET

    def remove_remote_delete_success_listener(self, listener: Callable[[ModelFile], None]):
        with self.__remote_delete_success_listeners_lock:
            if listener in self.__remote_delete_success_listeners:
                self.__remote_delete_success_listeners.remove(listener)

    def __notify_remote_delete_success(self, file: Optional[ModelFile]):
        if file is None:
            return
        with self.__remote_delete_success_listeners_lock:
            listeners = list(self.__remote_delete_success_listeners)
        for listener in listeners:
            try:
                listener(file)
            except Exception:
                self.logger.warning("Remote delete success listener failed", exc_info=True)

    def get_model_files_and_add_listener(self, listener: IModelListener):
        """
        Adds a listener and returns the current state of model files in one atomic operation
        This guarantees that model update events are not missed or duplicated for the clients
        Without an atomic operation, the following scenarios can happen:
            1. get_model() -> model updated -> add_listener()
               The model update never propagates to client
            2. add_listener() -> model updated -> get_model()
               The model update is duplicated on client side (once through listener, and once
               through the model).
        :param listener:
        :return:
        """
        diagnostics = getattr(self.__context, "performance_diagnostics", None)
        if diagnostics is not None:
            diagnostics.increment("model_full_snapshot_listener_registrations")
        with self.__model_lock:
            self.__model.add_listener(listener)
            model_files = self.__get_model_files()
        return model_files

    def queue_command(self, command: Command):
        admission_entry_ns = self.__command_monotonic_ns()
        timing_enabled = self.command_timing_enabled()
        timing = self.__command_timing_context(command, create=timing_enabled)
        if timing is not None:
            try:
                timing["admission_attempt_ns"] = admission_entry_ns
            except BaseException:
                pass
        startup_validation_error = getattr(self, "_Controller__startup_validation_error", None)
        if startup_validation_error is not None:
            self.logger.warning("Rejecting command because controller startup config is incomplete: %s",
                                startup_validation_error)
            CommandReply(startup_validation_error, 400).notify(command, self.__record_queue_callback_trace)
            return
        if (runtime_error := self.__path_pair_runtime_error) is not None:
            CommandReply(runtime_error, 503).notify(command, self.__record_queue_callback_trace)
            return
        work_lock = getattr(self, "_Controller__work_state_lock", None)
        command_lock = getattr(self, "_Controller__command_flow_lock", None)
        persist_lock = getattr(self, "_Controller__persist_state_lock", None)
        if command.callbacks and any(isinstance(lock, ObservedLock) and lock.overdue_for_caller()
                                     for lock in (work_lock, command_lock, persist_lock)):
            self.__reject_busy_command(command)
            return
        if getattr(command, "flow_id", None) is None:
            command.flow_id = self.__next_command_flow_id(command)
            if command.flow_id is None:
                return
        path_pair_id: Optional[str] = None
        if isinstance(command.filename, str):
            try:
                decoded = json.loads(command.filename)
                if isinstance(decoded, list) and len(decoded) == 2 and isinstance(decoded[0], str):
                    path_pair_id = decoded[0]
            except (TypeError, ValueError, json.JSONDecodeError):
                pass
        if self.__path_pair_relocation_reserved(path_pair_id):
            CommandReply("Path pair relocation is in progress", 409).notify(command, self.__record_queue_callback_trace)
            return
        admission = None
        queue_size = None
        if self.__is_delete_command_action(command.action):
            delete_identity = self.__canonical_delete_command_identity(command)
            self.__command_timing_stamp(timing, "flow_lock_attempt_ns")
            with self.__command_admission_lock(command) as admitted:
                if not admitted:
                    return
                self.__command_timing_stamp(timing, "flow_lock_acquired_ns")
                admission = self.__command_processes.admissions.admit(
                    command, delete_identity, remote=command.action == Controller.Command.Action.DELETE_REMOTE,
                    waiter_limit=self._MAX_DUPLICATE_DELETE_WAITERS, backlog_limit=self._MAX_PENDING_DELETE_COMMANDS,
                )
                if admission.kind is DeleteAdmissionKind.ENQUEUE:
                    queue_size = self.__put_ingress_command(command, timing)
        else:
            queue_size = self.__put_ingress_command(command, timing)

        self.__command_timing_stamp(timing, "admission_complete_ns")
        if admission is not None and admission.kind is not DeleteAdmissionKind.ENQUEUE:
            if command.auto_purge is not None and admission.kind is DeleteAdmissionKind.BACKLOG_FULL:
                # The next healthy scan may retry this background candidate.
                self.__pending_auto_purge_file_ids.add(command.delete_identity)
            self.__publish_delete_ingress_decision(command, admission)
            return

        self.wake_process()
        self.__record_command_breadcrumb(
            command=command,
            message="command_queued",
            details={
                "command": getattr(command.action, "name", str(command.action)),
                "origin": getattr(command, "origin", "manual"),
                "file_name": command.filename,
                "queue_size": queue_size,
            },
            event_type="state_transition",
        )

    def __put_ingress_command(self, command: Command, timing: dict[str, object] | None) -> int | None:
        if command.action is Controller.Command.Action.STOP:
            # Automatic placement checks this immutable command identity under Queue.mutex.
            _ = command.placement_command
        self.__command_timing_stamp(timing, "queue_put_start_ns")
        self.__command_queue.put(command)
        if command.action == Controller.Command.Action.QUEUE:
            try:
                self.record_queue_ingress_phase(getattr(command, "queue_ingress_token", None), "queue_put")
            except BaseException:
                pass
        self.__command_timing_stamp(timing, "queue_put_ns")
        queue_size = self.__safe_command_queue_size()
        if command.action == Controller.Command.Action.QUEUE:
            readiness_started_ns = self.__command_monotonic_ns() if timing is not None else None
            self.__command_timing_recording_started(timing, "queue_readiness", readiness_started_ns)
            try:
                self.__record_queue_readiness_trace(command.filename, "queue_admission", readiness_fields(
                    "admission", origin="auto_queue" if getattr(command, "origin", "manual") == "auto_queue" else "manual",
                    accepted=True, queue_depth=queue_size if type(queue_size) is int else 0,
                    queue_depth_known=type(queue_size) is int,
                ))
            finally:
                self.__command_timing_recorded(timing, "queue_readiness", readiness_started_ns)
        return queue_size

    def __publish_delete_ingress_decision(self, command: Command, admission: DeleteAdmission) -> None:
        details: dict[str, object] = {
            "command": getattr(command.action, "name", str(command.action)),
            "origin": getattr(command, "origin", "manual"),
            "file_name": command.filename,
            "reason": admission.kind.value,
        }
        if admission.kind is DeleteAdmissionKind.COALESCE:
            self.logger.info("Coalescing duplicate %s command for '%s'", command.action, command.filename)
            details["queue_size"] = self.__safe_command_queue_size()
            self.__record_command_breadcrumb(
                command=command, message="command_coalesced", details=details, event_type="state_transition",
            )
            return

        if admission.kind is DeleteAdmissionKind.WAITERS_FULL:
            self.logger.warning(
                "Rejecting duplicate %s for '%s': %d duplicate delete waiters at limit %d",
                command.action, command.filename, admission.count, admission.limit,
            )
            error = "Controller is busy with too many duplicate delete waiters"
            count_field = "duplicate_waiter_count"
        else:
            self.logger.warning(
                "Rejecting %s for '%s': %d queued delete commands at limit %d",
                command.action, command.filename, admission.count, admission.limit,
            )
            error = "Controller is busy with too many pending delete commands"
            count_field = "queued_delete_count"
        details.update({
            "queue_size": self.__safe_command_queue_size(),
            "error_code": 429,
            count_field: admission.count,
            "limit": admission.limit,
        })
        self.__record_command_breadcrumb(
            command=command, message="command_failed", details=details, event_type="failure",
        )
        CommandReply(error, 429).notify(command)

    def __get_model_files(self) -> List[ModelFile]:
        diagnostics = getattr(self.__context, "performance_diagnostics", None)
        if diagnostics is not None:
            diagnostics.increment("model_full_snapshot_requests")
        model_files: list[ModelFile] = []
        identifiers = self.__model.get_file_ids()
        for identifier in identifiers:
            published = self.__model.published_file(identifier)
            snapshot = self.__model.get_file(identifier).detached_snapshot()
            if published is not None:
                snapshot.download_progress = published.download_progress
                snapshot.transferred_size = published.transferred_size
                snapshot.downloading_speed = published.downloading_speed
                snapshot.eta = published.eta
                if startup_folder_is_published_queued(self.__model, snapshot, published):
                    snapshot.state = ModelFile.State.QUEUED
            model_files.append(snapshot)
        return model_files

    def __get_path_pair(self, path_pair_id: Optional[str]) -> Optional[PathPair]:
        if not path_pair_id:
            return None
        return getattr(self, "_Controller__path_pairs_by_id", {}).get(path_pair_id)

    @staticmethod
    def __build_staging_path(local_path: str, staging_path: Optional[str] = None) -> str:
        return staging_path or os.path.join(local_path, "incomplete")

    def __build_path_pair_staging_path(self, pair: PathPair) -> str:
        if not self.__explicit_staging_path_configured:
            return self.__build_staging_path(pair.local_path)
        # Keep pair staging roots stable across display-name changes and safely
        # contained even if an imported pair id contains path separators.
        pair_directory = hashlib.sha256(pair.id.encode("utf-8")).hexdigest()[:16]
        return os.path.join(self.__staging_path, pair_directory)

    @staticmethod
    def __persist_key_candidates(name: str, path_pair_id: Optional[str] = None) -> set[str]:
        return {ModelFile.build_file_id(name, path_pair_id)}

    @staticmethod
    def __has_persist_key(keys: set[str], name: str, path_pair_id: Optional[str] = None) -> bool:
        if not keys:
            return False
        return bool(keys.intersection(Controller.__persist_key_candidates(name, path_pair_id)))

    @staticmethod
    def __clear_persist_key(keys: set[str], name: str, path_pair_id: Optional[str] = None) -> None:
        keys.difference_update(Controller.__persist_key_candidates(name, path_pair_id))

    def __clear_stopped_subtree(self, root: ModelFile) -> int:
        """Clear canonical Stop markers within one explicitly queued directory."""
        root_path = root.full_path
        descendant_prefix = root_path + "/"
        path_pair_id = root.path_pair_id
        stopped = self.__persist.stopped_file_names
        cleared = 0
        for key in tuple(stopped):
            path: Optional[str] = None
            if path_pair_id is None:
                # Default-pair IDs are plain paths. Leave JSON-looking values
                # alone because they may be malformed or ambiguous identities.
                if key.startswith("["):
                    continue
                path = key
            else:
                try:
                    identity = json.loads(key)
                except (TypeError, ValueError):
                    continue
                if not isinstance(identity, list) or len(identity) != 2 or \
                        identity[0] != path_pair_id or not isinstance(identity[1], str) or \
                        ModelFile.build_file_id(identity[1], path_pair_id) != key:
                    continue
                path = identity[1]
            if not isinstance(path, str) or "\\" in path or any(
                    component in ("", ".", "..") for component in path.split("/")
            ):
                continue
            if path == root_path or path.startswith(descendant_prefix):
                stopped.discard(key)
                cleared += 1
        return cleared

    def __is_previously_downloaded(self, name: str, path_pair_id: Optional[str] = None) -> bool:
        return Controller.__has_persist_key(self.__persist.downloaded_file_names, name, path_pair_id)

    def __is_explicitly_stopped(self, name: str, path_pair_id: Optional[str] = None) -> bool:
        return Controller.__has_persist_key(self.__persist.stopped_file_names, name, path_pair_id)

    def __get_staging_path(self, path_pair_id: Optional[str] = None) -> Optional[str]:
        if path_pair_id:
            path_pair = self.__get_path_pair(path_pair_id)
            if path_pair is not None:
                return self.__path_pair_staging_paths.get(path_pair_id, self.__build_staging_path(path_pair.local_path))
            return self.__path_pair_staging_paths.get(path_pair_id)
        return self.__staging_path

    @staticmethod
    def __canonical_relative_transfer_path(file: ModelFile) -> str:
        """Return the model hierarchy as a safe, portable pair-relative path."""
        full_path = file.full_path
        if not isinstance(full_path, str) or not full_path or os.path.isabs(full_path) or \
                os.path.splitdrive(full_path)[0]:
            raise LftpError("Model file path must be relative")
        parts = full_path.replace("\\", "/").split("/")
        if any(not part or part in (".", "..") for part in parts):
            raise LftpError("Model file path must be a safe relative path")
        return "/".join(parts)

    def __build_extract_request(self, file: ModelFile) -> Optional[ExtractRequest]:
        path_pair = self.__get_path_pair(file.path_pair_id)
        if file.path_pair_id is not None and path_pair is None:
            return None

        controller_cfg = self.__context.config.controller
        staging_path = self.__get_staging_path(file.path_pair_id if path_pair is not None else None)
        if staging_path is None:
            return None

        final_local_path = path_pair.local_path if path_pair is not None else self.__legacy_local_path
        extract_out_dir = final_local_path if controller_cfg.use_local_path_as_extract_path else getattr(
            controller_cfg,
            "extract_path",
            final_local_path,
        )
        extract_out_dir = Controller.__require_runtime_path(extract_out_dir, "Controller.extract_path")
        local_path_fallback = final_local_path if os.path.normcase(os.path.abspath(final_local_path)) != os.path.normcase(os.path.abspath(staging_path)) else None
        out_dir_path_fallback = extract_out_dir if os.path.normcase(os.path.abspath(extract_out_dir)) != os.path.normcase(os.path.abspath(staging_path)) else None
        return ExtractRequest(
            model_file=file,
            local_path=staging_path,
            out_dir_path=staging_path,
            pair_id=file.path_pair_id,
            local_path_fallback=local_path_fallback,
            out_dir_path_fallback=out_dir_path_fallback,
        )

    def __get_stop_resume_trace_file_details(
        self, path: Optional[str], include_allocated_size: bool = False
    ) -> dict[str, object]:
        if path is None:
            return {
                "exists": False,
                "size": None,
                "mtime": None,
                "allocated_size": None
            }

        try:
            stat_result = os.stat(path)
        except (OSError, TypeError, ValueError):
            return {
                "exists": False,
                "size": None,
                "mtime": None,
                "allocated_size": None
            }

        details: dict[str, object] = {
            "exists": True,
            "size": stat_result.st_size,
            "mtime": stat_result.st_mtime,
            "allocated_size": None
        }
        if include_allocated_size:
            blocks = getattr(stat_result, "st_blocks", None)
            if blocks is not None:
                try:
                    details["allocated_size"] = int(blocks) * 512
                except (TypeError, ValueError, OverflowError):
                    details["allocated_size"] = None
        return details

    def __log_stop_resume_trace(self,
                                reason: str,
                                file_id: str,
                                file_name: str,
                                path_pair_id: Optional[str] = None,
                                is_dir: bool = False,
                                current_state: Optional[object] = None,
                                remote_base_dir_path: Optional[str] = None,
                                local_base_dir_path: Optional[str] = None,
                                stopped_marked: bool = False):
        breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
        if not _breadcrumb_effectively_enabled(breadcrumb_trace, "controller", "info"):
            return
        # Older test/compatibility traces can expose an unconfigured effective
        # gate alongside an explicit global gate.  Do not touch staging
        # artifacts solely to build this optional boundary diagnostic when the
        # latter has disabled tracing.
        effective_gate = getattr(breadcrumb_trace, "is_effectively_enabled", None)
        if callable(effective_gate):
            try:
                effective_result = effective_gate("controller", "info")
            except Exception:
                return
            if not isinstance(effective_result, bool):
                global_gate = getattr(breadcrumb_trace, "is_enabled", None)
                if callable(global_gate):
                    try:
                        global_result = global_gate()
                    except Exception:
                        return
                    if isinstance(global_result, bool) and not global_result:
                        return

        temp_path = None
        sidecar_path = None
        try:
            if local_base_dir_path is not None and not is_dir:
                temp_path = os.path.join(local_base_dir_path, file_name + Constants.LFTP_TEMP_FILE_SUFFIX)
                sidecar_path = temp_path + ".lftp-pget-status"
            temp_details = self.__get_stop_resume_trace_file_details(temp_path, include_allocated_size=True)
            sidecar_details = self.__get_stop_resume_trace_file_details(sidecar_path)
        except Exception:
            # A diagnostic probe must never interfere with the command path.
            return
        # Keep boundary records safe for post-hoc diagnostics: canonical file
        # identity and scalar filesystem facts are useful, while local/remote
        # paths, command data, and credentials are intentionally omitted.
        try:
            breadcrumb_trace.record(
                "controller",
                "stop_resume_boundary",
                {
                    "reason": reason,
                    "file_id": file_id,
                    "path_pair_id": path_pair_id,
                    "current_state": current_state,
                    "is_dir": is_dir,
                    "stopped_marked": stopped_marked,
                    "temp": temp_details,
                    "sidecar": sidecar_details,
                },
                stage="controller_boundary_{}".format(reason),
                event_type="diagnostic",
                corr_id="stop-resume:{}:{}".format(
                    file_id,
                    getattr(self, "_Controller__stop_resume_trace_cycle_id", 0),
                ),
                file_id=file_id,
                trace_scope="flow",
                category="controller",
                level="info",
            )
        except Exception:
            # Diagnostics must never alter transfer commands or model delivery.
            self.logger.debug("Ignoring stop/resume boundary breadcrumb failure", exc_info=True)

    @staticmethod
    def __extract_target_archive_trace_selector_name(identifier: Optional[str]) -> Optional[str]:
        if identifier is None:
            return None
        try:
            parsed_identifier = json.loads(identifier)
        except (TypeError, ValueError, json.JSONDecodeError):
            return identifier
        if isinstance(parsed_identifier, list):
            parsed_items = cast(list[object], parsed_identifier)
            if len(parsed_items) == 2 and isinstance(parsed_items[1], str):
                return parsed_items[1]
        return identifier

    def __is_target_archive_trace_enabled(self) -> bool:
        if self.__target_archive_trace_file_id is None:
            return False
        breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
        return breadcrumb_trace is None or _breadcrumb_effectively_enabled(
            breadcrumb_trace, "controller", "info",
        )

    def __target_archive_trace_selector_matches_file(self, file_id: str, file_name: str) -> bool:
        if not self.__is_target_archive_trace_enabled():
            return False
        if self.__target_archive_trace_file_id == file_id or self.__target_archive_trace_file_id == file_name:
            return True
        selector_name = self.__extract_target_archive_trace_selector_name(self.__target_archive_trace_file_id)
        return selector_name == file_name

    @staticmethod
    def __summarize_target_archive_file(file: ModelFile) -> dict[str, object]:
        return {
            "file_id": file.file_id,
            "name": file.name,
            "path_pair_id": file.path_pair_id,
            "path_pair_name": file.path_pair_name,
            "state": getattr(file.state, "name", file.state),
            "is_dir": file.is_dir,
            "local_size": file.local_size,
            "remote_size": file.remote_size,
            "is_extractable": file.is_extractable,
        }

    def __find_target_archive_model_file(
        self, file_name: str, file_id: Optional[str] = None
    ) -> Optional[ModelFile]:
        try:
            file_ids = self.__model.get_file_ids()
        except AttributeError:
            return None
        for candidate_file_id in file_ids:
            try:
                file = self.__model.get_file(candidate_file_id)
            except ModelError:
                continue
            if file_id is not None and file.file_id == file_id:
                return file
            if file.name == file_name and self.__target_archive_trace_selector_matches_file(file.file_id, file.name):
                return file
        return None

    def __trace_target_archive_event(
            self, event: str,
            payload: dict[str, object] | Callable[[], dict[str, object]],
    ) -> None:
        if not self.__is_target_archive_trace_enabled():
            return
        if callable(payload):
            payload = payload()
        trace_payload: dict[str, object] = {
            "event": event,
            "target_selector": self.__target_archive_trace_file_id,
        }
        trace_payload.update(payload)
        signature = json.dumps(trace_payload, sort_keys=True)
        if signature == self.__target_archive_trace_last_signature:
            return
        self.__target_archive_trace_last_signature = signature
        self.__target_archive_trace_logger.info("target_archive_trace %s", signature)

    def __record_breadcrumb(self,
                            stage: str,
                            message: str,
                            details: Optional[dict[str, object] | Callable[[], dict[str, object]]] = None,
                            event_type: str = "diagnostic",
                            file_id: Optional[str] = None,
                            path_pair_id: Optional[str] = None,
                            path_pair_name: Optional[str] = None,
                            corr_id: Optional[str] = None,
                            flow_id: Optional[str] = None,
                            trace_scope: str = "flow",
                            category: Optional[str] = None,
                            level: Optional[str] = None) -> None:
        breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
        effective_category = category if category is not None else "controller"
        effective_level = level if level is not None else "info"
        if not _breadcrumb_effectively_enabled(breadcrumb_trace, effective_category, effective_level):
            return
        try:
            if callable(details):
                details = details()
            metadata: dict[str, object] = {
                "stage": stage,
                "event_type": event_type,
                "corr_id": corr_id if corr_id is not None else (file_id if file_id is not None else stage),
                "flow_id": flow_id,
                "file_id": file_id,
                "path_pair_id": path_pair_id,
                "path_pair_name": path_pair_name,
                "trace_scope": trace_scope,
            }
            if category is not None:
                metadata["category"] = category
            if level is not None:
                metadata["level"] = level
            breadcrumb_trace.record(
                "controller",
                message,
                {} if details is None else details,
                **metadata,
            )
        except Exception:
            # Optional evidence must not interrupt lifecycle and progress work.
            pass

    def _record_completion_scan_join_breadcrumb(
            self, file_id: str, message: str, details: dict[str, object],
    ) -> None:
        """Emit a privacy-safe root scan/completion join through existing lanes."""
        try:
            if message in {"scan_root_adopted", "active_scan_root_adopted"}:
                category = "scan.authority"
            elif message == "downloaded_marker_added":
                category = "completion.gate"
            else:
                return
            if not _breadcrumb_effectively_enabled(
                    getattr(self.__context, "breadcrumb_trace", None), category, "info"):
                return
            correlation = opaque_trace_correlation(file_id)
            self.__record_breadcrumb(
                stage=("scan_authority" if message in {
                    "scan_root_adopted", "active_scan_root_adopted",
                } else "completion_gate"),
                message=message, event_type="state_transition",
                category=category, level="info", trace_scope="flow",
                corr_id="completion:{}".format(correlation),
                details={"schema": "completion_scan_join.v1", "root": True, **details},
            )
        except Exception:
            logger = getattr(self, "logger", None)
            if logger is not None:
                logger.debug("Ignoring completion scan-join breadcrumb failure", exc_info=True)

    def _completion_provenance_trace_enabled(self, level: str) -> bool:
        return _breadcrumb_effectively_enabled(
            getattr(self.__context, "breadcrumb_trace", None), "completion.gate", level,
        )

    def _record_model_completion_provenance(
            self,
            file_id: str,
            reason: str,
            previous_identity: Optional[tuple[int, str]],
            identity: Optional[tuple[int, str]],
            level: str,
            publication_snapshot: Optional[dict[str, object]] = None,
    ) -> None:
        """Record identity-only Model transitions with opaque root/job joins."""
        reasons = {
            "identity_bound", "retiring_identity_published", "equal_publication_preserved",
            "changed_unbound_publication", "identity_consumed", "identity_replaced",
            "published_root_removed", "published_state_rollback",
        }
        if reason not in reasons or level not in {"info", "debug"}:
            return
        if reason == "published_state_rollback":
            if not isinstance(publication_snapshot, dict):
                return
            expected_keys = {
                "schema", "caller", "basis", "raw_state", "before_state", "after_state",
                "before_download_progress", "after_download_progress",
                "before_display_transferred_size", "after_display_transferred_size",
                "before_display_size_total", "after_display_size_total", "before_local_size",
                "after_local_size", "before_coverage", "after_coverage", "explicit_stop",
                "overlay_present",
            }
            context_keys = expected_keys | {"publication_context"}
            callers = {
                "apply_with_active_progress_retained", "apply_authoritative_root_replacement",
                "clear_active_progress_overlays", "clear_active_progress_overlays_except",
                "restore_active_progress_overlays", "clear_active_progress_overlay_if_job_identity_matches",
                "replace_active_progress_overlays", "publish_active_lftp_root_counters", "add_file",
                "remove_file", "update_file_previous", "update_file_candidate",
            }
            states = {
                "default", "downloading", "queued", "downloaded", "deleted", "extracting",
                "extracted", "validating", "validated", "corrupt", "move_failed",
            }
            if set(publication_snapshot) not in (expected_keys, context_keys) or \
                    publication_snapshot.get("schema") != "model_published_snapshot_transition.v1" or \
                    publication_snapshot.get("caller") not in callers or \
                    publication_snapshot.get("basis") not in {"active", "structural", "retiring", "base"}:
                return
            for key in ("raw_state", "before_state", "after_state"):
                value = publication_snapshot.get(key)
                if value is not None and value not in states:
                    return
            for key in ("before_download_progress", "after_download_progress"):
                value = publication_snapshot.get(key)
                if value is not None and (type(value) is not int or value < 0 or value > 100):
                    return
            for key in (
                    "before_display_transferred_size", "after_display_transferred_size",
                    "before_display_size_total", "after_display_size_total",
                    "before_local_size", "after_local_size"):
                value = publication_snapshot.get(key)
                if value is not None and (type(value) is not int or value < 0 or value > 2**63 - 1):
                    return
            for key in ("before_coverage", "after_coverage", "explicit_stop"):
                value = publication_snapshot.get(key)
                if value is not None and type(value) is not bool:
                    return
            if type(publication_snapshot.get("overlay_present")) is not bool:
                return
            if "publication_context" in publication_snapshot:
                context = publication_snapshot.get("publication_context")
                context_expected = {
                    "schema", "route", "pending", "floor_present", "floor_identity_match",
                    "publication_present", "publication_identity_match", "floor_disposition",
                }
                if not isinstance(context, dict) or set(context) != context_expected or \
                        context.get("schema") != "model_route_floor_context.v1" or \
                        context.get("route") not in {
                            "progressive_root", "active_delta", "full_diff", "unknown",
                        } or context.get("floor_disposition") not in {
                            "applied", "missing_local", "reset_stop", "reset_zero", "invalidated",
                            "not_called", "unknown",
                        }:
                    return
                for key in (
                        "pending", "floor_present", "floor_identity_match", "publication_present",
                        "publication_identity_match"):
                    value = context.get(key)
                    if value is not None and type(value) is not bool:
                        return
        elif publication_snapshot is not None:
            return
        try:
            trace = getattr(self.__context, "breadcrumb_trace", None)
            if not _breadcrumb_effectively_enabled(trace, "completion.gate", level):
                return
            root_correlation = opaque_trace_correlation(file_id)

            def job_correlation(value: Optional[tuple[int, str]]) -> Optional[str]:
                if isinstance(value, tuple) and len(value) == 2 and \
                        type(value[0]) is int and value[0] >= 0 and \
                        isinstance(value[1], str) and value[1]:
                    return opaque_trace_correlation("{}:{}".format(value[0], value[1]))
                return None

            previous_correlation = job_correlation(previous_identity)
            identity_correlation = job_correlation(identity)
            if previous_correlation is None:
                relation = "bound" if identity_correlation is not None else "unknown"
            elif identity_correlation is None:
                relation = "cleared"
            else:
                relation = "same" if previous_correlation == identity_correlation else "changed"
            flow_correlation = identity_correlation or previous_correlation
            details: dict[str, object] = {
                "schema": "model_completion_provenance.v1",
                "reason": reason,
                "identity_relation": relation,
                "root_correlation": root_correlation,
                "previous_job_correlation": previous_correlation,
                "job_correlation": identity_correlation,
            }
            if reason == "published_state_rollback":
                snapshot = dict(publication_snapshot)
                context = snapshot.get("publication_context")
                if isinstance(context, dict):
                    snapshot["publication_context"] = dict(context)
                details["publication_snapshot"] = snapshot
            self.__record_breadcrumb(
                stage="completion_gate", message="model_completion_provenance",
                event_type="state_transition", corr_id="completion:" + root_correlation,
                flow_id=("completion-job:" + flow_correlation) if flow_correlation else None,
                trace_scope="flow", category="completion.gate", level=level,
                details=details,
            )
        except Exception:
            try:
                self.logger.debug("Ignoring Model completion provenance breadcrumb failure", exc_info=True)
            except Exception:
                pass

    def __record_child_completion_hook_breadcrumb(
            self,
            child_file_id: str,
            phase: str,
            hook_callable: bool,
            effective_gate: Optional[bool] = None,
            error: Optional[str] = None,
    ) -> None:
        """Record bounded completion-hook phases without affecting finalization."""
        breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
        if not _breadcrumb_effectively_enabled(breadcrumb_trace, "finalization.child", "info"):
            return
        if phase not in {"entered", "returned", "error"}:
            return
        if type(hook_callable) is not bool:
            return
        if error is not None and error != "hook_exception":
            return
        try:
            child_identity = opaque_trace_correlation(child_file_id)
            correlation = "child:{}".format(child_identity)
            details: dict[str, object] = {
                "schema": "finalization_child.v1",
                "phase": phase,
                "hook_callable": hook_callable,
            }
            if type(effective_gate) is bool:
                details["effective_gate"] = effective_gate
            if error is not None:
                details["error"] = error
            self.__record_breadcrumb(
                stage="finalization_child",
                message="completion_arbitration_hook",
                details=details,
                event_type="state_transition",
                category="finalization.child",
                level="info",
                corr_id=correlation,
                flow_id=correlation,
                trace_scope="flow",
            )
        except Exception:
            try:
                self.logger.debug("Ignoring completion hook breadcrumb failure", exc_info=True)
            except Exception:
                pass

    def __record_fractional_queue_trace(
            self, file_id: str, event: str,
            details: dict[str, object] | Callable[[], dict[str, object]],
            flow_id: Optional[str] = None,
    ) -> None:
        record_queue_trace(getattr(self.__context, "breadcrumb_trace", None), getattr(self, "logger", None),
                           file_id, event, details, flow_id=flow_id, exclusion=True)

    def __record_queue_readiness_trace(
            self, file_id: str, event: str,
            details: dict[str, object] | Callable[[], dict[str, object]],
            flow_id: Optional[str] = None,
    ) -> None:
        record_queue_trace(getattr(self.__context, "breadcrumb_trace", None), getattr(self, "logger", None),
                           file_id, event, details, flow_id=flow_id)

    def _record_authority_handoff_breadcrumb(
            self,
            file_id: object,
            *,
            event: str,
            side: str = "none",
            outcome: str = "unknown",
            fresh: object = None,
            covered: object = None,
            scan_facts: Optional[Mapping[str, object]] = None,
    ) -> bool:
        """Record one fixed, identity-free Queue authority boundary."""
        if not isinstance(file_id, str):
            return False
        context = getattr(self, "_Controller__context", None)
        breadcrumb_trace = getattr(context, "breadcrumb_trace", None)
        if not _breadcrumb_effectively_enabled(
                breadcrumb_trace, _AUTHORITY_HANDOFF_TRACE_CATEGORY, "info",
        ):
            return False
        details = {
            "event": event,
            "side": side,
            "outcome": outcome,
            "fresh": fresh if type(fresh) is bool else None,
            "covered": covered if type(covered) is bool else None,
        }
        if scan_facts is not None:
            details["schema"] = "queue_authority_scan_intake.v1"
            details.update({
                "scan_final": scan_facts.get("scan_final") if type(scan_facts.get("scan_final")) is bool else None,
                "result_failed": scan_facts.get("result_failed") if type(scan_facts.get("result_failed")) is bool else None,
                "selected_scanned": scan_facts.get("selected_scanned") if type(scan_facts.get("selected_scanned")) is bool else None,
                "selected_completed": scan_facts.get("selected_completed") if type(scan_facts.get("selected_completed")) is bool else None,
                "selected_unknown": scan_facts.get("selected_unknown") if type(scan_facts.get("selected_unknown")) is bool else None,
                "selected_failed": scan_facts.get("selected_failed") if type(scan_facts.get("selected_failed")) is bool else None,
                "failed_root_is_selected": scan_facts.get("failed_root_is_selected")
                if type(scan_facts.get("failed_root_is_selected")) is bool else None,
                "selected_recoverable": scan_facts.get("selected_recoverable") if type(scan_facts.get("selected_recoverable")) is bool else None,
                "selected_terminal": scan_facts.get("selected_terminal") if type(scan_facts.get("selected_terminal")) is bool else None,
                "pair_marker_state": scan_facts.get("pair_marker_state")
                if scan_facts.get("pair_marker_state") in ("absent", "invalid", "valid", "unknown") else "unknown",
                "run_match": scan_facts.get("run_match") if type(scan_facts.get("run_match")) is bool else None,
                "generation_relation": scan_facts.get("generation_relation")
                if scan_facts.get("generation_relation") in ("newer", "equal", "older", "unknown") else "unknown",
                "record_disposition": scan_facts.get("record_disposition")
                if scan_facts.get("record_disposition") in _AUTHORITY_HANDOFF_INTAKE_DISPOSITIONS else "unknown",
            })
        selected_final_failure = (
            isinstance(scan_facts, Mapping) and
            scan_facts.get("scan_final") is True and
            scan_facts.get("result_failed") is True and
            scan_facts.get("selected_failed") is True
        )
        try:
            result = breadcrumb_trace.record(
                "controller",
                "queue_authority_handoff",
                details,
                stage="queue_authority_handoff",
                event_type="failure" if selected_final_failure else "state_transition",
                category=_AUTHORITY_HANDOFF_TRACE_CATEGORY,
                level="info",
                corr_id=queue_trace_correlation(file_id),
                trace_scope="flow",
            )
            return result in {"retained", "enqueued"}
        except Exception:
            logger = getattr(self, "logger", None)
            debug = getattr(logger, "debug", None)
            if callable(debug):
                debug("Ignoring Queue authority handoff breadcrumb failure", exc_info=True)
            return False

    def __record_queue_callback_trace(
            self, command: "Controller.Command", callback_index: int,
            outcome: str, error_code: int = 0,
    ) -> None:
        """Record a bounded Queue callback entry without callback payloads."""
        if command.action != Controller.Command.Action.QUEUE:
            return
        if type(callback_index) is int and 0 <= callback_index < len(command.callbacks):
            try:
                token = getattr(command.callbacks[callback_index], "queue_ingress_token", None)
                self.record_queue_ingress_phase(token, "callback", outcome=outcome)
            except BaseException:
                pass
        callback_flow_id = getattr(command, "queue_trace_flow_id", None)
        if callback_flow_id is None:
            callback_flow_id = self.__queue_flow_id_for_pending_file(command.filename)
        if type(callback_index) is int and 0 <= callback_index < len(command.callbacks):
            try:
                # Web callbacks use this transient value to bind their HTTP
                # wait result to the same admitted Queue operation. Generic
                # callbacks may reject attributes; diagnostics stay best
                # effort in that case.
                setattr(command.callbacks[callback_index], "queue_trace_flow_id", callback_flow_id)
            except Exception:
                pass
        self.__record_queue_readiness_trace(command.filename, "queue_callback", readiness_fields(
            "entry", outcome=outcome, callback_index=callback_index, callback_count=len(command.callbacks),
            error_code=error_code if type(error_code) is int else 0,
        ), flow_id=callback_flow_id)

    def record_queue_http_wait_trace(
            self, file_id: str, completed: bool, callback_success: object,
            flow_id: Optional[str] = None, duration_ms: object = None,
    ) -> None:
        """Record the Queue HTTP wait result without request identity."""
        outcome = "timeout"
        if completed:
            outcome = "success" if callback_success is True else \
                "failure" if callback_success is False else "unknown"
        details = readiness_fields("wait_return", outcome=outcome)
        if type(duration_ms) is int and 0 <= duration_ms <= 2**31 - 1:
            details["duration_ms"] = duration_ms
        self.__record_queue_readiness_trace(
            file_id, "queue_http_wait", details,
            flow_id=(flow_id if isinstance(flow_id, str) else
                     self.__queue_flow_id_for_pending_file(file_id)),
        )

    def queue_http_wait_trace_enabled(self) -> bool:
        """Return whether the existing Queue-readiness INFO trace is enabled."""
        breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
        return _breadcrumb_effectively_enabled(breadcrumb_trace, "queue.readiness", "info")

    def __queue_flow_id_for_pending_file(self, file_id: object) -> Optional[str]:
        """Reuse the existing pending dispatch identity when it is available."""
        if not isinstance(file_id, str):
            return None
        dispatch = self.__pending_queues.get(file_id)
        operation_sequence = getattr(dispatch, "operation_sequence", None)
        if dispatch is None or type(operation_sequence) is not int or operation_sequence < 1:
            return None
        return self.__fractional_queue_flow_id(file_id, operation_sequence)

    def __fractional_queue_trace_is_enabled(self) -> bool:
        breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
        return _breadcrumb_effectively_enabled(breadcrumb_trace, "queue.exclusion", "info")

    def __lftp_command_trace_is_enabled(self) -> bool:
        """Require an explicit command-boundary rule before forwarding Queue flow metadata."""
        breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
        explicitly_configured = getattr(breadcrumb_trace, "is_explicitly_configured", None)
        if not callable(explicitly_configured):
            return False
        try:
            if explicitly_configured("transfer.lftp.command") is not True:
                return False
        except Exception:
            return False
        return (
            _breadcrumb_effectively_enabled(breadcrumb_trace, "transfer.lftp.command", "debug") or
            _breadcrumb_effectively_enabled(breadcrumb_trace, "transfer.lftp.command", "warning")
        )

    def __queue_correlation_trace_is_enabled(self) -> bool:
        """Check ordinary Queue-flow consumers before deriving a flow token."""
        breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
        return any(
            _breadcrumb_effectively_enabled(breadcrumb_trace, category, level)
            for category, level in (
                (QUEUE_LIFECYCLE_CATEGORY, "info"),
                (QUEUE_LIFECYCLE_CATEGORY, "warning"),
                (QUEUE_LIFECYCLE_CATEGORY, "debug"),
                ("queue.readiness", "info"),
                ("lftp.sidecar", "info"),
                ("lftp.sidecar", "warning"),
                ("transfer.lftp.executor", "info"),
                ("transfer.lftp.executor", "warning"),
                ("transfer.lftp.membership", "info"),
                ("transfer.lftp.membership", "warning"),
                ("model.update", "info"),
            )
        )

    def __lftp_queue_flow_trace_is_enabled(self) -> bool:
        """Forward Queue flow metadata only to an enabled LFTP consumer."""
        breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
        return self.__lftp_command_trace_is_enabled() or any(
            _breadcrumb_effectively_enabled(breadcrumb_trace, "lftp.sidecar", level)
            for level in ("info", "warning")
        )

    def __fractional_queue_flow_id(self, file_id: str, operation_sequence: object) -> Optional[str]:
        if type(operation_sequence) is not int or operation_sequence < 1:
            return None
        legacy_trace_enabled = (
            self.__fractional_queue_trace_is_enabled() or
            self.__lftp_command_trace_is_enabled()
        )
        if not legacy_trace_enabled and not self.__queue_correlation_trace_is_enabled():
            return None
        return queue_operation_flow_id(file_id, operation_sequence)

    def __command_state_lock(self):
        lock = getattr(self, "_Controller__command_flow_lock", None)
        if lock is None:
            lock = Lock()
            self.__command_flow_lock = lock
        return lock

    def __reject_busy_command(self, command: "Controller.Command") -> None:
        CommandReply("Controller is busy", 503).notify(command, self.__record_queue_callback_trace)

    @contextmanager
    def __command_admission_lock(self, command: "Controller.Command"):
        lock = self.__command_state_lock()
        if not isinstance(lock, ObservedLock) or not command.callbacks:
            with lock:
                yield True
            return
        if not lock.acquire(timeout=HOLD_LIMIT_NS / 1_000_000_000):
            self.__reject_busy_command(command)
            yield False
            return
        try:
            yield True
        finally:
            lock.release()

    def __next_command_flow_id(self, command: "Controller.Command") -> Optional[str]:
        timing = self.__command_timing_context(command)
        self.__command_timing_stamp(timing, "flow_id_lock_attempt_ns")
        with self.__command_admission_lock(command) as admitted:
            if not admitted:
                return None
            self.__command_timing_stamp(timing, "flow_id_lock_acquired_ns")
            sequence = getattr(self, "_Controller__command_flow_sequence", 0) + 1
            self.__command_flow_sequence = sequence
        action_name = getattr(command.action, "name", str(command.action)).lower()
        return "cmd:{}:{}:{}".format(action_name, command.filename, sequence)

    @staticmethod
    def __command_corr_id(command: "Controller.Command", file: Optional[ModelFile] = None):
        if file is not None:
            return file.path_pair_id or file.file_id or command.filename
        return command.filename

    def begin_queue_ingress_trace(self) -> Optional[str]:
        """Start an explicitly enabled, request-local diagnostic join."""
        try:
            trace = getattr(self.__context, "breadcrumb_trace", None)
            explicit = getattr(trace, "is_explicitly_configured", None)
            if not callable(explicit) or explicit("queue.admission") is not True or \
                    not _breadcrumb_effectively_enabled(trace, "queue.admission", "info"):
                return None
            token = secrets.token_hex(16)
            self.record_queue_ingress_phase(token, "handler_enter")
            return token
        except BaseException:
            return None

    def record_queue_ingress_phase(self, token: object, phase: str, *, outcome: Optional[str] = None) -> None:
        """Record one bounded ingress boundary without exposing request identity."""
        try:
            if type(token) is not str or re.fullmatch(r"[0-9a-f]{32}", token) is None or \
                    phase not in {"handler_enter", "queue_put", "before_wait", "dequeued", "callback", "wait_return"}:
                return
            if phase == "callback" and outcome not in {"success", "failure"} or \
                    phase == "wait_return" and outcome not in {"success", "failure", "timeout", "unknown"}:
                return
            trace = getattr(self.__context, "breadcrumb_trace", None)
            explicit = getattr(trace, "is_explicitly_configured", None)
            if not callable(explicit) or explicit("queue.admission") is not True or \
                    not _breadcrumb_effectively_enabled(trace, "queue.admission", "info"):
                return
            now = time.monotonic_ns()
            if type(now) is not int or now < 0:
                return
            details = {
                "schema": "queue_ingress.v1", "phase": phase, "monotonic_ns": now,
            }
            if phase in {"callback", "wait_return"}:
                details["outcome"] = outcome
            trace.record("controller", "queue_ingress", details,
                stage="queue_ingress", category="queue.admission", level="info",
                event_type="diagnostic", corr_id="queue-ingress:" + token, trace_scope="flow")
        except BaseException:
            pass

    def command_timing_enabled(self) -> bool:
        """Return the existing INFO gate used for command timing breadcrumbs."""
        return _breadcrumb_effectively_enabled(
            getattr(self.__context, "breadcrumb_trace", None), "controller", "info",
        )

    @staticmethod
    def __command_timing_context(
            command: "Controller.Command", *, create: bool = False,
    ) -> Optional[dict[str, object]]:
        try:
            timing = getattr(command, "diagnostic_timing", None)
            if timing is None and create:
                timing = {key: None for key in _COMMAND_ADMISSION_TIMING_FIELDS}
                command.diagnostic_timing = timing
            elif create and isinstance(timing, dict) and set(timing) == {"handler_entry_ns", "handler_resolved_ns"}:
                supplied = timing
                timing = {key: None for key in _COMMAND_ADMISSION_TIMING_FIELDS}
                timing.update({
                    key: value if type(value) is int and value >= 0 else None
                    for key, value in supplied.items()
                })
                command.diagnostic_timing = timing
            if not isinstance(timing, dict) or len(timing) != len(_COMMAND_ADMISSION_TIMING_FIELDS) or \
                    any(key not in timing for key in _COMMAND_ADMISSION_TIMING_FIELDS):
                return None
            return timing
        except Exception:
            return None

    @staticmethod
    def __command_timing_stamp(
            timing: Optional[dict[str, object]], field_name: str,
    ) -> None:
        if timing is None:
            return
        try:
            timing[field_name] = Controller.__command_monotonic_ns()
        except BaseException:
            timing[field_name] = None

    @staticmethod
    def __command_monotonic_ns() -> Optional[int]:
        try:
            return time.monotonic_ns()
        except BaseException:
            return None

    @staticmethod
    def __command_timing_recorded(
            timing: Optional[dict[str, object]], message: str,
            started_ns: Optional[int],
    ) -> None:
        if timing is None:
            return
        try:
            completed_ns = Controller.__command_monotonic_ns()
            if started_ns is None or completed_ns is None:
                timing["previous_record_timing"] = ("unknown", None, None, None)
            else:
                timing["previous_record_timing"] = (
                    message, started_ns, completed_ns, max(0, completed_ns - started_ns),
                )
        except BaseException:
            try:
                timing["previous_record_timing"] = ("unknown", None, None, None)
            except BaseException:
                pass

    @staticmethod
    def __command_timing_recording_started(
            timing: Optional[dict[str, object]], message: str,
            started_ns: Optional[int],
    ) -> None:
        if timing is None:
            return
        try:
            timing["previous_record_timing"] = (
                message if started_ns is not None else "unknown", started_ns, None, None,
            )
        except BaseException:
            pass

    def __record_command_breadcrumb(self,
                                    command: "Controller.Command",
                                    message: str,
                                    details: dict[str, object],
                                    event_type: str = "state_transition",
                                    file: Optional[ModelFile] = None) -> None:
        timing = self.__command_timing_context(command)
        timing_correlation = (
            opaque_trace_correlation(command.flow_id)
            if timing is not None and isinstance(getattr(command, "flow_id", None), str)
            else delete_local_timing_correlation(command)
        )
        record_started_ns = None
        if timing is not None:
            try:
                details = dict(details)
                details["admission_timing"] = {
                    "schema": "command_admission_timing.v1",
                    "correlation": timing_correlation,
                    **dict(timing),
                }
            except Exception:
                record_started_ns = None
        if timing_correlation is not None and message in {"command_dispatched", "command_finished"}:
            details = dict(details)
            details["timing_correlation"] = timing_correlation
        queue_operation_flow = getattr(command, "queue_trace_flow_id", None)
        if (
            message in {"command_dispatched", "command_finished"}
            and getattr(command, "action", None) == self.Command.Action.QUEUE
            and isinstance(queue_operation_flow, str)
            and re.fullmatch(r"fractional-queue:[0-9a-f]{16}", queue_operation_flow)
        ):
            details = dict(details)
            details["queue_operation_flow"] = queue_operation_flow
        try:
            if timing is not None:
                record_started_ns = self.__command_monotonic_ns()
            self.__command_timing_recording_started(timing, message, record_started_ns)
            self.__record_breadcrumb(
                stage="command",
                message=message,
                details=details,
                event_type=event_type,
                file_id=file.file_id if file is not None else None,
                path_pair_id=file.path_pair_id if file is not None else None,
                path_pair_name=file.path_pair_name if file is not None else None,
                corr_id=self.__command_corr_id(command, file),
                flow_id=getattr(command, "flow_id", None),
            )
        finally:
            self.__command_timing_recorded(timing, message, record_started_ns)

    def __safe_command_queue_size(self):
        try:
            return self.__command_queue.qsize()
        except (NotImplementedError, AttributeError):
            return None

    def __trace_corr_id_from_files(self, files: Optional[Sequence[object]], fallback: str) -> str:
        if files is not None:
            for file in files:
                path_pair_id = getattr(file, "path_pair_id", None)
                if path_pair_id is not None:
                    return path_pair_id
                file_id = getattr(file, "file_id", None)
                if file_id is not None:
                    return file_id
        return fallback

    def __extract_status_matches_failed_result(
        self, status: ExtractStatus, failed_results: list[ExtractFailedResult]
    ) -> bool:
        status_file_id = getattr(status, "file_id", None)
        status_path_pair_id = getattr(status, "path_pair_id", None)
        for result in failed_results or []:
            result_file_id = getattr(result, "file_id", None)
            if status_file_id is not None and result_file_id is not None:
                if status_file_id == result_file_id:
                    return True
                continue

            result_path_pair_id = getattr(result, "path_pair_id", None)
            if status_path_pair_id is not None and result_path_pair_id is not None:
                if status_path_pair_id == result_path_pair_id and status.name == result.name:
                    return True
                continue

            if status_path_pair_id is None and result_path_pair_id is None and status.name == result.name:
                return True
        return False

    def __active_extracting_file_tuple(
        self, status: ExtractStatus
    ) -> tuple[str, Optional[str], Optional[str]]:
        path_pair_id = getattr(status, "path_pair_id", None)
        path_pair_name = getattr(status, "path_pair_name", None)
        if path_pair_name is None:
            path_pair = self.__get_path_pair(path_pair_id)
            path_pair_name = getattr(path_pair, "name", None)
        return status.name, path_pair_id, path_pair_name

    def __temp_diag(self, stage: str, file_id: Optional[str] = None, **payload: object) -> None:
        self.__record_breadcrumb(
            stage=stage,
            message=stage,
            details=payload,
            event_type="diagnostic",
            file_id=file_id,
            corr_id=file_id if file_id is not None else stage
        )
        if self.__temp_diag_file_id is None:
            return
        if file_id is not None and file_id != self.__temp_diag_file_id:
            return
        payload["stage"] = stage
        if file_id is not None:
            payload["file_id"] = file_id
        signature = json.dumps(payload, sort_keys=True, default=str)
        if signature == self.__temp_diag_last_signature:
            return
        self.__temp_diag_last_signature = signature
        print("TEMP_DIAG {}".format(signature), flush=True)

    def clear_extracted_marker(self, file: ModelFile) -> None:
        with self.__persist.state_transaction():
            self.__clear_extracted_marker_in_state_transaction(file)

    def __clear_extracted_marker_in_state_transaction(self, file: ModelFile) -> None:
        stale_extracted_file_names: set[str] = set()
        if file.file_id in self.__persist.extracted_file_names:
            stale_extracted_file_names.add(file.file_id)
        if not stale_extracted_file_names:
            return

        self.logger.info(
            "Removing stale extracted list entries for blocked auto-extract: {}".format(
                stale_extracted_file_names
            )
        )
        self.__persist.extracted_file_names.difference_update(stale_extracted_file_names)
        self.__model_builder.set_extracted_files(self.__persist.extracted_file_names)

    __safe_final_move_candidate = staticmethod(safe_local_candidate)

    __safe_recovery_staging_entry = staticmethod(safe_recovery_staging_entry)

    def __resolve_safe_final_move_paths(
            self, name: str, path_pair_id: Optional[str] = None) -> Optional[Tuple[str, str, str, str]]:
        if path_pair_id:
            staging_path = self.__get_staging_path(path_pair_id)
            path_pair = self.__get_path_pair(path_pair_id)
            final_path = path_pair.local_path if path_pair is not None else None
        else:
            staging_path = self.__staging_path
            final_path = self.__legacy_local_path

        if not staging_path or not final_path:
            self.logger.warning(
                "Failed to move '%s' from staging to final path: missing move root "
                "(path_pair_id=%s, staging_path=%s, final_path=%s)",
                name,
                path_pair_id,
                staging_path,
                final_path,
            )
            return None

        src = Controller.__safe_final_move_candidate(staging_path, name)
        dst = Controller.__safe_final_move_candidate(final_path, name)
        if src is None or dst is None:
            self.logger.warning("Rejected unsafe final move path")
            return None
        return staging_path, final_path, src, dst

    __safe_existing_directory = staticmethod(directory_merge.safe_existing_directory)

    __staging_collision_is_verified_equivalent = staticmethod(equivalent_leaf)

    def __merge_staging_directory_no_replace(
            self, src: str, dst: str, path_pair_id: Optional[str] = None,
            required_collision_sources: Optional[set[str]] = None,
            mutation_tracker: Optional[_MoveMutationTracker] = None,
            *, automatic_move_boundary: Optional[object] = None,
            retry_first_claim: _RetryFirstClaim | None = None,
            defer_merge_sync: bool = False,
            merge_resume: dict[str, tuple[str, ...]] | None = None,
    ) -> bool | placement_publication.MergedDirectorySync:
        """Publish missing descendants and retain every collision in staging.

        A split-root directory is expected after an interrupted portable
        publication.  Descendants are individually published through the
        existing no-clobber primitive; collided leaves are deliberately left
        at the staging pathname so a later scan/recovery cannot erase either
        authoritative final data or unresolved residue.
        """
        if not self.__safe_existing_directory(src) or not self.__safe_existing_directory(dst):
            raise OSError(errno.ELOOP, "directory merge encountered unsafe path")
        merge_sync = None
        if defer_merge_sync and self.__collision_lane_idle() and \
                getattr(self, "_Controller__collision_settlement", None) is None:
            merge_sync = placement_publication.MergedDirectorySync.bind(src, dst)
        placement_publication.reject_nested_mounts_or_reparse_points(src)
        scratch_reader = getattr(automatic_move_boundary, "active_scratch_directory", None)
        scratch = scratch_reader() if callable(scratch_reader) else None
        placement_publication.reject_nested_mounts_or_reparse_points(dst, ignored_private_directory=scratch if isinstance(scratch, str) else None)
        claim_before_settle = getattr(self, "_Controller__collision_compare_claim", None)
        settled_claim = self.__settle_collision_claim_for_tree(src, dst, mutation_tracker)
        if settled_claim == "equal" and required_collision_sources is not None and claim_before_settle is not None:
            required_collision_sources.discard(claim_before_settle.original)
        if settled_claim == "pending":
            self.__collision_merge_deferred = True
        elif settled_claim == "retry":
            self.__collision_merge_deferred = True
            return False
        elif settled_claim == "terminal" and claim_before_settle is self.__held_retry_move_claim():
            return False
        elif settled_claim == "failed":
            raise OSError(errno.EAGAIN, "collision claim could not be safely restored")
        if directory_merge.has_required_source(required_collision_sources, src, missing=True):
            return False
        children = merge_resume.get(src) if merge_resume is not None else None
        if children is None:
            active_claim = getattr(self, "_Controller__collision_compare_claim", None)
            children = directory_merge.recover_and_list_children(
                src, path_pair_id, active_claim, mutation_tracker, self.logger,
                claim_limit=_COLLISION_CLAIM_SCAN_LIMIT,
            )
            if children is None:
                return False
        for index, name in enumerate(children):
            source_child = directory_merge.safe_merge_child(src, name)
            destination_child = directory_merge.safe_merge_child(dst, name)
            if source_child is None or destination_child is None:
                raise OSError(errno.ELOOP, "directory merge child escapes root", name)
            active_claim = getattr(self, "_Controller__collision_compare_claim", None)
            if active_claim is not None and os.path.normcase(os.path.abspath(source_child)) == \
                    os.path.normcase(os.path.abspath(active_claim.private)):
                continue
            try:
                source_stat = os.lstat(source_child)
            except FileNotFoundError:
                # A source can be atomically claimed or externally replaced
                # after scandir; never act on the stale directory entry.
                if directory_merge.has_required_source(required_collision_sources, source_child):
                    return False
                continue
            try:
                destination_stat = os.lstat(destination_child)
            except FileNotFoundError:
                self.__publish_staging_no_replace(
                    source_child, destination_child, mutation_tracker, automatic_move_boundary,
                    retirement_journal_enabled=False,
                )
                continue
            if stat.S_ISDIR(source_stat.st_mode) and not stat.S_ISLNK(source_stat.st_mode) and \
                    stat.S_ISDIR(destination_stat.st_mode) and not stat.S_ISLNK(destination_stat.st_mode):
                nested_merge = self.__merge_staging_directory_no_replace(
                    source_child, destination_child, path_pair_id, required_collision_sources,
                    mutation_tracker, automatic_move_boundary=automatic_move_boundary,
                    retry_first_claim=retry_first_claim, defer_merge_sync=defer_merge_sync, merge_resume=merge_resume,
                )
                if isinstance(nested_merge, placement_publication.MergedDirectorySync):
                    # Preserve the original remaining entries and settle the removal before advancing.
                    resume_at = index + 1 if nested_merge.source == source_child else index
                    return replace(nested_merge, remaining_children=(
                        *nested_merge.remaining_children, (src, children[resume_at:]),
                    ))
                if not nested_merge and directory_merge.has_required_source(required_collision_sources, source_child):
                    return False
                continue
            if self.__staging_collision_is_verified_equivalent(source_stat, destination_stat):
                cached_outcome = self.__cached_collision_outcome(source_child, destination_child)
                if cached_outcome is not None:
                    continue
                if retry_first_claim is not None and self.__prepare_retry_first_claim(
                        retry_first_claim, source_child, destination_child, source_stat, destination_stat):
                    self.__collision_merge_deferred = True
                    return False
                outcome = self.__claim_and_compare_collision_leaf(
                    source_child, destination_child, path_pair_id, mutation_tracker,
                )
                if outcome == "pending":
                    self.__collision_merge_deferred = True
                    continue
                raise OSError(errno.EAGAIN, "collision claim could not be scheduled")
            # Non-equivalent file/type collisions are retained in staging.
            # A retry may still publish unrelated missing descendants, but
            # this root remains an actionable no-overwrite conflict.
        # Proof-mode retries may only remove the root once every required
        # collision leaf has been settled equal.  The set is reduced solely by
        # descriptor-level equal claim settlement above; keeping any path here
        # prevents an external disappearance between scandir and rmdir from
        # being mistaken for successful collision recovery.
        if directory_merge.has_required_source(required_collision_sources, src):
            return False
        if not directory_merge.remove_empty_stage(src, mutation_tracker):
            return False
        if merge_sync is not None and self.__collision_lane_idle():
            return merge_sync
        placement_publication.sync_directory_if_supported(os.path.dirname(src))
        placement_publication.sync_directory_if_supported(dst)
        return True

    def __collision_move_source_has_physical_proof(
            self, src: str, dst: str, file_id: str, required_sources: set[str] | None = None,
    ) -> bool:
        if required_sources is None:
            required_sources = self.__collision_move_required_sources(src, file_id)
        if required_sources is None:
            return False
        for source_leaf in required_sources:
            relative_path = os.path.relpath(source_leaf, src)
            if relative_path == ".":
                destination_leaf = dst
            else:
                destination_leaf = self.__safe_final_move_candidate(dst, relative_path)
            if destination_leaf is None:
                return False
            try:
                source_stat = os.lstat(source_leaf)
                destination_stat = os.lstat(destination_leaf)
            except OSError:
                if self.__completed_owned_collision_claim_matches(source_leaf, destination_leaf):
                    continue
                return False
            if not self.__staging_collision_is_verified_equivalent(source_stat, destination_stat):
                return False
        return True

    def __collision_move_relative_paths(self, file_id: str) -> tuple[str, ...] | None:
        collision_paths = getattr(self.__model_builder, "get_staging_collision_relative_paths", None)
        try:
            paths = collision_paths(file_id) if callable(collision_paths) else None
        except Exception:
            return None
        return paths if isinstance(paths, tuple) else None

    def __collision_move_required_sources(self, src: str, file_id: str) -> Optional[set[str]]:
        required_paths = self.__collision_move_relative_paths(file_id)
        if required_paths is None:
            return None
        required_sources: set[str] = set()
        for relative_path in required_paths:
            source_leaf = src if not relative_path else self.__safe_final_move_candidate(src, relative_path)
            if source_leaf is None:
                return None
            required_sources.add(source_leaf)
        claim = self.__completed_manual_retry_collision_claim(file_id)
        if claim is not None and path_is_within(claim.original, src):
            required_sources.add(claim.original)
        return required_sources or None

    def __completed_manual_retry_collision_claim(self, file_id: str) -> CollisionClaim | None:
        claim = getattr(self, "_Controller__collision_compare_claim", None)
        future = getattr(self, "_Controller__collision_compare_future", None)
        if claim is not None and claim is self.__held_retry_move_claim() and \
                claim.file_id == file_id and future is not None and future.done() and \
                getattr(self, "_Controller__collision_settlement", None) is None:
            return claim
        return None

    def __manual_retry_collision_paths(
            self, file: ModelFile, claim: CollisionClaim, *, native: bool = True,
    ) -> RetryCollisionPaths | None:
        if native:
            resolved = self.__resolve_safe_final_move_paths(file.full_path, file.path_pair_id)
            if resolved is None:
                return None
            _, _, source, final = resolved
        else:
            pair = self.__get_path_pair(file.path_pair_id)
            staging = self.__get_staging_path(file.path_pair_id)
            parts = move_path_parts(file.name)
            if not getattr(pair, "enabled", False) or not staging or not pair.local_path or not parts or len(parts) != 1:
                return None
            source, final = os.path.join(staging, *parts), os.path.join(pair.local_path, *parts)
        binding = RetryCollisionPaths.bind(source, final, claim, file.path_pair_id)
        if native and binding is not None and not binding.owns_claim(claim):
            return None
        return binding

    def __completed_owned_collision_claim_matches(self, source: str, destination: str) -> bool:
        claim = getattr(self, "_Controller__collision_compare_claim", None)
        future = getattr(self, "_Controller__collision_compare_future", None)
        if claim is None or future is None or not future.done() or \
                getattr(self, "_Controller__collision_settlement", None) is not None:
            return False
        claimed_source = claim.private
        sidecar_path = claim.sidecar
        return os.path.normcase(os.path.abspath(claim.original)) == os.path.normcase(os.path.abspath(source)) \
            and os.path.normcase(os.path.abspath(claim.destination)) == os.path.normcase(os.path.abspath(destination)) \
            and os.path.lexists(claimed_source) \
            and isinstance(sidecar_path, str) and os.path.lexists(sidecar_path)

    @staticmethod
    def __private_terminal_nofollow(path: str) -> dict[str, object]:
        try:
            value = os.lstat(path)
            return {"present": True, "device": str(value.st_dev), "inode": str(value.st_ino),
                    "mode": stat.S_IFMT(value.st_mode), "size": str(value.st_size)}
        except FileNotFoundError:
            return {"present": False}
        except OSError:
            return {"present": None}

    def __move_from_staging(
            self,
            name: str,
            path_pair_id: Optional[str] = None,
            require_collision_proof: bool = False,
            anchored_paths: Optional[Tuple[str, str, str, str]] = None,
            automatic_move_boundary: Optional[object] = None,
            *, retirement_journal_enabled: bool = True,
            retired_collision: RetiredRetryCollision | None = None,
            retry_first_claim: _RetryFirstClaim | None = None,
    ) -> MoveFromStagingResult:
        selected = _private_terminal_target()
        target = None
        capture = False
        operation = None
        try:
            target = ModelFile.build_file_id(name, path_pair_id) if selected is not None else None
            capture = selected is not None and selected[0] == target
            operation = secrets.token_hex(8) if capture else None
        except Exception:
            if selected is not None:
                _private_status_join_incomplete(self, selected[0], "terminal_move_begin")
        if capture:
            try:
                caller = sys._getframe(1).f_code.co_name
                owner = caller if caller in {"run_reserved_automatic_move", "_update_once_impl", "_finalize_staging_child",
                                             "__queue_collision_preflight", "__process_commands_impl"} else "other"
                _private_terminal_emit(self, target, "move_begin", {
                    "operation": operation, "owner": owner,
                    "automatic_boundary": automatic_move_boundary is not None,
                    "collision_proof": require_collision_proof,
                })
            except Exception:
                _private_status_join_incomplete(self, target, "terminal_move_begin")
        result = None
        returned = False
        terminal_paths: list[str] = []
        try:
            result = self.__move_from_staging_impl(
                name, path_pair_id, require_collision_proof, anchored_paths, automatic_move_boundary,
                retirement_journal_enabled=retirement_journal_enabled, terminal_operation=operation,
                terminal_paths=terminal_paths, retired_collision=retired_collision, retry_first_claim=retry_first_claim,
            )
            returned = True
            return result
        finally:
            if capture:
                try:
                    _private_terminal_emit(self, target, "move_result", {
                        "operation": operation, "result": getattr(result, "name", None),
                        "exception": not returned,
                        "source": self.__private_terminal_nofollow(terminal_paths[0]) if len(terminal_paths) == 2 else None,
                        "destination": self.__private_terminal_nofollow(terminal_paths[1]) if len(terminal_paths) == 2 else None,
                    })
                except Exception:
                    _private_status_join_incomplete(self, target, "terminal_move_result")

    def __move_from_staging_impl(
            self,
            name: str,
            path_pair_id: Optional[str] = None,
            require_collision_proof: bool = False,
            anchored_paths: Optional[Tuple[str, str, str, str]] = None,
            automatic_move_boundary: Optional[object] = None,
            *, retirement_journal_enabled: bool = True, terminal_operation: Optional[str] = None,
            terminal_paths: Optional[list[str]] = None,
            retired_collision: RetiredRetryCollision | None = None,
            retry_first_claim: _RetryFirstClaim | None = None,
    ) -> MoveFromStagingResult:
        if anchored_paths is None:
            resolved = self.__resolve_safe_final_move_paths(name, path_pair_id)
            if resolved is None:
                return Controller.MoveFromStagingResult.FAILED
            staging_path, final_path, src, dst = resolved
        else:
            staging_path, final_path, src, dst = anchored_paths
        native_owner = automatic_move_boundary.native_placement if isinstance(automatic_move_boundary, _ChildPublicationBoundary) else None
        native_children = self.__native_children
        if (native_owner is None and native_children.unresolved_root(path_pair_id, name)) or \
                self.__queue_collision_io_overlaps(src, dst) or \
                native_children.overlaps(src, dst, native_owner):
            return Controller.MoveFromStagingResult.DEFERRED

        if terminal_operation is not None:
            try:
                if terminal_paths is not None:
                    terminal_paths.extend((src, dst))
                _private_terminal_emit(self, ModelFile.build_file_id(name, path_pair_id), "move_identity_before", {
                    "operation": terminal_operation, "source": self.__private_terminal_nofollow(src),
                    "destination": self.__private_terminal_nofollow(dst),
                })
            except Exception:
                _private_status_join_incomplete(self, ModelFile.build_file_id(name, path_pair_id),
                                                "terminal_move_identity_before")

        trace_file_id = ModelFile.build_file_id(name, path_pair_id)
        required_collision_sources = None
        if require_collision_proof:
            if retired_collision is None:
                required_collision_sources = self.__collision_move_required_sources(src, trace_file_id)
            else:
                claim = retired_collision.claim
                if claim.file_id != trace_file_id or not path_is_within(claim.original, src) or \
                        not path_is_within(claim.destination, dst) or not collision_claim.retired_collision_is_current(claim):
                    return Controller.MoveFromStagingResult.DEFERRED
                required_collision_sources = set(retired_collision.required_sources)
            if required_collision_sources is None or not self.__collision_move_source_has_physical_proof(
                    src, dst, trace_file_id, required_collision_sources):
                self.logger.warning(
                    "Deferring collision retry of '%s': physical staging collision proof is unavailable",
                    name,
                )
                return Controller.MoveFromStagingResult.DEFERRED
        should_trace = self.__target_archive_trace_selector_matches_file(trace_file_id, name)
        if should_trace:
            self.__trace_target_archive_event("move_from_staging_attempt", {
                "file_id": trace_file_id,
                "file_name": name,
                "path_pair_id": path_pair_id,
                "staging_path": staging_path,
                "final_path": final_path,
                "source_path": src,
                "destination_path": dst,
                "source_exists": os.path.exists(src),
                "same_path": os.path.normcase(os.path.abspath(src)) == os.path.normcase(os.path.abspath(dst)),
            })
        manual_move = automatic_move_boundary if isinstance(automatic_move_boundary, _ManualRetryMove) else None
        pending_final = manual_move.pending_final_verification if manual_move is not None else None
        captured_stage = manual_move.captured_stage_placement(src, dst) if manual_move is not None else None
        native_scope = None
        native_directory = None
        if (retirement_journal_enabled and pending_final is None and path_pair_id is not None
                and isinstance(captured_stage, RetryStageRename) and captured_stage.directory_digest is not None
                and self.__retirement_config_path()):
            native_scope = NativeChildScope(path_pair_id, name)
            native_directory = self.__native_child_binding(native_scope, (staging_path, final_path, src, dst))
        mutation_tracker = pending_final.tracker if pending_final is not None else _MoveMutationTracker(
            trace_file_id, getattr(self.__context, "breadcrumb_trace", None),
        )
        journal_path, retirement_context = None, None
        native_only = getattr(automatic_move_boundary, "native_only", False) is True
        if retirement_journal_enabled and pending_final is None:
            try:
                journal_path, retirement_context = self.__retirement_binding(
                    name, path_pair_id, src, dst, (staging_path, final_path),
                )
                operation = partial(
                    placement_publication.settle_retirement_journal, src, dst, journal_path, retirement_context,
                    (staging_path, final_path), mutation_tracker,
                )
                result_holder = []
                if automatic_move_boundary is not None and retirement_journal.path_exists(journal_path):
                    if native_only:
                        return Controller.MoveFromStagingResult.DEFERRED
                    recovery_lane = (automatic_move_boundary.directory_recovery_attempt()
                                     if isinstance(automatic_move_boundary, _AutomaticMoveBoundary) else None)
                    if (path_pair_id is not None and recovery_lane is not None and os.path.basename(name) == name
                            and isinstance(self.__local_scan_process, ScannerProcess)):
                        recovery = self.__check_copy_retirement(
                            recovery_lane, name, path_pair_id, CopyRecoveryPaths(
                                source=src, final=dst, journal=journal_path, roots=(staging_path, final_path),
                                context=retirement_context,
                            ),
                            automatic_move_boundary.directory_recovery_source(),
                        )
                        if recovery is not None:
                            if recovery.published:
                                return Controller.MoveFromStagingResult.DEFERRED
                            operation = recovery.confirm
                    if automatic_move_boundary.publish_no_replace(lambda: result_holder.append(operation())) is not True:
                        return Controller.MoveFromStagingResult.DEFERRED
                    recovered = result_holder[0]
                else:
                    recovered = operation()
            except (OSError, ValueError, TypeError, KeyError):
                return Controller.MoveFromStagingResult.DEFERRED
            if recovered is not None:
                if recovered and mutation_tracker.published_regular_stat is not None and automatic_move_boundary is not None:
                    # Recovery already proved the final path. Fence any scan
                    # started before this recovered publication is observed.
                    token = None
                    finish = None
                    try:
                        updater = getattr(self, "_Controller__updater", None)
                        generation = getattr(self.__local_scan_process, "generation", None)
                        root_name = name.replace("\\", "/").split("/", 1)[0]
                        begin = getattr(updater, "begin_final_move_local_root_invalidation", None)
                        finish = getattr(updater, "finish_final_move_local_root_invalidation", None)
                        if callable(begin) and callable(finish) and type(generation) is int:
                            token = begin(root_name, path_pair_id, generation)
                            if type(token) is int:
                                automatic_move_boundary.bind_move_invalidation(path_pair_id, root_name, generation, token)
                                completed = datetime.now()
                                finish(root_name, path_pair_id, token, True, completed)
                                automatic_move_boundary.record_final_publication(
                                    mutation_tracker.published_regular_stat, completed, recovered=True)
                    except Exception:
                        # Cancel only an optional fence that is still pending;
                        # never remove one that may already have committed.
                        try:
                            accumulator = getattr(self, "_Controller__progressive_local_scan_state", None)
                            fences = getattr(accumulator, "_ProgressiveScanAccumulator__move_invalidations_by_root", {})
                            entry = fences.get((path_pair_id, root_name), {}).get(token)
                            if type(token) is int and callable(finish) and isinstance(entry, tuple) and entry[1] == "pending":
                                finish(root_name, path_pair_id, token, False)
                        except Exception:
                            pass
                return Controller.MoveFromStagingResult.COMPLETED if recovered else Controller.MoveFromStagingResult.DEFERRED
            if not native_only:
                self.__cleanup_empty_retired_source_claims(os.path.dirname(src))
        if not (pending_final is not None and pending_final.retiring) and not os.path.exists(src):
            if pending_final is not None:
                return Controller.MoveFromStagingResult.DEFERRED
            if require_collision_proof:
                if retired_collision is not None:
                    return Controller.MoveFromStagingResult.ALREADY_COMPLETED \
                        if retired_collision.claim.original == src else Controller.MoveFromStagingResult.DEFERRED
                if self.__completed_owned_collision_claim_matches(src, dst):
                    settled_claim = self.__settle_collision_claim_for_tree(src, dst)
                    if settled_claim == "equal":
                        return Controller.MoveFromStagingResult.ALREADY_COMPLETED
                    if settled_claim == "terminal":
                        return Controller.MoveFromStagingResult.CONFLICT
                return Controller.MoveFromStagingResult.DEFERRED
            destination_exists = os.path.exists(dst)
            if not destination_exists:
                self.logger.warning(
                    "Failed to move '%s' from staging '%s' to '%s': source does not exist",
                    name,
                    staging_path,
                    final_path,
                )
            if should_trace:
                self.__trace_target_archive_event("move_from_staging_result", {
                    "file_id": trace_file_id,
                    "file_name": name,
                    "result": "missing_source",
                    "destination_exists": destination_exists,
                })
            return Controller.MoveFromStagingResult.ALREADY_COMPLETED if destination_exists \
                else Controller.MoveFromStagingResult.FAILED
        if os.path.normcase(os.path.abspath(src)) == os.path.normcase(os.path.abspath(dst)):
            if should_trace:
                self.__trace_target_archive_event("move_from_staging_result", {
                    "file_id": trace_file_id,
                    "file_name": name,
                    "result": "same_path",
                })
            return Controller.MoveFromStagingResult.NO_MOVE_APPLICABLE
        local_root_invalidation: Optional[tuple[str, int]] = None
        directory_admission_current = None
        move_completed_at: Optional[datetime] = None
        if pending_final is None:
            mutation_tracker.retirement_journal_path = journal_path
            mutation_tracker.retirement_context = retirement_context
        try:
            # Re-resolve immediately before the mutation to narrow the window
            # for a path component to be replaced with a symlink.
            if anchored_paths is None:
                current = self.__resolve_safe_final_move_paths(name, path_pair_id)
                if current is None or current[2:] != (src, dst):
                    return Controller.MoveFromStagingResult.FAILED
            if pending_final is None and (retry_first_claim is not None or retired_collision is not None) and \
                    self.__safe_existing_directory(src) and self.__safe_existing_directory(dst):
                if (
                        retry_first_claim is not None and required_collision_sources and sys.platform.startswith("linux") and
                        self.__prepare_next_retry_merge_claim(retry_first_claim, src, dst, required_collision_sources)
                ) or (
                        retired_collision is not None and
                        self.__start_retired_empty_retry_merge(src, dst, mutation_tracker, retired_collision)
                ):
                    return Controller.MoveFromStagingResult.DEFERRED
            # The publisher rechecks captured Stage evidence before mutation.
            if (pending_final is None and captured_stage is None
                    and self.__source_has_lftp_temp_artifact(staging_path, src, trace_file_id)):
                self.logger.warning(
                    "Deferring move of '%s' from staging '%s' to '%s': staging source still has an lftp temp artifact",
                    name, staging_path, final_path,
                )
                if should_trace:
                    self.__trace_target_archive_event("move_from_staging_result", {
                        "file_id": trace_file_id,
                        "file_name": name,
                        "result": "deferred_temp_files",
                    })
                return Controller.MoveFromStagingResult.DEFERRED
            if anchored_paths is None and not self.__ensure_safe_final_move_parent(final_path, name):
                return Controller.MoveFromStagingResult.FAILED
            if native_scope is not None and native_directory is not None:
                assert manual_move is not None and isinstance(captured_stage, RetryStageRename)
                if native_owner is None:
                    if not manual_move.run_if_scope_current():
                        return Controller.MoveFromStagingResult.DEFERRED
                    move = NativeChildPlacement(native_directory)
                    manual_move.prepare_native_directory(move, captured_stage)
                    if manual_move.native_placement is move:
                        native_children.register(NativeChildAttempt(native_scope, move))
                    return Controller.MoveFromStagingResult.DEFERRED
                if native_owner.binding != native_directory:
                    return Controller.MoveFromStagingResult.DEFERRED
                native_step = native_owner.poll_directory_admission()
                if native_step is NativeChildStep.WAITING:
                    manual_move.waiting_for_copy = True
                    return Controller.MoveFromStagingResult.DEFERRED
                if native_step not in (NativeChildStep.PREPARED, NativeChildStep.FALLBACK):
                    return Controller.MoveFromStagingResult.DEFERRED
            local_generation = getattr(self.__local_scan_process, "generation", None)
            updater = getattr(self, "_Controller__updater", None)
            invalidate = getattr(updater, "begin_final_move_local_root_invalidation", None)
            root_name = name.replace("\\", "/").split("/", 1)[0]
            if pending_final is not None:
                local_root_invalidation = pending_final.invalidation
                pending_final.invalidation = None
            elif callable(invalidate) and isinstance(local_generation, int) and root_name:
                token = invalidate(root_name, path_pair_id, local_generation)
                if isinstance(token, int):
                    local_root_invalidation = (root_name, token)
                    bind_invalidation = getattr(automatic_move_boundary, "bind_move_invalidation", None)
                    if callable(bind_invalidation):
                        bind_invalidation(path_pair_id, root_name, local_generation, token)
            if pending_final is not None:
                manual_move.settle_final_verification(src, dst)
            elif self.__safe_existing_directory(src) and self.__safe_existing_directory(dst):
                if isinstance(automatic_move_boundary, _ManualRetryMove):
                    # The accepted route owns an absent destination. Leave a
                    # newly appeared tree for normal collision admission.
                    return Controller.MoveFromStagingResult.DEFERRED
                self.__collision_merge_deferred = False
                receipt = retired_collision.merge_receipt if retired_collision is not None else None
                merged = self.__merge_staging_directory_no_replace(
                        src, dst, path_pair_id, required_collision_sources, mutation_tracker,
                        automatic_move_boundary=automatic_move_boundary, retry_first_claim=retry_first_claim,
                        defer_merge_sync=retired_collision is not None and local_root_invalidation is not None,
                        merge_resume=dict(receipt.remaining_children) if receipt is not None else None,
                )
                if not merged:
                    if self.__collision_merge_deferred:
                        return Controller.MoveFromStagingResult.DEFERRED
                    return Controller.MoveFromStagingResult.CONFLICT
                if isinstance(merged, placement_publication.MergedDirectorySync):
                    assert retired_collision is not None and local_root_invalidation is not None
                    scope = RetryCollisionSettlement(
                        root=root_name, pair_id=retired_collision.authority.target.pair_id,
                        scanner=self.__local_scan_process, invalidation=local_root_invalidation[1],
                        tracker=mutation_tracker, command=None, retired=retired_collision, merge_sync=merged,
                    )
                    if not self.__start_collision_terminal(retired_collision.claim, scope):
                        raise OSError(errno.EAGAIN, "could not settle retry merge durability")
                    local_root_invalidation = None
                    return Controller.MoveFromStagingResult.DEFERRED
            elif require_collision_proof and self.__staging_collision_is_verified_equivalent(
                    os.lstat(src), os.lstat(dst),
            ):
                cached_outcome = self.__cached_collision_outcome(src, dst)
                if cached_outcome is not None:
                    return Controller.MoveFromStagingResult.CONFLICT
                outcome = self.__claim_and_compare_collision_leaf(
                    src, dst, path_pair_id, mutation_tracker,
                )
                if outcome == "pending":
                    return Controller.MoveFromStagingResult.DEFERRED
                return Controller.MoveFromStagingResult.FAILED
            else:
                self.__publish_staging_no_replace(
                    src, dst, mutation_tracker, automatic_move_boundary,
                    retirement_journal_enabled=retirement_journal_enabled,
                    retirement_roots=(staging_path, final_path),
                    **({"native_directory": native_owner} if native_directory is not None else {}),
                )
                # The production primitive marks at each physical mutation;
                # retaining this successful-return mark keeps lightweight
                # adapters/mocks equally conservative.
                mutation_tracker.mutated()
            # Reaching this point means the complete file publication or
            # directory merge returned successfully. Finish the exact token
            # before force_scan can admit a scan whose start follows the move.
            move_completed_at = datetime.now()
            if local_root_invalidation is not None:
                finish = getattr(
                    getattr(self, "_Controller__updater", None),
                    "finish_final_move_local_root_invalidation",
                    None,
                )
                if callable(finish):
                    invalidated_root, invalidation_token = local_root_invalidation
                    finish(
                        invalidated_root, path_pair_id, invalidation_token, True, move_completed_at,
                    )
                    local_root_invalidation = None
            record_publication = getattr(automatic_move_boundary, "record_final_publication", None)
            if callable(record_publication):
                try:
                    folder = mutation_tracker.published_directory
                    if folder is not None and folder[0] == dst:
                        record_publication(folder[1], move_completed_at, directory_manifest=folder[2])
                    else:
                        record_publication(mutation_tracker.published_regular_stat, move_completed_at)
                except Exception:
                    pass
            scan_deferred = isinstance(automatic_move_boundary, _ChildPublicationBoundary) and \
                automatic_move_boundary.defer_completed_scan()
            self.logger.info("Moved '%s' from staging '%s' to '%s'", name, staging_path, final_path)
            breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
            trace_enabled = _breadcrumb_effectively_enabled(breadcrumb_trace, "controller", "info")
            if trace_enabled:
                try:
                    self.__record_breadcrumb(
                        stage="lifecycle",
                        message="final_move_before_local_scan",
                        details={
                            "scanner_side": "local",
                            "targeted": path_pair_id is not None,
                            "scan_deferred": scan_deferred,
                            "monotonic_ms": int(time.monotonic_ns() / 1_000_000),
                        },
                        event_type="diagnostic",
                        corr_id=opaque_trace_correlation(trace_file_id),
                        trace_scope="flow",
                    )
                except Exception:
                    self.logger.debug("Ignoring final-move lifecycle breadcrumb failure", exc_info=True)
            if should_trace:
                self.__trace_target_archive_event("move_from_staging_result", {
                    "file_id": trace_file_id,
                    "file_name": name,
                    "result": "moved",
                })
            if not scan_deferred:
                if path_pair_id is None:
                    force_scan_with_caller(self.__local_scan_process, caller="final_move")
                else:
                    force_scan_with_caller(self.__local_scan_process, path_pair_id, caller="final_move")
            return Controller.MoveFromStagingResult.COMPLETED
        except placement_publication.NativeDirectorySettlementDeferred as continuation:
            assert manual_move is not None
            manual_move.directory_settlement_pending = True
            if continuation.used_owned_reservation:
                directory_admission_current = manual_move.native_directory_admission_current
            return Controller.MoveFromStagingResult.DEFERRED
        except placement_publication.NativeDirectoryFallbackDeferred:
            assert manual_move is not None
            manual_move.waiting_for_copy = True
            return Controller.MoveFromStagingResult.DEFERRED
        except placement_publication.NativeChildMoveDeferred as continuation:
            assert isinstance(automatic_move_boundary, _ChildPublicationBoundary)
            automatic_move_boundary.native_continuation = continuation.with_traceback(None)
            if continuation.step in (placement_publication.NativeChildPublishStep.RENAME,
                                     placement_publication.NativeChildPublishStep.SETTLE) and local_root_invalidation is not None:
                automatic_move_boundary.native_sync_invalidation = local_root_invalidation[1]
                local_root_invalidation = None
            return Controller.MoveFromStagingResult.DEFERRED
        except _MovePublicationDeferred:
            if manual_move is not None and manual_move.pending_final_verification is not None:
                manual_move.pending_final_verification.invalidation = local_root_invalidation
                local_root_invalidation = None
            if should_trace:
                self.__trace_target_archive_event("move_from_staging_result", {
                    "file_id": trace_file_id,
                    "file_name": name,
                    "result": "deferred_before_publication",
                })
            return Controller.MoveFromStagingResult.DEFERRED
        except FileExistsError as error:
            self.logger.warning(
                "Refusing to overwrite existing final target for '%s': %s",
                name,
                error,
            )
            if should_trace:
                self.__trace_target_archive_event("move_from_staging_result", {
                    "file_id": trace_file_id,
                    "file_name": name,
                    "result": "destination_conflict",
                    "error": str(error),
                })
            return Controller.MoveFromStagingResult.CONFLICT
        except OSError as error:
            self.logger.warning(
                "Failed to move '%s' from staging '%s' to '%s': %s",
                name,
                staging_path,
                final_path,
                error
            )
            if should_trace:
                self.__trace_target_archive_event("move_from_staging_result", {
                    "file_id": trace_file_id,
                    "file_name": name,
                    "result": "failed",
                    "error": str(error),
                })
            return Controller.MoveFromStagingResult.FAILED
        finally:
            if manual_move is not None and manual_move.directory_settlement_pending:
                assert native_owner is not None and native_scope is not None
                attempt = native_children.find(native_scope.file_id)
                assert attempt is not None and attempt.placement is native_owner
                native_owner.mark_directory_renamed()
                attempt.directory_command = manual_move.command
                attempt.directory_admission_current = directory_admission_current
                scanner = self.__local_scan_process
                if local_root_invalidation is not None and isinstance(scanner, ScannerProcess):
                    attempt.fence = NativeChildScanFence(scanner, scanner.session_token, local_root_invalidation[1])
                    local_root_invalidation = None
            if local_root_invalidation is not None:
                finish = getattr(
                    getattr(self, "_Controller__updater", None),
                    "finish_final_move_local_root_invalidation",
                    None,
                )
                if callable(finish):
                    finish(
                        local_root_invalidation[0], path_pair_id, local_root_invalidation[1],
                        mutation_tracker.outcome != _MoveMutationOutcome.NO_MUTATION,
                    )

    @staticmethod
    def __ensure_safe_final_move_parent(final_root: str, name: str) -> bool:
        """Create only contained final parents, rejecting link substitution."""
        current = final_root
        try:
            for part in name.replace("\\", "/").split("/")[:-1]:
                if not part or part in (".", ".."):
                    return False
                current = os.path.join(current, part)
                try:
                    entry = os.lstat(current)
                except FileNotFoundError:
                    os.mkdir(current)
                    entry = os.lstat(current)
                if not stat.S_ISDIR(entry.st_mode) or stat.S_ISLNK(entry.st_mode):
                    return False
            return True
        except OSError:
            return False
    def __retirement_config_path(self) -> Optional[str]:
        return getattr(self.__context.config, "file_path", None)

    def __retirement_remote_path(self, path_pair_id: Optional[str]) -> Optional[str]:
        pair = self.__get_path_pair(path_pair_id)
        return getattr(pair, "remote_path", None) if pair is not None else getattr(self, "_Controller__legacy_remote_path", None)

    def __retirement_binding(
            self, name: str, path_pair_id: Optional[str], src: str, dst: str,
            retirement_roots: tuple[str, str]) -> tuple[str, list]:
        file_id = ModelFile.build_file_id(name, path_pair_id)
        path = retirement_journal.marker_path(self.__retirement_config_path(), file_id, src)
        context = retirement_journal.placement_context(file_id, self.__retirement_remote_path(path_pair_id),
                                                       src, dst, retirement_roots)
        return path, context

    def __check_copy_retirement(
            self, lane: MoveCopyAttempt, name: str, pair_id: str, paths: CopyRecoveryPaths,
            publication_source: CopyRecoverySource | None,
    ) -> retirement_journal.PreparedCopyRecovery | None:
        scope = PlacementCommandScope.retry(name, pair_id, retry_root_logical_scopes(name, *paths.roots))
        fence = self._placement_fence(scope)
        file_id = fence.child_id
        idle_statuses = self.__last_lftp_statuses
        scanner = self.__local_scan_process
        scanner_session = scanner.session_token
        peers = tuple(root for key, pair in self.__path_pairs_by_id.items() if key != pair_id and pair.enabled
                      for root in (self.__get_staging_path(key), pair.local_path))
        resume_path = getattr(self, "_Controller__persist_controller_path", None)
        saved = self.__persist.folder_resume_intents.get(file_id)
        saved_intent = CopyRecoverySavedIntent(resume_path, saved) if resume_path is not None and saved is not None else None
        if self.__has_copy_recovery_resume_owner(scope, except_saved_id=file_id if saved_intent is not None else None):
            publication_source = None
        if publication_source is None:
            saved_intent = None
        remote_scanner = self.__remote_scan_process
        remote_session = remote_scanner.session_token
        tokens = self.__scan_authority_tokens
        scan_receipt = tuple(tokens[side].get(pair_id) for side in ("local", "remote"))

        def layout_is_disjoint() -> bool:
            return retry_root_layout_is_disjoint(name, *paths.roots, peers, self.__linux_mountinfo_roots())

        def current(controls: Optional[_PlacementControls]) -> bool:
            if controls is None:
                raise retirement_journal.CopyRecoveryPermitUnavailable(errno.EAGAIN, "copy recovery permit busy")
            return (len(controls.queued) <= 64 and fence.is_current()
                    and not controls.stopped(name, pair_id) and not controls.overlaps(scope)
                    and self.__lftp_idle_status_authoritative and self.__last_lftp_statuses is idle_statuses
                    and self.__local_scan_process is scanner and scanner.session_token == scanner_session)

        def accept(proof: retirement_journal.PreparedCopyRecovery) -> bool:
            with self.__try_placement_commit() as controls:
                return current(controls) and proof.namespace_is_current()

        @contextmanager
        def commit(proof: retirement_journal.PreparedCopyRecovery, install: Callable[[], None]) -> Iterator[None]:
            with self.__try_placement_commit() as controls:
                if (not current(controls) or not proof.namespace_is_current()
                        or (saved_intent is not None and not self.__copy_recovery_resume_is_current(scope, file_id, saved_intent))):
                    raise OSError(errno.EAGAIN, "copy recovery authority changed", paths.journal)
                reservations = self.__move_attempt_reservations
                if file_id in reservations or any(
                        self.__move_scope_overlaps(scope, other) or self.__move_scope_overlaps(owner, file_id)
                        for other, owner in reservations.items()):
                    raise retirement_journal.CopyRecoveryPermitUnavailable(errno.EAGAIN, "copy recovery path owned", paths.journal)
                install()
                reservations[file_id] = scope
            try:
                yield
            finally:
                self._release_move_attempt(file_id, scope)

        def publish(proof: retirement_journal.PreparedCopyRecovery, revoke: Callable[[], bool] | None) -> bool:
            assert publication_source is not None
            with self.__try_placement_commit() as controls:
                return (controls is not None and current(controls) and self.__remote_scan_process is remote_scanner
                        and remote_scanner.session_token == remote_session
                        and tuple(self.__scan_authority_tokens[side].get(pair_id) for side in ("local", "remote")) == scan_receipt
                        and lane.available() and proof.namespace_is_current()
                        and self.__commit_automatic_copy_recovery(fence, controls, publication_source, paths,
                                                                  saved_intent, revoke))

        binding = (paths, fence.refresh_generation, fence.lifecycle_epochs,
                   (id(idle_statuses), idle_statuses), scanner_session, remote_session, scan_receipt,
                   publication_source, saved_intent)

        def proof_is_current() -> bool:
            return (fence.is_current() and self.__local_scan_process is scanner and scanner.session_token == scanner_session
                    and self.__remote_scan_process is remote_scanner and remote_scanner.session_token == remote_session)

        return self.__settled_copies.check(
            lane, binding, paths, accept, commit, layout_is_disjoint, publish if publication_source is not None else None,
            proof_is_current=proof_is_current, saved_intent=saved_intent, persist=self.__persist, file_id=file_id,
        )

    @property
    def __settled_copies(self) -> SettledCopyRecovery:
        owner = getattr(self, "_Controller__settled_copy_recovery", None)
        if owner is None:
            self.__settled_copy_recovery = owner = SettledCopyRecovery()
        return owner

    def __commit_automatic_copy_recovery(
            self, fence: _PlacementFence, controls: _PlacementControls, publication_source: CopyRecoverySource,
            paths: CopyRecoveryPaths, saved_intent: CopyRecoverySavedIntent | None = None,
            revoke: Callable[[], bool] | None = None,
    ) -> bool:
        """Commit the exact no-payload result. The ordinary Controller turn projects it."""
        file_id, scope, persist = fence.child_id, fence.scope, self.__persist
        if ((saved_intent is None) != (revoke is None)
                or scope.pair_id in self.__path_pair_relocation_reservations
                or not self.__copy_recovery_resume_is_current(scope, file_id, saved_intent)
                or self.__native_children.unresolved_root(scope.pair_id, scope.root)
                or self.__native_children.overlaps_bound_paths(paths.source, paths.final)
                or any(scope.overlaps_path(other) or self.__move_scope_overlaps(owner, file_id)
                       for other, owner in self.__move_attempt_reservations.items())):
            return False
        if not self.__model_lock.acquire(blocking=False):
            return False
        try:
            published, job = self.__model.published_file_with_job_identity(file_id)
            if published is None or not publication_source.matches(published, job):
                return False
            if any(scope.overlaps_path(value) for value in self.__path_pair_busy_file_ids_locked(
                    scope.pair_id, ignored_pending_completion_file_id=file_id,
                    ignored_deferred_move_file_id=file_id, publication_controls=controls,
            )):
                return False
            return self.__settled_copies.commit(persist, fence, self._download_timestamp_clock, revoke)
        finally:
            self.__model_lock.release()

    def __copy_recovery_resume_is_current(
            self, scope: PlacementCommandScope, file_id: str, saved_intent: CopyRecoverySavedIntent | None,
    ) -> bool:
        return (self.__persist.folder_resume_intents.get(file_id) == (saved_intent.identity if saved_intent else None)
                and (saved_intent is None or self.__persist_controller_path == saved_intent.path)
                and not self.__has_copy_recovery_resume_owner(scope, except_saved_id=file_id if saved_intent is not None else None))

    def __has_copy_recovery_resume_owner(self, scope: PlacementCommandScope, *, except_saved_id: str | None = None) -> bool:
        if any(file_id != except_saved_id and scope.overlaps_path(file_id)
               for file_id in self.__persist.folder_resume_intents):
            return True
        if except_saved_id is not None:
            updater = getattr(self, "_Controller__updater", None)
            if isinstance(updater, ModelUpdater) and updater.startup_stage_reads.pending_folder(except_saved_id) is not None:
                return True
        pending = getattr(self, "_Controller__pending_folder_queue_writes", {})
        return any(scope.overlaps_path(file_id) for file_id in pending) or (
            except_saved_id is not None and (
                any(scope.overlaps_path(file_id) for file_id in self.__startup_recovery_owners)
                or any(scope.overlaps_path(file_id) for file_id in self.__deferred_queue_intents)
                or any(operation.action != "status" and scope.overlaps_path(operation.file_id)
                       for operation in self.__lftp_owner.operations())
            )
        )

    def __project_automatic_copy_recoveries(self, publications: list[Callable[[], None]]) -> None:
        owner = self.__settled_copies
        if not owner.projection_due:
            return
        with self.__work_state_lock, self.__model_lock:
            with self.__path_pair_refresh_lock:
                projections = owner.take_projection(self.__persist)
            for projection in projections:
                fence = projection.fence
                file_id = fence.child_id
                try:
                    file = self.__model.get_file(file_id)
                except ModelError:
                    file = ModelFile(fence.scope.root, True)
                    file.path_pair_id = fence.scope.pair_id
                self._clear_move_retry_state(file_id, clear_failure_marker=False)
                ModelUpdater._clear_pending_completion_progress_floor(self, file_id)
                if projection.retired_saved_intent and not self.__has_copy_recovery_resume_owner(fence.scope):
                    self.__retire_startup_folder_presentation(file_id)
                self.__project_completed_placement(
                    file, MoveFromStagingResult.COMPLETED, history=_PlacementHistory.PROJECT, request_scans=False,
                )
                publications.append(partial(self.__wake_native_active_scan, self.__active_scan_process))

    def _has_retirement_journal(self, name: str, path_pair_id: Optional[str] = None) -> bool:
        resolved = self.__resolve_safe_final_move_paths(name, path_pair_id)
        if resolved is None:
            return False
        path, _context = self.__retirement_binding(name, path_pair_id, resolved[2], resolved[3], resolved[:2])
        return retirement_journal.path_exists(path)

    def _settled_regular_retirement_final_outcome(
            self, name: str, path_pair_id: Optional[str], size: int, scanned_final_mtime_ns: Optional[int],
    ) -> Optional[bool]:
        try:
            resolved = self.__resolve_safe_final_move_paths(name, path_pair_id)
            if resolved is None:
                return None
            roots, (src, dst) = resolved[:2], resolved[2:]
            path, context = self.__retirement_binding(name, path_pair_id, src, dst, roots)
            return retirement_journal.settled_regular_final(src, dst, path, context, roots, size, scanned_final_mtime_ns)
        except (OSError, ValueError, TypeError, KeyError, AttributeError):
            return None

    def _retirement_journal_names(self, *, max_entries=None):
        return retirement_journal.names(self.__retirement_config_path(), max_entries=max_entries)

    def _retirement_recovery_from_names(self, model, keys):
        """Classify a single inventory against the exact candidate model."""
        if keys is None:
            return None
        if not keys:
            return set()
        return {file_id for file_id in model.get_file_ids()
                if retirement_journal.marker_name(file_id) in keys
                and file_id not in self.__persist.final_move_succeeded_file_names}

    def _retirement_recovery_file_ids(self, model: object) -> Optional[set[str]]:
        """Discover keyed journals independently of staging scan presence."""
        return self._retirement_recovery_from_names(model, self._retirement_journal_names())

    def __native_child_binding(
            self, scope: NativeChildScope, paths: tuple[str, str, str, str],
    ) -> retirement_journal.NativeRenameBinding:
        config_path = self.__retirement_config_path()
        assert config_path
        return scope.bind(config_path, self.__retirement_remote_path(scope.pair_id), paths)

    @property
    def __native_children(self) -> NativeChildRecovery[_NativeChildAuthority]:
        owner = getattr(self, "_Controller__native_child_recovery", None)
        if owner is None:
            self.__native_child_recovery = owner = NativeChildRecovery[_NativeChildAuthority](self.wake_process)
        return owner

    def __native_child_io_blocks_file(self, file: ModelFile, ignore: NativeChildPlacement | None = None) -> bool:
        owner = self.__native_children
        if owner.unresolved_root(file.path_pair_id, file.full_path, ignore=ignore):
            return True
        if not owner.has_attempts():
            return False
        paths = self.__resolve_safe_final_move_paths(file.full_path, file.path_pair_id)
        return paths is not None and owner.overlaps(paths[2], paths[3], ignore)

    def _guard_native_child_local_scan(self, scanner: ScannerProcess, events: list) -> list:
        owner = self.__native_children
        if owner.withhold_local_scan():
            return []
        if not owner.has_damage_fences():
            return events
        session = scanner.session_token
        for root, token in owner.expired_damage_fences(scanner, session):
            self.__updater.finish_final_move_local_root_invalidation(root.name, root.pair_id, token, False)
        roots = (DamagedNativeRoot(file.path_pair_id, file.name) for event in events for file in event.files)
        for root in owner.unfenced_damage(roots):
            token = self.__updater.begin_final_move_local_root_invalidation(root.name, root.pair_id, scanner.generation)
            if token is not None:
                owner.install_damage_fence(root, NativeChildScanFence(scanner, session, token))
        return events

    def __recover_native_child_renames(self, publications: list[Callable[[], None]] | None = None) -> None:
        owner = self.__native_children
        pairs = getattr(self, "_Controller__path_pairs_by_id", {})
        configured_roots = tuple((pair_id, self.__get_staging_path(pair_id), pair.local_path)
                                 for pair_id, pair in pairs.items())
        change = owner.refresh_inventory(self.__retirement_config_path(), time.monotonic(), configured_roots)
        if change is NativeChildInventoryChange.UNAVAILABLE:
            self.logger.warning("Native child journal inventory is unavailable; local scans will wait")
        if change is NativeChildInventoryChange.DAMAGED:
            self.logger.warning("A native child receipt is unreadable or conflicts with its owner; its root scan is withheld")
        scanner = self.__local_scan_process
        if not isinstance(scanner, ScannerProcess):
            return
        if not owner.poll_rescan(scanner, time.monotonic()):
            self.logger.warning("Could not request the post-retirement child scan")
        if not owner.has_attempts():
            return
        session = scanner.session_token
        with self.__work_state_lock:
            for file_id, attempt in owner.snapshot():
                scope = attempt.scope
                if attempt.placement.directory_admitting:
                    continue
                if not attempt.preparing() and not getattr(self.__get_path_pair(scope.pair_id), "enabled", False):
                    self.__reply_to_native_directory(
                        attempt, CommandReply("Move retry is temporarily unavailable", 409),
                    )
                    continue
                if attempt.needs_fence(scanner, session):
                    if attempt.fence is not None and attempt.fence.token is not None:
                        self.__updater.finish_final_move_local_root_invalidation(
                            scope.root, scope.pair_id, attempt.fence.token, False,
                        )
                    accumulator = getattr(self, "_Controller__progressive_local_scan_state", None)
                    if accumulator is not None:
                        accumulator.set_session_token(session)
                    token = self.__updater.begin_final_move_local_root_invalidation(scope.root, scope.pair_id, scanner.generation)
                    attempt.fence = NativeChildScanFence(scanner, session, token)
                    attempt.retry_at = 0.0
                if time.monotonic() < attempt.retry_at:
                    continue
                try:
                    result = self.__advance_native_child_rename(file_id, attempt, publications)
                except (OSError, ValueError, TypeError, KeyError):
                    result = NativeChildStep.RETRY
                if result is NativeChildStep.WAITING:
                    continue
                if result is NativeChildStep.SUPERSEDED:
                    self.__reply_to_native_directory(
                        attempt, CommandReply("Move retry is temporarily unavailable", 409),
                    )
                    attempt.retry(time.monotonic())
                    continue
                if result is NativeChildStep.RETRY:
                    self.__reply_to_native_directory(attempt, CommandReply("Final move failed", 500))
                    if attempt.retry(time.monotonic()):
                        self.logger.warning("Automatic child retirement awaits verified custody")
                    continue
                if (result in (NativeChildStep.HANDOFF_UNCONFIRMED, NativeChildStep.HANDOFF_SUPERSEDED)
                        and attempt.publication_projection_due and not attempt.publication_confirmed):
                    # Leave the live path to the next scoped Local scan.
                    self.__persist.final_move_succeeded_file_names.discard(file_id)
                    if attempt.provisional_child_download:
                        self.__persist.downloaded_file_names.discard(file_id)
                owner.release(file_id)
                if attempt.reservation is not None:
                    self._release_move_attempt(file_id, attempt.reservation)
                completed = result is NativeChildStep.COMPLETED
                if result is NativeChildStep.HANDOFF_SUPERSEDED:
                    self.__reply_to_native_directory(
                        attempt, CommandReply("Move retry is temporarily unavailable", 409),
                    )
                elif not completed:
                    self.__reply_to_native_directory(attempt, CommandReply("Final move failed", 500))
                if attempt.fence is not None and attempt.fence.token is not None:
                    self.__updater.finish_final_move_local_root_invalidation(
                        scope.root, scope.pair_id, attempt.fence.token, completed, datetime.now(),
                    )
                # The invalidation may have hidden the only post-restart
                # observation even when we proved that the native rename did not run.
                owner.request_rescan(scope.pair_id)
        if not owner.poll_rescan(scanner, time.monotonic()):
            self.logger.warning("Could not request the post-retirement child scan")

    def __reply_to_native_directory(self, attempt: NativeChildAttempt, reply: CommandReply) -> None:
        if (command := attempt.take_directory_command()) is not None:
            reply.publish_dispatch(
                command, self.__model.get_file(attempt.scope.file_id),
                self.__record_command_breadcrumb, self.__record_queue_callback_trace,
            )

    def __wake_native_active_scan(self, scanner: ScannerProcess) -> None:
        # A replacement scanner already starts with a new active inventory.
        if scanner is self.__active_scan_process:
            try:
                scanner.force_scan()
            except Exception:
                self.logger.warning("Could not request the post-retirement active scan", exc_info=True)

    def __finish_native_directory_effects(
            self, attempt: NativeChildAttempt, scanner: ScannerProcess | None, file: ModelFile | None,
    ) -> None:
        command = attempt.take_directory_command()
        if command is not None:
            try:
                CommandReply().publish_dispatch(
                    command, file, self.__record_command_breadcrumb, self.__record_queue_callback_trace,
                )
            except Exception:
                self.logger.warning("Could not reply to completed native directory move", exc_info=True)
        if scanner is not None:
            self.__wake_native_active_scan(scanner)

    @contextmanager
    def __try_placement_commit(self) -> Iterator[Optional[_PlacementControls]]:
        with defer_lock_observations(), self.__persist.try_state_transaction() as acquired, ExitStack() as held:
            if not acquired:
                yield None
                return
            for lock in (self.__work_state_lock, self.__path_pair_refresh_lock, self.__command_flow_lock,
                         self.__command_queue.mutex, self.__move_attempt_lock):
                if not lock.acquire(blocking=False):
                    yield None
                    return
                held.callback(lock.release)
            processes = self.__command_processes
            yield _PlacementControls(self.__command_queue.queue, processes, processes.admissions.parked_commands(),
                                     self.__is_explicitly_stopped)

    def __try_native_publication_commit(
            self, attempt: NativeChildAttempt[_NativeChildAuthority], expected: _NativePlacementPublication,
    ) -> NativeChildStep:
        with self.__try_placement_commit() as controls:
            if controls is None:
                return NativeChildStep.WAITING
            scope = attempt.scope
            pair = self.__get_path_pair(scope.pair_id)
            current = NativeChildRuntime(self.__retirement_config_path(), getattr(pair, "remote_path", None),
                                         self.__get_staging_path(scope.pair_id), getattr(pair, "local_path", None))
            if (not self.__native_children.is_current(attempt) or not expected.fence.is_current()
                    or attempt.fence is not expected.local_scan
                    or expected.local_scan is None
                    or not expected.local_scan.matches(self.__local_scan_process, self.__local_scan_process.session_token)
                    or not getattr(pair, "enabled", False) or current != expected.runtime
                    or attempt.directory_command is not expected.command
                    or self.__persist.folder_resume_intents.get(scope.file_id) != expected.resume_intent
                    or self.__move_attempt_reservations.get(scope.file_id) is not expected.reservation):
                # A child still owns physical recovery. After a Stop or
                # refresh, one fresh proof may settle without publishing.
                return NativeChildStep.SUPERSEDED if scope.directory else NativeChildStep.WAITING
            if (len(controls.queued) > 64 or any(expected.controls.overlaps(PlacementCommand.observe(command)) for command in controls.queued)
                    or scope.file_id in getattr(self, "_Controller__pending_folder_queue_writes", {})):
                return NativeChildStep.WAITING
            live_retry = expected.command is not None
            persist = self.__persist
            file_id = scope.file_id
            if not scope.directory:
                boundary = expected.child_boundary
                assert boundary is not None
                if file_id not in persist.final_move_succeeded_file_names and boundary.native_completion_is_current(controls):
                    attempt.provisional_child_download = file_id not in persist.downloaded_file_names
                    persist.downloaded_file_names.add(file_id)
                    persist.final_move_succeeded_file_names.add(file_id)
                    attempt.publication_projection_due = True
                    attempt.publication_commit_current = expected.fence.is_current
                return NativeChildStep.PUBLISHED
            if live_retry or file_id not in persist.final_move_succeeded_file_names:
                if live_retry:
                    persist.display_progress_floors.pop(file_id, None)
                    self.__backfill_download_completion_timestamp(file_id)
                    persist.extracted_file_names.discard(file_id)
                persist.downloaded_file_names.add(file_id)
                persist.resume_source_identities.pop(file_id, None)
                persist.final_move_succeeded_file_names.add(file_id)
            # A restart can already have the durable marker while the model
            # handoff and removal of the earlier failure are still pending.
            attempt.publication_projection_due = True
            attempt.publication_commit_current = expected.fence.is_current
            return NativeChildStep.PUBLISHED

    def __advance_native_child_rename(
            self, file_id: str, attempt: NativeChildAttempt[_NativeChildAuthority],
            publications: list[Callable[[], None]] | None,
    ) -> NativeChildStep:
        move = attempt.placement
        scope = attempt.scope
        pair = self.__get_path_pair(scope.pair_id)
        runtime = NativeChildRuntime(self.__retirement_config_path(), getattr(pair, "remote_path", None),
                                     self.__get_staging_path(scope.pair_id), getattr(pair, "local_path", None))
        step = attempt.recovery_step(runtime, refreshing=self.__path_pair_refresh_requested)
        if step is NativeChildStep.RENAME_READY:
            return self.__harvest_prepared_native_child(file_id, attempt, move)
        if step in (NativeChildStep.PREPARED, NativeChildStep.FALLBACK):
            return self.__commit_prepared_native_child(file_id, attempt, move)
        if step not in (NativeChildStep.IDLE, NativeChildStep.VERIFIED, NativeChildStep.PUBLISHED,
                        NativeChildStep.HANDED_OFF):
            return step
        if attempt.reservation is None:
            attempt.reservation = self._reserve_move_attempt(file_id)
            if attempt.reservation is None:
                return NativeChildStep.WAITING if attempt.directory_command is not None else NativeChildStep.RETRY
        owner = self.__copy_ownership
        lane = owner.child_attempt(scope.pair_id, scope.root, file_id, native=True) if owner is not None else None
        if lane is None:
            return NativeChildStep.WAITING if attempt.directory_command is not None else NativeChildStep.RETRY
        if step is NativeChildStep.IDLE:
            move.verify(lane, scope, runtime)
            return NativeChildStep.WAITING
        if step is NativeChildStep.HANDED_OFF:
            return self.__finish_native_publication(attempt, lane)
        if step is NativeChildStep.PUBLISHED:
            move.handoff(lane)
            return NativeChildStep.WAITING
        prior = self.__persist.folder_resume_intents.get(file_id)
        fence = self._placement_fence(PlacementCommandScope(scope.root, scope.child, scope.pair_id))
        command, boundary = None, None
        if scope.directory:
            command = attempt.directory_command
            if command is not None and attempt.directory_admission_current is not None and not attempt.directory_admission_current():
                return NativeChildStep.SUPERSEDED
            if self.__path_pair_refresh_requested or file_id in getattr(self, "_Controller__pending_folder_queue_writes", {}):
                return NativeChildStep.WAITING
            if command is not None and not attempt.resume_retirement_handled and prior is not None:
                # The ordered writer verifies the receipt on both sides of the disk edit.
                if self.__park_native_folder_retirement(attempt):
                    return NativeChildStep.WAITING
            if command is not None and attempt.directory_admission_current is None:
                attempt.directory_admission_current = fence.is_current
        else:
            boundary = attempt.authority.boundary if attempt.authority is not None else _ChildPublicationBoundary(fence)
        expected = _NativePlacementPublication(
            runtime, fence,
            PlacementCommandScope.retry(scope.child, scope.pair_id,
                                        retry_root_logical_scopes(scope.child, *move.binding.roots)),
            attempt.reservation, command, attempt.fence, prior, boundary,
        )
        submit = partial(move.publish_verified, lane, partial(self.__try_native_publication_commit, attempt, expected))
        if publications is None:
            submit()
        else:
            # The proof must not race the transaction that requested it.
            publications.append(submit)
        return NativeChildStep.WAITING

    def __finish_native_publication(
            self, attempt: NativeChildAttempt, lane: MoveCopyAttempt,
    ) -> NativeChildStep:
        with self.__path_pair_refresh_lock:
            if not attempt.publication_confirmed:
                current = attempt.publication_commit_current
                if current is not None and not current():
                    return NativeChildStep.HANDOFF_SUPERSEDED
                attempt.publication_commit_current = None
                attempt.publication_confirmed = True
        effects = attempt.publication_effects
        if effects is None:
            if attempt.scope.directory:
                effects = self.__project_native_directory_completion(attempt)
            elif attempt.publication_projection_due:
                self.__record_native_child_result(
                    attempt.scope.file_id, attempt, MoveFromStagingResult.COMPLETED, request_active_scan=False,
                )
                attempt.publication_projection_due = False
                effects = partial(self.__wake_native_active_scan, self.__active_scan_process)
            else:
                return NativeChildStep.COMPLETED
            attempt.publication_effects = effects
        attempt.placement.complete_handoff(lane, effects)
        return NativeChildStep.WAITING

    def __project_native_directory_completion(self, attempt: NativeChildAttempt) -> Callable[[], None]:
        scope = attempt.scope
        file_id = scope.file_id
        live_retry = attempt.directory_command is not None
        project, attempt.publication_projection_due = attempt.publication_projection_due, False
        root_file = None
        if project or live_retry:
            try:
                root_file = self.__model.get_file(file_id)
            except ModelError:
                root_file = None
            if root_file is None:
                root_file = ModelFile(scope.root, True)
                root_file.path_pair_id = scope.pair_id
            if project:
                self.__persist.move_failure_counts.pop(file_id, None)
                self.__publish_retry_move_completion(
                    root_file, MoveFromStagingResult.COMPLETED, already_proved_final=not live_retry,
                    resume_retirement_handled=attempt.resume_retirement_handled, request_scans=False,
                    markers_committed=True,
                )
        # The Local scan accepts this root after handoff finishes its invalidation.
        scanner = self.__active_scan_process if project else None
        return partial(self.__finish_native_directory_effects, attempt, scanner, root_file)

    def __harvest_prepared_native_child(
            self, file_id: str, attempt: NativeChildAttempt[_NativeChildAuthority], move: NativeChildPlacement,
    ) -> NativeChildStep:
        with self.__path_pair_refresh_lock:
            outcome = move.harvest_rename()
        if outcome.layout_proven:
            if outcome.unavailable is not None or isinstance(
                    outcome.error, (FileExistsError, retirement_journal.NativeRenameHasMultipleLinks)):
                # The exact untouched v4 intent must settle before a changed
                # Stage inode can be admitted again through the synchronous path.
                move.reject_rename(outcome.unavailable)
            else:
                # Even an uncertain native error leaves the v4 receipt
                # authoritative until exact Stage/Final recovery succeeds.
                if outcome.error is not None:
                    self.logger.warning("Prepared native child rename could not be confirmed: %s", outcome.error)
                    self.__record_native_child_result(file_id, attempt, MoveFromStagingResult.FAILED)
                move.finish_rename()
                return NativeChildStep.WAITING
        if attempt.fence is not None and attempt.fence.token is not None:
            self.__updater.finish_final_move_local_root_invalidation(
                attempt.scope.root, attempt.scope.pair_id, attempt.fence.token, False,
            )
        attempt.fence = None
        return NativeChildStep.WAITING

    def __commit_prepared_native_child(
            self, file_id: str, attempt: NativeChildAttempt[_NativeChildAuthority], move: NativeChildPlacement,
    ) -> NativeChildStep:
        scope, authority, paths = attempt.scope, attempt.authority, move.paths
        assert authority is not None and authority.boundary.native_retirement is not None and paths is not None
        boundary = authority.boundary
        _, _, source, final = paths
        boundary.native_continuation = None
        try:
            if (not boundary._scope_epoch_current()
                    or os.path.realpath(source) != move.binding.source
                    or os.path.realpath(final) != move.binding.final
                    or ((move.prepared is None or move.prepared.record is None)
                        and self.__child_copy_source_identity(os.lstat(source)) != self.__child_copy_source_identity(
                            boundary.native_retirement[1],
                        ))):
                return move.discard_uncommitted()
            result = self.__move_from_staging(
                scope.child, scope.pair_id, anchored_paths=paths,
                automatic_move_boundary=boundary, retirement_journal_enabled=False,
            )
        except OSError:
            move.reject_rename()
            return NativeChildStep.RETRY
        continuation = boundary.native_continuation
        if continuation is not None:
            if continuation.step is placement_publication.NativeChildPublishStep.SETTLE:
                move.finish_rename()
            if continuation.step in (placement_publication.NativeChildPublishStep.RENAME,
                                     placement_publication.NativeChildPublishStep.SETTLE):
                scanner = self.__local_scan_process
                attempt.fence = NativeChildScanFence(scanner, scanner.session_token, boundary.native_sync_invalidation)
            if continuation.step is placement_publication.NativeChildPublishStep.REJECTED:
                move.reject_rename(continuation.unavailable)
            return NativeChildStep.WAITING
        if result is MoveFromStagingResult.DEFERRED:
            return move.discard_uncommitted()
        move.finish_rename()
        self.__record_native_child_result(file_id, attempt, result)
        return NativeChildStep.COMPLETED if result is MoveFromStagingResult.COMPLETED else NativeChildStep.WAITING

    def __record_native_child_result(
            self, file_id: str, attempt: NativeChildAttempt[_NativeChildAuthority], result: MoveFromStagingResult,
            *, request_active_scan: bool = True,
    ) -> None:
        self.__record_staging_child_result(
            attempt.scope.child, attempt.scope.pair_id, result, request_active_scan=request_active_scan,
        )
        child_resume = attempt.authority.child_resume if attempt.authority is not None else None
        if (result is MoveFromStagingResult.COMPLETED and child_resume is not None
                and self.__accepted_child_resumes.get(file_id) is child_resume):
            self.__accepted_child_resumes.pop(file_id)

    def __reset_settled_retirement(self, name: str, path_pair_id: Optional[str]) -> None:
        resolved = self.__resolve_safe_final_move_paths(name, path_pair_id)
        if resolved is None:
            return
        src, dst = resolved[2:]
        path, context = self.__retirement_binding(name, path_pair_id, src, dst, resolved[:2])
        retirement_journal.reset_settled(path, context, placement_publication.sync_directory_if_supported)

    def __cached_collision_outcome(self, source: str, destination: str) -> Optional[str]:
        try:
            key = collision_claim.current_key(source, destination)
        except OSError:
            return None
        if getattr(self, "_Controller__collision_compare_key", None) == key:
            return getattr(self, "_Controller__collision_compare_result", None)
        return None

    def __record_retirement_cleanup_breadcrumb(
            self, identity: str, outcome: str, reason: str,
            directory_count: int = 0, candidate_count: int = 1,
            sidecar_present: bool = False,
    ) -> None:
        """Record bounded, identity-free evidence for private claim cleanup."""
        if outcome not in _RETIREMENT_CLEANUP_OUTCOMES or reason not in _RETIREMENT_CLEANUP_REASONS:
            return
        if not isinstance(identity, str) or not identity:
            return
        if type(directory_count) is not int:
            directory_count = 0
        if type(candidate_count) is not int:
            candidate_count = 0
        directory_count = max(0, min(directory_count, _EMPTY_RETIRED_DIRECTORY_TREE_LIMIT))
        candidate_count = max(0, min(candidate_count, _EMPTY_RETIRED_DIRECTORY_SCAN_LIMIT))
        breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
        level = "info" if outcome == "removed" else "warning"
        if not _breadcrumb_effectively_enabled(breadcrumb_trace, "retirement.cleanup", level):
            return
        try:
            self.__record_breadcrumb(
                stage="retirement_cleanup",
                message="retirement_cleanup",
                details={
                    "schema": "retirement_cleanup.v1",
                    "outcome": outcome,
                    "reason": reason,
                    "directory_count": directory_count,
                    "candidate_count": candidate_count,
                    "sidecar_present": bool(sidecar_present),
                },
                event_type="diagnostic",
                corr_id=opaque_trace_correlation(identity),
                trace_scope="flow",
                category="retirement.cleanup",
                level=level,
            )
        except Exception:
            self.logger.debug("Ignoring retirement cleanup breadcrumb failure", exc_info=True)

    def __cleanup_empty_retired_source_claims(self, source_parent: str) -> None:
        for result in retirement_journal.cleanup_empty_legacy_claims(
                self.__retirement_config_path(), source_parent,
                scan_limit=_EMPTY_RETIRED_DIRECTORY_SCAN_LIMIT, tree_limit=_EMPTY_RETIRED_DIRECTORY_TREE_LIMIT,
                contains_mount=placement_publication.has_linux_mountpoint_at_or_below, sync_parent=placement_publication.sync_directory_if_supported,
        ):
            self.__record_retirement_cleanup_breadcrumb(
                result.path, result.outcome, result.reason, result.directory_count, result.candidate_count,
                result.sidecar_present,
            )
            if result.reason == "scan_bound":
                self.logger.warning(
                    "Skipping empty retired-source cleanup in '%s': bounded scan limit reached", source_parent,
                )
            elif result.outcome == "removed":
                self.logger.info("Removed empty retired staging claim '%s' after completed publication", result.path)
            elif result.error is not None:
                self.logger.warning("Retained private source cleanup claim '%s': %s", result.path, result.error)

    def __claim_and_compare_collision_leaf(
            self, source: str, destination: str, path_pair_id: Optional[str] = None,
            mutation_tracker: Optional[_MoveMutationTracker] = None,
            *, expected_source_signature: Optional[tuple] = None,
            expected_destination_signature: Optional[tuple] = None,
            claim_diagnostic: Optional[Callable[..., None]] = None,
    ) -> str:
        def mark(value: str, error: Optional[Exception] = None, **outcomes) -> None:
            try:
                if claim_diagnostic is not None:
                    claim_diagnostic(value, error, **outcomes)
            except Exception:
                pass

        self.__ensure_collision_worker_state()
        with self.__collision_compare_lock:
            if not self.__collision_lane_idle():
                mark("busy")
                return "pending"
            owner_file_id = mutation_tracker.file_id if mutation_tracker is not None and \
                isinstance(mutation_tracker.file_id, str) else None
            claim = collision_claim.begin_comparison(
                source, destination, path_pair_id, owner_file_id, mutation_tracker,
                expected_source_signature, expected_destination_signature, self.logger, claim_diagnostic,
            )
            register_completion = self.__start_collision_comparison(claim, Event(), mark)
        register_completion()
        return "pending"

    def __ensure_collision_worker_state(self) -> None:
        if not hasattr(self, "_Controller__collision_compare_lock"):
            self.__collision_compare_lock = Lock()
            self.__collision_compare_executor = None
            self.__collision_preparation = None
            self.__clear_collision_comparison()

    def __collision_lane_idle(self) -> bool:
        scope = getattr(getattr(self, "_Controller__collision_settlement", None), "scope", None)
        if isinstance(scope, RetryCollisionSettlement) and scope.merge_sync is not None:
            return False
        return all(getattr(self, attribute, None) is None for attribute in (
            "_Controller__collision_compare_future", "_Controller__collision_compare_claim",
            "_Controller__collision_preparation",
        ))

    def __collision_executor(self) -> ThreadPoolExecutor:
        if getattr(self, "_Controller__collision_compare_executor", None) is None:
            self.__collision_compare_executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="seedsync-collision")
        return self.__collision_compare_executor

    def __start_collision_comparison(
            self, claim: CollisionClaim, cancelled: Event, mark: Callable[[str], None],
    ) -> Callable[[], None]:
        self.__collision_compare_claim = claim
        self.__collision_compare_key = None
        self.__collision_compare_result = None
        self.__collision_compare_cancel_event = cancelled
        mark("executor_create")
        executor = self.__collision_executor()
        mark("executor_submit")
        self.__collision_compare_future = future = executor.submit(claim.compare, cancelled)
        mark("executor_callbacks")

        return lambda: future.add_done_callback(lambda _: self.wake_process())

    def __prepare_collision_claim(
            self, owner: _CollisionPreparation, staging: str, final: str,
    ) -> bool:
        """Reserve the exact leaf before a worker touches its paths."""
        if not isinstance(getattr(self, "_Controller__local_scan_process", None), ScannerProcess):
            return False
        pair_id = owner.intent.path_pair_id
        peers = owner.intent.target.peer_roots if isinstance(owner.intent, _RetryFirstClaim) else tuple(
            path for key, pair in self.__path_pairs_by_id.items() if key != pair_id and pair.enabled
            for path in (self.__get_staging_path(key), pair.local_path)
        )

        def prepare() -> collision_claim.PreparedCollisionSidecar | None:
            try:
                mounts = linux_mountinfo_roots()
            except (OSError, ValueError):
                return None
            if not retry_root_layout_is_disjoint(owner.root, staging, final, peers, mounts):
                return None
            merge_tree = None
            if owner.merge_roots is not None:
                assert isinstance(owner.intent, _RetryFirstClaim)
                target = owner.intent.target
                merge_tree = placement_publication.FirstCollisionTree.bind(
                    *owner.merge_roots, owner.source, owner.destination, self._FINALIZED_RETRY_MAX_DEPTH,
                    artifacts=StagingArtifactScope(target.staging_root, owner.merge_roots[0], target.remote),
                )
                if merge_tree is None:
                    return None
                if merge_tree.preceding is not None:
                    self.__remove_first_collision_prefix(owner, merge_tree)
                merge_tree.verify()
            sidecar = collision_claim.prepare_sidecar(
                owner.source, pair_id, owner.tracker, owner.trace.record_claim, owner.cancelled,
            )
            return replace(sidecar, merge_tree=merge_tree) if merge_tree is not None else sidecar

        self.__ensure_collision_worker_state()
        with self.__collision_compare_lock:
            if not self.__collision_lane_idle():
                return False
            self.__collision_preparation = owner
            try:
                owner.future = self.__collision_executor().submit(prepare)
            except Exception:
                self.__collision_preparation = None
                raise
        owner.future.add_done_callback(lambda _: self.wake_process())
        return True

    def __retry_first_claim_current(self, intent: _RetryFirstClaim, *, before_rename: bool) -> bool:
        command = intent.command
        if command is None or self.__local_scan_process is not intent.scanner or \
                (before_rename and time.monotonic() >= command.retry_move_census_deadline):
            return False
        try:
            file = self.__model.get_file(intent.file_id)
        except ModelError:
            return False
        snapshot = intent.scanner.root_scan_authority_snapshot(intent.path_pair_id)
        selected = intent.target.selected_scan
        return selected is not None and snapshot is not None and snapshot[0] == selected[0] and \
            (not before_rename or snapshot[2] <= selected[1]) and \
            self.__retry_collision_target_is_current(file, intent.target)

    def __remove_first_collision_prefix(
            self, owner: _CollisionPreparation, tree: placement_publication.FirstCollisionTree,
    ) -> None:
        intent, preceding = owner.intent, tree.preceding
        assert isinstance(intent, _RetryFirstClaim) and preceding is not None
        target = intent.target
        scope = PlacementCommandScope.retry(target.name, target.pair_id, target.logical_scopes)
        owner.prefix_tracker = tracker = _MoveMutationTracker(intent.file_id)

        def permit() -> bool:
            if owner.cancelled.is_set() or not tree.preceding_is_current() or \
                    collision_claim.path_signature(owner.source) != owner.source_signature or \
                    collision_claim.path_signature(owner.destination) != owner.destination_signature or \
                    not retry_root_layout_is_disjoint(
                        target.name, target.staging_root, target.final_root, target.peer_roots, linux_mountinfo_roots(),
                    ):
                return False
            with self.__persist.state_transaction(), self.__work_state_lock:
                if self.__collision_preparation is not owner or owner.cancelled.is_set() or \
                        owner.epoch != getattr(self, "_Controller__collision_compare_epoch", 0) or \
                        self.__retry_first_claim_membership(intent) is not True:
                    return False
                with intent.scanner.root_scan_admission_lock, self.__placement_controls() as controls:
                    if controls.overlaps(scope):
                        owner.cancelled.set()
                    return (not owner.cancelled.is_set() and
                            self.__retry_first_claim_current(intent, before_rename=True) and
                            self.__begin_prepared_collision_invalidation(owner))

        # Only the permit holds Controller state. The descriptor operation and
        # its durability sync remain on the existing collision worker.
        result = preceding.remove_and_sync(tracker, lambda remove: remove(permit), descend=False)
        if not isinstance(result, placement_publication.MergedDirectorySync):
            raise OSError(errno.EAGAIN, "earlier collision merge directory changed or lost authority", preceding.receipt.source)

    def __retry_first_claim_membership(self, intent: _RetryFirstClaim) -> bool | None:
        """Renew a stale view without dropping the owned private sidecar."""
        command = intent.command
        if command is None:
            return False
        expires = getattr(self, "_Controller__lftp_status_cache_expires_at", None)
        statuses = getattr(self, "_Controller__last_lftp_statuses", None)
        healthy = getattr(self.__lftp, "last_status_poll_healthy", False) is True and \
            not self.__lftp_status_poll_retry_active
        requires_idle = command.retry_move_guard is not None or command.retry_move_census is not None
        native_owner = self.__uses_async_lftp_owner()
        new_view = (statuses is not intent.admitted_statuses or
                    self.__progress_publication_epoch != intent.publication_epoch or intent.requested_census)
        if healthy and isinstance(expires, datetime) and datetime.now() < expires and isinstance(statuses, list):
            if (requires_idle and statuses) or any(
                    status.path_pair_id not in self.__path_pairs_by_id or
                    (status.path_pair_id == intent.path_pair_id and any(
                        self.__pending_completion_overlaps_scope(status.name, name)
                        for name in intent.target.logical_scopes
                    ))
                    for status in statuses):
                return False
            if requires_idle or (native_owner and new_view):
                if self.__has_current_lftp_ownership_census():
                    return True
            else:
                return True
        if not native_owner or not healthy:
            return False
        if not intent.requested_census:
            intent.requested_census = True
            self.__request_retry_move_status_poll(datetime.now())
        return None

    def __settle_collision_preparation(self) -> None:
        owner = getattr(self, "_Controller__collision_preparation", None)
        if owner is None or owner.future is None or not owner.future.done():
            return
        intent = owner.intent
        pair_id, file_id = intent.path_pair_id, intent.file_id
        retry = isinstance(intent, _RetryFirstClaim)
        with self.__command_queue.mutex:
            stop_queued = any(command.action == Controller.Command.Action.STOP and command.filename == file_id
                              for command in self.__command_queue.queue)
        stale = (owner.cancelled.is_set() or stop_queued or getattr(self, "_Controller__path_pair_refresh_requested", False) or
                 owner.epoch != getattr(self, "_Controller__collision_compare_epoch", 0))
        if retry:
            stale = stale or not self.__retry_first_claim_current(intent, before_rename=not owner.rename_admitted)
        else:
            token = self.__scan_authority_tokens.get("remote", {}).get(pair_id)
            lifecycle = getattr(self, "_Controller__transfer_lifecycle_epochs", {}).get(file_id, 0)
            stale = stale or owner.lifecycle != lifecycle or read_scan_token(token, nonempty=False) != owner.scan_token or \
                self.__deferred_queue_intents.get(file_id) is not intent
        result = None
        failed = False
        artifact_blocked = False
        try:
            result = owner.future.result()
        except StagingArtifactBlocked:
            artifact_blocked = True
        except Exception as error:
            failed = True
            if not stale:
                owner.trace.record_failure(error)
                if not retry:
                    intent.collision_claim_failure = owner.trace

        if isinstance(result, collision_claim.PreparedCollisionSidecar):
            owner.sidecar = result
            if retry and not stale:
                membership = self.__retry_first_claim_membership(intent)
                if membership is None:
                    return
                stale = not membership
            if not stale and self.__start_prepared_collision_rename(owner, result):
                return
            stale = True

        claim = result if isinstance(result, CollisionClaim) else None
        if (stale or failed or artifact_blocked) and (claim is not None or owner.sidecar is not None):
            owner.cancelled.set()
            if owner.restore is None:
                if time.monotonic() >= owner.retry_restore_at:
                    with self.__collision_compare_lock:
                        if self.__collision_preparation is owner:
                            owner.restore = self.__collision_executor().submit(
                                self.__restore_collision_preparation, owner, claim,
                            )
                            owner.restore.add_done_callback(lambda _: self.wake_process())
                return
            if not owner.restore.done():
                return
            try:
                owner.restore.result()
            except OSError as error:
                self.logger.error("Retained cancelled collision claim for '%s': %s", owner.source, error)
                owner.restore = None
                owner.retry_restore_at = time.monotonic() + 0.25
                return
            claim = None
        fallback = not (stale or failed or artifact_blocked) and claim is None and owner.sidecar is None
        if not retry:
            if stale and not intent.stop_requested:
                intent.collision_claim_failure = owner.trace
            elif fallback:
                intent.collision_claim_fallback = True

        register_completion = None
        with self.__collision_compare_lock:
            if self.__collision_preparation is not owner:
                return
            if owner.invalidation is not None:
                self.__updater.finish_final_move_local_root_invalidation(
                    owner.root, intent.path_pair_id, owner.invalidation,
                    owner.tracker.outcome != _MoveMutationOutcome.NO_MUTATION or (
                        owner.prefix_tracker is not None and owner.prefix_tracker.outcome != _MoveMutationOutcome.NO_MUTATION
                    ), datetime.now(),
                )
            self.__collision_preparation = None
            if claim is not None:
                if not retry:
                    intent.prepared_collision_claim = claim
                register_completion = self.__start_collision_comparison(claim, owner.cancelled, owner.trace.record_claim)
        if register_completion is not None:
            register_completion()
        if retry:
            self.__complete_retry_first_claim(intent, claim, fallback=fallback, failed=failed, stale=stale)

    def __complete_retry_first_claim(
            self, intent: _RetryFirstClaim, claim: CollisionClaim | None,
            *, fallback: bool, failed: bool, stale: bool,
    ) -> None:
        command, intent.command = intent.command, None
        if command is None:
            return
        if claim is not None:
            self.__adopt_retry_collision_claim(command, claim)
        if fallback:
            outcome = RetainCollisionClaim.FALLBACK
        elif stale:
            outcome = RetryCollisionSettlement.SUPERSEDED
        else:
            outcome = RetryCollisionSettlement.IO_FAILURE if failed else RetryCollisionSettlement.RETRY_LATER
        command.retry_collision_result = outcome
        self.__command_queue.put(command)

    def __begin_prepared_collision_invalidation(self, owner: _CollisionPreparation) -> bool:
        if owner.invalidation is None:
            generation = getattr(self.__local_scan_process, "generation", None)
            if type(generation) is not int:
                return False
            owner.invalidation = self.__updater.begin_final_move_local_root_invalidation(
                owner.root, owner.intent.path_pair_id, generation,
            )
        return owner.invalidation is not None

    def __start_prepared_collision_rename(self, owner: _CollisionPreparation,
                                   receipt: collision_claim.PreparedCollisionSidecar) -> bool:
        pair_id, file_id = owner.intent.path_pair_id, owner.intent.file_id
        with self.__collision_compare_lock:
            if self.__collision_preparation is not owner or owner.cancelled.is_set():
                return False
            if not self.__begin_prepared_collision_invalidation(owner):
                return False
            owner.future = self.__collision_executor().submit(
                collision_claim.begin_comparison, owner.source, owner.destination, pair_id, file_id, owner.tracker,
                owner.source_signature, owner.destination_signature, self.logger, owner.trace.record_claim,
                cancelled=owner.cancelled, prepared=receipt,
            )
            owner.rename_admitted = True
        owner.future.add_done_callback(lambda _: self.wake_process())
        return True

    @staticmethod
    def __restore_collision_preparation(owner: _CollisionPreparation, claim: CollisionClaim | None) -> None:
        if claim is not None:
            claim.restore_cancelled()
        elif owner.sidecar is not None:
            owner.sidecar.recover_cancelled(
                owner.intent.path_pair_id, owner.source_signature,
                may_have_moved=owner.invalidation is not None and owner.tracker.outcome != _MoveMutationOutcome.NO_MUTATION,
            )

    def __clear_collision_comparison(self, result: collision_claim.CollisionSettlement | None = None) -> None:
        self.__collision_compare_future = None
        self.__collision_compare_claim = None
        self.__collision_compare_key = result.terminal_key if result is not None else None
        self.__collision_compare_result = result.terminal_outcome if result is not None else None
        self.__collision_compare_cancel_event = None
        self.__collision_settlement = None

    def __request_collision_restore(self, claim: CollisionClaim) -> Future[None] | None:
        """Join one cancellation of the current claim on its existing worker lane."""
        with self.__collision_compare_lock:
            if self.__collision_compare_claim is not claim:
                return None
            cancellation = getattr(self, "_Controller__collision_settlement", None)
            if cancellation is None or not self.__collision_settlement_is_current(cancellation):
                self.__collision_settlement = cancellation = _CollisionSettlement(
                    claim, getattr(self, "_Controller__collision_compare_epoch", 0),
                    cancelled=getattr(self, "_Controller__collision_compare_cancel_event", None) or Event(),
                )
            cancellation.cancelled.set()
            if cancellation.synchronous or (cancellation.scope is not None and cancellation.attempt is not None) or \
                    (cancellation.attempt is not None and not cancellation.attempt.done()) or \
                    time.monotonic() < cancellation.retry_at:
                return cancellation.settled
            # The existing single worker keeps restoration after comparison.
            executor = getattr(self, "_Controller__collision_compare_executor", None)
            comparison = self.__collision_compare_future
            if executor is None and comparison is not None and not comparison.done():
                return cancellation.settled
            try:
                cancellation.attempt = attempt = self.__collision_executor().submit(
                    self.__restore_cancelled_collision_claim, cancellation,
                )
            except RuntimeError:
                return cancellation.settled
        attempt.add_done_callback(lambda _: self.wake_process())
        return cancellation.settled

    def __restore_cancelled_collision_claim(self, cancellation: _CollisionSettlement) -> collision_claim.CollisionSettlement | None:
        claim = cancellation.claim
        with self.__collision_compare_lock:
            if not self.__collision_settlement_is_current(cancellation):
                return
        if cancellation.scope is not None and cancellation.scope.retirement_pending:
            return collision_claim.finish_collision_retirement(claim, cancellation.scope.tracker)
        try:
            claim.restore_cancelled()
        except OSError as error:
            if cancellation.scope is not None:
                raise
            self.logger.error("Retained cancelled collision claim '%s' for '%s' versus '%s': %s",
                              claim.private, claim.original, claim.destination, error)
            with self.__collision_compare_lock:
                cancellation.retry_at = time.monotonic() + 0.25
            return
        if cancellation.scope is not None:
            cancellation.scope.tracker.mutated()
            return collision_claim.CollisionSettlement("cancelled")
        with self.__collision_compare_lock:
            if self.__collision_settlement_is_current(cancellation):
                self.__clear_collision_comparison()
            else:
                return
        cancellation.settled.set_result(None)

    def __collision_settlement_is_current(self, cancellation: _CollisionSettlement) -> bool:
        scope = cancellation.scope
        retired = isinstance(scope, RetryCollisionSettlement) and scope.merge_sync is not None
        return getattr(self, "_Controller__collision_settlement", None) is cancellation and \
            self.__collision_compare_claim is (None if retired else cancellation.claim) and \
            getattr(self, "_Controller__collision_compare_epoch", 0) == cancellation.epoch

    def __start_retired_empty_retry_merge(
            self, src: str, dst: str, tracker: _MoveMutationTracker, retired: RetiredRetryCollision,
    ) -> bool:
        scanner, target = self.__local_scan_process, retired.authority.target
        if retired.required_sources or retired.merge_fallback or not isinstance(scanner, ScannerProcess) or \
                not self.__collision_lane_idle() or getattr(self, "_Controller__collision_settlement", None) is not None:
            return False
        snapshot = scanner.root_scan_authority_snapshot(target.pair_id)
        if snapshot is None:
            return False

        receipt, claim = retired.merge_receipt, retired.claim
        previous_stage = receipt.source if receipt is not None else claim.original
        previous_final = receipt.final if receipt is not None else claim.destination
        stage_directory, final_directory = os.path.dirname(previous_stage), os.path.dirname(previous_final)
        resume = receipt.remaining_children if receipt is not None else ()
        remaining = dict(resume).get(stage_directory)
        if remaining:
            stage_directory = os.path.join(stage_directory, remaining[0])
            final_directory = os.path.join(final_directory, remaining[0])
        if receipt is None and stage_directory == src:
            return False
        empty_merge = placement_publication.EmptyDirectoryMerge.bind(
            src, dst, stage_directory, final_directory, self._FINALIZED_RETRY_MAX_DEPTH,
            resume=resume, artifacts=StagingArtifactScope(target.staging_root, src, target.remote),
        )
        if empty_merge is None:
            return False
        invalidate = getattr(getattr(self, "_Controller__updater", None), "begin_final_move_local_root_invalidation", None)
        if not callable(invalidate):
            return False
        invalidation = invalidate(target.name, target.pair_id, scanner.generation)
        if not isinstance(invalidation, int):
            return False
        scope = RetryCollisionSettlement(
            root=target.name, pair_id=target.pair_id, scanner=scanner, invalidation=invalidation,
            tracker=tracker, command=None, retired=retired, merge_sync=empty_merge.receipt,
            empty_merge=empty_merge, empty_merge_floor=snapshot[2],
        )
        started = False
        try:
            started = self.__start_collision_terminal(claim, scope)
            if not started:
                raise OSError(errno.EAGAIN, "could not settle retry merge durability")
            return True
        finally:
            if not started:
                self.__updater.finish_final_move_local_root_invalidation(target.name, target.pair_id, invalidation, False)

    def __start_collision_terminal(self, claim: CollisionClaim, scope: collision_claim.CollisionTerminalFence) -> bool:
        merge_sync = scope.merge_sync if isinstance(scope, RetryCollisionSettlement) else None
        with self.__collision_compare_lock:
            future = self.__collision_compare_future
            if getattr(self, "_Controller__collision_settlement", None) is not None:
                return False
            if merge_sync is not None:
                if not self.__collision_lane_idle():
                    return False
            elif self.__collision_compare_claim is not claim or future is None or not future.done():
                return False
            settlement = _CollisionSettlement(
                claim, getattr(self, "_Controller__collision_compare_epoch", 0), scope=scope,
                cancelled=scope.retired.authority.invalidated if isinstance(scope, RetryCollisionSettlement)
                else self.__collision_compare_cancel_event,
            )
            self.__collision_settlement = settlement
            if merge_sync is None:
                try:
                    attempt = self.__collision_executor().submit(self.__perform_collision_terminal, settlement, future)
                    settlement.attempt = attempt
                except RuntimeError:
                    self.__collision_settlement = None
                    return False
        if merge_sync is not None:
            self.__submit_merge_sync(settlement, merge_sync)
        else:
            attempt.add_done_callback(lambda _: self.wake_process())
        return True

    def __submit_merge_sync(self, settlement: _CollisionSettlement, merge_sync: placement_publication.MergedDirectorySync) -> None:
        if time.monotonic() < settlement.retry_at:
            return
        with self.__collision_compare_lock:
            if not self.__collision_settlement_is_current(settlement) or settlement.attempt is not None:
                return
            executor = self.__collision_executor()
            scope = settlement.scope
            empty_merge = scope.empty_merge if isinstance(scope, RetryCollisionSettlement) else None
            try:
                attempt = (executor.submit(self.__perform_empty_retry_merge, settlement, scope) if empty_merge is not None
                           else executor.submit(merge_sync.sync))
                settlement.attempt = attempt
            except RuntimeError as error:
                # This lane owns the receipt and has no competing jobs in the executor.
                if not settlement.retry_at:
                    self.logger.warning("Retaining Retry Move merge durability after executor refusal: %s", error)
                self.__collision_compare_executor = None
                settlement.retry_at = time.monotonic() + 0.25
                attempt = None
                if empty_merge is not None:
                    settlement.cancelled.set()
        if attempt is None:
            executor.shutdown(wait=False, cancel_futures=True)
        else:
            attempt.add_done_callback(lambda _: self.wake_process())

    def __perform_empty_retry_merge(
            self, settlement: _CollisionSettlement, scope: RetryCollisionSettlement,
    ) -> bool | placement_publication.EmptyMergeDisposition | placement_publication.MergedDirectorySync:
        if settlement.cancelled.is_set() or scope.empty_merge is None:
            return False

        def commit(remove: placement_publication.DirectoryRemoval) -> bool:
            prior_merge = scope.retired.merge_receipt
            return self.__retry_collision_commit_allowed(
                settlement, scope,
                lambda permit: (prior_merge is None or prior_merge.is_current()) and
                collision_claim.retired_collision_is_current(settlement.claim) and remove(permit),
            )

        try:
            return scope.empty_merge.remove_and_sync(scope.tracker, commit)
        except StagingArtifactBlocked:
            return placement_publication.EmptyMergeDisposition.STAGING_ARTIFACT

    def __perform_collision_terminal(
            self, settlement: _CollisionSettlement, compared: Future,
    ) -> collision_claim.CollisionSettlement | None:
        with self.__collision_compare_lock:
            if not self.__collision_settlement_is_current(settlement):
                return None
        if settlement.cancelled.is_set():
            return self.__restore_cancelled_collision_claim(settlement)
        scope = settlement.scope
        if isinstance(scope, RetryCollisionSettlement):
            target = scope.retired.authority.target
            try:
                disjoint = retry_root_layout_is_disjoint(
                    target.name, target.staging_root, target.final_root, target.peer_roots, self.__linux_mountinfo_roots(),
                )
            except (OSError, ValueError):
                disjoint = False
            admission = scope.admission
            permitted = disjoint
            if permitted and admission is not None:
                witness = admission.inspect_retry_collision_admission(settlement.claim)
                permitted = witness is not None and self.__retry_collision_commit_allowed(settlement, scope) and \
                    witness.is_current(admission.paths)
            if settlement.cancelled.is_set():
                return self.__restore_cancelled_collision_claim(settlement)
            if not permitted:
                return collision_claim.CollisionSettlement("proof_refused" if disjoint else "fallback")
        try:
            comparison = compared.result()
        except Exception:
            comparison = None
        assert scope is not None
        result = collision_claim.settle_comparison(
            settlement.claim, comparison, scope.tracker, cancelled=settlement.cancelled,
        )
        if result.disposition == "equal" and not collision_claim.retired_collision_is_current(settlement.claim):
            return collision_claim.CollisionSettlement("retry")
        return result

    def __retry_collision_commit_allowed(
            self, settlement: _CollisionSettlement, scope: RetryCollisionSettlement,
            commit: Callable[[Callable[[], bool]], bool] | None = None,
    ) -> bool:
        authority = scope.retired.authority
        target = authority.target
        selected_scan = target.selected_scan
        if selected_scan is None:
            return False

        def overlapping_command_queued() -> bool:
            return any(
                command.action != Controller.Command.Action.RETRY_MOVE
                and self.__retry_root_overlaps(authority, command.filename)
                for command in self.__command_queue.queue
            )

        def scan_current(floor: int | None) -> bool:
            snapshot = scope.scanner.root_scan_authority_snapshot(scope.pair_id)
            return snapshot is not None and snapshot[0] == selected_scan[0] and \
                floor is not None and snapshot[2] <= floor

        # Match Controller.process ordering. Recursive verification ran on the worker.
        with self.__persist.state_transaction(), self.__work_state_lock:
            if commit is None:
                with self.__command_queue.mutex:
                    if overlapping_command_queued():
                        settlement.cancelled.set()
            # The retired continuation already passed the deadline-bound
            # claim admission. Keep its ownership through durable merge.
            if settlement.cancelled.is_set() or (commit is None and time.monotonic() >= authority.deadline) or \
                    self.__local_scan_process is not scope.scanner:
                return False
            try:
                file = self.__model.get_file(target.file_id)
            except ModelError:
                return False
            if not self.__collision_settlement_is_current(settlement) or \
                    not self.__retry_collision_target_is_current(file, target):
                return False
            if commit is None:
                return scan_current(selected_scan[1])
            with self.__move_attempt_lock:
                if self.__move_attempt_reservations.get(target.file_id) is not authority:
                    return False

            def permit_removal() -> bool:
                # Linearize against ingress after the final native checks.
                # These locks protect only decisions and are released before rmdir.
                with scope.scanner.root_scan_admission_lock, self.__path_pair_refresh_lock, self.__command_queue.mutex:
                    if self.__path_pair_refresh_requested or overlapping_command_queued():
                        settlement.cancelled.set()
                    return not settlement.cancelled.is_set() and scan_current(scope.empty_merge_floor)

            return commit(permit_removal)

    def __harvest_collision_settlement(self) -> None:
        settlement = getattr(self, "_Controller__collision_settlement", None)
        if settlement is None or settlement.synchronous:
            return
        scope, attempt = settlement.scope, settlement.attempt
        if isinstance(scope, RetryCollisionSettlement):
            target = scope.retired.authority.target
            try:
                file = self.__model.get_file(target.file_id)
            except ModelError:
                file = None
            if file is None or not self.__retry_collision_target_is_current(file, target):
                settlement.cancelled.set()
            if scope.scan_deadline is not None:
                superseded = settlement.cancelled.is_set() or self.__local_scan_process is not scope.scanner
                current = not superseded and file is not None and \
                    self.__retry_collision_local_scan_is_current(file, target, scope.scanner)
                self.__commit_retry_collision(settlement, scope, scope.after_verification(
                    superseded=superseded, confirmed=current, now=time.monotonic(),
                ))
                return
            if scope.merge_sync is not None and attempt is None:
                if scope.empty_merge is not None:
                    self.__updater.finish_final_move_local_root_invalidation(
                        scope.root, scope.pair_id, scope.invalidation, False,
                    )
                    self.__commit_retry_collision(settlement, scope, scope.RETRY_LATER)
                    return
                if (command := scope.take_command(scope.RETRY_LATER)) is not None:
                    self.__command_queue.put(command)
                self.__submit_merge_sync(settlement, scope.merge_sync)
                return
        if scope is None or attempt is None:
            if settlement.cancelled.is_set():
                self.__request_collision_restore(settlement.claim)
            return
        if not attempt.done():
            return
        claim = settlement.claim
        superseded = settlement.cancelled.is_set() or self.__path_pair_refresh_requested
        merging = isinstance(scope, RetryCollisionSettlement) and scope.merge_sync is not None
        empty_merge = merging and scope.empty_merge is not None
        result = None
        sync_failed = False
        try:
            if not (merging and superseded):
                result = attempt.result()
        except OSError as error:
            if merging:
                self.logger.warning("Could not sync Retry Move merge for '%s': %s", scope.root, error)
                sync_failed = True
            else:
                scope.tracker.uncertain()
                if isinstance(error, collision_claim.CollisionRetirementPending):
                    scope.retirement_pending = True
                if not settlement.cancelled.is_set():
                    if isinstance(scope, _QueueCollisionTerminal):
                        intent = scope.intent
                        if self.__deferred_queue_intents.get(intent.file_id) is intent:
                            intent.collision_terminal_reason = "collision_conflict"
                            self.__retire_deferred_queue_intent(intent.file_id, "collision_conflict", expected=intent)
                            self.__notify_deferred_queue_failure(intent, "collision_conflict")
                    elif isinstance(scope, RetryCollisionSettlement) and \
                            (command := scope.take_command(scope.IO_FAILURE)) is not None:
                        self.__command_queue.put(command)
                settlement.cancelled.set()
                settlement.retry_at = time.monotonic() + 0.25
                settlement.attempt = None
                self.logger.error("Retained collision claim '%s' after settlement failed: %s", claim.private, error)
                return

        if not merging:
            if result is None:
                return
            superseded = settlement.cancelled.is_set() or self.__path_pair_refresh_requested
            if superseded and result.disposition in ("fallback", "proof_refused"):
                settlement.attempt = None
                self.__request_collision_restore(claim)
                return
        self.__updater.finish_final_move_local_root_invalidation(
            scope.root, scope.pair_id, scope.invalidation,
            (merging and not empty_merge) or scope.tracker.outcome != _MoveMutationOutcome.NO_MUTATION, datetime.now(),
        )
        if isinstance(scope, RetryCollisionSettlement):
            if empty_merge and not superseded and result is placement_publication.EmptyMergeDisposition.FALLBACK:
                self.__commit_retry_collision(settlement, scope, replace(scope.retired, merge_fallback=True))
                return
            if empty_merge and not superseded and result is placement_publication.EmptyMergeDisposition.STAGING_ARTIFACT:
                self.__commit_retry_collision(settlement, scope, scope.RETRY_LATER)
                return
            if empty_merge and isinstance(result, placement_publication.MergedDirectorySync):
                scope.merge_sync = result
            decision = (scope.after_verification(
                superseded=superseded or (empty_merge and result is False), confirmed=not sync_failed, now=time.monotonic(),
            )
                        if merging else scope.after_comparison(result, superseded))
            if decision is None:
                scope.scan_deadline = time.monotonic() + self._FINALIZED_RETRY_INSPECTION_SECONDS
                try:
                    force_scan_with_caller(scope.scanner, scope.pair_id, caller="final_move")
                except Exception:
                    decision = scope.SCAN_UNAVAILABLE
            self.__commit_retry_collision(settlement, scope, decision, None if merging else result)
            return
        assert isinstance(scope, _QueueCollisionTerminal)
        intent = scope.intent
        current = self.__queue_collision_terminal_current(settlement, scope)
        if current and result.disposition == "equal":
            scope.batch.index += 1
        elif not intent.stop_requested:
            intent.collision_terminal_reason = "collision_conflict" if current else "collision_authority_stale"
        intent.prepared_collision_claim = None
        with self.__collision_compare_lock:
            if not self.__collision_settlement_is_current(settlement):
                return
            self.__clear_collision_comparison(result)
        settlement.settled.set_result(None)

    def __queue_collision_terminal_current(self, settlement: _CollisionSettlement, scope: _QueueCollisionTerminal) -> bool:
        intent = scope.intent
        lifecycle = getattr(self, "_Controller__transfer_lifecycle_epochs", {}).get(intent.file_id, 0)
        token = self.__scan_authority_tokens.get("remote", {}).get(intent.path_pair_id)
        return not settlement.cancelled.is_set() and not intent.stop_requested and not self.__path_pair_refresh_requested and \
            self.__local_scan_process is scope.scanner and scope.lifecycle == lifecycle and \
            read_scan_token(token, nonempty=False) == scope.batch.token and \
            intent.path_pair_id in self.__reconciled_remote_path_pair_ids and \
            self.__deferred_queue_intents.get(intent.file_id) is intent and \
            intent.collision_leaf_batch is scope.batch and scope.batch.index == scope.index and \
            self.__collision_settlement_is_current(settlement)

    def __retry_collision_local_scan_is_current(
            self, file: ModelFile, target: RootProofTarget, scanner: ScannerProcess,
    ) -> bool:
        selected = target.selected_scan
        snapshot = scanner.root_scan_authority_snapshot(target.pair_id)
        if selected is None or snapshot is None or selected[0] != snapshot[0] or \
                self.__progressive_local_scan_state.has_root_move_invalidation(target.pair_id, target.name):
            return False
        local = read_scan_token(self.__scan_authority_tokens.get("local", {}).get(target.pair_id))
        if target.pair_id not in self.__reconciled_local_path_pair_ids:
            proof = self.__current_local_root_scan_proof(file)
            local = proof[1:] if proof is not None else None
        return local is not None and local[0] == selected[0] and selected[1] < local[1] <= snapshot[1] and \
            local[1] >= snapshot[2]

    def __commit_retry_collision(
            self, settlement: _CollisionSettlement, scope: RetryCollisionSettlement,
            decision: RetryCollisionDecision | None, result: collision_claim.CollisionSettlement | None = None,
    ) -> None:
        if decision is None:
            return
        with self.__collision_compare_lock:
            if not self.__collision_settlement_is_current(settlement):
                return
            if isinstance(decision, RetainCollisionClaim):
                self.__collision_settlement = None
            else:
                self.__clear_collision_comparison(result)
        if not isinstance(decision, RetiredRetryCollision):
            authority = scope.retired.authority
            self._release_move_attempt(authority.target.file_id, authority)
        if (command := scope.take_command(decision)) is not None:
            self.__command_queue.put(command)
        settlement.settled.set_result(None)

    def __settle_collision_claim_for_tree(
            self, source_root: str, destination_root: str,
            mutation_tracker: Optional[_MoveMutationTracker] = None,
    ) -> Optional[str]:
        claim = getattr(self, "_Controller__collision_compare_claim", None)
        if claim is None or not path_is_within(claim.original, source_root) or \
                not path_is_within(claim.destination, destination_root):
            return None
        with self.__collision_compare_lock:
            if claim is not self.__collision_compare_claim:
                return None
            future = self.__collision_compare_future
            if (future is not None and not future.done()) or getattr(self, "_Controller__collision_settlement", None) is not None:
                return "pending"
            self.__collision_settlement = settlement = _CollisionSettlement(
                claim, getattr(self, "_Controller__collision_compare_epoch", 0), synchronous=True,
                cancelled=getattr(self, "_Controller__collision_compare_cancel_event", None) or Event(),
            )
        result = None
        failed = False
        try:
            try:
                compared = future.result() if future is not None else None
            except Exception:
                compared = None
            result = collision_claim.settle_comparison(claim, compared, mutation_tracker)
        except OSError as error:
            self.logger.error("Retained collision claim '%s' for '%s' versus '%s': %s",
                              claim.private, claim.original, claim.destination, error)
            failed = True
        finally:
            with self.__collision_compare_lock:
                if self.__collision_settlement_is_current(settlement):
                    settlement.synchronous = False
                    if result is not None or (failed and not settlement.cancelled.is_set()):
                        self.__clear_collision_comparison(result)
                    elif not settlement.cancelled.is_set():
                        self.__collision_settlement = None
        if result is not None:
            settlement.settled.set_result(None)
        return result.disposition if result is not None else "failed"

    def __shutdown_collision_compare_worker(self) -> None:
        if not hasattr(self, "_Controller__collision_compare_lock"):
            self.__collision_compare_lock = Lock()
        claim = getattr(self, "_Controller__collision_compare_claim", None)
        if claim is not None:
            self.__request_collision_restore(claim)
        with self.__collision_compare_lock:
            executor = getattr(self, "_Controller__collision_compare_executor", None)
            preparation = getattr(self, "_Controller__collision_preparation", None)
            if preparation is not None:
                preparation.cancelled.set()
                self.__collision_preparation = None
            self.__collision_compare_executor = None
        if executor is not None:
            if preparation is not None and preparation.future is not None and preparation.restore is None:
                def restore_preparation() -> None:
                    try:
                        prepared = preparation.future.result()
                    except Exception:
                        prepared = None
                    if isinstance(prepared, collision_claim.PreparedCollisionSidecar):
                        preparation.sidecar = prepared
                    try:
                        self.__restore_collision_preparation(
                            preparation, prepared if isinstance(prepared, CollisionClaim) else None,
                        )
                    except OSError as error:
                        self.logger.error("Retained cancelled Queue collision claim for '%s': %s", preparation.source, error)

                executor.submit(restore_preparation)
            executor.shutdown(wait=False)

    def _has_active_collision_comparison(self, name: str, path_pair_id: Optional[str] = None) -> bool:
        claim = getattr(self, "_Controller__collision_compare_claim", None)
        if self.__collision_lane_idle():
            return False
        resolved = self.__resolve_safe_final_move_paths(name, path_pair_id)
        return resolved is not None and (
            self.__queue_collision_io_overlaps(resolved[2], resolved[3]) or
            (claim is not None and self.__collision_paths_overlap(claim.original, claim.destination, resolved[2], resolved[3]))
        )

    def __queue_collision_io_overlaps(self, source: str, final: str) -> bool:
        current = getattr(self, "_Controller__collision_preparation", None)
        if current is not None:
            if isinstance(current.intent, _RetryFirstClaim):
                target = current.intent.target
                return self.__collision_paths_overlap(
                    os.path.join(target.staging_root, target.name), os.path.join(target.final_root, target.name),
                    source, final,
                )
            return self.__collision_paths_overlap(current.source, current.destination, source, final)
        settlement = getattr(self, "_Controller__collision_settlement", None)
        if settlement is not None and isinstance(settlement.scope, RetryCollisionSettlement):
            target = settlement.scope.retired.authority.target
            return self.__collision_paths_overlap(
                os.path.join(target.staging_root, target.name), os.path.join(target.final_root, target.name),
                source, final,
            )
        return settlement is not None and settlement.scope is not None and self.__collision_paths_overlap(
            settlement.claim.original, settlement.claim.destination, source, final,
        )

    @staticmethod
    def __collision_paths_overlap(claimed_source: str, claimed_final: str, source: str, final: str) -> bool:
        return local_path_pairs_overlap((claimed_source, claimed_final), (source, final))

    has_active_collision_compare = _has_active_collision_comparison

    def __cancel_and_settle_collision_claim_for_refresh(self) -> bool:
        """Request restoration and acknowledge only settled claim custody."""
        preparation = getattr(self, "_Controller__collision_preparation", None)
        if preparation is not None:
            preparation.cancelled.set()
            return False
        settlement = getattr(self, "_Controller__collision_settlement", None)
        if settlement is not None and isinstance(settlement.scope, RetryCollisionSettlement) and \
                settlement.scope.merge_sync is not None:
            settlement.cancelled.set()
            return False
        claim = getattr(self, "_Controller__collision_compare_claim", None)
        if claim is None:
            return True
        self.__request_collision_restore(claim)
        return self.__collision_compare_claim is None

    @staticmethod
    def __linux_mountinfo_roots() -> list[tuple[str, str, str]]:
        return linux_mountinfo_roots()

    @staticmethod
    def __publish_staging_no_replace(
            src: str, dst: str,
            mutation_tracker: Optional[_MoveMutationTracker] = None,
            automatic_move_boundary: placement_publication.CopyPlacementBoundary | None = None,
            *, retirement_journal_enabled: bool = False,
            retirement_roots: Optional[tuple[str, str]] = None,
            native_directory: NativeChildPlacement | None = None,
    ) -> None:
        retirement = (placement_publication.RetirementBinding(
            getattr(mutation_tracker, "retirement_journal_path", None),
            getattr(mutation_tracker, "retirement_context", None), retirement_roots,
        ) if retirement_journal_enabled else None)
        return placement_publication.publish_staging_no_replace(
            src, dst, mutation_tracker, automatic_move_boundary, retirement=retirement,
            final_verifier=automatic_move_boundary if isinstance(automatic_move_boundary, _ManualRetryMove) else None,
            native_retirement=automatic_move_boundary.native_retirement
            if isinstance(automatic_move_boundary, _ChildPublicationBoundary) else None,
            prepared_native=automatic_move_boundary.native_placement.prepared
            if isinstance(automatic_move_boundary, _ChildPublicationBoundary) and automatic_move_boundary.native_placement is not None else None,
            rejected_native=automatic_move_boundary.native_placement.fallback
            if native_directory is None and isinstance(automatic_move_boundary, _ChildPublicationBoundary)
            and automatic_move_boundary.native_placement is not None else None,
            submit_native_rename=automatic_move_boundary.submit_native_rename
            if isinstance(automatic_move_boundary, _ChildPublicationBoundary) else None,
            captured_stage=automatic_move_boundary.captured_stage_placement(src, dst)
            if isinstance(automatic_move_boundary, _ManualRetryMove) else None,
            native_directory=native_directory,
        )

    @staticmethod
    def __retry_move_scope(owner: object) -> Optional[RootProofAuthority]:
        if isinstance(owner, _ManualRetryMove):
            return owner.authority
        return owner if isinstance(owner, RootProofAuthority) else None

    def __retry_root_overlaps(self, authority: RootProofAuthority, file_id: str) -> bool:
        target = authority.target
        if not self.__file_id_targets_path_pair(file_id, target.pair_id):
            return False
        path = json.loads(file_id)[1]
        return any(self.__pending_completion_overlaps_scope(path, name) for name in target.logical_scopes)

    def __move_scope_overlaps(self, owner: object, file_id: str) -> bool:
        if isinstance(owner, PlacementCommandScope):
            return owner.overlaps_path(file_id)
        scope = self.__retry_move_scope(owner)
        return scope is not None and self.__retry_root_overlaps(scope, file_id)

    def __copy_marker_commit_scopes(self) -> tuple[PlacementCommandScope, ...]:
        with self.__move_attempt_lock:
            return tuple(owner for owner in self.__move_attempt_reservations.values()
                         if isinstance(owner, PlacementCommandScope))

    def _reserve_move_attempt(self, file_id: str, *,
                              root_proof: Optional[RootProofAuthority | _ManualRetryMove[Controller.Command]] = None,
                              ) -> Optional[object]:
        # Lock order is model_lock -> move_attempt_lock.
        requested_scope = self.__retry_move_scope(root_proof)
        with self.__move_attempt_lock:
            if file_id in self.__move_attempt_reservations or any(
                    self.__move_scope_overlaps(token, file_id)
                    or requested_scope is not None and self.__retry_root_overlaps(requested_scope, other_id)
                    for other_id, token in self.__move_attempt_reservations.items()):
                return None
            token = root_proof if root_proof is not None else object()
            self.__move_attempt_reservations[file_id] = token
            return token

    def __supersede_retry_root_proofs(self, file_id: str) -> None:
        with self.__move_attempt_lock:
            for token in self.__move_attempt_reservations.values():
                scope = self.__retry_move_scope(token)
                if scope is not None and self.__retry_root_overlaps(scope, file_id):
                    scope.invalidated.set()

    def _release_move_attempt(self, file_id: str, token: object) -> None:
        with self.__move_attempt_lock:
            if self.__move_attempt_reservations.get(file_id) is token:
                del self.__move_attempt_reservations[file_id]
            elif (scope := self.__retry_move_scope(token)) is not None:
                # The read completed after the reservation was replaced.
                scope.invalidated.set()

    def __manual_retry_moves(self) -> tuple[_ManualRetryMove[Controller.Command], ...]:
        with self.__move_attempt_lock:
            return tuple(owner for owner in self.__move_attempt_reservations.values()
                         if isinstance(owner, _ManualRetryMove))

    def _prune_child_finalization_retry_state(self, candidate_file_ids: set[str]) -> None:
        """Forget retry state once scanner proof no longer names the child."""
        if self.__copy_ownership is not None:
            pending_ids = {ModelFile.build_file_id(name, pair_id) for name, pair_id, _ in
                           self.__pending_completion_file_names}
            manual_ids = {attempt.authority.target.file_id for attempt in self.__manual_retry_moves()}
            self.__copy_ownership.retain(pending_ids | candidate_file_ids | manual_ids)
        for attribute in ("_Controller__child_final_move_failure_counts", "_Controller__child_final_move_retry_due"):
            state = getattr(self, attribute, None)
            if isinstance(state, dict):
                for file_id in tuple(state):
                    if file_id not in candidate_file_ids:
                        state.pop(file_id, None)

    @staticmethod
    def __child_copy_source_identity(source: os.stat_result) -> tuple[int, ...]:
        return (source.st_dev, source.st_ino, source.st_mode, source.st_size,
                source.st_mtime_ns, source.st_ctime_ns)

    def _child_placement_source_proof(
            self, root_name: str, relative_path: str, path_pair_id: str,
    ) -> Optional[_ChildPlacementSource]:
        child_name = root_name + "/" + relative_path
        if self.__is_explicitly_stopped(root_name, path_pair_id) or self.__is_explicitly_stopped(child_name, path_pair_id):
            return None
        remote_identity = self.__model_builder.get_remote_resume_source_identity(child_name, path_pair_id)
        if remote_identity is None:
            return None
        epochs = getattr(self, "_Controller__transfer_lifecycle_epochs", {})
        return _ChildPlacementSource(
            remote_identity,
            (epochs.get(ModelFile.build_file_id(root_name, path_pair_id), 0),
             epochs.get(ModelFile.build_file_id(child_name, path_pair_id), 0)),
            self.__path_pair_refresh_generation,
        )

    def _finalize_staging_child(
            self, root_name: str, relative_path: str, path_pair_id: Optional[str] = None,
            *, expected_stage_source: Optional[_ChildPlacementSource] = None,
            defer_completed_scan: Optional[Callable[[], bool]] = None,
            batch_authority_current: Optional[Callable[[], bool]] = None,
    ) -> "Controller.MoveFromStagingResult":
        """Publish one proven directory leaf without completing its root."""
        child_name = root_name.rstrip("/\\") + "/" + relative_path
        if self.__native_children.unresolved_root(path_pair_id, child_name):
            return Controller.MoveFromStagingResult.DEFERRED
        child_file_id = ModelFile.build_file_id(child_name, path_pair_id)
        native_scope = NativeChildScope(path_pair_id, child_name) if isinstance(path_pair_id, str) else None
        if not hasattr(self, "_Controller__child_final_move_retry_due"):
            self.__child_final_move_retry_due = {}
        if not hasattr(self, "_Controller__child_final_move_failure_counts"):
            self.__child_final_move_failure_counts = {}
        max_failures = getattr(self, "_Controller__MAX_MOVE_FAILURES", 4)
        if type(max_failures) is not int:
            max_failures = 4
        parent_stopped = self.__is_explicitly_stopped(root_name, path_pair_id)
        child_resumes = getattr(self, "_Controller__accepted_child_resumes", {})
        child_resume = child_resumes.get(child_file_id) if isinstance(child_resumes, dict) else None
        authority_unknown = False
        try:
            resume_authorized = parent_stopped and isinstance(child_resume, PendingQueueDispatch) and \
                self.__child_resume_current(root_name, child_name, path_pair_id, child_resume, require_candidate=True)
            resume_receipt = self.__child_resume_receipt(child_name, path_pair_id, child_resume) if resume_authorized else None
        except Exception:
            resume_authorized = False
            resume_receipt = None
            authority_unknown = True
        # Diagnostic only: expose the receipt already consulted above; never
        # repeat the authority check or let tracing alter the decision.
        if parent_stopped:
            try:
                trace = getattr(self.__context, "breadcrumb_trace", None)
                if _breadcrumb_effectively_enabled(trace, "finalization.child", "info"):
                    phase = getattr(child_resume, "child_resume_phase", None)
                    phase = phase if phase in ("admitted", "running", "retired") else (
                        "missing" if child_resume is None else "unknown")
                    correlation = "child:" + opaque_trace_correlation(child_file_id)
                    self.__record_breadcrumb(
                        stage="finalization_child", message="child_resume_authority",
                        event_type="state_transition", category="finalization.child", level="info",
                        corr_id=correlation, flow_id=correlation, trace_scope="flow",
                        details={"schema": "child_resume_authority.v1", "receipt_phase": phase,
                                 "decision": "unknown" if authority_unknown else (
                                     "accepted" if resume_authorized else "rejected")},
                    )
            except Exception:
                pass
        if (parent_stopped and not resume_authorized) or \
                self.__is_explicitly_stopped(child_name, path_pair_id):
            if self.__copy_ownership is not None:
                self.__copy_ownership.discard(child_file_id)
            return Controller.MoveFromStagingResult.DEFERRED
        if self.__child_final_move_failure_counts.get(child_file_id, 0) >= max_failures:
            return Controller.MoveFromStagingResult.DEFERRED
        retry_due = self.__child_final_move_retry_due.get(child_file_id)
        if retry_due is not None and datetime.now() < retry_due:
            return Controller.MoveFromStagingResult.DEFERRED

        def prepare_child(parents: ExitStack) -> Controller.MoveFromStagingResult | tuple[
                tuple[str, str, str, str], _ChildPublicationBoundary]:
            if (self.__is_explicitly_stopped(root_name, path_pair_id) and not resume_authorized) or \
                    self.__is_explicitly_stopped(child_name, path_pair_id):
                return Controller.MoveFromStagingResult.DEFERRED
            if path_pair_id is not None and not getattr(self.__get_path_pair(path_pair_id), "enabled", True):
                # A stale offered child may outlive the path pair it belonged to.
                return Controller.MoveFromStagingResult.DEFERRED
            resolved = self.__resolve_safe_final_move_paths(child_name, path_pair_id)
            if resolved is None:
                return Controller.MoveFromStagingResult.FAILED

            staging_root, final_root, source_path, destination_path = resolved
            *components, leaf_name = child_name.split("/")
            source_parent_fd = self.__open_contained_finalization_parent(staging_root, components, False)
            if source_parent_fd is not None:
                parents.callback(os.close, source_parent_fd)
            destination_parent_fd = self.__open_contained_finalization_parent(final_root, components, True)
            if destination_parent_fd is not None:
                parents.callback(os.close, destination_parent_fd)
            if source_parent_fd is None or destination_parent_fd is None:
                return Controller.MoveFromStagingResult.FAILED

            anchored_source = os.path.join("/proc/self/fd", str(source_parent_fd), leaf_name)
            anchored_destination = os.path.join("/proc/self/fd", str(destination_parent_fd), leaf_name)
            try:
                source_stat = os.lstat(anchored_source)
            except FileNotFoundError:
                if expected_stage_source is not None or resume_authorized:
                    return Controller.MoveFromStagingResult.DEFERRED
                scans = getattr(self, "_Controller__progressive_local_scan_state", None)
                if scans is not None and scans.has_root_move_invalidation(path_pair_id, root_name):
                    # The prior scan may still offer an already retired child.
                    # Let fresh local authority acknowledge the actual result.
                    return Controller.MoveFromStagingResult.DEFERRED
                return (Controller.MoveFromStagingResult.ALREADY_COMPLETED
                        if stat.S_ISREG(os.lstat(anchored_destination).st_mode)
                        else Controller.MoveFromStagingResult.FAILED)

            source_identity = self.__child_copy_source_identity(source_stat)
            if expected_stage_source is not None:
                if expected_stage_source.filesystem_identity is None and stat.S_ISREG(source_stat.st_mode) and \
                        (source_stat.st_size, source_stat.st_mtime_ns // 1_000_000_000) == expected_stage_source.remote_identity:
                    # Reuse the native probe even while the copy slot is busy.
                    expected_stage_source.filesystem_identity = source_identity
                if source_identity != expected_stage_source.filesystem_identity:
                    return Controller.MoveFromStagingResult.DEFERRED
            if not stat.S_ISREG(source_stat.st_mode):
                return Controller.MoveFromStagingResult.FAILED

            native_binding, native_peers = None, None
            if sys.platform.startswith("linux") and native_scope is not None and self.__retirement_config_path() and \
                    source_stat.st_dev == os.fstat(destination_parent_fd).st_dev:
                if self.__copy_ownership is None or not isinstance(self.__local_scan_process, ScannerProcess):
                    return Controller.MoveFromStagingResult.DEFERRED
                native_binding = self.__native_child_binding(native_scope, resolved), source_stat
                native_peers = tuple(
                    path for key, pair in self.__path_pairs_by_id.items()
                    if key != path_pair_id and getattr(pair, "enabled", True)
                    for path in (self.__get_staging_path(key), pair.local_path)
                )

            def resume_still_authorized() -> bool:
                if not resume_authorized or child_resume is None or resume_receipt is None:
                    return False
                try:
                    current = os.lstat(anchored_source)
                    for suffix in (Constants.LFTP_TEMP_FILE_SUFFIX, ".lftp-pget-status",
                                   Constants.LFTP_TEMP_FILE_SUFFIX + ".lftp-pget-status"):
                        try:
                            os.lstat(anchored_source + suffix)
                        except FileNotFoundError:
                            continue
                        return False
                    return (self.__child_copy_source_identity(current) == source_identity and
                            (current.st_size, current.st_mtime_ns // 1_000_000_000) == child_resume.child_resume_source_identity and
                            self.__child_resume_receipt_current(root_name, child_name, path_pair_id,
                                                                child_resume, resume_receipt))
                except Exception:
                    return False

            return (
                (staging_root, final_root, anchored_source, anchored_destination),
                _ChildPublicationBoundary(
                    self._placement_fence(PlacementCommandScope(root_name, child_name, path_pair_id),
                                          expected_stage_source),
                    stopped_parent_authorized=resume_still_authorized if resume_authorized else None,
                    copy_preparation=self.__copy_ownership.child_attempt(
                        path_pair_id, root_name, child_file_id,
                    ) if self.__copy_ownership is not None else None,
                    copy_paths=(source_path, destination_path),
                    copy_parents=(source_parent_fd, destination_parent_fd),
                    defer_completed_scan=defer_completed_scan,
                    batch_authority_current=batch_authority_current,
                    native_retirement=native_binding,
                    native_peer_roots=native_peers,
                ),
            )

        move_token = self._reserve_move_attempt(child_file_id)
        if move_token is None:
            return Controller.MoveFromStagingResult.DEFERRED
        handed_off = False
        try:
            preparation = None
            try:
                with ExitStack() as parents:
                    preparation = prepare_child(parents)
                    if isinstance(preparation, Controller.MoveFromStagingResult):
                        result = preparation
                    else:
                        anchored_paths, boundary = preparation
                        result = self.__move_from_staging(
                            child_name, path_pair_id, anchored_paths=anchored_paths,
                            automatic_move_boundary=boundary, retirement_journal_enabled=False,
                        )
                        continuation = boundary.native_continuation
                        if continuation is not None and continuation.step is placement_publication.NativeChildPublishStep.PREPARE:
                            assert native_scope is not None and boundary.native_retirement is not None
                            binding, expected = boundary.native_retirement
                            move = NativeChildPlacement(binding)
                            native_children = self.__native_children
                            # A fast worker may finish before this update pass
                            # can harvest it. Bound its retained descriptors too.
                            lane = self.__copy_ownership.child_attempt(
                                path_pair_id, root_name, child_file_id, native=True,
                                retained_preparations=native_children.retained_preparations(native_scope.pair_id),
                            )
                            if lane is not None and move.prepare(lane, expected, anchored_paths, parents):
                                boundary.native_placement = move
                                native_children.register(NativeChildAttempt(
                                    native_scope, placement=move, reservation=move_token,
                                    authority=_NativeChildAuthority(boundary, child_resume if resume_authorized else None),
                                ))
                                handed_off = True
                                self.wake_process()
                            return result
                        if (resume_authorized and result == Controller.MoveFromStagingResult.COMPLETED and
                                child_resumes.get(child_file_id) is child_resume):
                            child_resumes.pop(child_file_id, None)
            except Exception:
                result = Controller.MoveFromStagingResult.FAILED
            self.__record_staging_child_result(child_name, path_pair_id, result, max_failures=max_failures)
            if result is not MoveFromStagingResult.COMPLETED and native_scope is not None and isinstance(preparation, tuple) and \
                    boundary.native_retirement is not None and retirement_journal.path_exists(boundary.native_retirement[0].path):
                self.__native_children.remember(native_scope, boundary.native_retirement[0])
            return result
        finally:
            if not handed_off:
                self._release_move_attempt(child_file_id, move_token)

    def __record_staging_child_result(
            self, child_name: str, path_pair_id: Optional[str], result: MoveFromStagingResult,
            *, max_failures: int = 4, request_active_scan: bool = True,
    ) -> None:
        child_file_id = ModelFile.build_file_id(child_name, path_pair_id)
        if result in (Controller.MoveFromStagingResult.COMPLETED,
                      Controller.MoveFromStagingResult.ALREADY_COMPLETED):
            getattr(self, "_Controller__child_final_move_failure_counts", {}).pop(child_file_id, None)
            getattr(self, "_Controller__child_final_move_retry_due", {}).pop(child_file_id, None)
            child_file = ModelFile(child_name, False)
            child_file.path_pair_id = path_pair_id
            self._record_download_completion(child_file)
            self.__persist.downloaded_file_names.add(child_file_id)
            self.__model_builder.set_downloaded_files(self.__persist.downloaded_file_names)
            if result == Controller.MoveFromStagingResult.COMPLETED:
                self.__persist.final_move_succeeded_file_names.add(child_file_id)
                self._mark_successful_final_move_handoff(child_file_id)
                if request_active_scan:
                    self._mark_current_process_final_publication(child_file_id)
                else:
                    self.__record_current_process_final_publication(child_file_id)
                if self.__pending_queues:
                    root_file_id = ModelFile.build_file_id(child_name.split("/", 1)[0], path_pair_id)
                    self.__pending_queues.record_final_folder_child(root_file_id)
            self._sync_final_move_succeeded_files_to_model()
            record_completion_arbitration = getattr(
                self.__model_builder, "record_lifecycle_completion_arbitration", None,
            )
            hook_callable = callable(record_completion_arbitration)
            effective_gate = None
            breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
            public_gate = getattr(breadcrumb_trace, "is_effectively_enabled", None)
            if callable(public_gate):
                try:
                    public_gate_result = public_gate("finalization.child", "info")
                except Exception:
                    public_gate_result = None
                if type(public_gate_result) is bool:
                    effective_gate = public_gate_result
            self.__record_child_completion_hook_breadcrumb(
                child_file_id,
                "entered",
                hook_callable,
                effective_gate,
            )
            try:
                if hook_callable:
                    record_completion_arbitration(
                        child_file_id,
                        "completed" if result == Controller.MoveFromStagingResult.COMPLETED
                        else "already_completed",
                        self.has_current_process_final_publication(child_file),
                    )
            except Exception:
                self.__record_child_completion_hook_breadcrumb(
                    child_file_id, "error", hook_callable, effective_gate, "hook_exception",
                )
            else:
                self.__record_child_completion_hook_breadcrumb(
                    child_file_id, "returned", hook_callable, effective_gate,
                )
        elif result in (Controller.MoveFromStagingResult.FAILED,
                        Controller.MoveFromStagingResult.CONFLICT):
            count = min(max_failures,
                        self.__child_final_move_failure_counts.get(child_file_id, 0) + 1)
            self.__child_final_move_failure_counts[child_file_id] = count
            if count < max_failures:
                self.__child_final_move_retry_due[child_file_id] = datetime.now() + timedelta(
                    seconds=self.__MOVE_RETRY_DELAYS[count - 1]
                )

    @staticmethod
    def __open_contained_finalization_parent(root: str, components: list[str], create: bool) -> Optional[int]:
        """Hold a no-follow directory descriptor for a contained child parent."""
        if os.name != "posix" or not os.path.isdir("/proc/self/fd"):
            return None
        o_directory = getattr(os, "O_DIRECTORY", None)
        o_no_follow = getattr(os, "O_NOFOLLOW", None)
        if type(o_directory) is not int or type(o_no_follow) is not int or \
                os.open not in os.supports_dir_fd or os.mkdir not in os.supports_dir_fd:
            return None
        flags = os.O_RDONLY | o_directory | o_no_follow
        descriptor: Optional[int] = None
        try:
            descriptor = os.open(root, flags)
            for component in components:
                if not component or component in (".", ".."):
                    return None
                try:
                    child = os.open(component, flags, dir_fd=descriptor)
                except FileNotFoundError:
                    if not create:
                        return None
                    os.mkdir(component, dir_fd=descriptor)
                    child = os.open(component, flags, dir_fd=descriptor)
                parent_descriptor = descriptor
                descriptor = child
                os.close(parent_descriptor)
            result = descriptor
            descriptor = None
            return result
        except OSError:
            return None
        finally:
            if descriptor is not None:
                try:
                    os.close(descriptor)
                except OSError:
                    pass

    def _reset_move_retry_rebuild_gate(self, file_id: str) -> None:
        gate = getattr(self, "_Controller__move_retry_rebuild_gate", None)
        reset = getattr(gate, "reset", None)
        if callable(reset):
            reset(file_id)

    def _clear_move_retry_state(self, file_id: str, *, clear_failure_marker: bool = True) -> None:
        """Retire the retry state for one completed canonical file."""
        if clear_failure_marker:
            self.__persist.move_failure_counts.pop(file_id, None)
        self._reset_move_retry_rebuild_gate(file_id)
        self.__deferred_move_file_ids.discard(file_id)
        self.__move_retry_due.pop(file_id, None)

    def __source_has_lftp_temp_artifact(self, staging_path: str, src: str, file_id: str) -> bool:
        suffix = Constants.LFTP_TEMP_FILE_SUFFIX
        try:
            resolved_staging_root = os.path.realpath(staging_path)
            resolved_src = os.path.realpath(src)
        except OSError:
            return False

        if os.path.islink(src):
            return False

        try:
            if os.path.normcase(os.path.commonpath([resolved_staging_root, resolved_src])) != os.path.normcase(resolved_staging_root):
                return False
        except ValueError:
            return False

        def is_contained(candidate: str) -> bool:
            try:
                return os.path.normcase(os.path.commonpath([
                    resolved_staging_root, os.path.realpath(candidate)
                ])) == os.path.normcase(resolved_staging_root)
            except (OSError, ValueError):
                return False

        def remote_leaf_exists(relative_path: str) -> bool:
            try:
                result = self.__model_builder.is_remote_leaf_path(file_id, relative_path)
            except Exception:
                return False
            return result if type(result) is bool else False

        def visit(candidate: str, relative_path: str) -> bool:
            if not is_contained(candidate):
                return True
            try:
                candidate_stat = os.lstat(candidate)
            except OSError:
                return True
            if stat.S_ISLNK(candidate_stat.st_mode):
                return True
            if not stat.S_ISDIR(candidate_stat.st_mode):
                # A remote leaf really named ``foo.lftp`` is payload.  An
                # otherwise absent ``foo.lftp`` beside remote ``foo`` is the
                # pget artifact and must remain in staging.
                return is_lftp_artifact(relative_path, remote_leaf_exists)
            try:
                with os.scandir(candidate) as entries:
                    for entry in entries:
                        child_relative = entry.name if not relative_path else relative_path + "/" + entry.name
                        if visit(entry.path, child_relative):
                            return True
            except OSError:
                return True
            return False

        # A single file whose requested name itself ends in .lftp remains a
        # supported payload.  Directory descendants use the remote scan to
        # distinguish a real ``foo.lftp`` from a pget temporary for ``foo``.
        if os.path.isdir(src) and not os.path.islink(src):
            return visit(src, "")
        return os.path.lexists(src + suffix) or os.path.lexists(src + ".lftp-pget-status")

    def __local_delete_scope(self, file: ModelFile) -> LocalDeleteScope:
        path_pair = self.__get_path_pair(file.path_pair_id)
        stage = self.__get_staging_path(file.path_pair_id)
        return LocalDeleteScope(
            path_pair.local_path if path_pair is not None else self.__legacy_local_path,
            stage if path_pair is not None or file.path_pair_id is None else self.__get_staging_path(),
            stage,
            self.__canonical_relative_transfer_path(file), bool(file.is_dir),
            file.local_size is not None, file.state == ModelFile.State.MOVE_FAILED,
        )

    def __absent_move_failure_repair_blocker(self, file: ModelFile) -> Optional[str]:
        """Return why an explicit metadata-only Delete Local repair is unsafe."""
        path_pair = self.__get_path_pair(file.path_pair_id)
        if file.path_pair_id is None or path_pair is None or getattr(path_pair, "enabled", False) is not True:
            return "Final move reset requires an enabled path pair"
        if file.state != ModelFile.State.MOVE_FAILED or file.local_present or file.local_size is not None:
            return "Final move reset requires authoritative local absence"
        if self.__persist.move_failure_counts.get(file.file_id, 0) < Controller.__MAX_MOVE_FAILURES:
            return "Final move reset requires a terminal failure marker"
        if not file.remote_present or file.remote_size is None or not file.remote_has_transferable_content:
            return "Final move reset requires transferable remote content"
        if not bool(getattr(self, "_Controller__last_local_reconciliation_healthy", False)) or \
                not bool(getattr(self, "_Controller__last_remote_reconciliation_healthy", False)) or \
                not self.is_path_pair_reconciled(file.path_pair_id):
            return "Final move reset requires current local and remote scans"

        status_cache_expires_at = getattr(self, "_Controller__lftp_status_cache_expires_at", None)
        current_status_authority = bool(getattr(self, "_Controller__lftp_idle_status_authoritative", False)) or (
            isinstance(status_cache_expires_at, datetime) and datetime.now() <= status_cache_expires_at
        )
        if getattr(self.__lftp, "last_status_poll_healthy", False) is not True or \
                bool(getattr(self, "_Controller__lftp_status_poll_retry_active", False)) or \
                not current_status_authority:
            return "Final move reset requires current transfer status"
        if file.file_id in self.__model_builder.get_unresolved_staging_collision_file_ids() or \
                self._has_active_collision_comparison(file.full_path, file.path_pair_id):
            return "Final move reset is blocked by unresolved staging work"

        if file.file_id in self.__path_pair_busy_file_ids_locked(
                file.path_pair_id, ignored_dispatch_file_id=file.file_id
        ) or file.file_id in getattr(self, "_Controller__move_retry_due", {}):
            return "Final move reset is blocked by active transfer work"
        return None

    def __has_current_lftp_ownership_census(self) -> bool:
        statuses = self.__last_lftp_statuses
        expiry = self.__lftp_status_cache_expires_at
        current = isinstance(expiry, datetime) and datetime.now() <= expiry
        # An empty same-epoch census remains authoritative while the single
        # backend owner is idle. Dispatch and lifecycle advance retire it.
        idle = self.__lftp_idle_status_authoritative and statuses == []
        return (isinstance(statuses, list) and (current or idle) and
                getattr(self.__lftp, "last_status_poll_healthy", False) is True and not self.__lftp_status_poll_retry_active and
                self.__lftp_owner.status_future is None and
                (not isinstance(self.__lftp, Lftp) or self._has_current_complete_lftp_membership(statuses)) and
                all(status.path_pair_id in self.__path_pairs_by_id for status in statuses))

    def _pending_regular_completion_ownership_clear(self, file: ModelFile) -> bool:
        """Use the updater's work-state transaction to disprove overlapping work."""
        pair_id = file.path_pair_id
        if (file.is_dir or file.full_path != file.name or pair_id is None or pair_id not in self.__path_pairs_by_id or
                self.__path_pair_refresh_requested or pair_id in self.__path_pair_relocation_reservations or
                not isinstance(self.__lftp, Lftp) or not self.__has_current_lftp_ownership_census()):
            return False

        def overlaps_or_unknown(file_id: object) -> bool:
            try:
                scoped = json.loads(file_id) if isinstance(file_id, str) else None
            except ValueError:
                return True
            if not isinstance(scoped, list) or len(scoped) != 2 or not isinstance(scoped[0], str) or \
                    scoped[0] not in self.__path_pairs_by_id or not isinstance(scoped[1], str):
                return True
            return scoped[0] == pair_id and self.__pending_completion_overlaps_scope(scoped[1], file.name)

        busy = self.__path_pair_busy_file_ids_locked(
            pair_id, ignored_pending_completion_file_id=file.file_id,
        )
        # A queued command may still carry a relative alias instead of a
        # canonical ID. The pair-specific busy snapshot resolved its scope.
        if any(self.__pending_completion_overlaps_scope(
                json.loads(file_id)[1] if self.__file_id_targets_path_pair(file_id, pair_id) else file_id,
                file.name,
        ) for file_id in busy):
            return False
        if any(overlaps_or_unknown(file_id) for file_id in self.__deferred_queue_intents) or \
                any(overlaps_or_unknown(file_id) for file_id in self.__accepted_child_resumes):
            return False
        if any(map(overlaps_or_unknown, self.__lftp_owner.non_status_file_ids())):
            return False
        return self.__pending_regular_scope_is_disjoint(pair_id)

    def __pending_regular_scope_is_disjoint(self, pair_id: str) -> bool:
        """Prove staging and Final separation, including Linux bind aliases."""
        if not sys.platform.startswith("linux"):
            return False
        try:
            roots = self.__child_census_roots()
            inventory = _child_census_inventory(self.__last_lftp_statuses, roots)
            if inventory is None:
                return False
            mounts = self.__linux_mountinfo_roots()
            locations = {
                key: (backing_directory(staging, mounts), backing_directory(self.__path_pairs_by_id[key].local_path, mounts))
                for key, (_, staging) in roots.items()
            }
            for key, location in locations.items():
                if key == pair_id:
                    continue
                for _, target_device, target_backing in locations[pair_id]:
                    if any(device != target_device or path_contains(target_backing.casefold(), backing.casefold()) or
                           path_contains(backing.casefold(), target_backing.casefold())
                           for _, device, backing in location):
                        return False
            for (key, relative), statuses in inventory.items():
                stage = locations[key][0][0]
                if not path_contains(stage, os.path.realpath(os.path.join(stage, relative))) or any(
                        not path_contains(stage, os.path.realpath(status.local_path)) for status in statuses):
                    return False
        except (OSError, ValueError, TypeError, KeyError, AttributeError):
            return False
        return True

    def _partial_local_scan_protected_roots(self, pair_id: Optional[str]) -> Optional[set[str]]:
        """Read exact root owners while the updater holds the work-state lock."""
        if self.__path_pair_refresh_requested or pair_id in self.__path_pair_relocation_reservations or \
                not self.__has_current_lftp_ownership_census():
            return None
        busy = self.__path_pair_busy_file_ids_locked(pair_id)
        for file_ids in (self.__deferred_queue_intents, self.__accepted_child_resumes,
                         getattr(self, "_Controller__transient_final_sources", {}), self.__move_retry_due):
            busy.update(file_id for file_id in file_ids if self.__file_id_targets_path_pair(file_id, pair_id))
        for file_id in self.__lftp_owner.non_status_file_ids():
            if file_id is None:
                return None
            if self.__file_id_targets_path_pair(file_id, pair_id):
                busy.add(file_id)

        protected = set()
        for file_id in busy:
            if not self.__file_id_targets_path_pair(file_id, pair_id):
                return None
            path = json.loads(file_id)[1]
            if not isinstance(path, str) or not path:
                return None
            protected.add(path.replace("\\", "/").split("/", 1)[0])
        return protected

    def __finalized_retry_has_live_owner(
            self, file: ModelFile, names: tuple[str, ...],
            ignored_move_attempt: Optional[_ManualRetryMove[Controller.Command]] = None,
            publication_controls: Optional[_PlacementControls] = None,
    ) -> bool:
        if not self.__has_current_lftp_ownership_census():
            return True

        overlaps = ScopedOwnerOverlap(file.path_pair_id, names)
        busy = self.__path_pair_busy_file_ids_locked(
            file.path_pair_id, file.file_id, ignored_move_attempt=ignored_move_attempt,
            publication_controls=publication_controls,
        )
        busy.update(self.__deferred_queue_intents)
        busy.update(self.__accepted_child_resumes)
        if any(map(overlaps, busy)):
            return True
        return any(file_id is None or overlaps(file_id) for file_id in self.__lftp_owner.non_status_file_ids())

    def __capture_retry_move_admission(self, command: Command, file: ModelFile) -> RetryMoveAdmissionSnapshot:
        pair_id = file.path_pair_id
        named_root = pair_id is not None and file.is_dir and file.full_path == file.name
        stopped = named_root and self.__is_explicitly_stopped(file.name, pair_id)
        stopped_root = stopped and command.retry_move_guard is None and self.__is_previously_downloaded(file.name, pair_id)
        receipt = command.retry_root_result
        coverage = self.__model_builder.has_complete_local_coverage
        if not stopped_root and receipt is None and coverage(file.file_id):
            return RetryMoveAdmissionSnapshot(covered=True)

        rejected = RetryMoveAdmissionSnapshot(stopped_root=stopped_root)
        if not named_root or stopped != stopped_root or pair_id not in self.__reconciled_remote_path_pair_ids or \
                self.__path_pair_refresh_requested:
            return rejected
        copy = command.retry_move_copy
        if copy is not None and self.__move_attempt_reservations.get(file.file_id) is not copy:
            return rejected
        if receipt is not None and (receipt[1] is None or receipt[0].invalidated.is_set()):
            return rejected
        pair = self.__get_path_pair(pair_id)
        if pair is None or not pair.enabled:
            return rejected
        staging = self.__get_staging_path(pair_id)
        if not staging or not pair.local_path:
            return rejected
        scopes = retry_root_logical_scopes(file.name, staging, pair.local_path)

        selected_scan = None
        if not stopped_root:
            proof = self.__current_local_root_scan_proof(file)
            if proof is None:
                return rejected
            _, session, generation = proof
            if not coverage(
                    file.file_id, local_scan_session=session, local_scan_generation=generation,
                    reconciled_remote_path_pair_ids={pair_id},
                    local_scan_scope_tokens={pair_id: (session, generation, generation)},
            ):
                return rejected
            selected_scan = session, generation
        deadline = min(command.retry_move_census_deadline, time.monotonic() + self._FINALIZED_RETRY_INSPECTION_SECONDS)
        remote = self.__model_builder.get_remote_source_root(file.file_id)
        token = self.__scan_authority_tokens.get("remote", {}).get(pair_id)
        if remote is None or not remote.is_dir or remote.name != file.name or token is None:
            return rejected
        target = RootProofTarget(
            file.file_id, file.name, staging, pair.local_path, getattr(self.__context.config, "file_path", None),
            pair_id, pair.remote_path, tuple(
                path for key, other in self.__path_pairs_by_id.items() if key != pair_id and other.enabled
                for path in (self.__get_staging_path(key), other.local_path)
            ),
            scopes, remote, token, self.remote_delete_lifecycle_token(file), stopped, selected_scan,
        )
        staged = stopped_root and receipt is not None and receipt[1] is not None and \
            receipt[1].kind in (RootProofKind.STAGED, RootProofKind.UNPROVEN_STORAGE_LAYOUT)
        covered = staged and coverage(file.file_id)
        # Queue ingress can introduce an overlap while the coverage tree is built.
        if (copy is None or not copy.retirement_admitted) and self.__finalized_retry_has_live_owner(file, scopes, copy):
            return rejected
        return RetryMoveAdmissionSnapshot(covered, stopped_root, target, deadline)

    def __completed_root_inspection(self, authority: RootProofAuthority) -> Callable[[], Optional[RootProof]]:
        return partial(
            inspect_completed_root, authority.target, authority.deadline,
            max_entries=self._FINALIZED_RETRY_MAX_ENTRIES, max_depth=self._FINALIZED_RETRY_MAX_DEPTH,
            safe_candidate=Controller.__safe_final_move_candidate,
            journal_path=retirement_journal.marker_path,
            contains_mount=placement_publication.has_linux_mountpoint_at_or_below,
            open_parent=Controller.__open_contained_finalization_parent,
        )

    def __bind_manual_retry_copy(
            self, command: Command, authority: RootProofAuthority, staging: str, final: str,
    ) -> Optional[_ManualRetryMove[Controller.Command]]:
        target = authority.target
        attempt = self._automatic_root_copy_attempt(target.pair_id, target.file_id)
        if attempt is None:
            return None

        def finish_invalidation(root: str, token: int, mutated: bool) -> None:
            updater = getattr(self, "_Controller__updater", None)
            finish = getattr(updater, "finish_final_move_local_root_invalidation", None)
            if callable(finish):
                finish(root, target.pair_id, token, mutated)

        def capture_copy_permit(retiring: bool) -> placement_publication.CopyPublicationPermit:
            remote = self.__model_builder.get_remote_source_root(target.file_id)
            token = self.__scan_authority_tokens.get("remote", {}).get(target.pair_id)
            receipt = command.retry_root_result
            return partial(self.__try_prepared_copy_publication, move, remote, token, receipt, retiring)

        scope = PlacementCommandScope.retry(target.name, target.pair_id, target.logical_scopes)
        move = _ManualRetryMove(self._placement_fence(scope), command, authority, attempt, (staging, final),
                                finish_invalidation, capture_copy_permit)
        return move

    def __try_prepared_copy_publication(
            self, move: _ManualRetryMove[Command], remote: Optional[SystemFile], token: object,
            receipt: Optional[tuple[RootProofAuthority, Optional[RootProof]]], retiring: bool,
            operation: Callable[[], None],
    ) -> bool:
        target = move.authority.target
        with self.__try_placement_commit() as controls:
            if controls is None or len(self.__command_queue.queue) > 64:
                return False
            pair = self.__get_path_pair(target.pair_id)
            if (not getattr(pair, "enabled", False) or self.__get_staging_path(target.pair_id) != target.staging_root
                    or pair.local_path != target.final_root or pair.remote_path != target.remote_path
                    or self.__retirement_config_path() != target.config_path
                    or target.pair_id not in self.__reconciled_remote_path_pair_ids
                    or self.__move_attempt_reservations.get(target.file_id) is not move
                    or not (move.prepared_retirement_is_current(controls) if retiring else
                            move.native_completion_is_current(controls))
                    or move.command.retry_root_result is not receipt
                    or remote is None or self.__model_builder.get_remote_source_root(target.file_id) is not remote
                    or self.__scan_authority_tokens.get("remote", {}).get(target.pair_id) != token):
                return False
            try:
                file = self.__model.get_file(target.file_id)
            except ModelError:
                return False
            if (file is None or self.__finalized_retry_has_live_owner(file, target.logical_scopes, move, controls)
                    or receipt is None or receipt[1] is None or (not retiring and not receipt[1].is_current())):
                return False
            operation()
            return True

    def __make_retry_moves(self) -> RetryMoveCoordinator:
        return RetryMoveCoordinator(
            self.wake_process, self.logger,
            RetryMoveOperations(
                observe_claim=self.get_retry_move_claim_observation,
                has_failed_move=self.__retry_move_is_failed,
                inspect_collision=self.__retry_move_collision,
                collision_evidence=self.__retry_move_collision_evidence,
                complete_membership=self._has_current_complete_lftp_membership,
                idle_for_collision=self.__retry_move_idle_for_collision,
                explain_refusal=self.__retry_move_authority_details,
                request_poll=self.__request_retry_move_status_poll,
                target_snapshot=self.__capture_retry_move_admission,
                inspect_root=self.__completed_root_inspection,
                mounts=Controller.__linux_mountinfo_roots,
                root_scope_current=lambda file, lifecycle: not self.__path_pair_refresh_requested and
                self.remote_delete_lifecycle_token(file) == lifecycle,
                reserve_selected_scan=self.__reserve_retry_move_selected_scan,
                bind_copy=self.__bind_manual_retry_copy,
                reserve=lambda file_id, owner: self._reserve_move_attempt(file_id, root_proof=owner),
                release=self._release_move_attempt,
                settle_collision=self.__start_retry_collision_terminal,
                place=self.__place_manual_retry_move,
                publish_completion=self.__publish_retry_move_completion,
                defer_collision=self.__hold_retry_move_collision,
            ),
        )

    def __retry_move_is_failed(self, file: ModelFile) -> bool:
        return (file.state == ModelFile.State.MOVE_FAILED and
                self.__persist.move_failure_counts.get(file.file_id, 0) >= self.__MAX_MOVE_FAILURES)

    def __reserve_retry_move_selected_scan(
            self, file: ModelFile, selected_scan: Optional[tuple[str, int]],
    ) -> tuple[bool, Optional[object]]:
        scanner = getattr(self, "_Controller__local_scan_process", None)
        lock = getattr(scanner, "root_scan_admission_lock", None)
        if not callable(getattr(lock, "__enter__", None)):
            return False, None
        # Move ownership is bound to the current scan. Native mutation uses its own fences.
        with lock:
            if selected_scan is None:
                # The guarded collision route retains its established current-scan gate.
                scan_current = self.__has_current_local_root_scan_proof(file)
            else:
                proof = self.__current_local_root_scan_proof(file)
                scan_current = proof is not None and proof[1:] == selected_scan
            if not scan_current:
                return False, None
            return True, self._reserve_move_attempt(file.file_id)

    def __retry_move_census_current(self, pair_id: str) -> bool:
        return pair_id in self.__reconciled_remote_path_pair_ids and self.__has_current_lftp_ownership_census()

    def __retry_move_collision(self, file: ModelFile, fallback: bool) -> RetryMoveCollision:
        prior_claim = getattr(self, "_Controller__collision_compare_claim", None)
        owned_claim = self.__completed_manual_retry_collision_claim(file.file_id)
        paths = None
        if owned_claim is not None and file.is_dir:
            defer_reads = not fallback and file.path_pair_id is not None and file.full_path == file.name and \
                os.name == "posix" and isinstance(self.__local_scan_process, ScannerProcess) and \
                getattr(self.__get_path_pair(file.path_pair_id), "enabled", False)
            paths = self.__manual_retry_collision_paths(file, owned_claim, native=not defer_reads)
        conflicts = file.is_dir and paths is None if owned_claim is not None else \
            self._has_active_collision_comparison(file.full_path, file.path_pair_id)
        unresolved = not conflicts and (
            paths is not None or self.__model_builder.has_unresolved_staging_collision(file.file_id))
        return RetryMoveCollision(prior_claim, owned_claim, paths, conflicts, unresolved)

    def __retry_move_collision_evidence(
            self, file: ModelFile, collision: RetryMoveCollision, guard: Optional[str],
    ) -> RetryMoveCollisionEvidence:
        # A terminal collision needs scanner identity. Equally sized and
        # timestamped local leaves may both be stale relative to remote.
        terminalizable = self.__model_builder.get_terminalizable_staging_collision_file_ids()
        identity = getattr(self.__model_builder, "has_verified_staging_collision_remote_identity", None)
        paths = collision.claimed_paths
        verified = callable(identity) and (
            identity(file.file_id, claimed_paths=paths) is True if paths is not None else
            file.file_id in terminalizable and identity(file.file_id) is True
        )
        reconciled = self.is_path_pair_reconciled(file.path_pair_id)
        held_scan = (not reconciled and file.path_pair_id is not None and paths is not None and
                     collision.owned_claim is collision.prior_claim and verified and
                     self.__has_current_local_root_scan_proof(file))
        if held_scan and guard is None:
            subject = hashlib.sha256(file.file_id.encode("utf-8")).hexdigest()
            held_scan = self.get_retry_move_claim_observation(subject)["state"] == "equal"

        statuses = getattr(self, "_Controller__last_lftp_statuses", None)
        active = {
            ModelFile.build_file_id(name, pair) for name, pair, _ in
            (*self.__active_downloading_file_names, *self.__active_extracting_file_names)
        }
        active.update(status.file_id for status in statuses or [] if getattr(status, "state", None) in (
            LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING,
        ))
        active.update(process.file_id for process in self.__command_processes
                      if isinstance(getattr(process, "file_id", None), str))
        active.update(file_id for file_id in getattr(self, "_Controller__pending_command_dispatch_file_ids", set())
                      if isinstance(file_id, str) and file_id != file.file_id)
        for attribute in ("_Controller__pending_extract_file_ids", "_Controller__pending_validation_file_ids"):
            active.update(file_id for file_id in getattr(self, attribute, ()) if isinstance(file_id, str))
        active.update(self.__pending_queues)
        pending_intents = getattr(self, "_Controller__deferred_queue_intents", None)
        if isinstance(pending_intents, dict):
            active.update(pending_intents)
        refusal = None
        if not reconciled and not held_scan:
            refusal = "selected_scan_unreconciled"
        elif file.path_pair_id is None and (
                not getattr(self, "_Controller__last_local_reconciliation_healthy", False) or
                not getattr(self, "_Controller__last_remote_reconciliation_healthy", False)):
            refusal = "legacy_scan_unhealthy"
        elif not verified:
            refusal = "collision_identity_unverified"
        elif file.file_id in active:
            refusal = "target_work_active"
        elif self.__is_explicitly_stopped(file.full_path, file.path_pair_id):
            refusal = "target_stopped"

        expires_at = getattr(self, "_Controller__lftp_status_cache_expires_at", None)
        return RetryMoveCollisionEvidence(
            held_scan, refusal, active, statuses,
            self.__lftp_owner.status_future is not None,
            getattr(self.__lftp, "last_status_poll_healthy", False) is True and
            not bool(getattr(self, "_Controller__lftp_status_poll_retry_active", False)),
            not isinstance(expires_at, datetime) or datetime.now() > expires_at,
            getattr(self, "_Controller__lftp_idle_status_authoritative", False) is True,
            self.__uses_async_lftp_owner(), self.remote_delete_lifecycle_token(file),
            getattr(self, "_Controller__progress_publication_epoch", 0),
            getattr(self, "_Controller__status_diagnostic_snapshot", None),
        )

    def __retry_move_idle_for_collision(self, file: ModelFile) -> bool:
        return not self.__path_pair_busy_file_ids_locked(
            file.path_pair_id, file.file_id,
            pending_completion_scope=file.full_path if file.path_pair_id is not None else None,
        ) and not any(operation.action != "status" for operation in self.__lftp_owner.operations())

    def __request_retry_move_status_poll(self, now: datetime) -> None:
        self.__next_lftp_status_poll_at = now

    def __capture_retry_collision_target(
            self, file: ModelFile, scanner: ScannerProcess, pair: PathPair, staging: str,
    ) -> RootProofTarget | None:
        pair_id, final = file.path_pair_id, pair.local_path
        remote = self.__model_builder.get_remote_source_root(file.file_id)
        token = read_scan_token(self.__scan_authority_tokens.get("remote", {}).get(pair_id))
        snapshot = scanner.root_scan_authority_snapshot(pair_id)
        if remote is None or token is None or snapshot is None or (
                not self.is_path_pair_reconciled(pair_id) and not self.__has_current_local_root_scan_proof(file)):
            return None
        peers = tuple(
            path for key, other in self.__path_pairs_by_id.items() if key != pair_id and getattr(other, "enabled", False)
            for path in (self.__get_staging_path(key), other.local_path)
        )
        return RootProofTarget(
            file.file_id, file.name, staging, final, getattr(self.__context.config, "file_path", None),
            pair_id, pair.remote_path, peers, retry_root_logical_scopes(file.name, staging, final),
            remote, token, self.remote_delete_lifecycle_token(file), False, snapshot[:2],
        )

    def __capture_retry_first_claim(self, command: Command, file: ModelFile) -> _RetryFirstClaim | None:
        pair_id = file.path_pair_id
        scanner = self.__local_scan_process
        if not file.is_dir or file.full_path != file.name or pair_id is None or not isinstance(scanner, ScannerProcess) or \
                self.__path_pair_refresh_requested:
            return None
        pair, staging = self.__get_path_pair(pair_id), self.__get_staging_path(pair_id)
        if not getattr(pair, "enabled", False) or not staging or not pair.local_path:
            return None
        with scanner.root_scan_admission_lock:
            target = self.__capture_retry_collision_target(file, scanner, pair, staging)
        return _RetryFirstClaim(
            command, target, scanner, self.__last_lftp_statuses, self.__progress_publication_epoch,
        ) if target is not None else None

    def __prepare_retry_first_claim(
            self, intent: _RetryFirstClaim, source: str, final: str,
            source_stat: os.stat_result, final_stat: os.stat_result,
            *, merge_roots: tuple[str, str] | None = None,
    ) -> bool:
        target = intent.target
        owner = _CollisionPreparation(
            intent, target.name, source, final,
            collision_claim.regular_signature(source_stat), collision_claim.regular_signature(final_stat),
            getattr(self, "_Controller__collision_compare_epoch", 0), 0, target.remote_token,
            None, _MoveMutationTracker(target.file_id), CollisionLeafTrace(gate="claim"),
            merge_roots=merge_roots,
        )
        return self.__prepare_collision_claim(owner, target.staging_root, target.final_root)

    def __prepare_next_retry_merge_claim(
            self, intent: _RetryFirstClaim, stage: str, final: str, candidates: set[str],
    ) -> bool:
        source = min(candidates, key=lambda path: os.path.relpath(path, stage).split(os.sep))
        relative = os.path.relpath(source, stage)
        destination = self.__safe_final_move_candidate(final, relative)
        if destination is None:
            return False
        try:
            source_stat, final_stat = os.lstat(source), os.lstat(destination)
        except OSError:
            return False
        return (
            equivalent_leaf(source_stat, final_stat) and self.__cached_collision_outcome(source, destination) is None and
            self.__prepare_retry_first_claim(intent, source, destination, source_stat, final_stat, merge_roots=(stage, final))
        )

    def __start_retry_collision_terminal(
            self, command: Command, file: ModelFile, collision: RetryMoveCollision,
    ) -> bool | RetryMoveFailure:
        claim, pair_id = collision.owned_claim, file.path_pair_id
        scanner = self.__local_scan_process
        if claim is None or pair_id is None or file.full_path != file.name or not isinstance(scanner, ScannerProcess) or \
                self.__path_pair_refresh_requested:
            return False
        pair = self.__get_path_pair(pair_id)
        staging = self.__get_staging_path(pair_id)
        if not getattr(pair, "enabled", False) or not staging or not pair.local_path:
            return False
        admission = None
        if collision.paths is not None:
            relatives = self.__collision_move_relative_paths(file.file_id)
            admission = RetryCollisionAdmission.capture(collision.paths, relatives) if relatives is not None else None
            if admission is None:
                return RetryMoveFailure.coverage("collision_identity_unverified")
            remaining = admission.remaining
        else:
            resolved = self.__resolve_safe_final_move_paths(file.name, pair_id)
            if resolved is None:
                return False
            _, _, src, dst = resolved
            sources = self.__collision_move_required_sources(src, file.file_id)
            if sources is None or claim.original not in sources or \
                    not self.__collision_move_source_has_physical_proof(src, dst, file.file_id, sources):
                return False
            remaining = frozenset(sources - {claim.original})
        with scanner.root_scan_admission_lock:
            target = self.__capture_retry_collision_target(file, scanner, pair, staging)
            if target is None or target.selected_scan is None:
                return RetryMoveFailure.coverage("selected_scan_unreconciled")
            authority = RootProofAuthority(target, command.retry_move_census_deadline)
            if self._reserve_move_attempt(file.file_id, root_proof=authority) is None:
                return False
            invalidation = self.__updater.begin_final_move_local_root_invalidation(file.name, pair_id, target.selected_scan[1])
        if invalidation is None:
            self._release_move_attempt(file.file_id, authority)
            return False
        retired = RetiredRetryCollision(
            claim, authority, remaining, collision.claimed_paths or ("",),
        )
        scope = RetryCollisionSettlement(
            root=file.name, pair_id=pair_id, scanner=scanner, invalidation=invalidation,
            tracker=_MoveMutationTracker(file.file_id), command=command, retired=retired, admission=admission,
        )
        if self.__start_collision_terminal(claim, scope):
            return True
        self.__updater.finish_final_move_local_root_invalidation(file.name, pair_id, invalidation, False)
        self._release_move_attempt(file.file_id, authority)
        return False

    def __place_manual_retry_move(
            self, file: ModelFile, collision: bool, manual: Optional[_ManualRetryMove[Controller.Command]],
            retired: RetiredRetryCollision | None = None,
            first_claim: Command | None = None,
    ) -> MoveFromStagingResult:
        if retired is not None:
            if not self.__retired_retry_collision_current(file, retired):
                return Controller.MoveFromStagingResult.DEFERRED
            if retired.merged_root:
                return MoveFromStagingResult.COMPLETED
            return self.__move_from_staging(
                file.full_path, file.path_pair_id, require_collision_proof=True, retired_collision=retired,
            )
        if collision:
            scope = self.__capture_retry_first_claim(first_claim, file) if first_claim is not None else None
            if scope is not None:
                return self.__move_from_staging(
                    file.full_path, file.path_pair_id, require_collision_proof=True, retry_first_claim=scope,
                )
            return self.__move_from_staging(file.full_path, file.path_pair_id, require_collision_proof=True)
        if manual is not None:
            return self.__move_from_staging(file.full_path, file.path_pair_id, automatic_move_boundary=manual)
        return self.__move_from_staging(file.full_path, file.path_pair_id)

    def __retired_retry_collision_current(self, file: ModelFile, retired: RetiredRetryCollision) -> bool:
        authority = retired.authority
        target = authority.target
        scanner = self.__local_scan_process
        with self.__move_attempt_lock:
            owns_target = self.__move_attempt_reservations.get(target.file_id) is authority
        if not owns_target or authority.invalidated.is_set() or not isinstance(scanner, ScannerProcess) or \
                not self.__retry_collision_target_is_current(file, target):
            return False
        receipt = retired.merge_receipt
        if receipt is None:
            return self.__retry_collision_local_scan_is_current(file, target, scanner) and \
                self.__model_builder.has_verified_staging_collision_remote_identity(
                    file.file_id, claimed_paths=retired.claimed_paths, retired_original=True,
                )
        selected = target.selected_scan
        snapshot = scanner.root_scan_authority_snapshot(target.pair_id)
        try:
            return selected is not None and snapshot is not None and snapshot[0] == selected[0] and \
                receipt.is_current() and collision_claim.retired_collision_is_current(retired.claim)
        except OSError:
            return False

    def __retry_collision_target_is_current(self, file: ModelFile, target: RootProofTarget) -> bool:
        pair = self.__get_path_pair(file.path_pair_id)
        current_remote = self.__model_builder.get_remote_source_root(file.file_id)
        remote_token = read_scan_token(self.__scan_authority_tokens.get("remote", {}).get(target.pair_id))
        return not self.__path_pair_refresh_requested and \
            file.file_id == target.file_id and file.path_pair_id == target.pair_id and \
            self.__retry_move_is_failed(file) and self.remote_delete_lifecycle_token(file) == target.lifecycle and \
            getattr(pair, "enabled", False) and pair.local_path == target.final_root and \
            pair.remote_path == target.remote_path and self.__get_staging_path(target.pair_id) == target.staging_root and \
            not self.__is_explicitly_stopped(file.full_path, target.pair_id) and \
            target.pair_id in self.__reconciled_remote_path_pair_ids and remote_token is not None and \
            remote_token[0] == target.remote_token[0] and remote_token[1] >= target.remote_token[1] and \
            (current_remote is target.remote or current_remote == target.remote)

    def __hold_retry_move_collision(self, command: Command, file: ModelFile, prior_claim: CollisionClaim | None) -> bool:
        settlement = getattr(self, "_Controller__collision_settlement", None)
        if settlement is not None and isinstance(settlement.scope, RetryCollisionSettlement) and \
                settlement.scope.merge_sync is not None and settlement.claim is prior_claim:
            if settlement.scope.command is None:
                settlement.scope.command = command
            return settlement.scope.command is command
        preparation = getattr(self, "_Controller__collision_preparation", None)
        if preparation is not None and isinstance(preparation.intent, _RetryFirstClaim) and \
                preparation.intent.command is command:
            return True
        claim = getattr(self, "_Controller__collision_compare_claim", None)
        if claim is None or claim is prior_claim or (claim.pair_id, claim.file_id) != (file.path_pair_id, file.file_id):
            return False
        self.__adopt_retry_collision_claim(command, claim)
        return False

    def __adopt_retry_collision_claim(self, command: Command, claim: CollisionClaim) -> None:
        self.__retry_moves.collision_claim = claim
        if command.retry_move_guard is not None:
            self.__retry_moves.arm_guarded_poll(
                claim, self.__collision_compare_future, self.__retry_move_incarnation,
                self.__lftp_status_cache_expires_at, self.__lftp_status_poll_retry_seconds,
            )
        if claim.pair_id is not None:
            try:
                force_scan_with_caller(self.__local_scan_process, claim.pair_id, caller="manual_move_retry")
            except Exception:
                self.logger.warning("Unable to schedule the local scan for a held Retry Move claim")

    def __publish_retry_move_completion(
            self, file: ModelFile, result: MoveFromStagingResult, already_proved_final: bool,
            *, resume_retirement_handled: bool = False, request_scans: bool = True,
            markers_committed: bool = False,
    ) -> None:
        self._clear_move_retry_state(file.file_id, clear_failure_marker=not markers_committed)
        history = _PlacementHistory.RETAIN
        if not markers_committed:
            if not already_proved_final:
                if resume_retirement_handled:
                    self._record_download_completion(file, resume_retirement_handled=True)
                else:
                    self._record_download_completion(file)
                history = _PlacementHistory.CLEAR_EXTRACTED
            outcome = (DownloadCompletion.PLACED if result == MoveFromStagingResult.COMPLETED
                       else DownloadCompletion.ALREADY_PLACED)
            commit_terminal_markers(self.__persist, file.file_id, outcome)
        elif not already_proved_final:
            history = _PlacementHistory.PROJECT
        self.__project_completed_placement(file, result, history=history, request_scans=request_scans)

    def __project_completed_placement(
            self, file: ModelFile, result: MoveFromStagingResult, *, history: _PlacementHistory, request_scans: bool,
    ) -> None:
        if history is _PlacementHistory.PROJECT:
            self.__model_builder.set_downloaded_timestamps(self.__persist.downloaded_timestamps)
        if file.parent is None:
            self._record_completion_scan_join_breadcrumb(
                file.file_id, "downloaded_marker_added",
                {"marker_mutation": "inserted", "captured_monotonic_ns": time.monotonic_ns()},
            )
        if result == MoveFromStagingResult.COMPLETED:
            self._mark_successful_final_move_handoff(file.file_id)
            if request_scans:
                self._mark_current_process_final_publication(file.file_id)
            else:
                self.__record_current_process_final_publication(file.file_id)
        self._download_starts.complete(file.file_id)
        if history is _PlacementHistory.PROJECT:
            self.__model_builder.set_extracted_files(self.__persist.extracted_file_names)
        elif history is _PlacementHistory.CLEAR_EXTRACTED:
            self.clear_extracted_marker(file)
        self._discard_pending_completion_admission(file.file_id)
        self.__pending_completion_progress.clear_completed_presentation(file.file_id)
        self.__model_builder.set_downloaded_files(self.__persist.downloaded_file_names)
        self._sync_final_move_succeeded_files_to_model()
        record_completion_arbitration = getattr(
            self.__model_builder, "record_lifecycle_completion_arbitration", None,
        )
        if callable(record_completion_arbitration):
            record_completion_arbitration(
                file.file_id,
                "completed" if result == MoveFromStagingResult.COMPLETED
                else "already_completed",
                self.has_current_process_final_publication(file),
            )
        self.__model_builder.set_move_failed_files({
            file_id for file_id, count in self.__persist.move_failure_counts.items()
            if count >= Controller.__MAX_MOVE_FAILURES
        })
        if request_scans and history is not _PlacementHistory.RETAIN:
            args = (file.path_pair_id,) if file.path_pair_id is not None else ()
            try:
                force_scan_with_caller(self.__local_scan_process, *args, caller="manual_move_retry")
            except Exception:
                # The committed root invalidation remains eligible for periodic scan intake.
                self.logger.warning("Could not request an immediate scan after completed Retry Move", exc_info=True)

    def __complete_delete_local_lifecycle(
            self, file_id: str, path_pair_id: Optional[str], file_name: Optional[str] = None,
            file_path: Optional[str] = None,
    ) -> int:
        """Apply the shared metadata transition after a confirmed local delete."""
        self.__advance_transfer_lifecycle(file_id)
        confirm_local_delete = getattr(
            getattr(self, "_Controller__updater", None), "confirm_local_delete", None,
        )
        if callable(confirm_local_delete):
            confirm_local_delete(file_id, path_pair_id)
        confirm_local_deletions = getattr(
            self.__model_builder, "confirm_local_deletions", None,
        )
        if callable(confirm_local_deletions):
            confirm_local_deletions({file_id})
        self.__persist.move_failure_counts.pop(file_id, None)
        self._reset_move_retry_rebuild_gate(file_id)
        self.__deferred_move_file_ids.discard(file_id)
        self.__move_retry_due.pop(file_id, None)
        self.__consume_pending_completion_transaction(file_id)
        getattr(self, "_Controller__successful_final_move_handoff_file_ids", set()).discard(file_id)
        self.__persist.final_move_succeeded_file_names.discard(file_id)
        getattr(self, "_Controller__current_process_final_publication_file_ids", set()).discard(file_id)
        self._sync_final_move_succeeded_files_to_model()
        self.__model_builder.set_move_failed_files({
            failed_file_id for failed_file_id, count in self.__persist.move_failure_counts.items()
            if count >= Controller.__MAX_MOVE_FAILURES
        })
        self._download_starts.reset_after_local_delete(file_id, path_pair_id)
        if isinstance(file_name, str):
            self.__clear_resume_source_if_staging_absent(file_id, file_name, path_pair_id)
        return self.__invalidate_pending_completion_ancestor_contexts(file_path, path_pair_id)

    def __invalidate_pending_completion_ancestor_contexts(
            self, file_path: Optional[str], path_pair_id: Optional[str],
    ) -> int:
        """Invalidate only retained pending contexts for strict canonical ancestors."""
        if not isinstance(file_path, str) or not file_path:
            return 0
        invalidated = 0
        ancestor_path = os.path.dirname(file_path)
        while ancestor_path and ancestor_path != file_path:
            ancestor_id = ModelFile.build_file_id(ancestor_path, path_pair_id)
            if self.__pending_completion_progress.record(ancestor_id).has_ancestor_context:
                ModelUpdater._invalidate_pending_completion_progress_floor(self, ancestor_id)
                invalidated += 1
            file_path, ancestor_path = ancestor_path, os.path.dirname(ancestor_path)
        return invalidated

    def __has_pending_completion_transaction(self, file_id: str) -> bool:
        """Whether one exact retired-job publication still owns this row."""
        if not isinstance(file_id, str):
            return False
        pending = getattr(self, "_Controller__pending_completion_file_names", set())
        return isinstance(pending, set) and self.__pending_completion_progress.record(file_id).publication is not None and \
            any(ModelFile.build_file_id(entry[0], entry[1]) == file_id for entry in pending)

    def _discard_pending_completion_admission(self, file_id: str) -> None:
        """Forget this exact pending file and its authority-rebuild request."""
        pending = getattr(self, "_Controller__pending_completion_file_names", set())
        if isinstance(pending, set):
            self.__pending_completion_file_names = {
                entry for entry in pending
                if ModelFile.build_file_id(entry[0], entry[1]) != file_id
            }
        getattr(self, "_Controller__pending_completion_authority_rebuild_ids", set()).discard(file_id)

    def __consume_pending_completion_transaction(self, file_id: str) -> None:
        """Clear exact retired-job lifecycle state at an explicit reset boundary."""
        if not isinstance(file_id, str):
            return
        self._discard_pending_completion_admission(file_id)
        # Floors are generic retired-job lifecycle state.  The updater reads
        # any paired publication identity before clearing Model provenance, so
        # a later job's Model-owned overlay cannot be removed by this reset.
        ModelUpdater._clear_pending_completion_progress_floor(self, file_id)

    def __clear_resume_source_if_staging_absent(
            self, file_id: str, file_name: str, path_pair_id: Optional[str],
    ) -> None:
        """Forget a binding only when its guarded staging artifacts are gone."""
        staging_path = self.__get_staging_path(path_pair_id)
        target = self.__safe_final_move_candidate(staging_path, file_name) \
            if isinstance(staging_path, str) else None
        if target is None:
            return
        candidates = (
            target,
            target + Constants.LFTP_TEMP_FILE_SUFFIX,
            target + ".lftp-pget-status",
            target + Constants.LFTP_TEMP_FILE_SUFFIX + ".lftp-pget-status",
        )
        try:
            if any(os.path.lexists(candidate) for candidate in candidates):
                return
        except OSError:
            return
        self.__persist.resume_source_identities.pop(file_id, None)

    @staticmethod
    def __is_delete_command_action(action: "Controller.Command.Action") -> bool:
        return action in (
            Controller.Command.Action.DELETE_LOCAL,
            Controller.Command.Action.DELETE_REMOTE,
        )

    def __canonical_delete_command_identity(self, command: Command) -> str:
        try:
            file = self.__model.get_file(command.filename)
        except Exception:
            file = None
        file_id = getattr(file, "file_id", None)
        return file_id if isinstance(file_id, str) and file_id else command.filename

    def _has_active_command_for_file(self, file_id: str, action: Command.Action | None = None) -> bool:
        with self.__command_state_lock():
            return bool(self.__command_processes.admissions.native_for(file_id, action))

    def __has_pending_delete_local_command(self, file_id: str) -> bool:
        with self.__command_state_lock():
            return self.__command_processes.admissions.pending(file_id, Controller.Command.Action.DELETE_LOCAL)

    def __has_queued_queue_command(self, file_id: str) -> bool:
        """Whether an exact Queue command owns the next command handoff."""
        with self.__command_queue.mutex:
            return any(
                command.action == Controller.Command.Action.QUEUE and
                command.filename == file_id
                for command in self.__command_queue.queue
            )

    def __defer_delete_command(self, command: Command, deferred_commands: list[Command]) -> None:
        with self.__command_state_lock():
            if self.__command_processes.admissions.park(command):
                deferred_commands.append(command)

    def __requeue_deferred_commands(self, deferred_commands: list[Command]) -> None:
        with self.__command_state_lock():
            for command in deferred_commands:
                self.__command_processes.admissions.requeue(command)
                self.__command_queue.put(command)

    def __requeue_ready_delete_proofs(self, drain_file_ids: set[str]) -> None:
        with self.__command_state_lock():
            for command, proof in self.__command_processes.admissions.take_proofs(resume=True):
                drain_file_ids.add(proof.file_id)
                self.__command_queue.put(command)

    def __cancel_local_delete_proofs(self) -> None:
        with self.__command_state_lock():
            proofs = self.__command_processes.admissions.take_proofs(resume=False)
            self.__pending_command_dispatch_file_ids.difference_update(proof.file_id for _, proof in proofs)
        for command, proof in proofs:
            proof.future.cancel()
            CommandProcess.notify_unstarted(tuple(command.callbacks))

    def __defer_delete_worker(
            self, command: Command, deferred_commands: list[Command], *, preparing: bool = False,
            physical_file_id: str | None = None,
    ) -> bool:
        with self.__command_state_lock():
            deferred, at_capacity = self.__command_processes.defer_delete_worker(
                command, deferred_commands, preparing=preparing, physical_file_id=physical_file_id,
            )
        if at_capacity is not None:
            self.logger.debug("Deferring %s for '%s': %d active processes at cap",
                              command.action, command.filename, at_capacity)
        return deferred

    def __should_auto_purge_local_file(self, file: ModelFile) -> bool:
        return self.__auto_purge_eligible(file) and not self.__has_pending_delete_local_command(file.file_id)

    def __auto_purge_eligible(self, file: ModelFile) -> bool:
        if file.is_dir or file.remote_size is not None or file.local_size != 0:
            return False
        if file.state != ModelFile.State.DEFAULT:
            return False
        if self.__is_previously_downloaded(file.full_path, file.path_pair_id) or \
                self.__is_explicitly_stopped(file.full_path, file.path_pair_id):
            return False
        if file.file_id in self.__persist.extracted_file_names:
            return False
        return True

    def __queue_delete_local_process(self, file: ModelFile, post_callback: Callable[[], None]) -> None:
        # ModelUpdater supplies the authoritative candidate and its rescan.
        command = Controller.Command(Controller.Command.Action.DELETE_LOCAL, file.file_id, origin="auto_purge")
        command.auto_purge = AutoPurgeRequest(file.local_modified_timestamp, post_callback)
        command.lifecycle_token = self.remote_delete_lifecycle_token(file)
        self.queue_command(command)

    def __startup_recovery_owned_paths(
            self, path_pair_id: Optional[str], ignored_dispatch_file_id: Optional[str] = None,
    ) -> set[str]:
        busy_ids = self.__path_pair_busy_file_ids_locked(path_pair_id, ignored_dispatch_file_id)
        if path_pair_id is None:
            # The named-pair snapshot already includes matching pending dispatches.
            busy_ids.update(self.__pending_queues)
        busy_ids.update(self.__deferred_queue_intents)
        busy_ids.update(getattr(self, "_Controller__accepted_child_resumes", {}))
        busy_ids.update(file_id for file_id in self.__lftp_owner.non_status_file_ids() if file_id is not None)
        return startup_recovery_paths(busy_ids, path_pair_id)

    def __write_folder_resume_intent(
            self, file_id: str, identity: Optional[tuple[str, str]], *, stopped_id: Optional[str] = None,
    ) -> bool:
        writer = getattr(self, "_Controller__persist_controller_state", None)
        if writer is None:
            return False
        with self.__persist.state_transaction():
            intents = self.__persist.folder_resume_intents
            prior = intents.get(file_id)
            if prior == identity:
                return True
            if identity is None:
                intents.pop(file_id, None)
            else:
                intents[file_id] = identity
            stopped = self.__persist.stopped_file_names
            had_stop_marker = stopped_id is not None and stopped_id in stopped
            if stopped_id is not None:
                stopped.add(stopped_id)
            try:
                writer()
            except (OSError, ValueError, TypeError):
                if prior is None:
                    intents.pop(file_id, None)
                else:
                    intents[file_id] = prior
                if stopped_id is not None and not had_stop_marker:
                    stopped.discard(stopped_id)
                self.logger.warning("Could not save folder restart intent", exc_info=True)
                return False
        if identity is None:
            self.__retire_startup_folder_presentation(file_id)
        return True

    def __retire_startup_folder_presentation(self, file_id: str) -> None:
        self.__model_builder.clear_startup_folder_progress(file_id)
        # Do not acquire another shared lock for ordinary transfers or Stop.
        if self.__model.has_startup_folder_queue(file_id) is True:
            with self.__model_lock:
                self.__model.retire_startup_folder_queue(file_id)

    def __cancel_folder_resume_for(self, file: ModelFile) -> bool:
        prior = self.__folder_resume_for(file)
        if prior is None:
            return True
        folder_id, _ = prior
        return self.__write_folder_resume_intent(folder_id, None)

    def __folder_resume_for(self, file: ModelFile) -> Optional[tuple[str, tuple[str, str]]]:
        folder_id = ModelFile.build_file_id(file.full_path.split("/", 1)[0], file.path_pair_id)
        intents = getattr(self.__persist, "folder_resume_intents", None)
        intent = intents.get(folder_id) if isinstance(intents, dict) else None
        return (folder_id, intent) if intent is not None else None

    def __retire_folder_resume(self, folder_id: str) -> None:
        owner = getattr(self, "_Controller__pending_folder_queue_writes", {}).get(folder_id)
        if owner is not None and isinstance(owner.launch, (_FolderStop, _StopRestore)):
            owner.retire_previous = True
        elif owner is None or not isinstance(owner.launch, _NativeFolderRetirement):
            self.__write_folder_resume_intent(folder_id, None)

    def __folder_resume_identity(
            self, file: ModelFile, source: Optional[SystemFile] = None,
    ) -> Optional[tuple[str, str]]:
        if source is None:
            source = self.__model_builder.get_remote_source_root(file.file_id)
        candidate = self.__saved_folder_source(file, source)
        roots = candidate.root_identities() if candidate is not None and candidate.paths() is not None else None
        return candidate.identity(roots) if roots is not None else None

    def __saved_folder_source(self, file: ModelFile, source: SystemFile | None) -> SavedFolderSource | None:
        if (not isinstance(self.__lftp, Lftp) or not file.is_dir or file.full_path != file.name
                or source is None or not source.is_dir):
            return None
        paths = self.__folder_queue_paths(file.path_pair_id)
        if paths is None or not paths[1] or not paths[2]:
            return None
        remote, final, stage = paths
        cfg = self.__context.config.lftp
        return SavedFolderSource(
            file.file_id, file.name, source, remote, stage, final, self.__folder_queue_endpoint(),
            Controller.__get_exclude_patterns(self),
            cfg.use_temp_file is True and cfg.num_max_connections_per_dir_file == 1,
        )

    def __retire_verified_final_folder_resumes(self) -> None:
        # Independently committed child moves can publish the folder as
        # Downloaded without routing it through the root move callback.
        intents = getattr(self.__persist, "folder_resume_intents", None)
        if not isinstance(intents, dict) or not intents:
            return
        for file_id, identity in tuple(intents.items()):
            owner = getattr(self, "_Controller__pending_folder_queue_writes", {}).get(file_id)
            if owner is not None and isinstance(owner.launch, (_FolderStop, _StopRestore, _NativeFolderRetirement)):
                continue
            try:
                # Only root Queue records are admitted. A stale record for a
                # disappeared root must not search every model descendant.
                file = self.__model.get_file(file_id)
                if file.state == ModelFile.State.DOWNLOADED and \
                        self.is_path_pair_reconciled(file.path_pair_id) and \
                        self.__model_builder.has_verified_final_folder_identity(file_id) and \
                        self.__folder_resume_identity(file) == identity:
                    self.__write_folder_resume_intent(file_id, None)
            except (ModelError, OSError):
                continue

    def _startup_recovery_stage_path(self, pair_id: Optional[str]) -> Optional[str]:
        staging_roots = self.__path_pair_staging_paths or {None: self.__staging_path}
        return staging_roots.get(pair_id)

    def __retry_startup_recovery_scope(self, pair_id: Optional[str]) -> None:
        self.__startup_recovered_path_pair_ids.discard(pair_id)
        self.__startup_recovery_done = False

    def _startup_recovery_saved_folders(self, pair_id: Optional[str]) -> frozenset[str]:
        return frozenset(startup_recovery_paths(
            getattr(self.__persist, "folder_resume_intents", {}), pair_id,
        ))

    def __dispatch_startup_checkpoint(
            self, checkpoint: StartupCheckpoint, pair_id: Optional[str], staging_path: str, remote_path: Optional[str],
    ) -> bool:
        name, is_dir = checkpoint.target, checkpoint.is_dir
        file_id = ModelFile.build_file_id(name, pair_id)
        asynchronous = self.__uses_async_lftp_owner()
        dispatch = None
        try:
            sequence = self.__pending_queues.next_sequence(file_id)
            identity = checkpoint.source_identity
            permission = self.__file_resume_permission(file_id, is_dir, identity)
            self.__log_stop_resume_trace(
                "recover_interrupted_download", file_id, name, pair_id, is_dir, None, remote_path, staging_path, False,
            )
            options: dict[str, object] = {}
            exclusions = self.__transfer_exclude_patterns(file_id, is_dir, None, path_pair_id=pair_id)
            if exclusions:
                options["exclude_patterns"] = exclusions
            if asynchronous and not is_dir:
                options.update(file_resume_queue_options(identity, permission))

            def queue_lftp() -> object:
                if self.__safe_recovery_staging_entry(staging_path, checkpoint.entry, is_dir) is None:
                    raise LftpError("Interrupted recovery staging artifact is unsafe")
                return self.__lftp.queue(name, is_dir, remote_base_dir_path=remote_path,
                                         local_base_dir_path=staging_path, **options)

            submit = None
            if asynchronous:
                dispatch = PendingQueueDispatch(
                    time.monotonic(), name, pair_id, is_dir, sequence,
                    identity if permission is not FileResumePermission.SOURCE_BOUND else None,
                )
                self.__pending_queues.admit(file_id, dispatch)
                # Recovery keeps its own diagnostic lifecycle. Suppress the
                # ordinary Queue recorder fallback for this submission.
                submit = partial(self.__submit_lftp_operation, "queue", queue_lftp, file_id, sequence,
                                 pending_dispatch=dispatch, diagnostic_admission_attempted=True)
        except (LftpError, RcloneTransferError) as error:
            submission, error_text = QueueSubmission.error_for(asynchronous), str(error)
        else:
            submission, error_text = submit_queue(queue_lftp, submit)
        if dispatch is not None and not submission.submitted:
            self.__pending_queues.retire(file_id, dispatch)
        if submission is QueueSubmission.EXECUTOR_UNAVAILABLE:
            self.logger.warning("Failed to recover interrupted download '%s' from '%s': "
                                "transfer backend is shutting down", name, staging_path)
        _record_fractional_queue_trace(self, file_id, "startup_recovery_queue_dispatch",
                                       lambda: startup_dispatch_trace(submission))
        if not submission.submitted:
            if error_text is not None:
                self.logger.warning("Failed to recover interrupted download '%s' from '%s': %s",
                                    name, staging_path, error_text)
            return False
        self.__startup_recovery_owners[file_id] = (name, pair_id)
        self.__next_lftp_status_poll_at = None
        self.__lftp_idle_status_authoritative = False
        self.logger.info("Recovered interrupted download '%s' from '%s'", name, staging_path)
        return True

    def __recover_interrupted_downloads(
            self, remote_files: list[SystemFile], *, path_pair_ids: Optional[set[Optional[str]]] = None,
            stage_listings: Optional[Mapping[Optional[str], StartupStageListing | OSError]] = None,
    ) -> None:
        enabled_scopes: set[Optional[str]] = set(self.__path_pairs_by_id) or {None}
        requested_scopes = enabled_scopes if path_pair_ids is None else path_pair_ids & enabled_scopes
        scopes = requested_scopes - self.__startup_recovered_path_pair_ids
        if not scopes:
            self.__startup_recovery_done = enabled_scopes.issubset(self.__startup_recovered_path_pair_ids)
            return
        retry_scopes: set[Optional[str]] = set()
        dispatched = stopped = owned = 0
        saved_folders = {pair_id: self._startup_recovery_saved_folders(pair_id) for pair_id in scopes}
        remote_files_by_pair = index_startup_sources(remote_files, saved_folders)

        for path_pair_id, folder_intents in saved_folders.items():
            remote_files_for_pair = remote_files_by_pair.get(path_pair_id, {})
            if not remote_files_for_pair:
                for folder in folder_intents:
                    self.__retire_startup_folder_presentation(ModelFile.build_file_id(folder, path_pair_id))
                continue
            staging_path = self._startup_recovery_stage_path(path_pair_id)
            if staging_path is None:
                continue
            nested_candidates = None
            try:
                if stage_listings is None:
                    staging_entries = os.listdir(staging_path)
                else:
                    listing = stage_listings.get(path_pair_id)
                    if listing is None:
                        retry_scopes.add(path_pair_id)
                        continue
                    if isinstance(listing, OSError):
                        raise listing
                    staging_entries = listing.current_entries(staging_path)
                    nested_candidates = listing.nested_candidates
            except OSError as error:
                self.logger.warning("Failed to inspect staging path '%s': %s", staging_path, error)
                retry_scopes.add(path_pair_id)
                continue
            owned_paths = self.__startup_recovery_owned_paths(path_pair_id)
            stopped_paths = startup_recovery_paths(self.__persist.stopped_file_names, path_pair_id)

            def permits_legacy(name: str, identity: tuple[int, int]) -> bool:
                return self.__allow_legacy_file_resume(ModelFile.build_file_id(name, path_pair_id), False, identity)

            checkpoints = plan_startup_checkpoints(
                staging_path, staging_entries, remote_files_for_pair, folder_intents,
                self.__safe_recovery_staging_entry, permits_legacy, nested_candidates=nested_candidates,
            )

            blocked_folders = owned_paths | stopped_paths
            for folder in folder_intents:
                folder_id = ModelFile.build_file_id(folder, path_pair_id)
                if not eligible_saved_folder(folder, remote_files_for_pair.get(folder), blocked_folders):
                    self.__retire_startup_folder_presentation(folder_id)
                    continue
                self.queue_command(Controller.Command(
                    Controller.Command.Action.QUEUE, folder_id,
                    origin="startup_recovery",
                ))

            for checkpoint in checkpoints:
                if checkpoint is StartupCheckpointDecision.REFRESH_NESTED_STAGE:
                    retry_scopes.add(path_pair_id)
                    continue
                if checkpoint is None:
                    continue
                file_name, is_dir = checkpoint.target, checkpoint.is_dir
                if self.__is_previously_downloaded(file_name, path_pair_id):
                    continue
                if any(file_name == path or file_name.startswith(path + "/") or
                       (is_dir and path.startswith(file_name + "/")) for path in stopped_paths):
                    stopped += 1
                    continue
                if any(self.__pending_completion_overlaps_scope(path, file_name) for path in owned_paths):
                    owned += 1
                    continue

                path_pair = self.__get_path_pair(path_pair_id)
                final_root = path_pair.local_path if path_pair is not None else self.__legacy_local_path
                final_path = os.path.join(final_root, file_name)
                try:
                    if not is_dir and os.path.isfile(final_path) and os.path.getsize(final_path) == checkpoint.source_size:
                        # A completed final target wins over stale staging
                        # artifacts left by an interrupted previous process.
                        continue
                except OSError:
                    pass
                if self.__dispatch_startup_checkpoint(checkpoint, path_pair_id, staging_path,
                                                      path_pair.remote_path if path_pair is not None else None):
                    owned_paths.add(file_name)
                    dispatched += 1
        self.__startup_recovered_path_pair_ids.update(scopes - retry_scopes)
        self.__startup_recovery_done = enabled_scopes.issubset(self.__startup_recovered_path_pair_ids)
        self.logger.info(
            "Startup recovery attempted %d scope(s), submitted %d checkpoint(s), "
            "skipped %d stopped and %d owned candidate(s); %d scope(s) await reconciliation",
            len(scopes), dispatched, stopped, owned,
            len(enabled_scopes - self.__startup_recovered_path_pair_ids),
        )

    def _pending_queue_attempts(self) -> Mapping[str, PendingQueueDispatch]:
        return MappingProxyType(self.__pending_queues)

    def __reconcile_queue_dispatch_pending(self) -> None:
        pending = self.__pending_queues
        for file_id, dispatch in tuple(pending.items()):
            try:
                self.__model.get_file(file_id)
                continue
            except ModelError:
                pass
            # The model indexes roots only. Check a nested dispatch inside
            # its selected pair and require exactly one path to its identity.
            parts = dispatch.name.split("/")
            if len(parts) > 1 and all(part not in ("", ".", "..") for part in parts) and \
                    "\\" not in dispatch.name and ModelFile.build_file_id(dispatch.name, dispatch.path_pair_id) == file_id:
                try:
                    root = self.__model.get_file(ModelFile.build_file_id(parts[0], dispatch.path_pair_id))
                    found, _ = rendered_descendant_matches(root, parts[1:], file_id, require_unique=True)
                    if found:
                        continue
                except ModelError:
                    pass
            if not pending.retire(file_id, dispatch):
                continue
            operation_sequence = dispatch.operation_sequence
            _record_fractional_queue_trace(
                self, file_id, "queue_pending_dispatch_retired", lambda: {
                    "schema": "fractional_mtime_redownload.queue_pending.v1",
                    "phase": "pending_dispatch_retired",
                    "retirement_reason": "model_missing",
                    "operation_sequence_present": type(operation_sequence) is int and operation_sequence > 0,
                }, flow_id=_fractional_queue_flow_id(self, file_id, operation_sequence),
            )

    def __has_final_folder_queue_proof(
            self, file_id: str, dispatch: PendingQueueDispatch, receipt: PendingFinalFolderQueue,
    ) -> bool:
        pair_id = dispatch.path_pair_id
        if (pair_id is None or self.__path_pair_refresh_requested
                or receipt.refresh_generation != self.__path_pair_refresh_generation
                or self.__is_explicitly_stopped(dispatch.name, pair_id)
                or not self.is_path_pair_reconciled(pair_id)):
            return False
        try:
            root = self.__model.get_file(file_id)
        except ModelError:
            return False
        if (not root.is_dir or root.path_pair_id != pair_id or root.full_path != dispatch.name
                or self.__current_local_root_scan_proof(root, allow_reconciled=True) is None
                or not self.__model_builder.has_verified_final_folder_identity(file_id)):
            return False
        source = self.__model_builder.get_remote_source_root(file_id)
        if source is receipt.source:
            return True
        accepted = self.__progressive_remote_scan_state.accepted_root_source(pair_id, dispatch.name)
        if accepted is None or accepted[0] is not source:
            return False
        # A reconciled Queue can precede its first committed root fingerprint.
        # Compare that saved source only after the rare exact Final proof.
        if receipt.fingerprint is None:
            return source == receipt.source
        return accepted[1] == receipt.fingerprint

    def _reconcile_pending_queue_dispatches_from_fresh_status(
            self, statuses: Sequence[LftpJobStatus] | Set[str],
            idle_completion_proven_file_ids: Optional[Set[str]] = None,
            diagnostic_statuses: Optional[Sequence[LftpJobStatus]] = None,
            filtered_status_file_ids: Optional[Set[str]] = None,
            poll_correlation: Optional[str] = None,
            retired_final_folder_file_ids: Optional[Set[str]] = None,
    ) -> set[tuple[str, Optional[str], Optional[str]]]:
        """Retire acknowledged Queue intent when a fresh idle poll sees no job.

        A prompt can accept a small GET and complete it before its first status
        listing.  The dispatch still owns the optimistic Queue rendering until
        a fresh transport reconciliation; once that reconciliation is
        authoritatively idle, hand the identity to ModelUpdater's existing
        pending-completion owner.  This is intentionally not a download-start
        confirmation: only a RUNNING status may commit resume provenance or
        start-lifecycle effects.

        ``diagnostic_statuses`` is the raw fresh snapshot retained by
        ModelUpdater before malformed rows are filtered for model behavior.
        Membership is unknown when that raw evidence is unavailable or when a
        matching row was filtered; the operational ``statuses`` argument keeps
        its existing post-filter semantics. ``poll_correlation`` is the
        already-consumed opaque correlation for this exact status poll; it is
        projected only alongside one exact, retained target row.
        """
        pending = self.__pending_queues
        recovery_owners = self.__startup_recovery_owners
        if not pending and not recovery_owners:
            return set()

        operational_rows = QueueStatusRows.bind(statuses)
        membership_rows = operational_rows if diagnostic_statuses is None else QueueStatusRows.bind(diagnostic_statuses)
        status_counts = membership_rows.counts
        retired_without_running: set[tuple[str, Optional[str], Optional[str]]] = set()
        complete_idle_census = None

        def verify_final_folder(
                file_id: str, dispatch: PendingQueueDispatch, receipt: PendingFinalFolderQueue,
        ) -> bool:
            nonlocal complete_idle_census
            if complete_idle_census is None:
                complete_idle_census = (
                    isinstance(diagnostic_statuses, list) and not diagnostic_statuses
                    and not filtered_status_file_ids and isinstance(self.__lftp, Lftp)
                    and self.__lftp_owner.status_future is None
                    and self._has_current_complete_lftp_membership(diagnostic_statuses)
                )
            return complete_idle_census and self.__has_final_folder_queue_proof(file_id, dispatch, receipt)

        for observation in pending.observe(
                operational_rows, self.__lftp_owner.operations(), idle_completion_proven_file_ids,
                final_folder_proven=verify_final_folder if retired_final_folder_file_ids is not None else None,
        ):
            file_id, dispatch = observation.file_id, observation.dispatch
            # Attribute a fresh poll only to the exact pending dispatch.
            try:
                membership_recorder = self.__incoming_recovery_flow_recorder(
                    file_id, dispatch.operation_sequence,
                )
                if membership_recorder is not None:
                    status_count = status_counts.get(file_id, 1 if file_id in operational_rows.active_ids else 0)
                    filtered = isinstance(filtered_status_file_ids, set) and file_id in filtered_status_file_ids
                    membership_recorder("status_membership", status_membership_fields(
                        membership_rows.by_id.get(file_id), status_count, raw_available=diagnostic_statuses is not None,
                        filtered=filtered, poll_correlation=poll_correlation,
                    ))
            except Exception:
                pass
            acknowledgement = observation.acknowledgement
            if pending.get(file_id) is not dispatch:
                continue
            disposition = acknowledgement.disposition
            if disposition is QueueDisposition.RUNNING:
                if dispatch.resume_source_identity is not None:
                    self.__persist.resume_source_identities[file_id] = dispatch.resume_source_identity
                if file_id in recovery_owners and status_counts.get(file_id) == 1:
                    status = operational_rows.by_id[file_id]
                    if (dispatch.startup_folder_progress is not None and status.type is LftpJobStatus.Type.MIRROR
                            and (dispatch.startup_folder_ack_pending
                                 or Controller.__has_unharvested_saved_folder_acceptance(self, file_id, dispatch))):
                        # The serialized native worker can return Queue and
                        # its first status before the Controller harvest turn.
                        # Transfer the exact receipt before membership retires dispatch.
                        self.__publish_saved_folder_progress(file_id, dispatch)
                    self.__model_builder.confirm_startup_folder_progress(file_id, status)
            elif disposition in (QueueDisposition.IDLE_COMPLETION, QueueDisposition.IDLE_FINAL_FOLDER,
                                  QueueDisposition.FUTURE_REJECTED) and \
                    file_id in recovery_owners:
                self.__model_builder.clear_startup_folder_progress(file_id)
            retired_before_trace = disposition in (QueueDisposition.IDLE_COMPLETION, QueueDisposition.IDLE_FINAL_FOLDER)
            if retired_before_trace:
                retired = pending.settle_status(observation)
                if retired and disposition is QueueDisposition.IDLE_FINAL_FOLDER:
                    assert retired_final_folder_file_ids is not None
                    retired_final_folder_file_ids.add(file_id)
            _record_fractional_queue_trace(
                self, file_id, "queue_status_ack", acknowledgement.trace_details,
                flow_id=_fractional_queue_flow_id(self, file_id, dispatch.operation_sequence),
            )
            if not retired_before_trace:
                pending.settle_status(observation)
            if disposition is QueueDisposition.IDLE_COMPLETION and not self.__is_explicitly_stopped(
                    dispatch.name, dispatch.path_pair_id,
            ):
                pair = self.__get_path_pair(dispatch.path_pair_id)
                retired_without_running.add((
                    dispatch.name, dispatch.path_pair_id, pair.name if pair is not None else None,
                ))
        if recovery_owners and isinstance(diagnostic_statuses, list) and (
                not isinstance(self.__lftp, Lftp)
                or self._has_current_complete_lftp_membership(diagnostic_statuses)
        ) and all(
                row.path_pair_id in (self.__path_pairs_by_id or {None: None}) for row in diagnostic_statuses
        ):
            # A fresh complete poll can transfer a startup claim from the
            # dispatch to a running job, then to the completion owner. Keep
            # last tick's active names through that retirement handoff.
            owned_ids = set(pending) | set(status_counts) | (filtered_status_file_ids or set())
            owned_ids.update(file_id for file_id in self.__lftp_owner.non_status_file_ids() if file_id is not None)
            owned_ids.update(
                ModelFile.build_file_id(name, pair_id)
                for names in (self.__active_downloading_file_names, self.__pending_completion_file_names,
                              retired_without_running)
                for name, pair_id, _ in names
            )
            for file_id in recovery_owners.keys() - owned_ids:
                del recovery_owners[file_id]
        return retired_without_running

    def __record_queue_rescan_request(
            self, intent: DeferredQueueIntent, outcome: str, reason: str, joined: Mapping[str, object] | None = None,
    ) -> None:
        origin = getattr(intent.command, "origin", "manual")
        fields = readiness_fields(
            "rescan_request", origin="auto_queue" if origin == "auto_queue" else "manual",
            outcome=outcome, reason=reason,
        )
        if joined is not None:
            fields.update(joined_local_scan="local" in joined, joined_remote_scan="remote" in joined)
        fields["ready"] = False
        self.__record_queue_readiness_trace(intent.file_id, "queue_rescan_readiness", fields)

    def __queue_scoped_rescan(
            self, intent: DeferredQueueIntent, phase: str = "rescan", *, join_active: bool = True,
    ) -> bool:
        """Request new authority where an initial Queue cannot join current work."""
        if intent.rescan_requested:
            return intent.rescan_generations is not None
        pair_id = intent.path_pair_id
        scan_tokens = getattr(self, "_Controller__scan_authority_tokens", {})
        if not isinstance(scan_tokens, dict):
            scan_tokens = {}
        joined: dict[str, tuple[str, int]] = {}
        can_join = join_active and phase == "initial_rescan" and isinstance(pair_id, str) and \
            getattr(intent.command, "origin", "manual") == "manual"

        def baseline(side: ScanSide, process: object) -> Optional[tuple[str, int]]:
            if can_join and isinstance(process, ScannerProcess):
                current = process.current_targeted_scan_token(pair_id)
                if current is not None:
                    joined[side] = current
                    # The existing baseline excludes older results. This
                    # exact admitted generation is the first acceptable one.
                    return current[0], current[1] - 1
            if side == "local":
                snapshotter = getattr(process, "root_scan_authority_snapshot", None)
                snapshot = snapshotter(pair_id) if callable(snapshotter) else None
                if not isinstance(snapshot, tuple) or len(snapshot) != 3:
                    return None
                session_token, generation = snapshot[:2]
            else:
                session_token = getattr(process, "session_token", None)
                generation = getattr(process, "generation", None)
            if type(session_token) is not str or not session_token or type(generation) is not int:
                return None
            prior_token = read_scan_token(scoped_rescan_ack(scan_tokens, side, pair_id), nonempty=False)
            if prior_token is not None and prior_token[0] == session_token:
                generation = max(generation, prior_token[1])
            return session_token, generation

        local_baseline = baseline("local", self.__local_scan_process)
        remote_baseline = baseline("remote", self.__remote_scan_process)
        if local_baseline is None or remote_baseline is None:
            self.__record_queue_rescan_request(intent, "rejected", "scoped_rescan_token_unknown")
            return False
        intent.rescan_generations = (
            local_baseline,
            remote_baseline,
        )
        intent.joined_rescan_tokens = joined
        if "local" not in joined:
            self.__reconciled_local_path_pair_ids.discard(pair_id)
            self.__last_local_reconciliation_healthy = False
        if "remote" not in joined:
            self.__reconciled_remote_path_pair_ids.discard(pair_id)
            self.__last_remote_reconciliation_healthy = False
        try:
            if pair_id is None:
                # The legacy root has no scoped identity to prioritize. Keep
                # its existing whole-root scan contract.
                force_scan_with_caller(self.__local_scan_process, pair_id, caller="queue_rescan")
                self.__remote_scan_process.force_scan(pair_id)
            else:
                # Post-mutation Queue and uncovered initial scans both need
                # a targeted successor ahead of ordinary full-scan work.
                if "local" not in joined:
                    self.__local_scan_process.prioritize_scan(pair_id, require_successor=True)
                if "remote" not in joined:
                    self.__remote_scan_process.prioritize_scan(pair_id, require_successor=True)
        except Exception:
            self.logger.debug("Queue collision scoped rescan request failed", exc_info=True)
            intent.abort_scan_request()
            self.__record_queue_rescan_request(intent, "rejected", "scoped_rescan_request_failed")
            return False
        initial_timeout = self._initial_rescan_timeout_seconds() if phase == "initial_rescan" else 0.0
        intent.accept_scan_request(phase, initial_timeout)
        self.__record_queue_rescan_request(intent, "pending", "scoped_rescan_requested", joined)
        return True

    def __deferred_collision_claim_match(
            self, intent: DeferredQueueIntent,
    ) -> Optional[bool]:
        """Return exact claim ownership, or None when identity is ambiguous."""
        claim = getattr(self, "_Controller__collision_compare_claim", None)
        if claim is None:
            future = getattr(self, "_Controller__collision_compare_future", None)
            return None if future is not None and not future.done() else False
        if not isinstance(claim, CollisionClaim):
            return None
        claim_path_pair_id = claim.pair_id
        # Legacy/unscoped claims cannot be safely attributed to a deferred
        # intent, including another legacy intent.  Retain them fail-closed.
        if intent.path_pair_id is None or claim_path_pair_id is None:
            return None
        claim_owner_file_id = claim.file_id
        if not isinstance(claim_owner_file_id, str):
            # Claims created before owner identity was recorded, or claims
            # assembled without it, are ambiguous when roots overlap.
            return None
        if claim_owner_file_id != intent.file_id:
            return False
        if claim_path_pair_id != intent.path_pair_id:
            return False
        move_name = intent.file_id
        try:
            decoded_file_id = json.loads(intent.file_id)
            if isinstance(decoded_file_id, list) and len(decoded_file_id) == 2 and \
                    decoded_file_id[0] == intent.path_pair_id and isinstance(decoded_file_id[1], str):
                move_name = decoded_file_id[1]
        except (TypeError, ValueError):
            pass
        try:
            resolved = self.__resolve_safe_final_move_paths(
                move_name, intent.path_pair_id,
            )
        except Exception:
            resolved = None
        if resolved is not None:
            source, destination = resolved[2], resolved[3]
            source_matches = path_is_within(claim.original, source)
            destination_matches = path_is_within(claim.destination, destination)
            return source_matches and destination_matches
        return None

    def __cancel_matching_deferred_collision_claim(self, intent: DeferredQueueIntent) -> DeferredQueueRetirement:
        """Restore only the active claim owned by this deferred Queue file."""
        preparation = getattr(self, "_Controller__collision_preparation", None)
        if preparation is not None and isinstance(preparation.intent, DeferredQueueIntent) and \
                preparation.intent.file_id == intent.file_id:
            preparation.cancelled.set()
            return DeferredQueueRetirement.RESTORING
        claim = getattr(self, "_Controller__collision_compare_claim", None)
        claim_match = self.__deferred_collision_claim_match(intent)
        if claim_match is False:
            return DeferredQueueRetirement.RETIRED
        if claim_match is None:
            return DeferredQueueRetirement.BLOCKED
        if claim is None:
            return DeferredQueueRetirement.RETIRED if self.__collision_compare_claim is None else \
                DeferredQueueRetirement.BLOCKED
        receipt = self.__request_collision_restore(claim)
        if receipt is not None:
            return DeferredQueueRetirement.RETIRED if receipt.done() else DeferredQueueRetirement.RESTORING
        return DeferredQueueRetirement.RETIRED if self.__deferred_collision_claim_match(intent) is False else \
            DeferredQueueRetirement.BLOCKED

    def __retire_deferred_queue_intent(
            self, file_id: str, reason: str, error_code: int = 409, *,
            expected: DeferredQueueIntent | None = None,
    ) -> bool:
        """Retire an intent only after its exact active claim is settled."""
        intent = self.__deferred_queue_intents.get(file_id)
        if expected is not None and intent is not expected:
            return False
        return intent is None or self.__retire_owned_deferred_queue_intent(
            intent, reason, error_code,
        ) is DeferredQueueRetirement.RETIRED

    def __retire_owned_deferred_queue_intent(
            self, intent: DeferredQueueIntent, reason: str, error_code: int = 409,
    ) -> DeferredQueueRetirement:
        intents, file_id = self.__deferred_queue_intents, intent.file_id
        if intents.get(file_id) is not intent:
            return DeferredQueueRetirement.BLOCKED
        intent.begin_retirement(reason)
        retirement = self.__cancel_matching_deferred_collision_claim(intent)
        if intents.get(file_id) is not intent:
            return DeferredQueueRetirement.BLOCKED
        if retirement is not DeferredQueueRetirement.RETIRED:
            # Keep the entry bounded but terminal: later turns may finish
            # restoring the claim, never re-admit it to Queue/LFTP.
            intent.retain_failure_for_restore(reason, error_code)
            return retirement
        del intents[file_id]
        if reason != "stopped" and intent.stop_settlement is not None:
            self.__notify_stop_callbacks(
                intent.stop_settlement.take_callbacks() or [], False, "Stop was superseded", 409,
            )
        self._record_authority_handoff_breadcrumb(
            file_id, event="intent_terminal", side="none", outcome="terminal",
        )
        self.__record_queue_readiness_trace(file_id, "queue_final_decision", {
            "schema": "queue_readiness.v1",
            "phase": "final_decision",
            "origin": "auto_queue" if getattr(intent.command, "origin", "manual") == "auto_queue" else "manual",
            "outcome": "rejected",
            "reason": reason,
            "dispatch_attempted": False,
        })
        return retirement

    def __detach_queued_deferred_commands(
            self, owned_command_ids: set[int], *, waiter_file_id: str | None = None,
    ) -> tuple[Command, ...]:
        """Detach the owned command and, at its deadline, its queued waiters."""
        waiters: dict[int, Controller.Command] = {}
        with self.__command_queue.mutex:
            queued = self.__command_queue.queue
            remaining = []
            for command in queued:
                command_id = id(command)
                if command_id in owned_command_ids:
                    continue
                if waiter_file_id is not None and command.action == Controller.Command.Action.QUEUE and \
                        command.filename == waiter_file_id:
                    waiters[command_id] = command
                else:
                    remaining.append(command)
            if len(remaining) != len(queued):
                queued.clear()
                queued.extend(remaining)
        return tuple(waiters.values())

    def __notify_queue_failure_callbacks(
            self, command: "Controller.Command", reason: str, error_code: int = 409,
    ) -> None:
        """Deliver one terminal Queue failure to each callback on a command."""
        callbacks = list(command.callbacks)
        for callback_index, callback in enumerate(callbacks):
            self.__record_queue_callback_trace(command, callback_index, "failure", error_code)
            try:
                callback.on_failure("Queue preflight cancelled: {}".format(reason), error_code)
            except Exception:
                # A client callback must not prevent claim settlement or the
                # remaining deferred waiters from being notified.
                pass

    def __notify_deferred_queue_failure(
            self, intent: DeferredQueueIntent, reason: str, error_code: int = 409,
            *, waiters: tuple[Command, ...] | None = None,
    ) -> None:
        """Notify a retired Queue intent exactly once at its caller boundary."""
        if not intent.reserve_failure_delivery():
            return
        if waiters is None:
            waiters = self.__detach_queued_deferred_commands({id(intent.command)})
        self.__notify_queue_failure_callbacks(intent.command, reason, error_code)
        for waiter in waiters:
            self.__notify_queue_failure_callbacks(waiter, reason, error_code)

    def __fail_deferred_queue_intent(self, intent: DeferredQueueIntent, reason: str, error_code: int = 409) -> bool:
        if not self.__retire_deferred_queue_intent(intent.file_id, reason, error_code, expected=intent):
            return False
        self.__notify_deferred_queue_failure(intent, reason, error_code)
        return True

    def __retire_deferred_queues_for_refresh(self) -> None:
        owned = tuple(self.__deferred_queue_intents.values())
        reason = "path_pair_refresh"
        if any(intent.stop_settlement is not None for intent in owned):
            # Keep each superseded Stop callback ahead of its Queue failure.
            for intent in owned:
                self.__fail_deferred_queue_intent(intent, reason)
            return
        retired = []
        try:
            for intent in owned:
                retirement = self.__retire_owned_deferred_queue_intent(intent, reason)
                if retirement is DeferredQueueRetirement.RETIRED and not intent.failure_notified:
                    retired.append(intent)
        finally:
            if retired:
                # Settle accounted owners even if another retirement fails.
                self.__detach_queued_deferred_commands({id(intent.command) for intent in retired})
                for intent in retired:
                    self.__notify_deferred_queue_failure(intent, reason, waiters=())

    def __queue_scoped_rescan_handoff(
            self, intent: DeferredQueueIntent, file: Optional[ModelFile] = None,
            *, allow_recoverable_local_root_proof: bool = False,
            local_root_proved: bool = False, allow_pair_fallback: bool = False,
            diagnostic: Optional[dict[str, object]] = None,
            dispatch_reservation: Optional[PendingQueueDispatch] = None,
    ) -> InitialScanHandoff | None:
        proof_state = "not_checked"

        def reject(reason: str, *, side: Optional[str] = None,
                   ack_state: Optional[str] = None, ack_token: Optional[tuple[str, int]] = None,
                   pair_ready: Optional[bool] = None) -> None:
            if isinstance(diagnostic, dict):
                try:
                    diagnostic.update(reason=reason, proof="not_checked" if allow_pair_fallback else proof_state)
                    if side is not None:
                        diagnostic[side + "_ack_state"] = ack_state
                        diagnostic[side + "_ack_generation"] = ack_token[1] if ack_token is not None else None
                    if pair_ready is not None:
                        diagnostic["pair_ready"] = pair_ready
                except Exception:
                    # Optional observation cannot change the readiness result.
                    pass

        if not intent.rescan_requested:
            return reject("not_requested")
        local, remote = read_rescan_baselines(intent.rescan_generations)
        if local is None or remote is None:
            return reject("fence_unknown")
        if isinstance(diagnostic, dict):
            try:
                diagnostic.update(fence_known=True, local_base=local[1], remote_base=remote[1])
            except Exception:
                pass
        scan_tokens = getattr(self, "_Controller__scan_authority_tokens", None)
        if not isinstance(scan_tokens, dict):
            return reject("token_store_unknown")
        local_root_proof_fresh = False
        if allow_recoverable_local_root_proof and \
                getattr(intent.command, "origin", "manual") == "manual":
            if file is None:
                try:
                    file = self.__model.get_file(intent.command.filename)
                except Exception:
                    file = None
            if isinstance(file, ModelFile):
                local_root_proof_fresh = local_root_proved or self.__has_fresh_local_root_scan_proof(file, intent)
                proof_state = "fresh" if local_root_proof_fresh else "rejected"
        receipts = (scoped_rescan_ack(scan_tokens, "local", intent.path_pair_id),
                    scoped_rescan_ack(scan_tokens, "remote", intent.path_pair_id))
        current_remote = None
        if local_root_proof_fresh:
            process = getattr(self, "_Controller__remote_scan_process", None)
            current_remote = read_scan_token(self.__queue_scan_token(process))
        decision = decide_scoped_rescan(
            (local, remote), receipts, selected_root=local_root_proof_fresh, remote_process=current_remote,
        )
        refusal = decision.pair_refusal if allow_pair_fallback else decision.refusal
        if decision.refusal is not None and refusal is not None:
            return reject(refusal.reason, side=refusal.side, ack_state=refusal.ack_state, ack_token=refusal.token)
        try:
            pair_ready = self.is_path_pair_reconciled(intent.path_pair_id)
        except Exception:
            pair_ready = False
        if decision.refusal is not None:
            if pair_ready:
                return InitialScanHandoff(False, pair_fallback=True)
            return reject("pair_unreconciled", pair_ready=False)
        if not pair_ready:
            remote_reconciled = getattr(self, "_Controller__reconciled_remote_path_pair_ids", None) \
                if local_root_proof_fresh else None
            if not isinstance(remote_reconciled, set) or intent.path_pair_id not in remote_reconciled:
                if allow_pair_fallback and decision.pair_refusal is not None:
                    refusal = decision.pair_refusal
                    return reject(refusal.reason, side=refusal.side, ack_state=refusal.ack_state, ack_token=refusal.token)
                return reject("pair_unreconciled", pair_ready=False)
        if intent.joined_rescan_tokens:
            if not isinstance(file, ModelFile) or file.file_id != intent.file_id \
                    or file.path_pair_id != intent.path_pair_id:
                return reject("joined_file_identity_unproven", pair_ready=True)
            processes: tuple[tuple[ScanSide, ScannerProcess], ...] = (
                ("local", self.__local_scan_process), ("remote", self.__remote_scan_process),
            )
            with ExitStack() as locks:
                # Take both current floors at one boundary. Never wait here
                # while a scanner starts, and release before any Queue work.
                for side, process in processes:
                    if not isinstance(process, ScannerProcess) or \
                            not process.root_scan_admission_lock.acquire(blocking=False):
                        return reject(side + "_joined_scan_not_current")
                    locks.callback(process.root_scan_admission_lock.release)
                for side, process in processes:
                    if side == "local" and local_root_proof_fresh:
                        current_root = self.__current_local_root_scan_proof(file)
                        if current_root is not None and current_root[1] == local[0] and current_root[2] > local[1]:
                            continue
                        if not pair_ready:
                            return reject("pair_unreconciled", pair_ready=False)
                    token = decision.local if side == "local" else decision.remote
                    if current_pair_scan_cohort(process, intent.path_pair_id, token) is None:
                        return reject(side + "_joined_scan_not_current", side=side,
                                      ack_state="newer" if token is not None else "missing", ack_token=token)
                if "local" in intent.joined_rescan_tokens and file.local_present:
                    # The exact modeled root must still have its accepted
                    # source even after a completed pair result arrived.
                    proof = self.__current_local_root_scan_proof(file, allow_reconciled=True)
                    if proof is None or proof[1:] != receipts[0]:
                        return reject("joined_local_root_unproven", pair_ready=True)
                if dispatch_reservation is not None:
                    self.__pending_queues.admit(file.file_id, dispatch_reservation)
        elif dispatch_reservation is not None:
            return reject("joined_scan_reservation_unavailable")
        self.__record_queue_rescan_ready(intent, selected_root=local_root_proof_fresh)
        return InitialScanHandoff(allow_recoverable_local_root_proof)

    def __record_queue_rescan_ready(self, intent: DeferredQueueIntent, *, selected_root: bool) -> None:
        self.__record_queue_readiness_trace(intent.file_id, "queue_rescan_readiness", {
            "schema": "queue_readiness.v1",
            "phase": "rescan_ready",
            "origin": "auto_queue" if getattr(intent.command, "origin", "manual") == "auto_queue" else "manual",
            "outcome": "ready",
            "reason": "authoritative_local_root" if selected_root else "authoritative_scoped_scan",
            "local_scope_basis": "selected_root" if selected_root else "pair",
            "ready": True,
        })
        self._record_authority_handoff_breadcrumb(
            intent.file_id,
            event="readiness",
            side="both",
            outcome="ready",
        )

    def __record_deferred_queue_wait(
            self, intent: DeferredQueueIntent, observation: Mapping[str, object], *, file: ModelFile | None = None,
    ) -> None:
        """Emit a bounded snapshot of an intent that remains deferred."""
        if not self.__queue_retry_diagnostics_enabled():
            return
        try:
            now = time.monotonic()
            last = intent.diagnostic_last_wait_monotonic
            if type(now) not in (int, float) or not math.isfinite(float(now)):
                return
            if type(last) in (int, float) and math.isfinite(float(last)) and \
                    now >= last and now - last < 10.0:
                return
            intent.diagnostic_last_wait_monotonic = float(now)
        except Exception:
            # Without a trustworthy throttle clock, omit diagnostics rather
            # than risk flooding the durable trace or changing Queue behavior.
            return
        try:
            claim = getattr(self, "_Controller__collision_compare_claim", None)
            claim_state = "unknown" if claim is not None and not isinstance(claim, tuple) else \
                "global_present" if claim is not None else "global_absent"
            callbacks = getattr(intent.command, "callbacks", None)
            callback_count = len(callbacks) if isinstance(callbacks, list) and len(callbacks) <= 2**31 - 1 else None
            failure_reason = intent.rescan_failure_reason
            allowed_failures = {
                "initial_local_scan_failed", "initial_local_scan_unknown",
                "initial_local_scan_session_changed", "initial_local_scan_generation_reset",
                "initial_remote_scan_failed", "initial_remote_scan_unknown",
                "initial_remote_scan_session_changed", "initial_remote_scan_generation_reset",
            }
            if failure_reason is not None:
                failure_reason = self.__external_initial_rescan_failure_reason(failure_reason)
            failure_reason = failure_reason if failure_reason in allowed_failures else "none"
            phase = intent.phase if intent.phase in {"collision", "rescan", "initial_rescan"} else "unknown"
            reason = observation.get("reason")
            allowed_reasons = {
                "not_requested", "fence_unknown", "token_store_unknown", "remote_process_mismatch",
                "local_ack_missing", "local_ack_invalid", "local_run_mismatch", "local_ack_newer",
                "local_ack_equal", "local_ack_older", "remote_ack_missing", "remote_ack_invalid",
                "remote_run_mismatch", "remote_ack_newer", "remote_ack_equal", "remote_ack_older",
                "local_joined_scan_not_current", "remote_joined_scan_not_current", "joined_local_root_unproven",
                "pair_unreconciled", "comparison_pending",
            }
            reason = reason if isinstance(reason, str) and reason in allowed_reasons else "unknown"
            fence_known = all(
                token is not None and 0 <= token[1] <= 2**63 - 1
                for token in read_rescan_baselines(intent.rescan_generations)
            )
            facts = {
                "phase": phase,
                "reason": reason,
                "decision": "waiting",
                "rescan_requested": intent.rescan_requested if type(intent.rescan_requested) is bool else None,
                "fence_known": observation.get("fence_known") if type(observation.get("fence_known")) is bool else fence_known,
                "local_base": observation.get("local_base"),
                "remote_base": observation.get("remote_base"),
                "local_ack_state": observation.get("local_ack_state", "unknown"),
                "remote_ack_state": observation.get("remote_ack_state", "unknown"),
                "local_ack_generation": observation.get("local_ack_generation"),
                "remote_ack_generation": observation.get("remote_ack_generation"),
                "proof": observation.get("proof", "unknown"),
                "pair_ready": observation.get("pair_ready"),
                "claim_state": claim_state,
                "callback_count": callback_count,
                "retry_count": intent.scoped_rescan_attempts
                if type(intent.scoped_rescan_attempts) is int and 0 <= intent.scoped_rescan_attempts <= 2**31 - 1
                else None,
                "failure": failure_reason,
                "stop_requested": intent.stop_requested if type(intent.stop_requested) is bool else None,
                "grace_consumed": intent.initial_scan_deadline.grace_consumed
                if type(intent.initial_scan_deadline.grace_consumed) is bool else None,
            }
            details = {
                "schema": "queue_readiness.v2", "phase": "retained_intent_wait",
                "origin": "auto_queue" if getattr(intent.command, "origin", "manual") == "auto_queue" else "manual",
                "outcome": "pending", "reason": "deferred_intent_waiting", "ready": False,
                "deferred_intent": facts,
            }
            fresh_root_proof = observation.get("fresh_root_proof")
            if file is not None:
                # This observation has passed the throttle. Its evidence is
                # independent of the earlier authority decision.
                try:
                    proof: dict[str, object] = {}
                    self.__has_fresh_local_root_scan_proof(file, intent, proof)
                    fresh_root_proof = proof
                except Exception:
                    pass
            if isinstance(fresh_root_proof, dict):
                details["fresh_root_proof"] = fresh_root_proof
            self.__record_queue_readiness_trace(intent.file_id, "queue_rescan_readiness", details)
        except Exception:
            # Snapshot preparation and emission are strictly diagnostic-only.
            pass

    @staticmethod
    def __queue_scan_token(process: object) -> tuple[object, object]:
        return getattr(process, "session_token", None), getattr(process, "generation", None)

    __external_initial_rescan_failure_reason = staticmethod(external_scan_failure_reason)

    def __queue_retry_diagnostics_enabled(self) -> bool:
        try:
            return self.queue_http_wait_trace_enabled()
        except Exception:
            return False

    def __trace_initial_rescan_rejection(
            self, intent: DeferredQueueIntent, failure_reason: str, proof: dict[str, object],
    ) -> None:
        try:
            allowed_failure_reasons = {
                "initial_local_scan_failed", "initial_local_scan_recoverable_failed",
                "initial_local_scan_unknown", "initial_local_scan_recoverable_unknown",
                "initial_local_scan_session_changed", "initial_local_scan_generation_reset",
                "initial_remote_scan_failed", "initial_remote_scan_unknown",
                "initial_remote_scan_session_changed", "initial_remote_scan_generation_reset",
            }
            allowed_proof_reasons = {
                "root_shape", "remote_not_ready", "builder_reader_unavailable",
                "overlay_unknown_unavailable", "overlay_not_unknown",
                "scan_reader_unavailable", "scan_snapshot_unknown", "source_absent",
                "source_shape_unknown", "run_mismatch", "below_work_floor",
                "ahead_of_process", "builder_proof_mismatch", "inspection_error",
                "baseline_unavailable", "baseline_run_mismatch", "baseline_not_newer",
                "accepted",
            }
            allowed_accumulator_gates = {
                "invalid_root", "no_active_generation", "no_current_outcome",
                "outcome_generation_mismatch", "root_outcome_missing",
                "root_outcome_invalid", "root_incomplete", "confirmed_delete",
                "source_absent", "source_shape", "accepted",
            }
            generations = intent.rescan_generations
            baseline_generation = None
            if isinstance(generations, tuple) and len(generations) == 2 and \
                    isinstance(generations[0], tuple) and len(generations[0]) == 2:
                candidate = generations[0][1]
                if type(candidate) is int and 0 <= candidate <= 2**63 - 1:
                    baseline_generation = candidate

            def bounded_generation(value: object) -> object:
                return value if type(value) is int and 0 <= value <= 2**63 - 1 else "unknown"

            proof_result = proof.get("result")
            proof_result = proof_result if proof_result in ("accepted", "rejected") else "unknown"
            proof_reason = proof.get("reason")
            proof_reason = proof_reason if proof_reason in allowed_proof_reasons else "unknown"
            root_proof_gate = proof.get("root_proof_gate")
            root_proof_gate = root_proof_gate if isinstance(root_proof_gate, dict) else {}
            accumulator_gate = root_proof_gate.get("gate")
            accumulator_gate = accumulator_gate if accumulator_gate in allowed_accumulator_gates else "unknown"
            relation = proof.get("generation_vs_baseline")
            relation = relation if relation in ("newer", "equal", "older", "unknown") else "unknown"
            self.logger.warning(
                "Deferred Queue final rejection corr=%s reason=%s proof=%s proof_reason=%s "
                "accumulator_gate=%s accumulator_generation=%s outcome_generation=%s "
                "root_final_complete=%s root_staging_complete=%s delete_fence_generation=%s "
                "baseline_generation=%s root_generation=%s process_generation=%s "
                "work_floor=%s generation_vs_baseline=%s remote_ready=%s "
                "run_matches_current=%s builder_proof_matches_source=%s",
                queue_trace_correlation(intent.file_id),
                failure_reason if failure_reason in allowed_failure_reasons else "unknown",
                proof_result,
                proof_reason,
                accumulator_gate,
                bounded_generation(root_proof_gate.get("active_generation")),
                bounded_generation(root_proof_gate.get("outcome_generation")),
                root_proof_gate.get("root_final_complete")
                if type(root_proof_gate.get("root_final_complete")) is bool else "unknown",
                root_proof_gate.get("root_staging_complete")
                if type(root_proof_gate.get("root_staging_complete")) is bool else "unknown",
                bounded_generation(root_proof_gate.get("confirmed_delete_generation")),
                baseline_generation if baseline_generation is not None else "unknown",
                bounded_generation(proof.get("root_generation")),
                bounded_generation(proof.get("process_generation")),
                bounded_generation(proof.get("effective_work_floor")),
                relation,
                proof.get("remote_ready") if type(proof.get("remote_ready")) is bool else "unknown",
                proof.get("run_matches_current")
                if type(proof.get("run_matches_current")) is bool else "unknown",
                proof.get("builder_proof_matches_source")
                if type(proof.get("builder_proof_matches_source")) is bool else "unknown",
            )
        except Exception:
            # The final rejection mirror is diagnostic-only.
            pass

    def __settle_initial_rescan_deadline(self, intent: DeferredQueueIntent, wait: InitialScanWait) -> None:
        if not intent.can_settle_initial_deadline(self.__deferred_queue_intents.get(intent.file_id)):
            return
        grace = wait is InitialScanWait.GRACE
        reason = "awaiting_scan_publication" if grace else "initial_scan_authority_deadline"
        if grace:
            # Scanner results publish after command processing. Give an
            # arrived result one turn to become authoritative.
            intent.initial_scan_deadline.grant_grace(self._ACTIVE_PROCESS_INTERVAL_SECONDS)
        self.__record_queue_readiness_trace(intent.file_id, "queue_rescan_readiness", {
            "schema": "queue_readiness.v1",
            "phase": "rescan_deadline_grace" if grace else "rescan_deadline",
            "origin": "auto_queue" if getattr(intent.command, "origin", "manual") == "auto_queue" else "manual",
            "outcome": "pending" if grace else "timeout",
            "reason": reason,
            "ready": False,
        })
        if grace:
            return
        # Snapshot old waiters before callbacks, which can synchronously
        # enqueue a new attempt. A retained claim still has to be restored.
        waiters = self.__detach_queued_deferred_commands({id(intent.command)}, waiter_file_id=intent.file_id)
        self.__retire_deferred_queue_intent(intent.file_id, reason, expected=intent)
        intent.initial_scan_deadline.clear()
        self.__notify_deferred_queue_failure(intent, reason, waiters=waiters)

    def __advance_initial_queue_rescan(
            self, intent: DeferredQueueIntent, deferred_file: ModelFile,
    ) -> InitialScanHandoff | None:
        """Consume this turn or return the authority for a normal Queue retry."""
        failure_reason = intent.initial_rescan_failure(
            self.__queue_scan_token(self.__local_scan_process), self.__queue_scan_token(self.__remote_scan_process),
        )
        allow_local_root_proof = False
        proof_diagnostic: dict[str, object] | None = None
        diagnostics = self.__queue_retry_diagnostics_enabled()
        if is_recoverable_initial_local_failure(failure_reason) and getattr(intent.command, "origin", "manual") == "manual":
            if diagnostics:
                proof_diagnostic = {}
            allow_local_root_proof = self.__has_fresh_local_root_scan_proof(
                deferred_file, intent, proof_diagnostic,
            )
            if proof_diagnostic is not None:
                try:
                    self.__record_queue_readiness_trace(
                        intent.file_id, "queue_rescan_readiness", {
                            "schema": "queue_readiness.v1",
                            "phase": "rescan_ready" if allow_local_root_proof else "rescan_unknown",
                            "origin": "manual",
                            "outcome": "ready" if allow_local_root_proof else "unknown",
                            "reason": "authoritative_local_root" if allow_local_root_proof else
                            self.__external_initial_rescan_failure_reason(failure_reason),
                            "ready": allow_local_root_proof,
                            "fresh_root_proof": proof_diagnostic,
                        },
                    )
                except Exception:
                    # Predicate diagnostics never alter Queue retry behavior.
                    pass
            if allow_local_root_proof:
                failure_reason = None
        if failure_reason is not None:
            if intent.retry_failed_joined_scan(failure_reason, self._initial_rescan_timeout_seconds()) and \
                    self.__queue_scoped_rescan(intent, phase="initial_rescan", join_active=False):
                intent.rescan_failure_reason = None
                return None
            external_reason = self.__external_initial_rescan_failure_reason(failure_reason)
            if self.__retire_deferred_queue_intent(intent.file_id, external_reason, expected=intent):
                if diagnostics:
                    self.__trace_initial_rescan_rejection(intent, failure_reason, proof_diagnostic or {})
                self.__notify_deferred_queue_failure(intent, external_reason)
            return None

        # A published result wins over the deadline. Selected-root proof may
        # establish local readiness while the rest of the scan still runs.
        local_root_proved = allow_local_root_proof
        if not allow_local_root_proof and intent.command.origin == "manual":
            allow_local_root_proof = self.__queue_missing_root_token(deferred_file, probe=False) is not None
        pair_fallback = allow_local_root_proof and not intent.joined_rescan_tokens
        observation = {} if diagnostics else None
        handoff = self.__queue_scoped_rescan_handoff(
            intent, deferred_file, allow_recoverable_local_root_proof=allow_local_root_proof,
            local_root_proved=local_root_proved, allow_pair_fallback=pair_fallback, diagnostic=observation,
        )
        turn = intent.initial_rescan_turn(handoff, self._initial_rescan_timeout_seconds())
        if isinstance(turn, InitialScanHandoff):
            if turn.pair_fallback:
                self.__record_queue_rescan_ready(intent, selected_root=False)
            return turn
        if turn is not InitialScanWait.PENDING:
            self.__settle_initial_rescan_deadline(intent, turn)
            return None
        if observation is not None:
            if pair_fallback and proof_diagnostic is not None:
                observation["fresh_root_proof"] = proof_diagnostic
            self.__record_deferred_queue_wait(intent, observation)
        return None

    def __ordinary_queue_rescan_ready(self, intent: DeferredQueueIntent, file: ModelFile) -> bool:
        observation = {} if self.__queue_retry_diagnostics_enabled() else None
        if self.__queue_scoped_rescan_handoff(
                intent, file, allow_recoverable_local_root_proof=True, diagnostic=observation,
        ):
            return True
        if observation is not None:
            self.__record_deferred_queue_wait(intent, observation, file=file)
        return False

    def __staging_queue_scan_ready(self, intent: DeferredQueueIntent, file: ModelFile) -> bool:
        wait = intent.staging_scan_wait
        assert wait is not None
        if intent.initial_scan_deadline.hard_expired():
            self.__settle_initial_rescan_deadline(intent, InitialScanWait.EXPIRED)
            return False
        current = self.__local_scan_process.root_scan_authority_snapshot(intent.path_pair_id)
        if current is None or current[0] != wait.scan_floor[0] or current[1] < wait.scan_floor[1] or \
                file.file_id != intent.file_id or self.__folder_queue_paths(file.path_pair_id) != wait.paths or \
                self.__folder_queue_endpoint() != wait.endpoint or \
                self.__model_builder.get_remote_source_root(file.file_id) is not wait.source:
            self.__fail_deferred_queue_intent(intent, "staging_scope_changed")
            return False
        if not self.__queue_staging_scope_clear(file.full_path, file.path_pair_id, file.file_id, wait.leaves,
                                                coalescing=True):
            self.__fail_deferred_queue_intent(intent, "staging_ownership_changed")
            return False
        proof = self.__current_local_root_scan_proof(file, allow_reconciled=True)
        ready = (proof is not None and proof[1] == wait.scan_floor[0] and proof[2] >= wait.scan_floor[1] and
                 self.__has_current_lftp_ownership_census())
        deadline = intent.initial_scan_deadline.wait(self._initial_rescan_timeout_seconds(), ready=ready)
        if deadline is InitialScanWait.READY:
            return True
        if deadline is not InitialScanWait.PENDING:
            self.__settle_initial_rescan_deadline(intent, deadline)
        return False

    def __prepare_deferred_queue_retries(self) -> dict[Command, tuple[DeferredQueueIntent, bool]]:
        """Put only ready intents back into the normal command flow."""
        joined_commands = {}
        intents = self.__deferred_queue_intents
        if not intents:
            return joined_commands
        queued_stops, queued_commands = set(), set()
        with self.__command_queue.mutex:
            for command in self.__command_queue.queue:
                queued_commands.add(id(command))
                if command.action == Controller.Command.Action.STOP:
                    queued_stops.add(command.filename)
        for file_id, intent in list(intents.items()):
            if intents.get(file_id) is not intent:
                continue
            if file_id in getattr(self, "_Controller__pending_folder_queue_writes", ()):
                continue
            if intent.stop_requested:
                # Restoration may complete on a later turn, but this intent
                # is terminal for Queue admission and must never re-enqueue.
                stop = intent.stop_settlement
                if stop is not None and stop.expired(time.monotonic()):
                    self.__notify_stop_callbacks(
                        stop.take_callbacks() or [], False, "Queue stop is waiting for collision cleanup", 409,
                    )
                reason, error_code = intent.queue_failure
                if self.__retire_deferred_queue_intent(
                        file_id, "stopped" if stop is not None else reason, error_code, expected=intent,
                ):
                    self.__finish_deferred_stop(intent)
                continue
            try:
                deferred_file = self.__model.get_file(intent.command.filename)
            except ModelError:
                self.__fail_deferred_queue_intent(intent, "file_missing", 404)
                continue
            if file_id in queued_stops or intent.command.filename in queued_stops:
                continue
            try:
                if self.__is_explicitly_stopped(deferred_file.full_path, intent.path_pair_id) and \
                        not intent.stop_marker_at_defer:
                    self.__fail_deferred_queue_intent(intent, "stopped")
                    continue
            except Exception:
                self.__fail_deferred_queue_intent(intent, "stop_state_unknown")
                continue
            phase = intent.phase
            announce_existing_handoff = False
            if intent.staging_scan_wait is not None:
                if not self.__staging_queue_scan_ready(intent, deferred_file):
                    continue
            elif phase == "initial_rescan":
                handoff = self.__advance_initial_queue_rescan(intent, deferred_file)
                if handoff is None or intents.get(file_id) is not intent:
                    continue
                if intent.accept_initial_handoff(handoff):
                    joined_commands[intent.command] = (intent, handoff.allow_local_root_proof)
                else:
                    del intents[file_id]
                announce_existing_handoff = not handoff.pair_fallback
            elif phase == "collision":
                future = getattr(self, "_Controller__collision_compare_future", None)
                if future is not None and not future.done():
                    if self.__queue_retry_diagnostics_enabled():
                        self.__record_deferred_queue_wait(intent, {
                            "reason": "comparison_pending", "proof": "unknown",
                        })
                    continue
            elif phase == "rescan" and not self.__ordinary_queue_rescan_ready(intent, deferred_file):
                continue

            enqueue = id(intent.command) not in queued_commands
            if enqueue:
                self.__command_queue.put(intent.command)
            if announce_existing_handoff or (enqueue and phase in ("initial_rescan", "rescan")):
                self._record_authority_handoff_breadcrumb(
                    intent.file_id,
                    event="intent_reenqueued",
                    side="local" if intent.staging_scan_wait is not None else "both",
                    outcome="reenqueued",
                )
        return joined_commands

    def __queue_preflight_intent_with_stop_state(
            self, file: ModelFile, command: "Controller.Command",
            intent: Optional[DeferredQueueIntent],
    ) -> tuple[DeferredQueueIntent, bool]:
        """Check Stop before a new intent can acquire or restore a physical claim."""
        if intent is not None:
            return intent, False
        candidate = DeferredQueueIntent(command, file.file_id, file.path_pair_id)
        try:
            candidate.stop_marker_at_defer = self.__is_explicitly_stopped(file.full_path, file.path_pair_id)
        except Exception:
            candidate.begin_retirement("stop_state_unknown")
            self.__deferred_queue_intents[file.file_id] = candidate
            self.logger.warning("Queue collision preflight stop-state lookup failed", exc_info=True)
            return candidate, True
        return candidate, False

    def __queue_collision_readers(
            self, file_id: str, staging_root: str, source: str, destination: str,
            authority: set[str],
    ) -> CollisionLeafReaders:
        remote_identity = self.__model_builder.get_queue_collision_source_identity
        reconciled = frozenset(authority)
        return CollisionLeafReaders(
            source, destination, self.__safe_final_move_candidate, collision_claim.path_signature,
            collision_claim.signatures_match,
            lambda leaf: remote_identity(file_id, leaf, reconciled),
            lambda path: self.__source_has_lftp_temp_artifact(staging_root, path, file_id),
        )

    def __queue_collision_leaf_batch(
            self, file: ModelFile, intent: DeferredQueueIntent,
    ) -> tuple[str, str, Optional[DeferredQueueIntent]]:
        """Advance one native comparison under the Controller's claim and scan fences."""
        trace = intent.collision_claim_failure or CollisionLeafTrace()

        def outcome(action: str, reason: str) -> tuple[str, str, DeferredQueueIntent]:
            try:
                origin = "auto_queue" if getattr(intent.command, "origin", "manual") == "auto_queue" else "manual"
                self.__record_queue_readiness_trace(file.file_id, "queue_preflight_outcome", lambda: trace.details(
                    origin, "rejected" if action == "reject" else action, reason,
                ))
            except Exception:
                pass
            return action, reason, intent

        try:
            if intent.file_id != file.file_id or intent.path_pair_id != file.path_pair_id:
                return outcome("reject", "collision_claim_identity_unknown")
            if intent.collision_terminal_reason is not None:
                return outcome("reject", intent.collision_terminal_reason)
            if intent.collision_claim_failure is not None:
                return outcome("reject", "collision_preflight_error")
            preparation = getattr(self, "_Controller__collision_preparation", None)
            if preparation is not None and preparation.intent is intent:
                return outcome("deferred", "comparison_pending")
            trace.gate = "root_resolution"
            resolved = self.__resolve_safe_final_move_paths(file.full_path, file.path_pair_id)
            if resolved is None or file.path_pair_id is None:
                return outcome("reject", "collision_claim_identity_unknown")
            staging_root, final_root, source_root, destination_root = resolved
            if self.__queue_collision_io_overlaps(source_root, destination_root):
                return outcome("reject", "collision_claim_identity_unknown")
            trace.gate = "safe_roots"
            if not self.__safe_existing_directory(source_root) or not self.__safe_existing_directory(destination_root):
                return outcome("reject", "collision_not_terminalizable")
            trace.gate = "authority"
            authority = getattr(self, "_Controller__reconciled_remote_path_pair_ids", None)
            tokens = getattr(self, "_Controller__scan_authority_tokens", {})
            token = read_scan_token(tokens.get("remote", {}).get(file.path_pair_id), nonempty=False)
            if not isinstance(authority, set) or file.path_pair_id not in authority or token is None:
                return outcome("reject", "collision_authority_unknown")
            readers = self.__queue_collision_readers(file.file_id, staging_root, source_root, destination_root, authority)
            batch = intent.collision_leaf_batch
            if batch is None:
                trace.gate = "snapshot"
                batch = QueueCollisionBatch.capture(
                    readers, self.__model_builder.get_staging_collision_relative_paths(file.file_id), token,
                    _COLLISION_CLAIM_SCAN_LIMIT, collision_claim.COMPARE_MAX_BYTES,
                    placement_publication.reject_nested_mounts_or_reparse_points, trace,
                )
                intent.collision_leaf_batch = batch
                # Cleanup gets a successor fence after the earlier classification scan.
                intent.reset_for_collision()
            elif batch.rescan_requested or token != batch.token:
                trace.gate = "retained_batch" if batch.rescan_requested else "remote_token"
                return outcome("reject", "collision_authority_stale")
            claim = getattr(self, "_Controller__collision_compare_claim", None)

            def claimed_source(source: str, before: Signature) -> tuple[str, Signature]:
                return (claim.private, claim.source_signature) if source == claim.original else (source, before)

            trace.gate = "revalidation"
            if not batch.is_current(readers, claimed_source if claim is not None else None, trace):
                return outcome("reject", "collision_authority_stale")
            if batch.all_retired:
                trace.gate = "scoped_rescan"
                if not self.__queue_scoped_rescan(intent):
                    return outcome("reject", "scoped_rescan_request_failed")
                batch.rescan_requested = True
                return outcome("deferred", "collision_equal_scoped_rescan")
            tracker = _MoveMutationTracker(file.file_id, getattr(self.__context, "breadcrumb_trace", None))
            updater = getattr(self, "_Controller__updater", None)
            begin = getattr(updater, "begin_final_move_local_root_invalidation", None)
            finish = getattr(updater, "finish_final_move_local_root_invalidation", None)
            root_name = file.full_path.replace("\\", "/").split("/", 1)[0]
            generation = getattr(self.__local_scan_process, "generation", None)
            invalidation = None
            try:
                leaf = batch.leaves[batch.index]
                if claim is not None:
                    if callable(begin) and type(generation) is int:
                        invalidation = begin(root_name, file.path_pair_id, generation)
                    trace.gate = "claim_owner"
                    if self.__deferred_collision_claim_match(intent) is not True or \
                            readers.candidate(source_root, leaf.relative) != claim.original or \
                            readers.candidate(destination_root, leaf.relative) != claim.destination:
                        return outcome("reject", "collision_claim_identity_unknown")
                    trace.gate = "settlement"
                    if intent.prepared_collision_claim is claim and type(invalidation) is int:
                        lifecycle = getattr(self, "_Controller__transfer_lifecycle_epochs", {}).get(file.file_id, 0)
                        scope = _QueueCollisionTerminal(
                            intent=intent, root=root_name, pair_id=intent.path_pair_id, scanner=self.__local_scan_process,
                            invalidation=invalidation, lifecycle=lifecycle, batch=batch, index=batch.index, tracker=tracker,
                        )
                        if self.__start_collision_terminal(claim, scope):
                            invalidation = None
                        return outcome("deferred", "comparison_pending")
                    disposition = self.__settle_collision_claim_for_tree(source_root, destination_root, tracker)
                    if disposition == "equal":
                        batch.index += 1
                    elif disposition != "pending":
                        return outcome("reject", "collision_conflict")
                else:
                    trace.gate = "cached_conflict"
                    source = readers.candidate(source_root, leaf.relative)
                    destination = readers.candidate(destination_root, leaf.relative)
                    if self.__cached_collision_outcome(source, destination) is not None:
                        return outcome("reject", "collision_conflict")
                    trace.gate = "claim"
                    if not intent.collision_claim_fallback and file.full_path == root_name and callable(begin) and type(generation) is int:
                        epoch = getattr(self, "_Controller__collision_compare_epoch", 0)
                        lifecycle = getattr(self, "_Controller__transfer_lifecycle_epochs", {}).get(file.file_id, 0)
                        worker_trace = replace(trace, claim=trace.claim.copy())
                        owner = _CollisionPreparation(intent, root_name, source, destination, leaf.source, leaf.destination,
                                                           epoch, lifecycle, token, None, tracker, worker_trace)
                        if self.__prepare_collision_claim(owner, staging_root, final_root):
                            return outcome("deferred", "comparison_pending")
                    if callable(begin) and type(generation) is int:
                        invalidation = begin(root_name, file.path_pair_id, generation)
                    self.__claim_and_compare_collision_leaf(
                        source, destination, file.path_pair_id, tracker,
                        expected_source_signature=leaf.source, expected_destination_signature=leaf.destination,
                        claim_diagnostic=trace.record_claim,
                    )
            finally:
                if type(invalidation) is int and callable(finish):
                    finish(root_name, file.path_pair_id, invalidation,
                           tracker.outcome != _MoveMutationOutcome.NO_MUTATION)
            return outcome("deferred", "comparison_pending")
        except CollisionRefusal as refusal:
            return outcome("reject", str(refusal))
        except Exception as error:
            trace.record_failure(error)
            self.logger.warning("Queue leaf collision preflight failed")
            return outcome("reject", "collision_preflight_error")

    def __queue_collision_preflight(
            self, file: ModelFile, command: "Controller.Command",
            intent: Optional[DeferredQueueIntent],
            *, collision: QueueCollisionObservation | None = None,
    ) -> tuple[str, str, Optional[DeferredQueueIntent], QueueCollisionObservation | None]:
        """Settle a stopped-root collision before exclusions or LFTP."""
        preparation = getattr(self, "_Controller__collision_preparation", None)
        if preparation is not None and self._has_active_collision_comparison(file.full_path, file.path_pair_id):
            if isinstance(preparation.intent, DeferredQueueIntent) and preparation.intent.file_id == file.file_id:
                return (*self.__queue_collision_wait(preparation.intent, command), collision)
            return "reject", "collision_claim_identity_unknown", intent, collision
        cancellation = getattr(self, "_Controller__collision_settlement", None)
        if cancellation is not None and self._has_active_collision_comparison(file.full_path, file.path_pair_id):
            if intent is not None and self.__deferred_collision_claim_match(intent) is True:
                return (*self.__queue_collision_wait(intent, command), collision)
            return "reject", "collision_claim_identity_unknown", intent, collision
        active_claim = getattr(self, "_Controller__collision_compare_claim", None)
        claim_match: Optional[bool] = False
        if active_claim is not None:
            candidate_intent, stop_state_unknown = self.__queue_preflight_intent_with_stop_state(
                file, command, intent,
            )
            if stop_state_unknown:
                return "reject", "stop_state_unknown", candidate_intent, collision
            claim_match = self.__deferred_collision_claim_match(candidate_intent)
            if claim_match is None:
                return "reject", "collision_claim_identity_unknown", candidate_intent, collision
            if claim_match:
                intent = candidate_intent
        elif getattr(self, "_Controller__collision_compare_future", None) is not None:
            # A future without its owner claim is stale/ambiguous; never
            # admit Queue against that unknown collision worker state.
            return "reject", "collision_claim_identity_unknown", intent, collision
        if intent is not None and intent.phase in ("rescan", "initial_rescan"):
            rescan_handoff = self.__queue_scoped_rescan_handoff(
                intent,
                allow_recoverable_local_root_proof=intent.phase == "rescan",
            )
            if rescan_handoff is None:
                return "deferred", "scoped_rescan_pending", intent, collision
            if intent.phase == "initial_rescan":
                # Initial readiness is only a model-authority gate. Remove
                # that intent before collision preflight so cleanup cannot
                # reuse its fence or consume its retry budget.
                self.__deferred_queue_intents.pop(intent.file_id, None)
                intent.reset_for_collision()
                intent = None
            # A ready scan cannot authorize admission while the exact active
            # claim is still private.  Re-enter collision settlement first;
            # equal cleanup will request a new post-cleanup scan fence.
            if intent is not None and claim_match is True and (
                    getattr(self, "_Controller__collision_compare_claim", None) is not None or
                    getattr(self, "_Controller__collision_compare_future", None) is not None
            ):
                intent.phase = "collision"
        # A scan can report no collision while a completed comparison still owns
        # its private claim. Settle the claim before trusting that snapshot.
        if intent is not None and intent.collision_leaf_batch is not None and intent.phase == "collision":
            return (*self.__queue_collision_leaf_batch(file, intent), collision)
        if intent is not None and intent.phase == "collision" and claim_match is True:
            claim = getattr(self, "_Controller__collision_compare_claim", None)
            future = getattr(self, "_Controller__collision_compare_future", None)
            if claim is not None or future is not None:
                if future is not None and not future.done():
                    return (*self.__queue_collision_wait(intent, command), collision)
                return (*self.__queue_collision_move(file, command, intent), collision)
        # A resumed Stage wait can already have checked this model root in
        # the same work turn. Private claims still take precedence.
        if collision is None or collision.verified_file_id != file.file_id:
            collision = observe_queue_collision(file.file_id, self.__model_builder)
        if collision.verified_file_id != file.file_id:
            return "reject", "collision_authority_unknown", intent, collision
        if not collision.unresolved:
            batch = intent.collision_leaf_batch if intent is not None else None
            if batch is not None:
                if not batch.rescan_requested or not batch.all_retired:
                    return "reject", "collision_authority_stale", intent, collision
                try:
                    resolved = self.__resolve_safe_final_move_paths(file.full_path, file.path_pair_id)
                    if resolved is None or not batch.is_current(self.__queue_collision_readers(
                            file.file_id, resolved[0], resolved[2], resolved[3], self.__reconciled_remote_path_pair_ids,
                    )):
                        return "reject", "collision_authority_stale", intent, collision
                except Exception:
                    return "reject", "collision_authority_stale", intent, collision
            if intent is not None and intent.phase == "collision":
                if intent.scoped_rescan_attempts >= 1:
                    return "reject", "collision_authority_stale", intent, collision
                return (*self.__queue_collision_rescan(intent, "collision_state_rescan_required"), collision)
            self.__queue_collision_observe(file.file_id, command, "clear", "no_unresolved_collision")
            return "clear", "no_unresolved_collision", intent, collision
        if intent is None:
            intent, stop_state_unknown = self.__queue_preflight_intent_with_stop_state(file, command, None)
            if stop_state_unknown:
                return "reject", "stop_state_unknown", intent, collision
        try:
            active_compare = self._has_active_collision_comparison(file.full_path, file.path_pair_id)
        except Exception:
            active_compare = False
        future = getattr(self, "_Controller__collision_compare_future", None)
        if active_compare and future is not None and not future.done():
            return (*self.__queue_collision_wait(intent, command), collision)
        if collision.terminalizable:
            return (*self.__queue_collision_move(file, command, intent), collision)
        if intent.scoped_rescan_attempts < 1:
            return (*self.__queue_collision_rescan(intent, "collision_scan_not_terminalizable"), collision)
        if file.is_dir:
            return (*self.__queue_collision_leaf_batch(file, intent), collision)
        return "reject", "collision_not_terminalizable", intent, collision

    def __queue_collision_observe(self, file_id: str, command: Command, outcome: str, reason: str) -> None:
        self.__record_queue_readiness_trace(file_id, "queue_preflight_outcome", {
            "schema": "queue_readiness.v1", "phase": "preflight",
            "origin": "auto_queue" if getattr(command, "origin", "manual") == "auto_queue" else "manual",
            "outcome": outcome, "reason": reason,
        })

    def __queue_collision_rescan(self, intent: DeferredQueueIntent, reason: str) -> tuple[str, str, DeferredQueueIntent]:
        if self.__queue_scoped_rescan(intent):
            return "deferred", reason, intent
        return "reject", "scoped_rescan_request_failed", intent

    def __queue_collision_wait(self, intent: DeferredQueueIntent, command: Command) -> tuple[str, str, DeferredQueueIntent]:
        intent.phase = "collision"
        self.__queue_collision_observe(intent.file_id, command, "deferred", "comparison_pending")
        return "deferred", "comparison_pending", intent

    def __queue_collision_move(self, file: ModelFile, command: Command,
                               intent: DeferredQueueIntent) -> tuple[str, str, DeferredQueueIntent]:
        try:
            result = self.__move_from_staging(file.full_path, file.path_pair_id, require_collision_proof=True)
        except Exception:
            self.logger.warning("Queue collision preflight failed", exc_info=True)
            return "reject", "collision_preflight_error", intent
        if result in (MoveFromStagingResult.COMPLETED, MoveFromStagingResult.ALREADY_COMPLETED):
            return self.__queue_collision_rescan(intent, "collision_equal_scoped_rescan")
        if result == MoveFromStagingResult.DEFERRED:
            # Even a completed compare still owns its claim until a Controller
            # turn settles it. A scan must not bypass that ownership.
            if getattr(self, "_Controller__collision_compare_future", None) is None:
                return "reject", "collision_deferred_terminal", intent
            return self.__queue_collision_wait(intent, command)
        reason = "collision_{}".format(getattr(result, "name", "unknown").lower())
        self.__queue_collision_observe(file.file_id, command, "rejected", reason)
        return "reject", reason, intent

    def __set_active_scanner_files(
        self, active_files: list[tuple[str, Optional[str], Optional[str]]]
    ) -> None:
        if isinstance(self.__active_scanner, MultiPathActiveScanner):
            self.__active_scanner.set_active_files(active_files)
        else:
            self.__active_scanner.set_active_files([name for name, _, _ in active_files])

    def _update_model_compat(self) -> None:
        updater = getattr(self, "_Controller__updater", None)
        if not isinstance(updater, ModelUpdater):
            updater = ModelUpdater(self)
            self.__updater = updater
        self.__sync_private_move_copies()
        updater.update()

    def __incoming_recovery_downloading_roots(self) -> list[tuple[str, int]]:
        snapshot: list[tuple[str, int]] = []
        try:
            candidates = tuple((file_id, dispatch.operation_sequence)
                               for file_id, dispatch in self.__pending_queues.items())
            with self.__model_lock:
                for file_id, sequence in candidates:
                    file = self.__model.get_file(file_id)
                    if getattr(file, "file_id", None) != file_id:
                        continue
                    if type(sequence) is int:
                        snapshot.append((file_id, sequence))
        except Exception:
            return []
        return snapshot

    def __record_incoming_recovery_root_defaults(
            self, roots: list[tuple[str, int]],
    ) -> None:
        observations: list[tuple[str, int, dict[str, object]]] = []
        retirements: list[tuple[str, int]] = []
        try:
            pending = self.__pending_queues
            with self.__model_lock:
                for file_id, sequence in roots:
                    # A retained Queue dispatch still owns this lifecycle;
                    # do not describe it as retired merely because the model
                    # rendered a queued/default row for the current tick.
                    if file_id in pending:
                        continue
                    file = self.__model.get_file(file_id)
                    state_name = getattr(getattr(file, "state", None), "name", None)
                    if state_name == "DOWNLOADING":
                        continue
                    if state_name != "DEFAULT" or getattr(file, "complete_local_coverage", None) is not False:
                        retirements.append((file_id, sequence))
                        continue
                    observations.append((file_id, sequence, {
                        "root_state": "default",
                        "coverage": "incomplete",
                        "publication_outcome": "default_incomplete",
                    }))
        except Exception:
            return
        for file_id, sequence, fields in observations:
            try:
                recorder = self.__incoming_recovery_flow_recorder(file_id, sequence)
                if recorder is not None:
                    recorder("root_default", fields)
            except Exception:
                pass
        for file_id, sequence in retirements:
            try:
                recorder = self.__incoming_recovery_flow_recorder(
                    file_id, sequence,
                )
                if recorder is not None:
                    recorder("queue_retired", {
                        "phase": "retirement",
                        "root_state": "unknown",
                        "coverage": "unknown",
                    })
            except Exception:
                pass

    __update_model = _update_model_compat

    def __admit_stop(
            self, launch: _FolderStop, stopped_queue_ids: set[str],
            pending_dispatches: QueueDispatchRegistry,
            download_start: Optional[DownloadStartLifecycleEntry] = None,
    ) -> Optional[StopAdmission]:
        file_id, folder = launch.file.file_id, launch.folder_resume
        if not launch.durable and folder is not None and not self.__write_folder_resume_intent(folder[0], None, stopped_id=file_id):
            return None
        self.__persist.stopped_file_names.add(file_id)
        dispatch = None if launch.route is StopRoute.DEFERRED_QUEUE else pending_dispatches.detach(file_id)
        stopped_queue_ids.add(file_id)
        self._download_starts.suppress(file_id)
        return StopAdmission(
            launch.marker_before, folder, dispatch, download_start,
            predecessor_sequence=launch.predecessor_sequence if launch.durable else None,
            durable_folder_stop=launch.durable,
        )

    def __stop_idle_is_proven(self) -> bool:
        return idle_stop_confirmed(
            getattr(self, "_Controller__private_status_census_snapshot", None),
            getattr(self, "_Controller__progress_publication_epoch", 0),
            getattr(self, "_Controller__lftp_idle_status_authoritative", False),
        )

    def __has_pending_saved_folder(self, file_id: str, saved: tuple[str, str]) -> bool:
        updater = getattr(self, "_Controller__updater", None)
        request = updater.startup_stage_reads.pending_folder(file_id) if isinstance(updater, ModelUpdater) else None
        if request is not None and request.saved_identity == saved:
            return True
        with self.__command_queue.mutex:
            return any(command.filename == file_id and command.origin == "startup_recovery"
                       and command.action is Controller.Command.Action.QUEUE
                       and (command.saved_folder_result is None or
                            command.saved_folder_result.request.saved_identity == saved)
                       for command in self.__command_queue.queue)

    def __process_stop_command(
            self, command: Command, file: ModelFile, pending_dispatches: QueueDispatchRegistry,
            stopped_queue_ids: set[str], fail: Callable[[Command, str, int, ModelFile], None],
    ) -> None:
        file_id = file.file_id
        deferred = self.__deferred_queue_intents.get(file_id)
        existing = next((
            operation.stop for operation in self.__lftp_owner.operations()
            if operation.file_id == file_id and getattr(operation, "stop", None) is not None
            and operation.stop.callbacks is not None and self.__lftp_operation_is_current(operation)
        ), None)
        if existing is None and deferred is not None and deferred.stop_settlement is not None:
            if deferred.stop_settlement.callbacks is not None:
                existing = deferred.stop_settlement
        accepted, rejected = StopSettlement.admit_callbacks(command.callbacks, existing)
        self.__notify_stop_callbacks(rejected, False, "Stop is already pending; retry later", 503)
        if existing is not None or (command.callbacks and not accepted):
            return
        command.callbacks = accepted

        retry_stopped = self.__is_explicitly_stopped(file.full_path, file.path_pair_id)
        completion = self.__has_pending_completion_transaction(file_id)
        predecessor = pending_dispatches.get(file_id)
        route = plan_stop(
            file,
            pending_dispatch=predecessor is not None,
            deferred_queue=deferred is not None,
            pending_completion=completion,
            retry_stopped=retry_stopped,
            active_scan_ready=file_id in getattr(self, "_Controller__active_scan_ready_file_ids", set()),
            deletion_pending=lambda: self.__has_pending_delete_local_command(file_id),
            idle_proven=self.__stop_idle_is_proven,
        )
        folder = self.__folder_resume_for(file)
        if (route in (StopRoute.NOT_ACTIVE, StopRoute.NOT_STOPPABLE, StopRoute.TRANSFER)
                and predecessor is None and not completion and file.is_dir and folder is not None
                and folder[0] == file_id and file.state != ModelFile.State.DOWNLOADING
                and self.__has_pending_saved_folder(file_id, folder[1])
                and not any(status.file_id == file_id and status.state in (
                    LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING,
                ) for status in self.__last_lftp_statuses or ())):
            route = (StopRoute.DELETE_PENDING if self.__has_pending_delete_local_command(file_id)
                     else StopRoute.SAVED_STARTUP)
        if route not in (StopRoute.TRANSFER, StopRoute.DEFERRED_QUEUE, StopRoute.PENDING_COMPLETION,
                         StopRoute.SAVED_STARTUP):
            fail(command, route.value.format(command.filename), 409, file)
            return
        launch = _FolderStop(command, file, route, deferred, completion, folder,
                             file_id in self.__persist.stopped_file_names,
                             predecessor.operation_sequence if predecessor is not None else None)
        if route is StopRoute.TRANSFER or not self.__park_stop_folder_write(launch, fail):
            self.__finish_stop_launch(launch, pending_dispatches, stopped_queue_ids, fail)

    def __park_stop_folder_write(
            self, launch: _FolderStop, fail: Callable[[Command, str, int, ModelFile], None],
    ) -> bool:
        folder, target = launch.folder_resume, getattr(self, "_Controller__persist_controller_path", None)
        if folder is None or target is None:
            return False
        if not self.__schedule_folder_write(launch, target, FolderIntentWrite(folder[0], None, (launch.file.file_id, True))):
            fail(launch.command, *_FOLDER_WRITE_FAILED, launch.file)
        return True

    def __finish_stop_launch(
            self, launch: _FolderStop, pending_dispatches: QueueDispatchRegistry,
            stopped_queue_ids: set[str], fail: Callable[[Command, str, int, ModelFile], None],
    ) -> None:
        command, file, route = launch.command, launch.file, launch.route
        file_id = file.file_id
        if route is StopRoute.TRANSFER:
            self.__dispatch_transfer_stop(launch, pending_dispatches, stopped_queue_ids, fail)
            return
        admission = self.__admit_stop(launch, stopped_queue_ids, pending_dispatches)
        if admission is None:
            fail(command, *_FOLDER_WRITE_FAILED, file)
            return
        if route is StopRoute.DEFERRED_QUEUE:
            deferred = launch.deferred
            assert deferred is not None
            # This Stop owns the marker without advancing the transfer epoch.
            with self.__command_state_lock():
                self.__command_processes.preserve_stop_marker(file_id)
            deferred.stop_settlement = StopSettlement(
                list(command.callbacks) or None, admission=admission,
                deadline=time.monotonic() + 5.0,
                refresh_generation=getattr(self, "_Controller__path_pair_refresh_generation", None),
                lifecycle_epoch=getattr(self, "_Controller__transfer_lifecycle_epochs", {}).get(file_id, 0),
            )
            retirement = self.__retire_owned_deferred_queue_intent(deferred, "stopped")
            if retirement is DeferredQueueRetirement.BLOCKED:
                deferred.stop_settlement.take_callbacks()
                fail(command, "Queue stop is waiting for collision cleanup", 409, file)
                return
            self.__record_command_breadcrumb(
                command=command, message="command_dispatched",
                details={"command": "STOP", "mode": route.value}, file=file,
            )
            if retirement is DeferredQueueRetirement.RETIRED:
                self.__finish_deferred_stop(deferred, (command, file))
            return

        if route is StopRoute.SAVED_STARTUP:
            self.__advance_transfer_lifecycle(file_id, explicit_stop=True)
            self.__retire_startup_folder_presentation(file_id)
            self.__finish_stop_success(file_id, command.callbacks, (command, file), route.value)
            return

        self.__consume_pending_completion_transaction(file_id)
        self.__advance_transfer_lifecycle(file_id)
        self.__next_lftp_status_poll_at = None
        self.__lftp_idle_status_authoritative = False
        self.__record_transfer_stop_breadcrumb(
            file_id, source="stop", marker_before=admission.marker_before, marker_after=True,
            backend_outcome="success", marker_observed=True, rejection_reason="none",
            message="transfer_stop_pending_completion",
        )
        self.__finish_stop_success(file_id, command.callbacks, (command, file), route.value)

    def __dispatch_transfer_stop(
            self, launch: _FolderStop, pending_dispatches: QueueDispatchRegistry,
            stopped_queue_ids: set[str], fail: Callable[[Command, str, int, ModelFile], None],
    ) -> None:
        command, file, completion = launch.command, launch.file, launch.completion
        file_id, pair_id = file.file_id, file.path_pair_id
        try:
            paths = launch.transfer_paths
            if paths is None:
                pair = self.__get_path_pair(pair_id)
                remote_path = local_path = remote_base = None
                local_base = self.__get_staging_path(pair_id if pair else None)
                if pair is not None:
                    assert pair_id is not None
                    remote_base = pair.remote_path
                    remote_path, local_path = paired_stop_paths(
                        self.__canonical_relative_transfer_path(file), remote_base,
                        self.__path_pair_staging_paths.get(pair_id, pair.local_path),
                    )
                if launch.folder_resume is not None and self.__park_stop_folder_write(
                        replace(launch, transfer_paths=(remote_path, local_path, remote_base, local_base)), fail):
                    return
            else:
                remote_path, local_path, remote_base, local_base = paths
            marker_before = launch.marker_before
            lifecycle_before = self._download_starts.snapshot(file_id)
            self.__log_stop_resume_trace(
                "stop", file_id, file.name, pair_id, file.is_dir, getattr(file.state, "name", file.state),
                remote_base, local_base, marker_before,
            )
            admission = self.__admit_stop(launch, stopped_queue_ids, pending_dispatches, lifecycle_before)
            if admission is None:
                fail(command, *_FOLDER_WRITE_FAILED, file)
                return

            sequence = self.__pending_queues.next_sequence(file_id)
            poll_correlation = None
            try:
                from lftp.lftp import _lftp_private_status_frame_capture_enabled
                if isinstance(self.__lftp, Lftp) and _lftp_private_status_frame_capture_enabled(
                        "lftp-poll:" + "0" * 16, getattr(self.__lftp, "_Lftp__breadcrumb_trace", None)):
                    poll_correlation = "lftp-poll:" + secrets.token_hex(8)
            except Exception:
                pass

            full_path = file.full_path

            def kill() -> object:
                trace = {"trace_poll_correlation": poll_correlation} if poll_correlation else {}
                return self.__lftp.kill(
                    full_path, path_pair_id=pair_id, remote_path=remote_path, local_path=local_path, **trace,
                )

            def submit(backend_stop: Callable[[], object]) -> bool:
                return self.__submit_lftp_operation(
                    "stop", backend_stop, file_id, sequence,
                    stop_poll_correlation=poll_correlation,
                    stop=StopSettlement(
                        list(command.callbacks) or None, admission=admission, remote_path=remote_path,
                        pair_id=pair_id, is_dir=file.is_dir, pending_completion=completion,
                    ),
                )

            failure_detail: str | Exception = command.filename
            try:
                outcome = dispatch_stop(kill, submit if self.__uses_async_lftp_owner() else None)
            except (LftpError, LftpJobStatusParserError, RcloneTransferError) as dispatch_error:
                outcome = StopDispatch.BACKEND_ERROR
                failure_detail = dispatch_error
            backend, reason, error, status = outcome.value
            if error is not None:
                self.__rollback_stop_admission(
                    file_id, admission, backend_outcome=backend, rejection_reason=reason,
                    sequence=sequence, poll_correlation=poll_correlation,
                )
                assert status is not None
                fail(command, error.format(str(failure_detail)), status, file)
                return

            self.__record_transfer_stop_breadcrumb(
                file_id, source="stop", marker_before=marker_before, marker_after=True, backend_outcome=backend,
                marker_observed=True, operation_sequence=sequence, rejection_reason=reason,
                message="transfer_stop_marker_transition", stop_poll_correlation=poll_correlation,
            )
            # Require the next status publication to observe this exact Stop.
            self.__advance_transfer_lifecycle(file_id, explicit_stop=True)
            self.__next_lftp_status_poll_at = None
            self.__lftp_idle_status_authoritative = False
            self.__record_command_breadcrumb(
                command=command, message="command_dispatched",
                details={"command": "STOP", "mode": StopRoute.TRANSFER.value}, file=file,
            )
        except (LftpError, LftpJobStatusParserError, RcloneTransferError) as error:
            fail(command, "Transfer backend error: {}".format(str(error)), 500, file)
            return
        if outcome is StopDispatch.PENDING:
            self.__validate_worker.control_process.clear(file_id)
        else:
            self.__finish_stop_success(file_id, command.callbacks, (command, file))


    def __admit_delete_worker(
            self, command: Command, file: ModelFile, deferred_commands: list[Command],
            fail: Callable[[Command, str, int, ModelFile], None],
    ) -> bool:
        if self.__defer_delete_worker(command, deferred_commands, physical_file_id=file.file_id):
            return False
        if command.auto_purge is not None:
            return True
        if not self.__cancel_folder_resume_for(file):
            fail(command, "Folder restart intent could not be revoked", 503, file)
            return False
        # Reject later commands using authority from before this Delete.
        self.__advance_transfer_lifecycle(file.file_id)
        return True

    def __clear_cancelled_delete_stop(self, owner: CommandProcess) -> None:
        with self.__persist.state_transaction():
            with self.__command_state_lock():
                epoch = owner.provisional_stop_epoch
                if epoch is not None and self.__transfer_lifecycle_epochs.get(owner.file_id) == epoch:
                    self.__persist.stopped_file_names.discard(owner.file_id)

    def __launch_delete_worker(
            self, command: Command, file: ModelFile, mode: str,
            target: LocalDeleteProof | Callable[[], DeleteRemoteProcess], post_callback: Callable[[], None],
    ) -> None:
        local = command.action is Controller.Command.Action.DELETE_LOCAL
        stop_epoch = None
        if local and command.auto_purge is None and file.file_id not in self.__persist.stopped_file_names:
            stop_epoch = self.__transfer_lifecycle_epochs.get(file.file_id)
        owner = self.__command_processes.launch(
            command, file, target, post_callback, self.__mp_logger, self.__command_state_lock(),
            provisional_stop_epoch=stop_epoch,
        )
        if owner is None:
            return
        if not local or command.auto_purge is None:
            if local:
                self.__persist.stopped_file_names.add(file.file_id)
            self.__validate_worker.control_process.clear(file.file_id)
        details: dict[str, object] = {"command": command.action.name, "mode": mode, "await_completion": local}
        details.update(owner.result_fields())
        self.__record_command_breadcrumb(command=command, message="command_dispatched", details=details, file=file)

    def __process_delete_local(
            self, command: Command, file: ModelFile, deferred_commands: list[Command],
            fail: Callable[[Command, str, int, ModelFile], None],
    ) -> None:
        file_id = file.file_id
        auto_purge = command.auto_purge
        if auto_purge is not None:
            pair = self.__get_path_pair(file.path_pair_id)
            remote_covered = (
                self.__last_remote_reconciliation_healthy if file.path_pair_id is None
                else file.path_pair_id in self.__reconciled_remote_path_pair_ids
            )
            if (not self.__auto_purge_eligible(file) or file.local_modified_timestamp != auto_purge.modified_at
                    or self.__path_pair_refresh_requested
                    or command.lifecycle_token != self.remote_delete_lifecycle_token(file)
                    or (file.path_pair_id is not None and (pair is None or not getattr(pair, "enabled", True)))):
                fail(command, "Auto-purge no longer has current local and remote authority", 409, file)
                return
            if not remote_covered:
                self.__pending_auto_purge_file_ids.add(file_id)
                fail(command, "Auto-purge is waiting for remote reconciliation", 409, file)
                return
        active_ids = {
            ModelFile.build_file_id(name, pair) for name, pair, _ in self.__active_downloading_file_names
        }
        active_ids.update(
            status.file_id for status in (self.__last_lftp_statuses or ())
            if getattr(status, "state", None) in (LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING)
        )
        deferred = self.__deferred_queue_intents
        transfer_busy = (file_id in self.__pending_queues or file_id in deferred
                         or self.__has_queued_queue_command(file_id) or file_id in active_ids)
        if auto_purge is not None and not transfer_busy:
            owned_paths = startup_recovery_paths(
                active_ids | self.__pending_queues.keys() | deferred.keys(), file.path_pair_id,
            )
            transfer_busy = (self.__has_pending_completion_transaction(file_id)
                             or file_id in self.__pending_extract_file_ids or file_id in self.__pending_validation_file_ids
                             or any(self.__pending_completion_overlaps_scope(path, file.full_path) for path in owned_paths))
        if transfer_busy:
            fail(command, "Transfer is still pending or active; Delete Local was rejected", 409, file)
            return
        if not self.__has_pending_completion_transaction(file_id) and file.state not in (
                ModelFile.State.DEFAULT, ModelFile.State.DOWNLOADED,
                ModelFile.State.EXTRACTED, ModelFile.State.MOVE_FAILED,
        ):
            fail(command, "Local file '{}' cannot be deleted in state {}".format(command.filename, file.state),
                 409, file)
            return
        if self._has_active_command_for_file(file_id, command.action):
            self.__defer_delete_command(command, deferred_commands)
            return

        # A selected collision claim can own Stage under its private name.
        # Settle it before observing the exact public paths for deletion.
        try:
            if (self._has_active_collision_comparison(file.full_path, file.path_pair_id)
                    and (auto_purge is not None or not self.__cancel_and_settle_collision_claim_for_refresh())):
                cancellation = getattr(self, "_Controller__collision_settlement", None)
                comparison = getattr(self, "_Controller__collision_compare_future", None)
                if cancellation is not None and (comparison is None or comparison.done()) and \
                        cancellation.attempt is not None and not cancellation.attempt.done():
                    self.__defer_delete_command(command, deferred_commands)
                    return
                fail(command, "Local file is still being compared; Delete Local was rejected", 409, file)
                return
        except (LftpError, OSError) as error:
            fail(command, str(error), 409, file)
            return

        try:
            scope = self.__local_delete_scope(file)
            lifecycle = getattr(self, "_Controller__transfer_lifecycle_epochs", {}).get(file_id, 0)
            preparation = command.local_delete_preparation
            if preparation is not None:
                if (preparation.file_id, preparation.scope, preparation.lifecycle) != (file_id, scope, lifecycle):
                    fail(command, "Delete Local target could not be verified", 409, file)
                    return
                plan = preparation.future.result()
            elif scope.move_failed and not scope.modeled_local:
                # Metadata-only repair requires immediate physical absence
                # alongside the existing current scan/status authority.
                plan = scope.prepare()
            else:
                if self.__defer_delete_worker(command, deferred_commands, preparing=True):
                    return
                plan = self.__command_processes.prepare_local_delete(
                    command, file_id, scope, lifecycle, self.__command_state_lock(),
                )
                if plan is None:
                    return
        except CancelledError:
            CommandProcess.notify_unstarted(tuple(command.callbacks))
            return
        except (LftpError, OSError) as error:
            fail(command, str(error), 409, file)
            return

        if plan.mode is LocalDeleteMode.MISSING:
            fail(command, "File '{}' does not exist locally".format(command.filename), 404, file)
            return
        if plan.requires_absence_proof:
            blocker = self.__absent_move_failure_repair_blocker(file)
            if blocker is not None:
                fail(command, blocker, 409, file)
                return
        if plan.mode is LocalDeleteMode.METADATA_REPAIR:
            if not self.__cancel_folder_resume_for(file):
                fail(command, "Folder restart intent could not be revoked", 503, file)
                return
            self.__persist.stopped_file_names.add(file_id)
            self.__validate_worker.control_process.clear(file_id)
            self.__complete_delete_local_lifecycle(file_id, file.path_pair_id, file.name)
            with self.__command_state_lock():
                self.__command_processes.admissions.release(command)
            CommandReply().notify(command)
            self.__record_command_breadcrumb(
                command=command, message="command_finished",
                details={"command": "DELETE_LOCAL", "mode": plan.mode.value, "lifecycle_phase": "dispatch",
                         "completion": "completed", "invalidated_ancestor_count": 0},
                file=file,
            )
            return

        if not self.__admit_delete_worker(command, file, deferred_commands, fail):
            return
        self.__launch_delete_worker(
            command, file, plan.mode.value, LocalDeleteProof(scope, plan),
            auto_purge.rescan if auto_purge is not None else lambda path_pair_id=file.path_pair_id: (
                force_scan_with_caller(self.__local_scan_process, caller="delete_local")
                if path_pair_id is None
                else force_scan_with_caller(self.__local_scan_process, path_pair_id, caller="delete_local")
            ),
        )

    def __process_delete_remote(
            self, command: Command, file: ModelFile, deferred_commands: list[Command],
            fail: Callable[[Command, str, int, ModelFile], None],
    ) -> None:
        with self.__command_state_lock():
            origin, token = command.origin, command.lifecycle_token
        if origin == "auto_queue" and (
                token != self.remote_delete_lifecycle_token(file)
                or not self.is_remote_delete_eligible(file)
        ):
            with self.__command_state_lock():
                refused = command.origin == "auto_queue"
                if refused:
                    self.__command_processes.admissions.release(command)
            if refused:
                fail(command, "Auto-queue remote delete no longer has current lifecycle authority", 409, file)
                return
        if file.state not in (
                ModelFile.State.DEFAULT, ModelFile.State.DOWNLOADED, ModelFile.State.EXTRACTED, ModelFile.State.DELETED,
        ):
            fail(command, "Remote file '{}' cannot be deleted in state {}".format(command.filename, file.state),
                 409, file)
            return
        if file.remote_size is None:
            fail(command, "File '{}' does not exist remotely".format(command.filename), 404, file)
            return
        if not self.__admit_delete_worker(command, file, deferred_commands, fail):
            return

        config = self.__context.config
        target = partial(
            DeleteRemoteProcess,
            remote_address=Controller.__runtime_str_or_default(config.lftp.remote_address, ""),
            remote_username=Controller.__runtime_str_or_default(config.lftp.remote_username, ""),
            remote_password=self.__ssh_password,
            remote_port=Controller.__runtime_int_or_default(config.lftp.remote_port, 22),
            remote_path=pair.remote_path if (pair := self.__get_path_pair(file.path_pair_id)) else self.__legacy_remote_path,
            file_name=self.__canonical_relative_transfer_path(file),
        )
        self.__launch_delete_worker(command, file, "delete_remote_process", target, self.__remote_scan_process.force_scan)


    def __process_commands(self):
        """Fence every dequeued command until this drain has finished."""
        drain_file_ids: set[str] = set()
        work_lock_attempt_ns = self.__command_monotonic_ns()
        # The relocation barrier sees either a parked owner or the completed
        # drain, including its reservation cleanup.
        with self.__work_state_lock:
            work_lock_acquired_ns = self.__command_monotonic_ns()
            try:
                self.__settle_collision_preparation()
                self.__harvest_collision_settlement()
                updater = getattr(self, "_Controller__updater", None)
                if isinstance(updater, ModelUpdater):
                    for command, result in updater.startup_stage_reads.advance_folders(self.wake_process):
                        command.saved_folder_result = result
                        self.__command_queue.put(command)
                self.__process_commands_impl(drain_file_ids, work_lock_attempt_ns, work_lock_acquired_ns)
            finally:
                parked = self.__auxiliary_starts.file_ids()
                parked.update(getattr(self, "_Controller__pending_folder_queue_writes", ()))
                with self.__command_state_lock():
                    admissions = self.__command_processes.admissions
                    parked.update(proof.file_id for command, proof in admissions.parked_proofs()
                                  if command.auto_purge is None)
                    admissions.release_dispatches()
                self.__pending_command_dispatch_file_ids.difference_update(drain_file_ids - parked)

    @staticmethod
    def __auxiliary_unavailable(command: Command) -> str:
        return f"{command.action.name.capitalize()} worker unavailable"

    def __trace_extract_command(self, message: str, file: ModelFile, traced: bool = False, **details: object) -> None:
        self.__temp_diag(
            message, file_id=file.file_id, file_name=file.name, state=getattr(file.state, "name", file.state), **details,
        )
        if traced:
            self.__trace_target_archive_event(message, {"file": self.__summarize_target_archive_file(file), **details})

    def __dispatch_auxiliary_command(
            self, command: Command, file: ModelFile, fail: Callable[[Command, str, int, ModelFile | None], None],
    ) -> bool:
        extracting = command.action == Controller.Command.Action.EXTRACT
        if extracting:
            self.__trace_extract_command(
                "extract_command_evaluating", file, local_size=file.local_size, remote_size=file.remote_size,
            )
            traced = self.__target_archive_trace_selector_matches_file(file.file_id, file.name)
            states = (ModelFile.State.DEFAULT, ModelFile.State.DOWNLOADED, ModelFile.State.EXTRACTED)
        else:
            traced = False
            states = (ModelFile.State.DOWNLOADED, ModelFile.State.EXTRACTED,
                      ModelFile.State.VALIDATED, ModelFile.State.CORRUPT)

        error = None
        if file.state not in states:
            requested = "extracted" if extracting else "validated"
            error = (f"File '{command.filename}' in state {file.state} cannot be {requested}", 409, "state_not_allowed")
        elif file.local_size is None:
            error = (f"File '{command.filename}' does not exist locally", 404, "missing_local_file")
        elif not extracting and file.remote_size is None:
            error = (f"File '{command.filename}' does not exist remotely", 404, "missing_remote_file")
        if error is not None:
            message, status, reason = error
            if extracting:
                self.__trace_extract_command("extract_command_blocked", file, traced, reason=reason)
            fail(command, message, status, file)
            return False

        if extracting:
            self.__trace_extract_command("extract_command_queued", file, traced)
            try:
                request = self.__build_extract_request(file)
            except Exception:
                self.logger.warning("Extract worker dispatch failed for %s", file.file_id, exc_info=True)
                fail(command, self.__auxiliary_unavailable(command), 500, file)
                return False
            if request is None:
                fail(command, f"Path pair '{file.path_pair_id}' is unavailable for extraction", 404, file)
                return False
            worker = self.__extract_worker
            outcome = worker.dispatch(
                file.file_id, self.__pending_extract_file_ids, lambda process: process.extract(request, flow_id=command.flow_id),
            )
        else:
            worker = self.__validate_worker
            outcome = worker.dispatch(
                file.file_id, self.__pending_validation_file_ids, lambda process: process.validate(file),
            )

        if isinstance(outcome, AuxiliaryStartReceipt):
            self.__auxiliary_starts.park(
                command, file, time.monotonic() + self.__AUXILIARY_START_TIMEOUT_IN_SECS, outcome, worker.started,
            )
            return False
        if outcome is not AuxiliaryDispatchStatus.DISPATCHED:
            fail(command, self.__auxiliary_unavailable(command), outcome.value, file)
            return False
        if extracting:
            self.__trace_extract_command("extract_command_dispatched", file)
        self.__record_command_breadcrumb(
            command=command, message="command_dispatched",
            details={"command": command.action.name, "mode": f"{command.action.name.lower()}_process_queue"}, file=file,
        )
        return True

    def __take_auxiliary_starts(
            self, drain_file_ids: set[str], fail: Callable[[Command, str, int, ModelFile | None], None],
    ) -> dict[Command, str]:
        resumed: dict[Controller.Command, str] = {}
        for command, file_id in self.__auxiliary_starts.take_ready(time.monotonic(), drain_file_ids):
            if file_id is None:
                fail(command, self.__auxiliary_unavailable(command), 503, None)
            else:
                resumed[command] = file_id
        return resumed

    def __auxiliary_start_conflicts(
            self, command: Command, file: ModelFile, drain_file_ids: set[str],
            fail: Callable[[Command, str, int, ModelFile | None], None],
    ) -> bool:
        if command.action in (Controller.Command.Action.EXTRACT, Controller.Command.Action.VALIDATE):
            return False
        if command.action != Controller.Command.Action.STOP:
            return self.__auxiliary_starts.blocks(file)
        for pending in self.__auxiliary_starts.cancel_scope(file, drain_file_ids):
            fail(pending, self.__auxiliary_unavailable(pending), 503, None)
        return False

    def __join_deferred_queue_waiter(self, intent: DeferredQueueIntent, command: Command) -> DeferredQueueWaiter:
        decision = intent.waiter_decision(owns_intent=command is intent.command)
        if decision is DeferredQueueWaiter.ATTACH:
            intent.command.callbacks.extend(command.callbacks)
        elif decision is DeferredQueueWaiter.ALREADY_REJECTED:
            self.__notify_queue_failure_callbacks(command, "preflight was already rejected")
        return decision

    def __queue_stop_state(
            self, command: Command, file: ModelFile, deferred_queue_intent: DeferredQueueIntent | None,
            fail: Callable[[Command, str, int, ModelFile | None], None], *, final: bool = False,
    ) -> bool | None:
        try:
            return self.__is_explicitly_stopped(file.full_path, file.path_pair_id)
        except Exception:
            self.logger.warning(
                "Queue final stop-state lookup failed; rejecting admission safely" if final else
                "Queue stop-state lookup failed; rejecting admission safely",
                exc_info=True,
            )
        # A terminal intent owns restoration of any exact collision claim.
        if deferred_queue_intent is None:
            deferred_queue_intent = DeferredQueueIntent(command, file.file_id, file.path_pair_id)
            self.__deferred_queue_intents[file.file_id] = deferred_queue_intent
        elif self.__join_deferred_queue_waiter(deferred_queue_intent, command) is DeferredQueueWaiter.ALREADY_REJECTED:
            return None
        if not self.__fail_deferred_queue_intent(deferred_queue_intent, "stop_state_unknown"):
            fail(deferred_queue_intent.command, "Queue stop state is unavailable; Queue was rejected", 409, file)
        return None

    def __trace_queue_admission(
            self, file: ModelFile, origin: str, outcome: str, reason: str, *,
            dispatch_attempted: bool = False, **details: object,
    ) -> None:
        self.__record_queue_readiness_trace(file.file_id, "queue_final_decision", readiness_fields(
            "final_decision", origin=origin, outcome=outcome, reason=reason,
            dispatch_attempted=dispatch_attempted, **details,
        ))

    def __trace_queue_without_transport(
            self, file: ModelFile, result: str, acknowledgement: str, *, reason: str | None = None,
    ) -> None:
        _record_fractional_queue_trace(self, file.file_id, "queue_dispatch", lambda: dispatch_fields(
            "idempotent_noop" if result == "accepted" else "not_dispatched", "not_applicable",
            acknowledgement, result, reason=reason,
        ))

    def __record_queue_submission(
            self, file_id: str, sequence: int | None, submission: QueueSubmission, *,
            exclusions: bool, stopped_marked: bool,
    ) -> None:
        _record_fractional_queue_trace(
            self, file_id, "queue_dispatch", lambda: queue_submission_fields(submission, exclusions),
            flow_id=_fractional_queue_flow_id(self, file_id, sequence),
        )
        if submission in (QueueSubmission.ASYNC_SUBMITTED, QueueSubmission.EXECUTOR_UNAVAILABLE):
            sent = submission is QueueSubmission.ASYNC_SUBMITTED
            self.__record_transfer_stop_breadcrumb(
                file_id, source="queue", marker_before=stopped_marked, marker_after=stopped_marked,
                backend_outcome="pending" if sent else "rejected", marker_observed=stopped_marked,
                operation_sequence=sequence, rejection_reason="none" if sent else "executor_unavailable",
                message="transfer_stop_queue_backend_outcome",
            )

    def __prepare_folder_queue_launch(self, launch: _QueueLaunch) -> bool:
        """Bind one restart source and return whether the launch waits for a durable write."""
        file, dispatch = launch.file, launch.dispatch
        if launch.command.origin != "manual" or not file.is_dir or \
                getattr(self, "_Controller__persist_controller_state", None) is None:
            return False
        guard = dispatch.queue_guard
        guarded = isinstance(guard, StagingQueueGuard)
        try:
            source = self.__model_builder.get_remote_source_root(file.file_id)
            if source is None or (guarded and source is not guard.remote_root):
                return False
            identity = self.__folder_resume_identity(file, source)
        except (OSError, ValueError, TypeError):
            return False
        if identity is None:
            return False
        target = getattr(self, "_Controller__persist_controller_path", None)
        if guarded or self.__persist.folder_resume_intents.get(file.file_id) == identity or (
                target is None and self.__write_folder_resume_intent(file.file_id, identity)
        ):
            dispatch.folder_resume_intent = identity
            if not guarded:
                return False
        if target is None:
            return False
        paths = self.__folder_queue_paths(file.path_pair_id)
        if paths is None:
            return False
        restart = _FolderQueueSource(
            file.file_id, file.path_pair_id, source, identity[0], paths, self.__folder_queue_endpoint(),
        )
        if guarded:
            # The accepted native result owns the eventual write; Stage guard
            # checks are already bound and need no copy to carry persistence.
            dispatch.folder_restart_source = restart
            return False
        if not self.__schedule_folder_write(launch, target, FolderIntentWrite(file.file_id, identity)):
            return False
        dispatch.folder_queue_authority = _FolderQueueAuthority(
            restart, partition_transfer_exclusions(launch.exclude_patterns),
            launch.asynchronous and file.path_pair_id is not None and not launch.stopped_marked,
        )
        # A persistence reservation is a scoped fence, not a transfer receipt.
        self.__pending_queues.retire(file.file_id, dispatch)
        return True

    def __schedule_folder_write(
            self, launch: _FolderWriteCommand, target: str, edit: FolderIntentWrite, *,
            custody: Callable[[], bool] | None = None,
    ) -> bool:
        if edit.file_id in self.__pending_folder_queue_writes:
            return False
        if self.__folder_queue_writer is None:
            self.__folder_queue_writer = ThreadPoolExecutor(max_workers=4, thread_name_prefix="seedsync-folder-persist")
        try:
            future = self.__folder_queue_writer.submit(self.__write_folder_record, target, edit, custody)
        except RuntimeError:
            self.logger.warning("Could not schedule folder restart intent", exc_info=True)
            return False
        self.__pending_folder_queue_writes[edit.file_id] = _PendingFolderIntentWrite(launch, future)
        self.__pending_command_dispatch_file_ids.add(edit.file_id)
        future.add_done_callback(lambda _: self.wake_process())
        return True

    def __write_folder_record(
            self, target: str, edit: FolderIntentWrite, custody: Callable[[], bool] | None,
    ) -> tuple[FolderIntentWrite | None, bool]:
        if custody is not None and not custody():
            return None, False
        receipt = self.__persist.write_folder_intent(target, edit)
        return receipt, custody is None or custody()

    def __park_native_folder_retirement(self, attempt: NativeChildAttempt[_NativeChildAuthority]) -> bool:
        file_id = attempt.scope.file_id
        prior = self.__persist.folder_resume_intents.get(file_id)
        target = self.__persist_controller_path
        if prior is None or target is None:
            return False
        launch = _NativeFolderRetirement(
            attempt, prior, self.__path_pair_refresh_generation, self.__folder_queue_endpoint(),
        )
        receipt = attempt.placement.verified_receipt
        if self.__schedule_folder_write(launch, target, FolderIntentWrite(file_id, None), custody=receipt.is_current):
            return True
        # Completion previously remained valid when clearing the restart
        # record failed. Keep its saved identity and avoid an inline retry.
        attempt.resume_retirement_handled = True
        return False

    def __park_stop_restore(
            self, folder: tuple[str, tuple[str, str]], operation: _LftpOperation, completion: LftpCompletion,
    ) -> bool:
        folder_id, identity = folder
        target = self.__persist_controller_path
        assert target is not None and operation.file_id is not None and operation.stop is not None
        edit = FolderIntentWrite(folder_id, identity, (operation.file_id, operation.stop.admission.marker_before))
        with self.__work_state_lock:
            return self.__schedule_folder_write(_StopRestore(operation, completion), target, edit)

    def __accepted_guarded_stage_has_custody(self, launch: _AcceptedGuardedFolderQueue) -> bool:
        _, final, staging = launch.source.paths
        return staging is not None and self.__queue_staging_plan_has_custody(
            staging, final, launch.file.name, launch.leaves,
        )

    def __wait_for_overlapping_folder_queue(self, command: Command, file: ModelFile) -> bool:
        folder_id = ModelFile.build_file_id(file.full_path.split("/", 1)[0], file.path_pair_id)
        owner = self.__pending_folder_queue_writes.get(folder_id)
        if owner is None:
            return False
        if isinstance(owner.launch, _NativeFolderRetirement) and command.action is not Controller.Command.Action.STOP:
            return False
        if command is not getattr(owner.launch, "command", None):
            owner.waiters.append(command)
        return True

    def __folder_queue_paths(self, pair_id: str | None) -> tuple[str, str, str | None] | None:
        pair = self.__get_path_pair(pair_id)
        if pair_id is not None and pair is None:
            return None
        return (pair.remote_path, pair.local_path, self.__get_staging_path(pair_id)) if pair is not None else (
            self.__legacy_remote_path, self.__legacy_local_path, self.__get_staging_path(),
        )

    def __folder_queue_endpoint(self) -> tuple[object, ...]:
        cfg = self.__context.config.lftp
        return cfg.protocol, cfg.remote_address, cfg.remote_port, cfg.remote_username, cfg.use_temp_file

    def __folder_queue_source_current(self, expected: _FolderQueueSource) -> ModelFile | None:
        source = self.__model_builder.get_remote_source_root(expected.file_id)
        if (source is None or self.__folder_queue_paths(expected.path_pair_id) != expected.paths
                or self.__folder_queue_endpoint() != expected.endpoint):
            return None
        if source is not expected.source:
            accepted = self.__progressive_remote_scan_state.accepted_root_source(expected.path_pair_id, source.name)
            digest = accepted[1] if accepted is not None and accepted[0] is source else None
            if digest is None:
                digest = stream_root_fingerprint(source)
            if digest != expected.source_digest:
                return None
        try:
            file = self.__model.get_file(expected.file_id)
        except ModelError:
            return None
        return file if file.is_dir and file.remote_has_transferable_content else None

    def __folder_queue_plan_current(self, authority: _FolderQueueAuthority) -> bool:
        file = self.__folder_queue_source_current(authority.source)
        if file is None:
            return False
        proof = self.__current_local_root_scan_proof(file)
        exclusions = self.__transfer_exclude_patterns(file.file_id, True, path_pair_id=file.path_pair_id,
                                                     local_root_proof=proof)
        if partition_transfer_exclusions(exclusions) != authority.exclusions:
            return False
        return not authority.check_staging or self.__queue_staging_plan(file) == ()

    def __native_folder_queue_authority(self, authority: _FolderQueueAuthority) -> _QueueStagingAuthority:
        lock = self.__work_state_lock
        if not lock.acquire(timeout=HOLD_LIMIT_NS / 1_000_000_000):
            return _QueueStagingAuthority.WORK_LOCK_BUSY
        try:
            return (_QueueStagingAuthority.CURRENT if not self.__lftp_owner.closing and
                    self.__folder_queue_plan_current(authority)
                    else _QueueStagingAuthority.CHANGED)
        finally:
            lock.release()

    def __folder_write_current(self, launch: _FolderWriteCommand, custody: bool) -> bool:
        if isinstance(launch, _NativeFolderRetirement):
            file_id = launch.attempt.scope.file_id
            return (custody and not self.__path_pair_refresh_requested
                    and self.__path_pair_refresh_generation == launch.refresh_generation
                    and self.__folder_queue_endpoint() == launch.endpoint
                    and self.__native_children.find(file_id) is launch.attempt
                    and self.__persist.folder_resume_intents.get(file_id) == launch.identity)
        if isinstance(launch, _StopRestore):
            operation = launch.operation
            assert operation.stop is not None
            folder = operation.stop.admission.folder_resume
            return folder is not None and folder[0] not in self.__persist.folder_resume_intents and \
                (operation.file_id in self.__persist.stopped_file_names) == operation.stop.admission.marker_before and \
                self.__lftp_operation_is_current(operation)
        if isinstance(launch, _FolderStop):
            return self.__folder_resume_for(launch.file) == launch.folder_resume and \
                (launch.file.file_id in self.__persist.stopped_file_names) == launch.marker_before and \
                (launch.route is not StopRoute.DEFERRED_QUEUE or
                 self.__deferred_queue_intents.get(launch.file.file_id) is launch.deferred)
        if isinstance(launch, _AcceptedGuardedFolderQueue):
            file = self.__folder_queue_source_current(launch.source)
            return custody and file is not None and file.state != ModelFile.State.DOWNLOADED
        authority = launch.dispatch.folder_queue_authority
        assert authority is not None
        return self.__folder_queue_plan_current(authority)

    def __save_folder_queue_correction(self) -> Future[None]:
        assert self.__folder_queue_writer is not None and self.__persist_controller_path is not None
        future = self.__folder_queue_writer.submit(self.__persist.to_file, self.__persist_controller_path)
        future.add_done_callback(lambda _: self.wake_process())
        return future

    def __discard_joined_folder_queue_write(self, dispatch: PendingQueueDispatch) -> None:
        receipt = dispatch.folder_queue_receipt
        intents = self.__persist.folder_resume_intents
        if receipt is None or intents.get(receipt.file_id) != receipt.identity:
            return
        previous = dispatch.folder_resume_before_write
        if previous is None:
            intents.pop(receipt.file_id, None)
        else:
            intents[receipt.file_id] = previous
        self.__save_folder_queue_correction().add_done_callback(self.__report_folder_queue_cleanup)

    def __report_folder_queue_cleanup(self, future: Future[None]) -> bool:
        try:
            future.result()
            return True
        except (CancelledError, OSError, ValueError, TypeError):
            self.logger.warning("Could not revoke superseded folder restart intent", exc_info=True)
            return False

    def __resolve_folder_write(
            self, file_id: str, owner: _PendingFolderIntentWrite, *, closing: bool = False,
    ) -> _FolderWriteResult | None:
        """Settle the ordered edit before routing its result to a command."""
        if not (owner.cleanup or owner.future).done():
            return None
        launch = owner.launch
        if owner.cleanup is not None:
            removed = self.__report_folder_queue_cleanup(owner.cleanup)
            return _FolderWriteResult.SUPERSEDED if removed and not owner.retire_previous else _FolderWriteResult.FAILED
        if owner.future.cancelled():
            return _FolderWriteResult.FAILED
        try:
            receipt, custody = owner.future.result()
        except (OSError, ValueError, TypeError):
            self.logger.warning("Could not save folder restart intent", exc_info=True)
            receipt, custody = None, True

        invalid_restore = owner.retire_previous and isinstance(launch, _StopRestore)
        if self.__folder_write_current(launch, custody) and not invalid_restore:
            if receipt is not None:
                if isinstance(launch, (_QueueLaunch, _AcceptedGuardedFolderQueue)):
                    dispatch = launch.dispatch
                    dispatch.folder_resume_before_write = self.__persist.folder_resume_intents.get(receipt.file_id)
                    dispatch.folder_resume_intent = receipt.identity
                    dispatch.folder_queue_receipt = receipt
                self.__persist.join_folder_intent(receipt)
                return _FolderWriteResult.JOINED
            if not owner.retire_previous or not isinstance(launch, _FolderStop):
                return _FolderWriteResult.UNWRITTEN
            # Completion or a rejected predecessor invalidated the old record
            # while Stop owned its removal. Repair it even though Stop failed.
            if closing:
                self.__write_folder_resume_intent(file_id, None)
                return _FolderWriteResult.FAILED
            self.__persist.folder_resume_intents.pop(file_id, None)
            self.__retire_startup_folder_presentation(file_id)
        elif receipt is not None:
            self.__persist.discard_folder_intent(receipt)
            if closing:
                try:
                    self.__persist_controller_state()
                except (OSError, ValueError, TypeError):
                    self.logger.warning("Could not revoke superseded folder restart intent", exc_info=True)
                return _FolderWriteResult.SUPERSEDED
        else:
            return _FolderWriteResult.SUPERSEDED
        owner.cleanup = self.__save_folder_queue_correction()
        return None

    def __resume_folder_queue_launches(
            self, drain_file_ids: set[str], stopped_queue_ids: set[str],
            fail: Callable[[Command, str, int, ModelFile | None], None],
    ) -> None:
        pending = getattr(self, "_Controller__pending_folder_queue_writes", None)
        if not pending:
            return
        waiters = []
        for file_id, owner in tuple(pending.items()):
            result = self.__resolve_folder_write(file_id, owner)
            if result is None:
                continue
            launch = owner.launch
            failure = result.failure(launch)
            drain_file_ids.add(file_id)
            del pending[file_id]
            if isinstance(launch, _NativeFolderRetirement):
                launch.attempt.resume_retirement_handled = failure is None
                if result is _FolderWriteResult.JOINED:
                    self.__retire_startup_folder_presentation(file_id)
                elif failure is not None:
                    self.__reply_to_native_directory(launch.attempt, CommandReply(*failure))
            elif isinstance(launch, _StopRestore):
                operation = launch.operation
                self.__settle_stop_callbacks(operation, False, *launch.completion.stop_failure(operation.future.cancelled()))
            elif isinstance(launch, _FolderStop):
                if result is not _FolderWriteResult.JOINED:
                    fail(launch.command, *(failure or _FOLDER_WRITE_FAILED), launch.file)
                else:
                    self.__retire_startup_folder_presentation(file_id)
                    joined = replace(launch, durable=True, folder_resume=None if owner.retire_previous else launch.folder_resume)
                    self.__finish_stop_launch(joined, self.__pending_queues, stopped_queue_ids, fail)
            elif isinstance(launch, _AcceptedGuardedFolderQueue):
                self.__reply_to_accepted_guarded_queue(launch.command, launch.file)
            elif failure is not None:
                self.__retire_deferred_queue_intent(file_id, "folder_queue_superseded")
                fail(launch.command, *failure, launch.file)
            else:
                launch.dispatch.accepted_at_monotonic = time.monotonic()
                self.__pending_queues.admit(file_id, launch.dispatch)
                self.__finish_queue_launch(launch, stopped_queue_ids, fail)
            waiters.extend(owner.waiters)
        if waiters:
            with self.__command_queue.not_empty:
                self.__command_queue.queue.extendleft(reversed(waiters))
                self.__command_queue.not_empty.notify_all()

    def __close_folder_queue_writes(self) -> None:
        writer = getattr(self, "_Controller__folder_queue_writer", None)
        if writer is None:
            return
        # A queued admission can be cancelled. A correction belongs to an
        # already replaced state file and must finish even during shutdown.
        with self.__work_state_lock:
            for owner in self.__pending_folder_queue_writes.values():
                owner.future.cancel()
            writer.shutdown(wait=False)
        writer.shutdown(wait=True)
        with self.__work_state_lock:
            owners = tuple(self.__pending_folder_queue_writes.items())
            self.__pending_command_dispatch_file_ids.difference_update(self.__pending_folder_queue_writes)
            self.__pending_folder_queue_writes.clear()
        for file_id, owner in owners:
            result = self.__resolve_folder_write(file_id, owner, closing=True)
            assert result is not None
            commands = owner.waiters
            if isinstance(owner.launch, _StopRestore):
                self.__settle_stop_callbacks(owner.launch.operation, False, "Stop outcome unavailable during shutdown", 503)
            elif isinstance(owner.launch, _AcceptedGuardedFolderQueue):
                self.__reply_to_accepted_guarded_queue(owner.launch.command, owner.launch.file)
            elif not isinstance(owner.launch, _NativeFolderRetirement):
                commands = [owner.launch.command, *commands]
            for command in commands:
                CommandReply("Command outcome unavailable during shutdown", 503).notify(
                    command, self.__record_queue_callback_trace,
                )

    def __reject_queue_launch(
            self, command: Command, file: ModelFile, submission: QueueSubmission, backend_error: str | None,
            fail: Callable[[Command, str, int, ModelFile | None], None], *, launch: _QueueLaunch | None = None,
    ) -> None:
        if submission is QueueSubmission.EXECUTOR_UNAVAILABLE:
            assert launch is not None
            self.__rollback_queue_dispatch(file.file_id, launch.dispatch,
                                           revoke_resume=not isinstance(launch.dispatch.queue_guard, StagingQueueGuard),
                                           restore_start=False)
            self.__retire_deferred_queue_intent(file.file_id, "backend_shutting_down")
        else:
            self.__retire_deferred_queue_intent(file.file_id, "backend_error")
            if launch is not None:
                self.__rollback_queue_dispatch(file.file_id, launch.dispatch,
                                               revoke_resume=submission is QueueSubmission.INLINE_REJECTED)
        self.__record_queue_submission(file.file_id, launch.dispatch.operation_sequence if launch else None, submission,
                                       exclusions=bool(launch and launch.exclude_patterns),
                                       stopped_marked=bool(launch and launch.stopped_marked))
        message, status = submission.failure_response(backend_error)
        fail(command, message, status, file)

    def __finish_queue_launch(
            self, launch: _QueueLaunch, stopped_queue_ids: set[str],
            fail: Callable[[Command, str, int, ModelFile | None], None],
    ) -> None:
        command, file, dispatch, transport = launch.command, launch.file, launch.dispatch, launch.transport
        sequence = dispatch.operation_sequence
        exclusions = bool(launch.exclude_patterns)
        origin = "auto_queue" if command.origin == "auto_queue" else "manual"
        self.__record_queue_readiness_trace(file.file_id, "queue_dispatch_boundary", {
            "schema": "queue_readiness.v1",
            "phase": "dispatch_boundary",
            "origin": origin,
            "dispatch_attempted": True,
            "dispatch_mode": "async" if launch.asynchronous else "sync",
            "operation_sequence_present": type(sequence) is int,
            "explicit_stop": launch.stopped_marked,
            "collision_observation": transport.collision.state,
            "collision_unresolved": transport.collision.unresolved,
            "collision_terminalizable": transport.collision.terminalizable,
            "exclusions_present": exclusions,
        })
        if (resume := transport.folder_resume_progress) is not None:
            dispatch.startup_folder_recovery = True
            glob_exclusions, exact_exclusions = partition_transfer_exclusions(launch.exclude_patterns)
            if not glob_exclusions:
                excluded = {entry.relative_path for entry in exact_exclusions}
                stage_bytes = sum(size for path, size in resume.stage.bytes_by_path if path not in excluded)
                final = launch.startup_final
                final_bytes = final.byte_count if final is not None and excluded == set(final.paths) else 0
                dispatch.startup_folder_progress = FolderResumeProgress(
                    resume.request.source.source, resume.request.saved_identity[0], stage_bytes,
                    self.__model_builder.get_local_source_root(file.file_id), final_bytes,
                )
        submission, error_text = invoke_queue(launch.invoke, asynchronous=launch.asynchronous)
        if not submission.submitted:
            self.__reject_queue_launch(command, file, submission, error_text, fail, launch=launch)
            return
        self.__record_queue_submission(file.file_id, sequence, submission, exclusions=exclusions,
                                       stopped_marked=launch.stopped_marked)
        if dispatch.queue_guard is not None:
            self.__retire_deferred_queue_intent(file.file_id, "queue_dispatched")
            return
        stopped_queue_ids.discard(file.file_id)
        if transport.folder_resume_progress is not None:
            self.__startup_recovery_owners[file.file_id] = (file.full_path, file.path_pair_id)
            if not launch.asynchronous and (progress := dispatch.startup_folder_progress) is not None:
                self.__model_builder.set_startup_folder_progress(
                    file.file_id, progress.source, progress.fingerprint, progress.stage_bytes,
                )
        self.__publish_accepted_queue(file, command, sequence, launch.stopped_marked, launch.new_lifecycle)
        self.__retire_deferred_queue_intent(file.file_id, "queue_dispatched")
        self.__trace_queue_admission(file, origin, "dispatched", "preflight_clear", dispatch_attempted=True)
        self.__record_command_breadcrumb(
            command=command, message="command_dispatched", file=file,
            details={"command": "QUEUE", "mode": "lftp_queue", "stopped_marked": launch.stopped_marked},
        )
        self.__reply_to_direct_queue(command, file)

    def __reply_to_direct_queue(self, command: Command, file: ModelFile) -> None:
        self.__validate_worker.control_process.clear(file.file_id)
        CommandReply().publish_dispatch(
            command, file, self.__record_command_breadcrumb, self.__record_queue_callback_trace,
        )

    def __settle_idempotent_queue(
            self, command: Command, file: ModelFile, deferred_queue_intent: DeferredQueueIntent | None,
            *, stopped_marked: bool, already_active: bool, already_dispatched: bool, trace_origin: str,
            fail: Callable[[Command, str, int, ModelFile | None], None],
    ) -> None:
        if deferred_queue_intent is None and (
                getattr(self, "_Controller__collision_compare_claim", None) is not None or
                getattr(self, "_Controller__collision_compare_future", None) is not None
        ):
            candidate_intent = DeferredQueueIntent(
                command,
                file.file_id,
                file.path_pair_id,
                stop_marker_at_defer=stopped_marked,
            )
            claim_match = self.__deferred_collision_claim_match(candidate_intent)
            if claim_match is not False:
                # Preserve an exact or ambiguous owner claim as a
                # terminal intent; only a known different owner
                # may pass through this idempotent no-op branch.
                self.__deferred_queue_intents[file.file_id] = candidate_intent
        retired = self.__retire_deferred_queue_intent(file.file_id, "idempotent_queue")
        if not retired:
            # An idempotent Queue must not clear Stop or report
            # success while its exact collision claim remains
            # private.  The retained terminal intent owns any
            # later settlement retry; this boundary owns the
            # single immediate failure notification.
            self.__trace_queue_admission(
                file, trace_origin, "rejected", "idempotent_claim_settlement_pending",
            )
            fail(
                command,
                "Queue collision cleanup is still pending; Queue was rejected",
                409,
                file,
            )
            return
        self.__clear_accepted_queue_stop(file, stopped_marked)
        self.__trace_queue_without_transport(file, "accepted", "already_active" if already_active else "pending")
        self.__record_command_breadcrumb(
            command=command,
            message="command_dispatched",
            details={
                "command": "QUEUE",
                "mode": "idempotent_noop",
                "already_active": already_active,
                "already_dispatched": already_dispatched,
                "stopped_marked": stopped_marked,
            },
            file=file,
        )
        self.__reply_to_direct_queue(command, file)

    def __queue_scan_defer_details(self, file: ModelFile, local_root_proven: bool) -> dict[str, object]:
        """Return bounded, identity-free scan readiness evidence."""
        local_reconciled = file.path_pair_id in getattr(
            self, "_Controller__reconciled_local_path_pair_ids", set(),
        )
        remote_reconciled = file.path_pair_id in getattr(
            self, "_Controller__reconciled_remote_path_pair_ids", set(),
        )
        unknown_local_overlay: Optional[bool] = False
        unknown_snapshotter = getattr(
            getattr(self, "_Controller__model_builder", None),
            "unknown_local_path_pair_ids_snapshot", None,
        )
        if callable(unknown_snapshotter):
            try:
                unknown_snapshot = unknown_snapshotter()
                if isinstance(unknown_snapshot, (set, frozenset, list, tuple)):
                    unknown_local_overlay = file.path_pair_id in unknown_snapshot
                else:
                    unknown_local_overlay = None
            except Exception:
                unknown_local_overlay = None
        authority_snapshot = getattr(
            self, "_Controller__scan_authority_snapshot", {},
        )
        if not isinstance(authority_snapshot, dict):
            authority_snapshot = {}

        def bounded_version(value: object) -> Optional[int]:
            return value if type(value) is int and 0 <= value <= 2_147_483_647 else None

        model_version = bounded_version(authority_snapshot.get("model_version"))
        if model_version is None:
            model_version = bounded_version(
                getattr(getattr(self, "_Controller__model", None), "version", None),
            )
        return {
            "schema": "queue_readiness.v2",
            "phase": "final_decision",
            "decision_boundary": "scan_authority",
            "origin": "manual",
            "outcome": "deferred",
            "decision": "defer",
            "reason": "initial_scan_authority_pending",
            "dispatch_attempted": False,
            "local_reconciled": local_reconciled,
            "remote_reconciled": remote_reconciled,
            "local_root_scan_proof_current": local_root_proven,
            "unknown_local_overlay": unknown_local_overlay,
            "path_pair_scope_configured": file.path_pair_id in getattr(
                self, "_Controller__path_pairs_by_id", {},
            ),
            "publication_id": bounded_version(
                authority_snapshot.get("publication_id"),
            ),
            "model_version": model_version,
        }

    def __defer_queue_initial_scan(
            self, command: Command, file: ModelFile, deferred_queue_intent: DeferredQueueIntent | None,
            *, stopped_marked: bool, local_root_proven: bool,
    ) -> None:
        # Keep ownership of the callbacks while the targeted two-sided scan
        # establishes a trustworthy local and remote model boundary.
        # Capture the authority boundary before invalidating the
        # standing reconciliation sets for the targeted scan.
        self.__record_queue_readiness_trace(
            file.file_id,
            "queue_final_decision",
            lambda: self.__queue_scan_defer_details(file, local_root_proven),
        )
        if deferred_queue_intent is None:
            deferred_queue_intent = DeferredQueueIntent(
                command,
                file.file_id,
                file.path_pair_id,
                phase="initial_rescan",
                stop_marker_at_defer=stopped_marked,
            )
            self.__deferred_queue_intents[file.file_id] = deferred_queue_intent
        if not deferred_queue_intent.rescan_requested and not self.__queue_scoped_rescan(
                deferred_queue_intent, phase="initial_rescan",
        ):
            self.__fail_deferred_queue_intent(deferred_queue_intent, "scoped_rescan_request_failed")
            return
        self.__trace_queue_without_transport(file, "deferred", "pending", reason="initial_scan_authority_pending")

    def __defer_staging_queue_scan(self, command: Command, file: ModelFile, wait: _StagingQueueScanWait) -> None:
        intent = DeferredQueueIntent(command, file.file_id, file.path_pair_id, staging_scan_wait=wait)
        intent.accept_scan_request("initial_rescan", self._initial_rescan_timeout_seconds(),
                                   hard_at=command.queue_deadline_monotonic)
        self.__deferred_queue_intents[file.file_id] = intent
        self.__trace_queue_without_transport(file, "deferred", "pending", reason="staging_local_scan_pending")

    def __saved_folder_request(self, file: ModelFile, blocked: set[str]) -> SavedFolderRequest | None:
        saved = self.__persist.folder_resume_intents.get(file.file_id)
        source = self.__model_builder.get_remote_source_root(file.file_id)
        if (saved is None or not eligible_saved_folder(file.full_path, source, blocked)
                or getattr(self, "_Controller__path_pair_refresh_requested", False)
                or self.__has_pending_completion_transaction(file.file_id)):
            return None
        candidate = self.__saved_folder_source(file, source)
        if candidate is None:
            return None
        scans = self.__updater.saved_folder_scan_authority(file.path_pair_id)
        accepted = self.__progressive_remote_scan_state.accepted_root_source(file.path_pair_id, file.name)
        digest = accepted[1] if accepted is not None and accepted[0] is source else None
        return SavedFolderRequest(candidate, file.path_pair_id, saved, scans, self.__path_pair_refresh_generation,
                                  getattr(self, "_Controller__transfer_lifecycle_epochs", {}).get(file.file_id, 0),
                                  digest)

    def __native_saved_folder_authority(
            self, file: ModelFile, dispatch: PendingQueueDispatch, proof: SavedFolderProof,
    ) -> _QueueStagingAuthority:
        if not proof.stage_is_current():
            return _QueueStagingAuthority.CHANGED
        lock = self.__work_state_lock
        if not lock.acquire(timeout=HOLD_LIMIT_NS / 1_000_000_000):
            return _QueueStagingAuthority.WORK_LOCK_BUSY
        try:
            file_id, name, pair = file.file_id, file.full_path, file.path_pair_id
            if (self.__lftp_owner.closing or not self.__pending_queues.owns(file_id, dispatch)
                    or not self.__queue_staging_scope_clear(name, pair, file_id, (), own_dispatch=True)):
                return _QueueStagingAuthority.CHANGED
            overlaps = ScopedOwnerOverlap(pair, (name,), include_unscoped=True)
            with self.__move_attempt_lock:
                moving = any(map(overlaps, self.__move_attempt_reservations)) or \
                    any(map(overlaps, self.__deferred_move_file_ids))
            if moving:
                return _QueueStagingAuthority.CHANGED
            stopped = startup_recovery_paths(self.__persist.stopped_file_names, pair)
            current = self.__saved_folder_request(file, stopped)
            if current is not None:
                if proof.request.matches(current):
                    progress = dispatch.startup_folder_progress
                    if (progress is not None and progress.stage_bytes + progress.final_bytes > 0
                            and not dispatch.startup_folder_source_changed
                            and (pair is not None or self.__model_builder.get_local_source_root(file_id) is progress.local)):
                        dispatch.startup_folder_verified_progress = VerifiedSavedFolderProgress(
                            current, progress.local, progress.stage_bytes, progress.final_bytes,
                        )
                        self.wake_process()
                    return _QueueStagingAuthority.CURRENT
                if current.scans is None and proof.request.matches_binding(current):
                    return _QueueStagingAuthority.SCAN_PENDING
            return _QueueStagingAuthority.CHANGED
        finally:
            lock.release()

    def __admit_queue_command(
            self, command: Command, file: ModelFile, joined_handoff: tuple[DeferredQueueIntent, bool] | None,
            pending_queue_dispatches: QueueDispatchRegistry, stopped_queue_lifecycle_ids: set[str],
            fail: Callable[[Command, str, int, ModelFile | None], None],
    ) -> _QueueTransportAdmission | None:
        """Resolve pre-transport Queue ownership or consume the command in this turn."""
        if joined_handoff is not None:
            joined_intent, allow_local_root_proof = joined_handoff
            # A scanner can admit newer scoped work while this
            # command waits in the drain. Keep the original intent
            # and deadline until its selected root still proves ready.
            if self.__queue_scoped_rescan_handoff(
                    joined_intent, file, allow_recoverable_local_root_proof=allow_local_root_proof,
            ) is None:
                return None
            self.__deferred_queue_intents.pop(file.file_id, None)
        folder_resume_progress = None
        if command.origin == "startup_recovery":
            stopped_paths = startup_recovery_paths(
                self.__persist.stopped_file_names, file.path_pair_id,
            )
            busy_paths = self.__startup_recovery_owned_paths(file.path_pair_id, file.file_id)
            request = self.__saved_folder_request(file, busy_paths | stopped_paths)
            read = command.saved_folder_result
            if request is not None and request.scans is None and (
                    read is None or read.request.matches_binding(request)
            ):
                # Another root can replace the Local scan while this Queue waits.
                self.__retry_startup_recovery_scope(file.path_pair_id)
                return None
            try:
                if request is not None and request.scans is not None:
                    if not self.__uses_async_lftp_owner():
                        folder_resume_progress = request.read()
                    elif read is None:
                        self.__updater.startup_stage_reads.request_folder(command, request)
                        self.wake_process()
                        return None
                    elif read.request.matches(request):
                        if isinstance(read.proof, OSError):
                            raise read.proof
                        if read.proof is not None:
                            folder_resume_progress = replace(read.proof, request=request)
            except OSError:
                self.__retry_startup_recovery_scope(file.path_pair_id)
                return None
            if (folder_resume_progress is None or self.__model_builder.has_complete_local_coverage(file.file_id)
                    or self.__model_builder.has_unresolved_staging_collision(file.file_id)):
                self.__retire_startup_folder_presentation(file.file_id)
                self.logger.info("Saved folder resume is waiting for verified source and staging")
                return None

        startup_recovery_owns_request = file.file_id in self.__startup_recovery_owners
        if any(
                pair_id == file.path_pair_id and recovered_id != file.file_id
                and self.__pending_completion_overlaps_scope(name, file.full_path)
                for recovered_id, (name, pair_id) in self.__startup_recovery_owners.items()
        ):
            fail(command, "Transfer is still pending or active; Queue was rejected", 409, file)
            return None

        # A Delete Local process owns the physical target until it
        # settles.  Do not turn a retained completion publication
        # into a new LFTP lifecycle while that delete can still
        # succeed or fail for this exact canonical file identity.
        with self.__command_state_lock():
            admissions = self.__command_processes.admissions
            action = Controller.Command.Action.DELETE_LOCAL
            admissions.cancel_auto_purge(file.file_id, action)
            deleting = admissions.pending(file.file_id, action)
        if deleting:
            fail(
                command,
                "Local deletion is still pending; Queue was rejected",
                409,
                file,
            )
            return None

        pending_completion_recovery = self.__has_pending_completion_transaction(file.file_id)
        already_active = not pending_completion_recovery and file.state in (
            ModelFile.State.QUEUED,
            ModelFile.State.DOWNLOADING,
        )
        deferred_queue_intent = self.__deferred_queue_intents.get(file.file_id)
        stopped_marked = self.__queue_stop_state(command, file, deferred_queue_intent, fail)
        if stopped_marked is None:
            return None
        stop_boundary = file.file_id in stopped_queue_lifecycle_ids or stopped_marked
        if stop_boundary:
            pending_queue_dispatches.detach(file.file_id)
        trace_origin = "auto_queue" if command.origin == "auto_queue" else "manual"
        if deferred_queue_intent is not None and self.__join_deferred_queue_waiter(
                deferred_queue_intent, command,
        ) is not DeferredQueueWaiter.OWNER:
            # A duplicate Queue waiter inherits the one bounded
            # preflight intent; it must never start a second compare,
            # rescan, or LFTP admission.
            if trace_origin != "auto_queue" and deferred_queue_intent.staging_scan_wait is None:
                deferred_queue_intent.command.origin = command.origin
            self.__trace_queue_admission(file, trace_origin, "deferred", "duplicate_waiter_coalesced")
            return None
        pending_dispatch = pending_queue_dispatches.get(file.file_id)
        pending_timeout = max(
            1, getattr(self, "_Controller__lftp_status_cache_max_age_seconds", 3)
        )
        retry_after_ambiguity = not startup_recovery_owns_request and pending_dispatch is not None and (
            time.monotonic() - pending_dispatch.accepted_at_monotonic >= pending_timeout
        )
        already_dispatched = (startup_recovery_owns_request and not stop_boundary) or (
            pending_dispatch is not None and not retry_after_ambiguity
        )
        staging_owner = deferred_queue_intent if deferred_queue_intent is not None and \
            deferred_queue_intent.staging_scan_wait is not None else None
        # A waiting staging Queue uses this early authority check. Ordinary
        # Queue reads collision authority later, in preflight.
        collision = observe_queue_collision(file.file_id, self.__model_builder) \
            if staging_owner is not None else QueueCollisionObservation()
        is_dir = file.is_dir
        remote_available = file.remote_size is not None
        remote_transferable = file.remote_has_transferable_content
        local_root_scan_proof_current = self.__has_current_local_root_scan_proof(file)
        directory_ready = trace_origin == "auto_queue" or local_root_scan_proof_current
        if is_dir and not directory_ready:
            directory_ready = self.is_path_pair_reconciled(file.path_pair_id)
            if command.origin == "manual" and not directory_ready:
                local_root_scan_proof_current = self.__queue_missing_root_token(file, probe=True) is not None
                directory_ready = local_root_scan_proof_current
        self.__record_queue_readiness_trace(file.file_id, "queue_model_boundary", {
            "schema": "queue_readiness.v1",
            "phase": "model_boundary",
            "origin": trace_origin,
            "is_dir": is_dir,
            "explicit_stop": stopped_marked,
            "stop_boundary": stop_boundary,
            "already_active": already_active,
            "already_dispatched": already_dispatched,
            "retry_after_ambiguity": retry_after_ambiguity,
            "collision_observation": collision.state,
            "collision_unresolved": collision.unresolved,
            "collision_terminalizable": collision.terminalizable,
            "local_root_scan_proof_current": local_root_scan_proof_current,
            "remote_available": remote_available,
            "transferable_remote_content": remote_transferable,
        })
        route = plan_queue(
            already_active=already_active,
            already_dispatched=already_dispatched,
            stop_boundary=stop_boundary,
            retry_after_ambiguity=retry_after_ambiguity,
            remote_available=remote_available, remote_transferable=remote_transferable,
            is_dir=is_dir, root_directory=is_dir and file.full_path == file.name, directory_ready=directory_ready,
        )
        if staging_owner is not None and (route is not QueueRoute.COLLISION_PREFLIGHT or stop_boundary or
                                          collision.state != "absent" or
                                          self._has_active_collision_comparison(file.full_path, file.path_pair_id)):
            self.__fail_deferred_queue_intent(staging_owner, "staging_ownership_changed")
            return None
        if route is QueueRoute.ALREADY_ACCEPTED:
            self.__settle_idempotent_queue(
                command, file, deferred_queue_intent, stopped_marked=stopped_marked,
                already_active=already_active, already_dispatched=already_dispatched,
                trace_origin=trace_origin, fail=fail,
            )
            return None
        if route in (QueueRoute.REMOTE_MISSING, QueueRoute.REMOTE_EMPTY):
            if route is QueueRoute.REMOTE_MISSING:
                reason, trace_reason = "remote_unavailable", "remote_unavailable"
                message, status = "File '{}' does not exist remotely", 404
            else:
                reason, trace_reason = "remote_content_unavailable", "remote_has_no_transferable_content"
                message, status = "File '{}' has no transferable remote content", 409
            self.__retire_deferred_queue_intent(file.file_id, reason)
            self.__trace_queue_without_transport(file, "rejected", "not_applicable", reason=trace_reason)
            fail(command, message.format(command.filename), status, file)
            return None
        if route is QueueRoute.NEEDS_SCAN:
            self.__defer_queue_initial_scan(
                command, file, deferred_queue_intent, stopped_marked=stopped_marked,
                local_root_proven=local_root_scan_proof_current,
            )
            return None
        if route is QueueRoute.NESTED_DIRECTORY:
            self.__retire_deferred_queue_intent(file.file_id, "directory_root_invalid")
            fail(
                command,
                "Queue supports directory roots only; queue the containing directory",
                409,
                file,
            )
            return None
        preflight_outcome, preflight_reason, deferred_queue_intent, observed_collision = self.__queue_collision_preflight(
            file, command, None if staging_owner is not None else deferred_queue_intent,
            collision=collision,
        )
        collision = observed_collision or collision
        if preflight_outcome == "deferred":
            assert deferred_queue_intent is not None
            self.__deferred_queue_intents[file.file_id] = deferred_queue_intent
            self.__trace_queue_admission(
                file, trace_origin, "deferred", preflight_reason,
                collision_observation=collision.state,
                collision_unresolved=collision.unresolved if collision.state != "unknown" else None,
                collision_terminalizable=collision.terminalizable if collision.state != "unknown" else None,
            )
            return None
        if preflight_outcome == "reject":
            intent_map = self.__deferred_queue_intents
            intent_was_present = file.file_id in intent_map
            intent_phase = deferred_queue_intent.phase if deferred_queue_intent is not None and \
                deferred_queue_intent.phase in ("initial_rescan", "rescan", "collision") else "none"
            intent_attempts = deferred_queue_intent.scoped_rescan_attempts \
                if deferred_queue_intent is not None and \
                type(deferred_queue_intent.scoped_rescan_attempts) is int and \
                0 <= deferred_queue_intent.scoped_rescan_attempts <= 1_000_000 else None
            collision_claim_present = (
                self._Controller__collision_compare_claim is not None
                if hasattr(self, "_Controller__collision_compare_claim") else None
            )
            collision_future_present = (
                self._Controller__collision_compare_future is not None
                if hasattr(self, "_Controller__collision_compare_future") else None
            )
            intent_settlement_succeeded = self.__retire_deferred_queue_intent(
                file.file_id, preflight_reason,
            )
            intent_retired = intent_was_present and intent_settlement_succeeded
            self.__trace_queue_admission(
                file, trace_origin, "rejected", preflight_reason,
                intent_was_present=intent_was_present, intent_retired=intent_retired,
                intent_settlement_succeeded=intent_settlement_succeeded,
                intent_phase=intent_phase, intent_scoped_rescan_attempts=intent_attempts,
                collision_claim_present=collision_claim_present, collision_future_present=collision_future_present,
                collision_observation=collision.state,
                collision_unresolved=collision.unresolved if collision.state != "unknown" else None,
                collision_terminalizable=collision.terminalizable if collision.state != "unknown" else None,
            )
            fail(command, "Queue preflight is not safe", 409, file)
            return None
        return _QueueTransportAdmission(
            folder_resume_progress=folder_resume_progress,
            pending_completion=pending_completion_recovery,
            stop_boundary=stop_boundary,
            local_root_proven=local_root_scan_proof_current,
            collision=collision,
            deferred_intent=staging_owner or deferred_queue_intent,
        )

    def __process_commands_impl(
            self, drain_file_ids: set[str], work_lock_attempt_ns: Optional[int] = None,
            work_lock_acquired_ns: Optional[int] = None,
    ):
        def _notify_failure(_command: Controller.Command,
                            _msg: str,
                            _error_code: int = 400,
                            _file: Optional[ModelFile] = None,
                            *, retry_move_reason: Optional[str] = None,
                            retry_move_authority: Optional[dict[str, object]] = None):
            retired = _command.retry_collision_result
            if isinstance(retired, RetiredRetryCollision):
                _command.retry_collision_result = None
                self._release_move_attempt(retired.authority.target.file_id, retired.authority)
            if self.__is_delete_command_action(_command.action):
                with self.__command_state_lock():
                    self.__command_processes.admissions.release(_command)
            if _command.retry_move_copy is not None:
                self.__retry_moves.finish(_command)
            if _command.origin == "startup_recovery":
                self.__retire_startup_folder_presentation(_command.filename)
            if retry_move_reason is None:
                self.logger.warning("Command failed. {}".format(_msg))
            elif retry_move_authority is not None:
                self.logger.warning("Command failed. %s [retry_move_admission=%s retry_move_authority=%s]",
                                    _msg, retry_move_reason,
                                    json.dumps(retry_move_authority, sort_keys=True, separators=(",", ":")))
            else:
                self.logger.warning("Command failed. %s [retry_move_admission=%s]", _msg, retry_move_reason)
            if _command.action == Controller.Command.Action.QUEUE:
                queue_file_id = _file.file_id if _file is not None else _command.filename
                deferred_intent = self.__deferred_queue_intents.get(queue_file_id)
                if deferred_intent is not None and deferred_intent.command is _command and \
                        (_file is not None or deferred_intent.staging_scan_wait is not None):
                    # The outer command boundary owns this failure when
                    # exact claim settlement is still pending.  Mark it so a
                    # later restoration turn cannot notify the same waiter.
                    deferred_intent.reserve_failure_delivery()
                    if deferred_intent.staging_scan_wait is not None:
                        self.__retire_deferred_queue_intent(queue_file_id, "staging_wait_rejected", expected=deferred_intent)
            joined_handoff = joined_queue_commands.get(_command)
            if joined_handoff is not None:
                intent, _ = joined_handoff
                intents = self.__deferred_queue_intents
                if intents.get(intent.file_id) is intent:
                    intents.pop(intent.file_id)
            CommandReply(_msg, _error_code).publish_dispatch(
                _command, _file, self.__record_command_breadcrumb, self.__record_queue_callback_trace,
                retry_move_reason=retry_move_reason,
            )

        deferred_commands: list[Controller.Command] = []
        # Queue commands are drained before the next model refresh. Retain
        # accepted identities until their authoritative lifecycle is observed
        # (or bounded reconciliation expires an unobserved acknowledgement).
        self.__reconcile_queue_dispatch_pending()
        joined_queue_commands = self.__prepare_deferred_queue_retries()
        self.__requeue_ready_delete_proofs(drain_file_ids)
        pending_queue_dispatches = self.__pending_queues
        stopped_queue_lifecycle_ids: set[str] = set()
        finish_old_writes = self.__has_pending_folder_write_admission() and (
            getattr(self, "_Controller__path_pair_refresh_requested", False) or
            getattr(self, "_Controller__lftp_reconfigure_requested", False)
        )
        self.__resume_folder_queue_launches(drain_file_ids, stopped_queue_lifecycle_ids, _notify_failure)
        # Commands already queued keep precedence over proof and copy settlement.
        retry_moves = self.__retry_moves
        for continuation in retry_moves.continuations(
                self.__manual_retry_moves(), self.__retry_move_census_current, self._take_root_copy_ready_signal,
                status_pending=self.__lftp_owner.status_future is not None,
        ):
            self.__command_queue.put(continuation)
        resumed_starts: dict[Controller.Command, str] = {}
        resumed_commands = None
        while True:
            if resumed_commands is None and not self.__command_queue.empty():
                command = self.__command_queue.get()
            else:
                # Resolve Stops already in the ingress queue before a newly
                # ready receipt can authorize a dispatch.
                if resumed_commands is None:
                    resumed_starts = self.__take_auxiliary_starts(drain_file_ids, _notify_failure)
                    resumed_commands = iter(resumed_starts)
                command = next(resumed_commands, None)
                if command is None:
                    break
            checked_overlap = bool(self.__pending_folder_queue_writes)
            target_generation = self.__model.structure_generation
            file = self.__find_command_model_file(command.filename) if checked_overlap else None
            if file is not None and self.__wait_for_overlapping_folder_queue(command, file):
                continue
            if self.__is_delete_command_action(command.action):
                with self.__command_state_lock():
                    if not self.__command_processes.admissions.claim(command):
                        continue
            if command.action == Controller.Command.Action.RETRY_MOVE and \
                    not retry_moves.dequeued(command, self.__retry_move_census_current):
                continue
            joined_handoff = joined_queue_commands.get(command)
            if joined_handoff is not None:
                joined_intent, allow_local_root_proof = joined_handoff
                if self.__deferred_queue_intents.get(joined_intent.file_id) is not joined_intent or \
                        joined_intent.stop_requested:
                    continue
            pending_exact = pending_queue_dispatches.get(command.filename)
            if command.action == Controller.Command.Action.QUEUE and pending_exact is not None and \
                    (guarded := pending_exact.queue_guard) is not None:
                _notify_failure(command, f"This {guarded.target} Queue is already awaiting transfer admission", 409)
                continue
            if command.action == Controller.Command.Action.QUEUE:
                try:
                    self.record_queue_ingress_phase(getattr(command, "queue_ingress_token", None), "dequeued")
                except BaseException:
                    pass
            self.__invalidate_child_resumes_for_command(command)
            timing = self.__command_timing_context(command)
            if timing is not None:
                try:
                    timing["work_lock_attempt_ns"] = work_lock_attempt_ns
                    timing["work_lock_acquired_ns"] = work_lock_acquired_ns
                    timing["queue_get_ns"] = self.__command_monotonic_ns()
                except Exception:
                    pass
            self.logger.info("Received command {} for file {}".format(str(command.action), command.filename))
            if not checked_overlap or target_generation != self.__model.structure_generation:
                target_generation = self.__model.structure_generation
                file = self.__find_command_model_file(command.filename)
            if (file is not None and self.__is_delete_command_action(command.action)
                    and command.delete_identity != file.file_id):
                with self.__command_state_lock():
                    bound = self.__command_processes.admissions.bind_file(command, file.file_id)
                if not bound:
                    _notify_failure(command, "Controller is busy", 503, file)
                    continue
            self.__command_timing_stamp(timing, "model_resolved_ns")
            if file is not None and command.origin != "startup_recovery" and command.action in (
                    Controller.Command.Action.QUEUE, Controller.Command.Action.STOP,
                    Controller.Command.Action.DELETE_LOCAL, Controller.Command.Action.DELETE_REMOTE,
            ):
                self.__invalidate_child_resumes_for(file)
            self.__record_command_breadcrumb(
                command=command,
                message="command_dequeued",
                details=command_dequeued_details(command, file, self.__safe_command_queue_size()),
                file=file,
            )
            if file is None:
                _notify_failure(command, "File '{}' not found".format(command.filename), 404)
                continue
            if self.__path_pair_runtime_error is not None:
                _notify_failure(command, self.__path_pair_runtime_error, 503, file)
                continue
            if (finish_old_writes and command.action == Controller.Command.Action.QUEUE
                    and command.origin == "manual" and file.is_dir):
                # Let the requested configuration advance once the already
                # reserved writes finish. Later Queue actions use that mapping.
                deferred_commands.append(command)
                continue
            retry_copy = command.retry_move_copy
            own_native = retry_copy.native_placement if retry_copy is not None and \
                self.__move_attempt_reservations.get(file.file_id) is retry_copy else None
            if command.action in (Controller.Command.Action.QUEUE, Controller.Command.Action.RETRY_MOVE,
                                  Controller.Command.Action.DELETE_LOCAL, Controller.Command.Action.DELETE_REMOTE,
                                  Controller.Command.Action.EXTRACT, Controller.Command.Action.VALIDATE) and \
                    (self.__native_child_io_blocks_file(file, own_native) or
                     any(scope.overlaps_path(file.file_id) for scope in self.__copy_marker_commit_scopes()) or
                     any(move is not retry_copy and move.retirement_admitted and
                         self.__retry_root_overlaps(move.authority, file.file_id) for move in self.__manual_retry_moves())):
                _notify_failure(command, "A child move is awaiting durable settlement", 409, file)
                continue
            if not self.__begin_command_dispatch(file.file_id, file.path_pair_id, drain_file_ids):
                _notify_failure(command, "Path pair relocation is in progress", 409, file)
                continue
            preparation = getattr(self, "_Controller__collision_preparation", None)
            cancellation = getattr(self, "_Controller__collision_settlement", None)
            if preparation is not None:
                collision_owner = preparation.intent.file_id
            elif cancellation is not None:
                collision_owner = cancellation.claim.file_id
            else:
                collision_owner = None
            if (preparation is not None or cancellation is not None) and command.action in (
                    Controller.Command.Action.STOP, Controller.Command.Action.DELETE_LOCAL,
                    Controller.Command.Action.DELETE_REMOTE, Controller.Command.Action.EXTRACT,
                    Controller.Command.Action.VALIDATE,
            ) and (command.action != Controller.Command.Action.STOP or collision_owner != file.file_id) and \
                    (command.action != Controller.Command.Action.DELETE_LOCAL or preparation is not None) and \
                    self._has_active_collision_comparison(file.full_path, file.path_pair_id):
                _notify_failure(command, "Collision custody is still pending", 409, file)
                continue
            resumed = resumed_starts.get(command)
            if resumed is not None and file.file_id != resumed:
                _notify_failure(command, "Controller is busy", 503, file)
                continue
            if self.__auxiliary_start_conflicts(command, file, drain_file_ids, _notify_failure):
                _notify_failure(command, "Controller is busy", 503, file)
                continue
            if command.action != Controller.Command.Action.RETRY_MOVE:
                self.__supersede_retry_root_proofs(file.file_id)
            if command.action == Controller.Command.Action.STOP and preparation is not None and \
                    isinstance(preparation.intent, _RetryFirstClaim) and preparation.intent.file_id == file.file_id:
                preparation.cancelled.set()
            self.__temp_diag(
                "command_received",
                file_id=file.file_id,
                file_name=file.name,
                command=getattr(command.action, "name", str(command.action)),
                state=getattr(file.state, "name", file.state),
                local_size=file.local_size,
                remote_size=file.remote_size,
                is_dir=file.is_dir,
            )

            if command.action == Controller.Command.Action.QUEUE:
                # The current row can change while this command is evaluated.
                # Keep the canonical dispatch reservation bound to that row.
                if target_generation != self.__model.structure_generation:
                    current = self.__find_command_model_file(command.filename)
                    if current is None or current.file_id != file.file_id:
                        _notify_failure(command, "File '{}' not found".format(command.filename), 404)
                        continue
                    file = current
                transport = self.__admit_queue_command(
                    command, file, joined_handoff, pending_queue_dispatches, stopped_queue_lifecycle_ids,
                    _notify_failure,
                )
                if transport is None:
                    continue
                asynchronous = self.__uses_async_lftp_owner()
                path_pair = self.__get_path_pair(file.path_pair_id)
                local_base_dir_path = self.__get_staging_path(file.path_pair_id if path_pair else None)
                try:
                    relative_path = self.__canonical_relative_transfer_path(file)
                except LftpError as error:
                    self.__reject_queue_launch(command, file, QueueSubmission.error_for(asynchronous),
                                               str(error), _notify_failure)
                    continue

                # Recheck Stop immediately before exclusion and LFTP admission.
                stopped_marked = self.__queue_stop_state(
                    command, file, transport.deferred_intent, _notify_failure, final=True,
                )
                if stopped_marked is None:
                    continue
                self.__log_stop_resume_trace(
                    "queue_after_stop" if stopped_marked else "queue_fresh",
                    file.file_id,
                    file.name,
                    file.path_pair_id,
                    file.is_dir,
                    getattr(file.state, "name", file.state),
                    path_pair.remote_path if path_pair else None,
                    local_base_dir_path,
                    stopped_marked
                )
                queue_kwargs: dict[str, object] = {}
                # Allocate the operation identity before exclusion
                # serialization so its causal evidence joins the
                # eventual manual Queue dispatch/future/status flow.
                operation_sequence = self.__pending_queues.next_sequence(file.file_id)
                queue_trace_flow_id = _fractional_queue_flow_id(
                    self, file.file_id, operation_sequence,
                )
                completion_trace_correlation: Optional[str] = None
                try:
                    completion_trace_correlation = "completion:{}".format(
                        opaque_trace_correlation(file.file_id)
                    )
                except Exception:
                    # Diagnostic transport must never alter Queue
                    # admission or dispatch for an unusual identity.
                    self.logger.debug(
                        "Ignoring Queue completion correlation failure",
                        exc_info=True,
                    )
                # Keep the existing operation flow available to the
                # caller boundary even when a failed/cancelled Queue
                # dispatch removes its pending registry entry before
                # callbacks are delivered.
                command.queue_trace_flow_id = queue_trace_flow_id
                command.completion_trace_correlation = completion_trace_correlation
                correlations = (("queue_trace_flow_id", queue_trace_flow_id),
                                ("completion_trace_correlation", completion_trace_correlation))
                for callback in command.callbacks:
                    for field_name, correlation in correlations:
                        try:
                            setattr(callback, field_name, correlation)
                        except Exception:
                            # Fixed-slot callbacks may decline either optional correlation.
                            pass
                local_root_proof = self.__current_local_root_scan_proof(file) if transport.local_root_proven else None
                startup_final = self.__model_builder.get_trusted_final_leaf_inventory(file.file_id) \
                    if transport.folder_resume_progress is not None else None
                exclude_patterns = self.__transfer_exclude_patterns(
                    file.file_id,
                    file.is_dir,
                    queue_trace_flow_id,
                    path_pair_id=file.path_pair_id,
                    local_root_proof=local_root_proof,
                    startup_final=startup_final,
                )
                is_new_transfer_lifecycle = transport.folder_resume_progress is None and (
                    transport.pending_completion or transport.stop_boundary or file.state not in (
                        ModelFile.State.QUEUED, ModelFile.State.DOWNLOADING,
                    )
                )
                staging_guard = None
                prior_wait = transport.deferred_intent.staging_scan_wait \
                    if transport.deferred_intent is not None else None
                staging_eligible = file.is_dir and command.origin == "manual" and not stopped_marked and \
                    path_pair is not None and isinstance(self.__lftp, Lftp) and asynchronous
                if prior_wait is not None and not staging_eligible:
                    _notify_failure(command, "Current staging custody is unavailable; Queue was rejected", 409, file)
                    continue
                if staging_eligible:
                    assert path_pair is not None
                    staging_plan = self.__queue_staging_plan(
                        file, wait_for_local_scan=transport.deferred_intent is None or prior_wait is not None,
                    )
                    if isinstance(staging_plan, _StagingQueueScanWait):
                        if prior_wait is None:
                            self.__defer_staging_queue_scan(command, file, staging_plan)
                            continue
                        if staging_plan.leaves == prior_wait.leaves and staging_plan.source is prior_wait.source:
                            continue  # The same bounded intent already owns the callback.
                        staging_plan = None
                    if staging_plan is None or (prior_wait is not None and staging_plan != prior_wait.leaves):
                        self.__retire_deferred_queue_intent(file.file_id, "staging_plan_unavailable")
                        _notify_failure(command, "Current staging custody is unavailable; Queue was rejected", 409, file)
                        continue
                    if staging_plan:
                        staging_guard = StagingQueueGuard(
                            command, file, stopped_marked, is_new_transfer_lifecycle,
                            staging_plan, self.__model_builder.get_remote_source_root(file.file_id),
                            self.__path_pair_refresh_generation, command.queue_deadline_monotonic,
                            path_pair.local_path,
                        )
                        configured = parse_exclude_patterns(exclude_patterns) if isinstance(exclude_patterns, str) \
                            else exclude_patterns
                        exclude_patterns = [*configured, *(ExactPathExclusion(leaf.relative_path)
                                                           for leaf in staging_plan)]
                if exclude_patterns:
                    queue_kwargs["exclude_patterns"] = exclude_patterns
                source_identity = self.__model_builder.get_remote_resume_source_identity(
                    file.full_path, file.path_pair_id,
                )
                if not isinstance(source_identity, tuple) or len(source_identity) != 2 or \
                        type(source_identity[0]) is not int or type(source_identity[1]) is not int:
                    source_identity = None
                permission = self.__file_resume_permission(file.file_id, file.is_dir, source_identity)
                allow_resume = permission is FileResumePermission.SOURCE_BOUND
                if asynchronous and not file.is_dir:
                    queue_kwargs.update(file_resume_queue_options(source_identity, permission))
                if asynchronous and queue_trace_flow_id is not None and \
                        self.__lftp_queue_flow_trace_is_enabled():
                    queue_kwargs["trace_flow_id"] = queue_trace_flow_id
                queue_diagnostic_recorder = self.__incoming_recovery_flow_recorder(
                    file.file_id, operation_sequence,
                ) if asynchronous else None
                if queue_diagnostic_recorder is not None:
                    queue_kwargs["diagnostic_recorder"] = queue_diagnostic_recorder
                download_start_before = self._download_starts.snapshot(file.file_id)
                dispatch = PendingQueueDispatch(
                    time.monotonic(), file.full_path, file.path_pair_id, file.is_dir, operation_sequence,
                    source_identity if not allow_resume else None, download_start_before=download_start_before,
                )
                if asynchronous and file.is_dir and file.full_path == file.name and \
                        file.path_pair_id is not None and isinstance(self.__lftp, Lftp):
                    folder_source = staging_guard.remote_root if staging_guard is not None else \
                        self.__model_builder.get_remote_source_root(file.file_id)
                    if isinstance(folder_source, SystemFile):
                        accepted = self.__progressive_remote_scan_state.accepted_root_source(
                            file.path_pair_id, file.name,
                        )
                        dispatch.final_folder = PendingFinalFolderQueue(
                            folder_source, accepted[1] if accepted is not None and accepted[0] is folder_source else None,
                            self.__path_pair_refresh_generation,
                        )
                if (not file.is_dir and getattr(command, "origin", "manual") == "manual" and
                        isinstance(file.full_path, str) and "/" in file.full_path and
                        source_identity is not None):
                    try:
                        child_root = file.full_path.split("/", 1)[0]
                        if self.__is_explicitly_stopped(child_root, file.path_pair_id):
                            child_root_id = ModelFile.build_file_id(child_root, file.path_pair_id)
                            dispatch.child_resume_parent = child_root
                            dispatch.child_resume_parent_epoch = getattr(
                                self, "_Controller__transfer_lifecycle_epochs", {},
                            ).get(child_root_id, 0)
                            dispatch.child_resume_source_identity = source_identity
                            dispatch.child_resume_refresh_generation = getattr(
                                self, "_Controller__path_pair_refresh_generation", None,
                            )
                    except Exception:
                        # Optional child authority must never change Queue admission.
                        dispatch.child_resume_parent = None
                if (isinstance(self.__lftp, Lftp) and asynchronous and allow_resume
                        and dispatch.child_resume_parent is not None):
                    dispatch.queue_guard = ChildQueueGuard(
                        command, file, stopped_marked, is_new_transfer_lifecycle,
                        _ChildPublicationBoundary(
                            self._placement_fence(PlacementCommandScope(
                                dispatch.child_resume_parent, dispatch.name, dispatch.path_pair_id,
                            )),
                            lambda: True, expected_child_stop=stopped_marked,
                        ),
                    )
                else:
                    dispatch.queue_guard = staging_guard
                # Install the visible intent before submitting. This
                # is deliberately local: Queue HTTP acknowledgement
                # must not wait for the LFTP prompt.
                root_proof_needed = file.is_dir and command.origin != "auto_queue" and \
                    not self.is_path_pair_reconciled(file.path_pair_id)
                if joined_handoff is not None:
                    # Queue preflight can outlive a scanner generation.
                    # Reserve only while the same selected authority is
                    # current, then release before persistence or LFTP.
                    if self.__queue_scoped_rescan_handoff(
                            joined_intent, file,
                            allow_recoverable_local_root_proof=allow_local_root_proof,
                            dispatch_reservation=dispatch,
                    ) is None:
                        self.__deferred_queue_intents[file.file_id] = joined_intent
                        self.__trace_queue_admission(
                            file, "manual", "deferred", "joined_scan_authority_changed_before_dispatch",
                        )
                        continue
                elif root_proof_needed:
                    process = getattr(self, "_Controller__local_scan_process", None)
                    admission_lock = getattr(process, "root_scan_admission_lock", None)
                    proof_current = False
                    if callable(getattr(admission_lock, "__enter__", None)):
                        absence_token = self.__queue_missing_root_token(file, probe=True)
                        # Recheck only the O(1) proof immediately at
                        # in-memory dispatch admission; do not hold the
                        # scanner lock across collision work or LFTP.
                        with admission_lock:
                            proof_current = self.__has_current_local_root_scan_proof(file) or (
                                absence_token is not None and
                                absence_token == self.__queue_missing_root_token(file, probe=False)
                            )
                            if proof_current:
                                pending_queue_dispatches.admit(file.file_id, dispatch)
                    # If work was admitted before this check, retain
                    # the command for the normal deferred-rescan path.
                    # Queue insertion happens after releasing the
                    # scanner lock to preserve the established lock
                    # order.
                    if not proof_current:
                        self.__command_queue.put(command)
                        self.__trace_queue_admission(
                            file, "manual", "deferred", "local_scan_authority_changed_before_dispatch",
                        )
                        self.wake_process()
                        continue
                else:
                    pending_queue_dispatches.admit(file.file_id, dispatch)
                check_staged = partial(
                    self.__queue_staging_dispatch_current, file.file_id, dispatch, staging_guard,
                    local_base_dir_path, relative_path,
                ) if staging_guard is not None else None
                if asynchronous and (saved_proof := transport.folder_resume_progress) is not None:
                    check_staged = partial(self.__native_saved_folder_authority, file, dispatch, saved_proof)

                def queue_lftp(
                        file_name: str = relative_path,
                        remote_base_dir_path: Optional[str] = path_pair.remote_path if path_pair else None,
                        local_base_dir_path: Optional[str] = local_base_dir_path,
                        queue_kwargs: dict[str, object] = queue_kwargs,
                        pending: PendingQueueDispatch = dispatch,
                        check_staged: Callable[[], _QueueStagingAuthority] | None = check_staged,
                ) -> object:
                    refusal = queue_transport_refusal(
                        pending.folder_queue_authority, self.__native_folder_queue_authority, check_staged,
                    )
                    if refusal is not None:
                        return refusal
                    return self.__lftp.queue(
                        file_name,
                        pending.is_dir,
                        remote_base_dir_path=remote_base_dir_path,
                        local_base_dir_path=local_base_dir_path,
                        **queue_kwargs,
                    )
                submit = partial(
                    self.__submit_lftp_operation, "queue", queue_lftp, file.file_id, operation_sequence,
                    pending_dispatch=dispatch,
                    diagnostic_recorder=queue_diagnostic_recorder, diagnostic_admission_attempted=True,
                ) if asynchronous else None
                invoke = queue_lftp if submit is None else submit
                launch = _QueueLaunch(command, file, dispatch, invoke, asynchronous, stopped_marked,
                                      is_new_transfer_lifecycle, transport, exclude_patterns, startup_final)
                if self.__prepare_folder_queue_launch(launch):
                    continue
                self.__finish_queue_launch(launch, stopped_queue_lifecycle_ids, _notify_failure)
                continue

            elif command.action == Controller.Command.Action.STOP:
                self.__process_stop_command(command, file, pending_queue_dispatches, stopped_queue_lifecycle_ids,
                                            _notify_failure)
                continue

            elif command.action in (Controller.Command.Action.EXTRACT, Controller.Command.Action.VALIDATE):
                if not self.__dispatch_auxiliary_command(command, file, _notify_failure):
                    continue

            elif command.action == Controller.Command.Action.DELETE_LOCAL:
                self.__process_delete_local(command, file, deferred_commands, _notify_failure)
                continue

            elif command.action == Controller.Command.Action.RETRY_MOVE:
                def fail_retry(failure: RetryMoveFailure) -> None:
                    _notify_failure(command, failure.message, failure.status, file,
                                    retry_move_reason=failure.reason, retry_move_authority=failure.authority)

                if not retry_moves.run(command, file, deferred_commands, fail_retry):
                    continue

            elif command.action == Controller.Command.Action.DELETE_REMOTE:
                self.__process_delete_remote(command, file, deferred_commands, _notify_failure)
                continue

            # Only commands accepted in this drain reach the direct reply.
            CommandReply().publish_dispatch(
                command, file, self.__record_command_breadcrumb, self.__record_queue_callback_trace,
            )

        self.__requeue_deferred_commands(deferred_commands)

    def __log_memory_usage(self):
        with self.__model_lock:
            model_file_count = self.__model.file_count

        self.__memory_monitor.log_if_due(
            model_file_count=model_file_count,
            downloaded_file_count=len(self.__persist.downloaded_file_names),
            extracted_file_count=len(self.__persist.extracted_file_names),
            stopped_file_count=len(self.__persist.stopped_file_names),
            active_download_count=len(self.__active_downloading_file_names),
            active_extract_count=len(self.__active_extracting_file_names),
            active_command_count=len(self.__command_processes)
        )
        # This is deliberately independent of the legacy memory log interval.
        # The collector's own bounded interval keeps procfs reads cheap and any
        # diagnostic failure is isolated from the controller loop.
        try:
            self.__context.performance_diagnostics.sample_if_due(self.__performance_diagnostics_gauges)
        except Exception:
            pass

    def __performance_diagnostics_gauges(self) -> dict[str, int]:
        """Read existing ownership counts only when a diagnostics sample is due."""
        with self.__model_lock:
            model_root_count = self.__model.file_count
            model_listener_count = self.__model.listener_count
            model_tree_file_count = self.__model.tree_file_count
        return {
            "model_root_count": model_root_count,
            "model_tree_file_count": model_tree_file_count,
            "model_listener_count": model_listener_count,
            "path_pair_count": len(self.__path_pairs_by_id),
            "active_download_count": len(self.__active_downloading_file_names),
            "active_extract_count": len(self.__active_extracting_file_names),
            "active_command_count": len(self.__command_processes),
        }

    def __retry_move_authority_details(
            self, file: ModelFile, evidence: RetryMoveCollisionEvidence, renewal: Optional[RetryMoveCensus],
    ) -> dict[str, object]:
        """Explain a refused renewal without exposing file or pair identifiers."""
        file_id, pair_id = file.file_id, file.path_pair_id
        prefix = file.full_path + "/"

        def summarize(ids: set[str]) -> dict[str, int | bool]:
            same_pair = subtree = 0
            for candidate in ids:
                if not self.__file_id_targets_path_pair(candidate, pair_id):
                    continue
                same_pair += 1
                path = json.loads(candidate)[1]
                if isinstance(path, str) and path.startswith(prefix):
                    subtree += 1
            return {"total": len(ids), "same_pair": same_pair, "below_target": subtree, "exact": file_id in ids}

        pending_completion = {
            ModelFile.build_file_id(name, pair) for name, pair, _ in self.__pending_completion_file_names
        }
        with self.__move_attempt_lock:
            move_reservations = set(self.__move_attempt_reservations)
            deferred_moves = set(self.__deferred_move_file_ids)
            pending_auto_purge = set(self.__pending_auto_purge_file_ids)
        pair_busy = self.__path_pair_busy_file_ids_locked(
            pair_id, file_id, pending_completion_scope=file.full_path if pair_id is not None else None,
        )
        statuses = evidence.statuses
        cached_active = {
            status.file_id for status in statuses or []
            if status.state in (LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING)
        }
        status_witness = getattr(self, "_Controller__status_diagnostic_snapshot", None)
        return {
            "active_owners": summarize(evidence.active_file_ids),
            "cached_active": summarize(cached_active),
            "pair_busy": summarize(pair_busy),
            "pair_busy_outside_completion_registries": summarize(pair_busy - pending_completion - deferred_moves),
            "pending_completion": summarize(pending_completion),
            "deferred_move": summarize(deferred_moves),
            "reserved_move": summarize(move_reservations),
            "pending_auto_purge": summarize(pending_auto_purge),
            "pending_extract": summarize(set(self.__pending_extract_file_ids)),
            "pending_validation": summarize(set(self.__pending_validation_file_ids)),
            "non_status_lftp_operation": any(operation.action != "status" for operation in self.__lftp_owner.operations()),
            "poll_requested": renewal is not None,
            "poll_inflight": evidence.poll_pending,
            "poll_result_observed": renewal is not None and status_witness is not None
            and status_witness is not renewal.previous_status_witness,
            "replacement_complete_empty": renewal is not None and statuses is not renewal.previous_statuses
            and not statuses and self._has_current_complete_lftp_membership(statuses),
        }

    def __held_retry_move_claim(self) -> CollisionClaim | None:
        retry_moves = getattr(self, "_Controller__retry_moves", None)
        return retry_moves.collision_claim if retry_moves is not None else None

    def take_manual_retry_status_refresh(self, now: datetime) -> bool:
        """Consume one native status poll request from the current guarded claim."""
        retry_moves = getattr(self, "_Controller__retry_moves", None)
        if retry_moves is None or not retry_moves.has_guarded_poll():
            return False
        cancelled = getattr(self, "_Controller__collision_compare_cancel_event", None)
        return retry_moves.take_guarded_poll(
            now, self.__collision_compare_claim, self.__collision_compare_future, self.__retry_move_incarnation,
            cancelled is not None and cancelled.is_set(), self._ACTIVE_PROCESS_INTERVAL_SECONDS,
            lambda subject: self.get_retry_move_claim_observation(subject, distinguish_busy=True)["state"],
        )

    def get_retry_move_claim_observation(
            self, subject_sha256: str, *, distinguish_busy: bool = False,
    ) -> dict[str, object]:
        """Observe an exact manual comparison without settling or waking it."""
        def result(state: str, token: Optional[str] = None) -> dict[str, object]:
            return {
                "schema": "seedsync.retry-move-claim.v1",
                "subject_sha256": subject_sha256,
                "incarnation": self.__retry_move_incarnation,
                "state": state,
                "claim_token": token,
                "sampled_at_utc": datetime.now(timezone.utc).isoformat(),
            }

        work_lock = getattr(self, "_Controller__work_state_lock", None)
        if work_lock is None or not work_lock.acquire(False):
            return result("unknown")
        try:
            claim = getattr(self, "_Controller__collision_compare_claim", None)
            future = getattr(self, "_Controller__collision_compare_future", None)
            if claim is None and future is None:
                return result("absent")
            if claim is not self.__held_retry_move_claim() or \
                    not isinstance(claim, CollisionClaim) or claim.file_id is None or \
                    hashlib.sha256(claim.file_id.encode("utf-8")).hexdigest() != subject_sha256:
                return result("unknown")
            compare_lock = getattr(self, "_Controller__collision_compare_lock", None)
            if compare_lock is None:
                return result("unknown")
            if not compare_lock.acquire(False):
                return result("busy" if distinguish_busy else "unknown")
            try:
                if claim is not self.__collision_compare_claim or future is not self.__collision_compare_future or future is None:
                    return result("unknown")
                token = hashlib.sha256(os.fsencode(os.path.basename(claim.private))).hexdigest()
                if not future.done():
                    return result("pending", token)
                outcome, claimed_stat, final_stat = future.result()
                if outcome in ("mismatch", "changed", "error", "over_budget"):
                    return result(outcome, token)
                if outcome != "equal" or os.path.lexists(claim.original) or \
                        collision_claim.read_sidecar(claim.sidecar) != (os.path.basename(claim.original), claim.pair_id):
                    return result("unknown")
                current_claimed = collision_claim.path_signature(claim.private)
                current_final = collision_claim.path_signature(claim.destination)
                if current_claimed != claim.source_signature or current_final != claim.destination_signature or \
                        not collision_claim.signatures_match(current_claimed, claimed_stat) or \
                        not collision_claim.signatures_match(current_final, final_stat):
                    return result("changed", token)
                return result("equal", token)
            except Exception:
                return result("unknown")
            finally:
                compare_lock.release()
        finally:
            work_lock.release()

    def _has_current_complete_lftp_membership(self, statuses: Optional[list[LftpJobStatus]]) -> bool:
        """Require the real adapter's same-epoch census for a native membership claim."""
        census = getattr(self, "_Controller__private_status_census_snapshot", None)
        origin = getattr(self, "_Controller__status_diagnostic_snapshot", None)
        epoch = getattr(self, "_Controller__progress_publication_epoch", 0)
        if not isinstance(census, tuple) or len(census) != 5 or census[1] is not True or census[2] is not True or \
                census[3] != epoch or not isinstance(origin, dict) or origin.get("epoch") != epoch or \
                origin.get("poll") != census[4] or origin.get("statuses") is not statuses or \
                origin.get("membership_census") is not census:
            return False
        rows = census[0]
        if not isinstance(rows, tuple) or not isinstance(statuses, list) or len(rows) != len(statuses):
            return False
        return all(isinstance(row, tuple) and len(row) == 7 and row[0] == status.file_id and row[5] is status.state
                   for row, status in zip(rows, statuses))

    def get_performance_diagnostic_runtime_counts(self) -> dict[str, object]:
        """Return independently sampled, nonblocking controller counts."""
        def timestamp() -> str:
            return datetime.now(timezone.utc).isoformat()

        def unknown(fields: tuple[str, ...], reason: str, started: Optional[str] = None) -> dict[str, object]:
            return {
                "known": False, **{field: None for field in fields},
                "sample_started_at_utc": started, "sampled_at_utc": timestamp(),
                "reason": reason,
            }

        def sample(lock: object, fields: tuple[str, ...], reader: Callable[[], object],
                   busy_reason: str) -> dict[str, object]:
            started = timestamp()
            try:
                acquired = lock is not None and lock.acquire(False)
            except Exception:
                acquired = False
            if not acquired:
                return unknown(fields, busy_reason)
            try:
                values = reader()
                if isinstance(values, str):
                    return unknown(fields, values, started)
                if not isinstance(values, dict):
                    return unknown(fields, "read_failed", started)
                return {
                    "known": True, **values, "sample_started_at_utc": started,
                    "sampled_at_utc": timestamp(), "reason": None,
                }
            except Exception:
                return unknown(fields, "read_failed", started)
            finally:
                lock.release()

        queue = self.__command_queue
        command_queue = sample(
            getattr(queue, "mutex", None), ("queued",),
            lambda: {"queued": max(0, len(queue.queue))}, "queue_busy",
        )

        work_state_lock = getattr(self, "_Controller__work_state_lock", None)

        def read_dispatch() -> object:
            deferred = getattr(self, "_Controller__deferred_queue_intents", None)
            command_dispatches = getattr(self, "_Controller__pending_command_dispatch_file_ids", None)
            if not isinstance(deferred, dict) or not isinstance(command_dispatches, set):
                return "dispatch_state_unavailable"
            return {
                "pending_queue_dispatches": len(self.__pending_queues),
                "deferred_queue_intents": len(deferred),
                "pending_command_dispatches": len(command_dispatches),
            }

        dispatch = sample(
            work_state_lock,
            ("pending_queue_dispatches", "deferred_queue_intents", "pending_command_dispatches"),
            read_dispatch, "work_state_busy",
        )

        def read_active_commands() -> object:
            active = getattr(self, "_Controller__command_processes", None)
            return {"count": len(active)} if isinstance(active, CommandProcesses) else "active_commands_unavailable"

        active_commands = sample(
            getattr(self, "_Controller__command_flow_lock", None), ("count",),
            read_active_commands, "command_state_busy",
        )

        def read_lftp_status() -> object:
            statuses = getattr(self, "_Controller__last_lftp_statuses", None)
            expires_at = getattr(self, "_Controller__lftp_status_cache_expires_at", None)
            if getattr(getattr(self, "_Controller__lftp", None), "last_status_poll_healthy", False) is not True:
                return "status_unhealthy"
            if getattr(self, "_Controller__lftp_status_poll_retry_active", None) is not False:
                return "status_unhealthy"
            # The controller stops polling an idle owner until work or a
            # lifecycle change invalidates its complete empty census.
            idle_empty = getattr(self, "_Controller__lftp_idle_status_authoritative", None) is True and statuses == []
            if not idle_empty and (not isinstance(expires_at, datetime) or expires_at <= datetime.now()):
                return "status_cache_expired_or_missing"
            if self.__lftp_owner.status_future is not None:
                return "status_poll_inflight_or_unharvested"
            if not isinstance(statuses, list):
                return "status_cache_unavailable"
            if len(statuses) > _PERFORMANCE_DIAGNOSTIC_STATUS_SCAN_LIMIT:
                return "status_count_scan_limit_exceeded"
            if not self._has_current_complete_lftp_membership(statuses):
                return "status_membership_incomplete"
            return {
                "queued": sum(status.state == LftpJobStatus.State.QUEUED for status in statuses),
                "running": sum(status.state == LftpJobStatus.State.RUNNING for status in statuses),
            }

        lftp_status = sample(
            work_state_lock, ("queued", "running"), read_lftp_status, "work_state_busy",
        )

        def read_lftp_operations() -> object:
            if getattr(self, "_Controller__started", None) is not True or \
                    self.__lftp_owner.closing is not False:
                return "lftp_owner_unavailable"
            reconfigure = getattr(self, "_Controller__lftp_reconfigure_requested", None)
            if type(reconfigure) is not bool:
                return "lftp_registry_unavailable"
            # The registry retains completed futures until the controller
            # harvests them. Stop can stay registered until its callback settles.
            return {"count": self.__lftp_owner.operation_count() + int(reconfigure)}

        operation_fields = ("count",)
        persist = getattr(self, "_Controller__persist", None)
        if isinstance(persist, ControllerPersist):
            # Match the controller tick's lock order. Hold its transaction
            # through the reconfigure flag read so consuming a request and
            # registering its submitted operation cannot look like idle.
            with persist.try_state_transaction() as acquired:
                lftp_operations = sample(
                    getattr(self, "_Controller__lftp_reconfigure_lock", None),
                    operation_fields, read_lftp_operations, "lftp_reconfigure_busy",
                ) if acquired else unknown(operation_fields, "lftp_registry_busy")
        else:
            lftp_operations = unknown(operation_fields, "lftp_registry_unavailable")

        return {
            "command_queue": command_queue,
            "dispatch": dispatch,
            "active_commands": active_commands,
            "lftp_status": lftp_status,
            "lftp_operations": lftp_operations,
        }

    def get_memory_ownership_census(self) -> dict[str, object]:
        """Return an on-demand, bounded, privacy-safe ownership census."""
        general = getattr(getattr(self.__context, "config", None), "general", None)
        if type(getattr(general, "performance_diagnostics_enabled", None)) is not bool or \
                not general.performance_diagnostics_enabled:
            return disabled_ownership_census()
        roots: tuple[OwnershipRoot, ...] | None = None
        try:
            try:
                roots = self.__capture_memory_ownership_roots()
            except Exception as error:
                return unavailable_ownership_census("capture_roots", ownership_failure_kind(error))
            try:
                return build_ownership_census(roots)
            except Exception as error:
                return unavailable_ownership_census("build_census", ownership_failure_kind(error))
        except Exception as error:
            # A diagnostic request must never change normal controller behavior.
            return unavailable_ownership_census("build_census", ownership_failure_kind(error))
        finally:
            roots = None
            release_ownership_census_working_memory()

    def __capture_memory_ownership_roots(self) -> tuple[OwnershipRoot, ...]:
        """Capture only shallow references while honoring updater lock ordering."""
        # ModelUpdater holds work-state before model lock while it switches
        # scan/status state and applies a new model; preserve that ordering.
        with self.__work_state_lock:
            with self.__model_lock:
                live_model = self.__model
                live_files = tuple(live_model.iter_files())
                builder = self.__model_builder
                cached_model = getattr(builder, "_ModelBuilder__cached_model", None)
                cached_files = () if cached_model is None or cached_model is live_model else tuple(cached_model.iter_files())
                roots: list[OwnershipRoot] = [
                    OwnershipRoot("live_model_graph", live_files),
                    OwnershipRoot("builder_cached_model_graph", cached_files,
                                  aliases_live_model=cached_model is live_model),
                    OwnershipRoot("builder_local_system_file_graph", tuple(builder.local_source_roots_snapshot())),
                    snapshot_container("builder_active_system_file_graph", getattr(builder, "_ModelBuilder__active_files", None)),
                    OwnershipRoot("builder_remote_system_file_graph", tuple(builder.remote_source_roots_snapshot())),
                    snapshot_container("builder_active_file_ids", getattr(builder, "_ModelBuilder__active_file_ids", None)),
                    snapshot_container("builder_lftp_statuses", getattr(builder, "_ModelBuilder__lftp_statuses", None)),
                    snapshot_container("builder_extract_statuses", getattr(builder, "_ModelBuilder__extract_statuses", None)),
                    snapshot_container("builder_validation_statuses", getattr(builder, "_ModelBuilder__validation_statuses", None)),
                    snapshot_container("builder_recent_transfer_snapshots", getattr(builder, "_ModelBuilder__recent_live_transfer_snapshots", None)),
                    snapshot_container("builder_retained_transfer_snapshots", getattr(builder, "_ModelBuilder__retained_stopped_transfer_snapshots", None)),
                    snapshot_container("controller_active_downloads", getattr(self, "_Controller__active_downloading_file_names", None)),
                    snapshot_container("controller_active_extracts", getattr(self, "_Controller__active_extracting_file_names", None)),
                    snapshot_container("controller_pending_completion", getattr(self, "_Controller__pending_completion_file_names", None)),
                    snapshot_container("controller_pending_completion_authority_rebuild", getattr(self, "_Controller__pending_completion_authority_rebuild_ids", None)),
                    snapshot_container("controller_pending_extract", getattr(self, "_Controller__pending_extract_file_ids", None)),
                    snapshot_container("controller_pending_validation", getattr(self, "_Controller__pending_validation_file_ids", None)),
                    snapshot_container("controller_move_retries", getattr(self, "_Controller__move_retry_due", None)),
                    snapshot_container("controller_deferred_moves", getattr(self, "_Controller__deferred_move_file_ids", None)),
                    snapshot_container("controller_malformed_status_only", getattr(self, "_Controller__malformed_status_only_file_ids", None)),
                    snapshot_container("controller_pending_auto_purge", getattr(self, "_Controller__pending_auto_purge_file_ids", None)),
                ]
        return tuple(roots)

    def __propagate_exceptions(self):
        """
        Propagate any exceptions from child processes/threads to this thread
        :return:
        """
        try:
            self.__lftp.raise_pending_error()
        except (LftpError, RcloneTransferError) as e:
            self.logger.warning("Caught transfer backend error: {}".format(str(e)))
        self.__active_scan_process.propagate_exception()
        self.__local_scan_process.propagate_exception()
        try:
            self.__remote_scan_process.propagate_exception()
        except Exception as error:
            self.__record_first_remote_scan_failure(str(error))
            raise
        self.__mp_logger.propagate_exception()
        self.__extract_worker.observe()
        self.__validate_worker.observe()

    def __record_first_remote_scan_failure(self, error_message: str):
        self.logger.warning("Fatal remote scan failure recorded: {}".format(error_message))
        self.__context.status.controller.latest_remote_scan_time = datetime.now()
        self.__context.status.controller.latest_remote_scan_failed = True
        self.__context.status.controller.latest_remote_scan_error = error_message
        self.__record_breadcrumb(
            stage="scan",
            message="remote_scan_failure",
            details={
                "error_message": error_message,
            },
            event_type="failure",
            corr_id="remote_scan:aggregate",
            trace_scope="aggregate",
        )

    def __complete_delete_remote_lifecycle(self, file_id: str, event_file: Optional[ModelFile]) -> None:
        self.__advance_transfer_lifecycle(file_id)
        self._download_starts.clear(file_id)
        if not isinstance(getattr(self.__persist, "downloaded_timestamps", None), dict):
            self.__persist.downloaded_timestamps = {}
        self.__persist.downloaded_timestamps.pop(file_id, None)
        self.__model_builder.set_downloaded_timestamps(self.__persist.downloaded_timestamps)
        self.__persist.resume_source_identities.pop(file_id, None)
        if event_file is not None:
            Controller.__clear_persist_key(
                self.__persist.downloaded_file_names, event_file.full_path, event_file.path_pair_id,
            )
            self.__model_builder.set_downloaded_files(self.__persist.downloaded_file_names)
            self.__persist.final_move_succeeded_file_names.discard(file_id)
            getattr(self, "_Controller__current_process_final_publication_file_ids", set()).discard(file_id)
            self._sync_final_move_succeeded_files_to_model()
        self.__notify_remote_delete_success(event_file)

    def __cleanup_commands(self) -> None:
        active = self.__command_processes
        self.__temp_diag("cleanup_commands", active_command_count=len(active))
        if active:
            CommandProcessCleanup(
                logger=self.logger,
                diagnostics=getattr(self.__context, "performance_diagnostics", None),
                command_lock=self.__command_state_lock(),
                stale_timeout=self._DELETE_COMMAND_STALE_TIMEOUT_IN_SECS,
                record_command=self.__record_command_breadcrumb,
                record_timing=self.__record_breadcrumb,
                complete_local=self.__complete_delete_local_lifecycle,
                complete_remote=self.__complete_delete_remote_lifecycle,
                clear_stopped=lambda file_id: self.__persist.stopped_file_names.discard(file_id),
                teardown=self.__teardown_process,
            ).run(active)

    _Controller__active_extracting_file_tuple = __active_extracting_file_tuple
    _Controller__extract_status_matches_failed_result = __extract_status_matches_failed_result
    _Controller__find_target_archive_model_file = __find_target_archive_model_file
    _Controller__get_path_pair = __get_path_pair
    _Controller__is_explicitly_stopped = __is_explicitly_stopped
    _Controller__is_target_archive_trace_enabled = __is_target_archive_trace_enabled
    _Controller__move_from_staging = __move_from_staging
    _Controller__queue_delete_local_process = __queue_delete_local_process
    _Controller__record_breadcrumb = __record_breadcrumb
    _Controller__recover_interrupted_downloads = __recover_interrupted_downloads
    _Controller__set_active_scanner_files = __set_active_scanner_files
    _Controller__should_auto_purge_local_file = __should_auto_purge_local_file
    _Controller__summarize_target_archive_file = __summarize_target_archive_file
    _Controller__target_archive_trace_selector_matches_file = __target_archive_trace_selector_matches_file
    _Controller__temp_diag = __temp_diag
    _Controller__trace_corr_id_from_files = __trace_corr_id_from_files
    _Controller__trace_target_archive_event = __trace_target_archive_event
