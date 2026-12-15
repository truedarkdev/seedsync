# Copyright 2017, Inderpreet Singh, All rights reserved.

import os
import logging
from datetime import datetime
from collections import OrderedDict, deque
from copy import deepcopy
from dataclasses import dataclass, replace
from enum import Enum
from typing import Callable, Dict, Iterable, List, Mapping, NamedTuple, Optional, Set, Tuple, cast
import math
import json
import re
import time
from itertools import islice

# my libs
from system import SystemFile
from lftp import LftpJobStatus
from model import ActiveProgressOverlay, ModelFile, Model, ModelError
from common.breadcrumb_trace import BreadcrumbTraceEmitter, opaque_trace_correlation, trace_session_digest
from common.root_progress_trace import RootProgressTrace
from common.performance_diagnostics import (
    COUNTER_PAIR_SAFETY_REJECT_CROSS_PAIR_TOUCH,
    COUNTER_PAIR_SAFETY_REJECT_DIRTY_INPUT,
    COUNTER_PAIR_SAFETY_REJECT_EXTRACTED_BARE_MARKER,
    COUNTER_PAIR_SAFETY_REJECT_LOCAL_ROOT_ARBITRATION,
    COUNTER_PAIR_SAFETY_REJECT_STATUS_ONLY_NAME,
    COUNTER_PAIR_SAFETY_REJECT_ACTIVE_ONLY_NAME,
    COUNTER_PAIR_SAFETY_REJECT_ORPHAN_ACTIVE,
    COUNTER_PAIR_SAFETY_REJECT_ORPHAN_STATUS,
    COUNTER_PAIR_SAFETY_REJECT_UNKNOWN_AUTHORITY,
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
from .extract import ExtractStatus, Extract
from .scan_names import AmbiguousScanName, child_index, exact_name, lookup_child
from .scan.scanner_process import _record_root_shape_breadcrumb
from .validate import ValidateStatus


# Diagnostics expose only these generic classes, never the invalidation
# constants themselves.  The order below is the stable precedence exported by
# ``active_transfer_delta_diagnostics``.
_ACTIVE_TRANSFER_DELTA_REJECTION_CATEGORY_ORDER = (
    "scan", "lifecycle", "status", "root_identity", "ambiguity", "authority", "overlay", "unknown",
)
_ACTIVE_TRANSFER_DELTA_SELECTOR_FAILURES = frozenset({
    "invalid_invalidation_scope", "no_selected_roots", "unknown_root", "lftp_regressed",
    "active_root_not_selected", "status_missing", "status_file_id_mismatch",
    "status_not_queued_or_running", "ambiguous_global_visibility",
})
_ACTIVE_TRANSFER_DELTA_STATUS_MATCH_KEYS = frozenset({
    "raw_status_match", "filtered_status_match", "canonical_match",
    "file_id_match", "pair_match",
})
_ACTIVE_TRANSFER_DELTA_INVALIDATION_CATEGORIES = {
    MODEL_BUILDER_INVALIDATION_LOCAL_FILES: "scan",
    MODEL_BUILDER_INVALIDATION_REMOTE_FILES: "scan",
    MODEL_BUILDER_INVALIDATION_LOCAL_ROOT_PATHS: "scan",
    MODEL_BUILDER_INVALIDATION_ACTIVE_FILES: "status",
    MODEL_BUILDER_INVALIDATION_LFTP_STATUSES: "status",
    MODEL_BUILDER_INVALIDATION_CONFIRMED_LOCAL_DELETIONS: "lifecycle",
    MODEL_BUILDER_INVALIDATION_STOPPED_FILES: "lifecycle",
    MODEL_BUILDER_INVALIDATION_DOWNLOADED_FILES: "lifecycle",
    MODEL_BUILDER_INVALIDATION_EXTRACT_STATUSES: "lifecycle",
    MODEL_BUILDER_INVALIDATION_MOVE_FAILED_FILES: "lifecycle",
    MODEL_BUILDER_INVALIDATION_FINAL_MOVE_SUCCEEDED_FILES: "lifecycle",
    MODEL_BUILDER_INVALIDATION_VALIDATION_STATUSES: "lifecycle",
    MODEL_BUILDER_INVALIDATION_DOWNLOADED_TIMESTAMPS: "overlay",
    MODEL_BUILDER_INVALIDATION_UNKNOWN_LOCAL_PAIRS: "unknown",
    MODEL_BUILDER_INVALIDATION_CLEAR: "authority",
    MODEL_BUILDER_INVALIDATION_EXPLICIT: "authority",
}

_LIFECYCLE_COMPLETION_OUTCOMES = frozenset({"completed", "already_completed"})
_LEGACY_PUBLICATION_TEMPORARY_NAME = re.compile(r"\.seedsync-publish-[a-z0-9_]{8}")
_RETIREMENT_CLAIM_NAME = re.compile(r"\.seedsync-retire-[0-9a-f]{48}")
_LocalScanScope = tuple[str, int, int]
_LocalScanAuthority = tuple[str, int, frozenset[Optional[str]], dict[str, _LocalScanScope]]


class QueueStagingLeaf(NamedTuple):
    relative_path: str
    size: int
    remote_mtime_ns: int
    staging_mtime_ns: int
    staging_created_at: datetime


def _breadcrumb_effectively_enabled(
        breadcrumb: object, category: str, level: str = "info",
) -> bool:
    """Check the complete breadcrumb gate before diagnostic-only work.

    Keep legacy test doubles that only implement ``is_enabled`` working while
    treating record-only fakes as enabled and unconfigured mocks as disabled.
    """
    if breadcrumb is None:
        return False
    effective = getattr(breadcrumb, "is_effectively_enabled", None)
    if callable(effective):
        try:
            result = effective(category, level)
            if isinstance(result, bool):
                return result
        except Exception:
            pass
    enabled = getattr(breadcrumb, "is_enabled", None)
    if not callable(enabled):
        return True
    try:
        result = enabled()
        return result if isinstance(result, bool) else False
    except Exception:
        return False


@dataclass
class _RecentLiveTransferSnapshot:
    root_file_id: str
    size_local: Optional[int]
    percent_local: Optional[int]
    speed: Optional[int]
    eta: Optional[int]
    lftp_job_id: Optional[int] = None
    lftp_job_type: Optional[str] = None
    subset_size_local: Optional[int] = None
    subset_size_remote: Optional[int] = None
    # ``dict`` replacement preserves insertion order, so it cannot identify
    # which alias was updated most recently.  This is only used when an
    # identity-aware lookup has more than one scoped alias candidate.
    updated_at_ns: int = 0


class _TransferState(NamedTuple):
    size_local: Optional[int]
    size_remote: Optional[int]
    percent_local: Optional[int | float]
    speed: Optional[int]
    eta: Optional[int]


@dataclass
class _BuiltRootFile:
    model_file: ModelFile
    normalized_local_root_path: Optional[str]
    is_local_only: bool
    seen_file_ids: set[str]


@dataclass(frozen=True)
class _StartupFolderProgress:
    source: SystemFile
    fingerprint: str
    stage_bytes: int
    job_id: Optional[int] = None
    positive_counter_seen: bool = False
    accepted_successor: Optional[SystemFile] = None

    def matches_source(self, source: Optional[SystemFile]) -> bool:
        return source is not None and (source is self.source or source is self.accepted_successor)


@dataclass
class _ActiveTransferRootBuild:
    """Isolated render and runtime state for an active-transfer root delta."""
    model: Optional[Model]
    recent_live_transfer_snapshots: dict[str, _RecentLiveTransferSnapshot]
    retained_stopped_transfer_snapshots: dict[str, _RecentLiveTransferSnapshot]


_FALLBACK_COVERAGE_PAIRS = 16
_FALLBACK_COVERAGE_ROOTS = 64
_FALLBACK_REPLACEMENT_COMPARE_NODES = 512
_FALLBACK_COVERAGE_PENDING = 128
_FALLBACK_COVERAGE_EVENTS = 16
_FALLBACK_ID_BYTES = 1024
_ACTIVE_FILE_EVENT_ROOT_LIMIT = 8
_ACTIVE_FILE_EVENT_NODE_LIMIT = 64


@dataclass(frozen=True)
class FallbackScanAuthority:
    session_token: str
    generation: int
    admission_floor: int

    @property
    def token(self) -> tuple[str, int]:
        return self.session_token, self.generation

    @property
    def is_standing(self) -> bool:
        return self.generation < self.admission_floor


@dataclass(frozen=True)
class FallbackSourceAuthority:
    """Controller-observed final scanner authority for the supplied sides."""
    path_pair_id: str
    local: Optional[FallbackScanAuthority]
    remote: Optional[FallbackScanAuthority]
    path_generation: int
    model_identity: int
    model_generation: int


@dataclass(frozen=True)
class _FallbackSourceCoverage:
    """Private source dependency evidence, independent of invalidation authority."""
    path_pair_id: Optional[str]
    replace_local: bool
    replace_remote: bool
    authority: Optional[FallbackSourceAuthority]
    pending_before: Optional[frozenset[int]]
    pending_count: int
    unknown_local_before: Optional[frozenset[Optional[str]]]
    unknown_local_after: Optional[frozenset[Optional[str]]]
    before_sources: Optional[tuple[frozenset[str], frozenset[str]]] = None
    after_sources: Optional[tuple[frozenset[str], frozenset[str]]] = None
    affected_file_ids: Optional[frozenset[str]] = None
    alias_members: tuple[tuple[str, str, frozenset[str], frozenset[str]], ...] = ()
    unscoped_reason: Optional[str] = None


@dataclass(frozen=True)
class _ActiveRenderEvent:
    token: int
    status_epoch: int
    jobs: tuple[tuple[str, tuple[int, str]], ...]
    reconcile_timestamps: bool


@dataclass(frozen=True)
class _PreparedGlobalSourceSubset:
    owner: "ModelBuilder"
    pair: str
    selected_roots: frozenset[str]
    covered: tuple[int, int]
    evidence: tuple
    fence: tuple
    pending_after: dict
    reasons_after: set
    collision_cache_after: tuple


@dataclass
class _AuthoritativePairBuild:
    """Staged replacement for one fully-covered scan pair."""
    path_pair_id: Optional[str]
    previous_local_files: dict[str, SystemFile]
    previous_remote_files: dict[str, SystemFile]
    local_files: dict[str, SystemFile]
    remote_files: dict[str, SystemFile]
    model: Optional[Model]
    unknown_local_path_pair_ids: set[Optional[str]]
    unresolved_staging_collision_file_ids: set[str]
    terminalizable_staging_collision_file_ids: set[str]
    recent_live_transfer_snapshots: dict[str, _RecentLiveTransferSnapshot]
    retained_stopped_transfer_snapshots: dict[str, _RecentLiveTransferSnapshot]
    complete_local_coverage_file_ids: set[str]
    invalidation_tokens: frozenset[int]
    downloaded_timestamp_overlay_generation: int
    render: Optional[Callable[["_AuthoritativePairBuild"], None]] = None


@dataclass(frozen=True)
class _LocalLibraryInventory:
    """One bounded, scan-owned local-library aggregate for a path pair."""
    file_count: Optional[int]
    size: Optional[int]
    state: str


class ModelBuilder:
    """
    ModelBuilder combines all the difference sources of file system info
    to build a model. These sources include:
      * downloading file system as a Dict[name, SystemFile]
      * local file system as a Dict[name, SystemFile]
      * remote file system as a Dict[name, SystemFile]
      * lftp status as Dict[name, LftpJobStatus]
    """
    # Keep diagnostic dedupe state bounded independently from the breadcrumb
    # window.  A transfer workload can churn through many canonical file ids;
    # the oldest signatures are evicted deterministically once this cap is hit.
    # A production-shaped model can legitimately emit several lifecycle
    # stages for each retained subject. Keep enough signatures for the whole
    # bounded breadcrumb window so stable subjects do not churn the cache and
    # evict the rare transition being diagnosed.
    __STOP_RESUME_TRACE_SIGNATURE_CACHE_SIZE = 1024

    __QUEUE_EXCLUSION_TRACE_SCHEMA = "fractional_mtime_redownload.queue_exclusion.v2"
    __MODEL_PRESENTATION_TRACE_SCHEMA = "model_builder.model_presentation.v1"
    __MODEL_PRESENTATION_TRACE_COUNT_MAX = 256
    __MIXED_ROOT_TRACE_CATEGORY = "model.mixed_root"
    __MIXED_ROOT_TRACE_SCHEMA = "model_builder.mixed_root.v1"
    __MIXED_ROOT_TRACE_COUNT_MAX = 4096
    __LOCAL_SOURCE_ADOPTION_TRACE_SCHEMA = "model_builder.local_source_adoption.v1"

    def __init__(self):
        self.logger = logging.getLogger("ModelBuilder")
        self.__target_archive_trace_logger = self.logger.getChild("TargetArchiveTrace")
        self.__target_archive_trace_file_id = os.environ.get("SEEDSYNC_TARGET_ARCHIVE_TRACE_FILE_ID")
        if self.__target_archive_trace_file_id is not None and not self.__target_archive_trace_file_id.strip():
            self.__target_archive_trace_file_id = None
        # Scan authority is partitioned by path pair.  The previous flat maps
        # made an authoritative final scan of one pair walk every unrelated
        # pair merely to discover removals.  These are the only local/remote
        # source maps; full reconciliation deliberately flattens them at its
        # existing global-build boundary.
        self.__local_files_by_pair: dict[Optional[str], dict[str, SystemFile]] = {}
        # Verified current-process final publications, used only for rendering
        # while local scan authority catches up; never used by move proofs.
        self.__transient_final_sources: dict[str, SystemFile] = {}
        # This is derived while authoritative local source trees are replaced.
        # It deliberately never participates in model rendering or tree
        # traversal on the web-summary path.
        self.__local_library_inventory_by_pair: dict[Optional[str], _LocalLibraryInventory] = {}
        self.__local_library_inventory_revision = 0
        self.__active_files: dict[str, SystemFile] = {}
        self.__remote_files_by_pair: dict[Optional[str], dict[str, SystemFile]] = {}
        self.__active_file_ids: set[str] = set()
        self.__lftp_statuses: dict[str, LftpJobStatus] = {}
        # Raw duplicate rows are retained only as an ambiguity marker.  The
        # canonical status map deliberately excludes them, and any live
        # snapshot for that root is retired at the same boundary.
        self.__ambiguous_lftp_status_file_ids: set[str] = set()
        self.__recent_live_transfer_snapshots: dict[str, _RecentLiveTransferSnapshot] = {}
        # Restart handoff only: these are display floors persisted by the
        # controller, never lifecycle/completion evidence.
        self.__startup_folder_progress: dict[str, _StartupFolderProgress] = {}
        self.__persisted_display_progress_floors: dict[str, tuple[int, int, int, int, int]] = {}
        # Exact old LFTP identities revoked by a Controller lifecycle epoch.
        # This is bounded transient suppression, not lifecycle authority.
        self.__lifecycle_revoked_status_identities: dict[str, tuple[int, str]] = {}
        self.__retained_stopped_transfer_snapshots: dict[str, _RecentLiveTransferSnapshot] = {}
        self.__downloaded_files: Optional[set[str]] = None
        self.__downloaded_timestamps: dict[str, float] = {}
        # One builder-owned revision identifies all roots rendered from the
        # current persisted timestamp overlay.
        self.__downloaded_timestamp_overlay_generation = 0
        self.__extract_statuses: dict[str, ExtractStatus] = {}
        self.__extracted_files: set[str] = set()
        self.__stopped_files: set[str] = set()
        self.__validation_statuses: dict[str, ValidateStatus] = {}
        self.__move_failed_files: set[str] = set()
        self.__final_move_succeeded_files: set[str] = set()
        self.__unknown_local_path_pair_ids: set[Optional[str]] = set()
        self.__local_root_scan_proofs: dict[str, tuple[str, int, SystemFile]] = {}
        self.__verified_mirror_final_views: OrderedDict[str, SystemFile] = OrderedDict()
        self.__verified_staged_placement_views: OrderedDict[str, tuple[SystemFile, SystemFile, str]] = OrderedDict()
        # This is only the input key for the cached render; proof eligibility
        # is rechecked against the current proof map and exact source each use.
        self.__cached_model_local_scan_authority: Optional[_LocalScanAuthority] = None
        self.__local_root_paths: dict[Optional[str], str] = {}
        self.__local_staging_paths: dict[Optional[str], str] = {}
        self.__suppressed_ambiguous_extracted_file_names: set[str] = set()
        self.__cached_model: Optional[Model] = None
        # A cache miss by itself does not say whether rebuilding one root is
        # sound.  Keep the input categories that caused it until an
        # authoritative full build (or a proven active-transfer delta) has
        # been applied.  This deliberately fails closed: a new setter must be
        # explicitly classified before it can participate in a partial build.
        self.__invalidation_reasons: set[str] = set()
        self.__current_child_ownership: set[str] = set()
        self.__current_child_directories: set[str] = set()
        self.__active_transfer_delta_selector_failure: Optional[str] = None
        self.__active_transfer_delta_status_missing_match: dict[str, bool] | None = None
        self.__active_progress_overlay_admission_outcome = "not_attempted"
        self.__next_invalidation_token = 0
        self.__active_file_event_sink = None
        self.__active_file_event_input_complete = None
        self.__active_scan_status_epoch: Optional[int] = None
        self.__fallback_source_coverage: OrderedDict[int, _FallbackSourceCoverage] = OrderedDict()
        self.__pending_invalidation_tokens: dict[
            int, tuple[str, Optional[frozenset[str]]]
        ] = {}
        self.__lftp_touched_root_file_ids: set[str] = set()
        self.__active_touched_root_file_ids: set[str] = set()
        # A same-tick active scan may advance only the root byte counter while
        # LFTP remains the authoritative running counter.  Keep that narrow
        # classification separate from a normal active-scan invalidation.
        self.__active_progress_equivalent_root_file_ids: set[str] = set()
        self.__direct_progress_equivalent_root_file_ids: set[str] = set()
        # Diagnostic-only reason why an active scan could not share the old
        # strict same-tick projection.  This is an identity-free enum; it
        # must never grant authority or affect invalidation consumption.
        self.__direct_progress_active_scan_equivalence_failure: Optional[str] = None
        self.__direct_progress_deferred_active_scan_root_file_ids: set[str] = set()
        self.__direct_progress_active_scan_blocked_root_file_ids: set[str] = set()
        self.__direct_progress_structural_blocked_root_file_ids: set[str] = set()
        self.__lftp_regressed_root_file_ids: set[str] = set()
        self.__source_name_counts: dict[str, int] = {}
        # Global rendering hides local roots that collide by configured local
        # root path and basename.  Keep the small derived index alongside the
        # source buckets so a pair-final safety check never walks unrelated
        # roots just to prove that arbitration is independent.
        self.__local_root_name_counts: dict[tuple[str, str], int] = {}
        self.__status_only_file_names: dict[str, str] = {}
        self.__status_only_name_counts: dict[str, int] = {}
        self.__active_only_file_names: dict[str, str] = {}
        self.__active_only_name_counts: dict[str, int] = {}
        self.__cached_unresolved_staging_collision_file_ids: set[str] = set()
        self.__cached_terminalizable_staging_collision_file_ids: set[str] = set()
        self.__stop_resume_trace_cycle_id: Optional[int] = None
        self.__stop_resume_trace_cycle_context: dict[str, object] = {}
        self.__stop_resume_trace_breadcrumb: Optional[BreadcrumbTraceEmitter] = None
        self.__stop_resume_trace_last_signatures: OrderedDict[tuple[str, str], str] = OrderedDict()
        self.__stop_resume_trace_last_enabled = False
        self.__model_publication_trace_last_enabled = False
        self.__model_publication_trace_epoch = 0
        self.__model_publication_trace_build_kind = "full"
        self.__target_archive_trace_last_signature: Optional[str] = None
        self.__performance_diagnostics: object | None = None

    def set_base_logger(self, base_logger: logging.Logger) -> None:
        self.logger = base_logger.getChild("ModelBuilder")
        self.__target_archive_trace_logger = self.logger.getChild("TargetArchiveTrace")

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
    def __bucket_files(files: List[SystemFile]) -> dict[Optional[str], dict[str, SystemFile]]:
        buckets: dict[Optional[str], dict[str, SystemFile]] = {}
        for file in files:
            pair_id = file.path_pair_id
            bucket = buckets.setdefault(pair_id, {})
            key = ModelBuilder.__root_file_id(file.name, pair_id)
            # If a replacement and a literal have the same root key, never
            # let scan order promote the uncertain spelling into a proof.
            if "\ufffd" in file.name and key in bucket and not exact_name(bucket[key]):
                continue
            bucket[key] = file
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

    def __local_file(self, file_id: str) -> Optional[SystemFile]:
        return self.__local_files_by_pair.get(self.__file_id_path_pair_id(file_id), {}).get(file_id)

    def __remote_file(self, file_id: str) -> Optional[SystemFile]:
        return self.__remote_files_by_pair.get(self.__file_id_path_pair_id(file_id), {}).get(file_id)

    def get_remote_source_root(self, file_id: str) -> Optional[SystemFile]:
        """Return the scanner's exact root, without a model or progress overlay."""
        return self.__remote_file(file_id)

    def has_verified_final_folder_identity(self, file_id: str) -> bool:
        """Prove all remote leaves are in Final using the authoritative local scan."""
        remote, local = self.__remote_file(file_id), self.__local_file(file_id)
        return remote is not None and remote.is_dir and local is not None and \
            not self.__has_staging_ambiguity_descendant(local, candidate_final_provenance=True) and \
            self.__trees_have_verified_complete_remote_identity(remote, local, require_staging=False)

    def get_remote_resume_source_identity(
            self, full_path: str, path_pair_id: Optional[str],
    ) -> tuple[int, int] | None:
        """Return the portable remote identity that can authorize file resume.

        The raw scanner epoch is intentionally used instead of ModelFile's
        display datetime.  LFTP preserves source mtimes at whole-second
        precision, so a finer value would reject legitimate continuations
        while a missing raw value must fail closed.
        """
        file_id = ModelFile.build_file_id(full_path, path_pair_id)
        remote_file = self.__remote_files_by_pair.get(path_pair_id, {}).get(file_id)
        if remote_file is None:
            pair_id = path_pair_id
            path = full_path
            if not isinstance(path, str) or "\\" in path:
                return None
            parts = path.split("/")
            if len(parts) < 2 or any(part in ("", ".", "..") for part in parts):
                return None
            remote_file = self.__remote_files_by_pair.get(pair_id, {}).get(
                ModelFile.build_file_id(parts[0], pair_id),
            )
            for part in parts[1:]:
                if remote_file is None or not remote_file.is_dir or not exact_name(remote_file):
                    return None
                try:
                    remote_file = lookup_child(remote_file, part)
                except AmbiguousScanName:
                    return None
        if remote_file is None or remote_file.is_dir or not exact_name(remote_file) or type(remote_file.mtime_ns) is not int:
            return None
        return remote_file.size, remote_file.mtime_ns // 1_000_000_000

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

    def local_library_inventory_snapshot(
            self,
    ) -> tuple[int, dict[Optional[str], _LocalLibraryInventory]]:
        """Return immutable-value inventory state without walking local trees."""
        return self.__local_library_inventory_revision, self.__local_library_inventory_by_pair

    def local_library_inventory_revision(self) -> int:
        return self.__local_library_inventory_revision

    @staticmethod
    def __local_regular_file_inventory(files: Iterable[SystemFile]) -> tuple[int, int]:
        """Count only regular scan leaves while source authority is published."""
        file_count = 0
        total_size = 0

        def visit(file: SystemFile) -> None:
            nonlocal file_count, total_size
            if file.is_dir:
                for child in file.iter_children():
                    visit(child)
                return
            file_count += 1
            total_size += file.size

        for root in files:
            visit(root)
        return file_count, total_size

    def __replace_local_library_inventory(
            self, updated: dict[Optional[str], _LocalLibraryInventory],
    ) -> None:
        if updated != self.__local_library_inventory_by_pair:
            # Copy-on-write lets compact summary reads take the existing
            # controller model lock without sharing a mutable aggregate map.
            self.__local_library_inventory_by_pair = updated
            self.__local_library_inventory_revision += 1

    def begin_local_inventory_runtime_generation(
            self, enabled_path_pair_ids: Set[Optional[str]], changed_path_pair_ids: Set[Optional[str]],
    ) -> None:
        """Invalidate scan freshness at the controller-owned runtime boundary.

        The caller supplies configuration scope and identity changes; this
        derived cache deliberately never reads configuration itself.  A prior
        aggregate may remain visible while a same-root generation rescans, but
        it cannot stay authoritative across a new runtime generation.
        """
        enabled = {
            path_pair_id for path_pair_id in enabled_path_pair_ids
            if path_pair_id is None or isinstance(path_pair_id, str)
        }
        updated = {
            path_pair_id: inventory
            for path_pair_id, inventory in self.__local_library_inventory_by_pair.items()
            if path_pair_id in enabled
        }
        for path_pair_id, existing in list(updated.items()):
            updated[path_pair_id] = _LocalLibraryInventory(
                existing.file_count,
                existing.size,
                # A configuration/root transition needs a replacement scan,
                # but is not itself a failed scan.  Reserve ``stale`` for
                # actual failure evidence so a normal runtime refresh cannot
                # briefly report a false failure.  A retry still cannot
                # rehabilitate an actual failed snapshot; only the completed
                # authoritative replacement below may do that.
                "stale" if existing.state == "stale" else "scanning",
            )
        self.__replace_local_library_inventory(updated)

    def observe_local_scan_result(
            self, scanned_path_pair_ids: Set[Optional[str]], completed_path_pair_ids: Set[Optional[str]],
            unknown_path_pair_ids: Set[Optional[str]], failed: bool,
            enabled_path_pair_ids: Optional[Set[Optional[str]]] = None,
            recoverable_failure_path_pair_ids: Optional[Set[Optional[str]]] = None,
            terminal_failure_path_pair_ids: Optional[Set[Optional[str]]] = None,
            local_access_denied_pairs: Optional[Set[Optional[str]]] = None,
    ) -> None:
        """Publish scan freshness without treating partial trees as inventory."""
        affected = set(scanned_path_pair_ids).union(completed_path_pair_ids, unknown_path_pair_ids)
        recoverable_failure_ids = set(recoverable_failure_path_pair_ids or set())
        terminal_failure_ids = (
            None if terminal_failure_path_pair_ids is None
            else set(terminal_failure_path_pair_ids)
        )
        normalized_unknown_path_pair_ids = set(unknown_path_pair_ids)
        access_denied_pairs = set(local_access_denied_pairs or ())
        # Normal progressive intake resolves anonymous failures to concrete
        # scopes before publishing.  Keep this only as a legacy direct-call
        # fallback; ModelBuilder must not independently attribute config.
        if not affected:
            affected = {None}
        updated = dict(self.__local_library_inventory_by_pair)
        for path_pair_id in affected:
            if path_pair_id is not None and not isinstance(path_pair_id, str):
                continue
            existing = updated.get(path_pair_id)
            terminal_failure = path_pair_id in terminal_failure_ids if terminal_failure_ids is not None else (
                failed and path_pair_id not in recoverable_failure_ids
            )
            if path_pair_id in access_denied_pairs:
                state = "stale"
            elif terminal_failure:
                state = "stale" if existing is not None else "waiting_for_scan"
            elif failed or path_pair_id in normalized_unknown_path_pair_ids:
                state = "scanning"
            else:
                state = "stale" if existing is not None and existing.state == "stale" else "scanning"
            updated[path_pair_id] = _LocalLibraryInventory(
                existing.file_count if existing is not None else None,
                existing.size if existing is not None else None,
                state,
            )
        self.__replace_local_library_inventory(updated)

    def record_local_inventory_completion(self, path_pair_ids: Set[Optional[str]]) -> None:
        """Replace inventory only after a completed authoritative local pair."""
        updated = dict(self.__local_library_inventory_by_pair)
        for path_pair_id in path_pair_ids:
            if path_pair_id is not None and not isinstance(path_pair_id, str):
                continue
            file_count, total_size = self.__local_regular_file_inventory(
                self.__local_files_by_pair.get(path_pair_id, {}).values()
            )
            updated[path_pair_id] = _LocalLibraryInventory(file_count, total_size, "up_to_date")
        self.__replace_local_library_inventory(updated)

    def __record_local_inventory_after_pair_source_commit(
            self, path_pair_id: Optional[str], local_sources_changed: bool,
    ) -> None:
        """Count a committed pair only when its local source or state advanced."""
        existing = self.__local_library_inventory_by_pair.get(path_pair_id)
        if local_sources_changed or existing is None or existing.state != "up_to_date":
            self.record_local_inventory_completion({path_pair_id})

    def remote_source_roots_snapshot(self) -> tuple[SystemFile, ...]:
        """Return an on-demand ownership-census snapshot of remote roots."""
        return tuple(
            file for files in self.__remote_files_by_pair.values() for file in files.values()
        )

    def __invalidate_cache(
            self,
            counter: str,
            touched_lftp_root_file_ids: Optional[Set[str]] = None,
            touched_active_root_file_ids: Optional[Set[str]] = None,
            affected_file_ids: Optional[Set[str]] = None,
            *, fallback_coverage: Optional[_FallbackSourceCoverage] = None,
    ) -> int:
        self.__cached_model = None
        self.__invalidation_reasons.add(counter)
        if counter == MODEL_BUILDER_INVALIDATION_LFTP_STATUSES and touched_lftp_root_file_ids:
            self.__lftp_touched_root_file_ids.update(touched_lftp_root_file_ids)
        if counter == MODEL_BUILDER_INVALIDATION_ACTIVE_FILES and touched_active_root_file_ids:
            self.__active_touched_root_file_ids.update(touched_active_root_file_ids)
        self.__next_invalidation_token += 1
        token = self.__next_invalidation_token
        if affected_file_ids is None:
            if counter == MODEL_BUILDER_INVALIDATION_LFTP_STATUSES:
                affected_file_ids = touched_lftp_root_file_ids
            elif counter == MODEL_BUILDER_INVALIDATION_ACTIVE_FILES:
                affected_file_ids = touched_active_root_file_ids
        self.__pending_invalidation_tokens[token] = (
            counter,
            None if affected_file_ids is None else frozenset(affected_file_ids),
        )
        self.__record_cache_invalidation(counter)
        if fallback_coverage is not None:
            self.__fallback_source_coverage[token] = fallback_coverage
            if len(self.__fallback_source_coverage) > _FALLBACK_COVERAGE_EVENTS:
                self.__fallback_source_coverage.popitem(last=False)
        return token

    def __refresh_source_name_counts(self) -> None:
        counts: dict[str, int] = {}
        local_files = self.__local_files()
        remote_files = self.__remote_files()
        for file_id in set(local_files).union(remote_files):
            source = local_files.get(file_id) or remote_files[file_id]
            counts[source.name] = counts.get(source.name, 0) + 1
        self.__source_name_counts = counts
        self.__status_only_file_names = {
            file_id: status.name for file_id, status in self.__lftp_statuses.items()
            if self.__local_file(file_id) is None and self.__remote_file(file_id) is None
        }
        status_counts: dict[str, int] = {}
        for name in self.__status_only_file_names.values():
            status_counts[name] = status_counts.get(name, 0) + 1
        self.__status_only_name_counts = status_counts
        self.__active_only_file_names = {
            file_id: file.name for file_id, file in self.__active_files.items()
            if self.__local_file(file_id) is None and self.__remote_file(file_id) is None
        }
        active_counts: dict[str, int] = {}
        for name in self.__active_only_file_names.values():
            active_counts[name] = active_counts.get(name, 0) + 1
        self.__active_only_name_counts = active_counts

    def __local_root_name_key(
            self, local_file: SystemFile, path_pair_id: Optional[str],
    ) -> Optional[tuple[str, str]]:
        normalized_root = self.__resolve_normalized_local_root_path(
            local_file, path_pair_id,
        )
        if normalized_root is None:
            return None
        return normalized_root, local_file.name

    def __refresh_local_root_name_counts(self) -> None:
        counts: dict[tuple[str, str], int] = {}
        for path_pair_id, files in self.__local_files_by_pair.items():
            for local_file in files.values():
                key = self.__local_root_name_key(local_file, path_pair_id)
                if key is not None:
                    counts[key] = counts.get(key, 0) + 1
        self.__local_root_name_counts = counts
        for file_id in tuple(self.__verified_mirror_final_views):
            current = self.__local_file(file_id)
            if current is None or not current.is_dir:
                self.__verified_mirror_final_views.pop(file_id, None)

    def __adjust_local_root_name_count(
            self, local_file: SystemFile, path_pair_id: Optional[str], delta: int,
    ) -> None:
        key = self.__local_root_name_key(local_file, path_pair_id)
        if key is None:
            return
        count = self.__local_root_name_counts.get(key, 0) + delta
        if count > 0:
            self.__local_root_name_counts[key] = count
        else:
            self.__local_root_name_counts.pop(key, None)

    def __update_status_only_name_count(self, file_id: str) -> None:
        previous_name = self.__status_only_file_names.pop(file_id, None)
        if previous_name is not None:
            remaining = self.__status_only_name_counts.get(previous_name, 0) - 1
            if remaining > 0:
                self.__status_only_name_counts[previous_name] = remaining
            else:
                self.__status_only_name_counts.pop(previous_name, None)
        status = self.__lftp_statuses.get(file_id)
        if status is None or self.__local_file(file_id) is not None or self.__remote_file(file_id) is not None:
            return
        self.__status_only_file_names[file_id] = status.name
        self.__status_only_name_counts[status.name] = self.__status_only_name_counts.get(status.name, 0) + 1

    def __update_active_only_name_count(self, file_id: str) -> None:
        previous_name = self.__active_only_file_names.pop(file_id, None)
        if previous_name is not None:
            remaining = self.__active_only_name_counts.get(previous_name, 0) - 1
            if remaining > 0:
                self.__active_only_name_counts[previous_name] = remaining
            else:
                self.__active_only_name_counts.pop(previous_name, None)
        active_file = self.__active_files.get(file_id)
        if active_file is None or self.__local_file(file_id) is not None or self.__remote_file(file_id) is not None:
            return
        self.__active_only_file_names[file_id] = active_file.name
        self.__active_only_name_counts[active_file.name] = self.__active_only_name_counts.get(active_file.name, 0) + 1

    def __begin_duration(self, metric: str) -> object:
        diagnostics = self.__performance_diagnostics
        if diagnostics is None:
            return None
        try:
            return diagnostics.begin_duration(metric)
        except Exception:
            return None

    def __finish_duration(self, metric: str, started_at: object) -> None:
        if started_at is None:
            return
        diagnostics = self.__performance_diagnostics
        if diagnostics is None:
            return
        try:
            diagnostics.finish_duration(metric, started_at)
        except Exception:
            pass

    @staticmethod
    def __build_dummy_model_logger() -> logging.Logger:
        logger = logging.Logger("dummy.Model")
        logger.addHandler(logging.NullHandler())
        logger.propagate = False
        return logger

    def set_stop_resume_trace_breadcrumb(self, emitter: Optional[BreadcrumbTraceEmitter]) -> None:
        """Attach the shared opt-in bounded breadcrumb emitter."""
        if emitter is not self.__stop_resume_trace_breadcrumb:
            self.__model_publication_trace_last_enabled = False
            for signature_key in [
                    key for key in self.__stop_resume_trace_last_signatures
                    if key[1] == "remote_publication"
            ]:
                self.__stop_resume_trace_last_signatures.pop(signature_key, None)
            for signature_key in [
                    key for key in self.__stop_resume_trace_last_signatures
                    if key[0].startswith("local-source-adoption:")
            ]:
                self.__stop_resume_trace_last_signatures.pop(signature_key, None)
        self.__stop_resume_trace_breadcrumb = emitter

    def __lifecycle_local_flow_details(
            self, file_id: str, *, local_scan_snapshot: object, local_scan_authority: object,
            local_pair_authority_tokens: object, local_completed_pair_ids: object,
            local_incomplete_pair_ids: object, local_process_session: object,
            local_process_generation: object,
            local_accumulator_session: object, pre_poll_file_ids: object,
    ) -> dict[str, object]:
        """Join one lifecycle marker to current local input and bucket facts."""
        path_pair_id = None
        root_name = file_id
        canonical_root_id = False
        try:
            decoded_id = json.loads(file_id)
            if isinstance(decoded_id, list) and len(decoded_id) == 2 and \
                    isinstance(decoded_id[0], str) and isinstance(decoded_id[1], str):
                path_pair_id, root_name = decoded_id
            canonical_root_id = bool(root_name) and "/" not in root_name and "\\" not in root_name and \
                ModelFile.build_file_id(root_name, path_pair_id) == file_id
        except (TypeError, ValueError):
            pass
        root_key = (path_pair_id, root_name)
        source = local_scan_snapshot.get(root_key) \
            if canonical_root_id and isinstance(local_scan_snapshot, dict) else None
        authority_source = local_scan_authority.get(root_key) \
            if canonical_root_id and isinstance(local_scan_authority, dict) else None
        input_state = "unknown"
        authority_state = "unknown"
        authority_entry = "unknown"
        input_generation = None
        pair_token = local_pair_authority_tokens.get(path_pair_id) \
            if isinstance(local_pair_authority_tokens, dict) else None
        pair_complete = path_pair_id in local_completed_pair_ids \
            if isinstance(local_completed_pair_ids, (set, frozenset)) else None
        pair_incomplete = path_pair_id in local_incomplete_pair_ids \
            if isinstance(local_incomplete_pair_ids, (set, frozenset)) else None
        if canonical_root_id and isinstance(local_scan_authority, dict):
            if root_key in local_scan_authority:
                authority_entry = "known_none" if authority_source is None else (
                    "present" if isinstance(authority_source, SystemFile) and
                    authority_source.name == root_name and authority_source.path_pair_id == path_pair_id
                    else "malformed"
                )
            elif pair_complete is True and pair_incomplete is False:
                authority_entry = "absent_complete"
            elif pair_incomplete is True:
                authority_entry = "absent_incomplete"
            else:
                authority_entry = "absent_unknown"
        source_member = isinstance(source, SystemFile) and source.name == root_name and \
            source.path_pair_id == path_pair_id
        pair_completed = pair_complete is True and pair_incomplete is False
        if canonical_root_id and source_member:
            input_state = "member"
        elif canonical_root_id and pair_completed and isinstance(local_scan_snapshot, dict) and \
                root_key not in local_scan_snapshot:
            input_state = "no_member"
        if canonical_root_id:
            sessions_current = isinstance(local_process_session, str) and bool(local_process_session) and \
                isinstance(local_accumulator_session, str) and bool(local_accumulator_session) and \
                local_process_session == local_accumulator_session and \
                isinstance(pair_token, tuple) and len(pair_token) == 2 and \
                pair_token[0] == local_process_session and type(pair_token[1]) is int and pair_token[1] >= 0 and \
                type(local_process_generation) is int and pair_token[1] == local_process_generation
            source_authority_current = isinstance(local_scan_snapshot, dict) and \
                isinstance(local_scan_authority, dict) and (
                    source_member and authority_source is source or
                    root_key not in local_scan_snapshot and root_key not in local_scan_authority
                )
            if sessions_current and pair_completed and source_authority_current:
                authority_state = "accepted_current"
                input_generation = pair_token[1]
        pre_poll_selected = file_id in pre_poll_file_ids \
            if isinstance(pre_poll_file_ids, (set, frozenset)) else None
        bucket_state = "unknown"
        if canonical_root_id:
            try:
                bucket_file = self.__local_file(file_id)
                bucket_state = "no_member" if bucket_file is None else (
                    "member" if isinstance(bucket_file, SystemFile) and
                    bucket_file.name == root_name and bucket_file.path_pair_id == path_pair_id else "unknown"
                )
            except Exception:
                bucket_state = "unknown"
        return {
            "local_flow_schema": "exact_local_flow_join.v1",
            "local_flow_pre_poll_selected": pre_poll_selected,
            "local_flow_input": input_state,
            "local_flow_basis": authority_state,
            "local_flow_input_entry": authority_entry,
            "local_flow_pair_complete": pair_complete,
            "local_flow_pair_incomplete": pair_incomplete,
            "local_flow_generation": input_generation,
            "local_flow_bucket": bucket_state,
        }

    def record_lifecycle_candidate_publication(
            self, candidate: Model, build_kind: str, *, local_scan_snapshot: object = None,
            local_scan_authority: object = None, local_pair_authority_tokens: object = None,
            local_completed_pair_ids: object = None, local_incomplete_pair_ids: object = None,
            local_process_session: object = None, local_accumulator_session: object = None,
            local_process_generation: object = None,
            pre_poll_file_ids: object = None,
            current_process_final_publication_file_ids: object = None,
            live: Optional[Model] = None,
    ) -> set[str]:
        """Trace global-marker subjects before a candidate reaches the live model."""
        if not self.__is_stop_resume_trace_enabled("lifecycle.persist", "info"):
            return set()
        subject_ids = set(self.__downloaded_files or set()) | set(self.__final_move_succeeded_files)
        for file_id in tuple(subject_ids):
            try:
                candidate_file = candidate.get_file(file_id)
            except ModelError:
                self.__record_lifecycle_persist_breadcrumb_for_file_id("model_candidate", file_id, {
                    "selected_root_ref": opaque_trace_correlation(file_id),
                    "candidate_state": "absent",
                    "build_kind": build_kind,
                    "adoption_kind": "pending",
                    "candidate_version": candidate.version,
                    "live_version": getattr(live, "version", None),
                    **self.__lifecycle_local_flow_details(
                        file_id,
                        local_scan_snapshot=local_scan_snapshot,
                        local_scan_authority=local_scan_authority,
                        local_pair_authority_tokens=local_pair_authority_tokens,
                        local_completed_pair_ids=local_completed_pair_ids,
                        local_incomplete_pair_ids=local_incomplete_pair_ids,
                        local_process_session=local_process_session,
                        local_process_generation=local_process_generation,
                        local_accumulator_session=local_accumulator_session,
                        pre_poll_file_ids=pre_poll_file_ids,
                    ),
                })
                continue
            self.__record_lifecycle_persist_breadcrumb("model_candidate", candidate_file, {
                "selected_root_ref": opaque_trace_correlation(file_id),
                "candidate_state": self.__state_category(candidate_file),
                "candidate_local_size": self.__lifecycle_uint63(candidate_file.local_size),
                "candidate_complete_local_coverage": candidate_file.complete_local_coverage
                if type(candidate_file.complete_local_coverage) is bool else None,
                "current_process_final_publication": (
                    file_id in current_process_final_publication_file_ids
                    if isinstance(current_process_final_publication_file_ids, (set, frozenset)) else None
                ),
                "build_kind": build_kind,
                "adoption_kind": "pending",
                "candidate_version": candidate.version,
                "live_version": getattr(live, "version", None),
                **self.__lifecycle_local_flow_details(
                    file_id,
                    local_scan_snapshot=local_scan_snapshot,
                    local_scan_authority=local_scan_authority,
                    local_pair_authority_tokens=local_pair_authority_tokens,
                    local_completed_pair_ids=local_completed_pair_ids,
                    local_incomplete_pair_ids=local_incomplete_pair_ids,
                    local_process_session=local_process_session,
                    local_process_generation=local_process_generation,
                    local_accumulator_session=local_accumulator_session,
                    pre_poll_file_ids=pre_poll_file_ids,
                ),
            })
        return subject_ids

    def record_lifecycle_live_publication(
            self, candidate: Model, live: Model, subject_ids: set[str],
            build_kind: str, adoption_kind: str, *, local_scan_snapshot: object = None,
            local_scan_authority: object = None, local_pair_authority_tokens: object = None,
            local_completed_pair_ids: object = None, local_incomplete_pair_ids: object = None,
            local_process_session: object = None, local_accumulator_session: object = None,
            local_process_generation: object = None,
            pre_poll_file_ids: object = None,
            current_process_final_publication_file_ids: object = None,
    ) -> None:
        """Trace the resulting live state for the same ephemeral candidate subjects."""
        if not self.__is_stop_resume_trace_enabled("lifecycle.persist", "info"):
            return
        for file_id in subject_ids:
            candidate_state = "absent"
            live_state = "absent"
            candidate_file = None
            try:
                candidate_file = candidate.get_file(file_id)
                candidate_state = self.__state_category(candidate_file)
            except ModelError:
                pass
            try:
                live_file = live.get_file(file_id)
                live_state = self.__state_category(live_file)
            except ModelError:
                live_file = None
            live_scope_version = None
            live_local_size = None
            live_child_count = None
            if live_file is not None:
                try:
                    live_scope_version = self.__lifecycle_uint63(
                        live.scope_version(live_file.path_pair_id),
                    )
                except Exception:
                    pass
                try:
                    live_local_size = self.__lifecycle_uint63(live_file.local_size)
                except Exception:
                    pass
                try:
                    live_child_count = self.__lifecycle_uint63(live_file.child_count)
                except Exception:
                    pass
            self.__record_lifecycle_persist_breadcrumb_for_file_id("model_live_publication", file_id, {
                "selected_root_ref": opaque_trace_correlation(file_id),
                "candidate_state": candidate_state,
                "live_state": live_state,
                "candidate_local_size": (
                    self.__lifecycle_uint63(candidate_file.local_size)
                    if isinstance(candidate_file, ModelFile) else None
                ),
                "candidate_complete_local_coverage": (
                    candidate_file.complete_local_coverage
                    if isinstance(candidate_file, ModelFile) and
                    type(candidate_file.complete_local_coverage) is bool else None
                ),
                "current_process_final_publication": (
                    file_id in current_process_final_publication_file_ids
                    if isinstance(current_process_final_publication_file_ids, (set, frozenset)) else None
                ),
                "live_complete_local_coverage": (
                    live_file.complete_local_coverage
                    if isinstance(live_file, ModelFile) and type(live_file.complete_local_coverage) is bool else None
                ),
                "build_kind": build_kind,
                "adoption_kind": adoption_kind,
                "candidate_version": candidate.version,
                "live_version": live.version,
                "scope_version": live_scope_version,
                "local_size": live_local_size,
                "child_count": live_child_count,
                **self.__lifecycle_local_flow_details(
                    file_id,
                    local_scan_snapshot=local_scan_snapshot,
                    local_scan_authority=local_scan_authority,
                    local_pair_authority_tokens=local_pair_authority_tokens,
                    local_completed_pair_ids=local_completed_pair_ids,
                    local_incomplete_pair_ids=local_incomplete_pair_ids,
                    local_process_session=local_process_session,
                    local_process_generation=local_process_generation,
                    local_accumulator_session=local_accumulator_session,
                    pre_poll_file_ids=pre_poll_file_ids,
                ),
            })

    @staticmethod
    def __lifecycle_uint63(value: object) -> Optional[int]:
        """Keep live publication shape facts finite without coercing booleans."""
        return value if type(value) is int and 0 <= value <= 2**63 - 1 else None

    def record_lifecycle_completion_arbitration(
            self, file_id: str, completion_outcome: str,
            current_process_final_publication: bool,
    ) -> None:
        """Record raw post-finalization inputs without inferring a winner."""
        if not self.__is_stop_resume_trace_enabled("lifecycle.persist", "info"):
            return
        if not isinstance(file_id, str) or completion_outcome not in _LIFECYCLE_COMPLETION_OUTCOMES:
            return
        try:
            downloaded_marker_present = self.__downloaded_files is not None and \
                file_id in self.__downloaded_files
        except Exception:
            downloaded_marker_present = False
        try:
            final_move_marker_present = file_id in self.__final_move_succeeded_files
        except Exception:
            final_move_marker_present = False
        details: dict[str, object] = {
            "completion_outcome": completion_outcome,
            "arbitration_source": "unresolved",
            "direct_child_status_observed": "unknown",
            "root_status_observed": False,
            "root_status_state": "absent",
            "root_status_active_child_match": False,
            "root_status_active_child_state": "not_observed",
            "snapshot_candidate_present": False,
            "downloaded_marker_present": downloaded_marker_present,
            "final_move_marker_present": final_move_marker_present,
            "current_process_final_publication": current_process_final_publication is True,
            "built_model_state": "unknown",
        }
        try:
            details.update(self.__completion_status_observations(file_id))
        except Exception:
            pass
        try:
            snapshot = self.__completion_snapshot_candidate(file_id)
            details["snapshot_candidate_present"] = snapshot is not None
            if snapshot is not None:
                try:
                    updated_at_ns = getattr(snapshot, "updated_at_ns", None)
                    if type(updated_at_ns) is int and updated_at_ns > 0:
                        age_ms = (time.monotonic_ns() - updated_at_ns) // 1_000_000
                        details["snapshot_age_ms"] = max(0, min(age_ms, 2_147_483_647))
                except Exception:
                    pass
        except Exception:
            pass
        try:
            cached_model = self.__cached_model
            if cached_model is not None:
                details["built_model_state"] = self.__state_category(cached_model.get_file(file_id))
        except Exception:
            pass
        try:
            self.__record_lifecycle_persist_breadcrumb_for_file_id(
                "completion_finalized_arbitration", file_id, details,
            )
        except Exception:
            # Diagnostics must never affect the completion or publication path.
            try:
                self.logger.debug("Ignoring lifecycle completion arbitration failure", exc_info=True)
            except Exception:
                pass

    def __completion_snapshot_candidate(
            self, file_id: str,
    ) -> Optional[_RecentLiveTransferSnapshot]:
        """Read one pure-resolved snapshot candidate without judging eligibility."""
        remote = self.__remote_file(file_id)
        local = self.__local_file(file_id)
        root_file_id = self.__resolve_root_file_id(file_id, remote, local)
        for snapshots in (
                self.__recent_live_transfer_snapshots,
                self.__retained_stopped_transfer_snapshots,
        ):
            _, snapshot = self.__resolve_transfer_snapshot(
                snapshots, file_id, root_file_id,
            )
            if snapshot is not None:
                return snapshot
        return None

    @staticmethod
    def __completion_status_state(status: Optional[LftpJobStatus]) -> str:
        if status is None:
            return "absent"
        try:
            if status.state == LftpJobStatus.State.RUNNING:
                return "running"
            if status.state == LftpJobStatus.State.QUEUED:
                return "queued"
        except Exception:
            pass
        return "unknown"

    @staticmethod
    def __completion_file_path(file_id: str) -> tuple[Optional[str], Optional[str]]:
        """Return the local path/pair projection of an existing model id."""
        if not isinstance(file_id, str):
            return None, None
        try:
            parsed = json.loads(file_id)
        except (TypeError, ValueError, json.JSONDecodeError):
            return file_id, None
        if isinstance(parsed, list) and len(parsed) == 2 and \
                isinstance(parsed[0], str) and isinstance(parsed[1], str):
            return parsed[1], parsed[0]
        return file_id, None

    def __completion_status_observations(self, file_id: str) -> dict[str, object]:
        """Capture direct/root status observations without selecting authority."""
        child_path, child_pair_id = self.__completion_file_path(file_id)
        direct_status = self.__lftp_statuses.get(file_id)
        observations: dict[str, object] = {
            "direct_child_status_observed": self.__completion_status_state(direct_status),
        }
        if not isinstance(child_path, str):
            return observations
        for status in self.__lftp_statuses.values():
            if status.file_id == file_id or status.path_pair_id != child_pair_id:
                continue
            root_path = status.name
            if not isinstance(root_path, str) or not child_path.startswith(root_path + os.sep):
                continue
            observations["root_status_observed"] = True
            observations["root_status_state"] = self.__completion_status_state(status)
            child_status_path = "/".join(child_path.split(os.sep)[1:])
            try:
                active_paths = status.get_active_file_transfer_states()
            except Exception:
                continue
            if any(active_name == child_status_path for active_name, _ in active_paths):
                observations["root_status_active_child_match"] = True
                observations["root_status_active_child_state"] = observations["root_status_state"]
            break
        return observations

    def is_stop_resume_trace_enabled(self) -> bool:
        """Expose the current fail-closed diagnostic gate to stream emitters."""
        return self.__is_stop_resume_trace_enabled()

    def set_stop_resume_trace_cycle_context(self, context: Optional[dict[str, object]]) -> None:
        self.__stop_resume_trace_cycle_context = dict(context or {})

    def stop_resume_trace_metadata_for_file(self, model_file: Optional[ModelFile]) -> Optional[dict[str, object]]:
        """Return metadata for active/recent transfer SSE correlation."""
        if model_file is None or not self.__is_stop_resume_trace_enabled("model.lifecycle", "info") or \
                not self.__is_relevant_trace_file(model_file):
            return None
        cycle = self.__stop_resume_trace_cycle_id
        if cycle is None:
            return None
        return {
            "cycle": cycle,
            "corr_id": "stop-resume:{}:{}".format(model_file.file_id, cycle),
            "file_id": model_file.file_id,
            "context": dict(self.__stop_resume_trace_cycle_context),
            "backend_timestamp_ms": int(time.time_ns() / 1_000_000),
        }

    def __is_stop_resume_trace_enabled(
            self, category: str = "model.lifecycle", level: str = "info",
    ) -> bool:
        emitter = self.__stop_resume_trace_breadcrumb
        if emitter is None:
            self.__stop_resume_trace_last_enabled = False
            return False
        try:
            enabled = _breadcrumb_effectively_enabled(emitter, category, level)
        except Exception:
            enabled = False
        if enabled and not self.__stop_resume_trace_last_enabled:
            self.__stop_resume_trace_last_signatures.clear()
        self.__stop_resume_trace_last_enabled = enabled
        return enabled

    def __is_model_presentation_trace_enabled(self) -> bool:
        """Read the presentation category gate without changing trace state."""
        emitter = self.__stop_resume_trace_breadcrumb
        if emitter is None:
            return False
        effective = getattr(emitter, "is_effectively_enabled", None)
        if not callable(effective):
            return False
        try:
            return effective("model.presentation", "info") is True
        except Exception:
            return False

    def __is_model_publication_trace_enabled(self) -> bool:
        """Require an explicit policy rule for bounded per-file diagnostics."""
        emitter = self.__stop_resume_trace_breadcrumb
        if emitter is None:
            enabled = False
        elif not _breadcrumb_effectively_enabled(emitter, "model.publication", "info"):
            enabled = False
        else:
            configured = getattr(emitter, "is_explicitly_configured", None)
            try:
                enabled = callable(configured) and configured("model.publication") is True
            except Exception:
                enabled = False
        if enabled and not self.__model_publication_trace_last_enabled:
            self.__model_publication_trace_epoch += 1
            for signature_key in [
                    key for key in self.__stop_resume_trace_last_signatures
                    if key[1] == "remote_publication"
            ]:
                self.__stop_resume_trace_last_signatures.pop(signature_key, None)
        self.__model_publication_trace_last_enabled = enabled
        return enabled

    @staticmethod
    def __queue_exclusion_mtime_category(
            remote_file: SystemFile, local_file: Optional[SystemFile],
    ) -> str:
        """Classify the mtime comparison used by Queue's exact exclusion gate."""
        if local_file is None or remote_file.is_dir != local_file.is_dir:
            return "missing"
        local_mtime_ns = local_file.mtime_ns
        remote_mtime_ns = remote_file.mtime_ns
        if type(local_mtime_ns) is not int or type(remote_mtime_ns) is not int:
            return "missing"
        if local_mtime_ns == remote_mtime_ns:
            return "exact"
        if local_mtime_ns % 1_000_000_000 == 0 and \
                local_mtime_ns // 1_000_000_000 == remote_mtime_ns // 1_000_000_000:
            return "portable_second_match"
        return "raw_mismatch"

    @staticmethod
    def __queue_exclusion_trace_empty_counts() -> dict[str, int]:
        return {
            "remote_leaf_count": 0,
            "local_leaf_count": 0,
            "remote_only_leaf_count": 0,
            "local_only_leaf_count": 0,
            "staging_sibling_leaf_count": 0,
            "staging_candidate_leaf_count": 0,
            "excluded_leaf_count": 0,
            "rejected_leaf_count": 0,
            "collision_rejected_leaf_count": 0,
            "size_mismatch_leaf_count": 0,
            "type_mismatch_leaf_count": 0,
            "status_sidecar_leaf_count": 0,
        }

    @staticmethod
    def __queue_trace_presence(counts: dict[str, int]) -> dict[str, bool]:
        return {
            "{}_present".format(key.removesuffix("_count")): value > 0
            for key, value in counts.items()
        }

    def __record_queue_exclusion_trace(
            self, file_id: str, details: dict[str, object],
    ) -> None:
        """Emit one bounded, identity-free Queue exclusion decision."""
        if not self.__is_stop_resume_trace_enabled("queue.exclusion", "info"):
            return
        breadcrumb = self.__stop_resume_trace_breadcrumb
        if breadcrumb is None:
            return
        correlation = "fractional-mtime:{}".format(opaque_trace_correlation(file_id))
        try:
            breadcrumb.record(
                "model_builder",
                "queue_exclusion_decision",
                details,
                stage="queue_exclusion",
                event_type="diagnostic",
                category="queue.exclusion",
                level="info",
                corr_id=correlation,
                trace_scope="flow",
            )
        except Exception:
            self.logger.debug("Ignoring Queue exclusion breadcrumb failure", exc_info=True)

    @staticmethod
    def __state_category(model_file: ModelFile) -> str:
        state = getattr(model_file, "state", None)
        name = getattr(state, "name", None)
        return name.lower() if isinstance(name, str) else "unknown"

    @staticmethod
    def __model_presentation_visible_state(model_file: ModelFile) -> str:
        """Mirror the web presentation arbitration for diagnostic comparison."""
        if model_file.local_present and not model_file.remote_has_transferable_content:
            return "local_only"
        has_display_union = model_file.display_size_total is not None and \
            model_file.display_transferred_size is not None
        has_complete_display_union = model_file.display_size_total is not None and \
            model_file.display_transferred_size is not None and \
            model_file.display_size_total > 0 and \
            model_file.display_transferred_size >= model_file.display_size_total
        progress_total = model_file.display_size_total if has_display_union else model_file.remote_size
        progress_transferred = model_file.display_transferred_size \
            if has_display_union else model_file.transferred_size
        has_complete_progress = model_file.complete_local_coverage and \
            (not has_display_union or has_complete_display_union) and \
            not model_file.explicitly_stopped
        has_retained_progress = (
            model_file.remote_has_transferable_content
            and (progress_total or 0) > 0
            and ((progress_transferred or 0) > 0 or (model_file.download_progress or 0) > 0)
        )
        if model_file.state in (ModelFile.State.DEFAULT, ModelFile.State.DOWNLOADED) and \
                model_file.explicitly_stopped and not model_file.final_move_succeeded:
            return "stopped"
        if model_file.state == ModelFile.State.DEFAULT:
            if has_complete_progress:
                return "downloaded"
            if has_retained_progress:
                return "stopped"
        if model_file.state == ModelFile.State.DOWNLOADED and model_file.final_move_succeeded:
            return "move_succeeded"
        return ModelBuilder.__state_category(model_file)

    def __is_mixed_root_trace_enabled(self) -> bool:
        """Read the mixed-root category gate before diagnostic tree work."""
        try:
            return _breadcrumb_effectively_enabled(
                self.__stop_resume_trace_breadcrumb,
                self.__MIXED_ROOT_TRACE_CATEGORY,
                "info",
            )
        except Exception:
            return False

    @staticmethod
    def __mixed_root_type_relation(
            left: Optional[SystemFile], right: Optional[SystemFile],
    ) -> str:
        if left is None or right is None:
            return "unknown"
        return "match" if left.is_dir == right.is_dir else "mismatch"

    @staticmethod
    def __mixed_root_size_relation(
            remote: Optional[SystemFile], local: Optional[SystemFile],
    ) -> str:
        if remote is None or local is None or remote.is_dir != local.is_dir:
            return "unknown"
        if local.size < remote.size:
            return "local_smaller"
        if local.size > remote.size:
            return "local_larger"
        return "equal"

    @staticmethod
    def __mixed_root_coverage_counts(
            remote_file: Optional[SystemFile], local_file: Optional[SystemFile],
    ) -> dict[str, int]:
        """Aggregate mixed-root evidence without retaining child identities."""
        counts = {
            "matched": 0,
            "missing": 0,
            "partial": 0,
            "extra_staging": 0,
            "collision": 0,
            # Internal-only marker; it is removed before the breadcrumb is
            # constructed so the public aggregate remains strictly bounded.
            "_unmatched_collision": 0,
        }

        def increment(key: str, amount: int = 1) -> None:
            counts[key] = min(
                ModelBuilder.__MIXED_ROOT_TRACE_COUNT_MAX,
                counts[key] + amount,
            )

        def visit_unmatched_local(candidate: Optional[SystemFile]) -> None:
            if candidate is None:
                return
            if candidate.has_staging_collision:
                increment("collision")
                increment("_unmatched_collision")
            if candidate.is_staging:
                # Count staging nodes, not only leaves, so an empty staging
                # directory remains observable as an unmatched extra.
                increment("extra_staging")
            for child in candidate.iter_children():
                visit_unmatched_local(child)

        def visit(
                remote: Optional[SystemFile], local: Optional[SystemFile],
        ) -> None:
            if remote is None:
                visit_unmatched_local(local)
                return
            if local is None:
                if remote.is_dir:
                    for child in remote.iter_children():
                        visit(child, None)
                else:
                    increment("missing")
                return
            if remote.is_dir != local.is_dir:
                if remote.is_dir:
                    for child in remote.iter_children():
                        visit(child, None)
                else:
                    increment("partial")
                visit_unmatched_local(local)
                return
            if not remote.is_dir:
                if local.size >= remote.size:
                    increment("matched")
                else:
                    increment("partial")
                return

            remote_children = {child.name: child for child in remote.iter_children()}
            local_children = {child.name: child for child in local.iter_children()}
            for child in remote_children.values():
                visit(child, local_children.get(child.name))
            for name, child in local_children.items():
                if name not in remote_children:
                    visit_unmatched_local(child)

        visit(remote_file, local_file)
        return counts

    def __mixed_root_freshness(
            self,
            remote: Optional[SystemFile],
            local: Optional[SystemFile],
            status: Optional[LftpJobStatus] = None,
    ) -> dict[str, object]:
        path_pair_id = remote.path_pair_id if remote is not None else \
            local.path_pair_id if local is not None else \
            getattr(status, "path_pair_id", None) if status is not None else None
        inventory = self.__local_library_inventory_by_pair.get(path_pair_id)
        inventory_state = getattr(inventory, "state", None)
        return {
            "scan": "unknown" if local is None else
                "staging" if local.is_staging else "authoritative",
            "inventory": inventory_state if isinstance(inventory_state, str) else "unknown",
            "scope": "path_pair" if path_pair_id is not None else "unknown",
        }

    def __mixed_root_type_relations(
            self,
            remote: Optional[SystemFile],
            local: Optional[SystemFile],
            status: Optional[LftpJobStatus],
    ) -> dict[str, str]:
        status_is_dir: Optional[bool] = None
        if status is not None:
            try:
                status_is_dir = status.type == LftpJobStatus.Type.MIRROR
            except (AttributeError, TypeError):
                status_is_dir = None
        return {
            "root_local": self.__mixed_root_type_relation(remote, local),
            "root_status": "unknown" if remote is None or status_is_dir is None else
                "match" if remote.is_dir == status_is_dir else "mismatch",
            "local_status": "unknown" if local is None or status_is_dir is None else
                "match" if local.is_dir == status_is_dir else "mismatch",
        }

    def __mixed_root_reason(
            self,
            decision_kind: str,
            outcome: bool,
            remote: Optional[SystemFile],
            local: Optional[SystemFile],
            status: Optional[LftpJobStatus],
            counts: dict[str, int],
            type_relations: dict[str, str],
            promotion_reason: Optional[str] = None,
            unmatched_collision: bool = False,
    ) -> str:
        if decision_kind == "promotion" and not outcome and promotion_reason is not None and \
                promotion_reason.startswith("queued"):
            return promotion_reason
        if decision_kind == "promotion" and not outcome and promotion_reason == "explicit_stop":
            return promotion_reason
        if remote is None:
            return "remote_absent"
        if local is None:
            return "local_absent"
        if any(value == "mismatch" for value in type_relations.values()):
            return "type_mismatch"
        if unmatched_collision:
            return "unmatched_collision"
        if counts["collision"]:
            return "collision"
        if counts["partial"]:
            return "partial"
        if counts["missing"]:
            return "missing"
        if counts["extra_staging"]:
            return "extra_staging"
        if outcome:
            return "complete"
        if decision_kind == "promotion" and promotion_reason is not None:
            return promotion_reason
        if status is not None and decision_kind == "promotion":
            return "promotion_rejected"
        return "coverage_incomplete"

    def __record_mixed_root_decision(
            self,
            file_id: str,
            decision_kind: str,
            outcome: bool,
            remote: Optional[SystemFile],
            local: Optional[SystemFile],
            status: Optional[LftpJobStatus],
            promotion_reason: Optional[str] = None,
    ) -> None:
        """Emit one bounded aggregate mixed-root decision when useful."""
        if not self.__is_mixed_root_trace_enabled():
            return
        try:
            counts = self.__mixed_root_coverage_counts(remote, local)
            unmatched_collision = counts.pop("_unmatched_collision", 0) > 0
            type_relations = self.__mixed_root_type_relations(remote, local, status)
            if decision_kind == "promotion" and not outcome and promotion_reason == "queued":
                status_state = getattr(status, "state", None) if status is not None else None
                promotion_reason = "queued_status" if status_state == LftpJobStatus.State.QUEUED \
                    else "queued_without_status" if status is None else "queued"
            reason = self.__mixed_root_reason(
                decision_kind,
                outcome,
                remote,
                local,
                status,
                counts,
                type_relations,
                promotion_reason,
                unmatched_collision,
            )
            stage = "mixed_root_{}".format(decision_kind)
            correlation = opaque_trace_correlation(file_id)
            freshness = self.__mixed_root_freshness(remote, local, status)
            path_pair_id = remote.path_pair_id if remote is not None else \
                local.path_pair_id if local is not None else \
                getattr(status, "path_pair_id", None) if status is not None else None
            inventory = self.__local_library_inventory_by_pair.get(path_pair_id)
            details: dict[str, object] = {
                "schema": self.__MIXED_ROOT_TRACE_SCHEMA,
                "version": 1,
                "decision_kind": decision_kind,
                "outcome": "accepted" if outcome else "rejected",
                "reason": reason,
                "presence": {
                    "root": remote is not None,
                    "local": local is not None,
                    "status": status is not None,
                },
                "type_relation": type_relations,
                "freshness": freshness,
                "counts": counts,
                "size_relation": self.__mixed_root_size_relation(remote, local),
                "scope": freshness["scope"],
                "versions": {
                    "model": "unknown",
                    "inventory": self.__local_library_inventory_revision
                    if inventory is not None else "unknown",
                    "cycle": self.__stop_resume_trace_cycle_id
                    if self.__stop_resume_trace_cycle_id is not None else "unknown",
                },
            }
            # Context/version fields are useful evidence but must not turn a
            # stable decision into a new event on every scan cycle.
            decision_signature = json.dumps({
                "decision_kind": decision_kind,
                "outcome": details["outcome"],
                "reason": reason,
                "presence": details["presence"],
                "type_relation": type_relations,
                "counts": counts,
                "size_relation": details["size_relation"],
            }, sort_keys=True, separators=(",", ":"))
            signature_key = ("mixed-root:" + correlation, stage)
            previous = self.__stop_resume_trace_last_signatures.get(signature_key)
            unchanged_retained = previous == "retained:" + decision_signature
            changed_result = previous is not None and not unchanged_retained
            if outcome and not changed_result:
                self.__remember_trace_signature(signature_key, decision_signature, True)
                return

            breadcrumb = self.__stop_resume_trace_breadcrumb
            if breadcrumb is None or not callable(getattr(breadcrumb, "record", None)):
                self.__remember_trace_signature(signature_key, decision_signature, True)
                return
            record_outcome = breadcrumb.record(
                "model_builder",
                "mixed_root_decision",
                details,
                stage=stage,
                event_type="diagnostic",
                category=self.__MIXED_ROOT_TRACE_CATEGORY,
                level="info",
                corr_id=correlation,
                trace_scope="aggregate",
                # Include the opaque root and stage so a different root or
                # decision stage cannot coalesce this evidence accidentally.
                _coalesce_key=opaque_trace_correlation(
                    "{}|{}|{}".format(correlation, stage, decision_signature),
                ),
            )
            self.__remember_trace_signature(
                signature_key,
                decision_signature,
                record_outcome == "retained",
            )
        except Exception:
            self.logger.debug("Ignoring mixed-root breadcrumb failure", exc_info=True)

    def __record_model_presentation_anomaly(self, model_file: ModelFile) -> None:
        """Emit identity-free evidence for a raw/visible or root/child split."""
        if not self.__is_model_presentation_trace_enabled():
            return

        child_counts = {
            "total": 0,
            "remote_only": 0,
            "local_only": 0,
            "both": 0,
            "downloaded_presentation": 0,
            "local_only_presentation": 0,
        }
        root_remote_present = bool(model_file.remote_present)
        root_local_present = bool(model_file.local_present)
        child_presence_split = False
        max_children = self.__MODEL_PRESENTATION_TRACE_COUNT_MAX
        for index, child in enumerate(model_file.iter_children()):
            if index >= max_children:
                break
            child_counts["total"] += 1
            child_remote_present = bool(child.remote_present)
            child_local_present = bool(child.local_present)
            if child_remote_present and child_local_present:
                child_counts["both"] += 1
            elif child_remote_present:
                child_counts["remote_only"] += 1
            elif child_local_present:
                child_counts["local_only"] += 1
            child_presence_split |= (
                child_remote_present != root_remote_present or
                child_local_present != root_local_present
            )
            child_visible_state = self.__model_presentation_visible_state(child)
            if child_visible_state == "downloaded":
                child_counts["downloaded_presentation"] += 1
            elif child_visible_state == "local_only":
                child_counts["local_only_presentation"] += 1

        derived_visible_state = self.__model_presentation_visible_state(model_file)
        raw_state = self.__state_category(model_file)
        if raw_state == derived_visible_state and not child_presence_split:
            return

        details: dict[str, object] = {
            "schema": self.__MODEL_PRESENTATION_TRACE_SCHEMA,
            "version": 1,
            "raw_state": raw_state,
            "derived_visible_state": derived_visible_state,
            "presence": {
                "remote_present": root_remote_present,
                "local_present": root_local_present,
                "root_child_split": child_presence_split,
            },
            "transferable": bool(model_file.remote_has_transferable_content),
            "coverage": bool(model_file.complete_local_coverage),
            "stopped": bool(model_file.explicitly_stopped),
            "child_counts": child_counts,
        }
        try:
            breadcrumb = self.__stop_resume_trace_breadcrumb
            if breadcrumb is not None:
                breadcrumb.record(
                    "model_builder",
                    "model_presentation_anomaly",
                    details,
                    stage="model_presentation",
                    event_type="diagnostic",
                    category="model.presentation",
                    level="info",
                    corr_id=opaque_trace_correlation(model_file.file_id),
                    trace_scope="flow",
                )
        except Exception:
            self.logger.debug("Ignoring model presentation breadcrumb failure", exc_info=True)

    @staticmethod
    def __root_trace_coverage_categories(
            remote_file: Optional[SystemFile], local_file: Optional[SystemFile],
    ) -> dict[str, int]:
        """Summarize root coverage without retaining names or file identities."""
        counts = {
            "remote_leaf_count": 0,
            "covered_remote_leaf_count": 0,
            "collision_node_count": 0,
            "unmatched_staging_leaf_count": 0,
            "type_mismatch_count": 0,
        }

        def staging_leaf_count(candidate: Optional[SystemFile]) -> int:
            if candidate is None or not ModelBuilder.__has_staging_descendant(candidate):
                return 0
            if not candidate.is_dir:
                return 1 if candidate.is_staging else 0
            children = tuple(candidate.iter_children())
            if not children:
                return 1 if candidate.is_staging else 0
            return sum(staging_leaf_count(child) for child in children)

        def visit(
                remote: Optional[SystemFile], local: Optional[SystemFile],
                ancestor_has_collision: bool = False,
        ) -> None:
            if local is not None and local.has_staging_collision:
                counts["collision_node_count"] += 1
            has_collision = ancestor_has_collision or bool(
                getattr(local, "has_staging_collision", False)
            )
            if remote is None:
                counts["unmatched_staging_leaf_count"] += staging_leaf_count(local)
                return
            if not remote.is_dir:
                counts["remote_leaf_count"] += 1
                if local is not None and remote.is_dir == local.is_dir and \
                        not has_collision and local.size >= remote.size:
                    counts["covered_remote_leaf_count"] += 1
                if local is not None and remote.is_dir != local.is_dir:
                    counts["type_mismatch_count"] += 1
                return
            if local is None:
                for child in remote.iter_children():
                    visit(child, None, has_collision)
                return
            if remote.is_dir != local.is_dir:
                counts["type_mismatch_count"] += 1
                for child in remote.iter_children():
                    visit(child, None, has_collision)
                counts["unmatched_staging_leaf_count"] += staging_leaf_count(local)
                return

            remote_children = {child.name: child for child in remote.iter_children()}
            local_children = {child.name: child for child in local.iter_children()}
            for child in remote_children.values():
                visit(child, local_children.get(child.name), has_collision)
            for name, child in local_children.items():
                if name not in remote_children:
                    counts["unmatched_staging_leaf_count"] += staging_leaf_count(child)

        visit(remote_file, local_file)
        return counts

    @staticmethod
    def __root_trace_reason(
            remote_present: bool, local_present: bool, type_mismatch: bool,
            presentation_coverage: bool, strict_lifecycle_proof: bool,
            explicit_stop: bool, marker_present: bool, move_failed: bool,
            transfer_hint_present: bool,
            collision_count: int, unmatched_staging_count: int,
    ) -> str:
        """Return a bounded reason enum for a default-root diagnostic."""
        if type_mismatch:
            return "type_mismatch"
        if not remote_present:
            return "remote_absent"
        if not local_present:
            return "local_absent"
        if explicit_stop:
            return "explicit_stop"
        if move_failed:
            return "move_failed"
        if collision_count:
            return "staging_collision"
        if unmatched_staging_count:
            return "unmatched_staging"
        if not presentation_coverage:
            return "presentation_coverage_incomplete"
        if not strict_lifecycle_proof:
            return "strict_lifecycle_unproven"
        if marker_present:
            return "lifecycle_marker"
        if transfer_hint_present:
            return "transfer_hint"
        return "ordinary_default"

    def __record_root_default_decision(
            self,
            file_id: str,
            remote: Optional[SystemFile],
            local: Optional[SystemFile],
            status: Optional[LftpJobStatus],
            is_stopped: bool,
            presentation_coverage: bool,
            strict_lifecycle_proof: bool,
            transfer_hint_present: bool,
            root_state: str,
    ) -> None:
        """Emit bounded, private evidence for an ordinary root decision."""
        if not self.__is_stop_resume_trace_enabled("queue.exclusion", "info"):
            return
        coverage = self.__root_trace_coverage_categories(remote, local)
        marker_present = (
            file_id in (self.__downloaded_files or set()) or
            file_id in self.__final_move_succeeded_files or
            file_id in self.__extracted_files or
            file_id in self.__move_failed_files
        )
        move_failed = root_state == "move_failed" or file_id in self.__move_failed_files
        remote_present = remote is not None
        local_present = local is not None
        type_mismatch = coverage["type_mismatch_count"] > 0 or (
            remote is not None and local is not None and remote.is_dir != local.is_dir
        ) or (
            status is not None and remote is not None and
            (status.type == LftpJobStatus.Type.MIRROR) != remote.is_dir
        ) or (
            status is not None and local is not None and
            (status.type == LftpJobStatus.Type.MIRROR) != local.is_dir
        )
        collision_count = coverage["collision_node_count"]
        unmatched_staging_count = coverage["unmatched_staging_leaf_count"]
        reason = self.__root_trace_reason(
            remote_present,
            local_present,
            type_mismatch,
            presentation_coverage,
            strict_lifecycle_proof,
            is_stopped,
            marker_present,
            move_failed,
            transfer_hint_present,
            collision_count,
            unmatched_staging_count,
        )
        correlation = opaque_trace_correlation(file_id)
        details: dict[str, object] = {
            "schema": "model_builder.root_default_decision.v2",
            "reason": reason,
            "presence": {
                "remote": remote_present,
                "local": local_present,
                "status": status is not None,
            },
            "type": {
                "mismatch": type_mismatch,
            },
            "coverage": {
                "presentation": presentation_coverage,
                "effective_tree_proof": strict_lifecycle_proof,
                "remote_leaves_present": coverage["remote_leaf_count"] > 0,
                "covered_remote_leaves_present": coverage["covered_remote_leaf_count"] > 0,
            },
            "lifecycle": {
                "explicit_stop": is_stopped,
                "marker_present": marker_present,
                "move_failed": move_failed,
                "transfer_hint_present": transfer_hint_present,
            },
            "staging": {
                "collision": collision_count > 0,
                "unmatched": unmatched_staging_count > 0,
            },
            "root_state": root_state,
        }
        try:
            breadcrumb = self.__stop_resume_trace_breadcrumb
            if breadcrumb is not None:
                breadcrumb.record(
                    "model_builder",
                    "root_default_decision",
                    details,
                    stage="model_root_default_decision",
                    event_type="diagnostic",
                    category="queue.exclusion",
                    level="info",
                    corr_id=correlation,
                    trace_scope="flow",
                )
        except Exception:
            self.logger.debug("Ignoring root default decision breadcrumb failure", exc_info=True)

    def __record_lifecycle_persist_breadcrumb(
            self, event: str, model_file: ModelFile, details: dict[str, object],
    ) -> None:
        """Emit deduplicated generic persist-arbitration evidence under the shared gate."""
        self.__record_lifecycle_persist_breadcrumb_for_file_id(event, model_file.file_id, details)

    @staticmethod
    def __lifecycle_trace_coalesce_key(
            event: str, stage: str, file_id: str, details: dict[str, object],
    ) -> str:
        """Create a private semantic key without retaining any source identity."""
        payload = {
            "event": event,
            "stage": stage,
            "corr_id": opaque_trace_correlation(file_id),
            "details": details,
        }
        return opaque_trace_correlation(json.dumps(payload, sort_keys=True, default=str))

    def __record_lifecycle_persist_breadcrumb_for_file_id(
            self, event: str, file_id: str, details: dict[str, object],
    ) -> None:
        """Retain a subject's opaque correlation even when a candidate lost it."""
        if not self.__is_stop_resume_trace_enabled("lifecycle.persist", "info"):
            return
        try:
            signature_details = details
            if event in ("model_candidate", "model_live_publication"):
                signature_details = {
                    key: value for key, value in details.items()
                    if key not in ("candidate_version", "live_version")
                }
            signature = json.dumps(signature_details, sort_keys=True, default=str)
            signature_key = (file_id, event)
            if self.__stop_resume_trace_last_signatures.get(signature_key) == "retained:" + signature:
                self.__stop_resume_trace_last_signatures.move_to_end(signature_key)
                return
            breadcrumb = self.__stop_resume_trace_breadcrumb
            if breadcrumb is not None:
                outcome = breadcrumb.record(
                    "model_builder", event, {**details, "monotonic_ms": int(time.monotonic_ns() / 1_000_000)},
                    stage="persist_authority", event_type="diagnostic",
                    category="lifecycle.persist", level="info",
                    corr_id=opaque_trace_correlation(file_id), trace_scope="flow",
                    _coalesce_key=self.__lifecycle_trace_coalesce_key(
                        event, "persist_authority", file_id, signature_details,
                    ),
                )
                # Enqueued signatures are bounded bookkeeping only; they are
                # never used to suppress retry. The collector coalesces them
                # using the private opaque key above.
                self.__remember_trace_signature(signature_key, signature, outcome == "retained")
                return
            self.__remember_trace_signature(signature_key, signature, True)
        except Exception:
            self.logger.debug("Ignoring lifecycle persist breadcrumb failure", exc_info=True)

    def __is_target_archive_trace_enabled(self) -> bool:
        return self.__target_archive_trace_file_id is not None

    @staticmethod
    def __extract_trace_selector_name(identifier: Optional[str]) -> Optional[str]:
        if identifier is None:
            return None
        try:
            parsed_identifier = json.loads(identifier)
        except (TypeError, ValueError, json.JSONDecodeError):
            return identifier
        if isinstance(parsed_identifier, list) and len(parsed_identifier) == 2 and \
                isinstance(parsed_identifier[1], str):
            return parsed_identifier[1]
        return identifier

    def __trace_target_archive_selector_matches_model_file(self, model_file: ModelFile, root_file_id: str) -> bool:
        if not self.__is_target_archive_trace_enabled():
            return False
        if self.__target_archive_trace_file_id == model_file.file_id:
            return True
        if model_file.file_id != root_file_id:
            return False
        selector_name = self.__extract_trace_selector_name(self.__target_archive_trace_file_id)
        return selector_name == model_file.name

    def __is_relevant_trace_file(self, model_file: ModelFile, is_stopped: Optional[bool] = None) -> bool:
        """Keep tracing focused on transfer state, not every scanned file."""
        if model_file.file_id in self.__recent_live_transfer_snapshots or \
                model_file.file_id in self.__retained_stopped_transfer_snapshots:
            return True
        # A live LFTP root can reconcile to a terminal model state before its
        # transfer snapshot is evicted.  Keep that canonical status membership
        # traceable without treating every active-scan child as a transfer.
        if model_file.file_id in self.__lftp_statuses:
            return True
        if is_stopped is None:
            is_stopped = self.__is_stopped_file(model_file.file_id)
        if is_stopped:
            return True
        return model_file.state in (ModelFile.State.QUEUED, ModelFile.State.DOWNLOADING)

    @staticmethod
    def __summarize_target_archive_source(arbitration_source: str,
                                          model_file: ModelFile,
                                          local: Optional[SystemFile],
                                          transfer_state: Optional[_TransferState]) -> str:
        if arbitration_source in (
            "recent_live_snapshot",
            "live_status",
        ):
            return "live_transfer"
        if arbitration_source in (
            "retained_recent_live_snapshot",
            "retained_stopped_snapshot",
            "retained_stopped_snapshot_from_live_status",
            "retained_stopped_snapshot_without_live_progress",
            "live_status_coalesced_with_retained_floor",
        ):
            return "retained_snapshot"
        if arbitration_source == "staging_completion_without_live_status":
            return "staging_only"
        if arbitration_source == "suppressed_by_authoritative_local_completion":
            return "authoritative_local"
        if model_file.state == ModelFile.State.EXTRACTED:
            return "persisted_extracted"
        if model_file.state == ModelFile.State.DOWNLOADED:
            return "persisted_downloaded"
        if ModelBuilder.__is_authoritative_local_file(local):
            return "authoritative_local"
        if transfer_state is not None:
            return "live_transfer"
        return "scan_only"

    def __trace_target_archive_event(self, event: str, payload: dict[str, object]) -> None:
        if not self.__is_target_archive_trace_enabled():
            return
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

    def __trace_target_archive_arbitration(self,
                                           model_file: ModelFile,
                                           root_file_id: str,
                                           is_stopped: bool,
                                           remote_present: bool,
                                           local_present: bool,
                                           local: Optional[SystemFile],
                                           active_present: bool,
                                           local_freshness: str,
                                           status: Optional[LftpJobStatus],
                                           transfer_state: Optional[_TransferState],
                                           arbitration_source: str) -> None:
        if not self.__trace_target_archive_selector_matches_model_file(model_file, root_file_id):
            return

        self.__trace_target_archive_event("arbitration", {
            "model_source": "rebuilt",
            "source_kind": ModelBuilder.__summarize_target_archive_source(
                arbitration_source,
                model_file,
                local,
                transfer_state,
            ),
            "local_freshness": local_freshness,
            "resolved_identity": {
                "file_id": model_file.file_id,
                "root_file_id": root_file_id,
                "path_pair_id": model_file.path_pair_id,
                "path_pair_name": model_file.path_pair_name,
            },
            "markers": {
                "downloaded": self.__model_file_matches_persisted_name(model_file, self.__downloaded_files),
                "extracted": self.__model_file_matches_persisted_name(model_file, self.__extracted_files),
                "stopped": is_stopped,
            },
            "raw_lftp_status": {
                "state": ModelBuilder.__enum_name(status.state) if status is not None else None,
                "job_id": status.id if status is not None else None,
                "file_id": status.file_id if status is not None else None,
                "transfer": ModelBuilder.__summarize_transfer_state(transfer_state),
            },
            "matched_local": {
                "name": local.name if local is not None else None,
                "path": self.__resolve_local_disk_path(model_file, local),
            },
            "local_data_role": ModelBuilder.__summarize_local_data_role(
                model_file,
                local,
                transfer_state,
                arbitration_source,
            ),
            "local_size_apparent": local.size if local is not None else None,
            "local_size_allocated": self.__get_allocated_local_size(model_file, local),
            "presence": {
                "remote": remote_present,
                "local": local_present,
                "active": active_present,
                "live_transfer": transfer_state is not None,
            },
            "arbitration_source": arbitration_source,
            "final_model": ModelBuilder.__summarize_rendered_model(model_file),
        })

    def begin_stop_resume_trace_cycle(self, cycle_id: int) -> None:
        self.__stop_resume_trace_cycle_id = cycle_id
        self.__stop_resume_trace_cycle_context = {}

    def finish_stop_resume_trace_cycle(self, model: Model, build_triggered: bool) -> None:
        if not self.__is_stop_resume_trace_enabled() or build_triggered:
            return
        # Every relevant trace subject is already owned by one of these
        # runtime sets. Walking the complete model here made a no-rebuild
        # breadcrumb cycle O(all scanned roots) even when no transfer existed.
        candidate_file_ids = set(self.__recent_live_transfer_snapshots)
        candidate_file_ids.update(self.__retained_stopped_transfer_snapshots)
        candidate_file_ids.update(self.__lftp_statuses)
        candidate_file_ids.update(self.__stopped_files)
        candidate_file_ids.update(self.__active_file_ids)
        for file_id in candidate_file_ids:
            try:
                model_file = model.get_file(file_id)
            except ModelError:
                continue
            if not self.__is_relevant_trace_file(model_file):
                continue
            self.__trace_cycle_event("no_rebuild", {
                "model_source": "cached",
                "file_id": model_file.file_id,
                "final_model": self.__summarize_rendered_model(model_file),
                "update_context": dict(self.__stop_resume_trace_cycle_context),
            })

    @staticmethod
    def __root_file_id(name: str, path_pair_id: Optional[str]) -> str:
        return ModelFile.build_file_id(name, path_pair_id)

    def __nested_lftp_status_root_file_id(
            self,
            status: LftpJobStatus,
            remote_files: Optional[dict[str, SystemFile]] = None,
    ) -> Optional[str]:
        """Return the one remote directory owning an exact nested PGET status.

        LFTP can report a PGET subject by canonical root-relative name rather
        than by the directory job's root.  Accept only a slash-delimited path
        that resolves to one known remote leaf in the same Path Pair; all
        ambiguous or malformed identities remain ordinary status-only roots.
        """
        if status.type not in (LftpJobStatus.Type.PGET, LftpJobStatus.Type.GET) or "/" not in status.name or \
                "\\" in status.name:
            return None
        parts = status.name.split("/")
        if any(not part for part in parts):
            return None
        candidates: list[str] = []
        for root_file_id, remote_root in (remote_files or self.__remote_files()).items():
            if not remote_root.is_dir or remote_root.name != parts[0] or \
                    remote_root.path_pair_id != status.path_pair_id:
                continue
            child = remote_root
            for part in parts[1:]:
                child = next((candidate for candidate in child.iter_children() if candidate.name == part), None)
                if child is None:
                    break
            if child is not None and not child.is_dir:
                candidates.append(root_file_id)
        return candidates[0] if len(candidates) == 1 else None

    def set_current_child_ownership(self, file_ids: set[str]) -> None:
        """Publish only changed ancestor membership as presentation evidence."""
        self.__current_child_ownership = set(file_ids)
        directories: set[str] = set()
        for file_id in file_ids:
            status = self.__lftp_statuses.get(file_id)
            if status is None or status.state != LftpJobStatus.State.RUNNING or \
                    status.type not in (LftpJobStatus.Type.GET, LftpJobStatus.Type.PGET) or \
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

    def __nested_active_file_root_file_id(
            self,
            active_file: SystemFile,
            remote_files: Optional[dict[str, SystemFile]] = None,
    ) -> Optional[str]:
        """Return the remote root owning one canonical active-scan leaf.

        Recovery can hand ActiveScanner a leaf as a canonical root-relative
        name.  It is still staging evidence for that exact rendered child,
        not a second local-only model root.  Resolve only exact, safe leaf
        identities in the same Path Pair; all other active roots retain their
        existing rendering behavior.
        """
        if active_file.is_dir or "/" not in active_file.name or "\\" in active_file.name:
            return None
        parts = active_file.name.split("/")
        if any(not part for part in parts):
            return None
        candidates: list[str] = []
        for root_file_id, remote_root in (remote_files or self.__remote_files()).items():
            if not remote_root.is_dir or remote_root.name != parts[0] or \
                    remote_root.path_pair_id != active_file.path_pair_id:
                continue
            child = remote_root
            for part in parts[1:]:
                child = next((candidate for candidate in child.iter_children() if candidate.name == part), None)
                if child is None:
                    break
            if child is not None and not child.is_dir:
                candidates.append(root_file_id)
        return candidates[0] if len(candidates) == 1 else None

    @staticmethod
    def __model_file_matches_persisted_name(model_file: ModelFile, persisted_names: Optional[set[str]]) -> bool:
        if persisted_names is None:
            return False
        if model_file.file_id in persisted_names:
            return True
        return False

    @staticmethod
    def __extract_status_key(status: ExtractStatus) -> str:
        if status.file_id is not None:
            return status.file_id
        return ModelFile.build_file_id(status.name, status.path_pair_id)

    @staticmethod
    def __candidate_stopped_file_ids(file_id: Optional[str],
                                     remote: Optional[SystemFile] = None,
                                     local: Optional[SystemFile] = None,
                                     status: Optional[LftpJobStatus] = None) -> set[str]:
        candidate_ids: set[str] = set()
        if file_id is not None:
            candidate_ids.add(file_id)

        path_pair_id = remote.path_pair_id if remote and remote.path_pair_id is not None else \
            local.path_pair_id if local and local.path_pair_id is not None else \
            status.path_pair_id if status and status.path_pair_id is not None else None
        if path_pair_id is None:
            return candidate_ids

        full_path = status.name if status is not None else \
            remote.name if remote is not None else \
            local.name if local is not None else None
        if full_path is None:
            return candidate_ids

        candidate_ids.add(ModelFile.build_file_id(full_path, path_pair_id))
        return candidate_ids

    def __is_stopped_file(self,
                          file_id: str,
                          remote: Optional[SystemFile] = None,
                          local: Optional[SystemFile] = None,
                          status: Optional[LftpJobStatus] = None) -> bool:
        if any(candidate_id in self.__stopped_files for candidate_id in
               self.__candidate_stopped_file_ids(file_id, remote, local, status)):
            return True
        if remote is None:
            remote = self.__remote_file(file_id)
        if local is None:
            local = self.__local_file(file_id)
        if remote is None and local is None and status is None:
            status = self.__lftp_statuses.get(file_id)
        if status is not None and status.name in self.__stopped_files:
            return True
        return (remote is not None and remote.name in self.__stopped_files) or \
               (local is not None and local.name in self.__stopped_files)

    @staticmethod
    def __apply_path_pair_metadata(
        model_file: ModelFile, path_pair_id: Optional[str], path_pair_name: Optional[str]
    ) -> None:
        model_file.path_pair_id = path_pair_id
        model_file.path_pair_name = path_pair_name

    @staticmethod
    def __enum_name(value: Optional[Enum]) -> Optional[str]:
        return value.name if value is not None else None

    @staticmethod
    def __collect_active_file_ids(system_file: SystemFile,
                                  file_ids: set[str],
                                  parent_path: Optional[str] = None,
                                  path_pair_id: Optional[str] = None) -> None:
        current_path = system_file.name if parent_path is None else os.path.join(parent_path, system_file.name)
        effective_path_pair_id = system_file.path_pair_id if system_file.path_pair_id is not None else path_pair_id
        file_ids.add(ModelFile.build_file_id(current_path, effective_path_pair_id))
        for child in system_file.iter_children():
            ModelBuilder.__collect_active_file_ids(child, file_ids, current_path, effective_path_pair_id)

    @staticmethod
    def __summarize_transfer_state(
        transfer_state: Optional[_TransferState]
    ) -> Optional[dict[str, object]]:
        if transfer_state is None:
            return None
        return {
            "size_local": transfer_state.size_local,
            "size_remote": transfer_state.size_remote,
            "percent_local": transfer_state.percent_local,
            "speed": transfer_state.speed,
            "eta": transfer_state.eta,
        }

    @staticmethod
    def __summarize_rendered_model(model_file: Optional[ModelFile]) -> Optional[dict[str, object]]:
        if model_file is None:
            return None
        return {
            "state": ModelBuilder.__enum_name(model_file.state),
            "transferred_size": model_file.transferred_size,
            "download_progress": model_file.download_progress,
            "downloading_speed": model_file.downloading_speed,
            "eta": model_file.eta,
        }

    @staticmethod
    def __summarize_local_freshness(local_file: Optional[SystemFile]) -> str:
        if local_file is None:
            return "missing"
        return "staging" if getattr(local_file, "is_staging", False) else "authoritative"

    @staticmethod
    def __summarize_local_data_role(model_file: Optional[ModelFile],
                                    local_file: Optional[SystemFile],
                                    transfer_state: Optional[_TransferState],
                                    arbitration_source: str) -> Optional[str]:
        if local_file is None or model_file is None:
            return None
        if arbitration_source in (
            "suppressed_by_authoritative_local_completion",
            "suppressed_by_staging_completion_after_live_status_lost",
            "staging_completion_without_live_status",
        ):
            return "completion"
        if ModelBuilder.__is_authoritative_local_file(local_file) and \
                transfer_state is None and \
                model_file.transferred_size is not None and \
                model_file.transferred_size == local_file.size and \
                model_file.state != ModelFile.State.DOWNLOADED:
            return "progress"
        return "presence"

    @staticmethod
    def __is_stoppable_model_file(model_file: ModelFile,
                                  local_file: Optional[SystemFile],
                                  current_transfer_state: Optional[_TransferState],
                                  status: Optional[LftpJobStatus] = None) -> bool:
        if model_file.state == ModelFile.State.QUEUED:
            return True
        if model_file.state != ModelFile.State.DOWNLOADING:
            return False
        if current_transfer_state is None:
            return False
        if model_file.is_dir:
            return True
        # Parallel pget continuation needs its segment sidecar to stop safely.
        # A single-stream GET continuation has no map by design, but a parsed
        # authoritative running GET status identifies that narrower safe case.
        return (local_file is not None and getattr(local_file, "status_sidecar_ready", False)) or \
            (status is not None and status.state == LftpJobStatus.State.RUNNING and
             status.type == getattr(LftpJobStatus.Type, "GET", None))

    def set_local_root_paths(self,
                             local_root_paths: Dict[Optional[str], str],
                             local_staging_paths: Optional[Dict[Optional[str], str]] = None) -> None:
        next_local_root_paths = {path_pair_id: path for path_pair_id, path in local_root_paths.items() if path}
        next_local_staging_paths = {
            path_pair_id: path for path_pair_id, path in (local_staging_paths or {}).items() if path
        }
        if next_local_root_paths != self.__local_root_paths or next_local_staging_paths != self.__local_staging_paths:
            for file_id in tuple(self.__startup_folder_progress):
                pair_id = self.__file_id_path_pair_id(file_id)
                if next_local_root_paths.get(pair_id) != self.__local_root_paths.get(pair_id) or \
                        next_local_staging_paths.get(pair_id) != self.__local_staging_paths.get(pair_id):
                    self.clear_startup_folder_progress(file_id)
            self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_LOCAL_ROOT_PATHS)
            self.__verified_mirror_final_views.clear()
            self.__verified_staged_placement_views.clear()
        self.__local_root_paths = next_local_root_paths
        self.__local_staging_paths = next_local_staging_paths
        self.__refresh_local_root_name_counts()

    def __resolve_local_disk_path(self,
                                  model_file: ModelFile,
                                  local_file: Optional[SystemFile]) -> Optional[str]:
        if local_file is None:
            return None
        root_paths = self.__local_staging_paths if getattr(local_file, "is_staging", False) else self.__local_root_paths
        resolved_root = root_paths.get(model_file.path_pair_id)
        if resolved_root is None:
            return None
        return os.path.join(resolved_root, model_file.full_path)

    def __resolve_normalized_local_root_path(self,
                                             local_file: Optional[SystemFile],
                                             path_pair_id: Optional[str]) -> Optional[str]:
        if local_file is not None and getattr(local_file, "is_staging", False):
            return None
        resolved_root = self.__local_root_paths.get(path_pair_id)
        if resolved_root is None:
            return None
        return os.path.normcase(os.path.normpath(resolved_root.replace("\\", "/")))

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

    @staticmethod
    def __summarize_snapshot_source(arbitration_source: str) -> str:
        if arbitration_source == "recent_live_snapshot":
            return "recent_live_snapshot"
        if arbitration_source == "retained_recent_live_snapshot":
            return "retained_recent_live_snapshot"
        if arbitration_source in (
            "retained_stopped_snapshot",
            "retained_stopped_snapshot_from_live_status",
            "retained_stopped_snapshot_without_live_progress",
            "live_status_coalesced_with_retained_floor",
        ):
            return "retained_stopped_snapshot"
        return "none"

    def __trace_cycle_event(self, event: str, payload: dict[str, object]) -> None:
        if not self.__is_stop_resume_trace_enabled():
            return
        resolved_identity = payload.get("resolved_identity")
        resolved_identity_dict = cast(Dict[object, object], resolved_identity) \
            if isinstance(resolved_identity, dict) else None
        file_id_value = payload.get("file_id")
        if not isinstance(file_id_value, str) and resolved_identity_dict is not None:
            file_id_value = resolved_identity_dict.get("file_id")
        file_id = file_id_value if isinstance(file_id_value, str) else None
        if file_id is None:
            return
        trace_payload: dict[str, object] = {
            "cycle": self.__stop_resume_trace_cycle_id,
            "event": event,
            "context": dict(self.__stop_resume_trace_cycle_context),
        }
        trace_payload.update(payload)
        signature_payload = dict(trace_payload)
        signature_payload.pop("cycle", None)
        try:
            signature = json.dumps(signature_payload, sort_keys=True, default=str)
        except Exception:
            signature = repr(signature_payload)
        signature_key = (file_id, event)
        previous_signature = self.__stop_resume_trace_last_signatures.get(signature_key)
        if previous_signature == "retained:" + signature:
            # Keep recently used keys near the tail while preserving one
            # signature per canonical file/event pair.
            self.__stop_resume_trace_last_signatures.move_to_end(signature_key)
            return
        breadcrumb = self.__stop_resume_trace_breadcrumb
        if breadcrumb is not None:
            final_model = payload.get("final_model")
            details: dict[str, object] = {
                "event": event,
                "cycle": self.__stop_resume_trace_cycle_id,
                "file_id": file_id,
                "context": dict(self.__stop_resume_trace_cycle_context),
                "update_context": payload.get(
                    "update_context",
                    dict(self.__stop_resume_trace_cycle_context),
                ),
            }
            safe_detail_keys = (
                "model_source",
                "update_context",
                "snapshot_source",
                "recent_snapshot_present",
                "retained_snapshot_present",
                "resolved_identity",
                "raw_lftp_status",
                "matched_local",
                "local_freshness",
                "local_data_role",
                "local_size_apparent",
                "local_size_allocated",
                "presence",
                "arbitration_source",
                "stopped",
                "inherited_remote_queued_child_count",
            )
            for key in safe_detail_keys:
                if key in payload:
                    details[key] = payload[key]
            if isinstance(final_model, dict):
                details["final_model"] = final_model
            try:
                breadcrumb_stage = {
                    "arbitration": "model_arbitration",
                    "no_rebuild": "model_no_rebuild",
                    "target_not_rendered": "model_target_not_rendered",
                }.get(event, "model_trace")
                outcome = breadcrumb.record(
                    "model_builder",
                    "stop_resume_trace",
                    details,
                    stage=breadcrumb_stage,
                    event_type="diagnostic",
                    category="model.lifecycle",
                    level="info",
                    corr_id="stop-resume:{}:{}".format(
                        file_id,
                        self.__stop_resume_trace_cycle_id,
                    ),
                    file_id=file_id,
                    trace_scope="flow",
                    _coalesce_key=opaque_trace_correlation(signature),
                )
                self.__remember_trace_signature(signature_key, signature, outcome == "retained")
            except Exception:
                self.logger.debug("Ignoring stop/resume breadcrumb emission failure", exc_info=True)

    def __remember_trace_signature(
            self, signature_key: tuple[str, str], signature: str, retained: bool,
    ) -> None:
        """Bound signature bookkeeping; only retained entries suppress retries."""
        self.__stop_resume_trace_last_signatures[signature_key] = (
            "retained:" if retained else "enqueued:"
        ) + signature
        self.__stop_resume_trace_last_signatures.move_to_end(signature_key)
        while len(self.__stop_resume_trace_last_signatures) > self.__STOP_RESUME_TRACE_SIGNATURE_CACHE_SIZE:
            self.__stop_resume_trace_last_signatures.popitem(last=False)

    def __trace_target_arbitration(self,
                                   model_file: ModelFile,
                                   root_file_id: str,
                                   is_stopped: bool,
                                   remote_present: bool,
                                   local_present: bool,
                                   local: Optional[SystemFile],
                                   active_present: bool,
                                   local_freshness: str,
                                   status: Optional[LftpJobStatus],
                                   transfer_state: Optional[_TransferState],
                                   arbitration_source: str,
                                   inherited_remote_queued_child_count: Optional[int] = None) -> None:
        if not self.__is_stop_resume_trace_enabled():
            return
        if not self.__is_relevant_trace_file(model_file, is_stopped):
            return
        payload: dict[str, object] = {
            "model_source": "rebuilt",
            "snapshot_source": ModelBuilder.__summarize_snapshot_source(arbitration_source),
            "local_freshness": local_freshness,
            "recent_snapshot_present": arbitration_source == "recent_live_snapshot",
            "retained_snapshot_present": arbitration_source in (
                "retained_recent_live_snapshot",
                "retained_stopped_snapshot",
                "retained_stopped_snapshot_from_live_status",
                "retained_stopped_snapshot_without_live_progress",
                "live_status_coalesced_with_retained_floor",
            ),
            "resolved_identity": {
                "file_id": model_file.file_id,
                "root_file_id": root_file_id,
                "path_pair_id": model_file.path_pair_id,
                "path_pair_name": model_file.path_pair_name,
            },
            "stopped": is_stopped,
            "raw_lftp_status": {
                "state": ModelBuilder.__enum_name(status.state) if status is not None else None,
                "job_id": status.id if status is not None else None,
                "file_id": status.file_id if status is not None else None,
                "transfer": ModelBuilder.__summarize_transfer_state(transfer_state),
            },
            "matched_local": {
                "present": local is not None,
                "is_staging": bool(getattr(local, "is_staging", False)) if local is not None else None,
            },
            "local_data_role": ModelBuilder.__summarize_local_data_role(
                model_file,
                local,
                transfer_state,
                arbitration_source,
            ),
            "local_size_apparent": local.size if local is not None else None,
            "local_size_allocated": self.__get_allocated_local_size(model_file, local),
            "presence": {
                "remote": remote_present,
                "local": local_present,
                "active": active_present,
            },
            "arbitration_source": arbitration_source,
            "final_model": ModelBuilder.__summarize_rendered_model(model_file),
        }
        if inherited_remote_queued_child_count is not None:
            payload["inherited_remote_queued_child_count"] = inherited_remote_queued_child_count
        self.__trace_cycle_event("arbitration", payload)

    @staticmethod
    def __is_authoritative_local_file(local_file: Optional[SystemFile]) -> bool:
        return local_file is not None and \
            not getattr(local_file, "is_staging", False) and \
            not getattr(local_file, "has_staging_collision", False)

    @staticmethod
    def __local_size_is_authoritative_progress(local_file: Optional[SystemFile],
                                               remote_file: Optional[SystemFile],
                                               retained_size_local: Optional[int]) -> bool:
        if local_file is None or not ModelBuilder.__is_authoritative_local_file(local_file):
            return False
        if retained_size_local is None:
            return False
        return local_file.size >= retained_size_local or \
            (remote_file is not None and local_file.size >= remote_file.size)

    @staticmethod
    def __local_file_proves_download_completion(local_file: Optional[SystemFile],
                                                remote_file: Optional[SystemFile]) -> bool:
        if local_file is None or not ModelBuilder.__is_authoritative_local_file(local_file):
            return False
        if remote_file is None:
            return False
        return local_file.size >= remote_file.size

    @staticmethod
    def __authoritative_remote_leaf_progress_bytes(
            remote_file: Optional[SystemFile],
            local_file: Optional[SystemFile]) -> int:
        """Count local bytes that belong to matching remote leaves only."""
        if remote_file is None or local_file is None or \
                remote_file.is_dir != local_file.is_dir or \
                getattr(local_file, "has_staging_collision", False):
            return 0
        if not remote_file.is_dir:
            if not ModelBuilder.__is_authoritative_local_file(local_file):
                return 0
            return min(local_file.size, remote_file.size)
        local_children = {child.name: child for child in local_file.iter_children()}
        return sum(
            ModelBuilder.__authoritative_remote_leaf_progress_bytes(
                remote_child, local_children.get(remote_child.name)
            )
            for remote_child in remote_file.iter_children()
        )

    @staticmethod
    def __local_transfer_snapshot_is_caught_up(
            local_file: Optional[SystemFile],
            remote_file: Optional[SystemFile],
            retained_size_local: Optional[int] = None) -> bool:
        """Whether local scan evidence can retire a transfer snapshot.

        Directory aggregate sizes include local-only leaves, so they cannot
        establish that a remote tree caught up.  Use the existing recursive
        completion proof when the snapshot's own node is a directory; retain
        the established size-based behavior for child and single-file nodes.
        """
        if remote_file is not None and remote_file.is_dir:
            if ModelBuilder.__effective_local_tree_proves_completion(
                    remote_file, local_file):
                return True
            return retained_size_local is not None and \
                ModelBuilder.__authoritative_remote_leaf_progress_bytes(
                    remote_file, local_file
                ) >= retained_size_local
        if retained_size_local is None:
            return ModelBuilder.__local_file_proves_download_completion(
                local_file, remote_file
            )
        return ModelBuilder.__local_size_is_authoritative_progress(
            local_file, remote_file, retained_size_local
        )

    @staticmethod
    def __trusted_final_leaf_bytes(remote_file: Optional[SystemFile],
                                   local_file: Optional[SystemFile],
                                   ancestor_has_staging_collision: bool = False) -> int:
        """Return the unique remote-covered bytes held below the final root.

        ``LocalScanner`` represents a split-root directory as one tree: final
        leaves are non-staging and incomplete leaves are staging.  A running
        backend reports only the latter, so directory progress needs the two
        disjoint sources.  The location tag, not a size comparison, decides
        whether a leaf is final-authoritative.
        """
        if remote_file is None or local_file is None or remote_file.is_dir != local_file.is_dir:
            return 0
        has_staging_collision = ancestor_has_staging_collision or \
            getattr(local_file, "has_staging_collision", False)
        if not remote_file.is_dir:
            if ModelBuilder.__leaf_matches_remote_queue_exclusion_identity(remote_file, local_file) and \
                    not has_staging_collision:
                return min(local_file.size, remote_file.size)
            return 0
        remote_children = {child.name: child for child in remote_file.iter_children()}
        return sum(
            ModelBuilder.__trusted_final_leaf_bytes(
                remote_children.get(child.name), child, has_staging_collision
            )
            for child in local_file.iter_children()
        )

    @staticmethod
    def __mtime_epoch_second(system_file: SystemFile) -> Optional[int]:
        """Return the finest portable mtime identity preserved by LFTP.

        LFTP mirrors source mtimes at whole-second resolution, even when the
        source filesystem reports nanoseconds.  Compare the raw epoch value at
        that portable precision rather than falling back to timezone-dependent
        display datetimes.
        """
        mtime_ns = system_file.mtime_ns
        if type(mtime_ns) is not int:
            return None
        return mtime_ns // 1_000_000_000

    @staticmethod
    def __is_verified_final_leaf(remote_file: SystemFile, local_file: SystemFile) -> bool:
        """Require positive content identity before trusting final-only data.

        A final pathname alone is not enough after an interrupted transfer:
        an older same-name file must remain eligible for download.  The scan
        carries size and source modification metadata, so require both exact
        size and equal non-null raw nanosecond mtimes.  Display timestamps are
        naive local datetimes and cannot establish identity across hosts in
        different timezones.  This deliberately fails closed for legacy scans
        without raw epoch provenance.
        """
        return not remote_file.is_dir and not local_file.is_dir and \
            ModelBuilder.__is_authoritative_local_file(local_file) and \
            ModelBuilder.__leaf_matches_remote_identity(remote_file, local_file)

    @staticmethod
    def __leaf_matches_remote_identity(remote_file: SystemFile, candidate_file: SystemFile) -> bool:
        """Whether a leaf has exact scanner-proven remote source identity."""
        if not exact_name(remote_file) or not exact_name(candidate_file):
            return False
        local_mtime_ns = candidate_file.mtime_ns
        remote_mtime_ns = remote_file.mtime_ns
        return not remote_file.is_dir and not candidate_file.is_dir and \
            candidate_file.size == remote_file.size and \
            type(local_mtime_ns) is int and \
            type(remote_mtime_ns) is int and \
            local_mtime_ns == remote_mtime_ns

    @staticmethod
    def __leaf_matches_remote_queue_exclusion_identity(remote_file: SystemFile,
                                                       candidate_file: SystemFile) -> bool:
        """Whether a final leaf is safe to omit from a Queue transfer.

        Queue exclusions may account for LFTP's loss of source mtime
        precision at the final destination.  The local final leaf must still
        have the same size and whole epoch second as the remote leaf, and the
        local mtime must be exactly whole-second aligned.  Thus two distinct
        fractional scanner mtimes in one second remain downloadable.
        """
        if not exact_name(remote_file) or not exact_name(candidate_file):
            return False
        local_mtime_ns = candidate_file.mtime_ns
        remote_mtime_ns = remote_file.mtime_ns
        if not remote_file.is_dir and not candidate_file.is_dir and \
                ModelBuilder.__is_authoritative_local_file(candidate_file) and \
                candidate_file.size == remote_file.size and \
                type(local_mtime_ns) is int and type(remote_mtime_ns) is int:
            return local_mtime_ns == remote_mtime_ns or \
                local_mtime_ns % 1_000_000_000 == 0 and \
                local_mtime_ns // 1_000_000_000 == remote_mtime_ns // 1_000_000_000
        return False

    @staticmethod
    def __leaf_matches_remote_collision_identity(remote_file: SystemFile,
                                                  candidate_file: SystemFile) -> bool:
        """Whether a collision leaf matches size and portable raw mtime.

        Remote scanner mtimes may retain fractional nanoseconds while LFTP's
        published final/staging leaves are second-precision.  Keep the raw
        epoch value (rather than display datetimes), but compare the finest
        precision common to both sides.  The controller's byte comparator is
        still required before any collided staging leaf is removed.
        """
        if not exact_name(remote_file) or not exact_name(candidate_file):
            return False
        local_mtime_ns = candidate_file.mtime_ns
        remote_mtime_ns = remote_file.mtime_ns
        return not remote_file.is_dir and not candidate_file.is_dir and \
            candidate_file.size == remote_file.size and \
            type(local_mtime_ns) is int and \
            type(remote_mtime_ns) is int and \
            local_mtime_ns // 1_000_000_000 == remote_mtime_ns // 1_000_000_000

    def __remember_verified_mirror_final_view(self, file_id: str, scanned: SystemFile) -> None:
        self.__verified_mirror_final_views[file_id] = scanned
        self.__verified_mirror_final_views.move_to_end(file_id)
        while len(self.__verified_mirror_final_views) > 16:
            self.__verified_mirror_final_views.popitem(last=False)

    def __running_mirror_final_bytes(
            self, file_id: str, remote: Optional[SystemFile], status: Optional[LftpJobStatus],
            *, verify_counterless: bool = False,
    ) -> Optional[int]:
        if status is None or status.type != LftpJobStatus.Type.MIRROR or \
                status.state != LftpJobStatus.State.RUNNING or status.file_id != file_id or \
                status.path_pair_id is None or not status.mirror_exclusion_patterns:
            return None

        scanned = self.__local_file(file_id)
        if remote is None or not remote.is_dir or scanned is None or not scanned.is_dir:
            return 0
        raw_size, reported_total = status.total_transfer_state[:2]
        # A whole-root or rounded denominator cannot prove disjoint credit.
        # Verify a lower bound only when the reported bytes could be below it.
        if not (reported_total is not None and 0 <= reported_total < remote.size) and \
                (raw_size is None and not verify_counterless or raw_size is not None and raw_size >= scanned.size):
            return 0

        local_refreshing = status.path_pair_id in self.__unknown_local_path_pair_ids
        verified = self.__verified_mirror_final_views.get(file_id)
        if local_refreshing and verified is None:
            return 0
        # A progressive scan can replace the root while the pair is still
        # reconciling. Retain only excluded leaves that both trees prove.
        compare_previous = local_refreshing and verified is not scanned

        patterns = status.mirror_exclusion_patterns

        def credit(source: SystemFile, final: SystemFile,
                   active: Optional[SystemFile], relative: str,
                   previous: Optional[SystemFile]) -> int:
            if source.is_dir != final.is_dir or final.has_staging_collision or \
                    (active is not None and (active.has_staging_collision or not source.is_dir or
                                             not active.is_dir)):
                return 0
            if compare_previous and (previous is None or previous.is_dir != final.is_dir or
                                     previous.has_staging_collision):
                return 0
            if not source.is_dir:
                if f"^{re.escape(relative)}$" in patterns and not final.status_sidecar_ready and \
                        self.__leaf_matches_remote_queue_exclusion_identity(source, final) and \
                        (not compare_previous or (
                            previous is not None and not previous.status_sidecar_ready and
                            self.__leaf_matches_remote_queue_exclusion_identity(source, previous)
                        )):
                    return source.size
                return 0
            source_children = {child.name: child for child in source.iter_children()}
            active_children = {child.name: child for child in active.iter_children()} if active else {}
            previous_children = {child.name: child for child in previous.iter_children()} \
                if compare_previous and previous is not None else {}
            prefix = relative + "/" if relative else ""
            return sum(
                credit(source_children[child.name], child, active_children.get(child.name),
                       prefix + child.name, previous_children.get(child.name))
                for child in final.iter_children() if child.name in source_children
            )

        verified_bytes = credit(remote, scanned, self.__active_files.get(file_id), "", verified)
        if verified_bytes and not local_refreshing:
            self.__remember_verified_mirror_final_view(file_id, scanned)
        return verified_bytes

    @staticmethod
    def __transfer_with_root_bytes(
            transfer: _TransferState, remote: Optional[SystemFile], bytes_local: int,
    ) -> _TransferState:
        if remote is None:
            return transfer._replace(size_local=bytes_local)
        size = min(bytes_local, remote.size)
        percent = int(round(size * 100 / remote.size)) if remote.size > 0 else transfer.percent_local
        return transfer._replace(size_local=size, size_remote=remote.size, percent_local=percent)

    @staticmethod
    def __combine_split_root_transfer_state(transfer_state: _TransferState,
                                            remote_file: Optional[SystemFile],
                                            local_file: Optional[SystemFile],
                                            previous_snapshot: Optional[_RecentLiveTransferSnapshot] = None,
                                            lftp_job_id: Optional[int] = None,
                                            lftp_job_type: Optional[LftpJobStatus.Type] = None,
                                            fresh_checkpoint_bytes: int = 0,
                                            verified_mirror_final_bytes: Optional[int] = None,
                                            resumed_mirror_stage_bytes: int = 0) -> _TransferState:
        def has_staging_descendant(candidate: Optional[SystemFile]) -> bool:
            if candidate is None:
                return False
            if getattr(candidate, "is_staging", False):
                return True
            return any(has_staging_descendant(child) for child in candidate.iter_children())

        raw_size_local = transfer_state.size_local
        raw_size_remote = transfer_state.size_remote
        snapshot_job_type = lftp_job_type.value if isinstance(
            lftp_job_type, LftpJobStatus.Type,
        ) else lftp_job_type
        snapshot_identity_matches = previous_snapshot is not None and \
            previous_snapshot.lftp_job_id == lftp_job_id and \
            previous_snapshot.lftp_job_type == snapshot_job_type

        # LFTP's PGET status stream can briefly expose an ``at`` record with
        # speed/ETA but no counters between two counter-bearing ``got``
        # records.  The record is still the same running job, so retain the
        # latest accepted root checkpoint and only refresh its transient rate
        # fields.  Without this bridge the direct overlay path rejects the
        # counterless sample and leaves the browser on the old cached base.
        if snapshot_identity_matches and previous_snapshot is not None and \
                snapshot_job_type == LftpJobStatus.Type.PGET.value and \
                transfer_state.size_local is None and transfer_state.percent_local is None and \
                previous_snapshot.size_local is not None:
            transfer_state = _TransferState(
                previous_snapshot.size_local,
                remote_file.size if remote_file is not None else previous_snapshot.subset_size_remote,
                previous_snapshot.percent_local,
                transfer_state.speed,
                transfer_state.eta,
            )

        if remote_file is not None and transfer_state.size_remote is not None and \
                transfer_state.size_local is not None:
            # LFTP reports the currently selected resume subset, not always
            # the whole root. Classify a genuine zero reset before converting
            # the subset to root bytes: a new/reset job may report a partial
            # subset total while having transferred no current-lifecycle
            # bytes. For a continuing job, preserve the existing live floor
            # across changing subset totals without inventing another owner.
            remaining_size = max(0, min(transfer_state.size_remote, remote_file.size))
            subset_transferred = max(0, min(transfer_state.size_local, remaining_size))
            is_reset = subset_transferred == 0
            if is_reset:
                transfer_state = _TransferState(
                    0,
                    remote_file.size,
                    0,
                    transfer_state.speed,
                    transfer_state.eta,
                )
            elif lftp_job_type == LftpJobStatus.Type.MIRROR and \
                    (remaining_size != remote_file.size or transfer_state.size_remote > remote_file.size):
                # A running MIRROR directory discovers its children while it
                # runs.  Its denominator can therefore describe only the
                # currently known subset; treating omitted remote bytes as
                # already transferred produces a false whole-root progress
                # value.  The raw transferred bytes and verified final leaves
                # below are the only authorities available for this state.
                size_local = subset_transferred
                if snapshot_identity_matches and previous_snapshot.subset_size_local is not None:
                    size_local = max(size_local, previous_snapshot.subset_size_local)
                size_local = max(0, min(size_local, remote_file.size))
                transfer_state = _TransferState(
                    size_local,
                    remote_file.size,
                    int(round((size_local * 100) / remote_file.size))
                    if remote_file.size > 0 else None,
                    transfer_state.speed,
                    transfer_state.eta,
                )
            elif remaining_size != remote_file.size:
                size_local = remote_file.size - (remaining_size - subset_transferred)
                if snapshot_identity_matches and previous_snapshot.size_local is not None:
                    size_local = max(size_local, previous_snapshot.size_local)
                size_local = max(0, min(size_local, remote_file.size))
                return _TransferState(
                    size_local,
                    remote_file.size,
                    int(round((size_local * 100) / remote_file.size))
                    if remote_file.size > 0 else None,
                    transfer_state.speed,
                    transfer_state.eta,
                )
            elif transfer_state.size_remote > remote_file.size:
                size_local = subset_transferred
                if snapshot_identity_matches and previous_snapshot.size_local is not None:
                    size_local = max(size_local, previous_snapshot.size_local)
                size_local = max(0, min(size_local, remote_file.size))
                transfer_state = _TransferState(
                    size_local,
                    remote_file.size,
                    int(round((size_local * 100) / remote_file.size))
                    if remote_file.size > 0 else None,
                    transfer_state.speed,
                    transfer_state.eta,
                )
            elif snapshot_identity_matches and previous_snapshot.size_local is not None:
                # A continuing LFTP job can switch from reporting its
                # remaining subset to the exact whole-root total.  This is
                # neither a reset (handled above) nor permission to lower the
                # rendered whole-root floor just because the denominator
                # changed back to the root size.
                previous_floor = previous_snapshot.size_local
                if lftp_job_type == LftpJobStatus.Type.MIRROR:
                    # The stored whole-root value already includes verified
                    # final leaves.  Preserve only its raw subset component;
                    # final leaves are added once below.
                    previous_floor = previous_snapshot.subset_size_local
                floor_applied = previous_floor is not None and previous_floor > subset_transferred
                size_local = max(subset_transferred, previous_floor or 0)
                size_local = max(0, min(size_local, remote_file.size))
                transfer_state = _TransferState(
                    size_local,
                    remote_file.size,
                    int(round((size_local * 100) / remote_file.size))
                    if floor_applied and remote_file.size > 0
                    else transfer_state.percent_local,
                    transfer_state.speed,
                    transfer_state.eta,
                )

        # A status poll can expose a lower checkpoint for the same running
        # LFTP identity while the sidecar catches up.  This is especially
        # common when the status omits its remote denominator, which means
        # the split-root branches above cannot establish a floor.  Keep the
        # Builder-owned recent snapshot authoritative for that same identity
        # so direct overlays and a concurrent full replacement share one
        # monotonic root counter.  An explicit zero is the existing reset
        # boundary; Stop, queued status, and a different (id, type) identity
        # remain outside this floor.
        if snapshot_identity_matches and previous_snapshot is not None and \
                (transfer_state.size_local is not None or
                 transfer_state.percent_local is not None) and \
                transfer_state.size_local != 0:
            floor_size = previous_snapshot.size_local
            if lftp_job_type == LftpJobStatus.Type.MIRROR and \
                    (resumed_mirror_stage_bytes or verified_mirror_final_bytes is not None or
                     has_staging_descendant(local_file)):
                # Mirror snapshots include verified final leaves in
                # ``size_local``; the staged portion is added again below.
                # Preserve only that raw subset floor at this boundary.
                floor_size = previous_snapshot.subset_size_local
            size_local = transfer_state.size_local
            if floor_size is not None and (
                    size_local is None or size_local < floor_size
            ):
                size_local = floor_size
            current_percent = ModelBuilder.__normalize_download_progress(
                transfer_state.percent_local,
            )
            floor_percent = previous_snapshot.percent_local
            percent_local = transfer_state.percent_local
            if verified_mirror_final_bytes is None and floor_percent is not None and (
                    current_percent is None or current_percent < floor_percent
            ):
                percent_local = floor_percent
            transfer_state = _TransferState(
                size_local,
                transfer_state.size_remote,
                percent_local,
                transfer_state.speed,
                transfer_state.eta,
            )

        has_staging = verified_mirror_final_bytes is None and has_staging_descendant(local_file)
        if not resumed_mirror_stage_bytes and (
                (verified_mirror_final_bytes is None and not has_staging) or
                (verified_mirror_final_bytes is not None and transfer_state.size_local is None)):
            return transfer_state
        final_bytes = verified_mirror_final_bytes
        if final_bytes is None:
            final_bytes = ModelBuilder.__trusted_final_leaf_bytes(remote_file, local_file) if has_staging else 0
        # A scan may bootstrap a newly observed running owner, but must not
        # resurrect coverage after that owner's explicit reset or replacement.
        # Raw zero plus credited bytes identifies the still-resuming bootstrap
        # across repeated builds; the current scan remains its authority.
        resume_checkpoint = raw_size_local == 0 and (previous_snapshot is None or (
            snapshot_identity_matches and previous_snapshot.subset_size_local == 0 and
            previous_snapshot.size_local is not None and
            previous_snapshot.size_local > final_bytes
        ))
        current_checkpoint_bytes = ModelBuilder.__staged_remote_leaf_bytes(remote_file, local_file) \
            if type(transfer_state.size_local) is int else 0
        checkpoint_bytes = 0
        if resume_checkpoint:
            checkpoint_bytes = current_checkpoint_bytes if previous_snapshot is None else min(
                current_checkpoint_bytes, max(0, previous_snapshot.size_local - final_bytes),
            )
        if raw_size_local == 0 and snapshot_identity_matches:
            checkpoint_bytes = max(checkpoint_bytes, fresh_checkpoint_bytes)
        if raw_size_local not in (None, 0) and snapshot_identity_matches and \
                previous_snapshot.size_local is not None and \
                previous_snapshot.subset_size_local is not None and \
                previous_snapshot.size_local > previous_snapshot.subset_size_local + final_bytes:
            # Carry only the previously credited staged coverage that the
            # current scan still proves. Never add it to overlapping counters.
            checkpoint_bytes = min(current_checkpoint_bytes,
                max(0, previous_snapshot.size_local - final_bytes))
        # A verified restart prefix precedes this MIRROR's received bytes.
        # Current scan coverage can include both, so combine it with max.
        staged_bytes = max((transfer_state.size_local or 0) + resumed_mirror_stage_bytes, checkpoint_bytes)
        if verified_mirror_final_bytes is None and final_bytes == 0 and \
                staged_bytes == (transfer_state.size_local or 0):
            return transfer_state
        if verified_mirror_final_bytes and remote_file is not None and \
                not (raw_size_remote is not None and 0 <= raw_size_remote < remote_file.size):
            # The live counter can already include Final leaves. Independently
            # verified Final and physical Stage remain a safe minimum.
            root_bytes = max(staged_bytes, final_bytes + max(resumed_mirror_stage_bytes, checkpoint_bytes))
        else:
            root_bytes = final_bytes + staged_bytes
        return ModelBuilder.__transfer_with_root_bytes(transfer_state, remote_file, root_bytes)

    def adopt_local_root_scan_sources(self, sources: object) -> None:
        """Adopt current root data and bind directory proofs to exact source objects."""
        # Clear first so a failed bucket update cannot leave proof attached to
        # a retained source from an earlier scan generation.
        previous_proofs = self.__local_root_scan_proofs
        self.__local_root_scan_proofs = {}
        accepted: dict[str, tuple[SystemFile, str, int]] = {}
        if isinstance(sources, dict):
            for file_id, source in sources.items():
                if not isinstance(file_id, str) or not isinstance(source, tuple) or len(source) != 3:
                    continue
                root, session_token, generation = source
                if not isinstance(root, SystemFile) or \
                        not isinstance(session_token, str) or type(generation) is not int or generation < 0 or \
                        ModelFile.build_file_id(root.name, root.path_pair_id) != file_id:
                    continue
                accepted[file_id] = (root, session_token, generation)

        roots_by_id = {
            ModelFile.build_file_id(root.name, root.path_pair_id): root
            for root in self.local_source_roots_snapshot()
        }
        roots_by_id.update({file_id: source[0] for file_id, source in accepted.items()})
        previous_local = self.__local_files_by_pair
        self.set_local_files(list(roots_by_id.values()))
        committed_local = self.__local_files_by_pair

        bound_proofs: dict[str, tuple[str, int, SystemFile]] = {}
        for file_id, (scanned_root, session_token, generation) in accepted.items():
            adopted_root = self.__local_file(file_id)
            if isinstance(adopted_root, SystemFile) and adopted_root == scanned_root and adopted_root is not scanned_root:
                # Equal scan contents preserve semantic caches, but the proof
                # must own this generation's actual accepted source object.
                self.__local_files_by_pair[scanned_root.path_pair_id][file_id] = scanned_root
                adopted_root = scanned_root
            if isinstance(adopted_root, SystemFile) and adopted_root.is_dir and adopted_root is scanned_root:
                bound_proofs[file_id] = (session_token, generation, adopted_root)
        self.__local_root_scan_proofs = bound_proofs
        try:
            trace_enabled = bool(bound_proofs) and _breadcrumb_effectively_enabled(
                self.__stop_resume_trace_breadcrumb, "scan.root_shape", "info",
            )
        except Exception:
            trace_enabled = False
        cached_authority = self.__cached_model_local_scan_authority
        changed_proof_ids = set()
        if trace_enabled or (self.__cached_model is not None and cached_authority is not None):
            for file_id in set(previous_proofs).union(bound_proofs):
                previous_proof = previous_proofs.get(file_id)
                bound_proof = bound_proofs.get(file_id)
                if previous_proof is None or bound_proof is None:
                    changed = previous_proof is not bound_proof
                else:
                    changed = previous_proof[0] != bound_proof[0] or \
                        previous_proof[1] != bound_proof[1] or previous_proof[2] is not bound_proof[2]
                if changed:
                    changed_proof_ids.add(file_id)
        if self.__cached_model is not None and cached_authority is not None and changed_proof_ids:
            reconciled_remote_ids = cached_authority[2]
            proof_changed_for_eligible_pair = any(
                (proof := proof_map.get(file_id)) is not None and
                proof[2].path_pair_id in self.__unknown_local_path_pair_ids and
                proof[2].path_pair_id in reconciled_remote_ids
                for file_id in changed_proof_ids
                for proof_map in (previous_proofs, bound_proofs)
            )
            if proof_changed_for_eligible_pair:
                # A same-content scan can rebind or clear the exact proof
                # source without changing the local tree value. Do not keep
                # a cached merge whose proof was tied to that older object.
                self.__invalidate_cache(
                    MODEL_BUILDER_INVALIDATION_LOCAL_FILES,
                    affected_file_ids=changed_proof_ids,
                )
        if changed_proof_ids and trace_enabled:
            changed_pair_ids = set()
            for file_id in changed_proof_ids:
                for proof in (previous_proofs.get(file_id), bound_proofs.get(file_id)):
                    if isinstance(proof, tuple) and len(proof) == 3 and isinstance(proof[2], SystemFile):
                        changed_pair_ids.add(proof[2].path_pair_id)
            incoming_proof_roots: dict[Optional[str], dict[str, SystemFile]] = {}
            for file_id, (root, _, _) in accepted.items():
                if root.path_pair_id in changed_pair_ids:
                    incoming_proof_roots.setdefault(root.path_pair_id, {})[file_id] = root
            self.__record_local_source_adoption(
                {pair_id: previous_local.get(pair_id, {}) for pair_id in changed_pair_ids},
                {pair_id: incoming_proof_roots.get(pair_id, {}) for pair_id in changed_pair_ids},
                {pair_id: committed_local.get(pair_id, {}) for pair_id in changed_pair_ids},
                "root_scan_proof_adoption",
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
        proof = self.__local_root_scan_proofs.get(file_id)
        return isinstance(session_token, str) and type(generation) is int and generation >= 0 and \
            isinstance(proof, tuple) and len(proof) == 3 and \
            proof[0] == session_token and proof[1] == generation and \
            self.__local_file(file_id) is proof[2] and \
            (expected_source is None or proof[2] is expected_source)

    def local_root_scan_proof_generation(self, file_id: str) -> Optional[int]:
        """Read a bounded stored proof generation for optional diagnostics only."""
        try:
            proof = self.__local_root_scan_proofs.get(file_id)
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
        missing = object()
        try:
            proof = self.__local_root_scan_proofs.get(file_id, missing)
        except Exception:
            return details
        if proof is missing:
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

    @staticmethod
    def __normalize_current_local_scan_authority(
            session_token: object, generation: object, reconciled_remote_path_pair_ids: object,
            local_scan_scope_tokens: Optional[Mapping[str, _LocalScanScope]] = None,
    ) -> Optional[_LocalScanAuthority]:
        if not isinstance(session_token, str) or not session_token or \
                type(generation) is not int or generation < 0 or \
                not isinstance(reconciled_remote_path_pair_ids, (set, frozenset)) or \
                any(pair_id is not None and not isinstance(pair_id, str)
                    for pair_id in reconciled_remote_path_pair_ids):
            return None
        return session_token, generation, frozenset(reconciled_remote_path_pair_ids), dict(local_scan_scope_tokens or {})

    def get_trusted_final_leaf_paths(
            self, file_id: str, *, local_scan_session: object = None,
            local_scan_generation: object = None, remote_path_pair_ready: bool = False,
    ) -> tuple[str, ...]:
        """Return root-relative final leaves safe to omit from Queue.

        Only paths present in both the current remote and local scan are
        returned.  This uses a Queue-specific final identity rule because
        LFTP can publish a source mtime at whole-second precision.  It does
        not establish completion, progress, or collision identity.
        """
        trace_enabled = self.__is_stop_resume_trace_enabled("queue.exclusion", "info")
        if not trace_enabled:
            pair_id = self.__file_id_path_pair_id(file_id)
            pair_local_unknown = pair_id in self.__unknown_local_path_pair_ids
            root_proof_current = pair_local_unknown and remote_path_pair_ready is True and \
                self.has_current_local_root_scan_proof(
                    file_id, local_scan_session, local_scan_generation,
                )
            paths = self.__get_trusted_final_leaf_paths_without_trace(
                file_id, allow_unknown_pair=root_proof_current,
            )
            local_root = self.__local_file(file_id)
            if paths and local_root is not None:
                self.__remember_verified_mirror_final_view(file_id, local_root)
            return paths
        remote_root = self.__remote_file(file_id)
        local_root = self.__local_file(file_id)
        counts = self.__queue_exclusion_trace_empty_counts() if trace_enabled else None
        mtime_counts = {
            "exact": 0,
            "raw_mismatch": 0,
            "portable_second_match": 0,
            "missing": 0,
        } if trace_enabled else None
        readiness_counts = {"local": 0, "remote": 0, "unknown": 0} if trace_enabled else None
        rejection_reasons = {
            "remote_only": 0,
            "local_only": 0,
            "type_mismatch": 0,
            "staging": 0,
            "collision": 0,
            "status_sidecar": 0,
            "size_mismatch": 0,
            "mtime_raw_mismatch": 0,
            "mtime_missing": 0,
            "not_ready": 0,
        } if trace_enabled else None

        def trace_increment(counter: Optional[dict[str, int]], key: str) -> None:
            if counter is not None:
                counter[key] += 1

        pair_id = self.__file_id_path_pair_id(file_id)
        pair_local_unknown = pair_id in self.__unknown_local_path_pair_ids
        root_proof_current = pair_local_unknown and remote_path_pair_ready is True and \
            self.has_current_local_root_scan_proof(
                file_id, local_scan_session, local_scan_generation,
            )
        unknown_local = pair_local_unknown and not root_proof_current
        if remote_root is None:
            readiness_reason = "remote"
        elif local_root is None:
            readiness_reason = "unknown" if unknown_local else "local"
        elif root_proof_current:
            readiness_reason = "target_root_proven"
        elif unknown_local:
            readiness_reason = "unknown"
        else:
            readiness_reason = "local"
        # The updater keeps retained source snapshots visible while a local
        # or joint (local+remote) scan is incomplete.  Its one consolidated
        # unknown-pair overlay is the authority boundary for Queue: never
        # turn a retained stale leaf into a typed exclusion until that pair's
        # scan has completed authoritatively.
        if remote_root is None or local_root is None or not remote_root.is_dir or not local_root.is_dir:
            if trace_enabled:
                self.__record_queue_exclusion_trace(file_id, {
                    "schema": self.__QUEUE_EXCLUSION_TRACE_SCHEMA,
                    "readiness_reason": readiness_reason,
                    "readiness": {
                        "local_present": local_root is not None,
                        "remote_present": remote_root is not None,
                        "local_readiness_unknown": unknown_local,
                        "pair_local_readiness_unknown": pair_local_unknown,
                        "target_root_proof_current": root_proof_current,
                    },
                    "leaf_observations_present": self.__queue_trace_presence(counts),
                    "mtime_categories_present": self.__queue_trace_presence(mtime_counts),
                    "readiness_reasons": self.__queue_trace_presence(readiness_counts),
                    "decisions": {
                        "excluded": False,
                        "rejected": False,
                    },
                    "rejection_reasons": self.__queue_trace_presence(rejection_reasons),
                    "exclusions_present": False,
                })
            return ()

        if unknown_local:
            # Preserve the fail-closed authority boundary while still making
            # the reason and the currently visible tree explicit.
            if trace_enabled:
                def count_remote_leaves(remote_file: SystemFile) -> None:
                    if remote_file.is_dir:
                        for child in remote_file.iter_children():
                            count_remote_leaves(child)
                        return
                    trace_increment(counts, "remote_leaf_count")
                    trace_increment(counts, "remote_only_leaf_count")
                    trace_increment(mtime_counts, "missing")
                    trace_increment(readiness_counts, "unknown")
                    trace_increment(rejection_reasons, "not_ready")

                count_remote_leaves(remote_root)
                self.__record_queue_exclusion_trace(file_id, {
                    "schema": self.__QUEUE_EXCLUSION_TRACE_SCHEMA,
                    "readiness_reason": "unknown",
                    "readiness": {
                        "local_present": True,
                        "remote_present": True,
                        "local_readiness_unknown": True,
                        "pair_local_readiness_unknown": True,
                        "target_root_proof_current": False,
                    },
                    "leaf_observations_present": self.__queue_trace_presence(counts),
                    "mtime_categories_present": self.__queue_trace_presence(mtime_counts),
                    "readiness_reasons": self.__queue_trace_presence(readiness_counts),
                    "decisions": {
                        "excluded": False,
                        "rejected": counts["remote_leaf_count"] > 0,
                    },
                    "rejection_reasons": self.__queue_trace_presence(rejection_reasons),
                    "exclusions_present": False,
                })
            return ()

        paths: list[str] = []

        def count_local_only(local_file: SystemFile, ancestor_staging: bool = False) -> None:
            has_staging = ancestor_staging or local_file.is_staging
            if local_file.is_dir:
                for child in local_file.iter_children():
                    count_local_only(child, has_staging)
                return
            trace_increment(counts, "local_leaf_count")
            trace_increment(counts, "local_only_leaf_count")
            if has_staging:
                trace_increment(counts, "staging_sibling_leaf_count")
            trace_increment(rejection_reasons, "local_only")

        def count_remote_type_mismatch(remote_file: SystemFile) -> None:
            if remote_file.is_dir:
                for child in remote_file.iter_children():
                    count_remote_type_mismatch(child)
                return
            trace_increment(counts, "remote_leaf_count")
            trace_increment(counts, "type_mismatch_leaf_count")
            trace_increment(counts, "rejected_leaf_count")
            trace_increment(mtime_counts, "missing")
            trace_increment(readiness_counts, "unknown")
            trace_increment(rejection_reasons, "type_mismatch")

        def visit(remote_file: SystemFile, local_file: SystemFile, relative: str,
                  ancestor_has_staging_collision: bool = False) -> None:
            if not exact_name(remote_file) or not exact_name(local_file):
                return
            if remote_file.is_dir != local_file.is_dir:
                if trace_enabled:
                    count_remote_type_mismatch(remote_file)
                return
            has_staging_collision = ancestor_has_staging_collision or \
                getattr(local_file, "has_staging_collision", False)
            if not remote_file.is_dir:
                trace_increment(counts, "remote_leaf_count")
                trace_increment(counts, "local_leaf_count")
                if local_file.is_staging:
                    trace_increment(counts, "staging_candidate_leaf_count")
                mtime_category = self.__queue_exclusion_mtime_category(remote_file, local_file)
                trace_increment(mtime_counts, mtime_category)
                if mtime_category == "missing":
                    trace_increment(readiness_counts, "unknown")
                else:
                    trace_increment(readiness_counts, "local")
                size_matches = local_file.size == remote_file.size
                if not size_matches:
                    trace_increment(counts, "size_mismatch_leaf_count")
                if local_file.status_sidecar_ready:
                    trace_increment(counts, "status_sidecar_leaf_count")
                if has_staging_collision:
                    trace_increment(counts, "collision_rejected_leaf_count")
                    trace_increment(rejection_reasons, "collision")
                elif local_file.is_staging:
                    trace_increment(rejection_reasons, "staging")
                elif local_file.status_sidecar_ready:
                    trace_increment(rejection_reasons, "status_sidecar")
                elif not size_matches:
                    trace_increment(rejection_reasons, "size_mismatch")
                elif mtime_category == "missing":
                    trace_increment(rejection_reasons, "mtime_missing")
                elif mtime_category == "raw_mismatch":
                    trace_increment(rejection_reasons, "mtime_raw_mismatch")
                if ModelBuilder.__leaf_matches_remote_queue_exclusion_identity(
                    remote_file, local_file) and not has_staging_collision:
                    paths.append(relative)
                    trace_increment(counts, "excluded_leaf_count")
                else:
                    trace_increment(counts, "rejected_leaf_count")
                return
            remote_children = child_index(remote_file)
            local_children = child_index(local_file)
            for remote_child in remote_children.values():
                if remote_child is None:
                    continue
                local_child = local_children.get(remote_child.name)
                if local_child is None:
                    if trace_enabled:
                        def count_remote_only(remote_only: SystemFile) -> None:
                            if remote_only.is_dir:
                                for child in remote_only.iter_children():
                                    count_remote_only(child)
                                return
                            trace_increment(counts, "remote_leaf_count")
                            trace_increment(counts, "remote_only_leaf_count")
                            trace_increment(mtime_counts, "missing")
                            trace_increment(readiness_counts, "remote")
                            trace_increment(rejection_reasons, "remote_only")
                            trace_increment(counts, "rejected_leaf_count")
                        count_remote_only(remote_child)
                    continue
                child_relative = local_child.name if not relative else relative + "/" + local_child.name
                visit(remote_child, local_child, child_relative, has_staging_collision)
            for local_child_name, local_child in local_children.items():
                if local_child is not None and local_child_name not in remote_children:
                    if trace_enabled:
                        count_local_only(local_child, has_staging_collision)

        visit(remote_root, local_root, "")
        paths = sorted(set(paths))
        if paths:
            self.__remember_verified_mirror_final_view(file_id, local_root)
        if trace_enabled:
            self.__record_queue_exclusion_trace(file_id, {
                "schema": self.__QUEUE_EXCLUSION_TRACE_SCHEMA,
                "readiness_reason": readiness_reason,
                "readiness": {
                    "local_present": True,
                    "remote_present": True,
                    "local_readiness_unknown": False,
                    "pair_local_readiness_unknown": pair_local_unknown,
                    "target_root_proof_current": root_proof_current,
                },
                "leaf_observations_present": self.__queue_trace_presence(counts),
                "mtime_categories_present": self.__queue_trace_presence(mtime_counts),
                "readiness_reasons": self.__queue_trace_presence(readiness_counts),
                "decisions": {
                    "excluded": counts["excluded_leaf_count"] > 0,
                    "rejected": counts["rejected_leaf_count"] > 0,
                },
                "rejection_reasons": self.__queue_trace_presence(rejection_reasons),
                "exclusions_present": bool(paths),
            })
        return tuple(paths)

    def __get_trusted_final_leaf_paths_without_trace(
            self, file_id: str, *, allow_unknown_pair: bool = False,
    ) -> tuple[str, ...]:
        """Preserve Queue's pre-trace traversal when diagnostics are disabled."""
        remote_root = self.__remote_file(file_id)
        local_root = self.__local_file(file_id)
        if remote_root is None or local_root is None or not remote_root.is_dir or not local_root.is_dir:
            return ()
        if self.__file_id_path_pair_id(file_id) in self.__unknown_local_path_pair_ids and \
                not allow_unknown_pair:
            return ()

        paths: list[str] = []

        def visit(remote_file: SystemFile, local_file: SystemFile, relative: str,
                  ancestor_has_staging_collision: bool = False) -> None:
            if not exact_name(remote_file) or not exact_name(local_file):
                return
            if remote_file.is_dir != local_file.is_dir:
                return
            has_staging_collision = ancestor_has_staging_collision or \
                getattr(local_file, "has_staging_collision", False)
            if not remote_file.is_dir:
                if ModelBuilder.__leaf_matches_remote_queue_exclusion_identity(
                        remote_file, local_file) and not has_staging_collision:
                    paths.append(relative)
                return
            remote_children = child_index(remote_file)
            for local_child in child_index(local_file).values():
                if local_child is None:
                    continue
                remote_child = remote_children.get(local_child.name)
                if remote_child is None:
                    continue
                child_relative = local_child.name if not relative else relative + "/" + local_child.name
                visit(remote_child, local_child, child_relative, has_staging_collision)

        visit(remote_root, local_root, "")
        return tuple(sorted(set(paths)))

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
        local_scan_authority = self.__normalize_current_local_scan_authority(
            local_scan_session, local_scan_generation, reconciled_remote_path_pair_ids,
            local_scan_scope_tokens,
        )
        local_file = self.__build_effective_local_files(
            local_scan_authority=local_scan_authority,
        ).get(file_id)
        return self.__effective_local_tree_proves_completion(remote_file, local_file)

    @staticmethod
    def __matching_staging_leaves(
            remote_root: SystemFile, local_root: SystemFile, *, strict: bool = False,
    ) -> Iterable[tuple[str, SystemFile, SystemFile]]:
        def visit(remote_file: SystemFile, local_file: Optional[SystemFile], relative: str,
                  collision_ancestor: bool = False) -> Iterable[tuple[str, SystemFile, SystemFile]]:
            if local_file is None or remote_file.is_dir != local_file.is_dir:
                return
            collision = collision_ancestor or bool(getattr(local_file, "has_staging_collision", False))
            if not remote_file.is_dir:
                if relative and "\\" not in relative and not collision and bool(getattr(local_file, "is_staging", False)) and \
                        not bool(getattr(local_file, "status_sidecar_ready", False)) and \
                        ModelBuilder.__leaf_matches_remote_collision_identity(remote_file, local_file):
                    yield relative, remote_file, local_file
                return
            local_children = child_index(local_file)
            for name, child in child_index(remote_file).items():
                if name not in local_children:
                    continue
                other = local_children[name]
                if child is None or other is None:
                    if strict:
                        raise AmbiguousScanName
                    continue
                yield from visit(child, other, name if not relative else relative + "/" + name, collision)

        if not exact_name(remote_root) or not exact_name(local_root):
            if strict:
                raise AmbiguousScanName
            return ()
        return visit(remote_root, local_root, "")

    def get_finalizable_staging_leaf_candidates(self) -> tuple[tuple[str, str], ...]:
        """Return exact-identity staging leaves safe to publish independently."""
        candidates: list[tuple[str, str]] = []

        for root_file_id, remote_root in self.__remote_files().items():
            if not remote_root.is_dir:
                continue
            # Use only the authoritative local scanner tree. Active-transfer
            # presentation overlays must not authorize a physical move.
            local_root = self.__local_file(root_file_id)
            if local_root is not None:
                candidates.extend((root_file_id, relative) for relative, _, _ in
                                  self.__matching_staging_leaves(remote_root, local_root))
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
        try:
            return tuple(
                QueueStagingLeaf(relative, remote.size, remote.mtime_ns, local.mtime_ns, local.timestamp_created)
                for relative, remote, local in self.__matching_staging_leaves(remote_root, local_root, strict=True)
                if type(remote.mtime_ns) is int and type(local.mtime_ns) is int and
                isinstance(local.timestamp_created, datetime) and (
                    remote.mtime_ns == local.mtime_ns or local.mtime_ns % 1_000_000_000 == 0
                )
            )
        except AmbiguousScanName:
            # Empty would allow an unguarded mirror. Refuse the plan.
            return None

    def get_finalizable_staging_leaf_candidate_reason(
            self, root_file_id: str, relative_path: str,
    ) -> Optional[str]:
        """Explain the staging predicate for one exact regular remote leaf.

        ``None`` means the subject is not an extant regular leaf in this exact
        Path Pair.  Otherwise the fixed result mirrors the full candidate
        provider without scanning other roots or descendants.
        """
        if not isinstance(root_file_id, str) or not isinstance(relative_path, str) or \
                not relative_path or "\\" in relative_path:
            return None
        parts = relative_path.split("/")
        if any(not part for part in parts):
            return None
        remote = self.__remote_file(root_file_id)
        local = self.__local_file(root_file_id)
        if remote is None or not remote.is_dir:
            return None

        if not exact_name(remote) or (local is not None and not exact_name(local)):
            return None
        local_collision = False
        for part in parts:
            if not remote.is_dir:
                return None
            try:
                remote_child = lookup_child(remote, part)
            except AmbiguousScanName:
                return None
            if remote_child is None:
                return None
            if local is not None:
                if local.is_dir != remote.is_dir:
                    return "type"
                local_collision |= bool(getattr(local, "has_staging_collision", False))
                try:
                    local = lookup_child(local, part)
                except AmbiguousScanName:
                    return "collision"
            remote = remote_child
        if remote.is_dir:
            return None
        if local is not None and local.is_dir != remote.is_dir:
            return "type"
        if local is None:
            return "missing"
        local_collision |= bool(getattr(local, "has_staging_collision", False))
        if local_collision:
            return "collision"
        if not bool(getattr(local, "is_staging", False)):
            return "not_staging"
        if bool(getattr(local, "status_sidecar_ready", False)):
            return "sidecar"
        if local.size != remote.size:
            return "size"
        local_mtime_ns = local.mtime_ns
        remote_mtime_ns = remote.mtime_ns
        if type(local_mtime_ns) is not int or type(remote_mtime_ns) is not int or \
                local_mtime_ns // 1_000_000_000 != remote_mtime_ns // 1_000_000_000:
            return "mtime"
        return "match"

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
        local_scan_authority = self.__normalize_current_local_scan_authority(
            local_scan_session, local_scan_generation, reconciled_remote_path_pair_ids,
        )
        return self.__trees_have_verified_complete_remote_identity(
            self.__remote_file(file_id),
            self.__build_effective_local_files(
                local_scan_authority=local_scan_authority,
            ).get(file_id),
        )

    def has_verified_pending_regular_source(self, file_id: str, source: SystemFile) -> bool:
        """Apply the existing completion and identity predicates to one exact root."""
        remote = self.__remote_file(file_id)
        return isinstance(source, SystemFile) and not source.is_dir and \
            ModelFile.build_file_id(source.name, source.path_pair_id) == file_id and \
            self.__trees_have_verified_complete_remote_identity(remote, source) and \
            self.__effective_local_tree_proves_completion(remote, source)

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
        if remote_root is None or effective_root is None or \
                remote_root.is_dir != effective_root.is_dir:
            return False

        def visit(remote_file: SystemFile, effective_file: Optional[SystemFile]) -> tuple[bool, bool]:
            if not exact_name(remote_file) or (effective_file is not None and not exact_name(effective_file)):
                return False, False
            if effective_file is None or remote_file.is_dir != effective_file.is_dir or \
                    effective_file.has_staging_collision or (allow_final_scaffolding and "\\" in remote_file.name):
                return False, False
            if not remote_file.is_dir:
                # A parsed pget map can describe a logical full size while
                # the target is sparse, truncated, or otherwise not yet a
                # physical completed file.  The sidecar is resume metadata,
                # not completion proof: wait for LFTP to remove it and for a
                # subsequent physical scanner result to carry the leaf.
                if effective_file.status_sidecar_ready:
                    return False, False
                if getattr(effective_file, "is_staging", False):
                    return (
                        ModelBuilder.__leaf_matches_remote_collision_identity(
                            remote_file, effective_file
                        ),
                        True,
                    )
                # A final leaf omitted from Queue must contribute the same
                # portable LFTP identity to the root completion proof. Exact
                # identity remains required by split-root merge/collision
                # paths, which do not use this publication proof.
                return ModelBuilder.__leaf_matches_remote_queue_exclusion_identity(
                    remote_file, effective_file
                ), False
            remote_children = child_index(remote_file)
            effective_children = child_index(effective_file)
            if None in remote_children.values() or None in effective_children.values():
                return False, False
            for name, local_child in effective_children.items():
                if name in remote_children:
                    continue
                if allow_final_scaffolding and not ModelBuilder.__has_staging_payload(local_child):
                    continue
                if local_child.has_staging_origin is not False or \
                        ModelBuilder.__has_staging_ambiguity_descendant(local_child):
                    return False, False
            saw_leaf = False
            for name, remote_child in remote_children.items():
                verified, child_saw_leaf = visit(remote_child, effective_children.get(name))
                if not verified:
                    return False, False
                saw_leaf = saw_leaf or child_saw_leaf
            return True, saw_leaf

        verified, saw_staging_leaf = visit(remote_root, effective_root)
        return verified and saw_staging_leaf == require_staging

    @staticmethod
    def __has_staging_payload(node: SystemFile) -> bool:
        if node.has_staging_collision or node.status_sidecar_ready:
            return True
        if not node.is_dir:
            return node.is_staging
        return any(ModelBuilder.__has_staging_payload(child) for child in node.iter_children())

    @staticmethod
    def __has_staging_ambiguity_descendant(
            system_file: SystemFile, *, include_status_sidecar: bool = True,
            candidate_final_provenance: bool = False, inherited_final: bool = False,
    ) -> bool:
        """Find staged or colliding content, optionally including ready sidecars."""
        # A final-only scanned directory proves provenance for its descendants.
        final = system_file.has_staging_origin is False or (
            system_file.has_staging_origin is None and inherited_final
        )
        if system_file.is_staging or system_file.has_staging_collision or \
                (include_status_sidecar and system_file.status_sidecar_ready):
            return True
        if candidate_final_provenance:
            if not system_file.is_dir and not final:
                return True
        elif system_file.has_staging_origin is True:
            return True
        return any(
            ModelBuilder.__has_staging_ambiguity_descendant(
                child, include_status_sidecar=include_status_sidecar,
                candidate_final_provenance=candidate_final_provenance,
                inherited_final=final,
            )
            for child in system_file.iter_children()
        )

    def has_unresolved_staging_collision(self, file_id: str) -> bool:
        """Whether the effective root still has an unproven staging collision."""
        local_file = self.__build_effective_local_files().get(file_id)
        if local_file is None:
            return False
        return self.__has_staging_collision_descendant(local_file)

    def get_unresolved_staging_collision_file_ids(self) -> set[str]:
        """Return a copy of collision roots computed for the cached model."""
        if self.__cached_model is None:
            return set()
        return set(self.__cached_unresolved_staging_collision_file_ids)

    def get_terminalizable_staging_collision_file_ids(self) -> set[str]:
        """Return cached collision roots with complete remote leaf coverage."""
        if self.__cached_model is None:
            return set()
        return set(self.__cached_terminalizable_staging_collision_file_ids)

    def has_verified_staging_collision_remote_identity(
            self, file_id: str, *, claimed_paths: Optional[tuple[str, str, str]] = None,
    ) -> bool:
        """Whether a cached terminal collision has exact remote leaf identity.

        ``get_terminalizable_staging_collision_file_ids`` deliberately uses
        apparent size only to classify complete collision roots.  A manual
        retry may invoke the byte comparator only after every remote-covered
        leaf below the collision is also backed by scanner identity: exact
        size and raw epoch mtime at the portable whole-second precision LFTP
        preserves.  If an active scan supplies the same leaf, it is evidence
        for the current staging tree and must carry that identity too.
        Missing or malformed metadata fails closed; byte equality remains the
        final proof before staging cleanup. A controller-owned completed claim
        may account for the original leaf and its two private staging paths.
        """
        if self.__cached_model is None or (
                claimed_paths is None and file_id not in self.__cached_terminalizable_staging_collision_file_ids
        ):
            return False
        remote_root = self.__remote_file(file_id)
        effective_root = self.__build_effective_local_files().get(file_id)
        active_root = self.__active_files.get(file_id)
        if remote_root is None or effective_root is None or remote_root.is_dir != effective_root.is_dir:
            return False
        claimed_original, claim_artifacts = (None, frozenset()) if claimed_paths is None else (
            claimed_paths[0], frozenset(claimed_paths[1:]),
        )
        verified_claimed_original = False

        def visit(
                remote_file: SystemFile,
                effective_file: Optional[SystemFile],
                active_file: Optional[SystemFile],
                ancestor_has_collision: bool = False,
                relative: str = "",
        ) -> bool:
            nonlocal verified_claimed_original
            if effective_file is None or remote_file.is_dir != effective_file.is_dir:
                return False
            if not exact_name(remote_file) or not exact_name(effective_file) or \
                    (active_file is not None and not exact_name(active_file)):
                return False
            has_collision = ancestor_has_collision or effective_file.has_staging_collision
            if remote_file.is_dir:
                remote_children = child_index(remote_file)
                effective_children = child_index(effective_file)
                active_children = child_index(active_file) if active_file is not None and active_file.is_dir else {}
                if any(None in group.values() for group in (remote_children, effective_children, active_children)):
                    return False
                if active_file is not None and not active_file.is_dir:
                    return False
                if claimed_original is not None:
                    prefix = relative + "/" if relative else ""
                    for name, child in effective_children.items():
                        if name in remote_children or (not child.is_dir and prefix + name in claim_artifacts):
                            continue
                        if child.is_staging or ModelBuilder.__has_staging_descendant(child):
                            return False
                return all(
                    visit(
                        remote_child,
                        effective_children.get(remote_child.name),
                        active_children.get(remote_child.name) if active_file is not None else None,
                        has_collision,
                        (relative + "/" + remote_child.name if relative else remote_child.name)
                        if claimed_original is not None else "",
                    )
                    for remote_child in remote_children.values()
                )
            is_claimed_original = claimed_original is not None and relative == claimed_original
            if not has_collision and not is_claimed_original:
                return claimed_original is None or effective_file.size >= remote_file.size
            if not ModelBuilder.__leaf_matches_remote_collision_identity(remote_file, effective_file):
                return False
            verified = active_file is None or ModelBuilder.__leaf_matches_remote_collision_identity(
                remote_file, active_file
            )
            if is_claimed_original:
                verified_claimed_original = verified
            return verified

        return visit(remote_root, effective_root, active_root) and (
            claimed_original is None or verified_claimed_original
        )

    def get_staging_collision_relative_paths(self, file_id: str) -> tuple[str, ...]:
        """Return current remote-relative leaves covered by collision metadata."""
        effective_root = self.__build_effective_local_files().get(file_id)
        if effective_root is None:
            return ()
        paths: list[str] = []

        def visit(system_file: SystemFile, relative: str, ancestor_has_collision: bool = False) -> None:
            has_collision = ancestor_has_collision or system_file.has_staging_collision
            if system_file.is_dir:
                for child in system_file.iter_children():
                    child_relative = child.name if not relative else relative + "/" + child.name
                    visit(child, child_relative, has_collision)
            elif has_collision:
                paths.append(relative)

        visit(effective_root, "")
        return tuple(sorted(set(paths)))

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
        if root is None or not root.is_dir or not relative_path or "\\" in relative_path:
            return "unknown", None, None
        current = root
        for component in relative_path.split("/"):
            if component in ("", ".", "..") or not current.is_dir:
                return "unknown", None, None
            if not exact_name(current):
                return "unknown", None, None
            try:
                child = lookup_child(current, component)
            except AmbiguousScanName:
                return "unknown", None, None
            if child is None:
                return "absent", None, None
            current = child
        if current.is_dir:
            return "directory", None, None
        if type(current.mtime_ns) is not int or type(current.size) is not int:
            return "unknown", None, None
        return "file", current.size, current.mtime_ns

    def is_remote_leaf_path(self, file_id: str, relative_path: str) -> bool:
        """Whether a source-root-relative leaf is currently remote-listed."""
        remote_file = self.__remote_file(file_id)
        if remote_file is None or not relative_path:
            return False
        current = remote_file
        for component in relative_path.split("/"):
            if not current.is_dir:
                return False
            current = next((child for child in current.iter_children() if child.name == component), None)
            if current is None:
                return False
        return not current.is_dir

    @staticmethod
    def __has_incomplete_remote_file_children(model_file: ModelFile) -> bool:
        frontier = deque(model_file.iter_children())
        while frontier:
            child_file = frontier.popleft()
            if child_file.is_dir:
                frontier.extend(child_file.iter_children())
            elif child_file.remote_size is not None and \
                    (child_file.local_size is None or child_file.local_size < child_file.remote_size):
                return True
        return False

    @staticmethod
    def __has_remote_transferable_content(
            remote_file: Optional[SystemFile],
            child_predicate: Optional[Callable[[SystemFile], bool]] = None,
    ) -> bool:
        """Return whether a remote node contains a transferable file.

        Directory metadata alone is not transferable content. The remote scan
        has already been filtered for exclusions before it reaches the builder,
        so this recursive check also naturally ignores excluded descendants.
        A file is content even when its size is zero.
        """
        if remote_file is None:
            return False
        if not remote_file.is_dir:
            return True
        recurse = child_predicate or ModelBuilder.__has_remote_transferable_content
        return any(
            recurse(child)
            for child in remote_file.iter_children()
        )

    @staticmethod
    def __build_local_predicate_key(
            predicate: str, remote_file: Optional[SystemFile], local_file: Optional[SystemFile],
    ) -> tuple[object, ...]:
        """Identify one immutable-enough source-subtree predicate input.

        SystemFile is mutable and intentionally unhashable.  A build owns its
        source trees for the duration of reconciliation, so object identity is
        the safe scope; include the fields read by the predicates to avoid
        reusing a result if a test or an unusual source adapter mutates a node
        during that build.
        """
        def state(file: Optional[SystemFile]) -> object:
            if file is None:
                return None
            return id(file), file.is_dir, file.size, file.is_staging, file.has_staging_collision

        return predicate, state(remote_file), state(local_file)

    def __build_local_remote_transferable_content(
            self, remote_file: Optional[SystemFile],
            cache: dict[tuple[object, ...], bool],
    ) -> bool:
        if remote_file is None:
            return False
        if not remote_file.is_dir:
            return True
        key = self.__build_local_predicate_key("remote_transferable", remote_file, None)
        if key in cache:
            return cache[key]
        result = ModelBuilder.__has_remote_transferable_content(
            remote_file,
            child_predicate=lambda child: self.__build_local_remote_transferable_content(
                child, cache
            ),
        )
        cache[key] = result
        return result

    @staticmethod
    def __normalize_download_progress(percent_local: Optional[int | float]) -> Optional[int]:
        if percent_local is None:
            return None
        if type(percent_local) == float:
            # Treat fractional values below 1.0 as 0-1 progress fractions.
            # Keep an exact 1.0 as a literal 1% reading rather than 100%.
            if percent_local < 1:
                return int(round(percent_local * 100))
            return int(round(percent_local))
        return int(percent_local)

    def __is_lifecycle_revoked_status_identity(
            self, file_id: str, job_id: Optional[int], job_type: Optional[str],
    ) -> bool:
        revoked = self.__lifecycle_revoked_status_identities.get(file_id)
        if revoked is None or type(job_id) is not int:
            return False
        normalized_type = job_type.value if isinstance(job_type, LftpJobStatus.Type) else job_type
        return isinstance(normalized_type, str) and revoked == (job_id, normalized_type)

    @staticmethod
    def __transfer_state(value: object) -> _TransferState:
        if not isinstance(value, tuple):
            raise ModelError("Invalid transfer state")
        transfer_tuple = cast(tuple[object, ...], value)
        if len(transfer_tuple) != 5:
            raise ModelError("Invalid transfer state")
        size_local, size_remote, percent_local, speed, eta = transfer_tuple
        if size_local is not None and not isinstance(size_local, int):
            raise ModelError("Invalid local transfer size")
        if size_remote is not None and not isinstance(size_remote, int):
            raise ModelError("Invalid remote transfer size")
        if percent_local is not None and not isinstance(percent_local, (int, float)):
            raise ModelError("Invalid transfer progress")
        if speed is not None and not isinstance(speed, int):
            raise ModelError("Invalid transfer speed")
        if eta is not None and not isinstance(eta, int):
            raise ModelError("Invalid transfer ETA")
        return _TransferState(size_local, size_remote, percent_local, speed, eta)

    @staticmethod
    def __remote_indicates_newer_content(local_file: Optional[SystemFile],
                                         remote_file: Optional[SystemFile]) -> bool:
        if local_file is None or remote_file is None:
            return False
        if not ModelBuilder.__local_file_proves_download_completion(local_file, remote_file):
            return True
        # Display timestamps are naive local datetimes.  They cannot establish
        # ordering between the seedbox and controller when their timezones
        # differ, so retain the authoritative final file unless raw epoch
        # provenance proves the remote content is newer.
        local_mtime_second = ModelBuilder.__mtime_epoch_second(local_file)
        remote_mtime_second = ModelBuilder.__mtime_epoch_second(remote_file)
        if local_mtime_second is None or remote_mtime_second is None:
            return False
        return remote_mtime_second > local_mtime_second

    def __store_recent_live_transfer_snapshot(self,
                                              file_id: str,
                                              root_file_id: str,
                                              transfer_state: _TransferState,
                                              raw_transfer_state: Optional[_TransferState] = None,
                                              lftp_job_id: Optional[int] = None,
                                              lftp_job_type: Optional[str] = None,
                                              merge_matching_subset_floor: bool = True,
                                              resolve_root_alias: bool = True) -> None:
        subset_size_local = raw_transfer_state.size_local \
            if raw_transfer_state is not None else None
        subset_size_remote = raw_transfer_state.size_remote \
            if raw_transfer_state is not None else None
        if merge_matching_subset_floor and subset_size_local not in (None, 0):
            if resolve_root_alias:
                _, previous = self.__resolve_recent_live_transfer_snapshot(file_id, root_file_id)
            else:
                # A nested leaf has its own counters, not its root's subset.
                previous = self.__recent_live_transfer_snapshots.get(file_id)
            if previous is not None and previous.lftp_job_id == lftp_job_id and \
                    previous.lftp_job_type == lftp_job_type and \
                    previous.subset_size_local is not None:
                # MIRROR's normalized root value includes verified final
                # leaves, while the raw status carries only its discovered
                # subset. Preserve that subset floor too; otherwise a later
                # lower raw subset would make the next root normalization
                # subtract progress that was already published.
                subset_size_local = max(subset_size_local, previous.subset_size_local)
        if self.__is_lifecycle_revoked_status_identity(root_file_id, lftp_job_id, lftp_job_type):
            return
        snapshot = _RecentLiveTransferSnapshot(
            root_file_id=root_file_id,
            size_local=transfer_state.size_local,
            percent_local=ModelBuilder.__normalize_download_progress(transfer_state.percent_local),
            speed=transfer_state.speed,
            eta=transfer_state.eta,
            lftp_job_id=lftp_job_id,
            lftp_job_type=lftp_job_type,
            subset_size_local=subset_size_local,
            subset_size_remote=subset_size_remote,
        )
        if snapshot.size_local is None:
            return
        snapshot.updated_at_ns = time.monotonic_ns()
        self.__recent_live_transfer_snapshots[file_id] = snapshot
        self.__promote_recent_live_pget_snapshot_to_display_floor(
            file_id, root_file_id, snapshot, raw_transfer_state,
        )

    def __promote_recent_live_pget_snapshot_to_display_floor(
            self,
            file_id: str,
            root_file_id: str,
            snapshot: _RecentLiveTransferSnapshot,
            raw_transfer_state: Optional[_TransferState],
    ) -> None:
        """Synchronously hand off an accepted PGET snapshot to its display floor.

        This closes the interval before the updater's trailing harvest.  It
        intentionally mirrors that harvest's evidence requirements and only
        changes presentation state; lifecycle transitions still clear the map.
        """
        status = self.__lftp_statuses.get(root_file_id)
        remote = self.__remote_file(file_id)
        local = self.__active_files.get(root_file_id) or self.__local_file(file_id)
        raw = raw_transfer_state
        if status is not None and status.state == LftpJobStatus.State.RUNNING and \
                status.type == LftpJobStatus.Type.PGET and raw is not None and raw.size_local == 0:
            # A real zero is the existing reset boundary.  Retire the prior
            # presentation handoff before a later positive sample arrives.
            self.__persisted_display_progress_floors.pop(file_id, None)
            return
        if status is None or status.state != LftpJobStatus.State.RUNNING or \
                status.type != LftpJobStatus.Type.PGET or remote is None or remote.is_dir or \
                self.__is_stopped_file(file_id, remote, local, status) or \
                not getattr(local, "status_sidecar_ready", False) or raw is None or \
                type(raw.size_local) is not int or type(raw.size_remote) is not int or \
                not 0 < raw.size_local <= raw.size_remote <= remote.size or \
                type(remote.mtime_ns) is not int or snapshot.size_local is None or \
                not 0 < snapshot.size_local < remote.size:
            return
        percent = min(99, int(round(snapshot.size_local * 100 / remote.size)))
        self.__persisted_display_progress_floors[file_id] = (
            snapshot.size_local, percent, remote.size,
            remote.mtime_ns // 1_000_000_000, raw.size_remote,
        )

    def __store_retained_stopped_transfer_snapshot(self,
                                                   file_id: str,
                                                   root_file_id: str,
                                                   transfer_state: _TransferState,
                                                   raw_transfer_state: Optional[_TransferState] = None,
                                                   lftp_job_id: Optional[int] = None,
                                                   lftp_job_type: Optional[str] = None) -> None:
        if self.__is_lifecycle_revoked_status_identity(root_file_id, lftp_job_id, lftp_job_type):
            return
        snapshot = _RecentLiveTransferSnapshot(
            root_file_id=root_file_id,
            size_local=transfer_state.size_local,
            percent_local=ModelBuilder.__normalize_download_progress(transfer_state.percent_local),
            speed=transfer_state.speed,
            eta=transfer_state.eta,
            lftp_job_id=lftp_job_id,
            lftp_job_type=lftp_job_type,
            subset_size_local=raw_transfer_state.size_local if raw_transfer_state is not None else None,
            subset_size_remote=raw_transfer_state.size_remote if raw_transfer_state is not None else None,
        )
        if snapshot.size_local is None:
            return
        snapshot.updated_at_ns = time.monotonic_ns()
        self.__retained_stopped_transfer_snapshots[file_id] = snapshot

    @staticmethod
    def __candidate_snapshot_root_aliases(root_file_id: Optional[str]) -> List[str]:
        if root_file_id is None:
            return []
        alias_candidates: list[str] = [root_file_id]
        try:
            parsed_root = json.loads(root_file_id)
        except (TypeError, ValueError, json.JSONDecodeError):
            parsed_root = None
        if isinstance(parsed_root, list):
            parsed_items = cast(list[object], parsed_root)
            if len(parsed_items) == 2 and isinstance(parsed_items[1], str):
                alias_candidates.append(parsed_items[1])
        return list(dict.fromkeys(alias_candidates))

    @staticmethod
    def __get_transfer_snapshot_alias_keys(snapshot_store: dict[str, _RecentLiveTransferSnapshot],
                                           root_file_id: Optional[str],
                                           excluded_keys: Optional[Set[str]] = None) -> List[str]:
        root_aliases = ModelBuilder.__candidate_snapshot_root_aliases(root_file_id)
        if not root_aliases:
            return []
        excluded_keys = excluded_keys if excluded_keys is not None else set()
        alias_keys: list[str] = []
        for root_alias in root_aliases:
            if root_alias not in excluded_keys and root_alias in snapshot_store:
                alias_keys.append(root_alias)
        for stored_file_id, snapshot in snapshot_store.items():
            if stored_file_id in excluded_keys or stored_file_id in root_aliases:
                continue
            if snapshot.root_file_id in root_aliases:
                alias_keys.append(stored_file_id)
        return list(dict.fromkeys(alias_keys))

    def __resolve_transfer_snapshot(self,
                                    snapshot_store: dict[str, _RecentLiveTransferSnapshot],
                                    file_id: str,
                                    root_file_id: Optional[str] = None
                                    ) -> Tuple[Optional[str], Optional[_RecentLiveTransferSnapshot]]:
        snapshot = snapshot_store.get(file_id)
        if snapshot is not None:
            return file_id, snapshot
        if root_file_id is None:
            return None, None
        alias_keys = self.__get_transfer_snapshot_alias_keys(snapshot_store, root_file_id, {file_id})
        if len(alias_keys) == 1:
            alias_key = alias_keys[0]
            return alias_key, snapshot_store.get(alias_key)
        return None, None

    @staticmethod
    def __promote_transfer_snapshot(snapshot_store: dict[str, _RecentLiveTransferSnapshot],
                                    resolved_file_id: Optional[str],
                                    canonical_file_id: str,
                                    canonical_root_file_id: Optional[str]
                                    ) -> Optional[_RecentLiveTransferSnapshot]:
        if resolved_file_id is None:
            return None
        snapshot = snapshot_store.get(resolved_file_id)
        if snapshot is None:
            return None
        if canonical_root_file_id is not None:
            snapshot.root_file_id = canonical_root_file_id
        if resolved_file_id != canonical_file_id:
            snapshot_store.pop(resolved_file_id, None)
            snapshot_store[canonical_file_id] = snapshot
        return snapshot

    def __resolve_retained_stopped_transfer_snapshot(
            self,
            file_id: str,
            root_file_id: Optional[str] = None) -> Tuple[Optional[str], Optional[_RecentLiveTransferSnapshot]]:
        resolved_file_id, snapshot = self.__resolve_transfer_snapshot(
            self.__retained_stopped_transfer_snapshots,
            file_id,
            root_file_id
        )
        promoted_snapshot = self.__promote_transfer_snapshot(
            self.__retained_stopped_transfer_snapshots,
            resolved_file_id,
            file_id,
            root_file_id
        )
        if promoted_snapshot is not None:
            return file_id, promoted_snapshot
        return resolved_file_id, snapshot

    def __resolve_recent_live_transfer_snapshot(
            self,
            file_id: str,
            root_file_id: Optional[str] = None) -> Tuple[Optional[str], Optional[_RecentLiveTransferSnapshot]]:
        resolved_file_id, snapshot = self.__resolve_transfer_snapshot(
            self.__recent_live_transfer_snapshots,
            file_id,
            root_file_id
        )
        promoted_snapshot = self.__promote_transfer_snapshot(
            self.__recent_live_transfer_snapshots,
            resolved_file_id,
            file_id,
            root_file_id
        )
        if promoted_snapshot is not None:
            return file_id, promoted_snapshot
        return resolved_file_id, snapshot

    def __resolve_transfer_checkpoint_snapshot(
            self, file_id: str, root_file_id: str,
            lftp_job_id: Optional[int], lftp_job_type: Optional[LftpJobStatus.Type],
            raw_size_local: Optional[int],
    ) -> Tuple[Optional[str], Optional[_RecentLiveTransferSnapshot]]:
        resolved, snapshot = self.__resolve_recent_live_transfer_snapshot_for_job(
            file_id, root_file_id, lftp_job_id, lftp_job_type,
        )
        if snapshot is None and raw_size_local == 0:
            # A stopped owner can have retired its recent-live snapshot. Its
            # retained raw counters still distinguish resume from first start.
            return self.__resolve_retained_stopped_transfer_snapshot(file_id, root_file_id)
        return resolved, snapshot

    def __resolve_recent_live_transfer_snapshot_for_job(
            self,
            file_id: str,
            root_file_id: Optional[str],
            lftp_job_id: Optional[int],
            lftp_job_type: Optional[LftpJobStatus.Type | str],
    ) -> Tuple[Optional[str], Optional[_RecentLiveTransferSnapshot]]:
        """Prefer an aliased recent snapshot for the current LFTP identity.

        Scoped and legacy roots can coexist briefly while a status/scan
        handoff is being reconciled.  The ordinary resolver intentionally
        prefers an exact key, but that key may belong to an older job while a
        same-job accepted projection remains under the other root alias.
        Select the matching identity before falling back to the ordinary
        resolver; a reset or replacement job therefore still fails closed.
        """
        if type(lftp_job_id) is not int:
            return self.__resolve_recent_live_transfer_snapshot(file_id, root_file_id)
        normalized_type = lftp_job_type.value if isinstance(
            lftp_job_type, LftpJobStatus.Type,
        ) else lftp_job_type
        if not isinstance(normalized_type, str) or not normalized_type:
            return self.__resolve_recent_live_transfer_snapshot(file_id, root_file_id)

        aliases = set(self.__candidate_snapshot_root_aliases(root_file_id))
        aliases.update(self.__candidate_snapshot_root_aliases(file_id))
        requested_pair_id = self.__file_id_path_pair_id(file_id)
        if requested_pair_id is None:
            requested_pair_id = self.__file_id_path_pair_id(root_file_id or "")

        requested_path, _ = self.__completion_file_path(file_id)
        root_path, _ = self.__completion_file_path(root_file_id or file_id)

        def is_nested_root_candidate(snapshot_key: str) -> bool:
            candidate_path, _ = self.__completion_file_path(snapshot_key)
            return requested_path == root_path and isinstance(root_path, str) and \
                isinstance(candidate_path, str) and \
                candidate_path.replace("\\", "/").startswith(root_path.replace("\\", "/").rstrip("/") + "/")

        def is_scoped_candidate(snapshot_key: str, snapshot: _RecentLiveTransferSnapshot) -> bool:
            if is_nested_root_candidate(snapshot_key):
                return False
            if snapshot_key != file_id and snapshot.root_file_id not in aliases:
                return False
            snapshot_root_pair_id = self.__file_id_path_pair_id(snapshot.root_file_id)
            snapshot_key_pair_id = self.__file_id_path_pair_id(snapshot_key)
            if snapshot_key == file_id:
                # An exact scoped key is authoritative, but reject an
                # impossible cross-pair root identity rather than letting an
                # exact key bypass pair isolation.
                return requested_pair_id is None or snapshot_root_pair_id in (None, requested_pair_id)
            if requested_pair_id is None:
                # An unscoped legacy root cannot safely borrow a scoped
                # snapshot from an arbitrary Path Pair.
                return snapshot_root_pair_id is None and snapshot_key_pair_id is None
            return snapshot_root_pair_id == requested_pair_id or snapshot_key_pair_id == requested_pair_id

        def is_revoked(snapshot: _RecentLiveTransferSnapshot) -> bool:
            return any(
                candidate_id is not None and
                self.__is_lifecycle_revoked_status_identity(
                    candidate_id, lftp_job_id, normalized_type,
                )
                for candidate_id in (file_id, root_file_id, snapshot.root_file_id)
            )

        candidates: list[tuple[str, _RecentLiveTransferSnapshot]] = []
        for snapshot_key, snapshot in self.__recent_live_transfer_snapshots.items():
            if not is_scoped_candidate(snapshot_key, snapshot) or \
                    snapshot.lftp_job_id != lftp_job_id or \
                    snapshot.lftp_job_type != normalized_type or is_revoked(snapshot):
                continue
            candidates.append((snapshot_key, snapshot))

        selected: Optional[tuple[str, _RecentLiveTransferSnapshot]] = None
        if candidates:
            def progress_key(candidate: tuple[str, _RecentLiveTransferSnapshot]) -> tuple[int, int]:
                snapshot = candidate[1]
                size = snapshot.size_local if type(snapshot.size_local) is int else -1
                percent = self.__normalize_download_progress(snapshot.percent_local)
                return size, percent if percent is not None else -1

            # A newer zero is an explicit reset boundary; otherwise retain the
            # greatest accepted progress and use the real update timestamp to
            # break ties.  Never use dict insertion order as recency.
            zero_candidates = [candidate for candidate in candidates if candidate[1].size_local == 0]
            nonzero_candidates = [candidate for candidate in candidates if candidate[1].size_local != 0]
            if zero_candidates and (
                    not nonzero_candidates or
                    max(candidate[1].updated_at_ns for candidate in zero_candidates) >=
                    max(candidate[1].updated_at_ns for candidate in nonzero_candidates)
            ):
                selected = max(zero_candidates, key=lambda candidate: (
                    candidate[1].updated_at_ns,
                    candidate[0] == file_id,
                ))
            elif nonzero_candidates:
                best_progress = max(progress_key(candidate) for candidate in nonzero_candidates)
                best_candidates = [
                    candidate for candidate in nonzero_candidates
                    if progress_key(candidate) == best_progress
                ]
                best_updated_at = max(candidate[1].updated_at_ns for candidate in best_candidates)
                best_candidates = [
                    candidate for candidate in best_candidates
                    if candidate[1].updated_at_ns == best_updated_at
                ]
                if len(best_candidates) == 1:
                    selected = best_candidates[0]
                else:
                    # A scoped exact match is safe.  Tied aliases are not;
                    # preserve the existing fail-closed ambiguity policy.
                    exact_candidates = [candidate for candidate in best_candidates if candidate[0] == file_id]
                    if len(exact_candidates) == 1:
                        selected = exact_candidates[0]

        if selected is not None:
            resolved_file_id, _ = selected
            promotion_root_file_id = file_id if requested_pair_id is not None else root_file_id
            promoted_snapshot = self.__promote_transfer_snapshot(
                self.__recent_live_transfer_snapshots,
                resolved_file_id,
                file_id,
                promotion_root_file_id,
            )
            if promoted_snapshot is not None:
                return file_id, promoted_snapshot

        if requested_pair_id is not None:
            # A scoped lookup may not fall back to the ordinary resolver:
            # its singleton legacy-alias promotion can assign an unscoped or
            # wrong-pair snapshot to this canonical file id.
            return None, None

        resolved_file_id, snapshot = self.__resolve_transfer_snapshot(
            self.__recent_live_transfer_snapshots, file_id, root_file_id,
        )
        if resolved_file_id is not None and is_nested_root_candidate(resolved_file_id):
            return None, None
        resolved_file_id, snapshot = self.__resolve_recent_live_transfer_snapshot(file_id, root_file_id)
        if snapshot is not None and snapshot.lftp_job_id == lftp_job_id and \
                snapshot.lftp_job_type == normalized_type and (
                    is_revoked(snapshot) or not is_scoped_candidate(resolved_file_id or "", snapshot)
                ):
            # Do not fall through to an exact/unique alias that has the
            # revoked identity or cannot be tied to this Path Pair.
            return None, None
        return resolved_file_id, snapshot

    def __evict_retained_stopped_transfer_snapshots(self,
                                                    resolved_file_id: str,
                                                    root_file_id: Optional[str] = None) -> None:
        self.__retained_stopped_transfer_snapshots.pop(resolved_file_id, None)

    def __evict_transfer_completion_snapshots(self,
                                              file_id: str,
                                              root_file_id: Optional[str] = None) -> None:
        recent_snapshot_key, _ = self.__resolve_recent_live_transfer_snapshot(file_id, root_file_id)
        if recent_snapshot_key is not None:
            self.__recent_live_transfer_snapshots.pop(recent_snapshot_key, None)

        retained_snapshot_key, _ = self.__resolve_retained_stopped_transfer_snapshot(file_id, root_file_id)
        if retained_snapshot_key is not None:
            self.__retained_stopped_transfer_snapshots.pop(retained_snapshot_key, None)

    @staticmethod
    def __resolve_root_file_id(file_id: str,
                               root_remote: Optional[SystemFile],
                               root_local: Optional[SystemFile]) -> str:
        if root_remote is not None:
            return ModelBuilder.__root_file_id(root_remote.name, root_remote.path_pair_id)
        if root_local is not None:
            return ModelBuilder.__root_file_id(root_local.name, root_local.path_pair_id)
        return file_id

    @staticmethod
    def __build_retained_transfer_state(size_local: Optional[int],
                                        size_remote: Optional[int],
                                        percent_local: Optional[int | float]) -> Optional[_TransferState]:
        if size_local is None:
            return None
        return _TransferState(
            size_local,
            size_remote,
            ModelBuilder.__normalize_download_progress(percent_local),
            None,
            None
        )

    def __sweep_recent_live_transfer_snapshots(self, seen_file_ids: Optional[Set[str]] = None) -> None:
        for file_id, snapshot in list(self.__recent_live_transfer_snapshots.items()):
            root_status = self.__lftp_statuses.get(snapshot.root_file_id)
            if self.__is_stopped_file(file_id) or self.__is_stopped_file(snapshot.root_file_id, status=root_status):
                if seen_file_ids is not None and file_id not in seen_file_ids:
                    self.__recent_live_transfer_snapshots.pop(file_id, None)
                continue
            if self.__lftp_statuses.get(snapshot.root_file_id) is not None:
                continue
            if seen_file_ids is not None and file_id not in seen_file_ids:
                self.__recent_live_transfer_snapshots.pop(file_id, None)

    def __evict_recent_live_transfer_snapshots(self, root_file_id: str) -> None:
        for file_id, snapshot in list(self.__recent_live_transfer_snapshots.items()):
            if snapshot.root_file_id == root_file_id:
                self.__recent_live_transfer_snapshots.pop(file_id, None)

    def __has_pending_recent_live_transfer_snapshots(self) -> bool:
        for file_id, snapshot in self.__recent_live_transfer_snapshots.items():
            root_status = self.__lftp_statuses.get(snapshot.root_file_id)
            if self.__is_stopped_file(file_id) or self.__is_stopped_file(snapshot.root_file_id, status=root_status):
                continue
            if self.__lftp_statuses.get(snapshot.root_file_id) is None:
                return True
        return False

    def __get_recent_live_transfer_state(self,
                                         file_id: str,
                                         remote: Optional[SystemFile],
                                         local: Optional[SystemFile],
                                         root_remote: Optional[SystemFile] = None,
                                         root_local: Optional[SystemFile] = None,
                                         matching_lftp_job_id: Optional[int] = None,
                                         matching_lftp_job_type: Optional[LftpJobStatus.Type | str] = None,
                                         ) -> Optional[_TransferState]:
        # A cold build can ask for this at every node before any transfer exists.
        if not self.__recent_live_transfer_snapshots:
            return None
        root_file_id = self.__resolve_root_file_id(file_id, root_remote, root_local)
        if matching_lftp_job_id is not None:
            resolved_file_id, snapshot = self.__resolve_recent_live_transfer_snapshot_for_job(
                file_id,
                root_file_id,
                matching_lftp_job_id,
                matching_lftp_job_type,
            )
        else:
            resolved_file_id, snapshot = self.__resolve_recent_live_transfer_snapshot(file_id, root_file_id)
        if snapshot is None:
            return None
        root_status = self.__lftp_statuses.get(snapshot.root_file_id)
        stop_remote = root_remote if root_remote is not None else remote
        stop_local = root_local if root_local is not None else local
        if self.__is_stopped_file(snapshot.root_file_id, stop_remote, stop_local, root_status):
            self.__recent_live_transfer_snapshots.pop(
                resolved_file_id if resolved_file_id is not None else file_id,
                None
            )
            return None
        current_status = self.__lftp_statuses.get(snapshot.root_file_id)
        if current_status is not None and matching_lftp_job_id is None:
            return None
        if current_status is not None and snapshot.lftp_job_id != matching_lftp_job_id:
            # A counterless status from an older job can arrive after a
            # newer direct projection. Retain that newer snapshot through an
            # unrelated authoritative reconciliation; a usable counter or a
            # newer identity still supersedes it and fails closed.
            try:
                current_state = self.__transfer_state(current_status.total_transfer_state)
            except (ModelError, TypeError, ValueError, AttributeError):
                current_state = None
            older_counterless_status = current_status.state == LftpJobStatus.State.RUNNING and \
                type(current_status.id) is int and type(snapshot.lftp_job_id) is int and \
                snapshot.lftp_job_id > current_status.id and current_state is not None and \
                current_state.size_local is None and current_state.percent_local is None and \
                snapshot.lftp_job_type == getattr(getattr(current_status, "type", None), "value", None)
            if not older_counterless_status:
                self.__recent_live_transfer_snapshots.pop(
                    resolved_file_id if resolved_file_id is not None else file_id,
                    None
                )
                return None
        if current_status is not None and snapshot.lftp_job_type != \
                getattr(getattr(current_status, "type", None), "value", None):
            self.__recent_live_transfer_snapshots.pop(
                resolved_file_id if resolved_file_id is not None else file_id,
                None
            )
            return None
        if remote is None or local is None or snapshot.size_local is None:
            self.__recent_live_transfer_snapshots.pop(
                resolved_file_id if resolved_file_id is not None else file_id,
                None
            )
            return None
        local_snapshot_caught_up = self.__local_transfer_snapshot_is_caught_up(
            local, remote, snapshot.size_local
        )
        if local_snapshot_caught_up and matching_lftp_job_id is None:
            self.__recent_live_transfer_snapshots.pop(
                resolved_file_id if resolved_file_id is not None else file_id,
                None
            )
            return None

        observed_size_local = snapshot.size_local
        if matching_lftp_job_id is not None and remote is not None and local is not None:
            if remote.is_dir:
                observed_size_local = max(
                    observed_size_local,
                    ModelBuilder.__authoritative_remote_leaf_progress_bytes(remote, local),
                )
            elif self.__is_authoritative_local_file(local):
                observed_size_local = max(observed_size_local, min(local.size, remote.size))

        return _TransferState(
            observed_size_local,
            remote.size,
            snapshot.percent_local,
            snapshot.speed,
            snapshot.eta
        )

    @staticmethod
    def __has_clear_transfer_reset_signal(local: Optional[SystemFile],
                                          current_transfer_state: _TransferState,
                                          retained_snapshot: _RecentLiveTransferSnapshot) -> bool:
        # LFTP formats positive sub-1% byte reports as 0%.  Only a confirmed
        # zero-byte report can reset a retained same-lifecycle progress floor.
        return current_transfer_state.size_local == 0

    def __coalesce_retained_stopped_transfer_state(self,
                                                   file_id: str,
                                                   root_file_id: Optional[str],
                                                   remote: Optional[SystemFile],
                                                   local: Optional[SystemFile],
                                                   current_transfer_state: _TransferState,
                                                   raw_transfer_state: Optional[_TransferState] = None,
                                                   lftp_job_id: Optional[int] = None,
                                                   lftp_job_type: Optional[LftpJobStatus.Type] = None,
                                                   ) -> _TransferState:
        retained_snapshot_key, retained_snapshot = self.__resolve_retained_stopped_transfer_snapshot(
            file_id,
            root_file_id
        )
        if retained_snapshot is None or retained_snapshot.size_local is None:
            return current_transfer_state
        current_job_type = lftp_job_type.value if isinstance(
            lftp_job_type, LftpJobStatus.Type,
        ) else lftp_job_type
        if retained_snapshot.lftp_job_id != lftp_job_id or \
                retained_snapshot.lftp_job_type != current_job_type:
            self.__evict_retained_stopped_transfer_snapshots(
                retained_snapshot_key if retained_snapshot_key is not None else file_id,
                retained_snapshot.root_file_id
            )
            return current_transfer_state
        if lftp_job_type == LftpJobStatus.Type.MIRROR and raw_transfer_state is not None:
            # The combined state includes verified final leaves, so a raw zero
            # report must reach this boundary before it is turned into the
            # final-only value. A replacement MIRROR job is also a new
            # lifecycle and cannot inherit a stopped floor from the old one.
            if raw_transfer_state.size_local == 0:
                self.__evict_retained_stopped_transfer_snapshots(
                    retained_snapshot_key if retained_snapshot_key is not None else file_id,
                    retained_snapshot.root_file_id
                )
                return current_transfer_state
        if self.__has_clear_transfer_reset_signal(local, current_transfer_state, retained_snapshot):
            self.__evict_retained_stopped_transfer_snapshots(
                retained_snapshot_key if retained_snapshot_key is not None else file_id,
                retained_snapshot.root_file_id
            )
            return current_transfer_state
        current_percent = ModelBuilder.__normalize_download_progress(current_transfer_state.percent_local)
        retained_percent = retained_snapshot.percent_local
        size_has_caught_up = current_transfer_state.size_local is not None and \
            current_transfer_state.size_local >= retained_snapshot.size_local
        percent_has_caught_up = retained_percent is None or \
            (current_percent is not None and current_percent >= retained_percent)
        if size_has_caught_up and percent_has_caught_up:
            self.__evict_retained_stopped_transfer_snapshots(
                retained_snapshot_key if retained_snapshot_key is not None else file_id,
                retained_snapshot.root_file_id
            )
            return current_transfer_state
        coalesced_size_local = retained_snapshot.size_local
        if size_has_caught_up:
            coalesced_size_local = current_transfer_state.size_local
        coalesced_percent_local = retained_percent
        if percent_has_caught_up:
            coalesced_percent_local = current_percent
        return _TransferState(
            coalesced_size_local,
            remote.size if remote is not None else current_transfer_state.size_remote,
            coalesced_percent_local,
            current_transfer_state.speed,
            current_transfer_state.eta
        )

    def __get_retained_stopped_transfer_state_without_live_progress(
            self,
            file_id: str,
            root_file_id: Optional[str],
            remote: Optional[SystemFile],
            local: Optional[SystemFile],
            preserve_when_local_growth_only: bool = False,
            lftp_job_id: Optional[int] = None,
            lftp_job_type: Optional[str] = None) -> Optional[_TransferState]:
        retained_snapshot_key, retained_snapshot = self.__resolve_retained_stopped_transfer_snapshot(
            file_id,
            root_file_id
        )
        if retained_snapshot is None or retained_snapshot.size_local is None:
            return None
        if lftp_job_id is not None or lftp_job_type is not None:
            if retained_snapshot.lftp_job_id != lftp_job_id or \
                    retained_snapshot.lftp_job_type != lftp_job_type:
                self.__evict_retained_stopped_transfer_snapshots(
                    retained_snapshot_key if retained_snapshot_key is not None else file_id,
                    retained_snapshot.root_file_id
                )
                return None
        if self.__local_transfer_snapshot_is_caught_up(local, remote):
            self.__evict_transfer_completion_snapshots(
                file_id,
                root_file_id
            )
            return None
        if local is not None and ModelBuilder.__is_authoritative_local_file(local):
            if local.size == 0:
                self.__evict_retained_stopped_transfer_snapshots(
                    retained_snapshot_key if retained_snapshot_key is not None else file_id,
                    retained_snapshot.root_file_id
                )
                return None
            if local.size > retained_snapshot.size_local and \
                    not preserve_when_local_growth_only and \
                    not (remote is not None and remote.is_dir):
                return None
        return self.__build_retained_transfer_state(
            retained_snapshot.size_local,
            remote.size if remote is not None else None,
            retained_snapshot.percent_local
        )

    def __get_retained_recent_transfer_state(self,
                                             file_id: str,
                                             remote: Optional[SystemFile],
                                             local: Optional[SystemFile],
                                             root_remote: Optional[SystemFile] = None,
                                             root_local: Optional[SystemFile] = None) -> Optional[_TransferState]:
        root_file_id = self.__resolve_root_file_id(file_id, root_remote, root_local)
        resolved_file_id, snapshot = self.__resolve_recent_live_transfer_snapshot(file_id, root_file_id)
        if snapshot is None:
            return None
        if snapshot.size_local is None:
            self.__recent_live_transfer_snapshots.pop(
                resolved_file_id if resolved_file_id is not None else file_id,
                None
            )
            return None
        if self.__local_transfer_snapshot_is_caught_up(local, remote):
            self.__evict_transfer_completion_snapshots(file_id, root_file_id)
            return None
        if remote is None:
            return self.__build_retained_transfer_state(snapshot.size_local, None, snapshot.percent_local)
        return self.__build_retained_transfer_state(snapshot.size_local, remote.size, snapshot.percent_local)

    @staticmethod
    def __staged_remote_leaf_bytes(
            remote_file: Optional[SystemFile],
            local_file: Optional[SystemFile],
            selected_file_ids: Optional[Set[str]] = None,
            file_id: Optional[str] = None) -> int:
        """Count staged bytes only on remote-matching leaves."""
        if remote_file is None or local_file is None or \
                remote_file.is_dir != local_file.is_dir or \
                getattr(local_file, "has_staging_collision", False):
            return 0
        if not remote_file.is_dir:
            if selected_file_ids is not None and file_id not in selected_file_ids:
                return 0
            if not getattr(local_file, "is_staging", False) or \
                    not getattr(local_file, "status_sidecar_ready", False):
                return 0
            return min(local_file.size, remote_file.size)
        local_children = {child.name: child for child in local_file.iter_children()}
        return sum(
            ModelBuilder.__staged_remote_leaf_bytes(
                remote_child,
                local_children.get(remote_child.name),
                selected_file_ids,
                ModelFile.build_file_id(
                    (ModelBuilder.__completion_file_path(file_id)[0] or "") + "/" + remote_child.name,
                    ModelBuilder.__completion_file_path(file_id)[1],
                ) if selected_file_ids is not None else None,
            )
            for remote_child in remote_file.iter_children()
        )

    def __get_stopped_staging_transfer_state_without_live_progress(
            self,
            remote: Optional[SystemFile],
            local: Optional[SystemFile]) -> Optional[_TransferState]:
        """Reconstruct stopped directory progress from the current staging scan."""
        if remote is None or local is None or not remote.is_dir or not local.is_dir:
            return None
        if ModelBuilder.__effective_local_tree_proves_completion(remote, local):
            return None
        staged_bytes = ModelBuilder.__staged_remote_leaf_bytes(remote, local)
        final_bytes = ModelBuilder.__trusted_final_leaf_bytes(remote, local)
        if staged_bytes == 0 and final_bytes == 0:
            return None

        staged_state = _TransferState(
            staged_bytes,
            remote.size,
            int(round((staged_bytes * 100) / remote.size)) if remote.size > 0 else None,
            None,
            None,
        )
        if ModelBuilder.__has_staging_descendant(local):
            return ModelBuilder.__combine_split_root_transfer_state(
                staged_state, remote, local,
            )
        return _TransferState(
            final_bytes,
            remote.size,
            int(round((final_bytes * 100) / remote.size)) if remote.size > 0 else None,
            None,
            None,
        )

    def __promote_recent_live_transfer_snapshot_to_stopped_floor(
            self,
            file_id: str,
            root_file_id: Optional[str]) -> None:
        _, snapshot = self.__resolve_recent_live_transfer_snapshot(
            file_id,
            root_file_id
        )
        if snapshot is None:
            return
        # Keep the recent-live copy available for the existing no-status
        # resume window; the retained copy provides the stopped floor once a
        # queued or running status returns.
        self.__retained_stopped_transfer_snapshots[file_id] = snapshot

    def set_active_files(self, active_files: List[SystemFile]) -> None:
        started_at = self.__begin_duration(DURATION_MODEL_BUILDER_SET_ACTIVE_FILES)
        try:
            previous_active_files = self.__active_files
            active_event = None
            previous_input_complete = self.__active_file_event_input_complete
            self.__active_file_event_input_complete = None
            next_active_file_ids: set[str] = set()
            next_active_files: dict[str, SystemFile] = {}
            numeric_active_roots = []
            for file in active_files:
                if file.path_pair_id is None:
                    matching_pair_ids = {
                        status.path_pair_id
                        for status in self.__lftp_statuses.values()
                        if status.name == file.name and status.path_pair_id is not None
                    }
                    if len(matching_pair_ids) == 1:
                        file.path_pair_id = next(iter(matching_pair_ids))
                # Active scanners read the staging path.  Some scanner paths do
                # not carry that location tag into their SystemFile roots, so make
                # the semantic boundary explicit here without changing sidecar or
                # collision metadata.
                self.__mark_active_tree_staging(file)
                self.__collect_active_file_ids(file, next_active_file_ids)
                next_active_files[self.__root_file_id(file.name, file.path_pair_id)] = file
                try:
                    tracer = getattr(self, "_ModelBuilder__numeric_progress_trace", None)
                    digest = opaque_trace_correlation(self.__root_file_id(file.name, file.path_pair_id))
                    if tracer is not None and tracer.numeric_subject_selected(digest):
                        cycle = self.__stop_resume_trace_cycle_context
                        numeric_active_roots.append((digest, file.size))
                except Exception:
                    pass
            if next_active_files != previous_active_files:
                self.__active_files = next_active_files
                self.__active_file_ids = next_active_file_ids
                touched_file_ids = {
                    file_id for file_id in set(previous_active_files).union(next_active_files)
                    if previous_active_files.get(file_id) != next_active_files.get(file_id)
                }
                for file_id in touched_file_ids:
                    self.__update_active_only_name_count(file_id)
                if self.__active_files_are_progress_equivalent(
                        previous_active_files, next_active_files, touched_file_ids,
                ):
                    self.__active_progress_equivalent_root_file_ids = set(touched_file_ids)
                else:
                    self.__active_progress_equivalent_root_file_ids.clear()
                    active_event = self.__invalidate_cache(
                        MODEL_BUILDER_INVALIDATION_ACTIVE_FILES,
                        touched_active_root_file_ids=touched_file_ids,
                    )
                if self.__active_files_are_direct_progress_equivalent(
                        previous_active_files, next_active_files, touched_file_ids,
                ):
                    self.__direct_progress_equivalent_root_file_ids = set(touched_file_ids)
                    self.__direct_progress_active_scan_equivalence_failure = None
                    self.__direct_progress_deferred_active_scan_root_file_ids = {
                        file_id for file_id in touched_file_ids
                        if self.__active_root_has_descendant_progress_or_mtime_change(
                            previous_active_files[file_id], next_active_files[file_id],
                        )
                    }
                else:
                    failure = self.__direct_progress_active_scan_equivalence_failure_reason(
                        previous_active_files, next_active_files, touched_file_ids,
                    )
                    self.__direct_progress_active_scan_equivalence_failure = failure
                    self.__direct_progress_active_scan_blocked_root_file_ids.update(touched_file_ids)
                    if failure in {"type", "pair", "sidecar", "collision", "topology"}:
                        self.__direct_progress_structural_blocked_root_file_ids.update(touched_file_ids)
                    self.__direct_progress_equivalent_root_file_ids.clear()
                    self.__direct_progress_deferred_active_scan_root_file_ids.clear()
            if self.__active_file_event_sink is not None:
                input_complete = type(active_files) in (list, tuple) and len(active_files) == len(next_active_files)
                self.__active_file_event_input_complete = input_complete
                if active_event is not None:
                    self.__record_active_file_event(
                        active_event, "scan_setter", previous_active_files, next_active_files,
                        current_input_complete=input_complete,
                        previous_input_complete=previous_input_complete,
                    )
            try:
                tracer = getattr(self, "_ModelBuilder__numeric_progress_trace", None)
                for digest, size in numeric_active_roots[:8]:
                    cycle = self.__stop_resume_trace_cycle_context
                    tracer.record_numeric(digest, "active_scan", {
                        "active_bytes": size, "active_adopted": True,
                        **cycle.get("active_scan_provenance", {}),
                        **cycle.get("input_provenance", {}),
                    })
            except Exception:
                pass
        finally:
            self.__finish_duration(DURATION_MODEL_BUILDER_SET_ACTIVE_FILES, started_at)

    @staticmethod
    def __active_root_identity_matches_except_progress(
            previous: SystemFile, current: SystemFile,
    ) -> bool:
        """Accept only a root byte-counter change; all tree facts stay exact."""
        return (
            previous.name == current.name and
            previous.name_lossy == current.name_lossy and
            previous.is_dir == current.is_dir and
            previous.timestamp_created == current.timestamp_created and
            previous.timestamp_modified == current.timestamp_modified and
            previous.mtime_ns == current.mtime_ns and
            previous.path_pair_id == current.path_pair_id and
            previous.path_pair_name == current.path_pair_name and
            previous.is_staging == current.is_staging and
            previous.has_staging_collision == current.has_staging_collision and
            previous.status_sidecar_ready == current.status_sidecar_ready and
            list(previous.iter_children()) == list(current.iter_children())
        )

    def __active_files_are_progress_equivalent(
            self,
            previous_files: dict[str, SystemFile], next_files: dict[str, SystemFile],
            touched_file_ids: set[str],
    ) -> bool:
        """Prove active input cannot alter the cached topology/lifecycle base."""
        if not touched_file_ids or touched_file_ids != self.__lftp_touched_root_file_ids:
            return False
        for file_id in touched_file_ids:
            previous = previous_files.get(file_id)
            current = next_files.get(file_id)
            status = self.__lftp_statuses.get(file_id)
            if previous is None or current is None or status is None or \
                    status.file_id != file_id or status.state != LftpJobStatus.State.RUNNING or \
                    not self.__active_root_identity_matches_except_progress(previous, current):
                return False
        return True

    @staticmethod
    def __active_root_identity_matches_except_progress_and_mtime(
            previous: SystemFile, current: SystemFile,
    ) -> bool:
        if not (
            previous.name == current.name and
            previous.name_lossy == current.name_lossy and
            previous.is_dir == current.is_dir and
            previous.timestamp_created == current.timestamp_created and
            previous.path_pair_id == current.path_pair_id and previous.path_pair_name == current.path_pair_name and
            previous.is_staging == current.is_staging and
            previous.has_staging_collision == current.has_staging_collision and
            previous.status_sidecar_ready == current.status_sidecar_ready
        ):
            return False

        previous_children = tuple(previous.iter_children())
        current_children = tuple(current.iter_children())
        return len(previous_children) == len(current_children) and all(
            ModelBuilder.__active_root_identity_matches_except_progress_and_mtime(
                previous_child, current_child,
            )
            for previous_child, current_child in zip(previous_children, current_children)
        )

    @staticmethod
    def __active_root_has_descendant_progress_or_mtime_change(
            previous: SystemFile, current: SystemFile,
    ) -> bool:
        if previous.size != current.size or \
                previous.timestamp_modified != current.timestamp_modified or \
                previous.mtime_ns != current.mtime_ns:
            return True
        previous_children = tuple(previous.iter_children())
        current_children = tuple(current.iter_children())
        if len(previous_children) != len(current_children):
            return False
        return any(
            previous_child.size != current_child.size or
            previous_child.timestamp_modified != current_child.timestamp_modified or
            previous_child.mtime_ns != current_child.mtime_ns or
            ModelBuilder.__active_root_has_descendant_progress_or_mtime_change(
                previous_child, current_child,
            )
            for previous_child, current_child in zip(previous_children, current_children)
        )

    def __active_files_are_direct_progress_equivalent(
            self, previous_files: dict[str, SystemFile], next_files: dict[str, SystemFile],
            touched_file_ids: set[str],
    ) -> bool:
        if not touched_file_ids or not touched_file_ids.issubset(self.__lftp_touched_root_file_ids):
            return False
        for file_id in touched_file_ids:
            previous, current, status = previous_files.get(file_id), next_files.get(file_id), self.__lftp_statuses.get(file_id)
            if previous is None or current is None or status is None or status.file_id != file_id or \
                    status.state != LftpJobStatus.State.RUNNING or not \
                    self.__active_root_identity_matches_except_progress_and_mtime(previous, current):
                return False
        return True

    @classmethod
    def __active_root_direct_progress_difference(
            cls, previous: SystemFile, current: SystemFile,
    ) -> Optional[str]:
        """Classify a strict active-tree mismatch without exposing a path."""
        if previous.name != current.name or previous.is_dir != current.is_dir:
            return "type"
        if previous.path_pair_id != current.path_pair_id or \
                previous.path_pair_name != current.path_pair_name:
            return "pair"
        if previous.is_staging != current.is_staging or \
                previous.status_sidecar_ready != current.status_sidecar_ready:
            return "sidecar"
        if previous.has_staging_collision != current.has_staging_collision:
            return "collision"
        if previous.timestamp_created != current.timestamp_created:
            return "metadata"
        previous_children = tuple(previous.iter_children())
        current_children = tuple(current.iter_children())
        if len(previous_children) != len(current_children):
            return "topology"
        for previous_child, current_child in zip(previous_children, current_children):
            difference = cls.__active_root_direct_progress_difference(previous_child, current_child)
            if difference is not None:
                return difference
        return None

    def __direct_progress_active_scan_equivalence_failure_reason(
            self, previous_files: dict[str, SystemFile], next_files: dict[str, SystemFile],
            touched_file_ids: set[str],
    ) -> str:
        if not touched_file_ids or not touched_file_ids.issubset(self.__lftp_touched_root_file_ids):
            return "root_set"
        for file_id in touched_file_ids:
            previous, current = previous_files.get(file_id), next_files.get(file_id)
            status = self.__lftp_statuses.get(file_id)
            if previous is None or current is None:
                return "unknown"
            if status is None or status.file_id != file_id or \
                    status.state != LftpJobStatus.State.RUNNING:
                return "status"
            difference = self.__active_root_direct_progress_difference(previous, current)
            if difference is not None:
                return difference
        return "unknown"

    def direct_progress_active_scan_equivalence_failure(self) -> Optional[str]:
        """Return the last fixed active-scan comparator classification."""
        return self.__direct_progress_active_scan_equivalence_failure

    def set_active_file_event_sink(self, sink: Optional[Callable[[_ActiveRenderEvent], None]]) -> None:
        self.__active_file_event_input_complete = None
        self.__active_file_event_sink = sink

    def set_active_scan_status_epoch(self, epoch: Optional[int]) -> None:
        self.__active_scan_status_epoch = epoch

    def pending_invalidation_events_for_detached_render(self):
        if len(self.__pending_invalidation_tokens) > _FALLBACK_COVERAGE_PENDING:
            return None
        return tuple(self.__pending_invalidation_tokens.items())

    @staticmethod
    def __compare_active_file_event_nodes(before, after, remaining):
        """Compare bounded in-memory inputs; an incomplete comparison proves nothing."""
        changes = set()
        work = [(before, after)]
        while work:
            remaining -= 1
            if remaining < 0:
                return None, remaining
            old, new = work.pop()
            if old is None or new is None:
                changes.add("membership")
                continue
            if type(old) is not SystemFile or type(new) is not SystemFile:
                return None, remaining
            old_witness, new_witness = old.active_stat_witness, new.active_stat_witness
            if old_witness is None or new_witness is None:
                # Preserve the old view-candidate contract when optional
                # evidence is unavailable, but never attest a creation delta.
                changes.add("active_stat_unavailable")
            elif old_witness != new_witness:
                changes.add("physical_input_changed")
            for name, old_value, new_value in (
                ("identity", (old.name, old.is_dir, old.path_pair_id, old.path_pair_name),
                             (new.name, new.is_dir, new.path_pair_id, new.path_pair_name)),
                ("size", old.size, new.size),
                ("mtime", (old.timestamp_modified, old.mtime_ns), (new.timestamp_modified, new.mtime_ns)),
                ("creation", old.timestamp_created, new.timestamp_created),
                ("staging", (old.is_staging, old.has_staging_origin), (new.is_staging, new.has_staging_origin)),
                ("collision", old.has_staging_collision, new.has_staging_collision),
                ("sidecar", old.status_sidecar_ready, new.status_sidecar_ready),
            ):
                if old_value != new_value:
                    changes.add(name)
            slots = remaining - len(work)
            old_children = tuple(islice(old.iter_children(), slots + 1))
            new_children = tuple(islice(new.iter_children(), slots + 1))
            if max(len(old_children), len(new_children)) > slots:
                return None, remaining
            old_names = tuple(child.name for child in old_children)
            new_names = tuple(child.name for child in new_children)
            if len(set(old_names)) != len(old_names) or len(set(new_names)) != len(new_names):
                return None, remaining
            if old_names != new_names:
                changes.add("topology")
            else:
                work.extend(zip(old_children, new_children))
        return changes, remaining

    def __record_active_file_event(self, token: int, producer: str, previous=None, current=None, *,
                                   current_input_complete=False, previous_input_complete=None) -> None:
        """Record internal evidence for same-job work that must stay pending."""
        sink = self.__active_file_event_sink
        if sink is None or producer != "scan_setter" or not current_input_complete or previous_input_complete is not True:
            return
        try:
            _, scope = self.__pending_invalidation_tokens[token]
            if not scope or len(scope) > _ACTIVE_FILE_EVENT_ROOT_LIMIT:
                return
            epoch = self.__active_scan_status_epoch
            if type(epoch) is not int:
                return
            jobs = []
            timestamp_update = False
            remaining = _ACTIVE_FILE_EVENT_NODE_LIMIT
            for key in sorted(scope):
                if self.__file_id_path_pair_id(key) is None:
                    return
                changes, remaining = self.__compare_active_file_event_nodes(previous.get(key), current.get(key), remaining)
                status = self.__lftp_statuses.get(key)
                if (not changes or changes - {"creation", "mtime", "size"} or status is None
                        or status.file_id != key or status.state is not LftpJobStatus.State.RUNNING
                        or key in self.__ambiguous_lftp_status_file_ids):
                    return
                timestamp_update |= "creation" in changes
                jobs.append((key, (status.id, status.type.value)))
            if not timestamp_update and scope != self.__direct_progress_equivalent_root_file_ids:
                return
            sink(_ActiveRenderEvent(token, epoch, tuple(jobs), timestamp_update))
        except Exception:
            # Missing evidence leaves the render on its ordinary route.
            pass

    def evict_active_file_ids(self, file_ids: Set[str]) -> None:
        """Drop exact active-scan roots during a completed move handoff."""
        if not file_ids:
            return
        removed_active_file_ids = set(self.__active_files).intersection(file_ids)
        retained_active_files = {
            root_file_id: active_file
            for root_file_id, active_file in self.__active_files.items()
            if root_file_id not in file_ids
        }
        if len(retained_active_files) == len(self.__active_files):
            return
        self.__active_files = retained_active_files
        self.__active_file_ids = set()
        for active_file in retained_active_files.values():
            self.__collect_active_file_ids(active_file, self.__active_file_ids)
        self.__invalidate_cache(
            MODEL_BUILDER_INVALIDATION_ACTIVE_FILES,
            touched_active_root_file_ids=removed_active_file_ids,
        )
        for file_id in removed_active_file_ids:
            self.__update_active_only_name_count(file_id)
        self.__active_file_event_input_complete = None

    @staticmethod
    def __prune_confirmed_local_descendant(
            source: SystemFile, path_segments: Tuple[str, ...],
    ) -> Tuple[Optional[SystemFile], int, bool]:
        """Copy only ancestors of an exact confirmed nested local deletion."""
        if not path_segments or not source.is_dir:
            return source, 0, False

        matches = 0
        changed = False
        removed_size = 0
        children = []
        target_name = path_segments[0]
        for child in source.iter_children():
            if child.name != target_name:
                children.append(child)
                continue
            matches += 1
            if len(path_segments) == 1:
                child_changed = True
                child_removed_size = child.size
                updated_child = None
            else:
                updated_child, child_removed_size, child_changed = \
                    ModelBuilder.__prune_confirmed_local_descendant(child, path_segments[1:])
            if child_changed:
                changed = True
                removed_size += child_removed_size
            if updated_child is not None:
                children.append(updated_child)
        if matches != 1 or not changed:
            return source, 0, False

        return ModelBuilder.__clone_system_file(
            source, children, aggregate_size=max(0, source.size - removed_size),
        ), removed_size, True

    @staticmethod
    def prune_confirmed_local_deletion(
            source: SystemFile, path_segments: Tuple[str, ...],
    ) -> Optional[SystemFile]:
        """Return the exact-root snapshot after a confirmed nested deletion."""
        if not path_segments:
            return None
        updated, _, changed = ModelBuilder.__prune_confirmed_local_descendant(
            source, path_segments,
        )
        return updated if changed else source

    @staticmethod
    def __completion_relative_path_segments(
            file_id: str, root: SystemFile, path_pair_id: Optional[str],
    ) -> Optional[Tuple[str, ...]]:
        """Resolve a model ID under one exact root without scanning other branches."""
        target_path, target_pair_id = ModelBuilder.__completion_file_path(file_id)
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

    def confirm_local_deletions(self, file_ids: Set[str]) -> None:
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
            local_bucket = self.__local_files_by_pair.get(pair_id)
            local_root = local_bucket.pop(file_id, None) if local_bucket is not None else None
            if local_root is not None:
                changed_file_ids.add(file_id)
            elif local_bucket is not None:
                for root_file_id, root in tuple(local_bucket.items()):
                    path_segments = self.__completion_relative_path_segments(
                        file_id, root, pair_id,
                    )
                    if path_segments is None:
                        continue
                    updated_root, _, changed = self.__prune_confirmed_local_descendant(
                        root, path_segments,
                    )
                    if changed:
                        if updated_root is None:
                            local_bucket.pop(root_file_id, None)
                        else:
                            local_bucket[root_file_id] = updated_root
                        changed_file_ids.add(file_id)
                        break
            if local_bucket is not None and not local_bucket:
                self.__local_files_by_pair.pop(pair_id, None)

            active_root = self.__active_files.pop(file_id, None)
            if active_root is not None:
                changed_file_ids.add(file_id)
            else:
                for root_file_id, root in tuple(self.__active_files.items()):
                    if root.path_pair_id != pair_id:
                        continue
                    path_segments = self.__completion_relative_path_segments(
                        file_id, root, pair_id,
                    )
                    if path_segments is None:
                        continue
                    updated_root, _, changed = self.__prune_confirmed_local_descendant(
                        root, path_segments,
                    )
                    if changed:
                        if updated_root is None:
                            self.__active_files.pop(root_file_id, None)
                        else:
                            self.__active_files[root_file_id] = updated_root
                        changed_file_ids.add(file_id)
                        break
            for snapshots in (
                self.__recent_live_transfer_snapshots,
                self.__retained_stopped_transfer_snapshots,
            ):
                for snapshot_id, snapshot in list(snapshots.items()):
                    if snapshot_id == file_id or snapshot.root_file_id == file_id:
                        snapshots.pop(snapshot_id, None)
                        changed_file_ids.add(file_id)
        if not changed_file_ids:
            return
        self.__active_file_ids = set()
        for active_file in self.__active_files.values():
            self.__collect_active_file_ids(active_file, self.__active_file_ids)
        self.__refresh_source_name_counts()
        self.__refresh_local_root_name_counts()
        self.__invalidate_cache(
            MODEL_BUILDER_INVALIDATION_CONFIRMED_LOCAL_DELETIONS,
            affected_file_ids=changed_file_ids,
        )

    @staticmethod
    def __mark_active_tree_staging(system_file: SystemFile) -> None:
        system_file.is_staging = True
        for child in system_file.iter_children():
            ModelBuilder.__mark_active_tree_staging(child)

    @staticmethod
    def __has_staging_descendant(system_file: SystemFile) -> bool:
        return getattr(system_file, "is_staging", False) or any(
            ModelBuilder.__has_staging_descendant(child)
            for child in system_file.iter_children()
        )

    @staticmethod
    def __has_staging_collision_descendant(system_file: SystemFile) -> bool:
        return system_file.has_staging_collision or any(
            ModelBuilder.__has_staging_collision_descendant(child)
            for child in system_file.iter_children()
        )

    @staticmethod
    def __clone_system_file(system_file: SystemFile,
                            children: Optional[List[SystemFile]] = None,
                            is_staging: Optional[bool] = None,
                            aggregate_size: Optional[int] = None) -> SystemFile:
        cloned = SystemFile(
            system_file.name,
            aggregate_size if aggregate_size is not None else
            sum(child.size for child in children) if children is not None else system_file.size,
            system_file.is_dir,
            time_created=system_file.timestamp_created,
            time_modified=system_file.timestamp_modified,
            is_staging=system_file.is_staging if is_staging is None else is_staging,
            mtime_ns=system_file.mtime_ns,
            has_staging_origin=system_file.has_staging_origin,
            name_lossy=system_file.name_lossy,
        )
        cloned.path_pair_id = system_file.path_pair_id
        cloned.path_pair_name = system_file.path_pair_name
        cloned.status_sidecar_ready = system_file.status_sidecar_ready
        cloned.has_staging_collision = system_file.has_staging_collision
        for child in children if children is not None else system_file.iter_children():
            cloned.add_child(child)
        return cloned

    @staticmethod
    def __has_verified_split_root_final_leaf(existing_file: SystemFile,
                                             remote_file: Optional[SystemFile],
                                             leaf_observer: Optional[Callable[
                                                 [SystemFile, SystemFile, bool], None
                                             ]] = None,
                                             queue_leaf_observer: Optional[Callable[
                                                 [SystemFile, SystemFile, bool], None
                                             ]] = None,
                                             active_file: Optional[SystemFile] = None,
                                             active_path_missing: bool = False,
                                             active_path_conflict: bool = False) -> bool:
        if remote_file is None or existing_file.is_dir != remote_file.is_dir:
            return False
        if queue_leaf_observer is not None and not active_path_missing and not active_path_conflict:
            if active_file is None:
                active_path_missing = True
            elif active_file.is_dir != existing_file.is_dir:
                active_path_conflict = True
        if not existing_file.is_dir:
            verified = not existing_file.has_staging_collision and \
                ModelBuilder.__is_verified_final_leaf(remote_file, existing_file)
            if leaf_observer is not None:
                try:
                    leaf_observer(remote_file, existing_file, verified)
                except Exception:
                    pass
            if queue_leaf_observer is not None:
                try:
                    queue_leaf_observer(
                        remote_file, existing_file,
                        active_path_missing and not active_path_conflict,
                    )
                except Exception:
                    pass
            return verified
        remote_children = {child.name: child for child in remote_file.iter_children()}
        active_children = {
            child.name: child for child in active_file.iter_children()
        } if queue_leaf_observer is not None and not active_path_missing and \
            not active_path_conflict and active_file is not None and active_file.is_dir else {}
        return any(
            ModelBuilder.__has_verified_split_root_final_leaf(
                child, remote_children.get(child.name), leaf_observer,
                queue_leaf_observer,
                active_children.get(child.name) if queue_leaf_observer is not None and
                not active_path_missing and not active_path_conflict else None,
                active_path_missing or (
                    queue_leaf_observer is not None and
                    not active_path_missing and not active_path_conflict and
                    child.name not in active_children
                ),
                active_path_conflict or (
                    queue_leaf_observer is not None and
                    not active_path_missing and not active_path_conflict and
                    child.name in active_children and
                    active_children[child.name].is_dir != child.is_dir
                ),
            )
            for child in existing_file.iter_children()
        )

    @staticmethod
    def __final_split_root_structure(existing_file: SystemFile,
                                     remote_file: Optional[SystemFile]) -> Optional[SystemFile]:
        """Retain final-only leaves matching portable Queue identity.

        This identity can contribute to existing local coverage when the
        remaining payload is complete. It does not establish strict raw-mtime
        identity or resolve an outstanding staging collision.
        """
        if remote_file is None or existing_file.is_dir != remote_file.is_dir or \
                not exact_name(remote_file) or not exact_name(existing_file):
            return None
        if not existing_file.is_dir:
            if not ModelBuilder.__leaf_matches_remote_queue_exclusion_identity(
                    remote_file, existing_file):
                return None
            return existing_file
        remote_children = child_index(remote_file)
        retained_children = [
            retained_child
            for child in child_index(existing_file).values() if child is not None
            if (retained_child := ModelBuilder.__final_split_root_structure(
                child, remote_children.get(child.name)
            )) is not None
        ]
        if not retained_children and existing_file.is_staging:
            return None
        return ModelBuilder.__clone_system_file(
            existing_file,
            retained_children,
            is_staging=False,
        )

    @staticmethod
    def __merge_active_split_root(existing_file: SystemFile,
                                  active_file: SystemFile,
                                  remote_file: Optional[SystemFile],
                                  split_leaf_observer: Optional[Callable[
                                      [SystemFile, SystemFile, SystemFile, bool], None
                                  ]] = None) -> SystemFile:
        """Overlay fresh staging state without hiding verified final leaves."""
        if existing_file.is_dir != active_file.is_dir:
            if remote_file is not None and existing_file.is_dir == remote_file.is_dir:
                # Keep the shape that matches the remote tree.  The competing
                # active shape is retained as ambiguity metadata so neither
                # this node nor its descendants can be trusted as final.
                merged = ModelBuilder.__clone_system_file(existing_file)
                merged.has_staging_collision = True
                return merged
            merged = ModelBuilder.__clone_system_file(active_file)
            merged.has_staging_collision = True
            return merged
        if existing_file.is_dir and active_file.is_dir:
            remote_children = {
                child.name: child for child in remote_file.iter_children()
            } if remote_file is not None and remote_file.is_dir else {}
            active_children = {child.name: child for child in active_file.iter_children()}
            merged_children: List[SystemFile] = []
            for existing_child in existing_file.iter_children():
                active_child = active_children.pop(existing_child.name, None)
                if active_child is None:
                    retained_final_child = ModelBuilder.__final_split_root_structure(
                        existing_child, remote_children.get(existing_child.name)
                    )
                    if retained_final_child is not None:
                        merged_children.append(retained_final_child)
                    continue
                merged_children.append(ModelBuilder.__merge_active_split_root(
                    existing_child,
                    active_child,
                    remote_children.get(existing_child.name),
                    split_leaf_observer,
                ))
            merged_children.extend(active_children.values())
            merged_children.sort(key=lambda child: child.name)
            merged = ModelBuilder.__clone_system_file(
                existing_file,
                merged_children,
                is_staging=existing_file.is_staging and active_file.is_staging,
            )
            if active_file.is_staging or active_file.has_staging_origin is True:
                merged.has_staging_origin = True
            merged.has_staging_collision = \
                existing_file.has_staging_collision or active_file.has_staging_collision
            return merged

        if not existing_file.is_dir and not active_file.is_dir and \
                not existing_file.is_staging and \
                remote_file is not None and \
                ModelBuilder.__leaf_matches_remote_identity(remote_file, existing_file):
            merged = ModelBuilder.__clone_system_file(existing_file)
            # The final copy always wins.  It is safe to reconcile only when
            # the staging duplicate independently carries the same portable
            # source identity; otherwise retain a terminal collision marker.
            active_matches_remote = ModelBuilder.__leaf_matches_remote_identity(remote_file, active_file)
            merged.has_staging_collision = not active_matches_remote
            if split_leaf_observer is not None:
                try:
                    split_leaf_observer(remote_file, existing_file, active_file, active_matches_remote)
                except Exception:
                    pass
            if active_file.is_staging or active_file.has_staging_origin is True:
                merged.has_staging_origin = True
            return merged

        merged = ModelBuilder.__clone_system_file(active_file)
        merged.has_staging_collision = existing_file.has_staging_collision or \
            active_file.has_staging_collision
        return merged

    @staticmethod
    def __directory_leaves_cover_remote(remote_file: Optional[SystemFile],
                                        local_file: Optional[SystemFile]) -> bool:
        """Whether every remote leaf has a non-ambiguous complete local leaf."""
        if remote_file is None or local_file is None or remote_file.is_dir != local_file.is_dir:
            return False
        if local_file.has_staging_collision:
            return False
        if not remote_file.is_dir:
            if local_file.is_staging:
                return local_file.size >= remote_file.size
            # Directory completion historically accepts a complete final leaf
            # without scan provenance; reserve raw-mtime identity for split-root
            # trust/exclusion.  Collision metadata still fails closed above.
            return local_file.size >= remote_file.size
        local_children = {child.name: child for child in local_file.iter_children()}
        remote_children = {child.name: child for child in remote_file.iter_children()}
        # A fresh active staging tree can contain obsolete or unrelated
        # entries.  They must not inflate a complete-looking directory into a
        # move candidate, while ordinary final-only local structure remains
        # non-blocking for compatibility with existing local scans.
        if any(
                child.has_staging_collision or ModelBuilder.__has_staging_descendant(child)
                for name, child in local_children.items()
                if name not in remote_children
        ):
            return False
        return all(
            ModelBuilder.__directory_leaves_cover_remote(
                remote_child, local_children.get(remote_child.name)
            )
            for remote_child in remote_children.values()
        )

    @staticmethod
    def __directory_leaves_cover_remote_for_presentation(
            remote_file: Optional[SystemFile], local_file: Optional[SystemFile],
            child_predicate: Optional[Callable[[SystemFile, Optional[SystemFile]], bool]] = None,
    ) -> bool:
        """Whether every remote leaf is locally complete for presentation.

        Presentation coverage is intentionally independent of unmatched local
        staging branches.  Those branches remain lifecycle ambiguity and are
        rejected by ``__directory_leaves_cover_remote`` and the strict
        completion predicates below; the model view only needs to report
        whether each remote leaf has a locally present complete counterpart.
        """
        if remote_file is None or local_file is None or remote_file.is_dir != local_file.is_dir:
            return False
        if local_file.has_staging_collision:
            return False
        if not remote_file.is_dir:
            return local_file.size >= remote_file.size
        local_children = {child.name: child for child in local_file.iter_children()}
        recurse = child_predicate or ModelBuilder.__directory_leaves_cover_remote_for_presentation
        return all(
            recurse(
                remote_child, local_children.get(remote_child.name)
            )
            for remote_child in remote_file.iter_children()
        )

    def __build_local_presentation_coverage(
            self, remote_file: Optional[SystemFile], local_file: Optional[SystemFile],
            cache: dict[tuple[object, ...], bool],
    ) -> bool:
        if remote_file is None or local_file is None or not remote_file.is_dir or not local_file.is_dir:
            return ModelBuilder.__directory_leaves_cover_remote_for_presentation(remote_file, local_file)
        key = self.__build_local_predicate_key("presentation_coverage", remote_file, local_file)
        if key in cache:
            return cache[key]
        result = ModelBuilder.__directory_leaves_cover_remote_for_presentation(
            remote_file,
            local_file,
            child_predicate=lambda child_remote, child_local: self.__build_local_presentation_coverage(
                child_remote, child_local, cache
            ),
        )
        cache[key] = result
        return result

    @staticmethod
    def __effective_local_tree_proves_completion(remote_file: Optional[SystemFile],
                                                 local_file: Optional[SystemFile]) -> bool:
        """Apply split-root collision and staging-extra completion rules."""
        if remote_file is None or local_file is None or remote_file.is_dir != local_file.is_dir:
            return False
        if local_file.has_staging_collision:
            return False
        if remote_file.is_dir:
            if ModelBuilder.__directory_leaves_cover_remote(remote_file, local_file):
                return True
            # Some backends only report a staged root total while a remote
            # child has no size.  With no scanned local children there is no
            # split-root branch (or staging-only extra) to arbitrate, so keep
            # the established root-total recovery behavior.
            return local_file.is_staging and not tuple(local_file.iter_children()) and \
                local_file.size >= remote_file.size
        return local_file.size >= remote_file.size

    @staticmethod
    def __effective_local_tree_covers_remote_leaves_allowing_collision(
            remote_file: Optional[SystemFile], local_file: Optional[SystemFile],
            leaf_observer: Optional[Callable[[SystemFile, SystemFile, bool], None]] = None,
            ancestor_has_collision: bool = False) -> bool:
        """Prove every remote leaf is locally complete without trusting extras.

        Terminal collision handling intentionally allows collision metadata on
        matched remote paths, but must not treat a root aggregate as complete
        when a remote leaf is partial or an unmatched staging branch inflates
        the byte total.
        """
        if remote_file is None or local_file is None or remote_file.is_dir != local_file.is_dir:
            return False
        if not remote_file.is_dir:
            if leaf_observer is not None:
                try:
                    leaf_observer(
                        remote_file, local_file,
                        ancestor_has_collision or local_file.has_staging_collision,
                    )
                except Exception:
                    pass
            return local_file.size >= remote_file.size

        remote_children = {child.name: child for child in remote_file.iter_children()}
        local_children = {child.name: child for child in local_file.iter_children()}
        if any(
                child.is_staging or ModelBuilder.__has_staging_descendant(child)
                for name, child in local_children.items()
                if name not in remote_children
        ):
            return False
        return all(
            ModelBuilder.__effective_local_tree_covers_remote_leaves_allowing_collision(
                remote_child,
                local_children.get(remote_child.name),
                leaf_observer,
                ancestor_has_collision or local_file.has_staging_collision,
            )
            for remote_child in remote_children.values()
        )

    @staticmethod
    def __final_tree_matches_remote(
            remote: SystemFile, local: Optional[SystemFile],
    ) -> bool:
        if not exact_name(remote) or (local is not None and not exact_name(local)):
            return False
        if remote.is_dir:
            return ModelBuilder.__directory_leaves_cover_remote_for_presentation(
                remote, local, child_predicate=ModelBuilder.__final_tree_matches_remote,
            )
        return local is not None and not local.is_dir and not local.is_staging and \
            not local.has_staging_collision and not local.status_sidecar_ready and \
            ModelBuilder.__leaf_matches_remote_queue_exclusion_identity(remote, local)

    def __selected_final_over_empty_stage(
            self, file_id: str, local: SystemFile, remote: SystemFile, active: SystemFile,
            authority: Optional[_LocalScanAuthority],
    ) -> bool:
        """Use a selected scan when unrelated local failures leave the pair unknown."""
        pair_id = local.path_pair_id
        if (
            pair_id not in self.__unknown_local_path_pair_ids
            or not local.is_dir or not remote.is_dir or remote.size <= 0
            or file_id in self.__lftp_statuses or file_id in self.__current_child_directories
            or self.__is_stopped_file(file_id, remote, local)
            or not self.__is_empty_staging_directory_tree(active)
            or not self.__selected_local_root_is_current(file_id, local, authority)
        ):
            return False
        if any(
            status.path_pair_id in (None, pair_id)
            and (status.name == local.name or status.name.startswith(local.name + "/"))
            for status in self.__lftp_statuses.values()
        ):
            return False
        return self.__final_tree_matches_remote(remote, local)

    def __selected_local_root_is_current(
            self, file_id: str, root: SystemFile, authority: Optional[_LocalScanAuthority],
    ) -> bool:
        pair_id = root.path_pair_id
        if authority is None or pair_id is None or pair_id not in authority[2]:
            return False
        scope, proof = authority[3].get(pair_id), self.__local_root_scan_proofs.get(file_id)
        if scope is None or proof is None:
            return False
        session, upper, floor = scope
        proof_session, generation, _ = proof
        # A newer scan in another pair cannot revoke this root's accepted proof.
        return session == authority[0] and proof_session == session and floor <= generation <= upper and \
            self.has_current_local_root_scan_proof(file_id, session, generation, expected_source=root)

    def __has_independently_placeable_staging(
            self, file_id: str, remote: SystemFile, authority: Optional[_LocalScanAuthority],
    ) -> bool:
        scanned = self.__local_file(file_id)
        pair_id = remote.path_pair_id
        if scanned is None or pair_id is None or (authority is not None and pair_id not in authority[2]):
            return False
        authoritative = pair_id not in self.__unknown_local_path_pair_ids or \
            self.__selected_local_root_is_current(file_id, scanned, authority)
        if not authoritative:
            previous = self.__verified_staged_placement_views.get(file_id)
            if previous is None or authority is None:
                return False
            previous_remote, previous_scanned, previous_session = previous
            # A temporary scope rescan can render the same verified Stage
            # source again. Its visible pending state can follow that source
            # during the scan; publication authorization remains independent.
            if previous_remote is not remote or previous_scanned is not scanned or previous_session != authority[0]:
                return False
        # Unmatched Final payload and empty Stage scaffolding can block a
        # whole-root move even as the ordinary child placer can work safely.
        if not self.__trees_have_verified_complete_remote_identity(remote, scanned, allow_final_scaffolding=True):
            return False
        has_candidate = False
        for relative, _remote_leaf, _local_leaf in self.__matching_staging_leaves(remote, scanned):
            has_candidate = True
            child_name = remote.name + "/" + relative
            child_id = ModelFile.build_file_id(child_name, pair_id)
            if (child_id in self.__stopped_files or child_name in self.__stopped_files or
                    child_id in self.__lftp_statuses or child_id in self.__ambiguous_lftp_status_file_ids):
                return False
        if has_candidate and authoritative and authority is not None:
            self.__verified_staged_placement_views[file_id] = (remote, scanned, authority[0])
            self.__verified_staged_placement_views.move_to_end(file_id)
            while len(self.__verified_staged_placement_views) > 16:
                self.__verified_staged_placement_views.popitem(last=False)
        return has_candidate

    def __build_effective_local_files(
            self, input_witness: Optional[dict] = None, *,
            local_scan_authority: Optional[_LocalScanAuthority] = None,
            private_selection: Optional[dict] = None,
            retain_final_for_model: bool = False,
    ) -> Dict[str, SystemFile]:
        if not self.__active_files:
            return self.__local_files()

        effective_local_files = self.__local_files()

        def record_selection(file_id: str, reason: str, **guards: Optional[bool]) -> None:
            if private_selection is not None and file_id == private_selection.get("root_id"):
                private_selection["reason"] = reason
            if input_witness is None or file_id not in input_witness.get("priority_roots", ()):
                return
            selected = input_witness.setdefault("selection_by_root", {})
            if len(selected) >= input_witness.get("root_row_limit", 4) and file_id not in selected:
                return
            selected[file_id] = {
                "selection_reason": reason,
                "selection_guards": {
                    "sd": guards.get("local_staging_descendant"),
                    "cd": guards.get("local_staging_collision_descendant"),
                    "sv": guards.get("split_has_verified_leaf"),
                    "lce": guards.get("local_candidate_eligible"),
                    "sga": guards.get("local_size_ge_active"),
                    "rn": guards.get("remote_indicates_newer"),
                },
            }

        for file_id, active_file in self.__active_files.items():
            # A recovery-produced active PGET leaf has a canonical descendant
            # identity. It is inserted while building that remote root below,
            # rather than being published as a separate local-only root.
            if self.__nested_active_file_root_file_id(active_file) is not None:
                record_selection(file_id, "nested_active_omitted")
                continue
            existing_file = effective_local_files.get(file_id)
            remote_file = self.__remote_file(file_id)
            staging_descendant: Optional[bool] = None
            collision_descendant: Optional[bool] = None
            verified_split_leaf: Optional[bool] = None
            if existing_file is not None and remote_file is not None:
                staging_descendant = self.__has_staging_descendant(existing_file)
                if not staging_descendant:
                    collision_descendant = self.__has_staging_collision_descendant(existing_file)
                if staging_descendant or collision_descendant:
                    queue_trusted_final_leaf_absent_from_active = False
                    path_pair_id = self.__file_id_path_pair_id(file_id)
                    known_path_pair = path_pair_id not in self.__unknown_local_path_pair_ids
                    if not known_path_pair and local_scan_authority is not None:
                        session_token, generation, reconciled_remote_ids, _ = local_scan_authority
                        known_path_pair = path_pair_id in reconciled_remote_ids and \
                            self.has_current_local_root_scan_proof(
                                file_id, session_token, generation, expected_source=existing_file,
                            )
                    leaf_observer = None
                    merge_leaf_observer = None
                    if input_witness is not None and file_id in input_witness.get("priority_roots", ()):
                        def capture_split_leaf(
                                remote_leaf: SystemFile, local_leaf: SystemFile, strict_verified: bool,
                        ) -> None:
                            try:
                                split_leaf_facts = input_witness.setdefault("split_leaf_facts", {})
                                remote_key = id(remote_leaf)
                                if (local_leaf.is_staging and not local_leaf.has_staging_collision) or \
                                        remote_key in split_leaf_facts or \
                                        len(split_leaf_facts) >= 8:
                                    return
                                local_mtime_ns = local_leaf.mtime_ns
                                remote_mtime_ns = remote_leaf.mtime_ns
                                split_leaf_facts[remote_key] = {
                                    "local_present": True,
                                    "local_size": str(local_leaf.size)
                                        if type(local_leaf.size) is int else None,
                                    "local_mtime_ns": str(local_mtime_ns)
                                        if type(local_mtime_ns) is int else None,
                                    "local_mtime_known": type(local_mtime_ns) is int,
                                    "remote_size": str(remote_leaf.size)
                                        if type(remote_leaf.size) is int else None,
                                    "remote_mtime_ns": str(remote_mtime_ns)
                                        if type(remote_mtime_ns) is int else None,
                                    "remote_mtime_known": type(remote_mtime_ns) is int,
                                    "strict_verified": strict_verified,
                                    "portable_queue_exclusion_match":
                                        ModelBuilder.__leaf_matches_remote_queue_exclusion_identity(
                                            remote_leaf, local_leaf,
                                        ),
                                    "provenance": "split_candidate_local_staging"
                                        if local_leaf.is_staging else "split_candidate_local",
                                    "local_object_ref": opaque_trace_correlation(
                                        "system-root-object|{}".format(id(local_leaf))
                                    ),
                                    "local_is_staging": local_leaf.is_staging,
                                    "local_has_staging_origin": local_leaf.has_staging_origin
                                        if type(local_leaf.has_staging_origin) is bool else None,
                                    "local_has_staging_collision": local_leaf.has_staging_collision,
                                    "local_collision_scope": "leaf"
                                        if local_leaf.has_staging_collision else "unknown",
                                }
                            except Exception:
                                pass

                        leaf_observer = capture_split_leaf

                        def capture_merged_split_leaf(
                                remote_leaf: SystemFile, local_leaf: SystemFile, active_leaf: SystemFile,
                                active_matches_remote: bool,
                        ) -> None:
                            try:
                                split_leaf_facts = input_witness.setdefault("split_leaf_facts", {})
                                remote_key = id(remote_leaf)
                                prior_facts = split_leaf_facts.get(remote_key)
                                if not isinstance(prior_facts, dict):
                                    return
                                facts = dict(prior_facts)
                                facts.update({
                                    "active_present": True,
                                    "active_matches_remote_identity": active_matches_remote,
                                })
                                active_mtime_ns = active_leaf.mtime_ns
                                facts.update({
                                    "active_object_ref": opaque_trace_correlation(
                                        "system-root-object|{}".format(id(active_leaf))
                                    ),
                                    "active_size": str(active_leaf.size)
                                        if type(active_leaf.size) is int else None,
                                    "active_mtime_ns": str(active_mtime_ns)
                                        if type(active_mtime_ns) is int else None,
                                    "active_is_staging": active_leaf.is_staging,
                                    "active_has_staging_origin": active_leaf.has_staging_origin
                                        if type(active_leaf.has_staging_origin) is bool else None,
                                    "active_has_staging_collision": active_leaf.has_staging_collision,
                                })
                                split_leaf_facts[remote_key] = facts
                            except Exception:
                                pass

                        merge_leaf_observer = capture_merged_split_leaf
                    queue_leaf_observer = None
                    if known_path_pair:
                        def capture_queue_trusted_split_leaf(
                                remote_leaf: SystemFile, local_leaf: SystemFile, active_missing: bool,
                        ) -> None:
                            nonlocal queue_trusted_final_leaf_absent_from_active
                            if active_missing and not local_leaf.status_sidecar_ready and \
                                    ModelBuilder.__leaf_matches_remote_queue_exclusion_identity(
                                        remote_leaf, local_leaf,
                                    ):
                                queue_trusted_final_leaf_absent_from_active = True

                        queue_leaf_observer = capture_queue_trusted_split_leaf
                    verified_split_leaf = self.__has_verified_split_root_final_leaf(
                        existing_file, remote_file, leaf_observer,
                        queue_leaf_observer, active_file,
                    )
                    if verified_split_leaf:
                        record_selection(
                            file_id, "split_merge",
                            local_staging_descendant=staging_descendant,
                            local_staging_collision_descendant=collision_descendant,
                            split_has_verified_leaf=verified_split_leaf,
                        )
                        effective_local_files[file_id] = self.__merge_active_split_root(
                            existing_file, active_file, remote_file, merge_leaf_observer
                        )
                        continue
                    split_collision_descendant = self.__has_staging_collision_descendant(existing_file)
                    if collision_descendant is None:
                        collision_descendant = split_collision_descendant
                    if not split_collision_descendant and queue_trusted_final_leaf_absent_from_active:
                        record_selection(
                            file_id, "split_merge",
                            local_staging_descendant=staging_descendant,
                            local_staging_collision_descendant=collision_descendant,
                            split_has_verified_leaf=verified_split_leaf,
                        )
                        effective_local_files[file_id] = self.__merge_active_split_root(
                            existing_file, active_file, remote_file, merge_leaf_observer
                        )
                        continue
                    if split_collision_descendant:
                        record_selection(
                            file_id, "split_merge",
                            local_staging_descendant=staging_descendant,
                            local_staging_collision_descendant=collision_descendant,
                            split_has_verified_leaf=verified_split_leaf,
                        )
                        effective_local_files[file_id] = self.__merge_active_split_root(
                            existing_file, active_file, remote_file, merge_leaf_observer
                        )
                        continue
            if existing_file is not None and getattr(existing_file, "is_staging", False):
                record_selection(
                    file_id, "local_staging_retained",
                    local_staging_descendant=staging_descendant,
                    local_staging_collision_descendant=collision_descendant,
                    split_has_verified_leaf=verified_split_leaf,
                )
                continue
            local_authoritative: Optional[bool] = None
            local_size_ge_active: Optional[bool] = None
            remote_indicates_newer: Optional[bool] = None
            if existing_file is not None:
                local_authoritative = self.__is_authoritative_local_file(existing_file)
                if local_authoritative and getattr(active_file, "is_staging", False):
                    local_size_ge_active = existing_file.size >= active_file.size
                    if local_size_ge_active:
                        remote_indicates_newer = self.__remote_indicates_newer_content(
                            existing_file, remote_file,
                        )
                        # The active scanner sees only Stage. A placeholder
                        # must not hide a known Final tree during a counterless
                        # mirror with verified exclusions or after retirement.
                        status = self.__lftp_statuses.get(file_id)
                        keep_final_over_empty_stage = remote_indicates_newer and retain_final_for_model and (
                            existing_file.is_dir and existing_file.size > 0
                            and active_file.is_dir and active_file.size == 0
                            and next(active_file.iter_children(), None) is None
                            and staging_descendant is False and collision_descendant is False
                            and existing_file.path_pair_id is not None
                            and existing_file.path_pair_id not in self.__unknown_local_path_pair_ids
                            and not self.__is_stopped_file(file_id, remote_file, existing_file)
                            and (status is None or (
                                status.total_transfer_state.size_local is None
                                and status.total_transfer_state.percent_local is None
                                and bool(self.__running_mirror_final_bytes(
                                    file_id, remote_file, status, verify_counterless=True,
                                ))
                            ))
                        )
                        if (
                            remote_indicates_newer and remote_file is not None
                            and staging_descendant is False and collision_descendant is False
                            and self.__selected_final_over_empty_stage(
                                file_id, existing_file, remote_file, active_file, local_scan_authority,
                            )
                        ):
                            record_selection(file_id, "selected_final_retained_over_empty_staging")
                            continue
                        if not remote_indicates_newer or keep_final_over_empty_stage:
                            record_selection(
                                file_id, "local_retained_over_empty_active_staging" if keep_final_over_empty_stage
                                else "local_retained_over_active_staging",
                                local_staging_descendant=staging_descendant,
                                local_staging_collision_descendant=collision_descendant,
                                split_has_verified_leaf=verified_split_leaf,
                                local_candidate_eligible=local_authoritative,
                                local_size_ge_active=local_size_ge_active,
                                remote_indicates_newer=remote_indicates_newer,
                            )
                            continue
            record_selection(
                file_id, "active_selected",
                local_staging_descendant=staging_descendant,
                local_staging_collision_descendant=collision_descendant,
                split_has_verified_leaf=verified_split_leaf,
                local_candidate_eligible=local_authoritative,
                local_size_ge_active=local_size_ge_active,
                remote_indicates_newer=remote_indicates_newer,
            )
            effective_local_files[file_id] = active_file
        return effective_local_files

    @staticmethod
    def __changed_checkpoint_leaf_ids(previous: dict, current: dict, remote: dict) -> Set[str]:
        changed: Set[str] = set()

        def visit(remote_file, old, new, path, pair_id, old_collision=False, new_collision=False):
            if remote_file is None:
                return
            old_collision = old_collision or bool(old and old.has_staging_collision)
            new_collision = new_collision or bool(new and new.has_staging_collision)
            if not remote_file.is_dir:
                old_bytes = 0 if old_collision else ModelBuilder.__staged_remote_leaf_bytes(remote_file, old)
                new_bytes = 0 if new_collision else ModelBuilder.__staged_remote_leaf_bytes(remote_file, new)
                if new_bytes > 0 and new_bytes != old_bytes:
                    changed.add(ModelFile.build_file_id(path, pair_id))
                return
            old_children = {child.name: child for child in old.iter_children()} if old and old.is_dir else {}
            new_children = {child.name: child for child in new.iter_children()} if new and new.is_dir else {}
            for child in remote_file.iter_children():
                visit(child, old_children.get(child.name), new_children.get(child.name),
                    path + "/" + child.name, pair_id, old_collision, new_collision)

        for pair_id, files in current.items():
            previous_files = previous.get(pair_id, {})
            for file_id, source in files.items():
                old = previous_files.get(file_id)
                if source == old:
                    continue
                visit(remote.get(pair_id, {}).get(file_id), old, source, source.name, pair_id)
        return changed

    def __fresh_checkpoint_bytes(self, file_id: str, remote, local) -> int:
        if remote is not None and not remote.is_dir:
            admitted = any(reason == MODEL_BUILDER_INVALIDATION_LOCAL_FILES and
                affected is not None and file_id in affected
                for reason, affected in self.__pending_invalidation_tokens.values())
            return self.__staged_remote_leaf_bytes(remote, local) if admitted else 0
        selected = set().union(*(
            affected or frozenset()
            for reason, affected in self.__pending_invalidation_tokens.values()
            if reason == MODEL_BUILDER_INVALIDATION_LOCAL_FILES
        ))
        path, pair_id = self.__completion_file_path(file_id)
        if not selected or path is None:
            return 0
        selected = {candidate for candidate in selected
            if self.__completion_file_path(candidate)[1] == pair_id and (
                self.__completion_file_path(candidate)[0] == path or
                (self.__completion_file_path(candidate)[0] or "").startswith(path + "/"))}
        if not selected:
            return 0
        return self.__staged_remote_leaf_bytes(remote, local, selected, file_id)

    def __stage_checkpoint_invalidations(self, partial: "ModelBuilder") -> None:
        # A staged render reads the same evidence without consuming its owner.
        partial.__pending_invalidation_tokens = {
            token: event for token, event in self.__pending_invalidation_tokens.items()
            if event[0] == MODEL_BUILDER_INVALIDATION_LOCAL_FILES
        }
        partial.__next_invalidation_token = self.__next_invalidation_token
        changed = self.__changed_checkpoint_leaf_ids(
            self.__local_files_by_pair, partial.__local_files_by_pair, partial.__remote_files_by_pair,
        )
        if changed:
            partial.__invalidate_cache(MODEL_BUILDER_INVALIDATION_LOCAL_FILES, affected_file_ids=changed)

    def set_transient_final_sources(self, sources: dict[str, SystemFile]) -> None:
        if self.__transient_final_sources == sources:
            return
        affected = set(self.__transient_final_sources).union(sources)
        self.__transient_final_sources = dict(sources)
        self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_LOCAL_FILES, affected_file_ids=affected)

    def set_local_files(self, local_files: List[SystemFile]) -> None:
        started_at = self.__begin_duration(DURATION_MODEL_BUILDER_SET_LOCAL_FILES)
        try:
            trace_enabled = _breadcrumb_effectively_enabled(
                self.__stop_resume_trace_breadcrumb, "scan.root_shape", "info",
            )
            previous_local_files = self.__local_files_by_pair
            next_local_files = self.__bucket_files(local_files)
            # Invalidate the cache
            changed = next_local_files != previous_local_files
            if changed:
                self.__local_files_by_pair = next_local_files
                self.__refresh_source_name_counts()
                self.__refresh_local_root_name_counts()
                changed_checkpoints = self.__changed_checkpoint_leaf_ids(
                    previous_local_files, next_local_files, self.__remote_files_by_pair,
                )
                self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_LOCAL_FILES,
                    affected_file_ids=changed_checkpoints)
                self.__local_root_scan_proofs = {
                    file_id: proof for file_id, proof in self.__local_root_scan_proofs.items()
                    if len(proof) == 3 and self.__local_file(file_id) is proof[2]
                }
            if changed and trace_enabled:
                self.__record_local_source_adoption(
                    previous_local_files,
                    next_local_files,
                    self.__local_files_by_pair,
                    "local_files_set",
                )
        finally:
            self.__finish_duration(DURATION_MODEL_BUILDER_SET_LOCAL_FILES, started_at)

    @staticmethod
    def __local_source_root_counts(
            files_by_id: dict[str, SystemFile],
    ) -> dict[str, int]:
        """Count only direct source-map roots, without walking their children."""
        directory_root_count = sum(1 for source in files_by_id.values() if source.is_dir)
        return {
            "root_count": len(files_by_id),
            "file_root_count": len(files_by_id) - directory_root_count,
            "directory_root_count": directory_root_count,
        }

    def __local_source_generation_known(
            self, files_by_id: dict[str, SystemFile],
    ) -> bool:
        """Report whether a committed direct root still has an exact scan proof."""
        for file_id, source in files_by_id.items():
            proof = self.__local_root_scan_proofs.get(file_id)
            if isinstance(proof, tuple) and len(proof) == 3 and \
                    isinstance(proof[0], str) and type(proof[1]) is int and proof[1] >= 0 and \
                    proof[2] is source:
                return True
        return False

    def __record_local_source_adoption(
            self,
            current_by_pair: dict[Optional[str], dict[str, SystemFile]],
            incoming_by_pair: dict[Optional[str], dict[str, SystemFile]],
            committed_by_pair: dict[Optional[str], dict[str, SystemFile]],
            stage: str,
    ) -> None:
        """Emit one opaque, finite top-level source join per changed pair."""
        breadcrumb = self.__stop_resume_trace_breadcrumb
        try:
            if not _breadcrumb_effectively_enabled(breadcrumb, "scan.root_shape", "info"):
                return
            path_pair_ids = set(current_by_pair).union(incoming_by_pair).union(committed_by_pair)
            for path_pair_id in sorted(
                    path_pair_ids,
                    key=lambda value: opaque_trace_correlation(value if isinstance(value, str) else ""),
            ):
                current_roots = current_by_pair.get(path_pair_id, {})
                incoming_roots = incoming_by_pair.get(path_pair_id, {})
                committed_roots = committed_by_pair.get(path_pair_id, {})
                source_generation_known = self.__local_source_generation_known(committed_roots)
                if stage == "root_scan_proof_adoption" and not source_generation_known:
                    continue
                pair_correlation = opaque_trace_correlation(path_pair_id)
                details: dict[str, object] = {
                    "schema": self.__LOCAL_SOURCE_ADOPTION_TRACE_SCHEMA,
                    "phase": stage,
                    "path_pair_known": isinstance(path_pair_id, str),
                    "path_pair_correlation": pair_correlation,
                    "source_generation_known": source_generation_known,
                }
                for prefix, roots in (
                        ("current", current_roots),
                        ("incoming", incoming_roots),
                        ("committed", committed_roots),
                ):
                    details.update({
                        prefix + "_" + name: count
                        for name, count in self.__local_source_root_counts(roots).items()
                    })
                selected_root_id = self.__target_archive_trace_file_id
                if isinstance(selected_root_id, str) and selected_root_id:
                    details["selected_root_ref"] = opaque_trace_correlation(selected_root_id)
                    selected_roots: dict[str, Optional[SystemFile]] = {}
                    for prefix, roots in (
                            ("current", current_roots),
                            ("incoming", incoming_roots),
                            ("committed", committed_roots),
                    ):
                        selected_root = roots.get(selected_root_id)
                        selected_roots[prefix] = selected_root
                        size = getattr(selected_root, "size", None)
                        details["selected_" + prefix + "_present"] = selected_root is not None
                        details["selected_" + prefix + "_size"] = size \
                            if type(size) is int and size >= 0 else None
                    for left, right in (("current", "incoming"), ("current", "committed"),
                                        ("incoming", "committed")):
                        left_root = selected_roots[left]
                        right_root = selected_roots[right]
                        details["selected_" + left + "_same_" + right] = \
                            (left_root is right_root) if left_root is not None and right_root is not None else None
                signature = json.dumps(details, sort_keys=True, separators=(",", ":"))
                signature_key = ("local-source-adoption:" + pair_correlation, stage)
                if self.__stop_resume_trace_last_signatures.get(signature_key) == "retained:" + signature:
                    self.__stop_resume_trace_last_signatures.move_to_end(signature_key)
                    continue
                if breadcrumb is None:
                    continue
                recorder = getattr(breadcrumb, "record", None)
                if not callable(recorder):
                    continue
                outcome = recorder(
                    "model_builder",
                    "local_source_adoption",
                    details,
                    stage="model_builder_local_source_" + stage,
                    event_type="diagnostic",
                    category="scan.root_shape",
                    level="info",
                    corr_id=pair_correlation,
                    trace_scope="aggregate",
                    _coalesce_key=opaque_trace_correlation(signature),
                )
                self.__remember_trace_signature(signature_key, signature, outcome == "retained")
        except Exception:
            # Source-adoption diagnostics cannot change committed source state.
            return

    def set_remote_files(self, remote_files: List[SystemFile]) -> None:
        started_at = self.__begin_duration(DURATION_MODEL_BUILDER_SET_REMOTE_FILES)
        try:
            breadcrumb = self.__stop_resume_trace_breadcrumb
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
                self.__remote_files_by_pair = next_remote_files
                # Unchanged scanner roots retain their admitted object. A
                # different source needs a new validated staging proof.
                for file_id, progress in tuple(self.__startup_folder_progress.items()):
                    if not progress.matches_source(self.__remote_file(file_id)):
                        self.__startup_folder_progress.pop(file_id)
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
            self.__finish_duration(DURATION_MODEL_BUILDER_SET_REMOTE_FILES, started_at)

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
        partial = ModelBuilder()
        partial.__verified_mirror_final_views = self.__verified_mirror_final_views.copy()
        partial.__current_child_ownership = set(self.__current_child_ownership)
        partial.__current_child_directories = set(self.__current_child_directories)
        partial.logger = self.logger
        partial.__target_archive_trace_logger = self.__target_archive_trace_logger
        partial.__stop_resume_trace_cycle_id = self.__stop_resume_trace_cycle_id
        partial.__stop_resume_trace_cycle_context = dict(self.__stop_resume_trace_cycle_context)
        partial.__stop_resume_trace_breadcrumb = self.__stop_resume_trace_breadcrumb
        partial.__numeric_progress_trace = getattr(self, "_ModelBuilder__numeric_progress_trace", None)
        partial.__stop_resume_trace_last_signatures = OrderedDict(self.__stop_resume_trace_last_signatures)
        partial.__stop_resume_trace_last_enabled = self.__stop_resume_trace_last_enabled
        partial.__model_publication_trace_last_enabled = self.__model_publication_trace_last_enabled
        partial.__model_publication_trace_epoch = self.__model_publication_trace_epoch
        partial.__model_publication_trace_build_kind = "partial_candidate"
        selected_pair_ids = {
            file.path_pair_id for file in local_files + remote_files
        }
        selected_file_ids = {
            self.__root_file_id(file.name, file.path_pair_id)
            for file in local_files + remote_files
        }

        partial.__local_files_by_pair = partial.__bucket_files(local_files)
        partial.__transient_final_sources = {
            key: source for key, source in self.__transient_final_sources.items() if key in selected_file_ids
        }
        partial.__remote_files_by_pair = partial.__bucket_files(remote_files)
        partial.__active_files = {
            file_id: file for file_id, file in self.__active_files.items()
            if file_id in selected_file_ids or file.path_pair_id in selected_pair_ids
        }
        partial.__active_file_ids = set(self.__active_file_ids).intersection(selected_file_ids)
        partial.__lftp_statuses = {
            file_id: status for file_id, status in self.__lftp_statuses.items()
            if file_id in selected_file_ids or status.path_pair_id in selected_pair_ids
        }
        partial.__ambiguous_lftp_status_file_ids = {
            file_id for file_id in self.__ambiguous_lftp_status_file_ids
            if file_id in selected_file_ids or
            self.__file_id_path_pair_id(file_id) in selected_pair_ids
        }
        partial.__recent_live_transfer_snapshots = {
            file_id: snapshot for file_id, snapshot in self.__recent_live_transfer_snapshots.items()
            if file_id in selected_file_ids or snapshot.root_file_id in selected_file_ids
        }
        partial.__persisted_display_progress_floors = {
            file_id: floor for file_id, floor in self.__persisted_display_progress_floors.items()
            if file_id in selected_file_ids
        }
        partial.__startup_folder_progress = {
            file_id: progress for file_id, progress in self.__startup_folder_progress.items()
            if progress.matches_source(partial.__remote_file(file_id))
        }
        partial.__lifecycle_revoked_status_identities = {
            file_id: identity for file_id, identity in self.__lifecycle_revoked_status_identities.items()
            if file_id in selected_file_ids
        }
        partial.__retained_stopped_transfer_snapshots = {
            file_id: snapshot for file_id, snapshot in self.__retained_stopped_transfer_snapshots.items()
            if file_id in selected_file_ids or snapshot.root_file_id in selected_file_ids
        }
        partial.__downloaded_files = None if self.__downloaded_files is None else set(self.__downloaded_files)
        partial.__downloaded_timestamps = dict(self.__downloaded_timestamps)
        partial.__downloaded_timestamp_overlay_generation = self.__downloaded_timestamp_overlay_generation
        partial.__extract_statuses = {
            file_id: status for file_id, status in self.__extract_statuses.items()
            if getattr(status, "path_pair_id", None) in selected_pair_ids
        }
        partial.__extracted_files = set(self.__extracted_files)
        partial.__stopped_files = set(self.__stopped_files)
        partial.__validation_statuses = {
            file_id: status for file_id, status in self.__validation_statuses.items()
            if getattr(status, "path_pair_id", None) in selected_pair_ids
        }
        partial.__move_failed_files = set(self.__move_failed_files)
        partial.__final_move_succeeded_files = set(self.__final_move_succeeded_files)
        partial.__unknown_local_path_pair_ids = set(unknown_local_path_pair_ids)
        partial.__local_root_paths = dict(self.__local_root_paths)
        partial.__local_staging_paths = dict(self.__local_staging_paths)
        self.__stage_checkpoint_invalidations(partial)
        return partial.build_model(diagnostic_target_root_ids=diagnostic_target_root_ids)

    def __pair_delta_is_globally_safe(
            self, path_pair_id: Optional[str], local_files: dict[str, SystemFile],
            remote_files: dict[str, SystemFile], unknown_local_path_pair_ids: set[Optional[str]],
    ) -> bool:
        """Fail closed when a pair render would rely on global root identity.

        The final-pair path may replace or remove roots, so it is deliberately
        stricter than the presence-only progressive path.  Legacy marker names,
        duplicate basenames across pairs, orphan status roots, incomplete local
        coverage, ambiguous bare-name markers, and unrelated dirty inputs
        retain the normal full build; canonical cross-pair names stay scoped.
        """
        if path_pair_id is None or path_pair_id in unknown_local_path_pair_ids or \
                self.__unknown_local_path_pair_ids.symmetric_difference(
                    unknown_local_path_pair_ids
                ).difference({path_pair_id}):
            return self.__reject_pair_safety(COUNTER_PAIR_SAFETY_REJECT_UNKNOWN_AUTHORITY)
        current_local = self.__local_files_by_pair.get(path_pair_id, {})
        current_remote = self.__remote_files_by_pair.get(path_pair_id, {})
        old_sources = {
            file_id: current_local.get(file_id) or current_remote.get(file_id)
            for file_id in set(current_local).union(current_remote)
        }
        next_sources = {
            file_id: local_files.get(file_id) or remote_files.get(file_id)
            for file_id in set(local_files).union(remote_files)
        }
        old_names: dict[str, int] = {}
        next_names: dict[str, int] = {}
        for source in old_sources.values():
            if source is not None:
                old_names[source.name] = old_names.get(source.name, 0) + 1
        for source in next_sources.values():
            if source is not None:
                next_names[source.name] = next_names.get(source.name, 0) + 1
        for name in set(old_names).union(next_names):
            # A bare marker cannot safely be assigned to this pair.  Pairless
            # root ids are also bare, so preserving the global fallback is the
            # only sound interpretation there.
            if name in self.__extracted_files:
                return self.__reject_pair_safety(COUNTER_PAIR_SAFETY_REJECT_EXTRACTED_BARE_MARKER)
            # Canonical source identities include the pair, so another
            # pair's source basename is safe here. Source-less status/active
            # names still lack that proven source ownership.
            if self.__status_only_name_counts.get(name, 0) > 0:
                return self.__reject_pair_safety(COUNTER_PAIR_SAFETY_REJECT_STATUS_ONLY_NAME)
            if self.__active_only_name_counts.get(name, 0) > 0:
                return self.__reject_pair_safety(COUNTER_PAIR_SAFETY_REJECT_ACTIVE_ONLY_NAME)
        # ``build_model`` applies a second, path-aware visibility arbitration:
        # a local-only root is hidden if a managed root shares its configured
        # local root path and basename, and local-only peers choose one winner.
        # Reusing untouched live root objects would bypass that global pass, so
        # reject whenever either the old or staged selected local bucket shares
        # an arbitration key with another pair.  The maintained count keeps
        # this proof bounded even with a large unrelated source set.
        selected_local_keys = {
            key for local_file in list(current_local.values()) + list(local_files.values())
            if (key := self.__local_root_name_key(local_file, path_pair_id)) is not None
        }
        for key in selected_local_keys:
            selected_old_count = sum(
                1 for local_file in current_local.values()
                if self.__local_root_name_key(local_file, path_pair_id) == key
            )
            if self.__local_root_name_counts.get(key, 0) > selected_old_count:
                return self.__reject_pair_safety(COUNTER_PAIR_SAFETY_REJECT_LOCAL_ROOT_ARBITRATION)
        source_ids = set(next_sources)
        if any(
                status.path_pair_id == path_pair_id and status.file_id not in source_ids
                for status in self.__lftp_statuses.values()
        ):
            return self.__reject_pair_safety(COUNTER_PAIR_SAFETY_REJECT_ORPHAN_STATUS)
        if any(
                file.path_pair_id == path_pair_id and file_id not in source_ids
                for file_id, file in self.__active_files.items()
        ):
            return self.__reject_pair_safety(COUNTER_PAIR_SAFETY_REJECT_ORPHAN_ACTIVE)
        allowed_reasons = {
            MODEL_BUILDER_INVALIDATION_LFTP_STATUSES,
            MODEL_BUILDER_INVALIDATION_ACTIVE_FILES,
            MODEL_BUILDER_INVALIDATION_UNKNOWN_LOCAL_PAIRS,
        }
        if not self.__invalidation_reasons.issubset(allowed_reasons):
            return self.__reject_pair_safety(COUNTER_PAIR_SAFETY_REJECT_DIRTY_INPUT)
        touched_ids = self.__lftp_touched_root_file_ids | self.__active_touched_root_file_ids
        if not all(self.__file_id_path_pair_id(file_id) == path_pair_id for file_id in touched_ids):
            return self.__reject_pair_safety(COUNTER_PAIR_SAFETY_REJECT_CROSS_PAIR_TOUCH)
        return True

    def build_authoritative_pair_roots(
            self, path_pair_id: Optional[str], local_files: List[SystemFile],
            remote_files: List[SystemFile], unknown_local_path_pair_ids: Set[Optional[str]],
            diagnostic_target_root_ids: object = None, *, defer_render: bool = False,
    ) -> Optional[_AuthoritativePairBuild]:
        """Stage a complete pair replacement without mutating authoritative maps."""
        next_local = {
            self.__root_file_id(file.name, path_pair_id): file
            for file in local_files if file.path_pair_id == path_pair_id
        }
        next_remote = {
            self.__root_file_id(file.name, path_pair_id): file
            for file in remote_files if file.path_pair_id == path_pair_id
        }
        current_unknown_ids = set(unknown_local_path_pair_ids)
        if not self.__pair_delta_is_globally_safe(
                path_pair_id, next_local, next_remote, current_unknown_ids,
        ):
            return None
        partial = ModelBuilder()
        partial.__verified_mirror_final_views = self.__verified_mirror_final_views.copy()
        partial.__current_child_ownership = set(self.__current_child_ownership)
        partial.__current_child_directories = set(self.__current_child_directories)
        partial.logger = self.logger
        partial.__target_archive_trace_logger = self.__target_archive_trace_logger
        partial.__stop_resume_trace_cycle_id = self.__stop_resume_trace_cycle_id
        partial.__stop_resume_trace_cycle_context = dict(self.__stop_resume_trace_cycle_context)
        partial.__stop_resume_trace_breadcrumb = self.__stop_resume_trace_breadcrumb
        partial.__numeric_progress_trace = getattr(self, "_ModelBuilder__numeric_progress_trace", None)
        partial.__stop_resume_trace_last_signatures = OrderedDict(self.__stop_resume_trace_last_signatures)
        partial.__stop_resume_trace_last_enabled = self.__stop_resume_trace_last_enabled
        partial.__model_publication_trace_last_enabled = self.__model_publication_trace_last_enabled
        partial.__model_publication_trace_epoch = self.__model_publication_trace_epoch
        partial.__model_publication_trace_build_kind = "partial_candidate"
        partial.__target_archive_trace_last_signature = self.__target_archive_trace_last_signature
        partial.__performance_diagnostics = self.__performance_diagnostics
        partial.__local_files_by_pair = {path_pair_id: dict(next_local)}
        partial.__transient_final_sources = {
            key: source for key, source in self.__transient_final_sources.items()
            if source.path_pair_id == path_pair_id and key in set(next_local).union(next_remote)
        }
        partial.__remote_files_by_pair = {path_pair_id: dict(next_remote)}
        partial.__active_files = {
            file_id: file for file_id, file in self.__active_files.items()
            if file.path_pair_id == path_pair_id
        }
        partial.__active_file_ids = set(self.__active_file_ids).intersection(
            set(next_local).union(next_remote)
        )
        partial.__lftp_statuses = {
            file_id: status for file_id, status in self.__lftp_statuses.items()
            if status.path_pair_id == path_pair_id
        }
        partial.__ambiguous_lftp_status_file_ids = {
            file_id for file_id in self.__ambiguous_lftp_status_file_ids
            if self.__file_id_path_pair_id(file_id) == path_pair_id
        }
        selected_root_ids = set(next_local).union(next_remote)
        partial.__recent_live_transfer_snapshots = {
            file_id: snapshot for file_id, snapshot in self.__recent_live_transfer_snapshots.items()
            if file_id in selected_root_ids or snapshot.root_file_id in selected_root_ids
        }
        partial.__persisted_display_progress_floors = {
            file_id: floor for file_id, floor in self.__persisted_display_progress_floors.items()
            if file_id in selected_root_ids
        }
        partial.__startup_folder_progress = {
            file_id: progress for file_id, progress in self.__startup_folder_progress.items()
            if progress.matches_source(partial.__remote_file(file_id))
        }
        partial.__lifecycle_revoked_status_identities = {
            file_id: identity for file_id, identity in self.__lifecycle_revoked_status_identities.items()
            if file_id in selected_root_ids
        }
        partial.__retained_stopped_transfer_snapshots = {
            file_id: snapshot for file_id, snapshot in self.__retained_stopped_transfer_snapshots.items()
            if file_id in selected_root_ids or snapshot.root_file_id in selected_root_ids
        }
        if defer_render:
            # The partial builder can canonicalize a selected snapshot in place.
            # Preserve aliases within the partial builder, isolated from the owner.
            partial.__recent_live_transfer_snapshots, partial.__retained_stopped_transfer_snapshots = deepcopy((
                partial.__recent_live_transfer_snapshots, partial.__retained_stopped_transfer_snapshots,
            ))
        partial.__downloaded_files = None if self.__downloaded_files is None else set(self.__downloaded_files)
        partial.__downloaded_timestamps = dict(self.__downloaded_timestamps)
        partial.__downloaded_timestamp_overlay_generation = self.__downloaded_timestamp_overlay_generation
        partial.__extract_statuses = dict(self.__extract_statuses)
        partial.__extracted_files = set(self.__extracted_files)
        partial.__stopped_files = set(self.__stopped_files)
        partial.__validation_statuses = dict(self.__validation_statuses)
        partial.__move_failed_files = set(self.__move_failed_files)
        partial.__final_move_succeeded_files = set(self.__final_move_succeeded_files)
        partial.__unknown_local_path_pair_ids = set(current_unknown_ids)
        partial.__local_root_paths = dict(self.__local_root_paths)
        partial.__local_staging_paths = dict(self.__local_staging_paths)
        self.__stage_checkpoint_invalidations(partial)
        pair_build = _AuthoritativePairBuild(
            path_pair_id,
            dict(self.__local_files_by_pair.get(path_pair_id, {})),
            dict(self.__remote_files_by_pair.get(path_pair_id, {})),
            next_local,
            next_remote,
            None,
            current_unknown_ids,
            set(),
            set(),
            {},
            {},
            set(),
            frozenset(self.__pending_invalidation_tokens),
            self.__downloaded_timestamp_overlay_generation,
        )

        def render(staged: _AuthoritativePairBuild) -> None:
            staged.model = partial.build_model(diagnostic_target_root_ids=diagnostic_target_root_ids)
            staged.unresolved_staging_collision_file_ids = partial.get_unresolved_staging_collision_file_ids()
            staged.terminalizable_staging_collision_file_ids = partial.get_terminalizable_staging_collision_file_ids()
            staged.recent_live_transfer_snapshots = dict(partial.__recent_live_transfer_snapshots)
            staged.retained_stopped_transfer_snapshots = dict(partial.__retained_stopped_transfer_snapshots)
            staged.complete_local_coverage_file_ids = {
                file_id for file_id in selected_root_ids if partial.has_complete_local_coverage(file_id)
            }

        if defer_render:
            pair_build.render = render
        else:
            render(pair_build)
        return pair_build

    def render_authoritative_pair_if_current(self, pair_build: _AuthoritativePairBuild) -> None:
        """Skip a deferred render if input intake already invalidated its stage."""
        render = pair_build.render
        pair_build.render = None
        if render is not None and pair_build.invalidation_tokens == frozenset(self.__pending_invalidation_tokens):
            render(pair_build)

    def authorize_authoritative_pair_delta(
            self, root_exists: Callable[[str], bool], pair_build: _AuthoritativePairBuild,
    ) -> bool:
        """Recheck staged source identity and live roots immediately before publication."""
        pair_id = pair_build.path_pair_id
        if self.__local_files_by_pair.get(pair_id, {}) != pair_build.previous_local_files or \
                self.__remote_files_by_pair.get(pair_id, {}) != pair_build.previous_remote_files:
            return False
        if frozenset(self.__pending_invalidation_tokens) != pair_build.invalidation_tokens:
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
        selected_pair_ids = {pair_build.path_pair_id}
        selected_root_ids = set(pair_build.previous_local_files).union(pair_build.previous_remote_files)
        selected_root_ids.update(pair_build.local_files)
        selected_root_ids.update(pair_build.remote_files)
        def replace_snapshots(
                target: dict[str, _RecentLiveTransferSnapshot],
                staged: dict[str, _RecentLiveTransferSnapshot],
        ) -> None:
            relevant = lambda key, snapshot: key in selected_root_ids or snapshot.root_file_id in selected_root_ids
            for key, snapshot in list(target.items()):
                if relevant(key, snapshot):
                    target.pop(key, None)
            target.update({key: snapshot for key, snapshot in staged.items() if relevant(key, snapshot)})
        replace_snapshots(self.__recent_live_transfer_snapshots, pair_build.recent_live_transfer_snapshots)
        replace_snapshots(self.__retained_stopped_transfer_snapshots, pair_build.retained_stopped_transfer_snapshots)
        self.__cached_unresolved_staging_collision_file_ids = {
            file_id for file_id in self.__cached_unresolved_staging_collision_file_ids
            if self.__file_id_path_pair_id(file_id) not in selected_pair_ids
        }.union(pair_build.unresolved_staging_collision_file_ids)
        self.__cached_terminalizable_staging_collision_file_ids = {
            file_id for file_id in self.__cached_terminalizable_staging_collision_file_ids
            if self.__file_id_path_pair_id(file_id) not in selected_pair_ids
        }.union(pair_build.terminalizable_staging_collision_file_ids)
        self.__unknown_local_path_pair_ids = set(pair_build.unknown_local_path_pair_ids)
        consumed_tokens = set(pair_build.invalidation_tokens)
        consumed_tokens.update(applied_invalidation_tokens or set())
        for token in consumed_tokens:
            self.__pending_invalidation_tokens.pop(token, None)
        self.__invalidation_reasons = {
            reason for reason, _ in self.__pending_invalidation_tokens.values()
        }
        self.__lftp_touched_root_file_ids = set().union(*(
            file_ids or set()
            for reason, file_ids in self.__pending_invalidation_tokens.values()
            if reason == MODEL_BUILDER_INVALIDATION_LFTP_STATUSES
        )) if self.__pending_invalidation_tokens else set()
        self.__active_touched_root_file_ids = set().union(*(
            file_ids or set()
            for reason, file_ids in self.__pending_invalidation_tokens.values()
            if reason == MODEL_BUILDER_INVALIDATION_ACTIVE_FILES
        )) if self.__pending_invalidation_tokens else set()
        self.__lftp_regressed_root_file_ids.intersection_update(self.__lftp_touched_root_file_ids)
        self.__cached_model = applied_model if not self.__pending_invalidation_tokens else None
        self.__direct_progress_active_scan_blocked_root_file_ids.difference_update(
            selected_root_ids.difference(self.__active_touched_root_file_ids),
        )
        self.__direct_progress_structural_blocked_root_file_ids.difference_update(
            selected_root_ids.difference(self.__active_touched_root_file_ids),
        )
        self.__active_transfer_delta_selector_failure = None
        self.__active_transfer_delta_status_missing_match = None


    def fallback_source_coverage(self, token: int) -> Optional[_FallbackSourceCoverage]:
        if token not in self.__pending_invalidation_tokens:
            return None
        return self.__fallback_source_coverage.get(token)

    @staticmethod
    def __standing_fallback_sources_equal(before_local, after_local, before_remote, after_remote) -> bool:
        """Bound the value comparison only where a scan replaced source objects."""
        remaining = _FALLBACK_REPLACEMENT_COMPARE_NODES
        for before, after in ((before_local, after_local), (before_remote, after_remote)):
            for key, old in before.items():
                work = [(old, after[key])]
                while work:
                    left, right = work.pop()
                    if left is right:
                        continue
                    remaining -= 1
                    if (remaining < 0 or type(left) is not SystemFile or type(right) is not SystemFile
                            or not left.same_entry_metadata(right)):
                        return False
                    slots = max(0, remaining - len(work))
                    left_children = tuple(islice(left.iter_children(), slots + 1))
                    right_children = tuple(islice(right.iter_children(), slots + 1))
                    if len(left_children) > slots or len(left_children) != len(right_children):
                        return False
                    work.extend(zip(left_children, right_children))
        return True

    def __prepare_detached_source_coverage(
            self, pair_build: _AuthoritativePairBuild, authority: Optional[FallbackSourceAuthority],
            *, replace_local: bool, replace_remote: bool,
    ) -> Optional[_FallbackSourceCoverage]:
        pair = pair_build.path_pair_id
        before, after = pair_build.previous_local_files, pair_build.local_files
        prior_remote, remote = pair_build.previous_remote_files, pair_build.remote_files
        pending = self.__pending_invalidation_tokens
        if (self.__active_file_event_sink is None or authority is None or authority.path_pair_id != pair
                or not isinstance(pair, str) or len(pair) > _FALLBACK_ID_BYTES
                or authority.local is None or authority.remote is None
                or authority.local.is_standing or authority.remote.is_standing
                or self.__unknown_local_path_pair_ids or pair_build.unknown_local_path_pair_ids
                or not before.keys() <= after.keys() or prior_remote.keys() != remote.keys()
                or len(pending) >= _FALLBACK_COVERAGE_PENDING):
            return None
        additions = frozenset(after.keys() - before.keys())
        if not additions:
            # Equal inputs can accompany a distinct accepted source event.
            # An exact pending predecessor is required to name the same cut.
            predecessors = [proof for token in pending if (proof := self.fallback_source_coverage(token)) is not None
                            and proof.path_pair_id == pair and proof.unscoped_reason is None]
            if len(predecessors) != 1:
                return None
            additions = predecessors[0].affected_file_ids
        if (not additions or len(additions) > _ACTIVE_FILE_EVENT_ROOT_LIMIT or not additions <= after.keys()
                or additions.intersection(remote)
                or not self.__standing_fallback_sources_equal(before, after, prior_remote, remote)):
            return None
        paths = self.__projection_pair_paths(pair)
        configured = self.__local_root_paths.keys() | self.__local_staging_paths.keys()
        if paths is None or len(configured) > _FALLBACK_COVERAGE_PAIRS:
            return None
        # Controller also configures a legacy fallback location with no
        # path-pair ID. It is not a competing source until actual input
        # owns it. A real or ambiguous legacy input still refuses the cut.
        if None in configured:
            dynamic = (self.__active_files, self.__lftp_statuses, self.__transient_final_sources)
            if (self.__local_files_by_pair.get(None) or self.__remote_files_by_pair.get(None)
                    or sum(map(len, dynamic)) > _FALLBACK_COVERAGE_ROOTS
                    or any(self.__file_id_path_pair_id(key) is None for bucket in dynamic for key in bucket)):
                return None
            configured.remove(None)
        for other in configured - {pair}:
            other_paths = self.__projection_pair_paths(other)
            if other_paths is None:
                return None
            try:
                if any(os.path.commonpath((left, right)) in (left, right)
                       for left in paths for right in other_paths):
                    return None
            except ValueError:
                return None
        return _FallbackSourceCoverage(
            pair, replace_local, replace_remote, authority, frozenset(pending), len(pending), frozenset(), frozenset(),
            (additions.intersection(before), frozenset()), (additions, frozenset()), additions,
        )

    def commit_authoritative_pair_sources_for_full_rebuild(
            self, pair_build: _AuthoritativePairBuild, *,
            source_authority: Optional[FallbackSourceAuthority] = None,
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
        coverage = self.__prepare_detached_source_coverage(
            pair_build, source_authority, replace_local=True, replace_remote=True,
        )
        local_sources_changed = self.__replace_authoritative_pair_sources(pair_build)
        self.__record_local_inventory_after_pair_source_commit(
            pair_build.path_pair_id, local_sources_changed,
        )
        self.__unknown_local_path_pair_ids = set(pair_build.unknown_local_path_pair_ids)
        if coverage is None:
            self.request_rebuild()
        else:
            self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_EXPLICIT, fallback_coverage=coverage)
        return True

    def replace_completed_pair_sources_for_full_rebuild(
            self, path_pair_id: Optional[str], local_files: Optional[List[SystemFile]],
            remote_files: Optional[List[SystemFile]],
            unknown_local_path_pair_ids: Optional[Set[Optional[str]]], *,
            source_authority: Optional[FallbackSourceAuthority] = None,
    ) -> None:
        """Commit final source authority for either completed side of one pair.

        This intentionally performs no delta-safety classification: the caller
        has already selected the established global-build fallback.  It still
        replaces only this pair's bucket, preserving every unrelated source
        bucket for that global reconciliation. ``None`` sources preserve that
        side's current pair bucket, while an empty list records an authoritative
        empty full snapshot. Local inventory completion is recorded only when
        local sources were supplied; a remote-only completion does not certify
        the local inventory. ``None`` unknown scope preserves the current overlay.
        """
        next_local = dict(self.__local_files_by_pair.get(path_pair_id, {})) \
            if local_files is None else {
                self.__root_file_id(file.name, path_pair_id): file
                for file in local_files if file.path_pair_id == path_pair_id
            }
        next_remote = dict(self.__remote_files_by_pair.get(path_pair_id, {})) \
            if remote_files is None else {
                self.__root_file_id(file.name, path_pair_id): file
                for file in remote_files if file.path_pair_id == path_pair_id
            }
        next_unknown_local_path_pair_ids = set(self.__unknown_local_path_pair_ids) \
            if unknown_local_path_pair_ids is None else set(unknown_local_path_pair_ids)
        replacement = _AuthoritativePairBuild(
            path_pair_id,
            dict(self.__local_files_by_pair.get(path_pair_id, {})),
            dict(self.__remote_files_by_pair.get(path_pair_id, {})),
            next_local,
            next_remote,
            None,
            next_unknown_local_path_pair_ids,
            set(),
            set(),
            {},
            {},
            set(),
            frozenset(),
            self.__downloaded_timestamp_overlay_generation,
        )
        coverage = None
        if local_files is not None or remote_files is not None:
            coverage = self.__prepare_detached_source_coverage(
                replacement, source_authority, replace_local=local_files is not None,
                replace_remote=remote_files is not None,
            )
        local_sources_changed = self.__replace_authoritative_pair_sources(replacement)
        if local_files is not None:
            self.__record_local_inventory_after_pair_source_commit(path_pair_id, local_sources_changed)
        self.__unknown_local_path_pair_ids = next_unknown_local_path_pair_ids
        if coverage is None:
            self.request_rebuild()
        else:
            self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_EXPLICIT, fallback_coverage=coverage)

    def __replace_authoritative_pair_sources(self, pair_build: _AuthoritativePairBuild) -> bool:
        """Replace one source bucket and maintain bounded global name counts."""
        pair_id = pair_build.path_pair_id
        previous_local = self.__local_files_by_pair.get(pair_id, {})
        previous_remote = self.__remote_files_by_pair.get(pair_id, {})
        breadcrumb = self.__stop_resume_trace_breadcrumb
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
                remaining = self.__source_name_counts.get(source.name, 0) - 1
                if remaining > 0:
                    self.__source_name_counts[source.name] = remaining
                else:
                    self.__source_name_counts.pop(source.name, None)
        for source in next_sources.values():
            if source is not None:
                self.__source_name_counts[source.name] = self.__source_name_counts.get(source.name, 0) + 1
        for local_file in previous_local.values():
            self.__adjust_local_root_name_count(local_file, pair_id, -1)
        for local_file in pair_build.local_files.values():
            self.__adjust_local_root_name_count(local_file, pair_id, 1)
        if pair_build.local_files:
            self.__local_files_by_pair[pair_id] = dict(pair_build.local_files)
        else:
            self.__local_files_by_pair.pop(pair_id, None)
        if pair_build.remote_files:
            self.__remote_files_by_pair[pair_id] = dict(pair_build.remote_files)
        else:
            self.__remote_files_by_pair.pop(pair_id, None)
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
        """Cheap hot-path gate; does not inspect model roots or source maps."""
        return bool(self.__invalidation_reasons.intersection({
            MODEL_BUILDER_INVALIDATION_LFTP_STATUSES,
            MODEL_BUILDER_INVALIDATION_ACTIVE_FILES,
            MODEL_BUILDER_INVALIDATION_CONFIRMED_LOCAL_DELETIONS,
            MODEL_BUILDER_INVALIDATION_STOPPED_FILES,
            MODEL_BUILDER_INVALIDATION_DOWNLOADED_FILES,
            MODEL_BUILDER_INVALIDATION_DOWNLOADED_TIMESTAMPS,
        }))

    @staticmethod
    def __projection_path(path: object) -> Optional[str]:
        if not isinstance(path, str) or not path or len(path) > _FALLBACK_ID_BYTES:
            return None
        return os.path.normcase(os.path.normpath(path.replace(chr(92), "/")))

    def __projection_pair_paths(self, pair: str) -> Optional[tuple[str, str]]:
        final = self.__projection_path(self.__local_root_paths.get(pair))
        stage = self.__projection_path(self.__local_staging_paths.get(pair))
        return (final, stage) if final and stage and os.path.isabs(final) and os.path.isabs(stage) else None

    def can_project_during_source_render(
            self, token: int, peers: frozenset[str], model: Model, path_generation: int,
            *, equivalent_successor: Optional[int] = None,
    ) -> bool:
        """Check exact disjoint provenance without clearing any pending event."""
        proof = self.fallback_source_coverage(token)
        if equivalent_successor is not None:
            successor = self.fallback_source_coverage(equivalent_successor)
            if (proof is None or proof.authority is None or successor is None or successor.authority is None
                    or equivalent_successor <= token or successor.unscoped_reason
                    or successor.path_pair_id != proof.path_pair_id
                    or successor.affected_file_ids != proof.affected_file_ids
                    or successor.after_sources != proof.after_sources
                    or successor.unknown_local_after != proof.unknown_local_after
                    or (successor.authority.model_identity, successor.authority.model_generation,
                        successor.authority.path_generation) !=
                       (proof.authority.model_identity, proof.authority.model_generation,
                        proof.authority.path_generation)):
                return False
        if (proof is None or not proof.affected_file_ids or proof.authority is None
                or proof.authority.model_identity != id(model)
                or proof.authority.model_generation != model.structure_generation
                or proof.authority.path_generation != path_generation
                or not peers or len(peers) > _FALLBACK_COVERAGE_PAIRS
                or self.__lftp_touched_root_file_ids != peers
                or len(self.__pending_invalidation_tokens) > _FALLBACK_COVERAGE_PENDING):
            return False
        peer_pairs = {self.__file_id_path_pair_id(key) for key in peers}
        if None in peer_pairs or self.__unknown_local_path_pair_ids.intersection(peer_pairs):
            return False
        peer_paths = [self.__projection_pair_paths(pair) for pair in peer_pairs]
        if not all(peer_paths):
            return False

        def paths_disjoint(paths: tuple[str, str]) -> bool:
            try:
                return all(os.path.commonpath((current, peer)) not in (current, peer)
                           for current in paths for pair_paths in peer_paths for peer in pair_paths)
            except ValueError:
                return False

        for event_token, (reason, affected) in self.__pending_invalidation_tokens.items():
            if reason in (MODEL_BUILDER_INVALIDATION_ACTIVE_FILES, MODEL_BUILDER_INVALIDATION_LFTP_STATUSES):
                if affected is None or not affected.issubset(peers):
                    return False
            elif event_token in (token, equivalent_successor):
                source_paths = self.__projection_pair_paths(proof.path_pair_id)
                if (proof.affected_file_ids.intersection(peers) or source_paths is None
                        or not paths_disjoint(source_paths)):
                    return False
            else:
                return False
        return True

    def has_only_live_progress_inputs(self) -> bool:
        """Whether no non-progress authority is pending.

        This is a read-only gate for the Model-owned LFTP root-counter
        projection.  It deliberately neither admits a builder delta nor
        consumes/coalesces any pending invalidation token.
        """
        return self.__invalidation_reasons.issubset({
            MODEL_BUILDER_INVALIDATION_LFTP_STATUSES,
            MODEL_BUILDER_INVALIDATION_ACTIVE_FILES,
        })

    def has_only_live_progress_with_active_scan(self) -> bool:
        """Whether an active scan is the sole non-LFTP pending input."""
        return MODEL_BUILDER_INVALIDATION_ACTIVE_FILES in self.__invalidation_reasons and \
            self.has_only_live_progress_inputs()

    def build_read_only_lftp_root_counter_overlays(
            self, known_root_file_ids: Set[str] | Callable[[str], bool],
            display_transfer_safe: Optional[Callable[[str], bool]] = None,
    ) -> Optional[dict[str, ActiveProgressOverlay]]:
        """Normalize fresh LFTP root counters without consuming builder state."""
        root_ids = set(self.__lftp_touched_root_file_ids)
        if not root_ids or self.__direct_progress_structural_blocked_root_file_ids.intersection(root_ids):
            return None
        if callable(known_root_file_ids):
            try:
                if not all(known_root_file_ids(file_id) for file_id in root_ids):
                    return None
            except Exception:
                return None
        elif not root_ids.issubset(known_root_file_ids):
            return None
        overlays: dict[str, ActiveProgressOverlay] = {}
        for file_id in root_ids:
            if display_transfer_safe is not None:
                try:
                    if not display_transfer_safe(file_id):
                        return None
                except Exception:
                    return None
            status = self.__lftp_statuses.get(file_id)
            remote, local = self.__remote_file(file_id), self.__local_file(file_id)
            if status is None or status.file_id != file_id or \
                    status.state != LftpJobStatus.State.RUNNING or \
                    self.__is_stopped_file(file_id, remote, local, status):
                return None
            try:
                source = self.__transfer_state(status.total_transfer_state)
                _, previous = self.__resolve_transfer_checkpoint_snapshot(
                    file_id, status.file_id, status.id, status.type, source.size_local,
                )
                current = self.__combine_split_root_transfer_state(
                    source, remote, local, previous, status.id, status.type,
                    self.__fresh_checkpoint_bytes(file_id, remote, local),
                    self.__running_mirror_final_bytes(file_id, remote, status),
                    self.__startup_mirror_stage_bytes(file_id, remote, status),
                )
                current = self.__coalesce_retained_stopped_transfer_state(
                    file_id, status.file_id, remote, local, current, source,
                    status.id, status.type,
                )
                current = self.__apply_persisted_display_progress_floor(
                    file_id, current, source, remote, local, status,
                )
                progress = self.__normalize_download_progress(current.percent_local)
            except (ModelError, TypeError, ValueError):
                return None
            if current.size_local is None and progress is None:
                return None
            overlays[file_id] = ActiveProgressOverlay(progress, current.size_local, current.speed, current.eta)
        return overlays

    def record_read_only_lftp_root_counter_overlays(
            self, overlays: dict[str, ActiveProgressOverlay],
    ) -> bool:
        """Record a successfully published direct projection for later rebuilds.

        The Model owns the currently rendered overlay, while this builder owns
        the recent-live snapshot used by an authoritative replacement.  Keep
        those two publications paired: a later status retirement must not
        replace a freshly published root counter with an older scan value.
        Validate every root before mutating the snapshot store so ambiguity,
        explicit Stop, or malformed values fail closed without a partial
        snapshot update.
        """
        if not isinstance(overlays, dict) or not overlays:
            return False
        pending: list[tuple[str, str, _TransferState, _TransferState, int, str]] = []
        for file_id, overlay in overlays.items():
            try:
                status = self.__lftp_statuses.get(file_id)
                remote, local = self.__remote_file(file_id), self.__local_file(file_id)
                status_type_value = status.type.value if status is not None else None
                stopped = self.__is_stopped_file(file_id, remote, local, status)
            except (AttributeError, TypeError, ValueError):
                return False
            if not isinstance(file_id, str) or not isinstance(overlay, ActiveProgressOverlay) or \
                    status is None or status.file_id != file_id or \
                    status.state != LftpJobStatus.State.RUNNING or \
                    type(status.id) is not int or status.id < 0 or \
                    not isinstance(status_type_value, str) or not status_type_value or stopped:
                return False
            if type(overlay.transferred_size) is not int or overlay.transferred_size < 0 or \
                    (overlay.download_progress is not None and (
                        type(overlay.download_progress) is not int or
                        not 0 <= overlay.download_progress <= 100
                    )) or \
                    (overlay.downloading_speed is not None and (
                        type(overlay.downloading_speed) is not int or
                        overlay.downloading_speed < 0
                    )) or \
                    (overlay.eta is not None and (
                        type(overlay.eta) is not int or overlay.eta < 0
                    )):
                return False
            try:
                source = self.__transfer_state(status.total_transfer_state)
            except (ModelError, TypeError, ValueError):
                return False
            current = _TransferState(
                overlay.transferred_size,
                remote.size if remote is not None else source.size_remote,
                overlay.download_progress,
                overlay.downloading_speed,
                overlay.eta,
            )
            pending.append((file_id, status.file_id, current, source, status.id, status.type.value))
        for file_id, root_file_id, current, source, job_id, job_type in pending:
            self.__store_recent_live_transfer_snapshot(
                file_id, root_file_id, current, source, job_id, job_type,
            )
        return True

    def has_only_pending_active_transfer_delta(self) -> bool:
        """Whether live transfer inputs are the only outstanding invalidation.

        Progressive scan roots and a live-status repaint can then be published
        independently in the same controller tick without walking unrelated
        retained roots.
        """
        return (
            bool(self.__invalidation_reasons.intersection({
                MODEL_BUILDER_INVALIDATION_LFTP_STATUSES,
                MODEL_BUILDER_INVALIDATION_ACTIVE_FILES,
                MODEL_BUILDER_INVALIDATION_CONFIRMED_LOCAL_DELETIONS,
                MODEL_BUILDER_INVALIDATION_STOPPED_FILES,
                MODEL_BUILDER_INVALIDATION_DOWNLOADED_FILES,
                MODEL_BUILDER_INVALIDATION_DOWNLOADED_TIMESTAMPS,
            }))
            and self.__invalidation_reasons.issubset({
                MODEL_BUILDER_INVALIDATION_LFTP_STATUSES,
                MODEL_BUILDER_INVALIDATION_ACTIVE_FILES,
                MODEL_BUILDER_INVALIDATION_CONFIRMED_LOCAL_DELETIONS,
                MODEL_BUILDER_INVALIDATION_STOPPED_FILES,
                MODEL_BUILDER_INVALIDATION_DOWNLOADED_FILES,
                MODEL_BUILDER_INVALIDATION_DOWNLOADED_TIMESTAMPS,
            })
        )

    def build_active_progress_overlays(
            self, known_root_file_ids: Set[str] | Callable[[str], bool],
            display_transfer_safe: Optional[Callable[[str], bool]] = None,
    ) -> Optional[dict[str, ActiveProgressOverlay]]:
        """Build a root-only live-progress projection without walking trees.

        Only a healthy, running canonical LFTP root is admitted.  Scans,
        lifecycle overlays, stopped state, missing/retired status, and active
        scanner changes retain the existing full/partial rebuild path.
        """
        def reject(outcome: str) -> None:
            self.__active_progress_overlay_admission_outcome = outcome

        direct_root_ids = self.__direct_progress_equivalent_root_file_ids.intersection(
            self.__lftp_touched_root_file_ids,
        )
        direct_active_input = self.__invalidation_reasons == {
            MODEL_BUILDER_INVALIDATION_LFTP_STATUSES,
            MODEL_BUILDER_INVALIDATION_ACTIVE_FILES,
        } and direct_root_ids == self.__direct_progress_equivalent_root_file_ids and \
            bool(direct_root_ids) and \
            self.__active_touched_root_file_ids.intersection(
                direct_root_ids,
            ) == direct_root_ids
        if self.__invalidation_reasons != {MODEL_BUILDER_INVALIDATION_LFTP_STATUSES} and not direct_active_input:
            non_lftp_reasons = self.__invalidation_reasons.difference({
                MODEL_BUILDER_INVALIDATION_LFTP_STATUSES,
            })
            generic_categories = {
                _ACTIVE_TRANSFER_DELTA_INVALIDATION_CATEGORIES.get(reason)
                for reason in non_lftp_reasons
            }
            generic_categories.discard(None)
            # ``status`` is intentionally not promoted here: only LFTP status
            # has root-total authority; active-scan status remains a mixed
            # source and must not look like a safe LFTP admission reason.
            category_outcomes = {
                "scan": "invalidation_scan",
                "lifecycle": "invalidation_lifecycle",
                "overlay": "invalidation_overlay",
                "authority": "invalidation_authority",
                "unknown": "invalidation_unknown",
            }
            if non_lftp_reasons and len(generic_categories) == 1 and \
                    next(iter(generic_categories)) in category_outcomes:
                reject(category_outcomes[next(iter(generic_categories))])
            elif non_lftp_reasons:
                reject("invalidation_mixed")
            else:
                reject("invalidation_scope")
            return None
        root_ids = direct_root_ids if direct_active_input else set(self.__lftp_touched_root_file_ids)
        if self.__direct_progress_active_scan_blocked_root_file_ids.intersection(root_ids):
            reject("invalidation_scan")
            return None
        if not root_ids or self.__lftp_regressed_root_file_ids.intersection(root_ids):
            reject("roots")
            return None
        if callable(known_root_file_ids):
            try:
                if not all(known_root_file_ids(file_id) for file_id in root_ids):
                    reject("unknown_root")
                    return None
            except Exception:
                reject("unknown_root")
                return None
        elif not root_ids.issubset(known_root_file_ids):
            reject("unknown_root")
            return None
        if not self.__active_transfer_delta_global_state_is_safe(root_ids):
            reject("global_safety")
            return None
        if not direct_active_input and \
                self.__active_progress_equivalent_root_file_ids != self.__lftp_touched_root_file_ids:
            reject("invalidation_scope")
            return None
        overlays: dict[str, ActiveProgressOverlay] = {}
        for file_id in root_ids:
            if display_transfer_safe is not None:
                try:
                    if not display_transfer_safe(file_id):
                        reject("invalidation_overlay")
                        return None
                except Exception:
                    reject("invalidation_overlay")
                    return None
            status = self.__lftp_statuses.get(file_id)
            remote = self.__remote_file(file_id)
            local = self.__local_file(file_id)
            if status is None or status.file_id != file_id or \
                    status.state != LftpJobStatus.State.RUNNING or \
                    self.__is_stopped_file(file_id, remote, local, status):
                reject("status_shape")
                return None
            # The status total is LFTP's root counter.  It is the only value
            # this slice projects: no child/ancestor aggregation is inferred.
            try:
                source = self.__transfer_state(status.total_transfer_state)
                _, previous = self.__resolve_transfer_checkpoint_snapshot(
                    file_id, status.file_id, status.id, status.type, source.size_local,
                )
                current = self.__combine_split_root_transfer_state(
                    source, remote, local, previous, status.id, status.type,
                    self.__fresh_checkpoint_bytes(file_id, remote, local),
                    self.__running_mirror_final_bytes(file_id, remote, status),
                    self.__startup_mirror_stage_bytes(file_id, remote, status),
                )
                current = self.__coalesce_retained_stopped_transfer_state(
                    file_id, status.file_id, remote, local, current, source,
                    status.id, status.type,
                )
                current = self.__apply_persisted_display_progress_floor(
                    file_id, current, source, remote, local, status,
                )
            except (ModelError, TypeError, ValueError):
                reject("status_shape")
                return None
            progress = self.__normalize_download_progress(current.percent_local)
            if current.size_local is None and progress is None:
                reject("status_shape")
                return None
            self.__store_recent_live_transfer_snapshot(
                file_id, status.file_id, current, source, status.id, status.type.value,
            )
            overlays[file_id] = ActiveProgressOverlay(
                progress, current.size_local, current.speed, current.eta,
            )
        self.__active_progress_overlay_admission_outcome = "accepted"
        return overlays

    def active_progress_overlay_admission_outcome(self) -> str:
        """Return the last fixed, identity-free overlay admission outcome."""
        return self.__active_progress_overlay_admission_outcome

    def adopt_active_progress_overlays(self, applied_model: Optional[Model] = None) -> None:
        """Commit only the consumed status invalidation after projection."""
        preserve_active_scan = MODEL_BUILDER_INVALIDATION_ACTIVE_FILES in self.__invalidation_reasons and \
            bool(self.__direct_progress_deferred_active_scan_root_file_ids)
        try:
            tracer = getattr(self, "_ModelBuilder__numeric_progress_trace", None)
            if tracer is not None and preserve_active_scan:
                for file_id in islice(self.__direct_progress_deferred_active_scan_root_file_ids, 8):
                    digest = opaque_trace_correlation(file_id)
                    if tracer.numeric_subject_selected(digest):
                        tracer.record_numeric(digest, "builder", {
                            "overlay_deferred": True, "builder_cache_present": self.__cached_model is not None,
                            **self.__stop_resume_trace_cycle_context.get("input_provenance", {}),
                        })
        except Exception:
            pass
        if applied_model is not None and not preserve_active_scan:
            self.__cached_model = applied_model
        if preserve_active_scan:
            # The root-only projection consumes the LFTP status snapshot, but
            # it does not render the active scan tree. Keep the active scan
            # dirty so a later topology/lifecycle change still reaches the
            # authoritative reconciliation path. Coalesce repeated active
            # cadence tokens: the latest scan supersedes earlier counter/mtime
            # observations while the source remains in the same safe shape.
            remaining_tokens = {
                token: event for token, event in self.__pending_invalidation_tokens.items()
                if event[0] != MODEL_BUILDER_INVALIDATION_LFTP_STATUSES
            }
            active_tokens = {
                token: event for token, event in remaining_tokens.items()
                if event[0] == MODEL_BUILDER_INVALIDATION_ACTIVE_FILES
            }
            if active_tokens:
                latest_active_token = max(active_tokens)
                remaining_tokens = {
                    token: event for token, event in remaining_tokens.items()
                    if event[0] != MODEL_BUILDER_INVALIDATION_ACTIVE_FILES
                } | {
                    latest_active_token: active_tokens[latest_active_token],
                }
            self.__pending_invalidation_tokens = remaining_tokens
            self.__invalidation_reasons = {
                reason for reason, _ in remaining_tokens.values()
            }
        else:
            self.__invalidation_reasons.clear()
            self.__pending_invalidation_tokens.clear()
        self.__lftp_touched_root_file_ids.clear()
        self.__active_progress_equivalent_root_file_ids.clear()
        if not preserve_active_scan:
            self.__active_touched_root_file_ids.clear()
            self.__direct_progress_equivalent_root_file_ids.clear()
            self.__direct_progress_deferred_active_scan_root_file_ids.clear()
        self.__lftp_regressed_root_file_ids.clear()

    def unknown_local_path_pair_ids_snapshot(self) -> frozenset[Optional[str]]:
        """Return the derived unknown-pair overlay without transferring ownership."""
        return frozenset(self.__unknown_local_path_pair_ids)

    def has_only_pending_unknown_local_path_pairs(self) -> bool:
        """Whether the derived safety overlay is the only pending render input."""
        return self.__invalidation_reasons == {
            MODEL_BUILDER_INVALIDATION_UNKNOWN_LOCAL_PAIRS,
        }

    def active_transfer_delta_diagnostics(
            self, root_file_ids: Optional[Set[str]] = None,
            status_missing_provenance: Optional[dict[str, object]] = None,
    ) -> dict[str, object]:
        """Return identity-free bounded evidence for a rejected root delta."""
        categories = {
            _ACTIVE_TRANSFER_DELTA_INVALIDATION_CATEGORIES[reason]
            for reason in self.__invalidation_reasons
            if reason in _ACTIVE_TRANSFER_DELTA_INVALIDATION_CATEGORIES
        }
        if self.__lftp_regressed_root_file_ids:
            categories.add("status")
        if self.__active_touched_root_file_ids and not self.__lftp_touched_root_file_ids:
            categories.add("root_identity")
        diagnostic_root_ids = set(root_file_ids or set())
        if not diagnostic_root_ids:
            diagnostic_root_ids.update(self.__lftp_touched_root_file_ids)
            diagnostic_root_ids.update(self.__active_touched_root_file_ids)
            for reason, affected in self.__pending_invalidation_tokens.values():
                if affected is not None:
                    if reason == MODEL_BUILDER_INVALIDATION_LOCAL_FILES:
                        for file_id in affected:
                            path, pair_id = self.__completion_file_path(file_id)
                            if path is not None:
                                diagnostic_root_ids.add(self.__root_file_id(path.split("/")[0], pair_id))
                    else:
                        diagnostic_root_ids.update(affected)
        # Mirror the selector's global-safety condition: a legacy marker is
        # ambiguous only when it applies to a selected/touched root and that
        # name has non-unique source/status visibility.
        if diagnostic_root_ids and not self.__active_transfer_delta_global_state_is_safe(
                diagnostic_root_ids,
        ):
            categories.add("ambiguity")
        result: dict[str, object] = {
            "invalidation_reasons": sorted(self.__invalidation_reasons),
            "rejection_categories": [
                category for category in _ACTIVE_TRANSFER_DELTA_REJECTION_CATEGORY_ORDER
                if category in categories
            ],
            "selector_failure": self.__active_transfer_delta_selector_failure,
            "lftp_touched_count": len(self.__lftp_touched_root_file_ids),
            "active_touched_count": len(self.__active_touched_root_file_ids),
            "lftp_regressed_count": len(self.__lftp_regressed_root_file_ids),
            "pending_token_count": len(self.__pending_invalidation_tokens),
            "token_reason_counts": {
                reason: sum(1 for candidate, _ in self.__pending_invalidation_tokens.values()
                            if candidate == reason)
                for reason in sorted({reason for reason, _ in self.__pending_invalidation_tokens.values()})
            },
        }
        if self.__active_transfer_delta_selector_failure == "status_missing" and \
                isinstance(status_missing_provenance, dict):
            provenance = dict(status_missing_provenance)
            if self.__active_transfer_delta_status_missing_match is not None:
                provenance.update(self.__active_transfer_delta_status_missing_match)
            result["status_missing_provenance"] = provenance
        return result

    def active_transfer_delta_poll_decision_diagnostics(self) -> dict[str, object]:
        """Return bounded pre-scan active-delta inputs for an opt-in poll trace."""
        return {
            "builder_pending_active_delta": self.has_pending_active_transfer_delta(),
            "builder_active_touched_count_bucket": self.__active_delta_count_bucket(
                len(self.__active_touched_root_file_ids),
            ),
            "builder_lftp_touched_count_bucket": self.__active_delta_count_bucket(
                len(self.__lftp_touched_root_file_ids),
            ),
        }

    @staticmethod
    def __active_delta_count_bucket(count: int) -> str:
        return "0" if count < 1 else "1" if count == 1 else "2-4" if count <= 4 else "5+"

    def active_transfer_delta_file_ids(
            self, known_root_file_ids: Set[str] | Callable[[str], bool], *,
            status_match_evidence: Optional[Callable[[str, Optional[str]], Mapping[str, object]]] = None,
    ) -> Optional[set[str]]:
        """Return roots eligible for a transfer-lifecycle partial publication.

        Status disappearance, a new status-only root, or any invalidation
        outside live status, active-scan, and stopped-state inputs requires the
        normal full model build.  In particular, this method never grants
        partial authority to remove a root.
        """
        self.__active_transfer_delta_selector_failure = None
        self.__active_transfer_delta_status_missing_match = None

        def reject(reason: str, file_id: Optional[str] = None) -> None:
            self.__active_transfer_delta_selector_failure = reason
            if reason == "status_missing" and file_id is not None and callable(status_match_evidence):
                root = self.__remote_file(file_id) or self.__local_file(file_id) or self.__active_files.get(file_id)
                path_pair_id = getattr(root, "path_pair_id", None)
                try:
                    evidence = status_match_evidence(file_id, path_pair_id)
                except Exception:
                    evidence = None
                if isinstance(evidence, Mapping):
                    self.__active_transfer_delta_status_missing_match = {
                        key: value for key, value in evidence.items()
                        if key in _ACTIVE_TRANSFER_DELTA_STATUS_MATCH_KEYS and type(value) is bool
                    }
            return None

        if not self.__invalidation_reasons.issubset({
                MODEL_BUILDER_INVALIDATION_LFTP_STATUSES,
                MODEL_BUILDER_INVALIDATION_ACTIVE_FILES,
                MODEL_BUILDER_INVALIDATION_CONFIRMED_LOCAL_DELETIONS,
                MODEL_BUILDER_INVALIDATION_STOPPED_FILES,
                MODEL_BUILDER_INVALIDATION_DOWNLOADED_FILES,
                MODEL_BUILDER_INVALIDATION_DOWNLOADED_TIMESTAMPS,
        }) or not self.__invalidation_reasons.intersection({
                MODEL_BUILDER_INVALIDATION_LFTP_STATUSES,
                MODEL_BUILDER_INVALIDATION_ACTIVE_FILES,
                MODEL_BUILDER_INVALIDATION_CONFIRMED_LOCAL_DELETIONS,
                MODEL_BUILDER_INVALIDATION_STOPPED_FILES,
                MODEL_BUILDER_INVALIDATION_DOWNLOADED_FILES,
                MODEL_BUILDER_INVALIDATION_DOWNLOADED_TIMESTAMPS,
        }):
            return reject("invalid_invalidation_scope")
        file_ids = set(self.__lftp_touched_root_file_ids)
        file_ids.update(self.__active_touched_root_file_ids)
        file_ids.update(
            file_id
            for reason, affected in self.__pending_invalidation_tokens.values()
            if reason in {
                MODEL_BUILDER_INVALIDATION_STOPPED_FILES,
                MODEL_BUILDER_INVALIDATION_DOWNLOADED_FILES,
                MODEL_BUILDER_INVALIDATION_DOWNLOADED_TIMESTAMPS,
                MODEL_BUILDER_INVALIDATION_CONFIRMED_LOCAL_DELETIONS,
            } and affected is not None
            for file_id in affected
        )
        if callable(known_root_file_ids):
            try:
                roots_known = all(known_root_file_ids(file_id) for file_id in file_ids)
            except Exception:
                roots_known = False
        else:
            roots_known = file_ids.issubset(known_root_file_ids)
        if not file_ids:
            return reject("no_selected_roots")
        if not roots_known:
            return reject("unknown_root")
        stopped_file_ids = {
            file_id for file_id in file_ids if file_id in self.__stopped_files
        }
        if not self.__active_touched_root_file_ids.issubset(file_ids):
            return reject("active_root_not_selected")
        if MODEL_BUILDER_INVALIDATION_LFTP_STATUSES in self.__invalidation_reasons:
            for file_id in self.__lftp_touched_root_file_ids:
                status = self.__lftp_statuses.get(file_id)
                if status is None and file_id in stopped_file_ids:
                    continue
                if status is None:
                    return reject("status_missing", file_id)
                if status.file_id != file_id:
                    return reject("status_file_id_mismatch")
                if status.state not in (LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING):
                    return reject("status_not_queued_or_running")
        # Inspect the current status shape before the aggregate regression
        # marker. A fresh empty poll is both a regression and a missing row,
        # but ``status_missing`` carries the bounded poll-match provenance
        # needed to explain why the active delta failed closed. Present
        # non-running transitions retain the broader regression reason.
        if self.__lftp_regressed_root_file_ids.intersection(file_ids).difference(stopped_file_ids):
            return reject("lftp_regressed")
        if not self.__active_transfer_delta_global_state_is_safe(file_ids):
            return reject("ambiguous_global_visibility")
        return file_ids

    def __active_transfer_delta_global_state_is_safe(self, root_file_ids: Set[str]) -> bool:
        """Reject root deltas whose rendering depends on global root visibility.

        ``build_model`` suppresses legacy name-only extraction markers when a
        name is ambiguous across path pairs.  Rendering one root cannot prove
        that absence, so reject the fast path before creating a misleading
        EXTRACTED state.  Collision and local-only winner caches are only
        authoritative after full builds; this delta never updates them.
        """
        selected_names = {
            (self.__remote_file(file_id) or self.__local_file(file_id)).name
            for file_id in root_file_ids
            if self.__remote_file(file_id) is not None or self.__local_file(file_id) is not None
        }
        if not selected_names.intersection(self.__extracted_files):
            return True
        return all(
            self.__source_name_counts.get(name, 0) + self.__status_only_name_counts.get(name, 0) +
            self.__active_only_name_counts.get(name, 0) <= 1
            for name in selected_names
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
        def timed(phase: str, started_ns: int) -> None:
            if timing is not None:
                try:
                    timing(phase, max(0, (time.monotonic_ns() - started_ns) // 1_000_000))
                except Exception:
                    pass

        started_ns = time.monotonic_ns() if timing is not None else 0
        partial = ModelBuilder()
        partial.__verified_mirror_final_views = self.__verified_mirror_final_views.copy()
        partial.__current_child_ownership = set(self.__current_child_ownership)
        partial.__current_child_directories = set(self.__current_child_directories)
        partial.logger = self.logger
        partial.__target_archive_trace_logger = self.__target_archive_trace_logger
        partial.__stop_resume_trace_cycle_id = self.__stop_resume_trace_cycle_id
        partial.__stop_resume_trace_cycle_context = dict(self.__stop_resume_trace_cycle_context)
        partial.__stop_resume_trace_breadcrumb = self.__stop_resume_trace_breadcrumb
        partial.__numeric_progress_trace = getattr(self, "_ModelBuilder__numeric_progress_trace", None)
        partial.__stop_resume_trace_last_signatures = OrderedDict(self.__stop_resume_trace_last_signatures)
        partial.__stop_resume_trace_last_enabled = self.__stop_resume_trace_last_enabled
        partial.__model_publication_trace_last_enabled = self.__model_publication_trace_last_enabled
        partial.__model_publication_trace_epoch = self.__model_publication_trace_epoch
        partial.__model_publication_trace_build_kind = "partial_candidate"
        selected_pair_ids = {
            self.__file_id_path_pair_id(file_id) for file_id in root_file_ids
        }
        timed("selected_pair", started_ns)
        started_ns = time.monotonic_ns() if timing is not None else 0
        partial.__local_files_by_pair = {
            pair_id: {
                file_id: file for file_id, file in files.items()
                if file_id in root_file_ids
            }
            for pair_id in selected_pair_ids
            for files in (self.__local_files_by_pair.get(pair_id, {}),)
            if files
        }
        partial.__transient_final_sources = {
            key: source for key, source in self.__transient_final_sources.items() if key in root_file_ids
        }
        partial.__remote_files_by_pair = {
            pair_id: {
                file_id: file for file_id, file in files.items()
                if file_id in root_file_ids
            }
            for pair_id in selected_pair_ids
            for files in (self.__remote_files_by_pair.get(pair_id, {}),)
            if files
        }
        partial.__active_files = {
            file_id: file for file_id, file in self.__active_files.items()
            if file_id in root_file_ids
        }
        partial.__active_file_ids = set()
        for active_file in partial.__active_files.values():
            partial.__collect_active_file_ids(active_file, partial.__active_file_ids)
        partial.__lftp_statuses = {
            file_id: status for file_id, status in self.__lftp_statuses.items()
            if file_id in root_file_ids or (
                file_id in self.__current_child_ownership and
                self.__nested_lftp_status_root_file_id(status) in root_file_ids
            )
        }
        partial.__ambiguous_lftp_status_file_ids = {
            file_id for file_id in self.__ambiguous_lftp_status_file_ids
            if file_id in root_file_ids
        }
        partial.__recent_live_transfer_snapshots = {
            file_id: snapshot for file_id, snapshot in self.__recent_live_transfer_snapshots.items()
            if file_id in root_file_ids or snapshot.root_file_id in root_file_ids
        }
        partial.__persisted_display_progress_floors = {
            file_id: floor for file_id, floor in self.__persisted_display_progress_floors.items()
            if file_id in root_file_ids
        }
        partial.__startup_folder_progress = {
            file_id: progress for file_id, progress in self.__startup_folder_progress.items()
            if progress.matches_source(partial.__remote_file(file_id))
        }
        partial.__lifecycle_revoked_status_identities = {
            file_id: identity for file_id, identity in self.__lifecycle_revoked_status_identities.items()
            if file_id in root_file_ids
        }
        partial.__retained_stopped_transfer_snapshots = {
            file_id: snapshot for file_id, snapshot in self.__retained_stopped_transfer_snapshots.items()
            if file_id in root_file_ids or snapshot.root_file_id in root_file_ids
        }
        partial.__downloaded_files = None if self.__downloaded_files is None else set(self.__downloaded_files)
        partial.__downloaded_timestamps = dict(self.__downloaded_timestamps)
        partial.__downloaded_timestamp_overlay_generation = self.__downloaded_timestamp_overlay_generation
        partial.__extract_statuses = dict(self.__extract_statuses)
        partial.__extracted_files = set(self.__extracted_files)
        partial.__stopped_files = set(self.__stopped_files)
        partial.__validation_statuses = dict(self.__validation_statuses)
        partial.__move_failed_files = set(self.__move_failed_files)
        partial.__final_move_succeeded_files = set(self.__final_move_succeeded_files)
        partial.__unknown_local_path_pair_ids = set(self.__unknown_local_path_pair_ids)
        partial.__local_root_paths = dict(self.__local_root_paths)
        partial.__local_staging_paths = dict(self.__local_staging_paths)
        timed("global_copy", started_ns)
        started_ns = time.monotonic_ns() if timing is not None else 0
        self.__stage_checkpoint_invalidations(partial)
        built_model = partial.build_model()
        timed("partial_build", started_ns)
        return _ActiveTransferRootBuild(
            model=built_model,
            recent_live_transfer_snapshots=dict(partial.__recent_live_transfer_snapshots),
            retained_stopped_transfer_snapshots=dict(partial.__retained_stopped_transfer_snapshots),
        )

    def set_startup_folder_progress(self, file_id: str, source: SystemFile, fingerprint: str, stage_bytes: int) -> None:
        """Retain display-only bytes from the verified saved-folder dispatch."""
        if stage_bytes > 0 and self.__remote_file(file_id) is source and file_id not in self.__stopped_files:
            self.__startup_folder_progress[file_id] = _StartupFolderProgress(source, fingerprint, stage_bytes)
            self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_LFTP_STATUSES, {file_id})

    def rebind_startup_folder_progress_sources(
            self, accepted_root: Callable[[Optional[str], str], Optional[tuple[SystemFile, str]]],
    ) -> None:
        for file_id, progress in tuple(self.__startup_folder_progress.items()):
            receipt = accepted_root(self.__file_id_path_pair_id(file_id), progress.source.name)
            if receipt is None:
                continue
            source, fingerprint = receipt
            if fingerprint != progress.fingerprint:
                self.clear_startup_folder_progress(file_id)
                continue
            current = self.__remote_file(file_id)
            if progress.matches_source(current):
                self.__startup_folder_progress[file_id] = replace(
                    progress, source=current, accepted_successor=source,
                )

    def __startup_mirror_stage_bytes(
            self, file_id: str, remote: Optional[SystemFile], status: Optional[LftpJobStatus],
    ) -> int:
        progress = self.__startup_folder_progress.get(file_id)
        if progress is None or status is None or status.type != LftpJobStatus.Type.MIRROR or \
                status.file_id != file_id or not progress.matches_source(remote):
            return 0
        if status.state == LftpJobStatus.State.QUEUED and progress.job_id is None:
            return progress.stage_bytes
        return progress.stage_bytes if status.state == LftpJobStatus.State.RUNNING and progress.job_id == status.id else 0

    def confirm_startup_folder_progress(self, file_id: str, status: LftpJobStatus) -> None:
        progress = self.__startup_folder_progress.get(file_id)
        if progress is not None and progress.job_id is None and status.file_id == file_id and \
                status.type == LftpJobStatus.Type.MIRROR and status.state == LftpJobStatus.State.RUNNING:
            self.__startup_folder_progress[file_id] = replace(progress, job_id=status.id)

    def clear_startup_folder_progress(self, file_id: str) -> None:
        if self.__startup_folder_progress.pop(file_id, None) is not None:
            self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_LFTP_STATUSES, {file_id})

    def __observe_startup_folder_jobs(self) -> None:
        for file_id, progress in tuple(self.__startup_folder_progress.items()):
            status = self.__lftp_statuses.get(file_id)
            if file_id in self.__ambiguous_lftp_status_file_ids or (
                    progress.job_id is not None and (status is None or status.state != LftpJobStatus.State.RUNNING)) or (
                    status is not None and status.type != LftpJobStatus.Type.MIRROR):
                self.clear_startup_folder_progress(file_id)
                continue
            if status is None or progress.job_id is None:
                continue
            raw = self.__transfer_state(status.total_transfer_state).size_local
            if progress.job_id != status.id or (raw == 0 and progress.positive_counter_seen):
                self.clear_startup_folder_progress(file_id)
                self.__evict_recent_live_transfer_snapshots(file_id)
            elif not progress.positive_counter_seen and raw is not None and raw > 0:
                self.__startup_folder_progress[file_id] = replace(progress, positive_counter_seen=True)

    def set_lftp_statuses(self, lftp_statuses: List[LftpJobStatus], *,
                          retired_final_folder_file_ids: Iterable[str] = ()) -> None:
        started_at = self.__begin_duration(DURATION_MODEL_BUILDER_SET_LFTP_STATUSES)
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
                file.file_id: file for file in lftp_statuses
                if status_counts[file.file_id] == 1
            }
            self.__observe_startup_folder_jobs()
            # A Queue/Stop lifecycle can observe the previous RUNNING row for
            # one final poll.  Only a different (id, type) proves the new
            # lifecycle is current and may publish fresh snapshots again.
            for file_id, revoked_identity in list(self.__lifecycle_revoked_status_identities.items()):
                status = self.__lftp_statuses.get(file_id)
                if status is not None and (status.id, status.type.value) != revoked_identity:
                    self.__lifecycle_revoked_status_identities.pop(file_id, None)
            # A duplicate poll is not a status retirement.  It is an
            # ambiguous replacement, so do not let a previously published
            # live snapshot silently become the full-build fallback.
            for snapshots in (
                    self.__recent_live_transfer_snapshots,
                    self.__retained_stopped_transfer_snapshots,
            ):
                for snapshot_id, snapshot in list(snapshots.items()):
                    if snapshot_id in self.__ambiguous_lftp_status_file_ids or \
                            snapshot.root_file_id in self.__ambiguous_lftp_status_file_ids:
                        snapshots.pop(snapshot_id, None)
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
                self.__lftp_regressed_root_file_ids.update({
                    file_id for file_id in touched_file_ids
                    if prev_lftp_statuses.get(file_id) is not None and
                    prev_lftp_statuses[file_id].state == LftpJobStatus.State.RUNNING and
                    (self.__lftp_statuses.get(file_id) is None or
                     self.__lftp_statuses[file_id].state != LftpJobStatus.State.RUNNING)
                })
                for file_id in touched_file_ids:
                    self.__update_status_only_name_count(file_id)
                self.__invalidate_cache(
                    MODEL_BUILDER_INVALIDATION_LFTP_STATUSES,
                    touched_file_ids,
                )
        finally:
            self.__finish_duration(DURATION_MODEL_BUILDER_SET_LFTP_STATUSES, started_at)

    def set_persisted_display_progress_floors(
            self, floors: Mapping[str, tuple[int, int, int, int, int]],
    ) -> None:
        """Install restart-only display floors from ControllerPersist.

        Validation happens again at use time against the current scan/status;
        this setter deliberately has no lifecycle side effects.
        """
        self.__persisted_display_progress_floors = {
            file_id: floor for file_id, floor in floors.items()
            if isinstance(file_id, str) and isinstance(floor, tuple) and len(floor) == 5 and
            all(type(value) is int for value in floor) and file_id not in self.__stopped_files
        }

    def persisted_display_progress_floors(self) -> dict[str, tuple[int, int, int, int, int]]:
        """Return only live, sidecar-backed, non-terminal display floors."""
        floors: dict[str, tuple[int, int, int, int, int]] = {}
        # Do not let a progressive/pair/active partial that did not select a
        # root erase a restart handoff owned by the full builder.  Retain it
        # only while current authority has not disproved it.
        for file_id, floor in self.__persisted_display_progress_floors.items():
            status = self.__lftp_statuses.get(file_id)
            remote = self.__remote_file(file_id)
            local = self.__active_files.get(file_id) or self.__local_file(file_id)
            if file_id in self.__stopped_files or status is None or \
                    status.state != LftpJobStatus.State.RUNNING or status.type != LftpJobStatus.Type.PGET:
                continue
            if self.__is_lifecycle_revoked_status_identity(file_id, status.id, status.type):
                continue
            if remote is None or remote.is_dir or type(remote.mtime_ns) is not int:
                continue
            if local is not None and not getattr(local, "status_sidecar_ready", False):
                continue
            raw = self.__transfer_state(status.total_transfer_state)
            if type(raw.size_local) is not int or type(raw.size_remote) is not int or \
                    not 0 < raw.size_local <= raw.size_remote <= remote.size:
                continue
            bytes_floor, percent_floor, source_size, source_mtime, subset_total = floor
            if source_size == remote.size and source_mtime == remote.mtime_ns // 1_000_000_000 and \
                    subset_total == raw.size_remote and 0 < bytes_floor < remote.size and \
                    percent_floor == min(99, int(round(bytes_floor * 100 / remote.size))):
                floors[file_id] = floor
        for file_id, snapshot in self.__recent_live_transfer_snapshots.items():
            status = self.__lftp_statuses.get(snapshot.root_file_id)
            remote = self.__remote_file(file_id)
            local = self.__active_files.get(snapshot.root_file_id) or self.__local_file(file_id)
            raw = self.__transfer_state(status.total_transfer_state) if status is not None and \
                status.state == LftpJobStatus.State.RUNNING else None
            if status is None or status.type != LftpJobStatus.Type.PGET or \
                    self.__is_stopped_file(file_id, remote, local, status) or \
                    remote is None or remote.is_dir or not getattr(local, "status_sidecar_ready", False) or \
                    raw is None or type(raw.size_remote) is not int or not 0 < raw.size_remote <= remote.size or \
                    type(raw.size_local) is not int or not 0 < raw.size_local <= raw.size_remote or \
                    type(remote.mtime_ns) is not int or snapshot.size_local is None or \
                    snapshot.size_local <= 0 or snapshot.size_local >= remote.size:
                continue
            if self.__is_lifecycle_revoked_status_identity(snapshot.root_file_id, status.id, status.type):
                continue
            percent = min(99, int(round(snapshot.size_local * 100 / remote.size)))
            floors[file_id] = (snapshot.size_local, percent, remote.size,
                               remote.mtime_ns // 1_000_000_000, raw.size_remote)
        return floors

    def __apply_persisted_display_progress_floor(
            self, file_id: str, state: _TransferState, raw_state: _TransferState,
            remote: Optional[SystemFile], local: Optional[SystemFile], status: Optional[LftpJobStatus],
    ) -> _TransferState:
        """Apply a conservative post-restart presentation floor.

        A valid sidecar and exact source/subset topology are required.  This
        only changes the rendered counter for a currently running transfer;
        zero/reset, stop, Queue replacement, and completion retain their
        existing authoritative paths.
        """
        floor = self.__persisted_display_progress_floors.get(file_id)
        if floor is None or status is None or status.state != LftpJobStatus.State.RUNNING or \
                status.type != LftpJobStatus.Type.PGET or \
                remote is None or remote.is_dir or not getattr(
                    local or self.__active_files.get(status.file_id), "status_sidecar_ready", False
                ) or \
                type(raw_state.size_local) is not int or type(raw_state.size_remote) is not int or \
                not 0 < raw_state.size_local <= raw_state.size_remote or \
                not 0 < raw_state.size_remote <= remote.size or \
                type(remote.mtime_ns) is not int:
            return state
        if self.__is_lifecycle_revoked_status_identity(file_id, status.id, status.type):
            return state
        bytes_floor, percent_floor, source_size, source_mtime, subset_total = floor
        if source_size != remote.size or source_mtime != remote.mtime_ns // 1_000_000_000 or \
                not 0 < subset_total <= source_size or subset_total != raw_state.size_remote or \
                not 0 < bytes_floor < remote.size or \
                percent_floor != min(99, int(round(bytes_floor * 100 / remote.size))):
            return state
        size_local = max(state.size_local or 0, bytes_floor)
        percent = max(ModelBuilder.__normalize_download_progress(state.percent_local) or 0, percent_floor)
        return _TransferState(min(size_local, remote.size), state.size_remote, min(percent, 99), state.speed, state.eta)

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
        removed = False
        for snapshots in (
                self.__recent_live_transfer_snapshots,
                self.__retained_stopped_transfer_snapshots,
        ):
            for snapshot_id, snapshot in list(snapshots.items()):
                if snapshot_id in ambiguous_file_ids or \
                        snapshot.root_file_id in ambiguous_file_ids:
                    snapshots.pop(snapshot_id, None)
                    removed = True
        if removed:
            self.__invalidate_cache(
                MODEL_BUILDER_INVALIDATION_LFTP_STATUSES,
                touched_lftp_root_file_ids=ambiguous_file_ids,
                affected_file_ids=ambiguous_file_ids,
            )

    def evict_recent_live_transfer_snapshots_missing_roots(self, active_root_file_ids: Set[str]) -> None:
        removed = False
        for file_id, snapshot in list(self.__recent_live_transfer_snapshots.items()):
            if snapshot.root_file_id in active_root_file_ids:
                continue
            root_status = self.__lftp_statuses.get(snapshot.root_file_id)
            if self.__is_stopped_file(file_id) or self.__is_stopped_file(snapshot.root_file_id, status=root_status):
                continue
            self.__recent_live_transfer_snapshots.pop(file_id, None)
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
        root_snapshots: dict[str, _RecentLiveTransferSnapshot] = {}
        for snapshot in self.__recent_live_transfer_snapshots.values():
            root_snapshots.setdefault(snapshot.root_file_id, snapshot)
        canonical_claims_by_legacy_root = self.__completion_snapshot_canonical_claims(
            completed_file_ids,
        )
        preserved_file_ids = {
            file_id for file_id in (preserve_file_ids or set())
            if isinstance(file_id, str)
        }
        release_checkpoint_file_ids = {
            file_id for file_id in (release_resumable_checkpoint_file_ids or set())
            if isinstance(file_id, str)
        }
        root_file_ids_to_evict: set[str] = set()
        retired_identities_by_root: dict[str, set[tuple[int, str]]] = {}
        for completed_file_id in completed_file_ids:
            _, snapshot = self.__resolve_transfer_snapshot(
                root_snapshots, completed_file_id, completed_file_id,
            )
            if snapshot is None:
                continue
            root_file_id = snapshot.root_file_id
            if completed_file_id in preserved_file_ids or root_file_id in preserved_file_ids:
                continue
            if (self.__file_id_path_pair_id(completed_file_id) is not None and
                    root_file_id == completed_file_id) or \
                    canonical_claims_by_legacy_root.get(root_file_id) == {completed_file_id}:
                root_file_ids_to_evict.add(root_file_id)
                if retired_job_identities is not None:
                    identity = retired_job_identities.get(completed_file_id)
                    if isinstance(identity, tuple) and len(identity) == 2 and \
                            type(identity[0]) is int and identity[0] >= 0 and \
                            isinstance(identity[1], str) and identity[1]:
                        retired_identities_by_root.setdefault(root_file_id, set()).add(identity)

        removed = False
        for file_id, snapshot in list(self.__recent_live_transfer_snapshots.items()):
            if snapshot.root_file_id in root_file_ids_to_evict:
                if retired_job_identities is not None:
                    expected_identities = retired_identities_by_root.get(snapshot.root_file_id)
                    snapshot_identity = (snapshot.lftp_job_id, snapshot.lftp_job_type)
                    # A completion handoff may retire only the job that
                    # actually ended. If that identity is unavailable, keep
                    # the floor until a later scan/status boundary supplies
                    # enough evidence; a same-name replacement must not erase
                    # or inherit the wrong lifecycle's snapshot.
                    if not expected_identities or snapshot_identity not in expected_identities:
                        continue
                if self.__is_pending_staging_pget_snapshot(file_id, snapshot) and \
                        file_id not in release_checkpoint_file_ids and \
                        snapshot.root_file_id not in release_checkpoint_file_ids:
                    # A healthy status retirement only starts the physical
                    # completion handoff.  Keep the accepted same-job PGET
                    # floor while its staging target is still incomplete;
                    # the next scan can then prove completion or expose a
                    # genuine reset without presenting the lower staging
                    # checkpoint as an inferred Stop.
                    continue
                self.__recent_live_transfer_snapshots.pop(file_id, None)
                removed = True
        if removed:
            self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_LFTP_STATUSES)

    def recent_live_transfer_snapshot_identities(
            self, file_ids: Set[str],
    ) -> dict[str, tuple[int, str]]:
        """Return completion identity evidence before status replacement."""
        identities: dict[str, tuple[int, str]] = {}
        for file_id in file_ids:
            _, snapshot = self.__resolve_recent_live_transfer_snapshot(file_id, file_id)
            if snapshot is None or type(snapshot.lftp_job_id) is not int or \
                    snapshot.lftp_job_id < 0 or not isinstance(snapshot.lftp_job_type, str) or \
                    not snapshot.lftp_job_type:
                continue
            identities[file_id] = (snapshot.lftp_job_id, snapshot.lftp_job_type)
        return identities

    def __is_pending_staging_pget_snapshot(
            self, file_id: str, snapshot: _RecentLiveTransferSnapshot,
    ) -> bool:
        """Whether a retired PGET snapshot still guards incomplete staging."""
        if type(snapshot.lftp_job_id) is not int or snapshot.lftp_job_id < 0 or \
                snapshot.lftp_job_type != LftpJobStatus.Type.PGET.value:
            return False
        current_status = self.__lftp_statuses.get(snapshot.root_file_id) or self.__lftp_statuses.get(file_id)
        if current_status is not None and (
                current_status.id, current_status.type.value,
        ) != (snapshot.lftp_job_id, snapshot.lftp_job_type):
            return False
        source_unavailable = False
        for candidate_id in (file_id, snapshot.root_file_id):
            remote = self.__remote_file(candidate_id)
            local = self.__active_files.get(candidate_id) or self.__local_file(candidate_id)
            if remote is None or local is None or not getattr(local, "is_staging", False):
                source_unavailable = source_unavailable or remote is None or local is None
                continue
            if self.__is_stopped_file(candidate_id, remote, local):
                return False
            if not local.is_dir and local.size == 0:
                # A zero-byte staging scan is the explicit reset boundary;
                # retaining the retired floor would resurrect the old job.
                return False
            return not self.__effective_local_tree_proves_completion(remote, local)
        # Completion/reset evidence is not available yet. Keep the retired
        # same-job floor until an authoritative source supplies either proof.
        return source_unavailable

    def evict_transfer_progress_for_lifecycle(self, file_ids: Set[str]) -> None:
        """Revoke exact transient progress at Queue/Stop lifecycle replacement.

        This is narrower than status retirement: a replacement operation can
        retain the same canonical source and a still-running old status for a
        short interval, so leaving its recent snapshot would let harvest
        recreate a revoked persisted display floor.
        """
        if not file_ids:
            return
        removed = False
        for file_id in file_ids:
            status = self.__lftp_statuses.get(file_id)
            if status is not None and status.state == LftpJobStatus.State.RUNNING:
                self.__lifecycle_revoked_status_identities[file_id] = (status.id, status.type.value)
        for snapshots in (
                self.__recent_live_transfer_snapshots,
                self.__retained_stopped_transfer_snapshots,
        ):
            for snapshot_id, snapshot in list(snapshots.items()):
                if snapshot_id in file_ids or snapshot.root_file_id in file_ids:
                    snapshots.pop(snapshot_id, None)
                    removed = True
        for file_id in file_ids:
            self.clear_startup_folder_progress(file_id)
            if self.__persisted_display_progress_floors.pop(file_id, None) is not None:
                removed = True
        if removed:
            self.__invalidate_cache(
                MODEL_BUILDER_INVALIDATION_LFTP_STATUSES,
                affected_file_ids=file_ids,
            )

    def __completion_snapshot_canonical_claims(
            self,
            completed_file_ids: Set[str],
    ) -> dict[str, set[str]]:
        """Build one completion-local census of canonical legacy-alias claims."""
        authoritative_file_ids = set(completed_file_ids)
        authoritative_file_ids.update(self.__local_files())
        authoritative_file_ids.update(self.__remote_files())
        authoritative_file_ids.update(self.__active_files)
        authoritative_file_ids.update(self.__lftp_statuses)
        authoritative_file_ids.update(self.__stopped_files)
        candidate_file_ids = set(authoritative_file_ids)
        for file_id, snapshot in self.__recent_live_transfer_snapshots.items():
            candidate_file_ids.add(file_id)
            if self.__file_id_path_pair_id(snapshot.root_file_id) is not None:
                candidate_file_ids.add(snapshot.root_file_id)
        for file_id, snapshot in self.__retained_stopped_transfer_snapshots.items():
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

    def retained_marker_inputs(self):
        """Borrow exact owner-side history inputs, which setters replace rather than mutate."""
        terminal = (self.__downloaded_files or frozenset(), self.__extracted_files,
                    self.__final_move_succeeded_files)
        return terminal, self.__downloaded_timestamps

    def set_downloaded_files(self, downloaded_files: Set[str]) -> Optional[int]:
        prev_downloaded_files = self.__downloaded_files
        self.__downloaded_files = set(downloaded_files)
        # Invalidate the cache
        if self.__downloaded_files != prev_downloaded_files:
            changed_file_ids = set(self.__downloaded_files or set())
            changed_file_ids.update(prev_downloaded_files or set())
            changed_file_ids = {
                file_id for file_id in changed_file_ids
                if (file_id in (self.__downloaded_files or set())) !=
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
        previous = self.__unknown_local_path_pair_ids
        if normalized == previous:
            return
        added = normalized.difference(previous)
        removed = previous.difference(normalized)
        self.__unknown_local_path_pair_ids = normalized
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
            file_id in self.__active_files
            for path_pair_id in added
            for file_id in self.__local_files_by_pair.get(path_pair_id, {})
        )
        if cached_model is None or removed or added_hides_deleted or added_has_local_active_root:
            self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_UNKNOWN_LOCAL_PAIRS)

    def __has_same_running_mirror_delta(self, path_pair_id: Optional[str], model: Model) -> bool:
        if not self.__invalidation_reasons or not self.__invalidation_reasons <= {
                MODEL_BUILDER_INVALIDATION_ACTIVE_FILES, MODEL_BUILDER_INVALIDATION_LFTP_STATUSES,
        }:
            return False
        touched = self.__active_touched_root_file_ids | self.__lftp_touched_root_file_ids
        if len(touched) != 1:
            return False
        file_id = next(iter(touched))
        status = self.__lftp_statuses.get(file_id)
        staged = self.__active_files.get(file_id)
        if status is None or status.path_pair_id != path_pair_id or staged is None or not staged.is_dir or \
                status.type != LftpJobStatus.Type.MIRROR or status.state != LftpJobStatus.State.RUNNING or \
                self.__is_lifecycle_revoked_status_identity(file_id, status.id, status.type.value):
            return False
        size = status.total_transfer_state.size_local if status.total_transfer_state is not None else None
        if type(size) is not int or size <= 0:
            return False
        published, owner = model.published_file_with_job_identity(file_id)
        return published is not None and owner == (status.id, status.type.value) and \
            published.path_pair_id == path_pair_id and published.is_dir and \
            published.state == ModelFile.State.DOWNLOADING and published.is_stoppable and \
            bool(published.transferred_size) and \
            not (published.explicitly_stopped or published.final_move_pending or published.final_move_succeeded)

    def set_downloaded_timestamps(self, downloaded_timestamps: Dict[str, float]) -> None:
        previous = self.__downloaded_timestamps
        self.__downloaded_timestamps = dict(downloaded_timestamps)
        if self.__downloaded_timestamps != previous:
            self.__downloaded_timestamp_overlay_generation += 1
            changed_file_ids = {
                file_id for file_id in set(previous).union(self.__downloaded_timestamps)
                if previous.get(file_id) != self.__downloaded_timestamps.get(file_id)
            }
            self.__invalidate_cache(
                MODEL_BUILDER_INVALIDATION_DOWNLOADED_TIMESTAMPS,
                affected_file_ids=changed_file_ids,
            )

    @property
    def downloaded_timestamp_overlay_generation(self) -> int:
        return self.__downloaded_timestamp_overlay_generation

    def set_extract_statuses(self, extract_statuses: List[ExtractStatus]) -> None:
        prev_extract_statuses = self.__extract_statuses
        self.__extract_statuses = {
            self.__extract_status_key(status): status for status in extract_statuses
        }
        # Invalidate the cache
        if self.__extract_statuses != prev_extract_statuses:
            self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_EXTRACT_STATUSES)

    def set_extracted_files(self, extracted_files: Set[str]) -> None:
        prev_extracted_files = self.__extracted_files
        self.__extracted_files = set(extracted_files)
        # Invalidate the cache
        if self.__extracted_files != prev_extracted_files:
            self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_EXTRACTED_FILES)

    def set_stopped_files(self, stopped_files: Set[str]) -> None:
        started_at = self.__begin_duration(DURATION_MODEL_BUILDER_SET_STOPPED_FILES)
        try:
            prev_stopped_files = self.__stopped_files
            self.__stopped_files = set(stopped_files)
            for file_id in self.__stopped_files:
                self.__persisted_display_progress_floors.pop(file_id, None)
                self.clear_startup_folder_progress(file_id)
            self.__sweep_recent_live_transfer_snapshots()
            # Invalidate the cache
            if self.__stopped_files != prev_stopped_files:
                self.__invalidate_cache(
                    MODEL_BUILDER_INVALIDATION_STOPPED_FILES,
                    affected_file_ids=self.__stopped_files.symmetric_difference(prev_stopped_files),
                )
        finally:
            self.__finish_duration(DURATION_MODEL_BUILDER_SET_STOPPED_FILES, started_at)

    def set_move_failed_files(self, move_failed_files: Set[str]) -> Optional[int]:
        previous = self.__move_failed_files
        self.__move_failed_files = set(move_failed_files)
        if self.__move_failed_files != previous:
            changed_file_ids = self.__move_failed_files.symmetric_difference(previous)
            return self.__invalidate_cache(
                MODEL_BUILDER_INVALIDATION_MOVE_FAILED_FILES,
                affected_file_ids=changed_file_ids,
            )
        return None

    def set_final_move_succeeded_files(self, file_ids: Set[str]) -> None:
        previous = self.__final_move_succeeded_files
        self.__final_move_succeeded_files = set(file_ids)
        if self.__final_move_succeeded_files != previous:
            self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_FINAL_MOVE_SUCCEEDED_FILES)

    def set_validation_statuses(self, validation_statuses: List[ValidateStatus]) -> None:
        prev_validation_statuses = self.__validation_statuses
        self.__validation_statuses = {status.file_id: status for status in validation_statuses}
        if self.__validation_statuses != prev_validation_statuses:
            self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_VALIDATION_STATUSES)

    def clear(self) -> None:
        self.__verified_staged_placement_views.clear()
        self.__active_transfer_delta_selector_failure = None
        self.__active_transfer_delta_status_missing_match = None
        self.__local_files_by_pair.clear()
        self.__transient_final_sources.clear()
        self.__replace_local_library_inventory({})
        self.__active_files.clear()
        self.__remote_files_by_pair.clear()
        self.__source_name_counts.clear()
        self.__local_root_name_counts.clear()
        self.__status_only_file_names.clear()
        self.__status_only_name_counts.clear()
        self.__active_only_file_names.clear()
        self.__active_only_name_counts.clear()
        self.__active_file_ids.clear()
        self.__lftp_statuses.clear()
        self.__current_child_ownership.clear()
        self.__current_child_directories.clear()
        self.__ambiguous_lftp_status_file_ids.clear()
        self.__recent_live_transfer_snapshots.clear()
        self.__retained_stopped_transfer_snapshots.clear()
        self.__persisted_display_progress_floors.clear()
        self.__startup_folder_progress.clear()
        self.__lifecycle_revoked_status_identities.clear()
        self.__downloaded_files = None
        if self.__downloaded_timestamps:
            self.__downloaded_timestamp_overlay_generation += 1
        self.__downloaded_timestamps = {}
        self.__extract_statuses.clear()
        self.__extracted_files = set()
        self.__stopped_files.clear()
        self.__validation_statuses.clear()
        self.__move_failed_files.clear()
        self.__final_move_succeeded_files = set()
        self.__suppressed_ambiguous_extracted_file_names.clear()
        self.__stop_resume_trace_last_signatures.clear()
        self.__direct_progress_deferred_active_scan_root_file_ids.clear()
        self.__direct_progress_active_scan_blocked_root_file_ids.clear()
        self.__direct_progress_structural_blocked_root_file_ids.clear()
        self.__invalidate_cache(MODEL_BUILDER_INVALIDATION_CLEAR)
        self.__cached_unresolved_staging_collision_file_ids.clear()
        self.__cached_terminalizable_staging_collision_file_ids.clear()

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
        return frozenset(self.__pending_invalidation_tokens)

    def invalidation_token_matches_file(self, token: int, file_id: str) -> bool:
        """Return whether a token changed exactly one known file identity."""
        event = self.__pending_invalidation_tokens.get(token)
        return event is not None and event[1] == frozenset({file_id})

    def active_staging_custody(self, file_id: str) -> Optional[tuple]:
        """Use the already-scanned inode membership of one exact staged root."""
        return self.scanned_staging_custody(self.__active_files.get(file_id))

    @staticmethod
    def scanned_staging_custody(root: Optional[SystemFile]) -> Optional[tuple]:
        """Return the bounded inode membership from the supplied scan root."""
        if root is None:
            return None
        work = [((), root)]
        identities = set()
        entries = []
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

    def owner_source_shape(self, pair: str, selected_roots: frozenset[str]) -> Optional[tuple]:
        """Bounded structural witness only. Scan authority is a separate fence."""
        local = self.__local_files_by_pair.get(pair, {})
        if (not selected_roots or len(selected_roots) > 8 or not selected_roots <= local.keys()
                or selected_roots.intersection(self.__remote_files_by_pair.get(pair, {}))
                or self.__unknown_local_path_pair_ids or len(self.__local_root_paths) > 16
                or len(self.__local_staging_paths) > 16):
            return None
        # A local-only addition has no live, transient, or legacy writer in
        # the selected pair. These are owner working sets, not library roots.
        dynamic_sources = (self.__active_files, self.__lftp_statuses, self.__transient_final_sources)
        if (sum(map(len, dynamic_sources)) > 64
                or any(self.__file_id_path_pair_id(key) in (None, pair)
                       for group in dynamic_sources for key in group)):
            return None
        root_keys = tuple(self.__local_root_name_key(local[key], pair) for key in selected_roots)
        if any(key is None or self.__local_root_name_counts.get(key) != 1 for key in root_keys):
            return None
        marker_groups = (
            self.__downloaded_files or set(), self.__downloaded_timestamps, self.__extracted_files,
            self.__stopped_files, self.__move_failed_files, self.__final_move_succeeded_files,
            self.__extract_statuses, self.__validation_statuses, self.__persisted_display_progress_floors,
            self.__lifecycle_revoked_status_identities,
        )
        work = [(0, "", local[key]) for key in sorted(selected_roots, reverse=True)]
        values = []
        while work:
            depth, parent, node = work.pop()
            if (type(node) is not SystemFile or node.is_staging or node.has_staging_origin is True
                    or node.has_staging_collision or node.status_sidecar_ready or len(values) + len(work) >= 64
                    or node.name in ("", ".", "..") or "/" in node.name or "\\" in node.name):
                return None
            path = os.path.join(parent, node.name)
            file_id = ModelFile.build_file_id(path, pair)
            if node.name in self.__extracted_files or any(file_id in group for group in marker_groups):
                return None
            children = tuple(islice(node.iter_children(), 65 - len(values) - len(work)))
            if (len(children) + len(values) + len(work) >= 64
                    or len({child.name for child in children}) != len(children)):
                return None
            if depth and node.path_pair_id not in (None, pair):
                return None
            values.append((depth, node.name, node.size, node.is_dir, node.path_pair_id, node.path_pair_name,
                           node.has_staging_origin,
                           node.timestamp_created, node.timestamp_modified, node.mtime_ns))
            work.extend((depth + 1, path, child) for child in reversed(children))
        return (tuple(values), tuple(self.__local_root_paths.items()), tuple(self.__local_staging_paths.items()))

    def snapshot_detached_local_renderer(self, pair: str, selected_roots: frozenset[str], copy_roots):
        """Construct an isolated renderer from the established final-only source slice."""
        if self.owner_source_shape(pair, selected_roots) is None:
            return None
        renderer = ModelBuilder()
        renderer.logger = self.__build_dummy_model_logger()
        renderer.__target_archive_trace_logger = renderer.logger
        renderer.__local_root_paths = dict(self.__local_root_paths)
        renderer.__local_staging_paths = dict(self.__local_staging_paths)
        renderer.__downloaded_timestamp_overlay_generation = self.__downloaded_timestamp_overlay_generation
        inventory = self.__local_library_inventory_by_pair.get(pair)
        if inventory is None:
            return None
        renderer.__local_library_inventory_by_pair[pair] = inventory
        sources = self.__local_files_by_pair[pair]
        renderer.__local_files_by_pair[pair] = copy_roots({key: sources[key] for key in selected_roots})
        renderer.__refresh_local_root_name_counts()
        return renderer

    def __owner_subset_cache_fence(self, pair: str, selected: frozenset[str]) -> Optional[tuple]:
        collisions = (self.__cached_unresolved_staging_collision_file_ids,
                      self.__cached_terminalizable_staging_collision_file_ids)
        snapshots = (self.__recent_live_transfer_snapshots, self.__retained_stopped_transfer_snapshots)
        if any(len(entries) > 64 for entries in (*collisions, *snapshots)):
            return None
        if any(key in selected or self.__file_id_path_pair_id(key) == pair
               for group in collisions for key in group):
            return None
        if any(snapshot.root_file_id in selected or self.__file_id_path_pair_id(snapshot.root_file_id) == pair
               for group in snapshots for snapshot in group.values()):
            return None
        inventory = self.__local_library_inventory_by_pair.get(pair)
        return (tuple(frozenset(group) for group in collisions), tuple(tuple(group.items()) for group in snapshots),
                inventory, self.__cached_model_local_scan_authority)

    def __owner_source_subset_fence(self, pair: str, selected: frozenset[str], covered: tuple[int, int]) -> Optional[tuple]:
        if len(self.__pending_invalidation_tokens) > 128:
            return None
        shape = self.owner_source_shape(pair, selected)
        cache = self.__owner_subset_cache_fence(pair, selected)
        if shape is None or cache is None:
            return None
        return (tuple(self.__pending_invalidation_tokens.items()), shape, cache, self.__cached_model,
                tuple(self.fallback_source_coverage(token) for token in covered))

    @staticmethod
    def __rendered_owner_source_projection(full: Model, selected: frozenset[str]) -> Optional[tuple]:
        try:
            roots = tuple(full.get_file(key) for key in selected)
        except ModelError:
            return None
        if frozenset(root.file_id for root in roots) != selected:
            return None
        work = [((), root) for root in roots]
        output = []
        while work:
            parent, node = work.pop()
            if len(output) + len(work) + node.child_count >= 64:
                return None
            path = parent + (node.name,)
            output.append((path, node.local_size, node.is_dir))
            work.extend((path, child) for child in node.iter_children())
        return tuple(sorted(output, key=lambda row: row[0]))

    def prepare_global_source_subset(
            self, completed_renderer: "ModelBuilder", full: Model, pair: str, selected: frozenset[str],
            covered: tuple[int, ...], retained: tuple[int, ...],
    ) -> Optional[_PreparedGlobalSourceSubset]:
        """Prepare a narrow selected delta from a full render with other obligations retained."""
        if (completed_renderer is self or completed_renderer.__cached_model is not full
                or self.__cached_model is not None or len(covered) not in (1, 2)
                or len(covered) == 2 and covered[0] >= covered[1]):
            return None
        fence = self.__owner_source_subset_fence(pair, selected, covered)
        if fence is None or fence[1] != completed_renderer.owner_source_shape(pair, selected):
            return None
        if any(proof is None or proof.path_pair_id != pair or proof.affected_file_ids != selected
               or proof.authority is None or proof.unscoped_reason for proof in fence[4]):
            return None
        origins = getattr(full, "_model_builder_candidate_local_source_origins", None)
        if not isinstance(origins, dict) or any(origins.get(key) != "final" for key in selected):
            return None
        source_path = ()
        expected_projection = []
        for depth, name, size, is_dir, *_ in fence[1][0]:
            source_path = source_path[:depth] + (name,)
            expected_projection.append((source_path, size, is_dir))
        if self.__rendered_owner_source_projection(full, selected) != tuple(sorted(expected_projection)):
            return None
        rendered_cache = completed_renderer.__owner_subset_cache_fence(pair, selected)
        if rendered_cache is None or rendered_cache[2] is None or rendered_cache[2] != fence[2][2]:
            return None
        upcoming = {token: event for token, event in fence[0] if token not in covered}
        if not upcoming or tuple(upcoming) != retained:
            return None
        # A local-only addition is effect-free only if both selected collision
        # and transfer cache slices are empty. Preserve unrelated cache values.
        collisions = tuple(set(group) for group in fence[2][0])
        return _PreparedGlobalSourceSubset(self, pair, selected, covered, fence[4], fence,
                                           upcoming, {reason for reason, _ in upcoming.values()}, collisions)

    def global_source_subset_current(self, prepared: _PreparedGlobalSourceSubset) -> bool:
        return (prepared.owner is self and prepared.fence == self.__owner_source_subset_fence(
            prepared.pair, prepared.selected_roots, prepared.covered,
        ))

    def install_prevalidated_global_source_subset(self, prepared: _PreparedGlobalSourceSubset) -> None:
        """Owner-only install after both preparations pass under the same locks."""
        self.__pending_invalidation_tokens = prepared.pending_after
        self.__invalidation_reasons = prepared.reasons_after
        (self.__cached_unresolved_staging_collision_file_ids,
         self.__cached_terminalizable_staging_collision_file_ids) = prepared.collision_cache_after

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
            self.__pending_invalidation_tokens.clear()
            self.__direct_progress_deferred_active_scan_root_file_ids.clear()
            self.__direct_progress_active_scan_blocked_root_file_ids.clear()
            self.__direct_progress_structural_blocked_root_file_ids.clear()
            self.__active_transfer_delta_selector_failure = None
            self.__active_transfer_delta_status_missing_match = None
            return
        if not self.__pending_invalidation_tokens or not applied_invalidation_tokens:
            return
        if not set(self.__pending_invalidation_tokens).issubset(applied_invalidation_tokens):
            return
        self.__cached_model = applied_model
        self.__invalidation_reasons.clear()
        self.__pending_invalidation_tokens.clear()
        self.__lftp_touched_root_file_ids.clear()
        self.__active_touched_root_file_ids.clear()
        self.__active_progress_equivalent_root_file_ids.clear()
        self.__direct_progress_deferred_active_scan_root_file_ids.clear()
        self.__direct_progress_active_scan_blocked_root_file_ids.clear()
        self.__direct_progress_structural_blocked_root_file_ids.clear()
        self.__lftp_regressed_root_file_ids.clear()
        self.__active_transfer_delta_selector_failure = None
        self.__active_transfer_delta_status_missing_match = None

    def authorize_active_transfer_delta(
            self, known_root_file_ids: Set[str] | Callable[[str], bool], root_file_ids: Set[str],
            partial_build: _ActiveTransferRootBuild, live_model: Optional[Model] = None,
    ) -> bool:
        """Validate a staged delta before it can mutate the live Model."""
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
        def replace_snapshot_roots(
                target: dict[str, _RecentLiveTransferSnapshot],
                staged: dict[str, _RecentLiveTransferSnapshot],
        ) -> None:
            relevant = lambda key, snapshot: key in root_file_ids or snapshot.root_file_id in root_file_ids
            for key, snapshot in list(target.items()):
                if relevant(key, snapshot):
                    target.pop(key, None)
            target.update({key: snapshot for key, snapshot in staged.items() if relevant(key, snapshot)})

        replace_snapshot_roots(
            self.__recent_live_transfer_snapshots,
            partial_build.recent_live_transfer_snapshots,
        )
        replace_snapshot_roots(
            self.__retained_stopped_transfer_snapshots,
            partial_build.retained_stopped_transfer_snapshots,
        )
        self.__cached_model = applied_model
        self.__invalidation_reasons.clear()
        self.__pending_invalidation_tokens.clear()
        self.__lftp_touched_root_file_ids.clear()
        self.__active_touched_root_file_ids.clear()
        self.__active_progress_equivalent_root_file_ids.clear()
        self.__direct_progress_deferred_active_scan_root_file_ids.clear()
        self.__direct_progress_active_scan_blocked_root_file_ids.difference_update(root_file_ids)
        self.__direct_progress_structural_blocked_root_file_ids.difference_update(root_file_ids)
        self.__lftp_regressed_root_file_ids.clear()
        self.__active_transfer_delta_selector_failure = None
        self.__active_transfer_delta_status_missing_match = None

    def __input_witness_context(self, diagnostic_target_root_ids: object = None) -> Optional[dict]:
        if not self.__is_stop_resume_trace_enabled("scan.authority", "info"):
            return None
        try:
            priority_roots = []
            if isinstance(diagnostic_target_root_ids, (tuple, list, set, frozenset)):
                for file_id in diagnostic_target_root_ids:
                    if isinstance(file_id, str) and file_id not in priority_roots:
                        priority_roots.append(file_id)
                        if len(priority_roots) == 8:
                            break
            explicit_priority_roots = bool(priority_roots)
            if not priority_roots:
                for file_id, node in self.__active_files.items():
                    if self.__nested_active_file_root_file_id(node) is None:
                        priority_roots.append(file_id)
                        if len(priority_roots) == 4:
                            break
            root_row_limit = 8 if explicit_priority_roots else 4
            return {"corr": "input-arbitration:" + opaque_trace_correlation(str(time.monotonic_ns())),
                    "priority_roots": tuple(priority_roots),
                    "root_row_limit": root_row_limit,
                    "selection_by_root": {},
                    "split_leaf_facts": {},
                    "root_rows_sampled": 0, "root_rows_omitted": 0,
                    "remote_leaf_rows_sampled": 0, "remote_leaf_rows_omitted": 0}
        except Exception:
            return None

    def __input_witness_root(self, context: dict, file_id: str,
                             remote: Optional[SystemFile],
                             selected: Optional[SystemFile]) -> Optional[dict]:
        try:
            tracer = getattr(self, "_ModelBuilder__numeric_progress_trace", None)
            if tracer is not None:
                tracer.select_numeric_subject(opaque_trace_correlation(file_id))
            local = self.__local_file(file_id)
            active = self.__active_files.get(file_id)
            selection = "absent" if selected is None else "local" if selected is local else \
                "active" if selected is active else "split" if local is not None and active is not None else "unknown"
            proof = self.__local_root_scan_proofs.get(file_id)
            generation = proof[1] if isinstance(proof, tuple) and len(proof) == 3 and \
                proof[2] is local and type(proof[1]) is int and proof[1] >= 0 else None
            proof_shape = isinstance(proof, tuple) and len(proof) == 3 and \
                isinstance(proof[0], str) and bool(proof[0]) and isinstance(proof[2], SystemFile)
            facts = {"root_id": opaque_trace_correlation(file_id), "input_scope": "root",
                     "selection": selection, "local_proof_generation": generation,
                     "local_proof_generation_known": generation is not None, "active_generation_known": False}
            facts.update({"numeric_root_file_id": file_id, "numeric_live_descendant_bytes": 0,
                          "numeric_nonlive_descendant_bytes": 0, "numeric_blocked_descendant_bytes": 0})
            builder_local = local
            facts["root_source"] = {
                "lo": opaque_trace_correlation(
                    "system-root-object|{}".format(id(builder_local))
                ) if isinstance(builder_local, SystemFile) else None,
                "ps": trace_session_digest(proof[0]) if proof_shape else None,
                "pb": (proof[2] is builder_local) if proof_shape else None,
            }
            selection_facts = context.get("selection_by_root", {}).get(file_id, {})
            facts["selection_reason"] = selection_facts.get(
                "selection_reason",
                "local_selected" if local is not None else "active_selected" if active is not None else "absent",
            )
            guard_names = (
                "sd", "cd", "sv", "lce", "sga", "rn",
            )
            selection_guards = selection_facts.get("selection_guards", {})
            facts["selection_guards"] = {
                name: selection_guards.get(name) for name in guard_names
            }
            source_inputs = {
                "lp": local is not None,
                "lb": local.size if local is not None else None,
                "ls": local.is_staging if local is not None else None,
                "ap": active is not None,
                "ab": active.size if active is not None else None,
                "as": active.is_staging if active is not None else None,
                "rp": remote is not None,
                "rb": remote.size if remote is not None else None,
                "rd": remote.is_dir if remote is not None else None,
            }
            facts["source_inputs"] = source_inputs
            return facts
        except Exception:
            return None

    def __record_input_root_source_witness(
            self, context: Optional[dict], file_id: str, facts: Optional[dict],
    ) -> None:
        if context is None or facts is None:
            return
        try:
            details = {
                "schema": "model_input_arbitration.v1",
                "phase": "root_source",
                "subject_kind": "root",
                "root_id": facts["root_id"],
                "subject_id": opaque_trace_correlation(file_id),
                "p": dict(facts["root_source"]),
            }
            raw_tick = self.__stop_resume_trace_cycle_context.get("local_scan_tick")
            if isinstance(raw_tick, dict) and type(raw_tick.get("p")) is bool and \
                    raw_tick.get("m") in ("legacy", "progressive") and \
                    type(raw_tick.get("na")) is bool:
                session_digest = raw_tick.get("s")
                if not isinstance(session_digest, str) or len(session_digest) != 12 or \
                        any(character not in "0123456789abcdef" for character in session_digest):
                    session_digest = None
                generation = raw_tick.get("g")
                if type(generation) is not int or generation < 0 or generation > 2 ** 63 - 1:
                    generation = None
                details["local_scan_tick"] = {
                    "p": raw_tick["p"],
                    "m": raw_tick["m"],
                    "s": session_digest,
                    "g": generation,
                    "pr": raw_tick.get("pr") if type(raw_tick.get("pr")) is bool else None,
                    "f": raw_tick.get("f") if type(raw_tick.get("f")) is bool else None,
                    "fa": raw_tick.get("fa") if type(raw_tick.get("fa")) is bool else None,
                    "fu": raw_tick.get("fu") if type(raw_tick.get("fu")) is bool else None,
                    "na": raw_tick["na"],
                }
            self.__stop_resume_trace_breadcrumb.record(
                "model_builder", "input_arbitration_witness", details,
                category="scan.authority", corr_id=context["corr"], flow_id=context["corr"],
                level="info", stage="model_builder_input_arbitration",
                event_type="diagnostic", trace_scope="flow",
            )
        except Exception:
            pass

    def __record_input_witness(self, context: Optional[dict], facts: Optional[dict] = None,
                               model_file: Optional[ModelFile] = None, *, leaf: bool = False,
                               leaf_facts: Optional[dict] = None) -> None:
        if context is None:
            return
        try:
            if model_file is None:
                details = {"schema": "model_input_arbitration.v1"}
                details.update({"phase": "summary", "subject_kind": "summary"})
                details.update({key: context[key] for key in ("root_rows_sampled", "root_rows_omitted",
                    "remote_leaf_rows_sampled", "remote_leaf_rows_omitted")})
            else:
                prefix = "remote_leaf" if leaf else "root"
                row_limit = 8 if leaf else context["root_row_limit"]
                if facts is None or context[prefix + "_rows_sampled"] >= row_limit:
                    context[prefix + "_rows_omitted"] += 1
                    return
                if not leaf:
                    self.__record_input_root_source_witness(context, model_file.file_id, facts)
                details = {"schema": "model_input_arbitration.v1"}
                context[prefix + "_rows_sampled"] += 1
                state = model_file.state.name.lower()
                tracer = getattr(self, "_ModelBuilder__numeric_progress_trace", None)
                if tracer is not None and facts is not None:
                    try:
                        transfer = self.__lftp_statuses.get(model_file.file_id)
                        raw_transfer = transfer.total_transfer_state if transfer is not None else None
                        cycle = self.__stop_resume_trace_cycle_context
                        parent = model_file.parent
                        tracer.record_numeric(facts["root_id"], "builder_leaf" if leaf else "builder", {
                            **cycle.get("input_provenance", {}),
                            "overlay_deferred": model_file.file_id in self.__direct_progress_deferred_active_scan_root_file_ids,
                            "builder_cache_present": self.__cached_model is not None,
                            "status_bytes": getattr(raw_transfer, "size_local", None),
                            "status_total": getattr(raw_transfer, "size_remote", None),
                            "selected_bytes": model_file.transferred_size,
                            "local_bytes": model_file.local_size, "remote_bytes": model_file.remote_size,
                            "ancestor_bytes": parent.transferred_size if parent is not None else None,
                            "poll_correlation": cycle.get("lftp_poll_correlation"),
                            "status_source": cycle.get("lftp_status_source"),
                            "status_fresh": cycle.get("lftp_status_fresh"),
                            "status_healthy": cycle.get("lftp_status_healthy"),
                            "live_credit": facts.get("numeric_live_credit"),
                            **{key: facts.get("numeric_" + key) for key in (
                                "live_root_bytes", "live_descendant_bytes", "nonlive_descendant_bytes",
                                "blocked_descendant_bytes",
                            )},
                        })
                    except Exception:
                        pass
                if leaf:
                    leaf_context_fields = ("root_id",) if leaf_facts is not None else (
                        "root_id", "input_scope", "selection", "local_proof_generation",
                        "local_proof_generation_known", "active_generation_known",
                    )
                    details.update({
                        key: facts[key] for key in leaf_context_fields if key in facts
                    })
                else:
                    details.update({key: value for key, value in facts.items()
                                    if key != "root_source" and not key.startswith("numeric_")})
                details.update({"phase": "remote_leaf_fill" if leaf else "root_fill",
                    "subject_kind": "remote_leaf" if leaf else "root",
                    "subject_id": opaque_trace_correlation(model_file.file_id),
                    "filled_local_present": model_file.local_present,
                    "filled_remote_present": model_file.remote_present,
                    "filled_local_size": model_file.local_size, "filled_remote_size": model_file.remote_size,
                })
                extended_root = not leaf and facts is not None and \
                    "source_inputs" in facts and "selection_guards" in facts
                extended_split_leaf = leaf and leaf_facts is not None
                if not (extended_root or extended_split_leaf):
                    details.update({
                        "filled_transferred_size": model_file.transferred_size,
                        "filled_state": state if state in (
                            "queued", "downloading", "default", "downloaded", "move_failed",
                        ) else "unknown",
                        "filled_remote_transferable": model_file.remote_has_transferable_content,
                    })
                if leaf and leaf_facts is not None:
                    details["split_candidate"] = leaf_facts
            self.__stop_resume_trace_breadcrumb.record("model_builder", "input_arbitration_witness", details,
                category="scan.authority", corr_id=context["corr"], flow_id=context["corr"],
                level="info", stage="model_builder_input_arbitration",
                event_type="diagnostic", trace_scope="flow")
        except Exception:
            pass

    def set_numeric_progress_trace(self, tracer: Optional[RootProgressTrace]) -> None:
        """Share diagnostic coalescing only; no model or transfer ownership."""
        self.__numeric_progress_trace = tracer

    def build_model(
            self, *, local_scan_session: object = None, local_scan_generation: object = None,
            reconciled_remote_path_pair_ids: object = None,
            local_scan_scope_tokens: Optional[Mapping[str, _LocalScanScope]] = None,
            diagnostic_target_root_ids: object = None,
            private_selected_root_id: Optional[str] = None,
            private_selected_callback: Optional[Callable[[
                Optional[SystemFile], Optional[SystemFile], Optional[SystemFile], str,
            ], None]] = None,
    ) -> Model:
        local_scan_authority = self.__normalize_current_local_scan_authority(
            local_scan_session, local_scan_generation, reconciled_remote_path_pair_ids,
            local_scan_scope_tokens,
        )
        if self.__cached_model is not None:
            if self.__cached_model_local_scan_authority == local_scan_authority:
                if isinstance(diagnostic_target_root_ids, (tuple, list, set, frozenset)) and \
                        diagnostic_target_root_ids:
                    context = self.__input_witness_context(diagnostic_target_root_ids)
                    if context is not None:
                        for file_id in context["priority_roots"]:
                            local = self.__local_file(file_id)
                            remote = self.__remote_file(file_id)
                            facts = self.__input_witness_root(context, file_id, remote, local)
                            self.__record_input_root_source_witness(context, file_id, facts)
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
        # These predicates are pure for the lifetime of this build.  Keep the
        # memo local so source trees and their derived facts never cross a
        # model generation or an active/authoritative partial builder.
        build_local_predicate_cache: dict[tuple[object, ...], bool] = {}
        live_transferred_file_ids: set[str] = set()
        # Model publication is a high-volume diagnostic. Snapshot its explicit
        # opt-in once so a disabled build does not enter per-node trace code.
        model_publication_trace_enabled = self.__is_model_publication_trace_enabled()
        input_witness = self.__input_witness_context(diagnostic_target_root_ids)
        private_selection = None
        if private_selected_root_id is not None and private_selected_callback is not None:
            private_selection = {"root_id": private_selected_root_id, "reason": "retained_or_transient"}
        effective_local_files = self.__build_effective_local_files(
            input_witness, local_scan_authority=local_scan_authority, private_selection=private_selection,
            retain_final_for_model=True,
        )
        for file_id, final_source in self.__transient_final_sources.items():
            effective_local_files.setdefault(file_id, final_source)
        self.__cached_unresolved_staging_collision_file_ids = {
            file_id
            for file_id, local_file in effective_local_files.items()
            if self.__has_staging_collision_descendant(local_file)
        }
        self.__cached_terminalizable_staging_collision_file_ids = set()
        for file_id in self.__cached_unresolved_staging_collision_file_ids:
            leaf_observer = None
            if input_witness is not None and file_id in input_witness.get("priority_roots", ()):
                def capture_cached_collision_leaf(
                        remote_leaf: SystemFile, local_leaf: SystemFile, collision_path: bool,
                ) -> None:
                    if not collision_path:
                        return
                    try:
                        split_leaf_facts = input_witness.setdefault("split_leaf_facts", {})
                        remote_key = id(remote_leaf)
                        # Preserve the original pre-merge source row if the
                        # active comparison already captured this remote leaf.
                        if isinstance(split_leaf_facts.get(remote_key), dict) or len(split_leaf_facts) >= 8:
                            return
                        facts = {}
                        remote_mtime_ns = remote_leaf.mtime_ns
                        local_mtime_ns = local_leaf.mtime_ns
                        facts.update({
                            "local_present": True,
                            "local_size": str(local_leaf.size)
                                if type(local_leaf.size) is int else None,
                            "local_mtime_ns": str(local_mtime_ns)
                                if type(local_mtime_ns) is int else None,
                            "local_mtime_known": type(local_mtime_ns) is int,
                            "remote_size": str(remote_leaf.size)
                                if type(remote_leaf.size) is int else None,
                            "remote_mtime_ns": str(remote_mtime_ns)
                                if type(remote_mtime_ns) is int else None,
                            "remote_mtime_known": type(remote_mtime_ns) is int,
                            "strict_verified": facts.get("strict_verified"),
                            "portable_queue_exclusion_match": facts.get("portable_queue_exclusion_match"),
                            "provenance": "cached_effective_input",
                            "local_object_ref": opaque_trace_correlation(
                                "system-root-object|{}".format(id(local_leaf))
                            ),
                            "local_is_staging": local_leaf.is_staging,
                            "local_has_staging_origin": local_leaf.has_staging_origin
                                if type(local_leaf.has_staging_origin) is bool else None,
                            "local_has_staging_collision": local_leaf.has_staging_collision,
                            "local_collision_scope": "leaf" if local_leaf.has_staging_collision else "ancestor",
                        })
                        split_leaf_facts[remote_key] = facts
                    except Exception:
                        pass
                leaf_observer = capture_cached_collision_leaf
            if self.__effective_local_tree_covers_remote_leaves_allowing_collision(
                    self.__remote_file(file_id), effective_local_files.get(file_id), leaf_observer):
                self.__cached_terminalizable_staging_collision_file_ids.add(file_id)
        remote_files = self.__remote_files()
        all_file_ids: set[str] = set(effective_local_files).union(remote_files)
        source_file_ids: set[str] = set(effective_local_files).union(remote_files)
        for status_file_id in self.__lftp_statuses.keys():
            status = self.__lftp_statuses[status_file_id]
            if status_file_id not in source_file_ids and \
                    self.__nested_lftp_status_root_file_id(status, remote_files) is None:
                all_file_ids.add(status_file_id)

        # A legacy name-only extraction marker cannot identify one of two
        # path-pair-scoped roots. Establish that ambiguity before root states
        # are rendered; the later visibility pass retains the suppression only
        # while the ambiguity still exists.
        source_name_counts: Dict[str, int] = {}
        for file_id in all_file_ids:
            source = effective_local_files.get(file_id) or remote_files.get(file_id)
            if source is None:
                status = self.__lftp_statuses.get(file_id)
                source_name = status.name if status is not None else file_id
            else:
                source_name = source.name
            source_name_counts[source_name] = source_name_counts.get(source_name, 0) + 1
        self.__suppressed_ambiguous_extracted_file_names = {
            file_name
            for file_name, count in source_name_counts.items()
            if count > 1 and file_name in self.__extracted_files
        }

        built_root_files: List[_BuiltRootFile] = []
        candidate_local_source_origins: dict[str, str] = {}
        candidate_regular_final_mtimes: dict[str, int] = {}
        for file_id in all_file_ids:
            remote = remote_files.get(file_id, None)
            local = effective_local_files.get(file_id, None)
            if not isinstance(local, SystemFile):
                candidate_local_source_origins[file_id] = "unknown"
            elif local.is_staging or local.has_staging_origin is True or \
                    file_id in self.__cached_unresolved_staging_collision_file_ids or \
                    self.__has_staging_ambiguity_descendant(
                        local, include_status_sidecar=False,
                    ):
                candidate_local_source_origins[file_id] = "staging"
            else:
                # ``has_staging_origin is None`` is normal for a scanned final
                # tree. Classify from the effective source tree instead of
                # treating an absent provenance hint as proof of staging.
                candidate_local_source_origins[file_id] = "final"
            input_facts = self.__input_witness_root(input_witness, file_id, remote, local) if input_witness is not None and \
                input_witness["root_rows_sampled"] < input_witness["root_row_limit"] and \
                (not input_witness["priority_roots"] or file_id in input_witness["priority_roots"]) else None
            status = self.__lftp_statuses.get(file_id, None)
            is_stopped = self.__is_stopped_file(file_id, remote, local)
            if remote is None and local is None and status is None:
                # this should never happen, but just in case
                raise ModelError("Zero sources have a file object")

            # A scoped lookup key is already encoded. The model scopes the raw name itself.
            name = remote.name if remote else local.name if local else status.name

            # sanity check between the sources
            if remote is not None:
                is_dir = remote.is_dir
            elif local is not None:
                is_dir = local.is_dir
            else:
                assert status is not None
                is_dir = status.type == LftpJobStatus.Type.MIRROR
            if (remote and is_dir != remote.is_dir) or \
               (local and is_dir != local.is_dir) or \
               (status and is_dir != (status.type == LftpJobStatus.Type.MIRROR)):
                raise ModelError("Mismatch in is_dir between sources")

            if private_selection is not None and private_selected_callback is not None and \
                    file_id == private_selected_root_id:
                try:
                    private_selected_callback(remote, local, self.__active_files.get(file_id),
                                              private_selection["reason"])
                except Exception:
                    pass
            model_file = ModelFile(name, is_dir)
            model_file.explicitly_stopped = is_stopped
            # Presentation proof requires each remote leaf; lifecycle state
            # retains its separate staging-root size fallback.
            mixed_root_trace_enabled = self.__is_mixed_root_trace_enabled()
            model_file.complete_local_coverage = self.__build_local_presentation_coverage(
                remote, local, build_local_predicate_cache
            )
            if (local is not None and local.is_dir and local.has_staging_origin is True and
                    file_id not in self.__cached_unresolved_staging_collision_file_ids and
                    model_file.complete_local_coverage is True and
                    not self.__has_staging_ambiguity_descendant(
                        local, candidate_final_provenance=True)):
                candidate_local_source_origins[file_id] = "final"
            if mixed_root_trace_enabled:
                self.__record_mixed_root_decision(
                    file_id,
                    "coverage",
                    model_file.complete_local_coverage,
                    remote,
                    local,
                    status,
                )
            path_pair_id = remote.path_pair_id if remote and remote.path_pair_id is not None else \
                local.path_pair_id if local else status.path_pair_id if status else None
            path_pair_name = remote.path_pair_name if remote and remote.path_pair_name is not None else \
                local.path_pair_name if local else status.path_pair_name if status else None
            self.__apply_path_pair_metadata(model_file, path_pair_id, path_pair_name)
            root_seen_file_ids: set[str] = set()
            (
                current_transfer_state,
                recent_transfer_state,
                retained_transfer_state,
                raw_current_transfer_state,
                arbitration_source,
            ) = self.__resolve_root_transfer_state(
                file_id,
                model_file,
                remote,
                local,
                status,
                is_stopped,
            )
            fill_transfer_state = current_transfer_state
            if fill_transfer_state is None:
                fill_transfer_state = recent_transfer_state
            if fill_transfer_state is None:
                fill_transfer_state = retained_transfer_state
            self.__fill_model_file(
                model_file,
                remote,
                local,
                fill_transfer_state,
                current_transfer_state is not None,
                status.file_id if status is not None else None,
                live_transferred_file_ids,
                self.__transfer_state(status.total_transfer_state) if status is not None and
                status.state == LftpJobStatus.State.RUNNING else None,
                status.id if status is not None else None,
                status.type.value if status is not None else None,
                file_id=file_id,
                build_local_predicate_cache=build_local_predicate_cache,
                numeric_credit_facts=input_facts,
            )
            try:
                if input_facts is not None:
                    input_facts["numeric_live_root_bytes"] = model_file.transferred_size \
                        if file_id in live_transferred_file_ids else None
                    input_facts["numeric_live_credit"] = file_id in live_transferred_file_ids
            except Exception:
                pass
            inherited_remote_queued_child_count = self.__build_children(
                model_file,
                remote,
                local,
                status,
                root_seen_file_ids,
                live_transferred_file_ids,
                build_local_predicate_cache,
                root_file_id=file_id,
                input_witness=input_witness,
                input_facts=input_facts,
            )
            self.__estimate_eta(model_file)
            incomplete_children, arbitration_source = self.__check_root_downloaded(
                file_id,
                model_file,
                remote,
                local,
                status,
                is_stopped,
                retained_transfer_state,
                arbitration_source,
            )
            awaiting_child_placement = (
                model_file.state == ModelFile.State.DEFAULT and model_file.complete_local_coverage
                and candidate_local_source_origins[file_id] == "staging" and remote is not None and remote.is_dir
                and model_file.remote_has_transferable_content
                and status is None and not is_stopped and file_id not in self.__current_child_directories
                and file_id not in self.__move_failed_files and file_id not in self.__final_move_succeeded_files
                and self.__has_independently_placeable_staging(file_id, remote, local_scan_authority)
            )
            if awaiting_child_placement:
                # All remote bytes are present; staged leaves still await placement.
                model_file.transferred_size = remote.size
                model_file.download_progress = 100
            self.__apply_local_only_union_progress(
                model_file, remote, self.__local_file(file_id),
            )
            self.__determine_state(model_file, local, incomplete_children)
            if (
                model_file.state == ModelFile.State.DOWNLOADED
                and model_file.complete_local_coverage
                and candidate_local_source_origins[file_id] == "final"
                and remote is not None
                and local is not None
                and type(local.mtime_ns) is int
                and self.__leaf_matches_remote_queue_exclusion_identity(remote, local)
            ):
                candidate_regular_final_mtimes[file_id] = local.mtime_ns
            if awaiting_child_placement and model_file.state == ModelFile.State.DEFAULT:
                model_file.final_move_pending = True
            else:
                self.__verified_staged_placement_views.pop(file_id, None)
            if (arbitration_source == "staging_completion_without_live_status" and
                    candidate_local_source_origins[file_id] == "staging" and
                    model_file.state == ModelFile.State.DOWNLOADED and
                    model_file.complete_local_coverage and not model_file.final_move_succeeded):
                # The internal Downloaded candidate still drives the normal
                # placement route. Its visible phase follows the staging custody.
                model_file.final_move_pending = True
            self.__apply_current_child_presentation(model_file)
            self.__record_input_witness(input_witness, input_facts, model_file)
            # Trace failed presentation/lifecycle decisions and explicit Stop
            # boundaries; successful, unstopped roots without a marker remain
            # quiet.
            trace_enabled = self.__is_stop_resume_trace_enabled("queue.exclusion", "info")
            if trace_enabled:
                effective_tree_proof = self.__effective_local_tree_proves_completion(remote, local)
                has_root_lifecycle_marker = (
                    file_id in (self.__downloaded_files or set()) or
                    file_id in self.__final_move_succeeded_files or
                    file_id in self.__extracted_files or
                    file_id in self.__move_failed_files
                )
                if (
                    not model_file.complete_local_coverage or
                    not effective_tree_proof or
                    is_stopped or
                    model_file.state == ModelFile.State.MOVE_FAILED or
                    has_root_lifecycle_marker
                ):
                    self.__record_root_default_decision(
                        file_id,
                        remote,
                        local,
                        status,
                        is_stopped,
                        model_file.complete_local_coverage,
                        effective_tree_proof,
                        status is not None or current_transfer_state is not None or
                        recent_transfer_state is not None or retained_transfer_state is not None,
                        self.__state_category(model_file),
                    )
            model_file.is_stoppable = self.__is_stoppable_model_file(
                model_file,
                local,
                current_transfer_state,
                status,
            )

            # Empty remote directory trees are metadata only. Keep a local
            # counterpart visible as Local Only, but do not create a row for a
            # remote-only tree with no transferable descendants.
            if (
                status is None
                and local is None
                and not model_file.remote_has_transferable_content
            ):
                if model_publication_trace_enabled:
                    self.__record_remote_publication_breadcrumb(
                        file_id, model_file, "suppressed", "remote_empty_tree",
                    )
                continue

            if (
                remote is None and status is None and not is_stopped
                and model_file.state == ModelFile.State.DEFAULT and not model_file.is_stoppable
                and file_id not in self.__active_file_ids
                and file_id not in self.__current_child_directories
                and local is not None and local.path_pair_id not in self.__unknown_local_path_pair_ids
                and local is self.__local_file(file_id)
                and self.__is_empty_staging_retirement_claim(local)
            ):
                continue

            if self.__is_stop_resume_trace_enabled():
                self.__trace_target_arbitration(
                    model_file,
                    status.file_id if status is not None else model_file.file_id,
                    is_stopped,
                    remote is not None,
                    local is not None,
                    local,
                    model_file.file_id in self.__active_file_ids,
                    ModelBuilder.__summarize_local_freshness(local),
                    status,
                    raw_current_transfer_state,
                    arbitration_source,
                    inherited_remote_queued_child_count,
                )
            if self.__is_target_archive_trace_enabled():
                try:
                    self.__trace_target_archive_arbitration(
                        model_file,
                        status.file_id if status is not None else model_file.file_id,
                        is_stopped,
                        remote is not None,
                        local is not None,
                        local,
                        model_file.file_id in self.__active_file_ids,
                        ModelBuilder.__summarize_local_freshness(local),
                        status,
                        raw_current_transfer_state,
                        arbitration_source
                    )
                except Exception:
                    # Optional target diagnostics cannot interrupt model publication.
                    pass

            built_root_files.append(_BuiltRootFile(
                model_file=model_file,
                normalized_local_root_path=self.__resolve_normalized_local_root_path(
                    local,
                    path_pair_id,
                ),
                is_local_only=local is not None
                and not model_file.remote_has_transferable_content
                and status is None,
                seen_file_ids=root_seen_file_ids,
            ))

        seen_names_by_path: Dict[str, Set[str]] = {}
        for built_root_file in built_root_files:
            normalized_local_root_path = built_root_file.normalized_local_root_path
            if normalized_local_root_path is None or built_root_file.is_local_only:
                continue
            if normalized_local_root_path not in seen_names_by_path:
                seen_names_by_path[normalized_local_root_path] = set()
            seen_names_by_path[normalized_local_root_path].add(built_root_file.model_file.name)

        local_only_root_winners: Dict[Tuple[str, str], _BuiltRootFile] = {}
        for built_root_file in built_root_files:
            normalized_local_root_path = built_root_file.normalized_local_root_path
            if normalized_local_root_path is None or not built_root_file.is_local_only:
                continue
            dedupe_key = (normalized_local_root_path, built_root_file.model_file.name)
            candidate_priority = (
                built_root_file.model_file.state.value,
                built_root_file.model_file.file_id,
            )
            current_winner = local_only_root_winners.get(dedupe_key)
            current_priority = (
                current_winner.model_file.state.value,
                current_winner.model_file.file_id,
            ) if current_winner is not None else None
            if current_priority is None or candidate_priority > current_priority:
                local_only_root_winners[dedupe_key] = built_root_file

        visible_root_files: List[_BuiltRootFile] = []
        for built_root_file in built_root_files:
            normalized_local_root_path = built_root_file.normalized_local_root_path
            if normalized_local_root_path is not None and normalized_local_root_path not in seen_names_by_path:
                seen_names_by_path[normalized_local_root_path] = set()
            if built_root_file.is_local_only and normalized_local_root_path is not None:
                if built_root_file.model_file.name in seen_names_by_path[normalized_local_root_path]:
                    continue
                dedupe_key = (normalized_local_root_path, built_root_file.model_file.name)
                if local_only_root_winners.get(dedupe_key) is not built_root_file:
                    continue
            visible_root_files.append(built_root_file)
            if normalized_local_root_path is not None:
                seen_names_by_path[normalized_local_root_path].add(built_root_file.model_file.name)

        if self.__is_model_presentation_trace_enabled():
            for built_root_file in visible_root_files:
                self.__record_model_presentation_anomaly(built_root_file.model_file)

        seen_file_ids: set[str] = set()
        for built_root_file in visible_root_files:
            seen_file_ids.add(built_root_file.model_file.file_id)
            seen_file_ids.update(built_root_file.seen_file_ids)
            model.add_file(built_root_file.model_file)
            if model_publication_trace_enabled:
                self.__record_published_model_tree(built_root_file.model_file)

        self.__sweep_recent_live_transfer_snapshots(seen_file_ids)
        model.set_tree_file_count(len(seen_file_ids))
        # Keep this source fact only on the temporary candidate consumed by
        # ModelUpdater. ModelFile/API and persisted records remain unchanged.
        model._model_builder_candidate_local_source_origins = candidate_local_source_origins
        model._model_builder_candidate_regular_final_mtimes = candidate_regular_final_mtimes
        self.__cached_model = model
        self.__cached_model_local_scan_authority = local_scan_authority
        self.__invalidation_reasons.clear()
        self.__pending_invalidation_tokens.clear()
        self.__lftp_touched_root_file_ids.clear()
        self.__active_touched_root_file_ids.clear()
        self.__direct_progress_deferred_active_scan_root_file_ids.clear()
        self.__direct_progress_active_scan_blocked_root_file_ids.clear()
        self.__direct_progress_structural_blocked_root_file_ids.clear()
        self.__lftp_regressed_root_file_ids.clear()
        self.__active_transfer_delta_selector_failure = None
        self.__active_transfer_delta_status_missing_match = None
        self.__record_input_witness(input_witness)
        return model

    def __resolve_root_transfer_state(
        self,
        file_id: str,
        model_file: ModelFile,
        remote: Optional[SystemFile],
        local: Optional[SystemFile],
        status: Optional[LftpJobStatus],
        is_stopped: bool,
    ) -> Tuple[
        Optional[_TransferState],
        Optional[_TransferState],
        Optional[_TransferState],
        Optional[_TransferState],
        str
    ]:
        # set the file state
        # for now we only set to Queued or Downloading
        # later after all children are built, we can set to Downloaded after performing a check
        recent_transfer_state = None
        retained_transfer_state = None
        arbitration_source = "scan_only"
        source_current_transfer_state = self.__transfer_state(status.total_transfer_state) if status and \
            status.state == LftpJobStatus.State.RUNNING else None
        raw_current_transfer_state = source_current_transfer_state
        if source_current_transfer_state is not None:
            if status is not None:
                _, previous_snapshot = self.__resolve_transfer_checkpoint_snapshot(
                    file_id, status.file_id, status.id, status.type,
                    source_current_transfer_state.size_local,
                )
            else:
                _, previous_snapshot = self.__resolve_recent_live_transfer_snapshot(
                    file_id, None,
                )
            raw_current_transfer_state = self.__combine_split_root_transfer_state(
                source_current_transfer_state,
                remote,
                local,
                previous_snapshot,
                status.id if status is not None else None,
                status.type if status is not None else None,
                self.__fresh_checkpoint_bytes(file_id, remote, local),
                self.__running_mirror_final_bytes(file_id, remote, status),
                self.__startup_mirror_stage_bytes(file_id, remote, status),
            )
            raw_current_transfer_state = self.__apply_persisted_display_progress_floor(
                file_id, raw_current_transfer_state, source_current_transfer_state,
                remote, local, status,
            )
        current_transfer_state = raw_current_transfer_state if not is_stopped else None
        counterless_current_transfer_state = None
        if current_transfer_state is not None and \
                current_transfer_state.size_local is None and \
                current_transfer_state.percent_local is None:
            # A status row with only target/lifecycle data is not a usable
            # counter publication. Keep its speed/ETA available as a
            # best-effort status detail, but let the same-job recent snapshot
            # own the displayed bytes/progress during the handoff below.
            counterless_current_transfer_state = current_transfer_state
            current_transfer_state = None
        if is_stopped and raw_current_transfer_state is not None:
            retained_transfer_state = self.__build_retained_transfer_state(
                raw_current_transfer_state.size_local,
                remote.size if remote else None,
                raw_current_transfer_state.percent_local
            )
            self.__store_recent_live_transfer_snapshot(
                model_file.file_id,
                status.file_id if status is not None else model_file.file_id,
                raw_current_transfer_state,
                source_current_transfer_state,
                status.id if status is not None else None,
                status.type.value if status is not None else None,
                merge_matching_subset_floor=False,
            )
            self.__store_retained_stopped_transfer_snapshot(
                model_file.file_id,
                status.file_id if status is not None else model_file.file_id,
                raw_current_transfer_state,
                source_current_transfer_state,
                status.id if status is not None else None,
                status.type.value if status is not None else None,
            )
            arbitration_source = "retained_stopped_snapshot_from_live_status"
        elif current_transfer_state is not None:
            current_transfer_state = self.__coalesce_retained_stopped_transfer_state(
                file_id,
                status.file_id if status is not None else model_file.file_id,
                remote,
                local,
                current_transfer_state,
                source_current_transfer_state,
                status.id if status is not None else None,
                status.type if status is not None else None,
            )
            arbitration_source = "live_status"
            if current_transfer_state != raw_current_transfer_state:
                arbitration_source = "live_status_coalesced_with_retained_floor"
        elif status is not None:
            retained_transfer_state = self.__get_retained_stopped_transfer_state_without_live_progress(
                file_id,
                status.file_id,
                remote,
                local,
                preserve_when_local_growth_only=is_stopped,
                lftp_job_id=status.id,
                lftp_job_type=status.type.value,
            )
            arbitration_source = "retained_stopped_snapshot_without_live_progress" \
                if retained_transfer_state is not None else \
                "suppressed_stopped_live_status" if is_stopped else "live_status_without_transfer_state"
        if current_transfer_state is None and status is not None and \
                status.state == LftpJobStatus.State.RUNNING and not is_stopped:
            # A target-bearing RUNNING status can briefly publish no usable
            # root counters while its completion/scan handoff is in flight.
            # Reuse the Builder-owned snapshot only for the same LFTP job;
            # replacement identities must fail closed rather than inherit an
            # older lifecycle's progress.
            recent_transfer_state = self.__get_recent_live_transfer_state(
                file_id,
                remote,
                local,
                matching_lftp_job_id=status.id,
                matching_lftp_job_type=status.type,
            )
            if recent_transfer_state is not None:
                _, recent_snapshot = self.__resolve_recent_live_transfer_snapshot(
                    file_id, status.file_id,
                )
                if recent_snapshot is not None and type(recent_snapshot.lftp_job_id) is int and \
                        recent_snapshot.lftp_job_id > status.id:
                    # Keep a newer direct projection authoritative while an
                    # older counterless row is reconciled with another root.
                    # Treat its retained state as current for stoppability so
                    # the protected overlay can survive that reconciliation.
                    current_transfer_state = recent_transfer_state
                arbitration_source = "recent_live_snapshot_with_live_status"
            elif counterless_current_transfer_state is not None:
                current_transfer_state = counterless_current_transfer_state
                arbitration_source = "live_status_without_transfer_counters"
        if current_transfer_state is None and status is None and not is_stopped:
            recent_transfer_state = self.__get_recent_live_transfer_state(file_id, remote, local)
            if recent_transfer_state is not None:
                arbitration_source = "recent_live_snapshot"
        if retained_transfer_state is None and status is None and is_stopped:
            retained_transfer_state = self.__get_retained_stopped_transfer_state_without_live_progress(
                file_id,
                model_file.file_id,
                remote,
                local,
                preserve_when_local_growth_only=True
            )
            if retained_transfer_state is not None:
                arbitration_source = "retained_stopped_snapshot"
        if retained_transfer_state is None and status is None and is_stopped:
            retained_transfer_state = self.__get_retained_recent_transfer_state(file_id, remote, local, remote, local)
            if retained_transfer_state is not None:
                self.__promote_recent_live_transfer_snapshot_to_stopped_floor(
                    file_id,
                    model_file.file_id
                )
                arbitration_source = "retained_recent_live_snapshot"
        if retained_transfer_state is None and status is None and is_stopped:
            retained_transfer_state = self.__get_stopped_staging_transfer_state_without_live_progress(
                remote, local
            )
            if retained_transfer_state is not None:
                arbitration_source = "derived_stopped_staging_scan"
        if status and not is_stopped:
            model_file.state = ModelFile.State.QUEUED if status.state == LftpJobStatus.State.QUEUED \
                               else ModelFile.State.DOWNLOADING
            if status.state == LftpJobStatus.State.QUEUED:
                self.__evict_recent_live_transfer_snapshots(status.file_id)
                stage_bytes = self.__startup_mirror_stage_bytes(file_id, remote, status)
                if stage_bytes:
                    retained_transfer_state = self.__transfer_with_root_bytes(
                        _TransferState(None, None, None, None, None), remote, stage_bytes,
                    )
                if arbitration_source == "scan_only":
                    arbitration_source = "live_status_queued"
        elif recent_transfer_state:
            model_file.state = ModelFile.State.DOWNLOADING
        return (
            current_transfer_state,
            recent_transfer_state,
            retained_transfer_state,
            raw_current_transfer_state,
            arbitration_source,
        )

    def __build_children(
        self,
        root_model_file: ModelFile,
        remote: Optional[SystemFile],
        local: Optional[SystemFile],
        status: Optional[LftpJobStatus],
        seen_file_ids: Set[str],
        live_transferred_file_ids: Set[str],
        build_local_predicate_cache: Optional[dict[tuple[object, ...], bool]] = None,
        root_file_id: Optional[str] = None,
        input_witness: Optional[dict] = None,
        input_facts: Optional[dict] = None,
    ) -> Optional[int]:
        # Traverse SystemFile children tree in BFS order
        # Store (remote, local, status, model_file) tuple in traversal frontier where remote and local
        # correspond to the same node in both remote and local SystemFile trees, status corresponds
        # to the LFTP status for the entire tree, and model_file corresponds to the generated ModelFile
        # for the pair
        # Note: in this case the frontier contains nodes that have already been process, it is
        #       merely used for traversing children
        frontier: deque[tuple[
            Optional[SystemFile], Optional[SystemFile], Optional[LftpJobStatus],
            ModelFile, Optional[SystemFile], Optional[SystemFile], bool,
            str, str, tuple[str, ...]
        ]] = deque()
        trace_arbitration = self.__is_stop_resume_trace_enabled()
        inherited_remote_queued_child_count = 0
        downloaded_files = self.__downloaded_files
        if remote or local:
            _root_full_path = root_model_file.full_path
            _root_file_id = root_file_id if root_file_id is not None else root_model_file.file_id
            frontier.append((
                remote, local, status, root_model_file, remote, local,
                bool(getattr(local, "has_staging_collision", False)),
                _root_full_path, _root_file_id, (),
            ))
        while frontier:
            (
                _remote, _local, _status, _model_file, _root_remote, _root_local,
                _ancestor_has_staging_collision, _model_full_path, _model_file_id,
                _ancestor_file_ids,
            ) = frontier.popleft()
            _remote_children: dict[str, SystemFile] = {sf.name: sf for sf in _remote.iter_children()} if _remote else {}
            _local_children: dict[str, SystemFile] = {sf.name: sf for sf in _local.iter_children()} if _local else {}
            _all_children_names: set[str] = set(_remote_children).union(_local_children)
            for _child_name in _all_children_names:
                _remote_child = _remote_children.get(_child_name, None)
                _local_child = _local_children.get(_child_name, None)
                if _remote_child is not None:
                    _is_dir = _remote_child.is_dir
                else:
                    assert _local_child is not None
                    _is_dir = _local_child.is_dir
                # sanity check is_dir
                if (_remote_child and _is_dir != _remote_child.is_dir) or \
                   (_local_child and _is_dir != _local_child.is_dir):
                    raise ModelError("Mismatch in is_dir between child sources")
                _child_model_file = ModelFile(_child_name, _is_dir)
                _child_full_path = os.path.join(_model_full_path, _child_name)
                _child_file_id = ModelFile.build_file_id(
                    _child_full_path, _model_file.path_pair_id,
                )
                self.__apply_path_pair_metadata(
                    _child_model_file,
                    _model_file.path_pair_id,
                    _model_file.path_pair_name
                )

                # add it to the parent right away so we can access the full path
                _model_file.add_child(_child_model_file)
                # ActiveScanner can report one recovery PGET leaf as a
                # canonical root-relative SystemFile. Once this traversal has
                # established the exact remote child identity, use that
                # staging source here instead of publishing it as another
                # root. Existing scanned local children remain authoritative.
                if _local_child is None:
                    _local_child = self.__active_files.get(_child_file_id)
                seen_file_ids.add(_child_file_id)
                _child_is_stopped = _child_file_id in self.__stopped_files
                _child_model_file.explicitly_stopped = _child_is_stopped
                _child_model_file.complete_local_coverage = not _ancestor_has_staging_collision and (
                    self.__build_local_presentation_coverage(
                        _remote_child, _local_child, build_local_predicate_cache
                    ) if build_local_predicate_cache is not None else
                    ModelBuilder.__directory_leaves_cover_remote_for_presentation(
                        _remote_child, _local_child
                    )
                )

                # Set the state, first matching criteria below decides state
                #   child is a directory: Default
                #   child is active: Downloading
                #   child local_size >= remote_size: Downloaded
                #   remote child exists and root is Queued or Downloading: Queued
                #   Default
                # Result:
                #   subdirectories are always Default
                #   downloading files are Downloading
                #   finished files are Downloaded
                #   Queued and Downloading root's unfinished files are Queued
                #   Local-only files are Default
                _child_current_transfer_state: Optional[_TransferState] = None
                _child_recent_transfer_state: Optional[_TransferState] = None
                _child_arbitration_source = "scan_only"
                _child_status = self.__lftp_statuses.get(_child_file_id)
                _child_live_status: Optional[LftpJobStatus] = None
                if _child_status is not None and _child_status.state == LftpJobStatus.State.RUNNING and \
                        _child_status.type in (LftpJobStatus.Type.PGET, LftpJobStatus.Type.GET) and \
                        not self.__is_stopped_file(_child_status.file_id, _root_remote, _root_local, _child_status) and \
                        not _child_is_stopped:
                    _child_live_status = _child_status
                    _child_current_transfer_state = self.__transfer_state(_child_status.total_transfer_state)
                    _child_arbitration_source = "canonical_child_status"
                elif _child_status is not None and _child_status.state == LftpJobStatus.State.QUEUED and \
                        _child_status.type in (LftpJobStatus.Type.PGET, LftpJobStatus.Type.GET) and _status is None and \
                        not self.__is_stopped_file(_child_status.file_id, _root_remote, _root_local, _child_status) and \
                        not _child_is_stopped:
                    _child_live_status = _child_status
                    _child_arbitration_source = "canonical_child_queued_status"
                elif _status and _status.state == LftpJobStatus.State.RUNNING and \
                        not self.__is_stopped_file(_status.file_id, _root_remote, _root_local, _status) and \
                        not _child_is_stopped:
                    # Transfer states are in root-relative paths.
                    _child_status_path = "/".join(_child_full_path.split(os.sep)[1:])
                    for active_name, active_state in _status.get_active_file_transfer_states():
                        if active_name == _child_status_path:
                            _child_current_transfer_state = self.__transfer_state(active_state)
                            break
                    if _child_current_transfer_state is not None:
                        _child_live_status = _status
                        _child_arbitration_source = "live_status"
                if _child_current_transfer_state is None and _status is None and _child_status is None:
                    _child_recent_transfer_state = self.__get_recent_live_transfer_state(
                        _child_file_id,
                        _remote_child,
                        _local_child,
                        _root_remote,
                        _root_local
                    )
                    if _child_recent_transfer_state is not None:
                        _child_arbitration_source = "recent_live_snapshot"
                if _is_dir:
                    _child_model_file.state = ModelFile.State.DEFAULT
                elif _child_current_transfer_state:
                    _child_model_file.state = ModelFile.State.DOWNLOADING
                elif _child_recent_transfer_state:
                    _child_model_file.state = ModelFile.State.DOWNLOADING
                elif _child_status is not None and _child_live_status is _child_status and \
                        _child_status.state == LftpJobStatus.State.QUEUED and _status is None:
                    _child_model_file.state = ModelFile.State.QUEUED
                elif _remote_child and _local_child is not None and \
                        self.__is_authoritative_local_file(_local_child) and \
                        _local_child.size >= _remote_child.size:
                    _child_model_file.state = ModelFile.State.DOWNLOADED
                elif _remote_child and not _child_is_stopped and \
                        root_model_file.state in (ModelFile.State.QUEUED, ModelFile.State.DOWNLOADING):
                    _child_model_file.state = ModelFile.State.QUEUED
                    _child_arbitration_source = "queued_by_root_state"
                else:
                    _child_model_file.state = ModelFile.State.DEFAULT
                    if _child_is_stopped and _status is not None:
                        _child_arbitration_source = "suppressed_stopped_live_status"

                _child_raw_transfer_state = _child_current_transfer_state
                if _child_current_transfer_state is not None and \
                        not _ancestor_has_staging_collision and not _is_dir:
                    _child_current_transfer_state = self.__combine_split_root_transfer_state(
                        _child_current_transfer_state, _remote_child, _local_child,
                        self.__recent_live_transfer_snapshots.get(_child_file_id) or
                        self.__retained_stopped_transfer_snapshots.get(_child_file_id),
                        _child_live_status.id if _child_live_status is not None else None,
                        _child_live_status.type if _child_live_status is not None else None,
                        self.__fresh_checkpoint_bytes(_child_file_id, _remote_child, _local_child),
                    )
                # fill the rest
                self.__fill_model_file(
                    _child_model_file,
                    _remote_child,
                    _local_child,
                    _child_current_transfer_state if _child_current_transfer_state is not None
                    else _child_recent_transfer_state,
                    _child_current_transfer_state is not None,
                    _child_live_status.file_id if _child_live_status is not None else None,
                    live_transferred_file_ids,
                    raw_transfer_state=_child_raw_transfer_state,
                    lftp_job_id=_child_live_status.id if _child_live_status is not None else None,
                    lftp_job_type=_child_live_status.type.value if _child_live_status is not None else None,
                    file_id=_child_file_id,
                    ancestor_file_ids=(_model_file_id,) + _ancestor_file_ids,
                    build_local_predicate_cache=build_local_predicate_cache,
                    numeric_credit_facts=input_facts,
                )
                # A successful child finalization persists an exact child
                # identity before its staging entry is retired.  The raw
                # child view can subsequently contain only the active
                # sibling tree, so preserve that completed leaf's lifecycle
                # presentation without promoting its parent directory.
                _child_model_file.final_move_succeeded = (
                    _child_file_id in self.__final_move_succeeded_files
                )
                if not _child_model_file.is_dir and \
                        _child_model_file.state == ModelFile.State.DEFAULT and \
                        _child_file_id in (self.__downloaded_files or set()) and \
                        (_child_model_file.final_move_succeeded or
                         (self.__local_file_proves_download_completion(
                              _local_child, _remote_child,
                          ) if _remote_child is not None else
                          self.__is_authoritative_local_file(_local_child))):
                    _child_model_file.state = ModelFile.State.DOWNLOADED
                _child_model_file.is_stoppable = self.__is_stoppable_model_file(
                    _child_model_file,
                    _local_child,
                    _child_current_transfer_state,
                    _child_live_status,
                )
                if input_witness is not None and _remote_child is not None and not _remote_child.is_dir:
                    split_leaf_facts = input_witness.get("split_leaf_facts", {}).pop(
                        id(_remote_child), None,
                    )
                    self.__record_input_witness(
                        input_witness, input_facts, _child_model_file,
                        leaf=True, leaf_facts=split_leaf_facts,
                    )
                if trace_arbitration:
                    # The root row covers leaves that only inherited its
                    # queue state. Keep individual evidence for any child
                    # selected or observed independently of that state.
                    inherits_queue_only = (
                        _child_arbitration_source == "queued_by_root_state"
                        and _local_child is None
                        and _child_status is None
                        and _child_file_id != self.__target_archive_trace_file_id
                        and _child_file_id not in self.__active_file_ids
                        and _child_file_id not in self.__ambiguous_lftp_status_file_ids
                        and _child_file_id not in self.__recent_live_transfer_snapshots
                        and _child_file_id not in self.__retained_stopped_transfer_snapshots
                        and _child_file_id not in self.__current_child_ownership
                        and not _child_model_file.final_move_succeeded
                        and (downloaded_files is None or _child_file_id not in downloaded_files)
                        and _child_file_id not in self.__move_failed_files
                        and (_child_file_id, "arbitration") not in self.__stop_resume_trace_last_signatures
                    )
                    if inherits_queue_only:
                        inherited_remote_queued_child_count += 1
                    else:
                        self.__trace_target_arbitration(
                            _child_model_file,
                            _root_file_id,
                            _child_is_stopped,
                            _remote_child is not None,
                            _local_child is not None,
                            _local_child,
                            _child_file_id in self.__active_file_ids,
                            ModelBuilder.__summarize_local_freshness(_local_child),
                            _child_live_status,
                            _child_current_transfer_state,
                            _child_arbitration_source,
                        )
                # add child to frontier
                frontier.append((
                    _remote_child, _local_child, _status, _child_model_file, _root_remote, _root_local,
                    _ancestor_has_staging_collision or
                    bool(getattr(_local_child, "has_staging_collision", False)),
                    _child_full_path, _child_file_id, (_model_file_id,) + _ancestor_file_ids,
                ))
        if trace_arbitration and root_model_file.is_dir:
            return min(inherited_remote_queued_child_count, 2**31 - 1)
        return None

    def __fill_model_file(
        self,
        model_file: ModelFile,
        remote: Optional[SystemFile],
        local: Optional[SystemFile],
        transfer_state: Optional[_TransferState],
        store_recent_snapshot: bool,
        recent_snapshot_root_file_id: Optional[str],
        live_transferred_file_ids: Set[str],
        raw_transfer_state: Optional[_TransferState] = None,
        lftp_job_id: Optional[int] = None,
        lftp_job_type: Optional[str] = None,
        file_id: Optional[str] = None,
        ancestor_file_ids: Optional[Tuple[str, ...]] = None,
        build_local_predicate_cache: Optional[dict[tuple[object, ...], bool]] = None,
        numeric_credit_facts: Optional[dict] = None,
    ) -> None:
        effective_file_id = file_id if file_id is not None else model_file.file_id
        # set local and remote sizes
        model_file.remote_present = remote is not None
        model_file.local_present = local is not None
        model_file.remote_has_transferable_content = (
            self.__build_local_remote_transferable_content(
                remote, build_local_predicate_cache
            ) if build_local_predicate_cache is not None else
            ModelBuilder.__has_remote_transferable_content(remote)
        )
        if remote:
            model_file.remote_size = remote.size
        if local:
            model_file.local_size = local.size
        model_file.resume_checkpoint_present = bool(
            local is not None and getattr(local, "status_sidecar_ready", False)
        )

        # LFTP counters are normalized to whole-root progress before this
        # point because resumed jobs can report only their remaining subset.

        # set the downloading speed and eta
        if transfer_state:
            if store_recent_snapshot:
                self.__store_recent_live_transfer_snapshot(
                    effective_file_id,
                    recent_snapshot_root_file_id if recent_snapshot_root_file_id is not None else effective_file_id,
                    transfer_state,
                    raw_transfer_state,
                    lftp_job_id,
                    lftp_job_type,
                    resolve_root_alias=not ancestor_file_ids,
                )
            download_progress = ModelBuilder.__normalize_download_progress(transfer_state.percent_local)
            if download_progress is not None:
                model_file.download_progress = download_progress
            if transfer_state.size_local is not None:
                model_file.transferred_size = transfer_state.size_local
                live_transferred_file_ids.add(effective_file_id)
            model_file.downloading_speed = transfer_state.speed
            model_file.eta = transfer_state.eta

        # A parsed PGET sidecar is resumability metadata, not an owned live
        # progress report. Once its RUNNING status has retired, presenting its
        # physical bytes as retained DEFAULT progress makes the web state look
        # like Stop even though no Stop occurred. Keep explicit Stop behavior,
        # and already-arbitrated QUEUED ownership. Queued credit remains a
        # scanned checkpoint, without live counters or completion authority.
        if local and remote and not (
                transfer_state is None and getattr(local, "status_sidecar_ready", False) and
                not model_file.explicitly_stopped and model_file.state != ModelFile.State.QUEUED
        ):
            numeric_live = False
            try:
                if numeric_credit_facts is not None:
                    numeric_live = effective_file_id in live_transferred_file_ids
            except Exception:
                numeric_credit_facts = None
            self.__update_transferred_size(
                model_file, remote, local, live_transferred_file_ids,
                ancestor_file_ids=ancestor_file_ids,
                numeric_credit_facts=numeric_credit_facts,
                numeric_live=numeric_live,
            )

        # set the is_extractable flag
        self.__update_extractable_flag(model_file)

        # set the timestamps
        self.__update_timestamps(model_file, remote, local)
        downloaded_timestamp = self.__downloaded_timestamps.get(effective_file_id)
        if downloaded_timestamp is not None:
            try:
                model_file.downloaded_timestamp = datetime.fromtimestamp(downloaded_timestamp)
            except (OverflowError, OSError, ValueError):
                # Persisted values are schema-validated as finite/nonnegative,
                # but platform datetime ranges are narrower than float epochs.
                # Treat an unrepresentable value as unknown rather than
                # breaking model refresh.
                model_file.downloaded_timestamp = None
    def __record_remote_publication_breadcrumb(
            self, file_id: str, model_file: ModelFile, result: str, reason: str,
    ) -> None:
        """Bounded, opaque evidence for a final model visibility decision."""
        if not self.__is_model_publication_trace_enabled():
            return
        details = {
            "schema": "model.remote_publication.v1",
            "pair_scope": "scoped" if model_file.path_pair_id else "unscoped",
            "remote": "present" if model_file.remote_present else "absent",
            "local": "present" if model_file.local_present else "absent",
            "transferable": bool(model_file.remote_has_transferable_content),
            "snapshot_kind": "model",
            "snapshot_provenance": self.__model_publication_trace_build_kind,
            "trace_epoch": self.__model_publication_trace_epoch,
            "result": result,
            "reason": reason,
            "remote_decision": "suppressed" if result == "suppressed" else
            "retained" if model_file.remote_present else "dropped",
        }
        signature = json.dumps(details, sort_keys=True)
        signature_key = (file_id, "remote_publication")
        if self.__stop_resume_trace_last_signatures.get(signature_key) == "retained:" + signature:
            return
        try:
            outcome = self.__stop_resume_trace_breadcrumb.record(
                "model_builder", "remote_publication", details,
                stage="model_remote_publication", event_type="diagnostic",
                category="model.publication", level="info",
                corr_id=opaque_trace_correlation(file_id), trace_scope="flow",
                _coalesce_key=self.__lifecycle_trace_coalesce_key(
                    "remote_publication", "model_remote_publication", file_id, details,
                ),
            )
            self.__remember_trace_signature(signature_key, signature, outcome == "retained")
        except Exception:
            self.logger.debug("Ignoring remote publication breadcrumb failure", exc_info=True)

    def __record_published_model_tree(self, root_file: ModelFile) -> None:
        """Record the root that survived final visibility arbitration."""
        if not self.__is_model_publication_trace_enabled():
            return
        self.__record_remote_publication_breadcrumb(
            self.__model_publication_identity(root_file), root_file,
            "published", "visible_model",
        )

    @staticmethod
    def __model_publication_identity(model_file: ModelFile) -> str:
        """Rebuild the canonical identity without invoking ModelFile's hot property."""
        full_path = model_file.full_path
        if model_file.path_pair_id is None:
            return full_path
        return json.dumps([model_file.path_pair_id, full_path], separators=(",", ":"))

    @staticmethod
    def __record_numeric_credit(facts: Optional[dict], ancestor: str, amount: int,
                                live: bool, blocked: bool) -> None:
        try:
            if facts is not None and facts.get("numeric_root_file_id") == ancestor:
                key = "numeric_blocked_descendant_bytes" if blocked else \
                    "numeric_live_descendant_bytes" if live else "numeric_nonlive_descendant_bytes"
                facts[key] += amount
        except Exception:
            pass

    @staticmethod
    def __update_transferred_size(
        model_file: ModelFile,
        remote: SystemFile,
        local: SystemFile,
        live_transferred_file_ids: Set[str],
        ancestor_file_ids: Optional[Tuple[str, ...]] = None,
        numeric_credit_facts: Optional[dict] = None, numeric_live: bool = False,
    ) -> None:
        if model_file.is_dir:
            if model_file.transferred_size is None:
                # dir transferred size is updated by child files
                model_file.transferred_size = 0
        else:
            if model_file.transferred_size is None:
                if ModelBuilder.__is_authoritative_local_file(local):
                    model_file.transferred_size = min(local.size, remote.size)
                elif model_file.state == ModelFile.State.QUEUED and local.status_sidecar_ready:
                    # Parsed staged coverage is display credit for an already
                    # queued leaf; it does not become final-file or live proof.
                    model_file.transferred_size = ModelBuilder.__staged_remote_leaf_bytes(remote, local)

            if model_file.transferred_size is not None:
                # also update all parent directories
                _parent_file = model_file.parent
                if ancestor_file_ids is None:
                    while _parent_file is not None:
                        if _parent_file.file_id in live_transferred_file_ids:
                            if numeric_credit_facts is not None:
                                try:
                                    ModelBuilder.__record_numeric_credit(
                                        numeric_credit_facts, _parent_file.file_id, model_file.transferred_size, numeric_live, True)
                                except Exception:
                                    pass
                            break
                        if _parent_file.transferred_size is None:
                            _parent_file.transferred_size = 0
                        _parent_file.transferred_size += model_file.transferred_size
                        if numeric_credit_facts is not None:
                            try:
                                ModelBuilder.__record_numeric_credit(
                                    numeric_credit_facts, _parent_file.file_id, model_file.transferred_size, numeric_live, False)
                            except Exception:
                                pass
                        _parent_file = _parent_file.parent
                else:
                    for ancestor_file_id in ancestor_file_ids:
                        if _parent_file is None or ancestor_file_id in live_transferred_file_ids:
                            if _parent_file is not None:
                                if numeric_credit_facts is not None:
                                    try:
                                        ModelBuilder.__record_numeric_credit(
                                            numeric_credit_facts, ancestor_file_id, model_file.transferred_size, numeric_live, True)
                                    except Exception:
                                        pass
                            break
                        if _parent_file.transferred_size is None:
                            _parent_file.transferred_size = 0
                        _parent_file.transferred_size += model_file.transferred_size
                        if numeric_credit_facts is not None:
                            try:
                                ModelBuilder.__record_numeric_credit(
                                    numeric_credit_facts, ancestor_file_id, model_file.transferred_size, numeric_live, False)
                            except Exception:
                                pass
                        _parent_file = _parent_file.parent

    @staticmethod
    def __apply_local_only_union_progress(
        model_file: ModelFile,
        remote: Optional[SystemFile],
        scanned_local: Optional[SystemFile],
    ) -> None:
        """Project local-only leaves into the displayed transfer union.

        Scanner and LFTP values remain the authority for remote-covered bytes.
        A local-only leaf contributes only to a remote-present ancestor's
        display union; its own Local Only fields stay untouched.  This keeps
        startup/local-only authority separate from the derived display total.
        """
        local_only_size = ModelBuilder.__authoritative_final_local_only_size(remote, scanned_local)
        if remote is not None and model_file.is_dir and \
                model_file.remote_has_transferable_content and local_only_size:
            model_file.display_size_total = (model_file.remote_size or 0) + local_only_size
            model_file.display_transferred_size = min(
                (model_file.transferred_size or 0) + local_only_size, model_file.display_size_total,
            )
        remote_children = {child.name: child for child in remote.iter_children()} if remote else {}
        local_children = {child.name: child for child in scanned_local.iter_children()} if scanned_local else {}
        for child in model_file.iter_children():
            remote_child = remote_children.get(child.name)
            local_child = local_children.get(child.name)
            if child.is_dir and remote_child is not None and local_child is not None and \
                    remote_child.is_dir == local_child.is_dir:
                ModelBuilder.__apply_local_only_union_progress(child, remote_child, local_child)

    @staticmethod
    def __authoritative_final_local_only_size(
        remote: Optional[SystemFile], scanned_local: Optional[SystemFile],
    ) -> int:
        """Count non-staging final leaves absent from the remote tree.

        This intentionally walks scanner authority rather than rendered model
        children: active staging overlays can omit final-only siblings.
        """
        if scanned_local is None or scanned_local.is_staging or \
                getattr(scanned_local, "has_staging_collision", False):
            return 0
        if remote is None:
            if not scanned_local.is_dir:
                # Legacy destination-side copies reserve this unsuffixed
                # tempfile name. Keep the scan entry for membership and custody.
                if _LEGACY_PUBLICATION_TEMPORARY_NAME.fullmatch(scanned_local.name) is not None:
                    return 0
                return scanned_local.size
            return sum(ModelBuilder.__authoritative_final_local_only_size(None, child)
                       for child in scanned_local.iter_children())
        if remote.is_dir != scanned_local.is_dir:
            return 0
        if not scanned_local.is_dir:
            return 0
        remote_children = {child.name: child for child in remote.iter_children()}
        return sum(
            ModelBuilder.__authoritative_final_local_only_size(
                remote_children.get(child.name), child,
            )
            for child in scanned_local.iter_children()
        )

    @staticmethod
    def __is_empty_staging_retirement_claim(local: SystemFile) -> bool:
        """Recognize the reserved, directory-only residue for model publication."""
        return _RETIREMENT_CLAIM_NAME.fullmatch(local.name) is not None and \
            ModelBuilder.__is_empty_staging_directory_tree(local)

    @staticmethod
    def __is_empty_staging_directory_tree(local: SystemFile) -> bool:
        if not local.is_staging or local.size != 0:
            return False
        pending = [local]
        while pending:
            entry = pending.pop()
            if not entry.is_dir or not entry.is_staging or entry.has_staging_collision:
                return False
            pending.extend(entry.iter_children())
        return True

    @staticmethod
    def __update_extractable_flag(model_file: ModelFile) -> None:
        if not model_file.is_dir and Extract.is_archive_fast(model_file.name):
            model_file.is_extractable = True
            # Also set the flag for all of its parents
            _parent_file = model_file.parent
            while _parent_file is not None:
                _parent_file.is_extractable = True
                _parent_file = _parent_file.parent

    @staticmethod
    def __update_timestamps(
        model_file: ModelFile,
        remote: Optional[SystemFile],
        local: Optional[SystemFile],
    ) -> None:
        if local:
            if local.timestamp_created:
                model_file.local_created_timestamp = local.timestamp_created
            if local.timestamp_modified:
                model_file.local_modified_timestamp = local.timestamp_modified
        if remote:
            if remote.timestamp_created:
                model_file.remote_created_timestamp = remote.timestamp_created
            if remote.timestamp_modified:
                model_file.remote_modified_timestamp = remote.timestamp_modified

    @staticmethod
    def __estimate_eta(model_file: ModelFile) -> None:
        # estimate the ETA for the root if it's not available
        if model_file.state == ModelFile.State.DOWNLOADING and \
                model_file.eta is None and \
                model_file.downloading_speed is not None and \
                model_file.downloading_speed > 0 and \
                model_file.remote_size is not None and \
                model_file.transferred_size is not None:
            # First-order estimate
            remaining_size = max(model_file.remote_size - model_file.transferred_size, 0)
            model_file.eta = int(math.ceil(remaining_size / model_file.downloading_speed))

    def __check_root_downloaded(
        self,
        file_id: str,
        model_file: ModelFile,
        remote: Optional[SystemFile],
        local: Optional[SystemFile],
        status: Optional[LftpJobStatus],
        is_stopped: bool,
        retained_transfer_state: Optional[_TransferState],
        arbitration_source: str,
    ) -> Tuple[bool, str]:
        incomplete_children = False
        mixed_root_trace_enabled = self.__is_mixed_root_trace_enabled()
        initial_root_state = model_file.state

        if model_file.state == ModelFile.State.DOWNLOADING and \
                self.__local_file_proves_download_completion(local, remote) and \
                self.__effective_local_tree_proves_completion(remote, local):
            self.__evict_transfer_completion_snapshots(
                file_id,
                status.file_id if status is not None else model_file.file_id
            )
            model_file.state = ModelFile.State.DOWNLOADED
            model_file.transferred_size = remote.size if remote is not None else model_file.local_size
            model_file.download_progress = None
            model_file.downloading_speed = None
            model_file.eta = None
            arbitration_source = "suppressed_by_authoritative_local_completion"
        if model_file.state == ModelFile.State.DOWNLOADING and \
                status is None and \
                not is_stopped and \
                remote is not None and \
                local is not None and \
                getattr(local, "is_staging", False) and \
                local.size >= remote.size and \
                self.__effective_local_tree_proves_completion(remote, local) and \
                not self.__has_incomplete_remote_file_children(model_file) and \
                self.__resolve_recent_live_transfer_snapshot(
                    file_id,
                    status.file_id if status is not None else model_file.file_id
                )[1] is not None:
            self.__evict_transfer_completion_snapshots(
                file_id,
                status.file_id if status is not None else model_file.file_id
            )
            model_file.state = ModelFile.State.DOWNLOADED
            model_file.transferred_size = remote.size
            model_file.download_progress = None
            model_file.downloading_speed = None
            model_file.eta = None
            arbitration_source = "suppressed_by_staging_completion_after_live_status_lost"

        # now we can determine if root is Downloaded
        # root is Downloaded if all child remote files are Downloaded
        # again we use BFS to traverse
        if model_file.state == ModelFile.State.DEFAULT:
            if not model_file.is_dir and \
                    not (is_stopped and retained_transfer_state is not None) and \
                    model_file.local_size is not None and \
                    model_file.remote_size is not None and \
                    self.__is_authoritative_local_file(local) and \
                    self.__effective_local_tree_proves_completion(remote, local) and \
                    model_file.local_size >= model_file.remote_size:
                # root is a finished single file
                model_file.state = ModelFile.State.DOWNLOADED
            elif not model_file.is_dir and \
                    status is None and \
                    not is_stopped and \
                    model_file.local_size is not None and \
                    model_file.remote_size is not None and \
                    getattr(local, "is_staging", False) and \
                    self.__effective_local_tree_proves_completion(remote, local) and \
                    model_file.local_size >= model_file.remote_size:
                # Keep scan-only recovery for full-size staging copies so
                # they can leave incomplete and continue through the
                # normal completion path.
                model_file.state = ModelFile.State.DOWNLOADED
                model_file.transferred_size = model_file.remote_size
                model_file.download_progress = None
                model_file.downloading_speed = None
                model_file.eta = None
                arbitration_source = "staging_completion_without_live_status"
            elif not model_file.is_dir and \
                    model_file.local_size is not None and \
                    model_file.remote_size is None and \
                    self.__is_authoritative_local_file(local) and \
                    self.__model_file_matches_persisted_name(model_file, self.__downloaded_files):
                # keep previously-downloaded local-only files recognizable
                model_file.state = ModelFile.State.DOWNLOADED
            elif model_file.is_dir and model_file.remote_size is not None:
                if status is None and \
                        not is_stopped and \
                        local is not None and \
                        getattr(local, "is_staging", False) and \
                        self.__effective_local_tree_proves_completion(remote, local) and \
                        local.size >= model_file.remote_size:
                    # A fully staged directory copy should be treated as complete even
                    # if live transfer state has already disappeared.
                    if not self.__has_incomplete_remote_file_children(model_file):
                        model_file.state = ModelFile.State.DOWNLOADED
                        model_file.transferred_size = model_file.remote_size
                        model_file.download_progress = None
                        model_file.downloading_speed = None
                        model_file.eta = None
                        arbitration_source = "staging_completion_without_live_status"
                else:
                    # root is a directory that also exists remotely
                    # check all the children
                    all_downloaded = True
                    has_downloadable_children = False
                    frontier = deque(model_file.iter_children())
                    while frontier:
                        _child_file = frontier.popleft()
                        if not _child_file.is_dir and \
                                _child_file.remote_size is not None:
                            has_downloadable_children = True
                            if _child_file.state != ModelFile.State.DOWNLOADED:
                                all_downloaded = False
                                break
                        frontier.extend(_child_file.iter_children())
                    # A split root can finish through a delta-only LFTP job:
                    # final leaves omitted from Queue use the portable source
                    # identity, while staged leaves retain their physical
                    # completion proof.  The same complete-tree proof is
                    # sufficient even before the child display states are
                    # individually promoted.
                    trusted_split_completion = self.__trees_have_verified_complete_remote_identity(
                        remote, local
                    )
                    if has_downloadable_children and (all_downloaded or trusted_split_completion) and \
                            self.__effective_local_tree_proves_completion(remote, local):
                        model_file.state = ModelFile.State.DOWNLOADED
                        if trusted_split_completion and status is None and not is_stopped:
                            arbitration_source = "staging_completion_without_live_status"
                    else:
                        incomplete_children = True

        # Every positive-size Downloaded publication must carry its exact
        # terminal counter.  Completion can be proved by several independent
        # scan/status paths above; normalize once here so later model updates
        # cannot emit a null percentage after an earlier 100% payload.
        if model_file.state == ModelFile.State.DOWNLOADED and remote is not None and remote.size > 0:
            model_file.transferred_size = remote.size
            model_file.download_progress = 100
            model_file.downloading_speed = None
            model_file.eta = None

        if mixed_root_trace_enabled and initial_root_state in (
                ModelFile.State.DEFAULT,
                ModelFile.State.DOWNLOADING,
                ModelFile.State.QUEUED,
        ):
            promotion_reason = None
            if model_file.state != ModelFile.State.DOWNLOADED:
                if is_stopped:
                    promotion_reason = "explicit_stop"
                elif initial_root_state == ModelFile.State.QUEUED:
                    promotion_reason = "queued"
                elif model_file.is_dir and incomplete_children:
                    promotion_reason = "child_incomplete"
                elif initial_root_state == ModelFile.State.DOWNLOADING:
                    promotion_reason = "completion_unproven"
                else:
                    promotion_reason = "not_eligible"
            self.__record_mixed_root_decision(
                file_id,
                "promotion",
                model_file.state == ModelFile.State.DOWNLOADED,
                remote,
                local,
                status,
                promotion_reason,
            )

        return incomplete_children, arbitration_source

    def __determine_state(self, model_file: ModelFile, local: Optional[SystemFile], incomplete_children: bool):
        model_file.final_move_succeeded = model_file.file_id in self.__final_move_succeeded_files
        downloaded_marker_present = model_file.file_id in (self.__downloaded_files or set())
        final_move_marker_present = model_file.file_id in self.__final_move_succeeded_files
        lifecycle_subject = downloaded_marker_present or final_move_marker_present
        terminal_trace = os.environ.get("SEEDSYNC_PRIVATE_TERMINAL_JOIN") == "1"
        terminal_pre_state = getattr(model_file.state, "name", None) if terminal_trace else None
        if lifecycle_subject:
            self.__record_lifecycle_persist_breadcrumb("persist_authority_before", model_file, {
                "local_present": local is not None,
                "remote_present": self.__remote_file(model_file.file_id) is not None,
                "local_size_present": model_file.local_size is not None,
                "downloaded_marker_present": downloaded_marker_present,
                "final_move_marker_present": final_move_marker_present,
                "unknown_local": model_file.path_pair_id in self.__unknown_local_path_pair_ids,
                "pre_state": self.__state_category(model_file),
                "fence": "none",
            })
        self.__check_persist_authority(model_file, incomplete_children)
        if terminal_trace:
            try:
                from .model_updater import _private_terminal_emit, _private_terminal_target, _private_status_join_incomplete
                selected = _private_terminal_target()
                if selected is not None and model_file.file_id == selected[0]:
                    _private_terminal_emit(self, selected[0], "builder_persist", {
                        "local_present": local is not None,
                        "local_size": model_file.local_size,
                        "remote_present": self.__remote_file(model_file.file_id) is not None,
                        "unknown_local": model_file.path_pair_id in self.__unknown_local_path_pair_ids,
                        "downloaded_marker": downloaded_marker_present,
                        "downloaded_marker_matches": self.__downloaded_files is not None and
                            self.__model_file_matches_persisted_name(model_file, self.__downloaded_files),
                        "final_move_marker": final_move_marker_present,
                        "pre_state": terminal_pre_state,
                        "post_state": getattr(model_file.state, "name", None),
                    })
            except Exception:
                try:
                    if selected is not None:
                        _private_status_join_incomplete(self, selected[0], "terminal_builder_persist")
                except Exception:
                    pass
        if lifecycle_subject:
            self.__record_lifecycle_persist_breadcrumb("persist_authority_after", model_file, {
                "state_category": self.__state_category(model_file),
                "fence": "none",
            })
        self.__check_extracting(model_file)

        # next we check if root is Extracted
        # root is Extracted if it is in Downloaded state and in extracted files list
        # Note: Default files aren't marked extracted because they can still be queued
        #       for download, and it doesn't make sense to queue after extracting
        #       If a Default file is extracted, it will return back to the Default state
        has_exact_extracted_marker = model_file.file_id in self.__extracted_files
        if self.__model_file_matches_persisted_name(model_file, self.__extracted_files) and \
                model_file.state == ModelFile.State.DOWNLOADED and \
                self.__is_authoritative_local_file(local) and \
                (has_exact_extracted_marker or
                 model_file.name not in self.__suppressed_ambiguous_extracted_file_names):
                model_file.state = ModelFile.State.EXTRACTED

        self.__check_validating(model_file)
        # Terminal move failures are authoritative until an explicit local
        # cleanup or a successful retry clears their canonical identity.
        if model_file.file_id in self.__move_failed_files:
            model_file.state = ModelFile.State.MOVE_FAILED

    def __check_persist_authority(self, model_file: ModelFile, _incomplete_children: bool):
        # next we check persisted markers for previously downloaded files
        if self.__downloaded_files is None:
            return
        if model_file.path_pair_id in self.__unknown_local_path_pair_ids:
            return
        if model_file.state == ModelFile.State.DEFAULT and \
                model_file.local_size is None and \
                self.__model_file_matches_persisted_name(model_file, self.__downloaded_files):
            model_file.state = ModelFile.State.DELETED

    def __check_extracting(self, model_file: ModelFile):
        # next we check if root is Extracting
        # root is Extracting if it's part of an extract status, in an expected state,
        # and exists locally
        # if root is NOT in an expected state, then ignore the extract status
        # and report a warning message, as this shouldn't be happening
        if model_file.file_id not in self.__extract_statuses:
            return
        extract_status = self.__extract_statuses[model_file.file_id]
        if model_file.is_dir != extract_status.is_dir:
            raise ModelError("Mismatch in is_dir between file and extract status")
        if model_file.state in (
                ModelFile.State.DEFAULT,
            ModelFile.State.DOWNLOADED
        ) and model_file.local_size is not None:
            model_file.state = ModelFile.State.EXTRACTING
        else:
            if model_file.local_size is None:
                self.logger.warning("File {} has extract status but doesn't exist locally!".format(
                    model_file.name
                ))
            else:
                self.logger.warning("File {} has extract status but is in state {}".format(
                    model_file.name,
                    str(model_file.state)
                ))

    def __check_validating(self, model_file: ModelFile):
        # next we check if root is Validating
        # root is Validating if it has a validate status, is in an expected state, and exists locally
        validation_status = self.__validation_statuses.get(model_file.file_id)
        if validation_status is not None and model_file.state in (
                ModelFile.State.DEFAULT,
                ModelFile.State.DOWNLOADED,
                ModelFile.State.EXTRACTED,
                ModelFile.State.VALIDATING,
                ModelFile.State.VALIDATED,
                ModelFile.State.CORRUPT
        ) and model_file.local_size is not None and model_file.remote_size is not None:
            model_file.state = validation_status.state
            model_file.validation_progress = validation_status.progress
            model_file.validation_error = validation_status.error
            model_file.corrupt_chunks = validation_status.corrupt_chunks
