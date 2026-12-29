"""Inputs and receipts for detached render candidates."""

from dataclasses import dataclass, field
from typing import Callable, Optional

from model import Model
from system import SystemFile

from .active_scan_sources import ActiveScanSources
from .local_scan_sources import LocalScanSources, SourceBuckets
from .retained_transfer_progress import _RecentLiveTransferSnapshot
from .transfer_retention import SourceChanges


def snapshot_render_sources(local: LocalScanSources, active: ActiveScanSources, remote: SourceBuckets):
    """Keep the renderer on its original indexes during command-side metadata repair.

    Pair replacement installs a new bucket and pruning replaces a tree.
    Keep the existing source objects and immutable coverage proofs. Only
    the controller owns deletion waves and can adopt new scanner results.
    """
    selected = LocalScanSources()
    selected.buckets = local.buckets.copy()
    selected._scopes = local._scopes.copy()
    current = ActiveScanSources()
    current.roots = active.roots.copy()
    current.file_ids = active.file_ids.copy()
    current.same_layout = active.same_layout
    return selected, current, remote.copy()


@dataclass
class _ActiveTransferRootBuild:
    """Isolated render and runtime state for an active-transfer root delta."""
    input_revision: int
    model: Optional[Model]
    recent_live_transfer_snapshots: dict[str, _RecentLiveTransferSnapshot]
    retained_stopped_transfer_snapshots: dict[str, _RecentLiveTransferSnapshot]


def _terminalizable_collision_ids(coverage: dict[str, bool]) -> set[str]:
    return {file_id for file_id, complete in coverage.items() if complete}


@dataclass
class _AuthoritativePairBuild:
    """Staged replacement for one fully-covered scan pair."""
    path_pair_id: Optional[str]
    previous_local_files: dict[str, SystemFile]
    previous_remote_files: dict[str, SystemFile]
    local_files: dict[str, SystemFile]
    remote_files: dict[str, SystemFile]
    unknown_local_path_pair_ids: set[Optional[str]]
    downloaded_timestamp_overlay_generation: int
    invalidation_tokens: frozenset[int] = frozenset()
    source_changes: SourceChanges = field(default_factory=SourceChanges)
    model: Optional[Model] = None
    staging_collision_coverage: dict[str, bool] = field(default_factory=dict)
    recent_live_transfer_snapshots: dict[str, _RecentLiveTransferSnapshot] = field(default_factory=dict)
    retained_stopped_transfer_snapshots: dict[str, _RecentLiveTransferSnapshot] = field(default_factory=dict)
    complete_local_coverage_file_ids: set[str] = field(default_factory=set)
    render: Optional[Callable[["_AuthoritativePairBuild"], None]] = None

    @property
    def terminalizable_staging_collision_file_ids(self) -> set[str]:
        return _terminalizable_collision_ids(self.staging_collision_coverage)
