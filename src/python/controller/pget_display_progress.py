"""Own PGET scan progress and restart display floors, scoped to current source identity."""

from collections.abc import Callable, Mapping, Set
from typing import NamedTuple, Optional

from model import ModelFile
from model.transfer import TransferKind, TransferStatus
from system import SystemFile

from .local_scan_sources import SourceBuckets
from .model_row_projection import staged_remote_leaf_bytes
from .retained_transfer_progress import SourceVersion, _RecentLiveTransferSnapshot, _TransferState, normalize_download_progress
from .transfer_retention import StopSource, TransferRetention, read_transfer_state


Floor = tuple[int, int, int, int, int]
SourceLookup = Callable[[str], SystemFile | None]


class RunningCheckpoint(NamedTuple):
    """One new scan observation admitted while this exact segmented job was running."""

    job_id: int
    source: SourceVersion
    leaf: SystemFile

    def matches(self, status: TransferStatus | None) -> bool:
        return (status is not None and status.type is TransferKind.SEGMENTED
                and status.state is TransferStatus.State.RUNNING and type(status.id) is int and self.job_id == status.id
                and status.total_transfer_state.size_local is None
                and status.total_transfer_state.percent_local is None
                and status.total_transfer_state.size_remote in (None, self.source.size))


class PgetDisplayProgress:
    def __init__(self) -> None:
        self.floors: dict[str, Floor] = {}
        # Separate from restart floors. Only the exact current scan object may
        # supply new bytes. Once rendered, ordinary job retention owns the floor.
        self.checkpoints: dict[str, RunningCheckpoint] = {}

    def copy_for_roots(
            self, roots: Set[str], statuses: Mapping[str, TransferStatus],
    ) -> "PgetDisplayProgress":
        selected = PgetDisplayProgress()
        selected.checkpoints = {key: row for key, row in self.checkpoints.items() if key in statuses}
        selected.floors = {key: floor for key, floor in self.floors.items() if key in roots}
        return selected

    def reconcile_jobs(self, statuses: Mapping[str, TransferStatus]) -> None:
        for key, checkpoint in tuple(self.checkpoints.items()):
            if not checkpoint.matches(statuses.get(key)):
                del self.checkpoints[key]

    def adopt_local_checkpoints(
            self, statuses: Mapping[str, TransferStatus], previous: SourceBuckets, current: SourceBuckets,
            remote: SourceBuckets, *, sources_already_compared: bool = False,
    ) -> Set[str]:
        """Bind new leaf coverage to running jobs and return changed reset witnesses."""
        changed: set[str] = set()

        def visit(remote_file, old, new, path, pair_id, old_collision=False, new_collision=False):
            if remote_file is None:
                return
            old_collision = old_collision or bool(old and old.has_staging_collision)
            new_collision = new_collision or bool(new and new.has_staging_collision)
            if not remote_file.is_dir:
                old_bytes = 0 if old_collision else staged_remote_leaf_bytes(remote_file, old)
                new_bytes = 0 if new_collision else staged_remote_leaf_bytes(remote_file, new)
                if new_bytes > 0:
                    file_id = ModelFile.build_file_id(path, pair_id)
                    self.admit_checkpoint(
                        file_id, statuses.get(file_id), remote_file, old, new,
                    )
                    if new_bytes != old_bytes:
                        changed.add(file_id)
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
                if not sources_already_compared and source == old:
                    continue
                visit(remote.get(pair_id, {}).get(file_id), old, source, source.name, pair_id)
        return changed

    def admit_checkpoint(
            self, file_id: str, status: TransferStatus | None, remote: SystemFile | None,
            previous: SystemFile | None, leaf: SystemFile | None,
    ) -> None:
        if (status is None or status.type is not TransferKind.SEGMENTED or status.file_id != file_id
                or type(status.id) is not int or status.id < 0 or remote is None or remote.is_dir
                or leaf is None or leaf.is_dir or not leaf.is_staging or not leaf.status_sidecar_ready
                or leaf.has_staging_collision or leaf.name_lossy or remote.name_lossy
                or leaf.name != remote.name or leaf.path_pair_id != remote.path_pair_id
                or not 0 < leaf.size < remote.size
                or leaf.status_sidecar_coverage != (leaf.size, remote.size)
                or previous is not None and previous.status_sidecar_coverage == leaf.status_sidecar_coverage):
            return
        checkpoint = RunningCheckpoint(status.id, SourceVersion.of(remote), leaf)
        if checkpoint.matches(status):
            self.checkpoints[file_id] = checkpoint

    def checkpoint_bytes(
            self, file_id: str, status: TransferStatus, remote: SystemFile | None,
            local: SystemFile | None, active: SystemFile | None,
    ) -> int:
        checkpoint = self.checkpoints.get(file_id)
        if (checkpoint is None or not checkpoint.matches(status) or remote is None
                or checkpoint.source != SourceVersion.of(remote)
                or (checkpoint.leaf is not local and checkpoint.leaf is not active)
                or not checkpoint.leaf.is_staging or not checkpoint.leaf.status_sidecar_ready
                or checkpoint.leaf.status_sidecar_coverage != (checkpoint.leaf.size, remote.size)
                or any(node is not None and (node.has_staging_collision or node.name_lossy or node.is_dir)
                       for node in (local, active))):
            return 0
        return checkpoint.leaf.size

    def observe(
            self,
            file_id: str,
            snapshot: _RecentLiveTransferSnapshot, raw_transfer_state: Optional[_TransferState], *,
            status: TransferStatus | None, remote: SystemFile | None, local: SystemFile | None, stopped: bool,
    ) -> None:
        """Synchronously hand off an accepted PGET snapshot to its display floor.

        This closes the interval before the updater's trailing harvest.  It
        intentionally mirrors that harvest's evidence requirements and only
        changes presentation state; lifecycle transitions still clear the map.
        """
        raw = raw_transfer_state
        if status is not None and status.state == TransferStatus.State.RUNNING and \
                status.type == TransferKind.SEGMENTED and raw is not None and raw.size_local == 0:
            # A real zero is the existing reset boundary.  Retire the prior
            # presentation handoff before a later positive sample arrives.
            self.floors.pop(file_id, None)
            return
        if status is None or status.state != TransferStatus.State.RUNNING or \
                status.type != TransferKind.SEGMENTED or remote is None or remote.is_dir or \
                stopped or \
                not getattr(local, "status_sidecar_ready", False) or raw is None or \
                type(raw.size_local) is not int or type(raw.size_remote) is not int or \
                not 0 < raw.size_local <= raw.size_remote <= remote.size or \
                type(remote.mtime_ns) is not int or snapshot.size_local is None or \
                not 0 < snapshot.size_local < remote.size:
            return
        percent = min(99, int(round(snapshot.size_local * 100 / remote.size)))
        self.floors[file_id] = (
            snapshot.size_local, percent, remote.size,
            remote.mtime_ns // 1_000_000_000, raw.size_remote,
        )

    def install(
            self, floors: Mapping[str, Floor], stopped_files: Set[str],
    ) -> None:
        """Install restart-only display floors from ControllerPersist.

        Validation happens again at use time against the current scan/status;
        this setter deliberately has no lifecycle side effects.
        """
        self.floors = {
            file_id: floor for file_id, floor in floors.items()
            if isinstance(file_id, str) and isinstance(floor, tuple) and len(floor) == 5 and
            all(type(value) is int for value in floor) and file_id not in stopped_files
        }

    def harvest(
            self, statuses: Mapping[str, TransferStatus], retention: TransferRetention, *,
            stopped_files: Set[str], stopped: StopSource,
            remote_for: SourceLookup, local_for: Callable[[str, str], SystemFile | None],
    ) -> dict[str, Floor]:
        """Return only live, sidecar-backed, non-terminal display floors."""
        floors: dict[str, Floor] = {}
        # Do not let a progressive/pair/active partial that did not select a
        # root erase a restart handoff owned by the full builder.  Retain it
        # only while current authority has not disproved it.
        for file_id, floor in self.floors.items():
            status = statuses.get(file_id)
            remote = remote_for(file_id)
            local = local_for(file_id, file_id)
            if file_id in stopped_files or status is None or \
                    status.state != TransferStatus.State.RUNNING or status.type != TransferKind.SEGMENTED:
                continue
            if retention.revoked_identity(file_id, status.id, status.type):
                continue
            if remote is None or remote.is_dir or type(remote.mtime_ns) is not int:
                continue
            if local is not None and not getattr(local, "status_sidecar_ready", False):
                continue
            raw = read_transfer_state(status.total_transfer_state)
            if type(raw.size_local) is not int or type(raw.size_remote) is not int or \
                    not 0 < raw.size_local <= raw.size_remote <= remote.size:
                continue
            bytes_floor, percent_floor, source_size, source_mtime, subset_total = floor
            if source_size == remote.size and source_mtime == remote.mtime_ns // 1_000_000_000 and \
                    subset_total == raw.size_remote and 0 < bytes_floor < remote.size and \
                    percent_floor == min(99, int(round(bytes_floor * 100 / remote.size))):
                floors[file_id] = floor
        for file_id, snapshot in retention.recent.items():
            status = statuses.get(snapshot.root_file_id)
            remote = remote_for(file_id)
            local = local_for(file_id, snapshot.root_file_id)
            raw = read_transfer_state(status.total_transfer_state) if status is not None and \
                status.state == TransferStatus.State.RUNNING else None
            if status is None or status.type != TransferKind.SEGMENTED or \
                    stopped(file_id, remote, local, status) or \
                    remote is None or remote.is_dir or not getattr(local, "status_sidecar_ready", False) or \
                    raw is None or type(raw.size_remote) is not int or not 0 < raw.size_remote <= remote.size or \
                    type(raw.size_local) is not int or not 0 < raw.size_local <= raw.size_remote or \
                    type(remote.mtime_ns) is not int or snapshot.size_local is None or \
                    snapshot.size_local <= 0 or snapshot.size_local >= remote.size:
                continue
            if retention.revoked_identity(snapshot.root_file_id, status.id, status.type):
                continue
            percent = min(99, int(round(snapshot.size_local * 100 / remote.size)))
            floors[file_id] = (snapshot.size_local, percent, remote.size,
                               remote.mtime_ns // 1_000_000_000, raw.size_remote)
        return floors

    def apply(
            self, file_id: str, state: _TransferState, raw_state: _TransferState,
            remote: Optional[SystemFile], local: Optional[SystemFile], status: Optional[TransferStatus],
            retention: TransferRetention,
    ) -> _TransferState:
        """Apply a conservative post-restart presentation floor.

        A valid sidecar and exact source/subset topology are required.  This
        only changes the rendered counter for a currently running transfer;
        zero/reset, stop, Queue replacement, and completion retain their
        existing authoritative paths.
        """
        floor = self.floors.get(file_id)
        if floor is None or status is None or status.state != TransferStatus.State.RUNNING or \
                status.type != TransferKind.SEGMENTED or \
                remote is None or remote.is_dir or not getattr(local, "status_sidecar_ready", False) or \
                type(raw_state.size_local) is not int or type(raw_state.size_remote) is not int or \
                not 0 < raw_state.size_local <= raw_state.size_remote or \
                not 0 < raw_state.size_remote <= remote.size or \
                type(remote.mtime_ns) is not int:
            return state
        if retention.revoked_identity(file_id, status.id, status.type):
            return state
        bytes_floor, percent_floor, source_size, source_mtime, subset_total = floor
        if source_size != remote.size or source_mtime != remote.mtime_ns // 1_000_000_000 or \
                not 0 < subset_total <= source_size or subset_total != raw_state.size_remote or \
                not 0 < bytes_floor < remote.size or \
                percent_floor != min(99, int(round(bytes_floor * 100 / remote.size))):
            return state
        size_local = max(state.size_local or 0, bytes_floor)
        percent = max(normalize_download_progress(state.percent_local) or 0, percent_floor)
        return _TransferState(min(size_local, remote.size), state.size_remote, min(percent, 99), state.speed, state.eta)
