"""Own PGET restart display floors and verify them against current source identity."""

from collections.abc import Callable, Mapping, Set
from typing import Optional

from model.transfer import TransferKind, TransferStatus
from system import SystemFile

from .retained_transfer_progress import _RecentLiveTransferSnapshot, _TransferState, normalize_download_progress
from .transfer_retention import StopSource, TransferRetention, read_transfer_state


Floor = tuple[int, int, int, int, int]
SourceLookup = Callable[[str], SystemFile | None]


class PgetDisplayProgress:
    def __init__(self) -> None:
        self.floors: dict[str, Floor] = {}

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
