"""Own live transfer snapshots, stopped progress and exact job revocation."""

from dataclasses import dataclass, field, replace
from typing import AbstractSet, Callable, Mapping, Optional, Set, Tuple, cast

from model.transfer import TransferKind, TransferStatus
from model import ModelError, ModelFile
from system import SystemFile
from scan_fs import stream_root_fingerprint

from .effective_local_source import effective_local_covers_completion, has_staging_descendant
from .file_state_policy import has_authoritative_root_bytes, is_authoritative_local_file
from .final_leaf_inventory import portable_final_inventory, resolve_scan_path
from .model_row_projection import completion_file_path, staged_remote_leaf_bytes
from .recent_transfer_evidence import RecentTransferEvidence, RecentTransferReuse, bind_snapshot, find_snapshot
from .retained_transfer_progress import (
    LiveTransferObservation, RetainedProgressEviction, _RecentLiveTransferSnapshot, _TransferState,
    SourceVersion, coalesce_resumed_progress, retained_progress_without_counters, snapshot_matches_job,
)
from .split_root_progress import add_split_root_scan_credit, percent_of_root


StopStatus = Callable[[str, TransferStatus | None], bool]
StopSource = Callable[[str, SystemFile | None, SystemFile | None, TransferStatus | None], bool]


def read_transfer_state(value: object) -> _TransferState:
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
    # Preserve the sample identity across cached polls and per-child projections.
    if isinstance(value, _TransferState):
        return value
    return _TransferState(size_local, size_remote, percent_local, speed, eta)

def authoritative_remote_leaf_progress_bytes(
        remote_file: Optional[SystemFile],
        local_file: Optional[SystemFile]) -> int:
    """Count local bytes that belong to matching remote leaves only."""
    if remote_file is None or local_file is None or \
            remote_file.is_dir != local_file.is_dir or \
            getattr(local_file, "has_staging_collision", False):
        return 0
    if not remote_file.is_dir:
        if not is_authoritative_local_file(local_file):
            return 0
        return min(local_file.size, remote_file.size)
    local_children = {child.name: child for child in local_file.iter_children()}
    return sum(
        authoritative_remote_leaf_progress_bytes(
            remote_child, local_children.get(remote_child.name)
        )
        for remote_child in remote_file.iter_children()
    )

def local_transfer_snapshot_is_caught_up(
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
        if effective_local_covers_completion(
                remote_file, local_file):
            return True
        return retained_size_local is not None and \
            authoritative_remote_leaf_progress_bytes(
                remote_file, local_file
            ) >= retained_size_local
    if retained_size_local is None:
        return has_authoritative_root_bytes(
            local_file, remote_file
        )
    return is_authoritative_local_file(local_file) and local_file is not None and (
        local_file.size >= retained_size_local or (remote_file is not None and local_file.size >= remote_file.size)
    )

def resolve_transfer_root_id(file_id: str,
                           root_remote: Optional[SystemFile],
                           root_local: Optional[SystemFile]) -> str:
    if root_remote is not None:
        return ModelFile.build_file_id(root_remote.name, root_remote.path_pair_id)
    if root_local is not None:
        return ModelFile.build_file_id(root_local.name, root_local.path_pair_id)
    return file_id

def trusted_final_leaf_bytes(remote_file: Optional[SystemFile],
                               local_file: Optional[SystemFile],
                               ancestor_has_staging_collision: bool = False) -> int:
    return portable_final_inventory(
        remote_file, local_file, ancestor_has_collision=ancestor_has_staging_collision,
    ).byte_count

def stopped_stage_transfer(
        remote: Optional[SystemFile], local: Optional[SystemFile], final_proof: Callable[[], bool],
) -> Optional[_TransferState]:
    """Reconstruct stopped directory progress from the current staging scan."""
    if remote is None or local is None or not remote.is_dir or not local.is_dir:
        return None
    if final_proof():
        return None
    staged_bytes = staged_remote_leaf_bytes(remote, local)
    final_bytes = trusted_final_leaf_bytes(remote, local)
    if staged_bytes == 0 and final_bytes == 0:
        return None

    staged_state = _TransferState(
        staged_bytes,
        remote.size,
        percent_of_root(staged_bytes, remote.size),
        None,
        None,
    )
    if has_staging_descendant(local):
        return add_split_root_scan_credit(
            staged_state, remote.size, final_bytes=final_bytes, checkpoint_bytes=0, verified_mirror_subset=False,
        )
    return _TransferState(
        final_bytes,
        remote.size,
        percent_of_root(final_bytes, remote.size),
        None,
        None,
    )


@dataclass
class SourceChanges:
    replaced: set[str] = field(default_factory=set[str])
    missing: dict[str, str] = field(default_factory=dict[str, str])


def _source(files: Mapping[str, SystemFile], key: str) -> SystemFile | None:
    root = files.get(key)
    if root is not None or "/" not in key:
        return root
    path, pair = completion_file_path(key)
    if not path or "/" not in path:
        return None
    name, *parts = path.split("/")
    return resolve_scan_path(files.get(ModelFile.build_file_id(name, pair)), tuple(parts))[0]


class TransferRetention:
    def __init__(self) -> None:
        self.recent = RecentTransferEvidence()
        self.stopped: dict[str, _RecentLiveTransferSnapshot] = {}
        self.revoked: dict[str, tuple[int, str]] = {}

    def copy_for_roots(self, roots: Set[str]) -> "TransferRetention":
        selected = TransferRetention()
        selected.recent = self.recent.copy_for_roots(roots)
        selected.stopped = {
            key: row for key, row in self.stopped.items() if key in roots or row.root_file_id in roots
        }
        selected.revoked = {key: job for key, job in self.revoked.items() if key in roots}
        return selected

    def source_changes(
            self, previous: Mapping[str, SystemFile], current: Mapping[str, SystemFile],
            display_ids: AbstractSet[str], *, complete: bool,
    ) -> SourceChanges:
        """Missing metadata is a scan gap. Only positive replacement evidence revokes credit."""
        roots = self.recent.root_ids() | display_ids | self.stopped.keys()
        changed = SourceChanges()
        for key in roots:
            before, after = _source(previous, key), _source(current, key)
            if before is after:
                continue
            if after is None:
                # Take a digest only when a credited folder leaves the scan.
                # Neither normal counter updates nor admission under the model
                # lock should need to traverse a folder to keep its progress.
                if complete and before is not None and before.is_dir:
                    changed.missing[key] = stream_root_fingerprint(before)
                continue
            if before is None:
                # The last known version travels with retained bytes across a scan gap.
                snapshot = self.recent.get(key) or self.stopped.get(key)
                version = snapshot.source if snapshot is not None else None
            else:
                version = SourceVersion.of(before)
            if version is not None and version.members is not None:
                if not after.is_dir or version.members != stream_root_fingerprint(after):
                    changed.replaced.add(key)
            elif (version is not None and version != SourceVersion.of(after)) or (
                    before is not None and after.is_dir and before != after):
                changed.replaced.add(key)
        return changed

    def remember_missing(self, missing: Mapping[str, str]) -> None:
        for key, digest in missing.items():
            for store in (self.recent, self.stopped):
                row = store.get(key)
                if row is not None and row.source is not None:
                    store[key] = replace(row, source=row.source._replace(members=digest))

    def freeze_folder(self, file_id: str, remote: SystemFile | None, status: TransferStatus | None,
                      *, stopping: bool) -> _RecentLiveTransferSnapshot | None:
        """Only the current folder's own observation may bridge an explicit Stop."""
        snapshot = self.recent.get(file_id) if stopping else self.stopped.get(file_id)
        if (snapshot is None or snapshot.root_file_id != file_id or remote is None or not remote.is_dir
                or snapshot.source != SourceVersion.of(remote) or snapshot.size_local is None
                or not 0 < snapshot.size_local <= remote.size):
            return None
        if not stopping:
            return snapshot if snapshot.frozen_folder else None
        if (status is None or status.state is not TransferStatus.State.RUNNING or not status.type.is_folder
                or status.file_id != file_id or not snapshot_matches_job(snapshot, status.id, status.type.value)
                or self.revoked_identity(file_id, status.id, status.type)):
            return None
        return replace(snapshot, speed=None, eta=None, measurement=None, frozen_folder=True)

    def discard_roots(self, roots: AbstractSet[str]) -> bool:
        if not roots:
            return False
        previous = len(self.recent) + len(self.stopped)
        for key in roots:
            self.recent.evict_root(key)
            self.recent.pop(key, None)
        for key, row in tuple(self.stopped.items()):
            if key in roots or row.root_file_id in roots:
                del self.stopped[key]
        return len(self.recent) + len(self.stopped) != previous

    def adopt(
            self, roots: AbstractSet[str], recent: Mapping[str, _RecentLiveTransferSnapshot],
            stopped: Mapping[str, _RecentLiveTransferSnapshot],
    ) -> None:
        """Install the selected render without walking unrelated live transfers."""
        self.discard_roots(roots)
        for store, rows in ((self.recent, recent), (self.stopped, stopped)):
            for key, row in rows.items():
                if key in roots or row.root_file_id in roots:
                    store[key] = row

    def revoked_identity(
            self, file_id: str, job_id: Optional[int], job_type: TransferKind | str | None,
    ) -> bool:
        revoked = self.revoked.get(file_id)
        if revoked is None or type(job_id) is not int:
            return False
        normalized_type = job_type.value if isinstance(job_type, TransferKind) else job_type
        return isinstance(normalized_type, str) and revoked == (job_id, normalized_type)

    def resolve_stopped(
            self,
            file_id: str,
            root_file_id: Optional[str] = None) -> Tuple[Optional[str], Optional[_RecentLiveTransferSnapshot]]:
        snapshots = self.stopped
        key, _ = find_snapshot(snapshots, file_id, root_file_id)
        return bind_snapshot(snapshots, key, file_id, root_file_id)

    def resolve_recent(
            self, file_id: str, root_file_id: Optional[str] = None,
    ) -> Tuple[Optional[str], Optional[_RecentLiveTransferSnapshot]]:
        return self.recent.resolve(file_id, root_file_id)

    def resolve_checkpoint(
            self, file_id: str, root_file_id: str,
            lftp_job_id: Optional[int], lftp_job_type: Optional[TransferKind],
            raw_size_local: Optional[int],
    ) -> Tuple[Optional[str], Optional[_RecentLiveTransferSnapshot]]:
        resolved, snapshot = self.resolve_job(
            file_id, root_file_id, lftp_job_id, lftp_job_type,
        )
        if snapshot is None and raw_size_local == 0:
            # A stopped owner can have retired its recent-live snapshot. Its
            # retained raw counters still distinguish resume from first start.
            return self.resolve_stopped(file_id, root_file_id)
        return resolved, snapshot

    def resolve_job(
            self,
            file_id: str,
            root_file_id: Optional[str],
            lftp_job_id: Optional[int],
            lftp_job_type: Optional[TransferKind | str],
    ) -> Tuple[Optional[str], Optional[_RecentLiveTransferSnapshot]]:
        return self.recent.resolve_for_job(
            file_id, root_file_id, lftp_job_id, lftp_job_type, self.revoked,
        )

    def retire_snapshots(
            self, retired: Mapping[str, set[tuple[int, str]]], preserved: Mapping[str, tuple[int, str]],
            released: AbstractSet[str], pending_checkpoint: Callable[[str, _RecentLiveTransferSnapshot], bool],
    ) -> bool:
        """Retire matching roots and child snapshots, reporting whether a rebuild is needed."""
        changed = False
        for key, snapshot in list(self.recent.items()):
            root = snapshot.root_file_id
            identity = snapshot.lftp_job_id, snapshot.lftp_job_type
            # A committed overlay protects measured bytes, not the retired
            # mirror's rate. A later rebuild can still read this snapshot.
            if (snapshot.lftp_job_type == TransferKind.FOLDER_WORK.value and preserved.get(root) == identity
                    and (snapshot.speed is not None or snapshot.eta is not None)):
                self.recent[key] = replace(snapshot, speed=None, eta=None)
                changed = True
            expected = retired.get(root)
            if expected is None or (expected and identity not in expected):
                continue
            # PGET counters remain until a scan proves completion or a reset.
            if pending_checkpoint(key, snapshot) and key not in released and root not in released:
                continue
            self.recent.pop(key, None)
            changed = True
        return changed

    def discard_completed(self,
                                              file_id: str,
                                              root_file_id: Optional[str] = None) -> None:
        recent_snapshot_key, _ = self.resolve_recent(file_id, root_file_id)
        if recent_snapshot_key is not None:
            self.recent.pop(recent_snapshot_key, None)

        retained_snapshot_key, _ = self.resolve_stopped(file_id, root_file_id)
        if retained_snapshot_key is not None:
            self.stopped.pop(retained_snapshot_key, None)

    def coalesce_running(
            self, file_id: str, root_file_id: Optional[str], remote: Optional[SystemFile],
            current: _TransferState, raw: Optional[_TransferState], lftp_job_id: Optional[int],
            lftp_job_type: Optional[TransferKind],
    ) -> _TransferState:
        snapshot_key, snapshot = self.resolve_stopped(file_id, root_file_id)
        if snapshot is None:
            return current
        job_type = lftp_job_type.value if isinstance(lftp_job_type, TransferKind) else lftp_job_type
        state, eviction = coalesce_resumed_progress(
            current, snapshot, remote_size=remote.size if remote is not None else None,
            job_id=lftp_job_id, job_type=job_type,
            raw_mirror_bytes=raw.size_local if raw is not None and lftp_job_type == TransferKind.FOLDER_WORK else None,
        )
        if eviction == RetainedProgressEviction.STOPPED:
            self.stopped.pop(snapshot_key if snapshot_key is not None else file_id, None)
        return state

    def _without_counters(
            self, file_id: str, root_file_id: Optional[str], snapshot_key: Optional[str],
            snapshot: _RecentLiveTransferSnapshot, remote: Optional[SystemFile], local: Optional[SystemFile],
            *, stopped_floor: bool = False, preserve_when_local_growth_only: bool = False,
            final_proof: Callable[[], bool] | None = None,
    ) -> Optional[_TransferState]:
        final_proven = (
            final_proof() if final_proof is not None else local_transfer_snapshot_is_caught_up(local, remote)
        )
        authoritative_stopped_size = local.size if stopped_floor and not final_proven and local is not None \
            and is_authoritative_local_file(local) else None
        state, eviction = retained_progress_without_counters(
            snapshot, remote_size=remote.size if remote is not None else None,
            final_proven=final_proven, authoritative_stopped_size=authoritative_stopped_size,
            use_local_growth=stopped_floor and not preserve_when_local_growth_only
            and not (remote is not None and remote.is_dir),
        )
        if eviction == RetainedProgressEviction.COMPLETED:
            self.discard_completed(file_id, root_file_id)
        elif eviction == RetainedProgressEviction.STOPPED:
            self.stopped.pop(snapshot_key if snapshot_key is not None else file_id, None)
        return state

    def retained_on_stop(
            self, file_id: str, root_file_id: Optional[str], remote: Optional[SystemFile],
            local: Optional[SystemFile], preserve_when_local_growth_only: bool = False,
            lftp_job_id: Optional[int] = None, lftp_job_type: Optional[str] = None,
            *, final_proof: Callable[[], bool] | None = None,
    ) -> Optional[_TransferState]:
        snapshot_key, snapshot = self.resolve_stopped(file_id, root_file_id)
        if snapshot is None or snapshot.size_local is None:
            return None
        if (lftp_job_id is not None or lftp_job_type is not None) and \
                not snapshot_matches_job(snapshot, lftp_job_id, lftp_job_type):
            self.stopped.pop(snapshot_key if snapshot_key is not None else file_id, None)
            return None
        return self._without_counters(
            file_id, root_file_id, snapshot_key, snapshot, remote, local,
            stopped_floor=True, preserve_when_local_growth_only=preserve_when_local_growth_only,
            final_proof=final_proof,
        )

    def handoff_stop(
            self, file_id: str, model_root_id: str, remote: Optional[SystemFile], local: Optional[SystemFile],
            final_proof: Callable[[], bool],
    ) -> Optional[_TransferState]:
        source_root_id = resolve_transfer_root_id(file_id, remote, local)
        snapshot_key, snapshot = self.resolve_recent(file_id, source_root_id)
        if snapshot is None:
            return None
        if snapshot.size_local is None:
            self.recent.pop(snapshot_key if snapshot_key is not None else file_id, None)
            return None
        state = self._without_counters(
            file_id, source_root_id, snapshot_key, snapshot, remote, local, final_proof=final_proof,
        )
        if state is not None:
            if source_root_id != model_root_id:
                # Legacy rows can be rendered under a different root alias. Rebind that scope explicitly.
                _, snapshot = self.resolve_recent(file_id, model_root_id)
            if snapshot is not None:
                # Keep the recent copy available during status loss and the stopped floor for resume.
                self.stopped[file_id] = snapshot
        return state

    def recent_transfer(
            self, file_id: str, remote: Optional[SystemFile], local: Optional[SystemFile],
            root_remote: Optional[SystemFile] = None, root_local: Optional[SystemFile] = None,
            observation: LiveTransferObservation | None = None, *,
            statuses: Mapping[str, TransferStatus], is_stopped: StopSource,
            child_root_scope: tuple[str, tuple[str, ...]] | None = None,
    ) -> RecentTransferReuse | None:
        if not self.recent:
            return None
        root_file_id, aliases = child_root_scope if child_root_scope is not None else (
            resolve_transfer_root_id(file_id, root_remote, root_local), None,
        )
        return self.recent.reuse(
            file_id, root_file_id, remote.size if remote is not None and local is not None else None,
            observation, self.revoked,
            status_for=statuses.get,
            is_stopped=lambda root, status: is_stopped(root, root_remote or remote, root_local or local, status),
            parse_transfer=read_transfer_state,
            scan_caught_up=lambda size: local_transfer_snapshot_is_caught_up(local, remote, size),
            local_progress_bytes=lambda: authoritative_remote_leaf_progress_bytes(remote, local),
            root_aliases=aliases,
        )

    def sweep_recent(self, statuses: Mapping[str, TransferStatus], is_stopped: StopStatus,
                     seen_file_ids: Optional[Set[str]] = None) -> None:
        for file_id, snapshot in list(self.recent.items()):
            root_status = statuses.get(snapshot.root_file_id)
            if is_stopped(file_id, None) or is_stopped(snapshot.root_file_id, root_status):
                if seen_file_ids is not None and file_id not in seen_file_ids:
                    self.recent.pop(file_id, None)
                continue
            if statuses.get(snapshot.root_file_id) is not None:
                continue
            if seen_file_ids is not None and file_id not in seen_file_ids:
                self.recent.pop(file_id, None)

    def has_pending_recent(self, statuses: Mapping[str, TransferStatus], is_stopped: StopStatus) -> bool:
        for file_id, snapshot in self.recent.items():
            root_status = statuses.get(snapshot.root_file_id)
            if is_stopped(file_id, None) or is_stopped(snapshot.root_file_id, root_status):
                continue
            if statuses.get(snapshot.root_file_id) is None:
                return True
        return False
