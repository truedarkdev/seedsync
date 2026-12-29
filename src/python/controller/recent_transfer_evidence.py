"""Own recent transfer snapshots and reuse them for the exact file and job."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Mapping, MutableMapping, Set
from dataclasses import replace
from itertools import chain
import json
import time
from typing import NamedTuple

from model.transfer import TransferKind, TransferStatus
from model import ModelError
from system import SystemFile

from .final_leaf_inventory import children_by_identity
from .local_scan_sources import SourceBuckets
from .retained_transfer_progress import (
    LiveTransferObservation, MirrorCheckpoint, SourceVersion, _RecentLiveTransferSnapshot, _TransferState, normalize_download_progress,
    select_recent_snapshot_key, snapshot_matches_job,
)


_Snapshot = _RecentLiveTransferSnapshot
_RevokedJobs = Mapping[str, tuple[int, str]]
_Lookup = tuple[str | None, _Snapshot | None]


def snapshot_file_path(file_id: str | None) -> tuple[str | None, str | None]:
    if not isinstance(file_id, str):
        return None, None
    try:
        parsed = json.loads(file_id)
    except ValueError:
        return file_id, None
    if isinstance(parsed, list) and len(parsed) == 2 and all(isinstance(part, str) for part in parsed):
        return parsed[1], parsed[0]
    return file_id, None


def snapshot_root_aliases(root_file_id: str | None) -> tuple[str, ...]:
    if root_file_id is None:
        return ()
    path, pair = snapshot_file_path(root_file_id)
    return (root_file_id, path) if pair is not None and path != root_file_id else (root_file_id,)


def find_snapshot(
        snapshots: Mapping[str, _Snapshot], file_id: str, root_file_id: str | None,
        *, root_aliases: tuple[str, ...] | None = None,
) -> _Lookup:
    """Read an exact row or a unique legacy alias without promoting it."""
    snapshot = snapshots.get(file_id)
    if snapshot is not None:
        return file_id, snapshot
    if root_file_id is None:
        return None, None
    aliases = snapshot_root_aliases(root_file_id) if root_aliases is None else root_aliases
    direct = (alias for alias in aliases if alias in snapshots)
    if isinstance(snapshots, RecentTransferEvidence):
        indirect = (key for key in snapshots.iter_root_keys(aliases) if key not in aliases)
    else:
        indirect = (key for key, row in snapshots.items() if key not in aliases and row.root_file_id in aliases)
    keys = chain(direct, indirect)
    key = next(keys, None)
    if key is not None and next(keys, None) is None:
        return key, snapshots[key]
    return None, None


def bind_snapshot(
        snapshots: MutableMapping[str, _Snapshot], key: str | None, file_id: str, root_file_id: str | None,
) -> _Lookup:
    if key is None:
        return None, None
    original = snapshots[key]
    snapshot = original
    if root_file_id is not None and snapshot.root_file_id != root_file_id:
        snapshot = replace(snapshot, root_file_id=root_file_id)
    if key != file_id:
        del snapshots[key]
    if key != file_id or snapshot is not original:
        snapshots[file_id] = snapshot
    return file_id, snapshot


class _FileScope(NamedTuple):
    file_id: str
    pair: str | None
    path: str
    root_path: str

    @classmethod
    def of(cls, file_id: str, root_file_id: str | None) -> _FileScope:
        file_path, file_pair = snapshot_file_path(file_id)
        root_path, root_pair = snapshot_file_path(root_file_id or file_id)
        return cls(file_id, file_pair if file_pair is not None else root_pair, file_path, root_path)

    def contains(self, key: str, snapshot: _Snapshot, *, job_scoped: bool) -> bool:
        candidate_path, candidate_pair = snapshot_file_path(key)
        _, owner_pair = snapshot_file_path(snapshot.root_file_id)
        if candidate_pair not in (None, self.pair) or owner_pair not in (None, self.pair):
            return False
        if key == self.file_id:
            return True
        if job_scoped and self.pair is not None and self.pair not in (candidate_pair, owner_pair):
            return False
        candidate_path = candidate_path.replace("\\", "/")
        if self.path == self.root_path:
            return not candidate_path.startswith(self.root_path.replace("\\", "/").rstrip("/") + "/")
        # A nested file never inherits the root's byte counter, or a sibling's.
        return candidate_path == self.path.replace("\\", "/")


def _job_type(job_type: TransferKind | str | None) -> str | None:
    return job_type.value if isinstance(job_type, TransferKind) else job_type


def _revoked(
        revoked: _RevokedJobs, identity: tuple[int | None, str | None], *file_ids: str | None,
) -> bool:
    return any(file_id is not None and revoked.get(file_id) == identity for file_id in file_ids)


class RecentTransferReuse(NamedTuple):
    transfer: _TransferState
    newer_job: bool


class _Entry(NamedTuple):
    snapshot: _Snapshot
    position: int


class RecentTransferEvidence(MutableMapping[str, _Snapshot]):
    """Index snapshots by their canonical file and root; snapshots are immutable."""

    def __init__(self) -> None:
        self._entries: dict[str, _Entry] = {}
        self._keys_by_root: dict[str, set[str]] = {}
        self._position = 0

    def __getitem__(self, key: str) -> _Snapshot:
        return self._entries[key].snapshot

    def __iter__(self) -> Iterator[str]:
        return iter(self._entries)

    def __len__(self) -> int:
        return len(self._entries)

    def __setitem__(self, key: str, snapshot: _Snapshot) -> None:
        previous = self._entries.get(key)
        if previous is None:
            position = self._position
            self._position += 1
        else:
            position = previous.position
            if previous.snapshot.root_file_id != snapshot.root_file_id:
                self._forget_root_key(previous.snapshot.root_file_id, key)
        self._entries[key] = _Entry(snapshot, position)
        self._keys_by_root.setdefault(snapshot.root_file_id, set()).add(key)

    def __delitem__(self, key: str) -> None:
        snapshot = self._entries.pop(key).snapshot
        self._forget_root_key(snapshot.root_file_id, key)

    def clear(self) -> None:
        self._entries.clear()
        self._keys_by_root.clear()
        self._position = 0

    def _forget_root_key(self, root_file_id: str, key: str) -> None:
        keys = self._keys_by_root[root_file_id]
        keys.remove(key)
        if not keys:
            del self._keys_by_root[root_file_id]

    def root_ids(self) -> Set[str]:
        return self._keys_by_root.keys()

    def dispute_fresh_zero(self, root_id: str, root: SystemFile, *, active: bool) -> bool:
        """A new parsed zero can reset credit even when the payload stat is unchanged."""
        changed = False
        directories: dict[int, dict[str, SystemFile | None]] = {}
        for key in self._keys_by_root.get(root_id, ()):
            snapshot = self[key]
            stage = snapshot.stage_checkpoint
            if stage is None or stage.disputed or stage.initial_active is None or not snapshot.size_local:
                continue
            original = stage.initial_active if active else stage.initial_leaf
            if original is None or (not active and original is stage.initial_active):
                continue
            path, _ = snapshot_file_path(key)
            if not path:
                continue
            leaf = root
            for name in path.replace("\\", "/").split("/")[1:]:
                if id(leaf) not in directories:
                    directories[id(leaf)] = children_by_identity(leaf)
                leaf = directories[id(leaf)].get(name)
                if leaf is None:
                    break
            if leaf is not None and leaf is not original and leaf.status_sidecar_ready and leaf.size == 0:
                self[key] = replace(snapshot, stage_checkpoint=stage._replace(disputed=True))
                changed = True
        return changed

    def refreshed_local_zeros(self, previous: SourceBuckets, incoming: SourceBuckets) -> set[str]:
        return {
            key for pair, roots in incoming.items() for key in roots.keys() & self._keys_by_root.keys()
            if previous.get(pair, {}).get(key) is not roots[key]
            and self.dispute_fresh_zero(key, roots[key], active=False)
        }

    def has_candidate(self, file_id: str, root_aliases: tuple[str, ...]) -> bool:
        """Check all key sources in find_snapshot without deciding scope or uniqueness."""
        if file_id in self._entries:
            return True
        for alias in root_aliases:
            if alias in self._entries or alias in self._keys_by_root:
                return True
        return False

    def iter_root_keys(self, root_ids: Iterable[str]) -> Iterator[str]:
        for root_id in dict.fromkeys(root_ids):
            yield from self._keys_by_root.get(root_id, ())

    def copy_for_roots(self, root_ids: Set[str]) -> RecentTransferEvidence:
        keys = set(self.iter_root_keys(root_ids)) | (self._entries.keys() & root_ids)
        partial = RecentTransferEvidence()
        for key in sorted(keys, key=lambda key: self._entries[key].position):
            partial[key] = self[key]
        return partial

    def evict_root(self, root_file_id: str) -> None:
        for key in tuple(self._keys_by_root.get(root_file_id, ())):
            del self[key]

    def resolve(self, file_id: str, root_file_id: str | None, *, root_aliases: tuple[str, ...] | None = None) -> _Lookup:
        key, snapshot = find_snapshot(self, file_id, root_file_id, root_aliases=root_aliases)
        if snapshot is None or not _FileScope.of(file_id, root_file_id).contains(key, snapshot, job_scoped=False):
            return None, None
        return bind_snapshot(self, key, file_id, root_file_id)

    def resolve_for_job(
            self, file_id: str, root_file_id: str | None, job_id: int | None,
            job_type: TransferKind | str | None, revoked: _RevokedJobs,
    ) -> _Lookup:
        if not self:
            return None, None
        normalized_type = _job_type(job_type)
        if type(job_id) is not int or not isinstance(normalized_type, str) or not normalized_type:
            return self.resolve(file_id, root_file_id)
        identity = job_id, normalized_type
        if _revoked(revoked, identity, file_id, root_file_id):
            return None, None
        aliases = (*snapshot_root_aliases(root_file_id), *snapshot_root_aliases(file_id))
        scope = _FileScope.of(file_id, root_file_id)

        def candidates() -> Iterator[tuple[str, _Snapshot]]:
            for key in chain((file_id,), (key for key in self.iter_root_keys(aliases) if key != file_id)):
                snapshot = self.get(key)
                if (snapshot is not None and snapshot_matches_job(snapshot, *identity)
                        and not _revoked(revoked, identity, snapshot.root_file_id)
                        and scope.contains(key, snapshot, job_scoped=True)):
                    yield key, snapshot

        key = select_recent_snapshot_key(candidates(), file_id, insertion_order=lambda key: self._entries[key].position)
        if key is not None:
            # Promoting a root alias must not make a nested file its own owner.
            owner = file_id if scope.pair is not None and scope.path == scope.root_path else root_file_id
            return bind_snapshot(self, key, file_id, owner)
        if scope.pair is not None:
            return None, None
        key, snapshot = find_snapshot(self, file_id, root_file_id)
        if snapshot is None or not scope.contains(key, snapshot, job_scoped=True):
            return None, None
        if snapshot_matches_job(snapshot, *identity) and _revoked(revoked, identity, snapshot.root_file_id):
            return None, None
        return bind_snapshot(self, key, file_id, root_file_id)

    def record(
            self, file_id: str, root_file_id: str, state: _TransferState, raw: _TransferState | None,
            job_id: int | None, job_type: str | None, revoked: _RevokedJobs, *,
            merge_matching_subset_floor: bool, resolve_root_alias: bool, source: SourceVersion | None = None,
            stage_checkpoint: MirrorCheckpoint | None = None,
    ) -> _Snapshot | None:
        if state.size_local is None or _revoked(revoked, (job_id, job_type), root_file_id):
            return None
        subset_local = raw.size_local if raw is not None else None
        if merge_matching_subset_floor and subset_local != 0:
            if resolve_root_alias:
                _, previous = self.resolve(file_id, root_file_id)
            else:
                # Nested counters are independent of their root's subset.
                previous = self.get(file_id)
            if previous is not None and snapshot_matches_job(previous, job_id, job_type) and previous.subset_size_local is not None:
                subset_local = max(subset_local or 0, previous.subset_size_local)
        if source is None:
            prior = self.get(file_id)
            if prior is not None and prior.root_file_id == root_file_id and snapshot_matches_job(prior, job_id, job_type):
                source = prior.source
        snapshot = _Snapshot(
            root_file_id, state.size_local, normalize_download_progress(state.percent_local), state.speed, state.eta,
            job_id, job_type, subset_local, raw.size_remote if raw is not None else None, time.monotonic_ns(), source, raw,
            stage_checkpoint=stage_checkpoint,
        )
        self[file_id] = snapshot
        return snapshot

    def reuse(
            self, file_id: str, root_file_id: str, remote_size: int | None,
            observation: LiveTransferObservation | None, revoked: _RevokedJobs, *,
            status_for: Callable[[str], TransferStatus | None],
            is_stopped: Callable[[str, TransferStatus | None], bool],
            parse_transfer: Callable[[object], _TransferState],
            scan_caught_up: Callable[[int], bool], local_progress_bytes: Callable[[], int],
            root_aliases: tuple[str, ...] | None = None,
    ) -> RecentTransferReuse | None:
        job_id = observation.status.id if observation is not None else None
        job_type = observation.status.type if observation is not None else None
        if observation is None:
            _, snapshot = self.resolve(file_id, root_file_id, root_aliases=root_aliases)
        else:
            _, snapshot = self.resolve_for_job(file_id, root_file_id, job_id, job_type, revoked)
            if snapshot is None:
                # A definite replacement still fences an exact stale row.
                exact = self.get(file_id)
                if (exact is not None and not snapshot_matches_job(exact, job_id, _job_type(job_type))
                        and _FileScope.of(file_id, root_file_id).contains(file_id, exact, job_scoped=True)):
                    snapshot = exact
        if snapshot is None:
            return None
        identity = snapshot.lftp_job_id, snapshot.lftp_job_type
        current = status_for(snapshot.root_file_id)
        if current is None and observation is not None:
            current = observation.status
        if (_revoked(revoked, identity, file_id, root_file_id, snapshot.root_file_id)
                or is_stopped(snapshot.root_file_id, current)):
            self.pop(file_id, None)
            return None
        newer = False
        if current is not None:
            if job_id is None or current.id != job_id:
                return None
            if snapshot.lftp_job_type != _job_type(current.type):
                self.pop(file_id, None)
                return None
            if snapshot.lftp_job_id != job_id:
                newer = self._older_counterless(current, snapshot, observation, parse_transfer)
                if not newer:
                    self.pop(file_id, None)
                    return None
        size = snapshot.size_local
        if remote_size is None or size is None or (job_id is None and scan_caught_up(size)):
            self.pop(file_id, None)
            return None
        if job_id is not None:
            size = max(size, local_progress_bytes())
        transfer = _TransferState(size, remote_size, snapshot.percent_local, snapshot.speed, snapshot.eta)
        return RecentTransferReuse(transfer, newer)

    @staticmethod
    def _older_counterless(
            current: TransferStatus, snapshot: _Snapshot, observation: LiveTransferObservation,
            parse_transfer: Callable[[object], _TransferState],
    ) -> bool:
        if (current.state != TransferStatus.State.RUNNING or type(current.id) is not int
                or type(snapshot.lftp_job_id) is not int or snapshot.lftp_job_id <= current.id):
            return False
        try:
            raw = observation.raw if current is observation.status else parse_transfer(current.total_transfer_state)
        except (ModelError, TypeError, ValueError, AttributeError):
            return False
        return raw.size_local is None and raw.percent_local is None
