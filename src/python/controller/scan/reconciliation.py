"""Reconcile Local and Remote scanner authority independently of rendering."""

from dataclasses import dataclass, replace

from common.exclude_patterns import filter_excluded_files
from system import SystemFile

from .authority import PairId


RootKey = tuple[PairId, str]
PublishedRoot = tuple[SystemFile | None, SystemFile | None]


@dataclass(frozen=True)
class ScanSideState:
    snapshot: dict[RootKey, SystemFile]
    authority: dict[RootKey, SystemFile | None]
    incomplete: set[PairId]
    completed: set[PairId]


class JointScanReconciler:
    """Keep the last proved Local and Remote halves of each published root."""

    def __init__(self) -> None:
        self.__published: dict[PairId, dict[str, PublishedRoot]] = {}

    def reconcile(
        self,
        local: ScanSideState,
        remote: ScanSideState,
        enabled_pairs: set[PairId],
        *,
        touched_keys: set[RootKey] | None = None,
        completed_pairs: set[PairId] | None = None,
        remote_excluded: set[RootKey] | None = None,
    ) -> tuple[list[SystemFile], list[SystemFile], set[PairId]]:
        """Publish the touched roots, selected pair buckets, or whole view."""
        if touched_keys is not None:
            keys = touched_keys
        else:
            pairs = self.__published if completed_pairs is None else completed_pairs
            keys = {(pair_id, name) for pair_id in pairs for name in self.__published.get(pair_id, ())}
            keys.update(local.snapshot, remote.snapshot, local.authority, remote.authority)

        local_files: list[SystemFile] = []
        remote_files: list[SystemFile] = []
        for key in keys:
            pair_id, name = key
            if pair_id not in enabled_pairs:
                continue
            bucket = self.__published.get(pair_id)
            published = bucket.get(name) if bucket is not None else None
            local_known = key in local.authority or pair_id in local.completed
            remote_known = key in remote.authority or pair_id in remote.completed
            local_file = local.authority.get(key)
            if remote_excluded and key in remote_excluded:
                new = (local.authority.get(key, local.snapshot.get(key)), None)
            elif local_known and remote_known:
                new = (local_file, remote.authority.get(key))
            elif local_known and published is not None and local_file is not None:
                # Local may refresh a known root while Remote is unavailable.
                new = (local_file, published[1])
            else:
                new = published

            if new is not None and new is not published:
                if new[0] is None and new[1] is None:
                    if bucket is not None:
                        bucket.pop(name, None)
                    new = None
                elif bucket is None:
                    self.__published[pair_id] = {name: new}
                else:
                    bucket[name] = new
            if new is not None:
                local_file, remote_file = new
                if local_file is not None:
                    local_files.append(local_file)
                if remote_file is not None:
                    remote_files.append(remote_file)

        unknown = local.incomplete | remote.incomplete | (enabled_pairs - (local.completed & remote.completed))
        return local_files, remote_files, unknown

    def prune_confirmed_local_deletion(
        self, pair_id: PairId, root_name: str, relative_path: tuple[str, ...],
    ) -> None:
        """Apply one confirmed deletion to Local while preserving Remote."""
        bucket = self.__published.get(pair_id)
        if bucket is None or root_name not in bucket:
            return
        local, remote = bucket[root_name]
        if local is None:
            return
        updated = local.without_confirmed_path(relative_path)
        if updated is None and remote is None:
            bucket.pop(root_name)
            if not bucket:
                self.__published.pop(pair_id)
        else:
            bucket[root_name] = (updated, remote)


def filter_remote_roots(
    remote: ScanSideState, exclude_patterns: str,
) -> tuple[ScanSideState, set[RootKey]]:
    """Apply configured exclusions while retaining explicit Remote absences."""
    if not exclude_patterns:
        return remote, set()
    snapshot: dict[RootKey, SystemFile] = {}
    authority: dict[RootKey, SystemFile | None] = {}
    excluded: set[RootKey] = set()
    for key in set(remote.snapshot) | set(remote.authority):
        raw_file = remote.snapshot.get(key)
        authority_file = remote.authority.get(key)
        candidate = raw_file if raw_file is not None else authority_file
        filtered = filter_excluded_files([candidate], exclude_patterns) if candidate is not None else []
        if filtered:
            if raw_file is not None:
                snapshot[key] = filtered[0]
            if authority_file is not None:
                authority[key] = filtered[0]
        elif candidate is not None:
            excluded.add(key)
        if authority_file is None and key in remote.authority:
            authority[key] = None
    return replace(remote, snapshot=snapshot, authority=authority), excluded
