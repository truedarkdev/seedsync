"""Reconcile Local and Remote scanner authority independently of rendering."""

from collections.abc import Collection
from dataclasses import dataclass, replace

from common.exclude_patterns import filter_excluded_files
from system import SystemFile

from .authority import PairId
from .publication import JointScanPublication, ScanPublicationInput, plan_joint_scan_publication


RootKey = tuple[PairId, str]
PublishedRoot = tuple[SystemFile | None, SystemFile | None]


@dataclass(frozen=True)
class ScanSideState:
    snapshot: dict[RootKey, SystemFile]
    authority: dict[RootKey, SystemFile | None]
    incomplete: set[PairId]
    completed: set[PairId]

    @classmethod
    def observe(cls, side: ScanPublicationInput, pairs: set[PairId] | None) -> "ScanSideState":
        accumulator, result = side.accumulator, side.result
        if accumulator is not None:
            return cls(accumulator.snapshot_for_pairs(pairs), accumulator.authority_for_pairs(pairs),
                       accumulator.incomplete_pairs(), accumulator.completed_pairs())
        if result is None or bool(getattr(result, "failed", False)):
            return cls({}, {}, set(getattr(result, "scanned_path_pair_ids", {None})) if result is not None else set(), set())
        snapshot = {(file.path_pair_id, file.name): file for file in result.files
                    if pairs is None or file.path_pair_id in pairs}
        return cls(snapshot, dict(snapshot), set(getattr(result, "unknown_path_pair_ids", set())),
                   set(getattr(result, "scanned_path_pair_ids", {None})))


@dataclass(frozen=True)
class ReconciledScan:
    plan: JointScanPublication
    local_files: list[SystemFile]
    remote_files: list[SystemFile]
    unknown: set[PairId]
    touched: set[RootKey]
    local_touched: set[RootKey]
    remote_touched: set[RootKey]
    selected_pairs: set[PairId] | None = None
    local: ScanSideState | None = None
    remote: ScanSideState | None = None
    remote_before_exclusions: dict[RootKey, SystemFile] | None = None

    def disjoint_local_presence(self, adopted_pairs: Collection[PairId]) -> set[RootKey]:
        if not self.plan.partial or not self.plan.allowed or self.local is None or self.remote is None:
            return set()
        eligible_pairs = (self.local.incomplete & self.remote.completed) - self.remote.incomplete
        return {key for key in self.local_touched
                if key[0] in eligible_pairs and key[0] not in adopted_pairs and self.local.authority.get(key) is not None}


def _unknown_pairs(local: ScanSideState, remote: ScanSideState, enabled: set[PairId]) -> set[PairId]:
    return local.incomplete | remote.incomplete | (enabled - (local.completed & remote.completed))


def reconcile_scan_publication(
        reconciler: "JointScanReconciler | None", local: ScanPublicationInput, remote: ScanPublicationInput,
        enabled_pairs: set[PairId], excludes: str, *, authoritative: bool, first_published: bool, pair_delta: bool,
) -> ReconciledScan:
    """Choose one reconciliation pass from the drain's joined coverage and change scope."""
    progressive = reconciler is not None
    if not progressive or authoritative and local.result is None and remote.result is None:
        plan = plan_joint_scan_publication(
            local, remote, progressive=progressive, authoritative=authoritative, first_published=first_published,
            unknown_pairs=set(), selected_final_pairs=None, changed_roots=False, has_roots=False,
        )
        return ReconciledScan(plan, [], [], set(), set(), set(), set())

    assert reconciler is not None
    local_touched = local.touched_keys()
    remote_touched = remote.touched_keys()
    touched = local_touched | remote_touched
    final_pairs = local.final_event_pairs | remote.final_event_pairs
    requested = set(final_pairs) if authoritative and pair_delta and len(final_pairs) == 1 else None
    touched_pairs = {pair_id for pair_id, _ in touched}
    standing_final = local.final and remote.final
    selected = requested if standing_final and requested is not None and touched_pairs <= requested else None
    # On a partial tick keep the complete event's source and both halves of
    # any peer's presence delta. A whole final must read every enabled pair.
    read_pairs = requested | touched_pairs if requested is not None and not standing_final else selected
    local_state = ScanSideState.observe(local, read_pairs)
    remote_state = ScanSideState.observe(remote, read_pairs)
    unknown = _unknown_pairs(local_state, remote_state, enabled_pairs)
    plan = plan_joint_scan_publication(
        local, remote, progressive=True, authoritative=authoritative, first_published=first_published,
        unknown_pairs=unknown, selected_final_pairs=selected, changed_roots=bool(touched), has_roots=True,
    )
    if not plan.final:
        selected = None
    remote_before_exclusions = remote_state.snapshot
    remote_state, excluded = filter_remote_roots(remote_state, excludes)
    joint_final = plan.final and plan.required
    local_files, remote_files, unknown = reconciler.reconcile(
        local_state, remote_state, enabled_pairs, touched_keys=None if joint_final else touched,
        completed_pairs=selected, remote_excluded=excluded,
    )
    if not local_files and not remote_files and (plan.first_partial or plan.partial):
        plan = replace(plan, first_partial=False, partial=False, allowed=False)
    return ReconciledScan(plan, local_files, remote_files, unknown, touched, local_touched, remote_touched,
                          selected, local_state, remote_state, remote_before_exclusions)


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

        return local_files, remote_files, _unknown_pairs(local, remote, enabled_pairs)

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
