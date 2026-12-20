"""Reconcile Local and Remote scanner authority independently of rendering."""

from collections.abc import Callable, Collection, Iterator
from dataclasses import dataclass, replace

from common.exclude_patterns import filter_excluded_files
from system import SystemFile

from .authority import PairId, ScanSide
from .contract import InventoryChange
from .intake import ScannerDrain
from .inventory import Inventory, RootKey as RootKey
from .publication import JointScanPublication, ScanPublicationInput, plan_joint_scan_publication
from .source_settlement import PairSourceAdoption, completed_pair_sources


@dataclass(frozen=True)
class ScanSideState:
    snapshot: dict[RootKey, SystemFile]
    authority: dict[RootKey, SystemFile | None]
    incomplete: set[PairId]
    completed: set[PairId]

    @classmethod
    def observe(cls, side: ScanPublicationInput, pairs: set[PairId] | None, keys: set[RootKey] | None = None) -> "ScanSideState":
        accumulator, result = side.accumulator, side.result
        if accumulator is not None:
            if keys is not None:
                snapshot, authority = accumulator.select_roots(keys)
                return cls(snapshot, authority, accumulator.incomplete_pairs(), accumulator.completed_pairs())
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
    standing_remote_incomplete: set[PairId] | None = None

    @property
    def remote_incomplete(self) -> set[PairId] | None:
        return self.remote.incomplete if self.remote is not None else self.standing_remote_incomplete

    def disjoint_local_presence(self, adopted_pairs: Collection[PairId]) -> set[RootKey]:
        if not self.plan.partial or not self.plan.allowed or self.local is None or self.remote is None:
            return set()
        eligible_pairs = (self.local.incomplete & self.remote.completed) - self.remote.incomplete
        return {key for key in self.local_touched
                if key[0] in eligible_pairs and key[0] not in adopted_pairs and self.local.authority.get(key) is not None}


@dataclass(frozen=True, slots=True)
class PairSourceChange:
    pair_id: PairId
    local: list[SystemFile] | None
    remote: list[SystemFile] | None
    unknown_local: set[PairId] | None
    adoption: PairSourceAdoption | None = None


@dataclass(frozen=True, slots=True)
class SourceReconciliationPlan:
    completed: tuple[PairSourceChange, ...] = ()
    scoped: PairSourceChange | None = None
    whole: bool = False
    first_published: bool = False
    authoritative: bool = False
    completed_inventory: frozenset[PairId] = frozenset()

    def pair_changes(self, scoped_rendered: bool) -> tuple[PairSourceChange, ...]:
        if self.scoped is not None and not scoped_rendered:
            return (self.scoped,)
        return self.completed

    def pending_inventory(self, snapshot: object) -> set[PairId]:
        by_pair = snapshot[1] if isinstance(snapshot, tuple) and len(snapshot) == 2 and isinstance(snapshot[1], dict) else {}
        return {pair for pair in self.completed_inventory if getattr(by_pair.get(pair), "state", None) != "up_to_date"}


@dataclass(frozen=True, slots=True)
class ReconciliationIntake:
    """Bind one drained wave to its standing authority before reconciliation."""

    local: ScanPublicationInput
    remote: ScanPublicationInput
    reconciler: "JointScanReconciler | None"
    authoritative: bool
    first_published: bool

    @classmethod
    def observe(
            cls, drain: ScannerDrain, local_evidence: object, remote_evidence: object, *,
            prior_reconciler: object, progressive: bool, authoritative: bool, first_published: bool,
            session_replaced: bool,
    ) -> "ReconciliationIntake":
        progressive = progressive or bool(getattr(drain.local, "is_progress", False)) or bool(
            getattr(drain.remote, "is_progress", False),
        )
        reconciler = None
        if progressive:
            reconciler = prior_reconciler if isinstance(prior_reconciler, JointScanReconciler) else JointScanReconciler()
        return cls(
            ScanPublicationInput.observe(drain.local, local_evidence, progressive=progressive),
            ScanPublicationInput.observe(drain.remote, remote_evidence, progressive=progressive),
            reconciler, authoritative and not session_replaced, first_published and not session_replaced,
        )

    @property
    def progressive(self) -> bool:
        return self.reconciler is not None

    def changed_source_keys(self) -> Iterator[set[RootKey]]:
        if self.progressive:
            for side in (self.local, self.remote):
                if side.result is not None and side.accumulator is not None:
                    change = getattr(side.result, "change", None)
                    if isinstance(change, InventoryChange):
                        yield set(change.committed)
                    else:
                        yield side.accumulator.committed_changed_keys()

    def reconcile(
            self, enabled_pairs: set[PairId], read_excludes: Callable[[], str], *, pair_delta: bool,
    ) -> ReconciledScan:
        arrived = self.local.result is not None or self.remote.result is not None
        excludes = read_excludes() if self.progressive and arrived else ""
        return reconcile_scan_publication(
            self.reconciler, self.local, self.remote, enabled_pairs or {None}, excludes,
            authoritative=self.authoritative, first_published=self.first_published, pair_delta=pair_delta,
        )

    def source_plan(
            self, scan: ReconciledScan, *, waiting: bool, replace_completed: bool,
            read_session: Callable[[ScanSide], str | None], read_unknown: Callable[[], Collection[PairId]] | None,
    ) -> SourceReconciliationPlan:
        if not self.progressive:
            return SourceReconciliationPlan()
        plan = scan.plan
        ready = plan.allowed and not waiting
        if not plan.final:
            completed = []
            if replace_completed:
                local = completed_pair_sources(self.local.result, self.local.accumulator, read_session("local")) \
                    if read_unknown is not None else {}
                unknown = set(read_unknown()) - (local.keys() - scan.unknown) if local and read_unknown is not None else None
                remote = completed_pair_sources(self.remote.result, self.remote.accumulator, read_session("remote"))
                for pair_id in local.keys() | remote.keys():
                    local_source, remote_source = local.get(pair_id), remote.get(pair_id)
                    completed.append(PairSourceChange(
                        pair_id, local_source.roots if local_source is not None else None,
                        remote_source.roots if remote_source is not None else None,
                        unknown if local_source is not None else None,
                        PairSourceAdoption(local_source.token if local_source is not None else None,
                                           remote_source.token if remote_source is not None else None),
                    ))
            return SourceReconciliationPlan(completed=tuple(completed), first_published=ready and plan.first_partial)
        if not ready:
            return SourceReconciliationPlan(first_published=True, authoritative=True)
        if scan.selected_pairs:
            pair_id, = scan.selected_pairs
            scoped = PairSourceChange(
                pair_id, [file for file in scan.local_files if file.path_pair_id == pair_id],
                [file for file in scan.remote_files if file.path_pair_id == pair_id], scan.unknown,
            )
            return SourceReconciliationPlan(scoped=scoped, first_published=True, authoritative=True)
        # A Remote-only final can settle inventory against standing Local coverage.
        completed_inventory = self.local.accumulator.completed_pairs() if self.local.accumulator is not None else \
            getattr(self.local.result, "completed_path_pair_ids", ())
        return SourceReconciliationPlan(whole=True, first_published=True, authoritative=True,
                                        completed_inventory=frozenset(completed_inventory))

    def reconciled_pairs(
            self, previous_local: Collection[PairId], previous_remote: Collection[PairId], *,
            local_replaced: bool, remote_replaced: bool,
    ) -> tuple[set[PairId] | None, set[PairId] | None]:
        return (
            self.local.reconciled_pairs(previous_local, progressive=self.progressive, session_changed=local_replaced),
            self.remote.reconciled_pairs(previous_remote, progressive=self.progressive, session_changed=remote_replaced),
        )


def _unknown_pairs(local: ScanSideState, remote: ScanSideState, enabled: set[PairId]) -> set[PairId]:
    return local.incomplete | remote.incomplete | (enabled - (local.completed & remote.completed))


def reconcile_scan_publication(
        reconciler: "JointScanReconciler | None", local: ScanPublicationInput, remote: ScanPublicationInput,
        enabled_pairs: set[PairId], excludes: str, *, authoritative: bool, first_published: bool, pair_delta: bool,
) -> ReconciledScan:
    """Choose one reconciliation pass from the drain's joined coverage and change scope."""
    progressive = reconciler is not None
    if not progressive or (local.result is None and remote.result is None):
        # A waiting pair can keep the joint scan incomplete for hours.
        # Preserve its coverage fences without treating standing trees as a
        # new observation on every progress tick.
        unknown: set[PairId] = set()
        incomplete = None
        if progressive and not authoritative:
            left = ScanSideState.observe(local, None, set())
            right = ScanSideState.observe(remote, None, set())
            unknown = _unknown_pairs(left, right, enabled_pairs)
            incomplete = right.incomplete
        plan = plan_joint_scan_publication(
            local, remote, progressive=progressive, authoritative=authoritative, first_published=first_published,
            unknown_pairs=unknown, selected_final_pairs=None, changed_roots=False, has_roots=False,
        )
        return ReconciledScan(plan, [], [], unknown, set(), set(), set(), standing_remote_incomplete=incomplete)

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
    read_keys = touched if authoritative and not standing_final and not final_pairs else None
    local_state = ScanSideState.observe(local, read_pairs, read_keys)
    remote_state = ScanSideState.observe(remote, read_pairs, read_keys)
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


class JointScanReconciler(Inventory):
    """Join both sources at the inventory boundary before handing facts to consumers."""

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
            pairs = self.pairs.keys() if completed_pairs is None else completed_pairs
            keys = {(pair_id, name) for pair_id in pairs if pair_id in self.pairs for name in self.pairs[pair_id].published}
            keys.update(local.snapshot, remote.snapshot, local.authority, remote.authority)

        local_files: list[SystemFile] = []
        remote_files: list[SystemFile] = []
        for key in keys:
            pair_id, name = key
            if pair_id not in enabled_pairs:
                continue
            pair = self.pair(pair_id)
            bucket = pair.published
            published = bucket.get(name)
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
                    bucket.pop(name, None)
                    new = None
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
        pair = self.pairs.get(pair_id)
        if pair is None or root_name not in pair.published:
            return
        bucket = pair.published
        local, remote = bucket[root_name]
        if local is None:
            return
        updated = local.without_confirmed_path(relative_path)
        if updated is None and remote is None:
            bucket.pop(root_name)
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
