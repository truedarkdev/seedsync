"""Reuse settled rows only while both scans and every presentation input agree."""

from __future__ import annotations

from collections.abc import Set
from dataclasses import dataclass
from typing import NamedTuple

from model import ModelFile
from system import SystemFile

from .child_renderer import ChildRenderer
from . import render_costs
from .local_render_sources import _LocalScanAuthority, _LocalScanScope, selected_local_source_current
from .local_scan_sources import LocalScanSources
from .rendered_lifecycle import FileLifecycleRows
from .root_render_plan import RootRenderInput
from .root_renderer import RootLocalFacts, RootRenderResult


def _snapshot(source: SystemFile) -> SystemFile:
    return source.copy(children=[_snapshot(child) for child in source.iter_children()], aggregate_size=source.size)


def _passive_tree(root: SystemFile) -> bool:
    """Reject gaps even in extra Local branches outside the Remote coverage walk."""
    pending = [root]
    while pending:
        node = pending.pop()
        if (node.scan_incomplete or node.name_lossy or node.is_staging or node.has_staging_origin
                or node.has_staging_collision or node.status_sidecar_ready or node.status_sidecar_coverage is not None):
            return False
        if node.has_children:
            pending.extend(node.iter_children())
    return True


class _Refresh(NamedTuple):
    session: str
    generation: int
    scope: _LocalScanScope | None
    remote_ready: bool


class LocalInput(NamedTuple):
    source: SystemFile
    downloaded: bool
    finalized: bool
    timestamp: float | None
    remote: SystemFile | None
    scoped: bool
    refresh: _Refresh | None


@dataclass(frozen=True, slots=True)
class _Folder:
    inputs: LocalInput
    template: ModelFile
    children: frozenset[str]
    markers: frozenset[tuple[str, bool, bool, float | None]]
    refresh_sources: tuple[SystemFile, SystemFile | None] | None


class LocalFolderRows:
    """Private templates from the last full render. Pair candidates can read but never replace them."""

    def __init__(self) -> None:
        self._entries: dict[str, _Folder] = {}

    def fork(self) -> LocalFolderRows:
        candidate = LocalFolderRows()
        candidate._entries = self._entries
        return candidate

    def begin(self, children: ChildRenderer, lifecycle: FileLifecycleRows, active: Set[str],
              sources: LocalScanSources, authority: _LocalScanAuthority | None) -> LocalRender:
        previous, self._entries = self._entries, {}
        return LocalRender(children, lifecycle, previous, self._entries, active, sources, authority)


class LocalRender:
    def __init__(self, children: ChildRenderer, lifecycle: FileLifecycleRows,
                 previous: dict[str, _Folder], current: dict[str, _Folder], active: Set[str],
                 sources: LocalScanSources, authority: _LocalScanAuthority | None):
        self._previous, self._current = previous, current
        self._sources, self._authority = sources, authority
        self._lifecycle = lifecycle
        transfers = children.transfers
        self._dynamic = set[str]().union(
            lifecycle.stopped, lifecycle.extracted, lifecycle.extract_statuses, lifecycle.validation_statuses,
            lifecycle.move_failed, transfers.statuses, transfers.retention.stopped, transfers.retention.recent,
            transfers.retention.recent.root_ids(),
            (snapshot.root_file_id for snapshot in transfers.retention.stopped.values()),
        )
        self._changing = self._dynamic.union(active)
        self._downloaded = lifecycle.downloaded or set()
        self._timestamps = transfers.timestamps
        self._marked = lifecycle.finalized.union(self._downloaded, self._timestamps)
        self.reused = 0
        self._costs = render_costs.current()

    def _markers(self, ids: frozenset[str]) -> frozenset[tuple[str, bool, bool, float | None]]:
        # Compare actual child membership, not just counts or the root's
        # marker. Include removals and timestamp changes on the same scan.
        return frozenset(
            (key, key in self._downloaded, key in self._lifecycle.finalized, self._timestamps.get(key))
            for key in ids.intersection(self._marked)
        )

    def inputs(self, selected: RootRenderInput, facts: RootLocalFacts) -> LocalInput | None:
        if self._costs is not None:
            self._costs.start_lookup()
        key, remote, local, status = selected
        if (status is not None or local is None or local is not facts.scanned
                or local.path_pair_id is None or not local.is_dir or not local.has_children
                or local.is_staging or local.has_staging_origin or local.has_staging_collision
                or facts.stopped or facts.active or facts.child_owned
                or key in self._dynamic or local.name in self._dynamic):
            return None
        # A pair refresh prevents proving an absence. Keep children from an
        # unresolved scan separate from both settled and root-proven rows.
        # They can only save projection work within the very same scan.
        scoped = False
        refresh = None
        if facts.unknown:
            prior = self._previous.get(key)
            if local.scan_incomplete or facts.published is not None or (prior and not prior.template.local_present):
                return None
            if prior is None or prior.inputs.scoped or prior.inputs.refresh is not None:
                authority = self._authority
                if authority is None:
                    return None
                remote_ready = local.path_pair_id in authority[2]
                scope = authority[3].get(local.path_pair_id)
                # An unfinished Remote refresh cannot establish presence or
                # absence. Keep the existing paired projection private to this
                # cut, distinct even from a ready pair without a Local token.
                if not remote_ready and (remote is None or not authority[1] or scope is not None):
                    return None
                scoped = (remote_ready and remote is not None
                          and selected_local_source_current(self._sources, key, local, authority))
                if not scoped:
                    refresh = _Refresh(authority[0], authority[1], scope, remote_ready)
        if remote is not None and (
                not remote.is_dir or remote.path_pair_id != local.path_pair_id
                or remote.scan_incomplete or local.scan_incomplete or facts.published is not None):
            return None
        return LocalInput(local, key in (facts.downloaded or ()), key in self._lifecycle.finalized,
                          self._lifecycle.downloaded_timestamps.get(key), remote, scoped, refresh)

    def restore(self, key: str, inputs: LocalInput) -> tuple[ModelFile, set[str]] | None:
        cached = self._previous.get(key)
        if cached is None:
            if self._costs is not None:
                self._costs.miss = "cold"
            return None
        if cached.inputs.refresh != inputs.refresh:
            if self._costs is not None:
                self._costs.miss = "refresh"
            return None
        if not cached.children.isdisjoint(self._changing):
            if self._costs is not None:
                self._costs.miss = "changing"
            return None
        if cached.refresh_sources is not None:
            local, remote = cached.refresh_sources
            if local is not inputs.source or remote is not inputs.remote:
                if self._costs is not None:
                    self._costs.miss = "identity"
                return None
        try:
            if cached.inputs != inputs:
                if self._costs is not None:
                    self._costs.miss = "inputs"
                return None
            if cached.markers != self._markers(cached.children):
                if self._costs is not None:
                    self._costs.miss = "markers"
                return None
            if inputs.remote is None and inputs.refresh is None:
                row = cached.template._copy_local_template()
            else:
                row = cached.template.copy_render_tree()
        except RecursionError:
            if self._costs is not None:
                self._costs.miss = "recursion"
            return None
        self._current[key] = cached
        if inputs.remote is None and inputs.refresh is None:
            self.reused += 1
            if self._costs is not None:
                self._costs.local_hit(cached.children)
        elif self._costs is not None:
            self._costs.miss = "unused"
        return row, set(cached.children)

    def _capture(self, key: str, inputs: LocalInput) -> LocalInput:
        # A new generation always renders fresh children. Only the private
        # comparison copies of unchanged scan data can survive that boundary.
        prior = self._previous.get(key)
        if inputs.refresh is not None and prior is not None and prior.refresh_sources is not None:
            local, remote = prior.refresh_sources
            if (local is inputs.source and remote is inputs.remote
                    and prior.inputs.source == local and prior.inputs.remote == remote):
                return inputs._replace(source=prior.inputs.source, remote=prior.inputs.remote)
        return inputs._replace(
            source=_snapshot(inputs.source),
            remote=_snapshot(inputs.remote) if inputs.remote is not None else None,
        )

    def remember(self, key: str, inputs: LocalInput, result: RootRenderResult) -> None:
        if self._costs is not None:
            self._costs.split("bookkeeping")
        self._remember(key, inputs, result)
        if self._costs is not None:
            self._costs.split("remember")

    def _remember(self, key: str, inputs: LocalInput, result: RootRenderResult) -> None:
        # Never reuse progress or a placement decision. Lifecycle and coverage
        # of a transfer must still pass through the normal gate on every build.
        if key in self._current or (not inputs.scoped and inputs.refresh is None
                                    and inputs.source.path_pair_id in self._lifecycle.unknown_pairs):
            return
        if (result.local_origin != "final" or result.transfer.displayed is not None
                or result.retain_independent_stage or result.row.is_stoppable
                or result.row.state not in (ModelFile.State.DEFAULT, ModelFile.State.DOWNLOADED)):
            return
        if inputs.remote is not None and (
                not result.row.complete_local_coverage or result.row.state != ModelFile.State.DOWNLOADED):
            return
        if inputs.refresh is not None and not inputs.refresh.remote_ready:
            if inputs.remote is None or not _passive_tree(inputs.source) or not _passive_tree(inputs.remote):
                return
        ids = frozenset(result.seen_file_ids)
        if ids and ids.isdisjoint(self._changing):
            markers = self._markers(ids)
            # Only paired templates rerun the root lifecycle and coverage
            # checks. Keep Local-only marked descendants on the full path.
            if markers and inputs.remote is None:
                if self._costs is not None:
                    self._costs.counts["marked_children"] += len(ids)
                return
            try:
                captured = self._capture(key, inputs)
                originals = (inputs.source, inputs.remote) if inputs.refresh is not None else None
                template = (result.row._capture_local_template() if inputs.remote is None
                            else result.row.copy_render_tree())
                if template is not None:
                    self._current[key] = _Folder(captured, template, ids, markers, originals)
            except RecursionError:
                # Deep trees remain supported by the iterative renderer.
                return
        elif self._costs is not None:
            self._costs.counts["dynamic_children"] += len(ids)
