"""Reuse settled rows only while both scans and every presentation input agree."""

from __future__ import annotations

from collections.abc import Set
from dataclasses import dataclass
from typing import NamedTuple

from model import ModelFile
from system import SystemFile

from .child_renderer import ChildRenderer
from .rendered_lifecycle import FileLifecycleRows
from .root_render_plan import RootRenderInput
from .root_renderer import RootLocalFacts, RootRenderResult


def _snapshot(source: SystemFile) -> SystemFile:
    return source.copy(children=[_snapshot(child) for child in source.iter_children()], aggregate_size=source.size)


class LocalInput(NamedTuple):
    source: SystemFile
    downloaded: bool
    finalized: bool
    timestamp: float | None
    remote: SystemFile | None


@dataclass(frozen=True, slots=True)
class _Folder:
    inputs: LocalInput
    template: ModelFile
    children: frozenset[str]


class LocalFolderRows:
    """Private templates from the last full render. Pair candidates can read but never replace them."""

    def __init__(self) -> None:
        self._entries: dict[str, _Folder] = {}

    def fork(self) -> LocalFolderRows:
        candidate = LocalFolderRows()
        candidate._entries = self._entries
        return candidate

    def begin(self, children: ChildRenderer, lifecycle: FileLifecycleRows, active: Set[str]) -> LocalRender:
        previous, self._entries = self._entries, {}
        return LocalRender(children, lifecycle, previous, self._entries, active)


class LocalRender:
    def __init__(self, children: ChildRenderer, lifecycle: FileLifecycleRows,
                 previous: dict[str, _Folder], current: dict[str, _Folder], active: Set[str]):
        self._previous, self._current = previous, current
        self._lifecycle = lifecycle
        transfers = children.transfers
        self._dynamic = set[str]().union(
            lifecycle.stopped, lifecycle.extracted, lifecycle.extract_statuses, lifecycle.validation_statuses,
            lifecycle.move_failed, transfers.statuses, transfers.retention.stopped, transfers.retention.recent,
            transfers.retention.recent.root_ids(),
            (snapshot.root_file_id for snapshot in transfers.retention.stopped.values()),
        )
        self._changed_children = self._dynamic.union(
            lifecycle.finalized, lifecycle.downloaded or (), transfers.timestamps, active,
        )
        self.reused = 0

    def inputs(self, selected: RootRenderInput, facts: RootLocalFacts) -> LocalInput | None:
        key, remote, local, status = selected
        if (status is not None or local is None or local is not facts.scanned
                or local.path_pair_id is None or not local.is_dir or not local.has_children
                or local.is_staging or local.has_staging_origin or local.has_staging_collision
                or facts.stopped or facts.active or facts.child_owned
                or key in self._dynamic or local.name in self._dynamic):
            return None
        # A pair refresh prevents proving an absence. It cannot change a
        # present, settled Final row with identical scan and lifecycle inputs.
        # Only read a previous template here. Paired roots still render their
        # current coverage and completion independently of the child rows.
        if facts.unknown and (key not in self._previous or local.scan_incomplete
                              or facts.published is not None or not self._previous[key].template.local_present):
            return None
        if remote is not None and (
                not remote.is_dir or remote.path_pair_id != local.path_pair_id
                or remote.scan_incomplete or local.scan_incomplete or facts.published is not None):
            return None
        return LocalInput(local, key in (facts.downloaded or ()), key in self._lifecycle.finalized,
                          self._lifecycle.downloaded_timestamps.get(key), remote)

    def restore(self, key: str, inputs: LocalInput) -> tuple[ModelFile, set[str]] | None:
        cached = self._previous.get(key)
        if cached is None or not cached.children.isdisjoint(self._changed_children):
            return None
        try:
            if cached.inputs != inputs:
                return None
            row = cached.template.detached_snapshot()
        except RecursionError:
            return None
        self._current[key] = cached
        if inputs.remote is None:
            self.reused += 1
        return row, set(cached.children)

    def remember(self, key: str, inputs: LocalInput, result: RootRenderResult) -> None:
        # Never reuse progress or a placement decision. Lifecycle and coverage
        # of a transfer must still pass through the normal gate on every build.
        if key in self._current or inputs.source.path_pair_id in self._lifecycle.unknown_pairs:
            return
        if (result.local_origin != "final" or result.transfer.displayed is not None
                or result.retain_independent_stage or result.row.is_stoppable
                or result.row.state not in (ModelFile.State.DEFAULT, ModelFile.State.DOWNLOADED)):
            return
        if inputs.remote is not None and (
                not result.row.complete_local_coverage or result.row.state != ModelFile.State.DOWNLOADED):
            return
        ids = frozenset(result.seen_file_ids)
        if ids and ids.isdisjoint(self._changed_children):
            try:
                captured = inputs._replace(
                    source=_snapshot(inputs.source),
                    remote=_snapshot(inputs.remote) if inputs.remote is not None else None,
                )
                self._current[key] = _Folder(captured, result.row.detached_snapshot(), ids)
            except RecursionError:
                # Deep trees remain supported by the iterative renderer.
                return
