"""Reuse a settled Local folder only while its scan and every presentation input agree."""

from __future__ import annotations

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

    def begin(self, children: ChildRenderer, lifecycle: FileLifecycleRows) -> LocalRender:
        previous, self._entries = self._entries, {}
        return LocalRender(children, lifecycle, previous, self._entries)


class LocalRender:
    def __init__(self, children: ChildRenderer, lifecycle: FileLifecycleRows,
                 previous: dict[str, _Folder], current: dict[str, _Folder]):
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
            lifecycle.finalized, lifecycle.downloaded or (), transfers.timestamps,
        )
        self.reused = 0

    def inputs(self, selected: RootRenderInput, facts: RootLocalFacts) -> LocalInput | None:
        key, remote, local, status = selected
        if (remote is not None or status is not None or local is None or local is not facts.scanned
                or local.path_pair_id is None or not local.is_dir or not local.has_children
                or local.is_staging or local.has_staging_origin or local.has_staging_collision
                or facts.stopped or facts.active or facts.child_owned or facts.unknown
                or key in self._dynamic or local.name in self._dynamic):
            return None
        return LocalInput(local, key in (facts.downloaded or ()), key in self._lifecycle.finalized,
                          self._lifecycle.downloaded_timestamps.get(key))

    def restore(self, key: str, inputs: LocalInput) -> tuple[ModelFile, set[str]] | None:
        cached = self._previous.get(key)
        if cached is None or not cached.children.isdisjoint(self._changed_children) or cached.inputs != inputs:
            return None
        self._current[key] = cached
        self.reused += 1
        return cached.template.detached_snapshot(), set(cached.children)

    def remember(self, key: str, inputs: LocalInput, result: RootRenderResult) -> None:
        # Never reuse progress or a placement decision. Lifecycle and coverage
        # of a transfer must still pass through the normal gate on every build.
        if (result.local_origin != "final" or result.transfer.displayed is not None
                or result.retain_independent_stage or result.row.is_stoppable
                or result.row.state not in (ModelFile.State.DEFAULT, ModelFile.State.DOWNLOADED)):
            return
        ids = frozenset(result.seen_file_ids)
        if ids and ids.isdisjoint(self._changed_children):
            try:
                captured = inputs._replace(source=_snapshot(inputs.source))
                self._current[key] = _Folder(captured, result.row.detached_snapshot(), ids)
            except RecursionError:
                # Deep trees remain supported by the iterative renderer.
                return
