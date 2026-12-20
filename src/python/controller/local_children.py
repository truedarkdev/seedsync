"""Reuse inert Local-only child rows across full renders, never for transfer authority."""

from __future__ import annotations

from dataclasses import dataclass

from model import ModelFile
from system import SystemFile

from .child_renderer import ChildRenderer, RenderedChildren
from .file_state_policy import LeafCompletion


def _snapshot(source: SystemFile) -> SystemFile:
    return source.copy(children=[_snapshot(child) for child in source.iter_children()], aggregate_size=source.size)


@dataclass(frozen=True, slots=True)
class _Folder:
    source: SystemFile
    template: ModelFile
    children: frozenset[str]


class LocalChildren:
    """Hold only the last full render. Cached rows are never exposed to the live model."""

    def __init__(self) -> None:
        self._entries: dict[str, _Folder] = {}

    def begin(self, renderer: ChildRenderer) -> LocalChildRender:
        previous, self._entries = self._entries, {}
        return LocalChildRender(renderer, previous, self._entries)


class LocalChildRender:
    def __init__(self, renderer: ChildRenderer, previous: dict[str, _Folder], current: dict[str, _Folder]):
        self._previous, self._current = previous, current
        markers, transfers = renderer.markers, renderer.transfers
        self._dynamic = set[str]().union(
            markers.stopped, markers.finalized, markers.downloaded or (), transfers.timestamps,
            transfers.statuses, transfers.retention.stopped, transfers.retention.recent,
        )

    def restore(self, key: str, source: SystemFile, row: ModelFile, observed: bool) -> RenderedChildren | None:
        cached = self._previous.get(key)
        if cached is None or not cached.children.isdisjoint(self._dynamic) or cached.source != source:
            return None
        # A detached copy gives every render its own descendants and parent links.
        template = cached.template.detached_snapshot()
        for child in template.iter_children():
            row.add_child(child, _verified_unique=True)
        row.is_extractable = template.is_extractable
        self._current[key] = cached
        return RenderedChildren(LeafCompletion(None, None), 0 if observed else None, set(cached.children))

    def remember(self, key: str, source: SystemFile, row: ModelFile, result: RenderedChildren) -> None:
        ids = frozenset(result.seen_file_ids)
        if ids and ids.isdisjoint(self._dynamic):
            try:
                self._current[key] = _Folder(_snapshot(source), row.detached_snapshot(), ids)
            except RecursionError:
                # Deep trees remain supported by the iterative renderer.
                return
