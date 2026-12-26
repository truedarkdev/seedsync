"""Committed download rows for concurrent readers. Only the model writer publishes."""

from __future__ import annotations

from bisect import bisect_left, bisect_right
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Iterable, Iterator, Mapping

from .download_summary import ModelSummaryRoot
from .file import ModelFile
from .file_record import capture_model_file_record


@dataclass(frozen=True, slots=True)
class DownloadRow:
    """One detached tree per structural change. Counters share it between revisions."""

    _published: ModelFile
    _tree: ModelFile = field(repr=False)
    child_count: int
    summary: ModelSummaryRoot

    @classmethod
    def capture(cls, source: ModelFile, published: ModelFile, previous: DownloadRow | None = None) -> DownloadRow:
        tree = previous._tree if previous is not None else source.detached_snapshot()
        return cls(published, tree, tree.child_count, ModelSummaryRoot.capture(source, published))

    def detached_file(self) -> ModelFile:
        file = self._tree.detached_snapshot()
        file.state = self._published.state
        file.final_move_pending = self.summary.final_move_pending
        file.final_move_active = self.summary.final_move_active
        file.download_progress = self._published.download_progress
        file.transferred_size = self._published.transferred_size
        file.downloading_speed = self._published.downloading_speed
        file.eta = self._published.eta
        return file

    def children(self, segments: list[str], parent_id: str) -> Iterator[ModelFile] | None:
        parent = self._tree
        for segment in segments:
            child = next((node for node in parent.iter_children() if node.name == segment), None)
            if child is None:
                return None
            parent = child
        return parent.iter_children() if parent.file_id == parent_id else None

    def record(self) -> dict[str, object]:
        row = capture_model_file_record(self._published)
        # Startup Queue replaces the job counters, not the structural display fields.
        row.update(display_size_total=self.summary.display_size_total,
                   display_transferred_size=self.summary.display_transferred_size,
                   final_move_pending=self.summary.final_move_pending, children=[], child_count=self.child_count,
                   has_children=self.child_count > 0)
        return row

    def corresponds_to(self, published: ModelFile | None) -> bool:
        return published is self._published


# Only the bucket containing the changed file is copied. A counter update
# never sorts the directory or copies the complete library.
_BUCKETS = 32
_EMPTY: Mapping[str, DownloadRow] = MappingProxyType({})


@dataclass(frozen=True, slots=True)
class DownloadScope:
    version: int = 0
    keys: tuple[str, ...] = ()
    _rows: tuple[Mapping[str, DownloadRow], ...] = (_EMPTY,) * _BUCKETS

    @classmethod
    def capture(cls, version: int, rows: Mapping[str, DownloadRow]) -> DownloadScope:
        buckets: list[dict[str, DownloadRow]] = [{} for _ in range(_BUCKETS)]
        for key, row in rows.items():
            buckets[hash(key) % _BUCKETS][key] = row
        return cls(version, tuple(sorted(rows)), tuple(MappingProxyType(bucket) for bucket in buckets))

    def get(self, key: str) -> DownloadRow | None:
        return self._rows[hash(key) % _BUCKETS].get(key)

    def rows(self) -> Iterator[DownloadRow]:
        for key in self.keys:
            yield self._rows[hash(key) % _BUCKETS][key]

    def page(self, after: str | None, limit: int) -> tuple[list[dict[str, object]], str | None]:
        start = bisect_right(self.keys, after) if after is not None else 0
        keys = self.keys[start:start + max(limit, 0)]
        successor = keys[-1] if keys and start + len(keys) < len(self.keys) else None
        return [self._rows[hash(key) % _BUCKETS][key].record() for key in keys], successor

    def apply(self, key: str, row: DownloadRow | None, version: int) -> DownloadScope:
        index = hash(key) % _BUCKETS
        bucket = dict(self._rows[index])
        keys = self.keys
        if row is None:
            if key in bucket:
                position = bisect_left(keys, key)
                keys = keys[:position] + keys[position + 1:]
                del bucket[key]
        else:
            if key not in bucket:
                position = bisect_left(keys, key)
                keys = keys[:position] + (key,) + keys[position:]
            bucket[key] = row
        return DownloadScope(version, keys, self._rows[:index] + (MappingProxyType(bucket),) + self._rows[index + 1:])


_EMPTY_SCOPE = DownloadScope()


@dataclass(frozen=True, slots=True)
class DownloadSnapshot:
    version: int
    _scopes: Mapping[str | None, DownloadScope] = field(repr=False)

    @classmethod
    def capture(cls, version: int, versions: Mapping[str | None, int],
                files: Iterable[tuple[ModelFile, ModelFile]]) -> DownloadSnapshot:
        groups: dict[str | None, dict[str, DownloadRow]] = {}
        for file, published in files:
            groups.setdefault(file.path_pair_id, {})[file.file_id] = DownloadRow.capture(file, published)
        scopes = {pair: DownloadScope.capture(number, groups.get(pair, {})) for pair, number in versions.items()}
        return cls(version, MappingProxyType(scopes))

    def scope(self, pair: str | None) -> DownloadScope:
        return self._scopes.get(pair, _EMPTY_SCOPE)

    def rows(self) -> Iterator[DownloadRow]:
        for scope in self._scopes.values():
            yield from scope.rows()

    def summaries(self) -> Iterator[ModelSummaryRoot]:
        return (row.summary for row in self.rows())

    def lookup(self, pair: str | None, key: str) -> DownloadRow | None:
        if (row := self.scope(pair).get(key)) is not None:
            return row
        # The legacy API also accepts a unique root name. An exact identity
        # in another pair takes precedence over that compatibility lookup.
        found = None
        for other, scope in self._scopes.items():
            if scope.get(key) is not None:
                return None
            if (other_row := scope.get(ModelFile.build_file_id(key, other))) is not None:
                if pair != other:
                    return None
                found = other_row
        return found

    def apply(self, file: ModelFile, published: ModelFile | None, version: int, scope_version: int, *,
              structural: bool = True) -> DownloadSnapshot:
        pair = file.path_pair_id
        previous = None if structural else self.scope(pair).get(file.file_id)
        row = DownloadRow.capture(file, published, previous) if published is not None else None
        scopes = dict(self._scopes)
        scopes[pair] = self.scope(pair).apply(file.file_id, row, scope_version)
        return DownloadSnapshot(version, MappingProxyType(scopes))
