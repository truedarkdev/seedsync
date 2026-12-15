"""Bind transfer paths once per complete worker inventory."""

from __future__ import annotations

from dataclasses import dataclass
import posixpath
from typing import Iterator, Mapping, TYPE_CHECKING

from lftp import LftpJobStatus
from model import ModelFile

if TYPE_CHECKING:
    from .stop_settlement import StopSettlement


def _parents(path: str) -> Iterator[str]:
    while (parent := posixpath.dirname(path)) != path:
        yield parent
        path = parent


def _absolute(path: object) -> str | None:
    return posixpath.normpath(path) if isinstance(path, str) and posixpath.isabs(path) else None


_Pair = str | None
_RootIndex = dict[str, list[_Pair]]


class TransferRoots:
    """Resolve canonical pair membership without comparing each row to every configured pair."""

    def __init__(self, roots: Mapping[_Pair, tuple[object, object]]) -> None:
        self._remote: _RootIndex = {}
        self._stage: _RootIndex = {}
        self._pairs: dict[_Pair, tuple[str, str | None]] = {}
        self._complete = True
        for pair, (remote, stage) in roots.items():
            remote, stage = _absolute(remote), _absolute(stage)
            if remote is None:
                raise ValueError("Incomplete transfer roots")
            self._remote.setdefault(remote, []).append(pair)
            if stage is None:
                self._complete = False
            else:
                self._stage.setdefault(stage, []).append(pair)
            self._pairs[pair] = remote, stage

    @staticmethod
    def _owners(index: _RootIndex, path: str) -> list[_Pair]:
        return [pair for p in (path, *_parents(path)) for pair in index.get(p, ())]

    def match(self, file_id: object, pair: _Pair, remote: object, local: object, kind: object, state: object,
              *, unique_stage: bool) -> tuple[str, str] | None:
        if (kind not in (LftpJobStatus.Type.GET, LftpJobStatus.Type.PGET, LftpJobStatus.Type.MIRROR)
                or state not in (LftpJobStatus.State.RUNNING, LftpJobStatus.State.QUEUED)
                or (pair is not None and not isinstance(pair, str)) or pair not in self._pairs):
            return None
        path, target = _absolute(remote), _absolute(local)
        if path is None or target is None or self._owners(self._remote, path) != [pair]:
            return None
        root, stage = self._pairs[pair]
        if stage is None or posixpath.commonpath((target, stage)) != stage:
            return None
        # A child resume also needs exclusive local ownership before it can touch data.
        if unique_stage and (not self._complete or self._owners(self._stage, target) != [pair]):
            return None
        relative = posixpath.relpath(path, root)
        if file_id != ModelFile.build_file_id(relative, pair):
            return None
        return path, relative


_Key = tuple[str, str]


@dataclass(frozen=True, slots=True)
class StopCensus:
    """Index exact targets, mirror subtrees and parents with active children."""

    _pairs: frozenset[str]
    _active: frozenset[_Key]
    _mirrors: frozenset[_Key]
    _ancestors: frozenset[_Key]

    @classmethod
    def bind(cls, rows: tuple, roots: dict[str, tuple[object, object]]) -> StopCensus | None:
        try:
            inventory = TransferRoots(roots)
        except ValueError:
            return None
        active, mirrors, ancestors = set(), set(), set()
        for row in rows:
            if not isinstance(row, (tuple, list)) or len(row) != 7:
                return None
            file_id, pair, remote, local, kind, state, _correlation = row
            match = inventory.match(file_id, pair, remote, local, kind, state, unique_stage=False)
            if match is None or pair is None:
                return None
            path, _ = match
            if (pair, path) in active:
                return None
            active.add((pair, path))
            ancestors.update((pair, p) for p in _parents(path))
            if kind == LftpJobStatus.Type.MIRROR:
                mirrors.add((pair, path))
        return cls(frozenset(roots), frozenset(active), frozenset(mirrors), frozenset(ancestors))

    def proves_absence(self, target: StopSettlement) -> bool:
        pair, path = target.pair_id, _absolute(target.remote_path)
        return (pair in self._pairs and path is not None and (pair, path) not in self._active
                and (not target.is_dir or (pair, path) not in self._ancestors)
                and not any((pair, p) in self._mirrors for p in _parents(path)))
