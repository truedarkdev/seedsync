"""Path evidence from a traversal that finished with localized access errors."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from os.path import normcase
from typing import Literal

from common import Constants
from system import SystemFile

from ..local_library_inventory import count_regular_files
from .authority import PairId, ScanSide, ScanToken


Components = tuple[str, ...]


def _key(part: str) -> str:
    return normcase(part.encode("utf-8", "surrogateescape").decode("utf-8", "replace"))


def _aliases(name: str) -> set[str]:
    temporary = name + Constants.LFTP_TEMP_FILE_SUFFIX
    return {name, temporary, name + ".lftp-pget-status", temporary + ".lftp-pget-status"}


@dataclass(frozen=True, slots=True)
class TraversalGaps:
    """Only emitted after the entire manifest has been visited, never on loss of transport."""

    final: frozenset[Components] = frozenset()
    staging: frozenset[Components] = frozenset()
    remote: frozenset[Components] = frozenset()
    deferred_moves: frozenset[str] = frozenset()

    def paths(self, side: ScanSide) -> frozenset[Components]:
        if side == "remote":
            return self.remote if not self.final and not self.staging and not self.deferred_moves else frozenset()
        return self.final | self.staging if not self.remote else frozenset()


@dataclass(frozen=True, slots=True)
class PathObservation:
    token: ScanToken
    state: Literal["present", "absent"]
    root: SystemFile | None
    entry: SystemFile | None = None


class _Gaps:
    """Component index. A covered subtree must have neither a denied ancestor nor a denied descendant."""

    def __init__(self) -> None:
        self.denied = False
        self.children: dict[str, _Gaps] = {}

    def add(self, path: Components) -> None:
        node = self
        for part in path:
            node = node.children.setdefault(_key(part), _Gaps())
        node.denied = True

    def overlaps(self, path: Components) -> bool:
        node = self
        for part in path:
            if node.denied:
                return True
            if any(_key(alias) in node.children for alias in _aliases(part) - {part}):
                return True
            child = node.children.get(_key(part))
            if child is None:
                return False
            node = child
        return True

    def partial_directory(self, name: str) -> bool:
        node = self.children.get(_key(name))
        return node is not None and not node.denied and bool(node.children)

    def project(self, current: SystemFile | None, previous: SystemFile | None) -> SystemFile | None:
        """Only borrow old observations under denied paths. Never replace them with a fake empty directory."""
        if self.denied:
            return previous.copy(incomplete=True) if previous is not None else None
        if current is None or not current.is_dir:
            return current
        retained = {_key(row.name): row for row in previous.iter_children()} if previous is not None else {}
        children: list[SystemFile] = []
        for child in current.iter_children():
            name = _key(child.name)
            gap = self.children.get(name)
            if gap is not None:
                child = gap.project(child, retained.pop(name, None))
            if child is not None:
                children.append(child)
        children.extend(row.copy(incomplete=True) for name, row in retained.items()
                        if name in self.children and self.children[name].denied)
        return current.copy(children=sorted(children, key=lambda row: row.name), incomplete=True)


@dataclass(frozen=True, slots=True)
class PartialInventory:
    pair: PairId
    side: ScanSide
    token: ScanToken
    gaps: _Gaps
    roots: dict[str, SystemFile]
    namespace: frozenset[str]
    started_at: datetime | None
    readable_totals: tuple[int, int] | None = None
    awaiting_move: bool = False

    @property
    def can_settle_inventory(self) -> bool:
        return self.readable_totals is not None or self.awaiting_move

    @classmethod
    def admit(cls, pair: PairId, side: ScanSide, token: ScanToken,
              unreadable: TraversalGaps, files: list[SystemFile], namespace: frozenset[str],
              previous: dict[str, SystemFile], protected: set[str], started_at: datetime | None = None,
              *, count_readable: bool = False) -> PartialInventory | None:
        paths = unreadable.paths(side)
        if not paths or () in paths or any(file.path_pair_id != pair for file in files):
            return None
        index = _Gaps()
        for path in paths:
            index.add(path)
        roots: dict[str, SystemFile] = {}
        unambiguous = True
        for file in files:
            if file.name in roots or file.name_lossy:
                unambiguous = False
                index.add((file.name,))
            roots[file.name] = file
        # The old manifest cannot count or authorize a placement deferred
        # to a successor, even if a newer observation released its move fence.
        # A real denial on the protected root still blocks settlement.
        if unreadable.deferred_moves:
            protected = protected | unreadable.deferred_moves
        eligible = count_readable and side == "local" and unambiguous
        awaiting_move = eligible and bool(protected) and all(
            (name in roots or name in unreadable.deferred_moves) and not index.overlaps((name,))
            for name in protected
        )
        for name in protected:
            index.add((name,))
        for name in roots.keys() | previous.keys():
            gap = index.children.get(_key(name))
            if gap is None:
                continue
            row = gap.project(roots.get(name), previous.get(name))
            if row is None:
                roots.pop(name, None)
            else:
                roots[name] = row
        # Count this traversal, never the projected rows borrowed from a prior
        # generation under denied paths. These totals convey no path authority.
        totals = count_regular_files(files) if eligible and not protected else None
        return cls(pair, side, token, index, roots, namespace, started_at, totals, awaiting_move)

    def observe(self, path: str) -> PathObservation | None:
        parts = tuple(path.split("/"))
        if any(part in ("", ".", "..") or "\\" in part or "\0" in part for part in parts) or self.gaps.overlaps(parts):
            return None
        root = self.roots.get(parts[0])
        if root is None:
            if any(_key(alias) in self.namespace for alias in _aliases(parts[0])):
                return None
            return PathObservation(self.token, "absent", None)
        current = root
        for name in parts[1:]:
            if not current.is_dir or current.name_lossy or current.has_staging_collision:
                return None
            matches = [child for child in current.iter_children() if _key(child.name) == _key(name)]
            if not matches:
                return PathObservation(self.token, "absent", root)
            if len(matches) != 1 or matches[0].name != name or matches[0].name_lossy:
                return None
            current = matches[0]
        if current.name_lossy:
            return None
        return PathObservation(self.token, "present", root, current)
