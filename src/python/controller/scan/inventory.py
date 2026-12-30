"""SeedSync-owned filesystem evidence. Engines and presentation never write this state."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Literal, NamedTuple

from system import SystemFile

from .authority import PairId, ScanSide, bounded_generation
from .contract import ScannerResult
from .coverage import PartialInventory, _Gaps


RootKey = tuple[PairId, str]
JoinedRoot = tuple[SystemFile | None, SystemFile | None]
Coverage = Literal["unknown", "partial", "failed", "complete"]


class DirectoryRefresh(NamedTuple):
    original: SystemFile
    current: SystemFile
    started: datetime


@dataclass(slots=True)
class Generation:
    generation: int
    files: dict[str, SystemFile]
    failed: bool = False
    partial: PartialInventory | None = None
    refreshes: dict[str, DirectoryRefresh] = field(default_factory=dict)
    vanished_stage: str | None = None
    previous_gaps: _Gaps | None = None


@dataclass(slots=True)
class SourceFacts:
    """A working observation can prove presence. Only a lossless completion can replace committed roots."""

    committed: dict[str, SystemFile] = field(default_factory=dict[str, SystemFile])
    authority: dict[str, SystemFile | None] = field(default_factory=dict[str, SystemFile | None])
    fingerprints: dict[str, str] = field(default_factory=dict[str, str])
    regular: dict[str, tuple[SystemFile, str, int, datetime]] = field(
        default_factory=dict[str, tuple[SystemFile, str, int, datetime]])
    scan: Generation | None = None
    last_partial: dict[str, SystemFile] | None = None
    failure_pending: bool = False
    committed_once: bool = False
    coverage: Coverage = "unknown"

    def begin(self, generation: int) -> Generation:
        self.coverage = "partial"
        self.regular.clear()
        self.authority.clear()
        # Working roots are an overlay. A new generation need not copy every standing root.
        previous = self.scan.partial if self.scan is not None else None
        # Carry only the localized exclusion index through one Local refresh.
        gaps = previous.gaps if previous is not None and previous.side == "local" else None
        self.scan = Generation(generation, {}, previous_gaps=gaps)
        return self.scan

    def fail(self) -> None:
        self.failure_pending = True
        self.coverage = "failed"
        self.fingerprints.clear()
        self.authority.clear()
        if self.scan is not None:
            self.scan.failed = True

    def commit(self, roots: dict[str, SystemFile]) -> set[str]:
        changed = {name for name in self.committed.keys() | roots.keys()
                   if self.committed.get(name) != roots.get(name)}
        for name in self.authority.keys() - roots.keys():
            self.authority.pop(name)
        self.failure_pending = False
        self.last_partial = None
        self.committed = roots
        self.committed_once = True
        self.coverage = "complete"
        return changed

    def visible(self, name: str) -> SystemFile | None:
        scan = self.scan
        if scan is not None and not scan.failed and name in scan.files:
            return scan.files[name]
        return self.committed.get(name)


@dataclass(slots=True)
class PairInventory:
    local: SourceFacts = field(default_factory=SourceFacts)
    remote: SourceFacts = field(default_factory=SourceFacts)
    active: SourceFacts = field(default_factory=SourceFacts)
    # Retain exactly the last jointly published halves across incomplete scans.
    published: dict[str, JoinedRoot] = field(default_factory=dict[str, JoinedRoot])
    revision: int = 0

    def side(self, side: ScanSide) -> SourceFacts:
        return self.local if side == "local" else self.remote


class PairSnapshot(NamedTuple):
    revision: int
    local: Coverage
    remote: Coverage
    active: Coverage
    roots: tuple[tuple[str, JoinedRoot], ...]
    active_roots: tuple[SystemFile, ...] = ()


class Inventory:
    """Single writer in the updater. Snapshots borrow stable trees and freeze membership."""

    def __init__(self) -> None:
        self.pairs: dict[PairId, PairInventory] = {}
        self._active_session: str | None = None

    def pair(self, key: PairId) -> PairInventory:
        if key not in self.pairs:
            self.pairs[key] = PairInventory()
        return self.pairs[key]

    def snapshot(self, key: PairId) -> PairSnapshot:
        pair = self.pairs.get(key)
        if pair is None:
            return PairSnapshot(0, "unknown", "unknown", "unknown", ())
        return PairSnapshot(pair.revision, pair.local.coverage, pair.remote.coverage,
                            pair.active.coverage, tuple(pair.published.items()), tuple(pair.active.committed.values()))

    def reset(self, side: ScanSide) -> None:
        # Keep the last published projection while the replacement source is unknown.
        for pair in self.pairs.values():
            if pair.side(side).coverage != "unknown":
                pair.revision += 1
            if side == "local":
                pair.local = SourceFacts()
            else:
                pair.remote = SourceFacts()

    def replace_legacy(self, side: ScanSide, result: ScannerResult, files: Sequence[SystemFile]) -> list[SystemFile]:
        """Adapt unbound full-result engines without keeping a second targeted-result cache."""
        if not getattr(result, "failed", False) and getattr(result, "is_scan_final", True) and not getattr(
                result, "unknown_path_pair_ids", None):
            targeted = bool(getattr(result, "is_targeted_scan", False))
            selected: set[PairId] = set(getattr(result, "scanned_path_pair_ids", set()))
            roots: dict[PairId, dict[str, SystemFile]] = {}
            for file in files:
                if not targeted or file.path_pair_id in selected:
                    roots.setdefault(file.path_pair_id, {})[file.name] = file
            if not targeted:
                selected.update(self.pairs.keys() | roots.keys())
            for key in selected:
                pair = self.pair(key)
                source = pair.side(side)
                source.commit(roots.get(key, {}))
                source.authority = dict(source.committed)
                pair.revision += 1
        return [root for pair in self.pairs.values() for root in pair.side(side).committed.values()]

    def _active_scope(self, result: ScannerResult, incoming: set[PairId]) -> set[PairId]:
        if result.is_targeted_scan:
            return set(result.scanned_path_pair_ids)
        selected = incoming | result.completed_path_pair_ids | result.unknown_path_pair_ids
        if result.is_scan_final and not result.is_progress and not result.failed:
            # Standard Active scanners enumerate the full demand set, including an empty census.
            selected.update(key for key, pair in self.pairs.items() if pair.active.committed)
        elif result.failed:
            selected.update(result.scanned_path_pair_ids)
        return selected

    def _admit_active(self, key: PairId, result: ScannerResult, roots: dict[str, SystemFile]) -> bool:
        pair = self.pair(key)
        source = pair.active
        prior = source.scan
        if prior is not None and (result.generation < prior.generation or (
                result.generation == prior.generation and source.coverage != "partial")):
            return False
        pair.revision += 1
        source.scan = Generation(result.generation, {})
        if result.failed or key in result.unknown_path_pair_ids:
            source.fail()
        elif result.is_scan_final and (not result.is_progress or (
                result.is_full_snapshot and key in result.full_snapshot_path_pair_ids
                and key in result.completed_path_pair_ids)):
            source.committed = roots
            source.coverage = "complete"
        else:
            source.committed.update(roots)
            source.coverage = "partial"
        return True

    def active_result(self, result: ScannerResult | None, session: str | None) -> ScannerResult | None:
        """Keep aggregate membership for rendering separate from fresh per-request evidence."""
        if session is None:
            return result
        if session != self._active_session:
            self._active_session = session
            for pair in self.pairs.values():
                if pair.active.scan is not None:
                    pair.active = SourceFacts()
                    pair.revision += 1
        if result is None or result.session_token != session or result.source not in (None, "active"):
            return None
        if bounded_generation(result.generation) is None:
            return None
        incoming: dict[PairId, dict[str, SystemFile]] = {}
        for file in result.files:
            incoming.setdefault(file.path_pair_id, {})[file.name] = file
        scope = self._active_scope(result, set(incoming))
        if not incoming.keys() <= scope:
            return None
        admitted = {key for key in scope if self._admit_active(key, result, incoming.get(key, {}))}
        if scope and not admitted:
            return None
        if scope != admitted:
            result.files = [file for file in result.files if file.path_pair_id in admitted]
        result.active_snapshot = tuple(root for pair in self.pairs.values() for root in pair.active.committed.values())
        return result
