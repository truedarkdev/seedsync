"""Coordinate scan requests for independent child placements within each path pair."""

from __future__ import annotations

import time
from collections.abc import Callable, Collection
from dataclasses import dataclass, field
from functools import partial

from .child_finalization import (
    ChildFinalizationAuthority, ChildFinalizationCandidate, child_batch_candidates, child_finalization_authority,
)
from .child_placement import ChildPlacementSource
from .scan.authority import ScanToken


_Child = tuple[str, str]
_Tokens = tuple[ScanToken, ScanToken]
_SourceProof = Callable[[str, str, str], ChildPlacementSource | None]


@dataclass
class _Batch:
    tokens: _Tokens
    sources: dict[_Child, ChildPlacementSource]
    deadline: float
    placed: set[_Child] = field(default_factory=set)
    closed: bool = False


@dataclass(frozen=True)
class ChildAdmission:
    authority: ChildFinalizationAuthority
    place: Callable[[], object] | None = None


class ChildReconciliation:
    """Hold only per-pair proofs. The caller retains scanner and filesystem ownership."""

    # Allow a model build between placements without waiting for a full scan.
    _BATCH_SECONDS = 8.0

    def __init__(self, tokens: Callable[[str], _Tokens | None], request_scan: Callable[[str], None]) -> None:
        self._tokens = tokens
        self._request_scan = request_scan
        self._batches: dict[str, _Batch] = {}
        self._requested: set[str] = set()

    def next_deadline(self) -> float | None:
        return min((b.deadline for b in self._batches.values() if not b.closed), default=None)

    def begin_update(self, pairs: Collection[str]) -> None:
        self._requested.clear()
        self._settle(pairs)

    def _settle(self, pairs: Collection[str]) -> None:
        now = time.monotonic()
        for pair, batch in tuple(self._batches.items()):
            if pair not in pairs:
                del self._batches[pair]
                continue
            current = self._tokens(pair)
            if not batch.closed and (current != batch.tokens or now >= batch.deadline):
                batch.closed = True
                if batch.placed:
                    self._requested.add(pair)
                    self._request_scan(pair)
            if batch.closed and current is not None and current[0] != batch.tokens[0]:
                del self._batches[pair]

    def prepare(
            self, pairs: Collection[str], candidates: tuple[ChildFinalizationCandidate, ...],
            active: set[str], proof: _SourceProof | None,
    ) -> None:
        # Scan intake can change tokens between begin_update and placement.
        self._settle(pairs)
        if proof is None:
            return
        for pair, children in child_batch_candidates(candidates, active, self._batches.keys()).items():
            if len(children) != 2 or (tokens := self._tokens(pair)) is None:
                continue
            sources = {child: source for child in children if (source := proof(*child, pair)) is not None}
            if len(sources) == 2:
                self._batches[pair] = _Batch(tokens, sources, time.monotonic() + self._BATCH_SECONDS)

    def _current(self, pair: str, batch: _Batch) -> bool:
        return self._batches.get(pair) is batch and not batch.closed and self._tokens(pair) == batch.tokens

    def _placed(self, pair: str, batch: _Batch, child: _Child) -> bool:
        """Return True only when the caller can defer its normal post-placement scan."""
        if self._batches.get(pair) is not batch or batch.closed:
            return False
        batch.placed.add(child)
        if (len(batch.placed) < len(batch.sources) and time.monotonic() < batch.deadline
                and all(source.filesystem_identity is not None for source in batch.sources.values())):
            return True
        batch.closed = True
        self._requested.add(pair)
        return False

    def admit(
            self, candidate: ChildFinalizationCandidate, finalize: Callable[..., object], *,
            local: bool, remote: bool, active: bool,
            resume: Callable[[str, str, str | None], bool] | None,
    ) -> ChildAdmission:
        pair = candidate.path_pair_id
        retired = False
        if remote and not local and callable(resume):
            try:
                retired = resume(candidate.root_name, candidate.child_name, pair) is True
            except Exception:
                pass
        authority = child_finalization_authority(local=local, remote=remote, retired_resume=retired, active_leaf=active)
        if not authority.accepted:
            return ChildAdmission(authority)
        place = partial(finalize, candidate.root_name, candidate.relative_path, pair)
        # A retired explicit resume can proceed without a reconciled local pair.
        if not local or pair is None:
            return ChildAdmission(authority, place)
        if pair in self._requested:
            return ChildAdmission(authority)
        batch = self._batches.get(pair)
        if batch is None or batch.closed:
            return ChildAdmission(authority, place)
        child = candidate.root_name, candidate.relative_path
        if child in batch.placed or child not in batch.sources:
            return ChildAdmission(authority)
        return ChildAdmission(authority, partial(
            place, expected_stage_source=batch.sources[child],
            defer_completed_scan=partial(self._placed, pair, batch, child),
            batch_authority_current=partial(self._current, pair, batch),
        ))
