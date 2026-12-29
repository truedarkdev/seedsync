"""Coordinate scan requests for independent child placements within each path pair."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Collection, Iterable
from dataclasses import dataclass, field
from functools import partial

from model import ModelFile
from model.transfer import FOLDER_KINDS, TransferStatus

from .child_finalization import (
    ChildFinalizationAuthority, ChildFinalizationCandidate, child_batch_candidates, child_finalization_authority,
    normalize_child_candidates,
)
from .child_placement import ChildPlacementSource
from .child_trace import ChildTrace
from .scan.authority import ScanToken
from .scan.access import ScanAccess

_LOG = logging.getLogger(__name__)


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


@dataclass(frozen=True, slots=True)
class ChildCandidates:
    rows: tuple[ChildFinalizationCandidate, ...]
    active: set[str]
    reason: str
    observed: int

    @property
    def complete(self) -> bool:
        return self.reason == "available"

    @property
    def file_ids(self) -> set[str]:
        return {candidate.file_id for candidate in self.rows}

    def reserve_complete_folders(
            self, statuses: Iterable[TransferStatus], pending: Collection[str], verified: Callable[[str], bool],
            copying_child: Callable[[str, str], str | None] | None = None,
    ) -> None:
        """Keep a proved tree with its folder owner without stranding a submitted copy."""
        # A queued mirror may finish between polls. Until RUNNING or a
        # retirement handoff, its verified leaves can settle independently.
        running = {row.file_id for row in statuses
                   if row.type in FOLDER_KINDS and row.state == TransferStatus.State.RUNNING}
        owned = running.union(pending)
        if not owned:
            return
        selected: dict[str, str | None] = {}
        for child in self.rows:
            root = ModelFile.build_file_id(child.root_name, child.path_pair_id)
            if root in owned:
                owned.remove(root)
                if verified(root) is True:
                    # A submitted child can own the slot needed for the
                    # folder. Leave it eligible for the usual publication checks.
                    selected[root] = None
                    if root not in running and child.path_pair_id is not None and copying_child is not None:
                        selected[root] = copying_child(child.path_pair_id, child.root_name)
            if root in selected and child.child_name != selected[root]:
                self.active.add(child.file_id)

    @classmethod
    def read(cls, discover: Callable[[], object], active: Iterable[TransferStatus]) -> ChildCandidates:
        ids = {row.file_id for row in active if isinstance(getattr(row, "file_id", None), str)}
        try:
            rows = discover()
        except Exception:
            return cls((), ids, "provider_exception", 0)
        if not isinstance(rows, tuple):
            return cls((), ids, "invalid_collection", 0)
        return cls(normalize_child_candidates(rows), ids, "available", len(rows))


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

    def dispatch(
            self, candidates: ChildCandidates, finalize: Callable[..., object], *,
            pairs: Collection[str], proof: _SourceProof | None,
            reconciled: Callable[[str | None], tuple[bool, bool]],
            resume: Callable[[str, str, str | None], bool] | None,
            prune: Callable[[set[str]], None] | None,
            stopped: Callable[[str, str | None], bool] | None,
            trace: ChildTrace,
            scoped: ScanAccess | None = None,
    ) -> bool:
        """Report attempted placements, including deferred work, independently of tracing."""
        attempted = False
        # A missing discovery result cannot retire retry state for an unseen leaf.
        if candidates.complete and callable(prune):
            prune(candidates.file_ids)
        self.prepare(pairs, candidates.rows, candidates.active, proof)
        for candidate in candidates.rows:
            # Finalization can yield the work lock. Read authority again for each leaf.
            pair, child = candidate.path_pair_id, candidate.child_name
            local, remote = scoped.child_covered(pair, child) if scoped is not None else reconciled(pair)
            allow_resume = not (scoped is not None and not local and scoped.resume_blocked(pair, child))
            admission = self.admit(
                candidate, finalize, local=local, remote=remote,
                active=candidate.file_id in candidates.active, resume=resume if allow_resume else None,
            )
            trace.authority(candidate, admission.authority)
            if admission.place is None:
                if scoped is not None and remote and not local and candidate.file_id not in candidates.active:
                    scoped.refresh_after_child(pair, candidate.root_name)
                continue
            started = trace.clock()
            attempted = True
            try:
                result = admission.place()
            except Exception:
                returned = trace.clock()
                result, failed = None, True
                _LOG.debug("Ignoring independent child finalization failure", exc_info=True)
            else:
                returned, failed = trace.clock(), False
            trace.result(candidate, result, failed, started, returned, stopped)
        return attempted
