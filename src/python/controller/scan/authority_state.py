"""Own standing reconciliation, scan tokens, and the published read receipt."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from contextlib import suppress
from dataclasses import dataclass
from typing import TYPE_CHECKING

from .authority import PairId, ScanToken
from .publication import stamp_scan_authority_snapshot
from .coverage import PartialInventory

if TYPE_CHECKING:
    from model import Model


_INITIAL_PUBLICATION = {
    "publication_id": 0,
    "model_version": 0,
    "final": False,
    "full": False,
    "scanned_pair_count": 0,
    "completed_pair_count": 0,
    "unknown_pair_count": 0,
    "joint_final": False,
    "joint_authoritative_after": False,
    "joint_authoritative": False,
    "publication_required": False,
    "outcome": "no_op",
    "reason": "no_scan_event",
    "comparison_proven_count": 0,
    "delta_count": 0,
    "staged_bucket_count": 0,
    "adopted_bucket_count": 0,
    "local_noop_count": 0,
    "unknown_overlay_after_count": 0,
    "raw_local_reconciliation_after_count": 0,
    "effective_local_reconciliation_after_count": 0,
    "pair_delta_allowed": False,
    "pair_delta_fallback": False,
}


@dataclass(frozen=True)
class QueueScanObservations:
    handoff_enabled: Callable[[], bool]
    readiness_enabled: Callable[[], bool]
    handoff: Callable[..., object]
    readiness: Callable[..., None]
    warning: Callable[..., None]


class ScanAuthorityState:
    def __init__(
            self, model: Callable[[], Model], *,
            intents: Callable[[], Mapping], observations: QueueScanObservations,
    ) -> None:
        self._coverage: tuple[set[PairId], set[PairId]] = set(), set()
        self.partial: dict[tuple[str, PairId], PartialInventory] = {}
        self.tokens: dict[str, dict[PairId, ScanToken]] = {"local": {}, "remote": {}}
        self.snapshot: dict[str, object] = dict(_INITIAL_PUBLICATION)
        self._model, self._intents, self._observations = model, intents, observations

    @property
    def local(self) -> set[PairId]:
        return self._coverage[0]

    @local.setter
    def local(self, pairs: set[PairId]) -> None:
        self.reconcile(pairs, None)

    @property
    def remote(self) -> set[PairId]:
        return self._coverage[1]

    @remote.setter
    def remote(self, pairs: set[PairId]) -> None:
        self.reconcile(None, pairs)

    def coverage(self) -> tuple[frozenset[PairId], frozenset[PairId]]:
        # Publish the two sides together. A read during a new reconciliation
        # can retain its previous view without borrowing writable membership.
        local, remote = self._coverage
        return frozenset(local), frozenset(remote)

    def reconcile(self, local: set[PairId] | None, remote: set[PairId] | None) -> None:
        before_local, before_remote = self._coverage
        if self.partial:
            self.partial = {key: value for key, value in self.partial.items()
                            if key[1] not in ((local if key[0] == "local" else remote) or ())}
        self._coverage = (before_local if local is None else set(local),
                          before_remote if remote is None else set(remote))

    def invalidate(self, side: str, pair_id: PairId) -> None:
        self.partial.pop((side, pair_id), None)
        if side == "local":
            self.reconcile(self.local - {pair_id}, None)
        else:
            self.reconcile(None, self.remote - {pair_id})

    @property
    def publication_id(self) -> int:
        value = self.snapshot.get("publication_id")
        return value if type(value) is int else 0

    def publish(self, snapshot: dict[str, object]) -> dict[str, object]:
        prior = self.snapshot
        self.snapshot = stamp_scan_authority_snapshot(
            snapshot, self.publication_id, prior, getattr(self._model(), "version", None),
            retain_model_version=True,
        )
        return dict(self.snapshot)

    def record_tokens(self, local: object | None, remote: object | None) -> None:
        from .queue_intake import admit_scan

        if not isinstance(self.tokens, dict):
            self.tokens = {"local": {}, "remote": {}}
        intents, observations = self._intents(), self._observations
        handoff = readiness = warning = None
        with suppress(Exception):
            if observations.handoff_enabled():
                handoff = observations.handoff
        with suppress(Exception):
            if observations.readiness_enabled():
                readiness, warning = observations.readiness, observations.warning
        for side, result in (("local", local), ("remote", remote)):
            if result is not None:
                if not isinstance(self.tokens.get(side), dict):
                    self.tokens[side] = {}
                admit_scan(side, result, self.tokens[side], intents, handoff=handoff, readiness=readiness, warning=warning)

    def record_publication(self, snapshot: object, *, covered_path_pair_ids: object = None) -> None:
        """Link a final authority receipt to still-retained Queue intent."""
        from .queue_intake import handoff_sample

        if not isinstance(snapshot, dict) or snapshot.get("final") is not True:
            return
        if not self._observations.handoff_enabled() or not isinstance(covered_path_pair_ids, (set, frozenset)):
            return
        for intent in handoff_sample(self._intents().values()):
            if intent.path_pair_id in covered_path_pair_ids:
                self._observations.handoff(
                    intent.file_id, event="publication", side="both", outcome="published", covered=True,
                )


def scan_read(controller: object, key: str, legacy: str, default: object = None):
    """Read the real owner, with support for small legacy scanner adapters."""
    owner = getattr(controller, "scan_authority", None)
    if isinstance(owner, ScanAuthorityState):
        return getattr(owner, key)
    return getattr(controller, legacy, default)


def read_coverage(controller: object) -> tuple[frozenset[PairId], frozenset[PairId]]:
    owner = getattr(controller, "scan_authority", None)
    if isinstance(owner, ScanAuthorityState):
        return owner.coverage()
    return (frozenset(getattr(controller, "_Controller__reconciled_local_path_pair_ids", ()) or ()),
            frozenset(getattr(controller, "_Controller__reconciled_remote_path_pair_ids", ()) or ()))
