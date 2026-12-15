"""Read the current pair and root authority through one scan-facing service."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from contextlib import AbstractContextManager
from dataclasses import dataclass
from typing import TYPE_CHECKING

from model import ModelFile

from . import dispatch, root_proof
from .authority import PairId, ScanToken

if TYPE_CHECKING:
    from common import PathPair
    from ..model_builder import ModelBuilder
    from ..queue_retry import DeferredQueueIntent
    from .progressive import _ProgressiveScanAccumulator
    from .scanner_process import ScannerProcess


@dataclass(frozen=True)
class RootEvidence:
    builder: ModelBuilder | None
    local_scan: ScannerProcess | None
    progressive: _ProgressiveScanAccumulator | None
    local_pairs: set[PairId]
    remote_pairs: set[PairId] | None


@dataclass
class ScanAccess:
    """Resolve scan proofs and direct scanner requests without owning command admission."""

    model_lock: Callable[[], AbstractContextManager]
    evidence: Callable[[], RootEvidence]
    scanners: Callable[[], tuple[ScannerProcess | None, ScannerProcess | None]]
    configured_pairs: Callable[[], Mapping[str, PathPair]]
    missing: Callable[..., ScanToken | None]

    def reconciled(self, pair_id: PairId) -> bool:
        with self.model_lock():
            current = self.evidence()
            if pair_id not in current.local_pairs or pair_id not in (current.remote_pairs or ()):
                return False
            unknown = getattr(current.builder, "unknown_local_path_pair_ids_snapshot", None)
            return pair_id not in (unknown() if callable(unknown) else ())

    def check(
            self, file: ModelFile, diagnostic: root_proof.Diagnostic = None, *, allow_reconciled: bool = False,
    ) -> root_proof.RootCheck:
        current = self.evidence()
        return root_proof.assess(
            file, current.builder, current.local_scan, current.progressive, remote_pairs=current.remote_pairs,
            local_pairs=current.local_pairs if allow_reconciled else (), diagnostic=diagnostic,
        )

    def proof(
            self, file: ModelFile, diagnostic: root_proof.Diagnostic = None, *, allow_reconciled: bool = False,
    ) -> root_proof.Proof | None:
        return self.check(file, diagnostic, allow_reconciled=allow_reconciled).proof

    def has_proof(self, file: ModelFile) -> bool:
        return self.proof(file) is not None

    def fresh(
            self, file: ModelFile, intent: DeferredQueueIntent, diagnostic: root_proof.Diagnostic = None,
    ) -> bool:
        return root_proof.fresh(file, intent, self.proof, self.missing, self.reconciled, diagnostic)

    def request_full_scan(self) -> dict[str, object]:
        return dispatch.request_full_scan(*self.scanners())

    def prioritize_path_pair_scan(self, pair_id: str) -> None:
        dispatch.prioritize_pair(pair_id, self.configured_pairs(), *self.scanners())
