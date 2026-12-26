"""Read the current pair and root authority through one scan-facing service."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING

from model import ModelFile

from ..staging_leaf_proof import staging_leaf_reason
from . import dispatch, root_proof
from .authority import PairId, ScanSide, ScanToken
from .coverage import PartialInventory, PathObservation
from .intake import current_pair_scan_cohort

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
    local_pairs: frozenset[PairId]
    remote_pairs: frozenset[PairId]
    remote_progressive: _ProgressiveScanAccumulator | None = None
    partial: Mapping[tuple[str, PairId], PartialInventory] | None = None


@dataclass
class ScanAccess:
    """Resolve scan proofs and direct scanner requests without owning command admission."""

    evidence: Callable[[], RootEvidence]
    scanners: Callable[[], tuple[ScannerProcess | None, ScannerProcess | None]]
    configured_pairs: Callable[[], Mapping[str, PathPair]]
    missing: Callable[..., ScanToken | None]

    def reconciled(self, pair_id: PairId) -> bool:
        current = self.evidence()
        if pair_id not in current.local_pairs or pair_id not in current.remote_pairs:
            return False
        unknown = getattr(current.builder, "unknown_local_path_pair_ids_snapshot", None)
        return pair_id not in (unknown() if callable(unknown) else ())

    def refreshing(self, pair: PairId) -> bool:
        """Allow a brief wait for a replacement scan or its pending model publication."""
        current = self.evidence()
        for covered, progress in ((current.local_pairs, current.progressive),
                                  (current.remote_pairs, current.remote_progressive)):
            if pair not in covered and (progress is None or not progress.refreshing(pair)):
                return False
        # Both scans can complete a turn before the model drops its unknown flag.
        return not self.reconciled(pair)

    def restored(self, pair: PairId, root: str) -> None:
        """A scan taken during a private comparison can omit the restored entry."""
        state = self.evidence()
        scanner, progress = state.local_scan, state.progressive
        if scanner is None or progress is None:
            return
        token = progress.begin_root_invalidation(pair, root, scanner.generation)
        if token is not None:
            progress.finish_root_invalidation(pair, root, token, True, datetime.now())
            scanner.force_scan(pair, caller="queue_rescan", first=(root,))

    def awaiting_local_scan(self, file: ModelFile) -> bool:
        progress = self.evidence().progressive
        return progress is not None and progress.has_root_move_invalidation(
            file.path_pair_id, file.full_path.split("/", 1)[0],
        ) is True

    def observation(self, side: ScanSide, pair: PairId, path: str) -> PathObservation | None:
        """Join a partial census to the current process, inventory and exact adopted source."""
        current = self.evidence()
        survey = current.partial.get((side, pair)) if current.partial else None
        if survey is None or survey.pair != pair or survey.side != side or current.builder is None:
            return None
        progress = current.progressive if side == "local" else current.remote_progressive
        scanner = self.scanners()[0 if side == "local" else 1]
        if (progress is None or progress.partial_inventory(pair) is not survey or scanner is None
                or current_pair_scan_cohort(scanner, pair, survey.token) is None):
            return None
        name = path.split("/", 1)[0]
        if progress.has_root_move_invalidation(pair, name):
            return None
        root_id = ModelFile.build_file_id(name, pair)
        read = current.builder.get_local_source_root if side == "local" else current.builder.get_remote_source_root
        proof = survey.observe(path)
        return proof if proof is not None and proof.root is read(root_id) else None

    def covered(self, pair: PairId, path: str) -> tuple[bool, bool]:
        current = self.evidence()
        local = pair in current.local_pairs or self.observation("local", pair, path) is not None
        return local, pair in current.remote_pairs or self.remote_present(pair, path)

    def refresh_after_child(self, pair: PairId, root: str, *, just_placed: bool = False) -> None:
        state = self.evidence()
        scanner, progress = state.local_scan, state.progressive
        if not pair or scanner is None or progress is None or progress.session_token != scanner.session_token:
            return
        pending = progress.child_refresh_token(pair, root)
        if pending is not None:
            scanner.revisit_after_child(pair, root, *pending)
        elif (just_placed and progress.awaits_child_refresh(pair, root)
              and (pair in state.local_pairs or progress.partial_inventory(pair) is not None)):
            # An unrelated traversal can outlive a complete or partially readable
            # census. Start a fresh read without treating the old census as proof.
            scanner.prioritize_roots(pair, (root,), caller="placed-child")

    def child_covered(self, pair: PairId, path: str) -> tuple[bool, bool]:
        """A newer scan supersedes the last census even while a private copy is preparing.

        Admit only the exact staged leaf from a newly visited directory. This
        cannot prove absence, release a move fence or reconcile the whole pair.
        """
        local, remote = self.covered(pair, path)
        if local or not remote:
            return local, remote
        state = self.evidence()
        progress, scanner, builder = state.progressive, state.local_scan, state.builder
        if progress is None or scanner is None or builder is None:
            return local, remote
        name, _, relative = path.partition("/")
        source = progress.progressing_local_root(pair, name)
        if source is None:
            return local, remote
        root, session, generation = source
        key = ModelFile.build_file_id(name, pair)
        local = (
            not root.scan_incomplete
            and builder.has_current_local_root_scan_proof(key, session, generation, expected_source=root) is True
            and staging_leaf_reason(builder.get_remote_source_root(key), root, relative) == "match"
            and current_pair_scan_cohort(scanner, pair, (session, generation)) is not None
        )
        return local, remote

    def staged_regular(self, file: ModelFile) -> bool:
        """Prove a rediscovered Stage file from the exact adopted partial census."""
        proof = self.observation("local", file.path_pair_id, file.name)
        builder = self.evidence().builder
        return (proof is not None and proof.state == "present" and proof.entry is proof.root
                and proof.root is not None and proof.root.is_staging and not proof.root.scan_incomplete
                and not proof.root.status_sidecar_ready and not proof.root.has_staging_collision
                and builder is not None and builder.has_verified_pending_regular_source(file.file_id, proof.root))

    def ready(self, file: ModelFile) -> bool:
        return self.path_ready(file.path_pair_id, file.full_path)

    def path_ready(self, pair: PairId, path: str) -> bool:
        if self.reconciled(pair):
            return True
        current = self.evidence()
        if pair in current.local_pairs and pair in current.remote_pairs:
            return False  # Both scans arrived but the publication overlay is still unknown.
        return all(self.covered(pair, path))

    def local_directory_receipt(self, file: ModelFile) -> ScanToken | None:
        """Observe a complete Local directory independently of a pending Remote refresh."""
        if not file.is_dir or file.name != file.full_path:
            return None
        pair, name = file.path_pair_id, file.name
        state = self.evidence()
        progress, scanner, builder = state.progressive, state.local_scan, state.builder
        if progress is None or scanner is None or builder is None:
            return None
        source = progress.progressing_local_root(pair, name)
        if source is not None:
            root, token = source[0], source[1:]
        else:
            observed = self.observation("local", pair, name)
            if observed is None or observed.state != "present" or observed.root is None:
                return None
            root, token = observed.root, observed.token
        if (root.is_dir and not root.scan_incomplete
                and builder.has_current_local_root_scan_proof(file.file_id, *token, expected_source=root) is True
                and current_pair_scan_cohort(scanner, pair, token) is not None):
            return token
        return None

    def remote_receipt(self, pair: PairId, path: str, tokens: Mapping[PairId, ScanToken]) -> ScanToken | None:
        if pair in self.evidence().remote_pairs:
            return tokens.get(pair)
        observation = self.observation("remote", pair, path)
        return observation.token if observation is not None and observation.state == "present" else None

    def remote_covered(self, file: ModelFile) -> bool:
        return self.remote_present(file.path_pair_id, file.full_path)

    def remote_present(self, pair: PairId, path: str) -> bool:
        if pair in self.evidence().remote_pairs:
            return True
        proof = self.observation("remote", pair, path)
        return proof is not None and proof.state == "present"

    def resume_blocked(self, pair: PairId, path: str) -> bool:
        # Explicit retired transfers have their own physical proof. A known
        # denial on the dependency still vetoes that alternative route.
        progress = self.evidence().progressive
        denied = getattr(progress, "access_denied", None)
        return callable(denied) and denied(pair, path) is True and (
            self.observation("local", pair, path) is None)

    def blocked(self, file: ModelFile, side: ScanSide | None = None) -> bool:
        return self.unresolved(file.path_pair_id, file.full_path, side)

    def unresolved(self, pair: PairId, path: str, side: ScanSide | None = None) -> bool:
        """A failure fences work until a fresh traversal covers its entire dependency."""
        current = self.evidence()
        sources: tuple[ScanSide, ...] = (side,) if side else ("local", "remote")
        for source in sources:
            progress = current.progressive if source == "local" else current.remote_progressive
            failed = getattr(progress, "failure_pending", None)
            if (callable(failed) and failed(pair, path) is True
                    and self.observation(source, pair, path) is None):
                return True
        return False

    def check(
            self, file: ModelFile, diagnostic: root_proof.Diagnostic = None, *, allow_reconciled: bool = False,
    ) -> root_proof.RootCheck:
        current = self.evidence()
        remote = current.remote_pairs
        if file.path_pair_id not in remote and self.remote_covered(file):
            remote = remote | {file.path_pair_id}
            allow_reconciled = True
        return root_proof.assess(
            file, current.builder, current.local_scan, current.progressive, remote_pairs=remote,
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
