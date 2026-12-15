"""Leaf evidence retained across a folder Queue collision comparison."""

from __future__ import annotations

import errno
import os
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Callable, Literal, NamedTuple

from . import collision_claim, placement_publication, retirement_journal
from .collision_claim import CollisionClaim, Signature
from .placement_artifacts import staging_artifacts_present
from .scan.authority import ScanToken
from .storage_geometry import safe_local_candidate

if TYPE_CHECKING:
    from .model_builder import ModelBuilder
    from .queue_admission import QueueCollisionObservation
    from .queue_retry import DeferredQueueIntent


RemoteIdentity = tuple[str, int | None, int | None]


class CollisionRefusal(Exception):
    """The selected collision inventory cannot authorize cleanup."""


@dataclass(frozen=True)
class CollisionLeafReaders:
    staging: str
    final: str
    remote_identity: Callable[[str], RemoteIdentity]

    @classmethod
    def bind(cls, model: ModelBuilder, resolved: tuple[str, str, str, str], authority: set[str | None],
             file_id: str, name: str, pair_id: str | None) -> CollisionLeafReaders:
        reconciled = frozenset(authority)

        def remote_identity(leaf: str) -> RemoteIdentity:
            if leaf:
                return model.get_queue_collision_source_identity(file_id, leaf, reconciled)
            identity = model.get_remote_resume_source_identity(name, pair_id) if pair_id in reconciled else None
            return ("file", identity[0], identity[1] * 1_000_000_000) if identity is not None else ("unknown", None, None)

        return cls(resolved[2], resolved[3], remote_identity)

    def paths(self, relative: str) -> tuple[str, str] | None:
        if relative == "":
            return self.staging, self.final
        source = safe_local_candidate(self.staging, relative)
        destination = safe_local_candidate(self.final, relative)
        return (source, destination) if source is not None and destination is not None else None


def check_collision_mounts(roots: tuple[str, str], trace: CollisionLeafTrace) -> None:
    trace.gate = "mount_boundary"
    for root in roots:
        placement_publication.reject_nested_mounts_or_reparse_points(root)


@dataclass(frozen=True)
class CollisionLeaf:
    relative: str
    paths: tuple[str, str]
    source: Signature
    destination: Signature
    remote: RemoteIdentity


CollisionRoute = Literal["clear", "reject", "rescan", "wait", "advance"]
QueueCollisionOutcome = Literal["clear", "reject", "deferred"]


class QueueCollisionCheck(NamedTuple):
    outcome: QueueCollisionOutcome
    reason: str
    intent: DeferredQueueIntent | None
    observation: QueueCollisionObservation | None


class QueueCollisionPlan(NamedTuple):
    route: CollisionRoute | Literal["deferred"]
    reason: str
    intent: DeferredQueueIntent | None
    observation: QueueCollisionObservation | None
    successor: QueueCollisionBatch | None = None


def decide_collision_preflight(observation: QueueCollisionObservation, file_id: str, is_directory: bool,
                               intent: DeferredQueueIntent | None, comparing: bool) -> tuple[CollisionRoute, str]:
    """Decide what the current selected model observation permits after private claims are checked."""
    if observation.verified_file_id != file_id:
        return "reject", "collision_authority_unknown"
    if intent is not None and intent.file_id != file_id:
        return "reject", "collision_claim_identity_unknown"
    attempts = intent.scoped_rescan_attempts if intent is not None else 0
    if not observation.unresolved:
        if intent is None or intent.phase != "collision":
            return "clear", "no_unresolved_collision"
        return ("reject", "collision_authority_stale") if attempts >= 1 else ("rescan", "collision_state_rescan_required")
    if comparing:
        return "wait", "comparison_pending"
    if observation.terminalizable or (attempts >= 1 and is_directory):
        return "advance", ""
    return ("rescan", "collision_scan_not_terminalizable") if attempts < 1 else ("reject", "collision_not_terminalizable")


@dataclass
class QueueCollisionBatch:
    leaves: tuple[CollisionLeaf, ...]
    token: ScanToken
    _mount_roots: tuple[str, str]
    fingerprint: str | None = None
    _index: int = field(default=0, init=False)
    _rescan_requested: bool = field(default=False, init=False)

    @property
    def index(self) -> int:
        return self._index

    @property
    def awaiting_successor(self) -> bool:
        return self._rescan_requested

    @property
    def mounts_before_first_claim(self) -> tuple[str, str] | None:
        return self._mount_roots if self._index == 0 else None

    def accepts_remote(self, token: ScanToken | None, fingerprint: str | None = None) -> bool:
        return token is not None and token[0] == self.token[0] and token[1] >= self.token[1] and (
            token == self.token if self.fingerprint is None else fingerprint == self.fingerprint
        )

    @classmethod
    def advance(cls, intent: DeferredQueueIntent, readers: CollisionLeafReaders, token: ScanToken,
                inventory: Callable[[], object] | None, limit: int, trace: CollisionLeafTrace, *,
                fingerprint: str | None = None, claim: CollisionClaim | None = None,
                ) -> tuple[QueueCollisionBatch, CollisionLeaf | None]:
        """Open or resume the exact batch. An exhausted batch needs a scan successor."""
        if claim is not None and (claim.file_id, claim.pair_id) != (intent.file_id, intent.path_pair_id):
            trace.gate = "claim_owner"
            raise CollisionRefusal("collision_claim_identity_unknown")
        batch = intent.collision_leaf_batch
        if batch is None:
            trace.gate = "snapshot"
            batch = cls.capture(readers, inventory() if inventory is not None else ("",), token, limit,
                                collision_claim.COMPARE_MAX_BYTES, trace, fingerprint=fingerprint, claim=claim)
            intent.collision_leaf_batch = batch
            # Cleanup needs a successor beyond the earlier classification scan.
            intent.reset_for_collision()
        if claim is None and batch.mounts_before_first_claim is not None:
            # The worker's mount check is followed by select() with fresh authority.
            if batch._mount_roots != (readers.staging, readers.final) or not batch.accepts_remote(token, fingerprint):
                raise CollisionRefusal("collision_authority_stale")
            return batch, batch.leaves[0]
        leaf = batch.select(readers, token, (intent.file_id, intent.path_pair_id), claim, trace, fingerprint=fingerprint)
        return batch, leaf

    @classmethod
    def capture(
            cls, readers: CollisionLeafReaders, paths: object, token: ScanToken,
            limit: int, max_bytes: int, trace: CollisionLeafTrace, *,
            fingerprint: str | None = None, claim: CollisionClaim | None = None,
    ) -> QueueCollisionBatch:
        if not isinstance(paths, tuple):
            trace.snapshot = "not_tuple"
            raise CollisionRefusal("collision_not_terminalizable")
        if claim is not None:
            relative = "" if claim.original == readers.staging else os.path.relpath(
                claim.original, readers.staging,
            ).replace(os.sep, "/")
            if readers.paths(relative) != (claim.original, claim.destination):
                raise CollisionRefusal("collision_claim_identity_unknown")
            paths = (relative, *(path for path in paths if path != relative))
        count = trace.path_count = len(paths)
        trace.snapshot = "over_limit" if count > limit else "valid" if count else "empty"
        if not count or count > limit:
            raise CollisionRefusal("collision_not_terminalizable")
        roots = readers.staging, readers.final
        leaves = []
        total_bytes = 0
        for relative in paths:
            trace.examined += 1
            trace.identity = trace.source = trace.destination = None
            trace.gate = "relative_path"
            if not isinstance(relative, str):
                raise CollisionRefusal("collision_claim_identity_unknown")
            trace.gate = "candidate_path"
            candidates = readers.paths(relative)
            if candidates is None:
                raise CollisionRefusal("collision_claim_identity_unknown")
            source, destination = candidates
            trace.gate = "source_signature"
            owned = claim is not None and (source, destination) == (claim.original, claim.destination)
            source_signature = trace.source = collision_claim.path_signature(claim.private if owned else source)
            if owned and (retirement_journal.path_exists(source) or not collision_claim.signatures_match(
                    source_signature, claim.source_signature)):
                raise CollisionRefusal("collision_authority_stale")
            trace.gate = "destination_signature"
            destination_signature = trace.destination = collision_claim.path_signature(destination)
            trace.gate = "temp_artifact"
            if staging_artifacts_present(source):
                raise CollisionRefusal("collision_not_terminalizable")
            trace.gate = "source_identity"
            identity = trace.identity = readers.remote_identity(relative)
            if identity[0] not in ("file", "absent"):
                raise CollisionRefusal("collision_authority_unknown")
            trace.gate = "remote_signature"
            if identity[0] == "file" and any(
                    signature[2] != identity[1] or signature[3] // 1_000_000_000 != identity[2] // 1_000_000_000
                    for signature in (source_signature, destination_signature)):
                raise CollisionRefusal("collision_not_terminalizable")
            trace.gate = "byte_budget"
            total_bytes += source_signature[2]
            trace.total_bytes = total_bytes
            if total_bytes > max_bytes:
                raise CollisionRefusal("collision_not_terminalizable")
            leaves.append(CollisionLeaf(relative, candidates, source_signature, destination_signature, identity))
            trace.checked += 1
        return cls(tuple(leaves), token, roots, fingerprint)

    def select(
            self, readers: CollisionLeafReaders, token: ScanToken, owner: tuple[str, str | None],
            claim: CollisionClaim | None, trace: CollisionLeafTrace, *, fingerprint: str | None = None,
    ) -> CollisionLeaf | None:
        if self._rescan_requested or not self.accepts_remote(token, fingerprint):
            trace.gate = "retained_batch" if self._rescan_requested else "remote_token"
            raise CollisionRefusal("collision_authority_stale")
        trace.gate = "revalidation"
        self._revalidate(readers, claim, trace)
        if self._index == len(self.leaves):
            return None
        leaf = self.leaves[self._index]
        if claim is not None:
            trace.gate = "claim_owner"
            if (claim.file_id, claim.pair_id, claim.original, claim.destination) != (*owner, *leaf.paths):
                raise CollisionRefusal("collision_claim_identity_unknown")
        return leaf

    def settle(
            self, disposition: str | None, index: int, *, authorized: bool = True, stopped: bool = False,
    ) -> None:
        if stopped:
            return
        if not authorized or index != self._index or index >= len(self.leaves):
            raise CollisionRefusal("collision_authority_stale")
        if disposition == "equal":
            self._index += 1
        elif disposition != "pending":
            raise CollisionRefusal("collision_conflict")

    def request_successor(self, request: Callable[[], bool]) -> None:
        if self._rescan_requested or self._index != len(self.leaves):
            raise CollisionRefusal("collision_authority_stale")
        if not request():
            raise CollisionRefusal("scoped_rescan_request_failed")
        self._rescan_requested = True

    def prove_successor(
            self, readers: CollisionLeafReaders, token: ScanToken | None, fingerprint: str | None = None,
    ) -> None:
        if (not self._rescan_requested or token is None or token[0] != self.token[0] or token[1] <= self.token[1]
                or (self.fingerprint is not None and fingerprint != self.fingerprint)):
            raise CollisionRefusal("collision_authority_stale")
        self._revalidate(readers)

    def _revalidate(
            self, readers: CollisionLeafReaders, claim: CollisionClaim | None = None,
            trace: CollisionLeafTrace | None = None,
    ) -> None:
        """Check each member and reuse this turn's verified paths for the selected leaf."""
        for index, leaf in enumerate(self.leaves):
            if trace is not None:
                trace.identity = leaf.remote
            source, destination = leaf.paths
            if readers.paths(leaf.relative) != leaf.paths or readers.remote_identity(leaf.relative) != leaf.remote or \
                    not collision_claim.signatures_match(collision_claim.path_signature(destination), leaf.destination):
                raise CollisionRefusal("collision_authority_stale")
            if index < self._index:
                if retirement_journal.path_exists(source):
                    raise CollisionRefusal("collision_authority_stale")
                continue
            active, before = (claim.private, claim.source_signature) if claim is not None and source == claim.original \
                else (source, leaf.source)
            if (active != source and retirement_journal.path_exists(source)) or \
                    not collision_claim.signatures_match(collision_claim.path_signature(active), before) or \
                    staging_artifacts_present(source):
                raise CollisionRefusal("collision_authority_stale")


def _exception_kind(error: Exception, gate: str = "", *, shape: bool = False) -> str:
    for kind, error_type in (("missing", FileNotFoundError), ("type", NotADirectoryError), ("permission", PermissionError)):
        if isinstance(error, error_type):
            return kind
    if isinstance(error, OSError):
        return "not_regular" if gate in ("source_signature", "destination_signature") and error.errno == errno.EAGAIN else "filesystem"
    if shape and isinstance(error, (TypeError, ValueError, IndexError, KeyError, AttributeError)):
        return "shape"
    return "other"


@dataclass
class CollisionLeafTrace:
    """Observe only evidence consumed by selection, without any extra reads."""

    gate: str = "owner_identity"
    snapshot: str = "unknown"
    path_count: int | None = None
    examined: int = 0
    checked: int = 0
    total_bytes: int = 0
    identity: RemoteIdentity | None = None
    source: Signature | None = None
    destination: Signature | None = None
    exception: str = "none"
    claim: dict[str, object] = field(default_factory=lambda: {
        "collision_claim_step": "not_started", "collision_claim_exception": "none",
        "collision_claim_errno": None, "collision_claim_cleanup": "not_attempted",
        "collision_claim_restore": "not_attempted", "collision_claim_cleanup_errno": None,
        "collision_claim_restore_errno": None,
    })

    def record_claim(self, step: str, error: Exception | None = None,
                     *, cleanup: str | None = None, restore: str | None = None) -> None:
        code = getattr(error, "errno", None)
        code = code if type(code) is int and 0 <= code <= 65535 else None
        outcome = "cleanup" if cleanup is not None else "restore" if restore is not None else None
        if outcome is not None:
            self.claim[f"collision_claim_{outcome}"] = cleanup if outcome == "cleanup" else restore
            if error is not None:
                self.claim[f"collision_claim_{outcome}_errno"] = code
        elif self.claim["collision_claim_exception"] == "none":
            self.claim["collision_claim_step"] = step
            if error is not None:
                self.claim["collision_claim_errno"] = code
                self.claim["collision_claim_exception"] = _exception_kind(error)

    def record_failure(self, error: Exception) -> None:
        self.exception = "other"
        try:
            self.exception = _exception_kind(error, self.gate, shape=True)
            if self.gate == "claim":
                self.record_claim(str(self.claim["collision_claim_step"]), error)
        except Exception:
            pass

    def details(self, origin: str, outcome: str, reason: str) -> dict[str, object]:
        identity = self.identity
        kind = identity[0] if isinstance(identity, tuple) and identity and \
            identity[0] in ("file", "absent", "directory", "unknown") else "unknown"
        sizes_match = mtimes_match = None
        if kind == "file" and len(identity) >= 3 and type(identity[1]) is int and type(identity[2]) is int and \
                self.source is not None and self.destination is not None:
            signatures = self.source, self.destination
            sizes_match = all(value[2] == identity[1] for value in signatures)
            mtimes_match = all(value[3] // 1_000_000_000 == identity[2] // 1_000_000_000 for value in signatures)

        def bounded(value: object) -> int | None:
            return value if type(value) is int and 0 <= value <= 2**63 - 1 else None

        return {
            "schema": "queue_readiness.v1", "phase": "preflight", "origin": origin,
            "outcome": outcome, "reason": reason, "collision_gate": self.gate,
            "collision_snapshot": self.snapshot, "collision_source_kind": kind,
            "collision_exception": self.exception, "collision_path_count": bounded(self.path_count),
            "collision_examined_count": bounded(self.examined), "collision_checked_count": bounded(self.checked),
            "collision_total_bytes": bounded(self.total_bytes), "collision_sizes_match": sizes_match,
            "collision_mtimes_match": mtimes_match, **self.claim,
        }
