"""Leaf evidence retained across a folder Queue collision comparison."""

from __future__ import annotations

import errno
import os
from dataclasses import dataclass, field
from typing import Callable

from .scan.authority import ScanToken

Signature = tuple[int, int, int, int, int, int]
RemoteIdentity = tuple[str, int | None, int | None]


class CollisionRefusal(Exception):
    """The selected collision inventory cannot authorize cleanup."""


@dataclass(frozen=True)
class CollisionLeafReaders:
    staging: str
    final: str
    candidate: Callable[[str, str], str | None]
    signature: Callable[[str], Signature]
    matches: Callable[[Signature, Signature], bool]
    remote_identity: Callable[[str], RemoteIdentity]
    has_temporary_source: Callable[[str], bool]

    def paths(self, relative: str) -> tuple[str, str] | None:
        source = self.candidate(self.staging, relative)
        destination = self.candidate(self.final, relative)
        return (source, destination) if source is not None and destination is not None else None


@dataclass(frozen=True)
class CollisionLeaf:
    relative: str
    source: Signature
    destination: Signature
    remote: RemoteIdentity


@dataclass
class QueueCollisionBatch:
    leaves: tuple[CollisionLeaf, ...]
    token: ScanToken
    index: int = 0
    rescan_requested: bool = False

    @property
    def all_retired(self) -> bool:
        return self.index == len(self.leaves)

    @classmethod
    def capture(
            cls, readers: CollisionLeafReaders, paths: object, token: ScanToken,
            limit: int, max_bytes: int, check_mounts: Callable[[str], None], trace: CollisionLeafTrace,
    ) -> QueueCollisionBatch:
        if not isinstance(paths, tuple):
            trace.snapshot = "not_tuple"
            raise CollisionRefusal("collision_not_terminalizable")
        count = trace.path_count = len(paths)
        trace.snapshot = "over_limit" if count > limit else "valid" if count else "empty"
        if not count or count > limit:
            raise CollisionRefusal("collision_not_terminalizable")
        trace.gate = "mount_boundary"
        check_mounts(readers.staging)
        check_mounts(readers.final)
        leaves = []
        total_bytes = 0
        for relative in paths:
            trace.examined += 1
            trace.identity = trace.source = trace.destination = None
            trace.gate = "relative_path"
            if not isinstance(relative, str) or not relative:
                raise CollisionRefusal("collision_claim_identity_unknown")
            trace.gate = "candidate_path"
            candidates = readers.paths(relative)
            if candidates is None:
                raise CollisionRefusal("collision_claim_identity_unknown")
            source, destination = candidates
            trace.gate = "source_signature"
            source_signature = trace.source = readers.signature(source)
            trace.gate = "destination_signature"
            destination_signature = trace.destination = readers.signature(destination)
            trace.gate = "temp_artifact"
            if readers.has_temporary_source(source):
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
            leaves.append(CollisionLeaf(relative, source_signature, destination_signature, identity))
            trace.checked += 1
        return cls(tuple(leaves), token)

    def is_current(self, readers: CollisionLeafReaders,
                   claimed_source: Callable[[str, Signature], tuple[str, Signature]] | None = None,
                   trace: CollisionLeafTrace | None = None) -> bool:
        """Prove all members before claiming one or accepting the successor scan."""
        for index, leaf in enumerate(self.leaves):
            if trace is not None:
                trace.identity = leaf.remote
            paths = readers.paths(leaf.relative)
            if paths is None:
                return False
            source, destination = paths
            if readers.remote_identity(leaf.relative) != leaf.remote or \
                    not readers.matches(readers.signature(destination), leaf.destination):
                return False
            if index < self.index:
                if os.path.lexists(source):
                    return False
            else:
                active, before = claimed_source(source, leaf.source) if claimed_source else (source, leaf.source)
                if not readers.matches(readers.signature(active), before) or readers.has_temporary_source(source):
                    return False
        return True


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
