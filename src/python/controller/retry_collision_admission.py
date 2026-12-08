"""Filesystem proof for the exact prepared claim in a manual Retry Move."""

from dataclasses import dataclass
import os
import stat

from . import collision_claim
from .collision_claim import CollisionClaim
from .storage_geometry import move_path_parts, path_is_within, safe_local_candidate


def equivalent_leaf(source: os.stat_result, final: os.stat_result) -> bool:
    """Compare the regular-file identity LFTP can preserve without proving equal bytes."""
    return stat.S_ISREG(source.st_mode) and stat.S_ISREG(final.st_mode) and source.st_size == final.st_size and \
        source.st_mtime_ns // 1_000_000_000 == final.st_mtime_ns // 1_000_000_000


def _directory_identity(path: str) -> tuple[int, int] | None:
    if safe_local_candidate(os.path.dirname(path), os.path.basename(path)) != path:
        return None
    try:
        value = os.lstat(path)
    except OSError:
        return None
    return (value.st_dev, value.st_ino) if stat.S_ISDIR(value.st_mode) else None


@dataclass(frozen=True)
class RetryCollisionPaths:
    source: str
    final: str
    claimed: tuple[str, str, str]

    @classmethod
    def bind(cls, source: str, final: str, claim: CollisionClaim, pair_id: str | None) -> "RetryCollisionPaths | None":
        sidecar_path = claim.sidecar
        if sidecar_path is None or claim.pair_id != pair_id or not path_is_within(claim.original, source) or \
                os.path.dirname(claim.private) != os.path.dirname(claim.original) or \
                sidecar_path != collision_claim.claim_sidecar_path(claim.private):
            return None
        original, private, sidecar = tuple(
            os.path.relpath(path, source).replace(os.sep, "/")
            for path in (claim.original, claim.private, sidecar_path)
        )
        parts = move_path_parts(original)
        if parts is None or os.path.join(final, *parts) != claim.destination:
            return None
        return cls(source, final, (original, private, sidecar))

    def owns_claim(self, claim: CollisionClaim) -> bool:
        original, private, _ = self.claimed
        if safe_local_candidate(self.source, original) != claim.original or \
                safe_local_candidate(self.final, original) != claim.destination or \
                safe_local_candidate(self.source, private) != claim.private or os.path.lexists(claim.original):
            return False
        try:
            return collision_claim.path_signature(claim.private)[:2] == claim.source_signature[:2] and \
                collision_claim.read_sidecar(claim.sidecar) == (os.path.basename(claim.original), claim.pair_id)
        except OSError:
            return False


@dataclass(frozen=True)
class RetryCollisionWitness:
    source: tuple[int, int]
    final: tuple[int, int]

    def is_current(self, paths: RetryCollisionPaths) -> bool:
        return _directory_identity(paths.source) == self.source and _directory_identity(paths.final) == self.final


@dataclass(frozen=True)
class RetryCollisionAdmission:
    paths: RetryCollisionPaths
    remaining: frozenset[str]

    @classmethod
    def capture(cls, paths: RetryCollisionPaths, relatives: tuple[str, ...]) -> "RetryCollisionAdmission | None":
        remaining = set()
        for relative in relatives:
            if relative == paths.claimed[0]:
                continue
            parts = move_path_parts(relative)
            if parts is None:
                return None
            remaining.add(os.path.join(paths.source, *parts))
        return cls(paths, frozenset(remaining))

    def inspect_retry_collision_admission(self, claim: CollisionClaim) -> RetryCollisionWitness | None:
        source = _directory_identity(self.paths.source)
        final = _directory_identity(self.paths.final)
        if source is None or final is None or not self.paths.owns_claim(claim):
            return None
        if not all(self._inspect_leaf(path) for path in self.remaining):
            return None
        return RetryCollisionWitness(source, final)

    def _inspect_leaf(self, path: str) -> bool:
        relative = os.path.relpath(path, self.paths.source)
        if safe_local_candidate(self.paths.source, relative) != path:
            return False
        final = safe_local_candidate(self.paths.final, relative)
        if final is None:
            return False
        try:
            return equivalent_leaf(os.lstat(path), os.lstat(final))
        except OSError:
            return False
