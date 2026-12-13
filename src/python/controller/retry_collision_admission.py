"""Filesystem proof for the exact prepared claim in a manual Retry Move."""

from dataclasses import dataclass
import os
import stat

from . import collision_claim
from .collision_claim import CollisionClaim, Signature
from .storage_geometry import path_is_within, placement_path_parts, resolve_placement_paths, safe_local_candidate


def equivalent_leaf(source: os.stat_result, final: os.stat_result) -> bool:
    """Compare the regular-file identity LFTP can preserve without proving equal bytes."""
    return stat.S_ISREG(source.st_mode) and stat.S_ISREG(final.st_mode) and source.st_size == final.st_size and \
        source.st_mtime_ns // 1_000_000_000 == final.st_mtime_ns // 1_000_000_000


def collision_sources(
        source: str, relatives: tuple[str, ...] | None, held: CollisionClaim | None = None,
) -> set[str] | None:
    if relatives is None:
        return None
    sources = set()
    for relative in relatives:
        parts = () if relative == "" else placement_path_parts(relative)
        if parts is None:
            return None
        sources.add(os.path.join(source, *parts))
    if held is not None and path_is_within(held.original, source):
        sources.add(held.original)
    return sources


def collision_leaf_destination(source: str, final: str, leaf: str) -> str | None:
    if leaf == source:
        return final
    try:
        relative = os.path.relpath(leaf, source)
    except ValueError:
        return None
    paths = resolve_placement_paths(source, final, relative)
    return paths[3] if paths is not None and paths[2] == leaf else None


def collision_sources_match(
        source: str, final: str, sources: set[str] | frozenset[str], held: CollisionClaim | None = None,
) -> bool:
    for leaf in sources:
        destination = collision_leaf_destination(source, final, leaf)
        if destination is None:
            return False
        try:
            if equivalent_leaf(os.lstat(leaf), os.lstat(destination)):
                continue
        except FileNotFoundError:
            if held is not None and held_collision_leaf_matches(held, leaf, destination):
                continue
        except OSError:
            pass
        return False
    return True


def held_collision_leaf_matches(claim: CollisionClaim, source: str, final: str) -> bool:
    """Prove current custody for placement. Comparison and retirement still check the bytes."""
    if (source, final) != (claim.original, claim.destination):
        return False
    binding = RetryCollisionPaths.bind(os.path.dirname(source), os.path.dirname(final), claim, claim.pair_id)
    stamp = binding.owned_source_stamp(claim) if binding is not None else None
    if stamp is None or not collision_claim.signatures_match(stamp, claim.source_signature):
        return False
    try:
        return collision_claim.signatures_match(collision_claim.path_signature(final), claim.destination_signature)
    except OSError:
        return False


def _directory_identity(path: str) -> tuple[int, int] | None:
    if os.path.normpath(path) != path or placement_path_parts(os.path.basename(path)) is None:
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
        parts = placement_path_parts(original)
        if parts is None or os.path.join(final, *parts) != claim.destination:
            return None
        return cls(source, final, (original, private, sidecar))

    def owned_source_stamp(self, claim: CollisionClaim) -> Signature | None:
        original, private, _ = self.claimed
        if resolve_placement_paths(self.source, self.final, original) != (
                self.source, self.final, claim.original, claim.destination
        ) or safe_local_candidate(self.source, private) != claim.private:
            return None
        try:
            try:
                os.lstat(claim.original)
                return None
            except FileNotFoundError:
                pass
            stamp = collision_claim.path_signature(claim.private)
            if stamp[:2] == claim.source_signature[:2] and collision_claim.read_sidecar(claim.sidecar) == (
                    os.path.basename(claim.original), claim.pair_id):
                return stamp
        except OSError:
            pass
        return None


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
        remaining = collision_sources(paths.source, tuple(path for path in relatives if path != paths.claimed[0]))
        if remaining is None or paths.source in remaining:
            return None
        return cls(paths, frozenset(remaining))

    def inspect_retry_collision_admission(self, claim: CollisionClaim) -> RetryCollisionWitness | None:
        source = _directory_identity(self.paths.source)
        final = _directory_identity(self.paths.final)
        if source is None or final is None or self.paths.owned_source_stamp(claim) is None:
            return None
        if not collision_sources_match(self.paths.source, self.paths.final, self.remaining):
            return None
        return RetryCollisionWitness(source, final)
