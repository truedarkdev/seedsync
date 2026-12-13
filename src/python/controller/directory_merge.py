"""Plan and publish split-root directory merges without replacing existing data."""

from __future__ import annotations

import errno
import os
import stat
import sys
from dataclasses import dataclass, replace
from enum import Enum, auto
from logging import Logger
from typing import Callable, Mapping

from system import SystemFile

from . import collision_claim, placement_publication
from .move_copy_ownership import AutomaticCopyPlacement
from .placement_artifacts import StagingArtifactBlocked, StagingArtifactScope
from .placement_namespace import PRIVATE_COLLISION_ARTIFACT, file_stamp
from .placement_observation import _MoveMutationTracker
from .retry_collision_admission import equivalent_leaf
from .storage_geometry import linux_mountinfo_roots, path_is_within, retry_root_layout_is_disjoint


_MAX_REUSED_NAMES = 1024


def safe_existing_directory(path: str, identity: tuple[int, ...] | None = None) -> bool:
    try:
        info = os.lstat(path)
    except OSError:
        return False
    return stat.S_ISDIR(info.st_mode) and (identity is None or (info.st_dev, info.st_ino) == identity)


def safe_merge_child(parent: str, name: str, identity: tuple[int, ...] | None = None) -> str | None:
    """Resolve one immediate child under a currently ordinary directory."""
    if not name or name in (".", "..") or os.sep in name or (os.altsep and os.altsep in name):
        return None
    try:
        candidate = os.path.normpath(os.path.join(parent, name))
        root = os.path.abspath(parent)
        if os.path.normcase(os.path.commonpath([root, candidate])) == os.path.normcase(root) and \
                safe_existing_directory(parent, identity):
            return candidate
    except (OSError, ValueError):
        pass
    return None


def _directory_stamp(path: str) -> tuple[int, ...] | None:
    try:
        info = os.lstat(path)
    except OSError:
        return None
    return file_stamp(info) if stat.S_ISDIR(info.st_mode) and info.st_ino else None


@dataclass(frozen=True)
class FlatMergeScope:
    source: str
    final: str
    staging_root: str
    final_root: str
    peer_roots: tuple[str | None, ...]

    def layout_is_disjoint(self) -> bool:
        try:
            mounts = linux_mountinfo_roots()
        except (OSError, ValueError):
            return False
        return retry_root_layout_is_disjoint(
            os.path.basename(self.source), self.staging_root, self.final_root, self.peer_roots, mounts,
        )


@dataclass(frozen=True)
class FlatMergePreflight:
    scope: FlatMergeScope
    source_stamp: tuple[int, ...]
    final_stamp: tuple[int, ...]
    children: tuple[str, ...]

    def is_current(self) -> bool:
        return (self.scope.layout_is_disjoint() and _directory_stamp(self.scope.source) == self.source_stamp
                and _directory_stamp(self.scope.final) == self.final_stamp)

    def parents_are_current(self) -> bool:
        return (safe_existing_directory(self.scope.source, self.source_stamp[:2]) and
                safe_existing_directory(self.scope.final, self.final_stamp[:2]))


def read_flat_merge_preflight(
        scope: FlatMergeScope, artifacts: StagingArtifactScope, cancelled: Callable[[], bool],
) -> FlatMergePreflight | None:
    """Observe bounded, collision-free regular children and their split roots."""
    if not scope.layout_is_disjoint():
        return None
    source_stamp, final_stamp = _directory_stamp(scope.source), _directory_stamp(scope.final)
    if source_stamp is None or final_stamp is None:
        raise OSError(errno.EAGAIN, "merge roots changed")
    staging_root = os.path.realpath(scope.staging_root)

    def entries(path: str, stage: bool) -> set[str] | None:
        names = set()
        with os.scandir(path) as children:
            for entry in children:
                if cancelled():
                    raise OSError(errno.EAGAIN, "merge preflight superseded")
                if len(names) >= _MAX_REUSED_NAMES or PRIVATE_COLLISION_ARTIFACT.fullmatch(entry.name):
                    return None
                info = entry.stat(follow_symlinks=False)
                if not stat.S_ISREG(info.st_mode):
                    return None
                if stage:
                    artifacts.check_entry(entry.path, info, staging_root)
                names.add(entry.name)
        return names

    staged = entries(scope.source, True)
    if staged is None:
        return None
    final = entries(scope.final, False)
    if final is None or not staged.isdisjoint(final):
        return None
    if cancelled():
        raise OSError(errno.EAGAIN, "merge preflight superseded")
    return FlatMergePreflight(scope, source_stamp, final_stamp, tuple(sorted(staged)))


def claim_intersects_tree(claim: collision_claim.CollisionClaim | None, source: str, final: str) -> bool:
    return claim is not None and path_is_within(claim.original, source) and path_is_within(claim.destination, final)


def prepare_flat_merge(
    name: str, source: str, final: str, staging_root: str, final_root: str,
    peer_roots: Callable[[], tuple[str | None, ...]], remote_source: Callable[[], SystemFile | None],
    copy: AutomaticCopyPlacement, claim: collision_claim.CollisionClaim | None,
) -> FlatMergePreflight | None:
    """Offer the existing placement lane a read-only preflight for an eligible merge."""
    if not sys.platform.startswith("linux") or os.path.basename(name) != name or \
            not safe_existing_directory(source) or not safe_existing_directory(final):
        return None
    attempt = copy.directory_recovery_attempt()
    # A prepared child may need this same lane to finish a legacy merge.
    if attempt is None or attempt.owns(()):
        return None
    remote = remote_source()
    if not isinstance(remote, SystemFile) or not remote.is_dir or claim_intersects_tree(claim, source, final):
        return None
    scope = FlatMergeScope(source, final, staging_root, final_root, peer_roots())
    artifacts = StagingArtifactScope(staging_root, source, remote)
    future = copy.check_merge_preflight(
        (scope, id(remote)), lambda cancelled: read_flat_merge_preflight(scope, artifacts, cancelled),
    )
    if future is None:
        raise placement_publication.MovePublicationDeferred()
    try:
        return future.result()
    except (StagingArtifactBlocked, FileNotFoundError) as error:
        raise placement_publication.MovePublicationDeferred() from error
    except OSError as error:
        if error.errno == errno.EAGAIN:
            raise placement_publication.MovePublicationDeferred() from error
        raise


class MergeResult(Enum):
    COMPLETED = auto()
    CONFLICT = auto()
    DEFERRED = auto()


class CollisionAction(Enum):
    CACHED = auto()
    COMPARE = auto()
    PARKED = auto()


@dataclass(frozen=True)
class ClaimSettlement:
    disposition: str | None
    held_for_retry: bool = False


@dataclass(frozen=True)
class MergeCollisions:
    """The collision owner supplies custody decisions for one merge."""

    active: Callable[[], collision_claim.CollisionClaim | None]
    settle: Callable[[str, str, collision_claim.CollisionClaim | None], ClaimSettlement]
    compare: Callable[[str, str, os.stat_result, os.stat_result], CollisionAction]
    can_bind_sync: Callable[[], bool]
    can_defer_sync: Callable[[], bool]


@dataclass(frozen=True)
class FlatMergeCommit:
    proof: FlatMergePreflight
    bind_namespace: Callable[[Callable[[], bool]], None]
    publish: Callable[[Callable[[], object]], bool]


class DirectoryMerge:
    """Traverse one split root, applying native publication and collision custody."""

    def __init__(
        self, pair_id: str | None, tracker: _MoveMutationTracker | None, logger: Logger,
        publish_leaf: Callable[[str, str], None], collisions: MergeCollisions,
        *, scratch_directory: Callable[[], str | None] | None = None,
        required_sources: set[str] | None = None, defer_sync: bool = False,
        resume: Mapping[str, tuple[str, ...]] | None = None,
        claim_limit: int,
    ) -> None:
        self._pair = pair_id
        self._tracker = tracker
        self._logger = logger
        self._publish_leaf = publish_leaf
        self._collisions = collisions
        self._scratch_directory = scratch_directory
        self._required = required_sources
        self._defer_sync = defer_sync
        self._resume = resume or {}
        self._claim_limit = claim_limit
        self._pending_collision = False

    def run(
        self, source: str, final: str, *, flat: FlatMergeCommit | None = None,
    ) -> MergeResult | placement_publication.MergedDirectorySync:
        self._pending_collision = False
        merged = self._merge(source, final, flat)
        if isinstance(merged, placement_publication.MergedDirectorySync):
            return merged
        if merged:
            return MergeResult.COMPLETED
        return MergeResult.DEFERRED if self._pending_collision else MergeResult.CONFLICT

    def _legacy_children(self, source: str, final: str) -> tuple[str, ...] | None:
        placement_publication.reject_nested_mounts_or_reparse_points(source)
        scratch = self._scratch_directory() if self._scratch_directory is not None else None
        placement_publication.reject_nested_mounts_or_reparse_points(
            final, ignored_private_directory=scratch if isinstance(scratch, str) else None,
        )
        claim = self._collisions.active()
        settlement = self._collisions.settle(source, final, claim)
        disposition = settlement.disposition
        if disposition == "equal" and self._required is not None and claim is not None:
            self._required.discard(claim.original)
        if disposition in ("pending", "retry"):
            self._pending_collision = True
        if disposition == "retry" or settlement.held_for_retry:
            return None
        if disposition == "failed":
            raise OSError(errno.EAGAIN, "collision claim could not be safely restored")
        if has_required_source(self._required, source, missing=True):
            return None
        children = self._resume.get(source)
        if children is not None:
            return children
        return recover_and_list_children(
            source, self._pair, self._collisions.active(), self._tracker, self._logger, claim_limit=self._claim_limit,
        )

    def _merge(
        self, source: str, final: str, flat: FlatMergeCommit | None = None,
    ) -> bool | placement_publication.MergedDirectorySync:
        sync = None
        source_parent = final_parent = None
        if flat is None:
            if not safe_existing_directory(source) or not safe_existing_directory(final):
                raise OSError(errno.ELOOP, "directory merge encountered unsafe path")
            if self._defer_sync and self._collisions.can_bind_sync():
                sync = placement_publication.MergedDirectorySync.bind(source, final)
            children = self._legacy_children(source, final)
            if children is None:
                return False
        else:
            proof = flat.proof
            if (source, final) != (proof.scope.source, proof.scope.final) or not proof.is_current():
                raise placement_publication.MovePublicationDeferred()
            flat.bind_namespace(proof.parents_are_current)
            children = proof.children
            source_parent, final_parent = proof.source_stamp[:2], proof.final_stamp[:2]

        for index, name in enumerate(children):
            staged = safe_merge_child(source, name, source_parent)
            placed = safe_merge_child(final, name, final_parent)
            if staged is None or placed is None:
                if flat is not None:
                    raise placement_publication.MovePublicationDeferred()
                raise OSError(errno.ELOOP, "directory merge child escapes root", name)
            active = self._collisions.active()
            if active is not None and os.path.normcase(os.path.abspath(staged)) == \
                    os.path.normcase(os.path.abspath(active.private)):
                continue
            try:
                staged_info = os.lstat(staged)
            except FileNotFoundError:
                if flat is not None:
                    raise placement_publication.MovePublicationDeferred()
                if has_required_source(self._required, staged):
                    return False
                continue
            if flat is not None and not stat.S_ISREG(staged_info.st_mode):
                raise placement_publication.MovePublicationDeferred()
            try:
                placed_info = os.lstat(placed)
            except FileNotFoundError:
                self._publish_leaf(staged, placed)
                continue
            if flat is not None:
                raise placement_publication.MovePublicationDeferred()
            if stat.S_ISDIR(staged_info.st_mode) and stat.S_ISDIR(placed_info.st_mode):
                nested = self._merge(staged, placed)
                if isinstance(nested, placement_publication.MergedDirectorySync):
                    resume_at = index + 1 if nested.source == staged else index
                    return replace(nested, remaining_children=(*nested.remaining_children, (source, children[resume_at:])))
                if not nested and has_required_source(self._required, staged):
                    return False
            elif equivalent_leaf(staged_info, placed_info):
                action = self._collisions.compare(staged, placed, staged_info, placed_info)
                if action is not CollisionAction.CACHED:
                    self._pending_collision = True
                if action is CollisionAction.PARKED:
                    return False

        # A required collision stays authoritative even if its Stage name disappears.
        if has_required_source(self._required, source) or not self._remove_stage(source, flat):
            return False
        if sync is not None and self._collisions.can_defer_sync():
            return sync
        placement_publication.sync_directory_if_supported(os.path.dirname(source))
        placement_publication.sync_directory_if_supported(final)
        return True

    def _remove_stage(self, source: str, flat: FlatMergeCommit | None) -> bool:
        if flat is None:
            return remove_empty_stage(source, self._tracker)
        removed = False

        def remove() -> None:
            nonlocal removed
            removed = remove_empty_stage(source, self._tracker)

        if not flat.publish(remove):
            raise placement_publication.MovePublicationDeferred()
        return removed


def has_required_source(paths: set[str] | None, scope: str, *, missing: bool = False) -> bool:
    return any(path_is_within(path, scope) and (not missing or not os.path.lexists(path))
               for path in paths or ())


def recover_and_list_children(
        source: str, pair_id: str | None, active: collision_claim.CollisionClaim | None,
        tracker: _MoveMutationTracker | None, logger: Logger, *, claim_limit: int,
) -> tuple[str, ...] | None:
    """Recover owned artifacts before offering ordinary merge entries.

    A small claim-free inventory can supply the worklist directly. Recovery
    can restore names, so any private artifact requires a fresh listing.
    None indicates the private-artifact bound was exceeded. The caller still
    checks each child and removes only an empty directory.
    """
    stamp = _directory_stamp(source) if sys.platform.startswith("linux") and active is None else None
    names: list[str] | None = [] if stamp is not None else None
    claims: dict[str, str] = {}
    sidecars: dict[str, str] = {}
    with os.scandir(source) as entries:
        for entry in entries:
            match = PRIVATE_COLLISION_ARTIFACT.fullmatch(entry.name)
            if match is None:
                if names is not None:
                    names.append(entry.name)
                    if len(names) > _MAX_REUSED_NAMES:
                        names = None
                continue
            names = None
            if len(claims) + len(sidecars) >= claim_limit:
                logger.warning("Too many private collision claim artifacts in '%s'; retaining them", source)
                return None
            token, suffix = match.groups()
            (sidecars if suffix else claims)[token] = entry.path
    if names is not None and _directory_stamp(source) == stamp:
        return tuple(sorted(names))

    for token in sorted(claims.keys() | sidecars.keys()):
        _restore_claim(source, pair_id, claims.get(token), sidecars.get(token), active, tracker, logger)
    active_paths = (active.private, active.sidecar) if active is not None else ()
    with os.scandir(source) as entries:
        return tuple(sorted(
            entry.name for entry in entries
            if entry.path not in active_paths and PRIVATE_COLLISION_ARTIFACT.fullmatch(entry.name) is None
        ))


def _restore_claim(
        source: str, pair_id: str | None, claim: str | None, sidecar: str | None,
        active: collision_claim.CollisionClaim | None, tracker: _MoveMutationTracker | None, logger: Logger,
) -> None:
    if claim is not None and active is not None and claim == active.private:
        return
    metadata = collision_claim.read_sidecar(sidecar) if sidecar else None
    if claim is None:
        logger.warning("Retaining unpaired private collision sidecar '%s'", sidecar)
        return
    try:
        if not stat.S_ISREG(os.lstat(claim).st_mode):
            raise OSError(errno.EINVAL, "claim is not a regular file")
    except OSError:
        logger.warning("Retaining unsafe private collision claim '%s'", claim)
        return
    if metadata is None:
        logger.warning("Retaining private collision claim '%s' without valid ownership sidecar", claim)
        return
    original_basename, owner = metadata
    original = safe_merge_child(source, original_basename)
    if original is None or owner != pair_id:
        logger.warning("Retaining private collision claim '%s' with foreign or unsafe ownership", claim)
        return
    try:
        collision_claim.restore_and_clear(original, claim, sidecar, owner, tracker)
    except OSError as error:
        logger.warning("Retaining private collision claim '%s': restore failed: %s", claim, error)


def remove_empty_stage(source: str, tracker: _MoveMutationTracker | None) -> bool:
    try:
        os.rmdir(source)
    except OSError as error:
        if error.errno in (errno.ENOTEMPTY, errno.EEXIST):
            return False
        raise
    if tracker is not None:
        tracker.mutated()
    return True
