"""Plan and publish split-root directory merges without replacing existing data."""

from __future__ import annotations

import errno
import os
import stat
import sys
from dataclasses import dataclass, replace
from logging import Logger
from typing import TYPE_CHECKING, Callable, Mapping

from common import Constants
from system import SystemFile

from . import collision_claim, placement_publication
from .move_copy_ownership import AutomaticCopyPlacement
from .placement_artifacts import StagingArtifactBlocked, StagingArtifactScope, staging_artifacts_present
from .placement_namespace import PRIVATE_COLLISION_ARTIFACT, file_stamp
from .placement_observation import _MoveMutationTracker
from .retry_collision_admission import equivalent_leaf
from .placement_completion import MoveFromStagingResult
from .storage_geometry import linux_mountinfo_roots, path_is_within, retry_root_layout_is_disjoint, retry_root_logical_scopes


if TYPE_CHECKING:
    from .collision_work import CollisionWork


_MAX_REUSED_NAMES = 1024
_MAX_PLANNED_DEPTH = 32


def safe_existing_directory(path: str, identity: tuple[int, ...] | None = None) -> bool:
    try:
        info = os.lstat(path)
    except OSError:
        return False
    return stat.S_ISDIR(info.st_mode) and (identity is None or (info.st_dev, info.st_ino) == identity)


def safe_merge_child(parent: str, name: str) -> str | None:
    """Resolve one immediate child under a currently ordinary directory."""
    if not name or name in (".", "..") or os.sep in name or (os.altsep and os.altsep in name):
        return None
    try:
        candidate = os.path.normpath(os.path.join(parent, name))
        root = os.path.abspath(parent)
        if os.path.normcase(os.path.commonpath([root, candidate])) == os.path.normcase(root) and \
                safe_existing_directory(parent):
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
class MergeScope:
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
        return (retry_root_layout_is_disjoint(
            os.path.basename(self.source), self.staging_root, self.final_root, self.peer_roots, mounts,
        ) and not any(path_is_within(point, target) for _, _, point in mounts for target in (self.source, self.final)))


    def leaf_is_stopped(self, source: str, stopped: Callable[[str], bool]) -> bool:
        name = os.path.relpath(source, self.staging_root).replace(os.sep, "/")
        for path in retry_root_logical_scopes(name, self.staging_root, self.final_root):
            parts = path.split("/")
            if any(stopped("/".join(parts[:end])) for end in range(1, len(parts) + 1)):
                return True
        return False


@dataclass(frozen=True)
class PlannedLeaf:
    name: str
    stage_stamp: tuple[int, int, int, int, int, int]
    lftp_payload_stamp: tuple[int, ...] | None


@dataclass(frozen=True)
class PlannedDirectory:
    source: str
    final: str
    source_stamp: tuple[int, ...]
    final_stamp: tuple[int, ...]
    children: tuple[PlannedDirectory | PlannedLeaf, ...]

    def is_current(self) -> bool:
        return _directory_stamp(self.source) == self.source_stamp and _directory_stamp(self.final) == self.final_stamp

    def same_directories(self) -> bool:
        return (safe_existing_directory(self.source, self.source_stamp[:2]) and
                safe_existing_directory(self.final, self.final_stamp[:2]))


@dataclass(frozen=True)
class MergePreflight:
    scope: MergeScope
    root: PlannedDirectory

    def is_current(self) -> bool:
        return self.scope.layout_is_disjoint() and self.root.is_current()


    def native_plan(self, current: Callable[[], bool]) -> NativeMergePlan | None:
        """Retain the bounded receipt while its native leaf handoffs settle."""
        leaves: dict[str, PlannedNativeLeaf] = {}

        def visit(directory: PlannedDirectory, ancestors: tuple[PlannedDirectory, ...]) -> bool:
            lineage = (*ancestors, directory)
            for child in directory.children:
                if isinstance(child, PlannedDirectory):
                    if not visit(child, lineage):
                        return False
                else:
                    if child.lftp_payload_stamp is not None:
                        return False
                    leaf = PlannedNativeLeaf(self.scope, lineage, child)
                    leaves[leaf.relative] = leaf
            return True

        if not visit(self.root, ()) or not leaves:
            return None
        if not self.is_current():
            raise placement_publication.MovePublicationDeferred()
        return NativeMergePlan(self.scope, current, leaves)


@dataclass
class NativeMergePlan:
    scope: MergeScope
    is_current: Callable[[], bool]
    remaining: dict[str, PlannedNativeLeaf]

    @property
    def root(self) -> str:
        return os.path.basename(self.scope.source)


@dataclass(frozen=True)
class PlannedNativeLeaf:
    scope: MergeScope
    lineage: tuple[PlannedDirectory, ...]
    leaf: PlannedLeaf

    @property
    def source(self) -> str:
        return os.path.join(self.lineage[-1].source, self.leaf.name)

    @property
    def relative(self) -> str:
        return os.path.relpath(self.source, self.scope.source)

    def anchors_are_current(self, anchors: tuple[int, int]) -> bool:
        parent = self.lineage[-1]
        stage, final = (os.fstat(fd) for fd in anchors)
        return ((stage.st_dev, stage.st_ino) == parent.source_stamp[:2]
                and (final.st_dev, final.st_ino) == parent.final_stamp[:2])

    def can_rename(self) -> bool:
        try:
            return (self.scope.layout_is_disjoint() and all(parent.same_directories() for parent in self.lineage)
                    and file_stamp(os.lstat(self.source)) == self.leaf.stage_stamp
                    and not staging_artifacts_present(self.source))
        except OSError:
            return False


    def remove_empty_stage_parents(
            self, other_custody: Callable[[str, str], bool],
    ) -> placement_publication.MergedDirectorySync | None:
        """Retire the unchanged empty lineage while its leaf is already durable."""
        sync = None
        for index in reversed(range(len(self.lineage))):
            parent = self.lineage[index]
            if (other_custody(parent.source, parent.final)
                    or not all(ancestor.same_directories() for ancestor in self.lineage[:index + 1])):
                break
            try:
                candidate = placement_publication.MergedDirectorySync.bind(parent.source, parent.final)
                if candidate is None or not remove_empty_stage(parent.source, None):
                    break
            except OSError:
                if sync is None:
                    raise
                break  # Keep the durability receipt for the directory already removed.
            sync = candidate
        return sync


def read_merge_preflight(
        scope: MergeScope, artifacts: StagingArtifactScope, cancelled: Callable[[], bool],
) -> MergePreflight | None:
    """Plan regular leaf publication through existing split directories on the placement lane."""
    if not scope.layout_is_disjoint():
        return None
    staging_root = os.path.realpath(scope.staging_root)
    stage_remaining = final_remaining = _MAX_REUSED_NAMES

    def entries(path: str, stage: bool, device: int) -> dict[str, os.stat_result] | None:
        nonlocal stage_remaining, final_remaining
        names = {}
        with os.scandir(path) as children:
            for entry in children:
                if cancelled():
                    raise OSError(errno.EAGAIN, "merge preflight superseded")
                remaining = stage_remaining if stage else final_remaining
                if remaining == 0 or PRIVATE_COLLISION_ARTIFACT.fullmatch(entry.name):
                    return None
                if stage:
                    stage_remaining -= 1
                else:
                    final_remaining -= 1
                info = entry.stat(follow_symlinks=False)
                if info.st_dev != device or not (stat.S_ISREG(info.st_mode) or stat.S_ISDIR(info.st_mode)):
                    return None
                if stage:
                    artifacts.check_entry(entry.path, info, staging_root)
                names[entry.name] = info
        return names

    def plan(source: str, final: str, depth: int) -> PlannedDirectory | None:
        if depth > _MAX_PLANNED_DEPTH:
            return None
        source_stamp, final_stamp = _directory_stamp(source), _directory_stamp(final)
        if source_stamp is None or final_stamp is None:
            raise OSError(errno.EAGAIN, "merge roots changed")
        staged = entries(source, True, source_stamp[0])
        if staged is None:
            return None
        placed = entries(final, False, final_stamp[0])
        if placed is None:
            return None
        children: list[PlannedDirectory | PlannedLeaf] = []
        for name, info in sorted(staged.items()):
            target = placed.get(name)
            if stat.S_ISDIR(info.st_mode):
                if target is None or not stat.S_ISDIR(target.st_mode):
                    return None
                nested = plan(os.path.join(source, name), os.path.join(final, name), depth + 1)
                if nested is None:
                    return None
                children.append(nested)
            else:
                if target is not None:
                    return None
                sibling = staged.get(name + Constants.LFTP_TEMP_FILE_SUFFIX)
                stamp = file_stamp(sibling) if sibling is not None and stat.S_ISREG(sibling.st_mode) else None
                children.append(PlannedLeaf(name, file_stamp(info), stamp))
        result = PlannedDirectory(source, final, source_stamp, final_stamp, tuple(children))
        if not result.is_current():
            raise OSError(errno.EAGAIN, "merge directories changed while planning")
        return result

    root = plan(scope.source, scope.final, 0)
    if cancelled():
        raise OSError(errno.EAGAIN, "merge preflight superseded")
    return MergePreflight(scope, root) if root is not None else None


def claim_intersects_tree(claim: collision_claim.CollisionClaim | None, source: str, final: str) -> bool:
    return claim is not None and path_is_within(claim.original, source) and path_is_within(claim.destination, final)


def prepare_merge(
    name: str, source: str, final: str, staging_root: str, final_root: str,
    peer_roots: Callable[[], tuple[str | None, ...]], remote_source: Callable[[], SystemFile | None],
    copy: AutomaticCopyPlacement, claim: collision_claim.CollisionClaim | None,
) -> MergePreflight | None:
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
    scope = MergeScope(source, final, staging_root, final_root, peer_roots())
    artifacts = StagingArtifactScope(staging_root, source, remote)
    future = copy.check_merge_preflight(
        (scope, id(remote)), lambda cancelled: read_merge_preflight(scope, artifacts, cancelled),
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


@dataclass(frozen=True)
class MergeCommit:
    proof: MergePreflight
    bind_namespace: Callable[[Callable[[], bool]], None]
    publish: Callable[[Callable[[], object]], bool]
    stopped: Callable[[str], bool] | None = None

    def bind_parents(
            self, parents: tuple[PlannedDirectory, ...], *, leaf: PlannedLeaf | None = None,
    ) -> Callable[[], bool]:
        def current() -> bool:
            if not all(parent.same_directories() for parent in parents):
                return False
            if leaf is None:
                return True
            source = os.path.join(parents[-1].source, leaf.name)
            if self.stopped is not None and self.proof.scope.leaf_is_stopped(source, self.stopped):
                return False
            try:
                return (file_stamp(os.lstat(source)) == leaf.stage_stamp and
                        not staging_artifacts_present(source, lftp_payload_stamp=leaf.lftp_payload_stamp))
            except OSError:
                return False

        self.bind_namespace(current)
        return current


class DirectoryMerge:
    """Traverse one split root, applying native publication and collision custody."""

    def __init__(
        self, pair_id: str | None, tracker: _MoveMutationTracker | None, logger: Logger,
        publish_leaf: Callable[[str, str], None], collisions: CollisionWork,
        *, claim_leaf: Callable[[str, str, os.stat_result, os.stat_result], bool] | None = None,
        held_claim: Callable[[], collision_claim.CollisionClaim | None] | None = None,
        scratch_directory: Callable[[], str | None] | None = None,
        required_sources: set[str] | None = None, defer_sync: bool = False,
        resume: Mapping[str, tuple[str, ...]] | None = None,
        claim_limit: int,
    ) -> None:
        self._pair = pair_id
        self._tracker = tracker
        self._logger = logger
        self._publish_leaf = publish_leaf
        self._collisions = collisions
        self._claim_leaf = claim_leaf
        self._held_claim = held_claim
        self._scratch_directory = scratch_directory
        self._required = required_sources
        self._defer_sync = defer_sync
        self._resume = resume or {}
        self._claim_limit = claim_limit
        self._pending_collision = False

    def run(
        self, source: str, final: str, *, planned: MergeCommit | None = None,
    ) -> MoveFromStagingResult | placement_publication.MergedDirectorySync:
        self._pending_collision = False
        if planned is not None:
            proof = planned.proof
            if (source, final) != (proof.scope.source, proof.scope.final) or not proof.is_current():
                raise placement_publication.MovePublicationDeferred()
            self._publish_planned(planned, proof.root, ())
            return MoveFromStagingResult.COMPLETED
        merged = self._merge(source, final)
        if isinstance(merged, placement_publication.MergedDirectorySync):
            return merged
        if merged:
            return MoveFromStagingResult.COMPLETED
        return MoveFromStagingResult.DEFERRED if self._pending_collision else MoveFromStagingResult.CONFLICT

    def _publish_planned(
            self, commit: MergeCommit, directory: PlannedDirectory, ancestors: tuple[PlannedDirectory, ...],
    ) -> None:
        if ancestors and (not directory.is_current() or not all(parent.same_directories() for parent in ancestors)):
            raise placement_publication.MovePublicationDeferred()
        lineage = (*ancestors, directory)
        for child in directory.children:
            if isinstance(child, PlannedDirectory):
                self._publish_planned(commit, child, lineage)
                continue
            source = os.path.join(directory.source, child.name)
            final = os.path.join(directory.final, child.name)
            current = commit.bind_parents(lineage, leaf=child)
            if not current() or os.path.lexists(final):
                raise placement_publication.MovePublicationDeferred()
            self._publish_leaf(source, final)

        commit.bind_parents(lineage)
        removed = False

        def remove() -> None:
            nonlocal removed
            removed = remove_empty_stage(directory.source, self._tracker)

        if not commit.publish(remove) or not removed:
            raise placement_publication.MovePublicationDeferred()
        _sync_merged_directories(directory.source, directory.final)

    def _legacy_children(self, source: str, final: str) -> tuple[str, ...] | None:
        placement_publication.reject_nested_mounts_or_reparse_points(source)
        scratch = self._scratch_directory() if self._scratch_directory is not None else None
        placement_publication.reject_nested_mounts_or_reparse_points(
            final, ignored_private_directory=scratch if isinstance(scratch, str) else None,
        )
        claim = self._collisions.claim
        disposition = self._collisions.settle_for_tree(source, final, self._tracker)
        if disposition == "equal" and self._required is not None and claim is not None:
            self._required.discard(claim.original)
        if disposition in ("pending", "retry"):
            self._pending_collision = True
        if disposition == "retry" or (disposition == "terminal" and self._held_claim is not None
                                       and claim is self._held_claim()):
            return None
        if disposition == "failed":
            raise OSError(errno.EAGAIN, "collision claim could not be safely restored")
        if has_required_source(self._required, source, missing=True):
            return None
        children = self._resume.get(source)
        if children is not None:
            return children
        return recover_and_list_children(
            source, self._pair, self._collisions.claim, self._tracker, self._logger, claim_limit=self._claim_limit,
        )

    def _merge(
        self, source: str, final: str,
    ) -> bool | placement_publication.MergedDirectorySync:
        if not safe_existing_directory(source) or not safe_existing_directory(final):
            raise OSError(errno.ELOOP, "directory merge encountered unsafe path")
        sync = None
        if self._defer_sync and self._collisions.idle() and self._collisions.settlement is None:
            sync = placement_publication.MergedDirectorySync.bind(source, final)
        children = self._legacy_children(source, final)
        if children is None:
            return False

        for index, name in enumerate(children):
            staged = safe_merge_child(source, name)
            placed = safe_merge_child(final, name)
            if staged is None or placed is None:
                raise OSError(errno.ELOOP, "directory merge child escapes root", name)
            active = self._collisions.claim
            if active is not None and os.path.normcase(os.path.abspath(staged)) == \
                    os.path.normcase(os.path.abspath(active.private)):
                continue
            try:
                staged_info = os.lstat(staged)
            except FileNotFoundError:
                if has_required_source(self._required, staged):
                    return False
                continue
            try:
                placed_info = os.lstat(placed)
            except FileNotFoundError:
                self._publish_leaf(staged, placed)
                continue
            if stat.S_ISDIR(staged_info.st_mode) and stat.S_ISDIR(placed_info.st_mode):
                nested = self._merge(staged, placed)
                if isinstance(nested, placement_publication.MergedDirectorySync):
                    resume_at = index + 1 if nested.source == staged else index
                    return replace(nested, remaining_children=(*nested.remaining_children, (source, children[resume_at:])))
                if not nested and has_required_source(self._required, staged):
                    return False
            elif (equivalent_leaf(staged_info, placed_info) and self._collisions.cached_outcome(staged, placed) is None):
                self._pending_collision = True
                if self._claim_leaf is not None and self._claim_leaf(staged, placed, staged_info, placed_info):
                    return False
                self._collisions.compare_leaf(staged, placed, self._pair, self._tracker)

        # A required collision stays authoritative even if its Stage name disappears.
        if has_required_source(self._required, source) or not remove_empty_stage(source, self._tracker):
            return False
        if sync is not None and self._collisions.idle():
            return sync
        _sync_merged_directories(source, final)
        return True


def _sync_merged_directories(source: str, final: str) -> None:
    placement_publication.sync_directory_if_supported(os.path.dirname(source))
    placement_publication.sync_directory_if_supported(final)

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
