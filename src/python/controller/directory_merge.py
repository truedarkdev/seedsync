"""Inventory split-root merge children and retain unresolved private claims."""

from __future__ import annotations

import errno
import os
import stat
import sys
from dataclasses import dataclass
from logging import Logger
from typing import Callable

from . import collision_claim
from .placement_artifacts import StagingArtifactScope
from .placement_namespace import PRIVATE_COLLISION_ARTIFACT, file_stamp
from .placement_observation import _MoveMutationTracker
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
