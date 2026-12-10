"""Inventory split-root merge children and retain unresolved private claims."""

from __future__ import annotations

import errno
import os
import re
import stat
import sys
from logging import Logger

from . import collision_claim
from .placement_namespace import file_stamp
from .placement_observation import _MoveMutationTracker
from .storage_geometry import path_is_within


_PRIVATE_CLAIM = re.compile(r"\.seedsync-retire-([0-9a-f]{48})(\.json)?")
_MAX_REUSED_NAMES = 1024


def safe_existing_directory(path: str) -> bool:
    try:
        mode = os.lstat(path).st_mode
    except OSError:
        return False
    return stat.S_ISDIR(mode)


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
            match = _PRIVATE_CLAIM.fullmatch(entry.name)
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
            if entry.path not in active_paths and _PRIVATE_CLAIM.fullmatch(entry.name) is None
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
