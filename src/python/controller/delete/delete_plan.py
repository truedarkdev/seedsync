"""Plan the exact local paths for an admitted Delete Local command."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
import os
import stat
from typing import Callable, NamedTuple

from common import Constants
from lftp import LftpError


class LocalDeleteTargets(NamedTuple):
    primary: tuple[str, str]
    additional: tuple[tuple[str, str, bool], ...]
    count: int


def locate_local_delete_targets(
        final_root: str, staging_root: str | None, relative_name: str, recursive: bool,
        safe_candidate: Callable[[str, str], str | None], fallback: Callable[[], tuple[str, str]],
) -> LocalDeleteTargets:
    """Select physical locations in Final-first order before starting the worker."""
    targets: list[tuple[str, str, bool]] = []
    seen: set[str] = set()
    for root in (final_root, staging_root):
        if not isinstance(root, str) or not root:
            continue
        names = [relative_name]
        if not recursive and root == staging_root:
            direct = safe_candidate(root, relative_name)
            if direct is None:
                raise LftpError("Delete Local target is unsafe")
            if not os.path.lexists(direct):
                names.append(relative_name + Constants.LFTP_TEMP_FILE_SUFFIX)
        for name in names:
            candidate = safe_candidate(root, name)
            if candidate is None:
                raise LftpError("Delete Local target is unsafe")
            try:
                info = os.lstat(candidate)
            except FileNotFoundError:
                continue
            except OSError as error:
                raise LftpError("Delete Local target could not be verified") from error
            try:
                root_info = os.lstat(root)
            except OSError as error:
                raise LftpError("Delete Local root could not be verified") from error
            if stat.S_ISLNK(root_info.st_mode) or not stat.S_ISDIR(root_info.st_mode) or \
                    stat.S_ISLNK(info.st_mode) or bool(stat.S_ISDIR(info.st_mode)) != recursive or \
                    (not recursive and not stat.S_ISREG(info.st_mode)):
                raise LftpError("Delete Local target type or root is unsafe")
            identity = _path_identity(candidate)
            if identity in seen:
                continue
            seen.add(identity)
            targets.append((root, name, recursive))
            if not recursive:
                break
    if not targets:
        return LocalDeleteTargets(fallback(), (), 0)
    root, name, _ = targets[0]
    return LocalDeleteTargets((root, name), tuple(targets[1:]), len(targets))


class LocalDeleteMode(Enum):
    WORKER = "delete_local_process"
    METADATA_REPAIR = "failed_move_metadata_repair"
    MISSING = "missing"


@dataclass(frozen=True)
class LocalDeletePlan:
    primary_target: tuple[str, str]
    additional_targets: tuple[tuple[str, str, bool], ...]
    artifact_paths: tuple[str, ...]
    artifact_root: str | None
    delete_primary: bool
    requires_absence_proof: bool
    mode: LocalDeleteMode


def plan_local_delete(
        primary: tuple[str, str], additional: tuple[tuple[str, str, bool], ...], count: int,
        artifacts: tuple[str, ...], artifact_root: str | None, *, modeled_local: bool, move_failed: bool,
) -> LocalDeletePlan:
    if artifacts and count:
        physical_paths = {_path_identity(os.path.join(root, name)) for root, name, _ in additional}
        physical_paths.add(_path_identity(os.path.join(*primary)))
        artifacts = tuple(path for path in artifacts if _path_identity(path) not in physical_paths)

    delete_primary = count > 0 or modeled_local
    requires_absence_proof = not delete_primary and move_failed
    mode = LocalDeleteMode.WORKER
    if not delete_primary and not artifacts:
        mode = LocalDeleteMode.METADATA_REPAIR if requires_absence_proof else LocalDeleteMode.MISSING
    return LocalDeletePlan(primary, additional, artifacts, artifact_root, delete_primary, requires_absence_proof, mode)


def _path_identity(path: str) -> str:
    return os.path.normcase(os.path.realpath(path))
