"""Plan the exact local paths for an admitted Delete Local command."""

from __future__ import annotations

from dataclasses import dataclass, replace
from enum import Enum
import os
import stat
from typing import Iterator, NamedTuple

from common import Constants
from lftp import Lftp, LftpError
from ..storage_geometry import safe_local_candidate


class LocalDeleteTargets(NamedTuple):
    primary: tuple[str, str]
    additional: tuple[tuple[str, str, bool], ...]
    count: int


def locate_local_delete_targets(
        final_root: str, staging_root: str | None, relative_name: str, recursive: bool,
) -> LocalDeleteTargets:
    """Select physical locations in Final-first order before starting the worker."""
    targets: list[tuple[str, str, bool]] = []
    seen: set[str] = set()
    for root, name, candidate, _ in _local_targets(final_root, staging_root, relative_name, recursive):
        identity = _path_identity(candidate)
        if identity not in seen:
            seen.add(identity)
            targets.append((root, name, recursive))
    if not targets:
        return LocalDeleteTargets((final_root, _local_name(relative_name)), (), 0)
    root, name, _ = targets[0]
    return LocalDeleteTargets((root, name), tuple(targets[1:]), len(targets))


def _local_targets(
        final_root: str, staging_root: str | None, relative_name: str, recursive: bool,
) -> Iterator[tuple[str, str, str, os.stat_result]]:
    for root in dict.fromkeys((final_root, staging_root)):
        if not isinstance(root, str) or not root:
            continue
        names = (relative_name,)
        if not recursive and root == staging_root:
            names += (relative_name + Constants.LFTP_TEMP_FILE_SUFFIX,)
        for name in names:
            candidate = safe_local_candidate(root, name)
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
            yield root, name, candidate, info
            if not recursive:
                break


class LocalDeleteMode(Enum):
    WORKER = "delete_local_process"
    AUTO_PURGE = "auto_purge_process"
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
    witness: tuple[tuple[str, int, int, int, int], ...] = ()


@dataclass(frozen=True)
class LocalDeleteScope:
    final_root: str
    staging_root: str | None
    artifact_root: str | None
    relative_name: str
    recursive: bool
    modeled_local: bool
    move_failed: bool

    def prepare(self, *, auto_purge: bool = False) -> LocalDeletePlan:
        if auto_purge:
            return self._prepare_auto_purge()
        targets = locate_local_delete_targets(
            self.final_root, self.staging_root, self.relative_name, self.recursive,
        )
        artifact_root = self.artifact_root
        if self.recursive or not isinstance(artifact_root, str) or not artifact_root or not os.path.exists(artifact_root):
            artifact_root = None
        artifacts = Lftp.get_safe_file_artifact_delete_paths(artifact_root, self.relative_name) if artifact_root else ()
        plan = plan_local_delete(*targets, artifacts, artifact_root,
                                 modeled_local=self.modeled_local, move_failed=self.move_failed)
        paths = tuple(os.path.join(root, name) for root, name, _ in targets.additional) + plan.artifact_paths
        if targets.count:
            paths = (os.path.join(*targets.primary), *paths)
        return replace(plan, witness=tuple(_witness(path) for path in paths))

    def _prepare_auto_purge(self) -> LocalDeletePlan:
        selected = next(_local_targets(self.final_root, self.staging_root, self.relative_name, False), None)
        if selected is None or selected[3].st_size != 0:
            return LocalDeletePlan(
                (self.final_root, _local_name(self.relative_name)), (), (), None, False, False, LocalDeleteMode.MISSING,
            )
        root, name, path, entry = selected
        return LocalDeletePlan((root, name), (), (), None, True, False, LocalDeleteMode.AUTO_PURGE,
                               (_witness(path, entry),))


@dataclass(frozen=True)
class LocalDeleteProof:
    scope: LocalDeleteScope
    plan: LocalDeletePlan

    def recheck(self) -> None:
        try:
            current = self.scope.prepare(auto_purge=self.plan.mode is LocalDeleteMode.AUTO_PURGE)
        except LftpError as error:
            raise OSError("Delete Local target could not be verified") from error
        if current == self.plan:
            return
        # Preserve the existing missing-target failure when a selected entry
        # is gone. Other substitutions leave both locations untouched.
        current_paths = {path for path, *_ in current.witness}
        for path, *_ in self.plan.witness:
            if path not in current_paths and not os.path.lexists(path):
                raise FileNotFoundError(path)
        raise OSError("Delete Local target could not be verified")

    def verify_auto_purge_leaf(self, path: str) -> None:
        if self.plan.mode is LocalDeleteMode.AUTO_PURGE:
            entry = os.lstat(path)
            if entry.st_size != 0 or (_witness(path, entry),) != self.plan.witness:
                raise OSError("Auto-purge target changed before deletion")


def _local_name(relative_name: str) -> str:
    return os.path.join(*relative_name.split("/"))


def _witness(path: str, entry: os.stat_result | None = None) -> tuple[str, int, int, int, int]:
    if entry is None:
        entry = os.lstat(path)
    return path, entry.st_dev, entry.st_ino, stat.S_IFMT(entry.st_mode), entry.st_ctime_ns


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
