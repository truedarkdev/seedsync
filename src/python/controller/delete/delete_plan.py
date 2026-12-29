"""Plan the exact local paths for an admitted Delete Local command."""

from __future__ import annotations

from contextlib import suppress
from dataclasses import dataclass, replace
from datetime import datetime
from enum import Enum
import os
import stat
from typing import TYPE_CHECKING, Callable, Iterator, Literal, NamedTuple

from common import Constants
from lftp import Lftp, LftpError
from model import ModelFile
from ..controller_persist import ControllerPersist, FolderIntentWrite
from ..storage_geometry import safe_local_candidate

if TYPE_CHECKING:
    from logging import Logger

    from ..collision_work import CollisionWork
    from ..lftp_status_intake import LftpStatusState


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


def absent_repair_blocker(
        file: ModelFile, *, pair_enabled: bool, terminal_failure: bool, scans_current: Callable[[], bool],
        status: LftpStatusState, poll_healthy: bool, staging_busy: Callable[[], bool], transfer_busy: Callable[[], bool],
) -> str | None:
    """Apply the exact metadata repair gates before planning any durable edit."""
    if file.path_pair_id is None or not pair_enabled:
        return "Final move reset requires an enabled path pair"
    if file.state != ModelFile.State.MOVE_FAILED or file.local_present or file.local_size is not None:
        return "Final move reset requires authoritative local absence"
    if not terminal_failure:
        return "Final move reset requires a terminal failure marker"
    if not file.remote_present or file.remote_size is None or not file.remote_has_transferable_content:
        return "Final move reset requires transferable remote content"
    if not scans_current():
        return "Final move reset requires current local and remote scans"
    expires = getattr(status, "expires_at", None)
    if (not poll_healthy or getattr(status, "retry_active", False)
            or not (getattr(status, "idle_authoritative", False) or isinstance(expires, datetime) and datetime.now() <= expires)):
        return "Final move reset requires current transfer status"
    if staging_busy():
        return "Final move reset is blocked by unresolved staging work"
    if transfer_busy():
        return "Final move reset is blocked by active transfer work"
    return None


def local_delete_collision(
        collisions: CollisionWork, *, colliding: bool, can_cancel: bool,
) -> Literal["ready", "waiting", "blocked"]:
    if not colliding or can_cancel and collisions.cancel_for_refresh():
        return "ready"
    settlement, comparison = collisions.settlement, collisions.comparison
    if (settlement is not None and (comparison is None or comparison.done())
            and settlement.attempt is not None and not settlement.attempt.done()):
        return "waiting"
    return "blocked"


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
    partial_size: int | None = None

    def prepare(self, *, auto_purge: bool = False) -> LocalDeletePlan:
        if auto_purge:
            return self._prepare_auto_purge()
        targets = locate_local_delete_targets(
            self.final_root, self.staging_root, self.relative_name, self.recursive,
        )
        artifact_root, artifacts = self._artifacts()
        plan = plan_local_delete(*targets, artifacts, artifact_root,
                                 modeled_local=self.modeled_local, move_failed=self.move_failed)
        paths = tuple(os.path.join(root, name) for root, name, _ in targets.additional) + plan.artifact_paths
        if targets.count:
            paths = (os.path.join(*targets.primary), *paths)
        if self.partial_size is not None:
            if (self.recursive or targets.count != 1 or plan.artifact_paths
                    or targets.primary[1] != _local_name(self.relative_name)):
                raise LftpError("Delete Local target could not be verified")
            entry = os.lstat(paths[0])
            if entry.st_size != self.partial_size or entry.st_nlink != 1 or not stat.S_ISREG(entry.st_mode):
                raise LftpError("Delete Local target could not be verified")
            return replace(plan, witness=(_witness(paths[0], entry),))
        return replace(plan, witness=tuple(_witness(path) for path in paths))

    def _artifacts(self) -> tuple[str | None, tuple[str, ...]]:
        root = self.artifact_root
        if self.recursive or not isinstance(root, str) or not root or not os.path.exists(root):
            return None, ()
        return root, Lftp.get_safe_file_artifact_delete_paths(root, self.relative_name)

    def remains_absent(self) -> bool:
        selected = _local_targets(self.final_root, self.staging_root, self.relative_name, self.recursive)
        return next(selected, None) is None and not self._artifacts()[1]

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

    def refusal(self, filename: str, repair_blocker: Callable[[], str | None]) -> tuple[str, int] | None:
        if self.plan.mode is LocalDeleteMode.MISSING:
            return f"File '{filename}' does not exist locally", 404
        if self.plan.requires_absence_proof and (message := repair_blocker()) is not None:
            return message, 409
        return None

    def authorize_metadata_repair(
            self, persist: ControllerPersist, path: str | None, folder: tuple[str, tuple[str, str]] | None,
            *, authority_current: Callable[[], bool], logger: Logger,
    ) -> tuple[str, int] | None:
        """Join saved-intent revocation only while the original absence is current."""
        conflict = ("Delete Local target could not be verified", 409)
        write_failed = ("Folder restart intent could not be revoked", 503)
        if self.plan.mode is not LocalDeleteMode.METADATA_REPAIR:
            return conflict

        def absent() -> bool:
            try:
                return authority_current() and self.scope.remains_absent() and authority_current()
            except (LftpError, OSError):
                return False

        if folder is None:
            return None if absent() else conflict
        if path is None:
            return write_failed
        folder_id, identity = folder
        edit = FolderIntentWrite(folder_id, None)

        def current() -> bool:
            return persist.folder_resume_intents.get(folder_id) == identity and absent()

        try:
            receipt = persist.write_current_folder_intent(path, edit, current)
        except (OSError, ValueError, TypeError):
            with suppress(Exception):
                logger.warning("Could not save folder restart intent", exc_info=True)
            return write_failed
        if receipt is None:
            return conflict
        # Atomic replacement can overlap a restored payload or checkpoint.
        # Keep the original in memory until absence is proved on both sides.
        if current():
            persist.join_folder_intent(receipt)
            return None
        persist.discard_folder_intent(receipt)
        try:
            # Write the latest state instead of reinstating a superseded intent.
            persist.to_file(path)
        except (OSError, ValueError, TypeError):
            with suppress(Exception):
                logger.warning("Could not restore folder restart intent", exc_info=True)
            return write_failed
        return conflict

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

    def verify_selected_leaf(self, path: str) -> None:
        expected = 0 if self.plan.mode is LocalDeleteMode.AUTO_PURGE else self.scope.partial_size
        if expected is not None:
            entry = os.lstat(path)
            if entry.st_size != expected or (_witness(path, entry),) != self.plan.witness:
                if self.plan.mode is LocalDeleteMode.AUTO_PURGE:
                    raise OSError("Auto-purge target changed before deletion")
                raise OSError("Delete Local target changed before deletion")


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
