"""Native no-replace placement, private payload publication and source retirement."""

from __future__ import annotations

from concurrent.futures import Future
from contextlib import ExitStack
from dataclasses import dataclass, replace
from enum import Enum, auto
import errno
from functools import partial
import os
import secrets
import shutil
import stat
import sys
import tempfile
from typing import Callable, Literal, Optional, Protocol, Tuple, TypeVar, cast

from . import retirement_journal
from .move_copy_ownership import MoveCopyAdmission
from .native_child_placement import NativeChildPlacement
from .placement_artifacts import StagingArtifactBlocked, StagingArtifactScope, StagingArtifactWitness, is_lftp_artifact
from .placement_manifest import TreeManifest, publication_tree_manifest, verify_published_tree
from .placement_namespace import (
    PRIVATE_COLLISION_ARTIFACT, can_copy_instead_of_link, file_stamp, is_no_replace_capability_error,
    rename_no_replace,
)
from .retirement_journal import PreparedNativeRename
from .placement_observation import _MoveMutationTracker, publication_clock, publication_elapsed, publication_timing
from .private_move_copy import PreparedMoveCopy
from .retry_root_proof import RetryStageCopy, RetryStageRename
from .storage_geometry import linux_mountinfo_roots, move_path_parts, path_is_within


class MovePublicationDeferred(Exception):
    """A fresh lifecycle or command gate refused publication before settlement."""


class NativeDirectorySettlementDeferred(MovePublicationDeferred):
    """The directory has been renamed; the durable intent owns settlement."""

    def __init__(self, *, used_owned_reservation: bool):
        super().__init__()
        self.used_owned_reservation = used_owned_reservation


class NativeDirectoryFallbackDeferred(MovePublicationDeferred):
    """The exact rejected intent must settle before the existing fallback."""


class UnpublishedCopyRetry(MovePublicationDeferred):
    """The worker did not consume the private copy and it can be used again."""

    def __init__(self, unavailable: OSError | None = None):
        super().__init__()
        self.unavailable = unavailable


class CopyRetirementRetry(MovePublicationDeferred):
    """A verified Final's Stage retirement needs a fresh grant."""


CopyPublicationPermit = Callable[[Callable[[], None]], bool]
PreparedDirectoryPublication = Callable[[int, int, CopyPublicationPermit, Callable[[os.stat_result], None]], bytes]
PreparedCopyRetirement = Callable[[Callable[[], bool]], bytes]


class NativeChildPublishStep(Enum):
    PREPARE = auto()
    RENAME = auto()
    RENAME_BUSY = auto()
    SETTLE = auto()
    REJECTED = auto()


NativeChildRenameSubmission = Callable[[Callable[[], OSError | None]], NativeChildPublishStep | None]


class NativeChildMoveDeferred(MovePublicationDeferred):
    def __init__(self, step: NativeChildPublishStep, unavailable: OSError | None = None, *,
                 destination_conflict: bool = False) -> None:
        super().__init__(step)
        self.step = step
        self.unavailable = unavailable
        self.destination_conflict = destination_conflict


@dataclass(frozen=True)
class RetirementBinding:
    path: str | None
    context: list | None
    roots: tuple[str, str] | None
    replay_at_entry: bool = False

    def marker_present(self, source: str) -> bool:
        return retirement_journal.path_exists(self.path or retirement_journal.source_marker_path(source))


class PublicationFence(Protocol):
    def publish_no_replace(self, operation: Callable[[], object]) -> bool: ...


class CopyPlacement(Protocol):
    def copy_private(self, operation: Callable[[], object]) -> object: ...


class PreparedCopyPlacement(CopyPlacement, Protocol):
    def private_copy_root(self, source: str, dest: str, source_kind: int) -> str | None: ...
    def owns_prepared_copy(self, source: str, dest: str) -> bool: ...
    def prepare_copy(self, admission: MoveCopyAdmission,
                     copy_file: Callable[[str, str], str]) -> PreparedMoveCopy | None: ...
    def bind_prepared_source(self, is_current: Callable[[], bool]) -> None: ...
    def verify_prepared_copy(self) -> bool: ...
    def finish_prepared_copy(self) -> None: ...


class FinalVerificationOwner(Protocol):
    def run_if_scope_current(self) -> bool: ...

    def defer_final_verification(
            self, destination: str, identity: os.stat_result, tracker: _MoveMutationTracker,
            verify: Callable[[int], bytes], settle: Callable[[Future[bytes]], None],
    ) -> bool: ...

    def defer_prepared_publication(
            self, destination: str, tracker: _MoveMutationTracker, publish: PreparedDirectoryPublication,
            settle: Callable[[Future[bytes]], None],
    ) -> bool: ...

    def defer_prepared_retirement(
            self, source: str, journal: str, retire: PreparedCopyRetirement,
    ) -> None: ...


def settle_retirement_journal(
        src: str, dst: str, journal_path: Optional[str] = None,
        context: Optional[list] = None,
        retirement_roots: Optional[tuple[str, str]] = None,
        tracker: Optional[_MoveMutationTracker] = None) -> Optional[bool]:
    return retirement_journal.recover(
        src, dst, journal_path, context, retirement_roots, tracker,
        require_owned_directory=reject_nested_mounts_or_reparse_points,
    )


def replay_stage_retirement(
        src: str, dst: str, retirement: RetirementBinding, tracker: _MoveMutationTracker | None,
        boundary: PublicationFence | None, *, defer: bool = False,
        prepare: Callable[[], retirement_journal.PreparedCopyRecovery | None] | None = None,
) -> bool | None:
    """Route an existing journal through its current placement authority."""
    if not retirement.marker_present(src):
        return None
    if defer:
        raise MovePublicationDeferred()
    recovery = prepare() if prepare is not None else None
    if recovery is not None:
        if recovery.published:
            raise MovePublicationDeferred()
        operation = recovery.confirm
    else:
        operation = partial(settle_retirement_journal, src, dst, retirement.path, retirement.context,
                            retirement.roots, tracker)
    return _publish_within_scope(operation, boundary)


def remove_published_source(
        src: str, expected_stat: os.stat_result, expected_snapshot: Optional[bytes],
        validate_before_delete: Optional[Callable[[str], None]] = None,
        publication_metrics: Optional[dict[str, Optional[int]]] = None,
        cleanup_private: Optional[Callable[[Callable[[], object]], object]] = None,
        retirement_diagnostics: Optional[dict[str, object]] = None,
        verified_destination: Optional[str] = None,
        retirement_journal_path: Optional[str] = None,
        retirement_context: Optional[list] = None,
        retirement_roots: Optional[tuple[str, str]] = None,
        expected_root_authority: Optional[dict[str, dict[str, object]]] = None,
        expected_final_snapshot: bytes | None = None) -> None:
    """Remove a source only after its replacement has been published.

    Claim the source into an unguessable private sibling before deletion.
    A noncooperating process can still race the claim rename itself, but a
    mismatched claim is retained rather than deleted; no replacement at
    the public source pathname is removed by cleanup.  If supplied,
    ``cleanup_private`` wraps only the validated claim deletion.
    """
    with _MoveMutationTracker.retirement_phase(retirement_diagnostics, "source_identity_check", metrics=publication_metrics):
        if not same_path_identity(src, expected_stat):
            raise OSError(errno.EAGAIN, "staging source changed before deletion", src)
    source_parent = os.path.dirname(src)
    with _MoveMutationTracker.retirement_phase(retirement_diagnostics, "claim_reserve"):
        for _ in range(16):
            claimed_path = os.path.join(source_parent, ".seedsync-retire-" + secrets.token_hex(24))
            if not os.path.lexists(claimed_path):
                break
        else:
            raise OSError(errno.EEXIST, "could not reserve private source cleanup path", src)
    retirement_record = None
    if verified_destination is not None and (
            stat.S_ISDIR(expected_stat.st_mode) or stat.S_ISREG(expected_stat.st_mode)):
        retirement_journal_path, retirement_record = retirement_journal.plan_copy_claim(
            src, verified_destination, claimed_path, expected_stat.st_mode, expected_snapshot,
            retirement_journal_path, retirement_context, retirement_roots, expected_root_authority,
            expected_final_snapshot=expected_final_snapshot,
        )
    sync_parent = (retirement_journal.sync_directory if retirement_record is not None
                   else sync_directory_if_supported)
    with _MoveMutationTracker.retirement_phase(retirement_diagnostics, "claim_rename", metrics=publication_metrics):
        os.rename(src, claimed_path)
    try:
        # The public source name is gone after the claim rename.  Persist
        # the parent before validating or deleting so a crash cannot lose
        # both the public name and an unpersisted retained claim.
        with _MoveMutationTracker.retirement_phase(retirement_diagnostics, "claim_parent_sync", metrics=publication_metrics):
            sync_parent(source_parent)

        with _MoveMutationTracker.retirement_phase(
                retirement_diagnostics, "claimed_identity_tree_validation", metrics=publication_metrics):
            if not same_path_identity(claimed_path, expected_stat) or \
                    (expected_snapshot is not None and
                     retirement_journal.source_tree_snapshot(claimed_path, ignore_root_ctime=True) != expected_snapshot):
                raise OSError(errno.EAGAIN, "staging source changed during cleanup claim", src)
            if validate_before_delete is not None:
                validate_before_delete(claimed_path)
            claimed_is_directory = os.path.isdir(claimed_path) and not os.path.islink(claimed_path)
            if claimed_is_directory:
                reject_nested_mounts_or_reparse_points(claimed_path)

        if retirement_record is not None:
            retirement_journal.admit_copy_deletion(
                src, verified_destination, retirement_journal_path, retirement_record, retirement_roots,
            )

        def delete_claim() -> None:
            with publication_timing(publication_metrics, "claim_delete_ns"):
                if claimed_is_directory:
                    shutil.rmtree(claimed_path)
                else:
                    os.unlink(claimed_path)

        with _MoveMutationTracker.retirement_phase(retirement_diagnostics, "claim_delete", claimed_path):
            if cleanup_private is not None:
                cleanup_private(delete_claim)
            else:
                delete_claim()
    finally:
        # Also persist both retained mismatch claims and successful
        # deletions.  Capability-limited platforms keep their documented
        # best-effort behavior in __sync_directory_if_supported.
        with _MoveMutationTracker.retirement_phase(retirement_diagnostics, "claim_final_sync", metrics=publication_metrics):
            sync_parent(source_parent)


def same_path_identity(path: str, expected: os.stat_result) -> bool:
    """Check that a published path still names the object we created."""
    try:
        return os.path.samestat(os.lstat(path), expected)
    except FileNotFoundError:
        return False


def _require_final_tree(
        path: str, identity: os.stat_result, manifest: TreeManifest | None, *,
        changed: str = "final target changed during publication", tree_changed: str | None = None,
) -> None:
    """Verify the bound public name after the route's required durability steps."""
    if not same_path_identity(path, identity):
        raise OSError(errno.EAGAIN, changed, path)
    if manifest is not None and publication_tree_manifest(path) != manifest:
        raise OSError(errno.EAGAIN, tree_changed or changed, path)


def _sync_final_parent_and_verify(
        path: str, identity: os.stat_result, manifest: TreeManifest, *, check_before_sync: bool = False,
        changed: str = "final target changed during publication", tree_changed: str | None = None,
) -> None:
    if check_before_sync:
        _require_final_tree(path, identity, None, changed=changed)
    sync_directory_if_supported(os.path.dirname(path))
    _require_final_tree(path, identity, manifest, changed=changed, tree_changed=tree_changed)


def reject_nested_mounts_or_reparse_points(
        path: str, *, ignored_private_directory: Optional[str] = None,
        artifacts: StagingArtifactScope | None = None,
) -> StagingArtifactWitness | None:
    """Fail closed before recursively copying or deleting a directory."""
    root_stat = os.lstat(path)
    reparse_point = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
    root_attributes = getattr(root_stat, "st_file_attributes", 0)
    if reparse_point and root_attributes & reparse_point:
        raise OSError(errno.EXDEV, "reparse point staging root", path)
    if artifacts is not None:
        if path != artifacts.source or not stat.S_ISDIR(root_stat.st_mode):
            raise StagingArtifactBlocked(path)
        staging_root = os.path.realpath(artifacts.staging_root)
        artifacts.check_entry(path, root_stat, staging_root)
    else:
        staging_root = ""
    if not stat.S_ISDIR(root_stat.st_mode) or stat.S_ISLNK(root_stat.st_mode):
        return None
    _reject_linux_nested_mounts(path, ignored_private_directory)
    directories = []

    def visit(candidate: str, info: os.stat_result) -> None:
        if artifacts is not None:
            directories.append((candidate, file_stamp(info)))
        with os.scandir(candidate) as entries:
            for entry in entries:
                if entry.path == ignored_private_directory:
                    continue
                child_stat = os.lstat(entry.path)
                attributes = getattr(child_stat, "st_file_attributes", 0)
                if reparse_point and attributes & reparse_point:
                    raise OSError(errno.EXDEV, "reparse point in staging tree", entry.path)
                if artifacts is not None:
                    artifacts.check_entry(entry.path, child_stat, staging_root)
                if stat.S_ISDIR(child_stat.st_mode) and not stat.S_ISLNK(child_stat.st_mode):
                    if child_stat.st_dev != root_stat.st_dev or os.path.ismount(entry.path):
                        raise OSError(errno.EXDEV, "nested mount in staging tree", entry.path)
                    visit(entry.path, child_stat)

    visit(path, root_stat)
    return StagingArtifactWitness(tuple(directories)) if artifacts is not None else None


def _reject_linux_nested_mounts(path: str, ignored_private_directory: str | None = None) -> None:
    if sys.platform.startswith("linux"):
        root_path = os.path.normcase(os.path.abspath(path))
        try:
            mount_points = linux_mountinfo_mountpoints()
        except (OSError, ValueError) as error:
            raise OSError(getattr(error, "errno", None) or errno.EIO,
                          "could not inspect Linux mount boundaries", path) from error
        for mount_point in mount_points:
            normalized_mount = os.path.normcase(os.path.abspath(mount_point))
            if ignored_private_directory is not None and path_is_within(normalized_mount, ignored_private_directory):
                continue
            try:
                nested = os.path.commonpath([root_path, normalized_mount]) == root_path
            except ValueError:
                nested = False
            if nested and normalized_mount != root_path:
                raise OSError(errno.EXDEV, "nested Linux mount in staging tree", mount_point)


def linux_mountinfo_mountpoints() -> list[str]:
    """Read Linux mount points, preserving kernel mountinfo path escapes."""
    return [point for _, _, point in linux_mountinfo_roots()]


def has_linux_mountpoint_at_or_below(path: str) -> bool:
    """Fail closed for cleanup when Linux mountinfo names this tree.

    ``os.path.ismount`` cannot reliably see same-device bind mounts.
    Unlike publication's nested-mount check, cleanup rejects a mount at
    the claim root too because no external mounted tree is disposable.
    """
    if not sys.platform.startswith("linux"):
        return False
    root = os.path.normcase(os.path.abspath(path))
    try:
        for mount_point in linux_mountinfo_mountpoints():
            candidate = os.path.normcase(os.path.abspath(mount_point))
            try:
                if os.path.commonpath([root, candidate]) == root:
                    return True
            except ValueError:
                continue
    except (OSError, ValueError) as error:
        raise OSError(getattr(error, "errno", None) or errno.EIO,
                      "could not inspect Linux mount boundaries", path) from error
    return False


def sync_publish_temporary(path: str) -> None:
    """Flush copied regular files before their names become final targets."""
    def sync_file(file_path: str) -> None:
        # Windows requires a writable descriptor for fsync even though the
        # copied temporary file is not modified here.  Private temporary
        # files are synced before their source mode is copied onto them.
        flags = os.O_RDWR if os.name == "nt" else os.O_RDONLY
        if hasattr(os, "O_NOFOLLOW"):
            flags |= os.O_NOFOLLOW
        fd = os.open(file_path, flags)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    path_stat = os.lstat(path)
    if stat.S_ISREG(path_stat.st_mode):
        sync_file(path)
        return
    if not stat.S_ISDIR(path_stat.st_mode):
        return
    for root, _directories, file_names in os.walk(path):
        for file_name in file_names:
            candidate = os.path.join(root, file_name)
            if stat.S_ISREG(os.lstat(candidate).st_mode):
                sync_file(candidate)


def sync_directory_if_supported(path: str, *, identity: tuple[int, int] | None = None) -> None:
    """Flush a directory entry where the platform exposes directory fsync."""
    if os.name == "nt":
        return
    flags = os.O_RDONLY
    if hasattr(os, "O_DIRECTORY"):
        flags |= os.O_DIRECTORY
    if identity is not None:
        flags |= getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(path, flags)
    except OSError as error:
        if is_no_replace_capability_error(error):
            return
        raise
    try:
        if identity is not None:
            current = os.fstat(fd)
            if (current.st_dev, current.st_ino) != identity:
                raise OSError(errno.ESTALE, "directory changed before merge sync", path)
        try:
            os.fsync(fd)
        except OSError as error:
            if not is_no_replace_capability_error(error):
                raise
    finally:
        os.close(fd)


def _directory_identity(path: str) -> tuple[int, int] | None:
    current = os.lstat(path)
    if stat.S_ISDIR(current.st_mode):
        return current.st_dev, current.st_ino
    return None


@dataclass(frozen=True)
class MergedDirectorySync:
    """Durably settle the exact directories of a completed directory removal."""

    source: str
    final: str
    stage_parent_identity: tuple[int, int]
    final_identity: tuple[int, int]
    remaining_children: tuple[tuple[str, tuple[str, ...]], ...] = ()

    @classmethod
    def bind(cls, source: str, final: str) -> MergedDirectorySync | None:
        stage_parent = _directory_identity(os.path.dirname(source))
        final_identity = _directory_identity(final)
        if stage_parent is None or final_identity is None:
            return None
        return cls(source, final, stage_parent, final_identity)

    def sync_stage_parent(self) -> None:
        sync_directory_if_supported(os.path.dirname(self.source), identity=self.stage_parent_identity)

    def sync(self) -> None:
        self.sync_stage_parent()
        sync_directory_if_supported(self.final, identity=self.final_identity)

    def is_current(self) -> bool:
        try:
            os.lstat(self.source)
        except FileNotFoundError:
            return (_directory_identity(os.path.dirname(self.source)) == self.stage_parent_identity and
                    _directory_identity(self.final) == self.final_identity)
        return False


@dataclass(frozen=True)
class _MergeDirectory:
    source: str
    final: str
    source_stamp: tuple[int, int, int, int, int, int]
    final_stamp: tuple[int, int, int, int, int, int]
    child: str | None

    @classmethod
    def bind(cls, source: str, final: str, child: str | None) -> _MergeDirectory | None:
        source_info, final_info = os.lstat(source), os.lstat(final)
        if not stat.S_ISDIR(source_info.st_mode) or not stat.S_ISDIR(final_info.st_mode):
            return None
        return cls(source, final, file_stamp(source_info), file_stamp(final_info), child)

    @property
    def source_identity(self) -> tuple[int, int]:
        return self.source_stamp[:2]

    def is_current(self) -> bool:
        return (_directory_identity(self.source) == self.source_identity and
                _directory_identity(self.final) == self.final_stamp[:2])

    def has_only_expected_stage_child(self, sidecar: str | None = None) -> bool:
        with os.scandir(self.source) as entries:
            children = (entry.name for entry in entries if entry.path != sidecar)
            return next(children, None) == self.child and next(children, None) is None

    def stage_suffix(self, sidecar: str | None = None) -> tuple[str, ...] | None:
        """Bind later siblings only when this child is the next merge action."""
        expected = self.child
        if expected is None:
            return () if self.has_only_expected_stage_child(sidecar) else None
        rest = []
        seen = False
        with os.scandir(self.source) as entries:
            for entry in entries:
                if entry.path == sidecar:
                    continue
                name = entry.name
                if name < expected or PRIVATE_COLLISION_ARTIFACT.fullmatch(name) is not None:
                    return None
                if name == expected:
                    seen = True
                else:
                    rest.append(name)
        return tuple(sorted(rest)) if seen else None


def _bind_merge_directories(
        source: str, final: str, parts: tuple[str, ...], leaf: str | None = None,
) -> tuple[_MergeDirectory, ...] | None:
    directories = []
    for depth in range(len(parts) + 1):
        stage_dir, final_dir = os.path.join(source, *parts[:depth]), os.path.join(final, *parts[:depth])
        child = parts[depth] if depth < len(parts) else leaf
        directory = _MergeDirectory.bind(stage_dir, final_dir, child)
        if directory is None:
            return None
        directories.append(directory)
    return tuple(directories)


def _stage_merge_order(
        directories: tuple[_MergeDirectory, ...], sidecar: str | None = None,
) -> tuple[tuple[str, ...], ...] | None:
    later_siblings = []
    for directory in directories:
        rest = directory.stage_suffix(sidecar) if directory.is_current() else None
        if rest is None:
            return None
        later_siblings.append(rest)
    return tuple(later_siblings)


@dataclass(frozen=True)
class FirstCollisionTree:
    """A merge prefix ending at the next collision leaf and its later siblings."""

    directories: tuple[_MergeDirectory, ...]
    later_siblings: tuple[tuple[str, ...], ...]
    preceding: EmptyDirectoryMerge | None = None
    artifacts: StagingArtifactScope | None = None

    @classmethod
    def bind(
            cls, stage: str, final: str, source: str, destination: str, max_depth: int,
            *, artifacts: StagingArtifactScope | None = None,
    ) -> FirstCollisionTree | None:
        parts = move_path_parts(os.path.relpath(source, stage))
        if parts is None or len(parts) > max_depth or os.path.join(final, *parts) != destination:
            return None
        directories = _bind_merge_directories(stage, final, parts[:-1], parts[-1])
        if directories is None:
            return None
        later_siblings = _stage_merge_order(directories)
        if later_siblings is not None:
            return cls(directories, later_siblings, artifacts=artifacts)
        for directory in directories:
            with os.scandir(directory.source) as entries:
                first = min((entry.name for entry in entries), default=None)
            if first is None or directory.child is None:
                return None
            if first == directory.child:
                continue
            if first > directory.child or PRIVATE_COLLISION_ARTIFACT.fullmatch(first) is not None:
                return None
            earlier_stage, earlier_final = os.path.join(directory.source, first), os.path.join(directory.final, first)
            preceding = EmptyDirectoryMerge.bind(stage, final, earlier_stage, earlier_final, max_depth, artifacts=artifacts)
            if preceding is None or not preceding.directories[-1].has_only_expected_stage_child():
                return None
            later_siblings = _stage_merge_order(directories, earlier_stage)
            if later_siblings is None:
                return None
            return cls(directories, later_siblings, preceding, artifacts)
        return None

    def preceding_is_current(self) -> bool:
        if self.preceding is None:
            return False
        leaf = self.preceding.directories[-1]
        return (file_stamp(os.lstat(leaf.final)) == leaf.final_stamp and
                _stage_merge_order(self.directories, leaf.source) == self.later_siblings)

    def verify(self, sidecar: str | None = None) -> None:
        def exact_stage_chain() -> None:
            if _stage_merge_order(self.directories, sidecar) != self.later_siblings:
                raise OSError(errno.EAGAIN, "collision merge namespace changed during verification",
                              self.directories[0].source)

        exact_stage_chain()
        root = self.directories[0]
        witness = reject_nested_mounts_or_reparse_points(root.source, artifacts=self.artifacts)
        reject_nested_mounts_or_reparse_points(root.final)
        _reject_linux_nested_mounts(root.source)
        _reject_linux_nested_mounts(root.final)
        exact_stage_chain()
        if witness is not None:
            witness.require_current()


DirectoryRemoval = Callable[[Callable[[], bool]], bool]


class EmptyMergeDisposition(Enum):
    FALLBACK = auto()
    STAGING_ARTIFACT = auto()


@dataclass(frozen=True)
class EmptyDirectoryMerge:
    """The next empty staging directory in a retired collision merge."""

    receipt: MergedDirectorySync
    directories: tuple[_MergeDirectory, ...]
    resume: tuple[tuple[str, tuple[str, ...]], ...]
    max_depth: int
    artifacts: StagingArtifactScope | None

    @classmethod
    def bind(
            cls, source: str, final: str, source_directory: str, final_directory: str, max_depth: int,
            *, resume: tuple[tuple[str, tuple[str, ...]], ...] = (),
            artifacts: StagingArtifactScope | None = None,
    ) -> EmptyDirectoryMerge | None:
        if not sys.platform.startswith("linux") or os.rmdir not in os.supports_dir_fd:
            return None
        relative = os.path.relpath(source_directory, source)
        parts = () if relative == os.curdir else move_path_parts(relative)
        if parts is None or len(parts) > max_depth or os.path.join(final, *parts) != final_directory:
            return None
        try:
            directories = _bind_merge_directories(source, final, parts)
            if directories is None:
                return None
            last = directories[-1]
            receipt = MergedDirectorySync.bind(last.source, last.final)
            if receipt is None:
                return None
            return cls(receipt, directories, resume, max_depth, artifacts)
        except OSError:
            return None

    def _leading_empty_directory(self) -> tuple[_MergeDirectory, ...] | None:
        """Descend only through the next names that are ordinary on both sides."""
        directories = list(self.directories)
        while len(directories) <= self.max_depth + 1:
            current = directories[-1]
            with os.scandir(current.source) as entries:
                children = tuple(sorted(entry.name for entry in entries))
            if not children:
                return tuple(directories)
            if any(PRIVATE_COLLISION_ARTIFACT.fullmatch(name) is not None for name in children):
                return None
            child = children[0]
            stage, final = os.path.join(current.source, child), os.path.join(current.final, child)
            try:
                following = _MergeDirectory.bind(stage, final, None)
            except FileNotFoundError:
                return None
            if following is None:
                return None
            directories[-1] = replace(current, child=child)
            directories.append(following)
        return None

    def remove_and_sync(
            self, tracker: _MoveMutationTracker, commit: Callable[[DirectoryRemoval], bool],
            *, descend: bool = True,
    ) -> bool | EmptyMergeDisposition | MergedDirectorySync:
        if not all(file_stamp(os.lstat(directory.source)) == directory.source_stamp for directory in self.directories):
            return False
        directories = self._leading_empty_directory() if descend else self.directories
        if directories is None:
            return EmptyMergeDisposition.FALLBACK
        order = _stage_merge_order(directories)
        if order is None:
            return EmptyMergeDisposition.FALLBACK if all(directory.is_current() for directory in directories) else False
        previous = dict(self.resume)
        for directory, later in zip(directories, order):
            current = (directory.child, *later) if directory.child is not None else later
            if directory.source in previous and previous[directory.source] != current:
                # The synchronous continuation keeps the earlier inventory and
                # its established partial-progress result on a changed tree.
                return EmptyMergeDisposition.FALLBACK
        leaf = directories[-1]
        receipt = self.receipt if leaf.source == self.receipt.source else MergedDirectorySync.bind(leaf.source, leaf.final)
        if receipt is None:
            return False
        parent, name = os.path.split(receipt.source)
        flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
        parent_fd = os.open(parent, flags)
        try:
            leaf_fd = os.open(name, flags, dir_fd=parent_fd)
            try:
                parent_info, leaf_info = os.fstat(parent_fd), os.fstat(leaf_fd)
                leaf_identity = leaf.source_identity
                if (parent_info.st_dev, parent_info.st_ino) != receipt.stage_parent_identity or \
                        (leaf_info.st_dev, leaf_info.st_ino) != leaf_identity or \
                        _stage_merge_order(directories) != order:
                    return False
                root = directories[0]
                source_root, final_root = root.source, root.final
                witness = reject_nested_mounts_or_reparse_points(source_root, artifacts=self.artifacts)
                reject_nested_mounts_or_reparse_points(final_root)
                if _stage_merge_order(directories) != order:
                    return False
                if witness is not None:
                    witness.require_current()

                def remove(permit: Callable[[], bool]) -> bool:
                    if not all(directory.is_current() for directory in directories):
                        return False
                    _reject_linux_nested_mounts(source_root)
                    _reject_linux_nested_mounts(final_root)
                    current = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
                    if not os.path.samestat(leaf_info, current) or not permit():
                        return False
                    os.rmdir(name, dir_fd=parent_fd)
                    tracker.mutated()
                    if os.fstat(leaf_fd).st_nlink != 0:
                        raise OSError(errno.ESTALE, "staging directory changed during removal", receipt.source)
                    return True

                if not commit(remove):
                    return False
            finally:
                os.close(leaf_fd)
        finally:
            os.close(parent_fd)
        receipt.sync()
        remaining = tuple(
            (directory.source, ((directory.child,) if index < len(directories) - 2 else ()) + order[index])
            for index, directory in enumerate(directories[:-1])
        )
        return replace(receipt, remaining_children=remaining)


def copy_to_publish_temporary(
        src: str, destination_parent: str,
        mutation_tracker: Optional[_MoveMutationTracker] = None,
        destination_path: Optional[str] = None,
) -> Tuple[str, Optional[str]]:
    """Copy src to a private destination-side path without following links."""
    def record_copy_phase(
            phase: str, operation: str, temporary_path: Optional[str],
            residue_path: Optional[str] = None,
            copy_metrics: Optional[dict[str, int]] = None,
    ) -> None:
        if mutation_tracker is not None:
            mutation_tracker.record_publication(
                phase, operation, "temporary",
                source_path=src,
                temporary_path=temporary_path,
                destination_parent_path=destination_parent,
                destination_path=destination_path,
                temporary_created=True,
                residue_path=residue_path,
                copy_metrics=copy_metrics,
            )

    source_stat = os.lstat(src)
    if stat.S_ISDIR(source_stat.st_mode):
        reject_nested_mounts_or_reparse_points(src)
        temporary_root = tempfile.mkdtemp(prefix=".seedsync-publish-", dir=destination_parent)
        temporary_path = os.path.join(temporary_root, "payload")
        record_copy_phase(
            "temporary_reserved", "reserve", temporary_path,
            residue_path=temporary_root,
        )
        try:
            record_copy_phase(
                "copy_start", "copy", temporary_path,
                residue_path=temporary_root,
            )
            shutil.copytree(src, temporary_path, symlinks=True, copy_function=copy_regular_file_to_temporary)
            record_copy_phase("copy_complete", "copy", temporary_path)
        except BaseException:
            shutil.rmtree(temporary_root, ignore_errors=True)
            raise
        return temporary_path, temporary_root

    fd, temporary_path = tempfile.mkstemp(prefix=".seedsync-publish-", dir=destination_parent)
    os.close(fd)
    record_copy_phase("temporary_reserved", "reserve", temporary_path)
    try:
        record_copy_phase("copy_start", "copy", temporary_path)
        if stat.S_ISLNK(source_stat.st_mode):
            os.unlink(temporary_path)
            os.symlink(os.readlink(src), temporary_path)
        elif stat.S_ISREG(source_stat.st_mode):
            metrics_callback = None
            if mutation_tracker is not None and mutation_tracker.publication_diagnostics_enabled():
                def metrics_callback(metrics: dict[str, int] | None) -> None:
                    record_copy_phase("copy_complete", "copy", temporary_path, copy_metrics=metrics)
            copy_regular_file_to_temporary(
                src, temporary_path,
                mutation_tracker=mutation_tracker,
                destination_path=destination_path,
                metrics_callback=metrics_callback,
            )
            if metrics_callback is None:
                record_copy_phase("copy_complete", "copy", temporary_path)
        else:
            raise OSError(errno.ENOTSUP, "unsupported staging source type", src)
        if not stat.S_ISREG(source_stat.st_mode):
            record_copy_phase("copy_complete", "copy", temporary_path)
    except BaseException:
        try:
            os.unlink(temporary_path)
        except FileNotFoundError:
            pass
        raise
    return temporary_path, None


def copy_regular_file_to_temporary(
        src: str, dst: str, *,
        mutation_tracker: Optional[_MoveMutationTracker] = None,
        destination_path: Optional[str] = None,
        metrics_callback: Optional[Callable[[Optional[dict[str, int]]], None]] = None,
        follow_source_descriptor: bool = False,
) -> str:
    """Copy and flush private content before source permissions are copied."""
    observe_copy = (callable(metrics_callback) and mutation_tracker is not None and
                    mutation_tracker.publication_diagnostics_enabled())
    operations = (
        ("copy", "copy_bytes_ns", lambda: shutil.copyfile(src, dst, follow_symlinks=follow_source_descriptor)),
        ("sync", "temporary_fsync_ns", lambda: sync_publish_temporary(dst)),
        ("metadata", "metadata_copy_ns", lambda: shutil.copystat(src, dst, follow_symlinks=follow_source_descriptor)),
    )
    metrics: dict[str, int] | None = {} if observe_copy else None
    for operation, metric_name, action in operations:
        started_ns = publication_clock(metrics is not None)
        try:
            action()
        except BaseException as error:
            if observe_copy and mutation_tracker is not None:
                try:
                    mutation_tracker.record_publication(
                        "copy_failure", operation, "temporary", error,
                        source_path=src, temporary_path=dst,
                        destination_parent_path=os.path.dirname(dst),
                        destination_path=destination_path, temporary_created=True,
                    )
                except Exception:
                    pass
            raise
        if metrics is not None:
            elapsed_ns = publication_elapsed(started_ns)
            if elapsed_ns is None:
                metrics = None
            else:
                metrics[metric_name] = elapsed_ns
    if observe_copy:
        try:
            metrics_callback(metrics)
        except Exception:
            pass
    return dst


def apply_owned_metadata(file_descriptor: int, source_stat: os.stat_result) -> None:
    """Apply metadata only through an owned descriptor, never a public path."""
    if os.name == "nt" or not hasattr(os, "fchmod"):
        return
    os.fchmod(file_descriptor, stat.S_IMODE(source_stat.st_mode))
    try:
        os.utime(file_descriptor, ns=(source_stat.st_atime_ns, source_stat.st_mtime_ns))
    except (AttributeError, NotImplementedError, TypeError, ValueError):
        # Some platforms do not expose fd-based utime.  Keep restrictive
        # creation metadata rather than race a public pathname.
        pass


def publish_regular_file_exclusively(
        temporary_path: str, dst: str,
        mutation_tracker: Optional[_MoveMutationTracker] = None,
        automatic_move_boundary: PublicationFence | None = None,
        *, expected_manifest: Optional[TreeManifest] = None,
) -> None:
    """Copy a temporary regular file with O_EXCL and verify its identity."""
    if getattr(automatic_move_boundary, "requires_atomic_publication", False) is True:
        raise MovePublicationDeferred()
    if expected_manifest is None:
        expected_manifest = publication_tree_manifest(temporary_path)
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    if hasattr(os, "O_BINARY"):
        flags |= os.O_BINARY
    fd: Optional[int] = None

    def reserve_destination() -> None:
        nonlocal fd
        fd = os.open(dst, flags, 0o600)

    _publish_within_scope(reserve_destination, automatic_move_boundary)
    if fd is None:
        raise OSError(errno.EIO, "exclusive destination reservation did not return a descriptor", dst)
    if mutation_tracker is not None:
        mutation_tracker.mutated()
    published_stat = os.fstat(fd)
    # Leave a partial destination on failure because another process can replace its name.
    try:
        with open(temporary_path, "rb") as source, os.fdopen(fd, "wb", closefd=False) as target:
            shutil.copyfileobj(source, target)
            target.flush()
            os.fsync(target.fileno())
        apply_owned_metadata(fd, os.lstat(temporary_path))
        _sync_final_parent_and_verify(dst, published_stat, expected_manifest, check_before_sync=True)
        if mutation_tracker is not None:
            try:
                final_fd_stat = os.fstat(fd)
                mutation_tracker.capture_regular_destination(
                    dst, final_fd_stat)
            except Exception:
                pass
    finally:
        os.close(fd)


def publish_temporary_directory(
        temporary_path: str, dst: str,
        mutation_tracker: Optional[_MoveMutationTracker] = None,
        automatic_move_boundary: PublicationFence | None = None,
        *, expected_manifest: Optional[TreeManifest] = None,
) -> None:
    """Materialize a private directory through exclusive entries.

    No portable system call atomically renames a directory without replacing
    an existing destination.  Reserving the final directory with mkdir is
    no-clobber; if publication later fails the complete source is retained.
    The reserved partial directory is deliberately not removed because a
    concurrent writer could have added entries that do not belong to us.
    """
    if expected_manifest is None:
        expected_manifest = publication_tree_manifest(temporary_path)
    temporary_stat = os.lstat(temporary_path)
    _publish_within_scope(lambda: os.mkdir(dst, 0o700), automatic_move_boundary)
    if mutation_tracker is not None:
        mutation_tracker.mutated()
    published_stat = os.lstat(dst)
    directory_fd: Optional[int] = None
    try:
        if os.name != "nt" and hasattr(os, "fchmod"):
            directory_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
            directory_fd = os.open(dst, directory_flags)
            if not os.path.samestat(os.fstat(directory_fd), published_stat):
                raise OSError(errno.EAGAIN, "final directory changed during publication", dst)
        with os.scandir(temporary_path) as entries:
            for entry in entries:
                destination_child = os.path.join(dst, entry.name)
                unavailable = _attempt_no_replace(
                    lambda: strict_placement_rename(entry.path, destination_child), automatic_move_boundary,
                )
                if unavailable is None:
                    if mutation_tracker is not None:
                        mutation_tracker.mutated()
                else:
                    publish_temporary_no_replace(
                        entry.path, destination_child, mutation_tracker,
                        automatic_move_boundary,
                    )
                if not same_path_identity(dst, published_stat):
                    raise OSError(errno.EAGAIN, "final directory changed during publication", dst)
        if directory_fd is not None:
            apply_owned_metadata(directory_fd, temporary_stat)
        if not same_path_identity(dst, published_stat):
            raise OSError(errno.EAGAIN, "final directory changed during publication", dst)
        sync_directory_if_supported(dst)
        _sync_final_parent_and_verify(
            dst, published_stat, expected_manifest, changed="final directory changed during publication",
            tree_changed="final directory tree changed during publication",
        )
        os.rmdir(temporary_path)
        if mutation_tracker is not None and automatic_move_boundary is not None:
            mutation_tracker.capture_destination(dst, published_stat, expected_manifest)
    finally:
        if directory_fd is not None:
            os.close(directory_fd)


def publish_temporary_no_replace(
        temporary_path: str, dst: str,
        mutation_tracker: Optional[_MoveMutationTracker] = None,
        automatic_move_boundary: PublicationFence | None = None,
        *, expected_manifest: Optional[TreeManifest] = None,
) -> None:
    """Publish a destination-side temporary object without clobbering dst."""
    temporary_stat = os.lstat(temporary_path)
    observed_manifest = publication_tree_manifest(temporary_path)
    if expected_manifest is None:
        expected_manifest = observed_manifest
    elif observed_manifest != expected_manifest:
        raise OSError(errno.EAGAIN, "temporary tree changed before fallback publication", temporary_path)
    if stat.S_ISDIR(temporary_stat.st_mode):
        publish_temporary_directory(
            temporary_path, dst, mutation_tracker, automatic_move_boundary,
            expected_manifest=expected_manifest,
        )
        return
    if stat.S_ISLNK(temporary_stat.st_mode):
        link_target = os.readlink(temporary_path)
        _publish_within_scope(lambda: os.symlink(link_target, dst), automatic_move_boundary)
        if mutation_tracker is not None:
            mutation_tracker.mutated()
        published_stat = os.lstat(dst)
        if not stat.S_ISLNK(published_stat.st_mode) or os.readlink(dst) != link_target:
            raise OSError(errno.EAGAIN, "final symlink changed during publication", dst)
        _sync_final_parent_and_verify(dst, published_stat, expected_manifest, changed="final symlink changed during publication")
        os.unlink(temporary_path)
        return
    if not stat.S_ISREG(temporary_stat.st_mode):
        raise OSError(errno.ENOTSUP, "unsupported temporary publication type", temporary_path)
    def try_link() -> OSError | None:
        try:
            os.link(temporary_path, dst, follow_symlinks=False)
        except OSError as error:
            if not can_copy_instead_of_link(error):
                raise
            return error
        return None

    if _attempt_no_replace(try_link, automatic_move_boundary) is not None:
        publish_regular_file_exclusively(
            temporary_path, dst, mutation_tracker, automatic_move_boundary,
            expected_manifest=expected_manifest,
        )
    else:
        if mutation_tracker is not None:
            mutation_tracker.mutated()
        _sync_final_parent_and_verify(dst, temporary_stat, expected_manifest, check_before_sync=True)
        if mutation_tracker is not None:
            mutation_tracker.capture_regular_destination(
                dst, temporary_stat)
    os.unlink(temporary_path)


def _require_retry_stage_rename(src: str, dst: str, proof: RetryStageRename) -> None:
    try:
        proof.source.require_current()
    except StagingArtifactBlocked as error:
        raise MovePublicationDeferred() from error
    if (not same_path_identity(os.path.dirname(src), proof.stage_parent)
            or not same_path_identity(os.path.dirname(dst), proof.final_parent)
            or has_linux_mountpoint_at_or_below(src)):
        raise MovePublicationDeferred()


def prepare_native_directory(
        binding: retirement_journal.NativeRenameBinding, stage: RetryStageRename,
) -> PreparedNativeRename:
    source = os.lstat(binding.source)
    _require_retry_stage_rename(binding.source, binding.final, stage)
    if file_stamp(source) != stage.source.directories[0][1]:
        raise MovePublicationDeferred()
    return binding.prepare(source, directory_digest=stage.directory_digest)


@dataclass
class _DirectoryNativePublication:
    placement: NativeChildPlacement
    stage: RetryStageRename
    published: Literal["strict", "owned"] | None = None

    def require_current_intent(self, src: str, dst: str, source_parent: int, final_parent: int) -> None:
        binding, prepared = self.placement.binding, self.placement.prepared
        assert prepared is not None and prepared.record is not None
        source_parent_stat, final_parent_stat = os.fstat(source_parent), os.fstat(final_parent)
        if (not prepared.marker_is_current(binding.path)
                or not same_path_identity(os.path.dirname(src), source_parent_stat)
                or not same_path_identity(os.path.dirname(dst), final_parent_stat)
                or not binding.parents_are_current(prepared.record, source_parent_stat, final_parent_stat)):
            raise MovePublicationDeferred()

    def attempt(self, src: str, dst: str) -> tuple[bool, OSError | None]:
        """Try the strict rename while retaining the exact intent for the owned fallback."""
        prepared = self.placement.prepared
        if prepared is None:
            raise MovePublicationDeferred()
        if prepared.record is None:
            return False, None
        flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
        with ExitStack() as anchors:
            source_parent = os.open(os.path.dirname(src), flags)
            anchors.callback(os.close, source_parent)
            final_parent = os.open(os.path.dirname(dst), flags)
            anchors.callback(os.close, final_parent)
            source = os.open(os.path.basename(src), flags, dir_fd=source_parent)
            anchors.callback(os.close, source)
            expected_source = os.fstat(source)
            if (not same_path_identity(src, expected_source)
                    or file_stamp(expected_source) != self.stage.source.directories[0][1]):
                raise MovePublicationDeferred()
            _require_retry_stage_rename(src, dst, self.stage)
            if not same_path_identity(src, os.fstat(source)):
                raise MovePublicationDeferred()
            self.require_current_intent(src, dst, source_parent, final_parent)
            anchored_source = f"/proc/self/fd/{source_parent}/{os.path.basename(src)}"
            anchored_final = f"/proc/self/fd/{final_parent}/{os.path.basename(dst)}"
            try:
                unavailable = strict_placement_rename(anchored_source, anchored_final)
            except FileExistsError:
                self.placement.reject_rename(confirmed_destination_conflict=True)
                self.placement.clear_rejection()
                raise
            if unavailable is None:
                self.published = "strict"
            return True, unavailable

    def attempt_owned(self, src: str, dst: str, tracker: _MoveMutationTracker | None) -> None:
        try:
            unavailable = rename_owned_directory(src, dst, tracker, retry_stage=self.stage, native=self)
        except FileExistsError:
            self.placement.reject_rename(confirmed_destination_conflict=True)
            self.placement.clear_rejection()
            raise
        except MovePublicationDeferred:
            self.placement.reject_rename(confirmed_before_directory_rename=True)
            self.placement.clear_rejection()
            raise
        except OSError:
            # An uncertain syscall result belongs to journal recovery. Do not
            # keep trying to withdraw an intent whose Stage may have moved.
            self.placement.finish_rename()
            raise
        if unavailable is not None:
            self.placement.reject_rename(unavailable)
            self.placement.clear_rejection()
            raise NativeDirectoryFallbackDeferred() from unavailable
        self.published = "owned"


def rename_owned_directory(
        src: str, dst: str,
        mutation_tracker: Optional[_MoveMutationTracker] = None,
        *, retry_stage: RetryStageRename | None = None, native: _DirectoryNativePublication | None = None,
) -> Optional[OSError]:
    """Move a real directory over our empty, exclusively created directory.

    POSIX rename prevents replacing a file or a nonempty directory. A
    foreign empty directory substituted between mkdir, identity capture,
    checks, rename or empty cleanup can still lose its metadata. This
    accepted race is not atomic ownership or compare-and-rename. Kernel
    type/emptiness checks still protect files and nonempty directories.
    Keep the global no-replace primitive strict.
    """
    source = os.path.abspath(src)
    destination = os.path.abspath(dst)
    if os.path.realpath(source) != source or os.path.realpath(os.path.dirname(destination)) != os.path.dirname(destination):
        raise OSError(errno.EAGAIN, "directory move confinement changed")
    if os.path.commonpath([source, destination]) in (source, destination):
        raise OSError(errno.EAGAIN, "directory move paths overlap")
    source_stat = os.lstat(source)
    if not stat.S_ISDIR(source_stat.st_mode) or stat.S_ISLNK(source_stat.st_mode):
        raise OSError(errno.EAGAIN, "directory move source changed")
    bounded_stage = (retry_stage is not None and retry_stage.directory_digest is not None
                     and sys.platform.startswith("linux"))
    source_snapshot = None
    if not bounded_stage:
        reject_nested_mounts_or_reparse_points(source)
        source_snapshot = retirement_journal.source_tree_snapshot(source)
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    source_parent = os.path.dirname(source)
    destination_parent = os.path.dirname(destination)
    source_name = os.path.basename(source)
    destination_name = os.path.basename(destination)
    source_parent_fd = os.open(source_parent, flags)
    destination_parent_fd: Optional[int] = None
    reservation_fd: Optional[int] = None
    reservation_stat: Optional[os.stat_result] = None
    reservation_created = False
    rename_error = None

    def check_reservation() -> None:
        if destination_parent_fd is None or reservation_fd is None or reservation_stat is None:
            raise OSError(errno.EAGAIN, "directory reservation identity unavailable")
        if not same_path_identity(destination_parent, os.fstat(destination_parent_fd)):
            raise OSError(errno.EAGAIN, "directory reservation confinement changed")
        current = os.stat(destination_name, dir_fd=destination_parent_fd, follow_symlinks=False)
        if not stat.S_ISDIR(current.st_mode) or not os.path.samestat(current, reservation_stat) or \
                not os.path.samestat(os.fstat(reservation_fd), reservation_stat):
            raise OSError(errno.EAGAIN, "directory reservation changed")
        with os.scandir(reservation_fd) as entries:
            if next(entries, None) is not None:
                raise OSError(errno.ENOTEMPTY, "directory reservation is no longer empty")

    try:
        destination_parent_fd = os.open(destination_parent, flags)
        os.mkdir(destination_name, 0o700, dir_fd=destination_parent_fd)
        reservation_created = True
        if mutation_tracker is not None:
            mutation_tracker.mutated()
        reservation_stat = os.stat(destination_name, dir_fd=destination_parent_fd, follow_symlinks=False)
        if not stat.S_ISDIR(reservation_stat.st_mode):
            raise OSError(errno.EAGAIN, "directory reservation changed")
        reservation_fd = os.open(destination_name, flags, dir_fd=destination_parent_fd)
        check_reservation()
        if not same_path_identity(source_parent, os.fstat(source_parent_fd)) or \
                not same_path_identity(destination_parent, os.fstat(destination_parent_fd)) or \
                not same_path_identity(source, source_stat) or \
                (source_snapshot is not None and retirement_journal.source_tree_snapshot(source) != source_snapshot):
            raise OSError(errno.EAGAIN, "directory move source or confinement changed")
        check_reservation()
        current_source = os.stat(source_name, dir_fd=source_parent_fd, follow_symlinks=False)
        if not stat.S_ISDIR(current_source.st_mode) or not os.path.samestat(current_source, source_stat) or \
                not same_path_identity(source_parent, os.fstat(source_parent_fd)):
            raise OSError(errno.EAGAIN, "directory move source or confinement changed")
        if retry_stage is not None:
            if bounded_stage:
                # The complete receipt names every directory. Keep the
                # legacy device and mount checks without walking names again.
                for directory, stamp in retry_stage.source.directories[1:]:
                    if stamp[0] != source_stat.st_dev or os.path.ismount(directory):
                        raise OSError(errno.EXDEV, "nested mount in staging tree", directory)
            _require_retry_stage_rename(src, dst, retry_stage)
        if native is not None:
            native.require_current_intent(src, dst, source_parent_fd, destination_parent_fd)
        try:
            os.rename(source_name, destination_name,
                      src_dir_fd=source_parent_fd, dst_dir_fd=destination_parent_fd)
        except OSError as error:
            if is_no_replace_capability_error(error):
                rename_error = error
            raise
        if native is not None:
            # The retained intent verifies exact Final and both parents on
            # the placement worker before it publishes completion.
            return None
        published = os.stat(destination_name, dir_fd=destination_parent_fd, follow_symlinks=False)
        if not os.path.samestat(published, source_stat) or \
                not same_path_identity(source_parent, os.fstat(source_parent_fd)) or \
                not same_path_identity(destination_parent, os.fstat(destination_parent_fd)):
            raise OSError(errno.EAGAIN, "directory move identity or confinement changed")
    except BaseException as error:
        if reservation_created:
            try:
                check_reservation()
                os.rmdir(destination_name, dir_fd=destination_parent_fd)
            except (OSError, ValueError):
                # Preserve unknown/replaced/nonempty residue. In particular,
                # a capability error cannot fall through to copy over it.
                if isinstance(error, OSError) and is_no_replace_capability_error(error):
                    raise OSError(errno.EAGAIN, "directory reservation could not be released") from error
        if error is rename_error:
            return rename_error
        raise
    finally:
        if reservation_fd is not None:
            os.close(reservation_fd)
        if destination_parent_fd is not None:
            os.close(destination_parent_fd)
        os.close(source_parent_fd)
    return None


def strict_placement_rename(src: str, dst: str) -> Optional[OSError]:
    try:
        rename_no_replace(src, dst)
    except OSError as error:
        if not is_no_replace_capability_error(error):
            raise
        return error
    return None


_PublicationResult = TypeVar("_PublicationResult")


def _publish_within_scope(operation: Callable[[], _PublicationResult],
                          boundary: PublicationFence | None) -> _PublicationResult:
    if boundary is None:
        return operation()
    result: list[_PublicationResult] = []
    if boundary.publish_no_replace(lambda: result.append(operation())) is not True or not result:
        raise MovePublicationDeferred()
    return result[0]


def _attempt_no_replace(
        attempt: Callable[[], Optional[OSError]], boundary: PublicationFence | None,
) -> Optional[OSError]:
    """Return only a capability rejection from the attempted native operation."""
    if boundary is None:
        return attempt()

    unavailable = None

    def guard_attempt() -> None:
        nonlocal unavailable
        unavailable = attempt()
        if unavailable is not None:
            # The boundary must also record the exact failed publication.
            raise unavailable

    try:
        _publish_within_scope(guard_attempt, boundary)
    except OSError as error:
        if error is unavailable:
            return unavailable
        raise
    return None


def rename_staging_no_replace(
        src: str, dst: str,
        mutation_tracker: Optional[_MoveMutationTracker] = None,
        *, retry_stage: RetryStageRename | None = None,
        directory_publication: _DirectoryNativePublication | None = None,
) -> Optional[OSError]:
    """Try strict native rename, then the explicitly bounded directory move."""
    if directory_publication is not None and (fallback := directory_publication.placement.settled_fallback) is not None:
        return fallback
    enabled = mutation_tracker is not None and mutation_tracker.publication_diagnostics_enabled()

    def record(method: str, attempt: int, started: Optional[int], error: Optional[BaseException],
               outcome: str, copy_fallback: bool) -> None:
        if not enabled or mutation_tracker is None:
            return
        mutation_tracker.record_publication(
            "rename_attempt", "publish", "destination", error,
            rename_diagnostics={"rename_method": method, "rename_attempt": attempt,
                                "rename_outcome": outcome, "rename_duration_ns": publication_elapsed(started),
                                "copy_fallback": copy_fallback},
        )

    started = publication_clock(enabled)
    try:
        attempted, unavailable = directory_publication.attempt(src, dst) if directory_publication else (False, None)
        if not attempted:
            if retry_stage is not None:
                _require_retry_stage_rename(src, dst, retry_stage)
            unavailable = strict_placement_rename(src, dst)
    except OSError as error:
        record("native_no_replace", 1, started, error, "failed", False)
        raise
    if unavailable is None:
        record("native_no_replace", 1, started, None, "succeeded", False)
        return None
    eligible = (os.name == "posix" and hasattr(os, "O_DIRECTORY") and hasattr(os, "O_NOFOLLOW") and
                stat.S_ISDIR(os.lstat(src).st_mode))
    record("native_no_replace", 1, started, unavailable, "unsupported", not eligible)
    if not eligible:
        return unavailable
    started = publication_clock(enabled)
    try:
        if directory_publication is not None and attempted:
            directory_publication.attempt_owned(src, dst, mutation_tracker)
            unavailable = None
        elif retry_stage is None:
            unavailable = rename_owned_directory(src, dst, mutation_tracker)
        else:
            unavailable = rename_owned_directory(src, dst, mutation_tracker, retry_stage=retry_stage)
    except BaseException as error:
        record("owned_directory_reservation", 2, started, error, "failed", False)
        raise
    if unavailable is None:
        record("owned_directory_reservation", 2, started, None, "succeeded", False)
    else:
        record("owned_directory_reservation", 2, started, unavailable, "unsupported", True)
    return unavailable


def _record_publication(
        tracker: _MoveMutationTracker | None, src: str, dst: str, parent: str,
        phase: str, error: BaseException | None = None, *,
        temporary_path: str | None = None, temporary_created: bool = False,
        operation: str | None = None, side: str = "destination",
) -> None:
    if tracker is not None:
        tracker.record_publication(
            phase, operation or phase, side, error, source_path=src, temporary_path=temporary_path,
            destination_parent_path=parent, destination_path=dst, temporary_created=temporary_created,
        )


def _try_publish_native_stage(
        src: str, dst: str, parent: str, tracker: _MoveMutationTracker | None, boundary: PublicationFence | None,
        native_retirement: tuple[retirement_journal.NativeRenameBinding, os.stat_result] | None = None,
        *, prepared_native: PreparedNativeRename | None = None,
        submit_native_rename: NativeChildRenameSubmission | None = None,
        retry_stage: RetryStageRename | None = None,
        directory: _DirectoryNativePublication | None = None,
) -> OSError | None:
    record = partial(_record_publication, tracker, src, dst, parent)
    try:
        intent = None
        if native_retirement is not None:
            binding, expected_source = native_retirement
            if prepared_native is None:
                raise NativeChildMoveDeferred(NativeChildPublishStep.PREPARE)
            intent = prepared_native.record
        # A v4 regular-file receipt already binds mode, size and mtime plus
        # the source inode. Use the independent manifest only on the legacy route.
        manifest = retry_stage.manifest if retry_stage is not None else None
        if intent is None and manifest is None:
            manifest = publication_tree_manifest(src)
        if intent is None:
            if retry_stage is not None and any(
                    kind == stat.S_IFLNK or (
                        kind != stat.S_IFDIR and is_lftp_artifact(
                            relative, retry_stage.artifacts.remote_leaf_exists,
                        )
                    )
                    for relative, kind, _, _, _, _ in manifest
            ):
                raise MovePublicationDeferred()
            operation = partial(rename_staging_no_replace, src, dst, tracker)
            if retry_stage is not None:
                operation = partial(operation, retry_stage=retry_stage, directory_publication=directory)
            unavailable = _attempt_no_replace(operation, boundary)
        else:
            def rename(*, require_single_link: bool = False) -> OSError | None:
                if retirement_journal.path_exists(dst):
                    raise FileExistsError(errno.EEXIST, "destination already exists", dst)
                if not prepared_native.marker_is_current(binding.path) or not binding.source_current(
                        intent, src, dst, expected_source, require_single_link=require_single_link):
                    raise OSError(errno.EAGAIN, "native retirement source changed before rename", src)
                return rename_staging_no_replace(src, dst, tracker)

            if submit_native_rename is not None and expected_source.st_nlink == 1:
                def publish_detached() -> OSError | None:
                    try:
                        unavailable = rename(require_single_link=True)
                    except OSError as error:
                        record("publish", error)
                        raise
                    if unavailable is None:
                        if tracker is not None:
                            tracker.mutated()
                        record("publish")
                    return unavailable

                step = submit_native_rename(publish_detached)
                if step is not None:
                    raise NativeChildMoveDeferred(step)
            try:
                unavailable = _attempt_no_replace(rename, boundary)
            except FileExistsError as error:
                raise NativeChildMoveDeferred(NativeChildPublishStep.REJECTED, destination_conflict=True) from error
            except MovePublicationDeferred:
                raise NativeChildMoveDeferred(NativeChildPublishStep.REJECTED)
            if unavailable is not None:
                raise NativeChildMoveDeferred(NativeChildPublishStep.REJECTED, unavailable)
        if unavailable is not None:
            return unavailable
        if tracker is not None:
            tracker.mutated()
        record("publish")
        if directory is not None and directory.published:
            raise NativeDirectorySettlementDeferred(used_owned_reservation=directory.published == "owned")
        if intent is not None:
            raise NativeChildMoveDeferred(NativeChildPublishStep.SETTLE)
        try:
            if os.path.lexists(src) or not os.path.lexists(dst):
                raise OSError(errno.EIO, "native publication did not reach the expected final state", dst)
            published_stat = os.lstat(dst)
            sync_directory_if_supported(parent)
            sync_directory_if_supported(os.path.dirname(src))
            _require_final_tree(dst, published_stat, manifest, changed="final target changed during native publication")
        except BaseException as error:
            record("verify", error)
            raise
        record("verify")
        if tracker is not None:
            tracker.capture_destination(dst, published_stat, manifest if boundary is not None else None)
    except OSError as error:
        record("publish", error)
        raise
    return None


def _clean_scratch(
        tracker: _MoveMutationTracker | None, src: str, dst: str, parent: str,
        payload: str | None, scratch_root: str | None, temporary_created: bool, publication_error: bool,
) -> None:
    def record(path: str | None, error: OSError | None = None) -> None:
        if tracker is not None:
            tracker.record_publication(
                "cleanup", "cleanup", "temporary", error, source_path=src, temporary_path=path,
                destination_parent_path=parent, destination_path=dst, temporary_created=temporary_created,
                residue_path=path,
            )

    paths = [path for path in (payload, scratch_root) if path is not None]
    if not paths:
        record(None)
    for path in paths:
        try:
            if os.path.isdir(path) and not os.path.islink(path):
                shutil.rmtree(path)
            else:
                os.unlink(path)
        except OSError as error:
            record(path, error)
            # Keep uncertain residue without replacing an earlier publication error.
            if not publication_error and not isinstance(error, FileNotFoundError):
                raise
        else:
            record(path)


def publish_staging_no_replace(
        src: str, dst: str,
        mutation_tracker: Optional[_MoveMutationTracker] = None,
        automatic_move_boundary: PublicationFence | None = None,
        *, copy_placement: CopyPlacement | None = None, retirement: RetirementBinding | None = None,
        final_verifier: FinalVerificationOwner | None = None,
        native_retirement: tuple[retirement_journal.NativeRenameBinding, os.stat_result] | None = None,
        prepared_native: PreparedNativeRename | None = None,
        rejected_native: OSError | None = None,
        submit_native_rename: NativeChildRenameSubmission | None = None,
        captured_stage: RetryStageCopy | RetryStageRename | None = None,
        native_directory: NativeChildPlacement | None = None,
) -> None:
    """Publish staging content once; preserve src on collision or failure.

    Native no-replace rename remains first. A capability-limited POSIX
    directory can move over an owned empty directory reservation; other
    unsupported moves use a private copy and exclusive publication.
    Permission, capacity, read-only,
    and I/O errors are intentionally not treated as capability fallbacks.
    """
    journal_path, retirement_context, retirement_roots = (
        (retirement.path, retirement.context, retirement.roots) if retirement is not None else (None, None, None)
    )
    if copy_placement is None:
        # Child and Retry Move boundaries retain their anchored copy operations.
        copy_placement = cast(CopyPlacement | None, automatic_move_boundary)
    proof_reader = getattr(automatic_move_boundary, "pending_regular_proof", None)
    pending_regular = proof_reader() if callable(proof_reader) else None
    try:
        source_stat = os.lstat(src)
        source_kind = source_stat.st_mode
        if pending_regular is not None:
            if not isinstance(pending_regular, dict) or pending_regular.get("source_identity") != file_stamp(source_stat):
                raise OSError(errno.EAGAIN, "pending regular source changed", src)
    except FileNotFoundError:
        # Missing public staging still requires exact journal recovery.
        source_kind = None
    private_copy_root = getattr(copy_placement, "private_copy_root", None)
    prepared_root = private_copy_root(src, dst, source_kind) if source_kind is not None and (
        stat.S_ISDIR(source_kind) or stat.S_ISREG(source_kind)
    ) and callable(private_copy_root) else None
    copy_owner = cast(PreparedCopyPlacement, copy_placement) if isinstance(prepared_root, str) else None
    captured_copy = captured_stage if isinstance(captured_stage, RetryStageCopy) else None
    captured_rename = captured_stage if isinstance(captured_stage, RetryStageRename) else None
    directory = (
        _DirectoryNativePublication(native_directory, captured_rename)
        if native_directory is not None and captured_rename is not None
        else None
    )
    if captured_copy is not None and (copy_owner is None or rejected_native is not None or
                                      file_stamp(source_stat) != file_stamp(captured_copy.witness.root_stat) or
                                      not same_path_identity(prepared_root, captured_copy.final_parent)):
        raise MovePublicationDeferred()
    journal_eligible = retirement is not None and (
        source_kind is None or stat.S_ISREG(source_kind) or stat.S_ISDIR(source_kind)
    )
    root_authority = None
    if journal_eligible:
        assert retirement is not None
        root_authority = retirement_journal.roots_proof(src, dst, retirement_roots)
        if pending_regular is not None and pending_regular.get("root_authority") != root_authority:
            raise OSError(errno.EAGAIN, "pending regular roots changed", src)
        # A journal discovered after the Controller's entry check must return
        # to that same replay owner. Standalone callers still use their fence.
        replay = replay_stage_retirement(
            src, dst, retirement, mutation_tracker, automatic_move_boundary,
            defer=retirement.replay_at_entry or getattr(automatic_move_boundary, "native_only", False) is True,
        )
        if replay is True:
            return
        if replay is False:
            raise OSError(errno.EAGAIN, "source retirement remains pending", src)
    destination_parent = os.path.dirname(dst)
    temporary_path: Optional[str] = None
    temporary_created = False

    def observe(phase: str, error: BaseException | None = None, *,
                operation: str | None = None, side: str = "destination") -> None:
        _record_publication(mutation_tracker, src, dst, destination_parent, phase, error,
                            temporary_path=temporary_path, temporary_created=temporary_created,
                            operation=operation, side=side)

    try:
        use_private_route = captured_copy is not None or (
            copy_owner is not None and (copy_owner.owns_prepared_copy(src, dst) is True or
                                        source_stat.st_dev != os.stat(destination_parent).st_dev)
        )
    except OSError as error:
        observe("publish", error)
        raise
    if rejected_native is not None:
        native_error = rejected_native
    elif use_private_route:
        # Avoid a public reservation on a known cross-device copy route.
        native_error = OSError(errno.EXDEV, "staging source requires private copy")
    else:
        if native_retirement is not None and source_stat.st_dev != os.stat(destination_parent).st_dev:
            native_retirement = None
        native_error = _try_publish_native_stage(
            src, dst, destination_parent, mutation_tracker, automatic_move_boundary, native_retirement,
            prepared_native=prepared_native,
            submit_native_rename=submit_native_rename if source_kind is not None and source_stat.st_nlink == 1 else None,
            retry_stage=captured_rename,
            directory=directory,
        )
        if native_error is None:
            return

    if getattr(automatic_move_boundary, "native_only", False) is True:
        # Scoped completion leaves copy work to the private lane.
        raise MovePublicationDeferred() from native_error
    if mutation_tracker is not None and copy_owner is None:
        mutation_tracker.uncertain()
    observe("fallback", native_error)

    if journal_eligible and source_kind is not None and stat.S_ISREG(source_kind) and native_error.errno != errno.EXDEV:
        def publish_link() -> OSError | None:
            rejected = retirement_journal.publish_regular_link(
                src, dst, journal_path, retirement_context, retirement_roots, mutation_tracker,
            )
            if rejected is not None and (not is_no_replace_capability_error(rejected) or retirement_journal.path_exists(
                    journal_path or retirement_journal.source_marker_path(src))):
                raise rejected
            return rejected

        if _attempt_no_replace(publish_link, automatic_move_boundary) is None:
            return

    observe("reserve_start", operation="reserve", side="destination_parent")
    stage_witness = captured_copy.witness if captured_copy is not None else retirement_journal.source_tree_witness(src)
    if captured_rename is not None:
        _require_retry_stage_rename(src, dst, captured_rename)
    source_stat = stage_witness.root_stat
    temporary_root: Optional[str] = None
    prepared_copy: Optional[PreparedMoveCopy] = None
    prepared_directory_fallback = False
    publication_error = False
    publication_metrics: Optional[dict[str, Optional[int]]] = None
    retirement_diagnostics: Optional[dict[str, object]] = None
    if mutation_tracker is not None and mutation_tracker.publication_diagnostics_enabled():
        publication_metrics = {}
        retirement_diagnostics = {"retirement_failure_phase": "none"}
    verification_deferred = False

    def settle_verified_copy(
            renamed_identity: os.stat_result | None, final_snapshot: bytes | None = None,
            *, begin_retirement: Callable[[], bool] | None = None,
    ) -> None:
        nonlocal temporary_path
        if renamed_identity is not None and mutation_tracker is not None:
            mutation_tracker.capture_destination(
                dst, renamed_identity, temporary_manifest if automatic_move_boundary is not None else None,
            )
        observe("verify")
        temporary_path = None
        failure = None
        try:
            with _MoveMutationTracker.retirement_phase(retirement_diagnostics, "outer_source_recheck", metrics=publication_metrics):
                if retirement_journal.source_tree_snapshot(src) != stage_witness.snapshot:
                    raise OSError(errno.EAGAIN, "staging source changed during publication", src)
            if begin_retirement is not None:
                if has_linux_mountpoint_at_or_below(src):
                    raise OSError(errno.EXDEV, "mounted path appeared before Stage retirement", src)
                if not begin_retirement():
                    raise CopyRetirementRetry()
            elif final_snapshot is not None:
                assert final_verifier is not None
                if not final_verifier.run_if_scope_current():
                    raise MovePublicationDeferred()
            cleanup_private = getattr(copy_placement, "cleanup_private", None)
            if not callable(cleanup_private):
                cleanup_private = None
            remove_published_source(
                src, source_stat, stage_witness.claim_snapshot,
                publication_metrics=publication_metrics,
                cleanup_private=cleanup_private,
                retirement_diagnostics=retirement_diagnostics,
                verified_destination=dst if journal_eligible else None,
                retirement_journal_path=journal_path,
                retirement_context=retirement_context,
                retirement_roots=retirement_roots,
                expected_root_authority=root_authority,
                expected_final_snapshot=final_snapshot,
            )
            if journal_eligible and settle_retirement_journal(
                    src, dst, journal_path, retirement_context, retirement_roots) is not True:
                raise OSError(errno.EAGAIN, "source retirement remains pending", src)
            with _MoveMutationTracker.retirement_phase(retirement_diagnostics, "caller_parent_sync", metrics=publication_metrics):
                sync_directory_if_supported(os.path.dirname(src))
        except BaseException as error:
            failure = error
            raise
        finally:
            if mutation_tracker is not None:
                mutation_tracker.record_publication(
                    "remove_source", "remove_source", "source", failure,
                    source_path=src,
                    destination_parent_path=destination_parent,
                    destination_path=dst,
                    temporary_created=temporary_created,
                    publication_metrics=publication_metrics,
                    retirement_diagnostics=retirement_diagnostics,
                )

    def verified_copy_snapshot(future: Future[bytes]) -> bytes:
        try:
            return future.result()
        except BaseException as error:
            observe("verify", error)
            raise

    def settle_detached_copy(future: Future[bytes], published: os.stat_result) -> None:
        settle_verified_copy(published, verified_copy_snapshot(future))

    def verify_bound_final(parent_fd: int, published: os.stat_result, manifest: TreeManifest, identity: bytes) -> bytes:
        parent = f"/proc/self/fd/{parent_fd}"
        sync_directory_if_supported(parent)
        return verify_published_tree(os.path.join(parent, os.path.basename(dst)), published, manifest, identity)

    try:
        try:
            if copy_owner is not None:
                parent = captured_stage.final_parent if captured_stage is not None else os.lstat(prepared_root)
                check_on_worker = captured_copy is not None and sys.platform.startswith("linux")
                admission = MoveCopyAdmission(
                    src, dst, prepared_root, stage_witness, parent,
                    source_mount_check=reject_nested_mounts_or_reparse_points if check_on_worker else None,
                )
                copy_file = copy_regular_file_to_temporary
                if stat.S_ISDIR(source_stat.st_mode):
                    if not check_on_worker:
                        reject_nested_mounts_or_reparse_points(src)
                else:
                    copy_file = partial(copy_file, follow_source_descriptor=True)
                try:
                    prepared_copy = copy_owner.prepare_copy(admission, copy_file)
                except OSError as error:
                    if isinstance(error, (FileNotFoundError, BlockingIOError)) or error.errno == errno.EAGAIN:
                        raise MovePublicationDeferred() from error
                    raise
                if prepared_copy is None:
                    raise MovePublicationDeferred()
                temporary_path = prepared_copy.path

                defer_publish = getattr(final_verifier, "defer_prepared_publication", None)
                rejected_copy_publication = getattr(final_verifier, "prepared_publication_rejection", None)
                if (check_on_worker and journal_eligible and journal_path is not None and mutation_tracker is not None
                        and prepared_copy.tree_identity is not None and callable(defer_publish)
                        and rejected_copy_publication is None):
                    temporary_manifest = prepared_copy.manifest
                    worker_published_stat = None

                    def publish_and_verify(parent_fd: int, scratch_fd: int, permit: CopyPublicationPermit,
                                           remember_final: Callable[[os.stat_result], None]) -> bytes:
                        nonlocal worker_published_stat
                        # The exact descendant digest and the rename share this
                        # worker turn. A busy permit cannot keep this proof.
                        if not admission.stage_is_current():
                            raise MovePublicationDeferred()
                        if has_linux_mountpoint_at_or_below(src):
                            raise OSError(errno.EXDEV, "mounted path appeared before copy publication", src)
                        parent_path = f"/proc/self/fd/{parent_fd}"
                        source_path = f"/proc/self/fd/{scratch_fd}/payload"
                        final_path = os.path.join(parent_path, os.path.basename(dst))

                        def rename() -> None:
                            nonlocal worker_published_stat
                            try:
                                current_roots = retirement_journal.roots_proof(src, dst, retirement_roots)
                            except OSError as error:
                                raise MovePublicationDeferred() from error
                            if (not same_path_identity(destination_parent, os.fstat(parent_fd))
                                    or not same_path_identity(destination_parent, admission.parent_stat)
                                    or not prepared_copy.is_current(source_path)
                                    or current_roots != root_authority):
                                raise MovePublicationDeferred()
                            unavailable = strict_placement_rename(source_path, final_path)
                            if unavailable is not None:
                                if retirement_journal.path_exists(final_path):
                                    raise FileExistsError(errno.EEXIST, "destination appeared during publication", dst)
                                raise UnpublishedCopyRetry(unavailable) from unavailable
                            observed = os.lstat(final_path)
                            if not os.path.samestat(prepared_copy.identity, observed):
                                raise OSError(errno.EAGAIN, "prepared directory changed during publication", dst)
                            worker_published_stat = observed
                            remember_final(observed)

                        if not permit(rename):
                            raise UnpublishedCopyRetry()
                        mutation_tracker.mutated()
                        observe("publish")
                        assert worker_published_stat is not None
                        return verify_bound_final(parent_fd, worker_published_stat, temporary_manifest,
                                                  prepared_copy.tree_identity)

                    def settle_worker_publication(future: Future[bytes]) -> None:
                        final_snapshot = verified_copy_snapshot(future)
                        assert worker_published_stat is not None
                        assert final_verifier is not None and journal_path is not None

                        def retire(begin: Callable[[], bool]) -> bytes:
                            settle_verified_copy(worker_published_stat, final_snapshot, begin_retirement=begin)
                            return final_snapshot

                        final_verifier.defer_prepared_retirement(src, journal_path, retire)

                    defer_publish(dst, mutation_tracker, publish_and_verify, settle_worker_publication)
                    verification_deferred = True
                    raise MovePublicationDeferred()

                if check_on_worker and has_linux_mountpoint_at_or_below(src):
                    raise OSError(errno.EXDEV, "mounted path appeared before copy publication", src)

                def prepared_source_current() -> bool:
                    try:
                        return (copy_owner.verify_prepared_copy() is True and
                                (same_path_identity(prepared_copy.path, prepared_copy.identity)
                                 if prepared_directory_fallback else prepared_copy.is_current()) and
                                same_path_identity(admission.parent, admission.parent_stat) and
                                private_copy_root(src, dst, source_kind) == admission.parent and
                                admission.stage_is_current() and
                                (not journal_eligible or retirement_journal.roots_proof(src, dst, retirement_roots) == root_authority))
                    except OSError:
                        return False

                copy_owner.bind_prepared_source(prepared_source_current)
            else:
                copy_operation = partial(copy_to_publish_temporary, src, destination_parent)
                if mutation_tracker is not None:
                    copy_operation = partial(copy_operation, mutation_tracker=mutation_tracker, destination_path=dst)
                if copy_placement is None:
                    temporary_path, temporary_root = copy_operation()
                else:
                    temporary_path, temporary_root = cast(
                        tuple[str, str | None], copy_placement.copy_private(copy_operation),
                    )
        except MovePublicationDeferred:
            raise
        except BaseException as error:
            _record_publication(mutation_tracker, src, dst, destination_parent,
                                "create_temporary", error, side="destination_parent")
            raise
        temporary_created = True
        observe("create_temporary", side="destination_parent")
        observe("copy", side="temporary")
        temporary_manifest = (
            prepared_copy.manifest if prepared_copy is not None else publication_tree_manifest(temporary_path)
        )
        try:
            unavailable = getattr(final_verifier, "prepared_publication_rejection", None)
            if unavailable is None:
                unavailable = _attempt_no_replace(
                    lambda: strict_placement_rename(temporary_path, dst), automatic_move_boundary,
                )
        except OSError as error:
            observe("publish", error)
            raise
        published_stat = None
        if unavailable is not None:
            try:
                if prepared_copy is not None and stat.S_ISDIR(prepared_copy.identity.st_mode):
                    if not prepared_copy.is_current():
                        raise MovePublicationDeferred()
                    # The fallback detaches children from this owned root.
                    # Its metadata will change, so keep checking its inode
                    # and verify the whole tree against the admitted manifest.
                    prepared_directory_fallback = True
                publish_temporary_no_replace(
                    temporary_path, dst, mutation_tracker, automatic_move_boundary,
                    expected_manifest=temporary_manifest,
                )
            except BaseException as fallback_error:
                observe("publish", fallback_error)
                raise
        elif mutation_tracker is not None:
            mutation_tracker.mutated()
        observe("publish")
        if unavailable is None:
            try:
                if not os.path.lexists(dst) or os.path.lexists(temporary_path):
                    raise OSError(errno.EIO, "temporary publication did not reach the expected final state", dst)
                published_stat = os.lstat(dst)
                tree_identity = prepared_copy.tree_identity if prepared_copy is not None else None
                if (journal_eligible and final_verifier is not None and prepared_copy is not None and
                        tree_identity is not None and mutation_tracker is not None):
                    if not os.path.samestat(prepared_copy.identity, published_stat):
                        raise OSError(errno.EAGAIN, "prepared directory changed during publication", dst)

                    if final_verifier.defer_final_verification(
                            dst, published_stat, mutation_tracker,
                            lambda descriptor: verify_bound_final(descriptor, published_stat, temporary_manifest, tree_identity),
                            lambda future: settle_detached_copy(future, published_stat)):
                        verification_deferred = True
                        raise MovePublicationDeferred()
                _sync_final_parent_and_verify(dst, published_stat, temporary_manifest,
                                              changed="final target changed during native publication")
            except OSError as error:
                observe("verify", error)
                raise
        settle_verified_copy(published_stat)
    except BaseException:
        publication_error = True
        raise
    finally:
        if prepared_copy is not None:
            if not verification_deferred:
                assert copy_owner is not None
                copy_owner.finish_prepared_copy()
        else:
            _clean_scratch(mutation_tracker, src, dst, destination_parent,
                           temporary_path, temporary_root, temporary_created, publication_error)
