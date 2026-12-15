"""Inspect staged and finalized folders without holding controller state locks."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from concurrent.futures import Future
from dataclasses import dataclass, field
from enum import Enum
from logging import Logger
from threading import Event, Thread
import os
import stat
import time
from typing import Generic, TypeVar

from model import ModelFile

from common import Constants
from system import SystemFile

from .pair_work import pair_path
from .placement_commands import retry_paths_overlap
from .placement_artifacts import StagingArtifactScope, StagingArtifactWitness, is_lftp_artifact
from .placement_manifest import TreeManifest, manifest_entry
from .placement_namespace import file_stamp
from .retirement_journal import NATIVE_DIRECTORY_MANIFEST_LIMIT, SourceTreeDigest, SourceTreeWitness, native_directory_digest
from .scan.authority import read_scan_token


class RootProofKind(Enum):
    FINAL_ONLY = "final_only"
    STAGED = "staged"
    UNPROVEN_STORAGE_LAYOUT = "unproven_storage_layout"


# Limit the exact metadata checks in the native publication permit.
_MAX_NATIVE_RENAME_DIRECTORIES = 64


def _stamp(info: os.stat_result) -> tuple[int, ...]:
    return info.st_dev, info.st_ino, info.st_mode, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _path_stamp(path: str) -> tuple[int, ...] | None:
    try:
        return _stamp(os.lstat(path))
    except FileNotFoundError:
        return None


@dataclass(frozen=True)
class RetryStageCopy:
    """A complete Stage witness and the separate Final mount's bound parent."""

    witness: SourceTreeWitness
    final_parent: os.stat_result


@dataclass(frozen=True)
class RetryStageRename:
    """The Stage namespace and Final parent observed on the same mount."""

    source: StagingArtifactWitness
    artifacts: StagingArtifactScope
    stage_parent: os.stat_result
    final_parent: os.stat_result
    manifest: TreeManifest | None = None
    directory_digest: str | None = None


@dataclass(frozen=True)
class RootProof:
    kind: RootProofKind
    boundaries: tuple[tuple[str, tuple[int, ...] | None], ...]
    stage_placement: RetryStageCopy | RetryStageRename | None = None

    def is_current(self) -> bool:
        """Check just the selected roots and absent custody markers at settlement."""
        try:
            return all(_path_stamp(path) == expected for path, expected in self.boundaries)
        except OSError:
            return False

    def with_published_final(self, path: str, identity: os.stat_result) -> RootProof | None:
        """Advance only the absent Final boundary changed by this publisher."""
        if self.kind is not RootProofKind.STAGED or not self.boundaries or self.boundaries[0] != (path, None):
            return None
        return RootProof(self.kind, ((path, _stamp(identity)), *self.boundaries[1:]))

    def with_retired_stage(self, source: str, journal: str, identity: os.stat_result) -> RootProof:
        """Advance only the two names changed by the admitted retirement."""
        return RootProof(self.kind, tuple(
            (path, None if path == source else _stamp(identity) if path == journal else expected)
            for path, expected in self.boundaries
        ))


def _mount_id(descriptor: int) -> int | None:
    """Distinguish Linux mounts even when they share st_dev."""
    try:
        with open(f"/proc/self/fdinfo/{descriptor}", encoding="ascii") as info:
            for line in info:
                if line.startswith("mnt_id:"):
                    return int(line.split(":", 1)[1])
    except (OSError, ValueError):
        pass
    return None


@dataclass(frozen=True)
class RetryRootSelection:
    file: ModelFile
    roots: tuple[str | None, str, str] | None
    remote: SystemFile | None
    remote_token: object
    lifecycle: tuple[int, int]
    failed: bool
    stopped: bool
    reconciled: bool
    refreshing: bool


@dataclass(frozen=True)
class RootProofTarget:
    file_id: str
    name: str
    staging_root: str
    final_root: str
    config_path: str | None
    pair_id: str
    remote_path: str
    peer_roots: tuple[str | None, ...]
    logical_scopes: tuple[str, ...]
    # Source identity and scan-token renewal are checked separately at settlement.
    remote: SystemFile = field(compare=False)
    remote_token: object = field(compare=False)
    lifecycle: tuple[int, int]
    explicitly_stopped: bool
    selected_scan: tuple[str, int] | None

    def overlaps(self, file_id: str) -> bool:
        path = pair_path(file_id, self.pair_id)
        return path is not None and any(retry_paths_overlap(path, scope) for scope in self.logical_scopes)

    def admits_collision(self, selected: RetryRootSelection) -> bool:
        file = selected.file
        return (not selected.refreshing and file.file_id == self.file_id and file.path_pair_id == self.pair_id
                and selected.failed and selected.lifecycle == self.lifecycle
                and selected.roots == (self.staging_root, self.final_root, self.remote_path)
                and not selected.stopped and selected.reconciled and selected.remote_token is not None
                and self.remote_is_current(selected.remote, selected.remote_token, allow_successor=True))

    def remote_is_current(self, source: SystemFile | None, token: object, *, allow_successor: bool) -> bool:
        if source is self.remote and token == self.remote_token:
            return True
        initial, observed = read_scan_token(self.remote_token), read_scan_token(token)
        return (allow_successor and initial is not None and observed is not None
                and observed[0] == initial[0] and observed[1] >= initial[1]
                and (source is self.remote or source == self.remote))


def inspect_completed_root(
        target: RootProofTarget, deadline: float, *,
        max_entries: int, max_depth: int,
        safe_candidate: Callable[[str, str], str | None],
        journal_path: Callable[[str | None, str, str], str],
        contains_mount: Callable[[str], bool],
        open_parent: Callable[[str, list[str], bool], int | None],
) -> RootProof | None:
    """Require native no-follow coverage of the exact admitted remote tree."""
    if time.monotonic() >= deadline:
        return None
    if os.name != "posix" or os.stat not in os.supports_dir_fd:
        return None
    staging = safe_candidate(target.staging_root, target.name)
    final = safe_candidate(target.final_root, target.name)
    if staging is None or final is None or staging == final:
        return None
    absent = (journal_path(target.config_path, target.file_id, staging),) + tuple(
        staging + suffix for suffix in (
            Constants.LFTP_TEMP_FILE_SUFFIX, ".lftp-pget-status", Constants.LFTP_TEMP_FILE_SUFFIX + ".lftp-pget-status",
        )
    )
    if any(_path_stamp(path) is not None for path in absent) or contains_mount(staging) or contains_mount(final):
        return None

    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    entries_left = max_entries
    files_seen = 0
    staged_files = 0
    final_directories_missing = False
    stage_witness: SourceTreeDigest | None = None
    stage_directories: list[tuple[str, tuple[int, int, int, int, int, int]]] | None = None
    stage_entries: list[tuple[str, os.stat_result]] = []
    placement_parent: os.stat_result | None = None
    stage_parent: os.stat_result | None = None
    clean_stage = True

    def reserve_entry() -> bool:
        nonlocal entries_left
        entries_left -= 1
        return entries_left >= 0 and time.monotonic() < deadline

    def stat_entry(name: str, parent: int | None) -> os.stat_result | None:
        if parent is None:
            return None
        try:
            return os.stat(name, dir_fd=parent, follow_symlinks=False)
        except FileNotFoundError:
            return None

    def record_stage_entry(relative: str, info: os.stat_result) -> None:
        if stage_witness is not None:
            stage_witness.record(relative, info)
        if stage_directories is None:
            return
        if len(stage_entries) <= NATIVE_DIRECTORY_MANIFEST_LIMIT:
            stage_entries.append((relative, info))
        if stat.S_ISDIR(info.st_mode) and len(stage_directories) <= _MAX_NATIVE_RENAME_DIRECTORIES:
            path = staging if relative == "." else os.path.join(staging, relative)
            stage_directories.append((path, file_stamp(info)))

    def inspect(expected: SystemFile, final_fd: int | None, staging_fd: int | None,
                depth: int, relative: str) -> bool:
        nonlocal files_seen, staged_files, final_directories_missing, clean_stage
        if depth >= max_depth or time.monotonic() >= deadline:
            return False
        final_before = _stamp(os.fstat(final_fd)) if final_fd is not None else None
        staged_info = os.fstat(staging_fd) if staging_fd is not None else None
        staged_before = _stamp(staged_info) if staged_info is not None else None
        if staged_info is not None:
            record_stage_entry(relative, staged_info)
        final_directories_missing |= final_fd is None
        children = {}
        for child in expected.iter_children():
            if not reserve_entry() or child.name in ("", ".", "..") or "/" in child.name or "\\" in child.name or \
                    child.name in children:
                return False
            children[child.name] = child
        staged_names = set()
        if staging_fd is not None:
            with os.scandir(staging_fd) as entries:
                for entry in entries:
                    child = children.get(entry.name)
                    if not reserve_entry() or entry.name in staged_names or child is None or not (
                        entry.is_dir(follow_symlinks=False) if child.is_dir else entry.is_file(follow_symlinks=False)
                    ):
                        return False
                    staged_names.add(entry.name)
        def remote_leaf_exists(name: str) -> bool:
            child = children.get(name)
            return child is not None and not child.is_dir

        names = sorted(children) if stage_witness is not None or stage_directories is not None else children
        for name in names:
            child = children[name]
            child_relative = os.path.join(relative, name)
            if time.monotonic() >= deadline:
                return False
            final_entry = stat_entry(name, final_fd)
            staged_entry = stat_entry(name, staging_fd) if name in staged_names else None
            if (name in staged_names and staged_entry is None) or (final_entry is None and staged_entry is None):
                return False
            if not child.is_dir:
                if final_entry is not None and staged_entry is not None:
                    return False
                info = staged_entry if staged_entry is not None else final_entry
                if info is None or not stat.S_ISREG(info.st_mode) or info.st_size != child.size or type(child.mtime_ns) is not int or \
                        info.st_mtime_ns // 1_000_000_000 != child.mtime_ns // 1_000_000_000:
                    return False
                files_seen += 1
                staged_files += staged_entry is not None
                if staged_entry is not None:
                    if stage_witness is not None:
                        clean_stage &= not is_lftp_artifact(name, remote_leaf_exists)
                    record_stage_entry(child_relative, staged_entry)
                continue
            final_child = None
            staging_child = None
            try:
                if final_entry is not None:
                    final_child = os.open(name, flags, dir_fd=final_fd)
                if staged_entry is not None:
                    staging_child = os.open(name, flags, dir_fd=staging_fd)
                if not inspect(child, final_child, staging_child, depth + 1, child_relative):
                    return False
            finally:
                if staging_child is not None:
                    os.close(staging_child)
                if final_child is not None:
                    os.close(final_child)
        return (final_fd is None or final_before == _stamp(os.fstat(final_fd))) and (
            staging_fd is None or staged_before == _stamp(os.fstat(staging_fd)))

    final_fd = None
    staging_fd = None
    try:
        if _path_stamp(final) is not None:
            final_fd = open_parent(target.final_root, [target.name], False)
            if final_fd is None:
                return None
        if _path_stamp(staging) is not None:
            staging_fd = open_parent(target.staging_root, [target.name], False)
            if staging_fd is None:
                return None
            if final_fd is None:
                final_parent = open_parent(target.final_root, [], False)
                if final_parent is not None:
                    try:
                        stage_mount, final_mount = _mount_id(staging_fd), _mount_id(final_parent)
                        if stage_mount is not None and final_mount is not None:
                            placement_parent = os.fstat(final_parent)
                            if stage_mount != final_mount:
                                stage_witness = SourceTreeDigest()
                            else:
                                source_parent = open_parent(target.staging_root, [], False)
                                if source_parent is not None:
                                    try:
                                        stage_parent = os.fstat(source_parent)
                                        stage_directories = []
                                    finally:
                                        os.close(source_parent)
                    finally:
                        os.close(final_parent)
        if not inspect(target.remote, final_fd, staging_fd, 0, ".") or not files_seen:
            return None
        if not staged_files and final_directories_missing:
            return None
        stage_placement = None
        if clean_stage and placement_parent is not None:
            if stage_witness is not None:
                stage_placement = RetryStageCopy(stage_witness.witness(os.fstat(staging_fd)), placement_parent)
            elif stage_parent is not None and stage_directories is not None and \
                    len(stage_directories) <= _MAX_NATIVE_RENAME_DIRECTORIES:
                manifest = None
                file_stamps = ()
                directory_digest = None
                if len(stage_entries) <= NATIVE_DIRECTORY_MANIFEST_LIMIT:
                    manifest = tuple(manifest_entry(name, info, None) for name, info in stage_entries)
                    directory_digest = native_directory_digest(iter(stage_entries))
                    file_stamps = tuple((os.path.join(staging, name), file_stamp(info))
                                        for name, info in stage_entries if not stat.S_ISDIR(info.st_mode))
                stage_placement = RetryStageRename(
                    StagingArtifactWitness(tuple(stage_directories), file_stamps),
                    StagingArtifactScope(target.staging_root, staging, target.remote),
                    stage_parent,
                    placement_parent,
                    manifest,
                    directory_digest,
                )
        receipt = RootProof(
            RootProofKind.STAGED if staged_files else RootProofKind.FINAL_ONLY,
            tuple((path, _stamp(os.fstat(fd)) if fd is not None else None)
                  for path, fd in ((final, final_fd), (staging, staging_fd)))
            + tuple((path, None) for path in absent),
            stage_placement,
        )
        return receipt if receipt.is_current() else None
    finally:
        if staging_fd is not None:
            os.close(staging_fd)
        if final_fd is not None:
            os.close(final_fd)


@dataclass(frozen=True, eq=False)
class RootProofAuthority:
    target: RootProofTarget
    deadline: float
    invalidated: Event = field(default_factory=Event, repr=False)


Command = TypeVar("Command")


@dataclass
class _Inspection(Generic[Command]):
    authority: RootProofAuthority
    command: Command | None
    future: Future[RootProof | None]


class CompletedRootRetries(Generic[Command]):
    """Own a bounded number of read-only inspections and their command continuations.

    The controller serializes admission, invalidation and retirement. Workers
    use the captured request and wake the controller after their result is ready.
    A timed-out inspection retains its lane until native I/O actually returns.
    """

    _CAPACITY = 2

    def __init__(self, wake: Callable[[], None], logger: Logger):
        self._wake = wake
        self._logger = logger
        self._work: dict[str, _Inspection[Command]] = {}

    def submit(
            self, command: Command, authority: RootProofAuthority, inspect: Callable[[], RootProof | None],
    ) -> bool:
        file_id = authority.target.file_id
        if file_id in self._work or len(self._work) >= self._CAPACITY:
            return False
        future: Future[RootProof | None] = Future()

        def verify() -> None:
            try:
                result = inspect()
            except BaseException as error:
                future.set_exception(error)
            else:
                future.set_result(result)

        # A read-only filesystem stall must neither block shutdown nor start
        # another native read after this lane's bounded command expires.
        worker = Thread(target=verify, name="seedsync-retry-proof", daemon=True)
        self._work[file_id] = _Inspection(authority, command, future)
        try:
            worker.start()
        except RuntimeError:
            del self._work[file_id]
            return False
        future.add_done_callback(lambda _: self._wake())
        return True

    def ready(self, *, status_pending: bool) -> Iterator[tuple[Command, RootProofAuthority, RootProof | None]]:
        for file_id, work in tuple(self._work.items()):
            done = work.future.done()
            if work.command is None:
                if done:
                    del self._work[file_id]
                continue
            expired = time.monotonic() >= work.authority.deadline
            invalidated = work.authority.invalidated.is_set()
            if not (done or expired or invalidated):
                continue
            receipt = None
            if done and not expired and not invalidated:
                try:
                    receipt = work.future.result()
                except (OSError, ValueError, TypeError):
                    pass
                except BaseException:
                    self._logger.exception("Could not inspect Retry Move folder")
                # The updater harvests the status poll after the command
                # drain. Keep the reservation until it can recheck ownership.
                if receipt is not None and status_pending:
                    continue
            if done:
                del self._work[file_id]
            command, work.command = work.command, None
            yield command, work.authority, receipt

    def close(self) -> list[tuple[Command, RootProofAuthority]]:
        commands = []
        for file_id, work in tuple(self._work.items()):
            work.authority.invalidated.set()
            if work.command is not None:
                commands.append((work.command, work.authority))
                work.command = None
            if work.future.done():
                del self._work[file_id]
        return commands
