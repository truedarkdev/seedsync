"""Source binding and staged checkpoint eligibility for transfer recovery."""

from __future__ import annotations

from concurrent.futures import Future
from dataclasses import dataclass, field
from enum import Enum, auto
import errno
import json
import math
import os
import stat
from threading import Thread
from typing import AbstractSet, Callable, Iterable, Iterator, Mapping

from common import Constants
from lftp import Lftp
from model import ModelFile
from system import SystemFile

from .placement_commands import retry_paths_overlap
from .scan.authority import PairId, ScanToken


class FileResumePermission(Enum):
    NONE = auto()
    SOURCE_BOUND = auto()
    LEGACY_GET = auto()


_NO_SOURCE_BINDING = object()


def file_resume_permission(
        file_id: str, is_dir: bool, source_identity: tuple[int, int] | None,
        source_bindings: Mapping[str, tuple[int, int]],
        confirmed_starts: Mapping[str, int | float] | None = None,
) -> FileResumePermission:
    if is_dir or not isinstance(source_identity, tuple) or len(source_identity) != 2 or \
            type(source_identity[0]) is not int or type(source_identity[1]) is not int:
        return FileResumePermission.NONE
    saved = source_bindings.get(file_id, _NO_SOURCE_BINDING)
    if saved is not _NO_SOURCE_BINDING:
        return FileResumePermission.SOURCE_BOUND if saved == source_identity else FileResumePermission.NONE
    # The v0.9.2 confirmed start can only authorize LFTP's guarded contiguous
    # GET path. A recorded binding, even a stale one, blocks this migration.
    if confirmed_starts is not None:
        started = confirmed_starts.get(file_id)
        if type(started) in (int, float) and math.isfinite(started) and source_identity[1] <= started:
            return FileResumePermission.LEGACY_GET
    return FileResumePermission.NONE


def file_resume_queue_options(
        source_identity: tuple[int, int] | None, permission: FileResumePermission,
) -> dict[str, object]:
    options: dict[str, object] = {"allow_resume": permission is FileResumePermission.SOURCE_BOUND}
    if source_identity is not None:
        options["expected_size"] = source_identity[0]
    if permission is FileResumePermission.LEGACY_GET:
        options["allow_legacy_get_resume"] = True
    return options


_TEMP_SUFFIX = Constants.LFTP_TEMP_FILE_SUFFIX
_STATUS_SUFFIX = ".lftp-pget-status"
SafeStageEntry = Callable[[str, str, bool], str | None]


@dataclass(frozen=True)
class StartupCheckpoint:
    entry: str
    target: str
    is_dir: bool
    source_size: int | None
    source_identity: tuple[int, int] | None


class StartupCheckpointDecision(Enum):
    REFRESH_NESTED_STAGE = auto()


@dataclass(frozen=True)
class FolderResumeProgress:
    source: SystemFile
    fingerprint: str
    stage_bytes: Mapping[str, int]


def startup_recovery_paths(file_ids: Iterable[str], pair_id: PairId) -> set[str]:
    if pair_id is None:
        return set(file_ids)
    paths = set()
    for file_id in file_ids:
        if not isinstance(file_id, str):
            continue
        try:
            decoded = json.loads(file_id)
        except ValueError:
            continue
        if isinstance(decoded, list) and len(decoded) == 2 and decoded[0] == pair_id:
            path = decoded[1]
            if isinstance(path, str) and ModelFile.build_file_id(path, pair_id) == file_id:
                paths.add(path)
    return paths


def eligible_saved_folder(name: str, source: SystemFile | None, blocked_paths: AbstractSet[str]) -> bool:
    return source is not None and source.is_dir and not any(retry_paths_overlap(path, name) for path in blocked_paths)


def index_startup_sources(
        roots: Iterable[SystemFile], saved_folders_by_pair: Mapping[PairId, AbstractSet[str]],
) -> dict[str | None, dict[str, SystemFile]]:
    index: dict[str | None, dict[str, SystemFile]] = {}

    def add(source: SystemFile, relative: str, selected: dict[str, SystemFile]) -> None:
        selected[relative] = source
        children = getattr(source, "iter_children", None)
        if source.is_dir and callable(children):
            for child in children():
                add(child, relative + "/" + child.name, selected)

    for root in roots:
        pair_id = getattr(root, "path_pair_id", None)
        if pair_id in saved_folders_by_pair:
            selected = index.setdefault(pair_id, {})
            # Saved folder Queue verifies its own children against current Remote.
            # Legacy checkpoint discovery cannot use descendants of these roots.
            if root.name in saved_folders_by_pair[pair_id]:
                selected[root.name] = root
            else:
                add(root, root.name, selected)
    return index


def _stage_directory_identity(path: str) -> tuple[int, int, int, int]:
    info = os.stat(path)
    return info.st_dev, info.st_ino, info.st_ctime_ns, info.st_mtime_ns


@dataclass(frozen=True)
class StartupStageListing:
    path: str
    identity: tuple[int, int, int, int]
    names: tuple[str, ...]
    nested_candidates: tuple[str, ...]

    def current_entries(self, path: str) -> list[str]:
        if self.path != path or _stage_directory_identity(path) != self.identity:
            raise OSError(errno.EAGAIN, "Startup staging directory changed before recovery")
        return list(self.names)


@dataclass(frozen=True)
class StartupStageBinding:
    path: str
    refresh_generation: int | None
    local_scanner: tuple[object, str | None, int | None]
    remote_scanner: tuple[object, ScanToken | None]
    local_token: ScanToken | None = field(compare=False)
    eligible: bool = field(compare=False)
    saved_folders: frozenset[str] = field(compare=False)


@dataclass
class _StageRead:
    requested: StartupStageBinding
    reading: tuple[StartupStageBinding, Future[StartupStageListing]] | None = None


class StartupStageReads:
    """Keep staged directory reads scoped to their startup recovery authority."""

    _MAX_ACTIVE_READS = 2

    def __init__(self) -> None:
        self._work: dict[PairId, _StageRead] = {}

    def __bool__(self) -> bool:
        return bool(self._work)

    def request(self, pair_id: PairId, binding: StartupStageBinding) -> None:
        if pair_id in self._work:
            self._work[pair_id].requested = binding
        else:
            self._work[pair_id] = _StageRead(binding)

    def advance(
            self, current_binding: Callable[[PairId], StartupStageBinding | None], wake: Callable[[], None],
    ) -> dict[PairId, StartupStageListing | OSError]:
        ready: dict[PairId, StartupStageListing | OSError] = {}
        waiting: list[_StageRead] = []
        active = 0
        for pair_id, work in tuple(self._work.items()):
            reading = work.reading
            if reading is not None and not reading[1].done():
                active += 1
                continue
            current = current_binding(pair_id)
            if current is None or current != work.requested:
                del self._work[pair_id]
                continue
            # Local scan churn can postpone adoption without restarting the read.
            if not current.eligible or current.local_token != work.requested.local_token:
                continue
            if reading is not None and reading[0] == current and reading[0].saved_folders <= current.saved_folders:
                del self._work[pair_id]
                try:
                    ready[pair_id] = reading[1].result()
                except OSError as error:
                    ready[pair_id] = error
                continue
            work.requested = current
            waiting.append(work)
        # A blocked read retains its slot while a second pair can advance.
        for work in waiting[:self._MAX_ACTIVE_READS - active]:
            binding = work.requested
            work.reading = (binding, start_startup_stage_listing(binding.path, wake, binding.saved_folders))
        return ready


def start_startup_stage_listing(
        path: str, wake: Callable[[], None], saved_folders: frozenset[str] = frozenset(),
) -> Future[StartupStageListing]:
    """Read immutable names and lexical hints for the owner's fresh checks."""
    result: Future[StartupStageListing] = Future()

    def read() -> None:
        try:
            identity = _stage_directory_identity(path)
            names = tuple(os.listdir(path))
            nested = tuple(
                _stage_relative_file(root, name)
                for root, files in _nested_stage_files(path, saved_folders)
                for name in _possible_pget_files(files)
            )
            if _stage_directory_identity(path) != identity:
                raise OSError(errno.EAGAIN, "Startup staging directory changed during enumeration")
            result.set_result(StartupStageListing(path, identity, names, nested))
        except OSError as error:
            result.set_exception(error)
        except Exception as error:
            result.set_exception(OSError(errno.EIO, f"Startup staging enumeration failed ({type(error).__name__})"))
        finally:
            wake()

    try:
        Thread(target=read, name="SeedSyncStartupStage", daemon=True).start()
    except RuntimeError as error:
        result.set_exception(OSError(errno.EBUSY, str(error)))
        wake()
    return result


def _nested_stage_files(staging_path: str, saved_folders: AbstractSet[str]) -> Iterator[tuple[str, list[str]]]:
    for root, directories, files in os.walk(staging_path, followlinks=False):
        relative_root = os.path.relpath(root, staging_path)
        if relative_root in (".", ""):
            # The saved folder Queue validates its own staging tree.
            directories[:] = [name for name in directories if name not in saved_folders]
        else:
            yield relative_root, files


def _stage_relative_file(relative_root: str, name: str) -> str:
    return os.path.join(relative_root, name).replace(os.sep, "/")


def _possible_pget_files(files: list[str]) -> Iterator[str]:
    sidecar_stems = {name.removesuffix(_STATUS_SUFFIX) for name in files if name.endswith(_STATUS_SUFFIX)}
    return (name for name in files if name in sidecar_stems)


def _valid_stage_sidecar(staging_path: str, relative_file: str, safe_entry: SafeStageEntry) -> bool:
    sidecar = safe_entry(staging_path, relative_file + _STATUS_SUFFIX, False)
    return sidecar is not None and Lftp.is_valid_pget_status_file(sidecar)


def discover_nested_checkpoints(
        staging_path: str, entries: list[str], saved_folders: AbstractSet[str], safe_entry: SafeStageEntry,
        *, candidates: tuple[str, ...] | None = None,
) -> set[str]:
    nested_roots = set()
    paths = candidates if candidates is not None else (
        _stage_relative_file(root, name)
        for root, files in _nested_stage_files(staging_path, saved_folders)
        for name in files
    )
    try:
        for relative_file in paths:
            top = relative_file.split("/", 1)[0]
            if top not in saved_folders and _valid_stage_sidecar(staging_path, relative_file, safe_entry):
                entries.append(relative_file)
                nested_roots.add(top)
    except OSError:
        pass
    return nested_roots


def _interrupted_mirror(
        staging_path: str, directory: str, remote: Mapping[str, SystemFile],
        fresh_nested_check: SafeStageEntry | None,
) -> bool | StartupCheckpointDecision:
    try:
        has_temp_children = any(name.endswith(_TEMP_SUFFIX) for name in os.listdir(directory))
        for root, _, files in os.walk(directory, followlinks=False):
            relative_root = os.path.relpath(root, staging_path)
            # A checkpoint can appear inside the subtree after the read finished.
            if fresh_nested_check is not None and any(
                    _valid_stage_sidecar(staging_path, _stage_relative_file(relative_root, name), fresh_nested_check)
                    for name in _possible_pget_files(files)
            ):
                return StartupCheckpointDecision.REFRESH_NESTED_STAGE
            for name in files:
                if not name.endswith(_TEMP_SUFFIX):
                    continue
                relative_file = _stage_relative_file(relative_root, name)
                base_source = remote.get(relative_file[:-len(_TEMP_SUFFIX)])
                suffix_source = remote.get(relative_file)
                # A nested PGET temp belongs to its own checkpoint. A suffix
                # remote leaf alone is a payload that the mirror may resume.
                if base_source is not None or getattr(suffix_source, "is_dir", None) is not False:
                    return False
                has_temp_children = True
    except OSError:
        return False
    return has_temp_children


def classify_startup_checkpoint(
        staging_path: str, entry: str, *, entries: AbstractSet[str], remote: Mapping[str, SystemFile],
        nested_roots: AbstractSet[str], safe_entry: SafeStageEntry,
        permits_legacy: Callable[[str, tuple[int, int]], bool],
        prepared_nested: bool = False,
) -> StartupCheckpoint | StartupCheckpointDecision | None:
    target = entry
    is_dir = False
    needs_legacy_proof = False
    file_path = safe_entry(staging_path, entry, False)
    if entry.endswith(_TEMP_SUFFIX):
        target = entry[:-len(_TEMP_SUFFIX)]
        # A second local target or a literal suffix source makes the legacy
        # temp association ambiguous.
        if file_path is None or target in entries or remote.get(entry) is not None:
            return None
    elif (directory := safe_entry(staging_path, entry, True)) is not None:
        if entry in nested_roots:
            return None
        mirror = _interrupted_mirror(staging_path, directory, remote, safe_entry if prepared_nested else None)
        if mirror is StartupCheckpointDecision.REFRESH_NESTED_STAGE:
            return mirror
        if not mirror:
            return None
        is_dir = True
    else:
        if file_path is None:
            return None
        if not _valid_stage_sidecar(staging_path, entry, safe_entry):
            if any(candidate in entries for candidate in (
                    entry + _TEMP_SUFFIX, entry + _STATUS_SUFFIX, entry + _TEMP_SUFFIX + _STATUS_SUFFIX,
            )):
                return None
            needs_legacy_proof = True

    source = remote.get(target)
    if source is None or getattr(source, "is_dir", None) is not is_dir:
        return None
    size = getattr(source, "size", None)
    mtime_ns = getattr(source, "mtime_ns", None)
    identity = (size, mtime_ns // 1_000_000_000) if (
        not is_dir and type(size) is int and size >= 0 and type(mtime_ns) is int and mtime_ns >= 0
    ) else None
    if needs_legacy_proof:
        if identity is None or not permits_legacy(target, identity):
            return None
        assert file_path is not None
        try:
            info = os.lstat(file_path)
        except OSError:
            return None
        if not stat.S_ISREG(info.st_mode) or info.st_size > identity[0]:
            return None
    return StartupCheckpoint(entry, target, is_dir, size, identity)


def plan_startup_checkpoints(
        staging_path: str, entries: list[str], remote: Mapping[str, SystemFile], saved_folders: AbstractSet[str],
        safe_entry: SafeStageEntry, permits_legacy: Callable[[str, tuple[int, int]], bool], *,
        nested_candidates: tuple[str, ...] | None,
) -> Iterator[StartupCheckpoint | StartupCheckpointDecision | None]:
    nested_roots = discover_nested_checkpoints(staging_path, entries, saved_folders, safe_entry,
                                               candidates=nested_candidates)
    entry_names = set(entries)
    # Saved folder Queue owns its retained children. Check every other entry
    # as it is consumed, so earlier reservations can still fence later work.
    return (classify_startup_checkpoint(
        staging_path, entry, entries=entry_names, remote=remote, nested_roots=nested_roots, safe_entry=safe_entry,
        permits_legacy=permits_legacy, prepared_nested=nested_candidates is not None,
    ) for entry in entries if entry.split("/", 1)[0] not in saved_folders)
