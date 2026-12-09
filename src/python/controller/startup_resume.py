"""Source binding and staged checkpoint eligibility for transfer recovery."""

from __future__ import annotations

from concurrent.futures import Future
from dataclasses import dataclass
from enum import Enum, auto
import errno
import math
import os
import stat
from threading import Thread
from typing import AbstractSet, Callable, Mapping

from common import Constants
from lftp import Lftp
from system import SystemFile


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
    target: str
    is_dir: bool
    source: SystemFile


def _stage_directory_identity(path: str) -> tuple[int, int, int, int]:
    info = os.stat(path)
    return info.st_dev, info.st_ino, info.st_ctime_ns, info.st_mtime_ns


@dataclass(frozen=True)
class StartupStageListing:
    path: str
    identity: tuple[int, int, int, int]
    names: tuple[str, ...]

    def current_entries(self, path: str) -> list[str]:
        if self.path != path or _stage_directory_identity(path) != self.identity:
            raise OSError(errno.EAGAIN, "Startup staging directory changed before recovery")
        return list(self.names)


def start_startup_stage_listing(path: str, wake: Callable[[], None]) -> Future[StartupStageListing]:
    """Read immutable names. The model owner limits concurrency and admits results."""
    result: Future[StartupStageListing] = Future()

    def read() -> None:
        try:
            identity = _stage_directory_identity(path)
            names = tuple(os.listdir(path))
            if _stage_directory_identity(path) != identity:
                raise OSError(errno.EAGAIN, "Startup staging directory changed during enumeration")
            result.set_result(StartupStageListing(path, identity, names))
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


def discover_nested_checkpoints(
        staging_path: str, entries: list[str], saved_folders: AbstractSet[str], safe_entry: SafeStageEntry,
) -> set[str]:
    nested_roots = set()
    try:
        for root, directories, files in os.walk(staging_path, followlinks=False):
            relative_root = os.path.relpath(root, staging_path)
            if relative_root in (".", ""):
                # The saved folder Queue validates its own staging tree.
                directories[:] = [name for name in directories if name not in saved_folders]
                continue
            for name in files:
                relative_file = os.path.join(relative_root, name).replace(os.sep, "/")
                sidecar = safe_entry(staging_path, relative_file + _STATUS_SUFFIX, False)
                if sidecar is not None and Lftp.is_valid_pget_status_file(sidecar):
                    entries.append(relative_file)
                    nested_roots.add(relative_file.split("/", 1)[0])
    except OSError:
        pass
    return nested_roots


def _interrupted_mirror(staging_path: str, directory: str, remote: Mapping[str, SystemFile]) -> bool:
    try:
        has_temp_children = any(name.endswith(_TEMP_SUFFIX) for name in os.listdir(directory))
        for root, _, files in os.walk(directory, followlinks=False):
            relative_root = os.path.relpath(root, staging_path)
            for name in files:
                if not name.endswith(_TEMP_SUFFIX):
                    continue
                relative_file = os.path.join(relative_root, name).replace(os.sep, "/")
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
        legacy_identity: Callable[[str, SystemFile], tuple[int, int] | None],
) -> StartupCheckpoint | None:
    target = entry
    is_dir = False
    file_path = safe_entry(staging_path, entry, False)
    if entry.endswith(_TEMP_SUFFIX):
        target = entry[:-len(_TEMP_SUFFIX)]
        # A second local target or a literal suffix source makes the legacy
        # temp association ambiguous.
        if file_path is None or target in entries or remote.get(entry) is not None:
            return None
    elif (directory := safe_entry(staging_path, entry, True)) is not None:
        if entry in nested_roots or not _interrupted_mirror(staging_path, directory, remote):
            return None
        is_dir = True
    else:
        sidecar = safe_entry(staging_path, entry + _STATUS_SUFFIX, False)
        if sidecar is None or not Lftp.is_valid_pget_status_file(sidecar):
            source = remote.get(entry)
            if file_path is None or source is None or any(candidate in entries for candidate in (
                    entry + _TEMP_SUFFIX, entry + _STATUS_SUFFIX, entry + _TEMP_SUFFIX + _STATUS_SUFFIX,
            )):
                return None
            identity = legacy_identity(entry, source)
            if identity is None:
                return None
            try:
                info = os.lstat(file_path)
            except OSError:
                return None
            if not stat.S_ISREG(info.st_mode) or info.st_size > identity[0]:
                return None

    source = remote.get(target)
    if source is None or getattr(source, "is_dir", None) is not is_dir:
        return None
    return StartupCheckpoint(target, is_dir, source)
