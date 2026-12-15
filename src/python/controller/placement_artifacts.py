"""LFTP artifact policy and the namespace receipt used by placement workers."""

from dataclasses import dataclass
import os
import stat
from typing import Callable

from common import Constants
from system import SystemFile

from .final_leaf_inventory import resolve_scan_path
from .placement_namespace import file_stamp
from .storage_geometry import path_is_within


STAGING_SIDECARS = (Constants.LFTP_TEMP_FILE_SUFFIX, ".lftp-pget-status",
                    Constants.LFTP_TEMP_FILE_SUFFIX + ".lftp-pget-status")


def staging_artifacts_present(
        source: str, *, include_source: bool = False, lftp_payload_stamp: tuple[int, ...] | None = None,
) -> bool:
    """Only exempt a planned .lftp payload while its exact evidence still matches."""
    for suffix in (("", *STAGING_SIDECARS) if include_source else STAGING_SIDECARS):
        expected = lftp_payload_stamp if suffix == Constants.LFTP_TEMP_FILE_SUFFIX else None
        try:
            info = os.lstat(source + suffix)
            if expected is not None and file_stamp(info) == expected:
                continue
        except FileNotFoundError:
            if expected is not None:
                return True
            continue
        except OSError:
            return True
        return True
    return False


def source_has_artifact(staging: str, source: str, remote_leaf_exists: Callable[[str], bool | None]) -> bool:
    """Inspect one source without following links or treating a real .lftp leaf as temporary."""
    try:
        root = os.path.realpath(staging)
        if os.path.islink(source) or not path_is_within(os.path.realpath(source), root):
            return True
        if not os.path.isdir(source):
            return staging_artifacts_present(source)
        directories = [(source, "")]
        while directories:
            directory, prefix = directories.pop()
            if not stat.S_ISDIR(os.lstat(directory).st_mode) or not path_is_within(os.path.realpath(directory), root):
                return True
            with os.scandir(directory) as entries:
                for entry in entries:
                    mode = os.lstat(entry.path).st_mode
                    if stat.S_ISLNK(mode) or not path_is_within(os.path.realpath(entry.path), root):
                        return True
                    relative = prefix + entry.name
                    if stat.S_ISDIR(mode):
                        directories.append((entry.path, relative + "/"))
                    elif is_lftp_artifact(relative, remote_leaf_exists):
                        return True
        return False
    except (OSError, ValueError):
        return True


class StagingArtifactBlocked(Exception):
    """Stage contains temporary transfer data or its namespace changed."""


def is_lftp_artifact(relative: str, remote_leaf_exists: Callable[[str], bool | None]) -> bool:
    if relative.endswith(".lftp-pget-status"):
        return True
    suffix = Constants.LFTP_TEMP_FILE_SUFFIX
    if not relative.endswith(suffix):
        return False
    suffix_exists = remote_leaf_exists(relative)
    if suffix_exists is True:
        return False
    return suffix_exists is not False or remote_leaf_exists(relative[:-len(suffix)]) is not False


def scanned_remote_leaf(root: SystemFile | None, relative: str) -> bool | None:
    """Distinguish a known regular leaf and proved absence from an ambiguous spelling."""
    if not isinstance(root, SystemFile):
        return None
    leaf, known = resolve_scan_path(root, tuple(relative.split("/")))
    return (leaf is not None and not leaf.is_dir) if known else None


@dataclass(frozen=True)
class StagingArtifactScope:
    staging_root: str
    source: str
    remote: SystemFile

    def remote_leaf_exists(self, relative: str) -> bool | None:
        return scanned_remote_leaf(self.remote, relative)

    def is_artifact(self, relative: str) -> bool:
        # Manifests start at ".", while a live walk uses paths relative to the root.
        # Remove only that leading marker. Interior dot segments remain invalid.
        path = relative.removeprefix("." + os.sep).replace(os.sep, "/")
        return is_lftp_artifact(path, self.remote_leaf_exists)

    def check_entry(self, path: str, info: os.stat_result, staging_root: str) -> None:
        if stat.S_ISLNK(info.st_mode) or not path_is_within(os.path.realpath(path), staging_root):
            raise StagingArtifactBlocked(path)
        if not stat.S_ISDIR(info.st_mode):
            if self.is_artifact(os.path.relpath(path, self.source)):
                raise StagingArtifactBlocked(path)


@dataclass(frozen=True)
class StagingArtifactWitness:
    directories: tuple[tuple[str, tuple[int, int, int, int, int, int]], ...]
    files: tuple[tuple[str, tuple[int, int, int, int, int, int]], ...] = ()

    def require_current(self) -> None:
        # Check the namespace last when the same receipt also binds file metadata.
        for path, stamp in self.files + self.directories:
            try:
                current = file_stamp(os.lstat(path))
            except OSError as error:
                raise StagingArtifactBlocked(path) from error
            if current != stamp:
                raise StagingArtifactBlocked(path)
