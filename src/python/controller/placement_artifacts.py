"""LFTP artifact policy and the namespace receipt used by placement workers."""

from dataclasses import dataclass
import os
import stat
from typing import Callable

from common import Constants
from system import SystemFile

from .placement_namespace import file_stamp
from .storage_geometry import path_is_within


class StagingArtifactBlocked(Exception):
    """Stage contains temporary transfer data or its namespace changed."""


def is_lftp_artifact(relative: str, remote_leaf_exists: Callable[[str], bool]) -> bool:
    if relative.endswith(".lftp-pget-status"):
        return True
    suffix = Constants.LFTP_TEMP_FILE_SUFFIX
    return (relative.endswith(suffix) and not remote_leaf_exists(relative) and
            remote_leaf_exists(relative[:-len(suffix)]))


@dataclass(frozen=True)
class StagingArtifactScope:
    staging_root: str
    source: str
    remote: SystemFile

    def remote_leaf_exists(self, relative: str) -> bool:
        node = self.remote
        for component in relative.split("/"):
            if not node.is_dir:
                return False
            child = next((child for child in node.iter_children() if child.name == component), None)
            if child is None:
                return False
            node = child
        return not node.is_dir

    def check_entry(self, path: str, info: os.stat_result, staging_root: str) -> None:
        if stat.S_ISLNK(info.st_mode) or not path_is_within(os.path.realpath(path), staging_root):
            raise StagingArtifactBlocked(path)
        if not stat.S_ISDIR(info.st_mode):
            relative = os.path.relpath(path, self.source).replace(os.sep, "/")
            if is_lftp_artifact(relative, self.remote_leaf_exists):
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
