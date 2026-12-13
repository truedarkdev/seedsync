"""Pin both parents and bind an offered child to one physical staging file."""

from contextlib import ExitStack
from dataclasses import dataclass
import os
import stat
from typing import Callable, Optional

from .placement_artifacts import staging_artifacts_present
from .placement_namespace import file_stamp
from .retry_move import MoveFromStagingResult
from .storage_geometry import mkdir_if_missing, placement_path_parts


def _valid_part(name: str) -> bool:
    return name not in ("", ".", "..") and "/" not in name and "\x00" not in name


def open_parent(root: str, components: list[str], create: bool) -> Optional[int]:
    """Hold a no-follow directory descriptor for a contained child parent."""
    if os.name != "posix" or not os.path.isdir("/proc/self/fd"):
        return None
    o_directory = getattr(os, "O_DIRECTORY", None)
    o_no_follow = getattr(os, "O_NOFOLLOW", None)
    if type(o_directory) is not int or type(o_no_follow) is not int or \
            os.open not in os.supports_dir_fd or os.mkdir not in os.supports_dir_fd:
        return None
    flags = os.O_RDONLY | o_directory | o_no_follow
    descriptor: Optional[int] = None
    try:
        descriptor = os.open(root, flags)
        for component in components:
            if not _valid_part(component):
                return None
            try:
                child = os.open(component, flags, dir_fd=descriptor)
            except FileNotFoundError:
                if not create:
                    return None
                mkdir_if_missing(component, dir_fd=descriptor)
                child = os.open(component, flags, dir_fd=descriptor)
            parent_descriptor = descriptor
            descriptor = child
            os.close(parent_descriptor)
        result = descriptor
        descriptor = None
        return result
    except OSError:
        return None
    finally:
        if descriptor is not None:
            try:
                os.close(descriptor)
            except OSError:
                pass


def _remote_identity(info: os.stat_result) -> tuple[int, int]:
    return info.st_size, info.st_mtime_ns // 1_000_000_000


@dataclass
class ChildPlacementSource:
    remote_identity: tuple[int, int]
    lifecycle_epochs: tuple[int, int]
    refresh_generation: int
    filesystem_identity: Optional[tuple[int, ...]] = None

    def bind(self, info: os.stat_result) -> bool:
        """Pin the first matching probe, even if the transfer slot is still busy."""
        stamp = file_stamp(info)
        if self.filesystem_identity is None and stat.S_ISREG(info.st_mode) and _remote_identity(info) == self.remote_identity:
            self.filesystem_identity = stamp
        return self.filesystem_identity == stamp


@dataclass(frozen=True)
class AnchoredChild:
    paths: tuple[str, str, str, str]
    parents: tuple[int, int]
    source_stat: os.stat_result

    def still_matches(self, remote: tuple[int, int]) -> bool:
        current = os.lstat(self.paths[2])
        return (file_stamp(current) == file_stamp(self.source_stat) and
                _remote_identity(current) == remote and not staging_artifacts_present(self.paths[2]))


def prepare(
        stack: ExitStack, name: str, resolved: tuple[str, str, str, str],
        expected: ChildPlacementSource | None, may_adopt_final: Callable[[], bool],
) -> AnchoredChild | MoveFromStagingResult:
    """The caller retains the stack through publication, including any worker handoff."""
    parts = placement_path_parts(name)
    staging, final, source_path, destination_path = resolved
    if parts is None or (source_path, destination_path) != tuple(
            os.path.normpath(os.path.join(root, *parts)) for root in (staging, final)):
        return MoveFromStagingResult.FAILED
    *components, leaf = parts
    src = open_parent(staging, components, False)
    if src is None:
        return MoveFromStagingResult.FAILED
    stack.callback(os.close, src)
    dst = open_parent(final, components, True)
    if dst is None:
        return MoveFromStagingResult.FAILED
    stack.callback(os.close, dst)
    source = f"/proc/self/fd/{src}/{leaf}"
    destination = f"/proc/self/fd/{dst}/{leaf}"
    try:
        info = os.lstat(source)
    except FileNotFoundError:
        if expected is not None or not may_adopt_final() or staging_artifacts_present(source, include_source=True):
            return MoveFromStagingResult.DEFERRED
        return (MoveFromStagingResult.ALREADY_COMPLETED if stat.S_ISREG(os.lstat(destination).st_mode)
                else MoveFromStagingResult.FAILED)
    if expected is not None and not expected.bind(info):
        return MoveFromStagingResult.DEFERRED
    if not stat.S_ISREG(info.st_mode):
        return MoveFromStagingResult.FAILED
    return AnchoredChild((staging, final, source, destination), (src, dst), info)
