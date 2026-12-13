"""Check the exact staged or placed files that a folder mirror must skip."""

from datetime import datetime
import os
import stat
from typing import NamedTuple

from common import Constants

from .final_leaf_inventory import final_mtime_category


class QueueStagingLeaf(NamedTuple):
    relative_path: str
    size: int
    remote_mtime_ns: int
    staging_mtime_ns: int
    staging_created_at: datetime


_CHECKPOINTS = (Constants.LFTP_TEMP_FILE_SUFFIX, ".lftp-pget-status",
                Constants.LFTP_TEMP_FILE_SUFFIX + ".lftp-pget-status")


def _stable_leaf(directory: str, parts: tuple[str, ...], *, checkpoints: bool) -> os.stat_result | None:
    if any(part in ("", ".", "..") or "/" in part or "\\" in part or "\x00" in part for part in parts):
        raise ValueError("Invalid Queue path component")
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    parent = os.open(directory, flags)

    def named(entry: str) -> os.stat_result | None:
        try:
            return os.stat(entry, dir_fd=parent, follow_symlinks=False)
        except FileNotFoundError:
            return None

    try:
        for component in parts[:-1]:
            try:
                child = os.open(component, flags, dir_fd=parent)
            except FileNotFoundError:
                return None
            os.close(parent)
            parent = child
            directory = os.path.join(directory, component)
        leaf = parts[-1]
        initial = named(leaf)
        if checkpoints and any(named(leaf + suffix) is not None for suffix in _CHECKPOINTS):
            raise OSError("Queue plan staging checkpoint changed")
        current = named(leaf)
        if initial != current or (initial is not None and current is not None and (
                initial.st_mtime_ns != current.st_mtime_ns or initial.st_ctime_ns != current.st_ctime_ns)):
            raise OSError("Queue plan leaf changed")
        return current
    finally:
        try:
            # Even a missing child proves nothing if the open parent was replaced.
            if not os.path.samestat(os.fstat(parent), os.lstat(directory)):
                raise OSError("Queue plan parent changed")
        finally:
            os.close(parent)


def roots_absent(staging: str, final: str, name: str) -> bool:
    if staging == final or os.name != "posix" or os.stat not in os.supports_dir_fd:
        return False
    try:
        return all(_stable_leaf(root, (name,), checkpoints=True) is None for root in (staging, final))
    except (OSError, ValueError):
        return False


def has_custody(staging: str, final: str, name: str, leaves: tuple[QueueStagingLeaf, ...]) -> bool:
    if staging == final or os.name != "posix" or os.stat not in os.supports_dir_fd:
        return False
    try:
        for leaf in leaves:
            parts = (name, *leaf.relative_path.split("/"))
            staged = _stable_leaf(staging, parts, checkpoints=True)
            placed = _stable_leaf(final, parts, checkpoints=False)
            if staged is not None:
                if (placed is not None or not stat.S_ISREG(staged.st_mode) or staged.st_nlink != 1
                        or staged.st_size != leaf.size or staged.st_mtime_ns != leaf.staging_mtime_ns
                        or datetime.fromtimestamp(staged.st_ctime) != leaf.staging_created_at):
                    return False
            elif (placed is None or not stat.S_ISREG(placed.st_mode) or placed.st_size != leaf.size or
                  final_mtime_category(leaf.remote_mtime_ns, placed.st_mtime_ns) not in ("exact", "portable_second_match")):
                return False
    except (OSError, ValueError, OverflowError):
        return False
    return True
