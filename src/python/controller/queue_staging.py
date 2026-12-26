"""Check the exact staged or placed files that a folder mirror must skip."""

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from itertools import groupby
import os
import stat
from typing import Iterable, NamedTuple, AbstractSet

from .placement_commands import ScopedOwnerOverlap
from . import retirement_journal
from .scan import root_proof
from model import ModelFile
from system import SystemFile
from typing import Callable
from .persist_keys import has_persist_marker

from .final_leaf_inventory import final_mtime_category
from .placement_artifacts import STAGING_SIDECARS


class QueueStagingLeaf(NamedTuple):
    relative_path: str
    size: int
    remote_mtime_ns: int
    staging_mtime_ns: int
    staging_created_at: datetime


def _validate_component(part: str) -> None:
    if part in ("", ".", "..") or "/" in part or "\\" in part or "\x00" in part:
        raise ValueError("Invalid Queue path component")


@contextmanager
def _open_parent(directory: str, parts: tuple[str, ...]) -> Iterator[int | None]:
    for component in parts:
        _validate_component(component)
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    parent = os.open(directory, flags)
    try:
        for component in parts:
            try:
                child = os.open(component, flags, dir_fd=parent)
            except FileNotFoundError:
                yield None
                return
            os.close(parent)
            parent = child
            directory = os.path.join(directory, component)
        yield parent
    finally:
        try:
            # Even a missing child proves nothing if the open parent was replaced.
            if not os.path.samestat(os.fstat(parent), os.lstat(directory)):
                raise OSError("Queue plan parent changed")
        finally:
            os.close(parent)


def _stable_entry(parent: int, leaf: str, checkpoints: bool) -> os.stat_result | None:
    def named(entry: str) -> os.stat_result | None:
        try:
            return os.stat(entry, dir_fd=parent, follow_symlinks=False)
        except FileNotFoundError:
            return None

    initial = named(leaf)
    if checkpoints and any(named(leaf + suffix) is not None for suffix in STAGING_SIDECARS):
        raise OSError("Queue plan staging checkpoint changed")
    current = named(leaf)
    if initial != current or (initial is not None and current is not None and (
            initial.st_mtime_ns != current.st_mtime_ns or initial.st_ctime_ns != current.st_ctime_ns)):
        raise OSError("Queue plan leaf changed")
    return current


def _stable_leaf(directory: str, parts: tuple[str, ...], *, checkpoints: bool) -> os.stat_result | None:
    _validate_component(parts[-1])
    with _open_parent(directory, parts[:-1]) as parent:
        return None if parent is None else _stable_entry(parent, parts[-1], checkpoints)


class FolderLeaf(NamedTuple):
    parts: tuple[str, ...]
    staged: bool
    size: int
    mtime_ns: int | None
    created: datetime | None

    @classmethod
    def capture(cls, node: SystemFile, parent: tuple[str, ...] = ()) -> Iterable["FolderLeaf"]:
        parts = (*parent, node.name)
        if not node.is_dir:
            yield cls(parts, node.is_staging, node.size, node.mtime_ns, node.timestamp_created)
        else:
            for child in node.iter_children():
                yield from cls.capture(child, parts)

    def matches(self, current: os.stat_result) -> bool:
        return (stat.S_ISREG(current.st_mode) and current.st_nlink == 1
                and current.st_size == self.size and current.st_mtime_ns == self.mtime_ns
                and datetime.fromtimestamp(current.st_ctime) == self.created)


def folder_leaves_current(staging: str, final: str, leaves: tuple[FolderLeaf, ...]) -> bool:
    """Share one no-follow parent descriptor among adjacent leaves of the same directory."""
    for (staged, parts), siblings in groupby(leaves, lambda leaf: (leaf.staged, leaf.parts[:-1])):
        with _open_parent(staging if staged else final, parts) as parent:
            if parent is None:
                return False
            for leaf in siblings:
                name = leaf.parts[-1]
                _validate_component(name)
                current = _stable_entry(parent, name, staged)
                if current is None or not leaf.matches(current):
                    return False
    return True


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


def scope_is_clear(
        name: str, pair_id: str | None, leaves: tuple[QueueStagingLeaf, ...],
        owners: Iterable[str], native_ids: Iterable[str | None], stopped: AbstractSet[str],
) -> bool:
    overlaps = ScopedOwnerOverlap(pair_id, (name,), include_unscoped=True)
    return (not any(map(overlaps, owners)) and not any(native is None or overlaps(native) for native in native_ids)
            and not has_persist_marker(stopped, name, pair_id)
            and not any(has_persist_marker(stopped, name + "/" + leaf.relative_path, pair_id) for leaf in leaves))

def missing_root_token(
        file: ModelFile, scanner: object, remote_ready: Iterable[str | None], *, probe: bool,
        pending_completion: Callable[[tuple[str, str, str | None]], bool],
        resolve: Callable[[str, str], tuple[str, str, str, str] | None],
        retirement: Callable[[str, str, str, str, tuple[str, str]], tuple[str, list[object]]],
) -> tuple[str, int] | None:
    """Bind a fresh remote-only root to exact local absence for manual Queue."""
    pair_id = file.path_pair_id
    if (
        not pair_id or file.parent is not None or file.full_path != file.name
        or "/" in file.name or "\\" in file.name
        or file.state != ModelFile.State.DEFAULT or file.local_size is not None or file.local_present
        or not file.remote_has_transferable_content or file.explicitly_stopped or file.final_move_pending
        or pending_completion((file.name, pair_id, file.path_pair_name))
        or pair_id not in remote_ready
        or os.stat not in os.supports_dir_fd or not hasattr(os, "O_NOFOLLOW") or not hasattr(os, "O_DIRECTORY")
    ):
        return None
    read_scope = getattr(scanner, "root_scan_authority_snapshot", None)
    scope = read_scope(pair_id) if callable(read_scope) else None
    if not root_proof.valid_snapshot(scope):
        return None
    # Use the current scanner identity to fence admission. Only the
    # no-follow filesystem checks below prove absence for the selected root.
    token = scope[:2]
    if not probe:
        return token
    try:
        paths = resolve(file.name, pair_id)
        if paths is None:
            return None
        staging_root, final_root, staging, final = paths
        journal, context = retirement(file.name, pair_id, staging, final, paths[:2])
        if file.is_dir:
            if retirement_journal.path_exists(journal):
                return None
        elif not retirement_journal.permits_fresh_file(journal, context, staging, final):
            return None
        return token if roots_absent(staging_root, final_root, file.name) else None
    except OSError:
        return None
