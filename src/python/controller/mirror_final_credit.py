"""Verify exact MIRROR exclusions against current and retained Final evidence."""

from collections import OrderedDict
from dataclasses import dataclass, field
import re
from types import MappingProxyType
from typing import Callable, Iterator, Mapping

from lftp import LftpJobStatus
from system import SystemFile

from .final_leaf_inventory import (
    FinalLeafInventory, PortableFinalLeaf, QueueExclusionObservations, matches_portable_final_identity,
    portable_final_inventory,
)
from .split_root_progress import mirror_reports_subset


_RETAINED_ROOT_LIMIT = 16
_ESCAPED_CHARACTER = re.compile(r"\\(.)", re.DOTALL)
_LeafEvidence = Mapping[str, PortableFinalLeaf]


@dataclass(slots=True)
class _SelectedPaths:
    children: dict[str, "_SelectedPaths"] = field(default_factory=dict)
    path: str | None = None


def _selected_paths(patterns: frozenset[str], previous: _LeafEvidence | None) -> _SelectedPaths:
    root = _SelectedPaths()
    for pattern in patterns:
        if not isinstance(pattern, str) or not pattern.startswith("^") or not pattern.endswith("$"):
            continue
        path = _ESCAPED_CHARACTER.sub(r"\1", pattern[1:-1])
        parts = path.split("/")
        if (pattern != f"^{re.escape(path)}$" or any(part in ("", ".", "..") for part in parts)
                or (previous is not None and path not in previous)):
            continue
        current = root
        for part in parts:
            child = current.children.get(part)
            if child is None:
                child = current.children[part] = _SelectedPaths()
            current = child
        current.path = path
    return root


def _selected_children(root: SystemFile | None, selected: _SelectedPaths) -> dict[str, SystemFile | None]:
    children: dict[str, SystemFile | None] = {}
    if root is not None:
        for child in root.iter_children():
            if child.name in selected.children:
                # Ambiguous scanner siblings cannot prove a particular path.
                children[child.name] = None if child.name in children else child
    return children


def _verified_leaves(
        selected: _SelectedPaths, remote: SystemFile, local: SystemFile,
        active: SystemFile | None, previous: _LeafEvidence | None,
) -> Iterator[tuple[str, SystemFile]]:
    pending = [(selected, remote, local, active)]
    while pending:
        paths, source, final, staging = pending.pop()
        if (source.is_dir != final.is_dir or final.has_staging_collision
                or (staging is not None and (staging.has_staging_collision or not source.is_dir or not staging.is_dir))):
            continue
        if not source.is_dir:
            path = paths.path
            if (path is not None and not final.status_sidecar_ready and matches_portable_final_identity(source, final)
                    and (previous is None or matches_portable_final_identity(source, previous[path]))):
                yield path, final
            continue
        if not paths.children:
            continue
        remote_children = _selected_children(source, paths)
        local_children = _selected_children(final, paths)
        active_children = _selected_children(staging, paths)
        for name, child_paths in paths.children.items():
            remote_child, local_child = remote_children.get(name), local_children.get(name)
            active_child = active_children.get(name)
            if remote_child is not None and local_child is not None and (
                    active_child is not None or name not in active_children):
                pending.append((child_paths, remote_child, local_child, active_child))


class MirrorFinalCredit:
    """Own detached Final exclusion evidence for up to sixteen roots."""

    def __init__(self) -> None:
        self._verified: OrderedDict[str, _LeafEvidence] = OrderedDict()

    def _remember(self, file_id: str, leaves: dict[str, PortableFinalLeaf]) -> None:
        if not leaves:
            self._verified.pop(file_id, None)
            return
        self._verified[file_id] = MappingProxyType(leaves)
        self._verified.move_to_end(file_id)
        if len(self._verified) > _RETAINED_ROOT_LIMIT:
            self._verified.popitem(last=False)

    def copy_for_roots(self, file_ids: set[str]) -> "MirrorFinalCredit":
        copy = MirrorFinalCredit()
        copy._verified.update((file_id, leaves) for file_id, leaves in self._verified.items() if file_id in file_ids)
        return copy

    def clear(self) -> None:
        self._verified.clear()

    def forget_missing(self, local: Callable[[str], SystemFile | None], remote: Callable[[str], SystemFile | None]) -> None:
        for file_id in tuple(self._verified):
            if not (getattr(local(file_id), "is_dir", False) and getattr(remote(file_id), "is_dir", False)):
                self._verified.pop(file_id)

    def forget_path(self, file_id: str, parts: tuple[str, ...]) -> None:
        verified = self._verified.get(file_id)
        if verified is not None:
            path = "/".join(parts)
            prefix = path + "/"
            remaining = {name: leaf for name, leaf in verified.items() if name != path and not name.startswith(prefix)}
            if len(remaining) != len(verified):
                if remaining:
                    self._verified[file_id] = MappingProxyType(remaining)
                else:
                    self._verified.pop(file_id)

    def queue_inventory(
            self, file_id: str, remote: SystemFile, local: SystemFile,
            *, observations: QueueExclusionObservations | None = None,
    ) -> FinalLeafInventory:
        """Capture immutable credit evidence while collecting authorized Queue exclusions."""
        leaves = {}

        def capture(path: str, leaf: SystemFile) -> None:
            if not leaf.status_sidecar_ready:
                leaves[path] = PortableFinalLeaf(leaf.size, leaf.mtime_ns)

        inventory = portable_final_inventory(
            remote, local, include_paths=True, observations=observations, accepted_leaf=capture,
        )
        self._remember(file_id, leaves)
        return inventory

    def running_bytes(
            self, file_id: str, remote: SystemFile | None, local: SystemFile | None, active: SystemFile | None,
            status: LftpJobStatus | None, *, local_refreshing: bool, verify_counterless: bool = False,
    ) -> int | None:
        """Return verified Final bytes, or None for a job outside this projection."""
        if (status is None or status.type != LftpJobStatus.Type.MIRROR or status.state != LftpJobStatus.State.RUNNING
                or status.file_id != file_id or status.path_pair_id is None or not status.mirror_exclusion_patterns):
            return None
        if remote is None or not remote.is_dir or local is None or not local.is_dir:
            return 0
        raw_bytes, reported_total = status.total_transfer_state[:2]
        # A whole-root report needs the proof only if Final can raise its floor.
        if not mirror_reports_subset(reported_total, remote.size) and not (
                verify_counterless if raw_bytes is None else raw_bytes < local.size):
            return 0
        previous = self._verified.get(file_id) if local_refreshing else None
        if local_refreshing and previous is None:
            return 0
        selected = _selected_paths(status.mirror_exclusion_patterns, previous)
        leaves = _verified_leaves(selected, remote, local, active, previous)
        if local_refreshing:
            return sum(leaf.size for _, leaf in leaves)
        verified = {path: PortableFinalLeaf(leaf.size, leaf.mtime_ns) for path, leaf in leaves}
        byte_count = sum(leaf.size for leaf in verified.values())
        if byte_count:
            self._remember(file_id, verified)
        return byte_count
