"""Portable Final-tree proof for Queue and split-root transfer credit."""

from dataclasses import dataclass
from typing import Callable, ClassVar, Literal, NamedTuple

from system.file import SystemFile


_MtimeCategory = Literal["exact", "raw_mismatch", "portable_second_match", "missing"]


class FinalLeafInventory(NamedTuple):
    paths: tuple[str, ...]
    byte_count: int


@dataclass(frozen=True, slots=True)
class PortableFinalLeaf:
    """Immutable identity of a regular leaf verified in Final."""

    size: int
    mtime_ns: int
    is_dir: ClassVar[bool] = False
    is_staging: ClassVar[bool] = False
    has_staging_collision: ClassVar[bool] = False


def final_mtime_category(remote_ns: int | None, local_ns: int | None) -> _MtimeCategory:
    if type(remote_ns) is not int or type(local_ns) is not int:
        return "missing"
    if remote_ns == local_ns:
        return "exact"
    second = 1_000_000_000
    if local_ns % second == 0 and local_ns // second == remote_ns // second:
        return "portable_second_match"
    return "raw_mismatch"


def _matches_final_leaf(remote: SystemFile, local: SystemFile | PortableFinalLeaf, mtime: _MtimeCategory) -> bool:
    return not local.is_staging and not local.has_staging_collision and local.size == remote.size and \
        mtime in ("exact", "portable_second_match")


def matches_portable_final_identity(remote: SystemFile, local: SystemFile | PortableFinalLeaf) -> bool:
    """Accept exact mtimes or a Final mtime truncated by LFTP to whole seconds."""
    return not remote.is_dir and not local.is_dir and _matches_final_leaf(remote, local, final_mtime_category(remote.mtime_ns, local.mtime_ns))


_LeafObservation = (
    "remote_leaf", "local_leaf", "remote_only_leaf", "local_only_leaf", "staging_sibling_leaf",
    "staging_candidate_leaf", "excluded_leaf", "rejected_leaf", "collision_rejected_leaf",
    "size_mismatch_leaf", "type_mismatch_leaf", "status_sidecar_leaf",
)
_MtimeObservation = ("exact", "raw_mismatch", "portable_second_match", "missing")
_ReadinessObservation = ("local", "remote", "unknown")
_RejectionObservation = (
    "remote_only", "local_only", "type_mismatch", "staging", "collision", "status_sidecar",
    "size_mismatch", "mtime_raw_mismatch", "mtime_missing", "not_ready",
)


def _presence(keys: tuple[str, ...], observed: set[str]) -> dict[str, bool]:
    return {f"{key}_present": key in observed for key in keys}


def _has_leaf(node: SystemFile) -> bool:
    return not node.is_dir or any(_has_leaf(child) for child in node.iter_children())


class QueueExclusionObservations:
    """Bounded observations of the proof. Only the inventory authorizes exclusion."""

    def __init__(self) -> None:
        self.leaves: set[str] = set()
        self.mtimes: set[str] = set()
        self.readiness: set[str] = set()
        self.rejections: set[str] = set()

    def matched_leaf(self, remote: SystemFile, local: SystemFile, *, mtime: _MtimeCategory,
                     collision: bool, accepted: bool) -> None:
        self.leaves.update(("remote_leaf", "local_leaf", "excluded_leaf" if accepted else "rejected_leaf"))
        self.mtimes.add(mtime)
        self.readiness.add("unknown" if mtime == "missing" else "local")
        size_matches = local.size == remote.size
        if not size_matches:
            self.leaves.add("size_mismatch_leaf")
        if local.is_staging:
            self.leaves.add("staging_candidate_leaf")
        if local.status_sidecar_ready:
            self.leaves.add("status_sidecar_leaf")
        if collision:
            self.leaves.add("collision_rejected_leaf")
            self.rejections.add("collision")
        elif local.is_staging:
            self.rejections.add("staging")
        elif local.status_sidecar_ready:
            self.rejections.add("status_sidecar")
        elif not size_matches:
            self.rejections.add("size_mismatch")
        elif mtime in ("missing", "raw_mismatch"):
            self.rejections.add(f"mtime_{mtime}")

    def remote_subtree(self, remote: SystemFile, reason: Literal["remote_only", "type_mismatch", "not_ready"]) -> None:
        if not _has_leaf(remote):
            return
        self.leaves.add("remote_leaf")
        self.leaves.add("type_mismatch_leaf" if reason == "type_mismatch" else "remote_only_leaf")
        if reason != "not_ready":
            self.leaves.add("rejected_leaf")
        self.mtimes.add("missing")
        self.readiness.add("remote" if reason == "remote_only" else "unknown")
        self.rejections.add(reason)

    def local_only_subtree(self, local: SystemFile, ancestor_staging: bool) -> None:
        staging = ancestor_staging or local.is_staging
        if local.is_dir:
            for child in local.iter_children():
                self.local_only_subtree(child, staging)
            return
        self.leaves.update(("local_leaf", "local_only_leaf"))
        if staging:
            self.leaves.add("staging_sibling_leaf")
        self.rejections.add("local_only")

    def ambiguous_path(self) -> None:
        self.leaves.add("rejected_leaf")
        self.readiness.add("unknown")
        self.rejections.add("not_ready")

    def details(self, *, has_paths: bool) -> dict[str, object]:
        return {
            "leaf_observations_present": _presence(_LeafObservation, self.leaves),
            "mtime_categories_present": _presence(_MtimeObservation, self.mtimes),
            "readiness_reasons": _presence(_ReadinessObservation, self.readiness),
            "decisions": {
                "excluded": "excluded_leaf" in self.leaves,
                "rejected": "rejected_leaf" in self.leaves or "not_ready" in self.rejections,
            },
            "rejection_reasons": _presence(_RejectionObservation, self.rejections),
            "exclusions_present": has_paths,
        }


def addressable_component(name: str) -> bool:
    return (
        name not in ("", ".", "..")
        and "/" not in name and "\\" not in name and "\x00" not in name
        and (name.isascii() or not any("\ud800" <= char <= "\udfff" for char in name))
    )


def exact_scan_name(node: SystemFile) -> bool:
    """Whether the scanner can attest to an addressable component spelling."""
    name_lossy = node.name_lossy
    return addressable_component(node.name) and name_lossy is not True and (
        "\ufffd" not in node.name or name_lossy is False
    )


def lookup_scan_child(node: SystemFile, name: str) -> tuple[SystemFile | None, bool]:
    """Distinguish a missing child from an ambiguous name at one directory."""
    if not node.is_dir:
        return None, False
    matches = (child for child in node.iter_children() if child.name == name)
    child = next(matches, None)
    if child is None:
        return None, False
    if not exact_scan_name(child) or next(matches, None) is not None:
        return None, True
    return child, False


def resolve_scan_path(
        root: SystemFile | None, parts: tuple[str, ...],
) -> tuple[SystemFile | None, bool]:
    """Resolve one exact path. The second value distinguishes proven absence from uncertainty."""
    if root is None or not exact_scan_name(root) or not all(addressable_component(part) for part in parts):
        return None, False
    node = root
    for part in parts:
        if not node.is_dir:
            return None, False
        child, ambiguous = lookup_scan_child(node, part)
        if child is None:
            return None, not ambiguous
        node = child
    return node, True


def children_by_identity(node: SystemFile) -> dict[str, SystemFile | None]:
    children: dict[str, SystemFile | None] = {}
    for child in node.iter_children():
        # A scanner can normalize distinct filesystem names to one decoded
        # name. Neither ordering nor a matching witness resolves ambiguity.
        children[child.name] = None if child.name in children else child
    return children


def portable_final_inventory(
        remote_root: SystemFile | None, local_root: SystemFile | None, *,
        include_paths: bool = False, observations: QueueExclusionObservations | None = None,
        ancestor_has_collision: bool = False,
        accepted_leaf: Callable[[str, SystemFile], None] | None = None,
) -> FinalLeafInventory:
    paths: set[str] | None = set() if include_paths else None
    needs_relative_path = include_paths or accepted_leaf is not None

    def visit(remote: SystemFile, local: SystemFile, relative: str, collision: bool) -> int:
        if not exact_scan_name(remote) or not exact_scan_name(local):
            if observations is not None:
                observations.ambiguous_path()
            return 0
        if remote.is_dir != local.is_dir:
            if observations is not None:
                observations.remote_subtree(remote, "type_mismatch")
            return 0
        collision = collision or local.has_staging_collision
        if not remote.is_dir:
            mtime = final_mtime_category(remote.mtime_ns, local.mtime_ns)
            accepted = not collision and _matches_final_leaf(remote, local, mtime)
            if observations is not None:
                observations.matched_leaf(remote, local, mtime=mtime, collision=collision, accepted=accepted)
            if not accepted:
                return 0
            if paths is not None:
                paths.add(relative)
            if accepted_leaf is not None:
                accepted_leaf(relative, local)
            return remote.size
        if collision and observations is None:
            return 0

        remote_children = children_by_identity(remote)
        local_children = children_by_identity(local)
        byte_count = 0
        for name, local_child in local_children.items():
            if name not in remote_children:
                if observations is not None and local_child is not None:
                    # The prior local-only observer carries ancestor collision
                    # as well as a node's own Stage marker into this census.
                    observations.local_only_subtree(local_child, collision)
                continue
            remote_child = remote_children[name]
            if remote_child is None or local_child is None:
                if observations is not None:
                    observations.ambiguous_path()
                continue
            child_path = (f"{relative}/{name}" if relative else name) if needs_relative_path else ""
            byte_count += visit(remote_child, local_child, child_path, collision)
        if observations is not None:
            for name in remote_children.keys() - local_children.keys():
                if (remote_child := remote_children[name]) is not None:
                    observations.remote_subtree(remote_child, "remote_only")
        return byte_count

    byte_count = visit(remote_root, local_root, "", ancestor_has_collision) \
        if remote_root is not None and local_root is not None else 0
    return FinalLeafInventory(tuple(sorted(paths)) if paths else (), byte_count)
