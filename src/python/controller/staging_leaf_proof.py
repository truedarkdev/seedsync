from collections.abc import Iterator, Sequence
from datetime import datetime
from typing import Literal, Optional

from system import SystemFile

from .effective_local_source import has_staging_descendant
from .final_leaf_inventory import (
    addressable_component, children_by_identity, exact_scan_name, lookup_scan_child,
    matches_portable_final_identity, resolve_scan_path,
)
from .queue_staging import QueueStagingLeaf


_SECOND_NS = 1_000_000_000
StagingReason = Literal["missing", "type", "collision", "not_staging", "sidecar", "size", "mtime", "match"]


def portable_mtime_second(node: SystemFile) -> int | None:
    raw = node.mtime_ns
    return raw // _SECOND_NS if type(raw) is int else None


def _same_portable_mtime(remote: SystemFile, other: SystemFile) -> bool:
    remote_second = portable_mtime_second(remote)
    return remote_second is not None and remote_second == portable_mtime_second(other)


def matches_staging_leaf_metadata(remote: SystemFile, other: SystemFile) -> bool:
    """Compare scan metadata at LFTP precision, including for manual collision checks."""
    return not remote.is_dir and not other.is_dir and remote.size == other.size and _same_portable_mtime(remote, other)


def _staging_reason(remote: SystemFile, local: SystemFile, ancestor_collision: bool = False) -> StagingReason:
    if local.is_dir:
        return "type"
    if ancestor_collision or local.has_staging_collision:
        return "collision"
    if not local.is_staging:
        return "not_staging"
    if local.status_sidecar_ready:
        return "sidecar"
    if local.size != remote.size:
        return "size"
    return "match" if _same_portable_mtime(remote, local) else "mtime"


def _same_exact_name(remote: SystemFile, local: SystemFile) -> bool:
    return remote.name == local.name and exact_scan_name(remote) and exact_scan_name(local)


def remote_resume_identity(root: SystemFile | None, parts: tuple[str, ...]) -> tuple[int, int] | None:
    node, _ = resolve_scan_path(root, parts)
    if node is None or node.is_dir:
        return None
    mtime = portable_mtime_second(node)
    return (node.size, mtime) if mtime is not None else None


def staging_leaf_reason(
        remote: SystemFile | None, local: SystemFile | None, relative_path: str,
) -> StagingReason | None:
    """Classify one exact Remote leaf without surveying other branches."""
    if remote is None or not remote.is_dir or not exact_scan_name(remote) or not relative_path:
        return None
    if local is not None and not _same_exact_name(remote, local):
        return None
    ancestor_collision = False
    type_mismatch = False
    for part in relative_path.split("/"):
        remote, _ = lookup_scan_child(remote, part)
        if remote is None:
            return None
        if local is not None:
            type_mismatch |= not local.is_dir
            ancestor_collision |= local.has_staging_collision
            local, ambiguous = lookup_scan_child(local, part)
            if ambiguous:
                return "collision"
    if remote.is_dir:
        return None
    if type_mismatch:
        return "type"
    return "missing" if local is None else _staging_reason(remote, local, ancestor_collision)


def _has_staging_payload(node: SystemFile) -> bool:
    if node.has_staging_collision or node.status_sidecar_ready:
        return True
    if not node.is_dir:
        return node.is_staging
    return any(_has_staging_payload(child) for child in node.iter_children())


def _matching_staging_leaves(
        remote: SystemFile, local: SystemFile, relative: str = "",
) -> Iterator[tuple[str, SystemFile, SystemFile] | None]:
    """Yield candidate leaves and signal an unresolvable overlapping Stage path."""
    if not _same_exact_name(remote, local):
        yield None
        return
    if remote.is_dir != local.is_dir or local.has_staging_collision:
        return
    if not remote.is_dir:
        if relative and _staging_reason(remote, local) == "match":
            yield relative, remote, local
        return
    remote_children = children_by_identity(remote)
    local_children = children_by_identity(local)
    for name in remote_children:
        if name not in local_children:
            continue
        remote_child, local_child = remote_children[name], local_children[name]
        if remote_child is None or local_child is None:
            yield None
        else:
            path = f"{relative}/{name}" if relative else name
            yield from _matching_staging_leaves(remote_child, local_child, path)


def finalizable_staging_paths(remote: SystemFile, local: SystemFile) -> Iterator[str]:
    for match in _matching_staging_leaves(remote, local):
        if match is not None:
            yield match[0]


def queue_staging_leaves(remote: SystemFile, local: SystemFile) -> tuple[QueueStagingLeaf, ...] | None:
    matches = []
    for match in _matching_staging_leaves(remote, local):
        if match is None:
            return None
        relative, remote_leaf, local_leaf = match
        remote_ns, local_ns, created = remote_leaf.mtime_ns, local_leaf.mtime_ns, local_leaf.timestamp_created
        if type(remote_ns) is int and type(local_ns) is int and isinstance(created, datetime) and (
            remote_ns == local_ns or local_ns % _SECOND_NS == 0
        ):
            matches.append(QueueStagingLeaf(relative, remote_leaf.size, remote_ns, local_ns, created))
    return tuple(matches)


def has_staging_ambiguity_descendant(
        system_file: SystemFile, *, candidate_final_provenance: bool = False, inherited_final: bool = False,
) -> bool:
    """Find staged or colliding content, including ready sidecars."""
    final = system_file.has_staging_origin is False or (
        system_file.has_staging_origin is None and inherited_final
    )
    if system_file.is_staging or system_file.has_staging_collision or system_file.status_sidecar_ready:
        return True
    if candidate_final_provenance:
        if not system_file.is_dir and not final:
            return True
    elif system_file.has_staging_origin is True:
        return True
    return any(
        has_staging_ambiguity_descendant(
            child, candidate_final_provenance=candidate_final_provenance, inherited_final=final,
        )
        for child in system_file.iter_children()
    )


def verified_final_folder(remote: SystemFile | None, local: SystemFile | None) -> bool:
    """Require every remote leaf in Final and no competing staging artifacts."""
    return (remote is not None and remote.is_dir and local is not None
            and not has_staging_ambiguity_descendant(local, candidate_final_provenance=True)
            and verified_complete_transfer_tree(remote, local, require_staging=False) is not None)


def verified_complete_transfer_tree(
        remote: SystemFile | None, local: SystemFile | None, *, require_staging: bool = True,
        allow_final_scaffolding: bool = False, collect_staging_paths: bool = False, require_final_leaf: bool = False,
) -> tuple[str, ...] | None:
    """Prove full identity and optionally return the Stage paths in that same walk."""
    eligible_paths = []
    saw_staging = False
    saw_final = False

    def visit(source: SystemFile, candidate: SystemFile, relative: str) -> bool:
        nonlocal saw_staging, saw_final
        if (source.is_dir != candidate.is_dir or candidate.has_staging_collision
                or source.scan_incomplete or candidate.scan_incomplete
                or not _same_exact_name(source, candidate)):
            return False
        if not source.is_dir:
            if not candidate.is_staging:
                saw_final = True
                return not candidate.status_sidecar_ready and matches_portable_final_identity(source, candidate)
            if not require_staging or _staging_reason(source, candidate) != "match":
                return False
            saw_staging = True
            if collect_staging_paths:
                eligible_paths.append(relative)
            return True

        remote_children = children_by_identity(source)
        local_children = children_by_identity(candidate)
        for name, child in local_children.items():
            if child is None:
                return False
            if name in remote_children:
                continue
            if not exact_scan_name(child):
                return False
            if allow_final_scaffolding and not _has_staging_payload(child):
                continue
            if child.has_staging_origin is not False or has_staging_ambiguity_descendant(child):
                return False
        for name, remote_child in remote_children.items():
            local_child = local_children.get(name)
            if remote_child is None or local_child is None:
                return False
            child_path = (f"{relative}/{name}" if relative else name) if collect_staging_paths else ""
            if not visit(remote_child, local_child, child_path):
                return False
        return True

    if (remote is None or local is None or not visit(remote, local, "") or saw_staging != require_staging
            or (require_final_leaf and not saw_final)):
        return None
    return tuple(eligible_paths)


def verified_child_handoff(
        remote: SystemFile, local: SystemFile, active: SystemFile, child: str | None,
) -> SystemFile | None:
    """Account for every staged leaf. Only a named move may explain a missing one."""
    if not active.is_dir:
        return None
    moving = None
    if child is not None:
        if not child.startswith(remote.name + "/"):
            return None
        moving = child[len(remote.name) + 1:]
        if staging_leaf_reason(remote, local, moving) != "match":
            return None

    def join(existing: SystemFile, stage: SystemFile | None, path: str) -> SystemFile | None:
        if existing.scan_incomplete or existing.has_staging_collision or not exact_scan_name(existing):
            return None
        if stage is not None and (not _same_exact_name(existing, stage) or existing.is_dir != stage.is_dir
                or stage.scan_incomplete or not stage.is_staging or stage.has_staging_collision or stage.status_sidecar_ready):
            return None
        if not existing.is_dir:
            if not existing.is_staging or path == moving:
                return existing if stage is None else None
            if moving is None:
                if existing.status_sidecar_ready or stage is None or not matches_staging_leaf_metadata(existing, stage):
                    return None
                return existing
            # A sibling may have finished since Local captured its checkpoint.
            # Active must supply the entire named leaf and match Remote below.
            if stage is None or existing.size > stage.size:
                return None
            return stage
        observed = children_by_identity(stage) if stage is not None else {}
        children = []
        changed = False
        for leaf in existing.iter_children():
            name = leaf.name
            if name in observed and observed[name] is None:
                return None
            chosen = join(leaf, observed.pop(name, None), f"{path}/{name}" if path else name)
            if chosen is None:
                return None
            children.append(chosen)
            changed |= chosen is not leaf
        if observed:
            return None
        return existing.copy(children) if changed else existing

    selected = join(local, active, "")
    complete = verified_complete_transfer_tree(remote, selected, require_final_leaf=moving is None)
    return selected if complete is not None else None


def verified_staging_collision_identity(
        remote_root: SystemFile | None, effective_root: SystemFile | None, active_root: SystemFile | None,
        *, claimed_paths: tuple[str, ...] | None = None, retired_original: bool = False,
) -> bool:
    """Verify native staging collision metadata against the exact remote leaves."""
    if remote_root is None or claimed_paths == () or (retired_original and not claimed_paths):
        return False
    claimed_original, claim_artifacts = (None, frozenset()) if claimed_paths is None else (
        claimed_paths[0], frozenset(claimed_paths[1:]),
    )
    verified_claimed_original = False

    def visit(
            remote_file: SystemFile,
            effective_file: Optional[SystemFile],
            active_file: Optional[SystemFile],
            ancestor_has_collision: bool = False,
            relative: str = "",
    ) -> bool:
        nonlocal verified_claimed_original
        if not exact_scan_name(remote_file) or (effective_file is not None and not exact_scan_name(effective_file)) or \
                (active_file is not None and not exact_scan_name(active_file)):
            return False
        is_claimed_original = not remote_file.is_dir and relative == claimed_original
        if retired_original and is_claimed_original:
            # The surviving Final inode is checked again by the move
            # boundary, independent of any previous Stage projection.
            verified_claimed_original = True
            return True
        if effective_file is None or remote_file.is_dir != effective_file.is_dir:
            return False
        has_collision = ancestor_has_collision or effective_file.has_staging_collision
        if remote_file.is_dir:
            if active_file is not None and not active_file.is_dir:
                return False
            remote_children = children_by_identity(remote_file)
            effective_children = children_by_identity(effective_file)
            active_children = children_by_identity(active_file) if active_file is not None else {}
            if any(None in group.values() for group in (remote_children, effective_children, active_children)):
                return False
            prefix = relative + "/" if relative else ""
            if claimed_original is not None:
                for name, child in effective_children.items():
                    assert child is not None
                    if not exact_scan_name(child):
                        return False
                    if name in remote_children or (not child.is_dir and prefix + name in claim_artifacts):
                        continue
                    if child.is_staging or has_staging_descendant(child):
                        return False
            for name, child in remote_children.items():
                assert child is not None
                if not visit(
                    child, effective_children.get(name), active_children.get(name), has_collision,
                    prefix + name if claimed_original is not None else "",
                ):
                    return False
            return True
        if not has_collision and not is_claimed_original:
            return claimed_original is None or effective_file.size >= remote_file.size
        if not matches_staging_leaf_metadata(remote_file, effective_file):
            return False
        verified = active_file is None or matches_staging_leaf_metadata(
            remote_file, active_file
        )
        if is_claimed_original:
            verified_claimed_original = verified
        return verified

    return visit(remote_root, effective_root, active_root) and (
        claimed_original is None or verified_claimed_original
    )


def staging_collision_paths(effective_root: SystemFile | None) -> tuple[str, ...]:
    """Return root-relative leaves covered by collision metadata."""
    if effective_root is None:
        return ()
    paths: list[str] = []

    def visit(system_file: SystemFile, relative: str, ancestor_has_collision: bool = False) -> None:
        has_collision = ancestor_has_collision or system_file.has_staging_collision
        if system_file.is_dir:
            for child in system_file.iter_children():
                child_relative = child.name if not relative else relative + "/" + child.name
                visit(child, child_relative, has_collision)
        elif has_collision:
            paths.append(relative)

    visit(effective_root, "")
    return tuple(sorted(set(paths)))


def staging_collision_child(root: SystemFile | None, children: Sequence[str]) -> bool | None:
    if (root is not None and not exact_scan_name(root)) or not all(addressable_component(part) for part in children):
        return None
    current = root
    inherited = False
    for part in children:
        if current is None or not current.is_dir:
            return False
        inherited = inherited or current.has_staging_collision
        current, ambiguous = lookup_scan_child(current, part)
        if ambiguous:
            return None
    return current is not None and not current.is_dir and (inherited or current.has_staging_collision)
