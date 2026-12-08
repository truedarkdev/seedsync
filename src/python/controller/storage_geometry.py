"""Resolve Linux storage paths in the mount namespace's backing coordinates."""

import os
import posixpath
import stat


MountRoots = list[tuple[str, str, str]]


def path_contains(parent: str, child: str) -> bool:
    return os.path.commonpath((parent, child)) == parent


def configured_transfer_paths(
        relative: str, remote: str | None, staging: str | None, final: str | None,
) -> tuple[str, str, str] | None:
    roots = (remote, staging, final)
    if any(not isinstance(root, str) or not posixpath.isabs(root) for root in roots):
        return None
    remote_path, staging_path, final_path = (
        '/' + posixpath.normpath(posixpath.join(root, relative)).lstrip('/') for root in roots
    )
    return remote_path, staging_path, final_path


def configured_transfers_overlap(left: tuple[str, str, str], right: tuple[str, str, str]) -> bool:
    """Keep remote and local namespaces distinct, including Stage-to-Final overlap."""
    def overlaps(first: str, second: str) -> bool:
        return posixpath.commonpath((first, second)) in (first, second)

    return overlaps(left[0], right[0]) or any(
        overlaps(first, second) for first in left[1:] for second in right[1:]
    )


def backing_directory(path: str, mounts: MountRoots) -> tuple[str, str, str]:
    """Resolve a directory only when its longest mount has a unique backing root."""
    canonical = os.path.realpath(path, strict=True)
    identity = os.stat(canonical)
    if not stat.S_ISDIR(identity.st_mode):
        raise ValueError("storage root is not a directory")
    device = f"{os.major(identity.st_dev)}:{os.minor(identity.st_dev)}"
    covering = [(root, point) for dev, root, point in mounts if dev == device and path_contains(point, canonical)]
    depth = max(len(point) for _, point in covering)
    (root, point), = {(root, point) for root, point in covering if len(point) == depth}
    if any(point != candidate and canonical != candidate and path_contains(canonical, candidate)
           for _, _, candidate in mounts):
        raise ValueError("nested mount under a storage root")
    backing = posixpath.normpath(posixpath.join(root, os.path.relpath(canonical, point)))
    return canonical, device, backing


def retry_root_logical_scopes(name: str, staging_root: str, final_root: str) -> tuple[str, ...]:
    """Include configured aliases before any proof has left the work lock."""
    scopes = [name]
    for outer, inner in ((staging_root, final_root), (final_root, staging_root)):
        try:
            relative = os.path.relpath(os.path.abspath(inner), os.path.abspath(outer))
        except ValueError:
            continue
        if relative not in (os.curdir, os.pardir) and not relative.startswith(os.pardir + os.sep):
            scopes.append(os.path.join(relative, name).replace(os.sep, '/'))
    return tuple(scopes)


def retry_root_layout_is_disjoint(
        name: str, staging_root: str, final_root: str, peer_roots: tuple[str | None, ...], mounts: MountRoots,
) -> bool:
    """Prove a folder has one unambiguous Stage and Final namespace.

    Different devices can be alternate views of the same files on union or
    network storage. A same-pair Stage nested naturally inside Final is safe
    when the logical and backing coordinates agree and their target paths
    remain disjoint. Peer pairs own their complete configured roots.
    """
    try:
        if name in ('', '.', '..') or '/' in name or '\\' in name or \
                not os.path.isabs(staging_root) or not os.path.isabs(final_root):
            return False
        _, staging_dev, staging = backing_directory(staging_root, mounts)
        _, final_dev, final = backing_directory(final_root, mounts)
        if staging_dev != final_dev:
            return False
        for outer_path, outer, inner_path, inner in (
                (staging_root, staging, final_root, final), (final_root, final, staging_root, staging)):
            if path_contains(outer.casefold(), inner.casefold()):
                relative = os.path.relpath(os.path.abspath(inner_path), os.path.abspath(outer_path))
                if relative == os.pardir or relative.startswith(os.pardir + os.sep) or \
                        posixpath.normpath(posixpath.join(outer, relative)).casefold() != inner.casefold():
                    return False
        stage_target = posixpath.join(staging, name).casefold()
        final_target = posixpath.join(final, name).casefold()
        if path_contains(stage_target, final_target) or path_contains(final_target, stage_target):
            return False
        for root in peer_roots:
            if not root or not os.path.isabs(root):
                return False
            _, device, backing = backing_directory(root, mounts)
            backing = backing.casefold()
            if device != staging_dev or any(
                    path_contains(target, backing) or path_contains(backing, target)
                    for target in (stage_target, final_target)):
                return False
    except (OSError, ValueError, TypeError):
        return False
    return True
