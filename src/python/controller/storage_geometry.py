"""Resolve Linux storage paths in the mount namespace's backing coordinates."""

import ntpath
import os
import posixpath
import re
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


def move_path_parts(name: str) -> tuple[str, ...] | None:
    if not isinstance(name, str) or os.path.isabs(name) or ntpath.isabs(name):
        return None
    parts = tuple(name.replace("\\", "/").split("/"))
    if any(part in ("", ".", "..") for part in parts):
        return None
    return parts


def safe_local_candidate(root: str, name: str) -> str | None:
    parts = move_path_parts(name)
    return _safe_local_candidate(root, parts) if parts is not None else None


def _safe_local_candidate(root: str, parts: tuple[str, ...]) -> str | None:
    try:
        canonical_root = os.path.realpath(root)
        candidate = os.path.normpath(os.path.join(root, *parts))
        resolved_candidate = os.path.realpath(candidate)
        if os.path.normcase(os.path.commonpath([canonical_root, resolved_candidate])) != os.path.normcase(canonical_root):
            return None
        current = os.path.normpath(root)
        for part in parts:
            current = os.path.join(current, part)
            try:
                if stat.S_ISLNK(os.lstat(current).st_mode):
                    return None
            except FileNotFoundError:
                continue
        return candidate
    except (OSError, ValueError):
        return None


def placement_path_parts(name: str) -> tuple[str, ...] | None:
    parts = move_path_parts(name)
    # On POSIX a backslash can name a different physical file, not a component separator.
    if parts is None or "\x00" in name or (os.sep == "/" and "\\" in name):
        return None
    return parts


def resolve_placement_paths(
        staging: str, final: str, name: str, *, legacy_lookup: bool = False,
) -> tuple[str, str, str, str] | None:
    parts = move_path_parts(name) if legacy_lookup else placement_path_parts(name)
    if parts is None:
        return None
    source, destination = _safe_local_candidate(staging, parts), _safe_local_candidate(final, parts)
    return (staging, final, source, destination) if source is not None and destination is not None else None


def mkdir_if_missing(path: str, *, dir_fd: int | None = None) -> None:
    """A competing creation is allowed. The caller must still check the new entry."""
    try:
        os.mkdir(path, dir_fd=dir_fd)
    except FileExistsError:
        pass


def ensure_placement_parent(root: str, name: str) -> bool:
    parts = placement_path_parts(name)
    if parts is None:
        return False
    try:
        for part in parts[:-1]:
            root = os.path.join(root, part)
            try:
                entry = os.lstat(root)
            except FileNotFoundError:
                mkdir_if_missing(root)
                entry = os.lstat(root)
            if not stat.S_ISDIR(entry.st_mode):
                return False
        return True
    except OSError:
        return False


def linux_mountinfo_roots() -> list[tuple[str, str, str]]:
    """Read each mount's device, filesystem-relative root and mount point."""
    escape_values = {"040": " ", "011": "\t", "012": "\n", "134": "\\"}

    def decode_mountinfo_path(value: str) -> str:
        return re.sub(r"\\(040|011|012|134)", lambda match: escape_values[match.group(1)], value)

    roots = []
    with open("/proc/self/mountinfo", encoding="utf-8") as mountinfo:
        for line in mountinfo:
            fields = line.rstrip("\n").split(" ")
            if len(fields) < 6:
                raise ValueError("malformed /proc/self/mountinfo entry")
            roots.append((fields[2], decode_mountinfo_path(fields[3]), decode_mountinfo_path(fields[4])))
    return roots

def path_is_within(path: str, root: str) -> bool:
    try:
        return os.path.normcase(os.path.commonpath([os.path.abspath(path), os.path.abspath(root)])) == \
            os.path.normcase(os.path.abspath(root))
    except ValueError:
        return False


def local_path_pairs_overlap(left: tuple[str, str], right: tuple[str, str]) -> bool:
    return any(path_is_within(first, second) or path_is_within(second, first)
               for first in left for second in right)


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
        *, compare_only: bool = False,
) -> bool:
    """Prove a folder has one unambiguous Stage and Final namespace.

    Different devices can be alternate views of the same files on union or
    network storage. A same-pair Stage nested naturally inside Final is safe
    when the logical and backing coordinates agree and their target paths
    remain disjoint. Byte comparison can span devices when the backing paths
    still prove separation. Peer pairs own their complete configured roots.
    """
    try:
        if name in ('', '.', '..') or '/' in name or '\\' in name or \
                not os.path.isabs(staging_root) or not os.path.isabs(final_root):
            return False
        _, staging_dev, staging = backing_directory(staging_root, mounts)
        _, final_dev, final = backing_directory(final_root, mounts)
        if staging_dev != final_dev and not compare_only:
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
            if (not compare_only and device != staging_dev) or any(
                    path_contains(target, backing) or path_contains(backing, target)
                    for target in (stage_target, final_target)):
                return False
    except (OSError, ValueError, TypeError):
        return False
    return True
