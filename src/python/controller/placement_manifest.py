"""Metadata witnesses for native placement."""

from collections.abc import Callable
import errno
import hashlib
import os
import stat


TreeManifest = tuple[tuple[object, ...], ...]


def manifest_entry(relative: str, info: os.stat_result, target: str | None) -> tuple[object, ...]:
    """Encode the logical metadata of one observed publication entry."""
    directory = stat.S_ISDIR(info.st_mode)
    link = stat.S_ISLNK(info.st_mode)
    # Windows keeps restrictive creation modes and cannot restore timestamps
    # through the supported descriptor operations.
    mode = -1 if os.name == "nt" else stat.S_IMODE(info.st_mode)
    size = -1 if directory else info.st_size
    mtime = -1 if link or os.name == "nt" else info.st_mtime_ns
    return relative, stat.S_IFMT(info.st_mode), mode, size, mtime, target


def publication_tree_manifest(path: str) -> TreeManifest:
    """Describe a published tree without following links or using inode ids."""
    return _publication_tree(path)


TreeEntry = Callable[[str, os.stat_result, str | None], None]


def publication_tree_identity(path: str, record_entry: TreeEntry | None = None) -> tuple[TreeManifest, bytes]:
    """Bind the manifest to the same walked nodes through an atomic root rename."""
    digest = hashlib.sha256()
    manifest = _publication_tree(path, digest.update, record_entry)
    return manifest, digest.digest()


def _publication_tree(path: str, record_identity: Callable[[bytes], None] | None = None,
                      record_entry: TreeEntry | None = None) -> TreeManifest:
    entries = []

    def visit(candidate: str, relative: str) -> None:
        info = os.lstat(candidate)
        directory = stat.S_ISDIR(info.st_mode)
        link = stat.S_ISLNK(info.st_mode)
        target = os.readlink(candidate) if link else None
        entries.append(manifest_entry(relative, info, target))
        if record_identity is not None:
            record_identity(repr((relative, info.st_dev, info.st_ino, info.st_mode, info.st_size, info.st_mtime_ns,
                                  info.st_ctime_ns if relative != "." else None)).encode("utf-8", "surrogateescape"))
        if record_entry is not None:
            record_entry(relative, info, target)
        if directory:
            with os.scandir(candidate) as children:
                for child in sorted(children, key=lambda item: item.name):
                    visit(child.path, os.path.join(relative, child.name))

    visit(path, ".")
    return tuple(entries)


def retirement_entry(relative: str, info: os.stat_result, target: str | None, *,
                     ignore_root_ctime: bool = False) -> bytes:
    """Encode a node exactly as the existing durable retirement snapshots do."""
    identity = (info.st_mode, info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns,
                None if ignore_root_ctime and relative == "." else info.st_ctime_ns)
    return os.fsencode(relative) + repr(identity).encode("ascii") + (os.fsencode(target) if target is not None else b"")


def verify_published_tree(path: str, expected: os.stat_result, manifest: TreeManifest, identity: bytes) -> bytes:
    """Match the prepared tree and capture its journal witness in one walk."""
    if not os.path.samestat(os.lstat(path), expected):
        raise OSError(errno.EAGAIN, "final target changed during native publication", path)
    digest = hashlib.sha256()

    def record_entry(relative: str, info: os.stat_result, target: str | None) -> None:
        digest.update(retirement_entry(relative, info, target))

    if publication_tree_identity(path, record_entry) != (manifest, identity):
        raise OSError(errno.EAGAIN, "final target changed during native publication", path)
    return digest.digest()
