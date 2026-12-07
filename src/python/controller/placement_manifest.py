"""Metadata witnesses for native placement."""

import os
import stat


TreeManifest = tuple[tuple[object, ...], ...]


def publication_tree_manifest(path: str) -> TreeManifest:
    """Describe a published tree without following links or using inode ids."""
    entries = []

    def visit(candidate: str, relative: str) -> None:
        info = os.lstat(candidate)
        directory = stat.S_ISDIR(info.st_mode)
        link = stat.S_ISLNK(info.st_mode)
        # Windows keeps restrictive creation modes and cannot restore
        # timestamps through the supported descriptor operations.
        mode = -1 if os.name == "nt" else stat.S_IMODE(info.st_mode)
        size = -1 if directory else info.st_size
        mtime = -1 if link or os.name == "nt" else info.st_mtime_ns
        entries.append((relative, stat.S_IFMT(info.st_mode), mode, size, mtime,
                        os.readlink(candidate) if link else None))
        if directory:
            with os.scandir(candidate) as children:
                for child in sorted(children, key=lambda item: item.name):
                    visit(child.path, os.path.join(relative, child.name))

    visit(path, ".")
    return tuple(entries)
