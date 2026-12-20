"""Retire only the exact private entry created for a portable publication."""

from __future__ import annotations

from contextlib import ExitStack, contextmanager, suppress
from dataclasses import dataclass
import errno
import os
import secrets
import shutil
import stat
import tempfile
from typing import Callable, Generator, Iterator

from .placement_manifest import TreeManifest, publication_tree_identity
from .placement_namespace import is_no_replace_capability_error, rename_no_replace


@dataclass(frozen=True, slots=True)
class ScratchEntry:
    path: str
    parent: os.stat_result
    named_parent: os.stat_result
    identity: os.stat_result

    @classmethod
    def bind(cls, path: str, identity: os.stat_result | None = None, *, anchors: ExitStack | None = None) -> ScratchEntry:
        parent = os.path.dirname(path) or "."
        entry = cls(path, os.stat(parent), os.lstat(parent), identity or os.lstat(path))
        if anchors is not None and hasattr(os, "O_PATH"):
            # Pin the inode, including a symlink itself, through the copy lane
            # and terminal cleanup. An unlinked inode cannot be reused meanwhile.
            fd = os.open(path, os.O_PATH | os.O_NOFOLLOW)
            anchors.callback(os.close, fd)
            entry._require(os.fstat(fd), entry.identity)
        return entry

    def require_current(self) -> None:
        parent = os.path.dirname(self.path) or "."
        self._require(os.lstat(parent), self.named_parent)
        self._require(os.stat(parent), self.parent)
        self._require(os.lstat(self.path), self.identity)

    def _require(self, observed: os.stat_result, expected: os.stat_result) -> None:
        if not os.path.samestat(observed, expected) or stat.S_IFMT(observed.st_mode) != stat.S_IFMT(expected.st_mode):
            raise OSError(errno.EAGAIN, "temporary entry changed before cleanup", self.path)

    @contextmanager
    def _anchor(self) -> Generator[str, None, None]:
        parent = os.path.dirname(self.path) or "."
        self._require(os.lstat(parent), self.named_parent)
        if os.name == "posix" and os.path.isdir("/proc/self/fd"):
            # Anchored child paths may already use a /proc/self/fd parent.
            nofollow = 0 if stat.S_ISLNK(self.named_parent.st_mode) else os.O_NOFOLLOW
            fd = os.open(parent, os.O_RDONLY | os.O_DIRECTORY | nofollow)
            try:
                self._require(os.fstat(fd), self.parent)
                yield f"/proc/self/fd/{fd}"
            finally:
                os.close(fd)
        else:
            self._require(os.stat(parent), self.parent)
            yield parent

    @contextmanager
    def _claim(self, parent: str) -> Generator[str, None, None]:
        path = os.path.join(parent, os.path.basename(self.path))
        self._require(os.lstat(path), self.identity)
        claim = os.path.join(parent, ".seedsync-publish-" + secrets.token_hex(24))
        reserved = None
        try:
            try:
                rename_no_replace(path, claim)
            except OSError as error:
                if not is_no_replace_capability_error(error) or os.path.lexists(claim):
                    raise
                # Some filesystems lack rename flags. Reserve a private empty
                # directory so ordinary rename never targets a public name.
                reserved = ScratchEntry.bind(tempfile.mkdtemp(prefix=".seedsync-publish-", dir=parent))
                claim = os.path.join(reserved.path, "payload")
                self._require(os.lstat(path), self.identity)
                reserved.require_current()
                os.rename(path, claim)
            try:
                self._require(os.lstat(claim), self.identity)
                yield claim
            except BaseException:
                with suppress(OSError):
                    rename_no_replace(claim, path)
                raise
        finally:
            if reserved is not None:
                with suppress(OSError):
                    reserved.require_current()
                    os.rmdir(reserved.path)

    def discard(self, *, tree: bytes | None = None, check_mounts: Callable[[str], object] | None = None) -> None:
        """Claim before unlink. An uncertain claim is restored or retained, never followed."""
        with self._anchor() as parent, self._claim(parent) as claim:
            directory = stat.S_ISDIR(self.identity.st_mode)
            if tree is not None:
                if directory:
                    assert check_mounts is not None
                    check_mounts(os.path.realpath(claim))
                if publication_tree_identity(claim)[1] != tree:
                    raise OSError(errno.EAGAIN, "private copy changed before cleanup", self.path)
            if not directory:
                os.unlink(claim)
            elif tree is None:
                # An outer scratch directory never owns unexpected contents.
                os.rmdir(claim)
            else:
                shutil.rmtree(claim)


@dataclass(frozen=True, slots=True)
class ScratchCopy:
    payload: ScratchEntry
    root: ScratchEntry | None
    manifest: TreeManifest
    tree: bytes

    @classmethod
    def capture(cls, payload: ScratchEntry, root: ScratchEntry | None = None) -> ScratchCopy:
        if root is not None:
            root.require_current()
        payload.require_current()
        return cls(payload, root, *publication_tree_identity(payload.path))

    def require_current(self) -> None:
        if self.root is not None:
            self.root.require_current()
        self.payload.require_current()
        if publication_tree_identity(self.payload.path)[1] != self.tree:
            raise OSError(errno.EAGAIN, "temporary tree changed before publication", self.payload.path)

    def __iter__(self) -> Iterator[str | None]:
        yield self.payload.path
        yield self.root.path if self.root else None
