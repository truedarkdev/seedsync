"""Short-lived evidence for retrying a scan, never for placement or deletion."""

from collections.abc import Callable, Iterator
from contextlib import contextmanager, suppress
import os
import stat
from threading import Lock, local

from common import Constants

from .placement_namespace import PRIVATE_COLLISION_ARTIFACT


_lock = Lock()
_LIMIT = 32
_waiting: set["ClaimWatch"] = set()
_publication = local()


@contextmanager
def publishing(source: str, notify: Callable[[], None]) -> Iterator[None]:
    """Bind the physical source to the current synchronous publication only."""
    previous = getattr(_publication, "binding", None)
    _publication.binding = source, notify
    try:
        yield
    finally:
        _publication.binding = previous


def source_retired(source: str) -> None:
    """A successful rename invalidates a listing even before journal settlement."""
    current = getattr(_publication, "binding", None)
    if current is not None and current[0] == source:
        with suppress(Exception):
            current[1]()


def _absent(path: str) -> bool:
    try:
        os.lstat(path)
    except FileNotFoundError:
        return True
    return False


class ClaimWatch:
    """Only a successful unlink after this reader saw the same regular claim can match."""

    def __init__(self) -> None:
        self._keys: set[tuple[str, int, int, int]] = set()
        self._removed: set[str] = set()
        self._parent: os.stat_result | None = None
        self.matched: str | None = None

    def observe(self, stage: str, names: set[str], final: set[str]) -> None:
        attempts = 0
        for name in names:
            if name in final or not name.startswith(".seedsync-retire-") or name.endswith(".json") or \
                    not PRIVATE_COLLISION_ARTIFACT.fullmatch(name):
                continue
            attempts += 1
            if attempts > _LIMIT:
                return
            path = os.path.abspath(os.path.join(stage, name))
            try:
                if self._parent is None:
                    self._parent = os.lstat(stage)
                info = os.lstat(path)
                if not _absent(path + Constants.LFTP_TEMP_FILE_SUFFIX):
                    continue
            except OSError:
                continue
            if not stat.S_ISREG(info.st_mode) or not info.st_ino:
                continue
            key = path, info.st_dev, info.st_ino, info.st_mode
            with _lock:
                if len(_waiting) >= _LIMIT:
                    return
                self._keys.add(key)
                _waiting.add(self)

    def close(self) -> None:
        with _lock:
            _waiting.discard(self)
            self._keys.clear()
            self._removed.clear()

    def missing(self, stage: str, name: str) -> None:
        with _lock:
            if name not in self._removed:
                return
        path = os.path.join(stage, name)
        try:
            if (self._parent is not None and stat.S_ISDIR(self._parent.st_mode) and self._parent.st_ino
                    and os.path.samestat(self._parent, os.lstat(stage))
                    and _absent(path) and _absent(path + Constants.LFTP_TEMP_FILE_SUFFIX)):
                self.matched = name
        except OSError:
            return


def unlinked(path: str, device: int, inode: int, mode: int) -> None:
    """Called after the existing owner check and successful regular-file unlink."""
    # Cleanup must not wait on a scanner. A missed notification just leaves
    # the usual failed-scan handling in place.
    key = os.path.abspath(path), device, inode, mode
    if not _lock.acquire(blocking=False):
        return
    try:
        for reader in _waiting:
            if key in reader._keys:
                reader._removed.add(os.path.basename(path))
    finally:
        _lock.release()
