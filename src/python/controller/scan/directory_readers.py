"""Bound independent Local reads and drain them with their scanner."""

from collections.abc import Callable
from threading import Event, Lock, Thread
from time import monotonic


class DirectoryReaders:
    """Reserve each folder once. Additional requests use the ordinary scan."""

    def __init__(self, closing: Event, limit: int = 4) -> None:
        self._closing, self._limit = closing, limit
        self._readers: dict[Thread, frozenset[tuple[str, str]]] = {}
        self._lock = Lock()

    def start(self, key: tuple[str, str], read: Callable[[], None]) -> bool:
        return self.start_batch(frozenset((key,)), read)

    def start_batch(self, keys: frozenset[tuple[str, str]], read: Callable[[], None]) -> bool:
        """One scan generation owns all requested roots or none of them."""
        with self._lock:
            if not keys or self._closing.is_set():
                return False
            self._readers = {t: roots for t, roots in self._readers.items() if t.is_alive()}
            if len(self._readers) >= self._limit or any(not roots.isdisjoint(keys) for roots in self._readers.values()):
                return False
            try:
                reader = Thread(target=read, name="SeedSyncLocalDirectory", daemon=True)
                reader.start()
            except (RuntimeError, OSError):
                return False
            self._readers[reader] = keys
            return True

    def visited(self, reader: Thread, pair: str, names: set[str]) -> None:
        """A delivered directory can be revisited while its reader scans other roots."""
        with self._lock:
            if reader in self._readers:
                self._readers[reader] = self._readers[reader].difference((pair, name) for name in names)

    def active(self) -> tuple[Thread, ...]:
        with self._lock:
            return tuple(t for t in self._readers if t.is_alive())

    def join(self, deadline: float | None) -> None:
        for reader in self.active():
            reader.join(None if deadline is None else max(0.0, deadline - monotonic()))
