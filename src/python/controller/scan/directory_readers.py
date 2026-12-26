"""Bound independent Local reads and drain them with their scanner."""

from collections.abc import Callable
from threading import Event, Lock, Thread
from time import monotonic


class DirectoryReaders:
    """Reserve each folder once. Additional requests use the ordinary scan."""

    def __init__(self, closing: Event, limit: int = 4) -> None:
        self._closing, self._limit = closing, limit
        self._readers: dict[tuple[str, str], Thread] = {}
        self._lock = Lock()

    def start(self, key: tuple[str, str], read: Callable[[], None]) -> bool:
        with self._lock:
            if self._closing.is_set():
                return False
            self._readers = {k: t for k, t in self._readers.items() if t.is_alive()}
            if key in self._readers or len(self._readers) >= self._limit:
                return False
            try:
                reader = Thread(target=read, name="SeedSyncLocalDirectory", daemon=True)
                reader.start()
            except (RuntimeError, OSError):
                return False
            self._readers[key] = reader
            return True

    def active(self) -> tuple[Thread, ...]:
        with self._lock:
            return tuple(t for t in self._readers.values() if t.is_alive())

    def join(self, deadline: float | None) -> None:
        for reader in self.active():
            reader.join(None if deadline is None else max(0.0, deadline - monotonic()))
