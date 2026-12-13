"""Wake controller jobs without blocking on the work that woke them."""

from __future__ import annotations

from queue import Queue
from threading import Condition
from typing import Callable


class ProcessWake:
    """A wake remains visible if it arrives during processing, before wait()."""

    def __init__(self):
        self._changed = Condition()
        self._generation = 0

    def notify(self) -> None:
        with self._changed:
            self._generation += 1
            self._changed.notify_all()

    def generation(self) -> int:
        with self._changed:
            return self._generation

    def wait(self, observed: int, timeout: float) -> bool:
        with self._changed:
            return self._changed.wait_for(lambda: self._generation != observed, max(0.0, timeout))


def busy(lock, pending: Callable[[], object]) -> bool:
    """An unavailable snapshot calls for a short retry, never a wait behind its owner."""
    if not lock.acquire(False):
        return True
    try:
        return bool(pending())
    finally:
        lock.release()


def queue_busy(queue: Queue) -> bool:
    return busy(queue.mutex, lambda: queue.queue)
