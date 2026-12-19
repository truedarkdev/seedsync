"""Wake controller jobs without blocking on the work that woke them."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Sequence
from datetime import datetime
from queue import Queue
from threading import Condition
from time import monotonic

from model.transfer import TransferStatus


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



def scanners_pending(scanners: Sequence[object]) -> bool:
    for scanner in scanners:
        pending = getattr(scanner, "has_pending_results", None)
        if callable(pending) and pending() is True:
            return True
    return False


def transfer_active(statuses: Iterable[TransferStatus]) -> bool:
    return any(status.state in (TransferStatus.State.QUEUED, TransferStatus.State.RUNNING) for status in statuses)


class ProcessCadence:
    """Select the fastest applicable worker deadline without waiting on owners."""

    def __init__(
            self, activity: Iterable[Callable[[], object]],
            status_delay: Callable[[datetime, bool], float | None],
            result_delay: Callable[[float], float | None],
            idle_delays: Callable[[datetime, float], Iterable[float | None]], *,
            active_interval: float, idle_health: float,
    ) -> None:
        self._activity = tuple(activity)
        self._status_delay = status_delay
        self._result_delay = result_delay
        self._idle_delays = idle_delays
        self._active_interval = active_interval
        self._idle_health = idle_health

    def has_active_runtime_work(self) -> bool:
        try:
            return any(probe() for probe in self._activity)
        except Exception:
            return True

    def next_process_delay_seconds(self, *, active: bool | None = None) -> float:
        if active is None:
            active = self.has_active_runtime_work()
        now, tick = datetime.now(), monotonic()
        poll = self._status_delay(now, active)
        delays = (self._active_interval, poll, self._result_delay(tick)) if active else (
            self._idle_health, poll, *self._idle_delays(now, tick),
        )
        return max(0.0, min(delay for delay in delays if delay is not None))
