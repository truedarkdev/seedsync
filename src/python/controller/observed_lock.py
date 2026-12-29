"""Controller lock timing independent of the protected state."""

from contextlib import contextmanager, suppress
from dataclasses import dataclass
from queue import Queue
import sys
from threading import Condition, Event, Lock, RLock, Thread, get_ident, local
from time import monotonic_ns

from .lock_diagnostics import owner_location
from .lock_observation import LockObservations, callback_observer


HOLD_LIMIT_NS = 1_000_000_000
_deferred_observations = local()


@contextmanager
def defer_lock_observations():
    """Deliver observations after a nonblocking multi-lock attempt releases its locks."""
    if getattr(_deferred_observations, "events", None) is not None:
        yield
        return
    events = []
    _deferred_observations.events = events
    try:
        yield
    finally:
        del _deferred_observations.events
        for lock, level, format_string, values in events:
            lock._log(level, format_string, *values)


@dataclass
class _Hold:
    thread_id: int
    site: str
    started_ns: int
    ended_ns: int | None = None


def lock_caller_site() -> str:
    caller = sys._getframe(2)
    # Condition.__enter__ and Queue.qsize/put/get otherwise hide the caller.
    while caller.f_back is not None and caller.f_globals.get("__name__") in ("threading", "queue"):
        caller = caller.f_back
    return f"{caller.f_code.co_qualname}:{caller.f_lineno}"


class ObservedLock:
    """Record actual contention and retain the outermost acquisition site."""

    def __init__(self, name, logger, *, reentrant=False, writer_callback=False):
        self.name = name
        self._logger = logger
        self._writer_callback = writer_callback
        self._lock = RLock() if reentrant else Lock()
        self._hold = None
        self._depth = 0
        self._reported = None
        self.observations: LockObservations | None = None

    def current_hold(self):
        return self._hold

    def _is_owned(self):
        # Condition.notify/wait must not probe a held non-reentrant lock
        # through acquire(False) and manufacture a contention event.
        owner = self._hold
        return owner is not None and owner.thread_id == get_ident()

    def set_logger(self, logger):
        self._logger = logger

    def __enter__(self):
        return self._acquire(True, -1, lock_caller_site())

    def __exit__(self, *_):
        self.release()

    def acquire(self, blocking=True, timeout=-1, *, site: str | None = None):
        if not blocking and timeout != -1:
            raise ValueError("can't specify a timeout for a non-blocking call")
        return self._acquire(blocking, timeout, site if site is not None else lock_caller_site())

    def _acquire(self, blocking, timeout, site):
        if not self._lock.acquire(False):
            owner = self._hold
            self._log("info",
                "Controller lock contention lock=%s wait_site=%s waiter=%d owner_site=%s owner=%s",
                self.name, site, get_ident(), owner.site if owner else "unknown", owner.thread_id if owner else "unknown",
            )
            wait = None
            with suppress(Exception):
                observer = callback_observer() if self._writer_callback else self.observations
                if observer is not None:
                    wait = observer.start(self.name, site, owner, blocking and timeout != 0)
            if not blocking:
                return False
            acquired = None
            try:
                acquired = self._lock.acquire(timeout=timeout)
            finally:
                if wait is not None and timeout != 0:
                    with suppress(Exception):
                        result = "interrupted" if acquired is None else "acquired" if acquired else "timeout"
                        wait.result = (monotonic_ns(), result)
            if not acquired:
                if timeout > 0:
                    self._report_timeout(site, timeout, owner)
                return False
        if self._depth == 0:
            self._hold = _Hold(get_ident(), site, monotonic_ns())
        self._depth += 1
        return True

    def release(self):
        owner = self._hold
        if owner is None or owner.thread_id != get_ident():
            raise RuntimeError("cannot release an unowned controller lock")
        self._depth -= 1
        ended_ns = None
        if self._depth == 0:
            self._hold = None
            ended_ns = monotonic_ns()
            owner.ended_ns = ended_ns
        self._lock.release()
        if ended_ns is not None:
            self._report_slow_hold(owner, ended_ns)
            elapsed = ended_ns - owner.started_ns
            if elapsed >= HOLD_LIMIT_NS:
                self._log("info",
                          "Controller lock released after hold limit lock=%s owner_site=%s owner=%d hold_ms=%d",
                          self.name, owner.site, owner.thread_id, elapsed // 1_000_000)

    def overdue_for_caller(self):
        owner = self._hold
        return (owner is not None and owner.thread_id != get_ident()
                and monotonic_ns() - owner.started_ns >= HOLD_LIMIT_NS)

    def check_hold(self):
        owner = self._hold
        if owner is not None:
            self._report_slow_hold(owner, monotonic_ns())

    def _report_timeout(self, site: str, timeout: float, initial: _Hold | None) -> None:
        """A reader can time out before the hold alarm. Sample the current owner only."""
        owner = self._hold
        location = owner_location(owner.thread_id) if owner is not None else "unknown"
        if self._hold is not owner:
            location = "released"
        self._log("warning",
            "Controller lock wait timed out lock=%s wait_site=%s waiter=%d limit_ms=%d "
            "owner_site=%s owner=%s owner_changed=%s at=%s",
            self.name, site, get_ident(), round(timeout * 1000),
            owner.site if owner else "unknown", owner.thread_id if owner else "unknown",
            owner is not initial, location,
        )

    def _report_slow_hold(self, owner: _Hold, observed_ns: int) -> None:
        elapsed = observed_ns - owner.started_ns
        if elapsed >= HOLD_LIMIT_NS and self._reported is not owner:
            self._reported = owner
            location = owner_location(owner.thread_id) if self._hold is owner else "released"
            self._log("error",
                "Controller lock exceeded hold limit lock=%s owner_site=%s owner=%d hold_ms=%d limit_ms=%d at=%s",
                self.name, owner.site, owner.thread_id, elapsed // 1_000_000, HOLD_LIMIT_NS // 1_000_000, location,
            )

    def _log(self, level, format_string, *values):
        events = getattr(_deferred_observations, "events", None)
        if events is not None:
            events.append((self, level, format_string, values))
            return
        try:
            getattr(self._logger, level)(format_string, *values)
        except Exception:
            # Diagnostic delivery is independent from lock ownership.
            pass


def command_queue(mutex: ObservedLock) -> Queue:
    """Bind all three conditions to one mutex before the queue escapes."""
    queue = Queue()
    queue.mutex = mutex
    queue.not_empty = Condition(mutex)
    queue.not_full = Condition(mutex)
    queue.all_tasks_done = Condition(mutex)
    return queue


class ControllerLockMonitor:
    """Report an overdue owner even when the controller cannot run its next tick."""

    def __init__(self, locks, diagnostics=None):
        self._locks = locks
        self.observations = LockObservations(locks, diagnostics) if diagnostics is not None else None
        self._stop = Event()
        self._thread = None

    def start(self):
        if self._thread is not None and self._thread.is_alive() and not self._stop.is_set():
            return
        self._stop = Event()
        self._thread = Thread(target=self._run, args=(self._stop,), name="SeedSyncControllerLockMonitor", daemon=True)
        self._thread.start()

    def _run(self, stop):
        while not stop.wait(0.1):
            for lock in self._locks:
                lock.check_hold()

    def stop(self):
        self._stop.set()
