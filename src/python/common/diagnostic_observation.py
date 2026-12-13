"""Boundaries for optional, nonblocking diagnostic reads."""

from collections.abc import Callable, Mapping
from datetime import datetime, timezone
from typing import Protocol, TypeVar


class ObservationLock(Protocol):
    def acquire(self, blocking: bool = True) -> bool: ...
    def release(self) -> None: ...


T = TypeVar("T")


def try_observe(lock: ObservationLock | None, read: Callable[[], T]) -> T | None:
    try:
        if lock is not None and lock.acquire(False):
            try:
                return read()
            finally:
                lock.release()
    except Exception:
        pass
    return None


def utc_sample_time() -> str:
    return datetime.now(timezone.utc).isoformat()


def diagnostic_section(
        values: Mapping[str, object], *, known: bool = False, reason: str | None,
        started: str | None = None, sampled: str | None = None,
) -> dict[str, object]:
    return {"known": known, **values, "sample_started_at_utc": started, "sampled_at_utc": sampled, "reason": reason}
