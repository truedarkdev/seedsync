"""Retry deadlines and one-shot model rebuilds for root placement."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import AbstractSet, Iterable, NamedTuple


_Marker = tuple[int, datetime | None]


class RootMoveRetryBlockers(NamedTuple):
    failure_limit_reached: bool
    retry_waiting: bool

    @property
    def reason(self) -> str:
        return "retry_limit_reached" if self.failure_limit_reached else "retry_not_due"


@dataclass
class RootMoveRetries:
    """Runtime state for durable failure counts owned by the current persist transaction."""

    due: dict[str, datetime] = field(default_factory=dict)
    deferred: set[str] = field(default_factory=set)
    _issued: dict[str, _Marker] = field(default_factory=dict, init=False)
    _recovery: dict[str, _Marker] = field(default_factory=dict, init=False)

    def blockers(self, file_id: str, counts: dict[str, int], limit: int) -> RootMoveRetryBlockers | None:
        due = self.due.get(file_id)
        blockers = RootMoveRetryBlockers(counts.get(file_id, 0) >= limit, due is not None and datetime.now() < due)
        return blockers if any(blockers) else None

    @staticmethod
    def exhausted(counts: dict[str, int], limit: int) -> set[str]:
        return {key for key, count in counts.items() if count >= limit}

    def reset(self, file_id: str, counts: dict[str, int] | None = None) -> None:
        """Optionally clear the durable failures with the matching runtime state."""
        if counts is not None:
            counts.pop(file_id, None)
        self.due.pop(file_id, None)
        self.deferred.discard(file_id)
        self._issued.pop(file_id, None)
        self._recovery.pop(file_id, None)

    def failed(self, file_id: str, counts: dict[str, int], limit: int, delays: tuple[int, ...], now: datetime) -> None:
        self.reset(file_id)
        count = counts[file_id] = min(limit, counts.get(file_id, 0) + 1)
        if count < limit:
            self.due[file_id] = now + timedelta(seconds=delays[count - 1])

    def next_delay(self, counts: dict[str, int], limit: int, now: datetime) -> float | None:
        """A consumed deadline remains evidence for placement but must not spin the scheduler."""
        return min((max(0.0, (deadline - now).total_seconds())
                    for key, deadline in self.due.items()
                    if isinstance(deadline, datetime) and type(count := counts.get(key)) is int
                    and 0 < count < limit and (deadline > now or self._issued.get(key) != (count, deadline))), default=None)

    def due_ids(self, counts: dict[str, int], limit: int, now: datetime) -> list[str]:
        return self._take(self._issued, counts, counts, 1, limit, now)

    def deferred_recovery_ids(
            self, counts: dict[str, int], pending: AbstractSet[str], limit: int, now: datetime,
    ) -> list[str]:
        # A deferred move may not have consumed any failure budget yet.
        return self._take(self._recovery, counts, self.deferred.intersection(pending), 0, limit, now)

    def _take(
            self, issued: dict[str, _Marker], counts: dict[str, int], candidates: Iterable[str],
            minimum: int, limit: int, now: datetime,
    ) -> list[str]:
        current: dict[str, _Marker] = {}
        ready = []
        for key in candidates:
            count = counts.get(key, 0)
            if type(key) is not str or type(count) is not int or not minimum <= count < limit:
                continue
            deadline = self.due.get(key)
            if isinstance(deadline, datetime) and deadline > now:
                continue
            marker = (count, deadline if isinstance(deadline, datetime) else None)
            current[key] = marker
            if issued.get(key) != marker:
                ready.append(key)
        issued.clear()
        issued.update(current)
        return ready
