"""Bounded observations for the controller writer. Never acquire a sampled lock."""

from __future__ import annotations

from collections import deque
from contextlib import contextmanager, suppress
from dataclasses import dataclass, replace
from itertools import count
import re
from threading import get_ident, local
from time import monotonic_ns
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .observed_lock import ObservedLock, _Hold


_current = local()


@dataclass
class _Turn:
    observer: LockObservations
    generation: int
    started: int
    accepted: int | None = None
    direct_start: int | None = None
    direct_end: int | None = None


@contextmanager
def writer_turn(admission):
    """Mark the actual writer thread only, including work before poll harvest."""
    previous = getattr(_current, "turn", None)
    turn = observer = None
    with suppress(Exception):
        observer = admission.observations
        if isinstance(observer, LockObservations):
            turn = observer.begin_turn()
    _current.turn = turn
    try:
        yield
    finally:
        _current.turn = previous
        if turn is None and isinstance(observer, LockObservations):
            # A ready result may arrive midway through a skipped writer turn.
            with suppress(Exception):
                observer.note_gap()


def writer_observer() -> LockObservations | None:
    """A stream listener never owns a controller or a diagnostic registration."""
    turn = getattr(_current, "turn", None)
    return turn.observer if turn is not None else None


def accepted_poll(generation: int, accepted_ns: int) -> None:
    with suppress(Exception):
        turn = getattr(_current, "turn", None)
        if turn is not None and turn.generation == generation:
            turn.accepted = accepted_ns


@contextmanager
def direct_publication():
    """Time the counter publication attempt, including rejected attempts."""
    turn = getattr(_current, "turn", None)
    if turn is not None:
        with suppress(Exception):
            turn.direct_start = monotonic_ns()
    try:
        yield
    finally:
        if turn is not None:
            with suppress(Exception):
                turn.direct_end = monotonic_ns()


def _site(value: str) -> str:
    return value if type(value) is str and re.fullmatch(r"[a-zA-Z0-9_.<>]{1,160}:[0-9]{1,8}", value) else "unknown"


def _stamp(value):
    return None if value is None else str(value)


def _owner(hold: _Hold | None, now: int, limit: int):
    if hold is None:
        return None
    end = hold.ended_ns
    elapsed = (end or now) - hold.started_ns
    return dict(thread=hold.thread_id, site=_site(hold.site), start_ns=str(hold.started_ns), end_ns=_stamp(end),
                hold_us=elapsed // 1000, overdue=elapsed >= limit)


@dataclass
class _Wait:
    sequence: int
    generation: int
    name: str
    site: str
    thread: int
    owner: _Hold | None
    turn: _Turn | None
    started: int
    result: tuple[int, str] | None = None


@dataclass
class _RenderPublication:
    sequence: int
    generation: int
    turn_ns: int
    submitted: int | None
    ready: int | None
    started: int
    result: tuple[int, str] | None = None


def _native_stamp(timing, key):
    value = timing.get(key)
    if type(value) is str and re.fullmatch(r"[0-9]{1,20}", value):
        return int(value)
    return None


class LockObservations:
    """One bounded record per contention. A waiter publishes its own result atomically."""

    def __init__(self, locks: tuple[ObservedLock, ...], diagnostics):
        self._locks = locks
        self._diagnostics = diagnostics
        # Sampling probes and other readers must not evict a blocked writer.
        self._waits: deque[_Wait] = deque(maxlen=64)
        self._writer_waits: deque[_Wait] = deque(maxlen=64)
        self._turns: deque[_Turn] = deque(maxlen=64)
        self._render: deque[_RenderPublication] = deque(maxlen=64)
        self._render_sequence = count(1)
        self._sequence = count(1)
        self._missed = 0
        for lock in locks:
            lock.observations = self

    def note_gap(self):
        self._missed = monotonic_ns()

    def begin_turn(self):
        generation = self._diagnostics.observation_generation()
        if type(generation) is not int:
            return None
        turn = _Turn(self, generation, monotonic_ns())
        self._turns.append(turn)
        return turn

    @contextmanager
    def render_publication(self, timing):
        """One counter call during a private render, independent of status adoption."""
        attempt = None
        with suppress(Exception):
            turn = getattr(_current, "turn", None)
            if turn is not None and turn.observer is self:
                # Multiple attempts may refer to a single native request. Never
                # retain the timing dictionary or promote a prior status receipt.
                submitted = ready = None
                started = monotonic_ns()
                if type(timing) is dict and timing.get("generation") == turn.generation:
                    stamp = _native_stamp(timing, "submitted_ns")
                    if stamp is not None and stamp <= started:
                        submitted = stamp
                        callback = _native_stamp(timing, "callback_ns")
                        if callback is not None and submitted <= callback <= started:
                            ready = callback
                attempt = _RenderPublication(next(self._render_sequence), turn.generation, turn.started,
                                             submitted, ready, started)
                self._render.append(attempt)
        result = "interrupted"
        try:
            yield
            result = "returned"
        finally:
            if attempt is not None:
                with suppress(Exception):
                    attempt.result = (monotonic_ns(), result)

    def start(self, name, site, owner, blocking):
        try:
            generation = self._diagnostics.observation_generation()
            if type(generation) is int:
                turn = getattr(_current, "turn", None)
                if turn is not None and (turn.observer is not self or turn.generation != generation):
                    self.note_gap()
                    turn = None
                wait = _Wait(next(self._sequence), generation, name, site, get_ident(), owner, turn, monotonic_ns())
                if not blocking:
                    wait.result = (wait.started, "probe")
                (self._writer_waits if turn is not None else self._waits).append(wait)
                return wait
        except Exception:
            pass
        self.note_gap()
        return None

    def snapshot(self, generation: int, polls: list[dict], limit: int) -> dict:
        # Freeze the publication boundaries *before* copying the wait history.
        turns = [replace(turn) for turn in self._turns.copy() if turn.generation == generation]
        attempts = [replace(item) for item in self._render.copy() if item.generation == generation]
        writer_waits = [wait for wait in self._writer_waits.copy() if wait.generation == generation]
        waits = writer_waits + [wait for wait in self._waits.copy() if wait.generation == generation]
        active = {lock.name: lock.current_hold() for lock in self._locks}
        now = monotonic_ns()
        rows = []
        intervals = []
        for wait in sorted(waits, key=lambda row: row.sequence):
            end, result = wait.result or (None, "waiting")
            elapsed = (end or now) - wait.started
            writer = wait.turn is not None
            if writer and result != "probe":
                intervals.append((wait.sequence, wait.started, end or now))
            rows.append(dict(
                sequence=wait.sequence, lock=wait.name, site=_site(wait.site), waiter=wait.thread,
                initial_owner=_owner(wait.owner, now, limit), start_ns=str(wait.started), end_ns=_stamp(end),
                result=result, wait_us=elapsed // 1000, overdue=elapsed >= limit,
                writer_turn_ns=_stamp(wait.turn.started) if wait.turn is not None else None,
            ))
        # A dropped or truncated prefix cannot establish a zero wait.
        floor = max(self._missed, writer_waits[0].started if len(writer_waits) == self._writer_waits.maxlen else 0,
                    turns[0].started if turns else now)

        def attribute(row, stage, start, end):
            duration = sequences = None
            if start is not None and end is not None and floor <= start <= end:
                # The writer is serial. Retain all contributing sequence IDs,
                # bounded by the independent writer ring even during probe storms.
                overlaps = [(seq, min(stop, end) - max(begin, start))
                            for seq, begin, stop in intervals if begin < end and start < stop]
                sequences = [seq for seq, elapsed in overlaps if elapsed > 0]
                duration = sum(elapsed for _, elapsed in overlaps) // 1000
            row[stage + "_wait_us"] = duration
            row[stage + "_wait_sequences"] = sequences

        progress = []
        receipts = {p["accepted_ns"]: p for p in polls}
        for turn in turns:
            if turn.accepted is None:
                continue
            receipt = receipts.get(str(turn.accepted), {})
            ready = int(receipt["callback_ns"]) if receipt.get("callback_ns") else None
            harvest = int(receipt["harvest_ns"]) if receipt.get("harvest_ns") else None
            ordered = ready is not None and harvest is not None and ready <= harvest
            row = dict(
                turn_ns=str(turn.started), accepted_ns=str(turn.accepted),
                ready_to_harvest_us=(harvest - ready) // 1000 if ordered else None,
                direct_start_ns=_stamp(turn.direct_start), direct_end_ns=_stamp(turn.direct_end),
                direct_us=(turn.direct_end - turn.direct_start) // 1000
                if turn.direct_start is not None and turn.direct_end is not None else None,
            )
            attribute(row, "ready_to_harvest", ready, harvest)
            attribute(row, "accepted_to_direct", turn.accepted, turn.direct_start)
            attribute(row, "direct", turn.direct_start, turn.direct_end)
            progress.append(row)
        render = []
        for attempt in attempts:
            end, result = attempt.result or (None, "running")
            row = dict(
                sequence=attempt.sequence, turn_ns=str(attempt.turn_ns), submitted_ns=_stamp(attempt.submitted),
                callback_ns=_stamp(attempt.ready), start_ns=str(attempt.started), end_ns=_stamp(end), result=result,
                duration_us=(end - attempt.started) // 1000 if end is not None else None,
            )
            attribute(row, "ready_to_render", attempt.ready, attempt.started)
            attribute(row, "render", attempt.started, end)
            render.append(row)
        return dict(
            render_publications=render, render_limit=self._render.maxlen,
            schema="seedsync.controller-locks.v1", sampled_ns=str(now), generation=generation,
            per_lane_limit=self._waits.maxlen, turn_limit=self._turns.maxlen, turn_count=len(turns),
            covered_from_ns=str(floor), last_gap_ns=_stamp(self._missed or None),
            holds={name: _owner(hold, now, limit) for name, hold in active.items()},
            waits=rows, progress=progress,
        )
