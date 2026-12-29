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


_DELIVERY_PHASES = frozenset({
    "scoped_register", "summary_register", "scoped_dequeue", "summary_dequeue",
    "scoped_summary_request", "scoped_close", "summary_close",
})


@contextmanager
def stream_delivery(controller, phase: str):
    """Mark a synchronous read only. Never span a generator yield or event wait."""
    previous = getattr(_current, "delivery", None)
    delivery = None
    with suppress(Exception):
        observer = getattr(controller, "lock_observations", None)
        if isinstance(observer, LockObservations) and type(phase) is str and phase in _DELIVERY_PHASES:
            delivery = observer, phase
    _current.delivery = delivery
    try:
        yield
    finally:
        _current.delivery = previous


def callback_observer() -> LockObservations | None:
    """No listener registration or reference is retained for dynamic mutexes."""
    turn = getattr(_current, "turn", None)
    delivery = getattr(_current, "delivery", None)
    return turn.observer if turn is not None else delivery[0] if delivery is not None else None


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
    submitted: int | None = None
    delivery_phase: str | None = None
    result: tuple[int, str] | None = None


@dataclass
class _RenderPublication:
    sequence: int
    generation: int
    turn_ns: int
    submitted: int | None
    ready: int | None
    entry: int | None
    fence_end: int | None
    started: int
    result: tuple[int, str] | None = None


def _native_stamp(timing, key):
    value = timing.get(key)
    if type(value) is str and re.fullmatch(r"[0-9]{1,20}", value):
        return int(value)
    return None


@contextmanager
def status_entry(timing, fence):
    """Mark just the status worker start fence, independently of the writer."""
    previous = getattr(_current, "status", None)
    request = None
    with suppress(Exception):
        observer = getattr(fence, "observations", None)
        if type(timing) is dict and isinstance(observer, LockObservations):
            submitted = _native_stamp(timing, "submitted_ns")
            generation = timing.get("generation")
            if submitted is not None and type(generation) is int:
                timing["worker_entry_ns"] = str(monotonic_ns())
                request = (observer, generation, submitted)
    _current.status = request
    try:
        yield
    finally:
        _current.status = previous
        if request is not None:
            with suppress(Exception):
                timing["worker_fence_end_ns"] = str(monotonic_ns())


class LockObservations:
    """One bounded record per contention. A waiter publishes its own result atomically."""

    def __init__(self, locks: tuple[ObservedLock, ...], diagnostics):
        self._locks = locks
        self._diagnostics = diagnostics
        # Sampling probes and other readers must not evict a blocked writer.
        self._waits: deque[_Wait] = deque(maxlen=64)
        self._progress_waits: deque[_Wait] = deque(maxlen=64)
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
                submitted = ready = entry = fence_end = None
                started = monotonic_ns()
                if type(timing) is dict and timing.get("generation") == turn.generation:
                    stamp = _native_stamp(timing, "submitted_ns")
                    if stamp is not None and stamp <= started:
                        submitted = stamp
                        entry = _native_stamp(timing, "worker_entry_ns")
                        fence_end = _native_stamp(timing, "worker_fence_end_ns")
                        callback = _native_stamp(timing, "callback_ns")
                        if callback is not None and submitted <= callback <= started:
                            ready = callback
                attempt = _RenderPublication(next(self._render_sequence), turn.generation, turn.started,
                                             submitted, ready, entry, fence_end, started)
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
                status = getattr(_current, "status", None)
                if (name == "status_start" and status is not None and status[0] is self
                        and status[1] == generation):
                    wait.submitted = status[2]
                delivery = getattr(_current, "delivery", None)
                if (delivery is not None and delivery[0] is self and turn is None and wait.submitted is None
                        and name in ("model_subscriptions", "model_listeners", "model", "sse_scoped", "sse_summary")):
                    wait.delivery_phase = delivery[1]
                if not blocking:
                    wait.result = (wait.started, "probe")
                (self._progress_waits if turn is not None or wait.submitted is not None else self._waits).append(wait)
                return wait
        except Exception:
            pass
        self.note_gap()
        return None

    def snapshot(self, generation: int, polls: list[dict], limit: int) -> dict:
        # Freeze the publication boundaries *before* copying the wait history.
        turns = [replace(turn) for turn in self._turns.copy() if turn.generation == generation]
        attempts = [replace(item) for item in self._render.copy() if item.generation == generation]
        progress_waits = [wait for wait in self._progress_waits.copy() if wait.generation == generation]
        others = [wait for wait in self._waits.copy() if wait.generation == generation]
        waits = progress_waits + others
        active = {lock.name: lock.current_hold() for lock in self._locks}
        now = monotonic_ns()
        rows = []
        intervals, bystanders, probes = [], [], []
        native = {}
        for wait in sorted(waits, key=lambda row: row.sequence):
            end, result = wait.result or (None, "waiting")
            elapsed = (end or now) - wait.started
            writer = wait.turn is not None
            span = (wait.sequence, wait.started, end or now)
            if result == "probe":
                probes.append(wait.started)
            elif wait.submitted is not None:
                native.setdefault(wait.submitted, []).append(span)
            elif writer:
                intervals.append(span)
            else:
                bystanders.append(span)
            rows.append(dict(
                role="status_worker" if wait.submitted is not None else "writer" if writer else "other",
                submitted_ns=_stamp(wait.submitted), delivery_phase=wait.delivery_phase,
                sequence=wait.sequence, lock=wait.name, site=_site(wait.site), waiter=wait.thread,
                initial_owner=_owner(wait.owner, now, limit), start_ns=str(wait.started), end_ns=_stamp(end),
                result=result, wait_us=elapsed // 1000, overdue=elapsed >= limit,
                writer_turn_ns=_stamp(wait.turn.started) if wait.turn is not None else None,
            ))
        # A dropped or truncated prefix cannot establish a zero wait.
        progress_floor = max(self._missed, progress_waits[0].started
                             if len(progress_waits) == self._progress_waits.maxlen else 0)
        floor = max(progress_floor, turns[0].started if turns else now)
        other_floor = max(floor, others[0].started if len(others) == self._waits.maxlen else 0)

        def attribute(row, stage, start, end, samples=intervals, boundary=floor):
            duration = sequences = None
            if start is not None and end is not None and boundary <= start <= end:
                # The writer is serial. Retain all contributing sequence IDs,
                # bounded by the independent writer ring even during probe storms.
                overlaps = [(seq, min(stop, end) - max(begin, start))
                            for seq, begin, stop in samples if begin < end and start < stop]
                sequences = [seq for seq, elapsed in overlaps if elapsed > 0]
                duration = sum(elapsed for _, elapsed in overlaps) // 1000
            row[stage + "_wait_us"] = duration
            row[stage + "_wait_sequences"] = sequences

        def worker(row, submitted, entry, end, observed):
            # The serial executor can queue this read behind earlier work.
            # Only a matching worker admission can charge a start-fence wait.
            ordered = submitted is not None and entry is not None and submitted <= entry <= observed
            complete = ordered and end is not None and entry <= end <= observed
            row["worker_dispatch_us"] = (entry - submitted) // 1000 if ordered else None
            row["worker_fence_us"] = (end - entry) // 1000 if complete else None
            attribute(row, "worker_fence", entry if complete else None, end,
                      native.get(submitted, ()), progress_floor)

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
            known = ordered and ready >= other_floor
            row["handoff_probes"] = sum(ready <= stamp < harvest for stamp in probes) if known else None
            row["handoff_other_waits"] = sum(
                min(stop, harvest) > max(begin, ready) for _, begin, stop in bystanders
            ) if known else None
            waited = row["ready_to_harvest_wait_us"]
            row["handoff_unattributed_us"] = row["ready_to_harvest_us"] - waited if waited is not None else None
            worker(row, _native_stamp(receipt, "submitted_ns"), _native_stamp(receipt, "worker_entry_ns"),
                   _native_stamp(receipt, "worker_fence_end_ns"), turn.accepted)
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
            worker(row, attempt.submitted, attempt.entry, attempt.fence_end, attempt.started)
            attribute(row, "ready_to_render", attempt.ready, attempt.started)
            attribute(row, "render", attempt.started, end)
            render.append(row)
        return dict(
            render_publications=render, render_limit=self._render.maxlen,
            schema="seedsync.controller-locks.v1", sampled_ns=str(now), generation=generation,
            per_lane_limit=self._waits.maxlen, turn_limit=self._turns.maxlen, turn_count=len(turns),
            worker_covered_from_ns=str(progress_floor), other_covered_from_ns=str(other_floor),
            covered_from_ns=str(floor), last_gap_ns=_stamp(self._missed or None),
            holds={name: _owner(hold, now, limit) for name, hold in active.items()},
            delivery_wait_sequences=[row["sequence"] for row in rows
                                     if row["delivery_phase"] is not None and row["result"] != "probe"],
            active_wait_sequences=[row["sequence"] for row in rows if row["result"] == "waiting"],
            waits=rows, progress=progress,
        )
