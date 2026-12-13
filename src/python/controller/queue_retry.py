"""Own the scan and terminal state of a deferred Queue attempt."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Mapping, ValuesView
from copy import copy
from dataclasses import dataclass, field
from enum import Enum, auto
import math
from queue import Queue
import time
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .collision_claim import CollisionClaim
    from .queue_collision import CollisionLeafTrace, QueueCollisionBatch
    from .queue_dispatch import QueueStagingPlan
    from .stop_settlement import StopSettlement

from .command import Command
from .scan.authority import ScanToken
from .scan.queue_rescan import (
    InitialScanHandoff, InitialScanWait, is_recoverable_initial_local_failure, read_rescan_baselines,
)


def _finite_time(value: object) -> float | None:
    if type(value) in (int, float) and math.isfinite(float(value)):
        return float(value)
    return None


@dataclass(slots=True)
class InitialScanDeadline:
    """Runtime budget shared by the initial scan retry and its scheduler wake."""

    at: float | None = None
    grace_consumed: bool = False
    hard_at: float | None = None

    def _ensure(self, timeout: float) -> float | None:
        deadline = _finite_time(self.at)
        if deadline is not None:
            return deadline
        now = _finite_time(time.monotonic())
        if now is not None:
            self.at = now + timeout
            return self.at
        return None

    def start(self, timeout: float, *, hard_at: float | None = None) -> None:
        soft_at = self._ensure(timeout)
        cutoff = _finite_time(hard_at)
        if cutoff is not None and (self.hard_at is None or cutoff < self.hard_at):
            self.hard_at = cutoff
            self.at = cutoff if soft_at is None else min(soft_at, cutoff)
        self.grace_consumed = False

    def hard_expired(self) -> bool:
        return self.hard_at is not None and time.monotonic() >= self.hard_at

    def wait(self, timeout: float, *, ready: bool = False) -> InitialScanWait:
        if self.hard_expired():
            return InitialScanWait.EXPIRED
        if ready:
            return InitialScanWait.READY
        deadline = self._ensure(timeout)
        if deadline is not None and time.monotonic() >= deadline:
            return InitialScanWait.EXPIRED if self.grace_consumed else InitialScanWait.GRACE
        return InitialScanWait.PENDING

    def can_retry_joined_failure(self, failure_reason: str, joined_sides: Iterable[str], timeout: float) -> bool:
        if not any(failure_reason.startswith(f"initial_{side}_scan_") for side in joined_sides):
            return False
        deadline = self._ensure(timeout)
        return deadline is not None and time.monotonic() < deadline

    def grant_grace(self, interval: float) -> None:
        self.grace_consumed = True
        grace_end = time.monotonic() + interval
        self.at = grace_end if self.hard_at is None else min(grace_end, self.hard_at)

    def clear(self) -> None:
        self.at = self.hard_at = None

    def wake_delay(self, now: float, timeout: float, requested: bool) -> float | None:
        if type(self.at) not in (int, float):
            return timeout if requested else None
        deadline = _finite_time(self.at)
        return max(0.0, deadline - now) if deadline is not None else None


class DeferredQueueWaiter(Enum):
    OWNER = auto()
    ATTACH = auto()
    ALREADY_REJECTED = auto()


class DeferredQueueRetirement(Enum):
    RETIRED = auto()
    RESTORING = auto()
    BLOCKED = auto()


@dataclass(frozen=True)
class StagingQueueScanWait:
    plan: QueueStagingPlan
    paths: tuple[str, str, str | None]
    endpoint: tuple[object, ...]
    scan_floor: tuple[str, int]


@dataclass(kw_only=True)
class DeferredQueueIntent:
    """A selected Queue attempt with its scanner fences and ordered waiters."""

    command: Command = field(kw_only=False)
    file_id: str = field(kw_only=False)
    path_pair_id: str | None = field(kw_only=False)
    staging_scan_wait: StagingQueueScanWait | None = field(default=None, kw_only=False)
    phase: str = "collision"
    rescan_requested: bool = False
    # A successor must publish exact authority beyond these per-side baselines.
    rescan_generations: tuple[ScanToken, ScanToken] | None = None
    joined_rescan_tokens: dict[str, ScanToken] = field(default_factory=dict)
    scoped_rescan_attempts: int = 0
    rescan_failure_reason: str | None = None
    initial_scan_deadline: InitialScanDeadline = field(default_factory=InitialScanDeadline)
    stop_requested: bool = False
    terminal_failure: tuple[str, int] | None = None
    failure_notified: bool = False
    tracks_waiter_deadlines: bool = field(default=False, init=False, repr=False, compare=False)
    # Each caller owns a contiguous range in the carrier's callback list.
    _waiters: list[tuple[int, float | None]] = field(init=False, repr=False, compare=False)
    joined_waiter_deadline: float | None = field(default=None, init=False, repr=False, compare=False)
    collision_leaf_batch: QueueCollisionBatch | None = None
    collision_claim_failure: CollisionLeafTrace | None = None
    prepared_collision_claim: CollisionClaim | None = field(default=None, repr=False, compare=False)
    collision_terminal_reason: str | None = None
    stop_marker_at_defer: bool = False
    stop_settlement: StopSettlement | None = None
    # Diagnostic-only rate limits never select authority or survive persistence.
    diagnostic_last_wait_monotonic: float | None = field(default=None, repr=False, compare=False)
    diagnostic_last_scan_record: object = field(default=None, repr=False, compare=False)

    def begin_retirement(self, reason: str) -> None:
        if reason in ("stopped", "file_missing", "stop_state_unknown"):
            self.stop_requested = True

    def retain_failure_for_restore(self, reason: str, error_code: int) -> None:
        self.stop_requested = True
        if self.terminal_failure is None:
            self.terminal_failure = reason, error_code

    @property
    def queue_failure(self) -> tuple[str, int]:
        return self.terminal_failure or ("stopped", 409)

    def reserve_failure_delivery(self) -> bool:
        if self.failure_notified:
            return False
        self.failure_notified = True
        return True

    def accept_scan_request(self, phase: str, initial_timeout: float, *, hard_at: float | None = None) -> None:
        self.phase = phase
        self.rescan_requested = True
        if phase == "initial_rescan":
            self.initial_scan_deadline.start(initial_timeout, hard_at=hard_at)
        elif phase == "rescan":
            # Only post-collision rescans consume collision retry budget.
            self.scoped_rescan_attempts += 1

    def reset_for_collision(self, *, clear_deadline: bool = False) -> None:
        self.phase = "collision"
        self.rescan_requested = False
        self.rescan_generations = None
        if clear_deadline:
            self.initial_scan_deadline.clear()

    def abort_scan_request(self) -> None:
        self.joined_rescan_tokens.clear()
        self.reset_for_collision(clear_deadline=True)

    def retry_failed_joined_scan(self, reason: str, timeout: float) -> bool:
        if not self.initial_scan_deadline.can_retry_joined_failure(reason, self.joined_rescan_tokens, timeout):
            return False
        self.rescan_requested = False
        return True

    def initial_rescan_failure(self, local: tuple[object, object], remote: tuple[object, object]) -> str | None:
        failure = self.rescan_failure_reason
        if failure is not None and not is_recoverable_initial_local_failure(failure):
            return failure
        for side, (session, generation), baseline in zip(("local", "remote"), (local, remote),
                                                        read_rescan_baselines(self.rescan_generations), strict=True):
            if baseline is None or type(session) is not str:
                continue
            if session and session != baseline[0]:
                return f"initial_{side}_scan_session_changed"
            if session == baseline[0] and type(generation) is int and generation < self.joined_rescan_tokens.get(side, baseline)[1]:
                return f"initial_{side}_scan_generation_reset"
        return failure

    def initial_rescan_turn(self, handoff: InitialScanHandoff | None, timeout: float) -> InitialScanHandoff | InitialScanWait:
        ready = handoff is not None and not handoff.pair_fallback
        wait = self.initial_scan_deadline.wait(timeout, ready=ready)
        if handoff is not None and (
                wait is InitialScanWait.READY or (wait is InitialScanWait.PENDING and not self.joined_rescan_tokens)):
            return handoff
        return wait

    def accept_initial_handoff(self, handoff: InitialScanHandoff) -> bool:
        """Return whether dispatch still needs the exact joined scanner fence."""
        if self.joined_rescan_tokens or self.tracks_waiter_deadlines:
            return True
        self.reset_for_collision(clear_deadline=not handoff.pair_fallback)
        return False

    def __post_init__(self) -> None:
        self._waiters = [(len(self.command.callbacks), _finite_time(self.command.queue_deadline_monotonic))]

    @property
    def trace_origin(self) -> str:
        return "auto_queue" if getattr(self.command, "origin", "manual") == "auto_queue" else "manual"

    def join_waiter(self, command: Command, *, promote_manual: bool = False) -> DeferredQueueWaiter:
        if command is self.command:
            return DeferredQueueWaiter.OWNER
        if promote_manual and self.staging_scan_wait is None and command.origin != "auto_queue":
            self.command.origin = command.origin
        if self.failure_notified:
            return DeferredQueueWaiter.ALREADY_REJECTED
        deadline = _finite_time(command.queue_deadline_monotonic)
        self._waiters.append((len(command.callbacks), deadline))
        if self.tracks_waiter_deadlines:
            self._include_waiter_deadline(deadline)
        self.command.callbacks.extend(command.callbacks)
        return DeferredQueueWaiter.ATTACH

    def _include_waiter_deadline(self, deadline: float | None) -> None:
        earliest = self.joined_waiter_deadline
        if deadline is not None and (earliest is None or deadline < earliest):
            self.joined_waiter_deadline = deadline
        # A downstream transfer guard uses the last remaining caller's budget.
        latest = self.command.queue_deadline_monotonic
        self.command.queue_deadline_monotonic = max(latest, deadline) if latest is not None and deadline is not None else None

    def track_joined_waiters(self) -> None:
        if not self.tracks_waiter_deadlines:
            self.tracks_waiter_deadlines = True
            self.command.queue_deadline_monotonic = self._waiters[0][1]
            for _, deadline in self._waiters:
                self._include_waiter_deadline(deadline)

    def expire_joined_waiters(self, now: float) -> tuple[bool, Command | None]:
        """Release elapsed demand and return its detached failure delivery."""
        if self.joined_waiter_deadline is None or now < self.joined_waiter_deadline:
            return not self.tracks_waiter_deadlines or bool(self._waiters), None
        live, callbacks, expired = [], [], []
        cursor = 0
        for size, deadline in self._waiters:
            end = cursor + size
            if deadline is not None and deadline <= now:
                expired.extend(self.command.callbacks[cursor:end])
            else:
                live.append((size, deadline))
                callbacks.extend(self.command.callbacks[cursor:end])
            cursor = end
        self._waiters = live
        self.joined_waiter_deadline = min((deadline for _, deadline in live if deadline is not None), default=None)
        self.command.callbacks[:] = callbacks
        if not expired:
            return bool(live), None
        reply = copy(self.command)
        reply.callbacks = expired
        return bool(live), reply

    def due_for_wait_trace(self) -> bool:
        now = _finite_time(time.monotonic())
        last = _finite_time(self.diagnostic_last_wait_monotonic)
        if now is None or (last is not None and 0 <= now - last < 10):
            return False
        self.diagnostic_last_wait_monotonic = now
        return True


class DeferredQueueOwner(Mapping[str, DeferredQueueIntent]):
    """Controller-turn ownership of deferred requests and their ingress waiters."""

    def __init__(self, intents: Iterable[DeferredQueueIntent] = ()) -> None:
        self._intents = {intent.file_id: intent for intent in intents}

    def __getitem__(self, file_id: str) -> DeferredQueueIntent:
        return self._intents[file_id]

    def __iter__(self) -> Iterator[str]:
        return iter(self._intents)

    def __len__(self) -> int:
        return len(self._intents)

    def values(self) -> ValuesView[DeferredQueueIntent]:
        return self._intents.values()

    def retain(self, intent: DeferredQueueIntent) -> None:
        self._intents[intent.file_id] = intent

    def claim(self, intent: DeferredQueueIntent) -> bool:
        return self._intents.setdefault(intent.file_id, intent) is intent

    def discard(self, intent: DeferredQueueIntent) -> bool:
        if self._intents.get(intent.file_id) is not intent:
            return False
        del self._intents[intent.file_id]
        return True

    def resume_collision(self, intent: DeferredQueueIntent) -> DeferredQueueIntent | None:
        if intent.collision_leaf_batch is None:
            self.discard(intent)
            return None
        intent.reset_for_collision()
        return intent

    def record_direct_failure(self, file_id: str, command: Command, *,
                              target_resolved: bool) -> DeferredQueueIntent | None:
        """Prevent later restoration from replying again. Stage waits also need immediate retirement."""
        intent = self._intents.get(file_id)
        if intent is None or intent.command is not command:
            return None
        staged = intent.staging_scan_wait is not None
        if target_resolved or staged:
            intent.reserve_failure_delivery()
        return intent if staged else None

    def retire(self, intent: DeferredQueueIntent, reason: str, error_code: int,
               restore: Callable[[DeferredQueueIntent], DeferredQueueRetirement]) -> DeferredQueueRetirement:
        if self._intents.get(intent.file_id) is not intent:
            return DeferredQueueRetirement.BLOCKED
        intent.begin_retirement(reason)
        result = restore(intent)
        if self._intents.get(intent.file_id) is not intent:
            return DeferredQueueRetirement.BLOCKED
        if result is DeferredQueueRetirement.RETIRED:
            del self._intents[intent.file_id]
        else:
            intent.retain_failure_for_restore(reason, error_code)
        return result

    def refresh_groups(self) -> Iterable[tuple[DeferredQueueIntent, ...]]:
        owned = tuple(self._intents.values())
        # A superseded Stop must be delivered before its Queue rejection.
        return ((intent,) for intent in owned) if any(intent.stop_settlement is not None for intent in owned) else (owned,)

    def start_deadline_settlement(self, intent: DeferredQueueIntent, wait: InitialScanWait, interval: float) -> bool:
        if self._intents.get(intent.file_id) is not intent or intent.stop_requested or intent.failure_notified:
            return False
        if wait is InitialScanWait.GRACE:
            # A scanner result arriving after the command turn needs one publication turn.
            intent.initial_scan_deadline.grant_grace(interval)
        return True

    @staticmethod
    def retry_snapshot(ingress: Queue[Command]) -> tuple[set[str], set[int]]:
        stops, queued = set(), set()
        with ingress.mutex:
            for command in ingress.queue:
                queued.add(id(command))
                if command.action is Command.Action.STOP:
                    stops.add(command.filename)
        return stops, queued

    @staticmethod
    def take_replies(ingress: Queue[Command], intents: Iterable[DeferredQueueIntent], *,
                     waiters: tuple[Command, ...] | None = None) -> tuple[Command, ...]:
        commands = tuple(intent.command for intent in intents if intent.reserve_failure_delivery())
        if not commands:
            return ()
        if waiters is None:
            DeferredQueueOwner._detach(ingress, {id(command) for command in commands})
        return commands + (waiters or ())

    @staticmethod
    def detach_expired(ingress: Queue[Command], intent: DeferredQueueIntent, cutoff: float | None) -> tuple[Command, ...]:
        return DeferredQueueOwner._detach(ingress, {id(intent.command)}, intent.file_id, cutoff)

    @staticmethod
    def _detach(ingress: Queue[Command], owners: set[int], file_id: str | None = None,
                cutoff: float | None = None) -> tuple[Command, ...]:
        waiters = {}
        with ingress.mutex:
            remaining = []
            for command in ingress.queue:
                if id(command) in owners:
                    continue
                if (file_id is not None and command.action is Command.Action.QUEUE and command.filename == file_id and
                        (cutoff is None or command.queue_deadline_monotonic is not None and command.queue_deadline_monotonic <= cutoff)):
                    waiters[id(command)] = command
                else:
                    remaining.append(command)
            if len(remaining) != len(ingress.queue):
                ingress.queue.clear()
                ingress.queue.extend(remaining)
        return tuple(waiters.values())
