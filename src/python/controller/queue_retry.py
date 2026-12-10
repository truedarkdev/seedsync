"""Own the scan and terminal state of a deferred Queue attempt."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from enum import Enum, auto
import math
import time

from .scan.authority import PairId, ScanSide, ScanToken, generation_order, read_scan_token, scan_baseline, token_parts


def classify_rescan_ack(value: object, baseline: ScanToken) -> tuple[str, ScanToken | None]:
    """Use one receipt classification for both Queue readiness and its diagnostics."""
    token = read_scan_token(value, nonempty=False)
    if token is None:
        return ("missing" if value is None else "invalid"), None
    if token[0] != baseline[0]:
        return "run_mismatch", token
    return generation_order(token[1], baseline[1]), token


def read_rescan_baselines(generations: object) -> tuple[ScanToken | None, ScanToken | None]:
    return (read_scan_token(scan_baseline(generations, "local"), nonempty=False),
            read_scan_token(scan_baseline(generations, "remote"), nonempty=False))


def scoped_rescan_ack(tokens: dict, side: ScanSide, pair_id: PairId) -> object:
    by_pair = tokens.get(side)
    return by_pair.get(pair_id) if isinstance(by_pair, dict) else None


@dataclass(frozen=True, slots=True)
class RescanRefusal:
    reason: str
    side: ScanSide
    ack_state: str
    token: ScanToken | None


def fresh_rescan_acknowledgements(
        baselines: tuple[ScanToken, ScanToken], tokens: dict, pair_id: PairId, *,
        selected_root: bool, remote_process: ScanToken | None = None,
) -> dict[ScanSide, ScanToken] | RescanRefusal:
    """Apply the receipt fence before any scanner lock or dispatch reservation."""
    fresh: dict[ScanSide, ScanToken] = {}
    sides: tuple[ScanSide, ScanSide] = ("local", "remote")
    for side, baseline in zip(sides, baselines, strict=True):
        acknowledged = scoped_rescan_ack(tokens, side, pair_id)
        state, token = classify_rescan_ack(acknowledged, baseline)
        if side == "remote" and selected_root and (
                remote_process is None or remote_process[0] != baseline[0] or remote_process[1] < baseline[1]
                or token_parts(acknowledged)[0] != remote_process[0]):
            return RescanRefusal("remote_process_mismatch", side, state, token)
        if state == "newer" and token is not None:
            fresh[side] = token
        elif side != "local" or not selected_root:
            reason = side + ("_run_mismatch" if state == "run_mismatch" else "_ack_" + state)
            return RescanRefusal(reason, side, state, token)
    return fresh


class InitialScanWait(Enum):
    READY = auto()
    PENDING = auto()
    GRACE = auto()
    EXPIRED = auto()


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


def is_recoverable_initial_local_failure(reason: str | None) -> bool:
    return reason in ("initial_local_scan_recoverable_failed", "initial_local_scan_recoverable_unknown")


@dataclass(frozen=True)
class InitialScanHandoff:
    allow_local_root_proof: bool
    pair_fallback: bool = False


class DeferredQueueWaiter(Enum):
    OWNER = auto()
    ATTACH = auto()
    ALREADY_REJECTED = auto()


class DeferredQueueRetirement(Enum):
    RETIRED = auto()
    RESTORING = auto()
    BLOCKED = auto()


@dataclass(kw_only=True)
class DeferredQueueState:
    """One attempt's transitions without scanners, callbacks or physical claims."""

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

    def waiter_decision(self, *, owns_intent: bool) -> DeferredQueueWaiter:
        if owns_intent:
            return DeferredQueueWaiter.OWNER
        return DeferredQueueWaiter.ALREADY_REJECTED if self.failure_notified else DeferredQueueWaiter.ATTACH

    def can_settle_initial_deadline(self, current: DeferredQueueState | None) -> bool:
        return current is self and not self.stop_requested and not self.failure_notified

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

    def accept_initial_handoff(self, handoff: InitialScanHandoff) -> bool:
        """Return whether dispatch still needs the exact joined scanner fence."""
        if self.joined_rescan_tokens:
            return True
        self.reset_for_collision(clear_deadline=not handoff.pair_fallback)
        return False
