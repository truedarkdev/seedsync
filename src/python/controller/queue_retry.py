"""Bound the lifetime of an initial Queue scan and describe its ready handoff."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from enum import Enum, auto
import math
import time

from .scan.authority import ScanToken, generation_order, read_scan_token


def classify_rescan_ack(value: object, baseline: ScanToken) -> tuple[str, ScanToken | None]:
    """Use one receipt classification for both Queue readiness and its diagnostics."""
    token = read_scan_token(value, nonempty=False)
    if token is None:
        return ("missing" if value is None else "invalid"), None
    if token[0] != baseline[0]:
        return "run_mismatch", token
    return generation_order(token[1], baseline[1]), token


class InitialScanWait(Enum):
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

    def _ensure(self, timeout: float) -> float | None:
        deadline = _finite_time(self.at)
        if deadline is not None:
            return deadline
        now = _finite_time(time.monotonic())
        if now is not None:
            self.at = now + timeout
            return self.at
        return None

    def start(self, timeout: float) -> None:
        self._ensure(timeout)
        self.grace_consumed = False

    def wait(self, timeout: float) -> InitialScanWait:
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
        self.at = time.monotonic() + interval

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
