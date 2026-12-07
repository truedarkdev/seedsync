"""Bound the lifetime of an initial Queue scan and describe its ready handoff."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum, auto


class InitialScanWait(Enum):
    PENDING = auto()
    GRACE = auto()
    EXPIRED = auto()


def initial_scan_wait(deadline: float | None, now: float, grace_consumed: bool) -> InitialScanWait:
    if deadline is not None and now >= deadline:
        return InitialScanWait.EXPIRED if grace_consumed else InitialScanWait.GRACE
    return InitialScanWait.PENDING


@dataclass(frozen=True)
class InitialScanHandoff:
    allow_local_root_proof: bool
    pair_fallback: bool = False
