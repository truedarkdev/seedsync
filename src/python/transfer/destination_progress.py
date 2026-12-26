"""Measure an rclone destination without treating missing data as a reset."""

from __future__ import annotations

import os
import stat
import time
from concurrent.futures import Executor, Future
from dataclasses import dataclass

from model.transfer import TransferCounters


@dataclass(frozen=True, slots=True)
class Measurement:
    size: int | None
    observed_at: float


def _regular_size(info: os.stat_result) -> int | None:
    if not stat.S_ISREG(info.st_mode):
        return None
    # A sparse file's apparent length is not a measurement of transferred bytes.
    if hasattr(info, "st_blocks") and info.st_blocks * 512 < info.st_size:
        return None
    return info.st_size


def _size(path: str, folder: bool, excluded: frozenset[str]) -> int | None:
    info = os.stat(path, follow_symlinks=False)
    if not folder:
        return _regular_size(info)
    if not stat.S_ISDIR(info.st_mode):
        return None
    pending = [path]
    total = 0
    while pending:
        with os.scandir(pending.pop()) as items:
            for item in items:
                # Final evidence is verified separately. Never include a
                # stale staged copy of an excluded file in the measured sum.
                if excluded and os.path.relpath(item.path, path).replace(os.sep, "/") in excluded:
                    continue
                child = item.stat(follow_symlinks=False)
                if stat.S_ISDIR(child.st_mode):
                    pending.append(item.path)
                else:
                    size = _regular_size(child)
                    if size is None:
                        return None
                    total += size
    return total


def measure(path: str, folder: bool, excluded: frozenset[str] = frozenset()) -> Measurement:
    started = time.monotonic()
    try:
        size = _size(path, folder, excluded)
    except OSError:
        # A partial directory walk cannot establish a smaller total.
        size = None
    return Measurement(size, started)


@dataclass
class DestinationProgress:
    """One job's sample history. Only the backend owner updates these fields."""

    previous: Measurement | None = None
    pending: Future[Measurement] | None = None

    def sample_async(
            self, pool: Executor, path: str, folder: bool, excluded: frozenset[str] = frozenset(),
    ) -> Measurement | None:
        """Consume at most one result and keep at most one read in flight per job."""
        pending = self.pending
        if pending is not None and not pending.done():
            return None
        self.pending = pool.submit(measure, path, folder, excluded)
        return pending.result() if pending is not None else None

    def counters(self, sample: Measurement | None) -> TransferCounters:
        previous = self.previous
        if sample is None or (previous is not None and sample.observed_at <= previous.observed_at):
            # No new reading. Do not refresh an old rate or displace newer evidence.
            return TransferCounters(None, None, None, None, None)
        self.previous = sample
        speed = None
        if (previous is not None and previous.size is not None and sample.size is not None
                and sample.size >= previous.size):
            speed = int((sample.size - previous.size) / (sample.observed_at - previous.observed_at))
        return TransferCounters(sample.size, None, None, speed, None)
