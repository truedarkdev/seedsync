"""Fixed-size, payload-free pressure counters for the durable breadcrumb writer."""

from __future__ import annotations

import time
from contextlib import contextmanager
from typing import Iterator


class WriterPressure:
    """The spool lock serializes observations. No lock spans a disk operation."""

    def __init__(self) -> None:
        self._phase = "other"
        self._phases = {
            name: dict(calls=0, elapsed_ns=0, max_ns=0, critical_offered=0, normal_offered=0,
                       critical_full=0, normal_full=0, critical_queued_sum=0, normal_queued_sum=0,
                       critical_inflight_sum=0, normal_inflight_sum=0,
                       critical_reserved_sum=0, normal_reserved_sum=0)
            for name in ("other", "write", "data_sync", "directory_sync", "health_sync", "health_directory_sync")
        }
        self.critical_inflight = 0
        self.normal_inflight = 0
        self.errors = 0

    def offer(self, critical: bool, *, full: bool = False, queued_critical: int = 0, queued_normal: int = 0,
              reserved_critical: int = 0, reserved_normal: int = 0) -> None:
        """Count each admission decision once. Occupancy sums cover critical refusals only."""
        phase = self._phases[self._phase]
        phase["critical_offered" if critical else "normal_offered"] += 1
        if full:
            phase["critical_full" if critical else "normal_full"] += 1
            if critical:
                phase["critical_queued_sum"] += queued_critical
                phase["normal_queued_sum"] += queued_normal
                phase["critical_inflight_sum"] += self.critical_inflight
                phase["normal_inflight_sum"] += self.normal_inflight
                phase["critical_reserved_sum"] += reserved_critical
                phase["normal_reserved_sum"] += reserved_normal

    @contextmanager
    def measure(self, lock, name: str) -> Iterator[None]:
        """Observe the sole writer, even if a sync fails. Never retry or mask its exception."""
        try:
            with lock:
                started = time.monotonic_ns()
                self._phase = name
        except Exception:
            self.errors += 1
            yield
            return
        try:
            yield
        finally:
            with lock:
                self._phase = "other"
                try:
                    elapsed = time.monotonic_ns() - started
                    stats = self._phases[name]
                    stats["calls"] += 1
                    stats["elapsed_ns"] += elapsed
                    stats["max_ns"] = max(stats["max_ns"], elapsed)
                except Exception:
                    self.errors += 1

    def snapshot(self, reserved_critical: int, reserved_normal: int) -> dict:
        return {
            "phase": self._phase, "errors": self.errors,
            "critical_inflight": self.critical_inflight, "normal_inflight": self.normal_inflight,
            "critical_reserved": reserved_critical, "normal_reserved": reserved_normal,
            "phases": {key: values.copy() for key, values in self._phases.items()},
        }
