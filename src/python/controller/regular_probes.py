"""Bound the active scanner's regular-file probes without skipping eligible files."""

from bisect import bisect_right
from operator import itemgetter


class RegularProbeWindow:
    """Rotate unproved files first. Recheck retired writers only in spare slots."""

    def __init__(self):
        self._after = None
        self.requests = None

    def consumed(self):
        """Advance only for a newly admitted result, including a failed scan."""
        if self.requests:
            self._after = self.requests[-1][0]
        self.invalidate()

    def invalidate(self):
        self.requests = None

    def publish(self, eligible, set_requests, force_scan, *, refresh=()):
        """Accept records in ascending file ID order, preserving scanner wire format."""
        if not eligible:
            self._after = None
        start = 0 if self._after is None else bisect_right(eligible, self._after, key=itemgetter(0))
        batch = eligible[start:start + 32]
        if len(batch) < 32:
            batch += eligible[:min(start, 32 - len(batch))]
            batch += refresh[:32 - len(batch)]
        key = tuple(batch)
        if key == self.requests:
            return
        set_requests(batch)
        self.requests = key
        if eligible:
            force_scan()
