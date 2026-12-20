"""Convert MIRROR's rounded decimal counters into bounds on actual work."""

from __future__ import annotations

import re
from typing import NamedTuple


_SIZE = re.compile(r"\s*(\d+)(?:\.(\d*))?\s*([kmgt](?:i?b)?|b)?\s*", re.IGNORECASE)


class MirrorSize(NamedTuple):
    reported: int
    minimum: int

    @classmethod
    def parse(cls, token: str) -> MirrorSize:
        match = _SIZE.fullmatch(token)
        if not match:
            raise ValueError(f"Invalid MIRROR size {token!r}")
        whole, fraction, suffix = match.groups("")
        unit = suffix.lower()
        power = "kmgt".index(unit[0]) + 1 if unit and unit != "b" else 0
        multiplier = (1024 if unit.endswith("ib") else 1000) ** power
        scale = 10 ** len(fraction)
        reported = int(whole + fraction) * multiplier // scale
        # LFTP 4.9.2 rounds compact decimal totals up: 15,003,888 can read
        # as 16M. Raw byte and explicit binary fields keep their literal value.
        # At a unit or digit boundary the preceding label uses finer
        # precision: 999k -> 1.0M and 9.9M -> 10M.
        if whole == "1" and fraction == "0":
            scale = 1000
        elif whole == "10" and not fraction:
            scale = 10
        step = multiplier // scale if not unit.endswith("ib") else 1
        minimum = max(1, reported - step + 1) if reported and step > 1 else reported
        return cls(reported, minimum)

    def received_minimum(self, total: MirrorSize, percent: int) -> int:
        """Use the tighter of the size and whole-percent bounds for this job only."""
        if self.minimum == self.reported or not 0 < percent <= 100:
            return self.minimum
        by_percent = (total.minimum * percent + 99) // 100
        return max(self.minimum, by_percent) if by_percent <= self.reported else self.minimum
