"""Resume the missing ranges of a verified LFTP checkpoint."""

from __future__ import annotations

from dataclasses import dataclass, replace
import os
import re
import stat

from common.lftp_status import MAX_LFTP_PGET_SEGMENTS, LftpPgetStatus, parse_lftp_pget_status_bytes

from .checkpoint_replacement import CheckpointReplacement, same_file


# PGET 4.9 can reclaim the next worker from the completed base's end,
# rereading the prefix of that gap or even the entire tail. A completed
# base at zero has the same coverage and prevents this takeover.
_BASE = re.compile(rb"size=([0-9]{1,19})\n0\.pos=([0-9]{1,19})\n0\.limit=([1-9][0-9]{0,18})\n")
_GAP = re.compile(rb"([1-9][0-9]{0,2})\.pos=([0-9]{1,19})\n\1\.limit=([0-9]{1,19})\n")


def _native_gaps(raw: bytes, offset: int, base: int) -> list[tuple[int, int]]:
    """Require the exact ordered worker records LFTP can reload, with no empty worker."""
    ranges: list[tuple[int, int]] = []
    for index in range(1, MAX_LFTP_PGET_SEGMENTS):
        gap = _GAP.match(raw, offset)
        if not gap:
            return []
        worker, start, end = map(int, gap.groups())
        if worker != index or not base <= start < end:
            return []
        ranges.append((start, end))
        offset, base = gap.end(), end
        if offset == len(raw):
            return ranges
    return []


@dataclass(frozen=True, repr=False)
class ResumeGap:
    relative: str
    checkpoint: str
    marker: os.stat_result
    payload: os.stat_result
    original: bytes
    offset: int
    replacement: bytes
    expansion: CheckpointReplacement | None = None

    @classmethod
    def capture(cls, relative: str, checkpoint: str, marker: os.stat_result, payload: os.stat_result,
                raw: bytes, status: LftpPgetStatus) -> ResumeGap | None:
        """Represent each missing range as an independent worker on a verified partial file."""
        if (os.name != "posix" or not hasattr(os, "O_NOFOLLOW") or not hasattr(os, "pwrite")
                or marker.st_nlink != 1 or payload.st_nlink != 1 or payload.st_size != status.total_size
                or not stat.S_ISREG(marker.st_mode) or not stat.S_ISREG(payload.st_mode)
                or status.base_only or not checkpoint.endswith(".lftp-pget-status")):
            return None
        match = _BASE.match(raw)
        if match is None or parse_lftp_pget_status_bytes(raw) != status:
            return None
        size, start, end = map(int, match.groups())
        gaps = _native_gaps(raw, match.end(), end)
        if not gaps:
            return None
        if start < end:
            # The first range may finish before the next worker establishes
            # its rate. Preserve it as a worker too, without widening any gap.
            if len(gaps) + 2 > MAX_LFTP_PGET_SEGMENTS:
                return None
            gaps.insert(0, (start, end))
            workers = "".join(f"{i}.pos={a}\n{i}.limit={b}\n" for i, (a, b) in enumerate(gaps, 1))
            moved = (f"size={size}\n0.pos=0\n0.limit=0\n" + workers).encode("ascii")
            if parse_lftp_pget_status_bytes(moved) != status:
                return None
            return cls(relative, checkpoint, marker, payload, raw, 0, b"",
                       CheckpointReplacement.for_map(checkpoint, raw, moved))
        if match[2] != match[3]:
            return None
        zero = b"0" * len(match[2])
        return cls(relative, checkpoint, marker, payload, raw, match.start(2), zero + b"\n0.limit=" + zero)

    def recover_preparation(self, candidates: set[str]) -> ResumeGap:
        if self.expansion is not None and self.expansion.path in candidates:
            pending = self.expansion.recover()
            if pending is not None:
                candidates.remove(pending.path)
                return replace(self, expansion=pending)
        return self

    def prepare(self) -> bool:
        """Run only on the admitted transfer worker. Never write the payload."""
        target = self.checkpoint.removesuffix(".lftp-pget-status")
        try:
            flags = os.O_RDWR | os.O_NONBLOCK | os.O_NOFOLLOW
            fd = os.open(self.checkpoint, flags)
            try:
                if (not same_file(self.marker, os.fstat(fd))
                        or os.pread(fd, len(self.original) + 1, 0) != self.original
                        or not same_file(self.payload, os.lstat(target))
                        or not same_file(self.marker, os.lstat(self.checkpoint))):
                    return False
                if self.expansion is not None:
                    return self.expansion.publish(self.checkpoint, fd, self.marker, self.payload)
                # One fixed-width write, position first. A short write can
                # only widen the reported gap. Refuse that submission.
                end = self.offset + len(self.replacement)
                expected = self.original[:self.offset] + self.replacement + self.original[end:]
                count = os.pwrite(fd, self.replacement, self.offset)
                return (count == len(self.replacement)
                        and os.pread(fd, len(expected) + 1, 0) == expected
                        and same_file(os.fstat(fd), os.lstat(self.checkpoint))
                        and same_file(self.payload, os.lstat(target)))
            finally:
                os.close(fd)
        except OSError:
            return False
