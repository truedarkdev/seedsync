"""Resume the missing ranges of a verified LFTP checkpoint."""

from __future__ import annotations

from dataclasses import dataclass
import os
import re
import stat

from common.lftp_status import MAX_LFTP_PGET_SEGMENTS, LftpPgetStatus


# PGET 4.9 can reclaim the next worker from the completed base's end,
# rereading the prefix of that gap or even the entire tail. A completed
# base at zero has the same coverage and prevents this takeover.
_COMPLETED = re.compile(rb"size=([0-9]{1,19})\n0\.pos=([1-9][0-9]{0,18})\n0\.limit=\2\n")
_GAP = re.compile(rb"([1-9][0-9]{0,2})\.pos=([0-9]{1,19})\n\1\.limit=([0-9]{1,19})\n")


def _native_gaps(raw: bytes, offset: int, base: int, status: LftpPgetStatus) -> bool:
    """Require the exact ordered worker records LFTP can reload, with no empty worker."""
    missing = 0
    for index in range(1, MAX_LFTP_PGET_SEGMENTS):
        gap = _GAP.match(raw, offset)
        if not gap:
            return False
        worker, start, end = map(int, gap.groups())
        if worker != index or not base <= start < end <= status.total_size:
            return False
        missing += end - start
        offset, base = gap.end(), end
        if offset == len(raw):
            return status.total_size - missing == status.covered_size
    return False


def _same(before: os.stat_result, current: os.stat_result) -> bool:
    return (os.path.samestat(before, current) and before.st_ctime_ns == current.st_ctime_ns
            and before.st_mtime_ns == current.st_mtime_ns and before.st_size == current.st_size
            and current.st_nlink == 1 and stat.S_ISREG(current.st_mode))


@dataclass(frozen=True, repr=False)
class ResumeGap:
    relative: str
    checkpoint: str
    marker: os.stat_result
    payload: os.stat_result
    original: bytes
    offset: int
    replacement: bytes

    @classmethod
    def capture(cls, relative: str, checkpoint: str, marker: os.stat_result, payload: os.stat_result,
                raw: bytes, status: LftpPgetStatus) -> ResumeGap | None:
        """Only rewrite a completed base on a verified, full-length partial payload."""
        if (os.name != "posix" or not hasattr(os, "O_NOFOLLOW") or not hasattr(os, "pwrite")
                or marker.st_nlink != 1 or payload.st_nlink != 1 or payload.st_size != status.total_size
                or not stat.S_ISREG(marker.st_mode) or not stat.S_ISREG(payload.st_mode)
                or status.base_only or not checkpoint.endswith(".lftp-pget-status")):
            return None
        match = _COMPLETED.match(raw)
        if match is None or int(match[1]) != status.total_size:
            return None
        if not _native_gaps(raw, match.end(), int(match[2]), status):
            return None
        zero = b"0" * len(match[2])
        return cls(relative, checkpoint, marker, payload, raw, match.start(2), zero + b"\n0.limit=" + zero)

    def prepare(self) -> bool:
        """Run on the admitted transfer worker. Never replace or truncate a path."""
        target = self.checkpoint.removesuffix(".lftp-pget-status")
        try:
            flags = os.O_RDWR | os.O_NONBLOCK | os.O_NOFOLLOW
            fd = os.open(self.checkpoint, flags)
            try:
                if (not _same(self.marker, os.fstat(fd))
                        or os.pread(fd, len(self.original) + 1, 0) != self.original
                        or not _same(self.payload, os.lstat(target))
                        or not _same(self.marker, os.lstat(self.checkpoint))):
                    return False
                # One fixed-width write, position first. A short write can
                # only widen the reported gap. Refuse that submission.
                end = self.offset + len(self.replacement)
                expected = self.original[:self.offset] + self.replacement + self.original[end:]
                count = os.pwrite(fd, self.replacement, self.offset)
                return (count == len(self.replacement)
                        and os.pread(fd, len(expected) + 1, 0) == expected
                        and _same(os.fstat(fd), os.lstat(self.checkpoint))
                        and _same(self.payload, os.lstat(target)))
            finally:
                os.close(fd)
        except OSError:
            return False
