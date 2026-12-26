"""Install a longer PGET resume map without exposing a partial write to the engine."""

from __future__ import annotations

from dataclasses import dataclass, replace
import hashlib
import os
import stat


def same_file(before: os.stat_result, current: os.stat_result) -> bool:
    return (os.path.samestat(before, current) and before.st_ctime_ns == current.st_ctime_ns
            and before.st_mtime_ns == current.st_mtime_ns and before.st_size == current.st_size
            and current.st_nlink == 1 and stat.S_ISREG(current.st_mode))


@dataclass(frozen=True, repr=False)
class CheckpointReplacement:
    path: str
    content: bytes
    interrupted: os.stat_result | None = None

    @classmethod
    def for_map(cls, checkpoint: str, original: bytes, content: bytes) -> CheckpointReplacement:
        parent, name = os.path.split(checkpoint)
        key = hashlib.sha256(os.fsencode(name) + b"\0" + original).hexdigest()
        return cls(os.path.join(parent, ".seedsync-resume-" + key + ".lftp-pget-status"), content)

    def _matches_prefix(self, fd: int, expected: os.stat_result) -> bool:
        return (expected.st_uid == os.geteuid() and expected.st_size <= len(self.content)
                and same_file(expected, os.fstat(fd))
                and os.pread(fd, len(self.content) + 1, 0) == self.content[:expected.st_size]
                and same_file(expected, os.lstat(self.path)))

    def recover(self) -> CheckpointReplacement | None:
        """A previous shutdown can leave a private file before the atomic rename."""
        fd = os.open(self.path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
        try:
            expected = os.fstat(fd)
            if self._matches_prefix(fd, expected):
                return replace(self, interrupted=expected)
            return None
        finally:
            os.close(fd)

    def publish(self, checkpoint: str, marker_fd: int, marker: os.stat_result, payload: os.stat_result) -> bool:
        parent, name = os.path.split(checkpoint)
        directory = os.open(parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            temp = os.path.basename(self.path)
            flags = os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK
            if self.interrupted is None:
                flags |= os.O_CREAT | os.O_EXCL
            fd = os.open(temp, flags, 0o600, dir_fd=directory)
            try:
                if self.interrupted is not None and not self._matches_prefix(fd, self.interrupted):
                    return False
                if os.write(fd, self.content) != len(self.content):
                    return False
                os.fchmod(fd, marker.st_mode & 0o777)
                os.fsync(fd)
                prepared = os.fstat(fd)
                target = checkpoint.removesuffix(".lftp-pget-status")
                if (os.pread(fd, len(self.content) + 1, 0) != self.content
                        or not same_file(prepared, os.lstat(temp, dir_fd=directory))
                        or not os.path.samestat(os.fstat(directory), os.lstat(parent))
                        or not same_file(payload, os.lstat(target))
                        or not same_file(marker, os.fstat(marker_fd))
                        or not same_file(marker, os.lstat(name, dir_fd=directory))):
                    return False
                os.replace(temp, name, src_dir_fd=directory, dst_dir_fd=directory)
                os.fsync(directory)
                return (same_file(os.fstat(fd), os.lstat(checkpoint))
                        and os.pread(fd, len(self.content) + 1, 0) == self.content
                        and same_file(payload, os.lstat(target)))
            finally:
                try:
                    if self.interrupted is None:
                        self._discard_temp(directory, temp, fd)
                finally:
                    os.close(fd)
        finally:
            os.close(directory)

    @staticmethod
    def _discard_temp(directory: int, name: str, fd: int) -> None:
        try:
            if os.path.samestat(os.fstat(fd), os.lstat(name, dir_fd=directory)):
                os.unlink(name, dir_fd=directory)
        except FileNotFoundError:
            pass
