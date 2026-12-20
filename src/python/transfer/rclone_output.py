"""Drain the transfer child's combined output from launch through EOF."""

from __future__ import annotations

import subprocess
from threading import Event, Thread
from typing import IO


class TransferOutput:
    """Keep only the last few complete error lines. Never wait for pipe space in a poll."""

    LIMIT = 8192

    def __init__(self) -> None:
        self._done = Event()
        self._tail = b""

    @property
    def finished(self) -> bool:
        return self._done.is_set()

    def start(self, process: subprocess.Popen[bytes]) -> None:
        pipe = process.stdout
        assert pipe is not None
        try:
            Thread(target=self._drain, args=(pipe,), name="SeedSyncRcloneOutput", daemon=True).start()
        except RuntimeError as error:
            # There is no reader. A writer must never outlive a refused launch.
            pipe.close()
            process.kill()
            process.wait()
            raise OSError("rclone output reader unavailable") from error

    def _drain(self, pipe: IO[bytes]) -> None:
        tail = b""
        truncated = False
        try:
            with pipe:
                while data := pipe.read(self.LIMIT):
                    tail += data
                    if len(tail) > self.LIMIT:
                        truncated = True
                        tail = tail[-self.LIMIT:]
            # Do not expose a partial first line after dropping its context.
            self._tail = tail.partition(b"\n")[2] if truncated else tail
        except (OSError, ValueError):
            pass
        finally:
            self._done.set()

    def error(self) -> str:
        return self._tail.decode("utf-8", errors="replace").strip() or "rclone transfer failed"
