"""Per-child final placement backoff within one transfer lifecycle."""

from time import monotonic
from typing import Callable


class ChildPlacementRetries:
    """A failure count and its next eligible instant always retire together."""

    def __init__(self, delays: tuple[int, ...]) -> None:
        self._delays = delays
        self._failed: dict[str, tuple[int, float]] = {}

    def failures(self, file_id: str) -> int:
        return self._failed.get(file_id, (0, 0.0))[0]

    def failed(self, file_id: str) -> None:
        attempt = self.failures(file_id)
        if attempt <= len(self._delays):
            due = monotonic() + self._delays[attempt] if attempt < len(self._delays) else float("inf")
            self._failed[file_id] = attempt + 1, due

    def blocked(self, file_id: str) -> bool:
        record = self._failed.get(file_id)
        return record is not None and monotonic() < record[1]

    def terminal(self, file_id: str) -> bool:
        return self.failures(file_id) > len(self._delays)

    def discard(self, file_id: str) -> None:
        self._failed.pop(file_id, None)

    def invalidate(self, belongs: Callable[[str], bool]) -> None:
        for file_id in tuple(self._failed):
            if belongs(file_id):
                del self._failed[file_id]
