"""One coordinator's pending scan requests. No engine or controller calls under the lock."""

from threading import Lock


class ScanSchedule:
    def __init__(self) -> None:
        self.mutex = Lock()
        self.queue: dict[str | None, None] = {}
        self._priority: set[str] = set()

    def request(self, pair: str | None) -> str:
        with self.mutex:
            if None in self.queue:
                return "coalesced_full"
            if pair in self.queue:
                return "coalesced_pair"
            replacing = pair is None and bool(self.queue)
            if replacing:
                self.queue.clear()
            self.queue[pair] = None
            return "full_replaced" if replacing else "queued"

    def prioritize(self, pair: str, active: set[str] | None, *, successor: bool) -> str:
        with self.mutex:
            if not successor and active is not None and pair in active:
                return "coalesced_active"
            if pair in self._priority:
                return "coalesced_pending"
            self._priority.add(pair)
            return "queued"

    def take(self) -> tuple[set[str] | None, bool]:
        """A higher priority scan covers pending ordinary requests for those same pairs."""
        with self.mutex:
            priority = self._take_priority()
            if priority:
                for pair in priority:
                    self.queue.pop(pair, None)
                return priority, True
            return self._take_ordinary(), False

    def _take_priority(self) -> set[str]:
        pairs, self._priority = self._priority, set()
        return pairs

    def _take_ordinary(self) -> set[str] | None:
        requests, self.queue = self.queue, {}
        return {pair for pair in requests if pair is not None} or None

    def priority_pending(self, pair: str | None = None) -> bool:
        with self.mutex:
            return pair in self._priority if pair is not None else bool(self._priority)

    def empty(self) -> bool:
        with self.mutex:
            return not self.queue and not self._priority
