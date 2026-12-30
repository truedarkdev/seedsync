"""One coordinator's pending scan requests. No engine or controller calls under the lock."""

from collections.abc import Callable, MutableSequence, Sequence
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from contextlib import suppress
from multiprocessing import get_context
from threading import Lock
from time import monotonic
from typing import TypeVar, cast

_Engine = TypeVar("_Engine")
_Result = TypeVar("_Result")
SCAN_CALLERS = frozenset({
    "path_pair_refresh", "debug_full_scan", "priority_fallback", "final_move", "queue_rescan", "delete_local",
    "manual_move_retry", "transfer_retirement", "failed_completion_move", "auto_purge", "startup_recovery",
})


class SupersededPlacement(Exception):
    """The queued replacement must rebuild a manifest invalidated by placement."""


class StartupOrder:
    """One generation's hints. A late preference changes order only, never scan coverage."""

    def __init__(self, pairs: frozenset[str]) -> None:
        self._indices = {pair: index for index, pair in enumerate(sorted(pairs))}
        # Each byte changes only from zero to one. No shared lock can be left
        # behind by an interrupted worker. A reader racing a hint can simply
        # choose the next ordinary pair, with the same authority and scope.
        self._flags = cast(MutableSequence[int], get_context("spawn").RawArray("B", len(pairs)))

    def prefer(self, pair: str) -> None:
        self._flags[self._indices[pair]] = 1

    def selected(self, pair: str | None) -> bool:
        return pair is not None and pair in self._indices and bool(self._flags[self._indices[pair]])


class ScanSchedule:
    # Give a completed local result a turn to reach the builder on rapid scans.
    COMPLETION_WINDOW_MS = 600
    MAX_PENDING_FOLDERS = 32
    MAX_RECOVERY_ROOTS = 32

    def __init__(self, coordinator: "ScanSchedule | None" = None) -> None:
        self.mutex = Lock()
        self.queue: dict[str | None, str] = {}
        self._admitted_callers: dict[str | None, str] = {}
        self._priority: set[str] = set()
        # Selected readers own their own visit order, but share the local
        # coordinator's placement notifications and follow-up requests.
        self._coordinator = coordinator
        self._generation: int | None = None
        self._readers: dict[int, tuple[set[str] | None, set[tuple[str, str]]]] = {}
        self._waiting_roots: dict[str | None, set[str]] = {}
        self._first_roots: dict[str | None, set[str]] = {}
        self._waiting_folders: dict[str, set[str]] = {}
        self._recovery_roots: dict[str, set[str]] = {}
        self._settling: dict[str | None, set[str]] = {}
        self._completion_until: dict[str, float] = {}

    def allow_completion(self, pair: str) -> None:
        """Coalesce redundant periodic scans until the next admission or a short deadline."""
        with self.mutex:
            # Repeated progress turns cannot renew a deadline.
            self._completion_until.setdefault(pair, monotonic() + self.COMPLETION_WINDOW_MS / 1000)

    def delivered(self, targets: set[str] | None) -> None:
        """A scan can outlast the handoff window. Count it from delivery once."""
        with self.mutex:
            if self._completion_until:
                until = monotonic() + self.COMPLETION_WINDOW_MS / 1000
                for pair in self._completion_until:
                    if targets is None or pair in targets:
                        self._completion_until[pair] = until

    def prefer_roots(self, pair: str, names: frozenset[str]) -> None:
        """Attach hints to the next covering scan without changing its scope."""
        with self.mutex:
            self._waiting_roots.setdefault(pair, set()).update(names)

    def prefer_pending_folder(self, pair: str, name: str) -> None:
        """A bounded secondary preference, never a request for another scan."""
        with self.mutex:
            folders = self._waiting_folders.setdefault(pair, set())
            if len(folders) < self.MAX_PENDING_FOLDERS:
                folders.add(name)

    def prefer_queued_recovery(self, pair: str, roots: tuple[str, ...]) -> None:
        """A queued recovery may overtake the retirement reader before placement."""
        with self.mutex:
            if self.queue.get(pair) == "failed_completion_move":
                waiting = self._recovery_roots.setdefault(pair, set())
                for root in roots[:self.MAX_RECOVERY_ROOTS]:
                    if len(waiting) >= self.MAX_RECOVERY_ROOTS:
                        break
                    waiting.add(root)

    def next_delay(self, configured: frozenset[str | None] | None, cadence: float) -> float:
        """Wait only until the first pair is due. Explicit requests always wake the scanner."""
        with self.mutex:
            if self.queue or self._priority:
                return 0.
            if not self._completion_until or not configured or None in configured:
                return cadence
            earliest = min(self._completion_until.get(pair, 0.) for pair in configured if pair is not None)
            return max(cadence, earliest - monotonic())

    def request(self, pair: str | None, *, first: tuple[str, ...] = (), caller: str = "unspecified") -> str:
        with self.mutex:
            if first:
                self._waiting_roots.setdefault(pair, set()).update(first)
            if None in self.queue:
                return "coalesced_full"
            if pair in self.queue:
                return "coalesced_pair"
            replacing = pair is None and bool(self.queue)
            if replacing:
                self.queue.clear()
            self.queue[pair] = caller if type(caller) is str and caller in SCAN_CALLERS else "unspecified"
            return "full_replaced" if replacing else "queued"

    def prioritize(self, pair: str, active: set[str] | None, *, successor: bool) -> str:
        with self.mutex:
            if not successor and active is not None and pair in active:
                return "coalesced_active"
            if pair in self._priority:
                return "coalesced_pending"
            self._priority.add(pair)
            return "queued"

    def take(self, configured: frozenset[str | None] | None = None) -> tuple[set[str] | None, bool]:
        """A higher priority scan covers pending ordinary requests for those same pairs."""
        with self.mutex:
            priority = self._take_priority()
            if priority:
                for pair in priority:
                    self.queue.pop(pair, None)
            periodic = not priority and not self.queue
            # Retain only the request that admitted this scan. Coalesced
            # requests can add hints but do not replace its caller.
            self._admitted_callers = ({pair: "priority" for pair in priority} if priority else self.queue)
            targets = priority or self._take_ordinary()
            if self._completion_until:
                now = monotonic()
                # A new periodic manifest revokes the previous root proof.
                # Give the selected retirement scan time to reach the writer
                # while continuing every other pair. Explicit requests win.
                if periodic and configured and None not in configured:
                    others = {pair for pair in configured if pair is not None
                              and self._completion_until.get(pair, 0) <= now}
                    if others and len(others) < len(configured):
                        targets = others
                if targets is None:
                    self._completion_until.clear()
                else:
                    for pair in targets:
                        self._completion_until.pop(pair, None)
            # Detach each preference with the scan that actually covers it.
            # A request arriving mid-scan belongs to the next generation.
            pairs = targets if targets is not None else set(self._waiting_roots)
            self._first_roots = {pair: self._waiting_roots.pop(pair) for pair in pairs
                                 if pair in self._waiting_roots}
            folders = targets if targets is not None else set(self._waiting_folders)
            self._settling = {pair: self._waiting_folders.pop(pair) for pair in folders
                              if pair in self._waiting_folders}
            # A full replacement or priority admission consumes the request
            # without inheriting its preferences. Explicit roots always win.
            if targets is None:
                self._recovery_roots.clear()
            else:
                for pair in targets:
                    recovery = self._recovery_roots.pop(pair, None)
                    if recovery and self._admitted_callers.get(pair) == "failed_completion_move":
                        self._settling.setdefault(pair, set()).update(recovery)
            return targets, bool(priority)

    def visit_order(self, pair: str | None, names: list[str]) -> list[str]:
        """Only reorder names in the manifest. A hint can never supply a path."""
        first = self._first_roots.get(pair)
        settling = self._settling.get(pair)
        if settling:
            def rank(name: str) -> int:
                if first and name in first:
                    return 0
                return 1 if name in settling else 2

            return sorted(names, key=rank)
        return sorted(names, key=lambda name: name not in first) if first else names

    def admitted_caller(self, pair: str | None) -> str:
        return self._admitted_callers.get(pair, self._admitted_callers.get(None, "periodic"))

    def visit_origin(self, pair: str | None, name: str) -> tuple[str, bool]:
        caller = self.admitted_caller(pair)
        return caller, name in self._first_roots.get(pair, ()) or name in self._settling.get(pair, ())

    def _take_priority(self) -> set[str]:
        pairs, self._priority = self._priority, set()
        return pairs

    def _take_ordinary(self) -> set[str] | None:
        requests, self.queue = self.queue, {}
        return {pair for pair in requests if pair is not None} or None

    def track_placement_scan(self, generation: int | None, pairs: set[str] | None = None) -> None:
        owner = self._coordinator or self
        with owner.mutex:
            if self._generation is not None:
                owner._readers.pop(self._generation, None)
            self._generation = generation
            if generation is not None:
                owner._readers[generation] = pairs, set()

    def committed_move(self, pair: str, generation: int | None, root: str) -> None:
        with self.mutex:
            for current, (pairs, moved) in self._readers.items():
                if (generation is None or current <= generation) and (pairs is None or pair in pairs):
                    moved.add((pair, root))

    def check_staging_visit(self, pair: str, root: str) -> None:
        owner = self._coordinator or self
        with owner.mutex:
            reader = owner._readers.get(self._generation) if self._generation is not None else None
            if reader is None or (pair, root) not in reader[1]:
                return
            # A committed move may have coalesced with another caller, or its
            # normal request may not have arrived yet. This receipt expires
            # with this reader, so the replacement cannot repeat it.
            if None not in owner.queue and pair not in owner._priority:
                owner.queue.setdefault(pair, "final_move")
            raise SupersededPlacement

    def final_move_pending(self, pair: str) -> bool:
        with self.mutex:
            return self.queue.get(pair) == "final_move"

    def priority_pending(self, pair: str | None = None) -> bool:
        with self.mutex:
            return pair in self._priority if pair is not None else bool(self._priority)

    def select_waiting(self, pairs: Sequence[str | None], remaining: list[int]) -> int | None:
        """Prefer a waiting pair in a running batch. Its required successor stays queued."""
        with self.mutex:
            return next((index for index in remaining if pairs[index] in self._priority), None)

    def empty(self) -> bool:
        with self.mutex:
            return not self.queue and not self._priority


def run_bounded(
        scanners: Sequence[_Engine], scan: Callable[[_Engine], _Result], name: str, *,
        priority: Callable[[list[int]], int | None] | None = None,
        on_priority: Callable[[], None] | None = None, reserve_local_slot: bool = False,
) -> list[_Result]:
    """Maintain four ordinary slots and optionally reserve a fifth for selected local work."""
    if not scanners:
        return []
    ordinary = min(4, len(scanners))
    capacity = min(ordinary + int(reserve_local_slot), len(scanners))
    pending: dict[Future[_Result], int] = {}
    completed: dict[int, _Result] = {}
    remaining = list(range(len(scanners)))
    with ThreadPoolExecutor(max_workers=capacity, thread_name_prefix=name) as pool:
        while remaining or pending:
            while remaining and len(pending) < capacity:
                selected = priority(remaining) if priority is not None else None
                if selected is None and len(pending) >= ordinary:
                    break
                index = selected if selected is not None else remaining[0]
                remaining.remove(index)
                pending[pool.submit(scan, scanners[index])] = index
                if selected is not None and on_priority is not None:
                    with suppress(Exception):
                        on_priority()
            timeout = 0.05 if priority is not None and remaining and len(pending) < capacity else None
            done, _ = wait(tuple(pending), timeout=timeout, return_when=FIRST_COMPLETED)
            try:
                for future in done:
                    completed[pending.pop(future)] = future.result()
            except Exception:
                for future in pending:
                    future.cancel()
                raise
    return [completed[index] for index in range(len(scanners))]
