"""An index of past placement attempts. Only a fresh per-file check proves an outcome."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from concurrent.futures import Future
from contextlib import suppress
from dataclasses import dataclass
import os
import stat
from threading import Event, Thread
from time import monotonic
from types import MappingProxyType

from . import retirement_journal
from .placement_namespace import file_stamp


MarkerStamp = tuple[int, int, int, int, int, int]


class ChangedMarker(Exception):
    """The worker saw a different journal from the one it was asked to read."""


def marker_stamp(path: str) -> MarkerStamp | None:
    try:
        entry = os.lstat(path)
    except OSError:
        return None
    return file_stamp(entry) if stat.S_ISREG(entry.st_mode) else None


@dataclass(frozen=True)
class MarkerIndex:
    config: str
    markers: Mapping[str, MarkerStamp | None] | None

    @classmethod
    def read(cls, config: str) -> MarkerIndex:
        directory = os.path.dirname(os.path.abspath(config))
        try:
            names = retirement_journal.names(config)
            if names is not None:
                return cls(config, MappingProxyType({
                    name: marker_stamp(os.path.join(directory, name)) for name in names
                }))
        except Exception:
            pass
        return cls(config, None)


def _read(previous: MarkerIndex, result: Future[MarkerIndex], closed: Event, wake: Callable[[], None]) -> None:
    latest = MarkerIndex.read(previous.config)
    result.set_result(latest)
    if latest != previous and not closed.is_set():
        with suppress(Exception):
            wake()


class RetirementDirectory:
    """Seed before activating the controller, then refresh outside its update loop.

    Each candidate can request a newer inventory. Coalesce requests during a
    slow scan and never wake the model for an unchanged set of file identities.
    """

    def __init__(self, config: str, wake: Callable[[], None]):
        self._wake = wake
        self._closed = Event()
        self._pending: Future[MarkerIndex] | None = None
        self._again = False
        self._current = MarkerIndex.read(config)
        self._retry_at = 0.0

    def _request(self) -> None:
        if self._closed.is_set():
            return
        if self._pending is not None:
            self._again = True
            return
        self._pending = Future()
        try:
            Thread(target=_read, args=(self._current, self._pending, self._closed, self._wake),
                   name="SeedSyncJournalIndex", daemon=True).start()
        except (OSError, RuntimeError):
            self._pending.set_result(MarkerIndex(self._current.config, None))

    def refresh(self, config: str) -> MarkerIndex:
        if self._current.config != config:
            self._current = MarkerIndex(config, None)
        self._request()
        return self._current

    def take_changed(self) -> bool:
        if self._closed.is_set():
            return False
        if self._pending is None:
            if self._current.markers is None and monotonic() >= self._retry_at:
                self._request()
            return False
        if not self._pending.done():
            return False
        current = self._pending.result()
        self._pending = None
        changed = current.config == self._current.config and current != self._current
        if changed:
            self._current = current
        if self._current.markers is None:
            self._retry_at = monotonic() + 1
        if self._again:
            self._again = False
            self._request()
        return changed

    def close(self) -> None:
        self._closed.set()
