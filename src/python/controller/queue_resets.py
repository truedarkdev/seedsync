"""Reset a previous transfer's journal without occupying the controller or the PTY."""

from __future__ import annotations

from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from typing import Callable

from model import ModelFile

from . import placement_publication, retirement_journal
from .placement_commands import ScopedOwnerOverlap
from .placement_paths import PlacementPaths
from .storage_geometry import resolve_placement_paths


@dataclass(frozen=True)
class JournalReset:
    roots: tuple[str, str]
    config: str | None
    remote: str | None
    name: str
    key: str

    @classmethod
    def capture(cls, paths: PlacementPaths, file: ModelFile) -> JournalReset | None:
        roots = paths.roots(file.full_path, file.path_pair_id)
        if roots is None:
            return None
        return cls(roots, paths.config, paths.remote(file.path_pair_id), file.full_path, file.file_id)

    def run(self, current: Callable[[], bool]) -> None:
        resolved = resolve_placement_paths(*self.roots, self.name, legacy_lookup=True)
        if resolved is not None:
            path, context = retirement_journal.placement_journal(
                self.config, self.key, self.remote, resolved[2], resolved[3], resolved[:2],
            )
            retirement_journal.reset_settled(path, context, placement_publication.sync_directory_if_supported,
                                              current=current)


@dataclass(frozen=True)
class _Pending:
    future: Future[None]
    current: Callable[[], bool]
    finish: Callable[[bool], None]


class QueueResets:
    """Only the controller changes claims, publishes the lifecycle and delivers replies."""

    def __init__(self, wake: Callable[[], None]):
        self.pending: dict[str, _Pending] = {}
        self._wake = wake
        self._pool = ThreadPoolExecutor(max_workers=4, thread_name_prefix="seedsync-queue-journal")

    def overlaps(self, path: str, pair: str | None) -> bool:
        keys = tuple(self.pending)
        return bool(keys) and any(map(ScopedOwnerOverlap(pair, (path,), include_unscoped=True), keys))

    def submit(self, check: JournalReset, current: Callable[[], bool], finish: Callable[[bool], None]) -> None:
        if check.key in self.pending:
            raise RuntimeError("Duplicate Queue journal reset")
        try:
            future = self._pool.submit(check.run, current)
        except RuntimeError:
            finish(False)
            return
        self.pending[check.key] = _Pending(future, current, finish)
        future.add_done_callback(lambda _: self._wake())

    def settle(self) -> None:
        for key, request in tuple(self.pending.items()):
            if request.future.done():
                del self.pending[key]
                request.finish(request.future.exception() is None and request.current())

    def close(self) -> None:
        # A submitted job owns its reset even if shutdown immediately follows.
        self._pool.shutdown(wait=True)
        self.settle()
