"""Committed marker values for concurrent readers of the controller state file."""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from threading import get_ident
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .controller_persist import ControllerPersist, FolderIntentWrite


@dataclass(frozen=True, slots=True)
class MarkerSnapshot:
    # Leaves are immutable scalars and tuples. Only the private containers
    # are copied. Conversion to the on-disk schema stays on the saving thread.
    downloaded: tuple[str, ...]
    timestamps: dict[str, float]
    extracted: tuple[str, ...]
    stopped: tuple[str, ...]
    failures: dict[str, int]
    placed: tuple[str, ...]
    resume: dict[str, tuple[int, int]]
    intents: dict[str, tuple[str, str]]
    floors: dict[str, tuple[int, int, int, int, int]]

    @classmethod
    def capture(cls, source: ControllerPersist) -> MarkerSnapshot:
        return cls(
            tuple(source.downloaded_file_names), source.downloaded_timestamps.copy(),
            tuple(source.extracted_file_names), tuple(source.stopped_file_names),
            source.move_failure_counts.copy(), tuple(source.final_move_succeeded_file_names),
            source.resume_source_identities.copy(), source.folder_resume_intents.copy(),
            source.display_progress_floors.copy(),
        )

    def with_receipts(self, receipts: tuple[FolderIntentWrite, ...]) -> MarkerSnapshot:
        if not receipts:
            return self
        intents, stopped = self.intents.copy(), set(self.stopped)
        for edit in receipts:
            edit.apply(intents, stopped)
        return replace(self, intents=intents, stopped=tuple(stopped))


@dataclass(slots=True, eq=False)
class Publication:
    """A distinct object on every boundary prevents an idle-to-idle race."""

    writer: int | None = None
    committed: MarkerSnapshot | None = None

    def include(self, edit: FolderIntentWrite) -> None:
        if self.committed is not None:
            self.committed = self.committed.with_receipts((edit,))


class MarkerViews:
    """One controller writer and short, independently serialized placement commits.

    Neither a save nor a new turn may take a snapshot from the middle of
    the other writer's update. Readers can use the preceding complete view.
    """

    def __init__(self) -> None:
        self.turn = Publication()
        self._edit = Publication()

    def read(self, source: ControllerPersist) -> MarkerSnapshot:
        thread = get_ident()
        while True:
            turn, edit = self.turn, self._edit
            if turn.writer != thread and turn.committed is not None:
                return turn.committed
            if edit.writer != thread and edit.committed is not None:
                return edit.committed
            snapshot = MarkerSnapshot.capture(source)
            if turn is self.turn and edit is self._edit:
                return snapshot

    @contextmanager
    def update(self, source: ControllerPersist) -> Generator[None, None, None]:
        if self.turn.writer is not None:
            raise RuntimeError("Concurrent controller updates")
        self.turn = Publication(get_ident(), self.read(source))
        try:
            yield
        finally:
            self.turn = Publication()

    @contextmanager
    def edit(self, source: ControllerPersist) -> Generator[None, None, None]:
        # Only the outer control transaction publishes a boundary. The
        # caller owns the reentrant lock for administrative edits.
        if self._edit.writer is not None or self.turn.writer == get_ident():
            yield
            return
        self._edit = Publication(get_ident(), self.read(source))
        try:
            yield
        finally:
            self._edit = Publication()

    def include(self, folder: FolderIntentWrite) -> None:
        self._edit.include(folder)
        self.turn.include(folder)
