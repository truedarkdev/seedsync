"""Persist transfer recency without changing the order of custody and markers."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime
from typing import TYPE_CHECKING

from model import ModelFile

if TYPE_CHECKING:
    from .controller_persist import ControllerPersist


class DownloadHistory:
    def __init__(
            self, storage: Callable[[], ControllerPersist], publish: Callable[[dict[str, float]], None],
            retire_folder: Callable[[str], None],
    ) -> None:
        self._storage, self._publish, self._retire_folder = storage, publish, retire_folder
        self.clock = datetime.now

    @staticmethod
    def _timestamps(persist: ControllerPersist) -> dict[str, float]:
        if not isinstance(getattr(persist, "downloaded_timestamps", None), dict):
            persist.downloaded_timestamps = {}
        return persist.downloaded_timestamps

    def started(self, file_id: str) -> None:
        timestamp = self.clock().timestamp()
        timestamps = self._timestamps(self._storage())
        timestamps[file_id] = timestamp
        self._publish(timestamps)

    def backfill(self, file_id: str) -> None:
        timestamps = self._timestamps(self._storage())
        if file_id not in timestamps:
            timestamps[file_id] = self.clock().timestamp()

    def completed(self, file: ModelFile) -> None:
        self.complete_root(file.file_id, directory=file.is_dir)

    def complete_root(self, file_id: str, *, directory: bool = False) -> None:
        persist = self._storage()
        persist.display_progress_floors.pop(file_id, None)
        if directory:
            self._retire_folder(file_id)
        self.backfill(file_id)
        self._publish(persist.downloaded_timestamps)
