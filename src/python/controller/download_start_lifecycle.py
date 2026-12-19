"""Own download-start transitions and the listener set for each confirmation."""

from collections.abc import Callable, Iterable, Set
from dataclasses import dataclass
from datetime import datetime
from logging import Logger
from threading import Lock
from typing import Literal

from model.transfer import TransferStatus
from model import ModelError, ModelFile

from .file_event import FileEvent


DownloadStartState = Literal["eligible", "notified", "suppressed", "fresh_after_delete"]


@dataclass(frozen=True)
class DownloadStartLifecycleEntry:
    state: DownloadStartState
    path_pair_id: str | None
    transitioned_at: datetime


@dataclass(frozen=True)
class DownloadStartMetadataListener:
    notify: Callable[[FileEvent], None]


DownloadStartListener = Callable[[ModelFile], None] | DownloadStartMetadataListener


class DownloadStartLifecycle:
    def __init__(self) -> None:
        self._entries: dict[str, DownloadStartLifecycleEntry] = {}
        self._listeners: list[DownloadStartListener] = []
        self._lock = Lock()

    def add_listener(self, listener: DownloadStartListener) -> None:
        with self._lock:
            if listener not in self._listeners:
                self._listeners.append(listener)

    def remove_listener(self, listener: DownloadStartListener) -> None:
        with self._lock:
            if listener in self._listeners:
                self._listeners.remove(listener)

    def snapshot(self, file_id: str) -> DownloadStartLifecycleEntry | None:
        with self._lock:
            return self._entries.get(file_id)

    def _transition(self, file_id: str, state: DownloadStartState, path_pair_id: str | None) -> None:
        self._entries[file_id] = DownloadStartLifecycleEntry(state, path_pair_id, datetime.now())

    def arm(
            self, file_id: str, path_pair_id: str | None = None, *, is_resume: bool = False,
            previously_downloaded: bool = False,
    ) -> None:
        with self._lock:
            entry = self._entries.get(file_id)
            if entry is None and (is_resume or previously_downloaded):
                return
            if entry is not None and entry.state != "fresh_after_delete":
                return
            self._transition(file_id, "eligible", path_pair_id)

    def suppress(self, file_id: str) -> None:
        with self._lock:
            entry = self._entries.get(file_id)
            if entry is not None and entry.state == "eligible":
                self._transition(file_id, "suppressed", entry.path_pair_id)

    def restore_stop(self, file_id: str, previous: DownloadStartLifecycleEntry | None) -> None:
        if previous is not None:
            with self._lock:
                self._entries[file_id] = previous

    def rollback_queue(self, file_id: str, previous: DownloadStartLifecycleEntry | None) -> None:
        with self._lock:
            if previous is not None and previous.state != "eligible":
                self._entries[file_id] = previous
            else:
                self._entries.pop(file_id, None)

    def clear(self, file_id: str) -> None:
        with self._lock:
            self._entries.pop(file_id, None)

    def complete(self, file_id: str) -> None:
        with self._lock:
            entry = self._entries.get(file_id)
            if entry is not None and entry.state in ("notified", "suppressed"):
                self._entries.pop(file_id, None)

    def reset_after_local_delete(self, file_id: str, path_pair_id: str | None) -> None:
        with self._lock:
            self._transition(file_id, "fresh_after_delete", path_pair_id)

    def prune(
            self, scan_timestamp: datetime, scanned_path_pair_ids: Set[str | None],
            remote_file_ids: Set[str], protected_file_ids: Set[str],
    ) -> None:
        with self._lock:
            stale_ids = [
                file_id for file_id, entry in self._entries.items()
                if entry.path_pair_id in scanned_path_pair_ids
                and file_id not in remote_file_ids
                and file_id not in protected_file_ids
                and scan_timestamp >= entry.transitioned_at
            ]
            for file_id in stale_ids:
                self._entries.pop(file_id, None)

    def confirmation_candidates(
            self, running_file_ids: Iterable[str],
    ) -> tuple[tuple[DownloadStartListener, ...], tuple[tuple[str, DownloadStartLifecycleEntry], ...]]:
        """Capture eligible identities and the registration order for one status batch."""
        file_ids = dict.fromkeys(running_file_ids)
        with self._lock:
            return tuple(self._listeners), tuple(
                (file_id, entry) for file_id in file_ids
                if (entry := self._entries.get(file_id)) is not None and entry.state == "eligible"
            )

    def confirm(self, file_id: str, expected: DownloadStartLifecycleEntry) -> bool:
        with self._lock:
            if self._entries.get(file_id) is not expected or expected.state != "eligible":
                return False
            self._transition(file_id, "notified", expected.path_pair_id)
            return True


    def confirm_running(
            self, statuses: Iterable[TransferStatus], lookup: Callable[[str], ModelFile],
            record_start: Callable[[str], None], logger: Logger,
    ) -> None:
        # The caller serializes model state and recency under the existing
        # Persist and Work locks. Capture listener payloads before re-entry.
        listeners, candidates = self.confirmation_candidates(
            status.file_id for status in statuses if status.state == TransferStatus.State.RUNNING
        )
        needs_snapshot = any(not isinstance(listener, DownloadStartMetadataListener) for listener in listeners)
        needs_metadata = any(isinstance(listener, DownloadStartMetadataListener) for listener in listeners)
        notifications: list[tuple[FileEvent | None, ModelFile | None]] = []
        for file_id, entry in candidates:
            try:
                file = lookup(file_id)
            except ModelError:
                continue
            if not self.confirm(file_id, entry):
                continue
            record_start(file.file_id)
            if not listeners:
                continue
            metadata = FileEvent.capture(file) if needs_metadata else None
            snapshot = None
            if needs_snapshot:
                try:
                    snapshot = file.detached_snapshot()
                except Exception:
                    logger.warning("Download start listener snapshot failed", exc_info=True)
            notifications.append((metadata, snapshot))
        for metadata, snapshot in notifications:
            for listener in listeners:
                try:
                    if isinstance(listener, DownloadStartMetadataListener):
                        assert metadata is not None
                        listener.notify(metadata)
                    elif snapshot is not None:
                        listener(snapshot)
                except Exception:
                    logger.warning("Download start listener failed", exc_info=True)
