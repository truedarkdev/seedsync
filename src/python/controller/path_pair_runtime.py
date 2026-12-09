"""The roots and scanner owners that move together during a path-pair refresh."""

from __future__ import annotations

from dataclasses import dataclass
import posixpath
from typing import TYPE_CHECKING, Callable

from common import PathPair
from lftp import LftpJobStatus

if TYPE_CHECKING:
    from logging import LogRecord
    from multiprocessing.queues import Queue

    from model import ActiveProgressOverlay, Model
    from .bounded_render import _PositiveStatusRows
    from .controller import ActiveScannerRuntime, LocalScannerRuntime, RemoteScannerRuntime
    from .scan import ScannerProcess


@dataclass(frozen=True)
class PathPairRuntimePaths:
    path_pairs: dict[str, PathPair]
    staging_paths: dict[str, str]
    fallback_paths: tuple[str, str, str]

    def transfer_pairs(self) -> list[PathPair]:
        return [
            PathPair(
                remote_path=pair.remote_path,
                local_path=self.staging_paths[pair.id],
                name=pair.name,
                id=pair.id,
                enabled=pair.enabled,
                auto_queue=pair.auto_queue,
            )
            for pair in self.path_pairs.values()
        ]

    def scoped_roots(self, pair_id: str | None) -> tuple[str, str, str] | None:
        pair = self.path_pairs.get(pair_id) if pair_id is not None else None
        stage = self.staging_paths.get(pair_id) if pair_id is not None else None
        if pair is None or stage is None:
            return None
        return pair.local_path, pair.remote_path, stage


@dataclass(frozen=True)
class PathPairProgressHandoff:
    """Keep a published mirror's counters until the refreshed STATUS settles."""

    evidence: _PositiveStatusRows
    expires_ns: int
    overlays: dict[str, tuple[ActiveProgressOverlay, tuple[int, str]]]

    @classmethod
    def capture(
            cls, evidence: _PositiveStatusRows, expires_ns: int, model: Model,
            old: PathPairRuntimePaths, new: PathPairRuntimePaths,
    ) -> PathPairProgressHandoff:
        overlays = {}
        for status in evidence.statuses:
            roots = old.scoped_roots(status.path_pair_id)
            if roots is None or roots != new.scoped_roots(status.path_pair_id) or \
                    status.type is not LftpJobStatus.Type.MIRROR or status.state is not LftpJobStatus.State.RUNNING:
                continue
            _, remote, stage = roots
            size = status.total_transfer_state.size_local
            name, destination = status.name, status.local_path
            if type(size) is not int or size <= 0 or not status.remote_path or not destination or \
                    posixpath.basename(name) != name or \
                    posixpath.normpath(status.remote_path) != posixpath.normpath(posixpath.join(remote, name)):
                continue
            # LFTP appends the source basename to a destination ending in '/'.
            # The normal Queue command sends the Stage parent in that form.
            target = posixpath.join(destination, name) if destination.endswith("/") else destination
            if posixpath.normpath(target) != posixpath.normpath(posixpath.join(stage, name)):
                continue
            overlay = model.active_progress_overlay(status.file_id)
            if overlay is not None and type(overlay.transferred_size) is int and overlay.transferred_size > 0:
                overlays[status.file_id] = (overlay, (status.id, status.type.value))
        return cls(evidence, expires_ns, overlays)

    def current_owners(
            self, model: Model, statuses: list[LftpJobStatus], publication_epoch: int, now_ns: int,
            lifecycle_epoch_for: Callable[[str], int],
    ) -> dict[str, tuple[int, str]]:
        if (publication_epoch != self.evidence.publication_epoch + 1 or statuses is not self.evidence.statuses
                or not self.evidence.accepted_ns <= now_ns < self.expires_ns):
            return {}
        matches = model.matching_active_progress_overlays(
            self.overlays, lifecycle_epoch_for, continuing_mirror_file_ids=self.overlays.keys(),
        )
        return {file_id: self.overlays[file_id][1] for file_id in matches}


@dataclass(frozen=True)
class PathPairRuntime:
    paths: PathPairRuntimePaths
    active_scanner: ActiveScannerRuntime | None
    local_scanner: LocalScannerRuntime | None
    remote_scanner: RemoteScannerRuntime | None
    active_process: ScannerProcess | None
    local_process: ScannerProcess | None
    remote_process: ScannerProcess | None

    def _processes(self) -> tuple[ScannerProcess, ScannerProcess, ScannerProcess]:
        active, local, remote = self.active_process, self.local_process, self.remote_process
        if active is None or local is None or remote is None:
            raise RuntimeError("Path pair runtime does not have all scanner processes")
        return active, local, remote

    def set_mp_log_queue(self, queue: Queue[LogRecord], level: int) -> None:
        for process in self._processes():
            process.set_mp_log_queue(queue, level)

    def start(self) -> None:
        for process in self._processes():
            process.start()
