"""The roots and scanner owners that move together during a path-pair refresh."""

from __future__ import annotations

from dataclasses import dataclass
import logging
import os
import posixpath
import stat
from threading import Condition, Thread
import time
from typing import TYPE_CHECKING, Callable

from common import PathPair, PathPairError
from lftp import LftpJobStatus

if TYPE_CHECKING:
    from logging import LogRecord
    from multiprocessing.queues import Queue

    from model import ActiveProgressOverlay, Model
    from .bounded_render import _PositiveStatusRows
    from .controller import ActiveScannerRuntime, LocalScannerRuntime, RemoteScannerRuntime
    from .scan import ScannerProcess


def relocation_directory_identity(path: str) -> tuple[int, int] | None:
    result = os.stat(path)
    return (result.st_dev, result.st_ino) if stat.S_ISDIR(result.st_mode) else None


@dataclass(frozen=True)
class PathPairRelocation:
    """One enabled pair's same-directory proof at the time of reservation."""

    old_path: str
    new_path: str
    identity: tuple[int, int]

    @classmethod
    def prove(cls, existing: PathPair, updated: PathPair) -> PathPairRelocation | None:
        old_path, new_path = existing.local_path, updated.local_path
        if not existing.enabled or old_path == new_path:
            return None
        try:
            identity = relocation_directory_identity(old_path)
            if identity is not None and relocation_directory_identity(new_path) == identity:
                return cls(old_path, new_path, identity)
        except OSError:
            pass
        raise PathPairError(
            "Enabled path pair local-path relocation requires existing old and new directories that resolve to the same directory"
        )

    def verify_activation(self, pair: PathPair | None) -> None:
        if pair is None or pair.local_path not in (self.old_path, self.new_path):
            raise PathPairError("Path pair relocation activation no longer matches its reserved path")
        try:
            # Compensation restores the exact old directory even if the
            # rejected new alias can no longer be resolved.
            if (relocation_directory_identity(self.old_path) != self.identity
                    or pair.local_path == self.new_path and
                    relocation_directory_identity(self.new_path) != self.identity):
                raise PathPairError("Path pair relocation directory identity changed before activation")
        except OSError as exc:
            raise PathPairError("Path pair relocation directory identity could not be re-verified: {}".format(exc))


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


@dataclass(eq=False)
class _RetiredScanner:
    process: ScannerProcess
    active: bool
    terminate_sent: bool = False


@dataclass
class _ScannerDrain:
    scanners: list[_RetiredScanner]
    active_scanner: ActiveScannerRuntime | None


class RetiredPathPairScanners:
    """Own one replaced scanner bundle until its detached drain completes."""

    def __init__(
            self, settle: Callable[[ScannerProcess], bool],
            close_active: Callable[[ActiveScannerRuntime], None],
            wake: Callable[[], None], logger: logging.Logger,
    ) -> None:
        self._settle = settle
        self._close_active = close_active
        self._wake = wake
        self._logger = logger
        self._condition = Condition()
        self._pending: _ScannerDrain | None = None
        self._closing = False
        self._thread = Thread(target=self._run, name="seedsync-scanner-retirement", daemon=True)
        self._thread.start()

    def available(self) -> bool:
        with self._condition:
            return self._pending is None and not self._closing

    def retire(self, runtime: PathPairRuntime) -> None:
        scanners = [
            _RetiredScanner(process, active)
            for process, active in ((runtime.active_process, True), (runtime.local_process, False),
                                    (runtime.remote_process, False))
            if process is not None
        ]
        with self._condition:
            if self._pending is not None or self._closing:
                raise RuntimeError("Retired path pair scanner slot is unavailable")
            self._pending = _ScannerDrain(scanners, runtime.active_scanner)
            self._condition.notify()

    def _advance(self, pending: _ScannerDrain) -> bool:
        failed = False
        for scanner in tuple(pending.scanners):
            try:
                # Signal each exact scanner once. A failed join can retry
                # without repeating other scanners' successful closures.
                if not scanner.terminate_sent:
                    if scanner.process.pid is not None:
                        scanner.process.terminate()
                    scanner.terminate_sent = True
                if self._settle(scanner.process):
                    pending.scanners.remove(scanner)
            except Exception:
                failed = True
                self._logger.exception("Could not settle a retired path pair scanner")
        if pending.active_scanner is not None and not any(scanner.active for scanner in pending.scanners):
            self._close_active(pending.active_scanner)
            pending.active_scanner = None
        return failed

    def _run(self) -> None:
        while True:
            with self._condition:
                self._condition.wait_for(lambda: self._pending is not None or self._closing)
                pending = self._pending
            if pending is None:
                return
            try:
                failed = self._advance(pending)
            except Exception:
                failed = True
                self._logger.exception("Could not drain retired path pair scanners")
            if pending.scanners or pending.active_scanner is not None:
                time.sleep(0.25 if failed else 0.05)
                continue
            with self._condition:
                self._pending = None
            self._wake()

    def close(self, timeout: float) -> None:
        with self._condition:
            self._closing = True
            self._condition.notify()
        self._thread.join(timeout)
        if self._thread.is_alive():
            self._logger.warning("Retired path pair scanners are still draining after controller shutdown")
