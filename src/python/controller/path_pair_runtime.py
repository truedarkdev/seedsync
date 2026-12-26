"""The roots and scanner owners that move together during a path-pair refresh."""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import hashlib
import logging
import os
import posixpath
import stat
import tempfile
from threading import Condition, Thread
import time
from typing import TYPE_CHECKING, Callable, Iterable, Iterator, Sequence

from common import Config, Context, PathPair, PathPairError
from model.transfer import TransferKind, TransferStatus

from .errors import ControllerError
from .scan import (
    ActiveScanner, IScanner, LocalScanner, MultiPathActiveScanner, MultiPathLocalScanner, MultiPathRemoteScanner,
    RemoteScanLease, RemoteScanner,
)
from .scan.scanner_process import ScannerProcess, force_scan_with_caller, has_started_worker
from .startup_config import require_runtime_bool, require_runtime_int, require_runtime_path

if TYPE_CHECKING:
    from logging import LogRecord
    from multiprocessing.queues import Queue

    from model import ActiveProgressOverlay, Model
    from .lftp_status_intake import PositiveStatusRows
    from common.performance_diagnostics import PerformanceDiagnosticsCollector


ActiveScannerRuntime = ActiveScanner | MultiPathActiveScanner
LocalScannerRuntime = LocalScanner | MultiPathLocalScanner
RemoteScannerRuntime = RemoteScanner | MultiPathRemoteScanner


def fallback_runtime_paths(pairs: Sequence[PathPair], legacy: tuple[object, object]) -> tuple[str, str]:
    local, remote = (pairs[0].local_path, pairs[0].remote_path) if pairs else legacy
    return require_runtime_path(local, "Lftp.local_path"), require_runtime_path(remote, "Lftp.remote_path")


def staging_path(local: str, configured: str | None = None) -> str:
    return configured or os.path.join(local, "incomplete")


def pair_staging_path(pair: PathPair, shared_root: str | None) -> str:
    if shared_root is None:
        return staging_path(pair.local_path)
    # The stable encoding also keeps imported IDs with separators inside Stage.
    return os.path.join(shared_root, hashlib.sha256(pair.id.encode("utf-8")).hexdigest()[:16])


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

    @classmethod
    def resolve(
            cls, pairs: Sequence[PathPair], legacy: tuple[object, object],
            configured_stage: str | None, shared_pair_stage: str | None,
    ) -> PathPairRuntimePaths:
        local, remote = fallback_runtime_paths(pairs, legacy)
        return cls({pair.id: pair for pair in pairs},
                   {pair.id: pair_staging_path(pair, shared_pair_stage) for pair in pairs},
                   (local, remote, staging_path(local, configured_stage)))

    def model_roots(self) -> tuple[dict[str | None, str], dict[str | None, str]]:
        local, _, stage = self.fallback_paths
        final_roots: dict[str | None, str] = {None: local}
        stage_roots: dict[str | None, str] = {None: stage}
        for pair_id, pair in self.path_pairs.items():
            final_roots[pair_id] = pair.local_path
            stage_roots[pair_id] = self.staging_paths.get(pair_id, stage)
        return final_roots, stage_roots

    def preflight(self, config: Config.Controller) -> None:
        """Create permitted storage roots, then probe each distinct root for writes."""
        local, _, stage = self.fallback_paths
        roots = [(local, "legacy local root", False), (stage, "legacy staging root", True)]
        if self.path_pairs:
            roots = [(root, f"path pair '{pair.name}' {label} root", create)
                     for pair in self.path_pairs.values()
                     for root, label, create in ((pair.local_path, "local", False),
                                                  (self.staging_paths[pair.id], "staging", True))]
        if config.use_local_path_as_extract_path is False:
            roots.append((require_runtime_path(config.extract_path, "Controller.extract_path"),
                          "explicit extraction root", True))
        unique: dict[str, tuple[str, str, bool]] = {}
        for root, label, create in roots:
            key = os.path.normcase(os.path.abspath(root))
            original, description, existing_create = unique.get(key, (root, label, False))
            unique[key] = original, description, existing_create or create
        for root, _, create in unique.values():
            if create:
                try:
                    os.makedirs(root, exist_ok=True)
                except OSError as exc:
                    raise ControllerError(f"Required runtime storage root '{root}' is not creatable: {exc}") from exc
        for root, label, _ in unique.values():
            probe = None
            try:
                descriptor, probe = tempfile.mkstemp(prefix=".seedsync_write_test.", dir=root)
                os.close(descriptor)
                os.unlink(probe)
                probe = None
            except OSError as exc:
                raise ControllerError(f"Required runtime storage root '{root}' ({label}) is not writable: {exc}") from exc
            finally:
                if probe is not None:
                    try:
                        os.unlink(probe)
                    except OSError:
                        pass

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

    evidence: PositiveStatusRows
    expires_ns: int
    overlays: dict[str, tuple[ActiveProgressOverlay, tuple[int, str]]]

    @classmethod
    def capture(
            cls, evidence: PositiveStatusRows, expires_ns: int, model: Model,
            old: PathPairRuntimePaths, new: PathPairRuntimePaths,
    ) -> PathPairProgressHandoff:
        overlays = {}
        for status in evidence.statuses:
            roots = old.scoped_roots(status.path_pair_id)
            if roots is None or roots != new.scoped_roots(status.path_pair_id) or \
                    status.type is not TransferKind.FOLDER_WORK or status.state is not TransferStatus.State.RUNNING:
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
            self, model: Model, statuses: list[TransferStatus], publication_epoch: int, now_ns: int,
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

    def prime(self, active_files: list[tuple[str, str | None, str | None]]) -> None:
        active, local, remote = self._processes()
        assert self.active_scanner is not None
        set_active_scanner_files(self.active_scanner, active_files)
        active.force_scan()
        force_scan_with_caller(local, caller="path_pair_refresh")
        remote.force_scan()


def set_active_scanner_files(
        scanner: ActiveScannerRuntime, active_files: list[tuple[str, str | None, str | None]],
) -> None:
    if isinstance(scanner, MultiPathActiveScanner):
        scanner.set_active_files(active_files)
    else:
        scanner.set_active_files([name for name, _, _ in active_files])


def build_active_scanner(paths: PathPairRuntimePaths, use_temp_file: bool) -> ActiveScannerRuntime:
    if paths.path_pairs:
        return MultiPathActiveScanner(paths.staging_paths, use_temp_file=use_temp_file)
    return ActiveScanner(paths.fallback_paths[2], use_temp_file=use_temp_file)


def build_local_scanner(
        paths: PathPairRuntimePaths, config: Config.Controller, use_temp_file: bool,
        diagnostics: PerformanceDiagnosticsCollector | None,
) -> LocalScannerRuntime:
    managed_extract = require_runtime_bool(config.managed_extract_folders_enabled,
                                           "Controller.managed_extract_folders_enabled")

    def build(local: str, stage: str, pair: PathPair | None = None) -> LocalScanner:
        return LocalScanner(local_path=local, staging_path=stage, use_temp_file=use_temp_file,
                            managed_extract_folders_enabled=managed_extract, performance_diagnostics=diagnostics,
                            path_pair_id=pair.id if pair else None, path_pair_name=pair.name if pair else None)

    if paths.path_pairs:
        return MultiPathLocalScanner([build(pair.local_path, paths.staging_paths[pair.id], pair)
                                     for pair in paths.path_pairs.values()], performance_diagnostics=diagnostics)
    local, _, stage = paths.fallback_paths
    return build(local, stage)


def build_remote_scanner(
        paths: PathPairRuntimePaths, context: Context, password: str | None, lease: RemoteScanLease | None,
) -> RemoteScannerRuntime:
    config = context.config.lftp
    diagnostics = getattr(context, "performance_diagnostics", None)
    address = require_runtime_path(config.remote_address, "Lftp.remote_address")
    username = require_runtime_path(config.remote_username, "Lftp.remote_username")
    port = require_runtime_int(config.remote_port, "Lftp.remote_port")
    local_scanfs = require_runtime_path(context.args.local_path_to_scanfs, "Args.local_path_to_scanfs")
    remote_scanfs = require_runtime_path(config.remote_path_to_scan_script, "Lftp.remote_path_to_scan_script")
    python = getattr(config, "remote_python_path", None)
    lease_options = {} if lease is None else {"remote_scan_lease": lease}

    def build(remote: str, pair: PathPair | None = None) -> RemoteScanner:
        return RemoteScanner(
            remote_address=address, remote_username=username, remote_password=password, remote_port=port,
            remote_path_to_scan=remote, local_path_to_scan_script=local_scanfs, remote_path_to_scan_script=remote_scanfs,
            remote_python_path=python if isinstance(python, str) else None, performance_diagnostics=diagnostics,
            path_pair_id=pair.id if pair else None, path_pair_name=pair.name if pair else None, **lease_options,
        )

    if paths.path_pairs:
        return MultiPathRemoteScanner([build(pair.remote_path, pair) for pair in paths.path_pairs.values()],
                                      performance_diagnostics=diagnostics)
    return build(paths.fallback_paths[1])


@contextmanager
def prepare_path_pair_runtime(
        paths: PathPairRuntimePaths, context: Context, password: str | None, lease: RemoteScanLease | None,
        wake: Callable[[], None], *, retirement: RetiredPathPairScanners | None = None,
) -> Iterator[PathPairRuntime]:
    """Own every allocated process until the caller completes activation."""
    config = context.config
    diagnostics = getattr(context, "performance_diagnostics", None)
    use_temp_file = require_runtime_bool(config.lftp.use_temp_file, "Lftp.use_temp_file")
    active = build_active_scanner(paths, use_temp_file)
    local = build_local_scanner(paths, config.controller, use_temp_file, diagnostics)
    remote = build_remote_scanner(paths, context, password, lease)

    allocated: list[ScannerProcess] = []

    def process(role: str, scanner: IScanner, interval: str, *, recycle: bool = False) -> ScannerProcess:
        result = ScannerProcess(
            scanner=scanner, interval_in_ms=require_runtime_int(getattr(config.controller, interval), f"Controller.{interval}"),
            verbose=role != "active", recycle_scan_worker=recycle, source=role,
            breadcrumb_trace=context.breadcrumb_trace.create_emitter(), result_available_callback=wake,
            performance_diagnostics=diagnostics if recycle else None,
        )
        allocated.append(result)
        return result

    try:
        yield PathPairRuntime(paths, active, local, remote,
                              process("active", active, "interval_ms_downloading_scan"),
                              process("local", local, "interval_ms_local_scan"),
                              process("remote", remote, "interval_ms_remote_scan", recycle=True))
    except BaseException:
        if retirement is not None:
            retirement.retire_processes(reversed(allocated))
        else:
            # During startup the candidate workers have never been started.
            for scanner in reversed(allocated):
                try:
                    scanner.close_queues()
                except Exception:
                    logging.getLogger(__name__).exception("Could not close unstarted scanner queues")
        raise


@dataclass(eq=False)
class _RetiredScanner:
    process: ScannerProcess
    terminate_sent: bool = False


class RetiredPathPairScanners:
    """Own one replaced scanner bundle until its detached drain completes."""

    def __init__(
            self, settle: Callable[[ScannerProcess], bool],
            wake: Callable[[], None], logger: logging.Logger,
    ) -> None:
        self._settle = settle
        self._wake = wake
        self._logger = logger
        self._condition = Condition()
        self._pending: list[_RetiredScanner] | None = None
        self._closing = False
        self._thread = Thread(target=self._run, name="seedsync-scanner-retirement", daemon=True)
        self._thread.start()

    def available(self) -> bool:
        with self._condition:
            return self._pending is None and not self._closing

    def retire(self, runtime: PathPairRuntime) -> None:
        self.retire_processes((runtime.active_process, runtime.local_process, runtime.remote_process))

    def retire_processes(self, processes: Iterable[ScannerProcess | None]) -> None:
        scanners = [_RetiredScanner(process) for process in processes if process is not None]
        if not scanners:
            return
        with self._condition:
            if self._pending is not None or self._closing:
                raise RuntimeError("Retired path pair scanner slot is unavailable")
            self._pending = scanners
            self._condition.notify()

    def _advance(self, pending: list[_RetiredScanner]) -> bool:
        failed = False
        # Any join can block. Stop every obsolete producer first so a different
        # join cannot leave the old Remote scanner competing for the scan lease.
        for scanner in pending:
            if scanner.terminate_sent:
                continue
            try:
                if has_started_worker(scanner.process):
                    scanner.process.terminate()
                scanner.terminate_sent = True
            except Exception:
                failed = True
                self._logger.exception("Could not signal a retired path pair scanner")
        for scanner in tuple(pending):
            try:
                if self._settle(scanner.process):
                    pending.remove(scanner)
            except Exception:
                failed = True
                self._logger.exception("Could not settle a retired path pair scanner")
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
            if pending:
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
