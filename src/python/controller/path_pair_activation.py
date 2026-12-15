"""Install one path-pair runtime and restore its predecessor on failure."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from contextlib import AbstractContextManager
from dataclasses import dataclass
from functools import partial
from logging import Logger
from typing import TYPE_CHECKING, Protocol

from common import PathPair

from .errors import ControllerError
from .auxiliary_runtime import configure_auxiliary_paths, configure_validation_pairs
from .path_pair_runtime import (
    PathPairRuntime, PathPairRuntimePaths, RetiredPathPairScanners, prepare_path_pair_runtime,
)

if TYPE_CHECKING:
    from common import Context, MultiprocessingLogger
    from .auxiliary_commands import AuxiliaryCommands
    from .lftp_status_intake import LftpStatusState
    from .model_builder import ModelBuilder
    from .poll_trace import PollTrace
    from .scan.remote_scanner import RemoteScanLease
    from .scan import ScannerProcess


ActiveFiles = list[tuple[str, str | None, str | None]]
PrepareRuntime = Callable[[PathPairRuntimePaths, RetiredPathPairScanners | None], AbstractContextManager[PathPairRuntime]]


class PathPairRuntimeRestoreError(ControllerError):
    """Activation failed and the previous runtime could not be restored."""


@dataclass(frozen=True)
class RuntimePathBindings:
    """Replace the roots used by transfer, validation, and scan consumers."""

    fallback_paths: Callable[[str, str, str], None]
    transfer_pairs: Callable[[list[PathPair]], None]
    model_paths: Callable[[dict[str | None, str], dict[str | None, str]], None]
    validation_pairs: Callable[[PathPairRuntimePaths], None]
    publish: Callable[[PathPairRuntime], None]
    replay_markers: Callable[[], None]
    begin_inventory: Callable[[Mapping[str, PathPair]], None]
    status_refresh: Callable[[], None]
    restored: Callable[[PathPairRuntimePaths], None]

    def install_paths(self, paths: PathPairRuntimePaths, *, transfer_first: bool = False) -> None:
        if transfer_first:
            self.transfer_pairs(paths.transfer_pairs())
        self.fallback_paths(*paths.fallback_paths)
        if not transfer_first:
            self.transfer_pairs(paths.transfer_pairs())
        self.model_paths(*paths.model_roots())

    def restore(self, previous: PathPairRuntime, *, validation_changed: bool) -> None:
        # Marker replay must observe the old scanner and path references.
        self.publish(previous)
        self.install_paths(previous.paths, transfer_first=not validation_changed)
        if validation_changed:
            self.validation_pairs(previous.paths)
        self.replay_markers()
        if validation_changed:
            self.restored(previous.paths)


class PathPairRuntimeOwner:
    """Own the replacement transaction and the single retired scanner generation."""

    def __init__(self, settle_scanner: Callable[[ScannerProcess], bool], wake: Callable[[], None], logger: Logger) -> None:
        self._settle_scanner = settle_scanner
        self._wake = wake
        self._logger = logger
        self.retirement: RetiredPathPairScanners | None = None

    def available(self) -> bool:
        return self.retirement is None or self.retirement.available()

    def replace(
            self, previous: PathPairRuntime, paths: PathPairRuntimePaths, bindings: RuntimePathBindings,
            prepare: PrepareRuntime, verify_relocations: Callable[[Mapping[str, PathPair]], None], *,
            active_files: ActiveFiles | None = None, process_logs: MultiprocessingLogger | None = None,
            storage_preflight: Callable[[], None] | None = None,
    ) -> PathPairRuntime:
        # A stopped Controller can install dormant scanners, while a running
        # Controller must dispose of failed or superseded workers outside its lock.
        retirement = None
        if process_logs is not None:
            if self.retirement is None:
                self.retirement = RetiredPathPairScanners(self._settle_scanner, self._wake, self._logger)
            retirement = self.retirement
            if not retirement.available():
                raise ControllerError("Path pair refresh is waiting for retired scanners")
        if storage_preflight is not None:
            # A reserved alias must still name the same directory before any probe.
            verify_relocations(paths.path_pairs)
            storage_preflight()

        configuring = validation_changed = False
        try:
            with prepare(paths, retirement) as replacement:
                verify_relocations(paths.path_pairs)
                configuring = True
                bindings.install_paths(paths)
                bindings.publish(replacement)
                bindings.replay_markers()
                bindings.begin_inventory(paths.path_pairs)
                if active_files is not None:
                    validation_changed = True
                    bindings.validation_pairs(paths)
                    if process_logs is not None:
                        replacement.set_mp_log_queue(process_logs.queue, process_logs.log_level)
                        replacement.start()
                        replacement.prime(active_files)
                        bindings.status_refresh()
        except Exception:
            if configuring:
                try:
                    bindings.restore(previous, validation_changed=validation_changed)
                except Exception as restore_exc:
                    raise PathPairRuntimeRestoreError(
                        f"Path pair runtime consistency restore failed: {restore_exc}"
                    ) from restore_exc
            raise

        if retirement is not None:
            retirement.retire(previous)
        return previous



class _PairBackend(Protocol):
    def set_path_pairs(self, paths: list[PathPair]) -> None: ...
    def set_base_remote_dir_path(self, path: str) -> None: ...
    def set_base_local_dir_path(self, path: str) -> None: ...


@dataclass(frozen=True)
class PathRuntimeSources:
    """Live resources the path installation updates as one generation."""

    context: Context
    backend: Callable[[], _PairBackend]
    builder: Callable[[], ModelBuilder]
    auxiliary: Callable[[], AuxiliaryCommands]
    capture: Callable[[], PathPairRuntime]
    publish: Callable[[PathPairRuntime], None]
    publish_fallback: Callable[[str, str, str], None]


@dataclass(frozen=True)
class PathRuntimeStart:
    fallback: Callable[[], tuple[str, str]]
    explicit_stage: Callable[[], str | None]
    logs: Callable[[], MultiprocessingLogger | None]
    password: Callable[[], str | None]
    remote_lease: Callable[[], RemoteScanLease | None]


@dataclass(frozen=True)
class PathRuntimeEvents:
    replay_markers: Callable[[], None]
    notify_inventory: Callable[[], None]
    verify_relocation: Callable[[Mapping[str, PathPair]], None]
    breadcrumb: Callable[..., None]


class PathPairActivation(PathPairRuntimeOwner):
    """Own runtime selection, failure and restoration for one Controller."""

    def __init__(
            self, sources: PathRuntimeSources, start: PathRuntimeStart, events: PathRuntimeEvents,
            status: LftpStatusState, poll_trace: Callable[[], PollTrace], *,
            settle_scanner: Callable[[ScannerProcess], bool], wake: Callable[[], None], logger: Logger,
    ) -> None:
        super().__init__(settle_scanner, wake, logger)
        self._sources, self._start, self._events = sources, start, events
        self._status, self._poll_trace = status, poll_trace
        self.error: str | None = None

    def enabled_pairs(self) -> list[PathPair]:
        manager = self._sources.context.path_pair_manager
        return [] if manager is None else manager.get_enabled_pairs()

    def capture(self) -> PathPairRuntime:
        return self._sources.capture()

    def paths(self) -> PathPairRuntimePaths:
        return self.capture().paths

    def begin_inventory(self, path_pairs: Mapping[str, PathPair]) -> None:
        builder = self._sources.builder()
        begin = getattr(type(builder), "begin_local_inventory_runtime_generation", None)
        revision = getattr(type(builder), "local_library_inventory_revision", None)
        if callable(begin) and callable(revision):
            before = revision(builder)
            begin(builder, set(path_pairs) or {None})
            if revision(builder) != before:
                self._events.notify_inventory()

    def mark_error(self, message: str) -> None:
        self.error = message
        server = self._sources.context.status.server
        server.up = False
        server.error_msg = message
        self._events.breadcrumb(
            stage="path_pair_runtime", message="path_pair_runtime_error", details={"error_message": message},
            event_type="failure", corr_id="path_pair_runtime",
        )

    def clear_error(self) -> None:
        if self.error is not None:
            server = self._sources.context.status.server
            if server.error_msg == self.error:
                server.up = True
                server.error_msg = None
            self.error = None

    def _refresh_status(self) -> None:
        self._status.refresh_at()
        self._poll_trace().correlation = None

    def _record_restore(self, paths: PathPairRuntimePaths) -> None:
        self._events.breadcrumb(
            stage="path_pair_runtime", message="path_pair_runtime_refreshed",
            details={"path_pair_count": len(paths.path_pairs), "staging_path_count": len(paths.staging_paths)},
            event_type="state_transition", corr_id="path_pair_runtime",
        )

    def activate(
            self, enabled: list[PathPair] | None = None, *, active_files: ActiveFiles | None = None,
    ) -> PathPairRuntime:
        context = self._sources.context
        config = context.config
        paths = PathPairRuntimePaths.resolve(
            self.enabled_pairs() if enabled is None else enabled,
            self._start.fallback(), config.lftp.staging_path, self._start.explicit_stage(),
        )
        backend = self._sources.backend()
        auxiliary = self._sources.auxiliary()
        logs = self._start.logs()
        bindings = RuntimePathBindings(
            self.apply_fallback,
            backend.set_path_pairs, self._sources.builder().set_local_root_paths,
            partial(configure_validation_pairs, getattr(auxiliary, "validate", None)),
            self._sources.publish, self._events.replay_markers, self.begin_inventory,
            self._refresh_status, self._record_restore,
        )

        def prepare(target, retirement):
            return prepare_path_pair_runtime(
                target, context, self._start.password(), self._start.remote_lease(),
                self._wake, retirement=retirement,
            )

        try:
            return self.replace(
                self.capture(), paths, bindings, prepare, self._events.verify_relocation,
                active_files=active_files, process_logs=logs if active_files is not None else None,
                storage_preflight=partial(paths.preflight, config.controller) if logs is not None else None,
            )
        except PathPairRuntimeRestoreError as error:
            self.mark_error(str(error))
            raise

    def apply_fallback(self, local: str, remote: str, stage: str) -> None:
        self._sources.publish_fallback(local, remote, stage)
        backend = self._sources.backend()
        backend.set_base_remote_dir_path(remote)
        backend.set_base_local_dir_path(stage)
        auxiliary = self._sources.auxiliary()
        configure_auxiliary_paths(
            self._sources.context.config.controller, local, remote, stage,
            getattr(auxiliary, "extract", None), getattr(auxiliary, "validate", None),
        )
