"""Install one path-pair runtime and restore its predecessor on failure."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from contextlib import AbstractContextManager
from dataclasses import dataclass
from logging import Logger
from typing import TYPE_CHECKING

from common import PathPair

from .errors import ControllerError
from .path_pair_runtime import PathPairRuntime, PathPairRuntimePaths, RetiredPathPairScanners

if TYPE_CHECKING:
    from common import MultiprocessingLogger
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
