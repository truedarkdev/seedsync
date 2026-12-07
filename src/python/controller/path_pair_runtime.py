"""The roots and scanner owners that move together during a path-pair refresh."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from common import PathPair

if TYPE_CHECKING:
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


@dataclass(frozen=True)
class PathPairRuntime:
    paths: PathPairRuntimePaths
    active_scanner: ActiveScannerRuntime | None
    local_scanner: LocalScannerRuntime | None
    remote_scanner: RemoteScannerRuntime | None
    active_process: ScannerProcess | None
    local_process: ScannerProcess | None
    remote_process: ScannerProcess | None
