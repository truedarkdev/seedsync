"""Configure private copy work and validate continuing Stage ownership."""

from __future__ import annotations

from collections.abc import Callable
from logging import Logger
from time import monotonic
from typing import TYPE_CHECKING

from model import ModelFile

from . import placement_publication
from .move_copy_ownership import MoveCopyOwnership
from .scan.scanner_process import ScannerProcess

if TYPE_CHECKING:
    from .child_placement import ChildPlacementAuthority
    from .placement_paths import PlacementPaths
    from .native_child_placement import NativeChildRecovery
    from .scan.progressive import _ProgressiveScanAccumulator
    from .move_copy_ownership import MoveCopyAttempt


class PlacementContinuity:
    """Own the private copy runtime and check current native child settlements."""

    def __init__(
            self, paths: Callable[[], PlacementPaths],
            native_children: Callable[[], NativeChildRecovery[ChildPlacementAuthority] | None],
            local_scan: Callable[[], tuple[ScannerProcess | None, _ProgressiveScanAccumulator | None]],
            stopped: Callable[[str, str | None], bool], *,
            wake: Callable[[], None], logger: Logger, config_path: Callable[[], str | None],
    ) -> None:
        self._paths, self._native_children, self._local_scan, self._stopped = paths, native_children, local_scan, stopped
        self._wake, self._logger, self._config_path = wake, logger, config_path
        self.copies: MoveCopyOwnership | None = None

    def synchronize(self) -> None:
        config = self._config_path()
        if not isinstance(config, str) or not config:
            return
        roots = self._paths()
        pairs = {key: (pair.local_path, roots.stage(key)) for key, pair in roots.pairs.items()}
        if not pairs and roots.legacy_final:
            pairs[None] = (roots.legacy_final, roots.legacy_stage)
        if self.copies is None:
            self.copies = MoveCopyOwnership(self._wake, placement_publication.has_linux_mountpoint_at_or_below, self._logger)
        self.copies.configure(config, pairs)

    def root_attempt(self, pair_id: str, file_id: str) -> MoveCopyAttempt | None:
        return self.copies.root_attempt(pair_id, file_id) if self.copies is not None else None

    def has_active(self, file: ModelFile, binding: tuple[object, ...], source: tuple[object, ...]) -> bool:
        pair_id, owner = file.path_pair_id, self.copies
        return (owner is not None and pair_id is not None and owner.has_current_root(pair_id, file.file_id, binding, source)
                and not self._stopped(file.full_path, pair_id))

    def native_current(self, file: ModelFile) -> bool:
        return self.native_child(file) is not None

    def child_active(self, file: ModelFile) -> bool:
        return self.native_current(file) or self.preparing_copy(file)

    def preparing_copy(self, file: ModelFile) -> bool:
        if self._stopped(file.full_path, file.path_pair_id):
            return False
        return self.copying_child(file) is not None or self.anchored_child(file, fallback=True)

    def anchored_child(self, file: ModelFile, *, fallback: bool = False) -> bool:
        owner, pair = self._native_children(), file.path_pair_id
        if owner is None or pair is None:
            return False
        # This is presentation only. A preparation cannot account for
        # a missing staged leaf or provide proof of a completed move.
        return any((not fallback or attempt.placement.fallback is not None)
                   and attempt.retry_at <= monotonic() and attempt.authority is not None
                   and attempt.authority.scan_guard() and not self._stopped(attempt.scope.child, pair)
                   for attempt in owner.anchored_children(pair, file.name))

    def copying_child(self, file: ModelFile) -> str | None:
        if self.copies is None or file.path_pair_id is None:
            return None
        child = self.copies.copying_child(file.path_pair_id, file.name)
        return child if child is not None and not self._stopped(child, file.path_pair_id) else None

    def native_child(self, file: ModelFile) -> str | None:
        pair_id = file.path_pair_id
        owner = self._native_children()
        scanner, scans = self._local_scan()
        if pair_id is None or owner is None or not isinstance(scanner, ScannerProcess) or scans is None:
            return None
        session = scanner.session_token
        if scans.session_token != session:
            return None
        now = monotonic()
        for attempt in owner.live_child_settlements(pair_id, file.name):
            fence, authority = attempt.fence, attempt.authority
            if (attempt.retry_at <= now and authority is not None and fence is not None and fence.token is not None
                    and fence.matches(scanner, session) and scans.has_pending_root_move(pair_id, file.name, fence.token)
                    and authority.scan_guard()
                    and not self._stopped(attempt.scope.child, pair_id)):
                return attempt.scope.child
        return None

    def take_root_ready(self, pair_id: str | None, file_id: str) -> bool:
        return self.copies is not None and self.copies.take_root_ready_signal(pair_id, file_id)
