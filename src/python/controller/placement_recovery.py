# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Reconcile child attempts and project each native publication exactly once."""

from __future__ import annotations

from functools import partial
from typing import Callable
import time
from dataclasses import dataclass

# my libs
from .scan import (
    ScannerProcess,
)
from .move_copy_ownership import MoveCopyAttempt, MoveCopyOwnership
from .native_child_placement import (
    NativeChildAttempt, NativeChildInventoryChange, NativeChildRecovery,
    NativeChildRuntime, NativeChildStep, VerifiedChildWork,
)
from . import child_placement
from .child_placement import ChildPlacementAuthority as _NativeChildAuthority
from .placement_commands import (
    PlacementCommandScope,
)
from .retry_move import (
    MoveFromStagingResult,
)
from .command_reply import terminal_replies
from .model_updater import ModelUpdater
from .errors import ModelPageBusyError as ModelPageBusyError
from .model_query import (
    MODEL_LEGACY_SCOPE_ID as MODEL_LEGACY_SCOPE_ID,
)
from .controller_persist import ControllerPersist

from .placement_paths import PlacementPaths


@dataclass(frozen=True)
class RecoveryBatch:
    """Inventory journals once, then settle ready attempts against the current mapping."""

    owner: NativeChildRecovery
    paths: Callable[[], PlacementPaths]
    scanner: Callable
    updater: ModelUpdater
    persist: ControllerPersist
    work_lock: object
    reply: Callable
    release: Callable
    advance: Callable
    logger: object

    def recover(self, publications: list[Callable[[], None]] | None = None,
                terminal_deliveries: list[Callable[[], None]] | None = None) -> None:
        owner = self.owner
        paths = self.paths()
        configured = tuple((key, paths.stage(key), pair.local_path) for key, pair in paths.pairs.items())
        change = owner.refresh_inventory(paths.config, time.monotonic(), configured)
        if change is NativeChildInventoryChange.UNAVAILABLE:
            self.logger.warning("Native child journal inventory is unavailable; local scans will wait")
        if change is NativeChildInventoryChange.DAMAGED:
            self.logger.warning("A native child receipt is unreadable or conflicts with its owner; its root scan is withheld")
        scanner = self.scanner()
        if not isinstance(scanner, ScannerProcess):
            return
        if not owner.poll_rescan(scanner, time.monotonic()):
            self.logger.warning("Could not request the post-retirement child scan")
        if not owner.has_attempts():
            return
        scan = child_placement.NativeChildScanPublication(scanner, scanner.session_token, self.updater)
        with terminal_replies(self.logger, terminal_deliveries) as deliveries, self.work_lock:
            reply = partial(self.reply, deliveries)
            for attempt in owner.recoverable_attempts():
                scope = attempt.scope
                paths = self.paths()
                pair = paths.pairs.get(scope.pair_id)
                if not attempt.preparing() and not getattr(pair, "enabled", False):
                    reply(attempt, child_placement.NATIVE_CHILD_UNAVAILABLE)
                    continue
                if not scan.ready(attempt):
                    continue
                try:
                    runtime = NativeChildRuntime(paths.config, getattr(pair, "remote_path", None),
                                                 paths.stage(scope.pair_id), getattr(pair, "local_path", None))
                    result = self.advance(attempt, runtime, scan, publications)
                except (OSError, ValueError, TypeError, KeyError):
                    result = NativeChildStep.RETRY
                completed = child_placement.settle_native_child(
                    owner, attempt, result, self.persist, self.logger, reply, self.release,
                )
                if completed is not None:
                    scan.completed(attempt, completed, self.persist.final_move_succeeded_file_names)
                    owner.request_rescan(scope.pair_id)
        if not owner.poll_rescan(scanner, time.monotonic()):
            self.logger.warning("Could not request the post-retirement child scan")


@dataclass(frozen=True)
class NativeSettlement:
    """Own a recoverable rename from prepared work to publication handoff."""

    owner: NativeChildRecovery
    copies: MoveCopyOwnership | None
    persist: ControllerPersist
    refresh_lock: object
    refreshing: Callable[[], bool]
    pending: Callable[[str], bool]
    reserve: Callable
    publish: Callable
    result: Callable
    fence: Callable
    controls: Callable
    retire: Callable
    commit: Callable
    project_directory: Callable
    wake_scan: Callable[[], Callable[[], None]]
    logger: object

    def advance(
            self, attempt: NativeChildAttempt[_NativeChildAuthority], runtime: NativeChildRuntime,
            scan: child_placement.NativeChildScanPublication,
            publications: list[Callable[[], None]] | None,
    ) -> NativeChildStep:
        scope = attempt.scope
        file_id = scope.file_id
        route = attempt.route_recovery(
            runtime, self.copies, self.reserve, refreshing=self.refreshing(),
        )
        if route in (NativeChildStep.RENAME_READY, NativeChildStep.PREPARED, NativeChildStep.FALLBACK):
            progress = child_placement.advance_prepared_child(
                attempt, route, scan.scanner, self.refresh_lock,
                partial(self.publish, scope),
            )
            if progress.error is not None:
                self.logger.warning("Prepared native child rename could not be confirmed: %s", progress.error)
            if progress.released_fence is not None:
                scan.release(scope, progress.released_fence)
            if progress.result is not None:
                self.result(
                    scope, file_id, progress.result, resume=attempt.authority.child_resume if attempt.authority else None,
                )
            return progress.step
        if not isinstance(route, VerifiedChildWork):
            return route
        lane = route.lane
        if route.handed_off:
            return self.finish(attempt, lane)
        permit = child_placement.NativePlacementPublication.capture(
            attempt, runtime, self.fence(PlacementCommandScope(scope.root, scope.child, scope.pair_id)),
            self.persist.folder_resume_intents.get(file_id), refreshing=self.refreshing(),
            folder_write_pending=scope.directory and self.pending(file_id),
        )
        if isinstance(permit, NativeChildStep):
            return permit
        prior = permit.saved_intent_to_retire(attempt)
        if prior is not None and self.retire(attempt, prior):
            return NativeChildStep.WAITING
        return permit.submit(attempt, lane, self.commit, publications)

    def finish(
            self, attempt: NativeChildAttempt, lane: MoveCopyAttempt,
    ) -> NativeChildStep:
        with self.refresh_lock:
            if not attempt.confirm_projection():
                return NativeChildStep.HANDOFF_SUPERSEDED
        effects = attempt.publication_effects
        if effects is None:
            if attempt.scope.directory:
                effects = self.project_directory(attempt)
            elif attempt.has_projection():
                merge = attempt.authority.merge if attempt.authority is not None else None
                wake = self.wake_scan()
                effects = wake
                if merge is not None:
                    with self.controls() as controls:
                        effects = merge.settled_cleanup(self.owner, attempt, controls, wake)
                self.result(
                    attempt.scope, attempt.scope.file_id, MoveFromStagingResult.COMPLETED,
                    resume=attempt.authority.child_resume if attempt.authority else None, request_active_scan=False,
                )
                attempt.take_projection()
            else:
                return NativeChildStep.COMPLETED
            attempt.publication_effects = effects
        attempt.placement.complete_handoff(lane, effects)
        return NativeChildStep.WAITING
