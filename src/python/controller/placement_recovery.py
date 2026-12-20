# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Reconcile child attempts and project each native publication exactly once."""

from __future__ import annotations

import time
from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING, Callable

from model import ModelFile

from . import child_placement
from .child_placement import ChildPlacementAuthority as _NativeChildAuthority
from .command_reply import CommandReply, terminal_replies
from .move_copy_ownership import MoveCopyAttempt
from .native_child_placement import (
    NativeChildAttempt,
    NativeChildInventoryChange,
    NativeChildRuntime,
    NativeChildStep,
    VerifiedChildWork,
)
from .placement_commands import (
    PlacementCommandScope,
)
from .placement_completion import MoveFromStagingResult
from .scan import ScannerProcess, ScannerResult

if TYPE_CHECKING:
    from common import PathPair
    from .placement_authority import PlacementAuthority
    from .placement_boundary import PlacementControls
    from .placement_paths import PlacementPaths
    from .placement_projection import PlacementProjection
    from .stage_execution import StageExecution
    from .command import Command
    from .native_child_placement import NativeChildPlacement


def _native_runtime(paths: PlacementPaths, pair_id: str, pair: PathPair | None) -> NativeChildRuntime:
    return NativeChildRuntime(paths.config, getattr(pair, "remote_path", None),
                              paths.stage(pair_id), getattr(pair, "local_path", None))


@dataclass(frozen=True)
class NativeDirectoryEffects:
    files: PlacementProjection
    record_command: Callable
    record_queue: Callable

    def _reply(self, attempt: NativeChildAttempt, reply: CommandReply, read_file: Callable):
        return child_placement.native_directory_reply(
            attempt, reply, read_file, self.record_command, self.record_queue, self.files.logger,
        )

    def defer(self, deliveries: list[Callable[[], None]], attempt: NativeChildAttempt, reply: CommandReply) -> None:
        if (deliver := self._reply(attempt, reply, lambda file_id: self.files.model().get_file(file_id))) is not None:
            deliveries.append(deliver)

    def after_publication(self, attempt: NativeChildAttempt) -> Callable[[], None]:
        scope = attempt.scope
        live_retry = attempt.directory_command is not None
        project = attempt.take_projection()
        file = self.files.root(scope.file_id, scope.root, scope.pair_id) if project or live_retry else None
        if project:
            self.files.clear_retry(scope.file_id, True)
            self.files.publish_durable(file, project_history=live_retry)
        wake = self.files.wake_effect() if project else None

        def deliver() -> None:
            reply = self._reply(attempt, CommandReply(), lambda _: file)
            if reply is not None:
                reply()
            if wake is not None:
                wake()

        return deliver


@dataclass(frozen=True)
class NativeRecoveryMarkers:
    pending_write: Callable[[str], bool]
    retire_folder: Callable
    backfill: Callable[[str], None]
    settle_child: Callable


@dataclass
class NativeRecovery:
    """Carry one native attempt from inventory through durable commit and scan handoff."""

    stage: StageExecution
    authority: PlacementAuthority
    effects: NativeDirectoryEffects
    markers: NativeRecoveryMarkers

    def blocks_file(self, file: ModelFile, ignore: NativeChildPlacement | None = None) -> bool:
        owner = self.stage.native
        if owner.unresolved_root(file.path_pair_id, file.full_path, ignore=ignore):
            return True
        if not owner.has_attempts():
            return False
        paths = self.stage.resolve(file.full_path, file.path_pair_id)
        return paths is not None and owner.overlaps(paths[2], paths[3], ignore)

    def blocks_command(self, command: Command, file: ModelFile) -> bool:
        file_id, retry = file.file_id, command.retry_move_copy
        copies = self.stage.copies()
        if not file.is_dir and copies is not None and copies.owns_regular(file.path_pair_id, file_id):
            return True
        moves = self.authority.moves
        own = retry.native_placement if retry is not None and moves.entries.get(file_id) is retry else None
        return (self.blocks_file(file, own)
                or any(scope.overlaps_path(file_id) for scope in moves.copy_markers())
                or any(move is not retry and move.committing and moves.root_overlaps(move.authority, file_id)
                       for move in moves.manual()))

    def guard_scan(self, scanner: ScannerProcess, events: list[ScannerResult]) -> list[ScannerResult]:
        updater = self.stage.scans.updater()
        return self.stage.native.guard_local_scan(
            scanner, events, updater.begin_final_move_local_root_invalidation, updater.finish_final_move_local_root_invalidation,
        )

    def recover(self, publications: list[Callable[[], None]] | None = None,
                terminal_deliveries: list[Callable[[], None]] | None = None) -> None:
        stage, authority = self.stage, self.authority
        owner, logger = stage.native, stage.reports.logger
        paths = stage.paths()
        configured = tuple((key, paths.stage(key), pair.local_path) for key, pair in paths.pairs.items())
        change = owner.refresh_inventory(paths.config, time.monotonic(), configured)
        if change is NativeChildInventoryChange.UNAVAILABLE:
            logger.warning("Native child journal inventory is unavailable; local scans will wait")
        if change is NativeChildInventoryChange.DAMAGED:
            logger.warning("A native child receipt is unreadable or conflicts with its owner; its root scan is withheld")
        scanner = stage.scans.scanner()
        if not isinstance(scanner, ScannerProcess):
            return
        if not owner.poll_rescan(scanner, time.monotonic()):
            logger.warning("Could not request the post-retirement child scan")
        if not owner.has_attempts():
            return
        scan = child_placement.NativeChildScanPublication(scanner, scanner.session_token, stage.scans.updater())
        with terminal_replies(logger, terminal_deliveries) as deliveries:
            reply = partial(self.effects.defer, deliveries)
            for attempt in owner.recoverable_attempts():
                scope = attempt.scope
                paths = stage.paths()
                pair = paths.pairs.get(scope.pair_id)
                if not attempt.preparing() and not getattr(pair, "enabled", False):
                    reply(attempt, child_placement.NATIVE_CHILD_UNAVAILABLE)
                    continue
                if not scan.ready(attempt):
                    continue
                try:
                    result = self.advance(attempt, _native_runtime(paths, scope.pair_id, pair), scan, publications)
                except (OSError, ValueError, TypeError, KeyError):
                    result = NativeChildStep.RETRY
                completed = child_placement.settle_native_child(
                    owner, attempt, result, authority.persist, logger, reply, authority.moves.release,
                )
                if completed is not None:
                    scan.completed(attempt, completed, authority.persist.final_move_succeeded_file_names)
                    owner.request_rescan(scope.pair_id)
        if not owner.poll_rescan(scanner, time.monotonic()):
            logger.warning("Could not request the post-retirement child scan")

    def commit(
            self, attempt: NativeChildAttempt[_NativeChildAuthority], expected: child_placement.NativePlacementPublication,
    ) -> NativeChildStep:
        stage, authority = self.stage, self.authority

        def publish(controls: PlacementControls) -> NativeChildStep:
            scope = attempt.scope
            paths = stage.paths()
            pair = paths.pairs.get(scope.pair_id)
            current = child_placement.NativePublicationState(
                _native_runtime(paths, scope.pair_id, pair), stage.scans.scanner(), authority.moves.entries.get(scope.file_id),
                bool(getattr(pair, "enabled", False)), self.markers.pending_write(scope.file_id),
            )
            return expected.commit(attempt, stage.native, authority.persist, current, controls, self.markers.backfill)

        return authority.decide(publish, NativeChildStep.WAITING)

    def advance(
            self, attempt: NativeChildAttempt[_NativeChildAuthority], runtime: NativeChildRuntime,
            scan: child_placement.NativeChildScanPublication,
            publications: list[Callable[[], None]] | None,
    ) -> NativeChildStep:
        scope = attempt.scope
        file_id = scope.file_id
        route = attempt.route_recovery(
            runtime, self.stage.copies(), self.authority.moves.reserve, refreshing=self.authority.refresh.requested,
        )
        if route in (NativeChildStep.RENAME_READY, NativeChildStep.PREPARED, NativeChildStep.FALLBACK):
            progress = child_placement.advance_prepared_child(
                attempt, route, scan.scanner, self.authority.refresh.lock,
                partial(self.stage.anchored, scope),
            )
            if progress.error is not None:
                self.stage.reports.logger.warning("Prepared native child rename could not be confirmed: %s", progress.error)
            if progress.released_fence is not None:
                scan.release(scope, progress.released_fence)
            if progress.result is not None:
                self.markers.settle_child(
                    scope, file_id, progress.result, resume=attempt.authority.child_resume if attempt.authority else None,
                )
            return progress.step
        if not isinstance(route, VerifiedChildWork):
            return route
        lane = route.lane
        if route.handed_off:
            return self.finish(attempt, lane)
        permit = child_placement.NativePlacementPublication.capture(
            attempt, runtime, self.authority.fence(PlacementCommandScope(scope.root, scope.child, scope.pair_id)),
            self.authority.persist.folder_resume_intents.get(file_id), refreshing=self.authority.refresh.requested,
            folder_write_pending=scope.directory and self.markers.pending_write(file_id),
        )
        if isinstance(permit, NativeChildStep):
            return permit
        prior = permit.saved_intent_to_retire(attempt)
        if prior is not None and self.markers.retire_folder(attempt, prior):
            return NativeChildStep.WAITING
        return permit.submit(attempt, lane, self.commit, publications)

    def finish(
            self, attempt: NativeChildAttempt, lane: MoveCopyAttempt,
    ) -> NativeChildStep:
        with self.authority.refresh.lock:
            if not attempt.confirm_projection():
                return NativeChildStep.HANDOFF_SUPERSEDED
        effects = attempt.publication_effects
        if effects is None:
            if attempt.scope.directory:
                effects = self.effects.after_publication(attempt)
            elif attempt.has_projection():
                merge = attempt.authority.merge if attempt.authority is not None else None
                wake = self.effects.files.wake_effect()
                effects = wake
                if merge is not None:
                    with self.authority.controls() as controls:
                        effects = merge.settled_cleanup(self.stage.native, attempt, controls, wake)
                self.markers.settle_child(
                    attempt.scope, attempt.scope.file_id, MoveFromStagingResult.COMPLETED,
                    resume=attempt.authority.child_resume if attempt.authority else None, request_active_scan=False,
                )
                attempt.take_projection()
            else:
                return NativeChildStep.COMPLETED
            attempt.publication_effects = effects
        attempt.placement.complete_handoff(lane, effects)
        return NativeChildStep.WAITING
