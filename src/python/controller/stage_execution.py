"""Run a bound Stage-to-Final publication for a root, retry or child."""

from __future__ import annotations

from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass
from functools import partial
from logging import Logger
from typing import TYPE_CHECKING

from model import ModelFile

from . import child_placement, private_observation, stage_publication
from .archive_trace import MoveReport
from .automatic_placement import _AutomaticMoveBoundary
from .placement_boundary import ChildPublicationBoundary
from .placement_observation import LocalMovePublication
from .placement_completion import MoveFromStagingResult
from .scan import ScannerProcess

if TYPE_CHECKING:
    from .archive_trace import ArchiveTrace
    from .child_delivery import ChildDelivery
    from .collision_claim import CollisionClaim, CollisionTerminalFence
    from .collision_work import CollisionWork, RetryFirstClaim
    from .copy_recovery_execution import CopyRecoveryExecution
    from .model_builder import ModelBuilder
    from .model_updater import ModelUpdater
    from .move_copy_ownership import MoveCopyOwnership
    from .native_child_placement import NativeChildRecovery, NativeChildScope
    from .placement_commands import PlacementCommandScope
    from .placement_paths import PlacementPaths
    from .placement_publication import PublicationFence
    from .retry_move import RetiredRetryCollision
    from .scan.progressive import _ProgressiveScanAccumulator


PlacementPathsTuple = tuple[str, str, str, str]


@dataclass(frozen=True)
class StageRequest:
    name: str
    pair_id: str | None = None
    require_collision_proof: bool = False
    anchored_paths: PlacementPathsTuple | None = None
    boundary: PublicationFence | None = None
    retirement_journal_enabled: bool = True
    retired_collision: RetiredRetryCollision | None = None
    retry_first_claim: RetryFirstClaim | None = None
    observation_owner: str | None = None


@dataclass(frozen=True)
class StageScans:
    scanner: Callable[[], ScannerProcess]
    updater: Callable[[], ModelUpdater | None]
    local: Callable[[], _ProgressiveScanAccumulator | None]

    def publication(self, name: str, pair_id: str | None, boundary: PublicationFence | None) -> LocalMovePublication:
        updater, scans = self.updater(), self.local()
        finish = updater.finish_final_move_local_root_invalidation if updater is not None else None
        if finish is not None and isinstance(boundary, ChildPublicationBoundary) and "/" in name:
            finish = partial(finish, child_path=name, child_current=boundary.child_scan_guard())
        return LocalMovePublication(
            name, pair_id, begin=getattr(updater, "begin_final_move_local_root_invalidation", None),
            finish=finish,
            pending=getattr(scans, "has_pending_root_move", None),
            bind=getattr(boundary, "bind_move_invalidation", None), record=getattr(boundary, "record_final_publication", None),
        )


@dataclass(frozen=True)
class StageCollision:
    work: CollisionWork
    held_claim: Callable[[], CollisionClaim | None]
    prepare_first: Callable[..., bool]
    submit_terminal: Callable[[CollisionClaim, CollisionTerminalFence], bool]
    retry_depth: int
    claim_limit: int


@dataclass(frozen=True)
class StageReports:
    logger: Logger
    archive: Callable[[], ArchiveTrace | None]
    trace: Callable[[], object]
    record: Callable[..., None]

    def move(self, name: str, pair_id: str | None, staging: str, final: str) -> MoveReport:
        archive = None
        with suppress(Exception):
            archive = self.archive()
        return MoveReport(self.logger, archive, name, pair_id, staging, final, ModelFile.build_file_id(name, pair_id))

    def breadcrumb(self) -> object:
        with suppress(Exception):
            return self.trace()
        return None


@dataclass(frozen=True)
class StageExecution:
    paths: Callable[[], PlacementPaths]
    builder: Callable[[], ModelBuilder]
    scans: StageScans
    collisions: StageCollision
    native: NativeChildRecovery
    copies: Callable[[], MoveCopyOwnership | None]
    copy_recovery: Callable[[], CopyRecoveryExecution]
    children: Callable[[], ChildDelivery]
    reports: StageReports

    def resolve(self, name: str, path_pair_id: str | None = None, *, exact_placement: bool = False) -> PlacementPathsTuple | None:
        return self.paths().resolve(name, path_pair_id, exact_placement=exact_placement)

    def collision_paths(self, file_id: str) -> tuple[str, ...] | None:
        relative_paths = getattr(self.builder(), "get_staging_collision_relative_paths", None)
        try:
            paths = relative_paths(file_id) if callable(relative_paths) else None
        except Exception:
            return None
        return paths if isinstance(paths, tuple) else None

    def anchored(
            self, scope: NativeChildScope | PlacementCommandScope,
            paths: PlacementPathsTuple, boundary: ChildPublicationBoundary, *, owner: str | None = None,
    ) -> MoveFromStagingResult:
        return self.run(StageRequest(
            scope.child, scope.pair_id, anchored_paths=paths, boundary=boundary,
            retirement_journal_enabled=False, observation_owner=owner,
        ))

    def move(
            self, name: str, path_pair_id: str | None = None, require_collision_proof: bool = False,
            anchored_paths: PlacementPathsTuple | None = None, automatic_move_boundary: PublicationFence | None = None,
            *, retirement_journal_enabled: bool = True, retired_collision: RetiredRetryCollision | None = None,
            retry_first_claim: RetryFirstClaim | None = None, observation_owner: str | None = None,
    ) -> MoveFromStagingResult:
        return self.run(StageRequest(
            name, path_pair_id, require_collision_proof, anchored_paths, automatic_move_boundary,
            retirement_journal_enabled, retired_collision, retry_first_claim, observation_owner,
        ))

    def move_automatic(self, name: str, pair_id: str | None, boundary: _AutomaticMoveBoundary) -> MoveFromStagingResult:
        return self.run(StageRequest(name, pair_id, boundary=boundary))

    def run(self, request: StageRequest) -> MoveFromStagingResult:
        observation = None
        with suppress(Exception):
            observation = private_observation.ScopedMoveObservation.start(
                request.name, request.pair_id, automatic=request.boundary is not None,
                collision_proof=request.require_collision_proof, owner=request.observation_owner,
            )
        result = None
        try:
            result = self._publish(request, observation)
            return result
        finally:
            if observation is not None:
                with suppress(Exception):
                    observation.finish(result)

    def _publish(
            self, request: StageRequest, observation: private_observation.ScopedMoveObservation | None,
    ) -> MoveFromStagingResult:
        name, pair_id, boundary = request.name, request.pair_id, request.boundary
        resolved = request.anchored_paths
        if resolved is None:
            resolved = self.resolve(name, pair_id, exact_placement=True)
            if resolved is None:
                return MoveFromStagingResult.FAILED

        report = self.reports.move(name, pair_id, *resolved[:2])
        automatic = boundary if isinstance(boundary, _AutomaticMoveBoundary) else None
        move = stage_publication.StagePublication(
            name, pair_id, resolved, boundary, self.scans.publication(name, pair_id, boundary), report,
            breadcrumb_trace=self.reports.breadcrumb(), copy_placement=automatic.copy_placement if automatic is not None else None,
            retired_collision=request.retired_collision,
        )
        collisions = self.collisions
        return move.run(
            self.scans.scanner, collisions.work, self.native, self.builder(),
            observe_paths=observation.observe_paths if observation is not None else None,
            collision_paths=self.collision_paths if request.require_collision_proof else None,
            recheck_paths=partial(self.resolve, name, pair_id, exact_placement=True) if request.anchored_paths is None else None,
            retirement_context=partial(self._retirement_context, pair_id) if request.retirement_journal_enabled else None,
            read_copy=(lambda lane, paths: self.copy_recovery().check(name, pair_id, automatic.directory_recovery_source, lane, paths))
            if automatic is not None and pair_id is not None else None,
            held_claim=collisions.held_claim,
            claim_leaf=partial(collisions.prepare_first, request.retry_first_claim) if request.retry_first_claim is not None else None,
            retry_depth=collisions.retry_depth, claim_limit=collisions.claim_limit,
            plan_automatic_merge=partial(self._plan_merge, move, automatic, pair_id)
            if automatic is not None and pair_id is not None and not request.require_collision_proof else None,
            submit_terminal=collisions.submit_terminal, record=self.reports.record,
        )

    def _retirement_context(self, pair_id: str | None) -> tuple[str | None, str | None]:
        paths = self.paths()
        return paths.config, paths.remote(pair_id)

    def _plan_merge(self, move: stage_publication.StagePublication, automatic: _AutomaticMoveBoundary, pair_id: str):
        children = self.children()
        stopped = partial(children.stopped, path_pair_id=pair_id)
        native = None
        if self.paths().config and self.copies() is not None and isinstance(self.scans.scanner(), ScannerProcess):
            native = stage_publication.NativeMergeAdmission(children.fence, children.source_proof)
        merge = move.plan_merge(
            self.native, self.collisions.work.claim, lambda: self.paths().peers(pair_id),
            children.builder, automatic, stopped, native,
        )
        if isinstance(merge, child_placement.ChildPlacementOffer):
            return merge.submit_merge(self.native, children.retries, stopped, children.place)
        return merge
