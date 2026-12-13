"""Publish a prepared Stage placement and transfer its scan fence when work defers."""

from __future__ import annotations

import os
from typing import Callable, TypeVar

from . import directory_merge, placement_publication as publication, retirement_journal
from .archive_trace import MoveReport
from .collision_work import CollisionWork
from .move_copy_ownership import AutomaticCopyPlacement
from .native_child_placement import (
    NativeChildAttempt, NativeChildPlacement, NativeChildRecovery, NativeChildScanFence, NativeChildScope, NativeChildStep,
)
from .placement_boundary import ChildPublicationBoundary, ManualRetryMove
from .placement_observation import LocalMovePublication, _MoveMutationTracker
from .retry_collision_admission import equivalent_leaf, held_collision_leaf_matches
from .retry_move import MoveFromStagingResult, RetiredRetryCollision, RetryCollisionSettlement
from .retry_root_proof import RetryStageRename
from .scan import ScannerProcess
from .placement_artifacts import StagingArtifactScope, staging_artifacts_present


_Owner = TypeVar("_Owner")


def publish_bound_stage(
        src: str, dst: str, mutation_tracker: _MoveMutationTracker | None = None,
        automatic_move_boundary: publication.PublicationFence | None = None, *,
        copy_placement: AutomaticCopyPlacement | None = None,
        retirement: publication.RetirementBinding | None = None,
        native_directory: NativeChildPlacement | None = None,
) -> None:
    """Use the current manual or child evidence at the physical publication boundary."""
    child = automatic_move_boundary if isinstance(automatic_move_boundary, ChildPublicationBoundary) else None
    manual = child if isinstance(child, ManualRetryMove) else None
    native = child.native_placement if child is not None else None
    publication.publish_staging_no_replace(
        src, dst, mutation_tracker, automatic_move_boundary, copy_placement=copy_placement, retirement=retirement,
        final_verifier=manual, native_retirement=child.native_retirement if child is not None else None,
        prepared_native=native.prepared if native is not None else None,
        rejected_native=native.fallback if native is not None and native_directory is None else None,
        submit_native_rename=child.submit_native_rename if child is not None else None,
        captured_stage=manual.captured_stage_placement(src, dst) if manual is not None else None,
        native_directory=native_directory,
    )


class StagePublication:
    def __init__(
            self, pair_id: str | None, source: str, final: str,
            boundary: publication.PublicationFence | None, scan_fence: LocalMovePublication,
            tracker: _MoveMutationTracker, report: MoveReport, *,
            copy_placement: AutomaticCopyPlacement | None = None,
    ) -> None:
        self.pair_id, self.source, self.final = pair_id, source, final
        self.boundary, self.scan_fence, self.tracker = boundary, scan_fence, tracker
        self.report = report
        self.copy_placement = copy_placement
        self.child = boundary if isinstance(boundary, ChildPublicationBoundary) else None
        self.manual = self.child if isinstance(self.child, ManualRetryMove) else None
        self.pending_final = self.manual.pending_final_verification if self.manual is not None else None
        self.captured_stage = self.manual.captured_stage_placement(self.source, self.final) if self.manual else None
        self.native = self.child.native_placement if self.child is not None else None
        self.native_scope: NativeChildScope | None = None
        self._directory_admission_current: Callable[[], bool] | None = None

    def replay(
            self, retirement: publication.RetirementBinding, generation: object, *,
            prepare: Callable[[], retirement_journal.PreparedCopyRecovery | None] | None = None,
    ) -> MoveFromStagingResult | None:
        result = publication.replay_stage_retirement(
            self.source, self.final, retirement, self.tracker, self.boundary,
            defer=getattr(self.boundary, "native_only", False) is True, prepare=prepare,
        )
        if result is True:
            self.scan_fence.recovered(self.tracker, self.final, generation)
            return MoveFromStagingResult.COMPLETED
        return MoveFromStagingResult.DEFERRED if result is False else None

    def missing_source(
            self, retirement: publication.RetirementBinding | None, collisions: CollisionWork, *,
            collision_proof: bool, retired: RetiredRetryCollision | None,
    ) -> MoveFromStagingResult | None:
        src, dst = self.source, self.final
        if (self.pending_final is not None and self.pending_final.retiring) or os.path.exists(src):
            return None
        if self.pending_final is not None:
            return MoveFromStagingResult.DEFERRED
        try:
            if retirement is not None and retirement.marker_present(src):
                return MoveFromStagingResult.DEFERRED
        except OSError:
            return MoveFromStagingResult.DEFERRED
        if collision_proof:
            if retired is not None:
                return MoveFromStagingResult.ALREADY_COMPLETED if retired.claim.original == src else MoveFromStagingResult.DEFERRED
            held = collisions.completed_claim(self.tracker.file_id)
            if held is not None and held_collision_leaf_matches(held, src, dst):
                outcome = collisions.settle_for_tree(src, dst)
                if outcome == "equal":
                    return MoveFromStagingResult.ALREADY_COMPLETED
                if outcome == "terminal":
                    return MoveFromStagingResult.CONFLICT
            return MoveFromStagingResult.DEFERRED
        if staging_artifacts_present(src, include_source=True):
            return MoveFromStagingResult.DEFERRED
        destination_exists = os.path.exists(dst)
        if not destination_exists:
            self.report.warn("Failed to move '%s' from staging '%s' to '%s': source does not exist", *self.report.roots)
        self.report.result("missing_source", destination_exists=destination_exists)
        return MoveFromStagingResult.ALREADY_COMPLETED if destination_exists else MoveFromStagingResult.FAILED

    def admit_native_directory(
            self, owners: NativeChildRecovery[_Owner], scope: NativeChildScope, binding: retirement_journal.NativeRenameBinding,
    ) -> bool:
        manual, captured = self.manual, self.captured_stage
        assert manual is not None and isinstance(captured, RetryStageRename)
        self.native_scope = scope
        if self.native is None:
            if manual.run_if_scope_current():
                move = NativeChildPlacement(binding)
                manual.prepare_native_directory(move, captured)
                if manual.native_placement is move:
                    owners.register(NativeChildAttempt(scope, move))
            return False
        if self.native.binding != binding:
            return False
        step = self.native.poll_directory_admission()
        if step is NativeChildStep.WAITING:
            manual.waiting_for_copy = True
        return step in (NativeChildStep.PREPARED, NativeChildStep.FALLBACK)

    def directory_merge(self) -> bool:
        return directory_merge.safe_existing_directory(self.source) and directory_merge.safe_existing_directory(self.final)

    def publish(
            self, retirement: publication.RetirementBinding | None, generation: object, collisions: CollisionWork, *,
            collision_proof: bool, merge: Callable[[], directory_merge.DirectoryMerge], planned: directory_merge.MergeCommit | None,
    ) -> MoveFromStagingResult | publication.MergedDirectorySync:
        src, dst = self.source, self.final
        if self.pending_final is None:
            self.scan_fence.begin(generation)
        else:
            self.scan_fence.invalidation = self.pending_final.invalidation
            self.pending_final.invalidation = None
        if self.pending_final is not None:
            assert self.manual is not None
            self.manual.settle_final_verification(src, dst)
        elif planned is not None or self.directory_merge():
            if self.manual is not None:
                # The manual route owns an absent destination. A new tree needs collision admission.
                return MoveFromStagingResult.DEFERRED
            result = merge().run(src, dst, planned=planned)
            if result is not MoveFromStagingResult.COMPLETED:
                return result
        elif collision_proof and equivalent_leaf(os.lstat(src), os.lstat(dst)):
            if collisions.cached_outcome(src, dst) is not None:
                return MoveFromStagingResult.CONFLICT
            collisions.compare_leaf(src, dst, self.pair_id, self.tracker)
            return MoveFromStagingResult.DEFERRED
        else:
            publish_bound_stage(src, dst, self.tracker, self.boundary, copy_placement=self.copy_placement,
                                retirement=retirement, native_directory=self.native if self.native_scope is not None else None)
            self.tracker.mutated()
        self.scan_fence.completed(self.tracker, dst)
        return MoveFromStagingResult.COMPLETED

    def merge_settlement(
            self, retired: RetiredRetryCollision, scanner: ScannerProcess, sync: publication.MergedDirectorySync, *,
            empty: publication.EmptyDirectoryMerge | None = None, floor: int | None = None,
    ) -> RetryCollisionSettlement:
        assert self.scan_fence.invalidation is not None
        root, token = self.scan_fence.invalidation
        return RetryCollisionSettlement(
            root=root, pair_id=retired.authority.target.pair_id, scanner=scanner, invalidation=token,
            tracker=self.tracker, command=None, retired=retired, merge_sync=sync, empty_merge=empty, empty_merge_floor=floor,
        )

    def prepare_empty_merge(
            self, retired: RetiredRetryCollision, scanner: ScannerProcess, collisions: CollisionWork, depth: int,
    ) -> RetryCollisionSettlement | None:
        target = retired.authority.target
        if (retired.required_sources or retired.merge_fallback or not isinstance(scanner, ScannerProcess)
                or not collisions.idle() or collisions.settlement is not None):
            return None
        snapshot = scanner.root_scan_authority_snapshot(target.pair_id)
        if snapshot is None:
            return None
        receipt, claim = retired.merge_receipt, retired.claim
        previous = (receipt.source, receipt.final) if receipt is not None else (claim.original, claim.destination)
        stage, final = map(os.path.dirname, previous)
        resume = receipt.remaining_children if receipt is not None else ()
        if remaining := dict(resume).get(stage):
            stage, final = os.path.join(stage, remaining[0]), os.path.join(final, remaining[0])
        if receipt is None and stage == self.source:
            return None
        empty = publication.EmptyDirectoryMerge.bind(
            self.source, self.final, stage, final, depth, resume=resume,
            artifacts=StagingArtifactScope(target.staging_root, self.source, target.remote),
        )
        if empty is None:
            return None
        self.scan_fence.begin(scanner.generation)
        if self.scan_fence.invalidation is None:
            return None
        return self.merge_settlement(retired, scanner, empty.receipt, empty=empty, floor=snapshot[2])

    def defer(self, error: publication.MovePublicationDeferred) -> MoveFromStagingResult:
        if isinstance(error, publication.NativeDirectorySettlementDeferred):
            assert self.manual is not None
            self.manual.directory_settlement_pending = True
            if error.used_owned_reservation:
                self._directory_admission_current = self.manual.native_directory_admission_current
        elif isinstance(error, publication.NativeDirectoryFallbackDeferred):
            assert self.manual is not None
            self.manual.waiting_for_copy = True
        elif isinstance(error, publication.NativeChildMoveDeferred):
            assert self.child is not None
            self.child.native_continuation = error.with_traceback(None)
            if error.step in (publication.NativeChildPublishStep.RENAME, publication.NativeChildPublishStep.SETTLE):
                if (fence := self.scan_fence.take_invalidation()) is not None:
                    self.child.native_sync_invalidation = fence[1]
        else:
            if self.manual is not None and self.manual.pending_final_verification is not None:
                self.manual.pending_final_verification.invalidation = self.scan_fence.take_invalidation()
            self.report.result("deferred_before_publication")
        return MoveFromStagingResult.DEFERRED

    def finish(self, owners: NativeChildRecovery[_Owner], scanner: ScannerProcess) -> None:
        if self.manual is not None and self.manual.directory_settlement_pending:
            assert self.native is not None and self.native_scope is not None
            attempt = owners.find(self.native_scope.file_id)
            assert attempt is not None and attempt.placement is self.native
            self.native.mark_directory_renamed()
            attempt.directory_command = self.manual.command
            attempt.directory_admission_current = self._directory_admission_current
            if self.scan_fence.invalidation is not None and isinstance(scanner, ScannerProcess):
                attempt.fence = NativeChildScanFence(scanner, scanner.session_token, self.scan_fence.invalidation[1])
                self.scan_fence.take_invalidation()
        self.scan_fence.finish_unsettled(self.tracker.outcome)
