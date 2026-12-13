"""Publish a prepared Stage placement and transfer its scan fence when work defers."""

from __future__ import annotations

from functools import partial
from logging import Logger
import os
import sys
from typing import Callable, Protocol, TypeVar

from common.breadcrumb_trace import breadcrumb_effectively_enabled, opaque_trace_correlation
from model import ModelFile
from system import SystemFile

from . import collision_claim, directory_merge, placement_publication as publication, retirement_journal
from .archive_trace import MoveReport
from .collision_work import CollisionWork
from .move_copy_ownership import AutomaticCopyPlacement, MoveCopyAttempt
from .native_child_placement import (
    NativeChildAttempt, NativeChildPlacement, NativeChildRecovery, NativeChildScanFence, NativeChildScope, NativeChildStep,
)
from .placement_boundary import ChildPublicationBoundary, ManualRetryMove
from .placement_observation import LocalMovePublication, _MoveMutationTracker
from .retry_collision_admission import (
    collision_leaf_destination, collision_sources, collision_sources_match, equivalent_leaf, held_collision_leaf_matches,
)
from .retry_move import MoveFromStagingResult, RetiredRetryCollision, RetryCollisionSettlement
from .retry_root_proof import RetryStageRename
from .scan import ScannerProcess
from .placement_artifacts import StagingArtifactScope, staging_artifacts_present
from .settled_copy_recovery import CopyRecoveryPaths


_Owner = TypeVar("_Owner")
_EMPTY_RETIRED_DIRECTORY_SCAN_LIMIT = 128
_EMPTY_RETIRED_DIRECTORY_TREE_LIMIT = 1024
_RETIREMENT_CLEANUP_OUTCOMES = frozenset(("removed", "retained", "skipped", "bounded"))
_RETIREMENT_CLEANUP_REASONS = frozenset((
    "empty_tree", "sidecar", "not_directory", "symlink_reparse", "mount",
    "cross_device", "nonempty", "scan_bound", "tree_bound", "scan_error",
    "race", "rmdir_error",
))
_ReadCopyRecovery = Callable[[MoveCopyAttempt, CopyRecoveryPaths], retirement_journal.PreparedCopyRecovery | None]


class RetryMergeClaim(Protocol):
    def __call__(self, source: str, final: str, source_stat: os.stat_result, final_stat: os.stat_result, *,
                 merge_roots: tuple[str, str] | None = None) -> bool: ...


def _bounded_count(value: int, limit: int) -> int:
    return max(0, min(value, limit)) if type(value) is int else 0


def cleanup_empty_retired_claims(config: str | None, parent: str, logger: Logger, trace: object) -> None:
    for result in retirement_journal.cleanup_empty_legacy_claims(
            config, parent, scan_limit=_EMPTY_RETIRED_DIRECTORY_SCAN_LIMIT, tree_limit=_EMPTY_RETIRED_DIRECTORY_TREE_LIMIT,
            contains_mount=publication.has_linux_mountpoint_at_or_below, sync_parent=publication.sync_directory_if_supported,
    ):
        level = "info" if result.outcome == "removed" else "warning"
        try:
            if (result.outcome in _RETIREMENT_CLEANUP_OUTCOMES and result.reason in _RETIREMENT_CLEANUP_REASONS
                    and isinstance(result.path, str) and result.path
                    and breadcrumb_effectively_enabled(trace, "retirement.cleanup", level)):
                record = getattr(trace, "record", None)
                if callable(record):
                    record("controller", "retirement_cleanup", {
                        "schema": "retirement_cleanup.v1", "outcome": result.outcome, "reason": result.reason,
                        "directory_count": _bounded_count(result.directory_count, _EMPTY_RETIRED_DIRECTORY_TREE_LIMIT),
                        "candidate_count": _bounded_count(result.candidate_count, _EMPTY_RETIRED_DIRECTORY_SCAN_LIMIT),
                        "sidecar_present": bool(result.sidecar_present),
                    }, stage="retirement_cleanup", event_type="diagnostic", category="retirement.cleanup", level=level,
                       corr_id=opaque_trace_correlation(result.path), trace_scope="flow",
                       flow_id=None, file_id=None, path_pair_id=None, path_pair_name=None)
        except Exception:
            pass
        if result.reason == "scan_bound":
            logger.warning("Skipping empty retired-source cleanup in '%s': bounded scan limit reached", parent)
        elif result.outcome == "removed":
            logger.info("Removed empty retired staging claim '%s' after completed publication", result.path)
        elif result.error is not None:
            logger.warning("Retained private source cleanup claim '%s': %s", result.path, result.error)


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
            self, name: str, pair_id: str | None, resolved: tuple[str, str, str, str],
            boundary: publication.PublicationFence | None, scan_fence: LocalMovePublication,
            report: MoveReport, *, breadcrumb_trace: object = None,
            copy_placement: AutomaticCopyPlacement | None = None,
            retired_collision: RetiredRetryCollision | None = None,
    ) -> None:
        self.name, self.pair_id = name, pair_id
        self.staging_root, self.final_root, self.source, self.final = resolved
        self.boundary, self.scan_fence = boundary, scan_fence
        self.report = report
        self.breadcrumb_trace = breadcrumb_trace
        self.copy_placement = copy_placement
        self._retired_collision = retired_collision
        self._required_sources: set[str] | None = None
        self.child = boundary if isinstance(boundary, ChildPublicationBoundary) else None
        self.manual = self.child if isinstance(self.child, ManualRetryMove) else None
        self.pending_final = self.manual.pending_final_verification if self.manual is not None else None
        self.file_id = ModelFile.build_file_id(name, pair_id)
        self.captured_stage = self.manual.captured_stage_placement(self.source, self.final) if self.manual else None
        self.tracker = (self.pending_final.tracker if self.pending_final is not None else
                        _MoveMutationTracker(self.file_id, breadcrumb_trace))
        self.native_only = getattr(boundary, "native_only", False) is True
        self._retirement: publication.RetirementBinding | None = None
        self._native_binding: tuple[NativeChildScope, retirement_journal.NativeRenameBinding] | None = None
        self._native_directory: NativeChildPlacement | None = None
        self._directory_admission_current: Callable[[], bool] | None = None

    def admit_collision(self, collisions: CollisionWork, relatives: tuple[str, ...] | None,
                        retry_claim: collision_claim.CollisionClaim | None) -> bool:
        retired = self._retired_collision
        held = collisions.completed_claim(self.file_id) if retired is None else None
        if retired is None:
            required = collision_sources(self.source, relatives, held if held is retry_claim else None) or None
        else:
            claim = retired.claim
            if (claim.file_id != self.file_id or collision_leaf_destination(self.source, self.final, claim.original) != claim.destination
                    or not collision_claim.retired_collision_is_current(claim)):
                return False
            required = set(retired.required_sources)
        if required is None or not collision_sources_match(self.source, self.final, required, held):
            self.report.warn("Deferring collision retry of '%s': physical staging collision proof is unavailable")
            return False
        self._required_sources = required
        return True

    def prepare_retirement(
            self, configuration: str | None, remote_path: str | None, scanner: ScannerProcess,
            read_copy: _ReadCopyRecovery | None = None,
    ) -> MoveFromStagingResult | None:
        if self.pending_final is not None:
            return None
        roots = self.staging_root, self.final_root
        if (configuration and self.pair_id is not None and isinstance(self.captured_stage, RetryStageRename)
                and self.captured_stage.directory_digest is not None):
            scope = NativeChildScope(self.pair_id, self.name)
            self._native_binding = scope, scope.bind(configuration, remote_path, (*roots, self.source, self.final))
        try:
            journal, context = retirement_journal.placement_journal(
                configuration, self.file_id, remote_path, self.source, self.final, roots,
            )
            self._retirement = publication.RetirementBinding(journal, context, roots, replay_at_entry=True)
            prepare = None
            if (read_copy is not None and self.copy_placement is not None and self.pair_id is not None
                    and os.path.basename(self.name) == self.name and isinstance(scanner, ScannerProcess)):
                lane = self.copy_placement.directory_recovery_attempt()
                if lane is not None:
                    prepare = partial(read_copy, lane, CopyRecoveryPaths(self.source, self.final, journal, roots, context))
            generation = getattr(scanner, "generation", None)
            result = publication.replay_stage_retirement(
                self.source, self.final, self._retirement, self.tracker, self.boundary,
                defer=self.native_only, prepare=prepare,
            )
            if result is True:
                self.scan_fence.recovered(self.tracker, self.final, generation)
                return MoveFromStagingResult.COMPLETED
        except (OSError, ValueError, TypeError, KeyError, publication.MovePublicationDeferred):
            return MoveFromStagingResult.DEFERRED
        if result is False:
            return MoveFromStagingResult.DEFERRED
        if not self.native_only:
            cleanup_empty_retired_claims(configuration, os.path.dirname(self.source), self.report.logger, self.breadcrumb_trace)
        return None

    def source_outcome(self, collisions: CollisionWork) -> MoveFromStagingResult | None:
        src, dst = self.source, self.final
        if (self.pending_final is not None and self.pending_final.retiring) or os.path.exists(src):
            if os.path.normcase(os.path.abspath(src)) == os.path.normcase(os.path.abspath(dst)):
                self.report.result("same_path")
                return MoveFromStagingResult.NO_MOVE_APPLICABLE
            return None
        if self.pending_final is not None:
            return MoveFromStagingResult.DEFERRED
        try:
            if self._retirement is not None and self._retirement.marker_present(src):
                return MoveFromStagingResult.DEFERRED
        except OSError:
            return MoveFromStagingResult.DEFERRED
        if self._required_sources is not None:
            retired = self._retired_collision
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

    def admit_native_directory(self, owners: NativeChildRecovery[_Owner]) -> bool:
        if self._native_binding is None:
            return True
        scope, binding = self._native_binding
        manual, captured = self.manual, self.captured_stage
        assert manual is not None and isinstance(captured, RetryStageRename)
        native = manual.native_placement
        if native is None:
            if manual.run_if_scope_current():
                move = NativeChildPlacement(binding)
                manual.prepare_native_directory(move, captured)
                if manual.native_placement is move:
                    owners.register(NativeChildAttempt(scope, move))
            return False
        if native.binding != binding:
            return False
        step = native.poll()
        if step is NativeChildStep.WAITING:
            manual.waiting_for_copy = True
        if step not in (NativeChildStep.PREPARED, NativeChildStep.FALLBACK):
            return False
        self._native_directory = native
        return True

    def directory_merge(self) -> bool:
        return directory_merge.safe_existing_directory(self.source) and directory_merge.safe_existing_directory(self.final)

    def plan_merge(
            self, owners: NativeChildRecovery[_Owner], claim: collision_claim.CollisionClaim | None,
            peers: Callable[[], tuple[str | None, ...]], remote_source: Callable[[], SystemFile | None],
    ) -> directory_merge.NativeMergePlan | directory_merge.MergePreflight | None:
        if self.pending_final is not None or self.copy_placement is None or self.pair_id is None:
            return None
        plan = owners.merge_plan(self.pair_id, self.name)
        if plan is not None:
            if (self.source, self.final) == (plan.scope.source, plan.scope.final):
                return plan
            owners.finish_merge_plan(self.pair_id, plan)
        return directory_merge.prepare_merge(
            self.name, self.source, self.final, self.staging_root, self.final_root, peers, remote_source,
            self.copy_placement, claim,
        )

    def admissible_stage(self, has_artifact: Callable[[str, str, str], bool]) -> bool:
        if (self.pending_final is not None or self.captured_stage is not None
                or not has_artifact(self.staging_root, self.source, self.tracker.file_id)):
            return True
        self.report.warn(
            "Deferring move of '%s' from staging '%s' to '%s': staging source still has an lftp temp artifact",
            self.staging_root, self.final_root,
        )
        self.report.result("deferred_temp_files")
        return False

    def publish(
            self, scanner: ScannerProcess, collisions: CollisionWork, *,
            held_claim: Callable[[], collision_claim.CollisionClaim | None], claim_leaf: RetryMergeClaim | None,
            planned: directory_merge.MergeCommit | None, claim_limit: int,
    ) -> MoveFromStagingResult | RetryCollisionSettlement:
        src, dst = self.source, self.final
        if self.pending_final is not None:
            self.scan_fence.invalidation = self.pending_final.invalidation
            self.pending_final.invalidation = None
            assert self.manual is not None
            self.manual.settle_final_verification(src, dst)
        else:
            self.scan_fence.begin(getattr(scanner, "generation", None))
            if planned is not None or self.directory_merge():
                if self.manual is not None:
                    # The manual route owns an absent destination. A new tree needs collision admission.
                    return MoveFromStagingResult.DEFERRED
                retired = self._retired_collision
                receipt = retired.merge_receipt if retired is not None else None
                copy = self.copy_placement if self.copy_placement is not None else self.boundary
                scratch = getattr(copy, "active_scratch_directory", None)
                merge = directory_merge.DirectoryMerge(
                    self.pair_id, self.tracker, self.report.logger,
                    partial(publish_bound_stage, mutation_tracker=self.tracker, automatic_move_boundary=self.boundary,
                            copy_placement=self.copy_placement),
                    collisions, claim_leaf=claim_leaf, held_claim=held_claim,
                    scratch_directory=scratch if callable(scratch) else None, required_sources=self._required_sources,
                    defer_sync=retired is not None and self.scan_fence.invalidation is not None,
                    resume=dict(receipt.remaining_children) if receipt is not None else None, claim_limit=claim_limit,
                )
                result = merge.run(src, dst, planned=planned)
                if isinstance(result, publication.MergedDirectorySync):
                    return self.merge_settlement(scanner, result)
                if result is not MoveFromStagingResult.COMPLETED:
                    return result
            elif self._required_sources is not None and equivalent_leaf(os.lstat(src), os.lstat(dst)):
                if collisions.cached_outcome(src, dst) is not None:
                    return MoveFromStagingResult.CONFLICT
                collisions.compare_leaf(src, dst, self.pair_id, self.tracker)
                return MoveFromStagingResult.DEFERRED
            else:
                publish_bound_stage(src, dst, self.tracker, self.boundary, copy_placement=self.copy_placement,
                                    retirement=self._retirement, native_directory=self._native_directory)
                self.tracker.mutated()
        self.scan_fence.completed(self.tracker, dst)
        return MoveFromStagingResult.COMPLETED

    def completed_scan_due(self, record: Callable[..., None]) -> bool:
        scan_deferred = self.child is not None and self.child.defer_completed_scan()
        self.report.moved(record, scan_deferred)
        return not scan_deferred

    def merge_settlement(
            self, scanner: ScannerProcess, sync: publication.MergedDirectorySync, *,
            empty: publication.EmptyDirectoryMerge | None = None, floor: int | None = None,
    ) -> RetryCollisionSettlement:
        retired = self._retired_collision
        assert retired is not None and self.scan_fence.invalidation is not None
        root, token = self.scan_fence.invalidation
        return RetryCollisionSettlement(
            root=root, pair_id=retired.authority.target.pair_id, scanner=scanner, invalidation=token,
            tracker=self.tracker, command=None, retired=retired, merge_sync=sync, empty_merge=empty, empty_merge_floor=floor,
        )

    def prepare_retry_merge(
            self, scanner: ScannerProcess, collisions: CollisionWork, claim_leaf: RetryMergeClaim | None, depth: int,
    ) -> RetryCollisionSettlement | MoveFromStagingResult | None:
        retired = self._retired_collision
        if self.pending_final is not None or (claim_leaf is None and retired is None) or not self.directory_merge():
            return None
        if claim_leaf is not None and self._required_sources and sys.platform.startswith("linux"):
            source = min(self._required_sources, key=lambda path: os.path.relpath(path, self.source).split(os.sep))
            final = collision_leaf_destination(self.source, self.final, source)
            if final is not None:
                try:
                    src_info, dst_info = os.lstat(source), os.lstat(final)
                except OSError:
                    pass
                else:
                    if (equivalent_leaf(src_info, dst_info) and collisions.cached_outcome(source, final) is None
                            and claim_leaf(source, final, src_info, dst_info, merge_roots=(self.source, self.final))):
                        return MoveFromStagingResult.DEFERRED
        if (retired is None or retired.required_sources or retired.merge_fallback or not isinstance(scanner, ScannerProcess)
                or not collisions.idle() or collisions.settlement is not None):
            return None
        target = retired.authority.target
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
        return self.merge_settlement(scanner, empty.receipt, empty=empty, floor=snapshot[2])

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
            attempt = owners.find(self.file_id)
            assert self._native_directory is not None and attempt is not None and attempt.placement is self._native_directory
            self._native_directory.mark_directory_renamed()
            attempt.directory_command = self.manual.command
            attempt.directory_admission_current = self._directory_admission_current
            if self.scan_fence.invalidation is not None and isinstance(scanner, ScannerProcess):
                attempt.fence = NativeChildScanFence(scanner, scanner.session_token, self.scan_fence.invalidation[1])
                self.scan_fence.take_invalidation()
        self.scan_fence.finish_unsettled(self.tracker.outcome)
