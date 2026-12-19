"""Own the comparison, cancellation and settlement of private collision claims."""

from __future__ import annotations

from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import AbstractContextManager, suppress
from dataclasses import dataclass, field, replace
from datetime import datetime
from enum import Enum, auto
import os
import time
from threading import Event, Lock
from typing import TYPE_CHECKING, Callable, Literal, NamedTuple, Optional

from . import collision_claim, directory_merge
from .collision_claim import CollisionClaim, CollisionSettlement, PreparedCollisionSidecar
from .model_query import model_scope_id, scoped_file_path
from .placement_artifacts import StagingArtifactBlocked, StagingArtifactScope
from .placement_observation import _MoveMutationOutcome, _MoveMutationTracker
from .placement_publication import EmptyMergeDisposition, FirstCollisionTree, MergedDirectorySync
from .scan.scanner_process import force_scan_with_caller
from .queue_admission import observe_queue_collision
from .queue_collision import (
    CollisionLeafReaders, CollisionRefusal, QueueCollisionBatch, QueueCollisionPlan, check_collision_mounts,
    decide_collision_preflight,
)
from .queue_retry import DeferredQueueIntent, DeferredQueueRetirement
from .retry_move import RetainCollisionClaim, RetiredRetryCollision, RetryCollisionSettlement
from .storage_geometry import (
    linux_mountinfo_roots, local_path_pairs_overlap, path_is_within, resolve_placement_paths, retry_root_layout_is_disjoint,
)

if TYPE_CHECKING:
    from logging import Logger

    from model.transfer import TransferStatus
    from model import ModelFile
    from .command import Command
    from .collision_claim import Signature
    from .model_builder import ModelBuilder
    from .queue_admission import QueueCollisionObservation
    from .queue_collision import CollisionLeaf, CollisionLeafTrace
    from .queue_retry import DeferredQueueOwner, InitialScanHandoff
    from .retry_move import RetryCollisionDecision
    from .retry_root_proof import RootProofAuthority, RootProofTarget
    from .scan import ScannerProcess
    from .scan.authority import ScanToken


_COLLISION_RETRY_SECONDS = 0.25


@dataclass(slots=True)
class RetryFirstClaim:
    command: Command | None
    target: RootProofTarget
    scanner: ScannerProcess
    admitted_statuses: list[TransferStatus] | None
    publication_epoch: int
    requested_census: bool = False

    @property
    def file_id(self) -> str:
        return self.target.file_id

    @property
    def path_pair_id(self) -> str:
        return self.target.pair_id


@dataclass(slots=True)
class CollisionPreparation:
    intent: DeferredQueueIntent | RetryFirstClaim
    root: str
    source: str
    destination: str
    source_signature: Signature
    destination_signature: Signature
    epoch: int
    lifecycle: int
    scan_token: tuple[str, int]
    invalidation: int | None
    tracker: _MoveMutationTracker
    trace: CollisionLeafTrace
    cancelled: Event = field(default_factory=Event)
    future: Future[collision_claim.PreparedCollisionSidecar | CollisionClaim | None] | None = None
    sidecar: collision_claim.PreparedCollisionSidecar | None = None
    restore: Future[None] | None = None
    retry_restore_at: float = 0.0
    merge_roots: tuple[str, str] | None = None
    prefix_tracker: _MoveMutationTracker | None = None
    rename_admitted: bool = False
    queue_mount_roots: tuple[str, str] | None = None
    queue_name: str | None = None

    @property
    def mutated(self) -> bool:
        return any(tracker is not None and tracker.outcome != _MoveMutationOutcome.NO_MUTATION
                   for tracker in (self.tracker, self.prefix_tracker))

    def begin_invalidation(self, generation: object, begin: Callable[[str, str | None, int], int | None]) -> bool:
        if self.invalidation is None and type(generation) is int:
            self.invalidation = begin(self.root, self.intent.path_pair_id, generation)
        return self.invalidation is not None


@dataclass(slots=True, kw_only=True)
class QueueCollisionTerminal(collision_claim.CollisionTerminalFence):
    intent: DeferredQueueIntent
    lifecycle: int
    batch: QueueCollisionBatch
    index: int


@dataclass(slots=True)
class PendingSettlement:
    claim: CollisionClaim
    epoch: int
    settled: Future[None] = field(default_factory=Future)
    attempt: Future[CollisionSettlement | MergedDirectorySync | EmptyMergeDisposition | bool | None] | None = None
    retry_at: float = 0.0
    scope: collision_claim.CollisionTerminalFence | None = None
    cancelled: Event = field(default_factory=Event)
    synchronous: bool = False

    @property
    def merging(self) -> bool:
        return isinstance(self.scope, RetryCollisionSettlement) and self.scope.merge_sync is not None


class CollisionReadError(Enum):
    NOTIFY = auto()


@dataclass(frozen=True)
class CollisionCompletion:
    result: CollisionSettlement | MergedDirectorySync | EmptyMergeDisposition | bool | None
    superseded: bool

    @property
    def comparison(self) -> CollisionSettlement | None:
        return self.result if isinstance(self.result, CollisionSettlement) else None

    def retry_decision(self, scope: RetryCollisionSettlement) -> RetryCollisionDecision | None:
        if scope.merge_sync is None:
            result = self.comparison
            assert result is not None
            return scope.after_comparison(result, self.superseded)
        if scope.empty_merge is not None and not self.superseded:
            if self.result is EmptyMergeDisposition.FALLBACK:
                return replace(scope.retired, merge_fallback=True)
            if self.result is EmptyMergeDisposition.STAGING_ARTIFACT:
                return scope.RETRY_LATER
            if isinstance(self.result, MergedDirectorySync):
                scope.merge_sync = self.result
        return scope.after_verification(superseded=self.superseded, confirmed=self.result is not False, now=time.monotonic())


@dataclass(frozen=True, slots=True)
class RetryCollisionObservation:
    target_current: bool
    successor_confirmed: bool | None = None  # None if the bound successor cannot be observed.


@dataclass(frozen=True, slots=True)
class RetryCollisionHandoff:
    command: Command | None
    released_claim: CollisionClaim | None
    released_authority: RootProofAuthority | None
    settled: Future[None]


_ResolveCollisionPaths = Callable[[str, str | None], tuple[str, str, str, str] | None]
_FinishInvalidation = Callable[[str, str | None, int, bool, datetime | None], None]
_EmptyMergeJob = Callable[[PendingSettlement, RetryCollisionSettlement], EmptyMergeDisposition | MergedDirectorySync | bool]


class QueueClaimBinding(NamedTuple):
    intent: DeferredQueueIntent
    claim: CollisionClaim


class CollisionWork:
    def __init__(self, wake: Callable[[], None], logger: Logger) -> None:
        self.wake = wake
        self.logger = logger
        self.lock = Lock()
        self.epoch = 0
        self._executor: ThreadPoolExecutor | None = None
        self._opening: tuple[str, str] | None = None
        self._closing = False
        self.preparation: CollisionPreparation | None = None
        self.claim: CollisionClaim | None = None
        self.comparison: Future[collision_claim.Comparison] | None = None
        self.terminal_key: collision_claim.ClaimKey | None = None
        self.terminal_outcome: str | None = None
        self.cancelled: Event | None = None
        self.settlement: PendingSettlement | None = None

    def has_pending_work(self) -> bool:
        return self.preparation is not None or self.settlement is not None or self.comparing()

    def comparing(self) -> bool:
        return (future := self.comparison) is not None and not future.done()

    def waiting_for_queue(self, intent: DeferredQueueIntent) -> bool:
        """A parked command resumes once its owner has handed back the claim."""
        if (owner := self.preparation) is not None and owner.intent is intent:
            return True
        scope = getattr(self.settlement, "scope", None)
        if isinstance(scope, QueueCollisionTerminal) and scope.intent is intent:
            return True
        return self.comparing()

    def match_queue_claim(self, intent: DeferredQueueIntent, resolve_paths: _ResolveCollisionPaths) -> bool | None:
        """Bind private claim custody to the exact selected Queue namespace."""
        claim = self.claim
        if claim is None:
            return None if self.comparing() else False
        if not isinstance(claim, CollisionClaim) or not isinstance(claim.file_id, str):
            return None
        pair_id = intent.path_pair_id
        if (pair_id is None or claim.pair_id is None) and claim is not intent.prepared_collision_claim:
            return None
        if (claim.file_id, claim.pair_id) != (intent.file_id, pair_id):
            return False
        try:
            name = scoped_file_path(model_scope_id(pair_id), intent.file_id)
            resolved = resolve_paths(name, pair_id)
        except Exception:
            return None
        if resolved is None:
            return None
        return path_is_within(claim.original, resolved[2]) and path_is_within(claim.destination, resolved[3])

    def queue_preflight(
            self, file: ModelFile, command: Command, intent: DeferredQueueIntent | None, model: ModelBuilder,
            observation: QueueCollisionObservation | None, *, intents: DeferredQueueOwner,
            resolve_paths: _ResolveCollisionPaths,
            read_stop: Callable[[str, str | None], bool],
            read_joined_scan: Callable[[DeferredQueueIntent], InitialScanHandoff | None],
    ) -> QueueCollisionPlan:
        """Rule on the private claim before reading or trusting the model view."""
        file_id = file.file_id
        unknown = "collision_claim_identity_unknown"

        def candidate() -> DeferredQueueIntent:
            owner = DeferredQueueIntent(command, file_id, file.path_pair_id)
            try:
                owner.stop_marker_at_defer = read_stop(file.full_path, file.path_pair_id)
            except Exception:
                owner.begin_retirement("stop_state_unknown")
                intents.retain(owner)
                self.logger.warning("Queue collision preflight stop-state lookup failed", exc_info=True)
            return owner

        preparation, settlement = self.preparation, self.settlement
        if (preparation is not None or settlement is not None) and not self.idle():
            paths = resolve_paths(file.full_path, file.path_pair_id)
            if paths is not None and self.overlaps(paths[2], paths[3]):
                owner = preparation.intent if preparation is not None else intent
                if isinstance(owner, DeferredQueueIntent) and (
                        owner.file_id == file_id if preparation is not None else
                        self.match_queue_claim(owner, resolve_paths) is True):
                    return QueueCollisionPlan("wait", "comparison_pending", owner, observation)
                return QueueCollisionPlan("reject", unknown, intent, observation)
        matched = False
        if self.claim is not None:
            owner = intent or candidate()
            if intent is None and owner.stop_requested:
                return QueueCollisionPlan("reject", "stop_state_unknown", owner, observation)
            matched = self.match_queue_claim(owner, resolve_paths)
            if matched is None:
                return QueueCollisionPlan("reject", unknown, owner, observation)
            if matched:
                intent = owner
        elif self.comparison is not None:
            return QueueCollisionPlan("reject", unknown, intent, observation)
        if intent is not None and intent.phase in ("rescan", "initial_rescan"):
            if read_joined_scan(intent) is None:
                return QueueCollisionPlan("deferred", "scoped_rescan_pending", intent, observation)
            if intent.phase == "initial_rescan":
                intent = intents.resume_collision(intent)
            elif matched:
                intent.phase = "collision"
        if intent is not None and intent.phase == "collision" and (matched or intent.collision_leaf_batch is not None):
            route, reason = ("wait", "comparison_pending") if matched and self.comparing() else ("advance", "")
            return QueueCollisionPlan(route, reason, intent, observation)

        if observation is None or observation.verified_file_id != file_id:
            observation = observe_queue_collision(file_id, model, name=file.full_path, pair_id=file.path_pair_id)
        comparing = False
        successor = None
        if observation.verified_file_id == file_id:
            if observation.unresolved:
                if intent is None:
                    intent = candidate()
                    if intent.stop_requested:
                        return QueueCollisionPlan("reject", "stop_state_unknown", intent, observation)
                comparing = self._comparing_queue(file, resolve_paths)
            elif intent is not None and (successor := intent.collision_leaf_batch) is not None and not successor.awaiting_successor:
                return QueueCollisionPlan("reject", "collision_authority_stale", intent, observation)
        route, reason = decide_collision_preflight(observation, file_id, file.is_dir, intent, comparing)
        return QueueCollisionPlan(route, reason, intent, observation, successor)

    def _comparing_queue(self, file: ModelFile, resolve_paths: _ResolveCollisionPaths) -> bool:
        if not self.comparing():
            return False
        try:
            return self.active_at(file.full_path, file.path_pair_id, resolve_paths) and self.comparing()
        except Exception:
            return False

    def active_at(self, name: str, pair_id: str | None, resolve_paths: _ResolveCollisionPaths) -> bool:
        if self.idle():
            return False
        paths = resolve_paths(name, pair_id)
        return paths is not None and self.overlaps(paths[2], paths[3])

    def idempotent_queue_claim(
            self, command: Command, file: ModelFile, stopped: bool, resolve_paths: _ResolveCollisionPaths,
    ) -> tuple[DeferredQueueIntent | None, QueueClaimBinding | None]:
        """Keep exact or ambiguous private custody on an already-accepted Queue."""
        claim = self.claim
        if claim is None and not self.comparing():
            return None, None
        intent = DeferredQueueIntent(command, file.file_id, file.path_pair_id, stop_marker_at_defer=stopped)
        matched = self.match_queue_claim(intent, resolve_paths)
        if matched is False:
            return None, None
        return intent, QueueClaimBinding(intent, claim) if matched and claim is not None and claim is self.claim else None

    def restore_queue(self, intent: DeferredQueueIntent, resolve_paths: _ResolveCollisionPaths, *,
                      bound: QueueClaimBinding | None = None) -> DeferredQueueRetirement:
        """Settle only the selected Queue's preparation or exact collision claim."""
        preparation = self.preparation
        if preparation is not None and isinstance(preparation.intent, DeferredQueueIntent) and preparation.intent.file_id == intent.file_id:
            preparation.cancelled.set()
            return DeferredQueueRetirement.RESTORING
        claim = self.claim
        matched = True if bound is not None and bound.intent is intent and bound.claim is claim else self.match_queue_claim(intent, resolve_paths)
        if matched is True:
            if claim is None:
                matched = self.claim is not None
            elif (receipt := self.request_restore(claim)) is not None:
                return DeferredQueueRetirement.RETIRED if receipt.done() else DeferredQueueRetirement.RESTORING
            else:
                matched = self.match_queue_claim(intent, resolve_paths)
        return DeferredQueueRetirement.RETIRED if matched is False else DeferredQueueRetirement.BLOCKED

    def queue_leaf(
            self, intent: DeferredQueueIntent, readers: CollisionLeafReaders, token: ScanToken,
            inventory: Callable[[], object] | None, limit: int, trace: CollisionLeafTrace, *, fingerprint: str | None,
    ) -> tuple[QueueCollisionBatch, CollisionLeaf | None, CollisionClaim | None]:
        """Use one claim observation for the selected leaf and choose whether it may be compared again."""
        claim = self.claim
        batch, leaf = QueueCollisionBatch.advance(intent, readers, token, inventory, limit, trace,
                                                 fingerprint=fingerprint, claim=claim)
        if leaf is not None and claim is None:
            trace.gate = "cached_conflict"
            if self.cached_outcome(*leaf.paths) is not None:
                raise CollisionRefusal("collision_conflict")
        return batch, leaf, claim

    def idle(self) -> bool:
        settlement = self.settlement
        return (self._opening is None and self.claim is None and self.comparison is None and self.preparation is None
                and (settlement is None or not settlement.merging))

    def cached_outcome(self, source: str, destination: str) -> Optional[str]:
        try:
            key = collision_claim.current_key(source, destination)
        except OSError:
            return None
        if self.terminal_key == key:
            return self.terminal_outcome
        return None

    def completed_claim(self, file_id: str) -> CollisionClaim | None:
        claim, future = self.claim, self.comparison
        if claim is not None and claim.file_id == file_id and future is not None and future.done() and self.settlement is None:
            return claim
        return None

    def retain_retry_continuation(self, command: Command, prior: CollisionClaim | None) -> bool:
        settlement = self.settlement
        if (settlement is not None and isinstance(settlement.scope, RetryCollisionSettlement)
                and settlement.scope.merge_sync is not None and settlement.claim is prior):
            if settlement.scope.command is None:
                settlement.scope.command = command
            return settlement.scope.command is command
        preparation = self.preparation
        return (preparation is not None and isinstance(preparation.intent, RetryFirstClaim)
                and preparation.intent.command is command)

    def compare_leaf(
            self, source: str, destination: str, path_pair_id: Optional[str] = None,
            mutation_tracker: Optional[_MoveMutationTracker] = None,
            *, expected_source_signature: Optional[tuple] = None,
            expected_destination_signature: Optional[tuple] = None,
            claim_diagnostic: Optional[Callable[..., None]] = None,
    ) -> Literal["pending"]:
        def mark(value: str, error: Optional[Exception] = None, **outcomes) -> None:
            try:
                if claim_diagnostic is not None:
                    claim_diagnostic(value, error, **outcomes)
            except Exception:
                pass

        with self.lock:
            busy = self._closing or not self.idle()
            if not busy:
                self._opening = source, destination
        if busy:
            mark("busy")
            return "pending"

        # Sidecar writes and claim renames can stall. Keep the reservation
        # visible until handoff or restoration after concurrent shutdown.
        ready = None
        try:
            file_id = mutation_tracker.file_id if mutation_tracker is not None else None
            claim = collision_claim.begin_comparison(
                source, destination, path_pair_id, file_id if isinstance(file_id, str) else None, mutation_tracker,
                expected_source_signature, expected_destination_signature, self.logger, claim_diagnostic,
            )
            with self.lock:
                ready = None if self._closing else self.start_comparison(claim, Event(), mark)
                if ready is not None:
                    self._opening = None
            if ready is None:
                claim.restore_cancelled()
            else:
                ready()
        finally:
            if ready is None:
                with self.lock:
                    self._opening = None
        return "pending"

    def executor(self) -> ThreadPoolExecutor:
        if self._executor is None:
            self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="seedsync-collision")
        return self._executor

    def _submit(self, task: Callable, *args, **kwargs) -> Future | None:
        """Submit under the ownership lock. A refused lane cannot serve the next turn."""
        executor = self.executor()
        try:
            return executor.submit(task, *args, **kwargs)
        except RuntimeError as error:
            self._executor = None
            # An accepted comparison must finish before restoration on a new lane.
            executor.shutdown(wait=False, cancel_futures=self.comparison is None or self.comparison.done())
            self.logger.warning("Collision worker refused submission: %s", error)
            return None

    def _watch(self, future: Future) -> None:
        future.add_done_callback(lambda _: self.wake())

    def _start_rename(self, owner: CollisionPreparation, receipt: PreparedCollisionSidecar) -> Future | None:
        """Called under the preparation lock and the current command and scan permits."""
        owner.trace.gate = "claim"
        future = self._submit(
            collision_claim.begin_comparison, owner.source, owner.destination, owner.intent.path_pair_id,
            owner.intent.file_id, owner.tracker, owner.source_signature, owner.destination_signature,
            self.logger, owner.trace.record_claim, cancelled=owner.cancelled, prepared=receipt,
        )
        if future is None:
            return None
        owner.future, owner.rename_admitted = future, True
        return future

    def start_preparation(self, owner: CollisionPreparation,
                          prepare: Callable[[], PreparedCollisionSidecar | None]) -> bool:
        with self.lock:
            if self._closing or not self.idle():
                return False
            self.preparation = owner
            try:
                owner.future = future = self._submit(prepare)
            except Exception:
                self.preparation = None
                raise
            if future is None:
                self.preparation = None
                return False
        self._watch(future)
        return True

    def prepare_claim(
            self, owner: CollisionPreparation, staging: str, final: str, peers: tuple[str | None, ...], *,
            merge_depth: int, remove_merge_prefix: Callable[[CollisionPreparation, FirstCollisionTree], None],
    ) -> bool:
        """Keep topology, physical Queue evidence and sidecar preparation on the collision worker."""
        queued, pair_id = isinstance(owner.intent, DeferredQueueIntent), owner.intent.path_pair_id

        def prepare() -> PreparedCollisionSidecar | None:
            if owner.queue_mount_roots is not None:
                if owner.cancelled.is_set():
                    return None
                check_collision_mounts(owner.queue_mount_roots, owner.trace)
                owner.trace.gate = "claim"
                if owner.cancelled.is_set():
                    return None
            try:
                mounts = linux_mountinfo_roots()
            except (OSError, ValueError):
                return None
            if not retry_root_layout_is_disjoint(owner.root, staging, final, peers, mounts, compare_only=queued):
                return None
            if queued:
                relative = os.path.relpath(owner.source, staging)
                paths = resolve_placement_paths(staging, final, relative, legacy_lookup=True)
                if (paths is None or paths[2:] != (owner.source, owner.destination)
                        or not collision_claim.signatures_match(collision_claim.path_signature(owner.source), owner.source_signature)
                        or not collision_claim.signatures_match(collision_claim.path_signature(owner.destination), owner.destination_signature)):
                    raise CollisionRefusal("collision_authority_stale")
            merge_tree = None
            if owner.merge_roots is not None:
                assert isinstance(owner.intent, RetryFirstClaim)
                target = owner.intent.target
                merge_tree = FirstCollisionTree.bind(
                    *owner.merge_roots, owner.source, owner.destination, merge_depth,
                    artifacts=StagingArtifactScope(target.staging_root, owner.merge_roots[0], target.remote),
                )
                if merge_tree is None:
                    return None
                if merge_tree.preceding is not None:
                    remove_merge_prefix(owner, merge_tree)
                merge_tree.verify()
            sidecar = collision_claim.prepare_sidecar(
                owner.source, pair_id, owner.tracker, owner.trace.record_claim, owner.cancelled,
            )
            return replace(sidecar, merge_tree=merge_tree) if merge_tree is not None else sidecar

        return self.start_preparation(owner, prepare)

    def settle_preparation(
            self, *, current: Callable[[CollisionPreparation], bool],
            permit_rename: Callable[[CollisionPreparation], AbstractContextManager[bool | None]],
            begin_invalidation: Callable[[CollisionPreparation], bool], finish_invalidation: _FinishInvalidation,
    ) -> tuple[Command, CollisionClaim | None] | None:
        """Join completed worker evidence, preserving custody until restore or comparison owns it."""
        owner = self.preparation
        if owner is None:
            return None
        intent = owner.intent
        retry = isinstance(intent, RetryFirstClaim)
        restoring = owner.restore is not None
        future = owner.restore if restoring else owner.future
        if future is None or not future.done():
            return None
        stale = (restoring or owner.cancelled.is_set() or owner.epoch != self.epoch
                 or (not retry and intent.stop_requested) or not current(owner))
        failed = False
        try:
            result = future.result()
        except Exception as error:
            if restoring:
                if not isinstance(error, OSError):
                    raise
                owner.restore = None
                owner.retry_restore_at = time.monotonic() + _COLLISION_RETRY_SECONDS
                return None
            result, failed = None, True
            blocked = isinstance(error, StagingArtifactBlocked)
            decision = RetryCollisionSettlement.RETRY_LATER if blocked else RetryCollisionSettlement.IO_FAILURE
            if not stale and not blocked:
                owner.trace.record_failure(error)
                if not retry:
                    intent.collision_claim_failure = owner.trace
        else:
            decision = RetainCollisionClaim.FALLBACK if result is None and owner.sidecar is None else \
                RetryCollisionSettlement.RETRY_LATER
        if isinstance(result, PreparedCollisionSidecar):
            owner.sidecar = result
            if not stale:
                submitted = None
                with permit_rename(owner) as permitted:
                    if permitted is None:
                        return None
                    if permitted:
                        with self.lock:
                            if (self.preparation is owner and owner.epoch == self.epoch and not owner.cancelled.is_set()
                                    and (retry or not intent.stop_requested) and begin_invalidation(owner)):
                                submitted = self._start_rename(owner, result)
                if submitted is not None:
                    self._watch(submitted)
                    return None
            stale = True
        claim = result if isinstance(result, CollisionClaim) else None
        if stale:
            decision = RetryCollisionSettlement.SUPERSEDED
        if not restoring and (stale or failed) and (claim is not None or owner.sidecar is not None):
            owner.cancelled.set()
            with self.lock:
                if self._closing or self.preparation is not owner or time.monotonic() < owner.retry_restore_at:
                    return None
                owner.restore = self._submit(self.restore_preparation, owner)
                if owner.restore is None:
                    owner.retry_restore_at = time.monotonic() + _COLLISION_RETRY_SECONDS
                    return None
            self._watch(owner.restore)
            return None
        if not retry and not intent.stop_requested and decision in (
                RetryCollisionSettlement.SUPERSEDED, RetainCollisionClaim.FALLBACK):
            intent.collision_claim_failure = owner.trace
        register = None
        with self.lock:
            if self.preparation is not owner:
                return None
            if owner.invalidation is not None:
                finish_invalidation(owner.root, intent.path_pair_id, owner.invalidation, owner.mutated, datetime.now())
            self.preparation = None
            if claim is not None:
                if not retry:
                    intent.prepared_collision_claim = claim
                register = self.start_comparison(claim, owner.cancelled, owner.trace.record_claim)
        if register is not None:
            register()
        if retry and intent.command is not None:
            command, intent.command = intent.command, None
            command.retry_collision_result = decision
            return command, claim
        return None

    def start_comparison(
            self, claim: CollisionClaim, cancelled: Event, mark: Callable[[str], None],
    ) -> Callable[[], None]:
        self.claim = claim
        self.terminal_key = None
        self.terminal_outcome = None
        self.cancelled = cancelled
        mark("executor_create")
        mark("executor_submit")
        future = self._submit(claim.compare, cancelled)
        if future is None:
            # The rename already happened. Use the normal inconclusive-result
            # path to restore that exact claim without caching a mismatch.
            future = Future()
            future.set_result(("unavailable", claim.source_signature, claim.destination_signature))
        self.comparison = future
        mark("executor_callbacks")

        return lambda: self._watch(future)

    def restore_preparation(self, owner: CollisionPreparation) -> None:
        result = None
        with suppress(Exception):
            result = owner.future.result()
        try:
            if isinstance(result, CollisionClaim):
                result.restore_cancelled()
            else:
                sidecar = result if isinstance(result, PreparedCollisionSidecar) else owner.sidecar
                if sidecar is not None:
                    sidecar.recover_cancelled(
                        owner.intent.path_pair_id, owner.source_signature,
                        may_have_moved=owner.invalidation is not None and owner.tracker.outcome != _MoveMutationOutcome.NO_MUTATION,
                    )
        except OSError as error:
            self.logger.error("Retained cancelled collision claim for '%s': %s", owner.source, error)
            raise

    def clear(self, result: collision_claim.CollisionSettlement | None = None) -> None:
        self.comparison = None
        self.claim = None
        self.terminal_key = result.terminal_key if result is not None else None
        self.terminal_outcome = result.terminal_outcome if result is not None else None
        self.cancelled = None
        self.settlement = None

    def request_restore(self, claim: CollisionClaim) -> Future[None] | None:
        """Join one cancellation of the current claim on its existing worker lane."""
        with self.lock:
            if self.claim is not claim:
                return None
            cancellation = self.settlement
            if cancellation is None or not self.current(cancellation):
                self.settlement = cancellation = PendingSettlement(
                    claim, self.epoch,
                    cancelled=self.cancelled or Event(),
                )
            cancellation.cancelled.set()
            attempt = cancellation.attempt
            if cancellation.synchronous or (attempt is not None and (cancellation.scope is not None or not attempt.done())) or \
                    time.monotonic() < cancellation.retry_at:
                return cancellation.settled
            # The existing single worker keeps restoration after comparison.
            executor = self._executor
            comparison = self.comparison
            if executor is None and comparison is not None and not comparison.done():
                return cancellation.settled
            cancellation.attempt = attempt = self._submit(self.restore_cancelled, cancellation)
            if attempt is None:
                cancellation.retry_at = time.monotonic() + _COLLISION_RETRY_SECONDS
                return cancellation.settled
        self._watch(attempt)
        return cancellation.settled

    def restore_cancelled(self, cancellation: PendingSettlement) -> collision_claim.CollisionSettlement | None:
        claim = cancellation.claim
        with self.lock:
            if not self.current(cancellation):
                return
        if cancellation.scope is not None and cancellation.scope.retirement_pending:
            return collision_claim.finish_collision_retirement(claim, cancellation.scope.tracker)
        try:
            claim.restore_cancelled()
        except OSError as error:
            if cancellation.scope is not None:
                raise
            self.logger.error("Retained cancelled collision claim '%s' for '%s' versus '%s': %s",
                              claim.private, claim.original, claim.destination, error)
            with self.lock:
                cancellation.retry_at = time.monotonic() + _COLLISION_RETRY_SECONDS
            return
        if cancellation.scope is not None:
            cancellation.scope.tracker.mutated()
            return collision_claim.CollisionSettlement("cancelled")
        if self.release(cancellation):
            cancellation.settled.set_result(None)

    def current(self, cancellation: PendingSettlement) -> bool:
        return self.settlement is cancellation and \
            self.claim is (None if cancellation.merging else cancellation.claim) and \
            self.epoch == cancellation.epoch

    def advance_terminal(
            self, *, observe_retry: Callable[[RetryCollisionSettlement], RetryCollisionObservation],
            queue_current: Callable[[QueueCollisionTerminal], bool], refresh_requested: Callable[[], bool],
            finish_invalidation: _FinishInvalidation, scan_window: float, enqueue_retry: Callable[[Command], None],
    ) -> RetryCollisionHandoff | DeferredQueueIntent | None:
        """Advance only the current native receipt or its pending scan verification."""
        settlement = self.settlement
        if settlement is None or settlement.synchronous or not self.current(settlement):
            return None
        scope, attempt = settlement.scope, settlement.attempt
        if isinstance(scope, RetryCollisionSettlement):
            observed = observe_retry(scope)
            if not observed.target_current:
                settlement.cancelled.set()
            if scope.scan_deadline is not None:
                decision = scope.after_verification(
                    superseded=settlement.cancelled.is_set() or observed.successor_confirmed is None,
                    confirmed=observed.successor_confirmed is True, now=time.monotonic(),
                )
                return self._release_retry(settlement, scope, decision)
            if scope.merge_sync is not None and attempt is None:
                if scope.empty_merge is not None:
                    finish_invalidation(scope.root, scope.pair_id, scope.invalidation, False, None)
                    return self._release_retry(settlement, scope, scope.RETRY_LATER)
                if (command := scope.take_command(scope.RETRY_LATER)) is not None:
                    enqueue_retry(command)
                self._submit_merge_sync(settlement)
                return None

        completed = self._harvest_terminal(settlement, refresh_requested)
        if completed is None or not self.current(settlement):
            return None
        if completed is CollisionReadError.NOTIFY:
            if isinstance(scope, QueueCollisionTerminal):
                return scope.intent
            if isinstance(scope, RetryCollisionSettlement) and (command := scope.take_command(scope.IO_FAILURE)) is not None:
                enqueue_retry(command)
            return None

        assert scope is not None
        synced_merge = isinstance(scope, RetryCollisionSettlement) and scope.merge_sync is not None and scope.empty_merge is None
        finish_invalidation(scope.root, scope.pair_id, scope.invalidation,
                            synced_merge or scope.tracker.outcome is not _MoveMutationOutcome.NO_MUTATION, datetime.now())
        if isinstance(scope, QueueCollisionTerminal):
            assert completed.comparison is not None
            authorized = (not settlement.cancelled.is_set() and not scope.intent.stop_requested
                          and not refresh_requested() and queue_current(scope))
            self._finish_queue(settlement, scope, completed.comparison, authorized=authorized)
            return None

        assert isinstance(scope, RetryCollisionSettlement)
        decision = completed.retry_decision(scope)
        if decision is None:
            scope.scan_deadline = time.monotonic() + scan_window
            try:
                force_scan_with_caller(scope.scanner, scope.pair_id, caller="final_move")
            except Exception:
                decision = scope.SCAN_UNAVAILABLE
        return self._release_retry(settlement, scope, decision, completed.comparison)

    def _release_retry(
            self, settlement: PendingSettlement, scope: RetryCollisionSettlement,
            decision: RetryCollisionDecision | None, result: CollisionSettlement | None = None,
    ) -> RetryCollisionHandoff | None:
        retain = isinstance(decision, RetainCollisionClaim)
        if decision is None or not self.release(settlement, result, retain_claim=retain):
            return None
        return RetryCollisionHandoff(
            scope.take_command(decision), None if retain else settlement.claim,
            None if isinstance(decision, RetiredRetryCollision) else scope.retired.authority, settlement.settled,
        )

    def _harvest_terminal(self, settlement: PendingSettlement,
                          refresh_requested: Callable[[], bool]) -> CollisionCompletion | CollisionReadError | None:
        scope, attempt = settlement.scope, settlement.attempt
        if scope is None or attempt is None:
            if settlement.cancelled.is_set():
                self.request_restore(settlement.claim)
            return None
        if not attempt.done():
            return None
        merging = settlement.merging
        superseded = settlement.cancelled.is_set() or refresh_requested()
        try:
            result = None if merging and superseded else attempt.result()
        except OSError as error:
            if merging:
                self.logger.warning("Could not sync Retry Move merge for '%s': %s", scope.root, error)
                return CollisionCompletion(False, superseded)
            scope.tracker.uncertain()
            scope.retirement_pending |= isinstance(error, collision_claim.CollisionRetirementPending)
            notify = not settlement.cancelled.is_set()
            settlement.cancelled.set()
            settlement.retry_at = time.monotonic() + _COLLISION_RETRY_SECONDS
            settlement.attempt = None
            self.logger.error("Retained collision claim '%s' after settlement failed: %s", settlement.claim.private, error)
            return CollisionReadError.NOTIFY if notify else None
        if not merging:
            if not isinstance(result, CollisionSettlement):
                return None
            superseded = settlement.cancelled.is_set() or refresh_requested()
            if superseded and result.disposition in ("fallback", "proof_refused"):
                settlement.attempt = None
                self.request_restore(settlement.claim)
                return None
        if merging and scope.empty_merge is None:
            result = None
        return CollisionCompletion(result, superseded or (merging and result is False))

    def release(self, settlement: PendingSettlement, result: CollisionSettlement | None = None,
                *, retain_claim: bool = False) -> bool:
        with self.lock:
            if not self.current(settlement):
                return False
            if retain_claim:
                self.settlement = None
            else:
                self.clear(result)
        return True

    def _finish_queue(self, settlement: PendingSettlement, scope: QueueCollisionTerminal,
                      result: CollisionSettlement, *, authorized: bool) -> None:
        with self.lock:
            if not self.current(settlement):
                return
            intent = scope.intent
            try:
                scope.batch.settle(result.disposition, scope.index, stopped=intent.stop_requested,
                                   authorized=authorized and not settlement.cancelled.is_set())
            except CollisionRefusal as refusal:
                intent.collision_terminal_reason = str(refusal)
            intent.prepared_collision_claim = None
            self.clear(result)
        settlement.settled.set_result(None)

    @staticmethod
    def _settle_claim(claim: CollisionClaim, compared: Future | None, tracker: _MoveMutationTracker | None,
                      cancelled: Event | None = None) -> CollisionSettlement:
        comparison = None
        if compared is not None:
            with suppress(Exception):
                comparison = compared.result()
        return collision_claim.settle_comparison(claim, comparison, tracker, cancelled=cancelled)

    def settle_for_tree(
            self, source_root: str, destination_root: str,
            mutation_tracker: Optional[_MoveMutationTracker] = None,
    ) -> Optional[str]:
        claim = self.claim
        if not directory_merge.claim_intersects_tree(claim, source_root, destination_root):
            return None
        with self.lock:
            if claim is not self.claim:
                return None
            future = self.comparison
            if (future is not None and not future.done()) or self.settlement is not None:
                return "pending"
            self.settlement = settlement = PendingSettlement(
                claim, self.epoch, synchronous=True,
                cancelled=self.cancelled or Event(),
            )
        result = None
        failed = False
        try:
            result = self._settle_claim(claim, future, mutation_tracker)
        except OSError as error:
            self.logger.error("Retained collision claim '%s' for '%s' versus '%s': %s",
                              claim.private, claim.original, claim.destination, error)
            failed = True
        finally:
            with self.lock:
                if self.current(settlement):
                    settlement.synchronous = False
                    if result is not None or (failed and not settlement.cancelled.is_set()):
                        self.clear(result)
                    elif not settlement.cancelled.is_set():
                        self.settlement = None
        if result is not None:
            settlement.settled.set_result(None)
        return result.disposition if result is not None else "failed"

    def start_terminal(
            self, claim: CollisionClaim, scope: collision_claim.CollisionTerminalFence,
            proof_refusal: Callable[[PendingSettlement, RetryCollisionSettlement], CollisionSettlement | None],
            empty_merge_job: _EmptyMergeJob,
    ) -> bool:
        merge_sync = scope.merge_sync if isinstance(scope, RetryCollisionSettlement) else None
        with self.lock:
            future = self.comparison
            if self._closing or self.settlement is not None:
                return False
            if merge_sync is not None:
                if not self.idle():
                    return False
            elif self.claim is not claim or future is None or not future.done():
                return False
            settlement = PendingSettlement(
                claim, self.epoch, scope=scope,
                cancelled=scope.retired.authority.invalidated if isinstance(scope, RetryCollisionSettlement)
                else self.cancelled,
            )
            self.settlement = settlement
            if merge_sync is None:
                settlement.attempt = attempt = self._submit(self._perform_terminal, settlement, future, proof_refusal)
                if attempt is None:
                    self.settlement = None
                    return False
        if merge_sync is not None:
            assert isinstance(scope, RetryCollisionSettlement)
            self._submit_merge_sync(settlement, empty_merge_job if scope.empty_merge is not None else None)
        else:
            self._watch(attempt)
        return True

    def _perform_terminal(
            self, settlement: PendingSettlement, compared: Future,
            proof_refusal: Callable[[PendingSettlement, RetryCollisionSettlement], CollisionSettlement | None],
    ) -> CollisionSettlement | None:
        with self.lock:
            if not self.current(settlement):
                return None
        scope, cancelled = settlement.scope, settlement.cancelled
        refusal = proof_refusal(settlement, scope) if isinstance(scope, RetryCollisionSettlement) and not cancelled.is_set() else None
        if cancelled.is_set():
            return self.restore_cancelled(settlement)
        if refusal is not None:
            return refusal
        assert scope is not None
        result = self._settle_claim(settlement.claim, compared, scope.tracker, cancelled)
        return (CollisionSettlement("retry") if result.disposition == "equal" and
                not collision_claim.retired_collision_is_current(settlement.claim) else result)

    def _submit_merge_sync(self, settlement: PendingSettlement, empty: _EmptyMergeJob | None = None) -> None:
        if time.monotonic() < settlement.retry_at:
            return
        with self.lock:
            if self._closing or not self.current(settlement) or settlement.attempt is not None:
                return
            scope = settlement.scope
            assert isinstance(scope, RetryCollisionSettlement) and scope.merge_sync is not None
            settlement.attempt = attempt = (self._submit(empty, settlement, scope) if empty is not None
                                            else self._submit(scope.merge_sync.sync))
            if attempt is None:
                settlement.retry_at = time.monotonic() + _COLLISION_RETRY_SECONDS
                if empty is not None:
                    settlement.cancelled.set()
                return
        self._watch(attempt)

    def cancel_retry_work(self) -> tuple[list[Command], RootProofAuthority | None]:
        """Detach replies while the collision owner retains physical cleanup."""
        commands = []
        authority = None
        with self.lock:
            preparation = self.preparation
            if preparation is not None and isinstance(intent := preparation.intent, RetryFirstClaim):
                preparation.cancelled.set()
                if intent.command is not None:
                    commands.append(intent.command)
                    intent.command = None
            settlement = self.settlement
            if settlement is not None and isinstance(scope := settlement.scope, RetryCollisionSettlement):
                settlement.cancelled.set()
                authority = scope.retired.authority
                if (command := scope.take_command()) is not None:
                    commands.append(command)
        return commands, authority

    def shutdown(self) -> None:
        with self.lock:
            self._closing = True
            claim = self.claim
        if claim is not None:
            self.request_restore(claim)
        with self.lock:
            preparation = self.preparation
            if preparation is not None:
                preparation.cancelled.set()
                self.preparation = None
            cleanup = preparation is not None and preparation.future is not None and preparation.restore is None
            executor = self.executor() if cleanup else self._executor
            self._executor = None
        if executor is not None:
            if cleanup:
                try:
                    preparation.restore = executor.submit(self.restore_preparation, preparation)
                except RuntimeError as error:
                    self.logger.error("Retained cancelled collision claim for '%s': %s", preparation.source, error)
            executor.shutdown(wait=False)

    def io_overlaps(self, source: str, final: str) -> bool:
        paths = source, final
        opening = self._opening
        if opening is not None:
            return local_path_pairs_overlap(opening, paths)
        current = self.preparation
        if current is not None:
            if not isinstance(current.intent, RetryFirstClaim):
                return local_path_pairs_overlap((current.source, current.destination), paths)
            target = current.intent.target
        else:
            settlement = self.settlement
            if settlement is None or settlement.scope is None:
                return False
            if not isinstance(settlement.scope, RetryCollisionSettlement):
                return local_path_pairs_overlap((settlement.claim.original, settlement.claim.destination), paths)
            target = settlement.scope.retired.authority.target
        roots = os.path.join(target.staging_root, target.name), os.path.join(target.final_root, target.name)
        return local_path_pairs_overlap(roots, paths)

    def overlaps(self, source: str, final: str) -> bool:
        claim = self.claim
        return self.io_overlaps(source, final) or (
            claim is not None and local_path_pairs_overlap((claim.original, claim.destination), (source, final))
        )

    def cancel_for_refresh(self) -> bool:
        """Request restoration and acknowledge only settled claim custody."""
        if self._opening is not None:
            return False
        preparation = self.preparation
        if preparation is not None:
            preparation.cancelled.set()
            return False
        settlement = self.settlement
        if settlement is not None and isinstance(settlement.scope, RetryCollisionSettlement) and \
                settlement.scope.merge_sync is not None:
            settlement.cancelled.set()
            return False
        claim = self.claim
        if claim is None:
            return True
        self.request_restore(claim)
        return self.claim is None
