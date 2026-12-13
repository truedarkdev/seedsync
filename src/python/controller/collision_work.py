"""Own the comparison, cancellation and settlement of private collision claims."""

from __future__ import annotations

from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field
import os
import time
from threading import Event, Lock
from typing import TYPE_CHECKING, Callable, Literal, Optional

from . import collision_claim, directory_merge
from .collision_claim import CollisionClaim
from .model_query import model_scope_id, scoped_file_path
from .placement_observation import _MoveMutationOutcome, _MoveMutationTracker
from .retry_move import RetryCollisionSettlement
from .storage_geometry import local_path_pairs_overlap, path_is_within

if TYPE_CHECKING:
    from logging import Logger

    from lftp import LftpJobStatus
    from .command import Command
    from .placement_publication import MergedDirectorySync
    from .collision_claim import Signature
    from .queue_collision import CollisionLeafTrace, QueueCollisionBatch
    from .queue_retry import DeferredQueueIntent
    from .retry_root_proof import RootProofTarget
    from .scan import ScannerProcess


@dataclass(slots=True)
class RetryFirstClaim:
    command: Command | None
    target: RootProofTarget
    scanner: ScannerProcess
    admitted_statuses: list[LftpJobStatus] | None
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
    attempt: Future[collision_claim.CollisionSettlement | bool | None] | None = None
    retry_at: float = 0.0
    scope: collision_claim.CollisionTerminalFence | None = None
    cancelled: Event = field(default_factory=Event)
    synchronous: bool = False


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
        future = self.comparison
        return self.preparation is not None or self.settlement is not None or (future is not None and not future.done())

    def waiting_for_queue(self, intent: DeferredQueueIntent) -> bool:
        """A parked command resumes once its owner has handed back the claim."""
        if (owner := self.preparation) is not None and owner.intent is intent:
            return True
        scope = getattr(self.settlement, "scope", None)
        if isinstance(scope, QueueCollisionTerminal) and scope.intent is intent:
            return True
        return (future := self.comparison) is not None and not future.done()

    def match_queue_claim(self, intent: DeferredQueueIntent, resolve_paths: Callable[
            [str, str | None], tuple[str, str, str, str] | None,
    ]) -> bool | None:
        """Bind private claim custody to the exact selected Queue namespace."""
        claim = self.claim
        if claim is None:
            future = self.comparison
            return None if future is not None and not future.done() else False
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

    def idle(self) -> bool:
        scope = getattr(self.settlement, "scope", None)
        return (self._opening is None and self.claim is None and self.comparison is None and self.preparation is None
                and not (isinstance(scope, RetryCollisionSettlement) and scope.merge_sync is not None))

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

    def start_comparison(
            self, claim: CollisionClaim, cancelled: Event, mark: Callable[[str], None],
    ) -> Callable[[], None]:
        self.claim = claim
        self.terminal_key = None
        self.terminal_outcome = None
        self.cancelled = cancelled
        mark("executor_create")
        executor = self.executor()
        mark("executor_submit")
        self.comparison = future = executor.submit(claim.compare, cancelled)
        mark("executor_callbacks")

        return lambda: future.add_done_callback(lambda _: self.wake())

    @staticmethod
    def restore_preparation(owner: CollisionPreparation, claim: CollisionClaim | None) -> None:
        if claim is not None:
            claim.restore_cancelled()
        elif owner.sidecar is not None:
            owner.sidecar.recover_cancelled(
                owner.intent.path_pair_id, owner.source_signature,
                may_have_moved=owner.invalidation is not None and owner.tracker.outcome != _MoveMutationOutcome.NO_MUTATION,
            )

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
            if cancellation.synchronous or (cancellation.scope is not None and cancellation.attempt is not None) or \
                    (cancellation.attempt is not None and not cancellation.attempt.done()) or \
                    time.monotonic() < cancellation.retry_at:
                return cancellation.settled
            # The existing single worker keeps restoration after comparison.
            executor = self._executor
            comparison = self.comparison
            if executor is None and comparison is not None and not comparison.done():
                return cancellation.settled
            try:
                cancellation.attempt = attempt = self.executor().submit(
                    self.restore_cancelled, cancellation,
                )
            except RuntimeError:
                return cancellation.settled
        attempt.add_done_callback(lambda _: self.wake())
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
                cancellation.retry_at = time.monotonic() + 0.25
            return
        if cancellation.scope is not None:
            cancellation.scope.tracker.mutated()
            return collision_claim.CollisionSettlement("cancelled")
        with self.lock:
            if self.current(cancellation):
                self.clear()
            else:
                return
        cancellation.settled.set_result(None)

    def current(self, cancellation: PendingSettlement) -> bool:
        scope = cancellation.scope
        retired = isinstance(scope, RetryCollisionSettlement) and scope.merge_sync is not None
        return self.settlement is cancellation and \
            self.claim is (None if retired else cancellation.claim) and \
            self.epoch == cancellation.epoch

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
            try:
                compared = future.result() if future is not None else None
            except Exception:
                compared = None
            result = collision_claim.settle_comparison(claim, compared, mutation_tracker)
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
            terminal: Callable, empty_merge_job: Callable,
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
                try:
                    attempt = self.executor().submit(terminal, settlement, future)
                    settlement.attempt = attempt
                except RuntimeError:
                    self.settlement = None
                    return False
        if merge_sync is not None:
            self.submit_merge_sync(settlement, merge_sync, empty_merge_job)
        else:
            attempt.add_done_callback(lambda _: self.wake())
        return True

    def submit_merge_sync(
            self, settlement: PendingSettlement, merge_sync: MergedDirectorySync, empty_merge_job: Callable,
    ) -> None:
        if time.monotonic() < settlement.retry_at:
            return
        with self.lock:
            if self._closing or not self.current(settlement) or settlement.attempt is not None:
                return
            executor = self.executor()
            scope = settlement.scope
            empty_merge = scope.empty_merge if isinstance(scope, RetryCollisionSettlement) else None
            try:
                attempt = (executor.submit(empty_merge_job, settlement, scope) if empty_merge is not None
                           else executor.submit(merge_sync.sync))
                settlement.attempt = attempt
            except RuntimeError as error:
                # This lane owns the receipt and has no competing jobs in the executor.
                if not settlement.retry_at:
                    self.logger.warning("Retaining Retry Move merge durability after executor refusal: %s", error)
                self._executor = None
                settlement.retry_at = time.monotonic() + 0.25
                attempt = None
                if empty_merge is not None:
                    settlement.cancelled.set()
        if attempt is None:
            executor.shutdown(wait=False, cancel_futures=True)
        else:
            attempt.add_done_callback(lambda _: self.wake())

    def shutdown(self) -> None:
        with self.lock:
            self._closing = True
            claim = self.claim
        if claim is not None:
            self.request_restore(claim)
        with self.lock:
            executor = self._executor
            preparation = self.preparation
            if preparation is not None:
                preparation.cancelled.set()
                self.preparation = None
            self._executor = None
        if executor is not None:
            if preparation is not None and preparation.future is not None and preparation.restore is None:
                def restore_preparation() -> None:
                    try:
                        prepared = preparation.future.result()
                    except Exception:
                        prepared = None
                    if isinstance(prepared, collision_claim.PreparedCollisionSidecar):
                        preparation.sidecar = prepared
                    try:
                        self.restore_preparation(
                            preparation, prepared if isinstance(prepared, CollisionClaim) else None,
                        )
                    except OSError as error:
                        self.logger.error("Retained cancelled Queue collision claim for '%s': %s", preparation.source, error)

                executor.submit(restore_preparation)
            executor.shutdown(wait=False)

    def io_overlaps(self, source: str, final: str) -> bool:
        opening = self._opening
        if opening is not None:
            return local_path_pairs_overlap(opening, (source, final))
        current = self.preparation
        if current is not None:
            if isinstance(current.intent, RetryFirstClaim):
                target = current.intent.target
                return self.overlaps(
                    os.path.join(target.staging_root, target.name), os.path.join(target.final_root, target.name),
                    source, final,
                )
            return self.overlaps(current.source, current.destination, source, final)
        settlement = self.settlement
        if settlement is not None and isinstance(settlement.scope, RetryCollisionSettlement):
            target = settlement.scope.retired.authority.target
            return self.overlaps(
                os.path.join(target.staging_root, target.name), os.path.join(target.final_root, target.name),
                source, final,
            )
        return settlement is not None and settlement.scope is not None and self.overlaps(
            settlement.claim.original, settlement.claim.destination, source, final,
        )

    @staticmethod
    def overlaps(claimed_source: str, claimed_final: str, source: str, final: str) -> bool:
        return local_path_pairs_overlap((claimed_source, claimed_final), (source, final))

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
