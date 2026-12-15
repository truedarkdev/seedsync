"""Own the exact Queue collision batch and scoped successor decision."""

from __future__ import annotations

from contextlib import suppress
from dataclasses import dataclass, replace
from functools import partial
from typing import TYPE_CHECKING, Callable, Mapping, Optional

from model import ModelFile

from . import directory_merge
from .collision_work import CollisionPreparation, QueueCollisionTerminal
from .placement_observation import _MoveMutationTracker
from .queue_collision import CollisionLeafReaders, CollisionLeafTrace, CollisionRefusal, QueueCollisionCheck, QueueCollisionOutcome
from .queue_trace import readiness_fields

if TYPE_CHECKING:
    from logging import Logger

    from .collision_claim import CollisionClaim
    from .collision_work import CollisionWork
    from .command import Command
    from .model_builder import ModelBuilder
    from .queue_admission import QueueCollisionObservation
    from .queue_retry import DeferredQueueIntent, InitialScanHandoff
    from .queue_retry_scheduler import QueueRetryScheduler
    from .queue_trace import QueueTrace
    from .retry_move import RetryRootInvalidations
    from .scan import ScannerProcess
    from .scan.authority import ScanToken


COLLISION_CLAIM_SCAN_LIMIT = 128


@dataclass(frozen=True)
class QueueCollisionAdmission:
    collisions: CollisionWork
    retries: QueueRetryScheduler
    builder: ModelBuilder
    scanner: ScannerProcess
    invalidations: RetryRootInvalidations
    reconciled: set[str | None] | None
    epochs: Mapping[str, int]
    trace: QueueTrace
    logger: Logger
    resolve_paths: Callable[[str, str | None], tuple[str, str, str, str] | None]
    remote: Callable[[str, str | None], tuple[ScanToken | None, str | None]]
    start_terminal: Callable[[CollisionClaim, QueueCollisionTerminal], bool]
    prepare_claim: Callable[[CollisionPreparation, str, str], bool]
    trace_sink: object = None

    def advance(
            self, file: ModelFile, intent: DeferredQueueIntent,
    ) -> tuple[QueueCollisionOutcome, str, DeferredQueueIntent | None]:
        """Advance one native comparison under the Controller's claim and scan fences."""
        trace = intent.collision_claim_failure or CollisionLeafTrace()
        outcome = partial(self.result, file.file_id, intent.command, intent, trace=trace)

        try:
            if intent.file_id != file.file_id or intent.path_pair_id != file.path_pair_id:
                return outcome("reject", "collision_claim_identity_unknown")
            if intent.collision_terminal_reason is not None:
                return outcome("reject", intent.collision_terminal_reason)
            if intent.collision_claim_failure is not None:
                return outcome("reject", "collision_preflight_error")
            trace.gate = "root_resolution"
            resolved = self.resolve_paths(file.full_path, file.path_pair_id)
            if resolved is None:
                return outcome("reject", "collision_claim_identity_unknown")
            staging_root, final_root, source_root, destination_root = resolved
            if self.collisions.io_overlaps(source_root, destination_root):
                return outcome("reject", "collision_claim_identity_unknown")
            trace.gate = "safe_roots"
            if file.is_dir and (not directory_merge.safe_existing_directory(source_root) or
                                not directory_merge.safe_existing_directory(destination_root)):
                return outcome("reject", "collision_not_terminalizable")
            trace.gate = "authority"
            authority = self.reconciled
            root_name = file.full_path.replace("\\", "/").split("/", 1)[0]
            token, fingerprint = self.remote(root_name, file.path_pair_id)
            generation = getattr(self.scanner, "generation", None)
            if not isinstance(authority, set) or token is None or type(generation) is not int:
                return outcome("reject", "collision_authority_unknown")
            readers = CollisionLeafReaders.bind(
                self.builder, resolved, authority, file.file_id, file.full_path, file.path_pair_id,
            )
            inventory = partial(self.builder.get_staging_collision_relative_paths, file.file_id) if file.is_dir else None
            batch, leaf, claim = self.collisions.queue_leaf(intent, readers, token, inventory, COLLISION_CLAIM_SCAN_LIMIT,
                                                           trace, fingerprint=fingerprint)
            if leaf is None:
                trace.gate = "scoped_rescan"
                batch.request_successor(lambda: self.retries.request_scan(intent))
                return outcome("deferred", "collision_equal_scoped_rescan")
            source, destination = leaf.paths
            tracker = _MoveMutationTracker(file.file_id, self.trace_sink)
            lifecycle = self.epochs.get(file.file_id, 0)
            if claim is not None:
                trace.gate = "settlement"
                invalidation = self.invalidations.begin_final_move_local_root_invalidation(root_name, file.path_pair_id, generation)
                if type(invalidation) is not int:
                    return outcome("reject", "collision_authority_unknown")
                scope = QueueCollisionTerminal(
                    intent=intent, root=root_name, pair_id=intent.path_pair_id, scanner=self.scanner,
                    invalidation=invalidation, lifecycle=lifecycle, batch=batch, index=batch.index, tracker=tracker,
                )
                if not self.start_terminal(claim, scope):
                    self.invalidations.finish_final_move_local_root_invalidation(root_name, file.path_pair_id, invalidation, False)
            else:
                trace.gate = "claim"
                owner = CollisionPreparation(
                    intent, root_name, source, destination, leaf.source, leaf.destination, self.collisions.epoch,
                    lifecycle, token, None, tracker, replace(trace, claim=trace.claim.copy()),
                    queue_mount_roots=batch.mounts_before_first_claim, queue_name=file.full_path,
                )
                self.prepare_claim(owner, staging_root, final_root)
            return outcome("deferred", "comparison_pending")
        except CollisionRefusal as refusal:
            return outcome("reject", str(refusal))
        except Exception as error:
            trace.record_failure(error)
            self.logger.warning("Queue leaf collision preflight failed")
            return outcome("reject", "collision_preflight_error")

    def preflight(
            self, file: ModelFile, command: Command,
            intent: Optional[DeferredQueueIntent],
            *, collision: QueueCollisionObservation | None = None,
    ) -> QueueCollisionCheck:
        """Settle a stopped-root collision before exclusions or LFTP."""
        def read_scan(current: DeferredQueueIntent) -> InitialScanHandoff | None:
            if current.phase == "initial_rescan":
                # Only a joined command handoff can carry an initial scan reservation into launch.
                return self.retries.scan_handoff(current)
            return self.retries.scan_handoff(current, file, allow_recoverable_local_root_proof=True)

        route, reason, intent, collision, successor = self.collisions.queue_preflight(
            file, command, intent, self.builder, collision, intents=self.retries.intents,
            resolve_paths=self.resolve_paths,
            read_stop=self.retries.stopped,
            read_joined_scan=read_scan,
        )
        if successor is not None:
            try:
                resolved = self.resolve_paths(file.full_path, file.path_pair_id)
                if resolved is None:
                    return QueueCollisionCheck("reject", "collision_authority_stale", intent, collision)
                token, fingerprint = self.remote(file.full_path.replace("\\", "/").split("/", 1)[0],
                                                                   file.path_pair_id)
                if self.reconciled is None:
                    return QueueCollisionCheck("reject", "collision_authority_stale", intent, collision)
                successor.prove_successor(CollisionLeafReaders.bind(
                    self.builder, resolved, self.reconciled, file.file_id,
                    file.full_path, file.path_pair_id,
                ), token, fingerprint)
            except Exception:
                return QueueCollisionCheck("reject", "collision_authority_stale", intent, collision)
        if route in ("reject", "deferred"):
            return QueueCollisionCheck(route, reason, intent, collision)
        if route == "clear":
            return QueueCollisionCheck(*self.result(file.file_id, command, intent, route, reason), collision)
        assert intent is not None
        if route == "wait":
            intent.phase = "collision"
            return QueueCollisionCheck(*self.result(file.file_id, command, intent, "deferred", reason), collision)
        if route == "rescan":
            if self.retries.request_scan(intent):
                return QueueCollisionCheck("deferred", reason, intent, collision)
            return QueueCollisionCheck("reject", "scoped_rescan_request_failed", intent, collision)
        return QueueCollisionCheck(*self.advance(file, intent), collision)

    def result(self, file_id: str, command: Command, intent: DeferredQueueIntent | None,
                                 action: QueueCollisionOutcome, reason: str, *, trace: CollisionLeafTrace | None = None,
                                 ) -> tuple[QueueCollisionOutcome, str, DeferredQueueIntent | None]:
        with suppress(Exception):
            origin = "auto_queue" if getattr(command, "origin", "manual") == "auto_queue" else "manual"
            outcome = "rejected" if action == "reject" else action
            self.trace.record(file_id, "queue_preflight_outcome", lambda: (
                trace.details(origin, outcome, reason) if trace is not None else
                readiness_fields("preflight", origin=origin, outcome=outcome, reason=reason)
            ))
        return action, reason, intent
