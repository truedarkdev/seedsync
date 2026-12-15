# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Check collision scope before rename and hand the settlement to its command owner."""

from __future__ import annotations

import time
from dataclasses import dataclass
from queue import Queue
from typing import Callable, Mapping

from model import Model, ModelError, ModelFile

from .collision_preparation import CollisionPreparationGate
from .collision_work import (
    CollisionPreparation,
    CollisionWork,
    QueueCollisionTerminal,
    RetryCollisionObservation,
    RetryFirstClaim,
)
from .model_builder import ModelBuilder
from .move_reservations import MoveReservations
from .queue_collision import (
    CollisionLeafReaders,
    QueueCollisionBatch,
)
from .queue_retry import (
    DeferredQueueIntent,
    DeferredQueueOwner,
)
from .queue_retry_scheduler import QueueRetryScheduler
from .retry_move import (
    RetryCollisionSettlement,
    RetryMoveCoordinator,
)
from .retry_root_proof import (
    RootProofTarget,
)
from .scan import (
    ScannerProcess,
)
from .scan.access import ScanAccess
from .scan.authority import read_scan_token
from .scan.authority_state import ScanAuthorityState


@dataclass(frozen=True)
class RetryCollisionEvidence:
    """Check admission and post-move confirmation against the same live target."""

    model: Model
    scanner: Callable[[], ScannerProcess]
    target_current: Callable[[ModelFile, RootProofTarget], bool]
    authority: ScanAuthorityState
    scans: ScanAccess
    invalidated: Callable[[str, str], bool]

    def current(self, intent: RetryFirstClaim, *, before_rename: bool) -> bool:
        command = intent.command
        if command is None or self.scanner() is not intent.scanner or \
                (before_rename and time.monotonic() >= command.retry_move_census_deadline):
            return False
        try:
            file = self.model.get_file(intent.file_id)
        except ModelError:
            return False
        snapshot = intent.scanner.root_scan_authority_snapshot(intent.path_pair_id)
        selected = intent.target.selected_scan
        return selected is not None and snapshot is not None and snapshot[0] == selected[0] and \
            (not before_rename or snapshot[2] <= selected[1]) and \
            self.target_current(file, intent.target)

    def observe(self, scope: RetryCollisionSettlement) -> RetryCollisionObservation:
        target = scope.retired.authority.target
        try:
            file = self.model.get_file(target.file_id)
        except ModelError:
            return RetryCollisionObservation(False)
        if not self.target_current(file, target):
            return RetryCollisionObservation(False)
        confirmed = None
        if (scope.scan_deadline is not None and self.scanner() is scope.scanner
                and not scope.retired.authority.invalidated.is_set()):
            confirmed = self.confirmed(file, target, scope.scanner)
        return RetryCollisionObservation(True, confirmed)

    def confirmed(
            self, file: ModelFile, target: RootProofTarget, scanner: ScannerProcess,
    ) -> bool:
        selected = target.selected_scan
        snapshot = scanner.root_scan_authority_snapshot(target.pair_id)
        if selected is None or snapshot is None or selected[0] != snapshot[0] or \
                self.invalidated(target.pair_id, target.name):
            return False
        local = read_scan_token(self.authority.tokens.get("local", {}).get(target.pair_id))
        if target.pair_id not in self.authority.local:
            proof = self.scans.proof(file)
            local = proof[1:] if proof is not None else None
        return local is not None and local[0] == selected[0] and selected[1] < local[1] <= snapshot[1] and \
            local[1] >= snapshot[2]


@dataclass(frozen=True)
class QueueCollisionEvidence:
    """A comparison belongs to one deferred intent, source fingerprint and path binding."""

    intents: DeferredQueueOwner
    epochs: Mapping[str, int]
    remote: Callable
    resolve: Callable
    builder: ModelBuilder
    authority: ScanAuthorityState
    scanner: Callable[[], ScannerProcess]

    def leaf(self, owner: CollisionPreparation, batch: QueueCollisionBatch | None,
                              pair_id: str | None, file_id: str):
        token, fingerprint = self.remote(owner.root, pair_id)
        resolved = self.resolve(owner.queue_name or owner.root, pair_id)
        if batch is not None and token is not None and resolved is not None and resolved[2:] == owner.queue_mount_roots:
            return batch.select(CollisionLeafReaders.bind(
                self.builder, resolved, self.authority.remote,
                file_id, owner.queue_name or owner.root, pair_id,
            ), token, (file_id, pair_id), None, owner.trace, fingerprint=fingerprint)
        return None

    def terminal_current(self, scope: QueueCollisionTerminal) -> bool:
        return self.scanner() is scope.scanner and self.current(
            scope.intent, scope.root, scope.lifecycle, scope.batch,
        )

    def current(self, intent: DeferredQueueIntent, root: str, generation: int,
                                        batch: QueueCollisionBatch | None) -> bool:
        lifecycle = self.epochs.get(intent.file_id, 0)
        return (generation == lifecycle and batch is not None and batch is intent.collision_leaf_batch and
                self.intents.get(intent.file_id) is intent and
                batch.accepts_remote(*self.remote(root, intent.path_pair_id)))


@dataclass(frozen=True)
class CollisionHandoff:
    """Return each completed claim or conflict to exactly one command owner."""

    work: CollisionWork
    moves: RetryMoveCoordinator
    commands: Queue
    reservations: MoveReservations
    intents: DeferredQueueOwner
    retries: Callable[[], QueueRetryScheduler]
    finish_invalidation: Callable

    def prepare(self, gate: CollisionPreparationGate) -> None:
        completed = self.work.settle_preparation(
            current=gate.current, permit_rename=gate.permit, begin_invalidation=gate.invalidate,
            finish_invalidation=self.finish_invalidation,
        )
        if completed is not None:
            command, claim = completed
            if claim is not None:
                self.moves.adopt_claim(command, claim)
            self.commands.put(command)

    def settle(
            self, retry: RetryCollisionEvidence, queued: QueueCollisionEvidence,
            refreshing: Callable[[], bool], scan_window: float,
    ) -> None:
        handoff = self.work.advance_terminal(
            observe_retry=retry.observe, queue_current=queued.terminal_current,
            refresh_requested=refreshing, finish_invalidation=self.finish_invalidation,
            scan_window=scan_window, enqueue_retry=self.commands.put,
        )
        if handoff is None:
            return
        if isinstance(handoff, DeferredQueueIntent):
            if self.intents.get(handoff.file_id) is handoff:
                handoff.collision_terminal_reason = "collision_conflict"
                retries = self.retries()
                retries.retire(handoff, "collision_conflict")
                retries.notify_failure(handoff, "collision_conflict")
            return
        if handoff.released_claim is not None:
            self.moves.forget_claim(handoff.released_claim)
        if handoff.released_authority is not None:
            authority = handoff.released_authority
            self.reservations.release(authority.target.file_id, authority)
        if handoff.command is not None:
            self.commands.put(handoff.command)
        handoff.settled.set_result(None)
