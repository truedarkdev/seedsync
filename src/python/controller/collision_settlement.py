# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Keep filesystem validation off the shared collision admission locks."""

from __future__ import annotations

from functools import partial
from typing import Callable
from queue import Queue
import time
from dataclasses import dataclass

# my libs
from . import collision_claim
from .collision_work import (
    CollisionWork, PendingSettlement,
)
from . import placement_publication
from .placement_artifacts import StagingArtifactBlocked
from .retry_move import (
    RetryCollisionSettlement,
)
from .retry_root_proof import (
    RootProofAuthority,
)
from .storage_geometry import (
    retry_root_layout_is_disjoint,
)
from .command import Command as ControllerCommand
from model import ModelError
from .errors import ModelPageBusyError as ModelPageBusyError
from .model_query import (
    MODEL_LEGACY_SCOPE_ID as MODEL_LEGACY_SCOPE_ID,
)

from .move_reservations import MoveReservations


@dataclass(frozen=True)
class RetryMergeGate:
    """Authorize a retired claim against live command, reservation and scanner state."""

    work: CollisionWork
    reservations: MoveReservations
    commands: Queue
    transaction: Callable
    work_lock: object
    refresh_lock: object
    refreshing: Callable[[], bool]
    scanner: Callable
    file: Callable
    current_target: Callable
    mounts: Callable

    def _overlap(self, authority: RootProofAuthority) -> bool:
        return any(command.action != ControllerCommand.Action.RETRY_MOVE
                   and self.reservations.root_overlaps(authority, command.filename)
                   for command in self.commands.queue)

    def _scan_current(self, scope: RetryCollisionSettlement, floor: int | None) -> bool:
        selected = scope.retired.authority.target.selected_scan
        if selected is None or floor is None:
            return False
        snapshot = scope.scanner.root_scan_authority_snapshot(scope.pair_id)
        return snapshot is not None and snapshot[0] == selected[0] and snapshot[2] <= floor

    def _owner_current(self, settlement: PendingSettlement, scope: RetryCollisionSettlement) -> bool:
        target = scope.retired.authority.target
        if settlement.cancelled.is_set() or self.scanner() is not scope.scanner or not self.work.current(settlement):
            return False
        try:
            file = self.file(target.file_id)
        except ModelError:
            return False
        return self.current_target(file, target)

    def _live(self, settlement: PendingSettlement, scope: RetryCollisionSettlement) -> bool:
        authority = scope.retired.authority
        selected = authority.target.selected_scan
        if selected is None:
            return False
        with self.transaction(), self.work_lock:
            with self.commands.mutex:
                if self._overlap(authority):
                    settlement.cancelled.set()
            return (time.monotonic() < authority.deadline and self._owner_current(settlement, scope)
                    and self._scan_current(scope, selected[1]))

    def _permit_removal(self, settlement: PendingSettlement, scope: RetryCollisionSettlement) -> bool:
        """Recheck the claim after filesystem validation, immediately before rmdir."""
        authority = scope.retired.authority
        # The retired continuation passed the deadline at admission. Keep checking
        # exact ownership through the durable merge, even after that deadline.
        with self.transaction(), self.work_lock:
            if not self._owner_current(settlement, scope):
                return False
            with self.reservations.lock:
                if self.reservations.entries.get(authority.target.file_id) is not authority:
                    return False
            with scope.scanner.root_scan_admission_lock, self.refresh_lock, self.commands.mutex:
                if self.refreshing() or self._overlap(authority):
                    settlement.cancelled.set()
                return not settlement.cancelled.is_set() and self._scan_current(scope, scope.empty_merge_floor)

    def merge(self, settlement: PendingSettlement, scope: RetryCollisionSettlement
              ) -> bool | placement_publication.EmptyMergeDisposition | placement_publication.MergedDirectorySync:
        if settlement.cancelled.is_set() or scope.empty_merge is None:
            return False

        def commit(remove: placement_publication.DirectoryRemoval) -> bool:
            # Checking directory trees and mounts, and the removal itself, must
            # never run inside the controller work or persistence transaction.
            prior = scope.retired.merge_receipt
            return ((prior is None or prior.is_current())
                    and collision_claim.retired_collision_is_current(settlement.claim)
                    and remove(partial(self._permit_removal, settlement, scope)))

        try:
            return scope.empty_merge.remove_and_sync(scope.tracker, commit)
        except StagingArtifactBlocked:
            return placement_publication.EmptyMergeDisposition.STAGING_ARTIFACT

    def refusal(
            self, settlement: PendingSettlement, scope: RetryCollisionSettlement,
    ) -> collision_claim.CollisionSettlement | None:
        target = scope.retired.authority.target
        try:
            disjoint = retry_root_layout_is_disjoint(
                target.name, target.staging_root, target.final_root, target.peer_roots, self.mounts(),
            )
        except (OSError, ValueError):
            disjoint = False
        if not disjoint:
            return collision_claim.CollisionSettlement("fallback")
        admission = scope.admission
        if admission is not None:
            witness = admission.inspect_retry_collision_admission(settlement.claim)
            if witness is None or not self._live(settlement, scope) or \
                    not witness.is_current(admission.paths):
                return collision_claim.CollisionSettlement("proof_refused")
        return None
