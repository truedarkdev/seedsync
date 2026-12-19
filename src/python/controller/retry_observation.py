"""Observe Retry ownership without exposing file or pair identifiers."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING

from model.transfer import TransferStatus
from model import ModelFile

from .pair_work import pair_path

if TYPE_CHECKING:
    from common.diagnostic_observation import ObservationLock
    from .collision_claim import CollisionClaim
    from .lftp_status_intake import LftpStatusState
    from .pair_activity import PairActivityReader
    from .retry_move import RetryMoveCensus, RetryMoveCollisionEvidence, RetryMoveCoordinator


def _summarize(ids: set[str], target: ModelFile) -> dict[str, int | bool]:
    same_pair = subtree = 0
    prefix = target.full_path + "/"
    for candidate in ids:
        path = pair_path(candidate, target.path_pair_id)
        if path is not None:
            same_pair += 1
            subtree += path.startswith(prefix)
    return {"total": len(ids), "same_pair": same_pair, "below_target": subtree, "exact": target.file_id in ids}


@dataclass(frozen=True)
class RetryObservations:
    coordinator: Callable[[], RetryMoveCoordinator | None]
    lock: Callable[[], ObservationLock | None]
    activity: Callable[[], PairActivityReader]
    purge: Callable[[], set[str]]
    status: LftpStatusState
    non_status_operation: Callable[[], bool]
    complete_membership: Callable[[list[TransferStatus] | None], bool]

    def current_claim(self) -> CollisionClaim | None:
        coordinator = self.coordinator()
        return coordinator.held_claim() if coordinator is not None else None

    def claim(self, subject_sha256: str) -> dict[str, object]:
        coordinator = self.coordinator()
        assert coordinator is not None
        return coordinator.observe_claim(subject_sha256, self.lock())

    def details(self, file: ModelFile, evidence: RetryMoveCollisionEvidence, renewal: RetryMoveCensus | None) -> dict[str, object]:
        activity = self.activity()
        pending_completion = activity.completions().file_ids
        with activity.placement.moves.lock:
            move_reservations = set(activity.placement.moves.entries)
            deferred_moves = set(activity.placement.deferred_moves())
            pending_auto_purge = self.purge()
        pair_id = file.path_pair_id
        busy = activity.busy_ids(pair_id, file.file_id, pending_completion_scope=file.full_path if pair_id is not None else None)
        statuses = evidence.statuses
        cached_active = {row.file_id for row in statuses or []
                         if row.state in (TransferStatus.State.QUEUED, TransferStatus.State.RUNNING)}
        status_witness = self.status.latest
        owners = {
            "active_owners": evidence.active_file_ids,
            "cached_active": cached_active,
            "pair_busy": busy,
            "pair_busy_outside_completion_registries": busy - pending_completion - deferred_moves,
            "pending_completion": pending_completion,
            "deferred_move": deferred_moves,
            "reserved_move": move_reservations,
            "pending_auto_purge": pending_auto_purge,
            "pending_extract": set(activity.work.extracting),
            "pending_validation": set(activity.work.validating),
        }
        return {
            **{name: _summarize(ids, file) for name, ids in owners.items()},
            "non_status_lftp_operation": self.non_status_operation(),
            "poll_requested": renewal is not None,
            "poll_inflight": evidence.poll_pending,
            "poll_result_observed": renewal is not None and status_witness is not None
            and status_witness is not renewal.previous_status_witness,
            "replacement_complete_empty": renewal is not None and statuses is not renewal.previous_statuses
            and not statuses and self.complete_membership(statuses),
        }
