"""Own pending Queue attempts until a matching backend outcome settles them."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING

from lftp import LftpJobStatus

from .placement_commands import PlacementCommand, PlacementCommandScope
from .queue_admission import QueueGuard, StagingQueueGuard
from .queue_status_reconciliation import (
    QueueAcknowledgement, QueueDisposition, acknowledge_queue_status, latest_queue_operations,
)

if TYPE_CHECKING:
    from system import SystemFile

    from .controller import _FolderQueueAuthority
    from .controller_persist import FolderIntentWrite
    from .download_start_lifecycle import DownloadStartLifecycleEntry
    from .lftp_operation_settlement import LftpOperation
    from .startup_resume import FolderResumeProgress, SavedFolderSource, VerifiedSavedFolderProgress


@dataclass
class PendingFinalFolderQueue:
    source: SystemFile
    fingerprint: str | None
    refresh_generation: int
    acknowledged: bool = False
    child_placed: bool = False


@dataclass
class PendingQueueDispatch:
    accepted_at_monotonic: float
    name: str = ""
    path_pair_id: str | None = None
    is_dir: bool = False
    operation_sequence: int = 0
    resume_source_identity: tuple[int, int] | None = None
    # Submission alone does not grant nested-leaf publication authority.
    child_resume_parent: str | None = None
    child_resume_parent_epoch: int | None = None
    child_resume_source_identity: tuple[int, int] | None = None
    child_resume_refresh_generation: int | None = None
    child_resume_scan_tokens: tuple[tuple[str, int], tuple[str, int]] | None = None
    child_resume_accepted_at: datetime | None = None
    child_resume_phase: str = "admitted"
    child_resume_job: tuple[int, str] | None = None
    child_resume_retired_at: datetime | None = None
    queue_guard: QueueGuard | None = None
    status_lifecycle_recorded: bool = field(default=False, compare=False)
    folder_resume_intent: tuple[str, str] | None = None
    folder_restart_source: SavedFolderSource | None = None
    folder_queue_authority: _FolderQueueAuthority | None = None
    folder_queue_receipt: FolderIntentWrite | None = None
    folder_resume_before_write: tuple[str, str] | None = None
    final_folder: PendingFinalFolderQueue | None = None
    download_start_before: DownloadStartLifecycleEntry | None = None
    startup_folder_recovery: bool = False
    startup_folder_source_changed: bool = False
    startup_folder_progress: FolderResumeProgress | None = None
    startup_folder_verified_progress: VerifiedSavedFolderProgress | None = None
    startup_folder_ack_pending: bool = False

    def take_guard(self) -> QueueGuard | None:
        guard, self.queue_guard = self.queue_guard, None
        return guard


def revoke_child_resume_receipts(
        accepted: dict[str, PendingQueueDispatch], pending: Mapping[str, PendingQueueDispatch],
        ingress: tuple[str, object, object], resolved: tuple[str, str | None] | None,
) -> None:
    """Apply ingress and admitted model scopes together before a control dispatch."""
    path, pair_id = resolved if resolved is not None else (None, None)
    descendant_prefix = path.rstrip("/") + "/" if isinstance(path, str) else None
    command = None
    for receipts in (accepted, pending):
        if not isinstance(receipts, Mapping):
            continue
        for child_id, dispatch in tuple(receipts.items()):
            if not isinstance(dispatch, PendingQueueDispatch):
                continue
            child, pair, parent = dispatch.name, dispatch.path_pair_id, dispatch.child_resume_parent
            ingress_matches = False
            if isinstance(parent, str):
                if command is None:
                    command = PlacementCommand.capture(*ingress)
                ingress_matches = PlacementCommandScope(parent, child, pair).overlaps(command)
            if ingress_matches or (descendant_prefix is not None and pair == pair_id and isinstance(child, str)
                                   and (child == path or child.startswith(descendant_prefix))):
                dispatch.child_resume_parent = None
                if receipts is accepted:
                    accepted.pop(child_id, None)


@dataclass(frozen=True)
class QueueStatusRows:
    by_id: dict[str, LftpJobStatus]
    counts: dict[str, int]
    active_ids: set[str]

    @classmethod
    def bind(cls, statuses: Iterable[LftpJobStatus | str]) -> QueueStatusRows:
        rows: dict[str, LftpJobStatus] = {}
        counts: dict[str, int] = {}
        ids: set[str] = set()
        for status in statuses:
            if isinstance(status, LftpJobStatus):
                file_id = status.file_id
                rows[file_id] = status
                counts[file_id] = counts.get(file_id, 0) + 1
            elif isinstance(status, str):
                ids.add(status)
        return cls(rows, counts, set(rows) if rows else ids)


@dataclass(frozen=True)
class QueueStatusObservation:
    file_id: str
    dispatch: PendingQueueDispatch
    acknowledgement: QueueAcknowledgement


class QueueDispatchRegistry(Mapping[str, PendingQueueDispatch]):
    """The Controller serializes mutations; other callers read standing attempts."""

    def __init__(self) -> None:
        self._pending: dict[str, PendingQueueDispatch] = {}
        self._revisions: dict[str, int] = {}
        self._failed: dict[str, int] = {}

    def __getitem__(self, file_id: str) -> PendingQueueDispatch:
        return self._pending[file_id]

    def __iter__(self) -> Iterator[str]:
        return iter(self._pending)

    def __len__(self) -> int:
        return len(self._pending)

    def next_sequence(self, file_id: str) -> int:
        sequence = self.sequence(file_id) + 1
        self._revisions[file_id] = sequence
        return sequence

    def sequence(self, file_id: str) -> int:
        return self._revisions.get(file_id, 0)

    def owns(self, file_id: str, dispatch: PendingQueueDispatch) -> bool:
        return self._pending.get(file_id) is dispatch and self.sequence(file_id) == dispatch.operation_sequence

    def admit(self, file_id: str, dispatch: PendingQueueDispatch) -> None:
        self._pending[file_id] = dispatch

    def detach(self, file_id: str) -> PendingQueueDispatch | None:
        return self._pending.pop(file_id, None)

    def retire(self, file_id: str, dispatch: PendingQueueDispatch) -> bool:
        if self._pending.get(file_id) is not dispatch:
            return False
        del self._pending[file_id]
        return True

    def restore(self, file_id: str, dispatch: PendingQueueDispatch) -> None:
        self._pending.setdefault(file_id, dispatch)

    def record_failure(self, file_id: str, sequence: int) -> None:
        self._failed[file_id] = sequence

    def take_failure(self, file_id: str, sequence: int) -> bool:
        if self._failed.get(file_id) != sequence:
            return False
        del self._failed[file_id]
        return True

    def record_membership(self, file_id: str, sequence: int) -> bool:
        dispatch = self._pending.get(file_id)
        if dispatch is None:
            return True
        if dispatch.operation_sequence != sequence or dispatch.status_lifecycle_recorded:
            return False
        dispatch.status_lifecycle_recorded = True
        return True

    def acknowledge_final_folder(self, file_id: str, dispatch: PendingQueueDispatch) -> None:
        if dispatch.final_folder is not None and self.owns(file_id, dispatch):
            dispatch.final_folder.acknowledged = True

    def record_final_folder_child(self, root_file_id: str) -> None:
        dispatch = self._pending.get(root_file_id)
        if dispatch is not None and dispatch.final_folder is not None and self.owns(root_file_id, dispatch):
            dispatch.final_folder.child_placed = True

    def observe(
            self, statuses: QueueStatusRows, operations: Iterable[LftpOperation],
            proven: set[str] | None,
            *, final_folder_proven: Callable[[str, PendingQueueDispatch, PendingFinalFolderQueue], bool] | None = None,
    ) -> Iterator[QueueStatusObservation]:
        idle_operations = None
        for file_id, dispatch in tuple(self._pending.items()):
            if isinstance(dispatch.queue_guard, StagingQueueGuard):
                continue
            if idle_operations is None:
                idle_operations = latest_queue_operations(operations) if not statuses.active_ids else {}
            acknowledgement = acknowledge_queue_status(
                statuses.by_id.get(file_id),
                target_present=file_id in statuses.active_ids,
                any_active_work=bool(statuses.active_ids),
                resume_binding_required=dispatch.resume_source_identity is not None,
                operation=idle_operations.get((file_id, dispatch.operation_sequence)),
                completion_proven=proven is None or file_id in proven,
            )
            folder = dispatch.final_folder
            if (acknowledgement.disposition is QueueDisposition.COMPLETION_UNPROVEN
                    and folder is not None and folder.acknowledged and folder.child_placed
                    and final_folder_proven is not None and self.owns(file_id, dispatch)
                    and final_folder_proven(file_id, dispatch, folder)):
                acknowledgement = QueueAcknowledgement(
                    QueueDisposition.IDLE_FINAL_FOLDER, acknowledgement.future_outcome,
                )
            yield QueueStatusObservation(file_id, dispatch, acknowledgement)

    def settle_status(self, observation: QueueStatusObservation) -> bool:
        file_id, dispatch = observation.file_id, observation.dispatch
        if observation.acknowledgement.disposition is QueueDisposition.IDLE_FINAL_FOLDER:
            return self.owns(file_id, dispatch) and self.retire(file_id, dispatch)
        if observation.acknowledgement.disposition in (
                QueueDisposition.RUNNING, QueueDisposition.FUTURE_REJECTED, QueueDisposition.IDLE_COMPLETION):
            return self.retire(file_id, dispatch)
        return self._pending.get(file_id) is dispatch
