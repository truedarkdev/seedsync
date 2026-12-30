"""Own pending Queue attempts until a matching backend outcome settles them."""

from __future__ import annotations

from collections.abc import Callable, Container, Iterable, Iterator, Mapping
from contextlib import suppress
from dataclasses import dataclass, field
from functools import cache
from time import monotonic
from typing import TYPE_CHECKING

from model.transfer import TransferExit, TransferJob, TransferKind, TransferStatus
from model import ModelError, ModelFile
from model.file import rendered_descendant_matches

from .lftp_operation_settlement import LftpCompletion
from .queue_admission import QueueGuard, QueueOwnership, RootQueueGuard
from .queue_status_reconciliation import (
    QueueDisposition, QueueStatusPoll, acknowledge_queue_status, queue_operations_by_attempt,
)

if TYPE_CHECKING:
    from model import Model
    from system import SystemFile

    from .child_resume import ChildQueueSource
    from .controller_persist import FolderIntentWrite
    from .download_start_lifecycle import DownloadStartLifecycle, DownloadStartLifecycleEntry
    from .lftp_operation_settlement import LftpOperation
    from .queue_dispatch import FolderQueueAuthority, ResumeMeasurement
    from .startup_resume import FolderResumeProgress, SavedFolderSource, VerifiedSavedFolderProgress


@dataclass
class PendingFinalFolderQueue:
    source: SystemFile
    fingerprint: str | None
    refresh_generation: int
    acknowledged: bool = False
    child_placed: bool = False
    restored_at: int | None = None


@dataclass
class PendingQueueDispatch:
    accepted_at_monotonic: float
    name: str = ""
    path_pair_id: str | None = None
    is_dir: bool = False
    operation_sequence: int = 0
    resume_source_identity: tuple[int, int] | None = None
    # Submission alone does not grant nested-leaf publication authority.
    child_source: ChildQueueSource | None = None
    queue_guard: QueueGuard | None = None
    status_lifecycle_recorded: bool = field(default=False, compare=False)
    awaiting_journal: bool = field(default=False, compare=False)
    folder_resume_intent: tuple[str, str] | None = None
    folder_restart_source: SavedFolderSource | None = None
    folder_queue_authority: FolderQueueAuthority | None = None
    joined_folder_write: tuple[FolderIntentWrite, tuple[str, str] | None] | None = None
    final_folder: PendingFinalFolderQueue | None = None
    download_start_before: DownloadStartLifecycleEntry | None = None
    startup_folder_recovery: bool = False
    startup_folder_source_changed: bool = False
    startup_folder_progress: FolderResumeProgress | None = None
    startup_folder_verified_progress: VerifiedSavedFolderProgress | None = None
    startup_folder_ack_pending: bool = False
    submission_started: bool = field(default=False, compare=False)
    next_evidence_scan: float = field(default=0.0, compare=False)
    job: TransferJob | None = None
    stopped_source: SystemFile | None = field(default=None, compare=False, repr=False)
    resume_proof: ResumeMeasurement | None = field(default=None, compare=False, repr=False)
    acknowledged: bool = field(default=False, compare=False)
    requested_source: tuple[int, int] | None = field(default=None, compare=False)
    fresh_queue_size: int | None = field(default=None, compare=False)

    @property
    def awaiting_file(self) -> bool:
        return not self.awaiting_journal and self.submitted_file

    @property
    def submitted_file(self) -> bool:
        """Transport acceptance alone cannot authorize file completion."""
        return bool(
            self.acknowledged and self.submission_started and self.path_pair_id
            and not self.is_dir and self.job is None
            and self.child_source is None and self.queue_guard is None and "/" not in self.name
        )

    def take_guard(self) -> QueueGuard | None:
        guard, self.queue_guard = self.queue_guard, None
        return guard

    def take_startup_progress(self) -> FolderResumeProgress | None:
        progress, self.startup_folder_progress = self.startup_folder_progress, None
        self.startup_folder_ack_pending = False
        return progress


def pending_queue_observation(
        pending: Iterable[PendingQueueDispatch], *, transport_empty: bool, now: float,
        idle_pairs: frozenset[str] = frozenset(),
) -> tuple[float, set[str | None]]:
    """Schedule evidence for a pending Queue without granting completion.

    An accepted mirror can finish between two polls. Observe startup promptly
    and request Local evidence for an unseen finish. Back off full pair reads
    independently of status checks. A filtered native row never means idle.
    """
    delay = 1.0
    pairs: set[str | None] = set()
    for dispatch in pending:
        if not isinstance(dispatch, PendingQueueDispatch) or not dispatch.submission_started:
            continue
        age = now - dispatch.accepted_at_monotonic
        if age < 10:
            delay = 0.1
        if (transport_empty or dispatch.path_pair_id in idle_pairs) and age >= 2 and now >= dispatch.next_evidence_scan:
            pairs.add(dispatch.path_pair_id)
            dispatch.next_evidence_scan = now + min(30.0, max(5.0, age))
    return delay, pairs


@dataclass(frozen=True)
class QueueStatusSettlement:
    file_id: str
    dispatch: PendingQueueDispatch
    disposition: QueueDisposition
    future_outcome: str
    startup_status: TransferStatus | None = None
    saved_progress: FolderResumeProgress | None = None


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

    def owns(self, file_id: str, dispatch: PendingQueueDispatch, *, revision: int | None = None) -> bool:
        expected = dispatch.operation_sequence if revision is None else revision
        return self._pending.get(file_id) is dispatch and self.sequence(file_id) == expected

    @staticmethod
    def bound_dispatch(operation: LftpOperation) -> PendingQueueDispatch | None:
        dispatch = getattr(operation, "pending_dispatch", None)
        return dispatch if isinstance(dispatch, PendingQueueDispatch) else None

    def owns_operation(self, operation: LftpOperation, dispatch: PendingQueueDispatch) -> bool:
        file_id = operation.file_id
        return file_id is not None and self.owns(file_id, dispatch, revision=operation.operation_sequence)

    def operation_is_current(self, operation: LftpOperation) -> bool:
        return operation.file_id is None or self.sequence(operation.file_id) == operation.operation_sequence

    def submitting_saved_folder(self, file_id: str, operations: Iterable[LftpOperation]) -> bool:
        """Do not move a verified leaf out from under a saved Queue before its send."""
        dispatch = self._pending.get(file_id)
        return bool(dispatch is not None and dispatch.startup_folder_recovery and any(
            op.action == "queue" and self.bound_dispatch(op) is dispatch and self.owns_operation(op, dispatch)
            for op in operations
        ))

    def ownership(
            self, file: ModelFile, operations: Iterable[LftpOperation], *, recovering: bool,
            stop_boundary: bool, pending_completion: bool, pending_timeout: float,
    ) -> QueueOwnership:
        file_id = file.file_id
        pending = self._pending.get(file_id)
        retry = (not recovering and pending is not None and monotonic() - pending.accepted_at_monotonic >= pending_timeout
                 and not any(
                     operation.action == "queue" and operation.file_id == file_id
                     and operation.operation_sequence == pending.operation_sequence
                     and getattr(operation, "pending_dispatch", None) is pending for operation in operations
                 ))
        active = not pending_completion and file.state in (file.State.QUEUED, file.State.DOWNLOADING)
        return QueueOwnership(active, (recovering and not stop_boundary) or (pending is not None and not retry),
                              stop_boundary, retry)

    def admit(self, file_id: str, dispatch: PendingQueueDispatch) -> None:
        self._pending[file_id] = dispatch

    def can_reserve(self, file_id: str, dispatch: PendingQueueDispatch) -> bool:
        current = self._pending.get(file_id)
        return (self.sequence(file_id) == dispatch.operation_sequence and
                (current is None or current is dispatch or current.operation_sequence != dispatch.operation_sequence))

    def reserve(
            self, file_id: str, dispatch: PendingQueueDispatch, *, resumed_at: float | None = None,
            fence: Callable[[Callable[[], bool]], bool] | None = None,
    ) -> bool:
        if not self.can_reserve(file_id, dispatch):
            return False
        if fence is not None:
            return self._reserve_under_fence(file_id, dispatch, fence, resumed_at)
        if resumed_at is not None:
            dispatch.accepted_at_monotonic = resumed_at
        self.admit(file_id, dispatch)
        return True

    def _reserve_under_fence(
            self, file_id: str, dispatch: PendingQueueDispatch, fence: Callable[[Callable[[], bool]], bool],
            resumed_at: float | None,
    ) -> bool:
        """A fence may decline after installing a dispatch, or its revision may expire."""
        predecessor = None
        installed = accepted = False

        def install() -> bool:
            nonlocal predecessor, installed
            if installed:
                return self.owns(file_id, dispatch)
            predecessor = self._pending.get(file_id)
            installed = self.reserve(file_id, dispatch, resumed_at=resumed_at)
            return installed

        try:
            accepted = fence(install) and installed and self.owns(file_id, dispatch)
            return accepted
        finally:
            if (installed and not accepted and predecessor is not dispatch and not dispatch.submission_started
                    and self.retire(file_id, dispatch) and predecessor is not None
                    and self.sequence(file_id) == dispatch.operation_sequence):
                self.restore(file_id, predecessor)

    def begin_submission(self, file_id: str, dispatch: PendingQueueDispatch) -> bool:
        if dispatch.submission_started or not self.owns(file_id, dispatch):
            return False
        dispatch.submission_started = True
        return True

    def detach(self, file_id: str) -> PendingQueueDispatch | None:
        return self._pending.pop(file_id, None)

    def retire(self, file_id: str, dispatch: PendingQueueDispatch) -> bool:
        if self._pending.get(file_id) is not dispatch:
            return False
        del self._pending[file_id]
        return True

    def rollback_failed(
            self, file_id: str, dispatch: PendingQueueDispatch, download_starts: DownloadStartLifecycle | None,
    ) -> bool:
        """Release a failed attempt and report whether it still owned its pending slot."""
        current = self._pending.get(file_id)
        if self.sequence(file_id) != dispatch.operation_sequence or (current is not None and current is not dispatch):
            return False
        retired = self.retire(file_id, dispatch)
        # A fresh status may already have retired the dispatch before the failed Future arrives.
        if download_starts is not None:
            download_starts.rollback_queue(file_id, dispatch.download_start_before)
        return retired

    def retire_missing_targets(self, model: Model) -> Iterator[tuple[str, PendingQueueDispatch]]:
        for file_id, dispatch in tuple(self._pending.items()):
            with suppress(ModelError):
                model.get_file(file_id)
                continue
            # A nested dispatch may be rendered in its selected root without a model index entry.
            parts = dispatch.name.split("/")
            if len(parts) > 1 and all(part not in ("", ".", "..") for part in parts) and \
                    "\\" not in dispatch.name and ModelFile.build_file_id(dispatch.name, dispatch.path_pair_id) == file_id:
                with suppress(ModelError):
                    root = model.get_file(ModelFile.build_file_id(parts[0], dispatch.path_pair_id))
                    if rendered_descendant_matches(root, parts[1:], file_id, require_unique=True)[0]:
                        continue
            if self.retire(file_id, dispatch):
                yield file_id, dispatch

    def restore(
            self, file_id: str, dispatch: PendingQueueDispatch, *, rejected_stop: int | None = None,
    ) -> None:
        if self._pending.setdefault(file_id, dispatch) is dispatch and dispatch.final_folder is not None:
            # A rejected Stop restores the folder proof, but never changes the
            # original native operation's identity or authorizes an older poll.
            dispatch.final_folder.restored_at = rejected_stop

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

    def acknowledge_queue(
            self, file_id: str, dispatch: PendingQueueDispatch, completion: LftpCompletion,
    ) -> FolderResumeProgress | None:
        if completion.failed:
            return None
        if completion.prompt_timed_out:
            # Keep this attempt's receipt for a matching MIRROR, even if an
            # in-flight Stop has temporarily detached the dispatch.
            dispatch.startup_folder_ack_pending = dispatch.startup_folder_progress is not None
            return None
        if not self.owns(file_id, dispatch):
            return None
        dispatch.acknowledged = True
        if dispatch.final_folder is not None:
            dispatch.final_folder.acknowledged = True
        return dispatch.take_startup_progress()

    def owns_file_check(self, file_id: str, sequence: int) -> bool:
        """Only an acknowledged native root attempt can finish without a running poll."""
        dispatch = self._pending.get(file_id)
        return bool(
            dispatch and dispatch.awaiting_file
            and dispatch.operation_sequence == sequence and self.owns(file_id, dispatch)
            and ModelFile.build_file_id(dispatch.name, dispatch.path_pair_id) == file_id
        )

    def record_final_folder_child(self, root_file_id: str) -> None:
        dispatch = self._pending.get(root_file_id)
        if dispatch is not None and dispatch.final_folder is not None and self.owns(root_file_id, dispatch):
            dispatch.final_folder.child_placed = True

    def accept_exits(self, exits: tuple[TransferExit, ...]) -> tuple[TransferExit, ...]:
        """Only an exit for this exact submission can release an unseen Queue."""
        accepted: list[TransferExit] = []
        settled: dict[str, PendingQueueDispatch] = {}
        for result in exits:
            file_id = ModelFile.build_file_id(result.name, result.pair)
            dispatch = self._pending.get(file_id)
            if dispatch is not None:
                if dispatch.job != result.identity or not self.owns(file_id, dispatch):
                    continue
                settled[file_id] = dispatch
            accepted.append(result)
        # Bind the whole response before releasing anything. Otherwise an
        # older exit following the current one would look like an unbound job.
        for file_id, dispatch in settled.items():
            self.retire(file_id, dispatch)
        return tuple(accepted)

    def reconcile_status(
            self, poll: QueueStatusPoll, operations: Iterable[LftpOperation], proven: set[str] | None, *,
            recovering: Container[str] = (), idle_pairs: frozenset[str] = frozenset(),
            final_folder_proven: Callable[[str, PendingQueueDispatch, PendingFinalFolderQueue], bool] | None = None,
            record_membership: Callable[[str, int, TransferStatus | None, int], None] | None = None,
    ) -> Iterator[QueueStatusSettlement]:
        """Settle current attempts for one poll before handing effects to the caller."""
        statuses, membership = poll.operational, poll.membership

        # A reentrant observer must not make an older poll current for a
        # predecessor restored by Stop, including for later rows in this poll.
        snapshot = tuple((file_id, dispatch, self.sequence(file_id)) for file_id, dispatch in self._pending.items())

        @cache
        def native_receipts() -> dict[tuple[str | None, int], list[LftpOperation]]:
            return queue_operations_by_attempt(operations)

        for file_id, dispatch, revision in snapshot:
            if isinstance(dispatch.queue_guard, RootQueueGuard) or not self.owns(file_id, dispatch, revision=revision):
                continue
            rows = statuses.get(file_id)
            status = rows[-1] if rows else None
            if dispatch.job is not None and (not rows or len(rows) != 1 or status is None
                                             or dispatch.job != (status.id, status.type.value)):
                continue
            members = rows if membership is statuses else membership.get(file_id)
            member_count = len(members) if members else 0
            member_status = status if members is rows else members[-1] if members else None
            key = file_id, dispatch.operation_sequence
            operation = None
            peer_idle = (dispatch.path_pair_id in idle_pairs and dispatch.submission_started and not members
                         and proven is not None and file_id in proven
                         and file_id == ModelFile.build_file_id(dispatch.name, dispatch.path_pair_id))
            if not statuses or peer_idle:
                # Legacy operations may be unbound. An explicitly bound receipt never belongs to a different attempt.
                operation = next((entry for entry in reversed(native_receipts().get(key, ()))
                                  if (bound := getattr(entry, "pending_dispatch", None)) is None or bound is dispatch), None)
            disposition, future = acknowledge_queue_status(
                status,
                target_present=rows is not None,
                any_active_work=bool(statuses) and not peer_idle,
                resume_binding_required=dispatch.resume_source_identity is not None,
                operation=operation,
                completion_proven=proven is None or file_id in proven,
            )
            folder = dispatch.final_folder
            if (disposition is QueueDisposition.COMPLETION_UNPROVEN
                    and folder is not None and folder.acknowledged and folder.child_placed
                    and revision in (dispatch.operation_sequence, folder.restored_at)
                    and final_folder_proven is not None and self.owns(file_id, dispatch, revision=revision)
                    and final_folder_proven(file_id, dispatch, folder)):
                disposition = QueueDisposition.IDLE_FINAL_FOLDER
            resumed = dispatch.stopped_source is not None
            startup = status if (disposition is QueueDisposition.RUNNING and (file_id in recovering or resumed)
                                 and member_count == 1) else None
            progress = None
            if (startup is not None and startup.type is TransferKind.FOLDER_WORK
                    and dispatch.startup_folder_progress is not None):
                acknowledged = dispatch.startup_folder_ack_pending
                if not acknowledged:
                    matches = [operation for operation in native_receipts().get(key, ())
                               if getattr(operation, "pending_dispatch", None) is dispatch]
                    acknowledged = (len(matches) == 1 and matches[0].future.done()
                                    and not LftpCompletion.harvest(matches[0]).failed)
                if acknowledged:
                    progress = dispatch.startup_folder_progress
            if record_membership is not None:
                with suppress(Exception):
                    record_membership(file_id, dispatch.operation_sequence, member_status,
                                      member_count or int(rows is not None))
            if not self.owns(file_id, dispatch, revision=revision):
                continue
            if startup is not None and not resumed and file_id not in recovering:
                startup = None
            progress = (dispatch.take_startup_progress() if startup is not None and progress is not None
                        and progress is dispatch.startup_folder_progress else None)
            # A Stop parked behind a reset still needs the submitted
            # dispatch until the Queue receipt can be delivered.
            if disposition.retires_dispatch and not (dispatch.awaiting_journal and disposition is QueueDisposition.RUNNING):
                self.retire(file_id, dispatch)
            yield QueueStatusSettlement(file_id, dispatch, disposition, future, startup, progress)
