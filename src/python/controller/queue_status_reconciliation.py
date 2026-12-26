"""Interpret a fresh Queue observation without applying Controller side effects."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from enum import Enum
from dataclasses import dataclass
from functools import cache, partial
from itertools import chain
from typing import TYPE_CHECKING, Callable, Iterable, NamedTuple, Optional, Set

from model.transfer import FILE_KINDS, TransferStatus
from model import ModelFile

from .queue_trace import QueueTrace, status_membership_fields

from .active_progress_publication import status_rows_by_file_id
from .lftp_operation_settlement import LftpCompletion, LftpOperation


if TYPE_CHECKING:
    from common import PathPair
    from model import Model

    from .controller_persist import ControllerPersist
    from .lftp_operation_owner import LftpOperationOwner
    from .model_builder import ModelBuilder
    from .pending_completion import PendingCompletions
    from .queue_dispatch_registry import PendingFinalFolderQueue, PendingQueueDispatch, QueueDispatchRegistry
    from .startup_resume import FolderResumeProgress, StartupRecoveryOwners


def retire_missing_queue_dispatches(
        pending: QueueDispatchRegistry, model: Model, trace: QueueTrace, flow: Callable[[str, object], str | None],
) -> None:
    for file_id, dispatch in pending.retire_missing_targets(model):
        operation_sequence = dispatch.operation_sequence
        trace.exclusion(
            file_id, "queue_pending_dispatch_retired", lambda: {
                "schema": "fractional_mtime_redownload.queue_pending.v1",
                "phase": "pending_dispatch_retired",
                "retirement_reason": "model_missing",
                "operation_sequence_present": type(operation_sequence) is int and operation_sequence > 0,
            }, flow_id=flow(file_id, operation_sequence),
        )

class QueueStatusPoll(NamedTuple):
    operational: Mapping[str, Sequence[TransferStatus]]
    membership: Mapping[str, Sequence[TransferStatus]]

    @classmethod
    def capture(cls, statuses: Sequence[TransferStatus] | set[str], raw: Sequence[TransferStatus] | None) -> QueueStatusPoll:
        operational = dict.fromkeys(statuses, ()) if isinstance(statuses, set) else status_rows_by_file_id(statuses)
        membership = operational if raw is None or raw is statuses else status_rows_by_file_id(raw)
        return cls(operational, membership)


def idle_named_pairs(
        raw: Sequence[TransferStatus], shown: Sequence[TransferStatus], configured: Mapping[str, object],
) -> frozenset[str]:
    """Only an intact listing of known pairs can establish a disjoint scope."""
    if not raw or len(raw) != len(shown) or any(a is not b for a, b in zip(raw, shown)):
        return frozenset()
    busy = {row.path_pair_id for row in raw}
    if not all(pair and pair in configured for pair in busy):
        return frozenset()
    return frozenset(pair for pair in configured if pair and pair not in busy)


class QueueDisposition(Enum):
    QUEUED = ("queued", "pending", None)
    RUNNING_UNPROVEN = ("ambiguous", "pending", "running_identity_unproven")
    RUNNING = ("running", "accepted", "running_status_observed")
    OTHER_ACTIVE_WORK = ("ambiguous", "pending", "other_active_work")
    FUTURE_PENDING = ("future_pending", "pending", None)
    FUTURE_REJECTED = ("rejected", "rejected", "queue_future_rejected")
    COMPLETION_UNPROVEN = ("ambiguous", "pending", "physical_completion_unproven")
    IDLE_COMPLETION = ("idle_completion", "accepted", "fresh_idle_without_active_status")
    IDLE_FINAL_FOLDER = ("idle_completion", "accepted", "fresh_idle_with_verified_final_folder")

    @property
    def retires_dispatch(self) -> bool:
        return self in (self.RUNNING, self.FUTURE_REJECTED, self.IDLE_COMPLETION, self.IDLE_FINAL_FOLDER)

    def trace_details(self, future_outcome: str) -> dict[str, object]:
        acknowledgement, result, reason = self.value
        details: dict[str, object] = {
            "schema": "fractional_mtime_redownload.queue_status_ack.v2",
            "status_acknowledgement": acknowledgement,
            "future_outcome": future_outcome,
            "result": result,
        }
        if reason is not None:
            details["reason" if result == "pending" else "retirement_reason"] = reason
        return details


def queue_operations_by_attempt(operations: Iterable[LftpOperation]) -> dict[tuple[str | None, int], list[LftpOperation]]:
    attempts: dict[tuple[str | None, int], list[LftpOperation]] = {}
    for operation in operations:
        if operation.action == "queue":
            attempts.setdefault((operation.file_id, operation.operation_sequence), []).append(operation)
    return attempts


def acknowledge_queue_status(
        status: TransferStatus | None, *, target_present: bool, any_active_work: bool,
        resume_binding_required: bool, operation: LftpOperation | None, completion_proven: bool,
) -> tuple[QueueDisposition, str]:
    if target_present:
        if status is not None and status.state == TransferStatus.State.QUEUED:
            return QueueDisposition.QUEUED, "not_observed"
        if resume_binding_required and (
                status is None or status.state != TransferStatus.State.RUNNING or
                status.type not in FILE_KINDS
        ):
            # Only a running GET/PGET can make a replacement resume binding durable.
            return QueueDisposition.RUNNING_UNPROVEN, "not_observed"
        return QueueDisposition.RUNNING, "not_observed"
    if any_active_work:
        return QueueDisposition.OTHER_ACTIVE_WORK, "not_observed"

    future_outcome = "not_observed"
    if operation is not None:
        if not operation.future.done():
            return QueueDisposition.FUTURE_PENDING, "pending"
        completion = LftpCompletion.harvest(operation)
        future_outcome = completion.queue_future_outcome
        if completion.failed:
            return QueueDisposition.FUTURE_REJECTED, future_outcome
    if not completion_proven:
        # A healthy idle poll alone cannot distinguish a fast completed GET
        # from a Queue that never started.
        return QueueDisposition.COMPLETION_UNPROVEN, future_outcome
    return QueueDisposition.IDLE_COMPLETION, future_outcome

@dataclass(frozen=True)
class QueueStatusReconciler:
    pending: QueueDispatchRegistry
    operations: LftpOperationOwner
    recovery: StartupRecoveryOwners
    persist: ControllerPersist
    builder: ModelBuilder
    completions: PendingCompletions
    path_pairs: Mapping[str, PathPair]
    downloading: Iterable[tuple[str, str | None, str | None]]
    native: bool
    complete_membership: Callable[[list[TransferStatus]], bool]
    final_proof: Callable[[str, PendingQueueDispatch, PendingFinalFolderQueue], bool]
    publish_progress: Callable[[str, PendingQueueDispatch, FolderResumeProgress], object]
    stopped: Callable[[str, str | None], bool]
    trace: QueueTrace
    flow: Callable[[str, object], str | None]
    membership_trace: Callable[[str, int], Callable[[str, dict[str, object]], None] | None]

    def reconcile(
            self, statuses: Sequence[TransferStatus] | Set[str],
            idle_completion_proven_file_ids: Optional[Set[str]] = None,
            diagnostic_statuses: Optional[Sequence[TransferStatus]] = None,
            filtered_status_file_ids: Optional[Set[str]] = None,
            poll_correlation: Optional[str] = None,
            retired_final_folder_file_ids: Optional[Set[str]] = None,
    ) -> set[tuple[str, Optional[str], Optional[str]]]:
        """Apply fresh Queue dispositions and hand proved idle completions to ModelUpdater.

        Only operational rows can confirm a launch. Retain the raw poll separately
        for diagnostic membership, startup ownership and native census proof.
        """
        pending = self.pending
        recovery_owners = self.recovery
        if not pending and not recovery_owners:
            return set()

        poll = QueueStatusPoll.capture(statuses, diagnostic_statuses)
        retired_without_running: set[tuple[str, Optional[str], Optional[str]]] = set()
        native = self.native

        @cache
        def complete_membership() -> bool:
            return isinstance(diagnostic_statuses, list) and (
                not native or self.complete_membership(diagnostic_statuses)
            )

        def verify_final_folder(
                file_id: str, dispatch: PendingQueueDispatch, receipt: PendingFinalFolderQueue,
        ) -> bool:
            return (native and not diagnostic_statuses and not filtered_status_file_ids
                    and self.operations.status_future is None and complete_membership()
                    and self.final_proof(file_id, dispatch, receipt))

        def record_membership(file_id: str, sequence: int, status: TransferStatus | None, count: int) -> None:
            recorder = self.membership_trace(file_id, sequence)
            if recorder is not None:
                recorder("status_membership", status_membership_fields(
                    status, count, raw_available=diagnostic_statuses is not None, poll_correlation=poll_correlation,
                    filtered=isinstance(filtered_status_file_ids, set) and file_id in filtered_status_file_ids,
                ))

        idle_pairs = frozenset[str]()
        if (idle_completion_proven_file_ids and isinstance(statuses, list) and statuses and diagnostic_statuses
                and not filtered_status_file_ids and self.operations.status_future is None and complete_membership()):
            idle_pairs = idle_named_pairs(diagnostic_statuses, statuses, self.path_pairs)
        for settled in pending.reconcile_status(
                poll, self.operations.operations(), idle_completion_proven_file_ids, recovering=recovery_owners,
                idle_pairs=idle_pairs,
                final_folder_proven=verify_final_folder if retired_final_folder_file_ids is not None else None,
                record_membership=record_membership,
        ):
            file_id, dispatch, disposition = settled.file_id, settled.dispatch, settled.disposition
            if disposition is QueueDisposition.RUNNING:
                if dispatch.resume_source_identity is not None:
                    self.persist.resume_source_identities[file_id] = dispatch.resume_source_identity
                if settled.saved_progress is not None:
                    self.publish_progress(file_id, dispatch, settled.saved_progress)
                if settled.startup_status is not None:
                    self.builder.confirm_startup_folder_progress(file_id, settled.startup_status)
            elif disposition.retires_dispatch and file_id in recovery_owners:
                self.builder.clear_startup_folder_progress(file_id)

            self.trace.exclusion(
                file_id, "queue_status_ack", partial(disposition.trace_details, settled.future_outcome),
                flow_id=self.flow(file_id, dispatch.operation_sequence),
            )
            if disposition is QueueDisposition.IDLE_FINAL_FOLDER:
                assert retired_final_folder_file_ids is not None
                retired_final_folder_file_ids.add(file_id)
            if disposition is QueueDisposition.IDLE_COMPLETION and not self.stopped(
                    dispatch.name, dispatch.path_pair_id,
            ):
                self.completions.regular.accept_queue(file_id, dispatch.operation_sequence)
                pair = self.path_pairs.get(dispatch.path_pair_id)
                retired_without_running.add((
                    dispatch.name, dispatch.path_pair_id, pair.name if pair is not None else None,
                ))
        if recovery_owners and complete_membership() and all(
                row.path_pair_id in (self.path_pairs or {None: None}) for row in diagnostic_statuses or ()
        ):
            # A fresh complete poll can transfer a startup claim from the
            # dispatch to a running job, then to the completion owner. Keep
            # last tick's active names through that retirement handoff.
            recovery_owners.retain(chain(
                pending, poll.membership, filtered_status_file_ids or (),
                (file_id for file_id in self.operations.non_status_file_ids() if file_id is not None),
            ), chain(
                self.completions.snapshot().file_ids,
                (ModelFile.build_file_id(name, pair_id) for name, pair_id, _ in chain(
                    self.downloading, retired_without_running,
                )),
            ))
        return retired_without_running
