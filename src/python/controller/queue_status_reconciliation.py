"""Interpret a fresh Queue observation without applying Controller side effects."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from enum import Enum
from typing import Iterable, NamedTuple

from lftp import LftpJobStatus

from .active_progress_publication import status_rows_by_file_id
from .lftp_operation_settlement import LftpCompletion, LftpOperation


class QueueStatusPoll(NamedTuple):
    operational: Mapping[str, Sequence[LftpJobStatus]]
    membership: Mapping[str, Sequence[LftpJobStatus]]

    @classmethod
    def capture(cls, statuses: Sequence[LftpJobStatus] | set[str], raw: Sequence[LftpJobStatus] | None) -> QueueStatusPoll:
        operational = dict.fromkeys(statuses, ()) if isinstance(statuses, set) else status_rows_by_file_id(statuses)
        membership = operational if raw is None or raw is statuses else status_rows_by_file_id(raw)
        return cls(operational, membership)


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
        status: LftpJobStatus | None, *, target_present: bool, any_active_work: bool,
        resume_binding_required: bool, operation: LftpOperation | None, completion_proven: bool,
) -> tuple[QueueDisposition, str]:
    if target_present:
        if status is not None and status.state == LftpJobStatus.State.QUEUED:
            return QueueDisposition.QUEUED, "not_observed"
        if resume_binding_required and (
                status is None or status.state != LftpJobStatus.State.RUNNING or
                status.type not in (LftpJobStatus.Type.GET, LftpJobStatus.Type.PGET)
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
