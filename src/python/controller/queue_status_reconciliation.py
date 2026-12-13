"""Interpret a fresh Queue observation without applying Controller side effects."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Iterable

from lftp import LftpJobStatus

from .lftp_operation_settlement import LftpCompletion, LftpOperation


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


@dataclass(frozen=True)
class QueueAcknowledgement:
    disposition: QueueDisposition
    future_outcome: str = "not_observed"

    def trace_details(self) -> dict[str, object]:
        acknowledgement, result, reason = self.disposition.value
        details: dict[str, object] = {
            "schema": "fractional_mtime_redownload.queue_status_ack.v2",
            "status_acknowledgement": acknowledgement,
            "future_outcome": self.future_outcome,
            "result": result,
        }
        if reason is not None:
            details["reason" if result == "pending" else "retirement_reason"] = reason
        return details


def latest_queue_operations(operations: Iterable[LftpOperation]) -> dict[tuple[str | None, int], LftpOperation]:
    return {(operation.file_id, operation.operation_sequence): operation
            for operation in operations if operation.action == "queue"}


def acknowledge_queue_status(
        status: LftpJobStatus | None, *, target_present: bool, any_active_work: bool,
        resume_binding_required: bool, operation: LftpOperation | None, completion_proven: bool,
) -> QueueAcknowledgement:
    if target_present:
        if status is not None and status.state == LftpJobStatus.State.QUEUED:
            return QueueAcknowledgement(QueueDisposition.QUEUED)
        if resume_binding_required and (
                status is None or status.state != LftpJobStatus.State.RUNNING or
                status.type not in (LftpJobStatus.Type.GET, LftpJobStatus.Type.PGET)
        ):
            # Only a running GET/PGET can make a replacement resume binding durable.
            return QueueAcknowledgement(QueueDisposition.RUNNING_UNPROVEN)
        return QueueAcknowledgement(QueueDisposition.RUNNING)
    if any_active_work:
        return QueueAcknowledgement(QueueDisposition.OTHER_ACTIVE_WORK)

    future_outcome = "not_observed"
    if operation is not None:
        if not operation.future.done():
            return QueueAcknowledgement(QueueDisposition.FUTURE_PENDING, "pending")
        completion = LftpCompletion.harvest(operation)
        future_outcome = completion.queue_future_outcome
        if completion.failed:
            return QueueAcknowledgement(QueueDisposition.FUTURE_REJECTED, future_outcome)
    if not completion_proven:
        # A healthy idle poll alone cannot distinguish a fast completed GET
        # from a Queue that never started.
        return QueueAcknowledgement(QueueDisposition.COMPLETION_UNPROVEN, future_outcome)
    return QueueAcknowledgement(QueueDisposition.IDLE_COMPLETION, future_outcome)
