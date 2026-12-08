"""Admission policy for local and remote Delete requests."""

from dataclasses import dataclass
from enum import Enum


class DeleteAdmissionKind(Enum):
    ENQUEUE = "enqueue"
    COALESCE = "duplicate_pending"
    WAITERS_FULL = "duplicate_delete_waiters_full"
    BACKLOG_FULL = "delete_backlog_full"


@dataclass(frozen=True)
class PendingDelete:
    waiters: int
    origin: str


@dataclass(frozen=True)
class DeleteAdmission:
    kind: DeleteAdmissionKind
    count: int = 0
    limit: int = 0
    promote_origin: bool = False


def decide_delete_admission(
        pending: PendingDelete | None, backlog: int, *, waiters: int, origin: str, remote: bool,
        waiter_limit: int, backlog_limit: int,
) -> DeleteAdmission:
    if pending is None:
        if backlog >= backlog_limit:
            return DeleteAdmission(DeleteAdmissionKind.BACKLOG_FULL, backlog, backlog_limit)
        return DeleteAdmission(DeleteAdmissionKind.ENQUEUE)
    if pending.waiters + waiters > waiter_limit:
        return DeleteAdmission(DeleteAdmissionKind.WAITERS_FULL, pending.waiters, waiter_limit)
    return DeleteAdmission(
        DeleteAdmissionKind.COALESCE, pending.waiters + waiters,
        promote_origin=remote and pending.origin == "auto_queue" and origin != "auto_queue",
    )
