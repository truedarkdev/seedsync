"""Settle completed LFTP commands on the controller owner thread."""

from __future__ import annotations

from concurrent.futures import Future
from dataclasses import dataclass
from enum import Enum
import time
from typing import TYPE_CHECKING, Callable, Literal

from .stop_settlement import StopSettlement

if TYPE_CHECKING:
    from .controller import PendingQueueDispatch, DownloadStartLifecycleEntry, _GuardedChildQueue, _GuardedStagingQueue


class QueueStagingAuthority(Enum):
    CURRENT = "current"
    CHANGED = "changed"
    WORK_LOCK_BUSY = "work_lock_busy"
    EXPIRED = "expired"


@dataclass(frozen=True)
class LftpQueueResult:
    """Backend result paired with the prompt outcome from the same PTY command."""

    result: object
    command_prompt_timed_out: bool
    child_pre_census_clear: bool = False
    refusal: str | None = None
    staging_authority: QueueStagingAuthority | None = None


@dataclass
class LftpOperation:
    action: str
    future: Future[object]
    file_id: str | None = None
    operation_sequence: int = 0
    pending_dispatch: PendingQueueDispatch | None = None
    download_start_lifecycle_before: DownloadStartLifecycleEntry | None = None
    # Populated only when the explicit executor diagnostic category is enabled.
    executor_correlation: str | None = None
    stop: StopSettlement | None = None
    retry_staged_queue: Callable[[], Future[object]] | None = None


@dataclass(frozen=True)
class LftpCompletion:
    outcome: Literal["accepted", "rejected", "error"]
    queue_result: LftpQueueResult | None = None
    error: Exception | None = None

    @classmethod
    def harvest(cls, operation: LftpOperation) -> LftpCompletion:
        """Inspect an already completed Future without waiting for backend work."""
        try:
            value = operation.future.result()
        except Exception as error:
            return cls("error", error=error)
        receipt = value if isinstance(value, LftpQueueResult) else None
        result = receipt.result if receipt is not None else value
        return cls("rejected" if operation.action in ("queue", "stop") and result is False else "accepted", receipt)

    @property
    def failed(self) -> bool:
        return self.outcome != "accepted"

    @property
    def prompt_timed_out(self) -> bool:
        return self.queue_result.command_prompt_timed_out if self.queue_result is not None else False

    @property
    def definitively_accepted(self) -> bool:
        return not self.failed and not self.prompt_timed_out

    @property
    def queue_future_outcome(self) -> str:
        return {"accepted": "success", "rejected": "backend_rejection", "error": "error"}[self.outcome]

    @property
    def rejection_reason(self) -> str:
        return {"accepted": "none", "rejected": "backend_rejected", "error": "backend_error"}[self.outcome]

    def queue_trace(self) -> dict[str, object]:
        return {
            "schema": "fractional_mtime_redownload.queue_future.v2",
            "dispatch_mode": "async_future",
            "outcome": (
                "prompt_timeout" if self.prompt_timed_out else
                "exception" if self.outcome == "error" else self.queue_future_outcome if self.failed else "accepted"
            ),
            "future_outcome": self.queue_future_outcome,
            "command_prompt_timed_out": self.prompt_timed_out,
            "status_acknowledgement": "not_applicable" if self.failed else "not_observed",
            "result": "rejected" if self.failed else "accepted",
        }

    def retirement_trace(self) -> dict[str, object]:
        return {
            "phase": "retirement",
            "classification": "timeout" if self.prompt_timed_out else "command_error" if self.failed else "none",
            "command_outcome": "prompt_timeout" if self.prompt_timed_out else "error" if self.failed else "success",
            "future_state": "finalized",
        }

    def guarded_failure(self, target: str, current: bool) -> tuple[str, int]:
        refusal = self.queue_result.refusal if self.queue_result is not None else None
        message = refusal or (
            "the transfer backend outcome is unknown" if self.prompt_timed_out else
            f"the {target} Queue was superseded" if not current else
            f"the transfer backend rejected the {target} Queue"
        )
        return message, 504 if self.prompt_timed_out else 409 if refusal or not current else 500

    def stop_failure(self, cancelled: bool) -> tuple[str, int]:
        if cancelled:
            return "Stop was cancelled", 503
        if self.outcome == "rejected":
            return "File could not be stopped", 409
        return "Transfer backend error", 500


@dataclass(frozen=True)
class LftpSettlementActions:
    """Controller effects that apply settlement to transfer and publication state."""

    is_current: Callable[[LftpOperation], bool]
    read_pending: Callable[[str | None], PendingQueueDispatch | None]
    read_dispatch: Callable[[LftpOperation], PendingQueueDispatch | None]
    executor_closing: Callable[[], bool]
    invalidate_queue_status: Callable[[], None]
    report: Callable[[LftpOperation, LftpCompletion, QueueStagingAuthority | None], None]
    publish_guarded: Callable[[LftpOperation, PendingQueueDispatch, _GuardedChildQueue | _GuardedStagingQueue, bool], None]
    reject_guarded: Callable[[LftpOperation, PendingQueueDispatch, _GuardedChildQueue | _GuardedStagingQueue,
                              LftpCompletion, str, int], None]
    accept_child: Callable[[str, PendingQueueDispatch], None]
    schedule_stop_poll: Callable[[StopSettlement], None]
    begin_stop_poll: Callable[[StopSettlement], None]
    expire_stop: Callable[[LftpOperation], None]
    settle_stop: Callable[[LftpOperation, bool, str, int], None]
    rollback: Callable[[LftpOperation, LftpCompletion, bool], None]


def drain_lftp_operations(
        operations: list[LftpOperation], failed_sequences: set[tuple[str, int]], actions: LftpSettlementActions,
) -> tuple[list[LftpOperation], list[tuple[LftpOperation, LftpCompletion]]]:
    remaining: list[LftpOperation] = []
    retired_queues: list[tuple[LftpOperation, LftpCompletion]] = []
    for operation in operations:
        stop = getattr(operation, "stop", None)
        if stop is not None and stop.waiting:
            if stop.callbacks is None:
                continue
            if not actions.is_current(operation):
                actions.settle_stop(operation, False, "Stop was superseded", 409)
            elif stop.expired(time.monotonic()):
                actions.expire_stop(operation)
            else:
                remaining.append(operation)
                actions.schedule_stop_poll(stop)
            continue
        if not operation.future.done():
            remaining.append(operation)
            continue

        completion = LftpCompletion.harvest(operation)
        dispatch = actions.read_dispatch(operation)
        staging = dispatch.guarded_staging if dispatch is not None else None
        receipt = completion.queue_result
        authority = receipt.staging_authority if receipt is not None else None
        retry = getattr(operation, "retry_staged_queue", None)
        file_id = getattr(operation, "file_id", None)
        if (staging is not None and retry is not None and authority is QueueStagingAuthority.WORK_LOCK_BUSY and
                actions.is_current(operation) and actions.read_pending(file_id) is dispatch and
                not actions.executor_closing()):
            deadline = staging.command.queue_deadline_monotonic
            if deadline is not None and time.monotonic() < deadline:
                # The worker returned before touching the PTY. Keep this reservation
                # while a fresh custody check runs behind already-scheduled peers.
                try:
                    operation.future = retry()
                except RuntimeError:
                    pass
                else:
                    actions.invalidate_queue_status()
                    remaining.append(operation)
                    continue

        actions.report(operation, completion, authority if staging is not None else None)
        if operation.action == "queue":
            if isinstance(file_id, str) and type(operation.operation_sequence) is int and operation.operation_sequence > 0:
                retired_queues.append((operation, completion))
            if completion.failed and file_id is not None:
                failed_sequences.difference_update({entry for entry in failed_sequences if entry[0] == file_id})
                failed_sequences.add((file_id, operation.operation_sequence))
            if dispatch is not None and _settle_guarded(operation, dispatch, completion, actions):
                continue

        predecessor_failed = _take_failed_predecessor(operation, failed_sequences)
        if stop is not None and stop.callbacks is not None:
            if not actions.is_current(operation):
                actions.settle_stop(operation, False, "Stop was superseded", 409)
            elif not completion.failed:
                actions.begin_stop_poll(stop)
                remaining.append(operation)
        if (operation.action == "queue" and completion.definitively_accepted and receipt is not None and
                receipt.child_pre_census_clear and file_id is not None and dispatch is not None and
                dispatch.child_resume_parent is not None and actions.is_current(operation)):
            actions.accept_child(file_id, dispatch)
        if completion.failed and actions.is_current(operation):
            actions.rollback(operation, completion, predecessor_failed)
    return remaining, retired_queues


def _settle_guarded(operation: LftpOperation, dispatch: PendingQueueDispatch, completion: LftpCompletion,
                    actions: LftpSettlementActions) -> bool:
    guarded = dispatch.guarded_child or dispatch.guarded_staging
    if guarded is None:
        return False
    file_id = operation.file_id
    assert file_id is not None
    staged_folder = dispatch.guarded_staging is not None
    dispatch.guarded_child = None
    dispatch.guarded_staging = None
    current = (actions.is_current(operation) and actions.read_pending(file_id) is dispatch and
               (staged_folder or dispatch.child_resume_parent is not None))
    if current and completion.definitively_accepted:
        actions.publish_guarded(operation, dispatch, guarded, staged_folder)
    else:
        target = "folder" if staged_folder else "child"
        actions.reject_guarded(operation, dispatch, guarded, completion, *completion.guarded_failure(target, current))
    return True


def _take_failed_predecessor(operation: LftpOperation, failed_sequences: set[tuple[str, int]]) -> bool:
    dispatch = getattr(operation, "pending_dispatch", None)
    file_id = getattr(operation, "file_id", None)
    if operation.action != "stop" or file_id is None or dispatch is None:
        return False
    key = file_id, dispatch.operation_sequence
    failed = key in failed_sequences
    failed_sequences.discard(key)
    return failed
