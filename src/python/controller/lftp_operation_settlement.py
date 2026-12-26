"""Settle completed LFTP commands on the controller owner thread."""

from __future__ import annotations

from concurrent.futures import Future
from dataclasses import dataclass, replace
import time
from typing import TYPE_CHECKING, Callable, Literal, NamedTuple, Protocol

from .queue_admission import FolderQueueGuard, LftpQueueResult, QueueGuard, QueueStagingAuthority, RootQueueGuard
from .stop_settlement import StopObserver, StopRestore, StopSettlement

if TYPE_CHECKING:
    from .command import Command
    from .controller_persist import ControllerPersist
    from .folder_commands import _FolderWriteCommand
    from .folder_write_lifecycle import FolderWrites
    from .lftp_status_intake import LftpStatusState
    from .poll_trace import PollTrace
    from .startup_resume import StartupRecovery, StartupRecoveryOwners
    from .stop_command import RollbackStop
    from .transfer_settings import TransferSettings
    from .queue_dispatch_registry import PendingQueueDispatch, QueueDispatchRegistry


@dataclass
class LftpOperation:
    action: str
    future: Future[object]
    file_id: str | None = None
    operation_sequence: int = 0
    pending_dispatch: PendingQueueDispatch | None = None
    # Populated only when the explicit executor diagnostic category is enabled.
    executor_correlation: str | None = None
    stop: StopSettlement | None = None
    retry_folder_queue: Callable[[], Future[object]] | None = None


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
        if (self.outcome == "rejected" and self.queue_result is not None
                and self.queue_result.staging_authority is not None):
            return "pre_dispatch_rejection"
        return {"accepted": "success", "rejected": "backend_rejection", "error": "error"}[self.outcome]

    @property
    def rejection_reason(self) -> str:
        return {"accepted": "none", "rejected": "backend_rejected", "error": "backend_error"}[self.outcome]

    def queue_trace(self) -> dict[str, object]:
        fields: dict[str, object] = {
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
        return self._with_dispatch_check(fields)

    def _with_dispatch_check(self, fields: dict[str, object]) -> dict[str, object]:
        # Keep the same bounded reason in both the detailed and ordinary log.
        check = self.queue_result.staging_authority if self.queue_result is not None else None
        if isinstance(check, QueueStagingAuthority):
            fields["dispatch_check"] = check.value
        return fields

    def retirement_trace(self) -> dict[str, object]:
        return self._with_dispatch_check({
            "phase": "retirement",
            "classification": "timeout" if self.prompt_timed_out else "command_error" if self.failed else "none",
            "command_outcome": "prompt_timeout" if self.prompt_timed_out else "error" if self.failed else "success",
            "future_state": "finalized",
        })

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


class SettledQueueOperation(NamedTuple):
    operation: LftpOperation
    completion: LftpCompletion
    dispatch: PendingQueueDispatch | None


@dataclass(frozen=True)
class LftpSettlementActions:
    """Controller effects that apply settlement to transfer and publication state."""

    executor_closing: Callable[[], bool]
    invalidate_queue_status: Callable[[], None]
    report: Callable[[LftpOperation, LftpCompletion, QueueStagingAuthority | None], None]
    publish_guarded: Callable[[LftpOperation, PendingQueueDispatch, QueueGuard], None]
    notify_queue_failure: Callable[[Command, str, int], None]
    accept_child: Callable[[str, PendingQueueDispatch], None]
    schedule_stop_poll: Callable[[StopSettlement], None]
    begin_stop_poll: Callable[[StopSettlement], None]
    stops: StopObserver
    rollback: Callable[[LftpOperation, LftpCompletion, bool, PendingQueueDispatch | None], None]


def drain_lftp_operations(
        operations: list[LftpOperation], registry: QueueDispatchRegistry, actions: LftpSettlementActions,
) -> tuple[list[LftpOperation], list[SettledQueueOperation]]:
    remaining: list[LftpOperation] = []
    retired_queues: list[SettledQueueOperation] = []
    for operation in operations:
        stop = getattr(operation, "stop", None)
        if stop is not None and stop.waiting:
            if actions.stops.waiting(operation):
                remaining.append(operation)
                actions.schedule_stop_poll(stop)
            continue
        if not operation.future.done():
            remaining.append(operation)
            continue

        completion = LftpCompletion.harvest(operation)
        dispatch = registry.bound_dispatch(operation)
        guard = dispatch.queue_guard if dispatch is not None else None
        folder = isinstance(guard, FolderQueueGuard)
        receipt = completion.queue_result
        authority = receipt.staging_authority if receipt is not None else None
        actions.report(operation, completion, authority)
        retry = getattr(operation, "retry_folder_queue", None)
        file_id = getattr(operation, "file_id", None)
        if (folder and dispatch is not None and retry is not None and authority is QueueStagingAuthority.WORK_LOCK_BUSY and
                completion.outcome == "rejected" and not completion.prompt_timed_out and registry.owns_operation(operation, dispatch) and
                not actions.executor_closing()):
            deadline = guard.command.queue_deadline_monotonic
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

        if operation.action == "queue":
            if isinstance(file_id, str) and type(operation.operation_sequence) is int and operation.operation_sequence > 0:
                retired_queues.append(SettledQueueOperation(operation, completion, dispatch))
            if completion.failed and file_id is not None:
                registry.record_failure(file_id, operation.operation_sequence)
            if dispatch is not None and (guard := dispatch.take_guard()) is not None:
                assert file_id is not None
                current = (registry.owns_operation(operation, dispatch) and
                           (isinstance(guard, RootQueueGuard) or dispatch.child_source is not None))
                if current and completion.definitively_accepted:
                    actions.publish_guarded(operation, dispatch, guard)
                else:
                    if completion.failed and current and dispatch.folder_queue_authority is not None:
                        # Restore only this dispatch's prewritten restart receipt.
                        actions.rollback(operation, completion, False, dispatch)
                    elif completion.failed:
                        registry.retire(file_id, dispatch)
                    actions.notify_queue_failure(guard.command, *completion.guarded_failure(guard.target, current))
                continue

        interrupted_queue = stop.admission.dispatch if stop is not None else None
        predecessor_sequence = stop.admission.predecessor_sequence if stop is not None else None
        if predecessor_sequence is None and interrupted_queue is not None:
            predecessor_sequence = interrupted_queue.operation_sequence
        predecessor_failed = file_id is not None and predecessor_sequence is not None and \
            registry.take_failure(file_id, predecessor_sequence)
        if stop is not None and stop.callbacks is not None:
            if not registry.operation_is_current(operation):
                actions.stops.settle(operation, False, "Stop was superseded", 409)
            elif not completion.failed:
                actions.begin_stop_poll(stop)
                remaining.append(operation)
        if (operation.action == "queue" and completion.definitively_accepted and receipt is not None and
                receipt.child_pre_census_clear and file_id is not None and dispatch is not None and
                dispatch.child_source is not None and registry.operation_is_current(operation)):
            actions.accept_child(file_id, dispatch)
        if completion.failed and registry.operation_is_current(operation):
            actions.rollback(operation, completion, predecessor_failed, dispatch)
    return remaining, retired_queues

class RollbackQueue(Protocol):
    def __call__(self, file_id: str, attempt: PendingQueueDispatch, *, revoke_resume: bool,
                 restore_start: bool = True) -> None: ...


@dataclass(frozen=True)
class LftpCommandRollback:
    persist: ControllerPersist
    persist_path: str | None
    writes: FolderWrites[_FolderWriteCommand, Command]
    recovery_owners: StartupRecoveryOwners
    recovery: StartupRecovery
    settings: TransferSettings
    status: LftpStatusState
    poll_trace: PollTrace
    enqueue: Callable[[Command], None]

    def apply(
            self, operation: LftpOperation, completion: LftpCompletion, predecessor_failed: bool,
            dispatch: PendingQueueDispatch | None, *, queue_rollback: RollbackQueue,
            park_stop_restore: Callable[[StopRestore], bool], stop_rollback: RollbackStop,
            settle_stop: Callable[[LftpOperation, bool, str, int], None], retire_startup: Callable[[str], None],
    ) -> None:
        file_id, stop = getattr(operation, "file_id", None), getattr(operation, "stop", None)
        restore_pending = False
        if operation.action == "queue" and file_id is not None:
            if dispatch is not None:
                stale_folder = dispatch.folder_queue_authority is not None and \
                    completion.queue_result is not None and completion.queue_result.staging_authority is not None
                if stale_folder and dispatch.joined_folder_write is not None:
                    self.writes.discard_joined(self.persist_path, *dispatch.joined_folder_write)
                queue_rollback(
                    file_id, dispatch, revoke_resume=completion.outcome == "rejected" and not stale_folder,
                )
            if file_id in self.recovery_owners:
                receipt = completion.queue_result
                if dispatch is not None and receipt is not None and receipt.staging_authority in (
                        QueueStagingAuthority.WORK_LOCK_BUSY, QueueStagingAuthority.SCAN_PENDING,
                ):
                    self.recovery_owners.release(file_id)
                    if (dispatch.startup_folder_recovery and completion.outcome == "rejected"
                            and not completion.prompt_timed_out and file_id in self.persist.folder_resume_intents):
                        self.recovery.retry_unsent(dispatch.path_pair_id, dispatch.name, self.enqueue)
                    else:
                        self.recovery.retry(dispatch.path_pair_id, dispatch.name)
                else:
                    retire_startup(file_id)
        elif operation.action == "stop" and file_id is not None and stop is not None:
            admission = stop.admission.completed_rollback(
                getattr(self.persist, "folder_resume_intents", {}), backend_outcome=completion.outcome,
                predecessor_failed=predecessor_failed,
            )
            restore = StopRestore.prepare(
                file_id, operation.operation_sequence, stop, admission, completion.stop_failure(operation.future.cancelled()),
            )
            if restore is not None:
                restore_pending = park_stop_restore(restore)
                admission = replace(admission, folder_resume=None)
            stop_rollback(
                file_id, admission, backend_outcome=completion.outcome,
                rejection_reason=completion.rejection_reason,
                sequence=operation.operation_sequence,
            )
        elif operation.action == "reconfigure":
            self.settings.request()
        if stop is not None and stop.callbacks is not None and not restore_pending:
            settle_stop(operation, False, *completion.stop_failure(operation.future.cancelled()))
        self.status.refresh_at()
        self.poll_trace.correlation = None
