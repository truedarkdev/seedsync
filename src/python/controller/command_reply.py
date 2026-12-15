"""Deliver direct command replies and their ordered dispatch observations."""

from __future__ import annotations

from contextlib import contextmanager, suppress
from dataclasses import dataclass
from logging import Logger
import json
from typing import TYPE_CHECKING, Callable, Iterator, Protocol

from .command import Command

if TYPE_CHECKING:
    from model import ModelFile


@contextmanager
def terminal_replies(
        logger: Logger, outer: list[Callable[[], None]] | None = None,
) -> Iterator[list[Callable[[], None]]]:
    """Only the outer owner delivers, after releasing its transaction and work locks."""
    if outer is not None:
        yield outer
        return
    pending: list[Callable[[], None]] = []
    try:
        yield pending
    finally:
        for deliver in pending:
            try:
                deliver()
            except Exception:
                with suppress(Exception):
                    logger.warning("Terminal callback failed", exc_info=True)


class CommandReject(Protocol):
    def __call__(self, command: Command, message: str, status: int, file: ModelFile | None) -> None: ...


class CommandRecorder(Protocol):
    def __call__(self, command: Command, message: str, details: dict[str, object],
                 event_type: str = "state_transition", file: ModelFile | None = None) -> None: ...


@dataclass(frozen=True)
class CallbackObservation:
    command: Command
    callback: Command.ICallback
    index: int
    count: int
    outcome: str
    status: int
    queue_flow_id: str | None = None


@dataclass(frozen=True)
class CommandReply:
    error: str | None = None
    status: int = 0

    def notify(self, command: Command,
               trace: Callable[[CallbackObservation], None] | None = None, *,
               callback_failed: Callable[[], None] | None = None) -> None:
        """Deliver in order, isolating the captured waiters when requested by their owner."""
        outcome = "success" if self.error is None else "failure"
        callbacks = command.callbacks if callback_failed is None else tuple(command.callbacks)
        queue_flow_id = None
        if trace is not None:
            with suppress(Exception):
                queue_flow_id = command.queue_trace_flow_id
        for index, callback in enumerate(callbacks):
            if trace is not None:
                with suppress(Exception):
                    trace(CallbackObservation(command, callback, index, len(callbacks), outcome, self.status, queue_flow_id))
            try:
                if self.error is None:
                    callback.on_success()
                else:
                    callback.on_failure(self.error, self.status)
            except Exception:
                if callback_failed is None:
                    raise
                try:
                    callback_failed()
                except Exception:
                    pass

    def log_failure(self, logger: Logger, *, reason: str | None = None,
                    authority: dict[str, object] | None = None) -> None:
        with suppress(Exception):
            if reason is None:
                logger.warning("Command failed. %s", self.error)
            elif authority is None:
                logger.warning("Command failed. %s [retry_move_admission=%s]", self.error, reason)
            else:
                logger.warning("Command failed. %s [retry_move_admission=%s retry_move_authority=%s]",
                               self.error, reason, json.dumps(authority, sort_keys=True, separators=(",", ":")))

    def reject_dispatch(
            self, command: Command, file: ModelFile | None, logger: Logger, record: CommandRecorder,
            *, trace: Callable[[CallbackObservation], None] | None = None,
            callback_failed: Callable[[], None] | None = None,
            reason: str | None = None, authority: dict[str, object] | None = None,
    ) -> None:
        self.log_failure(logger, reason=reason, authority=authority)
        queue = command.action is Command.Action.QUEUE
        if not queue:
            callback_failed = None
            if command.action in (Command.Action.DELETE_LOCAL, Command.Action.DELETE_REMOTE):
                def callback_failed() -> None:
                    logger.warning("Delete callback failed", exc_info=True)
        self.publish_dispatch(command, file, record, trace if queue else None, retry_move_reason=reason,
                              callback_failed=callback_failed)

    def publish_dispatch(
            self, command: Command, file: ModelFile | None,
            record: CommandRecorder, trace: Callable[[CallbackObservation], None] | None = None, *,
            retry_move_reason: str | None = None,
            callback_failed: Callable[[], None] | None = None,
            record_before_reply: bool = False,
    ) -> None:
        reply_first = self.error is None and not record_before_reply
        if reply_first:
            self.notify(command, trace, callback_failed=callback_failed)
        with suppress(Exception):
            details: dict[str, object] = {"command": getattr(command.action, "name", str(command.action))}
            if self.error is None:
                details.update(lifecycle_phase="dispatch", completion="accepted")
                record(command=command, message="command_finished", file=file, details=details)
            else:
                details.update(message=self.error, error_code=self.status,
                               file_name=file.name if file is not None else command.filename,
                               lifecycle_phase="dispatch")
                if retry_move_reason:
                    details["retry_move_admission_reason"] = retry_move_reason
                record(command=command, message="command_failed", details=details, event_type="failure", file=file)
        if not reply_first:
            self.notify(command, trace, callback_failed=callback_failed)


def command_dequeued_details(
        command: Command, file: ModelFile | None, queue_size: int | None,
) -> dict[str, object]:
    details: dict[str, object] = {
        "command": getattr(command.action, "name", str(command.action)),
        "file_name": file.name if file is not None else command.filename,
        "queue_size": queue_size,
    }
    if file is not None:
        details["origin"] = getattr(command, "origin", "manual")
    return details
