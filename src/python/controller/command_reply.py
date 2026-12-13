"""Deliver direct command replies and their ordered dispatch observations."""

from __future__ import annotations

from contextlib import contextmanager, suppress
from dataclasses import dataclass
from logging import Logger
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
