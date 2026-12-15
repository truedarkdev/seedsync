# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Bind native operation dispatch and telemetry to the same queue identity."""

from __future__ import annotations

from contextlib import suppress
from dataclasses import dataclass, replace
from logging import Logger
from typing import Callable

from common import (
    Context,
)
from lftp import Lftp

from . import executor_trace, stop_trace
from .child_resume import (
    CensusRoots,
)
from .controller_persist import ControllerPersist
from .lftp_operation_owner import (
    LftpCommand,
    LftpOperationOwner,
)
from .lftp_operation_settlement import (
    LftpCompletion,
)
from .lftp_operation_settlement import (
    LftpOperation as _LftpOperation,
)
from .poll_trace import PollTrace
from .queue_admission import (
    ChildQueueGuard,
    StagingQueueGuard,
)
from .queue_admission import (
    QueueStagingAuthority as _QueueStagingAuthority,
)
from .queue_dispatch import (
    bind_queue_worker,
)
from .queue_dispatch_registry import (
    PendingQueueDispatch,
)
from .queue_trace import (
    QueueTrace,
)


@dataclass(frozen=True)
class DispatchTrace:
    """Bind Queue lineage to the backend operation, never to the active UI selection."""

    queue: QueueTrace
    emitter: object

    def flow(self, file_id: str | None, sequence: int) -> str | None:
        if isinstance(file_id, str):
            with suppress(Exception):
                return executor_trace.queue_flow(self.queue.sink, file_id, sequence)
        return None

    def report(
        self,
        context: Context,
        logger: Logger,
        persist: ControllerPersist,
        operation: _LftpOperation,
        completion: LftpCompletion,
        authority: _QueueStagingAuthority | None,
    ) -> None:
        action, file_id = operation.action, getattr(operation, "file_id", None)
        if completion.error is not None:
            logger.warning("Asynchronous lftp %s failed: %s", action, completion.error)
        if authority is not None:
            logger.info("Folder Queue declined before download: %s", authority.value)
        flow_id = (
            self.flow(file_id, operation.operation_sequence)
            if action == "queue" and isinstance(file_id, str)
            else None
        )
        executor_trace.observe(
            self.queue.sink,
            getattr(operation, "executor_correlation", None),
            action,
            "harvest",
            completion.outcome,
            error=completion.error,
            flow_id=flow_id,
        )
        if file_id is None or action not in ("queue", "stop"):
            return
        marked = file_id in persist.stopped_file_names
        if action == "stop" or marked:
            stop_trace.transition(
                context,
                file_id,
                source=action,
                marker_before=marked,
                marker_after=marked,
                marker_observed=marked,
                backend_outcome=completion.outcome if completion.failed else "success",
                operation_sequence=getattr(operation, "operation_sequence", None),
                rejection_reason=completion.rejection_reason,
                message="transfer_stop_backend_outcome"
                if action == "stop"
                else "transfer_stop_queue_backend_outcome",
            )
        if action == "queue":
            self.queue.exclusion(file_id, "queue_future_outcome", completion.queue_trace, flow_id=flow_id)


@dataclass(frozen=True)
class LftpDispatch:
    """Submit one bound operation and fence status from before an accepted Queue."""

    backend: Lftp
    owner: LftpOperationOwner
    poll: PollTrace
    trace: DispatchTrace

    def invalidate(self) -> None:
        self.owner.discard_status(refresh=True)
        self.poll.correlation = None

    def submit(
        self,
        command: LftpCommand,
        *,
        asynchronous: bool,
        census: Callable[[], CensusRoots],
        current: Callable[[str, PendingQueueDispatch, ChildQueueGuard], bool],
        diagnostic_recorder: Callable[[str, dict[str, object]], None] | None = None,
        stop_poll_correlation: str | None = None,
        status_binding: tuple[int, str | None] | None = None,
    ) -> bool:
        action, file_id = command.action, command.file_id
        sequence = command.sequence
        flow = self.trace.flow(file_id, sequence) if action == "queue" else None

        def record_start() -> None:
            if isinstance(file_id, str):
                self.trace.queue.exclusion(
                    file_id,
                    "queue_worker_start",
                    lambda: {
                        "schema": "fractional_mtime_redownload.queue_worker.v1",
                        "phase": "executor_start",
                        "dispatch_mode": "async_future",
                        "operation_sequence_present": type(sequence) is int and sequence > 0,
                    },
                    flow_id=flow,
                )

        events = executor_trace.queue_events(self.trace.emitter, flow, diagnostic_recorder)
        if not asynchronous or self.owner.closing:
            if events is not None:
                events.submitted(None, None, unavailable=True)
            return False
        if events is not None:
            events.lifecycle("queue_admitted")
        if action == "queue":
            dispatch = command.dispatch
            worker = bind_queue_worker(
                self.backend,
                command.run,
                dispatch,
                census,
                events,
                record_start,
                lambda attempt, claim: file_id is not None and current(file_id, attempt, claim),
            )
            guard = dispatch.queue_guard if dispatch is not None else None
            command = replace(command, run=worker, can_retry=isinstance(guard, StagingQueueGuard))
        trace = executor_trace.bind(
            self.trace.queue.sink,
            action,
            stop_poll_correlation if action == "stop" else flow,
            events,
        )
        accepted = self.owner.submit(command, trace, status_binding=status_binding)
        if accepted and action == "queue":
            self.invalidate()
        return accepted
