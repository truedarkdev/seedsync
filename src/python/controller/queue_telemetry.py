"""Observe queue ownership across admission, HTTP replies and model updates."""

from __future__ import annotations

from collections.abc import Callable
from contextlib import AbstractContextManager, suppress
from dataclasses import dataclass
from logging import Logger
from typing import Optional

from common.breadcrumb_trace import breadcrumb_effectively_enabled
from model import Model

from . import queue_scan_trace
from .command import Command as ControllerCommand
from .command_reply import CallbackObservation
from .queue_dispatch_registry import QueueDispatchRegistry
from .queue_trace import QUEUE_LIFECYCLE_CATEGORY, QueueTrace, bind_lifecycle_recorder


@dataclass
class QueueTelemetry:
    sink: Callable[[], object]
    logger: Logger | None
    pending: Callable[[], QueueDispatchRegistry]
    lock: Callable[[], AbstractContextManager]
    model: Callable[[], Model]
    flow: Callable[[str, object], str | None]

    def trace(self) -> QueueTrace:
        with suppress(Exception):
            return QueueTrace(self.sink(), self.logger)
        return QueueTrace(None)

    def handoff_enabled(self) -> bool:
        return breadcrumb_effectively_enabled(self.trace().sink, queue_scan_trace.AUTHORITY, "info")

    def handoff(self, file_id: object, **facts: object) -> bool:
        with suppress(Exception):
            return queue_scan_trace.record_authority(self.trace().sink, self.logger, file_id, **facts)
        return False

    def record(self, file_id: str, event: str, details, flow_id: str | None = None) -> None:
        self.trace().record(file_id, event, details, flow_id=flow_id)

    def lifecycle(
            self, file_id: object, operation_sequence: object,
    ) -> Callable[[str, dict[str, object]], None] | None:
        trace = self.trace()
        return bind_lifecycle_recorder(
            trace.sink, trace.logger, file_id, operation_sequence,
            lambda identity, sequence: self.pending().record_membership(identity, sequence),
        )

    def callback(self, observation: CallbackObservation) -> None:
        command = observation.command
        if command.action is ControllerCommand.Action.QUEUE:
            flow_id = observation.queue_flow_id
            if flow_id is None:
                flow_id = self._flow_id(command.filename)
            self.trace().callback(observation, flow_id)

    def http_wait(
            self, file_id: str, completed: bool, callback_success: object,
            flow_id: Optional[str] = None, duration_ms: object = None,
    ) -> None:
        """Record the Queue HTTP wait result without request identity."""
        if not isinstance(flow_id, str):
            flow_id = self._flow_id(file_id)
        self.trace().http_wait(file_id, completed, callback_success, flow_id, duration_ms)

    def _flow_id(self, file_id: object) -> Optional[str]:
        """Reuse the existing pending dispatch identity when it is available."""
        with suppress(Exception):
            if isinstance(file_id, str):
                dispatch = self.pending().get(file_id)
                return self.flow(file_id, getattr(dispatch, "operation_sequence", None))
        return None

    def capture(self) -> list[tuple[str, int]]:
        if not breadcrumb_effectively_enabled(self.trace().sink, QUEUE_LIFECYCLE_CATEGORY, "info"):
            return []
        with suppress(Exception):
            candidates = tuple((key, row.operation_sequence) for key, row in self.pending().items())
            with self.lock():
                model = self.model()
                return [(key, seq) for key, seq in candidates
                        if type(seq) is int and getattr(model.get_file(key), "file_id", None) == key]
        return []

    def observe(self, roots: list[tuple[str, int]]) -> None:
        if not roots:
            return
        events = []
        try:
            pending = self.pending()
            with self.lock():
                model = self.model()
                for key, sequence in roots:
                    if key in pending:
                        continue
                    file = model.get_file(key)
                    state = getattr(getattr(file, "state", None), "name", None)
                    if state == "DOWNLOADING":
                        continue
                    incomplete = state == "DEFAULT" and getattr(file, "complete_local_coverage", None) is False
                    events.append((key, sequence, incomplete))
        except Exception:
            return
        for key, sequence, incomplete in events:
            with suppress(Exception):
                record = self.lifecycle(key, sequence)
                if record is None:
                    continue
                if incomplete:
                    record("root_default", {
                        "root_state": "default", "coverage": "incomplete", "publication_outcome": "default_incomplete",
                    })
                else:
                    record("queue_retired", {
                        "phase": "retirement", "root_state": "unknown", "coverage": "unknown",
                    })
