# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Controller and command events with bounded opt-in diagnostic state."""

from __future__ import annotations

import json
from contextlib import suppress
from dataclasses import dataclass
from typing import Callable, Optional, Sequence

from common.breadcrumb_trace import (
    breadcrumb_effectively_enabled as _breadcrumb_effectively_enabled,
)
from model import ModelFile

from . import command_trace, executor_trace
from .command import Command as ControllerCommand


@dataclass
class ControllerEvents:
    """Optional controller evidence. The source of a decision never depends on the sink."""

    sink: Callable[[], object]
    selected: str | None = None
    last_signature: str | None = None

    def flow(self, file_id: str | None, sequence: object) -> str | None:
        if isinstance(file_id, str):
            with suppress(Exception):
                return executor_trace.queue_flow(self.sink(), file_id, sequence)
        return None

    def record(
        self,
        stage: str,
        message: str,
        details: Optional[dict[str, object] | Callable[[], dict[str, object]]] = None,
        event_type: str = "diagnostic",
        file_id: Optional[str] = None,
        path_pair_id: Optional[str] = None,
        path_pair_name: Optional[str] = None,
        corr_id: Optional[str] = None,
        flow_id: Optional[str] = None,
        trace_scope: str = "flow",
        category: Optional[str] = None,
        level: Optional[str] = None,
    ) -> None:
        try:
            breadcrumb_trace = self.sink()
            if not _breadcrumb_effectively_enabled(
                breadcrumb_trace,
                category if category is not None else "controller",
                level if level is not None else "info",
            ):
                return
            if callable(details):
                details = details()
            metadata: dict[str, object] = {
                "stage": stage,
                "event_type": event_type,
                "corr_id": corr_id if corr_id is not None else (file_id if file_id is not None else stage),
                "flow_id": flow_id,
                "file_id": file_id,
                "path_pair_id": path_pair_id,
                "path_pair_name": path_pair_name,
                "trace_scope": trace_scope,
            }
            if category is not None:
                metadata["category"] = category
            if level is not None:
                metadata["level"] = level
            breadcrumb_trace.record(
                "controller",
                message,
                {} if details is None else details,
                **metadata,
            )
        except Exception:
            # Optional evidence must not interrupt lifecycle and progress work.
            pass

    def command(
        self,
        command: ControllerCommand,
        message: str,
        details: dict[str, object],
        event_type: str = "state_transition",
        file: Optional[ModelFile] = None,
    ) -> None:
        timing = command_trace.timing_for(command)
        flow_id = getattr(command, "flow_id", None)
        details = command_trace.event_details(
            details,
            timing,
            message,
            flow_id,
            command.action.name,
            getattr(command, "queue_trace_flow_id", None),
        )
        with command_trace.recording(timing, message):
            self.record(
                stage="command",
                message=message,
                details=details,
                event_type=event_type,
                file_id=file.file_id if file is not None else None,
                path_pair_id=file.path_pair_id if file is not None else None,
                path_pair_name=file.path_pair_name if file is not None else None,
                corr_id=(file.path_pair_id or file.file_id or command.filename)
                if file is not None
                else command.filename,
                flow_id=flow_id,
            )

    @staticmethod
    def correlation(files: Optional[Sequence[object]], fallback: str) -> str:
        if files is not None:
            for file in files:
                path_pair_id = getattr(file, "path_pair_id", None)
                if path_pair_id is not None:
                    return path_pair_id
                file_id = getattr(file, "file_id", None)
                if file_id is not None:
                    return file_id
        return fallback

    def temporary(self, stage: str, file_id: Optional[str] = None, **payload: object) -> None:
        self.record(
            stage=stage,
            message=stage,
            details=payload,
            event_type="diagnostic",
            file_id=file_id,
            corr_id=file_id if file_id is not None else stage,
        )
        if self.selected is None:
            return
        if file_id is not None and file_id != self.selected:
            return
        payload["stage"] = stage
        if file_id is not None:
            payload["file_id"] = file_id
        signature = json.dumps(payload, sort_keys=True, default=str)
        if signature == self.last_signature:
            return
        self.last_signature = signature
        print("TEMP_DIAG {}".format(signature), flush=True)
