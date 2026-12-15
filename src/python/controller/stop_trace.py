'''Optional Stop and resume observations. Only the command owns marker changes.'''

from __future__ import annotations

import os
from threading import Thread
from typing import Callable, TYPE_CHECKING

from common import Constants
from common.breadcrumb_trace import breadcrumb_effectively_enabled, opaque_trace_correlation, safe_lftp_poll_correlation


if TYPE_CHECKING:
    from model import ModelFile
    from .model_builder import ModelBuilder


def transition(
        context, file_id: str | None, *, source: str, marker_before: bool, marker_after: bool,
        backend_outcome: str, marker_observed: bool | None = None, operation_sequence: int | None = None,
        descendant_stop_markers_cleared: int | None = None, rejection_reason: str = "none",
        message: str = "transfer_stop_transition", stop_poll_correlation: str | None = None,
) -> None:
    try:
        trace = getattr(context, "breadcrumb_trace", None)
        level = "warning" if source == "rollback" else "info"
        if not breadcrumb_effectively_enabled(trace, "transfer.stop", level):
            return
        if source not in ("stop", "queue", "rollback") or backend_outcome not in (
                "pending", "success", "error", "rejected") or rejection_reason not in (
                "none", "backend_error", "backend_rejected", "executor_unavailable",
                "stale_operation", "marker_not_observed"):
            return
        sequence = operation_sequence if type(operation_sequence) is int and operation_sequence > 0 else None
        operation = None
        if isinstance(file_id, str):
            operation = opaque_trace_correlation(f"{file_id}:{sequence}" if sequence else file_id)
        details = {
            "schema": "transfer_stop.v1", "transition_source": source, "backend_outcome": backend_outcome,
            "marker_before": bool(marker_before), "marker_after": bool(marker_after),
            "marker_observed": marker_observed if isinstance(marker_observed, bool) else None,
            "operation_correlation": operation, "operation_sequence": sequence, "rejection_reason": rejection_reason,
        }
        count = descendant_stop_markers_cleared
        if type(count) is int and 0 <= count <= 2_147_483_647:
            details["descendant_stop_markers_cleared"] = count
        trace.record(
            "controller", message, details, stage="transfer_stop", event_type="state_transition",
            corr_id=f"transfer-stop:{operation or 'aggregate'}", flow_id=safe_lftp_poll_correlation(stop_poll_correlation),
            trace_scope="flow" if operation else "aggregate", category="transfer.stop", level=level,
            file_id=None, path_pair_id=None, path_pair_name=None,
        )
    except Exception:
        pass


def stream(context, metadata: Callable, stage: str, file, details: dict | None) -> None:
    try:
        trace = getattr(context, "breadcrumb_trace", None)
        if not breadcrumb_effectively_enabled(trace, "model_stream", "info"):
            return
        current = metadata(file)
        if not isinstance(current, dict):
            return
        supplied = details if isinstance(details, dict) else {}

        def identity(key):
            value = supplied.get(key) if isinstance(supplied.get(key), str) else current.get(key)
            return value if isinstance(value, str) else None

        corr_id, file_id = identity("corr_id"), identity("file_id")
        trace.record(
            "model_stream", f"stop_resume_trace_{stage}",
            {"cycle": current.get("cycle"), "corr_id": corr_id, "file_id": file_id, **supplied},
            stage=f"model_stream_{stage}", event_type="diagnostic", corr_id=corr_id, file_id=file_id,
            trace_scope="flow", category="model_stream", level="info",
        )
    except Exception:
        pass


def _facts(path: str | None, allocated: bool = False) -> dict:
    try:
        result = os.stat(path) if path is not None else None
    except (OSError, TypeError, ValueError):
        result = None
    size = None
    if allocated and (blocks := getattr(result, "st_blocks", None)) is not None:
        try:
            size = int(blocks) * 512
        except (TypeError, ValueError, OverflowError):
            pass
    return dict(exists=result is not None, size=getattr(result, "st_size", None),
                mtime=getattr(result, "st_mtime", None), allocated_size=size)


class BoundarySampler:
    '''The controller launches at most one optional read, with no pending backlog.'''

    def __init__(self):
        self.worker: Thread | None = None
        self.closed = False

    def close(self) -> None:
        # Never hold up shutdown on a diagnostic read from an unresponsive mount.
        self.closed = True

    def observe(self, context, cycle: int, reason: str, file_id: str, name: str, pair: str | None,
                directory: bool, state: object, local: str | None, marked: bool) -> None:
        try:
            trace = getattr(context, "breadcrumb_trace", None)
            if self.closed or not breadcrumb_effectively_enabled(trace, "controller"):
                return
            enabled = getattr(trace, "is_enabled", None)
            if callable(enabled) and enabled() is False:
                return
            fields = dict(reason=reason, file_id=file_id, path_pair_id=pair, current_state=state,
                          is_dir=directory, stopped_marked=marked)

            def emit(sample: str, temp=None, sidecar=None):
                if not self.closed and breadcrumb_effectively_enabled(trace, "controller"):
                    trace.record(
                        "controller", "stop_resume_boundary", dict(fields, disk_sample=sample, temp=temp, sidecar=sidecar),
                        stage=f"controller_boundary_{reason}", event_type="diagnostic",
                        corr_id=f"stop-resume:{file_id}:{cycle}", file_id=file_id, trace_scope="flow",
                        category="controller", level="info",
                    )

            if directory or local is None:
                emit("not_applicable", _facts(None), _facts(None))
            elif self.worker is not None and self.worker.is_alive():
                emit("busy")
            else:
                path = os.path.join(local, name + Constants.LFTP_TEMP_FILE_SUFFIX)

                def sample():
                    try:
                        temp = _facts(path, True)
                        if not self.closed and breadcrumb_effectively_enabled(trace, "controller"):
                            emit("async", temp, _facts(path + ".lftp-pget-status"))
                    except Exception:
                        pass

                self.worker = Thread(target=sample, name="stop-trace", daemon=True)
                self.worker.start()
        except Exception:
            pass



class StopStreamTrace:
    """Read stream metadata from the builder owning the current cycle."""

    def __init__(self, context: Callable[[], object], builder: Callable[[], ModelBuilder]) -> None:
        self._context, self._builder = context, builder

    def metadata(self, file: ModelFile | None) -> dict[str, object] | None:
        return self._builder().stop_resume_trace_metadata_for_file(file)

    def enabled(self) -> bool:
        try:
            return bool(self._builder().is_stop_resume_trace_enabled())
        except Exception:
            return False

    def record(self, stage: str, file: ModelFile | None, details: dict[str, object] | None = None) -> None:
        stream(self._context(), self.metadata, stage, file, details)
