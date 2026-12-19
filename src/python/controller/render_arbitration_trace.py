"""Describe one rendered transfer decision for lifecycle and private archive observers."""

from collections.abc import Callable, Set
from enum import Enum
from typing import NamedTuple, Optional

from model.transfer import TransferStatus
from model import ModelFile
from system import SystemFile

from .archive_trace import ArchiveTrace
from .file_state_policy import is_authoritative_local_file
from .model_render_trace import ModelRenderTrace
from .retained_transfer_progress import _TransferState


_RETAINED_SOURCES = frozenset({
    "retained_recent_live_snapshot", "retained_stopped_snapshot", "retained_stopped_snapshot_from_live_status",
    "retained_stopped_snapshot_without_live_progress", "live_status_coalesced_with_retained_floor",
})


def _archive_source(arbitration_source: str,
                                      model_file: ModelFile,
                                      local: Optional[SystemFile],
                                      transfer_state: Optional[_TransferState]) -> str:
    if arbitration_source in (
        "recent_live_snapshot",
        "live_status",
    ):
        return "live_transfer"
    if arbitration_source in _RETAINED_SOURCES:
        return "retained_snapshot"
    if arbitration_source == "staging_completion_without_live_status":
        return "staging_only"
    if arbitration_source == "suppressed_by_authoritative_local_completion":
        return "authoritative_local"
    if model_file.state == ModelFile.State.EXTRACTED:
        return "persisted_extracted"
    if model_file.state == ModelFile.State.DOWNLOADED:
        return "persisted_downloaded"
    if is_authoritative_local_file(local):
        return "authoritative_local"
    if transfer_state is not None:
        return "live_transfer"
    return "scan_only"

def _enum_name(value: Optional[Enum]) -> Optional[str]:
    return value.name if value is not None else None

def _transfer_details(
    transfer_state: Optional[_TransferState]
) -> Optional[dict[str, object]]:
    if transfer_state is None:
        return None
    return {
        "size_local": transfer_state.size_local,
        "size_remote": transfer_state.size_remote,
        "percent_local": transfer_state.percent_local,
        "speed": transfer_state.speed,
        "eta": transfer_state.eta,
    }

def rendered_row_details(model_file: Optional[ModelFile]) -> Optional[dict[str, object]]:
    if model_file is None:
        return None
    return {
        "state": _enum_name(model_file.state),
        "transferred_size": model_file.transferred_size,
        "download_progress": model_file.download_progress,
        "downloading_speed": model_file.downloading_speed,
        "eta": model_file.eta,
    }

def _local_freshness(local_file: Optional[SystemFile]) -> str:
    if local_file is None:
        return "missing"
    return "staging" if getattr(local_file, "is_staging", False) else "authoritative"

def _local_data_role(model_file: Optional[ModelFile],
                                local_file: Optional[SystemFile],
                                transfer_state: Optional[_TransferState],
                                arbitration_source: str) -> Optional[str]:
    if local_file is None or model_file is None:
        return None
    if arbitration_source in (
        "suppressed_by_authoritative_local_completion",
        "suppressed_by_staging_completion_after_live_status_lost",
        "staging_completion_without_live_status",
    ):
        return "completion"
    if is_authoritative_local_file(local_file) and \
            transfer_state is None and \
            model_file.transferred_size is not None and \
            model_file.transferred_size == local_file.size and \
            model_file.state != ModelFile.State.DOWNLOADED:
        return "progress"
    return "presence"

def _snapshot_source(arbitration_source: str) -> str:
    if arbitration_source == "recent_live_snapshot":
        return "recent_live_snapshot"
    if arbitration_source == "retained_recent_live_snapshot":
        return "retained_recent_live_snapshot"
    if arbitration_source in (
        "retained_stopped_snapshot",
        "retained_stopped_snapshot_from_live_status",
        "retained_stopped_snapshot_without_live_progress",
        "live_status_coalesced_with_retained_floor",
    ):
        return "retained_stopped_snapshot"
    return "none"

class ArbitrationDecision(NamedTuple):
    row: ModelFile
    file_id: str
    root_file_id: str
    remote_present: bool
    local: SystemFile | None
    active_present: bool
    status: TransferStatus | None
    transfer: _TransferState | None
    source: str
    queued_children: int | None = None

    def details(self, allocated_size: Callable[[], int | None]) -> dict[str, object]:
        row, file_id, root_file_id, remote_present, local, active_present, status, transfer, source, _ = self
        return {
            "model_source": "rebuilt",
            "resolved_identity": {"file_id": file_id, "root_file_id": root_file_id, "path_pair_id": row.path_pair_id,
                                  "path_pair_name": row.path_pair_name},
            "raw_lftp_status": {"state": _enum_name(status.state) if status is not None else None,
                                "job_id": status.id if status is not None else None,
                                "file_id": status.file_id if status is not None else None,
                                "transfer": _transfer_details(transfer)},
            "local_freshness": _local_freshness(local),
            "local_data_role": _local_data_role(row, local, transfer, source),
            "local_size_apparent": local.size if local is not None else None,
            "local_size_allocated": allocated_size(),
            "presence": {"remote": remote_present, "local": local is not None, "active": active_present},
            "arbitration_source": source,
            "final_model": rendered_row_details(row),
        }

    def lifecycle(self, sink: ModelRenderTrace, allocated_size: Callable[[], int | None]) -> None:
        details = self.details(allocated_size)
        details.update({
            "snapshot_source": _snapshot_source(self.source),
            "recent_snapshot_present": self.source == "recent_live_snapshot",
            "retained_snapshot_present": self.source in _RETAINED_SOURCES,
            "stopped": self.row.explicitly_stopped,
            "matched_local": {"present": self.local is not None,
                              "is_staging": bool(self.local.is_staging) if self.local is not None else None},
        })
        if self.queued_children is not None:
            details["inherited_remote_queued_child_count"] = self.queued_children
        sink.cycle_event("arbitration", details)

    def archive(self, sink: ArchiveTrace, allocated_size: Callable[[], int | None], local_path: Callable[[], str | None],
                downloaded: Set[str] | None, extracted: Set[str]) -> None:
        if not sink.matches(self.row.name, self.file_id, root=self.file_id == self.root_file_id):
            return
        details = self.details(allocated_size)
        details["source_kind"] = _archive_source(self.source, self.row, self.local, self.transfer)
        details["markers"] = {"downloaded": self.file_id in (downloaded or ()), "extracted": self.file_id in extracted,
                              "stopped": self.row.explicitly_stopped}
        details["matched_local"] = {"name": self.local.name if self.local is not None else None, "path": local_path()}
        details["presence"] = {"remote": self.remote_present, "local": self.local is not None,
                               "active": self.active_present, "live_transfer": self.transfer is not None}
        sink.emit("arbitration", details)
