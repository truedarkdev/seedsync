"""Project committed root values for summary readers without borrowing a live file."""

from typing import NamedTuple

from .download_view import DownloadView, project_download
from .file import ModelFile


class ModelSummaryRow(NamedTuple):
    path_pair_id: str | None
    path_pair_name: str | None
    state: str
    visible_state: str
    downloading: bool
    remote_size: int | None
    total: int | None
    completed: int | None
    transferred: int | None
    speed: int | None
    eta: int | None


class ModelSummaryRoot(NamedTuple):
    """Scalar values read from the live root and its committed counters."""

    path_pair_id: str | None
    path_pair_name: str | None
    state: ModelFile.State
    is_dir: bool
    final_move_active: bool
    final_move_pending: bool
    final_move_succeeded: bool
    complete_local_coverage: bool
    explicitly_stopped: bool
    local_present: bool
    remote_has_transferable_content: bool
    display_size_total: int | None
    display_transferred_size: int | None
    remote_size: int | None
    transferred_size: int | None
    download_progress: int | None
    current_child_active: bool
    local_size: int | None
    startup_queued: bool
    effective_transferred: int | None
    effective_speed: int | None
    effective_eta: int | None

    @classmethod
    def capture(cls, file: ModelFile, counters: ModelFile) -> "ModelSummaryRoot":
        queued = file.is_dir and file.state == ModelFile.State.DEFAULT and counters.state == ModelFile.State.QUEUED
        return cls(
            file.path_pair_id, file.path_pair_name, file.state, file.is_dir,
            file.final_move_active, file.final_move_pending, file.final_move_succeeded,
            file.complete_local_coverage, file.explicitly_stopped, file.local_present,
            file.remote_has_transferable_content, file.display_size_total, file.display_transferred_size,
            file.remote_size, counters.transferred_size, counters.download_progress, file.current_child_active,
            file.local_size, queued, counters.transferred_size, counters.downloading_speed, counters.eta,
        )

    def project(self) -> ModelSummaryRow:
        state = "queued" if self.startup_queued else self.state.name.lower()
        view = _download_view(self)
        # Summary totals describe remote work. Purely local rows are counted
        # in local library inventory, outside the transfer denominator.
        total = self.display_size_total if self.display_size_total is not None else self.remote_size
        return ModelSummaryRow(
            self.path_pair_id, self.path_pair_name, state, view.visible_status,
            self.state == ModelFile.State.DOWNLOADING, self.remote_size,
            total, view.transferred, self.effective_transferred, self.effective_speed, self.effective_eta,
        )


def _download_view(file: ModelFile | ModelSummaryRoot) -> DownloadView:
    summary = isinstance(file, ModelSummaryRoot)
    return project_download({
        "state": "queued" if summary and file.startup_queued else file.state.name.lower(),
        "is_dir": file.is_dir, "final_move_active": file.final_move_active,
        "final_move_pending": file.final_move_pending, "final_move_succeeded": file.final_move_succeeded,
        "complete_local_coverage": file.complete_local_coverage, "explicitly_stopped": file.explicitly_stopped,
        "local_present": file.local_present, "remote_has_transferable_content": file.remote_has_transferable_content,
        "display_size_total": file.display_size_total, "display_transferred_size": file.display_transferred_size,
        "remote_size": file.remote_size, "local_size": file.local_size,
        "transferred_size": file.effective_transferred if summary else file.transferred_size,
        "download_progress": file.download_progress, "current_child_active": file.current_child_active,
    })


def model_record_visible_state(file: ModelFile | ModelSummaryRoot) -> str:
    return _download_view(file).visible_status
