"""Ordered common wire fields for a rendered model file."""

from datetime import datetime
from typing import cast

from .download_view import RowFacts, project_download, row_actions

from .file import ModelFile


MODEL_FILE_STATE_NAMES = {state: state.name.lower() for state in ModelFile.State}


def capture_model_file_record(
        file: ModelFile, file_id: str | None = None, *, counters: ModelFile | None = None,
) -> dict[str, object]:
    """Copy the wire fields while the caller owns the model snapshot."""
    counters = file if counters is None else counters
    return {
        "name": file.name,
        "is_dir": file.is_dir,
        "state": MODEL_FILE_STATE_NAMES[file.state],
        "remote_size": file.remote_size,
        "local_size": file.local_size,
        "remote_present": file.remote_present,
        "local_present": file.local_present,
        "remote_has_transferable_content": file.remote_has_transferable_content,
        "transferred_size": counters.transferred_size,
        "display_size_total": file.display_size_total,
        "display_transferred_size": file.display_transferred_size,
        "download_progress": counters.download_progress,
        "downloading_speed": counters.downloading_speed,
        "eta": counters.eta,
        "is_extractable": file.is_extractable,
        "is_stoppable": file.is_stoppable,
        "current_child_active": file.current_child_active,
        "_fresh_queue": file.fresh_queue,
        "explicitly_stopped": file.explicitly_stopped,
        "complete_local_coverage": file.complete_local_coverage,
        "local_created_timestamp": file.local_created_timestamp,
        "local_modified_timestamp": file.local_modified_timestamp,
        "remote_created_timestamp": file.remote_created_timestamp,
        "remote_modified_timestamp": file.remote_modified_timestamp,
        "downloaded_timestamp": file.downloaded_timestamp,
        "full_path": file.full_path,
        "file_id": file.file_id if file_id is None else file_id,
        "path_pair_id": file.path_pair_id,
        "path_pair_name": file.path_pair_name,
        "validation_progress": file.validation_progress,
        "validation_error": file.validation_error,
        "corrupt_chunks": file.corrupt_chunks,
        "final_move_succeeded": file.final_move_succeeded,
        "final_move_pending": file.final_move_pending,
        "final_move_active": file.final_move_active,
        # Keep the common wire field order on both paged and nested records.
        "view": None,
    }



def render_model_file_record(record: dict[str, object], *, startup_queued: bool = False) -> dict[str, object]:
    """Format the owned scalar snapshot without retaining live model references."""
    for key in ("local_created_timestamp", "local_modified_timestamp", "remote_created_timestamp",
                "remote_modified_timestamp", "downloaded_timestamp"):
        value = record[key]
        record[key] = str(value.timestamp()) if isinstance(value, datetime) else None
    # Project after detaching, outside the publication lock. Existing
    # scalar fields stay available to clients predating the view contract.
    # Legacy events retain the structural state field. The view still
    # reflects a separately committed startup Queue, as scoped pages do.
    fresh_queue = record.pop("_fresh_queue", False) is True
    facts = cast(RowFacts, dict(record, state="queued") if startup_queued else record)
    view = project_download(facts, fresh_queue=fresh_queue and not startup_queued)
    record["view"] = {**view._asdict(), "actions": row_actions(facts, view.status)}
    return record


def model_file_record(
        file: ModelFile, file_id: str | None = None, *, counters: ModelFile | None = None,
) -> dict[str, object]:
    return render_model_file_record(capture_model_file_record(file, file_id, counters=counters))
