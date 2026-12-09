"""Ordered common wire fields for a rendered model file."""

from .file import ModelFile


MODEL_FILE_STATE_NAMES = {state: state.name.lower() for state in ModelFile.State}


def model_file_record(
        file: ModelFile, file_id: str | None = None, *, counters: ModelFile | None = None,
) -> dict[str, object]:
    """Capture scalar fields; the caller owns the child representation."""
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
        "explicitly_stopped": file.explicitly_stopped,
        "complete_local_coverage": file.complete_local_coverage,
        "local_created_timestamp": str(file.local_created_timestamp.timestamp()) if file.local_created_timestamp else None,
        "local_modified_timestamp": str(file.local_modified_timestamp.timestamp()) if file.local_modified_timestamp else None,
        "remote_created_timestamp": str(file.remote_created_timestamp.timestamp()) if file.remote_created_timestamp else None,
        "remote_modified_timestamp": str(file.remote_modified_timestamp.timestamp()) if file.remote_modified_timestamp else None,
        "downloaded_timestamp": str(file.downloaded_timestamp.timestamp()) if file.downloaded_timestamp else None,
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
    }
