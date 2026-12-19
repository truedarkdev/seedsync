"""Apply persisted lifecycle and current extract/validation state to rendered rows."""

from collections.abc import Callable
import os
from typing import Optional

from model.transfer import TransferStatus
from model import ModelFile
from system import SystemFile

from .extract import ExtractStatus
from .file_state_policy import ExtractWarning, extraction_state, is_authoritative_local_file, persisted_download_state, terminal_state
from .model_render_trace import ModelRenderTrace, state_category
from .validate import ValidateStatus


SourceLookup = Callable[[str], SystemFile | None]


class FileLifecycleRows:
    def __init__(self) -> None:
        self.downloaded: set[str] | None = None
        self.downloaded_timestamps: dict[str, float] = {}
        self.extract_statuses: dict[str, ExtractStatus] = {}
        self.extracted: set[str] = set()
        self.stopped: set[str] = set()
        self.validation_statuses: dict[str, ValidateStatus] = {}
        self.move_failed: set[str] = set()
        self.finalized: set[str] = set()
        self.unknown_pairs: set[str | None] = set()

    @staticmethod
    def _candidate_stopped_file_ids(file_id: Optional[str],
                                     remote: Optional[SystemFile] = None,
                                     local: Optional[SystemFile] = None,
                                     status: Optional[TransferStatus] = None) -> set[str]:
        candidate_ids: set[str] = set()
        if file_id is not None:
            candidate_ids.add(file_id)

        path_pair_id = remote.path_pair_id if remote and remote.path_pair_id is not None else \
            local.path_pair_id if local and local.path_pair_id is not None else \
            status.path_pair_id if status and status.path_pair_id is not None else None
        if path_pair_id is None:
            return candidate_ids

        full_path = status.name if status is not None else \
            remote.name if remote is not None else \
            local.name if local is not None else None
        if full_path is None:
            return candidate_ids

        candidate_ids.add(ModelFile.build_file_id(full_path, path_pair_id))
        return candidate_ids

    def is_stopped(self,
                          file_id: str,
                          remote: Optional[SystemFile] = None,
                          local: Optional[SystemFile] = None,
                          status: Optional[TransferStatus] = None, *, remote_for: SourceLookup, local_for: SourceLookup,
                          status_for: Callable[[str], TransferStatus | None]) -> bool:
        if any(candidate_id in self.stopped for candidate_id in
               self._candidate_stopped_file_ids(file_id, remote, local, status)):
            return True
        if remote is None:
            remote = remote_for(file_id)
        if local is None:
            local = local_for(file_id)
        if remote is None and local is None and status is None:
            status = status_for(file_id)
        if status is not None and status.name in self.stopped:
            return True
        return (remote is not None and remote.name in self.stopped) or \
               (local is not None and local.name in self.stopped)

    def apply(self, model_file: ModelFile, local: SystemFile | None, trace: ModelRenderTrace,
              remote_for: SourceLookup) -> None:
        file_id = model_file.file_id
        downloaded_marker_present = self.downloaded is not None and file_id in self.downloaded
        final_move_marker_present = file_id in self.finalized
        model_file.final_move_succeeded = final_move_marker_present
        unknown_local = model_file.path_pair_id in self.unknown_pairs
        local_size_present = model_file.local_size is not None
        lifecycle_subject = downloaded_marker_present or final_move_marker_present
        terminal_trace = os.environ.get("SEEDSYNC_PRIVATE_TERMINAL_JOIN") == "1"
        terminal_pre_state = getattr(model_file.state, "name", None) if terminal_trace else None
        if lifecycle_subject:
            trace.persist_row("persist_authority_before", model_file, {
                "local_present": local is not None,
                "remote_present": remote_for(file_id) is not None,
                "local_size_present": local_size_present,
                "downloaded_marker_present": downloaded_marker_present,
                "final_move_marker_present": final_move_marker_present,
                "unknown_local": unknown_local,
                "pre_state": state_category(model_file),
                "fence": "none",
            })
        model_file.state = persisted_download_state(
            model_file.state, local_present=local_size_present, local_unknown=unknown_local,
            downloaded_marker=downloaded_marker_present,
        )
        if terminal_trace:
            try:
                from . import private_observation
                selected = private_observation.terminal_target()
                if selected is not None and file_id == selected[0]:
                    private_observation.emit_terminal(selected[0], "builder_persist", {
                        "local_present": local is not None,
                        "local_size": model_file.local_size,
                        "remote_present": remote_for(file_id) is not None,
                        "unknown_local": unknown_local,
                        "downloaded_marker": downloaded_marker_present,
                        "downloaded_marker_matches": downloaded_marker_present,
                        "final_move_marker": final_move_marker_present,
                        "pre_state": terminal_pre_state,
                        "post_state": getattr(model_file.state, "name", None),
                    })
            except Exception:
                try:
                    if selected is not None:
                        private_observation.incomplete(selected[0], "terminal_builder_persist")
                except Exception:
                    pass
        if lifecycle_subject:
            trace.persist_row("persist_authority_after", model_file, {
                "state_category": state_category(model_file),
                "fence": "none",
            })
        extract_status = self.extract_statuses.get(file_id)
        state, warning = extraction_state(
            model_file.state, is_dir=model_file.is_dir, local_present=local_size_present,
            active_is_dir=extract_status.is_dir if extract_status is not None else None,
            verified_marker=file_id in self.extracted and is_authoritative_local_file(local),
        )
        if warning == ExtractWarning.LOCAL_MISSING:
            trace.logger.warning("File {} has extract status but doesn't exist locally!".format(model_file.name))
        elif warning == ExtractWarning.INCOMPATIBLE_STATE:
            trace.logger.warning("File {} has extract status but is in state {}".format(model_file.name, str(state)))

        validation = self.validation_statuses.get(file_id)
        model_file.state, apply_validation = terminal_state(
            state, validation.state if validation is not None else None,
            both_sizes_present=local_size_present and model_file.remote_size is not None,
            move_failed=file_id in self.move_failed,
        )
        if apply_validation and validation is not None:
            model_file.validation_progress = validation.progress
            model_file.validation_error = validation.error
            model_file.corrupt_chunks = validation.corrupt_chunks

    def has_root_marker(self, file_id: str) -> bool:
        return (
            file_id in (self.downloaded or ()) or file_id in self.finalized
            or file_id in self.extracted or file_id in self.move_failed
        )
