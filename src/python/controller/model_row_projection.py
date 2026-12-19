"""Project selected scan and transfer facts onto one model row."""

from datetime import datetime
import json
import math
from typing import NamedTuple, Optional, Set

from model.transfer import TransferKind, TransferStatus
from model import ModelFile
from system import SystemFile

from .extract import Extract
from .file_state_policy import is_authoritative_local_file
from .retained_transfer_progress import _TransferState, normalize_download_progress


class _RenderedTransfer(NamedTuple):
    owns_counter: bool
    leaf_bytes: int | None


def apply_path_pair_metadata(
    model_file: ModelFile, path_pair_id: Optional[str], path_pair_name: Optional[str]
) -> None:
    model_file.path_pair_id = path_pair_id
    model_file.path_pair_name = path_pair_name

def is_stoppable_model_file(model_file: ModelFile,
                              local_file: Optional[SystemFile],
                              current_transfer_state: Optional[_TransferState],
                              status: Optional[TransferStatus] = None) -> bool:
    if model_file.state == ModelFile.State.QUEUED:
        return True
    if model_file.state != ModelFile.State.DOWNLOADING:
        return False
    if current_transfer_state is None:
        return False
    if model_file.is_dir:
        return True
    # Parallel pget continuation needs its segment sidecar to stop safely.
    # A single-stream GET continuation has no map by design, but a parsed
    # authoritative running GET status identifies that narrower safe case.
    return (local_file is not None and getattr(local_file, "status_sidecar_ready", False)) or \
        (status is not None and status.state == TransferStatus.State.RUNNING and
         status.type in (TransferKind.STREAM, TransferKind.MEASURED_FILE))

def _fill_scan_transferred_size(model_file: ModelFile, remote: SystemFile, local: SystemFile) -> None:
    if model_file.transferred_size is not None:
        return
    if model_file.is_dir:
        model_file.transferred_size = 0
    elif is_authoritative_local_file(local):
        model_file.transferred_size = min(local.size, remote.size)
    elif model_file.state == ModelFile.State.QUEUED and local.status_sidecar_ready:
        # Parsed staged coverage is display credit for an already queued leaf.
        model_file.transferred_size = staged_remote_leaf_bytes(remote, local)

def _update_extractable_flag(model_file: ModelFile) -> None:
    if not model_file.is_dir and Extract.is_archive_fast(model_file.name):
        model_file.is_extractable = True
        # Also set the flag for all of its parents
        _parent_file = model_file.parent
        while _parent_file is not None:
            _parent_file.is_extractable = True
            _parent_file = _parent_file.parent

def _update_timestamps(
    model_file: ModelFile,
    remote: Optional[SystemFile],
    local: Optional[SystemFile],
) -> None:
    if local:
        if local.timestamp_created:
            model_file.local_created_timestamp = local.timestamp_created
        if local.timestamp_modified:
            model_file.local_modified_timestamp = local.timestamp_modified
    if remote:
        if remote.timestamp_created:
            model_file.remote_created_timestamp = remote.timestamp_created
        if remote.timestamp_modified:
            model_file.remote_modified_timestamp = remote.timestamp_modified

def estimate_eta(model_file: ModelFile) -> None:
    # estimate the ETA for the root if it's not available
    if model_file.state == ModelFile.State.DOWNLOADING and \
            model_file.eta is None and \
            model_file.downloading_speed is not None and \
            model_file.downloading_speed > 0 and \
            model_file.remote_size is not None and \
            model_file.transferred_size is not None:
        # First-order estimate
        remaining_size = max(model_file.remote_size - model_file.transferred_size, 0)
        model_file.eta = int(math.ceil(remaining_size / model_file.downloading_speed))

def staged_remote_leaf_bytes(
        remote_file: Optional[SystemFile],
        local_file: Optional[SystemFile],
        selected_file_ids: Optional[Set[str]] = None,
        file_id: Optional[str] = None) -> int:
    """Count staged bytes only on remote-matching leaves."""
    if remote_file is None or local_file is None or \
            remote_file.is_dir != local_file.is_dir or \
            getattr(local_file, "has_staging_collision", False):
        return 0
    if not remote_file.is_dir:
        if selected_file_ids is not None and file_id not in selected_file_ids:
            return 0
        if not getattr(local_file, "is_staging", False) or \
                not getattr(local_file, "status_sidecar_ready", False):
            return 0
        return min(local_file.size, remote_file.size)
    local_children = {child.name: child for child in local_file.iter_children()}
    return sum(
        staged_remote_leaf_bytes(
            remote_child,
            local_children.get(remote_child.name),
            selected_file_ids,
            ModelFile.build_file_id(
                (completion_file_path(file_id)[0] or "") + "/" + remote_child.name,
                completion_file_path(file_id)[1],
            ) if selected_file_ids is not None else None,
        )
        for remote_child in remote_file.iter_children()
    )

def completion_file_path(file_id: str) -> tuple[Optional[str], Optional[str]]:
    """Return the local path/pair projection of an existing model id."""
    if not isinstance(file_id, str):
        return None, None
    try:
        parsed = json.loads(file_id)
    except (TypeError, ValueError, json.JSONDecodeError):
        return file_id, None
    if isinstance(parsed, list) and len(parsed) == 2 and \
            isinstance(parsed[0], str) and isinstance(parsed[1], str):
        return parsed[1], parsed[0]
    return file_id, None


def fill_model_file(
    model_file: ModelFile,
    remote: Optional[SystemFile],
    local: Optional[SystemFile],
    transfer_state: Optional[_TransferState],
    *, remote_has_content: bool,
    downloaded_timestamp: float | None = None,
) -> _RenderedTransfer:
    # set local and remote sizes
    model_file.remote_present = remote is not None
    model_file.local_present = local is not None
    model_file.remote_has_transferable_content = remote_has_content
    if remote:
        model_file.remote_size = remote.size
    if local:
        model_file.local_size = local.size
    model_file.resume_checkpoint_present = bool(
        local is not None and getattr(local, "status_sidecar_ready", False)
    )

    # LFTP counters are normalized to whole-root progress before this
    # point because resumed jobs can report only their remaining subset.

    # set the downloading speed and eta
    if transfer_state:
        download_progress = normalize_download_progress(transfer_state.percent_local)
        if download_progress is not None:
            model_file.download_progress = download_progress
        if transfer_state.size_local is not None:
            model_file.transferred_size = transfer_state.size_local
        model_file.downloading_speed = transfer_state.speed
        model_file.eta = transfer_state.eta

    # A parsed PGET sidecar is resumability metadata, not an owned live
    # progress report. Once its RUNNING status has retired, presenting its
    # physical bytes as retained DEFAULT progress makes the web state look
    # like Stop even though no Stop occurred. Keep explicit Stop behavior,
    # and already-arbitrated QUEUED ownership. Queued credit remains a
    # scanned checkpoint, without live counters or completion authority.
    owns_counter = transfer_state is not None and transfer_state.size_local is not None
    leaf_bytes = None
    if local and remote and not (
            transfer_state is None and getattr(local, "status_sidecar_ready", False) and
            not model_file.explicitly_stopped and model_file.state != ModelFile.State.QUEUED
    ):
        _fill_scan_transferred_size(model_file, remote, local)
        if not model_file.is_dir:
            leaf_bytes = model_file.transferred_size

    # set the is_extractable flag
    _update_extractable_flag(model_file)

    # set the timestamps
    _update_timestamps(model_file, remote, local)
    if downloaded_timestamp is not None:
        try:
            model_file.downloaded_timestamp = datetime.fromtimestamp(downloaded_timestamp)
        except (OverflowError, OSError, ValueError):
            # Persisted values are schema-validated as finite/nonnegative,
            # but platform datetime ranges are narrower than float epochs.
            # Treat an unrepresentable value as unknown rather than
            # breaking model refresh.
            model_file.downloaded_timestamp = None
    return _RenderedTransfer(owns_counter, leaf_bytes)
