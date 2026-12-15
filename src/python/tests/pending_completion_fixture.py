"""Seed production completion records for narrow Controller test fixtures."""

from dataclasses import replace
from functools import partial
from types import SimpleNamespace

from controller import Controller
from controller.pending_completion_floor import PendingCompletionProgress, PendingCompletionRecord


_RECORD_FIELDS = {
    "counters": "counters",
    "floor_identities": "floor_identity",
    "overlay_ids": "overlay_sourced",
    "publications": "publication",
}


def new_completion_progress(**fields):
    progress = PendingCompletionProgress()
    _seed(progress, None, fields)
    return progress


def bind_automatic_placement_observation(controller):
    """Complete the placement inputs for tests that use a partial Controller."""
    defaults = {
        "path_pair_refresh_requested": False, "path_pair_refresh_generation": 0,
        "path_pair_staging_paths": {}, "legacy_local_path": None, "legacy_remote_path": None, "staging_path": None,
        "scan_authority_tokens": {"local": {}, "remote": {}},
        "active_scan_process": None, "local_scan_process": None, "remote_scan_process": None,
        "progress_publication_epoch": 0, "scan_authority_publication_id": 0,
    }
    for field, value in defaults.items():
        key = "_Controller__" + field
        if not hasattr(controller, key):
            setattr(controller, key, value)
    if not hasattr(controller, "scan_authority"):
        controller.scan_authority = SimpleNamespace(
            tokens=controller._Controller__scan_authority_tokens,
            publication_id=controller._Controller__scan_authority_publication_id,
        )
    if not hasattr(controller, "_path_pair_refresh"):
        controller._path_pair_refresh = SimpleNamespace(
            lock=getattr(controller, "_Controller__path_pair_refresh_lock", None),
            generation=controller._Controller__path_pair_refresh_generation,
            requested=controller._Controller__path_pair_refresh_requested,
        )
    controller._Controller__get_path_pair = partial(Controller._Controller__get_path_pair, controller)
    controller._observe_automatic_placement = partial(Controller._observe_automatic_placement, controller)


def _read_owner(controller):
    progress = getattr(controller, "_Controller__pending_completion_progress", None)
    return progress if isinstance(progress, PendingCompletionProgress) else None


def seed_completion_progress(controller, file_id=None, **fields):
    progress = _read_owner(controller)
    if progress is None:
        progress = controller._Controller__pending_completion_progress = PendingCompletionProgress()
    _seed(progress, file_id, fields)


def _seed(progress, file_id, fields):
    empty = PendingCompletionRecord()
    record_ids = {file_id} if file_id is not None else set(progress._records)
    if file_id is None:
        for values in fields.values():
            record_ids.update(values)
    for key in record_ids:
        patch = {}
        for label, supplied in fields.items():
            field = _RECORD_FIELDS[label]
            if file_id is not None:
                value = supplied
            elif label == "overlay_ids":
                value = key in supplied
            else:
                value = supplied.get(key, getattr(empty, field))
            patch[field] = value
        record = replace(progress.record(key), **patch)
        if record == empty:
            progress._records.pop(key, None)
        else:
            progress._records[key] = record


def completion_progress_field(controller, label):
    progress = _read_owner(controller)
    records = progress._records.items() if progress is not None else ()
    if label == "overlay_ids":
        return {key for key, record in records if record.overlay_sourced}
    if label == "floor_identities":
        return {key: record.floor_identity for key, record in records if record.has_floor_identity}
    field = _RECORD_FIELDS[label]
    return {
        key: getattr(record, field) for key, record in records if getattr(record, field) is not None
    }
