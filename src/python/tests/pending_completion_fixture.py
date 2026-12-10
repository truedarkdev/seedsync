"""Seed production completion records for narrow Controller test fixtures."""

from dataclasses import replace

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
