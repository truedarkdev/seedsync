"""Pure reads of a locked Model snapshot and preparation of scoped identities."""

from collections.abc import Iterable
import heapq
import json
import os
from typing import TYPE_CHECKING

from model import Model, ModelError, ModelFile
from model.file_record import model_file_record
from .errors import ModelPageCursorError

if TYPE_CHECKING:
    from .model_summary import ModelProgressPresentation


# A single-path configuration has plain legacy file IDs on the wire.
MODEL_LEGACY_SCOPE_ID = "__legacy__"


def model_scope_pair_id(scope_id: str) -> str | None:
    return None if scope_id == MODEL_LEGACY_SCOPE_ID else scope_id


def scoped_file_path(scope_id: str, file_id: str) -> str:
    """Decode one canonical ModelFile identity without searching the model."""
    if scope_id == MODEL_LEGACY_SCOPE_ID:
        path = file_id
    else:
        try:
            payload = json.loads(file_id)
        except (TypeError, ValueError) as exc:
            raise ModelPageCursorError("File identity is malformed") from exc
        if (
            not isinstance(payload, list) or len(payload) != 2
            or payload[0] != scope_id or not isinstance(payload[1], str)
        ):
            raise ModelPageCursorError("File identity is outside this path-pair scope")
        path = payload[1]
    if not isinstance(path, str) or not path or os.path.isabs(path):
        raise ModelPageCursorError("File identity is malformed")
    normalized = os.path.normpath(path)
    if normalized in {".", ".."} or normalized.startswith(".." + os.sep):
        raise ModelPageCursorError("File identity is malformed")
    expected_path_pair_id = model_scope_pair_id(scope_id)
    if ModelFile.build_file_id(normalized, expected_path_pair_id) != file_id:
        raise ModelPageCursorError("File identity is not canonical")
    return normalized


def _scoped_model_root_id(scope_id: str, file_id: str) -> str:
    path = scoped_file_path(scope_id, file_id)
    root_name, separator, _ = path.partition(os.sep)
    return ModelFile.build_file_id(root_name, model_scope_pair_id(scope_id)) if separator else file_id


def prepare_model_root_updates(scope_id: str, file_ids: Iterable[str]) -> list[str]:
    """Collapse descendant identities before taking the live model lock."""
    roots: set[str] = set()
    for file_id in file_ids:
        try:
            roots.add(_scoped_model_root_id(scope_id, file_id))
        except ModelPageCursorError:
            continue
    return sorted(roots)


def resolve_scoped_model_file(model: Model, scope_id: str, file_id: str) -> ModelFile:
    path = scoped_file_path(scope_id, file_id)
    components = path.split(os.sep)
    if not components or any(not component for component in components):
        raise ModelPageCursorError("File identity is malformed")
    expected_path_pair_id = model_scope_pair_id(scope_id)
    root_id = ModelFile.build_file_id(components[0], expected_path_pair_id) if len(components) > 1 else file_id
    try:
        current = model.get_file(root_id)
    except ModelError as exc:
        raise ModelPageCursorError("File does not exist in this path-pair scope") from exc
    if current.path_pair_id != expected_path_pair_id:
        raise ModelPageCursorError("File is outside this path-pair scope")
    for component in components[1:]:
        current = next((child for child in current.iter_children() if child.name == component), None)
        if current is None:
            raise ModelPageCursorError("File does not exist in this path-pair scope")
    if current.file_id != file_id:
        raise ModelPageCursorError("File identity is not canonical")
    return current


def startup_folder_is_published_queued(
        model: Model, file: ModelFile, published: ModelFile, file_id: str | None = None,
) -> bool:
    return file.is_dir and file.state == ModelFile.State.DEFAULT and \
        model.has_startup_folder_queue(file.file_id if file_id is None else file_id) is True and \
        published.state == ModelFile.State.QUEUED


def model_file_progress_presentation(
        model: Model, file: ModelFile, file_id: str | None = None,
) -> "ModelProgressPresentation":
    file_id = file.file_id if file_id is None else file_id
    published = model.published_file(file_id)
    counters = published if published is not None else file
    presentation: ModelProgressPresentation = {
        "download_progress": counters.download_progress,
        "transferred_size": counters.transferred_size,
        "downloading_speed": counters.downloading_speed,
        "eta": counters.eta,
    }
    if published is not None and startup_folder_is_published_queued(model, file, published, file_id):
        presentation["state"] = "queued"
    return presentation


def model_page_record(
        file: ModelFile, file_id: str | None = None, *, model: Model | None = None,
) -> dict[str, object]:
    """A detached shallow record with live structure and committed counters."""
    if model is not None and file_id is None:
        file_id = file.file_id
    published = model.published_file(file_id) if model is not None and file_id is not None else None
    record = model_file_record(file, file_id, counters=published)
    if model is not None and published is not None and \
            startup_folder_is_published_queued(model, file, published, file_id):
        record["state"] = "queued"
    child_count = file.child_count
    record["children"] = []
    record["child_count"] = child_count
    record["has_children"] = child_count > 0
    return record


class _ReverseModelSortKey:
    """heapq adapter that keeps the greatest selected key at heap[0]."""
    def __init__(self, key: str):
        self.key = key

    def __lt__(self, other: "_ReverseModelSortKey") -> bool:
        return self.key > other.key


def _bounded_model_child_page(
    candidates: Iterable[ModelFile],
    limit: int,
    after_id: str | None,
) -> tuple[int, list[tuple[str, ModelFile]], bool]:
    total = 0
    # Children are not part of the dashboard transport path, but retain a
    # bounded identity page for API symmetry without copying their list.
    selected_heap: list[tuple[_ReverseModelSortKey, int, ModelFile]] = []
    has_successor = False
    serial = 0
    for candidate in candidates:
        total += 1
        file_id = candidate.file_id
        if after_id is not None and file_id <= after_id:
            continue
        entry = (_ReverseModelSortKey(file_id), serial, candidate)
        serial += 1
        if len(selected_heap) < limit:
            heapq.heappush(selected_heap, entry)
        elif file_id < selected_heap[0][0].key:
            heapq.heapreplace(selected_heap, entry)
            has_successor = True
        else:
            has_successor = True
    selected = [(entry[0].key, entry[2]) for entry in selected_heap]
    selected.sort(key=lambda entry: entry[0])
    return total, selected, has_successor


def query_model_page(
        model: Model, scope_id: str, limit: int, cursor_file_id: str | None,
        cursor_sort_key: tuple[object, ...] | None, parent_file_id: str | None,
) -> dict[str, object]:
    pair_id = model_scope_pair_id(scope_id)
    version = model.scope_version(pair_id)
    after_id = cursor_file_id
    if cursor_sort_key is not None and len(cursor_sort_key) == 1 and isinstance(cursor_sort_key[0], str):
        after_id = cursor_sort_key[0]
    if parent_file_id is None:
        total, page_files, has_successor = model.scoped_root_page(pair_id, limit, after_id)
    else:
        parent = resolve_scoped_model_file(model, scope_id, parent_file_id)
        total, page_files, has_successor = _bounded_model_child_page(parent.iter_children(), limit, after_id)
    successor = page_files[-1][0] if has_successor and page_files else None
    return {
        "model_version": version,
        "_global_model_version": model.version,
        "path_pair_id": scope_id,
        "parent_file_id": parent_file_id,
        "limit": limit,
        "total": total,
        "records": [model_page_record(file, file_id, model=model) for file_id, file in page_files],
        "next_cursor_file_id": successor,
        "next_cursor_sort_key": (successor,) if successor else None,
    }


def query_model_root_updates(
        model: Model, scope_id: str, root_ids: Iterable[str], selected_root_id: str | None,
) -> tuple[dict[str, object], dict[str, object] | None]:
    pair_id = model_scope_pair_id(scope_id)
    records: list[dict[str, object]] = []
    removed_ids: list[str] = []
    diagnostic_source = None
    for root_id in root_ids:
        try:
            indexed_id, root = model.get_file_item(root_id)
        except ModelError:
            removed_ids.append(root_id)
            continue
        if root.path_pair_id != pair_id:
            removed_ids.append(root_id)
            continue
        # A legacy name fallback can resolve a differently indexed identity.
        records.append(model_page_record(root, root_id if indexed_id == root_id else None, model=model))
        if root_id == selected_root_id:
            try:
                diagnostic_source = model.private_selected_publication(root_id) or {"source": "omitted"}
            except Exception:
                pass
    return {
        "model_version": model.scope_version(pair_id),
        "_global_model_version": model.version,
        "records": records,
        "removed_file_ids": removed_ids,
    }, diagnostic_source
