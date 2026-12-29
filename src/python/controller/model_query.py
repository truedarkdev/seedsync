"""Scoped model reads, detached projections and atomic subscriptions."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Mapping, Set
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from typing import Protocol, TypeVar, cast
from threading import Lock
from weakref import ReferenceType, ref
import heapq
import json
import os
import secrets
import time

from common import PathPair
from model import IModelListener, Model, ModelError, ModelFile
from model.file_record import capture_model_file_record, render_model_file_record
from model.download_snapshot import DownloadSnapshot
from . import private_observation
from .errors import ModelPageBusyError, ModelPageCursorError
from .model_read_trace import (
    PageTiming, SCAN_AUTHORITY_PROJECTION, record_scoped_stream, scan_authority_projection, scoped_stream_trace_enabled,
)
from .model_summary import (
    ModelProgressPresentation, ModelSummary, ModelSummaryInputs, ModelSummaryRoot, ModelSummarySnapshot, SummaryInventory,
)


# A single-path configuration has plain legacy file IDs on the wire.
MODEL_LEGACY_SCOPE_ID = "__legacy__"


def model_scope_id(pair_id: str | None) -> str:
    return pair_id if pair_id is not None else MODEL_LEGACY_SCOPE_ID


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


def resolve_scoped_model_file(model: Model, scope_id: str, file_id: str, *, require_unique: bool = False) -> ModelFile:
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
        matches = (child for child in current.iter_children() if child.name == component)
        current = next(matches, None)
        if current is None:
            raise ModelPageCursorError("File does not exist in this path-pair scope")
        if require_unique and next(matches, None) is not None:
            raise ModelPageCursorError("File lookup is ambiguous in this path-pair scope")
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


def _capture_page_record(
        file: ModelFile, file_id: str | None = None, *, model: Model | None = None,
) -> dict[str, object]:
    """A detached shallow record with live structure and committed counters."""
    if model is not None and file_id is None:
        file_id = file.file_id
    published = model.published_file(file_id) if model is not None and file_id is not None else None
    record = capture_model_file_record(file, file_id, counters=published)
    if model is not None and published is not None and \
            startup_folder_is_published_queued(model, file, published, file_id):
        record["state"] = "queued"
    child_count = file.child_count
    record["children"] = []
    record["child_count"] = child_count
    record["has_children"] = child_count > 0
    return record


def model_page_record(file: ModelFile, file_id: str | None = None, *, model: Model | None = None) -> dict[str, object]:
    return render_model_file_record(_capture_page_record(file, file_id, model=model))


def render_model_records(snapshot: dict[str, object]) -> dict[str, object]:
    for record in cast(list[dict[str, object]], snapshot["records"]):
        render_model_file_record(record)
    return snapshot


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


def _committed_child_page(snapshot: DownloadSnapshot, scope_id: str, parent_id: str,
                          limit: int, after_id: str | None) -> tuple[int, list[dict[str, object]], str | None]:
    pair = model_scope_pair_id(scope_id)
    parts = scoped_file_path(scope_id, parent_id).split(os.sep)
    if not all(parts):
        raise ModelPageCursorError("File identity is malformed")
    row = snapshot.scope(pair).get(ModelFile.build_file_id(parts[0], pair))
    children = row.children(parts[1:], parent_id) if row is not None else None
    if children is None:
        raise ModelPageCursorError("File does not exist in this path-pair scope")
    total, page, more = _bounded_model_child_page(children, limit, after_id)
    return total, [_capture_page_record(file, key) for key, file in page], page[-1][0] if more and page else None


def capture_model_page(
        model: Model, scope_id: str, limit: int, cursor_file_id: str | None,
        cursor_sort_key: tuple[object, ...] | None, parent_file_id: str | None,
        committed: DownloadSnapshot | None = None,
) -> dict[str, object]:
    pair_id = model_scope_pair_id(scope_id)
    version = model.scope_version(pair_id)
    after_id = cursor_file_id
    if cursor_sort_key is not None and len(cursor_sort_key) == 1 and isinstance(cursor_sort_key[0], str):
        after_id = cursor_sort_key[0]
    snapshot = committed if committed is not None else model.downloads
    if isinstance(snapshot, DownloadSnapshot):
        scope = snapshot.scope(pair_id)
        version, global_version, total = scope.version, snapshot.version, len(scope.keys)
        if parent_file_id is None:
            records, successor = scope.page(after_id, limit)
        else:
            total, records, successor = _committed_child_page(snapshot, scope_id, parent_file_id, limit, after_id)
    else:
        if parent_file_id is None:
            total, page_files, has_successor = model.scoped_root_page(pair_id, limit, after_id)
        else:
            parent = resolve_scoped_model_file(model, scope_id, parent_file_id)
            total, page_files, has_successor = _bounded_model_child_page(parent.iter_children(), limit, after_id)
        global_version = model.version
        records = [_capture_page_record(file, file_id, model=model) for file_id, file in page_files]
        successor = page_files[-1][0] if has_successor and page_files else None
    return {
        "model_version": version,
        "_global_model_version": global_version,
        "path_pair_id": scope_id,
        "parent_file_id": parent_file_id,
        "limit": limit,
        "total": total,
        "records": records,
        "next_cursor_file_id": successor,
        "next_cursor_sort_key": (successor,) if successor else None,
    }


def capture_model_root_updates(
        model: Model, scope_id: str, root_ids: Iterable[str], selected_root_id: str | None,
        committed: DownloadSnapshot | None = None,
) -> tuple[dict[str, object], dict[str, object] | None]:
    pair_id = model_scope_pair_id(scope_id)
    records: list[dict[str, object]] = []
    removed_ids: list[str] = []
    diagnostic_source: dict[str, object] | None = None
    snapshot = committed if committed is not None else model.downloads
    if isinstance(snapshot, DownloadSnapshot):
        for root_id in root_ids:
            row = snapshot.lookup(pair_id, root_id)
            if row is None:
                removed_ids.append(root_id)
                continue
            records.append(row.record())
            if root_id == selected_root_id:
                diagnostic_source = {"source": "omitted"}
                with suppress(Exception):
                    detail = model.private_selected_publication(root_id)
                    if detail and row.corresponds_to(model.published_file(root_id)):
                        diagnostic_source = detail
        return {
            "model_version": snapshot.scope(pair_id).version,
            "_global_model_version": snapshot.version,
            "records": records, "removed_file_ids": removed_ids,
        }, diagnostic_source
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
        records.append(_capture_page_record(root, root_id if indexed_id == root_id else None, model=model))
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

class ModelReadLock(Protocol):
    def acquire(self, blocking: bool = True, timeout: float = -1) -> bool: ...
    def release(self) -> None: ...


@dataclass(frozen=True)
class ModelReadAccess:
    lock: ModelReadLock
    current: Callable[[], Model]


@dataclass(frozen=True)
class ModelSummarySources:
    inventory_revision: int
    inventory: Mapping[str | None, SummaryInventory]
    configured_pairs: Mapping[str, PathPair]
    reconciled_local: Set[str | None]
    reconciled_remote: Set[str | None]
    unknown_local: object
    scan_authority: object


@dataclass(frozen=True)
class _Subscription:
    model: Model
    listener: IModelListener


_Result = TypeVar("_Result")
@contextmanager
def _admit(lock: ModelReadLock, timeout: float | None = None, *, timing: PageTiming | None = None,
           busy: str = "model lock acquisition timed out") -> Iterator[None]:
    if not (lock.acquire() if timeout is None else lock.acquire(timeout=timeout)):
        if timing is not None:
            timing.unavailable = True
            if timeout is None:
                raise RuntimeError("model lock acquisition failed")
        raise ModelPageBusyError(busy)
    failed = True
    try:
        if timing is not None:
            timing.entered()
        yield
        failed = False
    finally:
        try:
            if timing is not None:
                timing.released()
        finally:
            try:
                lock.release()
            except Exception:
                if not failed:
                    raise


def _summary_roots(model: Model) -> Iterator[ModelSummaryRoot]:
    for file_id, file in model.iter_file_items():
        published = model.published_file(file_id)
        yield ModelSummaryRoot.capture(file, published if published is not None else file)


def _full_snapshot(model: Model, committed: DownloadSnapshot | None = None) -> list[ModelFile]:
    if committed is not None:
        return [row.detached_file() for row in committed.rows()]
    snapshots = []
    for file_id in model.get_file_ids():
        published = model.published_file(file_id)
        snapshot = model.get_file(file_id).detached_snapshot()
        if published is not None:
            snapshot.download_progress = published.download_progress
            snapshot.transferred_size = published.transferred_size
            snapshot.downloading_speed = published.downloading_speed
            snapshot.eta = published.eta
            if startup_folder_is_published_queued(model, snapshot, published):
                snapshot.state = ModelFile.State.QUEUED
        snapshots.append(snapshot)
    return snapshots


def _count_model_read(diagnostics: object, metric: str) -> None:
    with suppress(Exception):
        increment = getattr(diagnostics, "increment", None)
        if callable(increment):
            increment(metric)


@dataclass(frozen=True)
class ModelReadSources:
    access: Callable[[], ModelReadAccess]
    inventory_owner: Callable[[], object]
    path_pairs: Callable[[], Mapping[str, PathPair]]
    reconciliation: Callable[[], tuple[Set[str | None], Set[str | None]]]
    scan_authority: Callable[[], object]
    trace: Callable[[], object]
    diagnostics: Callable[[], object]

    def summary_sources(self) -> ModelSummarySources:
        inventory = self.inventory_owner()
        inventory_snapshot = getattr(inventory, "local_library_inventory_snapshot", None)
        revision, rows = inventory_snapshot() if callable(inventory_snapshot) else (0, {})
        unknown_snapshot = getattr(inventory, "unknown_local_path_pair_ids_snapshot", None)
        local, remote = self.reconciliation()
        return ModelSummarySources(
            revision, rows, self.path_pairs(), local, remote,
            unknown_snapshot() if callable(unknown_snapshot) else (), self.scan_authority(),
        )


class ModelReads:
    """Own consistent read snapshots and listener receipts across model replacement."""

    def __init__(self, sources: ModelReadSources, *, subscriptions=None) -> None:
        self._sources = sources
        self._registrations = Lock() if subscriptions is None else subscriptions
        self._subscriptions: dict[int, _Subscription] = {}
        self._summary_binding: tuple[ReferenceType[Model], int, ModelSummary] | None = None

    def _summary_for(self, model: Model, generation: int) -> ModelSummary:
        # Keep the cache and its identity together. An in-flight request for
        # a previous model must never reuse the replacement's cache.
        binding = self._summary_binding
        if binding is None or binding[0]() is not model or binding[1] != generation:
            binding = ref(model), generation, ModelSummary(MODEL_LEGACY_SCOPE_ID)
            self._summary_binding = binding
        return binding[2]

    def _register(self, model: Model, listener: IModelListener) -> tuple[_Subscription, DownloadSnapshot | None]:
        receipt = _Subscription(model, listener)
        with self._registrations:
            previous = self._subscriptions.get(id(listener))
            if isinstance(model.downloads, DownloadSnapshot):
                committed = model.subscribe(listener)
            else:
                model.add_listener(listener)
                committed = None
            if previous is not None and previous.model is not model:
                previous.model.discard_listener(listener)
            self._subscriptions[id(listener)] = receipt
        return receipt, committed

    def add_model_listener(self, listener: IModelListener) -> None:
        self._register(self._sources.access().current(), listener)

    def remove_model_listener(self, listener: IModelListener) -> None:
        with self._registrations:
            receipt = self._subscriptions.pop(id(listener), None)
            model = receipt.model if receipt is not None else self._sources.access().current()
            removed = model.discard_listener(listener)
        if not removed:
            model.logger.error("LftpModel: listener does not exist!")

    @contextmanager
    def _snapshot(
            self, access: ModelReadAccess, take: Callable[[Model, DownloadSnapshot | None], _Result], *,
            timeout: float | None = None, timing: PageTiming | None = None, listener: IModelListener | None = None,
            busy: str = "model lock acquisition timed out",
    ) -> Iterator[tuple[Model, _Result]]:
        receipt = None
        try:
            model = access.current()
            committed = model.downloads
            if isinstance(committed, DownloadSnapshot):
                if listener is not None:
                    receipt, committed = self._register(model, listener)
                if timing is not None:
                    timing.detached = True
                    timing.entered()
                try:
                    snapshot = take(model, committed)
                finally:
                    if timing is not None:
                        timing.released()
            else:
                with _admit(access.lock, timeout, timing=timing, busy=busy):
                    model = access.current()
                    snapshot = take(model, None)
                    if listener is not None:
                        receipt, _ = self._register(model, listener)
            yield model, snapshot
        except BaseException:
            if receipt is not None:
                with suppress(Exception), self._registrations:
                    identity = id(receipt.listener)
                    if self._subscriptions.get(identity) is receipt:
                        self._subscriptions.pop(identity)
                        receipt.model.discard_listener(receipt.listener)
            raise

    def _page(
            self, scope: str, limit: int, cursor: str | None, sort_key: tuple[object, ...] | None,
            parent: str | None, *, timeout: float | None = None, listener: IModelListener | None = None,
    ) -> dict[str, object]:
        access, trace = self._sources.access(), self._sources.trace()
        timing = PageTiming.begin(trace) if listener is None else None
        capture_authority = scoped_stream_trace_enabled(trace)
        page = None
        error = None

        def take(model: Model, committed: DownloadSnapshot | None) -> tuple[dict[str, object], object]:
            page = capture_model_page(model, scope, limit, cursor, sort_key, parent, committed)
            return page, self._sources.scan_authority() if capture_authority else None

        try:
            with self._snapshot(access, take, timeout=timeout, timing=timing, listener=listener) as (_, captured):
                page, authority = captured
                if capture_authority:
                    page[SCAN_AUTHORITY_PROJECTION] = scan_authority_projection(authority)
                return render_model_records(page)
        except BaseException as exc:
            error = exc
            raise
        finally:
            if timing is not None:
                timing.emit(trace, scope, page, error)

    def get_model_root_updates(self, scope_id: str, file_ids: Iterable[str]) -> dict[str, object]:
        access = self._sources.access()
        selected = None
        with suppress(Exception):
            selected = private_observation.terminal_target()
        roots = prepare_model_root_updates(scope_id, file_ids)
        selected_id = selected[0] if selected else None
        with self._snapshot(access, lambda model, snapshot: capture_model_root_updates(
                model, scope_id, roots, selected_id, snapshot)) as (_, captured):
            result, source = captured
        render_model_records(result)
        if source is not None and selected is not None:
            with suppress(Exception):
                projection = secrets.token_hex(12)
                result["_private_projection_ref"] = projection
                private_observation.emit_terminal(selected[0], "scoped_projection", {
                    "source": source, "projection_ref": projection,
                    "scope_version": result["model_version"], "global_version": result["_global_model_version"],
                })
        return result

    def get_model_scope_version_snapshot(self, scope_id: str) -> dict[str, int]:
        access = self._sources.access()
        snapshot = access.current().downloads
        if isinstance(snapshot, DownloadSnapshot):
            return {"model_version": snapshot.scope(model_scope_pair_id(scope_id)).version,
                    "_global_model_version": snapshot.version}
        with _admit(access.lock):
            model = access.current()
            return {"model_version": model.scope_version(model_scope_pair_id(scope_id)),
                    "_global_model_version": model.version}

    def _full(self, listener: IModelListener | None = None) -> list[ModelFile]:
        diagnostics = self._sources.diagnostics()
        if listener is not None:
            _count_model_read(diagnostics, "model_full_snapshot_listener_registrations")
        _count_model_read(diagnostics, "model_full_snapshot_requests")
        with self._snapshot(self._sources.access(), _full_snapshot, listener=listener) as (_, files):
            return files

    def _summary_read(
            self, max_age_seconds: float, *, timeout: float | None = None, listener: IModelListener | None = None,
    ) -> dict[str, object]:
        access = self._sources.access()

        def take(model: Model, committed: DownloadSnapshot | None) -> tuple[
                ModelSummary, ModelSummaryInputs | ModelSummarySnapshot]:
            sources = self._sources.summary_sources()
            summary = self._summary_for(model, model.structure_generation)
            if isinstance(committed, DownloadSnapshot):
                version, roots = committed.version, committed.summaries
            else:
                version, roots = model.version, lambda: _summary_roots(model)
            inputs = summary.capture(
                model_version=version, now=time.monotonic(), max_age_seconds=max_age_seconds,
                inventory_revision=sources.inventory_revision, inventory=sources.inventory,
                configured_pairs=sources.configured_pairs, reconciled_local=sources.reconciled_local,
                reconciled_remote=sources.reconciled_remote, unknown_local=sources.unknown_local,
                scan_authority=sources.scan_authority, roots=roots,
            )
            return summary, inputs

        with self._snapshot(access, take, timeout=timeout, listener=listener,
                            busy="model summary lock acquisition timed out") as (_, captured):
            summary, inputs = captured
            if isinstance(inputs, ModelSummarySnapshot):
                return inputs.payload()
            snapshot = summary.aggregate(inputs)
            summary.remember(inputs, snapshot)
            return snapshot.payload()

    def get_model_files(self) -> list[ModelFile]:
        return self._full()

    def get_model_files_and_add_listener(self, listener: IModelListener) -> list[ModelFile]:
        return self._full(listener)

    def root_references(self) -> list[ModelFile]:
        """AutoQueue runs on the controller thread immediately after its model turn."""
        return list(self._sources.access().current().iter_files_by_id())

    def get_model_page(
            self, scope_id: str, limit: int, cursor_file_id: str | None = None, cursor_version: int | None = None,
            cursor_sort_key: tuple[object, ...] | None = None, parent_file_id: str | None = None, sort_mode: int = 1,
            status_filter: str | None = None, name_filter: str | None = None, *, lock_timeout: float | None = None,
    ) -> dict[str, object]:
        return self._page(scope_id, limit, cursor_file_id, cursor_sort_key, parent_file_id, timeout=lock_timeout)

    def get_model_page_and_add_listener(
            self, listener: IModelListener, scope_id: str, limit: int, cursor_file_id: str | None = None,
            cursor_version: int | None = None, cursor_sort_key: tuple[object, ...] | None = None,
            parent_file_id: str | None = None, sort_mode: int = 1, status_filter: str | None = None,
            name_filter: str | None = None,
    ) -> dict[str, object]:
        _count_model_read(self._sources.diagnostics(), "model_scoped_snapshot_registrations")
        return self._page(scope_id, limit, cursor_file_id, cursor_sort_key, parent_file_id, listener=listener)

    def get_model_summary(
            self, max_age_seconds: float = 0.0, *, lock_timeout: float | None = None,
    ) -> dict[str, object]:
        return self._summary_read(max_age_seconds, timeout=lock_timeout)

    def get_model_summary_and_add_listener(self, listener: IModelListener) -> dict[str, object]:
        _count_model_read(self._sources.diagnostics(), "model_summary_snapshot_registrations")
        return self._summary_read(0.0, listener=listener)

    def notify_model_summary_changed(self) -> None:
        access = self._sources.access()
        access.current().notify_summary_changed()

    def is_scoped_model_stream_breadcrumb_enabled(self) -> bool:
        return scoped_stream_trace_enabled(self._sources.trace())

    def record_scoped_model_stream_breadcrumb(
            self, phase: str, scope_id: object, page: object = None, details: dict[str, object] | None = None,
    ) -> None:
        record_scoped_stream(self._sources.trace(), phase, scope_id, page, details, legacy=scope_id == MODEL_LEGACY_SCOPE_ID)
