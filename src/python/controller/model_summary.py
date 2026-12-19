"""Aggregate compact Model Summary rows and retain one private cache entry."""

from collections.abc import Callable, Iterable, Mapping, Set
from copy import deepcopy
from dataclasses import asdict, dataclass, field
from typing import NamedTuple, NotRequired, Protocol, TypedDict

from common import PathPair
from model import ModelFile

from .scan.publication import scan_authority_semantic_snapshot


class ModelProgressPresentation(TypedDict):
    download_progress: int | None
    transferred_size: int | None
    downloading_speed: int | None
    eta: int | None
    state: NotRequired[str]


class SummaryInventory(Protocol):
    @property
    def file_count(self) -> int | None: ...

    @property
    def size(self) -> int | None: ...

    @property
    def state(self) -> str: ...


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

    def project(self) -> ModelSummaryRow:
        state = "queued" if self.startup_queued else self.state.name.lower()
        completed = self.display_transferred_size
        if completed is None:
            completed = self.effective_transferred if self.effective_transferred is not None else self.local_size
        return ModelSummaryRow(
            self.path_pair_id, self.path_pair_name, state,
            state if self.startup_queued else model_record_visible_state(self),
            self.state == ModelFile.State.DOWNLOADING, self.remote_size,
            self.display_size_total if self.display_size_total is not None else self.remote_size,
            completed, self.effective_transferred, self.effective_speed, self.effective_eta,
        )


def model_record_visible_state(file: ModelFile | ModelSummaryRoot) -> str:
    if (file.final_move_active or file.final_move_pending and file.complete_local_coverage) and \
            not file.explicitly_stopped and not file.final_move_succeeded and \
            file.state in {
                ModelFile.State.DEFAULT,
                ModelFile.State.DOWNLOADING,
                ModelFile.State.DOWNLOADED,
            }:
        return "moving"
    # A recovery scan can discover staging before it has remote metadata.
    if file.state in (ModelFile.State.QUEUED, ModelFile.State.DOWNLOADING):
        return file.state.name.lower()
    if file.local_present and not file.remote_has_transferable_content:
        if not (file.final_move_pending and file.complete_local_coverage):
            return "local_only"
    has_display_union = file.display_size_total is not None and \
        file.display_transferred_size is not None
    has_complete_display_union = file.display_size_total is not None and \
        file.display_transferred_size is not None and file.display_size_total > 0 and \
        file.display_transferred_size >= file.display_size_total
    progress_total = file.display_size_total if has_display_union else file.remote_size
    progress_transferred = file.display_transferred_size if has_display_union else file.transferred_size
    has_complete_progress = file.complete_local_coverage and \
        (not has_display_union or has_complete_display_union) and \
        not file.explicitly_stopped
    has_retained_progress = (
        file.remote_has_transferable_content
        and (progress_total or 0) > 0
        and ((progress_transferred or 0) > 0 or (file.download_progress or 0) > 0)
    )
    if file.state in (ModelFile.State.DEFAULT, ModelFile.State.DOWNLOADED) and \
            file.explicitly_stopped:
        return "stopped"
    if file.state == ModelFile.State.DEFAULT:
        if has_complete_progress:
            return "downloaded"
        if file.is_dir and file.current_child_active:
            return "downloading"
        if has_retained_progress:
            return "stopped"
    if file.state == ModelFile.State.DOWNLOADED:
        return "downloaded"
    return file.state.name.lower()

class _CapturedInventory(NamedTuple):
    file_count: int | None
    size: int | None
    state: str


@dataclass(slots=True)
class _ScopeSummary:
    path_pair_id: str
    path_pair_name: str | None
    root_count: int = 0
    remote_size: int = 0
    local_size: int = 0
    transferred_size: int = 0
    downloading_speed: int = 0
    remaining_bytes: int = 0
    active_eta_seconds_max: int | None = None
    active_count: int = 0
    queued_count: int = 0
    completed_count: int = 0
    state_counts: dict[str, int] = field(default_factory=dict)
    visible_state_counts: dict[str, int] = field(default_factory=dict)
    reconciled_local: bool = False
    reconciled_remote: bool = False
    local_library_file_count: int | None = None
    local_library_size: int | None = None
    local_library_state: str = "waiting_for_scan"

    def add(self, row: ModelSummaryRow) -> None:
        if self.path_pair_name is None:
            self.path_pair_name = row.path_pair_name
        self.root_count += 1
        if row.total is not None and row.total > 0:
            completed = min(max(row.completed or 0, 0), row.total)
            self.remote_size += row.total
            self.transferred_size += completed
            self.local_size += completed
        self.state_counts[row.state] = self.state_counts.get(row.state, 0) + 1
        self.visible_state_counts[row.visible_state] = self.visible_state_counts.get(row.visible_state, 0) + 1
        if row.downloading or row.visible_state == "moving":
            self.active_count += 1
            if row.downloading:
                self.downloading_speed += row.speed if isinstance(row.speed, int) else 0
                if row.remote_size is not None:
                    self.remaining_bytes += max(0, row.remote_size - (row.transferred or 0))
                if isinstance(row.eta, int):
                    self.active_eta_seconds_max = max(self.active_eta_seconds_max or 0, row.eta)
        elif row.state == "queued":
            self.queued_count += 1
        elif row.visible_state in {"downloaded", "extracted"}:
            self.completed_count += 1


@dataclass(frozen=True, slots=True)
class _CacheKey:
    model_version: int
    inventory_revision: int
    unknown_local: frozenset[str | None]
    reconciled_local: frozenset[str | None]
    reconciled_remote: frozenset[str | None]
    configured_names: dict[str, str | None]
    semantic_authority: dict[str, object]


@dataclass(frozen=True, slots=True)
class _CacheEntry:
    key: _CacheKey
    captured_at: float
    scopes: tuple[_ScopeSummary, ...]


@dataclass(frozen=True, slots=True)
class ModelSummaryInputs:
    key: _CacheKey
    sequence: int
    captured_at: float
    inventory: dict[str | None, _CapturedInventory]
    roots: tuple[ModelSummaryRoot, ...]
    authority: dict[str, object]


@dataclass(frozen=True, slots=True)
class ModelSummarySnapshot:
    model_version: int
    _scopes: tuple[_ScopeSummary, ...]
    _authority: dict[str, object]

    def payload(self) -> dict[str, object]:
        # Scope aggregates are sealed at capture. Each caller gets its own wire values.
        return {
            "model_version": self.model_version,
            "path_pairs": [asdict(scope) for scope in self._scopes],
            "scan_authority": deepcopy(self._authority),
        }


class ModelSummary:
    """Capture and remember under the model lock, aggregate the captured values outside it."""

    def __init__(self, legacy_scope_id: str) -> None:
        self._legacy_scope_id = legacy_scope_id
        self._cached: _CacheEntry | None = None
        self._capture_sequence = 0

    def capture(
            self, *, model_version: int, now: float, max_age_seconds: float, inventory_revision: int,
            inventory: Mapping[str | None, SummaryInventory], configured_pairs: Mapping[str, PathPair],
            reconciled_local: Set[str | None], reconciled_remote: Set[str | None], unknown_local: object,
            scan_authority: object, roots: Callable[[], Iterable[ModelSummaryRoot]],
    ) -> ModelSummaryInputs | ModelSummarySnapshot:
        authority = deepcopy(scan_authority) if isinstance(scan_authority, dict) else {}
        unknown = frozenset(value for value in unknown_local if value is None or isinstance(value, str)) \
            if isinstance(unknown_local, (set, frozenset, list, tuple)) else frozenset()
        local = frozenset(reconciled_local)
        remote = frozenset(reconciled_remote)
        names = {scope_id: getattr(pair, "name", None) for scope_id, pair in configured_pairs.items()}
        key = _CacheKey(
            model_version, inventory_revision, unknown, local, remote, names,
            scan_authority_semantic_snapshot(authority),
        )
        cached = self._cached
        if max_age_seconds > 0 and cached is not None and cached.key == key and now - cached.captured_at < max_age_seconds:
            return ModelSummarySnapshot(model_version, cached.scopes, authority)

        self._capture_sequence += 1
        captured_inventory = {
            pair: _CapturedInventory(
                getattr(item, "file_count", None), getattr(item, "size", None),
                getattr(item, "state", "waiting_for_scan"),
            )
            for pair, item in inventory.items()
        }
        return ModelSummaryInputs(key, self._capture_sequence, now, captured_inventory, tuple(roots()), authority)

    def aggregate(self, inputs: ModelSummaryInputs) -> ModelSummarySnapshot:
        key = inputs.key
        legacy = self._legacy_scope_id
        scopes: dict[str, _ScopeSummary] = {}

        def scope_for(pair_id: str | None) -> _ScopeSummary:
            scope_id = legacy if pair_id is None else pair_id
            scope = scopes.get(scope_id)
            if scope is None:
                selected_inventory = inputs.inventory.get(None if scope_id == legacy else scope_id)
                scope = _ScopeSummary(
                    scope_id, key.configured_names.get(scope_id),
                    reconciled_local=scope_id in local_scopes,
                    reconciled_remote=scope_id in remote_scopes,
                    local_library_file_count=getattr(selected_inventory, "file_count", None),
                    local_library_size=getattr(selected_inventory, "size", None),
                    local_library_state=getattr(selected_inventory, "state", "waiting_for_scan"),
                )
                scopes[scope_id] = scope
            return scope

        local_scopes = {legacy if pair is None else pair for pair in key.reconciled_local}
        local_scopes.difference_update(legacy if pair is None else pair for pair in key.unknown_local)
        remote_scopes = {legacy if pair is None else pair for pair in key.reconciled_remote}
        for pair in inputs.inventory:
            scope_for(pair)
        for root in inputs.roots:
            row = root.project()
            scope_for(row.path_pair_id).add(row)
        ordered = tuple(scopes[scope_id] for scope_id in sorted(scopes))
        return ModelSummarySnapshot(key.model_version, ordered, inputs.authority)

    def remember(self, inputs: ModelSummaryInputs, snapshot: ModelSummarySnapshot) -> None:
        if inputs.sequence == self._capture_sequence:
            self._cached = _CacheEntry(inputs.key, inputs.captured_at, snapshot._scopes)
