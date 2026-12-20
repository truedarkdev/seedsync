"""Aggregate compact Model Summary rows and retain one private cache entry."""

from collections.abc import Callable, Iterable, Mapping, Set
from copy import deepcopy
from dataclasses import asdict, dataclass, field
from typing import NamedTuple, NotRequired, Protocol, TypedDict

from common import PathPair
from model.download_summary import ModelSummaryRoot, ModelSummaryRow, model_record_visible_state as model_record_visible_state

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


@dataclass(slots=True)
class _SummaryCache:
    entry: _CacheEntry | None = None


@dataclass(frozen=True, slots=True)
class ModelSummaryInputs:
    key: _CacheKey
    cache: _SummaryCache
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
    """Each request remembers its result in its own slot without blocking the writer."""

    def __init__(self, legacy_scope_id: str) -> None:
        self._legacy_scope_id = legacy_scope_id
        self._cache = _SummaryCache()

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
        cached = self._cache.entry
        if max_age_seconds > 0 and cached is not None and cached.key == key and now - cached.captured_at < max_age_seconds:
            return ModelSummarySnapshot(model_version, cached.scopes, authority)

        # A late aggregate can populate only its own slot. A newer request
        # can keep serving the previous complete entry while it computes.
        slot = _SummaryCache(cached)
        self._cache = slot
        captured_inventory = {
            pair: _CapturedInventory(
                getattr(item, "file_count", None), getattr(item, "size", None),
                getattr(item, "state", "waiting_for_scan"),
            )
            for pair, item in inventory.items()
        }
        return ModelSummaryInputs(key, slot, now, captured_inventory, tuple(roots()), authority)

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
        inputs.cache.entry = _CacheEntry(inputs.key, inputs.captured_at, snapshot._scopes)
