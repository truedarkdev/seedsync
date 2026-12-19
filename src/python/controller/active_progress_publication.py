"""Root status evidence for active overlays and authoritative replacement."""

from dataclasses import dataclass, field
from enum import Enum
from typing import AbstractSet, Iterable, Literal, Mapping, Sequence, TypeVar

from model.transfer import TransferKind, TransferStatus
from model import ActiveProgressOverlay, Model, ModelError, ModelFile

_Row = TypeVar("_Row")
_AMBIGUOUS_COUNTERS = object()


def selected_active_delta_roots(candidate: object, *, diagnostics_only: bool) -> set[str] | None:
    if diagnostics_only or not isinstance(candidate, set) or not candidate:
        return None
    return candidate if all(isinstance(file_id, str) for file_id in candidate) else None


class ActiveDeltaAuthorization(Enum):
    UNRENDERED = (None, False)
    STALE_TIMESTAMP = (None, True)
    ACCEPTED = ("ok", False)
    REJECTED = ("ok", True)
    ERROR = ("exception", False)

    def __init__(self, lineage_outcome: str | None, requires_full_build: bool):
        self.lineage_outcome = lineage_outcome
        self.requires_full_build = requires_full_build


def rendered_active_delta_roots(model: Model, file_ids: AbstractSet[str]) -> dict[str, ModelFile]:
    try:
        return {file_id: model.get_file(file_id) for file_id in file_ids}
    except ModelError:
        return {}


def active_delta_replacement_roots(
        model: Model, rendered_roots: Mapping[str, ModelFile],
) -> list[tuple[ModelFile, ModelFile]]:
    try:
        return [(model.get_file(file_id), new_file) for file_id, new_file in rendered_roots.items()]
    except ModelError:
        return []


def direct_root_status_rejection(
        statuses: Sequence[TransferStatus], raw_root_count: int, raw_status_count: int,
) -> Literal["status_shape", "status_identity"] | None:
    if not statuses or any(status.state != TransferStatus.State.RUNNING for status in statuses):
        return "status_shape"
    if raw_root_count != raw_status_count:
        # A duplicate or unkeyed raw row cannot authorize a root projection.
        return "status_identity"
    return None


@dataclass(frozen=True)
class DirectRootCounterAdmission:
    outcome: Literal["status_shape", "counter_shape", "accepted"]
    job_identities: dict[str, tuple[int, str]] = field(default_factory=dict)


def admit_direct_root_counters(
        statuses: Sequence[TransferStatus], overlays: Mapping[str, ActiveProgressOverlay] | None,
        prior_job_identities: Mapping[str, tuple[int, str]],
) -> DirectRootCounterAdmission:
    """Validate wire counters before the Model applies its own ownership fences."""
    if not isinstance(overlays, dict) or not overlays:
        return DirectRootCounterAdmission("status_shape")
    identities: dict[str, tuple[int, str]] = {}
    for status in statuses:
        state = status.total_transfer_state
        file_id = status.file_id
        identity = status.id, status.type.value
        overlay = overlays.get(file_id)
        counterless_pget = (
            status.type == TransferKind.SEGMENTED and state.size_local is None and state.percent_local is None
            and isinstance(overlay, ActiveProgressOverlay) and type(overlay.transferred_size) is int
            and overlay.transferred_size >= 0 and prior_job_identities.get(file_id) == identity
        )
        if (type(identity[0]) is not int or identity[0] < 0 or type(identity[1]) is not str
                or (not counterless_pget and (type(state.size_local) is not int or state.size_local < 0))
                or (state.percent_local is not None
                    and (type(state.percent_local) is not int or not 0 <= state.percent_local <= 100))
                or (state.speed is not None and (type(state.speed) is not int or state.speed < 0))
                or (state.eta is not None and (type(state.eta) is not int or state.eta < 0))):
            return DirectRootCounterAdmission("counter_shape")
        identities[file_id] = identity
    return DirectRootCounterAdmission("accepted", identities)


def status_rows_by_file_id(rows: Iterable[_Row]) -> dict[str, list[_Row]]:
    grouped: dict[str, list[_Row]] = {}
    for row in rows:
        file_id = getattr(row, "file_id", None)
        if isinstance(file_id, str):
            grouped.setdefault(file_id, []).append(row)
    return grouped


def unique_status_rows(
        raw: Mapping[str, Sequence[object]], filtered: Iterable[_Row],
) -> dict[str, _Row]:
    return {
        file_id: rows[0]
        for file_id, rows in status_rows_by_file_id(filtered).items()
        if len(rows) == 1 and len(raw.get(file_id, ())) == 1
    }


def replacement_status_evidence(
        raw: Mapping[str, Sequence[object]], filtered: Iterable[object], *, fresh_healthy: bool,
) -> dict[str, object]:
    """Distinguish confirmed continuity, conflicting counters and absent evidence."""
    accepted = unique_status_rows(raw, filtered) if fresh_healthy else {}
    for file_id, rows in raw.items():
        if len(rows) > 1 and any(
                type(getattr(transfer, "size_local", None)) is int
                or type(getattr(transfer, "percent_local", None)) is int
                for transfer in (getattr(row, "total_transfer_state", None) for row in rows)):
            # A conflict revokes continuity and cannot use a missing-row floor.
            accepted[file_id] = _AMBIGUOUS_COUNTERS
    return accepted


def older_counterless_overlay_ids(
        owners: Mapping[str, tuple[int, str]], overlay_ids: AbstractSet[str],
        raw: Mapping[str, Sequence[TransferStatus]], displayed: Sequence[TransferStatus],
        *, raw_observed: bool, excluded_ids: AbstractSet[str],
) -> set[str]:
    """Find older rows that cannot replace the bound overlay's counters."""
    rows_by_id = raw if raw_observed else status_rows_by_file_id(displayed)
    retained = set()
    for file_id, (prior_job, prior_type) in owners.items():
        if file_id not in overlay_ids or file_id in excluded_ids:
            continue
        rows = rows_by_id.get(file_id, ())
        if len(rows) != 1:
            continue
        row = rows[0]
        job_id = getattr(row, "id", None)
        if (getattr(row, "state", None) == TransferStatus.State.RUNNING and type(job_id) is int
                and (not raw_observed or job_id >= 0) and job_id < prior_job
                and getattr(getattr(row, "type", None), "value", None) == prior_type
                and getattr(row.total_transfer_state, "size_local", None) is None
                and getattr(row.total_transfer_state, "percent_local", None) is None):
            retained.add(file_id)
    return retained


def other_roots_need_reconciliation(
        retained: AbstractSet[str], overlay_ids: AbstractSet[str],
        raw: Mapping[str, Sequence[TransferStatus]], displayed: Iterable[TransferStatus],
) -> bool:
    if not retained:
        return False
    return bool(overlay_ids - retained) or any(
        isinstance(file_id := getattr(row, "file_id", None), str) and file_id not in retained
        for row in displayed
    ) or any(
        file_id not in retained and any(
            type(job_id := getattr(row, "id", None)) is int and job_id >= 0
            and getattr(row, "state", None) == TransferStatus.State.RUNNING
            for row in rows
        )
        for file_id, rows in raw.items()
    )
