"""Root status evidence for active overlays and authoritative replacement."""

from typing import AbstractSet, Iterable, Mapping, Sequence, TypeVar

from lftp.job_status import LftpJobStatus

_Row = TypeVar("_Row")
_AMBIGUOUS_COUNTERS = object()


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
        raw: Mapping[str, Sequence[LftpJobStatus]], displayed: Sequence[LftpJobStatus],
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
        if (getattr(row, "state", None) == LftpJobStatus.State.RUNNING and type(job_id) is int
                and (not raw_observed or job_id >= 0) and job_id < prior_job
                and getattr(getattr(row, "type", None), "value", None) == prior_type
                and getattr(row.total_transfer_state, "size_local", None) is None
                and getattr(row.total_transfer_state, "percent_local", None) is None):
            retained.add(file_id)
    return retained


def other_roots_need_reconciliation(
        retained: AbstractSet[str], overlay_ids: AbstractSet[str],
        raw: Mapping[str, Sequence[LftpJobStatus]], displayed: Iterable[LftpJobStatus],
) -> bool:
    if not retained:
        return False
    return bool(overlay_ids - retained) or any(
        isinstance(file_id := getattr(row, "file_id", None), str) and file_id not in retained
        for row in displayed
    ) or any(
        file_id not in retained and any(
            type(job_id := getattr(row, "id", None)) is int and job_id >= 0
            and getattr(row, "state", None) == LftpJobStatus.State.RUNNING
            for row in rows
        )
        for file_id, rows in raw.items()
    )
