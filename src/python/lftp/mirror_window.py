"""Preserve exact child measurements behind a rounded MIRROR header."""

from collections import Counter
from typing import NamedTuple

from .job_status import LftpJobStatus


class _Sample(NamedTuple):
    scope: tuple[object, ...]
    active: dict[str, tuple[int, int]]
    omitted: int


def _measure(row: LftpJobStatus, previous: _Sample | None) -> _Sample | None:
    raw = row.total_transfer_state
    if (row.type is not LftpJobStatus.Type.MIRROR or row.state is not row.State.RUNNING
            or row.received_minimum is None or not raw.size_local or not raw.size_remote):
        return None
    scope = (row.file_id, row.remote_path, row.local_path, row.mirror_exclusion_patterns, raw.size_remote)
    active: dict[str, tuple[int, int]] = {}
    for name, child in row.get_active_file_transfer_states():
        size, total = child.size_local, child.size_remote
        if not name or size is None or total is None or not 0 <= size <= total:
            return None
        active[name] = size, total
    measured = sum(size for size, _ in active.values())
    if not active or measured > raw.size_local:
        return None
    omitted = 0
    if previous is not None and previous.scope == scope and all(
        name in previous.active and previous.active[name][1] == total and previous.active[name][0] <= size
        for name, (size, total) in active.items()
    ):
        # Count only bytes measured before a row disappeared. Never assume
        # it finished. A new or returning child breaks this disjoint set.
        carried = previous.omitted + sum(size for name, (size, _) in previous.active.items() if name not in active)
        if measured + carried <= raw.size_local and measured + carried < raw.size_remote:
            omitted = carried
    return _Sample(scope, active, omitted)


class MirrorWindow:
    """One poll of active children per engine job, independent of folder length."""

    def __init__(self) -> None:
        self._previous: dict[int, _Sample] = {}

    def observe(self, rows: list[LftpJobStatus] | None, healthy: bool) -> list[LftpJobStatus] | None:
        previous, self._previous = self._previous, {}
        if not rows:
            return rows
        counts = Counter(row.id for row in rows)
        result: list[LftpJobStatus] = []
        for row in rows:
            current = None
            if healthy and row.id >= 0 and counts[row.id] == 1:
                current = _measure(row, previous.get(row.id))
                if current is not None:
                    self._previous[row.id] = current
            result.append(row.observation(current.omitted if current is not None else 0))
        return result
