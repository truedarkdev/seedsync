"""Preserve exact child measurements behind a rounded MIRROR header."""

from collections import Counter
from typing import NamedTuple

from .job_status import LftpJobStatus
from .mirror_trace import MirrorTrace


class _Sample(NamedTuple):
    scope: tuple[object, ...]
    active: dict[str, tuple[int, int]]
    omitted: int


def _measure(row: LftpJobStatus, previous: _Sample | None) -> tuple[_Sample | None, str]:
    raw = row.total_transfer_state
    if (row.type is not LftpJobStatus.Type.MIRROR or row.state is not row.State.RUNNING
            or row.received_minimum is None or not raw.size_local or not raw.size_remote):
        return None, "no_header"
    scope = (row.file_id, row.remote_path, row.local_path, row.mirror_exclusion_patterns, raw.size_remote)
    active: dict[str, tuple[int, int]] = {}
    for name, child in row.get_active_file_transfer_states():
        size, total = child.size_local, child.size_remote
        if not name or size is None or total is None or not 0 <= size <= total:
            return None, "incomplete_children"
        active[name] = size, total
    measured = sum(size for size, _ in active.values())
    if not active or measured > raw.size_local:
        return None, "inconsistent" if active else "header_only"
    # MIRROR reports a cumulative count which includes each "got" child.
    # Even on the first exact poll after an interruption, its lower bound
    # minus these counts is a proven minimum for the rest of the job.
    # The first poll gains nothing. Only subsequent measured deltas can
    # improve on the header while the same children remain identifiable.
    remainder = max(0, row.received_minimum - measured)
    fresh = _Sample(scope, active, remainder)
    if previous is None or previous.scope != scope:
        return fresh, "new_window"
    for name, (size, total) in active.items():
        prior = previous.active.get(name)
        if prior is None or prior[1] != total:
            return fresh, "membership"
        if size < prior[0]:
            return fresh, "regression"
    # The last measured bytes of a departing child are disjoint from
    # that remainder. A new or returning child starts a fresh window.
    carried = previous.omitted + sum(size for name, (size, _) in previous.active.items() if name not in active)
    if measured + carried > raw.size_local or measured + carried >= raw.size_remote:
        return fresh, "outside_header"
    return _Sample(scope, active, max(carried, remainder)), "continuous"


class MirrorWindow:
    """One poll of active children per engine job, independent of folder length."""

    def __init__(self) -> None:
        self._trace = MirrorTrace()
        self._previous: dict[int, _Sample] = {}

    def observe(self, rows: list[LftpJobStatus] | None, healthy: bool, *,
                trace: object = None, poll: str | None = None) -> list[LftpJobStatus] | None:
        previous, self._previous = self._previous, {}
        if not rows:
            return rows
        counts = Counter(row.id for row in rows)
        result: list[LftpJobStatus] = []
        for row in rows:
            current = None
            prior = previous.get(row.id)
            reason = "poll" if not healthy else "identity"
            if healthy and row.id >= 0 and counts[row.id] == 1:
                current, reason = _measure(row, prior)
                if current is not None:
                    self._previous[row.id] = current
            carried = current.omitted if current is not None else 0
            result.append(row.observation(carried))
            self._trace.record(trace, poll, row, result[-1], reason, prior.omitted if prior is not None else None, carried)
        return result
