"""Transfer counter retention and snapshot eviction without scan I/O."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import AbstractSet, Callable, Iterable, Mapping, NamedTuple, TYPE_CHECKING

from model.transfer import TransferCounters as _TransferState

from .pending_completion_floor import completion_job_identity

if TYPE_CHECKING:
    from model.transfer import TransferStatus
    from system import SystemFile


class SourceVersion(NamedTuple):
    """Scanner evidence for one canonical item, independent of engine job IDs."""

    directory: bool
    size: int
    modified: int | datetime | None
    members: str | None = None

    @classmethod
    def of(cls, source: SystemFile) -> SourceVersion:
        modified = source.mtime_ns if source.mtime_ns is not None else source.timestamp_modified
        return cls(source.is_dir, source.size, modified)


class MirrorCheckpoint(NamedTuple):
    """The two scanners can progress independently on the same staged child."""

    witness: tuple[int, int, int, int, str]
    active_bytes: int
    selected_bytes: int | None
    disputed: bool = False
    # Keep only zero leaves, never a parent tree. A new zero from either
    # scanner could be a reset even at the same path and timestamp.
    initial_leaf: SystemFile | None = None
    initial_active: SystemFile | None = None

    @classmethod
    def bind(cls, witness: tuple[int, int, int, int, str], active_bytes: int,
             selected: SystemFile | None, *, active: SystemFile | None = None) -> MirrorCheckpoint:
        count = cls.selected_count(selected)
        return cls(witness, active_bytes, count, initial_leaf=selected if count == 0 else None,
                   initial_active=active if active_bytes == 0 else None)

    def accepts_selection(self, selected: SystemFile | None) -> bool:
        count = self.selected_count(selected)
        if count == 0:
            return self.initial_leaf is selected
        return count is None or self.selected_bytes is not None and count >= self.selected_bytes

    @staticmethod
    def selected_count(selected: SystemFile | None) -> int | None:
        # Preserve an initial zero, and distinguish it from a later reset.
        if selected is not None and (selected.status_sidecar_ready or selected.size == 0):
            return selected.size
        return None

    def owns(self, active: SystemFile) -> bool:
        if active.size == 0 and self.initial_active is not active:
            return False
        current = active.active_stat_witness
        return current == self.witness or (
            current is not None and self.witness[4] == "temporary_ctime" and current[4] == "named_ctime"
            and self.witness[:4] == current[:4] and current[3] == 1 and not active.status_sidecar_ready
        )

    def regressed(self, active: SystemFile | None, selected: SystemFile | None) -> bool:
        return (self.disputed or active is None or selected is None or not self.owns(active)
                or (active.status_sidecar_ready and active.size < self.active_bytes)
                or not self.accepts_selection(selected))


@dataclass(frozen=True)
class _RecentLiveTransferSnapshot:
    root_file_id: str
    size_local: int | None
    percent_local: int | None
    speed: int | None
    eta: int | None
    lftp_job_id: int | None = None
    lftp_job_type: str | None = None
    subset_size_local: int | None = None
    subset_size_remote: int | None = None
    # Dict insertion order does not identify which alias was updated last.
    updated_at_ns: int = 0
    source: SourceVersion | None = None
    # Keep only the immutable counter sample, never the job or its child tree.
    measurement: _TransferState | None = field(default=None, compare=False, repr=False)
    frozen_folder: bool = False
    # The two observed leaves (or their joint absence) guard display
    # continuity only. Do not retain directory trees or infer completion.
    mirror_display_source: tuple[SystemFile | None, SystemFile | None] | None = field(
        default=None, compare=False, repr=False,
    )
    # Active scanner identity and parsed coverage at the last measured mirror child.
    stage_checkpoint: MirrorCheckpoint | None = field(
        default=None, compare=False, repr=False,
    )


class LiveTransferObservation(NamedTuple):
    """The validated raw counters and their owner before scan or retained credit."""

    status: TransferStatus
    file_id: str
    raw: _TransferState


class RetainedProgressEviction(Enum):
    NONE = "none"
    STOPPED = "stopped"
    COMPLETED = "completed"


def normalize_download_progress(percent_local: int | float | None) -> int | None:
    if percent_local is None:
        return None
    if type(percent_local) == float:
        # A fraction below 1.0 uses fractional units. An exact 1.0 is 1%.
        if percent_local < 1:
            return int(round(percent_local * 100))
        return int(round(percent_local))
    return int(percent_local)


def snapshot_matches_job(snapshot: _RecentLiveTransferSnapshot, job_id: int | None, job_type: str | None) -> bool:
    return snapshot.lftp_job_id == job_id and snapshot.lftp_job_type == job_type


def completed_snapshot_handoffs(
        completed: AbstractSet[str], retired_jobs: Mapping[str, tuple[int, str]] | None,
) -> dict[str, tuple[int, str] | None]:
    """Only omitted job evidence permits legacy eviction by file identity alone."""
    if retired_jobs is None:
        return dict.fromkeys(completed)
    return {file_id: identity for file_id in completed
            if (identity := completion_job_identity(retired_jobs.get(file_id))) is not None}


def select_recent_snapshot_key(
        eligible: Iterable[tuple[str, _RecentLiveTransferSnapshot]], exact_key: str,
        *, insertion_order: Callable[[str], int] | None = None,
) -> str | None:
    """Choose among already scoped, nonrevoked snapshots for the same job."""
    reset_key = None
    reset_rank = None
    newest_progress = None
    best_key = None
    best_rank = None
    tied = False
    for key, snapshot in eligible:
        timestamp = snapshot.updated_at_ns
        if snapshot.size_local == 0:
            rank = (timestamp, key == exact_key, -insertion_order(key) if insertion_order is not None else 0)
            if reset_rank is None or rank > reset_rank:
                reset_key, reset_rank = key, rank
            continue
        if newest_progress is None or timestamp > newest_progress:
            newest_progress = timestamp
        percent = normalize_download_progress(snapshot.percent_local)
        rank = (
            snapshot.size_local if type(snapshot.size_local) is int else -1,
            percent if percent is not None else -1,
            timestamp,
            key == exact_key,
        )
        if best_rank is None or rank > best_rank:
            best_rank, best_key, tied = rank, key, False
        elif rank == best_rank:
            tied = True
    # An explicit zero wins only if it is at least as recent as all progress.
    if reset_rank is not None and (newest_progress is None or reset_rank[0] >= newest_progress):
        return reset_key
    # An exact key wins equal progress and time. Equally ranked aliases alone
    # cannot identify the retained counter.
    return None if tied else best_key


def build_retained_transfer_state(
        size_local: int | None, size_remote: int | None, percent_local: int | float | None,
) -> _TransferState | None:
    if size_local is None:
        return None
    return _TransferState(size_local, size_remote, normalize_download_progress(percent_local), None, None)


def coalesce_resumed_progress(
        current: _TransferState, snapshot: _RecentLiveTransferSnapshot, *,
        remote_size: int | None, job_id: int | None, job_type: str | None, raw_mirror_bytes: int | None,
) -> tuple[_TransferState, RetainedProgressEviction]:
    if snapshot.size_local is None:
        return current, RetainedProgressEviction.NONE
    if not snapshot_matches_job(snapshot, job_id, job_type):
        return current, RetainedProgressEviction.STOPPED
    # A raw MIRROR zero must survive Final credit added to the rendered value.
    # A missing byte counter or positive bytes at 0% does not prove a reset.
    if raw_mirror_bytes == 0 or current.size_local == 0:
        return current, RetainedProgressEviction.STOPPED
    current_percent = normalize_download_progress(current.percent_local)
    size_caught_up = current.size_local is not None and current.size_local >= snapshot.size_local
    percent_caught_up = snapshot.percent_local is None or (
        current_percent is not None and current_percent >= snapshot.percent_local
    )
    if size_caught_up and percent_caught_up:
        return current, RetainedProgressEviction.STOPPED
    return _TransferState(
        current.size_local if size_caught_up else snapshot.size_local,
        remote_size if remote_size is not None else current.size_remote,
        current_percent if percent_caught_up else snapshot.percent_local,
        current.speed,
        current.eta,
    ), RetainedProgressEviction.NONE


def retained_progress_without_counters(
        snapshot: _RecentLiveTransferSnapshot, *, remote_size: int | None,
        final_proven: bool, authoritative_stopped_size: int | None, use_local_growth: bool,
) -> tuple[_TransferState | None, RetainedProgressEviction]:
    if final_proven:
        return None, RetainedProgressEviction.COMPLETED
    if authoritative_stopped_size == 0:
        return None, RetainedProgressEviction.STOPPED
    if use_local_growth and authoritative_stopped_size is not None and snapshot.size_local is not None \
            and authoritative_stopped_size > snapshot.size_local:
        # Let the current scan render this view while retaining the floor.
        return None, RetainedProgressEviction.NONE
    return (
        build_retained_transfer_state(snapshot.size_local, remote_size, snapshot.percent_local),
        RetainedProgressEviction.NONE,
    )
