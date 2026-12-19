"""Root transfer authority after status admission and scan-counter projection."""

from collections.abc import Callable
from enum import Enum, auto
from typing import NamedTuple

from model.transfer import TransferStatus
from model import ModelFile

from .recent_transfer_evidence import RecentTransferReuse
from .retained_transfer_progress import _TransferState, build_retained_transfer_state


class RootTransferAdmission(Enum):
    STOPPED_OBSERVED = auto()
    STOPPED_STATUS = auto()
    STOPPED_NO_STATUS = auto()
    RUNNING = auto()
    COUNTERLESS = auto()
    QUEUED = auto()
    STATUS_WITHOUT_OBSERVATION = auto()
    NO_STATUS = auto()


class RootTransferSelection(NamedTuple):
    state: ModelFile.State
    source: str
    current: _TransferState | None = None
    recent: _TransferState | None = None
    retained: _TransferState | None = None
    projected: _TransferState | None = None

    @property
    def displayed(self) -> _TransferState | None:
        return self.current or self.recent or self.retained


_SCAN_ONLY = RootTransferSelection(ModelFile.State.DEFAULT, "scan_only")


def admit_root_transfer(status: TransferStatus | None, projected: _TransferState | None, *,
                        explicitly_stopped: bool) -> RootTransferAdmission:
    if explicitly_stopped:
        if projected is not None:
            return RootTransferAdmission.STOPPED_OBSERVED
        return RootTransferAdmission.STOPPED_NO_STATUS if status is None else RootTransferAdmission.STOPPED_STATUS
    if status is None:
        return RootTransferAdmission.NO_STATUS
    if status.state == TransferStatus.State.QUEUED:
        return RootTransferAdmission.QUEUED
    if projected is None:
        return RootTransferAdmission.STATUS_WITHOUT_OBSERVATION
    if projected.size_local is None and projected.percent_local is None:
        return RootTransferAdmission.COUNTERLESS
    return RootTransferAdmission.RUNNING


def observed_stop(projected: _TransferState, remote_size: int | None) -> RootTransferSelection:
    return RootTransferSelection(
        ModelFile.State.DEFAULT, "retained_stopped_snapshot_from_live_status",
        retained=build_retained_transfer_state(projected.size_local, remote_size, projected.percent_local),
        projected=projected,
    )


def running_transfer(projected: _TransferState, coalesced: _TransferState) -> RootTransferSelection:
    source = "live_status" if projected == coalesced else "live_status_coalesced_with_retained_floor"
    return RootTransferSelection(ModelFile.State.DOWNLOADING, source, current=coalesced, projected=projected)


def counterless_transfer(projected: _TransferState, recent: RecentTransferReuse | None,
                         retained: _TransferState | None) -> RootTransferSelection:
    if recent is not None:
        # A confirmed newer row retains current authority across a trailing older poll.
        return RootTransferSelection(
            ModelFile.State.DOWNLOADING, "recent_live_snapshot_with_live_status",
            current=recent.transfer if recent.newer_job else None, recent=recent.transfer,
            retained=retained, projected=projected,
        )
    return RootTransferSelection(
        ModelFile.State.DOWNLOADING, "live_status_without_transfer_counters",
        current=projected, retained=retained, projected=projected,
    )


def _retained_poll_source(retained: _TransferState | None, *, stopped: bool) -> str:
    if retained is not None:
        return "retained_stopped_snapshot_without_live_progress"
    return "suppressed_stopped_live_status" if stopped else "live_status_without_transfer_state"


def status_without_observation(retained: _TransferState | None, *, stopped: bool) -> RootTransferSelection:
    return RootTransferSelection(
        ModelFile.State.DEFAULT if stopped else ModelFile.State.DOWNLOADING,
        _retained_poll_source(retained, stopped=stopped), retained=retained,
    )


def queued_transfer(retained: _TransferState | None, displayed: _TransferState | None) -> RootTransferSelection:
    return RootTransferSelection(
        ModelFile.State.QUEUED, _retained_poll_source(retained, stopped=False), retained=displayed,
    )


def transfer_without_status(recent: RecentTransferReuse | None) -> RootTransferSelection:
    if recent is None:
        return _SCAN_ONLY
    return RootTransferSelection(ModelFile.State.DOWNLOADING, "recent_live_snapshot", recent=recent.transfer)


def stopped_without_status(
        retained: Callable[[], _TransferState | None],
        handoff_recent: Callable[[], _TransferState | None],
        staged_scan: Callable[[], _TransferState | None],
) -> RootTransferSelection:
    """Resolve candidates in authority order; later reads can evict or promote state."""
    for read, source in ((retained, "retained_stopped_snapshot"),
                         (handoff_recent, "retained_recent_live_snapshot"),
                         (staged_scan, "derived_stopped_staging_scan")):
        transfer = read()
        if transfer is not None:
            return RootTransferSelection(ModelFile.State.DEFAULT, source, retained=transfer)
    return _SCAN_ONLY
