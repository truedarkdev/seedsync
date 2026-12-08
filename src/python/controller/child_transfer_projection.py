"""Child status precedence for one root's fixed LFTP observation."""

import os
from typing import Literal, NamedTuple

from lftp.job_status import LftpJobStatus
from model import ModelFile


_LiveSource = Literal["scan_only", "canonical_child_status", "canonical_child_queued_status", "live_status"]


class ChildLiveSelection(NamedTuple):
    status: LftpJobStatus | None
    raw_transfer: LftpJobStatus.TransferState | None
    source: _LiveSource

    @property
    def has_current_transfer(self) -> bool:
        return self.source in ("canonical_child_status", "live_status")


_NO_LIVE_TRANSFER = ChildLiveSelection(None, None, "scan_only")


class RootChildTransferIndex:
    """Materialize the first row for each exact path only when first needed."""

    def __init__(self, status: LftpJobStatus) -> None:
        self._status = status
        self._by_path: dict[str, LftpJobStatus.TransferState] | None = None

    def select(self, child_full_path: str) -> ChildLiveSelection:
        by_path = self._by_path
        if by_path is None:
            by_path = {}
            for path, state in self._status.get_active_file_transfer_states():
                by_path.setdefault(path, state)
            self._by_path = by_path
        if by_path:
            relative = "/".join(child_full_path.split(os.sep)[1:])
            if relative in by_path:
                return ChildLiveSelection(self._status, by_path[relative], "live_status")
        return _NO_LIVE_TRANSFER


def canonical_child_status_eligible(status: LftpJobStatus, *, root_has_status: bool) -> bool:
    return status.type in (LftpJobStatus.Type.PGET, LftpJobStatus.Type.GET) and (
        status.state == LftpJobStatus.State.RUNNING or
        (status.state == LftpJobStatus.State.QUEUED and not root_has_status)
    )


def select_child_live_status(
        canonical: LftpJobStatus | None, root: RootChildTransferIndex | None, child_full_path: str,
) -> ChildLiveSelection:
    if canonical is not None:
        if canonical.state == LftpJobStatus.State.RUNNING:
            return ChildLiveSelection(canonical, canonical.total_transfer_state, "canonical_child_status")
        return ChildLiveSelection(canonical, None, "canonical_child_queued_status")
    return root.select(child_full_path) if root is not None else _NO_LIVE_TRANSFER


class ChildRendering(NamedTuple):
    state: ModelFile.State
    source: str


def select_child_rendering(
        live: ChildLiveSelection, *, recent: bool, is_dir: bool, local_complete: bool,
        remote_present: bool, root_active: bool, root_has_status: bool, explicitly_stopped: bool,
) -> ChildRendering:
    source = "recent_live_snapshot" if recent else live.source
    if is_dir:
        return ChildRendering(ModelFile.State.DEFAULT, source)
    if live.has_current_transfer or recent:
        return ChildRendering(ModelFile.State.DOWNLOADING, source)
    if live.source == "canonical_child_queued_status":
        return ChildRendering(ModelFile.State.QUEUED, source)
    if local_complete:
        return ChildRendering(ModelFile.State.DOWNLOADED, source)
    if remote_present and root_active and not explicitly_stopped:
        return ChildRendering(ModelFile.State.QUEUED, "queued_by_root_state")
    if explicitly_stopped and root_has_status:
        source = "suppressed_stopped_live_status"
    return ChildRendering(ModelFile.State.DEFAULT, source)
