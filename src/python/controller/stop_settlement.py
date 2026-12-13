"""Own one Stop result and the transfer evidence required to settle it."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timedelta
import os
from typing import TYPE_CHECKING, Mapping, Optional, Protocol, Sequence

from lftp import LftpJobStatus
from model import ModelFile

if TYPE_CHECKING:
    from .download_start_lifecycle import DownloadStartLifecycleEntry
    from .queue_dispatch_registry import PendingQueueDispatch


class StopCallback(Protocol):
    def on_success(self) -> None: ...

    def on_failure(self, error: str, error_code: int = 400) -> None: ...


@dataclass(frozen=True)
class StopAdmission:
    """The exact state displaced when a Stop takes ownership of its target."""

    marker_before: bool
    folder_resume: Optional[tuple[str, tuple[str, str]]] = None
    dispatch: Optional[PendingQueueDispatch] = None
    download_start: Optional[DownloadStartLifecycleEntry] = None
    predecessor_sequence: int | None = None
    durable_folder_stop: bool = False

    def completed_rollback(
            self, intents: Mapping[str, tuple[str, str]], *, backend_outcome: str,
            predecessor_failed: bool,
    ) -> StopAdmission:
        folder = self.folder_resume
        if predecessor_failed:
            return replace(self, dispatch=None, folder_resume=None)
        if folder is not None and (backend_outcome != "rejected" or folder[0] in intents):
            return replace(self, folder_resume=None)
        return self


@dataclass
class StopSettlement:
    # An empty list still owns an unfinished Stop. None marks a consumed result.
    callbacks: Optional[list[StopCallback]]
    admission: StopAdmission = StopAdmission(False)
    remote_path: Optional[str] = None
    pair_id: Optional[str] = None
    is_dir: bool = False
    pending_completion: bool = False
    deadline: Optional[float] = None
    epoch: Optional[int] = None
    waiting: bool = False
    refresh_generation: Optional[int] = None
    lifecycle_epoch: int = 0

    @staticmethod
    def admit_callbacks(callbacks: Sequence[StopCallback],
                        existing: Optional[StopSettlement]) -> tuple[list[StopCallback] | None, list[StopCallback]]:
        """Join an existing Stop or identify the callback owner of a new one."""
        count = len(existing.callbacks or ()) if existing is not None else 0
        available = max(0, 8 - count)
        accepted, rejected = list(callbacks[:available]), list(callbacks[available:])
        if existing is None:
            return accepted, rejected
        if existing.callbacks is not None:
            existing.callbacks.extend(accepted)
        return None, rejected

    def take_callbacks(self) -> Optional[list[StopCallback]]:
        callbacks, self.callbacks = self.callbacks, None
        return callbacks

    def begin_observing(self, epoch: int, now: float) -> None:
        self.waiting = True
        self.deadline = now + 30.0
        self.epoch = epoch

    def expired(self, now: float) -> bool:
        return self.deadline is not None and now >= self.deadline

    def observation_retry_at(self, next_poll_at: Optional[datetime], poll_inflight: bool,
                             retry_seconds: object, now: datetime) -> Optional[datetime]:
        # A submitted poll must be promptly consumed even if its native
        # worker has already returned. A retry applies only after consumption.
        if next_poll_at is not None or poll_inflight:
            return next_poll_at
        if not isinstance(retry_seconds, (int, float)) or retry_seconds <= 0:
            retry_seconds = 1
        return now + timedelta(seconds=retry_seconds)


@dataclass(frozen=True)
class StopCensus:
    """A full transfer inventory bound to one configured set of path pairs."""

    _rows: tuple[tuple[str, str, LftpJobStatus.Type], ...]
    _pair_ids: frozenset[str]

    @classmethod
    def bind(cls, rows: tuple, roots: dict[str, tuple[object, object]]) -> Optional[StopCensus]:
        remote_roots: dict[str, str] = {}
        for pair_id, (remote_root, _) in roots.items():
            if not isinstance(remote_root, str) or not os.path.isabs(remote_root):
                return None
            remote_roots[pair_id] = os.path.normpath(remote_root)
        bound: dict[tuple[str, str], LftpJobStatus.Type] = {}
        for row in rows:
            if len(row) != 7:
                return None
            file_id, pair_id, remote, local, job_type, state, _correlation = row
            if job_type not in (LftpJobStatus.Type.GET, LftpJobStatus.Type.PGET, LftpJobStatus.Type.MIRROR) or \
                    state not in (LftpJobStatus.State.RUNNING, LftpJobStatus.State.QUEUED) or \
                    not isinstance(pair_id, str) or pair_id not in roots or \
                    not isinstance(remote, str) or not isinstance(local, str) or \
                    not os.path.isabs(remote) or not os.path.isabs(local):
                return None
            path = os.path.normpath(remote)
            local_path = os.path.normpath(local)
            stage = roots[pair_id][1]
            if not isinstance(stage, str) or not os.path.isabs(stage):
                return None
            stage = os.path.normpath(stage)
            try:
                matching_pairs = [
                    candidate for candidate, remote_root in remote_roots.items()
                    if os.path.commonpath((path, remote_root)) == remote_root
                ]
                if matching_pairs != [pair_id] or os.path.commonpath((local_path, stage)) != stage:
                    return None
                relative = os.path.relpath(path, remote_roots[pair_id])
            except ValueError:
                return None
            identity = pair_id, path
            if file_id != ModelFile.build_file_id(relative, pair_id) or identity in bound:
                return None
            bound[identity] = job_type
        return cls(tuple((pair_id, path, job_type) for (pair_id, path), job_type in bound.items()), frozenset(roots))

    def proves_absence(self, target: StopSettlement) -> bool:
        if target.pair_id not in self._pair_ids or not target.remote_path or not os.path.isabs(target.remote_path):
            return False
        path = os.path.normpath(target.remote_path)
        for pair_id, active, job_type in self._rows:
            if pair_id != target.pair_id:
                continue
            try:
                overlap = os.path.commonpath((path, active))
            except ValueError:
                return False
            if path == active or (job_type == LftpJobStatus.Type.MIRROR and overlap == active) or \
                    (target.is_dir and overlap == path):
                return False
        return True
