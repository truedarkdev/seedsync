"""Choose and dispatch one Stop before native settlement owns its result."""

from __future__ import annotations

from enum import Enum
import os
from typing import Callable

from model import ModelFile


class StopRoute(Enum):
    DEFERRED_QUEUE = "deferred_queue_cancel"
    SAVED_STARTUP = "saved_startup_queue_cancel"
    PENDING_COMPLETION = "pending_completion_cancel"
    TRANSFER = "lftp_kill"
    NOT_ACTIVE = "File '{}' is not Queued or Downloading"
    NOT_STOPPABLE = "File '{}' could not be stopped"
    DELETE_PENDING = "Local deletion is still pending; Stop was rejected"


def plan_stop(
        file: ModelFile, *, pending_dispatch: bool, deferred_queue: bool,
        pending_completion: bool, retry_stopped: bool, active_scan_ready: bool,
        deletion_pending: Callable[[], bool], idle_proven: Callable[[], bool],
) -> StopRoute:
    if deferred_queue and not pending_dispatch:
        return StopRoute.DEFERRED_QUEUE
    if pending_completion:
        if deletion_pending():
            return StopRoute.DELETE_PENDING
        if not pending_dispatch and idle_proven():
            return StopRoute.PENDING_COMPLETION
    if pending_dispatch or pending_completion or retry_stopped:
        return StopRoute.TRANSFER
    if file.state not in (ModelFile.State.DOWNLOADING, ModelFile.State.QUEUED):
        return StopRoute.NOT_ACTIVE
    return StopRoute.TRANSFER if file.is_stoppable or active_scan_ready else StopRoute.NOT_STOPPABLE


def idle_stop_confirmed(census: object, epoch: int, idle_authoritative: bool) -> bool:
    return (isinstance(census, tuple) and len(census) == 5 and census[0] == () and
            census[1] is True and census[2] is True and census[3] == epoch and idle_authoritative is True)


def paired_stop_paths(relative_path: str, remote_root: str, staging_root: str) -> tuple[str, str]:
    # Native PGET names the temporary file in STATUS. Match its directory
    # locally and the exact remote path to keep sibling jobs outside this Stop.
    return "/".join((remote_root.rstrip("/"), relative_path)), os.path.join(
        staging_root, *relative_path.split("/")[:-1],
    )


class StopDispatch(Enum):
    PENDING = ("pending", "none", None, None)
    INLINE = ("success", "none", None, None)
    EXECUTOR_UNAVAILABLE = ("rejected", "executor_unavailable", "Transfer backend is shutting down", 503)
    BACKEND_REJECTED = ("rejected", "backend_rejected", StopRoute.NOT_STOPPABLE.value, 409)
    BACKEND_ERROR = ("error", "backend_error", "Transfer backend error: {}", 500)


def dispatch_stop(
        kill: Callable[[], object], submit: Callable[[Callable[[], object]], bool] | None = None,
) -> StopDispatch:
    if submit is not None:
        return StopDispatch.PENDING if submit(kill) else StopDispatch.EXECUTOR_UNAVAILABLE
    return StopDispatch.INLINE if kill() else StopDispatch.BACKEND_REJECTED
