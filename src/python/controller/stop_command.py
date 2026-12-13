"""Choose and dispatch one Stop before native settlement owns its result."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
import os
from typing import Callable, Literal

from lftp import LftpError, LftpJobStatusParserError
from model import ModelFile
from transfer import RcloneTransferError


class StopRoute(Enum):
    DEFERRED_QUEUE = "deferred_queue_cancel"
    SAVED_STARTUP = "saved_startup_queue_cancel"
    PENDING_COMPLETION = "pending_completion_cancel"
    TRANSFER = "lftp_kill"


class StopRefusal(Enum):
    NOT_ACTIVE = "File '{}' is not Queued or Downloading"
    NOT_STOPPABLE = "File '{}' could not be stopped"
    DELETE_PENDING = "Local deletion is still pending; Stop was rejected"


def plan_stop(
        file: ModelFile, *, pending_dispatch: bool, deferred_queue: bool,
        pending_completion: bool, retry_stopped: bool, active_scan_ready: bool,
        deletion_pending: Callable[[], bool], idle_proven: Callable[[], bool], saved_startup: Callable[[], bool],
) -> StopRoute | StopRefusal:
    if deferred_queue and not pending_dispatch:
        return StopRoute.DEFERRED_QUEUE
    if pending_completion:
        if deletion_pending():
            return StopRefusal.DELETE_PENDING
        return StopRoute.PENDING_COMPLETION if not pending_dispatch and idle_proven() else StopRoute.TRANSFER
    if pending_dispatch:
        return StopRoute.TRANSFER
    if file.is_dir and file.state != ModelFile.State.DOWNLOADING and saved_startup():
        return StopRefusal.DELETE_PENDING if deletion_pending() else StopRoute.SAVED_STARTUP
    if retry_stopped:
        return StopRoute.TRANSFER
    if file.state not in (ModelFile.State.DOWNLOADING, ModelFile.State.QUEUED):
        return StopRefusal.NOT_ACTIVE
    return StopRoute.TRANSFER if file.is_stoppable or active_scan_ready else StopRefusal.NOT_STOPPABLE


def idle_stop_confirmed(census: object, epoch: int, idle_authoritative: bool) -> bool:
    return (isinstance(census, tuple) and len(census) == 5 and census[0] == () and
            census[1] is True and census[2] is True and census[3] == epoch and idle_authoritative is True)


def paired_stop_paths(relative_path: str, remote_root: str, staging_root: str) -> tuple[str, str]:
    # Native PGET names the temporary file in STATUS. Match its directory
    # locally and the exact remote path to keep sibling jobs outside this Stop.
    return "/".join((remote_root.rstrip("/"), relative_path)), os.path.join(
        staging_root, *relative_path.split("/")[:-1],
    )


@dataclass(frozen=True)
class StopDispatch:
    outcome: Literal["pending", "success", "rejected", "error"]
    reason: Literal["none", "executor_unavailable", "backend_rejected", "backend_error"] = "none"
    error: str | None = None
    status: int = 0


def dispatch_stop(
        invoke: Callable[[], object], *, asynchronous: bool, filename: str,
) -> StopDispatch:
    """Classify the selected inline kill or executor admission."""
    try:
        accepted = bool(invoke())
    except (LftpError, LftpJobStatusParserError, RcloneTransferError) as error:
        return StopDispatch("error", "backend_error", f"Transfer backend error: {error}", 500)
    if accepted:
        return StopDispatch("pending" if asynchronous else "success")
    if asynchronous:
        return StopDispatch("rejected", "executor_unavailable", "Transfer backend is shutting down", 503)
    return StopDispatch("rejected", "backend_rejected", StopRefusal.NOT_STOPPABLE.value.format(filename), 409)
