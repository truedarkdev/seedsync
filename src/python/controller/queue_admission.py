"""Choose, guard and submit a Queue attempt from admitted evidence."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum, auto
import time
from typing import TYPE_CHECKING, Callable, Literal, NamedTuple

from lftp import LftpError
from transfer import RcloneTransferError

if TYPE_CHECKING:
    from model import ModelFile
    from system import SystemFile

    from .command import Command
    from .model_builder import ModelBuilder
    from .queue_dispatch_registry import PendingQueueDispatch
    from .queue_staging import QueueStagingLeaf
    from .placement_boundary import ChildPublicationBoundary


@dataclass(frozen=True)
class _QueueGuard:
    command: Command
    file: ModelFile
    stopped_marked: bool
    new_lifecycle: bool


@dataclass(frozen=True)
class ChildQueueGuard(_QueueGuard):
    boundary: ChildPublicationBoundary
    target = "child"


@dataclass(frozen=True)
class StagingQueueGuard(_QueueGuard):
    leaves: tuple[QueueStagingLeaf, ...]
    remote_root: SystemFile | None
    refresh_generation: int
    deadline: float | None
    final_path: str | None
    target = "folder"


QueueGuard = ChildQueueGuard | StagingQueueGuard


class QueueStagingAuthority(Enum):
    CURRENT = "current"
    CHANGED = "changed"
    WORK_LOCK_BUSY = "work_lock_busy"
    SCAN_PENDING = "scan_pending"
    EXPIRED = "expired"


@dataclass(frozen=True)
class LftpQueueResult:
    """Backend result paired with the prompt outcome from the same PTY command."""

    result: object
    command_prompt_timed_out: bool
    child_pre_census_clear: bool = False
    refusal: str | None = None
    staging_authority: QueueStagingAuthority | None = None


class QueueRoute(Enum):
    ALREADY_ACCEPTED = auto()
    REMOTE_MISSING = auto()
    REMOTE_EMPTY = auto()
    NEEDS_SCAN = auto()
    NESTED_DIRECTORY = auto()
    COLLISION_PREFLIGHT = auto()

    @property
    def refusal(self) -> QueueRouteRefusal | None:
        return _QUEUE_ROUTE_REFUSALS.get(self)


class QueueRouteRefusal(NamedTuple):
    reason: str
    message: str
    status: int
    transport_reason: str | None = None


_QUEUE_ROUTE_REFUSALS = {
    QueueRoute.REMOTE_MISSING: QueueRouteRefusal(
        "remote_unavailable", "File '{}' does not exist remotely", 404, "remote_unavailable",
    ),
    QueueRoute.REMOTE_EMPTY: QueueRouteRefusal(
        "remote_content_unavailable", "File '{}' has no transferable remote content", 409, "remote_has_no_transferable_content",
    ),
    QueueRoute.NESTED_DIRECTORY: QueueRouteRefusal(
        "directory_root_invalid", "Queue supports directory roots only; queue the containing directory", 409,
    ),
}


@dataclass(frozen=True)
class QueueOwnership:
    already_active: bool
    already_dispatched: bool
    stop_boundary: bool
    retry_after_ambiguity: bool

    @classmethod
    def capture(cls, file: ModelFile, pending: PendingQueueDispatch | None, *, recovering: bool,
                stop_boundary: bool, pending_completion: bool, pending_timeout: float) -> QueueOwnership:
        active = not pending_completion and file.state in (file.State.QUEUED, file.State.DOWNLOADING)
        retry = not recovering and pending is not None and time.monotonic() - pending.accepted_at_monotonic >= pending_timeout
        return cls(active, (recovering and not stop_boundary) or (pending is not None and not retry), stop_boundary, retry)

    def plan(self, *, remote_available: bool, remote_transferable: bool,
             is_dir: bool, root_directory: bool, directory_ready: bool) -> QueueRoute:
        if self.already_dispatched or (self.already_active and not self.stop_boundary and not self.retry_after_ambiguity):
            return QueueRoute.ALREADY_ACCEPTED
        if not remote_available:
            return QueueRoute.REMOTE_MISSING
        if not remote_transferable:
            return QueueRoute.REMOTE_EMPTY
        if is_dir:
            if not directory_ready:
                return QueueRoute.NEEDS_SCAN
            if not root_directory:
                return QueueRoute.NESTED_DIRECTORY
        return QueueRoute.COLLISION_PREFLIGHT

    def starts_lifecycle(self, *, saved_folder_resume: bool) -> bool:
        return not saved_folder_resume and (self.stop_boundary or not self.already_active)


class QueueCollisionObservation(NamedTuple):
    state: Literal["unknown", "present", "absent"] = "unknown"
    unresolved: bool = False
    terminalizable: bool = False
    verified_file_id: str | None = None


def observe_queue_collision(
        file_id: str, builder: ModelBuilder, *, name: str | None = None, pair_id: str | None = None,
) -> QueueCollisionObservation:
    """Capture the collision verdict and its exact model identity."""
    unresolved = False
    try:
        if name is not None and "/" in name:
            child = builder.has_staging_collision_child(name, pair_id)
            if type(child) is not bool:
                return QueueCollisionObservation()
            return QueueCollisionObservation("present" if child else "absent", child, child, file_id)
        raw_unresolved = builder.has_unresolved_staging_collision(file_id)
        unresolved = bool(raw_unresolved)
        terminalizable_ids = builder.get_terminalizable_staging_collision_file_ids()
        terminalizable = file_id in terminalizable_ids
    except Exception:
        return QueueCollisionObservation(unresolved=unresolved)
    return QueueCollisionObservation(
        "present" if unresolved else "absent", unresolved, terminalizable,
        file_id if type(raw_unresolved) is bool and isinstance(terminalizable_ids, (set, frozenset)) else None,
    )


class QueueSubmission(Enum):
    ASYNC_SUBMITTED = auto()
    EXECUTOR_UNAVAILABLE = auto()
    ASYNC_ERROR = auto()
    INLINE_SUBMITTED = auto()
    INLINE_REJECTED = auto()
    INLINE_ERROR = auto()

    @property
    def asynchronous(self) -> bool:
        return self in (self.ASYNC_SUBMITTED, self.EXECUTOR_UNAVAILABLE, self.ASYNC_ERROR)

    @property
    def submitted(self) -> bool:
        return self in (self.ASYNC_SUBMITTED, self.INLINE_SUBMITTED)

    @classmethod
    def error_for(cls, asynchronous: bool) -> QueueSubmission:
        return cls.ASYNC_ERROR if asynchronous else cls.INLINE_ERROR

    def failure_response(self, backend_error: str | None) -> tuple[str, int]:
        if self is self.EXECUTOR_UNAVAILABLE:
            return "Transfer backend is shutting down", 503
        if self is self.INLINE_REJECTED:
            backend_error = "Transfer backend rejected queue request"
        return f"Transfer backend error: {backend_error}", 500

    @property
    def retirement_reason(self) -> str:
        return "backend_shutting_down" if self is self.EXECUTOR_UNAVAILABLE else "backend_error"

    def revokes_resume(self, guard: QueueGuard | None) -> bool:
        return self is self.INLINE_REJECTED or (
            self is self.EXECUTOR_UNAVAILABLE and not isinstance(guard, StagingQueueGuard)
        )


def invoke_queue(
        invoke: Callable[[], object], *, asynchronous: bool,
) -> tuple[QueueSubmission, str | None]:
    """Classify one selected call without predicting the later transport outcome."""
    try:
        if asynchronous:
            return (QueueSubmission.ASYNC_SUBMITTED if invoke() else QueueSubmission.EXECUTOR_UNAVAILABLE), None
        return (QueueSubmission.INLINE_REJECTED if invoke() is False else QueueSubmission.INLINE_SUBMITTED), None
    except (LftpError, RcloneTransferError) as error:
        return QueueSubmission.error_for(asynchronous), str(error)
