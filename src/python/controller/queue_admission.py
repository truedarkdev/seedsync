"""Choose, guard and submit a Queue attempt from admitted evidence."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum, auto
from typing import TYPE_CHECKING, Callable, Literal, NamedTuple, TypedDict

from common.exclude_patterns import ExactPathExclusion
from lftp import Lftp, LftpError
from transfer import RcloneTransferBackend, RcloneTransferError

from .startup_resume import FileResumePermission

if TYPE_CHECKING:
    from model import ModelFile
    from system import SystemFile

    from .command import Command
    from .model_builder import ModelBuilder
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


class _QueueOptions(TypedDict, total=False):
    exclude_patterns: str | list[str | ExactPathExclusion]
    allow_resume: bool
    expected_size: int
    allow_legacy_get_resume: bool
    trace_flow_id: str
    diagnostic_recorder: Callable[[str, dict[str, object]], None]


def bind_queue_transport(
        backend: Lftp | RcloneTransferBackend, name: str, is_dir: bool,
        remote_path: str | None, staging_path: str | None, exclusions: str | list[str | ExactPathExclusion] | None, *,
        asynchronous: bool, source_identity: tuple[int, int] | None, permission: FileResumePermission,
        trace_flow_id: str | None = None, diagnostic_recorder: Callable[[str, dict[str, object]], None] | None = None,
        check_parked: Callable[[], QueueStagingAuthority] | None = None,
        check_staged: Callable[[], QueueStagingAuthority] | None = None,
) -> Callable[[], object]:
    """Bind one selected transfer. Check current custody only when its send runs."""
    patterns = tuple(exclusions) if isinstance(exclusions, list) else exclusions

    def send() -> object:
        if check_parked is not None and (authority := check_parked()) is not QueueStagingAuthority.CURRENT:
            return LftpQueueResult(False, False, refusal="Folder Queue authority changed", staging_authority=authority)
        if check_staged is not None and (authority := check_staged()) is not QueueStagingAuthority.CURRENT:
            message = ("staging custody or controller authority changed; retry Queue"
                       if authority is QueueStagingAuthority.CHANGED else "Controller is busy")
            return LftpQueueResult(False, False, refusal=message, staging_authority=authority)
        options: _QueueOptions = {}
        if patterns:
            options["exclude_patterns"] = patterns if isinstance(patterns, str) else list(patterns)
        if asynchronous:
            if not is_dir:
                options["allow_resume"] = permission is FileResumePermission.SOURCE_BOUND
                if source_identity is not None:
                    options["expected_size"] = source_identity[0]
                if permission is FileResumePermission.LEGACY_GET:
                    options["allow_legacy_get_resume"] = True
            if trace_flow_id is not None:
                options["trace_flow_id"] = trace_flow_id
            if diagnostic_recorder is not None:
                options["diagnostic_recorder"] = diagnostic_recorder
        return backend.queue(name, is_dir, remote_base_dir_path=remote_path, local_base_dir_path=staging_path, **options)

    return send


class QueueRoute(Enum):
    ALREADY_ACCEPTED = auto()
    REMOTE_MISSING = auto()
    REMOTE_EMPTY = auto()
    NEEDS_SCAN = auto()
    NESTED_DIRECTORY = auto()
    COLLISION_PREFLIGHT = auto()


class QueueCollisionObservation(NamedTuple):
    state: Literal["unknown", "present", "absent"] = "unknown"
    unresolved: bool = False
    terminalizable: bool = False
    verified_file_id: str | None = None


def observe_queue_collision(file_id: str, builder: ModelBuilder) -> QueueCollisionObservation:
    """Capture the collision verdict and its exact model identity."""
    unresolved = False
    try:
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


def plan_queue(
        *, already_active: bool, already_dispatched: bool, stop_boundary: bool, retry_after_ambiguity: bool,
        remote_available: bool, remote_transferable: bool, is_dir: bool, root_directory: bool, directory_ready: bool,
) -> QueueRoute:
    if already_dispatched or (already_active and not stop_boundary and not retry_after_ambiguity):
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
