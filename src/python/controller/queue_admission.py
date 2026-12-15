"""Choose, guard and submit a Queue attempt from admitted evidence."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum, auto
from typing import TYPE_CHECKING, Callable, Literal, NamedTuple

from lftp import LftpError
from transfer import RcloneTransferError

from .queue_retry import DeferredQueueIntent, DeferredQueueRetirement, DeferredQueueWaiter, StagingQueueScanWait

if TYPE_CHECKING:
    from model import ModelFile
    from system import SystemFile

    from .command import Command
    from .model_builder import ModelBuilder
    from .placement_boundary import ChildPublicationBoundary
    from .queue_collision import QueueCollisionCheck
    from .queue_dispatch_registry import QueueDispatchRegistry
    from .queue_retry import DeferredQueueOwner
    from .queue_staging import QueueStagingLeaf
    from .startup_resume import SavedFolderProof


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
    plan: QueueStagingPlan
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


class QueueRouteRefusal(NamedTuple):
    reason: str
    message: str
    status: int
    transport_reason: str | None = None


STAGING_PLAN_UNAVAILABLE = QueueRouteRefusal(
    "staging_plan_unavailable", "Current staging custody is unavailable; Queue was rejected", 409,
)


class QueueRoute(Enum):
    ALREADY_ACCEPTED = "already_accepted"
    NEEDS_SCAN = "needs_scan"
    COLLISION_PREFLIGHT = "collision_preflight"
    STAGING_CHANGED = "staging_changed"
    REMOTE_MISSING = QueueRouteRefusal(
        "remote_unavailable", "File '{}' does not exist remotely", 404, "remote_unavailable",
    )
    REMOTE_EMPTY = QueueRouteRefusal(
        "remote_content_unavailable", "File '{}' has no transferable remote content", 409, "remote_has_no_transferable_content",
    )
    NESTED_DIRECTORY = QueueRouteRefusal(
        "directory_root_invalid", "Queue supports directory roots only; queue the containing directory", 409,
    )

    @property
    def refusal(self) -> QueueRouteRefusal | None:
        return self.value if isinstance(self.value, QueueRouteRefusal) else None


@dataclass(frozen=True)
class QueueOwnership:
    already_active: bool
    already_dispatched: bool
    stop_boundary: bool
    retry_after_ambiguity: bool

    def plan(self, file: ModelFile, read_directory: Callable[[], tuple[bool, bool]]) -> tuple[QueueRoute, bool | None]:
        if self.already_dispatched or (self.already_active and not self.stop_boundary and not self.retry_after_ambiguity):
            return QueueRoute.ALREADY_ACCEPTED, None
        if file.remote_size is None:
            return QueueRoute.REMOTE_MISSING, None
        if not file.remote_has_transferable_content:
            return QueueRoute.REMOTE_EMPTY, None
        if not file.is_dir:
            return QueueRoute.COLLISION_PREFLIGHT, False
        ready, local_proven = read_directory()
        if not ready:
            return QueueRoute.NEEDS_SCAN, local_proven
        return (QueueRoute.COLLISION_PREFLIGHT if file.full_path == file.name else QueueRoute.NESTED_DIRECTORY,
                local_proven)

    def starts_lifecycle(self, *, saved_folder_resume: bool) -> bool:
        return not saved_folder_resume and (self.stop_boundary or not self.already_active)


class QueueCollisionObservation(NamedTuple):
    state: Literal["unknown", "present", "absent"] = "unknown"
    unresolved: bool = False
    terminalizable: bool = False
    verified_file_id: str | None = None

    def trace_fields(self, *, unknown_is_null: bool = False) -> dict[str, object]:
        known = not unknown_is_null or self.state != "unknown"
        return {"collision_observation": self.state,
                "collision_unresolved": self.unresolved if known else None,
                "collision_terminalizable": self.terminalizable if known else None}


@dataclass(frozen=True)
class QueueTransportAdmission:
    folder_resume_progress: SavedFolderProof | None
    new_lifecycle: bool
    local_root_proven: bool
    collision: QueueCollisionObservation


@dataclass(frozen=True)
class QueuePreflightHold:
    outcome: Literal["deferred", "rejected"]
    reason: str
    details: dict[str, object]


@dataclass(frozen=True)
class QueueAdmission:
    """One Queue turn: coalesce the carrier, select a route, then consume physical preflight evidence."""

    intent: DeferredQueueIntent | None
    ownership: QueueOwnership
    route: QueueRoute
    local_proof: bool | None
    collision: QueueCollisionObservation

    @staticmethod
    def coalesce(command: Command, file_id: str, intent: DeferredQueueIntent | None, dispatches: QueueDispatchRegistry, *,
                 stop_boundary: bool) -> DeferredQueueWaiter:
        if stop_boundary:
            dispatches.detach(file_id)
        return intent.join_waiter(command, promote_manual=True) if intent is not None else DeferredQueueWaiter.OWNER

    @classmethod
    def select(cls, file: ModelFile, intent: DeferredQueueIntent | None, ownership: QueueOwnership, *, saved_folder: bool,
               read_directory: Callable[[], tuple[bool, bool]], read_collision: Callable[[], QueueCollisionObservation],
               ) -> QueueAdmission:
        if intent is not None and intent.staging_scan_wait is not None:
            collision = read_collision()
        else:
            collision = (QueueCollisionObservation("absent", verified_file_id=file.file_id)
                         if saved_folder else QueueCollisionObservation())
        route, local_proof = ownership.plan(file, read_directory)
        return cls(intent, ownership, route, local_proof, collision)

    @property
    def staging_owner(self) -> DeferredQueueIntent | None:
        return self.intent if self.intent is not None and self.intent.staging_scan_wait is not None else None

    @property
    def collision_intent(self) -> DeferredQueueIntent | None:
        return None if self.staging_owner is not None else self.intent

    def route_after_stage_check(self, active_comparison: Callable[[], bool]) -> QueueRoute:
        if self.staging_owner is not None and (self.route is not QueueRoute.COLLISION_PREFLIGHT
                or self.ownership.stop_boundary or self.collision.state != "absent" or active_comparison()):
            return QueueRoute.STAGING_CHANGED
        return self.route

    @staticmethod
    def defer_scan(
            intents: DeferredQueueOwner, command: Command, file: ModelFile, intent: DeferredQueueIntent | None = None, *,
            stopped: bool = False, stage_wait: StagingQueueScanWait | None = None, timeout: float = 0,
    ) -> DeferredQueueIntent:
        if intent is not None:
            return intent
        intent = DeferredQueueIntent(command, file.file_id, file.path_pair_id, stage_wait,
                                     phase="initial_rescan", stop_marker_at_defer=stopped)
        if stage_wait is not None:
            intent.accept_scan_request("initial_rescan", timeout, hard_at=command.queue_deadline_monotonic)
        intents.retain(intent)
        return intent

    def complete_preflight(
            self, result: QueueCollisionCheck, command: Command, file_id: str, intents: DeferredQueueOwner,
            saved_folder: SavedFolderProof | None, *, claim_present: bool, comparison_present: bool,
            retire: Callable[[DeferredQueueIntent | None, str], DeferredQueueRetirement],
    ) -> tuple[QueueTransportAdmission, DeferredQueueIntent | None] | QueuePreflightHold:
        outcome, reason, intent, observed_collision = (
            result if isinstance(result, tuple) and len(result) == 4 else ("reject", "collision_authority_unknown", None, None)
        )
        observed = isinstance(observed_collision, QueueCollisionObservation)
        collision = observed_collision if observed else self.collision
        owned_intent = isinstance(intent, DeferredQueueIntent) and intent.file_id == file_id
        if outcome == "deferred" and owned_intent:
            intents.retain(intent)
            return QueuePreflightHold("deferred", reason, collision.trace_fields(unknown_is_null=True))
        if not (outcome == "clear" and (intent is None or owned_intent) and observed
                and collision.verified_file_id == file_id and collision.state == "absent" and not collision.unresolved):
            owner = intents.for_command(command, file_id)
            phase = intent.phase if isinstance(intent, DeferredQueueIntent) else None
            attempts = intent.scoped_rescan_attempts if isinstance(intent, DeferredQueueIntent) else None
            reason = reason if outcome == "reject" else "collision_authority_unknown"
            settled = retire(owner, reason) is DeferredQueueRetirement.RETIRED
            return QueuePreflightHold("rejected", reason, {
                **collision.trace_fields(unknown_is_null=True),
                "intent_was_present": owner is not None,
                "intent_phase": phase if phase in ("initial_rescan", "rescan", "collision") else "none",
                "intent_scoped_rescan_attempts": attempts if type(attempts) is int and 0 <= attempts <= 1_000_000 else None,
                "collision_claim_present": claim_present,
                "collision_future_present": comparison_present,
                "intent_settlement_succeeded": settled,
                "intent_retired": owner is not None and settled,
            })
        return QueueTransportAdmission(
            saved_folder, self.ownership.starts_lifecycle(saved_folder_resume=saved_folder is not None),
            bool(self.local_proof), collision,
        ), self.staging_owner or intent


class QueueStagingPlan(NamedTuple):
    source: SystemFile
    leaves: tuple[QueueStagingLeaf, ...]
    fingerprint: str | None

    def covers_source(self, source: SystemFile | None, fingerprint: str | None) -> bool:
        return source is not None and (source is self.source or
                                       self.fingerprint is not None and self.fingerprint == fingerprint)


class QueueStageRoute(Enum):
    UNGUARDED = auto()
    REFUSED = auto()


StagingPlan = QueueStagingPlan | StagingQueueScanWait | QueueStageRoute


def plan_queue_staging(
        intent: DeferredQueueIntent | None, command: Command, file: ModelFile, *, native_pair: bool, stopped: bool,
        read: Callable[[bool], StagingPlan],
) -> StagingPlan | None:
    """Keep a Stage wait only when renewed authority describes the same owned inventory."""
    previous = intent.staging_scan_wait if intent is not None else None
    if not (native_pair and file.is_dir and command.origin == "manual" and not stopped):
        return QueueStageRoute.REFUSED if previous is not None else QueueStageRoute.UNGUARDED
    result = read(intent is None or previous is not None)
    if previous is None:
        return result
    plan = result.plan if isinstance(result, StagingQueueScanWait) else result
    if not isinstance(plan, QueueStagingPlan) or plan.leaves != previous.plan.leaves or \
            not previous.plan.covers_source(plan.source, plan.fingerprint):
        return QueueStageRoute.REFUSED
    return None if isinstance(result, StagingQueueScanWait) else result


def staging_wait_floor(proof: tuple[SystemFile, str, int] | None, floor: tuple[str, int] | None,
                       *, census_current: bool, can_wait: bool) -> tuple[str, int] | Literal[QueueStageRoute.REFUSED] | None:
    """Return no wait when Local proof and the native census agree."""
    if proof is not None and census_current:
        return None
    if proof is not None:
        floor = proof[1:]
    return floor if can_wait and floor is not None else QueueStageRoute.REFUSED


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
