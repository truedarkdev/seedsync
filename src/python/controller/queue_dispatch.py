"""Own a prepared Queue launch and classify its immediate submission."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum, auto
from functools import partial
import time
from typing import TYPE_CHECKING, Callable, Iterable, Literal, NamedTuple, TypedDict

from common.exclude_patterns import ExactPathExclusion, parse_exclude_patterns, partition_transfer_exclusions

from lftp import Lftp

from .child_resume import CensusRoots, child_census_matches
from .queue_admission import ChildQueueGuard, LftpQueueResult, QueueStagingAuthority, QueueSubmission, StagingQueueGuard, invoke_queue
from .queue_dispatch_registry import PendingQueueDispatch
from .queue_retry import StagingQueueScanWait
from .startup_resume import FileResumePermission, FolderResumeProgress

if TYPE_CHECKING:
    from model import ModelFile
    from system import SystemFile
    from transfer import RcloneTransferBackend

    from .command import Command
    from .lftp_operation_owner import LftpQueueEvents
    from .download_start_lifecycle import DownloadStartLifecycleEntry
    from .final_leaf_inventory import FinalLeafInventory
    from .queue_admission import QueueCollisionObservation
    from .queue_dispatch_registry import QueueDispatchRegistry
    from .queue_retry import DeferredQueueIntent
    from .queue_staging import QueueStagingLeaf
    from .startup_resume import SavedFolderProof, SavedFolderSource


@dataclass(frozen=True)
class QueueTransportAdmission:
    folder_resume_progress: SavedFolderProof | None
    new_lifecycle: bool
    local_root_proven: bool
    collision: QueueCollisionObservation
    deferred_intent: DeferredQueueIntent | None

    def staging_plan(self, *, eligible: bool, read: Callable[[bool], StagingPlan]) -> StagingPlan:
        intent = self.deferred_intent
        previous = intent.staging_scan_wait if intent is not None else None
        if not eligible:
            return QueueStageRoute.REFUSED if previous is not None else QueueStageRoute.UNGUARDED
        result = read(intent is None or previous is not None)
        if previous is None:
            return result
        plan = result.plan if isinstance(result, StagingQueueScanWait) else result
        if not isinstance(plan, QueueStagingPlan) or plan.leaves != previous.plan.leaves or \
                not previous.plan.covers_source(plan.source, plan.fingerprint):
            return QueueStageRoute.REFUSED
        return QueueStageRoute.WAITING if isinstance(result, StagingQueueScanWait) else result


@dataclass(frozen=True)
class FolderQueueAuthority:
    source: SavedFolderSource
    path_pair_id: str | None
    source_digest: str
    exclusions: tuple[list[str], list[ExactPathExclusion]]
    check_staging: bool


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
    WAITING = auto()


StagingPlan = QueueStagingPlan | StagingQueueScanWait | QueueStageRoute


def staging_wait_floor(proof: tuple[SystemFile, str, int] | None, floor: tuple[str, int] | None,
                       *, census_current: bool, can_wait: bool) -> tuple[str, int] | Literal[QueueStageRoute.REFUSED] | None:
    """Return no wait when Local proof and the native census agree."""
    if proof is not None and census_current:
        return None
    if proof is not None:
        floor = proof[1:]
    return floor if can_wait and floor is not None else QueueStageRoute.REFUSED


def exclude_staging_leaves(
        patterns: str | Iterable[str | ExactPathExclusion], leaves: tuple[QueueStagingLeaf, ...],
) -> list[str | ExactPathExclusion]:
    configured = parse_exclude_patterns(patterns) if isinstance(patterns, str) else patterns
    return [*configured, *(ExactPathExclusion(leaf.relative_path) for leaf in leaves)]


def source_identity(value: object) -> tuple[int, int] | None:
    if isinstance(value, tuple) and len(value) == 2 and type(value[0]) is int and type(value[1]) is int:
        return value[0], value[1]
    return None


class _QueueOptions(TypedDict, total=False):
    exclude_patterns: str | list[str | ExactPathExclusion]
    allow_resume: bool
    expected_size: int
    allow_legacy_get_resume: bool
    trace_flow_id: str
    diagnostic_recorder: Callable[[str, dict[str, object]], None]


@dataclass(frozen=True)
class QueueTransfer:
    name: str
    is_dir: bool
    remote_path: str | None
    staging_path: str | None
    identity: tuple[int, int] | None
    permission: FileResumePermission
    asynchronous: bool

    def pending(
            self, file: ModelFile, sequence: int, download_start: DownloadStartLifecycleEntry | None,
            staging_guard: StagingQueueGuard | None,
    ) -> PendingQueueDispatch:
        return PendingQueueDispatch(
            time.monotonic(), file.full_path, file.path_pair_id, self.is_dir, sequence,
            None if self.permission is FileResumePermission.SOURCE_BOUND else self.identity,
            queue_guard=staging_guard, download_start_before=download_start,
        )

    def bind(
            self, backend: Lftp | RcloneTransferBackend, exclusions: str | list[str | ExactPathExclusion] | None,
            trace_flow_id: str | None = None, diagnostic_recorder: Callable[[str, dict[str, object]], None] | None = None,
            check_parked: Callable[[], QueueStagingAuthority] | None = None,
            check_staged: Callable[[], QueueStagingAuthority] | None = None,
    ) -> Callable[[], object]:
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
            if self.asynchronous:
                if not self.is_dir:
                    options["allow_resume"] = self.permission is FileResumePermission.SOURCE_BOUND
                    if self.identity is not None:
                        options["expected_size"] = self.identity[0]
                    if self.permission is FileResumePermission.LEGACY_GET:
                        options["allow_legacy_get_resume"] = True
                if trace_flow_id is not None:
                    options["trace_flow_id"] = trace_flow_id
                if diagnostic_recorder is not None:
                    options["diagnostic_recorder"] = diagnostic_recorder
            return backend.queue(self.name, self.is_dir, remote_base_dir_path=self.remote_path,
                                 local_base_dir_path=self.staging_path, **options)

        return send


def bind_queue_worker(
        backend: Lftp | RcloneTransferBackend, operation: Callable[[], object],
        dispatch: PendingQueueDispatch | None, read_roots: Callable[[], CensusRoots],
        events: LftpQueueEvents | None, record_start: Callable[[], None],
        child_current: Callable[[PendingQueueDispatch, ChildQueueGuard], bool],
) -> Callable[[], LftpQueueResult]:
    """Bind the submitted child scope, then check it on the same PTY turn as the send."""
    guard = dispatch.queue_guard if dispatch is not None else None
    census = None
    if dispatch is not None and dispatch.child_source is not None:
        try:
            census = (read_roots(), dispatch.name, dispatch.path_pair_id)
        except Exception:
            pass

    def send() -> LftpQueueResult:
        cleared = False
        if census is not None and isinstance(backend, Lftp):
            try:
                statuses, healthy, complete = backend._status_with_private_census()
                cleared = healthy is True and complete is True and child_census_matches(statuses, *census) == []
            except Exception:
                pass
        if isinstance(guard, ChildQueueGuard):
            if not cleared:
                return LftpQueueResult(False, False, refusal=(
                    "a complete transfer census did not exclude this child and its ancestors"
                ))
            if dispatch is None or not child_current(dispatch, guard):
                return LftpQueueResult(False, False, refusal="the child Queue was superseded or its authority expired")
        result = operation()
        if isinstance(result, LftpQueueResult):
            return result
        # The next PTY command can overwrite this flag.
        return LftpQueueResult(result, getattr(backend, "last_command_timed_out", False) is True, cleared)

    def queue_operation() -> LftpQueueResult:
        if events is not None:
            events.worker_started()
        record_start()
        try:
            result = send()
        except BaseException as exc:
            if events is not None:
                events.worker_terminal("error", exc)
            raise
        if events is not None:
            events.worker_terminal("returned")
        return result

    return queue_operation


class QueueReservation(Enum):
    RESERVED = auto()
    WAIT = auto()
    SUPERSEDED = auto()


@dataclass(frozen=True)
class QueueLaunch:
    command: Command
    file: ModelFile
    dispatch: PendingQueueDispatch
    invoke: Callable[[], object]
    asynchronous: bool
    stopped_marked: bool
    new_lifecycle: bool
    folder_resume_progress: SavedFolderProof | None
    collision: QueueCollisionObservation
    exclude_patterns: str | Iterable[str | ExactPathExclusion]
    startup_final: FinalLeafInventory | None = None

    @property
    def trace_origin(self) -> str:
        return "auto_queue" if self.command.origin == "auto_queue" else "manual"

    def dispatch_trace(self) -> dict[str, object]:
        return {
            "schema": "queue_readiness.v1",
            "phase": "dispatch_boundary",
            "origin": self.trace_origin,
            "dispatch_attempted": True,
            "dispatch_mode": "async" if self.asynchronous else "sync",
            "operation_sequence_present": type(self.dispatch.operation_sequence) is int,
            "explicit_stop": self.stopped_marked,
            **self.collision.trace_fields(),
            "exclusions_present": bool(self.exclude_patterns),
        }

    def reserve(
            self, dispatches: QueueDispatchRegistry,
            fence: Callable[[Callable[[], bool]], bool] | None = None,
    ) -> QueueReservation:
        """Install this launch at its exact revision, inside the supplied scan fence."""
        file_id, dispatch = self.file.file_id, self.dispatch
        if fence is None:
            return (QueueReservation.RESERVED if dispatches.reserve(file_id, dispatch)
                    else QueueReservation.SUPERSEDED)
        if not dispatches.can_reserve(file_id, dispatch):
            return QueueReservation.SUPERSEDED
        if fence(partial(dispatches.reserve, file_id, dispatch)) and dispatches.owns(file_id, dispatch):
            return QueueReservation.RESERVED
        return QueueReservation.WAIT if dispatches.can_reserve(file_id, dispatch) else QueueReservation.SUPERSEDED

    def submit(
            self, dispatches: QueueDispatchRegistry, local_source: Callable[[], SystemFile | None],
    ) -> tuple[QueueSubmission, str | None] | None:
        """Bind saved progress before the backend can observe the pending dispatch."""
        if not dispatches.begin_submission(self.file.file_id, self.dispatch):
            return None
        if (resume := self.folder_resume_progress) is not None:
            dispatch = self.dispatch
            dispatch.startup_folder_recovery = True
            globs, exact = partition_transfer_exclusions(self.exclude_patterns)
            if not globs:
                excluded = {entry.relative_path for entry in exact}
                stage_bytes = sum(size for path, size in resume.stage.bytes_by_path if path not in excluded)
                final = self.startup_final
                dispatch.startup_folder_progress = FolderResumeProgress(
                    resume.request.source.source, resume.request.saved_identity[0], stage_bytes, local_source(),
                    final.byte_count if final is not None and excluded == set(final.paths) else 0,
                )
        return invoke_queue(self.invoke, asynchronous=self.asynchronous)
