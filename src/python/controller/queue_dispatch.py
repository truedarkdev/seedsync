"""Own a prepared Queue launch and classify its immediate submission."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum, auto
from functools import partial
import time
from typing import TYPE_CHECKING, Callable, Iterable, TypedDict

from common.exclude_patterns import ExactPathExclusion, parse_exclude_patterns, partition_transfer_exclusions

from .queue_admission import LftpQueueResult, QueueStagingAuthority, QueueSubmission, StagingQueueGuard, invoke_queue
from .queue_dispatch_registry import PendingQueueDispatch
from .queue_retry import StagingQueueScanWait
from .startup_resume import FileResumePermission, FolderResumeProgress

if TYPE_CHECKING:
    from model import ModelFile
    from lftp import Lftp
    from system import SystemFile
    from transfer import RcloneTransferBackend

    from .command import Command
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
    pending_completion: bool
    stop_boundary: bool
    local_root_proven: bool
    collision: QueueCollisionObservation
    deferred_intent: DeferredQueueIntent | None

    def starts_lifecycle(self, file: ModelFile) -> bool:
        return self.folder_resume_progress is None and (
            self.pending_completion or self.stop_boundary or file.state not in (
                file.State.QUEUED, file.State.DOWNLOADING,
            )
        )


@dataclass(frozen=True)
class FolderQueueAuthority:
    source: SavedFolderSource
    path_pair_id: str | None
    source_digest: str
    exclusions: tuple[list[str], list[ExactPathExclusion]]
    check_staging: bool


StagingPlan = tuple["QueueStagingLeaf", ...] | StagingQueueScanWait | None


def recheck_staging_plan(plan: StagingPlan, previous: StagingQueueScanWait | None) -> StagingPlan:
    if previous is None:
        return plan
    if isinstance(plan, StagingQueueScanWait):
        return previous if plan.leaves == previous.leaves and plan.source is previous.source else None
    return plan if plan == previous.leaves else None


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
