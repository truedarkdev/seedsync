"""Own a prepared Queue launch and classify its immediate submission."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from functools import partial
from queue import Queue
import time
from typing import TYPE_CHECKING, Callable, Iterable, Literal, NamedTuple, Protocol, TypedDict, cast
from contextlib import suppress

from common.exclude_patterns import ExactPathExclusion, parse_exclude_patterns, partition_transfer_exclusions

from lftp import Lftp
from transfer.observation import requires_census
from model.transfer import TransferJob

from . import executor_trace, stop_trace
from .child_resume import CensusRoots, child_census_matches
from .controller_persist import FolderIntentWrite
from .folder_write_lifecycle import FolderWriteResult
from .queue_admission import (
    QUEUE_ADMISSION_CHANGED, ChildQueueGuard, FolderQueueGuard, LftpQueueResult, QueuePublication,
    QueueStagingAuthority, QueueSubmission, StagingQueueGuard, invoke_queue,
)
from .queue_dispatch_registry import PendingQueueDispatch
from .queue_trace import queue_submission_fields, readiness_fields
from .startup_resume import FileResumePermission, FolderResumeProgress

if TYPE_CHECKING:
    from common import Context
    from model import ModelFile
    from system import SystemFile
    from transfer import RcloneTransferBackend

    from .command import Command
    from .command_reply import CommandReject
    from .lftp_operation_owner import LftpQueueEvents
    from .download_start_lifecycle import DownloadStartLifecycleEntry
    from .final_leaf_inventory import FinalLeafInventory
    from .model_builder import ModelBuilder
    from .queue_trace import QueueTrace
    from .queue_admission import QueueTransportAdmission
    from .queue_dispatch_registry import QueueDispatchRegistry
    from .queue_retry import DeferredQueueOwner, JoinedQueueHandoff
    from .queue_staging import QueueStagingLeaf
    from .startup_resume import FolderStageProof, SavedFolderSource


@dataclass(frozen=True)
class FolderQueueAuthority:
    source: SavedFolderSource
    path_pair_id: str | None
    edit: FolderIntentWrite
    exclusions: tuple[list[str], list[ExactPathExclusion]]
    check_staging: bool


@dataclass(frozen=True)
class ResumeMeasurement:
    authority: FolderQueueAuthority
    sequence: int
    roots: tuple[tuple[str, str, int, int], ...]
    stage: FolderStageProof

    def current(self, dispatch: PendingQueueDispatch) -> FolderResumeProgress | None:
        binding = self.authority.source
        identity = self.authority.edit.identity
        if (dispatch.folder_queue_authority is not self.authority or self.sequence != dispatch.operation_sequence
                or dispatch.stopped_source is not binding.source or identity is None):
            return None
        try:
            if binding.root_identities() != self.roots or not self.stage.is_current():
                return None
        except OSError:
            return None
        excluded = {item.relative_path for item in self.authority.exclusions[1]}
        return self.stage.progress(binding.source, identity[0], excluded, None, 0)


class QueueReservation(Enum):
    RESERVED = "reserved"
    RETRY_LOCAL = "local_scan_authority_changed_before_dispatch"
    WAIT_JOINED = "joined_scan_authority_changed_before_dispatch"
    REFUSED = "refused"
    ALREADY_REPLIED = "already_replied"


class QueueRollback(Protocol):
    def __call__(self, *, revoke_resume: bool, restore_start: bool) -> None: ...


class QueueLaunchOutcome(NamedTuple):
    submission: QueueSubmission
    failure: tuple[str, int] | None = None
    publication: QueuePublication | None = None


FOLDER_QUEUE_SUPERSEDED = ("Folder Queue was superseded; retry Queue", 409)
FOLDER_WRITE_FAILED = ("Folder restart intent could not be revoked", 503)


def exclude_staging_leaves(
        patterns: str | Iterable[str | ExactPathExclusion], leaves: tuple[QueueStagingLeaf, ...],
) -> list[str | ExactPathExclusion]:
    configured = parse_exclude_patterns(patterns) if isinstance(patterns, str) else patterns
    return [*configured, *(ExactPathExclusion(leaf.relative_path) for leaf in leaves)]


def source_identity(value: object) -> tuple[int, int] | None:
    if isinstance(value, tuple) and len(value) == 2 and type(value[0]) is int and type(value[1]) is int:
        return value[0], value[1]
    return None


QueueTraceRecord = Callable[[str, dict[str, object]], None]


class SubmitQueueOperation(Protocol):
    def __call__(self, action: Literal["queue"], send: Callable[[], object], file_id: str, sequence: int, /, *,
                 pending_dispatch: PendingQueueDispatch, diagnostic_admission_attempted: bool,
                 diagnostic_recorder: QueueTraceRecord | None) -> bool: ...


class QueueExclusions(Protocol):
    def __call__(
            self, file_id: str, is_dir: bool, flow_id: str | None = None, path_pair_id: str | None = None,
            local_root_proof: tuple[SystemFile, str, int] | None = None, startup_final: FinalLeafInventory | None = None,
    ) -> str | list[str | ExactPathExclusion]: ...


class ObserveQueueStop(Protocol):
    def __call__(self, reason: str, file_id: str, name: str, pair_id: str | None, is_dir: bool,
                 state: str | None, staging_path: str | None, stopped: bool, /) -> None: ...


def submit_queue(
        send: Callable[[], object], file_id: str, dispatch: PendingQueueDispatch | None,
        enqueue: SubmitQueueOperation, recorder: QueueTraceRecord | None = None,
) -> tuple[QueueSubmission, str | None]:
    if dispatch is not None:
        send = partial(enqueue, "queue", send, file_id, dispatch.operation_sequence,
                       pending_dispatch=dispatch, diagnostic_admission_attempted=True, diagnostic_recorder=recorder)
    return invoke_queue(send, asynchronous=dispatch is not None)


@dataclass(frozen=True)
class QueueTransport:
    backend: Lftp | RcloneTransferBackend
    asynchronous: bool
    enqueue: SubmitQueueOperation
    permission: Callable[[str, bool, tuple[int, int] | None], FileResumePermission]
    exclusions: QueueExclusions
    observe_stop: ObserveQueueStop
    context: Context
    trace: QueueTrace
    flow: Callable[[str, object], str | None]
    membership_trace: Callable[[str, int], QueueTraceRecord | None]

    def submission(self, send: Callable[[], object], file_id: str, dispatch: PendingQueueDispatch | None,
                   recorder: QueueTraceRecord | None = None) -> tuple[QueueSubmission, str | None]:
        return submit_queue(send, file_id, dispatch, self.enqueue, recorder)

    def capture_diagnostics(self, file_id: str, sequence: int, flow_id: str | None,
                            asynchronous: bool) -> tuple[str | None, QueueTraceRecord | None]:
        transport_flow_id = diagnostic_recorder = None
        if asynchronous:
            with suppress(Exception):
                if flow_id is not None and executor_trace.forward_queue_flow(self.trace.sink):
                    transport_flow_id = flow_id
            with suppress(Exception):
                diagnostic_recorder = self.membership_trace(file_id, sequence)
        return transport_flow_id, diagnostic_recorder

    def observe_submission(
            self, file_id: str, sequence: int | None, submission: QueueSubmission, *,
            exclusions: bool, stopped_marked: bool,
    ) -> None:
        self.trace.exclusion(
            file_id, "queue_dispatch", lambda: queue_submission_fields(submission, exclusions),
            flow_id=self.flow(file_id, sequence),
        )
        if submission in (QueueSubmission.ASYNC_SUBMITTED, QueueSubmission.EXECUTOR_UNAVAILABLE):
            sent = submission is QueueSubmission.ASYNC_SUBMITTED
            stop_trace.transition(self.context,
                file_id, source="queue", marker_before=stopped_marked, marker_after=stopped_marked,
                backend_outcome="pending" if sent else "rejected", marker_observed=stopped_marked,
                operation_sequence=sequence, rejection_reason="none" if sent else "executor_unavailable",
                message="transfer_stop_queue_backend_outcome",
            )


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
            self, pair_id: str | None, sequence: int, *, name: str | None = None,
            download_start: DownloadStartLifecycleEntry | None = None, staging_guard: StagingQueueGuard | None = None,
    ) -> PendingQueueDispatch:
        return PendingQueueDispatch(
            time.monotonic(), self.name if name is None else name, pair_id, self.is_dir, sequence,
            None if self.permission is FileResumePermission.SOURCE_BOUND else self.identity,
            queue_guard=staging_guard, download_start_before=download_start, requested_source=self.identity,
        )

    def bind(
            self, backend: Lftp | RcloneTransferBackend, exclusions: str | list[str | ExactPathExclusion] | None,
            trace_flow_id: str | None = None, diagnostic_recorder: Callable[[str, dict[str, object]], None] | None = None,
            check_authority: Callable[[], QueueStagingAuthority] | None = None, *, authority_refusal: str | None = None,
            dispatch: PendingQueueDispatch | None = None, resume_stage: FolderStageProof | None = None,
    ) -> Callable[[], object]:
        patterns = tuple(exclusions) if isinstance(exclusions, list) else exclusions
        gaps = ()
        if resume_stage is not None and self.is_dir and self.asynchronous and requires_census(backend):
            globs, exact = partition_transfer_exclusions(patterns)
            if not globs:
                excluded = {item.relative_path for item in exact}
                gaps = tuple(gap for gap in resume_stage.resume_gaps if gap.relative not in excluded)

        def send() -> object:
            if check_authority is not None and (authority := check_authority()) is not QueueStagingAuthority.CURRENT:
                message = authority_refusal or ("staging custody or controller authority changed; retry Queue"
                                                if authority is QueueStagingAuthority.CHANGED else "Controller is busy")
                return LftpQueueResult(False, False, refusal=message, staging_authority=authority)
            if gaps and (check_authority is None or not all(gap.prepare() for gap in gaps)):
                return LftpQueueResult(False, False, refusal=QUEUE_ADMISSION_CHANGED.message,
                                       staging_authority=QueueStagingAuthority.CHANGED)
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
            result = cast(object, backend.queue(self.name, self.is_dir, remote_base_dir_path=self.remote_path,
                                                local_base_dir_path=self.staging_path, **options))
            if dispatch is not None and isinstance(result, TransferJob):
                dispatch.job = result
            return result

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
        if census is not None and requires_census(backend):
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


@dataclass(frozen=True)
class QueueLaunch:
    command: Command
    file: ModelFile
    dispatch: PendingQueueDispatch
    submit_to_backend: Callable[[], tuple[QueueSubmission, str | None]]
    transfer: QueueTransfer
    stopped_marked: bool
    admission: QueueTransportAdmission
    exclude_patterns: str | Iterable[str | ExactPathExclusion]
    startup_final: FinalLeafInventory | None = None

    @property
    def trace_origin(self) -> str:
        return "auto_queue" if self.command.origin == "auto_queue" else "manual"

    def dispatch_trace(self) -> dict[str, object]:
        return readiness_fields(
            "dispatch_boundary", origin=self.trace_origin, dispatch_attempted=True,
            dispatch_mode="async" if self.transfer.asynchronous else "sync",
            operation_sequence_present=type(self.dispatch.operation_sequence) is int,
            explicit_stop=self.stopped_marked, exclusions_present=bool(self.exclude_patterns),
            **self.admission.collision.trace_fields(),
        )

    def reserve(self, dispatches: QueueDispatchRegistry, intents: DeferredQueueOwner, joined: JoinedQueueHandoff | None,
                fence: Callable[[Callable[[], bool]], bool] | None) -> QueueReservation:
        file_id = self.file.file_id
        if dispatches.reserve(file_id, self.dispatch, fence=fence):
            return QueueReservation.RESERVED
        if fence is not None and dispatches.can_reserve(file_id, self.dispatch):
            if joined is None:
                return QueueReservation.RETRY_LOCAL
            if intents.owns(joined.intent):
                return QueueReservation.WAIT_JOINED
        return (QueueReservation.ALREADY_REPLIED if joined is not None and joined.intent.failure_notified
                else QueueReservation.REFUSED)

    def reserve_for_dispatch(
            self, dispatches: QueueDispatchRegistry, intents: DeferredQueueOwner, joined: JoinedQueueHandoff | None,
            fence: Callable[[Callable[[], bool]], bool] | None, *,
            ingress: Queue[Command], wake: Callable[[], None], reject: CommandReject,
            trace_wait: Callable[[str], None],
    ) -> bool:
        reservation = self.reserve(dispatches, intents, joined, fence)
        if reservation is QueueReservation.RESERVED:
            return True
        if reservation is QueueReservation.REFUSED:
            reject(self.command, QUEUE_ADMISSION_CHANGED.message, QUEUE_ADMISSION_CHANGED.status, self.file)
        elif reservation is not QueueReservation.ALREADY_REPLIED:
            if reservation is QueueReservation.RETRY_LOCAL:
                ingress.put(self.command)
                wake()
            trace_wait(reservation.value)
        return False

    def measure_stopped_folder(self) -> None:
        """Read the selected prefix on the existing folder worker, outside shared locks."""
        dispatch = self.dispatch
        authority = dispatch.folder_queue_authority
        if (authority is None or authority.source.source is not dispatch.stopped_source
                or authority.edit.identity is None or authority.exclusions[0]):
            return
        measured = authority.source.verified_stage(authority.edit.identity)
        if measured is not None:
            dispatch.resume_proof = ResumeMeasurement(authority, dispatch.operation_sequence, *measured)

    def defer_for_restart(
            self, dispatches: QueueDispatchRegistry, binding: SavedFolderSource | None, digest: str | None,
            previous: tuple[str, str] | None, write: Callable[[FolderIntentWrite, Callable[[], bool] | None], bool],
            *, durable: bool,
    ) -> bool:
        """Bind restart custody and report whether an ordered write now owns the launch."""
        dispatch = self.dispatch
        file_id = self.file.file_id
        guard = dispatch.queue_guard
        guarded = isinstance(guard, StagingQueueGuard)
        if binding is None or binding.file_id != file_id or (guarded and not guard.plan.covers_source(binding.source, digest)):
            return False
        try:
            identity = binding.identity_for_current_roots(source_digest=digest)
        except (OSError, ValueError, TypeError):
            return False
        if identity is None or not dispatches.owns(file_id, dispatch):
            return False
        if guarded or previous == identity:
            dispatch.folder_resume_intent = identity
            if guarded and durable:
                dispatch.folder_restart_source = binding
            return False
        edit = FolderIntentWrite(file_id, identity)
        if not durable:
            if write(edit, None):
                dispatch.folder_resume_intent = identity
            return False
        dispatch.folder_queue_authority = FolderQueueAuthority(
            binding, self.file.path_pair_id, edit, partition_transfer_exclusions(self.exclude_patterns),
            self.transfer.asynchronous and self.file.path_pair_id is not None and not self.stopped_marked,
        )
        if write(edit, partial(dispatches.can_reserve, file_id, dispatch)):
            # A persistence reservation is a scoped fence, not a transfer receipt.
            dispatches.retire(file_id, dispatch)
            return True
        dispatch.folder_queue_authority = None
        return False

    def owns_restart_edit(self, receipt: FolderIntentWrite | None) -> bool:
        authority = self.dispatch.folder_queue_authority
        return authority is not None and receipt is authority.edit

    def settle_restart_write(self, dispatches: QueueDispatchRegistry, result: FolderWriteResult,
                             receipt: FolderIntentWrite | None, previous: tuple[str, str] | None,
                             ) -> tuple[str, int] | None:
        """Rejoin the exact written edit, or continue an unwritten launch without restart custody."""
        if result is FolderWriteResult.FAILED:
            return FOLDER_WRITE_FAILED
        file_id, dispatch = self.file.file_id, self.dispatch
        written = result is FolderWriteResult.JOINED and self.owns_restart_edit(receipt)
        unwritten = result is FolderWriteResult.UNWRITTEN and receipt is None and dispatch.folder_queue_authority is not None
        if (not (written or unwritten) or dispatch.submission_started
                or not dispatches.reserve(file_id, dispatch, resumed_at=time.monotonic())):
            return FOLDER_QUEUE_SUPERSEDED
        if receipt is not None:
            dispatch.joined_folder_write = receipt, previous
            dispatch.folder_resume_intent = receipt.identity
        if self.transfer.asynchronous:
            # This durable write still has a worker-side admission check. The
            # executor accepting a task does not mean the transfer was admitted.
            dispatch.queue_guard = FolderQueueGuard(
                self.command, self.file, self.stopped_marked, self.admission.new_lifecycle,
            )
        return None

    def settle(
            self, dispatches: QueueDispatchRegistry, local_source: Callable[[], SystemFile | None], *,
            rollback: QueueRollback, retire: Callable[[str], object], reject: CommandReject,
            observe: Callable[[QueueSubmission], None], publish: Callable[[QueuePublication], None],
            acknowledge: Callable[[], None],
    ) -> None:
        outcome = self.submit(dispatches, local_source, rollback=rollback, retire=retire)
        if outcome is None:
            reject(self.command, QUEUE_ADMISSION_CHANGED.message, QUEUE_ADMISSION_CHANGED.status, self.file)
            return
        observe(outcome.submission)
        if outcome.failure is not None:
            reject(self.command, *outcome.failure, self.file)
            return
        if outcome.publication is not None:
            publish(outcome.publication)
        retire("queue_dispatched")
        if outcome.publication is not None:
            acknowledge()

    def submit(
            self, dispatches: QueueDispatchRegistry, local_source: Callable[[], SystemFile | None], *,
            rollback: QueueRollback, retire: Callable[[str], object],
    ) -> QueueLaunchOutcome | None:
        """Bind progress, then settle the immediate result of one authorized submission."""
        if not dispatches.begin_submission(self.file.file_id, self.dispatch):
            return None
        if (resume := self.admission.folder_resume_progress) is not None:
            dispatch = self.dispatch
            dispatch.startup_folder_recovery = True
            globs, exact = partition_transfer_exclusions(self.exclude_patterns)
            if not globs:
                excluded = {entry.relative_path for entry in exact}
                final = self.startup_final
                dispatch.startup_folder_progress = resume.stage.progress(
                    resume.request.source.source, resume.request.saved_identity[0], excluded, local_source(),
                    final.byte_count if final is not None and excluded == set(final.paths) else 0,
                )
        submission, error = self.submit_to_backend()
        if submission.submitted:
            publication = None if self.dispatch.queue_guard is not None else QueuePublication(
                self.command, self.file, self.stopped_marked, self.admission.new_lifecycle,
            )
            return QueueLaunchOutcome(submission, publication=publication)

        executor_closed = submission is QueueSubmission.EXECUTOR_UNAVAILABLE
        if not executor_closed:
            retire(submission.retirement_reason)
        rollback(revoke_resume=submission.revokes_resume(self.dispatch.queue_guard), restore_start=not executor_closed)
        if executor_closed:
            retire(submission.retirement_reason)
        return QueueLaunchOutcome(submission, failure=submission.failure_response(error))

def queue_final_inventory(
        builder: ModelBuilder, file_id: str, proof: tuple[SystemFile, str, int] | None, *, remote_ready: bool,
) -> FinalLeafInventory:
    """Use the admitted folder's own scan while other roots are still pending."""
    if proof is not None and proof[0] is not builder.get_local_source_root(file_id):
        proof = None
    _, session, generation = proof or (None, None, None)
    return builder.get_trusted_final_leaf_inventory(
        file_id, local_scan_session=session, local_scan_generation=generation,
        remote_path_pair_ready=remote_ready,
    )


def transfer_exclusions(
        file_id: str, is_dir: bool, configured_patterns: str, *, builder: ModelBuilder, remote_ready: bool,
        trace: QueueTrace, flow_id: str | None = None, local_root_proof: tuple[SystemFile, str, int] | None = None,
        startup_final: FinalLeafInventory | None = None,
) -> str | list[str | ExactPathExclusion]:
    patterns = parse_exclude_patterns(configured_patterns)
    if not is_dir:
        trace.exclusion_serialization(
            file_id, flow_id, configured=bool(patterns), candidates=False, count=0, skipped=False,
        )
        return configured_patterns
    trusted_patterns: list[ExactPathExclusion] = []
    inventory = startup_final if startup_final is not None else queue_final_inventory(
        builder, file_id, local_root_proof, remote_ready=remote_ready,
    )
    trusted_paths = inventory.paths
    serialization_skipped = False
    for relative_path in trusted_paths:
        try:
            exact_path = ExactPathExclusion(relative_path)
        except (TypeError, ValueError):
            # A Linux filename can contain control characters which neither
            # transport can safely encode in its command grammar.  Keep
            # user globs and redownload that uncertain leaf instead.
            serialization_skipped = True
            continue
        if exact_path not in trusted_patterns:
            trusted_patterns.append(exact_path)
    trace.exclusion_serialization(
        file_id, flow_id, configured=bool(patterns), candidates=bool(trusted_paths),
        count=len(trusted_patterns), skipped=serialization_skipped,
    )
    return [*patterns, *trusted_patterns] if trusted_patterns else configured_patterns
