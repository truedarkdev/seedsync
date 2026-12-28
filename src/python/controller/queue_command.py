"""Own the selected Queue command's routes before native reservation."""

from __future__ import annotations

from collections.abc import Mapping
from contextlib import suppress
from functools import partial
import os
from dataclasses import dataclass
from typing import TYPE_CHECKING, Callable, Protocol

from lftp import LftpError
from system import SystemFile

from .queue_admission import (
    QUEUE_ADMISSION_CHANGED, STAGING_PLAN_UNAVAILABLE, QueueCollisionObservation, QueueOwnership, QueuePublication,
    QueueRoute, QueueRouteRefusal, QueueStageRoute, QueueStagingAuthority, QueueSubmission, QueueStagingPlan, QueueTransportAdmission, StagingQueueGuard,
    observe_queue_collision, plan_queue_staging,
)
from .command_reply import CommandRecorder, CommandReject, CommandReply
from .queue_dispatch import QueueTransfer, exclude_staging_leaves
from .queue_dispatch_registry import PendingFinalFolderQueue
from .queue_retry import DeferredQueueIntent, DeferredQueueRetirement, DeferredQueueWaiter, StagingQueueScanWait
from .queue_trace import dispatch_fields, readiness_fields
from .startup_resume import FileResumePermission

if TYPE_CHECKING:
    from logging import Logger

    from common.exclude_patterns import ExactPathExclusion
    from common.path_pair import PathPair
    from model import ModelFile

    from .collision_work import CollisionWork, QueueClaimBinding
    from .command import Command
    from .model_builder import ModelBuilder
    from .download_start_lifecycle import DownloadStartLifecycleEntry
    from .queue_admission import StagingPlan
    from .queue_collision import QueueCollisionCheck
    from .queue_dispatch_registry import PendingQueueDispatch, QueueDispatchRegistry
    from .queue_retry import DeferredQueueOwner, JoinedQueueHandoff
    from .queue_retry_scheduler import QueueRetryScheduler
    from .queue_trace import QueueTrace
    from .command_reply import CallbackObservation
    from .startup_resume import SavedFolderProof


def transfer_relative_path(file: ModelFile) -> str:
    """Bind the model hierarchy to a safe pair-relative transfer path."""
    path = file.full_path
    if not isinstance(path, str) or not path or os.path.isabs(path) or os.path.splitdrive(path)[0]:
        raise LftpError("Model file path must be relative")
    parts = path.replace("\\", "/").split("/")
    if any(not part or part in (".", "..") for part in parts):
        raise LftpError("Model file path must be a safe relative path")
    return "/".join(parts)


class SubmissionObservation(Protocol):
    def __call__(self, submission: QueueSubmission) -> None: ...


class AcceptedQueueReply(Protocol):
    def __call__(self, command: Command, file: ModelFile, mode: str | None = None, **details: bool) -> None: ...


class RetireQueueIntent(Protocol):
    def __call__(self, intent: DeferredQueueIntent | None, reason: str, *, reply: bool = False,
                 bound_claim: QueueClaimBinding | None = None) -> DeferredQueueRetirement: ...


@dataclass(frozen=True)
class QueueDirectoryEvidence:
    """Keep the physical missing-root check lazy until the selected route needs it."""

    current: Callable[[], bool]
    reconciled: Callable[[], bool]
    missing: Callable[[], bool]
    request: Callable[[DeferredQueueIntent], bool]
    wait_details: Callable[[], dict[str, object]]
    blocked: Callable[[], bool] | None = None
    awaiting_scan: bool = False

    def read(self, origin: str) -> tuple[bool, bool]:
        if self.awaiting_scan:
            return False, False
        proven = self.current()
        if origin == "auto_queue" or proven or self.reconciled():
            return True, proven
        proven = origin == "manual" and self.missing()
        return proven, proven


@dataclass(frozen=True)
class QueueTarget:
    relative_path: str
    pair: PathPair | None
    stage: str | None
    stopped: bool
    asynchronous: bool
    native: bool


@dataclass(frozen=True)
class QueueStageEvidence:
    target: Callable[[DeferredQueueIntent | None], QueueTarget | None]
    inspect: Callable[[bool], StagingPlan]
    timeout: Callable[[], float]


@dataclass(frozen=True)
class IdempotentQueue(QueuePublication):
    ownership: QueueOwnership

    def acknowledge(self, turn: QueueCommand, publish: Callable[[QueuePublication], None],
                    reply: AcceptedQueueReply) -> None:
        publish(self)
        owned = self.ownership
        turn.no_transport("accepted", "already_active" if owned.already_active else "pending")
        reply(self.command, self.file, "idempotent_noop", already_active=owned.already_active,
              already_dispatched=owned.already_dispatched, stopped_marked=self.stopped_marked)


@dataclass(frozen=True)
class AdmittedQueueLaunch:
    command: Command
    file: ModelFile
    target: QueueTarget
    transport: QueueTransportAdmission
    staging: QueueStagingPlan | None
    operation_sequence: int

    def bind_authority(
            self, staging_guard: object, dispatch: PendingQueueDispatch, *,
            saved_folder: Callable[[ModelFile, PendingQueueDispatch, SavedFolderProof], QueueStagingAuthority],
            staging: Callable[[str, PendingQueueDispatch, StagingQueueGuard, str | None, str], QueueStagingAuthority],
            folder: Callable[[PendingQueueDispatch], QueueStagingAuthority],
    ) -> tuple[Callable[[], QueueStagingAuthority] | None, str | None]:
        saved = self.transport.folder_resume_progress
        if self.target.asynchronous and saved is not None:
            return partial(saved_folder, self.file, dispatch, saved), None
        if isinstance(staging_guard, StagingQueueGuard):
            return partial(staging, self.file.file_id, dispatch, staging_guard, self.target.stage, self.target.relative_path), None
        if self.file.is_dir:
            return partial(folder, dispatch), "Folder Queue authority changed"
        return None, None

    def prepare(
            self, refresh: int,
            source_identity: tuple[int, int] | None, permission: FileResumePermission,
            download_start: DownloadStartLifecycleEntry | None, exclusions: str | list[str | ExactPathExclusion],
            selected_source: Callable[[], tuple[SystemFile | None, str | None]],
    ) -> tuple[QueueTransfer, PendingQueueDispatch, str | list[str | ExactPathExclusion]]:
        command, file, target, stage_plan = self.command, self.file, self.target, self.staging
        pair = target.pair
        guard = None
        if stage_plan is not None:
            assert pair is not None
            guard = StagingQueueGuard(command, file, target.stopped, self.transport.new_lifecycle, stage_plan,
                                      refresh, command.queue_deadline_monotonic, pair.local_path)
            exclusions = exclude_staging_leaves(exclusions, stage_plan.leaves)
        transfer = QueueTransfer(target.relative_path, file.is_dir, pair.remote_path if pair is not None else None,
                                 target.stage, source_identity, permission, target.asynchronous)
        dispatch = transfer.pending(file.path_pair_id, self.operation_sequence, name=file.full_path,
                                    download_start=download_start, staging_guard=guard)
        # A pending Queue is not in itself proof of a zero starting point.
        # Bind the display baseline to a new, untouched remote root only.
        if (command.origin in ("manual", "auto_queue") and self.transport.new_lifecycle
                and not target.stopped and permission is FileResumePermission.NONE and stage_plan is None
                and file.parent is None and file.state == file.State.DEFAULT and not file.local_present
                and not file.current_child_active and not file.explicitly_stopped
                and not file.transferred_size and not file.download_progress and not file.display_transferred_size):
            dispatch.fresh_queue_size = file.remote_size
        if target.native and file.is_dir and file.full_path == file.name:
            source, digest = (stage_plan.source, stage_plan.fingerprint) if stage_plan is not None else selected_source()
            if isinstance(source, SystemFile):
                dispatch.final_folder = PendingFinalFolderQueue(source, digest, refresh)
        return transfer, dispatch, exclusions


class QueueCommand:
    def __init__(
            self, command: Command, file: ModelFile, intents: DeferredQueueOwner,
            dispatches: QueueDispatchRegistry, trace: QueueTrace, joined: JoinedQueueHandoff | None = None,
            *, lifecycle_epochs: Mapping[str, int] | None = None,
    ) -> None:
        self.command, self.file = command, file
        self.intents, self.dispatches, self.trace = intents, dispatches, trace
        self.joined = joined
        self._file_id = file.file_id
        self._revision = dispatches.sequence(self._file_id)
        self._epochs = lifecycle_epochs if lifecycle_epochs is not None else {}
        self._lifecycle = self._epochs.get(self._file_id, 0)

    def _current(self) -> bool:
        return (self.file.file_id == self._file_id and self.dispatches.sequence(self._file_id) == self._revision
                and self._epochs.get(self._file_id, 0) == self._lifecycle)

    def _superseded(self, intent: DeferredQueueIntent | None) -> QueueRouteRefusal | None:
        joined = self.joined.intent if self.joined is not None else None
        for owner in (intent, joined):
            if owner is not None and owner.command is self.command and (owner.failure_notified or owner.stop_requested):
                return None
        return QUEUE_ADMISSION_CHANGED

    @property
    def origin(self) -> str:
        return "auto_queue" if self.command.origin == "auto_queue" else "manual"

    def decision(self, outcome: str, reason: str, **details: object) -> None:
        self.trace.decision(self.file.file_id, self.origin, outcome, reason, **details)

    def no_transport(self, result: str, acknowledgement: str, reason: str | None = None) -> None:
        self.trace.exclusion(self.file.file_id, "queue_dispatch", lambda: dispatch_fields(
            "idempotent_noop" if result == "accepted" else "not_dispatched", "not_applicable",
            acknowledgement, result, reason=reason,
        ))

    def decline(self, refusal: QueueRouteRefusal, retire: RetireQueueIntent) -> QueueRouteRefusal:
        retire(self.intents.for_command(self.command, self.file.file_id), refusal.reason)
        if refusal.transport_reason is not None:
            self.no_transport("rejected", "not_applicable", refusal.transport_reason)
        return refusal

    def receive(
            self, retries: QueueRetryScheduler, reject: CommandReject, *,
            startup_proof: Callable[[], SavedFolderProof | None],
            conflict: Callable[[ModelFile], tuple[str, int] | None],
    ) -> tuple[DeferredQueueIntent | None, bool, SavedFolderProof | None] | None:
        if self.joined is not None:
            intent, allow_local_root_proof = self.joined
            if retries.scan_handoff(intent, self.file, allow_recoverable_local_root_proof=allow_local_root_proof) is None:
                return None
            self.intents.resume_collision(intent)
        saved = None
        if self.command.origin == "startup_recovery":
            saved = startup_proof()
            if saved is None:
                return None
        if failure := conflict(self.file):
            reject(self.command, *failure, self.file)
            return None
        intent = self.intents.get(self.file.file_id)
        stopped = self.stopped(intent, retries.stopped, retries.retire, reject, logger=retries.logger,
                               rejected_waiter=retries.notify_failure)
        return (intent, stopped, saved) if stopped is not None else None

    def target(
            self, intent: DeferredQueueIntent | None, retries: QueueRetryScheduler, reject: CommandReject,
            pair: PathPair | None, stage: str | None, *, asynchronous: bool, native: bool,
            submission: SubmissionObservation, observe_stop: Callable[[bool], None],
    ) -> QueueTarget | None:
        try:
            path = transfer_relative_path(self.file)
        except LftpError as error:
            failed = QueueSubmission.error_for(asynchronous)
            retries.retire(intent, failed.retirement_reason)
            submission(failed)
            reject(self.command, *failed.failure_response(str(error)), self.file)
            return None
        stopped = self.stopped(intent, retries.stopped, retries.retire, reject, logger=retries.logger,
                               final=True, rejected_waiter=retries.notify_failure)
        if stopped is None:
            return None
        observe_stop(stopped)
        return QueueTarget(path, pair, stage, stopped, asynchronous, native)

    def stopped(
            self, intent: DeferredQueueIntent | None, read: Callable[[str, str | None], bool],
            retire: RetireQueueIntent, reject: CommandReject, *, logger: Logger, final: bool = False,
            rejected_waiter: Callable[[Command, str], None],
    ) -> bool | None:
        command, file = self.command, self.file
        try:
            return read(file.full_path, file.path_pair_id)
        except Exception:
            with suppress(Exception):
                logger.warning(
                    "Queue final stop-state lookup failed; rejecting admission safely" if final else
                    "Queue stop-state lookup failed; rejecting admission safely", exc_info=True,
                )
        # The exact terminal intent owns restoration of any collision claim.
        if intent is None:
            intent = DeferredQueueIntent(command, file.file_id, file.path_pair_id)
            self.intents.retain(intent)
        elif intent.join_waiter(command) is DeferredQueueWaiter.ALREADY_REJECTED:
            rejected_waiter(command, "preflight was already rejected")
            return None
        if retire(intent, "stop_state_unknown", reply=True) is not DeferredQueueRetirement.RETIRED:
            reject(intent.command, "Queue stop state is unavailable; Queue was rejected", 409, file)
        return None

    def launch_for(
            self, admitted: AdmittedQueueLaunch | QueueRouteRefusal | IdempotentQueue | DeferredQueueWaiter | None,
            reject: CommandReject, *,
            accept_owned: Callable[[QueuePublication], None], reply: AcceptedQueueReply,
            rejected_waiter: Callable[[Command, str], None],
    ) -> AdmittedQueueLaunch | None:
        if isinstance(admitted, AdmittedQueueLaunch):
            return admitted
        if isinstance(admitted, IdempotentQueue):
            admitted.acknowledge(self, accept_owned, reply)
        elif isinstance(admitted, QueueRouteRefusal):
            reject(self.command, admitted.message.format(self.command.filename), admitted.status, self.file)
        elif admitted is DeferredQueueWaiter.ALREADY_REJECTED:
            rejected_waiter(self.command, "preflight was already rejected")
            self.decision("deferred", "duplicate_waiter_coalesced")
        return None

    def admit(
            self, builder: ModelBuilder, directory: QueueDirectoryEvidence, stage: QueueStageEvidence,
            intent: DeferredQueueIntent | None, *,
            stopped: bool, stopped_before: bool,
            saved: SavedFolderProof | None, ownership: Callable[[bool], QueueOwnership],
            collisions: CollisionWork,
            preflight: Callable[[DeferredQueueIntent | None, QueueCollisionObservation], QueueCollisionCheck],
            resolve_paths: Callable[[str, str | None], tuple[str, str, str, str] | None],
            retire: RetireQueueIntent,
    ) -> AdmittedQueueLaunch | QueueRouteRefusal | IdempotentQueue | DeferredQueueWaiter | None:
        """Coalesce ingress, apply the selected route, and return a reply or launch handoff."""
        command, file = self.command, self.file
        file_id, stop_boundary = file.file_id, stopped_before or stopped
        if stop_boundary:
            if not self._current():
                return self._superseded(intent)
            self.dispatches.detach(file_id)
        if intent is not None:
            waiter = intent.join_waiter(command, promote_manual=True)
            if waiter is not DeferredQueueWaiter.OWNER:
                if waiter is DeferredQueueWaiter.ATTACH:
                    self.decision("deferred", "duplicate_waiter_coalesced")
                return waiter
        owned = ownership(stop_boundary)
        staging = intent if intent is not None and intent.staging_scan_wait is not None else None
        collision = (observe_queue_collision(file_id, builder, name=file.full_path, pair_id=file.path_pair_id) if staging is not None
                     else QueueCollisionObservation("absent", verified_file_id=file_id) if saved is not None
                     else QueueCollisionObservation())
        route, local_proof = owned.plan(file, lambda: directory.read(command.origin))
        if staging is not None and (route is not QueueRoute.COLLISION_PREFLIGHT or owned.stop_boundary
                                    or collision.state != "absent"
                                    or collisions.active_at(file.full_path, file.path_pair_id, resolve_paths)):
            route = QueueRoute.STAGING_CHANGED
        self.trace.record(file_id, "queue_model_boundary", lambda: readiness_fields(
            "model_boundary", origin=self.origin, is_dir=file.is_dir, explicit_stop=stopped, stop_boundary=stop_boundary,
            already_active=owned.already_active, already_dispatched=owned.already_dispatched,
            retry_after_ambiguity=owned.retry_after_ambiguity, **collision.trace_fields(),
            local_root_scan_proof_current=directory.current() if local_proof is None else local_proof,
            remote_available=file.remote_size is not None, transferable_remote_content=file.remote_has_transferable_content,
        ))
        if route is QueueRoute.STAGING_CHANGED:
            retire(staging, "staging_ownership_changed", reply=True)
            return None
        if route is QueueRoute.ALREADY_ACCEPTED:
            bound = None
            if intent is None:
                intent, bound = collisions.idempotent_queue_claim(command, file, stopped, resolve_paths)
                if intent is not None:
                    self.intents.retain(intent)
            if retire(intent, "idempotent_queue", bound_claim=bound) is DeferredQueueRetirement.RETIRED:
                return IdempotentQueue(command, file, stopped, False, owned)
            self.decision("rejected", "idempotent_claim_settlement_pending")
            return QueueRouteRefusal("idempotent_claim_settlement_pending", "Queue collision cleanup is still pending; Queue was rejected", 409)
        if route is not QueueRoute.NEEDS_SCAN and directory.blocked is not None and directory.blocked():
            return self.decline(QueueRouteRefusal("collision_authority_unknown", "Queue preflight is not safe", 409), retire)
        if (refusal := route.refusal) is not None:
            return self.decline(refusal, retire)
        if route is QueueRoute.NEEDS_SCAN:
            self.trace.record(file.file_id, "queue_final_decision", directory.wait_details)
            parked = self.intents.park_scan(command, file, intent, stopped=stopped)
            if directory.request(parked):
                self.no_transport("deferred", "pending", "initial_scan_authority_pending")
            else:
                retire(parked, "scoped_rescan_request_failed", reply=True)
            return None
        check = preflight(intent if staging is None else None, collision)
        outcome, reason, carrier, observation = (
            check if isinstance(check, tuple) and len(check) == 4 else ("reject", "collision_authority_unknown", None, None)
        )
        observed = isinstance(observation, QueueCollisionObservation)
        collision = observation if observed else collision
        current = self.intents.get(file_id)
        if outcome in ("clear", "deferred"):
            # A rescan can deliver the final timeout or start retirement inside preflight.
            if intent is not None and (intent.failure_notified or intent.stop_requested):
                return None
            if (current is not None and current is not intent and current is not carrier
                    and current.command is command):
                return None  # The replacement still owns this command's reply.
        exact_carrier = (isinstance(carrier, DeferredQueueIntent) and carrier.command is command
                         and carrier.file_id == file_id and carrier.path_pair_id == file.path_pair_id
                         and not carrier.failure_notified and not carrier.stop_requested
                         and (current is carrier or (current is None and carrier is not intent)))
        if outcome == "deferred" and exact_carrier:
            if not self._current():
                return self._superseded(carrier)
            if current is None:
                self.intents.retain(carrier)
            self.decision("deferred", reason, **collision.trace_fields(unknown_is_null=True))
            return None
        if not (outcome == "clear" and ((current is None or current is intent) if carrier is None else exact_carrier) and observed
                and collision.verified_file_id == file_id and collision.state == "absent" and not collision.unresolved):
            reason = reason if outcome == "reject" else "collision_authority_unknown"
            self._reject_collision(carrier, collision, reason, collisions, retire)
            return QueueRouteRefusal(reason, "Queue preflight is not safe", 409)
        carrier = staging or carrier
        target = stage.target(carrier)
        if target is None:
            return None
        plan = plan_queue_staging(carrier, command, file, native_pair=target.native and target.pair is not None,
                                  stopped=target.stopped, read=stage.inspect)
        # A newer Queue or Stop can run while the selected preflight yields.
        if not self._current():
            return self._superseded(carrier or intent)
        if carrier is not None and (carrier.failure_notified or carrier.stop_requested):
            return None
        if plan is QueueStageRoute.REFUSED:
            return self.decline(STAGING_PLAN_UNAVAILABLE, retire)
        if isinstance(plan, StagingQueueScanWait):
            self.intents.park_scan(command, file, stage_wait=plan, timeout=stage.timeout())
            self.no_transport("deferred", "pending", "staging_local_scan_pending")
            return None
        if plan is None:
            return None
        transport = QueueTransportAdmission(saved, owned.starts_lifecycle(saved_folder_resume=saved is not None),
                                            bool(local_proof), collision)
        sequence = self.dispatches.next_sequence(file_id)
        return AdmittedQueueLaunch(command, file, target, transport,
                                   plan if isinstance(plan, QueueStagingPlan) else None, sequence)

    def _reject_collision(self, carrier: DeferredQueueIntent | None, collision: QueueCollisionObservation, reason: str,
                          collisions: CollisionWork, retire: RetireQueueIntent) -> None:
        owner = self.intents.for_command(self.command, self.file.file_id)
        phase = carrier.phase if isinstance(carrier, DeferredQueueIntent) else None
        attempts = carrier.scoped_rescan_attempts if isinstance(carrier, DeferredQueueIntent) else None
        claim_present, comparison_present = collisions.claim is not None, collisions.comparison is not None
        settled = retire(owner, reason) is DeferredQueueRetirement.RETIRED
        self.decision(
            "rejected", reason, **collision.trace_fields(unknown_is_null=True), intent_was_present=owner is not None,
            intent_phase=phase if phase in ("initial_rescan", "rescan", "collision") else "none",
            intent_scoped_rescan_attempts=attempts if type(attempts) is int and 0 <= attempts <= 1_000_000 else None,
            collision_claim_present=claim_present, collision_future_present=comparison_present,
            intent_settlement_succeeded=settled, intent_retired=owner is not None and settled,
        )


@dataclass(frozen=True)
class QueueReplies:
    record: CommandRecorder
    observation: Callable[[CallbackObservation], None]
    callback_failed: Callable[[], None]
    clear_validation: Callable[[str], None]

    def deliver(self, reply: CommandReply, command: Command) -> None:
        reply.notify(command, self.observation, callback_failed=self.callback_failed)

    def accepted(
            self, command: Command, file: ModelFile, mode: str | None = None, **details: bool,
    ) -> None:
        if mode is not None:
            with suppress(Exception):
                self.record(command, "command_dispatched", {"command": "QUEUE", "mode": mode, **details}, file=file)
        self.clear_validation(file.file_id)
        CommandReply().publish_dispatch(
            command, file, self.record, self.observation, callback_failed=self.callback_failed, record_before_reply=mode is None,
        )
