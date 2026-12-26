"""Join durable Queue and Stop receipts to the command attempt they own."""

from __future__ import annotations

from dataclasses import dataclass
from functools import partial
from time import monotonic
from typing import TYPE_CHECKING, Callable, Mapping, Optional, Protocol

from model import ModelError, ModelFile
from common.exclude_patterns import partition_transfer_exclusions
from scan_fs import stream_root_fingerprint

from .startup_resume import SavedFolderRequest, SavedFolderSource, eligible_saved_folder

from .command import Command
from .command_reply import CommandReject, CommandReply
from .queue_command import QueueReplies
from .folder_write_lifecycle import FolderWriteKind, FolderWriteResult
from .controller_persist import FolderIntentWrite
from .owner_decisions import DECISION_TIMEOUT
from .queue_admission import FolderQueueGuard, QueuePublication, QueueStageRoute, QueueStagingAuthority, StagingQueueGuard
from .queue_dispatch import FOLDER_WRITE_FAILED as _FOLDER_WRITE_FAILED, QueueLaunch as _QueueLaunch
from .stop_command import StopLaunch, StopRoute
from .stop_settlement import StopRestore
from .scan.queue_rescan import reserve_local_queue

if TYPE_CHECKING:
    from logging import Logger
    from system import SystemFile
    from model import Model
    from common import Config
    from .model_builder import ModelBuilder
    from .placement_paths import PlacementPaths
    from .path_pair_refresh import PathPairRefreshRequests
    from .scan.progressive import _ProgressiveScanAccumulator
    from queue import Queue
    from .controller_persist import ControllerPersist
    from .folder_write_lifecycle import FolderWrites
    from .native_child_placement import NativeChildAttempt, NativeChildRecovery
    from .pair_work import PairWork
    from .lftp_operation_owner import LftpOperationOwner
    from .owner_decisions import OwnerDecisions
    from .queue_admission import StagingPlan
    from .queue_trace import QueueTrace
    from .queue_dispatch import FolderQueueAuthority
    from .queue_dispatch_registry import PendingFinalFolderQueue, PendingQueueDispatch, QueueDispatchRegistry
    from .queue_readiness import QueueLocalProof
    from .queue_retry import DeferredQueueOwner, JoinedQueueHandoff
    from .queue_retry_scheduler import QueueRetryScheduler


@dataclass(frozen=True)
class _AcceptedGuardedFolderQueue:
    command: Command
    file: ModelFile
    path_pair_id: str | None
    source: SavedFolderSource
    source_digest: str


@dataclass(frozen=True)
class _NativeFolderRetirement:
    attempt: NativeChildAttempt
    identity: tuple[str, str]
    refresh_generation: int
    endpoint: tuple[object, ...]


@dataclass(frozen=True)
class _CompletedFolderRetirement:
    file_id: str
    identity: tuple[str, str]
    epoch: int

    def current(self, persist: ControllerPersist, epochs: Mapping[str, int]) -> bool:
        # A re-Queue of the same contents can have an equal restart digest.
        return (epochs.get(self.file_id, 0) == self.epoch
                and persist.folder_resume_intents.get(self.file_id) is self.identity)


@dataclass(frozen=True)
class _AcceptedRestart:
    publication: QueuePublication
    file_id: str
    identity: tuple[str, str]
    epoch: int

    @property
    def command(self) -> Command:
        return self.publication.command

    def current(self, persist: ControllerPersist, epochs: Mapping[str, int]) -> bool:
        key = self.file_id
        return (epochs.get(key, 0) == self.epoch and persist.folder_resume_intents.get(key) is self.identity
                and key not in persist.stopped_file_names)

    def acknowledge(self, replies: QueueReplies) -> None:
        # This save follows native submission. A failed save must not cause
        # a second submission or report that a running job was refused.
        publication = self.publication
        mode = None if isinstance(publication, StagingQueueGuard) else "lftp_queue"
        replies.accepted(self.command, publication.file, mode, stopped_marked=publication.stopped_marked)


_FolderWriteCommand = (_QueueLaunch | _AcceptedGuardedFolderQueue | StopLaunch | StopRestore
                       | _NativeFolderRetirement | _CompletedFolderRetirement | _AcceptedRestart)


def _folder_write_failure(result: FolderWriteResult, launch: _FolderWriteCommand) -> tuple[str, int] | None:
    if result is FolderWriteResult.FAILED:
        return _FOLDER_WRITE_FAILED
    if result is not FolderWriteResult.SUPERSEDED:
        return None
    if isinstance(launch, _NativeFolderRetirement):
        return "Move retry is temporarily unavailable", 409
    if isinstance(launch, (StopLaunch, StopRestore)):
        return "Stop was superseded", 409
    return "Folder Queue was superseded; retry Queue", 409


@dataclass(frozen=True)
class FolderWriteAuthority:
    pending: QueueDispatchRegistry
    intents: DeferredQueueOwner
    refresh: PathPairRefreshRequests
    attempts: NativeChildRecovery
    folders: Callable[[], FolderResumeStore]
    operations: LftpOperationOwner
    decisions: OwnerDecisions
    local_proof: QueueLocalProof
    exclusions: Callable[..., str | list]
    staging_plan: Callable[[ModelFile], StagingPlan]

    def current(self, launch: _FolderWriteCommand) -> bool:
        folders = self.folders()
        persist = folders.persist
        if isinstance(launch, (_CompletedFolderRetirement, _AcceptedRestart)):
            return launch.current(persist, folders.epochs)
        if isinstance(launch, _NativeFolderRetirement):
            file_id = launch.attempt.scope.file_id
            return (not self.refresh.requested and self.refresh.generation == launch.refresh_generation and folders.endpoint() == launch.endpoint
                    and self.attempts.find(file_id) is launch.attempt
                    and persist.folder_resume_intents.get(file_id) == launch.identity)
        if isinstance(launch, StopRestore):
            return launch.is_current(self.pending, persist.folder_resume_intents, persist.stopped_file_names)
        if isinstance(launch, StopLaunch):
            file_id = launch.file.file_id
            return (folders.for_file(launch.file) == launch.admission.folder_resume
                    and (file_id in persist.stopped_file_names) == launch.admission.marker_before
                    and (launch.route is not StopRoute.DEFERRED_QUEUE or self.intents.get(file_id) is launch.deferred))
        if isinstance(launch, _AcceptedGuardedFolderQueue):
            file = folders.source_current(launch.source, launch.path_pair_id, launch.source_digest)
            return file is not None and file.state != ModelFile.State.DOWNLOADED
        authority = launch.dispatch.folder_queue_authority
        assert authority is not None
        return self.pending.can_reserve(launch.file.file_id, launch.dispatch) and self.plan_current(authority)


    def plan_current(self, authority: FolderQueueAuthority) -> bool:
        identity = authority.edit.identity
        assert identity is not None
        file = self.folders().source_current(authority.source, authority.path_pair_id, identity[0])
        if file is None:
            return False
        proof = self.local_proof(file)
        exclusions = self.exclusions(file.file_id, True, path_pair_id=file.path_pair_id,
                                                     local_root_proof=proof)
        if partition_transfer_exclusions(exclusions) != authority.exclusions:
            return False
        return not authority.check_staging or self.staging_plan(file) is QueueStageRoute.UNGUARDED

    def native_current(self, dispatch: PendingQueueDispatch) -> QueueStagingAuthority:
        # A parked durable write may have bound this authority after the transport was prepared.
        authority = dispatch.folder_queue_authority
        if authority is None:
            return QueueStagingAuthority.CURRENT
        # Storage proof stays on the worker. Only the owner may approve its
        # current source, exact pending dispatch and transfer plan.
        guard = dispatch.queue_guard
        deadline = guard.command.queue_deadline_monotonic if isinstance(guard, FolderQueueGuard) else None
        if deadline is not None and monotonic() >= deadline:
            return QueueStagingAuthority.EXPIRED
        proof = dispatch.resume_proof
        progress = proof.current(dispatch) if proof is not None else None

        def check() -> QueueStagingAuthority:
            if deadline is not None and monotonic() >= deadline:
                return QueueStagingAuthority.EXPIRED
            if (self.operations.closing or dispatch.folder_queue_authority is not authority
                    or not self.pending.owns(authority.edit.file_id, dispatch) or not self.plan_current(authority)):
                return QueueStagingAuthority.CHANGED
            if progress is not None:
                dispatch.startup_folder_progress = progress
            return QueueStagingAuthority.CURRENT

        wait = DECISION_TIMEOUT if deadline is None else min(DECISION_TIMEOUT, deadline - monotonic())
        verdict = self.decisions.decide(check, QueueStagingAuthority.WORK_LOCK_BUSY, wait, pre_send=True)
        if verdict is not QueueStagingAuthority.WORK_LOCK_BUSY:
            dispatch.resume_proof = None
        return verdict


class NativeDirectoryReply(Protocol):
    def __call__(self, deliveries: list[Callable[[], None]], attempt: NativeChildAttempt,
                 reply: CommandReply) -> None: ...


@dataclass(frozen=True)
class FolderWriteScheduling:
    writes: FolderWrites[_FolderWriteCommand, Command]
    work: PairWork
    target: str | None

    def schedule(
            self, launch: _FolderWriteCommand, target: str, edit: FolderIntentWrite, *,
            custody: Callable[[], bool] | None = None, can_publish: Callable[[], bool] | None = None,
    ) -> bool:
        kind = {
            StopLaunch: FolderWriteKind.STOP, StopRestore: FolderWriteKind.RESTORE,
            _NativeFolderRetirement: FolderWriteKind.RETIRE,
            _CompletedFolderRetirement: FolderWriteKind.COMPLETE,
            _AcceptedRestart: FolderWriteKind.RESUME,
        }.get(type(launch), FolderWriteKind.QUEUE)
        observer = launch.measure_stopped_folder if (isinstance(launch, _QueueLaunch)
                                                       and launch.dispatch.stopped_source is not None) else None
        if not self.writes.schedule(
                launch, target, edit, kind=kind, command=getattr(launch, "command", None),
                custody=custody, can_publish=can_publish, observe_stage=observer,
        ):
            return False
        self.work.dispatching.add(edit.file_id)
        return True

    def save_restart(self, publication: QueuePublication, persist: ControllerPersist,
                     epochs: Mapping[str, int]) -> bool:
        file = publication.file
        key = file.file_id
        identity = persist.folder_resume_intents.get(key)
        if identity is None or self.target is None:
            return False
        launch = _AcceptedRestart(publication, key, identity, epochs.get(key, 0))
        edit = FolderIntentWrite(key, identity, resumed_root=(file.full_path, file.path_pair_id))
        return self.schedule(launch, self.target, edit, can_publish=partial(launch.current, persist, epochs))

    def park_native_retirement(
            self, attempt: NativeChildAttempt, prior: tuple[str, str], *,
            refresh: PathPairRefreshRequests, endpoint: Callable[[], tuple[object, ...]],
    ) -> bool:
        file_id = attempt.scope.file_id
        target = self.target
        if target is None:
            return False
        launch = _NativeFolderRetirement(
            attempt, prior, refresh.generation, endpoint(),
        )
        receipt = attempt.placement.verified_receipt
        if self.schedule(launch, target, FolderIntentWrite(file_id, None), custody=receipt.is_current):
            return True
        # Completion previously remained valid when clearing the restart
        # record failed. Keep its saved identity and avoid an inline retry.
        attempt.resume_retirement_handled = True
        return False


    def park_stop_restore(self, restore: StopRestore) -> bool:
        target = self.target
        assert target is not None
        return self.schedule(restore, target, restore.edit)


@dataclass(frozen=True)
class FolderCommandWrites:
    scheduling: FolderWriteScheduling
    ingress: Queue[Command]
    retries: QueueRetryScheduler
    pending: QueueDispatchRegistry
    logger: Logger

    authority: FolderWriteAuthority
    replies: QueueReplies
    trace: QueueTrace

    def close(self) -> None:
        writes = self.scheduling.writes
        writes.begin_shutdown()
        completed_writes = writes.shutdown(self.authority.current, self.authority.folders().clear_presentation)
        self.scheduling.work.dispatching.difference_update(write.file_id for write in completed_writes)
        reply = CommandReply("Command outcome unavailable during shutdown", 503)
        for completed in completed_writes:
            launch, commands = completed.launch, completed.waiters
            if isinstance(launch, StopRestore):
                launch.stop.settle(self.logger, False, "Stop outcome unavailable during shutdown", 503)
            elif isinstance(launch, _AcceptedRestart):
                launch.acknowledge(self.replies)
            elif isinstance(launch, _AcceptedGuardedFolderQueue):
                self.replies.accepted(launch.command, launch.file)
            elif not isinstance(launch, (_NativeFolderRetirement, _CompletedFolderRetirement)):
                commands = [launch.command, *commands]
            for command in commands:
                self.replies.deliver(reply, command)


    def resume(
            self, drain_file_ids: set[str], stopped_queue_ids: set[str], deliveries: list[Callable[[], None]],
            fail: CommandReject, *,
            finish_queue: Callable[[_QueueLaunch, set[str], CommandReject], None],
            finish_stop: Callable[[StopLaunch, set[str], CommandReject], None],
            native_failure: NativeDirectoryReply,
    ) -> None:
        waiters = []
        retire_presentation = self.authority.folders().clear_presentation
        try:
            for completed in self.scheduling.writes.take_completed(
                    self.authority.current, retire_presentation,
            ):
                file_id, launch, result = completed.file_id, completed.launch, completed.result
                drain_file_ids.add(file_id)
                waiters.extend(completed.waiters)
                if isinstance(launch, _AcceptedRestart):
                    if completed.retire_previous and self.authority.current(launch):
                        self.authority.folders().retire(file_id)
                    launch.acknowledge(self.replies)
                    continue
                if isinstance(launch, _CompletedFolderRetirement):
                    if result is FolderWriteResult.JOINED:
                        retire_presentation(file_id)
                    # A failed write leaves the old restart record for the
                    # next verified Final scan, including after a restart.
                    continue
                if isinstance(launch, _QueueLaunch):
                    failure = launch.settle_restart_write(self.pending, result, completed.receipt, completed.previous)
                    if failure is None:
                        finish_queue(launch, stopped_queue_ids, fail)
                    else:
                        receipt = completed.receipt
                        if receipt is not None and launch.owns_restart_edit(receipt):
                            self.scheduling.writes.discard_joined(self.scheduling.target, receipt, completed.previous)
                        self.retries.retire(
                            self.retries.intents.for_command(launch.command, file_id), "folder_queue_superseded",
                        )
                        fail(launch.command, *failure, launch.file)
                    continue
                failure = _folder_write_failure(result, launch)
                if isinstance(launch, _NativeFolderRetirement):
                    launch.attempt.resume_retirement_handled = failure is None
                    if result is FolderWriteResult.JOINED:
                        retire_presentation(file_id)
                    elif failure is not None:
                        native_failure(deliveries, launch.attempt, CommandReply(*failure))
                elif isinstance(launch, StopRestore):
                    failed_launch = launch.failed_launch
                    if failed_launch is None:
                        launch.stop.settle(self.logger, False, *launch.failure)
                    else:
                        launch.stop.take_callbacks()
                        fail(failed_launch.command, *launch.failure, failed_launch.file)
                elif isinstance(launch, StopLaunch):
                    if result is not FolderWriteResult.JOINED:
                        fail(launch.command, *(failure or _FOLDER_WRITE_FAILED), launch.file)
                    else:
                        retire_presentation(file_id)
                        joined = launch.saved(retire_previous=completed.retire_previous)
                        finish_stop(joined, stopped_queue_ids, fail)
                elif isinstance(launch, _AcceptedGuardedFolderQueue):
                    self.replies.accepted(launch.command, launch.file)
        finally:
            if waiters:
                with self.ingress.not_empty:
                    self.ingress.queue.extendleft(reversed(waiters))
                    self.ingress.not_empty.notify_all()

    def start_queue(
            self, launch: _QueueLaunch, joined: JoinedQueueHandoff | None, stopped: set[str], fail: CommandReject,
            finish: Callable[[_QueueLaunch, set[str], CommandReject], None],
    ) -> None:
        command, file, dispatch = launch.command, launch.file, launch.dispatch
        intents, pending = self.retries.intents, self.pending
        readiness = self.retries.readiness
        fence = None
        if joined is not None:
            intent, allow_local_root_proof = joined

            def joined_fence(reserve: Callable[[], bool]) -> bool:
                return intents.claim(intent) and self.retries.scan_handoff(
                    intent, file, allow_recoverable_local_root_proof=allow_local_root_proof,
                    dispatch_reservation=partial(intents.reserve_joined, intent, reserve),
                ) is not None

            fence = joined_fence
        elif file.is_dir and command.origin != "auto_queue" and not readiness.reconciled(file.path_pair_id):
            fence = partial(
                reserve_local_queue, readiness.read().local, partial(readiness.has_local_proof, file), partial(readiness.missing_root, file),
            )
        if not launch.reserve_for_dispatch(
                pending, intents, joined, fence, ingress=self.ingress, wake=self.retries.wake, reject=fail,
                trace_wait=partial(self.trace.decision, file.file_id, "manual", "deferred"),
        ):
            return

        folders = self.authority.folders()
        if command.origin == "manual" and file.is_dir and folders.writer is not None:
            # A scanner fence can run between payload preparation and reservation.
            captured = dispatch.final_folder if dispatch.queue_guard is None and fence is None else None
            try:
                source, digest = ((captured.source, captured.fingerprint) if captured is not None
                                  else folders.selected_remote(file))
                binding = folders.source(file, source)
            except (OSError, ValueError, TypeError):
                binding = digest = None
            target = self.scheduling.target

            def write(edit: FolderIntentWrite, current: Callable[[], bool] | None) -> bool:
                if target is None:
                    return folders.write(edit.file_id, edit.identity)
                return self.scheduling.schedule(launch, target, edit, can_publish=current)

            if launch.defer_for_restart(pending, binding, digest, folders.persist.folder_resume_intents.get(file.file_id),
                                        write, durable=target is not None):
                return
        finish(launch, stopped, fail)

@dataclass(frozen=True)
class FolderResumeStore:
    """Own restart writes and selected folder identity for one bound runtime."""

    persist: ControllerPersist
    model: Model
    builder: ModelBuilder
    writes: FolderWrites | None
    paths: PlacementPaths
    config: Config.Lftp
    native: bool
    exclusions: str | list
    refresh: PathPairRefreshRequests
    epochs: Mapping[str, int]
    remote_scans: _ProgressiveScanAccumulator | None
    writer: Callable[[], None] | None
    logger: Logger
    scheduling: FolderWriteScheduling | None = None

    def write(
            self, file_id: str, identity: Optional[tuple[str, str]], *, stopped_id: Optional[str] = None,
    ) -> bool:
        writer = self.writer
        if writer is None:
            return False
        with self.persist.state_transaction():
            intents = self.persist.folder_resume_intents
            prior = intents.get(file_id)
            if prior == identity:
                return True
            if identity is None:
                intents.pop(file_id, None)
            else:
                intents[file_id] = identity
            stopped = self.persist.stopped_file_names
            had_stop_marker = stopped_id is not None and stopped_id in stopped
            if stopped_id is not None:
                stopped.add(stopped_id)
            try:
                writer()
            except (OSError, ValueError, TypeError):
                if prior is None:
                    intents.pop(file_id, None)
                else:
                    intents[file_id] = prior
                if stopped_id is not None and not had_stop_marker:
                    stopped.discard(stopped_id)
                self.logger.warning("Could not save folder restart intent", exc_info=True)
                return False
        if identity is None:
            self.clear_presentation(file_id)
        return True

    def clear_presentation(self, file_id: str) -> None:
        self.builder.clear_startup_folder_progress(file_id)
        if self.model.has_startup_folder_queue(file_id) is True:
            self.model.retire_startup_folder_queue(file_id)

    def cancel(self, file: ModelFile) -> bool:
        prior = self.for_file(file)
        if prior is None:
            return True
        folder_id, _ = prior
        return self.write(folder_id, None)

    def for_file(self, file: ModelFile) -> Optional[tuple[str, tuple[str, str]]]:
        folder_id = ModelFile.build_file_id(file.full_path.split("/", 1)[0], file.path_pair_id)
        intents = getattr(self.persist, "folder_resume_intents", None)
        intent = intents.get(folder_id) if isinstance(intents, dict) else None
        return (folder_id, intent) if intent is not None else None

    def retire(self, folder_id: str) -> None:
        writes = self.writes
        if writes is not None and writes.retire_prior(folder_id):
            return
        scheduling = self.scheduling
        if scheduling is None or scheduling.target is None:
            self.write(folder_id, None)
            return
        identity = self.persist.folder_resume_intents.get(folder_id)
        if identity is None:
            return
        launch = _CompletedFolderRetirement(folder_id, identity, self.epochs.get(folder_id, 0))
        if not scheduling.schedule(launch, scheduling.target, FolderIntentWrite(folder_id, None),
                                   can_publish=partial(launch.current, self.persist, self.epochs)):
            self.logger.warning("Could not schedule completed folder restart removal")

    def identity(
            self, file: ModelFile, source: Optional[SystemFile] = None,
    ) -> Optional[tuple[str, str]]:
        if source is None:
            source = self.builder.get_remote_source_root(file.file_id)
        candidate = self.source(file, source)
        return candidate.identity_for_current_roots() if candidate is not None else None

    def source(self, file: ModelFile, source: SystemFile | None) -> SavedFolderSource | None:
        if (not self.native or not file.is_dir or file.full_path != file.name
                or source is None or not source.is_dir):
            return None
        paths = self.paths_for(file.path_pair_id)
        if paths is None or not paths[1] or not paths[2]:
            return None
        remote, final, stage = paths
        cfg = self.config
        return SavedFolderSource(
            file.file_id, file.name, source, remote, stage, final, self.endpoint(),
            self.exclusions,
            cfg.use_temp_file is True and cfg.num_max_connections_per_dir_file == 1,
        )

    def retire_completed(self, ready: Callable[[ModelFile], bool]) -> None:
        # Independently committed child moves can publish the folder as
        # Downloaded without routing it through the root move callback.
        intents = getattr(self.persist, "folder_resume_intents", None)
        if not isinstance(intents, dict) or not intents:
            return
        writes = self.writes
        for file_id, identity in tuple(intents.items()):
            if writes is not None and writes.owns_retirement(file_id):
                continue
            try:
                # Only root Queue records are admitted. A stale record for a
                # disappeared root must not search every model descendant.
                file = self.model.get_file(file_id)
                if file.state == ModelFile.State.DOWNLOADED and \
                        ready(file) and \
                        self.builder.has_verified_final_folder_identity(file_id) and \
                        self.identity(file) == identity:
                    self.retire(file_id)
            except (ModelError, OSError):
                continue

    def paths_for(self, pair_id: str | None) -> tuple[str, str, str | None] | None:
        if pair_id is None:
            return self.paths.legacy_remote, self.paths.legacy_final, self.paths.stage()
        pair = self.paths.pairs.get(pair_id)
        return (pair.remote_path, pair.local_path, self.paths.stage(pair_id)) if pair is not None else None

    def endpoint(self) -> tuple[object, ...]:
        cfg = self.config
        return cfg.protocol, cfg.remote_address, cfg.remote_port, cfg.remote_username, cfg.use_temp_file

    def source_current(
            self, binding: SavedFolderSource, pair_id: str | None, source_digest: str,
    ) -> ModelFile | None:
        try:
            file = self.model.get_file(binding.file_id)
        except ModelError:
            return None
        if (not file.is_dir or not file.remote_has_transferable_content or file.path_pair_id != pair_id
                or self.paths_for(pair_id) != (binding.remote_path, binding.final_root, binding.stage_root)
                or self.endpoint() != binding.endpoint):
            return None
        source, digest = self.selected_remote(file)
        if source is None or (source is not binding.source and (digest or stream_root_fingerprint(source)) != source_digest):
            return None
        return file

    def selected_remote(self, file: ModelFile) -> tuple[SystemFile | None, str | None]:
        source = self.builder.get_remote_source_root(file.file_id)
        scanner = self.remote_scans
        accepted = scanner.accepted_root_source(file.path_pair_id, file.name) if scanner is not None else None
        return source, accepted[1] if accepted is not None and accepted[0] is source else None

    def request(self, file: ModelFile, blocked: set[str], *, pending_completion: bool,
                scanner_authority: Callable[[str | None, ModelFile], tuple[object, ...] | None]) -> SavedFolderRequest | None:
        saved = self.persist.folder_resume_intents.get(file.file_id)
        source, digest = self.selected_remote(file)
        if (saved is None or not eligible_saved_folder(file.full_path, source, blocked)
                or self.refresh.requested
                or pending_completion):
            return None
        candidate = self.source(file, source)
        if candidate is None:
            return None
        scans = scanner_authority(file.path_pair_id, file)
        return SavedFolderRequest(candidate, file.path_pair_id, saved, scans, self.refresh.generation,
                                  self.epochs.get(file.file_id, 0),
                                  digest)

    def proves_final_queue(
            self, file_id: str, dispatch: PendingQueueDispatch, receipt: PendingFinalFolderQueue,
            *, reconciled: Callable[[str | None], bool], local_proof: QueueLocalProof, stopped: Callable[[str, str | None], bool],
    ) -> bool:
        pair_id = dispatch.path_pair_id
        if ((pair_id is None and self.paths.pairs) or self.refresh.requested
                or receipt.refresh_generation != self.refresh.generation
                or stopped(dispatch.name, pair_id)
                or not reconciled(pair_id)):
            return False
        try:
            root = self.model.get_file(file_id)
        except ModelError:
            return False
        if (not root.is_dir or root.path_pair_id != pair_id or root.full_path != dispatch.name or root.name != dispatch.name
                or local_proof(root, allow_reconciled=True) is None
                or not self.builder.has_verified_final_folder_identity(file_id)):
            return False
        # A reconciled Queue can precede its first committed root fingerprint.
        source, digest = self.selected_remote(root)
        return source is receipt.source or (digest is not None and (
            source == receipt.source if receipt.fingerprint is None else digest == receipt.fingerprint
        ))
