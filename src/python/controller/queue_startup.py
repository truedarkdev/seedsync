"""Admit saved folders and exact checkpoints during startup recovery."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Callable, Optional, Protocol

from lftp import LftpError
from model import ModelError, ModelFile
from transfer import RcloneTransferError

from . import startup_resume
from .command import Command
from .observed_lock import HOLD_LIMIT_NS
from .persist_keys import marker_paths_for_pair
from .placement_commands import ScopedOwnerOverlap
from .queue_admission import QueueStagingAuthority, QueueSubmission
from .queue_dispatch import QueueTransfer
from .queue_trace import startup_dispatch_trace
from .startup_resume import SavedFolderProofWait, VerifiedSavedFolderProgress, read_saved_folder_proof

if TYPE_CHECKING:
    from logging import Logger
    from system import SystemFile

    from .child_resume import ChildResumeOwner
    from .lftp_operation_owner import LftpOperationOwner
    from .move_reservations import MoveReservations
    from .observed_lock import ObservedLock
    from .queue_dispatch import QueueLaunch, QueueTransport
    from .queue_dispatch_registry import PendingQueueDispatch, QueueDispatchRegistry
    from .queue_readiness import QueueReadiness
    from .queue_retry import DeferredQueueOwner
    from .root_move_retries import RootMoveRetries
    from .startup_resume import SavedFolderProof, StartupCheckpoint, StartupRecovery, StartupRecoveryOwners, StartupStageReads


class StartupBusyRead(Protocol):
    def __call__(self, path_pair_id: str | None, ignored_file_id: str | None = None, /) -> set[str]: ...


def startup_owned_paths(
        path_pair_id: str | None, ignored_dispatch_file_id: str | None = None, *,
        busy_for_pair: StartupBusyRead, pending: QueueDispatchRegistry, intents: DeferredQueueOwner,
        children: ChildResumeOwner, operations: LftpOperationOwner,
) -> set[str]:
    busy_ids = busy_for_pair(path_pair_id, ignored_dispatch_file_id)
    if path_pair_id is None:
        # The named-pair snapshot already includes matching pending dispatches.
        busy_ids.update(pending)
    busy_ids.update(intents, children,
                    (file_id for file_id in operations.non_status_file_ids() if file_id is not None))
    return marker_paths_for_pair(busy_ids, path_pair_id)


@dataclass(frozen=True)
class QueueStartup:
    pending: QueueDispatchRegistry
    owners: StartupRecoveryOwners
    recovery: StartupRecovery
    transport: QueueTransport
    readiness: QueueReadiness
    reads: StartupStageReads | None
    scan_authority: Callable[[str | None, ModelFile], tuple[object, ...] | None]
    owned_paths: StartupBusyRead
    completion_owned: Callable[[str], bool]
    moves: MoveReservations
    root_retries: RootMoveRetries
    operations: LftpOperationOwner
    work_lock: ObservedLock
    wake: Callable[[], None]
    logger: Logger

    def native_current(
            self, expected_local: SystemFile | None, file: ModelFile,
            dispatch: PendingQueueDispatch, proof: SavedFolderProof,
    ) -> QueueStagingAuthority:
        if not proof.stage_is_current():
            return QueueStagingAuthority.CHANGED
        lock = self.work_lock
        if not lock.acquire(timeout=HOLD_LIMIT_NS / 1_000_000_000):
            return QueueStagingAuthority.WORK_LOCK_BUSY
        try:
            file_id, name, pair = file.file_id, file.full_path, file.path_pair_id
            if (self.operations.closing or not self.pending.owns(file_id, dispatch)
                    or not self.readiness.staging_scope_clear(name, pair, file_id, (), own_dispatch=True)):
                return QueueStagingAuthority.CHANGED
            overlaps = ScopedOwnerOverlap(pair, (name,), include_unscoped=True)
            with self.moves.lock:
                moving = any(map(overlaps, self.moves.entries)) or \
                    any(map(overlaps, self.root_retries.deferred))
            if moving:
                return QueueStagingAuthority.CHANGED
            folders = self.readiness.folders()
            stopped = marker_paths_for_pair(folders.persist.stopped_file_names, pair)
            current = folders.request(
                file, stopped, pending_completion=self.completion_owned(file_id),
                scanner_authority=self.scan_authority,
            )
            if current is not None:
                if proof.request.matches(current):
                    # The exact exclusions and progress credit were bound to that
                    # scan. Replan on replacement without walking the tree here.
                    if self.readiness.builder.get_local_source_root(file_id) is not expected_local:
                        return QueueStagingAuthority.SCAN_PENDING
                    progress = dispatch.startup_folder_progress
                    if (progress is not None and progress.stage_bytes + progress.final_bytes > 0
                            and not dispatch.startup_folder_source_changed
                            and expected_local is progress.local):
                        dispatch.startup_folder_verified_progress = VerifiedSavedFolderProgress(
                            current, progress.local, progress.stage_bytes, progress.final_bytes,
                        )
                        self.wake()
                    return QueueStagingAuthority.CURRENT
                if current.awaiting_scans(proof.request):
                    return QueueStagingAuthority.SCAN_PENDING
            return QueueStagingAuthority.CHANGED
        finally:
            lock.release()

    def proof(self, command: Command, file: ModelFile) -> SavedFolderProof | None:
        folders = self.readiness.folders()
        stopped = marker_paths_for_pair(folders.persist.stopped_file_names, file.path_pair_id)
        busy = self.owned_paths(file.path_pair_id, file.file_id)
        request = folders.request(
            file, busy | stopped, pending_completion=self.completion_owned(file.file_id),
            scanner_authority=self.scan_authority,
        )
        proof = read_saved_folder_proof(request, command.saved_folder_result, asynchronous=self.transport.asynchronous)
        if proof is SavedFolderProofWait.REFRESH:
            self.recovery.retry(file.path_pair_id, file.name)
        elif proof is SavedFolderProofWait.READ:
            assert request is not None and self.reads is not None
            self.reads.request_folder(command, request, self.wake)
            self.wake()
        elif proof is None or not self.readiness.builder.allows_saved_folder_resume(file.file_id):
            folders.clear_presentation(file.file_id)
            self.logger.info("Saved folder resume is waiting for verified source and staging")
        else:
            return proof
        return None

    def record_accepted_folder(self, launch: QueueLaunch) -> None:
        if launch.admission.folder_resume_progress is None:
            return
        file, dispatch = launch.file, launch.dispatch
        self.owners.admit(file.file_id, file.full_path, file.path_pair_id, guarded=launch.transfer.asynchronous)
        if not launch.transfer.asynchronous and (progress := dispatch.startup_folder_progress) is not None:
            self.readiness.builder.set_startup_folder_progress(
                file.file_id, progress.source, progress.fingerprint, progress.stage_bytes,
                counted_stage_bytes=progress.counted_stage_bytes,
            )

    def dispatch_checkpoint(
            self, checkpoint: StartupCheckpoint, pair_id: Optional[str], staging_path: str, remote_path: Optional[str],
    ) -> bool:
        name, is_dir = checkpoint.target, checkpoint.is_dir
        file_id = ModelFile.build_file_id(name, pair_id)
        asynchronous = self.transport.asynchronous
        dispatch = None
        try:
            sequence = self.pending.next_sequence(file_id)
            identity = checkpoint.source_identity
            permission = self.transport.permission(file_id, is_dir, identity)
            self.transport.observe_stop(
                "recover_interrupted_download", file_id, name, pair_id, is_dir, None, staging_path, False,
            )
            exclusions = self.transport.exclusions(file_id, is_dir, None, path_pair_id=pair_id)

            def check_staged() -> QueueStagingAuthority:
                if startup_resume.safe_recovery_staging_entry(staging_path, checkpoint.entry, is_dir) is None:
                    raise LftpError("Interrupted recovery staging artifact is unsafe")
                return QueueStagingAuthority.CURRENT

            transfer = QueueTransfer(name, is_dir, remote_path, staging_path, identity, permission, asynchronous)
            queue_lftp = transfer.bind(self.transport.backend, exclusions, check_authority=check_staged)
            if asynchronous:
                dispatch = transfer.pending(pair_id, sequence)
                self.pending.admit(file_id, dispatch)
            submission, error_text = self.transport.submission(queue_lftp, file_id, dispatch)
        except (LftpError, RcloneTransferError) as error:
            submission, error_text = QueueSubmission.error_for(asynchronous), str(error)
        if dispatch is not None and not submission.submitted:
            self.pending.retire(file_id, dispatch)
        if submission is QueueSubmission.EXECUTOR_UNAVAILABLE:
            error_text = "transfer backend is shutting down"
        self.transport.trace.exclusion(
            file_id, "startup_recovery_queue_dispatch", lambda: startup_dispatch_trace(submission),
        )
        if not submission.submitted:
            if error_text is not None:
                self.logger.warning("Failed to recover interrupted download '%s' from '%s': %s",
                                    name, staging_path, error_text)
            return False
        self.owners.admit(file_id, name, pair_id)
        self.operations.status.refresh_at()
        self.logger.info("Recovered interrupted download '%s' from '%s'", name, staging_path)
        return True

    def recover_proven_folders(
            self, pair: str, names: frozenset[str], enqueue: Callable[[Command], None],
    ) -> int:
        """Route only proven saved roots through the normal guarded Queue."""
        folders = self.readiness.folders()
        blocked = self.owned_paths(pair) | marker_paths_for_pair(folders.persist.stopped_file_names, pair)
        admitted = 0
        for name in names:
            if self.recovery.admitted_early(pair, name):
                continue
            file_id = ModelFile.build_file_id(name, pair)
            try:
                file = self.readiness.model.get_file(file_id)
            except ModelError:
                continue
            request = folders.request(
                file, blocked, pending_completion=self.completion_owned(file_id),
                scanner_authority=self.scan_authority,
            )
            if request is not None and request.scans is not None:
                self.recovery.admit_early(pair, name)
                enqueue(Command(Command.Action.QUEUE, file_id, origin="startup_recovery"))
                admitted += 1
        return admitted

    def recover_folder(self, pair_id: Optional[str], name: str, eligible: bool, enqueue: Callable[[Command], None]) -> None:
        if self.recovery.admitted_early(pair_id, name):
            return
        file_id = ModelFile.build_file_id(name, pair_id)
        if eligible:
            enqueue(Command(Command.Action.QUEUE, file_id, origin="startup_recovery"))
        else:
            self.readiness.folders().clear_presentation(file_id)
