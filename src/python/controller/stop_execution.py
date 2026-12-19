"""Own Stop admission and transfer handoff for a selected command."""

from __future__ import annotations

from dataclasses import dataclass
from functools import partial
from contextlib import suppress
import time
from typing import TYPE_CHECKING, Callable, ContextManager

from model.transfer import TransferStatus

from . import stop_trace
from .command import Command
from .command_reply import CommandReject, CommandReply
from .command_completion import owns_completion_publication
from .queue_dispatch import FOLDER_WRITE_FAILED
from .queue_command import transfer_relative_path
from .stop_command import StopLaunch, StopRoute, idle_stop_confirmed, paired_stop_paths
from .stop_settlement import StopAdmission, StopSettlement

if TYPE_CHECKING:
    from logging import Logger
    from queue import Queue

    from common import Context
    from lftp import Lftp
    from model import ModelFile
    from transfer import RcloneTransferBackend
    from .scan.active_demand import ActiveScanDemand
    from .command_cleanup import CommandProcesses
    from .command_completion import CommandCompletions
    from .download_start_lifecycle import DownloadStartLifecycle
    from .folder_commands import FolderResumeStore, FolderWriteScheduling
    from .lftp_operation_owner import LftpOperationOwner
    from .lftp_status_intake import LftpStatusState
    from .placement_paths import PlacementPaths
    from .queue_dispatch_registry import QueueDispatchRegistry
    from .queue_retry import DeferredQueueIntent, DeferredQueueOwner
    from .queue_retry_scheduler import QueueRetryScheduler
    from .startup_resume import StartupStageReads


@dataclass(frozen=True)
class StopExecution:
    pending: QueueDispatchRegistry
    starts: DownloadStartLifecycle
    markers: set[str]
    intents: DeferredQueueOwner
    status: LftpStatusState
    refresh_generation: int | None
    epochs: dict[str, int]
    context: Context
    logger: Logger
    ingress: Queue[Command]
    operations: LftpOperationOwner
    demand: ActiveScanDemand
    placement: PlacementPaths
    persist_path: str | None
    startup_reads: StartupStageReads | None
    processes: CommandProcesses
    command_lock: Callable[[], ContextManager[object]]
    folders: FolderResumeStore
    folder_scheduling: FolderWriteScheduling
    queue_retries: QueueRetryScheduler
    completions: CommandCompletions
    backend: Lftp | RcloneTransferBackend
    asynchronous: bool
    submit: Callable[..., object]
    finish_deferred: Callable[[DeferredQueueIntent], None]
    rollback: Callable[..., object]
    advance: Callable[..., None]
    clear_validation: Callable[[str], None]
    record: Callable[..., None]
    observe: Callable[..., None]
    publication_epoch: int

    def idle_proven(self) -> bool:
        return idle_stop_confirmed(
            self.status.census,
            self.publication_epoch,
            self.status.idle_authoritative,
        )

    def pending_saved(self, file_id: str, folder: tuple[str, tuple[str, str]] | None) -> bool:
        if folder is None or folder[0] != file_id:
            return False
        saved = folder[1]
        request = self.startup_reads.pending_folder(file_id) if self.startup_reads is not None else None
        pending = request is not None and request.saved_identity == saved
        if not pending:
            with self.ingress.mutex:
                pending = any(command.filename == file_id and command.origin == "startup_recovery"
                              and command.action is Command.Action.QUEUE
                              and (command.saved_folder_result is None or
                                   command.saved_folder_result.request.saved_identity == saved)
                              for command in self.ingress.queue)
        return pending and not any(
            status.file_id == file_id and status.state in (TransferStatus.State.QUEUED, TransferStatus.State.RUNNING)
            for status in self.status.rows or ()
        )

    def paths_for(self, file: ModelFile) -> tuple[str | None, str | None, str | None]:
        pair_id = file.path_pair_id
        pair = self.placement.pairs.get(pair_id)
        stage = self.placement.stage(pair_id if pair else None)
        if pair is None:
            return stage, None, None
        assert pair_id is not None
        remote, local = paired_stop_paths(
            transfer_relative_path(file), pair.remote_path,
            self.placement.overrides.get(pair_id, pair.local_path),
        )
        return stage, remote, local

    def pending_delete(self, file_id: str) -> bool:
        with self.command_lock():
            return self.processes.admissions.pending(file_id, Command.Action.DELETE_LOCAL)

    def process(
            self, command: Command, file: ModelFile,
            stopped_queue_ids: set[str], fail: CommandReject,
    ) -> None:
        file_id = file.file_id
        deferred = self.intents.get(file_id)
        pending = self.pending
        if not StopSettlement.join_pending(
                command, file_id, self.operations.operations(), pending,
                deferred.stop_settlement if deferred is not None else None, self.logger,
        ):
            return
        completion = owns_completion_publication(self.completions.pending, self.completions.progress, file_id)
        predecessor, folder = pending.get(file_id), self.folders.for_file(file)
        markers = self.markers
        target = self.persist_path
        launch = StopLaunch.admit(
            command, file, StopAdmission(
                file_id in markers, folder,
                predecessor_sequence=predecessor.operation_sequence if folder and target is not None and predecessor else None,
            ), deferred, completion=completion, pending_dispatch=predecessor is not None,
            active_scan_ready=file_id in self.demand.ready,
            deletion_pending=partial(self.pending_delete, file_id), idle_proven=self.idle_proven,
            saved_startup=partial(self.pending_saved, file_id, folder), paths=partial(self.paths_for, file),
        )
        if isinstance(launch, CommandReply):
            assert launch.error is not None
            fail(command, launch.error, launch.status, file)
        else:
            edit = launch.restart_revocation()
            if target is not None and edit is not None:
                if not self.folder_scheduling.schedule(launch, target, edit):
                    fail(command, *FOLDER_WRITE_FAILED, file)
            else:
                self.finish(launch, stopped_queue_ids, fail)

    def finish(
            self, launch: StopLaunch,
            stopped_queue_ids: set[str], fail: Callable[[Command, str, int, ModelFile], None],
    ) -> None:
        def submit(sequence: int):
            return partial(self.submit, "stop", file_id=launch.file.file_id, operation_sequence=sequence) if self.asynchronous else None

        command, file, route = launch.command, launch.file, launch.route
        file_id = file.file_id
        lifecycle_before = None
        if route is StopRoute.TRANSFER:
            lifecycle_before = self.starts.snapshot(file_id)
            with suppress(Exception):
                self.observe(
                    "stop", file_id, file.name, file.path_pair_id, file.is_dir, getattr(file.state, "name", file.state),
                    launch.observed_stage, launch.admission.marker_before,
                )
        edit = launch.restart_revocation()
        if edit is not None and not self.folders.write(edit.file_id, edit.identity, stopped_id=file_id):
            fail(command, "Folder restart intent could not be revoked", 503, file)
            return
        stop = launch.claim(
            file_id, self.pending, self.starts, self.markers,
            stopped_queue_ids, lifecycle_before,
        )
        admission = stop.admission
        if route is StopRoute.DEFERRED_QUEUE:
            # Deferred cancellation owns the marker without advancing the transfer epoch.
            with self.command_lock():
                self.processes.preserve_stop_marker(file_id)
            deferred = launch.cancel_deferred(
                stop, time.monotonic(), self.refresh_generation,
                self.epochs.get(file_id, 0),
                self.queue_retries.retire, self.record, fail,
            )
            if deferred is not None:
                self.finish_deferred(deferred, (command, file))
            return

        waiting = False
        if route is StopRoute.TRANSFER:
            sequence = self.pending.next_sequence(file_id)
            dispatch = launch.dispatch_kill(self.backend, stop, submit(sequence))
            if dispatch.error is not None:
                launch.reject_kill(stop, dispatch, sequence, self.folder_scheduling.park_stop_restore, self.rollback, fail)
                return
            waiting = dispatch.outcome == "pending"
            stop_trace.transition(self.context,
                file_id, source="stop", marker_before=admission.marker_before, marker_after=True,
                backend_outcome=dispatch.outcome, marker_observed=True, operation_sequence=sequence,
                message="transfer_stop_marker_transition", stop_poll_correlation=dispatch.poll_correlation,
            )
        elif route is StopRoute.PENDING_COMPLETION:
            self.completions.consume(file_id)
        self.advance(file_id, explicit_stop=route is not StopRoute.PENDING_COMPLETION)
        if route is StopRoute.SAVED_STARTUP:
            self.folders.clear_presentation(file_id)
        else:
            self.status.refresh_at()
        if route is StopRoute.PENDING_COMPLETION:
            stop_trace.transition(self.context,
                file_id, source="stop", marker_before=admission.marker_before, marker_after=True,
                backend_outcome="success", marker_observed=True, rejection_reason="none",
                message="transfer_stop_pending_completion",
            )
        elif route is StopRoute.TRANSFER:
            launch.record_dispatch(self.record)
        self.clear_validation(file_id)
        if not waiting:
            StopSettlement.publish_success(
                stop.take_callbacks() or [], self.logger, self.record, (command, file),
                None if route is StopRoute.TRANSFER else route.value,
            )
