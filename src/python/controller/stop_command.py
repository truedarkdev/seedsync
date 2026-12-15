"""Choose and dispatch one Stop before native settlement owns its result."""

from __future__ import annotations

from contextlib import suppress
from dataclasses import dataclass, replace
from enum import Enum
import os
import secrets
import time
from typing import TYPE_CHECKING, Callable, Literal, Mapping, Protocol

from lftp import Lftp, LftpError, LftpJobStatusParserError
from lftp import lftp as native_lftp
from model import ModelFile
from transfer import RcloneTransferError

from . import stop_trace
from .command_reply import CommandReject, CommandReply
from .controller_persist import FolderIntentWrite
from .queue_retry import DeferredQueueRetirement
from .stop_settlement import StopAdmission, StopRestore, StopSettlement

if TYPE_CHECKING:
    from transfer import RcloneTransferBackend

    from .command import Command
    from .command_reply import CommandRecorder
    from .download_start_lifecycle import DownloadStartLifecycle, DownloadStartLifecycleEntry
    from .lftp_status_intake import LftpStatusState
    from logging import Logger
    from .queue_dispatch_registry import QueueDispatchRegistry
    from .queue_retry import DeferredQueueIntent
    from .queue_retry_scheduler import QueueRetryScheduler


class SubmitStop(Protocol):
    def __call__(self, send: Callable[[], object], *, stop: StopSettlement, stop_poll_correlation: str | None) -> bool: ...


class RollbackStop(Protocol):
    def __call__(self, file_id: str, admission: StopAdmission, *, backend_outcome: str,
                 rejection_reason: str, sequence: int, poll_correlation: str | None) -> None: ...


class StopRoute(Enum):
    DEFERRED_QUEUE = "deferred_queue_cancel"
    SAVED_STARTUP = "saved_startup_queue_cancel"
    PENDING_COMPLETION = "pending_completion_cancel"
    TRANSFER = "lftp_kill"


class StopRefusal(Enum):
    NOT_ACTIVE = "File '{}' is not Queued or Downloading"
    NOT_STOPPABLE = "File '{}' could not be stopped"
    DELETE_PENDING = "Local deletion is still pending; Stop was rejected"


def plan_stop(
        file: ModelFile, *, pending_dispatch: bool, deferred_queue: bool,
        pending_completion: bool, retry_stopped: bool, active_scan_ready: bool,
        deletion_pending: Callable[[], bool], idle_proven: Callable[[], bool], saved_startup: Callable[[], bool],
) -> StopRoute | StopRefusal:
    if deferred_queue and not pending_dispatch:
        return StopRoute.DEFERRED_QUEUE
    if pending_completion:
        if deletion_pending():
            return StopRefusal.DELETE_PENDING
        return StopRoute.PENDING_COMPLETION if not pending_dispatch and idle_proven() else StopRoute.TRANSFER
    if pending_dispatch:
        return StopRoute.TRANSFER
    if file.is_dir and file.state != ModelFile.State.DOWNLOADING and saved_startup():
        return StopRefusal.DELETE_PENDING if deletion_pending() else StopRoute.SAVED_STARTUP
    if retry_stopped:
        return StopRoute.TRANSFER
    if file.state not in (ModelFile.State.DOWNLOADING, ModelFile.State.QUEUED):
        return StopRefusal.NOT_ACTIVE
    return StopRoute.TRANSFER if file.is_stoppable or active_scan_ready else StopRefusal.NOT_STOPPABLE


def idle_stop_confirmed(census: object, epoch: int, idle_authoritative: bool) -> bool:
    return (isinstance(census, tuple) and len(census) == 5 and census[0] == () and
            census[1] is True and census[2] is True and census[3] == epoch and idle_authoritative is True)


def paired_stop_paths(relative_path: str, remote_root: str, staging_root: str) -> tuple[str, str]:
    # Native PGET names the temporary file in STATUS. Match its directory
    # locally and the exact remote path to keep sibling jobs outside this Stop.
    return "/".join((remote_root.rstrip("/"), relative_path)), os.path.join(
        staging_root, *relative_path.split("/")[:-1],
    )


@dataclass(frozen=True)
class StopLaunch:
    command: Command
    file: ModelFile
    route: StopRoute
    admission: StopAdmission
    deferred: DeferredQueueIntent | None = None
    completion: bool = False
    observed_stage: str | None = None
    remote_path: str | None = None
    local_path: str | None = None

    @classmethod
    def admit(
            cls, command: Command, file: ModelFile, observed: StopAdmission, deferred: DeferredQueueIntent | None,
            *, completion: bool, active_scan_ready: bool, deletion_pending: Callable[[], bool],
            idle_proven: Callable[[], bool], saved_startup: Callable[[], bool],
            paths: Callable[[], tuple[str | None, str | None, str | None]], pending_dispatch: bool,
    ) -> StopLaunch | CommandReply:
        route = plan_stop(
            file, pending_dispatch=pending_dispatch, deferred_queue=deferred is not None, pending_completion=completion,
            retry_stopped=observed.marker_before, active_scan_ready=active_scan_ready, deletion_pending=deletion_pending,
            idle_proven=idle_proven, saved_startup=saved_startup,
        )
        if isinstance(route, StopRefusal):
            return CommandReply(route.value.format(command.filename), 409)
        stage = remote = local = None
        if route is StopRoute.TRANSFER:
            try:
                stage, remote, local = paths()
            except LftpError as error:
                return CommandReply(f"Transfer backend error: {error}", 500)
        return cls(command, file, route, observed, deferred=deferred, completion=completion,
                   observed_stage=stage, remote_path=remote, local_path=local)

    def saved(self, *, retire_previous: bool) -> StopLaunch:
        admission = self.admission
        return replace(self, admission=replace(
            admission, durable_folder_stop=True, folder_resume=None if retire_previous else admission.folder_resume,
        ))

    def restart_revocation(self) -> FolderIntentWrite | None:
        folder = self.admission.folder_resume
        if folder is not None and not self.admission.durable_folder_stop:
            return FolderIntentWrite(folder[0], None, (self.file.file_id, True))
        return None

    def claim(
            self, file_id: str, pending: QueueDispatchRegistry, starts: DownloadStartLifecycle, markers: set[str],
            stopped_in_turn: set[str], download_start: DownloadStartLifecycleEntry | None,
    ) -> StopSettlement:
        """Publish the Stop with the exact Queue and download state it displaced."""
        markers.add(file_id)
        dispatch = None if self.route is StopRoute.DEFERRED_QUEUE else pending.detach(file_id)
        stopped_in_turn.add(file_id)
        starts.suppress(file_id)
        return StopSettlement(
            list(self.command.callbacks), admission=replace(self.admission, dispatch=dispatch, download_start=download_start),
            remote_path=self.remote_path, pair_id=self.file.path_pair_id, is_dir=self.file.is_dir,
            pending_completion=self.completion,
        )

    def wait_for_cleanup(
            self, stop: StopSettlement, now: float, refresh_generation: int | None, lifecycle_epoch: int,
    ) -> DeferredQueueIntent:
        assert self.route is StopRoute.DEFERRED_QUEUE and self.deferred is not None
        stop.deadline = now + 5.0
        stop.refresh_generation = refresh_generation
        stop.lifecycle_epoch = lifecycle_epoch
        self.deferred.stop_settlement = stop
        return self.deferred

    def cancel_deferred(
            self, stop: StopSettlement, now: float, generation: int | None, lifecycle_epoch: int,
            retire: Callable[[DeferredQueueIntent, str], DeferredQueueRetirement], record: CommandRecorder,
            reject: CommandReject,
    ) -> DeferredQueueIntent | None:
        deferred = self.wait_for_cleanup(stop, now, generation, lifecycle_epoch)
        retirement = retire(deferred, "stopped")
        if retirement is DeferredQueueRetirement.BLOCKED:
            stop.take_callbacks()
            reject(self.command, "Queue stop is waiting for collision cleanup", 409, self.file)
            return None
        self.record_dispatch(record)
        return deferred if retirement is DeferredQueueRetirement.RETIRED else None

    def reject_kill(
            self, stop: StopSettlement, dispatch: StopDispatch, sequence: int,
            park_restore: Callable[[StopRestore], bool], rollback: RollbackStop, reject: CommandReject,
    ) -> None:
        assert dispatch.error is not None
        file_id = self.file.file_id
        admission = stop.admission
        failure = dispatch.error, dispatch.status
        restore = StopRestore.prepare(file_id, sequence, stop, admission, failure, self)
        restoring = restore is not None and park_restore(restore)
        rollback(file_id, replace(admission, folder_resume=None) if restoring else admission,
                 backend_outcome=dispatch.outcome, rejection_reason=dispatch.reason,
                 sequence=sequence, poll_correlation=dispatch.poll_correlation)
        if not restoring:
            stop.take_callbacks()
            reject(self.command, *failure, self.file)

    def dispatch_kill(
            self, backend: Lftp | RcloneTransferBackend, stop: StopSettlement, submit: SubmitStop | None,
    ) -> StopDispatch:
        assert self.route is StopRoute.TRANSFER
        poll = None
        with suppress(Exception):
            if isinstance(backend, Lftp) and native_lftp._lftp_private_status_frame_capture_enabled(
                    "lftp-poll:" + "0" * 16, getattr(backend, "_Lftp__breadcrumb_trace", None)):
                poll = "lftp-poll:" + secrets.token_hex(8)
        name, pair_id = self.file.full_path, self.file.path_pair_id

        def send() -> object:
            trace = {"trace_poll_correlation": poll} if poll else {}
            return backend.kill(name, path_pair_id=pair_id, remote_path=self.remote_path, local_path=self.local_path, **trace)

        try:
            accepted = bool(send() if submit is None else submit(send, stop=stop, stop_poll_correlation=poll))
        except (LftpError, LftpJobStatusParserError, RcloneTransferError) as error:
            return StopDispatch("error", "backend_error", f"Transfer backend error: {error}", 500, poll)
        if accepted:
            return StopDispatch("success" if submit is None else "pending", poll_correlation=poll)
        if submit is not None:
            return StopDispatch("rejected", "executor_unavailable", "Transfer backend is shutting down", 503, poll)
        error = StopRefusal.NOT_STOPPABLE.value.format(self.command.filename)
        return StopDispatch("rejected", "backend_rejected", error, 409, poll)

    def record_dispatch(self, record: CommandRecorder) -> None:
        with suppress(Exception):
            record(self.command, "command_dispatched", {"command": "STOP", "mode": self.route.value}, file=self.file)


@dataclass(frozen=True)
class StopDispatch:
    outcome: Literal["pending", "success", "rejected", "error"]
    reason: Literal["none", "executor_unavailable", "backend_rejected", "backend_error"] = "none"
    error: str | None = None
    status: int = 0
    poll_correlation: str | None = None

@dataclass(frozen=True)
class StopCommands:
    pending: QueueDispatchRegistry
    starts: DownloadStartLifecycle
    markers: set[str]
    retries: QueueRetryScheduler
    status: LftpStatusState
    generation: int | None
    epochs: Mapping[str, int]
    context: object
    logger: Logger

    def finish(
            self, launch: StopLaunch, stopped_queue_ids: set[str], fail: CommandReject, *, backend: Lftp | RcloneTransferBackend,
            submit: Callable[[int], SubmitStop | None], write_revocation: Callable[[FolderIntentWrite, str], bool],
            preserve_marker: Callable[[str], None], finish_deferred: Callable[[DeferredQueueIntent, tuple[Command, ModelFile]], None],
            park_restore: Callable[[StopRestore], bool], rollback: RollbackStop, consume_completion: Callable[[str], object],
            advance: Callable[[str, bool], None], retire_startup: Callable[[str], None], clear_validation: Callable[[str], None],
            record: CommandRecorder, observe_stop: Callable[..., None],
    ) -> None:
        command, file, route = launch.command, launch.file, launch.route
        file_id = file.file_id
        lifecycle_before = None
        if route is StopRoute.TRANSFER:
            lifecycle_before = self.starts.snapshot(file_id)
            with suppress(Exception):
                observe_stop(
                    "stop", file_id, file.name, file.path_pair_id, file.is_dir, getattr(file.state, "name", file.state),
                    launch.observed_stage, launch.admission.marker_before,
                )
        edit = launch.restart_revocation()
        if edit is not None and not write_revocation(edit, file_id):
            fail(command, "Folder restart intent could not be revoked", 503, file)
            return
        stop = launch.claim(
            file_id, self.pending, self.starts, self.markers,
            stopped_queue_ids, lifecycle_before,
        )
        admission = stop.admission
        if route is StopRoute.DEFERRED_QUEUE:
            # Deferred cancellation owns the marker without advancing the transfer epoch.
            preserve_marker(file_id)
            deferred = launch.cancel_deferred(
                stop, time.monotonic(), self.generation,
                self.epochs.get(file_id, 0),
                self.retries.retire, record, fail,
            )
            if deferred is not None:
                finish_deferred(deferred, (command, file))
            return

        waiting = False
        if route is StopRoute.TRANSFER:
            sequence = self.pending.next_sequence(file_id)
            dispatch = launch.dispatch_kill(backend, stop, submit(sequence))
            if dispatch.error is not None:
                launch.reject_kill(stop, dispatch, sequence, park_restore, rollback, fail)
                return
            waiting = dispatch.outcome == "pending"
            stop_trace.transition(self.context,
                file_id, source="stop", marker_before=admission.marker_before, marker_after=True,
                backend_outcome=dispatch.outcome, marker_observed=True, operation_sequence=sequence,
                message="transfer_stop_marker_transition", stop_poll_correlation=dispatch.poll_correlation,
            )
        elif route is StopRoute.PENDING_COMPLETION:
            consume_completion(file_id)
        advance(file_id, route is not StopRoute.PENDING_COMPLETION)
        if route is StopRoute.SAVED_STARTUP:
            retire_startup(file_id)
        else:
            self.status.refresh_at()
        if route is StopRoute.PENDING_COMPLETION:
            stop_trace.transition(self.context,
                file_id, source="stop", marker_before=admission.marker_before, marker_after=True,
                backend_outcome="success", marker_observed=True, rejection_reason="none",
                message="transfer_stop_pending_completion",
            )
        elif route is StopRoute.TRANSFER:
            launch.record_dispatch(record)
        if waiting:
            clear_validation(file_id)
        else:
            clear_validation(file_id)
            StopSettlement.publish_success(
                stop.take_callbacks() or [], self.logger, record, (command, file),
                None if route is StopRoute.TRANSFER else route.value,
            )
