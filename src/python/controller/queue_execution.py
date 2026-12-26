"""Issue one selected Queue request using its scan, durable and transport owners."""

from __future__ import annotations

from collections.abc import Mapping
from contextlib import suppress
from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING, Callable, Protocol

from transfer.observation import requires_census

from . import command_trace
from .child_resume import ChildQueueSource
from .placement_boundary import ChildPublicationBoundary
from .queue_admission import ChildQueueGuard, QueueOwnership, QueueStagingAuthority, RootQueueGuard
from .queue_readiness import QueueAccess
from .queue_command import QueueCommand, QueueDirectoryEvidence, QueueStageEvidence
from .queue_dispatch import QueueLaunch, queue_final_inventory, source_identity as queue_source_identity
from .startup_resume import FileResumePermission

if TYPE_CHECKING:
    from model import ModelFile
    from .command import Command
    from .command_drain import CommandDrain, SelectedCommand
    from .command_reply import CommandReject
    from .download_start_lifecycle import DownloadStartLifecycle
    from .folder_commands import FolderCommandWrites, _FolderWriteCommand
    from .lftp_operation_owner import LftpOperationOwner
    from .lftp_status_intake import LftpStatusState
    from .path_pair_refresh import PathPairRefreshRequests
    from .placement_boundary import PlacementFence
    from .placement_commands import PlacementCommandScope
    from .queue_admission import QueuePublication, StagingPlan, StagingQueueGuard
    from .queue_collision_admission import QueueCollisionAdmission
    from .queue_command import QueueTarget
    from .queue_dispatch import QueueTransport
    from .queue_dispatch_registry import PendingQueueDispatch
    from .queue_retry import DeferredQueueIntent, DeferredQueueRetries
    from .queue_startup import QueueStartup


class StageDispatchCurrent(Protocol):
    def __call__(self, file_id: str, pending: PendingQueueDispatch, guard: StagingQueueGuard,
                 staging_path: str | None, relative_path: str, /) -> QueueStagingAuthority: ...


class RollbackQueue(Protocol):
    def __call__(self, file_id: str, dispatch: PendingQueueDispatch, /, *,
                 revoke_resume: bool, restore_start: bool = True) -> None: ...


@dataclass(frozen=True)
class QueueIssuer:
    writes: FolderCommandWrites
    transport: QueueTransport
    startup: QueueStartup
    operations: LftpOperationOwner
    status: LftpStatusState
    starts: DownloadStartLifecycle
    epochs: Mapping[str, int]
    refresh: PathPairRefreshRequests
    completion_owned: Callable[[str], bool]
    collision_admission: Callable[[], QueueCollisionAdmission]
    staging_plan: Callable[[ModelFile], StagingPlan]
    stage_current: StageDispatchCurrent
    placement_fence: Callable[[PlacementCommandScope], PlacementFence]
    publish_accepted: Callable[[QueuePublication, int | None], bool | None]
    rollback: RollbackQueue

    def finish(
            self, launch: QueueLaunch, stopped_queue_ids: set[str],
            fail: Callable[[Command, str, int, ModelFile | None], None],
    ) -> None:
        command, file, dispatch = launch.command, launch.file, launch.dispatch
        sequence = dispatch.operation_sequence
        waits = self.writes.retries
        intent = waits.intents.for_command(command, file.file_id)
        self.transport.trace.record(file.file_id, "queue_dispatch_boundary", launch.dispatch_trace)
        saving = False

        def publish(publication: QueuePublication) -> None:
            nonlocal saving
            stopped_queue_ids.discard(file.file_id)
            self.startup.record_accepted_folder(launch)
            saving = self.publish_accepted(publication, sequence) is True

        def acknowledge() -> None:
            self.transport.trace.decision(file.file_id, launch.trace_origin, "dispatched", "preflight_clear", dispatch_attempted=True)
            if not saving:
                self.writes.replies.accepted(command, file, "lftp_queue", stopped_marked=launch.stopped_marked)

        launch.settle(
            self.writes.pending, partial(waits.readiness.builder.get_local_source_root, file.file_id),
            rollback=partial(self.rollback, file.file_id, dispatch),
            retire=partial(waits.retire, intent), reject=fail,
            observe=partial(self.transport.observe_submission, file.file_id, sequence,
                            exclusions=bool(launch.exclude_patterns), stopped_marked=launch.stopped_marked),
            publish=publish, acknowledge=acknowledge,
        )

    def read_target(
            self, turn: QueueCommand, intent: DeferredQueueIntent | None, fail: CommandReject,
    ) -> QueueTarget | None:
        file = turn.file
        asynchronous = self.transport.asynchronous
        paths = self.writes.retries.readiness.paths()
        pair = paths.pairs.get(file.path_pair_id)
        stage = paths.stage(file.path_pair_id if pair else None)
        return turn.target(
            intent, self.writes.retries, fail, pair, stage, asynchronous=asynchronous,
            native=asynchronous and requires_census(self.transport.backend),
            submission=partial(self.transport.observe_submission, file.file_id, None, exclusions=False, stopped_marked=False),
            observe_stop=lambda stopped: self.transport.observe_stop(
                "queue_after_stop" if stopped else "queue_fresh", file.file_id, file.name, file.path_pair_id,
                file.is_dir, getattr(file.state, "name", file.state), stage, stopped,
            ),
        )

    def dispatch(
            self, selected: SelectedCommand, drain: CommandDrain[_FolderWriteCommand], retries: DeferredQueueRetries,
            fail: Callable[[Command, str, int, ModelFile | None], None],
    ) -> None:
        """Gather Queue authority and hand one prepared launch to the dispatch owner."""
        command, joined_handoff = selected.command, selected.joined
        pending, waits = self.writes.pending, self.writes.retries
        file, failure = drain.queue_target(selected, pending, retries)
        if failure is not None:
            fail(command, *failure, file)
            return
        if file is None:
            return
        turn = QueueCommand(command, file, waits.intents, pending, self.transport.trace, joined_handoff,
                            lifecycle_epochs=self.epochs)
        readiness = waits.readiness
        ingress = turn.receive(
            waits, fail, startup_proof=partial(self.startup.proof, command, file),
            conflict=lambda selected_file: drain.queue_conflict(selected_file, self.startup.owners),
        )
        if ingress is None:
            return
        intent, stopped, saved = ingress

        def ownership(stop_boundary: bool) -> QueueOwnership:
            return pending.ownership(
                file, self.operations.operations(), recovering=file.file_id in self.startup.owners,
                stop_boundary=stop_boundary, pending_completion=self.completion_owned(file.file_id),
                pending_timeout=max(1, getattr(self.status, "max_age_seconds", 3)),
            )

        coverage = readiness.coverage
        access = QueueAccess(file, command.origin, coverage, readiness.missing_root) if coverage else None
        manual_file = (command.origin == "manual" and not file.is_dir and file.path_pair_id is not None
                       and file.parent is None and file.name == file.full_path
                       and self.transport.asynchronous and requires_census(self.transport.backend))
        admitted = turn.admit(
            readiness.builder, QueueDirectoryEvidence(
                partial(readiness.has_local_proof, file), partial(readiness.reconciled, file.path_pair_id),
                lambda: readiness.missing_root(file, probe=True) is not None,
                partial(waits.request_scan, phase="initial_rescan"),
                partial(readiness.defer_details, file, False),
                partial(access.blocked, probe=not manual_file) if access is not None else None,
                awaiting_scan=(intent is None and file.is_dir and coverage is not None
                               and coverage.awaiting_local_scan(file)),
            ), QueueStageEvidence(
                lambda current: self.read_target(turn, current, fail),
                partial(self.staging_plan, file), waits.timeout,
            ), intent, stopped=stopped, stopped_before=file.file_id in drain.stopped, saved=saved,
            ownership=ownership,
            collisions=waits.collisions,
            preflight=lambda current, collision: self.collision_admission().preflight(file, command, current, collision=collision),
            resolve_paths=waits.resolve_paths, retire=waits.retire,
        )
        admitted = turn.launch_for(
            admitted, fail, accept_owned=self.publish_accepted, reply=self.writes.replies.accepted,
            rejected_waiter=waits.notify_failure,
        )
        if admitted is None:
            return
        target, transport = admitted.target, admitted.transport
        saved_proof, stopped_marked = transport.folder_resume_progress, target.stopped
        operation_sequence = admitted.operation_sequence
        queue_trace_flow_id = self.transport.flow(file.file_id, operation_sequence)
        command_trace.bind_queue_callbacks(command, file.file_id, queue_trace_flow_id)
        local_proof = readiness.local_proof(file) if transport.local_root_proven else None
        local = None
        startup_final = None
        if saved_proof is not None:
            local = readiness.builder.get_local_source_root(file.file_id)
            startup_final = queue_final_inventory(
                readiness.builder, file.file_id, local_proof,
                remote_ready=file.path_pair_id in readiness.read().remote_ready,
            )
        exclude_patterns = self.transport.exclusions(
            file.file_id, file.is_dir, queue_trace_flow_id, path_pair_id=file.path_pair_id,
            local_root_proof=local_proof,
            startup_final=startup_final,
        )
        refresh = self.refresh.generation
        source_identity = queue_source_identity(readiness.builder.get_remote_resume_source_identity(
            file.full_path, file.path_pair_id,
        ))
        permission = self.transport.permission(file.file_id, file.is_dir, source_identity)
        transport_flow_id, queue_diagnostic_recorder = self.transport.capture_diagnostics(
            file.file_id, operation_sequence, queue_trace_flow_id, target.asynchronous,
        )
        transfer, dispatch, exclude_patterns = admitted.prepare(
            refresh, source_identity, permission,
            self.starts.snapshot(file.file_id), exclude_patterns, partial(readiness.folders().selected_remote, file),
        )
        if target.native and stopped_marked and file.is_dir and command.origin == "manual":
            dispatch.stopped_source = readiness.builder.stopped_folder_source(file.file_id)
        staging_guard = dispatch.queue_guard
        # Optional child authority must never change Queue admission.
        with suppress(Exception):
            dispatch.child_source = ChildQueueSource.capture(
                file, command.origin, source_identity, waits.stopped,
                self.epochs, self.refresh.generation,
            )
        if manual_file and access is not None:
            dispatch.queue_guard = RootQueueGuard(command, file, stopped_marked, transport.new_lifecycle)
        elif target.native and permission is FileResumePermission.SOURCE_BOUND and dispatch.child_source is not None:
            dispatch.queue_guard = ChildQueueGuard(
                command, file, stopped_marked, transport.new_lifecycle,
                ChildPublicationBoundary(self.placement_fence(dispatch.child_source.scope),
                                          lambda: True, expected_child_stop=stopped_marked),
            )
        check_authority, authority_refusal = admitted.bind_authority(
            staging_guard, dispatch, saved_folder=partial(self.startup.native_current, local),
            staging=self.stage_current, folder=self.writes.authority.native_current,
        )

        previous_check = check_authority
        if access is not None:
            def check_authority() -> QueueStagingAuthority:
                if access.blocked():
                    return QueueStagingAuthority.CHANGED
                return previous_check() if previous_check is not None else QueueStagingAuthority.CURRENT

        resume_stage = None
        if target.asynchronous and target.native and saved_proof is not None and saved_proof.stage.resume_gaps:
            connections = self.transport.context.config.lftp.num_max_connections_per_dir_file
            if type(connections) is int and connections > 1:
                resume_stage = saved_proof.stage
        queue_lftp = transfer.bind(
            self.transport.backend, exclude_patterns, transport_flow_id, queue_diagnostic_recorder,
            check_authority, authority_refusal=authority_refusal, dispatch=dispatch if not target.asynchronous else None,
            resume_stage=resume_stage,
        )
        submit = partial(self.transport.submission, queue_lftp, file.file_id,
                         dispatch if target.asynchronous else None, queue_diagnostic_recorder)
        launch = QueueLaunch(command, file, dispatch, submit, transfer, stopped_marked,
                              transport, exclude_patterns, startup_final)
        self.writes.start_queue(launch, joined_handoff, drain.stopped, fail, self.finish)
