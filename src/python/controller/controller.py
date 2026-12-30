# Copyright 2017, Inderpreet Singh, All rights reserved.

from __future__ import annotations

from contextlib import ExitStack, suppress
from functools import cached_property, partial
from itertools import chain
from types import MappingProxyType
from typing import Callable, Dict, Mapping, Optional, Protocol, Sequence, Set, cast
from weakref import ref
from threading import RLock
from queue import Queue
from datetime import datetime
import os
import time

# my libs
from .download_history import DownloadHistory
from .scan.access import RootEvidence, ScanAccess
from .scan.authority_state import QueueScanObservations, ScanAuthorityState, read_coverage, scan_read
from .scan.active_demand import ActiveScanDemand
from .scan.final_visibility import FinalMoveVisibility
from .scan.intake import scan_session_token
from .scan.progressive import _ProgressiveScanAccumulator
from . import collision_claim
from .collision_work import (
    CollisionWork, CollisionPreparation, RetryFirstClaim,
)
from .collision_claim import CollisionClaim
from .scan import (
    ScannerProcess,
    RemoteScanLease,
)
from .auxiliary_process import (
    AuxiliaryCommands, AuxiliaryProcess,
)
from .delete_commands import DeleteEffects, DeleteExecution, DeleteScanState, auto_purge_eligible
from .file_event import FileEvent
from .download_start_lifecycle import (
    DownloadStartLifecycle,
)
from .extract import ExtractProcess, ExtractRequest
from .native_child_placement import NativeChildAttempt, NativeChildRecovery
from . import child_placement
from .child_placement import ChildPlacementAuthority as _NativeChildAuthority
from .placement_boundary import (
    AutomaticPlacementAuthority, PublishedPlacementSnapshot, placement_file_snapshot,
    ManualRetryMove as _ManualRetryMove,
)
from .final_folder_presentation import FinalMarkerReads, FinalMoveBindings, FinalMovePublication, final_presentation_sources
from .placement_completion import (
    FinalPublicationReceipt,
)
from .settled_copy_recovery import CopyRecoveryState, SettledCopyRecovery
from .copy_recovery_execution import CopyRecoveryExecution, CopyRecoveryModel, CopyRecoveryResumes
from .placement_projection import PlacementProjection
from .placement_commands import (
    PlacementCommandScope, command_affects_transfer_paths, retry_paths_overlap,
)
from .placement_observation import _MoveMutationTracker as _MoveMutationTracker
from .stage_execution import StageCollision, StageExecution, StageReports, StageScans
from .queue_admission import (
    ChildQueueGuard, QueueGuard, QueuePublication, QUEUE_ADMISSION_CHANGED, RootQueueGuard,
    QueueStagingAuthority as _QueueStagingAuthority, freeze_staging_queue, StagingPlan,
    StagingQueueGuard,
)
from .queue_command import (
    QueueReplies,
)
from .queue_retry import (
    DeferredQueueIntent, DeferredQueueOwner, DeferredQueueRetries,
)
from .root_move_retries import RootMoveRetries
from .child_placement_retries import ChildPlacementRetries
from .child_resume import (
    ChildResumeControls, ChildResumeEvidence, ChildResumeOwner,
)
from .queue_dispatch_registry import (
    PendingQueueDispatch, QueueDispatchRegistry,
)
from .queue_dispatch import (
    QueueTransport, transfer_exclusions,
)
from .queue_collision_admission import QueueCollisionAdmission
from .queue_execution import QueueIssuer
from .queue_startup import QueueStartup, startup_owned_paths
from .queue_status_reconciliation import QueueStatusReconciler, retire_missing_queue_dispatches
from .queue_readiness import QueueReadiness, QueueScanState
from .queue_retry_scheduler import QueueRetryScheduler
from .queue_collision_admission import COLLISION_CLAIM_SCAN_LIMIT as _COLLISION_CLAIM_SCAN_LIMIT
from .observed_lock import ControllerLockMonitor, HOLD_LIMIT_NS, ObservedLock, command_queue
from .owner_decisions import OwnerDecisions
from .pair_activity import CommandActivity, PairActivityReader, PairRelocations, PlacementActivity
from .pair_work import PairWork
from .path_pair_runtime import (
    ActiveScannerRuntime, LocalScannerRuntime, PathPairRuntime,
    PathPairRuntimePaths, RemoteScannerRuntime, fallback_runtime_paths,
    set_active_scanner_files, staging_path,
)
from .retry_execution import RetryMoveExecution, RetryPlacementEffects, RetryScanEvidence
from .retry_move import (
    MoveFromStagingResult, RetryMoveCoordinator, RetryMoveOperations,
)
from .retry_root_proof import (
    RootProofAuthority,
)
from .storage_geometry import linux_mountinfo_roots
from .stop_execution import StopExecution
from .stop_settlement import StopAdmission, StopObserver, StopSettlement
from .startup_config import (
    missing_startup_fields, require_runtime_int, require_runtime_path,
    startup_passwords,
)
from .persist_keys import canonical_scoped_parts, has_persist_marker, marker_paths_for_pair
from . import startup_resume
from .startup_resume import (
    FileResumePermission, StartupRecovery,
    StartupRecoveryActions, StartupRecoveryOwners, StartupRecoveryRoots,
    StartupStageListing,
    file_resume_permission,
)
from . import command_trace, executor_trace
from .archive_trace import ArchiveTrace
from .command import Command as ControllerCommand
from .command_completion import (
    CommandCompletions, CompletionCustody, CompletionPublication, owns_completion_publication, pending_mirror_child,
)
from .command_cleanup import CommandProcess, CommandProcessCleanup, CommandProcesses, DeleteCommand
from .command_drain import AUXILIARY_ACTIONS, CommandDrain, CommandIngress, CommandSequence, CommandTurn, SelectedCommand, ingress_refusal
from .command_targets import CommandTargetPublication
from .command_reply import CommandReject, CommandReply, terminal_replies
from .lftp_operation_owner import (
    LftpAction, LftpCommand, LftpOperationOwner,
)
from .lftp_operation_settlement import (
    LftpCommandRollback, LftpCompletion, LftpOperation as _LftpOperation, LftpSettlementActions,
)
from .lftp_status_intake import LftpStatusState
from .transfer_status_runtime import (
    CensusListeners, StatusPollDiagnostics, StatusPollTransport, StatusPublicationFence, TransferStatusRuntime,
)
from .transfer_settings import TransferSettings
from .validate import ValidateProcess
from .automatic_transfer_authority import AutomaticTransferAuthority
from .transfer_lifecycle import TransferLifecycle, TransferProgressFence, read_lifecycle_epochs
from .stop_display_progress import StopDisplayProgress, StopPeerFences, queue_progress_peers
from .render_admission import RenderAdmission
from .model_updater import ModelUpdater
from . import stop_trace
from .auxiliary_runtime import AuxiliaryRuntime
from .path_pair_activation import (
    PathPairActivation, PathRuntimeEvents, PathRuntimeSources, PathRuntimeStart,
)
from .path_pair_refresh import PathPairRefresh, PathPairRefreshRequests, RefreshProgress, RefreshWork
from .process_shutdown import ProcessShutdown, WorkerHealth
from .runtime_turn import CommandPhases, RuntimeConfiguration, RuntimeModelTurn, RuntimeTurn, RuntimeTurnWork
from .retry_observation import RetryObservations
from .peer_observation import PeerObservations
from .runtime_shutdown import PendingRuntimeCommands, RuntimeShutdown, RuntimeWorkClose, RuntimeWorkersClose, TransferShutdown
from .process_wake import ProcessCadence, ProcessWake, busy, queue_busy, scanners_pending, transfer_active
from .poll_trace import PollTrace
from .final_leaf_inventory import FinalLeafInventory
from .model_builder import ModelBuilder
from . import queue_staging
from .queue_staging import QueueStagingLeaf
from .pending_completion import PendingCompletions
from .pending_completion_floor import PendingCompletionProgress
from .memory_monitor import ControllerMemoryMonitor
from .runtime_diagnostics import (
    MemoryCensus, RuntimeCounters, RuntimePressure, TransferPressure,
    report_remote_worker_failure, PeriodicMemoryObservation, QueueRecoveryObservation,
)
from common import (
    Args, Constants, Context,
    Localization, MultiprocessingLogger, PathPair,
)
from common.exclude_patterns import ExactPathExclusion
from common.breadcrumb_trace import (
    breadcrumb_effectively_enabled as _breadcrumb_effectively_enabled,
)
from common.completion_trace import CompletionTrace
from model import ModelFile, Model
from .errors import ControllerError as ControllerError, ModelPageBusyError as ModelPageBusyError, ModelPageCursorError as ModelPageCursorError
from .model_query import (
    MODEL_LEGACY_SCOPE_ID as MODEL_LEGACY_SCOPE_ID, ModelReadAccess, ModelReads, ModelReadSources,
    model_page_record,
)
from lftp import Lftp, LftpError
from model.transfer import TransferStatus
from transfer.observation import requires_census, uses_serial_worker
from transfer import RcloneTransferBackend, create_transfer_backend, RcloneTransferError
from .controller_persist import ControllerPersist, FolderIntentWrite
from .folder_commands import (
    FolderCommandWrites, FolderResumeStore, FolderWriteAuthority, FolderWriteScheduling,
    _AcceptedGuardedFolderQueue, _FolderWriteCommand,
)
from .folder_write_lifecycle import FolderWrites
from .queue_resets import JournalReset, QueueResets
from .model_summary import model_record_visible_state
from .delete.auto_purge import AutoPurgeCandidates
from system import SystemFile

from .move_reservations import MoveReservations
from .placement_paths import PlacementPaths
from .placement_continuity import PlacementContinuity
from .placement_authority import PlacementAuthority, PlacementCommands
from .child_delivery import ChildDelivery, ChildResults
from .placement_recovery import NativeDirectoryEffects, NativeRecovery, NativeRecoveryMarkers
from .collision_settlement import RetryMergeGate
from .collision_preparation import CollisionPreparationGate, RetryMembership

from .lftp_dispatch import LftpDispatch, DispatchTrace
from .child_resume_proof import ChildResumeProof
from .pending_queue_progress import PendingQueueProgress
from .placement_paths import RetirementJournals
from .controller_events import ControllerEvents

from .collision_evidence import CollisionHandoff, QueueCollisionEvidence, RetryCollisionEvidence
from .queue_telemetry import QueueTelemetry
from .queue_trace import QUEUE_LIFECYCLE_CATEGORY


class _PathPairTransferBackend(Protocol):

    def set_path_pairs(self, path_pairs: list[PathPair]) -> None: ...


class Controller:
    """
    Top-level class that controls the behaviour of the app
    """
    MoveFromStagingResult = MoveFromStagingResult

    __MAX_MOVE_FAILURES = 4
    __MOVE_RETRY_DELAYS = (2, 10, 30)
    # The HTTP caller may stop waiting at 30 seconds. Bound renewal from the
    # time the command is created, including time spent waiting for dispatch.
    _FINALIZED_RETRY_MAX_ENTRIES = 4096
    _FINALIZED_RETRY_MAX_DEPTH = 64
    _FINALIZED_RETRY_INSPECTION_SECONDS = 1.0
    __AUXILIARY_WORKER_IDLE_GRACE_IN_SECS = 2.0
    __AUXILIARY_START_TIMEOUT_IN_SECS = 5.0
    _ACTIVE_PROCESS_INTERVAL_SECONDS = 0.1
    _IDLE_HEALTH_INTERVAL_SECONDS = 10.0
    # The initial scan-authority handoff has its own normal bound.  A later
    # collision rescan keeps its existing generation/failure policy and is
    # intentionally not covered here.
    _DEFERRED_INITIAL_RESCAN_TIMEOUT_IN_SECS = Constants.INITIAL_SCAN_AUTHORITY_TIMEOUT_IN_SECS

    @classmethod
    def _initial_rescan_timeout_seconds(cls) -> float:
        """Return the normal initial scan-authority fence."""
        return float(cls._DEFERRED_INITIAL_RESCAN_TIMEOUT_IN_SECS)

    __context: Context
    __persist: ControllerPersist
    __command_queue: Queue[Controller.Command]
    __model: Model
    __model_builder: ModelBuilder
    __updater: ModelUpdater
    __path_pairs_by_id: dict[str, PathPair]
    __path_pair_staging_paths: dict[str, str]
    __explicit_staging_path_configured: bool
    __active_scanner: ActiveScannerRuntime
    __local_scanner: LocalScannerRuntime
    __remote_scanner: RemoteScannerRuntime
    __active_scan_process: ScannerProcess
    __local_scan_process: ScannerProcess
    __remote_scan_process: ScannerProcess
    __remote_scan_lease: Optional[RemoteScanLease]
    __lftp: Lftp | RcloneTransferBackend
    __mp_logger: MultiprocessingLogger
    __active_downloading_file_names: list[tuple[str, Optional[str], Optional[str]]]
    __active_extracting_file_names: list[tuple[str, Optional[str], Optional[str]]]
    __prev_downloading_file_names: set[tuple[str, Optional[str], Optional[str]]]
    _pending_completions: PendingCompletions
    __pending_completion_progress: PendingCompletionProgress
    _root_retries: RootMoveRetries
    _move_attempts: MoveReservations
    __malformed_status_only_file_ids: set[str]
    _auto_purge: AutoPurgeCandidates
    _lftp_status: LftpStatusState
    __command_processes: CommandProcesses
    download_starts: DownloadStartLifecycle
    __stop_resume_trace_cycle_id: int

    # ModelUpdater intentionally shares this controller-owned runtime state.
    # The explicit mangled aliases describe that combined strict boundary
    # without adding a public interface or changing the runtime representation.
    _Controller__context: Context
    _Controller__persist: ControllerPersist
    _Controller__model: Model
    _Controller__model_builder: ModelBuilder
    _Controller__path_pairs_by_id: dict[str, PathPair]
    _Controller__active_scan_process: ScannerProcess
    _Controller__local_scan_process: ScannerProcess
    _Controller__remote_scan_process: ScannerProcess
    _Controller__lftp: Lftp | RcloneTransferBackend
    _Controller__active_downloading_file_names: list[tuple[str, Optional[str], Optional[str]]]
    _Controller__active_extracting_file_names: list[tuple[str, Optional[str], Optional[str]]]
    _Controller__prev_downloading_file_names: set[tuple[str, Optional[str], Optional[str]]]
    _Controller__pending_completion_progress: PendingCompletionProgress
    _Controller__malformed_status_only_file_ids: set[str]
    _Controller__model_lock: RLock
    _Controller__MAX_MOVE_FAILURES: int
    _Controller__MOVE_RETRY_DELAYS: tuple[int, ...]

    Command = ControllerCommand
    CommandProcessWrapper = CommandProcess

    _MAX_CONCURRENT_COMMAND_PROCESSES = 8
    _MAX_PENDING_DELETE_COMMANDS = _MAX_CONCURRENT_COMMAND_PROCESSES * 2
    _MAX_DUPLICATE_DELETE_WAITERS = _MAX_CONCURRENT_COMMAND_PROCESSES
    _DELETE_COMMAND_STALE_TIMEOUT_IN_SECS = 10 * 60

    def __set_transfer_path_pairs(self, path_pairs: list[PathPair]) -> None:
        backend = cast(_PathPairTransferBackend, self.__lftp)
        backend.set_path_pairs(path_pairs)

    def __transfer_exclude_patterns(
            self, file_id: str, is_dir: bool, flow_id: Optional[str] = None,
            path_pair_id: Optional[str] = None,
            local_root_proof: Optional[tuple[SystemFile, str, int]] = None,
            startup_final: FinalLeafInventory | None = None,
    ) -> str | list[str | ExactPathExclusion]:
        remote = self.scan_authority.remote
        selected = canonical_scoped_parts(file_id)
        ready = path_pair_id in remote
        if not ready and selected is not None and selected[0] == path_pair_id:
            ready = self.scans.remote_present(*selected)
        return transfer_exclusions(
            file_id, is_dir, self._transfer_settings.exclude_patterns, builder=self.__model_builder,
            remote_ready=ready, trace=self.queue_events.trace(),
            flow_id=flow_id, local_root_proof=local_root_proof, startup_final=startup_final,
        )

    def __queue_staging_plan(
            self, file: ModelFile, wait_for_local_scan: bool = False,
    ) -> StagingPlan:
        return freeze_staging_queue(
            file, self.scans.check(file, allow_reconciled=True), self.__model_builder, wait_for_local_scan,
            current_census=self._completion_custody().census_current,
            pending_census=lambda: self.__lftp_owner.status_future is not None and not self._lftp_status.retry_active
            and self.__lftp.last_status_poll_healthy is True and isinstance(self._lftp_status.rows, list),
            scope_clear=self.__queue_staging_scope_clear, remote_source=self._folder_resume().selected_remote,
            paths_for=self._folder_resume().paths_for, endpoint=self._folder_resume().endpoint,
        )

    def __queue_staging_scope_clear(
            self, name: str, pair_id: Optional[str], file_id: str, leaves: tuple[QueueStagingLeaf, ...],
            *, own_dispatch: bool = False, coalescing: bool = False,
    ) -> bool:
        owner_ids = set(self.__deferred_queue_intents) | self._pair_work.dispatching
        owner_ids.discard(file_id)
        owner_ids.update(self.__pending_queues, self.__child_resumes)
        if own_dispatch:
            owner_ids.discard(file_id)
        with self.__command_queue.mutex:
            for command in self.__command_queue.queue:
                if command_affects_transfer_paths(command) and \
                        not (coalescing and command.action is Controller.Command.Action.QUEUE and command.filename == file_id):
                    owner_ids.add(command.filename)
        owner_ids.update(wrapper.file_id for wrapper in self.__command_processes)
        return queue_staging.scope_is_clear(
            name, pair_id, leaves, chain(owner_ids, (status.file_id for status in self._lftp_status.rows)),
            self.__lftp_owner.non_status_file_ids(except_queue=file_id if own_dispatch else None),
            self.__persist.stopped_file_names,
        )

    def __queue_staging_dispatch_current(
            self, file_id: str, pending: PendingQueueDispatch, guard: StagingQueueGuard,
            staging_path: str | None, relative_path: str,
    ) -> _QueueStagingAuthority:
        return guard.authorize(
            staging_path, relative_path, self.decisions,
            HOLD_LIMIT_NS / 1_000_000_000,
            lambda: guard.selection_is_current(
                file_id, pending, self.__pending_queues, generation=self._path_pair_refresh.generation,
                refreshing=self._path_pair_refresh.requested, closing=self.__lftp_owner.closing,
                reconciled={pending.path_pair_id} if self.scans.remote_covered(guard.file) else set[str | None](),
                source=partial(self._folder_resume().selected_remote, guard.file),
                scope_clear=partial(self.__queue_staging_scope_clear, pending.name, pending.path_pair_id,
                                    file_id, guard.plan.leaves, own_dispatch=True),
            ),
        )

    @property
    def missing_startup_fields(self) -> tuple[str, ...]:
        """The fields that prevented this Controller instance from starting."""
        return self.__missing_startup_fields

    def __record_startup_failure(self, error_message: str) -> None:
        self._shutdown.startup_error = error_message
        self.__context.status.server.up = False
        self.__context.status.server.error_msg = error_message
        self.logger.error(error_message)
        self.__ssh_password = self.__transfer_password = None
        self.__staging_path = ""
        self.__explicit_staging_path_configured = False
        # Lifecycle entry points reject this state before using config-bound resources.
        self.__lftp = cast(Lftp | RcloneTransferBackend, None)
        self.__legacy_local_path = self.__legacy_remote_path = cast(str, None)
        self.__remote_scan_lease = None
        self.__active_scanner = cast(ActiveScannerRuntime, None)
        self.__local_scanner = cast(LocalScannerRuntime, None)
        self.__remote_scanner = cast(RemoteScannerRuntime, None)
        self.__active_scan_process = self.__local_scan_process = self.__remote_scan_process = cast(ScannerProcess, None)
        self._auxiliary.extract = cast(AuxiliaryProcess[ExtractProcess], None)
        self._auxiliary.validate = cast(AuxiliaryProcess[ValidateProcess], None)
        self.__mp_logger = cast(MultiprocessingLogger, None)

    def __init__(self,
                 context: Context,
                 persist: ControllerPersist, *,
                 persist_controller_state: Optional[Callable[[], None]] = None,
                 controller_persist_path: str | None = None,
                 retain_runtime: Callable[[], Callable[[], None] | None] | None = None):
        self.__context = context
        self.__persist = persist
        self.__persist_controller_path = controller_persist_path
        self.__persist_controller_state = (partial(persist.to_file, controller_persist_path)
                                           if controller_persist_path is not None else persist_controller_state)
        self.__settled_copies = SettledCopyRecovery()
        self.logger = context.logger.getChild("Controller")
        self._shutdown = ProcessShutdown(self.logger)
        self.__bind_runtime_schedule()
        self._collisions = CollisionWork(self.wake_process, self.logger)
        self._auxiliary = AuxiliaryCommands()
        self._queue_resets = QueueResets(self.wake_process)
        self.__folder_writes = FolderWrites[_FolderWriteCommand, Controller.Command](persist, self.wake_process, self.logger)
        self.__command_processes = CommandProcesses(self.wake_process, self._MAX_CONCURRENT_COMMAND_PROCESSES)
        status_start = ObservedLock("status_start", self.logger)
        self.peer_observations = PeerObservations()
        self.__lftp_owner = LftpOperationOwner(lambda: self.wake_process(), start_fence=status_start,
                                               request_observer=self.peer_observations.request)
        self._lftp_status = self.__lftp_owner.status
        # Diagnostic-only lineage for the current PTY status poll.
        self._poll_trace = PollTrace()
        self.__bind_transfer_status()
        self.__pending_queues = QueueDispatchRegistry()
        self.__native_children = NativeChildRecovery[_NativeChildAuthority](self.wake_process)
        self.__archive_trace = ArchiveTrace(self.logger, "controller", getattr(context, "breadcrumb_trace", None))
        selected = os.environ.get("SEEDSYNC_TEMP_DIAG_FILE_ID")
        self.events = ControllerEvents(
            lambda: getattr(self.__context, "breadcrumb_trace", None), selected if selected and selected.strip() else None,
        )
        trace = getattr(self.__context, "breadcrumb_trace", None)
        self.__queue_executor_info_emitter = executor_trace.emitter_for(trace)

        # The command queue
        queue_lock = ObservedLock("command_queue", self.logger)
        self.__command_queue = command_queue(queue_lock)
        self._command_sequence = CommandSequence()
        self.__command_flow_lock = ObservedLock("command_flow", self.logger)
        # Runtime-only Queue intents waiting for collision comparison or a
        # generation-fenced scoped rescan.  The map is bounded by file id and
        # is never persisted as transfer intent.
        self.__deferred_queue_intents = DeferredQueueOwner()
        self._pair_work = PairWork()
        self.__work_state_lock = ObservedLock("work_state", self.logger, reentrant=True)
        self.__retry_moves = self.__make_retry_moves()

        # The model
        listeners_lock = ObservedLock("model_listeners", self.logger)
        self.__model = Model(self.__persist.folder_resume_intents, listeners_lock=listeners_lock)
        self.__model.start_download_snapshots()
        self.__model.set_base_logger(self.logger)
        completion_trace = CompletionTrace(getattr(context, "breadcrumb_trace", None))
        self.__model.set_completion_provenance_diagnostics(completion_trace.provenance_enabled, completion_trace.provenance)
        # Lock for the model. Listeners may re-enter controller model access
        # while the model updater is mutating the model, so this must be reentrant.
        self.__model_lock = ObservedLock("model", self.logger, reentrant=True)
        subscriptions = ObservedLock("model_subscriptions", self.logger)
        self.__bind_model_reads(subscriptions)
        self.__persist_state_lock = persist.state_lock_for_monitor(self.logger)
        refresh = ObservedLock("path_refresh", self.logger)
        settings = ObservedLock("transfer_settings", self.logger)
        moves = ObservedLock("move_reservations", self.logger)
        self.__lock_monitor = ControllerLockMonitor(
            (self.__work_state_lock, self.__model_lock, listeners_lock, self.__command_flow_lock,
             self.__persist_state_lock, self.decisions.admission, refresh, settings, moves, queue_lock, status_start,
             subscriptions),
            getattr(context, "performance_diagnostics", None),
        )
        self.lock_observations = self.__lock_monitor.observations
        self.__progress_publication_epoch = 0
        self.download_starts = DownloadStartLifecycle()
        self._path_pair_refresh = PathPairRefreshRequests(refresh)
        self._transfer_settings = TransferSettings(lock=settings)

        # Model builder
        self.__model_builder = ModelBuilder(publish_rendered_roots=False)
        self.__model_builder.set_base_logger(self.logger)
        self.__model_builder.set_performance_diagnostics(
            getattr(self.__context, "performance_diagnostics", None)
        )
        # Keep one shared emitter wired at all times; its process-safe gate
        # makes disabled tracing effectively free and enables hot settings
        # changes without restarting workers or selecting a file.
        self.__model_builder.set_stop_resume_trace_breadcrumb(
            self.__context.breadcrumb_trace.create_emitter()
        )
        self.__stop_resume_trace_cycle_id = 0

        self.__path_pairs_by_id: Dict[str, PathPair] = {}
        self.__path_pair_staging_paths: Dict[str, str] = {}

        # Initialize cold lifecycle state before configuration can refuse startup.
        self.__active_downloading_file_names = []
        self.__active_extracting_file_names = []
        self._active_demand = ActiveScanDemand()
        self._final_moves = FinalMoveVisibility()
        # Keep completed transfers visible until the model reaches a terminal state.
        self.__prev_downloading_file_names = set()
        self._pending_completions = PendingCompletions()
        self.__pending_completion_progress = PendingCompletionProgress()
        self._root_retries = RootMoveRetries()
        self.__child_retries = ChildPlacementRetries(self.__MOVE_RETRY_DELAYS)
        self._move_attempts = MoveReservations(lock=moves)
        self._retain_runtime = retain_runtime
        self.__malformed_status_only_file_ids = set()
        self._auto_purge = AutoPurgeCandidates()
        self.__child_resumes = ChildResumeOwner()
        self._startup_recovery = StartupRecovery()
        self.__startup_recovery_owners = StartupRecoveryOwners()
        self.__memory_monitor = ControllerMemoryMonitor(self.logger.getChild("MemoryMonitor"))

        self.process = self.runtime_turn.run

        config = self.__context.config
        startup_args = getattr(context, "args", None)
        self.__missing_startup_fields = missing_startup_fields(
            config, Args() if startup_args is None else startup_args, getattr(context, "path_pair_manager", None),
        )
        if self.__missing_startup_fields:
            self.__record_startup_failure(
                Localization.Error.SETTINGS_INCOMPLETE_FIELDS.format(", ".join(self.__missing_startup_fields))
            )
            return

        lftp_cfg = config.lftp
        self.__ssh_password, self.__transfer_password = startup_passwords(lftp_cfg)
        self.__remote_scan_lease = RemoteScanLease.create()

        # Preserve the configured legacy roots independently from the runtime
        # fallback. The latter follows the first enabled pair and must return
        # to these configured values when no pairs remain enabled.
        self.__configured_legacy_local_path = lftp_cfg.local_path
        self.__configured_legacy_remote_path = lftp_cfg.remote_path
        enabled_path_pairs = self.path_runtime.enabled_pairs()
        self.__legacy_local_path, self.__legacy_remote_path = fallback_runtime_paths(
            enabled_path_pairs, (self.__configured_legacy_local_path, self.__configured_legacy_remote_path),
        )

        self.__explicit_staging_path_configured = bool(
            isinstance(lftp_cfg.staging_path, str) and lftp_cfg.staging_path.strip()
        )
        self.__staging_path = staging_path(self.__legacy_local_path, lftp_cfg.staging_path)

        with ExitStack() as resources:
            # Lftp
            try:
                self.__lftp = create_transfer_backend(lftp_cfg, self.__transfer_password, self.__ssh_password)
                resources.callback(self._shutdown.attempt, "unstarted transfer backend", self.__lftp.exit)
                if isinstance(self.__lftp, RcloneTransferBackend):
                    self.__lftp.start_launch_workers(self.wake_process)
                self.__lftp.set_base_logger(self.logger)
                breadcrumb_setter = getattr(self.__lftp, "set_breadcrumb_trace", None)
                if callable(breadcrumb_setter):
                    breadcrumb_setter(self.__context.breadcrumb_trace.create_emitter())
                self.__lftp.set_base_remote_dir_path(self.__legacy_remote_path)
                self.__lftp.set_base_local_dir_path(self.__staging_path)
                self._transfer_settings.apply(self.__lftp, config, startup=True)
            except (LftpError, RcloneTransferError) as exc:
                self.__record_startup_failure(str(exc))
                return

            try:
                self.path_runtime.activate(enabled_path_pairs)
            except Exception as exc:
                self.path_runtime.mark_error(
                    "Path pair runtime activation failed: {}".format(exc)
                )
                self.logger.exception(
                    "Path pair runtime activation failed during controller initialization; "
                    "continuing without enabled path pairs"
                )
                self.path_runtime.activate([])

            # ExitStack captures this candidate only. Register every resource as it is created.
            runtime = self.path_runtime.capture()
            resources.callback(self._shutdown.close_scanners, runtime)
            self.__mp_logger = MultiprocessingLogger(self.logger)
            resources.callback(self._shutdown.attempt, "mp logger stop", self.__mp_logger.stop)
            runtime.set_mp_log_queue(self.__mp_logger.queue, self.__mp_logger.log_level)
            auxiliary = AuxiliaryRuntime.allocate(
                self.__context, self.path_runtime.paths, self.__ssh_password, self.__mp_logger, self._shutdown,
                self.logger, self.wake_process, extract_process=ExtractProcess, validate_process=ValidateProcess,
            )
            self._auxiliary.extract, self._auxiliary.validate = auxiliary.extract, auxiliary.validate
            resources.callback(self._shutdown.close_auxiliary, auxiliary.extract, auxiliary.validate)

            self._collisions.epoch += 1
            self._lftp_status.configure(require_runtime_int(
                config.controller.interval_ms_downloading_scan, "Controller.interval_ms_downloading_scan",
            ))
            self.__updater = ModelUpdater(self, archive_trace=self.__archive_trace)
            self.__updater.sync_persist_to_all_builders()
            self._shutdown.mark_prepared()
            resources.pop_all()

    @property
    def extract_process(self) -> ExtractProcess:
        return self._auxiliary.extract.process

    @property
    def validate_process(self) -> ValidateProcess:
        return self._auxiliary.validate.process

    def __reap_idle_auxiliary_workers(self) -> None:
        extract_pending = bool(self._pair_work.extracting)
        validate_pending = bool(self._pair_work.validating)
        AuxiliaryRuntime(self._auxiliary.extract, self._auxiliary.validate).reap_idle(
            extracting=extract_pending, validating=validate_pending, grace=self.__AUXILIARY_WORKER_IDLE_GRACE_IN_SECS,
        )

    def __uses_async_lftp_owner(self) -> bool:
        """Only the real LFTP backend owns its PTY through this executor."""
        return uses_serial_worker(self.__lftp)

    def __submit_lftp_operation(
            self,
            action: LftpAction,
            operation: Callable[[], object],
            file_id: Optional[str] = None,
            operation_sequence: int = 0,
            pending_dispatch: Optional[PendingQueueDispatch] = None,
            diagnostic_recorder: Optional[Callable[[str, dict[str, object]], None]] = None,
            diagnostic_admission_attempted: bool = False,
            stop_poll_correlation: Optional[str] = None,
            stop: Optional[StopSettlement] = None,
            *, status_binding: tuple[int, str | None] | None = None,
    ) -> bool:
        if action == "queue" and diagnostic_recorder is None and not diagnostic_admission_attempted:
            diagnostic_recorder = self.queue_events.lifecycle(
                file_id, operation_sequence,
            )
        dispatch = LftpDispatch(self.__lftp, self.__lftp_owner, self._poll_trace, Controller._dispatch_trace(self))
        return dispatch.submit(
            LftpCommand(action, operation, file_id, operation_sequence, pending_dispatch, stop),
            asynchronous=self.__uses_async_lftp_owner(),
            census=lambda: self._placement_paths.census_roots(),
            current=lambda *args: self.__guarded_child_queue_current(*args),
            diagnostic_recorder=diagnostic_recorder, stop_poll_correlation=stop_poll_correlation,
            status_binding=status_binding,
        )

    def _dispatch_trace(self) -> DispatchTrace:
        return DispatchTrace(self.queue_events.trace(), getattr(self, "_Controller__queue_executor_info_emitter", None))

    def __guarded_child_queue_current(
            self, file_id: str, dispatch: PendingQueueDispatch,
            guarded: ChildQueueGuard,
    ) -> bool:
        def check() -> bool:
            deadline = guarded.command.queue_deadline_monotonic
            return (
                self.__pending_queues.owns(file_id, dispatch)
                and dispatch.queue_guard is guarded
                and (source := dispatch.child_source) is not None
                and self.__is_explicitly_stopped(source.scope.root, dispatch.path_pair_id)
                and self.__model_builder.get_remote_resume_source_identity(dispatch.name, dispatch.path_pair_id)
                    == source.identity
                and self.__file_resume_permission(file_id, False, source.identity) is FileResumePermission.SOURCE_BOUND
                and guarded.boundary.run_if_scope_current()
                and not self.__lftp_owner.closing
                and (deadline is None or time.monotonic() < deadline)
            )

        return self.decisions.decide(check, False)

    def __child_resume_controls(self, scope: PlacementCommandScope, file_id: str) -> ChildResumeControls:
        return ChildResumeControls(
            self.__pending_queues.sequence(file_id),
            self.transfer_lifecycle.epochs.get(ModelFile.build_file_id(scope.root, scope.pair_id), 0),
            self._path_pair_refresh.generation,
            self.__is_explicitly_stopped(scope.root, scope.pair_id),
            self.__is_explicitly_stopped(scope.child, scope.pair_id),
            file_id in self.__pending_queues or file_id in self.__deferred_queue_intents or
            file_id in self._pair_work.dispatching,
        )

    def __child_resume_evidence(self, scope: PlacementCommandScope, file_id: str) -> ChildResumeEvidence:
        pair = scope.pair_id
        tokens = self.scan_authority.tokens
        scanner = self.__local_scan_process
        return ChildResumeEvidence(
            self.__child_resume_controls(scope, file_id), self._lftp_status.rows, self._lftp_status.census,
            self._lftp_status.expires_at, self.__progress_publication_epoch,
            getattr(self.__lftp, "last_status_poll_healthy", False) is True and not self._lftp_status.retry_active,
            pair in self.scan_authority.local, self.scans.remote_present(pair, scope.child),
            tokens["local"].get(pair), self.scans.remote_receipt(pair, scope.child, tokens["remote"]),
            (scanner.session_token, scanner.generation),
        )

    def _resume_proof(self) -> ChildResumeProof:
        return ChildResumeProof(
            self.__child_resumes, self.__pending_queues, self.__model_builder, self.__model,
            self.scans.proof,
            lambda *args: self.__progressive_local_scan_state.current_root_scan_source_with_started_at(*args),
            self.__child_resume_controls, self.__child_resume_evidence,
            lambda: getattr(self.__context, "breadcrumb_trace", None), self.scans,
        )

    def _observe_automatic_placement(
            self, file: ModelFile, regular_proof: dict[str, object] | None,
    ) -> AutomaticPlacementAuthority:
        """Capture the selected publication while the model and refresh locks are held."""
        file_id, pair_id = file.file_id, file.path_pair_id
        pair = self.__get_path_pair(pair_id)
        paths = (pair_id, pair.local_path if pair is not None else self.__legacy_local_path,
                 pair.remote_path if pair is not None else self.__legacy_remote_path,
                 self.__staging_path if pair_id is None else self.__path_pair_staging_paths.get(pair_id),
                 pair_id is None or pair is not None)

        # A scan starting does not change placement authority. Take the live
        # sessions and their adopted result tokens for this pair only.
        tokens = self.scan_authority.tokens
        scans = (("active", scan_session_token(self.__active_scan_process)),
                 ("local", scan_session_token(self.__local_scan_process)), ("local", tokens["local"].get(pair_id)),
                 ("remote", scan_session_token(self.__remote_scan_process)), ("remote", tokens["remote"].get(pair_id)))
        pending = self.__pending_completion_progress.record(file_id).publication
        job: object = pending.job_identity if pending is not None else None
        if regular_proof is not None:
            job = (job, self._pending_completions.regular.record(file_id), id(regular_proof),
                   regular_proof.get("source_identity"), regular_proof.get("scan_session"),
                   regular_proof.get("scan_generation"))

        return AutomaticPlacementAuthority(
            self.__progress_publication_epoch, (self._path_pair_refresh.requested, self._path_pair_refresh.generation),
            paths, self.scan_authority.publication_id, scans, job,
            PublishedPlacementSnapshot.observe(self.__model, file_id), placement_file_snapshot(file), regular_proof,
        )

    @cached_property
    def placement_authority(self) -> PlacementAuthority:
        return PlacementAuthority(
            lambda: PlacementCommands(self.__command_queue, self.__command_processes, self.__command_flow_lock,
                                      self.__is_explicitly_stopped),
            self._path_pair_refresh, self.__persist, self._move_attempts,
            lambda: self.transfer_lifecycle.epochs, self.decisions,
        )

    def _has_retired_child_resume_route(self, root: str, child: str, pair_id: str | None) -> bool:
        return (self.__child_resumes.retired(ModelFile.build_file_id(child, pair_id),
                                            PlacementCommandScope(root, child, pair_id)) and
                self.__is_explicitly_stopped(root, pair_id))

    def __publish_accepted_queue(
            self, publication: QueuePublication, operation_sequence: int | None = None,
            *, after: Callable[[], bool] | None = None,
    ) -> bool:
        target = getattr(self, "_Controller__persist_controller_path", None)
        save_restart = publication.publish(
            operation_sequence, persist=self.__persist, builder=self.__model_builder,
            starts=self.download_starts, status=self._lftp_status,
            max_failures=self.__MAX_MOVE_FAILURES, asynchronous=self.__uses_async_lftp_owner, context=self.__context,
            logger=self.logger, writer=None if target else getattr(self, "_Controller__persist_controller_state", None),
            clear_move_retry=self._clear_move_retry_state, consume_completion=self._command_completions().consume,
        )

        if publication.new_lifecycle:
            # The backend can report this job while its old journal is being
            # reset. Fence the previous job before accepting those reports.
            previous_epoch = self.__progress_publication_epoch
            replacing_read = isinstance(publication, RootQueueGuard) and self.__lftp_owner.status_future is not None
            publication.begin_lifecycle(
                operation_sequence, persist=self.__persist, epochs=self.transfer_lifecycle.epochs,
                visibility=self._final_moves, trace=self.queue_events.trace(), flow=self.events.flow,
                advance=lambda file: self.transfer_lifecycle.advance(
                    file.file_id, queued_file=file, queue_sequence=operation_sequence,
                ),
                publish_visibility=self.final_publication.sync_markers,
            )
            if (replacing_read and operation_sequence is not None and not self.__model_builder.has_changes()
                    and self.__active_scan_process.has_pending_results()):
                self._lftp_status.queue_refresh = (
                    publication.file.file_id, operation_sequence, self.__progress_publication_epoch,
                )
            if isinstance(self.__updater, ModelUpdater):
                self.__updater.carry_queue_checkpoints(publication.file, previous_epoch)

        def finish() -> bool:
            if after is not None and after():
                return True
            if target and save_restart:
                if self._folder_write_scheduling().save_restart(publication, self.__persist, self.transfer_lifecycle.epochs):
                    return True
                self.logger.warning("Could not save folder restart after clearing Stop markers")
            return False

        if not publication.new_lifecycle:
            return finish()
        file = publication.file
        resets = getattr(self, "_queue_resets", None)
        if resets is None:
            self._retirement_journals.reset(file.full_path, file.path_pair_id)
            return finish()
        check = JournalReset.capture(self._placement_paths, file)
        if check is None:
            return finish()
        key = check.key
        epoch = self.transfer_lifecycle.epoch(key)
        generation = self._path_pair_refresh.generation
        pending = self.__pending_queues.get(key)
        if pending is not None and pending.operation_sequence == operation_sequence:
            pending.awaiting_journal = True

        def current() -> bool:
            return (self.transfer_lifecycle.epoch(key) == epoch and self._path_pair_refresh.generation == generation
                    and self.__pending_queues.sequence(key) == operation_sequence)

        def complete(success: bool) -> None:
            self._pair_work.dispatching.discard(key)
            if pending is not None and pending.operation_sequence == operation_sequence:
                pending.awaiting_journal = False
            if not success:
                # The backend already owns this job. A failed reset leaves
                # the journal subject to ordinary guarded placement checks.
                self.logger.warning("Queue journal reset failed or was superseded")
            if not current():
                self._queue_replies().deliver(
                    CommandReply(QUEUE_ADMISSION_CHANGED.message, QUEUE_ADMISSION_CHANGED.status), publication.command)
            elif not finish():
                mode = "lftp_queue" if after is None else None
                self._queue_replies().accepted(publication.command, file, mode, stopped_marked=publication.stopped_marked)
            self.__model_builder.request_rebuild()

        self._pair_work.dispatching.add(key)
        resets.submit(check, current, complete)
        return True

    def __rollback_queue_dispatch(
            self, file_id: str, attempt: PendingQueueDispatch, *,
            revoke_resume: bool, restore_start: bool = True,
    ) -> None:
        if self.__pending_queues.rollback_failed(file_id, attempt, self.download_starts if restore_start else None) and \
                revoke_resume and attempt.folder_resume_intent is not None:
            self._folder_resume().retire(file_id)

    def __rollback_stop_admission(
            self, file_id: str, admission: StopAdmission, *, backend_outcome: str,
            rejection_reason: str, sequence: int, poll_correlation: Optional[str] = None,
    ) -> None:
        marker_before, marker_after = admission.rollback(
            file_id, sequence, self.__persist.stopped_file_names, self.__pending_queues,
            self.download_starts, self._folder_resume().write,
        )
        self._pending_completions.regular.rollback_stop(file_id, sequence, self, marked=marker_after)
        stop_trace.transition(self.__context,
            file_id, source="rollback", marker_before=marker_before, marker_after=marker_after,
            backend_outcome=backend_outcome, marker_observed=marker_after, operation_sequence=sequence,
            rejection_reason=rejection_reason, message="transfer_stop_marker_rollback",
            stop_poll_correlation=poll_correlation,
        )

    def __finish_deferred_stop(
            self, intent: DeferredQueueIntent, trace: tuple[Command, ModelFile] | None = None,
    ) -> None:
        self._queue_retries().notify_failure(intent, *intent.queue_failure)
        stop = intent.stop_settlement
        if stop is None:
            return
        stop.finish_deferred(
            intent.file_id, getattr(getattr(self, "_path_pair_refresh", None), "generation", None),
            self.transfer_lifecycle.epoch(intent.file_id),
            getattr(getattr(self, "_path_pair_refresh", None), "requested", False), self.__context,
            self.logger, self.events.command, self._auxiliary.validate.control_process.clear, trace,
        )

    def _stop_observer(self) -> StopObserver:
        return StopObserver.bind(
            self.__pending_queues, self.logger,
            lambda key: self._command_completions().finish_stop(key),
        )

    def __settle_stops_from_snapshot(self, rows: tuple, healthy: bool,
                                     epoch: int, membership_complete: object) -> None:
        Controller._stop_observer(self).observe(
            self.__lftp_owner.operations(), rows, healthy, epoch, membership_complete, lambda: self._placement_paths.transfer_roots(),
        )

    def __drain_lftp_operations(self) -> None:
        actions = LftpSettlementActions(
            executor_closing=lambda: self.__lftp_owner.closing,
            invalidate_queue_status=lambda: LftpDispatch(
                self.__lftp, self.__lftp_owner, self._poll_trace, Controller._dispatch_trace(self),
            ).invalidate(),
            report=partial(Controller._dispatch_trace(self).report, getattr(self, "_Controller__context", None),
                           self.logger, self.__persist),
            publish_guarded=partial(Controller.__publish_lftp_guarded_queue, self),
            notify_queue_failure=lambda *args: Controller._queue_retries(self).notify_failure(*args),
            accept_child=partial(Controller.__retain_lftp_child_resume, self),
            schedule_stop_poll=partial(Controller.__schedule_lftp_stop_poll, self),
            begin_stop_poll=partial(Controller.__begin_lftp_stop_poll, self),
            stops=Controller._stop_observer(self),
            rollback=partial(Controller.__rollback_lftp_operation, self),
        )
        retired = self.__lftp_owner.settle(self.__pending_queues, actions)
        for operation, completion, dispatch in retired:
            if operation.file_id is not None and dispatch is not None:
                progress = self.__pending_queues.acknowledge_queue(operation.file_id, dispatch, completion)
                if progress is not None:
                    Controller._pending_progress(self).publish(operation.file_id, dispatch, progress)
            recorder = self.queue_events.lifecycle(operation.file_id, operation.operation_sequence)
            if recorder is not None:
                recorder("operation_retired", completion.retirement_trace())

    def _pending_progress(self) -> PendingQueueProgress:
        return PendingQueueProgress(
            self.__pending_queues, self.__model_builder, self.__model,
            lambda file: self._folder_resume().request(
                file, set(), pending_completion=owns_completion_publication(
                    self._pending_completions, self.__pending_completion_progress, file.file_id,
                ), scanner_authority=self.__updater.saved_folder_scan_authority,
            ), lambda: self.__updater.saved_folder_scan_sessions(),
            lambda *args: self.__progressive_remote_scan_state.accepted_root_source(*args),
        )

    def __publish_lftp_guarded_queue(
            self, operation: _LftpOperation, dispatch: PendingQueueDispatch, guarded: QueueGuard,
    ) -> None:
        if not self.__publish_accepted_queue(
                guarded, operation.operation_sequence, after=partial(self.__finish_guarded_queue, operation, dispatch, guarded)):
            self._queue_replies().accepted(guarded.command, guarded.file)

    def __finish_guarded_queue(
            self, operation: _LftpOperation, dispatch: PendingQueueDispatch, guarded: QueueGuard,
    ) -> bool:
        file_id = operation.file_id
        assert file_id is not None
        saving = False
        if isinstance(guarded, StagingQueueGuard) and (identity := dispatch.folder_resume_intent) is not None:
            target = getattr(self, "_Controller__persist_controller_path", None)
            if target is None:
                if not self._folder_resume().write(file_id, identity):
                    dispatch.folder_resume_intent = None
            elif self.__persist.folder_resume_intents.get(file_id) != identity:
                source = dispatch.folder_restart_source
                if source is not None and self._folder_resume().source_current(source, dispatch.path_pair_id, identity[0]) is not None:
                    accepted = _AcceptedGuardedFolderQueue(guarded.command, guarded.file, dispatch.path_pair_id, source, identity[0])
                    saving = self._folder_write_scheduling().schedule(
                        accepted, target, FolderIntentWrite(file_id, identity),
                        custody=partial(queue_staging.has_custody, source.stage_root, source.final_root,
                                        source.name, guarded.plan.leaves),
                    )
                dispatch.folder_resume_intent = None
        if isinstance(guarded, ChildQueueGuard):
            Controller.__retain_lftp_child_resume(self, file_id, dispatch)
        return saving

    def __queue_callback_failed(self) -> None:
        self.logger.warning("Queue callback failed", exc_info=True)

    def __retain_lftp_child_resume(self, file_id: str, dispatch: PendingQueueDispatch) -> None:
        if dispatch.child_source is not None:
            self._resume_proof().retain(file_id, dispatch, self.scan_authority.tokens, self.logger)

    def __schedule_lftp_stop_poll(self, stop: StopSettlement) -> None:
        self._lftp_status.next_poll_at = stop.observation_retry_at(
            self._lftp_status.next_poll_at, self.__lftp_owner.status_future is not None,
            self._lftp_status.retry_seconds, datetime.now(),
        )

    def __begin_lftp_stop_poll(self, stop: StopSettlement) -> None:
        now = time.monotonic()
        handoff = self._lftp_status.peers
        self.__invalidate_transfer_status_locked(set(handoff.jobs) if handoff else None)
        stop.begin_observing(self.__progress_publication_epoch, now)
        self._lftp_status.refresh_at()

    def __rollback_lftp_operation(self, operation: _LftpOperation, completion: LftpCompletion,
                                  predecessor_failed: bool, dispatch: PendingQueueDispatch | None) -> None:
        LftpCommandRollback(
            self.__persist, getattr(self, "_Controller__persist_controller_path", None),
            self.__folder_writes, self.__startup_recovery_owners, self._startup_recovery,
            self._transfer_settings, self._lftp_status, self._poll_trace, lambda command: self.queue_command(command),
        ).apply(
            operation, completion, predecessor_failed, dispatch, queue_rollback=partial(Controller.__rollback_queue_dispatch, self),
            park_stop_restore=lambda restore: self._folder_write_scheduling().park_stop_restore(restore),
            stop_rollback=partial(Controller.__rollback_stop_admission, self),
            settle_stop=Controller._stop_observer(self).settle, retire_startup=lambda key: self._folder_resume().clear_presentation(key),
        )

    def __bind_transfer_status(self) -> None:
        from .omitted_stage import bind_stage_observation

        def observe_children(statuses: list[TransferStatus], census: tuple) -> None:
            self.__child_resumes.observe_census(
                statuses, census, lambda: self._placement_paths.census_roots(), self.__pending_queues.sequence,
            )

        status = TransferStatusRuntime(
            StatusPollTransport(
                lambda: self.__lftp_owner, lambda: self.__lftp, lambda: self.__uses_async_lftp_owner(),
                lambda poll, binding: self.__submit_lftp_operation(
                    "status", bind_stage_observation(self, poll, binding[0]), status_binding=binding,
                ),
            ),
            lambda: self._lftp_status,
            StatusPublicationFence(
                partial(Controller.__consume_settings_change, self),
                lambda: getattr(self, "_Controller__progress_publication_epoch", 0),
            ),
            CensusListeners(
                lambda: self.__child_resumes.clear(), observe_children,
                lambda *args: self.__settle_stops_from_snapshot(*args),
            ),
            StatusPollDiagnostics(lambda: self._poll_trace, lambda: self.__context, lambda: self.logger),
        )
        self._take_lftp_status_poll_correlation = status.take_lftp_status_poll_correlation
        self._lftp_status_authority_context = partial(
            status.status_authority_context, dispatch_count=lambda: len(self.__pending_queues),
        )
        self._get_lftp_status_snapshot = status.poll_snapshot
        self.__start_peer_poll = lambda: (
            (bool(self._pending_completions) or self._lftp_status.render_overrun is not None
             or self._lftp_status.queue_refresh is not None)
            and not self._path_pair_refresh.requested
            and status.start_peer_poll(
                self._pending_completions, self.__is_explicitly_stopped, self.__pending_queues,
                self.__active_downloading_file_names, self._startup_recovery.complete,
                current_row=(self.__model_builder.get_lftp_status if self._pending_completions
                             and len(self.__active_downloading_file_names) >= 2
                             and not self._transfer_settings.pending() and not queue_busy(self.__command_queue) else None),
            )
        )
        self._has_current_complete_lftp_membership = status.has_current_complete_membership
        self._has_current_reserved_launches = status.current_launches

    def _lftp_statuses_with_pending_dispatches(self, statuses: list[TransferStatus]) -> list[TransferStatus]:
        return Controller._pending_progress(self).overlay(statuses, self.__is_explicitly_stopped, self.__get_path_pair)

    def _revoke_changed_saved_folder_queue_progress(self, changed_roots: set[tuple[Optional[str], str]]) -> None:
        Controller._pending_progress(self).revoke(changed_roots)


    @cached_property
    def path_runtime(self) -> PathPairActivation:
        def capture() -> PathPairRuntime:
            return PathPairRuntime(
                PathPairRuntimePaths(
                    self.__path_pairs_by_id, self.__path_pair_staging_paths,
                    (self.__legacy_local_path, self.__legacy_remote_path, self.__staging_path),
                ),
                getattr(self, "_Controller__active_scanner", None),
                getattr(self, "_Controller__local_scanner", None),
                getattr(self, "_Controller__remote_scanner", None),
                getattr(self, "_Controller__active_scan_process", None),
                getattr(self, "_Controller__local_scan_process", None),
                getattr(self, "_Controller__remote_scan_process", None),
            )

        def fallback(local: str, remote: str, stage: str) -> None:
            self.__legacy_local_path, self.__legacy_remote_path, self.__staging_path = local, remote, stage

        def publish(runtime: PathPairRuntime) -> None:
            self.__path_pairs_by_id = runtime.paths.path_pairs
            self.__path_pair_staging_paths = runtime.paths.staging_paths
            fallback(*runtime.paths.fallback_paths)
            self.__active_scanner, self.__local_scanner, self.__remote_scanner = (
                runtime.active_scanner, runtime.local_scanner, runtime.remote_scanner,
            )
            self.__active_scan_process, self.__local_scan_process, self.__remote_scan_process = (
                runtime.active_process, runtime.local_process, runtime.remote_process,
            )

        def replay_markers() -> None:
            if (updater := getattr(self, "_Controller__updater", None)) is not None:
                updater.sync_persist_to_all_builders()

        return PathPairActivation(
            PathRuntimeSources(self.__context, lambda: self.__lftp, lambda: self.__model_builder,
                               lambda: self._auxiliary, capture, publish, fallback),
            PathRuntimeStart(
                lambda: (self.__configured_legacy_local_path, self.__configured_legacy_remote_path),
                lambda: self.__staging_path if self.__explicit_staging_path_configured else None,
                lambda: self.__mp_logger if self._shutdown.started else None, lambda: self.__ssh_password,
                lambda: getattr(self, "_Controller__remote_scan_lease", None),
            ),
            PathRuntimeEvents(replay_markers, lambda: self.notify_model_summary_changed(),
                              lambda pairs: self._pair_work.verify(pairs), self.events.record),
            self._lftp_status, lambda: self._poll_trace,
            settle_scanner=partial(self._shutdown.stop, "retired scanner", terminate=False),
            wake=self.wake_process, logger=self.logger,
        )

    @cached_property
    def scans(self) -> ScanAccess:
        def missing(file: ModelFile, *, probe: bool):
            return queue_staging.missing_root_token(
                file, getattr(self, "_Controller__local_scan_process", None),
                {file.path_pair_id} if self.scans.remote_covered(file) else (), probe=probe,
                pending_completion=self._pending_completions.contains_entry, resolve=self.__resolve_safe_final_move_paths,
                retirement=self._placement_paths.journal,
            )

        return ScanAccess(
            lambda: RootEvidence(
                getattr(self, "_Controller__model_builder", None),
                getattr(self, "_Controller__local_scan_process", None),
                getattr(self, "_Controller__progressive_local_scan_state", None),
                *read_coverage(self),
                getattr(self, "_Controller__progressive_remote_scan_state", None), self.scan_authority.partial,
            ),
            lambda: (getattr(self, "_Controller__local_scan_process", None), getattr(self, "_Controller__remote_scan_process", None)),
            lambda: getattr(self, "_Controller__path_pairs_by_id", {}), missing,
        )

    @cached_property
    def transfer_authority(self) -> AutomaticTransferAuthority:
        return AutomaticTransferAuthority(
            lambda: self._placement_paths, lambda: self.__persist.final_move_succeeded_file_names,
            lambda: self._final_moves.published,
            lambda: getattr(getattr(self, "_path_pair_refresh", None), "generation", 0),
            self.transfer_lifecycle.epoch,
            self.__is_explicitly_stopped, lambda: self.__persist.stopped_file_names, lambda: self._pending_completions,
            lambda: self.__pending_queues,
        )

    @cached_property
    def stop_display(self) -> StopDisplayProgress:
        return StopDisplayProgress(
            StopPeerFences(
                self._lftp_status, lambda: self.__progress_publication_epoch,
                lambda side: getattr(self, f"_Controller__{side}_scan_process", None),
                lambda side: self.scan_authority.tokens.get(side, {}),
                lambda: (self._command_sequence.value, self._path_pair_refresh.generation, self._collisions.epoch),
                self.transfer_lifecycle.epoch,
                partial(owns_completion_publication, self._pending_completions, self.__pending_completion_progress), self.__is_explicitly_stopped,
            ),
            native=lambda: requires_census(self.__lftp), model=lambda: self.__model, builder=lambda: self.__model_builder,
        )

    @cached_property
    def final_publication(self) -> FinalMovePublication:
        controller = ref(self)

        def paths() -> PathPairRuntimePaths | None:
            current = controller()
            if current is None:
                return None
            return PathPairRuntimePaths(
                getattr(current, "_Controller__path_pairs_by_id", {}),
                getattr(current, "_Controller__path_pair_staging_paths", {}),
                (getattr(current, "_Controller__legacy_local_path", None),
                 getattr(current, "_Controller__legacy_remote_path", None), getattr(current, "_Controller__staging_path", None)),
            )

        def refresh() -> tuple[bool, int | None]:
            requests = getattr(controller(), "_path_pair_refresh", None)
            return getattr(requests, "requested", False), getattr(requests, "generation", None)

        def compatible(receipt: FinalPublicationReceipt) -> bool:
            scans = getattr(controller(), "_Controller__progressive_local_scan_state", None)
            return not isinstance(scans, _ProgressiveScanAccumulator) or scans.awaits_post_move_scan(
                *receipt.scope.fence, receipt.completed_at, allow_released=True,
            )

        def unconfirmed() -> set[str]:
            children = getattr(controller(), "_Controller__native_children", None)
            return children.unconfirmed_files() if children is not None else set()

        return FinalMovePublication(
            FinalMoveBindings(paths, refresh,
                              lambda file_id: read_lifecycle_epochs(controller()).get(file_id, 0)),
            FinalMarkerReads(
                lambda: getattr(getattr(controller(), "_Controller__persist", None), "final_move_succeeded_file_names", set()),
                unconfirmed, lambda: getattr(controller(), "_Controller__explicit_staging_path_configured", False),
            ),
            visibility=lambda: getattr(controller(), "_final_moves", None),
            builder=lambda: getattr(controller(), "_Controller__model_builder", None),
            scan_compatible=compatible, wake_active=lambda: getattr(controller(), "_Controller__active_scan_process").force_scan(),
            logger=lambda: getattr(controller(), "logger", None),
        )

    @cached_property
    def transfer_lifecycle(self) -> TransferLifecycle:
        def discard_copy(file_id: str) -> None:
            if (owner := self.placement_continuity.copies) is not None:
                owner.discard(file_id)

        def revoke_child_merge(file_id: str) -> None:
            if (children := getattr(self, "_Controller__native_children", None)) is not None:
                children.revoke_merge_plans(file_id)

        def discard_final(file_id: str) -> None:
            if (sources := final_presentation_sources(self)):
                sources.discard(file_id)

        def evict(file_ids: set[str]) -> None:
            evict_progress = getattr(getattr(self, "_Controller__model_builder", None),
                                     "evict_transfer_progress_for_lifecycle", None)
            if callable(evict_progress):
                evict_progress(file_ids)

        def evict_queued(file_id: str, sequence: int) -> None:
            builder = getattr(self, "_Controller__model_builder", None)
            if isinstance(builder, ModelBuilder):
                shown = self._pending_progress().published_intent(file_id, sequence)
                builder.evict_transfer_progress_for_lifecycle({file_id}, queued=shown)
            else:
                evict({file_id})

        def transition(file_id: str, stopping: bool) -> None:
            builder = getattr(self, "_Controller__model_builder", None)
            if isinstance(builder, ModelBuilder):
                builder.transition_folder_progress(file_id, stopping)
            else:
                evict({file_id})

        return TransferLifecycle(
            TransferProgressFence(
                lambda: self.__model, lambda: self.__persist.display_progress_floors, evict,
                lambda: self.__dict__.get("stop_display"),
                lambda file, epoch, queued, trace: queue_progress_peers(
                    file, self.__model, self._placement_paths, lambda peer: self.scans.ready(peer), epoch,
                    getattr(getattr(self, "_Controller__model_builder", None), "owns_folder_progress", None),
                    self.__updater.queue_peer_denial if queued and type(getattr(self, "_Controller__updater", None))
                    is ModelUpdater else None, trace,
                ),
                self.__invalidate_transfer_status_locked, transition, evict_queued, lambda: RenderAdmission(self, None),
            ),
            discard_root_evidence=(discard_copy, revoke_child_merge,
                                   lambda file_id: self._pending_completions.regular.discard(file_id), discard_final),
            invalidate_child_evidence=(lambda belongs: self.__child_resumes.invalidate_lifecycle(belongs),
                                       lambda belongs: self.__child_retries.invalidate(belongs)),
        )

    def __invalidate_transfer_status_locked(self, peers: set[str] | None = None) -> None:
        """Invalidate the one in-flight status snapshot at a fence boundary."""
        self.__progress_publication_epoch = getattr(self, "_Controller__progress_publication_epoch", 0) + 1
        self._lftp_status.retire(epoch=self.__progress_publication_epoch, peers=peers)
        self.__lftp_owner.discard_status(cancel=True)
        self._poll_trace.correlation = None

    @cached_property
    def pair_relocations(self) -> PairRelocations:
        return PairRelocations(
            self._pair_work, self.decisions, lambda: self.pair_activity, lambda: self.__path_pairs_by_id,
        )

    @cached_property
    def pair_activity(self) -> PairActivityReader:
        return PairActivityReader(
            lambda: (chain(tuple(self.__active_downloading_file_names), tuple(self.__active_extracting_file_names)),
                     self._lftp_status.rows or ()),
            self._pending_completions.snapshot, lambda: self.__pending_queues, self._pair_work,
            PlacementActivity(self._move_attempts, lambda: self._root_retries.deferred, self._auto_purge.pending),
            CommandActivity(lambda: self.__command_flow_lock, lambda: self.__command_processes, lambda: self.__command_queue,
                            lambda key: self.__model.get_file(key)),
        )

    __pending_completion_overlaps_scope = staticmethod(retry_paths_overlap)


    @cached_property
    def path_refresh(self) -> PathPairRefresh:
        def reset_authority() -> None:
            self._collisions.epoch += 1
            self._Controller__last_remote_reconciliation_healthy = False
            self._Controller__last_local_reconciliation_healthy = False
            self.scan_authority.reconcile(set(), set())
            self._active_demand = ActiveScanDemand()
            self._final_moves = FinalMoveVisibility()

        def active_files() -> list[tuple[str, str | None, str | None]]:
            return list(
                getattr(self, "_Controller__active_downloading_file_names", []) +
                getattr(self, "_Controller__active_extracting_file_names", []) +
                list(self._pending_completions.snapshot().entries)
            )

        return PathPairRefresh(
            self._path_pair_refresh, self.path_runtime, self._shutdown,
            RefreshWork((
                lambda: not getattr(getattr(self, "_Controller__native_children", None), "has_rename_permits", lambda: False)(),
                lambda: not self.__settled_copies.projection_due,
                lambda: not self._move_attempts.copy_markers(),
                lambda: not any(move.committing for move in self._move_attempts.manual()),
            ), lambda: self._collisions.cancel_for_refresh(), lambda: self._queue_retries().retire_for_refresh(),
                reset_authority, active_files,
            ),
            RefreshProgress(
                lambda: self.__model_lock, lambda: self.__model, self._lftp_status,
                lambda: getattr(self, "_Controller__progress_publication_epoch", 0), self.__invalidate_transfer_status_locked,
                self.transfer_lifecycle.epoch,
                lambda file: self.__is_explicitly_stopped(file.full_path, file.path_pair_id),
                partial(owns_completion_publication, self._pending_completions, self.__pending_completion_progress),
            ),
            self.wake_process, self.logger,
        )

    def request_lftp_reconfigure(self):
        self._transfer_settings.changed()
        self._lftp_status.refresh_at()
        self.wake_process()

    def __consume_settings_change(self) -> bool:
        """The runtime thread owns poll retirement and model changes."""
        if not self._transfer_settings.take_invalidation():
            return False
        self.__invalidate_transfer_status_locked()
        self.__model.expire_transfer_rates(self.transfer_lifecycle.epoch)
        self._lftp_status.refresh_at()
        return True

    @cached_property
    def placement_continuity(self) -> PlacementContinuity:
        return PlacementContinuity(
            lambda: self._placement_paths,
            lambda: getattr(self, "_Controller__native_children", None),
            lambda: (getattr(self, "_Controller__local_scan_process", None),
                     getattr(self, "_Controller__progressive_local_scan_state", None)),
            self.__is_explicitly_stopped, wake=self.wake_process, logger=self.logger,
            config_path=lambda: getattr(getattr(getattr(self, "_Controller__context", None), "config", None), "file_path", None),
        )

    def __bind_runtime_schedule(self) -> None:
        wake = ProcessWake()
        self.wake_process = wake.notify
        self.process_wake_generation = wake.generation
        self.wait_for_process_wake = wake.wait
        cadence = ProcessCadence((
            # Scheduling only needs a hint. Ownership and dispatch are rechecked
            # by their writers, and a concurrent arrival wakes the job.
            lambda: self._pending_completions or self.__pending_queues or
                    self._pair_work.pending() or self._move_attempts.entries,
            lambda: self.__active_downloading_file_names or self.__active_extracting_file_names
                    or self.__command_processes or queue_busy(self.__command_queue),
            lambda: scanners_pending((self.__active_scan_process, self.__local_scan_process, self.__remote_scan_process)),
            lambda: transfer_active(self._lftp_status.rows or ()),
            lambda: self.__lftp_owner.has_pending_work() or self._collisions.has_pending_work()
                    or busy(self._path_pair_refresh.lock, lambda: self._path_pair_refresh.requested)
                    or self._transfer_settings.pending(),
        ), lambda now, active: self.__lftp_owner.poll_delay(
            now, active=active,
            can_poll=active and not self._transfer_settings.requested and self.__uses_async_lftp_owner(),
        ), lambda tick: self.__command_processes.result_delay(tick), self.__idle_runtime_delays,
            active_interval=self._ACTIVE_PROCESS_INTERVAL_SECONDS, idle_health=self._IDLE_HEALTH_INTERVAL_SECONDS,
        )
        self.has_active_runtime_work = cadence.has_active_runtime_work
        self.next_process_delay_seconds = cadence.next_process_delay_seconds

    def __idle_runtime_delays(self, now: datetime, tick: float):
        scan = self._active_demand.next_check
        updater = getattr(self, "_Controller__updater", None)
        deadlines = (
            self._auxiliary.extract.idle_deadline, self._auxiliary.validate.idle_deadline,
            updater.next_child_reconcile_deadline() if isinstance(updater, ModelUpdater) else None,
        )
        return (
            self.__retry_moves.pending_poll_delay(now, tick),
            self._root_retries.next_delay(self.__persist.move_failure_counts, self.__MAX_MOVE_FAILURES, now),
            self.__deferred_queue_intents.initial_scan_delay(tick, self._DEFERRED_INITIAL_RESCAN_TIMEOUT_IN_SECS),
            (scan - now).total_seconds() if scan is not None else None,
            *(deadline - tick for deadline in deadlines if isinstance(deadline, (int, float))),
        )

    def __has_pending_folder_write_admission(self) -> bool:
        writes = getattr(self, "_Controller__folder_writes", None)
        resets = getattr(self, "_queue_resets", None)
        return (writes is not None and writes.has_admission()) or bool(resets and resets.pending)


    @cached_property
    def decisions(self) -> OwnerDecisions:
        return OwnerDecisions(lambda: self.wake_process())

    def start(self) -> None:
        def prepare() -> None:
            self.__updater.start_history(self._placement_paths.config)
            self.decisions.start(scheduled=True)
            self._stop_samples = stop_trace.BoundarySampler()
            self.__child_resumes.clear()
            self.scan_authority.reconcile(set(), set())
            self._active_demand = ActiveScanDemand()
            self._final_moves = FinalMoveVisibility()
            self.path_runtime.begin_inventory(self.__path_pairs_by_id)
            # Only reorder entries the first Local manifest actually contains.
            # Saved intents still need current scanner proof and normal Queue admission.
            for pair_id in self.__path_pairs_by_id:
                if saved := self._startup_recovery_saved_folders(pair_id):
                    self.__local_scan_process.prefer_roots(pair_id, saved)

        def start_workers() -> None:
            self._shutdown.start_runtime(
                self.path_runtime.capture(), self.__context.config.controller, self.__mp_logger,
                getattr(self, "_Controller__lock_monitor", None),
                self.__lftp_owner if self.__uses_async_lftp_owner() else None,
            )

        self._shutdown.activate(prepare, start_workers, lambda: self.events.record(
            stage="controller", message="start", event_type="state_transition", corr_id="controller",
            details={"path_pair_count": len(self.__path_pairs_by_id), "staging_path_count": len(self.__path_pair_staging_paths)},
        ))

    @cached_property
    def runtime_turn(self) -> RuntimeTurn:
        self.__model_builder.between_roots = self.decisions.serve_pre_send

        def admit_refresh() -> bool:
            collisions = self._collisions
            return (collisions.preparation is None and collisions.claim is None) or collisions.cancel_for_refresh()

        def apply_settings() -> None:
            self._transfer_settings.apply(self.__lftp, self.__context.config)

        def submit_settings(apply: Callable[[], None]) -> bool:
            if self.__uses_async_lftp_owner():
                return bool(self.__submit_lftp_operation("reconfigure", apply))
            apply()
            return True

        def observe_workers() -> None:
            self.__consume_settings_change()
            self._shutdown.observe_workers(WorkerHealth(
                self.__lftp, self.__active_scan_process, self.__local_scan_process,
                self.__remote_scan_process, self.__mp_logger,
                (self._auxiliary.extract.observe, self._auxiliary.validate.observe),
                partial(report_remote_worker_failure, self.__context.status.controller, self.logger,
                        self.events.record),
            ))

        def retire_completed() -> None:
            self.__startup_recovery_owners.settle(self._pending_completions)
            self._folder_resume().retire_completed(self.scans.ready)

        configuration = RuntimeConfiguration(
            lambda: self.__has_pending_folder_write_admission(), lambda: self.path_refresh, admit_refresh,
            self._transfer_settings, apply_settings, submit_settings, self.logger,
        )
        model = RuntimeModelTurn(
            self.placement_continuity.synchronize,
            lambda publications, deliveries: self.native_recovery.recover(publications, deliveries),
            lambda publications: self.copy_recovery.project(publications),
            lambda: self.__updater.update(), retire_completed,
            QueueRecoveryObservation(
                lambda: _breadcrumb_effectively_enabled(
                    getattr(self.__context, "breadcrumb_trace", None), QUEUE_LIFECYCLE_CATEGORY, "info",
                ),
                lambda: self.__pending_queues, lambda: self.__model,
                self.queue_events.lifecycle,
            ),
            partial(self.__lftp_owner.take_guarded_handoff, self.__start_peer_poll),
        )
        def after_decisions() -> None:
            # Offer the current census to placement first. Do not start a
            # new read ahead of an already waiting command or configuration.
            if (self._pending_completions and not self._transfer_settings.pending()
                    and not queue_busy(self.__command_queue)):
                self.__lftp_owner.start_overdue_read(self.__start_peer_poll)

        return RuntimeTurn(
            self._shutdown,
            CommandPhases(lambda: self.__drain_lftp_operations(), lambda deliveries: self.__cleanup_commands(deliveries),
                        lambda deliveries: self.__process_commands(deliveries)),
            RuntimeTurnWork(observe_workers, configuration.turn, model.run,
                            lambda: self.__reap_idle_auxiliary_workers(), lambda: self.periodic_memory.sample(),
                            after_decisions),
            context=lambda: self.__context, persist=lambda: self.__persist, poll_correlation=lambda: self._poll_trace.correlation,
            logger=self.logger, decisions=self.decisions,
        )

    def exit(self) -> None:
        links = self._peer_links
        links.seal()
        self.decisions.close()
        links.close()
        if (turn := self.__dict__.get("runtime_turn")) is not None:
            self._shutdown.attempt("render diagnostics", turn.render_delivery.close)

        def stage_reads():
            updater = getattr(self, "_Controller__updater", None)
            return updater if isinstance(updater, ModelUpdater) else None

        def invalidate_progress() -> None:
            with self.__model_lock:
                # The web job may still serve the last published progress.
                self.__invalidate_transfer_status_locked()

        RuntimeShutdown(
            self._shutdown, lambda: getattr(self, "_path_pair_refresh", None) and self._path_pair_refresh.close(),
            lambda: getattr(self, "_stop_samples", None),
            RuntimeWorkClose(
                lambda: self.__work_state_lock, lambda: self.__native_children, lambda: self.__settled_copies,
                stage_reads, lambda: self.placement_continuity.copies, lambda: self._collisions.shutdown(), invalidate_progress,
            ),
            PendingRuntimeCommands(
                self.__command_processes, lambda: self.__command_flow_lock, lambda operation: self._delete_execution().rollback_stop(operation),
                self.__close_queued_writes, lambda: self._delete_execution().cancel_proofs(),
                lambda: self.__retry_moves, lambda: self._move_attempts, lambda: self.__command_queue,
                lambda: self._auxiliary.starts.take_all(self._pair_work.dispatching),
                lambda: self.__native_children.take_directory_commands(),
            ),
            TransferShutdown(
                self.__lftp_owner, lambda: self.__lftp, lambda: self.__deferred_queue_intents,
                Controller._stop_observer(self).settle, lambda *args: self._queue_retries().notify_failure(*args),
            ),
            RuntimeWorkersClose(
                lambda: self.path_runtime.capture(), lambda: (self._auxiliary.extract, self._auxiliary.validate),
                lambda: getattr(self.__dict__.get("path_runtime"), "retirement", None), lambda: self.__mp_logger,
                lambda: getattr(self, "_Controller__lock_monitor", None),
            ),
        ).close()

    def __bind_model_reads(self, subscriptions: ObservedLock | None = None) -> None:
        reads = ModelReads(ModelReadSources(
            lambda: ModelReadAccess(self.__model_lock, lambda: self.__model),
            lambda: getattr(self, "_Controller__model_builder", None),
            lambda: getattr(self, "_Controller__path_pairs_by_id", {}),
            lambda: read_coverage(self),
            lambda: scan_read(self, "snapshot", "_Controller__scan_authority_snapshot", {}),
            lambda: getattr(getattr(self, "_Controller__context", None), "breadcrumb_trace", None),
            lambda: getattr(getattr(self, "_Controller__context", None), "performance_diagnostics", None),
        ), subscriptions=subscriptions)
        self._get_model_root_references = reads.root_references
        self.get_model_files = reads.get_model_files
        self.get_model_files_and_add_listener = reads.get_model_files_and_add_listener
        self.get_model_page = reads.get_model_page
        self.get_model_page_and_add_listener = reads.get_model_page_and_add_listener
        self.get_model_root_updates = reads.get_model_root_updates
        self.get_model_scope_version_snapshot = reads.get_model_scope_version_snapshot
        self.get_model_summary = reads.get_model_summary
        self.get_model_summary_and_add_listener = reads.get_model_summary_and_add_listener
        self.notify_model_summary_changed = reads.notify_model_summary_changed
        self.is_scoped_model_stream_breadcrumb_enabled = reads.is_scoped_model_stream_breadcrumb_enabled
        self.record_scoped_model_stream_breadcrumb = reads.record_scoped_model_stream_breadcrumb
        self.add_model_listener = reads.add_model_listener
        self.remove_model_listener = reads.remove_model_listener

    @cached_property
    def command_targets(self) -> CommandTargetPublication:
        return CommandTargetPublication(lambda: self.__model)

    _model_file_page_record = staticmethod(model_page_record)
    _model_record_visible_state = staticmethod(model_record_visible_state)

    @cached_property
    def scan_authority(self) -> ScanAuthorityState:
        return ScanAuthorityState(
            lambda: self.__model,
            intents=lambda: getattr(self, "_Controller__deferred_queue_intents", {}),
            observations=QueueScanObservations(
                lambda: self.queue_events.handoff_enabled(), lambda: self.queue_http_wait_trace_enabled(),
                lambda *args, **kwargs: self.queue_events.handoff(*args, **kwargs),
                lambda *args, **kwargs: self.queue_events.record(*args, **kwargs),
                lambda *args, **kwargs: self.logger.warning(*args, **kwargs),
            ),
        )

    @cached_property
    def stop_stream_trace(self) -> stop_trace.StopStreamTrace:
        return stop_trace.StopStreamTrace(lambda: self.__context, lambda: self.__model_builder)

    def add_remote_delete_success_listener(self, listener: Callable[[FileEvent], None]) -> None:
        self.__command_processes.add_remote_success_listener(listener)

    def remove_remote_delete_success_listener(self, listener: Callable[[FileEvent], None]) -> None:
        self.__command_processes.remove_remote_success_listener(listener)

    @cached_property
    def download_history(self) -> DownloadHistory:
        return DownloadHistory(
            lambda: self.__persist,
            lambda timestamps: self.__model_builder.set_downloaded_timestamps(timestamps),
            lambda key: self._folder_resume().retire(key),
        )

    def _snapshot_delete_command_file_ids(self) -> Set[str]:
        with self.__command_flow_lock:
            return self.__command_processes.admissions.file_ids()

    def __file_resume_permission(
            self, file_id: str, is_dir: bool, source_identity: Optional[tuple[int, int]],
    ) -> FileResumePermission:
        return file_resume_permission(
            file_id, is_dir, source_identity, self.__persist.resume_source_identities,
            self.__persist.downloaded_timestamps,
        )

    def queue_command(self, command: Command):
        timing = command_trace.begin_admission(command, self.command_timing_enabled)
        refused = ingress_refusal(
            command, getattr(getattr(self, "_shutdown", None), "startup_error", None),
            lambda: self.path_runtime.error,
            (getattr(self, "_Controller__work_state_lock", None),
             getattr(self, "_Controller__command_flow_lock", None),
             getattr(self, "_Controller__persist_state_lock", None)), self.logger,
        )
        if refused is not None:
            refused.notify(command, self.queue_events.callback)
            return
        CommandIngress(
            self._command_sequence, self.__command_flow_lock, self.__command_queue, self._pair_work,
            self.__command_processes.admissions, self._auto_purge,
            self.logger, self._MAX_DUPLICATE_DELETE_WAITERS, self._MAX_PENDING_DELETE_COMMANDS,
        ).admit(
            command, timing, read_target=self.__model.get_file, wake=self.wake_process,
            phase=self.record_queue_ingress_phase, readiness=self.queue_events.record,
            record=self.events.command, trace_reply=self.queue_events.callback,
        )

    def __get_path_pair(self, path_pair_id: Optional[str]) -> Optional[PathPair]:
        if not path_pair_id:
            return None
        return getattr(self, "_Controller__path_pairs_by_id", {}).get(path_pair_id)

    def __is_explicitly_stopped(self, name: str, path_pair_id: Optional[str] = None) -> bool:
        return has_persist_marker(self.__persist.stopped_file_names, name, path_pair_id)

    @property
    def _placement_paths(self) -> PlacementPaths:
        return PlacementPaths(
            getattr(self, "_Controller__path_pairs_by_id", {}), getattr(self, "_Controller__path_pair_staging_paths", {}),
            getattr(self, "_Controller__staging_path", None), getattr(self, "_Controller__legacy_local_path", None),
            getattr(self, "_Controller__legacy_remote_path", None),
            getattr(getattr(getattr(self, "_Controller__context", None), "config", None), "file_path", None),
            self.logger,
        )

    def __build_extract_request(self, file: ModelFile) -> Optional[ExtractRequest]:
        path_pair = self.__get_path_pair(file.path_pair_id)
        if file.path_pair_id is not None and path_pair is None:
            return None

        controller_cfg = self.__context.config.controller
        staging_path = self._placement_paths.stage(file.path_pair_id if path_pair is not None else None)
        if staging_path is None:
            return None

        final_local_path = path_pair.local_path if path_pair is not None else self.__legacy_local_path
        extract_out_dir = final_local_path if controller_cfg.use_local_path_as_extract_path else getattr(
            controller_cfg,
            "extract_path",
            final_local_path,
        )
        extract_out_dir = require_runtime_path(extract_out_dir, "Controller.extract_path")
        local_path_fallback = final_local_path if os.path.normcase(os.path.abspath(final_local_path)) != os.path.normcase(os.path.abspath(staging_path)) else None
        out_dir_path_fallback = extract_out_dir if os.path.normcase(os.path.abspath(extract_out_dir)) != os.path.normcase(os.path.abspath(staging_path)) else None
        return ExtractRequest(
            model_file=file,
            local_path=staging_path,
            out_dir_path=staging_path,
            pair_id=file.path_pair_id,
            local_path_fallback=local_path_fallback,
            out_dir_path_fallback=out_dir_path_fallback,
        )

    def __observe_stop_boundary(self, reason: str, file_id: str, name: str, pair: str | None,
                                directory: bool, state: object, local: str | None, marked: bool) -> None:
        sampler = getattr(self, "_stop_samples", None)
        if sampler is not None:
            sampler.observe(self.__context, getattr(self, "_Controller__stop_resume_trace_cycle_id", 0),
                            reason, file_id, name, pair, directory, state, local, marked)

    def _record_completion_scan_join_breadcrumb(
            self, file_id: str, message: str, details: dict[str, object],
    ) -> None:
        CompletionTrace(getattr(self.__context, "breadcrumb_trace", None)).scan_join(file_id, message, details)

    @cached_property
    def queue_events(self) -> QueueTelemetry:
        return QueueTelemetry(
            lambda: getattr(self.__context, "breadcrumb_trace", None), getattr(self, "logger", None),
            lambda: self.__pending_queues, lambda file_id, sequence: self.events.flow(file_id, sequence),
        )

    def record_queue_http_wait_trace(
            self, file_id: str, completed: bool, callback_success: object,
            flow_id: Optional[str] = None, duration_ms: object = None,
    ) -> None:
        """Record the Queue HTTP wait result without request identity."""
        self.queue_events.http_wait(file_id, completed, callback_success, flow_id, duration_ms)

    def queue_http_wait_trace_enabled(self) -> bool:
        """Return whether the existing Queue-readiness INFO trace is enabled."""
        return self.queue_events.trace().readiness_enabled()

    def begin_queue_ingress_trace(self) -> str | None:
        return command_trace.begin_ingress(getattr(self.__context, "breadcrumb_trace", None))

    def record_queue_ingress_phase(self, token: object, phase: str, *, outcome: str | None = None) -> None:
        command_trace.record_ingress(getattr(self.__context, "breadcrumb_trace", None), token, phase, outcome)

    def command_timing_enabled(self) -> bool:
        """Return the existing INFO gate used for command timing breadcrumbs."""
        return _breadcrumb_effectively_enabled(
            getattr(self.__context, "breadcrumb_trace", None), "controller", "info",
        )

    def clear_extracted_marker(self, file: ModelFile) -> None:
        with self.__persist.state_transaction():
            self.__clear_extracted_marker_in_state_transaction(file)

    def __clear_extracted_marker_in_state_transaction(self, file: ModelFile) -> None:
        stale_extracted_file_names: set[str] = set()
        if file.file_id in self.__persist.extracted_file_names:
            stale_extracted_file_names.add(file.file_id)
        if not stale_extracted_file_names:
            return

        self.logger.info(
            "Removing stale extracted list entries for blocked auto-extract: {}".format(
                stale_extracted_file_names
            )
        )
        self.__persist.extracted_file_names.difference_update(stale_extracted_file_names)
        self.__model_builder.set_extracted_files(self.__persist.extracted_file_names)

    @cached_property
    def stage_execution(self) -> StageExecution:
        return StageExecution(
            lambda: self._placement_paths, lambda: self.__model_builder,
            StageScans(lambda: self.__local_scan_process, lambda: getattr(self, "_Controller__updater", None),
                       lambda: getattr(self, "_Controller__progressive_local_scan_state", None)),
            StageCollision(
                self._collisions, self.retry_observations.current_claim,
                lambda *args, **kwargs: self._retry_execution().prepare_first_claim(*args, **kwargs),
                self.__start_collision_terminal, self._FINALIZED_RETRY_MAX_DEPTH, _COLLISION_CLAIM_SCAN_LIMIT,
            ),
            self.__native_children, lambda: self.placement_continuity.copies, lambda: self.copy_recovery,
            lambda: self._child_delivery,
            StageReports(self.logger, lambda: self.__archive_trace,
                         lambda: getattr(self.__context, "breadcrumb_trace", None), self.events.record),
        )

    @cached_property
    def __move_from_staging(self) -> Callable[..., MoveFromStagingResult]:
        return self.stage_execution.move

    @cached_property
    def __resolve_safe_final_move_paths(self) -> Callable[..., tuple[str, str, str, str] | None]:
        return self.stage_execution.resolve

    @cached_property
    def _peer_links(self):
        from .peer_link import PeerLinks
        return PeerLinks(self)

    @cached_property
    def placement_projection(self) -> PlacementProjection:
        return PlacementProjection(
            lambda: self.__model, lambda file_id, clear: self._clear_move_retry_state(file_id, clear_failure_marker=clear),
            lambda file, completion: self._command_completions().publish_placement(file, completion),
            lambda: self.__active_scan_process, self.logger,
        )

    @cached_property
    def copy_recovery(self) -> CopyRecoveryExecution:
        def observe(pair_id: str) -> CopyRecoveryState:
            tokens = self.scan_authority.tokens
            local, remote = self.__local_scan_process, self.__remote_scan_process
            return CopyRecoveryState(
                (local, local.session_token), (remote, remote.session_token), self._lftp_status.rows,
                self._lftp_status.idle_authoritative, (tokens["local"].get(pair_id), tokens["remote"].get(pair_id)),
            )

        def pending_startup(file_id: str) -> bool:
            updater = getattr(self, "_Controller__updater", None)
            return isinstance(updater, ModelUpdater) and updater.startup_stage_reads.pending_folder(file_id) is not None

        return CopyRecoveryExecution(
            self.__settled_copies, self.__native_children, self.placement_authority, lambda: self._placement_paths,
            observe, lambda: self.pair_activity,
            CopyRecoveryResumes(
                lambda: getattr(self, "_Controller__persist_controller_path", None),
                lambda: getattr(self, "_Controller__folder_writes", ()), pending_startup,
                lambda: self.__startup_recovery_owners, lambda: self.__deferred_queue_intents,
                lambda: self.__lftp_owner.operations(),
            ),
            CopyRecoveryModel(
                self.placement_projection, self._pending_completions.discard,
                lambda file_id: ModelUpdater._clear_pending_completion_progress_floor(self, file_id),
                lambda file_id: self._folder_resume().clear_presentation(file_id), self.wake_process,
            ),
            self.download_history.clock,
        )

    @property
    def _retirement_journals(self) -> RetirementJournals:
        return RetirementJournals(self._placement_paths, self.__persist.final_move_succeeded_file_names)

    @cached_property
    def native_recovery(self) -> NativeRecovery:
        def retire_folder(attempt: NativeChildAttempt, prior: tuple[str, str]) -> bool:
            return self._folder_write_scheduling().park_native_retirement(
                attempt, prior, refresh=self._path_pair_refresh, endpoint=lambda: self._folder_resume().endpoint(),
            )

        return NativeRecovery(
            self.stage_execution, self.placement_authority,
            NativeDirectoryEffects(self.placement_projection, self.events.command, self.queue_events.callback),
            NativeRecoveryMarkers(
                lambda key: key in getattr(self, "_Controller__folder_writes", ()),
                retire_folder, lambda file_id: self.download_history.backfill(file_id),
                lambda *args, **kwargs: self.child_results.settle(*args, **kwargs),
            ),
        )

    def __prepare_collision_claim(
            self, owner: CollisionPreparation, staging: str, final: str,
    ) -> bool:
        """Reserve the exact leaf before a worker touches its paths."""
        intent = owner.intent
        if isinstance(intent, RetryFirstClaim):
            if not isinstance(getattr(self, "_Controller__local_scan_process", None), ScannerProcess):
                return False
            peers = intent.target.peer_roots
        else:
            peers = self._placement_paths.peers(intent.path_pair_id)
        return self._collisions.prepare_claim(
            owner, staging, final, peers, merge_depth=self._FINALIZED_RETRY_MAX_DEPTH,
            remove_merge_prefix=self._collision_gate().remove_prefix,
        )

    @cached_property
    def retry_collision(self) -> RetryCollisionEvidence:
        return RetryCollisionEvidence(
            self.__model, lambda: self.__local_scan_process,
            lambda file, target: self._retry_execution().target_is_current(file, target),
            self.scan_authority, self.scans,
            lambda pair, name: self.__progressive_local_scan_state.has_root_move_invalidation(pair, name),
        )

    @cached_property
    def queue_collision(self) -> QueueCollisionEvidence:
        return QueueCollisionEvidence(
            self.__deferred_queue_intents, self.transfer_lifecycle.epochs,
            lambda root, pair: self._queue_readiness().collision_remote(root, pair),
            self.__resolve_safe_final_move_paths, self.__model_builder, self.scan_authority,
            lambda: self.__local_scan_process,
        )

    def _collision_gate(self) -> CollisionPreparationGate:
        return CollisionPreparationGate(
            self._collisions, self.__command_queue, self.decisions,
            self._path_pair_refresh.lock, lambda: self._path_pair_refresh.requested, self.placement_authority.controls,
            self.__retry_first_claim_membership, self.retry_collision.current, self.queue_collision.current,
            lambda owner: owner.begin_invalidation(
                getattr(self.__local_scan_process, "generation", None),
                self.__updater.begin_final_move_local_root_invalidation,
            ), self.queue_collision.leaf,
        )

    def __retry_first_claim_membership(self, intent: RetryFirstClaim) -> bool | None:
        if intent.command is None:
            return False
        status = self._lftp_status
        return RetryMembership(
            status.rows, status.expires_at,
            getattr(self.__lftp, "last_status_poll_healthy", False) is True and not status.retry_active,
            self.__uses_async_lftp_owner(), self.__progress_publication_epoch, self.__path_pairs_by_id,
            self._completion_custody().census_current, self._retry_execution().request_poll,
        ).admit(intent)

    def __start_collision_terminal(self, claim: CollisionClaim, scope: collision_claim.CollisionTerminalFence) -> bool:
        gate = RetryMergeGate(
            self._collisions, self._move_attempts, self.__command_queue, self.decisions,
            self._path_pair_refresh.lock, lambda: self._path_pair_refresh.requested,
            lambda: self.__local_scan_process, lambda file_id: self.__model.get_file(file_id),
            self._retry_execution().target_is_current, linux_mountinfo_roots,
        )
        return self._collisions.start_terminal(claim, scope, gate.refusal, gate.merge)

    def _has_active_collision_comparison(self, name: str, path_pair_id: Optional[str] = None) -> bool:
        return self._collisions.active_at(name, path_pair_id,
                                          lambda path, pair: self.__resolve_safe_final_move_paths(path, pair))

    has_active_collision_compare = _has_active_collision_comparison

    def _reserve_move_attempt(self, file_id: str, *,
                              root_proof: Optional[RootProofAuthority | _ManualRetryMove[Controller.Command]] = None,
                              ) -> Optional[object]:
        return self._move_attempts.reserve(file_id, root_proof=root_proof)

    def _release_move_attempt(self, file_id: str, token: object) -> None:
        self._move_attempts.release(file_id, token)

    def _prune_child_finalization_retry_state(self, candidate_file_ids: set[str]) -> None:
        """Forget retry state once scanner proof no longer names the child."""
        if self.placement_continuity.copies is not None:
            pending_ids = self._pending_completions.snapshot().file_ids
            manual_ids = {attempt.authority.target.file_id for attempt in self._move_attempts.manual()}
            self.placement_continuity.copies.retain(candidate_file_ids | manual_ids | pending_ids)
            self.__native_children.retain_merge_plans(pending_ids)
        self.__child_retries.invalidate(lambda file_id: file_id not in candidate_file_ids)

    def _child_placement_source_proof(
            self, root_name: str, relative_path: str, path_pair_id: str,
    ) -> Optional[child_placement.ChildPlacementSource]:
        child_name = root_name + "/" + relative_path
        if self.__is_explicitly_stopped(root_name, path_pair_id) or self.__is_explicitly_stopped(child_name, path_pair_id):
            return None
        remote_identity = self.__model_builder.get_remote_resume_source_identity(child_name, path_pair_id)
        if remote_identity is None:
            return None
        epochs = self.placement_authority.epochs(ModelFile.build_file_id(root_name, path_pair_id),
                                         ModelFile.build_file_id(child_name, path_pair_id))
        return child_placement.ChildPlacementSource(
            remote_identity, epochs, self._path_pair_refresh.generation,
        )

    @property
    def _child_delivery(self) -> ChildDelivery:
        return ChildDelivery(
            self.__native_children, self.placement_continuity.copies, self.__child_retries, self.__model_builder,
            self.__is_explicitly_stopped, self._child_placement_source_proof, lambda offer: self._resume_proof().authorize(offer),
            self._reserve_move_attempt, self._release_move_attempt, lambda: self._placement_paths,
            self.placement_authority.fence,
            lambda: (self.__local_scan_process, getattr(self, "_Controller__progressive_local_scan_state", None)),
            self.stage_execution.anchored, self.wake_process, lambda *args, **kwargs: self.child_results.settle(*args, **kwargs),
        )

    def _finalize_staging_child(
            self, root_name: str, relative_path: str, path_pair_id: Optional[str] = None,
            *, expected_stage_source: Optional[child_placement.ChildPlacementSource] = None,
            defer_completed_scan: Optional[Callable[[], bool]] = None,
            batch_authority_current: Optional[Callable[[], bool]] = None,
    ) -> "Controller.MoveFromStagingResult":
        """Publish one proven directory leaf without completing its root."""
        return self._child_delivery.deliver(
            root_name, relative_path, path_pair_id, expected_stage_source=expected_stage_source,
            defer_completed_scan=defer_completed_scan, batch_authority_current=batch_authority_current,
        )

    @property
    def child_results(self) -> ChildResults:
        return ChildResults(
            self.__child_retries, self.__child_resumes, self.__persist, self.download_history.complete_root,
            self.__model_builder, self._final_moves.awaiting_active_scan, self.final_publication.publish,
            self.final_publication.record, self.__pending_queues,
            self.final_publication.sync_markers, getattr(self.__context, "breadcrumb_trace", None),
            self._final_moves.published,
        )

    def _command_completions(self) -> CommandCompletions:
        updater = getattr(self, "_Controller__updater", None)
        return CommandCompletions(
            self.__persist, self._pending_completions, self.__pending_completion_progress, self._root_retries,
            self.__model_builder, self.__model, self._placement_paths,
            self.download_starts, self._final_moves, self.__local_scan_process, updater, isinstance(updater, ModelUpdater),
            getattr(self, "_Controller__progressive_joint_mode", False), self.__MAX_MOVE_FAILURES, self.logger,
            CompletionPublication(
                self.transfer_lifecycle.advance, self._record_completion_scan_join_breadcrumb,
                self.final_publication.sync_markers, self.final_publication.publish,
                self.final_publication.record, self.clear_extracted_marker,
            ),
        )

    def _completion_custody(self) -> CompletionCustody:
        return CompletionCustody(
            self._pair_work, self.__lftp_owner, self._lftp_status, self.__lftp, self._placement_paths,
            self._path_pair_refresh, self.__deferred_queue_intents, self.__child_resumes, self._root_retries,
            self.final_publication.transient, linux_mountinfo_roots, lambda: self._placement_paths.census_roots(),
            self.pair_activity.busy_ids, self._has_current_complete_lftp_membership, self.__pending_queues,
            self._has_current_reserved_launches, self._pending_completions,
        )

    def _clear_move_retry_state(self, file_id: str, *, clear_failure_marker: bool = True) -> None:
        self._command_completions().clear_retry(file_id, clear_failure_marker=clear_failure_marker)

    def _retry_execution(self) -> RetryMoveExecution:
        return RetryMoveExecution(
            self.__persist, self.__model, self.__model_builder, self._collisions,
            self._move_attempts, self.__child_resumes, self.__deferred_queue_intents, self.__pending_queues,
            self.__command_queue, self.__command_processes, self._pair_work, self.__lftp_owner, self._lftp_status, self.__retry_moves,
            self.__updater, self._root_retries, self.__retry_scan_evidence, lambda: self._placement_paths,
            self._path_pair_refresh, self.transfer_lifecycle.epochs, self.placement_continuity.copies,
            self._command_completions(), self._completion_custody(), self.logger,
            RetryPlacementEffects(
                self.pair_activity.busy_ids,
                self.scans.proof, self.scans.has_proof,
                self.scans.reconciled, self.__resolve_safe_final_move_paths,
                self.placement_authority.fence, self.placement_authority.decide,
                self.stage_execution.collision_paths,
                self.__prepare_collision_claim, self.__start_collision_terminal, self.__move_from_staging,
                self.retry_collision.confirmed, self.download_history.completed, self.__uses_async_lftp_owner,
                self.retry_observations.claim,
            ),
            self.__MAX_MOVE_FAILURES, self._FINALIZED_RETRY_INSPECTION_SECONDS,
            self._FINALIZED_RETRY_MAX_ENTRIES, self._FINALIZED_RETRY_MAX_DEPTH,
        )

    def __retry_scan_evidence(self) -> RetryScanEvidence:
        return RetryScanEvidence(
            getattr(self, "_Controller__local_scan_process", None), self.scan_authority.remote,
            self.scan_authority.tokens, self.__active_downloading_file_names, self.__active_extracting_file_names,
            getattr(self, "_Controller__progress_publication_epoch", 0),
            getattr(self, "_Controller__last_local_reconciliation_healthy", False),
            getattr(self, "_Controller__last_remote_reconciliation_healthy", False), self.__lftp, self.scans,
        )

    def __make_retry_moves(self) -> RetryMoveCoordinator:
        return RetryMoveCoordinator(
            self.wake_process, self.logger,
            RetryMoveOperations(
                observe_claim=self.retry_observations.claim,
                has_failed_move=lambda *args: self._retry_execution().has_failure(*args),
                inspect_collision=lambda *args: self._retry_execution().inspect_collision(*args),
                collision_evidence=lambda *args: self._retry_execution().collision_evidence(*args),
                complete_membership=self._has_current_complete_lftp_membership,
                idle_for_collision=lambda *args: self._retry_execution().collision_idle(*args),
                explain_refusal=self.retry_observations.details,
                request_poll=lambda *args: self._retry_execution().request_poll(*args),
                target_snapshot=lambda *args: self._retry_execution().capture_admission(*args),
                inspect_root=lambda *args: self._retry_execution().inspect_root(*args),
                mounts=linux_mountinfo_roots,
                root_scope_current=lambda file, lifecycle: not self._path_pair_refresh.requested and
                self.transfer_authority.lifecycle_token(file) == lifecycle,
                reserve_selected_scan=lambda *args: self._retry_execution().reserve_scan(*args),
                bind_copy=lambda *args: self._retry_execution().bind_copy(*args),
                reserve=lambda file_id, owner: self._reserve_move_attempt(file_id, root_proof=owner),
                release=self._release_move_attempt,
                settle_collision=lambda *args: self._retry_execution().start_terminal(*args),
                place=lambda *args: self._retry_execution().place(*args),
                publish_completion=lambda *args: self._retry_execution().publish_completion(*args),
                claim_adopted=lambda *args: self._retry_execution().adopt_claim(*args),
            ),
            self._collisions,
        )

    def _folder_resume(self) -> FolderResumeStore:
        return FolderResumeStore(
            self.__persist, self.__model, self.__model_builder,
            getattr(self, "_Controller__folder_writes", None), self._placement_paths, self.__context.config.lftp,
            requires_census(self.__lftp), self._transfer_settings.exclude_patterns, self._path_pair_refresh,
            self.transfer_lifecycle.epochs,
            getattr(self, "_Controller__progressive_remote_scan_state", None),
            getattr(self, "_Controller__persist_controller_state", None), self.logger,
            self._folder_write_scheduling() if getattr(self, "_Controller__persist_controller_path", None) else None,
        )

    def _delete_execution(self) -> DeleteExecution:
        return DeleteExecution(
            self.__persist, getattr(self, "_Controller__persist_controller_path", None), self.__command_queue,
            self.__command_processes, self.__deferred_queue_intents, self.__pending_queues, self._pair_work,
            self._lftp_status, self._root_retries, self.__model_builder, lambda: self.__active_downloading_file_names,
            self.transfer_lifecycle.epochs, self.__context.config, self.__lftp, self.__mp_logger, self.__ssh_password,
            self._path_pair_refresh, lambda: self._placement_paths, self.__delete_scan_state,
            self._collisions, self._auto_purge, lambda: self.__command_flow_lock,
            lambda file_id: self._auxiliary.validate.control_process.clear(file_id), self._folder_resume,
            self._command_completions,
            DeleteEffects(
                self.events.command, self.transfer_lifecycle.advance, self.scans,
                self._has_active_collision_comparison, self.pair_activity.busy_ids,
                self.transfer_authority.lifecycle_token, self.placement_authority.fence, self.queue_command, self.transfer_authority.remote_delete_eligible,
            ), self.__MAX_MOVE_FAILURES, self.logger,
        )

    def __delete_scan_state(self) -> DeleteScanState:
        return DeleteScanState(
            self.__local_scan_process, self.__remote_scan_process,
            getattr(self, "_Controller__last_local_reconciliation_healthy", False),
            getattr(self, "_Controller__last_remote_reconciliation_healthy", False),
            self.scan_authority.remote,
        )

    def _startup_recovery_stage_path(self, pair_id: Optional[str]) -> Optional[str]:
        staging_roots = self.__path_pair_staging_paths or {None: self.__staging_path}
        return staging_roots.get(pair_id)

    def __close_queued_writes(self) -> None:
        resets = getattr(self, "_queue_resets", None)
        if resets is not None:
            resets.close()
        self._folder_command_writes().close()

    def startup_owns_child(self, pair_id: Optional[str], root: str) -> bool:
        if self.__pending_queues.submitting_saved_folder(
                ModelFile.build_file_id(root, pair_id), self.__lftp_owner.operations()):
            return True
        return self.__updater.startup_stage_reads.protects_child(
            pair_id, root, self.__persist.folder_resume_intents, self.__command_queue,
        )

    def _startup_recovery_saved_folders(self, pair_id: Optional[str]) -> frozenset[str]:
        return frozenset(marker_paths_for_pair(
            getattr(self.__persist, "folder_resume_intents", {}), pair_id,
        ))

    def recover_verified_startup_folders(self, pair_id: str) -> int:
        names = self._startup_recovery_saved_folders(pair_id)
        return self._queue_startup().recover_proven_folders(pair_id, names, self.queue_command) if names else 0

    def __recover_interrupted_downloads(
            self, remote_files: list[SystemFile], *, path_pair_ids: Optional[set[Optional[str]]] = None,
            stage_listings: Optional[Mapping[Optional[str], StartupStageListing | OSError]] = None,
    ) -> None:
        roots = StartupRecoveryRoots(
            self.__path_pairs_by_id, self.__path_pair_staging_paths or {None: self.__staging_path},
            self.__legacy_local_path,
        )
        busy = partial(
            startup_owned_paths, busy_for_pair=self.pair_activity.busy_ids, pending=self.__pending_queues,
            intents=self.__deferred_queue_intents, children=self.__child_resumes, operations=self.__lftp_owner,
        )
        self._startup_recovery.recover(
            remote_files, roots, stage_listings, self.__persist,
            StartupRecoveryActions(
                busy, startup_resume.safe_recovery_staging_entry,
                lambda *args: self._queue_startup().recover_folder(*args, enqueue=self.queue_command),
                lambda *args: self._queue_startup().dispatch_checkpoint(*args),
            ),
            self.logger, selected=path_pair_ids,
        )

    def _pending_queue_attempts(self) -> Mapping[str, PendingQueueDispatch]:
        return MappingProxyType(self.__pending_queues)

    def __invalidate_queue_scan(self, side: str, pair_id: str | None) -> None:
        self.scan_authority.invalidate(side, pair_id)
        if side == "local":
            self._Controller__last_local_reconciliation_healthy = False
        else:
            self._Controller__last_remote_reconciliation_healthy = False

    def _queue_issuer(self, writes: FolderCommandWrites | None = None) -> QueueIssuer:
        transport = self._queue_transport()
        return QueueIssuer(
            self._folder_command_writes() if writes is None else writes, transport, self._queue_startup(transport),
            self.__lftp_owner, self._lftp_status, self.download_starts, self.transfer_lifecycle.epochs,
            self._path_pair_refresh,
            partial(owns_completion_publication, self._pending_completions, self.__pending_completion_progress),
            self._queue_collision_admission, self.__queue_staging_plan, self.__queue_staging_dispatch_current,
            self.placement_authority.fence, self.__publish_accepted_queue, self.__rollback_queue_dispatch,
        )

    def _queue_collision_admission(self) -> QueueCollisionAdmission:
        retries = self._queue_retries()
        scans = retries.readiness.read()
        return QueueCollisionAdmission(
            self._collisions, retries, self.__model_builder, scans.local, self.__updater, scans.remote_ready,
            self.transfer_lifecycle.epochs, retries.trace, self.logger, retries.resolve_paths,
            retries.readiness.collision_remote, self.__start_collision_terminal, self.__prepare_collision_claim,
            retries.trace.sink,
        )

    def _queue_startup(self, transport: QueueTransport | None = None) -> QueueStartup:
        updater = getattr(self, "_Controller__updater", None)
        return QueueStartup(
            self.__pending_queues, self.__startup_recovery_owners, self._startup_recovery,
            self._queue_transport() if transport is None else transport, self._queue_readiness(),
            getattr(updater, "startup_stage_reads", None),
            getattr(updater, "saved_folder_scan_authority", lambda _pair, _file: None),
            partial(startup_owned_paths, busy_for_pair=self.pair_activity.busy_ids,
                    pending=self.__pending_queues, intents=self.__deferred_queue_intents,
                    children=self.__child_resumes, operations=self.__lftp_owner),
            partial(owns_completion_publication, self._pending_completions, self.__pending_completion_progress),
            self._move_attempts, self._root_retries, self.__lftp_owner, self.decisions, self.wake_process, self.logger,
        )

    def _queue_transport(self) -> QueueTransport:
        return QueueTransport(
            self.__lftp, self.__uses_async_lftp_owner(), self.__submit_lftp_operation, self.__file_resume_permission,
            self.__transfer_exclude_patterns, self.__observe_stop_boundary, self.__context, self.queue_events.trace(),
            self.events.flow, self.queue_events.lifecycle,
        )

    def _queue_replies(self) -> QueueReplies:
        return QueueReplies(
            self.events.command, self.queue_events.callback, self.__queue_callback_failed,
            lambda file_id: self._auxiliary.validate.control_process.clear(file_id),
        )

    def _queue_retries(self) -> QueueRetryScheduler:
        return QueueRetryScheduler(
            self.__deferred_queue_intents, self.__command_queue, self.__model, self._collisions,
            self.__folder_writes, self.logger, self.queue_events.trace(), self.__resolve_safe_final_move_paths,
            self._queue_readiness(), self.__finish_deferred_stop, self.__is_explicitly_stopped,
            self._initial_rescan_timeout_seconds, self._ACTIVE_PROCESS_INTERVAL_SECONDS, self.wake_process,
            self.queue_events.handoff, self._queue_replies(),
        )

    def _folder_write_scheduling(self) -> FolderWriteScheduling:
        return FolderWriteScheduling(
            self.__folder_writes, self._pair_work,
            getattr(self, "_Controller__persist_controller_path", None),
        )

    def _folder_command_writes(self) -> FolderCommandWrites:
        replies = self._queue_replies()
        retries = self._queue_retries()
        return FolderCommandWrites(
            self._folder_write_scheduling(), self.__command_queue, retries, self.__pending_queues, self.logger,
            FolderWriteAuthority(
                self.__pending_queues, self.__deferred_queue_intents, self._path_pair_refresh, self.__native_children,
                self._folder_resume, self.__lftp_owner, self.decisions, self.scans.proof,
                self.__transfer_exclude_patterns, self.__queue_staging_plan,
            ), replies, self.queue_events.trace(),
        )

    def _queue_readiness(self) -> QueueReadiness:
        return QueueReadiness(
            self.__queue_scan_state, self._folder_resume, self.__model, self.__model_builder, lambda: self._placement_paths,
            self.scans.proof, self.scans.has_proof,
            self.scans.fresh, self.scans.missing, self.__invalidate_queue_scan,
            self.scans.reconciled, self.__queue_staging_scope_clear, lambda: self._completion_custody().census_current(),
            self.scans,
        )

    def __queue_scan_state(self) -> QueueScanState:
        return QueueScanState(
            getattr(self, "_Controller__local_scan_process", None), getattr(self, "_Controller__remote_scan_process", None),
            self.scan_authority.tokens, self.scan_authority.local,
            self.scan_authority.remote, self.scan_authority.snapshot,
            getattr(self, "_Controller__progressive_remote_scan_state", None),
        )

    def _reconcile_pending_queue_dispatches_from_fresh_status(
            self, statuses: Sequence[TransferStatus] | Set[str],
            idle_completion_proven_file_ids: Optional[Set[str]] = None,
            diagnostic_statuses: Optional[Sequence[TransferStatus]] = None,
            filtered_status_file_ids: Optional[Set[str]] = None,
            poll_correlation: Optional[str] = None,
            retired_final_folder_file_ids: Optional[Set[str]] = None,
    ) -> set[tuple[str, Optional[str], Optional[str]]]:
        if not self.__pending_queues and not self.__startup_recovery_owners:
            return set()
        return QueueStatusReconciler(
            self.__pending_queues, self.__lftp_owner, self.__startup_recovery_owners, self.__persist, self.__model_builder,
            self._pending_completions, self.__path_pairs_by_id, self.__active_downloading_file_names,
            requires_census(self.__lftp), self._has_current_complete_lftp_membership,
            lambda file_id, dispatch, receipt: self._folder_resume().proves_final_queue(
                file_id, dispatch, receipt, reconciled=lambda pair: self.scans.path_ready(pair, dispatch.name),
                local_proof=self.scans.proof, stopped=self.__is_explicitly_stopped,
            ),
            Controller._pending_progress(self).publish, self.__is_explicitly_stopped, self.queue_events.trace(),
            self.events.flow, self.queue_events.lifecycle,
        ).reconcile(statuses, idle_completion_proven_file_ids, diagnostic_statuses,
                    filtered_status_file_ids, poll_correlation, retired_final_folder_file_ids)

    def __set_active_scanner_files(
        self, active_files: list[tuple[str, Optional[str], Optional[str]]]
    ) -> None:
        set_active_scanner_files(self.__active_scanner, active_files)

    def _update_model_compat(self) -> None:
        updater = getattr(self, "_Controller__updater", None)
        if not isinstance(updater, ModelUpdater):
            updater = ModelUpdater(self, archive_trace=getattr(self, "_Controller__archive_trace", None))
            self.__updater = updater
        self.placement_continuity.synchronize()
        updater.update()


    __update_model = _update_model_compat

    def _stop_execution(self) -> StopExecution:
        updater = getattr(self, "_Controller__updater", None)
        return StopExecution(
            self.__pending_queues, self.download_starts, self.__persist.stopped_file_names, self.__deferred_queue_intents,
            self._lftp_status, self._path_pair_refresh.generation, self.transfer_lifecycle.epochs, self.__context,
            self.logger, self.__command_queue, self.__lftp_owner, self._active_demand, self._placement_paths,
            getattr(self, "_Controller__persist_controller_path", None),
            updater.startup_stage_reads if isinstance(updater, ModelUpdater) else None,
            self.__command_processes, lambda: self.__command_flow_lock, self._folder_resume(),
            self._folder_write_scheduling(), self._queue_retries(),
            self._command_completions(), self.__lftp, self.__uses_async_lftp_owner(),
            self.__submit_lftp_operation, self.__finish_deferred_stop, self.__rollback_stop_admission,
            self.transfer_lifecycle.advance, self._auxiliary.validate.control_process.clear,
            self.events.command, self.__observe_stop_boundary, self.__progress_publication_epoch,
        )

    def __process_commands(self, terminal_deliveries: list[Callable[[], None]] | None = None):
        """Complete the current drain before resolving foreign ownership requests."""
        with terminal_replies(self.logger, terminal_deliveries) as deliveries:
            links = self.__dict__.get("_peer_links")
            if links is not None:
                links.harvest()
            resets = getattr(self, "_queue_resets", None)
            if resets is not None:
                resets.settle()
            drain = CommandDrain(self.__command_queue, self.__command_flow_lock,
                                 self.__command_processes.admissions, self._auxiliary.starts,
                                 self.command_targets.resolve, lambda: self.__model.structure_generation,
                                 self._pair_work, self._collisions,
                                 self.__placement_blocks_command, self._has_active_collision_comparison,
                                 getattr(self, "_Controller__folder_writes", None), resets=resets,
                                 link_reserved=links.blocks if links else None,
                                 pending_stage=self.__pending_regular_stage)
            retry = self.__retry_moves
            writes = self._folder_command_writes()
            census_current = self._retry_execution().census_current
            CommandTurn(drain, writes.retries, self.__pending_queues, self.__child_resumes,
                        retry, self.events.command).execute(
                deliveries,
                runtime_error=lambda: self.path_runtime.error, retire_startup=self._folder_resume().clear_presentation,
                resume_folders=partial(
                    writes.resume,
                    finish_queue=lambda launch, stopped, fail: self._queue_issuer(writes).finish(launch, stopped, fail),
                    finish_stop=lambda launch, stopped, fail: self._stop_execution().finish(launch, stopped, fail),
                    native_failure=self.native_recovery.effects.defer,
                ),
                reconcile_pending=partial(retire_missing_queue_dispatches, self.__pending_queues, self.__model,
                                          self.queue_events.trace(), self.events.flow),
                retry_ready=partial(retry.dequeued, census_current=census_current),
                resume_retries=lambda: retry.continuations(
                    self._move_attempts.manual(), census_current, self.placement_continuity.take_root_ready,
                    status_pending=self.__lftp_owner.status_future is not None,
                ),
                refresh_pending=lambda: self.__has_pending_folder_write_admission() and (
                    self._path_pair_refresh.requested or self._transfer_settings.requested
                ), supersede_copy=self._move_attempts.supersede, record_ingress=self.record_queue_ingress_phase,
                dispatch=self.__dispatch_selected_command, join_proofs=self.__join_command_proofs,
            )

    def __pending_regular_stage(self, command: ControllerCommand, file: ModelFile) -> bool:
        pending = self._pending_completions
        if pending.regular.stopping(file.file_id):
            return True
        queue = command.action is ControllerCommand.Action.QUEUE
        # Preserve Queue's existing already-active acknowledgement.
        if (queue and file.state == ModelFile.State.DOWNLOADING
                and file.file_id not in self.__pending_queues and not file.explicitly_stopped
                and not owns_completion_publication(pending, self.__pending_completion_progress, file.file_id)):
            return False
        return (file.parent is None and not file.is_dir and pending.contains_scope(file.name, file.path_pair_id)
                and pending.regular.protects_stage(file, queue, self.scans)
                and not self.__is_explicitly_stopped(file.name, file.path_pair_id))

    def __placement_blocks_command(self, command: ControllerCommand, file: ModelFile) -> bool:
        return self.native_recovery.blocks_command(command, file) or pending_mirror_child(
            file, self._pending_completions, self.__model_builder, self.__is_explicitly_stopped,
            manual_delete_local=(command.action is ControllerCommand.Action.DELETE_LOCAL
                                 and command.origin == "manual" and command.auto_purge is None),
        )

    def __join_command_proofs(self) -> None:
        if self._collisions.preparation is not None or self._collisions.settlement is not None:
            handoff = CollisionHandoff(
                self._collisions, self.__retry_moves, self.__command_queue, self._move_attempts,
                self.__deferred_queue_intents, lambda: self._queue_retries(),
                self.__updater.finish_final_move_local_root_invalidation,
            )
            if self._collisions.preparation is not None:
                handoff.prepare(self._collision_gate())
            if self._collisions.settlement is not None:
                handoff.settle(self.retry_collision, self.queue_collision, lambda: self._path_pair_refresh.requested,
                               self._FINALIZED_RETRY_INSPECTION_SECONDS)
        updater = getattr(self, "_Controller__updater", None)
        if isinstance(updater, ModelUpdater):
            for command, result in updater.startup_stage_reads.advance_folders(self.wake_process):
                command.saved_folder_result = result
                self.__command_queue.put(command)

    def __dispatch_selected_command(
            self, selected: SelectedCommand, drain: CommandDrain[_FolderWriteCommand],
            retries: DeferredQueueRetries, reject: CommandReject,
    ) -> None:
        command, file = selected.command, selected.file
        action = command.action
        with suppress(Exception):
            self.events.temporary(
                "command_received", file_id=selected.file_id, file_name=file.name, command=action.name,
                state=getattr(file.state, "name", file.state), local_size=file.local_size,
                remote_size=file.remote_size, is_dir=file.is_dir,
            )
        match action:
            case ControllerCommand.Action.QUEUE:
                self._queue_issuer().dispatch(selected, drain, retries, reject)
            case ControllerCommand.Action.STOP:
                self._stop_execution().process(command, file, drain.stopped, reject)
            case ControllerCommand.Action.DELETE_LOCAL | ControllerCommand.Action.DELETE_REMOTE:
                delete = DeleteCommand(command, file, self.__command_processes, drain.lock, drain.deferred, self.logger, reject)
                if action is ControllerCommand.Action.DELETE_LOCAL:
                    self._delete_execution().delete_local(delete)
                else:
                    self._delete_execution().delete_remote(delete)
            case ControllerCommand.Action.RETRY_MOVE:
                self.__retry_moves.dispatch(command, file, drain.deferred, self.events.command)
            case _:
                if action not in AUXILIARY_ACTIONS or self._auxiliary.dispatch(
                        command, file, self._pair_work, request=self.__build_extract_request,
                        timeout=self.__AUXILIARY_START_TIMEOUT_IN_SECS, archive=self.__archive_trace,
                        record=self.events.command, temporary=self.events.temporary, reject=reject, logger=self.logger,
                ):
                    CommandReply().publish_dispatch(command, file, self.events.command)

    @cached_property
    def periodic_memory(self) -> PeriodicMemoryObservation:
        return PeriodicMemoryObservation(
            lambda: self.__memory_monitor, lambda: getattr(self.__context, "performance_diagnostics", None),
            lambda: self.__model, lambda: self.__persist, lambda: self.__path_pairs_by_id,
            lambda: self.__active_downloading_file_names, lambda: self.__active_extracting_file_names,
            lambda: self.__command_processes,
        )

    @cached_property
    def retry_observations(self) -> RetryObservations:
        return RetryObservations(
            lambda: getattr(self, "_Controller__retry_moves", None),
            lambda: getattr(self, "_Controller__work_state_lock", None), lambda: self.pair_activity,
            lambda: self._auto_purge.snapshot(), self._lftp_status,
            lambda: any(operation.action != "status" for operation in self.__lftp_owner.operations()),
            lambda statuses: self._has_current_complete_lftp_membership(statuses),
        )

    def take_manual_retry_status_refresh(self, now: datetime) -> bool:
        """Consume one native status poll request from the current guarded claim."""
        retry_moves = getattr(self, "_Controller__retry_moves", None)
        if retry_moves is None or not retry_moves.has_guarded_poll():
            return False
        return retry_moves.take_guarded_poll(
            now, self.__retry_moves.incarnation, self._ACTIVE_PROCESS_INTERVAL_SECONDS,
        )


    @cached_property
    def runtime_counters(self) -> RuntimeCounters:
        return RuntimeCounters(
            RuntimePressure(
                self.__command_queue, lambda: getattr(self, "_Controller__work_state_lock", None),
                lambda: getattr(self, "_Controller__command_flow_lock", None),
                lambda: getattr(self, "_Controller__command_processes", None), self._pair_work,
                lambda: self.__pending_queues, lambda: getattr(self, "_Controller__deferred_queue_intents", None),
            ),
            TransferPressure(
                self._lftp_status, self.__lftp_owner, lambda: getattr(self, "_transfer_settings", None),
                lambda: getattr(getattr(self, "_Controller__lftp", None), "last_status_poll_healthy", False) is True,
                lambda: getattr(getattr(self, "_shutdown", None), "started", None) is True,
                lambda: getattr(self, "_Controller__progress_publication_epoch", 0),
            ),
            lambda: getattr(self, "_Controller__persist", None),
        )

    @cached_property
    def memory_census(self) -> MemoryCensus:
        def runtime_containers() -> tuple[tuple[str, object], ...]:
            return (
                ("controller_active_downloads", getattr(self, "_Controller__active_downloading_file_names", None)),
                ("controller_active_extracts", getattr(self, "_Controller__active_extracting_file_names", None)),
                ("controller_pending_completion", self._pending_completions.snapshot().entries),
                ("controller_pending_completion_authority_rebuild", self._pending_completions.authority_snapshot()),
                ("controller_pending_extract", self._pair_work.extracting),
                ("controller_pending_validation", self._pair_work.validating),
                ("controller_move_retries", self._root_retries.due),
                ("controller_deferred_moves", self._root_retries.deferred),
                ("controller_malformed_status_only", getattr(self, "_Controller__malformed_status_only_file_ids", None)),
                ("controller_pending_auto_purge", self._auto_purge.snapshot()),
            )

        return MemoryCensus(
            lambda: getattr(self.__context, "config", None), self.decisions,
            lambda: self.__model, lambda: self.__model_builder, runtime_containers,
        )

    def __complete_delete_remote_lifecycle(self, file_id: str, event_file: FileEvent | None) -> None:
        self.transfer_lifecycle.advance(file_id)
        self.download_starts.clear(file_id)
        if not isinstance(getattr(self.__persist, "downloaded_timestamps", None), dict):
            self.__persist.downloaded_timestamps = {}
        self.__persist.downloaded_timestamps.pop(file_id, None)
        self.__model_builder.set_downloaded_timestamps(self.__persist.downloaded_timestamps)
        self.__persist.resume_source_identities.pop(file_id, None)
        if event_file is not None:
            self.__persist.downloaded_file_names.discard(event_file.file_id)
            self.__model_builder.set_downloaded_files(self.__persist.downloaded_file_names)
            self.__persist.final_move_succeeded_file_names.discard(file_id)
            self._final_moves.revoke(file_id)
            self.final_publication.sync_markers()

    def __cleanup_commands(self, deliveries: list[Callable[[], None]]) -> None:
        active = self.__command_processes
        self.events.temporary("cleanup_commands", active_command_count=len(active))
        if active:
            CommandProcessCleanup(
                logger=self.logger,
                diagnostics=getattr(self.__context, "performance_diagnostics", None),
                command_lock=self.__command_flow_lock,
                stale_timeout=self._DELETE_COMMAND_STALE_TIMEOUT_IN_SECS,
                record_command=self.events.command,
                record_timing=self.events.record,
                complete_local=self._command_completions().delete_local,
                complete_remote=self.__complete_delete_remote_lifecycle,
                rollback_stop=self._delete_execution().rollback_stop,
                teardown=self._shutdown.stop,
            ).run(active, deliveries)

    _Controller__get_path_pair = __get_path_pair
    _Controller__is_explicitly_stopped = __is_explicitly_stopped

    def _Controller__queue_delete_local_process(self, file, post_callback):
        return self._delete_execution().queue_auto_purge(file, post_callback)

    _Controller__recover_interrupted_downloads = __recover_interrupted_downloads
    _Controller__set_active_scanner_files = __set_active_scanner_files

    def _Controller__should_auto_purge_local_file(self, file):
        if not auto_purge_eligible(file, self.__persist):
            return False
        with self.__command_flow_lock:
            return not self.__command_processes.admissions.pending(file.file_id, Controller.Command.Action.DELETE_LOCAL)
