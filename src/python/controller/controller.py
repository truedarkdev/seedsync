# Copyright 2017, Inderpreet Singh, All rights reserved.

from __future__ import annotations

from contextlib import ExitStack, contextmanager, suppress
from functools import cached_property, partial
from itertools import chain
from types import MappingProxyType
from typing import Callable, Dict, Iterator, List, Mapping, Optional, Protocol, Sequence, Set, Tuple, cast
from weakref import ref
from threading import RLock
from queue import Queue
from datetime import datetime
import json
import os
import posixpath
import time
import errno

# my libs
from .download_history import DownloadHistory
from .scan.access import RootEvidence, ScanAccess
from .scan.authority_state import QueueScanObservations, ScanAuthorityState, scan_read
from .scan.active_demand import ActiveScanDemand
from .scan.final_visibility import FinalMoveVisibility
from .scan.intake import scan_session_token
from .scan.progressive import _ProgressiveScanAccumulator
from . import collision_claim, retirement_journal
from .collision_work import (
    CollisionWork, CollisionPreparation, RetryFirstClaim,
)
from .collision_claim import CollisionClaim
from .scan import (
    ScannerProcess, ScannerResult,
    RemoteScanLease,
)
from .auxiliary_process import (
    AuxiliaryCommands, AuxiliaryProcess, auxiliary_unavailable,
)
from .delete_commands import DeleteEffects, DeleteExecution, DeleteScanState, auto_purge_eligible
from .file_event import FileEvent
from .download_start_lifecycle import (
    DownloadStartLifecycle, DownloadStartMetadataListener,
)
from .extract import ExtractProcess, ExtractRequest
from .move_copy_ownership import MoveCopyAttempt, MoveCopyOwnership
from .native_child_placement import (
    NativeChildAttempt, NativeChildPlacement, NativeChildRecovery,
    NativeChildRuntime, NativeChildScope, NativeChildStep,
)
from . import placement_publication, stage_publication
from . import child_placement
from .child_placement import ChildPlacementAuthority as _NativeChildAuthority
from .placement_boundary import (
    AutomaticPlacementAuthority, PublishedPlacementSnapshot, placement_file_snapshot,
    ChildPublicationBoundary as _ChildPublicationBoundary, ManualRetryMove as _ManualRetryMove,
    PlacementControls as _PlacementControls, PlacementFence as _PlacementFence,
)
from .final_folder_presentation import FinalPresentationSources
from .placement_completion import (
    FinalPublicationReceipt, MoveBinding, PlacementCompletion,
)
from .settled_copy_recovery import (
    CopyRecoveryAdmission, CopyRecoveryPaths, CopyRecoverySavedIntent, CopyRecoverySource, CopyRecoveryState, SettledCopyRecovery,
)
from .placement_commands import (
    PlacementCommandScope, command_affects_transfer_paths, retry_paths_overlap,
)
from .placement_observation import LocalMovePublication, _MoveMutationTracker as _MoveMutationTracker
from .queue_admission import (
    ChildQueueGuard, QueueGuard, QueuePublication,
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
    CensusRoots, ChildResume, ChildResumeControls, ChildResumeEvidence, ChildResumeOwner,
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
from .observed_lock import ControllerLockMonitor, HOLD_LIMIT_NS, ObservedLock, defer_lock_observations
from .pair_activity import CommandActivity, PairActivityReader, PairRelocations, PlacementActivity
from .pair_work import PairWork, pair_path
from .path_pair_runtime import (
    ActiveScannerRuntime, LocalScannerRuntime, PathPairRuntime,
    PathPairRuntimePaths, RemoteScannerRuntime, fallback_runtime_paths,
    set_active_scanner_files, staging_path,
)
from .retry_execution import RetryMoveExecution, RetryPlacementEffects, RetryScanEvidence
from .retry_move import (
    MoveFromStagingResult, RetiredRetryCollision, RetryMoveCensus, RetryMoveCollisionEvidence,
    RetryMoveCoordinator, RetryMoveOperations,
)
from .retry_root_proof import (
    RootProofAuthority,
)
from .storage_geometry import (
    linux_mountinfo_roots, retry_root_layout_is_disjoint, retry_root_logical_scopes,
)
from .stop_execution import StopExecution
from .stop_settlement import StopAdmission, StopObserver, StopSettlement
from .startup_config import (
    missing_startup_fields, require_runtime_int, require_runtime_path,
    startup_passwords,
)
from .persist_keys import has_persist_marker, marker_paths_for_pair
from . import startup_resume
from .startup_resume import (
    FileResumePermission, StartupRecovery,
    StartupRecoveryActions, StartupRecoveryOwners, StartupRecoveryRoots,
    StartupStageListing,
    file_resume_permission,
)
from . import command_trace, executor_trace
from .archive_trace import ArchiveTrace, MoveReport
from .command import Command as ControllerCommand
from .command_completion import CommandCompletions, CompletionCustody, CompletionPublication, owns_completion_publication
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
from .stop_display_progress import StopDisplayProgress, StopPeerFences, queue_progress_peers
from . import private_observation
from .automatic_placement import _AutomaticMoveBoundary, _current_final_presentation_binding
from .model_updater import ModelUpdater
from . import stop_trace
from .auxiliary_runtime import AuxiliaryRuntime
from .path_pair_activation import (
    PathPairActivation, PathRuntimeEvents, PathRuntimeSources, PathRuntimeStart,
)
from .path_pair_refresh import PathPairRefresh, PathPairRefreshRequests, RefreshProgress, RefreshRuntimeState, RefreshWork
from .process_shutdown import ProcessShutdown
from .runtime_turn import CommandPhases, Effects, RuntimeTurn, RuntimeTurnWork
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
    report_remote_worker_failure, sample_memory_and_performance,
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
from model import ModelError, ModelFile, Model
from .errors import ControllerError as ControllerError, ModelPageBusyError as ModelPageBusyError, ModelPageCursorError as ModelPageCursorError
from .model_query import (
    MODEL_LEGACY_SCOPE_ID as MODEL_LEGACY_SCOPE_ID, ModelReadAccess, ModelReads, ModelReadSources,
    model_file_progress_presentation, model_page_record,
)
from lftp import Lftp, LftpError, LftpJobStatus
from transfer import RcloneTransferBackend, create_transfer_backend, RcloneTransferError
from .controller_persist import ControllerPersist, FolderIntentWrite
from .folder_commands import (
    FolderCommandWrites, FolderResumeStore, FolderWriteAuthority, FolderWriteScheduling,
    _AcceptedGuardedFolderQueue, _FolderWriteCommand,
)
from .folder_write_lifecycle import FolderWrites
from .model_summary import ModelProgressPresentation, model_record_visible_state
from .delete.auto_purge import AutoPurgeCandidates
from system import SystemFile

from .move_reservations import MoveReservations
from .placement_paths import PlacementPaths
from .child_delivery import ChildDelivery, ChildResults
from .placement_recovery import NativeSettlement, RecoveryBatch
from .collision_settlement import RetryMergeGate
from .collision_preparation import CollisionPreparationGate, RetryMembership

from .lftp_dispatch import LftpDispatch, DispatchTrace
from .child_resume_proof import ChildResumeProof
from .pending_queue_progress import PendingQueueProgress
from .placement_paths import RetirementJournals
from .controller_events import ControllerEvents

from .collision_evidence import CollisionHandoff, QueueCollisionEvidence, RetryCollisionEvidence
from .queue_telemetry import QueueTelemetry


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
    __copy_ownership: Optional[MoveCopyOwnership] = None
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
        return transfer_exclusions(
            file_id, is_dir, self._transfer_settings.exclude_patterns, builder=self.__model_builder,
            remote_ready=isinstance(remote, set) and path_pair_id in remote, trace=self.queue_events.trace(),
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
        lock = self.__work_state_lock
        return guard.authorize(
            staging_path, relative_path, lambda wait: lock.acquire(timeout=wait), lock.release,
            HOLD_LIMIT_NS / 1_000_000_000,
            lambda: guard.selection_is_current(
                file_id, pending, self.__pending_queues, generation=self._path_pair_refresh.generation,
                refreshing=self._path_pair_refresh.requested, closing=self.__lftp_owner.closing,
                reconciled=self.scan_authority.remote,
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
                 controller_persist_path: str | None = None):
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
        self.__folder_writes = FolderWrites[_FolderWriteCommand, Controller.Command](persist, self.wake_process, self.logger)
        self.__command_processes = CommandProcesses(self.wake_process, self._MAX_CONCURRENT_COMMAND_PROCESSES)
        self.__lftp_owner = LftpOperationOwner(lambda: self.wake_process())
        self._lftp_status = self.__lftp_owner.status
        # Diagnostic-only lineage for the current PTY status poll.
        self._poll_trace = PollTrace()
        self.__bind_transfer_status()
        self.__pending_queues = QueueDispatchRegistry()
        self.__transfer_lifecycle_epochs: dict[str, int] = {}
        self.__native_children = NativeChildRecovery[_NativeChildAuthority](self.wake_process)
        self.__archive_trace = ArchiveTrace(self.logger, "controller", getattr(context, "breadcrumb_trace", None))
        selected = os.environ.get("SEEDSYNC_TEMP_DIAG_FILE_ID")
        self.events = ControllerEvents(
            lambda: getattr(self.__context, "breadcrumb_trace", None), selected if selected and selected.strip() else None,
        )
        trace = getattr(self.__context, "breadcrumb_trace", None)
        self.__queue_executor_info_emitter = executor_trace.emitter_for(trace)

        # The command queue
        self.__command_queue = Queue()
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
        self.__model = Model(self.__persist.folder_resume_intents)
        self.__model.set_base_logger(self.logger)
        completion_trace = CompletionTrace(getattr(context, "breadcrumb_trace", None))
        self.__model.set_completion_provenance_diagnostics(completion_trace.provenance_enabled, completion_trace.provenance)
        # Lock for the model. Listeners may re-enter controller model access
        # while the model updater is mutating the model, so this must be reentrant.
        self.__model_lock = ObservedLock("model", self.logger, reentrant=True)
        self.__bind_model_reads()
        self.__persist_state_lock = persist.state_lock_for_monitor(self.logger)
        self.__lock_monitor = ControllerLockMonitor((self.__work_state_lock, self.__model_lock,
                                                      self.__command_flow_lock, self.__persist_state_lock))
        self.__progress_publication_epoch = 0
        self.download_starts = DownloadStartLifecycle()
        self._path_pair_refresh = PathPairRefreshRequests()
        self._transfer_settings = TransferSettings()

        # Model builder
        self.__model_builder = ModelBuilder(publish_rendered_roots=False)
        self._final_presentation_sources = self.__make_final_presentation_sources()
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
        self._move_attempts = MoveReservations()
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
        with self.__work_state_lock:
            extract_pending = bool(self._pair_work.extracting)
            validate_pending = bool(self._pair_work.validating)
        AuxiliaryRuntime(self._auxiliary.extract, self._auxiliary.validate).reap_idle(
            extracting=extract_pending, validating=validate_pending, grace=self.__AUXILIARY_WORKER_IDLE_GRACE_IN_SECS,
        )

    def __uses_async_lftp_owner(self) -> bool:
        """Only the real LFTP backend owns its PTY through this executor."""
        backend_name = getattr(self.__lftp, "backend_name", None)
        return isinstance(self.__lftp, Lftp) or backend_name == "lftp"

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
            census=lambda: self.__child_census_roots(),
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
        # The controller owns source and lifecycle mutations under this lock.
        # Keep the check short and release it before the backend can block.
        # This is the dispatch boundary: no other operation can introduce
        # a job between this worker's complete census and its dispatch.
        # Later controls queue behind this operation on the same executor.
        with self.__persist.state_transaction():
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

    def __transfer_roots(self) -> dict[str, tuple[object, object]]:
        pairs = getattr(self, "_Controller__path_pairs_by_id", None)
        if not isinstance(pairs, dict):
            return {}
        return {key: (getattr(pair, "remote_path", None), self._placement_paths.stage(key))
                for key, pair in pairs.items()}

    def __child_census_roots(self) -> CensusRoots:
        roots = Controller.__transfer_roots(self)
        if not roots:
            roots = {None: (self.__legacy_remote_path, self.__staging_path)}
        if any(not isinstance(remote, str) or not posixpath.isabs(remote) or
               not isinstance(staging, str) or not posixpath.isabs(staging)
               for remote, staging in roots.values()):
            raise ValueError("Incomplete child census roots")
        return {key: (posixpath.normpath(remote), posixpath.normpath(staging))
                for key, (remote, staging) in roots.items()}

    def __child_resume_controls(self, scope: PlacementCommandScope, file_id: str) -> ChildResumeControls:
        return ChildResumeControls(
            self.__pending_queues.sequence(file_id),
            self.__transfer_lifecycle_epochs.get(ModelFile.build_file_id(scope.root, scope.pair_id), 0),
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
            pair in self.scan_authority.local, pair in self.scan_authority.remote,
            tokens["local"].get(pair), tokens["remote"].get(pair), (scanner.session_token, scanner.generation),
        )

    def _resume_proof(self) -> ChildResumeProof:
        return ChildResumeProof(
            self.__child_resumes, self.__pending_queues, self.__model_builder, self.__model,
            self.scans.proof,
            lambda *args: self.__progressive_local_scan_state.current_root_scan_source_with_started_at(*args),
            self.__child_resume_controls, self.__child_resume_evidence,
            lambda: getattr(self.__context, "breadcrumb_trace", None),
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

    def _placement_fence(self, scope: PlacementCommandScope,
                         stage_source: Optional[child_placement.ChildPlacementSource] = None) -> _PlacementFence:
        root_id = ModelFile.build_file_id(scope.root, scope.pair_id)
        child_id = ModelFile.build_file_id(scope.child, scope.pair_id)

        generation = self._path_pair_refresh.generation if stage_source is None else stage_source.refresh_generation
        lifecycle = self.__placement_epochs(root_id, child_id) if stage_source is None else stage_source.lifecycle_epochs

        def is_current() -> bool:
            return (self._path_pair_refresh.generation == generation and not self._path_pair_refresh.requested
                    and self.__placement_epochs(root_id, child_id) == lifecycle)

        return _PlacementFence(scope, child_id, generation, lifecycle, is_current, self.__placement_controls)

    def __placement_epochs(self, root_id: str, child_id: str) -> tuple[int, int]:
        # A staged child can be ready before the first transfer command.
        epochs = getattr(self, "_Controller__transfer_lifecycle_epochs", {})
        return epochs.get(root_id, 0), epochs.get(child_id, 0)

    @contextmanager

    def __placement_controls(self) -> Iterator[_PlacementControls]:
        with self._path_pair_refresh.lock, self._placement_command_controls() as controls:
            yield controls

    @contextmanager

    def _placement_command_controls(self) -> Iterator[_PlacementControls]:
        with self.__command_flow_lock, self.__command_queue.mutex:
            processes = self.__command_processes
            yield _PlacementControls(self.__command_queue.queue, processes, processes.admissions.parked_commands(),
                                     self.__is_explicitly_stopped)

    def _has_retired_child_resume_route(self, root: str, child: str, pair_id: str | None) -> bool:
        return (self.__child_resumes.retired(ModelFile.build_file_id(child, pair_id),
                                            PlacementCommandScope(root, child, pair_id)) and
                self.__is_explicitly_stopped(root, pair_id))

    def __publish_accepted_queue(
            self, publication: QueuePublication, operation_sequence: int | None = None,
    ) -> None:
        publication.publish(
            operation_sequence, persist=self.__persist, builder=self.__model_builder, epochs=self.__transfer_lifecycle_epochs,
            starts=self.download_starts, status=self._lftp_status, visibility=self._final_moves,
            max_failures=self.__MAX_MOVE_FAILURES, asynchronous=self.__uses_async_lftp_owner, context=self.__context,
            logger=self.logger, trace=self.queue_events.trace(), flow=self.events.flow,
            writer=getattr(self, "_Controller__persist_controller_state", None), clear_move_retry=self._clear_move_retry_state,
            consume_completion=self._command_completions().consume, reset_retirement=lambda name, pair: self._retirement_journals.reset(name, pair),
            advance=lambda file: self.__advance_transfer_lifecycle(file.file_id, queued_file=file),
            publish_visibility=self._sync_final_move_succeeded_files_to_model,
        )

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
            getattr(self, "_Controller__transfer_lifecycle_epochs", {}).get(intent.file_id, 0),
            getattr(getattr(self, "_path_pair_refresh", None), "requested", False), self.__context,
            self.logger, self.events.command, self._auxiliary.validate.control_process.clear, trace,
        )

    def _stop_observer(self) -> StopObserver:
        return StopObserver.bind(
            self.__pending_queues, self.logger,
            lambda key: self._command_completions().consume(key),
        )

    def __settle_stops_from_snapshot(self, rows: tuple, healthy: bool,
                                     epoch: int, membership_complete: object) -> None:
        Controller._stop_observer(self).observe(
            self.__lftp_owner.operations(), rows, healthy, epoch, membership_complete, partial(Controller.__transfer_roots, self),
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
                    with self.__work_state_lock:
                        saving = self._folder_write_scheduling().schedule(
                            accepted, target, FolderIntentWrite(file_id, identity),
                            custody=partial(queue_staging.has_custody, source.stage_root, source.final_root,
                                            source.name, guarded.plan.leaves),
                        )
                dispatch.folder_resume_intent = None
        self.__publish_accepted_queue(guarded, operation.operation_sequence)
        if isinstance(guarded, ChildQueueGuard):
            Controller.__retain_lftp_child_resume(self, file_id, dispatch)
        if not saving:
            self._queue_replies().accepted(guarded.command, guarded.file)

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
        with self.__model_lock:
            self.__progress_publication_epoch = getattr(self, "_Controller__progress_publication_epoch", 0) + 1
            self.__retire_lftp_status_future_locked()
            stop.begin_observing(self.__progress_publication_epoch, now)
        self._lftp_status.refresh_at()

    def __rollback_lftp_operation(self, operation: _LftpOperation, completion: LftpCompletion,
                                  predecessor_failed: bool, dispatch: PendingQueueDispatch | None) -> None:
        LftpCommandRollback(
            self.__persist, getattr(self, "_Controller__persist_controller_path", None),
            self.__folder_writes, self.__startup_recovery_owners, self._startup_recovery,
            self._transfer_settings, self._lftp_status, self._poll_trace,
        ).apply(
            operation, completion, predecessor_failed, dispatch, queue_rollback=partial(Controller.__rollback_queue_dispatch, self),
            park_stop_restore=lambda restore: self._folder_write_scheduling().park_stop_restore(restore),
            stop_rollback=partial(Controller.__rollback_stop_admission, self),
            settle_stop=Controller._stop_observer(self).settle, retire_startup=lambda key: self._folder_resume().clear_presentation(key),
        )


    def __bind_transfer_status(self) -> None:
        def observe_children(statuses: list[LftpJobStatus], census: tuple) -> None:
            self.__child_resumes.observe_census(
                statuses, census, self.__child_census_roots, self.__pending_queues.sequence,
            )

        status = TransferStatusRuntime(
            StatusPollTransport(
                lambda: self.__lftp_owner, lambda: self.__lftp, lambda: self.__uses_async_lftp_owner(),
                lambda poll, binding: self.__submit_lftp_operation("status", poll, status_binding=binding),
            ),
            lambda: self._lftp_status,
            StatusPublicationFence(
                lambda: self.__model_lock, lambda: getattr(self, "_Controller__progress_publication_epoch", 0),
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
        self._has_current_complete_lftp_membership = status.has_current_complete_membership

    def _lftp_statuses_with_pending_dispatches(self, statuses: list[LftpJobStatus]) -> list[LftpJobStatus]:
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
                self.scan_authority.remote, probe=probe,
                pending_completion=self._pending_completions.contains_entry, resolve=self.__resolve_safe_final_move_paths,
                retirement=self._placement_paths.journal,
            )

        return ScanAccess(
            lambda: self.__model_lock,
            lambda: RootEvidence(
                getattr(self, "_Controller__model_builder", None),
                getattr(self, "_Controller__local_scan_process", None),
                getattr(self, "_Controller__progressive_local_scan_state", None),
                self.scan_authority.local,
                self.scan_authority.remote,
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
            lambda file_id: getattr(self, "_Controller__transfer_lifecycle_epochs", {}).get(file_id, 0),
            self.__is_explicitly_stopped, lambda: self.__persist.stopped_file_names, lambda: self._pending_completions,
            lambda: self.__pending_queues, lambda: getattr(self, "_Controller__work_state_lock", None),
        )

    @cached_property
    def stop_display(self) -> StopDisplayProgress:
        return StopDisplayProgress(
            StopPeerFences(
                self._lftp_status, lambda: self.__progress_publication_epoch,
                lambda side: getattr(self, f"_Controller__{side}_scan_process", None),
                lambda side: self.scan_authority.tokens.get(side, {}),
                lambda: (self._command_sequence.value, self._path_pair_refresh.generation, self._collisions.epoch),
                lambda file_id: self.__transfer_lifecycle_epochs.get(file_id, 0),
                partial(owns_completion_publication, self._pending_completions, self.__pending_completion_progress), self.__is_explicitly_stopped,
            ),
            native=lambda: isinstance(self.__lftp, Lftp), model=lambda: self.__model, builder=lambda: self.__model_builder,
        )

    def __make_final_presentation_sources(self) -> FinalPresentationSources:
        controller_ref = ref(self)

        def publish(sources: dict[str, SystemFile]) -> None:
            controller = controller_ref()
            if controller is not None:
                controller.__model_builder.set_transient_final_sources(sources)

        def current_binding(file_id: str, pair_id: Optional[str], require_published: bool) -> Optional[MoveBinding]:
            controller = controller_ref()
            if controller is None:
                return None
            return _current_final_presentation_binding(controller, file_id, pair_id, require_published)

        def compatible_fence(receipt: FinalPublicationReceipt) -> bool:
            scans = getattr(controller_ref(), "_Controller__progressive_local_scan_state", None)
            # A scanner replacement or root scan can release the fence
            # before an authoritative post-completion pair result is adopted.
            return not isinstance(scans, _ProgressiveScanAccumulator) or scans.awaits_post_move_scan(
                *receipt.scope.fence, receipt.completed_at, allow_released=True,
            )

        return FinalPresentationSources(publish, current_binding, compatible_fence)

    def __advance_transfer_lifecycle(
            self, file_id: str, *, explicit_stop: bool = False, queued_file: Optional[ModelFile] = None,
    ) -> None:
        owner = getattr(self, "_Controller__copy_ownership", None)
        if owner is not None:
            owner.discard(file_id)
        native_children = getattr(self, "_Controller__native_children", None)
        if native_children is not None:
            native_children.revoke_merge_plans(file_id)
        self._pending_completions.regular.discard(file_id)
        final_sources = getattr(self, "_final_presentation_sources", None)
        if final_sources:
            final_sources.discard(file_id)
        # Revoke the target immediately. Only an independently witnessed
        # peer may retain its last published counter.
        self.__persist.display_progress_floors.pop(file_id, None)
        evict_transfer_progress = getattr(
            getattr(self, "_Controller__model_builder", None), "evict_transfer_progress_for_lifecycle", None,
        )
        if callable(evict_transfer_progress):
            evict_transfer_progress({file_id})
        with self.__model_lock:
            display = self.__dict__.get("stop_display")
            peers = set() if display is None else display.prepare(file_id, explicit_stop=explicit_stop)
            if explicit_stop:
                self.__model.withdraw_folder_progress_for_stop(
                    file_id, getattr(self, "_Controller__transfer_lifecycle_epochs", {}).get(file_id, 0),
                )
            elif queued_file is not None:
                peers = queue_progress_peers(
                    queued_file, self.__model, self._placement_paths, self.scans.reconciled,
                    lambda file_id: self.__transfer_lifecycle_epochs.get(file_id, 0),
                )
            if peers:
                self.__model.clear_active_progress_overlays_except(peers)
            else:
                self.__model.clear_active_progress_overlays()
            self.__progress_publication_epoch = getattr(self, "_Controller__progress_publication_epoch", 0) + 1
            self.__retire_lftp_status_future_locked()
        self.__transfer_lifecycle_epochs[file_id] = self.__transfer_lifecycle_epochs.get(file_id, 0) + 1

        def belongs(child_id: str) -> bool:
            if child_id == file_id or child_id.startswith(file_id + "/"):
                return True
            if not child_id.startswith("[") or not file_id.startswith("["):
                return False
            try:
                root = json.loads(file_id)
                child = json.loads(child_id)
            except (ValueError, RecursionError):
                return False
            return (isinstance(root, list) and isinstance(child, list) and len(root) == len(child) == 2
                    and root[0] == child[0] and isinstance(root[1], str) and isinstance(child[1], str)
                    and child[1].startswith(root[1] + "/"))

        self.__child_resumes.invalidate_lifecycle(belongs)
        self.__child_retries.invalidate(belongs)

    def __retire_lftp_status_future_locked(self) -> None:
        """Invalidate the one in-flight status snapshot at a fence boundary."""
        self._lftp_status.retire()
        self.__lftp_owner.discard_status(cancel=True)
        self._poll_trace.correlation = None

    @cached_property
    def pair_relocations(self) -> PairRelocations:
        return PairRelocations(
            self._pair_work, lambda: self.__work_state_lock, lambda: self.pair_activity, lambda: self.__path_pairs_by_id,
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
            with self.__work_state_lock:
                return list(
                    getattr(self, "_Controller__active_downloading_file_names", []) +
                    getattr(self, "_Controller__active_extracting_file_names", []) +
                    list(self._pending_completions.snapshot().entries)
                )

        def invalidate_polls() -> None:
            self.__progress_publication_epoch = getattr(self, "_Controller__progress_publication_epoch", 0) + 1
            self.__retire_lftp_status_future_locked()

        return PathPairRefresh(
            self._path_pair_refresh, self.path_runtime,
            RefreshRuntimeState(
                lambda: self._shutdown.started, lambda: getattr(getattr(self, "_shutdown", None), "failed", False),
                lambda: getattr(getattr(self, "_shutdown", None), "startup_error", None),
            ),
            RefreshWork((
                lambda: not getattr(getattr(self, "_Controller__native_children", None), "has_rename_permits", lambda: False)(),
                lambda: not self.__settled_copies.projection_due,
                lambda: not self._move_attempts.copy_markers(),
                lambda: not any(move.retirement_admitted for move in self._move_attempts.manual()),
            ), lambda: self._collisions.cancel_for_refresh(), lambda: self._queue_retries().retire_for_refresh(),
                reset_authority, active_files,
            ),
            RefreshProgress(
                lambda: self.__model_lock, lambda: self.__model, self._lftp_status,
                lambda: getattr(self, "_Controller__progress_publication_epoch", 0), invalidate_polls,
                lambda file_id: getattr(self, "_Controller__transfer_lifecycle_epochs", {}).get(file_id, 0),
                lambda file: self.__is_explicitly_stopped(file.full_path, file.path_pair_id),
                partial(owns_completion_publication, self._pending_completions, self.__pending_completion_progress),
            ),
            self.wake_process, self.logger,
        )

    def request_lftp_reconfigure(self):
        with self.__model_lock:
            self.__model.clear_active_progress_overlays()
            self.__progress_publication_epoch = getattr(self, "_Controller__progress_publication_epoch", 0) + 1
            self.__retire_lftp_status_future_locked()
        self._transfer_settings.request()
        self._poll_trace.correlation = None
        self._lftp_status.refresh_at()
        self.wake_process()

    def __sync_private_move_copies(self) -> None:
        config = getattr(getattr(self, "_Controller__context", None), "config", None)
        config_path = getattr(config, "file_path", None)
        if not isinstance(config_path, str) or not config_path:
            return
        staging = self.__path_pair_staging_paths
        pairs = {
            pair_id: (pair.local_path, staging[pair_id] if pair_id in staging else self._placement_paths.stage(pair_id))
            for pair_id, pair in self.__path_pairs_by_id.items()
        }
        if not pairs and self.__legacy_local_path:
            pairs[None] = (self.__legacy_local_path, self.__staging_path)
        if self.__copy_ownership is None:
            self.__copy_ownership = MoveCopyOwnership(
                self.wake_process, placement_publication.has_linux_mountpoint_at_or_below, self.logger,
            )
        self.__copy_ownership.configure(config_path, pairs)

    def _automatic_root_copy_attempt(self, pair_id: str, file_id: str) -> Optional[MoveCopyAttempt]:
        owner = self.__copy_ownership
        return owner.root_attempt(pair_id, file_id) if owner is not None else None

    def _has_active_root_copy(self, file: ModelFile, binding: tuple[object, ...],
                              source: tuple[object, ...]) -> bool:
        owner = self.__copy_ownership
        pair_id = file.path_pair_id
        return (owner is not None and pair_id is not None and
                owner.has_current_root(pair_id, file.file_id, binding, source) and
                not self.__is_explicitly_stopped(file.full_path, pair_id))

    def _has_current_native_child_settlement(self, file: ModelFile) -> bool:
        pair_id = file.path_pair_id
        owner = getattr(self, "_Controller__native_children", None)
        scanner = self.__local_scan_process
        scans = self.__progressive_local_scan_state
        if pair_id is None or owner is None or not isinstance(scanner, ScannerProcess) or scans is None:
            return False
        session = scanner.session_token
        if scans.session_token != session:
            return False
        now = time.monotonic()
        for attempt in owner.live_child_settlements(pair_id, file.name):
            fence, authority = attempt.fence, attempt.authority
            if (attempt.retry_at <= now and authority is not None and fence is not None and fence.token is not None
                    and fence.matches(scanner, session) and scans.has_pending_root_move(pair_id, file.name, fence.token)
                    and authority.boundary._scope_epoch_current()
                    and not self.__is_explicitly_stopped(attempt.scope.child, pair_id)):
                return True
        return False

    def _take_root_copy_ready_signal(self, pair_id: Optional[str], file_id: str) -> bool:
        owner = self.__copy_ownership
        return owner is not None and owner.take_root_ready_signal(pair_id, file_id)

    def __bind_runtime_schedule(self) -> None:
        wake = ProcessWake()
        self.wake_process = wake.notify
        self.process_wake_generation = wake.generation
        self.wait_for_process_wake = wake.wait
        cadence = ProcessCadence((
            lambda: busy(self.__work_state_lock, lambda: (
                self._pending_completions or self.__pending_queues or
                self._pair_work.pending() or self._move_attempts.entries
            )),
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
        return writes is not None and writes.has_admission()


    def start(self) -> None:
        def prepare() -> None:
            self._stop_samples = stop_trace.BoundarySampler()
            self.__child_resumes.clear()
            self.scan_authority.reconcile(set(), set())
            self._active_demand = ActiveScanDemand()
            self._final_moves = FinalMoveVisibility()
            self.path_runtime.begin_inventory(self.__path_pairs_by_id)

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
        def reconfigure() -> None:
            # Writes reserved during Queue must submit against the mapping they proved.
            writes = getattr(self, "_Controller__folder_writes", None)
            if writes is None or not writes.has_admission():
                collisions = self._collisions
                self.path_refresh.turn(
                    lambda: (collisions.preparation is None and collisions.claim is None) or collisions.cancel_for_refresh(),
                )
            if (writes is None or not writes.has_admission()) and self._transfer_settings.take():
                apply_settings = partial(self._transfer_settings.apply, self.__lftp, self.__context.config)
                try:
                    if not self.__uses_async_lftp_owner():
                        apply_settings()
                    elif not self.__submit_lftp_operation("reconfigure", apply_settings):
                        self._transfer_settings.request()
                except Exception:
                    self._transfer_settings.request()
                    self.logger.exception("Ignoring lftp reconfigure failure")

        def update(publications: Effects, deliveries: Effects) -> None:
            self.__sync_private_move_copies()
            self.__recover_native_child_renames(publications, deliveries)
            self.__project_automatic_copy_recoveries(publications)
            diagnostic_roots = self.queue_events.capture()
            self.__updater.update()
            self._folder_resume().retire_completed(self.scans.reconciled)
            self.queue_events.observe(diagnostic_roots)

        return RuntimeTurn(
            RefreshRuntimeState(lambda: self._shutdown.started, lambda: self._shutdown.failed,
                                lambda: self._shutdown.startup_error),
            CommandPhases(lambda: self.__drain_lftp_operations(), lambda deliveries: self.__cleanup_commands(deliveries),
                        lambda deliveries: self.__process_commands(deliveries)),
            RuntimeTurnWork(lambda: self.__propagate_exceptions(), reconfigure, update,
                            lambda: self.__reap_idle_auxiliary_workers(), lambda: self.__log_memory_usage()),
            context=lambda: self.__context, persist=lambda: self.__persist, poll_correlation=lambda: self._poll_trace.correlation,
            breadcrumb=lambda *args, **kwargs: self.events.record(*args, **kwargs), logger=self.logger,
        )

    def exit(self) -> None:
        refresh = getattr(self, "_path_pair_refresh", None)
        self._shutdown.exit_runtime(
            refresh.close if refresh is not None else lambda: None,
            self.__quiesce_before_runtime_exit, self.__close_runtime,
        )

    def __quiesce_before_runtime_exit(self, runtime_allocated: bool) -> None:
        if (sampler := getattr(self, "_stop_samples", None)) is not None:
            self._shutdown.attempt("boundary sampler", sampler.close)
        if runtime_allocated:
            self.__command_processes.begin_close(self.__command_flow_lock, self._delete_execution().rollback_stop)
        updater = getattr(self, "_Controller__updater", None)
        self._shutdown.seal_runtime_work(
            self.__work_state_lock, self.__native_children, self.__settled_copies,
            updater.startup_stage_reads if isinstance(updater, ModelUpdater) else None,
        )
        self._folder_command_writes().close()
        self._shutdown.drain_runtime_work(self.__copy_ownership, self.__native_children)
        retry_commands = self.__retry_moves.close(self._move_attempts.manual())
        with self.__model_lock:
            # The web job can still serve the last published progress while Controller exits.
            self.__progress_publication_epoch = getattr(self, "_Controller__progress_publication_epoch", 0) + 1
            self.__retire_lftp_status_future_locked()
        with self.__work_state_lock:
            retry_commands.extend(self.__native_children.take_directory_commands())
            retry_commands.extend(self.__retry_moves.close_collision_requests(self.__command_queue))
            starting = self._auxiliary.starts.take_all(self._pair_work.dispatching)
        for command in retry_commands:
            for callback in command.callbacks:
                self._shutdown.attempt(
                    "Retry Move callback",
                    lambda: callback.on_failure("Move retry outcome unavailable during shutdown", 503),
                )
        for command in starting:
            for callback in command.callbacks:
                self._shutdown.attempt(
                    "auxiliary start callback", lambda: callback.on_failure(auxiliary_unavailable(command), 503),
                )
        self._collisions.shutdown()

    def __settle_transfer_shutdown_outcomes(self) -> None:
        for intent in tuple(self.__deferred_queue_intents.values()):
            if intent.stop_settlement is not None:
                intent.stop_settlement.settle(self.logger, False, "Stop outcome unavailable during shutdown", 503)
        for operation in self.__lftp_owner.operations():
            if getattr(operation, "stop", None) is not None:
                Controller._stop_observer(self).settle(operation, False, "Stop outcome unavailable during shutdown", 503)
            dispatch = getattr(operation, "pending_dispatch", None)
            if operation.action == "queue" and isinstance(dispatch, PendingQueueDispatch) and \
                    (guarded := dispatch.take_guard()) is not None:
                self._queue_retries().notify_failure(guarded.command, "transfer backend is shutting down", 503)

    def __close_runtime(self) -> None:
        try:
            self._shutdown.drain_transfer(self.__lftp_owner, self.__lftp, self.__settle_transfer_shutdown_outcomes)
        finally:
            self._shutdown.attempt("local delete proofs", self._delete_execution().cancel_proofs)
            self._shutdown.attempt(
                "command processes", self.__command_processes.close, self._shutdown.stop, self.__command_flow_lock,
            )
            self._shutdown.close_runtime(
                self.path_runtime.capture(), self._auxiliary.extract, self._auxiliary.validate,
                getattr(self.__dict__.get("path_runtime"), "retirement", None), self.__mp_logger,
                getattr(self, "_Controller__lock_monitor", None),
            )

    def __bind_model_reads(self) -> None:
        reads = ModelReads(ModelReadSources(
            lambda: ModelReadAccess(self.__model_lock, lambda: self.__model),
            lambda: getattr(self, "_Controller__model_builder", None),
            lambda: getattr(self, "_Controller__path_pairs_by_id", {}),
            lambda: (
                scan_read(self, "local", "_Controller__reconciled_local_path_pair_ids", frozenset()),
                scan_read(self, "remote", "_Controller__reconciled_remote_path_pair_ids", frozenset()),
            ),
            lambda: scan_read(self, "snapshot", "_Controller__scan_authority_snapshot", {}),
            lambda: getattr(getattr(self, "_Controller__context", None), "breadcrumb_trace", None),
            lambda: getattr(getattr(self, "_Controller__context", None), "performance_diagnostics", None),
        ))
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

    def _model_file_page_record_with_overlay(
            self, file: ModelFile, file_id: Optional[str] = None,
    ) -> dict[str, object]:
        return model_page_record(file, file_id, model=self.__model)

    def _model_file_progress_presentation(
            self, file: ModelFile, file_id: Optional[str] = None,
    ) -> ModelProgressPresentation:
        return model_file_progress_presentation(self.__model, file, file_id)

    @cached_property
    def scan_authority(self) -> ScanAuthorityState:
        return ScanAuthorityState(
            lambda: self.__model_lock, lambda: self.__model,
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

    def _mark_current_process_final_publication(self, file_id: str) -> None:
        self.__record_current_process_final_publication(file_id)
        # Final is already published. A periodic Active scan can pick up
        # the change if the immediate wake fails during scanner shutdown.
        try:
            self.__active_scan_process.force_scan()
        except Exception:
            self.logger.warning("Active scan request failed after final publication", exc_info=True)

    def __record_current_process_final_publication(self, file_id: str) -> None:
        self._final_moves.published.add(file_id)
        evict_active_file_ids = getattr(self.__model_builder, "evict_active_file_ids", None)
        if callable(evict_active_file_ids):
            evict_active_file_ids({file_id})

    def _final_move_succeeded_files_for_model(self) -> set[str]:
        """Return move markers that represent a user-selected staging workflow."""
        if not self.__explicit_staging_path_configured:
            return set()
        markers = set(self.__persist.final_move_succeeded_file_names)
        recovery = getattr(self, "_Controller__native_children", None)
        if recovery is not None:
            # A native marker authorizes journal handoff. It becomes a
            # model completion only after that exact handoff has been checked.
            markers.difference_update(recovery.unconfirmed_files())
        return markers

    def _sync_final_move_succeeded_files_to_model(self) -> None:
        self.__model_builder.set_final_move_succeeded_files(
            self._final_move_succeeded_files_for_model()
        )

    def _snapshot_delete_command_file_ids(self) -> Set[str]:
        with self.__command_flow_lock:
            return self.__command_processes.admissions.file_ids()

    def _confirm_fresh_healthy_download_starts(self, statuses: List[LftpJobStatus]) -> None:
        # Controller.process and ModelUpdater serialize base-model updates and
        # recency writes with the outer Persist and Work locks. Capture listener
        # payloads before any callback can re-enter that update.
        listeners, candidates = self.download_starts.confirmation_candidates(
            status.file_id for status in statuses if status.state == LftpJobStatus.State.RUNNING
        )
        needs_snapshot = any(not isinstance(listener, DownloadStartMetadataListener) for listener in listeners)
        needs_metadata = any(isinstance(listener, DownloadStartMetadataListener) for listener in listeners)
        notifications: list[tuple[FileEvent | None, ModelFile | None]] = []
        for file_id, entry in candidates:
            try:
                file = self.__model.get_file(file_id)
            except ModelError:
                continue
            if not self.download_starts.confirm(file_id, entry):
                continue
            self.download_history.started(file.file_id)
            if not listeners:
                continue
            metadata = FileEvent.capture(file) if needs_metadata else None
            snapshot = None
            if needs_snapshot:
                try:
                    snapshot = file.detached_snapshot()
                except Exception:
                    self.logger.warning("Download start listener snapshot failed", exc_info=True)
            notifications.append((metadata, snapshot))
        for metadata, snapshot in notifications:
            for listener in listeners:
                try:
                    if isinstance(listener, DownloadStartMetadataListener):
                        assert metadata is not None
                        listener.notify(metadata)
                    elif snapshot is not None:
                        listener(snapshot)
                except Exception:
                    self.logger.warning("Download start listener failed", exc_info=True)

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

    def __is_previously_downloaded(self, name: str, path_pair_id: Optional[str] = None) -> bool:
        return has_persist_marker(self.__persist.downloaded_file_names, name, path_pair_id)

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
            lambda: self.__pending_queues, lambda: self.__model_lock, lambda: self.__model,
            lambda file_id, sequence: self.events.flow(file_id, sequence),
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

    def __resolve_safe_final_move_paths(
            self, name: str, path_pair_id: Optional[str] = None, *, exact_placement: bool = False,
    ) -> Optional[Tuple[str, str, str, str]]:
        return self._placement_paths.resolve(name, path_pair_id, exact_placement=exact_placement)

    def __collision_move_relative_paths(self, file_id: str) -> tuple[str, ...] | None:
        collision_paths = getattr(self.__model_builder, "get_staging_collision_relative_paths", None)
        try:
            paths = collision_paths(file_id) if callable(collision_paths) else None
        except Exception:
            return None
        return paths if isinstance(paths, tuple) else None

    def __move_from_staging(
            self,
            name: str,
            path_pair_id: Optional[str] = None,
            require_collision_proof: bool = False,
            anchored_paths: Optional[Tuple[str, str, str, str]] = None,
            automatic_move_boundary: placement_publication.PublicationFence | None = None,
            *, retirement_journal_enabled: bool = True,
            retired_collision: RetiredRetryCollision | None = None,
            retry_first_claim: RetryFirstClaim | None = None,
            observation_owner: str | None = None,
    ) -> MoveFromStagingResult:
        observation = private_observation.ScopedMoveObservation.start(
            name, path_pair_id, automatic=automatic_move_boundary is not None, collision_proof=require_collision_proof,
            owner=observation_owner,
        )
        result = None
        try:
            result = self.__move_from_staging_impl(
                name, path_pair_id, require_collision_proof, anchored_paths, automatic_move_boundary,
                retirement_journal_enabled=retirement_journal_enabled, observation=observation,
                retired_collision=retired_collision, retry_first_claim=retry_first_claim,
            )
            return result
        finally:
            if observation is not None:
                observation.finish(result)

    def __move_from_staging_impl(
            self,
            name: str,
            path_pair_id: Optional[str] = None,
            require_collision_proof: bool = False,
            anchored_paths: Optional[Tuple[str, str, str, str]] = None,
            automatic_move_boundary: placement_publication.PublicationFence | None = None,
            *, retirement_journal_enabled: bool = True,
            observation: private_observation.ScopedMoveObservation | None = None,
            retired_collision: RetiredRetryCollision | None = None,
            retry_first_claim: RetryFirstClaim | None = None,
    ) -> MoveFromStagingResult:
        resolved = anchored_paths if anchored_paths is not None else self.__resolve_safe_final_move_paths(
            name, path_pair_id, exact_placement=True,
        )
        if resolved is None:
            return MoveFromStagingResult.FAILED
        staging_path, final_path = resolved[:2]
        native_children = self.__native_children

        trace_file_id = ModelFile.build_file_id(name, path_pair_id)
        report = MoveReport(self.logger, self.__archive_trace, name, path_pair_id, staging_path, final_path, trace_file_id)
        automatic = automatic_move_boundary if isinstance(automatic_move_boundary, _AutomaticMoveBoundary) else None
        updater = getattr(self, "_Controller__updater", None)
        scans = getattr(self, "_Controller__progressive_local_scan_state", None)
        publication = LocalMovePublication(
            name, path_pair_id, begin=getattr(updater, "begin_final_move_local_root_invalidation", None),
            finish=getattr(updater, "finish_final_move_local_root_invalidation", None),
            pending=getattr(scans, "has_pending_root_move", None),
            bind=getattr(automatic_move_boundary, "bind_move_invalidation", None),
            record=getattr(automatic_move_boundary, "record_final_publication", None),
        )
        move = stage_publication.StagePublication(
            name, path_pair_id, resolved, automatic_move_boundary, publication, report,
            breadcrumb_trace=getattr(self.__context, "breadcrumb_trace", None),
            copy_placement=automatic.copy_placement if automatic is not None else None,
            retired_collision=retired_collision,
        )
        def plan_automatic_merge():
            assert automatic is not None and path_pair_id is not None
            stopped = partial(self.__is_explicitly_stopped, path_pair_id=path_pair_id)
            native = None
            if (self._placement_paths.config and self.__copy_ownership is not None
                    and isinstance(self.__local_scan_process, ScannerProcess)):
                native = stage_publication.NativeMergeAdmission(self._placement_fence, self._child_placement_source_proof)
            merge = move.plan_merge(
                native_children, self._collisions.claim, lambda: self._placement_paths.peers(path_pair_id),
                self.__model_builder, automatic, stopped, native,
            )
            if isinstance(merge, child_placement.ChildPlacementOffer):
                return merge.submit_merge(native_children, self.__child_retries, stopped, self._child_delivery.place)
            return merge

        return move.run(
            lambda: self.__local_scan_process, self._collisions, native_children, self.__model_builder,
            observe_paths=observation.observe_paths if observation is not None else None,
            collision_paths=self.__collision_move_relative_paths if require_collision_proof else None,
            recheck_paths=partial(self.__resolve_safe_final_move_paths, name, path_pair_id, exact_placement=True)
            if anchored_paths is None else None,
            retirement_context=(lambda: (self._placement_paths.config, self._placement_paths.remote(path_pair_id)))
            if retirement_journal_enabled else None,
            read_copy=partial(self.__check_copy_retirement, name, path_pair_id, automatic.directory_recovery_source)
            if automatic is not None and path_pair_id is not None else None,
            held_claim=self.__held_retry_move_claim,
            claim_leaf=partial(self._retry_execution().prepare_first_claim, retry_first_claim) if retry_first_claim is not None else None,
            retry_depth=self._FINALIZED_RETRY_MAX_DEPTH, claim_limit=_COLLISION_CLAIM_SCAN_LIMIT,
            plan_automatic_merge=plan_automatic_merge
            if automatic is not None and path_pair_id is not None and not require_collision_proof else None,
            submit_terminal=self.__start_collision_terminal, record=self.events.record,
        )

    def __check_copy_retirement(
            self, name: str, pair_id: str, source: Callable[[], CopyRecoverySource | None],
            lane: MoveCopyAttempt, paths: CopyRecoveryPaths,
    ) -> retirement_journal.PreparedCopyRecovery | None:
        publication_source = source()
        scope = PlacementCommandScope.retry(name, pair_id, retry_root_logical_scopes(name, *paths.roots))
        fence = self._placement_fence(scope)
        file_id = fence.child_id
        peers = self._placement_paths.peers(pair_id)
        saved_intent = None
        if publication_source is not None:
            resume_path = getattr(self, "_Controller__persist_controller_path", None)
            saved = self.__persist.folder_resume_intents.get(file_id)
            if resume_path is not None and saved is not None:
                saved_intent = CopyRecoverySavedIntent(resume_path, saved)
            if self.__has_copy_recovery_resume_owner(scope, except_saved_id=file_id if saved_intent is not None else None):
                publication_source = saved_intent = None

        def observe() -> CopyRecoveryState:
            tokens = self.scan_authority.tokens
            local, remote = self.__local_scan_process, self.__remote_scan_process
            return CopyRecoveryState(
                (local, local.session_token), (remote, remote.session_token), self._lftp_status.rows,
                self._lftp_status.idle_authoritative, (tokens["local"].get(pair_id), tokens["remote"].get(pair_id)),
            )

        admission = CopyRecoveryAdmission(
            paths, fence, observe, self.__try_placement_commit,
            lambda: retry_root_layout_is_disjoint(name, *paths.roots, peers, linux_mountinfo_roots()),
            source=publication_source, saved_intent=saved_intent,
        )

        def claim(install: Callable[[], None]) -> Callable[[], None]:
            if admission.saved_intent is not None and not self.__copy_recovery_resume_is_current(admission):
                raise OSError(errno.EAGAIN, "copy recovery authority changed", paths.journal)
            admission.install_marker(self._move_attempts.entries, self._move_attempts.overlaps, install)
            return partial(self._release_move_attempt, file_id, scope)

        return self.__settled_copies.check(
            lane, admission, claim, partial(self.__commit_automatic_copy_recovery, admission), self.__persist,
        )

    def __commit_automatic_copy_recovery(
            self, admission: CopyRecoveryAdmission, controls: _PlacementControls,
            revoke: Callable[[], bool] | None = None,
    ) -> bool:
        """Commit the exact no-payload result. The ordinary Controller turn projects it."""
        fence, paths = admission.fence, admission.paths
        file_id, scope = fence.child_id, fence.scope
        if ((admission.saved_intent is None) != (revoke is None)
                or self._pair_work.reserved(scope.pair_id)
                or not self.__copy_recovery_resume_is_current(admission)
                or self.__native_children.unresolved_root(scope.pair_id, scope.root)
                or self.__native_children.overlaps_bound_paths(paths.source, paths.final)
                or admission.has_reservation_conflict(self._move_attempts.entries, self._move_attempts.overlaps)):
            return False
        if not self.__model_lock.acquire(blocking=False):
            return False
        try:
            published, job = self.__model.published_file_with_job_identity(file_id)
            if not admission.matches_publication(published, job):
                return False
            if any(scope.overlaps_path(value) for value in self.pair_activity.busy_ids(
                    scope.pair_id, ignored_pending_completion_file_id=file_id,
                    ignored_deferred_move_file_id=file_id, publication_controls=controls,
            )):
                return False
            return self.__settled_copies.commit(self.__persist, fence, self.download_history.clock, revoke)
        finally:
            self.__model_lock.release()

    def __copy_recovery_resume_is_current(self, admission: CopyRecoveryAdmission) -> bool:
        fence = admission.fence
        except_saved = fence.child_id if admission.saved_intent is not None else None
        return (admission.saved_record_is_current(self.__persist.folder_resume_intents,
                                                  getattr(self, "_Controller__persist_controller_path", None))
                and not self.__has_copy_recovery_resume_owner(fence.scope, except_saved_id=except_saved))

    def __has_copy_recovery_resume_owner(self, scope: PlacementCommandScope, *, except_saved_id: str | None = None) -> bool:
        if any(file_id != except_saved_id and scope.overlaps_path(file_id)
               for file_id in self.__persist.folder_resume_intents):
            return True
        if except_saved_id is not None:
            updater = getattr(self, "_Controller__updater", None)
            if isinstance(updater, ModelUpdater) and updater.startup_stage_reads.pending_folder(except_saved_id) is not None:
                return True
        pending = getattr(self, "_Controller__folder_writes", ())
        return any(scope.overlaps_path(file_id) for file_id in pending) or (
            except_saved_id is not None and (
                any(scope.overlaps_path(file_id) for file_id in self.__startup_recovery_owners)
                or any(scope.overlaps_path(file_id) for file_id in self.__deferred_queue_intents)
                or any(operation.action != "status" and scope.overlaps_path(operation.file_id)
                       for operation in self.__lftp_owner.operations())
            )
        )

    def __project_automatic_copy_recoveries(self, publications: list[Callable[[], None]]) -> None:
        owner = self.__settled_copies
        if not owner.projection_due:
            return
        with self.__work_state_lock, self.__model_lock, ExitStack() as projection_scope:
            with self._path_pair_refresh.lock:
                projection = projection_scope.enter_context(owner.project_next(self.__persist))
            if projection is not None:
                fence = projection.fence
                file_id = fence.child_id
                try:
                    file = self.__model.get_file(file_id)
                except ModelError:
                    file = ModelFile(fence.scope.root, True)
                    file.path_pair_id = fence.scope.pair_id
                self._clear_move_retry_state(file_id, clear_failure_marker=False)
                ModelUpdater._clear_pending_completion_progress_floor(self, file_id)
                if projection.retired_saved_intent and not self.__has_copy_recovery_resume_owner(fence.scope):
                    self._folder_resume().clear_presentation(file_id)
                self._command_completions().publish_placement(
                    file, PlacementCompletion.durable_publication(project_history=True),
                )
                publications.append(partial(self.__wake_native_active_scan, self.__active_scan_process))
        if owner.projection_due:
            publications.append(self.wake_process)

    @property
    def _retirement_journals(self) -> RetirementJournals:
        return RetirementJournals(self._placement_paths, self.__persist.final_move_succeeded_file_names)

    def __native_child_io_blocks_file(self, file: ModelFile, ignore: NativeChildPlacement | None = None) -> bool:
        owner = self.__native_children
        if owner.unresolved_root(file.path_pair_id, file.full_path, ignore=ignore):
            return True
        if not owner.has_attempts():
            return False
        paths = self.__resolve_safe_final_move_paths(file.full_path, file.path_pair_id)
        return paths is not None and owner.overlaps(paths[2], paths[3], ignore)

    def __command_placement_blocked(self, command: Command, file: ModelFile) -> bool:
        file_id, retry = file.file_id, command.retry_move_copy
        own_native = (retry.native_placement if retry is not None
                      and self._move_attempts.entries.get(file_id) is retry else None)
        return (self.__native_child_io_blocks_file(file, own_native) or
                any(scope.overlaps_path(file_id) for scope in self._move_attempts.copy_markers()) or
                any(move is not retry and move.retirement_admitted and self._move_attempts.root_overlaps(move.authority, file_id)
                    for move in self._move_attempts.manual()))

    def _guard_native_child_local_scan(self, scanner: ScannerProcess, events: list[ScannerResult]) -> list[ScannerResult]:
        return self.__native_children.guard_local_scan(
            scanner, events, self.__updater.begin_final_move_local_root_invalidation,
            self.__updater.finish_final_move_local_root_invalidation,
        )

    def __recover_native_child_renames(
            self, publications: list[Callable[[], None]] | None = None,
            terminal_deliveries: list[Callable[[], None]] | None = None,
    ) -> None:
        batch = RecoveryBatch(
            self.__native_children, lambda: self._placement_paths, lambda: self.__local_scan_process,
            self.__updater, self.__persist, self.__work_state_lock, self.__defer_native_directory_reply,
            self._release_move_attempt, self.__native_settlement, self.logger,
        )
        batch.recover(publications, terminal_deliveries)

    def __defer_native_directory_reply(
            self, deliveries: list[Callable[[], None]], attempt: NativeChildAttempt[_NativeChildAuthority], result: CommandReply,
    ) -> None:
        deliver = child_placement.native_directory_reply(
            attempt, result, lambda file_id: self.__model.get_file(file_id), self.events.command,
            self.queue_events.callback, self.logger,
        )
        if deliver is not None:
            deliveries.append(deliver)

    def __wake_native_active_scan(self, scanner: ScannerProcess) -> None:
        # A replacement scanner already starts with a new active inventory.
        if scanner is self.__active_scan_process:
            try:
                scanner.force_scan()
            except Exception:
                self.logger.warning("Could not request the post-retirement active scan", exc_info=True)

    def __finish_native_directory_effects(
            self, attempt: NativeChildAttempt, scanner: ScannerProcess | None, file: ModelFile | None,
    ) -> None:
        deliver = child_placement.native_directory_reply(
            attempt, CommandReply(), lambda _: file, self.events.command,
            self.queue_events.callback, self.logger,
        )
        if deliver is not None:
            deliver()
        if scanner is not None:
            self.__wake_native_active_scan(scanner)

    @contextmanager

    def __try_placement_commit(self) -> Iterator[Optional[_PlacementControls]]:
        with defer_lock_observations(), self.__persist.try_state_transaction() as acquired, ExitStack() as held:
            if not acquired:
                yield None
                return
            for lock in (self.__work_state_lock, self._path_pair_refresh.lock, self.__command_flow_lock,
                         self.__command_queue.mutex, self._move_attempts.lock):
                if not lock.acquire(blocking=False):
                    yield None
                    return
                held.callback(lock.release)
            processes = self.__command_processes
            yield _PlacementControls(self.__command_queue.queue, processes, processes.admissions.parked_commands(),
                                     self.__is_explicitly_stopped)

    def __try_native_publication_commit(
            self, attempt: NativeChildAttempt[_NativeChildAuthority], expected: child_placement.NativePlacementPublication,
    ) -> NativeChildStep:
        with self.__try_placement_commit() as controls:
            if controls is None:
                return NativeChildStep.WAITING
            scope = attempt.scope
            pair = self.__get_path_pair(scope.pair_id)
            runtime = NativeChildRuntime(self._placement_paths.config, getattr(pair, "remote_path", None),
                                         self._placement_paths.stage(scope.pair_id), getattr(pair, "local_path", None))
            current = child_placement.NativePublicationState(
                runtime, self.__local_scan_process, self._move_attempts.entries.get(scope.file_id),
                bool(getattr(pair, "enabled", False)), scope.file_id in getattr(self, "_Controller__folder_writes", ()),
            )
            return expected.commit(attempt, self.__native_children, self.__persist, current, controls,
                                   self.download_history.backfill)

    def __native_settlement(self, attempt: NativeChildAttempt, runtime: NativeChildRuntime,
                            scan: child_placement.NativeChildScanPublication,
                            publications: list[Callable[[], None]] | None) -> NativeChildStep:
        settlement = NativeSettlement(
            self.__native_children, self.__copy_ownership, self.__persist, self._path_pair_refresh.lock,
            lambda: self._path_pair_refresh.requested,
            lambda key: key in getattr(self, "_Controller__folder_writes", ()),
            self._reserve_move_attempt, self.__publish_anchored_child, self.__record_staging_child_result,
            self._placement_fence, self.__placement_controls,
            partial(
                self._folder_write_scheduling().park_native_retirement,
                refresh=self._path_pair_refresh, endpoint=lambda: self._folder_resume().endpoint(),
            ),
            self.__try_native_publication_commit, self.__project_native_directory_completion,
            lambda: partial(self.__wake_native_active_scan, self.__active_scan_process), self.logger,
        )
        return settlement.advance(attempt, runtime, scan, publications)

    def __project_native_directory_completion(self, attempt: NativeChildAttempt) -> Callable[[], None]:
        scope = attempt.scope
        file_id = scope.file_id
        live_retry = attempt.directory_command is not None
        project = attempt.take_projection()
        root_file = None
        if project or live_retry:
            try:
                root_file = self.__model.get_file(file_id)
            except ModelError:
                root_file = None
            if root_file is None:
                root_file = ModelFile(scope.root, True)
                root_file.path_pair_id = scope.pair_id
            if project:
                self._clear_move_retry_state(file_id)
                self._command_completions().publish_placement(
                    root_file, PlacementCompletion.durable_publication(project_history=live_retry),
                )
        # The Local scan accepts this root after handoff finishes its invalidation.
        scanner = self.__active_scan_process if project else None
        return partial(self.__finish_native_directory_effects, attempt, scanner, root_file)

    def __publish_anchored_child(
            self, scope: NativeChildScope | PlacementCommandScope,
            paths: tuple[str, str, str, str], boundary: _ChildPublicationBoundary, *, owner: str | None = None,
    ) -> MoveFromStagingResult:
        return self.__move_from_staging(
            scope.child, scope.pair_id, anchored_paths=paths,
            automatic_move_boundary=boundary, retirement_journal_enabled=False, observation_owner=owner,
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
            self.__deferred_queue_intents, self.__transfer_lifecycle_epochs,
            lambda root, pair: self._queue_readiness().collision_remote(root, pair),
            self.__resolve_safe_final_move_paths, self.__model_builder, self.scan_authority,
            lambda: self.__local_scan_process,
        )

    def _collision_gate(self) -> CollisionPreparationGate:
        return CollisionPreparationGate(
            self._collisions, self.__command_queue, self.__persist.state_transaction, self.__work_state_lock,
            self._path_pair_refresh.lock, lambda: self._path_pair_refresh.requested, self.__placement_controls,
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
            self._collisions, self._move_attempts, self.__command_queue, self.__persist.state_transaction,
            self.__work_state_lock, self._path_pair_refresh.lock, lambda: self._path_pair_refresh.requested,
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
        if self.__copy_ownership is not None:
            pending_ids = self._pending_completions.snapshot().file_ids
            manual_ids = {attempt.authority.target.file_id for attempt in self._move_attempts.manual()}
            self.__copy_ownership.retain(candidate_file_ids | manual_ids | pending_ids)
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
        epochs = self.__placement_epochs(ModelFile.build_file_id(root_name, path_pair_id),
                                         ModelFile.build_file_id(child_name, path_pair_id))
        return child_placement.ChildPlacementSource(
            remote_identity, epochs, self._path_pair_refresh.generation,
        )

    @property
    def _child_delivery(self) -> ChildDelivery:
        return ChildDelivery(
            self.__native_children, self.__copy_ownership, self.__child_retries, self.__model_builder,
            self.__is_explicitly_stopped, self._child_placement_source_proof, lambda offer: self._resume_proof().authorize(offer),
            self._reserve_move_attempt, self._release_move_attempt, lambda: self._placement_paths,
            self._placement_fence,
            lambda: (self.__local_scan_process, getattr(self, "_Controller__progressive_local_scan_state", None)),
            self.__publish_anchored_child, self.wake_process, self.__record_staging_child_result,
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

    def __record_staging_child_result(
            self, scope: NativeChildScope | PlacementCommandScope, child_file_id: str, result: MoveFromStagingResult,
            *, resume: ChildResume | None = None, request_active_scan: bool = True,
    ) -> None:
        results = ChildResults(
            self.__child_retries, self.__child_resumes, self.__persist, self.download_history.complete_root,
            self.__model_builder, self._final_moves.awaiting_active_scan, self._mark_current_process_final_publication,
            self.__record_current_process_final_publication, self.__pending_queues,
            self._sync_final_move_succeeded_files_to_model, getattr(self.__context, "breadcrumb_trace", None),
            self._final_moves.published,
        )
        results.settle(scope, child_file_id, result, resume=resume, request_active_scan=request_active_scan)

    def _command_completions(self) -> CommandCompletions:
        updater = getattr(self, "_Controller__updater", None)
        return CommandCompletions(
            self.__persist, self._pending_completions, self.__pending_completion_progress, self._root_retries,
            self.__model_builder, self.__model, getattr(self, "_Controller__model_lock", None), self._placement_paths,
            self.download_starts, self._final_moves, self.__local_scan_process, updater, isinstance(updater, ModelUpdater),
            getattr(self, "_Controller__progressive_joint_mode", False), self.__MAX_MOVE_FAILURES, self.logger,
            CompletionPublication(
                self.__advance_transfer_lifecycle, self._record_completion_scan_join_breadcrumb,
                self._sync_final_move_succeeded_files_to_model, self._mark_current_process_final_publication,
                self.__record_current_process_final_publication, self.clear_extracted_marker,
            ),
        )

    def _completion_custody(self) -> CompletionCustody:
        return CompletionCustody(
            self._pair_work, self.__lftp_owner, self._lftp_status, self.__lftp, self._placement_paths,
            self._path_pair_refresh, self.__deferred_queue_intents, self.__child_resumes, self._root_retries,
            getattr(self, "_final_presentation_sources", None), linux_mountinfo_roots, self.__child_census_roots,
            self.pair_activity.busy_ids, self._has_current_complete_lftp_membership,
        )

    def _clear_move_retry_state(self, file_id: str, *, clear_failure_marker: bool = True) -> None:
        self._command_completions().clear_retry(file_id, clear_failure_marker=clear_failure_marker)

    def _pending_regular_completion_ownership_clear(self, file: ModelFile) -> bool:
        return self._completion_custody().regular_ownership_clear(file)

    def _partial_local_scan_protected_roots(self, pair_id: str | None) -> set[str] | None:
        return self._completion_custody().protected_roots(pair_id)

    def _retry_execution(self) -> RetryMoveExecution:
        return RetryMoveExecution(
            self.__persist, self.__model, self.__model_builder, self._collisions,
            self._move_attempts, self.__child_resumes, self.__deferred_queue_intents, self.__pending_queues,
            self.__command_queue, self.__command_processes, self._pair_work, self.__lftp_owner, self._lftp_status, self.__retry_moves,
            self.__updater, self._root_retries, self.__retry_scan_evidence, lambda: self._placement_paths,
            self._path_pair_refresh, self.__transfer_lifecycle_epochs, self.__copy_ownership,
            self._command_completions(), self._completion_custody(), self.logger,
            RetryPlacementEffects(
                self.pair_activity.busy_ids,
                self.scans.proof, self.scans.has_proof,
                self.scans.reconciled, self.__resolve_safe_final_move_paths,
                self._placement_fence, self.__try_placement_commit,
                self.__collision_move_relative_paths,
                self.__prepare_collision_claim, self.__start_collision_terminal, self.__move_from_staging,
                self.retry_collision.confirmed, self.download_history.completed, self.__uses_async_lftp_owner,
                self.get_retry_move_claim_observation,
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
            getattr(self, "_Controller__last_remote_reconciliation_healthy", False), self.__lftp,
        )

    def __make_retry_moves(self) -> RetryMoveCoordinator:
        return RetryMoveCoordinator(
            self.wake_process, self.logger,
            RetryMoveOperations(
                observe_claim=self.get_retry_move_claim_observation,
                has_failed_move=lambda *args: self._retry_execution().has_failure(*args),
                inspect_collision=lambda *args: self._retry_execution().inspect_collision(*args),
                collision_evidence=lambda *args: self._retry_execution().collision_evidence(*args),
                complete_membership=self._has_current_complete_lftp_membership,
                idle_for_collision=lambda *args: self._retry_execution().collision_idle(*args),
                explain_refusal=self.__retry_move_authority_details,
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
            self.__persist, self.__model, self.__model_builder, self.__model_lock,
            getattr(self, "_Controller__folder_writes", None), self._placement_paths, self.__context.config.lftp,
            isinstance(self.__lftp, Lftp), self._transfer_settings.exclude_patterns, self._path_pair_refresh,
            getattr(self, "_Controller__transfer_lifecycle_epochs", {}),
            getattr(self, "_Controller__progressive_remote_scan_state", None),
            getattr(self, "_Controller__persist_controller_state", None), self.logger,
        )

    def _delete_execution(self) -> DeleteExecution:
        return DeleteExecution(
            self.__persist, getattr(self, "_Controller__persist_controller_path", None), self.__command_queue,
            self.__command_processes, self.__deferred_queue_intents, self.__pending_queues, self._pair_work,
            self._lftp_status, self._root_retries, self.__model_builder, lambda: self.__active_downloading_file_names,
            self.__transfer_lifecycle_epochs, self.__context.config, self.__lftp, self.__mp_logger, self.__ssh_password,
            self._path_pair_refresh, lambda: self._placement_paths, self.__delete_scan_state,
            self._collisions, self._auto_purge, lambda: self.__command_flow_lock,
            lambda file_id: self._auxiliary.validate.control_process.clear(file_id), self._folder_resume,
            self._command_completions,
            DeleteEffects(
                self.events.command, self.__advance_transfer_lifecycle, self.scans.reconciled,
                self._has_active_collision_comparison, self.pair_activity.busy_ids,
                self.transfer_authority.lifecycle_token, self._placement_fence, self.queue_command, self.transfer_authority.remote_delete_eligible,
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

    def _startup_recovery_saved_folders(self, pair_id: Optional[str]) -> frozenset[str]:
        return frozenset(marker_paths_for_pair(
            getattr(self.__persist, "folder_resume_intents", {}), pair_id,
        ))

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
        if side == "local":
            self.scan_authority.local.discard(pair_id)
            self._Controller__last_local_reconciliation_healthy = False
        else:
            self.scan_authority.remote.discard(pair_id)
            self._Controller__last_remote_reconciliation_healthy = False

    def _queue_issuer(self, writes: FolderCommandWrites | None = None) -> QueueIssuer:
        transport = self._queue_transport()
        return QueueIssuer(
            self._folder_command_writes() if writes is None else writes, transport, self._queue_startup(transport),
            self.__lftp_owner, self._lftp_status, self.download_starts, self.__transfer_lifecycle_epochs,
            self._path_pair_refresh,
            partial(owns_completion_publication, self._pending_completions, self.__pending_completion_progress),
            self._queue_collision_admission, self.__queue_staging_plan, self.__queue_staging_dispatch_current,
            self._placement_fence, self.__publish_accepted_queue, self.__rollback_queue_dispatch,
        )

    def _queue_collision_admission(self) -> QueueCollisionAdmission:
        retries = self._queue_retries()
        scans = retries.readiness.read()
        return QueueCollisionAdmission(
            self._collisions, retries, self.__model_builder, scans.local, self.__updater, scans.remote_ready,
            self.__transfer_lifecycle_epochs, retries.trace, self.logger, retries.resolve_paths,
            retries.readiness.collision_remote, self.__start_collision_terminal, self.__prepare_collision_claim,
            retries.trace.sink,
        )

    def _queue_startup(self, transport: QueueTransport | None = None) -> QueueStartup:
        updater = getattr(self, "_Controller__updater", None)
        return QueueStartup(
            self.__pending_queues, self.__startup_recovery_owners, self._startup_recovery,
            self._queue_transport() if transport is None else transport, self._queue_readiness(),
            getattr(updater, "startup_stage_reads", None),
            getattr(updater, "saved_folder_scan_authority", lambda _pair: None),
            partial(startup_owned_paths, busy_for_pair=self.pair_activity.busy_ids,
                    pending=self.__pending_queues, intents=self.__deferred_queue_intents,
                    children=self.__child_resumes, operations=self.__lftp_owner),
            partial(owns_completion_publication, self._pending_completions, self.__pending_completion_progress),
            self._move_attempts, self._root_retries, self.__lftp_owner, self.__work_state_lock, self.wake_process, self.logger,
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
            self.__folder_writes, self._pair_work, self.__work_state_lock,
            getattr(self, "_Controller__persist_controller_path", None),
        )

    def _folder_command_writes(self) -> FolderCommandWrites:
        replies = self._queue_replies()
        retries = self._queue_retries()
        return FolderCommandWrites(
            self._folder_write_scheduling(), self.__command_queue, retries, self.__pending_queues, self.logger,
            FolderWriteAuthority(
                self.__pending_queues, self.__deferred_queue_intents, self._path_pair_refresh, self.__native_children,
                self._folder_resume, self.__lftp_owner, self.__work_state_lock, self.scans.proof,
                self.__transfer_exclude_patterns, self.__queue_staging_plan,
            ), replies, self.queue_events.trace(),
        )

    def _queue_readiness(self) -> QueueReadiness:
        return QueueReadiness(
            self.__queue_scan_state, self._folder_resume, self.__model, self.__model_builder, lambda: self._placement_paths,
            self.scans.proof, self.scans.has_proof,
            self.scans.fresh, self.scans.missing, self.__invalidate_queue_scan,
            self.scans.reconciled, self.__queue_staging_scope_clear, lambda: self._completion_custody().census_current(),
        )

    def __queue_scan_state(self) -> QueueScanState:
        return QueueScanState(
            getattr(self, "_Controller__local_scan_process", None), getattr(self, "_Controller__remote_scan_process", None),
            self.scan_authority.tokens, self.scan_authority.local,
            self.scan_authority.remote, self.scan_authority.snapshot,
            getattr(self, "_Controller__progressive_remote_scan_state", None),
        )

    def _reconcile_pending_queue_dispatches_from_fresh_status(
            self, statuses: Sequence[LftpJobStatus] | Set[str],
            idle_completion_proven_file_ids: Optional[Set[str]] = None,
            diagnostic_statuses: Optional[Sequence[LftpJobStatus]] = None,
            filtered_status_file_ids: Optional[Set[str]] = None,
            poll_correlation: Optional[str] = None,
            retired_final_folder_file_ids: Optional[Set[str]] = None,
    ) -> set[tuple[str, Optional[str], Optional[str]]]:
        if not self.__pending_queues and not self.__startup_recovery_owners:
            return set()
        return QueueStatusReconciler(
            self.__pending_queues, self.__lftp_owner, self.__startup_recovery_owners, self.__persist, self.__model_builder,
            self._pending_completions, self.__path_pairs_by_id, self.__active_downloading_file_names,
            isinstance(self.__lftp, Lftp), self._has_current_complete_lftp_membership,
            lambda file_id, dispatch, receipt: self._folder_resume().proves_final_queue(
                file_id, dispatch, receipt, reconciled=self.scans.reconciled,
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
        self.__sync_private_move_copies()
        updater.update()


    __update_model = _update_model_compat

    def _stop_execution(self) -> StopExecution:
        updater = getattr(self, "_Controller__updater", None)
        return StopExecution(
            self.__pending_queues, self.download_starts, self.__persist.stopped_file_names, self.__deferred_queue_intents,
            self._lftp_status, self._path_pair_refresh.generation, self.__transfer_lifecycle_epochs, self.__context,
            self.logger, self.__command_queue, self.__lftp_owner, self._active_demand, self._placement_paths,
            getattr(self, "_Controller__persist_controller_path", None),
            updater.startup_stage_reads if isinstance(updater, ModelUpdater) else None,
            self.__command_processes, lambda: self.__command_flow_lock, self._folder_resume(),
            self._folder_write_scheduling(), self._queue_retries(),
            self._command_completions(), self.__lftp, self.__uses_async_lftp_owner(),
            self.__submit_lftp_operation, self.__finish_deferred_stop, self.__rollback_stop_admission,
            self.__advance_transfer_lifecycle, self._auxiliary.validate.control_process.clear,
            self.events.command, self.__observe_stop_boundary, self.__progress_publication_epoch,
        )

    def __process_commands(self, terminal_deliveries: list[Callable[[], None]] | None = None):
        """Fence every dequeued command until this drain has finished."""
        work_lock_attempt_ns = command_trace.now_ns()
        # The relocation barrier sees either a parked owner or the completed
        # drain, including its reservation cleanup.
        with terminal_replies(self.logger, terminal_deliveries) as deliveries, self.__work_state_lock:
            work_lock_acquired_ns = command_trace.now_ns()
            drain = CommandDrain(self.__command_queue, self.__command_flow_lock,
                                 self.__command_processes.admissions, self._auxiliary.starts,
                                 self.command_targets.resolve, lambda: self.__model.structure_generation,
                                 self._pair_work, self._collisions,
                                 self.__command_placement_blocked, self._has_active_collision_comparison,
                                 getattr(self, "_Controller__folder_writes", None))
            retry = self.__retry_moves
            writes = self._folder_command_writes()
            census_current = self._retry_execution().census_current
            CommandTurn(drain, writes.retries, self.__pending_queues, self.__child_resumes,
                        retry, self.events.command).execute(
                deliveries, (work_lock_attempt_ns, work_lock_acquired_ns),
                runtime_error=lambda: self.path_runtime.error, retire_startup=self._folder_resume().clear_presentation,
                resume_folders=partial(
                    writes.resume,
                    finish_queue=lambda launch, stopped, fail: self._queue_issuer(writes).finish(launch, stopped, fail),
                    finish_stop=lambda launch, stopped, fail: self._stop_execution().finish(launch, stopped, fail),
                    native_failure=self.__defer_native_directory_reply,
                ),
                reconcile_pending=partial(retire_missing_queue_dispatches, self.__pending_queues, self.__model,
                                          self.queue_events.trace(), self.events.flow),
                retry_ready=partial(retry.dequeued, census_current=census_current),
                resume_retries=lambda: retry.continuations(
                    self._move_attempts.manual(), census_current, self._take_root_copy_ready_signal,
                    status_pending=self.__lftp_owner.status_future is not None,
                ),
                refresh_pending=lambda: self.__has_pending_folder_write_admission() and (
                    self._path_pair_refresh.requested or self._transfer_settings.requested
                ), supersede_copy=self._move_attempts.supersede, record_ingress=self.record_queue_ingress_phase,
                dispatch=self.__dispatch_selected_command, join_proofs=self.__join_command_proofs,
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

    def __log_memory_usage(self) -> None:
        sample_memory_and_performance(
            self.__memory_monitor, getattr(self.__context, "performance_diagnostics", None),
            self.__model_lock, lambda: self.__model, self.__persist, self.__path_pairs_by_id,
            self.__active_downloading_file_names, self.__active_extracting_file_names, self.__command_processes,
        )

    def __retry_move_authority_details(
            self, file: ModelFile, evidence: RetryMoveCollisionEvidence, renewal: Optional[RetryMoveCensus],
    ) -> dict[str, object]:
        """Explain a refused renewal without exposing file or pair identifiers."""
        file_id, pair_id = file.file_id, file.path_pair_id
        prefix = file.full_path + "/"

        def summarize(ids: set[str]) -> dict[str, int | bool]:
            same_pair = subtree = 0
            for candidate in ids:
                path = pair_path(candidate, pair_id)
                if path is None:
                    continue
                same_pair += 1
                if path.startswith(prefix):
                    subtree += 1
            return {"total": len(ids), "same_pair": same_pair, "below_target": subtree, "exact": file_id in ids}

        pending_completion = self._pending_completions.snapshot().file_ids
        with self._move_attempts.lock:
            move_reservations = set(self._move_attempts.entries)
            deferred_moves = set(self._root_retries.deferred)
            pending_auto_purge = self._auto_purge.snapshot()
        pair_busy = self.pair_activity.busy_ids(
            pair_id, file_id, pending_completion_scope=file.full_path if pair_id is not None else None,
        )
        statuses = evidence.statuses
        cached_active = {
            status.file_id for status in statuses or []
            if status.state in (LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING)
        }
        status_witness = self._lftp_status.latest
        return {
            "active_owners": summarize(evidence.active_file_ids),
            "cached_active": summarize(cached_active),
            "pair_busy": summarize(pair_busy),
            "pair_busy_outside_completion_registries": summarize(pair_busy - pending_completion - deferred_moves),
            "pending_completion": summarize(pending_completion),
            "deferred_move": summarize(deferred_moves),
            "reserved_move": summarize(move_reservations),
            "pending_auto_purge": summarize(pending_auto_purge),
            "pending_extract": summarize(set(self._pair_work.extracting)),
            "pending_validation": summarize(set(self._pair_work.validating)),
            "non_status_lftp_operation": any(operation.action != "status" for operation in self.__lftp_owner.operations()),
            "poll_requested": renewal is not None,
            "poll_inflight": evidence.poll_pending,
            "poll_result_observed": renewal is not None and status_witness is not None
            and status_witness is not renewal.previous_status_witness,
            "replacement_complete_empty": renewal is not None and statuses is not renewal.previous_statuses
            and not statuses and self._has_current_complete_lftp_membership(statuses),
        }

    def __held_retry_move_claim(self) -> CollisionClaim | None:
        retry_moves = getattr(self, "_Controller__retry_moves", None)
        return retry_moves.held_claim() if retry_moves is not None else None

    def take_manual_retry_status_refresh(self, now: datetime) -> bool:
        """Consume one native status poll request from the current guarded claim."""
        retry_moves = getattr(self, "_Controller__retry_moves", None)
        if retry_moves is None or not retry_moves.has_guarded_poll():
            return False
        return retry_moves.take_guarded_poll(
            now, self.__retry_moves.incarnation, self._ACTIVE_PROCESS_INTERVAL_SECONDS,
        )

    def get_retry_move_claim_observation(self, subject_sha256: str) -> dict[str, object]:
        """Observe an exact manual comparison without settling or waking it."""
        return self.__retry_moves.observe_claim(subject_sha256, getattr(self, "_Controller__work_state_lock", None))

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
            lambda: getattr(self.__context, "config", None), lambda: self.__work_state_lock, lambda: self.__model_lock,
            lambda: self.__model, lambda: self.__model_builder, runtime_containers,
        )

    def __propagate_exceptions(self) -> None:
        self._shutdown.observe_workers(
            self.__lftp, self.__active_scan_process, self.__local_scan_process,
            self.__remote_scan_process, remote_failed=partial(
                report_remote_worker_failure, self.__context.status.controller, self.logger, self.events.record,
            ),
        )
        self.__mp_logger.propagate_exception()
        self._auxiliary.extract.observe()
        self._auxiliary.validate.observe()

    def __complete_delete_remote_lifecycle(self, file_id: str, event_file: FileEvent | None) -> None:
        self.__advance_transfer_lifecycle(file_id)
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
            self._sync_final_move_succeeded_files_to_model()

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
    _Controller__move_from_staging = __move_from_staging

    def _Controller__queue_delete_local_process(self, file, post_callback):
        return self._delete_execution().queue_auto_purge(file, post_callback)

    _Controller__recover_interrupted_downloads = __recover_interrupted_downloads
    _Controller__set_active_scanner_files = __set_active_scanner_files

    def _Controller__should_auto_purge_local_file(self, file):
        if not auto_purge_eligible(file, self.__persist):
            return False
        with self.__command_flow_lock:
            return not self.__command_processes.admissions.pending(file.file_id, Controller.Command.Action.DELETE_LOCAL)
