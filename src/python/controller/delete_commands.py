"""Own Local and Remote Delete admission, custody, and native launch."""

from __future__ import annotations

from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING, Callable, ContextManager, Mapping, Optional

from model.transfer import TransferStatus
from model import ModelFile

from .command import Command
from .command_cleanup import CommandProcess, DeleteCommand
from .command_completion import owns_completion_publication
from .delete import DeleteRemoteProcess
from .delete.auto_purge import eligible_for_purge
from .delete.delete_plan import LocalDeleteMode, LocalDeleteScope, absent_repair_blocker
from .delete_ingress import AutoPurgeRequest
from .persist_keys import has_persist_marker, marker_paths_for_pair
from .placement_commands import PlacementCommandScope, retry_paths_overlap
from .queue_command import transfer_relative_path
from .scan.scanner_process import force_scan_with_caller

from .startup_config import runtime_int_or_default, runtime_str_or_default

if TYPE_CHECKING:
    from logging import Logger
    from queue import Queue
    from common import Config, MultiprocessingLogger

    from .collision_work import CollisionWork
    from .command_cleanup import CommandProcesses
    from .command_completion import CommandCompletions
    from .controller_persist import ControllerPersist
    from .delete.auto_purge import AutoPurgeCandidates
    from .delete.delete_plan import LocalDeleteProof
    from .folder_commands import FolderResumeStore
    from .lftp_status_intake import LftpStatusState
    from .model_builder import ModelBuilder
    from .pair_work import PairWork
    from .path_pair_refresh import PathPairRefreshRequests
    from .placement_boundary import PlacementFence
    from .placement_paths import PlacementPaths
    from .queue_dispatch_registry import QueueDispatchRegistry
    from .queue_retry import DeferredQueueOwner
    from .root_move_retries import RootMoveRetries
    from .scan import ScannerProcess
    from .scan.access import ScanAccess


def auto_purge_eligible(file: ModelFile, persist: ControllerPersist) -> bool:
    return eligible_for_purge(
        file,
        lambda path, pair: has_persist_marker(persist.downloaded_file_names, path, pair),
        lambda path, pair: has_persist_marker(persist.stopped_file_names, path, pair),
        persist.extracted_file_names,
    )


@dataclass(frozen=True)
class DeleteScanState:
    local: ScannerProcess
    remote: ScannerProcess
    legacy_local: bool
    legacy_remote: bool
    remote_ready: set[str | None]


@dataclass(frozen=True)
class DeleteEffects:
    record: Callable[..., None]
    advance: Callable[[str], None]
    scans: ScanAccess
    comparing: Callable[[str, str | None], bool]
    busy_ids: Callable[..., set[str]]
    lifecycle: Callable[[ModelFile], tuple[int, int]]
    fence: Callable[[PlacementCommandScope], PlacementFence]
    enqueue: Callable[[Command], None]
    remote_delete_eligible: Callable[[ModelFile], bool]


@dataclass(frozen=True)
class DeleteExecution:
    persist: ControllerPersist
    persist_path: str | None
    ingress: Queue[Command]
    processes: CommandProcesses
    intents: DeferredQueueOwner
    pending: QueueDispatchRegistry
    work: PairWork
    status: LftpStatusState
    root_retries: RootMoveRetries
    builder: ModelBuilder
    downloading: Callable[[], list[tuple[str, str | None, str | None]]]
    epochs: Mapping[str, int]
    config: Config
    backend: object
    mp_logger: MultiprocessingLogger
    ssh_password: str | None
    refresh: PathPairRefreshRequests
    paths: Callable[[], PlacementPaths]
    scans: Callable[[], DeleteScanState]
    collisions: CollisionWork
    purge: AutoPurgeCandidates
    command_lock: Callable[[], ContextManager[object]]
    clear_validation: Callable[[str], None]
    folder_resume: Callable[[], FolderResumeStore]
    completions: Callable[[], CommandCompletions]
    effects: DeleteEffects
    failure_limit: int
    logger: Logger

    def scope_for(self, file: ModelFile) -> LocalDeleteScope:
        paths = self.paths()
        path_pair = paths.pairs.get(file.path_pair_id)
        stage = paths.stage(file.path_pair_id)
        partial_size = None
        if (file.parent is not None and not file.is_dir and file.state == ModelFile.State.DEFAULT and file.local_size is not None
                and file.remote_size is not None and 0 < file.local_size < file.remote_size):
            root = file.full_path.partition("/")[0]
            key = ModelFile.build_file_id(root, file.path_pair_id)
            if (self.completions().pending.folders.mirror(key) is not None
                    and not has_persist_marker(self.persist.stopped_file_names, root, file.path_pair_id)):
                partial_size = file.local_size
        return LocalDeleteScope(
            path_pair.local_path if path_pair is not None else paths.legacy_final,
            stage if path_pair is not None or file.path_pair_id is None else paths.stage(),
            stage,
            transfer_relative_path(file), bool(file.is_dir),
            file.local_size is not None, file.state == ModelFile.State.MOVE_FAILED,
            partial_size=partial_size,
        )

    def repair_blocker(self, file: ModelFile) -> Optional[str]:
        path_pair = self.paths().pairs.get(file.path_pair_id)
        file_id, pair_id = file.file_id, file.path_pair_id
        return absent_repair_blocker(
            file, pair_enabled=getattr(path_pair, "enabled", False) is True,
            terminal_failure=self.persist.move_failure_counts.get(file_id, 0) >= self.failure_limit,
            scans_current=lambda: (
                bool(self.scans().legacy_local)
                and bool(self.scans().legacy_remote)
                and self.effects.scans.reconciled(pair_id)
            ),
            status=self.status, poll_healthy=getattr(self.backend, "last_status_poll_healthy", False) is True,
            staging_busy=lambda: (file_id in self.builder.get_unresolved_staging_collision_file_ids()
                                  or self.effects.comparing(file.full_path, pair_id)),
            transfer_busy=lambda: (file_id in self.effects.busy_ids(pair_id, ignored_dispatch_file_id=file_id)
                                   or file_id in self.root_retries.due),
        )

    def active(self, file_id: str, action: Command.Action | None = None) -> bool:
        with self.command_lock():
            return bool(self.processes.admissions.native_for(file_id, action))

    def pending_local(self, file_id: str) -> bool:
        with self.command_lock():
            return self.processes.admissions.pending(file_id, Command.Action.DELETE_LOCAL)

    def overlaps_transfer(self, file: ModelFile) -> bool:
        """A folder operation and a transfer underneath it share the same physical tree."""
        owned = self.pending.keys() | self.intents.keys()
        owned.update(ModelFile.build_file_id(name, pair) for name, pair, _ in self.downloading())
        owned.update(
            status.file_id for status in self.status.rows or ()
            if getattr(status, "state", None) in (TransferStatus.State.QUEUED, TransferStatus.State.RUNNING)
        )
        with self.ingress.mutex:
            owned.update(command.filename for command in self.ingress.queue
                         if command.action == Command.Action.QUEUE)
        return file.file_id in owned or any(
            retry_paths_overlap(path, file.full_path)
            for path in marker_paths_for_pair(owned, file.path_pair_id)
        )

    def cancel_proofs(self) -> None:
        with self.command_lock():
            proofs = self.processes.admissions.take_proofs(resume=False)
            self.work.dispatching.difference_update(proof.file_id for _, proof in proofs)
        for command, _ in proofs:
            CommandProcess.notify_unstarted(tuple(command.callbacks))

    def queue_auto_purge(self, file: ModelFile, post_callback: Callable[[], None]) -> None:
        # ModelUpdater supplies the authoritative candidate and its rescan.
        command = Command(Command.Action.DELETE_LOCAL, file.file_id, origin="auto_purge")
        command.auto_purge = AutoPurgeRequest(file.local_modified_timestamp, post_callback, file.path_pair_id)
        command.lifecycle_token = self.effects.lifecycle(file)
        self.effects.enqueue(command)

    def rollback_stop(self, owner: CommandProcess) -> None:
        with self.persist.state_transaction():
            with self.command_lock():
                if owner.owns_stop(self.epochs.get(owner.file_id)):
                    self.persist.stopped_file_names.discard(owner.file_id)

    def rescan_local(self, pair_id: str | None) -> None:
        if pair_id is None:
            force_scan_with_caller(self.scans().local, caller="delete_local")
        else:
            force_scan_with_caller(self.scans().local, pair_id, caller="delete_local")

    def launch_worker(self, delete: DeleteCommand, proof: LocalDeleteProof | None) -> None:
        file = delete.file
        if self.effects.scans.blocked(file):
            delete.refuse("Delete target could not be verified")
            return
        if not delete.reserve_worker(proof, partial(self.folder_resume().cancel, file), self.effects.advance):
            return
        if proof is not None:
            target = proof
            purge = delete.command.auto_purge
            rescan = purge.rescan if purge is not None else partial(self.rescan_local, file.path_pair_id)
        else:
            config = self.config.lftp
            pair = self.paths().pairs.get(file.path_pair_id)
            target = partial(
                DeleteRemoteProcess,
                remote_address=runtime_str_or_default(config.remote_address, ""),
                remote_username=runtime_str_or_default(config.remote_username, ""),
                remote_password=self.ssh_password,
                remote_port=runtime_int_or_default(config.remote_port, 22),
                remote_path=pair.remote_path if pair else self.paths().legacy_remote,
                file_name=transfer_relative_path(file),
            )
            rescan = self.scans().remote.force_scan
        delete.start_worker(
            target, post_callback=rescan, logger=self.mp_logger, markers=self.persist.stopped_file_names,
            lifecycle=self.epochs.get, clear_validation=self.clear_validation,
            record=self.effects.record,
        )

    def delete_local(self, delete: DeleteCommand) -> None:
        command, file = delete.command, delete.file
        file_id, auto_purge = file.file_id, command.auto_purge
        if self.effects.scans.blocked(file):
            if auto_purge is not None:
                self.purge.defer(file.path_pair_id, file_id)
            delete.refuse("Delete target could not be verified")
            return
        if auto_purge is not None:
            pair = self.paths().pairs.get(file.path_pair_id)
            if not delete.verify_auto_purge(
                    eligible=auto_purge_eligible(file, self.persist), refreshing=self.refresh.requested,
                    enabled=file.path_pair_id is None or (pair is not None and getattr(pair, "enabled", True)),
                    lifecycle_current=lambda: command.lifecycle_token == self.effects.lifecycle(file),
                    remote_covered=lambda: (self.scans().legacy_remote if file.path_pair_id is None
                                            else file.path_pair_id in self.scans().remote_ready),
                    defer=self.purge.defer,
            ):
                return
        busy = self.overlaps_transfer(file)
        completions = self.completions()
        completion = not busy and owns_completion_publication(completions.pending, completions.progress, file_id)
        if not delete.verify_local(
                busy=busy, completion=completion,
                auxiliary=file_id in self.work.extracting or file_id in self.work.validating,
        ):
            return
        proof = delete.prepare_local(
            self.collisions, partial(self.active, file_id, command.action),
            partial(self.effects.comparing, file.full_path, file.path_pair_id),
            partial(self.scope_for, file), lambda: self.epochs.get(file_id, 0),
        )
        if proof is None:
            return
        if (proof.plan.requires_absence_proof and self.effects.scans.refreshing(file.path_pair_id)
                and delete.wait_for_repair_scan()):
            return
        if (failure := proof.refusal(command.filename, partial(self.repair_blocker, file))) is not None:
            delete.refuse(*failure)
            return
        if proof.plan.mode is LocalDeleteMode.METADATA_REPAIR:
            folder = self.folder_resume().for_file(file)
            repair_scope = PlacementCommandScope(file.full_path.split("/", 1)[0], file.full_path, file.path_pair_id)
            failure = proof.authorize_metadata_repair(
                self.persist, self.persist_path, folder,
                authority_current=self.effects.fence(repair_scope).is_current, logger=self.logger,
            )
            if failure is not None:
                delete.refuse(*failure)
                return
            if folder is not None:
                self.folder_resume().clear_presentation(folder[0])
            self.persist.stopped_file_names.add(file_id)
            self.clear_validation(file_id)
            completions.delete_local(file_id, file.path_pair_id, file.name)
            delete.complete_metadata(proof.plan.mode.value, self.effects.record)
            return
        self.launch_worker(delete, proof)

    def delete_remote(self, delete: DeleteCommand) -> None:
        file = delete.file
        if delete.verify_remote(
                lambda token: token == self.effects.lifecycle(file) and self.effects.remote_delete_eligible(file),
        ):
            # The scan wait ends before placement. Keep the whole source
            # guarded while the adopted directory still contains Stage.
            root = file.full_path.partition("/")[0]
            key = ModelFile.build_file_id(root, file.path_pair_id)
            pending = self.completions().pending
            retired = pending.folders.mirror(key)
            if (retired is not None
                    and pending.contains_scope(root, file.path_pair_id)
                    and not has_persist_marker(self.persist.stopped_file_names, root, file.path_pair_id)):
                local = self.builder.get_local_source_root(key) if file.parent is None else None
                if (key in pending.folders or (file.parent is None and retired.stage_adopted)
                        or (local is not None and (local.is_staging or local.has_staging_origin))):
                    delete.refuse("Transfer is still pending or active; Delete Remote was rejected")
                    return
            self.launch_worker(delete, proof=None)
