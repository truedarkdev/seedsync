"""Join durable Queue and Stop receipts to the command attempt they own."""

from __future__ import annotations

from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING, Callable, Protocol

from model import ModelFile

from .command import Command
from .command_reply import CommandReject, CommandReply
from .folder_write_lifecycle import FolderWriteKind, FolderWriteResult
from .queue_dispatch import FOLDER_WRITE_FAILED as _FOLDER_WRITE_FAILED, QueueLaunch as _QueueLaunch
from .stop_command import StopLaunch, StopRoute
from .stop_settlement import StopRestore
from .scan.queue_rescan import reserve_local_queue

if TYPE_CHECKING:
    from logging import Logger
    from system import SystemFile
    from queue import Queue
    from .controller_persist import ControllerPersist, FolderIntentWrite
    from .folder_write_lifecycle import FolderWrites
    from .native_child_placement import NativeChildAttempt
    from .pair_work import PairWork
    from .queue_dispatch import FolderQueueAuthority
    from .queue_dispatch_registry import QueueDispatchRegistry
    from .queue_retry import DeferredQueueOwner, JoinedQueueHandoff
    from .queue_retry_scheduler import QueueRetryScheduler
    from .scan import ScannerProcess
    from .startup_resume import SavedFolderSource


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


_FolderWriteCommand = _QueueLaunch | _AcceptedGuardedFolderQueue | StopLaunch | StopRestore | _NativeFolderRetirement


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
    persist: ControllerPersist
    pending: QueueDispatchRegistry
    intents: DeferredQueueOwner
    refreshing: bool
    generation: int

    def current(
            self, launch: _FolderWriteCommand, *, current_attempt: Callable[[str], NativeChildAttempt | None],
            folder_resume: Callable[[ModelFile], tuple[str, tuple[str, str]] | None],
            current_source: Callable[[SavedFolderSource, str | None, str], ModelFile | None],
            current_plan: Callable[[FolderQueueAuthority], bool], endpoint: Callable[[], tuple[object, ...]],
    ) -> bool:
        if isinstance(launch, _NativeFolderRetirement):
            file_id = launch.attempt.scope.file_id
            return (not self.refreshing and self.generation == launch.refresh_generation and endpoint() == launch.endpoint
                    and current_attempt(file_id) is launch.attempt
                    and self.persist.folder_resume_intents.get(file_id) == launch.identity)
        if isinstance(launch, StopRestore):
            return launch.is_current(self.pending, self.persist.folder_resume_intents, self.persist.stopped_file_names)
        if isinstance(launch, StopLaunch):
            file_id = launch.file.file_id
            return (folder_resume(launch.file) == launch.admission.folder_resume
                    and (file_id in self.persist.stopped_file_names) == launch.admission.marker_before
                    and (launch.route is not StopRoute.DEFERRED_QUEUE or self.intents.get(file_id) is launch.deferred))
        if isinstance(launch, _AcceptedGuardedFolderQueue):
            file = current_source(launch.source, launch.path_pair_id, launch.source_digest)
            return file is not None and file.state != ModelFile.State.DOWNLOADED
        authority = launch.dispatch.folder_queue_authority
        assert authority is not None
        return self.pending.can_reserve(launch.file.file_id, launch.dispatch) and current_plan(authority)


class NativeDirectoryReply(Protocol):
    def __call__(self, deliveries: list[Callable[[], None]], attempt: NativeChildAttempt,
                 reply: CommandReply) -> None: ...


@dataclass(frozen=True)
class FolderCommandWrites:
    writes: FolderWrites[_FolderWriteCommand, Command]
    ingress: Queue[Command]
    retries: QueueRetryScheduler
    pending: QueueDispatchRegistry
    work: PairWork
    logger: Logger
    target: str | None

    def schedule(
            self, launch: _FolderWriteCommand, target: str, edit: FolderIntentWrite, *,
            custody: Callable[[], bool] | None = None, can_publish: Callable[[], bool] | None = None,
    ) -> bool:
        kind = {
            StopLaunch: FolderWriteKind.STOP, StopRestore: FolderWriteKind.RESTORE,
            _NativeFolderRetirement: FolderWriteKind.RETIRE,
        }.get(type(launch), FolderWriteKind.QUEUE)
        if not self.writes.schedule(
                launch, target, edit, kind=kind, command=getattr(launch, "command", None),
                custody=custody, can_publish=can_publish,
        ):
            return False
        self.work.dispatching.add(edit.file_id)
        return True

    def resume(
            self, drain_file_ids: set[str], stopped_queue_ids: set[str], deliveries: list[Callable[[], None]],
            fail: CommandReject, *, current: Callable[[_FolderWriteCommand], bool],
            retire_presentation: Callable[[str], None],
            finish_queue: Callable[[_QueueLaunch, set[str], CommandReject], None],
            finish_stop: Callable[[StopLaunch, set[str], CommandReject], None],
            accepted: Callable[[Command, ModelFile], None], native_failure: NativeDirectoryReply,
    ) -> None:
        waiters = []
        try:
            for completed in self.writes.take_completed(
                    current, retire_presentation,
            ):
                file_id, launch, result = completed.file_id, completed.launch, completed.result
                drain_file_ids.add(file_id)
                waiters.extend(completed.waiters)
                if isinstance(launch, _QueueLaunch):
                    failure = launch.settle_restart_write(self.pending, result, completed.receipt, completed.previous)
                    if failure is None:
                        finish_queue(launch, stopped_queue_ids, fail)
                    else:
                        receipt = completed.receipt
                        if receipt is not None and launch.owns_restart_edit(receipt):
                            self.writes.discard_joined(self.target, receipt, completed.previous)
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
                    accepted(launch.command, launch.file)
        finally:
            if waiters:
                with self.ingress.not_empty:
                    self.ingress.queue.extendleft(reversed(waiters))
                    self.ingress.not_empty.notify_all()

    def start_queue(
            self, launch: _QueueLaunch, joined: JoinedQueueHandoff | None, stopped: set[str], fail: CommandReject,
            *, scanner: ScannerProcess | None, reconciled: Callable[[str | None], bool],
            local_proof: Callable[[ModelFile], bool], missing_token: Callable[..., object],
            save_enabled: bool, selected_source: Callable[[ModelFile], tuple[SystemFile | None, str | None]],
            saved_source: Callable[[ModelFile, SystemFile | None], SavedFolderSource | None],
            saved_intents: dict[str, tuple[str, str]], write_inline: Callable[[FolderIntentWrite], bool],
            observe_wait: Callable[..., None], finish: Callable[[_QueueLaunch, set[str], CommandReject], None],
    ) -> None:
        command, file, dispatch = launch.command, launch.file, launch.dispatch
        intents, pending = self.retries.intents, self.pending
        fence = None
        if joined is not None:
            intent, allow_local_root_proof = joined

            def joined_fence(reserve: Callable[[], bool]) -> bool:
                return intents.claim(intent) and self.retries.scan_handoff(
                    intent, file, allow_recoverable_local_root_proof=allow_local_root_proof,
                    dispatch_reservation=partial(intents.reserve_joined, intent, reserve),
                ) is not None

            fence = joined_fence
        elif file.is_dir and command.origin != "auto_queue" and not reconciled(file.path_pair_id):
            fence = partial(
                reserve_local_queue, scanner, partial(local_proof, file), partial(missing_token, file),
            )
        if not launch.reserve_for_dispatch(
                pending, intents, joined, fence, ingress=self.ingress, wake=self.retries.wake, reject=fail,
                trace_wait=partial(observe_wait, file, "manual", "deferred"),
        ):
            return

        if command.origin == "manual" and file.is_dir and save_enabled:
            # A scanner fence can run between payload preparation and reservation.
            captured = dispatch.final_folder if dispatch.queue_guard is None and fence is None else None
            try:
                source, digest = ((captured.source, captured.fingerprint) if captured is not None
                                  else selected_source(file))
                binding = saved_source(file, source)
            except (OSError, ValueError, TypeError):
                binding = digest = None
            target = self.target

            def write(edit: FolderIntentWrite, current: Callable[[], bool] | None) -> bool:
                if target is None:
                    return write_inline(edit)
                return self.schedule(launch, target, edit, can_publish=current)

            if launch.defer_for_restart(pending, binding, digest, saved_intents.get(file.file_id),
                                        write, durable=target is not None):
                return
        finish(launch, stopped, fail)
