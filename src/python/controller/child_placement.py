"""Pin both parents and bind an offered child to one physical staging file."""

from __future__ import annotations

from contextlib import ExitStack, contextmanager, suppress
from dataclasses import dataclass, replace
from datetime import datetime
from functools import partial
import errno
import logging
import os
import stat
import sys
import time
from typing import TYPE_CHECKING, Callable, Collection, ContextManager, Iterator, Optional, cast

from model import ModelFile

from . import retirement_journal
from .child_placement_retries import ChildPlacementRetries
from .child_resume import ChildResume, ChildResumeGrant
from .command_reply import CallbackObservation, CommandRecorder, CommandReply
from .directory_merge import NativeMergePlan, PlannedNativeLeaf
from .move_copy_ownership import ChildCopyActivity, MoveCopyAttempt, MoveCopyOwnership
from .native_child_placement import (
    NativeChildAttempt, NativeChildPlacement, NativeChildRecovery, NativeChildRuntime, NativeChildScanFence,
    NativeChildScope, NativeChildStep,
)
from .placement_boundary import ChildPublicationBoundary, PlacementControls, PlacementFence
from .placement_commands import PlacementCommand, PlacementCommandScope
from .placement_publication import MergedDirectorySync, NativeChildPublishStep
from .scan import ScannerProcess
from .scan.progressive import _ProgressiveScanAccumulator
from .storage_geometry import retry_root_logical_scopes
from .placement_artifacts import staging_artifacts_present
from .placement_namespace import file_stamp
from .placement_completion import MoveFromStagingResult, PlacementOutcome
from .storage_geometry import mkdir_if_missing, placement_path_parts


if TYPE_CHECKING:
    from .command import Command
    from .controller_persist import ControllerPersist
    from .model_builder import ModelBuilder
    from .model_updater import ModelUpdater


def _valid_part(name: str) -> bool:
    return name not in ("", ".", "..") and "/" not in name and "\x00" not in name


def open_parent(root: str, components: list[str], create: bool) -> Optional[int]:
    """Hold a no-follow directory descriptor for a contained child parent."""
    if os.name != "posix" or not os.path.isdir("/proc/self/fd"):
        return None
    o_directory = getattr(os, "O_DIRECTORY", None)
    o_no_follow = getattr(os, "O_NOFOLLOW", None)
    if type(o_directory) is not int or type(o_no_follow) is not int or \
            os.open not in os.supports_dir_fd or os.mkdir not in os.supports_dir_fd:
        return None
    flags = os.O_RDONLY | o_directory | o_no_follow
    descriptor: Optional[int] = None
    try:
        descriptor = os.open(root, flags)
        for component in components:
            if not _valid_part(component):
                return None
            try:
                child = os.open(component, flags, dir_fd=descriptor)
            except FileNotFoundError:
                if not create:
                    return None
                mkdir_if_missing(component, dir_fd=descriptor)
                child = os.open(component, flags, dir_fd=descriptor)
            parent_descriptor = descriptor
            descriptor = child
            os.close(parent_descriptor)
        result = descriptor
        descriptor = None
        return result
    except OSError:
        return None
    finally:
        if descriptor is not None:
            try:
                os.close(descriptor)
            except OSError:
                pass


def _remote_identity(info: os.stat_result) -> tuple[int, int]:
    return info.st_size, info.st_mtime_ns // 1_000_000_000


@dataclass
class ChildPlacementSource:
    remote_identity: tuple[int, int]
    lifecycle_epochs: tuple[int, int]
    refresh_generation: int
    filesystem_identity: Optional[tuple[int, ...]] = None

    def bind(self, info: os.stat_result) -> bool:
        """Pin the first matching probe, even if the transfer slot is still busy."""
        stamp = file_stamp(info)
        if self.filesystem_identity is None and stat.S_ISREG(info.st_mode) and _remote_identity(info) == self.remote_identity:
            self.filesystem_identity = stamp
        return self.filesystem_identity == stamp


@dataclass(frozen=True)
class AnchoredChild:
    paths: tuple[str, str, str, str]
    parents: tuple[int, int]
    source_stat: os.stat_result
    final_absent: bool

    def still_matches(self, remote: tuple[int, int]) -> bool:
        current = os.lstat(self.paths[2])
        return (file_stamp(current) == file_stamp(self.source_stat) and
                _remote_identity(current) == remote and not staging_artifacts_present(self.paths[2]))


def _prepare(
        stack: ExitStack, parts: tuple[str, ...], roots: tuple[str, str],
        expected: ChildPlacementSource | None, may_adopt_final: Callable[[], bool], *,
        create_final_parent: bool = True,
) -> AnchoredChild | MoveFromStagingResult:
    """The caller retains the stack through publication, including any worker handoff."""
    staging, final = roots
    unavailable = MoveFromStagingResult.FAILED if create_final_parent else MoveFromStagingResult.DEFERRED
    *components, leaf = parts
    src = open_parent(staging, components, False)
    if src is None:
        return unavailable
    stack.callback(os.close, src)
    source = f"/proc/self/fd/{src}/{leaf}"
    try:
        initial = os.lstat(source)
        if stat.S_ISLNK(initial.st_mode):
            return unavailable
        # Reject a different leaf before creating any destination directories.
        # The second bind below rechecks the same identity after opening Final.
        if expected is not None and not expected.bind(initial):
            return MoveFromStagingResult.DEFERRED
    except FileNotFoundError:
        if expected is not None:
            return MoveFromStagingResult.DEFERRED
    dst = open_parent(final, components, create_final_parent)
    if dst is None:
        return unavailable
    stack.callback(os.close, dst)
    destination = f"/proc/self/fd/{dst}/{leaf}"
    try:
        if stat.S_ISLNK(os.lstat(destination).st_mode):
            return unavailable
        final_absent = False
    except FileNotFoundError:
        final_absent = True
    try:
        info = os.lstat(source)
    except FileNotFoundError:
        if expected is not None or not may_adopt_final() or staging_artifacts_present(source, include_source=True):
            return MoveFromStagingResult.DEFERRED
        return (MoveFromStagingResult.ALREADY_COMPLETED if stat.S_ISREG(os.lstat(destination).st_mode)
                else MoveFromStagingResult.FAILED)
    if expected is not None and not expected.bind(info):
        return MoveFromStagingResult.DEFERRED
    if not stat.S_ISREG(info.st_mode):
        return MoveFromStagingResult.FAILED
    return AnchoredChild((staging, final, source, destination), (src, dst), info, final_absent)


@dataclass(frozen=True)
class MergeLeafOffer:
    plan: NativeMergePlan
    leaf: PlannedNativeLeaf

    def source(self, current: ChildPlacementSource | None) -> ChildPlacementSource | None:
        stamp = self.leaf.leaf.stage_stamp
        if current is None or current.remote_identity != (stamp[3], stamp[4] // 1_000_000_000):
            return None
        if current.filesystem_identity is None:
            return replace(current, filesystem_identity=stamp)
        return current if current.filesystem_identity == stamp else None

    def is_current(self, stopped: Callable[[str], bool]) -> bool:
        return self.leaf.can_rename() and not self.leaf.scope.leaf_is_stopped(self.leaf.source, stopped)

    def bind_source(
            self, recovery: NativeChildRecovery[ChildPlacementAuthority], pair: str,
            current: ChildPlacementSource | None, stopped: Callable[[str], bool],
    ) -> ChildPlacementSource | None:
        source = self.source(current)
        if source is not None and self.is_current(stopped):
            return source
        recovery.finish_merge_plan(pair, self.plan)
        return None

    def can_publish(
            self, recovery: NativeChildRecovery[ChildPlacementAuthority], pair: str,
            expected: ChildPlacementSource, read_remote: Callable[[], tuple[int, int] | None], stopped: Callable[[str], bool],
    ) -> bool:
        return (recovery.owns_merge_plan(pair, self.plan) and self.is_current(stopped)
                and read_remote() == expected.remote_identity)

    def settled_cleanup(
            self, recovery: NativeChildRecovery[ChildPlacementAuthority], attempt: NativeChildAttempt[ChildPlacementAuthority],
            controls: PlacementControls, wake: Callable[[], None],
    ) -> Callable[[], None]:
        scope, authority = attempt.scope, attempt.authority
        assert authority is not None
        stage, final = self.plan.scope.staging_root, self.plan.scope.final_root
        root_controls = PlacementCommandScope.retry(scope.root, scope.pair_id, retry_root_logical_scopes(scope.root, stage, final))
        if (not recovery.owns_merge_plan(scope.pair_id, self.plan) or controls.overlaps(root_controls)
                or not authority.boundary.native_completion_is_current(controls)):
            return wake
        sync = self.leaf.remove_empty_stage_parents(partial(recovery.overlaps_bound_paths, ignore=attempt.placement))
        return wake if sync is None else partial(_sync_stage_after_settlement, sync, wake)


def _sync_stage_after_settlement(sync: MergedDirectorySync, wake: Callable[[], None]) -> None:
    try:
        sync.sync_stage_parent()
    except OSError as error:
        # The leaf was already durable before cleanup. An obsolete directory cannot be synced.
        if error.errno not in (errno.ENOENT, errno.ESTALE, errno.ELOOP, errno.ENOTDIR):
            raise
    wake()


@dataclass(frozen=True)
class ChildPlacementAuthority:
    boundary: ChildPublicationBoundary
    child_resume: ChildResume | None = None
    merge: MergeLeafOffer | None = None
    handoff_current: Callable[[], bool] | None = None

    @property
    def scan_guard(self) -> Callable[[], bool]:
        return self.handoff_current or self.boundary.child_scan_guard()


@dataclass(frozen=True, slots=True)
class ChildPlacementOffer:
    scope: PlacementCommandScope
    file_id: str
    relative_path: str
    merge: MergeLeafOffer | None
    source: ChildPlacementSource | None

    @classmethod
    def select(
            cls, recovery: NativeChildRecovery[ChildPlacementAuthority], root: str, relative_path: str,
            pair: str | None, *, scan_batch: bool, source: ChildPlacementSource | None = None,
    ) -> ChildPlacementOffer | None:
        child = root.rstrip("/\\") + "/" + relative_path
        if recovery.unresolved_root(pair, child):
            return None
        plan = recovery.merge_plan(pair, root) if pair is not None else None
        # A native merge plan holds its leaves across scan generations.
        if plan is not None and scan_batch:
            return None
        leaf = plan.remaining.get(relative_path) if plan is not None else None
        merge = MergeLeafOffer(plan, leaf) if plan is not None and leaf is not None else None
        return cls(PlacementCommandScope(root, child, pair), ModelFile.build_file_id(child, pair), relative_path, merge, source)

    @classmethod
    def from_merge(
            cls, pair: str, merge: MergeLeafOffer, source: ChildPlacementSource | None = None,
    ) -> ChildPlacementOffer:
        root, relative = merge.plan.root, merge.leaf.relative
        child = root + "/" + relative
        return cls(PlacementCommandScope(root, child, pair), ModelFile.build_file_id(child, pair), relative, merge, source)

    def submit_merge(
            self, recovery: NativeChildRecovery[ChildPlacementAuthority], retries: ChildPlacementRetries,
            stopped: Callable[[str], bool], publish: Callable[[ChildPlacementOffer], MoveFromStagingResult],
    ) -> MoveFromStagingResult:
        merge, pair = self.merge, self.scope.pair_id
        assert merge is not None and pair is not None
        plan = merge.plan
        if not recovery.owns_merge_plan(pair, plan) or plan.remaining.get(self.relative_path) is not merge.leaf:
            return MoveFromStagingResult.DEFERRED
        if plan.scope.leaf_is_stopped(merge.leaf.source, stopped):
            recovery.finish_merge_plan(pair, plan)
            return MoveFromStagingResult.DEFERRED
        if retries.terminal(self.file_id):
            recovery.finish_merge_plan(pair, plan)
            return MoveFromStagingResult.FAILED
        if recovery.unresolved_root(pair, self.scope.child):
            return MoveFromStagingResult.DEFERRED
        result = publish(self)
        if PlacementOutcome.resolve(result) is PlacementOutcome.RETRY:
            recovery.finish_merge_plan(pair, plan)
            return result
        return MoveFromStagingResult.DEFERRED

    def authorize(
            self, recovery: NativeChildRecovery[ChildPlacementAuthority], retries: ChildPlacementRetries,
            copies: MoveCopyOwnership | None, model: ModelBuilder, stopped: Callable[[str, str | None], bool],
            read_source: Callable[[], ChildPlacementSource | None], authorize_resume: Callable[[], ChildResumeGrant | None],
            *, batch_current: Callable[[], bool] | None,
    ) -> ChildPlacementProof | None:
        scope, merge, source = self.scope, self.merge, self.source
        if merge is not None:
            pair = scope.pair_id
            assert pair is not None
            def stopped_in_pair(name: str) -> bool:
                return stopped(name, pair)

            source = merge.bind_source(recovery, pair, source or read_source(), stopped_in_pair)
            if source is None:
                return None
            read_remote = partial(model.get_remote_resume_source_identity, scope.child, pair)
            batch_current = partial(merge.can_publish, recovery, pair, source, read_remote, stopped_in_pair)
        root_stopped = stopped(scope.root, scope.pair_id)
        resume = authorize_resume() if root_stopped else None
        if (root_stopped and resume is None) or stopped(scope.child, scope.pair_id):
            if copies is not None:
                copies.discard(self.file_id)
            return None
        if retries.blocked(self.file_id):
            return None
        return ChildPlacementProof(source, resume, batch_current)

    @contextmanager
    def reserve(
            self, recovery: NativeChildRecovery[ChildPlacementAuthority], reserve: Callable[[str], object | None],
            release: Callable[[str, object], None],
    ) -> Iterator[object | None]:
        token = reserve(self.file_id)
        try:
            yield token
        finally:
            if token is not None and not recovery.owns_reservation(self.file_id, token):
                release(self.file_id, token)


@dataclass(frozen=True, slots=True)
class ChildPlacementProof:
    source: ChildPlacementSource | None
    resume: ChildResumeGrant | None
    batch_current: Callable[[], bool] | None


NATIVE_CHILD_UNAVAILABLE = CommandReply("Move retry is temporarily unavailable", 409)
_NATIVE_CHILD_FAILED = CommandReply("Final move failed", 500)


def native_directory_reply(
        attempt: NativeChildAttempt[ChildPlacementAuthority], reply: CommandReply,
        read_file: Callable[[str], ModelFile | None], record: CommandRecorder,
        trace: Callable[[CallbackObservation], None], logger: logging.Logger,
) -> Callable[[], None] | None:
    command = attempt.take_directory_command()
    if command is None:
        return None
    file = None
    with suppress(Exception):
        file = read_file(attempt.scope.file_id)
    return partial(reply.publish_dispatch, command, file, record, trace,
                   callback_failed=lambda: logger.warning("Native directory move callback failed", exc_info=True))


@dataclass(frozen=True)
class NativeChildScanPublication:
    scanner: ScannerProcess
    session: str
    updater: ModelUpdater

    def release(self, scope: NativeChildScope, fence: NativeChildScanFence) -> None:
        if fence.token is not None:
            self.updater.finish_final_move_local_root_invalidation(scope.root, scope.pair_id, fence.token, False)

    def cancel(self, attempt: NativeChildAttempt[ChildPlacementAuthority]) -> None:
        if attempt.fence is not None:
            self.release(attempt.scope, attempt.fence)
        attempt.fence = None

    def ready(self, attempt: NativeChildAttempt[ChildPlacementAuthority]) -> bool:
        if attempt.needs_fence(self.scanner, self.session):
            self.cancel(attempt)
            token = self.updater.begin_final_move_local_root_invalidation(
                attempt.scope.root, attempt.scope.pair_id, self.scanner.generation,
            )
            attempt.fence = NativeChildScanFence(self.scanner, self.session, token)
            attempt.retry_at = 0.0
        return time.monotonic() >= attempt.retry_at

    def completed(self, attempt: NativeChildAttempt[ChildPlacementAuthority], moved: bool, persisted_final: set[str]) -> None:
        if (fence := attempt.fence) is not None and fence.token is not None:
            scope = attempt.scope
            self.updater.finish_final_move_local_root_invalidation(scope.root, scope.pair_id, fence.token, moved, datetime.now())
            guard = confirmed_child_scan_guard(attempt, self.scanner, self.session, moved, persisted_final)
            if guard is not None:
                self.updater.await_native_child_scan(scope.pair_id, scope.root, scope.child, self.session, fence.token, guard)


@dataclass(frozen=True, slots=True)
class NativePublicationState:
    runtime: NativeChildRuntime
    scanner: ScannerProcess
    reservation: object | None
    enabled: bool
    folder_write_pending: bool


@dataclass(frozen=True, slots=True)
class NativePlacementPublication:
    """Bind one verified receipt to the exact authority required at publication."""

    runtime: NativeChildRuntime
    fence: PlacementFence
    command_scope: PlacementCommandScope
    reservation: object
    command: Command | None
    local_scan: NativeChildScanFence | None
    resume_intent: tuple[str, str] | None
    child_boundary: ChildPublicationBoundary | None

    @classmethod
    def capture(
            cls, attempt: NativeChildAttempt[ChildPlacementAuthority], runtime: NativeChildRuntime, fence: PlacementFence,
            resume_intent: tuple[str, str] | None, *, refreshing: bool, folder_write_pending: bool,
    ) -> NativePlacementPublication | NativeChildStep:
        scope = attempt.scope
        command, boundary = None, None
        if scope.directory:
            command = attempt.directory_command
            current = attempt.directory_admission_current
            if command is not None and current is not None and not current():
                return NativeChildStep.SUPERSEDED
            if refreshing or folder_write_pending:
                return NativeChildStep.WAITING
        else:
            boundary = attempt.authority.boundary if attempt.authority is not None else ChildPublicationBoundary(fence)
        assert attempt.reservation is not None
        return cls(
            runtime, fence,
            PlacementCommandScope.retry(scope.child, scope.pair_id,
                                        retry_root_logical_scopes(scope.child, *attempt.placement.binding.roots)),
            attempt.reservation, command, attempt.fence, resume_intent, boundary,
        )

    def saved_intent_to_retire(self, attempt: NativeChildAttempt[ChildPlacementAuthority]) -> tuple[str, str] | None:
        return self.resume_intent if self.command is not None and not attempt.resume_retirement_handled else None

    def submit(
            self, attempt: NativeChildAttempt[ChildPlacementAuthority], lane: MoveCopyAttempt,
            commit: Callable[[NativeChildAttempt[ChildPlacementAuthority], NativePlacementPublication], NativeChildStep],
            publications: list[Callable[[], None]] | None,
    ) -> NativeChildStep:
        if self.command is not None and attempt.directory_admission_current is None:
            attempt.directory_admission_current = self.fence.is_current
        submit = partial(attempt.placement.publish_verified, lane, partial(commit, attempt, self))
        if publications is None:
            submit()
        else:
            # The proof must not race the transaction that requested it.
            publications.append(submit)
        return NativeChildStep.WAITING

    def commit(
            self, attempt: NativeChildAttempt[ChildPlacementAuthority], recovery: NativeChildRecovery[ChildPlacementAuthority],
            persist: ControllerPersist, current: NativePublicationState, controls: PlacementControls,
            backfill_recency: Callable[[str], None],
    ) -> NativeChildStep:
        scope, scan = attempt.scope, self.local_scan
        file_id = scope.file_id
        if (not recovery.is_current(attempt) or not self.fence.is_current() or scan is None
                or attempt.fence is not scan or not scan.matches(current.scanner, current.scanner.session_token)
                or not current.enabled or current.runtime != self.runtime or attempt.directory_command is not self.command
                or persist.folder_resume_intents.get(file_id) != self.resume_intent or current.reservation is not self.reservation):
            # A child still owns physical recovery. After a Stop or refresh,
            # one fresh proof may settle without publishing.
            return NativeChildStep.SUPERSEDED if scope.directory else NativeChildStep.WAITING
        # Controller lends the held command deque for the duration of this commit.
        queued = cast(Collection[object], controls.queued)
        if (current.folder_write_pending or len(queued) > 64
                or any(self.command_scope.overlaps(PlacementCommand.observe(command)) for command in queued)):
            return NativeChildStep.WAITING

        if not scope.directory:
            boundary = self.child_boundary
            assert boundary is not None
            if file_id not in persist.final_move_succeeded_file_names and boundary.native_completion_is_current(controls):
                attempt.offer_projection(persist, self.fence.is_current)
        else:
            live_retry = self.command is not None
            record_markers = live_retry or file_id not in persist.final_move_succeeded_file_names
            if live_retry:
                persist.display_progress_floors.pop(file_id, None)
                backfill_recency(file_id)
                persist.extracted_file_names.discard(file_id)
            attempt.offer_projection(persist, self.fence.is_current, record_markers=record_markers)
        return NativeChildStep.PUBLISHED


def settle_native_child(
        recovery: NativeChildRecovery[ChildPlacementAuthority], attempt: NativeChildAttempt[ChildPlacementAuthority],
        step: NativeChildStep, persist: ControllerPersist, logger: logging.Logger,
        reply: Callable[[NativeChildAttempt[ChildPlacementAuthority], CommandReply], None],
        release_reservation: Callable[[str, object], None],
) -> bool | None:
    """Settle a recovered or live receipt; return its move outcome when retired."""
    scope = attempt.scope
    file_id = scope.file_id
    if step is NativeChildStep.WAITING or not recovery.is_current(attempt):
        return None
    completed = step is NativeChildStep.COMPLETED
    refusal = (NATIVE_CHILD_UNAVAILABLE
               if step in (NativeChildStep.SUPERSEDED, NativeChildStep.HANDOFF_SUPERSEDED)
               else _NATIVE_CHILD_FAILED)
    if step in (NativeChildStep.SUPERSEDED, NativeChildStep.RETRY):
        reply(attempt, refusal)
        if attempt.retry(time.monotonic()) and step is NativeChildStep.RETRY:
            logger.warning("Automatic child retirement awaits verified custody")
        return None
    if step in (NativeChildStep.HANDOFF_UNCONFIRMED, NativeChildStep.HANDOFF_SUPERSEDED):
        attempt.revoke_unconfirmed_projection(persist)
    if attempt.authority is not None and (merge := attempt.authority.merge) is not None:
        recovery.finish_merge_plan(scope.pair_id, merge.plan, durable_leaf=merge.leaf.relative if completed else None)
    recovery.release(file_id)
    if attempt.reservation is not None:
        release_reservation(file_id, attempt.reservation)
    if not completed:
        reply(attempt, refusal)
    return completed


def confirmed_child_scan_guard(
        attempt: NativeChildAttempt[ChildPlacementAuthority], scanner: ScannerProcess, session: str,
        completed: bool, persisted_final: set[str],
) -> Callable[[], bool] | None:
    if (completed and not attempt.scope.directory and attempt.publication_confirmed and attempt.authority is not None
            and (fence := attempt.fence) is not None and fence.token is not None and fence.matches(scanner, session)
            and attempt.scope.file_id in persisted_final):
        return attempt.authority.scan_guard
    return None


@dataclass(frozen=True)
class NativeChildEnvironment:
    config_path: str
    remote_path: str | None
    read_peer_roots: Callable[[], tuple[str | None, ...]]
    handoff_current: Callable[[], bool]


ChildStagePublisher = Callable[[tuple[str, str, str, str], ChildPublicationBoundary], MoveFromStagingResult]


def child_allowed(scope: PlacementCommandScope, stopped: Callable[[str, str | None], bool], resumed: bool) -> bool:
    return (resumed or not stopped(scope.root, scope.pair_id)) and not stopped(scope.child, scope.pair_id)


@dataclass(frozen=True)
class ChildPlacement:
    """Own the anchored leaf and transfer its descriptors only to a registered v4 attempt."""

    fence: PlacementFence
    source: ChildPlacementSource | None
    native: NativeChildEnvironment | None
    merge: MergeLeafOffer | None
    local_scans: _ProgressiveScanAccumulator | None
    resume: ChildResumeGrant | None = None

    def may_adopt_final(self) -> bool:
        scope = self.fence.scope
        return self.resume is None and (self.local_scans is None or not self.local_scans.has_root_move_invalidation(
            scope.pair_id, scope.root,
        ))

    def publish(
            self, roots: tuple[str, str] | None, reservation: object,
            recovery: NativeChildRecovery[ChildPlacementAuthority], copies: MoveCopyOwnership | None,
            scanner: ScannerProcess | None, stopped: Callable[[str, str | None], bool], publish: ChildStagePublisher, *,
            defer_completed_scan: Callable[[], bool] | None = None, batch_current: Callable[[], bool] | None = None,
    ) -> MoveFromStagingResult:
        if roots is None:
            return MoveFromStagingResult.FAILED if self.merge is None else MoveFromStagingResult.DEFERRED
        scope = self.fence.scope
        if not self.fence.is_current() or not child_allowed(scope, stopped, self.resume is not None):
            return MoveFromStagingResult.DEFERRED
        parts = placement_path_parts(scope.child)
        if parts is None:
            return MoveFromStagingResult.FAILED
        retirement = None
        native_scope = None
        try:
            source, final = (os.path.normpath(os.path.join(root, *parts)) for root in roots)
            copy = copies.child_attempt(scope.pair_id, scope.root, self.fence.child_id) if copies is not None else None
            if copy is not None and copy.owns(self.fence.child_copy_key((source, final)), preparing=True):
                # The worker holds its original anchors. Once it finishes, open
                # fresh parents and revalidate custody before using any receipt.
                return MoveFromStagingResult.DEFERRED
            with ExitStack() as parents:
                anchor = _prepare(parents, parts, roots, self.source, self.may_adopt_final,
                                  create_final_parent=self.merge is None)
                if isinstance(anchor, MoveFromStagingResult):
                    return anchor
                if self.merge is not None and not self.merge.leaf.anchors_are_current(anchor.parents):
                    return MoveFromStagingResult.DEFERRED
                if (self.native is not None and scope.pair_id is not None and sys.platform.startswith("linux")
                        and anchor.source_stat.st_dev == os.fstat(anchor.parents[1]).st_dev):
                    if copies is None or scanner is None:
                        return MoveFromStagingResult.DEFERRED
                    native_scope = NativeChildScope(scope.pair_id, scope.child)
                    binding = native_scope.bind(self.native.config_path, self.native.remote_path, (*roots, source, final))
                    retirement = binding, anchor.source_stat
                if self.merge is not None and retirement is None:
                    return MoveFromStagingResult.DEFERRED
                # Both fresh native intents and private copies need this folder's
                # lane. Keep the first source bind and existing Final checks above.
                # A wake after preparation retries with fresh anchors and controls.
                if (self.native is not None and sys.platform.startswith("linux") and scope.pair_id is not None
                        and self.merge is None and self.resume is None and anchor.final_absent and copy is not None):
                    # Uncertain ownership or journal state needs normal admission.
                    with suppress(Exception):
                        if (copy.preparing_sibling(scope.pair_id, scope.root)
                                and (retirement is None or not retirement_journal.path_exists(retirement[0].path))):
                            return MoveFromStagingResult.DEFERRED
                activity = None
                # A native rename can still fall back to a private copy.
                # Only a submitted copy consumes this presentation identity.
                if self.native is not None and scope.pair_id is not None:
                    activity = ChildCopyActivity(scope.pair_id, scope.root, scope.child, self.native.handoff_current)
                boundary = ChildPublicationBoundary(
                    self.fence,
                    stopped_parent_authorized=partial(self.resume.allows, anchor.still_matches) if self.resume is not None else None,
                    copy_preparation=copy, copy_activity=activity,
                    copy_paths=(source, final), copy_parents=anchor.parents,
                    defer_completed_scan=defer_completed_scan, batch_authority_current=batch_current,
                    native_retirement=retirement,
                    native_peer_roots=self.native.read_peer_roots() if retirement is not None and self.native is not None else None,
                    inline_native_rename=self.merge is not None,
                )
                result = publish(anchor.paths, boundary)
                continuation = boundary.native_continuation
                if continuation is not None and continuation.step is NativeChildPublishStep.PREPARE:
                    assert retirement is not None and native_scope is not None and copies is not None and self.native is not None
                    # Only a new rename consumes a partial scan's one native
                    # reservation per root. A verified private copy may already
                    # own the worker slot that a sibling's rename needs.
                    if (self.merge is None and isinstance(self.local_scans, _ProgressiveScanAccumulator)
                            and recovery.has_reserved_child(native_scope.pair_id, scope.root)
                            and self.local_scans.completed_pair_token(native_scope.pair_id) is None):
                        return result
                    binding, expected = retirement
                    child = NativeChildPlacement(binding, expected)
                    lane = copies.child_attempt(scope.pair_id, scope.root, self.fence.child_id, native=True,
                                                retained_preparations=recovery.retained_preparations(native_scope.pair_id))
                    if lane is not None and child.prepare(lane, partial(binding.prepare, expected),
                                                          anchored=(anchor.paths, parents)):
                        boundary.native_placement = child
                        recovery.register(NativeChildAttempt(
                            native_scope, child, ChildPlacementAuthority(
                                boundary, self.resume.receipt.resume if self.resume is not None else None, self.merge,
                                self.native.handoff_current,
                            ), reservation,
                        ))
                    return result
        except Exception:
            result = MoveFromStagingResult.FAILED
        if result is not MoveFromStagingResult.COMPLETED and retirement is not None and native_scope is not None \
                and retirement_journal.path_exists(retirement[0].path):
            recovery.remember(native_scope, retirement[0])
        return result


@dataclass(frozen=True, slots=True)
class ChildRenameProgress:
    step: NativeChildStep
    result: MoveFromStagingResult | None = None
    released_fence: NativeChildScanFence | None = None
    error: Exception | None = None


def advance_prepared_child(
        attempt: NativeChildAttempt[ChildPlacementAuthority], step: NativeChildStep, scanner: ScannerProcess,
        refresh_lock: ContextManager[object], publish: ChildStagePublisher,
) -> ChildRenameProgress:
    move = attempt.placement
    if step is NativeChildStep.RENAME_READY:
        retains_intent, error = move.harvest_rename(refresh_lock)
        if retains_intent:
            move.finish_rename()
            return ChildRenameProgress(NativeChildStep.WAITING,
                MoveFromStagingResult.FAILED if error is not None else None, error=error)
        fence, attempt.fence = attempt.fence, None
        return ChildRenameProgress(NativeChildStep.WAITING, released_fence=fence)
    step, result = _commit_prepared_child(attempt, scanner, publish)
    return ChildRenameProgress(step, result)


def _commit_prepared_child(
        attempt: NativeChildAttempt[ChildPlacementAuthority], scanner: ScannerProcess, publish: ChildStagePublisher,
) -> tuple[NativeChildStep, MoveFromStagingResult | None]:
    move, authority = attempt.placement, attempt.authority
    assert authority is not None and authority.boundary.native_retirement is not None and move.paths is not None
    boundary, paths = authority.boundary, move.paths
    _, _, source, final = paths
    boundary.native_continuation = None
    try:
        if (not boundary._scope_epoch_current() or os.path.realpath(source) != move.binding.source
                or os.path.realpath(final) != move.binding.final or ((move.prepared is None or move.prepared.record is None)
                    and file_stamp(os.lstat(source)) != file_stamp(boundary.native_retirement[1]))):
            return move.discard_uncommitted(), None
        result = publish(paths, boundary)
    except OSError:
        move.reject_rename()
        return NativeChildStep.RETRY, None
    continuation = boundary.native_continuation
    if continuation is not None:
        step = continuation.step
        if step is NativeChildPublishStep.SETTLE:
            move.finish_rename()
        if step in (NativeChildPublishStep.RENAME, NativeChildPublishStep.SETTLE):
            attempt.fence = NativeChildScanFence(scanner, scanner.session_token, boundary.native_sync_invalidation)
        if step is NativeChildPublishStep.REJECTED:
            move.reject_rename(continuation.unavailable, confirmed_destination_conflict=bool(
                authority.merge is not None and continuation.destination_conflict,
            ))
        return NativeChildStep.WAITING, None
    if result is MoveFromStagingResult.DEFERRED:
        return move.discard_uncommitted(), None
    move.finish_rename()
    return (NativeChildStep.COMPLETED if result is MoveFromStagingResult.COMPLETED else NativeChildStep.WAITING), result
