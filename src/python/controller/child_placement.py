"""Pin both parents and bind an offered child to one physical staging file."""

from __future__ import annotations

from contextlib import ExitStack
from dataclasses import dataclass, replace
from functools import partial
import errno
import logging
import os
import stat
import sys
import time
from typing import TYPE_CHECKING, Callable, Optional

from . import retirement_journal
from .child_resume import ChildResume, ChildResumeReceipt
from .command_reply import CommandReply
from .directory_merge import NativeMergePlan, PlannedNativeLeaf
from .move_copy_ownership import MoveCopyOwnership
from .native_child_placement import (
    NativeChildAttempt, NativeChildPlacement, NativeChildRecovery, NativeChildScanFence, NativeChildScope, NativeChildStep,
)
from .placement_boundary import ChildPublicationBoundary, PlacementControls, PlacementFence
from .placement_commands import PlacementCommandScope
from .placement_publication import MergedDirectorySync, NativeChildPublishStep
from .scan import ScannerProcess
from .scan.progressive import _ProgressiveScanAccumulator
from .storage_geometry import retry_root_logical_scopes
from .placement_artifacts import staging_artifacts_present
from .placement_namespace import file_stamp
from .retry_move import MoveFromStagingResult
from .storage_geometry import mkdir_if_missing, placement_path_parts


if TYPE_CHECKING:
    from .controller_persist import ControllerPersist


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

    def still_matches(self, remote: tuple[int, int]) -> bool:
        current = os.lstat(self.paths[2])
        return (file_stamp(current) == file_stamp(self.source_stat) and
                _remote_identity(current) == remote and not staging_artifacts_present(self.paths[2]))


def prepare(
        stack: ExitStack, name: str, resolved: tuple[str, str, str, str],
        expected: ChildPlacementSource | None, may_adopt_final: Callable[[], bool], *,
        create_final_parent: bool = True,
) -> AnchoredChild | MoveFromStagingResult:
    """The caller retains the stack through publication, including any worker handoff."""
    parts = placement_path_parts(name)
    staging, final, source_path, destination_path = resolved
    if parts is None or (source_path, destination_path) != tuple(
            os.path.normpath(os.path.join(root, *parts)) for root in (staging, final)):
        return MoveFromStagingResult.FAILED
    *components, leaf = parts
    src = open_parent(staging, components, False)
    if src is None:
        return MoveFromStagingResult.FAILED
    stack.callback(os.close, src)
    dst = open_parent(final, components, create_final_parent)
    if dst is None:
        return MoveFromStagingResult.FAILED if create_final_parent else MoveFromStagingResult.DEFERRED
    stack.callback(os.close, dst)
    source = f"/proc/self/fd/{src}/{leaf}"
    destination = f"/proc/self/fd/{dst}/{leaf}"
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
    return AnchoredChild((staging, final, source, destination), (src, dst), info)


@dataclass(frozen=True)
class MergeLeafOffer:
    plan: NativeMergePlan
    leaf: PlannedNativeLeaf

    def source(self, current: ChildPlacementSource | None) -> ChildPlacementSource | None:
        _, _, _, size, mtime_ns, _ = self.leaf.leaf.stage_stamp
        stamp = self.leaf.leaf.stage_stamp
        if (current is None or current.remote_identity != (size, mtime_ns // 1_000_000_000)
                or (current.filesystem_identity is not None and current.filesystem_identity != stamp)):
            return None
        return replace(current, filesystem_identity=stamp)

    def is_current(self, stopped: Callable[[str], bool]) -> bool:
        return self.leaf.can_rename() and not self.leaf.scope.leaf_is_stopped(self.leaf.source, stopped)

    def can_publish(
            self, recovery: NativeChildRecovery[ChildPlacementAuthority], pair: str,
            expected: ChildPlacementSource, read_remote: Callable[[], tuple[int, int] | None], stopped: Callable[[str], bool],
            batch_current: Callable[[], bool] | None = None,
    ) -> bool:
        return ((batch_current is None or batch_current()) and
                recovery.owns_merge_plan(pair, self.plan) and self.is_current(stopped)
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


NATIVE_CHILD_UNAVAILABLE = CommandReply("Move retry is temporarily unavailable", 409)
_NATIVE_CHILD_FAILED = CommandReply("Final move failed", 500)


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
    if (step in (NativeChildStep.HANDOFF_UNCONFIRMED, NativeChildStep.HANDOFF_SUPERSEDED)
            and attempt.pending_projection is not None and not attempt.publication_confirmed):
        persist.final_move_succeeded_file_names.discard(file_id)
        if attempt.provisional_child_download:
            persist.downloaded_file_names.discard(file_id)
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
        return attempt.authority.boundary.child_scan_guard()
    return None


@dataclass(frozen=True)
class NativeChildEnvironment:
    scope: NativeChildScope
    config_path: str
    remote_path: str | None
    peer_roots: tuple[str | None, ...]


@dataclass(frozen=True)
class ChildPlacementResult:
    result: MoveFromStagingResult
    handed_off: bool = False


ChildStagePublisher = Callable[[tuple[str, str, str, str], ChildPublicationBoundary], MoveFromStagingResult]


def child_allowed(scope: PlacementCommandScope, stopped: Callable[[str, str | None], bool], resumed: bool) -> bool:
    return (resumed or not stopped(scope.root, scope.pair_id)) and not stopped(scope.child, scope.pair_id)


@dataclass(frozen=True)
class ChildResumeGrant:
    receipt: ChildResumeReceipt
    is_current: Callable[[], bool]

    def allows(self, anchor: AnchoredChild) -> bool:
        try:
            return anchor.still_matches(self.receipt.resume.source_identity) and self.is_current()
        except Exception:
            return False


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
            self, resolved: tuple[str, str, str, str], reservation: object,
            recovery: NativeChildRecovery[ChildPlacementAuthority], copies: MoveCopyOwnership | None,
            scanner: ScannerProcess | None, stopped: Callable[[str, str | None], bool], publish: ChildStagePublisher, *,
            defer_completed_scan: Callable[[], bool] | None = None, batch_current: Callable[[], bool] | None = None,
    ) -> ChildPlacementResult:
        scope = self.fence.scope
        if not self.fence.is_current() or not child_allowed(scope, stopped, self.resume is not None):
            return ChildPlacementResult(MoveFromStagingResult.DEFERRED)
        retirement = None
        try:
            with ExitStack() as parents:
                anchor = prepare(parents, scope.child, resolved, self.source, self.may_adopt_final,
                                 create_final_parent=self.merge is None)
                if isinstance(anchor, MoveFromStagingResult):
                    return ChildPlacementResult(anchor)
                if self.merge is not None and not self.merge.leaf.anchors_are_current(anchor.parents):
                    return ChildPlacementResult(MoveFromStagingResult.DEFERRED)
                if (self.native is not None and sys.platform.startswith("linux")
                        and anchor.source_stat.st_dev == os.fstat(anchor.parents[1]).st_dev):
                    if copies is None or scanner is None:
                        return ChildPlacementResult(MoveFromStagingResult.DEFERRED)
                    retirement = self.native.scope.bind(self.native.config_path, self.native.remote_path, resolved), anchor.source_stat
                if self.merge is not None and retirement is None:
                    return ChildPlacementResult(MoveFromStagingResult.DEFERRED)
                boundary = ChildPublicationBoundary(
                    self.fence,
                    stopped_parent_authorized=partial(self.resume.allows, anchor) if self.resume is not None else None,
                    copy_preparation=copies.child_attempt(scope.pair_id, scope.root, self.fence.child_id) if copies is not None else None,
                    copy_paths=resolved[2:], copy_parents=anchor.parents,
                    defer_completed_scan=defer_completed_scan, batch_authority_current=batch_current,
                    native_retirement=retirement, native_peer_roots=self.native.peer_roots if self.native is not None else None,
                    inline_native_rename=self.merge is not None,
                )
                result = publish(anchor.paths, boundary)
                continuation = boundary.native_continuation
                if continuation is not None and continuation.step is NativeChildPublishStep.PREPARE:
                    assert retirement is not None and self.native is not None and copies is not None
                    binding, expected = retirement
                    child = NativeChildPlacement(binding)
                    lane = copies.child_attempt(scope.pair_id, scope.root, self.fence.child_id, native=True,
                                                retained_preparations=recovery.retained_preparations(self.native.scope.pair_id))
                    if lane is not None and child.prepare(lane, partial(binding.prepare, expected),
                                                          anchored=(anchor.paths, parents)):
                        boundary.native_placement = child
                        recovery.register(NativeChildAttempt(
                            self.native.scope, child, ChildPlacementAuthority(
                                boundary, self.resume.receipt.resume if self.resume is not None else None, self.merge,
                            ), reservation,
                        ))
                        return ChildPlacementResult(result, handed_off=True)
                    return ChildPlacementResult(result)
        except Exception:
            result = MoveFromStagingResult.FAILED
        if result is not MoveFromStagingResult.COMPLETED and retirement is not None and self.native is not None \
                and retirement_journal.path_exists(retirement[0].path):
            recovery.remember(self.native.scope, retirement[0])
        return ChildPlacementResult(result)


def commit_prepared_child(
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
