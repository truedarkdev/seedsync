"""Own native child placement attempts and pending journal recovery."""

from __future__ import annotations

from concurrent.futures import Future
from contextlib import ExitStack
from dataclasses import dataclass, field
from enum import Enum, auto
import json
import os
import posixpath
import stat
from threading import Event, Lock, Thread
from typing import TYPE_CHECKING, AbstractSet, Callable, ContextManager, Generic, Iterator, Literal, TypeVar

from model import ModelFile

from . import retirement_journal
from .move_copy_ownership import MoveCopyAttempt, MoveCopyOwnership
from .placement_commands import PlacementCommandScope
from .placement_completion import PlacementOperation, ProvisionalPlacement
from .retirement_journal import (
    NativeMarkerSyncError, NativeRenameBinding, NativeRenameReceipt, PendingNativeMarkerSync, PreparedNativeRename,
)
from .scan.scanner_process import ScannerProcess, ScannerResult, force_scan_with_caller
from .storage_geometry import (
    backing_directory, linux_mountinfo_roots, local_path_pairs_overlap, move_path_parts, retry_root_layout_is_disjoint,
    placement_path_parts, resolve_placement_paths, retry_root_logical_scopes,
)


if TYPE_CHECKING:
    from .command import Command
    from .controller_persist import ControllerPersist
    from .directory_merge import NativeMergePlan


class NativeChildStep(Enum):
    IDLE = auto()
    WAITING = auto()
    PREPARED = auto()
    RENAME_READY = auto()
    FALLBACK = auto()
    RETRY = auto()
    SUPERSEDED = auto()
    UNTOUCHED = auto()
    VERIFIED = auto()
    PUBLISHED = auto()
    HANDED_OFF = auto()
    HANDOFF_SUPERSEDED = auto()
    HANDOFF_UNCONFIRMED = auto()
    COMPLETED = auto()


_PUBLISHED_PHASES = frozenset((NativeChildStep.PUBLISHED, NativeChildStep.HANDED_OFF,
                               NativeChildStep.HANDOFF_UNCONFIRMED, NativeChildStep.COMPLETED))
_ReceiptWorkResult = NativeRenameReceipt | NativeChildStep
_RenameWorkResult = Literal[False] | OSError | None


_MarkerResult = TypeVar("_MarkerResult")


class NativeChildPlacement:
    """Keep one bound filesystem receipt through verification and durable handoff.

    The controller owns lifecycle publication and its scan fence. This owner
    never waits for filesystem I/O on the caller's thread.
    """

    def __init__(self, binding: NativeRenameBinding, source: os.stat_result | None = None) -> None:
        self.binding = binding
        self.linked_identity = ((source.st_dev, source.st_ino)
                                if source is not None and source.st_nlink > 1 else None)
        self._directory_renamed = False
        self._awaiting_verification = False
        self.directory_admitting = False
        self._preparation: Future[PreparedNativeRename] | None = None
        self._preparation_lane: MoveCopyAttempt | None = None
        self._rename: Future[_RenameWorkResult] | None = None
        self._inline_rename = False
        self._clear_rejected: Callable[[], bool] | None = None
        self._fallback_record: retirement_journal.RetirementRecord | None = None
        self.prepared: PreparedNativeRename | None = None
        self.fallback: OSError | None = None
        self._anchors: ExitStack | None = None
        self.paths: tuple[str, str, str, str] | None = None
        self._receipt_work: Future[_ReceiptWorkResult] | None = None
        self._receipt: NativeRenameReceipt | None = None
        self._published_step: NativeChildStep | None = None
        self._marker_sync: PendingNativeMarkerSync | None = None

    @property
    def custody_paths(self) -> tuple[str, str]:
        # Retain the canonical paths at admission, even if a configured root
        # is later redirected. The current binding is checked before work.
        return self.binding.context[2], self.binding.context[3]

    def poll(self) -> NativeChildStep:
        if self._rename is not None:
            return NativeChildStep.RENAME_READY if self._rename.done() else NativeChildStep.WAITING
        if self._preparation is not None:
            if not self._preparation.done():
                return NativeChildStep.WAITING
            finished, self._preparation = self._preparation, None
            try:
                self.prepared = finished.result()
            except BaseException:
                self.close_anchors()
                raise
        if self.prepared is not None:
            return NativeChildStep.PREPARED
        if self._receipt_work is not None:
            if not self._receipt_work.done():
                return NativeChildStep.WAITING
            finished, self._receipt_work = self._receipt_work, None
            self._awaiting_verification = False
            outcome = finished.result()
            if isinstance(outcome, NativeRenameReceipt):
                self.close_anchors()
                self._receipt = outcome
            elif outcome in (NativeChildStep.UNTOUCHED, NativeChildStep.FALLBACK):
                if self._directory_renamed:
                    return NativeChildStep.RETRY
                self._clear_rejected = None
                self._fallback_record = None
                if outcome is NativeChildStep.UNTOUCHED:
                    self.fallback = None
                    self.close_anchors()
                    return NativeChildStep.UNTOUCHED
            else:
                if outcome in _PUBLISHED_PHASES:
                    self._published_step = outcome
                elif outcome is NativeChildStep.RETRY:
                    self._receipt = None
                return outcome
        if self._published_step is not None:
            return self._published_step
        if self._receipt is not None:
            return NativeChildStep.VERIFIED
        if self.settled_fallback is not None:
            return (NativeChildStep.UNTOUCHED if self.binding.directory and not self.directory_admitting
                    else NativeChildStep.FALLBACK)
        return NativeChildStep.WAITING if self.clear_rejection() else NativeChildStep.IDLE

    @property
    def settled_fallback(self) -> OSError | None:
        return self.fallback if self._clear_rejected is None else None

    def prepare(self, lane: MoveCopyAttempt, operation: Callable[[], PreparedNativeRename], *,
                anchored: tuple[tuple[str, str, str, str], ExitStack] | None = None) -> bool:
        if self._preparation_lane is not None:
            return False
        self._preparation = lane.run_native_child(operation)
        if self._preparation is None:
            return False
        self._preparation_lane = lane
        self.directory_admitting = self.binding.directory
        if anchored is not None:
            self.paths, anchors = anchored
            self._anchors = anchors.pop_all()
        return True

    def directory_preparation_ready(self) -> bool:
        if not self.directory_admitting:
            return False
        if self._receipt_work is not None:
            return self._receipt_work.done()
        return (self._clear_rejected is not None or self.fallback is not None or self.prepared is not None or
                self._preparation is not None and self._preparation.done())

    def mark_directory_renamed(self) -> None:
        self._directory_renamed = True
        self.directory_admitting = False
        self.finish_rename()

    def has_rename_to_commit(self) -> bool:
        return self.paths is not None

    def has_rename_permit(self) -> bool:
        return self._rename is not None

    def settling_live_child(self) -> bool:
        """Observe the current child operation without consuming a worker receipt."""
        if (self._clear_rejected is not None or self.fallback is not None or
                self._published_step in (NativeChildStep.HANDOFF_UNCONFIRMED, NativeChildStep.COMPLETED)):
            return False
        rename = self._rename
        work = rename or self._receipt_work
        if work is None:
            return self._awaiting_verification or self._receipt is not None
        if not work.done():
            return True
        if work.cancelled() or work.exception() is not None:
            return False
        result = work.result()
        if rename is not None:
            return result is None
        if result is NativeChildStep.WAITING:
            # A busy nonblocking commit keeps its verified receipt for retry.
            return self._receipt is not None
        return isinstance(result, NativeRenameReceipt) or (
            result in _PUBLISHED_PHASES and result is not NativeChildStep.HANDOFF_UNCONFIRMED
        )

    def publication_commit_harvested(self) -> bool:
        return self._published_step is not None

    def permits_detached_rename(self) -> bool:
        return not self._inline_rename and self.prepared is not None and self.prepared.record is not None

    def submit_rename(self, root: str, peer_roots: tuple[str | None, ...],
                      operation: Callable[[], OSError | None]) -> bool:
        lane = self._preparation_lane
        if lane is None:
            return False

        def publish() -> _RenameWorkResult:
            try:
                # Every pair supplies Stage then Final. An identical Final is
                # already covered by the registered canonical target path.
                # Other views, nested roots and Stage aliases still need proof.
                final = self.binding.roots[1]
                distinct = tuple(path for index, path in enumerate(peer_roots)
                                 if not (index % 2 and path == final))
                proven = retry_root_layout_is_disjoint(root, *self.binding.roots, distinct, linux_mountinfo_roots())
            except (OSError, ValueError):
                proven = False
            return operation() if proven else False

        self._rename = lane.run_native_child(publish)
        return self._rename is not None

    def harvest_rename(self, refresh_lock: ContextManager[object]) -> tuple[bool, Exception | None]:
        """Return whether the detached rename retains its intent and any uncertain error."""
        with refresh_lock:
            finished, self._rename = self._rename, None
            assert finished is not None
            failure = None
            try:
                result = finished.result()
            except Exception as error:
                result, failure = None, error.with_traceback(None)
            else:
                self._inline_rename = result is False
        if isinstance(failure, (FileExistsError, retirement_journal.NativeRenameHasMultipleLinks)):
            self.reject_rename()
            return False, None
        if isinstance(result, OSError):
            self.reject_rename(result)
        # An uncertain syscall leaves the intent responsible for custody.
        return result is None, failure

    def finish_rename(self) -> None:
        # Harvest and verification occur on different controller turns. The
        # exact journal still owns this move while neither future is present.
        self._awaiting_verification = self.prepared is not None and self.prepared.record is not None
        self.prepared = None
        self.fallback = None
        self.close_anchors()

    def reject_rename(self, fallback: OSError | None = None, *, confirmed_destination_conflict: bool = False,
                      confirmed_before_directory_rename: bool = False) -> None:
        prepared = self.prepared
        if prepared is not None and prepared.record is not None:
            if fallback is not None:
                self._fallback_record = prepared.record
            self._clear_rejected = lambda: self.binding.clear_rejected(
                prepared, confirmed_destination_conflict=confirmed_destination_conflict,
                confirmed_before_directory_rename=confirmed_before_directory_rename,
            )
        self.prepared = None
        self.fallback = fallback
        if fallback is None:
            self.close_anchors()

    def discard_uncommitted(self) -> NativeChildStep:
        self.reject_rename()
        return NativeChildStep.WAITING if self.clear_rejection() else NativeChildStep.UNTOUCHED

    def owns_preparation(self) -> bool:
        return (self.has_rename_to_commit() or self._clear_rejected is not None or
                self._preparation is not None or self.prepared is not None)

    def clear_rejection(self) -> bool:
        retire, lane = self._clear_rejected, self._preparation_lane
        if retire is None or lane is None:
            return False

        def clear() -> _ReceiptWorkResult:
            if not self._finish_marker_io(retire, True):
                return NativeChildStep.RETRY
            # A cancelled intent may release the lane, but only the original
            # parent chain can continue through the prepared copy fallback.
            if self._fallback_record is not None and self.binding.copy_fallback_current(self._fallback_record):
                return NativeChildStep.FALLBACK
            return NativeChildStep.UNTOUCHED

        if self._receipt_work is None:
            self._receipt_work = lane.clear_native_child_intent(clear)
        return True

    def close_anchors(self) -> None:
        anchors, self._anchors = self._anchors, None
        self.paths = None
        if anchors is not None:
            anchors.close()

    def close(self) -> None:
        rename = self._rename
        if rename is None or rename.done():
            self.close_anchors()
        else:
            # The lane's bounded shutdown can return while the native syscall
            # still owns the anchored parents.
            rename.add_done_callback(lambda _: self.close_anchors())

    def verify(self, lane: MoveCopyAttempt, scope: NativeChildScope, runtime: NativeChildRuntime) -> None:
        def verify_bound_receipt() -> _ReceiptWorkResult:
            if runtime.binding(scope) != self.binding:
                return NativeChildStep.RETRY
            receipt = self._finish_marker_io(self.binding.settle_pending, None)
            if receipt is None:
                return NativeChildStep.UNTOUCHED
            return NativeChildStep.RETRY if receipt is False else receipt

        self._submit_receipt_work(lane, None, verify_bound_receipt)

    def _finish_marker_io(self, operation: Callable[[], _MarkerResult], after_sync: _MarkerResult) -> _MarkerResult:
        if self._marker_sync is not None:
            self._marker_sync.sync()
            self._marker_sync = None
            return after_sync
        try:
            return operation()
        except NativeMarkerSyncError as error:
            self._marker_sync = error.pending
            raise

    @property
    def verified_receipt(self) -> NativeRenameReceipt:
        assert self._receipt is not None
        return self._receipt

    def _submit_receipt_work(
            self, lane: MoveCopyAttempt, prior: NativeChildStep | None, operation: Callable[[], _ReceiptWorkResult],
    ) -> None:
        # Keep the last accepted phase even if scheduling or work fails.
        if self._receipt_work is None and self._published_step is prior:
            self._receipt_work = lane.run_native_child(operation)

    def publish_verified(self, lane: MoveCopyAttempt, commit: Callable[[], NativeChildStep]) -> None:
        receipt = self._receipt
        if receipt is None:
            return

        def verify_and_commit() -> NativeChildStep:
            return commit() if receipt.is_current() else NativeChildStep.RETRY

        self._submit_receipt_work(lane, None, verify_and_commit)

    def handoff(self, lane: MoveCopyAttempt) -> None:
        receipt = self._receipt
        assert receipt is not None

        def finish_handoff() -> NativeChildStep:
            self._finish_marker_io(
                lambda: self.binding.handoff(receipt, directory_publication_accepted=self.binding.directory), None,
            )
            try:
                if not receipt.final_is_current():
                    return NativeChildStep.HANDOFF_UNCONFIRMED
            except OSError:
                return NativeChildStep.HANDOFF_UNCONFIRMED
            return NativeChildStep.HANDED_OFF

        self._submit_receipt_work(lane, NativeChildStep.PUBLISHED, finish_handoff)

    def complete_handoff(self, lane: MoveCopyAttempt, effects: Callable[[], None]) -> None:
        def finish() -> NativeChildStep:
            effects()
            return NativeChildStep.COMPLETED

        self._submit_receipt_work(lane, NativeChildStep.HANDED_OFF, finish)


@dataclass(frozen=True)
class NativeChildScope:
    pair_id: str
    child: str
    root: str = field(init=False, repr=False)
    file_id: str = field(init=False, repr=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "root", self.child.split("/", 1)[0])
        object.__setattr__(self, "file_id", ModelFile.build_file_id(self.child, self.pair_id))

    @property
    def directory(self) -> bool:
        return self.child == self.root

    @property
    def marker_name(self) -> str:
        return retirement_journal.native_marker_name(ModelFile.build_file_id(self.root, self.pair_id), self.file_id)

    def marker_path(self, config_path: str) -> str:
        return os.path.join(os.path.dirname(os.path.abspath(config_path)), self.marker_name)

    def bind(self, config_path: str, remote: str | None,
             paths: tuple[str, str, str, str]) -> NativeRenameBinding:
        stage, final, source, destination = paths
        roots = os.path.abspath(stage), os.path.abspath(final)
        context = retirement_journal.placement_context(self.file_id, remote, source, destination, roots)
        return NativeRenameBinding(self.marker_path(config_path), context,
                                   source, destination, roots, self.directory)

    @classmethod
    def from_record(
            cls, path: str, record: retirement_journal.RetirementRecord,
    ) -> tuple[NativeChildScope, NativeRenameBinding]:
        if record["version"] not in (4, 5):
            raise ValueError("unexpected pending native record version")
        context = record["context"]
        if not isinstance(context, list) or len(context) != 5:
            raise ValueError("missing native placement context")
        file_id, remote, canonical_source, canonical_final, roots = context
        if not isinstance(roots, list) or len(roots) != 2:
            raise ValueError("invalid native placement roots")
        pair_id, child = json.loads(file_id)
        if (not isinstance(pair_id, str) or not isinstance(child, str)
                or not (remote is None or isinstance(remote, str))):
            raise ValueError("invalid native placement identity")
        scope = cls(pair_id, child)
        parts = placement_path_parts(child)
        directory = record["version"] == 5
        source_kind = stat.S_IFDIR if directory else stat.S_IFREG
        if (parts is None or directory != scope.directory or child != "/".join(parts)
                or stat.S_IFMT(record["source_identity"][2]) != source_kind
                or scope.file_id != file_id or scope.marker_name != os.path.basename(path)):
            raise ValueError("pending native name does not match its scope")
        stage, final = roots
        source, destination = record["source"], record["destination"]
        for side, root, leaf, canonical in (
                ("staging", stage, source, canonical_source), ("final", final, destination, canonical_final),
        ):
            authority = record["root_authority"][side]
            canonical_root = authority["canonical_path"]
            if (not os.path.isabs(root) or not os.path.isabs(canonical_root)
                    or root != authority["configured_path"] or leaf != os.path.join(root, *parts)
                    or canonical != os.path.join(canonical_root, *parts)):
                raise ValueError("pending native paths do not match their scope")
        return scope, NativeRenameBinding(path, context, source, destination, (stage, final), directory)


@dataclass(frozen=True)
class NativeChildRuntime:
    """Configured roots captured on the controller turn for one scoped recovery."""

    config_path: str | None
    remote: str | None
    staging: str | None
    final: str | None

    def binding(self, scope: NativeChildScope) -> NativeRenameBinding | None:
        if not self.config_path or not self.staging or not self.final:
            return None
        paths = resolve_placement_paths(self.staging, self.final, scope.child)
        return scope.bind(self.config_path, self.remote, paths) if paths is not None else None

    def matches_receipt(self, scope: NativeChildScope, binding: NativeRenameBinding) -> bool:
        """Check configuration; the receipt's fresh proof checks the filesystem."""
        parts = placement_path_parts(scope.child)
        if not self.config_path or not self.staging or not self.final or parts is None:
            return False
        roots = self.staging, self.final
        paths = tuple(os.path.normpath(os.path.join(root, *parts)) for root in roots)
        return (binding.directory == scope.directory and binding.context[:2] == [scope.file_id, self.remote]
                and binding.roots == tuple(map(os.path.abspath, roots))
                and (binding.source, binding.final) == paths
                and binding.path == scope.marker_path(self.config_path))


@dataclass(frozen=True)
class NativeChildScanFence:
    scanner: object
    session: str
    token: int | None

    def matches(self, scanner: object, session: str) -> bool:
        return self.scanner is scanner and self.session == session


_Authority = TypeVar("_Authority")


@dataclass(frozen=True)
class VerifiedChildWork:
    lane: MoveCopyAttempt
    handed_off: bool


@dataclass
class NativeChildAttempt(Generic[_Authority]):
    scope: NativeChildScope
    placement: NativeChildPlacement
    authority: _Authority | None = None
    reservation: object | None = None
    fence: NativeChildScanFence | None = None
    retry_at: float = 0.0
    directory_command: Command | None = None
    resume_retirement_handled: bool = False
    publication_effects: Callable[[], None] | None = None
    _projection: ProvisionalPlacement | None = field(default=None, init=False, repr=False)
    _publication_confirmed: bool = field(default=False, init=False, repr=False)
    directory_admission_current: Callable[[], bool] | None = None
    _directory_command_lock: Lock = field(default_factory=Lock, repr=False)

    def offer_projection(
            self, persist: ControllerPersist, is_current: Callable[[], bool], *, record_markers: bool = True,
    ) -> None:
        self._projection = PlacementOperation(persist, self.scope.file_id).offer_publication(
            is_current, directory=self.scope.directory, record=record_markers,
        )

    @property
    def publication_confirmed(self) -> bool:
        return self._publication_confirmed

    def confirm_projection(self) -> bool:
        if not self._publication_confirmed:
            if self._projection is not None and not self._projection.confirm():
                return False
            self._publication_confirmed = True
        return True

    def has_projection(self) -> bool:
        return self._projection is not None

    def take_projection(self) -> bool:
        pending, self._projection = self._projection, None
        return pending is not None

    def revoke_unconfirmed_projection(self, persist: ControllerPersist) -> None:
        if self._projection is None or self._publication_confirmed:
            return
        projection, self._projection = self._projection, None
        projection.revoke(persist)

    def take_directory_command(self) -> Command | None:
        with self._directory_command_lock:
            command, self.directory_command = self.directory_command, None
            self.directory_admission_current = None
            return command

    def preparing(self) -> bool:
        return self.placement.owns_preparation()

    def needs_fence(self, scanner: object, session: str) -> bool:
        return not self.preparing() and (self.fence is None or not self.fence.matches(scanner, session))

    def retry(self, now: float) -> bool:
        first_failure = not self.retry_at
        self.retry_at = now + 1.0
        return first_failure

    def bind_current(self, binding: NativeRenameBinding | None) -> NativeChildStep | None:
        if self.placement.binding == binding:
            return None
        if self.placement.has_rename_to_commit():
            return self.placement.discard_uncommitted()
        return NativeChildStep.RETRY

    def recovery_step(self, runtime: NativeChildRuntime, *, refreshing: bool) -> NativeChildStep:
        move = self.placement
        step = move.poll()
        if step in (NativeChildStep.HANDED_OFF, NativeChildStep.HANDOFF_UNCONFIRMED,
                    NativeChildStep.COMPLETED):
            if refreshing or not runtime.matches_receipt(self.scope, move.binding):
                return (NativeChildStep.UNTOUCHED if step is NativeChildStep.COMPLETED
                        else NativeChildStep.HANDOFF_SUPERSEDED)
        elif step is NativeChildStep.VERIFIED:
            if not runtime.matches_receipt(self.scope, move.binding):
                return NativeChildStep.RETRY
        elif step is NativeChildStep.PREPARED and self.scope.directory:
            return move.discard_uncommitted()
        elif step in (NativeChildStep.PREPARED, NativeChildStep.FALLBACK):
            rejected = self.bind_current(runtime.binding(self.scope))
            if rejected is not None:
                return rejected
        return step

    def route_recovery(
            self, runtime: NativeChildRuntime, copies: MoveCopyOwnership | None,
            reserve: Callable[[str], object | None], *, refreshing: bool,
    ) -> NativeChildStep | VerifiedChildWork:
        step = self.recovery_step(runtime, refreshing=refreshing)
        if step not in (NativeChildStep.IDLE, NativeChildStep.VERIFIED, NativeChildStep.PUBLISHED, NativeChildStep.HANDED_OFF):
            return step
        file_id = self.scope.file_id
        if self.reservation is None:
            self.reservation = reserve(file_id)
        lane = (copies.child_attempt(self.scope.pair_id, self.scope.root, file_id, native=True)
                if self.reservation is not None and copies is not None else None)
        if lane is None:
            return NativeChildStep.WAITING if self.directory_command is not None else NativeChildStep.RETRY
        if step is NativeChildStep.IDLE:
            self.placement.verify(lane, self.scope, runtime)
        elif step is NativeChildStep.PUBLISHED:
            self.placement.handoff(lane)
        else:
            return VerifiedChildWork(lane, step is NativeChildStep.HANDED_OFF)
        return NativeChildStep.WAITING


class NativeChildInventoryChange(Enum):
    NONE = auto()
    UNAVAILABLE = auto()
    DAMAGED = auto()


@dataclass(frozen=True)
class _InventoryResult:
    owners: tuple[tuple[NativeChildScope, NativeRenameBinding], ...]
    damaged_paths: frozenset[str]


_ConfiguredRoots = tuple[tuple[str, str | None, str], ...]
_BackingRoots = tuple[tuple[str, str, str], ...]


def _inventory_backing_roots(configured: _ConfiguredRoots) -> _BackingRoots | None:
    """Use a common mount coordinate before treating unknown receipts as disjoint."""
    try:
        mounts = linux_mountinfo_roots()
        devices, roots = set(), []
        for pair_id, staging, final in configured:
            if staging is None:
                return None
            _, stage_device, stage_root = backing_directory(staging, mounts)
            _, final_device, final_root = backing_directory(final, mounts)
            devices.update((stage_device, final_device))
            roots.append((pair_id, stage_root, final_root))
    except (OSError, ValueError, TypeError):
        return None
    return tuple(roots) if len(devices) == 1 else None


@dataclass
class _InventoryRead:
    config_path: str
    names: dict[str, str]
    unbound_roots: frozenset[str]
    configured_roots: _ConfiguredRoots
    backing_roots: Future[_BackingRoots | None] = field(default_factory=Future)
    result: Future[_InventoryResult | None] = field(default_factory=Future)
    cancelled: Event = field(default_factory=Event)
    retired: set[str] = field(default_factory=set)

    def run(self, wake: Callable[[], None]) -> None:
        try:
            self.backing_roots.set_result(_inventory_backing_roots(self.configured_roots))
            if not self.cancelled.is_set():
                wake()
            directory = os.path.dirname(self.config_path)
            owners, damaged = [], set()
            for name in self.names:
                if self.cancelled.is_set():
                    self.result.set_result(None)
                    return
                path = os.path.join(directory, name)
                try:
                    record = retirement_journal.read(path)
                    if record is not None:
                        owners.append(NativeChildScope.from_record(path, record))
                except (OSError, ValueError, TypeError, KeyError, IndexError):
                    damaged.add(path)
            self.result.set_result(_InventoryResult(tuple(owners), frozenset(damaged)))
        except BaseException:
            self.result.set_result(None)
        finally:
            if not self.cancelled.is_set():
                wake()


@dataclass(frozen=True)
class DamagedNativeRoot:
    pair_id: str | None
    name: str

    @property
    def key(self) -> str:
        return retirement_journal.native_root_key(ModelFile.build_file_id(self.name, self.pair_id))


class NativeChildRecovery(Generic[_Authority]):
    """Keep the pending journal inventory and exact recovery ownership.

    Scanner, permit and lifecycle effects belong to the caller. A live
    authority is carried with its attempt and is opaque to this owner.
    """

    def __init__(self, wake: Callable[[], None] = lambda: None) -> None:
        self._wake = wake
        self._attempts: dict[str, NativeChildAttempt[_Authority]] = {}
        self._merge_plans: dict[tuple[str, str], NativeMergePlan] = {}
        self._inventory: _InventoryRead | None = None
        self._config_path: str | None = None
        self._configured_roots: _ConfiguredRoots = ()
        self._inventory_due = 0.0
        self.inventory_unavailable = False
        self._withheld_local = False
        self._damaged: frozenset[str] = frozenset()
        self._damaged_backing: _BackingRoots | None = None
        self._damage_fences: dict[DamagedNativeRoot, NativeChildScanFence] = {}
        self._rescan_at: float | None = None
        self._rescan_pair: str | None = None
        self._rescan: tuple[ScannerProcess, str, Future[None]] | None = None
        self._closed = False

    def is_current(self, attempt: NativeChildAttempt[_Authority]) -> bool:
        return not self._closed and self.find(attempt.scope.file_id) is attempt

    def stop_admitting(self) -> None:
        self._closed = True

    def snapshot(self) -> tuple[NativeChildAttempt[_Authority], ...]:
        return tuple(self._attempts.values())

    def take_directory_commands(self) -> Iterator[Command]:
        for attempt in self.snapshot():
            if (command := attempt.take_directory_command()) is not None:
                yield command

    def recoverable_attempts(self) -> Iterator[NativeChildAttempt[_Authority]]:
        for attempt in self.snapshot():
            if self.is_current(attempt) and not attempt.placement.directory_admitting:
                yield attempt

    def find(self, file_id: str) -> NativeChildAttempt[_Authority] | None:
        return self._attempts.get(file_id)

    def owns_reservation(self, file_id: str, token: object) -> bool:
        attempt = self.find(file_id)
        return attempt is not None and attempt.reservation is token

    def has_reserved_child(self, pair: str, root: str) -> bool:
        return any(attempt.reservation is not None and not attempt.scope.directory
                   and attempt.scope.pair_id == pair and attempt.scope.root == root
                   for attempt in self._attempts.values())

    def merge_plan(self, pair: str, root: str) -> NativeMergePlan | None:
        plan = self._merge_plans.get((pair, root))
        if plan is not None and not plan.is_current():
            self.finish_merge_plan(pair, plan)
            return None
        return plan

    def admit_merge_plan(self, pair: str, plan: NativeMergePlan) -> bool:
        if self._closed or self.merge_plan(pair, plan.root) is not None:
            return False
        self._merge_plans[pair, plan.root] = plan
        return True

    def finish_merge_plan(self, pair: str, plan: NativeMergePlan, *, durable_leaf: str | None = None) -> None:
        if self._merge_plans.get((pair, plan.root)) is not plan:
            return
        if durable_leaf is not None:
            plan.remaining.pop(durable_leaf, None)
            if plan.remaining:
                return
        del self._merge_plans[pair, plan.root]

    def owns_merge_plan(self, pair: str, plan: NativeMergePlan) -> bool:
        return self._merge_plans.get((pair, plan.root)) is plan and plan.is_current()

    def revoke_merge_plans(self, file_id: str) -> None:
        for (pair, _), plan in tuple(self._merge_plans.items()):
            paths = retry_root_logical_scopes(plan.root, plan.scope.staging_root, plan.scope.final_root)
            if PlacementCommandScope.retry(plan.root, pair, paths).overlaps_path(file_id):
                self.finish_merge_plan(pair, plan)

    def retain_merge_plans(self, pending: AbstractSet[str]) -> None:
        if not self._merge_plans:
            return
        busy = {(attempt.scope.pair_id, attempt.scope.root) for attempt in self._attempts.values()}
        for (pair, root), plan in tuple(self._merge_plans.items()):
            if not plan.is_current() or ((pair, root) not in busy and ModelFile.build_file_id(root, pair) not in pending):
                self.finish_merge_plan(pair, plan)

    def _owned_children(self, pair_id: str, root_name: str) -> Iterator[NativeChildAttempt[_Authority]]:
        if not self._closed:
            for attempt in self._attempts.values():
                scope = attempt.scope
                if (scope.pair_id == pair_id and scope.root == root_name and not scope.directory
                        and attempt.authority is not None):
                    yield attempt

    def anchored_children(self, pair_id: str, root_name: str) -> Iterator[NativeChildAttempt[_Authority]]:
        """An anchored child can switch from rename to copy before another scan."""
        for attempt in self._owned_children(pair_id, root_name):
            if attempt.reservation is not None and attempt.placement.has_rename_to_commit():
                yield attempt

    def live_child_settlements(self, pair_id: str, root_name: str) -> Iterator[NativeChildAttempt[_Authority]]:
        for attempt in self._owned_children(pair_id, root_name):
            if attempt.placement.settling_live_child():
                yield attempt

    def remember(self, scope: NativeChildScope, binding: NativeRenameBinding) -> None:
        self._attempts.setdefault(scope.file_id, NativeChildAttempt(scope, NativeChildPlacement(binding)))

    def register(self, attempt: NativeChildAttempt[_Authority]) -> None:
        self._attempts[attempt.scope.file_id] = attempt

    def release(self, file_id: str) -> None:
        attempt = self._attempts.pop(file_id, None)
        if self._inventory is not None and attempt is not None:
            self._inventory.retired.add(attempt.placement.binding.path)

    def close(self) -> None:
        self.stop_admitting()
        self._merge_plans.clear()
        if self._inventory is not None:
            self._inventory.cancelled.set()
        for attempt in self._attempts.values():
            attempt.placement.close()

    def has_rename_permits(self) -> bool:
        # Once the controller has harvested the provisional commit, a
        # refresh can supersede projection while its journal I/O settles.
        return any(attempt.placement.has_rename_permit() or (
                       attempt.has_projection()
                       and not attempt.placement.publication_commit_harvested()
                   ) for attempt in self._attempts.values())

    def retained_preparations(self, pair_id: str) -> int:
        return sum(attempt.scope.pair_id == pair_id and attempt.placement.has_rename_to_commit()
                   for attempt in self._attempts.values())

    def has_attempts(self) -> bool:
        return bool(self._attempts)

    def unconfirmed_files(self) -> set[str]:
        return {file_id for file_id, attempt in self._attempts.items()
                if not attempt.publication_confirmed}

    def overlaps(self, source: str, final: str, ignore: NativeChildPlacement | None = None) -> bool:
        if not self._attempts:
            return False
        if self.overlaps_bound_paths(os.path.realpath(source), os.path.realpath(final), ignore):
            return True
        linked = {entry.placement.linked_identity for entry in self._attempts.values()
                  if entry.placement is not ignore and entry.placement.linked_identity is not None}
        if linked:
            for path in (source, final):
                try:
                    info = os.lstat(path)
                except FileNotFoundError:
                    continue
                except OSError:
                    return True
                if (info.st_dev, info.st_ino) in linked:
                    return True
        return False

    def overlaps_bound_paths(self, source: str, final: str, ignore: NativeChildPlacement | None = None) -> bool:
        paths = source, final
        return any(move is not ignore and local_path_pairs_overlap(move.custody_paths, paths)
                   for move in (attempt.placement for attempt in self._attempts.values()))

    def refresh_inventory(
            self, config_path: str | None, now: float, configured_roots: _ConfiguredRoots = (),
    ) -> NativeChildInventoryChange:
        if self._closed:
            return NativeChildInventoryChange.NONE
        configured = os.path.abspath(config_path) if isinstance(config_path, str) and config_path else None
        if self._config_path != configured or self._configured_roots != configured_roots:
            self._config_path = configured
            self._configured_roots = configured_roots
            self._inventory_due = 0.0
            self._damaged_backing = None
            if self._inventory is not None:
                self._inventory.cancelled.set()
                self.inventory_unavailable = True
        pending = self._inventory
        if pending is not None:
            if not pending.cancelled.is_set():
                return self._poll_inventory(pending, now)
            if not pending.result.done():
                return NativeChildInventoryChange.NONE
            self._inventory = None
            if configured is None:
                return self._inventory_failed(now, pending.unbound_roots)
        if configured is None or now < self._inventory_due:
            return NativeChildInventoryChange.NONE
        names = retirement_journal.native_pending_names(configured)
        if names is None:
            return self._inventory_failed(now, pending.unbound_roots if pending is not None else frozenset())
        if not names:
            return self._accept_inventory(frozenset(), now)
        directory = os.path.dirname(configured)
        bound_paths = {attempt.placement.binding.path for attempt in self._attempts.values()}
        unbound = frozenset(root for name, root in names.items() if os.path.join(directory, name) not in bound_paths)
        pending = _InventoryRead(configured, names, unbound, configured_roots)
        self._inventory = pending
        try:
            Thread(target=pending.run, args=(self._wake,), name="SeedSyncNativeChildInventory", daemon=True).start()
        except (OSError, RuntimeError):
            self._inventory = None
            return self._inventory_failed(now, pending.unbound_roots)
        return NativeChildInventoryChange.NONE

    def _inventory_failed(self, now: float, unbound: frozenset[str]) -> NativeChildInventoryChange:
        was_unavailable = self.inventory_unavailable
        self.inventory_unavailable = True
        self._damaged |= unbound
        self._damaged_backing = None
        self._inventory_due = now + 1.0
        return NativeChildInventoryChange.NONE if was_unavailable else NativeChildInventoryChange.UNAVAILABLE

    def _poll_inventory(self, pending: _InventoryRead, now: float) -> NativeChildInventoryChange:
        if not pending.result.done():
            return NativeChildInventoryChange.NONE
        self._inventory = None
        result = pending.result.result()
        if result is None:
            return self._inventory_failed(now, pending.unbound_roots)
        damaged = {pending.names[os.path.basename(path)] for path in result.damaged_paths - pending.retired}
        for scope, binding in result.owners:
            if binding.path in pending.retired:
                continue
            attempt = self.find(scope.file_id)
            if attempt is None:
                self.remember(scope, binding)
            elif attempt.placement.binding != binding:
                # The record disagrees with a live physical reservation.
                # Retain that reservation and withhold the ambiguous root.
                damaged.add(DamagedNativeRoot(scope.pair_id, scope.root).key)
        return self._accept_inventory(frozenset(damaged), now, pending.backing_roots.result())

    def _accept_inventory(
            self, damaged: frozenset[str], now: float, backing: _BackingRoots | None = None,
    ) -> NativeChildInventoryChange:
        newly_damaged = bool(damaged - self._damaged)
        cleared_damage = bool(self._damaged - damaged)
        self._damaged = damaged
        self._damaged_backing = backing if damaged else None
        # A damaged receipt has no trusted paths. If the mount namespace
        # cannot establish disjoint roots, no local scan is yet authoritative.
        if not damaged or backing is not None:
            if (self.inventory_unavailable or self._withheld_local or cleared_damage or
                    any(not self._needs_inventory(root, damaged) for root in self._damage_fences)):
                self.request_rescan()
            self._withheld_local = False
        self.inventory_unavailable = False
        self._inventory_due = now + 1.0 if damaged else float("inf")
        return NativeChildInventoryChange.DAMAGED if newly_damaged else NativeChildInventoryChange.NONE

    def unresolved_root(
            self, pair_id: str | None, path: str, *, ignore: NativeChildPlacement | None = None,
    ) -> bool:
        unresolved = self._unresolved_roots()
        if not unresolved and not self._attempts:
            return False
        parts = move_path_parts(path)
        if parts is None:
            return bool(unresolved)
        if self._attempts and pair_id is not None:
            attempt = self.find(ModelFile.build_file_id("/".join(parts), pair_id))
            if attempt is not None and attempt.placement is not ignore:
                return True
            if len(parts) > 1:
                directory = self.find(ModelFile.build_file_id(parts[0], pair_id))
                if directory is not None and directory.placement is not ignore:
                    return True
        return self._needs_inventory(DamagedNativeRoot(pair_id, parts[0]), unresolved, parts)

    def _unresolved_roots(self) -> frozenset[str]:
        pending = self._inventory
        return self._damaged | pending.unbound_roots if pending is not None else self._damaged

    def _inventory_backing(self) -> _BackingRoots | None:
        pending = self._inventory
        if pending is None:
            return self._damaged_backing
        if pending.cancelled.is_set() or not pending.backing_roots.done():
            return None
        backing = pending.backing_roots.result()
        return backing if not self._damaged or backing == self._damaged_backing else None

    def withhold_local_scan(self) -> bool:
        if self.inventory_unavailable or (self._unresolved_roots() and self._inventory_backing() is None):
            self._withheld_local = True
            return True
        return False

    def rescan_due(self, now: float) -> bool:
        return self._rescan_at is not None and now >= self._rescan_at

    def request_rescan(self, pair_id: str | None = None) -> None:
        if self._rescan_at is None:
            self._rescan_at = 0.0
            self._rescan_pair = pair_id
        elif pair_id != self._rescan_pair:
            self._rescan_pair = None

    def poll_rescan(self, scanner: ScannerProcess, now: float) -> bool:
        # Coalesce requests and keep the scanner wake off the controller turn.
        if self._closed:
            return True
        if self._rescan is not None:
            prior, session, receipt = self._rescan
            if not receipt.done():
                return True
            self._rescan = None
            try:
                receipt.result()
            except Exception:
                self._rescan_at, self._rescan_pair = now + 1.0, None
                return False
            if prior is not scanner or session != scanner.session_token:
                self.request_rescan()
        if not self.rescan_due(now):
            return True

        pair_id = self._rescan_pair
        receipt: Future[None] = Future()
        self._rescan = scanner, scanner.session_token, receipt
        self._rescan_at = self._rescan_pair = None

        def request() -> None:
            args = () if pair_id is None else (pair_id,)
            try:
                force_scan_with_caller(scanner, *args, caller="final_move")
            except Exception as error:
                receipt.set_exception(error)
            else:
                receipt.set_result(None)
            finally:
                if not self._closed:
                    self._wake()

        try:
            Thread(target=request, name="SeedSyncNativeRetirementScan", daemon=True).start()
        except (OSError, RuntimeError) as error:
            receipt.set_exception(error)
        return True

    def _needs_inventory(
            self, root: DamagedNativeRoot, unresolved: frozenset[str], parts: tuple[str, ...] | None = None,
    ) -> bool:
        if not unresolved:
            return False
        if root.key in unresolved:
            return True
        layouts = self._inventory_backing()
        if layouts is None:
            return True
        current = next(((stage, final) for pair_id, stage, final in layouts if pair_id == root.pair_id), None)
        if current is None:
            return True
        for base in current:
            target = posixpath.join(base, *(parts or (root.name,)))
            for other_pair, stage, final in layouts:
                for other in (stage, final):
                    common = posixpath.commonpath((target, other))
                    if common == target:
                        return True
                    if common == other:
                        alias = posixpath.relpath(target, other).split("/", 1)[0]
                        alias_key = DamagedNativeRoot(other_pair, alias).key
                        if alias_key in unresolved:
                            return True
        return False

    def guard_local_scan(
            self, scanner: ScannerProcess, events: list[ScannerResult],
            begin: Callable[[str, str | None, int], int | None], finish: Callable[[str, str | None, int, bool], None],
    ) -> list[ScannerResult]:
        if self.withhold_local_scan():
            return []
        unresolved = self._unresolved_roots()
        session = scanner.session_token
        for root, fence in tuple(self._damage_fences.items()):
            same_session = fence.matches(scanner, session)
            if not self._needs_inventory(root, unresolved) or not same_session:
                del self._damage_fences[root]
                if same_session and fence.token is not None:
                    finish(root.name, root.pair_id, fence.token, False)
        if unresolved:
            for event in events:
                for file in event.files:
                    root = DamagedNativeRoot(file.path_pair_id, file.name)
                    if root not in self._damage_fences and self._needs_inventory(root, unresolved):
                        token = begin(root.name, root.pair_id, scanner.generation)
                        if token is not None:
                            self._damage_fences[root] = NativeChildScanFence(scanner, session, token)
        return events
