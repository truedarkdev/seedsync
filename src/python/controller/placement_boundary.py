"""Scoped authority for automatic, child and manual placement publication."""

from __future__ import annotations

from concurrent.futures import Future
from dataclasses import dataclass, field, fields
import errno
import os
import stat
import time
from typing import Callable, ContextManager, Generic, Iterable, Literal, Optional, Protocol, TypeVar

from common import Constants
from model import Model, ModelFile

from . import retirement_journal
from .move_copy_ownership import ChildCopyActivity, MoveCopyAdmission, MoveCopyAttempt
from .native_child_placement import NativeChildPlacement
from .placement_commands import AutomaticPlacementScope, PlacementCommand, PlacementCommandScope
from .placement_observation import _MoveMutationTracker
from .placement_publication import (
    CopyPublicationPermit, CopyRetirementRetry, MovePublicationDeferred, NativeChildMoveDeferred, NativeChildPublishStep,
    PreparedCopyRetirement, PreparedDirectoryPublication, UnpublishedCopyRetry, prepare_native_directory,
)
from .private_move_copy import PreparedMoveCopy
from .retry_root_proof import RetryStageCopy, RetryStageRename, RootProof, RootProofAuthority
from .storage_geometry import retry_root_logical_scopes


@dataclass(frozen=True)
class PlacementControls:
    queued: Iterable[object]
    active: Iterable[object]
    deferred: Iterable[object]
    stopped: Callable[[str, Optional[str]], bool]

    def overlaps(self, scope: PlacementCommandScope) -> bool:
        return (any(scope.overlaps(PlacementCommand.observe(command)) for command in self.queued)
                or any(scope.overlaps(PlacementCommand.observe(getattr(owner, "command", None)))
                       for owner in self.active)
                or any(scope.overlaps(PlacementCommand.observe(command)) for command in self.deferred))

    def blocks_automatic(self, scope: AutomaticPlacementScope) -> bool:
        return (any(scope.overlaps(getattr(owner, "command", None)) for owner in self.active)
                or any(scope.overlaps(command) for command in self.queued)
                or any(scope.overlaps(command) for command in self.deferred))


def placement_file_snapshot(file: ModelFile) -> tuple[object, ...]:
    return (file.file_id, file.name, file.full_path, file.path_pair_id, file.state.name,
            file.local_size, file.remote_size)


@dataclass(frozen=True, slots=True)
class PublishedPlacementSnapshot:
    known: bool
    job_identity: tuple[int, str] | None = None
    file: tuple[object, ...] | None = None

    @classmethod
    def observe(cls, model: Model, file_id: str) -> PublishedPlacementSnapshot:
        try:
            publication = model.published_file_with_job_identity(file_id)
            if not isinstance(publication, tuple) or len(publication) != 2:
                return cls(False)
            file, job = publication
            if file is not None and not isinstance(file, ModelFile):
                return cls(False)
            if job is not None and (not isinstance(job, tuple) or len(job) != 2 or
                                    type(job[0]) is not int or not isinstance(job[1], str)):
                return cls(False)
            return cls(True, job, placement_file_snapshot(file) if file is not None else None)
        except Exception:
            return cls(False)


@dataclass(frozen=True, slots=True)
class AutomaticPlacementAuthority:
    progress_epoch: object
    refresh: tuple[object, object]
    active_paths: tuple[object, ...]
    scan_publication: object
    scanner_authority: tuple[tuple[str, object], ...]
    pending_job: object
    published_snapshot: PublishedPlacementSnapshot
    candidate_file: tuple[object, ...]
    regular_proof: dict[str, object] | None = field(default=None, compare=False, repr=False)

    def changes_from(self, original: AutomaticPlacementAuthority) -> tuple[str, ...]:
        return tuple(item.name for item in fields(self) if item.compare and
                     (getattr(self, item.name) != getattr(original, item.name)
                      or (item.name == "published_snapshot" and not self.published_snapshot.known)))


@dataclass(frozen=True, slots=True)
class AutomaticPublicationDenial:
    reason: Literal["stale_authority", "stop_or_delete_pending", "stale_regular_proof"]
    changed_dimensions: tuple[str, ...] = ()


class AutomaticPublicationGate:
    """Rejoin a captured authority and apply the final Stop/Delete veto before mutation."""

    def __init__(self, scope: AutomaticPlacementScope, name: str, original: AutomaticPlacementAuthority,
                 refresh: ContextManager[object] | None,
                 controls: Callable[[], ContextManager[PlacementControls]] | None) -> None:
        self._scope = scope
        self._name = name
        self._original = original
        self._refresh = refresh
        self._controls = controls

    def publish(self, operation: Callable[[], object], *, capture_authority: Callable[[], AutomaticPlacementAuthority],
                require_regular_proof: bool, fence_bound: bool,
                prepared_source_current: Callable[[], bool] | None,
                namespace_current: Callable[[], bool] | None = None) -> AutomaticPublicationDenial | None:
        original = self._original
        proof = original.regular_proof
        if require_regular_proof and (not fence_bound or proof is None):
            return AutomaticPublicationDenial("stale_regular_proof")
        if not original.published_snapshot.known:
            return AutomaticPublicationDenial("stale_authority", ("published_snapshot",))
        if self._refresh is None:
            return AutomaticPublicationDenial("stale_authority")

        with self._refresh:
            current = capture_authority()
            if require_regular_proof and current.regular_proof is not proof:
                return AutomaticPublicationDenial("stale_regular_proof")
            if current != original or not current.published_snapshot.known:
                return AutomaticPublicationDenial("stale_authority", current.changes_from(original))
            if self._controls is None:
                return AutomaticPublicationDenial("stale_authority")

            # Stop can enqueue without the flow lock. Queue.mutex must protect
            # the check and no-replace mutation as one decision.
            with self._controls() as controls:
                if controls.stopped(self._name, self._scope.pair_id) or controls.blocks_automatic(self._scope):
                    return AutomaticPublicationDenial("stop_or_delete_pending")
                if namespace_current is not None and not namespace_current():
                    return AutomaticPublicationDenial("stale_authority")
                if prepared_source_current is not None and not prepared_source_current():
                    return AutomaticPublicationDenial("stale_authority")
                if require_regular_proof and proof is not None:
                    staging = proof["root_authority"]["staging"]["configured_path"]
                    source = os.path.join(staging, proof["name"])
                    for target in (source, source + Constants.LFTP_TEMP_FILE_SUFFIX):
                        sidecar = target + ".lftp-pget-status"
                        try:
                            os.lstat(sidecar)
                        except FileNotFoundError:
                            continue
                        raise OSError(errno.EAGAIN, "pending regular sidecar appeared", sidecar)
                operation()
        return None


@dataclass(frozen=True)
class PlacementFence:
    scope: PlacementCommandScope
    child_id: str
    refresh_generation: Optional[int]
    lifecycle_epochs: tuple[int, int]
    is_current: Callable[[], bool]
    controls: Callable[[], ContextManager[PlacementControls]]

    def child_copy_key(self, paths: tuple[str, str] | None) -> tuple[object, ...]:
        return self.child_id, self.refresh_generation, self.lifecycle_epochs, paths


class ChildPublicationBoundary:
    """Fence a child publish against controls admitted while private copy runs."""

    def __init__(self, fence: PlacementFence,
                 stopped_parent_authorized: Optional[Callable[[], bool]] = None,
                 expected_child_stop: bool = False, *,
                 copy_preparation: Optional[MoveCopyAttempt] = None,
                 copy_paths: Optional[tuple[str, str]] = None,
                 copy_parents: Optional[tuple[int, int]] = None,
                 copy_activity: ChildCopyActivity | None = None,
                 defer_completed_scan: Optional[Callable[[], bool]] = None,
                 batch_authority_current: Optional[Callable[[], bool]] = None,
                 native_retirement: tuple[retirement_journal.NativeRenameBinding, os.stat_result] | None = None,
                 native_peer_roots: tuple[str | None, ...] | None = None,
                 inline_native_rename: bool = False) -> None:
        self._fence = fence
        self._stopped_parent_authorized = stopped_parent_authorized
        self._expected_child_stop = expected_child_stop
        self.requires_atomic_publication = stopped_parent_authorized is not None
        self._copy = copy_preparation
        self._copy_paths = copy_paths
        self._copy_parents = copy_parents
        self._copy_activity = copy_activity
        self._copy_key = fence.child_copy_key(copy_paths)
        self._prepared_source_current: Optional[Callable[[], bool]] = None
        self._defer_completed_scan = defer_completed_scan
        self._batch_authority_current = batch_authority_current
        self.native_retirement = native_retirement
        self.native_sync_invalidation: int | None = None
        self.native_continuation: NativeChildMoveDeferred | None = None
        self.native_placement: NativeChildPlacement | None = None
        self._native_peer_roots = native_peer_roots
        self._inline_native_rename = inline_native_rename
        self._inline_stop_aliases: tuple[str, ...] = ()
        if inline_native_rename and native_retirement is not None:
            _, *aliases = retry_root_logical_scopes(fence.scope.child, *native_retirement[0].roots)
            self._inline_stop_aliases = tuple(
                "/".join(parts[:end]) for alias in aliases for parts in (alias.split("/"),)
                for end in range(1, len(parts) + 1)
            )

    def defer_completed_scan(self) -> bool:
        return self._defer_completed_scan is not None and self._defer_completed_scan()

    def copy_private(self, operation: Callable[[], object]) -> object:
        return operation()

    def _matching_copy_paths(self, source: str, dest: str) -> Optional[tuple[str, str]]:
        paths = self._copy_paths
        if paths is not None and os.path.realpath(source) == paths[0] and os.path.realpath(dest) == paths[1]:
            return paths
        return None

    def private_copy_root(self, source: str, dest: str, source_kind: int) -> Optional[str]:
        if self._copy is None or not stat.S_ISREG(source_kind):
            return None
        # The synchronous call still owns the no-follow parent descriptors.
        # The worker must receive a stable scratch pathname, never a parent
        # descriptor path that expires when this attempt returns.
        paths = self._matching_copy_paths(source, dest)
        return os.path.dirname(paths[1]) if paths is not None else None

    def owns_prepared_copy(self, source: str, dest: str) -> bool:
        return self.owns_copy()

    def owns_copy(self) -> bool:
        return self._copy is not None and self._copy.owns(self._copy_key)

    def prepare_copy(self, admission: MoveCopyAdmission,
                     copy_file: Callable[[str, str], str]) -> Optional[PreparedMoveCopy]:
        assert self._copy is not None
        # Lend both anchored parents to the worker. Validate the leaf again
        # with fresh anchors. A root also checks its stable Stage path.
        def current() -> bool:
            return self._scope_epoch_current() and (self._copy_parents is not None or admission.stage_is_current())

        return self._copy.prepare(self._copy_key, admission, copy_file, current,
                                  publication_source=self._copy_activity, child_parents=self._copy_parents)

    def _scope_epoch_current(self) -> bool:
        return self._fence.is_current()

    def child_scan_guard(self) -> Callable[[], bool]:
        # A scan may outlive the placement. Retain only the epoch check.
        return self._fence.is_current

    def active_scratch_directory(self) -> Optional[str]:
        return self._copy.scratch_directory() if self._copy is not None else None

    def bind_prepared_source(self, is_current: Callable[[], bool]) -> None:
        self._prepared_source_current = is_current

    def verify_prepared_copy(self) -> bool:
        return self._copy is not None and self._copy.verify_ready()

    def finish_prepared_copy(self) -> None:
        if self._copy is not None:
            self._copy.discard()

    def publish_no_replace(self, operation: Callable[[], object]) -> bool:
        retirement = self.native_retirement
        aliases = self._native_alias_scope(retirement[0]) if self._inline_native_rename and retirement is not None else None
        return self.run_if_scope_current(operation, additional_scope=aliases)

    def _native_alias_scope(self, binding: retirement_journal.NativeRenameBinding) -> PlacementCommandScope:
        scope = self._fence.scope
        return PlacementCommandScope.retry(scope.child, scope.pair_id, retry_root_logical_scopes(scope.child, *binding.roots))

    def submit_native_rename(self, operation: Callable[[], OSError | None]) -> NativeChildPublishStep | None:
        move, peer_roots = self.native_placement, self._native_peer_roots
        if self._inline_native_rename or move is None or peer_roots is None or not move.permits_detached_rename():
            return None
        scope = self._fence.scope
        aliases = self._native_alias_scope(move.binding)
        submitted = False

        def reserve() -> None:
            nonlocal submitted
            submitted = move.submit_rename(scope.root, peer_roots, operation)

        if not self.run_if_scope_current(reserve, additional_scope=aliases):
            return NativeChildPublishStep.REJECTED
        return NativeChildPublishStep.RENAME if submitted else NativeChildPublishStep.RENAME_BUSY

    def run_if_scope_current(self, operation: Optional[Callable[[], object]] = None, *,
                             additional_scope: PlacementCommandScope | None = None) -> bool:
        with self._fence.controls() as controls:
            if not self._controls_allow_publication(controls, False, additional_scope):
                return False
            if self._prepared_source_current is not None and not self._prepared_source_current():
                return False
            if operation is not None:
                operation()
            return True

    def native_completion_is_current(self, controls: PlacementControls) -> bool:
        # A strict rename has no private copy source to prove. Never invoke
        # a copy filesystem callback while adopting an already moved inode.
        retirement = self.native_retirement
        aliases = self._native_alias_scope(retirement[0]) if self._inline_native_rename and retirement is not None else None
        return (self._prepared_source_current is None
                and self._controls_allow_publication(controls, native_already_renamed=True, additional_scope=aliases))

    def verify_retirement_source(self) -> Callable[[], bool] | None:
        verify = self._prepared_source_current
        return verify if verify is not None and verify() else None

    def prepared_retirement_is_current(self, controls: PlacementControls, verified: Callable[[], bool] | None) -> bool:
        return (verified is not None and self._prepared_source_current is verified
                and self._controls_allow_publication(controls, native_already_renamed=False))

    def _controls_allow_publication(
            self, controls: PlacementControls, native_already_renamed: bool,
            additional_scope: PlacementCommandScope | None = None,
    ) -> bool:
        scope = self._fence.scope
        return (self._scope_epoch_current()
                and (native_already_renamed or self._batch_authority_current is None or self._batch_authority_current())
                and (not controls.stopped(scope.root, scope.pair_id)
                     or (self._stopped_parent_authorized is not None
                         and (native_already_renamed or self._stopped_parent_authorized())))
                and controls.stopped(scope.child, scope.pair_id) == self._expected_child_stop
                and not any(controls.stopped(alias, scope.pair_id) for alias in self._inline_stop_aliases)
                and not controls.overlaps(scope)
                and (additional_scope is None or not controls.overlaps(additional_scope)))


@dataclass
class _PendingFinalVerification:
    future: Future[bytes]
    settle: Callable[[Future[bytes]], None]
    tracker: _MoveMutationTracker
    invalidation: tuple[str, int] | None = None
    retiring: bool = False


class _RetryPlacementCommand(Protocol):
    retry_move_census_deadline: float
    retry_root_result: tuple[RootProofAuthority, Optional[RootProof]] | None


_RetryCommand = TypeVar("_RetryCommand", bound=_RetryPlacementCommand)


class ManualRetryMove(ChildPublicationBoundary, Generic[_RetryCommand]):
    """Use the native publisher's private-copy path for one fully staged root."""

    def __init__(self, fence: PlacementFence, command: _RetryCommand, authority: RootProofAuthority,
                 attempt: MoveCopyAttempt, copy_paths: tuple[str, str],
                 finish_invalidation: Callable[[str, int, bool], None],
                 capture_copy_permit: Callable[[bool], CopyPublicationPermit]) -> None:
        self.command = command
        self.authority = authority
        self.waiting_for_copy = False
        self.copy_ready = False
        self.copy_started = False
        self.pending_final_verification: _PendingFinalVerification | None = None
        self.retirement_admitted = False
        self.publishing = False
        self.directory_settlement_pending = False
        self._copy_identity: Optional[tuple[bytes, int, int, int, int]] = None
        self._prepared_copy_receipt: PreparedMoveCopy | None = None
        self._finish_invalidation = finish_invalidation
        self._capture_copy_permit = capture_copy_permit
        self.prepared_publication_rejection: OSError | None = None
        super().__init__(
            fence, self._scope_epoch_current, authority.target.explicitly_stopped,
            copy_preparation=attempt, copy_paths=copy_paths,
        )

    @property
    def committing(self) -> bool:
        return self.publishing or self.retirement_admitted

    def _scope_epoch_current(self) -> bool:
        return not self.authority.invalidated.is_set() and super()._scope_epoch_current()

    def admission_is_current(self) -> bool:
        # This deadline bounds admission. An admitted native copy and its
        # custody transaction outlive the waiting HTTP request if necessary.
        return self.copy_started or time.monotonic() < self.command.retry_move_census_deadline

    def continuation_is_current(self) -> bool:
        return self._scope_epoch_current() and self.admission_is_current()

    def native_directory_admission_current(self) -> bool:
        return self._scope_epoch_current()

    def private_copy_root(self, source: str, dest: str, source_kind: int) -> Optional[str]:
        if self._copy is None or not self._copy.available() or not stat.S_ISDIR(source_kind):
            return None
        return os.path.dirname(dest) if self._matching_copy_paths(source, dest) is not None else None

    def copy_lane_idle(self) -> bool:
        return self._copy is not None and self._copy.idle()

    def prepare_native_directory(self, move: NativeChildPlacement, stage: RetryStageRename) -> None:
        assert self._copy is not None
        self.waiting_for_copy = True
        if move.prepare(self._copy, lambda: prepare_native_directory(move.binding, stage)):
            self.native_placement = move

    def captured_stage_placement(self, source: str, dest: str) -> RetryStageCopy | RetryStageRename | None:
        receipt = self.command.retry_root_result
        if (receipt is None or receipt[0] is not self.authority or receipt[1] is None or
                self._copy_paths != (source, dest)):
            return None
        return receipt[1].stage_placement

    def prepare_copy(self, admission: MoveCopyAdmission,
                     copy_file: Callable[[str, str], str]) -> Optional[PreparedMoveCopy]:
        if not self.admission_is_current():
            raise MovePublicationDeferred()
        identity = admission.identity
        if self._copy_identity is None:
            self._copy_identity = identity
        elif self._copy_identity != identity:
            raise MovePublicationDeferred()
        result = super().prepare_copy(admission, copy_file)
        if result is not None:
            accepted = self._prepared_copy_receipt
            if accepted is None:
                self._prepared_copy_receipt = result
            elif result.path != accepted.path or not os.path.samestat(result.identity, accepted.identity):
                raise MovePublicationDeferred()
            else:
                result = accepted
        self.copy_started |= result is not None or self.owns_copy()
        self.waiting_for_copy = result is None
        self.copy_ready = False
        return result

    def copy_private(self, operation: Callable[[], object]) -> object:
        # A stale or unavailable lane must not fall through to a synchronous
        # payload copy inside the manual command drain.
        raise MovePublicationDeferred()

    def defer_final_verification(
            self, destination: str, identity: os.stat_result, tracker: _MoveMutationTracker,
            verify: Callable[[int], bytes], settle: Callable[[Future[bytes]], None],
    ) -> bool:
        receipt = self.command.retry_root_result
        if self._copy is None or receipt is None or receipt[0] is not self.authority or receipt[1] is None:
            return False
        published = receipt[1].with_published_final(destination, identity)
        if published is None:
            return False
        future = self._copy.verify_publication(verify)
        if future is None:
            return False
        self.command.retry_root_result = (receipt[0], published)
        self.pending_final_verification = _PendingFinalVerification(future, settle, tracker)
        # The private payload name has been consumed by the atomic rename.
        self.bind_prepared_source(published.is_current)
        self.waiting_for_copy = True
        return True

    def defer_prepared_publication(
            self, destination: str, tracker: _MoveMutationTracker, publish: PreparedDirectoryPublication,
            settle: Callable[[Future[bytes]], None],
    ) -> bool:
        receipt = self.command.retry_root_result
        if self.prepared_publication_rejection is not None or self._copy is None or receipt is None or receipt[1] is None:
            return False
        authority, proof = receipt
        assert authority is self.authority
        permit = self._capture_copy_permit(False)

        def remember_final(identity: os.stat_result) -> None:
            published = proof.with_published_final(destination, identity)
            assert published is not None
            self.command.retry_root_result = (authority, published)
            self.bind_prepared_source(published.is_current)

        future = self._copy.with_prepared_publication(
            lambda parent, scratch: publish(parent, scratch, permit, remember_final),
        )
        self.waiting_for_copy = True
        if future is None:
            self.copy_ready = True
            return False
        self.pending_final_verification = _PendingFinalVerification(future, settle, tracker)
        return True

    def defer_prepared_retirement(
            self, source: str, journal: str, retire: PreparedCopyRetirement,
    ) -> None:
        pending = self.pending_final_verification
        receipt = self.command.retry_root_result
        assert pending is not None and receipt is not None and receipt[1] is not None
        if self._copy is None or not self._copy.resume_unpublished(pending.future):
            raise MovePublicationDeferred()
        authority, proof = receipt
        permit = self._capture_copy_permit(True)

        def reserve() -> None:
            self.retirement_admitted = True

        def verify_and_retire(_parent: int, _scratch: int) -> bytes:
            final_snapshot = retire(lambda: permit(reserve))
            retired = proof.with_retired_stage(source, journal, os.lstat(journal))
            self.command.retry_root_result = (authority, retired)
            self.bind_prepared_source(retired.is_current)
            return final_snapshot

        def settle(future: Future[bytes]) -> None:
            if isinstance(future.exception(), CopyRetirementRetry):
                self.defer_prepared_retirement(source, journal, retire)
            future.result()

        future = self._copy.with_prepared_publication(verify_and_retire)
        if future is None:
            raise MovePublicationDeferred()
        self.pending_final_verification = _PendingFinalVerification(future, settle, pending.tracker, retiring=True)
        self.waiting_for_copy = True
        raise MovePublicationDeferred()

    def resume_unpublished_copy(self) -> None:
        pending = self.pending_final_verification
        if pending is None or not pending.future.done() or self._copy is None:
            return
        reason = pending.future.exception()
        if not isinstance(reason, UnpublishedCopyRetry) or not self._copy.resume_unpublished(pending.future):
            return
        self.pending_final_verification = None
        self.prepared_publication_rejection = reason.unavailable
        self.copy_ready = True
        if pending.invalidation is not None:
            self._finish_invalidation(*pending.invalidation, False)

    def unpublished_copy_conflicted(self) -> bool:
        pending = self.pending_final_verification
        return (pending is not None and pending.future.done() and self.continuation_is_current()
                and isinstance(pending.future.exception(), FileExistsError))

    def retirement_failed(self) -> bool:
        pending = self.pending_final_verification
        return (pending is not None and pending.retiring and pending.future.done() and self.continuation_is_current()
                and (error := pending.future.exception()) is not None and not isinstance(error, MovePublicationDeferred))

    def settle_final_verification(self, source: str, destination: str) -> None:
        pending = self.pending_final_verification
        if (pending is None or self._copy_paths != (source, destination) or not pending.future.done() or
                not self.run_if_scope_current()):
            raise MovePublicationDeferred()
        pending.settle(pending.future)

    def finish_prepared_copy(self) -> None:
        pending = self.pending_final_verification
        self.pending_final_verification = None
        if self.native_placement is not None:
            self.native_placement.directory_admitting = False
        super().finish_prepared_copy()
        if pending is not None and pending.invalidation is not None:
            # On cancellation Final may already exist, but Stage is still
            # recoverable. Fence scans that started before the rename.
            self._finish_invalidation(*pending.invalidation, True)
