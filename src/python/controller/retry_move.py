"""Admission and settlement for the manual Retry Move command."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from concurrent.futures import Future
from contextlib import suppress
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from enum import Enum
import hashlib
import os
import secrets
from queue import Queue
import time
from typing import AbstractSet, TYPE_CHECKING, Protocol

from model.transfer import TransferStatus
from model import ModelFile

from . import collision_claim
from .collision_claim import CollisionTerminalFence
from .command import Command
from .placement_completion import MoveFromStagingResult, PlacementCompletion, PlacementOutcome
from .persist_keys import has_persist_marker
from .retry_collision_admission import RetryCollisionAdmission, RetryCollisionPaths, collision_sources, collision_sources_match
from .retry_root_proof import CompletedRootRetries, RootProof, RootProofAuthority, RootProofKind, RootProofTarget
from .storage_geometry import MountRoots, placement_path_parts, retry_root_layout_is_disjoint, retry_root_logical_scopes

from .command_reply import CommandRecorder, CommandReply
from .retry_claim import observe_retry_claim

if TYPE_CHECKING:
    from logging import Logger

    from common import PathPair
    from .collision_claim import CollisionClaim, CollisionSettlement
    from .observed_lock import ObservedLock
    from .collision_work import CollisionWork, PendingSettlement
    from .model_builder import ModelBuilder
    from .placement_boundary import ManualRetryMove
    from .placement_observation import _MoveMutationTracker
    from .placement_publication import EmptyDirectoryMerge, MergedDirectorySync
    from .lftp_status_intake import LftpStatusState
    from system import SystemFile
    from .scan import ScannerProcess


_COVERAGE_REQUIRED = "Final move requires current collision-free coverage"
_TEMPORARILY_UNAVAILABLE = "Move retry is temporarily unavailable"


@dataclass(frozen=True)
class RetryMoveFailure:
    message: str
    status: int = 409
    reason: str | None = None
    authority: dict[str, object] | None = None

    @classmethod
    def coverage(cls, reason: str | None, authority: dict[str, object] | None = None) -> RetryMoveFailure:
        return cls(_COVERAGE_REQUIRED, reason=reason, authority=authority)


class _PlacementAdmission(Enum):
    ORDINARY = 1
    CURRENT_SCAN = 2
    ALREADY_FINAL = 3


@dataclass(frozen=True)
class RetryMoveCensus:
    file_id: str
    lifecycle: tuple[int, int]
    publication_epoch: int
    previous_statuses: list[TransferStatus] | None
    comparison_claim: CollisionClaim | None
    previous_status_witness: object


@dataclass(frozen=True)
class RetryMoveCollision:
    prior_claim: CollisionClaim | None
    owned_claim: CollisionClaim | None
    paths: RetryCollisionPaths | None
    conflicts: bool
    unresolved: bool

    @classmethod
    def inspect(
            cls, file: ModelFile, prior: CollisionClaim | None, owned: CollisionClaim | None, *,
            fallback: bool, native_scanner: bool, model: ModelBuilder, read_pair: Callable[[], PathPair | None],
            read_stage: Callable[[], str | None], resolve: Callable[[], tuple[str, str, str, str] | None],
            comparing: Callable[[], bool],
    ) -> RetryMoveCollision:
        paths = None
        if owned is not None and file.is_dir:
            pair_id = file.path_pair_id
            pair = read_pair() if not fallback else None
            if (pair is not None and getattr(pair, "enabled", False) and pair_id is not None
                    and file.full_path == file.name and os.name == "posix" and native_scanner):
                # The terminal worker still verifies the selected physical roots.
                stage, parts = read_stage(), placement_path_parts(file.name)
                if stage and pair.local_path and parts is not None and len(parts) == 1:
                    paths = RetryCollisionPaths.bind(os.path.join(stage, *parts), os.path.join(pair.local_path, *parts), owned, pair_id)
            elif (resolved := resolve()) is not None:
                paths = RetryCollisionPaths.bind(resolved[2], resolved[3], owned, pair_id)
                if paths is not None and paths.owned_source_stamp(owned) is None:
                    paths = None
        conflict = file.is_dir and paths is None if owned is not None else comparing()
        unresolved = not conflict and (paths is not None or model.has_unresolved_staging_collision(file.file_id))
        return cls(prior, owned, paths, conflict, unresolved)

    def prepare_terminal_sources(
            self, claim: CollisionClaim, relatives: tuple[str, ...] | None,
            resolve: Callable[[], tuple[str, str, str, str] | None], read_held: Callable[[], CollisionClaim | None],
    ) -> tuple[frozenset[str], RetryCollisionAdmission | None] | RetryMoveFailure | None:
        if self.paths is not None:
            admission = RetryCollisionAdmission.capture(self.paths, relatives) if relatives is not None else None
            if admission is None:
                return RetryMoveFailure.coverage("collision_identity_unverified")
            return admission.remaining, admission
        resolved = resolve()
        if resolved is None:
            return None
        _, _, source, final = resolved
        held = read_held()
        sources = collision_sources(source, relatives, held)
        if (held is not claim or sources is None or claim.original not in sources
                or not collision_sources_match(source, final, sources, held)):
            return None
        return frozenset(sources - {claim.original}), None

    @property
    def claimed_paths(self) -> tuple[str, ...] | None:
        return self.paths.claimed if self.paths is not None else None


@dataclass(frozen=True)
class RetiredRetryCollision:
    claim: CollisionClaim
    authority: RootProofAuthority
    required_sources: frozenset[str]
    claimed_paths: tuple[str, ...]
    merge_receipt: MergedDirectorySync | None = None
    merge_fallback: bool = False

    @property
    def merged_root(self) -> bool:
        target = self.authority.target
        return self.merge_receipt is not None and self.merge_receipt.source == \
            os.path.abspath(os.path.join(target.staging_root, target.name))

    def proof_is_current(
        self, scanner: ScannerProcess, builder: ModelBuilder, selected_scan_current: Callable[[], bool],
    ) -> bool:
        target = self.authority.target
        receipt = self.merge_receipt
        if receipt is None:
            return selected_scan_current() and builder.has_verified_staging_collision_remote_identity(
                target.file_id, claimed_paths=self.claimed_paths, retired_original=True,
            )
        selected = target.selected_scan
        snapshot = scanner.root_scan_authority_snapshot(target.pair_id)
        try:
            return (selected is not None and snapshot is not None and snapshot[0] == selected[0]
                    and receipt.is_current() and collision_claim.retired_collision_is_current(self.claim))
        except OSError:
            return False


class RetainCollisionClaim(Enum):
    FALLBACK = None
    PROOF_UNAVAILABLE = RetryMoveFailure.coverage("collision_native_proof_unavailable")


RetryCollisionDecision = RetiredRetryCollision | RetryMoveFailure | RetainCollisionClaim


class RetryRootInvalidations(Protocol):
    def begin_final_move_local_root_invalidation(self, root: str, pair_id: str, generation: int) -> int | None: ...

    def finish_final_move_local_root_invalidation(self, root: str, pair_id: str, token: int, mutated: bool) -> None: ...


@dataclass(slots=True, kw_only=True)
class RetryCollisionSettlement(CollisionTerminalFence):
    """Translate native facts and transfer the one pending Retry Move command."""

    command: Command | None
    retired: RetiredRetryCollision
    admission: RetryCollisionAdmission | None = None
    scan_deadline: float | None = None
    merge_sync: MergedDirectorySync | None = None
    empty_merge: EmptyDirectoryMerge | None = None
    empty_merge_floor: int | None = None

    IO_FAILURE = RetryMoveFailure("Final move failed", 500)
    SCAN_UNAVAILABLE = RetryMoveFailure.coverage("selected_scan_unreconciled")
    SUPERSEDED = RetryMoveFailure.coverage("claim_changed")
    RETRY_LATER = RetryMoveFailure(_TEMPORARILY_UNAVAILABLE)

    @classmethod
    def launch(
            cls, command: Command, scanner: ScannerProcess, claim: CollisionClaim,
            sources: tuple[frozenset[str], RetryCollisionAdmission | None], claimed: tuple[str, ...],
            current_target: Callable[[], RootProofTarget | None], tracker: _MoveMutationTracker,
            reserve: Callable[[str, RootProofAuthority], object | None],
            release: Callable[[str, object], None], invalidations: RetryRootInvalidations,
            start: Callable[[CollisionClaim, RetryCollisionSettlement], bool],
    ) -> bool | RetryMoveFailure:
        with scanner.root_scan_admission_lock:
            target = current_target()
            if target is None or target.selected_scan is None:
                return cls.SCAN_UNAVAILABLE
            authority = RootProofAuthority(target, command.retry_move_census_deadline)
            if reserve(target.file_id, authority) is None:
                return False
            try:
                invalidation = invalidations.begin_final_move_local_root_invalidation(
                    target.name, target.pair_id, target.selected_scan[1],
                )
            except Exception:
                release(target.file_id, authority)
                raise
        if invalidation is None:
            release(target.file_id, authority)
            return False
        remaining, admission = sources
        scope = cls(root=target.name, pair_id=target.pair_id, scanner=scanner, invalidation=invalidation,
                    tracker=tracker, command=command, retired=RetiredRetryCollision(claim, authority, remaining, claimed),
                    admission=admission)
        accepted = False
        try:
            accepted = start(claim, scope)
            return accepted
        finally:
            if not accepted:
                try:
                    invalidations.finish_final_move_local_root_invalidation(target.name, target.pair_id, invalidation, False)
                finally:
                    release(target.file_id, authority)

    def cancel_for_ingress(self, commands: Iterable[Command], refreshing: bool = False) -> None:
        authority = self.retired.authority
        if authority.target.selected_scan is not None and (refreshing or any(
                cmd.action is not Command.Action.RETRY_MOVE and authority.target.overlaps(cmd.filename)
                for cmd in commands)):
            authority.invalidated.set()

    def scan_is_current(self, floor: int | None) -> bool:
        selected = self.retired.authority.target.selected_scan
        if selected is None or floor is None:
            return False
        snapshot = self.scanner.root_scan_authority_snapshot(self.pair_id)
        return snapshot is not None and snapshot[0] == selected[0] and snapshot[2] <= floor

    def authorize(
            self, settlement: PendingSettlement, current_scanner: ScannerProcess, collisions: CollisionWork,
            target_current: Callable[[], bool], *, removing: bool,
    ) -> bool:
        authority = self.retired.authority
        return (authority.target.selected_scan is not None and not settlement.cancelled.is_set()
                and (removing or time.monotonic() < authority.deadline) and current_scanner is self.scanner
                and target_current() and collisions.current(settlement))

    def permit_removal(self, settlement: PendingSettlement, commands: Iterable[Command], refreshing: bool) -> bool:
        self.cancel_for_ingress(commands, refreshing)
        return not settlement.cancelled.is_set() and self.scan_is_current(self.empty_merge_floor)

    def proof_refusal(
            self, settlement: PendingSettlement, mounts: Callable[[], MountRoots],
            current: Callable[[], bool],
    ) -> CollisionSettlement | None:
        target = self.retired.authority.target
        try:
            disjoint = retry_root_layout_is_disjoint(
                target.name, target.staging_root, target.final_root, target.peer_roots, mounts(),
            )
        except (OSError, ValueError):
            disjoint = False
        if not disjoint:
            return collision_claim.CollisionSettlement("fallback")
        admission = self.admission
        if admission is not None:
            witness = admission.inspect_retry_collision_admission(settlement.claim)
            if witness is None or not current() or not witness.is_current(admission.paths):
                return collision_claim.CollisionSettlement("proof_refused")
        return None

    def after_comparison(self, result: CollisionSettlement, superseded: bool) -> RetryCollisionDecision | None:
        if superseded:
            return self.SUPERSEDED
        match result.disposition:
            case "fallback":
                return RetainCollisionClaim.FALLBACK
            case "proof_refused":
                return RetainCollisionClaim.PROOF_UNAVAILABLE
            case "equal" if self.command is not None:
                return None
            case "terminal":
                return self.IO_FAILURE
        return self.RETRY_LATER

    def after_verification(self, *, superseded: bool, confirmed: bool, now: float) -> RetryCollisionDecision | None:
        if superseded:
            return self.SUPERSEDED
        if self.merge_sync is not None:
            if self.command is None:
                return self.RETRY_LATER
            return replace(self.retired, merge_receipt=self.merge_sync, merge_fallback=False) if confirmed else self.IO_FAILURE
        if confirmed:
            return self.retired
        if self.scan_deadline is not None and now >= self.scan_deadline:
            return self.SCAN_UNAVAILABLE
        return None

    def take_command(self, decision: RetryCollisionDecision | None = None) -> Command | None:
        command, self.command = self.command, None
        if command is not None and decision is not None:
            command.retry_collision_result = decision
        return command


@dataclass(frozen=True)
class RetryMoveCollisionEvidence:
    selected_scan: bool
    refusal: str | None
    active_file_ids: set[str]
    statuses: list[TransferStatus] | None
    poll_pending: bool
    status_healthy: bool
    status_expired: bool
    idle_authoritative: bool
    async_poll: bool
    lifecycle: tuple[int, int]
    publication_epoch: int
    status_witness: object


    @classmethod
    def capture(
            cls, file: ModelFile, collision: RetryMoveCollision, guard: str | None, builder: ModelBuilder,
            *, reconciled: bool, selected: bool, legacy_healthy: bool, read_local_proof: Callable[[], bool],
            observe_claim: Callable[[str], Mapping[str, object]], owners: Iterable[str],
            status: LftpStatusState, poll_pending: bool, backend_healthy: bool, async_poll: bool,
            lifecycle: tuple[int, int], publication_epoch: int, stopped: Callable[[], bool],
    ) -> RetryMoveCollisionEvidence:
        terminalizable = builder.get_terminalizable_staging_collision_file_ids()
        verify = getattr(builder, "has_verified_staging_collision_remote_identity", None)
        paths = collision.claimed_paths
        verified = callable(verify) and (
            verify(file.file_id, claimed_paths=paths) is True if paths is not None else
            file.file_id in terminalizable and verify(file.file_id) is True
        )
        held = paths is not None and collision.owned_claim is collision.prior_claim
        selected_scan = (not reconciled and file.path_pair_id is not None and (held or selected)
                         and verified and read_local_proof())
        if selected_scan and held and guard is None:
            subject = hashlib.sha256(file.file_id.encode("utf-8")).hexdigest()
            selected_scan = observe_claim(subject)["state"] == "equal"
        statuses = status.rows
        active = set(owners)
        active.update(row.file_id for row in statuses or () if getattr(row, "state", None) in (
            TransferStatus.State.QUEUED, TransferStatus.State.RUNNING,
        ))
        refusal = None
        if not reconciled and not selected_scan:
            refusal = "selected_scan_unreconciled"
        elif file.path_pair_id is None and not legacy_healthy:
            refusal = "legacy_scan_unhealthy"
        elif not verified:
            refusal = "collision_identity_unverified"
        elif file.file_id in active:
            refusal = "target_work_active"
        elif stopped():
            refusal = "target_stopped"
        expires = status.expires_at
        return cls(selected_scan, refusal, active, statuses, poll_pending, backend_healthy and not status.retry_active,
                   not isinstance(expires, datetime) or datetime.now() > expires, status.idle_authoritative is True,
                   async_poll, lifecycle, publication_epoch, status.latest)


@dataclass(frozen=True)
class RetryMoveAdmissionSnapshot:
    covered: bool = False
    stopped_root: bool = False
    target: RootProofTarget | None = None
    inspection_deadline: float = 0.0


@dataclass(frozen=True)
class RetryRootPaths:
    stage: str | None
    final: str
    remote: str
    config: str | None
    peers: Iterable[str | None]

    def bind(
            self, file: ModelFile, lifecycle: tuple[int, int], remote: SystemFile,
            token: object, stopped: bool, scan: tuple[str, int] | None,
    ) -> RootProofTarget:
        assert self.stage and file.path_pair_id is not None
        return RootProofTarget(
            file.file_id, file.name, self.stage, self.final, self.config, file.path_pair_id, self.remote,
            tuple(self.peers), retry_root_logical_scopes(file.name, self.stage, self.final), remote, token,
            lifecycle, stopped, scan,
        )


@dataclass(frozen=True)
class RetryRootAdmission:
    command: Command
    file: ModelFile
    stopped_markers: AbstractSet[str]
    downloaded_markers: AbstractSet[str]
    remote_reconciled: bool
    refreshing: bool
    reserved_copy: object | None

    def capture(
            self, builder: ModelBuilder, *, paths: Callable[[], RetryRootPaths | None],
            local_proof: Callable[[], tuple[SystemFile, str, int] | None], remote_token: Callable[[], object],
            lifecycle: Callable[[], tuple[int, int]], overlap: Callable[[tuple[str, ...]], bool],
            inspection_seconds: float,
    ) -> RetryMoveAdmissionSnapshot:
        command, file = self.command, self.file
        pair_id = file.path_pair_id
        root = pair_id is not None and file.is_dir and file.full_path == file.name
        stopped = root and has_persist_marker(self.stopped_markers, file.name, pair_id)
        stopped_root = (stopped and command.retry_move_guard is None
                        and has_persist_marker(self.downloaded_markers, file.name, pair_id))
        receipt, copy = command.retry_root_result, command.retry_move_copy
        coverage = builder.has_complete_local_coverage
        if not stopped_root and receipt is None and coverage(file.file_id):
            return RetryMoveAdmissionSnapshot(covered=True)

        refused = RetryMoveAdmissionSnapshot(stopped_root=stopped_root)
        if (pair_id is None or not root or stopped != stopped_root or not self.remote_reconciled or self.refreshing
                or (copy is not None and self.reserved_copy is not copy)
                or (receipt is not None and (receipt[1] is None or receipt[0].invalidated.is_set()))):
            return refused
        geometry = paths()
        if geometry is None or not geometry.stage or not geometry.final:
            return refused
        selected = None
        if not stopped_root:
            proof = local_proof()
            if proof is None:
                return refused
            _, session, generation = proof
            if not coverage(
                    file.file_id, local_scan_session=session, local_scan_generation=generation,
                    reconciled_remote_path_pair_ids={pair_id},
                    local_scan_scope_tokens={pair_id: (session, generation, generation)},
            ):
                return refused
            selected = session, generation
        deadline = min(command.retry_move_census_deadline, time.monotonic() + inspection_seconds)
        remote = builder.get_remote_source_root(file.file_id)
        token = remote_token()
        if remote is None or not remote.is_dir or remote.name != file.name or token is None:
            return refused
        target = geometry.bind(file, lifecycle(), remote, token, stopped, selected)
        staged = (stopped_root and receipt is not None and receipt[1] is not None
                  and receipt[1].kind in (RootProofKind.STAGED, RootProofKind.UNPROVEN_STORAGE_LAYOUT))
        covered = staged and coverage(file.file_id)
        # Re-read competing ownership after coverage has finished.
        if (copy is None or not copy.retirement_admitted) and overlap(target.logical_scopes):
            return refused
        return RetryMoveAdmissionSnapshot(covered, stopped_root, target, deadline)


@dataclass(frozen=True)
class _GuardedStatusPoll:
    claim: CollisionClaim
    comparison: Future
    incarnation: str
    due: datetime
    deadline: float


@dataclass(frozen=True)
class RetryMoveOperations:
    observe_claim: Callable[[str], Mapping[str, object]]
    has_failed_move: Callable[[ModelFile], bool]
    inspect_collision: Callable[[ModelFile, bool], RetryMoveCollision]
    collision_evidence: Callable[[ModelFile, RetryMoveCollision, str | None], RetryMoveCollisionEvidence]
    complete_membership: Callable[[list[TransferStatus] | None], bool]
    idle_for_collision: Callable[[ModelFile], bool]
    explain_refusal: Callable[[ModelFile, RetryMoveCollisionEvidence, RetryMoveCensus | None], dict[str, object]]
    request_poll: Callable[[datetime], None]
    target_snapshot: Callable[[Command, ModelFile], RetryMoveAdmissionSnapshot]
    inspect_root: Callable[[RootProofAuthority], Callable[[], RootProof | None]]
    mounts: Callable[[], MountRoots]
    root_scope_current: Callable[[ModelFile, tuple[int, int]], bool]
    reserve_selected_scan: Callable[[ModelFile, tuple[str, int] | None], tuple[bool, object | None]]
    bind_copy: Callable[[Command, RootProofAuthority, str, str], ManualRetryMove[Command] | None]
    reserve: Callable[[str, RootProofAuthority | ManualRetryMove[Command] | None], object | None]
    release: Callable[[str, object], None]
    settle_collision: Callable[[Command, ModelFile, RetryMoveCollision], bool | RetryMoveFailure]
    place: Callable[
        [ModelFile, bool, ManualRetryMove[Command] | None,
         RetiredRetryCollision | None, Command | None],
        MoveFromStagingResult,
    ]
    publish_completion: Callable[[ModelFile, PlacementCompletion], None]
    claim_adopted: Callable[[Command, CollisionClaim], None]


class RetryMoveCoordinator:
    """Keep admission, native proof waiters and command settlement together."""

    def __init__(self, wake: Callable[[], None], logger: Logger, operations: RetryMoveOperations,
                 collisions: CollisionWork) -> None:
        self._operations = operations
        self._collisions = collisions
        self.incarnation = secrets.token_hex(16)
        self._logger = logger
        self._proofs: CompletedRootRetries[Command] = CompletedRootRetries(wake, logger)
        self.census_owner: Command | None = None
        self._held_claim: CollisionClaim | None = None
        self._guarded_poll: _GuardedStatusPoll | None = None

    def held_claim(self) -> CollisionClaim | None:
        claim = self._held_claim
        return claim if self._collisions.claim is claim else None

    def observe_claim(self, subject: str, work_lock: ObservedLock | None) -> dict[str, object]:
        return observe_retry_claim(subject, self.incarnation, self._collisions, work_lock, self.held_claim)

    def completed_claim(self, file_id: str) -> CollisionClaim | None:
        claim = self._collisions.completed_claim(file_id)
        return claim if claim is self._held_claim else None

    def retain_claim(self, claim: CollisionClaim) -> bool:
        if self._collisions.claim is not claim:
            return False
        self._held_claim = claim
        return True

    def forget_claim(self, claim: CollisionClaim) -> None:
        if self._held_claim is claim:
            self._held_claim = None
            self._guarded_poll = None

    def adopt_claim(self, command: Command, claim: CollisionClaim) -> None:
        if self.retain_claim(claim):
            self._operations.claim_adopted(command, claim)

    def _hold_collision(self, command: Command, file: ModelFile, prior: CollisionClaim | None) -> bool:
        if self._collisions.retain_retry_continuation(command, prior):
            return True
        claim = self._collisions.claim
        if claim is not None and claim is not prior and (claim.pair_id, claim.file_id) == (file.path_pair_id, file.file_id):
            self.adopt_claim(command, claim)
        return False

    def arm_guarded_poll(
            self, claim: CollisionClaim, comparison: Future | None, incarnation: str,
            expires_at: datetime | None, retry_seconds: float,
    ) -> None:
        self._guarded_poll = None
        if comparison is None or expires_at is None or claim.file_id is None:
            return
        seconds_left = (expires_at - datetime.now()).total_seconds()
        if seconds_left > 0:
            self._guarded_poll = _GuardedStatusPoll(
                claim, comparison, incarnation, expires_at - timedelta(seconds=retry_seconds),
                time.monotonic() + seconds_left + retry_seconds,
            )

    def pending_poll_delay(self, now: datetime, now_monotonic: float) -> float | None:
        poll = self._guarded_poll
        return None if poll is None else max(0.0, min((poll.due - now).total_seconds(), poll.deadline - now_monotonic))

    def has_guarded_poll(self) -> bool:
        return self._guarded_poll is not None

    def take_guarded_poll(self, now: datetime, incarnation: str, retry_seconds: float) -> bool:
        """Wake a status refresh only. Retry admission still requires physical evidence."""
        poll = self._guarded_poll
        if poll is None:
            return False
        if time.monotonic() >= poll.deadline or incarnation != poll.incarnation:
            self._guarded_poll = None
            return False
        if now < poll.due:
            return False
        owner = self._collisions
        if not owner.lock.acquire(False):
            self._guarded_poll = replace(poll, due=now + timedelta(seconds=retry_seconds))
            return False
        try:
            self._guarded_poll = None
            if (poll.claim is not self.held_claim()
                    or poll.comparison is not owner.comparison or owner.settlement is not None
                    or (owner.cancelled is not None and owner.cancelled.is_set())):
                return False
            # This runs inside the model update. Never inspect a sidecar or wait
            # for a worker just to decide whether to refresh the backend census.
            return not poll.comparison.done() or poll.comparison.result()[0] == "equal"
        except Exception:
            return False
        finally:
            owner.lock.release()

    def continuations(
            self, attempts: Iterable[ManualRetryMove[Command]], census_current: Callable[[str, str], bool],
            take_copy_ready: Callable[[str, str], bool], *, status_pending: bool,
    ) -> Iterable[Command]:
        for command, authority, proof in self._proofs.ready(status_pending=status_pending):
            command.retry_root_result = (authority, proof)
            yield command
        for attempt in attempts:
            authority = attempt.authority
            target = authority.target
            pending = attempt.pending_final_verification
            if attempt.publishing:
                continue
            if attempt.retirement_admitted:
                # The grant already proved membership, and overlapping
                # mutation stays fenced until this receipt is harvested.
                if pending is not None and pending.future.done():
                    yield attempt.command
                continue
            if attempt.continuation_is_current():
                if not census_current(target.pair_id, target.name):
                    continue
                if attempt.pending_final_verification is not None:
                    if not attempt.pending_final_verification.future.done():
                        continue
                    attempt.resume_unpublished_copy()
                elif attempt.native_placement is not None and not attempt.copy_started:
                    if not attempt.native_placement.directory_preparation_ready():
                        continue
                else:
                    attempt.copy_ready |= take_copy_ready(target.pair_id, target.file_id)
                    if not attempt.copy_ready:
                        if attempt.copy_started and not attempt.owns_copy():
                            authority.invalidated.set()
                        elif not attempt.copy_lane_idle():
                            continue
            yield attempt.command

    def dequeued(self, command: Command, census_current: Callable[[str, str], bool]) -> bool:
        attempt = command.retry_move_copy
        if attempt is None and command.retry_root_result is not None:
            authority, _ = command.retry_root_result
            self._operations.release(authority.target.file_id, authority)
        if (attempt is not None and not attempt.retirement_admitted and attempt.continuation_is_current() and
                not census_current(attempt.authority.target.pair_id, attempt.authority.target.name)):
            # A disjoint command earlier in the drain may have invalidated membership.
            return False
        if self.census_owner is command:
            self.census_owner = None
        return True

    def finish(self, command: Command) -> None:
        attempt = command.retry_move_copy
        if attempt is not None:
            command.retry_move_copy = None
            try:
                attempt.finish_prepared_copy()
            finally:
                self._operations.release(attempt.authority.target.file_id, attempt)

    def reject(self, command: Command) -> None:
        retired = command.retry_collision_result
        if isinstance(retired, RetiredRetryCollision):
            command.retry_collision_result = None
            self._operations.release(retired.authority.target.file_id, retired.authority)
        self.finish(command)

    def close(self, attempts: Iterable[ManualRetryMove[Command]]) -> list[Command]:
        interrupted = []
        for command, authority in self._proofs.close():
            self._operations.release(authority.target.file_id, authority)
            interrupted.append(command)
        for attempt in attempts:
            try:
                self.finish(attempt.command)
            except Exception:
                with suppress(Exception):
                    self._logger.exception("Could not finish private Retry Move cleanup during shutdown")
            interrupted.append(attempt.command)
        return interrupted

    def close_collision_requests(self, inbox: Queue[Command]) -> list[Command]:
        commands, authority = self._collisions.cancel_retry_work()
        releases = [authority] if authority is not None else []
        with inbox.mutex:
            remaining = []
            for command in inbox.queue:
                receipt = command.retry_collision_result
                if receipt is None:
                    remaining.append(command)
                    continue
                command.retry_collision_result = None
                commands.append(command)
                if isinstance(receipt, RetiredRetryCollision):
                    releases.append(receipt.authority)
            if len(remaining) != len(inbox.queue):
                inbox.queue.clear()
                inbox.queue.extend(remaining)
        for authority in releases:
            self._operations.release(authority.target.file_id, authority)
        return commands

    def _guard_current(self, file: ModelFile, guard: str) -> bool:
        subject = hashlib.sha256(file.file_id.encode("utf-8")).hexdigest()
        observed = self._operations.observe_claim(subject)
        incarnation, state, token = (observed[key] for key in ("incarnation", "state", "claim_token"))
        if not isinstance(incarnation, str):
            return False
        if state == "absent":
            token = "initial"
        elif state != "equal" or not isinstance(token, str):
            return False
        return guard == f"{incarnation}:{subject}:{token}"

    def _collision_admission(
            self, command: Command, file: ModelFile, collision: RetryMoveCollision,
            deferred: list[Command],
    ) -> _PlacementAdmission | RetryMoveFailure | None:
        operations = self._operations
        renewal = command.retry_move_census
        initial = command.retry_move_guard is not None and collision.prior_claim is None
        evidence = operations.collision_evidence(file, collision, command.retry_move_guard)
        if renewal is not None and (
                renewal.lifecycle != evidence.lifecycle or renewal.publication_epoch != evidence.publication_epoch):
            return RetryMoveFailure.coverage("renewal_superseded")
        now = datetime.now()
        census_refusal = None
        if not evidence.status_healthy:
            census_refusal = "native_poll_unhealthy"
        elif evidence.status_expired:
            census_refusal = "native_census_expired"
        elif command.retry_move_guard is not None or renewal is not None or evidence.selected_scan:
            if evidence.poll_pending:
                census_refusal = "native_poll_pending"
            elif not operations.complete_membership(evidence.statuses):
                census_refusal = "native_membership_incomplete"
            elif any(status.state in (TransferStatus.State.QUEUED, TransferStatus.State.RUNNING)
                     for status in evidence.statuses or []):
                census_refusal = "native_membership_active"
            elif evidence.selected_scan and evidence.statuses:
                census_refusal = "native_membership_nonempty"
        cached_idle = evidence.status_expired and not evidence.poll_pending and isinstance(evidence.statuses, list) and \
            not evidence.statuses and evidence.idle_authoritative
        owned_named_claim = file.path_pair_id is not None and collision.prior_claim is not None and \
            collision.owned_claim is collision.prior_claim and collision.claimed_paths is not None
        current_census = (evidence.status_expired or evidence.poll_pending) and (
            command.retry_move_guard is not None or owned_named_claim or
            (file.path_pair_id is not None and collision.prior_claim is None)
        )
        renewal_due = (cached_idle or current_census) and evidence.async_poll and \
            time.monotonic() < command.retry_move_census_deadline
        requires_idle = renewal is not None or initial or renewal_due or evidence.selected_scan
        claim_can_renew = requires_idle and (collision.prior_claim is None or (
            collision.owned_claim is collision.prior_claim and
            (command.retry_move_guard is not None or owned_named_claim)
        ))
        idle = (
            requires_idle and
            evidence.refusal is None and (claim_can_renew or evidence.selected_scan) and not evidence.active_file_ids and
            evidence.status_healthy and operations.idle_for_collision(file)
        )
        if renewal is not None:
            if idle and evidence.statuses is renewal.previous_statuses:
                return self._defer_census(command, deferred)
            authorized = idle and census_refusal is None and not evidence.statuses
        else:
            if idle and renewal_due and claim_can_renew:
                command.retry_move_census = RetryMoveCensus(
                    file.file_id, evidence.lifecycle, evidence.publication_epoch,
                    evidence.statuses, collision.prior_claim, evidence.status_witness,
                )
                operations.request_poll(now)
                return self._defer_census(command, deferred)
            authorized = evidence.refusal is None and census_refusal is None and (
                not (initial or evidence.selected_scan) or idle
            )
        if authorized:
            return _PlacementAdmission.CURRENT_SCAN if evidence.selected_scan else _PlacementAdmission.ORDINARY
        if evidence.refusal is not None:
            return RetryMoveFailure.coverage(evidence.refusal)
        try:
            authority = operations.explain_refusal(file, evidence, renewal)
            authority.update({
                "cached_idle_renewal": cached_idle,
                "current_census_renewal": current_census,
                "renewal_due": renewal_due,
                "claim_can_renew": claim_can_renew,
                "eligible_to_renew": idle,
                "async_lftp_owner": evidence.async_poll,
                "status_healthy": evidence.status_healthy,
                "status_expired": evidence.status_expired,
            })
        except Exception:
            authority = {"available": False}
        return RetryMoveFailure.coverage(census_refusal or "competing_work", authority)

    def _defer_census(self, command: Command, deferred: list[Command]) -> None:
        self.census_owner = command
        deferred.append(command)

    def _root_admission(
            self, command: Command, file: ModelFile, snapshot: RetryMoveAdmissionSnapshot,
    ) -> _PlacementAdmission | RetryMoveFailure | None:
        stopped_root = snapshot.stopped_root
        if not stopped_root and command.retry_root_result is None and snapshot.covered:
            return _PlacementAdmission.ORDINARY
        target, receipt = snapshot.target, command.retry_root_result
        if target is not None:
            if receipt is None:
                if self._request_proof(command, target, snapshot.inspection_deadline):
                    return None
            else:
                proof = self._consume_proof(command, file, target, *receipt)
                if proof is RootProofKind.FINAL_ONLY:
                    return _PlacementAdmission.ALREADY_FINAL if stopped_root else _PlacementAdmission.CURRENT_SCAN
                if stopped_root and proof is RootProofKind.STAGED and snapshot.covered:
                    return _PlacementAdmission.ORDINARY
        return RetryMoveFailure.coverage("finalized_root_unproven" if stopped_root else "local_coverage_incomplete")

    def _request_proof(
            self, command: Command, target: RootProofTarget, deadline: float,
    ) -> bool:
        if time.monotonic() >= deadline:
            return False
        authority = RootProofAuthority(target, deadline)
        if self._operations.reserve(target.file_id, authority) is None:
            return False
        inspect = self._operations.inspect_root(authority)
        read_mounts = self._operations.mounts

        def verify_disjoint_root() -> RootProof | None:
            if not retry_root_layout_is_disjoint(
                    target.name, target.staging_root, target.final_root, target.peer_roots, read_mounts()):
                return RootProof(RootProofKind.UNPROVEN_STORAGE_LAYOUT, ())
            return inspect()

        if self._proofs.submit(command, authority, verify_disjoint_root):
            return True
        self._operations.release(target.file_id, authority)
        return False

    def _consume_proof(
            self, command: Command, file: ModelFile, target: RootProofTarget,
            authority: RootProofAuthority, proof: RootProof | None,
    ) -> RootProofKind | None:
        if proof is None or authority.invalidated.is_set():
            return None
        copy = command.retry_move_copy
        admission_current = (lambda: time.monotonic() < authority.deadline) if copy is None else copy.admission_is_current
        original = authority.target
        if (not admission_current() or target != original or not original.remote_is_current(
                target.remote, target.remote_token, allow_successor=copy is not None and copy.copy_started)):
            return None
        if proof.kind is RootProofKind.UNPROVEN_STORAGE_LAYOUT:
            # A layout with possible aliases retains its in-drain inspection.
            try:
                proof = self._operations.inspect_root(authority)()
            except (OSError, ValueError, TypeError):
                return None
        if proof is not None and proof.is_current() and admission_current() and \
                self._operations.root_scope_current(file, original.lifecycle):
            return proof.kind
        return None

    def dispatch(self, command: Command, file: ModelFile, deferred: list[Command], record: CommandRecorder) -> None:
        def fail(failure: RetryMoveFailure) -> None:
            self.reject(command)
            CommandReply(failure.message, failure.status).reject_dispatch(
                command, file, self._logger, record, reason=failure.reason, authority=failure.authority,
            )

        if self.run(command, file, deferred, fail):
            CommandReply().publish_dispatch(command, file, record)

    def run(
            self, command: Command, file: ModelFile, deferred: list[Command],
            fail: Callable[[RetryMoveFailure], None],
    ) -> bool:
        # A deferred command leaves its callback with the associated owner.
        manual = command.retry_move_copy
        if manual is not None and (manual.unpublished_copy_conflicted() or manual.retirement_failed()):
            fail(RetryMoveFailure("Final move failed", 500))
            self.finish(command)
            return False
        retired = command.retry_collision_result
        command.retry_collision_result = None
        if isinstance(retired, RetainCollisionClaim):
            command.retry_collision_fallback = retired is RetainCollisionClaim.FALLBACK
            retired = retired.value
        if isinstance(retired, RetryMoveFailure):
            fail(retired)
            return False
        if retired is not None:
            return self._place(
                command, file, RetryMoveCollision(retired.claim, None, None, False, True),
                _PlacementAdmission.ORDINARY, None, fail, retired=retired,
            )
        gate = self._check_initial_admission(command, file)
        if isinstance(gate, RetryMoveFailure):
            fail(gate)
            return False
        selected_scan = None
        if gate.unresolved:
            admission = self._collision_admission(command, file, gate, deferred)
        else:
            snapshot = self._operations.target_snapshot(command, file)
            admission = self._root_admission(command, file, snapshot)
            if snapshot.target is not None:
                selected_scan = snapshot.target.selected_scan
        if isinstance(admission, RetryMoveFailure):
            fail(admission)
        return isinstance(admission, _PlacementAdmission) and \
            self._place(command, file, gate, admission, selected_scan, fail)

    def _check_initial_admission(
            self, command: Command, file: ModelFile,
    ) -> RetryMoveCollision | RetryMoveFailure:
        operations = self._operations
        if self.census_owner is not None:
            return RetryMoveFailure(_TEMPORARILY_UNAVAILABLE, reason="renewal_pending")
        if command.retry_move_guard is not None and not self._guard_current(file, command.retry_move_guard):
            return RetryMoveFailure("Retry Move comparison changed", reason="claim_changed")
        if not operations.has_failed_move(file):
            return RetryMoveFailure("Final move is not failed for this file", reason="terminal_state_unavailable")
        collision = operations.inspect_collision(file, command.retry_collision_fallback)
        if collision.conflicts:
            return RetryMoveFailure.coverage("claim_conflict")
        copy = command.retry_move_copy
        if copy is not None and copy.pending_final_verification is not None:
            if not copy.continuation_is_current():
                return RetryMoveFailure.coverage("publication_superseded")
            if collision.owned_claim is not None:
                return RetryMoveFailure.coverage("claim_changed")
            # This exact reservation has already published Final by no-replace.
            # The root admission below proves that binding again before retirement.
            return RetryMoveCollision(None, None, None, False, False)
        expired = time.monotonic() >= command.retry_move_census_deadline
        if command.retry_move_guard is not None and collision.prior_claim is None:
            if not collision.unresolved or expired:
                return RetryMoveFailure.coverage("initial_expired" if collision.unresolved else "collision_missing")
        renewal = command.retry_move_census
        if renewal is not None and (
                not collision.unresolved or renewal.comparison_claim is not collision.prior_claim or
                (collision.prior_claim is not None and collision.owned_claim is not collision.prior_claim) or
                renewal.file_id != file.file_id or expired):
            return RetryMoveFailure.coverage("renewal_superseded")
        if collision.unresolved and command.retry_root_result is not None:
            return RetryMoveFailure.coverage("claim_changed")
        return collision

    def _place(
            self, command: Command, file: ModelFile, collision: RetryMoveCollision,
            admission: _PlacementAdmission, selected_scan: tuple[str, int] | None,
            fail: Callable[[RetryMoveFailure], None],
            *, retired: RetiredRetryCollision | None = None,
    ) -> bool:
        operations = self._operations
        manual = command.retry_move_copy
        finalized = admission is _PlacementAdmission.ALREADY_FINAL
        if retired is None and collision.owned_claim is not None and not command.retry_collision_fallback:
            settlement = operations.settle_collision(command, file, collision)
            if isinstance(settlement, RetryMoveFailure):
                fail(settlement)
                return False
            if settlement:
                return False
        if retired is not None:
            reservation = retired.authority
        elif manual is not None:
            reservation = manual
        elif admission is _PlacementAdmission.CURRENT_SCAN:
            current, reservation = operations.reserve_selected_scan(file, selected_scan)
            if not current:
                fail(RetryMoveFailure.coverage("selected_scan_unreconciled"))
                return False
        else:
            if not finalized and not collision.unresolved:
                manual = self._prepare_copy(command)
            reservation = operations.reserve(file.file_id, manual)
            if reservation is not None:
                command.retry_move_copy = manual
        if reservation is None:
            fail(RetryMoveFailure("Move retry is already active", reason="move_already_owned"))
            return False
        pending = False
        if manual is not None:
            manual.waiting_for_copy = False
        try:
            first_claim = command if retired is None and collision.prior_claim is None and \
                not command.retry_collision_fallback else None
            result = MoveFromStagingResult.ALREADY_COMPLETED if finalized else \
                operations.place(file, collision.unresolved, manual, retired, first_claim)
            outcome = PlacementOutcome.resolve(result)
            if outcome.settled:
                operations.publish_completion(file, PlacementCompletion.retry(published=outcome.published, already_final=finalized))
                return True
            if outcome is PlacementOutcome.DEFER:
                if manual is not None and manual.directory_settlement_pending:
                    # The native journal owner has the reply and the path fence.
                    return False
                pending = manual is not None and manual.waiting_for_copy and manual.continuation_is_current()
                if pending:
                    return False
                if collision.unresolved and self._hold_collision(command, file, collision.prior_claim):
                    pending = retired is not None
                    return False
                fail(RetryMoveFailure(_TEMPORARILY_UNAVAILABLE))
            else:
                fail(RetryMoveFailure("Final move failed", 500))
            return False
        finally:
            if not pending:
                if manual is None:
                    operations.release(file.file_id, reservation)
                elif command.retry_move_copy is manual:
                    self.finish(command)

    def _prepare_copy(self, command: Command) -> ManualRetryMove[Command] | None:
        if command.retry_root_result is None:
            return None
        authority, proof = command.retry_root_result
        if proof is None or proof.kind is not RootProofKind.STAGED:
            return None
        (final, final_info), (staging, _), *_ = proof.boundaries
        # The private lane's recovery ticket belongs to a canonical parent.
        if final_info is not None or any(os.path.realpath(path) != path for path in (staging, final)):
            return None
        return self._operations.bind_copy(command, authority, staging, final)
