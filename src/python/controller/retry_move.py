"""Admission and settlement for the manual Retry Move command."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from concurrent.futures import Future
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from enum import Enum
import hashlib
import os
import time
from typing import TYPE_CHECKING

from lftp import LftpJobStatus
from model import ModelFile
from system import SystemFile

from .retry_root_proof import CompletedRootRetries, RootProof, RootProofAuthority, RootProofKind, RootProofPaths
from .storage_geometry import MountRoots, retry_root_layout_is_disjoint, retry_root_logical_scopes

if TYPE_CHECKING:
    from logging import Logger
    from .controller import Controller, _ManualRetryMove


_COVERAGE_REQUIRED = "Final move requires current collision-free coverage"
_TEMPORARILY_UNAVAILABLE = "Move retry is temporarily unavailable"


class MoveFromStagingResult(Enum):
    COMPLETED = 0
    ALREADY_COMPLETED = 1
    DEFERRED = 2
    FAILED = 3
    NO_MOVE_APPLICABLE = 4
    CONFLICT = 5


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
    previous_statuses: list[LftpJobStatus] | None
    comparison_claim: tuple | None
    previous_status_witness: object


@dataclass(frozen=True)
class RetryMoveCollision:
    prior_claim: tuple | None
    owned_claim: tuple | None
    claimed_paths: tuple[str, ...] | None
    conflicts: bool
    unresolved: bool


@dataclass(frozen=True)
class RetryMoveCollisionEvidence:
    held_scan: bool
    refusal: str | None
    active_file_ids: set[str]
    statuses: list[LftpJobStatus] | None
    poll_pending: bool
    status_healthy: bool
    status_expired: bool
    idle_authoritative: bool
    async_poll: bool
    lifecycle: tuple[int, int]
    publication_epoch: int
    status_witness: object


@dataclass(frozen=True)
class RetryMoveRootEvidence:
    paths: RootProofPaths
    pair_id: str
    remote_path: str
    peer_roots: tuple[str | None, ...]
    remote: SystemFile | None
    remote_token: object
    lifecycle: tuple[int, int]
    explicitly_stopped: bool


@dataclass(frozen=True)
class RetryMoveRootOperations:
    capture: Callable[[ModelFile], RetryMoveRootEvidence | None]
    admission_seconds: Callable[[], float]
    inspect: Callable[[RootProofAuthority], Callable[[], RootProof | None]]
    mounts: Callable[[], MountRoots]
    has_live_owner: Callable[[ModelFile, tuple[str, ...], _ManualRetryMove | None], bool]
    owns_copy: Callable[[str, _ManualRetryMove], bool]
    scope_current: Callable[[ModelFile, tuple[int, int]], bool]


@dataclass(frozen=True)
class _GuardedStatusPoll:
    claim: tuple
    comparison: Future
    incarnation: str
    due: datetime
    deadline: float


@dataclass(frozen=True)
class RetryMoveOperations:
    observe_claim: Callable[[str], Mapping[str, object]]
    has_failed_move: Callable[[ModelFile], bool]
    inspect_collision: Callable[[ModelFile], RetryMoveCollision]
    collision_evidence: Callable[[ModelFile, RetryMoveCollision, str | None], RetryMoveCollisionEvidence]
    complete_membership: Callable[[list[LftpJobStatus] | None], bool]
    idle_for_collision: Callable[[ModelFile], bool]
    explain_refusal: Callable[[ModelFile, RetryMoveCollisionEvidence, RetryMoveCensus | None], dict[str, object]]
    request_poll: Callable[[datetime], None]
    target_epoch: Callable[[ModelFile], tuple[int, int]]
    publication_epoch: Callable[[], int]
    stopped_completed_root: Callable[[ModelFile], bool]
    complete_coverage: Callable[[str], bool]
    selected_scan: Callable[[ModelFile], tuple[str, int] | None]
    reserve_selected_scan: Callable[[ModelFile], tuple[bool, object | None]]
    bind_copy: Callable[[Controller.Command, RootProofAuthority, str, str], _ManualRetryMove | None]
    reserve: Callable[[str, RootProofAuthority | _ManualRetryMove | None], object | None]
    release: Callable[[str, object], None]
    place: Callable[[ModelFile, bool, _ManualRetryMove | None], MoveFromStagingResult]
    publish_completion: Callable[[ModelFile, MoveFromStagingResult, bool], None]
    defer_collision: Callable[[Controller.Command, ModelFile, tuple | None], None]


class RetryMoveCoordinator:
    """Keep admission, native proof waiters and command settlement together."""

    def __init__(
            self, wake: Callable[[], None], logger: Logger,
            operations: RetryMoveOperations, roots: RetryMoveRootOperations,
    ) -> None:
        self._operations = operations
        self._roots = roots
        self._proofs: CompletedRootRetries[Controller.Command] = CompletedRootRetries(wake, logger)
        self.census_owner: Controller.Command | None = None
        self.collision_claim: tuple | None = None
        self._guarded_poll: _GuardedStatusPoll | None = None

    def arm_guarded_poll(
            self, claim: tuple, comparison: Future | None, incarnation: str,
            expires_at: datetime | None, retry_seconds: float,
    ) -> None:
        self._guarded_poll = None
        if comparison is None or expires_at is None:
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

    def take_guarded_poll(
            self, now: datetime, claim: tuple | None, comparison: Future | None, incarnation: str,
            cancelled: bool, retry_seconds: float, observe_state: Callable[[str], object],
    ) -> bool:
        poll = self._guarded_poll
        if poll is None:
            return False
        if (time.monotonic() >= poll.deadline or incarnation != poll.incarnation or
                poll.claim is not self.collision_claim or poll.claim is not claim or
                poll.comparison is not comparison or poll.comparison.cancelled() or cancelled):
            self._guarded_poll = None
            return False
        if now < poll.due:
            return False
        subject = hashlib.sha256(poll.claim[6].encode("utf-8")).hexdigest()
        state = observe_state(subject)
        if state == "busy":
            self._guarded_poll = replace(poll, due=now + timedelta(seconds=retry_seconds))
            return False
        self._guarded_poll = None
        return state in ("pending", "equal")

    def continuations(
            self, attempts: Iterable[_ManualRetryMove], census_current: Callable[[str], bool],
            take_copy_ready: Callable[[str, str], bool],
    ) -> Iterable[Controller.Command]:
        for command, authority, proof in self._proofs.ready():
            command.retry_root_result = (authority, proof)
            yield command
        for attempt in attempts:
            authority = attempt.authority
            if attempt.continuation_is_current():
                if not census_current(authority.pair_id):
                    continue
                attempt.copy_ready |= take_copy_ready(authority.pair_id, authority.paths.file_id)
                if not attempt.copy_ready:
                    if attempt.copy_started and not attempt.owns_copy():
                        authority.invalidated.set()
                    elif not attempt.copy_lane_idle():
                        continue
            yield attempt.command

    def dequeued(self, command: Controller.Command, census_current: Callable[[str], bool]) -> bool:
        attempt = command.retry_move_copy
        if attempt is None and command.retry_root_result is not None:
            authority, _ = command.retry_root_result
            self._operations.release(authority.paths.file_id, authority)
        if attempt is not None and attempt.continuation_is_current() and not census_current(attempt.authority.pair_id):
            # A disjoint command earlier in the drain may have invalidated membership.
            return False
        if self.census_owner is command:
            self.census_owner = None
        return True

    def finish(self, command: Controller.Command) -> None:
        attempt = command.retry_move_copy
        if attempt is not None:
            command.retry_move_copy = None
            attempt.finish_prepared_copy()
            self._operations.release(attempt.authority.paths.file_id, attempt)

    def close(self, attempts: Iterable[_ManualRetryMove]) -> list[Controller.Command]:
        interrupted = []
        for command, authority in self._proofs.close():
            self._operations.release(authority.paths.file_id, authority)
            interrupted.append(command)
        for attempt in attempts:
            self.finish(attempt.command)
            interrupted.append(attempt.command)
        return interrupted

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
            self, command: Controller.Command, file: ModelFile, collision: RetryMoveCollision,
            deferred: list[Controller.Command],
    ) -> _PlacementAdmission | RetryMoveFailure | None:
        operations = self._operations
        renewal = command.retry_move_census
        initial = command.retry_move_guard is not None and collision.prior_claim is None
        evidence = operations.collision_evidence(file, collision, command.retry_move_guard)
        now = datetime.now()
        census_refusal = None
        if not evidence.status_healthy:
            census_refusal = "native_poll_unhealthy"
        elif evidence.status_expired:
            census_refusal = "native_census_expired"
        elif command.retry_move_guard is not None or renewal is not None or evidence.held_scan:
            if evidence.poll_pending:
                census_refusal = "native_poll_pending"
            elif not operations.complete_membership(evidence.statuses):
                census_refusal = "native_membership_incomplete"
            elif any(status.state in (LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING)
                     for status in evidence.statuses or []):
                census_refusal = "native_membership_active"
            elif evidence.held_scan and evidence.statuses:
                census_refusal = "native_membership_nonempty"
        cached_idle = evidence.status_expired and not evidence.poll_pending and isinstance(evidence.statuses, list) and \
            not evidence.statuses and evidence.idle_authoritative
        current_census = (evidence.status_expired or evidence.poll_pending) and (
            command.retry_move_guard is not None or (file.path_pair_id is not None and collision.prior_claim is None)
        )
        renewal_due = (cached_idle or current_census) and evidence.async_poll and \
            time.monotonic() < command.retry_move_census_deadline
        requires_idle = renewal is not None or initial or renewal_due or evidence.held_scan
        claim_can_renew = requires_idle and (collision.prior_claim is None or (
            command.retry_move_guard is not None and collision.owned_claim is collision.prior_claim
        ))
        idle = (
            requires_idle and
            evidence.refusal is None and (claim_can_renew or evidence.held_scan) and not evidence.active_file_ids and
            evidence.status_healthy and operations.idle_for_collision(file)
        )
        if renewal is not None:
            if idle and evidence.statuses is renewal.previous_statuses:
                self._defer_census(command, deferred)
                return None
            authorized = idle and census_refusal is None and not evidence.statuses
        else:
            if idle and renewal_due and claim_can_renew:
                command.retry_move_census = RetryMoveCensus(
                    file.file_id, evidence.lifecycle, evidence.publication_epoch,
                    evidence.statuses, collision.prior_claim, evidence.status_witness,
                )
                operations.request_poll(now)
                self._defer_census(command, deferred)
                return None
            authorized = evidence.refusal is None and census_refusal is None and (
                not (initial or evidence.held_scan) or idle
            )
        if authorized:
            return _PlacementAdmission.CURRENT_SCAN if evidence.held_scan else _PlacementAdmission.ORDINARY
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

    def _defer_census(self, command: Controller.Command, deferred: list[Controller.Command]) -> None:
        self.census_owner = command
        deferred.append(command)

    def _root_admission(
            self, command: Controller.Command, file: ModelFile,
    ) -> _PlacementAdmission | RetryMoveFailure | None:
        operations = self._operations
        stopped_root = command.retry_move_guard is None and operations.stopped_completed_root(file)
        if not stopped_root and command.retry_root_result is None and operations.complete_coverage(file.file_id):
            return _PlacementAdmission.ORDINARY
        selected_scan = None if stopped_root else operations.selected_scan(file)
        if stopped_root or selected_scan is not None:
            if command.retry_root_result is None and self._request_proof(command, file, selected_scan):
                return None
            proof = self._consume_proof(command, file, selected_scan)
            if proof is RootProofKind.FINAL_ONLY:
                # The selected-scan route calls the publisher to adopt the
                # already placed folder, as in ordinary Retry Move.
                return _PlacementAdmission.ALREADY_FINAL if stopped_root else _PlacementAdmission.CURRENT_SCAN
            if stopped_root and proof is RootProofKind.STAGED and operations.complete_coverage(file.file_id):
                return _PlacementAdmission.ORDINARY
        return RetryMoveFailure.coverage("finalized_root_unproven" if stopped_root else "local_coverage_incomplete")

    def _request_proof(
            self, command: Controller.Command, file: ModelFile, selected_scan: tuple[str, int] | None,
    ) -> bool:
        deadline = min(command.retry_move_census_deadline, time.monotonic() + self._roots.admission_seconds())
        evidence = self._roots.capture(file)
        if evidence is None or time.monotonic() >= deadline:
            return False
        paths = evidence.paths
        scopes = retry_root_logical_scopes(paths.name, paths.staging_root, paths.final_root)
        remote = evidence.remote
        if remote is None or not remote.is_dir or remote.name != paths.name or evidence.remote_token is None or \
                self._roots.has_live_owner(file, scopes, None):
            return False
        authority = RootProofAuthority(
            paths, evidence.pair_id, evidence.remote_path, evidence.peer_roots, scopes, remote,
            evidence.remote_token, evidence.lifecycle, selected_scan is None, selected_scan, deadline,
        )
        if self._operations.reserve(paths.file_id, authority) is None:
            return False
        inspect = self._roots.inspect(authority)
        read_mounts = self._roots.mounts

        def verify_disjoint_root() -> RootProof | None:
            if not retry_root_layout_is_disjoint(
                    paths.name, paths.staging_root, paths.final_root, authority.peer_roots, read_mounts()):
                return RootProof(RootProofKind.UNPROVEN_STORAGE_LAYOUT, ())
            return inspect()

        if self._proofs.submit(command, authority, verify_disjoint_root):
            return True
        self._operations.release(paths.file_id, authority)
        return False

    def _consume_proof(
            self, command: Controller.Command, file: ModelFile, selected_scan: tuple[str, int] | None,
    ) -> RootProofKind | None:
        if command.retry_root_result is None:
            return None
        authority, proof = command.retry_root_result
        if proof is None or authority.invalidated.is_set():
            return None
        copy = command.retry_move_copy
        admission_current = (lambda: time.monotonic() < authority.deadline) if copy is None else copy.admission_is_current
        if not admission_current() or (copy is not None and not self._roots.owns_copy(file.file_id, copy)):
            return None
        evidence = self._roots.capture(file)
        if evidence is None or evidence.paths != authority.paths or evidence.peer_roots != authority.peer_roots or \
                evidence.remote_path != authority.remote_path or authority.selected_scan != selected_scan or \
                evidence.explicitly_stopped != authority.explicitly_stopped or evidence.lifecycle != authority.lifecycle or \
                not self._remote_source_current(authority, evidence, copy) or \
                self._roots.has_live_owner(file, authority.logical_scopes, copy):
            return None
        if proof.kind is RootProofKind.UNPROVEN_STORAGE_LAYOUT:
            # A layout with possible aliases retains its in-drain inspection.
            try:
                proof = self._roots.inspect(authority)()
            except (OSError, ValueError, TypeError):
                return None
        if proof is not None and proof.is_current() and admission_current() and \
                self._roots.scope_current(file, authority.lifecycle):
            return proof.kind
        return None

    @staticmethod
    def _remote_source_current(
            authority: RootProofAuthority, evidence: RetryMoveRootEvidence, copy: _ManualRetryMove | None,
    ) -> bool:
        source, token = evidence.remote, evidence.remote_token
        if source is authority.remote and token == authority.remote_token:
            return True
        initial = authority.remote_token
        # A newer scan in the same session may adopt an identical selected
        # tree while an admitted copy runs. The native proof bounded this tree.
        return (copy is not None and copy.copy_started and isinstance(source, SystemFile) and
                isinstance(initial, tuple) and len(initial) == 2 and isinstance(token, tuple) and len(token) == 2 and
                token[0] == initial[0] and type(token[1]) is int and type(initial[1]) is int and
                token[1] >= initial[1] and source == authority.remote)

    def run(
            self, command: Controller.Command, file: ModelFile, deferred: list[Controller.Command],
            fail: Callable[[RetryMoveFailure], None],
    ) -> bool:
        # A deferred command leaves its callback with the associated owner.
        gate = self._check_initial_admission(command, file)
        if isinstance(gate, RetryMoveFailure):
            fail(gate)
            return False
        admission = self._collision_admission(command, file, gate, deferred) if gate.unresolved else \
            self._root_admission(command, file)
        if isinstance(admission, RetryMoveFailure):
            fail(admission)
        return isinstance(admission, _PlacementAdmission) and self._place(command, file, gate, admission, fail)

    def _check_initial_admission(
            self, command: Controller.Command, file: ModelFile,
    ) -> RetryMoveCollision | RetryMoveFailure:
        operations = self._operations
        if self.census_owner is not None:
            return RetryMoveFailure(_TEMPORARILY_UNAVAILABLE, reason="renewal_pending")
        if command.retry_move_guard is not None and not self._guard_current(file, command.retry_move_guard):
            return RetryMoveFailure("Retry Move comparison changed", reason="claim_changed")
        if not operations.has_failed_move(file):
            return RetryMoveFailure("Final move is not failed for this file", reason="terminal_state_unavailable")
        collision = operations.inspect_collision(file)
        if collision.conflicts:
            return RetryMoveFailure.coverage("claim_conflict")
        expired = time.monotonic() >= command.retry_move_census_deadline
        if command.retry_move_guard is not None and collision.prior_claim is None:
            if not collision.unresolved or expired:
                return RetryMoveFailure.coverage("initial_expired" if collision.unresolved else "collision_missing")
        renewal = command.retry_move_census
        if renewal is not None and (
                not collision.unresolved or renewal.comparison_claim is not collision.prior_claim or
                (collision.prior_claim is not None and collision.owned_claim is not collision.prior_claim) or
                renewal.file_id != file.file_id or renewal.lifecycle != operations.target_epoch(file) or
                renewal.publication_epoch != operations.publication_epoch() or expired):
            return RetryMoveFailure.coverage("renewal_superseded")
        if collision.unresolved and command.retry_root_result is not None:
            return RetryMoveFailure.coverage("claim_changed")
        return collision

    def _place(
            self, command: Controller.Command, file: ModelFile, collision: RetryMoveCollision,
            admission: _PlacementAdmission, fail: Callable[[RetryMoveFailure], None],
    ) -> bool:
        operations = self._operations
        manual = command.retry_move_copy
        finalized = admission is _PlacementAdmission.ALREADY_FINAL
        if manual is not None:
            reservation = manual
        elif admission is _PlacementAdmission.CURRENT_SCAN:
            current, reservation = operations.reserve_selected_scan(file)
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
            result = MoveFromStagingResult.ALREADY_COMPLETED if finalized else \
                operations.place(file, collision.unresolved, manual)
            if result in (MoveFromStagingResult.COMPLETED, MoveFromStagingResult.ALREADY_COMPLETED):
                operations.publish_completion(file, result, finalized)
                return True
            if result is MoveFromStagingResult.DEFERRED:
                pending = manual is not None and manual.waiting_for_copy and manual.continuation_is_current()
                if pending:
                    return False
                if collision.unresolved:
                    operations.defer_collision(command, file, collision.prior_claim)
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

    def _prepare_copy(self, command: Controller.Command) -> _ManualRetryMove | None:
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
