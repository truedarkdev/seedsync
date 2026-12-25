"""Own the exact source proof and physical handoff of manual Retry Move."""

from __future__ import annotations

import os
from collections.abc import Mapping
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime
from functools import partial
from itertools import chain
from typing import TYPE_CHECKING, Callable, Optional, Protocol

from model import ModelError, ModelFile

from . import child_placement, collision_claim, placement_publication, retirement_journal
from .collision_work import CollisionPreparation, RetryFirstClaim
from .persist_keys import has_persist_marker
from .placement_boundary import ManualRetryMove
from .placement_commands import PlacementCommandScope, ScopedOwnerOverlap
from .placement_completion import MoveFromStagingResult, PlacementCompletion, PlacementHistory, PlacementOperation
from .placement_observation import _MoveMutationTracker
from .queue_collision import CollisionLeafTrace
from .retry_move import (
    RetiredRetryCollision, RetryCollisionSettlement,
    RetryMoveAdmissionSnapshot, RetryMoveCollision, RetryMoveCollisionEvidence,
    RetryMoveFailure, RetryRootAdmission, RetryRootPaths,
)
from .retry_root_proof import RootProof, RootProofAuthority, RetryRootSelection, RootProofTarget, inspect_completed_root
from .scan import ScannerProcess
from .scan.authority import read_scan_token
from .scan.scanner_process import force_scan_with_caller
from .storage_geometry import safe_local_candidate

if TYPE_CHECKING:
    from logging import Logger
    from queue import Queue

    from common import PathPair
    from model import Model
    from system import SystemFile

    from .child_resume import ChildResumeOwner
    from .collision_claim import CollisionClaim
    from .collision_work import CollisionWork
    from .command import Command
    from .command_cleanup import CommandProcesses
    from .command_completion import CommandCompletions, CompletionCustody
    from .controller_persist import ControllerPersist
    from .lftp_operation_owner import LftpOperationOwner
    from .lftp_status_intake import LftpStatusState
    from .model_builder import ModelBuilder
    from .model_updater import ModelUpdater
    from .move_reservations import MoveReservations
    from .move_copy_ownership import MoveCopyOwnership
    from .pair_work import PairWork
    from .path_pair_refresh import PathPairRefreshRequests
    from .placement_boundary import PlacementControls, PlacementFence
    from .placement_paths import PlacementPaths
    from .queue_dispatch_registry import QueueDispatchRegistry
    from .queue_retry import DeferredQueueOwner
    from .retry_move import RetryMoveCoordinator
    from .root_move_retries import RootMoveRetries
    from .scan.access import ScanAccess


class ReadBusy(Protocol):
    def __call__(self, path_pair_id: str | None, ignored_move_file_id: str | None = None, *,
                 ignored_move_attempt: ManualRetryMove | None = None,
                 publication_controls: PlacementControls | None = None,
                 pending_completion_scope: str | None = None) -> set[str]: ...


@dataclass(frozen=True)
class RetryScanEvidence:
    local: ScannerProcess | None
    remote_ready: set[str | None]
    tokens: Mapping[str, Mapping[str | None, tuple[str, int]]]
    downloading: list[tuple[str, str | None, str | None]]
    extracting: list[tuple[str, str | None, str | None]]
    publication_epoch: int
    legacy_local: bool
    legacy_remote: bool
    backend: object
    coverage: ScanAccess | None = None

    def remote(self, pair: str | None, path: str) -> tuple[bool, tuple[str, int] | None]:
        tokens = self.tokens.get("remote", {})
        if self.coverage is None or pair in self.remote_ready:
            return pair in self.remote_ready, tokens.get(pair)
        token = self.coverage.remote_receipt(pair, path, tokens)
        return token is not None, token


@dataclass(frozen=True)
class RetryPlacementEffects:
    busy_ids: ReadBusy
    local_proof: Callable[[ModelFile], tuple[SystemFile, str, int] | None]
    has_local_proof: Callable[[ModelFile], bool]
    reconciled: Callable[[str | None], bool]
    resolve_paths: Callable[..., tuple[str, str, str, str] | None]
    fence: Callable[[PlacementCommandScope], PlacementFence]
    decide: Callable[[Callable[[PlacementControls], bool], bool], bool]
    collision_paths: Callable[[str], tuple[str, ...] | None]
    prepare_claim: Callable[[CollisionPreparation, str, str], bool]
    settle_collision: Callable[[CollisionClaim, RetryCollisionSettlement], bool]
    move_from_staging: Callable[..., MoveFromStagingResult]
    scan_is_current: Callable[[ModelFile, RootProofTarget, ScannerProcess], bool]
    record_completion: Callable[[ModelFile], None]
    asynchronous: Callable[[], bool]
    observe_claim: Callable[[str], Mapping[str, object]]


@dataclass(frozen=True)
class RetryMoveExecution:
    persist: ControllerPersist
    model: Model
    builder: ModelBuilder
    collisions: CollisionWork
    reservations: MoveReservations
    children: ChildResumeOwner
    intents: DeferredQueueOwner
    pending: QueueDispatchRegistry
    ingress: Queue[Command]
    processes: CommandProcesses
    work: PairWork
    lftp: LftpOperationOwner
    status: LftpStatusState
    coordinator: RetryMoveCoordinator
    invalidations: ModelUpdater
    root_retries: RootMoveRetries
    scans: Callable[[], RetryScanEvidence]
    paths: Callable[[], PlacementPaths]
    refresh: PathPairRefreshRequests
    epochs: Mapping[str, int]
    copies: MoveCopyOwnership | None
    completions: CommandCompletions
    custody: CompletionCustody
    logger: Logger
    effects: RetryPlacementEffects
    failure_limit: int
    inspection_seconds: float
    max_entries: int
    max_depth: int

    def is_stopped(self, name: str, pair_id: str | None) -> bool:
        return has_persist_marker(self.persist.stopped_file_names, name, pair_id)

    def lifecycle(self, file: ModelFile) -> tuple[int, int]:
        return self.refresh.generation, self.epochs.get(file.file_id, 0)

    def has_live_owner(
            self, file: ModelFile, names: tuple[str, ...],
            ignored_move_attempt: Optional[ManualRetryMove[Command]] = None,
            publication_controls: Optional[PlacementControls] = None,
    ) -> bool:
        if not self.custody.census_current():
            return True

        overlaps = ScopedOwnerOverlap(file.path_pair_id, names)
        busy = self.effects.busy_ids(
            file.path_pair_id, file.file_id, ignored_move_attempt=ignored_move_attempt,
            publication_controls=publication_controls,
        )
        busy.update(self.intents)
        busy.update(self.children)
        if any(map(overlaps, busy)):
            return True
        return any(file_id is None or overlaps(file_id) for file_id in self.lftp.non_status_file_ids())

    def root_paths(self, pair_id: str | None) -> RetryRootPaths | None:
        paths = self.paths()
        pair = paths.pairs.get(pair_id)
        if pair is None or not pair.enabled:
            return None
        return RetryRootPaths(
            paths.stage(pair_id), pair.local_path, pair.remote_path, paths.config,
            (path for key, peer in paths.pairs.items() if key != pair_id and peer.enabled
             for path in (paths.stage(key), peer.local_path)),
        )

    def capture_admission(self, command: Command, file: ModelFile) -> RetryMoveAdmissionSnapshot:
        pair_id = file.path_pair_id
        scans = self.scans()
        if scans.coverage is not None and scans.coverage.blocked(file):
            return RetryMoveAdmissionSnapshot()
        ready, token = scans.remote(pair_id, file.full_path)
        return RetryRootAdmission(
            command, file, self.persist.stopped_file_names, self.persist.downloaded_file_names,
            ready, self.refresh.requested,
            self.reservations.entries.get(file.file_id),
        ).capture(
            self.builder, paths=partial(self.root_paths, pair_id),
            local_proof=partial(self.effects.local_proof, file),
            remote_token=lambda: token,
            lifecycle=partial(self.lifecycle, file),
            overlap=lambda scopes: self.has_live_owner(file, scopes, command.retry_move_copy),
            inspection_seconds=self.inspection_seconds,
        )

    def inspect_root(self, authority: RootProofAuthority) -> Callable[[], Optional[RootProof]]:
        return partial(
            inspect_completed_root, authority.target, authority.deadline,
            max_entries=self.max_entries, max_depth=self.max_depth,
            safe_candidate=safe_local_candidate,
            journal_path=retirement_journal.marker_path,
            contains_mount=placement_publication.has_linux_mountpoint_at_or_below,
            open_parent=child_placement.open_parent,
        )

    def bind_copy(
            self, command: Command, authority: RootProofAuthority, staging: str, final: str,
    ) -> Optional[ManualRetryMove[Command]]:
        target = authority.target
        attempt = self.copies.root_attempt(target.pair_id, target.file_id) if self.copies is not None else None
        if attempt is None:
            return None

        def finish_invalidation(root: str, token: int, mutated: bool) -> None:
            updater = self.invalidations
            finish = getattr(updater, "finish_final_move_local_root_invalidation", None)
            if callable(finish):
                finish(root, target.pair_id, token, mutated)

        def capture_copy_permit(retiring: bool) -> placement_publication.CopyPublicationPermit:
            remote = self.builder.get_remote_source_root(target.file_id)
            _, token = self.scans().remote(target.pair_id, target.name)
            receipt = command.retry_root_result
            return partial(self.publish_prepared_copy, move, remote, token, receipt, retiring)

        scope = PlacementCommandScope.retry(target.name, target.pair_id, target.logical_scopes)
        move = ManualRetryMove(self.effects.fence(scope), command, authority, attempt, (staging, final),
                                finish_invalidation, capture_copy_permit)
        return move

    def publish_prepared_copy(
            self, move: ManualRetryMove[Command], remote: Optional[SystemFile], token: object,
            receipt: Optional[tuple[RootProofAuthority, Optional[RootProof]]], retiring: bool,
            operation: Callable[[], None],
    ) -> bool:
        target = move.authority.target
        if receipt is None or receipt[1] is None:
            return False
        proof = receipt[1]
        verified = move.verify_retirement_source() if retiring else None
        if retiring and verified is None:
            return False

        def claim(controls: PlacementControls) -> bool:
            if len(self.ingress.queue) > 64 or move.committing:
                return False
            paths, scan = self.paths(), self.scans()
            pair = paths.pairs.get(target.pair_id)
            if (not getattr(pair, "enabled", False) or paths.stage(target.pair_id) != target.staging_root
                    or pair.local_path != target.final_root or pair.remote_path != target.remote_path
                    or paths.config != target.config_path
                    or scan.remote(target.pair_id, target.name) != (True, token)
                    or self.reservations.entries.get(target.file_id) is not move
                    or not (move.prepared_retirement_is_current(controls, verified) if retiring else
                            move.native_completion_is_current(controls))
                    or move.command.retry_root_result is not receipt
                    or remote is None or self.builder.get_remote_source_root(target.file_id) is not remote):
                return False
            try:
                file = self.model.get_file(target.file_id)
            except ModelError:
                return False
            if file is None or self.has_live_owner(file, target.logical_scopes, move, controls):
                return False
            if retiring:
                # The retirement callback only records durable-work admission.
                operation()
            else:
                move.publishing = True
            return True

        if not self.effects.decide(claim, False):
            return False
        if retiring:
            return True
        try:
            # The worker owns this exact move through the no-replace rename.
            # Disjoint commands and updates can proceed during storage I/O.
            if not proof.is_current() or not move.continuation_is_current():
                return False
            operation()
            return True
        finally:
            move.publishing = False

    def has_failure(self, file: ModelFile) -> bool:
        return (file.state == ModelFile.State.MOVE_FAILED and
                self.persist.move_failure_counts.get(file.file_id, 0) >= self.failure_limit)

    def reserve_scan(
            self, file: ModelFile, selected_scan: Optional[tuple[str, int]],
    ) -> tuple[bool, Optional[object]]:
        scanner = self.scans().local
        lock = getattr(scanner, "root_scan_admission_lock", None)
        if not callable(getattr(lock, "__enter__", None)):
            return False, None
        # Move ownership is bound to the current scan. Native mutation uses its own fences.
        with lock:
            if selected_scan is None:
                # The guarded collision route retains its established current-scan gate.
                scan_current = self.effects.has_local_proof(file)
            else:
                proof = self.effects.local_proof(file)
                scan_current = proof is not None and proof[1:] == selected_scan
            if not scan_current:
                return False, None
            return True, self.reservations.reserve(file.file_id)

    def census_current(self, pair_id: str, name: str) -> bool:
        return self.scans().remote(pair_id, name)[0] and self.custody.census_current()

    def inspect_collision(self, file: ModelFile, fallback: bool) -> RetryMoveCollision:
        return RetryMoveCollision.inspect(
            file, self.collisions.claim, self.coordinator.completed_claim(file.file_id),
            fallback=fallback, native_scanner=isinstance(self.scans().local, ScannerProcess),
            model=self.builder, read_pair=partial(self.paths().pairs.get, file.path_pair_id),
            read_stage=partial(self.paths().stage, file.path_pair_id),
            resolve=partial(self.effects.resolve_paths, file.full_path, file.path_pair_id, exact_placement=True),
            comparing=partial(self.collisions.active_at, file.full_path, file.path_pair_id, self.effects.resolve_paths),
        )

    def collision_evidence(
            self, file: ModelFile, collision: RetryMoveCollision, guard: Optional[str],
    ) -> RetryMoveCollisionEvidence:
        intents = self.intents
        scans = self.scans()
        owners = chain(
            (ModelFile.build_file_id(name, pair) for name, pair, _ in
             chain(scans.downloading, scans.extracting)),
            (proc.file_id for proc in self.processes if isinstance(getattr(proc, "file_id", None), str)),
            self.work.owners(file.file_id), self.pending, intents if isinstance(intents, Mapping) else (),
        )
        # A partial traversal can authorize a selected root. It cannot
        # discharge the census and reservation checks for a held claim.
        reconciled = self.effects.reconciled(file.path_pair_id)
        selected = (not reconciled and collision.prior_claim is None and scans.coverage is not None
                    and scans.coverage.ready(file))
        return RetryMoveCollisionEvidence.capture(
            file, collision, guard, self.builder, reconciled=reconciled, selected=selected,
            legacy_healthy=scans.legacy_local and scans.legacy_remote,
            read_local_proof=partial(self.effects.has_local_proof, file),
            observe_claim=self.effects.observe_claim, owners=owners, status=self.status,
            poll_pending=self.lftp.status_future is not None,
            backend_healthy=getattr(scans.backend, "last_status_poll_healthy", False) is True,
            async_poll=self.effects.asynchronous(), lifecycle=self.lifecycle(file),
            publication_epoch=scans.publication_epoch,
            stopped=partial(self.is_stopped, file.full_path, file.path_pair_id),
        )

    def collision_idle(self, file: ModelFile) -> bool:
        return not self.effects.busy_ids(
            file.path_pair_id, file.file_id,
            pending_completion_scope=file.full_path if file.path_pair_id is not None else None,
        ) and not any(operation.action != "status" for operation in self.lftp.operations())

    def request_poll(self, now: datetime) -> None:
        self.status.next_poll_at = now

    def collision_target(
            self, file: ModelFile, scanner: ScannerProcess, pair: PathPair, staging: str,
    ) -> RootProofTarget | None:
        pair_id = file.path_pair_id
        remote = self.builder.get_remote_source_root(file.file_id)
        token = read_scan_token(self.scans().remote(pair_id, file.full_path)[1])
        snapshot = scanner.root_scan_authority_snapshot(pair_id)
        if remote is None or token is None or snapshot is None or (
                not self.effects.reconciled(pair_id) and not self.effects.has_local_proof(file)):
            return None
        paths = RetryRootPaths(
            staging, pair.local_path, pair.remote_path, self.paths().config,
            (path for key, other in self.paths().pairs.items() if key != pair_id and getattr(other, "enabled", False)
             for path in (self.paths().stage(key), other.local_path)),
        )
        return paths.bind(file, self.lifecycle(file), remote, token, False, snapshot[:2])

    def first_claim(self, command: Command, file: ModelFile) -> RetryFirstClaim | None:
        pair_id = file.path_pair_id
        scanner = self.scans().local
        if not file.is_dir or file.full_path != file.name or pair_id is None or not isinstance(scanner, ScannerProcess) or \
                self.refresh.requested:
            return None
        pair, staging = self.paths().pairs.get(pair_id), self.paths().stage(pair_id)
        if not getattr(pair, "enabled", False) or not staging or not pair.local_path:
            return None
        with scanner.root_scan_admission_lock:
            target = self.collision_target(file, scanner, pair, staging)
        return RetryFirstClaim(
            command, target, scanner, self.status.rows, self.scans().publication_epoch,
        ) if target is not None else None

    def prepare_first_claim(
            self, intent: RetryFirstClaim, source: str, final: str,
            source_stat: os.stat_result, final_stat: os.stat_result,
            *, merge_roots: tuple[str, str] | None = None,
    ) -> bool:
        target = intent.target
        owner = CollisionPreparation(
            intent, target.name, source, final,
            collision_claim.regular_signature(source_stat), collision_claim.regular_signature(final_stat),
            self.collisions.epoch, 0, target.remote_token,
            None, _MoveMutationTracker(target.file_id), CollisionLeafTrace(gate="claim"),
            merge_roots=merge_roots,
        )
        return self.effects.prepare_claim(owner, target.staging_root, target.final_root)

    def start_terminal(
            self, command: Command, file: ModelFile, collision: RetryMoveCollision,
    ) -> bool | RetryMoveFailure:
        claim, pair_id = collision.owned_claim, file.path_pair_id
        scanner = self.scans().local
        if claim is None or pair_id is None or file.full_path != file.name or not isinstance(scanner, ScannerProcess) or \
                self.refresh.requested:
            return False
        pair = self.paths().pairs.get(pair_id)
        staging = self.paths().stage(pair_id)
        if not getattr(pair, "enabled", False) or not staging or not pair.local_path:
            return False
        sources = collision.prepare_terminal_sources(
            claim, self.effects.collision_paths(file.file_id),
            partial(self.effects.resolve_paths, file.name, pair_id, exact_placement=True),
            partial(self.coordinator.completed_claim, file.file_id),
        )
        if sources is None or isinstance(sources, RetryMoveFailure):
            return sources if sources is not None else False
        return RetryCollisionSettlement.launch(
            command, scanner, claim, sources, collision.claimed_paths or ("",),
            partial(self.collision_target, file, scanner, pair, staging),
            _MoveMutationTracker(file.file_id), lambda file_id, authority: self.reservations.reserve(file_id, root_proof=authority),
            self.reservations.release, self.invalidations, self.effects.settle_collision,
        )

    def place(
            self, file: ModelFile, collision: bool, manual: Optional[ManualRetryMove[Command]],
            retired: RetiredRetryCollision | None = None,
            first_claim: Command | None = None,
    ) -> MoveFromStagingResult:
        if retired is not None:
            if not self.retired_is_current(file, retired):
                return MoveFromStagingResult.DEFERRED
            if retired.merged_root:
                return MoveFromStagingResult.COMPLETED
            return self.effects.move_from_staging(
                file.full_path, file.path_pair_id, require_collision_proof=True, retired_collision=retired,
            )
        if collision:
            scope = self.first_claim(first_claim, file) if first_claim is not None else None
            if scope is not None:
                return self.effects.move_from_staging(
                    file.full_path, file.path_pair_id, require_collision_proof=True, retry_first_claim=scope,
                )
            return self.effects.move_from_staging(file.full_path, file.path_pair_id, require_collision_proof=True)
        if manual is not None:
            return self.effects.move_from_staging(file.full_path, file.path_pair_id, automatic_move_boundary=manual)
        return self.effects.move_from_staging(file.full_path, file.path_pair_id)

    def retired_is_current(self, file: ModelFile, retired: RetiredRetryCollision) -> bool:
        authority = retired.authority
        target = authority.target
        scanner = self.scans().local
        with self.reservations.lock:
            owns_target = self.reservations.entries.get(target.file_id) is authority
        if not owns_target or authority.invalidated.is_set() or not isinstance(scanner, ScannerProcess) or \
                not self.target_is_current(file, target):
            return False
        return retired.proof_is_current(
            scanner, self.builder, partial(self.effects.scan_is_current, file, target, scanner),
        )

    def target_is_current(self, file: ModelFile, target: RootProofTarget) -> bool:
        pair = self.paths().pairs.get(file.path_pair_id)
        ready, token = self.scans().remote(target.pair_id, target.name)
        return target.admits_collision(RetryRootSelection(
            file, (self.paths().stage(target.pair_id), pair.local_path, pair.remote_path) if getattr(pair, "enabled", False) else None,
            self.builder.get_remote_source_root(file.file_id),
            read_scan_token(token),
            self.lifecycle(file), self.has_failure(file),
            self.is_stopped(file.full_path, target.pair_id),
            ready, self.refresh.requested,
        ))

    def adopt_claim(self, command: Command, claim: CollisionClaim) -> None:
        if command.retry_move_guard is not None:
            self.coordinator.arm_guarded_poll(
                claim, self.collisions.comparison, self.coordinator.incarnation,
                self.status.expires_at, self.status.retry_seconds,
            )
        if claim.pair_id is not None:
            try:
                force_scan_with_caller(self.scans().local, claim.pair_id, caller="manual_move_retry")
            except Exception:
                with suppress(Exception):
                    self.logger.warning("Unable to schedule the local scan for a held Retry Move claim")

    def publish_completion(self, file: ModelFile, completion: PlacementCompletion) -> None:
        self.completions.clear_retry(file.file_id)
        if completion.history is PlacementHistory.RECORD:
            self.effects.record_completion(file)
        PlacementOperation(self.persist, file.file_id).commit(completion.marker)
        self.completions.publish_placement(file, completion)
