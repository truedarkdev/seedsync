# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Deliver a single child with independent reservation and result handling."""

from __future__ import annotations

from dataclasses import dataclass
from functools import partial
from typing import Callable, Optional

from common.completion_trace import CompletionTrace
from model import ModelFile

from . import child_placement
from .child_placement_retries import ChildPlacementRetries
from .child_resume import (
    ChildResume,
    ChildResumeOwner,
)
from .controller_persist import ControllerPersist
from .model_builder import ModelBuilder
from .move_copy_ownership import MoveCopyOwnership
from .native_child_placement import (
    NativeChildRecovery,
    NativeChildScope,
)
from .placement_commands import (
    PlacementCommandScope,
)
from .placement_boundary import PlacementFence
from .placement_paths import PlacementPaths
from .placement_completion import MoveFromStagingResult, PlacementOperation, PlacementOutcome
from .scan import (
    ScannerProcess,
)


@dataclass(frozen=True)
class ChildDelivery:
    """Select and revalidate a single scanned leaf before publication."""

    recovery: NativeChildRecovery
    copies: MoveCopyOwnership | None
    retries: ChildPlacementRetries
    builder: ModelBuilder
    stopped: Callable
    source_proof: Callable
    resume: Callable
    reserve: Callable
    release: Callable
    paths: Callable[[], PlacementPaths]
    fence: Callable[..., PlacementFence]
    local_state: Callable
    publish: Callable
    wake: Callable[[], None]
    record: Callable

    def deliver(
            self, root_name: str, relative_path: str, path_pair_id: Optional[str] = None,
            *, expected_stage_source: Optional[child_placement.ChildPlacementSource] = None,
            defer_completed_scan: Optional[Callable[[], bool]] = None,
            batch_authority_current: Optional[Callable[[], bool]] = None,
    ) -> MoveFromStagingResult:
        """Publish one proven directory leaf without completing its root."""
        offer = child_placement.ChildPlacementOffer.select(
            self.recovery, root_name, relative_path, path_pair_id,
            scan_batch=batch_authority_current is not None, source=expected_stage_source,
        )
        if offer is None:
            return MoveFromStagingResult.DEFERRED
        return self.place(
            offer, defer_completed_scan=defer_completed_scan, batch_authority_current=batch_authority_current,
        )

    def place(
            self, offer: child_placement.ChildPlacementOffer, *,
            defer_completed_scan: Callable[[], bool] | None = None, batch_authority_current: Callable[[], bool] | None = None,
    ) -> MoveFromStagingResult:
        scope, child_id = offer.scope, offer.file_id
        pair_id, recovery, copies = scope.pair_id, self.recovery, self.copies
        proof = offer.authorize(
            recovery, self.retries, copies, self.builder, self.stopped,
            partial(self.source_proof, scope.root, offer.relative_path, pair_id),
            partial(self.resume, offer), batch_current=batch_authority_current,
        )
        if proof is None:
            return MoveFromStagingResult.DEFERRED

        with offer.reserve(recovery, self.reserve, self.release) as token:
            if token is None:
                return MoveFromStagingResult.DEFERRED
            completed_resume = None
            try:
                paths = self.paths()
                pair = paths.pairs.get(pair_id)
                if not getattr(pair, "enabled", True):
                    return MoveFromStagingResult.DEFERRED
                fence = self.fence(scope, proof.source)
                roots = paths.roots(scope.child, pair_id)
                native = None
                if roots is not None and paths.config and pair_id is not None:
                    read_root = partial(self.builder.get_remote_source_root, ModelFile.build_file_id(scope.root, pair_id))
                    original, current = read_root(), fence.is_current

                    def handoff_current() -> bool:
                        # Keep only the admitted Remote root and epoch guard across
                        # the deferred handoff. A same-size replacement revokes it.
                        return current() and original is not None and read_root() is original

                    native = child_placement.NativeChildEnvironment(
                        paths.config, paths.remote(pair_id), lambda: self.paths().peers(pair_id), handoff_current,
                    )
                scanner, scans = self.local_state()
                placement = child_placement.ChildPlacement(
                    fence, proof.source, native, offer.merge, scans,
                    proof.resume,
                )
                result = placement.publish(
                    roots, token, recovery, copies, scanner if isinstance(scanner, ScannerProcess) else None,
                    self.stopped, partial(self.publish, scope, owner="_finalize_staging_child"),
                    defer_completed_scan=defer_completed_scan, batch_current=proof.batch_current,
                )
                if recovery.owns_reservation(child_id, token):
                    self.wake()
                elif proof.resume is not None:
                    completed_resume = proof.resume.receipt.resume
            except Exception:
                result = MoveFromStagingResult.FAILED
        self.record(scope, child_id, result, resume=completed_resume)
        return result

@dataclass(frozen=True)
class ChildResults:
    """Update child history after a physical outcome without completing the parent."""

    retries: ChildPlacementRetries
    resumes: ChildResumeOwner
    persist: ControllerPersist
    history: Callable
    builder: ModelBuilder
    handoff: Callable
    notify: Callable
    record: Callable
    pending: object
    synchronize: Callable
    breadcrumb: object
    published: set[str]

    def settle(
            self, scope: NativeChildScope | PlacementCommandScope, child_file_id: str, result: MoveFromStagingResult,
            *, resume: ChildResume | None = None, request_active_scan: bool = True,
    ) -> None:
        outcome = PlacementOutcome.resolve(result)
        operation = PlacementOperation(self.persist, child_file_id)
        if not operation.settle_child(outcome, self.retries, self.resumes, resume):
            return
        self.history(child_file_id)
        self.builder.set_downloaded_files(self.persist.downloaded_file_names)
        completed = outcome.published
        if completed:
            self.handoff(child_file_id)
            if request_active_scan:
                self.notify(child_file_id)
            else:
                self.record(child_file_id)
            if self.pending:
                root_file_id = ModelFile.build_file_id(scope.child.split("/", 1)[0], scope.pair_id)
                self.pending.record_final_folder_child(root_file_id)
        self.synchronize()
        record_completion_arbitration = getattr(self.builder, "record_lifecycle_completion_arbitration", None)
        hook_callable = callable(record_completion_arbitration)
        completion_trace = CompletionTrace(self.breadcrumb)
        effective_gate = completion_trace.child_hook(child_file_id, "entered", hook_callable)
        try:
            if hook_callable:
                record_completion_arbitration(child_file_id, "completed" if completed else "already_completed",
                                              child_file_id in self.published)
        except Exception:
            completion_trace.child_hook(child_file_id, "error", hook_callable, effective_gate)
        else:
            completion_trace.child_hook(child_file_id, "returned", hook_callable, effective_gate)
