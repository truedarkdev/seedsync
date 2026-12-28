# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Protect final publication with a captured per-file placement authority."""

from __future__ import annotations

from functools import partial
from datetime import datetime
from typing import Callable, Optional

from model import ModelFile
from system import SystemFile

from .transfer_lifecycle import read_lifecycle_epochs
from .final_folder_presentation import FinalMovePublication
from .completion_trace import CompletionTrace
from .measured_lock import MeasuredLock
from .pending_completion import PendingCompletions
from .pending_regular import RegularAuthority
from .pending_completion_floor import regular_job_identity
from .scan.progressive import _ProgressiveScanAccumulator
from .move_copy_ownership import AutomaticCopyPlacement, MoveCopyAttempt
from .placement_boundary import AutomaticPlacementAuthority, AutomaticPublicationGate
from .placement_commands import AutomaticPlacementScope
from .placement_completion import FinalPublicationReceipt, MoveBinding, MoveFence, MovePublicationScope, PreMoveStage
from .placement_manifest import TreeManifest
from .settled_copy_recovery import CopyRecoverySource

from .scan_drain import _current_scan_session_token


def regular_authority(controller: object, pending: PendingCompletions) -> RegularAuthority:
    accumulator = getattr(controller, "_Controller__progressive_local_scan_state", None)
    process = getattr(controller, "_Controller__active_scan_process", None)
    return RegularAuthority(
        getattr(process, "session_token", None),
        getattr(getattr(controller, "_path_pair_refresh", None), "requested", False),
        partial(move_publication_binding, controller), pending.contains_scope,
        getattr(accumulator, "_ProgressiveScanAccumulator__move_invalidations_by_root", {}),
        getattr(getattr(controller, "_Controller__pending_queues", None), "owns_file_check", None),
    )


def _pending_regular_proof_current(
        controller: object, file_id: str, own_fence: Optional[tuple[object, str, int, int]] = None,
) -> Optional[dict[str, object]]:
    pending = getattr(controller, "_pending_completions", None)
    if pending is None:
        return None
    return pending.regular.current(file_id, regular_authority(controller, pending), own_fence)


def move_publication_binding(controller: object, file_id: str, pair_id: Optional[str]) -> MoveBinding:
    publication = getattr(controller, "final_publication", None)
    if isinstance(publication, FinalMovePublication):
        if (binding := publication.identity(file_id, pair_id)) is not None:
            return binding
    epochs = read_lifecycle_epochs(controller)
    pairs = getattr(controller, "_Controller__path_pairs_by_id", {})
    paths = getattr(controller, "_Controller__path_pair_staging_paths", {})
    pair = pairs.get(pair_id) if pair_id is not None and isinstance(pairs, dict) else None
    return MoveBinding(
        epochs.get(file_id, 0) if isinstance(epochs, dict) else None,
        getattr(getattr(controller, "_path_pair_refresh", None), "generation", None),
        getattr(pair, "local_path", None) if pair_id is not None else
            getattr(controller, "_Controller__legacy_local_path", None),
        paths.get(pair_id) if pair_id is not None and isinstance(paths, dict) else
            getattr(controller, "_Controller__staging_path", None),
    )


def _current_final_presentation_binding(
    controller: object, file_id: str, pair_id: Optional[str], require_published: bool = True,
) -> Optional[MoveBinding]:
    publication = getattr(controller, "final_publication", None)
    if isinstance(publication, FinalMovePublication):
        return publication.binding(file_id, pair_id, require_published)
    if getattr(getattr(controller, "_path_pair_refresh", None), "requested", False):
        return None
    if require_published:
        current = getattr(getattr(controller, "_final_moves", None), "published", None)
        persisted = getattr(getattr(controller, "_Controller__persist", None), "final_move_succeeded_file_names", set())
        if not isinstance(current, set) or not isinstance(persisted, set) or file_id not in current or file_id not in persisted:
            return None
    return move_publication_binding(controller, file_id, pair_id)


def _copy_publication_source(file: object) -> tuple[object, ...]:
    return getattr(file, "remote_size", None), getattr(file, "remote_modified_timestamp", None)


class _AutomaticMoveBoundary:
    """Yield only private copy work, then gate the existing publisher."""

    def __init__(
            self, trace: CompletionTrace, controller: object,
            timed_model_lock: MeasuredLock | None, file: ModelFile,
            poll_correlation: Optional[str], *, require_pending_regular: bool = False,
            peer_regular: bool = False, recovery_only: bool = False, reservation: object | None = None,
    ) -> None:
        self.__controller = controller
        self.__file = file
        self.__trace = partial(self.__record, trace, file.file_id, poll_correlation)
        self.__requires_pending_regular = require_pending_regular or peer_regular
        self.__merge_namespace: Callable[[], bool] | None = None
        self.peer_regular = peer_regular
        self.requires_atomic_publication = peer_regular
        self.__reservation = reservation
        self.recovery_only = recovery_only
        self.publication_scope: Optional[MovePublicationScope] = None
        self.final_publication: Optional[FinalPublicationReceipt] = None
        pair_id = file.path_pair_id
        self.__publication_binding = move_publication_binding(controller, file.file_id, pair_id)
        provider = (getattr(getattr(controller, "placement_continuity", None), "root_attempt", None) or getattr(controller, "_automatic_root_copy_attempt", None))
        attempt = provider(pair_id, file.file_id) if callable(provider) and pair_id is not None else None
        if not isinstance(attempt, MoveCopyAttempt):
            attempt = None
        self.copy_placement = AutomaticCopyPlacement(
            file.name, getattr(file, "is_dir", False), self.__publication_binding, attempt,
            _copy_publication_source(file) if attempt is not None else (),
            timed_model_lock.run_unlocked if timed_model_lock is not None else None, self.__trace,
        )
        refresh_lock = getattr(getattr(controller, "_path_pair_refresh", None), "lock", None)
        if refresh_lock is None:
            self.__snapshot = self.__capture_authority()
        else:
            with refresh_lock:
                self.__snapshot = self.__capture_authority()
        self.__pending_regular = self.__snapshot.regular_proof
        paths = tuple(dict.fromkeys(path for path in (file.name, file.full_path) if isinstance(path, str) and path))
        identities = frozenset((file.file_id, *paths, *(ModelFile.build_file_id(path, pair_id) for path in paths)))
        scope = AutomaticPlacementScope(pair_id, paths, identities)
        placement_authority = getattr(controller, "placement_authority", None)
        command_controls = getattr(placement_authority, "commands_only", None)
        self.__publication_gate = AutomaticPublicationGate(
            scope, file.name, self.__snapshot, refresh_lock, command_controls,
        )

    def __capture_authority(self) -> AutomaticPlacementAuthority:
        scope = self.publication_scope
        proof = _pending_regular_proof_current(self.__controller, self.__file.file_id, scope.fence if scope else None)
        return self.__controller._observe_automatic_placement(self.__file, proof)

    @staticmethod
    def __record(trace: CompletionTrace, file_id: str, poll_correlation: Optional[str],
                 phase: str, decision: str, reason: Optional[str] = None,
                 duration_ms: Optional[int] = None,
                 changed_dimensions: Optional[tuple[str, ...]] = None) -> None:
        details: dict[str, object] = {
            "schema": "automatic_move_copy_boundary.v1",
            "phase": phase,
            "decision": decision,
        }
        if reason in {
                "stale_authority", "stop_or_delete_pending", "copy_failed",
                "published", "publication_failed",
        }:
            details["reason"] = reason
        if reason == "stale_authority":
            allowed_dimensions = {
                "progress_epoch", "refresh", "active_paths", "scan_publication",
                "scanner_authority", "pending_job", "published_snapshot", "candidate_file",
            }
            details["changed_dimensions"] = [
                name for name in (changed_dimensions or ()) if name in allowed_dimensions
            ][:8]
        if type(duration_ms) is int and duration_ms >= 0:
            details["duration_ms"] = min(duration_ms, 600_000)
        try:
            trace.record(
                file_id, "automatic_move_copy_boundary", details, poll_correlation=poll_correlation,
            )
        except Exception:
            pass

    def submit_peer_link(self, attempt) -> None:
        if self.peer_regular and self.__reservation is not None and self.publication_scope is not None:
            self.__controller._peer_links.submit(self.__file, self.__reservation, self.publication_scope.binding, attempt)

    def pending_regular_proof(self) -> Optional[dict[str, object]]:
        return self.__pending_regular

    def lifecycle_current(self) -> bool:
        current = move_publication_binding(self.__controller, self.__file.file_id, self.__file.path_pair_id)
        return current.lifecycle_epoch == self.__publication_binding.lifecycle_epoch

    def bind_move_invalidation(self, pair_id: object, root_name: str, generation: int, token: int) -> None:
        """Bind only this move's pre-mutation fence to its captured witness."""
        if self.publication_scope is None and pair_id == self.__file.path_pair_id and \
                root_name == self.__file.name and type(generation) is int and type(token) is int:
            self.publication_scope = MovePublicationScope(
                MoveFence(self.__file.path_pair_id, root_name, generation, token), self.__publication_binding,
            )

            self.__pre_move_stage: tuple[str, PreMoveStage] | None = None
            # Bind presentation evidence to this attempt before mutation.
            # A later projection (including a retry) must never look up a
            # same-name replacement and label it as the earlier Stage.
            if self.__requires_pending_regular and isinstance(self.__pending_regular, dict):
                try:
                    session = _current_scan_session_token(self.__controller, "local")
                    stage = self.__controller._Controller__model_builder.get_local_source_root(self.__file.file_id)
                    proof = self.__pending_regular.get("root")
                    if (session and isinstance(stage, SystemFile) and stage.name == root_name
                            and stage.path_pair_id == pair_id and isinstance(proof, SystemFile)):
                        prior = PreMoveStage(stage, regular_job_identity(self.__pending_regular.get("job")))
                        partial = prior.matches(stage, proof.size)
                        if partial:
                            self.__pre_move_stage = session, prior
                        if partial or (stage.is_staging and not stage.is_dir and not stage.status_sidecar_ready
                              and not stage.has_staging_collision and not stage.scan_incomplete and not stage.name_lossy
                              and stage.size == proof.size and stage.mtime_ns == proof.mtime_ns):
                            # A protected snapshot can restore the previous
                            # committed checkpoint even if the working root
                            # itself still shows partial progress at rename.
                            scan = self.__controller._Controller__progressive_local_scan_state
                            previous = scan.pre_move_fallback(pair_id, stage, session, generation, token)
                            if previous is not None:
                                fallback = PreMoveStage(previous, prior.job)
                                if fallback.matches(previous, proof.size) and previous.size <= stage.size:
                                    bound = prior._replace(fallback=previous) if partial else fallback
                                    self.__pre_move_stage = session, bound
                except Exception:
                    # Optional presentation must not affect publication.
                    pass

    def record_final_publication(
        self, published: object, completed_at: datetime, *, recovered: bool = False,
        directory_manifest: Optional[TreeManifest] = None,
    ) -> None:
        """Capture a verified destination only after its fence commits."""
        scope = self.publication_scope
        accumulator = getattr(self.__controller, "_Controller__progressive_local_scan_state", None)
        if scope is None or not isinstance(accumulator, _ProgressiveScanAccumulator) or \
                not accumulator.awaits_post_move_scan(*scope.fence, completed_at):
            return
        session = _current_scan_session_token(self.__controller, "local")
        prior = self.__pre_move_stage
        receipt = FinalPublicationReceipt.capture(
            scope, published, completed_at, session,
            pre_move_stage=prior[1] if prior is not None and prior[0] == session else None,
            directory=self.__file.is_dir, pair_name=self.__file.path_pair_name, manifest=directory_manifest,
            require_pending_regular=self.__requires_pending_regular and not recovered,
            pending_regular=self.__pending_regular.get("root") if isinstance(self.__pending_regular, dict) else None,
        )
        if receipt is not None:
            self.final_publication = receipt

    def directory_recovery_source(self) -> CopyRecoverySource | None:
        published = self.__snapshot.published_snapshot
        if not self.__file.is_dir or not published.known or published.file is None or self.__requires_pending_regular:
            return None
        return CopyRecoverySource(published.job_identity, self.__file.remote_size, self.__file.remote_modified_timestamp)

    def bind_merge_namespace(self, current: Callable[[], bool]) -> None:
        self.__merge_namespace = current

    def publish_no_replace(self, operation: Callable[[], object]) -> bool:
        try:
            denial = self.__publication_gate.publish(
                operation, capture_authority=self.__capture_authority, require_regular_proof=self.__requires_pending_regular,
                fence_bound=self.publication_scope is not None,
                prepared_source_current=self.copy_placement.prepared_source_current,
                namespace_current=self.__merge_namespace,
            )
        except BaseException:
            self.__trace("prepublish_gate", "failed", "publication_failed")
            raise
        if denial is not None:
            if denial.reason != "stale_regular_proof":
                self.__trace(
                    "prepublish_gate", "deferred", denial.reason, changed_dimensions=denial.changed_dimensions,
                )
            return False
        self.__trace("prepublish_gate", "published", "published")
        return True
