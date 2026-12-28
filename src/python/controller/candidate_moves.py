# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Placement receipts, pending floors and physical move execution for a rendered candidate."""

from __future__ import annotations

from contextlib import suppress

import time
from functools import partial
from typing import Callable, Optional, TYPE_CHECKING

from common.performance_diagnostics import (
    DURATION_MODEL_UPDATE_FINALIZATION_COMPLETION_GATE_PHYSICAL_PROOF,
)
from model import ActiveProgressOverlay, Model, ModelFile

from .final_folder_presentation import final_projection
from . import private_observation
from .archive_trace import ArchiveTrace
from .completion_trace import CompletionTrace
from .measured_lock import DurationSpan as _ModelUpdateDurationSpan
from .pending_completion_floor import (
    completion_job_identity,
)
from .pending_folder import staged_partial_folders
from .pending_completion_proof import (
    CompletionBlocker, CompletionCandidateSources, CompletionPlacement,
    CompletionRoute,
    pending_completion_subject,
)
from .scan.scanner_process import force_scan_with_caller
from .placement_cycle import PlacementCycle
from .placement_paths import RetirementJournals
from .retirement_reads import Checking
from .automatic_move import AutomaticMoveAttempts, AutomaticMoveMarkers, AutomaticMoveOutcome, MoveExecution, MoveReservationDenial
from .placement_completion import MoveFromStagingResult

from .stage_execution import StageExecution
from .staging_leaf_proof import verified_final_folder
from .automatic_placement import (
    _AutomaticMoveBoundary, _pending_regular_proof_current, move_publication_binding,
)
from .update_timing import _ModelFinalizationBreadcrumbSpan

from .candidate_publication import CandidatePublication, clear_floor
from .pending_observation import PendingObservation
from .peer_observation import observe_peer

if TYPE_CHECKING:
    pass


class CandidateMoves:
    """Reserve and settle moves against a single rendered candidate."""

    def __init__(self, candidate: CandidatePublication, pending: PendingObservation,
                 trace: CompletionTrace, archive_trace: ArchiveTrace | None, tracing: bool):
        self.candidate = candidate
        self.pending = pending
        self.controller = controller = candidate.folders.controller
        self.trace = trace
        self.archive_trace = archive_trace
        self.tracing = tracing
        self.parked: set[str] = set()
        model = candidate.folders.model
        new_model = candidate.new_model
        pending_completions = controller._pending_completions
        persist = controller._Controller__persist
        self.sources = CompletionCandidateSources(
            candidate.model_builder, candidate.choice.pair.build, candidate.evidence.local_scope,
        )
        self.journals = journals = getattr(controller, "_retirement_journals", None)
        retirement_recovery_ids = candidate.history.recovering(journals, new_model)
        retirement_discovery_unknown = retirement_recovery_ids is None
        retirement_recovery_ids = candidate.history.discover(
            journals, candidate, retirement_recovery_ids or set(),
            pending=pending_completions.snapshot().file_ids, failed=persist.move_failure_counts.keys(),
            downloaded=persist.downloaded_file_names,
        )
        if retirement_discovery_unknown:
            retirement_recovery_ids = set(new_model.get_file_ids())
        self.unknown = retirement_discovery_unknown
        self.recovering = retirement_recovery_ids
        self.resolve_folder = resolve_folder = getattr(controller, "_Controller__resolve_safe_final_move_paths", None)
        self.staged_partial: set[str] = staged_partial_folders(
            new_model, pending_completions.snapshot().file_ids - retirement_recovery_ids,
            candidate.allows, resolve_folder,
        ) if new_model is not model else set()
        self.move_from_staging = move_from_staging = getattr(controller, "_Controller__move_from_staging", None)
        stage = getattr(controller, "stage_execution", None)
        self.automatic_move = stage.move_automatic if isinstance(stage, StageExecution) else None
        reserve_move = getattr(controller, "_reserve_move_attempt", None)
        release_move = getattr(controller, "_release_move_attempt", None)
        self.confirm_retirement: Callable[[str, str | None, int, int | None], bool | None] | None = getattr(
            journals, "settled", None,
        )
        self.attempts = moves = AutomaticMoveAttempts(
            reserve_move if callable(reserve_move) and callable(move_from_staging) else None,
            release_move if callable(release_move) else None,
            candidate.set_moving, lambda file_id: model.get_file(file_id),
            lambda name, pair_id: controller._Controller__is_explicitly_stopped(name, pair_id),
            persist.final_move_succeeded_file_names,
        )
        self.markers = move_markers = AutomaticMoveMarkers(
            persist, controller._root_retries, pending_completions, controller._final_moves,
            controller._Controller__MAX_MOVE_FAILURES, controller._Controller__MOVE_RETRY_DELAYS,
        )
        self.placements = PlacementCycle(
            new_model, move_markers, moves, retirement_recovery_ids,
            candidate.allows, candidate.unrelated_retry,
            lambda path, pair: controller._Controller__is_explicitly_stopped(path, pair),
        )

    def replace(self, operation: Callable[[], object], *, target: str, reservation_file: ModelFile | None = None) -> object:
        return self.candidate.replace(operation, target=target, reservation_file=reservation_file,
                                      cancel=self.attempts.cancel_pre_admission)

    def route(self,
            file_id: str, trace_pending_decision: bool = False, *, observed: ModelFile | None = None,
    ) -> CompletionRoute | None:
        with _ModelFinalizationBreadcrumbSpan(
                self.controller, "completion_gate", self.candidate.transfer.observations.correlation,
        ), _ModelUpdateDurationSpan(
                self.candidate.diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_COMPLETION_GATE_PHYSICAL_PROOF,
        ):
            if self.pending.join is not None and file_id == self.pending.file_id:
                self.pending.join["authority_visited"] = True
            file = observed if observed is not None else pending_completion_subject(self.controller._pending_completions, self.candidate.new_model, file_id)
            recovering = file_id in self.recovering
            if file is None:
                self.controller._pending_completions.invalidate_authority(file_id)
                placement = CompletionPlacement(None, "model_missing", "model_lookup")
            elif (file.is_dir and not recovering and self.candidate.history.folder_waiting(file_id)
                  and not self.candidate.evidence.gate.idle()):
                placement = CompletionPlacement(None, "staging_identity_unverified", "staging_remote_identity")
            else:
                authority, regular = self.candidate.evidence.gate.read(file, file_id, journal_recovery=recovering)
                receipt = None
                if authority.blocker is None and not recovering and not file.is_dir:
                    receipt = regular.receipt if regular is not None else _pending_regular_proof_current(self.controller, file_id)
                placement = self.sources.placement(
                    self.controller._pending_completions, file_id, authority, regular, receipt, recovering=recovering,
                    final_folder=authority.blocker is None and file.is_dir and self._rediscovered_folder(file),
                    unchanged_wait=(
                        authority.blocker is CompletionBlocker.POLL and not recovering
                        and self.candidate.evidence.gate.unchanged_wait(
                            self.controller._pending_completions, file, self.controller._Controller__is_explicitly_stopped,
                        )
                    ),
                )
                if not file.is_dir:
                    observe_peer(self.controller, file_id, "route", placement=placement,
                                 regular=regular, recovering=recovering)
                if authority.folder_peer and placement.route is not None:
                    # The writer only captures and joins evidence. Worker results
                    # cannot bypass the current scan, poll or ownership checks.
                    remote, local = self.candidate.source_roots(file)
                    custody = self.controller._completion_custody()
                    check = custody.folder_storage_check(
                        file, remote, local, final=placement.route is CompletionRoute.FINAL_FOLDER)
                    if (check is None or remote is None or local is None
                            or not self.candidate.history.folder_ready(self.candidate, file, check, remote, local)
                            # Comparing a large tree can span a new scanner admission.
                            # Read the floor and current ownership again before routing.
                            or not self.candidate.evidence.gate.read(file, file_id)[0].folder_peer):
                        placement = CompletionPlacement(None, "staging_identity_unverified", "staging_remote_identity")
            route, reason, proof, receipt = placement
            if route is None:
                if trace_pending_decision:
                    self.pending.decision(file_id, "authority", "skipped", reason, proof)
                else:
                    self.pending.event(file_id, "authority", "skipped", reason, proof)
            else:
                path = "independent" if route is CompletionRoute.PEER else route.value
                self.pending.proof(file_id, path, receipt)
                self.pending.event(file_id, "authority", "allowed", reason, proof)
            return route

    def discard(self, file_id: str) -> None:
        self.candidate.history.discard(file_id)
        self.controller._pending_completions.discard(file_id)
        clear_floor(self.controller, file_id)

    def active_overlay(self, file: ModelFile) -> Optional[ActiveProgressOverlay]:
        """Return an identity-paired live projection, if one was accepted.

        The base ``ModelFile`` can lag a direct LFTP projection until
        the replacement model is adopted.  Only the updater's
        identity-paired snapshots represent an accepted overlay;
        arbitrary overlay-shaped values must not seed a floor.
        """
        if getattr(file, "explicitly_stopped", False):
            return None
        is_explicitly_stopped = getattr(
            self.controller, "_Controller__is_explicitly_stopped", None,
        )
        if callable(is_explicitly_stopped):
            try:
                if is_explicitly_stopped(file.full_path, file.path_pair_id):
                    return None
            except (AttributeError, TypeError):
                return None
        for overlays, identities in (
                (self.candidate.transfer.progress.direct.published, self.candidate.transfer.progress.direct.published_jobs),
                (self.candidate.transfer.progress.direct.prior, self.candidate.transfer.progress.direct.prior_jobs),
        ):
            overlay = overlays.get(file.file_id)
            identity = identities.get(file.file_id)
            if not isinstance(overlay, ActiveProgressOverlay) or completion_job_identity(identity) is None:
                continue
            return overlay
        overlay_reader = getattr(self.candidate.folders.model, "active_progress_overlay", None)
        identity_reader = getattr(
            self.candidate.folders.model, "active_progress_overlay_job_identities_snapshot", None,
        )
        if callable(overlay_reader) and callable(identity_reader):
            try:
                overlay = overlay_reader(file.file_id)
                identities = identity_reader()
                identity = identities.get(file.file_id) \
                    if isinstance(identities, dict) else None
            except (AttributeError, TypeError):
                return None
            if isinstance(overlay, ActiveProgressOverlay) and completion_job_identity(identity) is not None:
                return overlay
        return None

    def remember(self, file: ModelFile) -> None:
        if file.file_id not in self.controller._pending_completions:
            return
        if self.controller._Controller__pending_completion_progress.record(file.file_id).invalidated:
            return
        overlay = self.active_overlay(file)
        current = (
            (overlay.download_progress, overlay.transferred_size)
            if overlay is not None else
            (file.download_progress, file.transferred_size)
        )
        self.controller._Controller__pending_completion_progress.remember(file.file_id, current, overlay_sourced=overlay is not None)

    def retain(self, file: ModelFile, outcome: AutomaticMoveOutcome) -> None:
        pair_name = file.path_pair_name
        if pair_name is None:
            pair_name = getattr(self.controller._Controller__get_path_pair(file.path_pair_id), "name", None)
        request_rescan = self.markers.retain(file.file_id, (file.name, file.path_pair_id, pair_name), outcome)
        final_projection(self.controller, "sync_markers", "_sync_final_move_succeeded_files_to_model")()
        self.remember(file)
        if outcome is AutomaticMoveOutcome.RETRY:
            self.candidate.model_builder.set_move_failed_files(self.markers.failed_files())
            with suppress(Exception):
                self.controller.logger.warning(
                    "Keeping download completion pending after failed staging move: %s", file.file_id,
                )
        if request_rescan:
            scope = () if file.path_pair_id is None else (file.path_pair_id,)
            force_scan_with_caller(self.controller._Controller__local_scan_process, *scope, caller="failed_completion_move")

    def complete(self, file: ModelFile, outcome: AutomaticMoveOutcome) -> None:
        self.controller.download_history.completed(file)
        self.candidate.model_builder.set_move_failed_files(self.markers.clear_retry(file.file_id))
        inserted = self.markers.complete(file.file_id, outcome)
        final_projection(self.controller, "sync_markers", "_sync_final_move_succeeded_files_to_model")()
        if outcome.placed:
            self.controller._final_moves.awaiting_active_scan(file.file_id)
        if outcome is AutomaticMoveOutcome.PUBLISHED_FINAL:
            final_projection(self.controller, "publish", "_mark_current_process_final_publication")(file.file_id)
        if inserted:
            if file.parent is None:
                with suppress(Exception):
                    self.controller._record_completion_scan_join_breadcrumb(
                        file.file_id, "downloaded_marker_added",
                        {"marker_mutation": "inserted", "captured_monotonic_ns": time.monotonic_ns()},
                    )
            invalidation_token = self.candidate.model_builder.set_downloaded_files(
                self.controller._Controller__persist.downloaded_file_names
            )
            self.candidate.record_applied_token(invalidation_token, file.file_id)
        self.controller.download_starts.complete(file.file_id)
        self.controller.clear_extracted_marker(file)
        self.discard(file.file_id)
        if self.archive_trace is not None:
            with suppress(Exception):
                self.archive_trace.file_event("downloaded_marker_added", file)

    def deferred(self,
            file: ModelFile, reason: str,
    ) -> None:
        self.pending.event(file.file_id, "candidate", "deferred", reason, "prepublication")
        if self.tracing:
            try:
                self.trace.record(
                    file.file_id,
                    "completion_gate_decision",
                    {
                        "completion_proved": False,
                        "decision": "deferred",
                        "reason": reason,
                        "physical_proof": "missing",
                        "exact_final_file_proof": False,
                        "pending_transition": "retained",
                        "explicit_stop": False,
                        "terminal_outcome": "deferred",
                    },
                    poll_correlation=self.candidate.transfer.observations.correlation,
                )
            except Exception:
                # Optional trace output cannot change model publication.
                pass

    def execute(self,
            file: ModelFile, route: CompletionRoute, trace_completion_gate: bool, quiet: bool,
    ) -> MoveExecution:
        assert callable(self.move_from_staging)
        if trace_completion_gate:
            with suppress(Exception):
                self.trace.record(
                    file.file_id, "completion_gate_move_attempted", {"attempted": True},
                    poll_correlation=self.candidate.transfer.observations.correlation,
                )
        boundary = None
        if self.unknown:
            move_result = MoveFromStagingResult.DEFERRED
        elif self.automatic_move is not None:
            require_pending_regular = route in (CompletionRoute.REGULAR, CompletionRoute.PEER)
            if self.pending.join is not None and file.file_id == self.pending.file_id:
                try:
                    private_observation.emit_terminal(file.file_id, "completion_move_boundary", {
                        "require_pending_regular": require_pending_regular,
                        "poll": self.candidate.transfer.observations.correlation,
                    }, deduplicate=True)
                except Exception:
                    pass
            boundary = _AutomaticMoveBoundary(
                self.trace, self.controller, None, file,
                self.candidate.transfer.observations.correlation,
                require_pending_regular=require_pending_regular,
                peer_regular=route is CompletionRoute.PEER, recovery_only=route is CompletionRoute.JOURNAL,
                reservation=self.attempts.current_token if route is CompletionRoute.PEER else None,
            )
            move_result = self.automatic_move(file.name, file.path_pair_id, boundary)
        else:
            move_result = self.move_from_staging(file.name, file.path_pair_id)
        if not file.is_dir:
            observe_peer(self.controller, file.file_id, "move", result=move_result)
        if boundary is not None and AutomaticMoveOutcome.resolve(move_result).published:
            try:
                receipt = boundary.final_publication
                if receipt is not None and self.candidate.scan_wave.presentations is not None:
                    self.candidate.scan_wave.presentations.record(file.file_id, receipt)
            except Exception:
                # Presentation metadata is optional after a successful move.
                pass
            if file.is_dir and file.parent is None and isinstance(self.candidate.folders.model, Model):
                try:
                    move = boundary.publication_scope
                    scans = self.candidate.folders.local_scans()
                    if move is not None and scans is not None:
                        remote, local = self.candidate.source_roots(file)
                        self.candidate.folders.holds.record_completed(
                            file.file_id, self.candidate.folders.model.published_file(file.file_id), remote, local, move, scans,
                        )
                except Exception:
                    self.controller.logger.debug("Ignoring completed folder presentation failure", exc_info=True)
        if quiet or file.file_id == self.pending.file_id:
            self.pending.result(file.file_id, move_result)
        if trace_completion_gate:
            try:
                self.trace.record(
                    file.file_id, "completion_gate_move_result",
                    {
                        "attempted": True,
                        "result": getattr(move_result, "name", "unknown").lower(),
                    },
                    poll_correlation=self.candidate.transfer.observations.correlation,
                )
            except Exception:
                # Optional result metadata cannot change move ownership.
                pass
        return MoveExecution(move_result, boundary is None or boundary.lifecycle_current())

    def _rediscovered_folder(self, file: ModelFile) -> bool:
        """A later Local scan can confirm a folder without starting a new move."""
        key = file.file_id
        if (self.unknown or key in self.recovering
                or key in self.markers.persist.move_failure_counts or self.attempts.pre_admitted(key)
                or file.parent is not None or file.final_move_pending or file.final_move_active
                or file.state != ModelFile.State.DOWNLOADED or not file.complete_local_coverage
                or self.candidate.local_source(key, file)[0] != "final"):
            return False
        return verified_final_folder(*self.candidate.source_roots(file))

    def _existing_final(self, file: ModelFile, quiet: bool) -> tuple[AutomaticMoveOutcome | Checking | None, bool]:
        key, pair = file.file_id, file.path_pair_id
        recovering = key in self.recovering
        if file.is_dir and self._rediscovered_folder(file):
            if key in self.markers.persist.final_move_succeeded_file_names:
                return AutomaticMoveOutcome.EXISTING_FINAL, True
            return AutomaticMoveOutcome.LOCAL, True
        history = self.candidate.history
        journals = self.journals
        if recovering and history.reads is not None and isinstance(journals, RetirementJournals):
            return self.attempts.existing_final(
                file, self.candidate.local_source,
                lambda _name, _pair, size, mtime: history.confirm(journals, self.candidate, file, size, mtime),
                retirement_known=not self.unknown, recovering=True,
            ), True
        confirm = self.confirm_retirement if callable(self.confirm_retirement) else None
        model = self.candidate.folders.model
        # Standalone callers without a controller wakeup must finish inline.
        if quiet and recovering and confirm is not None:
            published = model.published_file(key)
            binding = move_publication_binding(self.controller, key, pair)

            result = self.attempts.existing_final(
                file, self.candidate.local_source, confirm, retirement_known=not self.unknown, recovering=True,
            )
            return result, (published is model.published_file(key)
                            and binding == move_publication_binding(self.controller, key, pair))
        return self.attempts.existing_final(
            file, self.candidate.local_source, confirm, retirement_known=not self.unknown, recovering=recovering,
        ), True

    def run(self,
            file: ModelFile, route: CompletionRoute, trace_completion_gate: bool = False, *, quiet: bool = False,
    ) -> None:
        links = getattr(self.controller, "_peer_links", None)
        if links is not None and links.owns(file.file_id) is True:
            return
        resets = getattr(self.controller, "_queue_resets", None)
        if resets is not None and resets.overlaps(file.full_path, file.path_pair_id):
            return
        if self.pending.join is not None and file.file_id == self.pending.file_id:
            self.pending.join["move_visited"] = True
        existing_final, current = self._existing_final(file, quiet)
        if not current:
            self.candidate.model_builder.request_rebuild()
            return
        if existing_final is Checking.PENDING:
            return
        if existing_final is not None:
            self.complete(file, existing_final)
            if existing_final is AutomaticMoveOutcome.LOCAL and file.file_id in self.recovering:
                self.candidate.history.checked_local(file.file_id)
            self.candidate.set_moving(file, False)
            return
        if route is CompletionRoute.FINAL_FOLDER:
            # The last child reached Final before its parent retired. If
            # that evidence changed, it cannot authorize a physical move.
            return
        place = partial(self.execute, file, route, trace_completion_gate, quiet)
        with self.attempts.execute(file, place, quiet=quiet) as outcome:
            if isinstance(outcome, MoveReservationDenial):
                if not file.is_dir:
                    observe_peer(self.controller, file.file_id, "reservation")
                reason = outcome.value
                if trace_completion_gate:
                    with suppress(Exception):
                        self.trace.record(
                            file.file_id, "completion_gate_move_deferred", {"reason": reason},
                            poll_correlation=self.candidate.transfer.observations.correlation,
                        )
                if quiet:
                    self.pending.decision(
                        file.file_id, "move", "skipped", reason, "move_reservation",
                    )
                elif file.file_id == self.pending.file_id:
                    self.pending.event(file.file_id, "move", "skipped", reason, "move_reservation")
                return
            if outcome is None:
                return
            if outcome.pending:
                # A renewed receipt can itself be deferred before publication.
                # Arm once per attempt, never on a repeated poll of the same proof.
                if outcome is AutomaticMoveOutcome.DEFER and route is CompletionRoute.REGULAR:
                    copies = self.controller.placement_continuity.copies
                    if copies is None or not copies.owns_regular(file.path_pair_id, file.file_id):
                        self.markers.pending.regular.defer_move(file.file_id)
                self.retain(file, outcome)
            else:
                self.complete(file, outcome)

    def park_collision(self, file: ModelFile) -> None:
        """Park an unprovable split-root collision for manual retry."""
        self.markers.park_collision(file.file_id, (file.name, file.path_pair_id, file.path_pair_name))
        clear_floor(self.controller, file.file_id)
        self.parked.add(file.file_id)
        invalidation_token = self.candidate.model_builder.set_move_failed_files(self.markers.failed_files())
        self.candidate.record_applied_token(invalidation_token, file.file_id)
        final_projection(self.controller, "sync_markers", "_sync_final_move_succeeded_files_to_model")()
        file.state = ModelFile.State.MOVE_FAILED
        file.download_progress = None
        file.downloading_speed = None
        file.eta = None
        self.controller.logger.warning(
            "Staging collision requires manual resolution before final move: %s",
            file.file_id,
        )

    def visit(self, file_id: str) -> None:
        if self.pending.join is not None and file_id == self.pending.file_id:
            self.pending.join["candidate_visited"] = True
            self.pending.join["pre_admitted"] = bool(self.pending.join["pre_admitted"]) or self.attempts.pre_admitted(file_id)

    def settle_pending(self) -> None:
        for file, route in self.placements.pending_moves(
            route=self.route, discard=self.discard, decision=self.pending.decision,
            visit=self.visit if self.pending.join is not None else None,
        ):
            self.run(file, route, quiet=True)
