# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Prepare row changes, publish once, and reconcile the committed lifecycle."""

from __future__ import annotations

from contextlib import closing, suppress

from functools import partial
from itertools import islice
from typing import Callable, Optional, Sequence, TYPE_CHECKING

from common.breadcrumb_trace import opaque_trace_correlation
from common.performance_diagnostics import (
    COUNTER_UNRELATED_CANDIDATE_LIFECYCLE_DEFERRED,
    DURATION_MODEL_UPDATE_FINALIZATION_LIFECYCLE_DIFF,
    DURATION_MODEL_UPDATE_FINALIZATION_LIFECYCLE_DIFF_APPLICATION,
    DURATION_MODEL_UPDATE_FINALIZATION_LIFECYCLE_DIFF_CONSTRUCTION,
    DURATION_MODEL_UPDATE_FINALIZATION_MARKER_RECONCILIATION,
)
from model import Model, ModelDiff, ModelDiffUtil, ModelError, ModelFile
from model.transfer import TransferStatus

from .automatic_placement import move_publication_binding, regular_authority
from .staging_leaf_proof import verified_complete_transfer_tree
from .final_folder_presentation import final_projection
from .archive_trace import ArchiveTrace
from .completion_trace import CompletionTrace
from .model_diff_publication import (
    CompletionDiffProbe, ModelDiffCompletion, ModelDiffPublisher, PreparedDiff, prepare_diff_floor,
)
from .measured_lock import DurationSpan as _ModelUpdateDurationSpan
from .build_route import BuildRoute
from .pending_folder import FolderEvidence, MirrorRetirement, credit_moving_checkpoint, retains_activity, verified_active_mirror
from .pending_folder import retain_queued_measurement, unscanned_mirror_children
from .regular_handoff import (
    deferred_regular_row, project_regular_handoff, renamed_preview, retains_unread_preview, unchanged_stage,
)
from .pending_completion_proof import (
    CompletionRoute,
)
from .checkpoint_release import CheckpointSources
from .scan.scanner_process import ScannerProcess, force_scan_with_caller, matching_staged_directory
from .scan.authority import datetime_strictly_after
from .scan.intake import current_pair_scan_cohort
from .completion_history import CompletionHistory, completed_scopes

from .update_timing import _ModelFinalizationBreadcrumbSpan

from .update_scans import FolderPublication, UpdateScans
from .transfer_update import TransferUpdate
from .render_choice import RebuildEvidence
from .render_choice import record_candidate_attribution

from .render_choice import RenderChoice
from .source_update import SourceUpdate
from .candidate_publication import CandidatePublication, clear_floor, _CandidateLifecycleFallback
from .candidate_moves import CandidateMoves
from .omitted_stage import display_rows
from .render_observation import RenderObservation, trace_candidates

if TYPE_CHECKING:
    from system import SystemFile
    from .scan.progressive import _ProgressiveScanAccumulator
    from .pending_completion import PendingCompletions


class CandidateDiff:
    """Prepare ordered row changes and fence obsolete move reservations."""

    def __init__(self, moves: CandidateMoves):
        self.moves = moves
        self.candidate = moves.candidate
        self.rebuild_requested = False
        self.omitted = {}

    @property
    def pending(self) -> PendingCompletions:
        return self.moves.controller._pending_completions

    def _awaiting_folder_scan(self, file: ModelFile) -> bool:
        def prior_final(session: str, generation: int) -> bool:
            local = self.candidate.source_roots(file)[1]
            return (local is not None and local.is_dir and not local.scan_incomplete
                    and self.candidate.model_builder.has_current_local_root_scan_proof(
                        file.file_id, session, generation, expected_source=local,
                    ))

        origin, _ = self.candidate.local_source(file.file_id, file)
        return self.pending.folders.awaits_scan(file.file_id, origin, prior_final=prior_final)

    def _startup_placement(self, file: ModelFile) -> bool:
        """A saved download may already be split between Stage and Final.

        The directory cannot move as a unit. Show pending placement only when
        the current scan proves every leaf, leaving each child its own move.
        """
        key, poll = file.file_id, self.candidate.evidence.poll
        if (file.path_pair_id is None or self.candidate.folders.model.has_startup_folder_queue(key) is not True
                or key in poll.active or file.name in poll.unscoped
                or self.moves.controller._path_pair_refresh.requested):
            return False
        builder = self.candidate.model_builder
        remote, local = self.candidate.source_roots(file)
        return (remote is builder.get_remote_source_root(key) and local is builder.get_local_source_root(key)
                and builder.has_split_staging_leaves(key)
                and (proof := self.moves.controller.scans.proof(file, allow_reconciled=True)) is not None
                and proof[0] is local)

    def _late_mirror_root(self, scans: _ProgressiveScanAccumulator, pair: str, file: ModelFile, retired_at):
        """Corroborate this turn's Active result before the builder adopts Local."""
        controller = self.moves.controller
        observed = scans.progressing_local_root(pair, file.name)
        active = self.candidate.model_builder.get_active_source_root(file.file_id)
        current = self.candidate.scan_wave.drain.active
        if (observed is None or scans.failure_pending(pair, file.name)
                or active is None or current is None or current.failed or not current.is_scan_final
                or current.unknown_path_pair_ids or len(current.files) > 128
                or datetime_strictly_after(current.scan_started_at, retired_at) is not True):
            return None
        matches = [root for root in current.files if root.path_pair_id == pair and root.name == file.name]
        if len(matches) != 1 or matches[0] is not active or not matching_staged_directory(observed[0], active):
            return None
        # A newer admission can contradict either observation. Busy scanners
        # keep their queues and the next render can retry.
        for scanner, token in (
                (controller._Controller__local_scan_process, observed[1:]),
                (controller._Controller__active_scan_process, (current.session_token, current.generation))):
            if not isinstance(scanner, ScannerProcess) or not scanner.root_scan_admission_lock.acquire(blocking=False):
                return None
            try:
                if current_pair_scan_cohort(scanner, pair, token) is None:
                    return None
            finally:
                scanner.root_scan_admission_lock.release()
        return observed

    def _mirror_preview(
            self, old: ModelFile, new: ModelFile, retired: MirrorRetirement, remote: SystemFile | None,
            local: SystemFile | None, scans: _ProgressiveScanAccumulator, *, terminal: bool, covered: bool,
    ) -> bool:
        """Verify Stage for display independently of pair-wide placement permission."""
        controller = self.moves.controller
        key, pair = new.file_id, new.path_pair_id
        provenance = controller._Controller__pending_completion_progress.record(key).provenance()
        receipt = provenance.publication
        if (pair is None or (pair, new.name) in self.candidate.scan_wave.result.remote_touched
                or not provenance.committed or provenance.identity != retired.identity
                or receipt is None or receipt.job_identity != retired.identity or receipt.retired_at is None):
            return False
        progress = controller.scans.evidence().remote_progressive
        if (progress is None or not (covered or progress.refreshing(pair))
                or not retired.matches_source(remote, progress, controller._Controller__remote_scan_process)):
            return False
        if terminal:
            if covered and local is None:
                observed = self._late_mirror_root(scans, pair, new, receipt.retired_at)
                if observed is None:
                    return False
                local, token = observed[0], observed[1:]
            else:
                token = controller.scans.local_directory_receipt(new)
                if local is None or local is not self.candidate.model_builder.get_local_source_root(key):
                    return False
            if token is None or token[0] != retired.baseline[0] or token[1] <= retired.baseline[1]:
                return False
            started = scans.current_root_scan_source_started_at(pair, new.name, *token)
            builder = self.candidate.model_builder
            leaves = tuple(islice(local.iter_children(), 64))
            return (datetime_strictly_after(started, receipt.retired_at) is True
                    and len(leaves) < 64 and all(not leaf.is_dir and leaf.is_staging for leaf in leaves)
                    and verified_active_mirror(retired.custody, new, remote, builder.get_active_source_root(key))
                    and verified_complete_transfer_tree(remote, local) is not None)
        process = controller._Controller__active_scan_process
        if (not isinstance(process, ScannerProcess) or local is not None or key not in self.pending.folders
                or self.candidate.scan_wave.drain.active is not None or old.local_size != new.local_size
                or old.local_modified_timestamp != new.local_modified_timestamp
                or old.local_created_timestamp != new.local_created_timestamp):
            return False
        staged = process.published_active_directory(
            pair, new.name, receipt.retired_at, controller._Controller__local_scan_process,
        )
        return verified_active_mirror(retired.custody, new, remote, staged)

    def _trace_mirror(
            self, old: ModelFile, retired: MirrorRetirement, decision: str, covered: bool | None,
    ) -> None:
        """Record the selected display evidence before publication, never a move result."""
        if not self.moves.tracing:
            return
        with suppress(Exception):
            model = self.candidate.folders.model
            size = old.local_size
            previous = "unknown"
            if size == 0:
                previous = "zero"
            elif size is not None and old.remote_size is not None:
                previous = "partial" if 0 < size < old.remote_size else "other"
            self.moves.trace.record(
                old.file_id, "completion_mirror_preview", {
                    "schema": "completion_mirror_preview.v1",
                    "decision": decision,
                    "previous_local": previous,
                    "remote_covered": covered,
                    "retired_job_correlation": opaque_trace_correlation("{}:{}".format(*retired.identity)),
                    "model_version_before": model.version,
                    "scope_version_before": model.scope_version(old.path_pair_id),
                }, poll_correlation=self.candidate.transfer.observations.correlation,
            )

    @staticmethod
    def _terminal_mirror(new: ModelFile) -> bool:
        return (new.state == ModelFile.State.DOWNLOADED and new.final_move_pending
                and new.complete_local_coverage and new.local_size == new.remote_size)

    def _mirror_owner(self, old: ModelFile, new: ModelFile, retired: MirrorRetirement) -> ModelFile | None:
        key, pair = new.file_id, new.path_pair_id
        controller = self.moves.controller
        if (pair is None or not old.is_dir or old.file_id != key
                or old.state != ModelFile.State.DOWNLOADING or old.explicitly_stopped
                or old.final_move_pending or old.final_move_active or old.final_move_succeeded
                or new.explicitly_stopped or new.final_move_succeeded
                or not new.remote_present or new.current_child_active or not new.remote_size
                or new.remote_size != old.remote_size or new.remote_modified_timestamp != old.remote_modified_timestamp
                or self.moves.placements.stopped(new.full_path, pair)
                or self.candidate.choice.pair.build is not None or self.candidate.local_source(key, new)[0] != "staging"
                or controller._path_pair_refresh.requested or not self.pending.contains_scope(new.name, pair)
                or retired.binding != move_publication_binding(controller, key, pair)
                or retired.baseline[0] != controller._Controller__local_scan_process.session_token):
            return None
        return self.candidate.retired_publication(new, retired.identity)

    def _unscanned_mirror(self, old: ModelFile, new: ModelFile, directory: tuple[int, int, int]) -> ModelFile | None:
        """A staged directory kept the root visible before its first Local or Active visit."""
        key, pair = new.file_id, new.path_pair_id
        previous = self.pending.folders.unscanned(old)
        retired = self.pending.folders.mirror(key)
        controller, candidate = self.moves.controller, self.candidate
        if (pair is None or retired is None or key not in self.pending.folders
                or old.local_present or old.local_size is not None or new.local_present
                or old.explicitly_stopped or new.explicitly_stopped or new.current_child_active
                or old.remote_modified_timestamp != new.remote_modified_timestamp
                or retired.custody is not None or retired.stage_adopted or candidate.choice.pair.build is not None
                or controller._path_pair_refresh.requested or self.moves.attempts.pre_admitted(key)
                or retired.binding != move_publication_binding(controller, key, pair)
                or retired.baseline[0] != controller._Controller__local_scan_process.session_token
                or candidate.model_builder.get_active_source_root(key) is not None
                or (previous is not None and previous.directory != directory)
                or candidate.retired_publication(new, retired.identity, renew_children=previous is not None) is None):
            return None
        remote, local = candidate.source_roots(new)
        if local is not None or not retired.matches_source(
                remote, controller.scans.evidence().remote_progressive, controller._Controller__remote_scan_process):
            return None
        if previous is not None:
            measured = previous.measured
        else:
            if (candidate.transfer.retired.identities.get(key) != retired.identity
                    or candidate.folders.model.published_file_job_identity(key) != retired.identity):
                return None
            prior = [r for r in candidate.transfer.progress.prior if r.file_id == key]
            if (len(prior) != 1 or prior[0].state != TransferStatus.State.RUNNING
                    or (prior[0].id, prior[0].type.value) != retired.identity):
                return None
            measured = dict(prior[0].get_active_file_transfer_states())
            if len(measured) >= 64:
                return None
        row = unscanned_mirror_children(old, new, measured)
        if row is not None:
            self.pending.folders.remember_unscanned(row, directory, measured)
        return row

    def _accepted_mirror_scan(self, new: ModelFile, retired: MirrorRetirement,
                              remote: SystemFile | None, local: SystemFile | None) -> bool:
        proof = self.moves.controller.scans.proof(new, allow_reconciled=True)
        return (proof is not None and proof[0] is local and proof[1] == retired.baseline[0]
                and proof[2] > retired.baseline[1] and verified_complete_transfer_tree(remote, local) is not None)

    def _deferred_mirror(self, old: ModelFile, new: ModelFile) -> ModelFile | None:
        key, pair = new.file_id, new.path_pair_id
        retired = self.pending.folders.mirror(key)
        controller = self.moves.controller
        terminal = self._terminal_mirror(new)
        # A first Local visit can see the directory before any leaf checkpoint.
        # Only a later, independently verified tree can supersede that zero.
        initial = (old.local_present and new.local_present and old.local_size == new.local_size == 0
                   and old.local_modified_timestamp == new.local_modified_timestamp
                   and old.local_created_timestamp == new.local_created_timestamp)
        active_zero = initial and new.state == ModelFile.State.DEFAULT and key in self.pending.folders
        waiting = ((new.state == ModelFile.State.DOWNLOADING or active_zero) and not new.complete_local_coverage
                   and new.local_size is not None and new.remote_size is not None
                   and (initial or 0 < new.local_size < new.remote_size))
        if retired is None or not (terminal or waiting):
            return None
        published = self._mirror_owner(old, new, retired)
        if published is None:
            return None
        remote, local = self.candidate.source_roots(new)
        accepted = terminal and self._accepted_mirror_scan(new, retired, remote, local)
        verified = accepted
        decision = "accepted_local" if verified else "retained_unverified"
        covered = True if verified else None
        if not verified:
            scans = self.candidate.folders.local_scans()
            if scans is not None and not scans.has_root_move_invalidation(pair, new.name):
                covered = pair in self.candidate.evidence.remote_pairs or controller.scans.remote_covered(new)
                if (waiting and local is None) or (terminal and (not covered or local is None)):
                    verified = self._mirror_preview(
                        old, new, retired, remote, local, scans, terminal=terminal, covered=covered,
                    )
                    if verified:
                        decision = "refresh_corroborated" if terminal else "unread_active"
                if not verified and not active_zero and covered:
                    process = controller._Controller__local_scan_process
                    if isinstance(process, ScannerProcess):
                        staged = process.published_local_directory(pair, new.name, retired.baseline)
                        verified = (staged is not None and staged.size == new.remote_size
                                    and verified_complete_transfer_tree(remote, staged) is not None)
                        if verified:
                            decision = "unread_local"
        if initial and not verified:
            self._trace_mirror(old, retired, "declined", covered)
            return None
        if not (verified or published.is_stoppable or published.downloading_speed is not None
                or published.eta is not None):
            self._trace_mirror(old, retired, "declined", covered)
            return None
        # The current census excludes any overlapping owner. Descendants
        # can still inherit Stop from the running parent in the old snapshot.
        # A scan-only zero tree would also re-enable commands on its children.
        row = (new if initial and not active_zero else old).detached_snapshot()
        row.transferred_size, row.download_progress = published.transferred_size, published.download_progress
        pending = [row]
        while pending:
            item = pending.pop()
            item.downloading_speed = item.eta = None
            item.is_stoppable = False
            pending.extend(item.iter_children())
        if verified:
            if accepted and old.local_size and old.local_size < new.remote_size:
                self._adopt_mirror_children(row, new)
            if (initial and not active_zero and retired.custody
                    and retired.matches_source(remote, controller.scans.evidence().remote_progressive,
                                               controller._Controller__remote_scan_process)):
                retain_queued_measurement(old, row, retired.custody)
            row.local_size = new.remote_size
            row.local_present = True
            row.complete_local_coverage = row.final_move_pending = True
            row.display_size_total = row.display_transferred_size = new.remote_size
        self._trace_mirror(old, retired, decision, covered)
        return row

    def _adopt_mirror_children(self, row: ModelFile, new: ModelFile) -> None:
        """A verified root can still carry children from the last running poll."""
        if (row.child_count >= 64 or new.child_count != row.child_count
                or any(c.is_dir or c.explicitly_stopped or c.current_child_active or c.final_move_succeeded
                       or c.state not in (ModelFile.State.QUEUED, ModelFile.State.DOWNLOADING)
                       for c in row.iter_children())
                or any(c.is_dir or c.current_child_active or c.state != ModelFile.State.DOWNLOADING
                       for c in new.iter_children())):
            return
        # Check the candidate independently. Root verification alone cannot
        # prove that these are the original, fully staged child transfers.
        current = new.detached_snapshot()
        if not self.candidate.folders.retired_children(current, recovery=True):
            return
        verified = {c.file_id: c for c in current.iter_children() if c.state == ModelFile.State.DEFAULT}
        if any((leaf := verified.get(c.file_id)) is None or leaf.remote_size != c.remote_size
               or leaf.remote_modified_timestamp != c.remote_modified_timestamp for c in row.iter_children()):
            return
        for child in row.iter_children():
            leaf = verified[child.file_id]
            child.local_present, child.local_size = leaf.local_present, leaf.local_size
            child.local_created_timestamp = leaf.local_created_timestamp
            child.local_modified_timestamp = leaf.local_modified_timestamp
            child.complete_local_coverage = leaf.complete_local_coverage
            child.state = leaf.state
            child.transferred_size = child.download_progress = None

    def _file_handoff(self, old: ModelFile, new: ModelFile) -> bool:
        key = new.file_id
        if (self.pending.regular.record(key) is None or not unchanged_stage(old, new)
                or self.candidate.choice.pair.build is not None
                or key in self.candidate.evidence.poll.active or new.name in self.candidate.evidence.poll.unscoped
                or key in self.moves.parked or key in self.moves.recovering
                or key in self.moves.markers.persist.final_move_succeeded_file_names
                or self.candidate.local_source(key, new)[0] == "final"
                or self.moves.placements.stopped(new.full_path, new.path_pair_id)):
            return False
        return project_regular_handoff(
            old, new, self.pending.regular, regular_authority(self.moves.controller, self.pending),
            self.candidate, self.moves.controller._Controller__pending_completion_progress.record(key),
        )

    def settle_retained_regular(self) -> None:
        # A retained PGET reading can render identically to the previous
        # running row. Join its retirement before computing the diff, or the
        # first observation and even its placement can bypass the handoff.
        candidate = self.candidate
        if candidate.choice.pair.build is not None:
            return
        for key in self.pending.snapshot().file_ids:
            if self.pending.regular.record(key) is None:
                continue
            try:
                new = candidate.new_model.get_file(key)
                old = candidate.folders.model.get_file(key)
            except ModelError:
                continue
            if new is not old and new.file_id == key and new.state == ModelFile.State.DOWNLOADING:
                self._file_handoff(old, new)

    def prepare(self,
            change: ModelDiff.Change, old_file: Optional[ModelFile], new_file: Optional[ModelFile],
    ) -> Optional[PreparedDiff]:
        pending = self.pending
        if (change == ModelDiff.Change.UPDATED and old_file is not None and new_file is not None
                and new_file.is_dir and new_file.state == ModelFile.State.DEFAULT and new_file.local_size == 0
                and new_file.file_id in pending.folders
                and new_file.file_id not in self.moves.parked and new_file.file_id not in self.moves.recovering):
            row = self._deferred_mirror(old_file, new_file)
            if row is not None:
                return PreparedDiff("not_called", False, False, presentation_only=row)
        if new_file is not None and new_file.file_id in self.omitted:
            row = self.omitted[new_file.file_id]
            return None if row == old_file else PreparedDiff("not_called", False, False, presentation_only=row)
        folder_missing_from_scan = (
            isinstance(new_file, ModelFile) and new_file.parent is None and new_file.is_dir
            and new_file.state == ModelFile.State.DEFAULT and new_file.local_size is None
            and self.candidate.allows(new_file.file_id)
            and pending.contains_scope(new_file.full_path, new_file.path_pair_id)
            and new_file.file_id not in self.moves.recovering
        )
        folder_evidence, directory = (
            FolderEvidence.inspect(new_file, self.moves.resolve_folder) if folder_missing_from_scan
            else (FolderEvidence.UNKNOWN, None)
        )
        staged_partial = (
            new_file is not None and new_file.file_id in self.moves.staged_partial
            and new_file.file_id not in self.moves.parked
            and pending.contains_scope(new_file.full_path, new_file.path_pair_id)
        )
        if new_file is not None and retains_activity(
            old_file, new_file, folder_evidence, staged_partial,
            lambda path, pair: self.moves.controller._Controller__is_explicitly_stopped(path, pair),
            awaiting_scan=staged_partial and (
                self._awaiting_folder_scan(new_file)
                or self.moves.controller.placement_continuity.anchored_child(new_file) is True
            ),
        ):
            new_file.state = ModelFile.State.DOWNLOADING

        if old_file is not None and new_file is not None and self._file_handoff(old_file, new_file):
            floor_disposition, floor_reset = "not_called", False
        else:
            floor_disposition, floor_reset = prepare_diff_floor(
                change, old_file, new_file, terminalized=self.moves.parked,
                remember=self.moves.remember, clear=partial(clear_floor, self.moves.controller),
                apply=self.candidate.transfer.progress.apply_floor,
            )

        if self.moves.pending.join is not None and isinstance(new_file, ModelFile) and \
                new_file.file_id == self.moves.pending.file_id:
            self.moves.pending.join["diff_visited"] = True

        reason = self.moves.placements.before_publication(
            change, new_file, origin=self.candidate.local_source,
            route=partial(self.moves.route, trace_pending_decision=self.moves.tracing),
        )
        if (reason is None and change == ModelDiff.Change.UPDATED and old_file is not None
                and new_file is not None and new_file.state == ModelFile.State.DOWNLOADING
                and ((self.candidate.transfer.evictions is not None
                      and new_file.file_id in self.candidate.transfer.evictions.file_ids)
                     or (folder_evidence is FolderEvidence.STAGED and pending.folders.unscanned(old_file) is not None))
                and new_file.file_id not in self.moves.parked and new_file.file_id not in self.moves.recovering):
            if directory is not None:
                row = self._unscanned_mirror(old_file, new_file, directory)
                if row is not None:
                    return PreparedDiff(floor_disposition, floor_reset, True, presentation_only=row)
            row = self._deferred_mirror(old_file, new_file) if new_file.is_dir else deferred_regular_row(
                old_file, new_file, self.candidate, regular_authority(self.moves.controller, pending),
            )
            if row is not None:
                return PreparedDiff(floor_disposition, floor_reset, False, presentation_only=row)
        if reason is not None:
            self.moves.deferred(new_file, reason)
            # Publishing a fully verified split does not admit a second,
            # whole-folder move or settle any child.
            if (reason == "completion_authority_missing" and change == ModelDiff.Change.UPDATED
                    and new_file is not None and new_file.is_dir and new_file.final_move_pending
                    and new_file.complete_local_coverage and new_file.state == ModelFile.State.DOWNLOADED
                    and (self._startup_placement(new_file)
                         or self.candidate.folders.moving_child(new_file.file_id, include_copy=True) is not None)):
                return PreparedDiff(floor_disposition, floor_reset, False, presentation_only=new_file)
            if (reason == "completion_authority_missing" and change == ModelDiff.Change.UPDATED
                    and old_file is not None and new_file is not None
                    and new_file.file_id not in self.moves.parked and new_file.file_id not in self.moves.recovering):
                row = self._deferred_mirror(old_file, new_file) if new_file.is_dir else deferred_regular_row(
                    old_file, new_file, self.candidate, regular_authority(self.moves.controller, pending),
                )
                if row is not None:
                    return PreparedDiff(floor_disposition, floor_reset, False, presentation_only=row)
                restored = self._recovered_children(old_file, new_file)
                if restored is not None:
                    return PreparedDiff(floor_disposition, floor_reset, False, presentation_only=restored)
            return None
        if (self.moves.pending.join is not None and new_file is not None
                and new_file.file_id == self.moves.pending.file_id and self.moves.attempts.pre_admitted(new_file.file_id)):
            self.moves.pending.join["pre_admitted"] = True

        if isinstance(new_file, ModelFile):
            self.candidate.annotate_move(new_file, old_file if isinstance(old_file, ModelFile) else None)
            if (new_file.final_move_active and new_file.is_dir and self.candidate.allows(new_file.file_id)
                    and self.moves.controller._Controller__pending_completion_progress.record(new_file.file_id).invalidated
                    and pending.contains_scope(new_file.full_path, new_file.path_pair_id)
                    and new_file.file_id not in self.candidate.evidence.poll.active
                    and new_file.name not in self.candidate.evidence.poll.unscoped):
                credit_moving_checkpoint(new_file, *self.candidate.source_roots(new_file))
        if (change == ModelDiff.Change.UPDATED and old_file is not None and new_file is not None
                and not floor_reset and new_file.file_id not in self.moves.parked
                and new_file.file_id not in self.moves.recovering):
            row = renamed_preview(old_file, new_file, self.candidate)
            if row is not None:
                return PreparedDiff(floor_disposition, False, False, presentation_only=row)
        return PreparedDiff(
            floor_disposition, floor_reset,
            folder_missing_from_scan and folder_evidence is not FolderEvidence.ABSENT,
        )

    def _recovered_children(self, old: ModelFile, new: ModelFile) -> ModelFile | None:
        if (not old.is_dir or old.file_id != new.file_id or not old.final_move_pending
                or not new.final_move_pending or not old.complete_local_coverage or not new.complete_local_coverage
                or old.explicitly_stopped or new.explicitly_stopped or old.final_move_succeeded
                or new.final_move_succeeded or new.current_child_active or new.is_stoppable or old.child_count >= 64
                or not new.is_dir or not new.remote_present or new.state != ModelFile.State.DOWNLOADED
                or new.child_count != old.child_count or new.local_size != old.local_size
                or old.remote_modified_timestamp != new.remote_modified_timestamp or old.remote_size != new.remote_size
                or self.candidate.choice.pair.build is not None or self.moves.controller._path_pair_refresh.requested
                or self.pending.folders.mirror(old.file_id) is None
                or any(c.is_dir for c in old.iter_children())
                or any(c.is_dir or c.explicitly_stopped or c.is_stoppable or c.current_child_active
                       or not c.complete_local_coverage for c in new.iter_children())
                or not any(c.state == ModelFile.State.DOWNLOADING for c in old.iter_children())):
            return None
        row = old.detached_snapshot()
        return row if self.candidate.folders.retired_children(row, recovery=True) else None

    def metadata(self, change: ModelDiff.Change, file: ModelFile, floor: str):
        if change == ModelDiff.Change.ADDED:
            return self.candidate.transfer.progress.structural_identity(file), None
        try:
            identity = self.candidate.transfer.progress.replacement_identity(
                file, lambda root: self.candidate.source_roots(root)[0],
                remote_session_replaced=lambda: bool(getattr(self.moves.controller, "_Controller__progressive_remote_scan_session_changed", False)),
                remote_changed=self.candidate.scan_wave.result.remote_touched, remote_incomplete=self.candidate.scan_wave.remote_incomplete,
            )
            return identity, self.candidate.transfer.progress.floor_context(file, "full_diff", identity, floor)
        except Exception:
            self.moves.attempts.cancel_pre_admission(file)
            raise

    def read(self, file_id: str):
        read = getattr(self.candidate.folders.model, "published_file", None)
        if not callable(read):
            raise ModelError("Published root is unavailable")
        return read(file_id), getattr(self.candidate.folders.model, "version", None)

    def details(self, old: ModelFile | None, file: ModelFile) -> dict[str, object]:
        local_failed = getattr(self.candidate.scan_wave.drain.local, "failed", None)
        remote_failed = getattr(self.candidate.scan_wave.drain.remote, "failed", None)
        details: dict[str, object] = {
            "status_snapshot_fresh": self.candidate.transfer.rows.intake.fresh,
            "status_healthy": self.candidate.transfer.rows.intake.healthy,
            "local_scan_present": self.candidate.scan_wave.drain.local is not None,
            "remote_scan_present": self.candidate.scan_wave.drain.remote is not None,
            "local_scan_healthy": not local_failed if type(local_failed) is bool else None,
            "remote_scan_healthy": not remote_failed if type(remote_failed) is bool else None,
            "local_scan_final_relevant": self.candidate.scan_wave.intake.local.final,
            "remote_scan_final_relevant": self.candidate.scan_wave.intake.remote.final,
            "joint_reconciliation_final": self.candidate.scan_wave.result.plan.final,
        }
        if file.is_dir and old is not None and (file.state == ModelFile.State.DEFAULT or old.final_move_active):
            key = file.file_id
            local = self.candidate.source_roots(file)[1]
            details["folder_handoff"] = {
                "accepted_scan_wait": key in self.pending.folders,
                "active_poll": key in self.candidate.evidence.poll.active,
                "remote_touched": (file.path_pair_id, file.name) in self.candidate.scan_wave.result.remote_touched,
                "retired_job_known": key in self.candidate.transfer.retired.identities,
                "staged_partial": key in self.moves.staged_partial,
                "recovering": key in self.moves.recovering,
                "parked": key in self.moves.parked,
                "local_source_known": local is not None,
                "local_staged": local is not None and (local.is_staging or local.has_staging_origin is True),
                "same_size": old.remote_size == file.remote_size,
                "same_modified": old.remote_modified_timestamp == file.remote_modified_timestamp,
                "prior_bytes_positive": type(old.transferred_size) is int and old.transferred_size > 0,
            }
        return details

    def retain(self, change: ModelDiff.Change, old_file: Optional[ModelFile], new_file: Optional[ModelFile]) -> bool:
        if (change == ModelDiff.Change.UPDATED and old_file is not None and new_file is not None
                and old_file.final_move_pending and not old_file.is_dir and new_file.local_size is None
                and (links := getattr(self.moves.controller, "_peer_links", None)) is not None
                and links.retains_moving(old_file, new_file) is True):
            return True
        if (change == ModelDiff.Change.UPDATED and old_file is not None and new_file is not None
                and old_file.final_move_pending and not old_file.is_dir and new_file.file_id not in self.omitted
                and new_file.file_id not in self.moves.parked and new_file.file_id not in self.moves.recovering
                and retains_unread_preview(old_file, new_file, self.candidate,
                                           regular_authority(self.moves.controller, self.pending))):
            return True
        # Preserve the committed terminal row until Local catches up.
        return (change == ModelDiff.Change.UPDATED and isinstance(old_file, ModelFile)
                and isinstance(new_file, ModelFile) and new_file.file_id in self.candidate.folders.holds
                and self.candidate.folders.retain(old_file, new_file, *self.candidate.source_roots(new_file)))

    def after(self, new_file: ModelFile, route: CompletionRoute, pending: bool) -> None:
        if not pending:
            # Publication can supersede an admission. Only a verified pending
            # attempt may move a remote-backed Stage entry.
            if new_file.remote_present and self.candidate.local_source(new_file.file_id, new_file)[0] == "staging":
                return
            self.moves.run(new_file, route)
            return
        retry_blockers = self.moves.placements.after_publication(new_file)
        if retry_blockers is not None:
            if self.moves.tracing:
                self.moves.trace.record(
                    new_file.file_id, "completion_gate_move_deferred",
                    {
                        "reason": "retry_or_failure_limit",
                        "failure_limit_reached": retry_blockers.failure_limit_reached,
                        "retry_waiting": retry_blockers.retry_waiting,
                    },
                    poll_correlation=self.candidate.transfer.observations.correlation,
                )
            return
        self.moves.run(new_file, route, trace_completion_gate=self.moves.tracing)

    def stale(self, file: ModelFile, prepared: bool) -> None:
        if prepared:
            self.moves.attempts.cancel_pre_admission(file)
        self.moves.placements.deferred.add(file.file_id)
        if not self.rebuild_requested:
            with suppress(Exception):
                self.candidate.model_builder.request_rebuild()
                self.rebuild_requested = True

    def _starts_writer(self, diff: ModelDiff) -> bool:
        old, new = diff.old_file, diff.new_file
        if (new is None or new.state != ModelFile.State.DOWNLOADING
                or (old is not None and old.state == ModelFile.State.DOWNLOADING)):
            return False
        rows = self.candidate.transfer.rows.raw_index.get(new.file_id, ())
        return (len(rows) == 1 and rows[0].state == TransferStatus.State.RUNNING
                and rows[0].path_pair_id is not None and rows[0].path_pair_id == new.path_pair_id)

    def _verified_retirement(self, diff: ModelDiff) -> bool:
        old, new = diff.old_file, diff.new_file
        if (old is None or new is None or not new.is_dir or not self._terminal_mirror(new)
                or new.file_id in self.moves.parked or new.file_id in self.moves.recovering):
            return False
        retired = self.pending.folders.mirror(new.file_id)
        return (retired is not None and self._mirror_owner(old, new, retired) is not None
                and self._accepted_mirror_scan(new, retired, *self.candidate.source_roots(new)))

    def apply(self, model_diff: Sequence[ModelDiff], pending_candidate_file_ids: set[str], warnings: bool) -> None:
        controller = self.moves.controller
        transfer = self.candidate.transfer
        model = self.candidate.folders.model
        diagnostics = self.candidate.diagnostics
        trace = self.moves.trace
        pending_completions = controller._pending_completions
        completion_progress = controller._Controller__pending_completion_progress
        persist = controller._Controller__persist
        self.moves.placements.restore()
        if transfer.evictions is not None and self.candidate.evidence.poll.active and len(model_diff) > 1:
            # Diff order follows set iteration. Let a retiring checkpoint
            # consume its available Stage proof before publishing a new
            # running peer. Preparation still rechecks the exact owner.
            retiring = transfer.evictions.file_ids

            def retiring_checkpoint(diff):
                file = diff.new_file
                if file is not None and file.is_dir and file.file_id in retiring:
                    return pending_completions.folders.mirror(file.file_id) is not None
                return (file is not None and file.file_id in retiring and not file.is_dir
                        and file.resume_checkpoint_present and (
                            file.state == ModelFile.State.DOWNLOADING
                            or (file.state == ModelFile.State.DEFAULT and file.local_size == 0))
                        and pending_completions.regular.record(file.file_id) is not None)

            model_diff = sorted(model_diff, key=retiring_checkpoint, reverse=True)
        # Local can verify a mirror on a later turn with no new evictions.
        # Only advance proven retirements past a starting writer. Preparation
        # still checks the current owner and proof after any earlier callbacks.
        if (len(model_diff) > 1 and self.candidate.evidence.poll.active and transfer.rows.intake.accepted_snapshot
                and any(pending_completions.folders.mirror(key) is not None for key in pending_candidate_file_ids)):
            for index, diff in enumerate(model_diff):
                if self._starts_writer(diff):
                    tail = sorted(model_diff[index:], key=self._verified_retirement, reverse=True)
                    model_diff = [*model_diff[:index], *tail]
                    break
        # A retained row can be structurally unchanged when another job
        # takes the slot. Offer its verified display before the peer update.
        previews = []
        for key, old, new, row in display_rows(self.candidate):
            self.omitted[key] = row
            previews.append(ModelDiff(ModelDiff.Change.UPDATED, old, new))
        # A census can recover without a structural change. Recheck the
        # unchanged pending row on this build, without asking for another
        # scan or entering the move lifecycle on a display-only difference.
        if self.candidate.choice.pair.build is None and pending_candidate_file_ids:
            for key in pending_candidate_file_ids:
                if (key in self.omitted or key in self.moves.parked or key in self.moves.recovering
                        or pending_completions.folders.mirror(key) is None):
                    continue
                try:
                    old = model.get_file(key)
                    new = self.candidate.new_model.get_file(key)
                except ModelError:
                    continue
                if (old.file_id == key and old.final_move_pending and old.child_count < 64
                        and not any(child.is_dir for child in old.iter_children()) and old == new):
                    row = self._recovered_children(old, new)
                    if row is not None:
                        self.omitted[key] = row
                        previews.append(ModelDiff(ModelDiff.Change.UPDATED, old, new))
        if previews:
            model_diff = previews + [diff for diff in model_diff
                                     if diff.new_file is None or diff.new_file.file_id not in self.omitted]

        def timed_model_diff_application():
            with _ModelFinalizationBreadcrumbSpan(
                    controller, "diff_application", transfer.observations.correlation,
            ), _ModelUpdateDurationSpan(
                    diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_LIFECYCLE_DIFF_APPLICATION,
            ):
                yield from model_diff

        publication_probe = CompletionDiffProbe(
            self.read, trace, pending_completions, completion_progress,
            transfer.progress.direct, self.details, transfer.observations.correlation,
        ) if self.moves.tracing or warnings else None
        publisher = ModelDiffPublisher(model, self.moves.replace, self.metadata, publication_probe)
        completion = ModelDiffCompletion(
            pending_completions, self.moves.attempts, self.moves.recovering,
            downloaded=lambda file_id: file_id in persist.downloaded_file_names,
            discard=self.moves.discard,
            stopped=lambda path, pair: controller._Controller__is_explicitly_stopped(path, pair),
            route=self.moves.route, move=self.after,
            trace=trace if self.moves.tracing else None,
            trace_candidates=pending_candidate_file_ids, poll_correlation=transfer.observations.correlation,
            local_scan_present=self.candidate.scan_wave.drain.local is not None,
        )
        publisher.apply_ordered(
            timed_model_diff_application(), model_current=lambda: controller._Controller__model is model,
            retain=self.retain, prepare=self.prepare, finish=completion.finish, stale=self.stale,
        )


def release_retired(moves: CandidateMoves, evict_snapshots: Callable) -> None:
    candidate = moves.candidate
    controller = moves.controller
    trace = moves.trace
    evidence = candidate.evidence
    transfer = candidate.transfer
    scan_wave = candidate.scan_wave
    model_builder = candidate.model_builder
    new_model = candidate.new_model
    completion_progress = controller._Controller__pending_completion_progress
    pending_completions = controller._pending_completions
    # Candidate collisions must be visible to the diff even on a quiet tick.
    evidence.collisions.park(
        new_model, model_builder.get_terminalizable_staging_collision_file_ids()
        if candidate.choice.pair.build is None else set(candidate.choice.pair.build.terminalizable_staging_collision_file_ids),
        pending_completions.snapshot().file_ids, selected=candidate.allows,
        comparing=lambda name, pair: controller._has_active_collision_comparison(name, pair),
        apply=moves.park_collision,
    )

    # Release only retired jobs with physical proof, before diffing the candidate.
    releases = CheckpointSources(
        new_model, model_builder, scan_wave.drain.active, evidence.gate.current_scan()[0],
        getattr(controller, "_Controller__progressive_local_scan_state", None), evidence.remote_pairs,
    ).releases(
        pending_completions, completion_progress, transfer.retired.identities,
        transfer.rows.raw_index, transfer.rows.displayed,
    )
    for key in releases:
        had_floor = completion_progress.record(key).counters is not None if moves.tracing else None
        clear_floor(controller, key, invalidate=True)
        if moves.tracing:
            trace.floor(
                key, "invalidated", "lifecycle_release", had_floor,
                poll_correlation=transfer.observations.correlation,
            )
    if releases:
        evict = getattr(model_builder, "evict_recent_live_transfer_snapshots_for_completed_file_ids", None)
        if callable(evict):
            evict_snapshots(
                evict, set(releases), reason="lifecycle_release",
                poll_correlation=transfer.observations.correlation, retired_identity_sources=transfer.retired.sources,
                checkpoint_scan=scan_wave.drain.active,
                checkpoint_retired_at={k: item.retired_at for k, item in releases.items()},
                retired_job_identities={k: item.identity for k, item in releases.items()},
                release_resumable_checkpoint_file_ids=set(releases),
            )
        for release in releases.values():
            release.clear_live_progress()


def reconcile_history(moves: CandidateMoves) -> None:
    candidate = moves.candidate
    controller = moves.controller
    archive_trace = moves.archive_trace
    if candidate.evidence.healthy:
        # Only marker removal needs both scan chunks to cover the same pair.
        marker_scopes = completed_scopes(
            set(getattr(controller, "_Controller__path_pairs_by_id", {})),
            candidate.scan_wave.drain.remote, candidate.scan_wave.drain.local,
        )
        with _ModelFinalizationBreadcrumbSpan(
            controller, "marker_reconciliation", candidate.transfer.observations.correlation,
        ), _ModelUpdateDurationSpan(
            candidate.diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_MARKER_RECONCILIATION,
        ):
            history = CompletionHistory.reconcile(candidate.new_model, moves.markers, marker_scopes)
            history.apply(moves.markers, candidate.model_builder)
            if history.final or history.downloaded:
                final_projection(controller, "sync_markers", "_sync_final_move_succeeded_files_to_model")()
            if archive_trace is not None:
                if history.deleted:
                    archive_trace.markers_removed("extracted_marker_removed", history.deleted)
                if history.downloaded:
                    archive_trace.markers_removed("downloaded_marker_removed", history.downloaded)


def publish_candidate(candidate: CandidatePublication, observation: RenderObservation, evict_snapshots: Callable,
                      trace: CompletionTrace, archive_trace: ArchiveTrace | None,
                      tracing: bool, warnings: bool) -> None:
    """Apply one ordered diff. A failed candidate never becomes the next baseline."""
    controller = candidate.folders.controller
    diagnostics = candidate.diagnostics
    model = candidate.folders.model
    model_builder = candidate.model_builder
    new_model = candidate.new_model
    choice = candidate.choice
    transfer = candidate.transfer
    pending_completions = controller._pending_completions
    moves = CandidateMoves(candidate, observation.pending, trace, archive_trace, tracing)
    with _CandidateLifecycleFallback(
            model_builder, choice.pair.build, choice.pair.commit,
            candidate.fallback,
    ), _ModelUpdateDurationSpan(
            diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_LIFECYCLE_DIFF,
    ), closing(moves.attempts):
        release_retired(moves, evict_snapshots)
        changes = CandidateDiff(moves)
        changes.settle_retained_regular()
        # Diff the new model with old model.
        with _ModelFinalizationBreadcrumbSpan(
                controller, "diff_construction", transfer.observations.correlation,
        ), _ModelUpdateDurationSpan(
                diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_LIFECYCLE_DIFF_CONSTRUCTION,
        ):
            model_diff = ModelDiffUtil.diff_models(model, new_model)
        pending_candidate_file_ids = pending_completions.snapshot().file_ids
        if tracing:
            trace_candidates(candidate, trace, moves.sources, model_diff, pending_candidate_file_ids)
        changes.apply(model_diff, pending_candidate_file_ids, warnings)
        moves.settle_pending()
        if model_diff:
            controller._auto_purge.observe(model_diff, controller._Controller__should_auto_purge_local_file)
        reconcile_history(moves)
    observation.capture(candidate)
    # Commit candidate authority before later external queues/status
    # work, so an unrelated post-lifecycle failure cannot strand the
    # only authoritative final scan in a temporary candidate.
    if choice.pair.build is not None:
        candidate.adopt(choice.pair.build)
        reason = moves.placements.rebuild_reason
        if reason is not None:
            # Rebuild after adoption so token cleanup cannot consume this request.
            record_candidate_attribution(controller, diagnostics,
                COUNTER_UNRELATED_CANDIDATE_LIFECYCLE_DEFERRED,
                "unrelated_candidate_lifecycle_deferred",
                reason,
                staged_pair_count=1,
            )
            model_builder.request_rebuild()


def finish_adoption(candidate: CandidatePublication | None, sources: SourceUpdate,
                    folders: FolderPublication, evidence: RebuildEvidence,
                    scan_wave: UpdateScans, transfer: TransferUpdate, choice: RenderChoice) -> None:
    controller = folders.controller
    model = folders.model
    if controller._auto_purge and evidence.purge_pairs:
        for file in controller._auto_purge.ready(
                evidence.purge_pairs, model.get_file, controller._Controller__should_auto_purge_local_file,
        ):
            controller._Controller__queue_delete_local_process(
                file,
                lambda path_pair_id=file.path_pair_id: (
                    force_scan_with_caller(controller._Controller__local_scan_process, caller="auto_purge")
                    if path_pair_id is None
                    else force_scan_with_caller(controller._Controller__local_scan_process, path_pair_id, caller="auto_purge")
                ),
            )

    # Update the controller status.
    if scan_wave.drain.remote is not None:
        remote_scan_failed = bool(getattr(scan_wave.drain.remote, "failed", False))
        controller._Controller__context.status.controller.latest_remote_scan_time = scan_wave.drain.remote.timestamp
        controller._Controller__context.status.controller.latest_remote_scan_failed = remote_scan_failed
        controller._Controller__context.status.controller.latest_remote_scan_error = scan_wave.drain.remote.error_message
    if scan_wave.drain.local is not None:
        controller._Controller__context.status.controller.latest_local_scan_time = scan_wave.drain.local.timestamp
    if choice.route is BuildRoute.FULL:
        assert candidate is not None
        candidate.adopt()
        # The full candidate owns the completed buckets. A disjoint Local
        # presence wave can still update the live model from its own proof.
        if (not choice.roots.eligible and isinstance(model, Model)
                and any(adoption.remote is not None for adoption in sources.adoptions.values())
                and scan_wave.drain.local is not None and not scan_wave.drain.local.failed and not scan_wave.drain.local.is_scan_final):
            peer_keys = {
                (pair_id, name) for pair_id, name in scan_wave.result.disjoint_local_presence(sources.adoptions)
                if ModelFile.build_file_id(name, pair_id) not in transfer.rows.active_ids
                and name not in evidence.poll.unscoped
            }
            if peer_keys:
                choice.roots.publish(peer_keys, folders=folders, scan_wave=scan_wave, transfer=transfer,
                                 model_builder=candidate.model_builder, evidence=evidence, after_full_build=True)
