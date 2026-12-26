"""Admit a file once per model update, including quiet retries without a diff."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable, Iterator

from common.performance_diagnostics import (
    CANDIDATE_UNRELATED_LIFECYCLE_REASON_MULTIPLE,
    CANDIDATE_UNRELATED_LIFECYCLE_REASON_PENDING_COMPLETION,
    CANDIDATE_UNRELATED_LIFECYCLE_REASON_RETRY,
)
from model import Model, ModelDiff, ModelError, ModelFile

from .automatic_move import AutomaticMoveAttempts, AutomaticMoveMarkers
from .pending_completion_proof import CompletionRoute, TERMINAL_COMPLETION_STATES, pending_completion_subject
from .root_move_retries import RootMoveRetryBlockers


@dataclass(slots=True)
class PlacementCycle:
    model: Model
    markers: AutomaticMoveMarkers
    attempts: AutomaticMoveAttempts
    recovering: set[str]
    selected: Callable[[str], bool]
    actionable: Callable[[str], bool]
    stopped: Callable[[str, str | None], bool]
    deferred: set[str] = field(default_factory=set, init=False)
    _unselected: set[str] = field(default_factory=set, init=False)

    @property
    def rebuild_reason(self) -> str | None:
        if len(self._unselected) > 1:
            return CANDIDATE_UNRELATED_LIFECYCLE_REASON_MULTIPLE
        return next(iter(self._unselected), None)

    def restore(self) -> None:
        """Restore durable work, never giving an old count authority to move."""
        for key in self.recovering:
            self._restore_root(key)
        for key, count in self.markers.persist.move_failure_counts.items():
            if 0 < count < self.markers.failure_limit:
                if self.selected(key):
                    self._restore_root(key)
                elif self.actionable(key):
                    self._unselected.add(CANDIDATE_UNRELATED_LIFECYCLE_REASON_RETRY)

    def _restore_root(self, key: str) -> None:
        try:
            file = self.model.get_file(key)
        except ModelError:
            return
        if file.file_id == key:
            self.markers.pending.add((file.name, file.path_pair_id, file.path_pair_name))

    def _blockers(self, key: str) -> RootMoveRetryBlockers | None:
        return self.markers.retries.blockers(key, self.markers.persist.move_failure_counts, self.markers.failure_limit)

    def before_publication(
            self, change: ModelDiff.Change, file: ModelFile | None, *,
            origin: Callable[[str, ModelFile], tuple[str, int | None]],
            route: Callable[[str], CompletionRoute | None],
    ) -> str | None:
        """Reserve a terminal candidate before listeners could observe it as complete."""
        if (change not in (ModelDiff.Change.ADDED, ModelDiff.Change.UPDATED)
                or not isinstance(file, ModelFile) or file.parent is not None
                or not self.selected(file.file_id)
                or file.explicitly_stopped or file.final_move_succeeded
                or file.file_id in self.markers.persist.final_move_succeeded_file_names):
            return None
        source, _ = origin(file.file_id, file)
        if source == "final":
            return None
        discovered = not self.markers.pending.contains_scope(file.full_path, file.path_pair_id)
        if discovered:
            # A scan can discover complete-looking staging after the original
            # job was lost. An active counter alone is never a placement request.
            if (source != "staging" or not file.remote_present or file.state != ModelFile.State.DOWNLOADED
                    or file.complete_local_coverage is not True):
                return None
            self.markers.pending.add((file.full_path, file.path_pair_id, file.path_pair_name), discovered=not file.is_dir)
        terminal = file.state in TERMINAL_COMPLETION_STATES or (
            file.state == ModelFile.State.DEFAULT and file.complete_local_coverage is True
        )
        if not terminal or self.stopped(file.full_path, file.path_pair_id):
            return None
        proof = route(file.file_id)
        if proof is None:
            reason = "completion_authority_missing"
        elif self._blockers(file.file_id) is not None:
            reason = "retry_or_failure_limit"
        elif discovered:
            # A cold discovery must publish the moving row first. Pending
            # settlement rechecks its evidence after listener callbacks.
            return None
        else:
            denial = self.attempts.pre_admit(file, proof)
            if denial is None:
                return None
            reason = denial.value
        self.deferred.add(file.file_id)
        return reason

    def after_publication(self, file: ModelFile) -> RootMoveRetryBlockers | None:
        """A callback may change the retry budget after a reservation."""
        try:
            blocked = None if file.file_id in self.recovering else self._blockers(file.file_id)
        except Exception:
            self.attempts.cancel_pre_admission(file)
            raise
        if blocked is not None:
            self.attempts.cancel_pre_admission(file)
        return blocked

    def pending_moves(
            self, *, route: Callable[..., CompletionRoute | None], discard: Callable[[str], None],
            decision: Callable[[str, str, str, str, str], None],
            visit: Callable[[str], None] | None = None,
    ) -> Iterator[tuple[ModelFile, CompletionRoute]]:
        """Yield one proven move at a time. Recheck membership after each caller mutation."""
        pending = self.markers.pending
        for key in pending.snapshot().file_ids:
            if key not in pending:
                continue
            if visit is not None:
                visit(key)
            if key in self.deferred:
                decision(key, "candidate", "skipped", "prepublication_deferred", "candidate_scope")
                continue
            if not self.selected(key):
                if route(key, trace_pending_decision=True) is not None:
                    decision(key, "candidate", "deferred", "candidate_pair_unselected", "candidate_scope")
                elif not self._has_retry(key):
                    continue
                self._unselected.add(CANDIDATE_UNRELATED_LIFECYCLE_REASON_PENDING_COMPLETION)
                continue
            if self.attempts.attempted(key):
                decision(key, "candidate", "skipped", "already_attempted", "candidate_scope")
                continue
            blocked = None if key in self.recovering else self._blockers(key)
            if blocked is not None:
                decision(key, "candidate", "skipped", blocked.reason, "candidate_scope")
                continue
            file = pending_completion_subject(pending, self.model, key)
            if file is None:
                pending.invalidate_authority(key)
                decision(key, "candidate", "skipped", "model_missing", "model_lookup")
                continue
            if self.stopped(file.full_path, file.path_pair_id):
                discard(key)
                decision(key, "candidate", "cancelled", "explicit_stop", "explicit_stop")
                continue
            proof = self.attempts.pre_admitted_route(file) or route(key, trace_pending_decision=True, observed=file)
            if proof is not None:
                yield file, proof

    def _has_retry(self, key: str) -> bool:
        return (self.markers.persist.move_failure_counts.get(key, 0) > 0
                or key in self.markers.retries.deferred) and self.actionable(key)
