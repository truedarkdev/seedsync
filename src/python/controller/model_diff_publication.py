"""Prepare and publish one model diff before its completion effects run."""

from __future__ import annotations

from collections.abc import Iterable, Set
from dataclasses import dataclass
from typing import TYPE_CHECKING, Callable, Protocol

from model import ActiveProgressOverlay, Model, ModelDiff, ModelFile

from .pending_completion_floor import completion_job_identity
from .pending_completion_proof import CompletionDiff, CompletionRoute

if TYPE_CHECKING:
    from .automatic_move import AutomaticMoveAttempts
    from .completion_trace import CompletionTrace
    from .direct_progress import DirectProgress
    from .pending_completion import PendingCompletions
    from .pending_completion_floor import PendingCompletionProgress


class ApplyReplacement(Protocol):
    def __call__(self, operation: Callable[[], object], *, target: str, reservation_file: ModelFile | None = None) -> object: ...


class ApplyFloor(Protocol):
    def __call__(self, file: ModelFile, prior: ModelFile | None = None, *, adding: bool = False) -> tuple[str, bool]: ...


_Metadata = tuple[tuple[int, str] | None, dict[str, object] | None]
_Publication = tuple[ModelFile | None, int | None]


def prepare_diff_floor(
        change: ModelDiff.Change, old: ModelFile | None, new: ModelFile | None, *,
        terminalized: Set[str], remember: Callable[[ModelFile], None], clear: Callable[[str], None], apply: ApplyFloor,
) -> tuple[str, bool]:
    if change == ModelDiff.Change.UPDATED and old is not None and new is not None:
        if new.file_id in terminalized:
            clear(new.file_id)
            return "invalidated", False
        remember(old)
        return apply(new, old)
    if change == ModelDiff.Change.REMOVED and old is not None:
        remember(old)
    elif change == ModelDiff.Change.ADDED and new is not None:
        return apply(new, adding=True)
    return "none", False


@dataclass(frozen=True, slots=True)
class PreparedDiff:
    floor_disposition: str
    floor_reset: bool
    folder_waiting: bool
    presentation_only: ModelFile | None = None


@dataclass(frozen=True, slots=True)
class _BeforeDiff:
    old_state: str
    candidate_state: str
    publication: _Publication


class CompletionDiffProbe:
    """Observe the committed root around one eligible replacement."""

    def __init__(
            self, read: Callable[[str], _Publication], trace: CompletionTrace, pending: PendingCompletions,
            progress: PendingCompletionProgress, direct: DirectProgress, details: Callable[[ModelFile | None, ModelFile], dict[str, object]],
            poll_correlation: str | None,
    ) -> None:
        self._read, self._trace = read, trace
        self._pending, self._progress, self._direct = pending, progress, direct
        self._details, self._poll_correlation = details, poll_correlation

    def capture(self, diff: ModelDiff, old: ModelFile | None, new: ModelFile | None) -> _BeforeDiff | None:
        if (diff.change != ModelDiff.Change.UPDATED or not isinstance(new, ModelFile)
                or new.parent is not None
                or (new.state != ModelFile.State.DEFAULT and not (
                    new.is_dir and new.state == ModelFile.State.DOWNLOADING
                    and old is not None and old.final_move_active
                ))
                or (new.complete_local_coverage is not False and not self._pending.contains_entry(
                    (new.name, new.path_pair_id, new.path_pair_name),
                ))):
            return None
        old_state = self._trace.state_name(old)
        candidate_state = self._trace.state_name(new)
        try:
            return _BeforeDiff(old_state, candidate_state, self._read(new.file_id))
        except Exception:
            return None

    def record(self, before: _BeforeDiff, file: ModelFile, prepared: PreparedDiff,
               old: ModelFile | None) -> None:
        try:
            previous, version_before = before.publication
            current, version_after = self._read(file.file_id)
            if not isinstance(current, ModelFile):
                return
            pending = self._pending.contains_entry((file.name, file.path_pair_id, file.path_pair_name))
            record = self._progress.record(file.file_id)
            provenance = record.provenance()
            publication = record.publication
            direct, file_id = self._direct, file.file_id
            overlay = direct.published.get(file_id) or direct.prior.get(file_id) or getattr(publication, "overlay", None)
            identity = (direct.published_jobs.get(file_id) or direct.prior_jobs.get(file_id)
                        or getattr(publication, "job_identity", None))
            self._trace.transition(
                previous if isinstance(previous, ModelFile) else None, current,
                {
                    "schema": "completion_gate_publication_decision.v1",
                    "raw_old_state": before.old_state,
                    "raw_candidate_state": before.candidate_state,
                    "published_before_state": self._trace.state_name(previous),
                    "published_after_state": self._trace.state_name(current),
                    "published_before_version": version_before if type(version_before) is int and version_before >= 0 else None,
                    "published_after_version": version_after if type(version_after) is int and version_after >= 0 else None,
                    "floor_disposition": prepared.floor_disposition,
                    "invalidated": provenance.invalidated,
                    "floor_reset": prepared.floor_reset,
                    "local_size_known": type(file.local_size) is int and file.local_size >= 0,
                },
                {
                    "pending_member": pending,
                    "floor_present": record.counters is not None,
                    "floor_identity_present": provenance.floor_identity is not None,
                    "publication_valid": provenance.committed,
                    "presentation_eligible": pending and (record.overlay_sourced or provenance.committed),
                    "overlay_present": isinstance(overlay, ActiveProgressOverlay),
                    "overlay_job_identity_present": completion_job_identity(identity) is not None,
                    **self._details(old, file),
                    "complete_local_coverage": file.complete_local_coverage,
                    "transferred_positive": type(file.transferred_size) is int and file.transferred_size > 0,
                    "explicit_stop": file.explicitly_stopped,
                },
                poll_correlation=self._poll_correlation,
            )
        except Exception:
            # Observation cannot change a committed publication.
            pass


class ModelDiffPublisher:
    def __init__(
            self, model: Model, replace: ApplyReplacement,
            metadata: Callable[[ModelDiff.Change, ModelFile, str], _Metadata],
            probe: CompletionDiffProbe | None = None,
    ) -> None:
        self._model, self._replace, self._metadata = model, replace, metadata
        self._probe = probe

    def apply_ordered(
            self, diffs: Iterable[ModelDiff], *,
            model_current: Callable[[], bool],
            retain: Callable[[ModelDiff.Change, ModelFile | None, ModelFile | None], bool],
            prepare: Callable[[ModelDiff.Change, ModelFile | None, ModelFile | None], PreparedDiff | None],
            finish: Callable[[ModelDiff.Change, ModelFile | None, ModelFile | None, PreparedDiff], None],
            stale: Callable[[ModelFile, bool], None],
    ) -> None:
        """Publish each current diff and its completion effects before advancing."""
        for diff in diffs:
            change = diff.change
            old, new = getattr(diff, "old_file", None), getattr(diff, "new_file", None)
            subject = new if new is not None else old
            assert subject is not None
            file_id = subject.file_id
            if not model_current() or not self._current(change, file_id, old, new):
                stale(subject, False)
                continue
            if retain(change, old, new):
                continue
            before = self._probe.capture(diff, old, new) if self._probe is not None else None
            prepared = prepare(change, old, new)
            if prepared is None:
                continue
            if prepared.presentation_only is not None:
                # This row cannot reserve, execute or settle a move. Keep
                # the candidate used by the placement cycle unchanged.
                new = prepared.presentation_only
            metadata = None
            if change == ModelDiff.Change.UPDATED:
                assert new is not None
                metadata = self._metadata(change, new, prepared.floor_disposition)
            if not model_current() or not self._current(change, file_id, old, new):
                stale(subject, True)
                continue
            self._write(change, old, new, metadata, prepared.floor_disposition)
            if before is not None and new is not None:
                assert self._probe is not None
                self._probe.record(before, new, prepared, old)
            if prepared.presentation_only is None:
                finish(change, old, new, prepared)

    def _current(self, change: ModelDiff.Change, file_id: str, old: ModelFile | None, new: ModelFile | None) -> bool:
        if new is not None and new.file_id != file_id:
            return False
        present = (self._model.has_root_file(file_id) if isinstance(self._model, Model)
                   else file_id in self._model.get_file_ids())
        if change == ModelDiff.Change.ADDED:
            return not present
        assert old is not None
        return old.file_id == file_id and present and self._model.get_file(file_id) is old

    def _write(self, change: ModelDiff.Change, old: ModelFile | None, new: ModelFile | None,
               metadata: _Metadata | None, floor: str) -> None:
        model = self._model
        if change == ModelDiff.Change.ADDED:
            assert new is not None
            self._replace(lambda: model.add_file(new, structural_job_identity=self._metadata(change, new, floor)[0]),
                          target=new.file_id, reservation_file=new)
        elif change == ModelDiff.Change.REMOVED:
            assert old is not None
            self._replace(lambda: model.remove_file(old.file_id), target=old.file_id)
        elif change == ModelDiff.Change.UPDATED:
            assert new is not None and metadata is not None
            identity, context = metadata
            self._replace(lambda: model.update_file(
                new, structural_job_identity=identity, publication_context=context,
            ), target=new.file_id, reservation_file=new)


class ModelDiffCompletion:
    """Order removal and completion handoffs after a model mutation notifies."""

    def __init__(
            self, pending: PendingCompletions, moves: AutomaticMoveAttempts, recovering: Set[str], *,
            downloaded: Callable[[str], bool],
            discard: Callable[[str], None], stopped: Callable[[str, str | None], bool],
            route: Callable[[str], CompletionRoute | None], move: Callable[[ModelFile, CompletionRoute, bool], None],
            trace: CompletionTrace | None, trace_candidates: Set[str], poll_correlation: str | None,
            local_scan_present: bool,
    ) -> None:
        self.pending, self.moves, self.recovering, self.downloaded = pending, moves, recovering, downloaded
        self.discard, self.stopped, self.route, self.move = discard, stopped, route, move
        self.trace, self.trace_candidates, self.poll_correlation = trace, trace_candidates, poll_correlation
        self.local_scan_present = local_scan_present

    def finish(self, change: ModelDiff.Change, old: ModelFile | None, new: ModelFile | None, prepared: PreparedDiff) -> None:
        if change == ModelDiff.Change.REMOVED and old is not None and self.local_scan_present and old.file_id in self.pending:
            self.discard(old.file_id)
        if new is None:
            return
        file_id = new.file_id
        completion, route, stopped = CompletionDiff.INACTIVE, None, False
        if file_id in self.pending:
            reserved = self.moves.pre_admitted_route(new)
            if old is not None or reserved is not None:
                try:
                    stopped = self.stopped(new.full_path, new.path_pair_id)
                except Exception:
                    self.moves.cancel_pre_admission(new)
                    raise
                completion = CompletionDiff.classify(
                    new, old, reserved=reserved is not None, stopped=stopped,
                    folder_waiting=prepared.folder_waiting, recovering=file_id in self.recovering,
                )
                # An engine can finish before the first local scan. A
                # status-only rebuild says nothing about local absence.
                # Preserve the established reset when previously observed
                # Local bytes have disappeared.
                if (completion is CompletionDiff.LOCAL_MISSING and not self.local_scan_present
                        and old is not None and old.local_size is None):
                    completion = CompletionDiff.EVIDENCE_MISSING
                if completion in (CompletionDiff.STOPPED, CompletionDiff.LOCAL_MISSING):
                    self.moves.cancel_pre_admission(new)
                    self.discard(file_id)
                elif completion in (CompletionDiff.TERMINAL, CompletionDiff.LOCAL_BYTES):
                    route = reserved or self.route(file_id)
        if self.trace is not None and file_id in self.trace_candidates:
            self._record(file_id, completion, proved=route is not None, stopped=stopped)
        if route is not None:
            self.move(new, route, True)
            return
        if file_id in self.pending:
            return
        downloaded = (
            change == ModelDiff.Change.ADDED and new.state == ModelFile.State.DOWNLOADED and not self.downloaded(file_id)
        ) or (change == ModelDiff.Change.UPDATED and new.state == ModelFile.State.DOWNLOADED
              and old is not None and old.state != ModelFile.State.DOWNLOADED)
        if downloaded and not self.stopped(new.full_path, new.path_pair_id):
            self.move(new, CompletionRoute.ORDINARY, False)

    def _record(self, file_id: str, completion: CompletionDiff, *, proved: bool, stopped: bool) -> None:
        reason = completion.value
        if not proved and completion is CompletionDiff.TERMINAL:
            reason = "completion_authority_missing"
        elif not proved and completion is CompletionDiff.LOCAL_BYTES:
            reason = CompletionDiff.EVIDENCE_MISSING.value
        assert self.trace is not None
        self.trace.record(
            file_id, "completion_gate_decision",
            {
                "completion_proved": proved,
                "decision": "attempt_eligible" if proved else "deferred",
                "reason": reason,
                "physical_proof": "proven" if proved else "missing",
                "exact_final_file_proof": proved,
                "pending_transition": "cleared" if proved or stopped else "retained",
                "explicit_stop": stopped,
                "terminal_outcome": "downloaded" if proved else "stopped" if stopped else "deferred",
            },
            poll_correlation=self.poll_correlation,
        )
