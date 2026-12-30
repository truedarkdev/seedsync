# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Build, replace and adopt one selected model with its own authority."""

from __future__ import annotations

from contextlib import nullcontext

import copy
import json
from typing import Callable, Optional, Sequence, TYPE_CHECKING

from common.performance_diagnostics import (
    CANDIDATE_LIFECYCLE_FALLBACK_REASON_EXCEPTION,
    COUNTER_CANDIDATE_LIFECYCLE_FALLBACK,
    DURATION_MODEL_BUILD,
    DURATION_MODEL_UPDATE_FINALIZATION_COMMAND_IDENTITY_REFRESH,
    DURATION_MODEL_UPDATE_FINALIZATION_FULL_ADOPTION,
    DURATION_MODEL_UPDATE_FINALIZATION_OVERLAY_CLEAR,
    DURATION_MODEL_UPDATE_FINALIZATION_OVERLAY_REBASE,
    DURATION_MODEL_UPDATE_FINALIZATION_PAIR_ADOPTION,
)
from model import Model, ModelError, ModelFile
from system import SystemFile

from . import private_observation
from .measured_lock import DurationSpan as _ModelUpdateDurationSpan
from .build_route import BuildRoute
from .queue_render import QueuePollReady
from .retirement_history import RetirementHistory
from .command_completion import clear_owned_floor
from .model_builder import ModelBuilder, _AuthoritativePairBuild
from .placement_commands import retry_paths_overlap

from . import update_timing
from .update_timing import _ModelFinalizationBreadcrumbSpan

from .update_scans import FolderPublication, UpdateScans
from .transfer_update import TransferUpdate
from .render_choice import RebuildEvidence
from .render_choice import record_candidate_attribution

from dataclasses import dataclass, field
from .render_choice import RenderChoice

if TYPE_CHECKING:
    from .controller import Controller


class _CandidateLifecycleFallback:
    """Make staged pair authority durable if its shared lifecycle raises."""

    def __init__(
            self, model_builder: ModelBuilder, pair_build: object, committer: object,
            attribution: Optional[Callable[[], None]] = None,
    ):
        self._model_builder = model_builder
        self._pair_build = pair_build
        self._committer = committer
        self._attribution = attribution

    def __enter__(self) -> "_CandidateLifecycleFallback":
        return self

    def __exit__(self, exc_type: object, exc_value: object, traceback: object) -> bool:
        if exc_type is None or self._pair_build is None:
            return False
        try:
            if callable(self._attribution):
                try:
                    self._attribution()
                except Exception:
                    pass
            if callable(self._committer):
                self._committer(self._pair_build)
            else:
                self._model_builder.request_rebuild()
        except Exception:
            # Preserve the original lifecycle exception and its traceback.
            pass
        return False


def _filter_actionable_move_retry_ids(
        model_builder: ModelBuilder,
        due_retry_ids: Sequence[str],
) -> tuple[list[str], set[str]]:
    """Keep due markers whose current builder sources prove retry work.

    Durable move-failure markers can outlive the model root that created them.
    A marker is actionable only when the current canonical root is either fully
    covered by the effective local source or still has an unresolved staging
    collision.  Source lookups intentionally happen before invalidating the
    global model cache so stale/non-root markers remain no-ops.
    """
    actionable_ids: list[str] = []
    collision_ids: set[str] = set()
    for file_id in due_retry_ids:
        if model_builder.has_unresolved_staging_collision(file_id):
            actionable_ids.append(file_id)
            collision_ids.add(file_id)
        elif model_builder.has_complete_local_coverage(file_id):
            actionable_ids.append(file_id)
    return actionable_ids, collision_ids


def clear_floor(
    controller: Controller, file_id: str, *, invalidate: bool = False,
) -> None:
    """Consume the exact floor, optionally fencing later old-model counter seeding."""
    clear_owned_floor(
        controller._Controller__pending_completion_progress, getattr(controller, "_Controller__model", None),
        file_id, invalidate=invalidate,
    )


class PublicationRetry:
    """Only a successful full adoption settles a failed replacement."""

    def __init__(self, controller: Controller):
        self._controller = controller
        self.pending = False

    def rearm(self, model_builder: ModelBuilder) -> None:
        try:
            model_builder.request_rebuild()
        except Exception:
            # Preserve the publication failure even when recovery fails.
            return
        already_pending = self.pending
        self.pending = True
        self.record("retry_rearmed" if already_pending else "retry_admitted")

    def record(self, outcome: str) -> None:
        """Record fixed, privacy-safe outcomes for failed model publication recovery."""
        if outcome not in {"retry_admitted", "retry_rearmed", "retry_adopted"}:
            return
        controller = self._controller
        try:
            if not update_timing._controller_breadcrumb_effectively_enabled(
                    controller, "model.candidate", "info",
            ):
                return
            recorder = getattr(getattr(controller, "events", None), "record", None)
            if callable(recorder):
                recorder(
                    stage="model",
                    message="model_publication_retry",
                    details={
                        "schema": "model_publication_retry.v1",
                        "outcome": outcome,
                    },
                    event_type="state_transition",
                    category="model.candidate",
                    level="info",
                    corr_id="model_update:aggregate",
                    trace_scope="aggregate",
                )
        except Exception:
            # Retry diagnostics are optional and cannot affect publication.
            return

    def complete(self) -> None:
        """Clear retry state only after a data candidate was actually adopted."""
        if not self.pending:
            return
        self.pending = False
        self.record("retry_adopted")


@dataclass
class CandidatePublication:
    """Bind the candidate to its exact source tokens until it has been adopted."""

    folders: FolderPublication
    model_builder: ModelBuilder
    choice: RenderChoice
    transfer: TransferUpdate
    scan_wave: UpdateScans
    evidence: RebuildEvidence
    retry: PublicationRetry
    diagnostics: object
    new_model: Model
    kind: str
    observation: private_observation.EffectiveBuildObservation | None
    applied_tokens: set[int] = field(default_factory=set)
    history: RetirementHistory = field(default_factory=RetirementHistory)

    @classmethod
    def render(cls, folders: FolderPublication, model_builder: ModelBuilder, choice: RenderChoice,
               transfer: TransferUpdate, scan_wave: UpdateScans, evidence: RebuildEvidence,
               retry: PublicationRetry, history: RetirementHistory, *, lane=None, timing=None) -> CandidatePublication:
        controller = folders.controller
        effective_observation = None
        diagnostics = getattr(getattr(controller, "_Controller__context", None), "performance_diagnostics", None)
        if choice.route is BuildRoute.PAIR:
            new_model = choice.pair.candidate
        else:
            with _ModelFinalizationBreadcrumbSpan(
                    controller, "model_build", transfer.observations.correlation,
            ):
                try:
                    started_at = diagnostics.begin_duration(DURATION_MODEL_BUILD) if diagnostics is not None else None
                except Exception:
                    started_at = None
                try:
                    full_diagnostic_ids = transfer.observations.roots(
                        current_active_ids=evidence.poll.active,
                    )
                    full_diagnostic_kwargs = {"diagnostic_target_root_ids": full_diagnostic_ids} \
                        if full_diagnostic_ids else {}
                    effective_observation = private_observation.EffectiveBuildObservation.start()
                    if effective_observation is not None:
                        full_diagnostic_kwargs.update(private_selected_root_id=effective_observation.root_id,
                                                      private_selected_callback=effective_observation.observe_inputs)
                    arguments = {**evidence.render_scope, **full_diagnostic_kwargs}
                    new_model = (lane.build(timing, arguments) if lane is not None
                                 else model_builder.build_model(**arguments))
                    if effective_observation is not None:
                        try:
                            before = effective_observation.live_snapshot(controller._Controller__model)
                            effective_observation.built(new_model, before, scan_wave.drain.local, scan_wave.drain.remote)
                        except Exception:
                            effective_observation.incomplete("terminal_effective_build")
                except QueuePollReady:
                    raise
                except Exception:
                    transfer.progress.retire_rejected()
                    raise
                finally:
                    if diagnostics is not None:
                        try:
                            diagnostics.finish_duration(DURATION_MODEL_BUILD, started_at)
                        except Exception:
                            pass
        lifecycle_publication_build_kind = (
            "authoritative_pair_candidate" if choice.route is BuildRoute.PAIR else "full_build"
        )

        return cls(folders, model_builder, choice, transfer, scan_wave, evidence, retry, diagnostics, new_model,
                   lifecycle_publication_build_kind, effective_observation, history=history)

    def annotate_move(self, file: ModelFile, previous: ModelFile | None = None) -> None:
        self.folders.annotate(self.scan_wave, file, previous)

    def retired_publication(
            self, file: ModelFile, identity: tuple[int, str], *, renew_preview: bool = False,
            renew_children: bool = False,
    ) -> ModelFile | None:
        """Only an intact, current poll can detach a previously published writer."""
        key, rows = file.file_id, self.transfer.rows
        controller = self.folders.controller
        # A synchronous status adapter can report rows without owning
        # publication epochs or a complete transfer census.
        epoch = getattr(controller, "_Controller__progress_publication_epoch", None)
        custody = getattr(controller, "_completion_custody", None)
        if type(epoch) is not int or epoch != rows.epoch or not callable(custody):
            return None
        state = controller._lftp_status
        census = state.origin(rows.epoch)
        # A healthy cached census can maintain an existing verified preview,
        # but cannot establish a retirement or start a preview.
        standing = (renew_preview or renew_children) and rows.intake.source in ("cached_retry", "cached_idle")
        # Idle intake supplies a new empty list. Only an existing child
        # measurement may survive this alias of the same authoritative census.
        idle_children = (renew_children and rows.intake.source == "cached_idle" and state.idle_authoritative
                         and rows.intake.rows == [] and state.rows == [])
        if (not (rows.intake.accepted_snapshot or standing)
                or census is None or not census.complete or census is not state.latest
                or (not idle_children and census.statuses is not rows.intake.rows) or census.unobserved
                or not custody().census_current()
                or key in rows.raw_index or key in self.evidence.poll.active
                or file.name in self.evidence.poll.unscoped
                or any(row.path_pair_id in (None, file.path_pair_id) and retry_paths_overlap(row.name, file.name)
                       for row in census.statuses)):
            return None
        published, job = self.folders.model.published_file_with_job_identity(key)
        if (published is None or published.state != ModelFile.State.DOWNLOADING
                or (renew_preview and not published.final_move_pending)
                or published.explicitly_stopped or (job is not None and job != identity)):
            return None
        return published

    def record_applied_token(self, token: object, file_id: str) -> None:
        """Only consume invalidations accounted for by this exact row."""
        matches = getattr(self.model_builder, "invalidation_token_matches_file", None)
        if isinstance(token, int) and callable(matches) and matches(token, file_id):
            self.applied_tokens.add(token)

    def fallback(self) -> None:
        record_candidate_attribution(self.folders.controller, self.diagnostics,
            COUNTER_CANDIDATE_LIFECYCLE_FALLBACK,
            "candidate_lifecycle_fallback",
            CANDIDATE_LIFECYCLE_FALLBACK_REASON_EXCEPTION,
            staged_pair_count=1,
            committer_available=callable(self.choice.pair.commit),
        )

    def replace(self,
            operation: Callable[[], object], *, target: str | None = None, reservation_file: Optional[ModelFile] = None,
            cancel: Callable[[ModelFile], None] | None = None,
    ) -> object:
        """Use the Model's one progress-provenance publication boundary."""
        try:
            return self.transfer.progress.replace(operation, target=target)
        except Exception:
            self.retry.rearm(self.model_builder)
            if reservation_file is not None and cancel is not None:
                cancel(reservation_file)
            raise

    def set_moving(self, file: ModelFile, pending: bool) -> None:
        """Publish move entry from its candidate and exit from the live root."""
        try:
            current = self.folders.model.get_file(file.file_id)
            if pending:
                if current is file and current.final_move_pending:
                    return
                # Entry publishes the candidate whose physical proof
                # admitted this move. The live root may still be an
                # older partial snapshot on the quiet completion path.
                phase_source = file
            else:
                # Copy may have released the model lock. Clear only the
                # phase on the root that is current now, preserving any
                # Stop/reset or newer lifecycle publication made while
                # the physical copy was in flight.
                if not current.final_move_pending and not current.final_move_active:
                    return
                phase_source = current
            replacement = copy.deepcopy(phase_source)
            replacement.final_move_pending = pending
            self.annotate_move(replacement)
            self.replace(lambda: self.folders.model.update_file(replacement), target=file.file_id)
        except Exception:
            # Presentation must not change move authorization or its
            # result. Keep the in-memory phase truthful if publication fails.
            try:
                if isinstance(self.folders.model, Model):
                    self.folders.model.retain_unpublished_move_pending(file.file_id, pending)
                else:
                    self.folders.model.get_file(file.file_id).final_move_pending = pending
            except Exception:
                pass

    def adopt(self, pair_build: Optional[_AuthoritativePairBuild] = None) -> None:
        try:
            if pair_build is None:
                phase, duration = "full_adoption", DURATION_MODEL_UPDATE_FINALIZATION_FULL_ADOPTION
                fallback = nullcontext()
            else:
                phase, duration = "pair_adoption", DURATION_MODEL_UPDATE_FINALIZATION_PAIR_ADOPTION
                fallback = _CandidateLifecycleFallback(
                    self.model_builder, pair_build, self.choice.pair.commit, self.fallback,
                )
            with fallback, _ModelFinalizationBreadcrumbSpan(
                    self.folders.controller, phase, self.transfer.observations.correlation,
            ), _ModelUpdateDurationSpan(self.diagnostics, duration):
                with _ModelUpdateDurationSpan(self.diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_OVERLAY_CLEAR):
                    self.transfer.progress.clear_before_adoption(self.replace)
                self.folders.model.set_tree_file_count(self.new_model.tree_file_count)
                if pair_build is None:
                    self.model_builder.adopt_applied_model(self.new_model, self.folders.model, self.applied_tokens)
                else:
                    self.choice.pair.adopt(self.folders.model, pair_build, self.applied_tokens)

                # Render metadata is adopted without advancing the live version.
                generation = getattr(self.new_model, "downloaded_timestamp_overlay_generation", None)
                setter = getattr(self.folders.model, "set_downloaded_timestamp_overlay_generation", None)
                if type(generation) is int and generation >= 0 and callable(setter):
                    with _ModelUpdateDurationSpan(self.diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_OVERLAY_REBASE):
                        setter(generation)
                if pair_build is None:
                    self.retry.complete()
                else:
                    self.choice.pair.published = self.choice.pair.adopted = True
                refresh = getattr(getattr(self.folders.controller, "command_targets", None), "refresh", None)
                if callable(refresh):
                    with _ModelUpdateDurationSpan(self.diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_COMMAND_IDENTITY_REFRESH):
                        refresh()
        except Exception:
            self.transfer.progress.retire_rejected()
            raise

    @staticmethod
    def pair_id(file_id: str) -> Optional[str]:
        try:
            value = json.loads(file_id)
        except (TypeError, ValueError):
            return None
        return value[0] if isinstance(value, list) and len(value) == 2 and \
            isinstance(value[0], str) and isinstance(value[1], str) else None

    def source_roots(self, file: ModelFile) -> tuple[Optional[SystemFile], Optional[SystemFile]]:
        if self.choice.pair.build is not None and file.path_pair_id == self.choice.pair.build.path_pair_id:
            return (self.choice.pair.build.remote_files.get(file.file_id),
                    self.choice.pair.build.local_files.get(file.file_id))
        return (self.model_builder.get_remote_source_root(file.file_id), self.model_builder.get_local_source_root(file.file_id))

    def local_source(self,
            file_id: str, candidate_file: ModelFile,
    ) -> tuple[str, Optional[int]]:
        """Read placement origin and verified mtime from the exact candidate."""
        source_model = self.new_model
        if self.choice.pair.build is not None and \
                self.pair_id(file_id) == self.choice.pair.build.path_pair_id:
            source_model = self.choice.pair.build.model
        if source_model is None:
            return "unknown", None
        try:
            if source_model.get_file(file_id) is not candidate_file:
                return "unknown", None
        except ModelError:
            return "unknown", None
        origins = getattr(source_model, "_model_builder_candidate_local_source_origins", None)
        origin = origins.get(file_id) if isinstance(origins, dict) else None
        if origin not in ("final", "staging"):
            return "unknown", None
        if (
            candidate_file.path_pair_id not in self.evidence.local_pairs
            or candidate_file.path_pair_id not in self.evidence.remote_pairs
        ):
            return origin, None
        mtimes = getattr(source_model, "_model_builder_candidate_regular_final_mtimes", None)
        mtime = mtimes.get(file_id) if isinstance(mtimes, dict) else None
        return origin, mtime if type(mtime) is int else None

    def allows(self, file_id: str) -> bool:
        return self.choice.pair.build is None or \
            self.pair_id(file_id) == self.choice.pair.build.path_pair_id

    def unrelated_retry(self, file_id: str) -> bool:
        """Keep a stale durable marker from invalidating a pair candidate.

        Candidate composition reuses unrelated live roots, so real
        retry work must return to the ordinary global lifecycle.  A
        durable failure count by itself is not work: it can outlive
        the root or its complete/collision source proof.  Reuse the
        same source-authority predicate as the normal retry gate.
        """
        actionable_ids, _ = _filter_actionable_move_retry_ids(
            self.model_builder, [file_id],
        )
        return bool(actionable_ids)
