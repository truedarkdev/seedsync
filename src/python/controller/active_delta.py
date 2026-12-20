"""Admit, render and commit one active progress delta.

The controller owns selection, rendering and validated installation.
A rejected, missing or incomplete render leaves the builder dirty.
"""

from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass

from common.root_progress_trace import duration_bucket
from model import Model, ModelFile

from .active_progress_publication import (
    ActiveDeltaAuthorization as Authorization,
    active_delta_replacement_roots,
    rendered_active_delta_roots,
    selected_active_delta_roots,
)
from .model_builder import ModelBuilder
from .poll_trace import deferred_publications


@dataclass(frozen=True, slots=True)
class DeltaResult:
    file_ids: set[str] | None = None
    blocked: bool = False
    selection_rejected: bool = False
    missing_status: tuple[str, str | None] | None = None
    authorization: Authorization | None = None
    applied: bool = False
    adopted: bool = False

    @property
    def rejected(self):
        return self.blocked or self.authorization not in (None, Authorization.ACCEPTED)

    @property
    def requires_full_build(self):
        return self.authorization is not None and self.authorization.requires_full_build


def reconcile_active_delta(
        builder: ModelBuilder, model: Model, *, contains: Callable[[str], bool],
        install: Callable[[list[tuple[ModelFile, ModelFile]]], bool], eligible: bool, blocked: bool,
        diagnostics_only: bool = False, trace: bool = False, lineage: Callable[..., None] | None = None,
) -> DeltaResult:
    """Commit through install only after checking the rendering against the live model."""
    skipped = DeltaResult(blocked=blocked)
    if not eligible or (blocked and not diagnostics_only):
        return skipped
    pending = getattr(builder, "has_pending_active_transfer_delta", None)
    if not callable(pending) or not pending():
        return skipped
    if not all(callable(getattr(builder, method, None)) for method in (
        "active_transfer_delta_file_ids", "build_active_transfer_roots",
        "authorize_active_transfer_delta", "adopt_active_transfer_delta",
    )):
        return skipped

    def record(phase, details=None):
        if lineage is not None:
            with suppress(Exception):
                lineage("active_delta_" + phase, details)

    missing = None

    def observe_missing(file_id, pair_id):
        nonlocal missing
        missing = file_id, pair_id
        return {}

    instrument = trace and type(builder) is ModelBuilder
    try:
        candidates = builder.active_transfer_delta_file_ids(
            contains, status_match_evidence=observe_missing,
        ) if instrument else builder.active_transfer_delta_file_ids(contains)
    except Exception:
        return skipped
    record("selector")
    ids = selected_active_delta_roots(candidates, diagnostics_only=diagnostics_only)
    if ids is None:
        return DeltaResult(blocked=blocked, selection_rejected=True, missing_status=missing)

    stale = type(builder) is ModelBuilder and (
        builder.downloaded_timestamp_overlay_generation != model.downloaded_timestamp_overlay_generation
    )
    timing = {}

    def time_phase(phase, elapsed):
        if phase in ("selected_pair", "global_copy", "partial_build"):
            with suppress(Exception):
                timing[phase + "_duration_bucket"] = duration_bucket(elapsed)

    partial = rendered = None
    if not stale:
        try:
            render = builder.build_active_transfer_roots
            partial = render(ids, time_phase) if instrument else render(ids)
            rendered = partial.model
        except Exception:
            partial = None
    record("builder", timing)
    if partial is None or rendered is None:
        reason = Authorization.STALE_TIMESTAMP if stale else Authorization.UNRENDERED
        return DeltaResult(ids, authorization=reason)

    # Compatibility adapters may expose the live model rather than a private copy.
    private = type(rendered) is Model and rendered is not model
    roots = rendered_active_delta_roots(rendered, ids) if private else None
    applied = adopted = False
    with deferred_publications():
        try:
            accepted = bool(builder.authorize_active_transfer_delta(contains, ids, partial, model))
        except Exception:
            decision = Authorization.ERROR
        else:
            decision = Authorization.ACCEPTED if accepted else Authorization.REJECTED
        record("authorization", {"outcome": decision.lineage_outcome})
        if decision is Authorization.ACCEPTED:
            if roots is None:
                roots = rendered_active_delta_roots(rendered, ids)
            replacements = active_delta_replacement_roots(model, roots)
            if replacements:
                record("adoption")
                applied = install(replacements)
                # Equal roots still transfer cache ownership to the builder.
                builder.adopt_active_transfer_delta(model, ids, partial)
                adopted = True
    return DeltaResult(ids, authorization=decision, applied=applied, adopted=adopted)
