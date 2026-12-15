"""Choose the reconciliation work still needed after progress publication."""

from contextlib import suppress
from enum import Enum
from heapq import nsmallest

from .active_delta import DeltaResult
from .direct_progress import DirectProgress


class BuildRoute(Enum):
    NONE = "none"
    PAIR = "candidate"
    FULL = "full"

    @property
    def required(self) -> bool:
        return self is not BuildRoute.NONE

    def trace(self, delta: DeltaResult, record) -> None:
        """A delta may have been adopted before a separate reason required a build."""
        with suppress(Exception):
            rejected = "active_delta_authorization_rejected" if delta.rejected else (
                "active_delta_selector_rejected" if delta.selection_rejected else None
            )
            ids = ()
            count = 0
            if self is BuildRoute.PAIR:
                outcome, reason, count = "authoritative_pair_candidate", "candidate_authorized", 1
            elif delta.adopted or self is BuildRoute.FULL:
                ids = nsmallest(128, delta.file_ids or ())
                count = len(ids)
                outcome, reason = ("active_delta", "adopted") if delta.adopted else (
                    "full_build", rejected or "pending_changes"
                )
            elif rejected:
                outcome, reason = "rejected", rejected
            else:
                outcome, reason = "cached", "no_pending_changes"
            for identity in ids or ("model-update",):
                record(identity, outcome=outcome, reason=reason,
                       decision="active_delta_or_full_build", target_count=count)


class BuildInputs:
    """One scan wave. Only the unknown-pair observation spans progressive publication.

    Active-only dirtiness must be read again after partial installation. Pending
    completions and Queue attempts forbid deferring an otherwise stale repaint.
    """

    def __init__(self, builder, scan):
        self._builder = builder
        self._scan = scan
        self._active_only = getattr(builder, "has_only_pending_active_transfer_delta", None)
        self._unknown_only = False
        if callable(getattr(type(builder), "has_only_pending_unknown_local_path_pairs", None)):
            with suppress(Exception):
                self._unknown_only = bool(builder.has_only_pending_unknown_local_path_pairs())

    def allows_progressive(self, has_status: bool) -> bool:
        if not (self._scan.partial and self._scan.allowed):
            return False
        if has_status:
            return callable(self._active_only) and (bool(self._active_only()) or self._unknown_only)
        return not self._builder.has_changes() or self._unknown_only

    def select(self, direct: DirectProgress, delta: DeltaResult, *, candidate: bool, retired: bool,
               progressive: bool, fresh: bool, has_pending) -> BuildRoute:
        if candidate:
            return BuildRoute.PAIR
        if retired or direct.reconcile:
            return BuildRoute.FULL
        if direct.accepted or (progressive and not delta.rejected) or not self._builder.has_changes():
            return BuildRoute.NONE
        if (delta.rejected and not delta.requires_full_build and direct.outcome != "status_identity"
                and not (self._scan.final and self._scan.required) and callable(self._active_only)
                and (self._active_only() or (self._unknown_only and not fresh)) and not has_pending()):
            return BuildRoute.NONE
        return BuildRoute.FULL
