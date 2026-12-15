"""Choose the last trustworthy progress checkpoint when a transfer retires."""

from dataclasses import dataclass

from model import ActiveProgressOverlay, ModelFile

from .pending_completion_floor import (
    CapturedCompletionFloor, completion_job_identity, published_completion_floor_reason,
)


@dataclass(frozen=True, slots=True)
class FloorSelection:
    """One decision and the evidence already read for it. Never reread the live model for diagnostics."""

    outcome: str
    floor: CapturedCompletionFloor | None = None
    overlay: str = "absent"
    lookup: str = "not_attempted"
    candidate: str = "not_evaluated"
    published: object = None
    identity: object = None

    def evidence(self, file_id, retired, resolution) -> dict:
        job = completion_job_identity(retired)
        state = "available" if job else "invalid" if retired is not None else (
            "unknown_after_lookup_failure" if resolution == "snapshot_lookup_failed" else "absent"
        )
        counters = self.floor.counters if self.floor and self.overlay == "accepted" else (None, None)
        relation = "unknown"
        shape = "not_attempted" if self.lookup in ("not_attempted", "unavailable") else "unknown"
        eligibility = display = coverage = "unknown"
        if self.lookup == "returned_valid_shape":
            relation = "missing" if self.identity is None else "matching" if self.identity == job else "different"
            row = self.published
            shape = "absent" if row is None else "invalid"
            if isinstance(row, ModelFile):
                try:
                    present = int(row.display_size_total is not None) + int(row.display_transferred_size is not None)
                    display = ("absent", "partial", "present")[present]
                    complete = row.complete_local_coverage
                    coverage = "complete" if complete is True else "incomplete" if complete is False else "unknown"
                    reason = self.candidate if relation == "matching" else published_completion_floor_reason(row, file_id, job[1])
                    eligibility = "eligible" if reason == "eligible" else "ineligible"
                    shape = "model_file"
                except Exception:
                    shape = eligibility = display = coverage = "unknown"
        return {
            "retired_identity_state": state,
            "overlay_state": self.overlay,
            "overlay_progress_present": type(counters[0]) is int,
            "overlay_transferred_size_present": type(counters[1]) is int,
            "published_lookup": self.lookup, "published_candidate": self.candidate,
            "published_identity_relation": relation, "published_file_shape": shape,
            "published_eligibility": eligibility, "published_display_union": display,
            "published_coverage": coverage,
            "capture_source": "none" if not self.floor else "overlay" if self.overlay == "accepted" else "published_snapshot",
            "outcome": self.outcome,
        }


def select_floor(file_id, retired, overlay, overlay_identity, read_published, *, lookup_failed=False) -> FloorSelection:
    """A conflicting overlay is conclusive. Missing counters alone allow a committed snapshot."""
    state = "absent"
    if isinstance(overlay, ActiveProgressOverlay):
        identity = completion_job_identity(overlay_identity)
        if identity is None:
            return FloorSelection("overlay_identity_invalid", overlay="identity_invalid")
        if retired is not None and identity != retired:
            return FloorSelection("overlay_identity_mismatch", overlay="identity_mismatch")
        counters = (overlay.download_progress, overlay.transferred_size)
        if any(type(value) is int for value in counters):
            return FloorSelection("overlay_accepted", CapturedCompletionFloor(counters, identity), "accepted")
        state = "counters_missing"

    job = completion_job_identity(retired)
    if job is None:
        outcome = "retired_identity_invalid" if retired is not None else (
            "retired_identity_lookup_failed" if lookup_failed else "no_retired_identity"
        )
        return FloorSelection(outcome, overlay=state)
    if not callable(read_published):
        return FloorSelection("published_reader_unavailable", overlay=state, lookup="unavailable")
    try:
        pair = read_published(file_id)
    except (AttributeError, TypeError, ValueError):
        return FloorSelection("published_lookup_error", overlay=state, lookup="error")
    if not isinstance(pair, tuple) or len(pair) != 2:
        return FloorSelection("published_result_invalid_shape", overlay=state, lookup="returned_invalid_shape")

    row, identity = pair
    if row is None and identity is None:
        reason = "absent"
    elif identity != job:
        reason = "identity_mismatch"
    elif not isinstance(row, ModelFile):
        reason = "invalid_model_file"
    else:
        reason = published_completion_floor_reason(row, file_id, job[1])
    outcome = {
        "absent": "published_snapshot_absent",
        "identity_mismatch": "published_identity_mismatch",
        "eligible": "published_snapshot_accepted",
    }.get(reason, "published_snapshot_ineligible")
    floor = CapturedCompletionFloor((row.download_progress, row.transferred_size), job) if reason == "eligible" else None
    return FloorSelection(outcome, floor, state, "returned_valid_shape", reason, row, identity)
