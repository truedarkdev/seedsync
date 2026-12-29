"""Bounded diagnostics for completion decisions. No access to transfer or publication state."""

from __future__ import annotations

from collections import OrderedDict
import json
import logging
from typing import Callable, Optional

from common.breadcrumb_trace import model_trace_enabled, opaque_trace_correlation, safe_lftp_poll_correlation
from model import ModelFile


_SIGNATURE_FIELDS = {
    "completion_mirror_children": ("decision", "retired_job_correlation"),
    "completion_mirror_preview": ("decision", "previous_local", "remote_covered", "retired_job_correlation"),
    "completion_retirement_not_detected": (
        "decision", "reason", "previous_active", "current_active", "poll_source",
        "poll_fresh", "poll_healthy", "poll_eligible", "status_membership",
    ),
    "pending_completion_move_decision": ("schema", "stage", "decision", "reason", "proof_source", "move_result"),
}


def _signature(correlation: str, message: str, details: dict[str, object]) -> tuple[str, str]:
    # Separate interleaved event families. Poll joins belong on the emitted
    # event but must not defeat deduplication for decisions that did not change.
    fields = _SIGNATURE_FIELDS.get(message)
    key = correlation
    if fields is not None:
        key += ":" + message
        details = {name: details.get(name) for name in fields}
    elif message == "pending_completion_authority_wake":
        key += ":" + message
    elif message == "staging_collision_admission":
        key += f":{message}:{details.get('site')}"
    return key, json.dumps((message, details), sort_keys=True)


class CompletionTrace:
    """A per-updater sink. Failures must leave the normal update path untouched."""

    LIMIT = 64

    def __init__(self, read_trace: Callable[[], object]) -> None:
        self._read_trace = read_trace
        self._recent: OrderedDict[str, str] = OrderedDict()

    @property
    def retained_count(self) -> int:
        return len(self._recent)

    def _sink(self, level: str):
        try:
            trace = self._read_trace()
            return trace if model_trace_enabled(trace, "completion.gate", level) else None
        except Exception:
            return None

    def enabled(self, level: str = "info") -> bool:
        return self._sink(level) is not None

    def record(
            self, file_id: str, message: str, details: dict[str, object],
            poll_correlation: Optional[str] = None, level: str = "info",
    ) -> None:
        trace = self._sink(level)
        if trace is None:
            return
        try:
            poll = safe_lftp_poll_correlation(poll_correlation)
            if poll is not None:
                details = {**details, "poll_correlation": poll}
            corr_id = f"completion:{opaque_trace_correlation(file_id)}"
            key, signature = _signature(corr_id, message, details)
            if self._recent.get(key) == signature:
                return
            trace.record(
                "model_updater", message, details,
                stage="completion_gate", event_type="diagnostic",
                category="completion.gate", level=level, corr_id=corr_id,
                flow_id=poll, trace_scope="flow",
            )
            self._recent[key] = signature
            self._recent.move_to_end(key)
            while len(self._recent) > self.LIMIT:
                self._recent.popitem(last=False)
        except Exception:
            logging.getLogger(__name__).debug("Ignoring completion-gate breadcrumb failure", exc_info=True)

    @staticmethod
    def state_name(file: object) -> str:
        """Return only the finite state vocabulary used by completion diagnostics."""
        state = getattr(file, "state", None)
        if not isinstance(state, ModelFile.State):
            return "unknown"
        name = state.name.lower()
        return name if name in {
            "default", "queued", "downloading", "downloaded", "extracting",
            "extracted", "deleted",
        } else "unknown"

    def transition(
            self,
            published_before: Optional[ModelFile], published_after: Optional[ModelFile],
            publication_decision: dict[str, object], details: dict[str, object],
            poll_correlation: Optional[str] = None,
    ) -> None:
        """Observe only published state changes, independently of placement authority."""
        if (isinstance(published_before, ModelFile) and published_before.final_move_active
                and isinstance(published_after, ModelFile) and published_after.is_dir and published_after.parent is None
                and not published_after.final_move_active and not published_after.final_move_pending
                and self.state_name(published_after) == "downloading"):
            self.record(
                published_after.file_id, "completion_folder_move_interrupted",
                {
                    "schema": "completion_folder_move_interrupted.v1",
                    "publication_decision": publication_decision,
                    "stoppable": published_after.is_stoppable,
                    "child_active": published_after.current_child_active,
                    **details,
                },
                poll_correlation=poll_correlation,
                level="warning" if not published_after.is_stoppable else "info",
            )
        if self.state_name(published_before) != "downloading" or \
                self.state_name(published_after) != "default" or \
                not isinstance(published_after, ModelFile) or published_after.parent is not None:
            return
        transferred = published_after.transferred_size
        transferred_positive = type(transferred) is int and transferred > 0
        if published_after.complete_local_coverage is not False:
            return
        if published_after.explicitly_stopped is False:
            level = "warning"
        elif published_after.explicitly_stopped is True and transferred_positive:
            level = "info"
        else:
            return
        event_details = dict(details)
        event_details["publication_decision"] = publication_decision
        self.record(
            published_after.file_id,
            "completion_gate_presentation_transition",
            {
                "schema": "completion_gate_presentation_transition.v1",
                "old_state": "downloading",
                "new_state": "default",
                **event_details,
            },
            poll_correlation=poll_correlation,
            level=level,
        )

    def floor(
            self, file_id: str, decision: str, reason: str, floor_present: Optional[bool],
            poll_correlation: Optional[str] = None,
    ) -> None:
        """Record one direct floor lifecycle decision without retaining its cause."""
        if decision not in {"invalidated", "reset", "refused"} or reason not in {
                "replacement_identity", "lifecycle_release", "explicit_stop", "zero_local",
                "missing_local",
        }:
            return
        self.record(
            file_id,
            "completion_floor_decision",
            {
                "schema": "completion_floor_decision.v1",
                "decision": decision,
                "reason": reason,
                "floor_present": floor_present,
            },
            poll_correlation=poll_correlation,
        )
