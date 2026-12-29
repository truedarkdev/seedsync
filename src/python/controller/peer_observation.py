"""Short-lived regular placement observations for the admin performance sampler."""

from __future__ import annotations

from collections import deque
from datetime import datetime
from itertools import count
import time
from typing import TYPE_CHECKING

from common.breadcrumb_trace import MODEL_TRACE_PROCESS_SCOPE, opaque_trace_correlation, safe_lftp_poll_correlation
from common import native_poll
from common.performance_diagnostics import DEFERRED_MOVE_SOURCES
from .lock_observation import accepted_poll
from .render_admission import _stamp
from .lftp_status_intake import LFTP_STATUS_SOURCES, LftpStatusIntake

if TYPE_CHECKING:
    from .controller import Controller
    from .pending_completion_proof import CompletionPlacement, RegularSourceProof


_STEPS = frozenset({
    "route", "move", "reservation", "submit", "unsupported", "missing_remote", "no_lane",
    "closed", "no_lease", "overlap", "worker", "prepared", "owner_changed", "custody_denied",
    "proof_changed", "commit_denied", "committed", "linked", "journal_returned", "harvest", "await_poll",
})
_REASONS = frozenset({
    "local_scope_unreconciled", "remote_scope_unreconciled", "poll_unhealthy",
    "idle_unauthoritative", "active_exact_owner", "active_unscoped_owner",
    "staging_identity_unverified", "local_coverage_incomplete",
    "peer", "independent", "ordinary", "journal",
})
_RESULTS = frozenset({"COMPLETED", "ALREADY_COMPLETED", "DEFERRED", "FAILED", "NO_MOVE_APPLICABLE", "CONFLICT"})


class PeerObservations:
    """Keep immutable facts only. Never read a worker's mutable job from HTTP."""

    def __init__(self) -> None:
        self._events: deque[tuple[int, dict]] = deque(maxlen=128)
        self._sequence = count(1)
        self._polls: deque[tuple[int, dict]] = deque(maxlen=64)
        self._previews: deque[tuple[int, dict]] = deque(maxlen=64)
        self._preview_sequence = count(1)
        self._admissions: deque[tuple[int, dict]] = deque(maxlen=128)
        self._admission_sequence = count(1)
        self._requests: deque[tuple[int, dict]] = deque(maxlen=128)
        self._request_sequence = count(1)
        self._display: deque[tuple[int, dict]] = deque(maxlen=128)
        self._rebuilds: deque[tuple[int, dict]] = deque(maxlen=64)
        self._rebuild_sequence = count(1)

    def append_rebuild(self, generation: int, event: dict) -> None:
        self._rebuilds.append((generation, dict(sequence=next(self._rebuild_sequence), **event)))

    def append_display(self, generation: int, event: dict) -> None:
        # A cached handoff must not repopulate the admin view after reset.
        if any(current == generation and row["accepted_ns"] == event["accepted_ns"]
               for current, row in reversed(self._polls.copy())):
            self._display.append((generation, event))

    def append(self, generation: int, event: dict) -> None:
        self._events.append((generation, dict(sequence=next(self._sequence), **event)))

    def append_poll(self, generation: int, event: dict) -> None:
        self._polls.append((generation, event))

    def append_preview(self, generation: int, event: dict) -> None:
        self._previews.append((generation, dict(sequence=next(self._preview_sequence), **event)))

    def append_admission(self, generation: int, event: dict) -> None:
        self._admissions.append((generation, dict(sequence=next(self._admission_sequence), **event)))

    def request(self, timing, epoch, phase):
        """Only real serial submissions are recorded, including superseded reads."""
        generation = timing.get("generation")
        submitted = _stamp(timing.get("submitted_ns"))
        if type(generation) is not int or submitted is None or type(epoch) is not int:
            return
        self._requests.append((generation, {
            "sequence": next(self._request_sequence), "observed_ns": str(time.monotonic_ns()),
            "epoch": epoch, "phase": phase, "submitted_ns": submitted,
            "start_ns": _stamp(timing.get("start_ns")), "end_ns": _stamp(timing.get("end_ns")),
            "callback_ns": _stamp(timing.get("callback_ns")),
        }))

    def snapshot(self, generation: int) -> dict:
        return {
            "schema": "seedsync.peer-placement.v1",
            "process_session": opaque_trace_correlation(MODEL_TRACE_PROCESS_SCOPE),
            "limit": self._events.maxlen,
            "events": [dict(row) for current, row in self._events.copy() if current == generation],
            "display_limit": self._display.maxlen,
            "stage_display": [dict(row) for current, row in self._display.copy() if current == generation],
            "poll_limit": self._polls.maxlen,
            "native_polls": [dict(row) for current, row in self._polls.copy() if current == generation],
            "preview_limit": self._previews.maxlen,
            "render_previews": [dict(row) for current, row in self._previews.copy() if current == generation],
            "admission_limit": self._admissions.maxlen,
            "render_admissions": [
                dict(row, skipped=dict(row["skipped"]), evidence=row["evidence"] and dict(row["evidence"]))
                for current, row in self._admissions.copy() if current == generation
            ],
            "request_limit": self._requests.maxlen,
            "native_requests": [dict(row) for current, row in self._requests.copy() if current == generation],
            "rebuild_limit": self._rebuilds.maxlen,
            "deferred_rebuilds": [dict(row) for current, row in self._rebuilds.copy() if current == generation],
        }


def observe_render_preview(controller: Controller, timing, receipt, correlation, source, count, intact, *, epoch):
    """Measure a projection separately. Only normal intake records poll adoption."""
    if timing is None:
        return
    try:
        generation = controller._Controller__context.performance_diagnostics.observation_generation()
        if type(generation) is not int or timing.get("generation") != generation:
            return
        fields = {key: timing[key] for key in ("submitted_ns", "start_ns", "end_ns", "preview_started_ns",
                                              "preview_published_ns") if key in timing}
        controller.peer_observations.append_preview(generation, {
            **fields, "utc_ms": time.time_ns() // 1_000_000, "observed_ns": str(time.monotonic_ns()),
            "owner_accepted_ns": str(receipt.accepted_ns) if receipt is not None else None, "epoch": epoch,
            "poll_correlation": safe_lftp_poll_correlation(correlation),
            "fresh_build": source == "fresh_healthy", "render_source": source if source in LFTP_STATUS_SOURCES else "unknown",
            "changed": count, "continuing": intact,
        })
    except Exception:
        pass


def observe_deferred_rebuild(controller: Controller, epoch: int, intake: LftpStatusIntake,
                             **signals: bool) -> None:
    """Record an updater request, never evidence of a completed build or move."""
    try:
        diagnostics = controller._Controller__context.performance_diagnostics
        causes = tuple(name for name in DEFERRED_MOVE_SOURCES if signals.get(name) is True)
        if not causes:
            return
        for name in causes:
            diagnostics.increment("model_rebuild_" + name)
        generation = diagnostics.observation_generation()
        if type(generation) is not int:
            return
        receipt = controller._lftp_status.origin(epoch)
        controller.peer_observations.append_rebuild(generation, {
            "utc_ms": time.time_ns() // 1_000_000,
            "requested_ns": str(time.monotonic_ns()),
            "epoch": epoch,
            "source": intake.source if intake.source in LFTP_STATUS_SOURCES else "unknown",
            "accepted_ns": str(receipt.accepted_ns) if receipt is not None and receipt.statuses is intake.rows else None,
            "causes": causes,
        })
    except Exception:
        pass


def observe_peer(
        controller: Controller, key: str, step: str, *, placement: CompletionPlacement | None = None,
        regular: RegularSourceProof | None = None, recovering: bool = False,
        result: object = None, error: OSError | None = None,
) -> None:
    """Read decisions already made. Never call a proof, filesystem or ownership gate."""
    try:
        diagnostics = controller._Controller__context.performance_diagnostics
        generation = diagnostics.observation_generation()
        if type(generation) is not int or step not in _STEPS:
            return
        event = {
            "utc_ms": time.time_ns() // 1_000_000,
            "monotonic_ms": time.monotonic_ns() // 1_000_000,
            "completion_correlation": "completion:" + opaque_trace_correlation(key),
            "step": step,
        }
        if placement is not None:
            reason = placement.route.value if placement.route is not None else placement.reason
            pending = controller._pending_completions.regular
            record = pending.record(key)
            event.update(
                route=reason if reason in _REASONS else "other", recovering=recovering,
                retired=record is not None, requested=pending.requested(record), stored=pending.has_proof(key),
                current=None if regular is None else regular.receipt is not None,
                verified=None if regular is None else regular.verified,
            )
        if step in ("route", "custody_denied", "committed", "await_poll"):
            status = controller._lftp_status
            expiry = status.expires_at
            event.update(
                poll_pending=controller._Controller__lftp_owner.status_future is not None,
                poll_retry=status.retry_active, idle=status.idle_authoritative,
                poll_complete=None if status.adopted is None else status.adopted.complete,
                lease_ms=None if expiry is None else int((expiry - datetime.now()).total_seconds() * 1000),
            )
        if result is not None:
            name = getattr(result, "name", None)
            event["result"] = name if name in _RESULTS else "unknown"
        if error is not None:
            event["errno"] = error.errno if type(error.errno) is int else None
        controller.peer_observations.append(generation, event)
    except Exception:
        pass


def observe_cached_build(controller: Controller, source: str, route: str, active: bool) -> dict | None:
    """Measure only the first required candidate while the worker is outstanding."""
    try:
        if source not in ("cached_inflight", "inflight_empty"):
            return None
        timing = controller._lftp_status.native_observation
        if timing is None or controller._Controller__lftp_owner.status_future is None:
            return None
        timing["cached_builds"] = min(255, timing.get("cached_builds", 0) + 1)
        if timing["cached_builds"] == 1:
            # The operator may have disabled or reset sampling since submission.
            if route == "full":
                generation = controller._Controller__context.performance_diagnostics.observation_generation()
                if type(generation) is not int or generation != timing["generation"]:
                    return None
            timing.update(cached_route=route, cached_active=active)
            native_poll.stamp(timing, "cached_start_ns")
            return timing
    except Exception:
        pass
    return None


def observe_native_poll(controller: Controller, scope, membership) -> None:
    """Bind the serial worker's interval to this exact accepted poll."""
    intake = membership.intake
    if not intake.observation.completed:
        return
    state = controller._lftp_status
    receipt = state.latest
    if receipt is None or receipt.statuses is not intake.observation.polled_rows or receipt.epoch != scope.epoch:
        return
    timing = state.native_observation
    if not timing or "end_ns" not in timing:
        return
    origin = state.origin(scope.epoch)
    adopted = origin is not None and origin.accepted_ns == receipt.accepted_ns
    event = dict(timing, utc_ms=time.time_ns() // 1_000_000, monotonic_ms=time.monotonic_ns() // 1_000_000,
                 accepted_ns=str(receipt.accepted_ns), epoch=scope.epoch, source=intake.source,
                 poll_correlation=safe_lftp_poll_correlation(receipt.poll), adopted=adopted, complete=receipt.complete,
                 absence=membership.complete, healthy=intake.healthy, rows=len(receipt.statuses))
    if receipt.complete:
        event.pop("reason", None)
    controller.peer_observations.append_poll(timing["generation"], event)
    accepted_poll(timing["generation"], receipt.accepted_ns)


def observe_stage_display(controller: Controller, receipt, outcome: str, key: str) -> None:
    """The native poll is already immutable by the time the renderer runs."""
    try:
        generation = controller._Controller__context.performance_diagnostics.observation_generation()
        if type(generation) is not int:
            return
        controller.peer_observations.append_display(generation, {
            "accepted_ns": str(receipt.accepted_ns),
            "checked_ns": str(time.monotonic_ns()),
            "completion_correlation": "completion:" + opaque_trace_correlation(key),
            "outcome": outcome,
        })
    except Exception:
        pass
