"""Short-lived regular placement observations for the admin performance sampler."""

from __future__ import annotations

from collections import deque
from datetime import datetime
from itertools import count
import time
from typing import TYPE_CHECKING

from common.breadcrumb_trace import MODEL_TRACE_PROCESS_SCOPE, opaque_trace_correlation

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

    def append(self, generation: int, event: dict) -> None:
        self._events.append((generation, dict(sequence=next(self._sequence), **event)))

    def snapshot(self, generation: int) -> dict:
        return {
            "schema": "seedsync.peer-placement.v1",
            "process_session": opaque_trace_correlation(MODEL_TRACE_PROCESS_SCOPE),
            "limit": self._events.maxlen,
            "events": [dict(row) for current, row in self._events.copy() if current == generation],
        }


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
