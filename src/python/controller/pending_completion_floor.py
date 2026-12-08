"""Project a pending completion from evidence already admitted by the updater."""

from typing import Literal, NamedTuple

from model import ModelFile


_Counters = tuple[int | None, int | None]
_Reason = Literal["pending", "not_pending", "missing_local", "explicit_stop", "zero_local"]


class PendingFloorEvidence(NamedTuple):
    counters: _Counters
    pending: bool
    stored: bool = True
    presentation: bool = False
    committed: bool = False


class PendingFloorCandidate(NamedTuple):
    state: ModelFile.State
    counters: _Counters
    local_size: int | None
    remote_size: int | None
    display_size_total: int | None
    display_transferred_size: int | None
    explicitly_stopped: bool
    complete_local_coverage: bool


class PendingFloorProjection(NamedTuple):
    state: ModelFile.State
    counters: _Counters
    display_transferred_size: int | None


class PendingFloorDecision(NamedTuple):
    action: Literal["unchanged", "apply", "revoke"]
    reason: _Reason
    projection: PendingFloorProjection | None = None


def _greatest_known(previous: int | None, current: int | None) -> int | None:
    if previous is None:
        return current
    if current is None:
        return previous
    return max(previous, current)


def merge_pending_completion_counters(previous: _Counters | None, current: _Counters) -> _Counters:
    if previous is None:
        return current
    return (_greatest_known(previous[0], current[0]), _greatest_known(previous[1], current[1]))


def project_pending_completion_floor(
        candidate: PendingFloorCandidate, evidence: PendingFloorEvidence,
) -> PendingFloorDecision:
    remote_size = candidate.remote_size
    reset_reason: _Reason | None = None
    if candidate.explicitly_stopped:
        reset_reason = "explicit_stop"
    elif remote_size is not None and remote_size > 0 and candidate.local_size == 0:
        # A zero network counter is not evidence that the local file reset.
        reset_reason = "zero_local"
    if reset_reason is not None:
        return PendingFloorDecision("revoke" if evidence.stored else "unchanged", reset_reason)
    if candidate.state == ModelFile.State.DEFAULT and candidate.local_size is None:
        return PendingFloorDecision("unchanged", "missing_local")
    if not evidence.pending:
        return PendingFloorDecision("unchanged", "not_pending")

    progress, transferred = merge_pending_completion_counters(evidence.counters, candidate.counters)
    display_transferred = candidate.display_transferred_size
    if remote_size is not None:
        if transferred is not None:
            transferred = min(transferred, remote_size)
        if remote_size == 0:
            progress = None
        elif transferred is not None:
            progress = int(round(transferred * 100 / remote_size))
            # A committed publication may already have shown a coherent
            # percentage with the previous denominator. Compatibility
            # floors only carry the raw byte checkpoint across this change.
            if evidence.committed:
                progress = max(progress, evidence.counters[0] or 0)
        if candidate.display_size_total is not None:
            local_only = max(candidate.display_size_total - remote_size, 0)
            display_transferred = min((transferred or 0) + local_only, candidate.display_size_total)

    state = candidate.state
    if evidence.presentation and state == ModelFile.State.DEFAULT and (transferred or 0) > 0 and \
            not candidate.complete_local_coverage:
        state = ModelFile.State.DOWNLOADING
    return PendingFloorDecision("apply", "pending", PendingFloorProjection(
        state, (progress, transferred), display_transferred,
    ))
