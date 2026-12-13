"""Read a manual Retry Move claim without holding scheduling locks over disk I/O."""

from __future__ import annotations

from concurrent.futures import Future
from datetime import datetime, timezone
from hashlib import sha256
import os
from typing import TYPE_CHECKING, Callable, NamedTuple

from . import collision_claim
from .collision_claim import CollisionClaim, Comparison

if TYPE_CHECKING:
    from .collision_work import CollisionWork
    from .observed_lock import ObservedLock


class _ClaimRead(NamedTuple):
    claim: CollisionClaim
    comparison: Future[Comparison]
    epoch: int

    def inspect(self) -> str:
        if not self.comparison.done():
            return "pending"
        outcome, claimed_stat, final_stat = self.comparison.result()
        if outcome in ("mismatch", "changed", "error", "over_budget"):
            return outcome
        claim = self.claim
        if outcome != "equal" or os.path.lexists(claim.original) or claim.sidecar is None or (
                collision_claim.read_sidecar(claim.sidecar) != (os.path.basename(claim.original), claim.pair_id)):
            return "unknown"
        private = collision_claim.path_signature(claim.private)
        final = collision_claim.path_signature(claim.destination)
        if (private != claim.source_signature or final != claim.destination_signature
                or not collision_claim.signatures_match(private, claimed_stat)
                or not collision_claim.signatures_match(final, final_stat)):
            return "changed"
        return "equal"


def observe_retry_claim(
        subject: str, incarnation: str, owner: CollisionWork, work_lock: ObservedLock | None,
        held: Callable[[], CollisionClaim | None], *, distinguish_busy: bool,
) -> dict[str, object]:
    def snapshot() -> _ClaimRead | str:
        if work_lock is None or not work_lock.acquire(False):
            return "unknown"
        try:
            if not owner.lock.acquire(False):
                return "busy" if distinguish_busy else "unknown"
            try:
                claim, future = owner.claim, owner.comparison
                if claim is None and future is None:
                    return "absent"
                if (not isinstance(claim, CollisionClaim) or claim is not held() or future is None
                        or claim.file_id is None or sha256(claim.file_id.encode()).hexdigest() != subject
                        or owner.settlement is not None or (owner.cancelled is not None and owner.cancelled.is_set())):
                    return "unknown"
                return _ClaimRead(claim, future, owner.epoch)
            finally:
                owner.lock.release()
        finally:
            work_lock.release()

    token = None
    read = snapshot()
    if isinstance(read, str):
        state = read
    else:
        state = "unknown"
        try:
            observed = read.inspect()
            # Even a byte-identical new comparison cannot inherit the prior proof.
            current = snapshot()
            if isinstance(current, _ClaimRead):
                if (current.claim is read.claim and current.comparison is read.comparison
                        and current.epoch == read.epoch and observed != "unknown"):
                    state = observed
                    token = sha256(os.fsencode(os.path.basename(read.claim.private))).hexdigest()
            elif current == "busy":
                state = current
        except Exception:
            state = "unknown"
    return {
        "schema": "seedsync.retry-move-claim.v1", "subject_sha256": subject,
        "incarnation": incarnation, "state": state, "claim_token": token,
        "sampled_at_utc": datetime.now(timezone.utc).isoformat(),
    }
