"""Join accepted scanner tokens to deferred Queue requests."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from itertools import islice

from ..queue_retry import DeferredQueueIntent
from ..persist_keys import canonical_scoped_parts
from .contract import ScannerResult
from .authority import PairId, ScanAuthorityIntake, ScanSide, ScanToken
from .authority_trace import record_scan_handoff, record_scan_readiness


def handoff_sample(intents: Iterable[DeferredQueueIntent]) -> tuple[DeferredQueueIntent, ...]:
    """Bound diagnostic work without limiting admission or failure handling."""
    return tuple(intent for intent in islice(intents, 16)
                 if isinstance(intent, DeferredQueueIntent) and type(intent.phase) is str
                 and intent.phase in ("initial_rescan", "rescan") and type(intent.file_id) is str)


def admit_scan(
        side: ScanSide, result: object, tokens: dict[PairId, ScanToken],
        intents: Mapping[str, DeferredQueueIntent], *, handoff: Callable | None = None,
        readiness: Callable | None = None, warning: Callable | None = None,
) -> None:
    intake = ScanAuthorityIntake(side, result)
    if intake.updates:
        tokens.update(intake.updates)
    if not intents or (not intake.may_fail_intents and handoff is None):
        return
    observed = handoff_sample(intents.values()) if handoff is not None else ()
    selected = {id(intent) for intent in observed}
    for intent in intents.values() if intake.may_fail_intents else observed:
        pair = intent.path_pair_id
        current = tokens.get(pair) if pair is None or type(pair) is str else None
        try:
            decision = intake.decide(pair, intent.phase, intent.rescan_generations, intent.rescan_failure_reason, current)
        except Exception:
            if intake.may_fail_intents:
                raise
            continue
        if decision.failure_reason is not None:
            # The pair failed, but the selected remote root can still have a
            # terminal receipt. Its identity and freshness are checked at handoff.
            survey = result.admitted_partial.get(pair) if side == "remote" and isinstance(result, ScannerResult) else None
            parts = canonical_scoped_parts(intent.file_id)
            path = parts[1] if parts and parts[0] == pair else intent.file_id if pair is None else None
            if (survey is not None and survey.side == side and survey.pair == pair and path
                    and (proof := survey.observe(path)) is not None and proof.state == "present"):
                continue
            intent.rescan_failure_reason = decision.failure_reason
        if readiness is not None and (decision.failure_reason or decision.ignored_failure):
            record_scan_readiness(intake, intent, decision, readiness, warning)
        if handoff is not None and id(intent) in selected:
            record_scan_handoff(intake, intent, decision, handoff)
