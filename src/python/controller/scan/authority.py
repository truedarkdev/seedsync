"""Per-pair scan authority at the ModelUpdater intake boundary."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Literal


ScanSide = Literal["local", "remote"]
ScanToken = tuple[str, int]
PairId = str | None
_PAIR_COLLECTIONS = (set, frozenset, list, tuple)
_SCAN_MEMBERSHIP = {
    "scanned": "scanned_path_pair_ids",
    "completed": "completed_path_pair_ids",
    "unknown": "unknown_path_pair_ids",
    "recoverable": "recoverable_failure_path_pair_ids",
    "terminal": "terminal_failure_path_pair_ids",
}
_RECOVERABLE_REASONS = {
    "initial_local_scan_recoverable_failed": "initial_local_scan_failed",
    "initial_local_scan_recoverable_unknown": "initial_local_scan_unknown",
}


def datetime_strictly_after(left: object, right: object) -> bool | None:
    """Compare datetimes by instant, preserving local-time DST folds.

    Naive datetimes are interpreted in the process-local timezone, matching
    the existing ``datetime.now()`` timestamps used by scanner and move
    lifecycle records. Mixed naive/aware values and conversion failures are
    unknown so callers retain their conservative behavior.
    """
    if not isinstance(left, datetime) or not isinstance(right, datetime):
        return None
    try:
        left_aware = left.utcoffset() is not None
        right_aware = right.utcoffset() is not None
        if left_aware != right_aware:
            return None
        return left.astimezone(timezone.utc) > right.astimezone(timezone.utc)
    except Exception:
        return None


def external_scan_failure_reason(reason: str) -> str:
    return _RECOVERABLE_REASONS.get(reason, reason)


def token_parts(value: object) -> tuple[object, object]:
    return value if isinstance(value, tuple) and len(value) == 2 else (None, None)


def bounded_generation(value: object) -> int | None:
    return value if type(value) is int and 0 <= value <= 2**63 - 1 else None


def read_scan_token(value: object, *, nonempty: bool = True, bounded: bool = False) -> ScanToken | None:
    session, generation = token_parts(value)
    if type(session) is not str or (nonempty and not session) or type(generation) is not int:
        return None
    if bounded and bounded_generation(generation) is None:
        return None
    return session, generation


def scan_baseline(generations: object, side: ScanSide) -> object:
    if isinstance(generations, tuple) and len(generations) == 2:
        return generations[0 if side == "local" else 1]
    return None


def generation_order(generation: int, baseline: int) -> str:
    return "newer" if generation > baseline else "older" if generation < baseline else "equal"


def _freshness(token: ScanToken | None, baseline: ScanToken) -> str:
    if token is None:
        return "invalid"
    if token[0] != baseline[0]:
        return "session_mismatch"
    return generation_order(token[1], baseline[1])


@dataclass(frozen=True)
class ScanTokenMarker:
    state: str
    value: object = None
    source: str = "unknown"
    token: ScanToken | None = None


@dataclass(frozen=True)
class ScanIntentDecision:
    disposition: str
    failure_reason: str | None = None
    ignored_failure: str | None = None
    failure_marker: ScanTokenMarker = ScanTokenMarker("absent")
    selected_failure: bool | None = None
    receipt: ScanToken | None = None


class ScanAuthorityIntake:
    """Normalize one side's observation and decide updates without owning Controller state."""

    def __init__(self, side: ScanSide, result: object):
        self.side = side
        self.result = result
        self.failed = getattr(result, "failed", None)
        self.final = getattr(result, "is_scan_final", None)
        self.aggregate = (getattr(result, "session_token", None), getattr(result, "generation", None))
        self.aggregate_token = read_scan_token(self.aggregate)
        self.members = {name: getattr(result, attribute, None) for name, attribute in _SCAN_MEMBERSHIP.items()}
        self.unknown = self._members("unknown")
        self.targeted = getattr(result, "is_targeted_scan", None)
        self._authority_map = getattr(result, "_scan_authority_tokens_by_pair", None) if not self.failed else None
        self._failure_map_present, self._failure_map = self._read_failure_map(result) if self.failed else (False, None)
        self.covered: set[PairId] = set()
        self.failed_scope: set[PairId] = set()
        self.missing: set[PairId] = set()
        self.updates: dict[PairId, ScanToken] | None = None

        if self.failed:
            scope = set().union(*(self._members(name) for name in self.members))
            self.failed_scope = {value for value in scope if isinstance(value, str)}
            if scope == {None} and not self.targeted:
                self.failed_scope.add(None)
            self.mode = "failed" if self.failed_scope else "failed_scope_empty"
            return

        # A partial drain can acknowledge a completed pair only with an exact
        # token. A final legacy snapshot may acknowledge its scanned scope.
        is_final = bool(getattr(result, "is_scan_final", True))
        if not is_final and not isinstance(self._authority_map, dict):
            self.mode = "aggregate_incomplete"
        elif self.unknown and is_final:
            self.mode = "unknown"
        elif self.aggregate_token is None:
            self.mode = "invalid_result"
        else:
            self.mode = "success"
            scanned, completed = (self.members[name] for name in ("scanned", "completed"))
            self.covered = completed if isinstance(completed, set) else set()
            if is_final and isinstance(scanned, set):
                self.covered = self.covered | scanned
            self.updates = {}
            for pair_id in self.covered:
                if pair_id in self.unknown or not (pair_id is None or isinstance(pair_id, str)):
                    continue
                if isinstance(self._authority_map, dict):
                    token = read_scan_token(self._authority_map.get(pair_id), nonempty=False)
                    if token is None:
                        self.missing.add(pair_id)
                        continue
                else:
                    token = self.aggregate_token
                self.updates[pair_id] = token

    @staticmethod
    def _read_failure_map(result: object) -> tuple[bool, object]:
        try:
            attributes = vars(result)
            key = "_scan_failure_tokens_by_pair"
            return key in attributes, attributes.get(key)
        except TypeError:
            return False, None
        except Exception:
            # Unreadable exact failure evidence cannot fall back to a possibly
            # unrelated aggregate generation.
            return True, None

    def _members(self, name: str):
        values = self.members[name]
        return values if isinstance(values, _PAIR_COLLECTIONS) else ()

    def membership(self, name: str, pair_id: PairId) -> bool | None:
        values = self.members[name]
        if isinstance(values, _PAIR_COLLECTIONS):
            return pair_id in values
        return None

    @property
    def may_fail_intents(self) -> bool:
        return self.mode in ("failed", "unknown") or bool(self.missing)

    def _failure_marker(self, pair_id: PairId) -> ScanTokenMarker:
        if not self._failure_map_present:
            return ScanTokenMarker("absent", self.aggregate, "aggregate_compatibility", self.aggregate_token)
        if not isinstance(self._failure_map, dict):
            return ScanTokenMarker("invalid")
        if pair_id not in self._failure_map:
            return ScanTokenMarker("absent", source="pair")
        value = self._failure_map[pair_id]
        token = read_scan_token(value, bounded=True)
        return ScanTokenMarker("valid" if token is not None else "invalid", value, "pair", token)

    def intake_marker(self, pair_id: PairId, decision: ScanIntentDecision) -> ScanTokenMarker:
        if self.failed:
            marker = decision.failure_marker if decision.selected_failure and decision.failure_marker.source != "unknown" \
                else self._failure_marker(pair_id)
            return ScanTokenMarker(marker.state, marker.value if marker.state != "invalid" else None)
        if decision.receipt is not None and decision.disposition == "token_recorded":
            return ScanTokenMarker("valid" if isinstance(self._authority_map, dict) else "absent", decision.receipt)
        if decision.disposition == "pair_token_invalid":
            return ScanTokenMarker("invalid")
        attributes = vars(self.result)
        if "_scan_authority_tokens_by_pair" not in attributes:
            return ScanTokenMarker("absent", self.aggregate)
        if not isinstance(self._authority_map, dict):
            return ScanTokenMarker("invalid", self.aggregate)
        if pair_id not in self._authority_map:
            return ScanTokenMarker("absent")
        token = read_scan_token(self._authority_map[pair_id], bounded=True)
        return ScanTokenMarker("invalid") if token is None else ScanTokenMarker("valid", token)

    def decide(self, pair_id: PairId, phase: str, generations: object,
               previous_failure: str | None, current_token: object) -> ScanIntentDecision:
        if self.mode == "failed_scope_empty":
            return ScanIntentDecision(self.mode, selected_failure=False)
        if self.mode in ("aggregate_incomplete", "invalid_result"):
            return ScanIntentDecision(self.mode)

        baseline = read_scan_token(scan_baseline(generations, self.side), nonempty=False)
        valid_pair = pair_id is None or type(pair_id) is str
        missing_token = self.mode == "success" and valid_pair and pair_id in self.missing
        if self.mode == "success" and not missing_token:
            if not valid_pair:
                return ScanIntentDecision("invalid_result")
            if pair_id in self.unknown:
                return ScanIntentDecision("pair_unknown")
            if pair_id not in self.covered:
                return ScanIntentDecision("out_of_scope")
            token = read_scan_token(current_token, nonempty=False)
            if baseline is not None and _freshness(token, baseline) == "newer":
                return ScanIntentDecision("token_recorded", receipt=token)
            return ScanIntentDecision("token_not_fresh")

        failed = self.mode == "failed"
        affected = self.failed_scope if failed else self.missing if missing_token else self.unknown
        selected_failure = valid_pair and pair_id in affected if failed else None
        invalid_marker = "pair_token_invalid" if missing_token else None
        old_token = read_scan_token(current_token, nonempty=False) if missing_token else None
        receipt = old_token if baseline is not None and _freshness(old_token, baseline) == "newer" else None
        if phase != "initial_rescan" or (valid_pair and pair_id not in affected):
            return ScanIntentDecision(invalid_marker or "out_of_scope", selected_failure=selected_failure, receipt=receipt)
        if not valid_pair or baseline is None:
            return ScanIntentDecision(invalid_marker or "invalid_result", selected_failure=selected_failure, receipt=receipt)

        marker = self._failure_marker(pair_id) if failed else ScanTokenMarker("absent")
        if failed:
            freshness = "missing" if marker.state == "absent" and marker.source == "pair" else \
                _freshness(marker.token, baseline)
            if freshness != "newer":
                return ScanIntentDecision("failed_ignored", ignored_failure=freshness, failure_marker=marker,
                                          selected_failure=selected_failure)
        elif _freshness(self.aggregate_token, baseline) != "newer":
            return ScanIntentDecision(invalid_marker or "token_not_fresh", receipt=receipt)

        kind = "failed" if failed else "unknown"
        if missing_token:
            reason = f"initial_{self.side}_scan_token_missing"
        else:
            recoverable = self.side == "local" and pair_id in self._members("recoverable") and \
                pair_id not in self._members("terminal")
            reason = f"initial_{self.side}_scan_{'recoverable_' if recoverable else ''}{kind}"
        record_failure = previous_failure is None or (
            previous_failure in _RECOVERABLE_REASONS and reason not in _RECOVERABLE_REASONS
        )
        return ScanIntentDecision(invalid_marker or f"{kind}_{'recorded' if record_failure else 'ignored'}",
                                  reason if record_failure else None, failure_marker=marker,
                                  selected_failure=selected_failure, receipt=receipt)
