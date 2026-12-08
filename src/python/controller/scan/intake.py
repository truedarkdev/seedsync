"""Scanner session and completed-source admission at model intake."""

from __future__ import annotations

from collections.abc import Mapping

from .authority import PairId, ScanSide, ScanToken, token_parts
from .progressive import _ProgressiveScanAccumulator
from .scanner_process import ScannerProcess, ScannerResult


def scan_session_token(process: object) -> str | None:
    """Return a usable process identity without starting scan work."""
    token = getattr(process, "session_token", None)
    return token if isinstance(token, str) and token else None


def current_pair_scan_cohort(
        process: ScannerProcess, pair_id: PairId, token: object,
) -> tuple[str, int, int] | None:
    """Return the process cohort only if it still admits this pair token."""
    session, generation = token_parts(token)
    if type(generation) is not int:
        return None
    cohort = process.root_scan_authority_snapshot(pair_id)
    if cohort is None or session != cohort[0] or not cohort[2] <= generation <= cohort[1]:
        return None
    return cohort


def fallback_side_scan_token(
        process: ScannerProcess, evidence: _ProgressiveScanAccumulator, pair_id: str, *,
        side: ScanSide, supplied: bool, result: ScannerResult | None,
        recorded_tokens: Mapping[ScanSide, Mapping[PairId, ScanToken]],
) -> tuple[ScanToken, int] | None:
    """Prove a fallback side with its token and the current admission floor."""
    token = evidence.completed_pair_token(pair_id)
    cohort = current_pair_scan_cohort(process, pair_id, token)
    if token is None or cohort is None:
        return None
    if supplied:
        if (result is None or result.failed or not result.is_scan_final
                or getattr(result, "_scan_authority_tokens_by_pair", {}).get(pair_id) != token):
            return None
    elif recorded_tokens.get(side, {}).get(pair_id) != token:
        return None
    return token, cohort[2]


def completed_source_tokens(
        result: ScannerResult | None, evidence: object, process_session: str | None,
) -> dict[PairId, ScanToken]:
    """Admit completed pair sources only while the result owns their session."""
    if result is None or bool(getattr(result, "failed", False)) or \
            not isinstance(evidence, _ProgressiveScanAccumulator) or not isinstance(process_session, str):
        return {}
    tokens = getattr(result, "_scan_authority_tokens_by_pair", None)
    if not isinstance(tokens, dict) or result.session_token != process_session or \
            evidence.session_token != process_session:
        return {}

    completed = set(getattr(result, "completed_path_pair_ids", set()))
    eligible = completed.intersection(evidence.completed_pairs()).difference(
        evidence.incomplete_pairs(), getattr(result, "unknown_path_pair_ids", set()),
    )
    admitted: dict[PairId, ScanToken] = {}
    for pair_id in eligible:
        token = tokens.get(pair_id)
        session, generation = token_parts(token)
        if session == process_session and type(generation) is int and generation >= 0:
            admitted[pair_id] = token
    return admitted
