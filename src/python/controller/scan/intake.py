"""Scanner session and completed-source admission at model intake."""

from __future__ import annotations

from .authority import PairId, ScanToken, token_parts
from .progressive import _ProgressiveScanAccumulator
from .scanner_process import ScannerResult


def scan_session_token(process: object) -> str | None:
    """Return a usable process identity without starting scan work."""
    token = getattr(process, "session_token", None)
    return token if isinstance(token, str) and token else None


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
