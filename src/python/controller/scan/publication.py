"""Scanner facts shared by model authority and its publication diagnostics."""

from __future__ import annotations

from dataclasses import dataclass

from .progressive import _ProgressiveScanAccumulator
from .scanner_process import ScannerResult


def scan_generation(result: ScannerResult) -> int:
    try:
        return int(getattr(result, "generation", 0))
    except (TypeError, ValueError):
        return 0


def scan_pair_count(result: ScannerResult, field_name: str) -> int:
    values = getattr(result, field_name, ())
    try:
        return len(values)
    except TypeError:
        return 0


def scan_result_final(result: ScannerResult) -> bool:
    return bool(getattr(result, "is_scan_final", True)) and not bool(getattr(result, "failed", False)) \
        and not bool(getattr(result, "unknown_path_pair_ids", set()))


def retained_scan_complete(evidence: object) -> bool:
    """Standing completion belongs to this side and its bound session."""
    return isinstance(evidence, _ProgressiveScanAccumulator) and not evidence.incomplete_pairs() \
        and bool(evidence.completed_pairs())


@dataclass(frozen=True)
class ScanSidePublication:
    generation: int
    final: bool
    full: bool
    scanned_count: int
    completed_count: int
    unknown_count: int


def scan_side_publication(
        result: ScannerResult | None, evidence: object, *, progressive: bool,
        previous_generation: object, session_changed: bool,
) -> ScanSidePublication:
    """Describe the current row, or retain the side's standing observation."""
    if result is not None:
        return ScanSidePublication(
            max(scan_generation(result), 0),
            scan_result_final(result),
            bool(getattr(result, "is_full_snapshot", False)),
            scan_pair_count(result, "scanned_path_pair_ids"),
            scan_pair_count(result, "completed_path_pair_ids"),
            scan_pair_count(result, "unknown_path_pair_ids"),
        )
    complete = retained_scan_complete(evidence)
    generation = previous_generation if not session_changed and type(previous_generation) is int \
        and previous_generation >= 0 else 0
    return ScanSidePublication(generation, progressive and complete, complete, 0, 0, 0)
