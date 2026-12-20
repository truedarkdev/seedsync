"""Scanner session and completed-source admission at model intake."""

from __future__ import annotations

from collections.abc import Callable, Collection, Iterator, Mapping
from contextlib import contextmanager, suppress
from dataclasses import dataclass
import os
from typing import cast

from common import Constants
from system import SystemFile

from .authority import PairId, ScanSide, ScanToken, token_parts
from .final_visibility import FinalMoveVisibility
from .progressive import _ProgressiveScanAccumulator
from .scanner_process import ScannerProcess, ScannerResult


@dataclass(frozen=True, slots=True)
class ScanSessionBinding:
    session: str | None
    previous: str | None

    @property
    def replaced(self) -> bool:
        return self.previous is not None and self.previous != self.session


class ProgressiveScanIntake:
    """Drain one scanner and admit its results against one bound accumulator."""

    def __init__(self, process: ScannerProcess, side: ScanSide) -> None:
        self.process, self.side = process, side
        self.events: list[ScannerResult] = [event for event in process.pop_results() if getattr(event, "source", None) in (None, side)]

    def apply(
            self, accumulator: _ProgressiveScanAccumulator, binding: ScanSessionBinding,
            read_configured_pairs: Callable[[], set[str] | None], *,
            local_guard: Callable[[ScannerProcess, list[ScannerResult]], object] | None = None,
            record_ingress: Callable[[list[ScannerResult]], None] | None = None,
            marker_trace: bool = False, root_trace: bool = False,
            terminal_observer: Callable[[], Callable[..., object] | None] | None = None,
            local_pair_observer: Callable[[PairId, object, set[str]], None] | None = None,
    ) -> ScannerResult | None:
        accumulator.set_session_token(binding.session)
        if self.side == "local" and local_guard is not None:
            guarded = local_guard(self.process, self.events)
            if isinstance(guarded, list):
                self.events = cast(list[ScannerResult], guarded)
        configured_pairs = read_configured_pairs()
        if record_ingress is not None and self.events:
            with suppress(Exception):
                record_ingress(self.events)
        observer = None
        if terminal_observer is not None:
            with suppress(Exception):
                observer = terminal_observer()
        result = accumulator.apply(
            self.events, configured_pairs, scoped_result=True, scan_marker_trace_enabled=marker_trace,
            scan_marker_session_reset=binding.replaced, root_shape_trace_enabled=root_trace,
            terminal_observer=observer,
            authoritative_pair_observer=local_pair_observer if self.side == "local" else None,
        )
        if result is not None:
            result.source = self.side
        if self.side == "remote" and (self.events or binding.previous != binding.session):
            self.process.set_accepted_root_fingerprints(
                accumulator.accepted_root_fingerprints() if accumulator.session_token == binding.session else {},
            )
        return result


@dataclass(frozen=True, slots=True)
class ScannerDrain:
    remote: ScannerResult | None
    local: ScannerResult | None
    active: ScannerResult | None

    @classmethod
    def take(
            cls, drain_side: Callable[[ScanSide], ScannerResult | None], drain_active: Callable[[], ScannerResult | None], *,
            sources_drained: Callable[[ScannerResult | None, ScannerResult | None], None],
    ) -> ScannerDrain:
        remote = drain_side("remote")
        local = drain_side("local")
        sources_drained(remote, local)
        return cls(remote, local, drain_active())

    @property
    def source_arrived(self) -> bool:
        return self.local is not None or self.remote is not None


@dataclass(frozen=True, slots=True)
class ActiveScanAdmission:
    raw: list[SystemFile]
    visible: list[SystemFile]
    suppressed: set[str]


def adopt_active_scan(
        result: ScannerResult, visibility: FinalMoveVisibility, adopt: Callable[[list[SystemFile]], None], *,
        observe: Callable[[ActiveScanAdmission, bool], None] | None = None,
) -> None:
    """Apply the current Active result after status has scoped its roots."""
    raw = list(result.files)
    snapshot = getattr(result, "active_snapshot", None)
    roots = list(cast(tuple[SystemFile, ...], snapshot)) if isinstance(snapshot, tuple) else raw
    # Scoped or lossy observations cannot retire an unrelated handoff by omission.
    incomplete = (bool(getattr(result, "failed", False)) or bool(getattr(result, "is_targeted_scan", False))
                  or not getattr(result, "is_scan_final", True) or bool(getattr(result, "unknown_path_pair_ids", ())))
    files, suppressed = visibility.active_roots(roots, failed=incomplete)
    if observe is None:
        adopt(files)
        return
    admission = ActiveScanAdmission(raw, files, suppressed)
    try:
        adopt(files)
    except Exception:
        with suppress(Exception):
            observe(admission, False)
        raise
    with suppress(Exception):
        observe(admission, True)


@contextmanager
def confirmed_failed_local_absences(
        process: ScannerProcess, accumulator: _ProgressiveScanAccumulator, scan: ScannerResult,
        roots: Collection[SystemFile], protected_roots: Callable[[PairId], Collection[str] | None],
        completed: Collection[tuple[PairId, str]] = (),
) -> Iterator[set[tuple[PairId, str]]]:
    """Keep the proving scanner cohort current through any authorized source retirement."""
    namespaces = scan.admitted_local_namespaces
    roots_by_pair: dict[PairId, set[str]] = {}
    for root in roots:
        if root.path_pair_id in namespaces:
            roots_by_pair.setdefault(root.path_pair_id, set()).add(root.name)
    for pair_id, root_name in completed:
        roots_by_pair.setdefault(pair_id, set()).add(root_name)
    candidates: dict[PairId, set[tuple[PairId, str]]] = {}
    for pair_id, namespace in namespaces.items():
        protected = protected_roots(pair_id)
        if protected is None:
            continue
        protected_names = {os.path.normcase(name) for name in protected}
        for root in roots_by_pair.get(pair_id, ()):
            if not root or root in (".", "..") or "/" in root or "\\" in root:
                continue
            if (pair_id, root) not in completed and accumulator.has_root_move_invalidation(pair_id, root):
                continue
            name = os.path.normcase(root)
            temporary = name + os.path.normcase(Constants.LFTP_TEMP_FILE_SUFFIX)
            if name in protected_names or any(candidate in namespace.names for candidate in (
                    name, temporary, name + ".lftp-pget-status", temporary + ".lftp-pget-status",
            )):
                continue
            candidates.setdefault(pair_id, set()).add((pair_id, root))

    retired: set[tuple[PairId, str]] = set()
    if not candidates:
        yield retired
        return
    with process.root_scan_admission_lock:
        for pair_id, missing in candidates.items():
            generation = namespaces[pair_id].generation
            authority = process.root_scan_authority_snapshot(pair_id)
            if authority is not None and authority[0] == scan.session_token and authority[2] == generation:
                retired.update(missing)
        yield retired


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
