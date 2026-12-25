"""Settle the safety overlay after the corresponding scan sources are adopted."""

from __future__ import annotations

from contextlib import ExitStack
from dataclasses import dataclass, replace
from time import monotonic
from typing import AbstractSet, Mapping, NamedTuple

from system import SystemFile

from .authority import PairId, ScanToken, read_scan_token
from .intake import completed_source_tokens, current_pair_scan_cohort
from .progressive import _ProgressiveScanAccumulator
from .scanner_process import ScannerProcess, ScannerResult


class PairSourceAdoption(NamedTuple):
    local: ScanToken | None = None
    remote: ScanToken | None = None


class CompletedPairSource(NamedTuple):
    token: ScanToken
    roots: list[SystemFile]


def completed_pair_sources(
    result: ScannerResult | None, evidence: _ProgressiveScanAccumulator | None, process_session: str | None,
) -> dict[PairId, CompletedPairSource]:
    sources = {pair: CompletedPairSource(token, [])
               for pair, token in completed_source_tokens(result, evidence, process_session).items()}
    if sources:
        for (pair, _), file in evidence.snapshot_for_pairs(set(sources)).items():
            if pair in sources:
                sources[pair].roots.append(file)
    # Install the projection without admitting the pair as healthy. The matching
    # gap index is consulted separately by every path-scoped operation.
    if (result is not None and isinstance(evidence, _ProgressiveScanAccumulator) and evidence.side == "remote" and process_session
            and result.session_token == process_session == evidence.session_token):
        for pair, _ in result.change.revisions if result.change is not None else ():
            survey = evidence.partial_inventory(pair)
            if survey is not None and getattr(result, "_scan_failure_tokens_by_pair", {}).get(pair) == survey.token:
                sources[pair] = CompletedPairSource(survey.token, list(survey.roots.values()))
    return sources


class SourceSettlementWave(NamedTuple):
    event_arrived: bool
    joint_unknown: AbstractSet[PairId]
    previous_local_reconciled: AbstractSet[PairId]
    inventory_revalidated: AbstractSet[PairId]
    adopted: Mapping[PairId, PairSourceAdoption]
    replaced_joint_sources: bool


class OverlayScans(NamedTuple):
    local: ScannerProcess
    remote: ScannerProcess
    local_evidence: _ProgressiveScanAccumulator | None
    remote_evidence: _ProgressiveScanAccumulator | None
    tokens: Mapping[str, Mapping[PairId, ScanToken]]
    local_result: ScannerResult | None
    remote_result: ScannerResult | None


class OverlayPublication(NamedTuple):
    unknown: set[PairId]
    retain_standing_local_progress: bool


class _RemoteRecheck(NamedTuple):
    remote: ScanToken
    expires_at: float


@dataclass(frozen=True)
class _RemoteOverlayReceipt:
    local: ScanToken
    recheck: _RemoteRecheck | None = None
    expired_remote: ScanToken | None = None


class RemoteRefreshOverlay:
    """Retain one receipt per overlay introduced by Remote uncertainty alone."""

    def __init__(self) -> None:
        self._receipts: dict[str, _RemoteOverlayReceipt] = {}

    def has_rechecks(self) -> bool:
        return any(receipt.recheck is not None for receipt in self._receipts.values())

    def settle(
        self, previous_unknown: AbstractSet[PairId], wave: SourceSettlementWave,
        configured: AbstractSet[str], scans: OverlayScans, admission: ExitStack, *, recheck_seconds: float,
    ) -> OverlayPublication:
        """Return the overlay while preserving any acquired scan fences in admission."""
        overlay = set(previous_unknown)
        candidates: set[PairId] = set(self._receipts)
        if wave.event_arrived:
            if wave.replaced_joint_sources:
                overlay.clear()
            overlay.update(wave.joint_unknown)
            overlay.difference_update(wave.inventory_revalidated)
            overlay.difference_update(
                pair for pair, receipt in wave.adopted.items()
                if receipt.local is not None and pair not in wave.joint_unknown
            )
            candidates.update((wave.joint_unknown - previous_unknown) & wave.previous_local_reconciled)
        candidates.intersection_update(configured)
        local, remote = scans.local_evidence, scans.remote_evidence
        if not candidates or not isinstance(scans.local, ScannerProcess) or not isinstance(scans.remote, ScannerProcess) or \
                not isinstance(local, _ProgressiveScanAccumulator) or not isinstance(remote, _ProgressiveScanAccumulator) or \
                local.session_token != scans.local.session_token or remote.session_token != scans.remote.session_token:
            self._receipts.clear()
            return OverlayPublication(overlay, False)

        local_complete = local.completed_pairs() - local.incomplete_pairs()
        remote_complete = remote.completed_pairs() - remote.incomplete_pairs()
        local_tokens, remote_tokens = scans.tokens.get("local", {}), scans.tokens.get("remote", {})
        local_failures = getattr(scans.local_result, "_scan_failure_tokens_by_pair", {})
        now = monotonic()
        standing: set[str] = set()
        receipts: dict[str, _RemoteOverlayReceipt] = {}
        for pair in candidates:
            previous = self._receipts.get(pair)
            token = read_scan_token(local_tokens.get(pair))
            if (pair not in overlay or not isinstance(local_failures, dict) or pair in local_failures
                    or local.has_pair_move_invalidations(pair) or token is None or token[1] < 0
                    or token[0] != scans.local.session_token):
                continue
            if pair not in local_complete:
                if previous is not None:
                    receipts[pair] = replace(previous, recheck=None)
                continue
            adopted = wave.adopted.get(pair)
            if previous is None:
                if pair in previous_unknown or pair in remote_complete:
                    continue
                previous = _RemoteOverlayReceipt(token)
                result = scans.remote_result
                if (result is not None and not result.failed and not result.is_scan_final
                        and current_pair_scan_cohort(scans.local, pair, token) is not None):
                    standing.add(pair)
            elif previous.local != token:
                # Only a committed Local bucket can replace the origin.
                if (previous.local[0] != token[0] or previous.local[1] >= token[1]
                        or adopted is None or adopted.local != token):
                    continue
                previous = replace(previous, local=token, recheck=None)

            if pair not in remote_complete or pair in wave.joint_unknown:
                receipts[pair] = replace(previous, recheck=None)
                continue
            remote_token = remote_tokens.get(pair)
            recheck = previous.recheck
            if recheck is not None and recheck.remote != remote_token:
                recheck = None
            if recheck is not None and recheck.expires_at <= now:
                receipts[pair] = replace(previous, recheck=None, expired_remote=recheck.remote)
                continue
            if recheck is None and remote_token is not None and adopted is not None and adopted.remote == remote_token:
                expired = previous.expired_remote
                if expired is None or expired[0] != remote_token[0] or expired[1] < remote_token[1]:
                    recheck = _RemoteRecheck(remote_token, now + recheck_seconds)
            receipts[pair] = replace(previous, recheck=recheck)

        self._receipts = receipts
        self._consume_rechecks(overlay, scans, admission)
        added = overlay - previous_unknown
        return OverlayPublication(overlay, bool(added) and added <= standing)

    def _consume_rechecks(
        self, overlay: set[PairId], scans: OverlayScans, admission: ExitStack,
    ) -> None:
        if not self.has_rechecks():
            return
        for scanner in (scans.local, scans.remote):
            lock = scanner.root_scan_admission_lock
            if not lock.acquire(blocking=False):
                return
            admission.callback(lock.release)
        for pair, receipt in tuple(self._receipts.items()):
            recheck = receipt.recheck
            if recheck is None:
                continue
            if current_pair_scan_cohort(scans.local, pair, receipt.local) is None:
                del self._receipts[pair]
            elif current_pair_scan_cohort(scans.remote, pair, recheck.remote) is not None:
                overlay.discard(pair)
                del self._receipts[pair]
            else:
                self._receipts[pair] = replace(receipt, recheck=None)


class LocalRootSources(NamedTuple):
    sources: dict[str, tuple[SystemFile, str, int]]
    route: str

    @property
    def input_known(self) -> bool:
        return self.route in ("progressive_root_sources", "progressive_root_sources_empty")


def collect_local_root_sources(
    progressive: bool, accumulator: _ProgressiveScanAccumulator | None,
    excluded_file_id: str | None,
) -> LocalRootSources:
    if not progressive:
        return LocalRootSources({}, "nonprogressive_empty")
    if not isinstance(accumulator, _ProgressiveScanAccumulator):
        return LocalRootSources({}, "accumulator_missing")
    try:
        sources = accumulator.current_root_scan_sources()
        if excluded_file_id in sources:
            sources = sources.copy()
            del sources[excluded_file_id]
    except Exception:
        return LocalRootSources({}, "source_collection_failed")
    return LocalRootSources(sources, "progressive_root_sources" if sources else "progressive_root_sources_empty")
