"""Publish the authority of a scan after source and model adoption settle."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Set
from contextlib import nullcontext
from dataclasses import dataclass
from types import MappingProxyType
from typing import Literal

from .authority_state import scan_read
from .authority import PairId
from .publication import (
    ScanSidePublication, SettledScanFacts, SettledScanPublication, scan_authority_semantic_snapshot,
    scan_side_publication, stamp_scan_authority_snapshot,
)
from .reconciliation import ReconciledScan
from .scanner_process import ScannerResult


def _raw_pairs(value: object) -> frozenset[object]:
    if isinstance(value, (set, frozenset, list, tuple)):
        try:
            return frozenset(value)
        except TypeError:
            pass
    return frozenset()


def _read_pairs(read: object) -> frozenset[object]:
    if callable(read):
        try:
            return _raw_pairs(read())
        except Exception:
            pass
    return frozenset()


def _pair_ids(values: Set[object]) -> frozenset[PairId]:
    return frozenset(pair for pair in values if pair is None or isinstance(pair, str))


def _local_reconciled(controller: object) -> frozenset[object]:
    return _raw_pairs(scan_read(controller, "local", "_Controller__reconciled_local_path_pair_ids", None))


def _joint_authority(controller: object) -> bool:
    return bool(getattr(controller, "_Controller__progressive_joint_authoritative", False))


def _unknown_reader(controller: object) -> Callable[[], object] | None:
    builder = getattr(controller, "_Controller__model_builder", None)
    reader = getattr(builder, "unknown_local_path_pair_ids_snapshot", None)
    return reader if callable(reader) else None


@dataclass(frozen=True, slots=True)
class ScanPublicationBaseline:
    """Authority and Local overlay retained at the start of this update."""

    snapshot: Mapping[str, object]
    local_reconciled: frozenset[object]
    local_unknown: frozenset[PairId]
    joint_authoritative: bool

    @classmethod
    def capture(cls, controller: object) -> ScanPublicationBaseline:
        standing = scan_read(controller, "snapshot", "_Controller__scan_authority_snapshot", None)
        snapshot = dict(standing) if isinstance(standing, dict) else {}
        local_reconciled = _local_reconciled(controller)
        joint_authoritative = _joint_authority(controller)
        return cls(
            MappingProxyType(snapshot), local_reconciled,
            _pair_ids(_read_pairs(_unknown_reader(controller))), joint_authoritative,
        )


@dataclass(frozen=True, slots=True)
class SettledScanWave:
    """Received scans, reconciliation, and the overlay applied by this wave."""

    local: ScannerResult | None
    remote: ScannerResult | None
    reconciliation: ReconciledScan
    progressive_overlay: Set[PairId] | None
    revalidated_local_pairs: Set[PairId]

    def local_uncertainty(self, reader: Callable[[], object] | None) -> tuple[frozenset[PairId], frozenset[PairId]]:
        if self.progressive_overlay is not None:
            # The progressive overlay was already applied with source and scan
            # fences. A new Builder read can no longer identify that decision.
            return _pair_ids(self.reconciliation.unknown), _pair_ids(self.progressive_overlay)
        current = _pair_ids(_raw_pairs(getattr(self.local, "unknown_path_pair_ids", None)))
        return current, _pair_ids(_read_pairs(reader)) if reader is not None else current


@dataclass(frozen=True, slots=True)
class ScanModelCommit:
    """Outcome of source and model adoption before scanner authority can be published."""

    detached_local: Literal["unchanged", "adopted", "pending"] = "unchanged"
    pair: Literal["unchanged", "adopted", "candidate"] = "unchanged"
    sources_adopted: bool = False
    model: Literal["unchanged", "full", "partial"] = "unchanged"
    pair_fallback: bool = False
    active_rejection: Literal["none", "progress", "authorization"] = "none"
    staged_pair: bool = False


@dataclass(frozen=True, slots=True)
class PublishedScanAuthority:
    """A detached receipt for the settled publication."""

    decision: SettledScanPublication
    snapshot: Mapping[str, object]
    changed: bool
    unknown_local: frozenset[PairId]
    effective_local_reconciled: frozenset[object]


def _publish(
        controller: object, snapshot: dict[str, object], legacy_model: object,
) -> Mapping[str, object]:
    publish = (getattr(getattr(controller, "scan_authority", None), "publish", None)
               or getattr(controller, "_publish_scan_authority_snapshot", None))
    if callable(publish):
        return publish(snapshot)
    lock = getattr(controller, "_Controller__model_lock", None)
    with lock if lock is not None else nullcontext():
        # Older callers without a publisher use only the scalar counter if
        # they also lack the lock. The guarded compatibility path joins both.
        prior = scan_read(controller, "snapshot", "_Controller__scan_authority_snapshot", {}) if lock is not None else {}
        standing = stamp_scan_authority_snapshot(
            snapshot, getattr(controller, "_Controller__scan_authority_publication_id", 0), prior,
            getattr(legacy_model, "version", 0),
        )
        controller._Controller__scan_authority_publication_id = standing["publication_id"]
        controller._Controller__scan_authority_snapshot = dict(standing)
    return standing


def publish_settled_scan(
        controller: object, before: ScanPublicationBaseline, wave: SettledScanWave, commit: ScanModelCommit, *,
        legacy_model: object,
) -> PublishedScanAuthority | None:
    """Settle current authority after proof adoption and publish it as one snapshot."""
    if wave.local is None and wave.remote is None and commit.detached_local != "adopted":
        return None

    progressive = wave.progressive_overlay is not None
    sides = []
    evidence_by_side = []
    for side, result in (("local", wave.local), ("remote", wave.remote)):
        evidence = getattr(controller, f"_Controller__progressive_{side}_scan_state", None)
        evidence_by_side.append(evidence)
        sides.append(scan_side_publication(
            result, evidence, progressive=progressive,
            previous_generation=before.snapshot.get(f"{side}_scan_generation", 0),
            session_changed=bool(getattr(controller, f"_Controller__progressive_{side}_scan_session_changed", False)),
        ))

    comparison_proven = frozenset().union(*(
        _read_pairs(getattr(evidence, "final_comparison_proven_pairs", None)) for evidence in evidence_by_side
    ))
    return settle_scan(
        before, wave, commit, local=sides[0], remote=sides[1],
        joint_authoritative=_joint_authority(controller), local_reconciled=_local_reconciled(controller),
        uncertainty_reader=None if progressive else _unknown_reader(controller),
        comparison_count=len(comparison_proven),
        publish=lambda snapshot: _publish(controller, snapshot, legacy_model),
    )


def settle_scan(
        before: ScanPublicationBaseline, wave: SettledScanWave, commit: ScanModelCommit, *,
        local: ScanSidePublication, remote: ScanSidePublication,
        joint_authoritative: bool, local_reconciled: frozenset[object],
        uncertainty_reader: Callable[[], object] | None, comparison_count: int,
        publish: Callable[[dict[str, object]], Mapping[str, object]],
) -> PublishedScanAuthority:
    """Bind the adopted wave to its receipt without reading mutable controller state."""
    scan = wave.reconciliation
    current_unknown, unknown = wave.local_uncertainty(uncertainty_reader)
    effective = local_reconciled - unknown
    decision = SettledScanPublication.decide(
        SettledScanFacts(
            progressive=wave.progressive_overlay is not None,
            joint_final=bool(scan.plan.final),
            joint_authoritative_before=before.joint_authoritative,
            joint_authoritative_after=joint_authoritative,
            publication_required=bool(scan.plan.required),
            detached_local_adopted=commit.detached_local == "adopted",
            detached_local_waiting=commit.detached_local == "pending",
            pair_delta_applied=commit.pair == "adopted",
            pair_delta_allowed=commit.pair != "unchanged",
            pair_delta_fallback=commit.pair_fallback,
            source_buckets_adopted=commit.sources_adopted,
            full_build=commit.model == "full",
            progressive_delta_applied=commit.model == "partial",
            active_transfer_delta_rejected=commit.active_rejection != "none",
            active_delta_authorization_rejected=commit.active_rejection == "authorization",
            nonempty_bucket_count=int(bool(scan.local_files)) + int(bool(scan.remote_files)),
            staged_pair_count=int(commit.staged_pair),
            comparison_proven_count=comparison_count,
            delta_count=len(scan.touched),
            local_noop_count=len(wave.revalidated_local_pairs),
            unknown_overlay_before_count=len(before.local_unknown),
            unknown_overlay_current_count=len(current_unknown),
            unknown_overlay_after_count=len(unknown),
            raw_local_reconciliation_before_count=len(before.local_reconciled),
            raw_local_reconciliation_after_count=len(local_reconciled),
            effective_local_reconciliation_after_count=len(effective),
        ),
        local, remote,
    )
    standing = MappingProxyType(dict(publish(decision.snapshot())))
    changed = scan_authority_semantic_snapshot(standing) != scan_authority_semantic_snapshot(before.snapshot)
    return PublishedScanAuthority(decision, standing, changed, unknown, effective)
