"""Scanner facts shared by model authority and its publication diagnostics."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Literal

from .authority import PairId
from .progressive import _ProgressiveScanAccumulator
from .contract import InventoryChange, ScannerResult


_AUTHORITY_IDENTITY_FIELDS = (
    "publication_id", "model_version", "local_scan_generation", "remote_scan_generation",
)


def scan_authority_semantic_snapshot(snapshot: object) -> dict[str, object]:
    """Exclude diagnostic identity from summary invalidation decisions."""
    if not isinstance(snapshot, Mapping):
        return {}
    return {key: value for key, value in snapshot.items() if key not in _AUTHORITY_IDENTITY_FIELDS}


def scan_authority_identity(snapshot: Mapping[str, object]) -> dict[str, object]:
    return {name: snapshot[name] for name in _AUTHORITY_IDENTITY_FIELDS}


def stamp_scan_authority_snapshot(
        snapshot: dict[str, object], prior_id: object, prior_snapshot: object, model_version: object, *,
        retain_model_version: bool = False,
) -> dict[str, object]:
    """Assign the next identity within the caller's publication transaction."""
    previous_id = prior_id if type(prior_id) is int and prior_id >= 0 else 0
    standing = prior_snapshot if isinstance(prior_snapshot, dict) else {}
    standing_id = standing.get("publication_id")
    if type(standing_id) is int and standing_id > previous_id:
        previous_id = standing_id
    if retain_model_version and (type(model_version) is not int or model_version < 0):
        model_version = standing.get("model_version")
    version = model_version if type(model_version) is int and model_version >= 0 else 0
    return {**snapshot, "publication_id": previous_id + 1, "model_version": version}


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
class ScanPublicationInput:
    result: ScannerResult | None
    accumulator: _ProgressiveScanAccumulator | None
    final: bool
    final_event_pairs: frozenset[PairId] = frozenset()
    comparison_proven: bool = True

    @classmethod
    def observe(cls, result: ScannerResult | None, evidence: object, *, progressive: bool) -> ScanPublicationInput:
        accumulator = evidence if isinstance(evidence, _ProgressiveScanAccumulator) else None
        if result is None:
            return cls(None, accumulator, progressive and retained_scan_complete(accumulator))
        if not scan_result_final(result):
            return cls(result, accumulator, False)
        pairs = frozenset(getattr(result, "completed_path_pair_ids", ()))
        compared = bool(pairs and accumulator is not None and pairs <= accumulator.final_comparison_proven_pairs())
        return cls(result, accumulator, True, pairs, compared)

    def has_progressive_evidence(self) -> bool:
        if self.accumulator is not None:
            return self.accumulator.has_session_progressive_evidence()
        return not bool(getattr(self.result, "failed", False)) and bool(getattr(self.result, "files", ()))

    def touched_keys(self) -> set[tuple[PairId, str]]:
        if self.result is None:
            return set()
        change = getattr(self.result, "change", None)
        if isinstance(change, InventoryChange):
            return set(change.touched)
        if self.accumulator is not None:
            return self.accumulator.touched_keys()
        return {(file.path_pair_id, file.name) for file in self.result.files}

    def reconciled_pairs(
            self, previous: Iterable[PairId], *, progressive: bool, session_changed: bool,
    ) -> set[PairId] | None:
        result = self.result
        if result is None and not session_changed:
            return None
        if progressive:
            if self.accumulator is not None:
                return self.accumulator.completed_pairs()
            return set(getattr(result, "completed_path_pair_ids", set()))
        scanned = getattr(result, "scanned_path_pair_ids", {None})
        unknown = getattr(result, "unknown_path_pair_ids", set())
        scanned = scanned if isinstance(scanned, set) else set()
        unknown = unknown if isinstance(unknown, set) else set()
        affected = {pair for pair in scanned | unknown if pair is None or isinstance(pair, str)}
        healthy = not bool(getattr(result, "failed", False)) and bool(getattr(result, "is_scan_final", True)) and not unknown
        covered = affected if healthy else set()
        return (set(previous) - affected) | covered if bool(getattr(result, "is_targeted_scan", False)) else covered


@dataclass(frozen=True)
class JointScanPublication:
    final: bool
    comparison_proven: bool
    required: bool
    first_partial: bool
    partial: bool
    allowed: bool
    local_noop_completion_pairs: frozenset[PairId]


def plan_joint_scan_publication(
        local: ScanPublicationInput, remote: ScanPublicationInput, *,
        progressive: bool, authoritative: bool, first_published: bool,
        unknown_pairs: set[PairId], selected_final_pairs: set[PairId] | None,
        changed_roots: bool, has_roots: bool,
) -> JointScanPublication:
    # Standing authority is independent per side. In progressive mode only
    # a fresh event can reopen the joint publication boundary.
    event_arrived = local.result is not None or remote.result is not None
    final = local.final and remote.final and (not progressive or event_arrived) and (
        not unknown_pairs or selected_final_pairs is not None and unknown_pairs.isdisjoint(selected_final_pairs)
    )
    compared = local.comparison_proven and remote.comparison_proven
    # An identical selected refresh still advances the pair's authority.
    required = (not progressive or not final or not authoritative or changed_roots
                or bool(selected_final_pairs) and any(
                    bool(getattr(side.result, "is_targeted_scan", False)) for side in (local, remote)
                ) or not compared)
    first = not authoritative and not first_published
    partial_eligible = (progressive and not final and has_roots and (first or changed_roots)
                        and local.has_progressive_evidence() and remote.has_progressive_evidence())
    partial = partial_eligible and changed_roots
    return JointScanPublication(
        final, compared, required, partial_eligible and first, partial,
        not progressive or event_arrived and (final and required or partial),
        local.final_event_pairs if not required else frozenset(),
    )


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


@dataclass(frozen=True)
class SettledScanFacts:
    """Outcomes already decided by the updater and its publication routes."""
    progressive: bool
    joint_final: bool
    joint_authoritative_before: bool
    joint_authoritative_after: bool
    publication_required: bool
    detached_local_adopted: bool
    detached_local_waiting: bool
    pair_delta_applied: bool
    pair_delta_allowed: bool
    pair_delta_fallback: bool
    source_buckets_adopted: bool
    full_build: bool
    progressive_delta_applied: bool
    active_transfer_delta_rejected: bool
    active_delta_authorization_rejected: bool
    nonempty_bucket_count: int
    staged_pair_count: int
    comparison_proven_count: int
    delta_count: int
    local_noop_count: int
    unknown_overlay_before_count: int
    unknown_overlay_current_count: int
    unknown_overlay_after_count: int
    raw_local_reconciliation_before_count: int
    raw_local_reconciliation_after_count: int
    effective_local_reconciliation_after_count: int


_PublicationOutcome = Literal["adopt", "publish", "reject", "no_op"]


def settled_scan_outcome(facts: SettledScanFacts) -> tuple[_PublicationOutcome, str]:
    """Report the final result when an attempted fast path was superseded."""
    if facts.detached_local_adopted:
        return "adopt", "detached_local_addition_adopted"
    if facts.detached_local_waiting:
        return "no_op", "detached_local_addition_pending"
    if facts.pair_delta_applied:
        return "adopt", "pair_delta_adopted"
    if facts.source_buckets_adopted:
        return "adopt", "source_buckets_adopted_after_pair_fallback" if facts.pair_delta_fallback else "source_buckets_adopted"
    if facts.full_build or facts.progressive_delta_applied:
        if facts.active_transfer_delta_rejected:
            return "publish", "published_after_active_delta_rejection"
        return "publish", "published_after_pair_fallback" if facts.pair_delta_fallback else "published"
    if facts.active_delta_authorization_rejected:
        return "reject", "active_delta_rejected"
    if facts.pair_delta_fallback:
        return "reject", "pair_delta_fallback"
    if not facts.joint_final:
        return "no_op", "joint_not_final"
    if not facts.publication_required:
        return "no_op", "comparison_proven_noop"
    if facts.unknown_overlay_after_count > facts.unknown_overlay_before_count:
        return "no_op", "unknown_overlay_retained"
    return "no_op", "no_change"


@dataclass(frozen=True)
class SettledScanPublication:
    facts: SettledScanFacts
    local: ScanSidePublication
    remote: ScanSidePublication
    outcome: _PublicationOutcome
    reason: str

    @classmethod
    def decide(cls, facts: SettledScanFacts, local: ScanSidePublication,
               remote: ScanSidePublication) -> SettledScanPublication:
        outcome, reason = settled_scan_outcome(facts)
        return cls(facts, local, remote, outcome, reason)

    def snapshot(self) -> dict[str, object]:
        facts, local, remote = self.facts, self.local, self.remote
        staged = 2 if facts.staged_pair_count else min(2, facts.nonempty_bucket_count)
        adopted = staged if facts.source_buckets_adopted or facts.pair_delta_applied else 0
        if not facts.progressive and facts.full_build:
            adopted = int(local.final) + int(remote.final)
        if facts.detached_local_adopted:
            staged = adopted = 1
        return {
            "local_scan_generation": local.generation,
            "remote_scan_generation": remote.generation,
            "final": facts.joint_final,
            "full": local.full and remote.full,
            "scanned_pair_count": local.scanned_count + remote.scanned_count,
            "completed_pair_count": local.completed_count + remote.completed_count,
            "unknown_pair_count": local.unknown_count + remote.unknown_count,
            "joint_final": facts.joint_final,
            "joint_authoritative_after": facts.joint_authoritative_after,
            "joint_authoritative": facts.joint_authoritative_after,
            "publication_required": facts.publication_required,
            "outcome": self.outcome,
            "reason": self.reason,
            "comparison_proven_count": facts.comparison_proven_count,
            "delta_count": facts.delta_count,
            "staged_bucket_count": staged,
            "adopted_bucket_count": adopted,
            "local_noop_count": facts.local_noop_count,
            "unknown_overlay_after_count": facts.unknown_overlay_after_count,
            "raw_local_reconciliation_after_count": facts.raw_local_reconciliation_after_count,
            "effective_local_reconciliation_after_count": facts.effective_local_reconciliation_after_count,
            "pair_delta_allowed": facts.pair_delta_allowed,
            "pair_delta_fallback": facts.pair_delta_fallback,
        }
