"""Private root decision breadcrumbs from an already rendered scan observation."""

from collections import OrderedDict
from dataclasses import dataclass
import json
import logging

from common.breadcrumb_trace import BreadcrumbTraceEmitter, model_trace_enabled, opaque_trace_correlation
from model.transfer import TransferStatus
from model import ModelFile

from .file_state_policy import RootCompletion, RootCompletionProjection
from .local_library_inventory import LocalLibraryInventory
from .root_render_evidence import RootCoverageObservation
from .root_render_plan import RootRenderInput
from .render_diagnostics import record_render


MIXED_ROOT_CATEGORY = "model.mixed_root"
ROOT_DEFAULT_CATEGORY = "queue.exclusion"
TRACE_SIGNATURE_LIMIT = 1024
_State = ModelFile.State
_log = logging.getLogger(__name__)


class TraceSignatureHistory(OrderedDict[tuple[str, str], str]):
    """Share the existing bounded retention window across Builder breadcrumbs."""

    def remember(self, key: tuple[str, str], signature: str, retained: bool) -> None:
        self[key] = ("retained:" if retained else "enqueued:") + signature
        self.move_to_end(key)
        while len(self) > TRACE_SIGNATURE_LIMIT:
            self.popitem(last=False)


@dataclass(frozen=True, slots=True)
class _SourceFacts:
    file_id: str
    scope: str | None
    local_scan: str
    size_relation: str
    remote_present: bool
    local_present: bool
    status_present: bool
    status_queued: bool
    type_relations: dict[str, str]

    @classmethod
    def capture(cls, inputs: RootRenderInput) -> "_SourceFacts":
        file_id, remote, local, status = inputs
        remote_type = remote.is_dir if remote is not None else None
        local_type = local.is_dir if local is not None else None
        status_type = status.type.is_folder if status is not None else None

        def relation(left: bool | None, right: bool | None) -> str:
            return "unknown" if left is None or right is None else "match" if left == right else "mismatch"

        root_relation = relation(remote_type, local_type)
        size_relation = "unknown"
        if root_relation == "match":
            assert remote is not None and local is not None
            if local.size < remote.size:
                size_relation = "local_smaller"
            elif local.size > remote.size:
                size_relation = "local_larger"
            else:
                size_relation = "equal"

        source = remote if remote is not None else local if local is not None else status
        return cls(
            file_id, source.path_pair_id if source is not None else None,
            "unknown" if local is None else "staging" if local.is_staging else "authoritative",
            size_relation,
            remote is not None, local is not None, status is not None,
            status is not None and status.state == TransferStatus.State.QUEUED,
            {
                "root_local": root_relation,
                "root_status": relation(remote_type, status_type),
                "local_status": relation(local_type, status_type),
            },
        )

    @property
    def type_mismatch(self) -> bool:
        return "mismatch" in self.type_relations.values()


def _promotion_rejection(
        projection: RootCompletionProjection, sources: _SourceFacts, *, stopped: bool,
) -> str:
    if stopped:
        return "explicit_stop"
    if projection.initial_state == _State.QUEUED:
        if sources.status_queued:
            return "queued_status"
        return "queued" if sources.status_present else "queued_without_status"
    if projection.completion is RootCompletion.INCOMPLETE_CHILDREN:
        return "child_incomplete"
    if projection.initial_state == _State.DOWNLOADING:
        return "completion_unproven"
    return "not_eligible"


class RootDecisionTrace:
    """Build-local gate selection with access only to diagnostic state."""

    def __init__(
            self, history: TraceSignatureHistory, inventory: LocalLibraryInventory,
            cycle_id: int | None, *, mixed_enabled: bool,
    ) -> None:
        self.history = history
        self.inventory = inventory
        self.cycle_id = cycle_id
        self.mixed_enabled = mixed_enabled

    @classmethod
    def begin(
            cls, sink: BreadcrumbTraceEmitter | None, history: TraceSignatureHistory,
            inventory: LocalLibraryInventory, cycle_id: int | None,
    ) -> "RootDecisionTrace | None":
        if sink is None:
            return None
        mixed = model_trace_enabled(sink, MIXED_ROOT_CATEGORY)
        default = model_trace_enabled(sink, ROOT_DEFAULT_CATEGORY)
        return cls(history, inventory, cycle_id, mixed_enabled=mixed) if mixed or default else None

    def observe(
            self, inputs: RootRenderInput, coverage: RootCoverageObservation, *,
            presentation_coverage: bool, explicitly_stopped: bool,
    ) -> "RootDecisionObservation | None":
        try:
            return RootDecisionObservation(
                self, _SourceFacts.capture(inputs), coverage, presentation_coverage, explicitly_stopped,
            )
        except Exception:
            _log.debug("Ignoring root decision breadcrumb input failure")
            return None


class RootDecisionObservation:
    """Facts shared by the root's pre-lifecycle and post-lifecycle events."""

    def __init__(
            self, trace: RootDecisionTrace, sources: _SourceFacts, coverage: RootCoverageObservation,
            presentation_coverage: bool, stopped: bool,
    ) -> None:
        self._trace = trace
        self._sources = sources
        self._coverage = coverage
        self._presentation = presentation_coverage
        self._stopped = stopped
        self._correlation: str | None = None
        self._mixed_context: tuple[dict[str, int], dict[str, object]] | None = None

    @property
    def correlation(self) -> str:
        if self._correlation is None:
            self._correlation = opaque_trace_correlation(self._sources.file_id)
        return self._correlation

    def _shape_mixed_context(self) -> tuple[dict[str, int], dict[str, object]]:
        if self._mixed_context is None:
            sources = self._sources
            revision, inventory = self._trace.inventory.snapshot
            local_inventory = inventory.get(sources.scope)
            state = getattr(local_inventory, "state", None)
            inventory_state = state if isinstance(state, str) else "unknown"
            scope = "path_pair" if sources.scope is not None else "unknown"
            self._mixed_context = self._coverage.mixed_counts(), {
                "schema": "model_builder.mixed_root.v1",
                "version": 1,
                "presence": {
                    "root": sources.remote_present, "local": sources.local_present, "status": sources.status_present,
                },
                "type_relation": sources.type_relations,
                "freshness": {"scan": sources.local_scan, "inventory": inventory_state, "scope": scope},
                "size_relation": sources.size_relation,
                "scope": scope,
                "versions": {
                    "model": "unknown", "inventory": revision if local_inventory is not None else "unknown",
                    "cycle": self._trace.cycle_id if self._trace.cycle_id is not None else "unknown",
                },
            }
        return self._mixed_context

    def coverage(self, sink: BreadcrumbTraceEmitter | None) -> None:
        if self._trace.mixed_enabled:
            self._record_mixed(sink, "coverage", self._presentation)

    def promotion(
            self, sink: BreadcrumbTraceEmitter | None, projection: RootCompletionProjection, state: _State,
    ) -> None:
        if self._trace.mixed_enabled and projection.initial_state in (
            _State.DEFAULT, _State.DOWNLOADING, _State.QUEUED,
        ):
            try:
                accepted = state == _State.DOWNLOADED
                rejection = None if accepted else _promotion_rejection(projection, self._sources, stopped=self._stopped)
                self._record_mixed(sink, "promotion", accepted, rejection)
            except Exception:
                _log.debug("Ignoring root promotion breadcrumb input failure")

    def _mixed_reason(
            self, outcome: bool, counts: dict[str, int], promotion_rejection: str | None,
    ) -> str:
        if promotion_rejection in ("explicit_stop", "queued", "queued_status", "queued_without_status"):
            return promotion_rejection
        if not self._sources.remote_present:
            return "remote_absent"
        if not self._sources.local_present:
            return "local_absent"
        if self._sources.type_mismatch:
            return "type_mismatch"
        if counts["collision"]:
            return "unmatched_collision"
        for key in ("partial", "missing", "extra_staging"):
            if counts[key]:
                return key
        if outcome:
            return "complete"
        return promotion_rejection or "coverage_incomplete"

    def _record_mixed(
            self, sink: BreadcrumbTraceEmitter | None, decision: str, outcome: bool,
            promotion_rejection: str | None = None,
    ) -> None:
        try:
            counts, context = self._shape_mixed_context()
            correlation = self.correlation
            stage = "mixed_root_" + decision
            value = "accepted" if outcome else "rejected"
            reason = self._mixed_reason(outcome, counts, promotion_rejection)
            # Stable decisions ignore scan freshness and version context.
            signature = json.dumps({
                "decision_kind": decision, "outcome": value, "reason": reason, "presence": context["presence"],
                "type_relation": context["type_relation"], "counts": counts, "size_relation": context["size_relation"],
            }, sort_keys=True, separators=(",", ":"))
            key = ("mixed-root:" + correlation, stage)
            history = self._trace.history
            previous = history.get(key)
            if outcome and (previous is None or previous == "retained:" + signature):
                history.remember(key, signature, True)
                return
            record = getattr(sink, "record", None)
            if sink is None or not callable(record):
                history.remember(key, signature, True)
                return
            details: dict[str, object] = {
                name: item.copy() if isinstance(item, dict) else item for name, item in context.items()
            }
            details.update(decision_kind=decision, outcome=value, reason=reason, counts=counts.copy())
            retained = record_render(
                sink, "mixed_root_decision", details, stage=stage, event_type="diagnostic",
                category=MIXED_ROOT_CATEGORY, level="info", corr_id=correlation, trace_scope="aggregate",
                _coalesce_key=opaque_trace_correlation(f"{correlation}|{stage}|{signature}"),
            ) == "retained"
            history.remember(key, signature, retained)
        except Exception:
            _log.debug("Ignoring mixed-root breadcrumb emission failure")

    def default(
            self, sink: BreadcrumbTraceEmitter | None, state: _State, *,
            lifecycle_marker: bool, move_failed_marker: bool, transfer_hint: bool,
    ) -> None:
        """Emit an uncoalesced default decision after the caller checks the current gate."""
        if sink is None:
            return
        try:
            strict = self._coverage.effective_tree_proof
            move_failed = state == _State.MOVE_FAILED or move_failed_marker
            if self._presentation and strict and not self._stopped and not move_failed and not lifecycle_marker:
                return
            sources = self._sources
            type_mismatch = self._coverage.type_mismatch or sources.type_mismatch
            collision = self._coverage.collision
            unmatched = self._coverage.unmatched_staging > 0
            reason = next(reason for condition, reason in (
                (type_mismatch, "type_mismatch"),
                (not sources.remote_present, "remote_absent"),
                (not sources.local_present, "local_absent"),
                (self._stopped, "explicit_stop"),
                (move_failed, "move_failed"),
                (collision, "staging_collision"),
                (unmatched, "unmatched_staging"),
                (not self._presentation, "presentation_coverage_incomplete"),
                (not strict, "strict_lifecycle_unproven"),
                (lifecycle_marker, "lifecycle_marker"),
                (transfer_hint, "transfer_hint"),
                (True, "ordinary_default"),
            ) if condition)
            details = {
                "schema": "model_builder.root_default_decision.v2",
                "reason": reason,
                "presence": {
                    "remote": sources.remote_present, "local": sources.local_present, "status": sources.status_present,
                },
                "type": {"mismatch": type_mismatch},
                "coverage": {
                    "presentation": self._presentation, "effective_tree_proof": strict,
                    "remote_leaves_present": self._coverage.remote_leaves > 0,
                    "covered_remote_leaves_present": self._coverage.covered_remote_leaves > 0,
                },
                "lifecycle": {
                    "explicit_stop": self._stopped, "marker_present": lifecycle_marker, "move_failed": move_failed,
                    "transfer_hint_present": transfer_hint,
                },
                "staging": {"collision": collision, "unmatched": unmatched},
                "root_state": state.name.lower(),
            }
            record_render(
                sink, "root_default_decision", details, stage="model_root_default_decision",
                event_type="diagnostic", category=ROOT_DEFAULT_CATEGORY, level="info", corr_id=self.correlation,
                trace_scope="flow",
            )
        except Exception:
            _log.debug("Ignoring root default decision breadcrumb failure")
