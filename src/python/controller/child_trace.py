"""Bounded observation of staging leaf discovery and placement.

ChildReconciliation owns dispatch. This module receives observations only, and keeps
candidate events local to one update until the work lock has been released.
"""

from __future__ import annotations

import time
from collections import OrderedDict
from collections.abc import Callable, Iterable
from contextlib import suppress
from dataclasses import dataclass, field

from common.breadcrumb_trace import model_trace_enabled, opaque_trace_correlation
from model import ModelFile

from .child_finalization import ChildFinalizationAuthority, ChildFinalizationCandidate

_CATEGORY = "finalization.child"
_REASONS = {
    "completed": "move_completed",
    "already_completed": "destination_already_present",
    "deferred": "move_deferred",
    "failed": "move_failed",
    "no_move_applicable": "no_move_applicable",
    "conflict": "destination_conflict",
    "exception": "dispatch_exception",
    "unknown": "unexpected_result",
}
_GATE_REASONS = frozenset({"missing", "type", "collision", "not_staging", "sidecar", "size", "mtime", "match"})


def monotonic_ns() -> int | None:
    with suppress(Exception):
        value = time.monotonic_ns()
        if type(value) is int and value >= 0:
            return value
    return None


def _epoch(value: object) -> int | None:
    return min(value, 2_147_483_647) if type(value) is int and value >= 0 else None


def _identity(file_id: str) -> str | None:
    with suppress(Exception):
        return opaque_trace_correlation(file_id)
    return None


def _flow(identity: str | None) -> str | None:
    return None if identity is None else f"child:{identity}"


def _correlation(identity: str | None) -> dict[str, object]:
    return {
        "target_correlation": _flow(identity),
        "correlation_reason": "opaque_child_identity" if identity is not None else "target_identity_unavailable",
    }


@dataclass
class ChildTraceHistory:
    discovery: tuple | None = None
    gates: OrderedDict[str | None, tuple] = field(default_factory=OrderedDict)

    def changed(self, identity: str | None, signature: tuple) -> bool:
        if self.gates.get(identity) == signature:
            return False
        self.gates[identity] = signature
        self.gates.move_to_end(identity)
        if len(self.gates) > 64:
            self.gates.popitem(last=False)
        return True


def _subjects(active: Iterable, pending: Callable) -> dict[tuple[str, str], set[str]]:
    subjects: dict[tuple[str, str], set[str]] = {}

    def add(name: object, pair: object, source: str) -> None:
        if not isinstance(name, str) or "\\" in name or (pair is not None and not isinstance(pair, str)):
            return
        root, _, leaf = name.partition("/")
        if root and leaf and all(leaf.split("/")):
            subjects.setdefault((ModelFile.build_file_id(root, pair), leaf), set()).add(source)

    for status in active:
        add(getattr(status, "name", None), getattr(status, "path_pair_id", None), "active_GET_PGET")
    with suppress(Exception):
        for name, pair, _ in pending():
            add(name, pair, "pending_completion")
    return subjects


class ChildTrace:
    def __init__(self, history: ChildTraceHistory, trace: object, record: Callable | None, emitter: object):
        self._history = history
        self._record = record
        self._emitter = emitter
        self.info = model_trace_enabled(trace, _CATEGORY, "info")
        self.warning = model_trace_enabled(trace, _CATEGORY, "warning")
        self._gates = False
        with suppress(Exception):
            self._gates = emitter.is_effectively_enabled(_CATEGORY, "info") is True
        self._events: list[tuple[dict, str | None, str | None]] = []
        self._epochs: dict[str, int | None] = {}

    def epochs(self, local: int, remote: int, publication: object) -> None:
        self._epochs = {
            "scan_generation": _epoch(max(local, remote)),
            "local_scan_generation": _epoch(local),
            "remote_scan_generation": _epoch(remote),
            "reconciliation_epoch": _epoch(publication),
        }

    def _emit(self, message: str, details: dict, *, warning: bool = False,
              identity: str | None = None, scope: str = "flow") -> None:
        if self._record is None:
            return
        with suppress(Exception):
            self._record(
                stage="finalization_child", message=message, event_type="state_transition",
                category=_CATEGORY, level="warning" if warning else "info",
                corr_id=_flow(identity) or "child:aggregate", flow_id=_flow(identity), trace_scope=scope,
                details={"schema": "finalization_child.v1", **details, **self._epochs},
            )

    def gates(self, query: Callable | None, active: Iterable, pending: Callable, *,
              source: str, fresh: bool, healthy: bool) -> int:
        if not self._gates or not callable(query):
            return 0
        try:
            subjects = _subjects(active, pending)
        except Exception:
            return 0
        omitted = max(0, len(subjects) - 8)
        for root, leaf in sorted(subjects)[:8]:
            try:
                reason = query(root, leaf)
                if reason not in _GATE_REASONS:
                    continue
                sources = subjects[root, leaf]
                subject = "both" if len(sources) > 1 else next(iter(sources))
                running = "active_GET_PGET" in sources
                identity = _identity(ChildFinalizationCandidate.from_root_id(root, leaf).file_id)
                stamp = time.monotonic_ns()
                if stamp is None:
                    omitted += 1
                    continue
                if not self._history.changed(identity, (subject, reason, running, source, fresh, healthy, *self._epochs.values())):
                    continue
                details = {
                    "schema": "finalization_child_candidate.v1", "phase": "candidate_gate",
                    "reason": reason, "subject_source": subject, "active_leaf": running,
                    "lftp_status_source": source, "lftp_status_fresh": fresh, "lftp_status_healthy": healthy,
                    "source_monotonic_ns": stamp, **self._epochs, **_correlation(identity),
                }
                key = None if identity is None else f"child_candidate_gate:{identity}:{subject}:{reason}"
                self._events.append((details, _flow(identity), key))
            except Exception:
                omitted += 1
        return omitted

    def flush(self) -> None:
        for details, flow, key in self._events:
            with suppress(Exception):
                self._emitter.record(
                    "model_updater", "child_finalization_candidate_gate", details,
                    stage="finalization_child", event_type="state_transition",
                    category=_CATEGORY, level="info", corr_id=flow, flow_id=flow, _coalesce_key=key,
                )
        self._events.clear()

    def discovery(self, reason: str, count: int, valid: int, omitted: int) -> None:
        warning = reason == "provider_exception"
        if not (self.warning if warning else self.info):
            return
        signature = reason, min(count, 4096), min(valid, 4096), min(omitted, 4096)
        if self._history.discovery == signature:
            return
        self._history.discovery = signature
        self._emit("child_finalization_candidates", {
            "phase": "candidate_discovery", "outcome": "available" if reason == "available" else "failed",
            "reason": reason, "target_correlation": None, "correlation_reason": "aggregate_candidate_set",
            "candidate_count": signature[1], "valid_candidate_count": signature[2],
            "omitted_subject_count": signature[3], "subjects_truncated": omitted > 0,
        }, warning=warning, scope="aggregate")

    def authority(self, candidate: ChildFinalizationCandidate, decision: ChildFinalizationAuthority) -> None:
        if not self.info:
            return
        identity = _identity(candidate.file_id)
        self._emit("child_finalization_authority", {
            "phase": "authority", "decision": "accepted" if decision.accepted else "rejected",
            "reason": decision.reason, **_correlation(identity), "parent_correlation": _parent(candidate),
            "source_monotonic_ns": monotonic_ns(),
        }, identity=identity)

    def clock(self) -> int | None:
        return monotonic_ns() if self.info or self.warning else None

    def result(
            self, candidate: ChildFinalizationCandidate, result: object, failed: bool,
            started: int | None, returned: int | None, stopped: Callable | None,
    ) -> None:
        if not (self.info or self.warning):
            return
        name = "exception" if failed else "unknown"
        if not failed:
            with suppress(Exception):
                value = getattr(result, 'name', None)
                if isinstance(value, str) and value.lower() in _REASONS:
                    name = value.lower()
        warning = name in {"failed", "conflict", "exception", "unknown"}
        if not (self.warning if warning else self.info):
            return
        reason = _REASONS[name]
        if name == "deferred" and callable(stopped):
            with suppress(Exception):
                if stopped(candidate.root_name, candidate.path_pair_id):
                    reason = "explicit_stop_root"
                elif stopped(candidate.child_name, candidate.path_pair_id):
                    reason = "explicit_stop_child"
        identity = _identity(candidate.file_id)
        self._emit("child_finalization_result", {
            "phase": "dispatch", "outcome": name, "reason": reason, "attempt_failure": warning,
            **_correlation(identity), "parent_correlation": _parent(candidate), "finalize_started_monotonic_ns": started,
            "finalize_returned_monotonic_ns": returned,
        }, warning=warning, identity=identity)


def _parent(candidate: ChildFinalizationCandidate) -> str | None:
    with suppress(Exception):
        root = ModelFile.build_file_id(candidate.root_name, candidate.path_pair_id)
        return "completion:" + opaque_trace_correlation(root)
    return None
