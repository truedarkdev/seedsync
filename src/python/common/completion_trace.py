"""Validate and emit the bounded completion diagnostics shared by model and controller."""

from __future__ import annotations

from datetime import datetime
import re
from typing import Callable, Mapping, cast

from .breadcrumb_trace import breadcrumb_effectively_enabled, opaque_trace_correlation, safe_lftp_poll_correlation


_STATES = frozenset("default downloading queued downloaded deleted extracting extracted validating validated corrupt move_failed".split())
_PROVENANCE_REASONS = frozenset((
    "identity_bound", "retiring_identity_published", "equal_publication_preserved", "changed_unbound_publication",
    "identity_consumed", "identity_replaced", "published_root_removed", "published_state_rollback",
))
_PUBLICATION_CALLERS = frozenset((
    "apply_with_active_progress_retained", "apply_authoritative_root_replacement", "clear_active_progress_overlays",
    "clear_active_progress_overlays_except", "restore_active_progress_overlays",
    "clear_active_progress_overlay_if_job_identity_matches", "replace_active_progress_overlays",
    "publish_active_lftp_root_counters", "add_file", "remove_file", "update_file_previous", "update_file_candidate",
))
_SCAN_STAGE = ("scan_authority", "scan.authority")
_COMPLETION_STAGE = ("completion_gate", "completion.gate")
_CHILD_STAGE = ("finalization_child", "finalization.child")


def _one_of(*choices: str) -> Callable[[object], bool]:
    allowed = frozenset(choices)
    return lambda value: type(value) is str and value in allowed


def _optional(rule: Callable[[object], bool]) -> Callable[[object], bool]:
    return lambda value: value is None or rule(value)


def completion_counter(value: object, maximum: int = 2**63 - 1) -> int | None:
    return value if type(value) is int and 0 <= value <= maximum else None


def completion_boolean(value: object) -> bool | None:
    return value if type(value) is bool else None


def _digest(length: int) -> Callable[[object], bool]:
    pattern = re.compile(r"[0-9a-f]{%d}" % length)
    return lambda value: type(value) is str and len(value) == length and pattern.fullmatch(value) is not None


def _iso_timestamp(value: object) -> bool:
    if type(value) is not str or len(value) > 40 or not value.isascii():
        return False
    try:
        return datetime.fromisoformat(value).isoformat() == value
    except ValueError:
        return False


_Fields = Mapping[str, Callable[[object], bool]]


def _receipt(value: object, fields: _Fields, nested: tuple[str, _Fields] | None = None) -> dict[str, object] | None:
    supplied = cast(dict[str, object], value)
    if type(value) is not dict or not len(fields) <= len(supplied) <= len(fields) + bool(nested):
        return None
    snapshot = supplied.copy()
    if any(type(key) is not str for key in snapshot):
        return None
    child = None
    if nested is not None and nested[0] in snapshot:
        child = _receipt(snapshot.pop(nested[0]), nested[1])
        if child is None:
            return None
    if snapshot.keys() != fields.keys() or not all(rule(snapshot[key]) for key, rule in fields.items()):
        return None
    if nested is not None and child is not None:
        snapshot[nested[0]] = child
    return snapshot


def _boolean(value: object) -> bool:
    return completion_boolean(value) is not None


def _counter(value: object) -> bool:
    return completion_counter(value) is not None


_OPTIONAL_BOOL = _optional(_boolean)
_OPTIONAL_COUNTER = _optional(_counter)
_OPTIONAL_SESSION = _optional(_digest(12))
_OPTIONAL_REF = _optional(_digest(16))
_SCAN_ROOT = {
    "scan_generation": _OPTIONAL_COUNTER, "scan_final": _OPTIONAL_BOOL, "scan_final_known": _boolean,
    "adopted": _OPTIONAL_BOOL, "root_present": _OPTIONAL_BOOL,
    "selected_root_omissions": _boolean, "captured_monotonic_ns": _counter,
}
_LOCAL_ROOT = {"scan_side": _one_of("local"), "local_scan_digest": _OPTIONAL_SESSION, **_SCAN_ROOT}
_REMOTE_ROOT = {"scan_side": _one_of("remote"), "remote_scan_digest": _OPTIONAL_SESSION, **_SCAN_ROOT}
_LOCAL_PROOF = {
    "m": _one_of("legacy", "progressive", "unknown"), "so": _OPTIONAL_REF, "ao": _OPTIONAL_REF,
    **dict.fromkeys(("sp", "cp", "up", "tp", "tc", "rf", "rs"), _OPTIONAL_BOOL),
    "ro": _optional(_one_of("unknown", "complete", "incomplete", "missing")),
    "rc": _one_of("omitted", "complete", "unknown"),
}
_ACTIVE_ROOT = {
    "scan_side": _one_of("active"), "active_scan_digest": _OPTIONAL_SESSION,
    "scan_generation": _OPTIONAL_COUNTER, "scan_started_at_ms": _OPTIONAL_COUNTER,
    "scan_result_timestamp": _optional(_iso_timestamp), "captured_utc": _iso_timestamp,
    "captured_monotonic_ns": _counter,
    "poll_correlation": _optional(lambda v: type(v) is str and safe_lftp_poll_correlation(v) is not None),
    **dict.fromkeys(("scan_started_at_known", "setter_succeeded", "selected_root_omissions"), _boolean),
    **dict.fromkeys(("scan_final", "scan_failed", "root_in_setter_input", "root_in_scan_result", "handoff_suppressed",
                     "current_process_final_publication", "root_is_staging", "scanned_pair", "completed_pair",
                     "unknown_pair"), _OPTIONAL_BOOL),
}
_MARKER = {"marker_mutation": _one_of("inserted"), "captured_monotonic_ns": _counter}
_PUBLICATION = {
    "schema": _one_of("model_published_snapshot_transition.v1"), "caller": _one_of(*_PUBLICATION_CALLERS),
    "basis": _one_of("active", "structural", "retiring", "base"), "overlay_present": _boolean,
    **dict.fromkeys(("raw_state", "before_state", "after_state"), _optional(_one_of(*_STATES))),
    **dict.fromkeys(("before_download_progress", "after_download_progress"), _optional(lambda v: completion_counter(v, 100) is not None)),
    **dict.fromkeys(("before_display_transferred_size", "after_display_transferred_size", "before_display_size_total",
                     "after_display_size_total", "before_local_size", "after_local_size"), _OPTIONAL_COUNTER),
    **dict.fromkeys(("before_coverage", "after_coverage", "explicit_stop"), _OPTIONAL_BOOL),
}
_PUBLICATION_CONTEXT = {
    "schema": _one_of("model_route_floor_context.v1"),
    "route": _one_of("progressive_root", "active_delta", "full_diff", "unknown"),
    "floor_disposition": _one_of("applied", "missing_local", "reset_stop", "reset_zero", "invalidated", "not_called", "unknown"),
    **dict.fromkeys(("pending", "floor_present", "floor_identity_match", "publication_present",
                     "publication_identity_match"), _OPTIONAL_BOOL),
}

_ScanRoute = tuple[tuple[str, str], _Fields, tuple[str, _Fields] | None]
_SCAN_JOINS: dict[tuple[str, str | None], _ScanRoute] = {
    ("scan_root_adopted", "local"): (_SCAN_STAGE, _LOCAL_ROOT, ("p", _LOCAL_PROOF)),
    ("scan_root_adopted", "remote"): (_SCAN_STAGE, _REMOTE_ROOT, None),
    ("active_scan_root_adopted", "active"): (_SCAN_STAGE, _ACTIVE_ROOT, None),
    ("downloaded_marker_added", None): (_COMPLETION_STAGE, _MARKER, None),
}

class CompletionTrace:
    """Own completion event gates and payloads, with no transfer or publication authority."""

    def __init__(self, trace: object):
        self._trace = trace

    def _enabled(self, category: str, level: str = "info") -> bool:
        try:
            return breadcrumb_effectively_enabled(self._trace, category, level)
        except Exception:
            return False

    def provenance_enabled(self, level: str) -> bool:
        return type(level) is str and level in ("info", "debug") and self._enabled(_COMPLETION_STAGE[1], level)

    def _record(self, lane: tuple[str, str], message: str, details: dict[str, object], corr: str,
                flow: str | None = None, level: str = "info") -> None:
        stage, category = lane
        recorder = getattr(self._trace, "record", None)
        if callable(recorder):
            recorder("controller", message, details, stage=stage, category=category, level=level,
                     event_type="state_transition", trace_scope="flow", corr_id=corr, flow_id=flow,
                     file_id=None, path_pair_id=None, path_pair_name=None)

    def scan_join(self, file_id: str, message: str, details: dict[str, object]) -> None:
        try:
            if type(message) is not str or type(file_id) is not str or not file_id or type(details) is not dict:
                return
            side = details.get("scan_side")
            if side is not None and type(side) is not str:
                return
            if (route := _SCAN_JOINS.get((message, side))) is None:
                return
            lane, fields, nested = route
            if not self._enabled(lane[1]) or (snapshot := _receipt(details, fields, nested)) is None:
                return
            root_ref = opaque_trace_correlation(file_id)
            if message == "active_scan_root_adopted":
                snapshot["selected_root_ref"] = root_ref
            self._record(lane, message, {"schema": "completion_scan_join.v1", "root": True, **snapshot},
                         "completion:" + root_ref)
        except Exception:
            return

    def provenance(self, file_id: str, reason: str, previous_identity: tuple[int, str] | None,
                   identity: tuple[int, str] | None, level: str,
                   publication_snapshot: dict[str, object] | None = None) -> None:
        try:
            if type(reason) is not str or reason not in _PROVENANCE_REASONS or \
                    type(file_id) is not str or not file_id or not self.provenance_enabled(level):
                return
            snapshot = None
            if reason == "published_state_rollback":
                snapshot = _receipt(publication_snapshot, _PUBLICATION, ("publication_context", _PUBLICATION_CONTEXT))
                if snapshot is None:
                    return
            elif publication_snapshot is not None:
                return

            previous_job = self._job_ref(previous_identity)
            job = self._job_ref(identity)
            if (previous_job is None and previous_identity is not None) or (job is None and identity is not None):
                return
            root_ref = opaque_trace_correlation(file_id)
            if previous_job is None:
                relation = "bound" if job else "unknown"
            elif job is None:
                relation = "cleared"
            else:
                relation = "same" if previous_job == job else "changed"
            details: dict[str, object] = {
                "schema": "model_completion_provenance.v1", "reason": reason, "identity_relation": relation,
                "root_correlation": root_ref, "previous_job_correlation": previous_job, "job_correlation": job,
            }
            if snapshot is not None:
                details["publication_snapshot"] = snapshot
            flow = job or previous_job
            self._record(_COMPLETION_STAGE, "model_completion_provenance", details, "completion:" + root_ref,
                         "completion-job:" + flow if flow else None, level)
        except Exception:
            return

    @staticmethod
    def _job_ref(identity: object) -> str | None:
        job = cast(tuple[object, ...], identity)
        if type(identity) is tuple and len(job) == 2 and _counter(job[0]) and \
                type(job[1]) is str and 0 < len(job[1]) <= 64:
            return opaque_trace_correlation("{}:{}".format(*job))
        return None

    def child_hook(self, file_id: str, phase: str, hook_callable: bool,
                   effective_gate: bool | None = None) -> bool | None:
        try:
            if type(phase) is not str or phase not in ("entered", "returned", "error") or \
                    type(file_id) is not str or not file_id or not _boolean(hook_callable) or \
                    not _OPTIONAL_BOOL(effective_gate):
                return None
            if phase == "entered":
                gate = getattr(self._trace, "is_effectively_enabled", None)
                effective_gate = completion_boolean(gate(_CHILD_STAGE[1], "info")) if callable(gate) else None
            enabled = effective_gate if phase == "entered" else None
            if not (self._enabled(_CHILD_STAGE[1]) if enabled is None else enabled):
                return effective_gate
            corr = "child:" + opaque_trace_correlation(file_id)
            details: dict[str, object] = {
                "schema": "finalization_child.v1", "phase": phase, "hook_callable": hook_callable,
            }
            if effective_gate is not None:
                details["effective_gate"] = effective_gate
            if phase == "error":
                details["error"] = "hook_exception"
            self._record(_CHILD_STAGE, "completion_arbitration_hook", details, corr, corr)
        except Exception:
            pass
        return effective_gate
