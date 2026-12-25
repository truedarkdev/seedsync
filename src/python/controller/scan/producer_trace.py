"""Optional, path-free producer diagnostics. No scan admission or publication decisions."""

import json
import os
import time
from typing import Callable, List, Optional, Protocol, cast

from common.breadcrumb_trace import (
    breadcrumb_effectively_enabled as _breadcrumb_effectively_enabled,
    opaque_trace_correlation, trace_session_digest,
)
from system import SystemFile
from .contract import IScanner, ScannerError


class BreadcrumbEmitter(Protocol):
    def is_effectively_enabled(self, category: object, level: object = "info") -> bool: ...

    def record(self, source: str, message: str, details: object = None, **metadata: object) -> str: ...


_SCAN_FAILURE_SITES = frozenset({
    "missing_final_root", "missing_staging_root", "scan_had_errors",
    "system_scanner_error", "filesystem_error", "invalid_scan_path",
})
_SCAN_FAILURE_CLASSES = frozenset({
    "permission_error", "system_scanner_error", "os_error", "scanner_error", "unknown",
})


def scan_failure_origin_fields(error: ScannerError) -> dict[str, object]:
    """Return only the fixed finite origin facts attached by LocalScanner."""
    origin = getattr(error, "failure_origin", None)
    if not isinstance(origin, dict):
        return {}
    origin = cast(dict[str, object], origin)
    site = origin.get("failure_site")
    recoverable = origin.get("failure_recoverable")
    error_number = origin.get("failure_errno")
    exception_class = origin.get("failure_exception")
    root_ref = origin.get("failure_root_ref")
    pair_ref = origin.get("failure_pair_ref")
    return {
        "failure_site": site if type(site) is str and site in _SCAN_FAILURE_SITES else "unknown",
        "failure_recoverable": recoverable if type(recoverable) is bool else None,
        "failure_errno": error_number if type(error_number) is int and 0 <= error_number <= 65535 else None,
        "failure_exception": exception_class if type(exception_class) is str and
        exception_class in _SCAN_FAILURE_CLASSES else None,
        "failure_root_ref": root_ref if type(root_ref) is str and len(root_ref) == 16 and
        all(character in "0123456789abcdef" for character in root_ref) else None,
        "failure_pair_ref": pair_ref if type(pair_ref) is str and len(pair_ref) == 16 and
        all(character in "0123456789abcdef" for character in pair_ref) else None,
    }


_ROOT_SHAPE_TRACE_CATEGORY = "scan.root_shape"
_ROOT_SHAPE_TRACE_SCHEMA = "scan.root_shape.v1"
_ROOT_SHAPE_TRACE_STAGE = "remote_scanner_stream"
_ROOT_SHAPE_TRACE_SIGNATURE_LIMIT = 4096
_ROOT_SHAPE_TRACE_FINGERPRINT_LIMIT = 64


def build_root_shape_details(
        roots: List[SystemFile], is_final: bool, protocol_mode: str,
        *, scanner_side: str = "unknown", generation: int = 0,
        session_token: object = None, progressive: bool = False,
        phase: str = "unknown",
) -> dict[str, object]:
    """Build the bounded, topology-only root-shape breadcrumb payload."""
    directory_root_count = 0
    direct_child_count = 0
    total_child_count = 0
    max_depth = 0
    shape_tokens: list[str] = []
    pair_ids: set[object] = set()
    unassigned_root_count = 0
    explicit_pair_ids: set[object] = set()
    root_fingerprints: list[str] = []
    for root in roots:
        path_pair_id = getattr(root, "path_pair_id", None)
        pair_ids.add(path_pair_id)
        if path_pair_id is None:
            unassigned_root_count += 1
        else:
            explicit_pair_ids.add(path_pair_id)
        if root.is_dir:
            directory_root_count += 1
        root_tokens: Optional[list[str]] = [] if len(root_fingerprints) < _ROOT_SHAPE_TRACE_FINGERPRINT_LIMIT else None
        stack: list[tuple[SystemFile, int]] = [(root, 0)]
        while stack:
            current, depth = stack.pop()
            max_depth = max(max_depth, depth)
            # Keep leaves in the shape digest without allocating an empty
            # list and traversal generator for every single file.
            children = () if type(current) is SystemFile and not current.has_children else list(current.iter_children())
            child_count = len(children)
            total_child_count += child_count
            if depth == 0:
                direct_child_count += child_count
            if len(shape_tokens) < _ROOT_SHAPE_TRACE_SIGNATURE_LIMIT:
                shape_tokens.append("{}:{}".format(int(bool(current.is_dir)), child_count))
            elif len(shape_tokens) == _ROOT_SHAPE_TRACE_SIGNATURE_LIMIT:
                shape_tokens.append("truncated")
            if root_tokens is not None:
                if len(root_tokens) < _ROOT_SHAPE_TRACE_SIGNATURE_LIMIT:
                    root_tokens.append("{}:{}".format(int(bool(current.is_dir)), child_count))
                elif len(root_tokens) == _ROOT_SHAPE_TRACE_SIGNATURE_LIMIT:
                    root_tokens.append("truncated")
            if children:
                stack.extend((child, depth + 1) for child in reversed(children))
        if root_tokens is not None:
            root_fingerprints.append(opaque_trace_correlation(
                "{}|{}|{}".format(
                    getattr(root, "path_pair_id", None),
                    getattr(root, "name", ""),
                    "|".join(root_tokens),
                ),
            ))
    return {
        "schema": _ROOT_SHAPE_TRACE_SCHEMA,
        "stage": _ROOT_SHAPE_TRACE_STAGE,
        "scanner_side": scanner_side,
        "generation": generation if type(generation) is int else 0,
        "session_digest": trace_session_digest(session_token),
        "progressive": bool(progressive),
        "phase": phase,
        "pair_count": len(pair_ids),
        "unassigned_root_count": unassigned_root_count,
        "explicit_path_pair_count": len(explicit_pair_ids),
        "root_count": len(roots),
        "directory_root_count": directory_root_count,
        "direct_child_count": direct_child_count,
        "total_child_count": total_child_count,
        "max_depth": max_depth,
        "root_shape_digest": opaque_trace_correlation("|".join(shape_tokens)),
        "root_shape_truncated": len(shape_tokens) > _ROOT_SHAPE_TRACE_SIGNATURE_LIMIT,
        "root_fingerprints": sorted(root_fingerprints),
        "root_fingerprint_truncated": len(roots) > _ROOT_SHAPE_TRACE_FINGERPRINT_LIMIT,
        "is_final": is_final,
        "protocol_mode": protocol_mode,
    }


def record_root_shape_breadcrumb(
        breadcrumb_trace: object, roots: List[SystemFile], is_final: bool,
        protocol_mode: str, source: str, *, scanner_side: str = "unknown",
        generation: int = 0, session_token: object = None,
        progressive: bool = False, phase: str = "unknown", flow_id: object = None,
        extra_details: Optional[dict[str, object]] = None,
) -> None:
    """Record root shape only after the category gate admits the work."""
    try:
        if not _breadcrumb_effectively_enabled(breadcrumb_trace, _ROOT_SHAPE_TRACE_CATEGORY, "info"):
            return
        details = build_root_shape_details(
            roots, is_final, protocol_mode, scanner_side=scanner_side,
            generation=generation, session_token=session_token,
            progressive=progressive, phase=phase,
        )
        if extra_details:
            details.update(extra_details)
        recorder = getattr(breadcrumb_trace, "record", None)
        if callable(recorder):
            root_shape_digest = details["root_shape_digest"]
            corr_id = opaque_trace_correlation(
                "scan.root_shape|{}|{}".format(source, root_shape_digest),
            )
            recorder(
                source,
                "root_shape",
                details,
                stage=_ROOT_SHAPE_TRACE_STAGE,
                event_type="diagnostic",
                trace_scope="aggregate",
                category=_ROOT_SHAPE_TRACE_CATEGORY,
                level="info",
                corr_id=corr_id,
                flow_id=(opaque_trace_correlation(flow_id) if isinstance(flow_id, str) else None),
            )
    except Exception:
        # Breadcrumb diagnostics must never alter scan behavior.
        return


def terminal_source_for_progress(scanner: IScanner, pair_id: Optional[str], files: List[SystemFile],
                                  root_names: Optional[set[str]], complete: bool,
                                  session_token: Optional[str], generation: int,
                                  targets: Optional[set[str]]) -> Optional[dict[str, object]]:
    """Attach selected producer facts and native emission timing to this result."""
    if os.environ.get("SEEDSYNC_PRIVATE_TERMINAL_JOIN") != "1" or not os.environ.get("SEEDSYNC_PRIVATE_STATUS_JOIN_DIR"):
        return None
    try:
        raw = json.loads(os.environ.get("SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID", ""))
        parts = cast(list[object], raw) if isinstance(raw, list) else []
        if len(parts) != 2 or pair_id != parts[0]:
            return None
        if root_names is None and not complete and not any(item.name == parts[1] for item in files):
            return None
        getter = getattr(scanner, "private_terminal_source", None)
        source = getter(pair_id) if callable(getter) else None
        if not isinstance(source, dict):
            return None
        source = dict(cast(dict[str, object], source))
        source["producer_lineage"] = {
            "session": trace_session_digest(session_token), "generation": generation,
            "request_scope": "full" if targets is None else "selected_pair" if pair_id in targets else "other_pair",
            "emit_wall_ns": str(time.time_ns()), "emit_monotonic_ns": str(time.monotonic_ns()),
            "order_basis": "producer_native_time", "inflight_visibility": "unavailable_until_progress_or_failure",
        }
        return source
    except Exception:
        return {"outcome": "capture_failed"}


def terminal_failure_lineage(scanner: IScanner, session: Optional[str], generation: int,
                              targets: Optional[set[str]], request_started_ns: int) -> Optional[dict[str, object]]:
    """Recover worker-local selected failure facts without probing paths."""
    try:
        if os.environ.get("SEEDSYNC_PRIVATE_TERMINAL_JOIN") != "1" or not os.environ.get("SEEDSYNC_PRIVATE_STATUS_JOIN_DIR"):
            return None
        raw = json.loads(os.environ.get("SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID", ""))
        parts = cast(list[object], raw) if isinstance(raw, list) else []
        if len(parts) != 2 or not isinstance(parts[0], str) or \
                (targets is not None and parts[0] not in targets):
            return None
        getter = getattr(scanner, "private_terminal_regular_lineage", None)
        lineage = getter(parts[0]) if callable(getter) else None
        if not isinstance(lineage, dict):
            return None
        lineage = cast(dict[str, object], lineage)
        if lineage.get("state") in ("observing", "finished", "failed"):
            started = lineage.get("start_monotonic_ns")
            if not isinstance(started, str) or not started.isdecimal() or \
                    type(request_started_ns) is not int or int(started) < request_started_ns:
                return None
        return {"outcome": "failure_lineage", "regular_lineage": lineage,
                "producer_lineage": {"session": trace_session_digest(session), "generation": generation,
                    "request_scope": "full" if targets is None else "selected_pair" if parts[0] in targets else "other_pair",
                    "emit_wall_ns": str(time.time_ns()), "emit_monotonic_ns": str(time.monotonic_ns()),
                    "order_basis": "producer_native_time", "inflight_visibility": "unavailable_until_progress_or_failure"}}
    except Exception:
        return {"outcome": "capture_failed"}


def scanner_side(scanner: IScanner) -> str:
    source = getattr(scanner, "source", None)
    if type(source) is str and source in ("local", "remote", "active"):
        return source
    scanner_name = scanner.__class__.__name__.lower()
    return "active" if "active" in scanner_name else (
        "local" if "local" in scanner_name else ("remote" if "remote" in scanner_name else "unknown")
    )


def record_scan_breadcrumb(scanner: IScanner, breadcrumb_trace: Optional[BreadcrumbEmitter], flow_id: str,
                            message: str,
                            details: dict[str, object] | Callable[[], dict[str, object]],
                            event_type: str = "state_transition") -> None:
    try:
        if breadcrumb_trace is None or not _breadcrumb_effectively_enabled(breadcrumb_trace, "scanner_process", "info"):
            return
        if callable(details):
            details = details()
        side = scanner_side(scanner)
        correlation = "{}:{}:{}".format(
            side, details.get("session_digest", ""), details.get("generation", 0),
        )
        breadcrumb_trace.record("scanner_process", message, details, stage="scan", event_type=event_type,
                                corr_id=correlation, flow_id=opaque_trace_correlation(flow_id),
                                trace_scope="flow", scanner_side=side,
                                category="scanner_process", level="info")
    except Exception:
        return
