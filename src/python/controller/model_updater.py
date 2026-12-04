# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Model update orchestration extracted from controller.py.

The controller still owns the underlying state, but the per-tick refresh loop
now lives here so `Controller.process()` only coordinates the pipeline and
delegates the model refresh boundary.
"""

from __future__ import annotations

from contextlib import ExitStack

import copy
import errno
import hashlib
import json
import logging
import os
import secrets
import stat
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from itertools import islice
from types import SimpleNamespace
from enum import Enum
from threading import Lock, RLock, get_ident
from datetime import datetime, timedelta, timezone
from typing import Callable, Iterable, Mapping, Optional, Sequence, TYPE_CHECKING, cast

from common import Constants, Context, PathPair
from common.breadcrumb_trace import opaque_trace_correlation, trace_session_digest
from common.root_progress_trace import (
    count_bucket,
    eta_bucket,
    percent_bucket,
    root_progress_tracer,
    scalar_percent,
    speed_bucket,
)
from scan_fs import stream_root_fingerprint
from common.performance_diagnostics import (
    CANDIDATE_LIFECYCLE_FALLBACK_REASON_EXCEPTION,
    CANDIDATE_PAIR_FALLBACK_REASON_AUTHORIZATION_REJECTED,
    CANDIDATE_PAIR_FALLBACK_REASON_EXCEPTION,
    CANDIDATE_PAIR_FALLBACK_REASON_MISSING_MODEL,
    CANDIDATE_PAIR_FALLBACK_REASON_PREREQUISITES,
    CANDIDATE_UNRELATED_LIFECYCLE_REASON_MULTIPLE,
    CANDIDATE_UNRELATED_LIFECYCLE_REASON_PENDING_COMPLETION,
    CANDIDATE_UNRELATED_LIFECYCLE_REASON_RETRY,
    COUNTER_CANDIDATE_LIFECYCLE_FALLBACK,
    COUNTER_CANDIDATE_PAIR_FALLBACK,
    COUNTER_UNRELATED_CANDIDATE_LIFECYCLE_DEFERRED,
    DURATION_MODEL_BUILD,
    DURATION_MODEL_UPDATE_BUILD_FINALIZATION,
    DURATION_MODEL_UPDATE_BUILDER_SYNC,
    DURATION_MODEL_UPDATE_LIFECYCLE_MAINTENANCE,
    DURATION_MODEL_UPDATE_LOCK_HOLD,
    DURATION_MODEL_UPDATE_LOCK_WAIT,
    DURATION_MODEL_UPDATE_FINALIZATION_COMMAND_IDENTITY_REFRESH,
    DURATION_MODEL_UPDATE_FINALIZATION_COMPLETION_GATE_PHYSICAL_PROOF,
    DURATION_MODEL_UPDATE_FINALIZATION_FULL_ADOPTION,
    DURATION_MODEL_UPDATE_FINALIZATION_LIFECYCLE_DIFF,
    DURATION_MODEL_UPDATE_FINALIZATION_LIFECYCLE_DIFF_APPLICATION,
    DURATION_MODEL_UPDATE_FINALIZATION_LIFECYCLE_DIFF_CONSTRUCTION,
    DURATION_MODEL_UPDATE_FINALIZATION_MARKER_RECONCILIATION,
    DURATION_MODEL_UPDATE_FINALIZATION_MODEL_LOCK_HOLD,
    DURATION_MODEL_UPDATE_FINALIZATION_MODEL_LOCK_WAIT,
    DURATION_MODEL_UPDATE_FINALIZATION_OVERLAY_CLEAR,
    DURATION_MODEL_UPDATE_FINALIZATION_OVERLAY_REBASE,
    DURATION_MODEL_UPDATE_FINALIZATION_PAIR_ADOPTION,
    DURATION_MODEL_UPDATE_FINALIZATION_PAIR_CANDIDATE_COMPOSITION,
    DURATION_MODEL_UPDATE_SCAN_INTAKE,
    DURATION_MODEL_UPDATE_STATE_PREPARATION,
    DURATION_MODEL_UPDATE_STATUS_INGESTION,
    DURATION_MODEL_UPDATE_TRACE_FINALIZATION,
    DURATION_MODEL_UPDATE_TRACE_SETUP,
    MODEL_REBUILD_REASON_COLLISION_RETRY,
    MODEL_REBUILD_REASON_DEFERRED_MOVE_PENDING,
    MODEL_REBUILD_REASON_MOVE_RETRY_DUE,
    MODEL_REBUILD_REASON_TERMINALIZABLE_COLLISION,
)
from lftp import (
    Lftp, LftpError, LftpJobStatus, LftpJobStatusParserError,
    LFTP_STATUS_POLL_FAILURE_REASONS,
)
from model import ActiveProgressOverlay, Model, ModelDiff, ModelDiffUtil, ModelError, ModelFile
from system import SystemFile
from transfer import RcloneTransferBackend

from common.exclude_patterns import filter_excluded_files

from .active_progress_trace import ActiveProgressTrace, CATEGORY as ACTIVE_PROGRESS_TRACE_CATEGORY
from .controller_persist import ControllerPersist
from .extract import ExtractCompletedResult, ExtractFailedResult, ExtractProcess, ExtractStatus
from .bounded_render import DetachedRender, PreparedRenderReturn
from .model_builder import FallbackScanAuthority, FallbackSourceAuthority, ModelBuilder
from .scan import ScannerProcess, ScannerResult
from .scan.scanner_process import _record_root_shape_breadcrumb, _scan_pair_trace_token, force_scan_with_caller
from .validate import ValidateProcess
from .private_move_copy import PrivateMoveCopy


# This private, opt-in stream is separate from the lossy breadcrumb queue.
# A full file-id selector is required; no paths or raw selector are persisted.
_PRIVATE_STATUS_JOIN_LOCK = Lock()
_PRIVATE_STATUS_JOIN_STATE: dict[str, object] = {}
_PRIVATE_STATUS_JOIN_LIMIT = 2 * 1024 * 1024
_PRIVATE_TERMINAL_JOIN_LIMIT = 32 * 1024 * 1024


def _private_status_join_target() -> Optional[str]:
    directory = os.environ.get("SEEDSYNC_PRIVATE_STATUS_JOIN_DIR")
    target = os.environ.get("SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID")
    return target if directory and target else None


def _private_terminal_target() -> Optional[tuple[str, str, str]]:
    """Select one exact pair/root for the opt-in terminal join."""
    if os.environ.get("SEEDSYNC_PRIVATE_TERMINAL_JOIN") != "1":
        return None
    target = _private_status_join_target()
    try:
        parts = json.loads(target) if target else None
        if isinstance(parts, list) and len(parts) == 2 and all(type(x) is str and x for x in parts) and \
                ModelFile.build_file_id(parts[1], parts[0]) == target:
            return target, parts[0], parts[1]
    except (TypeError, ValueError):
        pass
    return None


def _private_terminal_emit(owner: object, target: str, phase: str, details: dict[str, object]) -> None:
    try:
        selected = _private_terminal_target()
        if selected is not None and selected[0] == target:
            def decimal_sizes(value: object) -> object:
                if isinstance(value, dict):
                    return {key: str(item) if isinstance(key, str) and
                            (key == "size" or key.endswith("_size")) and type(item) is int
                            else decimal_sizes(item) for key, item in value.items()}
                if isinstance(value, list):
                    return [decimal_sizes(item) for item in value]
                return value
            _private_status_join(owner, target, "terminal_" + phase,
                                 {"thread": str(get_ident()), **cast(dict[str, object], decimal_sizes(details))})
    except Exception:
        _private_status_join_incomplete(owner, target, "terminal_" + phase)


def _private_pending_join_emit(owner: object, target: str, phase: str, details: dict[str, object]) -> None:
    """Deduplicate unchanged selected pending snapshots without changing routing."""
    try:
        if _private_terminal_target() is None:
            return
        fingerprint = json.dumps({key: value for key, value in details.items() if key != "poll"},
                                 sort_keys=True, separators=(",", ":"))
        with _PRIVATE_STATUS_JOIN_LOCK:
            state = _PRIVATE_STATUS_JOIN_STATE
            if state.get("pid") != os.getpid():
                state.clear()
                state.update(pid=os.getpid(), count=0, size=0, stopped=False)
            if state.get("pending_join_target") != target:
                state["pending_join_target"] = target
                state["pending_join_last"] = {}
            previous = state.setdefault("pending_join_last", {})
            key = phase
            if isinstance(previous, dict) and previous.get(key) == fingerprint:
                return
            if isinstance(previous, dict):
                previous[key] = fingerprint
        _private_terminal_emit(owner, target, phase, details)
    except Exception:
        _private_status_join_incomplete(owner, target, "terminal_" + phase)


def _private_terminal_tree_observation(files: object, pair: str, path: str, *, pair_unknown: bool = False) -> dict[str, object]:
    """Inspect only the selected already-emitted root and its leaf path."""
    parts = path.split("/")
    if not parts or any(part in ("", ".", "..") for part in parts) or "\\" in path:
        return {"state": "unknown"}
    if not isinstance(files, (list, tuple)):
        return {"state": "unobserved"}
    roots = [item for item in files if isinstance(item, SystemFile) and
             item.path_pair_id == pair and item.name == parts[0]]
    if len(roots) != 1:
        return {"state": ("unknown" if pair_unknown else "absent") if not roots else "ambiguous", "root_count": len(roots)}
    current = roots[0]
    for part in parts[1:]:
        if not current.is_dir:
            return {"state": "unknown" if pair_unknown else "absent", "root_count": 1}
        matches = [child for child in current.iter_children() if child.name == part]
        if len(matches) != 1:
            return {"state": ("unknown" if pair_unknown else "absent") if not matches else "ambiguous", "root_count": 1}
        current = matches[0]
    return {"state": "present", "root_count": 1, "size": current.size,
            "is_dir": current.is_dir}


def _private_effective_node(root: object, parts: list[str]) -> dict[str, object]:
    """Observe one already-selected tree without exposing its path."""
    node = root
    if node is None:
        return {"state": "absent"}
    for part in parts:
        if not getattr(node, "is_dir", False):
            return {"state": "absent"}
        matches = [child for child in node.iter_children() if child.name == part]
        if len(matches) != 1:
            return {"state": "absent" if not matches else "ambiguous"}
        node = matches[0]
    mtime = getattr(node, "mtime_ns", None)
    return {"state": "present", "size": getattr(node, "size", None),
            "mtime_ns": str(mtime) if type(mtime) is int else None,
            "is_dir": getattr(node, "is_dir", None),
            "staging": getattr(node, "is_staging", None),
            "staging_origin": getattr(node, "has_staging_origin", None),
            "collision": getattr(node, "has_staging_collision", None)}


def _private_effective_model_node(root: object, parts: list[str], controller: object = None) -> dict[str, object]:
    node = root
    if node is None:
        return {"state": "absent"}
    for part in parts:
        if not getattr(node, "is_dir", False):
            return {"state": "absent"}
        matches = [child for child in node.iter_children() if child.name == part]
        if len(matches) != 1:
            return {"state": "absent" if not matches else "ambiguous"}
        node = matches[0]
    state = getattr(node, "state", None)
    if controller is not None:
        page_record = getattr(controller, "_model_file_page_record_with_overlay", None)
        if not callable(page_record):
            return {"state": "unknown"}
        record = page_record(node)
        if not isinstance(record, dict):
            return {"state": "unknown"}
        return {"state": "present", "local_size": record.get("local_size"),
                "remote_size": record.get("remote_size"), "basis": "child_api_live"}
    return {"state": "present", "local_size": getattr(node, "local_size", None),
            "remote_size": getattr(node, "remote_size", None),
            "local_present": getattr(node, "local_present", None),
            "model_state": getattr(state, "name", None)}


def _private_effective_live(controller: object, root_id: str, parts: list[str]) -> dict[str, object]:
    with controller._Controller__model_lock:
        model = controller._Controller__model
        try:
            root = model.get_file(root_id)
        except ModelError:
            root = None
        return {"version": getattr(model, "version", None),
                "leaf": _private_effective_model_node(root, parts, controller)}


def _private_terminal_scan(owner: object, scan: object, side: str = "local") -> None:
    selected = _private_terminal_target()
    if selected is None or scan is None:
        return
    target, pair, name = selected
    try:
        if pair not in getattr(scan, "scanned_path_pair_ids", set()) and \
                pair not in getattr(scan, "unknown_path_pair_ids", set()):
            return
        observation = _private_terminal_tree_observation(
            scan.files, pair, name, pair_unknown=pair in getattr(scan, "unknown_path_pair_ids", set()),
        )
        root_name = name.split("/")[0]
        fingerprints = getattr(scan, "unchanged_root_fingerprints_by_pair", {})
        if observation.get("state") == "absent" and isinstance(fingerprints, dict) and \
                root_name in fingerprints.get(pair, {}):
            observation = {"state": "unobserved", "reason": "fingerprint_only"}
        _private_terminal_emit(owner, target, side + "_scan_intake", {
            "scan_session": trace_session_digest(getattr(scan, "session_token", None)),
            "generation": getattr(scan, "generation", None),
            "scan_started_at": str(getattr(scan, "scan_started_at", None)),
            "failed": getattr(scan, "failed", None),
            "final": getattr(scan, "is_scan_final", None),
            "progress": getattr(scan, "is_progress", None),
            "pair_scanned": pair in getattr(scan, "scanned_path_pair_ids", set()),
            "pair_completed": pair in getattr(scan, "completed_path_pair_ids", set()),
            "pair_unknown": pair in getattr(scan, "unknown_path_pair_ids", set()),
            "root_count": observation.get("root_count", 0), "root_size": observation.get("size"),
            "root_is_dir": observation.get("is_dir"), "selected_tree": observation,
            "producer_physical_identity": "not_captured",
        })
    except Exception:
        _private_status_join_incomplete(owner, target, "terminal_" + side + "_scan_intake")


def _private_terminal_retained_snapshot(controller: object, builder: object, selected: tuple[str, str, str]) -> dict[str, object]:
    """Read retained sources and the actual root/child API model view under its lock."""
    _target, pair, path = selected
    parts = path.split("/")
    if not parts or any(part in ("", ".", "..") for part in parts) or "\\" in path:
        return {"local": {"state": "unknown"}, "remote": {"state": "unknown"},
                "model_view": {"state": "unknown"}}
    result: dict[str, object] = {}
    with controller._Controller__model_lock:
        root_id = ModelFile.build_file_id(parts[0], pair)
        for side in ("local", "remote"):
            buckets = getattr(builder, "_ModelBuilder__{}_files_by_pair".format(side), None)
            if not isinstance(buckets, dict):
                result[side] = {"state": "unknown"}
                continue
            bucket = buckets.get(pair)
            if not isinstance(bucket, dict):
                result[side] = {"state": "unknown"}
                continue
            root = bucket.get(root_id)
            result[side] = _private_terminal_tree_observation([root] if root is not None else [], pair, path)
        model = getattr(controller, "_Controller__model", None)
        getter = getattr(model, "get_file", None)
        page_record = getattr(controller, "_model_file_page_record_with_overlay", None)
        if not callable(getter) or not callable(page_record):
            result["model_view"] = {"state": "unknown"}
        else:
            try:
                current = getter(root_id)
            except ModelError:
                current = None
            for part in parts[1:]:
                if current is None or not current.is_dir:
                    current = None
                    break
                matches = [child for child in current.iter_children() if child.name == part]
                if len(matches) != 1:
                    result["model_view"] = {"state": "ambiguous" if matches else "absent"}
                    current = None
                    break
                current = matches[0]
            if current is not None:
                record = page_record(current)
                result["model_view"] = {"state": "unknown"} if not isinstance(record, dict) else {
                    "state": "present", "local_size": record.get("local_size"),
                    "remote_size": record.get("remote_size")}
            elif "model_view" not in result:
                result["model_view"] = {"state": "absent"}
    view = result.get("model_view")
    if isinstance(view, dict):
        view["basis"] = "child_api_live" if len(parts) > 1 else "root_api_live"
    return result


def _private_status_join(controller: object, target: str, phase: str, details: dict[str, object]) -> None:
    """Write bounded path-free diagnostic records; failures never affect the update."""
    try:
        if target != _private_status_join_target():
            return
        with _PRIVATE_STATUS_JOIN_LOCK:
            state = _PRIVATE_STATUS_JOIN_STATE
            if state.get("pid") != os.getpid():
                state.clear()
                state.update(pid=os.getpid(), count=0, size=0, stopped=False)
            if state["stopped"]:
                return
            if "path" not in state:
                path = os.path.join(os.environ["SEEDSYNC_PRIVATE_STATUS_JOIN_DIR"],
                                    "status-join-{}.jsonl".format(secrets.token_hex(12)))
                fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                os.close(fd)
                state["path"] = path
            record = {"schema": "seedsync.private-status-join.v1", "sequence": state["count"],
                      "monotonic_ns": str(time.monotonic_ns()), "wall_ns": str(time.time_ns()),
                      "target_ref": opaque_trace_correlation(target), "phase": phase, **details}
            data = (json.dumps(record, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
            limit = _PRIVATE_TERMINAL_JOIN_LIMIT if _private_terminal_target() is not None else _PRIVATE_STATUS_JOIN_LIMIT
            if int(state["size"]) + len(data) > limit - 512:
                data = (json.dumps({"schema": "seedsync.private-status-join.v1", "phase": "capture_limit",
                                    "sequence": state["count"], "later_events_omitted": True}) + "\n").encode("utf-8")
                state["stopped"] = True
            with open(cast(str, state["path"]), "ab") as stream:
                stream.write(data)
                stream.flush()
            state["size"] = int(state["size"]) + len(data)
            state["count"] = int(state["count"]) + 1
    except Exception:
        # A missing or incomplete stream is not evidence of a complete window.
        try:
            _PRIVATE_STATUS_JOIN_STATE["stopped"] = True
            controller.logger.warning("Private status join capture failed; coverage is incomplete")
        except Exception:
            pass


def _private_status_join_incomplete(controller: object, target: str, phase: str) -> None:
    """End the stream when a producer cannot construct a required record."""
    try:
        _private_status_join(controller, target, "capture_incomplete", {"failed_phase": phase})
        with _PRIVATE_STATUS_JOIN_LOCK:
            _PRIVATE_STATUS_JOIN_STATE["stopped"] = True
    except Exception:
        pass
    try:
        controller.logger.warning("Private status join capture incomplete; producer record failed")
    except Exception:
        pass


def _private_status_join_model(model: object, target: str) -> dict[str, object]:
    try:
        item = model.get_file(target)
        state = getattr(item, "state", None)
        return {"present": True, "state": getattr(state, "name", "unknown"),
                "pair_ref": opaque_trace_correlation(getattr(item, "path_pair_id", None)),
                "version": getattr(model, "version", None)}
    except ModelError:
        return {"present": False}
    except Exception:
        return {"present": None}

if TYPE_CHECKING:
    from .controller import Controller


# A 100 ms healthy-active cadence keeps transfer updates responsive. The earlier
# one-second backoff gave LFTP more time to service SFTP response pipes through
# its single PTY between interactive ``jobs -v`` status commands.
_ACTIVE_LFTP_STATUS_POLL_INTERVAL = timedelta(milliseconds=100)
_FIRST_ACTIVE_STATUS_RETRY = timedelta(seconds=5)
_COMPLETION_GATE_LFTP_SOURCES = frozenset({
    "cached_error", "cached_idle", "cached_inflight", "cached_retry",
    "cached_unhealthy", "error_empty", "fresh_healthy", "fresh_unhealthy",
    "inflight_empty", "retry_empty", "unhealthy_empty",
})


def _datetime_strictly_after(left: object, right: object) -> Optional[bool]:
    """Compare datetimes by instant, preserving local-time DST folds.

    Naive datetimes are interpreted in the process-local timezone, matching
    the existing ``datetime.now()`` timestamps used by scanner and move
    lifecycle records. Mixed naive/aware values and conversion failures are
    unknown so callers retain their conservative behavior.
    """
    if not isinstance(left, datetime) or not isinstance(right, datetime):
        return None
    try:
        left_aware = left.utcoffset() is not None
        right_aware = right.utcoffset() is not None
        if left_aware != right_aware:
            return None
        return left.astimezone(timezone.utc) > right.astimezone(timezone.utc)
    except Exception:
        return None
_SCAN_AUTHORITY_DIAGNOSTIC_ONLY_KEYS = frozenset({
    "publication_id",
    "model_version",
    "local_scan_generation",
    "remote_scan_generation",
})
_ACTIVE_DELTA_REJECTION_CORRELATION_TARGET_LIMIT = 16
_ACTIVE_DELTA_REJECTION_CORRELATION_COUNT_LIMIT = 128
_SCAN_ADOPTION_TRACE_CATEGORY = "scan.adoption"
_SCAN_ADOPTION_TRACE_ROOT_SAMPLE_LIMIT = 16
_SCAN_STATUS_PUBLICATION_JOIN_LIMIT = 4
_SELECTED_ROOT_OUTCOME_DIAGNOSTIC_LIMIT = 8


def _record_selected_root_scan_join(
        controller: "Controller", scan: object, *, side: str,
        pending_targets: object,
        local_scan_mode: object = None, accepted_local_roots: object = None,
        selected_root_targets: object = (),
) -> None:
    """Join an accepted scan's opaque session identity to selected roots, boundedly."""
    selected = _private_terminal_target()
    selected_pair_scanned = False
    if selected is not None and side == "local" and accepted_local_roots is not None:
        try:
            selected_pair_scanned = selected[1] in getattr(scan, "scanned_path_pair_ids", set())
        except Exception:
            _private_status_join_incomplete(controller, selected[0], "terminal_local_adoption")
    if selected_pair_scanned and selected is not None:
        try:
            target = selected[0]
            if isinstance(accepted_local_roots, dict):
                present = target in accepted_local_roots
            elif isinstance(accepted_local_roots, (list, tuple, set, frozenset)):
                present = any(isinstance(item, SystemFile) and
                              ModelFile.build_file_id(item.name, item.path_pair_id) == target
                              for item in accepted_local_roots)
            else:
                present = None
            regular_match = None
            if isinstance(accepted_local_roots, dict):
                source = accepted_local_roots.get(target)
                builder = getattr(controller, "_Controller__model_builder", None)
                buckets = getattr(builder, "_ModelBuilder__local_files_by_pair", None)
                if isinstance(source, tuple) and len(source) == 3 and isinstance(source[0], SystemFile) and \
                        not source[0].is_dir and isinstance(buckets, dict):
                    bucket = buckets.get(selected[1], {})
                    regular_match = bucket.get(target) is source[0] if isinstance(bucket, dict) else None
            _private_terminal_emit(controller, target, "local_adoption", {
                "mode": local_scan_mode, "root_present": present,
                "generation": getattr(scan, "generation", None),
                "scan_session": trace_session_digest(getattr(scan, "session_token", None)),
                "regular_builder_object_match": regular_match,
            })
        except Exception:
            _private_status_join_incomplete(controller, selected[0], "terminal_local_adoption")
    try:
        if not _controller_breadcrumb_effectively_enabled(controller, "scan.authority", "info"):
            return
        if side == "local" and accepted_local_roots is not None:
            targets = []
            seen = set()
            omitted = False
            if isinstance(pending_targets, (set, frozenset, list, tuple)):
                for entry in pending_targets:
                    if not isinstance(entry, tuple) or len(entry) < 2 or \
                            not isinstance(entry[0], str) or not entry[0] or \
                            (entry[1] is not None and not isinstance(entry[1], str)):
                        continue
                    file_id = ModelFile.build_file_id(entry[0], entry[1])
                    if file_id in seen:
                        continue
                    if len(targets) >= _SCAN_ADOPTION_TRACE_ROOT_SAMPLE_LIMIT:
                        omitted = True
                        break
                    seen.add(file_id)
                    targets.append((file_id, entry[1]))
            if isinstance(selected_root_targets, (list, tuple, set, frozenset)):
                for entry in selected_root_targets:
                    if not isinstance(entry, tuple) or len(entry) != 2 or \
                            not isinstance(entry[0], str) or not entry[0] or \
                            (entry[1] is not None and not isinstance(entry[1], str)):
                        continue
                    file_id, pair_id = entry
                    if file_id in seen:
                        continue
                    if len(targets) >= _SCAN_ADOPTION_TRACE_ROOT_SAMPLE_LIMIT:
                        omitted = True
                        break
                    seen.add(file_id)
                    targets.append((file_id, pair_id))
            if not targets:
                return

            accepted_by_id = {}
            accepted_known = isinstance(accepted_local_roots, (dict, list, tuple, set, frozenset))
            target_ids = {file_id for file_id, _pair_id in targets}
            if isinstance(accepted_local_roots, dict):
                for file_id in target_ids:
                    entry = accepted_local_roots.get(file_id)
                    root = entry[0] if isinstance(entry, tuple) and len(entry) == 3 else None
                    if isinstance(file_id, str) and isinstance(root, SystemFile):
                        accepted_by_id[file_id] = (root, entry[1], entry[2])
            elif isinstance(accepted_local_roots, (list, tuple, set, frozenset)):
                for root in accepted_local_roots:
                    if isinstance(root, SystemFile):
                        file_id = ModelFile.build_file_id(root.name, root.path_pair_id)
                        if file_id in target_ids:
                            accepted_by_id[file_id] = (root, None, None)
                            target_ids.discard(file_id)
                            if not target_ids:
                                break

            scan_roots = {}
            raw_roots = getattr(scan, "files", None)
            if isinstance(raw_roots, (list, tuple)):
                scan_targets = {file_id for file_id, _pair_id in targets}
                for root in raw_roots:
                    if isinstance(root, SystemFile):
                        file_id = ModelFile.build_file_id(root.name, root.path_pair_id)
                        if file_id in scan_targets:
                            scan_roots[file_id] = root
                            scan_targets.discard(file_id)
                            if not scan_targets:
                                break
            scan_pair_tokens = getattr(scan, "_scan_authority_tokens_by_pair", None)
            if not isinstance(scan_pair_tokens, dict):
                scan_pair_tokens = {}
            failure_pair_tokens = getattr(scan, "_scan_failure_tokens_by_pair", None)
            if isinstance(failure_pair_tokens, dict):
                scan_pair_tokens = {**failure_pair_tokens, **scan_pair_tokens}
            scan_session = getattr(scan, "session_token", None)
            scan_generation = getattr(scan, "generation", None)
            scan_final = getattr(scan, "is_scan_final", None)
            targeted_scan = getattr(scan, "is_targeted_scan", None)
            scanned_pairs = getattr(scan, "scanned_path_pair_ids", None)
            completed_pairs = getattr(scan, "completed_path_pair_ids", None)
            unknown_pairs = getattr(scan, "unknown_path_pair_ids", None)
            diagnostic_outcomes = getattr(scan, "diagnostic_root_scan_outcomes_by_pair", None)
            diagnostic_outcomes_omitted = getattr(
                scan, "diagnostic_root_scan_outcomes_omitted_by_pair", set(),
            )

            def pair_member(values: object, pair_id: Optional[str]) -> Optional[bool]:
                if isinstance(values, (set, frozenset)):
                    return pair_id in values
                return None

            mode = local_scan_mode if local_scan_mode in {"legacy", "progressive"} else "unknown"
            for file_id, pair_id in targets:
                accepted = accepted_by_id.get(file_id)
                accepted_root = accepted[0] if accepted is not None else None
                accepted_session = accepted[1] if accepted is not None else None
                accepted_generation = accepted[2] if accepted is not None else None
                token = scan_pair_tokens.get(pair_id) if isinstance(scan_pair_tokens, dict) else None
                if isinstance(token, tuple) and len(token) == 2:
                    scan_pair_session, scan_pair_generation = token
                else:
                    scan_pair_session, scan_pair_generation = scan_session, scan_generation
                pair_session, pair_generation = scan_pair_session, scan_pair_generation
                coverage_comparable = True
                if isinstance(accepted_session, str) and accepted_session and \
                        type(accepted_generation) is int and accepted_generation >= 0:
                    coverage_comparable = (accepted_session, accepted_generation) == (
                        scan_pair_session, scan_pair_generation,
                    )
                    pair_session, pair_generation = accepted_session, accepted_generation
                session_known = isinstance(pair_session, str) and bool(pair_session)
                generation_known = type(pair_generation) is int and pair_generation >= 0
                source_scanned = pair_member(scanned_pairs, pair_id) if coverage_comparable else None
                source_completed = pair_member(completed_pairs, pair_id) if coverage_comparable else None
                source_unknown = pair_member(unknown_pairs, pair_id) if coverage_comparable else None
                root_outcome = None
                root_final_complete = None
                root_staging_complete = None
                outcome_map = diagnostic_outcomes.get(pair_id) if isinstance(diagnostic_outcomes, dict) else None
                # The diagnostic map is keyed by opaque selected file id so
                # no path or leaf name crosses the breadcrumb boundary.
                outcome = outcome_map.get(file_id) if isinstance(outcome_map, dict) else None
                outcome_omitted = pair_id in diagnostic_outcomes_omitted
                if outcome_omitted:
                    root_outcome = "unknown"
                elif isinstance(outcome, tuple) and len(outcome) == 2 and \
                        all(type(value) is bool for value in outcome):
                    root_final_complete, root_staging_complete = outcome
                    root_outcome = "complete" if outcome == (True, True) else "incomplete"
                elif isinstance(outcome_map, dict) and file_id not in outcome_map:
                    root_outcome = "missing"
                else:
                    root_outcome = "unknown"
                final_known = type(scan_final) is bool and coverage_comparable
                if source_completed is True:
                    target_covered = True
                elif source_completed is False and final_known and source_scanned is not None and \
                        source_unknown is not None:
                    target_covered = bool(scan_final and source_scanned and not source_unknown)
                else:
                    target_covered = None
                details = {
                    "scan_side": "local",
                    "local_scan_digest": trace_session_digest(pair_session) if session_known else None,
                    "scan_generation": pair_generation if generation_known else None,
                    "scan_final": scan_final if final_known else None,
                    "scan_final_known": final_known,
                    "adopted": accepted_root is not None if accepted_known else None,
                    "root_present": accepted_root is not None if accepted_known else None,
                    "selected_root_omissions": omitted,
                    "captured_monotonic_ns": time.monotonic_ns(),
                    "p": {
                        "m": mode,
                        "so": opaque_trace_correlation(
                            "system-root-object|{}".format(id(scan_roots[file_id]))
                        ) if file_id in scan_roots else None,
                        "ao": opaque_trace_correlation(
                            "system-root-object|{}".format(id(accepted_root))
                        ) if isinstance(accepted_root, SystemFile) else None,
                        "sp": source_scanned,
                        "cp": source_completed,
                        "up": source_unknown,
                        "tp": targeted_scan if type(targeted_scan) is bool else None,
                        "tc": target_covered,
                        "ro": root_outcome,
                        "rf": root_final_complete,
                        "rs": root_staging_complete,
                        "rc": "omitted" if outcome_omitted
                        else "complete" if isinstance(outcome_map, dict) else "unknown",
                    },
                }
                controller._record_completion_scan_join_breadcrumb(
                    file_id, "scan_root_adopted", details,
                )
            return
        session_token = getattr(scan, "session_token", None)
        generation = getattr(scan, "generation", None)
        roots = getattr(scan, "files", None)
        if type(session_token) is not str or not session_token or type(generation) is not int or \
                generation < 0 or not isinstance(roots, (list, tuple)) or \
                not isinstance(pending_targets, (set, list, tuple)):
            return
        completed = getattr(scan, "completed_path_pair_ids", set())
        scanned = getattr(scan, "scanned_path_pair_ids", set())
        unknown = getattr(scan, "unknown_path_pair_ids", set())
        completed = completed if isinstance(completed, set) else set()
        scanned = scanned if isinstance(scanned, set) else set()
        unknown = unknown if isinstance(unknown, set) else set()
        final = getattr(scan, "is_scan_final", None)
        covered = sorted(
            {
                (entry[0], entry[1]) for entry in pending_targets
                if isinstance(entry, tuple) and len(entry) >= 2
                and isinstance(entry[0], str) and (entry[1] is None or isinstance(entry[1], str))
                and (entry[1] in completed or (
                    final is True and entry[1] in scanned and entry[1] not in unknown
                ))
            },
            key=lambda item: (item[0], item[1] or ""),
        )
        omitted = len(covered) > _SCAN_ADOPTION_TRACE_ROOT_SAMPLE_LIMIT
        covered_targets = set(covered[:_SCAN_ADOPTION_TRACE_ROOT_SAMPLE_LIMIT])
        if not covered_targets:
            return
        present_targets = {
            (root.name, root.path_pair_id) for root in roots
            if isinstance(root, SystemFile) and (root.name, root.path_pair_id) in covered_targets
        }
        for name, pair_id in sorted(covered_targets, key=lambda item: (item[0], item[1] or "")):
            pair_tokens = getattr(scan, "_scan_authority_tokens_by_pair", None)
            if isinstance(pair_tokens, dict):
                token = pair_tokens.get(pair_id)
                if not isinstance(token, tuple) or len(token) != 2:
                    continue
                pair_session, pair_generation = token
            else:
                pair_session, pair_generation = session_token, generation
            if type(pair_session) is not str or not pair_session or type(pair_generation) is not int or \
                    pair_generation < 0:
                continue
            root_id = ModelFile.build_file_id(name, pair_id)
            scan_identity = {
                "local_scan_digest" if side == "local" else "remote_scan_digest":
                    trace_session_digest(pair_session),
            }
            controller._record_completion_scan_join_breadcrumb(
                root_id,
                "scan_root_adopted",
                {
                    "scan_side": side,
                    **scan_identity,
                    "scan_generation": pair_generation,
                    "scan_final": final if type(final) is bool else None,
                    "scan_final_known": type(final) is bool,
                    "adopted": True,
                    "root_present": (name, pair_id) in present_targets,
                    "selected_root_omissions": omitted,
                    "captured_monotonic_ns": time.monotonic_ns(),
                },
            )
    except Exception:
        logger = getattr(controller, "logger", None)
        if logger is not None:
            logger.debug("Ignoring selected-root scan join breadcrumb failure", exc_info=True)


def _sample_pre_poll_active_scan_targets(
        controller: "Controller", pre_poll_file_ids: set[str],
) -> tuple[list[tuple[str, str, Optional[str]]], bool]:
    """Keep a small identity map for the active roots already selected for scanning."""
    targets: list[tuple[str, str, Optional[str]]] = []
    seen: set[str] = set()
    incomplete = False

    def add_target(name: object, path_pair_id: object) -> None:
        nonlocal incomplete
        if not isinstance(name, str) or not name or not (
                path_pair_id is None or isinstance(path_pair_id, str)):
            incomplete = True
            return
        file_id = ModelFile.build_file_id(name, path_pair_id)
        if file_id not in pre_poll_file_ids or file_id in seen:
            return
        if len(targets) >= _SCAN_ADOPTION_TRACE_ROOT_SAMPLE_LIMIT:
            incomplete = True
            return
        seen.add(file_id)
        targets.append((file_id, name, path_pair_id))

    for source in (
            getattr(controller, "_Controller__active_downloading_file_names", ()) or (),
            getattr(controller, "_Controller__prev_downloading_file_names", ()) or (),
    ):
        for entry in source:
            if isinstance(entry, tuple) and len(entry) >= 2:
                add_target(entry[0], entry[1])
            else:
                incomplete = True
    for status in getattr(controller, "_Controller__last_lftp_statuses", ()) or ():
        if getattr(status, "state", None) in (LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING):
            add_target(getattr(status, "name", None), getattr(status, "path_pair_id", None))
    return targets, incomplete


def _record_active_scan_adoption_join(
        controller: "Controller", scan: object, *, pre_poll_targets: object,
        pre_poll_targets_incomplete: bool,
        pending_targets: object, active_files: object,
        setter_succeeded: bool, poll_correlation: object,
        raw_active_files: object = None, handoff_file_ids: object = None,
        current_process_final_file_ids: object = None,
) -> None:
    """Record selected inputs and the Builder setter outcome, not model publication."""
    try:
        if not _controller_breadcrumb_effectively_enabled(controller, "scan.authority", "info"):
            return

        selected: dict[str, tuple[str, Optional[str]]] = {}
        omitted = bool(pre_poll_targets_incomplete)

        def add_target(file_id: str, name: object, path_pair_id: object) -> None:
            nonlocal omitted
            if file_id in selected:
                return
            if len(selected) >= _SCAN_ADOPTION_TRACE_ROOT_SAMPLE_LIMIT:
                omitted = True
                return
            selected[file_id] = (name, path_pair_id)

        for file_id, name, path_pair_id in pre_poll_targets:
            add_target(file_id, name, path_pair_id)
        for name, path_pair_id, _ in pending_targets:
            add_target(ModelFile.build_file_id(name, path_pair_id), name, path_pair_id)
        if not selected:
            return

        roots = active_files if isinstance(active_files, (list, tuple)) else None
        raw_roots = raw_active_files if isinstance(raw_active_files, (list, tuple)) else roots
        root_staging_by_id: dict[str, Optional[bool]] = {}
        raw_root_ids: set[str] = set()
        if roots is not None:
            for root in roots:
                if not isinstance(root, SystemFile):
                    continue
                root_id = ModelFile.build_file_id(root.name, getattr(root, "path_pair_id", None))
                if root_id in selected:
                    is_staging = getattr(root, "is_staging", None)
                    root_staging_by_id[root_id] = is_staging if type(is_staging) is bool else None
        if raw_roots is not None:
            for root in raw_roots:
                if not isinstance(root, SystemFile):
                    continue
                root_id = ModelFile.build_file_id(root.name, getattr(root, "path_pair_id", None))
                if root_id in selected:
                    raw_root_ids.add(root_id)

        pair_tokens = getattr(scan, "_scan_authority_tokens_by_pair", None)
        session_token = getattr(scan, "session_token", None)
        generation = getattr(scan, "generation", None)
        timestamp = getattr(scan, "timestamp", None)
        started_at = getattr(scan, "scan_started_at", None)
        scan_final = getattr(scan, "is_scan_final", None)
        scan_failed = getattr(scan, "failed", None)
        scanned_pairs = getattr(scan, "scanned_path_pair_ids", None)
        completed_pairs = getattr(scan, "completed_path_pair_ids", None)
        unknown_pairs = getattr(scan, "unknown_path_pair_ids", None)
        safe_poll = _safe_lftp_status_poll_correlation(poll_correlation)
        captured_utc = datetime.now(timezone.utc).isoformat()
        captured_monotonic_ns = time.monotonic_ns()
        timestamp_value = timestamp.isoformat() if isinstance(timestamp, datetime) else None
        started_ms = int(started_at.timestamp() * 1000) if isinstance(started_at, datetime) else None

        def pair_member(pair_ids: object, path_pair_id: Optional[str]) -> Optional[bool]:
            if isinstance(pair_ids, (set, frozenset)):
                return path_pair_id in pair_ids
            return None

        for file_id, (_, path_pair_id) in selected.items():
            token = pair_tokens.get(path_pair_id) if isinstance(pair_tokens, dict) else None
            if isinstance(token, tuple) and len(token) == 2:
                pair_session, pair_generation = token
            elif not isinstance(pair_tokens, dict):
                pair_session, pair_generation = session_token, generation
            else:
                pair_session, pair_generation = None, None
            root_present = file_id in root_staging_by_id if roots is not None else None
            details = {
                "scan_side": "active",
                "selected_root_ref": opaque_trace_correlation(file_id),
                "active_scan_digest": (
                    trace_session_digest(pair_session)
                    if isinstance(pair_session, str) and pair_session else None
                ),
                "scan_generation": (
                    pair_generation if type(pair_generation) is int and pair_generation >= 0 else None
                ),
                "scan_final": scan_final if type(scan_final) is bool else None,
                "scan_failed": scan_failed if type(scan_failed) is bool else None,
                "scan_result_timestamp": timestamp_value,
                "scan_started_at_ms": started_ms if type(started_ms) is int and started_ms >= 0 else None,
                "scan_started_at_known": type(started_ms) is int and started_ms >= 0,
                "captured_utc": captured_utc,
                "captured_monotonic_ns": captured_monotonic_ns,
                "poll_correlation": safe_poll,
                "setter_succeeded": setter_succeeded,
                "root_in_setter_input": root_present,
                "root_in_scan_result": file_id in raw_root_ids if raw_roots is not None else None,
                "handoff_suppressed": (
                    file_id in handoff_file_ids if isinstance(handoff_file_ids, (set, frozenset)) else None
                ),
                "current_process_final_publication": (
                    file_id in current_process_final_file_ids
                    if isinstance(current_process_final_file_ids, (set, frozenset)) else None
                ),
                "root_is_staging": root_staging_by_id.get(file_id) if root_present else None,
                "scanned_pair": pair_member(scanned_pairs, path_pair_id),
                "completed_pair": pair_member(completed_pairs, path_pair_id),
                "unknown_pair": pair_member(unknown_pairs, path_pair_id),
                "selected_root_omissions": omitted,
            }
            controller._record_completion_scan_join_breadcrumb(
                file_id, "active_scan_root_adopted", details,
            )
    except Exception:
        logger = getattr(controller, "logger", None)
        if logger is not None:
            logger.debug("Ignoring active-scan adoption breadcrumb failure", exc_info=True)


def _scan_adoption_root_sample(
        roots: Iterable[object], *, system: bool, population: str, scope: str,
) -> tuple[dict[str, object], tuple[str, ...]]:
    """Return a fixed-size opaque root sample without walking scan trees."""
    values: list[str] = []
    truncated = False
    for root in islice(roots, _SCAN_ADOPTION_TRACE_ROOT_SAMPLE_LIMIT + 1):
        if len(values) == _SCAN_ADOPTION_TRACE_ROOT_SAMPLE_LIMIT:
            truncated = True
            break
        try:
            if system and isinstance(root, SystemFile):
                values.append(opaque_trace_correlation(
                    ModelFile.build_file_id(root.name, root.path_pair_id),
                ))
            elif not system and isinstance(root, ModelFile):
                values.append(opaque_trace_correlation(root.file_id))
        except Exception:
            values.append("invalid")
    values.sort()
    return ({
        "population": population,
        "scope": scope,
        "root_present": bool(values),
        "root_sample_count": count_bucket(len(values)),
        "root_sample_truncated": truncated,
        "root_sample_digest": opaque_trace_correlation("|".join(values)),
    }, tuple(values))


def _local_scan_tick_details(
        scan: Optional[ScannerResult], *, progressive_mode: bool, new_authority: bool,
) -> dict[str, object]:
    """Build finite current-result evidence without changing scan decisions."""
    details: dict[str, object] = {
        "p": scan is not None,
        "m": "progressive" if progressive_mode else "legacy",
        "s": None, "g": None, "pr": None, "f": None, "fa": None, "fu": None,
        "na": bool(new_authority),
    }
    if scan is None:
        return details
    try:
        session = getattr(scan, "session_token", None)
        if isinstance(session, str):
            details["s"] = trace_session_digest(session)
        generation = getattr(scan, "generation", None)
        if type(generation) is int and 0 <= generation <= 2 ** 63 - 1:
            details["g"] = generation
        for key, attribute in (("pr", "is_progress"), ("f", "is_scan_final"),
                               ("fa", "failed"), ("fu", "is_full_snapshot")):
            value = getattr(scan, attribute, None)
            details[key] = value if type(value) is bool else None
    except Exception:
        # A diagnostic property failure leaves remaining fields unknown only.
        pass
    return details


def _record_scan_adoption_breadcrumb(
        controller: "Controller", *, local_scan_generation: object, local_scan_final: object,
        local_scan_healthy: object, phase: str, source_roots: Optional[Iterable[object]] = None,
        builder_roots: Optional[Iterable[object]] = None, model_roots: Optional[Iterable[object]] = None,
        model_version: object = 0, source_adoption: str = "unknown",
        publication_outcome: str = "pending", fast_path_rejection_reason: Optional[str] = None,
        local_scan_tick: Optional[dict[str, object]] = None,
) -> None:
    """Record bounded, opaque scan-adoption evidence after an existing decision."""
    if not _controller_breadcrumb_effectively_enabled(controller, _SCAN_ADOPTION_TRACE_CATEGORY, "info"):
        return
    generation = local_scan_generation if type(local_scan_generation) is int and local_scan_generation >= 0 else 0
    summaries: dict[str, object] = {}
    samples: dict[str, tuple[str, ...]] = {}
    for name, roots, system, population, scope in (
            ("source", source_roots, True, "accepted_source_scan", "local_scan"),
            ("builder", builder_roots, True, "retained_local_builder", "local"),
            ("published", model_roots, False, "published_model", "local+remote"),
    ):
        if roots is not None:
            summaries[name], samples[name] = _scan_adoption_root_sample(
                roots, system=system, population=population, scope=scope,
            )

    def sample_relation(left: str, right: str) -> Optional[str]:
        if left not in samples or right not in samples:
            return None
        left_summary = summaries[left]
        right_summary = summaries[right]
        if not isinstance(left_summary, dict) or not isinstance(right_summary, dict):
            return "unknown"
        if left_summary["root_sample_truncated"] or right_summary["root_sample_truncated"]:
            return "unknown_truncated"
        left_values = set(samples[left])
        right_values = set(samples[right])
        if left_summary["population"] == right_summary["population"] and \
                left_summary["scope"] == right_summary["scope"]:
            return "equal" if left_values == right_values else "unknown"
        if left_values.issubset(right_values):
            return "subset"
        if left_values.isdisjoint(right_values):
            return "absent"
        return "unknown"

    correlation = opaque_trace_correlation(
        "scan.adoption|{}".format(generation)
    )
    controller._Controller__record_breadcrumb(
        stage="scan_adoption", message="scan_adoption", event_type="state_transition",
        category=_SCAN_ADOPTION_TRACE_CATEGORY, level="info", trace_scope="aggregate",
        corr_id="scan-adoption:{}".format(correlation), flow_id="scan-adoption:{}".format(correlation),
        details={
            "local_scan_generation": generation,
            "local_scan_final": bool(local_scan_final),
            "local_scan_healthy": local_scan_healthy if type(local_scan_healthy) is bool else None,
            "local_scan_source": "local_scanner",
            "phase": phase,
            "source": summaries.get("source"),
            "builder": summaries.get("builder"),
            "published": summaries.get("published"),
            "builder_to_published_sample_relation": sample_relation("builder", "published"),
            "root_sample_correlation": next(iter(samples.get("source", ()) or samples.get("builder", ()) or samples.get("published", ())), None),
            "published_model_version": model_version if type(model_version) is int else 0,
            "source_adoption": source_adoption,
            "publication_outcome": publication_outcome,
            "fast_path_rejection_reason": fast_path_rejection_reason,
            "local_scan_tick": dict(local_scan_tick) if isinstance(local_scan_tick, dict) else None,
        },
    )


def _fresh_unique_replacement_statuses(
        raw_statuses: Sequence[object], filtered_statuses: Sequence[object],
        *, poll_healthy: bool, snapshot_fresh: bool, source: object,
) -> dict[str, object]:
    """Build one shared, fail-closed status adapter for Model replacements."""
    if not poll_healthy or not snapshot_fresh or source != "fresh_healthy":
        return {}
    filtered_by_file_id: dict[str, list[object]] = {}
    for status in filtered_statuses:
        file_id = getattr(status, "file_id", None)
        if isinstance(file_id, str):
            filtered_by_file_id.setdefault(file_id, []).append(status)
    raw_by_file_id: dict[str, list[object]] = {}
    for status in raw_statuses:
        file_id = getattr(status, "file_id", None)
        if isinstance(file_id, str):
            raw_by_file_id.setdefault(file_id, []).append(status)
    return {
        file_id: statuses[0]
        for file_id, statuses in filtered_by_file_id.items()
        if len(statuses) == 1 and len(raw_by_file_id.get(file_id, [])) == 1
    }


def _accepted_structural_mirror_identity(
        file: ModelFile, status: object, *, publication_current: bool,
) -> Optional[tuple[int, str]]:
    """Bind only the canonical running owner accepted for this root commit."""
    if publication_current is not True or not isinstance(status, LftpJobStatus):
        return None
    transfer = status.total_transfer_state
    if file.parent is not None or not file.is_dir or \
            file.state != ModelFile.State.DOWNLOADING or file.explicitly_stopped or \
            not file.is_stoppable or status.file_id != file.file_id or \
            status.name != file.full_path or status.path_pair_id != file.path_pair_id or \
            status.type != LftpJobStatus.Type.MIRROR or \
            status.state != LftpJobStatus.State.RUNNING or \
            type(status.id) is not int or status.id < 0 or \
            type(getattr(transfer, "size_local", None)) is not int or transfer.size_local <= 0 or \
            type(getattr(transfer, "percent_local", None)) is not int or transfer.percent_local <= 0:
        return None
    return status.id, status.type.value


def _active_delta_rejection_correlation_identity(file_ids: set[str]) -> str:
    """Bound target-set evidence before deriving the process-local correlation."""
    # A stable ordering would require walking/sorting the entire selected set
    # while holding the model lock. The diagnostic only needs an opaque,
    # bounded correlation sample, so inspect the first bounded set members.
    target_digests = [
        opaque_trace_correlation(file_id)
        for file_id in islice(file_ids, _ACTIVE_DELTA_REJECTION_CORRELATION_TARGET_LIMIT)
    ]
    return "active-delta-targets:{}:{}".format(
        min(len(file_ids), _ACTIVE_DELTA_REJECTION_CORRELATION_COUNT_LIMIT),
        ",".join(target_digests),
    )


def _record_active_delta_rejection_summary(
        controller: object, model: object, reason: str, diagnostics: object,
        file_ids: Optional[set[str]] = None,
) -> None:
    """Write opt-in rejection evidence without influencing model fallback."""
    try:
        breadcrumb_trace = getattr(
            getattr(controller, "_Controller__context", None), "breadcrumb_trace", None,
        )
        recorder = getattr(breadcrumb_trace, "record_active_delta_rejection", None)
        legacy_recorder = getattr(breadcrumb_trace, "record_active_delta_authorization_rejection", None)
        if not _breadcrumb_effectively_enabled(
                breadcrumb_trace, "model.progress", "debug",
        ):
            return
        identity = _active_delta_rejection_correlation_identity(file_ids) if file_ids else reason
        corr_id = "root-progress:{}".format(opaque_trace_correlation(identity))
        if callable(recorder):
            recorder(corr_id, getattr(model, "version", None), reason, diagnostics)
        elif reason == "active_delta_authorization_rejected" and callable(legacy_recorder):
            legacy_recorder(corr_id, getattr(model, "version", None), diagnostics)
    except Exception:
        pass


def _active_delta_diagnostics_snapshot(
        reader: object, root_file_ids: Optional[set[str]] = None,
        status_missing_provenance: Optional[dict[str, object]] = None,
) -> object:
    """Read optional diagnostics without changing the rejection fallback."""
    if not callable(reader):
        return {}
    try:
        if root_file_ids is not None:
            return reader(root_file_ids, status_missing_provenance)
        return reader(None, status_missing_provenance)
    except TypeError:
        try:
            return reader()
        except Exception:
            return {}
    except Exception:
        return {}


def _active_delta_status_count_bucket(count: object) -> str:
    if type(count) is not int or count < 1:
        return "0"
    if count == 1:
        return "1"
    return "2-4" if count <= 4 else "5+"


def _active_delta_status_match_evidence(
        raw_statuses: Sequence[object], filtered_statuses: Sequence[object],
) -> Callable[[str, Optional[str]], Mapping[str, bool]]:
    """Return a transient, identity-free status relation projector.

    The status objects stay in this updater tick.  The builder invokes the
    projector only for the first root whose post-filter status is absent, and
    keeps the resulting five booleans rather than any identity.
    """
    def relations(statuses: Sequence[object], root_file_id: str, path_pair_id: Optional[str]) -> tuple[bool, bool, bool]:
        canonical_match = False
        file_id_match = False
        pair_match = False
        for status in statuses:
            try:
                status_name = status.name
                status_pair_id = status.path_pair_id
                status_file_id = status.file_id
            except Exception:
                continue
            if status_pair_id == path_pair_id:
                pair_match = True
            if status_file_id == root_file_id:
                file_id_match = True
            if type(status_name) is str and (
                    ModelFile.build_file_id(status_name, status_pair_id) == root_file_id):
                canonical_match = True
        return canonical_match, file_id_match, pair_match

    def evidence(root_file_id: str, path_pair_id: Optional[str]) -> Mapping[str, bool]:
        raw_canonical, raw_file_id, raw_pair = relations(raw_statuses, root_file_id, path_pair_id)
        filtered_canonical, filtered_file_id, _ = relations(
            filtered_statuses, root_file_id, path_pair_id,
        )
        return {
            "raw_status_match": raw_canonical or raw_file_id,
            "filtered_status_match": filtered_canonical or filtered_file_id,
            "canonical_match": raw_canonical,
            "file_id_match": raw_file_id,
            "pair_match": raw_pair,
        }

    return evidence


def _active_delta_status_missing_provenance(
        controller: object, *, source: object, fresh: object, healthy: object,
        poll_error: Optional[BaseException], raw_count: int, filtered_count: int,
        active_scan_root_present: bool, poll_decision: Optional[Mapping[str, object]] = None,
) -> dict[str, object]:
    """Project this tick's status intake to fixed scalar rejection evidence."""
    result: dict[str, object] = {
        "poll_source": source if isinstance(source, str) else "error_empty",
        "fresh": bool(fresh), "healthy": bool(healthy),
        "raw_count_bucket": _active_delta_status_count_bucket(raw_count),
        "filtered_count_bucket": _active_delta_status_count_bucket(filtered_count),
        "active_scan_root_present": active_scan_root_present,
        "retry_active": bool(getattr(controller, "_Controller__lftp_status_poll_retry_active", False)),
        "future_state": "none",
    }
    if source in {"cached_inflight", "inflight_empty"}:
        result["failure_reason"] = "inflight"
    elif source in {"cached_retry", "retry_empty"}:
        result["failure_reason"] = "retry_pending"
    elif not bool(healthy):
        backend = getattr(controller, "_Controller__lftp", None)
        failure_reason = _lftp_status_poll_failure_reason(backend, poll_error)
        if failure_reason is not None:
            result["failure_reason"] = failure_reason
    status_future = getattr(controller, "_Controller__lftp_status_future", None)
    if status_future is not None:
        try:
            result["future_state"] = "done" if status_future.done() is True else "pending"
        except Exception:
            result["future_state"] = "pending"
    if isinstance(poll_decision, Mapping):
        result["poll_decision"] = dict(poll_decision)
    return result


def _active_delta_poll_decision_diagnostics(
        controller: object, model_builder: object, latest_active_scan: object,
        *, poll_due: bool, poll_due_reason: Optional[str] = None,
) -> dict[str, object]:
    """Capture fixed pre-scan poll inputs only after the model.progress gate."""
    last_statuses = getattr(controller, "_Controller__last_lftp_statuses", ()) or ()
    try:
        active_scan_count = len(getattr(latest_active_scan, "files", ()) or ())
    except TypeError:
        active_scan_count = 0
    idle_authoritative = bool(getattr(controller, "_Controller__lftp_idle_status_authoritative", False))
    next_poll_present = getattr(controller, "_Controller__next_lftp_status_poll_at", None) is not None
    if poll_due:
        reason = poll_due_reason if poll_due_reason in {
            "no_idle_authority", "cadence_due", "unhealthy_cached_status", "active_scan_lftp_transition",
            "manual_retry_claim",
        } else "unhealthy_cached_status"
        decision = {"poll_due_reason": reason}
    else:
        reason = "cached_status" if last_statuses else "idle_authoritative" if idle_authoritative else "retry_backoff"
        decision = {"poll_suppressed_reason": reason}
    result: dict[str, object] = {
        "idle_authoritative": idle_authoritative,
        "next_poll_present": next_poll_present,
        "last_status_count_bucket": _active_delta_status_count_bucket(len(last_statuses)),
        "active_scan_result_root_count_bucket": _active_delta_status_count_bucket(active_scan_count),
    }
    result.update(decision)
    reader = getattr(model_builder, "active_transfer_delta_poll_decision_diagnostics", None)
    if callable(reader):
        try:
            candidate = reader()
            if isinstance(candidate, Mapping):
                result.update(candidate)
        except Exception:
            pass
    return result


def _active_delta_rejection_trace_enabled(controller: object) -> bool:
    """Gate rejection snapshots before invoking builder diagnostics."""
    try:
        context = getattr(controller, "_Controller__context", None)
        return _breadcrumb_effectively_enabled(
            getattr(context, "breadcrumb_trace", None), "model.progress", "debug",
        )
    except Exception:
        return False


def _scan_authority_semantic_snapshot(snapshot: object) -> dict[str, object]:
    """Exclude per-publication diagnostic identity from semantic comparisons."""
    if not isinstance(snapshot, dict):
        return {}
    return {
        key: value for key, value in snapshot.items()
        if key not in _SCAN_AUTHORITY_DIAGNOSTIC_ONLY_KEYS
    }


def _completion_optional_sort_key(value: Optional[str]) -> tuple[int, str]:
    """Provide a total order for optional Path Pair fields."""
    return (0, "") if value is None else (1, value)


def _completion_entry_sort_key(
        entry: tuple[str, Optional[str], Optional[str]],
) -> tuple[tuple[int, str], ...]:
    """Sort completion targets without comparing None to string values."""
    return tuple(_completion_optional_sort_key(value) for value in entry)


@dataclass(frozen=True)
class _PendingCompletionPublication:
    """One accepted presentation retained while physical completion is pending."""

    overlay: ActiveProgressOverlay
    job_identity: Optional[tuple[int, str]]
    retired_at: Optional[datetime] = field(default=None, compare=False)


def _pending_regular_retirement_current(controller: object, file_id: str, record: object) -> bool:
    """Validate a transient exact-job binding against current owner/config state."""
    if not isinstance(record, tuple) or len(record) != 9 or record[0] != file_id:
        return False
    _, name, pair_id, identity, retired_at, epoch, final_root, staging_root, refresh_generation = record
    if not isinstance(name, str) or not isinstance(identity, tuple) or len(identity) != 2 or \
            type(identity[0]) is not int or identity[0] < 0 or identity[1] != "pget" or \
            not isinstance(retired_at, datetime) or type(epoch) is not int:
        return False
    pending = getattr(controller, "_Controller__pending_completion_file_names", ())
    if not any(entry[0] == name and entry[1] == pair_id for entry in pending):
        return False
    epochs = getattr(controller, "_Controller__transfer_lifecycle_epochs", {})
    if not isinstance(epochs, dict) or epochs.get(file_id, 0) != epoch or \
            getattr(controller, "_Controller__path_pair_refresh_requested", False) or \
            getattr(controller, "_Controller__path_pair_refresh_generation", None) != refresh_generation:
        return False
    pairs = getattr(controller, "_Controller__path_pairs_by_id", {})
    staging = getattr(controller, "_Controller__path_pair_staging_paths", {})
    pair = pairs.get(pair_id) if pair_id is not None and isinstance(pairs, dict) else None
    current_final = getattr(pair, "local_path", None) if pair_id is not None else \
        getattr(controller, "_Controller__legacy_local_path", None)
    current_staging = staging.get(pair_id) if pair_id is not None and isinstance(staging, dict) else \
        getattr(controller, "_Controller__staging_path", None)
    return current_final == final_root and current_staging == staging_root


def _pending_regular_proof_current(
        controller: object, file_id: str, own_fence: Optional[tuple[object, str, int, int]] = None,
) -> Optional[dict[str, object]]:
    records = getattr(controller, "_Controller__pending_regular_retirements", {})
    proofs = getattr(controller, "_Controller__pending_regular_proofs", {})
    if not isinstance(records, dict) or not isinstance(proofs, dict):
        return None
    record, proof = records.get(file_id), proofs.get(file_id)
    if not _pending_regular_retirement_current(controller, file_id, record) or not isinstance(proof, dict):
        return None
    process = getattr(controller, "_Controller__active_scan_process", None)
    root = proof.get("root")
    accumulator = getattr(controller, "_Controller__progressive_local_scan_state", None)
    fences = getattr(accumulator, "_ProgressiveScanAccumulator__move_invalidations_by_root", {})
    if not isinstance(fences, dict):
        return None
    entries = fences.get((record[2], record[1]))
    if own_fence is not None:
        pair_id, root_name, generation, token = own_fence
        if (pair_id, root_name) != (record[2], record[1]) or type(generation) is not int or \
                type(token) is not int or entries != {token: (generation, "pending", None)}:
            return None
    elif entries:
        return None
    if proof.get("job") != record[3] or proof.get("retired_at") != record[4] or \
            proof.get("lifecycle") != record[5] or proof.get("name") != record[1] or \
            proof.get("pair_id") != record[2] or proof.get("scan_session") != getattr(process, "session_token", None) or \
            (proof.get("scan_session"), proof.get("scan_generation")) != \
            getattr(controller, "_Controller__pending_regular_admitted_result", None) or \
            _datetime_strictly_after(proof.get("started_at"), record[4]) is not True or \
            not isinstance(root, SystemFile) or root.is_dir or root.name != record[1] or \
            root.path_pair_id != record[2] or root.status_sidecar_ready or root.has_staging_collision or \
            not isinstance(proof.get("source_identity"), tuple) or len(proof["source_identity"]) != 6 or \
            not isinstance(proof.get("root_authority"), dict):
        return None
    return proof


def _sync_transient_final_sources(controller: object, *, require_published: bool = True) -> None:
    """Keep optional final presentation sources inside their exact lifecycle."""
    records = getattr(controller, "_Controller__transient_final_sources", None)
    builder = getattr(controller, "_Controller__model_builder", None)
    setter = getattr(builder, "set_transient_final_sources", None)
    if not isinstance(records, dict) or not callable(setter):
        return
    epochs = getattr(controller, "_Controller__transfer_lifecycle_epochs", {})
    pairs = getattr(controller, "_Controller__path_pairs_by_id", {})
    staging = getattr(controller, "_Controller__path_pair_staging_paths", {})
    accumulator = getattr(controller, "_Controller__progressive_local_scan_state", None)
    fences = getattr(accumulator, "_ProgressiveScanAccumulator__move_invalidations_by_root", {})
    for file_id, item in tuple(records.items()):
        source, completed, own_fence, original_session, epoch, refresh, final_root, staging_root, identity = item
        pair_id, name, generation, token = own_fence
        pair = pairs.get(pair_id) if pair_id is not None and isinstance(pairs, dict) else None
        current_final = getattr(pair, "local_path", None) if pair_id is not None else \
            getattr(controller, "_Controller__legacy_local_path", None)
        current_staging = staging.get(pair_id) if pair_id is not None and isinstance(staging, dict) else \
            getattr(controller, "_Controller__staging_path", None)
        entries = fences.get((pair_id, name)) if isinstance(fences, dict) else None
        # A later scan may release the fence before its pair snapshot is
        # adopted.  Retain until a post-completion authoritative full result;
        # a scanner session replacement alone is not physical invalidation.
        valid_fence = not entries or entries == {token: (generation, "committed", completed)}
        current_publications = getattr(controller, "_Controller__current_process_final_publication_file_ids", set())
        persisted = getattr(getattr(controller, "_Controller__persist", None), "final_move_succeeded_file_names", set())
        if (require_published and (not isinstance(current_publications, set) or
                                   not isinstance(persisted, set) or
                                   file_id not in current_publications or file_id not in persisted)) or \
                type(epoch) is not int or type(refresh) is not int or \
                not isinstance(final_root, str) or not final_root or \
                not isinstance(staging_root, str) or not staging_root or \
                not isinstance(epochs, dict) or epochs.get(file_id, 0) != epoch or \
                getattr(controller, "_Controller__path_pair_refresh_requested", False) or \
                getattr(controller, "_Controller__path_pair_refresh_generation", None) != refresh or \
                current_final != final_root or current_staging != staging_root or not valid_fence:
            records.pop(file_id, None)
    setter({file_id: item[0] for file_id, item in records.items()})


@dataclass
class _MalformedStatusRecheck:
    """Observation-only continuation for one previously accepted LFTP job."""
    job_identity: tuple[int, str]
    lifecycle_epoch: int
    publication_epoch: int
    scanner_session: str
    requested_at: datetime
    cache_expires_at: datetime
    scan_generation: int
    proof_generation: Optional[int] = None


@dataclass(frozen=True)
class _FreshLftpOwnershipWitness:
    job_identity: tuple[int, str]
    lifecycle_epoch: int
    publication_epoch: int
    scanner_session: str
    cache_expires_at: datetime


def _fresh_lftp_ownership_witnesses(
        controller: object, statuses: Sequence[LftpJobStatus], raw_counts: Mapping[str, int],
        poll_epoch: object,
) -> dict[str, _FreshLftpOwnershipWitness]:
    """Validate the existing fresh ownership witness at its call site."""
    witnesses: dict[str, _FreshLftpOwnershipWitness] = {}
    session = getattr(controller._Controller__active_scan_process, "session_token", None)
    epoch = getattr(controller, "_Controller__progress_publication_epoch", 0)
    epochs = getattr(controller, "_Controller__transfer_lifecycle_epochs", {})
    expiry = getattr(controller, "_Controller__lftp_status_cache_expires_at", None)
    accepted = {ModelFile.build_file_id(name, pair) for name, pair, _ in
                controller._Controller__prev_downloading_file_names}
    if not (type(session) is str and session and type(epoch) is int and epoch == poll_epoch and
            isinstance(epochs, dict) and isinstance(expiry, datetime) and expiry.tzinfo is None and
            expiry > datetime.now()):
        return witnesses
    for status in statuses:
        key = status.file_id
        lifecycle = epochs.get(key, 0)
        if key not in accepted or key in controller._Controller__malformed_status_only_file_ids or \
                raw_counts.get(key) != 1 or status.state != LftpJobStatus.State.RUNNING or \
                status.type not in (LftpJobStatus.Type.GET, LftpJobStatus.Type.PGET) or \
                type(status.id) is not int or status.id < 0 or type(lifecycle) is not int:
            continue
        try:
            if controller._Controller__is_explicitly_stopped(status.name, status.path_pair_id):
                continue
        except Exception:
            continue
        witnesses[key] = _FreshLftpOwnershipWitness((status.id, status.type.value), lifecycle, epoch, session, expiry)
    return witnesses


def _breadcrumb_effectively_enabled(
        breadcrumb_trace: object, category: str, level: str = "info",
) -> bool:
    """Check the complete breadcrumb gate without allocating trace inputs.

    Real collectors and emitters expose ``is_effectively_enabled``.  Older
    controller/test doubles may only expose ``is_enabled``; retain that
    compatibility, while treating record-only fakes as enabled and
    unconfigured mock method results as disabled.
    """
    if breadcrumb_trace is None:
        return False
    missing = object()
    try:
        effective = getattr(breadcrumb_trace, "is_effectively_enabled", missing)
    except Exception:
        return False
    if effective is not missing:
        if not callable(effective):
            return False
        try:
            result = effective(category, level)
            return result if isinstance(result, bool) else False
        except Exception:
            return False
    enabled = getattr(breadcrumb_trace, "is_enabled", None)
    if not callable(enabled):
        return True
    try:
        result = enabled()
        return result if isinstance(result, bool) else False
    except Exception:
        return False


def _controller_breadcrumb_effectively_enabled(
        controller: object, category: str, level: str = "info",
) -> bool:
    context = getattr(controller, "_Controller__context", None)
    return _breadcrumb_effectively_enabled(
        getattr(context, "breadcrumb_trace", None), category, level,
    )


_LOCAL_ROOT_PROOF_TRANSITION_SCHEMA = "local_root_proof_transition.v1"
_LOCAL_ROOT_PROOF_TRANSITION_MAX_TARGETS = 8
_LOCAL_ROOT_PROOF_TRANSITION_VALUES = frozenset({"match", "mismatch", "unknown", "not_checked"})
_LOCAL_ROOT_PROOF_TRANSITION_ENTRIES = frozenset({"absent", "malformed", "present", "unknown"})
_LOCAL_ROOT_PROOF_TRANSITION_ROUTES = frozenset({
    "legacy_scan_final", "progressive_pair_fallback", "progressive_joint_no_delta",
    "progressive_root_sources", "progressive_root_sources_empty", "nonprogressive_empty",
    "accumulator_missing", "source_collection_failed", "unknown",
})


def _pending_root_proof_trace_targets(controller: object, target_ids: object):
    """Bound proof facts to this update's already-selected diagnostic roots."""
    if not _controller_breadcrumb_effectively_enabled(controller, "scan.root_shape", "info"):
        return None
    targets = tuple(dict.fromkeys(
        file_id for file_id in target_ids if isinstance(file_id, str)
    )) if isinstance(target_ids, (set, frozenset, list, tuple)) else ()
    if len(targets) > _LOCAL_ROOT_PROOF_TRANSITION_MAX_TARGETS:
        targets = targets[:_LOCAL_ROOT_PROOF_TRANSITION_MAX_TARGETS]
    coverage = "unknown" if len(targets) == _LOCAL_ROOT_PROOF_TRANSITION_MAX_TARGETS else "complete"
    return {
        "targets": targets, "selected_count": len(targets),
        "omitted_count": None if coverage == "unknown" else 0,
        "coverage": coverage,
    }


def _local_root_proof_transition_snapshot(builder: object, file_id: str, expected_source=None):
    details = None
    try:
        reader = getattr(builder, "local_root_scan_proof_comparison_details", None)
        if callable(reader):
            details = reader(file_id, None, None, expected_source=expected_source)
    except Exception:
        details = None
    if not isinstance(details, dict):
        return {"proof": "unknown", "source": "unknown", "expected": "unknown"}
    entry = details.get("entry")
    source = details.get("builder")
    expected = details.get("expected")
    return {
        "proof": entry if isinstance(entry, str) and entry in _LOCAL_ROOT_PROOF_TRANSITION_ENTRIES else "unknown",
        "source": source if isinstance(source, str) and source in _LOCAL_ROOT_PROOF_TRANSITION_VALUES else "unknown",
        "expected": expected if isinstance(expected, str) and expected in _LOCAL_ROOT_PROOF_TRANSITION_VALUES else "unknown",
    }


def _local_root_proof_transition_outcome(writer, before, after, result, before_expected, after_expected):
    if result == "failed":
        return "failed"
    before_present = before.get("proof") == "present"
    after_present = after.get("proof") == "present"
    if writer == "set_local_files" and before_present and not after_present:
        return "pruned"
    if writer == "adopt_local_root_scan_sources" and before_present and not after_present:
        return "cleared"
    if not before_present and after_present:
        return "bound"
    if writer == "adopt_local_root_scan_sources" and before_present and after_present and \
            before_expected == "mismatch" and after_expected == "match":
        return "rebound"
    if before_present and after_present and before.get("source") == "match" and after.get("source") == "match":
        return "retained"
    if not before_present and not after_present:
        return "absent"
    return "unknown"


def _record_local_root_proof_transition(
        controller: object, file_id: Optional[str], *, writer: str, route: str,
        input_presence: str, before: Mapping[str, str], after: Mapping[str, str],
        outcome: str, selection: Mapping[str, object], target_index: Optional[int] = None,
) -> None:
    """Record one flat, opaque selected-root transition; diagnostic failures are isolated."""
    try:
        context = getattr(controller, "_Controller__context", None)
        trace = getattr(context, "breadcrumb_trace", None)
        if not _breadcrumb_effectively_enabled(trace, "scan.root_shape", "info"):
            return
        root_corr = "completion:" + opaque_trace_correlation(file_id) if isinstance(file_id, str) else None
        before_expected = before.get("expected", "unknown")
        after_expected = after.get("expected", "unknown")
        transition = _local_root_proof_transition_outcome(
            writer, before, after, outcome, before_expected, after_expected,
        )
        details = {
            "schema": _LOCAL_ROOT_PROOF_TRANSITION_SCHEMA,
            "root_corr": root_corr,
            "writer": writer if writer in {"set_local_files", "adopt_local_root_scan_sources"} else "unknown",
            "route": route if route in _LOCAL_ROOT_PROOF_TRANSITION_ROUTES else "unknown",
            "input_presence": input_presence if input_presence in {"present", "absent", "invalid", "not_applicable", "unknown"} else "unknown",
            "outcome": outcome if outcome in {"completed", "failed"} else "unknown",
            "transition": transition,
            "before_proof": before.get("proof", "unknown"),
            "before_source": before.get("source", "unknown"),
            "before_expected": before_expected,
            "after_proof": after.get("proof", "unknown"),
            "after_source": after.get("source", "unknown"),
            "after_expected": after_expected,
            "coverage": selection.get("coverage", "unknown"),
            "selected_count": selection.get("selected_count"),
            "omitted_count": selection.get("omitted_count", 0),
            "target_index": target_index,
        }
        recorder = getattr(trace, "record", None)
        if not callable(recorder):
            return
        signature = json.dumps(details, sort_keys=True, separators=(",", ":"))
        recorder(
            "model_updater", "local_root_proof_transition", details,
            stage="model_builder_local_root_proof_transition",
            event_type="diagnostic", category="scan.root_shape", level="info",
            corr_id=root_corr or opaque_trace_correlation(_LOCAL_ROOT_PROOF_TRANSITION_SCHEMA),
            trace_scope="completion",
            _coalesce_key=opaque_trace_correlation(signature),
        )
    except Exception:
        return


def _run_local_root_proof_writer(
        controller: object, builder: object, writer: str, route: str, call: Callable[[], object],
        *, target_ids: object = (), input_sources: Optional[Mapping[str, object]] = None,
        input_presence: str = "not_applicable",
) -> object:
    """Wrap a real builder proof writer with opt-in scalar before/after evidence."""
    try:
        selected_ids = target_ids() if callable(target_ids) else target_ids
        selection = _pending_root_proof_trace_targets(controller, selected_ids)
    except BaseException:
        return call()
    if selection is None:
        return call()
    try:
        targets = selection["targets"]
        expected_sources: dict[str, Optional[SystemFile]] = {}
        before: dict[str, dict[str, str]] = {}
        per_target_input: dict[str, str] = {}
        for file_id in targets:
            raw = input_sources.get(file_id) if isinstance(input_sources, Mapping) else None
            expected = raw[0] if isinstance(raw, tuple) and len(raw) == 3 and isinstance(raw[0], SystemFile) else None
            expected_sources[file_id] = expected
            before[file_id] = _local_root_proof_transition_snapshot(builder, file_id, expected)
            if input_sources is None:
                per_target_input[file_id] = input_presence
            elif file_id not in input_sources:
                per_target_input[file_id] = "absent"
            elif expected is not None:
                per_target_input[file_id] = "present"
            else:
                per_target_input[file_id] = "invalid"
    except BaseException:
        # Diagnostic preparation must never prevent or alter the authoritative write.
        return call()

    def record(outcome: str) -> None:
        try:
            if not targets:
                if selection.get("selected_count") or selection.get("coverage") == "unknown":
                    _record_local_root_proof_transition(
                        controller, None, writer=writer, route=route, input_presence="unknown",
                        before={"proof": "unknown", "source": "unknown", "expected": "unknown"},
                        after={"proof": "unknown", "source": "unknown", "expected": "unknown"},
                        outcome=outcome, selection=selection,
                    )
            for index, file_id in enumerate(targets):
                after = _local_root_proof_transition_snapshot(builder, file_id, expected_sources.get(file_id))
                _record_local_root_proof_transition(
                    controller, file_id, writer=writer, route=route,
                    input_presence=per_target_input.get(file_id, "unknown"),
                    before=before[file_id], after=after, outcome=outcome,
                    selection=selection, target_index=index,
                )
        except BaseException:
            pass

    try:
        value = call()
    except BaseException:
        record("failed")
        raise
    record("completed")
    return value


def _queue_flow_ids_for_files(
        controller: object, file_ids: Iterable[object],
) -> list[str]:
    """Resolve opaque Queue flows from currently pending Queue dispatches."""
    pending = getattr(controller, "_Controller__pending_queue_dispatches", None)
    flow_factory = getattr(controller, "_Controller__fractional_queue_flow_id", None)
    if not isinstance(pending, dict) or not callable(flow_factory):
        return []
    result: list[str] = []
    for file_id in sorted(
            {value for value in file_ids if isinstance(value, str)},
            key=opaque_trace_correlation,
    ):
        dispatch = pending.get(file_id)
        sequence = getattr(dispatch, "operation_sequence", None)
        if dispatch is None or type(sequence) is not int:
            continue
        try:
            flow_id = flow_factory(file_id, sequence)
        except Exception:
            flow_id = None
        if (
                isinstance(flow_id, str) and
                flow_id.startswith("fractional-queue:") and
                len(flow_id) == len("fractional-queue:") + 16 and
                all(
                    character in "0123456789abcdef"
                    for character in flow_id[len("fractional-queue:"):]
                ) and
                flow_id not in result
        ):
            result.append(flow_id)
        if len(result) >= 16:
            break
    return result


def _record_pending_queue_overlay_publications(
        controller: object,
        authoritative_statuses: Sequence[object],
        displayed_statuses: Sequence[object],
) -> None:
    """Link display-only Queue rows to their pending operation flow."""
    category = "queue.exclusion"
    if not _controller_breadcrumb_effectively_enabled(controller, category, "info"):
        return
    pending = getattr(controller, "_Controller__pending_queue_dispatches", None)
    recorder = getattr(controller, "_Controller__record_breadcrumb", None)
    if not isinstance(pending, dict) or not callable(recorder):
        return
    authoritative_ids = {
        status.file_id for status in authoritative_statuses
        if isinstance(getattr(status, "file_id", None), str)
    }
    synthetic_ids = {
        status.file_id for status in displayed_statuses
        if isinstance(getattr(status, "file_id", None), str)
        and status.file_id not in authoritative_ids
    }
    if not synthetic_ids:
        return
    flow_factory = getattr(controller, "_Controller__fractional_queue_flow_id", None)
    for file_id in islice(synthetic_ids, 128):
        dispatch = pending.get(file_id)
        if dispatch is None:
            continue
        operation_sequence = getattr(dispatch, "operation_sequence", None)
        flow_id = None
        if callable(flow_factory):
            try:
                flow_id = flow_factory(file_id, operation_sequence)
            except Exception:
                flow_id = None
        try:
            recorder(
                stage="queue_fractional_mtime",
                message="queue_overlay_published",
                details={
                    "schema": "fractional_mtime_redownload.queue_overlay.v1",
                    "phase": "synthetic_pending_queue_published",
                    "overlay": "pending_queue",
                    "representation": "synthetic_queued_status",
                    "operation_sequence_present": type(operation_sequence) is int and
                    operation_sequence > 0,
                },
                event_type="diagnostic",
                category=category,
                level="info",
                corr_id="fractional-mtime:{}".format(
                    opaque_trace_correlation(file_id),
                ),
                flow_id=flow_id,
                trace_scope="flow",
            )
        except Exception:
            logger = getattr(controller, "logger", None)
            if logger is not None:
                try:
                    logger.debug("Ignoring pending Queue overlay breadcrumb failure", exc_info=True)
                except Exception:
                    pass


def _lftp_status_lineage_trace_enabled(controller: object) -> bool:
    """Check all lineage consumers before reading the poll token."""
    context = getattr(controller, "_Controller__context", None)
    trace = getattr(context, "breadcrumb_trace", None)
    return any(
        _breadcrumb_effectively_enabled(trace, category, level)
        for category, level in (
            ("model.progress", "debug"),
            (ACTIVE_PROGRESS_TRACE_CATEGORY, "info"),
            ("transfer.lftp.status", "debug"),
            ("transfer.lftp.status", "warning"),
            ("transfer.lftp", "debug"),
            ("transfer.lftp", "warning"),
            ("completion.gate", "info"),
        )
    )


def _record_progress_lineage(
        controller: object, correlation: object, phase: str, details: Optional[Mapping[str, object]] = None,
) -> None:
    """Write bounded causal timing without changing an updater decision."""
    safe_correlation = _safe_lftp_status_poll_correlation(correlation)
    if safe_correlation is None:
        return
    try:
        trace = getattr(getattr(controller, "_Controller__context", None), "breadcrumb_trace", None)
        recorder = getattr(trace, "record_progress_lineage", None)
        if callable(recorder):
            recorder(safe_correlation, phase, details)
    except Exception:
        pass


def _record_progress_lineage_summary(
        controller: object, correlation: object,
        final_details: Optional[Mapping[str, object]] = None,
) -> bool:
    """Project one current updater span into the ordinary durable lane."""
    safe_correlation = _safe_lftp_status_poll_correlation(correlation)
    if safe_correlation is None:
        return False
    try:
        trace = getattr(getattr(controller, "_Controller__context", None), "breadcrumb_trace", None)
        recorder = getattr(trace, "record_progress_lineage_summary", None)
        if callable(recorder):
            return bool(recorder(safe_correlation, final_details))
    except Exception:
        pass
    return False


def _record_lftp_poll_join_breadcrumb(
        controller: object, correlation: object, message: str,
        details: Mapping[str, object],
) -> None:
    """Record a bounded INFO join for one completed LFTP poll, best-effort."""
    safe_correlation = _safe_lftp_status_poll_correlation(correlation)
    category = "completion.gate"
    if safe_correlation is None or not _controller_breadcrumb_effectively_enabled(controller, category, "info"):
        return
    try:
        controller._Controller__record_breadcrumb(
            stage="lftp_status",
            message=message,
            details=dict(details),
            event_type="diagnostic",
            category=category,
            level="info",
            corr_id=safe_correlation,
            flow_id=safe_correlation,
            trace_scope="flow",
        )
    except Exception:
        pass


def _progress_lineage_duration_bucket(duration_ms: int) -> str:
    if duration_ms <= 4:
        return "0-4"
    if duration_ms <= 19:
        return "5-19"
    if duration_ms <= 99:
        return "20-99"
    if duration_ms <= 499:
        return "100-499"
    if duration_ms <= 1999:
        return "500-1999"
    return "2000+"


def _progress_counter_bucket(value: object) -> str:
    """Return a fixed bucket for a progress counter without retaining bytes."""
    if type(value) is not int or value < 0:
        return "none"
    if value == 0:
        return "0"
    if value <= 9:
        return "1-9"
    if value <= 24:
        return "10-24"
    if value <= 49:
        return "25-49"
    if value <= 74:
        return "50-74"
    if value <= 99:
        return "75-99"
    return "100"


_LFTP_STATUS_TRACE_CATEGORY = "transfer.lftp"
_LFTP_STATUS_MEMBERSHIP_TRACE_CATEGORY = "transfer.lftp.membership"
_LFTP_STATUS_TRACE_STAGE = "lftp_status"
_LFTP_STATUS_TRACE_SCHEMA = "lftp_status_authority.v1"
_LFTP_STATUS_TRACE_CORRELATION = "lftp-status-aggregate"
_LFTP_STATUS_TRACE_POLL_CORRELATION_PREFIX = "lftp-poll:"
_LFTP_STATUS_TRACE_COUNT_LIMIT = 128
_LFTP_STATUS_PARSE_OUTCOMES = frozenset({
    "complete_success", "blank_empty", "partial_queue", "hard_error", "not_attempted",
})
_LFTP_STATUS_TRACE_WARNING_OUTCOMES = frozenset({
    "fresh_unhealthy", "unhealthy_empty", "cached_unhealthy",
    "cached_error", "error_empty", "cached_retry", "retry_empty",
})


def _safe_lftp_status_poll_correlation(value: object) -> Optional[str]:
    """Accept only the fixed shape generated by the controller poll seam."""
    if not isinstance(value, str) or not value.startswith(_LFTP_STATUS_TRACE_POLL_CORRELATION_PREFIX):
        return None
    suffix = value[len(_LFTP_STATUS_TRACE_POLL_CORRELATION_PREFIX):]
    if len(suffix) != 16 or any(character not in "0123456789abcdef" for character in suffix):
        return None
    return value


def _lftp_status_poll_failure_reason(
        backend: object, error: Optional[BaseException] = None,
) -> Optional[str]:
    """Return a fixed, non-identifying reason for a failed status poll."""
    backend_reason = getattr(backend, "last_status_poll_failure_reason", None)
    if backend_reason in LFTP_STATUS_POLL_FAILURE_REASONS:
        return backend_reason
    if isinstance(error, LftpJobStatusParserError):
        return "parser_error"
    if isinstance(error, LftpError):
        return "command_error"
    if error is not None:
        return "command_error"
    return "unhealthy_snapshot"


def _schedule_lftp_status_retry(
        controller: "_ControllerCoreAccess", finished_at: datetime,
        *, allow_early_retry: bool = False,
) -> None:
    delay = timedelta(seconds=controller._Controller__lftp_status_poll_retry_seconds)
    expires_at = controller._Controller__lftp_status_cache_expires_at
    # One failed snapshot during a transfer gets an early recovery poll.
    # The LFTP owner still synchronizes any pending response before sending it.
    if allow_early_retry and not controller._Controller__lftp_status_poll_retry_active and \
            delay > _FIRST_ACTIVE_STATUS_RETRY and \
            expires_at is not None and expires_at > finished_at and \
            any(status.state == LftpJobStatus.State.RUNNING for status in controller._Controller__last_lftp_statuses):
        delay = _FIRST_ACTIVE_STATUS_RETRY
    controller._Controller__lftp_idle_status_authoritative = False
    controller._Controller__lftp_status_poll_retry_active = True
    controller._Controller__next_lftp_status_poll_at = finished_at + delay


def _lftp_status_trace_level(source: str, healthy: bool) -> str:
    """Select the policy level using only the completed source category."""
    if source in {"cached_inflight", "inflight_empty"}:
        return "debug"
    return "warning" if source in _LFTP_STATUS_TRACE_WARNING_OUTCOMES or not healthy else "debug"


def _lftp_status_trace_category(controller: object, level: str) -> Optional[str]:
    """Select the enabled legacy or status-specific model inlet category."""
    if _controller_breadcrumb_effectively_enabled(controller, _LFTP_STATUS_TRACE_CATEGORY, level):
        return _LFTP_STATUS_TRACE_CATEGORY
    if _controller_breadcrumb_effectively_enabled(controller, "transfer.lftp.status", level):
        return "transfer.lftp.status"
    return None


def _lftp_status_parser_outcome(controller: object, source: object) -> str:
    """Read the current parser outcome without reusing cached poll state."""
    if not isinstance(source, str) or source not in {
            "fresh_healthy", "fresh_unhealthy", "error_empty", "unhealthy_empty",
    }:
        return "not_attempted"
    backend = getattr(controller, "_Controller__lftp", None)
    outcome = getattr(backend, "last_status_parse_outcome", None)
    return (
        outcome if isinstance(outcome, str) and outcome in _LFTP_STATUS_PARSE_OUTCOMES
        else "not_attempted"
    )


def _record_lftp_status_sample_lineage(
        controller: object, statuses: Sequence[object], poll_correlation: object,
) -> None:
    """Link one unambiguous LFTP record to model-progress lineage.

    This consumer is deliberately gated by ``model.progress`` rather than
    ``transfer.lftp``. Aggregate transfer breadcrumbs may be disabled while
    the model lineage still needs its one-record provenance sample.
    """
    if not _controller_breadcrumb_effectively_enabled(controller, "model.progress", "debug"):
        return
    safe_poll_correlation = _safe_lftp_status_poll_correlation(poll_correlation)
    if safe_poll_correlation is None or len(statuses) != 1:
        return
    try:
        status = statuses[0]
        shape = getattr(status, "record_shape", "none")
        if shape not in {"at", "got", "none"}:
            shape = "none"
        presence = getattr(status, "record_field_presence", {})
        if not isinstance(presence, Mapping):
            presence = {}
        job_correlation = getattr(status, "job_correlation", None)
        if not isinstance(job_correlation, str) or not job_correlation.startswith("lftp-job:") or \
                len(job_correlation) != len("lftp-job:") + 16:
            job_correlation = "unknown"
        lifecycle_epoch = getattr(controller, "_Controller__progress_publication_epoch", None)
        if type(lifecycle_epoch) is not int or lifecycle_epoch < 0:
            lifecycle_epoch = None
        _record_progress_lineage(
            controller, safe_poll_correlation, "status_sample", {
                "record_shape": shape,
                "record_has_bytes": presence.get("bytes") is True,
                "record_has_percent": presence.get("percent") is True,
                "record_has_speed": presence.get("speed") is True,
                "record_has_eta": presence.get("eta") is True,
                "job_correlation": job_correlation,
                "lifecycle_epoch": lifecycle_epoch,
            },
        )
    except Exception:
        logger = getattr(controller, "logger", None)
        if logger is not None:
            try:
                logger.debug("Ignoring LFTP status sample breadcrumb failure", exc_info=True)
            except Exception:
                pass


def _record_lftp_status_breadcrumb(
        controller: object,
        statuses: Sequence[object],
        *,
        source: str,
        fresh: bool,
        healthy: bool,
        poll_due: Optional[bool] = None,
        failure_reason: Optional[str] = None,
        poll_error: Optional[BaseException] = None,
        poll_correlation: Optional[str] = None,
        raw_status_count: Optional[int] = None,
) -> None:
    """Record normalized progress, then the legacy LFTP authority breadcrumb."""
    model = getattr(controller, "_Controller__model", None)
    model_version = getattr(model, "version", None)
    _record_root_progress_status(
        controller, statuses, source=source,
        model_version=model_version if type(model_version) is int else None,
        fresh=fresh, healthy=healthy, poll_correlation=poll_correlation,
    )
    backend = getattr(controller, "_Controller__lftp", None)
    if getattr(backend, "backend_name", "lftp") == "rclone":
        return
    _record_lftp_status_sample_lineage(controller, statuses, poll_correlation)
    level = _lftp_status_trace_level(source, healthy)
    trace_category = _lftp_status_trace_category(controller, level)
    if trace_category is None:
        return
    recorder = getattr(controller, "_Controller__record_breadcrumb", None)
    if not callable(recorder):
        return
    try:
        # Keep all diagnostic-only work after the category/level gate.  The
        # status objects may carry names and paths, so only enum cardinality
        # is inspected and no status identity is retained or exported.
        status_count = min(len(statuses), _LFTP_STATUS_TRACE_COUNT_LIMIT)
        active_states = (LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING)
        active_count = min(
            sum(1 for status in statuses if getattr(status, "state", None) in active_states),
            _LFTP_STATUS_TRACE_COUNT_LIMIT,
        )
        if source in {"cached_inflight", "inflight_empty"}:
            outcome = "inflight"
        elif source == "fresh_healthy":
            outcome = "fresh_healthy_empty" if status_count == 0 else "fresh_healthy"
        else:
            outcome = source
        if failure_reason is None:
            if outcome == "inflight":
                failure_reason = "inflight"
            elif outcome in {"cached_retry", "retry_empty"}:
                failure_reason = "retry_pending"
            elif not healthy:
                failure_reason = _lftp_status_poll_failure_reason(
                    backend, poll_error,
                )
        last_statuses = getattr(controller, "_Controller__last_lftp_statuses", None)
        cache_expires_at = getattr(controller, "_Controller__lftp_status_cache_expires_at", None)
        retry_active = getattr(controller, "_Controller__lftp_status_poll_retry_active", False)
        idle_authoritative = getattr(controller, "_Controller__lftp_idle_status_authoritative", False)
        if source == "cached_retry" and retry_active is True:
            # A cached row served while the failed-poll retry is active is
            # diagnostic evidence of an unhealthy poll. Keep this correction
            # scoped to the breadcrumb; transfer/completion logic continues to
            # use the original poll-health value below.
            healthy = False
        details = {
            "schema": _LFTP_STATUS_TRACE_SCHEMA,
            "phase": "status_inlet",
            "outcome": outcome,
            "parser_outcome": _lftp_status_parser_outcome(controller, source),
            "source": source,
            "fresh": bool(fresh),
            "healthy": bool(healthy),
            "status_count": status_count,
            "active_count": active_count,
            "cache_present": bool(last_statuses) or cache_expires_at is not None,
            "retry_active": retry_active is True,
            "idle_authoritative": idle_authoritative is True,
            "failure_reason": failure_reason,
        }
        safe_poll_correlation = _safe_lftp_status_poll_correlation(poll_correlation)
        if safe_poll_correlation is not None:
            details["poll_correlation"] = safe_poll_correlation
        if type(raw_status_count) is int and raw_status_count >= 0:
            details["raw_status_count"] = min(raw_status_count, _LFTP_STATUS_TRACE_COUNT_LIMIT)
            details["filtered_status_count"] = min(status_count, _LFTP_STATUS_TRACE_COUNT_LIMIT)
        if poll_due is not None:
            authority_context = {
                "poll_due": bool(poll_due),
                "status_future_state": "none",
                "queue_dispatch_pending_count": 0,
                "lftp_queue_operation_pending_count": 0,
                "lftp_queue_operation_done_count": 0,
            }
            authority_context_builder = getattr(
                controller, "_lftp_status_authority_context", None,
            )
            if callable(authority_context_builder):
                candidate_context = authority_context_builder(bool(poll_due))
                if isinstance(candidate_context, dict):
                    authority_context.update(candidate_context)
            details.update(authority_context)
        # Parser provenance is already retained on each status record. Read
        # only a bounded sample after the status breadcrumb gate; never include
        # names, paths, or raw counters in the diagnostic payload.
        record_samples: list[dict[str, object]] = []
        record_shape_counts = {"at": 0, "got": 0, "none": 0}
        record_presence_counts = {"bytes": 0, "percent": 0, "speed": 0, "eta": 0}
        for status in islice(statuses, 16):
            shape = getattr(status, "record_shape", "none")
            if shape not in record_shape_counts:
                shape = "none"
            record_shape_counts[shape] += 1
            presence = getattr(status, "record_field_presence", {})
            if not isinstance(presence, Mapping):
                presence = {}
            for field in record_presence_counts:
                if presence.get(field) is True:
                    record_presence_counts[field] += 1
            job_correlation = getattr(status, "job_correlation", None)
            if not isinstance(job_correlation, str) or not job_correlation.startswith("lftp-job:") or len(job_correlation) != len("lftp-job:") + 16:
                job_correlation = "unknown"
            record_samples.append({
                "record_shape": shape,
                "record_has_bytes": presence.get("bytes") is True,
                "record_has_percent": presence.get("percent") is True,
                "record_has_speed": presence.get("speed") is True,
                "record_has_eta": presence.get("eta") is True,
                "job_correlation": job_correlation,
            })
        details["record_shape_counts"] = record_shape_counts
        details["record_presence_counts"] = record_presence_counts
        details["record_samples"] = record_samples
        lifecycle_epoch = getattr(controller, "_Controller__progress_publication_epoch", None)
        if type(lifecycle_epoch) is int and lifecycle_epoch >= 0:
            details["lifecycle_epoch"] = lifecycle_epoch
        corr_id = "lftp:{}".format(opaque_trace_correlation(_LFTP_STATUS_TRACE_CORRELATION))
        recorder(
            stage=_LFTP_STATUS_TRACE_STAGE,
            message="lftp_status_poll",
            details=details,
            event_type="state_transition",
            category=trace_category,
            level=level,
            corr_id=corr_id,
            flow_id=safe_poll_correlation,
            trace_scope="flow",
        )
    except Exception:
        logger = getattr(controller, "logger", None)
        if logger is not None:
            try:
                logger.debug("Ignoring LFTP status breadcrumb failure", exc_info=True)
            except Exception:
                pass

def _record_lftp_status_membership_transition(
        controller: object, previous_statuses: Sequence[object], raw_statuses: Sequence[object],
        filtered_statuses: Sequence[object], *, previous_malformed_ids: set[str],
        current_malformed_ids: set[str], source: str, fresh: bool, healthy: bool,
        poll_correlation: Optional[str] = None,
) -> None:
    if getattr(getattr(controller, "_Controller__lftp", None), "backend_name", "lftp") == "rclone":
        return
    source = source if isinstance(source, str) and source in _COMPLETION_GATE_LFTP_SOURCES else "unknown"
    level = "warning" if not healthy or source in _LFTP_STATUS_TRACE_WARNING_OUTCOMES else "info"
    if not _controller_breadcrumb_effectively_enabled(
            controller, _LFTP_STATUS_MEMBERSHIP_TRACE_CATEGORY, level,
    ):
        return
    try:
        recorder = getattr(controller, "_Controller__record_breadcrumb", None)
        def view(statuses: Sequence[object], malformed_ids: set[str]) -> dict[object, list[object]]:
            rows: dict[object, list[object]] = {}
            for status in statuses:
                try:
                    file_id, candidate_job, state = (getattr(status, key, None) for key in ("file_id", "job_correlation", "state"))
                    valid_job = type(candidate_job) is str and candidate_job.startswith("lftp-job:") and len(candidate_job) == 25 and all(c in "0123456789abcdef" for c in candidate_job[9:])
                    state_name = "queued" if state is LftpJobStatus.State.QUEUED else "running" if state is LftpJobStatus.State.RUNNING else "invalid"
                    key = file_id if type(file_id) is str and file_id and valid_job and state_name != "invalid" else None
                except Exception:
                    candidate_job, valid_job, state_name, key = None, False, "invalid", None
                row = rows.setdefault(key, [0, False, set(), set(), key is None, key in malformed_ids])
                row[0] += 1
                row[1] |= key is not None and key not in malformed_ids and state_name == "running"
                cast(set[str], row[2]).add(state_name); cast(set[str], row[3]).add(candidate_job if valid_job else "unknown")
            return rows

        prior, raw, filtered = (view(statuses, malformed) for statuses, malformed in ((previous_statuses, previous_malformed_ids), (raw_statuses, current_malformed_ids), (filtered_statuses, current_malformed_ids)))
        tokens: list[str] = []
        def mask(classes: tuple[str, ...]) -> str:
            return "".join(code for code, name in (("d", "duplicate"), ("m", "malformed"), ("i", "invalid")) if name in classes) or ("a" if classes == ("absent",) else "v")
        for file_id in sorted(set(prior) | set(raw) | set(filtered), key=opaque_trace_correlation):
            before, current, post = prior.get(file_id), raw.get(file_id), filtered.get(file_id)
            bc = ("absent",) if before is None else tuple(name for name, present in (("duplicate", before[0] > 1), ("malformed", before[5]), ("invalid", before[4])) if present) or ("valid",)
            cc = ("absent",) if current is None else tuple(name for name, present in (("duplicate", current[0] > 1), ("malformed", current[5]), ("invalid", current[4])) if present) or ("valid",)
            bj, cj = sorted(cast(set[str], before[3])) if before else [], sorted(cast(set[str], current[3])) if current else []
            bs, cs = sorted(cast(set[str], before[2])) if before else [], sorted(cast(set[str], current[2])) if current else []
            ba, ca, rm, fm = bool(before and before[1]), bool(post and post[1]), current is not None, post is not None
            if (bool(before) != rm or ba != ca or bc != cc or bj != cj or bs != cs or bool(before and not before[5]) != fm):
                if before is None and current is not None: transition = "added"
                elif before is not None and current is None: transition = "removed"
                elif "invalid" in bc or "invalid" in cc: transition = "invalid"
                elif bj != cj: transition = "replaced"
                elif rm and not fm: transition = "malformed" if "malformed" in cc else "filtered"
                elif bs == ["queued"] and cs == ["running"]: transition = "queued_to_running"
                elif bs == ["running"] and cs == ["queued"]: transition = "running_to_queued"
                elif bc != cc: transition = next((x for x in ("duplicate", "malformed") if x in bc or x in cc), "classified")
                else: transition = "active_changed"
                target = "u" if file_id is None else opaque_trace_correlation(file_id)
                prefix = f"t={target}|r={int(rm)}|f={int(fm)}|p={int(ba)}|c={int(ca)}|b={mask(bc)}|n={mask(cc)}"
                tokens.append(f"{prefix}|j={(cj or bj or ['unknown'])[0]}|x={transition}")
                tokens.extend(f"{prefix}|j={job}|x=job_added" for job in (sorted(set(cj) - set(bj) - {"unknown"}) if file_id is not None and current and (before or current[0] > 1) else ()))
                tokens.extend(f"{prefix}|j={job}|x=job_removed" for job in (sorted(set(bj) - set(cj) - {"unknown"}) if file_id is not None and before and (current or before[0] > 1) else ()))
        tokens.sort()
        if tokens:
            safe_poll = _safe_lftp_status_poll_correlation(poll_correlation)
            chunk_count = (len(tokens) + 15) // 16
            for chunk_index in range(chunk_count):
                details: dict[str, object] = {"schema": "lftp_status_membership.v2", "phase": "status_membership", "chunk_index": chunk_index, "chunk_count": chunk_count, "transition_count": len(tokens), "transition_set_digest": opaque_trace_correlation("|".join(tokens)), "source": source, "fresh": bool(fresh), "healthy": bool(healthy), "idle_authoritative": bool(getattr(controller, "_Controller__lftp_idle_status_authoritative", False)), "raw_status_count": min(len(raw_statuses), _LFTP_STATUS_TRACE_COUNT_LIMIT), "raw_status_count_overflow": len(raw_statuses) > _LFTP_STATUS_TRACE_COUNT_LIMIT, "filtered_status_count": min(len(filtered_statuses), _LFTP_STATUS_TRACE_COUNT_LIMIT), "filtered_status_count_overflow": len(filtered_statuses) > _LFTP_STATUS_TRACE_COUNT_LIMIT, "poll_correlation": safe_poll, "transitions": tokens[chunk_index * 16:(chunk_index + 1) * 16]}
                # This aggregate transition view is not file-exact. Queue
                # identity is attached only by Controller's fresh healthy
                # reconciliation, where the pending dispatch and membership
                # row are joined directly.
                recorder(stage="lftp_status_membership", message="lftp_status_membership_transition", details=details, event_type="state_transition", category=_LFTP_STATUS_MEMBERSHIP_TRACE_CATEGORY, level=level, corr_id="lftp:" + opaque_trace_correlation(_LFTP_STATUS_TRACE_CORRELATION), flow_id=safe_poll, trace_scope="flow")
    except Exception:
        pass

def _status_input_provenance(controller: object) -> dict[str, object]:
    """Diagnostic cache identity; evaluation polls never acquire old credit."""
    try:
        origin = getattr(controller, "_Controller__status_diagnostic_cache", None)
        epoch = getattr(controller, "_Controller__progress_publication_epoch", None)
        cached = getattr(controller, "_Controller__last_lftp_statuses", None)
        if not isinstance(origin, dict) or origin.get("statuses") is not cached or origin.get("epoch") != epoch:
            controller._Controller__status_diagnostic_cache = None
            return {"input_correlation": None, "status_age_ms": None, "input_epoch": None}
        acquired = origin.get("accepted_monotonic_ns")
        return {"input_correlation": _safe_lftp_status_poll_correlation(origin.get("poll")),
                "status_age_ms": max(0, (time.monotonic_ns() - acquired) // 1_000_000) if type(acquired) is int else None,
                "input_epoch": epoch}
    except Exception:
        return {"input_correlation": None, "status_age_ms": None, "input_epoch": None}


def _record_root_progress_status(
        controller: object,
        statuses: Sequence[object],
        *,
        source: str,
        model_version: Optional[int],
        fresh: Optional[bool] = None, healthy: Optional[bool] = None,
        poll_correlation: Optional[str] = None,
) -> None:
    """Trace normalized scalar transfer progress after the complete policy gate."""
    context = getattr(controller, "_Controller__context", None)
    tracer = root_progress_tracer(getattr(context, "breadcrumb_trace", None))
    if tracer is None or not (tracer.enabled("debug") or tracer.enabled("info")):
        return
    # Status objects can carry names, paths, and raw transfer sizes.  Only
    # inspect the bounded active subset after the model.progress gate passes;
    # every exported field is an enum, digest, bucket, or scalar percentage.
    sampled_count = 0
    active_count = 0
    for status in islice(statuses, 128):
        sampled_count += 1
        active = details_state_is_active(status)
        if active:
            active_count += 1
        state = getattr(getattr(status, "state", None), "name", None)
        status_type = getattr(getattr(status, "type", None), "name", None)
        transfer = getattr(status, "total_transfer_state", None)
        try:
            tracer.record_numeric(opaque_trace_correlation(getattr(status, "file_id", None)), "status", {
                "status_bytes": getattr(transfer, "size_local", None),
                "status_total": getattr(transfer, "size_remote", None),
                "record_shape": getattr(status, "record_shape", None),
                "status_source": source, "status_fresh": fresh, "status_healthy": healthy,
                "poll_correlation": poll_correlation,
                "epoch": getattr(controller, "_Controller__progress_publication_epoch", None),
                "model_version": model_version,
                **_status_input_provenance(controller),
            })
        except Exception:
            pass
        percent = scalar_percent(getattr(transfer, "percent_local", None))
        details: dict[str, object] = {
            "status_source": source,
            "status_state": state.lower() if isinstance(state, str) else "unknown",
            "status_type": status_type.lower() if isinstance(status_type, str) else "unknown",
            "progress_percent": percent,
            "percent_bucket": percent_bucket(getattr(transfer, "percent_local", None)),
            "speed_bucket": speed_bucket(getattr(transfer, "speed", None)),
            "eta_bucket": eta_bucket(getattr(transfer, "eta", None)),
            "model_version": model_version,
            "scope_digest": opaque_trace_correlation(getattr(status, "path_pair_id", None)),
            "outcome": "active" if active else "queued",
            "reason": "normalized_status",
            "representation": "root_target",
        }
        tracer.record(getattr(status, "file_id", None), "status", details)

    # Keep the list/target shape available even when the per-target event is
    # deduplicated or later evicted.  This uses only the same bounded sample;
    # it never performs a second status traversal.
    total_count: Optional[int] = None
    try:
        candidate_count = len(statuses)  # type: ignore[arg-type]
        if type(candidate_count) is int and candidate_count >= 0:
            total_count = candidate_count
    except (TypeError, AttributeError):
        pass
    summary: dict[str, object] = {
        "representation": "status_list",
        "status_source": source,
        "status_count_bucket": count_bucket(total_count if total_count is not None else sampled_count),
        "active_count_bucket": count_bucket(active_count),
        "sampled_count_bucket": count_bucket(sampled_count),
        "sampled_truncated": total_count is not None and total_count > sampled_count,
        "model_version": model_version,
        "outcome": "observed",
        "reason": "bounded_status_list",
    }
    tracer.record_summary("status-list:{}".format(source), "status_list", summary)


def details_state_is_active(status: object) -> bool:
    state = getattr(status, "state", None)
    return state in (LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING)


_CHILD_FINALIZATION_TRACE_CATEGORY = "finalization.child"
_CHILD_FINALIZATION_TRACE_SCHEMA = "finalization_child.v1"
_CHILD_FINALIZATION_TRACE_COUNT_LIMIT = 4096
_CHILD_FINALIZATION_TRACE_MAX_EPOCH = 2_147_483_647
_CHILD_FINALIZATION_RESULT_NAMES = frozenset({
    "completed", "already_completed", "deferred", "failed",
    "no_move_applicable", "conflict", "exception", "unknown",
})
_CHILD_FINALIZATION_RESULT_REASONS = {
    "completed": "move_completed",
    "already_completed": "destination_already_present",
    "deferred": "move_deferred",
    "failed": "move_failed",
    "no_move_applicable": "no_move_applicable",
    "conflict": "destination_conflict",
    "exception": "dispatch_exception",
    "unknown": "unexpected_result",
}
_CHILD_FINALIZATION_AUTHORITY_REASONS = {
    (True, True): "reconciled_both_sides",
    (False, True): "local_unreconciled",
    (True, False): "remote_unreconciled",
    (False, False): "local_and_remote_unreconciled",
}


def _bounded_child_finalization_count(value: object) -> int:
    if type(value) is not int:
        return 0
    return max(0, min(value, _CHILD_FINALIZATION_TRACE_COUNT_LIMIT))


def _bounded_child_finalization_epoch(value: object) -> Optional[int]:
    """Return only a finite non-negative scan/reconciliation epoch."""
    if type(value) is not int or value < 0:
        return None
    return min(value, _CHILD_FINALIZATION_TRACE_MAX_EPOCH)


def _child_finalization_trace_result(result: object) -> str:
    result_name = getattr(result, "name", None)
    if isinstance(result_name, str):
        result_name = result_name.lower()
        if result_name in _CHILD_FINALIZATION_RESULT_NAMES:
            return result_name
    return "unknown"


def _child_finalization_trace_identity(
        root_name: str, relative_path: str, path_pair_id: Optional[str],
) -> Optional[str]:
    try:
        return opaque_trace_correlation(
            ModelFile.build_file_id(root_name + "/" + relative_path, path_pair_id),
        )
    except Exception:
        return None


def _child_finalization_monotonic_ns() -> Optional[int]:
    """Read a source clock for child-finalization diagnostics, fail-isolated."""
    try:
        value = time.monotonic_ns()
        return value if type(value) is int and value >= 0 else None
    except Exception:
        return None


def _child_finalization_trace_flow_id(child_identity: Optional[str]) -> Optional[str]:
    """Return the exact opaque flow value used by child-finalization events."""
    return None if child_identity is None else "child:{}".format(child_identity)


def _record_child_finalization_breadcrumb(
        controller: object,
        message: str,
        details_factory: Callable[[], dict[str, object]],
        *,
        level: str,
        child_identity: Optional[str] = None,
        trace_scope: str = "flow",
) -> None:
    """Record bounded child-finalization evidence without affecting dispatch."""
    if not _controller_breadcrumb_effectively_enabled(
            controller, _CHILD_FINALIZATION_TRACE_CATEGORY, level,
    ):
        return
    recorder = getattr(controller, "_Controller__record_breadcrumb", None)
    if not callable(recorder):
        return
    try:
        # The gate deliberately precedes payload construction and correlation
        # so disabled child tracing does not do diagnostic-only work.
        details = details_factory()
        corr_id = "child:aggregate" if child_identity is None else "child:{}".format(child_identity)
        recorder(
            stage="finalization_child",
            message=message,
            details=details,
            event_type="state_transition",
            category=_CHILD_FINALIZATION_TRACE_CATEGORY,
            level=level,
            corr_id=corr_id,
            flow_id=corr_id if child_identity is not None else None,
            trace_scope=trace_scope,
        )
    except Exception:
        logger = getattr(controller, "logger", None)
        if logger is not None:
            try:
                logger.debug("Ignoring child finalization breadcrumb failure", exc_info=True)
            except Exception:
                pass

_MODEL_REBUILD_REASON_COUNTERS = {
    MODEL_REBUILD_REASON_TERMINALIZABLE_COLLISION: "model_rebuild_terminalizable_collision",
    MODEL_REBUILD_REASON_MOVE_RETRY_DUE: "model_rebuild_move_retry_due",
    MODEL_REBUILD_REASON_COLLISION_RETRY: "model_rebuild_collision_retry",
    MODEL_REBUILD_REASON_DEFERRED_MOVE_PENDING: "model_rebuild_deferred_move_pending",
}


class _MoveRetryRebuildGate:
    """Edge-trigger rebuild requests for durable, due move-failure markers."""

    def __init__(self) -> None:
        self.__disarmed: set[str] = set()
        self.__marker_tokens: dict[str, tuple[int, Optional[datetime]]] = {}
        self.__deferred_recovery_disarmed: set[str] = set()
        self.__deferred_recovery_tokens: dict[str, tuple[int, Optional[datetime]]] = {}

    def reset(self, file_id: str) -> None:
        """Forget all lifecycle state when a persisted marker is cleared."""
        if not isinstance(file_id, str):
            return
        self.__disarmed.discard(file_id)
        self.__marker_tokens.pop(file_id, None)
        self.__deferred_recovery_disarmed.discard(file_id)
        self.__deferred_recovery_tokens.pop(file_id, None)

    def record_attempt(self, file_id: str, consume_budget: bool) -> None:
        """Keep a deferred unchanged marker disarmed until its token changes."""
        if not consume_budget and isinstance(file_id, str):
            self.__disarmed.add(file_id)

    def due_ids(
        self,
        failure_counts: dict[str, int],
        retry_due: dict[str, datetime],
        max_failures: int,
        now: datetime,
    ) -> list[str]:
        self.__disarmed.intersection_update(failure_counts)
        self.__marker_tokens = {
            file_id: token for file_id, token in self.__marker_tokens.items()
            if file_id in failure_counts
        }
        due: list[str] = []
        for file_id, count in failure_counts.items():
            if type(file_id) is not str or type(count) is not int or not 0 < count < max_failures:
                self.__disarmed.discard(file_id)
                self.__marker_tokens.pop(file_id, None)
                continue
            due_at = retry_due.get(file_id)
            token_due = due_at if isinstance(due_at, datetime) else None
            token = (count, token_due)
            if self.__marker_tokens.get(file_id) != token:
                self.__disarmed.discard(file_id)
            self.__marker_tokens[file_id] = token
            if isinstance(due_at, datetime) and due_at > now:
                # A failed attempt re-arms this identity for its next due edge.
                self.__disarmed.discard(file_id)
                continue
            if file_id not in self.__disarmed:
                due.append(file_id)
                self.__disarmed.add(file_id)
        return due

    def deferred_recovery_ids(
        self,
        failure_counts: dict[str, int],
        retry_due: dict[str, datetime],
        deferred_file_ids: set[str],
        pending_file_ids: set[str],
        max_failures: int,
        now: datetime,
    ) -> list[str]:
        """Edge-trigger recovery rebuilds for unchanged deferred markers."""
        eligible_ids = deferred_file_ids.intersection(pending_file_ids)
        self.__deferred_recovery_disarmed.intersection_update(eligible_ids)
        self.__deferred_recovery_tokens = {
            file_id: token for file_id, token in self.__deferred_recovery_tokens.items()
            if file_id in eligible_ids
        }
        recovery_ids: list[str] = []
        for file_id in eligible_ids:
            count = failure_counts.get(file_id, 0)
            if type(file_id) is not str or type(count) is not int or not 0 <= count < max_failures:
                self.__deferred_recovery_disarmed.discard(file_id)
                self.__deferred_recovery_tokens.pop(file_id, None)
                continue
            due_at = retry_due.get(file_id)
            token_due = due_at if isinstance(due_at, datetime) else None
            token = (count, token_due)
            if self.__deferred_recovery_tokens.get(file_id) != token:
                self.__deferred_recovery_disarmed.discard(file_id)
            self.__deferred_recovery_tokens[file_id] = token
            if isinstance(due_at, datetime) and due_at > now:
                self.__deferred_recovery_disarmed.discard(file_id)
                continue
            if file_id not in self.__deferred_recovery_disarmed:
                recovery_ids.append(file_id)
                self.__deferred_recovery_disarmed.add(file_id)
        return recovery_ids


class _CandidateLifecycleFallback:
    """Make staged pair authority durable if its shared lifecycle raises."""

    def __init__(
            self, model_builder: ModelBuilder, pair_build: object, committer: object,
            attribution: Optional[Callable[[], None]] = None,
    ):
        self._model_builder = model_builder
        self._pair_build = pair_build
        self._committer = committer
        self._attribution = attribution

    def __enter__(self) -> "_CandidateLifecycleFallback":
        return self

    def __exit__(self, exc_type: object, exc_value: object, traceback: object) -> bool:
        if exc_type is None or self._pair_build is None:
            return False
        try:
            if callable(self._attribution):
                try:
                    self._attribution()
                except Exception:
                    pass
            if callable(self._committer):
                self._committer(self._pair_build)
            else:
                self._model_builder.request_rebuild()
        except Exception:
            # Preserve the original lifecycle exception and its traceback.
            pass
        return False


def _request_model_rebuild(model_builder: ModelBuilder, diagnostics: object, reason: str) -> None:
    """Invalidate the builder and increment one fixed, bounded reason counter."""
    model_builder.request_rebuild()
    counter = _MODEL_REBUILD_REASON_COUNTERS.get(reason)
    if counter is None:
        return
    try:
        diagnostics.increment(counter)
    except Exception:
        pass


def _filter_actionable_move_retry_ids(
        model_builder: ModelBuilder,
        due_retry_ids: Sequence[str],
) -> tuple[list[str], set[str]]:
    """Keep due markers whose current builder sources prove retry work.

    Durable move-failure markers can outlive the model root that created them.
    A marker is actionable only when the current canonical root is either fully
    covered by the effective local source or still has an unresolved staging
    collision.  Source lookups intentionally happen before invalidating the
    global model cache so stale/non-root markers remain no-ops.
    """
    actionable_ids: list[str] = []
    collision_ids: set[str] = set()
    for file_id in due_retry_ids:
        if model_builder.has_unresolved_staging_collision(file_id):
            actionable_ids.append(file_id)
            collision_ids.add(file_id)
        elif model_builder.has_complete_local_coverage(file_id):
            actionable_ids.append(file_id)
    return actionable_ids, collision_ids


class _ModelUpdateStageTimer:
    """Switch between fixed, bounded model-update diagnostic stages."""

    def __init__(self, diagnostics: object | None) -> None:
        self.__diagnostics = diagnostics
        self.__metric: Optional[str] = None
        self.__started_at: object = None

    def switch(self, metric: str) -> None:
        self.finish()
        self.__metric = metric
        diagnostics = self.__diagnostics
        if diagnostics is None:
            return
        try:
            self.__started_at = diagnostics.begin_duration(metric)
        except Exception:
            self.__started_at = None

    def finish(self) -> None:
        diagnostics = self.__diagnostics
        metric = self.__metric
        started_at = self.__started_at
        self.__metric = None
        self.__started_at = None
        if diagnostics is None or metric is None or started_at is None:
            return
        try:
            diagnostics.finish_duration(metric, started_at)
        except Exception:
            pass


_MODEL_FINALIZATION_TRACE_CATEGORY = "model.finalization"
_MODEL_FINALIZATION_TRACE_STAGE = "model_finalization"
_MODEL_FINALIZATION_TRACE_SCHEMA = "model_finalization.v2"
_MODEL_FINALIZATION_TRACE_STAGES = frozenset({
    "update_lock_wait", "update_lock_hold", "update_lock_release",
    "model_lock_wait", "model_lock_hold", "model_lock_release",
    "model_build", "candidate_composition", "diff_construction",
    "diff_application", "completion_gate", "marker_reconciliation",
    "pair_adoption", "full_adoption", "final_publication",
    "summary_publication",
})
_MODEL_FINALIZATION_TRACE_MAX_DURATION_MS = 86_400_000


def _bounded_model_finalization_duration_ms(value: object) -> int:
    """Return a finite duration for the fixed breadcrumb schema."""
    if type(value) is not int:
        return 0
    return max(0, min(value, _MODEL_FINALIZATION_TRACE_MAX_DURATION_MS))


class _ModelFinalizationBreadcrumbSpan:
    """Record a bounded entry/terminal pair for one model stage.

    Entries normally precede their operation. Lock-sensitive stages instead
    retain fixed entry and terminal records until the raw lock is released;
    the wait entry remains eager to identify a blocked acquire. CPU time uses
    ``thread_time_ns`` when available. Breadcrumb failures do not affect the
    wrapped operation.
    """

    def __init__(
        self, controller: object, stage: str,
            correlation: Optional[str] = None,
            *, defer_recording: bool = False, eager_entry: bool = False,
    ) -> None:
        self.__controller = controller
        self.__stage = stage if (
            isinstance(stage, str) and stage in _MODEL_FINALIZATION_TRACE_STAGES
        ) else "unknown"
        self.__correlation = _safe_lftp_status_poll_correlation(correlation)
        self.__effective_correlation: Optional[str] = None
        self.__enabled = False
        self.__started_wall_ns: Optional[int] = None
        self.__started_cpu_ns: Optional[int] = None
        self.__cpu_clock: Optional[Callable[[], int]] = None
        self.__cpu_clock_name = "unavailable"
        self.__boundary_ns: Optional[int] = None
        self.__prepared = False
        self.__defer_recording = defer_recording is True
        self.__eager_entry = eager_entry is True
        self.__pending_entry: Optional[tuple[object, ...]] = None
        self.__pending_terminal: Optional[tuple[object, ...]] = None

    def prepare(self) -> None:
        """Resolve the gate and correlation before entering a sensitive lock."""
        if self.__prepared:
            return
        self.__prepared = True
        controller = self.__controller
        try:
            self.__enabled = _controller_breadcrumb_effectively_enabled(
                controller, _MODEL_FINALIZATION_TRACE_CATEGORY, "info",
            )
        except BaseException:
            self.__enabled = False
        if self.__enabled:
            self.__effective_correlation = self.__resolve_correlation()

    def __enter__(
            self, *, boundary_ns: Optional[int] = None,
            boundary_cpu_ns: Optional[int] = None,
    ) -> "_ModelFinalizationBreadcrumbSpan":
        self.prepare()
        if not self.__enabled:
            return self
        try:
            self.__started_wall_ns = (
                boundary_ns if type(boundary_ns) is int else time.monotonic_ns()
            )
            self.__boundary_ns = self.__started_wall_ns
        except BaseException:
            self.__enabled = False
            return self
        try:
            cpu_clock = getattr(time, "thread_time_ns", None)
            if callable(cpu_clock):
                started_cpu_ns = (
                    boundary_cpu_ns if type(boundary_cpu_ns) is int else cpu_clock()
                )
                if type(started_cpu_ns) is int:
                    self.__cpu_clock = cpu_clock
                    self.__started_cpu_ns = started_cpu_ns
                    self.__cpu_clock_name = "thread_time_ns"
        except BaseException:
            self.__cpu_clock = None
            self.__started_cpu_ns = None
        self.__record(
            "entry", "started", 0,
            0 if self.__cpu_clock is not None else None,
            lock_wait_ms=None, lock_hold_ms=None,
        )
        return self

    def __exit__(
            self, exc_type: object, exc_value: object, traceback: object,
            *, boundary_ns: Optional[int] = None,
            boundary_cpu_ns: Optional[int] = None,
    ) -> bool:
        if not self.__enabled:
            return False
        if type(boundary_ns) is not int:
            try:
                boundary_ns = time.monotonic_ns()
            except BaseException:
                boundary_ns = None
        if boundary_cpu_ns is None and self.__cpu_clock is not None:
            try:
                boundary_cpu_ns = self.__cpu_clock()
            except BaseException:
                boundary_cpu_ns = None
        wall_ms, thread_cpu_ms = self.__elapsed_ms(boundary_ns, boundary_cpu_ns)
        failed = exc_type is not None
        lock_wait_ms = wall_ms if self.__stage.endswith("_lock_wait") else None
        lock_hold_ms = wall_ms if self.__stage.endswith("_lock_hold") else None
        self.__record(
            "error" if failed else "complete",
            "failed" if failed else "completed",
            wall_ms,
            thread_cpu_ms,
            lock_wait_ms=lock_wait_ms,
            lock_hold_ms=lock_hold_ms,
            boundary_ns=boundary_ns,
        )
        return False

    def __elapsed_ms(
            self, boundary_ns: Optional[int] = None,
            boundary_cpu_ns: Optional[int] = None,
    ) -> tuple[int, Optional[int]]:
        try:
            started_wall_ns = self.__started_wall_ns
            if type(started_wall_ns) is not int:
                return 0, None
            ended_wall_ns = boundary_ns if type(boundary_ns) is int else time.monotonic_ns()
            wall_ns = ended_wall_ns - started_wall_ns
        except BaseException:
            return 0, None
        thread_cpu_ms: Optional[int] = None
        cpu_clock = self.__cpu_clock
        started_cpu_ns = self.__started_cpu_ns
        if cpu_clock is not None and type(started_cpu_ns) is int:
            try:
                ended_cpu_ns = boundary_cpu_ns if type(boundary_cpu_ns) is int else cpu_clock()
                cpu_ns = ended_cpu_ns - started_cpu_ns
                thread_cpu_ms = _bounded_model_finalization_duration_ms(
                    max(0, cpu_ns // 1_000_000),
                )
            except BaseException:
                self.__cpu_clock = None
                self.__cpu_clock_name = "unavailable"
        return (
            _bounded_model_finalization_duration_ms(max(0, wall_ns // 1_000_000)),
            thread_cpu_ms,
        )

    def __record(
            self, phase: str, outcome: str, wall_ms: int, thread_cpu_ms: Optional[int],
            *, lock_wait_ms: Optional[int], lock_hold_ms: Optional[int],
            boundary_ns: Optional[int] = None,
    ) -> None:
        if self.__defer_recording and not (self.__eager_entry and phase == "entry"):
            event = (
                phase, outcome, wall_ms, thread_cpu_ms, lock_wait_ms, lock_hold_ms,
                boundary_ns if type(boundary_ns) is int else self.__boundary_ns,
            )
            if phase == "entry":
                self.__pending_entry = event
            else:
                self.__pending_terminal = event
            return
        self.__emit(phase, outcome, wall_ms, thread_cpu_ms, lock_wait_ms, lock_hold_ms,
                    boundary_ns if type(boundary_ns) is int else self.__boundary_ns)

    def flush(self) -> None:
        """Emit this span's bounded captured events after the raw lock releases."""
        pending_entry = self.__pending_entry
        self.__pending_entry = None
        if pending_entry is not None:
            self.__emit(*pending_entry)
        pending_terminal = self.__pending_terminal
        self.__pending_terminal = None
        if pending_terminal is not None:
            self.__emit(*pending_terminal)

    def set_correlation_snapshot(self, value: object) -> None:
        """Sanitize a raw boundary snapshot after leaving the sensitive lock."""
        self.__effective_correlation = _safe_lftp_status_poll_correlation(value)

    def __emit(
            self, phase: str, outcome: str, wall_ms: int, thread_cpu_ms: Optional[int],
            lock_wait_ms: Optional[int], lock_hold_ms: Optional[int],
            boundary_ns: Optional[int],
    ) -> None:
        controller = self.__controller
        try:
            recorder = getattr(controller, "_Controller__record_breadcrumb", None)
        except BaseException:
            return
        if not callable(recorder):
            return
        correlation = self.__effective_correlation
        if correlation is None:
            # Directly invoking __record is not part of the public seam, but
            # retain the fixed fallback if a future caller bypasses __enter__.
            correlation = self.__correlation
        if correlation is None:
            correlation = "model-update:aggregate"
        details = {
            "schema": _MODEL_FINALIZATION_TRACE_SCHEMA,
            "phase": phase,
            "stage": self.__stage,
            "outcome": outcome,
            "wall_ms": wall_ms,
            "thread_cpu_ms": thread_cpu_ms,
            "cpu_clock": self.__cpu_clock_name,
            "lock_wait_ms": lock_wait_ms,
            "lock_hold_ms": lock_hold_ms,
            "boundary_monotonic_ns": boundary_ns,
        }
        try:
            recorder(
                stage=_MODEL_FINALIZATION_TRACE_STAGE,
                message="model_finalization_{}".format(phase),
                details=details,
                event_type="failure" if phase == "error" else "state_transition",
                category=_MODEL_FINALIZATION_TRACE_CATEGORY,
                level="info",
                corr_id=correlation,
                flow_id=correlation,
                trace_scope="aggregate",
            )
        except BaseException:
            try:
                logger = getattr(controller, "logger", None)
            except BaseException:
                logger = None
            if logger is not None:
                try:
                    logger.debug("Ignoring model finalization breadcrumb failure", exc_info=True)
                except BaseException:
                    pass

    def __resolve_correlation(self) -> str:
        if self.__correlation is not None:
            return self.__correlation
        try:
            correlation = _safe_lftp_status_poll_correlation(
                getattr(self.__controller, "_Controller__lftp_status_poll_correlation", None),
            )
        except BaseException:
            correlation = None
        return correlation if correlation is not None else "model-update:aggregate"


class _ModelUpdateDurationSpan:
    """Best-effort fixed-name span for nested finalization attribution."""

    def __init__(self, diagnostics: object | None, metric: str) -> None:
        self.__diagnostics = diagnostics
        self.__metric = metric
        self.__started_at: object = None

    def __enter__(self) -> "_ModelUpdateDurationSpan":
        diagnostics = self.__diagnostics
        if diagnostics is None:
            return self
        try:
            self.__started_at = diagnostics.begin_duration(self.__metric)
        except Exception:
            self.__started_at = None
        return self

    def __exit__(self, exc_type: object, exc_value: object, traceback: object) -> bool:
        diagnostics = self.__diagnostics
        started_at = self.__started_at
        self.__started_at = None
        if diagnostics is not None and started_at is not None:
            try:
                diagnostics.finish_duration(self.__metric, started_at)
            except Exception:
                pass
        return False


class _ModelUpdateTimedModelLock:
    """Preserve an existing lock context while timing wait and hold."""

    def __init__(
            self, model_lock: object, diagnostics: object | None,
            controller: object | None = None, correlation: Optional[str] = None,
    ) -> None:
        self.__model_lock = model_lock
        self.__diagnostics = diagnostics
        self.__controller = controller
        self.__correlation = correlation
        self.__wait_breadcrumb = _ModelFinalizationBreadcrumbSpan(
            controller, "model_lock_wait", correlation,
            defer_recording=True, eager_entry=True,
        ) if controller is not None else None
        self.__hold_breadcrumb = _ModelFinalizationBreadcrumbSpan(
            controller, "model_lock_hold", correlation, defer_recording=True,
        ) if controller is not None else None
        self.__release_breadcrumb = _ModelFinalizationBreadcrumbSpan(
            controller, "model_lock_release", correlation, defer_recording=True,
        ) if controller is not None else None
        self.__wait_span = _ModelUpdateDurationSpan(
            diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_MODEL_LOCK_WAIT,
        )
        self.__hold_span = _ModelUpdateDurationSpan(
            diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_MODEL_LOCK_HOLD,
        )
        self.__owns_lock = False
        self.__deferred_breadcrumbs: list[_ModelFinalizationBreadcrumbSpan] = []

    def __enter__(self) -> object:
        for span in (
                self.__wait_breadcrumb, self.__hold_breadcrumb,
                self.__release_breadcrumb):
            if span is not None:
                span.prepare()
        if self.__wait_breadcrumb is not None:
            self.__wait_breadcrumb.__enter__()
        self.__wait_span.__enter__()
        try:
            entered = self.__model_lock.__enter__()
            self.__owns_lock = True
        except BaseException as exc:
            self.__wait_span.__exit__(type(exc), exc, exc.__traceback__)
            if self.__wait_breadcrumb is not None:
                self.__wait_breadcrumb.__exit__(type(exc), exc, exc.__traceback__)
                self.__wait_breadcrumb.flush()
            raise
        try:
            self.__wait_span.__exit__(None, None, None)
            if self.__wait_breadcrumb is not None:
                self.__wait_breadcrumb.__exit__(None, None, None)
                self.__deferred_breadcrumbs.append(self.__wait_breadcrumb)
                self.__wait_breadcrumb = None
            self.__hold_span.__enter__()
            if self.__hold_breadcrumb is not None:
                self.__hold_breadcrumb.__enter__()
        except BaseException as exc:
            # The original raw ``with model_lock`` releases a lock it has
            # entered even when setup immediately after entry fails.  Keep
            # that guarantee for diagnostic control-flow failures too.
            self.__model_lock.__exit__(type(exc), exc, exc.__traceback__)
            if self.__hold_breadcrumb is not None:
                self.__hold_breadcrumb.__exit__(type(exc), exc, exc.__traceback__)
            if self.__wait_breadcrumb is not None:
                self.__wait_breadcrumb.flush()
            if self.__hold_breadcrumb is not None:
                self.__hold_breadcrumb.flush()
            raise
        return entered

    def __new_hold_breadcrumb(self) -> Optional[_ModelFinalizationBreadcrumbSpan]:
        if self.__controller is None:
            return None
        span = _ModelFinalizationBreadcrumbSpan(
            self.__controller, "model_lock_hold", self.__correlation,
            defer_recording=True,
        )
        span.prepare()
        return span

    def run_unlocked(self, operation: Callable[[], object]) -> object:
        """Run only private work outside the model lock, then reacquire it.

        The outer context remains responsible for the final release.  Hold and
        wait measurements are segmented so the yielded interval is never
        attributed to model-lock occupancy.
        """
        if not self.__owns_lock:
            raise RuntimeError("model lock is not currently owned")

        hold_breadcrumb = self.__hold_breadcrumb
        try:
            self.__hold_span.__exit__(None, None, None)
        except BaseException:
            pass
        if hold_breadcrumb is not None:
            try:
                hold_breadcrumb.__exit__(None, None, None)
            except BaseException:
                pass
            self.__deferred_breadcrumbs.append(hold_breadcrumb)
            self.__hold_breadcrumb = None
        try:
            self.__model_lock.__exit__(None, None, None)
            self.__owns_lock = False
        except BaseException:
            raise

        operation_error: Optional[BaseException] = None
        result: object = None
        try:
            result = operation()
        except BaseException as error:
            operation_error = error

        wait_started_ns: Optional[int] = None
        wait_started_cpu_ns: Optional[int] = None
        try:
            wait_started_ns = time.monotonic_ns()
            cpu_clock = getattr(time, "thread_time_ns", None)
            wait_started_cpu_ns = cpu_clock() if callable(cpu_clock) else None
        except BaseException:
            pass
        try:
            self.__model_lock.__enter__()
            self.__owns_lock = True
        except BaseException:
            raise

        # Restore raw lock ownership before diagnostic callbacks or caller
        # cleanup can run, even when the private copy raised.
        wait_ended_ns: Optional[int] = None
        wait_ended_cpu_ns: Optional[int] = None
        try:
            wait_ended_ns = time.monotonic_ns()
            cpu_clock = getattr(time, "thread_time_ns", None)
            wait_ended_cpu_ns = cpu_clock() if callable(cpu_clock) else None
        except BaseException:
            pass
        if self.__controller is not None:
            try:
                wait_breadcrumb = _ModelFinalizationBreadcrumbSpan(
                    self.__controller, "model_lock_wait", self.__correlation,
                    defer_recording=True,
                )
                wait_breadcrumb.prepare()
                wait_breadcrumb.__enter__(
                    boundary_ns=wait_started_ns, boundary_cpu_ns=wait_started_cpu_ns,
                )
                wait_breadcrumb.__exit__(
                    None, None, None,
                    boundary_ns=wait_ended_ns, boundary_cpu_ns=wait_ended_cpu_ns,
                )
                self.__deferred_breadcrumbs.append(wait_breadcrumb)
            except BaseException:
                pass
        try:
            self.__hold_span.__enter__()
        except BaseException:
            pass
        try:
            self.__hold_breadcrumb = self.__new_hold_breadcrumb()
            if self.__hold_breadcrumb is not None:
                self.__hold_breadcrumb.__enter__()
        except BaseException:
            self.__hold_breadcrumb = None

        if operation_error is not None:
            raise operation_error
        return result

    def __exit__(self, exc_type: object, exc_value: object, traceback: object) -> bool:
        # Capture boundaries while the original lock remains held, then emit
        # only after its normal release so a blocked recorder cannot extend
        # the critical section.
        diagnostic_error: Optional[BaseException] = None
        try:
            self.__hold_span.__exit__(exc_type, exc_value, traceback)
            if self.__hold_breadcrumb is not None:
                self.__hold_breadcrumb.__exit__(exc_type, exc_value, traceback)
        except BaseException as error:
            diagnostic_error = error
        finally:
            release_breadcrumb_started = False
            if self.__release_breadcrumb is not None:
                try:
                    self.__release_breadcrumb.__enter__()
                    release_breadcrumb_started = True
                except BaseException:
                    # Breadcrumb setup must never block the raw lock release.
                    pass
            try:
                suppressed = bool(self.__model_lock.__exit__(exc_type, exc_value, traceback)) \
                    if self.__owns_lock else False
                self.__owns_lock = False
            except BaseException as error:
                if release_breadcrumb_started:
                    try:
                        self.__release_breadcrumb.__exit__(type(error), error, error.__traceback__)
                    except BaseException:
                        pass
                raise
            else:
                if release_breadcrumb_started:
                    try:
                        self.__release_breadcrumb.__exit__(None, None, None)
                    except BaseException:
                        pass
        for span in self.__deferred_breadcrumbs:
            try:
                span.flush()
            except BaseException:
                pass
        for span in (self.__hold_breadcrumb, self.__release_breadcrumb):
            if span is not None:
                try:
                    span.flush()
                except BaseException:
                    pass
        if diagnostic_error is not None:
            raise diagnostic_error
        return suppressed


def _move_publication_binding(controller: object, file: ModelFile) -> tuple[object, ...]:
    epochs = getattr(controller, "_Controller__transfer_lifecycle_epochs", {})
    pairs = getattr(controller, "_Controller__path_pairs_by_id", {})
    paths = getattr(controller, "_Controller__path_pair_staging_paths", {})
    pair_id = file.path_pair_id
    pair = pairs.get(pair_id) if pair_id is not None and isinstance(pairs, dict) else None
    return (
        epochs.get(file.file_id, 0) if isinstance(epochs, dict) else None,
        getattr(controller, "_Controller__path_pair_refresh_generation", None),
        getattr(pair, "local_path", None) if pair_id is not None else
            getattr(controller, "_Controller__legacy_local_path", None),
        paths.get(pair_id) if pair_id is not None and isinstance(paths, dict) else
            getattr(controller, "_Controller__staging_path", None),
    )


def _copy_publication_source(file: object) -> tuple[object, ...]:
    return getattr(file, "remote_size", None), getattr(file, "remote_modified_timestamp", None)


class _AutomaticMoveBoundary:
    """Yield only private copy work, then gate the existing publisher."""

    def __init__(
            self, updater: "ModelUpdater", controller: object,
            timed_model_lock: _ModelUpdateTimedModelLock, file: ModelFile,
            poll_correlation: Optional[str], *, require_pending_regular: bool = False,
            native_only: bool = False,
    ) -> None:
        self.__updater = updater
        self.__controller = controller
        self.__timed_model_lock = timed_model_lock
        self.__file = file
        self.__poll_correlation = poll_correlation
        self.__requires_pending_regular = require_pending_regular
        self.native_only = native_only
        self.__own_fence: Optional[tuple[object, str, int, int]] = None
        self.__final_publication: Optional[tuple] = None
        self.__pending_regular = _pending_regular_proof_current(controller, file.file_id)
        pair_id = file.path_pair_id
        self.__publication_binding = _move_publication_binding(controller, file)
        provider = getattr(controller, "_automatic_move_copy", None)
        copy_preparation = provider(pair_id) if callable(provider) and pair_id is not None and not native_only else None
        self.__private_copy = copy_preparation if isinstance(copy_preparation, PrivateMoveCopy) else None
        self.__copy_publication_source = _copy_publication_source(file) if self.__private_copy is not None else None
        self.__prepared_source_current: Optional[Callable[[], bool]] = None
        self.__snapshot = self.__capture_authority()

    @staticmethod
    def __file_snapshot(file: object) -> tuple[object, ...]:
        state = getattr(file, "state", None)
        state_name = getattr(state, "name", None)
        return (
            getattr(file, "file_id", None),
            getattr(file, "name", None),
            getattr(file, "full_path", None),
            getattr(file, "path_pair_id", None),
            state_name,
            getattr(file, "local_size", None),
            getattr(file, "remote_size", None),
            getattr(file, "modified", None),
        )

    def __capture_authority(self, refresh_locked: bool = False) -> tuple[object, ...]:
        controller = self.__controller
        file_id = self.__file.file_id
        path_pair_id = self.__file.path_pair_id
        refresh_lock = getattr(controller, "_Controller__path_pair_refresh_lock", None)
        if refresh_lock is not None and refresh_locked:
            refresh = (
                getattr(controller, "_Controller__path_pair_refresh_requested", None),
                getattr(controller, "_Controller__path_pair_refresh_generation", None),
            )
        elif refresh_lock is not None:
            with refresh_lock:
                refresh = (
                    getattr(controller, "_Controller__path_pair_refresh_requested", None),
                    getattr(controller, "_Controller__path_pair_refresh_generation", None),
                )
        else:
            refresh = (None, None)

        pairs = getattr(controller, "_Controller__path_pairs_by_id", {})
        pair = pairs.get(path_pair_id) if path_pair_id is not None and isinstance(pairs, dict) else None
        staging_paths = getattr(controller, "_Controller__path_pair_staging_paths", {})
        selected_staging = staging_paths.get(path_pair_id) \
            if path_pair_id is not None and isinstance(staging_paths, dict) else None
        active_paths = (
            path_pair_id,
            getattr(pair, "local_path", None) if pair is not None else
            getattr(controller, "_Controller__legacy_local_path", None),
            getattr(pair, "remote_path", None) if pair is not None else
            getattr(controller, "_Controller__legacy_remote_path", None),
            selected_staging if path_pair_id is not None else
            getattr(controller, "_Controller__staging_path", None),
            pair is not None if path_pair_id is not None else True,
        )

        scanner_authority = []
        scan_tokens = getattr(controller, "_Controller__scan_authority_tokens", {})
        for side in ("active", "local", "remote"):
            process = getattr(controller, "_Controller__{}_scan_process".format(side), None)
            # A scanner worker's generation advances when scan work starts,
            # before its result is adopted as authority by this updater.  It
            # is not a committed lifecycle fence; retain the stable process
            # session and selected-pair result tokens below.
            scanner_authority.append((
                side,
                getattr(process, "session_token", None),
            ))
            if side in ("local", "remote"):
                tokens = scan_tokens.get(side, {}) if isinstance(scan_tokens, dict) else {}
                scanner_authority.append((side, tokens.get(path_pair_id) if isinstance(tokens, dict) else None))

        publications = getattr(controller, "_Controller__pending_completion_publications", {})
        publication = publications.get(file_id) if isinstance(publications, dict) else None
        pending_job_identity = getattr(publication, "job_identity", None)
        independent = _pending_regular_proof_current(controller, file_id, self.__own_fence)
        if independent is not None:
            pending_job_identity = (pending_job_identity,
                getattr(controller, "_Controller__pending_regular_retirements", {}).get(file_id), id(independent),
                independent.get("source_identity"), independent.get("scan_session"), independent.get("scan_generation"))
        model = getattr(controller, "_Controller__model", None)
        published_reader = getattr(model, "published_file_with_job_identity", None)
        published_snapshot: tuple[object, ...] = (False, None, None)
        if callable(published_reader):
            try:
                published = published_reader(file_id)
                if isinstance(published, tuple) and len(published) == 2:
                    published_file, published_identity = published
                    valid_file = published_file is None or isinstance(published_file, ModelFile)
                    valid_identity = published_identity is None or (
                        isinstance(published_identity, tuple) and len(published_identity) == 2 and
                        type(published_identity[0]) is int and isinstance(published_identity[1], str)
                    )
                    if valid_file and valid_identity:
                        published_snapshot = (
                            True, published_identity,
                            self.__file_snapshot(published_file) if published_file is not None else None,
                        )
            except Exception:
                published_snapshot = (False, None, None)

        return (
            getattr(controller, "_Controller__progress_publication_epoch", None),
            refresh,
            active_paths,
            getattr(controller, "_Controller__scan_authority_publication_id", None),
            tuple(scanner_authority),
            pending_job_identity,
            published_snapshot,
            self.__file_snapshot(self.__file),
        )

    def __changed_authority_dimensions(self, current: tuple[object, ...]) -> tuple[str, ...]:
        names = (
            "progress_epoch", "refresh", "active_paths", "scan_publication",
            "scanner_authority", "pending_job", "published_snapshot", "candidate_file",
        )
        try:
            if len(self.__snapshot) != len(names) or len(current) != len(names):
                return ()
            changed = [name for name, before, after in zip(names, self.__snapshot, current)
                       if before != after]
            published = current[6]
            if (not isinstance(published, tuple) or not published or published[0] is not True) and \
                    "published_snapshot" not in changed:
                changed.append("published_snapshot")
            return tuple(changed[:8])
        except Exception:
            return ()

    def __record(self, phase: str, decision: str, reason: Optional[str] = None,
                 duration_ms: Optional[int] = None,
                 changed_dimensions: Optional[tuple[str, ...]] = None) -> None:
        details: dict[str, object] = {
            "schema": "automatic_move_copy_boundary.v1",
            "phase": phase,
            "decision": decision,
        }
        if reason in {
                "stale_authority", "stop_or_delete_pending", "copy_failed",
                "published", "publication_failed",
        }:
            details["reason"] = reason
        if reason == "stale_authority":
            allowed_dimensions = {
                "progress_epoch", "refresh", "active_paths", "scan_publication",
                "scanner_authority", "pending_job", "published_snapshot", "candidate_file",
            }
            details["changed_dimensions"] = [
                name for name in (changed_dimensions or ()) if name in allowed_dimensions
            ][:8]
        if type(duration_ms) is int and duration_ms >= 0:
            details["duration_ms"] = min(duration_ms, 600_000)
        try:
            self.__updater._record_completion_gate_breadcrumb(
                self.__file.file_id, "automatic_move_copy_boundary", details,
                poll_correlation=self.__poll_correlation,
            )
        except Exception:
            pass

    def pending_regular_proof(self) -> Optional[dict[str, object]]:
        return self.__pending_regular

    def bind_move_invalidation(self, pair_id: object, root_name: str, generation: int, token: int) -> None:
        """Bind only this move's pre-mutation fence to its captured witness."""
        if self.__own_fence is None and pair_id == self.__file.path_pair_id and \
                root_name == self.__file.name and type(generation) is int and type(token) is int:
            self.__own_fence = (pair_id, root_name, generation, token)

    def record_final_publication(
        self, published: object, completed_at: datetime, *, recovered: bool = False,
        directory_manifest: Optional[tuple[tuple[object, ...], ...]] = None,
    ) -> None:
        """Capture a verified destination only after its fence commits."""
        try:
            if self.__own_fence is None or not isinstance(published, os.stat_result):
                return
            directory = stat.S_ISDIR(published.st_mode)
            if directory != self.__file.is_dir or not (directory or stat.S_ISREG(published.st_mode)):
                return
            if self.__requires_pending_regular and not recovered and (not isinstance(self.__pending_regular, dict) or
                    not isinstance(self.__pending_regular.get("root"), SystemFile) or
                    self.__pending_regular["root"].size != published.st_size or
                    self.__pending_regular["root"].mtime_ns != published.st_mtime_ns):
                return
            pair_id, name, generation, token = self.__own_fence
            accumulator = getattr(self.__controller, "_Controller__progressive_local_scan_state", None)
            fences = getattr(accumulator, "_ProgressiveScanAccumulator__move_invalidations_by_root", {})
            if fences.get((pair_id, name)) != {token: (generation, "committed", completed_at)}:
                return
            process = getattr(self.__controller, "_Controller__local_scan_process", None)
            session = getattr(process, "session_token", None)
            if not isinstance(session, str) or not session:
                return
            birth = getattr(published, "st_birthtime", published.st_ctime)
            if directory:
                source = self._folder_source_from_manifest(name, directory_manifest)
                if source is None:
                    return
            else:
                source = SystemFile(name, published.st_size, False,
                                    time_created=datetime.fromtimestamp(birth),
                                    time_modified=datetime.fromtimestamp(published.st_mtime),
                                    mtime_ns=published.st_mtime_ns, has_staging_origin=False)
            source.path_pair_id = pair_id
            source.path_pair_name = self.__file.path_pair_name
            self.__final_publication = (source, completed_at, self.__own_fence, session,
                                        (published.st_dev, published.st_ino, published.st_mode,
                                         published.st_size, published.st_mtime_ns), self.__publication_binding)
        except Exception:
            # Optional presentation evidence must never change move outcome.
            return

    @staticmethod
    def _folder_source_from_manifest(
        name: str, manifest: Optional[tuple[tuple[object, ...], ...]],
    ) -> Optional[SystemFile]:
        if not manifest or manifest[0][:2] != (".", stat.S_IFDIR):
            return None
        children_by_path: dict[str, list[SystemFile]] = {}
        for relative, kind, _, size, mtime_ns, _ in reversed(manifest):
            if not isinstance(relative, str) or type(size) is not int or type(mtime_ns) is not int:
                return None
            directory = kind == stat.S_IFDIR
            basename = name if relative == "." else os.path.basename(relative)
            if (not directory and kind != stat.S_IFREG) or basename.endswith(
                (".lftp-pget-status", Constants.LFTP_TEMP_FILE_SUFFIX),
            ):
                return None
            children = children_by_path.pop(relative, [])
            source = SystemFile(
                basename, sum(child.size for child in children) if directory else size, directory,
                time_modified=datetime.fromtimestamp(mtime_ns / 1_000_000_000) if mtime_ns >= 0 else None,
                mtime_ns=mtime_ns if mtime_ns >= 0 else None, has_staging_origin=False,
            )
            for child in reversed(children):
                source.add_child(child)
            if relative == ".":
                return source if not children_by_path else None
            children_by_path.setdefault(os.path.dirname(relative) or ".", []).append(source)
        return None

    def final_publication(self) -> Optional[tuple]:
        return self.__final_publication

    def copy_private(self, operation: Callable[[], object]) -> object:
        started_ns = time.monotonic_ns()
        self.__record("copy_yield", "started")
        succeeded = False
        try:
            result = self.__timed_model_lock.run_unlocked(operation)
            succeeded = True
            return result
        finally:
            elapsed_ms = max(0, (time.monotonic_ns() - started_ns) // 1_000_000)
            self.__record(
                "copy_reacquired", "ready" if succeeded else "failed",
                None if succeeded else "copy_failed", int(elapsed_ms),
            )

    def private_copy_root(self, source: str, dest: str, source_kind: int) -> Optional[str]:
        if self.__private_copy is None or not self.__private_copy.available():
            return None
        _, _, final_root, staging_root = self.__publication_binding
        name = self.__file.name
        if not isinstance(final_root, str) or not isinstance(staging_root, str) or os.path.basename(name) != name:
            return None
        final_root, staging_root = os.path.realpath(final_root), os.path.realpath(staging_root)
        relative = os.path.relpath(source, staging_root)
        if relative != os.path.relpath(dest, final_root) or relative.split(os.sep, 1)[0] != name:
            return None
        if relative == name and not stat.S_ISDIR(source_kind):
            # Keep the existing standalone regular publication path.
            return None
        if relative != name and not self.__file.is_dir:
            return None
        if os.path.realpath(os.path.dirname(source)) != os.path.dirname(source) or \
                os.path.realpath(os.path.dirname(dest)) != os.path.dirname(dest):
            return None
        return os.path.dirname(dest)

    def active_scratch_directory(self) -> Optional[str]:
        return self.__private_copy.active_scratch_directory(self.__file.file_id) if self.__private_copy else None

    def owns_prepared_copy(self, source: str, dest: str) -> bool:
        return self.__private_copy is not None and self.__private_copy.owns_target(
            self.__file.file_id, self.__publication_binding + (source, dest),
        )

    def prepare_copy(self, source: str, dest: str, parent: str, snapshot: bytes, source_stat: os.stat_result,
                     destination_parent: os.stat_result,
                     copy_file: Callable[[str, str], str], source_is_current: Callable[[], bool]) -> Optional[str]:
        assert self.__private_copy is not None
        key = self.__publication_binding + (
            source, dest, snapshot, source_stat.st_dev, source_stat.st_ino,
            destination_parent.st_dev, destination_parent.st_ino,
        )
        return self.__private_copy.request(
            self.__file.file_id, key, source, source_stat, parent, copy_file, source_is_current,
            publication_source=self.__copy_publication_source,
        )

    def bind_prepared_source(self, is_current: Callable[[], bool]) -> None:
        self.__prepared_source_current = is_current

    def finish_prepared_copy(self) -> None:
        self.__prepared_source_current = None
        if self.__private_copy is not None:
            self.__private_copy.discard(self.__file.file_id)

    def verify_prepared_copy(self) -> bool:
        return self.__private_copy is not None and self.__private_copy.verify_ready_directory(self.__file.file_id)

    def cleanup_private(self, operation: Callable[[], object]) -> object:
        """Yield only deletion of a validated, private source claim."""
        return self.__timed_model_lock.run_unlocked(operation)

    def __pending_control_intent_unlocked(self, queued_commands: object) -> bool:
        file = self.__file
        target_paths = tuple(
            value for value in (file.name, file.full_path) if isinstance(value, str) and value
        )
        target_ids = {file.file_id}
        for path in target_paths:
            try:
                target_ids.add(ModelFile.build_file_id(path, file.path_pair_id))
            except (TypeError, ValueError):
                pass

        def matches(command: object) -> bool:
            action = getattr(getattr(command, "action", None), "name", None)
            if action not in {"STOP", "DELETE_LOCAL", "DELETE_REMOTE"}:
                return False
            values = {
                getattr(command, "filename", None),
                getattr(command, "delete_identity", None),
            }
            if values.intersection(target_ids) or values.intersection(target_paths):
                return True
            # A Stop/Delete of a selected parent or descendant overlaps this
            # root transaction even when its command uses a relative path.
            for value in values:
                if not isinstance(value, str):
                    continue
                try:
                    decoded = json.loads(value)
                except (TypeError, ValueError, json.JSONDecodeError):
                    decoded = None
                relative = decoded[1] if isinstance(decoded, list) and len(decoded) == 2 and \
                    decoded[0] == file.path_pair_id and isinstance(decoded[1], str) else value
                if any(
                        relative == path or relative.startswith(path.rstrip("/") + "/") or
                        path.startswith(relative.rstrip("/") + "/")
                        for path in target_paths
                ):
                    return True
            return False

        active = getattr(self.__controller, "_Controller__active_command_processes", ())
        if any(matches(getattr(wrapper, "command", None)) for wrapper in active):
            return True
        if any(matches(command) for command in queued_commands):
            return True
        deferred = getattr(self.__controller, "_Controller__deferred_delete_command_refs", ())
        return isinstance(deferred, list) and any(matches(command) for command in deferred)

    def publish_no_replace(self, operation: Callable[[], object]) -> bool:
        controller = self.__controller
        if self.__requires_pending_regular and (
                self.__own_fence is None or self.__pending_regular is None or
                _pending_regular_proof_current(controller, self.__file.file_id, self.__own_fence) is not self.__pending_regular):
            return False
        if self.__snapshot[-2][0] is not True:
            self.__record(
                "prepublish_gate", "deferred", "stale_authority",
                changed_dimensions=("published_snapshot",),
            )
            return False
        current_authority = self.__capture_authority()
        if current_authority[-2][0] is not True or current_authority != self.__snapshot:
            self.__record(
                "prepublish_gate", "deferred", "stale_authority",
                changed_dimensions=self.__changed_authority_dimensions(current_authority),
            )
            return False

        stopped = getattr(controller, "_Controller__is_explicitly_stopped", None)
        if callable(stopped) and stopped(self.__file.name, self.__file.path_pair_id):
            self.__record("prepublish_gate", "deferred", "stop_or_delete_pending")
            return False

        flow_lock = getattr(controller, "_Controller__command_flow_lock", None)
        queue = getattr(controller, "_Controller__command_queue", None)
        refresh_lock = getattr(controller, "_Controller__path_pair_refresh_lock", None)
        if flow_lock is None or queue is None or refresh_lock is None:
            self.__record("prepublish_gate", "deferred", "stale_authority")
            return False

        # Lock order matches command admission (flow -> Queue.mutex). The path
        # request lock is outermost; refresh requests never take these command
        # locks, and the model lock remains owned by this updater thread.
        defer_reason: Optional[str] = None
        stale_dimensions: tuple[str, ...] = ()
        operation_error: Optional[BaseException] = None
        with refresh_lock:
            authority_under_lock = self.__capture_authority(refresh_locked=True)
            if authority_under_lock != self.__snapshot:
                defer_reason = "stale_authority"
                stale_dimensions = self.__changed_authority_dimensions(authority_under_lock)
            else:
                with flow_lock:
                    # Hold Queue.mutex through the no-replace mutation too:
                    # Stop uses Queue.put without the flow lock, so inspecting
                    # the queue and then dropping its mutex would leave a gap.
                    with queue.mutex:
                        if self.__pending_control_intent_unlocked(queue.queue):
                            defer_reason = "stop_or_delete_pending"
                        elif self.__prepared_source_current is not None and not self.__prepared_source_current():
                            defer_reason = "stale_authority"
                        else:
                            try:
                                if self.__requires_pending_regular:
                                    staging = self.__pending_regular["root_authority"]["staging"]["configured_path"]
                                    source = os.path.join(staging, self.__pending_regular["name"])
                                    for sidecar in (source + ".lftp-pget-status",
                                                    source + Constants.LFTP_TEMP_FILE_SUFFIX + ".lftp-pget-status"):
                                        try:
                                            os.lstat(sidecar)
                                        except FileNotFoundError:
                                            continue
                                        raise OSError(errno.EAGAIN, "pending regular sidecar appeared", sidecar)
                                operation()
                            except BaseException as error:
                                operation_error = error
        if defer_reason is not None:
            self.__record(
                "prepublish_gate", "deferred", defer_reason,
                changed_dimensions=stale_dimensions if defer_reason == "stale_authority" else None,
            )
            return False
        if operation_error is not None:
            self.__record("prepublish_gate", "failed", "publication_failed")
            raise operation_error
        self.__record("prepublish_gate", "published", "published")
        return True


class _ProgressiveScanAccumulator:
    """Reconcile manifest/root events without exposing unknown absence."""

    def __init__(self) -> None:
        self.__session_token: Optional[str] = None
        self.__committed_by_pair: dict[Optional[str], dict[str, SystemFile]] = {}
        # A completed pair may be intentionally empty.  Keep that authority
        # separate from the file map so a later empty full snapshot can be
        # proven unchanged without confusing it with a fresh accumulator.
        self.__committed_pairs: set[Optional[str]] = set()
        # These are derived from the sole committed tree authority, never a
        # remote cache.  A new scanner session deliberately starts without
        # them so restart/first-run behavior remains a full-tree baseline.
        self.__committed_root_fingerprints: dict[Optional[str], dict[str, str]] = {}
        self.__working: dict[int, dict[Optional[str], dict[str, SystemFile]]] = {}
        self.__manifests: dict[int, dict[Optional[str], Optional[set[str]]]] = {}
        self.__active_generation: dict[Optional[str], int] = {}
        self.__failed_pairs: set[tuple[int, Optional[str]]] = set()
        self.__authoritative_by_pair: dict[Optional[str], dict[str, Optional[SystemFile]]] = {}
        # Accepted regular-root evidence binds timing to the exact admitted object.
        self.__regular_root_observations: dict[tuple[Optional[str], str], tuple[SystemFile, str, int, datetime]] = {}
        self.__root_scan_outcomes_by_pair: dict[
            Optional[str], tuple[int, dict[str, tuple[tuple[bool, bool], Optional[datetime]]]]
        ] = {}
        self.__incomplete_pairs: set[Optional[str]] = set()
        self.__recoverable_incomplete_pairs: set[Optional[str]] = set()
        self.__completed_pairs: set[Optional[str]] = set()
        self.__session_has_progressive_evidence = False
        self.__last_touched_keys: set[tuple[Optional[str], str]] = set()
        self.__last_final_comparison_proven_pairs: set[Optional[str]] = set()
        self.__last_scan_marker_trace: tuple[dict[str, object], ...] = ()
        self.__last_root_shape_trace: Optional[dict[str, int]] = None
        self.__move_invalidations_by_root: dict[
            tuple[Optional[str], str], dict[int, tuple[int, str, Optional[datetime]]]
        ] = {}
        self.__next_move_invalidation_token = 0
        self.__fence_diagnostic_enabled: Optional[Callable[[], bool]] = None
        self.__fence_diagnostic_recorder: Optional[Callable] = None

    def set_fence_diagnostic_callbacks(self, enabled: Callable[[], bool], recorder: Callable) -> None:
        """Attach observation only; scanner authority remains in this accumulator."""
        self.__fence_diagnostic_enabled = enabled
        self.__fence_diagnostic_recorder = recorder

    def __fence_diagnostics_enabled(self) -> bool:
        try:
            return self.__fence_diagnostic_enabled is not None and bool(self.__fence_diagnostic_enabled())
        except Exception:
            return False

    def __record_fence_disposition(self, key, captured_generation, basis, event=None) -> None:
        try:
            if not self.__fence_diagnostics_enabled() or self.__fence_diagnostic_recorder is None:
                return
            pair_id, root_name = key
            generation = getattr(event, "generation", None)
            started_at = getattr(event, "scan_started_at", None)
            root = next((file for file in event.files
                         if file.name == root_name and self.__pair_for_file(file, event) == pair_id), None) \
                if event is not None else None
            outcomes = getattr(event, "root_scan_outcomes_by_pair", {})
            pair_outcomes = outcomes.get(pair_id) if isinstance(outcomes, dict) else None
            outcome = pair_outcomes.get(root_name) if isinstance(pair_outcomes, dict) else None
            generation_known = type(generation) is int and generation >= 0
            captured_known = type(captured_generation) is int and captured_generation >= 0
            started_ms = int(started_at.timestamp() * 1000) if isinstance(started_at, datetime) else None
            started_known = type(started_ms) is int and started_ms >= 0
            self.__fence_diagnostic_recorder(pair_id, root_name, {
                "schema": "confirmed_delete_fence_disposition.v1",
                "decision": "reset" if basis == "session_reset" else "released",
                "release_basis": basis,
                "captured_generation": captured_generation if captured_known else None,
                "captured_generation_known": captured_known,
                "event_generation": generation if generation_known else None,
                "event_generation_known": generation_known,
                "local_scan_binding_known": isinstance(self.__session_token, str) and bool(self.__session_token),
                "scan_started_at_ms": started_ms if started_known else None,
                "scan_started_at_known": started_known,
                "root_present": isinstance(root, SystemFile) if event is not None else None,
                "root_final_complete": outcome[0] if isinstance(outcome, tuple) and len(outcome) == 2 and type(outcome[0]) is bool else None,
                "root_staging_complete": outcome[1] if isinstance(outcome, tuple) and len(outcome) == 2 and type(outcome[1]) is bool else None,
                "root_is_dir": root.is_dir if isinstance(root, SystemFile) else None,
                "root_size": root.size if isinstance(root, SystemFile) and type(root.size) is int and root.size >= 0 else None,
            })
        except Exception:
            pass

    def __record_move_root_lifecycle(
            self, key, phase: str, captured_generation: int, *,
            completed_at: Optional[datetime] = None, event=None,
            scan_started_after_completion: Optional[bool] = None,
            root_present: Optional[bool] = None,
            root_final_complete: Optional[bool] = None,
            root_staging_complete: Optional[bool] = None,
            protection_reason: Optional[str] = None,
            root_protected: Optional[bool] = None,
    ) -> None:
        """Record bounded facts for one exact move-invalidation lifecycle phase."""
        try:
            if not self.__fence_diagnostics_enabled() or self.__fence_diagnostic_recorder is None:
                return
            pair_id, root_name = key
            generation = getattr(event, "generation", None)
            generation = generation if type(generation) is int and 0 <= generation <= 2**63 - 1 else None
            captured_known = type(captured_generation) is int and 0 <= captured_generation <= 2**63 - 1
            pair_id, root_name = key
            event_session = getattr(event, "session_token", None)
            scan_started_at = getattr(event, "scan_started_at", None)
            scan_started_ms = int(scan_started_at.timestamp() * 1000) \
                if isinstance(scan_started_at, datetime) else None
            outcomes = getattr(event, "root_scan_outcomes_by_pair", None)
            pair_outcomes = outcomes.get(pair_id) if isinstance(outcomes, dict) else None
            outcome = pair_outcomes.get(root_name) if isinstance(pair_outcomes, dict) else None
            full_pairs = getattr(event, "full_snapshot_path_pair_ids", None)
            scanned_pairs = getattr(event, "scanned_path_pair_ids", None)
            completed_pairs = getattr(event, "completed_path_pair_ids", None)
            unknown_pairs = getattr(event, "unknown_path_pair_ids", None)
            pair_member = lambda values: pair_id in values if isinstance(values, (set, frozenset)) else None
            full = getattr(event, "is_full_snapshot", None)
            targeted = getattr(event, "is_targeted_scan", None)
            scan_final = getattr(event, "is_scan_final", None)
            scan_failed = getattr(event, "failed", None)
            outcome_known = isinstance(outcome, tuple) and len(outcome) == 2 and \
                type(outcome[0]) is bool and type(outcome[1]) is bool
            self.__fence_diagnostic_recorder(pair_id, root_name, {
                "message": "move_root_invalidation_lifecycle",
                "schema": "move_root_invalidation_lifecycle.v1",
                "phase": phase,
                "protection_reason": protection_reason if protection_reason in {
                    "move_pending", "confirmed_delete", "pre_move_generation",
                    "scan_incomplete", "scan_start_not_after_completion", "healthy_full_snapshot",
                    "root_incomplete", "root_absent", "unknown",
                } else None,
                "root_protected": root_protected if type(root_protected) is bool else None,
                "captured_generation": captured_generation if captured_known else None,
                "event_generation": generation,
                "completion_known": isinstance(completed_at, datetime),
                "scan_instance_digest": (
                    trace_session_digest(event_session)
                    if isinstance(event_session, str) and event_session else None
                ),
                "scan_instance_matches_accumulator": (
                    event_session == self.__session_token
                    if isinstance(event_session, str) and isinstance(self.__session_token, str) else None
                ),
                "scan_started_at_ms": scan_started_ms if type(scan_started_ms) is int and scan_started_ms >= 0 else None,
                "scan_started_after_completion": (
                    scan_started_after_completion
                    if type(scan_started_after_completion) is bool else None
                ),
                "scan_full": full if type(full) is bool else None,
                "scan_final": scan_final if type(scan_final) is bool else None,
                "scan_failed": scan_failed if type(scan_failed) is bool else None,
                "scan_pair_full_snapshot": pair_member(full_pairs),
                "scan_pair_completed": pair_member(completed_pairs),
                "scan_pair_unknown": pair_member(unknown_pairs),
                "root_present": root_present if type(root_present) is bool else None,
                "root_final_complete": (
                    root_final_complete if type(root_final_complete) is bool else
                    outcome[0] if outcome_known else None
                ),
                "root_staging_complete": (
                    root_staging_complete if type(root_staging_complete) is bool else
                    outcome[1] if outcome_known else None
                ),
            })
        except Exception:
            # Optional lifecycle evidence cannot alter scan or move authority.
            pass

    def set_session_token(self, session_token: Optional[str]) -> None:
        """Bind active evidence to the current scanner process identity."""
        if not isinstance(session_token, str) or not session_token:
            return
        if self.__session_token == session_token:
            return
        if self.__session_token is None:
            # An eager move fence can precede the scanner's first emitted
            # event. Bind that first session without discarding its token.
            self.__session_token = session_token
            return
        reset_fences = ()
        if self.__fence_diagnostics_enabled():
            try:
                reset_fences = [(key, generation) for key, entries in self.__move_invalidations_by_root.items()
                                for generation, status, _ in entries.values() if status == "confirmed_delete"]
            except Exception:
                pass
        self.__session_token = session_token
        self.__working.clear()
        self.__manifests.clear()
        self.__active_generation.clear()
        self.__committed_by_pair.clear()
        self.__committed_pairs.clear()
        self.__failed_pairs.clear()
        self.__incomplete_pairs.clear()
        self.__recoverable_incomplete_pairs.clear()
        self.__authoritative_by_pair.clear()
        self.__root_scan_outcomes_by_pair.clear()
        self.__regular_root_observations.clear()
        self.__completed_pairs.clear()
        self.__committed_root_fingerprints.clear()
        self.__session_has_progressive_evidence = False
        self.__last_touched_keys.clear()
        self.__last_final_comparison_proven_pairs.clear()
        self.__last_root_shape_trace = None
        self.__move_invalidations_by_root.clear()
        for key, generation in reset_fences:
            self.__record_fence_disposition(key, generation, "session_reset")

    @property
    def session_token(self) -> Optional[str]:
        """Return the scanner process identity currently bound to this state."""
        return self.__session_token

    def __apply_drain_failure_truth(
            self,
            recoverable_path_pair_ids: set[Optional[str]],
            terminal_path_pair_ids: set[Optional[str]],
    ) -> None:
        """Commit one drain's concrete retry evidence after terminal precedence."""
        terminal_ids = set(terminal_path_pair_ids)
        if None in terminal_ids:
            # Anonymous terminal evidence applies to every still-incomplete
            # concrete pair, but never to a pair completed in this drain; it
            # also clears any retained anonymous retry classification itself.
            terminal_ids.update(
                path_pair_id for path_pair_id in self.__incomplete_pairs
                if path_pair_id is not None and path_pair_id not in self.__completed_pairs
            )
        self.__recoverable_incomplete_pairs.update(recoverable_path_pair_ids)
        self.__recoverable_incomplete_pairs.difference_update(terminal_ids)
        self.__recoverable_incomplete_pairs.intersection_update(self.__incomplete_pairs)

    def __resolve_failure_path_pair_ids(
            self,
            path_pair_ids: set[Optional[str]],
            configured_path_pair_ids: set[str],
            explicitly_completed_path_pair_ids: set[str],
            incomplete_path_pair_ids: set[str],
    ) -> set[Optional[str]]:
        """Replace anonymous failure evidence at the accumulator boundary.

        A failure without a pair identity belongs to existing incomplete
        concrete work first.  If no such work exists, it covers configured
        scopes that did not complete in this drain.  ``None`` remains only
        for the no-configuration legacy path.
        """
        resolved = set(path_pair_ids)
        if None not in resolved or not configured_path_pair_ids:
            return resolved
        incomplete = incomplete_path_pair_ids - explicitly_completed_path_pair_ids
        resolved.discard(None)
        resolved.update(incomplete or (
            configured_path_pair_ids - explicitly_completed_path_pair_ids
        ))
        return resolved

    def has_move_invalidations(self) -> bool:
        return bool(self.__move_invalidations_by_root)

    def has_pair_move_invalidations(self, path_pair_id: str) -> bool:
        return any(pair_id == path_pair_id for pair_id, _ in self.__move_invalidations_by_root)

    def has_root_move_invalidation(self, path_pair_id: Optional[str], root_name: str) -> bool:
        return bool(self.__move_invalidations_by_root.get((path_pair_id, root_name)))

    def begin_root_invalidation(
            self, path_pair_id: Optional[str], root_name: str, generation: int,
    ) -> Optional[int]:
        """Register one physical-move attempt against its captured generation."""
        if not isinstance(root_name, str) or not root_name or not isinstance(generation, int):
            return None
        self.__next_move_invalidation_token += 1
        token = self.__next_move_invalidation_token
        key = (path_pair_id, root_name)
        self.__regular_root_observations.pop(key, None)
        self.__move_invalidations_by_root.setdefault(key, {})[token] = (generation, "pending", None)
        self.__record_move_root_lifecycle(key, "created", generation)
        return token

    def finish_root_invalidation(
            self, path_pair_id: Optional[str], root_name: str, token: int, mutated: bool,
            completed_at: Optional[datetime] = None,
    ) -> None:
        """Commit a mutated move or cancel only its exact no-mutation attempt."""
        key = (path_pair_id, root_name)
        entries = self.__move_invalidations_by_root.get(key)
        if entries is None or token not in entries:
            return
        generation, _, _ = entries[token]
        if mutated:
            entries[token] = (
                generation, "committed", completed_at if isinstance(completed_at, datetime) else None,
            )
            self.__record_move_root_lifecycle(
                key, "committed", generation,
                completed_at=completed_at if isinstance(completed_at, datetime) else None,
            )
        else:
            entries.pop(token, None)
            self.__record_move_root_lifecycle(key, "cancelled", generation)
            if not entries:
                self.__move_invalidations_by_root.pop(key, None)

    def confirm_local_deletion(
            self, path_pair_id: Optional[str], root_name: str,
            relative_path_segments: tuple[str, ...], generation: int, session_token: str,
    ) -> bool:
        """Prune accepted local roots and fence their pre-delete scan source."""
        if not isinstance(root_name, str) or not root_name or type(generation) is not int or \
                generation < 0 or not isinstance(session_token, str) or not session_token or \
                any(not isinstance(segment, str) or not segment or segment in (".", "..")
                    for segment in relative_path_segments):
            return False
        self.set_session_token(session_token)
        key = (path_pair_id, root_name)
        self.__regular_root_observations.pop(key, None)
        entries = self.__move_invalidations_by_root.setdefault(key, {})
        for token, (captured_generation, status, _) in entries.items():
            if status == "confirmed_delete":
                entries[token] = (max(captured_generation, generation), status, None)
                break
        else:
            self.__next_move_invalidation_token += 1
            entries[self.__next_move_invalidation_token] = (generation, "confirmed_delete", None)

        self.__committed_by_pair.setdefault(path_pair_id, {})
        self.prune_confirmed_local_deletion(path_pair_id, root_name, relative_path_segments)
        return True

    def prune_confirmed_local_deletion(
            self, path_pair_id: Optional[str], root_name: str,
            relative_path_segments: tuple[str, ...],
    ) -> None:
        """Prune existing local scan snapshots without adding a fence."""
        if not isinstance(root_name, str) or not root_name or \
                any(not isinstance(segment, str) or not segment or segment in (".", "..")
                    for segment in relative_path_segments):
            return

        def prune_root(files: dict[str, SystemFile]) -> None:
            root = files.get(root_name)
            if root is None:
                return
            updated = ModelBuilder.prune_confirmed_local_deletion(
                root, relative_path_segments,
            )
            if updated is None:
                files.pop(root_name, None)
            else:
                files[root_name] = updated

        committed = self.__committed_by_pair.get(path_pair_id)
        if committed is not None:
            prune_root(committed)
        for generation_files in self.__working.values():
            pair_files = generation_files.get(path_pair_id)
            if pair_files is not None:
                prune_root(pair_files)
        authoritative = self.__authoritative_by_pair.get(path_pair_id)
        if authoritative is not None:
            prune_root(authoritative)
        fingerprints = self.__committed_root_fingerprints.get(path_pair_id)
        if fingerprints is not None:
            fingerprints.pop(root_name, None)
            if not fingerprints:
                self.__committed_root_fingerprints.pop(path_pair_id, None)
        self.__last_touched_keys.add((path_pair_id, root_name))

    @staticmethod
    def __pair_for_file(file: SystemFile, result: ScannerResult) -> Optional[str]:
        if isinstance(file.path_pair_id, str) or file.path_pair_id is None:
            return file.path_pair_id
        ids = list(result.scanned_path_pair_ids)
        return ids[0] if len(ids) == 1 else None

    @staticmethod
    def __legacy_result_as_progress_snapshot(event: ScannerResult) -> Optional[ScannerResult]:
        """Make legacy evidence explicit when it shares a progressive drain."""
        failed = bool(event.failed)
        selected_ids = set(event.scanned_path_pair_ids)
        unknown_ids = set(event.unknown_path_pair_ids)
        if not selected_ids:
            # Explicit unknown evidence is more precise than the legacy
            # empty-scan fallback.  In particular, do not broaden a failed
            # targeted scan from pair B to every configured scope later.
            if unknown_ids:
                selected_ids = set(unknown_ids)
            elif bool(getattr(event, "is_targeted_scan", False)) and not failed:
                return None
            else:
                selected_ids = {None}
        if failed and not unknown_ids:
            unknown_ids = set(selected_ids)
        return ScannerResult(
            event.timestamp,
            event.files,
            event.malformed_status_only_file_ids,
            event.managed_extract_file_ids,
            selected_ids,
            failed=failed,
            error_message=event.error_message,
            generation=event.generation,
            is_progress=True,
            root_names=event.root_names,
            completed_path_pair_ids=set() if failed else set(selected_ids),
            is_scan_final=not failed,
            unknown_path_pair_ids=unknown_ids,
            session_token=event.session_token,
            is_full_snapshot=not failed,
            full_snapshot_path_pair_ids=set() if failed else set(selected_ids),
            is_targeted_scan=event.is_targeted_scan,
            recoverable_failure_path_pair_ids=set(
                getattr(event, "recoverable_failure_path_pair_ids", set()) or set()
            ),
            terminal_failure_path_pair_ids=getattr(
                event, "terminal_failure_path_pair_ids", None,
            ),
            root_scan_outcomes_by_pair=getattr(event, "root_scan_outcomes_by_pair", None),
            scan_started_at=getattr(event, "scan_started_at", None),
            failure_origin=getattr(event, "failure_origin", None),
        )

    @staticmethod
    def __is_authoritative_completion(event: ScannerResult, pair_id: Optional[str]) -> bool:
        """Return whether one event can replace a pair's committed authority."""
        return (
            not event.failed
            and bool(getattr(event, "is_full_snapshot", False))
            and pair_id in set(getattr(event, "full_snapshot_path_pair_ids", set()))
            and pair_id in event.completed_path_pair_ids
            and pair_id not in event.unknown_path_pair_ids
        )

    def __authoritative_completed_pair_ids_after(
            self, events: Sequence[ScannerResult],
    ) -> set[str]:
        """Mirror accepted completion state for anonymous-failure resolution.

        This deliberately shares the event-loop admission predicate.  A newer
        generation or accepted failure revokes an earlier completion before
        anonymous evidence is attributed.
        """
        generation_by_pair = dict(self.__active_generation)
        completed: set[str] = set()
        for event in events:
            generation = int(getattr(event, "generation", 0))
            for pair_id in set(event.scanned_path_pair_ids).union(event.completed_path_pair_ids):
                if not isinstance(pair_id, str):
                    continue
                previous_generation = generation_by_pair.get(pair_id, -1)
                if generation < previous_generation:
                    continue
                if generation > previous_generation:
                    generation_by_pair[pair_id] = generation
                    completed.discard(pair_id)
                if event.failed:
                    completed.discard(pair_id)
                elif self.__is_authoritative_completion(event, pair_id):
                    completed.add(pair_id)
        return completed

    @staticmethod
    def __unchanged_marker_maps(
            event: ScannerResult,
    ) -> list[tuple[Optional[str], dict[str, str]]]:
        """Return marker maps without exporting any of their identities."""
        by_pair = getattr(event, "unchanged_root_fingerprints_by_pair", None)
        if isinstance(by_pair, dict) and by_pair:
            return [
                (pair_id, value)
                for pair_id, value in by_pair.items()
                if isinstance(value, dict)
            ]
        markers = getattr(event, "unchanged_root_fingerprints", None)
        if not isinstance(markers, dict) or not markers:
            return []
        pair_ids = getattr(event, "scanned_path_pair_ids", set())
        pair_ids = set(pair_ids) if isinstance(pair_ids, set) else set()
        pair_id = next(iter(pair_ids)) if len(pair_ids) == 1 else None
        return [(pair_id, markers)]

    def __scan_marker_generation_relation(
            self, generation: object, reference_generations: Optional[Sequence[int]],
    ) -> str:
        if type(generation) is not int or not reference_generations:
            return "unknown"
        relations = {
            "older" if generation < reference else
            "same" if generation == reference else
            "newer"
            for reference in reference_generations
            if type(reference) is int
        }
        if len(relations) != 1:
            return "mixed" if relations else "unknown"
        return next(iter(relations))

    def __build_scan_marker_trace(
            self, events: Sequence[ScannerResult], session_reset: bool,
    ) -> tuple[dict[str, object], ...]:
        """Build only bounded, fixed-enum marker provenance while tracing is on."""
        reference_generations = tuple(self.__active_generation.values())
        accepted_hint_count = _bounded_scan_marker_count(sum(
            len(fingerprints)
            for fingerprints in self.__committed_root_fingerprints.values()
            if isinstance(fingerprints, dict)
        ))
        accepted_hint_present = accepted_hint_count > 0
        traces: list[dict[str, object]] = []
        for event in events:
            marker_maps = self.__unchanged_marker_maps(event)
            marker_count = _bounded_scan_marker_count(sum(
                len(markers) for _, markers in marker_maps
            ))
            if marker_count < 1:
                continue
            incoming_session = getattr(event, "session_token", None)
            accumulator_session = self.__session_token
            if isinstance(accumulator_session, str) and isinstance(incoming_session, str):
                session_relation = "same" if accumulator_session == incoming_session else "different"
            elif isinstance(accumulator_session, str):
                session_relation = "incoming_missing"
            elif isinstance(incoming_session, str):
                session_relation = "accumulator_unbound"
            else:
                session_relation = "both_missing"

            mismatch_count = 0
            if session_relation == "same":
                for pair_id, markers in marker_maps:
                    committed = self.__committed_by_pair.get(pair_id, {})
                    fingerprints = self.__committed_root_fingerprints.get(pair_id, {})
                    for name, fingerprint in markers.items():
                        if not isinstance(name, str) or not isinstance(fingerprint, str):
                            mismatch_count += 1
                            continue
                        # Marker validation intentionally mirrors the authority
                        # decision below, but remains aggregate-only here.
                        valid = name in committed and fingerprints.get(name) == fingerprint
                        if not valid:
                            mismatch_count += 1
            elif session_relation != "same":
                # A marker from another scanner session was rejected by the
                # admission filter; it is not evidence of a digest mismatch.
                mismatch_count = 0

            generation_relation = self.__scan_marker_generation_relation(
                getattr(event, "generation", None), reference_generations,
            )
            generation_class = {
                "older": "stale",
                "same": "current",
                "newer": "future",
                "mixed": "mixed",
                "unknown": "unknown",
            }[generation_relation]
            applied_after_reset = bool(session_reset and session_relation == "same")
            outcome = (
                "stale_session_rejected" if session_relation != "same" else
                "digest_mismatch" if mismatch_count else
                "marker_accepted"
            )
            traces.append({
                "schema": _SCAN_MARKER_TRACE_SCHEMA,
                # Do not use ``session`` in public field names: trace
                # sanitization correctly treats it as credential-shaped and
                # would hide this safe, already-digested provenance. These
                # names remain bounded state, never raw process identity.
                "stream_binding": session_relation,
                "accumulator_stream_digest": trace_session_digest(accumulator_session),
                "incoming_stream_digest": trace_session_digest(incoming_session),
                "generation_relation": generation_relation,
                "generation_class": generation_class,
                "accepted_hint_present": accepted_hint_present,
                "accepted_hint_count": accepted_hint_count,
                "marker_count": marker_count,
                "mismatch_count": _bounded_scan_marker_count(mismatch_count),
                "marker_after_rebind": applied_after_reset,
                "outcome": outcome,
            })
        return tuple(traces)

    def scan_marker_trace(self) -> tuple[dict[str, object], ...]:
        """Return the most recent gated marker provenance for the scan boundary."""
        return tuple(dict(details) for details in self.__last_scan_marker_trace)

    def root_shape_trace(self) -> dict[str, int]:
        """Return bounded admission/protection counts from the latest gated apply."""
        return dict(self.__last_root_shape_trace or {})

    def apply(
            self,
            events: Sequence[ScannerResult],
            configured_path_pair_ids: Optional[set[str]] = None,
            *,
            scan_marker_trace_enabled: bool = False,
            scan_marker_session_reset: bool = False,
            root_shape_trace_enabled: bool = False,
            terminal_observer: Optional[Callable] = None,
            publication_observer: Optional[Callable] = None,
    ) -> Optional[ScannerResult]:
        self.__last_touched_keys = set()
        self.__last_final_comparison_proven_pairs = set()
        self.__last_scan_marker_trace = ()
        root_shape_trace: Optional[dict[str, int]] = None
        if root_shape_trace_enabled:
            root_shape_trace = {
                "incoming_event_count": len(events),
                "admitted_event_count": 0,
                "full_snapshot_event_count": 0,
                "stale_rejected_event_count": 0,
                "protected_root_count": 0,
                "working_root_count_pre_full_snapshot_clear": 0,
                "working_root_count_post_full_snapshot_clear": 0,
                "committed_root_count": 0,
                "visible_root_count": 0,
            }
        self.__last_root_shape_trace = None
        if not events:
            return None
        if self.__session_token is None:
            session_token = next(
                (getattr(event, "session_token", None) for event in events
                 if isinstance(getattr(event, "session_token", None), str)),
                None,
            )
            self.set_session_token(session_token)
        if scan_marker_trace_enabled:
            # Build provenance before session admission can discard a stale
            # handoff row, but after the current process session is bound so
            # the relation describes the authority that rejected the row.
            self.__last_scan_marker_trace = self.__build_scan_marker_trace(
                events, scan_marker_session_reset,
            )
        if self.__session_token is not None:
            if terminal_observer is not None:
                for event in events:
                    if getattr(event, "session_token", None) != self.__session_token:
                        try:
                            terminal_observer(event, None, "session_rejected", None)
                        except Exception:
                            pass
            events = [
                event for event in events
                if getattr(event, "session_token", None) == self.__session_token
            ]
            if root_shape_trace is not None:
                root_shape_trace["admitted_event_count"] = len(events)
            if not events:
                self.__last_root_shape_trace = root_shape_trace
                return None
        elif root_shape_trace is not None:
            root_shape_trace["admitted_event_count"] = len(events)
        # Generations are owned by path pair, not by an entire queue drain.
        # A targeted refresh of A can validly overtake a queued full snapshot
        # for untouched B; the per-pair comparison inside the event loop
        # rejects only evidence superseded for that same pair.
        accepted = list(events)
        newest_generation = max((int(getattr(event, "generation", 0)) for event in accepted), default=0)
        if not accepted:
            self.__last_root_shape_trace = root_shape_trace
            return None
        had_progress_event = any(getattr(event, "is_progress", False) for event in accepted)
        accepted = [
            event if event.is_progress else self.__legacy_result_as_progress_snapshot(event)
            for event in accepted
        ]
        accepted = [event for event in accepted if event is not None]
        if not accepted:
            self.__last_root_shape_trace = root_shape_trace
            return None
        if root_shape_trace is not None:
            root_shape_trace["full_snapshot_event_count"] = sum(
                bool(getattr(event, "is_full_snapshot", False)) for event in accepted
            )
        configured_ids = {
            pair_id for pair_id in (configured_path_pair_ids or set())
            if isinstance(pair_id, str)
        }
        explicitly_completed_ids = self.__authoritative_completed_pair_ids_after(accepted)
        incomplete_before_drain = {
            pair_id for pair_id in self.__incomplete_pairs if isinstance(pair_id, str)
        }
        if any(
            not event.failed and bool(event.files)
            for event in accepted
        ):
            self.__session_has_progressive_evidence = True
        latest = accepted[-1]
        malformed: list[str] = []
        managed: list[str] = []
        failed = False
        full_snapshot_completed: set[Optional[str]] = set()
        drain_recoverable_path_pair_ids: set[Optional[str]] = set()
        drain_terminal_path_pair_ids: set[Optional[str]] = set()
        error_message: Optional[str] = None
        completed: set[Optional[str]] = set()
        touched: set[Optional[str]] = set()
        diagnostic_root_outcomes: dict[Optional[str], dict[str, tuple[bool, bool]]] = {}
        diagnostic_root_outcomes_omitted: set[Optional[str]] = set()
        failure_origin_candidates: list[tuple[Optional[str], int, dict[str, object]]] = []
        failed_local_namespaces: dict[Optional[str], tuple[int, frozenset[str]]] = {}
        for event in accepted:
            event_stale_rejected = False
            malformed.extend(event.malformed_status_only_file_ids)
            managed.extend(event.managed_extract_file_ids)
            generation = int(getattr(event, "generation", 0))
            raw_ids = set(event.scanned_path_pair_ids)
            if event.failed:
                raw_ids.update(event.unknown_path_pair_ids)
                raw_ids.update(
                    getattr(event, "recoverable_failure_path_pair_ids", set()) or set()
                )
            ids = self.__resolve_failure_path_pair_ids(
                raw_ids, configured_ids, explicitly_completed_ids, incomplete_before_drain,
            )
            if not ids:
                ids = {None}
            for pair_id in ids:
                full_snapshot_ids = set(getattr(event, "full_snapshot_path_pair_ids", set()))
                full_snapshot = bool(getattr(event, "is_full_snapshot", False)) \
                    and pair_id in full_snapshot_ids
                healthy_post_move_snapshot = self.__is_authoritative_completion(event, pair_id)
                started_at = getattr(event, "scan_started_at", None)

                def full_scan_supersedes_move(captured_generation: int, completed_at: Optional[datetime]) -> bool:
                    # The next scanner generation can start while a move is still copying.
                    return healthy_post_move_snapshot and generation > captured_generation and (
                        completed_at is None or _datetime_strictly_after(started_at, completed_at) is True
                    )

                previous_generation = self.__active_generation.get(pair_id, -1)
                event_outcomes = getattr(event, "root_scan_outcomes_by_pair", {})
                pair_outcomes = event_outcomes.get(pair_id) if isinstance(event_outcomes, dict) else None
                event_root_names = set()
                event_root_objects = {}
                for file in event.files:
                    if self.__pair_for_file(file, event) != pair_id:
                        continue
                    event_root_names.add(file.name)
                    if isinstance(file, SystemFile) and isinstance(file.name, str):
                        event_root_objects[file.name] = file
                entries_for_pair = [
                    (key, entries) for key, entries in self.__move_invalidations_by_root.items()
                    if key[0] == pair_id
                ]
                for key, entries in entries_for_pair:
                    root_name = key[1]
                    for token, (captured_generation, status, completed_at) in list(entries.items()):
                        if status != "confirmed_delete" or generation <= captured_generation or \
                                generation < previous_generation:
                            continue
                        has_current_root = isinstance(pair_outcomes, dict) and \
                            pair_outcomes.get(root_name) == (True, True) and \
                            root_name in event_root_names
                        if has_current_root or healthy_post_move_snapshot:
                            entries.pop(token, None)
                            self.__record_fence_disposition(
                                key, captured_generation,
                                "current_root" if has_current_root else "healthy_full_snapshot", event,
                            )
                    # A complete exact-root result can supersede a committed
                    # move fence even when another pair or the whole scan has
                    # not completed. Keep the established full-snapshot path
                    # below unchanged, and fail closed when move/scan timing
                    # or source identity is unavailable.
                    if not healthy_post_move_snapshot and not event.failed and \
                            generation >= previous_generation and isinstance(pair_outcomes, dict) and \
                            isinstance(pair_outcomes.get(root_name), tuple) and \
                            len(pair_outcomes[root_name]) == 2 and \
                            pair_outcomes[root_name][0] is True and pair_outcomes[root_name][1] is True:
                        root = event_root_objects.get(root_name)
                        if isinstance(root, SystemFile) and root.name == root_name and \
                                self.__pair_for_file(root, event) == pair_id:
                            for token, (captured_generation, status, completed_at) in list(entries.items()):
                                if status != "committed" or generation <= captured_generation or \
                                        not isinstance(completed_at, datetime):
                                    continue
                                started_after_move = _datetime_strictly_after(started_at, completed_at)
                                if started_after_move is True:
                                    entries.pop(token, None)
                                    self.__record_move_root_lifecycle(
                                        key, "released", captured_generation,
                                        completed_at=completed_at, event=event,
                                        scan_started_after_completion=True,
                                        root_present=True, root_final_complete=True,
                                        root_staging_complete=True,
                                    )
                    if not entries:
                        self.__move_invalidations_by_root.pop(key, None)
                protected_root_names = set()
                for (invalid_pair_id, root_name), entries in self.__move_invalidations_by_root.items():
                    if invalid_pair_id != pair_id:
                        continue
                    protected_entry = next((
                        entry for entry in entries.values()
                        if entry[1] != "committed" or not full_scan_supersedes_move(entry[0], entry[2])
                    ), None)
                    is_protected = protected_entry is not None
                    if is_protected:
                        protected_root_names.add(root_name)
                    if self.__fence_diagnostics_enabled():
                        try:
                            diagnostic_entry = protected_entry or next(iter(entries.values()), None)
                            if diagnostic_entry is not None:
                                captured_generation, status, completed_at = diagnostic_entry
                                if status == "confirmed_delete":
                                    protection_reason = "confirmed_delete"
                                elif status == "pending":
                                    protection_reason = "move_pending"
                                elif generation <= captured_generation:
                                    protection_reason = "pre_move_generation"
                                elif not healthy_post_move_snapshot:
                                    protection_reason = "scan_incomplete"
                                elif is_protected:
                                    protection_reason = "scan_start_not_after_completion"
                                else:
                                    protection_reason = "healthy_full_snapshot"
                                root = event_root_objects.get(root_name)
                                outcome = pair_outcomes.get(root_name) if isinstance(pair_outcomes, dict) else None
                                self.__record_move_root_lifecycle(
                                    (pair_id, root_name), "protected" if is_protected else "evaluated",
                                    captured_generation,
                                    completed_at=completed_at if isinstance(completed_at, datetime) else None,
                                    event=event,
                                    scan_started_after_completion=_datetime_strictly_after(started_at, completed_at),
                                    root_present=isinstance(root, SystemFile),
                                    root_final_complete=(
                                        outcome[0] if isinstance(outcome, tuple) and len(outcome) == 2
                                        and type(outcome[0]) is bool else None
                                    ),
                                    root_staging_complete=(
                                        outcome[1] if isinstance(outcome, tuple) and len(outcome) == 2
                                        and type(outcome[1]) is bool else None
                                    ),
                                    protection_reason=protection_reason,
                                    root_protected=is_protected,
                                )
                        except Exception:
                            pass
                for protected_name in protected_root_names:
                    self.__regular_root_observations.pop((pair_id, protected_name), None)
                if root_shape_trace is not None:
                    root_shape_trace["protected_root_count"] += len(protected_root_names)
                if generation < previous_generation:
                    event_stale_rejected = True
                    if terminal_observer is not None:
                        try:
                            terminal_observer(event, pair_id, "stale_rejected", protected_root_names)
                        except Exception:
                            pass
                    continue
                if terminal_observer is not None:
                    try:
                        terminal_observer(event, pair_id, "admitted", protected_root_names)
                    except Exception:
                        pass
                if publication_observer is not None:
                    publication_observer(event, pair_id, protected_root_names)
                if generation > previous_generation:
                    self.__active_generation[pair_id] = generation
                    failed_local_namespaces.pop(pair_id, None)
                    full_snapshot_completed.discard(pair_id)
                    self.__incomplete_pairs.add(pair_id)
                    self.__completed_pairs.discard(pair_id)
                    completed.discard(pair_id)
                    for old_generation in list(self.__working):
                        if old_generation < generation:
                            self.__working[old_generation].pop(pair_id, None)
                            self.__manifests.get(old_generation, {}).pop(pair_id, None)
                            self.__failed_pairs.discard((old_generation, pair_id))
                            if not self.__working[old_generation]:
                                self.__working.pop(old_generation, None)
                            if not self.__manifests.get(old_generation):
                                self.__manifests.pop(old_generation, None)
                    previous = dict(self.__committed_by_pair.get(pair_id, {}))
                    self.__working.setdefault(generation, {})[pair_id] = previous
                    self.__manifests.setdefault(generation, {})[pair_id] = None
                    self.__failed_pairs.discard((generation, pair_id))
                    self.__authoritative_by_pair.pop(pair_id, None)
                    self.__root_scan_outcomes_by_pair.pop(pair_id, None)
                    self.__regular_root_observations = {
                        key: proof for key, proof in self.__regular_root_observations.items() if key[0] != pair_id
                    }
                    if root_shape_trace_enabled:
                        diagnostic_root_outcomes[pair_id] = {}
                    diagnostic_root_outcomes_omitted.discard(pair_id)
                    for root_name in protected_root_names:
                        previous_file = previous.get(root_name)
                        if previous_file is not None:
                            self.__authoritative_by_pair.setdefault(pair_id, {})[root_name] = previous_file
                touched.add(pair_id)
                raw_diagnostic_outcomes = getattr(event, "root_scan_outcomes_by_pair", {}) \
                    if root_shape_trace_enabled else {}
                event_diagnostic_outcomes = raw_diagnostic_outcomes.get(pair_id) \
                    if isinstance(raw_diagnostic_outcomes, dict) else None
                if isinstance(event_diagnostic_outcomes, dict):
                    bounded_outcomes = diagnostic_root_outcomes.setdefault(pair_id, {})
                    for root_name, outcome in event_diagnostic_outcomes.items():
                        if not isinstance(root_name, str) or not root_name or \
                                not isinstance(outcome, tuple) or len(outcome) != 2 or \
                                any(type(value) is not bool for value in outcome):
                            continue
                        file_id = ModelFile.build_file_id(root_name, pair_id)
                        retained_outcome_count = sum(
                            len(outcomes) for outcomes in diagnostic_root_outcomes.values()
                        )
                        if file_id not in bounded_outcomes and \
                                retained_outcome_count >= _SELECTED_ROOT_OUTCOME_DIAGNOSTIC_LIMIT:
                            diagnostic_root_outcomes_omitted.add(pair_id)
                            continue
                        bounded_outcomes[file_id] = outcome
                if event.failed:
                    origin = getattr(event, "failure_origin", None)
                    raw_failure_ids = set(getattr(event, "recoverable_failure_path_pair_ids", set()) or set())
                    raw_failure_ids.update(getattr(event, "terminal_failure_path_pair_ids", set()) or set())
                    if isinstance(origin, dict) and len(ids) == 1 and pair_id in raw_failure_ids and \
                            type(getattr(event, "session_token", None)) is str and \
                            getattr(event, "session_token", None) == self.__session_token:
                        failure_origin_candidates.append((pair_id, generation, dict(origin)))
                outcome_maps = getattr(event, "root_scan_outcomes_by_pair", {})
                pair_outcomes = outcome_maps.get(pair_id) if isinstance(outcome_maps, dict) else None
                if isinstance(pair_outcomes, dict) and pair_outcomes:
                    current_generation, current_outcomes = self.__root_scan_outcomes_by_pair.get(
                        pair_id, (generation, {}),
                    )
                    if current_generation != generation:
                        current_outcomes = {}
                    event_root_names = {
                        file.name for file in event.files
                        if self.__pair_for_file(file, event) == pair_id
                    }
                    for root_name, role_outcomes in pair_outcomes.items():
                        if not isinstance(root_name, str) or root_name not in event_root_names or \
                                not isinstance(role_outcomes, tuple) or len(role_outcomes) != 2 or \
                                any(type(value) is not bool for value in role_outcomes):
                            continue
                        scan_started_at = getattr(event, "scan_started_at", None)
                        current_outcomes[root_name] = (
                            role_outcomes, scan_started_at if isinstance(scan_started_at, datetime) else None,
                        )
                        self.__last_touched_keys.add((pair_id, root_name))
                    self.__root_scan_outcomes_by_pair[pair_id] = (generation, current_outcomes)
                if event.failed:
                    failed_local_namespaces.pop(pair_id, None)
                    if event.is_scan_final and not event.is_full_snapshot and \
                            pair_id in event.scanned_path_pair_ids and pair_id in event.unknown_path_pair_ids and \
                            pair_id in event.recoverable_failure_path_pair_ids and \
                            isinstance(self.__session_token, str) and type(event.generation) is int and generation > 0:
                        namespace = event.failed_local_namespace_by_pair.get(pair_id)
                        if isinstance(namespace, frozenset):
                            failed_local_namespaces[pair_id] = (generation, namespace)
                    if ids == {None} and not configured_ids:
                        # Legacy pre-manifest transport failures have no
                        # concrete scope.  Retain inventory but force fresh
                        # full-root hints for every existing pair.
                        self.__committed_root_fingerprints.clear()
                    # Any recoverable failed generation may have been caused
                    # by a malformed/unsupported hinted stream before marker
                    # evidence reached this accumulator. Preserve committed
                    # tree authority, but force the next scan to send full
                    # roots by dropping only this pair's derived hints.
                    self.__committed_root_fingerprints.pop(pair_id, None)
                    self.__failed_pairs.add((generation, pair_id))
                    self.__authoritative_by_pair.pop(pair_id, None)
                    self.__completed_pairs.discard(pair_id)
                    completed.discard(pair_id)
                    for root_name in protected_root_names:
                        previous_file = self.__committed_by_pair.get(pair_id, {}).get(root_name)
                        if previous_file is not None:
                            self.__authoritative_by_pair.setdefault(pair_id, {})[root_name] = previous_file
                    working = self.__working.get(generation, {}).get(pair_id, {})
                    root_evidence = self.__root_scan_outcomes_by_pair.get(pair_id)
                    if root_evidence is not None and root_evidence[0] == generation:
                        for root_name, outcome_and_start in root_evidence[1].items():
                            if outcome_and_start[0] == (True, True) and root_name in working:
                                self.__authoritative_by_pair.setdefault(pair_id, {})[root_name] = working[root_name]
                    failed = True
                    event_recoverable_ids = self.__resolve_failure_path_pair_ids(
                        set(getattr(
                            event, "recoverable_failure_path_pair_ids", set(),
                        ) or set()),
                        configured_ids,
                        explicitly_completed_ids,
                        incomplete_before_drain,
                    ).intersection(ids)
                    drain_recoverable_path_pair_ids.update(event_recoverable_ids)
                    drain_terminal_path_pair_ids.update(ids - event_recoverable_ids)
                    error_message = event.error_message
                    self.__incomplete_pairs.add(pair_id)
                    continue
                working = self.__working.setdefault(generation, {}).setdefault(pair_id, {})
                previous_committed = self.__committed_by_pair.get(pair_id, {})
                previous_fingerprints = self.__committed_root_fingerprints.get(pair_id, {})
                retained_fingerprints: dict[str, str] = {}
                comparison_proven = pair_id in self.__committed_pairs
                if full_snapshot:
                    # The final aggregate is lossless even when intermediate
                    # queue events were dropped. Rebuild this pair from it;
                    # failed generations never carry this flag.
                    if root_shape_trace is not None:
                        root_shape_trace["working_root_count_pre_full_snapshot_clear"] += len(working)
                    working.clear()
                    for root_name in protected_root_names:
                        previous_file = previous_committed.get(root_name)
                        if previous_file is not None:
                            working[root_name] = previous_file
                            self.__authoritative_by_pair.setdefault(pair_id, {})[root_name] = previous_file
                    if root_shape_trace is not None:
                        root_shape_trace["working_root_count_post_full_snapshot_clear"] += len(working)
                manifest = getattr(event, "root_names", None)
                if manifest is not None:
                    self.__manifests.setdefault(generation, {})[pair_id] = set(manifest)
                    # Progress manifests are bounded/lossy transport hints.
                    # They can establish that a root is present, but must not
                    # establish that a previously committed root is absent.
                    # Only the lossless aggregate below may replace a pair.
                    if full_snapshot:
                        authoritative_pair = self.__authoritative_by_pair.setdefault(pair_id, {})
                        for name in self.__committed_by_pair.get(pair_id, {}):
                            if name in protected_root_names:
                                continue
                            if name not in manifest:
                                authoritative_pair[name] = None
                            else:
                                authoritative_pair.pop(name, None)
                unchanged_by_pair = getattr(event, "unchanged_root_fingerprints_by_pair", {})
                unchanged_fingerprints = (
                    unchanged_by_pair.get(pair_id, {}) if isinstance(unchanged_by_pair, dict)
                    else getattr(event, "unchanged_root_fingerprints", {})
                )
                if full_snapshot and isinstance(unchanged_fingerprints, dict):
                    invalid_marker = False
                    for name, fingerprint in unchanged_fingerprints.items():
                        if not isinstance(name, str) or not isinstance(fingerprint, str) or \
                                previous_fingerprints.get(name) != fingerprint or name not in previous_committed:
                            invalid_marker = True
                            continue
                        working[name] = previous_committed[name]
                        retained_fingerprints[name] = fingerprint
                        self.__authoritative_by_pair.setdefault(pair_id, {})[name] = previous_committed[name]
                    if invalid_marker:
                        # A marker without model-owned matching authority is
                        # never evidence of presence. Keep the last committed
                        # model and clear only this pair's derived transport
                        # hints so the next scan must return full roots. A
                        # successful full snapshot derives fresh hints again.
                        self.__committed_root_fingerprints.pop(pair_id, None)
                        self.__failed_pairs.add((generation, pair_id))
                        self.__incomplete_pairs.add(pair_id)
                        failed = True
                        drain_terminal_path_pair_ids.add(pair_id)
                        error_message = "Remote unchanged-root fingerprint did not match committed authority"
                        continue
                observed_maps = getattr(event, "regular_root_observed_at_by_pair", {})
                observed_pair = observed_maps.get(pair_id, {}) if isinstance(observed_maps, dict) else {}
                for file in event.files:
                    file_pair = self.__pair_for_file(file, event)
                    if file_pair != pair_id and len(ids) > 1:
                        continue
                    if file.name in protected_root_names:
                        continue
                    previous_file = (
                        previous_committed.get(file.name)
                        if full_snapshot else working.get(file.name)
                    )
                    working[file.name] = file
                    # This event's outcome and time belong only to this admitted
                    # object. Protected or earlier-generation objects never inherit it.
                    root_key = (pair_id, file.name)
                    self.__regular_root_observations.pop(root_key, None)
                    observed_at = observed_pair.get(file.name) if isinstance(observed_pair, dict) else None
                    if isinstance(file, SystemFile) and not file.is_dir and not event.failed and \
                            isinstance(pair_outcomes, dict) and pair_outcomes.get(file.name) == (True, True) and \
                            isinstance(observed_at, datetime) and isinstance(self.__session_token, str) and \
                            not self.__move_invalidations_by_root.get(root_key):
                        self.__regular_root_observations[root_key] = (
                            file, self.__session_token, generation, observed_at,
                        )
                    root_evidence = self.__root_scan_outcomes_by_pair.get(pair_id)
                    root_outcome_and_start = root_evidence[1].get(file.name) if root_evidence is not None and \
                        root_evidence[0] == generation else None
                    if root_outcome_and_start is not None and \
                            (not isinstance(pair_outcomes, dict) or file.name not in pair_outcomes):
                        root_evidence[1][file.name] = (root_outcome_and_start[0], None)
                        root_outcome_and_start = root_evidence[1][file.name]
                    if root_outcome_and_start is None or root_outcome_and_start[0] == (True, True):
                        self.__authoritative_by_pair.setdefault(pair_id, {})[file.name] = file
                    else:
                        self.__authoritative_by_pair.get(pair_id, {}).pop(file.name, None)
                    # A new progressive generation starts from committed
                    # authority.  An unchanged periodic chunk must refresh
                    # that standing source without re-rendering its root.
                    if previous_file != file:
                        self.__last_touched_keys.add((pair_id, file.name))
                if full_snapshot:
                    full_snapshot_completed.add(pair_id)
                    self.__manifests.setdefault(generation, {})[pair_id] = set(working)
                # A progressive completion marker can arrive after earlier
                # root batches were evicted from the bounded queue.  Do not
                # let it complete a pair or prove absence; the same scan's
                # lossless full snapshot is the authority boundary.
                if healthy_post_move_snapshot:
                    failed_local_namespaces.pop(pair_id, None)
                    manifest_names = self.__manifests.get(generation, {}).get(pair_id)
                    if manifest_names is not None:
                        for name in list(working):
                            if name not in manifest_names:
                                working.pop(name, None)
                        for name in manifest_names:
                            self.__authoritative_by_pair.setdefault(pair_id, {}).setdefault(name, None)
                    self.__last_touched_keys.update(
                        (pair_id, name)
                        for name in set(previous_committed).union(working)
                        if previous_committed.get(name) != working.get(name)
                    )
                    for name, file in working.items():
                        self.__committed_by_pair.setdefault(pair_id, {})[name] = file
                    for name in [name for name in self.__committed_by_pair.get(pair_id, {}) if name not in working]:
                        self.__committed_by_pair[pair_id].pop(name, None)
                        self.__authoritative_by_pair.get(pair_id, {}).pop(name, None)
                    self.__committed_root_fingerprints[pair_id] = {
                        name: (
                            retained_fingerprints[name]
                            if name in retained_fingerprints and file is previous_committed.get(name)
                            else stream_root_fingerprint(file)
                        )
                        for name, file in working.items()
                    }
                    if comparison_proven:
                        self.__last_final_comparison_proven_pairs.add(pair_id)
                    self.__committed_pairs.add(pair_id)
                    completed.add(pair_id)
                    self.__incomplete_pairs.discard(pair_id)
                    self.__recoverable_incomplete_pairs.discard(pair_id)
                    self.__completed_pairs.add(pair_id)
                    for key, entries in list(self.__move_invalidations_by_root.items()):
                        if key[0] != pair_id:
                            continue
                        for token, (captured_generation, status, completed_at) in list(entries.items()):
                            if status == "committed" and full_scan_supersedes_move(captured_generation, completed_at):
                                entries.pop(token, None)
                                if self.__fence_diagnostics_enabled():
                                    root = event_root_objects.get(key[1])
                                    outcome = pair_outcomes.get(key[1]) if isinstance(pair_outcomes, dict) else None
                                    started_after_move = None
                                    started_after_move = _datetime_strictly_after(started_at, completed_at)
                                    self.__record_move_root_lifecycle(
                                        key, "released", captured_generation,
                                        completed_at=completed_at, event=event,
                                        scan_started_after_completion=started_after_move,
                                        root_present=isinstance(root, SystemFile),
                                        root_final_complete=(
                                            outcome[0] if isinstance(outcome, tuple) and len(outcome) == 2
                                            and type(outcome[0]) is bool else None
                                        ),
                                        root_staging_complete=(
                                            outcome[1] if isinstance(outcome, tuple) and len(outcome) == 2
                                            and type(outcome[1]) is bool else None
                                        ),
                                    )
                        if not entries:
                            self.__move_invalidations_by_root.pop(key, None)

            if event_stale_rejected and root_shape_trace is not None:
                root_shape_trace["stale_rejected_event_count"] += 1

        if not touched and not failed and not completed:
            if root_shape_trace is not None:
                root_shape_trace["committed_root_count"] = sum(
                    len(files) for files in self.__committed_by_pair.values()
                )
                root_shape_trace["visible_root_count"] = root_shape_trace["committed_root_count"]
                self.__last_root_shape_trace = root_shape_trace
            return None
        visible: dict[tuple[Optional[str], str], SystemFile] = {
            (pair_id, name): file
            for pair_id, files in self.__committed_by_pair.items()
            for name, file in files.items()
        }
        for generation, pair_maps in self.__working.items():
            for pair_id, files in pair_maps.items():
                if self.__active_generation.get(pair_id) != generation:
                    continue
                if (generation, pair_id) in self.__failed_pairs:
                    continue
                for name, file in files.items():
                    visible[(pair_id, name)] = file
        self.__apply_drain_failure_truth(
            drain_recoverable_path_pair_ids,
            drain_terminal_path_pair_ids,
        )
        published_incomplete = set(self.__incomplete_pairs)
        if configured_ids:
            published_incomplete.discard(None)
        terminal_failure_path_pair_ids = {
            path_pair_id
            for generation, path_pair_id in self.__failed_pairs
            if self.__active_generation.get(path_pair_id) == generation
            and path_pair_id in published_incomplete
        }.difference(self.__recoverable_incomplete_pairs)
        aggregate_full_snapshot_path_pair_ids = completed.intersection(full_snapshot_completed)
        aggregate_is_full_snapshot = bool(completed) and \
            not published_incomplete and not failed and \
            aggregate_full_snapshot_path_pair_ids == completed
        if root_shape_trace is not None:
            root_shape_trace["committed_root_count"] = sum(
                len(files) for files in self.__committed_by_pair.values()
            )
            root_shape_trace["visible_root_count"] = len(visible)
            self.__last_root_shape_trace = root_shape_trace
        result = ScannerResult(
            latest.timestamp,
            list(visible.values()),
            malformed_status_only_file_ids=sorted(set(malformed)),
            managed_extract_file_ids=sorted(set(managed)),
            scanned_path_pair_ids=completed,
            # A multi-pair scan may complete healthy pairs while another pair
            # fails.  Publish the healthy incremental view and reserve the
            # failed flag for an all-unknown update so callers do not discard
            # unrelated progress.
            failed=failed and not completed,
            # Retain retry evidence through ordinary later progress until a
            # full completion or terminal failure resolves that same pair.
            recoverable_failure_path_pair_ids=(
                self.__recoverable_incomplete_pairs.intersection(published_incomplete)
            ),
            terminal_failure_path_pair_ids=terminal_failure_path_pair_ids,
            error_message=error_message,
            generation=newest_generation,
            # The aggregate is the result consumed by ModelUpdater's
            # authority-token recorder. Preserve the process session fence
            # across aggregation so a real scoped scan can be acknowledged.
            session_token=self.__session_token,
            # Legacy snapshots are aggregated internally but must retain
            # their source publication mode so a normal full scan cannot
            # permanently opt the controller into progressive joint mode.
            is_progress=had_progress_event,
            completed_path_pair_ids=completed,
            unknown_path_pair_ids=published_incomplete,
            is_scan_final=bool(completed) and not published_incomplete and not failed,
            is_full_snapshot=aggregate_is_full_snapshot,
            full_snapshot_path_pair_ids=(
                aggregate_full_snapshot_path_pair_ids if aggregate_is_full_snapshot else set()
            ),
            is_targeted_scan=any(
                bool(getattr(event, "is_targeted_scan", False)) for event in accepted
            ),
        )
        result.failure_origin = (failure_origin_candidates[0][2]
                                 if len(failure_origin_candidates) == 1 and
                                 self.__active_generation.get(failure_origin_candidates[0][0]) ==
                                 failure_origin_candidates[0][1] and
                                 (terminal_failure_path_pair_ids.union(
                                     self.__recoverable_incomplete_pairs.intersection(published_incomplete)
                                 ) == {failure_origin_candidates[0][0]}) else None)
        # Keep a bounded current-drain diagnostic view separate from the
        # accumulator's authoritative root map and its admission rules.
        result.diagnostic_root_scan_outcomes_by_pair = diagnostic_root_outcomes
        result.diagnostic_root_scan_outcomes_omitted_by_pair = diagnostic_root_outcomes_omitted
        # ``generation`` is an aggregate display value for compatibility,
        # but a mixed drain may complete pairs from different generations.
        # Keep the exact authority token for each completed pair on this
        # runtime result so Queue fencing cannot advance an untouched pair.
        result._scan_authority_tokens_by_pair = {
            pair_id: (self.__session_token, generation)
            for pair_id in completed
            for generation in (self.__active_generation.get(pair_id),)
            if isinstance(self.__session_token, str) and type(generation) is int
        }
        # ``failed`` and ``generation`` describe the whole drain.  Keep the
        # exact current failed generation for each pair alongside that
        # aggregate so a newer incomplete event for one pair cannot make an
        # older failure look fresh to Queue.  __failed_pairs is already
        # session-scoped and drops failures when that pair advances.
        result._scan_failure_tokens_by_pair = {
            path_pair_id: (self.__session_token, generation)
            for generation, path_pair_id in self.__failed_pairs
            if path_pair_id in published_incomplete
            and self.__active_generation.get(path_pair_id) == generation
            and isinstance(self.__session_token, str)
            and type(generation) is int and 0 <= generation <= 2**63 - 1
        }
        result._failed_local_namespaces = {
            pair_id: proof for pair_id, proof in failed_local_namespaces.items()
            if pair_id in self.__recoverable_incomplete_pairs
        }
        return result

    def snapshot(self) -> dict[tuple[Optional[str], str], SystemFile]:
        return self.snapshot_for_pairs(None)

    def snapshot_for_pairs(
            self, pair_ids: Optional[set[Optional[str]]],
    ) -> dict[tuple[Optional[str], str], SystemFile]:
        visible: dict[tuple[Optional[str], str], SystemFile] = {
            (pair_id, name): file
            for pair_id, files in self.__committed_by_pair.items()
            if pair_ids is None or pair_id in pair_ids
            for name, file in files.items()
        }
        for generation, pair_maps in self.__working.items():
            for pair_id, files in pair_maps.items():
                if pair_ids is not None and pair_id not in pair_ids:
                    continue
                if self.__active_generation.get(pair_id) != generation:
                    continue
                if (generation, pair_id) in self.__failed_pairs:
                    continue
                for name, file in files.items():
                    visible[(pair_id, name)] = file
        return visible

    def authority(self) -> dict[tuple[Optional[str], str], Optional[SystemFile]]:
        return self.authority_for_pairs(None)

    def authority_for_pairs(
            self, pair_ids: Optional[set[Optional[str]]],
    ) -> dict[tuple[Optional[str], str], Optional[SystemFile]]:
        return {
            (pair_id, name): file
            for pair_id, files in self.__authoritative_by_pair.items()
            if pair_ids is None or pair_id in pair_ids
            for name, file in files.items()
        }

    def current_root_scan_sources(self, *, max_outcomes=None):
        """Return current-session accepted roots, or unknown if bounded work is exhausted."""
        if not isinstance(self.__session_token, str):
            return {}
        sources: dict[str, tuple[SystemFile, str, int]] = {}
        if max_outcomes is not None and len(self.__root_scan_outcomes_by_pair) > max_outcomes:
            return None
        outcome_count = 0
        for pair_id, (generation, outcomes) in self.__root_scan_outcomes_by_pair.items():
            outcome_count += len(outcomes)
            if max_outcomes is not None and outcome_count > max_outcomes:
                return None
            if self.__active_generation.get(pair_id) != generation:
                continue
            authoritative_roots = self.__authoritative_by_pair.get(pair_id, {})
            for root_name, outcome_and_start in outcomes.items():
                invalidations = self.__move_invalidations_by_root.get((pair_id, root_name), {})
                if any(status == "confirmed_delete" for _, status, _ in invalidations.values()):
                    continue
                current_root = authoritative_roots.get(root_name)
                if outcome_and_start[0] == (True, True) and isinstance(current_root, SystemFile):
                    sources[ModelFile.build_file_id(root_name, pair_id)] = (
                        current_root, self.__session_token, generation,
                    )
        return sources

    def current_regular_root_observation(
            self, pair_id: Optional[str], root_name: str, session: object, generation: object,
    ) -> Optional[tuple[SystemFile, datetime]]:
        """Return only a current, unfenced observation bound to its admitted object."""
        key = (pair_id, root_name)
        proof = self.__regular_root_observations.get(key)
        if not isinstance(proof, tuple) or len(proof) != 4 or \
                not isinstance(session, str) or not session or type(generation) is not int or \
                session != self.__session_token or generation != self.__active_generation.get(pair_id) or \
                proof[1] != session or proof[2] != generation or self.__move_invalidations_by_root.get(key):
            return None
        root, _, _, started_at = proof
        if not isinstance(root, SystemFile) or root.is_dir or root.name != root_name or \
                root.path_pair_id != pair_id or not isinstance(started_at, datetime) or \
                self.__authoritative_by_pair.get(pair_id, {}).get(root_name) is not root:
            return None
        return root, started_at

    def current_root_scan_source_started_at(
            self, path_pair_id: Optional[str], root_name: str,
            expected_session: str, expected_generation: int,
    ) -> Optional[datetime]:
        """Return timing only for the exact current accepted root outcome."""
        if not isinstance(root_name, str) or not root_name or \
                not isinstance(expected_session, str) or not expected_session or \
                type(expected_generation) is not int or expected_generation < 0 or \
                expected_session != self.__session_token or \
                self.__active_generation.get(path_pair_id) != expected_generation:
            return None
        evidence = self.__root_scan_outcomes_by_pair.get(path_pair_id)
        if evidence is None or evidence[0] != expected_generation:
            return None
        outcome_and_start = evidence[1].get(root_name)
        if not isinstance(outcome_and_start, tuple) or len(outcome_and_start) != 2 or \
                outcome_and_start[0] != (True, True):
            return None
        if any(status == "confirmed_delete" for _, status, _ in
               self.__move_invalidations_by_root.get((path_pair_id, root_name), {}).values()):
            return None
        current_root = self.__authoritative_by_pair.get(path_pair_id, {}).get(root_name)
        started_at = outcome_and_start[1]
        return started_at if isinstance(current_root, SystemFile) and isinstance(started_at, datetime) else None

    def current_root_scan_source_with_started_at(
            self, path_pair_id: Optional[str], root_name: str,
            expected_session: str, expected_generation: int,
    ) -> Optional[tuple[SystemFile, datetime]]:
        """Read one accepted root and its true start without an inventory walk."""
        started_at = self.current_root_scan_source_started_at(
            path_pair_id, root_name, expected_session, expected_generation,
        )
        if started_at is None:
            return None
        root = self.__authoritative_by_pair.get(path_pair_id, {}).get(root_name)
        return (root, started_at) if isinstance(root, SystemFile) else None

    @staticmethod
    def __record_current_root_scan_source_gate(
            diagnostic: dict[str, object], gate: str, *,
            active_generation: object = None, outcome_generation: object = None,
            root_final_complete: object = None, root_staging_complete: object = None,
            confirmed_delete_generation: object = None,
            source_root_present: object = None, source_root_matches: object = None,
    ) -> None:
        def bounded_generation(value: object) -> Optional[int]:
            return value if type(value) is int and 0 <= value <= 2**63 - 1 else None

        try:
            diagnostic["root_proof_gate"] = {
                "gate": gate,
                "active_generation": bounded_generation(active_generation),
                "outcome_generation": bounded_generation(outcome_generation),
                "root_final_complete": root_final_complete if type(root_final_complete) is bool else None,
                "root_staging_complete": root_staging_complete if type(root_staging_complete) is bool else None,
                "confirmed_delete_generation": bounded_generation(confirmed_delete_generation),
                "source_root_present": source_root_present if type(source_root_present) is bool else None,
                "source_root_matches": source_root_matches if type(source_root_matches) is bool else None,
            }
        except Exception:
            # Optional observation cannot change source authority.
            pass

    def current_root_scan_source_with_proof(
            self, path_pair_id: Optional[str], root_name: str,
    ) -> Optional[tuple[SystemFile, str, int]]:
        """Return one accepted root's exact source and pair-scoped proof token."""
        return self.__current_root_scan_source_with_proof(path_pair_id, root_name, None)

    def current_root_scan_source_with_proof_diagnostic(
            self, path_pair_id: Optional[str], root_name: str,
    ) -> tuple[Optional[tuple[SystemFile, str, int]], dict[str, object]]:
        """Return the same O(1) proof read plus bounded rejection facts."""
        diagnostic: dict[str, object] = {}
        source = self.__current_root_scan_source_with_proof(path_pair_id, root_name, diagnostic)
        try:
            gate_facts = diagnostic.get("root_proof_gate")
            if isinstance(gate_facts, dict) and (
                    gate_facts.get("source_root_present") is None
                    or gate_facts.get("source_root_matches") is None):
                root = self.__authoritative_by_pair.get(path_pair_id, {}).get(root_name)
                present = root is not None
                matches = isinstance(root, SystemFile) and root.is_dir and root.name == root_name and \
                    root.path_pair_id == path_pair_id
                gate_facts["source_root_present"] = present
                gate_facts["source_root_matches"] = matches
        except Exception:
            # Optional source-shape observation cannot change the proof result.
            pass
        return source, diagnostic

    def __current_root_scan_source_with_proof(
            self, path_pair_id: Optional[str], root_name: str,
            diagnostic: Optional[dict[str, object]],
    ) -> Optional[tuple[SystemFile, str, int]]:
        if not isinstance(root_name, str) or not root_name:
            if diagnostic is not None:
                self.__record_current_root_scan_source_gate(diagnostic, "invalid_root")
            return None
        generation = self.__active_generation.get(path_pair_id)
        if type(generation) is not int or generation < 0:
            if diagnostic is not None:
                self.__record_current_root_scan_source_gate(diagnostic, "no_active_generation")
            return None
        evidence = self.__root_scan_outcomes_by_pair.get(path_pair_id)
        if evidence is None:
            if diagnostic is not None:
                self.__record_current_root_scan_source_gate(
                    diagnostic, "no_current_outcome", active_generation=generation,
                )
            return None
        if evidence[0] != generation:
            if diagnostic is not None:
                self.__record_current_root_scan_source_gate(
                    diagnostic, "outcome_generation_mismatch", active_generation=generation,
                    outcome_generation=evidence[0],
                )
            return None
        outcome_and_start = evidence[1].get(root_name)
        if outcome_and_start is None:
            if diagnostic is not None:
                self.__record_current_root_scan_source_gate(
                    diagnostic, "root_outcome_missing", active_generation=generation,
                    outcome_generation=evidence[0],
                )
            return None
        if not isinstance(outcome_and_start, tuple) or len(outcome_and_start) != 2:
            if diagnostic is not None:
                self.__record_current_root_scan_source_gate(
                    diagnostic, "root_outcome_invalid", active_generation=generation,
                    outcome_generation=evidence[0],
                )
            return None
        final_complete = None
        staging_complete = None
        if diagnostic is not None:
            root_outcome = outcome_and_start[0]
            if isinstance(root_outcome, tuple) and len(root_outcome) == 2:
                final_complete = root_outcome[0] if type(root_outcome[0]) is bool else None
                staging_complete = root_outcome[1] if type(root_outcome[1]) is bool else None
        else:
            root_outcome = outcome_and_start[0]
        if root_outcome != (True, True):
            if diagnostic is not None:
                self.__record_current_root_scan_source_gate(
                    diagnostic, "root_incomplete", active_generation=generation,
                    outcome_generation=evidence[0], root_final_complete=final_complete,
                    root_staging_complete=staging_complete,
                )
            return None
        if diagnostic is None:
            confirmed_delete = any(status == "confirmed_delete" for _, status, _ in
                                   self.__move_invalidations_by_root.get((path_pair_id, root_name), {}).values())
            delete_generation = None
        else:
            delete_generation = None
            confirmed_delete = False
            for captured_generation, status, _ in self.__move_invalidations_by_root.get(
                    (path_pair_id, root_name), {}).values():
                if status == "confirmed_delete":
                    confirmed_delete = True
                    delete_generation = captured_generation
                    break
        if confirmed_delete:
            if diagnostic is not None:
                self.__record_current_root_scan_source_gate(
                    diagnostic, "confirmed_delete", active_generation=generation,
                    outcome_generation=evidence[0], root_final_complete=final_complete,
                    root_staging_complete=staging_complete,
                    confirmed_delete_generation=delete_generation,
                )
            return None
        root = self.__authoritative_by_pair.get(path_pair_id, {}).get(root_name)
        if root is None:
            if diagnostic is not None:
                self.__record_current_root_scan_source_gate(
                    diagnostic, "source_absent", active_generation=generation,
                    outcome_generation=evidence[0], root_final_complete=final_complete,
                    root_staging_complete=staging_complete,
                        source_root_present=False, source_root_matches=False,
                )
            return None
        source_matches = isinstance(root, SystemFile) and root.is_dir and root.name == root_name and \
            root.path_pair_id == path_pair_id
        if not source_matches:
            if diagnostic is not None:
                self.__record_current_root_scan_source_gate(
                    diagnostic, "source_shape", active_generation=generation,
                    outcome_generation=evidence[0], root_final_complete=final_complete,
                    root_staging_complete=staging_complete,
                    source_root_present=True, source_root_matches=False,
                )
            return None
        if diagnostic is not None:
            self.__record_current_root_scan_source_gate(
                diagnostic, "accepted", active_generation=generation,
                outcome_generation=evidence[0], root_final_complete=final_complete,
                root_staging_complete=staging_complete, source_root_present=True,
                source_root_matches=True,
            )
        return root, self.__session_token, generation

    def current_root_scan_proofs(self) -> dict[str, tuple[str, int]]:
        """Return proof tokens only for roots with accepted current source data."""
        return {
            file_id: (session_token, generation)
            for file_id, (root, session_token, generation) in self.current_root_scan_sources().items()
            if root.is_dir
        }

    def incomplete_pairs(self) -> set[Optional[str]]:
        return set(self.__incomplete_pairs)

    def completed_pair_token(self, pair_id) -> Optional[tuple[str, int]]:
        generation = self.__active_generation.get(pair_id)
        if (isinstance(self.__session_token, str) and type(generation) is int and generation >= 0
                and pair_id in self.__completed_pairs and pair_id not in self.incomplete_pairs()):
            return self.__session_token, generation
        return None

    def completed_pairs(self) -> set[Optional[str]]:
        return set(self.__completed_pairs)

    def final_comparison_proven_pairs(self) -> set[Optional[str]]:
        """Return final pairs compared against prior accumulator authority."""
        return set(self.__last_final_comparison_proven_pairs)

    def has_session_progressive_evidence(self) -> bool:
        """Return whether this session supplied non-empty scan evidence."""
        return self.__session_has_progressive_evidence

    def touched_keys(self) -> set[tuple[Optional[str], str]]:
        """Return only root identities changed by the most recent drain."""
        return set(self.__last_touched_keys)

    def accepted_root_fingerprints(self) -> dict[Optional[str], dict[str, str]]:
        """Return only digests derived from accepted full-snapshot roots."""
        return {
            pair_id: dict(fingerprints)
            for pair_id, fingerprints in self.__committed_root_fingerprints.items()
            if pair_id in self.__committed_pairs
        }

    def lifecycle_trace_counts(self) -> dict[str, int]:
        """Return bounded aggregate state for opt-in lifecycle diagnostics."""
        return {
            "accumulator_working_root_count": sum(
                len(files) for pair_maps in self.__working.values() for files in pair_maps.values()
            ),
            "accumulator_committed_root_count": sum(
                len(files) for files in self.__committed_by_pair.values()
            ),
            "accumulator_authoritative_root_count": sum(
                len(files) for files in self.__authoritative_by_pair.values()
            ),
            "accumulator_touched_root_count": len(self.__last_touched_keys),
        }

    def lifecycle_trace_transition_token(self) -> tuple[object, ...]:
        """Compare authority transitions locally without exporting identities."""
        return (
            frozenset(self.__active_generation.items()),
            frozenset(self.__completed_pairs),
            frozenset(self.__incomplete_pairs),
            frozenset(self.__recoverable_incomplete_pairs),
            frozenset(self.__failed_pairs),
        )


class _JointProgressiveReconciler:
    """Gate new roots until local and remote evidence agree for that root."""

    def __init__(self) -> None:
        # This is the reconciler's sole published scan authority.  Keep it by
        # pair so a completed pair can replace its own roots without walking
        # every unrelated completed pair.
        self.__published_by_pair: dict[
            Optional[str], dict[str, tuple[Optional[SystemFile], Optional[SystemFile]]]
        ] = {}

    def __reconcile(
        self,
        local_snapshot: dict[tuple[Optional[str], str], SystemFile],
        local_authority: dict[tuple[Optional[str], str], Optional[SystemFile]],
        local_incomplete: set[Optional[str]],
        local_completed: set[Optional[str]],
        remote_snapshot: dict[tuple[Optional[str], str], SystemFile],
        remote_authority: dict[tuple[Optional[str], str], Optional[SystemFile]],
        remote_incomplete: set[Optional[str]],
        remote_completed: set[Optional[str]],
        enabled_pair_ids: set[Optional[str]],
        remote_excluded_keys: Optional[set[tuple[Optional[str], str]]] = None,
        candidate_keys: Optional[set[tuple[Optional[str], str]]] = None,
    ) -> tuple[list[SystemFile], list[SystemFile], set[Optional[str]]]:
        remote_excluded_keys = remote_excluded_keys or set()
        if candidate_keys is None:
            keys = {
                (pair_id, name)
                for pair_id, files in self.__published_by_pair.items()
                for name in files
            }
            keys.update(local_snapshot)
            keys.update(remote_snapshot)
            keys.update(local_authority)
            keys.update(remote_authority)
        else:
            keys = set(candidate_keys)
        for pair_id, name in keys:
            if pair_id not in enabled_pair_ids:
                continue
            if (pair_id, name) in remote_excluded_keys:
                local_file = local_authority.get((pair_id, name), local_snapshot.get((pair_id, name)))
                if local_file is None:
                    self.__published_by_pair.get(pair_id, {}).pop(name, None)
                else:
                    self.__published_by_pair.setdefault(pair_id, {})[name] = (local_file, None)
                continue
            local_known = (pair_id, name) in local_authority or pair_id in local_completed
            remote_known = (pair_id, name) in remote_authority or pair_id in remote_completed
            if not local_known or not remote_known:
                if local_known and not remote_known:
                    # A fresh local authority can advance the local half of an
                    # already-published root while its remote peer is unknown.
                    # Never create a root here, and keep the last remote half.
                    key = (pair_id, name)
                    local_file = local_authority.get(key)
                    published = self.__published_by_pair.get(pair_id, {}).get(name)
                    if local_file is not None and published is not None:
                        self.__published_by_pair[pair_id][name] = (local_file, published[1])
                continue
            local_file = local_authority.get((pair_id, name))
            remote_file = remote_authority.get((pair_id, name))
            if local_file is None and remote_file is None:
                self.__published_by_pair.get(pair_id, {}).pop(name, None)
            else:
                self.__published_by_pair.setdefault(pair_id, {})[name] = (local_file, remote_file)

        local_files: list[SystemFile] = []
        remote_files: list[SystemFile] = []
        output_keys = keys if candidate_keys is None else set(candidate_keys)
        for pair_id, name in output_keys:
            if pair_id not in enabled_pair_ids:
                continue
            published = self.__published_by_pair.get(pair_id, {}).get(name)
            if published is None:
                continue
            local_file, remote_file = published
            if local_file is not None:
                local_files.append(local_file)
            if remote_file is not None:
                remote_files.append(remote_file)
        unknown_local_pairs = set(local_incomplete) | set(remote_incomplete)
        unknown_local_pairs.update(enabled_pair_ids - set(local_completed))
        unknown_local_pairs.update(enabled_pair_ids - set(remote_completed))
        return local_files, remote_files, unknown_local_pairs

    def prune_confirmed_local_deletion(
            self, path_pair_id: Optional[str], root_name: str,
            relative_path_segments: tuple[str, ...],
    ) -> None:
        """Prune one confirmed local deletion without changing remote authority."""
        pair_roots = self.__published_by_pair.get(path_pair_id)
        published = pair_roots.get(root_name) if pair_roots is not None else None
        if published is None:
            return
        local_file, remote_file = published
        if local_file is None:
            return
        updated_local = ModelBuilder.prune_confirmed_local_deletion(
            local_file, relative_path_segments,
        )
        if updated_local is None and remote_file is None:
            pair_roots.pop(root_name, None)
            if not pair_roots:
                self.__published_by_pair.pop(path_pair_id, None)
            return
        pair_roots[root_name] = (updated_local, remote_file)

    def reconcile(
        self,
        local_snapshot: dict[tuple[Optional[str], str], SystemFile],
        local_authority: dict[tuple[Optional[str], str], Optional[SystemFile]],
        local_incomplete: set[Optional[str]],
        local_completed: set[Optional[str]],
        remote_snapshot: dict[tuple[Optional[str], str], SystemFile],
        remote_authority: dict[tuple[Optional[str], str], Optional[SystemFile]],
        remote_incomplete: set[Optional[str]],
        remote_completed: set[Optional[str]],
        enabled_pair_ids: set[Optional[str]],
        remote_excluded_keys: Optional[set[tuple[Optional[str], str]]] = None,
    ) -> tuple[list[SystemFile], list[SystemFile], set[Optional[str]]]:
        return self.__reconcile(
            local_snapshot, local_authority, local_incomplete, local_completed,
            remote_snapshot, remote_authority, remote_incomplete, remote_completed,
            enabled_pair_ids, remote_excluded_keys,
        )

    def reconcile_delta(
        self,
        local_snapshot: dict[tuple[Optional[str], str], SystemFile],
        local_authority: dict[tuple[Optional[str], str], Optional[SystemFile]],
        local_incomplete: set[Optional[str]],
        local_completed: set[Optional[str]],
        remote_snapshot: dict[tuple[Optional[str], str], SystemFile],
        remote_authority: dict[tuple[Optional[str], str], Optional[SystemFile]],
        remote_incomplete: set[Optional[str]],
        remote_completed: set[Optional[str]],
        enabled_pair_ids: set[Optional[str]],
        candidate_keys: set[tuple[Optional[str], str]],
        remote_excluded_keys: Optional[set[tuple[Optional[str], str]]] = None,
    ) -> tuple[list[SystemFile], list[SystemFile], set[Optional[str]]]:
        """Reconcile and materialize only roots touched by the current drain."""
        return self.__reconcile(
            local_snapshot, local_authority, local_incomplete, local_completed,
            remote_snapshot, remote_authority, remote_incomplete, remote_completed,
            enabled_pair_ids, remote_excluded_keys, candidate_keys,
        )

    def reconcile_pairs(
        self,
        local_snapshot: dict[tuple[Optional[str], str], SystemFile],
        local_authority: dict[tuple[Optional[str], str], Optional[SystemFile]],
        local_incomplete: set[Optional[str]],
        local_completed: set[Optional[str]],
        remote_snapshot: dict[tuple[Optional[str], str], SystemFile],
        remote_authority: dict[tuple[Optional[str], str], Optional[SystemFile]],
        remote_incomplete: set[Optional[str]],
        remote_completed: set[Optional[str]],
        enabled_pair_ids: set[Optional[str]],
        pair_ids: set[Optional[str]],
        remote_excluded_keys: Optional[set[tuple[Optional[str], str]]] = None,
    ) -> tuple[list[SystemFile], list[SystemFile], set[Optional[str]]]:
        """Reconcile selected authoritative pair buckets without global lookup."""
        candidate_keys = {
            (pair_id, name)
            for pair_id in pair_ids
            for name in self.__published_by_pair.get(pair_id, {})
        }
        candidate_keys.update(local_snapshot)
        candidate_keys.update(local_authority)
        candidate_keys.update(remote_snapshot)
        candidate_keys.update(remote_authority)
        return self.reconcile_delta(
            local_snapshot, local_authority, local_incomplete, local_completed,
            remote_snapshot, remote_authority, remote_incomplete, remote_completed,
            enabled_pair_ids, candidate_keys, remote_excluded_keys,
        )


def _filter_progressive_remote_state(
    snapshot: dict[tuple[Optional[str], str], SystemFile],
    authority: dict[tuple[Optional[str], str], Optional[SystemFile]],
    exclude_patterns: str,
) -> tuple[
    dict[tuple[Optional[str], str], SystemFile],
    dict[tuple[Optional[str], str], Optional[SystemFile]],
    set[tuple[Optional[str], str]],
]:
    """Apply legacy remote exclusions to progressive root evidence."""
    if not exclude_patterns:
        return dict(snapshot), dict(authority), set()

    filtered_snapshot: dict[tuple[Optional[str], str], SystemFile] = {}
    filtered_authority: dict[tuple[Optional[str], str], Optional[SystemFile]] = {}
    excluded_keys: set[tuple[Optional[str], str]] = set()
    keys = set(snapshot) | set(authority)
    for key in keys:
        raw_file = snapshot.get(key)
        authority_present = key in authority
        authority_file = authority.get(key)
        candidate = raw_file if raw_file is not None else authority_file
        filtered_file = None
        if candidate is not None:
            filtered = filter_excluded_files([candidate], exclude_patterns)
            filtered_file = filtered[0] if filtered else None
            if filtered_file is None and raw_file is not None:
                excluded_keys.add(key)
        if raw_file is not None and filtered_file is not None:
            filtered_snapshot[key] = filtered_file
        if authority_present:
            if authority_file is None:
                filtered_authority[key] = None
            elif filtered_file is not None:
                filtered_authority[key] = filtered_file
            elif raw_file is None:
                # A non-null authority entry without a snapshot is still
                # authoritative; retain its exclusion semantics.
                excluded_keys.add(key)
    return filtered_snapshot, filtered_authority, excluded_keys


def _remote_reconciliation_established(
    latest_remote_scan: Optional[ScannerResult],
    scan_final_relevant: bool,
) -> bool:
    """Gate remote lifecycle operations on a result-bearing final tick."""
    return latest_remote_scan is not None and scan_final_relevant


def _lifecycle_scanned_path_pair_ids(
    remote_scan: ScannerResult, enabled_path_pair_ids: set[str],
) -> set[str | None]:
    """Limit lifecycle pruning to roots the arriving scan actually covered."""
    if bool(getattr(remote_scan, "is_progress", False)):
        return set(getattr(remote_scan, "completed_path_pair_ids", set()))
    if bool(getattr(remote_scan, "is_targeted_scan", False)):
        raw_ids = getattr(remote_scan, "scanned_path_pair_ids", set())
        return set(raw_ids) if isinstance(raw_ids, set) else set()
    return set(enabled_path_pair_ids) if enabled_path_pair_ids else {None}


def _lifecycle_scan_details(
        events: Sequence[ScannerResult], accumulator: _ProgressiveScanAccumulator,
        handoff_file_ids: set[str],
) -> dict[str, object]:
    """Build the fixed, non-identifying lifecycle breadcrumb payload."""
    files = [file for event in events for file in getattr(event, "files", ())]
    event_generations = [
        int(getattr(event, "generation", 0)) for event in events
        if isinstance(getattr(event, "generation", None), int)
    ]
    file_keys = [
        (getattr(file, "path_pair_id", None), getattr(file, "name", None))
        for file in files
    ]
    distinct_file_keys = set(file_keys)
    event_pair_ids = set().union(*(
        set(getattr(event, "scanned_path_pair_ids", set()) or set()) for event in events
    ))
    handoff_root_present = any(
        ModelFile.build_file_id(file.name, getattr(file, "path_pair_id", None)) in handoff_file_ids
        for file in files
    )
    pair_ids = lambda attribute: set().union(*(
        set(getattr(event, attribute, set()) or set()) for event in events
    ))
    details: dict[str, object] = {
        "event_count": len(events),
        "full_event_count": sum(bool(getattr(event, "is_full_snapshot", False)) for event in events),
        "distinct_generation_count": len(set(event_generations)),
        "min_generation": min(event_generations, default=0),
        "max_generation": max(event_generations, default=0),
        "input_top_level_file_count": len(files),
        "distinct_pair_name_count": len(distinct_file_keys),
        "duplicate_pair_name_count": len(file_keys) - len(distinct_file_keys),
        "pair_id_mismatch_count": sum(
            pair_id not in event_pair_ids for pair_id, _ in file_keys
        ),
        "targeted": any(bool(getattr(event, "is_targeted_scan", False)) for event in events),
        "generation": max(event_generations, default=0),
        "final": any(bool(getattr(event, "is_scan_final", True)) for event in events),
        "full": any(bool(getattr(event, "is_full_snapshot", False)) for event in events),
        "progress": any(bool(getattr(event, "is_progress", False)) for event in events),
        "failed": any(bool(getattr(event, "failed", False)) for event in events),
        "scanned_pair_count": len(pair_ids("scanned_path_pair_ids")),
        "completed_pair_count": len(pair_ids("completed_path_pair_ids")),
        "unknown_pair_count": len(pair_ids("unknown_path_pair_ids")),
        "root_count": sum(len(getattr(event, "root_names", ()) or ()) for event in events),
        "file_count": len(files),
        "handoff_root_present": handoff_root_present,
        "fence": "none",
        "monotonic_ms": int(time.monotonic_ns() / 1_000_000),
    }
    details.update(accumulator.lifecycle_trace_counts())
    return details


def _lifecycle_scan_transition_is_meaningful(
        events: Sequence[ScannerResult], before: dict[str, object], after: dict[str, object],
        session_changed: bool, authority_state_changed: bool,
) -> bool:
    """Keep the bounded trace focused on authority-changing scan transitions."""
    if session_changed or authority_state_changed:
        return True
    if bool(after.get("handoff_root_present", False)) and not bool(before.get("handoff_root_present", False)):
        return True
    return any(
        before.get(key) != after.get(key)
        for key in (
            "accumulator_working_root_count", "accumulator_committed_root_count",
            "accumulator_authoritative_root_count", "accumulator_touched_root_count",
        )
    )


def _record_lifecycle_scan_breadcrumb(
        controller: "Controller", side: str, session_token: object,
        message: str, details: dict[str, object],
) -> None:
    """Record a gated aggregate only; diagnostics cannot affect scan intake."""
    breadcrumb_trace = getattr(getattr(controller, "_Controller__context", None), "breadcrumb_trace", None)
    if breadcrumb_trace is None:
        return
    try:
        if not _breadcrumb_effectively_enabled(breadcrumb_trace, "scan.lifecycle", "info"):
            return
        breadcrumb_trace.record(
            "model_updater",
            message,
            {"scanner_side": side, "session_digest": trace_session_digest(session_token), **details},
            stage="scan_accumulator",
            event_type="diagnostic",
            category="scan.lifecycle",
            level="info",
            corr_id="{}:{}".format(side, trace_session_digest(session_token)),
            trace_scope="flow",
        )
    except Exception:
        logger = getattr(controller, "logger", None)
        if logger is not None:
            logger.debug("Ignoring lifecycle scan breadcrumb failure", exc_info=True)


def _retire_failed_local_scan_absences(
        controller: "Controller", scan: Optional[ScannerResult],
        builder: ModelBuilder, reconciler: _JointProgressiveReconciler,
) -> None:
    namespaces = getattr(scan, "_failed_local_namespaces", None)
    if scan is None or not namespaces or not isinstance(builder, ModelBuilder):
        return
    process = controller._Controller__local_scan_process
    accumulator = controller._Controller__progressive_local_scan_state
    if not isinstance(process, ScannerProcess) or not isinstance(accumulator, _ProgressiveScanAccumulator):
        return

    roots = builder.local_source_roots_snapshot()
    roots_by_pair: dict[Optional[str], list[SystemFile]] = {}
    for root in roots:
        if root.path_pair_id in namespaces:
            roots_by_pair.setdefault(root.path_pair_id, []).append(root)
    candidates: dict[Optional[str], set[tuple[Optional[str], str]]] = {}
    for pair_id, (_, namespace) in namespaces.items():
        protected = controller._partial_local_scan_protected_roots(pair_id)
        if protected is None:
            continue
        protected_names = {os.path.normcase(name) for name in protected}
        for root in roots_by_pair.get(pair_id, ()):
            if not root.name or root.name in (".", "..") or "/" in root.name or "\\" in root.name or \
                    accumulator.has_root_move_invalidation(pair_id, root.name):
                continue
            name = os.path.normcase(root.name)
            temporary_name = name + os.path.normcase(Constants.LFTP_TEMP_FILE_SUFFIX)
            if name in protected_names or any(candidate in namespace for candidate in (
                name, temporary_name, name + ".lftp-pget-status", temporary_name + ".lftp-pget-status",
            )):
                continue
            candidates.setdefault(pair_id, set()).add((pair_id, root.name))

    retired: set[tuple[Optional[str], str]] = set()
    if candidates:
        # update() holds work-state ownership and has already captured the
        # command/transfer fences. Bind the scanner floor through source
        # adoption so a newly admitted generation cannot overtake the proof.
        with process.root_scan_admission_lock:
            for pair_id, pair_candidates in candidates.items():
                generation, _ = namespaces[pair_id]
                authority = process.root_scan_authority_snapshot(pair_id)
                if authority is not None and authority[0] == scan.session_token and authority[2] == generation:
                    retired.update(pair_candidates)
            if retired:
                builder.set_local_files([root for root in roots if (root.path_pair_id, root.name) not in retired])
                for pair_id, root_name in retired:
                    accumulator.prune_confirmed_local_deletion(pair_id, root_name, ())
                    reconciler.prune_confirmed_local_deletion(pair_id, root_name, ())
    _record_lifecycle_scan_breadcrumb(controller, "local", scan.session_token, "failed_local_namespace_reconciled", {
        "pair_count": len(namespaces), "retired_root_count": len(retired),
    })


_SCAN_MARKER_TRACE_CATEGORY = "scan.result"
_SCAN_MARKER_TRACE_SCHEMA = "scan_unchanged_root_marker.v1"
_SCAN_MARKER_TRACE_COUNT_LIMIT = 4096


def _bounded_scan_marker_count(value: object) -> int:
    if type(value) is not int:
        return 0
    return max(0, min(value, _SCAN_MARKER_TRACE_COUNT_LIMIT))


def _record_scan_marker_breadcrumb(
        controller: "Controller", side: str, details: dict[str, object],
) -> None:
    """Record aggregate unchanged-root marker provenance after the hot gate."""
    if not _controller_breadcrumb_effectively_enabled(
            controller, _SCAN_MARKER_TRACE_CATEGORY, "info",
    ):
        return
    recorder = getattr(controller, "_Controller__record_breadcrumb", None)
    if not callable(recorder):
        return
    try:
        accumulator_digest = details.get("accumulator_session_digest", "unknown")
        incoming_digest = details.get("incoming_session_digest", "unknown")
        correlation = opaque_trace_correlation(
            "scan_marker|{}|{}|{}".format(side, accumulator_digest, incoming_digest),
        )
        recorder(
            stage="scan",
            message="scan_unchanged_root_marker",
            details={"scanner_side": side, **details},
            event_type="diagnostic",
            category=_SCAN_MARKER_TRACE_CATEGORY,
            level="info",
            corr_id=correlation,
            flow_id=correlation,
            trace_scope="flow",
        )
    except Exception:
        logger = getattr(controller, "logger", None)
        if logger is not None:
            try:
                logger.debug("Ignoring unchanged-root marker breadcrumb failure", exc_info=True)
            except Exception:
                pass


def _current_scan_session_token(controller: "Controller", side: str) -> Optional[str]:
    """Read the current process identity without creating scan work."""
    process = getattr(controller, "_Controller__{}_scan_process".format(side), None)
    session_token = getattr(process, "session_token", None)
    return session_token if isinstance(session_token, str) and session_token else None


def _ensure_progressive_scan_state(
        controller: "Controller", side: str, eager: bool = False, bind_current_session: bool = True,
) -> _ProgressiveScanAccumulator:
    """Own one progressive accumulator before either scan intake or a move fence."""
    state_name = "_Controller__progressive_{}_scan_state".format(side)
    accumulator = getattr(controller, state_name, None)
    if not isinstance(accumulator, _ProgressiveScanAccumulator):
        accumulator = _ProgressiveScanAccumulator()
        setattr(controller, state_name, accumulator)
        setattr(controller, "_Controller__progressive_{}_scan_state_eager".format(side), eager)
    updater = getattr(controller, "_Controller__updater", None)
    if side == "local" and isinstance(updater, ModelUpdater):
        def record_fence_diagnostic(pair_id, root_name, details):
            payload = dict(details)
            message = payload.pop("message", "confirmed_delete_fence_disposition")
            file_id = ModelFile.build_file_id(root_name, pair_id)
            if updater._completion_gate_trace_enabled():
                updater._record_completion_gate_breadcrumb(file_id, message, payload)
            selected = _private_terminal_target()
            if selected is not None and selected[0] == file_id:
                safe = dict(payload)
                if type(safe.get("root_size")) is int:
                    safe["root_size"] = str(safe["root_size"])
                _private_terminal_emit(controller, file_id, "fence", {"kind": message, **safe})

        accumulator.set_fence_diagnostic_callbacks(
            lambda: updater._completion_gate_trace_enabled() or _private_terminal_target() is not None,
            record_fence_diagnostic,
        )
    if bind_current_session and isinstance(
            getattr(controller, "_Controller__{}_scan_process".format(side), None),
            ScannerProcess,
    ):
        # A move can begin before this process emits its first result. Bind its
        # identity now so a replacement cannot later inherit a fence captured
        # for the old scanner session.
        accumulator.set_session_token(_current_scan_session_token(controller, side))
    return accumulator


def _pop_scan_updates(controller: "Controller", side: str, process: object) -> Optional[ScannerResult]:
    """Drain progressive events when available; preserve legacy mock behavior."""
    state_name = "_Controller__progressive_{}_scan_state".format(side)
    if not isinstance(process, ScannerProcess):
        # Legacy/mock intake has begun. An eager fence must no longer alter
        # its established scan-result semantics.
        accumulator = getattr(controller, state_name, None)
        if isinstance(accumulator, _ProgressiveScanAccumulator):
            setattr(controller, "_Controller__progressive_{}_scan_state_eager".format(side), False)
            if not accumulator.has_move_invalidations() and accumulator.session_token is None:
                delattr(controller, state_name)
        pop_latest = getattr(process, "pop_latest_result", None)
        return pop_latest() if callable(pop_latest) else None
    if isinstance(process, ScannerProcess):
        events = process.pop_results()
        breadcrumb_trace = getattr(
            getattr(controller, "_Controller__context", None), "breadcrumb_trace", None,
        )
        trace_enabled = _breadcrumb_effectively_enabled(
            breadcrumb_trace, "scan.lifecycle", "info",
        )
        root_shape_trace_enabled = _breadcrumb_effectively_enabled(
            breadcrumb_trace, "scan.root_shape", "info",
        )
        scan_marker_trace_enabled = _breadcrumb_effectively_enabled(
            breadcrumb_trace, _SCAN_MARKER_TRACE_CATEGORY, "info",
        )
        # Detect the replacement before binding it; this keeps the lifecycle
        # transition observable while eager/begin callers still synchronize
        # immediately with the current process.
        accumulator = _ensure_progressive_scan_state(controller, side, bind_current_session=False)
        setattr(controller, "_Controller__progressive_{}_scan_state_eager".format(side), False)
        session_token = getattr(process, "session_token", None)
        session_changed = accumulator.session_token is not None and accumulator.session_token != session_token
        before_details: Optional[dict[str, object]] = None
        before_authority_state: Optional[object] = None
        if trace_enabled:
            handoff_file_ids = getattr(
                controller, "_Controller__successful_final_move_handoff_file_ids", set()
            )
            if not isinstance(handoff_file_ids, set):
                handoff_file_ids = set()
            before_details = _lifecycle_scan_details(events, accumulator, handoff_file_ids)
            before_authority_state = accumulator.lifecycle_trace_transition_token()
        if session_changed:
            setattr(controller, "_Controller__progressive_scan_session_changed", True)
            setattr(controller, "_Controller__progressive_{}_scan_session_changed".format(side), True)
        accumulator.set_session_token(session_token)
        path_pairs_by_id = getattr(controller, "_Controller__path_pairs_by_id", {})
        configured_path_pair_ids = (
            set(path_pairs_by_id) if isinstance(path_pairs_by_id, dict) else None
        )
        if root_shape_trace_enabled and events:
            event_generations = [
                int(getattr(event, "generation", 0)) for event in events
                if isinstance(getattr(event, "generation", None), int)
            ]
            incoming_files = [
                file for event in events for file in getattr(event, "files", ())
            ]
            _record_root_shape_breadcrumb(
                breadcrumb_trace,
                incoming_files,
                any(bool(getattr(event, "is_scan_final", False)) for event in events),
                "progressive",
                "model_updater",
                scanner_side=side,
                generation=max(event_generations, default=0),
                session_token=session_token,
                progressive=True,
                phase="accumulator_ingress",
                flow_id="scan-accumulator:{}".format(side),
            )
        terminal_selected = _private_terminal_target()
        def terminal_observer_impl(event: ScannerResult, pair_id: Optional[str], decision: str,
                              protected: Optional[set[str]]) -> None:
            if terminal_selected is None:
                return
            target, selected_pair, selected_name = terminal_selected
            event_pairs = getattr(event, "scanned_path_pair_ids", set()) | getattr(event, "unknown_path_pair_ids", set())
            if pair_id is not None and pair_id != selected_pair or pair_id is None and selected_pair not in event_pairs:
                return
            source = getattr(event, "diagnostic_terminal_source", None)
            observation = _private_terminal_tree_observation(
                event.files, selected_pair, selected_name,
                pair_unknown=selected_pair in getattr(event, "unknown_path_pair_ids", set()),
            )
            root_name = selected_name.split("/")[0]
            fingerprints = getattr(event, "unchanged_root_fingerprints_by_pair", {})
            if observation.get("state") == "absent" and isinstance(fingerprints, dict) and \
                    root_name in fingerprints.get(selected_pair, {}):
                observation = {"state": "unobserved", "reason": "fingerprint_only"}
            if source is None and observation.get("state") == "absent" and not event.is_scan_final and selected_pair not in event.completed_path_pair_ids:
                return
            _private_terminal_emit(controller, target, "scan_event", {
                "side": side, "selected_tree": observation,
                "decision": decision, "scan_session": trace_session_digest(event.session_token),
                "generation": event.generation, "final": event.is_scan_final,
                "progress": event.is_progress, "failed": event.failed,
                "pair_completed": selected_pair in event.completed_path_pair_ids,
                "root_count": observation.get("root_count", 0),
                "root_size": observation.get("size"),
                "root_protected": root_name in protected if protected is not None else None,
                "source": source,
            })
        def terminal_observer(event: ScannerResult, pair_id: Optional[str], decision: str,
                              protected: Optional[set[str]]) -> None:
            try:
                terminal_observer_impl(event, pair_id, decision, protected)
            except Exception:
                if terminal_selected is not None:
                    _private_status_join_incomplete(controller, terminal_selected[0], "terminal_scan_event")
        def resolve_final_publications(event: ScannerResult, pair_id: object, protected: set[str]) -> None:
            if side != "local" or event.failed:
                return
            records = getattr(controller, "_Controller__transient_final_sources", None)
            if not isinstance(records, dict) or not records:
                return
            started = getattr(event, "scan_started_at", None)
            full = bool(event.is_full_snapshot) and pair_id in event.full_snapshot_path_pair_ids and \
                pair_id in event.completed_path_pair_ids and pair_id not in event.unknown_path_pair_ids
            removed = False
            for file_id, item in tuple(records.items()):
                source, completed, own, _, _, _, _, _, _ = item
                if own[0] != pair_id or source.name in protected or \
                        _datetime_strictly_after(started, completed) is not True:
                    continue
                if full:
                    records.pop(file_id, None); removed = True
            if removed:
                _sync_transient_final_sources(controller)

        result = accumulator.apply(
            events,
            configured_path_pair_ids,
            scan_marker_trace_enabled=scan_marker_trace_enabled,
            scan_marker_session_reset=session_changed,
            root_shape_trace_enabled=root_shape_trace_enabled,
            terminal_observer=terminal_observer if terminal_selected is not None else None,
            publication_observer=resolve_final_publications if side == "local" else None,
        )
        if terminal_selected is not None:
            try:
                target, selected_pair, selected_name = terminal_selected
                relevant = [event for event in events if selected_pair in (
                    getattr(event, "scanned_path_pair_ids", set()) | getattr(event, "unknown_path_pair_ids", set())) or
                    (isinstance(getattr(event, "diagnostic_terminal_source", None), dict) and
                     event.diagnostic_terminal_source.get("outcome") == "failure_lineage" and
                     isinstance(event.diagnostic_terminal_source.get("regular_lineage"), dict) and
                     event.diagnostic_terminal_source["regular_lineage"].get("state") == "failed" and
                     (not (getattr(event, "scanned_path_pair_ids", set()) | getattr(event, "unknown_path_pair_ids", set())) or
                      (getattr(event, "scanned_path_pair_ids", set()) | getattr(event, "unknown_path_pair_ids", set())) == {None}) and
                     isinstance(event.diagnostic_terminal_source.get("producer_lineage"), dict) and
                     event.diagnostic_terminal_source["producer_lineage"].get("request_scope") in ("full", "selected_pair") and
                     event.diagnostic_terminal_source["producer_lineage"].get("generation") == event.generation and
                     event.diagnostic_terminal_source["producer_lineage"].get("session") ==
                         trace_session_digest(event.session_token))]
                if relevant:
                    proof_map = getattr(accumulator, "_ProgressiveScanAccumulator__regular_root_observations", {})
                    authority = getattr(accumulator, "_ProgressiveScanAccumulator__authoritative_by_pair", {})
                    fences = getattr(accumulator, "_ProgressiveScanAccumulator__move_invalidations_by_root", {})
                    proof = proof_map.get((selected_pair, selected_name)) if isinstance(proof_map, dict) else None
                    root = proof[0] if isinstance(proof, tuple) and len(proof) == 4 else None
                    event_root_present = any(isinstance(item, SystemFile) and item.path_pair_id == selected_pair
                                             and item.name == selected_name for event in relevant for item in event.files)
                    current = authority.get(selected_pair, {}).get(selected_name) if isinstance(authority, dict) else None
                    proof_time = proof[3] if isinstance(proof, tuple) and len(proof) == 4 else None
                    witness_states = [event.diagnostic_terminal_source["regular_lineage"].get("state")
                        for event in relevant
                        if isinstance(getattr(event, "diagnostic_terminal_source", None), dict) and
                        isinstance(event.diagnostic_terminal_source.get("regular_lineage"), dict)]
                    witness_source_present = bool(witness_states)
                    witness_source_state = witness_states[-1] if witness_states else "absent"
                    if witness_source_state not in ("finished", "failed", "observing", "not_visited"):
                        witness_source_state = "unknown" if witness_states else "absent"
                    _private_pending_join_emit(controller, target, "regular_admission", {
                        "scan_session": trace_session_digest(getattr(relevant[-1], "session_token", None)),
                        "generation": getattr(relevant[-1], "generation", None),
                        "event_root_present": event_root_present, "proof_present": root is not None,
                        "witness_source_present": witness_source_present,
                        "witness_source_omitted": not witness_source_present,
                        "witness_source_state": witness_source_state,
                        "witness_source_incomplete": witness_source_state in ("observing", "unknown"),
                        "proof_session": trace_session_digest(proof[1]) if root is not None else None,
                        "proof_generation": proof[2] if root is not None else None,
                        "proof_matches_offered_object": any(root is item for event in relevant for item in event.files)
                            if root is not None else None,
                        "proof_matches_authoritative_object": root is current if root else None,
                        "proof_start_wall_us": str(int(proof_time.timestamp() * 1_000_000))
                            if isinstance(proof_time, datetime) else None,
                        "fence_present": bool(fences.get((selected_pair, selected_name))) if isinstance(fences, dict) else None,
                        "event_failed": bool(getattr(relevant[-1], "failed", False)),
                        "order_basis": "accumulator_intake",
                    })
            except Exception:
                _private_status_join_incomplete(controller, terminal_selected[0], "terminal_regular_admission")
        if root_shape_trace_enabled and events:
            result_files = list(getattr(result, "files", ())) if result is not None else []
            raw_result_generation = getattr(result, "generation", 0) if result is not None else 0
            result_generation = raw_result_generation if type(raw_result_generation) is int else 0
            _record_root_shape_breadcrumb(
                breadcrumb_trace,
                result_files,
                bool(getattr(result, "is_scan_final", False)) if result is not None else False,
                "progressive",
                "model_updater",
                scanner_side=side,
                generation=result_generation,
                session_token=session_token,
                progressive=True,
                phase="accumulator_commit",
                flow_id="scan-accumulator:{}".format(side),
                extra_details=accumulator.root_shape_trace(),
            )
        if scan_marker_trace_enabled:
            # The accumulator may reject every queued row as stale.  Emit the
            # gated provenance here so that rejection remains observable even
            # when there is no result for the later model-update boundary.
            for details in accumulator.scan_marker_trace():
                _record_scan_marker_breadcrumb(controller, side, details)
        if trace_enabled:
            after_details = _lifecycle_scan_details(events, accumulator, handoff_file_ids)
            authority_state_changed = before_authority_state != accumulator.lifecycle_trace_transition_token()
            if events and _lifecycle_scan_transition_is_meaningful(
                    events, before_details, after_details, session_changed, authority_state_changed,
            ):
                _record_lifecycle_scan_breadcrumb(
                    controller, side, session_token, "scan_accumulator_before_apply", before_details,
                )
                _record_lifecycle_scan_breadcrumb(
                    controller, side, session_token, "scan_accumulator_after_apply",
                    after_details,
                )
        return result
    return None


def _sync_remote_scan_root_fingerprint_hints(controller: "Controller") -> None:
    """Publish digests only after queued remote authority has been drained.

    A remote scan can begin as soon as its previous result is queued.  Sending
    hints before that result is applied can therefore bind the next scan to an
    older committed tree while the accumulator advances to a newer one in the
    same update.  The returned unchanged marker would then be valid for the
    hint it received but (correctly) fail the newer authority check.
    """
    accumulator = getattr(controller, "_Controller__progressive_remote_scan_state", None)
    process = getattr(controller, "_Controller__remote_scan_process", None)
    setter = getattr(process, "set_accepted_root_fingerprints", None)
    if not isinstance(accumulator, _ProgressiveScanAccumulator) or not callable(setter):
        return
    process_session = getattr(process, "session_token", None)
    setter(
        accumulator.accepted_root_fingerprints()
        if accumulator.session_token == process_session else {}
    )


def _merge_targeted_legacy_scan_files(
    controller: "Controller", side: str, result: ScannerResult, files: Sequence[SystemFile],
) -> list[SystemFile]:
    """Retain unselected roots when a legacy scanner returns one target pair."""
    state_name = "_Controller__legacy_{}_scan_files".format(side)
    cached = getattr(controller, state_name, None)
    if not isinstance(cached, dict):
        cached = {}
    targeted = bool(getattr(result, "is_targeted_scan", False))
    raw_ids = getattr(result, "scanned_path_pair_ids", set())
    selected_ids = set(raw_ids) if isinstance(raw_ids, set) else set()
    if not targeted:
        cached = {
            (getattr(file, "path_pair_id", None), file.name): file
            for file in files
        }
    elif selected_ids:
        for key in [key for key in cached if key[0] in selected_ids]:
            cached.pop(key, None)
        for file in files:
            if getattr(file, "path_pair_id", None) in selected_ids:
                cached[(file.path_pair_id, file.name)] = file
    setattr(controller, state_name, cached)
    return list(cached.values())


class _ControllerCoreAccess:
    logger: logging.Logger
    MoveFromStagingResult: type["Controller.MoveFromStagingResult"]
    _Controller__context: Context
    _Controller__persist: ControllerPersist
    _Controller__model: Model
    _Controller__model_builder: ModelBuilder
    _Controller__stop_resume_trace_cycle_id: int
    _Controller__path_pairs_by_id: dict[str, PathPair]
    _Controller__active_scan_process: ScannerProcess
    _Controller__local_scan_process: ScannerProcess
    _Controller__remote_scan_process: ScannerProcess
    _Controller__extract_process: ExtractProcess
    _Controller__validate_process: ValidateProcess
    _Controller__lftp: Lftp | RcloneTransferBackend
    _Controller__active_downloading_file_names: list[tuple[str, Optional[str], Optional[str]]]
    _Controller__active_extracting_file_names: list[tuple[str, Optional[str], Optional[str]]]
    _Controller__active_scan_force_file_ids: set[str]
    _Controller__active_scan_ready_file_ids: set[str]
    _Controller__next_active_scan_force_at: Optional[datetime]
    _Controller__prev_downloading_file_names: set[tuple[str, Optional[str], Optional[str]]]
    _Controller__pending_completion_file_names: set[tuple[str, Optional[str], Optional[str]]]
    _Controller__pending_completion_authority_rebuild_ids: set[str]
    _Controller__active_scan_lftp_roots_awaiting: set[str]
    _Controller__active_scan_lftp_roots_seen: set[str]
    _Controller__pending_completion_progress_floors: dict[str, tuple[Optional[int], Optional[int]]]
    _Controller__pending_completion_progress_floor_identities: dict[str, Optional[tuple[int, str]]]
    _Controller__pending_completion_progress_floor_overlay_ids: set[str]
    _Controller__pending_completion_publications: dict[str, _PendingCompletionPublication]
    _Controller__successful_final_move_handoff_file_ids: set[str]
    _Controller__move_retry_due: dict[str, datetime]
    _Controller__move_attempt_lock: Lock
    _Controller__move_attempt_reservations: dict[str, object]
    _Controller__deferred_move_file_ids: set[str]
    _Controller__malformed_status_only_file_ids: set[str]
    _Controller__pending_auto_purge_file_ids: set[str]
    _Controller__last_lftp_statuses: Optional[list[LftpJobStatus]]
    _Controller__next_lftp_status_poll_at: Optional[datetime]
    _Controller__lftp_idle_status_authoritative: bool
    _Controller__lftp_status_poll_retry_seconds: int
    _Controller__lftp_status_cache_expires_at: Optional[datetime]
    _Controller__lftp_status_cache_max_age_seconds: int
    _Controller__lftp_status_poll_retry_active: bool
    _Controller__lftp_status_poll_correlation: Optional[str]
    _Controller__startup_recovery_done: bool
    _Controller__exclude_patterns: str
    _Controller__model_lock: RLock
    _Controller__MAX_MOVE_FAILURES: int
    _Controller__MOVE_RETRY_DELAYS: tuple[int, ...]

    def _reconcile_pending_queue_dispatches_from_fresh_status(
            self, statuses: list[LftpJobStatus],
            idle_completion_proven_file_ids: Optional[set[str]] = None,
            diagnostic_statuses: Optional[list[LftpJobStatus]] = None,
            filtered_status_file_ids: Optional[set[str]] = None,
            poll_correlation: Optional[str] = None,
    ) -> set[tuple[str, Optional[str], Optional[str]]]: ...
    def _confirm_fresh_healthy_download_starts(self, statuses: list[LftpJobStatus]) -> None: ...
    def _complete_download_start_lifecycle(self, file_id: str) -> None: ...
    def _record_download_completion(self, file: ModelFile) -> None: ...
    def _mark_successful_final_move_handoff(self, file_id: str) -> None: ...
    def _mark_current_process_final_publication(self, file_id: str) -> None: ...
    def _final_move_succeeded_files_for_model(self) -> set[str]: ...
    def _sync_final_move_succeeded_files_to_model(self) -> None: ...
    def clear_extracted_marker(self, file: ModelFile) -> None: ...
    def _reserve_move_attempt(self, file_id: str) -> Optional[object]: ...
    def _release_move_attempt(self, file_id: str, token: object) -> None: ...
    def _Controller__active_extracting_file_tuple(
        self, status: ExtractStatus
    ) -> tuple[str, Optional[str], Optional[str]]: ...
    def _Controller__extract_status_matches_failed_result(
        self, status: ExtractStatus, failed_results: list[ExtractFailedResult]
    ) -> bool: ...
    def _Controller__find_target_archive_model_file(
        self, file_name: str, file_id: Optional[str] = None
    ) -> Optional[ModelFile]: ...
    def _Controller__get_path_pair(self, path_pair_id: Optional[str]) -> Optional[PathPair]: ...
    def _Controller__is_explicitly_stopped(
        self, name: str, path_pair_id: Optional[str] = None
    ) -> bool: ...
    def _Controller__is_target_archive_trace_enabled(self) -> bool: ...
    def _Controller__move_from_staging(
        self, name: str, path_pair_id: Optional[str] = None
    ) -> "Controller.MoveFromStagingResult": ...
    def _Controller__queue_delete_local_process(
        self, file: ModelFile, post_callback: Callable[[], None], command: object = None
    ) -> None: ...
    def _Controller__record_breadcrumb(
        self, stage: str, message: str, details: Optional[dict[str, object]] = None,
        event_type: str = "diagnostic", file_id: Optional[str] = None,
        path_pair_id: Optional[str] = None, path_pair_name: Optional[str] = None,
        corr_id: Optional[str] = None, flow_id: Optional[str] = None,
        trace_scope: str = "flow", category: Optional[str] = None,
        level: Optional[str] = None,
    ) -> None: ...
    def _Controller__recover_interrupted_downloads(
            self, remote_files: list[SystemFile], *, path_pair_ids: set[Optional[str]],
    ) -> None: ...
    def _Controller__set_active_scanner_files(
        self, active_files: list[tuple[str, Optional[str], Optional[str]]]
    ) -> None: ...
    def _Controller__should_auto_purge_local_file(self, file: ModelFile) -> bool: ...
    def _Controller__summarize_target_archive_file(self, file: ModelFile) -> dict[str, object]: ...
    def _Controller__target_archive_trace_selector_matches_file(
        self, file_id: str, file_name: str
    ) -> bool: ...
    def _Controller__temp_diag(
        self, stage: str, file_id: Optional[str] = None, **payload: object
    ) -> None: ...
    def _Controller__trace_corr_id_from_files(
        self, files: Optional[Sequence[object]], fallback: str
    ) -> str: ...
    def _Controller__trace_target_archive_event(
        self, event: str, payload: dict[str, object]
    ) -> None: ...
    def notify_model_summary_changed(self) -> None: ...


def _plan_candidate_auto_purge(controller, model_diff, remote_authoritative_pairs):
    """Owner-read-only classification. The caller retains action authority."""
    ready, pending = set(), set()
    for diff in model_diff:
        new_file = getattr(diff, "new_file", None)
        if (diff.change in (ModelDiff.Change.ADDED, ModelDiff.Change.UPDATED) and new_file is not None
                and controller._Controller__should_auto_purge_local_file(new_file)):
            target = ready if new_file.path_pair_id in remote_authoritative_pairs else pending
            target.add(new_file.file_id)
    return ready, pending


def _is_current_detached_pair_token(scanner, pair_id, token):
    scope = scanner.root_scan_authority_snapshot(pair_id)
    return scope is not None and scope[0] == token[0] and scope[2] <= token[1] <= scope[1]


def _detached_owner_effects_clear(controller, builder, persist):
    """Bound the private structure-addition envelope and retain owner effects."""
    owner_sets = (
        "pending_completion_file_names", "pending_completion_progress_floors",
        "pending_completion_progress_floor_identities", "pending_completion_publications",
        "pending_regular_retirements", "pending_regular_proofs", "move_attempt_reservations",
        "deferred_move_file_ids", "pending_auto_purge_file_ids", "pending_queue_dispatches",
        "pending_command_dispatch_file_ids", "deferred_queue_intents", "move_retry_due",
    )
    marker_sets = ("move_failure_counts", "stopped_file_names")
    return (
        getattr(getattr(controller, "_retirement_recovery_file_ids", None), "__func__", None) is
            type(controller)._retirement_recovery_file_ids
        and not getattr(controller, "_Controller__collision_compare_claim", None)
        and not getattr(controller, "_Controller__path_pair_refresh_requested", False)
        and not any(getattr(controller, "_Controller__" + name, None) for name in owner_sets)
        and not any(getattr(persist, name) for name in marker_sets)
        and not builder.get_terminalizable_staging_collision_file_ids()
        and not builder.unknown_local_path_pair_ids_snapshot()
        and controller._Controller__startup_recovery_done
    )


def _unaffected_local_proofs_match(builder, selected_pair, retained, candidate):
    old_directories = {
        key: (value[0], value[1], id(value[2])) for key, value in retained.items()
        if value[2].path_pair_id != selected_pair
    }
    new_directories, regular_roots = {}, {}
    for key, (root, session, generation) in candidate.items():
        if root.path_pair_id == selected_pair:
            continue
        if root.is_dir:
            new_directories[key] = (session, generation, id(root))
        else:
            regular_roots[key] = root
    # Regular sources are adopted, but stock stores scan proofs only for
    # directories. A regular source can therefore be effect-free only if
    # Builder already owns this exact object; equal bytes are insufficient.
    regular_current = all(builder.has_current_regular_local_root_source(key, root)
                          for key, root in regular_roots.items())
    return old_directories == new_directories and regular_current


class ModelUpdater(_ControllerCoreAccess):
    """Runs the per-tick model update loop for a controller instance."""

    # LFTP persists pget checkpoints every two seconds. Keep the active
    # scanner responsive to that cadence without changing the user's normal
    # scan interval or waking it on every controller tick.
    _ACTIVE_SCAN_FORCE_INTERVAL = timedelta(seconds=2)
    _COMPLETION_GATE_TRACE_SIGNATURE_LIMIT = 64
    # Allow a few ordinary controller health ticks without scheduling scans.
    _REMOTE_OVERLAY_RECHECK_SECONDS = 30.0

    def __init__(self, controller: object) -> None:
        from .controller import Controller as ControllerType
        if not isinstance(controller, (ControllerType, SimpleNamespace)):
            raise TypeError("ModelUpdater requires the controller core runtime boundary")
        self._controller = cast(_ControllerCoreAccess, controller)
        _ensure_progressive_scan_state(self._controller, "local", eager=True)
        # Diagnostic-only dedupe. Correlations are opaque and this cache never
        # participates in completion, scan, or model authority.
        self.__completion_gate_trace_signatures: OrderedDict[str, str] = OrderedDict()
        # Diagnostic-only candidate discovery fingerprint. It owns no product
        # authority and is intentionally updated only while its trace gate is
        # enabled, so normal empty discoveries do not flood retention.
        self.__child_finalization_candidate_trace_signature: Optional[
            tuple[str, int, int, int, bool]
        ] = None
        self.__publication_retry_pending = False
        self.__remote_refresh_overlay_local_tokens: dict[str, tuple[str, int]] = {}
        self.__remote_refresh_overlay_rechecks: dict[
            str, tuple[tuple[str, int], tuple[str, int], float]
        ] = {}
        self.__remote_refresh_overlay_expired_remote_tokens: dict[str, tuple[str, int]] = {}
        self.__malformed_status_rechecks: dict[str, _MalformedStatusRecheck] = {}
        self.__active_scan_observed_session: Optional[str] = None
        self.__active_scan_observed_generation = -1
        self.__fresh_lftp_ownership_witnesses: dict[str, _FreshLftpOwnershipWitness] = {}
        self.__pending_fresh_lftp_ownership_witnesses: Optional[dict[str, _FreshLftpOwnershipWitness]] = None
        breadcrumb_trace = getattr(
            getattr(self._controller, "_Controller__context", None),
            "breadcrumb_trace", None,
        )
        emitter_factory = getattr(breadcrumb_trace, "create_emitter", None)
        try:
            self.__scan_pair_join_emitter = emitter_factory() if callable(emitter_factory) else None
        except Exception:
            self.__scan_pair_join_emitter = None
        self.__active_progress_trace = ActiveProgressTrace(self.__scan_pair_join_emitter)

    @staticmethod
    def _current_pair_scan_token(process: ScannerProcess, pair_id: str, token: object) -> bool:
        if not isinstance(token, tuple) or len(token) != 2 or type(token[1]) is not int:
            return False
        snapshot = process.root_scan_authority_snapshot(pair_id)
        if snapshot is None:
            return False
        session, generation, floor = snapshot
        return token[0] == session and floor <= token[1] <= generation

    def __record_publication_retry(self, outcome: str) -> None:
        """Record fixed, privacy-safe outcomes for failed model publication recovery."""
        if outcome not in {"retry_admitted", "retry_rearmed", "retry_adopted"}:
            return
        controller = self._controller
        try:
            if not _controller_breadcrumb_effectively_enabled(
                    controller, "model.candidate", "info",
            ):
                return
            recorder = getattr(controller, "_Controller__record_breadcrumb", None)
            if callable(recorder):
                recorder(
                    stage="model",
                    message="model_publication_retry",
                    details={
                        "schema": "model_publication_retry.v1",
                        "outcome": outcome,
                    },
                    event_type="state_transition",
                    category="model.candidate",
                    level="info",
                    corr_id="model_update:aggregate",
                    trace_scope="aggregate",
                )
        except Exception:
            # Retry diagnostics are optional and cannot affect publication.
            return

    def __complete_publication_retry(self) -> None:
        """Clear retry state only after a data candidate was actually adopted."""
        if not self.__publication_retry_pending:
            return
        self.__publication_retry_pending = False
        self.__record_publication_retry("retry_adopted")

    def __child_finalization_candidate_trace_is_enabled(self) -> bool:
        emitter = self.__scan_pair_join_emitter
        if emitter is None:
            return False
        try:
            enabled = getattr(emitter, "is_effectively_enabled", None)
            return callable(enabled) and enabled(_CHILD_FINALIZATION_TRACE_CATEGORY, "info") is True
        except Exception:
            return False

    def __flush_child_finalization_candidate_events(
            self, events: list[tuple[dict[str, object], Optional[str], Optional[str]]],
    ) -> None:
        emitter = self.__scan_pair_join_emitter
        if emitter is None:
            return
        for details, child_identity, coalesce_key in events:
            corr_id = _child_finalization_trace_flow_id(child_identity)
            try:
                emitter.record(
                    "model_updater", "child_finalization_candidate_gate", details,
                    stage="finalization_child", event_type="state_transition",
                    category=_CHILD_FINALIZATION_TRACE_CATEGORY, level="info",
                    corr_id=corr_id, flow_id=corr_id,
                    _coalesce_key=coalesce_key,
                )
            except Exception:
                continue

    def _record_scan_pair_joins(
            self, local_scan: Optional[ScannerResult], remote_scan: Optional[ScannerResult],
            authority: Mapping[str, object], *,
            effective_local_reconciled_ids: object = None,
            builder_unknown_local_ids: object = None,
            remote_scoped_snapshot: object = None,
            remote_filtered_snapshot: object = None,
            progressive_delta_keys: object = None,
            reconciled_remote_roots: object = None,
            model_builder: object = None,
            raw_statuses: object = None,
            filtered_statuses: object = None,
            consumed_statuses: object = None,
            raw_status_id_counts: object = None,
            active_status_file_ids: object = None,
            malformed_status_file_ids: object = None,
            status_source: object = None,
            status_fresh: object = None,
            status_healthy: object = None,
    ) -> None:
        """Queue bounded pair joins for the settled source-authority outcome."""
        emitter = self.__scan_pair_join_emitter
        if emitter is None:
            return
        try:
            enabled = getattr(emitter, "is_effectively_enabled", None)
            if callable(enabled) and not enabled("scan.pair_join", "info"):
                return
            controller = self._controller
            def pair_set(result: Optional[ScannerResult], field_name: str) -> set[str]:
                values = getattr(result, field_name, ()) if result is not None else ()
                if not isinstance(values, (set, frozenset, list, tuple)):
                    return set()
                try:
                    return {value for value in values if isinstance(value, str) and value}
                except TypeError:
                    return set()

            local_scanned = pair_set(local_scan, "scanned_path_pair_ids")
            local_completed = pair_set(local_scan, "completed_path_pair_ids")
            local_unknown = pair_set(local_scan, "unknown_path_pair_ids")
            remote_scanned = pair_set(remote_scan, "scanned_path_pair_ids")
            remote_completed = pair_set(remote_scan, "completed_path_pair_ids")
            remote_unknown = pair_set(remote_scan, "unknown_path_pair_ids")
            all_pairs = local_scanned | local_completed | local_unknown | remote_scanned | remote_completed | remote_unknown
            if not all_pairs:
                return

            def generation(result: Optional[ScannerResult]) -> Optional[int]:
                if result is None:
                    return None
                try:
                    return int(getattr(result, "generation", 0))
                except (TypeError, ValueError):
                    return None

            def membership(values: object) -> set[str]:
                try:
                    return {value for value in values if isinstance(value, str)}
                except TypeError:
                    return set()

            def digest(result: Optional[ScannerResult], side: str) -> Optional[str]:
                value = getattr(result, "session_token", None)
                if not isinstance(value, str):
                    process = getattr(controller, "_Controller__{}_scan_process".format(side), None)
                    value = getattr(process, "session_token", None)
                return trace_session_digest(value) if isinstance(value, str) else None

            total = len(all_pairs)
            selected_pairs = sorted(all_pairs)[:8]
            local_digest = digest(local_scan, "local")
            remote_digest = digest(remote_scan, "remote")
            local_generation = generation(local_scan)
            remote_generation = generation(remote_scan)
            local_reconciled = membership(getattr(
                controller, "_Controller__reconciled_local_path_pair_ids", (),
            ))
            remote_reconciled = membership(getattr(
                controller, "_Controller__reconciled_remote_path_pair_ids", (),
            ))

            def pair_membership(values: object, pair_id: str) -> object:
                if not isinstance(values, (set, frozenset, list, tuple)):
                    return "unknown"
                try:
                    return pair_id in values
                except Exception:
                    return "unknown"

            def standing_side(side: str, pair_id: str) -> dict[str, object]:
                result: dict[str, object] = {
                    "generation": "unknown", "identity_digest": "unknown",
                    "process_identity_digest": "unknown", "accumulator_completed": "unknown",
                    "accumulator_incomplete": "unknown",
                }
                try:
                    tokens = getattr(controller, "_Controller__scan_authority_tokens", None)
                    side_tokens = tokens.get(side) if isinstance(tokens, dict) else None
                    token = side_tokens.get(pair_id) if isinstance(side_tokens, dict) else None
                    if isinstance(token, tuple) and len(token) == 2 and \
                            isinstance(token[0], str) and token[0] and type(token[1]) is int:
                        result["generation"] = token[1]
                        result["identity_digest"] = trace_session_digest(token[0])
                except Exception:
                    pass
                try:
                    process = getattr(controller, "_Controller__{}_scan_process".format(side), None)
                    session = getattr(process, "session_token", None)
                    if isinstance(session, str) and session:
                        result["process_identity_digest"] = trace_session_digest(session)
                except Exception:
                    pass
                try:
                    accumulator = getattr(
                        controller, "_Controller__progressive_{}_scan_state".format(side), None,
                    )
                    if isinstance(accumulator, _ProgressiveScanAccumulator):
                        result["accumulator_completed"] = pair_id in accumulator.completed_pairs()
                        result["accumulator_incomplete"] = pair_id in accumulator.incomplete_pairs()
                except Exception:
                    pass
                return result

            for index, pair_id in enumerate(selected_pairs):
                pair_token = opaque_trace_correlation("scan-pair|" + pair_id)
                local_standing = standing_side("local", pair_id)
                remote_standing = standing_side("remote", pair_id)
                details: dict[str, object] = {
                    "schema": "scan_pair_join.v1",
                    "target_correlation": pair_token,
                    "outcome": authority.get("outcome"),
                    "reason": authority.get("reason"),
                    "publication_id": authority.get("publication_id"),
                    "local_scan_digest": local_digest,
                    "local_generation": local_generation,
                    "local_scanned": pair_id in local_scanned,
                    "local_completed": pair_id in local_completed,
                    "local_unknown": pair_id in local_unknown,
                    "local_reconciled": pair_id in local_reconciled,
                    "local_healthy": getattr(controller, "_Controller__last_local_reconciliation_healthy", None),
                    "remote_scan_digest": remote_digest,
                    "remote_generation": remote_generation,
                    "remote_scanned": pair_id in remote_scanned,
                    "remote_completed": pair_id in remote_completed,
                    "remote_unknown": pair_id in remote_unknown,
                    "remote_reconciled": pair_id in remote_reconciled,
                    "remote_healthy": getattr(controller, "_Controller__last_remote_reconciliation_healthy", None),
                    "pair_index": index,
                    "pair_total": total,
                    "pair_truncated": total > 8,
                    "captured_monotonic_ns": time.monotonic_ns(),
                    # Keep primitive fields one collection level below the
                    # details map so the ingress sanitizer retains them.
                    # Order: schema, local gen/id/process-id/completed/incomplete,
                    # remote gen/id/process-id/completed/incomplete, raw local/remote,
                    # effective local reconciliation, Builder unknown overlay.
                    "standing_scan": [
                        "scan_pair_standing_authority.v1",
                        local_standing["generation"], local_standing["identity_digest"],
                        local_standing["process_identity_digest"],
                        local_standing["accumulator_completed"], local_standing["accumulator_incomplete"],
                        remote_standing["generation"], remote_standing["identity_digest"],
                        remote_standing["process_identity_digest"],
                        remote_standing["accumulator_completed"], remote_standing["accumulator_incomplete"],
                        pair_membership(
                            getattr(controller, "_Controller__reconciled_local_path_pair_ids", None), pair_id,
                        ),
                        pair_membership(
                            getattr(controller, "_Controller__reconciled_remote_path_pair_ids", None), pair_id,
                        ),
                        pair_membership(effective_local_reconciled_ids, pair_id),
                        pair_membership(builder_unknown_local_ids, pair_id),
                    ],
                }
                emitter.record(
                    "model_updater", "scan_pair_join", details,
                    stage="scan_authority", event_type="state_transition",
                    category="scan.pair_join", level="info",
                    corr_id=pair_token, flow_id=pair_token, trace_scope="flow",
                )

            # Join a small prefix of the already-computed scoped accumulator
            # snapshot to its filtered/reconciled inputs and the published
            # Model.  This is one sibling record at the existing publication
            # boundary, rather than another per-root event family or retained
            # signature owner.  Root IDs and names never leave this function.
            if isinstance(remote_scoped_snapshot, Mapping):
                root_total = len(remote_scoped_snapshot)
                pair_indexes = {pair_id: index for index, pair_id in enumerate(selected_pairs)}
                selected_roots: list[tuple[int, tuple[Optional[str], str], SystemFile]] = []
                for key, root in islice(remote_scoped_snapshot.items(), 8):
                    if not isinstance(key, tuple) or len(key) != 2 or not isinstance(root, SystemFile):
                        continue
                    pair_id, root_name = key
                    if (pair_id is not None and not isinstance(pair_id, str)) or \
                            not isinstance(root_name, str) or not root_name:
                        continue
                    if pair_id not in pair_indexes:
                        continue
                    selected_roots.append((pair_indexes[pair_id], key, root))

                selected_keys = {key for _index, key, _root in selected_roots}
                reconciled_keys: set[tuple[Optional[str], str]] = set()
                if isinstance(reconciled_remote_roots, (list, tuple)) and selected_keys:
                    for reconciled_root in islice(reconciled_remote_roots, 8):
                        if not isinstance(reconciled_root, SystemFile):
                            continue
                        key = (reconciled_root.path_pair_id, reconciled_root.name)
                        if key in selected_keys:
                            reconciled_keys.add(key)

                model_states: dict[tuple[Optional[str], str], str] = {
                    key: "unknown" for _index, key, _root in selected_roots
                }
                model = getattr(controller, "_Controller__model", None)
                model_lock = getattr(controller, "_Controller__model_lock", None)
                expected_publication_id = authority.get("publication_id")
                expected_model_version = authority.get("model_version")
                scan_authority_snapshot = getattr(
                    controller, "_Controller__scan_authority_snapshot", None,
                )
                publication_matches = isinstance(scan_authority_snapshot, dict) and \
                    scan_authority_snapshot.get("publication_id") == expected_publication_id
                if model is not None and model_lock is not None and publication_matches and \
                        type(expected_model_version) is int:
                    try:
                        with model_lock:
                            published_model = getattr(controller, "_Controller__model", None)
                            if published_model is model and \
                                    getattr(published_model, "version", None) == expected_model_version:
                                for _index, key, root in selected_roots:
                                    try:
                                        model_file = published_model.get_file(
                                            ModelFile.build_file_id(root.name, key[0]),
                                        )
                                    except (KeyError, ModelError):
                                        model_states[key] = "missing"
                                    except Exception:
                                        model_states[key] = "unknown"
                                    else:
                                        remote_present = getattr(model_file, "remote_present", None)
                                        model_states[key] = (
                                            "present_remote" if remote_present else "present_local_only"
                                        ) if type(remote_present) is bool else "unknown"
                    except Exception:
                        pass

                root_pair_indexes: list[int] = []
                root_correlations: list[str] = []
                root_filtered_states: list[str] = []
                root_delta_states: list[str] = []
                root_reconciled_states: list[str] = []
                root_builder_states: list[str] = []
                root_model_states: list[str] = []
                root_pair_authority: list[object] = []
                builder_remote_reader = getattr(model_builder, "_ModelBuilder__remote_file", None)
                remote_reconciled = getattr(
                    controller, "_Controller__reconciled_remote_path_pair_ids", None,
                )
                for pair_index, key, root in selected_roots:
                    pair_id, root_name = key
                    file_id = ModelFile.build_file_id(root_name, pair_id)
                    if isinstance(remote_filtered_snapshot, Mapping):
                        filtered_state = "present" if key in remote_filtered_snapshot else "absent"
                    else:
                        filtered_state = "unknown"
                    if isinstance(progressive_delta_keys, (set, frozenset, list, tuple)):
                        delta_state = "present" if key in progressive_delta_keys else "unknown"
                    else:
                        delta_state = "unknown"
                    reconciled_state = (
                        "present" if key in reconciled_keys else "unknown"
                    ) if isinstance(reconciled_remote_roots, (list, tuple)) else "unknown"
                    try:
                        builder_state = "present" if callable(builder_remote_reader) and \
                            builder_remote_reader(file_id) is not None else \
                            "missing" if callable(builder_remote_reader) else "unknown"
                    except Exception:
                        builder_state = "unknown"
                    if isinstance(remote_reconciled, (set, frozenset, list, tuple)):
                        pair_authority = pair_id in remote_reconciled
                    else:
                        pair_authority = "unknown"
                    root_pair_indexes.append(pair_index)
                    root_correlations.append(opaque_trace_correlation("scan-root|" + file_id))
                    root_filtered_states.append(filtered_state)
                    root_delta_states.append(delta_state)
                    root_reconciled_states.append(reconciled_state)
                    root_builder_states.append(builder_state)
                    root_model_states.append(model_states.get(key, "unknown"))
                    root_pair_authority.append(pair_authority)

                # A mapping's insertion order defines this bounded prefix.  If
                # it contains more roots than the cap, omitted_count covers
                # the whole scoped snapshot; it does not imply absence for any
                # omitted or out-of-selected-pair root.
                root_omitted = max(0, root_total - len(selected_roots))
                if selected_roots:
                    root_event_id = opaque_trace_correlation(
                        "scan-root-set|{}".format(expected_publication_id),
                    )
                    # The child-ingress record is capped at 8 KiB including
                    # metadata. Encode fixed-width opaque correlations and
                    # one-character state codes to fit eight roots while
                    # preserving the category metadata.
                    # Schema v1 column order is filtered, delta, reconciled,
                    # Builder, published Model, remote-pair authority.
                    state_code = {
                        "present": "p", "absent": "a", "unknown": "u",
                        "missing": "m", "present_remote": "r",
                        "present_local_only": "l", True: "t", False: "f",
                    }
                    root_states = "".join(
                        state_code.get(filtered, "u") +
                        state_code.get(delta, "u") +
                        state_code.get(reconciled, "u") +
                        state_code.get(builder, "u") +
                        state_code.get(model, "u") +
                        state_code.get(authority_value, "u")
                        for filtered, delta, reconciled, builder, model, authority_value in zip(
                            root_filtered_states, root_delta_states, root_reconciled_states,
                            root_builder_states, root_model_states, root_pair_authority,
                        )
                    )
                    emitter.record(
                        "model_updater", "scan_root_membership_join", {
                            "schema": "scan_remote_root_membership.v1",
                            "target_correlation": root_event_id,
                            "publication_id": expected_publication_id,
                            "model_version": expected_model_version,
                            "scoped_root_total": root_total,
                            "selected_root_count": len(selected_roots),
                            "omitted_root_count": root_omitted,
                            "omitted_scope": "prefix_or_unselected_pairs",
                            "selection": "scoped_iteration_prefix_8",
                            "reconciled_scope": "delta_output",
                            "pair_correlations": "".join(
                                opaque_trace_correlation("scan-pair|" + pair_id)
                                for pair_id in selected_pairs
                            ),
                            "root_pair_indexes": "".join(
                                format(index, "x") for index in root_pair_indexes
                            ),
                            "root_correlations": "".join(root_correlations),
                            "root_state_codes": root_states,
                        },
                        stage="scan_authority", event_type="state_transition",
                        category="scan.pair_join", level="info",
                        corr_id=root_event_id, flow_id=root_event_id, trace_scope="flow",
                    )

            # Sample bounded raw and consumed prefixes as one sibling of the
            # scan publication join, sharing its event gate and cadence.
            if raw_statuses is not None or filtered_statuses is not None or consumed_statuses is not None:
                try:
                    self._record_status_publication_join(
                        emitter, controller, authority, model_builder,
                        raw_statuses=raw_statuses,
                        filtered_statuses=filtered_statuses,
                        consumed_statuses=consumed_statuses,
                        raw_status_id_counts=raw_status_id_counts,
                        active_status_file_ids=active_status_file_ids,
                        malformed_status_file_ids=malformed_status_file_ids,
                        status_source=status_source,
                        status_fresh=status_fresh,
                        status_healthy=status_healthy,
                        poll_correlation=getattr(self, "_ModelUpdater__progress_lineage_correlation", None),
                    )
                except Exception:
                    logger = getattr(controller, "logger", None)
                    if logger is not None:
                        logger.debug("Ignoring status publication join breadcrumb failure", exc_info=True)
        except Exception:
            logger = getattr(self._controller, "logger", None)
            if logger is not None:
                try:
                    logger.debug("Ignoring scan pair join breadcrumb failure", exc_info=True)
                except Exception:
                    pass

    @staticmethod
    def _record_status_publication_join(
            emitter: object, controller: object, authority: Mapping[str, object],
            builder: object, *, raw_statuses: object, filtered_statuses: object,
            consumed_statuses: object, raw_status_id_counts: object,
            active_status_file_ids: object, malformed_status_file_ids: object,
            status_source: object, status_fresh: object, status_healthy: object,
            poll_correlation: object = None,
    ) -> None:
        """Join bounded raw and consumed status prefixes to published roots."""
        def count(value: object) -> Optional[int]:
            return len(value) if isinstance(value, (list, tuple)) else None

        raw_count, filtered_count, consumed_count = map(
            count, (raw_statuses, filtered_statuses, consumed_statuses),
        )
        raw_limit = _SCAN_STATUS_PUBLICATION_JOIN_LIMIT // 2
        consumed_limit = _SCAN_STATUS_PUBLICATION_JOIN_LIMIT - raw_limit
        raw_sample = list(islice(raw_statuses, raw_limit)) \
            if isinstance(raw_statuses, (list, tuple)) else []
        consumed_sample = list(islice(consumed_statuses, consumed_limit)) \
            if isinstance(consumed_statuses, (list, tuple)) else []
        omitted = (
            max(0, raw_count - raw_limit) + max(0, consumed_count - consumed_limit)
            if raw_count is not None and consumed_count is not None else None
        )
        no_id = "u" * 16
        rows: list[dict[str, object]] = []
        consumed_map = getattr(builder, "_ModelBuilder__lftp_statuses", None)
        sampled_statuses = [(status, "r") for status in raw_sample]
        sampled_statuses.extend((status, "c") for status in consumed_sample)
        for status, origin in sampled_statuses:
            row: dict[str, object] = {
                "id": None, "name": None, "pair": None, "job": "u" * 25,
                "membership": "uuu", "source": "uu", "model_id": no_id,
                "name_relation": "u", "model_presence": "uu", "relation": "u", "join": "u",
                "origin": origin, "size": "uuu",
            }
            try:
                name, pair_id, file_id = (getattr(status, key, None)
                                          for key in ("name", "path_pair_id", "file_id"))
                valid = isinstance(name, str) and bool(name) and (pair_id is None or isinstance(pair_id, str)) \
                    and type(file_id) is str \
                    and file_id == ModelFile.build_file_id(name, pair_id)
                if valid:
                    row.update({
                        "id": file_id, "name": name, "pair": pair_id,
                        "status_id": opaque_trace_correlation("status-root|" + file_id),
                        "status_pair": opaque_trace_correlation("status-pair|" + (pair_id or "none")),
                    })
                job = getattr(status, "job_correlation", None)
                if type(job) is str and job.startswith("lftp-job:") and len(job) == 25 and \
                        all(character in "0123456789abcdef" for character in job[9:]):
                    row["job"] = job
                duplicate_count = raw_status_id_counts.get(file_id) \
                    if valid and isinstance(raw_status_id_counts, Mapping) else None
                duplicate = "d" if type(duplicate_count) is int and duplicate_count > 1 else \
                    "s" if type(duplicate_count) is int and duplicate_count == 1 else "u"
                if valid and isinstance(active_status_file_ids, (set, frozenset)) and \
                        isinstance(malformed_status_file_ids, (set, frozenset)):
                    filtered = "p" if file_id in active_status_file_ids and file_id not in malformed_status_file_ids \
                        else "f" if file_id in active_status_file_ids else "a"
                else:
                    filtered = "u"
                if valid and isinstance(consumed_map, Mapping):
                    consumed_row = consumed_map.get(file_id)
                    consumed_job = getattr(consumed_row, "job_correlation", None) \
                        if consumed_row is not None else None
                    consumed_job_known = type(consumed_job) is str and \
                        consumed_job.startswith("lftp-job:") and len(consumed_job) == 25 and \
                        all(character in "0123456789abcdef" for character in consumed_job[9:])
                    consumed = "a" if consumed_row is None else \
                        "u" if row["job"] == "u" * 25 or not consumed_job_known else \
                        "p" if consumed_job == row["job"] else "o"
                else:
                    consumed = "u"
                row["membership"] = filtered + consumed + duplicate
            except Exception:
                pass
            rows.append(row)

        publication_id = authority.get("publication_id")
        expected_version = authority.get("model_version")
        model = getattr(controller, "_Controller__model", None)
        lock = getattr(controller, "_Controller__model_lock", None)
        snapshot = getattr(controller, "_Controller__scan_authority_snapshot", None)
        local_reader = getattr(builder, "_ModelBuilder__local_file", None)
        remote_reader = getattr(builder, "_ModelBuilder__remote_file", None)
        model_reader = getattr(model, "published_file", None)

        def size_code(value: object) -> str:
            if type(value) is not int or value < 0:
                return "u"
            return "z" if value == 0 else "p"

        if model is not None and lock is not None and callable(model_reader) and \
                type(publication_id) is int and publication_id >= 0 and \
                isinstance(snapshot, dict) and type(snapshot.get("publication_id")) is int and \
                snapshot.get("publication_id") == publication_id and \
                type(expected_version) is int:
            try:
                with lock:
                    if getattr(controller, "_Controller__model", None) is model and \
                            getattr(model, "version", None) == expected_version:
                        for row in rows:
                            file_id, name, pair_id = row["id"], row["name"], row["pair"]
                            if not isinstance(file_id, str) or not isinstance(name, str) or \
                                    "/" in name or "\\" in name or not callable(local_reader) or \
                                    not callable(remote_reader):
                                continue
                            try:
                                local = local_reader(file_id)
                                remote = remote_reader(file_id)
                                row["source"] = ("p" if local is not None else "a") + \
                                    ("p" if remote is not None else "a")
                                model_file = model_reader(file_id)
                                source_only = local is None and remote is None
                                if model_file is None and source_only:
                                    fallback_id = ModelFile.build_file_id(file_id, pair_id)
                                    if fallback_id != file_id:
                                        model_file = model_reader(fallback_id)
                                if model_file is None:
                                    row["relation"] = "m"
                                    continue
                                model_id = getattr(model_file, "file_id", None)
                                model_name = getattr(model_file, "name", None)
                                if not isinstance(model_id, str) or not isinstance(model_name, str):
                                    continue
                                try:
                                    tracer = root_progress_tracer(getattr(
                                        getattr(controller, "_Controller__context", None), "breadcrumb_trace", None))
                                    if tracer is not None:
                                        tracer.record_numeric(opaque_trace_correlation(model_id), "publication", {
                                            "selected_bytes": model_file.transferred_size,
                                            "local_bytes": model_file.local_size, "remote_bytes": model_file.remote_size,
                                            "model_version": expected_version, "poll_correlation": poll_correlation,
                                            "status_source": status_source, "status_fresh": status_fresh,
                                            "status_healthy": status_healthy,
                                            "epoch": getattr(controller, "_Controller__progress_publication_epoch", None),
                                        })
                                except Exception:
                                    pass
                                row["size"] = "".join(size_code(getattr(model_file, key, None)) for key in (
                                    "remote_size", "local_size", "display_size_total",
                                ))
                                row["model_id"] = opaque_trace_correlation("published-root|" + model_id)
                                row["name_relation"] = "s" if name == model_name else "d"
                                local_present = getattr(model_file, "local_present", None)
                                remote_present = getattr(model_file, "remote_present", None)
                                row["model_presence"] = ("p" if local_present else "a") + \
                                    ("p" if remote_present else "a") if type(local_present) is bool and \
                                    type(remote_present) is bool else "uu"
                                row["relation"] = "s" if model_id == file_id else \
                                    "f" if source_only and model_id == ModelFile.build_file_id(file_id, pair_id) else "d"
                                presence = row["source"], row["model_presence"]
                                row["join"] = "a" if presence[0] == presence[1] and \
                                    presence[0] in {"pp", "pa", "ap", "aa"} else \
                                    "d" if presence[0] in {"pp", "pa", "ap", "aa"} and \
                                    presence[1] in {"pp", "pa", "ap", "aa"} else "u"
                            except Exception:
                                continue
            except Exception:
                pass

        safe_source = status_source if isinstance(status_source, str) and \
            status_source in _COMPLETION_GATE_LFTP_SOURCES else "unknown"
        correlation = opaque_trace_correlation(
            "scan-status-publication|{}|{}".format(publication_id, expected_version),
        )
        emitter.record(
            "model_updater", "scan_status_publication_join", {
                "schema": "scan_status_publication_join.v2",
                "pub": publication_id if type(publication_id) is int else None,
                "ver": expected_version if type(expected_version) is int else None,
                "raw": raw_count, "flt": filtered_count,
                "con": consumed_count, "rows": len(rows),
                "omitted": omitted, "sel": "raw_prefix_2_consumed_prefix_2",
                "poll": safe_source,
                "fresh": status_fresh if type(status_fresh) is bool else None,
                "health": status_healthy if type(status_healthy) is bool else None,
                "origin": "".join(cast(str, row["origin"]) for row in rows),
                "sz": "".join(cast(str, row["size"]) for row in rows),
                "job": "".join(cast(str, row["job"]) for row in rows),
                "rid": "".join(cast(str, row.get("status_id", no_id)) for row in rows),
                "pair": "".join(cast(str, row.get("status_pair", no_id)) for row in rows),
                "mem": "".join(cast(str, row["membership"]) for row in rows),
                "src": "".join(cast(str, row["source"]) for row in rows),
                "mid": "".join(cast(str, row["model_id"]) for row in rows),
                "name_rel": "".join(cast(str, row["name_relation"]) for row in rows),
                "msrc": "".join(cast(str, row["model_presence"]) for row in rows),
                "rel": "".join(cast(str, row["relation"]) for row in rows),
                "join": "".join(cast(str, row["join"]) for row in rows),
            }, stage="scan_authority", event_type="state_transition",
            category="scan.pair_join", level="info", corr_id=correlation,
            flow_id=correlation, trace_scope="flow",
        )

    def _completion_gate_trace_enabled(self, level: str = "info") -> bool:
        """Check the global trace gate before diagnostic-only marker reads."""
        breadcrumb_trace = getattr(
            getattr(self._controller, "_Controller__context", None), "breadcrumb_trace", None,
        )
        return _breadcrumb_effectively_enabled(breadcrumb_trace, "completion.gate", level)

    def _record_completion_gate_breadcrumb(
            self, file_id: str, message: str, details: dict[str, object],
            poll_correlation: Optional[str] = None,
            level: str = "info",
    ) -> None:
        """Emit bounded, identity-free completion-gate transitions when enabled."""
        breadcrumb_trace = getattr(
            getattr(self._controller, "_Controller__context", None), "breadcrumb_trace", None,
        )
        if breadcrumb_trace is None:
            return
        try:
            # This must precede correlation/signature work and every model
            # lookup performed by callers solely for diagnostics.
            if not _breadcrumb_effectively_enabled(breadcrumb_trace, "completion.gate", level):
                return
            safe_poll_correlation = _safe_lftp_status_poll_correlation(poll_correlation)
            if safe_poll_correlation is not None:
                details = dict(details)
                details["poll_correlation"] = safe_poll_correlation
            corr_id = "completion:{}".format(opaque_trace_correlation(file_id))
            signature_details = details
            # These semantic families can be interleaved with other gate
            # events. Keep their bounded signatures independent of unrelated
            # messages and poll join metadata; public details remain intact.
            signature_key = corr_id
            if message == "completion_retirement_not_detected":
                signature_key = "{}:{}".format(corr_id, message)
                signature_details = {
                    key: details.get(key) for key in (
                        "decision", "reason", "previous_active", "current_active",
                        "poll_source", "poll_fresh", "poll_healthy", "poll_eligible",
                        "status_membership",
                    )
                }
            elif message == "pending_completion_move_decision":
                signature_key = "{}:{}".format(corr_id, message)
                signature_details = {
                    key: details.get(key) for key in (
                        "schema", "stage", "decision", "reason",
                        "proof_source", "move_result",
                    )
                }
            elif message == "pending_completion_authority_wake":
                signature_key = "{}:{}".format(corr_id, message)
            elif message == "staging_collision_admission":
                signature_key = "{}:{}:{}".format(corr_id, message, details.get("site"))
            signature = json.dumps(
                {"message": message, "details": signature_details}, sort_keys=True,
            )
            previous_signature = self.__completion_gate_trace_signatures.get(signature_key)
            if previous_signature == signature:
                return
            self.__completion_gate_trace_signatures[signature_key] = signature
            self.__completion_gate_trace_signatures.move_to_end(signature_key)
            while len(self.__completion_gate_trace_signatures) > self._COMPLETION_GATE_TRACE_SIGNATURE_LIMIT:
                self.__completion_gate_trace_signatures.popitem(last=False)
            breadcrumb_trace.record(
                "model_updater", message, details,
                stage="completion_gate", event_type="diagnostic",
                category="completion.gate", level=level, corr_id=corr_id,
                flow_id=safe_poll_correlation,
                trace_scope="flow",
            )
        except Exception:
            logger = getattr(self._controller, "logger", None)
            if logger is not None:
                logger.debug("Ignoring completion-gate breadcrumb failure", exc_info=True)

    def _evict_recent_completion_snapshots(
            self, evict_snapshots: Callable[..., object], completed_file_ids: set[str], *,
            reason: str, poll_correlation: Optional[str] = None,
            retired_identity_sources: Optional[Mapping[str, str]] = None,
            checkpoint_scan: object = None,
            checkpoint_retired_at: Optional[datetime] = None,
            **eviction_kwargs: object,
    ) -> None:
        """Run the existing completion eviction and report its bounded evidence."""
        trace_enabled = False
        try:
            trace_enabled = self._completion_gate_trace_enabled()
        except Exception:
            pass

        def read_snapshot_identities() -> tuple[str, Optional[dict[str, object]]]:
            if not trace_enabled:
                return "disabled", None
            try:
                model_builder = getattr(self._controller, "_Controller__model_builder", None)
                reader = getattr(model_builder, "recent_live_transfer_snapshot_identities", None)
                if not callable(reader):
                    return "unavailable", None
                result = reader(completed_file_ids)
            except Exception:
                return "read_error", None
            if not isinstance(result, dict):
                return "invalid_result", None
            return "succeeded", result

        before_status, before = read_snapshot_identities()
        eviction_failed = False
        try:
            evict_snapshots(completed_file_ids, **eviction_kwargs)
        except Exception:
            eviction_failed = True
            raise
        finally:
            if trace_enabled:
                try:
                    after_status, after = read_snapshot_identities()
                    retired_identities = eviction_kwargs.get("retired_job_identities")
                    preserve_file_ids = eviction_kwargs.get("preserve_file_ids")
                    release_file_ids = eviction_kwargs.get("release_resumable_checkpoint_file_ids")

                    def identity_state(
                            status: str, identities: Optional[dict[str, object]], file_id: str,
                    ) -> str:
                        if status != "succeeded" or identities is None:
                            return "unknown"
                        return "present" if file_id in identities else "not_reported"

                    def identity_relation(
                            status: str, identities: Optional[dict[str, object]], file_id: str,
                            expected: object,
                    ) -> str:
                        if status != "succeeded" or identities is None:
                            return "unknown"
                        observed = identities.get(file_id)
                        if observed is None:
                            return "not_reported"
                        if not (
                                isinstance(expected, tuple) and len(expected) == 2 and
                                type(expected[0]) is int and expected[0] >= 0 and
                                isinstance(expected[1], str) and bool(expected[1])):
                            return "retired_identity_unavailable"
                        return "matching" if observed == expected else "different"

                    def job_correlation(identity: object) -> Optional[str]:
                        if isinstance(identity, tuple) and len(identity) == 2 and \
                                type(identity[0]) is int and identity[0] >= 0 and \
                                isinstance(identity[1], str) and identity[1]:
                            return opaque_trace_correlation("{}:{}".format(identity[0], identity[1]))
                        return None

                    for file_id in sorted(completed_file_ids):
                        expected = retired_identities.get(file_id) \
                            if isinstance(retired_identities, dict) else None
                        identity_source = retired_identity_sources.get(file_id) \
                            if isinstance(retired_identity_sources, Mapping) else None
                        if identity_source not in {
                                "pre_poll_status", "builder_snapshot", "caller_provided",
                        }:
                            identity_source = "unknown"
                        checkpoint_state, checkpoint_freshness = self._completion_root_checkpoint(
                            file_id, checkpoint_scan, checkpoint_retired_at,
                        )
                        if reason == "lifecycle_release" and isinstance(release_file_ids, set) and \
                                file_id in release_file_ids:
                            # This path is reached only after the existing
                            # fresh active-scan predicate accepted the exact
                            # pending root's sidecar.
                            checkpoint_state = "sidecar_ready"
                        before_presence = identity_state(before_status, before, file_id)
                        after_presence = identity_state(after_status, after, file_id)
                        before_relation = identity_relation(before_status, before, file_id, expected)
                        after_relation = identity_relation(after_status, after, file_id, expected)
                        if eviction_failed:
                            outcome = "failed"
                        elif before_status != "succeeded" or after_status != "succeeded":
                            outcome = "unknown"
                        elif before_relation == "matching" and after_presence == "not_reported":
                            outcome = "matching_snapshot_removed"
                        elif before_relation == "matching" and after_relation == "matching":
                            outcome = "matching_snapshot_retained"
                        elif before_relation == "different" and after_relation == "different":
                            outcome = "different_job_retained"
                        elif before_presence == "not_reported":
                            outcome = "no_snapshot_identity_reported"
                        else:
                            outcome = "state_observed"

                        self._record_completion_gate_breadcrumb(
                            file_id,
                            "completion_live_snapshot_eviction",
                            {
                                "schema": "completion_live_snapshot_eviction.v1",
                                "reason": reason,
                                "snapshot_read_before": before_status,
                                "snapshot_before": before_presence,
                                "retired_job_relation_before": before_relation,
                                "snapshot_read_after": after_status,
                                "snapshot_after": after_presence,
                                "retired_job_relation_after": after_relation,
                                "eviction_result": "failed" if eviction_failed else "completed",
                                "outcome": outcome,
                                "preserve_requested": isinstance(preserve_file_ids, set) and
                                file_id in preserve_file_ids,
                                "release_requested": isinstance(release_file_ids, set) and
                                file_id in release_file_ids,
                                "retired_job_type": self._completion_retired_job_type(expected),
                                "retired_identity_source": identity_source,
                                "root_checkpoint_state": checkpoint_state,
                                "root_checkpoint_freshness": checkpoint_freshness,
                                "retired_job_correlation": job_correlation(expected),
                            },
                            poll_correlation=poll_correlation,
                        )
                except Exception:
                    pass

    @staticmethod
    def _completion_retired_job_type(identity: object) -> str:
        if not isinstance(identity, tuple) or len(identity) != 2 or \
                type(identity[0]) is not int or identity[0] < 0 or \
                not isinstance(identity[1], str) or not identity[1]:
            return "unknown"
        known_types = {
            LftpJobStatus.Type.PGET.value: "pget",
            LftpJobStatus.Type.GET.value: "get",
            LftpJobStatus.Type.MIRROR.value: "mirror",
        }
        return known_types.get(identity[1], "other")

    @staticmethod
    def _completion_root_checkpoint(
            file_id: str, scan: object, retired_at: Optional[datetime] = None,
    ) -> tuple[str, str]:
        """Summarize only an exact root row from the already-consumed scan."""
        if scan is None:
            return "unknown", "unknown"
        failed = getattr(scan, "failed", None)
        if type(failed) is not bool:
            return "unknown", "unknown"
        if failed:
            return "unknown", "failed"
        scan_time = getattr(scan, "scan_started_at", None)
        if not isinstance(scan_time, datetime):
            return "unknown", "unknown"
        if not isinstance(retired_at, datetime):
            freshness = "unknown"
        else:
            freshness = "stale" if scan_time <= retired_at else "fresh"
        rows = getattr(scan, "files", None)
        if not isinstance(rows, (list, tuple)):
            return "unknown", freshness
        if len(rows) > 4:
            return "unknown", freshness
        matches = []
        for index, row in enumerate(rows):
            if index >= 4:
                break
            name = getattr(row, "name", None)
            pair_id = getattr(row, "path_pair_id", None)
            if isinstance(name, str) and (pair_id is None or isinstance(pair_id, str)) and \
                    ModelFile.build_file_id(name, pair_id) == file_id:
                matches.append(row)
                if len(matches) > 1:
                    return "unknown", freshness
        if len(matches) != 1:
            return "unknown", freshness
        sidecar = getattr(matches[0], "status_sidecar_ready", None)
        if type(sidecar) is not bool:
            return "unknown", freshness
        return ("sidecar_ready" if sidecar else "no_sidecar"), freshness

    @staticmethod
    def _completion_gate_state_name(file: object) -> str:
        """Return only the finite state vocabulary used by completion diagnostics."""
        state = getattr(file, "state", None)
        if not isinstance(state, ModelFile.State):
            return "unknown"
        name = state.name.lower()
        return name if name in {
            "default", "queued", "downloading", "downloaded", "extracting",
            "extracted", "deleted",
        } else "unknown"

    def _record_completion_gate_presentation_transition(
            self, old_file: ModelFile, new_file: ModelFile,
            published_before: Optional[ModelFile], published_after: Optional[ModelFile],
            publication_decision: dict[str, object], details: dict[str, object],
            poll_correlation: Optional[str] = None,
    ) -> None:
        """Record an incomplete root returning to DEFAULT in the published Model."""
        if self._completion_gate_state_name(published_before) != "downloading" or \
                self._completion_gate_state_name(published_after) != "default" or \
                not isinstance(published_after, ModelFile) or published_after.parent is not None:
            return
        transferred = published_after.transferred_size
        transferred_positive = type(transferred) is int and transferred > 0
        if published_after.complete_local_coverage is not False:
            return
        if published_after.explicitly_stopped is False:
            level = "warning"
        elif published_after.explicitly_stopped is True and transferred_positive:
            level = "info"
        else:
            return
        event_details = dict(details)
        event_details["publication_decision"] = publication_decision
        self._record_completion_gate_breadcrumb(
            published_after.file_id,
            "completion_gate_presentation_transition",
            {
                "schema": "completion_gate_presentation_transition.v1",
                "old_state": "downloading",
                "new_state": "default",
                **event_details,
            },
            poll_correlation=poll_correlation,
            level=level,
        )

    def _record_completion_floor_decision(
            self, file_id: str, decision: str, reason: str, floor_present: Optional[bool],
            poll_correlation: Optional[str] = None,
    ) -> None:
        """Record one direct floor lifecycle decision without retaining its cause."""
        if decision not in {"invalidated", "reset", "refused"} or reason not in {
                "replacement_identity", "lifecycle_release", "explicit_stop", "zero_local",
                "missing_local",
        }:
            return
        self._record_completion_gate_breadcrumb(
            file_id,
            "completion_floor_decision",
            {
                "schema": "completion_floor_decision.v1",
                "decision": decision,
                "reason": reason,
                "floor_present": floor_present,
            },
            poll_correlation=poll_correlation,
        )

    def _record_root_progress_decision(
            self, identity: object, *, outcome: str, reason: str,
            decision: str, target_count: int = 0,
    ) -> None:
        """Record one deduplicated active-delta/full-build decision."""
        context = getattr(self._controller, "_Controller__context", None)
        tracer = root_progress_tracer(getattr(context, "breadcrumb_trace", None))
        if tracer is None or not tracer.enabled("debug"):
            return
        model = getattr(self._controller, "_Controller__model", None)
        model_version = getattr(model, "version", None)
        tracer.record(
            identity,
            "decision",
            {
                "decision": decision,
                "outcome": outcome,
                "reason": reason,
                "target_count": max(0, min(target_count, 128)),
                "model_version": model_version if type(model_version) is int else None,
            },
        )

    def begin_final_move_local_root_invalidation(
            self, root_name: str, path_pair_id: Optional[str], generation: int,
    ) -> Optional[int]:
        """Open a local-root invalidation for one physical move attempt."""
        accumulator = _ensure_progressive_scan_state(self._controller, "local")
        return accumulator.begin_root_invalidation(path_pair_id, root_name, generation)

    def finish_final_move_local_root_invalidation(
            self, root_name: str, path_pair_id: Optional[str], token: int, mutated: bool,
            completed_at: Optional[datetime] = None,
    ) -> None:
        """Commit or cancel exactly one local-root physical move attempt."""
        accumulator = _ensure_progressive_scan_state(self._controller, "local")
        accumulator.finish_root_invalidation(path_pair_id, root_name, token, mutated, completed_at)

    def confirm_local_delete(self, file_id: str, path_pair_id: Optional[str]) -> bool:
        """Fence one confirmed delete against the scanner's current session/work."""
        process = getattr(self._controller, "_Controller__local_scan_process", None)
        session_token = getattr(process, "session_token", None)
        generation = getattr(process, "generation", None)

        def observed(result: bool) -> bool:
            try:
                if not self._completion_gate_trace_enabled():
                    return result
                identity = json.loads(file_id)
                if not isinstance(identity, list) or len(identity) != 2 or \
                        identity[0] != path_pair_id or not isinstance(identity[1], str) or \
                        ModelFile.build_file_id(identity[1], identity[0]) != file_id:
                    return result
                segments = identity[1].replace("\\", "/").split("/")
                if any(segment in ("", ".", "..") for segment in segments):
                    return result
                known_generation = type(generation) is int and generation >= 0
                self._record_completion_gate_breadcrumb(
                    ModelFile.build_file_id(segments[0], path_pair_id),
                    "confirmed_local_delete_source",
                    {
                        "schema": "confirmed_local_delete_source.v1",
                        "delete_confirmed": True,
                        "fence_result": result,
                        "target_scope": "exact_root" if len(segments) == 1 else "nested_path",
                        "local_scan_binding_known": isinstance(session_token, str) and bool(session_token),
                        "local_generation_known": known_generation,
                        "local_generation": generation if known_generation else None,
                    },
                )
            except Exception:
                pass
            return result

        try:
            identity = json.loads(file_id)
        except (TypeError, ValueError):
            return observed(False)
        if not isinstance(identity, list) or len(identity) != 2 or \
                identity[0] != path_pair_id or not isinstance(identity[1], str) or \
                ModelFile.build_file_id(identity[1], identity[0]) != file_id:
            return observed(False)
        relative_path = identity[1].replace("\\", "/")
        path_segments = tuple(relative_path.split("/"))
        if not path_segments or any(segment in ("", ".", "..") for segment in path_segments):
            return observed(False)
        root_name = path_segments[0]
        descendant_segments = path_segments[1:]
        existing_accumulator = getattr(
            self._controller, "_Controller__progressive_local_scan_state", None,
        )
        if isinstance(existing_accumulator, _ProgressiveScanAccumulator):
            existing_accumulator.prune_confirmed_local_deletion(
                path_pair_id, root_name, descendant_segments,
            )
        reconciler = getattr(self._controller, "_Controller__progressive_joint_reconciler", None)
        if isinstance(reconciler, _JointProgressiveReconciler):
            reconciler.prune_confirmed_local_deletion(
                path_pair_id, root_name, descendant_segments,
            )

        if not isinstance(session_token, str) or not session_token or \
                type(generation) is not int or generation < 0:
            return observed(False)
        accumulator = _ensure_progressive_scan_state(self._controller, "local", eager=True)
        return observed(accumulator.confirm_local_deletion(
            path_pair_id, root_name, descendant_segments, generation, session_token,
        ))

    @staticmethod
    def _preserve_pending_completion_progress_floor(
        old_file: ModelFile,
        new_file: ModelFile,
        pending_completion_file_ids: set[str],
        presentation_floor_file_ids: Optional[set[str]] = None,
        committed_publication_file_ids: Optional[set[str]] = None,
    ) -> None:
        """Keep a pending completion row from publishing a lower checkpoint.

        The LFTP job can disappear before the local scan observes the final
        staging file.  During that handoff the rebuilt model may briefly carry
        zero/unknown progress, which would make listener/SSE consumers regress
        the row even though the transfer has not been reset.  Keep the prior
        model checkpoint for the canonical pending identity while leaving the
        newly-built state and all other flags untouched.
        """
        ModelUpdater._apply_pending_completion_progress_floor(
            new_file,
            pending_completion_file_ids,
            old_file.download_progress,
            old_file.transferred_size,
            presentation_floor_file_ids,
            committed_publication_file_ids,
        )

    @staticmethod
    def _apply_pending_completion_progress_floor(
        new_file: ModelFile,
        pending_completion_file_ids: set[str],
        previous_download_progress: Optional[int],
        previous_transferred_size: Optional[int],
        presentation_floor_file_ids: Optional[set[str]] = None,
        committed_publication_file_ids: Optional[set[str]] = None,
    ) -> None:
        """Apply a stored pending-completion checkpoint to a rebuilt file."""
        if new_file.file_id not in pending_completion_file_ids:
            return

        # Stop/zero are lifecycle boundaries, not lower checkpoints from the
        # retired transfer.  The caller removes the stored floor as well;
        # this guard keeps compatibility callers from resurrecting it while
        # the pending identity is being discarded.
        if ModelUpdater._pending_completion_floor_reset(new_file):
            return

        # A pending completion can be invalidated when a healthy local scan
        # proves that the file reset/disappeared.  Keep that genuine reset
        # visible instead of copying the prior transfer checkpoint into the
        # model that will be retained after the pending identity is cleared.
        if new_file.state == ModelFile.State.DEFAULT and new_file.local_size is None:
            return

        if previous_download_progress is not None and (
            new_file.download_progress is None
            or new_file.download_progress < previous_download_progress
        ):
            new_file.download_progress = previous_download_progress

        if new_file.remote_size is not None and new_file.transferred_size is not None and \
                new_file.transferred_size > new_file.remote_size:
            new_file.transferred_size = new_file.remote_size

        if previous_transferred_size is not None:
            transferred_floor = previous_transferred_size
            if new_file.remote_size is not None:
                transferred_floor = min(transferred_floor, new_file.remote_size)
                if (
                    new_file.transferred_size is not None
                    and new_file.transferred_size > new_file.remote_size
                ):
                    new_file.transferred_size = new_file.remote_size
            if (
                new_file.transferred_size is None
                or new_file.transferred_size < transferred_floor
            ):
                new_file.transferred_size = transferred_floor

        # Completion floors retain the last coherent byte checkpoint while a
        # fresh local scan catches up. LFTP's rounded percent can disagree
        # with that checkpoint, so derive display progress from the retained
        # bytes whenever the remote total is authoritative.
        if new_file.remote_size is not None:
            if new_file.remote_size > 0 and new_file.transferred_size is not None:
                derived_progress = int(round(
                    (new_file.transferred_size * 100) / new_file.remote_size
                ))
                # Only an actual controller-owned publication record is an
                # already committed user-visible snapshot. A later
                # diagnostic denominator may legitimately describe an
                # incomplete candidate, but it must not publish a lower
                # percentage before that transaction reaches a terminal/reset
                # boundary. Compatibility presentation floors still retain
                # lifecycle state below, but do not get this percentage rule.
                new_file.download_progress = (
                    max(
                        derived_progress,
                        previous_download_progress if previous_download_progress is not None else 0,
                    )
                    if committed_publication_file_ids is not None and
                    new_file.file_id in committed_publication_file_ids
                    else derived_progress
                )
            elif new_file.remote_size == 0:
                # A zero-byte remote root has no meaningful pending-transfer
                # percentage; avoid carrying a stale live percentage forward.
                new_file.download_progress = None

        # Display-union values are publication-only, but must follow a raw
        # pending-completion floor applied above. Preserve the local-only byte
        # delta without ever feeding it back into lifecycle arbitration.
        if new_file.display_size_total is not None and new_file.remote_size is not None:
            local_only_delta = max(new_file.display_size_total - new_file.remote_size, 0)
            new_file.display_transferred_size = min(
                (new_file.transferred_size or 0) + local_only_delta,
                new_file.display_size_total,
            )

        # A candidate may lose the status-backed DOWNLOADING state while the
        # physical completion proof is still pending.  Keep an accepted live
        # overlay's presentation lifecycle visible through that source
        # replacement; Local Only still wins in the web-visible-state helper.
        if presentation_floor_file_ids is not None and \
                new_file.file_id in presentation_floor_file_ids and \
                new_file.state == ModelFile.State.DEFAULT and \
                (new_file.transferred_size or 0) > 0 and \
                not new_file.complete_local_coverage:
            new_file.state = ModelFile.State.DOWNLOADING

    @staticmethod
    def _merge_pending_completion_progress_floor(
        previous: Optional[tuple[Optional[int], Optional[int]]],
        current: tuple[Optional[int], Optional[int]],
    ) -> tuple[Optional[int], Optional[int]]:
        """Keep the greatest accepted raw counters for one pending identity."""
        if previous is None:
            return current
        previous_progress, previous_transferred = previous
        current_progress, current_transferred = current
        return (
            max(value for value in (previous_progress, current_progress) if value is not None)
            if previous_progress is not None or current_progress is not None else None,
            max(value for value in (previous_transferred, current_transferred) if value is not None)
            if previous_transferred is not None or current_transferred is not None else None,
        )

    @staticmethod
    def _pending_completion_floor_reset(new_file: ModelFile) -> bool:
        """Recognize explicit stop/zero evidence that revokes a retired floor."""
        if new_file.explicitly_stopped:
            return True
        if new_file.remote_size is None or new_file.remote_size <= 0:
            return False
        # A replacement's zero live counters are not physical reset proof:
        # global candidate composition may have already retired the accepted
        # overlay.  Local absence is authoritative reset evidence; a distinct
        # new LFTP identity is retired earlier by
        # ``_clear_replaced_pending_completion_floors``.
        return new_file.local_size == 0

    @staticmethod
    def _pending_completion_provenance_identity(
        controller: _ControllerCoreAccess, file_id: str,
    ) -> Optional[tuple[int, str]]:
        """Read the stale identity before pending-completion cleanup mutates it."""
        identities = getattr(
            controller, "_Controller__pending_completion_progress_floor_identities", None,
        )
        if isinstance(identities, dict) and file_id in identities:
            identity = identities[file_id]
        else:
            publication = getattr(
                controller, "_Controller__pending_completion_publications", {},
            ).get(file_id)
            identity = publication.job_identity \
                if isinstance(publication, _PendingCompletionPublication) else None
        if isinstance(identity, tuple) and len(identity) == 2 and \
                type(identity[0]) is int and identity[0] >= 0 and \
                isinstance(identity[1], str) and identity[1]:
            return identity
        return None

    @staticmethod
    def _clear_pending_completion_progress_floor(
        controller: _ControllerCoreAccess, file_id: str,
    ) -> None:
        """Clear the floor and its retirement identity at a lifecycle boundary."""
        expected_identity = ModelUpdater._pending_completion_provenance_identity(
            controller, file_id,
        )
        getattr(
            controller, "_Controller__pending_completion_progress_floors", {},
        ).pop(file_id, None)
        getattr(
            controller, "_Controller__pending_completion_progress_floor_identities", {},
        ).pop(file_id, None)
        getattr(
            controller, "_Controller__pending_completion_progress_floor_overlay_ids", set(),
        ).discard(file_id)
        getattr(
            controller, "_Controller__pending_completion_publications", {},
        ).pop(file_id, None)
        ModelUpdater._clear_published_file_job_identity(
            controller, file_id, expected_identity,
        )

    @staticmethod
    def _clear_published_file_job_identity(
        controller: _ControllerCoreAccess, file_id: str,
        expected_job_identity: Optional[tuple[int, str]],
    ) -> None:
        """Clear one consumed Model identity only if it still matches."""
        if not isinstance(expected_job_identity, tuple) or len(expected_job_identity) != 2 or \
                type(expected_job_identity[0]) is not int or expected_job_identity[0] < 0 or \
                not isinstance(expected_job_identity[1], str) or not expected_job_identity[1]:
            return
        model = getattr(controller, "_Controller__model", None)
        clear_provenance = getattr(model, "clear_published_file_job_identity_if_matches", None)
        if callable(clear_provenance):
            model_lock = getattr(controller, "_Controller__model_lock", None)
            try:
                if model_lock is not None and callable(getattr(model_lock, "__enter__", None)):
                    with model_lock:
                        clear_provenance(file_id, expected_job_identity)
                else:
                    clear_provenance(file_id, expected_job_identity)
            except (AttributeError, TypeError):
                pass

    @staticmethod
    def _invalidate_pending_completion_progress_floor(
        controller: _ControllerCoreAccess, file_id: str,
    ) -> None:
        """Retire a floor while blocking old-model counters from re-seeding it."""
        expected_identity = ModelUpdater._pending_completion_provenance_identity(
            controller, file_id,
        )
        getattr(
            controller, "_Controller__pending_completion_progress_floors", {},
        ).pop(file_id, None)
        identities = getattr(
            controller, "_Controller__pending_completion_progress_floor_identities", None,
        )
        if isinstance(identities, dict):
            identities[file_id] = None
        getattr(
            controller, "_Controller__pending_completion_progress_floor_overlay_ids", set(),
        ).discard(file_id)
        getattr(
            controller, "_Controller__pending_completion_publications", {},
        ).pop(file_id, None)
        ModelUpdater._clear_published_file_job_identity(
            controller, file_id, expected_identity,
        )

    @staticmethod
    def _pending_completion_progress_floor_invalidated(
        controller: _ControllerCoreAccess, file_id: str,
    ) -> bool:
        """Whether a replacement boundary has blocked old candidate counters."""
        identities = getattr(
            controller, "_Controller__pending_completion_progress_floor_identities", None,
        )
        return isinstance(identities, dict) and file_id in identities and identities[file_id] is None

    @staticmethod
    def _pending_completion_publication_file_ids(
        controller: _ControllerCoreAccess, pending_file_ids: set[str],
    ) -> set[str]:
        """Return pending identities with an accepted retained projection.

        This is deliberately independent of the live Model overlay.  The
        overlay can be retired by a global candidate before that candidate's
        incomplete scan state is published; the controller-owned record is
        the single handoff authority until completion or a lifecycle reset.
        """
        publications = getattr(
            controller, "_Controller__pending_completion_publications", {},
        )
        if not isinstance(publications, dict):
            return set()
        return {
            file_id for file_id, publication in publications.items()
            if file_id in pending_file_ids and
            isinstance(publication, _PendingCompletionPublication) and
            isinstance(publication.job_identity, tuple) and
            len(publication.job_identity) == 2 and
            type(publication.job_identity[0]) is int and
            publication.job_identity[0] >= 0 and
            isinstance(publication.job_identity[1], str) and
            bool(publication.job_identity[1]) and
            not ModelUpdater._pending_completion_progress_floor_invalidated(
                controller, file_id,
            )
        }

    def _capture_pending_completion_progress_floor(
        self,
        file_id: str,
        retired_job_identity: Optional[tuple[int, str]],
        overlays: Mapping[str, ActiveProgressOverlay],
        overlay_identities: Mapping[str, tuple[int, str]],
        *,
        poll_correlation: Optional[str] = None,
        poll_source: str = "unknown",
        retired_identity_resolution: str = "caller_provided",
        retired_identity_source: Optional[str] = None,
        latest_active_scan: object = None,
    ) -> tuple[Optional[tuple[Optional[int], Optional[int]]], bool, Optional[tuple[int, str]]]:
        """Capture accepted live counters before retirement evicts their source."""
        retired_identity_valid = (
            isinstance(retired_job_identity, tuple) and len(retired_job_identity) == 2 and
            type(retired_job_identity[0]) is int and retired_job_identity[0] >= 0 and
            isinstance(retired_job_identity[1], str) and bool(retired_job_identity[1])
        )
        retired_identity_state = (
            "available" if retired_identity_valid else
            "absent" if retired_job_identity is None else "invalid"
        )
        if retired_identity_state == "absent" and \
                retired_identity_resolution == "snapshot_lookup_failed":
            retired_identity_state = "unknown_after_lookup_failure"
        overlay_state = "absent"
        overlay_progress_present = False
        overlay_transferred_size_present = False
        published_lookup = "not_attempted"
        published_candidate = "not_evaluated"
        published_identity = None
        published_identity_relation = "unknown"
        published_file_shape = "not_attempted"
        published_terminal_mirror = False
        published_eligibility = "unknown"
        published_display_union = "unknown"
        published_coverage = "unknown"
        capture_source = "none"
        try:
            capture_diagnostic_metadata_enabled = self._completion_gate_trace_enabled()
        except Exception:
            capture_diagnostic_metadata_enabled = False

        def record_capture(outcome: str) -> None:
            if not self._completion_gate_trace_enabled():
                return
            identity_source = retired_identity_source
            if identity_source not in {
                    "pre_poll_status", "builder_snapshot", "caller_provided",
            }:
                identity_source = "unknown"
            publications = getattr(
                self._controller, "_Controller__pending_completion_publications", None,
            )
            publication = publications.get(file_id) \
                if isinstance(publications, dict) else None
            retired_at = publication.retired_at \
                if isinstance(publication, _PendingCompletionPublication) else None
            checkpoint_state, checkpoint_freshness = self._completion_root_checkpoint(
                file_id, latest_active_scan, retired_at,
            )
            def job_correlation(identity: object) -> Optional[str]:
                if isinstance(identity, tuple) and len(identity) == 2 and \
                        type(identity[0]) is int and identity[0] >= 0 and \
                        isinstance(identity[1], str) and identity[1]:
                    return opaque_trace_correlation("{}:{}".format(identity[0], identity[1]))
                return None

            self._record_completion_gate_breadcrumb(
                file_id,
                "completion_progress_floor_capture",
                {
                    "schema": "completion_progress_floor_capture.v1",
                    "poll_source": poll_source
                    if isinstance(poll_source, str) and
                    poll_source in _COMPLETION_GATE_LFTP_SOURCES else "unknown",
                    "retired_identity_resolution": retired_identity_resolution
                    if isinstance(retired_identity_resolution, str) and
                    retired_identity_resolution in {
                        "caller_provided", "snapshot_reader_unavailable",
                        "snapshot_lookup_succeeded", "snapshot_lookup_failed",
                    } else "unknown",
                    "retired_identity_state": retired_identity_state,
                    "retired_job_type": self._completion_retired_job_type(retired_job_identity),
                    "retired_identity_source": identity_source,
                    "root_checkpoint_state": checkpoint_state,
                    "root_checkpoint_freshness": checkpoint_freshness,
                    "overlay_state": overlay_state,
                    "overlay_progress_present": overlay_progress_present,
                    "overlay_transferred_size_present": overlay_transferred_size_present,
                    "published_lookup": published_lookup,
                    "published_candidate": published_candidate,
                    "published_identity_relation": published_identity_relation,
                    "published_file_shape": published_file_shape,
                    "published_eligibility": published_eligibility,
                    "published_display_union": published_display_union,
                    "published_coverage": published_coverage,
                    "retired_job_correlation": job_correlation(retired_job_identity),
                    "published_job_correlation": job_correlation(published_identity),
                    "capture_source": capture_source,
                    "outcome": outcome,
                },
                poll_correlation=poll_correlation,
            )

        overlay = overlays.get(file_id)
        overlay_identity = overlay_identities.get(file_id)
        if isinstance(overlay, ActiveProgressOverlay):
            if not (
                    isinstance(overlay_identity, tuple) and len(overlay_identity) == 2 and
                    type(overlay_identity[0]) is int and overlay_identity[0] >= 0 and
                    isinstance(overlay_identity[1], str) and overlay_identity[1]
            ):
                overlay_state = "identity_invalid"
                record_capture("overlay_identity_invalid")
                return None, False, None
            if retired_job_identity is not None and overlay_identity != retired_job_identity:
                overlay_state = "identity_mismatch"
                record_capture("overlay_identity_mismatch")
                return None, False, None
            overlay_progress_present = type(overlay.download_progress) is int
            overlay_transferred_size_present = type(overlay.transferred_size) is int
            if overlay_progress_present or overlay_transferred_size_present:
                overlay_state = "accepted"
                capture_source = "overlay"
                record_capture("overlay_accepted")
                return (
                    (overlay.download_progress, overlay.transferred_size),
                    True,
                    overlay_identity or retired_job_identity,
                )
            overlay_state = "counters_missing"

        # LFTP retirement can be observed after the active overlay was
        # deliberately retired by a local-only publication.  That published
        # snapshot is still a committed browser-visible result of the exact
        # job being retired, not a fresh ModelBuilder inference.  Promote it
        # into the same pending-completion record so the next candidate cannot
        # replace Local Only 100% with an incomplete DEFAULT/Stopped row.
        #
        # Keep this deliberately narrow: a real retired identity, a local-only
        # effective record, and a terminal local-only progress value are all
        # required.  Ordinary DEFAULT base files remain diagnostic input only.
        if retired_identity_valid:
            model = getattr(self._controller, "_Controller__model", None)
            published_reader = getattr(model, "published_file_with_job_identity", None)
            if callable(published_reader):
                try:
                    model_lock = getattr(self._controller, "_Controller__model_lock", None)
                    if model_lock is not None and callable(getattr(model_lock, "__enter__", None)):
                        with model_lock:
                            published_result = published_reader(file_id)
                    else:
                        published_result = published_reader(file_id)
                    if isinstance(published_result, tuple) and len(published_result) == 2:
                        published, published_identity = published_result
                        published_lookup = "returned_valid_shape"
                    else:
                        published = None
                        published_identity = None
                        published_lookup = "returned_invalid_shape"
                except (AttributeError, TypeError, ValueError):
                    published = None
                    published_identity = None
                    published_lookup = "error"
                published_terminal_mirror = isinstance(published, ModelFile) and (
                    retired_job_identity[1] == "mirror" and published.is_dir and
                    published.full_path == published.name and
                    ModelFile.build_file_id(published.name, published.path_pair_id) == file_id and
                    published.state == ModelFile.State.DOWNLOADING and
                    published.download_progress == 100 and
                    type(published.transferred_size) is int and
                    type(published.remote_size) is int and published.remote_size > 0 and
                    published.transferred_size >= published.remote_size
                )
                if capture_diagnostic_metadata_enabled:
                    try:
                        if published_lookup != "returned_valid_shape":
                            published_file_shape = "unknown"
                        elif published is None:
                            published_file_shape = "absent"
                        elif not isinstance(published, ModelFile):
                            published_file_shape = "invalid"
                        else:
                            published_file_shape = "model_file"
                            display_size = published.display_size_total
                            display_transferred = published.display_transferred_size
                            published_display_union = (
                                "present" if display_size is not None and display_transferred is not None else
                                "partial" if display_size is not None or display_transferred is not None else
                                "absent"
                            )
                            coverage_value = published.complete_local_coverage
                            published_coverage = (
                                "complete" if coverage_value is True else
                                "incomplete" if coverage_value is False else
                                "unknown"
                            )
                            published_eligibility = (
                                "eligible"
                                if not published.explicitly_stopped and published.local_present and
                                (not published.remote_has_transferable_content or published_terminal_mirror) and
                                published.download_progress == 100
                                else "ineligible"
                            )
                    except Exception:
                        published_file_shape = "unknown"
                        published_eligibility = "unknown"
                        published_display_union = "unknown"
                        published_coverage = "unknown"
                if published_lookup == "returned_valid_shape":
                    published_identity_relation = (
                        "missing" if published_identity is None else
                        "matching" if published_identity == retired_job_identity else
                        "different"
                    )
                    if published is None and published_identity is None:
                        published_candidate = "absent"
                    elif published_identity != retired_job_identity:
                        published_candidate = "identity_mismatch"
                    elif not isinstance(published, ModelFile):
                        published_candidate = "invalid_model_file"
                    elif published.explicitly_stopped:
                        published_candidate = "explicitly_stopped"
                    elif not published.local_present:
                        published_candidate = "not_local_present"
                    elif published.remote_has_transferable_content and not published_terminal_mirror:
                        published_candidate = "transferable_remote_content"
                    elif published.download_progress != 100:
                        published_candidate = "nonterminal_progress"
                    else:
                        published_candidate = "eligible"
                if published_candidate == "eligible":
                    capture_source = "published_snapshot"
                    record_capture("published_snapshot_accepted")
                    return (
                        (published.download_progress, published.transferred_size),
                        True,
                        retired_job_identity,
                    )
            else:
                published_lookup = "unavailable"
        if retired_identity_state in {"absent", "unknown_after_lookup_failure"}:
            outcome = (
                "no_retired_identity" if retired_identity_state == "absent" else
                "retired_identity_lookup_failed"
            )
        elif retired_identity_state == "invalid":
            outcome = "retired_identity_invalid"
        elif published_lookup == "unavailable":
            outcome = "published_reader_unavailable"
        elif published_lookup == "error":
            outcome = "published_lookup_error"
        elif published_lookup == "returned_invalid_shape":
            outcome = "published_result_invalid_shape"
        elif published_candidate == "absent":
            outcome = "published_snapshot_absent"
        elif published_candidate == "identity_mismatch":
            outcome = "published_identity_mismatch"
        else:
            outcome = "published_snapshot_ineligible"
        record_capture(outcome)

        # Never synthesize a completion projection from an arbitrary base
        # ModelFile: it may now be Local Only/DEFAULT after the accepted
        # projection was retired.  Only the Model-owned active projection or
        # its identity-paired committed published snapshot can authorize the
        # handoff.
        return None, False, None

    def _clear_replaced_pending_completion_floors(
        self, statuses: Iterable[LftpJobStatus],
        poll_correlation: Optional[str] = None,
    ) -> None:
        """Drop a retired floor when a distinct active LFTP identity returns."""
        controller = self._controller
        if not isinstance(statuses, (list, tuple)):
            statuses = tuple(statuses)
        retained = getattr(controller, "_Controller__transient_final_sources", None)
        if isinstance(retained, dict):
            owners = [status for status in statuses
                      if status.state in (LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING)]
            exact_ids = {getattr(status, "file_id", None) for status in owners}
            unscoped_names = {getattr(status, "name", None) for status in owners
                              if getattr(status, "path_pair_id", None) is None}
            for file_id, item in tuple(retained.items()):
                if file_id in exact_ids or item[0].name in unscoped_names:
                    retained.pop(file_id, None)
            _sync_transient_final_sources(controller)
        retirements = getattr(controller, "_Controller__pending_regular_retirements", None)
        if isinstance(retirements, dict):
            for status in statuses:
                if status.state not in (LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING):
                    continue
                file_id = getattr(status, "file_id", None)
                record = retirements.get(file_id)
                if isinstance(record, tuple) and len(record) == 9 and isinstance(record[3], tuple) and \
                        type(status.id) is int and status.id >= record[3][0]:
                    retirements.pop(file_id, None)
                    getattr(controller, "_Controller__pending_regular_proofs", {}).pop(file_id, None)
        floors = getattr(controller, "_Controller__pending_completion_progress_floors", None)
        identities = getattr(
            controller, "_Controller__pending_completion_progress_floor_identities", None,
        )
        if not isinstance(floors, dict) or not isinstance(identities, dict):
            return
        pending_ids = {
            ModelFile.build_file_id(file_name, path_pair_id)
            for file_name, path_pair_id, _ in getattr(
                controller, "_Controller__pending_completion_file_names", set(),
            )
        }
        for status in statuses:
            if status.state not in (LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING):
                continue
            file_id = getattr(status, "file_id", None)
            if file_id not in pending_ids:
                continue
            retired_identity = identities.get(file_id)
            if not isinstance(retired_identity, tuple) or len(retired_identity) != 2 or \
                    type(retired_identity[0]) is not int or not isinstance(retired_identity[1], str):
                continue
            if type(status.id) is not int or status.id <= retired_identity[0]:
                # LFTP status IDs are monotonic for real jobs.  In particular,
                # a late older row must not revoke the retired job's floor.
                # Synthetic queued rows use negative IDs and are not proof of
                # a replacement; wait for the acknowledged job identity.
                continue
            current_identity = (status.id, status.type.value)
            if current_identity != retired_identity:
                self._record_completion_floor_decision(
                    file_id, "invalidated", "replacement_identity", file_id in floors,
                    poll_correlation=poll_correlation,
                )
                self._invalidate_pending_completion_progress_floor(controller, file_id)

    def _revoke_stale_model_published_provenance(
            self, statuses_by_file_id: Mapping[str, object],
    ) -> None:
        """Revoke older Model publication identities before retirement capture."""
        model = getattr(self._controller, "_Controller__model", None)
        revoke = getattr(model, "clear_published_file_job_identity_if_replaced", None)
        if not callable(revoke):
            return
        model_lock = getattr(self._controller, "_Controller__model_lock", None)

        def revoke_statuses() -> None:
            for file_id, status in statuses_by_file_id.items():
                if not isinstance(file_id, str) or getattr(status, "state", None) not in (
                        LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING,
                ):
                    continue
                status_id = getattr(status, "id", None)
                status_type = getattr(getattr(status, "type", None), "value", None)
                if type(status_id) is not int or status_id < 0 or \
                        not isinstance(status_type, str) or not status_type:
                    continue
                revoke(file_id, (status_id, status_type))

        try:
            if model_lock is not None and callable(getattr(model_lock, "__enter__", None)):
                with model_lock:
                    revoke_statuses()
            else:
                revoke_statuses()
        except (AttributeError, TypeError):
            pass

    @staticmethod
    def _get_exclude_patterns(controller: _ControllerCoreAccess) -> str:
        exclude_patterns = getattr(controller, "_Controller__exclude_patterns", None)
        if isinstance(exclude_patterns, str):
            return exclude_patterns
        config = getattr(getattr(controller, "_Controller__context", None), "config", None)
        general = getattr(config, "general", None)
        exclude_patterns = getattr(general, "exclude_patterns", "")
        return exclude_patterns if isinstance(exclude_patterns, str) else ""

    def sync_persist_to_all_builders(self):
        controller = self._controller
        persist = controller._Controller__persist
        move_failure_counts = getattr(persist, "move_failure_counts", {})
        max_move_failures = getattr(controller, "_Controller__MAX_MOVE_FAILURES", 4)
        path_pair_ids = set(getattr(controller, "_Controller__path_pairs_by_id", {}).keys())
        controller._Controller__model_builder.set_downloaded_files(
            self._filter_keys_for_model_builder(controller._Controller__persist.downloaded_file_names, path_pair_ids)
        )
        downloaded_timestamps = getattr(persist, "downloaded_timestamps", {})
        controller._Controller__model_builder.set_downloaded_timestamps({
            file_id: timestamp
            for file_id, timestamp in downloaded_timestamps.items()
            if self._normalize_scoped_persist_key(file_id, path_pair_ids) == file_id
        })
        controller._Controller__model_builder.set_extracted_files(
            self._filter_keys_for_model_builder(
                controller._Controller__persist.extracted_file_names,
                path_pair_ids,
            )
        )
        controller._Controller__model_builder.set_stopped_files(
            self._filter_keys_for_model_builder(
                controller._Controller__persist.stopped_file_names,
                path_pair_ids,
            )
        )
        persisted_display_floors = getattr(persist, "display_progress_floors", None)
        set_display_floors = getattr(
            controller._Controller__model_builder, "set_persisted_display_progress_floors", None,
        )
        if isinstance(controller._Controller__model_builder, ModelBuilder) and \
                isinstance(persisted_display_floors, dict) and callable(set_display_floors):
            set_display_floors({
                file_id: floor
                for file_id, floor in persisted_display_floors.items()
                if self._normalize_scoped_persist_key(file_id, path_pair_ids) == file_id
            })
        if hasattr(persist, "move_failure_counts"):
            canonical_move_failure_ids = self._filter_keys_for_model_builder(
                set(move_failure_counts), path_pair_ids
            )
            controller._Controller__model_builder.set_move_failed_files(
                {
                    file_id for file_id, count in move_failure_counts.items()
                    if file_id in canonical_move_failure_ids and count >= max_move_failures
                }
            )
        if hasattr(persist, "final_move_succeeded_file_names"):
            controller._Controller__model_builder.set_final_move_succeeded_files(
                self._filter_keys_for_model_builder(
                    controller._final_move_succeeded_files_for_model(),
                    path_pair_ids,
                )
            )

    @staticmethod
    def _filter_keys_for_model_builder(keys: set[str], path_pair_ids: set[str]) -> set[str]:
        return {
            key for key in keys
            if ModelUpdater._normalize_scoped_persist_key(key, path_pair_ids) == key
        }

    @staticmethod
    def _canonical_scoped_persist_key(key: str) -> str | None:
        if not isinstance(key, str):
            return None
        try:
            parsed = json.loads(key)
        except (TypeError, ValueError):
            parsed = None
        if (
            isinstance(parsed, list)
            and len(parsed) == 2
            and isinstance(parsed[0], str)
            and isinstance(parsed[1], str)
            and key == ModelFile.build_file_id(parsed[1], parsed[0])
        ):
            return key

        return None

    @classmethod
    def _normalize_scoped_persist_key(cls, key: str, path_pair_ids: set[str]) -> str | None:
        """Accept canonical active model identities at runtime, and nothing else."""
        canonical = cls._canonical_scoped_persist_key(key)
        if canonical is not None:
            parsed_pair_id = json.loads(canonical)[0]
            return canonical if parsed_pair_id in path_pair_ids else None
        if not path_pair_ids and key == ModelFile.build_file_id(key, None):
            return key
        return None

    @classmethod
    def _safe_stale_marker_ids(
        cls,
        markers: set[str],
        active_model_ids: set[str],
        active_model_names: set[str],
        pending_ids: set[str],
        path_pair_ids: set[str],
    ) -> set[str]:
        stale: set[str] = set()
        for marker in markers:
            normalized_marker = cls._normalize_scoped_persist_key(marker, path_pair_ids)
            if normalized_marker is not None:
                if normalized_marker not in active_model_ids and normalized_marker not in pending_ids:
                    stale.add(marker)
                continue
            canonical_marker = cls._canonical_scoped_persist_key(marker)
            if canonical_marker is not None:
                path_pair_id = json.loads(canonical_marker)[0]
                # Disabled/removed pairs are retained as canonical history so
                # re-enabling the same pair restores only its own state.
                if path_pair_id not in path_pair_ids:
                    continue
                if canonical_marker not in active_model_ids and canonical_marker not in pending_ids:
                    stale.add(marker)
                continue
            # Legacy KEY_SEP/UUID-colon/bare forms cannot be matched after the
            # persistence boundary, even when their basename appears live.
            stale.add(marker)
        return stale

    @classmethod
    def _has_unmatched_canonical_marker(
            cls,
            markers: set[str],
            active_model_ids: set[str],
            pending_ids: set[str],
            path_pair_ids: set[str],
    ) -> bool:
        """Whether lifecycle cleanup needs a descendant identity census."""
        return any(
            (normalized_marker := cls._normalize_scoped_persist_key(marker, path_pair_ids)) is not None and
            normalized_marker not in active_model_ids and normalized_marker not in pending_ids
            for marker in markers
        )

    @staticmethod
    def _rendered_descendant_file_ids(model: Model) -> set[str]:
        """Collect the current candidate's descendants in one bounded walk."""
        descendant_ids: set[str] = set()
        frontier = [
            child
            for root_file_id in model.get_file_ids()
            for child in model.get_file(root_file_id).get_children()
        ]
        while frontier:
            file = frontier.pop()
            descendant_ids.add(file.file_id)
            frontier.extend(file.get_children())
        return descendant_ids

    def _handle_lftp_completion_detection(
        self,
        current_downloading_file_names: list[tuple[str, str | None, str | None]],
        should_process_completion_detection: bool,
        retired_queue_dispatches: set[tuple[str, Optional[str], Optional[str]]] | None = None,
        *,
        defer_snapshot_eviction: bool = False,
        retired_job_identities: Optional[Mapping[str, tuple[int, str]]] = None,
        retired_identity_resolution: str = "caller_provided",
        lftp_status_poll_authoritative: Optional[bool] = None,
        lftp_status_snapshot_fresh: Optional[bool] = None,
        lftp_status_poll_healthy: Optional[bool] = None,
        lftp_status_source: Optional[str] = None,
        lftp_status_poll_correlation: Optional[str] = None,
        completion_status_membership_by_file_id: Optional[Mapping[str, Mapping[str, object]]] = None,
        retired_identity_sources: Optional[Mapping[str, str]] = None,
        latest_active_scan: object = None,
    ) -> tuple[set[str], set[str], dict[str, tuple[int, str]]]:
        controller = self._controller
        current_downloading_file_names_set = set(current_downloading_file_names)
        previous_downloading_file_names = controller._Controller__prev_downloading_file_names
        completion_trace_enabled = self._completion_gate_trace_enabled()
        poll_authoritative = bool(
            should_process_completion_detection
            if lftp_status_poll_authoritative is None
            else lftp_status_poll_authoritative
        )
        poll_snapshot_fresh = bool(
            True if lftp_status_snapshot_fresh is None else lftp_status_snapshot_fresh
        )
        poll_healthy = bool(
            should_process_completion_detection
            if lftp_status_poll_healthy is None
            else lftp_status_poll_healthy
        )
        poll_source = (
            lftp_status_source
            if lftp_status_source in _COMPLETION_GATE_LFTP_SOURCES
            else "unknown"
        )
        poll_correlation = _safe_lftp_status_poll_correlation(
            lftp_status_poll_correlation,
        )

        def record_decision(
                entry: tuple[str, Optional[str], Optional[str]],
                message: str,
                *,
                decision: str,
                reason: str,
                local_scan_forced: bool,
        ) -> None:
            private_target = _private_status_join_target()
            if private_target:
                try:
                    name, pair_id, _ = entry
                    file_id = ModelFile.build_file_id(name, pair_id)
                    if file_id == private_target:
                        _private_status_join(controller, file_id, "completion_decision", {
                            "poll": poll_correlation, "epoch": getattr(controller, "_Controller__progress_publication_epoch", None),
                            "pair_ref": opaque_trace_correlation(pair_id), "decision": decision,
                            "reason": reason, "previous_active": entry in previous_downloading_file_names,
                            "current_active": entry in current_downloading_file_names_set,
                            "poll_authoritative": poll_authoritative, "poll_fresh": poll_snapshot_fresh,
                            "poll_healthy": poll_healthy, "poll_source": poll_source,
                        })
                except Exception:
                    _private_status_join_incomplete(controller, private_target, "completion_decision")
            # Gate before file-id/correlation and payload work. The existing
            # completion.gate helper owns opaque correlation, bounded dedupe,
            # and tracer-failure isolation.
            if not completion_trace_enabled:
                return
            name, path_pair_id, _ = entry
            file_id = ModelFile.build_file_id(name, path_pair_id)
            marker_observed = False
            marker_checker = getattr(controller, "_Controller__is_explicitly_stopped", None)
            if callable(marker_checker):
                try:
                    marker_observed = bool(marker_checker(name, path_pair_id))
                except Exception:
                    marker_observed = False
            details = {
                # Avoid the collector's credential-key redaction token while
                # retaining the completion poll authority signal.
                "poll_eligible": poll_authoritative,
                "poll_fresh": poll_snapshot_fresh,
                "poll_healthy": poll_healthy,
                "poll_source": poll_source,
                "previous_active": entry in previous_downloading_file_names,
                "current_active": entry in current_downloading_file_names_set,
                "decision": decision,
                "reason": reason,
                "marker_observed": marker_observed,
                "local_scan_forced": local_scan_forced,
                "retirement_cause": reason if reason in {
                    "lftp_job_finished", "explicit_stop", "still_active",
                    "completion_detection_not_authoritative",
                } else "unknown",
                "pending_transition": (
                    "registered" if decision == "pending" else
                    "cleared" if decision == "excluded" else
                    "retained"
                ),
                "physical_proof": "unknown",
                "explicit_stop": marker_observed,
                "terminal_outcome": (
                    "stopped" if marker_observed else
                    "deferred" if decision in {"blocked", "pending", "no_retirement"} else
                    "unknown"
                ),
                # A forced scan is only a request; no health or freshness is
                # established until a result is consumed by a later update.
                "scan_health": "requested" if local_scan_forced else "unknown",
                "scan_freshness": "unknown",
            }
            if decision == "pending" and local_scan_forced:
                try:
                    details["scan_pair_ref"] = _scan_pair_trace_token(path_pair_id)
                except Exception:
                    # The optional join must not alter completion retirement.
                    pass
            if message == "completion_retirement_not_detected":
                membership = completion_status_membership_by_file_id.get(file_id) \
                    if isinstance(completion_status_membership_by_file_id, Mapping) else None
                status_membership = {
                    "schema": "completion_status_membership.v1",
                    "provenance_available": isinstance(membership, Mapping),
                    "raw_status_state": "unknown",
                    "post_filter_status_state": "unknown",
                    "displayed_status_state": "unknown",
                    "pending_dispatch_member": False,
                    "raw_duplicate_member": False,
                    "duplicate_retained_running": False,
                    "completion_consumed_running": False,
                }
                if isinstance(membership, Mapping):
                    status_membership.update(membership)
                details["status_membership"] = status_membership
            if decision == "pending":
                details["registration_source"] = "lftp_job_finished"
            self._record_completion_gate_breadcrumb(
                file_id,
                message,
                details,
                poll_correlation=poll_correlation,
            )

        if not should_process_completion_detection or not poll_authoritative:
            # Retain the existing early return and state behavior, but expose
            # why an observed retirement could not be considered authoritative.
            blocked_file_names = previous_downloading_file_names - current_downloading_file_names_set
            if retired_queue_dispatches:
                blocked_file_names.update(retired_queue_dispatches)
            for entry in sorted(blocked_file_names, key=_completion_entry_sort_key):
                record_decision(
                    entry,
                    "completion_retirement_blocked",
                    decision="blocked",
                    reason="completion_detection_not_authoritative",
                    local_scan_forced=False,
                )
            return set(), set(), {}

        just_completed_file_names = previous_downloading_file_names - current_downloading_file_names_set
        for entry in sorted(
                previous_downloading_file_names & current_downloading_file_names_set,
                key=_completion_entry_sort_key,
        ):
            record_decision(
                entry,
                "completion_retirement_not_detected",
                decision="no_retirement",
                reason="still_active",
                local_scan_forced=False,
            )
        # A prompt-accepted GET can finish before LFTP emits its first RUNNING
        # row. Controller has already reconciled the absent queue intent
        # against a fresh healthy idle snapshot; feed that exact identity into
        # the same pending-completion registration path as a normal retired
        # RUNNING job. It is still only a candidate: scan authority and the
        # physical staging proof gate any move below.
        if retired_queue_dispatches:
            just_completed_file_names.update(retired_queue_dispatches)
        explicitly_stopped_file_names = {
            file_name for file_name in just_completed_file_names
            if controller._Controller__is_explicitly_stopped(file_name[0], file_name[1])
        }
        for entry in sorted(explicitly_stopped_file_names, key=_completion_entry_sort_key):
            record_decision(
                entry,
                "completion_retirement_excluded",
                decision="excluded",
                reason="explicit_stop",
                local_scan_forced=False,
            )
        just_completed_file_names -= explicitly_stopped_file_names
        deferred_snapshot_eviction: tuple[set[str], set[str], dict[str, tuple[int, str]]] = (
            set(), set(), {},
        )
        if just_completed_file_names:
            completed_path_pair_ids: set[Optional[str]] = set()
            completed_file_ids: set[str] = set()
            for name, path_pair_id, path_pair_name in sorted(
                    just_completed_file_names, key=_completion_entry_sort_key,
            ):
                file_id = ModelFile.build_file_id(name, path_pair_id)
                completed_file_ids.add(file_id)
                completed_path_pair_ids.add(path_pair_id)
                controller.logger.info(
                    "Download completion pending (LFTP job finished): {}".format(
                        file_id
                    )
                )
                record_decision(
                    (name, path_pair_id, path_pair_name),
                    "completion_pending_registered",
                    decision="pending",
                    reason="lftp_job_finished",
                    local_scan_forced=True,
                )
            controller._Controller__pending_completion_file_names.update(just_completed_file_names)
            # Exact retired job authority is independent of whether a UI floor
            # or overlay happened to be available at this transition.
            retirements = getattr(controller, "_Controller__pending_regular_retirements", None)
            if not isinstance(retirements, dict):
                retirements = {}
                controller._Controller__pending_regular_retirements = retirements
            if poll_authoritative and poll_snapshot_fresh and poll_healthy and poll_source == "fresh_healthy":
                lifecycle_epochs = getattr(controller, "_Controller__transfer_lifecycle_epochs", {})
                pairs = getattr(controller, "_Controller__path_pairs_by_id", {})
                staging_paths = getattr(controller, "_Controller__path_pair_staging_paths", {})
                for name, pair_id, _ in just_completed_file_names:
                    file_id = ModelFile.build_file_id(name, pair_id)
                    identity = (retired_job_identities or {}).get(file_id)
                    if not isinstance(identity, tuple) or len(identity) != 2 or type(identity[0]) is not int or \
                            identity[0] < 0 or identity[1] != "pget" or not isinstance(name, str) or \
                            not name or name in (".", "..") or os.path.basename(name) != name or \
                            "/" in name or "\\" in name:
                        continue
                    pair = pairs.get(pair_id) if pair_id is not None and isinstance(pairs, dict) else None
                    final_root = getattr(pair, "local_path", None) if pair_id is not None else \
                        getattr(controller, "_Controller__legacy_local_path", None)
                    staging_root = staging_paths.get(pair_id) if pair_id is not None and isinstance(staging_paths, dict) else \
                        getattr(controller, "_Controller__staging_path", None)
                    epoch = lifecycle_epochs.get(file_id, 0) if isinstance(lifecycle_epochs, dict) else None
                    if not isinstance(final_root, str) or not final_root or not isinstance(staging_root, str) or \
                            not staging_root or type(epoch) is not int or epoch < 0:
                        continue
                    retirements[file_id] = (file_id, name, pair_id, identity, datetime.now(), epoch,
                                            final_root, staging_root, getattr(controller, "_Controller__path_pair_refresh_generation", None))
            pending_authority_rebuild_ids = getattr(
                controller, "_Controller__pending_completion_authority_rebuild_ids", None,
            )
            if isinstance(pending_authority_rebuild_ids, set):
                pending_authority_rebuild_ids.difference_update(completed_file_ids)
            preserve_overlay_file_ids: set[str] = set()
            live_model = getattr(controller, "_Controller__model", None)
            overlay_snapshot_reader = getattr(live_model, "active_progress_overlays_snapshot", None)
            live_overlay_snapshot: dict[str, ActiveProgressOverlay] = {}
            live_overlay_identity_snapshot: dict[str, tuple[int, str]] = {}
            if callable(overlay_snapshot_reader):
                try:
                    model_lock = getattr(controller, "_Controller__model_lock", None)
                    if model_lock is not None and callable(getattr(model_lock, "__enter__", None)):
                        with model_lock:
                            snapshot = overlay_snapshot_reader()
                            identity_reader = getattr(
                                live_model, "active_progress_overlay_job_identities_snapshot", None,
                            )
                            identity_snapshot = identity_reader() \
                                if callable(identity_reader) else {}
                    else:
                        snapshot = overlay_snapshot_reader()
                        identity_reader = getattr(
                            live_model, "active_progress_overlay_job_identities_snapshot", None,
                        )
                        identity_snapshot = identity_reader() \
                            if callable(identity_reader) else {}
                    if isinstance(snapshot, dict):
                        live_overlay_snapshot = snapshot
                    if isinstance(identity_snapshot, dict):
                        live_overlay_identity_snapshot = identity_snapshot
                except Exception:
                    live_overlay_snapshot = {}
                    live_overlay_identity_snapshot = {}
            for name, path_pair_id, _ in just_completed_file_names:
                file_id = ModelFile.build_file_id(name, path_pair_id)
                if isinstance(live_overlay_snapshot.get(file_id), ActiveProgressOverlay):
                    preserve_overlay_file_ids.add(file_id)
            pending_floors = getattr(
                controller, "_Controller__pending_completion_progress_floors", None,
            )
            if not isinstance(pending_floors, dict):
                pending_floors = {}
                controller._Controller__pending_completion_progress_floors = pending_floors
            pending_floor_identities = getattr(
                controller,
                "_Controller__pending_completion_progress_floor_identities",
                None,
            )
            if not isinstance(pending_floor_identities, dict):
                pending_floor_identities = {}
                controller._Controller__pending_completion_progress_floor_identities = \
                    pending_floor_identities
            pending_overlay_ids = getattr(
                controller, "_Controller__pending_completion_progress_floor_overlay_ids", None,
            )
            if not isinstance(pending_overlay_ids, set):
                pending_overlay_ids = set()
                controller._Controller__pending_completion_progress_floor_overlay_ids = pending_overlay_ids
            pending_publications = getattr(
                controller, "_Controller__pending_completion_publications", None,
            )
            if not isinstance(pending_publications, dict):
                pending_publications = {}
                controller._Controller__pending_completion_publications = pending_publications
            for name, path_pair_id, _ in just_completed_file_names:
                file_id = ModelFile.build_file_id(name, path_pair_id)
                retired_identity = (retired_job_identities or {}).get(file_id)
                retired_identity_source = retired_identity_sources.get(file_id) \
                    if completion_trace_enabled and isinstance(retired_identity_sources, Mapping) else None
                current_floor, overlay_sourced, floor_identity = self._capture_pending_completion_progress_floor(
                    file_id,
                    retired_identity,
                    live_overlay_snapshot,
                    live_overlay_identity_snapshot,
                    poll_correlation=poll_correlation,
                    poll_source=poll_source,
                    retired_identity_resolution=retired_identity_resolution,
                    retired_identity_source=retired_identity_source,
                    latest_active_scan=latest_active_scan if completion_trace_enabled else None,
                )
                if current_floor is None:
                    continue
                pending_floors[file_id] = self._merge_pending_completion_progress_floor(
                    pending_floors.get(file_id), current_floor,
                )
                if floor_identity is not None:
                    pending_floor_identities[file_id] = floor_identity
                if overlay_sourced:
                    pending_overlay_ids.add(file_id)
                merged_floor = pending_floors.get(file_id)
                if merged_floor is not None and overlay_sourced and floor_identity is not None:
                    pending_publications[file_id] = _PendingCompletionPublication(
                        ActiveProgressOverlay(merged_floor[0], merged_floor[1], None, None),
                        floor_identity,
                        datetime.now(),
                    )
            if defer_snapshot_eviction:
                deferred_snapshot_eviction = (
                    completed_file_ids,
                    preserve_overlay_file_ids,
                    dict(retired_job_identities or {}),
                )
            else:
                evict_snapshots = controller._Controller__model_builder.evict_recent_live_transfer_snapshots_for_completed_file_ids
                eviction_kwargs: dict[str, object] = {}
                if preserve_overlay_file_ids:
                    eviction_kwargs["preserve_file_ids"] = preserve_overlay_file_ids
                # An empty identity map is meaningful: lookup uncertainty must
                # fail closed instead of falling back to legacy name-only
                # eviction. Omit this keyword only for compatibility callers
                # that do not participate in identity-aware handoff.
                eviction_kwargs["retired_job_identities"] = dict(retired_job_identities or {})
                self._evict_recent_completion_snapshots(
                    evict_snapshots,
                    completed_file_ids,
                    reason="retirement_immediate",
                    poll_correlation=poll_correlation,
                    retired_identity_sources=retired_identity_sources,
                    checkpoint_scan=latest_active_scan if completion_trace_enabled else None,
                    **eviction_kwargs,
                )
            if None in completed_path_pair_ids:
                force_scan_with_caller(controller._Controller__local_scan_process, caller="transfer_retirement")
            else:
                for path_pair_id in sorted(
                        completed_path_pair_ids, key=_completion_optional_sort_key,
                ):
                    force_scan_with_caller(controller._Controller__local_scan_process, path_pair_id, caller="transfer_retirement")
        controller._Controller__prev_downloading_file_names = current_downloading_file_names_set
        return deferred_snapshot_eviction

    def _reconcile_malformed_status_rechecks(
            self, previous_statuses: Sequence[LftpJobStatus], raw_statuses: Sequence[LftpJobStatus],
            previous_marker_ids: set[str], latest_scan: object, status_source: str,
            fresh_healthy: bool,
    ) -> dict[str, LftpJobStatus]:
        """Keep only a previously accepted job's ownership while rechecking its checkpoint."""
        controller = self._controller
        markers = controller._Controller__malformed_status_only_file_ids
        scanner = controller._Controller__active_scan_process
        session = getattr(scanner, "session_token", None)
        generation = getattr(scanner, "generation", None)
        if session != self.__active_scan_observed_session:
            self.__active_scan_observed_session = session
            self.__active_scan_observed_generation = -1
        ordered_scan = isinstance(latest_scan, ScannerResult) and \
            type(session) is str and bool(session) and latest_scan.session_token == session and \
            type(generation) is int and generation >= 0 and \
            type(latest_scan.generation) is int and \
            latest_scan.generation > 0 and \
            self.__active_scan_observed_generation < latest_scan.generation <= generation
        if ordered_scan:
            self.__active_scan_observed_generation = latest_scan.generation
        if not markers and not self.__malformed_status_rechecks:
            return {}
        publication_epoch = getattr(controller, "_Controller__progress_publication_epoch", 0)
        lifecycle_epochs = getattr(controller, "_Controller__transfer_lifecycle_epochs", {})
        now = datetime.now()
        cache_expires = getattr(controller, "_Controller__lftp_status_cache_expires_at", None)
        retry_active = getattr(controller, "_Controller__lftp_status_poll_retry_active", False)
        if not isinstance(lifecycle_epochs, dict) or type(publication_epoch) is not int:
            self.__malformed_status_rechecks.clear()
            return {}
        def identity(status: object) -> Optional[tuple[int, str]]:
            if not isinstance(status, LftpJobStatus) or status.state != LftpJobStatus.State.RUNNING or \
                    status.type not in (LftpJobStatus.Type.GET, LftpJobStatus.Type.PGET) or \
                    type(status.id) is not int or status.id < 0:
                return None
            return status.id, status.type.value
        raw_by_id: dict[str, list[LftpJobStatus]] = {}
        for status in raw_statuses:
            raw_by_id.setdefault(status.file_id, []).append(status)
        previous_by_id: dict[str, list[LftpJobStatus]] = {}
        for status in previous_statuses:
            previous_by_id.setdefault(status.file_id, []).append(status)
        prior_active_ids = {
            ModelFile.build_file_id(name, pair_id)
            for name, pair_id, _ in controller._Controller__prev_downloading_file_names
        }
        valid_scan = ordered_scan and latest_scan.failed is False and \
            isinstance(latest_scan.scan_started_at, datetime) and latest_scan.scan_started_at.tzinfo is None and \
            latest_scan.scan_started_at <= now
        valid_cache_deadline = isinstance(cache_expires, datetime) and cache_expires.tzinfo is None and cache_expires > now
        cached_first_marker = status_source in {"cached_inflight", "cached_retry"} and retry_active is False
        if (fresh_healthy or cached_first_marker) and valid_scan and valid_cache_deadline:
            for file_id in markers - previous_marker_ids:
                rows = raw_by_id.get(file_id, [])
                prior = previous_by_id.get(file_id, [])
                if len(rows) != 1 or len(prior) != 1 or file_id not in prior_active_ids:
                    continue
                owner = identity(rows[0])
                epoch = lifecycle_epochs.get(file_id, 0)
                if owner is None or owner != identity(prior[0]) or type(epoch) is not int:
                    continue
                if not fresh_healthy:
                    witness = self.__fresh_lftp_ownership_witnesses.get(file_id)
                    if witness is None or witness.job_identity != owner or witness.lifecycle_epoch != epoch or \
                            witness.publication_epoch != publication_epoch or witness.scanner_session != session or \
                            witness.cache_expires_at != cache_expires:
                        continue
                try:
                    if controller._Controller__is_explicitly_stopped(rows[0].name, rows[0].path_pair_id):
                        continue
                except Exception:
                    continue
                self.__malformed_status_rechecks[file_id] = _MalformedStatusRecheck(
                    owner, epoch, publication_epoch, session, now, cache_expires, latest_scan.generation,
                )
        ownership_only: dict[str, LftpJobStatus] = {}
        for file_id, check in list(self.__malformed_status_rechecks.items()):
            rows = raw_by_id.get(file_id, [])
            epoch = lifecycle_epochs.get(file_id, 0)
            if file_id not in markers or session != check.scanner_session or epoch != check.lifecycle_epoch or \
                    publication_epoch != check.publication_epoch:
                self.__malformed_status_rechecks.pop(file_id, None)
                continue
            if status_source in {"cached_unhealthy", "fresh_unhealthy", "error_empty", "unhealthy_empty", "cached_error"} or \
                    retry_active is True:
                self.__malformed_status_rechecks.pop(file_id, None)
                continue
            if fresh_healthy and (len(rows) != 1 or identity(rows[0]) != check.job_identity):
                self.__malformed_status_rechecks.pop(file_id, None)
                continue
            if len(rows) != 1 or identity(rows[0]) != check.job_identity:
                continue
            status = rows[0]
            try:
                if controller._Controller__is_explicitly_stopped(status.name, status.path_pair_id):
                    self.__malformed_status_rechecks.pop(file_id, None)
                    continue
            except Exception:
                self.__malformed_status_rechecks.pop(file_id, None)
                continue
            if fresh_healthy and valid_cache_deadline:
                check.cache_expires_at = cache_expires
            cached_continuity = status_source in {"cached_retry", "cached_inflight"} and \
                retry_active is False and valid_cache_deadline and cache_expires == check.cache_expires_at
            if not fresh_healthy and not cached_continuity:
                self.__malformed_status_rechecks.pop(file_id, None)
                continue
            if ordered_scan and latest_scan.generation > check.scan_generation:
                # Empty, failed, malformed and stale observations are never
                # evidence that the checkpoint recovered.
                check.proof_generation = None
                if valid_scan and latest_scan.scan_started_at > check.requested_at and \
                        file_id not in latest_scan.malformed_status_only_file_ids and any(
                            isinstance(item, SystemFile) and
                            ModelFile.build_file_id(item.name, item.path_pair_id) == file_id and
                            item.status_sidecar_ready is True for item in latest_scan.files):
                    check.proof_generation = latest_scan.generation
            elif latest_scan is not None and not ordered_scan:
                check.proof_generation = None
            if fresh_healthy and check.proof_generation is not None:
                markers.discard(file_id)
                self.__malformed_status_rechecks.pop(file_id, None)
                continue
            if fresh_healthy or cached_continuity:
                # Construct a new row: neither raw counters nor child records
                # from the suspect checkpoint are given to Builder or Model.
                replacement = LftpJobStatus(status.id, status.type, status.state, status.name, "",
                                            status.remote_path, status.local_path)
                replacement.path_pair_id = status.path_pair_id
                replacement.path_pair_name = status.path_pair_name
                ownership_only[file_id] = replacement
        return ownership_only

    def _force_active_scan_for_stoppability(
        self,
        active_file_names: list[tuple[str, Optional[str], Optional[str]]],
        latest_active_scan: object = None,
        now: Optional[datetime] = None,
    ) -> None:
        """Wake the active scanner while a running transfer lacks its stop sidecar.

        The configured active-scan interval can be deliberately large. A
        newly running regular file still needs a bounded opportunity to expose
        its pget checkpoint, so retry at the same cadence as lftp's
        ``pget:save-status`` snapshots. Once the scan reports readiness (or the
        transfer is no longer active), the retry state is discarded.
        """
        controller = self._controller
        transfer_backend = getattr(controller, "_Controller__lftp", None)
        if getattr(transfer_backend, "backend_name", "lftp") == "rclone":
            # Rclone has no lftp pget status sidecar; checkpoint wakeups are
            # inapplicable and would otherwise become an endless retry loop.
            controller._Controller__active_scan_force_file_ids = set()
            controller._Controller__active_scan_ready_file_ids = set()
            controller._Controller__next_active_scan_force_at = None
            return
        active_ids = {
            ModelFile.build_file_id(name, path_pair_id)
            for name, path_pair_id, _ in active_file_names
        }
        pending_ids = getattr(controller, "_Controller__active_scan_force_file_ids", None)
        if not isinstance(pending_ids, set):
            pending_ids = set()
            controller._Controller__active_scan_force_file_ids = pending_ids

        ready_ids = getattr(controller, "_Controller__active_scan_ready_file_ids", None)
        if not isinstance(ready_ids, set):
            ready_ids = set()
            controller._Controller__active_scan_ready_file_ids = ready_ids
        ready_ids.intersection_update(active_ids)

        active_scan_failed = latest_active_scan is not None and bool(
            getattr(latest_active_scan, "failed", False)
        )
        healthy_observed_ids: set[str] = set()
        if active_scan_failed:
            # Recoverable/partial scans are not authoritative evidence for a
            # checkpoint. Invalidate current active readiness and retry after
            # the bounded cadence instead of trusting stale sidecar state.
            ready_ids.difference_update(active_ids)
        elif latest_active_scan is not None:
            observed_ids = {
                ModelFile.build_file_id(
                    scanned_file.name,
                    getattr(scanned_file, "path_pair_id", None),
                )
                for scanned_file in getattr(latest_active_scan, "files", []) or []
            } & active_ids
            healthy_observed_ids = observed_ids
            # A missing active scan result means the sidecar/path is not
            # currently observable; do not retain a stale stop-ready gate.
            ready_ids.intersection_update(observed_ids)
            for scanned_file in getattr(latest_active_scan, "files", []) or []:
                file_id = ModelFile.build_file_id(
                    scanned_file.name,
                    getattr(scanned_file, "path_pair_id", None),
                )
                if file_id not in active_ids:
                    continue
                if getattr(scanned_file, "is_dir", False) or getattr(
                    scanned_file, "status_sidecar_ready", False
                ):
                    ready_ids.add(file_id)
                else:
                    ready_ids.discard(file_id)

        # Directory transfers are stoppable without a pget sidecar. Apply
        # this invariant after scan-result invalidation so failed scans do not
        # turn directories into pointless checkpoint retries.
        current_model = getattr(controller, "_Controller__model", None)
        if current_model is not None:
            for file_id in active_ids:
                if file_id in healthy_observed_ids:
                    continue
                try:
                    model_file = current_model.get_file(file_id)
                except (AttributeError, ModelError):
                    continue
                if isinstance(model_file, ModelFile) and model_file.is_dir:
                    ready_ids.add(file_id)

        pending_ids.clear()
        pending_ids.update(active_ids - ready_ids)
        if not pending_ids:
            controller._Controller__next_active_scan_force_at = None
            return

        current_time = now if now is not None else datetime.now()
        next_force_at = getattr(controller, "_Controller__next_active_scan_force_at", None)
        if next_force_at is not None and current_time < next_force_at:
            return

        controller._Controller__active_scan_process.force_scan()
        controller._Controller__next_active_scan_force_at = (
            current_time + self._ACTIVE_SCAN_FORCE_INTERVAL
        )

    def update(self) -> None:
        """Run one model refresh bracketed by the optional trace cycle."""
        controller = self._controller
        self.__pending_fresh_lftp_ownership_witnesses = None
        child_candidate_trace_enabled = self.__child_finalization_candidate_trace_is_enabled()
        child_candidate_events: list[
            tuple[dict[str, object], Optional[str], Optional[str]]
        ] = []
        diagnostics = getattr(getattr(controller, "_Controller__context", None), "performance_diagnostics", None)
        model_builder = controller._Controller__model_builder
        trace_setup_started = None
        try:
            trace_setup_started = diagnostics.begin_duration(DURATION_MODEL_UPDATE_TRACE_SETUP) \
                if diagnostics is not None else None
        except Exception:
            pass
        try:
            cycle_id = getattr(controller, "_Controller__stop_resume_trace_cycle_id", 0) + 1
            controller._Controller__stop_resume_trace_cycle_id = cycle_id
            model_builder.begin_stop_resume_trace_cycle(cycle_id)
        finally:
            if diagnostics is not None:
                try:
                    diagnostics.finish_duration(DURATION_MODEL_UPDATE_TRACE_SETUP, trace_setup_started)
                except Exception:
                    pass
        build_triggered = False
        lineage_cycle_enabled = _controller_breadcrumb_effectively_enabled(controller, "model.progress", "debug")
        lineage_cycle_started_ns = time.monotonic_ns() if lineage_cycle_enabled else None
        lineage_cycle_correlation = _safe_lftp_status_poll_correlation(
            getattr(controller, "_Controller__lftp_status_poll_correlation", None)
        ) if lineage_cycle_enabled else None
        update_succeeded = False
        self.__progress_lineage_correlation = None
        set_publication_callback = getattr(controller._Controller__model, "set_version_publication_callback", None)
        if callable(set_publication_callback):
            set_publication_callback(None)
        work_state_lock = getattr(controller, "_Controller__work_state_lock", None)
        work_state_lock_released = work_state_lock is None
        try:
            # Relocation snapshots treat these runtime collections as one
            # coherent unit.  Hold the same outer lock across this update so
            # an alias switch cannot observe a halfway scan/status transition.
            if work_state_lock is None:
                build_triggered = self._update_once(
                    child_candidate_trace_enabled=child_candidate_trace_enabled,
                    child_candidate_events=child_candidate_events,
                )
                update_succeeded = True
            else:
                wait_breadcrumb = _ModelFinalizationBreadcrumbSpan(
                    controller, "update_lock_wait", lineage_cycle_correlation,
                    defer_recording=True, eager_entry=True,
                )
                hold_breadcrumb = _ModelFinalizationBreadcrumbSpan(
                    controller, "update_lock_hold", lineage_cycle_correlation,
                    defer_recording=True,
                )
                release_breadcrumb = _ModelFinalizationBreadcrumbSpan(
                    controller, "update_lock_release", lineage_cycle_correlation,
                    defer_recording=True,
                )
                for span in (wait_breadcrumb, hold_breadcrumb, release_breadcrumb):
                    span.prepare()
                wait_breadcrumb.__enter__()
                lock_wait_started = None
                try:
                    lock_wait_started = diagnostics.begin_duration(DURATION_MODEL_UPDATE_LOCK_WAIT) \
                        if diagnostics is not None else None
                except Exception:
                    pass
                try:
                    work_state_lock.acquire()
                except BaseException as error:
                    wait_breadcrumb.__exit__(type(error), error, error.__traceback__)
                    wait_breadcrumb.flush()
                    if diagnostics is not None:
                        try:
                            diagnostics.finish_duration(DURATION_MODEL_UPDATE_LOCK_WAIT, lock_wait_started)
                        except Exception:
                            pass
                    raise
                acquired_ns: Optional[int] = None
                acquired_cpu_ns: Optional[int] = None
                try:
                    acquired_ns = time.monotonic_ns()
                except BaseException:
                    pass
                try:
                    thread_clock = getattr(time, "thread_time_ns", None)
                    acquired_cpu_ns = thread_clock() if callable(thread_clock) else None
                except BaseException:
                    pass
                hold_breadcrumb_started = False
                work_exception: Optional[tuple[object, object, object]] = None
                try:
                    wait_breadcrumb.__exit__(
                        None, None, None,
                        boundary_ns=acquired_ns,
                        boundary_cpu_ns=acquired_cpu_ns,
                    )
                    if diagnostics is not None:
                        try:
                            diagnostics.finish_duration(DURATION_MODEL_UPDATE_LOCK_WAIT, lock_wait_started)
                        except Exception:
                            pass
                    lock_hold_started = None
                    try:
                        lock_hold_started = diagnostics.begin_duration(DURATION_MODEL_UPDATE_LOCK_HOLD) \
                            if diagnostics is not None else None
                    except Exception:
                        pass
                    hold_breadcrumb.__enter__(
                        boundary_ns=acquired_ns,
                        boundary_cpu_ns=acquired_cpu_ns,
                    )
                    hold_breadcrumb_started = True
                    try:
                        build_triggered = self._update_once(
                            child_candidate_trace_enabled=child_candidate_trace_enabled,
                            child_candidate_events=child_candidate_events,
                        )
                        update_succeeded = True
                    except BaseException as error:
                        work_exception = (type(error), error, error.__traceback__)
                        raise
                finally:
                    try:
                        release_breadcrumb.__enter__()
                    except BaseException:
                        pass
                    release_error: Optional[BaseException] = None
                    release_correlation_snapshot = None
                    released_ns: Optional[int] = None
                    released_cpu_ns: Optional[int] = None
                    try:
                        release_correlation_snapshot = getattr(
                            controller, "_Controller__lftp_status_poll_correlation", None,
                        )
                    except BaseException:
                        pass
                    try:
                        work_state_lock.release()
                    except BaseException as error:
                        release_error = error
                    if release_error is None:
                        work_state_lock_released = True
                        try:
                            released_ns = time.monotonic_ns()
                        except BaseException:
                            released_ns = None
                        try:
                            thread_clock = getattr(time, "thread_time_ns", None)
                            released_cpu_ns = thread_clock() if callable(thread_clock) else None
                        except BaseException:
                            released_cpu_ns = None
                    if release_error is None:
                        release_breadcrumb.set_correlation_snapshot(
                            release_correlation_snapshot,
                        )
                        if hold_breadcrumb_started:
                            hold_breadcrumb.__exit__(
                                *(work_exception or (None, None, None)),
                                boundary_ns=released_ns,
                                boundary_cpu_ns=released_cpu_ns,
                            )
                        release_breadcrumb.__exit__(
                            None, None, None,
                            boundary_ns=released_ns,
                            boundary_cpu_ns=released_cpu_ns,
                        )
                        if diagnostics is not None:
                            if hold_breadcrumb_started:
                                try:
                                    diagnostics.finish_duration(DURATION_MODEL_UPDATE_LOCK_HOLD, lock_hold_started)
                                except Exception:
                                    pass
                        wait_breadcrumb.flush()
                        if hold_breadcrumb_started:
                            hold_breadcrumb.flush()
                        release_breadcrumb.flush()
                    else:
                        release_breadcrumb.__exit__(
                            type(release_error), release_error, release_error.__traceback__,
                        )
                        raise release_error
        finally:
            if update_succeeded:
                if self.__pending_fresh_lftp_ownership_witnesses is not None:
                    self.__fresh_lftp_ownership_witnesses = self.__pending_fresh_lftp_ownership_witnesses
            else:
                self.__fresh_lftp_ownership_witnesses.clear()
            self.__pending_fresh_lftp_ownership_witnesses = None
            if work_state_lock_released:
                try:
                    self.__active_progress_trace.flush()
                except Exception:
                    pass
            if work_state_lock_released and child_candidate_events:
                self.__flush_child_finalization_candidate_events(child_candidate_events)
            # Keep the no-rebuild case observable and finish only after all
            # model listeners have seen the applied diff.
            trace_finalization_started = None
            try:
                trace_finalization_started = diagnostics.begin_duration(DURATION_MODEL_UPDATE_TRACE_FINALIZATION) \
                    if diagnostics is not None else None
            except Exception:
                pass
            try:
                with _ModelFinalizationBreadcrumbSpan(
                        controller, "final_publication", lineage_cycle_correlation,
                ):
                    model_builder.finish_stop_resume_trace_cycle(
                        controller._Controller__model,
                        build_triggered,
                    )
            except Exception:
                controller.logger.debug("Ignoring stop/resume trace finalization failure", exc_info=True)
            finally:
                if diagnostics is not None:
                    try:
                        diagnostics.finish_duration(DURATION_MODEL_UPDATE_TRACE_FINALIZATION, trace_finalization_started)
                    except Exception:
                            pass
                current_lineage_correlation = self.__progress_lineage_correlation
                if current_lineage_correlation is not None:
                    try:
                        raw_model_version = getattr(
                            controller._Controller__model, "version", None,
                        )
                        final_details: dict[str, object] = {
                            "outcome": "success" if update_succeeded else "failure",
                        }
                        if type(raw_model_version) is int and raw_model_version >= 0:
                            final_details["model_version"] = raw_model_version
                        _record_lftp_poll_join_breadcrumb(
                            controller, current_lineage_correlation,
                            "updater_finished", final_details,
                        )
                    except Exception:
                        pass
                if lineage_cycle_started_ns is not None and current_lineage_correlation is not None:
                    _record_progress_lineage_summary(
                        controller, current_lineage_correlation,
                        {"updater_cycle_duration_bucket": _progress_lineage_duration_bucket(
                            max(0, (time.monotonic_ns() - lineage_cycle_started_ns) // 1_000_000),
                        )},
                    )
                # Clear only after the summary has consumed the current span;
                # a stale token must never label the next updater cycle.
                self.__progress_lineage_correlation = None
                if callable(set_publication_callback):
                    try:
                        set_publication_callback(None)
                    except Exception:
                        pass

    def _update_once(
            self, *, child_candidate_trace_enabled: bool = False,
            child_candidate_events: Optional[
                list[tuple[dict[str, object], Optional[str], Optional[str]]]
            ] = None,
    ) -> bool:
        diagnostics = getattr(getattr(self._controller, "_Controller__context", None), "performance_diagnostics", None)
        stage_timer = _ModelUpdateStageTimer(diagnostics)
        stage_timer.switch(DURATION_MODEL_UPDATE_STATE_PREPARATION)
        succeeded = False
        try:
            result = self._update_once_impl(
                stage_timer,
                child_candidate_trace_enabled=child_candidate_trace_enabled,
                child_candidate_events=child_candidate_events,
            )
            succeeded = True
            return result
        finally:
            try:
                self.__active_progress_trace.finish(self._controller, succeeded)
            except Exception:
                pass
            stage_timer.finish()

    def _update_once_impl(
            self, stage_timer: _ModelUpdateStageTimer, *,
            child_candidate_trace_enabled: bool = False,
            child_candidate_events: Optional[
                list[tuple[dict[str, object], Optional[str], Optional[str]]]
            ] = None,
    ) -> bool:
        controller = self._controller
        diagnostics = getattr(getattr(controller, "_Controller__context", None), "performance_diagnostics", None)
        model_builder = controller._Controller__model_builder
        inventory_revision_getter = getattr(model_builder, "local_library_inventory_revision", None)
        local_inventory_revision_before = inventory_revision_getter() if callable(inventory_revision_getter) else None
        persist = controller._Controller__persist
        model = controller._Controller__model
        previous_scan_authority_snapshot = getattr(
            controller, "_Controller__scan_authority_snapshot", {}
        )
        if not isinstance(previous_scan_authority_snapshot, dict):
            previous_scan_authority_snapshot = {}
        else:
            previous_scan_authority_snapshot = dict(previous_scan_authority_snapshot)

        def annotate_folder_move(file: ModelFile) -> None:
            file.final_move_active = False
            if (not file.is_dir or file.parent is not None or file.path_pair_id is None
                    or not file.remote_present or file.explicitly_stopped or file.final_move_succeeded
                    or getattr(controller, "_Controller__path_pair_refresh_requested", False)):
                return
            owners = getattr(controller, "_Controller__private_move_copies", None)
            owner = owners.get(file.path_pair_id) if isinstance(owners, dict) else None
            if isinstance(owner, PrivateMoveCopy):
                binding = _move_publication_binding(controller, file)
                file.final_move_active = owner.has_current_target(
                    file.file_id, binding, _copy_publication_source(file),
                ) and not controller._Controller__is_explicitly_stopped(file.full_path, file.path_pair_id)

        def aggregate_id_set(value: object) -> set[object]:
            if not isinstance(value, (set, frozenset, list, tuple)):
                return set()
            try:
                return set(value)
            except TypeError:
                return set()

        def aggregate_snapshot_ids(snapshotter: object) -> set[object]:
            if not callable(snapshotter):
                return set()
            try:
                return aggregate_id_set(snapshotter())
            except Exception:
                return set()

        local_reconciled_before_ids = aggregate_id_set(
            getattr(controller, "_Controller__reconciled_local_path_pair_ids", set())
        )
        joint_authoritative_before_event = bool(
            getattr(controller, "_Controller__progressive_joint_authoritative", False)
        )
        unknown_overlay_before_ids = aggregate_snapshot_ids(
            getattr(model_builder, "unknown_local_path_pair_ids_snapshot", None)
        )
        if not isinstance(getattr(persist, "move_failure_counts", None), dict):
            persist.move_failure_counts = {}
        if not isinstance(getattr(persist, "final_move_succeeded_file_names", None), set):
            persist.final_move_succeeded_file_names = set()
        if not isinstance(getattr(persist, "downloaded_timestamps", None), dict):
            persist.downloaded_timestamps = {}

        if not hasattr(controller, "_Controller__malformed_status_only_file_ids"):
            controller._Controller__malformed_status_only_file_ids = set()
        if not hasattr(controller, "_Controller__pending_auto_purge_file_ids"):
            controller._Controller__pending_auto_purge_file_ids = set()
        if not hasattr(controller, "_Controller__last_lftp_statuses"):
            controller._Controller__last_lftp_statuses = []
        if not hasattr(controller, "_Controller__next_lftp_status_poll_at"):
            controller._Controller__next_lftp_status_poll_at = None
        if not hasattr(controller, "_Controller__lftp_idle_status_authoritative"):
            controller._Controller__lftp_idle_status_authoritative = False
        if not hasattr(controller, "_Controller__lftp_status_poll_retry_seconds"):
            controller._Controller__lftp_status_poll_retry_seconds = 1
        if not hasattr(controller, "_Controller__lftp_status_cache_expires_at"):
            controller._Controller__lftp_status_cache_expires_at = None
        if not hasattr(controller, "_Controller__lftp_status_cache_max_age_seconds"):
            controller._Controller__lftp_status_cache_max_age_seconds = max(
                3,
                controller._Controller__lftp_status_poll_retry_seconds * 3,
            )
        if not hasattr(controller, "_Controller__lftp_status_poll_retry_active"):
            controller._Controller__lftp_status_poll_retry_active = False
        if not hasattr(controller, "_Controller__prev_downloading_file_names"):
            controller._Controller__prev_downloading_file_names = set()
        if not hasattr(controller, "_Controller__pending_completion_file_names"):
            controller._Controller__pending_completion_file_names = set()
        if not hasattr(controller, "_Controller__pending_completion_authority_rebuild_ids"):
            controller._Controller__pending_completion_authority_rebuild_ids = set()
        if not hasattr(controller, "_Controller__active_scan_lftp_roots_awaiting"):
            controller._Controller__active_scan_lftp_roots_awaiting = set()
        if not hasattr(controller, "_Controller__active_scan_lftp_roots_seen"):
            controller._Controller__active_scan_lftp_roots_seen = set()
        if not hasattr(controller, "_Controller__pending_completion_progress_floors"):
            controller._Controller__pending_completion_progress_floors = {}
        if not hasattr(controller, "_Controller__pending_completion_progress_floor_identities"):
            controller._Controller__pending_completion_progress_floor_identities = {}
        if not hasattr(controller, "_Controller__pending_completion_progress_floor_overlay_ids"):
            controller._Controller__pending_completion_progress_floor_overlay_ids = set()
        if not hasattr(controller, "_Controller__pending_completion_publications"):
            controller._Controller__pending_completion_publications = {}
        if not hasattr(controller, "_Controller__successful_final_move_handoff_file_ids"):
            controller._Controller__successful_final_move_handoff_file_ids = set()
        if not hasattr(controller, "_Controller__current_process_final_publication_file_ids"):
            controller._Controller__current_process_final_publication_file_ids = set()
        controller._Controller__successful_final_move_handoff_file_ids.intersection_update(
            persist.final_move_succeeded_file_names
        )
        pending_completion_ids = {
            ModelFile.build_file_id(file_name, path_pair_id)
            for file_name, path_pair_id, _ in controller._Controller__pending_completion_file_names
        }
        controller._Controller__pending_completion_progress_floors = {
            file_id: floor
            for file_id, floor in controller._Controller__pending_completion_progress_floors.items()
            if file_id in pending_completion_ids
        }
        controller._Controller__pending_completion_progress_floor_identities = {
            file_id: identity
            for file_id, identity in controller._Controller__pending_completion_progress_floor_identities.items()
            if file_id in pending_completion_ids
        }
        controller._Controller__pending_completion_progress_floor_overlay_ids.intersection_update(
            pending_completion_ids
        )
        controller._Controller__pending_completion_publications = {
            file_id: publication
            for file_id, publication in controller._Controller__pending_completion_publications.items()
            if file_id in pending_completion_ids and
            isinstance(publication, _PendingCompletionPublication)
        }
        controller._Controller__pending_completion_authority_rebuild_ids.intersection_update(
            pending_completion_ids
        )
        if not hasattr(controller, "_Controller__active_scan_force_file_ids"):
            controller._Controller__active_scan_force_file_ids = set()
        if not hasattr(controller, "_Controller__active_scan_ready_file_ids"):
            controller._Controller__active_scan_ready_file_ids = set()
        if not hasattr(controller, "_Controller__next_active_scan_force_at"):
            controller._Controller__next_active_scan_force_at = None
        if not hasattr(controller, "_Controller__move_retry_due"):
            controller._Controller__move_retry_due = {}
        if not hasattr(controller, "_Controller__move_retry_rebuild_gate"):
            controller._Controller__move_retry_rebuild_gate = _MoveRetryRebuildGate()
        if not hasattr(controller, "_Controller__deferred_move_file_ids"):
            controller._Controller__deferred_move_file_ids = set()
        if not hasattr(controller, "_Controller__move_attempt_reservations"):
            controller._Controller__move_attempt_reservations = {}
        if not hasattr(controller, "_Controller__move_attempt_lock"):
            controller._Controller__move_attempt_lock = Lock()
        if not hasattr(controller, "_Controller__last_remote_reconciliation_healthy"):
            controller._Controller__last_remote_reconciliation_healthy = False
        if not hasattr(controller, "_Controller__last_local_reconciliation_healthy"):
            controller._Controller__last_local_reconciliation_healthy = False
        # Progressive scans stream their first authoritative baseline so a
        # new controller/session can populate the model promptly.  Once that
        # baseline exists, partial refresh chunks stay in the reconciler until
        # both sides reach their authority boundary; active LFTP/status inputs
        # continue to update the builder independently below.
        if not hasattr(controller, "_Controller__progressive_joint_authoritative"):
            controller._Controller__progressive_joint_authoritative = False
        if not hasattr(controller, "_Controller__progressive_joint_first_publication"):
            controller._Controller__progressive_joint_first_publication = False
        controller._Controller__progressive_scan_session_changed = False
        controller._Controller__progressive_local_scan_session_changed = False
        controller._Controller__progressive_remote_scan_session_changed = False

        stage_timer.switch(DURATION_MODEL_UPDATE_SCAN_INTAKE)
        # Drain the latest scan results before publishing derived hints for a
        # future scan.  Otherwise a queued full snapshot can advance the
        # committed authority after its successor has already received an old
        # digest (see _sync_remote_scan_root_fingerprint_hints).
        _sync_transient_final_sources(controller)
        latest_remote_scan = _pop_scan_updates(controller, "remote", controller._Controller__remote_scan_process)
        latest_local_scan = _pop_scan_updates(controller, "local", controller._Controller__local_scan_process)
        _private_terminal_scan(controller, latest_remote_scan, "remote")
        _private_terminal_scan(controller, latest_local_scan)
        _sync_remote_scan_root_fingerprint_hints(controller)
        latest_active_scan = controller._Controller__active_scan_process.pop_latest_result()
        try:
            selected = _private_terminal_target()
        except Exception:
            selected = None
        if selected is not None and latest_active_scan is not None:
            try:
                sidecar = getattr(latest_active_scan, "diagnostic_sidecar", None)
                expected = hashlib.sha256(selected[0].encode("utf-8")).hexdigest()
                if isinstance(sidecar, dict) and sidecar.get("selector_digest") == expected:
                    sidecar = {key: value for key, value in sidecar.items() if key != "selector_digest"}
                else:
                    sidecar = {"state": "omitted_or_selector_changed"}
                _private_pending_join_emit(controller, selected[0], "active_sidecar", {
                    "scan_session": trace_session_digest(getattr(latest_active_scan, "session_token", None)),
                    "generation": getattr(latest_active_scan, "generation", None),
                    "failed": bool(getattr(latest_active_scan, "failed", False)),
                    "observation": sidecar,
                })
            except Exception:
                _private_status_join_incomplete(controller, selected[0], "terminal_active_sidecar")
        progressive_mode = bool(getattr(controller, "_Controller__progressive_joint_mode", False)) or \
            bool(getattr(latest_remote_scan, "is_progress", False)) or \
            bool(getattr(latest_local_scan, "is_progress", False))
        progressive_scan_event_arrived = latest_remote_scan is not None or latest_local_scan is not None
        if progressive_mode:
            controller._Controller__progressive_joint_mode = True
        if getattr(controller, "_Controller__progressive_scan_session_changed", False):
            controller._Controller__progressive_joint_authoritative = False
            controller._Controller__progressive_joint_first_publication = False
            controller._Controller__active_scan_lftp_roots_awaiting.clear()
            controller._Controller__active_scan_lftp_roots_seen.clear()
        joint_reconciler = getattr(controller, "_Controller__progressive_joint_reconciler", None)
        if progressive_mode and not isinstance(joint_reconciler, _JointProgressiveReconciler):
            joint_reconciler = _JointProgressiveReconciler()
            controller._Controller__progressive_joint_reconciler = joint_reconciler

        final_event_pair_ids: set[Optional[str]] = set()
        for result in (latest_local_scan, latest_remote_scan):
            if result is not None and bool(getattr(result, "is_scan_final", True)) and \
                    not bool(getattr(result, "failed", False)) and \
                    not bool(getattr(result, "unknown_path_pair_ids", set())):
                final_event_pair_ids.update(getattr(result, "completed_path_pair_ids", set()))
        scoped_final_pair_ids: Optional[set[Optional[str]]] = (
            final_event_pair_ids
            if bool(getattr(controller, "_Controller__progressive_joint_authoritative", False))
            and len(final_event_pair_ids) == 1 and callable(getattr(
                type(model_builder), "build_authoritative_pair_roots", None
            )) else None
        )
        # A compatibility builder or multi-pair final without the declared
        # single-pair transaction never
        # enters pair-scoped reconciliation.  Its established whole-source
        # setters below therefore receive the reconciler's full authority,
        # including retained unrelated pairs.

        def side_state(
                side: str, result: Optional[ScannerResult],
                pair_ids: Optional[set[Optional[str]]] = None,
        ):
            accumulator = getattr(controller, "_Controller__progressive_{}_scan_state".format(side), None)
            if isinstance(accumulator, _ProgressiveScanAccumulator):
                return (
                    accumulator.snapshot_for_pairs(pair_ids), accumulator.authority_for_pairs(pair_ids),
                    accumulator.incomplete_pairs(), accumulator.completed_pairs(),
                )
            if result is None or bool(getattr(result, "failed", False)):
                return {}, {}, set(getattr(result, "scanned_path_pair_ids", {None})) if result is not None else set(), set()
            snapshot = {(file.path_pair_id, file.name): file for file in result.files}
            ids = set(getattr(result, "scanned_path_pair_ids", {None}))
            return snapshot, dict(snapshot), set(getattr(result, "unknown_path_pair_ids", set())), ids

        def side_has_session_progressive_evidence(side: str, result: Optional[ScannerResult]) -> bool:
            accumulator = getattr(controller, "_Controller__progressive_{}_scan_state".format(side), None)
            if isinstance(accumulator, _ProgressiveScanAccumulator):
                return accumulator.has_session_progressive_evidence()
            if result is None or bool(getattr(result, "failed", False)):
                return False
            return bool(getattr(result, "files", ()))

        def side_touched_keys(
            side: str, result: Optional[ScannerResult],
        ) -> set[tuple[Optional[str], str]]:
            accumulator = getattr(controller, "_Controller__progressive_{}_scan_state".format(side), None)
            if isinstance(accumulator, _ProgressiveScanAccumulator):
                return accumulator.touched_keys()
            if result is None:
                return set()
            return {
                (file.path_pair_id, file.name) for file in result.files
            }

        local_scan_root_targets_cache: Optional[tuple[tuple[str, Optional[str]], ...]] = None

        def current_local_scan_root_targets() -> tuple[tuple[str, Optional[str]], ...]:
            """Return a bounded sample from only this invocation's local scan scope."""
            nonlocal local_scan_root_targets_cache
            if local_scan_root_targets_cache is not None:
                return local_scan_root_targets_cache
            if not _controller_breadcrumb_effectively_enabled(controller, "scan.authority", "info"):
                local_scan_root_targets_cache = ()
                return local_scan_root_targets_cache
            result = latest_local_scan
            if result is None:
                local_scan_root_targets_cache = ()
                return local_scan_root_targets_cache
            if bool(getattr(result, "failed", False)):
                # Failed aggregate results intentionally have no completed
                # scanned-pair set. Select only a deferred Queue intent whose
                # exact local failure token is fresh against its captured
                # session/generation baseline; this is diagnostic identity,
                # not scan or Queue authority.
                intents = getattr(controller, "_Controller__deferred_queue_intents", None)
                failure_tokens = getattr(result, "_scan_failure_tokens_by_pair", None)
                session = getattr(result, "session_token", None)
                selected_failed: list[tuple[str, Optional[str]]] = []
                if isinstance(intents, Mapping) and isinstance(failure_tokens, dict):
                    for intent in intents.values():
                        if getattr(intent, "phase", None) not in ("initial_rescan", "rescan"):
                            continue
                        file_id = getattr(intent, "file_id", None)
                        pair_id = getattr(intent, "path_pair_id", None)
                        baselines = getattr(intent, "rescan_generations", None)
                        token = failure_tokens.get(pair_id) if isinstance(pair_id, str) else None
                        if not isinstance(file_id, str) or not file_id or \
                                not isinstance(baselines, tuple) or len(baselines) != 2 or \
                                not isinstance(baselines[0], tuple) or len(baselines[0]) != 2 or \
                                type(baselines[0][0]) is not str or \
                                type(baselines[0][1]) is not int or \
                                not 0 <= baselines[0][1] <= 2**63 - 1 or \
                                not isinstance(token, tuple) or len(token) != 2 or \
                                token[0] != session or token[0] != baselines[0][0] or \
                                type(token[1]) is not int or not 0 <= token[1] <= 2**63 - 1 or \
                                token[1] <= baselines[0][1]:
                            continue
                        selected_failed.append((file_id, pair_id))
                        if len(selected_failed) >= _SCAN_ADOPTION_TRACE_ROOT_SAMPLE_LIMIT:
                            break
                local_scan_root_targets_cache = tuple(selected_failed)
                return local_scan_root_targets_cache
            raw_scanned_ids = getattr(result, "scanned_path_pair_ids", None)
            if not isinstance(raw_scanned_ids, (set, frozenset)):
                local_scan_root_targets_cache = ()
                return local_scan_root_targets_cache
            scanned_ids = raw_scanned_ids
            selected: list[tuple[str, Optional[str]]] = []
            seen: set[str] = set()

            def add(path_pair_id: Optional[str], root_name: object) -> bool:
                if path_pair_id not in scanned_ids or not isinstance(root_name, str) or not root_name:
                    return True
                file_id = ModelFile.build_file_id(root_name, path_pair_id)
                if file_id in seen:
                    return True
                seen.add(file_id)
                selected.append((file_id, path_pair_id))
                # Keep one extra identity as a bounded omission sentinel for
                # the existing scan-join sample-limit accounting.
                return len(selected) <= _SCAN_ADOPTION_TRACE_ROOT_SAMPLE_LIMIT

            if progressive_mode:
                for path_pair_id, root_name in side_touched_keys("local", result):
                    if not add(path_pair_id, root_name):
                        break
            else:
                roots = getattr(result, "files", None)
                if not isinstance(roots, (list, tuple)):
                    local_scan_root_targets_cache = ()
                    return local_scan_root_targets_cache
                for root in roots:
                    if isinstance(root, SystemFile) and not add(root.path_pair_id, root.name):
                        break
            local_scan_root_targets_cache = tuple(selected)
            return local_scan_root_targets_cache

        joint_local_files: list[SystemFile] = []
        joint_remote_files: list[SystemFile] = []
        joint_unknown_local_ids: set[Optional[str]] = set()
        joint_remote_excluded_keys: set[tuple[Optional[str], str]] = set()
        progressive_joint_delta_keys: set[tuple[Optional[str], str]] = set()
        progressive_remote_delta_keys: set[tuple[Optional[str], str]] = set()
        remote_scoped_snapshot: object = None
        remote_filtered_snapshot: object = None
        lifecycle_local_snapshot: object = None
        lifecycle_local_authority: object = None
        lifecycle_local_incomplete: object = None
        lifecycle_local_completed: object = None
        lifecycle_remote_incomplete: object = None
        lifecycle_remote_completed: object = None
        joint_root_shape_trace_enabled = progressive_mode and _controller_breadcrumb_effectively_enabled(
            controller, "scan.root_shape", "info",
        )

        def record_joint_root_shape_boundary(
                phase: str, local_roots: object, remote_roots: object,
        ) -> None:
            """Emit topology-only reconciler input/output evidence after the gate."""
            if not joint_root_shape_trace_enabled:
                return
            try:
                def roots_from(value: object) -> tuple[list[SystemFile], dict]:
                    if isinstance(value, dict):
                        values = value.values()
                    elif isinstance(value, (list, tuple, set, frozenset)):
                        values = value
                    else:
                        values = ()
                    files = []
                    members = {}
                    for file in values:
                        if isinstance(file, SystemFile):
                            files.append(file)
                            members[(file.path_pair_id, file.name)] = file
                    return files, members

                local_files, local_members = roots_from(local_roots)
                remote_files, remote_members = roots_from(remote_roots)
                raw_generations = [
                    getattr(result, "generation", 0)
                    for result in (latest_local_scan, latest_remote_scan)
                    if result is not None and type(getattr(result, "generation", 0)) is int
                ]
                session = next(
                    (
                        getattr(result, "session_token", None)
                        for result in (latest_remote_scan, latest_local_scan)
                        if isinstance(getattr(result, "session_token", None), str)
                    ),
                    None,
                )

                def decode_root(file_id: object) -> Optional[tuple[Optional[str], str]]:
                    if not isinstance(file_id, str) or not file_id or len(file_id) > 2048:
                        return None
                    try:
                        value = json.loads(file_id)
                    except (TypeError, ValueError):
                        value = None
                    if isinstance(value, list) and len(value) == 2 and \
                            isinstance(value[0], str) and isinstance(value[1], str) and value[1]:
                        pair_id, name = value
                    elif ModelFile.build_file_id(file_id, None) == file_id:
                        pair_id, name = None, file_id
                    else:
                        return None
                    return (pair_id, name) if ModelFile.build_file_id(name, pair_id) == file_id else None

                witness_ids: list[str] = []
                seen_ids: set[str] = set()
                witness_omitted = False

                def add_witness(file_id: object) -> None:
                    nonlocal witness_omitted
                    if not isinstance(file_id, str) or decode_root(file_id) is None or file_id in seen_ids:
                        return
                    if len(witness_ids) >= 8:
                        witness_omitted = True
                        return
                    seen_ids.add(file_id)
                    witness_ids.append(file_id)

                current_ids = getattr(
                    controller, "_Controller__current_process_final_publication_file_ids", None,
                )
                handoff_ids = getattr(controller, "_Controller__successful_final_move_handoff_file_ids", None)
                pending_entries = getattr(controller, "_Controller__pending_completion_file_names", None)
                if isinstance(pending_entries, (set, frozenset, list, tuple)):
                    pending_ids: set[str] = set()
                    pending_omitted = False
                    for entry in islice(pending_entries, 9):
                        if isinstance(entry, tuple) and len(entry) >= 2 and isinstance(entry[0], str) and \
                                (entry[1] is None or isinstance(entry[1], str)):
                            pending_ids.add(ModelFile.build_file_id(entry[0], entry[1]))
                    pending_omitted = len(pending_entries) > 8
                    for file_id in pending_ids:
                        add_witness(file_id)
                else:
                    pending_ids = set()
                    pending_omitted = True
                for selected_ids in (current_ids, handoff_ids):
                    if isinstance(selected_ids, (set, frozenset, list, tuple)):
                        for file_id in islice(selected_ids, 9):
                            add_witness(file_id)
                        witness_omitted = witness_omitted or len(selected_ids) > 8
                witness_rows: list[dict[str, object]] = []
                local_authority = lifecycle_local_authority
                local_completed = lifecycle_local_completed
                local_incomplete = lifecycle_local_incomplete
                remote_completed = lifecycle_remote_completed
                remote_incomplete = lifecycle_remote_incomplete

                def pair_state(completed: object, incomplete: object, pair_id: Optional[str]) -> str:
                    if not isinstance(completed, (set, frozenset)) or not isinstance(incomplete, (set, frozenset)):
                        return "unknown"
                    if pair_id in incomplete:
                        return "incomplete"
                    return "complete" if pair_id in completed else "unknown"

                for file_id in witness_ids:
                    decoded = decode_root(file_id)
                    if decoded is None:
                        continue
                    pair_id, root_name = decoded
                    key = (pair_id, root_name)
                    if isinstance(local_authority, dict):
                        if key in local_authority:
                            authority_value = local_authority[key]
                            authority_entry = "known_none" if authority_value is None else (
                                "present" if isinstance(authority_value, SystemFile) and
                                authority_value.name == root_name and authority_value.path_pair_id == pair_id
                                else "malformed"
                            )
                        else:
                            local_pair = pair_state(local_completed, local_incomplete, pair_id)
                            authority_entry = "absent_{}".format(local_pair) if local_pair in {
                                "complete", "incomplete",
                            } else "absent_unknown"
                    else:
                        authority_entry = "unknown"
                    local_member = key in local_members
                    witness_rows.append({
                        "root_ref": opaque_trace_correlation(file_id),
                        "local_input_entry": authority_entry,
                        "local_pair": pair_state(local_completed, local_incomplete, pair_id),
                        "remote_pair": pair_state(remote_completed, remote_incomplete, pair_id),
                        "local_member": local_member,
                    })
                for scanner_side, files in (("local", local_files), ("remote", remote_files)):
                    _record_root_shape_breadcrumb(
                        getattr(getattr(controller, "_Controller__context", None), "breadcrumb_trace", None),
                        files,
                        phase.endswith("output"),
                        "joint_reconciler",
                        "model_updater",
                        scanner_side=scanner_side,
                        generation=max(raw_generations, default=0),
                        session_token=session,
                        progressive=True,
                        phase=phase,
                        flow_id="joint-reconciler:{}".format(scanner_side),
                    )
                for witness in witness_rows:
                    trace = getattr(getattr(controller, "_Controller__context", None), "breadcrumb_trace", None)
                    recorder = getattr(trace, "record", None)
                    if callable(recorder):
                        recorder("model_updater", "root_shape", {
                            "schema": "scan.root_shape.v1",
                            "scanner_side": "local",
                            "phase": phase,
                            "generation": max(raw_generations, default=0),
                            "topology_sampled": False,
                            "postmove_reconcile_phase": phase,
                            "postmove_reconcile_omitted": witness_omitted,
                            "selected_root_ref": witness["root_ref"],
                            "local_input_entry": witness["local_input_entry"],
                            "local_pair_state": witness["local_pair"],
                            "remote_pair_state": witness["remote_pair"],
                            "local_member": witness["local_member"],
                        }, stage="remote_scanner_stream", event_type="diagnostic",
                            trace_scope="aggregate", category="scan.root_shape", level="info",
                            corr_id=witness["root_ref"],
                            flow_id=opaque_trace_correlation("joint-reconciler:local"))
            except Exception:
                # The witness is optional and cannot alter reconciliation or publication.
                return

        unknown_overlay_changed = False
        # The reconciler owns uncertainty.  The builder only retains its
        # published safety overlay, which may shrink only with source-bucket
        # adoption in this update.
        progressive_source_buckets_adopted = False
        progressive_unknown_before_event: set[Optional[str]] = {
            value for value in unknown_overlay_before_ids
            if value is None or isinstance(value, str)
        }
        progressive_unknown_after_event = set(progressive_unknown_before_event)
        if progressive_mode and joint_reconciler is not None:
            # Standing authority is already represented by the builder after
            # a progressive final publication.  Do not walk every retained
            # root or re-submit the same file lists on idle ticks; a later
            # event still re-enters reconciliation against the standing side.
            if progressive_scan_event_arrived or not bool(
                    getattr(controller, "_Controller__progressive_joint_authoritative", False)):
                local_snapshot, local_authority, local_incomplete, local_completed = side_state(
                    "local", latest_local_scan, scoped_final_pair_ids
                )
                lifecycle_local_snapshot = local_snapshot
                lifecycle_local_authority = local_authority
                lifecycle_local_incomplete = local_incomplete
                lifecycle_local_completed = local_completed
                remote_snapshot, remote_authority, remote_incomplete, remote_completed = side_state(
                    "remote", latest_remote_scan, scoped_final_pair_ids
                )
                lifecycle_remote_incomplete = remote_incomplete
                lifecycle_remote_completed = remote_completed
                # Keep the already-computed accumulator view by reference for
                # the post-publication diagnostic join; do not recopy or
                # re-enumerate Builder's retained root buckets.
                remote_scoped_snapshot = remote_snapshot
                remote_snapshot, remote_authority, joint_remote_excluded_keys = _filter_progressive_remote_state(
                    remote_snapshot,
                    remote_authority,
                    self._get_exclude_patterns(controller),
                )
                remote_filtered_snapshot = remote_snapshot
                enabled_pair_ids = set(getattr(controller, "_Controller__path_pairs_by_id", {}).keys())
                if not enabled_pair_ids:
                    enabled_pair_ids = {None}
                progressive_remote_delta_keys = side_touched_keys("remote", latest_remote_scan)
                progressive_joint_delta_keys = side_touched_keys("local", latest_local_scan) \
                    | progressive_remote_delta_keys
                record_joint_root_shape_boundary(
                    "reconcile_delta_input", local_snapshot, remote_snapshot,
                )
                joint_local_files, joint_remote_files, joint_unknown_local_ids = joint_reconciler.reconcile_delta(
                    local_snapshot, local_authority, local_incomplete, local_completed,
                    remote_snapshot, remote_authority, remote_incomplete, remote_completed,
                    enabled_pair_ids, progressive_joint_delta_keys, joint_remote_excluded_keys,
                )
                record_joint_root_shape_boundary(
                    "reconcile_delta_output", joint_local_files, joint_remote_files,
                )
        def scan_final_relevant(side: str, result: Optional[ScannerResult]) -> bool:
            """Return whether this side has a complete, authoritative view.

            Local and remote scanners intentionally run at independent
            cadences (24h and 120s in the production-shaped configuration).
            A completed accumulator therefore remains standing authority until
            a new generation for that same side marks it incomplete; the two
            sides must not be coupled by generation number.
            """
            if result is not None:
                return bool(getattr(result, "is_scan_final", True)) \
                    and not bool(getattr(result, "failed", False)) \
                    and not bool(getattr(result, "unknown_path_pair_ids", set()))
            if not progressive_mode:
                return False
            accumulator = getattr(controller, "_Controller__progressive_{}_scan_state".format(side), None)
            if not isinstance(accumulator, _ProgressiveScanAccumulator):
                return False
            return not accumulator.incomplete_pairs() and bool(accumulator.completed_pairs())

        remote_scan_final_relevant = scan_final_relevant("remote", latest_remote_scan)
        local_scan_final_relevant = scan_final_relevant("local", latest_local_scan)
        joint_reconciliation_final = remote_scan_final_relevant and local_scan_final_relevant \
            and (not joint_unknown_local_ids or (
                scoped_final_pair_ids is not None and
                not joint_unknown_local_ids.intersection(scoped_final_pair_ids)
            )) \
            and (not progressive_mode or progressive_scan_event_arrived)
        def final_event_comparison_proven(
                side: str, result: Optional[ScannerResult],
        ) -> bool:
            if result is None or not bool(getattr(result, "is_scan_final", True)) or \
                    bool(getattr(result, "failed", False)) or \
                    bool(getattr(result, "unknown_path_pair_ids", set())):
                return True
            pair_ids = set(getattr(result, "completed_path_pair_ids", set()))
            accumulator = getattr(controller, "_Controller__progressive_{}_scan_state".format(side), None)
            return bool(pair_ids) and isinstance(accumulator, _ProgressiveScanAccumulator) and \
                pair_ids.issubset(accumulator.final_comparison_proven_pairs())

        progressive_final_noop_proven = (
            final_event_comparison_proven("local", latest_local_scan)
            and final_event_comparison_proven("remote", latest_remote_scan)
        )
        progressive_final_publication_required = (
            not progressive_mode
            or not joint_reconciliation_final
            or not bool(getattr(controller, "_Controller__progressive_joint_authoritative", False))
            or bool(progressive_joint_delta_keys)
            # A selected-pair final can be content-identical to the standing
            # roots.  It still advances that pair's authoritative scan
            # generation and must therefore reach the pair adopter, which
            # owns clearing retained stale local inventory.
            or bool(scoped_final_pair_ids) and any(
                bool(getattr(result, "is_targeted_scan", False))
                for result in (latest_local_scan, latest_remote_scan)
                if result is not None
            )
            or not progressive_final_noop_proven
        )
        # A comparison-proven local final can be deliberately skipped as a
        # joint rendering no-op. The normal local observation still records
        # it as in-flight, so retain Builder's existing completion operation
        # for this narrow no-render finalization.
        local_noop_inventory_completion_ids: set[Optional[str]] = set()
        local_accumulator = getattr(controller, "_Controller__progressive_local_scan_state", None)
        if progressive_mode and joint_reconciliation_final and \
                not progressive_final_publication_required and \
                latest_local_scan is not None and \
                not bool(getattr(latest_local_scan, "failed", False)) and \
                bool(getattr(latest_local_scan, "is_scan_final", True)) and \
                not bool(getattr(latest_local_scan, "unknown_path_pair_ids", set())) and \
                isinstance(local_accumulator, _ProgressiveScanAccumulator):
            completed_ids = set(getattr(latest_local_scan, "completed_path_pair_ids", set()))
            if completed_ids and completed_ids.issubset(
                    local_accumulator.final_comparison_proven_pairs()
            ):
                local_noop_inventory_completion_ids = completed_ids
        if progressive_mode and joint_reconciler is not None and joint_reconciliation_final and \
                progressive_final_publication_required:
            record_joint_root_shape_boundary(
                "reconcile_final_input", local_snapshot, remote_snapshot,
            )
            if scoped_final_pair_ids:
                joint_local_files, joint_remote_files, joint_unknown_local_ids = joint_reconciler.reconcile_pairs(
                    local_snapshot, local_authority, local_incomplete, local_completed,
                    remote_snapshot, remote_authority, remote_incomplete, remote_completed,
                    enabled_pair_ids, scoped_final_pair_ids, joint_remote_excluded_keys,
                )
            else:
                joint_local_files, joint_remote_files, joint_unknown_local_ids = joint_reconciler.reconcile(
                    local_snapshot, local_authority, local_incomplete, local_completed,
                    remote_snapshot, remote_authority, remote_incomplete, remote_completed,
                    enabled_pair_ids, joint_remote_excluded_keys,
                )
            record_joint_root_shape_boundary(
                "reconcile_final_output", joint_local_files, joint_remote_files,
            )
        progressive_joint_first_partial_publication = (
            progressive_mode
            and not joint_reconciliation_final
            and not bool(getattr(controller, "_Controller__progressive_joint_authoritative", False))
            and not bool(getattr(controller, "_Controller__progressive_joint_first_publication", False))
            and bool(joint_local_files or joint_remote_files)
            and side_has_session_progressive_evidence("local", latest_local_scan)
            and side_has_session_progressive_evidence("remote", latest_remote_scan)
        )
        progressive_joint_partial_publication = (
            progressive_mode
            and not joint_reconciliation_final
            and bool(progressive_joint_delta_keys)
            and bool(joint_local_files or joint_remote_files)
            and side_has_session_progressive_evidence("local", latest_local_scan)
            and side_has_session_progressive_evidence("remote", latest_remote_scan)
        )
        progressive_joint_publication_allowed = (
            not progressive_mode
            or (
                progressive_scan_event_arrived
                and (
                    (joint_reconciliation_final and progressive_final_publication_required)
                    or progressive_joint_partial_publication
                )
            )
        )
        selected = None
        try:
            selected = _private_terminal_target()
            if selected is not None and progressive_scan_event_arrived:
                _private_terminal_emit(controller, selected[0], "reconciliation", {
                    "progressive": progressive_mode, "joint_final": joint_reconciliation_final,
                    "publication_required": progressive_final_publication_required,
                    "publication_allowed": progressive_joint_publication_allowed,
                    "local_pair_unknown": selected[1] in joint_unknown_local_ids,
                    "local_tree": _private_terminal_tree_observation(joint_local_files, selected[1], selected[2],
                                                                      pair_unknown=selected[1] in joint_unknown_local_ids),
                    "remote_tree": _private_terminal_tree_observation(joint_remote_files, selected[1], selected[2],
                        pair_unknown=not isinstance(lifecycle_remote_incomplete, (set, frozenset)) or
                        selected[1] in lifecycle_remote_incomplete),
                })
        except Exception:
            if selected is not None:
                _private_status_join_incomplete(controller, selected[0], "terminal_reconciliation")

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

        def record_scan_result_attribution(source: str, result: ScannerResult) -> None:
            """Expose fixed scan cardinalities without retaining scan identities."""
            if diagnostics is None:
                return
            try:
                if not diagnostics.is_enabled():
                    return
            except Exception:
                return
            metrics = {
                "local": (
                    "local_scan_result_observations", "local_scan_result_root_count",
                    "local_scan_result_scanned_pair_count", "local_scan_result_completed_pair_count",
                    "local_scan_result_unknown_pair_count",
                ),
                "remote": (
                    "remote_scan_result_observations", "remote_scan_result_root_count",
                    "remote_scan_result_scanned_pair_count", "remote_scan_result_completed_pair_count",
                    "remote_scan_result_unknown_pair_count",
                ),
                "active": (
                    "active_scan_result_observations", "active_scan_result_root_count",
                    "active_scan_result_scanned_pair_count", "active_scan_result_completed_pair_count",
                    "active_scan_result_unknown_pair_count",
                ),
            }
            metric_names = metrics.get(source)
            if metric_names is None:
                return
            observations, root_count, scanned_pair_count, completed_pair_count, unknown_pair_count = metric_names
            try:
                diagnostics.increment(observations)
                diagnostics.set_gauges({
                    root_count: len(result.files),
                    scanned_pair_count: scan_pair_count(result, "scanned_path_pair_ids"),
                    completed_pair_count: scan_pair_count(result, "completed_path_pair_ids"),
                    unknown_pair_count: scan_pair_count(result, "unknown_path_pair_ids"),
                })
            except Exception:
                pass

        # Report the effective authority for this tick.  A final progressive
        # result becomes authoritative immediately after this publication
        # bracket, so expose that outcome in the breadcrumb without retaining
        # any file identity or path data.
        joint_authoritative_for_breadcrumb = (
            bool(getattr(controller, "_Controller__progressive_joint_authoritative", False))
            or (progressive_mode and joint_reconciliation_final)
        )

        stage_timer.switch(DURATION_MODEL_UPDATE_STATUS_INGESTION)
        # Grab the Lftp status.
        lftp_statuses: list[LftpJobStatus] = []
        lftp_status_poll_healthy = True
        lftp_status_snapshot_fresh = True
        lftp_status_source = "fresh_healthy"
        lftp_status_poll_error: Optional[BaseException] = None
        lftp_status_poll_correlation: Optional[str] = None
        lftp_status_snapshot_completed = False
        polled_lftp_statuses: Optional[list[LftpJobStatus]] = None
        pre_poll_lftp_statuses = list(controller._Controller__last_lftp_statuses or [])
        # Fence a status request at submission time.  A Queue/Stop/reconfigure
        # can complete while an async owner is still obtaining this snapshot.
        with controller._Controller__model_lock:
            lftp_status_publication_epoch = getattr(
                controller, "_Controller__progress_publication_epoch", 0,
            )
        poll_decision_diagnostics: dict[str, object] = {}
        recovering_from_unhealthy_poll = False
        now = datetime.now()
        current_lftp_status_poll_healthy = getattr(controller._Controller__lftp, "last_status_poll_healthy", True)
        # Capture the controller's active LFTP identity before a fresh empty
        # status can retire it below. The active scanner also receives
        # extracting and pending-completion roots, so only this bounded
        # handoff can later authorize a delayed scan to wake an idle poller.
        pre_poll_active_lftp_file_ids = {
            ModelFile.build_file_id(file_name, path_pair_id)
            for file_name, path_pair_id, _ in (
                list(controller._Controller__active_downloading_file_names) +
                list(controller._Controller__prev_downloading_file_names)
            )
        }
        pre_poll_active_lftp_file_ids.update({
            status.file_id
            for status in (controller._Controller__last_lftp_statuses or [])
            if status.state in (LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING)
        })
        active_scan_trace_enabled = latest_active_scan is not None and \
            _controller_breadcrumb_effectively_enabled(controller, "scan.authority", "info")
        pre_poll_active_scan_targets: list[tuple[str, str, Optional[str]]] = []
        pre_poll_active_scan_targets_incomplete = False
        if active_scan_trace_enabled:
            try:
                (
                    pre_poll_active_scan_targets,
                    pre_poll_active_scan_targets_incomplete,
                ) = _sample_pre_poll_active_scan_targets(
                    controller, pre_poll_active_lftp_file_ids,
                )
            except Exception:
                # Diagnostics must not change the active scan or polling path.
                pre_poll_active_scan_targets_incomplete = True
        active_scan_awaiting_lftp_file_ids: set[str] = set()
        if latest_active_scan is not None and not bool(getattr(latest_active_scan, "failed", False)):
            active_scan_file_ids = {
                ModelFile.build_file_id(
                    active_file.name, getattr(active_file, "path_pair_id", None),
                )
                for active_file in getattr(latest_active_scan, "files", ())
                if isinstance(getattr(active_file, "name", None), str)
            }
            active_scan_awaiting_lftp_file_ids = active_scan_file_ids.intersection(
                controller._Controller__active_scan_lftp_roots_awaiting,
            )
            if not active_scan_awaiting_lftp_file_ids:
                controller._Controller__active_scan_lftp_roots_awaiting.clear()
                controller._Controller__active_scan_lftp_roots_seen.clear()
        new_active_scan_lftp_file_ids = active_scan_awaiting_lftp_file_ids.difference(
            controller._Controller__active_scan_lftp_roots_seen,
        )
        if active_scan_awaiting_lftp_file_ids:
            controller._Controller__active_scan_lftp_roots_seen.intersection_update(
                active_scan_awaiting_lftp_file_ids,
            )
        active_scan_poll_wakeup = (
            bool(new_active_scan_lftp_file_ids)
            and controller._Controller__lftp_idle_status_authoritative
            and not controller._Controller__lftp_status_poll_retry_active
        )
        if active_scan_poll_wakeup:
            controller._Controller__active_scan_lftp_roots_seen.update(active_scan_awaiting_lftp_file_ids)
        take_manual_refresh = getattr(controller, "take_manual_retry_status_refresh", None)
        manual_refresh_due = callable(take_manual_refresh) and take_manual_refresh(now) is True
        lftp_status_poll_due = (
            manual_refresh_due
            or (
                controller._Controller__next_lftp_status_poll_at is None
                and not controller._Controller__lftp_idle_status_authoritative
            )
            or (
                controller._Controller__next_lftp_status_poll_at is not None
                and now >= controller._Controller__next_lftp_status_poll_at
            )
            or (
                controller._Controller__last_lftp_statuses
                and not current_lftp_status_poll_healthy
                and not controller._Controller__lftp_status_poll_retry_active
            )
            or active_scan_poll_wakeup
        )
        if manual_refresh_due:
            poll_due_reason = "manual_retry_claim"
        elif active_scan_poll_wakeup:
            poll_due_reason = "active_scan_lftp_transition"
        elif controller._Controller__next_lftp_status_poll_at is None and \
                not controller._Controller__lftp_idle_status_authoritative:
            poll_due_reason = "no_idle_authority"
        elif controller._Controller__next_lftp_status_poll_at is not None and \
                now >= controller._Controller__next_lftp_status_poll_at:
            poll_due_reason = "cadence_due"
        else:
            poll_due_reason = "unhealthy_cached_status"
        # Snapshot the decision inputs before a fresh poll can change cache,
        # idle authority, retry state, or its next cadence.  This remains
        # diagnostic-only and is built only under the existing debug gate.
        if _active_delta_rejection_trace_enabled(controller):
            poll_decision_diagnostics = _active_delta_poll_decision_diagnostics(
                controller, model_builder, latest_active_scan, poll_due=lftp_status_poll_due,
                poll_due_reason=poll_due_reason,
            )
        if not lftp_status_poll_due:
            lftp_status_snapshot_fresh = False
            if controller._Controller__last_lftp_statuses:
                lftp_statuses = controller._Controller__last_lftp_statuses
                lftp_status_source = "cached_retry"
            elif controller._Controller__lftp_idle_status_authoritative:
                lftp_status_source = "cached_idle"
            else:
                lftp_status_poll_healthy = False
                lftp_status_source = "retry_empty"
        else:
            try:
                get_status_snapshot = getattr(controller, "_get_lftp_status_snapshot", None)
                snapshot = (
                    get_status_snapshot() if callable(get_status_snapshot) else
                    (list(controller._Controller__lftp.status() or []),
                     bool(getattr(controller._Controller__lftp, "last_status_poll_healthy", True)))
                )
                if snapshot is None:
                    # The controller-owned LFTP worker is still waiting for a
                    # prompt. Never make this updater tick wait for it.
                    lftp_status_snapshot_fresh = False
                    lftp_status_poll_healthy = False
                    lftp_statuses = list(controller._Controller__last_lftp_statuses or [])
                    lftp_status_source = "cached_inflight" if lftp_statuses else "inflight_empty"
                    if lftp_statuses:
                        is_explicitly_stopped = getattr(
                            controller, "_Controller__is_explicitly_stopped", None,
                        )
                        if callable(is_explicitly_stopped):
                            lftp_statuses = [
                                status for status in lftp_statuses
                                if not is_explicitly_stopped(status.name, status.path_pair_id)
                            ]
                    controller._Controller__lftp_idle_status_authoritative = False
                    controller._Controller__next_lftp_status_poll_at = None
                    raise StopIteration
                lftp_status_snapshot_completed = True
                polled_lftp_statuses, lftp_status_poll_healthy = snapshot
                lftp_statuses = polled_lftp_statuses if polled_lftp_statuses is not None else []
                if lftp_status_poll_healthy and not lftp_statuses and isinstance(controller._Controller__lftp, Lftp):
                    # PTY health does not prove that the parsed inventory was exhaustive.
                    # Keep cached owners and retry when this exact native poll cannot prove absence.
                    verifies_membership = getattr(controller, "_has_current_complete_lftp_membership", None)
                    lftp_status_poll_healthy = (
                        callable(verifies_membership) and verifies_membership(polled_lftp_statuses) is True
                    )
                poll_finished_at = datetime.now()
                if lftp_status_poll_healthy:
                    recovering_from_unhealthy_poll = controller._Controller__lftp_status_poll_retry_active
                    controller._Controller__lftp_status_poll_retry_active = False
                    controller._Controller__last_lftp_statuses = lftp_statuses
                    controller._Controller__lftp_status_cache_expires_at = poll_finished_at + timedelta(
                        seconds=controller._Controller__lftp_status_cache_max_age_seconds
                    )
                    # Progress needs a short cadence; an idle controller does
                    # not.  The cached model remains clean between idle polls,
                    # so this avoids both lftp polling and full-model churn.
                    active_transfer = any(
                        status.state in (LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING)
                        for status in lftp_statuses
                    )
                    controller._Controller__lftp_idle_status_authoritative = not lftp_statuses
                    controller._Controller__next_lftp_status_poll_at = (
                        poll_finished_at + _ACTIVE_LFTP_STATUS_POLL_INTERVAL if active_transfer else None
                    )
                    if not lftp_statuses and pre_poll_active_lftp_file_ids:
                        controller._Controller__active_scan_lftp_roots_awaiting = set(
                            pre_poll_active_lftp_file_ids,
                        )
                        controller._Controller__active_scan_lftp_roots_seen.clear()
                    lftp_status_source = "fresh_healthy"
                else:
                    _schedule_lftp_status_retry(controller, poll_finished_at, allow_early_retry=True)
                    if controller._Controller__last_lftp_statuses:
                        lftp_statuses = controller._Controller__last_lftp_statuses
                        lftp_status_snapshot_fresh = False
                        lftp_status_source = "cached_unhealthy"
                    elif lftp_statuses:
                        controller._Controller__last_lftp_statuses = lftp_statuses
                        controller._Controller__lftp_status_cache_expires_at = poll_finished_at + timedelta(
                            seconds=controller._Controller__lftp_status_cache_max_age_seconds
                        )
                        lftp_status_source = "fresh_unhealthy"
                    else:
                        lftp_status_source = "unhealthy_empty"
            except StopIteration:
                pass
            except (LftpError, LftpJobStatusParserError) as e:
                controller.logger.warning("Caught transfer backend error: {}".format(str(e)))
                lftp_statuses = []
                lftp_status_poll_healthy = False
                lftp_status_poll_error = e
                _schedule_lftp_status_retry(controller, datetime.now())
                if controller._Controller__last_lftp_statuses:
                    lftp_statuses = controller._Controller__last_lftp_statuses
                    lftp_status_snapshot_fresh = False
                    lftp_status_source = "cached_error"
                else:
                    lftp_status_source = "error_empty"

        render_lane = getattr(controller, "_Controller__detached_render", None)
        if not isinstance(render_lane, DetachedRender):
            render_lane = None
        if (render_lane is not None and lftp_status_snapshot_fresh and lftp_status_poll_healthy
                and lftp_status_source == "fresh_healthy"):
            render_lane.accept_status_snapshot(lftp_statuses)
        elif render_lane is None and (lftp_status_snapshot_completed or lftp_status_poll_error is not None):
            accept_display_status = getattr(controller, "_accept_ordinary_stop_display_status", None)
            if callable(accept_display_status):
                accept_display_status(lftp_statuses if lftp_status_source == "fresh_healthy" else None)
        if lftp_status_snapshot_completed and _lftp_status_lineage_trace_enabled(controller):
            poll_correlation_reader = getattr(
                controller, "_take_lftp_status_poll_correlation", None,
            )
            if callable(poll_correlation_reader):
                try:
                    lftp_status_poll_correlation = _safe_lftp_status_poll_correlation(
                        poll_correlation_reader()
                    )
                except Exception:
                    lftp_status_poll_correlation = None
            try:
                diagnostic_snapshot = getattr(controller, "_Controller__status_diagnostic_snapshot", None)
                if isinstance(diagnostic_snapshot, dict) and diagnostic_snapshot.get("statuses") is controller._Controller__last_lftp_statuses:
                    controller._Controller__status_diagnostic_cache = dict(diagnostic_snapshot)
            except Exception:
                pass
            _record_lftp_poll_join_breadcrumb(
                controller, lftp_status_poll_correlation,
                "status_consumed",
                {
                    "source": lftp_status_source
                    if lftp_status_source in _COMPLETION_GATE_LFTP_SOURCES else "unknown",
                    "fresh": bool(lftp_status_snapshot_fresh),
                    "healthy": bool(lftp_status_poll_healthy),
                },
            )
            _record_progress_lineage(
                controller, lftp_status_poll_correlation, "status_consume",
                {"source": lftp_status_source, "fresh": lftp_status_snapshot_fresh,
                 "healthy": lftp_status_poll_healthy},
            )
            self.__progress_lineage_correlation = lftp_status_poll_correlation
            set_publication_callback = getattr(model, "set_version_publication_callback", None)
            if callable(set_publication_callback) and lftp_status_poll_correlation is not None:
                def record_publication(global_version: int, scope_version: int) -> None:
                    _record_progress_lineage(
                        controller, lftp_status_poll_correlation, "model_mutation",
                        {"outcome": "mutated", "model_version": global_version,
                         "scope_version": scope_version},
                    )
                set_publication_callback(record_publication)

        # Grab the latest extract results.
        latest_extract_statuses = controller._Controller__extract_process.pop_latest_statuses()
        latest_validation_statuses = controller._Controller__validate_process.pop_latest_statuses()

        # Grab the latest extracted file names.
        latest_extracted_results = controller._Controller__extract_process.pop_completed()
        latest_failed_results = controller._Controller__extract_process.pop_failed()
        previous_malformed_status_only_file_ids = set(controller._Controller__malformed_status_only_file_ids)
        if latest_active_scan is not None:
            controller._Controller__malformed_status_only_file_ids.update(latest_active_scan.malformed_status_only_file_ids)

        # Update list of active file names.
        raw_lftp_statuses = lftp_statuses
        raw_lftp_status_count = len(raw_lftp_statuses)
        raw_status_id_counts: dict[str, int] = {}
        for status in raw_lftp_statuses:
            raw_file_id = getattr(status, "file_id", None)
            if isinstance(raw_file_id, str):
                raw_status_id_counts[raw_file_id] = raw_status_id_counts.get(raw_file_id, 0) + 1
        raw_duplicate_status_file_ids = {
            file_id for file_id, count in raw_status_id_counts.items() if count > 1
        }
        evict_ambiguous_status_snapshots = getattr(
            model_builder, "evict_ambiguous_lftp_status_snapshots", None,
        )
        if raw_duplicate_status_file_ids and callable(evict_ambiguous_status_snapshots):
            evict_ambiguous_status_snapshots(raw_duplicate_status_file_ids)
        active_status_file_ids = {status.file_id for status in lftp_statuses}
        # Only a fresh healthy snapshot can prove a marked job disappeared.
        # An empty error or an in-flight poll is not a lifecycle transition.
        if lftp_status_snapshot_completed and lftp_status_snapshot_fresh and lftp_status_poll_healthy and \
                lftp_status_source == "fresh_healthy":
            controller._Controller__malformed_status_only_file_ids.intersection_update(active_status_file_ids)
        ownership_only_statuses = self._reconcile_malformed_status_rechecks(
            pre_poll_lftp_statuses, raw_lftp_statuses, previous_malformed_status_only_file_ids,
            latest_active_scan, lftp_status_source, bool(lftp_status_snapshot_completed and
                                     lftp_status_snapshot_fresh and lftp_status_poll_healthy and
                                     lftp_status_source == "fresh_healthy"),
        )
        lftp_statuses = [
            ownership_only_statuses.get(status.file_id, status) for status in lftp_statuses
            if status.file_id not in controller._Controller__malformed_status_only_file_ids or
            status.file_id in ownership_only_statuses
        ]
        # Keep this authoritative post-filter intake count before display-only
        # pending-dispatch augmentation can add synthetic queued statuses.
        post_filter_lftp_statuses = lftp_statuses
        post_filter_lftp_status_count = len(post_filter_lftp_statuses)

        try:
            self.__active_progress_trace.intake(
                controller, pre_poll_active_lftp_file_ids, raw_lftp_statuses, post_filter_lftp_statuses,
                polled=polled_lftp_statuses, source=lftp_status_source, fresh=lftp_status_snapshot_fresh,
                healthy=lftp_status_poll_healthy, correlation=lftp_status_poll_correlation,
                epoch=lftp_status_publication_epoch,
            )
        except Exception:
            pass

        private_target = _private_status_join_target()
        if private_target:
            try:
                def private_rows(statuses: Sequence[object]) -> list[dict[str, object]]:
                    rows: list[dict[str, object]] = []
                    for status in statuses:
                        if getattr(status, "file_id", None) != private_target:
                            continue
                        job = getattr(status, "job_correlation", None)
                        transfer = getattr(status, "total_transfer_state", None)
                        def number(name: str) -> Optional[int]:
                            value = getattr(transfer, name, None)
                            return value if type(value) is int else None
                        presence = getattr(status, "record_field_presence", {})
                        shape = getattr(status, "record_shape", "none")
                        kind = getattr(getattr(status, "type", None), "value", None)
                        rows.append({"job": job if isinstance(job, str) and len(job) == 25 and
                                     job.startswith("lftp-job:") and all(c in "0123456789abcdef" for c in job[9:]) else None,
                                     "state": "running" if status.state == LftpJobStatus.State.RUNNING else
                                     "queued" if status.state == LftpJobStatus.State.QUEUED else "unknown",
                                     "job_type": kind if kind in ("get", "pget", "mirror") else "unknown",
                                     "record_shape": shape if shape in ("at", "got", "none") else "unknown",
                                     "field_presence": {key: presence.get(key) is True for key in
                                                        ("bytes", "percent", "speed", "eta")}
                                     if isinstance(presence, dict) else None,
                                     "parsed_local_size": str(number("size_local")) if number("size_local") is not None else None,
                                     "parsed_remote_size": str(number("size_remote")) if number("size_remote") is not None else None,
                                     "parsed_percent": number("percent_local"),
                                     "parsed_speed": number("speed"), "parsed_eta": number("eta")})
                    return rows[:32]
                _private_status_join(controller, private_target, "status_intake", {
                    "poll": lftp_status_poll_correlation,
                    "poll_timing": "intake_only", "job_process_pid": "unavailable",
                    "job_exit": "unavailable",
                    "epoch": getattr(controller, "_Controller__progress_publication_epoch", None),
                    "source": lftp_status_source, "fresh": bool(lftp_status_snapshot_fresh),
                    "healthy": bool(lftp_status_poll_healthy),
                    "previous": private_rows(pre_poll_lftp_statuses),
                    "raw": private_rows(raw_lftp_statuses), "filtered": private_rows(post_filter_lftp_statuses),
                    "rows_capped": any(sum(getattr(s, "file_id", None) == private_target for s in group) > 32
                                       for group in (pre_poll_lftp_statuses, raw_lftp_statuses, post_filter_lftp_statuses)),
                })
            except Exception:
                _private_status_join_incomplete(controller, private_target, "status_intake")

        _record_lftp_status_membership_transition(
            controller, pre_poll_lftp_statuses, raw_lftp_statuses,
            post_filter_lftp_statuses,
            previous_malformed_ids=previous_malformed_status_only_file_ids,
            current_malformed_ids=controller._Controller__malformed_status_only_file_ids,
            source=lftp_status_source, fresh=lftp_status_snapshot_fresh,
            healthy=lftp_status_poll_healthy,
            poll_correlation=lftp_status_poll_correlation,
        )

        def replacement_statuses_by_file_id() -> dict[str, object]:
            """Return only fresh, unique raw/filtered status provenance.

            Every Model authoritative-replacement path shares this adapter.
            Display-only queue rows and cached/unhealthy polls cannot establish
            continuity, and duplicate raw rows must not collapse through a
            dict before the Model sees the ambiguity.
            """
            statuses = _fresh_unique_replacement_statuses(
                raw_lftp_statuses,
                post_filter_lftp_statuses,
                poll_healthy=lftp_status_poll_healthy,
                snapshot_fresh=lftp_status_snapshot_fresh,
                source=lftp_status_source,
            )
            # A duplicate with usable but conflicting counters is explicit
            # replacement evidence, although it is not usable continuity.
            # Preserve that distinction for the Model boundary: it must
            # retire any old overlay without copying a prior scanned base
            # over the rejected candidate. Fully malformed rows remain
            # absent, allowing the bounded physical-base fallback.
            for file_id in raw_duplicate_status_file_ids:
                conflicting = any(
                    getattr(status, "file_id", None) == file_id and (
                        type(getattr(getattr(status, "total_transfer_state", None), "size_local", None)) is int or
                        type(getattr(getattr(status, "total_transfer_state", None), "percent_local", None)) is int
                    )
                    for status in raw_lftp_statuses
                )
                if conflicting:
                    statuses.setdefault(file_id, object())
            return statuses

        def structural_identity_for(file: ModelFile) -> Optional[tuple[int, str]]:
            current_epoch = getattr(controller, "_Controller__progress_publication_epoch", None)
            return _accepted_structural_mirror_identity(
                file, replacement_statuses_by_file_id().get(file.file_id),
                publication_current=(
                    type(current_epoch) is int and current_epoch >= 0 and
                    type(lftp_status_publication_epoch) is int and
                    current_epoch == lftp_status_publication_epoch
                ),
            )

        def publication_route_floor_context(
                file: ModelFile, route: str, identity: object,
                floor_disposition: str = "not_called",
        ) -> Optional[dict[str, object]]:
            # Keep diagnostic-only dictionary reads behind the existing gate.
            if not self._completion_gate_trace_enabled("info"):
                return None
            try:
                if route not in {"progressive_root", "active_delta", "full_diff"}:
                    route = "unknown"
                pending_entries = getattr(
                    controller, "_Controller__pending_completion_file_names", None,
                )
                floors = getattr(controller, "_Controller__pending_completion_progress_floors", None)
                floor_identities = getattr(
                    controller, "_Controller__pending_completion_progress_floor_identities", None,
                )
                publications = getattr(controller, "_Controller__pending_completion_publications", None)
                def matches(candidate: object) -> Optional[bool]:
                    valid_candidate = isinstance(candidate, tuple) and len(candidate) == 2 and \
                        type(candidate[0]) is int and candidate[0] >= 0 and \
                        isinstance(candidate[1], str) and bool(candidate[1])
                    valid_identity = isinstance(identity, tuple) and len(identity) == 2 and \
                        type(identity[0]) is int and identity[0] >= 0 and \
                        isinstance(identity[1], str) and bool(identity[1])
                    return candidate == identity if valid_candidate and valid_identity else None

                pending = None
                if isinstance(pending_entries, (set, frozenset)):
                    pending = (file.name, file.path_pair_id, file.path_pair_name) in pending_entries
                floor_present = file.file_id in floors if isinstance(floors, dict) else None
                floor_identity = floor_identities.get(file.file_id) \
                    if isinstance(floor_identities, dict) else None
                floor_identity_match = matches(floor_identity)
                publication_present = file.file_id in publications if isinstance(publications, dict) else None
                publication = publications.get(file.file_id) if isinstance(publications, dict) else None
                publication_identity_match = matches(getattr(publication, "job_identity", None)) \
                    if publication is not None else None
                allowed_dispositions = {
                    "applied", "missing_local", "reset_stop", "reset_zero", "invalidated",
                    "not_called", "unknown",
                }
                if floor_disposition == "none":
                    floor_disposition = "unknown"
                if floor_disposition not in allowed_dispositions:
                    floor_disposition = "unknown"
                return {
                    "schema": "model_route_floor_context.v1",
                    "route": route,
                    "pending": pending,
                    "floor_present": floor_present,
                    "floor_identity_match": floor_identity_match,
                    "publication_present": publication_present,
                    "publication_identity_match": publication_identity_match,
                    "floor_disposition": floor_disposition,
                }
            except Exception:
                return None

        def pending_completion_file_ids() -> set[str]:
            return {
                ModelFile.build_file_id(file_name, path_pair_id)
                for file_name, path_pair_id, _ in controller._Controller__pending_completion_file_names
            }

        def diagnostic_target_root_ids(
                extra_ids: object = (), *, root_proof: bool = False,
                current_active_ids: Optional[Iterable[str]] = None,
        ) -> tuple[str, ...]:
            """Prioritize roots already selected by this update's bounded work."""
            try:
                category = "scan.root_shape" if root_proof else "scan.authority"
                if not _controller_breadcrumb_effectively_enabled(controller, category, "info"):
                    return ()
                selection_limit = 8
                selected = []
                seen = set()

                def add(values: object) -> None:
                    if len(selected) >= selection_limit:
                        return
                    if not isinstance(values, Iterable) or isinstance(values, (str, bytes, Mapping)):
                        return
                    for file_id in values:
                        if len(selected) >= selection_limit:
                            return
                        if isinstance(file_id, str) and file_id not in seen:
                            seen.add(file_id)
                            selected.append(file_id)
                            if len(selected) >= selection_limit:
                                return

                add(pending_completion_file_ids())
                if current_active_ids is None:
                    current_active_ids = (
                        status.file_id for status in post_filter_lftp_statuses
                        if status.state in (
                            LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING,
                        ) and isinstance(status.file_id, str)
                    )
                add(current_active_ids)
                add(pre_poll_active_lftp_file_ids)
                deferred_intents = getattr(
                    controller, "_Controller__deferred_queue_intents", None,
                )
                if isinstance(deferred_intents, Mapping):
                    add(deferred_intents.keys())
                add(extra_ids)
                add(tuple(
                    file_id for file_id, _pair_id in current_local_scan_root_targets()
                ))
                if scoped_final_pair_ids and len(selected) < selection_limit:
                    for file in tuple(joint_local_files) + tuple(joint_remote_files):
                        if file.path_pair_id not in scoped_final_pair_ids:
                            continue
                        file_id = ModelFile.build_file_id(file.name, file.path_pair_id)
                        if file_id not in seen:
                            seen.add(file_id)
                            selected.append(file_id)
                            if len(selected) >= selection_limit:
                                break
                return tuple(selected)
            except Exception:
                # Optional selection must not change model route or eligibility.
                return ()

        def pending_completion_presentation_file_ids() -> set[str]:
            # Compatibility floors recorded before this ownership record remain
            # presentation-capable. New pending completions use the record so
            # global candidate adoption cannot erase their lifecycle projection.
            pending_ids = pending_completion_file_ids()
            return set(getattr(
                controller,
                "_Controller__pending_completion_progress_floor_overlay_ids",
                set(),
            )).intersection(pending_ids).union(
                self._pending_completion_publication_file_ids(controller, pending_ids)
            )

        def pending_completion_publication_file_ids() -> set[str]:
            return self._pending_completion_publication_file_ids(
                controller, pending_completion_file_ids(),
            )

        _record_lftp_status_breadcrumb(
            controller,
            lftp_statuses,
            source=lftp_status_source,
            fresh=lftp_status_snapshot_fresh,
            healthy=lftp_status_poll_healthy,
            poll_due=lftp_status_poll_due,
            poll_error=lftp_status_poll_error,
            poll_correlation=lftp_status_poll_correlation,
            raw_status_count=raw_lftp_status_count,
        )
        # Render Queue intent for this already-started tick before the fresh
        # reconciliation below transfers an absent fast GET to completion
        # ownership. The synthetic row is display-only; all reconciliation and
        # authorization keeps using the raw authoritative status snapshot.
        pending_statuses = getattr(controller, "_lftp_statuses_with_pending_dispatches", None)
        displayed_lftp_statuses = pending_statuses(lftp_statuses) \
            if callable(pending_statuses) else lftp_statuses
        _record_pending_queue_overlay_publications(
            controller, lftp_statuses, displayed_lftp_statuses,
        )
        retired_queue_dispatches: set[tuple[str, Optional[str], Optional[str]]] = set()
        if lftp_status_snapshot_fresh and lftp_status_poll_healthy:
            reconcile_pending_queues = getattr(
                controller, "_reconcile_pending_queue_dispatches_from_fresh_status", None
            )
            if callable(reconcile_pending_queues):
                idle_completion_proven_file_ids: Optional[set[str]] = None
                if not lftp_statuses:
                    pending_dispatches = getattr(controller, "_Controller__pending_queue_dispatches", {})
                    if isinstance(pending_dispatches, dict):
                        idle_completion_proven_file_ids = set()
                        is_reconciled = getattr(controller, "is_path_pair_reconciled", None)
                        has_complete_coverage = getattr(model_builder, "has_complete_local_coverage", None)
                        has_verified_staging_identity = getattr(
                            model_builder, "has_verified_complete_staging_remote_identity", None,
                        )
                        if callable(is_reconciled) and callable(has_complete_coverage) and \
                                callable(has_verified_staging_identity):
                            for file_id, dispatch in pending_dispatches.items():
                                if not isinstance(file_id, str):
                                    continue
                                path_pair_id = getattr(dispatch, "path_pair_id", None)
                                try:
                                    if is_reconciled(path_pair_id) and \
                                            has_complete_coverage(file_id) is True and \
                                            has_verified_staging_identity(file_id) is True:
                                        idle_completion_proven_file_ids.add(file_id)
                                except Exception:
                                    continue
                reconciled_dispatches = reconcile_pending_queues(
                    lftp_statuses, idle_completion_proven_file_ids,
                    diagnostic_statuses=raw_lftp_statuses,
                    filtered_status_file_ids=getattr(
                        controller, "_Controller__malformed_status_only_file_ids", set(),
                    ),
                    poll_correlation=lftp_status_poll_correlation,
                )
                if isinstance(reconciled_dispatches, set):
                    retired_queue_dispatches = {
                        entry for entry in reconciled_dispatches
                        if isinstance(entry, tuple) and len(entry) == 3 and
                        isinstance(entry[0], str)
                    }
                if not lftp_statuses and isinstance(
                        getattr(controller, "_Controller__pending_queue_dispatches", None), dict
                ) and controller._Controller__pending_queue_dispatches:
                    # No completion proof means the optimistic Queue remains
                    # the owner. Reuse the existing status cadence until LFTP
                    # reports a lifecycle row or scanners prove completion.
                    controller._Controller__lftp_idle_status_authoritative = False
                    controller._Controller__next_lftp_status_poll_at = datetime.now() + timedelta(
                        seconds=controller._Controller__lftp_status_poll_retry_seconds,
                    )
            confirm_download_starts = getattr(controller, "_confirm_fresh_healthy_download_starts", None)
            if callable(confirm_download_starts):
                confirm_download_starts(lftp_statuses)
        # When this same tick also carries both final scan sides, do not keep
        # a synthetic Queue row in front of the newly handed-off completion:
        # it would delay an otherwise exact fast GET by one extra idle update.
        # Without that scan authority, retain the one-tick Queue display while
        # the pending-completion owner waits for its proof.
        lftp_statuses = lftp_statuses if retired_queue_dispatches and joint_reconciliation_final \
            else displayed_lftp_statuses
        current_downloading_file_names = [
            (s.name, s.path_pair_id, s.path_pair_name)
            for s in lftp_statuses if s.state == LftpJobStatus.State.RUNNING
        ]
        # Duplicate rows are ambiguous, not a proved transfer retirement.
        # Keep their running identities in completion detection only, so an
        # invalid filtered poll cannot turn a live floor into a completion.
        completion_downloading_file_names = list(current_downloading_file_names)
        if raw_duplicate_status_file_ids:
            completion_downloading_file_names.extend(
                (s.name, s.path_pair_id, s.path_pair_name)
                for s in raw_lftp_statuses
                if s.file_id in raw_duplicate_status_file_ids and
                s.state == LftpJobStatus.State.RUNNING
            )
        completion_candidate_ids = {
            ModelFile.build_file_id(file_name, path_pair_id)
            for file_name, path_pair_id, _ in (
                controller._Controller__prev_downloading_file_names | retired_queue_dispatches
            )
        }
        retired_job_identities: dict[str, tuple[int, str]] = {}
        for status in pre_poll_lftp_statuses:
            if status.state == LftpJobStatus.State.RUNNING and type(status.id) is int and \
                    status.id >= 0 and isinstance(status.type.value, str) and \
                    status.file_id in completion_candidate_ids:
                retired_job_identities[status.file_id] = (status.id, status.type.value)
        snapshot_identity_reader = getattr(
            type(model_builder), "recent_live_transfer_snapshot_identities", None,
        )
        retired_identity_resolution = "snapshot_reader_unavailable"
        if callable(snapshot_identity_reader):
            try:
                for file_id, identity in model_builder.recent_live_transfer_snapshot_identities(
                        completion_candidate_ids,
                ).items():
                    retired_job_identities.setdefault(file_id, identity)
                retired_identity_resolution = "snapshot_lookup_succeeded"
            except Exception:
                retired_identity_resolution = "snapshot_lookup_failed"
                # A failed snapshot lookup is not evidence that a name-only
                # retirement is safe. Drop even partial lookup results and
                    # pass the meaningful empty map so the builder retains floors
                    # conservatively until a later boundary supplies identity.
                retired_job_identities = {}

        completion_status_membership_by_file_id = None
        retired_identity_sources = None
        try:
            # This projection is diagnostic-only and stays behind the same
            # completion trace gate. It joins existing status containers for
            # identities that the completion detector will actually consume.
            if self._completion_gate_trace_enabled():
                retired_identity_sources = {}
                for status in pre_poll_lftp_statuses:
                    identity = retired_job_identities.get(getattr(status, "file_id", None))
                    status_identity = (getattr(status, "id", None),
                                       getattr(getattr(status, "type", None), "value", None))
                    if getattr(status, "state", None) == LftpJobStatus.State.RUNNING and \
                            identity == status_identity and type(status_identity[0]) is int and \
                            status_identity[0] >= 0 and isinstance(status_identity[1], str) and \
                            status_identity[1]:
                        retired_identity_sources[status.file_id] = "pre_poll_status"
                if retired_identity_resolution == "snapshot_lookup_succeeded":
                    for file_id in retired_job_identities:
                        retired_identity_sources.setdefault(file_id, "builder_snapshot")
                consumed_running_entries = set(completion_downloading_file_names)
                previous_running_entries = getattr(
                    controller, "_Controller__prev_downloading_file_names", set(),
                )
                pending_dispatches = getattr(
                    controller, "_Controller__pending_queue_dispatches", {},
                )

                def status_states_by_file_id(statuses) -> dict[str, set[str]]:
                    result: dict[str, set[str]] = {}
                    for status in statuses:
                        file_id = getattr(status, "file_id", None)
                        if not isinstance(file_id, str):
                            continue
                        state = getattr(status, "state", None)
                        if state == LftpJobStatus.State.RUNNING:
                            state_name = "running"
                        elif state == LftpJobStatus.State.QUEUED:
                            state_name = "queued"
                        elif isinstance(state, LftpJobStatus.State):
                            state_name = "other"
                        else:
                            state_name = "unknown"
                        result.setdefault(file_id, set()).add(state_name)
                    return result

                raw_status_states = status_states_by_file_id(raw_lftp_statuses)
                post_filter_status_states = status_states_by_file_id(post_filter_lftp_statuses)
                displayed_status_states = status_states_by_file_id(displayed_lftp_statuses)

                def status_membership_state(states_by_file_id, file_id: str) -> str:
                    states = states_by_file_id.get(file_id, set())
                    if not states:
                        return "absent"
                    if len(states) > 1:
                        return "mixed"
                    return next(iter(states))

                completion_status_membership_by_file_id = {}
                for entry in previous_running_entries:
                    if entry not in consumed_running_entries:
                        continue
                    name, path_pair_id, _ = entry
                    file_id = ModelFile.build_file_id(name, path_pair_id)
                    duplicate_running_retained = any(
                        getattr(status, "file_id", None) == file_id and
                        getattr(status, "state", None) == LftpJobStatus.State.RUNNING and
                        (status.name, status.path_pair_id, status.path_pair_name)
                        in consumed_running_entries
                        for status in raw_lftp_statuses
                    ) if file_id in raw_duplicate_status_file_ids else False
                    completion_status_membership_by_file_id[file_id] = {
                        "raw_status_state": status_membership_state(raw_status_states, file_id),
                        "post_filter_status_state": status_membership_state(
                            post_filter_status_states, file_id,
                        ),
                        "displayed_status_state": status_membership_state(
                            displayed_status_states, file_id,
                        ),
                        "pending_dispatch_member": isinstance(pending_dispatches, dict) and
                            file_id in pending_dispatches,
                        "raw_duplicate_member": file_id in raw_duplicate_status_file_ids,
                        "duplicate_retained_running": duplicate_running_retained,
                        "completion_consumed_running": True,
                    }
        except Exception:
            # Optional diagnostic projection must never alter update behavior.
            completion_status_membership_by_file_id = None
            retired_identity_sources = None
        self._revoke_stale_model_published_provenance(
            replacement_statuses_by_file_id(),
        )
        completion_snapshot_evictions = self._handle_lftp_completion_detection(
            completion_downloading_file_names,
            lftp_status_poll_healthy or bool(lftp_statuses),
            retired_queue_dispatches,
            defer_snapshot_eviction=True,
            retired_job_identities=retired_job_identities,
            retired_identity_resolution=retired_identity_resolution,
            lftp_status_poll_authoritative=lftp_status_poll_healthy or bool(lftp_statuses),
            lftp_status_snapshot_fresh=lftp_status_snapshot_fresh,
            lftp_status_poll_healthy=lftp_status_poll_healthy,
            lftp_status_source=lftp_status_source,
            lftp_status_poll_correlation=lftp_status_poll_correlation,
            completion_status_membership_by_file_id=completion_status_membership_by_file_id,
            retired_identity_sources=retired_identity_sources,
            latest_active_scan=latest_active_scan,
        )
        self._clear_replaced_pending_completion_floors(
            raw_lftp_statuses, poll_correlation=lftp_status_poll_correlation,
        )
        controller._Controller__active_downloading_file_names = current_downloading_file_names
        if controller._Controller__malformed_status_only_file_ids != previous_malformed_status_only_file_ids:
            controller._Controller__next_lftp_status_poll_at = None
            controller._Controller__lftp_idle_status_authoritative = False
        if latest_extract_statuses is not None:
            controller._Controller__active_extracting_file_names = [
                controller._Controller__active_extracting_file_tuple(s)
                for s in latest_extract_statuses.statuses
                if s.state == ExtractStatus.State.EXTRACTING
                and not controller._Controller__extract_status_matches_failed_result(s, latest_failed_results)
            ]
        controller._Controller__temp_diag(
            "update_model",
            lftp_status_source=lftp_status_source,
            lftp_status_poll_healthy=lftp_status_poll_healthy,
            lftp_status_snapshot_fresh=lftp_status_snapshot_fresh,
            lftp_status_count=len(lftp_statuses),
            active_downloading_count=len(controller._Controller__active_downloading_file_names),
            active_extracting_count=len(controller._Controller__active_extracting_file_names),
            last_lftp_status_count=(
                len(controller._Controller__last_lftp_statuses)
                if controller._Controller__last_lftp_statuses is not None
                else None
            ),
            next_lftp_status_poll_at=controller._Controller__next_lftp_status_poll_at,
            lftp_status_cache_expires_at=controller._Controller__lftp_status_cache_expires_at,
        )

        # Pending proof results are separate from active presentation. They
        # are accepted only for this exact current scanner and retirement.
        retirements = getattr(controller, "_Controller__pending_regular_retirements", {})
        stored_proofs = getattr(controller, "_Controller__pending_regular_proofs", None)
        if not isinstance(stored_proofs, dict):
            stored_proofs = {}
            controller._Controller__pending_regular_proofs = stored_proofs
        if isinstance(retirements, dict):
            active_process = controller._Controller__active_scan_process
            session = getattr(active_process, "session_token", None)
            admitted = getattr(controller, "_Controller__pending_regular_admitted_result", None)
            if not isinstance(admitted, tuple) or len(admitted) != 2 or admitted[0] != session:
                stored_proofs.clear()
                admitted = (session, 0)
                controller._Controller__pending_regular_admitted_result = admitted
                controller._Controller__pending_regular_request_key = None
            for stale_id in tuple(stored_proofs):
                if _pending_regular_proof_current(controller, stale_id) is None:
                    stored_proofs.pop(stale_id, None)
                    controller._Controller__pending_regular_request_key = None
            result_is_new = isinstance(latest_active_scan, ScannerResult) and \
                isinstance(session, str) and bool(session) and latest_active_scan.session_token == session and \
                type(latest_active_scan.generation) is int and \
                admitted[1] < latest_active_scan.generation <= getattr(active_process, "generation", -1)
            if result_is_new:
                # Every consumed successor supersedes the old witness, even if
                # the successor failed or did not observe this root.
                stored_proofs.clear()
                controller._Controller__pending_regular_request_key = None
                controller._Controller__pending_regular_admitted_result = (session, latest_active_scan.generation)
            if result_is_new and not latest_active_scan.failed:
                incoming_proofs = getattr(latest_active_scan, "pending_regular_proofs", {})
                if isinstance(incoming_proofs, dict):
                    for file_id, proof in incoming_proofs.items():
                        record = retirements.get(file_id)
                        if not isinstance(proof, dict) or not _pending_regular_retirement_current(controller, file_id, record):
                            continue
                        root = proof.get("root")
                        accumulator = getattr(controller, "_Controller__progressive_local_scan_state", None)
                        fences = getattr(accumulator, "_ProgressiveScanAccumulator__move_invalidations_by_root", {})
                        if proof.get("job") != record[3] or proof.get("retired_at") != record[4] or \
                                proof.get("lifecycle") != record[5] or proof.get("name") != record[1] or \
                                proof.get("pair_id") != record[2] or not isinstance(root, SystemFile) or root.is_dir or \
                                root.name != record[1] or root.path_pair_id != record[2] or \
                                _datetime_strictly_after(proof.get("started_at"), record[4]) is not True or \
                                not isinstance(fences, dict) or fences.get((record[2], record[1])):
                            continue
                        proof["scan_session"] = latest_active_scan.session_token
                        proof["scan_generation"] = latest_active_scan.generation
                        stored_proofs[file_id] = proof

        # Update the active scanner's state.
        controller._Controller__set_active_scanner_files(
            controller._Controller__active_downloading_file_names
            + controller._Controller__active_extracting_file_names
            + list(controller._Controller__pending_completion_file_names)
        )
        self._force_active_scan_for_stoppability(
            controller._Controller__active_downloading_file_names,
            latest_active_scan,
        )
        scanner = getattr(controller, "_Controller__active_scanner", None)
        request_setter = getattr(scanner, "set_pending_regular_requests", None)
        if callable(request_setter) and isinstance(retirements, dict):
            eligible = [record for file_id, record in sorted(retirements.items())
                        if _pending_regular_retirement_current(controller, file_id, record) and
                        file_id not in stored_proofs]
            cursor = getattr(controller, "_Controller__pending_regular_cursor", 0)
            if type(cursor) is not int or cursor < 0:
                cursor = 0
            if len(eligible) > 32 and latest_active_scan is not None:
                cursor = (cursor + 32) % len(eligible)
            if eligible:
                cursor %= len(eligible)
                requests = (eligible[cursor:] + eligible[:cursor])[:32]
            else:
                requests = []
                cursor = 0
            controller._Controller__pending_regular_cursor = cursor
            key = tuple(requests)
            if key != getattr(controller, "_Controller__pending_regular_request_key", None):
                request_setter(requests)
                controller._Controller__pending_regular_request_key = key
                if requests:
                    controller._Controller__active_scan_process.force_scan()

        stage_timer.switch(DURATION_MODEL_UPDATE_BUILDER_SYNC)
        scan_adoption_trace_enabled = _controller_breadcrumb_effectively_enabled(
            controller, _SCAN_ADOPTION_TRACE_CATEGORY, "info",
        )
        previous_local_scan_generation = previous_scan_authority_snapshot.get(
            "local_scan_generation",
        )
        local_scan_new_authority = latest_local_scan is not None and (
            not progressive_mode
            or bool(getattr(controller, "_Controller__progressive_local_scan_session_changed", False))
            or type(previous_local_scan_generation) is not int
            or scan_generation(latest_local_scan) != previous_local_scan_generation
        )
        current_local_scan_tick = None
        if scan_adoption_trace_enabled or _controller_breadcrumb_effectively_enabled(
                controller, "scan.authority", "info",
        ):
            current_local_scan_tick = _local_scan_tick_details(
                latest_local_scan, progressive_mode=progressive_mode,
                new_authority=bool(local_scan_new_authority),
            )
        try:
            numeric_setter = getattr(model_builder, "set_numeric_progress_trace", None)
            if callable(numeric_setter):
                numeric_setter(root_progress_tracer(getattr(controller._Controller__context, "breadcrumb_trace", None)))
        except Exception:
            pass
        active_scan_numeric_provenance = {}
        try:
            if latest_active_scan is not None:
                active_scan_numeric_provenance = {
                    "active_generation": scan_generation(latest_active_scan),
                    "active_produced_ms": int(latest_active_scan.timestamp.timestamp() * 1000),
                    "active_admitted_ms": int(time.time_ns() // 1_000_000),
                }
        except Exception:
            pass
        model_builder.set_stop_resume_trace_cycle_context({
            "lftp_status_source": lftp_status_source,
            "lftp_poll_correlation": lftp_status_poll_correlation,
            "lftp_status_healthy": lftp_status_poll_healthy,
            "lftp_status_fresh": lftp_status_snapshot_fresh,
            "lftp_status_count": len(lftp_statuses),
            "input_provenance": _status_input_provenance(controller),
            "active_scan_provenance": active_scan_numeric_provenance,
            "active_scan_arrived": latest_active_scan is not None,
            "local_scan_arrived": latest_local_scan is not None,
            "remote_scan_arrived": latest_remote_scan is not None,
            "local_scan_tick": current_local_scan_tick,
        })
        if render_lane is not None:
            render_status = render_lane.current_status_snapshot()
            model_builder.set_active_scan_status_epoch(
                render_status.publication_epoch if render_status is not None else None,
            )
        # Update model builder state.
        local_pair_sources_committed_for_event: dict[Optional[str], tuple[str, int]] = {}
        remote_pair_sources_committed_for_event: dict[Optional[str], tuple[str, int]] = {}

        def fallback_source_kwargs(pair_id, *, local_supplied, remote_supplied):
            if render_lane is None or type(model_builder) is not ModelBuilder or not isinstance(pair_id, str):
                return {}
            tokens = getattr(controller, "_Controller__scan_authority_tokens", {})
            proofs = []
            for side, supplied in (("local", local_supplied), ("remote", remote_supplied)):
                accumulator = getattr(controller, f"_Controller__progressive_{side}_scan_state", None)
                scanner = getattr(controller, f"_Controller__{side}_scan_process", None)
                if not isinstance(accumulator, _ProgressiveScanAccumulator) or not isinstance(scanner, ScannerProcess):
                    return {}
                token = accumulator.completed_pair_token(pair_id)
                cohort = scanner.root_scan_authority_snapshot(pair_id)
                if (token is None or cohort is None
                        or cohort[0] != token[0] or not cohort[2] <= token[1] <= cohort[1]):
                    return {}
                if supplied:
                    final = latest_local_scan if side == "local" else latest_remote_scan
                    if (final is None or final.failed or not final.is_scan_final
                            or getattr(final, "_scan_authority_tokens_by_pair", {}).get(pair_id) != token):
                        return {}
                elif tokens.get(side, {}).get(pair_id) != token:
                    return {}
                proofs.append(FallbackScanAuthority(token[0], token[1], cohort[2]))
            return {"source_authority": FallbackSourceAuthority(
                pair_id, proofs[0], proofs[1], controller._Controller__path_pair_refresh_generation,
                id(model), model.structure_generation,
            )}

        authoritative_pair_delta_builds: list[object] = []
        authoritative_pair_delta_staged_count = 0
        authoritative_pair_fallback_required = False
        authoritative_pair_fallback_reason: Optional[str] = None
        local_scan_failed = False
        remote_files: list[SystemFile] = []
        if latest_remote_scan is not None:
            record_scan_result_attribution("remote", latest_remote_scan)
            remote_scan_failed = bool(getattr(latest_remote_scan, "failed", False))
            if progressive_mode:
                remote_files = joint_remote_files
            else:
                remote_files = _merge_targeted_legacy_scan_files(
                    controller,
                    "remote",
                    latest_remote_scan,
                    filter_excluded_files(latest_remote_scan.files, self._get_exclude_patterns(controller)),
                )
            remote_final = bool(getattr(latest_remote_scan, "is_scan_final", True)) and \
                not bool(getattr(latest_remote_scan, "unknown_path_pair_ids", set()))
            if remote_final and not progressive_mode:
                controller._Controller__last_remote_reconciliation_healthy = not remote_scan_failed
            if not remote_scan_failed and not progressive_mode:
                model_builder.set_remote_files(remote_files)
            if not remote_scan_failed:
                _record_selected_root_scan_join(
                    controller, latest_remote_scan, side="remote",
                    pending_targets=controller._Controller__pending_completion_file_names,
                )
            if _controller_breadcrumb_effectively_enabled(controller, "scan.result", "info"):
                controller._Controller__record_breadcrumb(
                    stage="scan",
                    message="remote_scan_result",
                    details={
                        "file_count": len(remote_files),
                        "failed": remote_scan_failed,
                        "error_message": latest_remote_scan.error_message,
                        "is_progress": bool(getattr(latest_remote_scan, "is_progress", False)),
                        "is_scan_final": bool(getattr(latest_remote_scan, "is_scan_final", True)),
                        "generation": scan_generation(latest_remote_scan),
                        "scanned_pair_count": scan_pair_count(latest_remote_scan, "scanned_path_pair_ids"),
                        "completed_pair_count": scan_pair_count(latest_remote_scan, "completed_path_pair_ids"),
                        "unknown_pair_count": scan_pair_count(latest_remote_scan, "unknown_path_pair_ids"),
                        "joint_publication_allowed": progressive_joint_publication_allowed,
                        "joint_authoritative": joint_authoritative_for_breadcrumb,
                        "joint_local_root_count": len(joint_local_files),
                        "joint_remote_root_count": len(joint_remote_files),
                    },
                    event_type="failure" if remote_scan_failed else "state_transition",
                    category="scan.result",
                    level="info",
                    corr_id=controller._Controller__trace_corr_id_from_files(remote_files, "remote_scan"),
                )
        if latest_local_scan is not None:
            record_scan_result_attribution("local", latest_local_scan)
            # A failed local scan may contain a partial/empty result. Keep the
            # last authoritative local snapshot and its history until a
            # healthy scan proves absence.
            local_scan_failed = bool(getattr(latest_local_scan, "failed", False))
            local_final = bool(getattr(latest_local_scan, "is_scan_final", True)) and \
                not bool(getattr(latest_local_scan, "unknown_path_pair_ids", set()))
            inventory_observer = getattr(model_builder, "observe_local_scan_result", None)
            if callable(inventory_observer):
                raw_scanned_ids = getattr(latest_local_scan, "scanned_path_pair_ids", set())
                raw_completed_ids = getattr(latest_local_scan, "completed_path_pair_ids", set())
                raw_unknown_ids = getattr(latest_local_scan, "unknown_path_pair_ids", set())
                inventory_observer(
                    set(raw_scanned_ids) if isinstance(raw_scanned_ids, set) else set(),
                    set(raw_completed_ids) if isinstance(raw_completed_ids, set) else set(),
                    set(raw_unknown_ids) if isinstance(raw_unknown_ids, set) else set(),
                    local_scan_failed,
                    set(getattr(controller, "_Controller__path_pairs_by_id", {}).keys()) or {None},
                    set(getattr(latest_local_scan, "recoverable_failure_path_pair_ids", set()) or set()),
                    getattr(latest_local_scan, "terminal_failure_path_pair_ids", None),
                )
            if local_final and not progressive_mode:
                controller._Controller__last_local_reconciliation_healthy = not local_scan_failed
            recovered_extracted_file_ids = []
            if not local_scan_failed and local_final:
                if not progressive_mode:
                    accepted_local_files = _merge_targeted_legacy_scan_files(
                        controller, "local", latest_local_scan, latest_local_scan.files,
                    )
                    _run_local_root_proof_writer(
                        controller, model_builder, "set_local_files", "legacy_scan_final",
                        lambda: model_builder.set_local_files(accepted_local_files),
                        target_ids=lambda: diagnostic_target_root_ids(
                            (ModelFile.build_file_id(file.name, file.path_pair_id) for file in accepted_local_files),
                            root_proof=True,
                        ),
                    )
                    _record_selected_root_scan_join(
                        controller, latest_local_scan, side="local",
                        pending_targets=controller._Controller__pending_completion_file_names,
                        local_scan_mode="legacy", accepted_local_roots=accepted_local_files,
                        selected_root_targets=current_local_scan_root_targets(),
                    )
                    inventory_completion = getattr(model_builder, "record_local_inventory_completion", None)
                    if callable(inventory_completion):
                        completed_ids = set(getattr(latest_local_scan, "completed_path_pair_ids", set()))
                        if not completed_ids:
                            completed_ids = set(getattr(latest_local_scan, "scanned_path_pair_ids", {None}))
                        inventory_completion(completed_ids)
                if scan_adoption_trace_enabled and local_scan_new_authority:
                    try:
                        _record_scan_adoption_breadcrumb(
                            controller,
                            local_scan_generation=scan_generation(latest_local_scan),
                            local_scan_final=local_final,
                            local_scan_healthy=True,
                            phase="source_accepted",
                            source_roots=latest_local_scan.files,
                            source_adoption=(
                                "awaiting_joint" if progressive_mode else "accepted_current"
                            ),
                            local_scan_tick=current_local_scan_tick,
                        )
                    except Exception:
                        controller.logger.debug("Ignoring scan adoption breadcrumb failure", exc_info=True)
                raw_recovered_ids = getattr(latest_local_scan, "managed_extract_file_ids", [])
                if isinstance(raw_recovered_ids, (list, tuple, set)):
                    recovered_items = cast(list[object] | tuple[object, ...] | set[object], raw_recovered_ids)
                    recovered_extracted_file_ids = [
                        file_id for file_id in recovered_items
                        if isinstance(file_id, str)
                        and self._normalize_scoped_persist_key(
                            file_id,
                            set(getattr(controller, "_Controller__path_pairs_by_id", {}).keys()),
                        ) == file_id
                    ]
                persist.extracted_file_names.update(recovered_extracted_file_ids)
            if _controller_breadcrumb_effectively_enabled(controller, "scan.result", "info"):
                controller._Controller__record_breadcrumb(
                    stage="scan",
                    message="local_scan_result",
                    details={
                        "file_count": len(latest_local_scan.files),
                        "managed_extract_file_count": len(recovered_extracted_file_ids),
                        "is_progress": bool(getattr(latest_local_scan, "is_progress", False)),
                        "is_scan_final": bool(getattr(latest_local_scan, "is_scan_final", True)),
                        "generation": scan_generation(latest_local_scan),
                        "scanned_pair_count": scan_pair_count(latest_local_scan, "scanned_path_pair_ids"),
                        "completed_pair_count": scan_pair_count(latest_local_scan, "completed_path_pair_ids"),
                        "unknown_pair_count": scan_pair_count(latest_local_scan, "unknown_path_pair_ids"),
                        "joint_publication_allowed": progressive_joint_publication_allowed,
                        "joint_authoritative": joint_authoritative_for_breadcrumb,
                        "joint_local_root_count": len(joint_local_files),
                        "joint_remote_root_count": len(joint_remote_files),
                    },
                    event_type="state_transition",
                    category="scan.result",
                    level="info",
                    corr_id=controller._Controller__trace_corr_id_from_files(latest_local_scan.files, "local_scan"),
                )
            unknown_local_ids = joint_unknown_local_ids if progressive_mode else set(
                getattr(latest_local_scan, "unknown_path_pair_ids", set())
            )
            if local_scan_failed and not unknown_local_ids:
                unknown_local_ids = set(getattr(latest_local_scan, "scanned_path_pair_ids", {None}))
            setter_unknown_local = getattr(model_builder, "set_unknown_local_path_pair_ids", None)
            if callable(setter_unknown_local) and not progressive_mode:
                unknown_snapshotter = getattr(model_builder, "unknown_local_path_pair_ids_snapshot", None)
                unknown_before_setter = set(unknown_snapshotter()) if callable(unknown_snapshotter) else set()
                setter_unknown_local(unknown_local_ids)
                unknown_overlay_changed = unknown_before_setter != set(unknown_local_ids)
        if progressive_mode and joint_reconciler is not None:
            # A lossless full-pair completion owns that side's source bucket
            # independently of sibling-pair finality. The result's completed
            # IDs are per-drain; intersecting them with accumulator authority
            # and the exact process token prevents stale or partial scans from
            # replacing either side. An absent side is preserved by Builder.
            if not joint_reconciliation_final:
                local_pair_replacer = getattr(
                    model_builder, "replace_completed_pair_sources_for_full_rebuild", None,
                )
                local_pair_replacer_capable = callable(getattr(
                    type(model_builder), "replace_completed_pair_sources_for_full_rebuild", None,
                ))
                unknown_snapshotter = getattr(
                    model_builder, "unknown_local_path_pair_ids_snapshot", None,
                )
                accepted_local_pair_ids: set[Optional[str]] = set()
                accepted_remote_pair_ids: set[Optional[str]] = set()
                local_files_by_pair: dict[Optional[str], list[SystemFile]] = {}
                remote_files_by_pair: dict[Optional[str], list[SystemFile]] = {}
                unknown_after_local_completion: Optional[set[Optional[str]]] = None

                local_authority_tokens = getattr(
                    latest_local_scan, "_scan_authority_tokens_by_pair", None,
                ) if latest_local_scan is not None else None
                local_process_session = _current_scan_session_token(controller, "local")
                if local_pair_replacer_capable and callable(local_pair_replacer) and \
                        latest_local_scan is not None and \
                        not bool(getattr(latest_local_scan, "failed", False)) and \
                        callable(unknown_snapshotter) and \
                        isinstance(local_accumulator, _ProgressiveScanAccumulator) and \
                        isinstance(local_authority_tokens, dict) and \
                        isinstance(local_process_session, str) and \
                        latest_local_scan.session_token == local_process_session and \
                        local_accumulator.session_token == local_process_session:
                    accepted_local_pair_ids = set(
                        getattr(latest_local_scan, "completed_path_pair_ids", set())
                    ).intersection(local_accumulator.completed_pairs()) \
                        .difference(local_accumulator.incomplete_pairs()) \
                        .difference(set(getattr(latest_local_scan, "unknown_path_pair_ids", set())))
                    accepted_local_pair_ids = {
                        pair_id for pair_id in accepted_local_pair_ids
                        if isinstance(local_authority_tokens.get(pair_id), tuple) and
                        len(local_authority_tokens[pair_id]) == 2 and
                        local_authority_tokens[pair_id][0] == local_process_session and
                        type(local_authority_tokens[pair_id][1]) is int and
                        local_authority_tokens[pair_id][1] >= 0
                    }
                    if accepted_local_pair_ids:
                        local_snapshot = local_accumulator.snapshot_for_pairs(accepted_local_pair_ids)
                        for (path_pair_id, _), source in local_snapshot.items():
                            local_files_by_pair.setdefault(path_pair_id, []).append(source)
                        locally_resolved_pair_ids = accepted_local_pair_ids.difference(
                            joint_unknown_local_ids,
                        )
                        unknown_after_local_completion = set(unknown_snapshotter()) \
                            .difference(locally_resolved_pair_ids)

                remote_accumulator = getattr(
                    controller, "_Controller__progressive_remote_scan_state", None,
                )
                remote_authority_tokens = getattr(
                    latest_remote_scan, "_scan_authority_tokens_by_pair", None,
                ) if latest_remote_scan is not None else None
                remote_process_session = _current_scan_session_token(controller, "remote")
                if local_pair_replacer_capable and callable(local_pair_replacer) and \
                        latest_remote_scan is not None and \
                        not bool(getattr(latest_remote_scan, "failed", False)) and \
                        isinstance(remote_accumulator, _ProgressiveScanAccumulator) and \
                        isinstance(remote_authority_tokens, dict) and \
                        isinstance(remote_process_session, str) and \
                        latest_remote_scan.session_token == remote_process_session and \
                        remote_accumulator.session_token == remote_process_session:
                    accepted_remote_pair_ids = set(
                        getattr(latest_remote_scan, "completed_path_pair_ids", set())
                    ).intersection(remote_accumulator.completed_pairs()) \
                        .difference(remote_accumulator.incomplete_pairs()) \
                        .difference(set(getattr(latest_remote_scan, "unknown_path_pair_ids", set())))
                    accepted_remote_pair_ids = {
                        pair_id for pair_id in accepted_remote_pair_ids
                        if isinstance(remote_authority_tokens.get(pair_id), tuple) and
                        len(remote_authority_tokens[pair_id]) == 2 and
                        remote_authority_tokens[pair_id][0] == remote_process_session and
                        type(remote_authority_tokens[pair_id][1]) is int and
                        remote_authority_tokens[pair_id][1] >= 0
                    }
                    if accepted_remote_pair_ids:
                        remote_snapshot = remote_accumulator.snapshot_for_pairs(accepted_remote_pair_ids)
                        for (path_pair_id, _), source in remote_snapshot.items():
                            remote_files_by_pair.setdefault(path_pair_id, []).append(source)

                if local_pair_replacer_capable and callable(local_pair_replacer):
                    for path_pair_id in accepted_local_pair_ids.union(accepted_remote_pair_ids):
                        local_completed = path_pair_id in accepted_local_pair_ids
                        remote_completed = path_pair_id in accepted_remote_pair_ids
                        local_pair_replacer(
                            path_pair_id,
                            local_files_by_pair.get(path_pair_id, []) if local_completed else None,
                            remote_files_by_pair.get(path_pair_id, []) if remote_completed else None,
                            unknown_after_local_completion if local_completed else None,
                            **fallback_source_kwargs(path_pair_id, local_supplied=local_completed,
                                                     remote_supplied=remote_completed),
                        )
                        if local_completed:
                            local_pair_sources_committed_for_event[path_pair_id] = local_authority_tokens[path_pair_id]
                        if remote_completed:
                            remote_pair_sources_committed_for_event[path_pair_id] = remote_authority_tokens[path_pair_id]
            if progressive_joint_publication_allowed:
                if joint_reconciliation_final:
                    # A later completed progressive scan can replace exactly
                    # one pair.  Stage that source replacement here; actual
                    # mutation/adoption occurs beside model publication below.
                    # Any uncertain shape retains the existing whole-source
                    # setters and global rebuild path.
                    pair_delta_builder = getattr(model_builder, "build_authoritative_pair_roots", None)
                    # ``MagicMock`` fabricates arbitrary callable attributes;
                    # require a declared class capability so tests and legacy
                    # adapters retain the conservative whole-source path.
                    pair_delta_capable = callable(getattr(
                        type(model_builder), "build_authoritative_pair_roots", None
                    ))
                    if scoped_final_pair_ids and pair_delta_capable and callable(pair_delta_builder):
                        for pair_id in scoped_final_pair_ids:
                            try:
                                pair_local_sources = [
                                    file for file in joint_local_files if file.path_pair_id == pair_id
                                ]
                                pair_remote_sources = [
                                    file for file in joint_remote_files if file.path_pair_id == pair_id
                                ]
                                pair_target_ids = {
                                    ModelFile.build_file_id(name, target_pair)
                                    for name, target_pair, _ in controller._Controller__pending_completion_file_names
                                    if target_pair == pair_id
                                }
                                pair_target_ids.update(
                                    ModelFile.build_file_id(file.name, pair_id)
                                    for file in pair_local_sources + pair_remote_sources
                                )
                                pair_diagnostic_ids = diagnostic_target_root_ids(pair_target_ids)
                                pair_diagnostic_kwargs = {"diagnostic_target_root_ids": pair_diagnostic_ids} \
                                    if pair_diagnostic_ids else {}
                                pair_build = pair_delta_builder(
                                    pair_id,
                                    pair_local_sources,
                                    pair_remote_sources,
                                    joint_unknown_local_ids,
                                    **pair_diagnostic_kwargs,
                                )
                            except Exception:
                                pair_build = None
                            if pair_build is None:
                                authoritative_pair_delta_builds = []
                                authoritative_pair_fallback_required = True
                                authoritative_pair_fallback_reason = CANDIDATE_PAIR_FALLBACK_REASON_EXCEPTION
                                break
                            authoritative_pair_delta_builds.append(pair_build)
                    if authoritative_pair_fallback_required:
                        pair_fallback_replacer = getattr(
                            model_builder, "replace_completed_pair_sources_for_full_rebuild", None
                        )
                        if callable(pair_fallback_replacer):
                            for pair_id in scoped_final_pair_ids or set():
                                pair_fallback_replacer(
                                    pair_id,
                                    [file for file in joint_local_files if file.path_pair_id == pair_id],
                                    [file for file in joint_remote_files if file.path_pair_id == pair_id],
                                    joint_unknown_local_ids,
                                    **fallback_source_kwargs(pair_id, local_supplied=True, remote_supplied=True),
                                )
                            progressive_source_buckets_adopted = True
                        else:
                            # A legacy builder cannot preserve pair buckets;
                            # retain its established whole-source adapter.
                            _run_local_root_proof_writer(
                                controller, model_builder, "set_local_files", "progressive_pair_fallback",
                                lambda: model_builder.set_local_files(joint_local_files),
                                target_ids=lambda: diagnostic_target_root_ids(
                                    (ModelFile.build_file_id(file.name, file.path_pair_id) for file in joint_local_files),
                                    root_proof=True,
                                ),
                            )
                            model_builder.set_remote_files(joint_remote_files)
                            progressive_source_buckets_adopted = True
                    elif not authoritative_pair_delta_builds:
                        _run_local_root_proof_writer(
                            controller, model_builder, "set_local_files", "progressive_joint_no_delta",
                            lambda: model_builder.set_local_files(joint_local_files),
                            target_ids=lambda: diagnostic_target_root_ids(
                                (ModelFile.build_file_id(file.name, file.path_pair_id) for file in joint_local_files),
                                root_proof=True,
                            ),
                        )
                        model_builder.set_remote_files(joint_remote_files)
                        progressive_source_buckets_adopted = True
                        inventory_completion = getattr(model_builder, "record_local_inventory_completion", None)
                        if callable(inventory_completion):
                            # Multi-pair progressive finals intentionally use
                            # the established whole-source publication path.
                            # ``scoped_final_pair_ids`` is only populated for
                            # the single-pair delta transaction, so using it
                            # here stranded every completed inventory at
                            # scanning despite authoritative local sources.
                            # Local and remote progressive scanners complete
                            # independently.  A remote-only final tick still
                            # reconciles against the local accumulator's
                            # standing authority, so the current local event
                            # can legitimately be absent here.
                            local_accumulator = getattr(
                                controller, "_Controller__progressive_local_scan_state", None
                            )
                            completed_inventory_ids = local_accumulator.completed_pairs() \
                                if isinstance(local_accumulator, _ProgressiveScanAccumulator) else set(
                                    getattr(latest_local_scan, "completed_path_pair_ids", set())
                                ) if latest_local_scan is not None else set()
                            inventory_snapshotter = getattr(
                                model_builder, "local_library_inventory_snapshot", None,
                            )
                            if callable(inventory_snapshotter):
                                inventory_snapshot = inventory_snapshotter()
                                inventory_by_pair = inventory_snapshot[1] \
                                    if isinstance(inventory_snapshot, tuple) and len(inventory_snapshot) == 2 and \
                                    isinstance(inventory_snapshot[1], dict) else {}
                                completed_inventory_ids = {
                                    path_pair_id for path_pair_id in completed_inventory_ids
                                    if getattr(inventory_by_pair.get(path_pair_id), "state", None) != "up_to_date"
                                }
                            inventory_completion(completed_inventory_ids)
                if progressive_joint_first_partial_publication:
                    controller._Controller__progressive_joint_first_publication = True
            if joint_reconciliation_final:
                controller._Controller__last_local_reconciliation_healthy = True
                controller._Controller__last_remote_reconciliation_healthy = True
                controller._Controller__progressive_joint_first_publication = True
                controller._Controller__progressive_joint_authoritative = True
        if local_noop_inventory_completion_ids:
            inventory_completion = getattr(model_builder, "record_local_inventory_completion", None)
            if callable(inventory_completion):
                inventory_completion(local_noop_inventory_completion_ids)
        def reconciled_pair_ids(
                side: str, result: Optional[ScannerResult]) -> Optional[set[str | None]]:
            session_changed = bool(getattr(
                controller, "_Controller__progressive_{}_scan_session_changed".format(side), False
            ))
            if result is None and not session_changed:
                return None
            current = set(getattr(
                controller, "_Controller__reconciled_{}_path_pair_ids".format(side), set()
            ))
            if progressive_mode:
                accumulator = getattr(
                    controller, "_Controller__progressive_{}_scan_state".format(side), None
                )
                if isinstance(accumulator, _ProgressiveScanAccumulator):
                    return accumulator.completed_pairs()
                return set(getattr(result, "completed_path_pair_ids", set())) if result is not None else set()

            raw_scanned = getattr(result, "scanned_path_pair_ids", {None})
            scanned = set(raw_scanned) if isinstance(raw_scanned, set) else set()
            raw_unknown = getattr(result, "unknown_path_pair_ids", set())
            unknown = set(raw_unknown) if isinstance(raw_unknown, set) else set()
            affected = {
                item for item in scanned | unknown if item is None or isinstance(item, str)
            }
            healthy = not bool(getattr(result, "failed", False)) \
                and bool(getattr(result, "is_scan_final", True)) and not unknown
            covered = affected if healthy else set()
            if not bool(getattr(result, "is_targeted_scan", False)):
                return covered
            current.difference_update(affected)
            current.update(covered)
            return current

        local_reconciled_ids = reconciled_pair_ids("local", latest_local_scan)
        remote_reconciled_ids = reconciled_pair_ids("remote", latest_remote_scan)
        if local_reconciled_ids is not None or remote_reconciled_ids is not None:
            recorder = getattr(controller, "_record_path_pair_reconciliation", None)
            if callable(recorder):
                recorder(local_reconciled_ids, remote_reconciled_ids)
            token_recorder = getattr(controller, "_record_path_pair_scan_tokens", None)
            if callable(token_recorder):
                token_recorder(latest_local_scan, latest_remote_scan)
        # Status identities scope active scanner roots.  Publish them to the
        # builder first so a same-tick active result cannot create an unscoped
        # alias beside an already-scoped model root.
        model_builder.set_lftp_statuses(lftp_statuses)
        persisted_display_floors = getattr(controller._Controller__persist, "display_progress_floors", None)
        persisted_floors_setter = getattr(model_builder, "set_persisted_display_progress_floors", None)
        if isinstance(model_builder, ModelBuilder) and isinstance(persisted_display_floors, dict) and \
                callable(persisted_floors_setter):
            persisted_floors_setter(persisted_display_floors)
        if latest_active_scan is not None:
            record_scan_result_attribution("active", latest_active_scan)
            active_scan_files = list(latest_active_scan.files)
            raw_active_scan_files = active_scan_files
            handoff_file_ids = controller._Controller__successful_final_move_handoff_file_ids
            handoff_suppressed_file_ids = set()
            if handoff_file_ids:
                active_scan_root_ids = {
                    ModelFile.build_file_id(
                        active_file.name,
                        getattr(active_file, "path_pair_id", None),
                    )
                    for active_file in active_scan_files
                }
                handoff_suppressed_file_ids = handoff_file_ids.intersection(active_scan_root_ids)
                if not bool(getattr(latest_active_scan, "failed", False)):
                    handoff_file_ids.intersection_update(active_scan_root_ids)
                active_scan_files = [
                    active_file
                    for active_file in active_scan_files
                    if ModelFile.build_file_id(
                        active_file.name,
                        getattr(active_file, "path_pair_id", None),
                    ) not in handoff_file_ids
                ]
            if active_scan_trace_enabled:
                def record_active_scan_setter_outcome(succeeded: bool) -> None:
                    _record_active_scan_adoption_join(
                        controller, latest_active_scan,
                        pre_poll_targets=pre_poll_active_scan_targets,
                        pre_poll_targets_incomplete=pre_poll_active_scan_targets_incomplete,
                        pending_targets=controller._Controller__pending_completion_file_names,
                        active_files=active_scan_files,
                        setter_succeeded=succeeded,
                        poll_correlation=lftp_status_poll_correlation,
                        raw_active_files=raw_active_scan_files,
                        handoff_file_ids=handoff_suppressed_file_ids,
                        current_process_final_file_ids=getattr(
                            controller, "_Controller__current_process_final_publication_file_ids", None,
                        ),
                    )

                try:
                    model_builder.set_active_files(active_scan_files)
                except Exception:
                    record_active_scan_setter_outcome(False)
                    raise
                else:
                    record_active_scan_setter_outcome(True)
            else:
                model_builder.set_active_files(active_scan_files)
            if render_lane is None:
                accept_display_scan = getattr(controller, "_accept_ordinary_stop_display_scan", None)
                if callable(accept_display_scan):
                    accept_display_scan(latest_active_scan)
            if _controller_breadcrumb_effectively_enabled(controller, "scan.result", "info"):
                controller._Controller__record_breadcrumb(
                    stage="scan",
                    message="active_scan_result",
                    details={
                        "file_count": len(latest_active_scan.files),
                        "malformed_status_only_file_count": len(latest_active_scan.malformed_status_only_file_ids),
                    },
                    event_type="state_transition",
                    category="scan.result",
                    level="info",
                    corr_id=controller._Controller__trace_corr_id_from_files(latest_active_scan.files, "active_scan"),
                )
        completed_snapshot_ids, preserved_overlay_ids, retired_snapshot_identities = \
            completion_snapshot_evictions if isinstance(completion_snapshot_evictions, tuple) and \
            len(completion_snapshot_evictions) == 3 else (set(), set(), {})
        if completed_snapshot_ids:
            evict_snapshots = getattr(
                model_builder,
                "evict_recent_live_transfer_snapshots_for_completed_file_ids",
                None,
            )
            if callable(evict_snapshots):
                eviction_kwargs: dict[str, object] = {}
                if preserved_overlay_ids:
                    eviction_kwargs["preserve_file_ids"] = preserved_overlay_ids
                # The updater always uses identity-aware completion handoff;
                # {} means the retired identity could not be proven and must
                # therefore retain the snapshot conservatively.
                eviction_kwargs["retired_job_identities"] = retired_snapshot_identities
                self._evict_recent_completion_snapshots(
                    evict_snapshots,
                    completed_snapshot_ids,
                    reason="retirement_deferred",
                    poll_correlation=lftp_status_poll_correlation,
                    retired_identity_sources=retired_identity_sources,
                    checkpoint_scan=latest_active_scan if self._completion_gate_trace_enabled() else None,
                    **eviction_kwargs,
                )
        if lftp_status_snapshot_fresh and not lftp_status_poll_healthy and not lftp_statuses:
            model_builder.evict_recent_live_transfer_snapshots_missing_roots(
                {status.file_id for status in lftp_statuses}
            )
        if latest_extract_statuses is not None:
            model_builder.set_extract_statuses(latest_extract_statuses.statuses)
            extract_trace_enabled = _controller_breadcrumb_effectively_enabled(
                controller, "extract.result", "info",
            )
            if extract_trace_enabled:
                controller._Controller__record_breadcrumb(
                    stage="extract",
                    message="extract_status_result",
                    details={
                        "status_count": len(latest_extract_statuses.statuses),
                        "extracting_count": len([
                            s for s in latest_extract_statuses.statuses if s.state == ExtractStatus.State.EXTRACTING
                        ]),
                    },
                    event_type="state_transition",
                    category="extract.result",
                    level="info",
                    corr_id="extract:aggregate",
                    trace_scope="aggregate",
                )
            if controller._Controller__is_target_archive_trace_enabled():
                for status in latest_extract_statuses.statuses:
                    trace_target_file = controller._Controller__find_target_archive_model_file(status.name)
                    if trace_target_file is not None:
                        controller._Controller__trace_target_archive_event("extract_status", {
                            "file": controller._Controller__summarize_target_archive_file(trace_target_file),
                            "is_dir": status.is_dir,
                            "state": getattr(status.state, "name", status.state),
                        })
        if latest_validation_statuses is not None:
            model_builder.set_validation_statuses(latest_validation_statuses.statuses)
            terminal_validation_ids = {
                status.file_id for status in latest_validation_statuses.statuses
                if status.state in (ModelFile.State.VALIDATED, ModelFile.State.CORRUPT)
            }
            recorder = getattr(controller, "_record_worker_terminal_ids", None)
            if callable(recorder) and terminal_validation_ids:
                recorder(set(), terminal_validation_ids)
        def _is_known_extract_result_pair(
            result: ExtractCompletedResult | ExtractFailedResult, result_kind: str
        ) -> bool:
            path_pair_id = getattr(result, "path_pair_id", None)
            if path_pair_id is None:
                return True
            if controller._Controller__get_path_pair(path_pair_id) is not None:
                return True
            controller.logger.warning(
                "Ignoring extract %s for '%s': pair '%s' no longer exists",
                result_kind,
                result.name,
                path_pair_id,
            )
            return False

        if latest_extracted_results:
            known_extracted_results: list[ExtractCompletedResult] = []
            extract_trace_enabled = _controller_breadcrumb_effectively_enabled(
                controller, "extract.result", "info",
            )
            extracted_result_summaries: Optional[list[dict[str, object]]] = [] \
                if extract_trace_enabled else None
            for result in latest_extracted_results:
                if not _is_known_extract_result_pair(result, "completion"):
                    continue
                known_extracted_results.append(result)
                extracted_file_id = result.file_id
                if (
                    extracted_file_id is None
                    or ControllerPersist._canonical_file_id(extracted_file_id, None) != extracted_file_id
                ):
                    extracted_file_id = ModelFile.build_file_id(result.name, result.path_pair_id)
                persist.extracted_file_names.add(extracted_file_id)
                if extracted_result_summaries is not None:
                    extracted_result_summaries.append({
                        "name": result.name,
                        "file_id": result.file_id,
                        "is_dir": result.is_dir,
                        "path_pair_id": result.path_pair_id,
                    })
                trace_target_file = controller._Controller__find_target_archive_model_file(result.name, result.file_id)
                if trace_target_file is not None:
                    controller._Controller__trace_target_archive_event("extracted_marker_added", {
                        "file": controller._Controller__summarize_target_archive_file(trace_target_file),
                        "is_dir": result.is_dir,
                    })
            model_builder.set_extracted_files(persist.extracted_file_names)
            if known_extracted_results and extract_trace_enabled:
                controller._Controller__record_breadcrumb(
                    stage="extract",
                    message="extract_completed",
                    details={
                        "result_count": len(known_extracted_results),
                        "results": extracted_result_summaries or [],
                    },
                    event_type="state_transition",
                    category="extract.result",
                    level="info",
                    corr_id=controller._Controller__trace_corr_id_from_files(known_extracted_results, "extract"),
                )
        if latest_failed_results:
            known_failed_results: list[ExtractFailedResult] = []
            extract_trace_enabled = _controller_breadcrumb_effectively_enabled(
                controller, "extract.result", "info",
            )
            failed_result_summaries: Optional[list[dict[str, object]]] = [] \
                if extract_trace_enabled else None
            for result in latest_failed_results:
                if not _is_known_extract_result_pair(result, "failure"):
                    continue
                known_failed_results.append(result)
                if failed_result_summaries is not None:
                    failed_result_summaries.append({
                        "name": result.name,
                        "file_id": result.file_id,
                        "is_dir": result.is_dir,
                        "path_pair_id": result.path_pair_id,
                    })
            if known_failed_results and extract_trace_enabled:
                controller._Controller__record_breadcrumb(
                    stage="extract",
                    message="extract_failed",
                    details={
                        "result_count": len(known_failed_results),
                        "results": failed_result_summaries or [],
                    },
                    event_type="failure",
                    category="extract.result",
                    level="info",
                    corr_id=controller._Controller__trace_corr_id_from_files(known_failed_results, "extract"),
                )
        terminal_extract_ids = {
            result.file_id if isinstance(getattr(result, "file_id", None), str)
            else ModelFile.build_file_id(result.name, result.path_pair_id)
            for result in latest_extracted_results + latest_failed_results
        }
        recorder = getattr(controller, "_record_worker_terminal_ids", None)
        if callable(recorder) and terminal_extract_ids:
            recorder(terminal_extract_ids, set())
        model_builder.set_stopped_files(
            self._filter_keys_for_model_builder(
                persist.stopped_file_names,
                set(getattr(controller, "_Controller__path_pairs_by_id", {}).keys()),
            )
        )

        # This is presentation evidence only. A fresh admitted status may
        # establish ownership; cached continuity must match the existing
        # bounded ownership witness and may never extend its expiry.
        presentation_children: set[str] = set()
        try:
            session = getattr(controller._Controller__active_scan_process, "session_token", None)
            epoch = getattr(controller, "_Controller__progress_publication_epoch", 0)
            lifecycle_epochs = getattr(controller, "_Controller__transfer_lifecycle_epochs", {})
            expiry = getattr(controller, "_Controller__lftp_status_cache_expires_at", None)
            retry = getattr(controller, "_Controller__lftp_status_poll_retry_active", False)
            accepted = {ModelFile.build_file_id(name, pair) for name, pair, _ in
                        controller._Controller__prev_downloading_file_names}
            counts: dict[str, int] = {}
            for row in lftp_statuses:
                counts[row.file_id] = counts.get(row.file_id, 0) + 1
            valid_deadline = isinstance(expiry, datetime) and expiry.tzinfo is None and expiry > datetime.now()
            fresh_witnesses = _fresh_lftp_ownership_witnesses(
                controller, post_filter_lftp_statuses, raw_status_id_counts, lftp_status_publication_epoch,
            ) if lftp_status_source == "fresh_healthy" and lftp_status_snapshot_completed and \
                lftp_status_snapshot_fresh and lftp_status_poll_healthy else {}
            if type(session) is str and session and type(epoch) is int and isinstance(lifecycle_epochs, dict) and \
                    valid_deadline and retry is False:
                for row in lftp_statuses:
                    key = row.file_id
                    lifecycle = lifecycle_epochs.get(key, 0)
                    if counts[key] != 1 or key not in accepted or key in raw_duplicate_status_file_ids or \
                            key in controller._Controller__malformed_status_only_file_ids or \
                            row.state != LftpJobStatus.State.RUNNING or \
                            row.type not in (LftpJobStatus.Type.GET, LftpJobStatus.Type.PGET) or \
                            type(row.id) is not int or row.id < 0 or type(lifecycle) is not int:
                        continue
                    if controller._Controller__is_explicitly_stopped(row.name, row.path_pair_id):
                        continue
                    fresh_witness = fresh_witnesses.get(key)
                    fresh = fresh_witness is not None and fresh_witness.job_identity == (row.id, row.type.value)
                    witness = self.__fresh_lftp_ownership_witnesses.get(key)
                    cached = lftp_status_source in {"cached_inflight", "cached_retry"} and witness is not None and \
                        witness.job_identity == (row.id, row.type.value) and witness.lifecycle_epoch == lifecycle and \
                        witness.publication_epoch == epoch and witness.scanner_session == session and \
                        witness.cache_expires_at == expiry
                    if fresh or cached:
                        presentation_children.add(key)
        except Exception:
            presentation_children.clear()
        presentation_setter = getattr(model_builder, "set_current_child_ownership", None)
        if callable(presentation_setter):
            presentation_setter(presentation_children)

        stage_timer.switch(DURATION_MODEL_UPDATE_LIFECYCLE_MAINTENANCE)
        # A local/active scan can cache a collision while status polling is in
        # its idle cooldown.  The next fresh healthy empty poll is new
        # arbitration evidence, but the unchanged status list does not by
        # itself invalidate the model.  Request exactly one build for a
        # complete, actionable cached collision so pre-diff terminalization
        # can publish MOVE_FAILED; terminal/stopped/live/incomplete roots do
        # not keep waking the idle loop.
        retry_now = datetime.now()
        # A pending completion can become move-authoritative without changing
        # the rendered model: for example, the physical scan proof may arrive
        # before the matching Path Pair reconciliation is recorded.  Wake a
        # full build on that false-to-true edge so the pending lifecycle pass
        # can re-evaluate it.  The retained ids are acknowledgements from that
        # lifecycle pass, not from this pre-build observation: authority can
        # change while the candidate is being built, and acknowledging the
        # wake early would suppress the one later build that sees its stable
        # authority snapshot.
        current_pending_completion_pairs = {
            ModelFile.build_file_id(file_name, path_pair_id): path_pair_id
            for file_name, path_pair_id, _ in controller._Controller__pending_completion_file_names
        }
        current_pending_completion_ids = set(current_pending_completion_pairs)
        pending_authority_rebuild_ids = getattr(
            controller, "_Controller__pending_completion_authority_rebuild_ids", set()
        )
        if not isinstance(pending_authority_rebuild_ids, set):
            pending_authority_rebuild_ids = set()
            controller._Controller__pending_completion_authority_rebuild_ids = \
                pending_authority_rebuild_ids
        pending_authority_rebuild_ids.intersection_update(current_pending_completion_ids)

        reconciled_local_path_pair_ids = set(getattr(
            controller, "_Controller__reconciled_local_path_pair_ids", set()
        ))
        reconciled_remote_path_pair_ids = set(getattr(
            controller, "_Controller__reconciled_remote_path_pair_ids", set()
        ))
        local_scan_process = getattr(controller, "_Controller__local_scan_process", None)
        local_scan_session = getattr(local_scan_process, "session_token", None)
        local_scan_generation = getattr(local_scan_process, "generation", None)
        current_local_scan_authority_kwargs: dict[str, object] = {}
        scope_tokens = {}
        if type(local_scan_session) is str and local_scan_session and \
                type(local_scan_generation) is int and local_scan_generation >= 0:
            scope_snapshot = getattr(local_scan_process, "root_scan_authority_snapshot", None)
            if isinstance(model_builder, ModelBuilder) and callable(scope_snapshot):
                for pair_id in model_builder.unknown_local_path_pair_ids_snapshot().intersection(
                        reconciled_remote_path_pair_ids):
                    if not isinstance(pair_id, str):
                        continue
                    scope = scope_snapshot(pair_id)
                    if isinstance(scope, tuple) and len(scope) == 3 and scope[0] == local_scan_session and \
                            type(scope[1]) is int and type(scope[2]) is int and 0 <= scope[2] <= scope[1]:
                        scope_tokens[pair_id] = scope
            current_local_scan_authority_kwargs = {
                "local_scan_session": local_scan_session,
                "local_scan_generation": local_scan_generation,
                "reconciled_remote_path_pair_ids": frozenset(reconciled_remote_path_pair_ids),
            }
        current_local_render_authority_kwargs = (
            {**current_local_scan_authority_kwargs, "local_scan_scope_tokens": scope_tokens}
            if scope_tokens else current_local_scan_authority_kwargs
        )
        active_lftp_status_file_ids = {
            status.file_id for status in lftp_statuses
            if status.state in (
                LftpJobStatus.State.QUEUED,
                LftpJobStatus.State.RUNNING,
            ) and isinstance(status.file_id, str)
        }
        active_unscoped_lftp_status_names = {
            status.name for status in lftp_statuses
            if status.state in (
                LftpJobStatus.State.QUEUED,
                LftpJobStatus.State.RUNNING,
            ) and status.path_pair_id is None and isinstance(status.name, str)
        }

        def pending_local_scan_authority_details(
                file_id: str, pending_file: ModelFile,
        ) -> dict[str, object]:
            """Describe current scan/proof generations without changing wake authority."""
            details: dict[str, object] = {
                "process_generation": None,
                "effective_work_floor": None,
                "builder_proof_generation": None,
                "accumulator_root_generation": None,
                "accumulator_root_present": None,
                "root_run_matches_process": None,
                "builder_source_matches_accumulator": None,
                "root_start_known": None,
                "publication_retired_known": None,
                "root_vs_work_floor": "unknown",
                "root_start_vs_retired": "unknown",
                "request_baseline_known": None,
                "root_start_vs_request": "unknown",
            }
            process_session: Optional[str] = None
            process = getattr(controller, "_Controller__local_scan_process", None)
            snapshotter = getattr(process, "root_scan_authority_snapshot", None)
            if callable(snapshotter):
                try:
                    snapshot = snapshotter(pending_file.path_pair_id)
                except Exception:
                    snapshot = None
                if isinstance(snapshot, tuple) and len(snapshot) == 3:
                    session, generation, floor = snapshot
                    if type(session) is str and session and \
                            type(generation) is int and 0 <= generation <= 2**63 - 1 and \
                            type(floor) is int and 0 <= floor <= 2**63 - 1:
                        process_session = session
                        details["process_generation"] = generation
                        details["effective_work_floor"] = floor

            builder = getattr(controller, "_Controller__model_builder", None)
            proof_generation_reader = getattr(builder, "local_root_scan_proof_generation", None)
            if callable(proof_generation_reader):
                try:
                    proof_generation = proof_generation_reader(file_id)
                except Exception:
                    proof_generation = None
                if type(proof_generation) is int and 0 <= proof_generation <= 2**63 - 1:
                    details["builder_proof_generation"] = proof_generation

            publications = getattr(
                controller, "_Controller__pending_completion_publications", None,
            )
            retired_at = None
            if isinstance(publications, dict):
                publication = publications.get(file_id)
                if isinstance(publication, _PendingCompletionPublication):
                    retired_at = publication.retired_at
                    details["publication_retired_known"] = isinstance(retired_at, datetime)

            accumulator = getattr(controller, "_Controller__progressive_local_scan_state", None)
            source_reader = getattr(accumulator, "current_root_scan_source_with_proof", None)
            root_source: Optional[tuple[SystemFile, str, int]] = None
            if callable(source_reader):
                try:
                    source = source_reader(pending_file.path_pair_id, pending_file.name)
                except Exception:
                    source = None
                else:
                    if source is None:
                        details["accumulator_root_present"] = False
                        details["root_start_known"] = False
                    elif isinstance(source, tuple) and len(source) == 3:
                        root, root_session, root_generation = source
                        if isinstance(root, SystemFile) and root.is_dir and \
                                root.name == pending_file.name and \
                                root.path_pair_id == pending_file.path_pair_id and \
                                type(root_session) is str and root_session and \
                                type(root_generation) is int and 0 <= root_generation <= 2**63 - 1:
                            root_source = (root, root_session, root_generation)
                            details["accumulator_root_present"] = True
                            details["accumulator_root_generation"] = root_generation
                            if process_session is not None:
                                details["root_run_matches_process"] = root_session == process_session
                        else:
                            details["accumulator_root_present"] = None

            if root_source is not None:
                root, root_session, root_generation = root_source
                floor = details["effective_work_floor"]
                if details["root_run_matches_process"] is True and type(floor) is int:
                    details["root_vs_work_floor"] = \
                        "at_or_above" if root_generation >= floor else "below"
                comparison_reader = getattr(builder, "local_root_scan_proof_comparison_details", None)
                if callable(comparison_reader):
                    try:
                        comparison = comparison_reader(
                            file_id, root_session, root_generation, expected_source=root,
                        )
                    except Exception:
                        comparison = None
                    if isinstance(comparison, dict):
                        builder_match = comparison.get("builder")
                        expected_match = comparison.get("expected")
                        if builder_match == "match" and expected_match == "match":
                            details["builder_source_matches_accumulator"] = True
                        elif builder_match == "mismatch" or expected_match == "mismatch":
                            details["builder_source_matches_accumulator"] = False

                started_at_reader = getattr(accumulator, "current_root_scan_source_started_at", None)
                if callable(started_at_reader):
                    try:
                        started_at = started_at_reader(
                            pending_file.path_pair_id, pending_file.name, root_session, root_generation,
                        )
                    except Exception:
                        started_at = None
                    else:
                        details["root_start_known"] = isinstance(started_at, datetime)
                else:
                    started_at = None

                if isinstance(started_at, datetime) and isinstance(retired_at, datetime):
                    details["root_start_vs_retired"] = (
                        "before" if started_at < retired_at else
                        "equal" if started_at == retired_at else "after"
                    )
            return details

        def pending_root_local_scope_available(file_id: str, pending_file: ModelFile) -> bool:
            # The existing root proof covers local scan scope only. Remote,
            # ownership and physical payload checks still run independently.
            if pending_file.path_pair_id not in reconciled_remote_path_pair_ids:
                return False
            try:
                if pending_file.full_path != pending_file.name or \
                        ModelFile.build_file_id(pending_file.full_path, pending_file.path_pair_id) != file_id:
                    return False
                process = getattr(controller, "_Controller__local_scan_process", None)
                session = getattr(process, "session_token", None)
                generation = getattr(process, "generation", None)
                if type(session) is not str or not session or type(generation) is not int or generation < 0:
                    return False
                if pending_file.is_dir is not True:
                    independent = _pending_regular_proof_current(controller, file_id)
                    if independent is not None and model_builder.has_verified_pending_regular_source(
                            file_id, independent["root"]) is True:
                        return True
                    def regular_gate(result: bool, reason: str, *, publication: object = None,
                                     observed_at: object = None, builder_match: Optional[bool] = None) -> bool:
                        try:
                            selected = _private_terminal_target()
                            if selected is not None and selected[0] == file_id:
                                retired = publication.retired_at if isinstance(publication, _PendingCompletionPublication) else None
                                _private_pending_join_emit(controller, file_id, "regular_gate", {
                                    "poll": lftp_status_poll_correlation, "decision": "allowed" if result else "held",
                                    "reason": reason, "session": trace_session_digest(session), "generation": generation,
                                    "retirement_known": isinstance(retired, datetime),
                                    "retired_wall_us": str(int(retired.timestamp() * 1_000_000))
                                        if isinstance(retired, datetime) else None,
                                    "observation_wall_us": str(int(observed_at.timestamp() * 1_000_000))
                                        if isinstance(observed_at, datetime) else None,
                                    "builder_object_match": builder_match,
                                })
                        except Exception:
                            _private_status_join_incomplete(controller, file_id, "terminal_regular_gate")
                        return result
                    publications = getattr(controller, "_Controller__pending_completion_publications", {})
                    publication = publications.get(file_id) if isinstance(publications, dict) else None
                    identity = self._pending_completion_provenance_identity(controller, file_id)
                    if not isinstance(publication, _PendingCompletionPublication) or \
                            not isinstance(publication.retired_at, datetime) or identity is None or \
                            identity != publication.job_identity or identity[1] != "pget":
                        return regular_gate(False, "retirement_identity_unavailable_or_mismatch", publication=publication)
                    accumulator = getattr(controller, "_Controller__progressive_local_scan_state", None)
                    if not isinstance(accumulator, _ProgressiveScanAccumulator):
                        return regular_gate(False, "accumulator_unavailable", publication=publication)
                    observed = accumulator.current_regular_root_observation(
                        pending_file.path_pair_id, pending_file.name, session, generation,
                    )
                    if observed is None:
                        return regular_gate(False, "current_observation_unavailable", publication=publication)
                    root, observed_at = observed
                    if _datetime_strictly_after(observed_at, publication.retired_at) is not True:
                        return regular_gate(False, "observation_not_after_retirement", publication=publication,
                                            observed_at=observed_at)
                    if root.status_sidecar_ready or root.has_staging_collision:
                        return regular_gate(False, "sidecar_or_collision", publication=publication,
                                            observed_at=observed_at)
                    builder_match = model_builder.has_current_regular_local_root_source(file_id, root) is True
                    return regular_gate(builder_match, "accepted" if builder_match else "builder_object_mismatch",
                                        publication=publication, observed_at=observed_at, builder_match=builder_match)
                checker = getattr(model_builder, "has_current_local_root_scan_proof", None)
                return callable(checker) and checker(file_id, session, generation) is True
            except Exception:
                return False

        def pending_local_root_proof_details(file_id: str, pending_file: ModelFile) -> dict[str, object]:
            details: dict[str, object] = {
                "local_root_proof_shape": "unknown",
                "local_root_proof_inputs_known": "unknown",
                "local_root_proof_checker_available": "unknown",
                "local_root_proof_result": "unknown",
                "local_root_scan_start_relation": "unknown",
            }
            try:
                name = pending_file.name
                full_path = pending_file.full_path
                path_pair_id = pending_file.path_pair_id
                is_dir = pending_file.is_dir
                canonical = type(name) is str and bool(name) and type(full_path) is str and bool(full_path) and \
                    (path_pair_id is None or type(path_pair_id) is str and bool(path_pair_id)) and \
                    ModelFile.build_file_id(full_path, path_pair_id) == file_id
                if canonical and is_dir is False:
                    details["local_root_proof_shape"] = "non_directory"
                elif canonical and is_dir is True and full_path == name:
                    details["local_root_proof_shape"] = "directory_root"
                    try:
                        details["local_scan_alignment"] = \
                            pending_local_scan_authority_details(file_id, pending_file)
                    except Exception:
                        details["local_scan_alignment"] = {
                            "process_generation": None,
                            "effective_work_floor": None,
                            "builder_proof_generation": None,
                            "accumulator_root_generation": None,
                            "accumulator_root_present": None,
                            "root_run_matches_process": None,
                            "builder_source_matches_accumulator": None,
                            "root_start_known": None,
                            "publication_retired_known": None,
                            "root_vs_work_floor": "unknown",
                            "root_start_vs_retired": "unknown",
                            "request_baseline_known": None,
                            "root_start_vs_request": "unknown",
                        }
                else:
                    return details

                process = getattr(controller, "_Controller__local_scan_process", None)
                session_token = getattr(process, "session_token", None)
                generation = getattr(process, "generation", None)
                inputs_known = type(session_token) is str and bool(session_token) and \
                    type(generation) is int and generation >= 0
                if inputs_known:
                    details["local_root_proof_inputs_known"] = True

                builder = getattr(controller, "_Controller__model_builder", None)
                missing = object()
                checker = getattr(builder, "has_current_local_root_scan_proof", missing)
                if checker is missing:
                    return details
                if not callable(checker):
                    details["local_root_proof_checker_available"] = False
                    return details
                details["local_root_proof_checker_available"] = True
                comparisons = getattr(builder, "local_root_scan_proof_comparison_details", None)
                if callable(comparisons):
                    try:
                        proof_checks = comparisons(file_id, session_token, generation)
                        if isinstance(proof_checks, dict):
                            details["local_root_proof_checks"] = proof_checks
                    except Exception:
                        # Comparison evidence is optional and cannot gate the checker.
                        pass
                if details["local_root_proof_shape"] == "directory_root" and inputs_known:
                    result = checker(file_id, session_token, generation)
                    if type(result) is bool:
                        details["local_root_proof_result"] = result
                    accumulator = getattr(
                        controller, "_Controller__progressive_local_scan_state", None,
                    )
                    started_at = accumulator.current_root_scan_source_started_at(
                        path_pair_id, name, session_token, generation,
                    ) if isinstance(accumulator, _ProgressiveScanAccumulator) else None
                    publications = getattr(
                        controller, "_Controller__pending_completion_publications", None,
                    )
                    publication = publications.get(file_id) if isinstance(publications, dict) else None
                    retired_at = publication.retired_at if isinstance(
                        publication, _PendingCompletionPublication,
                    ) else None
                    if isinstance(started_at, datetime) and isinstance(retired_at, datetime):
                        details["local_root_scan_start_relation"] = \
                            "before" if started_at <= retired_at else "after"
            except Exception:
                # Diagnostic inspection must not change the existing wake path.
                pass
            return details

        def record_pending_completion_authority_wake(
                file_id: str, decision: str, reason: str, pending_file: Optional[ModelFile] = None,
        ) -> None:
            try:
                if not self._completion_gate_trace_enabled():
                    return
            except Exception:
                return
            details = {
                "schema": "pending_completion_authority_wake.v1",
                "decision": decision,
                "reason": reason,
            }
            if reason == "authority_available" and pending_file is None:
                try:
                    selected = model.get_file(file_id)
                    if selected.path_pair_id not in reconciled_local_path_pair_ids:
                        pending_file = selected
                except ModelError:
                    pass
            if reason in ("local_scope_unreconciled", "authority_available") and pending_file is not None:
                details.update(pending_local_root_proof_details(file_id, pending_file))
            self._record_completion_gate_breadcrumb(
                file_id,
                "pending_completion_authority_wake",
                details,
            )

        def pending_regular_peer_proof(file: ModelFile) -> Optional[dict[str, object]]:
            if file.is_dir or file.path_pair_id is None:
                return None
            independent = _pending_regular_proof_current(controller, file.file_id)
            if independent is None or model_builder.has_verified_pending_regular_source(
                    file.file_id, independent["root"]) is not True:
                return None
            ownership_clear = getattr(controller, "_pending_regular_completion_ownership_clear", None)
            return independent if callable(ownership_clear) and ownership_clear(file) is True else None

        def pending_completion_authority_available(file_id: str) -> bool:
            try:
                pending_file = model.get_file(file_id)
            except ModelError:
                record_pending_completion_authority_wake(file_id, "blocked", "model_missing")
                return False
            path_pair_id = pending_file.path_pair_id
            if path_pair_id not in reconciled_local_path_pair_ids and \
                    not pending_root_local_scope_available(file_id, pending_file):
                record_pending_completion_authority_wake(
                    file_id, "blocked", "local_scope_unreconciled", pending_file,
                )
                return False
            if path_pair_id not in reconciled_remote_path_pair_ids:
                record_pending_completion_authority_wake(
                    file_id, "blocked", "remote_scope_unreconciled",
                )
                return False
            if not lftp_status_poll_healthy:
                record_pending_completion_authority_wake(
                    file_id, "blocked", "lftp_status_poll_unhealthy",
                )
                return False
            if not bool(getattr(controller, "_Controller__lftp_idle_status_authoritative", False)) and \
                    pending_regular_peer_proof(pending_file) is None:
                record_pending_completion_authority_wake(
                    file_id, "blocked", "lftp_idle_status_unauthoritative",
                )
                return False
            if file_id in active_lftp_status_file_ids:
                record_pending_completion_authority_wake(
                    file_id, "blocked", "exact_active_lftp_owner",
                )
                return False
            if path_pair_id is not None and pending_file.name in active_unscoped_lftp_status_names:
                record_pending_completion_authority_wake(
                    file_id, "blocked", "unscoped_active_lftp_owner",
                )
                return False
            if controller._Controller__is_explicitly_stopped(
                    pending_file.full_path, path_pair_id
            ):
                record_pending_completion_authority_wake(file_id, "blocked", "explicit_stop")
                return False
            # Physical identity, complete coverage, and collision authority
            # remain the final gate in the pending lifecycle pass below.  This
            # wake only makes that existing gate run after its scan/status
            # authority becomes available.
            return True

        prepare_provider = getattr(controller, "_automatic_move_copy", None)
        authority_wake_ids: set[str] = set()
        for file_id, path_pair_id in current_pending_completion_pairs.items():
            if pending_completion_authority_available(file_id):
                preparation = prepare_provider(path_pair_id) if callable(prepare_provider) else None
                preparation_ready = isinstance(preparation, PrivateMoveCopy) and preparation.take_ready_signal(file_id)
                if file_id not in pending_authority_rebuild_ids or preparation_ready:
                    record_pending_completion_authority_wake(
                        file_id, "wake_allowed", "authority_available",
                    )
                    authority_wake_ids.add(file_id)
            else:
                pending_authority_rebuild_ids.discard(file_id)
        scoped_pending_completion_ids = {
            ModelFile.build_file_id(file_name, path_pair_id)
            for file_name, path_pair_id, _ in controller._Controller__pending_completion_file_names
            if path_pair_id in scoped_final_pair_ids
        } if scoped_final_pair_ids else set()
        pending_wake_covered_by_pair_candidate = bool(scoped_pending_completion_ids) and \
            authority_wake_ids.issubset(scoped_pending_completion_ids)
        if authority_wake_ids and not pending_wake_covered_by_pair_candidate:
            _request_model_rebuild(
                model_builder, diagnostics, MODEL_REBUILD_REASON_DEFERRED_MOVE_PENDING,
            )
        if recovering_from_unhealthy_poll and lftp_status_poll_healthy and \
                lftp_status_snapshot_fresh and lftp_status_source == "fresh_healthy":
            deferred_recovery_ids = controller._Controller__move_retry_rebuild_gate.deferred_recovery_ids(
                persist.move_failure_counts,
                controller._Controller__move_retry_due,
                set(getattr(controller, "_Controller__deferred_move_file_ids", set())),
                pending_completion_ids,
                getattr(controller, "_Controller__MAX_MOVE_FAILURES", 4),
                retry_now,
            )
            if deferred_recovery_ids:
                _request_model_rebuild(
                    model_builder,
                    diagnostics,
                    MODEL_REBUILD_REASON_DEFERRED_MOVE_PENDING,
                )
        collision_trace_remaining = 16

        def collision_trace_enabled():
            try:
                return self._completion_gate_trace_enabled()
            except Exception:
                return False

        def record_collision_decision(file_id, site, disposition, candidate=None,
                                      lifecycle=None, terminalizable=True, live=None,
                                      stopped=None, maximum=None, comparison=None):
            nonlocal collision_trace_remaining
            try:
                if collision_trace_remaining <= 0 or not collision_trace_enabled():
                    return
                collision_trace_remaining -= 1
                def known_bool(value):
                    return value if type(value) is bool else None
                self._record_completion_gate_breadcrumb(file_id, "staging_collision_admission", {
                    "schema": "staging_collision_admission.v1",
                    "site": site,
                    "status_source": lftp_status_source if lftp_status_source in
                    _COMPLETION_GATE_LFTP_SOURCES else "unknown",
                    "status_healthy": known_bool(lftp_status_poll_healthy),
                    "status_fresh": known_bool(lftp_status_snapshot_fresh),
                    "local_reconciled": known_bool(getattr(controller,
                        "_Controller__last_local_reconciliation_healthy", None)),
                    "remote_reconciled": known_bool(getattr(controller,
                        "_Controller__last_remote_reconciliation_healthy", None)),
                    "candidate_member": candidate,
                    "lifecycle_allowed": lifecycle,
                    "terminalizable_member": terminalizable,
                    "live_owner": live,
                    "explicit_stop": stopped,
                    "max_failures": maximum,
                    "comparison_active": comparison,
                    "disposition": disposition,
                })
            except Exception:
                pass

        if collision_trace_enabled() and not (
                lftp_status_poll_healthy and lftp_status_snapshot_fresh and
                lftp_status_source == "fresh_healthy"):
            try:
                for collision_file_id in model_builder.get_terminalizable_staging_collision_file_ids():
                    record_collision_decision(collision_file_id, "cached_rebuild_gate",
                        "skip_status_unhealthy" if not lftp_status_poll_healthy else
                        "skip_status_not_fresh")
                    if collision_trace_remaining <= 0:
                        break
            except Exception:
                pass
        if lftp_status_poll_healthy and lftp_status_snapshot_fresh and \
                lftp_status_source == "fresh_healthy":
            live_lftp_file_ids = {status.file_id for status in (lftp_statuses or [])}
            for collision_file_id in model_builder.get_terminalizable_staging_collision_file_ids():
                if collision_file_id in live_lftp_file_ids or \
                        persist.move_failure_counts.get(collision_file_id, 0) >= \
                        controller._Controller__MAX_MOVE_FAILURES:
                    record_collision_decision(collision_file_id, "cached_rebuild_gate",
                        "skip_live_owner" if collision_file_id in live_lftp_file_ids else
                        "skip_max_failures", live=collision_file_id in live_lftp_file_ids)
                    continue
                try:
                    with controller._Controller__model_lock:
                        collision_file = model.get_file(collision_file_id)
                except ModelError:
                    record_collision_decision(collision_file_id, "cached_rebuild_gate", "skip_model_missing")
                    continue
                if collision_file.state == ModelFile.State.MOVE_FAILED or \
                        controller._Controller__is_explicitly_stopped(
                            collision_file.full_path,
                            collision_file.path_pair_id,
                        ):
                    record_collision_decision(collision_file_id, "cached_rebuild_gate",
                        "skip_terminal_state" if collision_file.state == ModelFile.State.MOVE_FAILED
                        else "skip_explicit_stop")
                    continue
                _request_model_rebuild(
                    model_builder,
                    diagnostics,
                    MODEL_REBUILD_REASON_TERMINALIZABLE_COLLISION,
                )
                record_collision_decision(collision_file_id, "cached_rebuild_gate", "rebuild_requested",
                    live=False, stopped=False, maximum=False)
                break

        due_retry_ids = controller._Controller__move_retry_rebuild_gate.due_ids(
            persist.move_failure_counts,
            controller._Controller__move_retry_due,
            getattr(controller, "_Controller__MAX_MOVE_FAILURES", 4),
            retry_now,
        )
        actionable_due_retry_ids, collision_due_retry_ids = _filter_actionable_move_retry_ids(
            model_builder,
            due_retry_ids,
        )
        if actionable_due_retry_ids:
            reason = MODEL_REBUILD_REASON_COLLISION_RETRY if collision_due_retry_ids \
                else MODEL_REBUILD_REASON_MOVE_RETRY_DUE
            _request_model_rebuild(model_builder, diagnostics, reason)

        stage_timer.switch(DURATION_MODEL_UPDATE_BUILD_FINALIZATION)
        # Build the new model, if needed.
        if isinstance(joint_reconciler, _JointProgressiveReconciler):
            _retire_failed_local_scan_absences(controller, latest_local_scan, model_builder, joint_reconciler)
        auto_purge_candidate_ids: set[str] = set()
        # Result-dependent remote lifecycle work must only run on a tick that
        # actually delivered a remote result.  Accumulator state can remain
        # final across no-event ticks, but there is no timestamp/files payload
        # to prune or reconcile on those ticks.
        remote_reconciliation_established = _remote_reconciliation_established(
            latest_remote_scan,
            remote_scan_final_relevant,
        )
        reconciliation_healthy = (
            controller._Controller__last_remote_reconciliation_healthy
            and controller._Controller__last_local_reconciliation_healthy
            and (joint_reconciliation_final if progressive_mode else True)
        )
        # A zero-byte local-only row is retained until this tick establishes
        # healthy remote authority for its absence and covers its path pair.
        # Local scan health is not part of that remote reconciliation decision.
        remote_auto_purge_reconciliation_healthy = (
            remote_reconciliation_established
            and controller._Controller__last_remote_reconciliation_healthy
        )
        enabled_path_pair_ids = set(
            getattr(controller, "_Controller__path_pairs_by_id", {}).keys()
        )
        remote_auto_purge_path_pair_ids = (
            _lifecycle_scanned_path_pair_ids(latest_remote_scan, enabled_path_pair_ids)
            if remote_auto_purge_reconciliation_healthy and latest_remote_scan is not None
            else set()
        )
        if remote_reconciliation_established:
            remote_scan = latest_remote_scan
            if remote_scan is None:
                raise RuntimeError("Remote reconciliation requires a scan result")
            scanned_path_pair_ids = _lifecycle_scanned_path_pair_ids(
                remote_scan, enabled_path_pair_ids,
            )
            remote_file_ids = {
                ModelFile.build_file_id(file.name, getattr(file, "path_pair_id", None))
                for file in remote_scan.files
            }
            protected_file_ids = {
                status.file_id for status in (lftp_statuses or [])
                if status.state in (LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING)
            }
            protected_file_ids.update(
                ModelFile.build_file_id(file_name, path_pair_id)
                for file_name, path_pair_id, _ in controller._Controller__pending_completion_file_names
            )
            protected_file_ids.update(
                self._filter_keys_for_model_builder(
                    persist.stopped_file_names,
                    enabled_path_pair_ids,
                )
            )
            snapshot_delete_ids = getattr(controller, "_snapshot_delete_command_file_ids", None)
            if callable(snapshot_delete_ids):
                delete_ids = snapshot_delete_ids()
                if isinstance(delete_ids, set):
                    delete_items = cast(set[object], delete_ids)
                    protected_file_ids.update(
                        file_id for file_id in delete_items if isinstance(file_id, str)
                    )
            prune_lifecycles = getattr(controller, "_prune_download_start_lifecycles", None)
            # Download-start lifecycle pruning establishes remote absence. It
            # requires this remote scan's authoritative coverage, but a
            # concurrent local scan outage must not retain stale remote
            # lifecycle entries indefinitely.
            if controller._Controller__last_remote_reconciliation_healthy \
                    and callable(prune_lifecycles) and scanned_path_pair_ids:
                prune_lifecycles(
                    remote_scan.timestamp,
                    scanned_path_pair_ids,
                    remote_file_ids,
                    protected_file_ids,
                )
        progressive_delta_applied = False
        active_only_change = getattr(model_builder, "has_only_pending_active_transfer_delta", None)
        unknown_overlay_only = False
        unknown_overlay_checker = getattr(
            type(model_builder), "has_only_pending_unknown_local_path_pairs", None
        )
        if callable(unknown_overlay_checker):
            try:
                unknown_overlay_only = bool(model_builder.has_only_pending_unknown_local_path_pairs())
            except Exception:
                unknown_overlay_only = False
        progressive_delta_eligible = (
            progressive_mode
            and progressive_joint_partial_publication
            and progressive_joint_publication_allowed
            and not lftp_statuses
            and (not model_builder.has_changes() or unknown_overlay_only)
        )
        if (
            progressive_mode
            and progressive_joint_partial_publication
            and progressive_joint_publication_allowed
            and lftp_statuses
            and callable(active_only_change)
            and (bool(active_only_change()) or unknown_overlay_only)
        ):
            progressive_delta_eligible = True
        if progressive_delta_eligible:
            progressive_local_delta_files = [
                file for file in joint_local_files
                if (file.path_pair_id, file.name) in progressive_joint_delta_keys
            ]
            progressive_remote_delta_files = [
                file for file in joint_remote_files
                if (file.path_pair_id, file.name) in progressive_joint_delta_keys
            ]
            delta_file_ids = {
                ModelFile.build_file_id(name, path_pair_id)
                for path_pair_id, name in progressive_joint_delta_keys
            }
            partial_diagnostic_ids = diagnostic_target_root_ids(
                delta_file_ids, current_active_ids=active_lftp_status_file_ids,
            )
            partial_diagnostic_kwargs = {"diagnostic_target_root_ids": partial_diagnostic_ids} \
                if partial_diagnostic_ids else {}
            partial_model = model_builder.build_progressive_roots(
                progressive_local_delta_files,
                progressive_remote_delta_files,
                progressive_unknown_before_event.union(joint_unknown_local_ids),
                **partial_diagnostic_kwargs,
            )

            def tree_file_count(file: ModelFile) -> int:
                return 1 + sum(tree_file_count(child) for child in file.get_children())

            with controller._Controller__model_lock:
                current_tree_count = getattr(model, "tree_file_count", 0)
                next_tree_count = current_tree_count if type(current_tree_count) is int else 0
                # A progressive wave may carry several roots.  Both lookups
                # return defensive sets, so take one authoritative snapshot
                # per wave instead of rebuilding the complete live-ID set
                # under this lock for every root.
                partial_file_ids = partial_model.get_file_ids()
                model_file_ids = model.get_file_ids()
                def apply_progressive_delta() -> None:
                    nonlocal progressive_delta_applied, next_tree_count, progressive_delta_eligible
                    for file_id in delta_file_ids:
                        # ``Model.get_file`` retains unique bare-name lookup
                        # compatibility for legacy callers.  A progressive
                        # delta is canonical path-pair authority, though: it
                        # may only update the exact root it selected.  Let
                        # the ordinary full reconciliation own any partial
                        # candidate that cannot prove that identity.
                        if file_id not in partial_file_ids:
                            progressive_delta_eligible = False
                            model_builder.request_rebuild()
                            continue
                        try:
                            new_file = partial_model.get_file(file_id)
                        except ModelError:
                            # Partial authority may add or update roots, never
                            # prove their absence. Final reconciliation owns
                            # removals and marker pruning.
                            continue
                        if new_file.file_id != file_id:
                            progressive_delta_eligible = False
                            model_builder.request_rebuild()
                            continue
                        annotate_folder_move(new_file)
                        if file_id not in model_file_ids:
                            model.add_file(new_file, structural_job_identity=structural_identity_for(new_file))
                            model_file_ids.add(file_id)
                            next_tree_count += tree_file_count(new_file)
                            progressive_delta_applied = True
                        else:
                            old_file = model.get_file(file_id)
                            floor_disposition = "not_called"
                            floor = controller._Controller__pending_completion_progress_floors.get(
                                file_id,
                            )
                            if floor is not None:
                                if self._pending_completion_floor_reset(new_file):
                                    floor_disposition = (
                                        "reset_stop" if new_file.explicitly_stopped else "reset_zero"
                                    )
                                    self._record_completion_floor_decision(
                                        file_id, "reset",
                                        "explicit_stop" if new_file.explicitly_stopped else "zero_local",
                                        True, poll_correlation=lftp_status_poll_correlation,
                                    )
                                    self._clear_pending_completion_progress_floor(controller, file_id)
                                else:
                                    if new_file.state == ModelFile.State.DEFAULT and new_file.local_size is None:
                                        floor_disposition = "missing_local"
                                        self._record_completion_floor_decision(
                                            file_id, "refused", "missing_local", True,
                                            poll_correlation=lftp_status_poll_correlation,
                                        )
                                    pending_ids = pending_completion_file_ids()
                                    if floor_disposition == "not_called":
                                        floor_disposition = (
                                            "applied" if file_id in pending_ids else "unknown"
                                        )
                                    self._apply_pending_completion_progress_floor(
                                        new_file,
                                        pending_ids,
                                        floor[0],
                                        floor[1],
                                        pending_completion_presentation_file_ids(),
                                        pending_completion_publication_file_ids(),
                                    )
                            if old_file != new_file:
                                structural_identity = structural_identity_for(new_file)
                                model.update_file(
                                    new_file,
                                    structural_job_identity=structural_identity,
                                    publication_context=publication_route_floor_context(
                                        new_file, "progressive_root", structural_identity,
                                        floor_disposition,
                                    ),
                                )
                                next_tree_count += tree_file_count(new_file) - tree_file_count(old_file)
                                progressive_delta_applied = True
                model.apply_authoritative_root_replacement(
                    apply_progressive_delta, replacement_statuses_by_file_id(),
                    lambda file_id: getattr(
                        controller, "_Controller__transfer_lifecycle_epochs", {},
                    ).get(file_id, 0),
                )
                if progressive_delta_applied:
                    model.set_tree_file_count(max(0, next_tree_count))
                    refresh_identities = getattr(
                        controller, "_refresh_model_file_command_identities_locked", None
                    )
                    if callable(refresh_identities):
                        refresh_identities()
            if diagnostics is not None:
                try:
                    diagnostics.increment("progressive_delta_root_visits", len(delta_file_ids))
                    if progressive_delta_applied:
                        diagnostics.increment("progressive_delta_publications")
                except Exception:
                    pass

        # A completed progressive pair may replace roots, so render it in
        # isolation and compose a temporary complete candidate from the live
        # unrelated root objects.  The established full lifecycle below then
        # owns every publication side effect; this path only changes how its
        # candidate is rendered.
        authoritative_pair_delta_applied = False
        authoritative_pair_candidate = None
        authoritative_pair_build = None
        pair_fallback_committer = getattr(
            model_builder, "commit_authoritative_pair_sources_for_full_rebuild", None
        )
        if callable(pair_fallback_committer):
            raw_pair_fallback_committer = pair_fallback_committer
            pair_source_lock = getattr(controller, "_Controller__model_lock", None)
            if pair_source_lock is not None:
                def pair_fallback_committer(pair_build: object) -> object:
                    with pair_source_lock:
                        return raw_pair_fallback_committer(pair_build, **fallback_source_kwargs(
                            pair_build.path_pair_id, local_supplied=True, remote_supplied=True,
                        ))
        pair_authorizer = getattr(model_builder, "authorize_authoritative_pair_delta", None)
        pair_adopter = getattr(model_builder, "adopt_authoritative_pair_delta", None)

        def record_candidate_attribution(
                counter: str, message: str, reason: str, *,
                staged_pair_count: int = 0, committer_available: bool = False,
                source_commit_accepted: Optional[bool] = None,
        ) -> None:
            """Publish only closed-world candidate control-flow attribution."""
            try:
                diagnostics.increment(counter)
            except Exception:
                pass
            if not _controller_breadcrumb_effectively_enabled(
                    controller, "model.candidate", "info",
            ):
                return
            recorder = getattr(controller, "_Controller__record_breadcrumb", None)
            if callable(recorder):
                try:
                    recorder(
                        stage="model",
                        message=message,
                        details={
                            "reason": reason,
                            "staged_pair_count": staged_pair_count,
                            "committer_available": committer_available,
                            **({"source_commit_accepted": source_commit_accepted}
                               if type(source_commit_accepted) is bool else {}),
                        },
                        event_type="state_transition",
                        category="model.candidate",
                        level="info",
                        corr_id="model_update:aggregate",
                        trace_scope="aggregate",
                    )
                except Exception:
                    pass

        def record_candidate_lifecycle_fallback() -> None:
            record_candidate_attribution(
                COUNTER_CANDIDATE_LIFECYCLE_FALLBACK,
                "candidate_lifecycle_fallback",
                CANDIDATE_LIFECYCLE_FALLBACK_REASON_EXCEPTION,
                staged_pair_count=1,
                committer_available=callable(pair_fallback_committer),
            )

        authoritative_pair_delta_staged_count = len(authoritative_pair_delta_builds)
        if authoritative_pair_delta_builds:
            # The staged transaction is intentionally one non-legacy pair.
            # Retain the ordinary full build while startup recovery still
            # needs to inspect any enabled pair.
            pair_build = authoritative_pair_delta_builds[0] \
                if len(authoritative_pair_delta_builds) == 1 else None
            pair_fallback_reason = CANDIDATE_PAIR_FALLBACK_REASON_PREREQUISITES
            pair_safe = pair_build is not None and pair_build.path_pair_id is not None and \
                (bool(getattr(controller, "_Controller__startup_recovery_done", False)) or
                 bool(getattr(controller, "_Controller__pending_completion_file_names", set()))) and \
                callable(pair_authorizer) and callable(pair_adopter)

            def tree_file_count(file: ModelFile) -> int:
                return 1 + sum(tree_file_count(child) for child in file.get_children())

            if pair_safe:
                try:
                    with _ModelUpdateTimedModelLock(
                            controller._Controller__model_lock, diagnostics,
                            controller, lftp_status_poll_correlation,
                    ):
                        def root_exists(file_id: str) -> bool:
                            try:
                                model.get_file(file_id)
                                return True
                            except ModelError:
                                return False

                        if not pair_authorizer(root_exists, pair_build):
                            pair_safe = False
                            pair_fallback_reason = CANDIDATE_PAIR_FALLBACK_REASON_AUTHORIZATION_REJECTED
                        elif pair_build.model is None:
                            pair_safe = False
                            pair_fallback_reason = CANDIDATE_PAIR_FALLBACK_REASON_MISSING_MODEL
                        else:
                            previous_root_ids = set(pair_build.previous_local_files).union(
                                pair_build.previous_remote_files
                            )
                            selected_roots = tuple(pair_build.model.iter_files())
                            next_tree_count = getattr(model, "tree_file_count", 0)
                            next_tree_count = next_tree_count if type(next_tree_count) is int else 0
                            for file_id in previous_root_ids:
                                next_tree_count -= tree_file_count(model.get_file(file_id))
                            next_tree_count += sum(tree_file_count(file) for file in selected_roots)
                            with _ModelFinalizationBreadcrumbSpan(
                                    controller, "candidate_composition", lftp_status_poll_correlation,
                            ), _ModelUpdateDurationSpan(
                                    diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_PAIR_CANDIDATE_COMPOSITION,
                            ):
                                authoritative_pair_candidate = Model.compose_candidate(
                                    model, previous_root_ids, selected_roots, max(0, next_tree_count),
                                    pair_build.model.downloaded_timestamp_overlay_generation,
                                )
                            authoritative_pair_build = pair_build
                except Exception:
                    pair_safe = False
                    pair_fallback_reason = CANDIDATE_PAIR_FALLBACK_REASON_EXCEPTION
                    authoritative_pair_candidate = None
                    authoritative_pair_build = None
            if not pair_safe:
                authoritative_pair_fallback_reason = pair_fallback_reason
                source_commit_accepted: Optional[bool] = None
                if callable(pair_fallback_committer):
                    fallback_commits_accepted = True
                    for staged_pair_build in authoritative_pair_delta_builds:
                        commit_result = pair_fallback_committer(staged_pair_build)
                        if commit_result is False:
                            fallback_commits_accepted = False
                    # The fallback commits the staged pair's current local
                    # and remote buckets. Its normal return is therefore the
                    # same authority-adoption boundary as the fast path.
                    progressive_source_buckets_adopted = fallback_commits_accepted
                    source_commit_accepted = fallback_commits_accepted
                else:
                    model_builder.request_rebuild()
                record_candidate_attribution(
                    COUNTER_CANDIDATE_PAIR_FALLBACK,
                    "candidate_pair_fallback",
                    pair_fallback_reason,
                    staged_pair_count=len(authoritative_pair_delta_builds),
                    committer_available=callable(pair_fallback_committer),
                    source_commit_accepted=source_commit_accepted,
                )
                authoritative_pair_delta_builds = []

        # A live transfer status is the only input that can safely repaint an
        # already-visible root without walking the rest of the model.  The
        # builder owns the invalidation contract; any scan, marker, lifecycle,
        # completion, extraction, validation, or ambiguous status condition
        # returns no ids here and retains the ordinary full-build path.
        _record_progress_lineage(
            controller, lftp_status_poll_correlation, "pre_active_delta",
        )
        # Root-total LFTP progress has a deliberately narrower publication
        # path than the historical active-root rebuild.  The Model owns this
        # projection: it publishes only a normalized counter onto an already
        # authoritative root and retains its lifecycle, job, and display
        # fences.  Active scans intentionally remain builder-owned dirty work
        # for a later reconciliation tick; they cannot veto or be consumed by
        # a fresh exact LFTP root counter.
        active_progress_overlay_applied = False
        overlay_admission_outcome = "poll_gate"
        direct_publish_timing: dict[str, object] = {}
        direct_prior_overlays: dict[str, ActiveProgressOverlay] = {}
        direct_prior_job_identities: dict[str, tuple[int, str]] = {}
        direct_prior_base_counters: dict[str, tuple[object, object]] = {}
        direct_published_overlays: dict[str, ActiveProgressOverlay] = {}
        direct_published_job_identities: dict[str, tuple[int, str]] = {}
        direct_published_target_file_id: Optional[str] = None
        direct_target_file_id: Optional[str] = None
        direct_job_identities: dict[str, tuple[int, str]] = {}
        late_older_overlay_preserved = False
        late_older_overlay_preserved_file_ids: set[str] = set()
        late_older_overlay_reconciliation_required = False
        # A rejected direct projection normally retires its live overlay
        # immediately.  If this tick subsequently performs an authoritative
        # replacement, retire it at that replacement boundary instead: an
        # immediate clear would publish the old raw base between the prior
        # overlay and the validated replacement model.
        deferred_rejected_overlay_clear = False
        active_scan_progress_inputs = getattr(
            model_builder, "has_only_live_progress_with_active_scan", None,
        )
        # The direct path does not run for an empty fresh poll, but its
        # diagnostic retirement record still needs the one model-owned prior
        # target. Capture only the unambiguous overlay/identity pair.
        if not lftp_statuses and lftp_status_poll_healthy and lftp_status_snapshot_fresh and \
                lftp_status_source == "fresh_healthy" and \
                _controller_breadcrumb_effectively_enabled(controller, "model.progress", "debug"):
            with controller._Controller__model_lock:
                prior_overlays = model.active_progress_overlays_snapshot()
                prior_identities = model.active_progress_overlay_job_identities_snapshot()
            if isinstance(prior_overlays, dict) and isinstance(prior_identities, dict):
                prior_targets = set(prior_overlays).intersection(prior_identities)
                if len(prior_targets) == 1:
                    direct_target_file_id = next(iter(prior_targets))
                    direct_prior_overlays = prior_overlays
                    direct_prior_job_identities = prior_identities
        active_scan_progress_safe = False
        if callable(active_scan_progress_inputs):
            try:
                active_scan_progress_safe = active_scan_progress_inputs() is True
            except Exception:
                active_scan_progress_safe = False
        projection_token = None
        projection_successor = None
        lane = render_lane
        render_state = "ordinary"
        source_phase_due = progressive_scan_event_arrived
        if lane is not None and source_phase_due and not lane.in_use:
            committed_pairs = set(local_pair_sources_committed_for_event) | set(remote_pair_sources_committed_for_event)
            for result in (latest_local_scan, latest_remote_scan):
                if result is not None and not result.failed and result.is_scan_final:
                    committed_pairs.update(result.completed_path_pair_ids)
            lane.select_source_pair(next(iter(committed_pairs)) if len(committed_pairs) == 1 else None)
        detached_source_obligations_known = False
        detached_source_inputs = None
        if (lane is not None and lane.source_pair is not None and source_phase_due
                and progressive_mode and joint_reconciler is not None
                and not (progressive_unknown_before_event or joint_unknown_local_ids)
                and isinstance(local_accumulator, _ProgressiveScanAccumulator)):
            selected_pair = lane.source_pair
            def same_final_source(result):
                return result is None or (
                    not result.failed and result.is_scan_final and not result.unknown_path_pair_ids
                    and result.completed_path_pair_ids == {selected_pair}
                )
            if (same_final_source(latest_local_scan) and same_final_source(latest_remote_scan)
                    and set(local_pair_sources_committed_for_event).issubset({selected_pair})
                    and set(remote_pair_sources_committed_for_event).issubset({selected_pair})):
                # Compare existing proof identities on the accepted source
                # event only. Ordinary progress polls do not enumerate them.
                detached_source_inputs = local_accumulator.current_root_scan_sources()
                retained = getattr(model_builder, "_ModelBuilder__local_root_scan_proofs", None)
                if isinstance(detached_source_inputs, dict) and isinstance(retained, dict):
                    detached_source_obligations_known = _unaffected_local_proofs_match(
                        model_builder, selected_pair, retained, detached_source_inputs,
                    )
        render_source_current = not source_phase_due or detached_source_obligations_known
        retained_history_current = False
        if lane is not None:
            with controller._Controller__model_lock:
                retained_history_current = lane.refresh_retained_history(model, model_builder, persist, lftp_statuses)
                if lane.in_use:
                    scope_current = (render_source_current and retained_history_current
                                     and _detached_owner_effects_clear(controller, model_builder, persist)
                                     and controller._retirement_journal_witness_current(lane.journal_witness))
                    render_state = lane.observe(model, model_builder, scope_current, lftp_statuses, lftp_status_source)
                    if render_state in {"waiting", "ready"}:
                        projection_token, projection_successor = lane.tokens
                        if detached_source_obligations_known:
                            lane.defer_source_phase = True
        # Only after the disjoint structural commit, let the next normal
        # fresh owner render publish retained active-scan metadata. A
        # counter-only projection cannot discharge this separate obligation.
        metadata_due = (lane.deferred_scan_metadata if lane is not None and
                        lane.terminal == "committed" and lftp_status_snapshot_fresh and
                        lftp_status_poll_healthy and lftp_status_source == "fresh_healthy" else None)
        if metadata_due:
            active_scan_progress_safe = False
        disjoint_progress_projection = False
        if projection_token is not None and not active_scan_progress_safe and lftp_status_snapshot_fresh and \
                lftp_status_poll_healthy and lftp_status_source == "fresh_healthy":
            with controller._Controller__model_lock:
                projection_ids = frozenset(status.file_id for status in lftp_statuses)
                relatable = (len(projection_ids) == len(lftp_statuses) == len(raw_lftp_statuses)
                             and all(status.state == LftpJobStatus.State.RUNNING for status in lftp_statuses)
                             and set(model.active_progress_overlays_snapshot()).issubset(projection_ids)
                             and pending_completion_file_ids().isdisjoint(projection_ids))
                if relatable and all(
                        model.published_file_job_identity(status.file_id) == (status.id, status.type.value)
                        and not model.get_file(status.file_id).final_move_pending
                        for status in lftp_statuses) and model_builder.can_project_during_source_render(
                            projection_token, projection_ids, model, controller._Controller__path_pair_refresh_generation,
                            **({"equivalent_successor": projection_successor} if projection_successor is not None else {}),
                        ):
                    disjoint_progress_projection = True
                    active_scan_progress_safe = True
        def model_contains_root(file_id: str) -> bool:
            if isinstance(model, Model):
                return model.has_root_file(file_id)
            return file_id in model.get_file_ids()

        read_only_counter_builder = getattr(model_builder, "build_read_only_lftp_root_counter_overlays", None)
        if lftp_status_poll_healthy and lftp_status_snapshot_fresh and \
                lftp_status_source == "fresh_healthy" and active_scan_progress_safe and \
                callable(read_only_counter_builder):
            try:
                overlay_lock_started_ns = time.monotonic_ns()
                with controller._Controller__model_lock:
                    prior_overlays = model.active_progress_overlays_snapshot()
                    if isinstance(prior_overlays, dict):
                        direct_prior_overlays = prior_overlays
                    identity_snapshot_builder = getattr(
                        model, "active_progress_overlay_job_identities_snapshot", None,
                    )
                    if callable(identity_snapshot_builder):
                        prior_job_identities = identity_snapshot_builder()
                        if isinstance(prior_job_identities, dict):
                            direct_prior_job_identities = prior_job_identities
                    direct_publish_timing["lock_wait_duration_bucket"] = _progress_lineage_duration_bucket(
                        (time.monotonic_ns() - overlay_lock_started_ns) // 1_000_000,
                    )
                    direct_overlays: dict[str, ActiveProgressOverlay] = {}
                    direct_publish_started_ns = time.monotonic_ns()
                    direct_outcome = "status_shape"
                    if lftp_statuses and all(status.state == LftpJobStatus.State.RUNNING for status in lftp_statuses):
                        raw_status_file_ids = [getattr(status, "file_id", None) for status in raw_lftp_statuses]
                        if not all(isinstance(file_id, str) for file_id in raw_status_file_ids) or \
                                len(set(raw_status_file_ids)) != len(raw_status_file_ids):
                            # A duplicate root has no unambiguous direct
                            # projection. Preserve the normal authoritative
                            # fallback rather than allowing dict last-write-wins.
                            direct_outcome = "status_identity"
                        else:
                            direct_overlays = read_only_counter_builder(
                                model_contains_root,
                                lambda file_id: model.get_file(file_id).display_size_total is None and
                                model.get_file(file_id).display_transferred_size is None and
                                not (
                                    callable(getattr(
                                        controller, "_Controller__is_explicitly_stopped", None,
                                    )) and controller._Controller__is_explicitly_stopped(
                                        model.get_file(file_id).full_path,
                                        model.get_file(file_id).path_pair_id,
                                    )
                                ),
                            )
                            if isinstance(direct_overlays, dict) and direct_overlays:
                                direct_outcome = "accepted"
                                for file_id in direct_overlays:
                                    try:
                                        base_file = model.get_file(file_id)
                                        direct_prior_base_counters[file_id] = (
                                            getattr(base_file, "transferred_size", None),
                                            getattr(base_file, "download_progress", None),
                                        )
                                    except (AttributeError, ModelError):
                                        pass
                            for status in lftp_statuses:
                                if direct_outcome != "accepted":
                                    break
                                state = status.total_transfer_state
                                overlay = direct_overlays.get(status.file_id)
                                counterless_pget_snapshot = status.type == LftpJobStatus.Type.PGET and \
                                    state.size_local is None and state.percent_local is None and \
                                    isinstance(overlay, ActiveProgressOverlay) and \
                                    type(overlay.transferred_size) is int and overlay.transferred_size >= 0 and \
                                    direct_prior_job_identities.get(status.file_id) == (
                                        status.id, status.type.value,
                                    )
                                if type(status.id) is not int or status.id < 0 or \
                                        not isinstance(status.type.value, str) or \
                                        (not counterless_pget_snapshot and (
                                            type(state.size_local) is not int or state.size_local < 0
                                        )) or \
                                        (state.percent_local is not None and
                                         (type(state.percent_local) is not int or not 0 <= state.percent_local <= 100)) or \
                                        (state.speed is not None and (type(state.speed) is not int or state.speed < 0)) or \
                                        (state.eta is not None and (type(state.eta) is not int or state.eta < 0)):
                                    direct_outcome = "counter_shape"
                                    break
                                direct_job_identities[status.file_id] = (status.id, status.type.value)
                        if direct_outcome == "accepted":
                            candidate_targets = set(direct_overlays).intersection(
                                direct_job_identities,
                            )
                            if len(candidate_targets) == 1:
                                direct_target_file_id = next(iter(candidate_targets))
                    # An empty, fresh status poll retires the just-published
                    # overlay before the post-boundary comparison runs. Keep
                    # the target only when the model-owned overlay and its
                    # existing job identity identify exactly one root; do not
                    # infer a target from an arbitrary status row.
                    if not lftp_statuses and direct_target_file_id is None:
                        prior_targets = set(direct_prior_overlays).intersection(
                            direct_prior_job_identities,
                        )
                        if len(prior_targets) == 1:
                            direct_target_file_id = next(iter(prior_targets))
                    preserve_late_older_overlay = False
                    preserved_file_ids: set[str] = set()
                    if direct_outcome not in {"accepted", "status_identity"} and \
                            direct_prior_overlays and lftp_statuses:
                        statuses_by_file_id: dict[str, list[LftpJobStatus]] = {}
                        for status in lftp_statuses:
                            statuses_by_file_id.setdefault(status.file_id, []).append(status)
                        raw_identity_statuses_by_file_id: dict[str, list[LftpJobStatus]] = {}
                        for status in raw_lftp_statuses:
                            raw_file_id = getattr(status, "file_id", None)
                            raw_job_id = getattr(status, "id", None)
                            raw_state = getattr(status, "state", None)
                            if isinstance(raw_file_id, str) and type(raw_job_id) is int and \
                                    raw_job_id >= 0 and raw_state == LftpJobStatus.State.RUNNING:
                                raw_identity_statuses_by_file_id.setdefault(raw_file_id, []).append(status)
                        malformed_status_file_ids = set(getattr(
                            controller, "_Controller__malformed_status_only_file_ids", set(),
                        ))
                        for file_id, previous_identity in direct_prior_job_identities.items():
                            if file_id not in direct_prior_overlays:
                                continue
                            if file_id in malformed_status_file_ids or file_id in raw_duplicate_status_file_ids:
                                # The raw row is deliberately filtered from
                                # authoritative intake; do not let its
                                # partially parseable identity preserve an
                                # overlay through that ambiguity.
                                continue
                            try:
                                prior_file = model.get_file(file_id)
                            except ModelError:
                                continue
                            if prior_file.explicitly_stopped or \
                                    controller._Controller__is_explicitly_stopped(
                                        prior_file.full_path, prior_file.path_pair_id,
                                    ):
                                continue
                            # Prefer raw identity evidence when it is usable.
                            # A filtered status list can hide a malformed older
                            # row; retaining a root is safe only when the raw
                            # row independently proves its older identity.
                            late_statuses = raw_identity_statuses_by_file_id.get(file_id) \
                                if raw_lftp_statuses else statuses_by_file_id.get(file_id, [])
                            if len(late_statuses) != 1 or not all(
                                    status.state == LftpJobStatus.State.RUNNING and
                                    type(status.id) is int and
                                    status.id < previous_identity[0] and
                                    getattr(getattr(status, "type", None), "value", None) == previous_identity[1]
                                    for status in late_statuses
                            ):
                                continue
                            counterless = all(
                                getattr(status.total_transfer_state, "size_local", None) is None and
                                getattr(status.total_transfer_state, "percent_local", None) is None
                                for status in late_statuses
                            )
                            if counterless:
                                preserved_file_ids.add(file_id)
                        preserve_late_older_overlay = bool(preserved_file_ids)
                        status_file_ids = {
                            status.file_id for status in lftp_statuses
                            if isinstance(getattr(status, "file_id", None), str)
                        }
                        status_file_ids.update(raw_identity_statuses_by_file_id)
                        normal_root_ids = (
                            set(direct_prior_overlays).union(status_file_ids)
                        ).difference(preserved_file_ids)
                        late_older_overlay_reconciliation_required = bool(
                            preserved_file_ids and normal_root_ids
                        )
                    late_older_overlay_preserved = preserve_late_older_overlay
                    late_older_overlay_preserved_file_ids = preserved_file_ids
                    if direct_outcome != "accepted":
                        deferred_rejected_overlay_clear = True
                        changed = set()
                    else:
                        changed, direct_outcome = model.publish_active_lftp_root_counters(
                            direct_overlays, direct_job_identities,
                            lambda file_id: getattr(
                                controller, "_Controller__progress_publication_epoch", 0,
                            ) == lftp_status_publication_epoch,
                            lambda file_id: getattr(
                                controller, "_Controller__transfer_lifecycle_epochs", {},
                            ).get(file_id, 0),
                        )
                        if direct_outcome == "accepted":
                            accepted_overlay_snapshot = model.active_progress_overlays_snapshot()
                            if not isinstance(accepted_overlay_snapshot, dict) or not all(
                                    file_id in accepted_overlay_snapshot
                                    and isinstance(accepted_overlay_snapshot[file_id], ActiveProgressOverlay)
                                    for file_id in direct_overlays
                            ):
                                # The Model may normalize same-job counters at
                                # admission.  Do not let the pre-admission map
                                # seed the builder snapshot or replacement
                                # restore path when that accepted projection
                                # cannot be read coherently.
                                deferred_rejected_overlay_clear = True
                                changed = set()
                                direct_outcome = "snapshot"
                            else:
                                direct_overlays = {
                                    file_id: accepted_overlay_snapshot[file_id]
                                    for file_id in direct_overlays
                                }
                            record_direct_snapshot = getattr(
                                model_builder,
                                "record_read_only_lftp_root_counter_overlays",
                                None,
                            )
                            if direct_outcome != "accepted" or \
                                    not callable(record_direct_snapshot) or \
                                    record_direct_snapshot(direct_overlays) is not True:
                                # Keep Model and ModelBuilder as one coherent
                                # publication.  Without the builder snapshot,
                                # a later authoritative retirement could
                                # regress the just-published root counter.
                                # Apply the same deferred-retirement rule as
                                # other rejected projections so a following
                                # full build cannot expose its old raw base.
                                deferred_rejected_overlay_clear = True
                                changed = set()
                                direct_outcome = "snapshot"
                            else:
                                # Keep this update's accepted projection in
                                # the existing updater transaction so the
                                # post-authoritative comparison describes the
                                # just-published overlay, not only the base
                                # observed before publication.
                                direct_published_overlays = dict(direct_overlays)
                                direct_published_job_identities = dict(direct_job_identities)
                                direct_published_target_file_id = direct_target_file_id
                    direct_publish_timing["publish_duration_bucket"] = _progress_lineage_duration_bucket(
                        (time.monotonic_ns() - direct_publish_started_ns) // 1_000_000,
                    )
                    overlay_admission_outcome = direct_outcome
                    if direct_outcome == "accepted":
                        active_progress_overlay_applied = True
            except Exception:
                # The established reconciliation remains the fail-closed path.
                active_progress_overlay_applied = False
                overlay_admission_outcome = "exception"
                deferred_rejected_overlay_clear = True
        if private_target:
            try:
                selected_overlay = direct_published_overlays.get(private_target)
                _private_pending_join_emit(controller, private_target, "overlay_admission", {
                    "poll": lftp_status_poll_correlation, "outcome": overlay_admission_outcome,
                    "selected_accepted": selected_overlay is not None,
                    "progress": getattr(selected_overlay, "download_progress", None),
                    "transferred_size": getattr(selected_overlay, "transferred_size", None),
                })
            except Exception:
                _private_status_join_incomplete(controller, private_target, "terminal_overlay_admission")
        if _controller_breadcrumb_effectively_enabled(controller, "model.progress", "debug"):
            _record_progress_lineage(
                controller, lftp_status_poll_correlation, "active_progress_overlay_admission",
                {"overlay_admission": overlay_admission_outcome},
            )
        def overlay_lifecycle_epoch(file_id: str) -> object:
            return getattr(controller, "_Controller__transfer_lifecycle_epochs", {}).get(file_id, 0)

        def protected_fallback_overlays() -> tuple[dict[str, tuple[ActiveProgressOverlay, tuple[int, str]]], frozenset[str]]:
            if getattr(controller, "_Controller__progress_publication_epoch", 0) != lftp_status_publication_epoch:
                return {}, frozenset()
            protected = {}
            ordinary_peer_ids = frozenset()
            if lftp_status_source in {"cached_inflight", "inflight_empty", "cached_retry"}:
                if lane is not None:
                    protected.update(lane.stop_peer_overlays(model, model_builder))
                else:
                    ordinary_display = getattr(controller, "_ordinary_stop_display_overlays", None)
                    if callable(ordinary_display):
                        protected.update(ordinary_display())
                        ordinary_peer_ids = frozenset(protected)
            for file_id in late_older_overlay_preserved_file_ids:
                try:
                    file = model.get_file(file_id)
                except ModelError:
                    continue
                if not controller._Controller__is_explicitly_stopped(file.full_path, file.path_pair_id):
                    protected[file_id] = (direct_prior_overlays[file_id], direct_prior_job_identities[file_id])
            return protected, ordinary_peer_ids

        def clear_rejected_overlays() -> None:
            protected, ordinary_peer_ids = protected_fallback_overlays()
            if protected:
                model.clear_active_progress_overlays_except(
                    model.matching_active_progress_overlays(
                        protected, overlay_lifecycle_epoch, counterless_base_file_ids=ordinary_peer_ids,
                    ),
                )
            else:
                model.clear_active_progress_overlays()

        def apply_progress_replacement(operation: Callable[[], object], statuses: dict[str, object]) -> object:
            protected, ordinary_peer_ids = protected_fallback_overlays()
            return model.apply_authoritative_root_replacement(
                operation, statuses, overlay_lifecycle_epoch,
                protected_overlays=protected, counterless_base_file_ids=ordinary_peer_ids,
            )

        active_transfer_delta_applied = False
        active_transfer_delta_adopted = False
        late_older_overlay_only = late_older_overlay_preserved and not \
            late_older_overlay_reconciliation_required
        active_transfer_delta_rejected = late_older_overlay_only or \
            overlay_admission_outcome in {"lifecycle_epoch", "job_identity"} or \
            (overlay_admission_outcome == "status_identity" and not late_older_overlay_preserved) or \
            not (lftp_status_poll_healthy and lftp_status_snapshot_fresh and
                 lftp_status_source == "fresh_healthy")
        active_delta_selection_rejected = False
        active_delta_selector = getattr(model_builder, "active_transfer_delta_file_ids", None)
        active_delta_pending = getattr(model_builder, "has_pending_active_transfer_delta", None)
        active_delta_builder = getattr(model_builder, "build_active_transfer_roots", None)
        active_delta_authorizer = getattr(model_builder, "authorize_active_transfer_delta", None)
        active_delta_adopter = getattr(model_builder, "adopt_active_transfer_delta", None)
        active_delta_file_ids: Optional[set[str]] = None
        active_delta_authorization_rejected = False
        selector_rejection_diagnostics: object = {}
        active_delta_diagnostics_only = active_transfer_delta_rejected and \
            lftp_status_source == "cached_retry" and \
            _active_delta_rejection_trace_enabled(controller)
        if not active_progress_overlay_applied and (
                not active_transfer_delta_rejected or active_delta_diagnostics_only
        ) and authoritative_pair_candidate is None and callable(active_delta_pending) and bool(active_delta_pending()) and \
                callable(active_delta_selector) and callable(active_delta_builder) and \
                callable(active_delta_authorizer) and callable(active_delta_adopter):
            try:
                with controller._Controller__model_lock:
                    trace_enabled = _active_delta_rejection_trace_enabled(controller)
                    if trace_enabled and isinstance(model_builder, ModelBuilder):
                        candidate_file_ids = active_delta_selector(
                            model_contains_root,
                            status_match_evidence=_active_delta_status_match_evidence(
                                raw_lftp_statuses, post_filter_lftp_statuses,
                            ),
                        )
                    else:
                        candidate_file_ids = active_delta_selector(model_contains_root)
                    if active_delta_diagnostics_only:
                        # A cached retry may be inspected for bounded
                        # rejection provenance, but it cannot authorize a
                        # stale active-delta publication.
                        candidate_file_ids = None
                    _record_progress_lineage(
                        controller, lftp_status_poll_correlation, "active_delta_selector",
                    )
                    if not (isinstance(candidate_file_ids, set) and candidate_file_ids and all(
                            isinstance(file_id, str) for file_id in candidate_file_ids)):
                        if trace_enabled:
                            diagnostics_reader = getattr(model_builder, "active_transfer_delta_diagnostics", None)
                            selector_rejection_diagnostics = _active_delta_diagnostics_snapshot(
                                diagnostics_reader,
                                status_missing_provenance=_active_delta_status_missing_provenance(
                                    controller, source=lftp_status_source,
                                    fresh=lftp_status_snapshot_fresh,
                                    healthy=lftp_status_poll_healthy,
                                    poll_error=lftp_status_poll_error,
                                    raw_count=raw_lftp_status_count,
                                    filtered_count=post_filter_lftp_status_count,
                                    active_scan_root_present=bool(
                                        latest_active_scan is not None and latest_active_scan.files
                                    ),
                                    poll_decision=poll_decision_diagnostics,
                                ),
                            )
            except Exception:
                candidate_file_ids = None
            if isinstance(candidate_file_ids, set) and candidate_file_ids and all(
                    isinstance(file_id, str) for file_id in candidate_file_ids):
                active_delta_file_ids = candidate_file_ids
            else:
                active_delta_selection_rejected = True
                _record_active_delta_rejection_summary(
                    controller, model, "active_delta_selector_rejected", selector_rejection_diagnostics,
                )
                if self._completion_gate_trace_enabled():
                    delta_diagnostics = getattr(model_builder, "active_transfer_delta_diagnostics", None)
                    details = delta_diagnostics() if callable(delta_diagnostics) else {}
                    controller._Controller__record_breadcrumb(
                        stage="model_delta",
                        message="active_transfer_delta_rejected",
                        details=details,
                        event_type="diagnostic",
                        category="completion.gate",
                        level="info",
                        corr_id="model_update:aggregate",
                        trace_scope="aggregate",
                    )
        if active_delta_file_ids is not None:
            active_delta_timing: dict[str, object] = {}
            def record_active_delta_timing(phase: str, duration_ms: int) -> None:
                key = {
                    "selected_pair": "selected_pair_duration_bucket",
                    "global_copy": "global_copy_duration_bucket",
                    "partial_build": "partial_build_duration_bucket",
                }.get(phase)
                if key is not None:
                    active_delta_timing[key] = _progress_lineage_duration_bucket(duration_ms)
            try:
                if isinstance(model_builder, ModelBuilder) and _active_delta_rejection_trace_enabled(controller):
                    partial_build = active_delta_builder(active_delta_file_ids, record_active_delta_timing)
                else:
                    partial_build = active_delta_builder(active_delta_file_ids)
                partial_model = partial_build.model
            except Exception:
                # A temporary renderer is an optimization only.  Preserve the
                # dirty builder and let the established full reconciliation
                # rebuild instead of aborting this controller tick.
                partial_build = None
                partial_model = None
            _record_progress_lineage(
                controller, lftp_status_poll_correlation, "active_delta_builder", active_delta_timing,
            )

            def tree_file_count(file: ModelFile) -> int:
                return 1 + sum(tree_file_count(child) for child in file.get_children())

            with controller._Controller__model_lock:
                authorization_rejection_diagnostics: object = {}
                authorization_called = partial_build is not None and partial_model is not None
                authorization_outcome: Optional[str] = None
                if authorization_called:
                    try:
                        authorized = bool(active_delta_authorizer(
                            model_contains_root, active_delta_file_ids, partial_build, model,
                        ))
                    except Exception:
                        authorized = False
                        authorization_outcome = "exception"
                    else:
                        authorization_outcome = "ok"
                    _record_progress_lineage(
                        controller, lftp_status_poll_correlation, "active_delta_authorization",
                        {"outcome": authorization_outcome},
                    )
                else:
                    authorized = False
                if not authorized:
                    # A progressive partial may be eligible only because it
                    # carries active status. If its timestamp overlay differs
                    # from the live model, it cannot publish selected roots
                    # and must not suppress the established full-build path.
                    active_transfer_delta_rejected = True
                    active_delta_authorization_rejected = authorization_called and \
                        authorization_outcome == "ok"
                    partial_model = None
                    if _active_delta_rejection_trace_enabled(controller):
                        diagnostics_reader = getattr(model_builder, "active_transfer_delta_diagnostics", None)
                        authorization_rejection_diagnostics = _active_delta_diagnostics_snapshot(
                            diagnostics_reader, active_delta_file_ids,
                        )
                if partial_model is None:
                    replacement_roots = []
                else:
                    current_tree_count = getattr(model, "tree_file_count", 0)
                    next_tree_count = current_tree_count if type(current_tree_count) is int else 0
                    replacement_roots: list[tuple[ModelFile, ModelFile]] = []
                    for file_id in active_delta_file_ids:
                        try:
                            old_file = model.get_file(file_id)
                            new_file = partial_model.get_file(file_id)
                        except ModelError:
                            replacement_roots = []
                            break
                        replacement_roots.append((old_file, new_file))
                if replacement_roots:
                    def apply_replacement_roots() -> None:
                        nonlocal active_transfer_delta_applied, next_tree_count
                        for old_file, new_file in replacement_roots:
                            annotate_folder_move(new_file)
                            if old_file != new_file:
                                structural_identity = structural_identity_for(new_file)
                                model.update_file(
                                    new_file,
                                    structural_job_identity=structural_identity,
                                    publication_context=publication_route_floor_context(
                                        new_file, "active_delta", structural_identity,
                                    ),
                                )
                                next_tree_count += tree_file_count(new_file) - tree_file_count(old_file)
                                active_transfer_delta_applied = True

                    _record_progress_lineage(
                        controller, lftp_status_poll_correlation, "active_delta_adoption",
                    )
                    apply_progress_replacement(apply_replacement_roots, replacement_statuses_by_file_id())
                    if active_transfer_delta_applied:
                        model.set_tree_file_count(max(0, next_tree_count))
                        refresh_identities = getattr(
                            controller, "_refresh_model_file_command_identities_locked", None
                        )
                        if callable(refresh_identities):
                            refresh_identities()
                    # Even when the rendered root happens to be equal, the
                    # builder can safely cache the live authoritative model;
                    # otherwise the unchanged status would force a needless
                    # full rebuild next tick.
                    active_delta_adopter(model, active_delta_file_ids, partial_build)
                    active_transfer_delta_adopted = True
            if active_transfer_delta_rejected:
                _record_active_delta_rejection_summary(
                    controller, model, "active_delta_authorization_rejected",
                    authorization_rejection_diagnostics, active_delta_file_ids,
                )
            if diagnostics is not None:
                try:
                    diagnostics.increment("active_transfer_delta_root_visits", len(active_delta_file_ids))
                    if active_transfer_delta_applied:
                        diagnostics.increment("active_transfer_delta_publications")
                except Exception:
                    pass

        candidate_lifecycle_triggered = authoritative_pair_candidate is not None
        defer_nonfresh_active_only_inputs = active_transfer_delta_rejected and \
            not active_delta_authorization_rejected and callable(active_only_change) and \
            not (joint_reconciliation_final and progressive_final_publication_required) and \
            (bool(active_only_change()) or (
                unknown_overlay_only and not (
                    lftp_status_poll_healthy and lftp_status_snapshot_fresh and
                    lftp_status_source == "fresh_healthy"
                )
            )) and not bool(
                getattr(controller, "_Controller__pending_completion_file_names", set())
            ) and not bool(getattr(controller, "_Controller__pending_queue_dispatches", {})) and \
            overlay_admission_outcome != "status_identity"
        full_build_triggered = candidate_lifecycle_triggered or late_older_overlay_reconciliation_required or (
            model_builder.has_changes() and (not progressive_delta_eligible or active_transfer_delta_rejected) and \
            not authoritative_pair_delta_applied and not defer_nonfresh_active_only_inputs and \
            not active_progress_overlay_applied
        )
        if render_state in {"waiting", "ready"}:
            if lftp_status_snapshot_fresh and not active_progress_overlay_applied:
                lane.abandon("projection_refused")
                render_state = "ordinary"
            elif candidate_lifecycle_triggered or authoritative_pair_delta_applied or progressive_delta_applied:
                lane.abandon("normal_lifecycle_selected")
                render_state = "ordinary"
            elif render_state == "ready" and active_progress_overlay_applied:
                # The effect-free paired return requires today’s accepted
                # counters, even when the ordinary numeric path would not
                # otherwise select this global fallback in the same tick.
                full_build_triggered = True
            elif lftp_status_source in {"cached_inflight", "inflight_empty", "cached_retry", "cached_idle"}:
                # Do not publish a cached projection while the genuine status
                # owner is waiting. The covered structural work remains pending.
                full_build_triggered = False
        selected_pending = _private_terminal_target()
        selected_pending_id = selected_pending[0] if selected_pending is not None else None
        selected_pending_join: Optional[dict[str, object]] = None
        if selected_pending is not None:
            try:
                selected_id, selected_pair, selected_name = selected_pending
                remote_process = getattr(controller, "_Controller__remote_scan_process", None)
                accumulator = getattr(controller, "_Controller__progressive_local_scan_state", None)
                fences = getattr(accumulator, "_ProgressiveScanAccumulator__move_invalidations_by_root", None)
                selected_fences = fences.get((selected_pair, selected_name), {}) if isinstance(fences, dict) else None
                fence_entries = []
                if isinstance(selected_fences, dict):
                    for entry in selected_fences.values():
                        if len(fence_entries) == 32:
                            break
                        fence_entries.append(entry)
                fence_states = sorted({entry[1] for entry in fence_entries
                                       if isinstance(entry, tuple) and len(entry) == 3 and
                                       entry[1] in ("pending", "committed", "confirmed_delete")})
                selected_pending_join = {
                    "poll": lftp_status_poll_correlation,
                    "pending_present": any(ModelFile.build_file_id(name, pair) == selected_id
                                           for name, pair, _ in controller._Controller__pending_completion_file_names),
                    "full_build": full_build_triggered,
                    "candidate_scope": "global" if authoritative_pair_build is None else
                        "selected" if authoritative_pair_build.path_pair_id == selected_pair else "other_pair",
                    "local_reconciled": selected_pair in reconciled_local_path_pair_ids,
                    "remote_reconciled": selected_pair in reconciled_remote_path_pair_ids,
                    "local_session": trace_session_digest(local_scan_session),
                    "local_session_known": isinstance(local_scan_session, str) and bool(local_scan_session),
                    "local_generation": local_scan_generation if type(local_scan_generation) is int else None,
                    "remote_session": trace_session_digest(getattr(remote_process, "session_token", None)),
                    "remote_session_known": isinstance(getattr(remote_process, "session_token", None), str)
                        and bool(getattr(remote_process, "session_token", None)),
                    "remote_generation": getattr(remote_process, "generation", None)
                        if type(getattr(remote_process, "generation", None)) is int else None,
                    "local_scan_known": latest_local_scan is not None,
                    "remote_scan_known": latest_remote_scan is not None,
                    "local_scan_unknown": selected_pair in getattr(latest_local_scan, "unknown_path_pair_ids", set())
                        if latest_local_scan is not None else None,
                    "remote_scan_unknown": selected_pair in getattr(latest_remote_scan, "unknown_path_pair_ids", set())
                        if latest_remote_scan is not None else None,
                    "poll_healthy": lftp_status_poll_healthy,
                    "poll_fresh": lftp_status_snapshot_fresh,
                    "idle_authoritative": bool(getattr(controller, "_Controller__lftp_idle_status_authoritative", False)),
                    "active_exact_owner": selected_id in active_lftp_status_file_ids,
                    "active_unscoped_owner": selected_name in active_unscoped_lftp_status_names,
                    "fence_known": isinstance(selected_fences, dict),
                    "fence_count": len(selected_fences) if isinstance(selected_fences, dict) else None,
                    "fence_states": fence_states,
                    "fence_states_truncated": len(selected_fences) > 32 if isinstance(selected_fences, dict) else None,
                    "diff_visited": False, "candidate_visited": False, "pre_admitted": False,
                    "authority_visited": False, "move_visited": False,
                    "events": [], "events_truncated": False,
                }
                _private_pending_join_emit(controller, selected_id, "pending_scope", selected_pending_join)
            except Exception:
                _private_status_join_incomplete(controller, selected_id, "terminal_pending_scope")
                selected_pending_join = None

        def selected_pending_event(file_id: str, stage: str, decision: str, reason: str,
                                   proof_source: str, move_result: str = "not_attempted") -> None:
            try:
                if selected_pending_join is None or file_id != selected_pending_id:
                    return
                events = selected_pending_join["events"]
                if not isinstance(events, list):
                    raise ValueError("invalid pending event state")
                event = {"stage": stage, "decision": decision, "reason": reason,
                         "proof_source": proof_source, "move_result": move_result}
                if event not in events:
                    if len(events) < 16:
                        events.append(event)
                    else:
                        selected_pending_join["events_truncated"] = True
            except Exception:
                _private_status_join_incomplete(controller, file_id, "terminal_pending_event")

        completion_trace_enabled = self._completion_gate_trace_enabled()
        completion_transition_warning_enabled = self._completion_gate_trace_enabled("warning")
        if not full_build_triggered and completion_trace_enabled:
            for file_name, path_pair_id, _ in controller._Controller__pending_completion_file_names:
                self._record_completion_gate_breadcrumb(
                    ModelFile.build_file_id(file_name, path_pair_id),
                    "completion_gate_build_deferred",
                    {"build_ran": False, "reason": "no_model_build"},
                    poll_correlation=lftp_status_poll_correlation,
                )
        global_full_build_triggered = full_build_triggered and not candidate_lifecycle_triggered
        def retire_deferred_rejected_overlay() -> None:
            """Retire a rejected projection without exposing it past a failed build."""
            nonlocal deferred_rejected_overlay_clear
            if not deferred_rejected_overlay_clear:
                return
            with controller._Controller__model_lock:
                clear_rejected_overlays()
            deferred_rejected_overlay_clear = False

        if deferred_rejected_overlay_clear and not full_build_triggered:
            # No authoritative replacement follows, so preserve the existing
            # fail-closed retirement behavior (including the older-row
            # protection narrowed above).
            retire_deferred_rejected_overlay()
        # Emit the decision only after selection, authorization, adoption, and
        # the final build predicate have settled.  A selected delta is not yet
        # an active-delta outcome: it can still be rejected and fall back to a
        # full build.
        decision_ids = sorted(active_delta_file_ids or set())[:128]
        if candidate_lifecycle_triggered:
            self._record_root_progress_decision(
                "model-update",
                outcome="authoritative_pair_candidate",
                reason="candidate_authorized",
                decision="active_delta_or_full_build",
                target_count=1,
            )
        elif active_transfer_delta_adopted:
            for decision_id in decision_ids or ["model-update"]:
                self._record_root_progress_decision(
                    decision_id,
                    outcome="active_delta",
                    reason="adopted",
                    decision="active_delta_or_full_build",
                    target_count=len(decision_ids),
                )
        elif full_build_triggered:
            if active_transfer_delta_rejected:
                build_reason = "active_delta_authorization_rejected"
            elif active_delta_selection_rejected:
                build_reason = "active_delta_selector_rejected"
            else:
                build_reason = "pending_changes"
            for decision_id in decision_ids or ["model-update"]:
                self._record_root_progress_decision(
                    decision_id,
                    outcome="full_build",
                    reason=build_reason,
                    decision="active_delta_or_full_build",
                    target_count=len(decision_ids),
                )
        elif active_transfer_delta_rejected or active_delta_selection_rejected:
            self._record_root_progress_decision(
                "model-update",
                outcome="rejected",
                reason=("active_delta_authorization_rejected"
                        if active_transfer_delta_rejected else "active_delta_selector_rejected"),
                decision="active_delta_or_full_build",
            )
        else:
            self._record_root_progress_decision(
                "model-update",
                outcome="cached",
                reason="no_pending_changes",
                decision="active_delta_or_full_build",
            )
        _record_progress_lineage(
            controller, lftp_status_poll_correlation, "updater_decision",
            {
                "decision": "full_build" if full_build_triggered else
                "active_delta" if active_transfer_delta_adopted else "cached",
                "build_kind": "candidate" if candidate_lifecycle_triggered else
                "full" if full_build_triggered else "none",
                "model_version": getattr(model, "version", None),
                "status_count_bucket": _active_delta_status_count_bucket(len(lftp_statuses)),
            },
        )
        lifecycle_publication_subject_ids: set[str] = set()
        lifecycle_publication_build_kind = "none"
        private_effective_join = None
        if full_build_triggered and lane is not None and lane.can_start:
            # Scheduling a disjoint render can use a current previously
            # accepted owner census. Numeric projection below and the final
            # paired return still require this tick's genuinely fresh poll.
            retained_owner_census = (
                lftp_status_source in {"cached_inflight", "cached_retry"}
                and lane.current_status_snapshot() is not None
            )
            current_census = retained_owner_census or (
                lftp_status_snapshot_fresh and lftp_status_poll_healthy and lftp_status_source == "fresh_healthy"
            )
            if (global_full_build_triggered and current_census and render_source_current
                    and detached_source_obligations_known and retained_history_current
                    and not deferred_rejected_overlay_clear and not late_older_overlay_preserved):
                with controller._Controller__model_lock:
                    if _detached_owner_effects_clear(controller, model_builder, persist):
                        journal = controller._empty_retirement_journal_witness()
                        if journal is not None and lane.admit(model, model_builder, lftp_statuses, journal):
                            lane.defer_source_phase = True
                            full_build_triggered = False
                            global_full_build_triggered = False

        returned_plan = None
        returned_committed = False
        if full_build_triggered:
            diagnostics = getattr(getattr(controller, "_Controller__context", None), "performance_diagnostics", None)
            if candidate_lifecycle_triggered:
                new_model = authoritative_pair_candidate
            else:
                with _ModelFinalizationBreadcrumbSpan(
                        controller, "model_build", lftp_status_poll_correlation,
                ):
                    try:
                        started_at = diagnostics.begin_duration(DURATION_MODEL_BUILD) if diagnostics is not None else None
                    except Exception:
                        started_at = None
                    try:
                        full_diagnostic_ids = diagnostic_target_root_ids(
                            current_active_ids=active_lftp_status_file_ids,
                        )
                        full_diagnostic_kwargs = {"diagnostic_target_root_ids": full_diagnostic_ids} \
                            if full_diagnostic_ids else {}
                        try:
                            selected_effective = _private_terminal_target()
                            if selected_effective is not None:
                                target, pair, path = selected_effective
                                parts = path.split("/")
                                if all(part not in ("", ".", "..") for part in parts) and "\\" not in path:
                                    root_id = ModelFile.build_file_id(parts[0], pair)
                                    private_effective_join = str(time.monotonic_ns())
                                    effective_input = {"selection": "root_unobserved", **{
                                        key: {"state": "unknown"} for key in
                                        ("remote_root", "local_root", "active_root",
                                         "remote_leaf", "local_leaf", "active_leaf")}}
                                    def record_effective(remote, local, active, reason):
                                        try:
                                            unknown = reason == "cached_unknown"
                                            effective_input.update({
                                                "selection": reason,
                                                "remote_root": _private_effective_node(remote, []) if not unknown else {"state": "unknown"},
                                                "local_root": _private_effective_node(local, []) if not unknown else {"state": "unknown"},
                                                "active_root": _private_effective_node(active, []) if not unknown else {"state": "unknown"},
                                                "remote_leaf": _private_effective_node(remote, parts[1:]) if not unknown else {"state": "unknown"},
                                                "local_leaf": _private_effective_node(local, parts[1:]) if not unknown else {"state": "unknown"},
                                                "active_leaf": _private_effective_node(active, parts[1:]) if not unknown else {"state": "unknown"},
                                            })
                                        except Exception:
                                            effective_input.update({"selection": "observation_failed", **{
                                                key: {"state": "unknown"} for key in
                                                ("remote_root", "local_root", "active_root",
                                                 "remote_leaf", "local_leaf", "active_leaf")}})
                                    full_diagnostic_kwargs.update(private_selected_root_id=root_id,
                                                                  private_selected_callback=record_effective)
                        except Exception:
                            private_effective_join = None
                        # Prepare before owner effects. A declined result
                        # uses the established full-render route.
                        if (global_full_build_triggered and render_state == "ready"
                                and private_effective_join is None and not full_diagnostic_kwargs
                                and lftp_status_poll_healthy and lftp_status_snapshot_fresh
                                and lftp_status_source == "fresh_healthy"
                                and not deferred_rejected_overlay_clear and not late_older_overlay_preserved
                                and (not progressive_scan_event_arrived or
                                     render_state == "ready" and detached_source_obligations_known)):
                            with controller._Controller__model_lock:
                                journal_current = controller._retirement_journal_witness_current(lane.journal_witness)
                                if journal_current and _detached_owner_effects_clear(controller, model_builder, persist):
                                    try:
                                        candidate_plan = lane.prepare_return(model, model_builder, lftp_statuses)
                                    except Exception:
                                        candidate_plan = None
                                    if isinstance(candidate_plan, PreparedRenderReturn):
                                        returned_plan = candidate_plan
                                    if returned_plan is not None:
                                        ready, pending = _plan_candidate_auto_purge(
                                            controller, returned_plan.additions, remote_auto_purge_path_pair_ids,
                                        )
                                        if ready or pending:
                                            returned_plan = None
                        if returned_plan is not None:
                            new_model = returned_plan.model_state.shape
                        else:
                            new_model = model_builder.build_model(
                                **current_local_render_authority_kwargs,
                                **full_diagnostic_kwargs,
                            )
                        if private_effective_join is not None:
                            try:
                                try:
                                    built_root = new_model.get_file(root_id)
                                except ModelError:
                                    built_root = None
                                before_view = _private_effective_live(controller, root_id, parts[1:])
                                _private_terminal_emit(controller, target, "effective_build", {
                                    "join": private_effective_join, **effective_input,
                                    "local_generation": getattr(latest_local_scan, "generation", None),
                                    "remote_generation": getattr(latest_remote_scan, "generation", None),
                                    "local_session": trace_session_digest(getattr(latest_local_scan, "session_token", None)),
                                    "remote_session": trace_session_digest(getattr(latest_remote_scan, "session_token", None)),
                                    "built_version": getattr(new_model, "version", None),
                                    "built_leaf": _private_effective_model_node(built_root, parts[1:]),
                                    "before": before_view,
                                })
                            except Exception:
                                _private_status_join_incomplete(controller, target, "terminal_effective_build")
                    except Exception:
                        retire_deferred_rejected_overlay()
                        raise
                    finally:
                        if diagnostics is not None:
                            try:
                                diagnostics.finish_duration(DURATION_MODEL_BUILD, started_at)
                            except Exception:
                                pass
            lifecycle_publication_build_kind = (
                "authoritative_pair_candidate" if candidate_lifecycle_triggered else "full_build"
            )
            def synchronize_applied_model_overlay_generation() -> None:
                """Keep live model metadata aligned with an accepted candidate.

                The timestamp overlay generation is render metadata, not a
                model mutation version.  Copy it only at the candidate
                adoption boundary so active-delta authorization can compare
                the same overlay without advancing global or scoped versions.
                """
                generation = getattr(new_model, "downloaded_timestamp_overlay_generation", None)
                setter = getattr(model, "set_downloaded_timestamp_overlay_generation", None)
                if type(generation) is int and generation >= 0 and callable(setter):
                    with _ModelUpdateDurationSpan(
                            diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_OVERLAY_REBASE,
                    ):
                        setter(generation)

            def apply_model_replacement(
                    operation: Callable[[], object], *, reservation_file: Optional[ModelFile] = None,
            ) -> object:
                """Use the Model's one progress-provenance publication boundary."""
                try:
                    statuses = replacement_statuses_by_file_id()
                    return apply_progress_replacement(operation, statuses)
                except Exception:
                    retry_was_pending = self.__publication_retry_pending
                    try:
                        model_builder.request_rebuild()
                    except Exception:
                        # Preserve the original publication exception and never
                        # let optional recovery machinery replace it.
                        pass
                    else:
                        self.__publication_retry_pending = True
                        self.__record_publication_retry(
                            "retry_rearmed" if retry_was_pending else "retry_admitted",
                        )
                    if reservation_file is not None:
                        release_pre_reserved_move(reservation_file)
                    raise

            def publish_final_move_pending(file: ModelFile, pending: bool) -> None:
                """Publish move entry from its candidate and exit from the live root."""
                try:
                    current = model.get_file(file.file_id)
                    if pending:
                        if current is file and current.final_move_pending:
                            return
                        # Entry publishes the candidate whose physical proof
                        # admitted this move. The live root may still be an
                        # older partial snapshot on the quiet completion path.
                        phase_source = file
                    else:
                        # Copy may have released the model lock. Clear only the
                        # phase on the root that is current now, preserving any
                        # Stop/reset or newer lifecycle publication made while
                        # the physical copy was in flight.
                        if not current.final_move_pending and not current.final_move_active:
                            return
                        phase_source = current
                    replacement = copy.deepcopy(phase_source)
                    replacement.final_move_pending = pending
                    annotate_folder_move(replacement)
                    apply_model_replacement(lambda: model.update_file(replacement))
                except Exception:
                    # Presentation must not change move authorization or its
                    # result. Keep the in-memory phase truthful if publication fails.
                    try:
                        if isinstance(model, Model):
                            model.retain_unpublished_move_pending(file.file_id, pending)
                        else:
                            model.get_file(file.file_id).final_move_pending = pending
                    except Exception:
                        pass

            def clear_overlays_for_replacement() -> None:
                """Clear/rebase only after the replacement restore decision."""
                nonlocal deferred_rejected_overlay_clear
                if deferred_rejected_overlay_clear:
                    # Every changed root has already crossed its authoritative
                    # replacement boundary.  Clearing now publishes that new
                    # base, rather than the old raw counters that preceded it.
                    with _ModelUpdateDurationSpan(
                            diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_OVERLAY_CLEAR,
                    ):
                        clear_rejected_overlays()
                    deferred_rejected_overlay_clear = False
                    return
                with _ModelUpdateDurationSpan(
                        diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_OVERLAY_CLEAR,
                ):
                    apply_model_replacement(lambda: model.clear_active_progress_overlays())

            # A small set of completion side effects is applied directly to
            # the model objects from this build.  If those setters invalidate
            # the builder cache, retain their exact event tokens for adoption;
            # every other invalidation remains a required catch-up build.
            applied_builder_invalidation_tokens: set[int] = set()
            token_matches_file = getattr(
                model_builder, "invalidation_token_matches_file", None
            )

            def candidate_pair_id(file_id: str) -> Optional[str]:
                try:
                    value = json.loads(file_id)
                except (TypeError, ValueError):
                    return None
                return value[0] if isinstance(value, list) and len(value) == 2 and \
                    isinstance(value[0], str) and isinstance(value[1], str) else None

            def candidate_local_source(
                    file_id: str, candidate_file: ModelFile,
            ) -> tuple[str, Optional[int]]:
                """Read placement origin and verified mtime from the exact candidate."""
                source_model = new_model
                if authoritative_pair_build is not None and \
                        candidate_pair_id(file_id) == authoritative_pair_build.path_pair_id:
                    source_model = authoritative_pair_build.model
                if source_model is None:
                    return "unknown", None
                try:
                    if source_model.get_file(file_id) is not candidate_file:
                        return "unknown", None
                except ModelError:
                    return "unknown", None
                origins = getattr(source_model, "_model_builder_candidate_local_source_origins", None)
                origin = origins.get(file_id) if isinstance(origins, dict) else None
                if origin not in ("final", "staging"):
                    return "unknown", None
                if (
                    candidate_file.path_pair_id not in reconciled_local_path_pair_ids
                    or candidate_file.path_pair_id not in reconciled_remote_path_pair_ids
                ):
                    return origin, None
                mtimes = getattr(source_model, "_model_builder_candidate_regular_final_mtimes", None)
                mtime = mtimes.get(file_id) if isinstance(mtimes, dict) else None
                return origin, mtime if type(mtime) is int else None

            def candidate_complete_local_coverage(file_id: str) -> bool:
                if authoritative_pair_build is not None and \
                        candidate_pair_id(file_id) == authoritative_pair_build.path_pair_id:
                    return file_id in authoritative_pair_build.complete_local_coverage_file_ids
                return model_builder.has_complete_local_coverage(
                    file_id, **current_local_scan_authority_kwargs,
                )

            def candidate_verified_staging_identity(file_id: str) -> bool:
                """Read physical completion proof from the candidate's source.

                Pair candidates intentionally defer source adoption until their
                lifecycle side effects have succeeded.  Looking only at the
                live builder here would test the previous scan and strand an
                otherwise authoritative selected-pair completion until a later
                update.  Keep the existing proof, but point it at the staged
                source for that exact selected Path Pair.
                """
                if authoritative_pair_build is not None and \
                        candidate_pair_id(file_id) == authoritative_pair_build.path_pair_id:
                    candidate_identity_proof = getattr(
                        model_builder,
                        "has_verified_complete_staging_remote_identity_for_authoritative_pair",
                        None,
                    )
                    return callable(candidate_identity_proof) and \
                        candidate_identity_proof(file_id, authoritative_pair_build) is True
                identity_proof = getattr(
                    model_builder, "has_verified_complete_staging_remote_identity", None,
                )
                return callable(identity_proof) and identity_proof(
                    file_id, **current_local_scan_authority_kwargs,
                ) is True

            def candidate_has_resumable_checkpoint(file_id: str) -> bool:
                """Require this update's physical active-scan sidecar proof.

                Candidate fields can be reconstructed from a retained Builder
                snapshot after the sidecar has disappeared.  They are useful
                diagnostics but cannot revoke the retired-job publication.
                """
                publications = getattr(
                    controller, "_Controller__pending_completion_publications", {},
                )
                publication = publications.get(file_id) if isinstance(publications, dict) else None
                retired_at = publication.retired_at \
                    if isinstance(publication, _PendingCompletionPublication) else None
                # A directory checkpoint belongs to the accepted FINAL/STAGING
                # source, not the active overlay or its reconstructed counters.
                try:
                    pending_file = new_model.get_file(file_id)
                except ModelError:
                    return False
                if pending_file.is_dir:
                    pending_identity = self._pending_completion_provenance_identity(controller, file_id)
                    if not isinstance(publication, _PendingCompletionPublication) or \
                            pending_identity is None or pending_identity[1] != "mirror" or \
                            not isinstance(retired_at, datetime) or \
                            pending_file.full_path != pending_file.name or \
                            pending_file.path_pair_id not in reconciled_remote_path_pair_ids:
                        return False
                    process = getattr(controller, "_Controller__local_scan_process", None)
                    session = getattr(process, "session_token", None)
                    generation = getattr(process, "generation", None)
                    accumulator = getattr(controller, "_Controller__progressive_local_scan_state", None)
                    if not isinstance(accumulator, _ProgressiveScanAccumulator):
                        return False
                    source = accumulator.current_root_scan_source_with_started_at(
                        pending_file.path_pair_id, pending_file.name, session, generation,
                    )
                    if source is None:
                        return False
                    root, started_at = source
                    try:
                        fresh_bound_source = started_at > retired_at and root.is_dir and \
                            model_builder.has_current_local_root_scan_proof(
                                file_id, session, generation, expected_source=root,
                            ) is True
                    except (AttributeError, TypeError, ValueError):
                        fresh_bound_source = False
                    if not fresh_bound_source:
                        return False

                    def resumable_descendant(
                            node: SystemFile, remote_view: ModelFile, relative: str,
                    ) -> bool:
                        if node.has_staging_collision:
                            return False
                        if node.is_dir:
                            if not remote_view.is_dir:
                                return False
                            for child in node.iter_children():
                                matches = [item for item in remote_view.iter_children()
                                           if item.name == child.name and item.remote_present]
                                if len(matches) == 1 and resumable_descendant(
                                        child, matches[0],
                                        child.name if not relative else relative + "/" + child.name,
                                ):
                                    return True
                            return False
                        return not remote_view.is_dir and remote_view.remote_present and \
                            type(remote_view.remote_size) is int and \
                            type(node.size) is int and 0 <= node.size < remote_view.remote_size and \
                            node.is_staging and node.status_sidecar_ready and \
                            model_builder.is_remote_leaf_path(file_id, relative)

                    return resumable_descendant(root, pending_file, "")
                scan_started_at = getattr(latest_active_scan, "timestamp", None)
                if not isinstance(scan_started_at, datetime):
                    return False
                # An identity-paired published overlay needs a later scan so
                # its browser floor cannot be revoked by an older result. A
                # status-only retirement has no such published floor; the
                # current healthy active scan is its physical sidecar proof.
                if isinstance(retired_at, datetime) and scan_started_at <= retired_at:
                    return False
                if latest_active_scan is None or bool(getattr(latest_active_scan, "failed", False)):
                    return False
                for scanned_file in getattr(latest_active_scan, "files", ()):
                    scanned_id = ModelFile.build_file_id(
                        getattr(scanned_file, "name", ""),
                        getattr(scanned_file, "path_pair_id", None),
                    )
                    if scanned_id == file_id and bool(
                            getattr(scanned_file, "status_sidecar_ready", False)
                    ):
                        return True
                return False

            def candidate_terminalizable_collision_file_ids() -> set[str]:
                cached = model_builder.get_terminalizable_staging_collision_file_ids()
                if authoritative_pair_build is None:
                    return cached
                # Cached collisions are owned by lifecycle maintenance before
                # candidate selection. A selected pair supplies its staged
                # cache directly; unchanged unrelated cache entries cannot
                # become candidate work in the same serialized update.
                return set(authoritative_pair_build.terminalizable_staging_collision_file_ids)

            def candidate_lifecycle_allows(file_id: str) -> bool:
                return authoritative_pair_build is None or \
                    candidate_pair_id(file_id) == authoritative_pair_build.path_pair_id

            def record_pending_completion_move_decision(
                    file_id: str, stage: str, decision: str, reason: str,
                    proof_source: str, move_result: str = "not_attempted",
            ) -> None:
                selected_pending_event(file_id, stage, decision, reason, proof_source, move_result)
                try:
                    if not self._completion_gate_trace_enabled():
                        return
                    self._record_completion_gate_breadcrumb(
                        file_id,
                        "pending_completion_move_decision",
                        {
                            "schema": "pending_completion_move_decision.v1",
                            "stage": stage,
                            "decision": decision,
                            "reason": reason,
                            "proof_source": proof_source,
                            "move_result": move_result,
                        },
                        poll_correlation=lftp_status_poll_correlation,
                    )
                except Exception:
                    # Diagnostic emission is optional and cannot affect the
                    # existing completion predicate or move outcome.
                    return

            def record_pending_completion_move_result(file_id: str, move_result: object) -> None:
                try:
                    selected = selected_pending_join is not None and file_id == selected_pending_id
                    if not selected and not self._completion_gate_trace_enabled():
                        return
                    move_result_name = getattr(move_result, "name", "unknown").lower()
                    move_result_values = {
                        "completed": ("result", "move_completed", "completed"),
                        "already_completed": ("result", "move_already_completed", "already_completed"),
                        "deferred": ("result", "move_deferred", "deferred"),
                        "failed": ("result", "move_failed", "failed"),
                        "no_move_applicable": ("result", "move_no_applicable", "no_move_applicable"),
                        "conflict": ("result", "move_conflict", "conflict"),
                    }
                    decision, reason, bounded_result = move_result_values.get(
                        move_result_name, ("result", "move_deferred", "unknown"),
                    )
                    record_pending_completion_move_decision(
                        file_id, "move", decision, reason, "move_result", bounded_result,
                    )
                except Exception:
                    # Result classification is diagnostic-only; preserve the
                    # move's actual result if its optional projection fails.
                    return

            retirement_reader = getattr(controller, "_retirement_recovery_file_ids", None)
            return_journal_names = set()
            if returned_plan is not None and render_state == "ready":
                # Keep the whole name census until the Model is chosen. A
                # rejected return must reconcile against the ordinary roots.
                return_journal_names = controller._retirement_journal_names()
                if (return_journal_names != set() or
                        not controller._retirement_journal_witness_current(lane.journal_witness)):
                    returned_plan = None
                    new_model = model_builder.build_model(**current_local_render_authority_kwargs)
                retirement_recovery_ids = controller._retirement_recovery_from_names(new_model, return_journal_names)
            else:
                retirement_recovery_ids = retirement_reader(new_model) if callable(retirement_reader) else set()
            retirement_discovery_unknown = retirement_recovery_ids is None
            if retirement_discovery_unknown:
                retirement_recovery_ids = set(new_model.get_file_ids())
            elif not isinstance(retirement_recovery_ids, set):
                retirement_recovery_ids = set()

            independent_authorized_ids: set[str] = set()
            peer_authorized_regular_ids: set[str] = set()

            def selected_completion_proof_path(file_id: str, path: str,
                                               evaluated_proof: object = None) -> None:
                """Describe the selected branch using existing evaluated evidence only."""
                if selected_pending_join is None or file_id != selected_pending_id:
                    return
                try:
                    record = retirements.get(file_id) if isinstance(retirements, dict) else None
                    record = record if isinstance(record, tuple) and len(record) == 9 else None
                    proof = evaluated_proof if isinstance(evaluated_proof, dict) else None
                    stored = stored_proofs.get(file_id) if isinstance(stored_proofs, dict) else None
                    requests = getattr(controller, "_Controller__pending_regular_request_key", None)
                    job = record[3] if record is not None else None
                    job_ref = None
                    if isinstance(job, tuple) and len(job) == 2 and type(job[0]) is int and \
                            isinstance(job[1], str):
                        job_ref = "lftp-job:" + opaque_trace_correlation(
                            "lftp.job.v1|{}|{}".format(job[0], job[1]))
                    process = getattr(controller, "_Controller__active_scan_process", None)
                    _private_pending_join_emit(controller, file_id, "completion_proof_path", {
                        "path": path, "poll": lftp_status_poll_correlation,
                        "retirement_present": record is not None,
                        "retired_at": record[4].isoformat() if record is not None and
                            isinstance(record[4], datetime) else None,
                        "job": job_ref,
                        "lifecycle": record[5] if record is not None and type(record[5]) is int else None,
                        "request_present": (record in requests) if record is not None and
                            isinstance(requests, tuple) else None,
                        "stored_proof_present": isinstance(stored, dict),
                        "proof_evaluated": path != "journal",
                        "proof_current": proof is not None if path != "journal" else None,
                        "proof_session": trace_session_digest(proof.get("scan_session")) if proof else None,
                        "proof_generation": proof.get("scan_generation") if proof and
                            type(proof.get("scan_generation")) is int else None,
                        "active_session": trace_session_digest(getattr(process, "session_token", None)),
                        "active_generation": getattr(process, "generation", None) if
                            type(getattr(process, "generation", None)) is int else None,
                    })
                except Exception:
                    _private_status_join_incomplete(controller, file_id, "terminal_completion_proof_path")

            def pending_completion_move_authorized(
                    file_id: str, trace_pending_decision: bool = False,
            ) -> bool:
                with _ModelFinalizationBreadcrumbSpan(
                        controller, "completion_gate", lftp_status_poll_correlation,
                ), _ModelUpdateDurationSpan(
                        diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_COMPLETION_GATE_PHYSICAL_PROOF,
                ):
                    return _pending_completion_move_authorized(file_id, trace_pending_decision)

            def _pending_completion_move_authorized(
                    file_id: str, trace_pending_decision: bool = False,
            ) -> bool:
                """Require current end-to-end authority before an automatic move.

                The pending identity survives LFTP retirement specifically so a
                quiet model build can finish it.  It is not, however, durable
                proof that the cached local tree is still current.  A complete
                staging root becomes move-authoritative only after both scan
                sides reconciled its exact Path Pair and the LFTP census
                authorizes completion. A verified retired regular file can
                use scoped ownership for native publication. In
                particular, a legacy (``None``) scope is not a wildcard: both
                sides must have reconciled that exact legacy scope.
                """
                if selected_pending_join is not None and file_id == selected_pending_id:
                    selected_pending_join["authority_visited"] = True
                def record_authority(stage: str, decision: str, reason: str, proof: str) -> None:
                    if trace_pending_decision:
                        record_pending_completion_move_decision(file_id, stage, decision, reason, proof)
                    else:
                        selected_pending_event(file_id, stage, decision, reason, proof)
                try:
                    pending_file = new_model.get_file(file_id)
                except ModelError:
                    pending_authority_rebuild_ids.discard(file_id)
                    if trace_pending_decision or file_id == selected_pending_id:
                        record_authority(
                            "authority", "skipped", "model_missing", "model_lookup",
                        )
                    return False
                path_pair_id = pending_file.path_pair_id
                if path_pair_id not in reconciled_local_path_pair_ids and \
                        not pending_root_local_scope_available(file_id, pending_file):
                    pending_authority_rebuild_ids.discard(file_id)
                    if trace_pending_decision or file_id == selected_pending_id:
                        record_authority(
                            "authority", "skipped", "local_scope_unreconciled",
                            "local_scan_scope",
                        )
                    return False
                if path_pair_id not in reconciled_remote_path_pair_ids:
                    pending_authority_rebuild_ids.discard(file_id)
                    if trace_pending_decision or file_id == selected_pending_id:
                        record_authority(
                            "authority", "skipped", "remote_scope_unreconciled",
                            "remote_scan_scope",
                        )
                    return False
                if not lftp_status_poll_healthy:
                    pending_authority_rebuild_ids.discard(file_id)
                    if trace_pending_decision or file_id == selected_pending_id:
                        record_authority(
                            "authority", "skipped", "poll_unhealthy", "lftp_status",
                        )
                    return False
                globally_idle = bool(getattr(controller, "_Controller__lftp_idle_status_authoritative", False))
                peer_proof = None
                if not globally_idle and file_id not in retirement_recovery_ids:
                    peer_proof = pending_regular_peer_proof(pending_file)
                if not globally_idle and peer_proof is None:
                    pending_authority_rebuild_ids.discard(file_id)
                    if trace_pending_decision or file_id == selected_pending_id:
                        record_authority(
                            "authority", "skipped", "idle_unauthoritative",
                            "lftp_status",
                        )
                    return False
                if file_id in active_lftp_status_file_ids:
                    pending_authority_rebuild_ids.discard(file_id)
                    if trace_pending_decision or file_id == selected_pending_id:
                        record_authority(
                            "authority", "skipped", "active_exact_owner",
                            "lftp_status",
                        )
                    return False
                if path_pair_id is not None and \
                        pending_file.name in active_unscoped_lftp_status_names:
                    pending_authority_rebuild_ids.discard(file_id)
                    if trace_pending_decision or file_id == selected_pending_id:
                        record_authority(
                            "authority", "skipped", "active_unscoped_owner",
                            "lftp_status",
                        )
                    return False
                # This is the sole acknowledgement point for the wake. It
                # records that this candidate evaluated a stable completion
                # authority snapshot; identity and coverage are deliberately
                # separate physical-move gates. Otherwise an authoritative
                # but incomplete staging tree would request a rebuild on
                # every quiet update instead of waiting for fresh scan input.
                pending_authority_rebuild_ids.add(file_id)
                # A journal replaces only physical staging proof. All current
                # pair, scanner, idle and owner authority above remains required;
                # the move itself validates exact roots/Final/claim under its
                # ordinary reservation and mutation guard.
                if file_id in retirement_recovery_ids:
                    selected_completion_proof_path(file_id, "journal")
                    selected_pending_event(file_id, "authority", "allowed", "retirement_journal", "retirement_recovery")
                    return True
                independent = peer_proof if peer_proof is not None else _pending_regular_proof_current(controller, file_id)
                independent_complete = peer_proof is not None or (
                    authoritative_pair_build is None and independent is not None and
                    model_builder.has_verified_pending_regular_source(file_id, independent["root"]) is True
                )
                if not independent_complete and not candidate_verified_staging_identity(file_id):
                    if trace_pending_decision or file_id == selected_pending_id:
                        record_authority(
                            "authority", "skipped", "staging_identity_unverified",
                            "staging_remote_identity",
                        )
                    return False
                if not independent_complete and not candidate_complete_local_coverage(file_id):
                    if trace_pending_decision or file_id == selected_pending_id:
                        record_authority(
                            "authority", "skipped", "local_coverage_incomplete",
                            "complete_local_coverage",
                        )
                    return False
                if independent_complete:
                    independent_authorized_ids.add(file_id)
                if peer_proof is not None:
                    peer_authorized_regular_ids.add(file_id)
                selected_completion_proof_path(file_id, "independent" if independent_complete else "ordinary", independent)
                selected_pending_event(file_id, "authority", "allowed", "staging_authorized", "staging_remote_identity")
                return True

            def candidate_has_actionable_unrelated_retry(file_id: str) -> bool:
                """Keep a stale durable marker from invalidating a pair candidate.

                Candidate composition reuses unrelated live roots, so real
                retry work must return to the ordinary global lifecycle.  A
                durable failure count by itself is not work: it can outlive
                the root or its complete/collision source proof.  Reuse the
                same source-authority predicate as the normal retry gate.
                """
                actionable_ids, _ = _filter_actionable_move_retry_ids(
                    model_builder, [file_id],
                )
                return bool(actionable_ids)

            unrelated_candidate_lifecycle_work_deferred = False
            unrelated_candidate_lifecycle_deferred_reasons: set[str] = set()

            def defer_unrelated_candidate_lifecycle_work(reason: str) -> None:
                nonlocal unrelated_candidate_lifecycle_work_deferred
                if authoritative_pair_build is None or unrelated_candidate_lifecycle_work_deferred:
                    if authoritative_pair_build is not None:
                        unrelated_candidate_lifecycle_deferred_reasons.add(reason)
                    return
                # Reused unrelated roots must not receive unversioned in-place
                # lifecycle mutations. Keep their established global path
                # dirty after this selected pair publishes.
                unrelated_candidate_lifecycle_work_deferred = True
                unrelated_candidate_lifecycle_deferred_reasons.add(reason)

            timed_model_lock = _ModelUpdateTimedModelLock(
                controller._Controller__model_lock, diagnostics,
                controller, lftp_status_poll_correlation,
            )
            with _CandidateLifecycleFallback(
                    model_builder, authoritative_pair_build, pair_fallback_committer,
                    record_candidate_lifecycle_fallback,
            ), timed_model_lock, _ModelUpdateDurationSpan(
                    diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_LIFECYCLE_DIFF,
            ), ExitStack() as move_reservation_stack, ExitStack() as return_admission:
                if returned_plan is not None:
                    scanner_ready = True
                    for side, expected_token in returned_plan.scanner_tokens:
                        process = getattr(controller, "_Controller__" + side + "_scan_process")
                        if not isinstance(process, ScannerProcess) or \
                                not process.root_scan_admission_lock.acquire(blocking=False):
                            scanner_ready = False
                            break
                        return_admission.callback(process.root_scan_admission_lock.release)
                        if (controller._Controller__scan_authority_tokens[side].get(returned_plan.source_pair)
                                != expected_token or not _is_current_detached_pair_token(
                                    process, returned_plan.source_pair, expected_token,
                                )):
                            scanner_ready = False
                            break
                    if (not scanner_ready or not _detached_owner_effects_clear(controller, model_builder, persist)
                            or not lane.retained_history_current(model, model_builder, persist, lftp_statuses)
                            or (render_state == "ready" and
                                not controller._retirement_journal_witness_current(lane.journal_witness))
                            or retirement_discovery_unknown or retirement_recovery_ids
                            or not model_builder.global_source_subset_current(returned_plan.builder_state)
                            or not model.owner_additions_current(returned_plan.model_state)):
                        return_admission.close()
                        returned_plan = None
                        new_model = model_builder.build_model(**current_local_render_authority_kwargs)
                move_tokens: dict[str, object] = {}

                def acquire_move(file_id: str) -> bool:
                    token = controller._reserve_move_attempt(file_id)
                    if not token:
                        return False
                    move_tokens[file_id] = token
                    move_reservation_stack.callback(release_move_token, file_id, token)
                    return True

                def release_move_token(file_id: str, expected_token: object = None) -> None:
                    token = move_tokens.get(file_id)
                    if token is not None and (expected_token is None or token is expected_token):
                        del move_tokens[file_id]
                        controller._release_move_attempt(file_id, token)

                def discard_pending_completion_file(file_id: str) -> None:
                    controller._Controller__pending_completion_file_names = {
                        file_name
                        for file_name in controller._Controller__pending_completion_file_names
                        if ModelFile.build_file_id(file_name[0], file_name[1]) != file_id
                    }
                    getattr(
                        controller, "_Controller__pending_completion_authority_rebuild_ids", set(),
                    ).discard(file_id)
                    self._clear_pending_completion_progress_floor(controller, file_id)

                def pending_folder_path_evidence(file: ModelFile) -> tuple[bool, bool]:
                    """Return whether staging is a directory and whether both paths are absent."""
                    resolve = getattr(controller, "_Controller__resolve_safe_final_move_paths", None)
                    if not callable(resolve):
                        return False, False
                    paths = resolve(file.full_path, file.path_pair_id)
                    if not isinstance(paths, tuple) or len(paths) != 4:
                        return False, False
                    try:
                        staged = os.lstat(paths[2])
                    except FileNotFoundError:
                        pass
                    except OSError:
                        return False, False
                    else:
                        return stat.S_ISDIR(staged.st_mode), False
                    try:
                        os.lstat(paths[3])
                    except FileNotFoundError:
                        return False, True
                    except OSError:
                        pass
                    return False, False

                def accepted_active_progress_overlay(file: ModelFile) -> Optional[ActiveProgressOverlay]:
                    """Return an identity-paired live projection, if one was accepted.

                    The base ``ModelFile`` can lag a direct LFTP projection until
                    the replacement model is adopted.  Only the updater's
                    identity-paired snapshots represent an accepted overlay;
                    arbitrary overlay-shaped values must not seed a floor.
                    """
                    if getattr(file, "explicitly_stopped", False):
                        return None
                    is_explicitly_stopped = getattr(
                        controller, "_Controller__is_explicitly_stopped", None,
                    )
                    if callable(is_explicitly_stopped):
                        try:
                            if is_explicitly_stopped(file.full_path, file.path_pair_id):
                                return None
                        except (AttributeError, TypeError):
                            return None
                    for overlays, identities in (
                            (direct_published_overlays, direct_published_job_identities),
                            (direct_prior_overlays, direct_prior_job_identities),
                    ):
                        overlay = overlays.get(file.file_id)
                        identity = identities.get(file.file_id)
                        if not isinstance(overlay, ActiveProgressOverlay) or \
                                not isinstance(identity, tuple) or len(identity) != 2 or \
                                type(identity[0]) is not int or identity[0] < 0 or \
                                not isinstance(identity[1], str) or not identity[1]:
                            continue
                        return overlay
                    overlay_reader = getattr(model, "active_progress_overlay", None)
                    identity_reader = getattr(
                        model, "active_progress_overlay_job_identities_snapshot", None,
                    )
                    if callable(overlay_reader) and callable(identity_reader):
                        try:
                            overlay = overlay_reader(file.file_id)
                            identities = identity_reader()
                            identity = identities.get(file.file_id) \
                                if isinstance(identities, dict) else None
                        except (AttributeError, TypeError):
                            return None
                        if isinstance(overlay, ActiveProgressOverlay) and \
                                isinstance(identity, tuple) and len(identity) == 2 and \
                                type(identity[0]) is int and identity[0] >= 0 and \
                                isinstance(identity[1], str) and identity[1]:
                            return overlay
                    return None

                def remember_pending_completion_floor(file: ModelFile) -> None:
                    if file.file_id not in pending_completion_file_ids():
                        return
                    if self._pending_completion_progress_floor_invalidated(
                            controller, file.file_id,
                    ):
                        return
                    previous = controller._Controller__pending_completion_progress_floors.get(file.file_id)
                    overlay = accepted_active_progress_overlay(file)
                    current = (
                        (overlay.download_progress, overlay.transferred_size)
                        if overlay is not None else
                        (file.download_progress, file.transferred_size)
                    )
                    controller._Controller__pending_completion_progress_floors[file.file_id] = \
                        self._merge_pending_completion_progress_floor(previous, current)
                    if overlay is not None:
                        getattr(
                            controller, "_Controller__pending_completion_progress_floor_overlay_ids", set(),
                        ).add(file.file_id)
                    floor = controller._Controller__pending_completion_progress_floors[file.file_id]
                    publications = getattr(
                        controller, "_Controller__pending_completion_publications", None,
                    )
                    floor_identity = getattr(
                        controller,
                        "_Controller__pending_completion_progress_floor_identities",
                        {},
                    ).get(file.file_id)
                    if isinstance(publications, dict) and overlay is not None and floor_identity is not None:
                        previous_publication = publications.get(file.file_id)
                        publications[file.file_id] = _PendingCompletionPublication(
                            ActiveProgressOverlay(floor[0], floor[1], None, None),
                            floor_identity,
                            previous_publication.retired_at
                            if isinstance(previous_publication, _PendingCompletionPublication)
                            else datetime.now(),
                        )

                def keep_completion_pending_after_failed_staging_move(file: ModelFile, consume_budget: bool):
                    deferred_moves = controller._Controller__deferred_move_file_ids
                    request_rescan = consume_budget or file.file_id not in deferred_moves
                    persist.final_move_succeeded_file_names.discard(file.file_id)
                    controller._Controller__successful_final_move_handoff_file_ids.discard(file.file_id)
                    controller._Controller__current_process_final_publication_file_ids.discard(file.file_id)
                    controller._sync_final_move_succeeded_files_to_model()
                    path_pair_name = file.path_pair_name
                    if path_pair_name is None:
                        path_pair = controller._Controller__get_path_pair(file.path_pair_id)
                        path_pair_name = getattr(path_pair, "name", None)
                    controller._Controller__pending_completion_file_names.add((
                        file.name,
                        file.path_pair_id,
                        path_pair_name,
                    ))
                    remember_pending_completion_floor(file)
                    if consume_budget:
                        deferred_moves.discard(file.file_id)
                        count = min(
                            controller._Controller__MAX_MOVE_FAILURES,
                            persist.move_failure_counts.get(file.file_id, 0) + 1,
                        )
                        persist.move_failure_counts[file.file_id] = count
                        if count < controller._Controller__MAX_MOVE_FAILURES:
                            delay = controller._Controller__MOVE_RETRY_DELAYS[count - 1]
                            controller._Controller__move_retry_due[file.file_id] = datetime.now() + timedelta(seconds=delay)
                        else:
                            controller._Controller__move_retry_due.pop(file.file_id, None)
                        model_builder.set_move_failed_files({
                            file_id for file_id, failures in persist.move_failure_counts.items()
                            if failures >= controller._Controller__MAX_MOVE_FAILURES
                        })
                    else:
                        deferred_moves.add(file.file_id)
                    controller._Controller__move_retry_rebuild_gate.record_attempt(
                        file.file_id,
                        consume_budget,
                    )
                    if request_rescan:
                        # A scan can rebuild the model while the same move is
                        # still deferred. Keep the pending move and let later
                        # authority changes retry it without another scan loop.
                        controller.logger.warning(
                            "Keeping download completion pending after failed staging move: %s",
                            file.file_id,
                        )
                        if file.path_pair_id is None:
                            force_scan_with_caller(controller._Controller__local_scan_process, caller="failed_completion_move")
                        else:
                            force_scan_with_caller(controller._Controller__local_scan_process, file.path_pair_id, caller="failed_completion_move")

                def publish_completed_download(
                        file: ModelFile, final_move_succeeded: bool,
                        current_process_publication: bool = False):
                    controller._record_download_completion(file)
                    persist.move_failure_counts.pop(file.file_id, None)
                    controller._Controller__move_retry_rebuild_gate.reset(file.file_id)
                    controller._Controller__deferred_move_file_ids.discard(file.file_id)
                    controller._Controller__move_retry_due.pop(file.file_id, None)
                    model_builder.set_move_failed_files({
                        file_id for file_id, failures in persist.move_failure_counts.items()
                        if failures >= controller._Controller__MAX_MOVE_FAILURES
                    })
                    if final_move_succeeded:
                        persist.final_move_succeeded_file_names.add(file.file_id)
                        persist.resume_source_identities.pop(file.file_id, None)
                        getattr(persist, "display_progress_floors", {}).pop(file.file_id, None)
                    else:
                        persist.final_move_succeeded_file_names.discard(file.file_id)
                    controller._sync_final_move_succeeded_files_to_model()
                    if final_move_succeeded:
                        controller._mark_successful_final_move_handoff(file.file_id)
                    if current_process_publication:
                        controller._mark_current_process_final_publication(file.file_id)
                    if file.file_id not in persist.downloaded_file_names:
                        # Authoritative terminal publication is the durable
                        # clear boundary; do not wait for a later snapshot
                        # harvest to retire a presentation-only floor.
                        getattr(persist, "display_progress_floors", {}).pop(file.file_id, None)
                        persist.downloaded_file_names.add(file.file_id)
                        if file.parent is None:
                            controller._record_completion_scan_join_breadcrumb(
                                file.file_id, "downloaded_marker_added",
                                {"marker_mutation": "inserted", "captured_monotonic_ns": time.monotonic_ns()},
                            )
                        invalidation_token = model_builder.set_downloaded_files(
                            persist.downloaded_file_names
                        )
                        if isinstance(invalidation_token, int) and callable(token_matches_file) and \
                                token_matches_file(invalidation_token, file.file_id):
                            applied_builder_invalidation_tokens.add(invalidation_token)
                    controller._complete_download_start_lifecycle(file.file_id)
                    controller.clear_extracted_marker(file)
                    if controller._Controller__target_archive_trace_selector_matches_file(
                        file.file_id,
                        file.name,
                    ):
                        controller._Controller__trace_target_archive_event("downloaded_marker_added", {
                            "file": controller._Controller__summarize_target_archive_file(file),
                        })
                    controller._Controller__pending_completion_file_names = {
                        file_name
                        for file_name in controller._Controller__pending_completion_file_names
                        if ModelFile.build_file_id(file_name[0], file_name[1]) != file.file_id
                    }
                    getattr(
                        controller, "_Controller__pending_completion_authority_rebuild_ids", set(),
                    ).discard(file.file_id)
                    self._clear_pending_completion_progress_floor(controller, file.file_id)

                pre_reserved_move_file_ids: set[str] = set()
                pre_admitted_completion_file_ids: set[str] = set()
                prepublication_deferred_file_ids: set[str] = set()

                def record_prepublication_completion_deferred(
                        file: ModelFile, reason: str,
                ) -> None:
                    prepublication_deferred_file_ids.add(file.file_id)
                    selected_pending_event(file.file_id, "candidate", "deferred", reason, "prepublication")
                    if completion_trace_enabled:
                        try:
                            self._record_completion_gate_breadcrumb(
                                file.file_id,
                                "completion_gate_decision",
                                {
                                    "completion_proved": False,
                                    "decision": "deferred",
                                    "reason": reason,
                                    "physical_proof": "missing",
                                    "exact_final_file_proof": False,
                                    "pending_transition": "retained",
                                    "explicit_stop": False,
                                    "terminal_outcome": "deferred",
                                },
                                poll_correlation=lftp_status_poll_correlation,
                            )
                        except Exception:
                            # Optional trace output cannot change model publication.
                            pass

                def release_pre_reserved_move(file: ModelFile) -> None:
                    """Release a pre-publication admission if its move is cancelled."""
                    if file.file_id not in pre_reserved_move_file_ids:
                        return
                    pre_reserved_move_file_ids.discard(file.file_id)
                    pre_admitted_completion_file_ids.discard(file.file_id)
                    release_move = getattr(controller, "_release_move_attempt", None)
                    try:
                        publish_final_move_pending(file, False)
                    finally:
                        if callable(release_move):
                            release_move_token(file.file_id)

                def run_reserved_automatic_move(
                        file: ModelFile, trace_completion_gate: bool = False,
                        trace_pending_decision: bool = False,
                ):
                    if selected_pending_join is not None and file.file_id == selected_pending_id:
                        selected_pending_join["move_visited"] = True
                    reserve_move = getattr(controller, "_reserve_move_attempt", None)
                    release_move = getattr(controller, "_release_move_attempt", None)
                    move_from_staging = getattr(controller, "_Controller__move_from_staging", None)
                    # Lightweight legacy controller adapters can render the
                    # candidate but do not implement the real move boundary.
                    # Production Controllers always expose all three methods.
                    if not callable(reserve_move) or not callable(release_move) or \
                            not callable(move_from_staging):
                        if file.file_id in pre_reserved_move_file_ids:
                            release_pre_reserved_move(file)
                        if trace_completion_gate:
                            self._record_completion_gate_breadcrumb(
                                file.file_id, "completion_gate_move_deferred",
                                {"reason": "move_boundary_unavailable"},
                                poll_correlation=lftp_status_poll_correlation,
                            )
                        if trace_pending_decision:
                            record_pending_completion_move_decision(
                                file.file_id, "move", "skipped", "move_boundary_unavailable",
                                "move_reservation",
                            )
                        elif file.file_id == selected_pending_id:
                            selected_pending_event(file.file_id, "move", "skipped", "move_boundary_unavailable", "move_reservation")
                        return None
                    already_reserved = file.file_id in pre_reserved_move_file_ids
                    origin, final_mtime = candidate_local_source(file.file_id, file)
                    if (
                        not already_reserved
                        and not retirement_discovery_unknown
                        and file.parent is None
                        and not file.is_dir
                        and file.state == ModelFile.State.DOWNLOADED
                        and file.complete_local_coverage is True
                        and file.remote_size is not None
                        and file.local_size == file.remote_size
                        and origin == "final"
                    ):
                        needs_recovery = file.file_id in retirement_recovery_ids
                        confirm_settled = getattr(controller, "_settled_regular_retirement_final_outcome", None)
                        settled = (
                            confirm_settled(file.name, file.path_pair_id, file.remote_size, final_mtime)
                            if needs_recovery and callable(confirm_settled) else None
                        )
                        if not needs_recovery or type(settled) is bool:
                            # Publish the already placed Final through the normal
                            # completion bookkeeping without advertising a move.
                            publish_completed_download(
                                file, settled is True or file.file_id in persist.final_move_succeeded_file_names,
                            )
                            publish_final_move_pending(file, False)
                            return None
                    if not already_reserved and not acquire_move(file.file_id):
                        if trace_completion_gate:
                            self._record_completion_gate_breadcrumb(
                                file.file_id, "completion_gate_move_deferred",
                                {"reason": "move_reservation_unavailable"},
                                poll_correlation=lftp_status_poll_correlation,
                            )
                        if trace_pending_decision:
                            record_pending_completion_move_decision(
                                file.file_id, "move", "skipped", "move_reservation_unavailable",
                                "move_reservation",
                            )
                        elif file.file_id == selected_pending_id:
                            selected_pending_event(file.file_id, "move", "skipped", "move_reservation_unavailable", "move_reservation")
                        return None
                    pre_reserved_move_file_ids.discard(file.file_id)
                    pre_admitted_completion_file_ids.discard(file.file_id)
                    keep_reservation = False
                    try:
                        if not already_reserved:
                            publish_final_move_pending(file, True)
                        if trace_completion_gate:
                            self._record_completion_gate_breadcrumb(
                                file.file_id, "completion_gate_move_attempted",
                                {"attempted": True},
                                poll_correlation=lftp_status_poll_correlation,
                            )
                        move_callable = getattr(move_from_staging, "__func__", move_from_staging)
                        if retirement_discovery_unknown:
                            move_result = controller.MoveFromStagingResult.DEFERRED
                        elif getattr(move_callable, "__qualname__", "").endswith(
                                "Controller.__move_from_staging"):
                            require_pending_regular = file.file_id in independent_authorized_ids
                            if selected_pending_join is not None and file.file_id == selected_pending_id:
                                try:
                                    _private_pending_join_emit(controller, file.file_id, "completion_move_boundary", {
                                        "require_pending_regular": require_pending_regular,
                                        "poll": lftp_status_poll_correlation,
                                    })
                                except Exception:
                                    pass
                            boundary = _AutomaticMoveBoundary(
                                self, controller, timed_model_lock, file,
                                lftp_status_poll_correlation,
                                require_pending_regular=require_pending_regular,
                                native_only=file.file_id in peer_authorized_regular_ids,
                            )
                            move_result = move_from_staging(
                                file.name,
                                file.path_pair_id,
                                automatic_move_boundary=boundary,
                            )
                        else:
                            move_result = move_from_staging(
                                file.name,
                                file.path_pair_id,
                            )
                        try:
                            if move_result == controller.MoveFromStagingResult.COMPLETED and \
                                    getattr(move_callable, "__qualname__", "").endswith("Controller.__move_from_staging"):
                                receipt = boundary.final_publication()
                                if receipt is not None:
                                    source, completed, own_fence, session, identity, binding = receipt
                                    epoch, refresh, final_root, staging_root = binding
                                    retained = getattr(controller, "_Controller__transient_final_sources", None)
                                    if not isinstance(retained, dict):
                                        retained = {}; controller._Controller__transient_final_sources = retained
                                    retained[file.file_id] = (source, completed, own_fence, session,
                                        epoch, refresh, final_root, staging_root, identity)
                                    _sync_transient_final_sources(controller, require_published=False)
                        except Exception:
                            # Presentation metadata is optional after a successful move.
                            pass
                        if trace_pending_decision or file.file_id == selected_pending_id:
                            record_pending_completion_move_result(file.file_id, move_result)
                        if trace_completion_gate:
                            try:
                                self._record_completion_gate_breadcrumb(
                                    file.file_id, "completion_gate_move_result",
                                    {
                                        "attempted": True,
                                        "result": getattr(move_result, "name", "unknown").lower(),
                                    },
                                    poll_correlation=lftp_status_poll_correlation,
                                )
                            except Exception:
                                # Optional result metadata cannot change move ownership.
                                pass
                        keep_reservation = move_result is not None
                        return move_result
                    finally:
                        if not keep_reservation:
                            publish_final_move_pending(file, False)
                            release_move_token(file.file_id)

                def finish_reserved_automatic_move(
                        file: ModelFile, move_result: "Controller.MoveFromStagingResult",
                ) -> None:
                    try:
                        if move_result == controller.MoveFromStagingResult.DEFERRED:
                            # The attempt ended, but staging still owns completion.
                            # Keeping the existing phase prevents a false Downloaded edge.
                            try:
                                current = model.get_file(file.file_id)
                            except ModelError:
                                return
                            if not current.explicitly_stopped and not controller._Controller__is_explicitly_stopped(
                                    current.full_path, current.path_pair_id,
                            ):
                                return
                        publish_final_move_pending(file, False)
                    finally:
                        release_move_token(file.file_id)

                terminalized_collision_file_ids: set[str] = set()

                def terminalize_unresolved_staging_collision(file: ModelFile) -> None:
                    """Park an unprovable split-root collision for manual retry."""
                    persist.move_failure_counts[file.file_id] = controller._Controller__MAX_MOVE_FAILURES
                    persist.final_move_succeeded_file_names.discard(file.file_id)
                    controller._Controller__successful_final_move_handoff_file_ids.discard(file.file_id)
                    controller._Controller__current_process_final_publication_file_ids.discard(file.file_id)
                    controller._Controller__deferred_move_file_ids.discard(file.file_id)
                    controller._Controller__move_retry_due.pop(file.file_id, None)
                    self._clear_pending_completion_progress_floor(controller, file.file_id)
                    terminalized_collision_file_ids.add(file.file_id)
                    controller._Controller__pending_completion_file_names.add((
                        file.name,
                        file.path_pair_id,
                        file.path_pair_name,
                    ))
                    invalidation_token = model_builder.set_move_failed_files({
                        file_id for file_id, failures in persist.move_failure_counts.items()
                        if failures >= controller._Controller__MAX_MOVE_FAILURES
                    })
                    if isinstance(invalidation_token, int) and callable(token_matches_file) and \
                            token_matches_file(invalidation_token, file.file_id):
                        applied_builder_invalidation_tokens.add(invalidation_token)
                    controller._sync_final_move_succeeded_files_to_model()
                    file.state = ModelFile.State.MOVE_FAILED
                    file.download_progress = None
                    file.downloading_speed = None
                    file.eta = None
                    controller.logger.warning(
                        "Staging collision requires manual resolution before final move: %s",
                        file.file_id,
                    )

                # A collision can be invisible to ModelDiff when the last
                # rendered model is already otherwise identical.  Examine
                # pending roots plus the collision identities cached during
                # this normal model build, not every root or a rebuilt
                # effective-local tree per candidate, before diffing so the
                # MOVE_FAILED mutation itself becomes visible to listeners.
                pending_file_ids = pending_completion_file_ids()
                terminalizable_collision_file_ids = candidate_terminalizable_collision_file_ids()
                terminal_collision_candidate_ids = {
                    file_id for file_id in pending_file_ids.union(
                        terminalizable_collision_file_ids
                    ) if candidate_lifecycle_allows(file_id)
                }
                if collision_trace_enabled():
                    for collision_file_id in pending_file_ids.union(terminalizable_collision_file_ids):
                        if collision_file_id not in terminal_collision_candidate_ids:
                            record_collision_decision(collision_file_id, "candidate_park_gate",
                                "skip_not_lifecycle_candidate", candidate=True, lifecycle=False,
                                terminalizable=collision_file_id in terminalizable_collision_file_ids)
                        elif not (lftp_status_poll_healthy and lftp_status_snapshot_fresh and
                                  lftp_status_source == "fresh_healthy"):
                            record_collision_decision(collision_file_id, "candidate_park_gate",
                                "skip_status_unhealthy" if not lftp_status_poll_healthy else
                                "skip_status_not_fresh", candidate=True, lifecycle=True,
                                terminalizable=collision_file_id in terminalizable_collision_file_ids)
                        if collision_trace_remaining <= 0:
                            break
                if lftp_status_poll_healthy and lftp_status_snapshot_fresh and \
                        lftp_status_source == "fresh_healthy":
                    live_lftp_file_ids = {
                        status.file_id for status in (lftp_statuses or [])
                    }
                    for pending_file_id in terminal_collision_candidate_ids:
                        if pending_file_id not in terminalizable_collision_file_ids or \
                                persist.move_failure_counts.get(pending_file_id, 0) >= \
                                controller._Controller__MAX_MOVE_FAILURES:
                            record_collision_decision(pending_file_id, "candidate_park_gate",
                                "skip_not_terminalizable" if pending_file_id not in
                                terminalizable_collision_file_ids else "skip_max_failures",
                                candidate=True, lifecycle=True,
                                terminalizable=pending_file_id in terminalizable_collision_file_ids)
                            continue
                        try:
                            pending_file = new_model.get_file(pending_file_id)
                        except ModelError:
                            record_collision_decision(pending_file_id, "candidate_park_gate",
                                "skip_model_missing", candidate=True, lifecycle=True)
                            continue
                        collision_stopped = controller._Controller__is_explicitly_stopped(
                                pending_file.full_path,
                                pending_file.path_pair_id,
                        )
                        if collision_stopped:
                            record_collision_decision(pending_file_id, "candidate_park_gate",
                                "skip_explicit_stop", candidate=True, lifecycle=True, stopped=True)
                            continue
                        if pending_file_id in live_lftp_file_ids:
                            record_collision_decision(pending_file_id, "candidate_park_gate",
                                "skip_live_owner", candidate=True, lifecycle=True, stopped=False, live=True)
                            continue
                        if controller._has_active_collision_comparison(
                                    pending_file.name, pending_file.path_pair_id,
                                ):
                            record_collision_decision(pending_file_id, "candidate_park_gate",
                                "skip_collision_comparison", candidate=True, lifecycle=True,
                                stopped=False, live=False, comparison=True)
                            continue
                        terminalize_unresolved_staging_collision(pending_file)
                        record_collision_decision(pending_file_id, "candidate_park_gate", "parked",
                            candidate=True, lifecycle=True, live=False, stopped=False,
                            maximum=False, comparison=False)

                # A status sidecar is physical evidence of a resumable partial
                # transfer.  Release only that exact pending transaction
                # before diffing, so a retained Builder PGET snapshot cannot
                # repaint it as live progress after the release decision.
                for pending_file_id in pending_completion_file_ids():
                    if not candidate_has_resumable_checkpoint(pending_file_id):
                        continue
                    release_identity = self._pending_completion_provenance_identity(
                        controller, pending_file_id,
                    ) or retired_job_identities.get(pending_file_id)
                    # A current Builder snapshot can belong to a newer job
                    # with the same file id. Passive sidecar release is only
                    # safe when this pending transaction retained its own
                    # exact retirement provenance.
                    if release_identity is None:
                        continue
                    # Presentation filtering may hide a malformed-status row,
                    # but it cannot erase a newer authoritative transport
                    # identity. Include pending Queue display rows as well;
                    # their synthetic identities are rejected below.
                    replacement_active = any(
                        getattr(status, "file_id", None) == pending_file_id and
                        getattr(status, "state", None) in (
                            LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING,
                        ) and type(getattr(status, "id", None)) is int and
                        getattr(status, "id") >= 0 and
                        isinstance(getattr(getattr(status, "type", None), "value", None), str) and
                        bool(getattr(status.type, "value", None)) and
                        (status.id, status.type.value) != release_identity
                        for status in list(raw_lftp_statuses) + list(displayed_lftp_statuses)
                    )
                    if replacement_active:
                        continue
                    # This is a lifecycle release, not a normal completed
                    # handoff: block the old 100% record from being copied
                    # back during the candidate diff below.
                    checkpoint_retired_at = None
                    if self._completion_gate_trace_enabled():
                        try:
                            publications = getattr(
                                controller, "_Controller__pending_completion_publications", None,
                            )
                            publication = publications.get(pending_file_id) \
                                if isinstance(publications, dict) else None
                            checkpoint_retired_at = publication.retired_at \
                                if isinstance(publication, _PendingCompletionPublication) else None
                        except Exception:
                            checkpoint_retired_at = None
                    floor_present_before_release = None
                    if completion_trace_enabled:
                        floors_before_release = getattr(
                            controller, "_Controller__pending_completion_progress_floors", None,
                        )
                        if isinstance(floors_before_release, dict):
                            floor_present_before_release = pending_file_id in floors_before_release
                    self._invalidate_pending_completion_progress_floor(
                        controller, pending_file_id,
                    )
                    if completion_trace_enabled:
                        self._record_completion_floor_decision(
                            pending_file_id, "invalidated", "lifecycle_release",
                            floor_present_before_release,
                            poll_correlation=lftp_status_poll_correlation,
                        )
                    evict_snapshots = getattr(
                        model_builder,
                        "evict_recent_live_transfer_snapshots_for_completed_file_ids",
                        None,
                    )
                    if callable(evict_snapshots):
                        self._evict_recent_completion_snapshots(
                            evict_snapshots,
                            {pending_file_id},
                            reason="lifecycle_release",
                            poll_correlation=lftp_status_poll_correlation,
                            retired_identity_sources=retired_identity_sources,
                            checkpoint_scan=latest_active_scan if self._completion_gate_trace_enabled() else None,
                            checkpoint_retired_at=checkpoint_retired_at,
                            retired_job_identities={pending_file_id: release_identity},
                            release_resumable_checkpoint_file_ids={pending_file_id},
                        )
                    try:
                        recovery_file = new_model.get_file(pending_file_id)
                    except ModelError:
                        continue
                    if recovery_file.state == ModelFile.State.DOWNLOADING and \
                            not recovery_file.explicitly_stopped:
                        recovery_file.state = ModelFile.State.DEFAULT
                        recovery_file.transferred_size = None
                        recovery_file.download_progress = None
                        recovery_file.downloading_speed = None
                        recovery_file.eta = None
                        recovery_file.is_stoppable = False


                # Diff the new model with old model.
                with _ModelFinalizationBreadcrumbSpan(
                        controller, "diff_construction", lftp_status_poll_correlation,
                ), _ModelUpdateDurationSpan(
                        diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_LIFECYCLE_DIFF_CONSTRUCTION,
                ):
                    model_diff = (returned_plan.additions if returned_plan is not None
                                  else ModelDiffUtil.diff_models(model, new_model))
                if returned_plan is not None:
                    actual = frozenset(diff.new_file.file_id for diff in model_diff
                                       if diff.change is ModelDiff.Change.ADDED and diff.new_file is not None)
                    if (len(model_diff) == len(actual) and actual == returned_plan.selected
                            and not terminal_collision_candidate_ids and not pending_completion_file_ids()
                            and model_builder.global_source_subset_current(returned_plan.builder_state)
                            and model.owner_additions_current(returned_plan.model_state)):
                        model_builder.install_prevalidated_global_source_subset(returned_plan.builder_state)
                        model.install_prevalidated_owner_additions(returned_plan.model_state)
                        controller._install_owner_model_file_command_identities_locked(returned_plan.command_identities)
                        synchronize_applied_model_overlay_generation()
                        self.__complete_publication_retry()
                        if render_state == "ready" and returned_plan.deferred_scan_metadata:
                            lane.deferred_scan_metadata = returned_plan.deferred_scan_metadata
                        returned_committed = True
                        return_admission.close()
                        model.dispatch_owner_additions(returned_plan.model_state)
                        model_diff = ()
                    else:
                        # The pre-diff pass was a no-op inside the gated
                        # envelope. Do not repeat it or its custody reads.
                        return_admission.close()
                        returned_plan = None
                        new_model = model_builder.build_model(**current_local_render_authority_kwargs)
                        model_diff = ModelDiffUtil.diff_models(model, new_model)
                attempted_move_file_ids: set[str] = set()
                pending_candidate_file_ids = pending_completion_file_ids()
                diff_file_ids = {
                    candidate.file_id
                    for diff in model_diff
                    for candidate in (
                        getattr(diff, "old_file", None), getattr(diff, "new_file", None),
                    )
                    if candidate is not None
                }
                # Completion registration is intentionally decoupled from a
                # model diff. Capture the candidate gate for every pending
                # subject before diff processing so a quiet candidate build is
                # distinguishable from a deferred or incomplete one.
                if completion_trace_enabled:
                    for pending_file_id in pending_candidate_file_ids:
                        lifecycle_allowed = candidate_lifecycle_allows(pending_file_id)
                        if authoritative_pair_build is None:
                            pair_relation = "global"
                        elif lifecycle_allowed:
                            pair_relation = "selected"
                        else:
                            pair_relation = "unselected"
                        try:
                            candidate_file = new_model.get_file(pending_file_id)
                        except ModelError:
                            candidate_file = None
                        try:
                            live_file = model.get_file(pending_file_id)
                        except ModelError:
                            live_file = None
                        coverage = candidate_complete_local_coverage(pending_file_id)
                        self._record_completion_gate_breadcrumb(
                            pending_file_id,
                            "completion_gate_candidate",
                            {
                                "build_kind": lifecycle_publication_build_kind,
                                "candidate_lifecycle": "allowed" if lifecycle_allowed else "deferred",
                                "candidate_pair_relation": pair_relation,
                                "candidate_present": candidate_file is not None,
                                "live_present": live_file is not None,
                                "candidate_state": (
                                    getattr(getattr(candidate_file, "state", None), "name", "absent").lower()
                                    if candidate_file is not None else "absent"
                                ),
                                "local_size_present": (
                                    getattr(candidate_file, "local_size", None) is not None
                                    if candidate_file is not None else False
                                ),
                                "remote_size_present": (
                                    getattr(candidate_file, "remote_size", None) is not None
                                    if candidate_file is not None else False
                                ),
                                "complete_local_coverage": coverage,
                                "physical_proof": "proven" if coverage else "missing",
                                "exact_final_file_proof": coverage,
                                "scan_health": "healthy" if latest_local_scan is not None and
                                not bool(getattr(latest_local_scan, "failed", False)) else "unknown",
                                "scan_freshness": "fresh" if latest_local_scan is not None else "unknown",
                                "pending_transition": "retained",
                                "explicit_stop": bool(
                                    getattr(candidate_file, "explicitly_stopped", False)
                                ) if candidate_file is not None else False,
                                "model_diff_present": pending_file_id in diff_file_ids,
                            },
                            poll_correlation=lftp_status_poll_correlation,
                        )
                        if not lifecycle_allowed:
                            self._record_completion_gate_breadcrumb(
                                pending_file_id,
                                "completion_gate_decision",
                                {
                                    "completion_proved": False,
                                    "decision": "deferred",
                                    "reason": "candidate_pair_unselected",
                                },
                                poll_correlation=lftp_status_poll_correlation,
                            )
                        elif pending_file_id not in diff_file_ids:
                            self._record_completion_gate_breadcrumb(
                                pending_file_id,
                                "completion_gate_decision",
                                {
                                    "completion_proved": False,
                                    "decision": "deferred",
                                    "reason": "no_model_diff",
                                },
                                poll_correlation=lftp_status_poll_correlation,
                            )

                for retirement_file_id in retirement_recovery_ids:
                    try:
                        retirement_file = new_model.get_file(retirement_file_id)
                    except ModelError:
                        continue
                    controller._Controller__pending_completion_file_names.add((
                        retirement_file.name, retirement_file.path_pair_id, retirement_file.path_pair_name,
                    ))

                for file_id, count in persist.move_failure_counts.items():
                    if not candidate_lifecycle_allows(file_id):
                        if 0 < count < controller._Controller__MAX_MOVE_FAILURES and \
                                candidate_has_actionable_unrelated_retry(file_id):
                            defer_unrelated_candidate_lifecycle_work(
                                CANDIDATE_UNRELATED_LIFECYCLE_REASON_RETRY,
                            )
                        continue
                    if count <= 0 or count >= controller._Controller__MAX_MOVE_FAILURES:
                        continue
                    try:
                        restart_file = new_model.get_file(file_id)
                    except ModelError:
                        continue
                    controller._Controller__pending_completion_file_names.add((
                        restart_file.name,
                        restart_file.path_pair_id,
                        restart_file.path_pair_name,
                    ))

                def timed_model_diff_application():
                    with _ModelFinalizationBreadcrumbSpan(
                            controller, "diff_application", lftp_status_poll_correlation,
                    ), _ModelUpdateDurationSpan(
                            diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_LIFECYCLE_DIFF_APPLICATION,
                    ):
                        yield from model_diff

                # Apply changes to the new model.
                for diff in timed_model_diff_application():
                    old_file = getattr(diff, "old_file", None)
                    new_file = getattr(diff, "new_file", None)
                    raw_old_state = "unknown"
                    raw_candidate_state = "unknown"
                    floor_disposition = "none"
                    floor_reset = False
                    published_before = None
                    published_before_version = None
                    publication_read_ready = False
                    publication_probe_candidate = (
                        (completion_trace_enabled or completion_transition_warning_enabled)
                        and diff.change == ModelDiff.Change.UPDATED
                        and isinstance(new_file, ModelFile)
                        and new_file.parent is None
                        and new_file.state == ModelFile.State.DEFAULT
                        and (
                            new_file.complete_local_coverage is False
                            or (new_file.name, new_file.path_pair_id, new_file.path_pair_name)
                            in getattr(controller, "_Controller__pending_completion_file_names", set())
                        )
                    )
                    if publication_probe_candidate:
                        raw_old_state = self._completion_gate_state_name(old_file)
                        raw_candidate_state = self._completion_gate_state_name(new_file)
                        try:
                            published_reader = getattr(model, "published_file", None)
                            model_lock = getattr(controller, "_Controller__model_lock", None)
                            if callable(published_reader) and model_lock is not None:
                                with model_lock:
                                    published_before = published_reader(new_file.file_id)
                                    published_before_version = getattr(model, "version", None)
                                publication_read_ready = True
                        except Exception:
                            published_before = None
                            published_before_version = None

                    folder_missing_from_scan = (
                        isinstance(new_file, ModelFile) and new_file.parent is None and new_file.is_dir
                        and new_file.state == ModelFile.State.DEFAULT and new_file.local_size is None
                        and candidate_lifecycle_allows(new_file.file_id)
                        and (new_file.name, new_file.path_pair_id, new_file.path_pair_name)
                        in controller._Controller__pending_completion_file_names
                        and new_file.file_id not in retirement_recovery_ids
                    )
                    staging_directory, folder_absent = (
                        pending_folder_path_evidence(new_file) if folder_missing_from_scan else (False, False)
                    )
                    if (
                        staging_directory and old_file is not None
                        and old_file.state == ModelFile.State.DOWNLOADING
                        and new_file.remote_size is not None and new_file.remote_size == old_file.remote_size
                        and not new_file.explicitly_stopped
                        and not controller._Controller__is_explicitly_stopped(
                            new_file.full_path, new_file.path_pair_id,
                        )
                    ):
                        # Keep the existing completion presentation across a scan miss.
                        # The candidate still has no authoritative local coverage or live speed.
                        new_file.state = ModelFile.State.DOWNLOADING

                    if (
                        diff.change == ModelDiff.Change.UPDATED
                        and old_file is not None
                        and new_file is not None
                    ):
                        if new_file.file_id in terminalized_collision_file_ids:
                            floor_disposition = "invalidated"
                            self._clear_pending_completion_progress_floor(controller, new_file.file_id)
                        else:
                            remember_pending_completion_floor(old_file)
                            floor = controller._Controller__pending_completion_progress_floors.get(
                                new_file.file_id,
                            )
                            if floor is not None:
                                floor_reset = self._pending_completion_floor_reset(new_file)
                                if floor_reset:
                                    floor_disposition = (
                                        "reset_stop" if new_file.explicitly_stopped else "reset_zero"
                                    )
                                    self._record_completion_floor_decision(
                                        new_file.file_id, "reset",
                                        "explicit_stop" if new_file.explicitly_stopped else "zero_local",
                                        True, poll_correlation=lftp_status_poll_correlation,
                                    )
                                    self._clear_pending_completion_progress_floor(controller, new_file.file_id)
                                else:
                                    if new_file.state == ModelFile.State.DEFAULT and new_file.local_size is None:
                                        floor_disposition = "missing_local"
                                        self._record_completion_floor_decision(
                                            new_file.file_id, "refused", "missing_local", True,
                                            poll_correlation=lftp_status_poll_correlation,
                                        )
                                    pending_ids = pending_completion_file_ids()
                                    if floor_disposition == "none":
                                        floor_disposition = (
                                            "applied" if new_file.file_id in pending_ids else "unknown"
                                        )
                                    self._apply_pending_completion_progress_floor(
                                        new_file,
                                        pending_ids,
                                        floor[0],
                                        floor[1],
                                        pending_completion_presentation_file_ids(),
                                        pending_completion_publication_file_ids(),
                                    )
                            elif self._pending_completion_progress_floor_invalidated(
                                    controller, new_file.file_id,
                            ):
                                floor_disposition = "invalidated"
                            else:
                                floor_disposition = "unknown"
                                self._preserve_pending_completion_progress_floor(
                                    old_file,
                                    new_file,
                                    pending_completion_file_ids(),
                                    pending_completion_presentation_file_ids(),
                                    pending_completion_publication_file_ids(),
                                )
                    elif diff.change == ModelDiff.Change.REMOVED and old_file is not None:
                        remember_pending_completion_floor(old_file)
                    elif diff.change == ModelDiff.Change.ADDED and new_file is not None:
                        floor = controller._Controller__pending_completion_progress_floors.get(new_file.file_id)
                        if floor is not None and self._pending_completion_floor_reset(new_file):
                            floor_reset = True
                            floor_disposition = (
                                "reset_stop" if new_file.explicitly_stopped else "reset_zero"
                            )
                            self._record_completion_floor_decision(
                                new_file.file_id, "reset",
                                "explicit_stop" if new_file.explicitly_stopped else "zero_local",
                                True, poll_correlation=lftp_status_poll_correlation,
                            )
                            self._clear_pending_completion_progress_floor(controller, new_file.file_id)
                        elif floor is not None:
                            floor_disposition = (
                                "missing_local" if new_file.state == ModelFile.State.DEFAULT
                                and new_file.local_size is None else "applied"
                            )
                            if floor_disposition == "missing_local":
                                self._record_completion_floor_decision(
                                    new_file.file_id, "refused", "missing_local", True,
                                    poll_correlation=lftp_status_poll_correlation,
                                )
                            self._apply_pending_completion_progress_floor(
                                new_file,
                                pending_completion_file_ids(),
                                floor[0],
                                floor[1],
                                pending_completion_presentation_file_ids(),
                                pending_completion_publication_file_ids(),
                            )

                    if selected_pending_join is not None and isinstance(new_file, ModelFile) and \
                            new_file.file_id == selected_pending_id:
                        selected_pending_join["diff_visited"] = True

                    # A pending completion may arrive as a terminal model diff
                    # before the normal completion block below.  Admit and
                    # reserve that exact root before listeners can observe it;
                    # otherwise its complete candidate would briefly publish as
                    # Downloaded while the staging move is still pending.
                    if diff.change in (ModelDiff.Change.ADDED, ModelDiff.Change.UPDATED) and \
                            isinstance(new_file, ModelFile) and new_file.parent is None and \
                            candidate_lifecycle_allows(new_file.file_id) and \
                            (new_file.name, new_file.path_pair_id, new_file.path_pair_name) in \
                            controller._Controller__pending_completion_file_names and \
                            not new_file.explicitly_stopped and \
                            not new_file.final_move_succeeded and \
                            new_file.file_id not in persist.final_move_succeeded_file_names and \
                            candidate_local_source(new_file.file_id, new_file)[0] != "final":
                        candidate_is_terminal = new_file.state in (
                            ModelFile.State.DOWNLOADED,
                            ModelFile.State.EXTRACTED,
                            ModelFile.State.DELETED,
                        ) or (
                            new_file.state == ModelFile.State.DEFAULT and
                            new_file.complete_local_coverage is True
                        )
                        if candidate_is_terminal:
                            if controller._Controller__is_explicitly_stopped(
                                    new_file.full_path, new_file.path_pair_id,
                            ):
                                pass
                            elif not pending_completion_move_authorized(
                                    new_file.file_id,
                                    trace_pending_decision=completion_trace_enabled,
                            ):
                                record_prepublication_completion_deferred(
                                    new_file, "completion_authority_missing",
                                )
                                continue
                            else:
                                failure_count = persist.move_failure_counts.get(new_file.file_id, 0)
                                retry_due = controller._Controller__move_retry_due.get(new_file.file_id)
                                if failure_count >= controller._Controller__MAX_MOVE_FAILURES or (
                                        retry_due is not None and datetime.now() < retry_due):
                                    record_prepublication_completion_deferred(
                                        new_file, "retry_or_failure_limit",
                                    )
                                    continue
                                reserve_move = getattr(controller, "_reserve_move_attempt", None)
                                release_move = getattr(controller, "_release_move_attempt", None)
                                move_from_staging = getattr(
                                    controller, "_Controller__move_from_staging", None,
                                )
                                if not callable(reserve_move) or not callable(release_move) or \
                                        not callable(move_from_staging):
                                    record_prepublication_completion_deferred(
                                        new_file, "move_boundary_unavailable",
                                    )
                                    continue
                                if not acquire_move(new_file.file_id):
                                    record_prepublication_completion_deferred(
                                        new_file, "move_reservation_unavailable",
                                    )
                                    continue
                                pre_reserved_move_file_ids.add(new_file.file_id)
                                pre_admitted_completion_file_ids.add(new_file.file_id)
                                if selected_pending_join is not None and new_file.file_id == selected_pending_id:
                                    selected_pending_join["pre_admitted"] = True
                                new_file.final_move_pending = True

                    if isinstance(new_file, ModelFile):
                        annotate_folder_move(new_file)
                    if diff.change == ModelDiff.Change.ADDED:
                        assert new_file is not None
                        apply_model_replacement(lambda: model.add_file(
                            new_file, structural_job_identity=structural_identity_for(new_file),
                        ), reservation_file=new_file)
                    elif diff.change == ModelDiff.Change.REMOVED:
                        assert old_file is not None
                        apply_model_replacement(lambda: model.remove_file(old_file.file_id))
                    elif diff.change == ModelDiff.Change.UPDATED:
                        assert new_file is not None
                        try:
                            structural_identity = structural_identity_for(new_file)
                            publication_context = publication_route_floor_context(
                                new_file, "full_diff", structural_identity, floor_disposition,
                            )
                        except Exception:
                            release_pre_reserved_move(new_file)
                            raise
                        apply_model_replacement(lambda: model.update_file(
                            new_file,
                            structural_job_identity=structural_identity,
                            publication_context=publication_context,
                        ), reservation_file=new_file)

                    if publication_probe_candidate and publication_read_ready and \
                            isinstance(new_file, ModelFile):
                        try:
                            published_reader = getattr(model, "published_file", None)
                            model_lock = getattr(controller, "_Controller__model_lock", None)
                            published_after = None
                            published_after_version = None
                            if callable(published_reader) and model_lock is not None:
                                with model_lock:
                                    published_after = published_reader(new_file.file_id)
                                    published_after_version = getattr(model, "version", None)
                            file_id = new_file.file_id
                            if not isinstance(published_after, ModelFile):
                                raise ModelError("Published root is unavailable")
                            pending_entries = getattr(
                                controller, "_Controller__pending_completion_file_names", set(),
                            )
                            pending = (
                                new_file.name,
                                new_file.path_pair_id,
                                new_file.path_pair_name,
                            ) in pending_entries
                            floors = getattr(
                                controller, "_Controller__pending_completion_progress_floors", {},
                            )
                            floor = floors.get(file_id) if isinstance(floors, dict) else None
                            floor_identities = getattr(
                                controller,
                                "_Controller__pending_completion_progress_floor_identities", {},
                            )
                            floor_identity = floor_identities.get(file_id) \
                                if isinstance(floor_identities, dict) else None
                            floor_identity_valid = isinstance(floor_identity, tuple) and \
                                len(floor_identity) == 2 and type(floor_identity[0]) is int and \
                                floor_identity[0] >= 0 and isinstance(floor_identity[1], str) and \
                                bool(floor_identity[1])
                            publications = getattr(
                                controller, "_Controller__pending_completion_publications", {},
                            )
                            publication = publications.get(file_id) \
                                if isinstance(publications, dict) else None
                            publication_identity = getattr(publication, "job_identity", None)
                            publication_valid = isinstance(publication, _PendingCompletionPublication) and \
                                isinstance(publication_identity, tuple) and \
                                len(publication_identity) == 2 and \
                                type(publication_identity[0]) is int and publication_identity[0] >= 0 and \
                                isinstance(publication_identity[1], str) and bool(publication_identity[1]) and \
                                not self._pending_completion_progress_floor_invalidated(
                                    controller, file_id,
                                )
                            floor_overlay_ids = getattr(
                                controller,
                                "_Controller__pending_completion_progress_floor_overlay_ids", set(),
                            )
                            presentation_eligible = pending and (
                                file_id in floor_overlay_ids or publication_valid
                            )

                            overlay = direct_published_overlays.get(file_id) or \
                                direct_prior_overlays.get(file_id) or getattr(publication, "overlay", None)
                            overlay_identity = direct_published_job_identities.get(file_id) or \
                                direct_prior_job_identities.get(file_id) or publication_identity
                            overlay_identity_valid = isinstance(overlay_identity, tuple) and \
                                len(overlay_identity) == 2 and type(overlay_identity[0]) is int and \
                                overlay_identity[0] >= 0 and isinstance(overlay_identity[1], str) and \
                                bool(overlay_identity[1])
                            local_scan_failed = getattr(latest_local_scan, "failed", None) \
                                if latest_local_scan is not None else None
                            remote_scan_failed = getattr(latest_remote_scan, "failed", None) \
                                if latest_remote_scan is not None else None
                            invalidated = self._pending_completion_progress_floor_invalidated(
                                controller, file_id,
                            )
                            publication_decision = {
                                "schema": "completion_gate_publication_decision.v1",
                                "raw_old_state": raw_old_state,
                                "raw_candidate_state": raw_candidate_state,
                                "published_before_state": self._completion_gate_state_name(published_before),
                                "published_after_state": self._completion_gate_state_name(published_after),
                                "published_before_version": published_before_version
                                if type(published_before_version) is int and published_before_version >= 0 else None,
                                "published_after_version": published_after_version
                                if type(published_after_version) is int and published_after_version >= 0 else None,
                                "floor_disposition": floor_disposition,
                                "invalidated": invalidated,
                                "floor_reset": floor_reset,
                                "local_size_known": type(new_file.local_size) is int and new_file.local_size >= 0,
                            }
                            self._record_completion_gate_presentation_transition(
                                old_file,
                                new_file,
                                published_before if isinstance(published_before, ModelFile) else None,
                                published_after,
                                publication_decision,
                                {
                                    "pending_member": pending,
                                    "floor_present": floor is not None,
                                    "floor_identity_present": floor_identity_valid,
                                    "publication_valid": publication_valid,
                                    "presentation_eligible": presentation_eligible,
                                    "overlay_present": isinstance(overlay, ActiveProgressOverlay),
                                    "overlay_job_identity_present": overlay_identity_valid,
                                    "status_snapshot_fresh": lftp_status_snapshot_fresh,
                                    "status_healthy": lftp_status_poll_healthy,
                                    "local_scan_present": latest_local_scan is not None,
                                    "remote_scan_present": latest_remote_scan is not None,
                                    "local_scan_healthy": not local_scan_failed
                                    if type(local_scan_failed) is bool else None,
                                    "remote_scan_healthy": not remote_scan_failed
                                    if type(remote_scan_failed) is bool else None,
                                    "local_scan_final_relevant": local_scan_final_relevant,
                                    "remote_scan_final_relevant": remote_scan_final_relevant,
                                    "joint_reconciliation_final": joint_reconciliation_final,
                                    "complete_local_coverage": new_file.complete_local_coverage,
                                    "transferred_positive": type(new_file.transferred_size) is int and
                                    new_file.transferred_size > 0,
                                    "explicit_stop": new_file.explicitly_stopped,
                                },
                                poll_correlation=lftp_status_poll_correlation,
                            )
                        except Exception:
                            # Diagnostic extraction must never affect model publication.
                            pass

                    if (
                        diff.change == ModelDiff.Change.REMOVED
                        and old_file is not None
                        and latest_local_scan is not None
                        and old_file.file_id in pending_completion_file_ids()
                    ):
                        discard_pending_completion_file(old_file.file_id)

                    completion_proved = False
                    completion_reason = "not_pending"
                    completion_candidate = new_file is not None and \
                        new_file.file_id in pending_completion_file_ids() and \
                        (old_file is not None or new_file.file_id in pre_admitted_completion_file_ids)
                    try:
                        explicitly_stopped = completion_candidate and \
                            controller._Controller__is_explicitly_stopped(
                                new_file.full_path,
                                new_file.path_pair_id,
                            )
                    except Exception:
                        if new_file is not None:
                            release_pre_reserved_move(new_file)
                        raise
                    if completion_candidate and explicitly_stopped:
                        release_pre_reserved_move(new_file)
                        discard_pending_completion_file(new_file.file_id)
                        completion_reason = "explicitly_stopped"
                    elif completion_candidate and new_file.file_id in pre_admitted_completion_file_ids:
                        completion_proved = True
                        completion_reason = (
                            "terminal_state" if new_file.state in (
                                ModelFile.State.DOWNLOADED,
                                ModelFile.State.EXTRACTED,
                                ModelFile.State.DELETED,
                            ) else "complete_local_coverage"
                        )
                    elif completion_candidate:
                        if folder_missing_from_scan and not folder_absent:
                            completion_reason = "folder_local_evidence_pending"
                        elif new_file.state == ModelFile.State.DEFAULT and new_file.local_size is None and \
                                new_file.file_id not in retirement_recovery_ids:
                            discard_pending_completion_file(new_file.file_id)
                            completion_reason = "discarded_missing_local"
                        if new_file.state in (
                            ModelFile.State.DOWNLOADED,
                            ModelFile.State.EXTRACTED,
                            ModelFile.State.DELETED,
                        ):
                            completion_proved = True
                            completion_reason = "terminal_state"
                        elif (
                            old_file.remote_size is not None
                            and new_file.local_size is not None
                            and new_file.local_size >= old_file.remote_size
                            and pending_completion_move_authorized(new_file.file_id)
                        ):
                            completion_proved = True
                            completion_reason = "complete_local_coverage"
                        elif completion_reason == "not_pending":
                            completion_reason = "completion_evidence_missing"

                        if completion_proved and new_file.file_id not in pre_admitted_completion_file_ids and \
                                not pending_completion_move_authorized(new_file.file_id):
                            completion_proved = False
                            completion_reason = "completion_authority_missing"

                    if completion_trace_enabled and new_file is not None and \
                            new_file.file_id in pending_candidate_file_ids:
                        self._record_completion_gate_breadcrumb(
                            new_file.file_id,
                            "completion_gate_decision",
                            {
                                "completion_proved": completion_proved,
                                "decision": "attempt_eligible" if completion_proved else "deferred",
                                "reason": completion_reason,
                                "physical_proof": "proven" if completion_proved else "missing",
                                "exact_final_file_proof": completion_proved,
                                "pending_transition": (
                                    "cleared" if completion_proved or explicitly_stopped else "retained"
                                ),
                                "explicit_stop": explicitly_stopped,
                                "terminal_outcome": (
                                    "downloaded" if completion_proved else
                                    "stopped" if explicitly_stopped else "deferred"
                                ),
                            },
                            poll_correlation=lftp_status_poll_correlation,
                        )

                    if completion_proved and new_file is not None:
                        try:
                            failure_count = persist.move_failure_counts.get(new_file.file_id, 0)
                            retry_due = controller._Controller__move_retry_due.get(new_file.file_id)
                            retry_blocked = new_file.file_id not in retirement_recovery_ids and (
                                failure_count >= controller._Controller__MAX_MOVE_FAILURES or (
                                    retry_due is not None and datetime.now() < retry_due
                                )
                            )
                        except Exception:
                            release_pre_reserved_move(new_file)
                            raise
                        if retry_blocked:
                            release_pre_reserved_move(new_file)
                            if completion_trace_enabled:
                                self._record_completion_gate_breadcrumb(
                                    new_file.file_id, "completion_gate_move_deferred",
                                    {
                                        "reason": "retry_or_failure_limit",
                                        "failure_limit_reached": failure_count >= controller._Controller__MAX_MOVE_FAILURES,
                                        "retry_waiting": retry_due is not None and datetime.now() < retry_due,
                                    },
                                    poll_correlation=lftp_status_poll_correlation,
                                )
                            continue
                        move_result = run_reserved_automatic_move(
                            new_file, trace_completion_gate=completion_trace_enabled,
                        )
                        if move_result is None:
                            continue
                        try:
                            attempted_move_file_ids.add(new_file.file_id)
                            if move_result in (
                                controller.MoveFromStagingResult.FAILED,
                                controller.MoveFromStagingResult.CONFLICT,
                                controller.MoveFromStagingResult.DEFERRED,
                            ):
                                keep_completion_pending_after_failed_staging_move(
                                    new_file,
                                    move_result in (
                                        controller.MoveFromStagingResult.FAILED,
                                        controller.MoveFromStagingResult.CONFLICT,
                                    ),
                                )
                            else:
                                publish_completed_download(
                                    new_file,
                                    move_result == controller.MoveFromStagingResult.COMPLETED or
                                    new_file.file_id in persist.final_move_succeeded_file_names,
                                    move_result == controller.MoveFromStagingResult.COMPLETED,
                                )
                        finally:
                            finish_reserved_automatic_move(new_file, move_result)

                    # Detect if a file was just downloaded through a direct state transition.
                    # Pending-completion files are handled above so disappearance does not
                    # immediately count as a completed download.
                    downloaded = False
                    if (
                        new_file is not None
                        and not completion_proved
                        and new_file.file_id not in pending_completion_file_ids()
                    ):
                        if (
                            diff.change == ModelDiff.Change.ADDED
                            and new_file.state == ModelFile.State.DOWNLOADED
                            and new_file.file_id not in persist.downloaded_file_names
                        ):
                            downloaded = True
                        elif (
                            diff.change == ModelDiff.Change.UPDATED
                            and new_file.state == ModelFile.State.DOWNLOADED
                            and old_file is not None
                            and old_file.state != ModelFile.State.DOWNLOADED
                        ):
                            downloaded = True
                    if downloaded:
                        assert new_file is not None
                        # Stop is a cancellation boundary for the entire
                        # update.  A pending identity may already have been
                        # discarded above, but that must not let the ordinary
                        # DOWNLOADED diff path resurrect an automatic move.
                        if controller._Controller__is_explicitly_stopped(
                                new_file.full_path, new_file.path_pair_id,
                        ):
                            continue
                        move_result = run_reserved_automatic_move(new_file)
                        if move_result is None:
                            continue
                        try:
                            attempted_move_file_ids.add(new_file.file_id)
                            if move_result in (
                                controller.MoveFromStagingResult.FAILED,
                                controller.MoveFromStagingResult.CONFLICT,
                                controller.MoveFromStagingResult.DEFERRED,
                            ):
                                keep_completion_pending_after_failed_staging_move(
                                    new_file,
                                    move_result in (
                                        controller.MoveFromStagingResult.FAILED,
                                        controller.MoveFromStagingResult.CONFLICT,
                                    ),
                                )
                            else:
                                publish_completed_download(
                                    new_file,
                                    move_result == controller.MoveFromStagingResult.COMPLETED or
                                    new_file.file_id in persist.final_move_succeeded_file_names,
                                    move_result == controller.MoveFromStagingResult.COMPLETED,
                                )
                        finally:
                            finish_reserved_automatic_move(new_file, move_result)

                # A pending file often has no subsequent model diff. Drive its
                # initial attempt and retry budget from the durable pending
                # identity instead of relying on incidental scan changes.
                for file_name, path_pair_id, _ in list(controller._Controller__pending_completion_file_names):
                    file_id = ModelFile.build_file_id(file_name, path_pair_id)
                    if selected_pending_join is not None and file_id == selected_pending_id:
                        selected_pending_join["candidate_visited"] = True
                        selected_pending_join["pre_admitted"] = bool(selected_pending_join["pre_admitted"]) or \
                            file_id in pre_admitted_completion_file_ids
                    if file_id in prepublication_deferred_file_ids:
                        selected_pending_event(file_id, "candidate", "skipped", "prepublication_deferred", "candidate_scope")
                        continue
                    if not candidate_lifecycle_allows(file_id):
                        failure_count = persist.move_failure_counts.get(file_id, 0)
                        # A pending LFTP completion is authoritative work in
                        # its own right. A selected-pair candidate may not
                        # mutate an unrelated root, but it must request the
                        # ordinary global lifecycle even before a first move
                        # failure has created retry state.
                        authority_available = pending_completion_move_authorized(
                            file_id, trace_pending_decision=True,
                        )
                        if authority_available or (
                                (failure_count > 0 or
                                 file_id in controller._Controller__deferred_move_file_ids) and
                                 candidate_has_actionable_unrelated_retry(file_id)
                        ):
                            if authority_available:
                                record_pending_completion_move_decision(
                                    file_id, "candidate", "deferred",
                                    "candidate_pair_unselected", "candidate_scope",
                                )
                            defer_unrelated_candidate_lifecycle_work(
                                CANDIDATE_UNRELATED_LIFECYCLE_REASON_PENDING_COMPLETION,
                            )
                        continue
                    if file_id in attempted_move_file_ids:
                        record_pending_completion_move_decision(
                            file_id, "candidate", "skipped", "already_attempted",
                            "candidate_scope",
                        )
                        continue
                    failure_count = persist.move_failure_counts.get(file_id, 0)
                    if failure_count >= controller._Controller__MAX_MOVE_FAILURES and file_id not in retirement_recovery_ids:
                        record_pending_completion_move_decision(
                            file_id, "candidate", "skipped", "retry_limit_reached",
                            "candidate_scope",
                        )
                        continue
                    retry_due = controller._Controller__move_retry_due.get(file_id)
                    if retry_due is not None and datetime.now() < retry_due and file_id not in retirement_recovery_ids:
                        record_pending_completion_move_decision(
                            file_id, "candidate", "skipped", "retry_not_due",
                            "candidate_scope",
                        )
                        continue
                    try:
                        pending_file = new_model.get_file(file_id)
                    except ModelError:
                        record_pending_completion_move_decision(
                            file_id, "candidate", "skipped", "model_missing", "model_lookup",
                        )
                        continue
                    # A stop is an explicit cancellation boundary, including
                    # for a completion whose first move was deferred until a
                    # quiet no-diff model build.
                    if controller._Controller__is_explicitly_stopped(
                            pending_file.full_path, pending_file.path_pair_id,
                    ):
                        discard_pending_completion_file(file_id)
                        record_pending_completion_move_decision(
                            file_id, "candidate", "cancelled", "explicit_stop", "explicit_stop",
                        )
                        continue
                    # Durable retry state alone must not re-authorize a move:
                    # the current effective local tree can have gained an
                    # active-only branch or collision since the last attempt.
                    # Leave pending/retry state intact until coverage is
                    # proven again.
                    if file_id not in pre_admitted_completion_file_ids and \
                            not pending_completion_move_authorized(file_id, trace_pending_decision=True):
                        continue
                    move_result = run_reserved_automatic_move(
                        pending_file, trace_pending_decision=True,
                    )
                    if move_result is None:
                        continue
                    try:
                        if move_result in (
                            controller.MoveFromStagingResult.COMPLETED,
                            controller.MoveFromStagingResult.ALREADY_COMPLETED,
                        ):
                            publish_completed_download(
                                pending_file,
                                move_result == controller.MoveFromStagingResult.COMPLETED or
                                pending_file.file_id in persist.final_move_succeeded_file_names,
                                move_result == controller.MoveFromStagingResult.COMPLETED,
                            )
                        elif move_result == controller.MoveFromStagingResult.NO_MOVE_APPLICABLE:
                            # A terminal same-path completion has no staging
                            # source left to resume. Retain bindings on deferred
                            # or failed moves, but never let this terminal case
                            # authorize a future unrelated partial.
                            persist.resume_source_identities.pop(pending_file.file_id, None)
                            publish_completed_download(pending_file, False)
                        elif move_result in (
                            controller.MoveFromStagingResult.FAILED,
                            controller.MoveFromStagingResult.CONFLICT,
                        ):
                            keep_completion_pending_after_failed_staging_move(pending_file, True)
                        else:
                            keep_completion_pending_after_failed_staging_move(pending_file, False)
                    finally:
                        finish_reserved_automatic_move(pending_file, move_result)

                for diff in model_diff:
                    new_file = getattr(diff, "new_file", None)
                    if (
                        diff.change in (ModelDiff.Change.ADDED, ModelDiff.Change.UPDATED)
                        and new_file is not None
                        and controller._Controller__should_auto_purge_local_file(new_file)
                    ):
                        if new_file.path_pair_id in remote_auto_purge_path_pair_ids:
                            auto_purge_candidate_ids.add(new_file.file_id)
                        else:
                            controller._Controller__pending_auto_purge_file_ids.add(new_file.file_id)

                # Prune the extracted files list of any files that were deleted locally.
                # This prevents these files from going to EXTRACTED state if they are re-downloaded.
                remove_extracted_file_names: set[str] = set()
                # Marker cleanup is a property of the candidate that was
                # just reconciled, not of the root collection captured when
                # this tick began.  This is material for a pair candidate
                # whose selected root was removed.
                existing_file_ids = new_model.get_file_ids()
                if reconciliation_healthy:
                    for extracted_file_name in persist.extracted_file_names:
                        if extracted_file_name in existing_file_ids:
                            file = new_model.get_file(extracted_file_name)
                            if file.state == ModelFile.State.DELETED:
                                remove_extracted_file_names.add(extracted_file_name)
                if remove_extracted_file_names:
                    controller.logger.info("Removing from extracted list: {}".format(remove_extracted_file_names))
                    persist.extracted_file_names.difference_update(remove_extracted_file_names)
                    if controller._Controller__is_target_archive_trace_enabled():
                        for extracted_file_name in remove_extracted_file_names:
                            if controller._Controller__target_archive_trace_selector_matches_file(
                                extracted_file_name,
                                extracted_file_name,
                            ):
                                controller._Controller__trace_target_archive_event("extracted_marker_removed", {
                                    "file_name": extracted_file_name,
                                    "file_id": ModelFile.build_file_id(extracted_file_name, None),
                                })
                    model_builder.set_extracted_files(persist.extracted_file_names)

                active_model_names = set(new_model.get_file_names())
                active_model_ids = set(new_model.get_file_ids())
                if reconciliation_healthy:
                    enabled_path_pair_ids = set(
                        getattr(controller, "_Controller__path_pairs_by_id", {}).keys()
                    )
                    if bool(getattr(latest_remote_scan, "is_progress", False)):
                        enabled_path_pair_ids &= set(
                            getattr(latest_remote_scan, "completed_path_pair_ids", set())
                        )
                    if bool(getattr(latest_local_scan, "is_progress", False)):
                        enabled_path_pair_ids &= set(
                            getattr(latest_local_scan, "completed_path_pair_ids", set())
                        )
                    pending_ids = pending_completion_file_ids()
                    lifecycle_marker_ids = set(persist.downloaded_file_names)
                    lifecycle_marker_ids.update(getattr(persist, "downloaded_timestamps", {}))
                    lifecycle_marker_ids.update(persist.final_move_succeeded_file_names)
                    lifecycle_active_model_ids = active_model_ids
                    if self._has_unmatched_canonical_marker(
                            lifecycle_marker_ids,
                            active_model_ids,
                            pending_ids,
                            enabled_path_pair_ids,
                    ):
                        lifecycle_active_model_ids = active_model_ids.union(
                            self._rendered_descendant_file_ids(new_model)
                        )
                    with _ModelFinalizationBreadcrumbSpan(
                            controller, "marker_reconciliation", lftp_status_poll_correlation,
                    ), _ModelUpdateDurationSpan(
                            diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_MARKER_RECONCILIATION,
                    ):
                        stale_move_failure_ids = {
                            file_id for file_id in persist.move_failure_counts
                            if file_id in self._safe_stale_marker_ids(
                                set(persist.move_failure_counts),
                                active_model_ids,
                                active_model_names,
                                pending_ids,
                                enabled_path_pair_ids,
                            )
                        }
                    if stale_move_failure_ids:
                        for file_id in stale_move_failure_ids:
                            persist.move_failure_counts.pop(file_id, None)
                            controller._Controller__move_retry_rebuild_gate.reset(file_id)
                            controller._Controller__move_retry_due.pop(file_id, None)
                            controller._Controller__deferred_move_file_ids.discard(file_id)
                        model_builder.set_move_failed_files({
                            file_id for file_id, failures in persist.move_failure_counts.items()
                            if failures >= controller._Controller__MAX_MOVE_FAILURES
                        })
                    with _ModelFinalizationBreadcrumbSpan(
                            controller, "marker_reconciliation", lftp_status_poll_correlation,
                    ), _ModelUpdateDurationSpan(
                            diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_MARKER_RECONCILIATION,
                    ):
                        remove_downloaded_file_names = self._safe_stale_marker_ids(
                            set(persist.downloaded_file_names),
                            lifecycle_active_model_ids,
                            active_model_names,
                            pending_ids,
                            enabled_path_pair_ids,
                        )
                    if remove_downloaded_file_names:
                        controller.logger.info("Removing from downloaded list: {}".format(remove_downloaded_file_names))
                        persist.downloaded_file_names.difference_update(remove_downloaded_file_names)
                        downloaded_timestamps = getattr(persist, "downloaded_timestamps", {})
                        for file_id in remove_downloaded_file_names:
                            downloaded_timestamps.pop(file_id, None)
                        persist.final_move_succeeded_file_names.difference_update(remove_downloaded_file_names)
                        controller._sync_final_move_succeeded_files_to_model()
                        if controller._Controller__is_target_archive_trace_enabled():
                            for downloaded_file_name in remove_downloaded_file_names:
                                if controller._Controller__target_archive_trace_selector_matches_file(
                                    downloaded_file_name,
                                    downloaded_file_name,
                                ):
                                    controller._Controller__trace_target_archive_event("downloaded_marker_removed", {
                                        "file_name": downloaded_file_name,
                                        "file_id": ModelFile.build_file_id(downloaded_file_name, None),
                                    })
                        model_builder.set_downloaded_files(persist.downloaded_file_names)
                        model_builder.set_downloaded_timestamps({
                            file_id: timestamp
                            for file_id, timestamp in downloaded_timestamps.items()
                            if self._normalize_scoped_persist_key(file_id, enabled_path_pair_ids) == file_id
                        })

                    downloaded_timestamps = getattr(persist, "downloaded_timestamps", {})
                    with _ModelFinalizationBreadcrumbSpan(
                            controller, "marker_reconciliation", lftp_status_poll_correlation,
                    ), _ModelUpdateDurationSpan(
                            diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_MARKER_RECONCILIATION,
                    ):
                        stale_downloaded_timestamp_ids = self._safe_stale_marker_ids(
                            set(downloaded_timestamps),
                            lifecycle_active_model_ids,
                            active_model_names,
                            pending_ids,
                            enabled_path_pair_ids,
                        )
                    if stale_downloaded_timestamp_ids:
                        for file_id in stale_downloaded_timestamp_ids:
                            downloaded_timestamps.pop(file_id, None)
                        model_builder.set_downloaded_timestamps({
                            file_id: timestamp
                            for file_id, timestamp in downloaded_timestamps.items()
                            if self._normalize_scoped_persist_key(file_id, enabled_path_pair_ids) == file_id
                        })

                    with _ModelFinalizationBreadcrumbSpan(
                            controller, "marker_reconciliation", lftp_status_poll_correlation,
                    ), _ModelUpdateDurationSpan(
                            diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_MARKER_RECONCILIATION,
                    ):
                        stale_extracted_file_names = self._safe_stale_marker_ids(
                            set(persist.extracted_file_names),
                            active_model_ids,
                            active_model_names,
                            pending_ids,
                            enabled_path_pair_ids,
                        )
                    if stale_extracted_file_names:
                        controller.logger.info(
                            "Removing stale extracted markers: %s",
                            stale_extracted_file_names,
                        )
                        persist.extracted_file_names.difference_update(stale_extracted_file_names)
                        model_builder.set_extracted_files(persist.extracted_file_names)

                    with _ModelFinalizationBreadcrumbSpan(
                            controller, "marker_reconciliation", lftp_status_poll_correlation,
                    ), _ModelUpdateDurationSpan(
                            diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_MARKER_RECONCILIATION,
                    ):
                        stale_final_move_succeeded_file_names = self._safe_stale_marker_ids(
                            set(persist.final_move_succeeded_file_names),
                            lifecycle_active_model_ids,
                            active_model_names,
                            pending_ids,
                            enabled_path_pair_ids,
                        )
                    if stale_final_move_succeeded_file_names:
                        controller.logger.info(
                            "Removing stale final-move markers: %s",
                            stale_final_move_succeeded_file_names,
                        )
                        persist.final_move_succeeded_file_names.difference_update(
                            stale_final_move_succeeded_file_names
                        )
                        controller._sync_final_move_succeeded_files_to_model()

            # The shared lifecycle has now applied its selected-root diff.
            # Markers can be added while resolving completion, so sample this
            # candidate at the publication boundary rather than at build
            # start; otherwise a final-move subject has no trace identity.
            lifecycle_join_enabled = _controller_breadcrumb_effectively_enabled(
                controller, "lifecycle.persist", "info",
            )
            lifecycle_join_kwargs: dict[str, object] = {}
            if lifecycle_join_enabled:
                try:
                    local_accumulator = getattr(controller, "_Controller__progressive_local_scan_state", None)
                    authority_tokens = getattr(controller, "_Controller__scan_authority_tokens", {})
                    local_pair_authority_tokens = authority_tokens.get("local") \
                        if isinstance(authority_tokens, dict) else None
                    local_process = getattr(controller, "_Controller__local_scan_process", None)
                    lifecycle_join_kwargs = {
                        "local_scan_snapshot": lifecycle_local_snapshot,
                        "local_scan_authority": lifecycle_local_authority,
                        "local_pair_authority_tokens": local_pair_authority_tokens,
                        "local_completed_pair_ids": lifecycle_local_completed,
                        "local_incomplete_pair_ids": lifecycle_local_incomplete,
                        "local_process_session": _current_scan_session_token(controller, "local"),
                        "local_accumulator_session": getattr(local_accumulator, "session_token", None),
                        "local_process_generation": getattr(local_process, "generation", None),
                        "pre_poll_file_ids": pre_poll_active_lftp_file_ids,
                        "current_process_final_publication_file_ids": getattr(
                            controller, "_Controller__current_process_final_publication_file_ids", None,
                        ),
                    }
                except Exception:
                    lifecycle_join_kwargs = {}
            candidate_recorder = getattr(model_builder, "record_lifecycle_candidate_publication", None)
            if full_build_triggered and private_target:
                try:
                    _private_status_join(controller, private_target, "model_candidate", {
                        "poll": lftp_status_poll_correlation,
                        "epoch": getattr(controller, "_Controller__progress_publication_epoch", None),
                        "build_kind": lifecycle_publication_build_kind,
                        "candidate": _private_status_join_model(new_model, private_target),
                        "live": _private_status_join_model(controller._Controller__model, private_target),
                    })
                except Exception:
                    _private_status_join_incomplete(controller, private_target, "model_candidate")
            if full_build_triggered and callable(candidate_recorder):
                try:
                    recorded_ids = candidate_recorder(
                        new_model, lifecycle_publication_build_kind,
                        live=controller._Controller__model,
                        **lifecycle_join_kwargs,
                    )
                    if isinstance(recorded_ids, set) and all(isinstance(file_id, str) for file_id in recorded_ids):
                        lifecycle_publication_subject_ids = recorded_ids
                except Exception:
                    controller.logger.debug("Ignoring lifecycle candidate breadcrumb failure", exc_info=True)
            # Commit candidate authority before later external queues/status
            # work, so an unrelated post-lifecycle failure cannot strand the
            # only authoritative final scan in a temporary candidate.
            if authoritative_pair_build is not None:
                try:
                    with _CandidateLifecycleFallback(
                            model_builder, authoritative_pair_build, pair_fallback_committer,
                            record_candidate_lifecycle_fallback,
                    ), _ModelUpdateTimedModelLock(
                            controller._Controller__model_lock, diagnostics,
                            controller, lftp_status_poll_correlation,
                    ), _ModelFinalizationBreadcrumbSpan(
                            controller, "pair_adoption", lftp_status_poll_correlation,
                    ), _ModelUpdateDurationSpan(
                            diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_PAIR_ADOPTION,
                    ):
                        clear_overlays_for_replacement()
                        controller._Controller__model.set_tree_file_count(new_model.tree_file_count)
                        pair_adopter(
                            controller._Controller__model,
                            authoritative_pair_build,
                            applied_builder_invalidation_tokens,
                        )
                        synchronize_applied_model_overlay_generation()
                        authoritative_pair_delta_applied = True
                        progressive_source_buckets_adopted = True
                        refresh_identities = getattr(
                            controller, "_refresh_model_file_command_identities_locked", None
                        )
                        if callable(refresh_identities):
                            with _ModelUpdateDurationSpan(
                                    diagnostics,
                                    DURATION_MODEL_UPDATE_FINALIZATION_COMMAND_IDENTITY_REFRESH,
                            ):
                                refresh_identities()
                except Exception:
                    retire_deferred_rejected_overlay()
                    raise
                if unrelated_candidate_lifecycle_work_deferred:
                    # This is deliberately after scoped adoption: otherwise
                    # the staged-token cleanup would consume the deferred
                    # unrelated-work rebuild together with the selected pair.
                    reason = next(iter(unrelated_candidate_lifecycle_deferred_reasons)) \
                        if len(unrelated_candidate_lifecycle_deferred_reasons) == 1 \
                        else CANDIDATE_UNRELATED_LIFECYCLE_REASON_MULTIPLE
                    record_candidate_attribution(
                        COUNTER_UNRELATED_CANDIDATE_LIFECYCLE_DEFERRED,
                        "unrelated_candidate_lifecycle_deferred",
                        reason,
                        staged_pair_count=1,
                    )
                    model_builder.request_rebuild()

        if remote_auto_purge_reconciliation_healthy and controller._Controller__pending_auto_purge_file_ids:
            pending_auto_purge_candidates: set[str] = set()
            for file_id in list(controller._Controller__pending_auto_purge_file_ids):
                try:
                    file = model.get_file(file_id)
                except ModelError:
                    controller._Controller__pending_auto_purge_file_ids.discard(file_id)
                    continue
                if file.path_pair_id not in remote_auto_purge_path_pair_ids:
                    continue
                if controller._Controller__should_auto_purge_local_file(file):
                    pending_auto_purge_candidates.add(file_id)
                else:
                    controller._Controller__pending_auto_purge_file_ids.discard(file_id)
            auto_purge_candidate_ids.update(pending_auto_purge_candidates)
            controller._Controller__pending_auto_purge_file_ids.difference_update(auto_purge_candidate_ids)

        for file_id in auto_purge_candidate_ids:
            file = model.get_file(file_id)
            controller._Controller__queue_delete_local_process(
                file,
                lambda path_pair_id=file.path_pair_id: (
                    force_scan_with_caller(controller._Controller__local_scan_process, caller="auto_purge")
                    if path_pair_id is None
                    else force_scan_with_caller(controller._Controller__local_scan_process, path_pair_id, caller="auto_purge")
                ),
            )

        # Update the controller status.
        if latest_remote_scan is not None:
            remote_scan_failed = bool(getattr(latest_remote_scan, "failed", False))
            controller._Controller__context.status.controller.latest_remote_scan_time = latest_remote_scan.timestamp
            controller._Controller__context.status.controller.latest_remote_scan_failed = remote_scan_failed
            controller._Controller__context.status.controller.latest_remote_scan_error = latest_remote_scan.error_message
        if latest_local_scan is not None:
            controller._Controller__context.status.controller.latest_local_scan_time = latest_local_scan.timestamp
        if global_full_build_triggered and not returned_committed:
            try:
                with _ModelUpdateTimedModelLock(
                        controller._Controller__model_lock, diagnostics,
                        controller, lftp_status_poll_correlation,
                ), _ModelFinalizationBreadcrumbSpan(
                        controller, "full_adoption", lftp_status_poll_correlation,
                ), _ModelUpdateDurationSpan(
                        diagnostics, DURATION_MODEL_UPDATE_FINALIZATION_FULL_ADOPTION,
                ):
                    clear_overlays_for_replacement()
                    controller._Controller__model.set_tree_file_count(new_model.tree_file_count)
                    model_builder.adopt_applied_model(
                        new_model,
                        controller._Controller__model,
                        applied_builder_invalidation_tokens,
                    )
                    synchronize_applied_model_overlay_generation()
                    self.__complete_publication_retry()
                    refresh_identities = getattr(
                        controller, "_refresh_model_file_command_identities_locked", None
                    )
                    if callable(refresh_identities):
                        with _ModelUpdateDurationSpan(
                                diagnostics,
                                DURATION_MODEL_UPDATE_FINALIZATION_COMMAND_IDENTITY_REFRESH,
                        ):
                            refresh_identities()
            except Exception:
                retire_deferred_rejected_overlay()
                raise
        if render_state == "ready" and global_full_build_triggered:
            lane.finish(returned_committed)
        if metadata_due:
            remaining = model_builder.pending_invalidation_token_ids()
            if remaining.isdisjoint(metadata_due):
                lane.deferred_scan_metadata = ()
        # Capture direct-overlay lineage only after the authoritative model
        # adoption/replacement boundary above. A fresh scan may retire the
        # status row and replace the base after direct publication; recording
        # the earlier overlay snapshot would hide that causal regression.
        if _controller_breadcrumb_effectively_enabled(controller, "model.progress", "debug"):
            final_overlays: dict[str, ActiveProgressOverlay] = {}
            final_base_counters: dict[str, tuple[object, object]] = {}
            with controller._Controller__model_lock:
                try:
                    snapshot = controller._Controller__model.active_progress_overlays_snapshot()
                    if isinstance(snapshot, dict):
                        final_overlays = snapshot
                except AttributeError:
                    final_overlays = {}
                if direct_target_file_id is not None:
                    try:
                        final_file = controller._Controller__model.get_file(direct_target_file_id)
                        final_base_counters[direct_target_file_id] = (
                            getattr(final_file, "transferred_size", None),
                            getattr(final_file, "download_progress", None),
                        )
                    except (AttributeError, ModelError):
                        pass
            comparison_target_file_id = direct_published_target_file_id \
                if direct_published_target_file_id is not None else direct_target_file_id
            comparison_prior_overlays = direct_published_overlays \
                if direct_published_target_file_id is not None else direct_prior_overlays
            comparison_job_identities = direct_published_job_identities \
                if direct_published_target_file_id is not None else direct_job_identities
            target_overlay_before = (
                comparison_prior_overlays.get(comparison_target_file_id)
                if comparison_target_file_id is not None else None
            )
            target_overlay_after = (
                final_overlays.get(comparison_target_file_id)
                if comparison_target_file_id is not None else None
            )
            prior_base = direct_prior_base_counters.get(comparison_target_file_id, (None, None))
            final_base = final_base_counters.get(comparison_target_file_id, (None, None))
            prior_source = (
                "overlay" if target_overlay_before is not None else
                "base" if comparison_target_file_id in direct_prior_base_counters else "unknown"
            )
            new_source = (
                "overlay" if target_overlay_after is not None else
                "base" if comparison_target_file_id in final_base_counters else "unknown"
            )
            prior_counter = getattr(target_overlay_before, "transferred_size", prior_base[0])
            new_counter = getattr(target_overlay_after, "transferred_size", final_base[0])
            prior_percent = getattr(target_overlay_before, "download_progress", prior_base[1])
            new_percent = getattr(target_overlay_after, "download_progress", final_base[1])
            if type(prior_counter) is int and type(new_counter) is int:
                monotonic_relation = (
                    "advance" if new_counter > prior_counter else
                    "regress" if new_counter < prior_counter else "same"
                )
            elif target_overlay_before is None and target_overlay_after is not None:
                monotonic_relation = "advance"
            else:
                monotonic_relation = "unknown"
            job_match = None
            epoch_match = None
            if comparison_target_file_id is not None:
                if overlay_admission_outcome == "job_identity":
                    job_match = False
                elif overlay_admission_outcome == "accepted" and comparison_target_file_id in comparison_job_identities:
                    job_match = True
                if overlay_admission_outcome == "lifecycle_epoch":
                    epoch_match = False
                elif overlay_admission_outcome == "accepted" and comparison_target_file_id in comparison_job_identities:
                    epoch_match = True
            direct_relation_details = {
                "target_correlation": (
                    "model-target:{}".format(opaque_trace_correlation(comparison_target_file_id))
                    if comparison_target_file_id is not None else None
                ),
                "prior_source": prior_source,
                "new_source": new_source,
                "destination": new_source,
                "prior_counter_bucket": _progress_counter_bucket(prior_counter),
                "new_counter_bucket": _progress_counter_bucket(new_counter),
                "prior_percent_bucket": _progress_counter_bucket(prior_percent),
                "new_percent_bucket": _progress_counter_bucket(new_percent),
                "monotonic_relation": monotonic_relation,
                "job_match": job_match,
                "epoch_match": epoch_match,
            }
            _record_progress_lineage(
                controller, lftp_status_poll_correlation, "direct_root_counter_publish",
                {
                    "outcome": overlay_admission_outcome,
                    "active_scan_equivalence": "model_owned",
                    **direct_relation_details,
                    **direct_publish_timing,
                },
            )
        if selected_pending_join is not None and selected_pending_id is not None:
            try:
                selected_pending_join["pending_after"] = any(
                    ModelFile.build_file_id(name, pair) == selected_pending_id
                    for name, pair, _ in controller._Controller__pending_completion_file_names)
                selected_pending_join["move_reserved"] = selected_pending_id in getattr(
                    controller, "_Controller__move_attempt_reservations", set())
                _private_pending_join_emit(controller, selected_pending_id, "pending_outcome", selected_pending_join)
            except Exception:
                _private_status_join_incomplete(controller, selected_pending_id, "terminal_pending_outcome")
        terminal_selected = _private_terminal_target()
        if terminal_selected is not None and private_effective_join is not None:
            try:
                target, pair, path = terminal_selected
                parts = path.split("/")
                after_view = _private_effective_live(
                    controller, ModelFile.build_file_id(parts[0], pair), parts[1:],
                )
                _private_terminal_emit(controller, target, "effective_after", {
                    "join": private_effective_join, "after": after_view,
                })
            except Exception:
                _private_status_join_incomplete(controller, terminal_selected[0], "terminal_effective_after")
        if terminal_selected is not None:
            terminal_target, terminal_pair, _terminal_name = terminal_selected
            try:
                from web.serialize.serialize_model import SerializeModel
                published = controller._Controller__model.published_file(terminal_target)
                state = getattr(published, "state", None)
                serialized_state = SerializeModel._SerializeModel__VALUES_FILE_STATE.get(state) if state is not None else None
                pending = controller._Controller__pending_completion_file_names
                reservations = getattr(controller, "_Controller__move_attempt_reservations", set())
                _private_terminal_emit(controller, terminal_target, "publication", {
                    "build_kind": lifecycle_publication_build_kind,
                    "full": full_build_triggered, "pair_adopted": authoritative_pair_delta_applied,
                    "progressive_applied": progressive_delta_applied,
                    "active_applied": active_transfer_delta_applied,
                    "local_scan_arrived": latest_local_scan is not None,
                    "local_generation": getattr(latest_local_scan, "generation", None),
                    "local_session": trace_session_digest(getattr(latest_local_scan, "session_token", None)),
                    "unknown_local": terminal_pair in model_builder.unknown_local_path_pair_ids_snapshot(),
                    "live": _private_status_join_model(controller._Controller__model, terminal_target),
                    "published_present": published is not None,
                    "published_state": getattr(state, "name", None),
                    "serialized_state": serialized_state,
                    "serialized_state_basis": "serializer_state_mapping",
                    "published_local_size": getattr(published, "local_size", None),
                    "published_coverage": getattr(published, "complete_local_coverage", None),
                    "pending_completion": any(ModelFile.build_file_id(name, pair_id) == terminal_target
                                              for name, pair_id, _ in pending),
                    "move_reserved": terminal_target in reservations,
                })
            except ModelError:
                _private_terminal_emit(controller, terminal_target, "publication", {"published_present": False})
            except Exception:
                _private_status_join_incomplete(controller, terminal_target, "terminal_publication")
        if full_build_triggered and private_target:
            try:
                _private_status_join(controller, private_target, "model_live_publication", {
                    "poll": lftp_status_poll_correlation,
                    "epoch": getattr(controller, "_Controller__progress_publication_epoch", None),
                    "adoption": "pair" if authoritative_pair_delta_applied else
                                "full" if global_full_build_triggered else "not_adopted",
                    "candidate": _private_status_join_model(new_model, private_target),
                    "live": _private_status_join_model(controller._Controller__model, private_target),
                })
            except Exception:
                _private_status_join_incomplete(controller, private_target, "model_live_publication")
        if full_build_triggered and lifecycle_publication_subject_ids:
            live_recorder = getattr(model_builder, "record_lifecycle_live_publication", None)
            if callable(live_recorder):
                try:
                    live_recorder(
                        new_model, controller._Controller__model, lifecycle_publication_subject_ids,
                        lifecycle_publication_build_kind,
                        "authoritative_pair_adopted" if authoritative_pair_delta_applied else (
                            "full_model_adopted" if global_full_build_triggered else "candidate_not_adopted"
                        ),
                        **lifecycle_join_kwargs,
                    )
                except Exception:
                    controller.logger.debug("Ignoring lifecycle live-publication breadcrumb failure", exc_info=True)
        if full_build_triggered and _controller_breadcrumb_effectively_enabled(
                controller, "model.update", "info",
        ):
            try:
                model_version = getattr(controller._Controller__model, "version", None)
                if isinstance(model_version, int):
                    publication_flow_ids = _queue_flow_ids_for_files(
                        controller,
                        lifecycle_publication_subject_ids or (
                            [direct_target_file_id]
                            if isinstance(direct_target_file_id, str) else []
                        ),
                    )
                    correlation = "model_version:{}".format(model_version)
                    details = {
                        "model_version": model_version,
                        "model_root_count": getattr(controller._Controller__model, "file_count", 0),
                        "model_tree_file_count": getattr(controller._Controller__model, "tree_file_count", 0),
                    }
                    controller._Controller__record_breadcrumb(
                        stage="model_update",
                        message="model_build_completed",
                        details=details,
                        event_type="state_transition",
                        category="model.update",
                        level="info",
                        corr_id=correlation,
                        flow_id=publication_flow_ids[0] if publication_flow_ids else correlation,
                        trace_scope="flow" if publication_flow_ids else "aggregate",
                    )
            except Exception:
                pass
        summary_notified = False
        scan_authority_snapshot_changed = False
        diagnostics_enabled = False
        if diagnostics is not None:
            try:
                diagnostics_enabled = bool(diagnostics.is_enabled())
            except Exception:
                diagnostics_enabled = False
        if diagnostics_enabled:
            try:
                if global_full_build_triggered:
                    choice = "full"
                elif candidate_lifecycle_triggered or progressive_delta_applied or authoritative_pair_delta_applied:
                    choice = "progressive"
                elif active_transfer_delta_applied:
                    choice = "active"
                else:
                    choice = "noop"
                with controller._Controller__model_lock:
                    output_root_count = getattr(controller._Controller__model, "file_count", 0)
                    output_tree_file_count = getattr(controller._Controller__model, "tree_file_count", 0)
                diagnostics.increment({
                    "full": "model_update_choice_full",
                    "progressive": "model_update_choice_progressive",
                    "active": "model_update_choice_active",
                    "noop": "model_update_choice_noop",
                }[choice])
                diagnostics.set_gauges({
                    "model_update_output_root_count": output_root_count,
                    "model_update_output_tree_file_count": output_tree_file_count,
                })
            except Exception:
                pass
        # Publish the reconciler's authority after the current source/model
        # adoption work.  A partial or failed wave can have no changed roots;
        # it must grow the existing safety overlay, never clear a retained
        # pair merely because another pair is complete.  Exact reconciliation
        # is safe only when this transition adopted the source buckets that
        # the builder will expose to Queue, or when an unchanged authoritative
        # local final explicitly revalidated that pair.
        setter_unknown_local = getattr(model_builder, "set_unknown_local_path_pair_ids", None)
        source_settlement_waiting = (
            lane is not None and lane.in_use and lane.defer_source_phase and not full_build_triggered
        )
        remote_refresh_rechecks = self.__remote_refresh_overlay_rechecks
        expired_remote_tokens = self.__remote_refresh_overlay_expired_remote_tokens
        if (not source_settlement_waiting and progressive_mode and joint_reconciler is not None
                and callable(setter_unknown_local) and (progressive_scan_event_arrived or remote_refresh_rechecks)):
            with controller._Controller__model_lock, ExitStack() as scan_admission:
                overlay = set(progressive_unknown_before_event)
                if progressive_scan_event_arrived:
                    overlay = set(joint_unknown_local_ids) if progressive_source_buckets_adopted else \
                        progressive_unknown_before_event.union(joint_unknown_local_ids)
                    overlay.difference_update(local_noop_inventory_completion_ids)
                    overlay.difference_update(local_pair_sources_committed_for_event.keys() - joint_unknown_local_ids)

                remote_refresh_tokens = self.__remote_refresh_overlay_local_tokens
                configured_pairs = set(controller._Controller__path_pairs_by_id)
                remote_refresh_pairs = set(remote_refresh_tokens).union(
                    (joint_unknown_local_ids - progressive_unknown_before_event)
                    .intersection(local_reconciled_before_ids)
                    if progressive_scan_event_arrived else set()
                ).intersection(configured_pairs)
                local_process = controller._Controller__local_scan_process
                remote_process = controller._Controller__remote_scan_process
                remote_accumulator = getattr(controller, "_Controller__progressive_remote_scan_state", None)
                if remote_refresh_pairs and isinstance(local_process, ScannerProcess) and \
                        isinstance(remote_process, ScannerProcess) and \
                        isinstance(local_accumulator, _ProgressiveScanAccumulator) and \
                        isinstance(remote_accumulator, _ProgressiveScanAccumulator) and \
                        local_accumulator.session_token == local_process.session_token and \
                        remote_accumulator.session_token == remote_process.session_token:
                    scan_tokens = getattr(controller, "_Controller__scan_authority_tokens", {})
                    local_scan_tokens = scan_tokens.get("local", {})
                    remote_scan_tokens = scan_tokens.get("remote", {})
                    complete_local_ids = local_accumulator.completed_pairs() - local_accumulator.incomplete_pairs()
                    complete_remote_ids = remote_accumulator.completed_pairs() - remote_accumulator.incomplete_pairs()
                    local_failure_tokens = getattr(latest_local_scan, "_scan_failure_tokens_by_pair", {})
                    now = time.monotonic()
                    for pair_id in remote_refresh_pairs:
                        local_token = local_scan_tokens.get(pair_id)
                        if pair_id not in overlay or not isinstance(local_failure_tokens, dict) or \
                                pair_id in local_failure_tokens or \
                                    local_accumulator.has_pair_move_invalidations(pair_id) or \
                                not isinstance(local_token, tuple) or len(local_token) != 2 or \
                                local_token[0] != local_process.session_token or \
                                type(local_token[1]) is not int or local_token[1] < 0:
                            remote_refresh_tokens.pop(pair_id, None)
                            remote_refresh_rechecks.pop(pair_id, None)
                            continue
                        if pair_id not in complete_local_ids:
                            # Do not publish through a local work-in-progress.
                            # Keep only an existing origin, so a later exact
                            # local adoption can re-anchor it.
                            remote_refresh_rechecks.pop(pair_id, None)
                            continue
                        previous_local = remote_refresh_tokens.get(pair_id)
                        if previous_local is None and pair_id not in progressive_unknown_before_event and \
                                pair_id not in complete_remote_ids:
                            # The overlay was introduced solely by remote uncertainty.
                            remote_refresh_tokens[pair_id] = local_token
                        elif previous_local != local_token:
                            remote_refresh_rechecks.pop(pair_id, None)
                            if previous_local is not None and previous_local[0] == local_token[0] and \
                                    previous_local[1] < local_token[1] and \
                                    local_pair_sources_committed_for_event.get(pair_id) == local_token:
                                # A new local token must come from this update's actual bucket adoption.
                                remote_refresh_tokens[pair_id] = local_token
                            else:
                                remote_refresh_tokens.pop(pair_id, None)
                                continue
                        remote_token = remote_scan_tokens.get(pair_id)
                        if pair_id not in complete_remote_ids or pair_id in joint_unknown_local_ids:
                            remote_refresh_rechecks.pop(pair_id, None)
                            continue
                        pending = remote_refresh_rechecks.get(pair_id)
                        if pending is not None and pending[:2] != (local_token, remote_token):
                            remote_refresh_rechecks.pop(pair_id, None)
                            pending = None
                        if pending is not None and pending[2] <= now:
                            # Expiry revokes this completion's proof, not the
                            # independent evidence that the overlay began
                            # during remote uncertainty.
                            remote_refresh_rechecks.pop(pair_id, None)
                            expired_remote_tokens[pair_id] = pending[1]
                            continue
                        if pending is None and remote_token is not None and \
                                remote_pair_sources_committed_for_event.get(pair_id) == remote_token:
                            expired_token = expired_remote_tokens.get(pair_id)
                            if expired_token is not None and expired_token[0] == remote_token[0] and \
                                    remote_token[1] <= expired_token[1]:
                                continue
                            remote_refresh_rechecks[pair_id] = (
                                local_token, remote_token, now + self._REMOTE_OVERLAY_RECHECK_SECONDS,
                            )
                    resolved_remote_pairs = remote_refresh_rechecks.keys() & remote_refresh_pairs
                    if resolved_remote_pairs and local_process.root_scan_admission_lock.acquire(blocking=False):
                        scan_admission.callback(local_process.root_scan_admission_lock.release)
                        if remote_process.root_scan_admission_lock.acquire(blocking=False):
                            scan_admission.callback(remote_process.root_scan_admission_lock.release)
                            for pair_id in resolved_remote_pairs:
                                local_token, remote_token, _ = remote_refresh_rechecks.pop(pair_id)
                                if not self._current_pair_scan_token(local_process, pair_id, local_token):
                                    del remote_refresh_tokens[pair_id]
                                elif self._current_pair_scan_token(remote_process, pair_id, remote_token):
                                    overlay.discard(pair_id)
                                    del remote_refresh_tokens[pair_id]
                else:
                    remote_refresh_tokens.clear()
                    remote_refresh_rechecks.clear()
                for pair_id in remote_refresh_tokens.keys() - configured_pairs:
                    del remote_refresh_tokens[pair_id]
                    remote_refresh_rechecks.pop(pair_id, None)
                for pair_id in expired_remote_tokens.keys() - remote_refresh_tokens.keys():
                    del expired_remote_tokens[pair_id]
                unknown_overlay_changed = overlay != progressive_unknown_before_event
                progressive_unknown_after_event = set(overlay)
                setter_unknown_local(overlay)

        # A root is Queue-authoritative only after its exact source has been
        # adopted into the builder that owns the local bucket. Pair-level
        # unknown authority remains unchanged; healthy roots can advance while
        # an unreadable sibling keeps that pair overlaid as unknown.
        local_root_source_adopter = getattr(model_builder, "adopt_local_root_scan_sources", None)
        if callable(local_root_source_adopter) and not source_settlement_waiting:
            local_root_sources: dict[str, tuple[SystemFile, str, int]] = {}
            local_root_source_adoption_succeeded = False
            local_root_source_route = "nonprogressive_empty"
            local_root_source_input_known = False
            local_accumulator = getattr(controller, "_Controller__progressive_local_scan_state", None)
            if progressive_mode and isinstance(local_accumulator, _ProgressiveScanAccumulator):
                try:
                    local_root_sources = (
                        detached_source_inputs if detached_source_inputs is not None
                        else local_accumulator.current_root_scan_sources()
                    )
                    local_root_source_route = "progressive_root_sources" if local_root_sources else \
                        "progressive_root_sources_empty"
                    local_root_source_input_known = True
                except Exception:
                    local_root_sources = {}
                    local_root_source_route = "source_collection_failed"
            elif progressive_mode:
                local_root_source_route = "accumulator_missing"
            def adopt_local_root_sources():
                with controller._Controller__model_lock:
                    return _run_local_root_proof_writer(
                        controller, model_builder, "adopt_local_root_scan_sources", local_root_source_route,
                        lambda: local_root_source_adopter(local_root_sources),
                        target_ids=lambda: diagnostic_target_root_ids(
                            local_root_sources.keys(), root_proof=True,
                            current_active_ids=active_lftp_status_file_ids,
                        ),
                        input_sources=local_root_sources if local_root_source_input_known else None,
                        input_presence="unknown" if not local_root_source_input_known else "absent",
                    )
            try:
                adopt_local_root_sources()
                local_root_source_adoption_succeeded = True
            except Exception:
                # Failed source adoption must not publish Queue proof or fail
                # the ordinary model-update cycle.
                controller.logger.debug("Ignoring local root source adoption failure", exc_info=True)
            if progressive_mode and local_root_source_adoption_succeeded:
                selected = _private_terminal_target()
                if selected is not None:
                    try:
                        source = local_root_sources.get(selected[0])
                        buckets = getattr(model_builder, "_ModelBuilder__local_files_by_pair", None)
                        root = source[0] if isinstance(source, tuple) and len(source) == 3 else None
                        bucket = buckets.get(selected[1], {}) if isinstance(buckets, dict) else None
                        _private_pending_join_emit(controller, selected[0], "regular_builder", {
                            "source_present": isinstance(root, SystemFile),
                            "source_regular": not root.is_dir if isinstance(root, SystemFile) else None,
                            "source_session": trace_session_digest(source[1]) if root is not None else None,
                            "source_generation": source[2] if root is not None else None,
                            "builder_object_match": bucket.get(selected[0]) is root
                                if root is not None and isinstance(bucket, dict) else None,
                        })
                    except Exception:
                        _private_status_join_incomplete(controller, selected[0], "terminal_regular_builder")
            if progressive_mode and local_root_source_adoption_succeeded and latest_local_scan is not None:
                _record_selected_root_scan_join(
                    controller, latest_local_scan, side="local",
                    pending_targets=controller._Controller__pending_completion_file_names,
                    local_scan_mode="progressive", accepted_local_roots=local_root_sources,
                    selected_root_targets=current_local_scan_root_targets(),
                )

        if (latest_local_scan is not None or latest_remote_scan is not None) \
                and not source_settlement_waiting and not controller._Controller__startup_recovery_done:
            enabled_recovery_scopes: set[Optional[str]] = set(enabled_path_pair_ids) or {None}
            unrecovered_scopes = enabled_recovery_scopes.difference(
                getattr(controller, "_Controller__startup_recovered_path_pair_ids", set()),
            )
            is_path_pair_reconciled = getattr(controller, "is_path_pair_reconciled", None)

            def recovery_scope_ready(pair_id: Optional[str]) -> bool:
                if not callable(is_path_pair_reconciled) or not is_path_pair_reconciled(pair_id):
                    return False
                if pair_id is None:
                    return remote_reconciliation_established and reconciliation_healthy and not remote_scan_failed
                for side in ("local", "remote"):
                    process = getattr(controller, f"_Controller__{side}_scan_process")
                    if isinstance(process, ScannerProcess):
                        accumulator = getattr(controller, f"_Controller__progressive_{side}_scan_state", None)
                        if not isinstance(accumulator, _ProgressiveScanAccumulator) or not \
                                self._current_pair_scan_token(process, pair_id, accumulator.completed_pair_token(pair_id)):
                            return False
                return True

            recovery_scopes = {pair_id for pair_id in unrecovered_scopes if recovery_scope_ready(pair_id)}
            if recovery_scopes:
                controller._Controller__recover_interrupted_downloads(
                    [root for root in model_builder.remote_source_roots_snapshot() if root.path_pair_id in recovery_scopes],
                    path_pair_ids=recovery_scopes,
                )

        # Emit one bounded authority decision after source adoption and the
        # safety overlay have both settled.  This is diagnostic evidence only:
        # all values are aggregate booleans/counts or fixed enums, and the
        # correlation is an opaque process-local digest.
        if latest_local_scan is not None or latest_remote_scan is not None:
            scan_authority_trace_enabled = _controller_breadcrumb_effectively_enabled(
                controller, "scan.authority", "info",
            )
            def scan_full(side: str, result: Optional[ScannerResult]) -> bool:
                # A current result owns its full marker.  When one side is
                # absent from this tick, retain only that side's settled
                # accumulator authority until its generation/session/failure
                # state clears completion.
                if result is not None:
                    return bool(getattr(result, "is_full_snapshot", False))
                accumulator = getattr(
                    controller, "_Controller__progressive_{}_scan_state".format(side), None,
                )
                return isinstance(accumulator, _ProgressiveScanAccumulator) and \
                    bool(accumulator.completed_pairs()) and not accumulator.incomplete_pairs()

            local_scanned_pair_count = scan_pair_count(latest_local_scan, "scanned_path_pair_ids") \
                if latest_local_scan is not None else 0
            remote_scanned_pair_count = scan_pair_count(latest_remote_scan, "scanned_path_pair_ids") \
                if latest_remote_scan is not None else 0
            local_completed_pair_count = scan_pair_count(latest_local_scan, "completed_path_pair_ids") \
                if latest_local_scan is not None else 0
            remote_completed_pair_count = scan_pair_count(latest_remote_scan, "completed_path_pair_ids") \
                if latest_remote_scan is not None else 0
            local_unknown_pair_count = scan_pair_count(latest_local_scan, "unknown_path_pair_ids") \
                if latest_local_scan is not None else 0
            remote_unknown_pair_count = scan_pair_count(latest_remote_scan, "unknown_path_pair_ids") \
                if latest_remote_scan is not None else 0
            local_full = scan_full("local", latest_local_scan)
            remote_full = scan_full("remote", latest_remote_scan)
            local_final = scan_final_relevant("local", latest_local_scan)
            remote_final = scan_final_relevant("remote", latest_remote_scan)
            joint_authoritative_before = joint_authoritative_before_event
            joint_authoritative_after = bool(
                getattr(controller, "_Controller__progressive_joint_authoritative", False)
            )

            unknown_overlay_current_ids = {
                value for value in joint_unknown_local_ids
                if value is None or isinstance(value, str)
            } if progressive_mode else {
                value for value in aggregate_id_set(
                    getattr(latest_local_scan, "unknown_path_pair_ids", set())
                    if latest_local_scan is not None else set()
                ) if value is None or isinstance(value, str)
            }
            if progressive_mode:
                # The progressive setter above is the authority for this
                # update.  Re-reading the builder here is diagnostic-only and
                # can observe a different test-double snapshot (or a racing
                # publication), turning an identity-only refresh into a
                # semantic authority change.
                unknown_overlay_after_ids = set(progressive_unknown_after_event)
            else:
                unknown_snapshotter = getattr(model_builder, "unknown_local_path_pair_ids_snapshot", None)
                unknown_overlay_after_ids = aggregate_snapshot_ids(unknown_snapshotter)
                if not callable(unknown_snapshotter):
                    unknown_overlay_after_ids = set(unknown_overlay_current_ids)
            unknown_overlay_after_ids = {
                value for value in unknown_overlay_after_ids
                if value is None or isinstance(value, str)
            }
            local_reconciled_after_ids = aggregate_id_set(
                getattr(controller, "_Controller__reconciled_local_path_pair_ids", set())
            )
            effective_local_reconciled_after_ids = (
                local_reconciled_after_ids - unknown_overlay_after_ids
            )
            staged_bucket_count = min(
                2,
                int(bool(joint_local_files)) + int(bool(joint_remote_files)),
            )
            if authoritative_pair_delta_staged_count:
                staged_bucket_count = max(staged_bucket_count, 2)
            adopted_bucket_count = staged_bucket_count if progressive_source_buckets_adopted \
                or authoritative_pair_delta_applied else 0
            if not progressive_mode and full_build_triggered:
                adopted_bucket_count = int(local_final) + int(remote_final)

            pair_delta_authorized = bool(
                authoritative_pair_delta_applied or authoritative_pair_candidate is not None
            )
            pair_delta_fallback = bool(
                authoritative_pair_fallback_required or authoritative_pair_fallback_reason
            )
            # Report the settled authority boundary, not an optimization
            # attempt that was superseded later in this update.  A pair
            # fallback may commit source buckets successfully, and an active
            # delta rejection may deliberately fall through to a full build.
            if authoritative_pair_delta_applied:
                outcome = "adopt"
                reason = "pair_delta_adopted"
            elif progressive_source_buckets_adopted:
                outcome = "adopt"
                reason = "source_buckets_adopted_after_pair_fallback" \
                    if pair_delta_fallback else "source_buckets_adopted"
            elif full_build_triggered or progressive_delta_applied:
                outcome = "publish"
                if active_transfer_delta_rejected:
                    reason = "published_after_active_delta_rejection"
                elif pair_delta_fallback:
                    reason = "published_after_pair_fallback"
                else:
                    reason = "published"
            elif active_delta_authorization_rejected:
                outcome = "reject"
                reason = "active_delta_rejected"
            elif pair_delta_fallback:
                outcome = "reject"
                reason = "pair_delta_fallback"
            elif not joint_reconciliation_final:
                outcome = "no_op"
                reason = "joint_not_final"
            elif not progressive_final_publication_required:
                outcome = "no_op"
                reason = "comparison_proven_noop"
            elif len(unknown_overlay_after_ids) > len(progressive_unknown_before_event):
                outcome = "no_op"
                reason = "unknown_overlay_retained"
            else:
                outcome = "no_op"
                reason = "no_change"

            def final_comparison_proven_ids(side: str) -> set[object]:
                accumulator = getattr(
                    controller, "_Controller__progressive_{}_scan_state".format(side), None,
                )
                proven = getattr(accumulator, "final_comparison_proven_pairs", None)
                if not callable(proven):
                    return set()
                try:
                    return aggregate_id_set(proven())
                except Exception:
                    return set()

            comparison_proven_count = len(
                final_comparison_proven_ids("local") | final_comparison_proven_ids("remote")
            )
            staged_pair_count = authoritative_pair_delta_staged_count
            adopted_pair_count = staged_pair_count if progressive_source_buckets_adopted \
                or authoritative_pair_delta_applied else 0

            def standing_scan_generation(
                    side: str, result: Optional[ScannerResult],
            ) -> int:
                """Use the retained side authority when this tick has no row."""
                if result is not None:
                    generation = scan_generation(result)
                    return generation if generation >= 0 else 0
                if bool(getattr(
                        controller,
                        "_Controller__progressive_{}_scan_session_changed".format(side),
                        False,
                )):
                    # A replacement session invalidates the prior side
                    # authority even when its first result has not arrived.
                    return 0
                prior_generation = previous_scan_authority_snapshot.get(
                    "{}_scan_generation".format(side), 0,
                )
                return prior_generation if type(prior_generation) is int and prior_generation >= 0 else 0

            standing_snapshot = {
                # These fields are filled at the publication boundary below.
                # Scanner generations are safe aggregate versions; they are
                # not collector sequence numbers and do not expose scope or
                # file identities.
                "local_scan_generation": standing_scan_generation("local", latest_local_scan),
                "remote_scan_generation": standing_scan_generation("remote", latest_remote_scan),
                "final": bool(joint_reconciliation_final),
                "full": bool(local_full and remote_full),
                "scanned_pair_count": local_scanned_pair_count + remote_scanned_pair_count,
                "completed_pair_count": local_completed_pair_count + remote_completed_pair_count,
                "unknown_pair_count": local_unknown_pair_count + remote_unknown_pair_count,
                "joint_final": bool(joint_reconciliation_final),
                "joint_authoritative_after": joint_authoritative_after,
                "joint_authoritative": joint_authoritative_after,
                "publication_required": bool(progressive_final_publication_required),
                "outcome": outcome,
                "reason": reason,
                "comparison_proven_count": comparison_proven_count,
                "delta_count": len(progressive_joint_delta_keys),
                "staged_bucket_count": staged_bucket_count,
                "adopted_bucket_count": adopted_bucket_count,
                "local_noop_count": len(local_noop_inventory_completion_ids),
                "unknown_overlay_after_count": len(unknown_overlay_after_ids),
                "raw_local_reconciliation_after_count": len(local_reconciled_after_ids),
                "effective_local_reconciliation_after_count": len(effective_local_reconciled_after_ids),
                "pair_delta_allowed": pair_delta_authorized,
                "pair_delta_fallback": pair_delta_fallback,
            }
            snapshot_publisher = getattr(controller, "_publish_scan_authority_snapshot", None)
            if callable(snapshot_publisher):
                standing_snapshot = snapshot_publisher(standing_snapshot)
            else:
                # Keep the narrow test/compatibility controller boundary
                # atomic as well when it does not expose the concrete helper.
                model_lock = getattr(controller, "_Controller__model_lock", None)
                if model_lock is None:
                    model_lock_context = None
                else:
                    model_lock_context = model_lock
                if model_lock_context is None:
                    previous_id = getattr(
                        controller, "_Controller__scan_authority_publication_id", 0,
                    )
                    if type(previous_id) is not int or previous_id < 0:
                        previous_id = 0
                    publication_id = previous_id + 1
                    model_version = getattr(model, "version", 0)
                    if type(model_version) is not int or model_version < 0:
                        model_version = 0
                    standing_snapshot.update({
                        "publication_id": publication_id,
                        "model_version": model_version,
                    })
                    controller._Controller__scan_authority_publication_id = publication_id
                    controller._Controller__scan_authority_snapshot = dict(standing_snapshot)
                else:
                    with model_lock_context:
                        previous_id = getattr(
                            controller, "_Controller__scan_authority_publication_id", 0,
                        )
                        if type(previous_id) is not int or previous_id < 0:
                            previous_id = 0
                        previous_snapshot = getattr(
                            controller, "_Controller__scan_authority_snapshot", {},
                        )
                        if isinstance(previous_snapshot, dict):
                            snapshot_id = previous_snapshot.get("publication_id")
                            if type(snapshot_id) is int and snapshot_id > previous_id:
                                previous_id = snapshot_id
                        publication_id = previous_id + 1
                        model_version = getattr(model, "version", 0)
                        if type(model_version) is not int or model_version < 0:
                            model_version = 0
                        standing_snapshot.update({
                            "publication_id": publication_id,
                            "model_version": model_version,
                        })
                        controller._Controller__scan_authority_publication_id = publication_id
                        controller._Controller__scan_authority_snapshot = dict(standing_snapshot)
            self._record_scan_pair_joins(
                latest_local_scan, latest_remote_scan, standing_snapshot,
                effective_local_reconciled_ids=effective_local_reconciled_after_ids,
                builder_unknown_local_ids=unknown_overlay_after_ids,
                remote_scoped_snapshot=remote_scoped_snapshot,
                remote_filtered_snapshot=remote_filtered_snapshot,
                progressive_delta_keys=progressive_joint_delta_keys,
                reconciled_remote_roots=joint_remote_files,
                model_builder=model_builder,
                raw_statuses=raw_lftp_statuses,
                filtered_statuses=post_filter_lftp_statuses,
                consumed_statuses=lftp_statuses,
                raw_status_id_counts=raw_status_id_counts,
                active_status_file_ids=active_status_file_ids,
                malformed_status_file_ids=controller._Controller__malformed_status_only_file_ids,
                status_source=lftp_status_source,
                status_fresh=lftp_status_snapshot_fresh,
                status_healthy=lftp_status_poll_healthy,
            )
            authority_publication_recorder = getattr(
                controller, "_record_authority_handoff_publication", None,
            )
            if standing_snapshot.get("final") is True and \
                    callable(authority_publication_recorder) and \
                    _controller_breadcrumb_effectively_enabled(
                        controller, "queue.authority", "info",
                    ):
                local_coverage = local_reconciled_ids
                if not isinstance(local_coverage, (set, frozenset)):
                    local_coverage = getattr(
                        controller, "_Controller__reconciled_local_path_pair_ids", (),
                    )
                remote_coverage = remote_reconciled_ids
                if not isinstance(remote_coverage, (set, frozenset)):
                    remote_coverage = getattr(
                        controller, "_Controller__reconciled_remote_path_pair_ids", (),
                    )
                try:
                    covered_path_pair_ids = frozenset(local_coverage).intersection(remote_coverage)
                except (TypeError, ValueError):
                    covered_path_pair_ids = frozenset()
                try:
                    authority_publication_recorder(
                        standing_snapshot,
                        covered_path_pair_ids=covered_path_pair_ids,
                    )
                except Exception:
                    controller.logger.debug(
                        "Ignoring Queue authority publication breadcrumb failure",
                        exc_info=True,
                    )
            if scan_adoption_trace_enabled and (
                    global_full_build_triggered or authoritative_pair_delta_applied
                    or progressive_source_buckets_adopted
            ):
                try:
                    root_sampler = getattr(model_builder, "local_source_root_sample", None)
                    builder_roots = root_sampler(_SCAN_ADOPTION_TRACE_ROOT_SAMPLE_LIMIT) \
                        if callable(root_sampler) else ()
                    with controller._Controller__model_lock:
                        model_roots = tuple(islice(
                            controller._Controller__model.iter_files(),
                            _SCAN_ADOPTION_TRACE_ROOT_SAMPLE_LIMIT + 1,
                        ))
                    fast_path_rejection_reason = "active_delta" if active_transfer_delta_rejected else (
                        "pair_fallback" if pair_delta_fallback else None
                    )
                    _record_scan_adoption_breadcrumb(
                        controller,
                        local_scan_generation=standing_snapshot["local_scan_generation"],
                        local_scan_final=standing_snapshot["final"],
                        local_scan_healthy=(not local_scan_failed if local_scan_new_authority else None),
                        phase="published",
                        builder_roots=builder_roots,
                        model_roots=model_roots,
                        model_version=standing_snapshot["model_version"],
                        source_adoption="accepted_current" if local_scan_new_authority \
                        and local_final and not local_scan_failed else "prior_authority",
                        publication_outcome=outcome,
                        fast_path_rejection_reason=fast_path_rejection_reason,
                        local_scan_tick=current_local_scan_tick,
                    )
                except Exception:
                    controller.logger.debug("Ignoring scan adoption breadcrumb failure", exc_info=True)
            scan_authority_snapshot_changed = (
                _scan_authority_semantic_snapshot(standing_snapshot)
                != _scan_authority_semantic_snapshot(previous_scan_authority_snapshot)
            )
            if scan_authority_trace_enabled:
                event_details = {
                    "final": bool(joint_reconciliation_final),
                    "full": bool(local_full and remote_full),
                    "local_final": bool(local_final),
                    "remote_final": bool(remote_final),
                    "local_full": local_full,
                    "remote_full": remote_full,
                    "scanned_pair_count": local_scanned_pair_count + remote_scanned_pair_count,
                    "completed_pair_count": local_completed_pair_count + remote_completed_pair_count,
                    "unknown_pair_count": local_unknown_pair_count + remote_unknown_pair_count,
                    "local_scanned_pair_count": local_scanned_pair_count,
                    "remote_scanned_pair_count": remote_scanned_pair_count,
                    "local_completed_pair_count": local_completed_pair_count,
                    "remote_completed_pair_count": remote_completed_pair_count,
                    "local_unknown_pair_count": local_unknown_pair_count,
                    "remote_unknown_pair_count": remote_unknown_pair_count,
                    "joint_final": bool(joint_reconciliation_final),
                    "joint_authoritative_before": joint_authoritative_before,
                    "joint_authoritative_after": joint_authoritative_after,
                    "joint_authoritative": joint_authoritative_after,
                    "publication_required": bool(progressive_final_publication_required),
                    "outcome": outcome,
                    "reason": reason,
                    "comparison_proven_count": comparison_proven_count,
                    "delta_count": len(progressive_joint_delta_keys),
                    "staged_bucket_count": staged_bucket_count,
                    "adopted_bucket_count": adopted_bucket_count,
                    "staged_pair_count": staged_pair_count,
                    "adopted_pair_count": adopted_pair_count,
                    "pair_delta_allowed": pair_delta_authorized,
                    "pair_delta_fallback": pair_delta_fallback,
                    "local_noop_count": len(local_noop_inventory_completion_ids),
                    "unknown_overlay_before_count": len(progressive_unknown_before_event),
                    "unknown_overlay_current_count": len(unknown_overlay_current_ids),
                    "unknown_overlay_after_count": len(unknown_overlay_after_ids),
                    "raw_local_reconciliation_before_count": len(local_reconciled_before_ids),
                    "raw_local_reconciliation_after_count": len(local_reconciled_after_ids),
                    "effective_local_reconciliation_after_count": len(effective_local_reconciled_after_ids),
                    "publication_id": standing_snapshot["publication_id"],
                    "model_version": standing_snapshot["model_version"],
                    "local_scan_generation": standing_snapshot["local_scan_generation"],
                    "remote_scan_generation": standing_snapshot["remote_scan_generation"],
                }
                try:
                    authority_parts = []
                    for side, result, process in (
                        ("local", latest_local_scan, getattr(controller, "_Controller__local_scan_process", None)),
                        ("remote", latest_remote_scan, getattr(controller, "_Controller__remote_scan_process", None)),
                    ):
                        if result is None:
                            continue
                        session_token = getattr(result, "session_token", None)
                        if not isinstance(session_token, str):
                            session_token = getattr(process, "session_token", None)
                        authority_parts.append(
                            "{}:{}:{}:{}".format(
                                side,
                                trace_session_digest(session_token),
                                scan_generation(result),
                                getattr(result, "timestamp", ""),
                            )
                        )
                    correlation = opaque_trace_correlation(
                        "scan_authority|{}".format("|".join(authority_parts) or "aggregate")
                    )
                    controller._Controller__record_breadcrumb(
                        stage="scan_authority",
                        message="scan_authority",
                        details=event_details,
                        event_type="diagnostic",
                        category="scan.authority",
                        level="info",
                        corr_id=correlation,
                        flow_id=correlation,
                        trace_scope="aggregate",
                    )
                except Exception:
                    logger = getattr(controller, "logger", None)
                    if logger is not None:
                        try:
                            logger.debug("Ignoring scan authority breadcrumb failure", exc_info=True)
                        except Exception:
                            pass
        inventory_revision_changed = (
            local_inventory_revision_before is not None
            and callable(inventory_revision_getter)
            and inventory_revision_getter() != local_inventory_revision_before
        )
        if (
            scan_authority_snapshot_changed or inventory_revision_changed or unknown_overlay_changed
        ) and not summary_notified:
            summary_notifier = getattr(controller, "notify_model_summary_changed", None)
            if callable(summary_notifier):
                with _ModelFinalizationBreadcrumbSpan(
                        controller, "summary_publication", lftp_status_poll_correlation,
                ):
                    summary_notifier()
                summary_notified = True

        # A mirror/directory job owns only its root lifecycle.  Its scanner
        # tree can nevertheless prove one staging leaf complete while another
        # child remains active.  Publish those leaves through the controller's
        # contained no-replace boundary without creating any root completion
        # marker or waiting for the directory job to retire.
        leaf_candidates = getattr(model_builder, "get_finalizable_staging_leaf_candidates", None)
        finalize_child = getattr(controller, "_finalize_staging_child", None)
        # A queued/running directory mirror can keep unrelated global
        # reconciliation work unhealthy. Child publication needs only the
        # exact Path Pair checks below; its scanner identity proof is already
        # independent of the root's presentation state.
        if callable(leaf_candidates) and callable(finalize_child):
            child_trace_epochs = {
                "scan_generation": _bounded_child_finalization_epoch(max(
                    scan_generation(latest_local_scan), scan_generation(latest_remote_scan),
                )),
                "local_scan_generation": _bounded_child_finalization_epoch(
                    scan_generation(latest_local_scan),
                ),
                "remote_scan_generation": _bounded_child_finalization_epoch(
                    scan_generation(latest_remote_scan),
                ),
                "reconciliation_epoch": _bounded_child_finalization_epoch(
                    getattr(controller, "_Controller__progress_publication_epoch", None),
                ),
            }
            active_leaf_file_ids = {
                status.file_id for status in raw_lftp_statuses
                if getattr(status, "type", None) in (
                    LftpJobStatus.Type.GET, LftpJobStatus.Type.PGET,
                ) and getattr(status, "state", None) in (
                    LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING,
                ) and isinstance(getattr(status, "file_id", None), str)
            }
            candidate_reason_query = getattr(
                model_builder, "get_finalizable_staging_leaf_candidate_reason", None,
            )
            candidate_subject_sources: dict[tuple[str, str], set[str]] = {}
            active_candidate_subjects: set[tuple[str, str]] = set()

            def add_candidate_subject(file_name: object, path_pair_id: object, source: str) -> None:
                if not isinstance(file_name, str) or "/" not in file_name or "\\" in file_name or \
                        path_pair_id is not None and not isinstance(path_pair_id, str):
                    return
                parts = file_name.split("/")
                if len(parts) < 2 or any(not part for part in parts):
                    return
                root_file_id = ModelFile.build_file_id(parts[0], path_pair_id)
                relative_path = "/".join(parts[1:])
                subject = (root_file_id, relative_path)
                candidate_subject_sources.setdefault(subject, set()).add(source)
                if source == "active_GET_PGET":
                    active_candidate_subjects.add(subject)

            if child_candidate_trace_enabled and callable(candidate_reason_query):
                for status in raw_lftp_statuses:
                    if getattr(status, "type", None) not in (
                            LftpJobStatus.Type.GET, LftpJobStatus.Type.PGET,
                    ) or getattr(status, "state", None) not in (
                            LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING,
                    ):
                        continue
                    add_candidate_subject(
                        getattr(status, "name", None),
                        getattr(status, "path_pair_id", None),
                        "active_GET_PGET",
                    )
                pending_completion_subjects = getattr(
                    controller, "_Controller__pending_completion_file_names", set(),
                )
                try:
                    for pending_entry in tuple(pending_completion_subjects):
                        if isinstance(pending_entry, tuple) and len(pending_entry) == 3:
                            add_candidate_subject(
                                pending_entry[0], pending_entry[1], "pending_completion",
                            )
                except Exception:
                    pass

                subject_items = sorted(candidate_subject_sources.items())
                query_subjects = subject_items[:8]
                failed_subject_queries = 0
                for (root_file_id, relative_path), sources in query_subjects:
                    try:
                        reason = candidate_reason_query(root_file_id, relative_path)
                    except Exception:
                        failed_subject_queries += 1
                        continue
                    if reason not in {
                            "missing", "type", "collision", "not_staging", "sidecar",
                            "size", "mtime", "match",
                    }:
                        continue
                    try:
                        parsed_root = json.loads(root_file_id)
                    except (TypeError, ValueError):
                        parsed_root = None
                    pair_id, root_name = (
                        (parsed_root[0], parsed_root[1])
                        if isinstance(parsed_root, list) and len(parsed_root) == 2
                        and isinstance(parsed_root[0], str) and isinstance(parsed_root[1], str)
                        else (None, root_file_id)
                    )
                    source = "both" if len(sources) > 1 else next(iter(sources))
                    active_leaf = (root_file_id, relative_path) in active_candidate_subjects
                    bounded_status_source = (
                        lftp_status_source
                        if lftp_status_source in _COMPLETION_GATE_LFTP_SOURCES
                        else "unknown"
                    )
                    child_identity = _child_finalization_trace_identity(
                        root_name, relative_path, pair_id,
                    )
                    if child_candidate_events is not None:
                        try:
                            source_monotonic_ns = time.monotonic_ns()
                        except Exception:
                            failed_subject_queries += 1
                            continue
                        details = {
                            "schema": "finalization_child_candidate.v1",
                            "phase": "candidate_gate",
                            "reason": reason,
                            "subject_source": source,
                            "active_leaf": active_leaf,
                            "lftp_status_source": bounded_status_source,
                            "lftp_status_fresh": bool(lftp_status_snapshot_fresh),
                            "lftp_status_healthy": bool(lftp_status_poll_healthy),
                            "source_monotonic_ns": source_monotonic_ns,
                            "scan_generation": child_trace_epochs["scan_generation"],
                            "local_scan_generation": child_trace_epochs["local_scan_generation"],
                            "remote_scan_generation": child_trace_epochs["remote_scan_generation"],
                            "reconciliation_epoch": child_trace_epochs["reconciliation_epoch"],
                            "target_correlation": _child_finalization_trace_flow_id(child_identity),
                            "correlation_reason": (
                                "opaque_child_identity"
                                if child_identity is not None else "target_identity_unavailable"
                            ),
                        }
                        coalesce_key = (
                            "child_candidate_gate:{}:{}:{}".format(
                                child_identity, source, reason,
                            ) if child_identity is not None else None
                        )
                        signature_key = "child_candidate_gate:{}".format(
                            child_identity if child_identity is not None else "unknown",
                        )
                        signature = "{}:{}:{}:{}:{}:{}:{}:{}:{}:{}".format(
                            source, reason, active_leaf, bounded_status_source,
                            bool(lftp_status_snapshot_fresh), bool(lftp_status_poll_healthy),
                            child_trace_epochs["scan_generation"],
                            child_trace_epochs["local_scan_generation"],
                            child_trace_epochs["remote_scan_generation"],
                            child_trace_epochs["reconciliation_epoch"],
                        )
                        if self.__completion_gate_trace_signatures.get(signature_key) == signature:
                            continue
                        self.__completion_gate_trace_signatures[signature_key] = signature
                        self.__completion_gate_trace_signatures.move_to_end(signature_key)
                        while len(self.__completion_gate_trace_signatures) > self._COMPLETION_GATE_TRACE_SIGNATURE_LIMIT:
                            self.__completion_gate_trace_signatures.popitem(last=False)
                        child_candidate_events.append((details, child_identity, coalesce_key))

                omitted_subject_count = max(0, len(subject_items) - len(query_subjects)) + \
                    failed_subject_queries
            else:
                omitted_subject_count = 0
            child_trace_info_enabled = _controller_breadcrumb_effectively_enabled(
                controller, _CHILD_FINALIZATION_TRACE_CATEGORY, "info",
            )
            child_trace_warning_enabled = _controller_breadcrumb_effectively_enabled(
                controller, _CHILD_FINALIZATION_TRACE_CATEGORY, "warning",
            )
            candidate_discovery_reason = "available"
            try:
                candidates = leaf_candidates()
            except Exception:
                candidates = ()
                candidate_discovery_reason = "provider_exception"
            if not isinstance(candidates, tuple):
                candidate_discovery_reason = "invalid_collection"
            candidate_file_ids: set[str] = set()
            if isinstance(candidates, tuple):
                for root_file_id, relative_path in candidates:
                    if not isinstance(root_file_id, str) or not isinstance(relative_path, str):
                        continue
                    try:
                        parsed = json.loads(root_file_id)
                    except (TypeError, ValueError):
                        parsed = None
                    root_name = parsed[1] if isinstance(parsed, list) and len(parsed) == 2 and \
                        isinstance(parsed[0], str) and isinstance(parsed[1], str) else root_file_id
                    path_pair_id = parsed[0] if isinstance(parsed, list) and len(parsed) == 2 and \
                        isinstance(parsed[0], str) and isinstance(parsed[1], str) else None
                    candidate_file_ids.add(ModelFile.build_file_id(root_name + "/" + relative_path, path_pair_id))
            candidate_trace_level = (
                "warning" if candidate_discovery_reason == "provider_exception" else "info"
            )
            candidate_trace_enabled = (
                child_trace_warning_enabled
                if candidate_discovery_reason == "provider_exception"
                else child_trace_info_enabled
            )
            if candidate_trace_enabled:
                candidate_count = len(candidates) if isinstance(candidates, tuple) else 0
                bounded_candidate_count = _bounded_child_finalization_count(candidate_count)
                bounded_valid_candidate_count = _bounded_child_finalization_count(
                    len(candidate_file_ids),
                )
                candidate_trace_signature = (
                    candidate_discovery_reason,
                    bounded_candidate_count,
                    bounded_valid_candidate_count,
                    _bounded_child_finalization_count(omitted_subject_count),
                    omitted_subject_count > 0,
                )
                if (
                    self.__child_finalization_candidate_trace_signature
                    != candidate_trace_signature
                ):
                    self.__child_finalization_candidate_trace_signature = (
                        candidate_trace_signature
                    )
                    _record_child_finalization_breadcrumb(
                        controller,
                        "child_finalization_candidates",
                        lambda: {
                            "schema": _CHILD_FINALIZATION_TRACE_SCHEMA,
                            "phase": "candidate_discovery",
                            "outcome": "available" if candidate_discovery_reason == "available" else "failed",
                            "reason": candidate_discovery_reason,
                            # A discovery event may represent several targets;
                            # its aggregate correlation cannot be reused as a
                            # target correlation.
                            "target_correlation": None,
                            "correlation_reason": "aggregate_candidate_set",
                            "candidate_count": bounded_candidate_count,
                            "valid_candidate_count": bounded_valid_candidate_count,
                            "omitted_subject_count": _bounded_child_finalization_count(
                                omitted_subject_count,
                            ),
                            "subjects_truncated": omitted_subject_count > 0,
                            **child_trace_epochs,
                        },
                        level=candidate_trace_level,
                        trace_scope="aggregate",
                    )
            prune_child_retry = getattr(controller, "_prune_child_finalization_retry_state", None)
            if callable(prune_child_retry):
                prune_child_retry(candidate_file_ids)
            for root_file_id, relative_path in candidates if isinstance(candidates, tuple) else ():
                if not isinstance(root_file_id, str) or not isinstance(relative_path, str):
                    continue
                try:
                    parsed = json.loads(root_file_id)
                except (TypeError, ValueError):
                    parsed = None
                if isinstance(parsed, list) and len(parsed) == 2 and \
                        isinstance(parsed[0], str) and isinstance(parsed[1], str):
                    path_pair_id, root_name = parsed
                else:
                    path_pair_id, root_name = None, root_file_id
                local_authoritative = path_pair_id in controller._Controller__reconciled_local_path_pair_ids
                remote_authoritative = path_pair_id in controller._Controller__reconciled_remote_path_pair_ids
                child_file_id = ModelFile.build_file_id(
                    root_name + "/" + relative_path, path_pair_id,
                )
                active_leaf = child_file_id in active_leaf_file_ids
                authority_accepted = local_authoritative and remote_authoritative
                if remote_authoritative and not local_authoritative:
                    resume_route = getattr(controller, "_has_retired_child_resume_route", None)
                    if callable(resume_route):
                        try:
                            authority_accepted = resume_route(
                                root_name, root_name + "/" + relative_path, path_pair_id,
                            ) is True
                        except Exception:
                            authority_accepted = False
                authority_reason = _CHILD_FINALIZATION_AUTHORITY_REASONS[
                    (local_authoritative, remote_authoritative)
                ]
                if authority_accepted and active_leaf:
                    authority_accepted = False
                    authority_reason = "active_leaf_transfer"
                child_trace_identity = None
                parent_correlation = None
                if child_trace_info_enabled or child_trace_warning_enabled:
                    try:
                        parent_correlation = "completion:{}".format(
                            opaque_trace_correlation(
                                ModelFile.build_file_id(root_name, path_pair_id),
                            ),
                        )
                    except Exception:
                        parent_correlation = None
                if child_trace_info_enabled:
                    child_trace_identity = _child_finalization_trace_identity(
                        root_name, relative_path, path_pair_id,
                    )
                    source_monotonic_ns = _child_finalization_monotonic_ns()
                    _record_child_finalization_breadcrumb(
                        controller,
                        "child_finalization_authority",
                        lambda: {
                            "schema": _CHILD_FINALIZATION_TRACE_SCHEMA,
                            "phase": "authority",
                            "decision": "accepted" if authority_accepted else "rejected",
                            "reason": authority_reason,
                            "target_correlation": _child_finalization_trace_flow_id(
                                child_trace_identity,
                            ),
                            "correlation_reason": (
                                "opaque_child_identity"
                                if child_trace_identity is not None
                                else "target_identity_unavailable"
                            ),
                            "parent_correlation": parent_correlation,
                            "source_monotonic_ns": source_monotonic_ns,
                            **child_trace_epochs,
                        },
                        level="info",
                        child_identity=child_trace_identity,
                    )
                if not authority_accepted:
                    continue
                finalize_timing_enabled = (
                    child_trace_info_enabled or child_trace_warning_enabled
                )
                finalize_started_monotonic_ns = (
                    _child_finalization_monotonic_ns()
                    if finalize_timing_enabled else None
                )
                try:
                    result = finalize_child(root_name, relative_path, path_pair_id)
                    finalize_returned_monotonic_ns = (
                        _child_finalization_monotonic_ns()
                        if finalize_timing_enabled else None
                    )
                except Exception:
                    finalize_returned_monotonic_ns = (
                        _child_finalization_monotonic_ns()
                        if finalize_timing_enabled else None
                    )
                    controller.logger.debug("Ignoring independent child finalization failure", exc_info=True)
                    if child_trace_warning_enabled:
                        if child_trace_identity is None:
                            child_trace_identity = _child_finalization_trace_identity(
                                root_name, relative_path, path_pair_id,
                            )
                        _record_child_finalization_breadcrumb(
                            controller,
                            "child_finalization_result",
                            lambda: {
                                "schema": _CHILD_FINALIZATION_TRACE_SCHEMA,
                                "phase": "dispatch",
                                "outcome": "exception",
                                "reason": _CHILD_FINALIZATION_RESULT_REASONS["exception"],
                                "attempt_failure": True,
                                "target_correlation": _child_finalization_trace_flow_id(
                                    child_trace_identity,
                                ),
                                "correlation_reason": (
                                    "opaque_child_identity"
                                    if child_trace_identity is not None
                                    else "target_identity_unavailable"
                                ),
                                "parent_correlation": parent_correlation,
                                "finalize_started_monotonic_ns": finalize_started_monotonic_ns,
                                "finalize_returned_monotonic_ns": finalize_returned_monotonic_ns,
                                **child_trace_epochs,
                            },
                            level="warning",
                            child_identity=child_trace_identity,
                        )
                    continue
                result_name = _child_finalization_trace_result(result)
                result_level = (
                    "warning"
                    if result_name in {"failed", "conflict", "exception", "unknown"}
                    else "info"
                )
                if (
                    result_level == "info" and child_trace_info_enabled
                ) or (
                    result_level == "warning" and child_trace_warning_enabled
                ):
                    result_reason = _CHILD_FINALIZATION_RESULT_REASONS[result_name]
                    if result_name == "deferred":
                        # The controller deliberately returns the same
                        # deferred result for explicit root/child Stop and
                        # bounded retry deferral.  Additive diagnostics may
                        # distinguish those authorities after the gate while
                        # leaving the finalization decision untouched.
                        stop_checker = getattr(
                            controller, "_Controller__is_explicitly_stopped", None,
                        )
                        if callable(stop_checker):
                            try:
                                child_name = root_name.rstrip("/\\") + "/" + relative_path
                                if bool(stop_checker(root_name, path_pair_id)):
                                    result_reason = "explicit_stop_root"
                                elif bool(stop_checker(child_name, path_pair_id)):
                                    result_reason = "explicit_stop_child"
                            except Exception:
                                pass
                    if child_trace_identity is None:
                        child_trace_identity = _child_finalization_trace_identity(
                            root_name, relative_path, path_pair_id,
                        )
                    _record_child_finalization_breadcrumb(
                        controller,
                        "child_finalization_result",
                        lambda: {
                            "schema": _CHILD_FINALIZATION_TRACE_SCHEMA,
                            "phase": "dispatch",
                            "outcome": result_name,
                            "reason": result_reason,
                            "attempt_failure": result_level == "warning",
                            "target_correlation": _child_finalization_trace_flow_id(
                                child_trace_identity,
                            ),
                            "correlation_reason": (
                                "opaque_child_identity"
                                if child_trace_identity is not None
                                else "target_identity_unavailable"
                            ),
                            "parent_correlation": parent_correlation,
                            "finalize_started_monotonic_ns": finalize_started_monotonic_ns,
                            "finalize_returned_monotonic_ns": finalize_returned_monotonic_ns,
                            **child_trace_epochs,
                        },
                        level=result_level,
                        child_identity=child_trace_identity,
                    )
        persisted_floors_getter = getattr(model_builder, "persisted_display_progress_floors", None)
        if callable(persisted_floors_getter):
            # This is intentionally a presentation handoff only.  Harvesting
            # current running sidecar-backed snapshots naturally clears a
            # floor on Stop, terminal completion, sidecar reset, or a new
            # source identity without granting any lifecycle authority.
            current_display_floors = persisted_floors_getter()
            if isinstance(current_display_floors, dict):
                controller._Controller__persist.display_progress_floors = current_display_floors
        if lftp_status_snapshot_completed and lftp_status_snapshot_fresh and lftp_status_poll_healthy and \
                lftp_status_source == "fresh_healthy":
            # Commit this witness only after the complete update succeeds.
            # Cached reads can reuse it but cannot create or extend it.
            witnesses = _fresh_lftp_ownership_witnesses(
                controller, post_filter_lftp_statuses, raw_status_id_counts, lftp_status_publication_epoch,
            )
            self.__pending_fresh_lftp_ownership_witnesses = witnesses
        elif lftp_status_source in {"cached_unhealthy", "fresh_unhealthy", "error_empty", "unhealthy_empty", "cached_error"}:
            self.__pending_fresh_lftp_ownership_witnesses = {}
        selected = None
        try:
            selected = _private_terminal_target()
            if selected is not None:
                snapshot = _private_terminal_retained_snapshot(controller, model_builder, selected)
                _private_terminal_emit(controller, selected[0], "retained_sources", {
                    "local_input_session": trace_session_digest(getattr(latest_local_scan, "session_token", None)),
                    "local_input_generation": getattr(latest_local_scan, "generation", None),
                    "remote_input_session": trace_session_digest(getattr(latest_remote_scan, "session_token", None)),
                    "remote_input_generation": getattr(latest_remote_scan, "generation", None),
                    **snapshot,
                })
        except Exception:
            if selected is not None:
                _private_status_join_incomplete(controller, selected[0], "terminal_retained_sources")
        return full_build_triggered or progressive_delta_applied or authoritative_pair_delta_applied or \
            active_transfer_delta_applied
