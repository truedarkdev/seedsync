"""Selected, process-private status and terminal observations."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import secrets
import stat
import sys
import time
from contextlib import contextmanager, suppress
from enum import Enum
from functools import lru_cache
from threading import Lock, get_ident
from typing import Callable, Iterable, Iterator, Mapping, Optional, Sequence, TYPE_CHECKING, TypeVar, cast

from common import Constants
from common.breadcrumb_trace import opaque_trace_correlation, trace_session_digest
from lftp import LftpJobStatus
from model import Model, ModelError, ModelFile
from system import SystemFile

if TYPE_CHECKING:
    from .scan import ScannerResult


_PRIVATE_STATUS_JOIN_LOCK = Lock()
_PRIVATE_STATUS_JOIN_STATE: dict[str, object] = {}
_PRIVATE_STATUS_JOIN_LIMIT = 2 * 1024 * 1024
_PRIVATE_TERMINAL_JOIN_LIMIT = 32 * 1024 * 1024
_SCHEMA = "seedsync.private-status-join.v1"
_LOG = logging.getLogger(Constants.SERVICE_NAME + ".PrivateObservation")

TerminalSelection = tuple[str, str, str]
_Node = TypeVar("_Node", SystemFile, ModelFile)


def status_target() -> Optional[str]:
    if not os.environ.get("SEEDSYNC_PRIVATE_STATUS_JOIN_DIR"):
        return None
    return os.environ.get("SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID") or None


@lru_cache(maxsize=1)
def _canonical_terminal_target(target: str) -> Optional[TerminalSelection]:
    try:
        parts = json.loads(target)
        if isinstance(parts, list) and len(parts) == 2 and all(type(x) is str and x for x in parts) and \
                ModelFile.build_file_id(parts[1], parts[0]) == target:
            return target, parts[0], parts[1]
    except (TypeError, ValueError, RecursionError):
        pass
    return None


def terminal_target() -> Optional[TerminalSelection]:
    target = status_target() if os.environ.get("SEEDSYNC_PRIVATE_TERMINAL_JOIN") == "1" else None
    return _canonical_terminal_target(target) if target else None


def _terminal_sizes(value: object) -> object:
    if isinstance(value, dict):
        return {key: str(item) if isinstance(key, str) and
                (key == "size" or key.endswith("_size")) and type(item) is int
                else _terminal_sizes(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_terminal_sizes(item) for item in value]
    return value


def emit_terminal(target: str, phase: str, details: dict[str, object], *, deduplicate: bool = False) -> None:
    selected = terminal_target()
    if selected is None or selected[0] != target:
        return
    with observe_phase(target, "terminal_" + phase):
        fingerprint = hashlib.sha256(_encode({key: value for key, value in details.items() if key != "poll"})).digest() \
            if deduplicate else None
        payload = {"thread": str(get_ident()), **cast(dict[str, object], _terminal_sizes(details))}
        _record(target, "terminal_" + phase, payload, _PRIVATE_TERMINAL_JOIN_LIMIT, fingerprint=fingerprint)


def _status_limit(target: str) -> int:
    if os.environ.get("SEEDSYNC_PRIVATE_TERMINAL_JOIN") == "1" and _canonical_terminal_target(target) is not None:
        return _PRIVATE_TERMINAL_JOIN_LIMIT
    return _PRIVATE_STATUS_JOIN_LIMIT


def emit_status(target: str, phase: str, details: dict[str, object]) -> None:
    if target == status_target():
        with observe_phase(target, phase):
            _record(target, phase, details, _status_limit(target))


def _warn(message: str) -> None:
    with suppress(Exception):
        _LOG.warning(message)


def _encode(record: dict[str, object]) -> bytes:
    return (json.dumps(record, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")


def _record(target: str, phase: str, details: dict[str, object], limit: int, *,
            fingerprint: bytes | None = None, end: bool = False) -> None:
    # One writer owns ordering, dedup and explicit stream termination.
    with _PRIVATE_STATUS_JOIN_LOCK:
        state = _PRIVATE_STATUS_JOIN_STATE
        pid = os.getpid()
        if state.get("pid") != pid:
            state.clear()
            state.update(pid=pid, count=0, size=0, stopped=False, fingerprints={})
        if state["stopped"]:
            return
        previous = cast(dict[str, bytes], state["fingerprints"])
        if fingerprint is not None:
            if state.get("pending_join_target") != target:
                state["pending_join_target"] = target
                previous.clear()
            if previous.get(phase) == fingerprint:
                return
        envelope = {"schema": _SCHEMA, "sequence": state["count"],
                    "monotonic_ns": str(time.monotonic_ns()), "wall_ns": str(time.time_ns()),
                    "target_ref": opaque_trace_correlation(target), "phase": phase}
        payload_metadata = {key: details[key] for key in envelope if key in details}
        record = {**details, **envelope}
        if payload_metadata:
            record["payload_metadata"] = payload_metadata
        data = _encode(record)
        size = cast(int, state["size"])
        if size + len(data) > limit - 512:
            data = _encode({"schema": _SCHEMA, "phase": "capture_limit",
                            "sequence": state["count"], "later_events_omitted": True})
            end = True
        try:
            if "path" not in state:
                path = os.path.join(os.environ["SEEDSYNC_PRIVATE_STATUS_JOIN_DIR"],
                                    "status-join-{}.jsonl".format(secrets.token_hex(12)))
                fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                os.close(fd)
                state["path"] = path
            with open(cast(str, state["path"]), "ab") as stream:
                stream.write(data)
            state.update(size=size + len(data), count=cast(int, state["count"]) + 1, stopped=end)
            if fingerprint is not None:
                previous[phase] = fingerprint
            return
        except Exception:
            state["stopped"] = True
    _warn("Private status join capture failed; coverage is incomplete")


def incomplete(target: str, phase: str) -> None:
    """End a selected stream when a required producer observation failed."""
    if target == status_target():
        try:
            _record(target, "capture_incomplete", {"failed_phase": phase}, _status_limit(target), end=True)
        except Exception:
            with _PRIVATE_STATUS_JOIN_LOCK:
                _PRIVATE_STATUS_JOIN_STATE["stopped"] = True
        _warn("Private status join capture incomplete; producer record failed")


@contextmanager
def observe_phase(target: str, phase: str) -> Iterator[None]:
    try:
        yield
    except Exception:
        incomplete(target, phase)


def _select_for_phase(phase: str) -> TerminalSelection | None:
    try:
        return terminal_target()
    except Exception:
        if (target := status_target()) is not None:
            incomplete(target, phase)
        return None


def _path_parts(path: str) -> list[str]:
    parts = path.split("/")
    return [] if "\\" in path or any(part in ("", ".", "..") for part in parts) else parts


def _find_leaf(root: _Node | None, parts: Sequence[str]) -> tuple[str, _Node | None]:
    node = root
    for part in parts:
        if node is None or not node.is_dir:
            return "absent", None
        matches = (child for child in node.iter_children() if child.name == part)
        node = next(matches, None)
        if node is None:
            return "absent", None
        if next(matches, None) is not None:
            return "ambiguous", None
    return ("present", node) if node is not None else ("absent", None)


def tree_snapshot(files: object, pair: str, path: str, *, pair_unknown: bool = False) -> dict[str, object]:
    """Observe only one emitted root and leaf. Count roots without keeping them."""
    parts = _path_parts(path)
    if not parts:
        return {"state": "unknown"}
    if not isinstance(files, (list, tuple)):
        return {"state": "unobserved"}
    roots = (item for item in files if isinstance(item, SystemFile)
             and item.path_pair_id == pair and item.name == parts[0])
    root = next(roots, None)
    root_count = 1 + sum(1 for _ in roots) if root is not None else 0
    state, node = ("ambiguous", None) if root_count > 1 else _find_leaf(root, parts[1:])
    if pair_unknown and state == "absent":
        state = "unknown"
    if isinstance(node, SystemFile):
        return {"state": state, "root_count": root_count, "size": node.size, "is_dir": node.is_dir}
    return {"state": state, "root_count": root_count}


def scan_tree_snapshot(scan: ScannerResult, pair: str, path: str) -> dict[str, object]:
    observation = tree_snapshot(
        scan.files, pair, path, pair_unknown=pair in getattr(scan, "unknown_path_pair_ids", set()),
    )
    fingerprints = getattr(scan, "unchanged_root_fingerprints_by_pair", {})
    if observation["state"] == "absent" and isinstance(fingerprints, dict) and path.split("/")[0] in fingerprints.get(pair, {}):
        return {"state": "unobserved", "reason": "fingerprint_only"}
    return observation


def _effective_node(state: str, node: object) -> dict[str, object]:
    if node is None:
        return {"state": state}
    mtime = getattr(node, "mtime_ns", None)
    return {"state": state, "size": getattr(node, "size", None),
            "mtime_ns": str(mtime) if type(mtime) is int else None,
            "is_dir": getattr(node, "is_dir", None),
            "staging": getattr(node, "is_staging", None),
            "staging_origin": getattr(node, "has_staging_origin", None),
            "collision": getattr(node, "has_staging_collision", None)}


def _model_root(model: Model, root_id: str) -> ModelFile | None:
    try:
        return model.get_file(root_id)
    except ModelError:
        return None


def _model_leaf(model: Model, root_id: str, parts: Sequence[str],
                page_record: Callable[[ModelFile], object] | None = None, *, api: bool = False) -> dict[str, object]:
    state, node = _find_leaf(_model_root(model, root_id), parts)
    if node is None:
        return {"state": state}
    if api:
        record = page_record(node) if page_record is not None else None
        if not isinstance(record, dict):
            return {"state": "unknown"}
        return {"state": state, "local_size": record.get("local_size"), "remote_size": record.get("remote_size")}
    return {"state": state, "local_size": node.local_size, "remote_size": node.remote_size,
            "local_present": node.local_present, "model_state": getattr(node.state, "name", None)}


class EffectiveBuildObservation:
    """Inputs and model views for the same selected source across one build."""

    def __init__(self, selection: TerminalSelection, parts: list[str]):
        self._target, pair, _ = selection
        self.root_id = ModelFile.build_file_id(parts[0], pair)
        self._parts = parts[1:]
        self._join = str(time.monotonic_ns())
        self._input: dict[str, object]
        self._missing_inputs("root_unobserved")

    @classmethod
    def start(cls) -> EffectiveBuildObservation | None:
        selected = _select_for_phase("terminal_effective_build")
        if selected is not None:
            with observe_phase(selected[0], "terminal_effective_build"):
                parts = _path_parts(selected[2])
                return cls(selected, parts) if parts else None
        return None

    def _missing_inputs(self, reason: str) -> None:
        self._input = {"selection": reason, **{
            f"{side}_{level}": {"state": "unknown"}
            for side in ("remote", "local", "active") for level in ("root", "leaf")
        }}

    def observe_inputs(
            self, remote: SystemFile | None, local: SystemFile | None, active: SystemFile | None, reason: str,
    ) -> None:
        try:
            if reason == "cached_unknown":
                self._missing_inputs(reason)
                return
            self._input = {"selection": reason}
            for side, node in (("remote", remote), ("local", local), ("active", active)):
                self._input[side + "_root"] = _effective_node("present" if node is not None else "absent", node)
                self._input[side + "_leaf"] = _effective_node(*_find_leaf(node, self._parts))
        except Exception:
            self._missing_inputs("observation_failed")

    def live_snapshot(self, model: Model, page_record: Callable[[ModelFile], object] | None) -> dict[str, object]:
        leaf = _model_leaf(model, self.root_id, self._parts, page_record, api=True)
        if leaf["state"] == "present":
            leaf["basis"] = "child_api_live"
        return {"version": getattr(model, "version", None), "leaf": leaf}

    def built(self, model: Model, before: dict[str, object], local_scan: object, remote_scan: object) -> None:
        emit_terminal(self._target, "effective_build", {
            "join": self._join, **self._input, **_scan_join_fields(local_scan, remote_scan),
            "built_version": getattr(model, "version", None),
            "built_leaf": _model_leaf(model, self.root_id, self._parts), "before": before,
        })

    def published(self, after: dict[str, object]) -> None:
        emit_terminal(self._target, "effective_after", {"join": self._join, "after": after})

    def incomplete(self, phase: str) -> None:
        incomplete(self._target, phase)


def _scan_join_fields(local: object, remote: object, *, infix: str = "") -> dict[str, object]:
    return {
        f"{side}{infix}_{key}": value
        for side, scan in (("local", local), ("remote", remote))
        for key, value in (("session", trace_session_digest(getattr(scan, "session_token", None))),
                           ("generation", getattr(scan, "generation", None)))
    }


def _scan_fields(scan: ScannerResult, pair: str, tree: dict[str, object]) -> dict[str, object]:
    return {
        "scan_session": trace_session_digest(getattr(scan, "session_token", None)),
        "generation": getattr(scan, "generation", None), "failed": getattr(scan, "failed", None),
        "final": getattr(scan, "is_scan_final", None), "progress": getattr(scan, "is_progress", None),
        "pair_completed": pair in getattr(scan, "completed_path_pair_ids", set()),
        "root_count": tree.get("root_count", 0), "root_size": tree.get("size"), "selected_tree": tree,
    }


def record_scan(scan: ScannerResult | None, side: str = "local") -> None:
    selected = terminal_target()
    if selected is None or scan is None:
        return
    target, pair, name = selected
    try:
        scanned = pair in getattr(scan, "scanned_path_pair_ids", set())
        unknown = pair in getattr(scan, "unknown_path_pair_ids", set())
        if scanned or unknown:
            tree = scan_tree_snapshot(scan, pair, name)
            emit_terminal(target, side + "_scan_intake", {
                **_scan_fields(scan, pair, tree),
                "scan_started_at": str(getattr(scan, "scan_started_at", None)),
                "pair_scanned": scanned, "pair_unknown": unknown, "root_is_dir": tree.get("is_dir"),
                "producer_physical_identity": "not_captured",
            })
    except Exception:
        incomplete(target, "terminal_" + side + "_scan_intake")


def scan_observer(
        side: str, selected: TerminalSelection | None,
) -> Callable[[ScannerResult, Optional[str], str, Optional[set[str]]], None] | None:
    if selected is None:
        return None
    target, pair, name = selected

    def observe(event: ScannerResult, pair_id: Optional[str], decision: str, protected: Optional[set[str]]) -> None:
        with observe_phase(target, "terminal_scan_event"):
            if pair_id != pair and (pair_id is not None or pair not in event.scanned_path_pair_ids and
                                    pair not in event.unknown_path_pair_ids):
                return
            source = getattr(event, "diagnostic_terminal_source", None)
            tree = scan_tree_snapshot(event, pair, name)
            fields = _scan_fields(event, pair, tree)
            if source is not None or tree["state"] != "absent" or fields["final"] or fields["pair_completed"]:
                emit_terminal(target, "scan_event", {
                    **fields, "decision": decision, "side": side, "source": source,
                    "root_protected": name.split("/", 1)[0] in protected if protected is not None else None,
                })

    return observe


def retained_snapshot(
        model: Model, page_record: Callable[[ModelFile], object] | None,
        source_roots: Callable[[str, str], Mapping[str, Optional[SystemFile]]],
        selected: TerminalSelection,
) -> dict[str, object]:
    """Observe retained sources and the selected API record in the caller's snapshot."""
    _, pair, path = selected
    parts = _path_parts(path)
    if not parts:
        return {side: {"state": "unknown"} for side in ("local", "remote", "model_view")}
    root_id = ModelFile.build_file_id(parts[0], pair)
    roots = source_roots(pair, root_id)
    result = {
        side: tree_snapshot([roots[side]] if roots[side] is not None else [], pair, path)
        if side in roots else {"state": "unknown"}
        for side in ("local", "remote")
    }
    view = _model_leaf(model, root_id, parts[1:], page_record, api=True) if page_record else {"state": "unknown"}
    view["basis"] = "child_api_live" if len(parts) > 1 else "root_api_live"
    return {**result, "model_view": view}


def record_retained(target: str, snapshot: dict[str, object], local_scan: object, remote_scan: object) -> None:
    emit_terminal(target, "retained_sources", {**_scan_join_fields(local_scan, remote_scan, infix="_input"), **snapshot})


def model_snapshot(model: Model, target: str) -> dict[str, object]:
    try:
        item = _model_root(model, target)
        if item is None:
            return {"present": False}
        return {"present": True, "state": getattr(item.state, "name", "unknown"),
                "pair_ref": opaque_trace_correlation(item.path_pair_id), "version": model.version}
    except Exception:
        return {"present": None}


def record_model_join(target: str, phase: str, candidate: Model, live: Model, **details: object) -> None:
    try:
        emit_status(target, phase, {**details, "candidate": model_snapshot(candidate, target),
                                   "live": model_snapshot(live, target)})
    except Exception:
        incomplete(target, phase)


def _status_rows(statuses: Iterable[LftpJobStatus], target: str) -> tuple[list[dict[str, object]], bool]:
    rows: list[dict[str, object]] = []
    for status in statuses:
        if getattr(status, "file_id", None) != target:
            continue
        if len(rows) == 32:
            return rows, True
        job = getattr(status, "job_correlation", None)
        transfer = getattr(status, "total_transfer_state", None)

        def number(name: str) -> Optional[int]:
            value = getattr(transfer, name, None)
            return value if type(value) is int else None

        presence = getattr(status, "record_field_presence", {})
        shape = getattr(status, "record_shape", "none")
        kind = getattr(getattr(status, "type", None), "value", None)
        local, remote = number("size_local"), number("size_remote")
        rows.append({
            "job": job if isinstance(job, str) and len(job) == 25 and job.startswith("lftp-job:") and
            all(c in "0123456789abcdef" for c in job[9:]) else None,
            "state": "running" if status.state == LftpJobStatus.State.RUNNING else
            "queued" if status.state == LftpJobStatus.State.QUEUED else "unknown",
            "job_type": kind if kind in ("get", "pget", "mirror") else "unknown",
            "record_shape": shape if shape in ("at", "got", "none") else "unknown",
            "field_presence": {key: presence.get(key) is True for key in ("bytes", "percent", "speed", "eta")}
            if isinstance(presence, dict) else None,
            "parsed_local_size": str(local) if local is not None else None,
            "parsed_remote_size": str(remote) if remote is not None else None,
            "parsed_percent": number("percent_local"), "parsed_speed": number("speed"), "parsed_eta": number("eta"),
        })
    return rows, False


def record_status_intake(
        target: str, details: dict[str, object], *, previous: Iterable[LftpJobStatus],
        raw: Iterable[LftpJobStatus], filtered: Iterable[LftpJobStatus],
) -> None:
    snapshots = {name: _status_rows(statuses, target)
                 for name, statuses in (("previous", previous), ("raw", raw), ("filtered", filtered))}
    emit_status(target, "status_intake", {
        **details, **{name: rows for name, (rows, _) in snapshots.items()},
        "rows_capped": any(capped for _, capped in snapshots.values()),
    })


def contains_pending(selection: TerminalSelection, entries: Iterable[tuple[str, Optional[str], object]]) -> bool:
    _, pair, name = selection
    return any(entry_pair == pair and entry_name == name for entry_name, entry_pair, _ in entries)


def _adopted_source(sources: Mapping[str, object], target: str) -> tuple[object, object, object]:
    source = sources.get(target)
    return source if isinstance(source, tuple) and len(source) == 3 else (None, None, None)


def record_local_adoption(
        scan: object, accepted: object, mode: object,
        local_source: Callable[[str], Optional[SystemFile]] | None,
) -> None:
    if (selected := terminal_target()) is None:
        return
    target, pair, name = selected
    with observe_phase(target, "terminal_local_adoption"):
        present, match = None, None
        if isinstance(accepted, dict):
            present = target in accepted
            root, session, generation = _adopted_source(accepted, target)
            if local_source is not None:
                with observe_phase(target, "terminal_regular_builder"):
                    match = local_source(target) is root if root is not None else None
                    emit_terminal(target, "regular_builder", {
                        "source_present": isinstance(root, SystemFile),
                        "source_regular": not root.is_dir if isinstance(root, SystemFile) else None,
                        "source_session": trace_session_digest(session) if root is not None else None,
                        "source_generation": generation if root is not None else None,
                        "builder_object_match": match,
                    }, deduplicate=True)
            if not isinstance(root, SystemFile) or root.is_dir:
                match = None
        elif isinstance(accepted, (list, tuple, set, frozenset)):
            present = any(isinstance(item, SystemFile) and item.path_pair_id == pair and item.name == name
                          for item in accepted)
        if pair in getattr(scan, "scanned_path_pair_ids", set()):
            emit_terminal(target, "local_adoption", {
                "mode": mode, "root_present": present, "generation": getattr(scan, "generation", None),
                "scan_session": trace_session_digest(getattr(scan, "session_token", None)),
                "regular_builder_object_match": match,
            })


_SCOPED_STATES = frozenset({"default", "deleted", "stopped", "queued", "downloading", "downloaded", "extracting",
                            "extracted", "validating", "validated", "corrupt", "moving", "move_failed"})


def record_scoped_sse(scope: Optional[str], event: str, payload: Mapping[str, object], rendered: str,
                      **lineage: object) -> None:
    selected = _select_for_phase("terminal_scoped_sse_produced")
    if selected is None or scope != selected[1]:
        return
    target = selected[0]
    with observe_phase(target, "terminal_scoped_sse_produced"):
        records, removed = payload.get("records"), payload.get("removed_file_ids")
        matches = [record for record in records if isinstance(record, dict) and record.get("file_id") == target
                   and record.get("path_pair_id") == scope] if isinstance(records, list) else []
        record = matches[0] if len(matches) == 1 else {}
        state = record.get("state")
        data = rendered.encode("utf-8")
        emit_terminal(target, "scoped_sse_produced", {
            **lineage, "event": event if event in ("model-page", "model-invalidate", "model-reset") else "other",
            "bytes_sha256": hashlib.sha256(data).hexdigest(), "bytes_length": len(data), "target_count": len(matches),
            "target_removed": target in removed if isinstance(removed, list) else None,
            "state": state if isinstance(state, str) and state in _SCOPED_STATES else None,
            "local_size": record.get("local_size") if type(record.get("local_size")) is int else None,
            "transferred_size": record.get("transferred_size") if type(record.get("transferred_size")) is int else None,
            "download_progress": record.get("download_progress"),
        })


def _nofollow(path: str) -> dict[str, object]:
    try:
        value = os.lstat(path)
        return {"present": True, "device": str(value.st_dev), "inode": str(value.st_ino),
                "mode": stat.S_IFMT(value.st_mode), "size": str(value.st_size)}
    except FileNotFoundError:
        return {"present": False}
    except OSError:
        return {"present": None}


_MOVE_CALLERS = frozenset({"run_reserved_automatic_move", "_update_once_impl", "_finalize_staging_child",
                           "__queue_collision_preflight", "__process_commands_impl"})


class ScopedMoveObservation:
    """Correlate the before and after identities of one selected move."""

    def __init__(self, target: str):
        self._target = target
        self._operation = secrets.token_hex(8)
        self._paths: Optional[tuple[str, str]] = None

    @classmethod
    def start(cls, name: str, pair: Optional[str], *,
              automatic: bool, collision_proof: bool) -> ScopedMoveObservation | None:
        selected = _select_for_phase("terminal_move_begin")
        if selected is None or (selected[1], selected[2]) != (pair, name):
            return None
        with observe_phase(selected[0], "terminal_move_begin"):
            observation = cls(selected[0])
            # start() is called by the staging move wrapper.
            caller = sys._getframe(2).f_code.co_name
            observation._emit("move_begin", owner=caller if caller in _MOVE_CALLERS else "other",
                              automatic_boundary=automatic, collision_proof=collision_proof)
            return observation
        return None

    def _emit(self, phase: str, **facts: object) -> None:
        with observe_phase(self._target, "terminal_" + phase):
            if phase != "move_begin":
                source, destination = (_nofollow(path) for path in self._paths) if self._paths else (None, None)
                facts.update(source=source, destination=destination)
            emit_terminal(self._target, phase, {"operation": self._operation, **facts})

    def observe_paths(self, source: str, destination: str) -> None:
        self._paths = source, destination
        self._emit("move_identity_before")

    def finish(self, result: Optional[Enum]) -> None:
        self._emit("move_result", result=result.name if result is not None else None, exception=result is None)
