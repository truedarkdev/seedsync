"""Bounded diagnostic views of one joint reconciliation. No publication authority."""

import json
from itertools import islice

from common.breadcrumb_trace import model_trace_enabled, opaque_trace_correlation
from model import ModelFile
from system import SystemFile

from .reconciliation import ReconciledScan, RootKey, ScanSideState
from .scanner_process import _record_root_shape_breadcrumb


_LIMIT = 8
_GROUP = (set, frozenset, list, tuple)


def _identity(file_id: object) -> RootKey | None:
    if not isinstance(file_id, str) or not 0 < len(file_id) <= 2048:
        return None
    try:
        value = json.loads(file_id)
    except ValueError:
        value = None
    if isinstance(value, list) and len(value) == 2 and all(isinstance(part, str) for part in value) and value[1]:
        pair, name = value
        return (pair, name) if ModelFile.build_file_id(name, pair) == file_id else None
    return None, file_id


def _sample(pending: object, current: object, handed_off: object) -> tuple[dict[RootKey, str], bool]:
    """Decode and anonymize once for all boundaries, keeping pending roots first."""
    selected = {}
    omitted = False
    for index, group in enumerate((pending, current, handed_off)):
        if not isinstance(group, _GROUP):
            continue
        omitted |= len(group) > _LIMIT
        for item in islice(group, _LIMIT + 1):
            if index == 0:
                if not (isinstance(item, tuple) and len(item) >= 2 and isinstance(item[0], str)
                        and (item[1] is None or isinstance(item[1], str))):
                    continue
                item = ModelFile.build_file_id(item[0], item[1])
            key = _identity(item)
            if key is not None and key not in selected:
                if len(selected) == _LIMIT:
                    return selected, True
                selected[key] = opaque_trace_correlation(item)
    return selected, omitted


def _state(side: ScanSideState, pair: str | None) -> str:
    if pair in side.incomplete:
        return "incomplete"
    return "complete" if pair in side.completed else "unknown"


def _entry(side: ScanSideState, key: RootKey) -> str:
    if key not in side.authority:
        return "absent_" + _state(side, key[0])
    root = side.authority[key]
    if root is None:
        return "known_none"
    return "present" if isinstance(root, SystemFile) and (root.path_pair_id, root.name) == key else "malformed"


def record_reconciliation(
        trace: object, scan: ReconciledScan, local_result: object, remote_result: object,
        pending: object, current: object, handed_off: object,
) -> None:
    local, remote = scan.local, scan.remote
    if local is None or remote is None:
        return
    try:
        if not model_trace_enabled(trace, "scan.root_shape"):
            return
        selected, omitted = _sample(pending, current, handed_off)
        results = (remote_result, local_result)
        generations = (getattr(result, "generation", None) for result in results)
        generation = max((n for n in generations if type(n) is int), default=0)
        session = next((s for result in results if isinstance(s := getattr(result, "session_token", None), str)), None)
        record = getattr(trace, "record", None)
        facts = {key: {
            "schema": "scan.root_shape.v1", "scanner_side": "local", "generation": generation,
            "topology_sampled": False, "postmove_reconcile_omitted": omitted, "selected_root_ref": ref,
            "local_input_entry": _entry(local, key), "local_pair_state": _state(local, key[0]),
            "remote_pair_state": _state(remote, key[0]),
        } for key, ref in selected.items()}

        def emit(phase: str, left: list[SystemFile], right: list[SystemFile]) -> None:
            for side, roots in (("local", left), ("remote", right)):
                _record_root_shape_breadcrumb(
                    trace, roots, phase.endswith("output"), "joint_reconciler", "model_updater",
                    scanner_side=side, generation=generation, session_token=session, progressive=True,
                    phase=phase, flow_id="joint-reconciler:" + side,
                )
            if callable(record) and facts:
                present = set(selected).intersection((root.path_pair_id, root.name) for root in left)
                for key, details in facts.items():
                    record("model_updater", "root_shape", dict(
                        details, phase=phase, postmove_reconcile_phase=phase, local_member=key in present,
                    ), stage="remote_scanner_stream", event_type="diagnostic", trace_scope="aggregate",
                        category="scan.root_shape", level="info", corr_id=selected[key],
                        flow_id=opaque_trace_correlation("joint-reconciler:local"))

        inputs = list(local.snapshot.values()), list(remote.snapshot.values())
        emit("reconcile_delta_input", *inputs)
        if scan.plan.final and scan.plan.required:
            def touched(roots: list[SystemFile]) -> list[SystemFile]:
                return [root for root in roots if (root.path_pair_id, root.name) in scan.touched]

            emit("reconcile_delta_output", touched(scan.local_files), touched(scan.remote_files))
            emit("reconcile_final_input", *inputs)
            emit("reconcile_final_output", scan.local_files, scan.remote_files)
        else:
            emit("reconcile_delta_output", scan.local_files, scan.remote_files)
    except Exception:
        # A dropped diagnostic must never invalidate the reconciled result.
        return
