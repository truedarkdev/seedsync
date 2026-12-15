# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Observe root selection, local proofs and lifecycle changes without changing scanner decisions."""

from __future__ import annotations

from contextlib import suppress
from .scan.publication import scan_pair_count

import json
import time
from itertools import islice
from datetime import datetime, timezone
from typing import Callable, Iterable, Mapping, Optional, Sequence, TYPE_CHECKING

from common.breadcrumb_trace import model_trace_enabled as _breadcrumb_effectively_enabled
from common.breadcrumb_trace import opaque_trace_correlation, trace_session_digest
from common.breadcrumb_trace import safe_lftp_poll_correlation as _safe_lftp_status_poll_correlation
from common.root_progress_trace import (
    count_bucket,
)
from lftp import LftpJobStatus
from model import ModelFile
from system import SystemFile

from . import private_observation
from .scan import ScannerResult
from .scan.progressive import _ProgressiveScanAccumulator
from .scan.trace_targets import (
    SCAN_ROOT_LIMIT as _SCAN_ADOPTION_TRACE_ROOT_SAMPLE_LIMIT,
)

from . import update_timing

if TYPE_CHECKING:
    from .controller import Controller


_SCAN_ADOPTION_TRACE_CATEGORY = "scan.adoption"


def _record_selected_root_scan_join(
        controller: "Controller", scan: object, *, side: str,
        pending_targets: object,
        local_scan_mode: object = None, accepted_local_roots: object = None,
        selected_root_targets: object = (),
        local_source: Callable[[str], Optional[SystemFile]] | None = None,
) -> None:
    """Join an accepted scan's opaque session identity to selected roots, boundedly."""
    if side == "local" and accepted_local_roots is not None:
        private_observation.record_local_adoption(scan, accepted_local_roots, local_scan_mode, local_source)
    if scan is None:
        return
    try:
        if not update_timing._controller_breadcrumb_effectively_enabled(controller, "scan.authority", "info"):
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
                not isinstance(pending_targets, (set, frozenset, list, tuple)):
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
        return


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
    for status in getattr(getattr(controller, "_lftp_status", None), "rows", ()) or ():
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
        if not update_timing._controller_breadcrumb_effectively_enabled(controller, "scan.authority", "info"):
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
        return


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
    if not update_timing._controller_breadcrumb_effectively_enabled(controller, _SCAN_ADOPTION_TRACE_CATEGORY, "info"):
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
    if not update_timing._controller_breadcrumb_effectively_enabled(controller, "scan.root_shape", "info"):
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
    def pair_ids(attribute: str) -> set[str]:
        return set().union(*(getattr(event, attribute, None) or set() for event in events))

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
_SCAN_MARKER_TRACE_CATEGORY = "scan.result"


def _record_scan_marker_breadcrumb(
        controller: "Controller", side: str, details: dict[str, object],
) -> None:
    """Record aggregate unchanged-root marker provenance after the hot gate."""
    if not update_timing._controller_breadcrumb_effectively_enabled(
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


def record_scan_result_attribution(diagnostics, source: str, result: ScannerResult) -> None:
    if source not in ("local", "remote", "active") or diagnostics is None:
        return
    with suppress(Exception):
        if diagnostics.is_enabled():
            diagnostics.increment(f"{source}_scan_result_observations")
            diagnostics.set_gauges({
                f"{source}_scan_result_root_count": len(result.files),
                f"{source}_scan_result_scanned_pair_count": scan_pair_count(result, "scanned_path_pair_ids"),
                f"{source}_scan_result_completed_pair_count": scan_pair_count(result, "completed_path_pair_ids"),
                f"{source}_scan_result_unknown_pair_count": scan_pair_count(result, "unknown_path_pair_ids"),
            })
