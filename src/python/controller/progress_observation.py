# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Correlate transport status, active deltas and queue overlays with progress publication."""

from __future__ import annotations

import time
from contextlib import suppress
from itertools import islice
from typing import Callable, Iterable, Mapping, Optional, Sequence, TYPE_CHECKING, cast

from common.breadcrumb_trace import model_trace_enabled as _breadcrumb_effectively_enabled
from common.breadcrumb_trace import opaque_trace_correlation
from common.breadcrumb_trace import safe_lftp_poll_correlation as _safe_lftp_status_poll_correlation
from common.root_progress_trace import (
    count_bucket,
    eta_bucket,
    percent_bucket,
    root_progress_tracer,
    scalar_percent,
    speed_bucket,
)
from model.transfer import TransferStatus
from model import Model, ModelFile

from . import poll_trace, private_observation
from .lftp_status_intake import (
    LFTP_STATUS_SOURCES as _COMPLETION_GATE_LFTP_SOURCES, LftpStatusIntake,
)
from .status_observation import (
    COUNT_LIMIT as _LFTP_STATUS_TRACE_COUNT_LIMIT,
    WARNING_OUTCOMES as _LFTP_STATUS_TRACE_WARNING_OUTCOMES,
    StatusObservation, failure_reason as _lftp_status_poll_failure_reason, record_sample, trace_level,
)

from . import update_timing

if TYPE_CHECKING:
    pass


_ACTIVE_DELTA_REJECTION_CORRELATION_TARGET_LIMIT = 16
_ACTIVE_DELTA_REJECTION_CORRELATION_COUNT_LIMIT = 128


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
        "retry_active": bool(getattr(getattr(controller, "_lftp_status", None), "retry_active", False)),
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
    status_future_state = getattr(controller, "_lftp_status_future_state", None)
    if callable(status_future_state):
        result["future_state"] = status_future_state()
    if isinstance(poll_decision, Mapping):
        result["poll_decision"] = dict(poll_decision)
    return result


def _active_delta_poll_decision_diagnostics(
        controller: object, model_builder: object, latest_active_scan: object,
        *, poll_due: bool, poll_due_reason: Optional[str] = None,
) -> dict[str, object]:
    """Capture fixed pre-scan poll inputs only after the model.progress gate."""
    last_statuses = getattr(getattr(controller, "_lftp_status", None), "rows", ()) or ()
    try:
        active_scan_count = len(getattr(latest_active_scan, "files", ()) or ())
    except TypeError:
        active_scan_count = 0
    idle_authoritative = bool(getattr(getattr(controller, "_lftp_status", None), "idle_authoritative", False))
    next_poll_present = getattr(getattr(controller, "_lftp_status", None), "next_poll_at", None) is not None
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


def observe_file_check(controller: object, key: str, sequence: int, reason: str) -> None:
    """Report only the evaluated decision. Never re-read the transfer or file."""
    with suppress(Exception):
        trace = getattr(controller, "queue_events").trace()
        trace.exclusion(key, "queue_file_observation", {
            "schema": "queue.file_observation.v1", "reason": reason,
        }, flow_id=getattr(controller, "events").flow(key, sequence))


def _pending_queue_attempts(controller: object) -> Mapping:
    read = getattr(controller, "_pending_queue_attempts", None)
    pending = read() if callable(read) else None
    return pending if isinstance(pending, Mapping) else {}


def _queue_flow_ids_for_files(
        controller: object, file_ids: Iterable[object],
) -> list[str]:
    """Resolve opaque Queue flows from currently pending Queue dispatches."""
    pending = _pending_queue_attempts(controller)
    flow_factory = getattr(getattr(controller, "events", None), "flow", None)
    if not pending or not callable(flow_factory):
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
    if not update_timing._controller_breadcrumb_effectively_enabled(controller, category, "info"):
        return
    pending = _pending_queue_attempts(controller)
    recorder = getattr(getattr(controller, "events", None), "record", None)
    if not pending or not callable(recorder):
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
    flow_factory = getattr(getattr(controller, "events", None), "flow", None)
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


def record_poll_consumption(controller: object, model: Model, intake: LftpStatusIntake) -> str | None:
    """Join optional lineage to this accepted result, never to the next tick."""
    if not intake.observation.completed:
        return None
    with suppress(Exception):
        if not _lftp_status_lineage_trace_enabled(controller):
            return None
        read = getattr(controller, "_take_lftp_status_poll_correlation", None)
        token = _safe_lftp_status_poll_correlation(read()) if callable(read) else None
        details = {"source": intake.source, "fresh": intake.fresh, "healthy": intake.healthy}
        _record_lftp_poll_join_breadcrumb(controller, token, "status_consumed", details)
        _record_progress_lineage(controller, token, "status_consume", details)
        if token is not None:
            def published(global_version: int, scope_version: int) -> None:
                _record_progress_lineage(controller, token, "model_mutation", {
                    "outcome": "mutated", "model_version": global_version, "scope_version": scope_version,
                })
            model.set_version_publication_callback(published)
        return token
    return None


def record_private_poll(
        intake: LftpStatusIntake, prior: Sequence[TransferStatus], filtered: Sequence[TransferStatus],
        correlation: str | None, backend: object, epoch: int | None, retry: bool,
) -> str | None:
    with suppress(Exception):
        target = private_observation.status_target()
        if target:
            delay = intake.retry_delay
            with private_observation.observe_phase(target, "status_intake"):
                private_observation.record_status_intake(target, {
                    "poll": correlation, "poll_timing": "intake_only",
                    "job_process_pid": "unavailable", "job_exit": "unavailable", "epoch": epoch,
                    "source": intake.source, "fresh": intake.fresh, "healthy": intake.healthy,
                    "retry_active": retry,
                    "scheduled_retry_ms": int(delay.total_seconds() * 1000) if delay is not None else None,
                    "failure_reason": _lftp_status_poll_failure_reason(backend, intake.observation.error)
                    if delay is not None else None,
                }, previous=prior, raw=intake.rows, filtered=filtered)
        return target
    return None


def _lftp_status_lineage_trace_enabled(controller: object) -> bool:
    context = getattr(controller, "_Controller__context", None)
    return poll_trace.enabled(getattr(context, "breadcrumb_trace", None), _breadcrumb_effectively_enabled)


def _record_progress_lineage(
        controller: object, correlation: object, phase: str, details: Optional[Mapping[str, object]] = None,
) -> None:
    try:
        trace = getattr(getattr(controller, "_Controller__context", None), "breadcrumb_trace", None)
        poll_trace.record(trace, correlation, phase, details)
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
    if safe_correlation is None or not update_timing._controller_breadcrumb_effectively_enabled(controller, category, "info"):
        return
    try:
        controller.events.record(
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
_LFTP_STATUS_TRACE_CATEGORY = "transfer.lftp"
_LFTP_STATUS_MEMBERSHIP_TRACE_CATEGORY = "transfer.lftp.membership"
_LFTP_STATUS_TRACE_STAGE = "lftp_status"
_LFTP_STATUS_TRACE_CORRELATION = "lftp-status-aggregate"


def _lftp_status_trace_category(controller: object, level: str) -> Optional[str]:
    """Select the enabled legacy or status-specific model inlet category."""
    if update_timing._controller_breadcrumb_effectively_enabled(controller, _LFTP_STATUS_TRACE_CATEGORY, level):
        return _LFTP_STATUS_TRACE_CATEGORY
    if update_timing._controller_breadcrumb_effectively_enabled(controller, "transfer.lftp.status", level):
        return "transfer.lftp.status"
    return None


def _record_lftp_status_sample_lineage(
        controller: object, statuses: Sequence[object], poll_correlation: object,
) -> None:
    """Link one unambiguous LFTP record to model-progress lineage.

    This consumer is deliberately gated by ``model.progress`` rather than
    ``transfer.lftp``. Aggregate transfer breadcrumbs may be disabled while
    the model lineage still needs its one-record provenance sample.
    """
    if not update_timing._controller_breadcrumb_effectively_enabled(controller, "model.progress", "debug"):
        return
    safe_poll_correlation = _safe_lftp_status_poll_correlation(poll_correlation)
    if safe_poll_correlation is None or len(statuses) != 1:
        return
    try:
        epoch = getattr(controller, "_Controller__progress_publication_epoch", None)
        _record_progress_lineage(
            controller, safe_poll_correlation, "status_sample", {
                **record_sample(statuses[0]),
                "lifecycle_epoch": epoch if type(epoch) is int and epoch >= 0 else None,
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
    level = trace_level(source, healthy)
    trace_category = _lftp_status_trace_category(controller, level)
    if trace_category is None:
        return
    recorder = getattr(getattr(controller, "events", None), "record", None)
    if not callable(recorder):
        return
    try:
        safe_poll_correlation = _safe_lftp_status_poll_correlation(poll_correlation)
        observation = StatusObservation(
            source, fresh, healthy, safe_poll_correlation,
            getattr(controller, "_Controller__progress_publication_epoch", None), raw_status_count,
        )
        details = observation.details(
            statuses, backend, getattr(controller, "_lftp_status", None), failure_reason, poll_error,
        )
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
    if not update_timing._controller_breadcrumb_effectively_enabled(
            controller, _LFTP_STATUS_MEMBERSHIP_TRACE_CATEGORY, level,
    ):
        return
    try:
        recorder = getattr(getattr(controller, "events", None), "record", None)
        def view(statuses: Sequence[object], malformed_ids: set[str]) -> dict[object, list[object]]:
            rows: dict[object, list[object]] = {}
            for status in statuses:
                try:
                    file_id, candidate_job, state = (getattr(status, key, None) for key in ("file_id", "job_correlation", "state"))
                    valid_job = type(candidate_job) is str and candidate_job.startswith("lftp-job:") and len(candidate_job) == 25 and all(c in "0123456789abcdef" for c in candidate_job[9:])
                    state_name = "queued" if state is TransferStatus.State.QUEUED else "running" if state is TransferStatus.State.RUNNING else "invalid"
                    key = file_id if type(file_id) is str and file_id and valid_job and state_name != "invalid" else None
                except Exception:
                    candidate_job, valid_job, state_name, key = None, False, "invalid", None
                row = rows.setdefault(key, [0, False, set(), set(), key is None, key in malformed_ids])
                row[0] += 1
                row[1] |= key is not None and key not in malformed_ids and state_name == "running"
                cast(set[str], row[2]).add(state_name)
                cast(set[str], row[3]).add(candidate_job if valid_job else "unknown")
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
                if before is None and current is not None:
                    transition = "added"
                elif before is not None and current is None:
                    transition = "removed"
                elif "invalid" in bc or "invalid" in cc:
                    transition = "invalid"
                elif bj != cj:
                    transition = "replaced"
                elif rm and not fm:
                    transition = "malformed" if "malformed" in cc else "filtered"
                elif bs == ["queued"] and cs == ["running"]:
                    transition = "queued_to_running"
                elif bs == ["running"] and cs == ["queued"]:
                    transition = "running_to_queued"
                elif bc != cc:
                    transition = next((x for x in ("duplicate", "malformed") if x in bc or x in cc), "classified")
                else:
                    transition = "active_changed"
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
                details: dict[str, object] = {"schema": "lftp_status_membership.v2", "phase": "status_membership", "chunk_index": chunk_index, "chunk_count": chunk_count, "transition_count": len(tokens), "transition_set_digest": opaque_trace_correlation("|".join(tokens)), "source": source, "fresh": bool(fresh), "healthy": bool(healthy), "idle_authoritative": bool(getattr(getattr(controller, "_lftp_status", None), "idle_authoritative", False)), "raw_status_count": min(len(raw_statuses), _LFTP_STATUS_TRACE_COUNT_LIMIT), "raw_status_count_overflow": len(raw_statuses) > _LFTP_STATUS_TRACE_COUNT_LIMIT, "filtered_status_count": min(len(filtered_statuses), _LFTP_STATUS_TRACE_COUNT_LIMIT), "filtered_status_count_overflow": len(filtered_statuses) > _LFTP_STATUS_TRACE_COUNT_LIMIT, "poll_correlation": safe_poll, "transitions": tokens[chunk_index * 16:(chunk_index + 1) * 16]}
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
        epoch = getattr(controller, "_Controller__progress_publication_epoch", None)
        origin = controller._lftp_status.origin(epoch)
        if origin is not None:
            return {"input_correlation": _safe_lftp_status_poll_correlation(origin.poll),
                    "status_age_ms": max(0, (time.monotonic_ns() - origin.accepted_ns) // 1_000_000),
                    "input_epoch": epoch}
    except Exception:
        pass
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
    return state in (TransferStatus.State.QUEUED, TransferStatus.State.RUNNING)
