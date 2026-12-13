"""Read controller pressure without taking ownership of the sampled state."""

from __future__ import annotations

import time
from contextlib import contextmanager
from collections.abc import Callable, Iterator, Sized
from datetime import datetime
from functools import cache
from queue import Queue
from common.diagnostic_observation import ObservationLock, diagnostic_section, try_observe, utc_sample_time
from common.breadcrumb_trace import breadcrumb_effectively_enabled
from common.performance_diagnostics import (
    DURATION_CONTROLLER_PROCESS, PerformanceDiagnosticsCollector, StageTimer, begin_optional_duration,
    finish_optional_duration,
)
from common.root_progress_trace import duration_bucket
from lftp import LftpJobStatus
from model import Model

from .controller_persist import ControllerPersist
from .memory_monitor import ControllerMemoryMonitor
from .poll_trace import record


STATUS_SCAN_LIMIT = 10_000


@contextmanager
def observe_cycle(context: object, correlation: str | None) -> Iterator[StageTimer]:
    diagnostics = getattr(context, "performance_diagnostics", None)
    started_ns = time.monotonic_ns()
    started = begin_optional_duration(diagnostics, DURATION_CONTROLLER_PROCESS)
    timer = StageTimer(diagnostics)
    try:
        yield timer
    finally:
        timer.finish()
        trace = getattr(context, "breadcrumb_trace", None)
        if correlation and breadcrumb_effectively_enabled(trace, "model.progress", "debug"):
            elapsed_ms = max(0, (time.monotonic_ns() - started_ns) // 1_000_000)
            record(trace, correlation, "updater_decision", {"controller_cycle_duration_bucket": duration_bucket(elapsed_ms)})
        finish_optional_duration(diagnostics, DURATION_CONTROLLER_PROCESS, started)


def status_counts(
        statuses: list[LftpJobStatus] | None, expires_at: datetime | None, healthy: bool, retained_empty: bool,
        pending: bool, read_membership: Callable[[list[LftpJobStatus]], Iterator[LftpJobStatus.State | None] | None],
) -> tuple[int, ...] | str:
    if not healthy:
        return "status_unhealthy"
    if not (retained_empty and statuses == []) and (not isinstance(expires_at, datetime) or expires_at <= datetime.now()):
        return "status_cache_expired_or_missing"
    if pending:
        return "status_poll_inflight_or_unharvested"
    if not isinstance(statuses, list):
        return "status_cache_unavailable"
    if len(statuses) > STATUS_SCAN_LIMIT:
        return "status_count_scan_limit_exceeded"
    states = read_membership(statuses)
    if states is None:
        return "status_membership_incomplete"
    queued = running = 0
    for state in states:
        if state is None:
            return "status_membership_incomplete"
        queued += state is LftpJobStatus.State.QUEUED
        running += state is LftpJobStatus.State.RUNNING
    return queued, running


Probe = tuple[tuple[str, ...], Callable[[], tuple[int, ...] | str]]


def _observation(
        fields: tuple[str, ...], values: tuple[int, ...] | str, started: str | None = None,
) -> dict[str, object]:
    known = isinstance(values, tuple)
    return diagnostic_section(
        dict(zip(fields, values if known else (None,) * len(fields), strict=True)),
        known=known, reason=None if known else values, started=started, sampled=utc_sample_time(),
    )


def _read(probe: Probe, started: str) -> dict[str, object]:
    fields, read = probe
    try:
        return _observation(fields, read(), started)
    except Exception:
        return _observation(fields, "read_failed", started)


def _sample(
        lock: ObservationLock | None, busy: str, *probes: Probe,
) -> tuple[dict[str, object], ...]:
    started = utc_sample_time()
    observed = try_observe(lock, lambda: tuple(_read(probe, started) for probe in probes))
    return observed if observed is not None else tuple(_observation(fields, busy) for fields, _ in probes)


def runtime_counts(
        queue: Queue, work_lock: ObservationLock | None, command_lock: ObservationLock | None,
        read_dispatch: Callable[[], tuple[int, ...] | str], read_status: Callable[[], tuple[int, ...] | str],
        active_commands: Callable[[], tuple[int, ...] | str],
        persist: ControllerPersist | None, reconfigure_lock: ObservationLock | None,
        lftp_operations: Callable[[], tuple[int, ...] | str],
) -> dict[str, object]:
    queued, = _sample(queue.mutex, "queue_busy", (("queued",), lambda: (len(queue.queue),)))
    dispatch, status = _sample(
        work_lock, "work_state_busy",
        (("pending_queue_dispatches", "deferred_queue_intents", "pending_command_dispatches"), read_dispatch),
        (("queued", "running"), read_status),
    )
    commands, = _sample(command_lock, "command_state_busy", (("count",), active_commands))
    operations: Probe = (("count",), lftp_operations)
    if isinstance(persist, ControllerPersist):
        try:
            # Keep the existing Persist-before-reconfigure order.
            with persist.try_state_transaction() as acquired:
                lftp, = _sample(reconfigure_lock, "lftp_reconfigure_busy", operations) if acquired else (
                    _observation(operations[0], "lftp_registry_busy"),
                )
        except Exception:
            lftp = _observation(operations[0], "read_failed")
    else:
        lftp = _observation(operations[0], "lftp_registry_unavailable")
    return dict(command_queue=queued, dispatch=dispatch, active_commands=commands, lftp_status=status, lftp_operations=lftp)


def sample_memory_and_performance(
        memory: ControllerMemoryMonitor, collector: PerformanceDiagnosticsCollector | None,
        model_lock: ObservationLock, current_model: Callable[[], Model], persist: ControllerPersist,
        path_pairs: Sized, downloads: Sized, extracts: Sized, commands: Sized,
) -> None:
    @cache
    def gauges() -> dict[str, int]:
        def capture() -> dict[str, int]:
            model = current_model()
            return {
                "model_root_count": model.file_count, "model_tree_file_count": model.tree_file_count,
                "model_listener_count": model.listener_count,
            }
        return {
            **(try_observe(model_lock, capture) or {}), "path_pair_count": len(path_pairs),
            "active_download_count": len(downloads), "active_extract_count": len(extracts),
            "active_command_count": len(commands),
        }

    def memory_counts() -> tuple[int, ...] | None:
        current = gauges()
        if "model_root_count" not in current:
            return None
        return (
            current["model_root_count"], len(persist.downloaded_file_names), len(persist.extracted_file_names),
            len(persist.stopped_file_names), current["active_download_count"], current["active_extract_count"],
            current["active_command_count"],
        )

    try:
        memory.log_if_due(memory_counts)
    except Exception:
        pass
    if collector is not None:
        try:
            collector.sample_if_due(gauges)
        except Exception:
            pass
