"""Read controller pressure without taking ownership of the sampled state."""

from __future__ import annotations

import time
from contextlib import contextmanager
from collections.abc import Callable, Iterator, Mapping, Sized
from dataclasses import dataclass
from datetime import datetime
from functools import cache, partial
from logging import Logger
from queue import Queue
from typing import TYPE_CHECKING
from common.diagnostic_observation import ObservationLock, diagnostic_section, try_observe, utc_sample_time
from common.breadcrumb_trace import breadcrumb_effectively_enabled
from common.performance_diagnostics import (
    DURATION_CONTROLLER_PROCESS, PerformanceDiagnosticsCollector, StageTimer, begin_optional_duration,
    finish_optional_duration,
)
from common.root_progress_trace import duration_bucket
from model.transfer import TransferStatus
from model import Model

from .command_cleanup import CommandProcesses
from .controller_persist import ControllerPersist
from .ownership_census import (
    OwnershipRoot, build_ownership_census, disabled_ownership_census, ownership_failure_kind,
    release_ownership_census_working_memory, snapshot_container, unavailable_ownership_census,
)

if TYPE_CHECKING:
    from .lftp_operation_owner import LftpOperationOwner
    from .lftp_status_intake import LftpStatusState
    from .model_builder import ModelBuilder
    from .owner_decisions import OwnerDecisions
    from .pair_work import PairWork
    from .queue_dispatch_registry import PendingQueueDispatch
    from .transfer_settings import TransferSettings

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


def _membership_reason(receipt, statuses, epoch: int) -> str:
    """Explain a failed diagnostic count only. Never confer membership."""
    if receipt is None:
        return "missing_receipt"
    if receipt.epoch != epoch:
        return "epoch"
    if receipt.statuses is not statuses:
        return "list_identity"
    census = receipt.census
    if not isinstance(census, tuple) or len(census) != 5:
        return "missing_census"
    if census[1] is not True:
        return "unhealthy_census"
    if census[2] is not True:
        return "incomplete_census"
    if census[3:] != (epoch, receipt.poll):
        return "census_binding"
    if not isinstance(census[0], tuple) or len(census[0]) != len(statuses):
        return "row_count"
    return "row_identity_or_state"


def status_counts(
        statuses: list[TransferStatus] | None, expires_at: datetime | None, healthy: bool, retained_empty: bool,
        pending: bool, read_membership: Callable[[list[TransferStatus]], Iterator[TransferStatus.State | None] | None],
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
        queued += state is TransferStatus.State.QUEUED
        running += state is TransferStatus.State.RUNNING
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
    # The control locks no longer cover the controller's single-writer
    # updates. Discard a sample that straddled one, without waking the job.
    token = persist.idle_revision() if isinstance(persist, ControllerPersist) else None
    dispatch_fields = ("pending_queue_dispatches", "deferred_queue_intents", "pending_command_dispatches")
    status_fields = ("queued", "running")
    dispatch, status = _sample(
        work_lock, "work_state_busy", (dispatch_fields, read_dispatch), (status_fields, read_status),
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
        if token is None or token is not persist.idle_revision():
            dispatch = _observation(dispatch_fields, "work_state_busy")
            status = _observation(status_fields, "work_state_busy")
            lftp = _observation(operations[0], "lftp_registry_busy")
    else:
        lftp = _observation(operations[0], "lftp_registry_unavailable")
    return dict(command_queue=queued, dispatch=dispatch, active_commands=commands, lftp_status=status, lftp_operations=lftp)


@dataclass(frozen=True)
class QueueRecoveryObservation:
    enabled: Callable[[], bool]
    pending: Callable[[], Mapping[str, PendingQueueDispatch]]
    model: Callable[[], Model]
    recorder: Callable[[str, int], Callable[[str, dict[str, object]], None] | None]

    def before_render(self) -> list[tuple[str, int]]:
        if not self.enabled():
            return []
        try:
            candidates = tuple(
                (file_id, dispatch.operation_sequence) for file_id, dispatch in self.pending().items()
                if type(dispatch.operation_sequence) is int
            )
            if not candidates:
                return []
            model = self.model()
            return [(file_id, sequence) for file_id, sequence in candidates
                    if getattr(model.get_file(file_id), "file_id", None) == file_id]
        except Exception:
            return []

    def after_render(self, roots: list[tuple[str, int]]) -> None:
        if not roots:
            return
        incomplete, retired = [], []
        try:
            pending = self.pending()
            model = self.model()
            for file_id, sequence in roots:
                if file_id in pending:
                    continue
                file = model.get_file(file_id)
                state = getattr(getattr(file, "state", None), "name", None)
                if state == "DOWNLOADING":
                    continue
                if state == "DEFAULT" and getattr(file, "complete_local_coverage", None) is False:
                    incomplete.append((file_id, sequence))
                else:
                    retired.append((file_id, sequence))
        except Exception:
            return
        self._emit(incomplete, "root_default", {
            "root_state": "default", "coverage": "incomplete", "publication_outcome": "default_incomplete",
        })
        self._emit(retired, "queue_retired", {"phase": "retirement", "root_state": "unknown", "coverage": "unknown"})

    def _emit(self, roots: list[tuple[str, int]], event: str, fields: dict[str, object]) -> None:
        for file_id, sequence in roots:
            try:
                if (record := self.recorder(file_id, sequence)) is not None:
                    record(event, dict(fields))
            except Exception:
                pass


@dataclass
class PeriodicMemoryObservation:
    memory: Callable[[], ControllerMemoryMonitor]
    collector: Callable[[], PerformanceDiagnosticsCollector | None]
    model: Callable[[], Model]
    persist: Callable[[], ControllerPersist]
    path_pairs: Callable[[], Sized]
    downloads: Callable[[], Sized]
    extracts: Callable[[], Sized]
    commands: Callable[[], Sized]

    def sample(self) -> None:
        @cache
        def gauges() -> dict[str, int]:
            result = {
                "path_pair_count": len(self.path_pairs()),
                "active_download_count": len(self.downloads()), "active_extract_count": len(self.extracts()),
                "active_command_count": len(self.commands()),
            }
            try:
                model = self.model()
                result.update(model_root_count=model.file_count, model_tree_file_count=model.tree_file_count,
                              model_listener_count=model.listener_count)
            except Exception:
                # A failed model probe must not hide independent runtime counts.
                pass
            return result

        def memory_counts() -> tuple[int, ...] | None:
            current = gauges()
            if "model_root_count" not in current:
                return None
            persist = self.persist()
            return (
                current["model_root_count"], len(persist.downloaded_file_names), len(persist.extracted_file_names),
                len(persist.stopped_file_names), current["active_download_count"], current["active_extract_count"],
                current["active_command_count"],
            )

        try:
            self.memory().log_if_due(memory_counts)
        except Exception:
            pass
        if (collector := self.collector()) is not None:
            try:
                collector.sample_if_due(gauges)
            except Exception:
                pass


@dataclass(frozen=True)
class RuntimePressure:
    """The small state reads made under command and work locks for one sample."""

    queue: Queue
    work_lock: Callable[[], ObservationLock | None]
    command_lock: Callable[[], ObservationLock | None]
    commands: Callable[[], CommandProcesses | None]
    pair_work: PairWork
    pending: Callable[[], Sized]
    deferred: Callable[[], object]


@dataclass(frozen=True)
class TransferPressure:
    status: LftpStatusState
    owner: LftpOperationOwner
    settings: Callable[[], TransferSettings | None]
    backend_healthy: Callable[[], bool]
    started: Callable[[], bool]
    epoch: Callable[[], int]


@dataclass(frozen=True)
class RuntimeCounters:
    runtime: RuntimePressure
    transfer: TransferPressure
    persist: Callable[[], ControllerPersist | None]

    def snapshot(self) -> dict[str, object]:
        runtime, transfer = self.runtime, self.transfer
        settings = transfer.settings()

        def dispatch() -> tuple[int, ...] | str:
            intents, commands = runtime.deferred(), runtime.pair_work.dispatching
            if not isinstance(intents, Mapping) or not isinstance(commands, set):
                return "dispatch_state_unavailable"
            return len(runtime.pending()), len(intents), len(commands)

        membership_detail = {}

        def status() -> tuple[int, ...] | str:
            state = transfer.status
            epoch = transfer.epoch()
            result = status_counts(
                state.rows, state.expires_at, transfer.backend_healthy() and state.retry_active is False,
                state.idle_authoritative is True, transfer.owner.status_future is not None,
                partial(state.membership_states, epoch=epoch),
            )
            if result == "status_membership_incomplete":
                try:
                    receipt = state.latest
                    membership_detail.update(epoch=epoch,
                                             accepted_ns=str(receipt.accepted_ns) if receipt else None,
                                             membership_reason=_membership_reason(receipt, state.rows, epoch))
                except Exception:
                    pass
            return result

        def commands() -> tuple[int, ...] | str:
            processes = runtime.commands()
            return (len(processes),) if isinstance(processes, CommandProcesses) else "active_commands_unavailable"

        def operations() -> tuple[int, ...] | str:
            if transfer.started() is not True or transfer.owner.closing is not False:
                return "lftp_owner_unavailable"
            requested = getattr(settings, "requested", None)
            if type(requested) is not bool:
                return "lftp_registry_unavailable"
            return (transfer.owner.operation_count() + int(requested),)

        counts = runtime_counts(
            runtime.queue, runtime.work_lock(), runtime.command_lock(), dispatch, status, commands,
            self.persist(), getattr(settings, "lock", None), operations,
        )
        status_section = counts["lftp_status"]
        if isinstance(status_section, dict) and status_section.get("reason") == "status_membership_incomplete":
            status_section.update(membership_detail)
        return counts


def _builder_memory_roots(live: Model, builder: ModelBuilder) -> tuple[OwnershipRoot, ...]:
    cached = getattr(builder, "_ModelBuilder__cached_model", None)
    return (
        OwnershipRoot("live_model_graph", tuple(live.iter_files())),
        OwnershipRoot("builder_cached_model_graph",
                      () if cached is None or cached is live else tuple(cached.iter_files()),
                      aliases_live_model=cached is live),
        OwnershipRoot("builder_local_system_file_graph", tuple(builder.local_source_roots_snapshot())),
        snapshot_container("builder_active_system_file_graph", getattr(builder, "_ModelBuilder__active_files", None)),
        OwnershipRoot("builder_remote_system_file_graph", tuple(builder.remote_source_roots_snapshot())),
        builder.active_file_ids_memory_snapshot(),
        snapshot_container("builder_lftp_statuses", getattr(builder, "_ModelBuilder__lftp_statuses", None)),
        snapshot_container("builder_extract_statuses", getattr(builder, "_ModelBuilder__extract_statuses", None)),
        snapshot_container("builder_validation_statuses", getattr(builder, "_ModelBuilder__validation_statuses", None)),
        snapshot_container("builder_recent_transfer_snapshots", getattr(builder, "_ModelBuilder__recent_live_transfer_snapshots", None)),
        snapshot_container("builder_retained_transfer_snapshots", getattr(builder, "_ModelBuilder__retained_stopped_transfer_snapshots", None)),
    )


@dataclass(frozen=True)
class MemoryCensus:
    config: Callable[[], object]
    decisions: OwnerDecisions
    live_model: Callable[[], Model]
    builder: Callable[[], ModelBuilder]
    runtime_containers: Callable[[], tuple[tuple[str, object], ...]]

    def capture_roots(self) -> tuple[OwnershipRoot, ...]:
        """Capture shallow references on the writer. Walk them on the caller."""
        def capture() -> tuple[OwnershipRoot, ...]:
            return (*_builder_memory_roots(self.live_model(), self.builder()),
                    *(snapshot_container(key, value) for key, value in self.runtime_containers()))

        roots = self.decisions.decide(capture, None)
        if roots is None:
            raise TimeoutError("Controller observation unavailable")
        return roots

    def snapshot(self) -> dict[str, object]:
        general = getattr(self.config(), "general", None)
        if getattr(general, "performance_diagnostics_enabled", None) is not True:
            return disabled_ownership_census()
        roots: tuple[OwnershipRoot, ...] | None = None
        try:
            try:
                roots = self.capture_roots()
            except Exception as error:
                return unavailable_ownership_census("capture_roots", ownership_failure_kind(error))
            try:
                return build_ownership_census(roots)
            except Exception as error:
                return unavailable_ownership_census("build_census", ownership_failure_kind(error))
        except Exception as error:
            return unavailable_ownership_census("build_census", ownership_failure_kind(error))
        finally:
            roots = None
            release_ownership_census_working_memory()


def report_remote_worker_failure(status: object, logger: Logger, breadcrumb: Callable[..., None], message: str) -> None:
    logger.warning(f"Fatal remote scan failure recorded: {message}")
    status.latest_remote_scan_time = datetime.now()
    status.latest_remote_scan_failed = True
    status.latest_remote_scan_error = message
    breadcrumb(
        stage="scan", message="remote_scan_failure", details={"error_message": message},
        event_type="failure", corr_id="remote_scan:aggregate", trace_scope="aggregate",
    )
