# Copyright 2017, Inderpreet Singh, All rights reserved.

import copy
import logging
import time
from contextlib import suppress
import multiprocessing
import threading
from collections import deque
from datetime import datetime, timezone
from functools import partial
from itertools import islice
from typing import Callable, List, Literal, Optional, cast
import queue
import uuid
from multiprocessing.queues import Queue as MPQueue
from multiprocessing.synchronize import Event as EventType

from common.app_process import AppProcess, ExceptionWrapper
from common.breadcrumb_trace import (
    breadcrumb_effectively_enabled as _breadcrumb_effectively_enabled,
    opaque_trace_correlation,
    trace_session_digest,
)
from common.performance_diagnostics import FixedDurationRecorder, PerformanceDiagnosticsCollector
from ..observed_lock import ObservedLock
from ..process_wake import queue_busy
from ..retirement_overlap import ClaimWatch
from system import SystemFile


from .contract import IScanner, ScannerError as ScannerError, ScannerResult, ScanProgressCallback as ScanProgressCallback
from .execution import execute_scan
from .directory_readers import DirectoryReaders
from .schedule import SCAN_CALLERS, ScanSchedule, StartupOrder, SupersededPlacement
from .producer_trace import (
    BreadcrumbEmitter as _BreadcrumbEmitter, build_root_shape_details, record_root_shape_breadcrumb,
    record_scan_breadcrumb as _record_scan_breadcrumb, scanner_side as _scanner_side,
)


# Compatibility names for existing diagnostic readers.
_build_root_shape_details = build_root_shape_details
_record_root_shape_breadcrumb = record_root_shape_breadcrumb


def matching_staged_directory(local: SystemFile, active: SystemFile) -> bool:
    """Compare the bounded Local and Active observations used for a mirror preview."""
    if (local.size != active.size or local.scan_incomplete or not local.is_staging or local.has_staging_collision
            or local.timestamp_created != active.timestamp_created):
        return False
    leaves = tuple(islice(local.iter_children(), 64))
    seen = tuple(islice(active.iter_children(), 64))
    return (len(leaves) < 64 and len(leaves) == len(seen)
            and all(not node.is_dir and node.is_staging and not node.has_staging_collision
                    and not node.scan_incomplete and not node.status_sidecar_ready
                    and node.name == prior.name and node.size == prior.size
                    and node.timestamp_created == prior.timestamp_created and node.mtime_ns == prior.mtime_ns
                    for node, prior in zip(leaves, seen)))


def has_started_worker(process: "AppProcess | ScannerProcess") -> bool:
    """An inline scanner can own live directory readers without a coordinator ID."""
    return process.pid is not None or (isinstance(process, ScannerProcess) and process.is_alive())


def bind_force_scan(process: object, *, caller: str) -> Callable[..., None]:
    """Bind the checked adapter once, preserving native caller attribution."""
    force = getattr(process, "force_scan")
    if not callable(force):
        raise TypeError("scanner does not support forced scans")
    return partial(force, caller=caller) if type(process) is ScannerProcess else force


def force_scan_with_caller(process: object, *args: object, caller: str) -> None:
    bind_force_scan(process, caller=caller)(*args)


class _SupersededRetirementScan(Exception):
    """Unwind a single-pair reader whose remaining rows cannot be published."""


def _retirement_boundary(result: ScannerResult) -> bool:
    return (result.is_progress and not result.failed and not result.is_scan_final
            and not result.completed_path_pair_ids)


class _ScannerQueueReleaseMarker:
    """Tiny queue item that lets the feeder release its prior large payload."""
    pass


_PUBLISH_LOCK = threading.Lock()

# A scanner can publish progress while the model updater is consuming it.  A
# consumer that drains until ``queue.Empty`` can therefore starve forever when
# publication replenishes each item it removes.  Keep one updater tick bounded
# while retaining the rest of the queue for the next tick.  This matches the
# coordinator queue capacity and counts every queue item, including release
# markers, toward the budget.
_MAX_SCAN_QUEUE_ITEMS_PER_POP = 128
_SCAN_PAIR_TRACE_TOKEN_LIMIT = 8


def _scan_pair_trace_token(path_pair_id: Optional[str]) -> str:
    """Return the shared opaque token for one pair, or the explicit full marker."""
    if path_pair_id is None:
        return "full"
    return opaque_trace_correlation("scan-pair|" + path_pair_id)


def _scan_pair_trace_membership(path_pair_ids: Optional[set[str | None]], prefix: str) -> dict[str, object]:
    if path_pair_ids is None:
        count = 1
        tokens = ["full"]
    else:
        count = len(path_pair_ids)
        if count <= _SCAN_PAIR_TRACE_TOKEN_LIMIT:
            selected_ids = path_pair_ids
        else:
            # Keep diagnostic work fixed for very large installations while
            # preserving the explicit full-scan marker in the bounded sample.
            selected_ids = set()
            if None in path_pair_ids:
                selected_ids.add(None)
            for path_pair_id in path_pair_ids:
                if len(selected_ids) >= _SCAN_PAIR_TRACE_TOKEN_LIMIT:
                    break
                selected_ids.add(path_pair_id)
        tokens = sorted(_scan_pair_trace_token(path_pair_id) for path_pair_id in selected_ids)
    return {
        prefix + "_members": tokens[:_SCAN_PAIR_TRACE_TOKEN_LIMIT],
        prefix + "_pair_count": count,
        prefix + "_truncated": count > _SCAN_PAIR_TRACE_TOKEN_LIMIT,
    }


def _is_authoritative_scan_result(item: object) -> bool:
    return isinstance(item, ScannerResult) and (item.is_scan_final or item.is_full_snapshot)


def _is_progress_completion_result(item: object) -> bool:
    return isinstance(item, ScannerResult) and item.is_progress and bool(item.completed_path_pair_ids) \
        and not _is_authoritative_scan_result(item)


def _is_protected_scan_result(item: object) -> bool:
    """Return whether an item must survive ordinary bounded progress loss."""
    return _is_authoritative_scan_result(item) or _is_progress_completion_result(item)


def _scan_result_pair_ids(item: object) -> set[str | None]:
    if not isinstance(item, ScannerResult):
        return set()
    return set(item.scanned_path_pair_ids) | set(item.completed_path_pair_ids) \
        | set(item.full_snapshot_path_pair_ids) | set(item.unknown_path_pair_ids)


def _is_failure_scan_result(item: object) -> bool:
    return isinstance(item, ScannerResult) and (item.failed or bool(item.unknown_path_pair_ids))


def _replacement_index(retained: list[object], result: ScannerResult) -> Optional[int]:
    """Choose a bounded eviction without discarding unrelated failure state first."""
    ordinary = next((
        index for index, item in enumerate(retained)
        if not _is_protected_scan_result(item)
    ), None)
    if ordinary is not None:
        return ordinary

    incoming_pairs = _scan_result_pair_ids(result)
    incoming_generation = result.generation
    same_pair = [
        index for index, item in enumerate(retained)
        if isinstance(item, ScannerResult)
        and bool(_scan_result_pair_ids(item) & incoming_pairs)
        and item.generation <= incoming_generation
    ]
    same_completion = next((
        index for index in same_pair if _is_progress_completion_result(retained[index])
    ), None)
    if same_completion is not None:
        return same_completion
    if _is_progress_completion_result(result):
        return None
    if not _is_authoritative_scan_result(result):
        return None
    same_healthy = next((
        index for index in same_pair if not _is_failure_scan_result(retained[index])
    ), None)
    if same_healthy is not None:
        return same_healthy
    same_failure = next((
        index for index in same_pair if _is_failure_scan_result(retained[index])
    ), None)
    if same_failure is not None:
        return same_failure
    unrelated_completion = next((
        index for index, item in enumerate(retained)
        if _is_progress_completion_result(item)
    ), None)
    if unrelated_completion is not None:
        return unrelated_completion
    unrelated_healthy = next((
        index for index, item in enumerate(retained)
        if not _is_failure_scan_result(item)
    ), None)
    if unrelated_healthy is not None:
        return unrelated_healthy
    # Every remaining item is an unrelated failure/unknown record. Capacity
    # is finite, so retain newest arrivals while callers still receive the
    # bounded queue's newest authoritative evidence.
    return 0


def _publish_bounded_result(output_queue: object,
                            result: ScannerResult) -> bool:
    """Publish without blocking forever when a scan outruns its consumer.

    Ordinary root progress is deliberately lossy at the queue boundary. Pair
    completion markers and final/full snapshots are retained: completion is
    useful progress metadata for every scanned pair, while the accumulator
    separately requires the lossless full snapshot before treating it as
    authority for absence or completion.
    """
    with _PUBLISH_LOCK:
        while True:
            try:
                put_nowait = getattr(output_queue, "put_nowait")
                put_nowait(result)
                return True
            except queue.Full:
                retained: list[object] = []
                try:
                    while True:
                        retained.append(output_queue.get_nowait())
                except queue.Empty:
                    pass
                except (OSError, EOFError, ValueError):
                    return False
                if not retained:
                    # A consumer can drain the queue between the failed put
                    # and this producer's non-blocking drain. Retry the
                    # direct put instead of treating an empty protected set
                    # as evictable state.
                    continue
                drop_index = _replacement_index(retained, result)
                if drop_index is None:
                    # An ordinary root batch, or a completion for a new pair
                    # when every slot is protected, is safely lossy.
                    for item in retained:
                        try:
                            output_queue.put_nowait(item)
                        except (queue.Full, OSError, EOFError, ValueError):
                            return False
                    return False
                retained.pop(drop_index)
                for item in retained:
                    try:
                        output_queue.put_nowait(item)
                    except (queue.Full, OSError, EOFError, ValueError):
                        return False

            except (OSError, EOFError, ValueError):
                return False


def _run_scanner_once(scanner: IScanner, output_queue: Optional[object],
                      scan_target_path_pair_ids: Optional[set[str]], control_connection: object,
                      breadcrumb_trace: Optional[_BreadcrumbEmitter], flow_id: str,
                      mp_log_queue: Optional[MPQueue[logging.LogRecord]], mp_log_level: Optional[int],
                      generation: int = 0, session_token: str = "",
                      result_via_control: bool = False,
                      performance_diagnostics_enabled: bool = False,
                      performance_diagnostics_generation: int = 0) -> None:
    """Run one scan in a spawn-context process, without a nested forkserver."""
    logger = logging.getLogger("{}ScanRun".format(scanner.__class__.__name__))
    if mp_log_queue is not None:
        from logging.handlers import QueueHandler

        root_logger = logging.getLogger()
        for handler in root_logger.handlers[:]:
            handler.close()
            root_logger.removeHandler(handler)
        root_logger.addHandler(QueueHandler(mp_log_queue))
        if mp_log_level is not None:
            root_logger.setLevel(mp_log_level)
        logger = root_logger.getChild("{}ScanRun".format(scanner.__class__.__name__))

    duration_recorder = FixedDurationRecorder(performance_diagnostics_enabled)
    diagnostics_setter = getattr(scanner, "set_performance_diagnostics", None)
    control_send_lock = threading.Lock()

    def send_control_message(message: object) -> None:
        # MultiPathRemoteScanner invokes progress callbacks from worker
        # threads.  multiprocessing.Connection does not guarantee framing
        # when concurrent writers share one endpoint, so serialize every
        # progress/final/status send in the child.
        with control_send_lock:
            control_connection.send(message)

    def publish(result: ScannerResult) -> None:
        if result_via_control:
            send_control_message(("result", result))
        elif output_queue is not None:
            _publish_bounded_result(output_queue, result)

    outcome: tuple[str, object | None] = ("success", None)
    try:
        scanner.set_base_logger(logger)
        if callable(diagnostics_setter):
            with suppress(Exception):
                diagnostics_setter(duration_recorder)
        result = execute_scan(
            scanner, publish, scan_target_path_pair_ids=scan_target_path_pair_ids,
            generation=generation, session_token=session_token, breadcrumb_trace=breadcrumb_trace,
            flow_id=flow_id, duration_recorder=duration_recorder,
            performance_diagnostics_generation=performance_diagnostics_generation,
        )
        if result.failed:
            outcome = ("recoverable", None if result.only_local_skips else result.error_message)
        _record_scan_breadcrumb(scanner, breadcrumb_trace, flow_id, "scan_result_published", lambda: {
            "targeted": scan_target_path_pair_ids is not None,
            "final": bool(result.is_scan_final), "full": bool(result.is_full_snapshot),
            "progress": bool(result.is_progress), "failed": bool(result.failed),
            "scanned_pair_count": len(result.scanned_path_pair_ids),
            "completed_pair_count": len(result.completed_path_pair_ids),
            "unknown_pair_count": len(result.unknown_path_pair_ids),
            "root_count": len(result.files),
            "file_count": len(result.files), "generation": generation,
            "failed_local_namespace_pair_count": len(result.failed_local_namespace_by_pair),
            "session_digest": trace_session_digest(session_token),
            "monotonic_ms": int(time.monotonic_ns() / 1_000_000),
        })
        # The parent-facing queue/pipe now owns the result; keep no completed
        # scan graph in the coordinator or in this child while it exits.
        del result
    except Exception as error:
        logger.debug("Process caught an exception")
        outcome = ("fatal", ExceptionWrapper(error))
    finally:
        if callable(diagnostics_setter):
            with suppress(Exception):
                diagnostics_setter(None)
        recycled_state: object | None = None
        try:
            exporter = getattr(scanner, "export_recycled_state", None)
            if callable(exporter):
                recycled_state = exporter()
        except Exception as error:
            if outcome[0] != "fatal":
                outcome = ("fatal", ExceptionWrapper(error))
        try:
            send_control_message((outcome[0], outcome[1], recycled_state))
        finally:
            control_connection.close()


def _create_scanner_worker(scanner: IScanner, output_queue: Optional[object],
                           scan_target_path_pair_ids: Optional[set[str]], control_connection: object,
                           breadcrumb_trace: Optional[_BreadcrumbEmitter], flow_id: str,
                           mp_log_queue: Optional[MPQueue[logging.LogRecord]], mp_log_level: Optional[int],
                           generation: int = 0, session_token: str = "",
                           performance_diagnostics_enabled: bool = False,
                           performance_diagnostics_generation: int = 0) -> multiprocessing.Process:
    """Use spawn explicitly: coordinators can be forkserver children and threaded."""
    return multiprocessing.get_context("spawn").Process(
        name="{}ScanRun".format(scanner.__class__.__name__),
        target=_run_scanner_once,
        args=(scanner, output_queue, scan_target_path_pair_ids, control_connection, breadcrumb_trace, flow_id,
              mp_log_queue, mp_log_level, generation, session_token, True,
              performance_diagnostics_enabled, performance_diagnostics_generation),
    )


class ScannerProcess:
    """
    Process to scan a file system and publish the result
    """
    def __init__(self,
                 scanner: IScanner, interval_in_ms: int,
                 verbose: bool = True,
                 breadcrumb_trace: Optional[_BreadcrumbEmitter] = None,
                 recycle_scan_worker: bool = False,
                 performance_diagnostics: Optional[PerformanceDiagnosticsCollector] = None,
                 result_available_callback: Optional[Callable[[], None]] = None, source: str | None = None):
        """
        Create a scanner process
        :param scanner: IScanner implementation
        :param interval_in_ms: Minimum interval (in ms) between results
        """
        self.source = source
        self.name = scanner.__class__.__name__
        self.logger = logging.getLogger(self.name)
        # Spawned workers publish over their control pipe.  Keeping the
        # coordinator-facing queue local avoids a second multiprocessing
        # feeder thread and gives the same bounded/drop-oldest semantics to
        # both inline and recycled scans.
        self.__queue: Optional[queue.Queue[ScannerResult | _ScannerQueueReleaseMarker]] = queue.Queue(
            maxsize=128,
        )
        self.__queue_is_multiprocessing = False
        self.__scan_target_queue: ScanSchedule | None = ScanSchedule()
        self.__wake_event: Optional[threading.Event] = threading.Event()
        self.__scanner = scanner
        bind_schedule = getattr(type(scanner), "bind_schedule", None)
        if not recycle_scan_worker and callable(bind_schedule):
            bind_schedule(scanner, self.__scan_target_queue)
        self.__startup_order: StartupOrder | None = None
        self.__parallel_startup: frozenset[str] = frozenset()
        if recycle_scan_worker:
            startup = getattr(type(scanner), "startup_parallel_pairs", None)
            if callable(startup):
                self.__parallel_startup = cast(Callable[[IScanner], frozenset[str]], startup)(scanner)
        self.__configured_path_pair_ids: Optional[frozenset[str | None]] = None
        configured_ids = getattr(scanner, "scanned_path_pair_ids", None)
        if callable(configured_ids):
            try:
                configured_snapshot = configured_ids()
                if isinstance(configured_snapshot, (set, frozenset)) and all(
                        value is None or type(value) is str for value in configured_snapshot):
                    self.__configured_path_pair_ids = frozenset(configured_snapshot)
            except Exception:
                # Unknown configured scope cannot authorize a pair-specific floor.
                pass
        self.__interval_in_ms = interval_in_ms
        self.__last_recoverable_error_message: Optional[str] = None
        self.verbose = verbose
        self.__breadcrumb_trace = breadcrumb_trace
        self.__recycle_scan_worker = recycle_scan_worker
        self.__performance_diagnostics = performance_diagnostics
        self.__result_available_callback = result_available_callback
        self.__ingested_duration_tokens: deque[tuple[str, int, int]] = deque(maxlen=64)
        self.__scan_worker: Optional[multiprocessing.Process] = None
        self.__scan_worker_started_at: Optional[datetime] = None
        self.__scan_worker_control_connection: object | None = None
        self.__scan_worker_pending_status: object | None = None
        self.__scan_worker_force_pending = False
        self.__scan_worker_target_path_pair_ids: Optional[set[str]] = None
        # The model updater may publish a new accepted-root snapshot while the
        # coordinator is recycling a worker.  Keep it process-owned until a
        # scan admission atomically transfers it to the scanner copied by that
        # worker.  In particular, never mutate a scanner while it is scanning.
        # Admission spans worker startup. A controller draining remote
        # fingerprints can block here before it harvests a ready result.
        side = source if type(source) is str and source in ("active", "local", "remote") else "unknown"
        self.__scan_admission_lock = ObservedLock(
            "scanner_admission_" + side, self.logger, reentrant=True, writer_callback=True,
        )
        self.__latest_admitted_generation_by_pair: dict[str, int] = {}
        self.__full_scan_generation_floor = 0
        self.__pending_accepted_root_fingerprints: object = {}
        self.__has_pending_accepted_root_fingerprints = False
        self.__priority_interrupt_event = threading.Event()
        self.__priority_requires_full_followup = False
        self.__inline_scan_active = threading.Event()
        self.__revisit_tokens: dict[tuple[str, str], int] = {}
        self.__inline_scan_target_path_pair_ids: Optional[set[str]] = None
        self.__scan_generation = 0
        self.__published_probes: tuple[int, dict[str, dict[str, object]]] | None = None
        self.__session_token = uuid.uuid4().hex
        self.__thread: Optional[threading.Thread] = None
        self.__terminate_event = threading.Event()
        self.__readers = DirectoryReaders(self.__terminate_event)
        self.__exception: Optional[BaseException] = None
        self.__exception_lock = threading.Lock()
        self._mp_log_queue: Optional[MPQueue[logging.LogRecord]] = None
        self._mp_log_level: Optional[int] = None

    def run_init(self) -> None:
        if not self.__recycle_scan_worker:
            self.__scanner.set_base_logger(self.logger)

    def run_cleanup(self) -> None:
        self.__teardown_scan_worker()

    def run_loop(self) -> None:
        if not self.__recycle_scan_worker:
            self.__run_inline_scan()
            return
        self.__run_recycled_scan()

    @property
    def pid(self) -> Optional[int]:
        thread = self.__thread
        return thread.ident if thread is not None else None

    @property
    def session_token(self) -> str:
        return self.__session_token

    @property
    def generation(self) -> int:
        """Return the generation assigned to the currently active scan work."""
        with self.__scan_admission_lock:
            return self.__scan_generation

    @property
    def root_scan_admission_lock(self):
        """Lock used to linearize root-proof checks with scan admission."""
        return self.__scan_admission_lock

    def root_scan_authority_snapshot(self, path_pair_id: Optional[str]) -> Optional[tuple[str, int, int]]:
        """Return session, current generation, and the selected root's work floor."""
        if path_pair_id is not None and type(path_pair_id) is not str:
            return None
        with self.__scan_admission_lock:
            if not isinstance(self.__session_token, str) or not self.__session_token or \
                    type(self.__scan_generation) is not int or self.__scan_generation < 0:
                return None
            pair_generation = self.__latest_admitted_generation_by_pair.get(path_pair_id, 0) \
                if path_pair_id is not None else 0
            return (
                self.__session_token,
                self.__scan_generation,
                max(self.__full_scan_generation_floor, pair_generation),
            )

    def current_targeted_scan_token(self, path_pair_id: str) -> Optional[tuple[str, int]]:
        """Bind only admitted work covering exactly this selected pair."""
        if not self.__scan_admission_lock.acquire(blocking=False):
            return None
        try:
            if self.__recycle_scan_worker:
                targets = self.__scan_worker_target_path_pair_ids if self.__scan_worker is not None else None
            else:
                targets = self.__inline_scan_target_path_pair_ids if self.__inline_scan_active.is_set() else None
            generation = self.__scan_generation
            if targets == {path_pair_id} and generation > 0 and \
                    self.__latest_admitted_generation_by_pair.get(path_pair_id) == generation:
                return self.__session_token, generation
            return None
        finally:
            self.__scan_admission_lock.release()

    def __admit_scan_generation_locked(self, scope: Optional[set[str]]) -> int:
        """Advance generation and its authority floor while holding admission lock."""
        self.__scan_generation += 1
        generation = self.__scan_generation
        if scope is None:
            self.__full_scan_generation_floor = max(self.__full_scan_generation_floor, generation)
            return generation
        configured = self.__configured_path_pair_ids
        if not isinstance(scope, set) or not scope or configured is None or any(
                type(pair_id) is not str or pair_id not in configured for pair_id in scope):
            # Unknown selection must not be mistaken for pair-local work.
            self.__full_scan_generation_floor = max(self.__full_scan_generation_floor, generation)
            return generation
        for pair_id in scope:
            self.__latest_admitted_generation_by_pair[pair_id] = generation
        return generation

    def set_mp_log_queue(self, log_queue: MPQueue[logging.LogRecord], log_level: int) -> None:
        self._mp_log_queue = log_queue
        self._mp_log_level = log_level

    def start(self) -> None:
        if self.__thread is not None:
            raise RuntimeError("Scanner coordinator has already been started")
        self.__thread = threading.Thread(target=self.__thread_main, name=self.name, daemon=True)
        self.__thread.start()

    def terminate(self) -> None:
        self.__terminate_event.set()
        wake_event = self.__wake_event
        if wake_event is not None:
            wake_event.set()

    def join(self, timeout: Optional[float] = None) -> None:
        deadline = None if timeout is None else time.monotonic() + timeout
        thread = self.__thread
        if thread is not None:
            thread.join(timeout)
        self.__readers.join(deadline)

    def is_alive(self) -> bool:
        return (self.__thread is not None and self.__thread.is_alive()) or bool(self.__readers.active())

    def propagate_exception(self) -> None:
        with self.__exception_lock:
            exception = self.__exception
            self.__exception = None
        if exception is not None:
            raise exception

    def has_pending_results(self) -> bool:
        """Treat a busy result queue as active until the next scheduler turn."""
        result_queue = self.__queue
        return result_queue is not None and queue_busy(result_queue)

    def __thread_main(self) -> None:
        try:
            self.run_init()
            while not self.__terminate_event.is_set():
                self.run_loop()
        except Exception as error:
            self.logger.debug("Scanner coordinator caught an exception", exc_info=True)
            with self.__exception_lock:
                self.__exception = error
            self.__notify_result_available()
        finally:
            self.run_cleanup()

    def __next_scan(self) -> tuple[datetime, str, set[str] | None]:
        started = datetime.now()
        flow_id = "{}:{}".format(self.__scanner.__class__.__name__, int(started.timestamp() * 1000))
        assert self.__scan_target_queue is not None
        scope, priority = self.__scan_target_queue.take(self.__configured_path_pair_ids)
        if priority:
            self.__priority_interrupt_event.clear()
            self.__increment_diagnostic("scan_priority_targeted_runs")
        with suppress(Exception):
            self.__record_scan_started(scope, flow_id)
        return started, flow_id, scope

    def __bind_startup_order(self, generation: int, targets: set[str] | None) -> None:
        if generation != 1 or targets is not None or len(self.__parallel_startup) <= 4:
            return
        setter = getattr(self.__scanner, "set_startup_order", None)
        if not callable(setter):
            self.__parallel_startup = frozenset()
            return
        try:
            order = StartupOrder(self.__parallel_startup)
        except (OSError, ValueError):
            # Shared storage is an optimization. Fall back to the existing
            # targeted-interrupt route if the worker cannot receive hints.
            self.__parallel_startup = frozenset()
            return
        setter(order)
        self.__startup_order = order

    def __release_startup_order(self) -> None:
        if self.__startup_order is not None:
            self.__startup_order = None
            getattr(self.__scanner, "set_startup_order")(None)

    def __run_recycled_scan(self) -> None:
        if self.__scan_worker is not None:
            self.__poll_scan_worker()
            return
        timestamp_start, flow_id, scan_target_path_pair_ids = self.__next_scan()
        assert self.__queue is not None
        spawn_context = multiprocessing.get_context("spawn")
        receive_connection, send_connection = spawn_context.Pipe(duplex=False)
        diagnostics = self.__performance_diagnostics
        diagnostics_enabled, diagnostics_generation = False, 0
        if diagnostics is not None:
            with suppress(Exception):
                diagnostics_enabled, diagnostics_generation = diagnostics.duration_worker_state()
        # Keep setting the hint and spawning its consumer in one admission
        # critical section.  A concurrent model update is then deterministically
        # either part of this worker's scanner snapshot or staged for its
        # successor; it cannot replace the scanner state mid-handoff.
        with self.__scan_admission_lock:
            generation = self.__admit_scan_generation_locked(scan_target_path_pair_ids)
            try:
                self.__bind_startup_order(generation, scan_target_path_pair_ids)
                self.__apply_pending_accepted_root_fingerprints()
                worker = _create_scanner_worker(
                    self.__scanner, None, scan_target_path_pair_ids, send_connection,
                    self.__breadcrumb_trace, flow_id, self._mp_log_queue, self._mp_log_level,
                    generation, self.__session_token,
                    diagnostics_enabled, diagnostics_generation,
                )
                worker.daemon = True
                worker.start()
            except BaseException:
                # Keep the admission floor after any worker construction or
                # partial-start failure, and release both local pipe ends.
                send_connection.close()
                receive_connection.close()
                self.__release_startup_order()
                raise
            self.__scan_worker = worker
            self.__scan_worker_target_path_pair_ids = scan_target_path_pair_ids
            self.__scan_worker_started_at = timestamp_start
            self.__scan_worker_control_connection = receive_connection
        send_connection.close()
        # A failed-to-start or very small one-shot worker may already have
        # exited.  Surface its outcome now; normal scans remain asynchronous.
        if not worker.is_alive():
            self.__poll_scan_worker()

    def __local_scan_current(self, pair: str, generation: int, *, stop_retirement: bool = False) -> bool:
        # A newer Queue read for a different pair does not invalidate this traversal.
        current = self.root_scan_authority_snapshot(pair)
        if stop_retirement and current is not None and generation < current[2]:
            # A covering successor owns this entire pair. Unwind at a
            # progress boundary without reporting a partial scan as complete.
            raise _SupersededRetirementScan
        return current is not None and current[2] <= generation <= current[1]

    def revisit_after_child(self, pair: str, root: str, generation: int, token: int) -> None:
        """Revisit a folder within its active traversal, without advancing another root's floor."""
        read = getattr(self.__scanner, "revisit_directory", None)
        key = pair, root
        if (not callable(read) or self.__recycle_scan_worker or self.source not in (None, "local")
                or not self.__inline_scan_active.is_set() or not self.__local_scan_current(pair, generation)
                or not self.__configured_path_pair_ids or pair not in self.__configured_path_pair_ids
                or token <= self.__revisit_tokens.get(key, 0) or self.__terminate_event.is_set()):
            return

        def revisit() -> None:
            try:
                # The ordinary successor still reconciles the entire pair on
                # denial, read failure or loss of this optional progress event.
                self.force_scan(pair, caller="final_move", first=(root,))
                started = datetime.now()
                row = read(pair, root)
                if (row is None or row.path_pair_id != pair or row.name != root or not self.__local_scan_current(pair, generation)
                        or self.__terminate_event.is_set() or self.__queue is None):
                    return
                self.__publish_result(ScannerResult(
                    datetime.now(), [row], scanned_path_pair_ids={pair}, generation=generation,
                    is_progress=True, is_scan_final=False, is_targeted_scan=True, session_token=self.session_token,
                    root_scan_outcomes_by_pair={pair: {root: (True, True)}}, scan_started_at=started, producer="local",
                    child_refresh_token=token,
                ))
            except Exception:
                self.logger.debug("Could not refresh a placed child ahead of the scheduled Local scan", exc_info=True)

        if self.__readers.start(key, revisit):
            self.__revisit_tokens[key] = token

    def prioritize_directory(self, pair: str, root: str) -> bool:
        return self.prioritize_roots(pair, (root,), caller="queue-local")

    def prioritize_roots(self, pair: str, roots: tuple[str, ...], *,
                         caller: Literal["queue-local", "transfer-retirement", "placed-child"]) -> bool:
        """Run one covering Local successor alongside a busy traversal if possible."""
        select = getattr(self.__scanner, "selected_pair", None)
        if (self.__recycle_scan_worker or self.__scan_target_queue is None or self.source not in (None, "local")
                or not callable(select) or self.__terminate_event.is_set()
                or not self.__configured_path_pair_ids or pair not in self.__configured_path_pair_ids
                or not roots or any(not root or root in (".", "..") or "/" in root or "\\" in root
                                    or "\0" in root for root in roots)):
            return False

        def attempt(retry_of: int | None = None) -> int | None:
            try:
                scanner = select(pair, roots)
                scanner.set_base_logger(self.logger)
                with self.__scan_admission_lock:
                    if self.__terminate_event.is_set():
                        return None
                    if retry_of is not None and max(
                            self.__full_scan_generation_floor,
                            self.__latest_admitted_generation_by_pair.get(pair, 0)) != retry_of:
                        return None
                    generation = self.__admit_scan_generation_locked({pair})

                reader = threading.current_thread()
                waiting = set(roots)

                def publish(result: ScannerResult) -> None:
                    boundary = caller == "transfer-retirement" and _retirement_boundary(result)
                    if not self.__terminate_event.is_set() and self.__local_scan_current(
                            pair, generation, stop_retirement=boundary):
                        self.__publish_result(result)
                        if waiting and (seen := waiting.intersection(row.name for row in result.files)):
                            self.__readers.visited(reader, pair, seen)
                            waiting.difference_update(seen)

                flow = f"{caller}:{generation}"
                if retry_of is not None:
                    with suppress(Exception):
                        scanner.record_claim_retry()
                with suppress(Exception):
                    self.__record_scan_started({pair}, flow, generation=generation)
                watch = None
                if caller == "transfer-retirement" and retry_of is None:
                    with suppress(Exception):
                        watch = ClaimWatch()
                        scanner.watch_retirements(watch)
                try:
                    scanner.track_placement_scan(generation, pair)
                    result = execute_scan(
                        scanner, publish, scan_target_path_pair_ids={pair}, generation=generation,
                        session_token=self.__session_token, breadcrumb_trace=self.__breadcrumb_trace,
                        flow_id=flow,
                    )
                finally:
                    scanner.track_placement_scan(None, pair)
                    if watch is not None:
                        watch.close()
                # Preserve the failed generation and its warning. Only a new
                # traversal can establish coverage after concurrent cleanup.
                if (watch is not None and result.failed and (missing := result.vanished_stage.get(pair))
                        and missing not in roots and watch.matched == missing):
                    return generation
            except SupersededPlacement:
                # The ordinary coordinator may already be asleep.
                if self.__wake_event is not None:
                    self.__wake_event.set()
                return None
            except _SupersededRetirementScan:
                return None
            except Exception:
                self.logger.warning("Selected Local scan failed, requesting a successor", exc_info=True)
                if not self.__terminate_event.is_set():
                    self.prioritize_scan(pair, require_successor=True)

            return None

        def scan() -> None:
            retry_of = attempt()
            if retry_of is not None:
                attempt(retry_of)

        keys = frozenset((pair, root) for root in roots)
        if self.__inline_scan_active.is_set():
            if caller == "transfer-retirement":
                self.__scan_target_queue.prefer_queued_recovery(pair, roots)
            if self.__readers.start_batch(keys, scan):
                return True
        self.prefer_roots(pair, frozenset(roots))
        return False

    def __run_inline_scan(self) -> None:
        # Importing the process coordinator must not load scanner implementations.
        from .active_scanner import _ActiveProbes

        timestamp_start, flow_id, scan_target_path_pair_ids = self.__next_scan()
        with self.__scan_admission_lock:
            self.__apply_pending_accepted_root_fingerprints()
            generation = self.__admit_scan_generation_locked(scan_target_path_pair_ids)
            self.__inline_scan_target_path_pair_ids = scan_target_path_pair_ids
            self.__revisit_tokens = {}
            self.__inline_scan_active.set()

        def preview(proofs: dict[str, dict[str, object]]) -> None:
            # Display only. Placement still consumes a successful queued result.
            self.__published_probes = (generation, proofs)

        publish = self.__publish_result
        placement_schedule = self.__scan_target_queue if self.source in (None, "local") else None
        if (self.source in (None, "local") and scan_target_path_pair_ids and len(scan_target_path_pair_ids) == 1
                and self.__scan_target_queue is not None):
            pair, = scan_target_path_pair_ids
            schedule = self.__scan_target_queue
            caller = schedule.admitted_caller(pair)
            if caller in ("transfer_retirement", "failed_completion_move", "manual_move_retry", "final_move"):
                def publish_progress(result: ScannerResult) -> None:
                    # A selected retirement can overtake an already running
                    # recovery. Only yield on progress after a covering admission.
                    if (result.producer == "local" and result.scanned_path_pair_ids == {pair}
                            and _retirement_boundary(result)):
                        # Keep a placement traversal unless another placement
                        # has also requested fresh inventory for this pair.
                        if caller != "final_move" or schedule.final_move_pending(pair):
                            self.__local_scan_current(pair, generation, stop_retirement=True)
                    self.__publish_result(result)

                publish = publish_progress

        if isinstance(self.__scanner, _ActiveProbes):
            self.__scanner.probe_ready = preview
        try:
            if placement_schedule is not None:
                placement_schedule.track_placement_scan(generation, scan_target_path_pair_ids)
            result = execute_scan(
                self.__scanner, publish, scan_target_path_pair_ids=scan_target_path_pair_ids,
                generation=generation, session_token=self.__session_token, breadcrumb_trace=self.__breadcrumb_trace,
                flow_id=flow_id,
            )
        except (_SupersededRetirementScan, SupersededPlacement):
            # Aggregation normally drains these even on failure. The inline
            # scanner is reused and its next scan may cover a different pair.
            self.__scanner.pop_managed_extract_file_ids()
            result = None
        except BaseException:
            self.__published_probes = None
            raise
        finally:
            if isinstance(self.__scanner, _ActiveProbes):
                self.__scanner.probe_ready = None
            if placement_schedule is not None:
                placement_schedule.track_placement_scan(None)
            self.__inline_scan_active.clear()
            self.__inline_scan_target_path_pair_ids = None
        if result is None:
            self.__finish_scan(timestamp_start, scan_target_path_pair_ids)
            return
        if result.failed and not result.only_local_skips:
            error_message = result.error_message
            if error_message != self.__last_recoverable_error_message:
                origin_fields = result.failure_origin
                if origin_fields:
                    self.logger.warning(
                        "Recoverable scanner error; returning failed result "
                        "(site=%s class=%s errno=%s pair=%s root=%s run=%s generation=%s)",
                        origin_fields["failure_site"], origin_fields["failure_exception"],
                        origin_fields["failure_errno"], origin_fields["failure_pair_ref"],
                        origin_fields["failure_root_ref"], trace_session_digest(self.__session_token),
                        generation,
                    )
                else:
                    self.logger.warning("Recoverable scanner error; returning failed result: {}".format(error_message))
                self.__last_recoverable_error_message = error_message
        else:
            self.__last_recoverable_error_message = None
        del result
        self.__finish_scan(timestamp_start, scan_target_path_pair_ids)

    def __has_pending_priority_targets(self) -> bool:
        return self.__scan_target_queue is not None and self.__scan_target_queue.priority_pending()

    def __finish_scan(self, started_at: datetime | None, targets: set[str] | None) -> None:
        schedule = self.__scan_target_queue
        assert schedule is not None
        schedule.delivered(targets)
        if self.__priority_requires_full_followup and targets is not None and not self.__has_pending_priority_targets():
            self.__priority_requires_full_followup = False
            schedule.request(None)
            self.__increment_diagnostic("scan_priority_full_followups")
            self.__record_breadcrumb(
                "scan_priority_full_followup_scheduled", {"scanner": self.__scanner.__class__.__name__},
            )
        delta = int((datetime.now() - started_at).total_seconds() * 1000) if started_at else 0
        if self.verbose:
            self.logger.debug("Scan took %.3fs", delta / 1000)
        assert self.__wake_event is not None
        if not self.__scan_worker_force_pending:
            delay = schedule.next_delay(self.__configured_path_pair_ids, (self.__interval_in_ms - delta) / 1000)
            if delay > 0:
                self.__wake_event.wait(timeout=delay)
        # Work queued during this run is already due. Its wake must not
        # authorize another unrequested generation after the successor.
        self.__wake_event.clear()
        self.__scan_worker_force_pending = False

    def __poll_scan_worker(self) -> None:
        worker = self.__scan_worker
        assert worker is not None
        started_at = self.__scan_worker_started_at
        worker.join(timeout=0.05)
        if worker.is_alive():
            status = self.__drain_scan_worker_messages()
            if status is not None:
                # A child can finish its control-pipe sends just before its
                # process object reports dead.  Retain the terminal status
                # until the normal teardown path applies it exactly once.
                self.__scan_worker_pending_status = status
            assert self.__wake_event is not None
            if self.__wake_event.wait(timeout=0.05):
                self.__wake_event.clear()
                self.__scan_worker_force_pending = True
            if self.__priority_interrupt_event.is_set():
                self.__priority_interrupt_event.clear()
                if self.__scan_worker_target_path_pair_ids is None:
                    self.__priority_requires_full_followup = True
                    self.__scan_worker_force_pending = True
                    self.__increment_diagnostic("scan_priority_interrupts")
                    self.__record_breadcrumb(
                        "scan_priority_interrupted_full",
                        {"scanner": self.__scanner.__class__.__name__},
                    )
                    self.__teardown_scan_worker()
            return

        completed_target_path_pair_ids = self.__scan_worker_target_path_pair_ids
        # A priority request can arrive after the previous poll observes a
        # live worker but before this poll observes its exit.  In that race
        # the active-worker branch never consumes the wake event, so merely
        # retaining the successor target would still leave it behind the
        # ordinary scan cadence.  Consume the already-recorded wake before
        # deciding whether the completed worker may sleep.
        assert self.__wake_event is not None
        if self.__wake_event.wait(timeout=0):
            self.__wake_event.clear()
            self.__scan_worker_force_pending = True
        try:
            # The child has exited, so its terminal status must be retained;
            # allow a short pipe-delivery window before tearing the endpoint
            # down (especially important on Windows spawn).
            status = self.__drain_scan_worker_messages(wait_timeout=1.0)
            if status is None:
                status = self.__scan_worker_pending_status
            self.__scan_worker_pending_status = None
            if isinstance(status, tuple) and len(status) >= 3:
                applier = getattr(self.__scanner, "apply_recycled_state", None)
                if callable(applier):
                    applier(status[2])
            if isinstance(status, tuple) and status[0] == "fatal":
                status[1].re_raise()
            error_message = status[1] if isinstance(status, tuple) and status[0] == "recoverable" else None
            if isinstance(error_message, str) and error_message != self.__last_recoverable_error_message:
                self.logger.warning("Recoverable scanner error; returning failed result: {}".format(error_message))
                self.__last_recoverable_error_message = error_message
            elif error_message is None:
                self.__last_recoverable_error_message = None
        finally:
            self.__teardown_scan_worker(terminate=False)

        self.__finish_scan(started_at, completed_target_path_pair_ids)

    def __drain_scan_worker_messages(self, wait_timeout: float = 0.0) -> object | None:
        """Forward bounded progress and the final aggregate from a child.

        The child sends result envelopes synchronously over the control pipe,
        so it cannot strand a multiprocessing.Queue feeder at interpreter
        shutdown.  The coordinator owns the local bounded queue and may drop
        intermediate progress when the model updater is busy; the final
        aggregate is marked as full/authoritative and replaces stale entries.
        """
        connection = self.__scan_worker_control_connection
        if connection is None:
            return None
        status = None
        first = True
        while True:
            try:
                ready = connection.poll(wait_timeout if first else 0.0)
                first = False
                if not ready:
                    break
                message = connection.recv()
            except (OSError, EOFError):
                break
            if isinstance(message, tuple) and len(message) == 2 and message[0] == "result":
                result = message[1]
                if isinstance(result, ScannerResult):
                    with suppress(Exception):
                        self.__ingest_duration_aggregates(result)
                    assert self.__queue is not None
                    self.__publish_result(result)
            else:
                status = message
        return status

    def __ingest_duration_aggregates(self, result: ScannerResult) -> None:
        diagnostics = self.__performance_diagnostics
        aggregates = result.duration_aggregates
        token = result.duration_aggregate_token
        if diagnostics is None or not isinstance(aggregates, dict) or not isinstance(token, tuple) or len(token) != 3:
            return
        if not isinstance(token[0], str) or type(token[1]) is not int or type(token[2]) is not int:
            return
        if token in self.__ingested_duration_tokens:
            return
        self.__ingested_duration_tokens.append(token)
        for metric, aggregate in aggregates.items():
            if isinstance(metric, str):
                diagnostics.observe_duration_aggregate(metric, aggregate, expected_generation=token[2])

    def _unread_results(self) -> tuple[ScannerResult | _ScannerQueueReleaseMarker, ...] | None:
        results = self.__queue
        if not isinstance(results, queue.Queue) or not results.mutex.acquire(blocking=False):
            return None
        try:
            # Only snapshot the bounded queue references here. The ordinary
            # scan intake still owns every result and its reconciliation.
            return tuple(results.queue)
        finally:
            results.mutex.release()

    def unread_active_leaf(
            self, pair: str, name: str, session: str, generation: int,
    ) -> tuple[SystemFile | None, bool]:
        """Return a leaf and whether the expected generation still lacks a result."""
        if not self.__scan_admission_lock.acquire(blocking=False):
            return None, False
        try:
            if (self.__session_token != session or self.__scan_generation != generation
                    or self.__terminate_event.is_set()):
                return None, False
            events = self._unread_results()
        finally:
            self.__scan_admission_lock.release()
        if not events or len(events) != 1:
            return None, events == ()
        result = events[0]
        if (not isinstance(result, ScannerResult) or result.producer != "active"
                or result.failed or not result.is_scan_final or result.unknown_path_pair_ids
                or result.generation != generation or result.session_token != session
                or result.malformed_status_only_file_ids or len(result.files) > 128):
            return None, False
        matches = [f for f in result.files if f.path_pair_id == pair and f.name == name]
        if len(matches) != 1 or matches[0].is_dir or generation != self.__scan_generation:
            return None, False
        return matches[0], False

    def published_active_directory(
            self, pair: str, name: str, retired_at: datetime, local: "ScannerProcess",
    ) -> SystemFile | None:
        """Peek at the latest complete Active scan started after this retirement."""
        generation = self.__scan_generation
        events = self._unread_results()
        if not events:
            return None
        result = events[-1]
        if (not isinstance(result, ScannerResult) or result.producer != "active"
                or result.failed or not result.is_scan_final or result.unknown_path_pair_ids
                or result.generation != generation or result.session_token != self.__session_token
                or result.scan_started_at is None or result.scan_started_at <= retired_at
                or len(result.files) > 128):
            return None
        matches = [root for root in result.files if root.path_pair_id == pair and root.name == name]
        # A newer Local reading can already contradict this snapshot. Only
        # compare the exact target and leave both queues for normal intake.
        observations = local._unread_results()
        if observations is None or len(matches) != 1:
            return None
        for event in reversed(observations):
            if not isinstance(event, ScannerResult) or pair not in event.scanned_path_pair_ids:
                continue
            if event.failed or pair in event.unknown_path_pair_ids or event.session_token != local.session_token:
                return None
            if event.scan_started_at is not None and event.scan_started_at < result.scan_started_at:
                continue
            outcomes = event.root_scan_outcomes_by_pair.get(pair, {})
            if name not in outcomes and not event.is_scan_final:
                continue
            if outcomes.get(name) != (True, True) or len(event.files) > 128:
                return None
            roots = [root for root in event.files if root.path_pair_id == pair and root.name == name]
            if len(roots) != 1 or not matching_staged_directory(roots[0], matches[0]):
                return None
            break
        if not matches[0].is_dir or generation != self.__scan_generation or self.__terminate_event.is_set():
            return None
        return matches[0]

    def published_local_directory(self, pair: str, name: str, baseline: tuple[str, int]) -> SystemFile | None:
        """Read a newer complete Local root for display without consuming any scan event."""
        generation = self.__scan_generation
        if baseline[0] != self.__session_token or generation <= baseline[1] or self.__terminate_event.is_set():
            return None
        for result in reversed(self._unread_results() or ()):
            if (not isinstance(result, ScannerResult) or result.generation != generation
                    or pair not in result.scanned_path_pair_ids):
                continue
            if (result.failed or pair in result.unknown_path_pair_ids or result.producer != "local"
                    or result.session_token != baseline[0]):
                return None
            outcomes = result.root_scan_outcomes_by_pair.get(pair, {})
            if name not in outcomes and not result.is_scan_final:
                continue
            if outcomes.get(name) != (True, True):
                return None
            matches = [root for root in result.files if root.path_pair_id == pair and root.name == name]
            if len(matches) == 1 and matches[0].is_dir and generation == self.__scan_generation:
                return matches[0]
            return None
        return None

    def published_regular_probe(self, file_id: str, session: str) -> tuple[int, dict[str, object]] | None:
        """Peek at the latest completed Active probe without draining the normal scan queue."""
        snapshot = self.__published_probes
        if (snapshot is None or session != self.__session_token or self.__terminate_event.is_set()
                or snapshot[0] != self.__scan_generation or self.__queue is None):
            return None
        proof = snapshot[1].get(file_id)
        return (snapshot[0], proof) if isinstance(proof, dict) else None

    def __publish_result(self, result: ScannerResult) -> None:
        assert self.__queue is not None
        if result.source is None:
            result.source = self.source
        before_enqueue_monotonic_ms = None
        with suppress(Exception):
            if _breadcrumb_effectively_enabled(self.__breadcrumb_trace, "scanner_process", "info"):
                before_enqueue_monotonic_ms = time.monotonic_ns() // 1_000_000
        if result.producer == "active":
            with suppress(Exception):
                result.active_read_finished_ns = time.monotonic_ns()
        was_published = _publish_bounded_result(self.__queue, result)
        # Retain only the bounded probe map, not the scan or its inventory.
        # The producer hands off ownership at publication, and a new scan
        # generation invalidates this snapshot even before its result arrives.
        if result.producer == "active":
            self.__published_probes = (
                (result.generation, result.pending_regular_proofs)
                if was_published and result.is_scan_final and not result.failed
                and result.session_token == self.__session_token and result.pending_regular_proofs else None
            )
        after_enqueue_monotonic_ms = None
        if before_enqueue_monotonic_ms is not None:
            with suppress(Exception):
                after_enqueue_monotonic_ms = time.monotonic_ns() // 1_000_000
        self.__notify_result_available()
        if after_enqueue_monotonic_ms is not None:
            with suppress(Exception):
                self.__record_publication(result, was_published, before_enqueue_monotonic_ms, after_enqueue_monotonic_ms)

    def __record_publication(
            self, result: ScannerResult, was_published: bool,
            before_enqueue_monotonic_ms: int | None, after_enqueue_monotonic_ms: int,
    ) -> None:
        details: dict[str, object] = {
            "scanner_side": _scanner_side(self.__scanner),
            "session_digest": trace_session_digest(result.session_token),
            "generation": result.generation,
            "targeted": result.is_targeted_scan,
            "full": result.is_full_snapshot,
            "final": result.is_scan_final,
            "progress": result.is_progress,
            "failed": result.failed,
            "queue_published": was_published,
            "monotonic_before_enqueue_ms": before_enqueue_monotonic_ms,
            "monotonic_ms": after_enqueue_monotonic_ms,
            "utc": datetime.now(timezone.utc).isoformat(),
            "file_count": len(result.files),
            "failed_local_namespace_pair_count": len(result.failed_local_namespace_by_pair),
        }
        # The parent sees one emitted result at a time; unlike the old
        # inline path, it cannot report a scan-wide accumulated root_count.
        details.update(_scan_pair_trace_membership(result.scanned_path_pair_ids, "scanned"))
        details.update(_scan_pair_trace_membership(result.completed_path_pair_ids, "completed"))
        details.update(_scan_pair_trace_membership(result.unknown_path_pair_ids, "unknown"))
        self.__record_breadcrumb(
            "scan_result_published" if was_published else "scan_result_dropped",
            details,
            event_type=("failure" if not was_published and result.is_scan_final else "state_transition"),
        )

    def __notify_result_available(self) -> None:
        callback = self.__result_available_callback
        if callback is None:
            return
        try:
            callback()
        except Exception:
            # A wake hook is advisory and must never break scanning.
            pass

    def __teardown_scan_worker(self, terminate: bool = True) -> None:
        worker = self.__scan_worker
        connection = self.__scan_worker_control_connection
        self.__scan_worker = None
        self.__release_startup_order()
        self.__scan_worker_control_connection = None
        self.__scan_worker_pending_status = None
        self.__scan_worker_started_at = None
        self.__scan_worker_target_path_pair_ids = None
        if connection is not None:
            connection.close()
        if worker is None:
            return
        if worker.pid is not None:
            if terminate and worker.is_alive():
                worker.terminate()
            worker.join(timeout=1)
            if worker.is_alive():
                worker.kill()
                worker.join(timeout=1)
        if not worker.is_alive():
            worker.close()

    def close_queues(self) -> None:
        if self.__queue_is_multiprocessing and self.__queue is not None:
            self.__queue.close()
            self.__queue.join_thread()
        self.__queue = None
        self.__queue_is_multiprocessing = False
        self.__scan_target_queue = None
        self.__wake_event = None
        self._mp_log_queue = None
        self._mp_log_level = None

    def __trace_corr_id(self) -> str:
        return opaque_trace_correlation(
            self.__trace_path_pair_id() or self.__scanner.__class__.__name__
        )

    def __trace_path_pair_id(self) -> Optional[str]:
        path_pair_id = getattr(self.__scanner, "path_pair_id", None)
        return path_pair_id if isinstance(path_pair_id, str) else None

    def __trace_path_pair_name(self) -> Optional[str]:
        path_pair_name = getattr(self.__scanner, "path_pair_name", None)
        return path_pair_name if isinstance(path_pair_name, str) else None

    def __record_breadcrumb(self, message: str,
                            details: dict[str, object] | Callable[[], dict[str, object]],
                            event_type: str = "state_transition",
                            corr_id: str | None = None, flow_id: str | None = None,
                            path_pair_id: str | None = None, path_pair_name: str | None = None) -> None:
        try:
            if not _breadcrumb_effectively_enabled(self.__breadcrumb_trace, "scanner_process", "info"):
                return
            if callable(details):
                details = details()
            self.__breadcrumb_trace.record(
                "scanner_process",
                message,
                details,
                stage="scan",
                event_type=event_type,
                corr_id=corr_id if corr_id is not None else (
                    "{}:{}:{}".format(
                        details.get("scanner_side", _scanner_side(self.__scanner)),
                        details.get("session_digest", trace_session_digest(self.__session_token)),
                        details["generation"],
                    ) if "generation" in details else self.__trace_corr_id()
                ),
                flow_id=opaque_trace_correlation(flow_id) if flow_id is not None else None,
                category="scanner_process",
                level="info",
            )
        except Exception:
            # Trace retention is advisory and cannot interrupt scanner work.
            return

    def __record_scan_started(self, scan_target_path_pair_ids: Optional[set[str]], flow_id: str,
                              *, generation: int | None = None) -> None:
        if not _breadcrumb_effectively_enabled(self.__breadcrumb_trace, "scanner_process", "info"):
            return
        monotonic_ms = int(time.monotonic_ns() / 1_000_000)
        self.__record_breadcrumb("scan_started", {
            "targeted": scan_target_path_pair_ids is not None,
            "scanner_side": _scanner_side(self.__scanner),
            "generation": self.__scan_generation + 1 if generation is None else generation,
            "session_digest": trace_session_digest(self.__session_token),
            "utc": datetime.now(timezone.utc).isoformat(),
            "monotonic_ms": monotonic_ms,
            **_scan_pair_trace_membership(scan_target_path_pair_ids, "requested"),
        }, flow_id=flow_id)

    def pop_latest_result(self, max_items: int = _MAX_SCAN_QUEUE_ITEMS_PER_POP) -> Optional[ScannerResult]:
        """
        Process-safe method to retrieve latest scan result
        Returns None if no new scan result was generated since the last time
        this method was called.  At most ``max_items`` queue entries are
        consumed; entries left behind are observed by a later tick.
        :return:
        """
        if max_items <= 0:
            return None
        latest_scan = None
        for _ in range(max_items):
            try:
                assert self.__queue is not None
                item = self.__queue.get(block=False)
                if isinstance(item, _ScannerQueueReleaseMarker):
                    continue
                latest_scan = item
            except queue.Empty:
                break
            except (OSError, EOFError) as exc:
                self.logger.warning("Scanner queue read failed: {}".format(exc))
                return latest_scan
        return latest_scan

    def pop_results(self, max_items: int = _MAX_SCAN_QUEUE_ITEMS_PER_POP) -> List[ScannerResult]:
        """Drain queued scan events in publication order.

        ``pop_latest_result`` remains for legacy callers that intentionally
        coalesce snapshots.  Progressive reconciliation uses this bounded
        drain so a manifest and root batches cannot be dropped between ticks;
        entries remaining after ``max_items`` are consumed by a later tick.
        """
        if max_items <= 0:
            return []
        results: List[ScannerResult] = []
        for _ in range(max_items):
            try:
                assert self.__queue is not None
                item = self.__queue.get(block=False)
                if isinstance(item, _ScannerQueueReleaseMarker):
                    continue
                if isinstance(item, ScannerResult):
                    results.append(item)
            except queue.Empty:
                break
            except (OSError, EOFError) as exc:
                self.logger.warning("Scanner queue read failed: {}".format(exc))
                break
        return results

    def allow_completion(self, pair: str) -> None:
        if self.__interval_in_ms >= ScanSchedule.COMPLETION_WINDOW_MS:
            return
        schedule = self.__scan_target_queue
        if schedule is not None and self.__configured_path_pair_ids and pair in self.__configured_path_pair_ids:
            schedule.allow_completion(pair)

    def prefer_roots(self, pair: str, names: frozenset[str]) -> None:
        """Set visit order without scheduling a targeted scan or waking the coordinator."""
        assert self.__scan_target_queue is not None
        self.__scan_target_queue.prefer_roots(pair, names)

    def retired_source(self, pair: str, root: str) -> None:
        """Invalidate only listings already open on this scanner instance."""
        if self.__scan_target_queue is not None:
            self.__scan_target_queue.committed_move(pair, None, root)

    def committed_move(self, pair: str, root: str, session: str, generation: int) -> None:
        if self.__scan_target_queue is not None and session == self.__session_token:
            self.__scan_target_queue.committed_move(pair, generation, root)

    def prefer_pending_folder(self, pair: str, name: str) -> None:
        schedule = self.__scan_target_queue
        if schedule is not None and self.__configured_path_pair_ids and pair in self.__configured_path_pair_ids:
            schedule.prefer_pending_folder(pair, name)

    def force_scan(self, path_pair_id: Optional[str] = None, *, caller: str = "unspecified",
                   first: tuple[str, ...] = ()) -> None:
        """Force process to wake and do an immediate scan"""
        target_queue = self.__scan_target_queue
        assert target_queue is not None
        try:
            trace_enabled = _breadcrumb_effectively_enabled(self.__breadcrumb_trace, "scanner_process", "info")
        except Exception:
            trace_enabled = False
        if trace_enabled:
            try:
                requested_utc = datetime.now(timezone.utc).isoformat()
                requested_monotonic_ms = int(time.monotonic_ns() / 1_000_000)
                requested_generation = self.__scan_generation
            except Exception:
                trace_enabled = False
        decision = target_queue.request(path_pair_id, first=first, caller=caller)
        assert self.__wake_event is not None
        self.__wake_event.set()
        if trace_enabled:
            try:
                scan_run_ref = trace_session_digest(self.__session_token)
                caller = caller if type(caller) is str and caller in SCAN_CALLERS else "unspecified"
                self.__record_breadcrumb("force_scan", {
                    "decision": decision,
                    "request_correlation": _scan_pair_trace_token(path_pair_id),
                    "scanner_side": _scanner_side(self.__scanner),
                    "session_digest": scan_run_ref,
                    "scan_run_ref": scan_run_ref,
                    "current_generation": requested_generation,
                    "utc": requested_utc,
                    "monotonic_ms": requested_monotonic_ms,
                    "caller": caller,
                })
            except Exception:
                pass

    def set_accepted_root_fingerprints(self, fingerprints: object) -> None:
        """Stage model-owned accepted root digests for the next scan admission."""
        with self.__scan_admission_lock:
            # The accepted map is model-owned.  Copy it at the process boundary
            # so a later accumulator update cannot alter the snapshot already
            # selected for a worker.  Preserve unusual legacy inputs if they
            # cannot be copied; concrete remote scanners normally receive dicts.
            try:
                self.__pending_accepted_root_fingerprints = copy.deepcopy(fingerprints)
            except Exception:
                self.__pending_accepted_root_fingerprints = fingerprints
            self.__has_pending_accepted_root_fingerprints = True

    def __apply_pending_accepted_root_fingerprints(self) -> None:
        """Transfer the staged hint while the next scan is being admitted."""
        if not self.__has_pending_accepted_root_fingerprints:
            return
        setter = getattr(self.__scanner, "set_accepted_root_fingerprints", None)
        if callable(setter):
            setter(self.__pending_accepted_root_fingerprints)

    def prioritize_scan(self, path_pair_id: str, *, require_successor: bool = False) -> None:
        """Move one selected pair ahead of ordinary full-scan work."""
        if not isinstance(path_pair_id, str) or not path_pair_id:
            return
        requested_utc = None
        requested_monotonic_ms = None
        try:
            requested_utc = datetime.now(timezone.utc).isoformat()
            requested_monotonic_ms = int(time.monotonic_ns() / 1_000_000)
        except Exception:
            # Missing diagnostic timestamps omit the event, never the request.
            requested_utc = requested_monotonic_ms = None
        current_generation = self.__scan_generation
        schedule = self.__scan_target_queue
        assert schedule is not None
        active = self.__scan_worker_target_path_pair_ids if self.__recycle_scan_worker else (
            self.__inline_scan_target_path_pair_ids if self.__inline_scan_active.is_set() else None
        )
        if (current_generation == 1 and active is None and self.__parallel_startup
                and (self.__scan_worker is not None or self.__startup_order is not None)):
            # Keep admitted peers alive. If all readers are busy, a waiting
            # selection takes the next slot. Queue still gets a fresh successor.
            order = self.__startup_order
            if order is not None and not require_successor and path_pair_id in self.__parallel_startup:
                order.prefer(path_pair_id)
            active = set(self.__parallel_startup)
        decision = schedule.prioritize(path_pair_id, active, successor=require_successor)
        if decision != "coalesced_active":
            if current_generation == 0:
                self.__priority_requires_full_followup = True
            if self.__recycle_scan_worker:
                self.__priority_interrupt_event.set()
            assert self.__wake_event is not None
            self.__wake_event.set()
        if decision != "coalesced_active" or not self.__recycle_scan_worker:
            self.__increment_diagnostic("scan_priority_requests")
        self.__record_priority_request(
            path_pair_id, decision, current_generation, require_successor, requested_utc, requested_monotonic_ms,
        )

    def __record_priority_request(
            self, path_pair_id: str, decision: str, current_generation: int,
            require_successor: bool, requested_utc: Optional[str],
            requested_monotonic_ms: Optional[int],
    ) -> None:
        """Emit bounded priority-request evidence outside scheduler locks."""
        try:
            if requested_utc is None or requested_monotonic_ms is None:
                return
            scanner_side = _scanner_side(self.__scanner)
            session_digest = trace_session_digest(self.__session_token)
            request_correlation = _scan_pair_trace_token(path_pair_id)
            self.__record_breadcrumb("scan_priority_requested", {
                "schema": "scan_priority_request.v1",
                "decision": decision,
                "request_correlation": request_correlation,
                "scanner_side": scanner_side,
                "scan_digest": session_digest,
                "current_generation": current_generation,
                "require_successor": bool(require_successor),
                "utc": requested_utc,
                "monotonic_ms": requested_monotonic_ms,
            }, event_type="diagnostic", corr_id="{}:{}:{}".format(
                scanner_side, session_digest, current_generation,
            ))
        except Exception:
            # Priority scheduling must remain independent of diagnostic work.
            return

    def priority_state(self, path_pair_id: object) -> str:
        schedule = self.__scan_target_queue
        if not isinstance(path_pair_id, str) or not path_pair_id or schedule is None:
            return "absent"
        if schedule.priority_pending(path_pair_id):
            return "queued"
        targets = self.__scan_worker_target_path_pair_ids if self.__recycle_scan_worker else (
            self.__inline_scan_target_path_pair_ids
        )
        return "active" if targets is not None and path_pair_id in targets else "absent"

    def __increment_diagnostic(self, counter: str) -> None:
        diagnostics = self.__performance_diagnostics
        if diagnostics is None:
            return
        try:
            diagnostics.increment(counter)
        except Exception:
            pass
