# Copyright 2024, RapidCopy Contributors, All rights reserved.

import logging
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
import threading
from typing import Callable, List, Optional

from .scanner_process import IScanner, ScannerError, ScanProgressCallback
from .local_scanner import LocalScanner
from .remote_scanner import RemoteScanLease, RemoteScanner
from common import overrides
from common.performance_diagnostics import (
    DURATION_LOCAL_SCAN_AGGREGATION,
    DURATION_REMOTE_SCAN_AGGREGATION,
    PerformanceDiagnosticsCollector,
)
from system import SystemFile


def _run_bounded_scan_tasks(scanners: List[object], scan_one: Callable[[object], object],
                            thread_name_prefix: str) -> List[object]:
    """Run one task per selected scanner with a bounded rolling worker pool.

    ``Executor.map`` submits the whole iterable up front and yields results in
    input order.  That ordering can leave later path pairs invisible when an
    early worker is slow or fails.  Keep at most four futures in flight, submit
    the next scanner as soon as any worker finishes, and restore input order
    only after every selected pair has had a chance to run.
    """
    if not scanners:
        return []

    max_workers = min(4, len(scanners))
    completed: dict[int, object] = {}
    pending = {}
    next_index = 0
    fatal_error: Optional[Exception] = None

    with ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix=thread_name_prefix) as executor:
        while next_index < max_workers:
            pending[executor.submit(scan_one, scanners[next_index])] = next_index
            next_index += 1

        while pending:
            done, _ = wait(tuple(pending), return_when=FIRST_COMPLETED)
            for future in done:
                index = pending.pop(future)
                try:
                    completed[index] = future.result()
                except Exception as error:
                    fatal_error = error

            if fatal_error is not None:
                # A fatal worker error preserves the existing fail-fast
                # contract.  Cancel queued futures; running tasks are joined
                # by the executor context before the error is re-raised.
                for future in pending:
                    future.cancel()
                break

            for _ in done:
                if next_index < len(scanners):
                    pending[executor.submit(scan_one, scanners[next_index])] = next_index
                    next_index += 1

    if fatal_error is not None:
        raise fatal_error

    ordered_results: List[object] = []
    for index in range(len(scanners)):
        result = completed[index]
        ordered_results.append(result)
    return ordered_results


class MultiPathLocalScanner(IScanner):
    """
    Scanner that aggregates local scan results from multiple path pairs.
    """

    def __init__(
        self,
        scanners: List[LocalScanner],
        performance_diagnostics: Optional[PerformanceDiagnosticsCollector] = None,
    ):
        self.logger = logging.getLogger("MultiPathLocalScanner")
        self.__scanners = scanners
        self.__performance_diagnostics = performance_diagnostics
        self.__scan_target_path_pair_ids: Optional[set[str]] = None
        self.__progress_callback: Optional[ScanProgressCallback] = None
        self.__failed_path_pair_ids: set[str | None] = set()
        self.__priority_lock = threading.Lock()
        self.__priority_path_pair_ids: set[str] = set()

    @overrides(IScanner)
    def set_base_logger(self, base_logger: logging.Logger) -> None:
        self.logger = base_logger.getChild("MultiPathLocalScanner")
        for scanner in self.__scanners:
            scanner.set_base_logger(self.logger)

    def set_breadcrumb_trace(self, breadcrumb_trace: object) -> None:
        """Forward the worker-local emitter to every local path-pair scanner."""
        for scanner in self.__scanners:
            setter = getattr(scanner, "set_breadcrumb_trace", None)
            if callable(setter):
                setter(breadcrumb_trace)

    def private_terminal_source(self, path_pair_id: Optional[str]) -> Optional[dict[str, object]]:
        matches = [scanner for scanner in self.__scanners if scanner.path_pair_id == path_pair_id]
        if len(matches) != 1:
            return {"outcome": "pair_ambiguous"} if matches else None
        return matches[0].private_terminal_source(path_pair_id)

    def private_terminal_regular_lineage(self, path_pair_id: Optional[str]) -> Optional[dict[str, object]]:
        matches = [scanner for scanner in self.__scanners if scanner.path_pair_id == path_pair_id]
        if len(matches) != 1:
            return {"state": "pair_ambiguous"} if matches else None
        return matches[0].private_terminal_regular_lineage(path_pair_id)

    @overrides(IScanner)
    def set_progress_callback(self, callback: Optional[ScanProgressCallback]) -> None:
        self.__progress_callback = callback
        for scanner in self.__scanners:
            scanner.set_progress_callback(callback)

    def set_scan_target_path_pair_ids(self, path_pair_ids: Optional[set[str]]) -> None:
        self.__scan_target_path_pair_ids = None if path_pair_ids is None else set(path_pair_ids)

    def prioritize_path_pair(self, path_pair_id: str) -> None:
        """Reserve one extra startup worker for a newly selected pair."""
        with self.__priority_lock:
            self.__priority_path_pair_ids.add(path_pair_id)

    @overrides(IScanner)
    def scanned_path_pair_ids(self) -> set[str | None]:
        if self.__scan_target_path_pair_ids is not None:
            return {
                scanner.path_pair_id for scanner in self.__scanners
                if scanner.path_pair_id in self.__scan_target_path_pair_ids
            }
        return {scanner.path_pair_id for scanner in self.__scanners}

    @overrides(IScanner)
    def failed_path_pair_ids(self) -> set[str | None]:
        return set(self.__failed_path_pair_ids)

    @overrides(IScanner)
    def scan(self) -> List[SystemFile]:
        all_files: List[SystemFile] = []
        recoverable_errors: List[str] = []
        failure_origin: Optional[dict[str, object]] = None
        failed_local_namespace_by_pair: dict[Optional[str], frozenset[str]] = {}
        local_access_denied_pairs: set[str | None] = set()
        recoverable_error_count = 0
        self.__failed_path_pair_ids = set()
        scanners = [scanner for scanner in self.__scanners if self.__scan_target_path_pair_ids is None or
                    scanner.path_pair_id in self.__scan_target_path_pair_ids]

        def scan_one(scanner: LocalScanner) -> tuple[LocalScanner, List[SystemFile], Optional[ScannerError]]:
            try:
                return scanner, scanner.scan(), None
            except ScannerError as err:
                if not err.recoverable:
                    raise
                return scanner, err.files or [], err

        scan_results = self.__run_priority_bounded_tasks(scanners, scan_one)
        aggregation_started = self.__begin_stage(DURATION_LOCAL_SCAN_AGGREGATION)
        try:
            for scanner, files, err in scan_results:
                if err is not None:
                    recoverable_error_count += 1
                    if scanner.path_pair_id in err.local_access_denied_pairs:
                        local_access_denied_pairs.add(scanner.path_pair_id)
                    namespace = err.failed_local_namespace_by_pair.get(scanner.path_pair_id)
                    if namespace is not None:
                        failed_local_namespace_by_pair[scanner.path_pair_id] = namespace
                    try:
                        child_failure_origin = getattr(err, "failure_origin", None)
                        if recoverable_error_count == 1 and isinstance(child_failure_origin, dict):
                            failure_origin = dict(child_failure_origin)
                        else:
                            failure_origin = None
                    except Exception:
                        failure_origin = None
                    error_message = "Failed to scan local path for pair '{}': {}".format(
                        scanner.path_pair_name, str(err)
                    )
                    self.logger.warning(error_message)
                    if not err.recoverable:
                        raise err
                    self.__failed_path_pair_ids.add(scanner.path_pair_id)
                    recoverable_errors.append(error_message)
                for system_file in files:
                    system_file.path_pair_id = scanner.path_pair_id
                    system_file.path_pair_name = scanner.path_pair_name
                all_files.extend(files)
        finally:
            self.__finish_stage(DURATION_LOCAL_SCAN_AGGREGATION, aggregation_started)
        if recoverable_errors:
            raise ScannerError(
                "Local scan completed with recoverable errors: {}".format("; ".join(recoverable_errors)),
                recoverable=True,
                files=all_files,
                failure_origin=failure_origin if recoverable_error_count == 1 else None,
                failed_local_namespace_by_pair=failed_local_namespace_by_pair,
                local_access_denied_pairs=local_access_denied_pairs,
            )
        return all_files

    def __take_priority_index(self, scanners: List[LocalScanner], remaining: List[int]) -> Optional[int]:
        with self.__priority_lock:
            for index in remaining:
                path_pair_id = scanners[index].path_pair_id
                if path_pair_id in self.__priority_path_pair_ids:
                    self.__priority_path_pair_ids.discard(path_pair_id)
                    return index
            # Drop requests for pairs not participating in this generation.
            active_ids = {scanners[index].path_pair_id for index in remaining}
            self.__priority_path_pair_ids.intersection_update(active_ids)
        return None

    def __run_priority_bounded_tasks(
        self,
        scanners: List[LocalScanner],
        scan_one: Callable[[LocalScanner], tuple[LocalScanner, List[SystemFile], Optional[ScannerError]]],
    ) -> List[tuple[LocalScanner, List[SystemFile], Optional[ScannerError]]]:
        """Run four ordinary pairs while reserving one slot for UI priority."""
        if not scanners:
            return []
        normal_workers = min(4, len(scanners))
        total_workers = min(normal_workers + 1, len(scanners))
        completed: dict[int, tuple[LocalScanner, List[SystemFile], Optional[ScannerError]]] = {}
        pending: dict[object, int] = {}
        remaining = list(range(len(scanners)))
        fatal_error: Optional[Exception] = None

        with ThreadPoolExecutor(max_workers=total_workers, thread_name_prefix="local-scan") as executor:
            def submit(index: int) -> None:
                remaining.remove(index)
                pending[executor.submit(scan_one, scanners[index])] = index

            while remaining and len(pending) < normal_workers:
                submit(remaining[0])

            while pending:
                priority_index = self.__take_priority_index(scanners, remaining)
                if priority_index is not None and len(pending) < total_workers:
                    submit(priority_index)
                    diagnostics = self.__performance_diagnostics
                    if diagnostics is not None:
                        try:
                            diagnostics.increment("scan_priority_targeted_runs")
                        except Exception:
                            pass

                done, _ = wait(tuple(pending), timeout=0.05, return_when=FIRST_COMPLETED)
                for future in done:
                    index = pending.pop(future)
                    try:
                        completed[index] = future.result()
                    except Exception as error:
                        fatal_error = error
                if fatal_error is not None:
                    for future in pending:
                        future.cancel()
                    break
                while remaining and len(pending) < normal_workers:
                    priority_index = self.__take_priority_index(scanners, remaining)
                    submit(priority_index if priority_index is not None else remaining[0])

        if fatal_error is not None:
            raise fatal_error
        return [completed[index] for index in range(len(scanners))]

    def __begin_stage(self, metric: str) -> object:
        diagnostics = self.__performance_diagnostics
        if diagnostics is None:
            return None
        try:
            return diagnostics.begin_duration(metric)
        except Exception:
            return None

    def __finish_stage(self, metric: str, started_at: object) -> None:
        if started_at is None:
            return
        diagnostics = self.__performance_diagnostics
        if diagnostics is None:
            return
        try:
            diagnostics.finish_duration(metric, started_at)  # type: ignore[arg-type]
        except Exception:
            pass

    def pop_managed_extract_file_ids(self) -> List[str]:
        managed_extract_file_ids: List[str] = []
        for scanner in self.__scanners:
            managed_extract_file_ids.extend(scanner.pop_managed_extract_file_ids())
        return sorted(set(managed_extract_file_ids))


class MultiPathRemoteScanner(IScanner):
    """
    Scanner that aggregates remote scan results from multiple path pairs.
    """

    def __init__(
        self,
        scanners: List[RemoteScanner],
        performance_diagnostics: Optional[PerformanceDiagnosticsCollector] = None,
    ):
        self.logger = logging.getLogger("MultiPathRemoteScanner")
        self.__scanners = scanners
        self.__performance_diagnostics = performance_diagnostics
        self.__scan_target_path_pair_ids: Optional[set[str]] = None
        self.__failed_path_pair_ids: set[str | None] = set()

    @overrides(IScanner)
    def set_base_logger(self, base_logger: logging.Logger) -> None:
        self.logger = base_logger.getChild("MultiPathRemoteScanner")
        for scanner in self.__scanners:
            scanner.set_base_logger(self.logger)

    def set_scan_target_path_pair_ids(self, path_pair_ids: Optional[set[str]]) -> None:
        self.__scan_target_path_pair_ids = None if path_pair_ids is None else set(path_pair_ids)

    def set_accepted_root_fingerprints(self, fingerprints: object) -> None:
        """Route model-owned accepted root hints to their matching remote pair."""
        mapping = fingerprints if isinstance(fingerprints, dict) else {}
        for scanner in self.__scanners:
            scanner.set_accepted_root_fingerprints(mapping.get(scanner.path_pair_id, {}))

    def __getstate__(self) -> dict[str, object]:
        state = self.__dict__.copy()
        state["_MultiPathRemoteScanner__performance_diagnostics"] = None
        return state

    @overrides(IScanner)
    def set_progress_callback(self, callback: Optional[ScanProgressCallback]) -> None:
        for scanner in self.__scanners:
            scanner.set_progress_callback(callback)

    def set_performance_diagnostics(self, diagnostics: object) -> None:
        self.__performance_diagnostics = diagnostics
        for scanner in self.__scanners:
            setter = getattr(scanner, "set_performance_diagnostics", None)
            if callable(setter):
                setter(diagnostics)

    def set_breadcrumb_trace(self, breadcrumb_trace: object) -> None:
        """Propagate the worker-local breadcrumb emitter to remote members."""
        for scanner in self.__scanners:
            setter = getattr(scanner, "set_breadcrumb_trace", None)
            if callable(setter):
                setter(breadcrumb_trace)

    @overrides(IScanner)
    def scanned_path_pair_ids(self) -> set[str | None]:
        if self.__scan_target_path_pair_ids is not None:
            return {
                scanner.path_pair_id for scanner in self.__scanners
                if scanner.path_pair_id in self.__scan_target_path_pair_ids
            }
        return {scanner.path_pair_id for scanner in self.__scanners}

    @overrides(IScanner)
    def failed_path_pair_ids(self) -> set[str | None]:
        return set(self.__failed_path_pair_ids)

    def __begin_stage(self) -> object:
        diagnostics = self.__performance_diagnostics
        if diagnostics is None:
            return None
        try:
            return diagnostics.begin_duration(DURATION_REMOTE_SCAN_AGGREGATION)
        except Exception:
            return None

    def __finish_stage(self, started_at: object) -> None:
        if started_at is None:
            return
        diagnostics = self.__performance_diagnostics
        if diagnostics is None:
            return
        try:
            diagnostics.finish_duration(DURATION_REMOTE_SCAN_AGGREGATION, started_at)  # type: ignore[arg-type]
        except Exception:
            pass

    def export_recycled_state(self) -> tuple[object, ...]:
        return tuple(scanner.export_recycled_state() for scanner in self.__scanners)

    def apply_recycled_state(self, state: object) -> None:
        if not isinstance(state, tuple) or len(state) != len(self.__scanners):
            raise TypeError("Invalid recycled multi-path remote scanner state")
        for scanner, scanner_state in zip(self.__scanners, state):
            scanner.apply_recycled_state(scanner_state)

    @overrides(IScanner)
    def scan(self) -> List[SystemFile]:
        all_files: List[SystemFile] = []
        recoverable_errors: List[str] = []
        self.__failed_path_pair_ids = set()
        scanners = [scanner for scanner in self.__scanners if self.__scan_target_path_pair_ids is None or
                    scanner.path_pair_id in self.__scan_target_path_pair_ids]

        # RemoteScanner performs setup (including scanfs check/copy) and the
        # scan over one SSH transport.  Keep a generation serialized while any
        # selected scanner is still on its first run: multiple first-run
        # transports to the same destination can contend for one password
        # prompt.  Once all selected scanners have completed setup, refreshes
        # use the bounded worker pool to avoid making every refresh wait for
        # the slowest path pair.
        first_run_states = [self.__scanner_is_first_run(scanner) for scanner in scanners]

        def scan_one(scanner: RemoteScanner, lease_held: bool = False) -> tuple[RemoteScanner, List[SystemFile], Optional[ScannerError]]:
            err: Optional[ScannerError] = None
            try:
                files = scanner.scan_with_remote_scan_lease_held() if lease_held else scanner.scan()
            except ScannerError as scan_error:
                if not scan_error.recoverable:
                    raise
                err = scan_error
                files = scan_error.files or []
            return scanner, files, err

        generation_lease = self.__shared_generation_lease(scanners)
        if generation_lease is None:
            scan_results = self.__run_scan_tasks(scanners, scan_one, first_run_states)
        else:
            # Keep the existing OS lease as the cross-generation SSH boundary,
            # but acquire it once for an actual reusable-master generation.
            # Members must not reacquire the non-reentrant lease while the
            # bounded refresh pool is active.
            control_master = None
            with generation_lease.hold():
                control_master = scanners[0].create_generation_ssh_reuse()
                if control_master is not None:
                    # Establish the cleanup owner before any remaining member
                    # assignment can fail.
                    scanners[0].set_generation_ssh_reuse(control_master)
                    try:
                        for scanner in scanners[1:]:
                            scanner.set_generation_ssh_reuse(control_master)
                        scan_results = self.__run_scan_tasks(
                            scanners, lambda scanner: scan_one(scanner, lease_held=True), first_run_states)
                    finally:
                        try:
                            scanners[0].close_generation_ssh_reuse()
                        except Exception:
                            self.logger.warning("Failed to clean up generation-local SSH reuse", exc_info=True)
                        finally:
                            for scanner in scanners:
                                scanner.clear_generation_ssh_reuse()
            if control_master is None:
                # Reuse is optional.  Run legacy member scans only after the
                # outer lease is released, so each scanner can acquire it.
                scan_results = self.__run_scan_tasks(scanners, scan_one, first_run_states)

        for scanner, files, err in scan_results:
            aggregation_started = self.__begin_stage()
            try:
                if err is not None:
                    error_message = "Failed to scan remote path for pair '{}': {}".format(
                        scanner.path_pair_name, str(err)
                    )
                    self.logger.warning(error_message)
                    if not err.recoverable:
                        raise err
                    self.__failed_path_pair_ids.add(scanner.path_pair_id)
                    recoverable_errors.append(error_message)
                for system_file in files:
                    system_file.path_pair_id = scanner.path_pair_id
                    system_file.path_pair_name = scanner.path_pair_name
                all_files.extend(files)
            finally:
                self.__finish_stage(aggregation_started)
        if recoverable_errors:
            raise ScannerError(
                "Remote scan completed with recoverable errors: {}".format("; ".join(recoverable_errors)),
                recoverable=True,
                files=all_files
            )
        return all_files

    @staticmethod
    def __run_scan_tasks(scanners: List[RemoteScanner], scan_one, first_run_states: List[bool]):
        if any(first_run_states):
            return [scan_one(scanner) for scanner in scanners]
        return _run_bounded_scan_tasks(scanners, scan_one, "remote-scan")

    @staticmethod
    def __shared_generation_lease(scanners: List[RemoteScanner]) -> Optional[RemoteScanLease]:
        # Preserve mocks/custom scanners and one-scanner behavior exactly. The
        # aggregate ownership path is only safe when every selected concrete
        # RemoteScanner shares the same cross-generation lease.
        if len(scanners) < 2 or not all(isinstance(scanner, RemoteScanner) for scanner in scanners):
            return None
        lease = scanners[0].generation_remote_scan_lease()
        reuse_key = scanners[0].generation_ssh_reuse_key()
        if reuse_key is None or lease is None or any(
                scanner.generation_remote_scan_lease() is not lease or
                scanner.generation_ssh_reuse_key() != reuse_key
                for scanner in scanners):
            return None
        return lease

    @staticmethod
    def __scanner_is_first_run(scanner: object) -> bool:
        exporter = getattr(scanner, "export_recycled_state", None)
        if not callable(exporter):
            # Unknown scanner state is not safe to run concurrently with a
            # first-run SSH setup, so retain the conservative serial behavior.
            return True
        try:
            state = exporter()
            first_run = state[0]
        except Exception:
            return True
        return first_run if isinstance(first_run, bool) else True
