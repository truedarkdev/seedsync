# Copyright 2024, RapidCopy Contributors, All rights reserved.

import logging
from typing import Callable, List, Optional

from .schedule import ScanSchedule, StartupOrder, SupersededPlacement, run_bounded
from .contract import IScanner, ScannerError, ScanProgressCallback, Traversal
from .local_scanner import LocalScanner
from ..retirement_overlap import ClaimWatch
from .staging_origin import StageRun
from .remote_scanner import GenerationInstall, RemoteScanLease, RemoteScanner
from common import overrides
from common.performance_diagnostics import (
    begin_optional_duration,
    finish_optional_duration,
    DURATION_LOCAL_SCAN_AGGREGATION,
    DURATION_REMOTE_SCAN_AGGREGATION,
    PerformanceDiagnosticsCollector,
)
from system import SystemFile


class MultiPathLocalScanner(IScanner):
    """
    Scanner that aggregates local scan results from multiple path pairs.
    """
    source = "local"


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
        self.__schedule = ScanSchedule()
        self.__standalone = True
        self.__superseded: set[str | None] = set()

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

    def set_stage_run(self, run: StageRun | None) -> None:
        for scanner in self.__scanners:
            scanner.set_stage_run(run)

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
        self.__superseded.clear()

    def revisit_directory(self, pair: str, root: str) -> SystemFile | None:
        matches = [scanner for scanner in self.__scanners if scanner.path_pair_id == pair]
        return matches[0].revisit_directory(root) if len(matches) == 1 else None

    def selected_pair(self, pair: str, roots: tuple[str, ...]) -> "MultiPathLocalScanner":
        """Scan the ordinary manifest, visiting the requested roots first."""
        selected, = (scanner for scanner in self.__scanners if scanner.path_pair_id == pair)
        reader = MultiPathLocalScanner([selected.isolated()], self.__performance_diagnostics)
        order = ScanSchedule(self.__schedule)
        order.request(pair, first=roots)
        order.take()
        reader.bind_schedule(order)
        return reader

    def track_placement_scan(self, generation: int | None, pair: str) -> None:
        self.__schedule.track_placement_scan(generation, {pair})

    def watch_retirements(self, watch: ClaimWatch) -> None:
        selected, = self.__scanners
        selected.claim_watch = watch

    def record_claim_retry(self) -> None:
        if self.__performance_diagnostics is not None:
            self.__performance_diagnostics.increment("local_retired_claim_scan_retries")

    def prioritize_path_pair(self, path_pair_id: str) -> None:
        """Reserve one extra startup worker for a newly selected pair."""
        self.__schedule.prioritize(path_pair_id, None, successor=True)

    def bind_schedule(self, schedule: ScanSchedule) -> None:
        self.__schedule = schedule
        self.__standalone = False
        for scanner in self.__scanners:
            bind = getattr(scanner, "bind_schedule", None)
            if callable(bind):
                bind(schedule)

    @overrides(IScanner)
    def scanned_path_pair_ids(self) -> set[str | None]:
        targets = self.__scan_target_path_pair_ids
        return {scanner.path_pair_id for scanner in self.__scanners
                if scanner.path_pair_id not in self.__superseded
                and (targets is None or scanner.path_pair_id in targets)}

    @overrides(IScanner)
    def failed_path_pair_ids(self) -> set[str | None]:
        return set(self.__failed_path_pair_ids)

    @overrides(IScanner)
    def scan(self) -> List[SystemFile]:
        all_files: List[SystemFile] = []
        recoverable_errors: List[str] = []
        partial: dict[str | None, Traversal] = {}
        failure_origin: Optional[dict[str, object]] = None
        failed_local_namespace_by_pair: dict[Optional[str], frozenset[str]] = {}
        local_access_denied_pairs: set[str | None] = set()
        vanished_stage: dict[str, str] = {}
        recoverable_error_count = 0
        self.__failed_path_pair_ids = set()
        scanners = [scanner for scanner in self.__scanners if self.__scan_target_path_pair_ids is None or
                    scanner.path_pair_id in self.__scan_target_path_pair_ids]

        def scan_one(scanner: LocalScanner) -> tuple[LocalScanner, List[SystemFile], Optional[ScannerError]] | None:
            try:
                return scanner, scanner.scan(), None
            except SupersededPlacement:
                scanner.pop_managed_extract_file_ids()
                return None
            except ScannerError as err:
                if not err.recoverable:
                    raise
                return scanner, err.files or [], err

        ids = [scanner.path_pair_id for scanner in scanners]

        def record_priority() -> None:
            if self.__performance_diagnostics is not None:
                self.__performance_diagnostics.increment("scan_priority_targeted_runs")

        try:
            scan_results = run_bounded(
                scanners, scan_one, "local-scan",
                priority=lambda remaining: self.__schedule.select_waiting(ids, remaining),
                on_priority=record_priority, reserve_local_slot=True,
            )
        finally:
            if self.__standalone:
                self.__schedule.take()
        aggregation_started = begin_optional_duration(self.__performance_diagnostics, DURATION_LOCAL_SCAN_AGGREGATION)
        try:
            for pair, result in zip(ids, scan_results):
                if result is None:
                    self.__superseded.add(pair)
                    continue
                scanner, files, err = result
                if err is not None:
                    recoverable_error_count += 1
                    if scanner.path_pair_id in err.local_access_denied_pairs:
                        local_access_denied_pairs.add(scanner.path_pair_id)
                    if scanner.path_pair_id and scanner.path_pair_id in err.vanished_stage:
                        vanished_stage[scanner.path_pair_id] = err.vanished_stage[scanner.path_pair_id]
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
                    if scanner.path_pair_id in err.partial and scanner.path_pair_id in err.local_access_denied_pairs:
                        # The filesystem scanner already warned once, without
                        # exposing the pair or path. Retain the gaps for safety.
                        error_message = "Skipped unreadable local entries"
                    else:
                        error_message = "Failed to scan local path for pair '{}': {}".format(
                            scanner.path_pair_name, str(err)
                        )
                        self.logger.warning(error_message)
                    if not err.recoverable:
                        raise err
                    if scanner.path_pair_id in err.partial:
                        partial[scanner.path_pair_id] = err.partial[scanner.path_pair_id]
                    self.__failed_path_pair_ids.add(scanner.path_pair_id)
                    recoverable_errors.append(error_message)
                for system_file in files:
                    system_file.path_pair_id = scanner.path_pair_id
                    system_file.path_pair_name = scanner.path_pair_name
                all_files.extend(files)
        finally:
            finish_optional_duration(self.__performance_diagnostics, DURATION_LOCAL_SCAN_AGGREGATION, aggregation_started)
        if recoverable_errors:
            raise ScannerError(
                "Local scan completed with recoverable errors: {}".format("; ".join(recoverable_errors)),
                recoverable=True,
                partial=partial, files=all_files,
                failure_origin=failure_origin if recoverable_error_count == 1 else None,
                failed_local_namespace_by_pair=failed_local_namespace_by_pair,
                local_access_denied_pairs=local_access_denied_pairs,
                vanished_stage=vanished_stage,
            )
        # A disjoint peer still owns a terminal snapshot and its extract IDs.
        # Never publish an empty successful scan for the interrupted pairs.
        if self.__superseded and not self.scanned_path_pair_ids():
            raise SupersededPlacement
        return all_files

    def pop_managed_extract_file_ids(self) -> List[str]:
        managed_extract_file_ids: List[str] = []
        for scanner in self.__scanners:
            managed_extract_file_ids.extend(scanner.pop_managed_extract_file_ids())
        return sorted(set(managed_extract_file_ids))


RemoteObservation = tuple[RemoteScanner, List[SystemFile], Optional[ScannerError]]


class MultiPathRemoteScanner(IScanner):
    """
    Scanner that aggregates remote scan results from multiple path pairs.
    """
    source = "remote"


    def __init__(
        self,
        scanners: List[RemoteScanner],
        performance_diagnostics: Optional[PerformanceDiagnosticsCollector] = None,
    ):
        self.logger = logging.getLogger("MultiPathRemoteScanner")
        self.__startup_order: StartupOrder | None = None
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
        partial: dict[str | None, Traversal] = {}
        self.__failed_path_pair_ids = set()
        scanners = [scanner for scanner in self.__scanners if self.__scan_target_path_pair_ids is None or
                    scanner.path_pair_id in self.__scan_target_path_pair_ids]

        # First-run authentication and installation must never race. Compatible
        # concrete members share a master and one installation under the lease.
        first_run_states = [self.__scanner_is_first_run(scanner) for scanner in scanners]

        def scan_one(scanner: RemoteScanner, lease_held: bool = False,
                     installation: GenerationInstall | None = None) -> RemoteObservation:
            err: Optional[ScannerError] = None
            try:
                if installation is not None:
                    files = scanner.scan_with_remote_scan_lease_held(installation=installation)
                else:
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
                        if self.__compatible_startup(scanners):
                            shared = GenerationInstall()
                            scan_results = run_bounded(
                                scanners, lambda scanner: scan_one(scanner, True, shared), "remote-startup",
                                priority=lambda remaining: self.__preferred_index(scanners, remaining),
                            )
                        else:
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
            aggregation_started = begin_optional_duration(self.__performance_diagnostics, DURATION_REMOTE_SCAN_AGGREGATION)
            try:
                if err is not None:
                    error_message = "Failed to scan remote path for pair '{}': {}".format(
                        scanner.path_pair_name, str(err)
                    )
                    self.logger.warning(error_message)
                    if not err.recoverable:
                        raise err
                    if scanner.path_pair_id in err.partial:
                        partial[scanner.path_pair_id] = err.partial[scanner.path_pair_id]
                    self.__failed_path_pair_ids.add(scanner.path_pair_id)
                    recoverable_errors.append(error_message)
                for system_file in files:
                    system_file.path_pair_id = scanner.path_pair_id
                    system_file.path_pair_name = scanner.path_pair_name
                all_files.extend(files)
            finally:
                finish_optional_duration(self.__performance_diagnostics, DURATION_REMOTE_SCAN_AGGREGATION, aggregation_started)
        if recoverable_errors:
            raise ScannerError(
                "Remote scan completed with recoverable errors: {}".format("; ".join(recoverable_errors)),
                recoverable=True,
                partial=partial, files=all_files
            )
        return all_files

    def set_startup_order(self, order: StartupOrder | None) -> None:
        self.__startup_order = order

    def __preferred_index(self, scanners: List[RemoteScanner], remaining: list[int]) -> int | None:
        order = self.__startup_order
        if order is None:
            return None
        return next((index for index in remaining if order.selected(scanners[index].path_pair_id)), None)

    @staticmethod
    def __compatible_startup(scanners: List[RemoteScanner]) -> bool:
        if len(scanners) < 2 or any(type(scanner) is not RemoteScanner for scanner in scanners):
            return False
        key = scanners[0].startup_script_key()
        return key is not None and all(scanner.startup_script_key() == key for scanner in scanners)

    def startup_parallel_pairs(self) -> frozenset[str]:
        """Only a compatible startup may reorder reads without requesting another scan."""
        scanners = self.__scanners
        if not self.__compatible_startup(scanners) or self.__shared_generation_lease(scanners) is None:
            return frozenset()
        ids = frozenset(s.path_pair_id for s in scanners if s.path_pair_id)
        return ids if len(ids) == len(scanners) else frozenset()

    @staticmethod
    def __run_scan_tasks(
            scanners: List[RemoteScanner], scan_one: Callable[[RemoteScanner], RemoteObservation],
            first_run_states: List[bool],
    ) -> List[RemoteObservation]:
        if any(first_run_states):
            return [scan_one(scanner) for scanner in scanners]
        return run_bounded(scanners, scan_one, "remote-scan")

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
