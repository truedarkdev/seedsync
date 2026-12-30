# Copyright 2017, Inderpreet Singh, All rights reserved.

import logging
import os
import json
import stat
import time
from contextlib import suppress
from datetime import datetime
from typing import List, Optional

from .contract import IScanner, ScannerError, ScanProgressCallback, Traversal
from .coverage import TraversalGaps
from .local_manifest import LocalRootManifest, confirm_final_folder
from .schedule import ScanSchedule, SupersededPlacement
from .staging_origin import StageRun, StageVisit
from ..retirement_overlap import ClaimWatch
from common import overrides, Localization, Constants
from common.breadcrumb_trace import opaque_trace_correlation
from common.performance_diagnostics import (
    begin_optional_duration,
    finish_optional_duration,
    DURATION_LOCAL_SCAN_AGGREGATION,
    DURATION_LOCAL_SCAN_FILESYSTEM_TRAVERSAL,
    DURATION_LOCAL_SCAN_MANAGED_EXTRACT,
    DURATION_LOCAL_SCAN_PROGRESS_PUBLICATION,
    DURATION_LOCAL_SCAN_STAGING_MERGE,
    PerformanceDiagnosticsCollector,
)
from common.managed_extract import (
    is_managed_extract_marker_name,
    read_managed_extract_marker,
    resolve_managed_extract_file_id,
)
from model import ModelFile
from system import SystemScanner, SystemFile, SystemScannerError


_SCAN_MISSING_ROOT_TRACE_CATEGORY = "scanner_process"
_SCAN_MISSING_ROOT_TRACE_SCHEMA = "scan.missing_root.v1"
_SCAN_MISSING_ROOT_ROLES = frozenset({"final", "staging"})
_FAILED_LOCAL_NAMESPACE_MAX_NAMES = 65536


class LocalScanner(IScanner):
    """
    Scanner implementation to scan the local filesystem
    """
    source = "local"

    def __init__(self,
                 local_path: str,
                 use_temp_file: bool,
                 staging_path: Optional[str] = None,
                 managed_extract_folders_enabled: bool = True,
                 path_pair_id: Optional[str] = None,
                 path_pair_name: Optional[str] = None,
                 performance_diagnostics: Optional[PerformanceDiagnosticsCollector] = None):
        self.__local_path = local_path
        self.__use_temp_file = use_temp_file
        self.__staging_path = staging_path
        self.__scanner = SystemScanner(local_path, local_library=True)
        self.__scanner.set_scan_role("local")
        if use_temp_file:
            self.__scanner.set_lftp_temp_suffix(Constants.LFTP_TEMP_FILE_SUFFIX)
        self.__staging_scanner = None
        if self.__is_valid_scan_path(local_path) and isinstance(staging_path, str) and \
                self.__is_valid_scan_path(staging_path) and \
                self.__normalize_path(staging_path) != self.__normalize_path(local_path):
            self.__staging_scanner = SystemScanner(staging_path, staging=True)
            self.__staging_scanner.set_scan_role("local")
            if use_temp_file:
                self.__staging_scanner.set_lftp_temp_suffix(Constants.LFTP_TEMP_FILE_SUFFIX)
        self.logger = logging.getLogger("LocalScanner")
        self.__managed_extract_folders_enabled = managed_extract_folders_enabled
        self.__managed_extract_file_ids: set[str] = set()
        self.__path_pair_id = path_pair_id
        self.__path_pair_name = path_pair_name
        self.__progress_callback: Optional[ScanProgressCallback] = None
        self.__schedule: ScanSchedule | None = None
        self.__stage_run: StageRun | None = None
        self.claim_watch: ClaimWatch | None = None
        self.__performance_diagnostics = performance_diagnostics
        self.__breadcrumb_trace: object = None
        self.__terminal_manifest: dict[str, dict[str, object]] = {}
        self.__terminal_regular_lineage: Optional[dict[str, object]] = None

    def __terminal_manifest_observer(self, role: str):
        """Capture bounded hidden witnesses while the ordinary manifest is enumerated."""
        state: dict[str, object] = {"hidden_candidates": [], "candidates_omitted": False,
                                    "candidate_outcome": "manifest_enumeration", "bytes": 0,
                                    "attempts": 0, "exhausted": False}
        self.__terminal_manifest[role] = state

        def observe(entry) -> None:
            try:
                if not entry.name.startswith(".fuse_hidden"):
                    return
                candidates = state["hidden_candidates"]
                assert isinstance(candidates, list)
                if state["exhausted"] or int(state["attempts"]) >= 4:
                    state["candidates_omitted"] = True
                    return
                state["attempts"] = int(state["attempts"]) + 1
                before_wall_ns = time.time_ns()
                before_monotonic_ns = time.monotonic_ns()
                value = entry.stat(follow_symlinks=False)
                after_monotonic_ns = time.monotonic_ns()
                after_wall_ns = time.time_ns()
                candidate = {"present": True, "device": str(value.st_dev), "inode": str(value.st_ino),
                             "mode": stat.S_IFMT(value.st_mode), "size": str(value.st_size),
                             "before_wall_ns": str(before_wall_ns), "after_wall_ns": str(after_wall_ns),
                             "before_monotonic_ns": str(before_monotonic_ns),
                             "after_monotonic_ns": str(after_monotonic_ns)}
                length = len(json.dumps(candidate, separators=(",", ":")).encode("utf-8"))
                if int(state["bytes"]) + length > 1024:
                    state["candidates_omitted"] = True
                    state["exhausted"] = True
                    return
                candidates.append(candidate)
                state["bytes"] = int(state["bytes"]) + length
            except Exception:
                state["candidate_outcome"] = "manifest_observation_failed"
                state["candidates_omitted"] = True
        return observe

    def private_terminal_source(self, path_pair_id: Optional[str]) -> Optional[dict[str, object]]:
        """Capture only the configured root and its exact sidecars, without following links."""
        if os.environ.get("SEEDSYNC_PRIVATE_TERMINAL_JOIN") != "1" or not os.environ.get("SEEDSYNC_PRIVATE_STATUS_JOIN_DIR"):
            return None
        try:
            target = os.environ.get("SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID")
            parts = json.loads(target) if target else None
            if not isinstance(parts, list) or len(parts) != 2 or not all(type(x) is str and x for x in parts):
                return None
            pair, name = parts
            if pair != path_pair_id or pair != self.__path_pair_id or ModelFile.build_file_id(name, pair) != target:
                return None
            if name in (".", "..") or os.path.basename(name) != name or "/" in name or "\\" in name:
                return {"outcome": "invalid_target"}

            def identity(path: str) -> dict[str, object]:
                try:
                    value = os.lstat(path)
                    return {"present": True, "device": str(value.st_dev), "inode": str(value.st_ino),
                            "mode": stat.S_IFMT(value.st_mode), "size": str(value.st_size)}
                except FileNotFoundError:
                    return {"present": False}
                except OSError:
                    return {"present": None, "error": "stat_failed"}

            def location(root: Optional[str], role: str) -> dict[str, object]:
                if not isinstance(root, str) or not root:
                    return {"configured": False}
                path = os.path.join(root, name)
                manifest = self.__terminal_manifest.get(role)
                return {"configured": True, "target": identity(path),
                        "temporary": identity(path + Constants.LFTP_TEMP_FILE_SUFFIX),
                        "status": identity(path + ".lftp-pget-status"),
                        "identity_timing": "progress_callback_resample_after_manifest",
                        "hidden_candidates": list(manifest["hidden_candidates"]) if manifest is not None else [],
                        "candidates_omitted": manifest["candidates_omitted"] if manifest is not None else True,
                        "candidate_outcome": manifest["candidate_outcome"] if manifest is not None else "not_observed"}

            return {"outcome": "captured",
                    "scanner_stat": self.__scanner.private_terminal_stat() or {"state": "unobserved"},
                    "scanner_staging_stat": self.__staging_scanner.private_terminal_stat()
                        if self.__staging_scanner is not None and self.__staging_scanner.private_terminal_stat()
                        else {"state": "unobserved"},
                    "scanner_merge": getattr(self, "_LocalScanner__private_terminal_merge", {"state": "unknown"}),
                    "final": location(self.__local_path, "final"),
                    "staging": location(self.__staging_path, "staging"), "candidate_scope": "top_level_manifest",
                    "regular_lineage": dict(self.__terminal_regular_lineage)
                        if self.__terminal_regular_lineage is not None else {"state": "not_visited"}}
        except Exception:
            return {"outcome": "capture_failed"}

    def private_terminal_regular_lineage(self, path_pair_id: Optional[str]) -> Optional[dict[str, object]]:
        """Read worker-local selected evidence without additional filesystem access."""
        try:
            parts = json.loads(os.environ.get("SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID", ""))
            if os.environ.get("SEEDSYNC_PRIVATE_TERMINAL_JOIN") != "1" or \
                    not os.environ.get("SEEDSYNC_PRIVATE_STATUS_JOIN_DIR") or \
                    not isinstance(parts, list) or len(parts) != 2 or parts[0] != path_pair_id or \
                    parts[0] != self.__path_pair_id:
                return None
            return dict(self.__terminal_regular_lineage) if self.__terminal_regular_lineage is not None \
                else {"state": "not_visited"}
        except Exception:
            return {"state": "lineage_unavailable"}

    def __getstate__(self) -> dict[str, object]:
        # A spawned worker owns one already selected generation. Pending work
        # and the coordinator's thread lock must stay with the coordinator.
        state = vars(self).copy()
        state["_LocalScanner__schedule"] = None
        return state

    def bind_schedule(self, schedule: ScanSchedule) -> None:
        self.__schedule = schedule

    def set_stage_run(self, run: StageRun | None) -> None:
        self.__stage_run = run

    def set_breadcrumb_trace(self, breadcrumb_trace: object) -> None:
        """Forward the worker-local emitter to all owned system scanners."""
        self.__breadcrumb_trace = breadcrumb_trace
        self.__scanner.set_breadcrumb_trace(breadcrumb_trace)
        if self.__staging_scanner is not None:
            self.__staging_scanner.set_breadcrumb_trace(breadcrumb_trace)

    def __record_missing_root(self, role: str) -> None:
        """Record a role-only manifest race without root or Queue identity."""
        if role not in _SCAN_MISSING_ROOT_ROLES:
            return
        trace = self.__breadcrumb_trace
        if trace is None:
            return
        gate = getattr(trace, "is_effectively_enabled", None)
        try:
            if callable(gate) and not bool(gate(_SCAN_MISSING_ROOT_TRACE_CATEGORY, "warning")):
                return
            details = {
                "schema": _SCAN_MISSING_ROOT_TRACE_SCHEMA,
                "source": "local_scanner",
                "phase": "root_scan",
                "outcome": "missing",
                "error_class": "root_missing",
                "boundary": role,
                "root_role": role,
            }
            recorder = getattr(trace, "record", None)
            if callable(recorder):
                recorder(
                    "local_scanner",
                    "scan_missing_root",
                    details,
                    stage="scan",
                    event_type="failure",
                    category=_SCAN_MISSING_ROOT_TRACE_CATEGORY,
                    level="warning",
                    corr_id="local_scanner",
                    trace_scope="aggregate",
                )
            self.logger.warning("Local scanner missing root %s", details)
        except Exception:
            # Missing-root evidence is best effort and never changes scan
            # failure handling or publication authority.
            return

    def __failure_origin(self, site: str, recoverable: bool, *,
                         error: Optional[BaseException] = None,
                         scanner: Optional[SystemScanner] = None,
                         root_name: Optional[str] = None) -> Optional[dict[str, object]]:
        """Build finite source facts only on an admitted trace/log failure path."""
        try:
            trace = self.__breadcrumb_trace
            gate = getattr(trace, "is_effectively_enabled", None)
            if not callable(gate) or not bool(gate("scanner_process", "info")):
                return None

            error_number: Optional[int] = None
            exception_class: Optional[str] = None
            if site in ("missing_final_root", "missing_staging_root", "invalid_scan_path"):
                exception_class = "scanner_error"
            if error is not None:
                source_error: BaseException = error
                if isinstance(error, SystemScannerError) and error.__cause__ is not None:
                    source_error = error.__cause__
                if isinstance(source_error, PermissionError):
                    exception_class = "permission_error"
                elif isinstance(source_error, SystemScannerError):
                    exception_class = "system_scanner_error"
                elif isinstance(source_error, OSError):
                    exception_class = "os_error"
                elif isinstance(source_error, ScannerError):
                    exception_class = "scanner_error"
                else:
                    exception_class = "unknown"
                candidate_errno = getattr(source_error, "errno", None)
                if type(candidate_errno) is int and 0 <= candidate_errno <= 65535:
                    error_number = candidate_errno

            if scanner is not None:
                first_error = scanner.first_scan_error
                if isinstance(first_error, tuple) and len(first_error) == 3:
                    scanner_class, scanner_errno, scanner_root = first_error
                    if scanner_class in ("permission_error", "system_scanner_error", "os_error"):
                        exception_class = scanner_class
                    if type(scanner_errno) is int and 0 <= scanner_errno <= 65535:
                        error_number = scanner_errno
                    if root_name is None and type(scanner_root) is str:
                        root_name = scanner_root

            root_ref = None
            if type(root_name) is str and root_name and type(self.__path_pair_id) is str:
                root_ref = opaque_trace_correlation(
                    "scan-root|" + ModelFile.build_file_id(root_name, self.__path_pair_id),
                )
            pair_ref = None
            if type(self.__path_pair_id) is str and self.__path_pair_id:
                pair_ref = opaque_trace_correlation("scan-pair|" + self.__path_pair_id)
            return {
                "failure_site": site,
                "failure_recoverable": recoverable,
                "failure_errno": error_number,
                "failure_exception": exception_class,
                "failure_root_ref": root_ref,
                "failure_pair_ref": pair_ref,
            }
        except Exception:
            # Diagnostic construction never changes the existing failure path.
            return None

    @property
    def path_pair_id(self) -> Optional[str]:
        return self.__path_pair_id

    @property
    def path_pair_name(self) -> Optional[str]:
        return self.__path_pair_name

    @overrides(IScanner)
    def set_base_logger(self, base_logger: logging.Logger) -> None:
        self.logger = base_logger.getChild("LocalScanner")

    @overrides(IScanner)
    def set_progress_callback(self, callback: Optional[ScanProgressCallback]) -> None:
        self.__progress_callback = callback

    def __recoverable_scan_error(
            self, site: str, *, error: OSError | None = None, scanner: SystemScanner | None = None,
            namespace: frozenset[str] | None = None,
    ) -> ScannerError:
        # SystemScanner reports incomplete enumeration only for PermissionError.
        denied = scanner is not None or isinstance(error, PermissionError)
        pair_id = self.__path_pair_id
        return ScannerError(
            Localization.Error.LOCAL_SERVER_SCAN, recoverable=True,
            failure_origin=self.__failure_origin(site, True, error=error, scanner=scanner),
            failed_local_namespace_by_pair={pair_id: namespace} if namespace is not None else None,
            local_access_denied_pairs={pair_id} if denied else None,
        )

    @overrides(IScanner)
    def scan(self) -> List[SystemFile]:
        self.__managed_extract_file_ids = set()
        try:
            selected_name = None
            if os.environ.get("SEEDSYNC_PRIVATE_TERMINAL_JOIN") == "1" and \
                    os.environ.get("SEEDSYNC_PRIVATE_STATUS_JOIN_DIR"):
                target = os.environ.get("SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID")
                parts = json.loads(target) if target else None
                if isinstance(parts, list) and len(parts) == 2 and parts[0] == self.__path_pair_id and \
                        type(parts[1]) is str and parts[1] not in ("", ".", "..") and \
                        os.path.basename(parts[1]) == parts[1] and "/" not in parts[1] and \
                        "\\" not in parts[1] and ModelFile.build_file_id(parts[1], parts[0]) == target:
                    selected_name = parts[1]
            self.__scanner.begin_private_terminal_stat(selected_name)
            if self.__staging_scanner is not None:
                self.__staging_scanner.begin_private_terminal_stat(selected_name)
            self.__private_terminal_merge = {"state": "unobserved"}
        except Exception:
            pass
        if not self.__is_valid_scan_path(self.__local_path):
            raise ScannerError(
                Localization.Error.LOCAL_SERVER_SCAN, recoverable=False,
                failure_origin=self.__failure_origin("invalid_scan_path", False),
            )
        if self.__progress_callback is not None:
            return self.__scan_progressively()
        try:
            filesystem_started = begin_optional_duration(self.__performance_diagnostics, DURATION_LOCAL_SCAN_FILESYSTEM_TRAVERSAL)
            try:
                result = self.__scanner.scan()
                if self.__scanner.scan_had_errors:
                    raise self.__recoverable_scan_error("scan_had_errors", scanner=self.__scanner)
            finally:
                finish_optional_duration(self.__performance_diagnostics, DURATION_LOCAL_SCAN_FILESYSTEM_TRAVERSAL, filesystem_started)
        except SystemScannerError as error:
            self.logger.exception("Caught SystemScannerError")
            raise ScannerError(
                Localization.Error.LOCAL_SERVER_SCAN, recoverable=False,
                failure_origin=self.__failure_origin(
                    "system_scanner_error", False, error=error,
                ),
            )
        except OSError as error:
            self.logger.exception("Caught local filesystem error")
            raise self.__recoverable_scan_error("filesystem_error", error=error)

        if self.__managed_extract_folders_enabled:
            managed_extract_started = begin_optional_duration(self.__performance_diagnostics, DURATION_LOCAL_SCAN_MANAGED_EXTRACT)
            try:
                result = self.__prune_managed_extract_entries(result, self.__local_path)
            finally:
                finish_optional_duration(self.__performance_diagnostics, DURATION_LOCAL_SCAN_MANAGED_EXTRACT, managed_extract_started)

        exclude_name = self.__get_nested_staging_name()
        if exclude_name is not None:
            aggregation_started = begin_optional_duration(self.__performance_diagnostics, DURATION_LOCAL_SCAN_AGGREGATION)
            try:
                result = [system_file for system_file in result if system_file.name != exclude_name]
            finally:
                finish_optional_duration(self.__performance_diagnostics, DURATION_LOCAL_SCAN_AGGREGATION, aggregation_started)

        if self.__staging_scanner is not None:
            filesystem_started = begin_optional_duration(self.__performance_diagnostics, DURATION_LOCAL_SCAN_FILESYSTEM_TRAVERSAL)
            try:
                staging_result = self.__staging_scanner.scan()
                if self.__staging_scanner.scan_had_errors:
                    raise self.__recoverable_scan_error("scan_had_errors", scanner=self.__staging_scanner)
            except SystemScannerError as error:
                self.logger.exception("Caught SystemScannerError")
                raise ScannerError(
                    Localization.Error.LOCAL_SERVER_SCAN, recoverable=False,
                    failure_origin=self.__failure_origin(
                        "system_scanner_error", False, error=error,
                    ),
                )
            except OSError as error:
                self.logger.exception("Caught local staging filesystem error")
                raise self.__recoverable_scan_error("filesystem_error", error=error)
            finally:
                finish_optional_duration(self.__performance_diagnostics, DURATION_LOCAL_SCAN_FILESYSTEM_TRAVERSAL, filesystem_started)

            staged_names = {entry.name for entry in staging_result}
            for entry in result:
                confirm_final_folder(entry, staged_names)
            if self.__managed_extract_folders_enabled and self.__staging_path is not None:
                managed_extract_started = begin_optional_duration(self.__performance_diagnostics, DURATION_LOCAL_SCAN_MANAGED_EXTRACT)
                try:
                    staging_result = self.__prune_managed_extract_entries(staging_result, self.__staging_path)
                finally:
                    finish_optional_duration(self.__performance_diagnostics,
                        DURATION_LOCAL_SCAN_MANAGED_EXTRACT, managed_extract_started)

            staging_started = begin_optional_duration(self.__performance_diagnostics, DURATION_LOCAL_SCAN_STAGING_MERGE)
            try:
                local_names = {system_file.name: index for index, system_file in enumerate(result)}
                for staging_file in staging_result:
                    self.__mark_staging_file_tree(staging_file)
                    if staging_file.name not in local_names:
                        local_names[staging_file.name] = len(result)
                        result.append(staging_file)
                    else:
                        existing_file = result[local_names[staging_file.name]]
                        result[local_names[staging_file.name]] = self.__merge_duplicate_local_entries(
                            existing_file,
                            staging_file
                        )
            finally:
                finish_optional_duration(self.__performance_diagnostics, DURATION_LOCAL_SCAN_STAGING_MERGE, staging_started)
        aggregation_started = begin_optional_duration(self.__performance_diagnostics, DURATION_LOCAL_SCAN_AGGREGATION)
        try:
            return result
        finally:
            finish_optional_duration(self.__performance_diagnostics, DURATION_LOCAL_SCAN_AGGREGATION, aggregation_started)

    def isolated(self) -> "LocalScanner":
        """Copy configuration only. Traversal state belongs to one reader."""
        return LocalScanner(
            self.__local_path, self.__use_temp_file, self.__staging_path,
            self.__managed_extract_folders_enabled, self.__path_pair_id, self.__path_pair_name,
            self.__performance_diagnostics,
        )

    def revisit_directory(self, name: str) -> SystemFile | None:
        """Read a single manifested directory on isolated scanner state, never a pair census."""
        if (self.__staging_scanner is None or not name or name in (".", "..")
                or "/" in name or "\\" in name or "\0" in name):
            return None
        scanner = self.isolated()
        result = None

        def collect(files, pair, pair_name, names, complete, hints=None, outcomes=None, observed=None):
            nonlocal result
            if (not complete and outcomes == {name: (True, True)} and len(files) == 1
                    and files[0].name == name and files[0].is_dir and not files[0].name_lossy
                    and not files[0].scan_incomplete and not files[0].has_staging_collision):
                result = files[0]
                result.path_pair_id, result.path_pair_name = pair, pair_name

        scanner.set_progress_callback(collect)
        scanner.__scan_progressively(selected=name)
        if (scanner.__scanner.scan_had_errors or scanner.__staging_scanner is None
                or scanner.__staging_scanner.scan_had_errors):
            return None
        return result

    def __defer_placement(self, name: str, deferred: set[str]) -> bool:
        if self.__schedule is None or not self.__path_pair_id:
            return False
        try:
            self.__schedule.check_staging_visit(self.__path_pair_id, name)
        except SupersededPlacement:
            # Clean scans yield to the queued replacement. A prior denial must
            # still reach the stable namespace check with all other roots read.
            if not any(scanner is not None and scanner.scan_had_errors
                       for scanner in (self.__scanner, self.__staging_scanner)):
                raise
            deferred.add(name)
            return True
        return False

    def __scan_progressively(self, *, selected: str | None = None) -> List[SystemFile]:
        """Publish a manifest and bounded top-level root batches.

        Each root is still scanned locally with the existing recursive scanner;
        the callback only changes publication timing and does not alter the
        resulting tree, exclusions, staging merge, or managed-marker rules.
        """
        assert self.__progress_callback is not None
        self.__terminal_manifest = {}
        self.__terminal_regular_lineage = None
        diagnostic_root_active = False
        def finish_selected_failure(kind: str) -> None:
            try:
                lineage = self.__terminal_regular_lineage
                if diagnostic_root_active and lineage is not None and lineage.get("state") != "failed":
                    lineage.update(state="failed", root_outcome=kind,
                                   finish_wall_ns=str(time.time_ns()), finish_monotonic_ns=str(time.monotonic_ns()))
            except Exception:
                pass
        capture_manifest = False
        try:
            target = os.environ.get("SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID")
            parts = json.loads(target) if target else None
            capture_manifest = os.environ.get("SEEDSYNC_PRIVATE_TERMINAL_JOIN") == "1" and \
                bool(os.environ.get("SEEDSYNC_PRIVATE_STATUS_JOIN_DIR")) and \
                isinstance(parts, list) and len(parts) == 2 and all(type(x) is str and x for x in parts) and \
                parts[0] == self.__path_pair_id and ModelFile.build_file_id(parts[1], parts[0]) == target
        except Exception:
            pass
        stage_visit = None

        def manifest_names(scanner: SystemScanner, role: str) -> List[str]:
            nonlocal stage_visit
            observer = None
            if capture_manifest:
                try:
                    observer = self.__terminal_manifest_observer(role)
                except Exception:
                    self.__terminal_manifest[role] = {"hidden_candidates": [], "candidates_omitted": True,
                                                      "candidate_outcome": "manifest_observer_failed"}
            if role == "staging" and self.__stage_run is not None:
                with suppress(Exception):
                    stage_visit = StageVisit(self.__stage_run, self.__use_temp_file)
            if stage_visit is None:
                return scanner.root_names(observer) if observer else scanner.root_names()

            def observe(entry):
                if observer:
                    with suppress(Exception):
                        observer(entry)
                stage_visit.observe(entry)

            return scanner.root_names(observe)
        try:
            self.__scanner.reset_scan_errors()
            if self.__staging_scanner is not None:
                self.__staging_scanner.reset_scan_errors()
            filesystem_started = begin_optional_duration(self.__performance_diagnostics, DURATION_LOCAL_SCAN_FILESYSTEM_TRAVERSAL)
            try:
                root_names = set(manifest_names(self.__scanner, "final"))
            finally:
                finish_optional_duration(self.__performance_diagnostics, DURATION_LOCAL_SCAN_FILESYSTEM_TRAVERSAL, filesystem_started)
            staging_names: set[str] = set()
            if self.__staging_scanner is not None:
                filesystem_started = begin_optional_duration(self.__performance_diagnostics, DURATION_LOCAL_SCAN_FILESYSTEM_TRAVERSAL)
                try:
                    staging_names = set(manifest_names(self.__staging_scanner, "staging"))
                finally:
                    finish_optional_duration(self.__performance_diagnostics,
                        DURATION_LOCAL_SCAN_FILESYSTEM_TRAVERSAL, filesystem_started)
            exclude_name = self.__get_nested_staging_name()
            if exclude_name is not None:
                root_names.discard(exclude_name)
                staging_names.discard(exclude_name)
            if self.claim_watch is not None and self.__staging_path is not None and self.__use_temp_file:
                with suppress(Exception):
                    self.claim_watch.observe(self.__staging_path, staging_names, root_names)
            aggregation_started = begin_optional_duration(self.__performance_diagnostics, DURATION_LOCAL_SCAN_AGGREGATION)
            try:
                manifest = LocalRootManifest(root_names, staging_names, self.__path_pair_id, self.__schedule)
            finally:
                finish_optional_duration(self.__performance_diagnostics, DURATION_LOCAL_SCAN_AGGREGATION, aggregation_started)
            progress_started = begin_optional_duration(self.__performance_diagnostics, DURATION_LOCAL_SCAN_PROGRESS_PUBLICATION)
            try:
                self.__progress_callback([], self.__path_pair_id, self.__path_pair_name, set(manifest.names), False)
            finally:
                finish_optional_duration(self.__performance_diagnostics, DURATION_LOCAL_SCAN_PROGRESS_PUBLICATION, progress_started)
            def absent(path: str, field: str) -> bool:
                try:
                    os.lstat(path)
                    outcome = "present"
                except FileNotFoundError:
                    outcome = "absent"
                except OSError:
                    outcome = "error"
                try:
                    if diagnostic_root_active and self.__terminal_regular_lineage is not None:
                        self.__terminal_regular_lineage[field] = outcome
                except Exception:
                    pass
                return outcome == "absent"

            deferred: set[str] = set()
            for root_name in manifest.visits:
                if selected is not None and root_name != selected:
                    continue
                diagnostic_root_active = bool(capture_manifest and root_name == parts[1])
                # Root-specific freshness precedes both Final and Staging reads.
                root_observed_at = datetime.now()
                if capture_manifest and root_name == parts[1]:
                    try:
                        self.__terminal_regular_lineage = {
                            "state": "observing", "start_wall_us": str(int(root_observed_at.timestamp() * 1_000_000)),
                            "start_wall_resolution": "microsecond",
                            "start_monotonic_ns": str(time.monotonic_ns()),
                            "staging_manifest": root_name in staging_names, "final_manifest": root_name in root_names,
                            "nofollow_regular": "not_checked", "status_before": "not_checked",
                            "temporary_before": "not_checked", "identity_after": "not_checked",
                            "status_after": "not_checked", "temporary_after": "not_checked",
                            "root_outcome": "not_emitted", "witness_accepted": False,
                        }
                    except Exception:
                        self.__terminal_regular_lineage = None
                regular_witness = None
                if root_name in staging_names and root_name not in root_names and \
                        self.__staging_scanner is not None and self.__staging_path is not None:
                    # Leave the old Stage-only entry to the queued replacement
                    # before starting its read. Preserve gaps already observed.
                    if selected is None and self.__defer_placement(root_name, deferred):
                        continue
                    try:
                        witness = os.lstat(os.path.join(self.__staging_path, root_name))
                        reparse = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
                        ordinary = stat.S_ISREG(witness.st_mode) and not getattr(witness, "st_file_attributes", 0) & reparse
                        try:
                            if diagnostic_root_active and self.__terminal_regular_lineage is not None:
                                self.__terminal_regular_lineage["nofollow_regular"] = "yes" if ordinary else "no"
                        except Exception:
                            pass
                        if ordinary and absent(os.path.join(self.__staging_path, root_name) + ".lftp-pget-status", "status_before") and \
                                absent(os.path.join(self.__staging_path, root_name) + Constants.LFTP_TEMP_FILE_SUFFIX, "temporary_before"):
                            regular_witness = witness
                    except OSError:
                        try:
                            if diagnostic_root_active and self.__terminal_regular_lineage is not None:
                                self.__terminal_regular_lineage["nofollow_regular"] = "error"
                        except Exception:
                            pass
                result: Optional[SystemFile] = None
                final_root_complete = True
                staging_root_complete = self.__staging_path is None or self.__staging_scanner is not None
                if root_name in root_names:
                    filesystem_started = begin_optional_duration(self.__performance_diagnostics,
                        DURATION_LOCAL_SCAN_FILESYSTEM_TRAVERSAL)
                    try:
                        result = self.__scanner.scan_single_if_present(root_name)
                    finally:
                        finish_optional_duration(self.__performance_diagnostics,
                            DURATION_LOCAL_SCAN_FILESYSTEM_TRAVERSAL, filesystem_started)
                    final_root_complete = not self.__scanner.scan_root_had_errors(root_name)
                    if result is None and final_root_complete:
                        # The manifest established that this root was present;
                        # do not publish a complete snapshot that treats its
                        # disappearance as authoritative absence.  Keep this
                        # check before managed-extract pruning, where None is
                        # a legitimate result for a successfully scanned root.
                        self.__record_missing_root("final")
                        try:
                            if capture_manifest and root_name == parts[1] and self.__terminal_regular_lineage is not None:
                                self.__terminal_regular_lineage.update(state="failed", root_outcome="missing_final",
                                    finish_wall_ns=str(time.time_ns()), finish_monotonic_ns=str(time.monotonic_ns()))
                        except Exception:
                            pass
                        raise ScannerError(
                            Localization.Error.LOCAL_SERVER_SCAN, recoverable=True,
                            failure_origin=self.__failure_origin(
                                "missing_final_root", True, root_name=root_name,
                            ),
                        )
                    if result is not None and self.__managed_extract_folders_enabled:
                        managed_extract_started = begin_optional_duration(self.__performance_diagnostics,
                            DURATION_LOCAL_SCAN_MANAGED_EXTRACT)
                        try:
                            pruned = self.__prune_managed_extract_entries([result], self.__local_path)
                        finally:
                            finish_optional_duration(self.__performance_diagnostics,
                                DURATION_LOCAL_SCAN_MANAGED_EXTRACT, managed_extract_started)
                        result = pruned[0] if pruned else None
                if root_name in staging_names and self.__staging_scanner is not None:
                    filesystem_started = begin_optional_duration(self.__performance_diagnostics,
                        DURATION_LOCAL_SCAN_FILESYSTEM_TRAVERSAL)
                    try:
                        staging_result = self.__staging_scanner.scan_single_if_present(root_name)
                    finally:
                        finish_optional_duration(self.__performance_diagnostics,
                            DURATION_LOCAL_SCAN_FILESYSTEM_TRAVERSAL, filesystem_started)
                    staging_root_complete = not self.__staging_scanner.scan_root_had_errors(root_name)
                    if staging_result is None and staging_root_complete:
                        # Staging roots share the same manifest authority as
                        # Final roots.  A vanished root must not be published
                        # as a complete authoritative absence.
                        # The move may have committed between the visit check
                        # and the stat. Never turn a read or access error into
                        # an ordinary missing-name race.
                        if selected is None and self.__staging_scanner.missing_operation in (
                                "ordinary_stat", "temporary_stat", "ordinary_read", "temporary_read"):
                            if self.__defer_placement(root_name, deferred):
                                continue
                        if (self.claim_watch is not None and self.__staging_path is not None
                                and self.__staging_scanner.missing_operation == "temporary_stat"):
                            with suppress(Exception):
                                self.claim_watch.missing(self.__staging_path, root_name)
                        self.__record_missing_root("staging")
                        if stage_visit is not None:
                            with suppress(Exception):
                                stage_visit.missing(self.__path_pair_id, root_name, self.__staging_scanner,
                                                    self.__local_path, root_name in root_names, self.__schedule)
                        try:
                            if capture_manifest and root_name == parts[1] and self.__terminal_regular_lineage is not None:
                                self.__terminal_regular_lineage.update(state="failed", root_outcome="missing_staging",
                                    finish_wall_ns=str(time.time_ns()), finish_monotonic_ns=str(time.monotonic_ns()))
                        except Exception:
                            pass
                        raise ScannerError(
                            Localization.Error.LOCAL_SERVER_SCAN, recoverable=True,
                            failure_origin=self.__failure_origin(
                                "missing_staging_root", True, root_name=root_name,
                            ),
                            vanished_stage={self.__path_pair_id: root_name} if (
                                self.__path_pair_id and not self.__scanner.scan_had_errors
                                and not self.__staging_scanner.scan_had_errors
                            ) else None,
                        )
                    if staging_result is not None:
                        if self.__managed_extract_folders_enabled and self.__staging_path is not None:
                            managed_extract_started = begin_optional_duration(self.__performance_diagnostics,
                                DURATION_LOCAL_SCAN_MANAGED_EXTRACT)
                            try:
                                pruned = self.__prune_managed_extract_entries([staging_result], self.__staging_path)
                            finally:
                                finish_optional_duration(self.__performance_diagnostics,
                                    DURATION_LOCAL_SCAN_MANAGED_EXTRACT, managed_extract_started)
                            staging_result = pruned[0] if pruned else None
                        if staging_result is not None:
                            staging_started = begin_optional_duration(self.__performance_diagnostics, DURATION_LOCAL_SCAN_STAGING_MERGE)
                            try:
                                self.__mark_staging_file_tree(staging_result)
                                result = staging_result if result is None else self.__merge_duplicate_local_entries(
                                    result, staging_result
                                )
                            finally:
                                finish_optional_duration(self.__performance_diagnostics,
                                    DURATION_LOCAL_SCAN_STAGING_MERGE, staging_started)
                if diagnostic_root_active:
                    try:
                        final_stat = self.__scanner.private_terminal_stat()
                        staged_stat = self.__staging_scanner.private_terminal_stat() \
                            if self.__staging_scanner is not None else None
                        if isinstance(final_stat, dict) and final_stat.get("state") == "present" and \
                                isinstance(staged_stat, dict) and staged_stat.get("state") == "present":
                            choice = "final_clone_collision" if result is not None and \
                                not result.is_dir and result.has_staging_collision else "unknown"
                        elif isinstance(final_stat, dict) and final_stat.get("state") == "present":
                            choice = "final_only" if result is not None and not result.is_staging and \
                                not result.has_staging_collision and staging_root_complete and \
                                root_name not in staging_names else "unknown"
                        elif isinstance(staged_stat, dict) and staged_stat.get("state") == "present":
                            choice = "staging_only" if result is not None and result.is_staging and \
                                not result.has_staging_collision and final_root_complete and \
                                root_name not in root_names else "unknown"
                        else:
                            choice = "unknown"
                        self.__private_terminal_merge = {"state": choice,
                            "final_presence": "present" if root_name in root_names else
                                "absent" if final_root_complete else "unknown",
                            "staging_presence": "present" if root_name in staging_names else
                                "absent" if staging_root_complete else "unknown",
                            "builder_source_identity": "not_established"}
                    except Exception:
                        self.__private_terminal_merge = {"state": "observation_failed",
                            "builder_source_identity": "not_established"}
                if result is not None:
                    aggregation_started = begin_optional_duration(self.__performance_diagnostics, DURATION_LOCAL_SCAN_AGGREGATION)
                    try:
                        manifest.remember(root_name, result, paired=self.__staging_scanner is not None
                                          and final_root_complete and staging_root_complete)
                    finally:
                        finish_optional_duration(self.__performance_diagnostics, DURATION_LOCAL_SCAN_AGGREGATION, aggregation_started)
                    regular_observation = None
                    if regular_witness is not None and not result.is_dir and result.is_staging and \
                            not result.status_sidecar_ready and not result.has_staging_collision:
                        try:
                            after = os.lstat(os.path.join(self.__staging_path, root_name))
                            identity = lambda value: (value.st_dev, value.st_ino, value.st_mode,
                                                      value.st_size, value.st_mtime_ns, value.st_ctime_ns)
                            identity_matches = identity(after) == identity(regular_witness)
                            try:
                                if diagnostic_root_active and self.__terminal_regular_lineage is not None:
                                    self.__terminal_regular_lineage["identity_after"] = "match" if identity_matches else "changed"
                            except Exception:
                                pass
                            if identity_matches and \
                                    absent(os.path.join(self.__staging_path, root_name) + ".lftp-pget-status", "status_after") and \
                                    absent(os.path.join(self.__staging_path, root_name) + Constants.LFTP_TEMP_FILE_SUFFIX, "temporary_after"):
                                regular_observation = {root_name: root_observed_at}
                        except OSError:
                            try:
                                if diagnostic_root_active and self.__terminal_regular_lineage is not None:
                                    self.__terminal_regular_lineage["identity_after"] = "error"
                            except Exception:
                                pass
                    try:
                        if self.__terminal_regular_lineage is not None and capture_manifest and root_name == parts[1]:
                            self.__terminal_regular_lineage.update(
                                state="finished", root_outcome="emitted", witness_accepted=regular_observation is not None,
                                final_complete=final_root_complete, staging_complete=staging_root_complete,
                                sidecar_ready=result.status_sidecar_ready, collision=result.has_staging_collision,
                                finish_wall_ns=str(time.time_ns()), finish_monotonic_ns=str(time.monotonic_ns()),
                            )
                    except Exception:
                        pass
                    progress_started = begin_optional_duration(self.__performance_diagnostics, DURATION_LOCAL_SCAN_PROGRESS_PUBLICATION)
                    try:
                        self.__progress_callback(
                            [result], self.__path_pair_id, self.__path_pair_name, None, False, None,
                            {root_name: (final_root_complete, staging_root_complete)},
                            regular_observation,
                        )
                    finally:
                        finish_optional_duration(self.__performance_diagnostics,
                            DURATION_LOCAL_SCAN_PROGRESS_PUBLICATION, progress_started)
            if selected is not None:
                # A bounded revisit cannot prove absence, pair completion or a partial namespace.
                return []
            if self.__scanner.scan_had_errors or (
                    self.__staging_scanner is not None and self.__staging_scanner.scan_had_errors):
                source_scanner = self.__scanner if self.__scanner.scan_had_errors else self.__staging_scanner
                namespace = self.__completed_failed_scan_namespace(manifest.names)
                failure = self.__recoverable_scan_error(
                    "scan_had_errors", scanner=source_scanner, namespace=namespace,
                )
                if namespace is not None:
                    gaps = TraversalGaps(self.__scanner.unreadable,
                                         self.__staging_scanner.unreadable if self.__staging_scanner else frozenset(),
                                         deferred_moves=frozenset(deferred))
                    failure.partial[self.__path_pair_id] = Traversal(gaps, manifest.complete(), namespace)
                raise failure
            progress_started = begin_optional_duration(self.__performance_diagnostics, DURATION_LOCAL_SCAN_PROGRESS_PUBLICATION)
            try:
                self.__progress_callback([], self.__path_pair_id, self.__path_pair_name, None, True)
            finally:
                finish_optional_duration(self.__performance_diagnostics, DURATION_LOCAL_SCAN_PROGRESS_PUBLICATION, progress_started)
            return manifest.complete()
        except SystemScannerError as error:
            finish_selected_failure("system_scanner_error")
            self.logger.exception("Caught SystemScannerError")
            raise ScannerError(
                Localization.Error.LOCAL_SERVER_SCAN, recoverable=False,
                failure_origin=self.__failure_origin(
                    "system_scanner_error", False, error=error,
                ),
            )
        except OSError as error:
            finish_selected_failure("filesystem_error")
            self.logger.exception("Caught local filesystem error")
            raise self.__recoverable_scan_error("filesystem_error", error=error)
        except BaseException:
            finish_selected_failure("unexpected_error")
            raise

    def __completed_failed_scan_namespace(self, observed_names: List[str]) -> Optional[frozenset[str]]:
        """Recheck both top-level namespaces after all recursive visits return."""
        paths = [self.__local_path]
        if self.__staging_path is not None:
            if self.__staging_scanner is None:
                return None
            paths.append(self.__staging_path)
        if len(observed_names) > _FAILED_LOCAL_NAMESPACE_MAX_NAMES:
            return None
        names = {os.path.normcase(name) for name in observed_names}

        def stamp(path: str) -> tuple[int, int, int, int]:
            info = os.stat(path)
            return info.st_dev, info.st_ino, info.st_mtime_ns, info.st_ctime_ns

        try:
            before = [stamp(path) for path in paths]
            for path in paths:
                with os.scandir(path) as entries:
                    for entry in entries:
                        # Raw names also retain ignored links, temporary files
                        # and status sidecars that cannot prove payload absence.
                        names.add(os.path.normcase(entry.name))
                        if len(names) > _FAILED_LOCAL_NAMESPACE_MAX_NAMES:
                            return None
            if before == [stamp(path) for path in paths]:
                return frozenset(names)
        except OSError:
            pass
        return None

    def pop_managed_extract_file_ids(self) -> List[str]:
        managed_extract_file_ids = sorted(self.__managed_extract_file_ids)
        self.__managed_extract_file_ids = set()
        return managed_extract_file_ids

    @staticmethod
    def __normalize_path(path: str) -> str:
        return os.path.normcase(os.path.abspath(path))

    @staticmethod
    def __is_valid_scan_path(path: object) -> bool:
        return bool(isinstance(path, str) and path.strip() and os.path.isabs(path))

    def __get_nested_staging_name(self) -> Optional[str]:
        if not self.__staging_path:
            return None
        staging_parent = os.path.dirname(self.__normalize_path(self.__staging_path))
        if staging_parent != self.__normalize_path(self.__local_path):
            return None
        return os.path.basename(self.__staging_path.rstrip(os.sep))

    @staticmethod
    def __mark_staging_file_tree(system_file: SystemFile) -> None:
        system_file.is_staging = True
        system_file.has_staging_origin = True
        for child in system_file.iter_children():
            LocalScanner.__mark_staging_file_tree(child)

    def __prune_managed_extract_entries(self, system_files: List[SystemFile], root_path: str) -> List[SystemFile]:
        pruned_files: List[SystemFile] = []
        for system_file in system_files:
            pruned_file = self.__prune_managed_extract_tree(
                system_file,
                os.path.join(root_path, system_file.name)
            )
            if pruned_file is not None:
                pruned_files.append(pruned_file)
        pruned_files.sort(key=lambda child: child.name)
        return pruned_files

    def __prune_managed_extract_tree(self, system_file: SystemFile, disk_path: str) -> Optional[SystemFile]:
        if not self.__managed_extract_folders_enabled:
            return system_file

        if is_managed_extract_marker_name(system_file.name):
            return None

        if not system_file.is_dir:
            return self.__clone_system_file(system_file)

        marker_child = None
        for child in system_file.iter_children():
            if is_managed_extract_marker_name(child.name):
                marker_child = child
                break
        if marker_child is not None:
            marker_path = os.path.join(disk_path, marker_child.name)
            marker = read_managed_extract_marker(marker_path)
            managed_extract_file_id = resolve_managed_extract_file_id(marker) if marker is not None else None
            if managed_extract_file_id is not None:
                self.__managed_extract_file_ids.add(managed_extract_file_id)
                return None

        pruned_children: List[SystemFile] = []
        for child in system_file.iter_children():
            if marker_child is not None and child.name == marker_child.name:
                continue
            pruned_child = self.__prune_managed_extract_tree(
                child,
                os.path.join(disk_path, child.name)
            )
            if pruned_child is not None:
                pruned_children.append(pruned_child)
        return self.__clone_system_file(system_file, pruned_children)

    @staticmethod
    def __clone_system_file(system_file: SystemFile, children: Optional[List[SystemFile]] = None) -> SystemFile:
        cloned = SystemFile(
            system_file.name,
            sum(child.size for child in children) if children is not None else system_file.size,
            system_file.is_dir,
            time_created=system_file.timestamp_created,
            time_modified=system_file.timestamp_modified,
            mtime_ns=system_file.mtime_ns,
            is_staging=system_file.is_staging,
            has_staging_origin=system_file.has_staging_origin,
            name_lossy=system_file.name_lossy,
        )
        cloned.path_pair_id = system_file.path_pair_id
        cloned.path_pair_name = system_file.path_pair_name
        cloned.status_sidecar_ready = system_file.status_sidecar_ready
        cloned.status_sidecar_coverage = system_file.status_sidecar_coverage
        cloned.has_staging_collision = system_file.has_staging_collision
        for child in children if children is not None else system_file.iter_children():
            cloned.add_child(child)
        return cloned

    @staticmethod
    @staticmethod
    def __build_merged_directory(existing_file: SystemFile, staging_file: SystemFile) -> SystemFile:
        merged_children: List[SystemFile] = []
        staging_children_by_name = {child.name: child for child in staging_file.iter_children()}
        consumed_staging_names: set[str] = set()

        for existing_child in existing_file.iter_children():
            staging_child = staging_children_by_name.get(existing_child.name)
            if staging_child is None:
                # A current staging scan omitted this child at this merge
                # node, so its whole subtree is final-only.
                existing_child.has_staging_origin = False
                merged_children.append(existing_child)
                continue
            consumed_staging_names.add(existing_child.name)
            merged_children.append(
                LocalScanner.__merge_duplicate_local_entries(existing_child, staging_child)
            )

        for staging_child in staging_file.iter_children():
            if staging_child.name in consumed_staging_names:
                continue
            merged_children.append(staging_child)

        merged_children.sort(key=lambda child: child.name)
        merged_file = SystemFile(
            existing_file.name,
            sum(child.size for child in merged_children),
            True,
            time_created=existing_file.timestamp_created,
            time_modified=existing_file.timestamp_modified,
            mtime_ns=existing_file.mtime_ns,
            is_staging=False,
            has_staging_origin=True,
            name_lossy=existing_file.merged_name_loss(staging_file),
        )
        merged_file.path_pair_id = existing_file.path_pair_id
        merged_file.path_pair_name = existing_file.path_pair_name
        for child in merged_children:
            merged_file.add_child(child)
        return merged_file

    @staticmethod
    def __merge_duplicate_local_entries(existing_file: SystemFile, staging_file: SystemFile) -> SystemFile:
        if existing_file.is_dir and staging_file.is_dir:
            return LocalScanner.__build_merged_directory(existing_file, staging_file)
        if existing_file.is_dir != staging_file.is_dir:
            # Keep the final-root shape, but record that an incompatible
            # staging residue still exists.  Treating this as an ordinary
            # final leaf would otherwise permit trusted exclusion/progress
            # even though publication must retain a type collision.
            merged_file = LocalScanner.__clone_system_file(existing_file)
            merged_file.has_staging_collision = True
            merged_file.has_staging_origin = True
            merged_file.name_lossy = existing_file.merged_name_loss(staging_file)
            return merged_file
        # The final root is authoritative by location.  A split-root recovery
        # can contain a completed final leaf beside an older or sparse staging
        # leaf with the same relative identity; selecting by apparent size
        # would let preallocation or a stale sidecar replace final content in
        # the model.  Keep the final leaf regardless of its byte count.
        merged_file = LocalScanner.__clone_system_file(existing_file)
        merged_file.has_staging_collision = True
        merged_file.has_staging_origin = True
        merged_file.name_lossy = existing_file.merged_name_loss(staging_file)
        return merged_file
