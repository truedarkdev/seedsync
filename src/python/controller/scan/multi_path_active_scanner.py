# Copyright 2024, RapidCopy Contributors, All rights reserved.

import logging
import json
import hashlib
import multiprocessing
import os
import queue
from typing import Dict, List, Optional, Tuple

from .scanner_process import IScanner
from .active_scanner import _probe_pending_regular
from common import overrides, Constants
from common.lftp_status import MAX_LFTP_PGET_STATUS_BYTES, parse_lftp_pget_status_bytes
from model import ModelFile
from system import SystemFile, SystemScanner, SystemScannerError
from system.scanner import (
    _breadcrumb_effectively_enabled,
    _record_lftp_sidecar_breadcrumb,
    lftp_sidecar_target_identity,
)


MULTIPATH_ACTIVE_TRACE_CATEGORY = "transfer.lftp"
MULTIPATH_ACTIVE_TRACE_SCHEMA = "multipath_active_scanner.v1"


def _record_active_scanner_selection(
        breadcrumb_trace: object,
        scanner_map_size: int,
        input_scope: str,
        fallback_used: bool,
        scanner_result: str,
        reason: str,
) -> None:
    """Record fixed active-scanner routing facts without runtime identities."""
    if not _breadcrumb_effectively_enabled(breadcrumb_trace, MULTIPATH_ACTIVE_TRACE_CATEGORY, "info"):
        return
    try:
        recorder = getattr(breadcrumb_trace, "record", None)
        if not callable(recorder):
            return
        scanner_map_size = max(0, min(int(scanner_map_size), 2_147_483_647))
        if input_scope not in {"scoped", "unscoped"}:
            input_scope = "unknown"
        if scanner_result not in {"selected", "missing"}:
            scanner_result = "missing"
        if reason not in {
                "path_pair_match", "single_pair_fallback", "path_pair_missing",
                "unscoped_without_single_pair",
        }:
            reason = "unknown"
        recorder(
            "multipath_active_scanner",
            "active_scanner_map_selection",
            {
                "schema": MULTIPATH_ACTIVE_TRACE_SCHEMA,
                "scanner_map_size": scanner_map_size,
                "scanner_map_cardinality": "zero" if scanner_map_size == 0 else
                "one" if scanner_map_size == 1 else "multiple",
                "input_scope": input_scope,
                "fallback_used": fallback_used is True,
                "scanner_result": scanner_result,
                "reason": reason,
            },
            stage="multipath_active_scanner_selection",
            event_type="diagnostic",
            category=MULTIPATH_ACTIVE_TRACE_CATEGORY,
            level="info",
            _coalesce_key="multipath_active_scanner|{}|{}|{}|{}|{}".format(
                scanner_map_size,
                input_scope,
                str(fallback_used is True).lower(),
                scanner_result,
                reason,
            ),
            trace_scope="flow",
        )
    except Exception:
        # Breadcrumb diagnostics must never alter scanner routing.
        return


class _StatusFileScanner(SystemScanner):
    @staticmethod
    def status_file_size(content: str) -> Optional[int]:
        return SystemScanner._lftp_status_file_size(content)

    @staticmethod
    def status_file_bytes(content: bytes) -> Optional[int]:
        parsed = parse_lftp_pget_status_bytes(content)
        return parsed.covered_size if parsed is not None else None


class MultiPathActiveScanner(IScanner):
    """
    Scanner that routes active file scans to the correct local root.
    """

    def __init__(self, path_pair_paths: Dict[str, str], use_temp_file: bool = False):
        self.logger = logging.getLogger("MultiPathActiveScanner")
        self.__use_temp_file = use_temp_file
        self.__breadcrumb_trace: object = None
        self.__scanners = {
            path_pair_id: SystemScanner(local_path, staging=True)
            for path_pair_id, local_path in path_pair_paths.items()
        }
        for scanner in self.__scanners.values():
            scanner.set_scan_role("multipath_active")
        if use_temp_file:
            for scanner in self.__scanners.values():
                scanner.set_lftp_temp_suffix(Constants.LFTP_TEMP_FILE_SUFFIX)
        self.__active_files_queue: multiprocessing.Queue[List[Tuple[str, Optional[str], Optional[str]]]] = multiprocessing.Queue()
        self.__active_files_queue_closed = False
        self.__pending_regular_queue = multiprocessing.Queue()
        self.__pending_regular_enabled = False
        self.__pending_regular_requests: list[tuple] = []
        self.__pending_regular_proofs: dict[str, dict[str, object]] = {}
        self.__active_files: List[Tuple[str, Optional[str], Optional[str]]] = []
        self.__malformed_status_only_file_ids: List[str] = []
        self.__private_sidecar_observation: Optional[dict[str, object]] = None

    @overrides(IScanner)
    def set_base_logger(self, base_logger: logging.Logger) -> None:
        self.logger = base_logger.getChild("MultiPathActiveScanner")

    def set_breadcrumb_trace(self, breadcrumb_trace: object) -> None:
        """Forward the worker-local emitter to every path-pair scanner."""
        self.__breadcrumb_trace = breadcrumb_trace
        for scanner in self.__scanners.values():
            scanner.set_breadcrumb_trace(breadcrumb_trace)

    def set_active_files(self, files: List[Tuple[str, Optional[str], Optional[str]]]) -> None:
        """
        Set active files as tuples of (name, path_pair_id, path_pair_name).
        """
        self.__active_files_queue.put(files)

    def set_pending_regular_requests(self, requests: list[tuple]) -> None:
        self.__pending_regular_enabled = bool(requests)
        self.__pending_regular_queue.put(requests)

    def pop_pending_regular_proofs(self) -> dict[str, dict[str, object]]:
        proofs, self.__pending_regular_proofs = self.__pending_regular_proofs, {}
        return proofs

    def pop_private_sidecar_observation(self) -> Optional[dict[str, object]]:
        observation, self.__private_sidecar_observation = self.__private_sidecar_observation, None
        return observation

    @overrides(IScanner)
    def scan(self) -> List[SystemFile]:
        self.__malformed_status_only_file_ids = []
        self.__private_sidecar_observation = None
        selected = None
        try:
            target = os.environ.get("SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID")
            parts = json.loads(target) if target and os.environ.get("SEEDSYNC_PRIVATE_STATUS_JOIN_DIR") and \
                os.environ.get("SEEDSYNC_PRIVATE_TERMINAL_JOIN") == "1" else None
            if isinstance(parts, list) and len(parts) == 2 and all(type(x) is str and x for x in parts) and \
                    ModelFile.build_file_id(parts[1], parts[0]) == target:
                selected = (parts[0], parts[1])
                self.__private_sidecar_observation = {"state": "not_visited"}
        except Exception:
            pass
        try:
            # A freshly enqueued multiprocessing item can lag briefly behind
            # put() while the feeder thread publishes it to the pipe.
            self.__active_files = self.__active_files_queue.get(block=True, timeout=0.01)
            while True:
                self.__active_files = self.__active_files_queue.get(block=False)
        except queue.Empty:
            pass

        self.__pending_regular_proofs = {}
        if self.__pending_regular_enabled:
            try:
                self.__pending_regular_requests = self.__pending_regular_queue.get(block=True, timeout=0.01)
                while True:
                    self.__pending_regular_requests = self.__pending_regular_queue.get(block=False)
            except queue.Empty:
                pass
        else:
            self.__pending_regular_requests = []
        for request in self.__pending_regular_requests[:32]:
            if not isinstance(request, tuple) or len(request) != 9:
                continue
            pair_id = request[2]
            scanner = self.__scanners.get(pair_id) if pair_id is not None else None
            if scanner is None and pair_id is None and len(self.__scanners) == 1:
                scanner = next(iter(self.__scanners.values()))
            proof = _probe_pending_regular(scanner, request) if scanner is not None else None
            if proof is not None:
                self.__pending_regular_proofs[proof["file_id"]] = proof
        results: List[SystemFile] = []
        for file_name, path_pair_id, path_pair_name in self.__active_files:
            scanner = self.__scanners.get(path_pair_id) if path_pair_id is not None else None
            fallback_used = scanner is None and path_pair_id is None and len(self.__scanners) == 1
            if fallback_used:
                scanner = next(iter(self.__scanners.values()))
            _record_active_scanner_selection(
                self.__breadcrumb_trace,
                len(self.__scanners),
                "scoped" if path_pair_id is not None else "unscoped",
                fallback_used,
                "selected" if scanner is not None else "missing",
                "single_pair_fallback" if fallback_used else
                "path_pair_match" if scanner is not None else
                "path_pair_missing" if path_pair_id is not None else
                "unscoped_without_single_pair",
            )
            if scanner is None:
                self.logger.warning(
                    "Skipping active scan for '%s': no scanner for path pair '%s'",
                    file_name,
                    path_pair_id
                )
                continue
            try:
                if selected == (path_pair_id, file_name):
                    try:
                        scanner.begin_private_sidecar_observation(file_name)
                    except Exception:
                        pass
                system_file = scanner.scan_single(file_name)
                system_file.path_pair_id = path_pair_id
                system_file.path_pair_name = path_pair_name
                results.append(system_file)
            except SystemScannerError as ex:
                status_only_partial = self.__is_status_only_partial(scanner, file_name, path_pair_id)
                if status_only_partial is True:
                    continue
                if status_only_partial is None:
                    self.__malformed_status_only_file_ids.append(
                        ModelFile.build_file_id(file_name, path_pair_id)
                    )
                self.logger.warning(str(ex))
            finally:
                if selected == (path_pair_id, file_name):
                    try:
                        observation = scanner.pop_private_sidecar_observation()
                        self.__private_sidecar_observation = observation or {"state": "not_observed"}
                    except Exception:
                        self.__private_sidecar_observation = {"state": "omitted"}
        if selected is not None and self.__private_sidecar_observation is not None:
            self.__private_sidecar_observation["selector_digest"] = hashlib.sha256(
                ModelFile.build_file_id(selected[1], selected[0]).encode("utf-8")).hexdigest()
        return results

    def pop_malformed_status_only_file_ids(self) -> List[str]:
        malformed_status_only_file_ids = self.__malformed_status_only_file_ids
        self.__malformed_status_only_file_ids = []
        return malformed_status_only_file_ids

    def close(self) -> None:
        if self.__active_files_queue_closed:
            return
        self.__active_files_queue.close()
        self.__active_files_queue.join_thread()
        self.__pending_regular_queue.close()
        self.__pending_regular_queue.join_thread()
        self.__active_files_queue_closed = True

    def __is_status_only_partial(
            self,
            scanner: SystemScanner,
            file_name: str,
            path_pair_id: Optional[str]
    ) -> Optional[bool]:
        if not self.__use_temp_file:
            _record_lftp_sidecar_breadcrumb(
                self.__breadcrumb_trace,
                "unknown",
                lambda: lftp_sidecar_target_identity(scanner.path_to_scan, file_name),
                status_only=None, parser_coverage="unknown", scan_role="multipath_active",
            )
            return False

        base_path = os.path.join(scanner.path_to_scan, file_name)
        temp_path = base_path + Constants.LFTP_TEMP_FILE_SUFFIX
        if os.path.exists(base_path) or os.path.exists(temp_path):
            _record_lftp_sidecar_breadcrumb(
                self.__breadcrumb_trace,
                "unknown",
                lambda: lftp_sidecar_target_identity(scanner.path_to_scan, file_name),
                status_only=False, parser_coverage="unknown", scan_role="multipath_active",
            )
            return False
        status_path = temp_path + ".lftp-pget-status"
        if not os.path.isfile(status_path):
            _record_lftp_sidecar_breadcrumb(
                self.__breadcrumb_trace,
                "absent",
                lambda: lftp_sidecar_target_identity(scanner.path_to_scan, file_name),
                status_only=False, parser_coverage="unknown", scan_role="multipath_active",
            )
            return False
        with open(status_path, "rb") as handle:
            parsed = _StatusFileScanner.status_file_bytes(
                handle.read(MAX_LFTP_PGET_STATUS_BYTES + 1)
            )
        classification = "valid" if parsed is not None else "malformed"
        _record_lftp_sidecar_breadcrumb(
            self.__breadcrumb_trace,
            classification,
            lambda: lftp_sidecar_target_identity(scanner.path_to_scan, file_name),
            status_only=True, parser_coverage="known", scan_role="multipath_active",
        )
        return True if parsed is not None else None
