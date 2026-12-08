# Copyright 2017, Inderpreet Singh, All rights reserved.

import logging
import os
from typing import List, Optional
import multiprocessing
import queue
import stat
from datetime import datetime

from .scanner_process import IScanner
from common import overrides, Constants
from common.lftp_status import MAX_LFTP_PGET_STATUS_BYTES, parse_lftp_pget_status_bytes
from system import SystemScanner, SystemScannerError, SystemFile
from system.scanner import _record_lftp_sidecar_breadcrumb, lftp_sidecar_target_identity


def _probe_pending_regular(scanner: SystemScanner, request: tuple) -> Optional[dict[str, object]]:
    """Observe one explicit pending root without traversing its siblings."""
    try:
        file_id, name, pair_id, job, retired_at, lifecycle, final_root, staging_root, _refresh_generation = request
        if not isinstance(name, str) or not name or name in (".", "..") or \
                os.path.basename(name) != name or "\\" in name or "/" in name or \
                not isinstance(final_root, str) or not isinstance(staging_root, str) or \
                os.path.abspath(scanner.path_to_scan) != os.path.abspath(staging_root):
            return None
        started_at = datetime.now()
        def absent(path: str) -> bool:
            try:
                os.lstat(path)
                return False
            except FileNotFoundError:
                return True
        def root_identity(path: str) -> list[int]:
            value = os.lstat(path)
            reparse = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
            if not stat.S_ISDIR(value.st_mode) or stat.S_ISLNK(value.st_mode) or \
                    getattr(value, "st_file_attributes", 0) & reparse:
                raise OSError("unsafe scan root")
            return [value.st_dev, value.st_ino, value.st_mode]
        def file_identity(value: os.stat_result) -> tuple[int, ...]:
            return (value.st_dev, value.st_ino, value.st_mode, value.st_size,
                    value.st_mtime_ns, value.st_ctime_ns)
        src, dst = os.path.join(staging_root, name), os.path.join(final_root, name)
        staging_id, final_id = root_identity(staging_root), root_identity(final_root)
        before = os.lstat(src)
        reparse = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
        if not stat.S_ISREG(before.st_mode) or getattr(before, "st_file_attributes", 0) & reparse or \
                not absent(dst) or not absent(src + Constants.LFTP_TEMP_FILE_SUFFIX) or \
                not absent(src + ".lftp-pget-status") or \
                not absent(src + Constants.LFTP_TEMP_FILE_SUFFIX + ".lftp-pget-status"):
            return None
        root = scanner.scan_single(name)
        after = os.lstat(src)
        if root.is_dir or root.status_sidecar_ready or file_identity(before) != file_identity(after) or \
                root.size != after.st_size or root.mtime_ns != after.st_mtime_ns or \
                staging_id != root_identity(staging_root) or final_id != root_identity(final_root) or \
                not absent(dst) or not absent(src + Constants.LFTP_TEMP_FILE_SUFFIX) or \
                not absent(src + ".lftp-pget-status") or \
                not absent(src + Constants.LFTP_TEMP_FILE_SUFFIX + ".lftp-pget-status"):
            return None
        root.path_pair_id = pair_id
        root.is_staging = True
        root.has_staging_origin = True
        def authority(configured: str, identity: list[int]) -> dict[str, object]:
            configured = os.path.abspath(configured)
            canonical = os.path.realpath(configured)
            return {"configured_path": configured, "canonical_path": canonical, "parents": {canonical: identity}}
        return {"file_id": file_id, "name": name, "pair_id": pair_id, "job": job,
                "retired_at": retired_at, "lifecycle": lifecycle, "started_at": started_at,
                "root": root, "source_identity": file_identity(after),
                "root_authority": {"staging": authority(staging_root, staging_id),
                                   "final": authority(final_root, final_id)}}
    except Exception:
        return None


class _StatusFileScanner(SystemScanner):
    @staticmethod
    def status_file_size(content: str) -> Optional[int]:
        return SystemScanner._lftp_status_file_size(content)

    @staticmethod
    def status_file_bytes(content: bytes) -> Optional[int]:
        parsed = parse_lftp_pget_status_bytes(content)
        return parsed.covered_size if parsed is not None else None


class ActiveScanner(IScanner):
    """
    Scanner implementation to scan the active files only
    A caller sets the names of the active files that need to be scanned.
    A multiprocessing.Queue is used to store the names because the set and scan
    methods are called by different processes.
    """
    def __init__(self, local_path: str, use_temp_file: bool = False):
        self.__scanner = SystemScanner(local_path, staging=True)
        self.__scanner.set_scan_role("active")
        self.__breadcrumb_trace: object = None
        self.__use_temp_file = use_temp_file
        if use_temp_file:
            self.__scanner.set_lftp_temp_suffix(Constants.LFTP_TEMP_FILE_SUFFIX)
        self.__active_files_queue: multiprocessing.Queue[List[str]] = multiprocessing.Queue()
        self.__active_files_queue_closed = False
        self.__pending_regular_queue = multiprocessing.Queue()
        self.__pending_regular_enabled = False
        self.__pending_regular_requests: list[tuple] = []
        self.__pending_regular_proofs: dict[str, dict[str, object]] = {}
        self.__active_files: List[str] = []  # latest state
        self.__malformed_status_only_file_ids: List[str] = []
        self.logger = logging.getLogger(self.__class__.__name__)

    @overrides(IScanner)
    def set_base_logger(self, base_logger: logging.Logger) -> None:
        self.logger = base_logger.getChild(self.__class__.__name__)

    def set_breadcrumb_trace(self, breadcrumb_trace: object) -> None:
        """Forward the worker-local emitter to the scanner implementation."""
        self.__breadcrumb_trace = breadcrumb_trace
        self.__scanner.set_breadcrumb_trace(breadcrumb_trace)

    def set_active_files(self, file_names: List[str]) -> None:
        """
        Set the list of active file names. Only these files will be scanned.
        :param file_names:
        :return:
        """
        self.__active_files_queue.put(file_names)

    def set_pending_regular_requests(self, requests: list[tuple]) -> None:
        self.__pending_regular_enabled = bool(requests)
        self.__pending_regular_queue.put(requests)

    def pop_pending_regular_proofs(self) -> dict[str, dict[str, object]]:
        proofs, self.__pending_regular_proofs = self.__pending_regular_proofs, {}
        return proofs

    @overrides(IScanner)
    def scan(self) -> List[SystemFile]:
        self.__malformed_status_only_file_ids = []
        # Grab the latest list of active files, if any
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
            proof = _probe_pending_regular(self.__scanner, request)
            if proof is not None:
                self.__pending_regular_proofs[proof["file_id"]] = proof

        # Do the scan
        # self.logger.debug("Scanning files: {}".format(str(self.__active_files)))
        result: List[SystemFile] = []
        for file_name in self.__active_files:
            try:
                result.append(self.__scanner.scan_single(file_name))
            except SystemScannerError as ex:
                # Ignore errors here, file may have been deleted
                status_only_partial = self.__is_status_only_partial(file_name)
                if status_only_partial is True:
                    continue
                if status_only_partial is None:
                    self.__malformed_status_only_file_ids.append(file_name)
                self.logger.warning(str(ex))
        return result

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

    def __is_status_only_partial(self, file_name: str) -> Optional[bool]:
        if not self.__use_temp_file:
            _record_lftp_sidecar_breadcrumb(
                self.__breadcrumb_trace,
                "unknown",
                lambda: lftp_sidecar_target_identity(self.__scanner.path_to_scan, file_name),
                status_only=None, parser_coverage="unknown", scan_role="active",
            )
            return False

        base_path = os.path.join(self.__scanner.path_to_scan, file_name)
        temp_path = base_path + Constants.LFTP_TEMP_FILE_SUFFIX
        if os.path.exists(base_path) or os.path.exists(temp_path):
            _record_lftp_sidecar_breadcrumb(
                self.__breadcrumb_trace,
                "unknown",
                lambda: lftp_sidecar_target_identity(self.__scanner.path_to_scan, file_name),
                status_only=False, parser_coverage="unknown", scan_role="active",
            )
            return False
        status_path = temp_path + ".lftp-pget-status"
        if not os.path.isfile(status_path):
            _record_lftp_sidecar_breadcrumb(
                self.__breadcrumb_trace,
                "absent",
                lambda: lftp_sidecar_target_identity(self.__scanner.path_to_scan, file_name),
                status_only=False, parser_coverage="unknown", scan_role="active",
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
            lambda: lftp_sidecar_target_identity(self.__scanner.path_to_scan, file_name),
            status_only=True, parser_coverage="known", scan_role="active",
        )
        return True if parsed is not None else None
