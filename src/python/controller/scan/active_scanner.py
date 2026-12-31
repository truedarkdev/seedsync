# Copyright 2017, Inderpreet Singh, All rights reserved.

import logging
import os
from typing import Callable, List, Optional
import stat
from datetime import datetime

from .contract import IScanner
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


def _status_only_partial(
        scanner: SystemScanner, name: str, use_temp_file: bool, trace: object, role: str,
) -> bool | None:
    """Distinguish a valid status-only partial from a missing or malformed one."""
    def record(classification: str, status_only: bool | None) -> None:
        _record_lftp_sidecar_breadcrumb(
            trace, classification, lambda: lftp_sidecar_target_identity(scanner.path_to_scan, name),
            status_only=status_only, parser_coverage="known" if status_only else "unknown", scan_role=role,
        )

    if not use_temp_file:
        record("unknown", None)
        return False
    base = os.path.join(scanner.path_to_scan, name)
    temp = base + Constants.LFTP_TEMP_FILE_SUFFIX
    if os.path.exists(base) or os.path.exists(temp):
        record("unknown", False)
        return False
    path = temp + ".lftp-pget-status"
    if not os.path.isfile(path):
        record("absent", False)
        return False
    with open(path, "rb") as handle:
        parsed = parse_lftp_pget_status_bytes(handle.read(MAX_LFTP_PGET_STATUS_BYTES + 1))
    record("valid" if parsed is not None else "malformed", True)
    return True if parsed is not None else None


def _renamed_root(scanner: SystemScanner, name: str) -> SystemFile | None:
    """A PGET may rename its temporary file between this root's two probes."""
    path = os.path.join(scanner.path_to_scan, name)
    try:
        before = os.lstat(path)
        if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1:
            return None
        root = scanner.scan_single(name)
        after = os.lstat(path)
    except PermissionError:
        raise
    except (OSError, SystemScannerError):
        return None
    if (os.path.samestat(before, after) and before.st_ctime_ns == after.st_ctime_ns and not root.is_dir
            and root.active_stat_witness == (after.st_dev, after.st_ino, after.st_mode, 1, "named_ctime")):
        return root
    return None


def read_active_root(
        scanner: SystemScanner, name: str, *, use_temp_file: bool, trace: object, role: str, logger: logging.Logger,
) -> tuple[SystemFile | None, bool]:
    """Report one staging root and whether it has only an invalid status file."""
    scanner.reset_scan_errors()
    try:
        try:
            root = scanner.scan_single(name)
        except SystemScannerError as error:
            if use_temp_file and (renamed := _renamed_root(scanner, name)) is not None:
                return (renamed.copy(incomplete=True) if scanner.scan_had_errors else renamed), False
            status = _status_only_partial(scanner, name, use_temp_file, trace, role)
            if status is not True:
                logger.warning(str(error))
            return None, status is None
    except PermissionError:
        # Active observations never authorize absence or malformed status.
        logger.warning("Permission denied while reading active transfer metadata")
        return None, False
    return (root.copy(incomplete=True) if scanner.scan_had_errors else root), False


class _ActiveProbes(IScanner):
    """Offer each completed point check independently of unrelated Active reads."""

    def __init__(self):
        self._pending_regular_requests: tuple[tuple, ...] = ()
        self._pending_regular_proofs: dict[str, dict[str, object]] = {}
        self.probe_ready: Callable[[dict[str, dict[str, object]]], None] | None = None

    def _record_probe(self, proof: dict[str, object]) -> None:
        key = proof["file_id"]
        if isinstance(key, str):
            self._pending_regular_proofs[key] = proof
            if self.probe_ready is not None:
                # The producer never edits an offered snapshot. At most 32 entries.
                self.probe_ready(self._pending_regular_proofs.copy())

    def set_pending_regular_requests(self, requests: list[tuple]) -> None:
        self._pending_regular_requests = tuple(requests[:32])

    def pop_pending_regular_proofs(self) -> dict[str, dict[str, object]]:
        proofs, self._pending_regular_proofs = self._pending_regular_proofs, {}
        return proofs


class ActiveScanner(_ActiveProbes):
    """Scan an immutable input snapshot on the in-process Active scanner thread."""
    source = "active"

    def __init__(self, local_path: str, use_temp_file: bool = False):
        super().__init__()
        self.__scanner = SystemScanner(local_path, staging=True)
        self.__scanner.set_scan_role("active")
        self.__breadcrumb_trace: object = None
        self.__use_temp_file = use_temp_file
        if use_temp_file:
            self.__scanner.set_lftp_temp_suffix(Constants.LFTP_TEMP_FILE_SUFFIX)
        self.__active_files: tuple[str, ...] = ()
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
        self.__active_files = tuple(file_names)

    @overrides(IScanner)
    def scan(self) -> List[SystemFile]:
        active_files = self.__active_files
        pending_requests = self._pending_regular_requests
        self.__malformed_status_only_file_ids = []
        self._pending_regular_proofs = {}
        for request in pending_requests:
            proof = _probe_pending_regular(self.__scanner, request)
            if proof is not None:
                self._record_probe(proof)

        result: List[SystemFile] = []
        for file_name in active_files:
            root, malformed = read_active_root(
                self.__scanner, file_name, use_temp_file=self.__use_temp_file, trace=self.__breadcrumb_trace,
                role="active", logger=self.logger,
            )
            if root is not None:
                result.append(root)
            if malformed:
                self.__malformed_status_only_file_ids.append(file_name)
        return result

    def pop_malformed_status_only_file_ids(self) -> List[str]:
        malformed_status_only_file_ids = self.__malformed_status_only_file_ids
        self.__malformed_status_only_file_ids = []
        return malformed_status_only_file_ids

    def close(self) -> None:
        self.__active_files = ()
        self._pending_regular_requests = ()
