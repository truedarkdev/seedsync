# Copyright 2017, Inderpreet Singh, All rights reserved.

import logging
import os
import re
import stat
import time
from typing import Callable, Iterator, List, Optional, Protocol
from datetime import datetime, timezone

# my libs
from common.error import AppError
from common.breadcrumb_trace import opaque_trace_correlation
from common.lftp_status import (
    MAX_LFTP_PGET_STATUS_BYTES,
    parse_lftp_pget_status,
    parse_lftp_pget_status_bytes,
)
from .file import SystemFile


def is_unlinked_fuse_file(name: str, info: os.stat_result) -> bool:
    """An open, already unlinked file is owned by FUSE until its last reader closes."""
    return (info.st_nlink == 0 and stat.S_ISREG(info.st_mode)
            and re.fullmatch(r"\.fuse_hidden[0-9a-f]{16}", name) is not None)


class SystemScannerError(AppError):
    """
    Exception indicating a bad config value
    """
    pass


class _ScanEntry(Protocol):
    @property
    def name(self) -> str: ...
    @property
    def path(self) -> str: ...
    def is_dir(self) -> bool: ...
    def stat(self) -> os.stat_result: ...


class PseudoDirEntry:
    def __init__(self, name: str, path: str, is_dir: bool, stat: os.stat_result):
        self.name = name
        self.path = path
        self._is_dir = is_dir
        self._stat = stat

    def is_dir(self) -> bool:
        return self._is_dir

    def stat(self) -> os.stat_result:
        return self._stat


LFTP_SIDECAR_TRACE_CATEGORY = "lftp.sidecar"
LFTP_SIDECAR_TRACE_SCHEMA = "lftp.sidecar.v1"
LFTP_SIDECAR_TRACE_CLASSIFICATIONS = frozenset({
    "absent", "valid", "malformed", "unknown",
})
LFTP_SIDECAR_TRACE_COVERAGE = frozenset({"known", "unknown"})
LFTP_SIDECAR_TRACE_ROLES = frozenset({
    "system", "local", "active", "multipath_active", "unknown",
})
LFTP_SIDECAR_TRACE_SHAPES = frozenset({
    "absent", "invalid", "multi_segment", "base_only", "unknown",
})
LFTP_SIDECAR_TRACE_COVERAGE_DISK_RELATIONS = frozenset({
    "sidecar_ahead", "equal", "sidecar_behind", "unknown",
})


def _breadcrumb_effectively_enabled(trace: object, category: str, level: str = "info") -> bool:
    """Check the cheap gate before constructing any sidecar evidence."""
    if trace is None:
        return False
    gate = getattr(trace, "is_effectively_enabled", None)
    if callable(gate):
        try:
            return bool(gate(category, level))
        except Exception:
            return False
    enabled = getattr(trace, "is_enabled", None)
    if callable(enabled):
        try:
            return bool(enabled())
        except Exception:
            return False
    return False


def lftp_sidecar_target_identity(scan_root: object, target_name: object) -> str:
    """Return one opaque identity for a root-relative sidecar target."""
    try:
        root = os.path.normcase(os.path.abspath(os.path.normpath(os.fspath(scan_root))))
        name = os.fsdecode(os.fspath(target_name))
        canonical = "lftp.sidecar.target.v1|{}|{}".format(root, name)
    except (TypeError, ValueError, OSError):
        canonical = "lftp.sidecar.target.v1|unknown"
    return opaque_trace_correlation(canonical)


def _record_lftp_sidecar_breadcrumb(
        breadcrumb_trace: object,
        classification: str,
        target_identity: object | Callable[[], str],
        *,
        status_only: Optional[bool],
        parser_coverage: str,
        scan_role: str,
        sidecar_shape: str = "unknown",
        total_match: Optional[bool] = None,
        coverage_disk_relation: str = "unknown",
) -> None:
    """Classify sidecar coverage against this scan's physical disk size.

    This is a same-scan coverage-vs-disk comparison, not a temporal
    progression claim; the scanner owns no prior-sample history here.
    """
    if classification not in LFTP_SIDECAR_TRACE_CLASSIFICATIONS:
        classification = "unknown"
    if parser_coverage not in LFTP_SIDECAR_TRACE_COVERAGE:
        parser_coverage = "unknown"
    if scan_role not in LFTP_SIDECAR_TRACE_ROLES:
        scan_role = "unknown"
    if type(status_only) is not bool:
        status_only = None
    if sidecar_shape not in LFTP_SIDECAR_TRACE_SHAPES:
        sidecar_shape = "unknown"
    if type(total_match) is not bool:
        total_match = None
    if coverage_disk_relation not in LFTP_SIDECAR_TRACE_COVERAGE_DISK_RELATIONS:
        coverage_disk_relation = "unknown"

    # The gate deliberately precedes the opaque correlation construction and
    # all diagnostic-only payload work.  The emitter is best-effort: a broken
    # tracer must never change scan behavior.
    if not _breadcrumb_effectively_enabled(breadcrumb_trace, LFTP_SIDECAR_TRACE_CATEGORY, "info"):
        return
    try:
        recorder = getattr(breadcrumb_trace, "record", None)
        if not callable(recorder):
            return
        if callable(target_identity):
            target_identity = target_identity()
        if not isinstance(target_identity, str):
            target_identity = "unknown"
        coalesce_key = opaque_trace_correlation(
            "lftp.sidecar.state|{}|{}|{}|{}|{}|{}|{}|{}".format(
                target_identity,
                classification,
                "unknown" if status_only is None else str(status_only).lower(),
                parser_coverage,
                scan_role,
                sidecar_shape,
                "unknown" if total_match is None else str(total_match).lower(),
                coverage_disk_relation,
            ),
        )
        recorder(
            "system_scanner",
            "lftp_sidecar_classified",
            {
                "schema": LFTP_SIDECAR_TRACE_SCHEMA,
                "classification": classification,
                "status_only": status_only,
                "parser_coverage": parser_coverage,
                "scan_role": scan_role,
                "sidecar_shape": sidecar_shape,
                "total_match": total_match,
                "coverage_disk_relation": coverage_disk_relation,
            },
            stage="lftp_sidecar_scan",
            event_type="diagnostic",
            category=LFTP_SIDECAR_TRACE_CATEGORY,
            level="info",
            corr_id=target_identity,
            trace_scope="flow",
            _coalesce_key=coalesce_key,
        )
    except Exception:
        return


def _record_scandir_permission_denied(
        breadcrumb_trace: object, scan_role: str, error: PermissionError,
) -> None:
    """Best-effort, path-free evidence for the first incomplete scan error."""
    if not _breadcrumb_effectively_enabled(breadcrumb_trace, "scanner_process", "warning"):
        return
    try:
        recorder = getattr(breadcrumb_trace, "record", None)
        if not callable(recorder):
            return
        error_number = error.errno
        details = {
            "schema": "system_scanner_scan_error.v1",
            "scan_role": scan_role if scan_role in LFTP_SIDECAR_TRACE_ROLES else "unknown",
            "error_class": "PermissionError",
            "errno": error_number if type(error_number) is int and 0 <= error_number <= 65535 else None,
            "captured_utc": datetime.now(timezone.utc).isoformat(),
            "captured_monotonic_ns": time.monotonic_ns(),
            "basis": "first_scan_error_per_scan",
            "later_errors_individually_recorded": False,
        }
        recorder(
            "system_scanner", "scan_directory_permission_denied", details,
            stage="directory_enumeration", event_type="failure",
            category="scanner_process", level="warning",
        )
    except Exception:
        # Breadcrumb collection must never change scan results or exceptions.
        return


class SystemScanner:
    """
    Scans system to generate list of files and sizes
    Children are returned in alphabetical order
    """
    __LFTP_STATUS_FILE_SUFFIX = ".lftp-pget-status"
    __COLLISION_SIDECAR = re.compile(r"\.seedsync-retire-[0-9a-f]{48}\.json")

    def __init__(self, path_to_scan: str, *, staging: bool = False, local_library: bool = False):
        """
        :param path_to_scan: path to file or directory to scan
        """
        self.path_to_scan = path_to_scan
        self.exclude_prefixes: list[str] = []
        self.exclude_suffixes: list[str] = [SystemScanner.__LFTP_STATUS_FILE_SUFFIX]
        self.__staging = staging
        self.__manifest_stage: os.stat_result | None = None
        self.missing_operation: str | None = None
        # A local unlink may leave a temporary directory entry until the
        # last reader closes. Keep raw and remote enumeration unchanged.
        self.__skip_unlinked_fuse = staging or local_library
        self.__lftp_temp_file_suffix: str | None = None
        self.__scan_had_errors = False
        self.__warned_denial = False
        self.__previous_denial = False
        self.__scan_root_errors: set[str] = set()
        self.__unreadable: set[tuple[str, ...]] = set()
        self.__active_root_name: str | None = None
        self.__first_scan_error: tuple[str, int | None, str | None] | None = None
        self.__breadcrumb_trace: object = None
        self.__scan_role = "system"
        self.__active_stat_witness_remaining = 0
        self.__private_sidecar_name: Optional[str] = None
        self.__private_sidecar_observation: Optional[dict[str, object]] = None

    def begin_private_terminal_stat(self, name: Optional[str]) -> None:
        self.__private_terminal_stat_name = name
        self.__private_terminal_stat = None

    def private_terminal_stat(self) -> object:
        return getattr(self, "_SystemScanner__private_terminal_stat", None)

    def begin_private_sidecar_observation(self, name: Optional[str]) -> None:
        self.__private_sidecar_name = name
        self.__private_sidecar_observation = None

    def pop_private_sidecar_observation(self) -> Optional[dict[str, object]]:
        result = self.__private_sidecar_observation
        self.__private_sidecar_name = None
        self.__private_sidecar_observation = None
        return result

    def __record_private_sidecar(self, entry: os.DirEntry, classification: Optional[str],
                                 shape: str, coverage: str, relation: str,
                                 total_match: Optional[bool], parsed_size: Optional[int]) -> None:
        try:
            if self.__private_sidecar_name is None:
                return
            relative = os.path.relpath(entry.path, self.path_to_scan)
            suffix = self.__lftp_temp_file_suffix
            if suffix and relative.endswith(suffix):
                relative = relative[:-len(suffix)]
            if relative != self.__private_sidecar_name:
                return
            self.__private_sidecar_observation = {
                "classification": classification or "not_classified", "shape": shape,
                "coverage": coverage, "disk_relation": relation, "total_match": total_match,
                "covered_size": str(parsed_size) if type(parsed_size) is int else None,
                "wall_ns": str(time.time_ns()), "monotonic_ns": str(time.monotonic_ns()),
            }
        except Exception:
            pass

    def set_breadcrumb_trace(self, breadcrumb_trace: object) -> None:
        """Set the worker-local sidecar breadcrumb emitter."""
        self.__breadcrumb_trace = breadcrumb_trace

    def set_scan_role(self, scan_role: str) -> None:
        """Set the fixed scanner role included in sidecar breadcrumbs."""
        self.__scan_role = scan_role if scan_role in LFTP_SIDECAR_TRACE_ROLES else "unknown"

    def add_exclude_prefix(self, prefix: str):
        """
        Exclude files that begin with the given prefix
        :param prefix:
        :return:
        """
        self.exclude_prefixes.append(prefix)

    def add_exclude_suffix(self, suffix: str):
        """
        Exclude files that end with the given suffix
        :param suffix:
        :return:
        """
        self.exclude_suffixes.append(suffix)

    def set_lftp_temp_suffix(self, suffix: str):
        """
        Set the suffix used by LFTP temp files
        Scanner will ignore the suffix and show these files with their
        original name
        :return:
        """
        self.__lftp_temp_file_suffix = suffix

    def scan(self) -> List[SystemFile]:
        """
        Scan the path to generate list of system files
        :return:
        """
        self.reset_scan_errors()
        self.__active_root_name = None
        if not os.path.exists(self.path_to_scan):
            raise SystemScannerError("Path does not exist: {}".format(self.path_to_scan))
        elif not os.path.isdir(self.path_to_scan):
            raise SystemScannerError("Path is not a directory: {}".format(self.path_to_scan))
        return self.__create_children(self.path_to_scan)

    @property
    def scan_had_errors(self) -> bool:
        """Whether a race/permission error made this generation incomplete."""
        return self.__scan_had_errors

    def reset_scan_errors(self) -> None:
        self.__scan_had_errors = False
        self.__previous_denial = self.__warned_denial
        self.__warned_denial = False
        self.__scan_root_errors.clear()
        self.__unreadable.clear()
        self.__first_scan_error = None

    @property
    def first_scan_error(self) -> tuple[str, int | None, str | None] | None:
        """Return the first bounded scanner error facts without rescanning."""
        return self.__first_scan_error

    def scan_root_had_errors(self, root_name: str) -> bool:
        """Whether recursive enumeration of one top-level root was incomplete."""
        return root_name in self.__scan_root_errors

    def root_names(self, diagnostic_observer: Optional[Callable] = None) -> List[str]:
        """Return the filtered top-level manifest without scanning subtrees."""
        if not os.path.exists(self.path_to_scan):
            raise SystemScannerError("Path does not exist: {}".format(self.path_to_scan))
        if not os.path.isdir(self.path_to_scan):
            raise SystemScannerError("Path is not a directory: {}".format(self.path_to_scan))

        if self.__staging and self.__lftp_temp_file_suffix:
            self.__manifest_stage = os.lstat(self.path_to_scan)
        names: set[str] = set()
        for entry in os.scandir(self.path_to_scan):
            if diagnostic_observer is not None:
                try:
                    diagnostic_observer(entry)
                except Exception:
                    pass
            try:
                if (entry.is_symlink() and entry.is_dir()) or self.__excluded(entry):
                    continue
            except PermissionError as error:
                self.__denied(entry.path, error)
                continue
            name = entry.name
            if self.__lftp_temp_file_suffix and name != self.__lftp_temp_file_suffix and \
                    name.endswith(self.__lftp_temp_file_suffix):
                name = name[:-len(self.__lftp_temp_file_suffix)]
            names.add(name)
        return sorted(names)

    def scan_single_if_present(self, name: str) -> Optional[SystemFile]:
        """Scan one top-level entry, returning ``None`` for a normal race."""
        path = os.path.join(self.path_to_scan, name)
        temp_path = (path + self.__lftp_temp_file_suffix) if self.__lftp_temp_file_suffix else None

        previous_root_name = self.__active_root_name
        self.__active_root_name = name
        self.missing_operation = None
        operation = "ordinary_stat"
        try:
            try:
                info = os.stat(path)
            except FileNotFoundError:
                if not temp_path:
                    self.missing_operation = operation
                    return None
                path = temp_path
                operation = "temporary_stat"
                info = os.stat(path)
                if not stat.S_ISREG(info.st_mode):
                    self.missing_operation = "temporary_type"
                    return None
            operation = "temporary_read" if path == temp_path else "ordinary_read"
            return self.__create_system_file(
                PseudoDirEntry(
                    name=name, path=path, is_dir=stat.S_ISDIR(info.st_mode) and not os.path.islink(path), stat=info,
                )
            )
        except PermissionError as error:
            self.__denied(path, error)
            return None
        except FileNotFoundError as error:
            self.missing_operation = "sidecar_open" if error.filename == path + self.__LFTP_STATUS_FILE_SUFFIX else operation
            return None
        finally:
            self.__active_root_name = previous_root_name

    def scan_single(self, name: str) -> SystemFile:
        """
        Scan a single file/dir
        :param name:
        :return:
        """
        path = os.path.join(self.path_to_scan, name)
        temp_path = (path + self.__lftp_temp_file_suffix) if self.__lftp_temp_file_suffix else None

        if os.path.exists(path):
            pass
        elif temp_path and os.path.isfile(temp_path):
            path = temp_path
        else:
            raise SystemScannerError("Path does not exist: {}".format(path))

        previous_budget = self.__active_stat_witness_remaining
        self.__active_stat_witness_remaining = (
            64 if self.__scan_role in {"active", "multipath_active"} else 0
        )
        try:
            return self.__create_system_file(
                PseudoDirEntry(
                    name=name,
                    path=path,
                    is_dir=os.path.isdir(path) and not os.path.islink(path),
                    stat=os.stat(path)
                )
            )
        except FileNotFoundError as error:
            # Preserve the explicit stat-race diagnostic for callers that
            # requested a specific root; optional progressive scans use
            # scan_single_if_present() instead.
            raise SystemScannerError("Failed to scan '{}': {}".format(path, error)) from error
        finally:
            self.__active_stat_witness_remaining = previous_budget

    def __excluded(self, entry: os.DirEntry[str]) -> bool:
        name = entry.name
        if self.__skip_unlinked_fuse and name.startswith(".fuse_hidden"):
            try:
                if is_unlinked_fuse_file(name, os.lstat(entry.path)):
                    return True
            except FileNotFoundError:
                return True
        return any(name.startswith(prefix) for prefix in self.exclude_prefixes) or \
            any(name.endswith(suffix) for suffix in self.exclude_suffixes) or \
            (self.__staging and self.__COLLISION_SIDECAR.fullmatch(name) is not None and
             entry.is_file(follow_symlinks=False))

    @staticmethod
    def __get_created_time(stat_result: os.stat_result) -> Optional[datetime]:
        try:
            birthtime = getattr(stat_result, "st_birthtime")
            if isinstance(birthtime, (int, float)):
                return datetime.fromtimestamp(birthtime)
        except (AttributeError, OSError, OverflowError, TypeError, ValueError):
            pass
        try:
            return datetime.fromtimestamp(stat_result.st_ctime)
        except (AttributeError, OSError, OverflowError, TypeError, ValueError):
            return None

    @staticmethod
    def __get_mtime_ns(stat_result: os.stat_result) -> Optional[int]:
        try:
            mtime_ns = getattr(stat_result, "st_mtime_ns")
            if type(mtime_ns) is int:
                return mtime_ns
        except (AttributeError, OSError, TypeError, ValueError):
            pass
        try:
            mtime = stat_result.st_mtime
            if isinstance(mtime, (int, float)):
                return int(mtime * 1_000_000_000)
        except (AttributeError, OSError, OverflowError, TypeError, ValueError):
            pass
        return None

    def __create_system_file(self, entry: _ScanEntry, *, hidden_parent: bool = False) -> SystemFile:
        """
        Creates a system file from a DirEntry.

        Note:
             Strips out any characters not-supported in utf-8. This prevents problems
             in other systems.

        Args:
            entry: DirEntry object

        Returns:
            The SystemFile object
        """
        entry_stat = entry.stat()
        raw_name = entry.name
        name = raw_name.encode('utf-8', 'surrogateescape').decode('utf-8', 'replace')
        # A literal replacement character can be a valid UTF-8 path component.
        # Record the distinction before a temporary-file suffix is removed.
        name_lossy = name != raw_name if "\ufffd" in name else None
        try:
            selected = getattr(self, "_SystemScanner__private_terminal_stat_name", None)
            if selected is not None and entry.name == selected and \
                    os.path.dirname(os.path.abspath(entry.path)) == os.path.abspath(self.path_to_scan) and \
                    stat.S_ISREG(entry_stat.st_mode):
                self.__private_terminal_stat = {
                    "state": "present", "device": str(entry_stat.st_dev),
                    "inode": str(entry_stat.st_ino), "size": str(entry_stat.st_size),
                    "mtime_ns": str(entry_stat.st_mtime_ns),
                    "mode": stat.S_IFMT(entry_stat.st_mode),
                    "alias": "temporary" if self.__lftp_temp_file_suffix and
                        entry.path.endswith(self.__lftp_temp_file_suffix) else "direct",
                    "wall_ns": str(time.time_ns()), "monotonic_ns": str(time.monotonic_ns()),
                }
        except Exception:
            self.__private_terminal_stat = {"state": "observation_failed"}
        # Preserve a no-follow witness while the temporary name still exists.
        # A later sibling lookup is safe only if it is this same regular file.
        temp_witness = None
        growing_active_root = False
        suffix = self.__lftp_temp_file_suffix
        if suffix and entry.path.endswith(suffix) and os.path.basename(entry.path) != suffix:
            try:
                before = os.lstat(entry.path)
                if stat.S_ISREG(before.st_mode) and stat.S_ISREG(entry_stat.st_mode) and \
                        (before.st_dev, before.st_ino) == (entry_stat.st_dev, entry_stat.st_ino) and \
                        before.st_ino > 0:
                    if before.st_size == entry_stat.st_size:
                        temp_witness = before
                    elif self.__active_stat_witness_remaining and isinstance(entry, PseudoDirEntry):
                        # A write can grow the temporary root between stat and
                        # lstat. Retain its identity for Active display only.
                        # The sibling rename probe still requires equal sizes.
                        growing_active_root = (
                            before.st_size > entry_stat.st_size and before.st_mode == entry_stat.st_mode
                            and before.st_nlink == entry_stat.st_nlink == 1
                        )
            except (OSError, AttributeError):
                pass
        if entry.is_dir():
            hidden = hidden_parent or self.__hidden_final(raw_name, entry_stat)
            sub_children = self.__create_children(entry.path, hidden=hidden)
            size = sum(sub_child.size for sub_child in sub_children)
            time_created = SystemScanner.__get_created_time(entry_stat)
            time_modified = datetime.fromtimestamp(entry_stat.st_mtime)
            mtime_ns = SystemScanner.__get_mtime_ns(entry_stat)
            sys_file = SystemFile(name,
                                  size,
                                  True,
                                  time_created=time_created,
                                  time_modified=time_modified,
                                  mtime_ns=mtime_ns,
                                  name_lossy=name_lossy)
            for sub_child in sub_children:
                sys_file.add_child(sub_child)
        else:
            file_size = entry_stat.st_size
            # Check if it's a partial lftp file, and if so, use the lftp
            # status to get the real file size
            lftp_status_file_path = entry.path + SystemScanner.__LFTP_STATUS_FILE_SUFFIX
            parsed_status = None
            parsed_size = None
            sidecar_classification: Optional[str] = None
            parser_coverage = "unknown"
            sidecar_shape = "unknown"
            sidecar_total_match: Optional[bool] = None
            coverage_disk_relation = "unknown"

            def target_identity() -> str:
                try:
                    target_identity_name = os.path.relpath(entry.path, self.path_to_scan)
                except (TypeError, ValueError, OSError):
                    target_identity_name = entry.name
                temp_suffix = self.__lftp_temp_file_suffix
                target_directory = os.path.dirname(target_identity_name)
                target_basename = os.path.basename(target_identity_name)
                if temp_suffix is not None and target_basename != temp_suffix and \
                        target_basename.endswith(temp_suffix):
                    target_basename = target_basename[:-len(temp_suffix)]
                target_identity_name = os.path.join(target_directory, target_basename) \
                    if target_directory else target_basename
                return lftp_sidecar_target_identity(self.path_to_scan, target_identity_name)

            retired_sidecar = None
            sidecar_payload = None
            try:
                # isfile() also returns False when metadata access was denied.
                try:
                    sidecar_present = stat.S_ISREG(os.stat(lftp_status_file_path).st_mode)
                except FileNotFoundError:
                    sidecar_present = False
                if sidecar_present:
                    parser_coverage = "known"
                    try:
                        stream = open(lftp_status_file_path, "rb")
                    except FileNotFoundError as error:
                        # A progressive Stage visit can see the checkpoint
                        # retire between stat and open. Only the checked
                        # rename below can resolve that failed read.
                        if (temp_witness is None or temp_witness.st_nlink != 1
                                or not isinstance(entry, PseudoDirEntry) or self.__active_root_name != entry.name
                                or not self.__same_manifest_stage()):
                            raise
                        retired_sidecar = error
                    else:
                        with stream:
                            sidecar_payload = stream.read(MAX_LFTP_PGET_STATUS_BYTES + 1)
                if sidecar_payload is not None:
                    parsed_status = parse_lftp_pget_status_bytes(sidecar_payload)
                    parsed_size = parsed_status.covered_size if parsed_status is not None else None
                    sidecar_classification = "valid" if parsed_size is not None else "malformed"
                    if parsed_status is None:
                        sidecar_shape = "invalid"
                    elif parsed_status.base_only:
                        sidecar_shape = "base_only"
                    else:
                        sidecar_shape = "multi_segment"
                    if parsed_status is not None:
                        sidecar_total_match = parsed_status.covered_size == parsed_status.total_size
                        coverage_disk_relation = (
                            "sidecar_ahead" if parsed_status.covered_size > entry_stat.st_size else
                            "equal" if parsed_status.covered_size == entry_stat.st_size else
                            "sidecar_behind"
                        )
                    if parsed_size is not None:
                        file_size = parsed_size
                elif retired_sidecar is not None:
                    sidecar_classification = "unknown"
                elif self.__lftp_temp_file_suffix is not None and \
                        entry.path.endswith(self.__lftp_temp_file_suffix):
                    sidecar_classification = "absent"
                    sidecar_shape = "absent"
            except (OSError, UnicodeError, ValueError, OverflowError):
                sidecar_classification = "unknown"
                self.__record_private_sidecar(entry, sidecar_classification, sidecar_shape,
                                              parser_coverage, coverage_disk_relation,
                                              sidecar_total_match, parsed_size)
                _record_lftp_sidecar_breadcrumb(
                    self.__breadcrumb_trace,
                    sidecar_classification,
                    target_identity,
                    status_only=False,
                    parser_coverage=parser_coverage,
                    scan_role=self.__scan_role,
                    sidecar_shape=sidecar_shape,
                    total_match=sidecar_total_match,
                    coverage_disk_relation=coverage_disk_relation,
                )
                raise
            self.__record_private_sidecar(entry, sidecar_classification, sidecar_shape,
                                          parser_coverage, coverage_disk_relation,
                                          sidecar_total_match, parsed_size)
            if sidecar_classification is not None:
                _record_lftp_sidecar_breadcrumb(
                    self.__breadcrumb_trace,
                    sidecar_classification,
                    target_identity,
                    status_only=False,
                    parser_coverage=parser_coverage,
                    scan_role=self.__scan_role,
                    sidecar_shape=sidecar_shape,
                    total_match=sidecar_total_match,
                    coverage_disk_relation=coverage_disk_relation,
                )
            status_sidecar_ready = parsed_size is not None
            if self.__lftp_temp_file_suffix is not None and \
                    entry.path.endswith(self.__lftp_temp_file_suffix) and \
                    parsed_size is None:
                # LFTP may rename the same temp inode to its ordinary sibling
                # between the cached entry stat and sidecar read. Re-scan only
                # that exact regular inode; a different file, symlink or size
                # is not evidence of this rename. Its mtime may change at
                # completion and comes from the fresh sibling stat.
                if temp_witness is not None:
                    sibling = entry.path[:-len(self.__lftp_temp_file_suffix)]
                    try:
                        try:
                            os.lstat(entry.path)
                        except FileNotFoundError:
                            sibling_stat = os.lstat(sibling)
                            identity = lambda value: (value.st_dev, value.st_ino, value.st_size)
                            if stat.S_ISREG(sibling_stat.st_mode) and identity(sibling_stat) == identity(temp_witness):
                                # Reject a recreated temp path and a sibling
                                # changed during the identity check.
                                try:
                                    os.lstat(entry.path)
                                except FileNotFoundError:
                                    confirmed = os.lstat(sibling)
                                    if stat.S_ISREG(confirmed.st_mode) and identity(confirmed) == identity(temp_witness):
                                        result = self.__create_system_file(PseudoDirEntry(
                                            name=os.path.basename(sibling), path=sibling,
                                            is_dir=False, stat=confirmed,
                                        ))
                                        if retired_sidecar is None or self.__confirmed_stage_rename(
                                                entry.path, lftp_status_file_path, sibling, confirmed):
                                            return result
                    except (OSError, AttributeError):
                        if retired_sidecar is not None:
                            raise
                if retired_sidecar is not None:
                    raise retired_sidecar
                # Temp files can be sparse or preallocated before LFTP writes
                # the status sidecar, so do not trust the raw on-disk size.
                file_size = 0
            # Check to see if this is a lftp temp file, and if so, use the real name
            file_name = name
            if self.__lftp_temp_file_suffix is not None and \
                    file_name != self.__lftp_temp_file_suffix and \
                    file_name.endswith(self.__lftp_temp_file_suffix):
                file_name = file_name[:-len(self.__lftp_temp_file_suffix)]
            time_created = SystemScanner.__get_created_time(entry_stat)
            time_modified = datetime.fromtimestamp(entry_stat.st_mtime)
            mtime_ns = SystemScanner.__get_mtime_ns(entry_stat)
            sys_file = SystemFile(file_name,
                                  file_size,
                                  False,
                                  time_created=time_created,
                                  time_modified=time_modified,
                                  mtime_ns=mtime_ns,
                                  name_lossy=name_lossy)
            sys_file.status_sidecar_ready = status_sidecar_ready
            if parsed_status is not None:
                sys_file.status_sidecar_coverage = (parsed_status.covered_size, parsed_status.total_size)
        # This is the same already-read stat used by the timestamp renderer.
        # The tuple never authorizes move/delete or crosses a JSON boundary.
        if self.__active_stat_witness_remaining:
            self.__active_stat_witness_remaining -= 1
            mode = entry_stat.st_mode
            temporary = bool(suffix and entry.path.endswith(suffix) and os.path.basename(entry.path) != suffix)
            birthtime = getattr(entry_stat, "st_birthtime", None)
            if (not isinstance(birthtime, (int, float))
                    and type(getattr(entry_stat, "st_ctime_ns", None)) is int
                    and time_created is not None
                    and all(type(value) is int and value >= 0 for value in
                            (entry_stat.st_dev, entry_stat.st_ino, mode, entry_stat.st_nlink))
                    and entry_stat.st_ino > 0 and entry_stat.st_nlink > 0
                    and ((sys_file.is_dir and stat.S_ISDIR(mode))
                         or (not sys_file.is_dir and stat.S_ISREG(mode)))
                    and (not temporary or temp_witness is not None or growing_active_root)):
                sys_file.active_stat_witness = (
                    entry_stat.st_dev, entry_stat.st_ino, mode, entry_stat.st_nlink,
                    "temporary_ctime" if temporary else "named_ctime",
                )
                # An unread Active result may preview a finished mirror before
                # Local catches up. Preserve refusals lost in parsed size alone.
                if (not sys_file.is_dir and not temporary and not sidecar_present
                        and isinstance(entry, os.DirEntry) and not entry.is_symlink()
                        and getattr(entry_stat, "st_blocks", -1) * 512 >= entry_stat.st_size):
                    sys_file.mark_active_named_payload()
        return sys_file

    @property
    def unreadable(self) -> frozenset[tuple[str, ...]]:
        """Relative components for this traversal only. An empty path fences the entire scan."""
        return frozenset(self.__unreadable)

    def __hidden_final(self, name: str, info: os.stat_result | None = None) -> bool:
        return (self.__scan_role == "local" and not self.__staging and
                (name.startswith(".") or bool(getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_HIDDEN)))

    def __denied(self, path: str, error: PermissionError, *, hidden: bool = False) -> None:
        relative = os.path.relpath(path, self.path_to_scan)
        parts = () if relative == "." else tuple(relative.split(os.sep))
        if parts:
            last = parts[-1]
            suffix = self.__lftp_temp_file_suffix
            if suffix and last != suffix and last.endswith(suffix):
                parts = (*parts[:-1], last[:-len(suffix)])
            self.__scan_root_errors.add(parts[0])
        self.__unreadable.add(parts)
        self.__scan_had_errors = True
        if self.__active_root_name is not None:
            self.__scan_root_errors.add(self.__active_root_name)
        if self.__warned_denial or hidden or (parts and self.__hidden_final(parts[-1])):
            return
        self.__warned_denial = True
        if _breadcrumb_effectively_enabled(
                self.__breadcrumb_trace, "scanner_process", "info"):
            error_number = error.errno
            self.__first_scan_error = (
                "permission_error",
                error_number if type(error_number) is int and 0 <= error_number <= 65535 else None,
                self.__active_root_name if type(self.__active_root_name) is str else None,
            )
        # A persistent denial should not repeat at every Local polling tick.
        if not (parts and self.__scan_role == "local" and self.__previous_denial):
            try:
                logging.getLogger("SystemScanner").warning(
                    "Permission denied while enumerating a scan directory"
                )
            except Exception:
                pass
        _record_scandir_permission_denied(self.__breadcrumb_trace, self.__scan_role, error)

    def __confirmed_stage_rename(self, temporary: str, sidecar: str, sibling: str, witness: os.stat_result) -> bool:
        for path in (temporary, sidecar):
            try:
                os.lstat(path)
            except FileNotFoundError:
                continue
            return False
        after = os.lstat(sibling)
        if (not os.path.samestat(witness, after) or after.st_nlink != 1 or not stat.S_ISREG(after.st_mode)
                or after.st_size != witness.st_size or after.st_mtime_ns != witness.st_mtime_ns
                or after.st_ctime_ns != witness.st_ctime_ns):
            return False
        return self.__same_manifest_stage()

    def __same_manifest_stage(self) -> bool:
        before = self.__manifest_stage
        if before is None or before.st_ino <= 0 or not stat.S_ISDIR(before.st_mode):
            return False
        current = os.lstat(self.path_to_scan)
        return stat.S_ISDIR(current.st_mode) and os.path.samestat(before, current)

    def manifest_stage_state(self) -> str:
        """Diagnostic recheck only. A lost manifest entry need not mean a lost base."""
        try:
            if self.__manifest_stage is None:
                return "unknown"
            return "same" if self.__same_manifest_stage() else "unverified"
        except FileNotFoundError:
            return "missing"
        except PermissionError:
            return "denied"
        except OSError:
            return "unknown"

    def __entries(self, path: str, *, hidden: bool) -> Iterator[os.DirEntry[str]]:
        try:
            # Opening the directory is the access check. Permission errors
            # skip it before descent without masking different I/O failures.
            with os.scandir(path) as entries:
                yield from entries
        except PermissionError as error:
            self.__denied(path, error, hidden=hidden)
        except FileNotFoundError:
            return

    def __create_children(self, path: str, *, hidden: bool = False) -> List[SystemFile]:
        children: list[SystemFile] = []
        possible_aliases: dict[str, SystemFile] = {}
        for entry in self.__entries(path, hidden=hidden):
            try:
                if (entry.is_symlink() and entry.is_dir()) or self.__excluded(entry):
                    continue
                # Hidden ancestry affects diagnostics only. Keep enumerating
                # readable children and record every inaccessible path.
                sys_file = (self.__create_system_file(entry, hidden_parent=True) if hidden
                            else self.__create_system_file(entry))
            except PermissionError as error:
                self.__denied(entry.path, error, hidden=hidden)
                continue
            except FileNotFoundError:
                continue
            if sys_file.name_lossy is not None:
                other = possible_aliases.setdefault(sys_file.name, sys_file)
                if other is not sys_file:
                    # Later Stage/Final joins may retain only one decoded entry.
                    other.name_lossy = sys_file.name_lossy = True
            children.append(sys_file)
        children.sort(key=lambda fl: fl.name)
        return children

    @staticmethod
    def _lftp_status_file_size(status: str) -> Optional[int]:
        """
        Returns the real file size as indicated by an lftp status content
        :param status:
        :return:
        """
        parsed_status = parse_lftp_pget_status(status)
        return parsed_status.covered_size if parsed_status is not None else None
