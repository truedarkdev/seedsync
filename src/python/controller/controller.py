# Copyright 2017, Inderpreet Singh, All rights reserved.

from __future__ import annotations

from abc import ABC, abstractmethod
from contextlib import ExitStack, contextmanager
from functools import partial
from typing import Callable, Dict, Iterable, List, Mapping, Optional, Protocol, Sequence, Set, Tuple, cast
from threading import Condition, Event, Lock, RLock, get_ident
from concurrent.futures import CancelledError, Future, ThreadPoolExecutor, TimeoutError
from queue import Queue
from enum import Enum
from datetime import datetime, timedelta, timezone
import hashlib
import json
import heapq
import math
import multiprocessing
import os
import posixpath
import ntpath
import stat
import time
import shutil
import errno
import tempfile
import secrets
import re
import sys
from dataclasses import dataclass, field

import pexpect

# my libs
from .scan.scanner_process import force_scan_with_caller
from .scan.authority import ScanAuthorityIntake, external_scan_failure_reason
from .scan.authority_trace import record_scan_handoff, record_scan_readiness
from . import retirement_journal
from .scan import (
    ScannerProcess,
    ActiveScanner,
    LocalScanner,
    RemoteScanner,
    RemoteScanLease,
    MultiPathActiveScanner,
    MultiPathLocalScanner,
    MultiPathRemoteScanner,
)
from .extract import ExtractFailedResult, ExtractProcess, ExtractRequest, ExtractStatus
from .move_copy_ownership import MoveCopyAttempt, MoveCopyOwnership
from .placement_manifest import TreeManifest, publication_tree_identity, publication_tree_manifest
from .private_move_copy import PreparedMoveCopy
from .observed_lock import ControllerLockMonitor, HOLD_LIMIT_NS, ObservedLock
from .retry_move import (
    MoveFromStagingResult, RetryMoveCensus, RetryMoveCollision, RetryMoveCollisionEvidence,
    RetryMoveAdmissionSnapshot, RetryMoveCoordinator, RetryMoveFailure, RetryMoveOperations,
)
from .retry_root_proof import (
    RootProof, RootProofAuthority, RootProofKind, RootProofTarget, inspect_completed_root,
)
from .storage_geometry import (
    backing_directory, configured_transfer_paths, configured_transfers_overlap, path_contains,
    retry_root_logical_scopes,
)
from .stop_settlement import StopCallback, StopCensus, StopSettlement
from .command_cleanup import CommandProcess, CommandProcessCleanup, delete_local_timing_correlation
from .lftp_operation_settlement import (
    LftpCompletion, LftpOperation as _LftpOperation, LftpQueueResult as _LftpQueueResult,
    LftpSettlementActions, QueueStagingAuthority as _QueueStagingAuthority, drain_lftp_operations,
)
from .validate import ValidateProcess
from .bounded_render import DetachedRender, OrdinaryStopPeerProgress, _PositiveStatusRows
from .model_updater import (
    ModelUpdater, _ChildPlacementSource, _private_terminal_target, _private_terminal_emit, _private_status_join_incomplete,
)
from .active_progress_trace import CATEGORY as ACTIVE_PROGRESS_TRACE_CATEGORY
from .model_builder import ModelBuilder, QueueStagingLeaf
from .memory_monitor import ControllerMemoryMonitor
from .ownership_census import (
    OwnershipRoot, build_ownership_census, disabled_ownership_census,
    ownership_failure_kind, release_ownership_census_working_memory, snapshot_container,
    unavailable_ownership_census,
)
from common import (
    AppError, AppProcess, Args, Config, Constants, Context,
    Localization, MultiprocessingLogger, PathPair, PathPairManager, PathPairError,
)
from common.performance_diagnostics import (
    DURATION_CONTROLLER_AUXILIARY_REAP,
    DURATION_CONTROLLER_CLEANUP_COMMANDS,
    DURATION_CONTROLLER_CONFIGURATION,
    DURATION_CONTROLLER_DIAGNOSTICS,
    DURATION_CONTROLLER_PROCESS,
    DURATION_CONTROLLER_PROCESS_COMMANDS,
    DURATION_CONTROLLER_PROPAGATE_EXCEPTIONS,
    DURATION_MODEL_UPDATE,
)
from common.exclude_patterns import ExactPathExclusion, parse_exclude_patterns, partition_transfer_exclusions
from common.breadcrumb_trace import opaque_trace_correlation
from common.lftp_status import MAX_LFTP_PGET_STATUS_BYTES, parse_lftp_pget_status_bytes
from common.status import TransferIssue
from model import ModelError, ModelFile, Model, IModelListener
from lftp import Lftp, LftpError, LftpJobStatus, LftpJobStatusParserError
from lftp.job_status_parser import LftpRunningRowProvenance
from transfer import RcloneTransferBackend, create_transfer_backend, RcloneTransferError
from .controller_persist import ControllerPersist
from .delete import DeleteLocalProcess, DeleteRemoteProcess
from system import SystemFile
from scan_fs import stream_root_fingerprint


_QUEUE_LIFECYCLE_TRACE_CATEGORY = "queue.lifecycle"
_QUEUE_LIFECYCLE_TRACE_SCHEMA = "queue.lifecycle.v1"
_QUEUE_EXECUTOR_INFO_SCHEMA = "queue.executor_info.v1"
_QUEUE_EXECUTOR_INFO_PHASES = frozenset({"submit", "worker_start", "worker_terminal"})
_QUEUE_EXECUTOR_INFO_OUTCOMES = frozenset({
    "accepted", "rejected", "started", "returned", "error", "cancelled",
})
_COMMAND_ADMISSION_TIMING_FIELDS = (
    "handler_entry_ns", "handler_resolved_ns", "admission_attempt_ns",
    "flow_id_lock_attempt_ns", "flow_id_lock_acquired_ns",
    "flow_lock_attempt_ns", "flow_lock_acquired_ns", "queue_put_start_ns", "queue_put_ns",
    "admission_complete_ns", "work_lock_attempt_ns", "work_lock_acquired_ns",
    "queue_get_ns", "model_resolved_ns", "previous_record_timing",
)
_QUEUE_LIFECYCLE_EVENTS = frozenset({
    "queue_admitted", "executor_start", "executor_return", "executor_error",
    "lftp_child", "status_membership", "root_default", "queue_retired",
    "controller_force_close", "operation_scheduled", "operation_retired",
})
_QUEUE_LIFECYCLE_PHASES = frozenset({
    "admission", "executor", "lftp", "status", "publication", "retirement",
    "teardown", "precheck", "drain", "send", "prompt", "connecting",
    "error_recovery", "unknown",
})
_QUEUE_LIFECYCLE_OUTCOMES = frozenset({
    "accepted", "entered", "returned", "success", "observed", "present", "absent",
    "ambiguous", "published", "retired", "scheduled", "error", "unknown",
})
_QUEUE_LIFECYCLE_ERROR_CLASSES = frozenset({
    "none", "eof", "exit", "signal", "timeout", "command_error",
    "parser_error", "terminal_backlog", "unhealthy_snapshot", "unknown",
})
_QUEUE_LIFECYCLE_JOB_TYPES = frozenset({"mirror", "pget", "get"})
_QUEUE_LIFECYCLE_COMMAND_KINDS = frozenset({"queue", "status", "unknown"})
_QUEUE_LIFECYCLE_COMMAND_OUTCOMES = frozenset({
    "success", "prompt_timeout", "eof", "error", "unknown",
})
_QUEUE_LIFECYCLE_ENUM_FIELDS = {
    "status_health": frozenset({"healthy", "unhealthy", "unknown"}),
    "membership": frozenset({"present", "absent", "ambiguous", "unknown"}),
    "status_parse": frozenset({"accepted_empty", "unknown"}),
    "status_result_shape": frozenset({
        "empty_or_prompt", "queue_done", "job_present", "ambiguous", "parse_error", "unknown",
    }),
    "status_recovery": frozenset({"none", "connection_grace", "unknown"}),
    "status_state": frozenset({"queued", "running", "none", "unknown"}),
    "membership_reason": frozenset({"filtered", "none", "unknown"}),
    "root_state": frozenset({"default", "unknown"}),
    "coverage": frozenset({"incomplete", "unknown"}),
    "publication_outcome": frozenset({"default_incomplete", "unknown"}),
    "read_buffer_source": frozenset({"public_buffer", "private_buffer", "unavailable"}),
    "duration_bucket": frozenset({"0-4", "5-19", "20-99", "100-499", "500-1999", "2000+", "unknown"}),
    "read_buffer_byte_length_bucket": frozenset({
        "0", "1-64", "65-1024", "1025-16384", "16385-65536", "65537+", "unknown",
    }),
    "status_count_bucket": frozenset({"0", "1", "2+", "unknown"}),
    "command_kind": _QUEUE_LIFECYCLE_COMMAND_KINDS,
    "command_outcome": _QUEUE_LIFECYCLE_COMMAND_OUTCOMES,
    "reaped": frozenset({"signal", "exit", "alive", "not_alive", "unknown"}),
    # Future state is the only terminal fact not already expressed by the
    # existing Queue lifecycle event names.  It retains no Future object.
    "future_state": frozenset({"finalized", "pending", "unknown"}),
}
_QUEUE_LIFECYCLE_BOOL_FIELDS = frozenset({
    "fresh", "healthy", "process_alive_before", "process_alive_after", "process_alive",
    "pre_send_drain_queue_done", "pre_send_drain_job_or_progress", "pre_send_drain_prompt_or_echo",
})
_QUEUE_LIFECYCLE_BOUNDARIES = {
    "queue_admitted": "queue_admission",
    "executor_start": "executor",
    "executor_return": "executor",
    "executor_error": "executor",
    "operation_scheduled": "executor",
    "operation_retired": "retirement",
    "lftp_child": "lftp_command",
    "status_membership": "status_membership",
    "root_default": "root_publication",
    "queue_retired": "queue_retirement",
    "controller_force_close": "teardown",
}


_AUTHORITY_HANDOFF_TRACE_CATEGORY = "queue.authority"
_AUTHORITY_HANDOFF_MAX_INTENTS = 16
_AUTHORITY_HANDOFF_INTAKE_DISPOSITIONS = frozenset({
    "aggregate_incomplete", "failed_ignored", "failed_recorded", "failed_scope_empty", "unknown_ignored",
    "invalid_result", "out_of_scope", "pair_token_invalid", "pair_unknown",
    "token_not_fresh", "token_recorded", "unknown_recorded",
})


def _queue_lifecycle_project(event: object, fields: object) -> Optional[dict[str, object]]:
    """Project Queue lifecycle evidence before it reaches the breadcrumb sink."""
    if not isinstance(event, str) or event not in _QUEUE_LIFECYCLE_EVENTS:
        return None
    source_fields = fields if isinstance(fields, dict) else {}
    phase = {
        "queue_admitted": "admission",
        "executor_start": "executor",
        "executor_return": "executor",
        "executor_error": "executor",
        "operation_scheduled": "executor",
        "operation_retired": "retirement",
        "lftp_child": source_fields.get("phase"),
        "status_membership": "status",
        "root_default": "publication",
        "queue_retired": "retirement",
        "controller_force_close": "teardown",
    }.get(event)
    if type(phase) is not str or phase not in _QUEUE_LIFECYCLE_PHASES:
        phase = "unknown"
    command_outcome = source_fields.get("command_outcome")
    safe_command_outcome = command_outcome if (
        type(command_outcome) is str and command_outcome in _QUEUE_LIFECYCLE_COMMAND_OUTCOMES
    ) else "unknown"
    classification = source_fields.get("classification")
    if classification is None:
        error_class = "none"
    elif type(classification) is str and classification in _QUEUE_LIFECYCLE_ERROR_CLASSES:
        error_class = classification
    else:
        error_class = "unknown"
    if error_class == "none" and safe_command_outcome in {"prompt_timeout", "eof", "error"}:
        error_class = {
            "prompt_timeout": "timeout", "eof": "eof", "error": "command_error",
        }[safe_command_outcome]
    if error_class not in _QUEUE_LIFECYCLE_ERROR_CLASSES:
        error_class = "unknown"
    outcome = {
        "queue_admitted": "accepted",
        "executor_start": "entered",
        "executor_return": "returned",
        "executor_error": "error",
        "operation_scheduled": "scheduled",
        "operation_retired": "retired",
        "lftp_child": (
            safe_command_outcome if type(command_outcome) is str else "observed"
        ),
        "status_membership": (
            source_fields.get("membership")
            if type(source_fields.get("membership")) is str and
            source_fields.get("membership") in _QUEUE_LIFECYCLE_ENUM_FIELDS["membership"]
            else "unknown"
        ),
        "root_default": "published",
        "queue_retired": "retired",
        "controller_force_close": "error",
    }.get(event)
    if outcome not in _QUEUE_LIFECYCLE_OUTCOMES:
        outcome = "unknown"
    if event == "lftp_child" and outcome in {"prompt_timeout", "eof", "error"}:
        outcome = "error"
    if event == "status_membership" and outcome not in {"present", "absent", "ambiguous"}:
        outcome = "unknown"
    projected: dict[str, object] = {
        "schema": _QUEUE_LIFECYCLE_TRACE_SCHEMA,
        "event": event,
        "source": "lftp" if event == "lftp_child" else "controller",
        "phase": phase,
        "outcome": outcome,
        "error_class": error_class,
        "boundary": _QUEUE_LIFECYCLE_BOUNDARIES[event],
    }
    for key, allowed in _QUEUE_LIFECYCLE_ENUM_FIELDS.items():
        value = source_fields.get(key)
        if isinstance(value, str) and value in allowed:
            projected[key] = value
    for key in _QUEUE_LIFECYCLE_BOOL_FIELDS:
        value = source_fields.get(key)
        if type(value) is bool:
            projected[key] = value
    if event == "status_membership":
        job_type = source_fields.get("job_type")
        if type(job_type) is str and job_type in _QUEUE_LIFECYCLE_JOB_TYPES:
            projected["job_type"] = job_type
        for key, prefix in (
            ("job_correlation", "lftp-job:"),
            ("poll_correlation", "lftp-poll:"),
        ):
            value = source_fields.get(key)
            if type(value) is str and re.fullmatch(re.escape(prefix) + r"[0-9a-f]{16}", value):
                projected[key] = value
    return projected

ActiveScannerRuntime = ActiveScanner | MultiPathActiveScanner
LocalScannerRuntime = LocalScanner | MultiPathLocalScanner
RemoteScannerRuntime = RemoteScanner | MultiPathRemoteScanner


def _breadcrumb_effectively_enabled(trace: object, category: str, level: str = "info") -> bool:
    """Check the cheap breadcrumb gate before constructing trace evidence."""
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
    # Keep compatibility with the small record-only fakes used by callers.
    return True


_MODEL_PAGE_SNAPSHOT_TRACE_CATEGORY = "model_page_snapshot"
_MODEL_PAGE_SNAPSHOT_TRACE_LEVEL = "debug"
_MODEL_PAGE_SNAPSHOT_MAX_DURATION_MS = 2_147_483_647
_MODEL_PAGE_SNAPSHOT_OUTCOMES = frozenset({"success", "error"})
_MODEL_PAGE_SNAPSHOT_ERROR_CLASSES = frozenset({
    "cancelled", "model_error", "runtime_error", "unknown",
})


def _model_page_snapshot_trace_enabled(controller: object) -> bool:
    """Require an explicit opt-in for the per-page snapshot diagnostic."""
    context = getattr(controller, "_Controller__context", None)
    trace = getattr(context, "breadcrumb_trace", None)
    if not _breadcrumb_effectively_enabled(
            trace, _MODEL_PAGE_SNAPSHOT_TRACE_CATEGORY, _MODEL_PAGE_SNAPSHOT_TRACE_LEVEL):
        return False
    explicitly_configured = getattr(trace, "is_explicitly_configured", None)
    if not callable(explicitly_configured):
        return False
    try:
        return explicitly_configured(_MODEL_PAGE_SNAPSHOT_TRACE_CATEGORY) is True
    except Exception:
        return False


def _model_page_snapshot_error_class(error: BaseException) -> str:
    """Project page failures to a fixed, privacy-safe diagnostic enum."""
    if isinstance(error, (KeyboardInterrupt, SystemExit)):
        return "cancelled"
    if isinstance(error, ModelError):
        return "model_error"
    if isinstance(error, RuntimeError):
        return "runtime_error"
    return "unknown"


def _model_page_snapshot_duration_ms(started_ns: Optional[int], ended_ns: Optional[int]) -> Optional[int]:
    if type(started_ns) is not int or type(ended_ns) is not int:
        return None
    return min(
        _MODEL_PAGE_SNAPSHOT_MAX_DURATION_MS,
        max(0, (ended_ns - started_ns) // 1_000_000),
    )


def _record_model_page_snapshot(
        controller: object,
        scope_id: object,
        scope_version: object,
        global_version: object,
        lock_wait_ms: Optional[int],
        lock_hold_ms: Optional[int],
        snapshot_elapsed_ms: Optional[int],
        outcome: str,
        error_class: str,
) -> None:
    """Emit one fixed-schema page snapshot record after model-lock release."""
    context = getattr(controller, "_Controller__context", None)
    trace = getattr(context, "breadcrumb_trace", None)
    try:
        details: dict[str, object] = {
            "scope_version": scope_version
            if type(scope_version) is int and 0 <= scope_version <= _MODEL_PAGE_SNAPSHOT_MAX_DURATION_MS
            else None,
            "global_version": global_version
            if type(global_version) is int and 0 <= global_version <= _MODEL_PAGE_SNAPSHOT_MAX_DURATION_MS
            else None,
            "lock_wait_ms": lock_wait_ms,
            "lock_hold_ms": lock_hold_ms,
            "snapshot_elapsed_ms": snapshot_elapsed_ms,
            "outcome": outcome if outcome in _MODEL_PAGE_SNAPSHOT_OUTCOMES else "error",
        }
        if details["outcome"] == "error":
            details["error_class"] = error_class if error_class in _MODEL_PAGE_SNAPSHOT_ERROR_CLASSES else "unknown"
        trace.record(
            "controller", "model_page_snapshot", details,
            stage="model_page_snapshot", event_type="diagnostic",
            corr_id=opaque_trace_correlation(scope_id), trace_scope="flow",
            category=_MODEL_PAGE_SNAPSHOT_TRACE_CATEGORY,
            level=_MODEL_PAGE_SNAPSHOT_TRACE_LEVEL,
        )
    except Exception:
        # Diagnostics must never affect page delivery or its production error.
        return


def _authority_handoff_trace_enabled(controller: object) -> bool:
    context = getattr(controller, "_Controller__context", None)
    return _breadcrumb_effectively_enabled(
        getattr(context, "breadcrumb_trace", None),
        _AUTHORITY_HANDOFF_TRACE_CATEGORY,
        "info",
    )


_SCAN_AUTHORITY_DIAGNOSTIC_ONLY_KEYS = frozenset({
    "publication_id",
    "model_version",
    "local_scan_generation",
    "remote_scan_generation",
})

_SCAN_AUTHORITY_STREAM_PROJECTION_KEY = "_scan_authority_projection"
_SCAN_AUTHORITY_STREAM_MAX_COUNTER = 2_147_483_647
_SCAN_AUTHORITY_STREAM_OUTCOMES = frozenset({
    "adopt", "publish", "reject", "no_op",
})
_SCAN_AUTHORITY_STREAM_REASONS = frozenset({
    "no_scan_event",
    "pair_delta_adopted",
    "source_buckets_adopted",
    "source_buckets_adopted_after_pair_fallback",
    "published_after_active_delta_rejection",
    "published_after_pair_fallback",
    "published",
    "active_delta_rejected",
    "pair_delta_fallback",
    "joint_not_final",
    "comparison_proven_noop",
    "unknown_overlay_retained",
    "no_change",
})

_SCOPED_MODEL_STREAM_TIMING_PHASES = frozenset({
    "handler_entry", "priority", "page_listener_snapshot", "initial_sse_preparation",
    "generator_finally",
})
_SCOPED_MODEL_STREAM_TIMING_OUTCOMES = frozenset({
    "started", "completed", "error", "cancelled", "unavailable",
})
_SCOPED_MODEL_STREAM_TIMING_DURATION_MAX_MS = 2_147_483_647
_SCOPED_MODEL_STREAM_TIMING_CORRELATION = "opaque_scope_time_version"


def _scoped_model_stream_duration_bucket(duration_ms: object) -> str:
    if type(duration_ms) is not int or duration_ms < 0:
        return "unknown"
    if duration_ms < 5:
        return "0-4"
    if duration_ms < 20:
        return "5-19"
    if duration_ms < 100:
        return "20-99"
    if duration_ms < 500:
        return "100-499"
    if duration_ms < 2000:
        return "500-1999"
    return "2000+"


def _bounded_scan_authority_stream_projection(snapshot: object) -> dict[str, object]:
    """Return the bounded, identity-free scan authority stream projection."""
    source = snapshot if isinstance(snapshot, dict) else {}

    def bounded_counter(value: object) -> Optional[int]:
        return value if type(value) is int and 0 <= value <= _SCAN_AUTHORITY_STREAM_MAX_COUNTER else None

    def bounded_enum(value: object, allowed: frozenset[str]) -> str:
        return value if type(value) is str and value in allowed else "unknown"

    return {
        "publication_id": bounded_counter(source.get("publication_id")),
        "model_version": bounded_counter(source.get("model_version")),
        "local_scan_generation": bounded_counter(source.get("local_scan_generation")),
        "remote_scan_generation": bounded_counter(source.get("remote_scan_generation")),
        "outcome": bounded_enum(source.get("outcome"), _SCAN_AUTHORITY_STREAM_OUTCOMES),
        "reason": bounded_enum(source.get("reason"), _SCAN_AUTHORITY_STREAM_REASONS),
    }


def _scan_authority_semantic_snapshot(snapshot: object) -> dict[str, object]:
    """Exclude per-publication diagnostic identity from semantic comparisons."""
    if not isinstance(snapshot, dict):
        return {}
    return {
        key: value for key, value in snapshot.items()
        if key not in _SCAN_AUTHORITY_DIAGNOSTIC_ONLY_KEYS
    }


def _fractional_queue_trace_enabled(controller: object) -> bool:
    """Read the optional Queue trace hook without requiring a full Controller."""
    checker = getattr(controller, "_Controller__fractional_queue_trace_is_enabled", None)
    if not callable(checker):
        return False
    try:
        return bool(checker())
    except Exception:
        return False


def _record_fractional_queue_trace(
        controller: object, file_id: str, event: str,
        details: dict[str, object] | Callable[[], dict[str, object]],
        flow_id: Optional[str] = None,
) -> None:
    """Route optional Queue trace evidence through a callable compatibility hook."""
    recorder = getattr(controller, "_Controller__record_fractional_queue_trace", None)
    if not callable(recorder):
        return
    try:
        recorder(file_id, event, details, flow_id=flow_id)
    except Exception:
        logger = getattr(controller, "logger", None)
        if logger is not None:
            try:
                logger.debug("Ignoring fractional-mtime Queue breadcrumb failure", exc_info=True)
            except Exception:
                pass


def _fractional_queue_flow_id(
        controller: object, file_id: str, operation_sequence: object,
) -> Optional[str]:
    """Read the optional Queue flow hook without requiring a full Controller."""
    factory = getattr(controller, "_Controller__fractional_queue_flow_id", None)
    if not callable(factory):
        return None
    try:
        result = factory(file_id, operation_sequence)
    except Exception:
        return None
    return result if isinstance(result, str) else None


def _incoming_recovery_debug_enabled(controller: object) -> bool:
    """Read the exact debug gate without requiring a full Controller core."""
    checker = getattr(controller, "_incoming_recovery_debug_enabled", None)
    if not callable(checker):
        return False
    try:
        return checker() is True
    except Exception:
        return False


def _final_move_errno_class(error: Optional[BaseException]) -> str:
    """Normalize publication failures without retaining platform text."""
    if error is None:
        return "none"
    error_number = getattr(error, "errno", None)
    classes = {
        errno.ENOENT: "enoent",
        errno.EEXIST: "eexist",
        errno.EACCES: "permission",
        errno.EPERM: "permission",
        errno.ENOSPC: "enospc",
        errno.EXDEV: "exdev",
        errno.EINVAL: "einval",
        errno.ENOSYS: "enosys",
        errno.EIO: "eio",
        errno.EAGAIN: "eagain",
        errno.ELOOP: "eloop",
        errno.EISDIR: "eisdir",
        errno.ENOTEMPTY: "enotempty",
    }
    ecanceled = getattr(errno, "ECANCELED", None)
    if ecanceled is not None:
        classes[ecanceled] = "ecanceled"
    eopnotsupp = getattr(errno, "EOPNOTSUPP", None)
    if eopnotsupp is not None:
        classes[eopnotsupp] = "enotsup"
    classes[errno.ENOTSUP] = "enotsup"
    return classes.get(error_number, "unknown")


class _MoveMutationOutcome(Enum):
    """Physical-move evidence used only until its local scan fence is finished."""

    NO_MUTATION = "no_mutation"
    MUTATED = "mutated"
    UNCERTAIN = "uncertain"


class _MovePublicationDeferred(Exception):
    """A fresh lifecycle or command gate rejected publication before commit."""


_FINAL_MOVE_REMOVE_SOURCE_METRICS = (
    "outer_source_recheck_ns",
    "source_identity_check_ns",
    "claim_rename_ns",
    "claim_parent_sync_ns",
    "claimed_identity_tree_validation_ns",
    "claim_delete_ns",
    "claim_final_sync_ns",
    "caller_parent_sync_ns",
)


class _MoveMutationTracker:
    """Fail closed: only an observed no-mutation path may cancel a fence."""

    def __init__(self, file_id: Optional[str] = None, breadcrumb_trace: object = None) -> None:
        self.outcome = _MoveMutationOutcome.NO_MUTATION
        self.file_id = file_id
        self.breadcrumb_trace = breadcrumb_trace
        self.published_regular_stat: Optional[os.stat_result] = None
        self.published_directory: Optional[tuple[str, os.stat_result, TreeManifest]] = None

    def capture_regular_destination(self, path: str, expected: object) -> None:
        """Retain optional metadata only for the exact verified final identity."""
        try:
            value = os.lstat(path)
            identity = (value.st_dev, value.st_ino, value.st_mode)
            if isinstance(expected, os.stat_result):
                expected_identity = (expected.st_dev, expected.st_ino, expected.st_mode)
                same_content_metadata = (value.st_size, value.st_mtime_ns) == (expected.st_size, expected.st_mtime_ns)
            else:
                expected_identity = tuple(expected)
                same_content_metadata = True
            if stat.S_ISREG(value.st_mode) and not getattr(value, "st_file_attributes", 0) & \
                    getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0) and identity == expected_identity and same_content_metadata:
                self.published_regular_stat = value
        except Exception:
            pass

    def mutated(self) -> None:
        if self.outcome == _MoveMutationOutcome.NO_MUTATION:
            self.outcome = _MoveMutationOutcome.MUTATED

    def uncertain(self) -> None:
        if self.outcome == _MoveMutationOutcome.NO_MUTATION:
            self.outcome = _MoveMutationOutcome.UNCERTAIN

    @staticmethod
    @contextmanager
    def retirement_phase(facts: Optional[dict[str, object]], phase: str,
                         claimed_path: Optional[str] = None):
        """Observe failures independently of optional clocks, without changing them."""
        try:
            yield
        except BaseException as error:
            if facts is not None:
                try:
                    facts["retirement_failure_phase"] = phase
                    if phase == "claim_delete" and isinstance(error, OSError) and error.errno == errno.ENOTEMPTY:
                        facts["retirement_residue"] = {
                            "retirement_residue_unknown": True,
                            "retirement_residue_truncated": False,
                            "retirement_fuse_hidden_present": None,
                        }
                        facts["retirement_residue"] = _MoveMutationTracker.retirement_residue(claimed_path)
                except Exception:
                    # Even unavailable diagnostic I/O must preserve the original failure.
                    pass
            raise

    @staticmethod
    def retirement_residue(path: Optional[str]) -> dict[str, object]:
        """Bounded changing-residue observation; never a deletion or identity oracle.

        Descriptor-relative opens prohibit following a replaced child symlink.
        No names, paths, sizes or contents leave this census. Unsupported hosts
        and raced/unreadable entries explicitly leave coverage unknown.
        """
        facts: dict[str, object] = {
            "retirement_residue_entries": 0, "retirement_residue_directories": 0,
            "retirement_residue_files": 0, "retirement_residue_symlinks": 0,
            "retirement_residue_other": 0, "retirement_residue_unknown": True,
            "retirement_residue_truncated": False, "retirement_fuse_hidden_present": None,
        }
        if path is None or not hasattr(os, "O_NOFOLLOW") or not hasattr(os, "O_DIRECTORY") or \
                os.open not in os.supports_dir_fd or os.scandir not in os.supports_fd:
            return facts
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_DIRECTORY
        unknown = False
        hidden = False

        def visit(fd: int, depth: int) -> None:
            nonlocal unknown, hidden
            with os.scandir(fd) as entries:
                for entry in entries:
                    if facts["retirement_residue_entries"] >= 32:
                        facts["retirement_residue_truncated"] = True
                        return
                    facts["retirement_residue_entries"] += 1
                    hidden = hidden or entry.name.startswith(".fuse_hidden")
                    try:
                        mode = entry.stat(follow_symlinks=False).st_mode
                        kind = ("directories" if stat.S_ISDIR(mode) else "files" if stat.S_ISREG(mode)
                                else "symlinks" if stat.S_ISLNK(mode) else "other")
                        facts["retirement_residue_" + kind] += 1
                        if kind == "directories":
                            if depth >= 4:
                                facts["retirement_residue_truncated"] = True
                            else:
                                child = os.open(entry.name, flags, dir_fd=fd)
                                try:
                                    visit(child, depth + 1)
                                finally:
                                    os.close(child)
                    except (OSError, ValueError):
                        unknown = True
        try:
            root_fd = os.open(path, flags)
            try:
                visit(root_fd, 1)
            finally:
                os.close(root_fd)
        except (OSError, ValueError):
            unknown = True
        facts["retirement_residue_unknown"] = unknown
        facts["retirement_fuse_hidden_present"] = (
            True if hidden else None if unknown or facts["retirement_residue_truncated"] else False
        )
        return facts

    def publication_diagnostics_enabled(self) -> bool:
        """Check the publication gate before optional copy timing work."""
        breadcrumb_trace = self.breadcrumb_trace
        if breadcrumb_trace is None or not isinstance(self.file_id, str):
            return False
        try:
            return _breadcrumb_effectively_enabled(
                breadcrumb_trace, "final_move.publication", "info",
            ) is True
        except Exception:
            return False

    @staticmethod
    def start_publication_phase(enabled: bool) -> Optional[int]:
        """Read a clock only for explicitly enabled publication diagnostics."""
        if not enabled:
            return None
        try:
            value = time.perf_counter_ns()
            return value if type(value) is int and 0 <= value <= 9_223_372_036_854_775_807 else None
        except Exception:
            return None

    @staticmethod
    def finish_publication_phase(
            metrics: Optional[dict[str, Optional[int]]], key: str, started_ns: Optional[int]) -> None:
        """Store only a bounded duration; timer failures never affect publication."""
        if metrics is None or started_ns is None or key not in _FINAL_MOVE_REMOVE_SOURCE_METRICS:
            return
        try:
            finished_ns = time.perf_counter_ns()
            if type(finished_ns) is not int or not 0 <= finished_ns <= 9_223_372_036_854_775_807:
                return
            duration_ns = finished_ns - started_ns
            if 0 <= duration_ns <= 9_223_372_036_854_775_807:
                metrics[key] = duration_ns
        except Exception:
            return

    def record_publication(
            self,
            phase: str,
            operation: str,
            side: str,
            error: Optional[BaseException] = None,
            source_path: Optional[str] = None,
            temporary_path: Optional[str] = None,
            destination_parent_path: Optional[str] = None,
            destination_path: Optional[str] = None,
            temporary_created: Optional[bool] = None,
            residue_path: Optional[str] = None,
            copy_metrics: Optional[dict[str, int]] = None,
            publication_metrics: Optional[dict[str, Optional[int]]] = None,
            retirement_diagnostics: Optional[dict[str, object]] = None,
            rename_diagnostics: Optional[dict[str, object]] = None,
    ) -> None:
        """Emit fixed-schema, identity-free final publication evidence."""
        breadcrumb_trace = self.breadcrumb_trace
        if breadcrumb_trace is None or not isinstance(self.file_id, str):
            return
        try:
            if not _breadcrumb_effectively_enabled(breadcrumb_trace, "final_move.publication", "info"):
                return

            def probe(path: Optional[str]) -> Optional[bool]:
                if path is None:
                    return None
                try:
                    return bool(os.path.lexists(path))
                except (OSError, ValueError, TypeError):
                    return None

            details: dict[str, object] = {
                "phase": phase,
                "operation": operation,
                "side": side,
                "errno_class": _final_move_errno_class(error),
                "mutation_state": self.outcome.value,
            }
            known_bools = {
                "temporary_created": temporary_created,
                "residue_present": probe(residue_path if residue_path is not None else temporary_path),
                "source_exists": probe(source_path),
                "destination_parent_exists": probe(destination_parent_path),
                "destination_exists": probe(destination_path),
            }
            details.update({key: value for key, value in known_bools.items() if type(value) is bool})
            if phase == "rename_attempt" and rename_diagnostics is not None:
                details.update(rename_diagnostics)
            if phase == "remove_source" and retirement_diagnostics is not None:
                details.update(retirement_diagnostics)
            if phase == "copy_complete" and isinstance(copy_metrics, dict):
                for key in ("copy_bytes_ns", "temporary_fsync_ns", "metadata_copy_ns"):
                    value = copy_metrics.get(key)
                    if type(value) is int and 0 <= value <= 9_223_372_036_854_775_807:
                        details[key] = value
            if phase == "remove_source" and isinstance(publication_metrics, dict):
                for key in _FINAL_MOVE_REMOVE_SOURCE_METRICS:
                    value = publication_metrics.get(key)
                    details[key] = (
                        value if type(value) is int and 0 <= value <= 9_223_372_036_854_775_807
                        else None
                    )
            breadcrumb_trace.record(
                "controller",
                "final_move_publication",
                details,
                category="final_move.publication",
                stage="final_move_publication",
                level="info",
                event_type="diagnostic",
                corr_id=opaque_trace_correlation(self.file_id),
                trace_scope="flow",
            )
        except Exception:
            # Diagnostic evidence must never affect finalization or source safety.
            return


# A single-path configuration still has no persisted path-pair id.  The web
# model API exposes it through this explicit synthetic scope without changing
# command/file identities (which remain the legacy unscoped file ids).
MODEL_LEGACY_SCOPE_ID = "__legacy__"

# Primitive root metadata used to resolve web commands without copying model
# trees.  The tuple is (file_id, name, path_pair_id); callers must treat the
# returned collection and values as immutable.
ModelFileCommandIdentity = tuple[str, str, Optional[str]]


class _PathPairTransferBackend(Protocol):
    def set_path_pairs(self, path_pairs: list[PathPair]) -> None: ...


def _child_census_inventory(statuses: object, roots: dict) -> Optional[dict]:
    """Index a complete raw census; unknown path ownership is not absence."""
    if not isinstance(statuses, list) or not isinstance(roots, dict):
        return None
    inventory: dict[tuple[Optional[str], str], list] = {}
    for status in statuses:
        if not isinstance(status, LftpJobStatus) or type(status.id) is not int or status.id < 0 or \
                status.type not in (LftpJobStatus.Type.GET, LftpJobStatus.Type.PGET, LftpJobStatus.Type.MIRROR) or \
                status.state not in (LftpJobStatus.State.RUNNING, LftpJobStatus.State.QUEUED):
            return None
        remote, local = status.remote_path, status.local_path
        if not isinstance(remote, str) or not posixpath.isabs(remote) or \
                not isinstance(local, str) or not posixpath.isabs(local):
            return None
        remote, local = posixpath.normpath(remote), posixpath.normpath(local)
        try:
            owners = [key for key, (rr, _) in roots.items()
                      if posixpath.commonpath((remote, rr)) == rr]
            if len(owners) != 1 or owners[0] != status.path_pair_id:
                return None
            rr, sr = roots[owners[0]]
            local_owners = [key for key, (_, staging) in roots.items()
                            if posixpath.commonpath((local, staging)) == staging]
            if local_owners != owners or posixpath.commonpath((local, sr)) != sr:
                return None
            relative = posixpath.relpath(remote, rr)
        except (TypeError, ValueError):
            return None
        if status.file_id != ModelFile.build_file_id(relative, owners[0]):
            return None
        inventory.setdefault((owners[0], relative), []).append(status)
    return inventory


def _child_census_matches_from_inventory(inventory: dict, child: str, pair_id: Optional[str]) -> list:
    matches = list(inventory.get((pair_id, child), ()))
    parts = child.split("/")
    for index in range(1, len(parts)):
        matches.extend(status for status in inventory.get((pair_id, "/".join(parts[:index])), ())
                       if status.type == LftpJobStatus.Type.MIRROR)
    return matches


def _child_census_matches(statuses: object, roots: dict, child: str, pair_id: Optional[str]) -> Optional[list]:
    if pair_id not in roots:
        return None
    inventory = _child_census_inventory(statuses, roots)
    return None if inventory is None else _child_census_matches_from_inventory(inventory, child, pair_id)


class _ChildPublicationBoundary:
    """Fence a child publish against controls admitted while private copy runs."""

    def __init__(self, controller: object, root: str, child: str, pair_id: Optional[str],
                 stopped_parent_authorized: Optional[Callable[[], bool]] = None,
                 expected_child_stop: bool = False, *,
                 copy_preparation: Optional[MoveCopyAttempt] = None,
                 copy_paths: Optional[tuple[str, str]] = None,
                 copy_parents: Optional[tuple[int, int]] = None,
                 defer_completed_scan: Optional[Callable[[], bool]] = None,
                 expected_stage_source: Optional[_ChildPlacementSource] = None,
                 batch_authority_current: Optional[Callable[[], bool]] = None,
                 command_scope: Optional[Callable[[str], bool]] = None) -> None:
        self._controller = controller
        self._root = root
        self._child = child
        self._pair_id = pair_id
        self._stopped_parent_authorized = stopped_parent_authorized
        self._expected_child_stop = expected_child_stop
        self.requires_atomic_publication = stopped_parent_authorized is not None
        self._refresh_generation = getattr(controller, "_Controller__path_pair_refresh_generation", None)
        epochs = getattr(controller, "_Controller__transfer_lifecycle_epochs", {})
        self._epochs = tuple(epochs.get(ModelFile.build_file_id(path, pair_id), 0) for path in (root, child))
        if expected_stage_source is not None:
            self._refresh_generation = expected_stage_source.refresh_generation
            self._epochs = expected_stage_source.lifecycle_epochs
        self._file_id = ModelFile.build_file_id(child, pair_id)
        self._copy = copy_preparation
        self._copy_paths = copy_paths
        self._copy_parents = copy_parents
        self._copy_key = (self._file_id, self._refresh_generation, self._epochs, self._copy_paths)
        self._prepared_source_current: Optional[Callable[[], bool]] = None
        self._defer_completed_scan = defer_completed_scan
        self._batch_authority_current = batch_authority_current
        self._command_scope = command_scope

    def defer_completed_scan(self) -> bool:
        return self._defer_completed_scan is not None and self._defer_completed_scan()

    def copy_private(self, operation: Callable[[], object]) -> object:
        return operation()

    def cleanup_private(self, operation: Callable[[], object]) -> object:
        return operation()

    def private_copy_root(self, source: str, dest: str, source_kind: int) -> Optional[str]:
        if self._copy is None or self._copy_paths is None or not stat.S_ISREG(source_kind):
            return None
        # The synchronous call still owns the no-follow parent descriptors.
        # The worker must receive a stable scratch pathname, never a parent
        # descriptor path that expires when this attempt returns.
        expected_source, expected_dest = self._copy_paths
        if (os.path.realpath(source) != expected_source or os.path.realpath(dest) != expected_dest):
            return None
        return os.path.dirname(expected_dest)

    def owns_prepared_copy(self, source: str, dest: str) -> bool:
        return self._copy is not None and self._copy.owns(self._copy_key)

    def prepare_copy(self, source: str, dest: str, parent: str, snapshot: bytes,
                     source_stat: os.stat_result, destination_parent: os.stat_result,
                     copy_file: Callable[[str, str], str], source_is_current: Callable[[], bool]) -> Optional[PreparedMoveCopy]:
        assert self._copy is not None
        # Lend both anchored parents to the worker. Validate the leaf again
        # with fresh anchors before publishing a completed preparation.
        current: Callable[[], bool] = self._scope_epoch_current
        if self._copy_parents is None:
            # A root has stable configured paths, so the worker can also
            # verify the admitted tree after copying from its descriptor.
            current = lambda: self._scope_epoch_current() and source_is_current()
        return self._copy.prepare(
            self._copy_key, source, parent, snapshot, source_stat, destination_parent,
            copy_file, current, child_parents=self._copy_parents,
        )

    def _scope_epoch_current(self) -> bool:
        controller = self._controller
        epochs = getattr(controller, "_Controller__transfer_lifecycle_epochs", {})
        current = tuple(epochs.get(ModelFile.build_file_id(path, self._pair_id), 0)
                        for path in (self._root, self._child))
        return (getattr(controller, "_Controller__path_pair_refresh_generation", None) == self._refresh_generation
                and not getattr(controller, "_Controller__path_pair_refresh_requested", False)
                and current == self._epochs)

    def active_scratch_directory(self) -> Optional[str]:
        return self._copy.scratch_directory() if self._copy is not None else None

    def bind_prepared_source(self, is_current: Callable[[], bool]) -> None:
        self._prepared_source_current = is_current

    def verify_prepared_copy(self) -> bool:
        return self._copy is not None and self._copy.verify_ready()

    def finish_prepared_copy(self) -> None:
        if self._copy is not None:
            self._copy.discard()

    def _overlaps(self, command: object) -> bool:
        action = getattr(getattr(command, "action", None), "name", None)
        if action not in {"STOP", "DELETE_LOCAL", "DELETE_REMOTE", "QUEUE"} and \
                (self._command_scope is None or action not in {"EXTRACT", "VALIDATE"}):
            return False
        for value in (getattr(command, "filename", None), getattr(command, "delete_identity", None)):
            if not isinstance(value, str):
                continue
            try:
                identity = json.loads(value)
            except (TypeError, ValueError):
                identity = None
            if isinstance(identity, list) and len(identity) == 2:
                if identity[0] != self._pair_id or not isinstance(identity[1], str):
                    continue
                value = identity[1]
            if self._command_scope is not None:
                if self._command_scope(value):
                    return True
            elif value in (self._root, self._child) or self._child.startswith(value.rstrip("/") + "/"):
                return True
        return False

    def publish_no_replace(self, operation: Callable[[], object]) -> bool:
        return self.run_if_scope_current(operation)

    def run_if_scope_current(self, operation: Optional[Callable[[], object]] = None) -> bool:
        controller = self._controller
        refresh = getattr(controller, "_Controller__path_pair_refresh_lock", None)
        flow = getattr(controller, "_Controller__command_flow_lock", None)
        queue = getattr(controller, "_Controller__command_queue", None)
        stopped = getattr(controller, "_Controller__is_explicitly_stopped", None)
        if refresh is None or flow is None or queue is None or not callable(stopped):
            return False
        with refresh:
            with flow:
                with queue.mutex:
                    active = getattr(controller, "_Controller__active_command_processes", ())
                    deferred = getattr(controller, "_Controller__deferred_delete_command_refs", ())
                    if (not self._scope_epoch_current()
                            or (self._batch_authority_current is not None and not self._batch_authority_current())
                            or (stopped(self._root, self._pair_id) and
                                (self._stopped_parent_authorized is None or not self._stopped_parent_authorized()))
                            or stopped(self._child, self._pair_id) != self._expected_child_stop
                            or any(self._overlaps(command) for command in queue.queue)
                            or any(self._overlaps(getattr(wrapper, "command", None)) for wrapper in active)
                            or any(self._overlaps(command) for command in deferred)
                            or (self._prepared_source_current is not None and not self._prepared_source_current())):
                        return False
                    if operation is not None:
                        operation()
                    return True


@dataclass
class _PendingFinalParentSync:
    future: Future[None]
    settle: Callable[[Future[None]], None]
    tracker: _MoveMutationTracker
    invalidation: tuple[str, int] | None = None


class _ManualRetryMove(_ChildPublicationBoundary):
    """Use the native publisher's private-copy path for one fully staged root."""

    def __init__(self, controller: "Controller", command: "Controller.Command", authority: RootProofAuthority,
                 attempt: MoveCopyAttempt, copy_paths: tuple[str, str],
                 overlaps: Callable[[str], bool]) -> None:
        self.command = command
        self.authority = authority
        self.waiting_for_copy = False
        self.copy_ready = False
        self.copy_started = False
        self.pending_final_sync: _PendingFinalParentSync | None = None
        self._copy_identity: Optional[tuple[object, ...]] = None
        target = authority.target
        name = target.name
        super().__init__(
            controller, name, name, target.pair_id, self._scope_epoch_current, target.explicitly_stopped,
            copy_preparation=attempt, copy_paths=copy_paths, command_scope=overlaps,
        )

    def _scope_epoch_current(self) -> bool:
        return not self.authority.invalidated.is_set() and super()._scope_epoch_current()

    def admission_is_current(self) -> bool:
        # This deadline bounds admission. An admitted native copy and its
        # custody transaction outlive the waiting HTTP request if necessary.
        return self.copy_started or time.monotonic() < self.command.retry_move_census_deadline

    def continuation_is_current(self) -> bool:
        return self._scope_epoch_current() and self.admission_is_current()

    def private_copy_root(self, source: str, dest: str, source_kind: int) -> Optional[str]:
        if self._copy is None or not self._copy.available() or not stat.S_ISDIR(source_kind):
            return None
        if (os.path.realpath(source), os.path.realpath(dest)) != self._copy_paths:
            return None
        return os.path.dirname(dest)

    def copy_lane_idle(self) -> bool:
        return self._copy is not None and self._copy.idle()

    def owns_copy(self) -> bool:
        return self._copy is not None and self._copy.owns(self._copy_key)

    def prepare_copy(self, source: str, dest: str, parent: str, snapshot: bytes,
                     source_stat: os.stat_result, destination_parent: os.stat_result,
                     copy_file: Callable[[str, str], str], source_is_current: Callable[[], bool]) -> Optional[PreparedMoveCopy]:
        if not self.admission_is_current():
            raise _MovePublicationDeferred()
        identity = (snapshot, source_stat.st_dev, source_stat.st_ino, destination_parent.st_dev, destination_parent.st_ino)
        if self._copy_identity is None:
            self._copy_identity = identity
        elif self._copy_identity != identity:
            raise _MovePublicationDeferred()
        result = super().prepare_copy(source, dest, parent, snapshot, source_stat, destination_parent,
                                      copy_file, source_is_current)
        self.copy_started |= result is not None or self.owns_copy()
        self.waiting_for_copy = result is None
        self.copy_ready = False
        return result

    def copy_private(self, operation: Callable[[], object]) -> object:
        # A stale or unavailable lane must not fall through to a synchronous
        # payload copy inside the manual command drain.
        raise _MovePublicationDeferred()

    def defer_final_parent_sync(
            self, destination: str, identity: os.stat_result, tracker: _MoveMutationTracker,
            sync: Callable[[int], None], settle: Callable[[Future[None]], None],
    ) -> bool:
        receipt = self.command.retry_root_result
        if self._copy is None or receipt is None or receipt[0] is not self.authority or receipt[1] is None:
            return False
        published = receipt[1].with_published_final(destination, identity)
        if published is None:
            return False
        future = self._copy.sync_published_parent(sync)
        if future is None:
            return False
        self.command.retry_root_result = (receipt[0], published)
        self.pending_final_sync = _PendingFinalParentSync(future, settle, tracker)
        # The private payload name has been consumed by the atomic rename.
        self._prepared_source_current = published.is_current
        self.waiting_for_copy = True
        return True

    def settle_final_parent_sync(self, source: str, destination: str) -> None:
        pending = self.pending_final_sync
        if (pending is None or self._copy_paths != (source, destination) or not pending.future.done() or
                not self.run_if_scope_current()):
            raise _MovePublicationDeferred()
        pending.settle(pending.future)

    def finish_prepared_copy(self) -> None:
        pending = self.pending_final_sync
        self.pending_final_sync = None
        super().finish_prepared_copy()
        if pending is not None and pending.invalidation is not None:
            # On cancellation Final may already exist, but Stage is still
            # recoverable. Fence scans that started before the rename.
            updater = getattr(self._controller, "_Controller__updater", None)
            finish = getattr(updater, "finish_final_move_local_root_invalidation", None)
            if callable(finish):
                root, token = pending.invalidation
                finish(root, self._pair_id, token, True)


class ControllerError(AppError):
    """
    Exception indicating a controller error
    """
    pass


class _ControllerProcessStageTimer:
    """Attribute one controller tick to fixed, sequential child stages."""

    def __init__(self, diagnostics: object | None) -> None:
        self.__diagnostics = diagnostics
        self.__metric: Optional[str] = None
        self.__started_at: object = None

    def switch(self, metric: str) -> None:
        self.finish()
        self.__metric = metric
        try:
            self.__started_at = self.__diagnostics.begin_duration(metric) \
                if self.__diagnostics is not None else None
        except Exception:
            self.__started_at = None

    def finish(self) -> None:
        diagnostics, metric, started_at = self.__diagnostics, self.__metric, self.__started_at
        self.__metric = None
        self.__started_at = None
        if diagnostics is None or metric is None or started_at is None:
            return
        try:
            diagnostics.finish_duration(metric, started_at)
        except Exception:
            pass


class ModelPageCursorError(ControllerError):
    """The client supplied an invalid page cursor for a scoped model page."""
    pass


class ModelPageBusyError(ControllerError):
    """The model page lock could not be acquired within the requested budget."""


class _ReverseModelSortKey:
    """heapq adapter that keeps the greatest selected key at heap[0]."""
    def __init__(self, key: tuple[object, ...]):
        self.key = key

    def __lt__(self, other: "_ReverseModelSortKey") -> bool:
        return self.key > other.key


@dataclass(frozen=True)
class DownloadStartLifecycleEntry:
    state: str
    path_pair_id: Optional[str]
    transitioned_at: datetime


@dataclass
class _PendingFinalFolderQueue:
    source: SystemFile
    fingerprint: Optional[str]
    refresh_generation: int
    acknowledged: bool = False
    child_placed: bool = False


@dataclass
class PendingQueueDispatch:
    accepted_at_monotonic: float
    name: str = ""
    path_pair_id: Optional[str] = None
    is_dir: bool = False
    operation_sequence: int = 0
    resume_source_identity: Optional[tuple[int, int]] = None
    # Volatile provenance for an explicit nested-leaf Queue under a stopped
    # parent. Submission alone does not grant publication authority.
    child_resume_parent: Optional[str] = None
    child_resume_parent_epoch: Optional[int] = None
    child_resume_source_identity: Optional[tuple[int, int]] = None
    child_resume_refresh_generation: Optional[int] = None
    child_resume_scan_tokens: Optional[tuple[tuple[str, int], tuple[str, int]]] = None
    child_resume_accepted_at: Optional[datetime] = None
    child_resume_phase: str = "admitted"
    child_resume_job: Optional[tuple[int, str]] = None
    child_resume_retired_at: Optional[datetime] = None
    guarded_child: Optional[_GuardedChildQueue] = None
    guarded_staging: Optional[_GuardedStagingQueue] = None
    # Diagnostic-only marker for the one historical status membership log in
    # this dispatch lifecycle. It never participates in Queue decisions.
    status_lifecycle_recorded: bool = field(default=False, compare=False)
    folder_resume_intent: Optional[tuple[str, str]] = None
    final_folder: Optional[_PendingFinalFolderQueue] = None


@dataclass(frozen=True)
class _GuardedChildQueue:
    command: Controller.Command
    file: ModelFile
    boundary: _ChildPublicationBoundary
    stopped_marked: bool
    new_lifecycle: bool


@dataclass(frozen=True)
class _GuardedStagingQueue:
    command: Controller.Command
    file: ModelFile
    stopped_marked: bool
    new_lifecycle: bool


@dataclass
class DeferredQueueIntent:
    """Controller-owned Queue intent while scan or collision work settles."""

    command: "Controller.Command"
    file_id: str
    path_pair_id: Optional[str]
    phase: str = "collision"
    rescan_requested: bool = False
    # Per-side scanner session/generation baselines captured after collision
    # cleanup.  Readiness requires later authoritative ScannerResult tokens,
    # not merely a later process generation or standing reconciliation sets.
    rescan_generations: Optional[
        tuple[tuple[str, int], tuple[str, int]]
    ] = None
    joined_rescan_tokens: dict[str, tuple[str, int]] = field(default_factory=dict)
    scoped_rescan_attempts: int = 0
    # Runtime-only, root-owned comparison batch. Each entry retains the
    # independent physical twins and source authority before any claim.
    collision_leaf_batch: Optional[tuple] = None
    collision_leaf_index: int = 0
    collision_leaf_remote_token: Optional[tuple[str, int]] = None
    collision_leaf_rescan_requested: bool = False
    stop_marker_at_defer: bool = False
    stop_requested: bool = False
    stop_settlement: Optional[StopSettlement] = None
    stop_restore: Optional[Future[object]] = field(default=None, repr=False, compare=False)
    stop_restore_retry_at: float = 0.0
    failure_notified: bool = False
    # A failed targeted scan has no success token to satisfy the fence. Keep
    # the fixed failure reason on the intent so the next controller turn can
    # retire it instead of waiting indefinitely.
    rescan_failure_reason: Optional[str] = None
    # Runtime-only deadline for the initial authority fence.  This is never
    # persisted as transfer intent; it only bounds how long Queue callbacks
    # can wait for a scan result that may never arrive.
    rescan_deadline_monotonic: Optional[float] = None
    # Controller processes commands before it publishes newly available scan
    # results. Consume one short grace tick before terminalizing so a result
    # that arrived by the deadline can become authoritative in that phase.
    rescan_deadline_grace_consumed: bool = False
    # Diagnostic-only rate limit for retained Queue wait snapshots. It never
    # participates in retry/admission decisions and is not persisted.
    diagnostic_last_wait_monotonic: Optional[float] = field(default=None, repr=False, compare=False)
    # Diagnostic-only deduplication/throttle for scan-result intake. These
    # values never participate in Queue authority or survive persistence.
    diagnostic_last_scan_record: object = field(default=None, repr=False, compare=False)
@dataclass(frozen=True)
class _FolderResumeProgress:
    source: SystemFile
    fingerprint: str
    stage_bytes: Mapping[str, int]


_LFTP_STATUS_AUTHORITY_COUNT_LIMIT = 32
_PERFORMANCE_DIAGNOSTIC_STATUS_SCAN_LIMIT = 10000

_LFTP_EXECUTOR_TRACE_CATEGORY = "transfer.lftp.executor"
_LFTP_EXECUTOR_TRACE_SCHEMA = "lftp.executor.v1"
_LFTP_EXECUTOR_ACTIONS = frozenset({"queue", "stop", "status", "reconfigure", "unknown"})
_LFTP_EXECUTOR_OUTCOMES = frozenset({
    "attempted", "enqueued", "failed", "running", "returned", "exception",
    "accepted", "rejected", "error", "cancelled", "unknown",
})
_LFTP_EXECUTOR_EXCEPTION_FAMILIES = frozenset({
    "timeout", "os_error", "eof", "parser", "runtime", "cancelled", "unknown",
})
_LFTP_EXECUTOR_PHASES = frozenset({
    "enqueue_attempt", "enqueue_returned", "enqueue_failed", "worker_enter",
    "worker_return", "worker_exception", "harvest",
})


def _lftp_executor_trace_enabled(trace: object, level: Optional[str] = None) -> bool:
    """Use existing explicit policy controls for detailed executor records.

    The detailed executor stream remains controlled by its existing category
    and level policy. Queue lifecycle info/warning observations are emitted by
    the ordinary flow recorder and do not require this detailed stream.
    """
    try:
        explicitly_configured = getattr(trace, "is_explicitly_configured", None)
        if not callable(explicitly_configured) or explicitly_configured(
                _LFTP_EXECUTOR_TRACE_CATEGORY
        ) is not True:
            return False
        if level is not None:
            return _breadcrumb_effectively_enabled(trace, _LFTP_EXECUTOR_TRACE_CATEGORY, level)
        return any(
            _breadcrumb_effectively_enabled(trace, _LFTP_EXECUTOR_TRACE_CATEGORY, candidate)
            for candidate in ("debug", "info", "warning")
        )
    except Exception:
        return False


def _lftp_executor_action(value: object) -> str:
    return value if isinstance(value, str) and value in _LFTP_EXECUTOR_ACTIONS else "unknown"


def _lftp_executor_outcome(value: object) -> str:
    return value if isinstance(value, str) and value in _LFTP_EXECUTOR_OUTCOMES else "unknown"


def _lftp_executor_exception_family(error: object) -> str:
    if error is None:
        return "unknown"
    if isinstance(error, pexpect.exceptions.TIMEOUT):
        return "timeout"
    if isinstance(error, pexpect.exceptions.EOF):
        return "eof"
    if isinstance(error, TimeoutError):
        return "timeout"
    if isinstance(error, OSError):
        return "os_error"
    if isinstance(error, LftpJobStatusParserError):
        return "parser"
    if isinstance(error, CancelledError):
        return "cancelled"
    if isinstance(error, (RuntimeError, LftpError)):
        return "runtime"
    return "unknown"


def _lftp_executor_correlation(value: object) -> Optional[str]:
    prefix = "lftp-executor:"
    if not isinstance(value, str) or not value.startswith(prefix):
        return None
    suffix = value[len(prefix):]
    if len(suffix) != 16 or any(character not in "0123456789abcdef" for character in suffix):
        return None
    return value

_TRANSFER_STOP_TRACE_CATEGORY = "transfer.stop"
_TRANSFER_STOP_TRACE_SCHEMA = "transfer_stop.v1"
_TRANSFER_STOP_TRACE_SOURCES = frozenset({"stop", "queue", "rollback"})
_TRANSFER_STOP_TRACE_OUTCOMES = frozenset({"pending", "success", "error", "rejected"})
_TRANSFER_STOP_TRACE_REASONS = frozenset({
    "none", "backend_error", "backend_rejected", "executor_unavailable",
    "stale_operation", "marker_not_observed",
})
_QUEUE_LIFECYCLE_RESET_TRACE_SCHEMA = "fractional_mtime_redownload.queue_lifecycle_reset.v1"
_QUEUE_TRACE_MAX_EPOCH = 2_147_483_647


_COLLISION_COMPARE_MAX_BYTES = 16 * 1024 * 1024 * 1024
_COLLISION_COMPARE_CHUNK_BYTES = 128 * 1024
_COLLISION_CLAIM_SIDECAR_MAX_BYTES = 4096
_COLLISION_CLAIM_SCAN_LIMIT = 128
_EMPTY_RETIRED_DIRECTORY_SCAN_LIMIT = 128
_EMPTY_RETIRED_DIRECTORY_TREE_LIMIT = 1024
_RETIREMENT_CLEANUP_OUTCOMES = frozenset(("removed", "retained", "skipped", "bounded"))
_RETIREMENT_CLEANUP_REASONS = frozenset((
    "empty_tree", "sidecar", "not_directory", "symlink_reparse", "mount",
    "cross_device", "nonempty", "scan_bound", "tree_bound", "scan_error",
    "race", "rmdir_error",
))


class Controller:
    """
    Top-level class that controls the behaviour of the app
    """
    MoveFromStagingResult = MoveFromStagingResult

    __MAX_MOVE_FAILURES = 4
    __MOVE_RETRY_DELAYS = (2, 10, 30)
    # The HTTP caller may stop waiting at 30 seconds. Bound renewal from the
    # time the command is created, including time spent waiting for dispatch.
    _RETRY_MOVE_CENSUS_TIMEOUT_SECONDS = 20.0
    _FINALIZED_RETRY_MAX_ENTRIES = 4096
    _FINALIZED_RETRY_MAX_DEPTH = 64
    _FINALIZED_RETRY_INSPECTION_SECONDS = 1.0
    __AUXILIARY_WORKER_IDLE_GRACE_IN_SECS = 2.0
    _ACTIVE_PROCESS_INTERVAL_SECONDS = 0.1
    _IDLE_HEALTH_INTERVAL_SECONDS = 10.0
    # The initial scan-authority handoff has its own normal bound.  A later
    # collision rescan keeps its existing generation/failure policy and is
    # intentionally not covered here.
    _DEFERRED_INITIAL_RESCAN_TIMEOUT_IN_SECS = Constants.INITIAL_SCAN_AUTHORITY_TIMEOUT_IN_SECS
    _EXPERIMENTAL_AUTHORITY_TIMEOUT_ENV = "INCOMING_RECOVERY_EXPERIMENTAL_AUTHORITY_TIMEOUT_SECS"
    _FULL_SCAN_OPERATION = "full_scan"
    _FULL_SCAN_SCHEMA = "full_scan.v1"
    _FULL_SCAN_MAX_GENERATION = 2_147_483_647

    @classmethod
    def _incoming_recovery_debug_enabled(cls) -> bool:
        """Return true only for the exact maintainer-authorized debug image gate."""
        return os.environ.get(cls._EXPERIMENTAL_AUTHORITY_TIMEOUT_ENV) == "600"

    @classmethod
    def _initial_rescan_timeout_seconds(cls) -> float:
        """Return the normal initial scan-authority fence."""
        return float(cls._DEFERRED_INITIAL_RESCAN_TIMEOUT_IN_SECS)

    @classmethod
    def _full_scan_result(
            cls,
            accepted: bool,
            local_generation: object,
            remote_generation: object,
            dispatch: str,
            reason: str,
    ) -> dict[str, object]:
        def bounded_generation(generation: object) -> int | None:
            return generation if type(generation) is int and \
                0 <= generation <= cls._FULL_SCAN_MAX_GENERATION else None

        return {
            "schema": cls._FULL_SCAN_SCHEMA,
            "accepted": accepted,
            "rejected": not accepted,
            "operation": cls._FULL_SCAN_OPERATION,
            "local_generation": bounded_generation(local_generation),
            "remote_generation": bounded_generation(remote_generation),
            "dispatch": dispatch,
            "reason": reason,
        }

    @classmethod
    def _full_scan_generation(cls, scan_process: object) -> int | None:
        try:
            generation = getattr(scan_process, "generation", None)
        except Exception:
            return None
        return generation if type(generation) is int and \
            0 <= generation <= cls._FULL_SCAN_MAX_GENERATION else None

    __context: Context
    __persist: ControllerPersist
    __command_queue: Queue[Controller.Command]
    __model: Model
    __model_file_command_identities: tuple[ModelFileCommandIdentity, ...]
    __model_builder: ModelBuilder
    __updater: ModelUpdater
    __path_pairs_by_id: dict[str, PathPair]
    __path_pair_staging_paths: dict[str, str]
    __explicit_staging_path_configured: bool
    __active_scanner: ActiveScannerRuntime
    __local_scanner: LocalScannerRuntime
    __remote_scanner: RemoteScannerRuntime
    __active_scan_process: ScannerProcess
    __local_scan_process: ScannerProcess
    __remote_scan_process: ScannerProcess
    __remote_scan_lease: Optional[RemoteScanLease]
    __extract_process: ExtractProcess
    __validate_process: ValidateProcess
    __lftp: Lftp | RcloneTransferBackend
    __mp_logger: MultiprocessingLogger
    __active_downloading_file_names: list[tuple[str, Optional[str], Optional[str]]]
    __active_extracting_file_names: list[tuple[str, Optional[str], Optional[str]]]
    __prev_downloading_file_names: set[tuple[str, Optional[str], Optional[str]]]
    __pending_completion_file_names: set[tuple[str, Optional[str], Optional[str]]]
    __pending_completion_authority_rebuild_ids: set[str]
    __pending_completion_progress_floors: dict[str, tuple[Optional[int], Optional[int]]]
    __pending_completion_publications: dict[str, object]
    __move_retry_due: dict[str, datetime]
    __move_attempt_reservations: dict[str, object]
    __deferred_move_file_ids: set[str]
    __malformed_status_only_file_ids: set[str]
    __pending_auto_purge_file_ids: set[str]
    __last_lftp_statuses: Optional[list[LftpJobStatus]]
    __next_lftp_status_poll_at: Optional[datetime]
    __lftp_idle_status_authoritative: bool
    __lftp_status_cache_expires_at: Optional[datetime]
    __active_command_processes: list[Controller.CommandProcessWrapper]
    __reported_dead_workers: set[int]
    __extract_idle_deadline_monotonic: Optional[float]
    __validate_idle_deadline_monotonic: Optional[float]
    __remote_delete_success_listeners: list[Callable[[ModelFile], None]]
    __download_start_listeners: list[Callable[[ModelFile], None]]
    __download_start_state: dict[str, DownloadStartLifecycleEntry]
    __deferred_delete_command_refs: list[Controller.Command]
    __startup_validation_error: Optional[str]
    __path_pair_runtime_error: Optional[str]
    __stop_resume_trace_cycle_id: int
    __target_archive_trace_file_id: Optional[str]
    __target_archive_trace_last_signature: Optional[str]
    __temp_diag_file_id: Optional[str]
    __temp_diag_last_signature: Optional[str]

    # ModelUpdater intentionally shares this controller-owned runtime state.
    # The explicit mangled aliases describe that combined strict boundary
    # without adding a public façade or changing the runtime representation.
    _Controller__context: Context
    _Controller__persist: ControllerPersist
    _Controller__model: Model
    _Controller__model_file_command_identities: tuple[ModelFileCommandIdentity, ...]
    _Controller__model_builder: ModelBuilder
    _Controller__path_pairs_by_id: dict[str, PathPair]
    _Controller__active_scan_process: ScannerProcess
    _Controller__local_scan_process: ScannerProcess
    _Controller__remote_scan_process: ScannerProcess
    _Controller__extract_process: ExtractProcess
    _Controller__validate_process: ValidateProcess
    _Controller__lftp: Lftp | RcloneTransferBackend
    _Controller__active_downloading_file_names: list[tuple[str, Optional[str], Optional[str]]]
    _Controller__active_extracting_file_names: list[tuple[str, Optional[str], Optional[str]]]
    _Controller__prev_downloading_file_names: set[tuple[str, Optional[str], Optional[str]]]
    _Controller__pending_completion_file_names: set[tuple[str, Optional[str], Optional[str]]]
    _Controller__pending_completion_authority_rebuild_ids: set[str]
    _Controller__pending_completion_progress_floors: dict[str, tuple[Optional[int], Optional[int]]]
    _Controller__pending_completion_publications: dict[str, object]
    _Controller__move_retry_due: dict[str, datetime]
    _Controller__move_attempt_lock: Lock
    __copy_ownership: Optional[MoveCopyOwnership] = None
    _Controller__move_attempt_reservations: dict[str, object]
    _Controller__deferred_move_file_ids: set[str]
    _Controller__malformed_status_only_file_ids: set[str]
    _Controller__pending_auto_purge_file_ids: set[str]
    _Controller__last_lftp_statuses: Optional[list[LftpJobStatus]]
    _Controller__next_lftp_status_poll_at: Optional[datetime]
    _Controller__lftp_status_poll_retry_seconds: int
    _Controller__lftp_status_cache_expires_at: Optional[datetime]
    _Controller__lftp_status_cache_max_age_seconds: int
    _Controller__lftp_status_poll_retry_active: bool
    _Controller__startup_recovery_done: bool
    _Controller__startup_recovered_path_pair_ids: set[Optional[str]]
    _Controller__exclude_patterns: str
    _Controller__model_lock: RLock
    _Controller__MAX_MOVE_FAILURES: int
    _Controller__MOVE_RETRY_DELAYS: tuple[int, ...]

    class Command:
        """
        Class by which clients of Controller can request Actions to be executed
        Supports callbacks by which clients can be notified of action success/failure
        Note: callbacks will be executed in Controller thread, so any heavy computation
              should be moved out of the callback
        """
        class Action(Enum):
            QUEUE = 0
            STOP = 1
            EXTRACT = 2
            DELETE_LOCAL = 3
            DELETE_REMOTE = 4
            VALIDATE = 5
            RETRY_MOVE = 6

        class ICallback(ABC):
            """Command callback interface"""
            @abstractmethod
            def on_success(self) -> None:
                """Called on successful completion of action"""
                pass

            @abstractmethod
            def on_failure(self, error: str, error_code: int = 400) -> None:
                """Called on action failure"""
                pass

        def __init__(self,
                     action: Action,
                     filename: str,
                     flow_id: Optional[str] = None,
                     origin: str = "manual"):
            self.action = action
            self.filename = filename
            self.flow_id = flow_id
            # Diagnostic-only identity for the admitted Queue operation.  It
            # is assigned once an operation sequence exists so callbacks can
            # still join the same opaque flow after pending dispatch state is
            # retired; it never participates in Queue decisions.
            self.queue_trace_flow_id: Optional[str] = None
            self.queue_deadline_monotonic: Optional[float] = None
            # Diagnostic-only completion correlation for the admitted Queue
            # operation.  This uses the same process-local opaque file identity
            # as ModelUpdater's completion emitter and is never persisted.
            self.completion_trace_correlation: Optional[str] = None
            # Optional fixed-shape source timing for existing command INFO
            # breadcrumbs. It never participates in command decisions.
            self.diagnostic_timing: Optional[dict[str, object]] = None
            self.origin = origin
            self.callbacks: List[Controller.Command.ICallback] = []
            self.duplicate_waiter_count = 0
            self.delete_identity = filename
            self.delete_guard_name: Optional[str] = None
            self.lifecycle_token: Optional[tuple[int, int]] = None
            self.retry_move_guard: Optional[str] = None
            self.retry_move_census_deadline = (
                time.monotonic() + Controller._RETRY_MOVE_CENSUS_TIMEOUT_SECONDS
                if action == Controller.Command.Action.RETRY_MOVE else 0.0
            )
            self.retry_move_census: Optional[RetryMoveCensus] = None
            self.retry_root_result: Optional[tuple[RootProofAuthority, Optional[RootProof]]] = None
            self.retry_move_copy: Optional[_ManualRetryMove] = None

        def add_callback(self, callback: ICallback) -> None:
            self.callbacks.append(callback)

    CommandProcessWrapper = CommandProcess

    _MAX_CONCURRENT_COMMAND_PROCESSES = 8
    _MAX_PENDING_DELETE_COMMANDS = _MAX_CONCURRENT_COMMAND_PROCESSES * 2
    _MAX_DUPLICATE_DELETE_WAITERS = _MAX_CONCURRENT_COMMAND_PROCESSES
    _DELETE_COMMAND_STALE_TIMEOUT_IN_SECS = 10 * 60

    @staticmethod
    def __lftp_status_refresh_timing(interval_ms_downloading_scan: int) -> tuple[int, int]:
        # Keep the unhealthy retry window close to the downloading scan
        # cadence so a brief lftp hiccup does not pin a finished transfer in
        # a stale state.
        lftp_status_poll_retry_seconds = max(1, int(interval_ms_downloading_scan / 1000))
        lftp_status_cache_max_age_seconds = max(3, lftp_status_poll_retry_seconds * 3)
        return lftp_status_poll_retry_seconds, lftp_status_cache_max_age_seconds

    @staticmethod
    def _is_missing_startup_value(value: object) -> bool:
        return value is None or (
            isinstance(value, str) and (value.strip() == "" or value == "<replace me>")
        )

    @staticmethod
    def __require_runtime_path(value: object, field_name: str) -> str:
        if not isinstance(value, str) or not value:
            raise ControllerError("Missing validated runtime path: {}".format(field_name))
        return value

    @staticmethod
    def __require_runtime_int(value: object, field_name: str) -> int:
        if type(value) is not int:
            raise ControllerError("Missing validated runtime integer: {}".format(field_name))
        return value

    @staticmethod
    def __require_runtime_bool(value: object, field_name: str) -> bool:
        if type(value) is not bool:
            raise ControllerError("Missing validated runtime boolean: {}".format(field_name))
        return value

    @staticmethod
    def __runtime_int_or_default(value: object, default: int) -> int:
        return value if type(value) is int else default

    @staticmethod
    def __runtime_bool_or_default(value: object, default: bool) -> bool:
        return value if type(value) is bool else default

    @staticmethod
    def __runtime_str_or_default(value: object, default: str) -> str:
        return value if isinstance(value, str) else default

    def __set_transfer_path_pairs(self, path_pairs: list[PathPair]) -> None:
        backend = cast(_PathPairTransferBackend, self.__lftp)
        backend.set_path_pairs(path_pairs)

    @staticmethod
    def __get_exclude_patterns(config: object) -> str:
        controller_exclude_patterns = getattr(config, "_Controller__exclude_patterns", None)
        if isinstance(controller_exclude_patterns, str):
            return controller_exclude_patterns
        config_obj = getattr(config, "config", config)
        general_cfg = getattr(config_obj, "general", None)
        exclude_patterns = getattr(general_cfg, "exclude_patterns", "")
        return exclude_patterns if isinstance(exclude_patterns, str) else ""

    def __transfer_exclude_patterns(
            self, file_id: str, is_dir: bool, flow_id: Optional[str] = None,
            path_pair_id: Optional[str] = None,
            local_root_proof: Optional[tuple[SystemFile, str, int]] = None,
    ) -> str | list[str | ExactPathExclusion]:
        configured_patterns = Controller.__get_exclude_patterns(self)
        patterns = parse_exclude_patterns(configured_patterns)
        trace_enabled = _fractional_queue_trace_enabled(self)
        if not is_dir:
            _record_fractional_queue_trace(self, file_id, "queue_exclusion_serialization", lambda: {
                "schema": "fractional_mtime_redownload.queue_exclusion_serialization.v2",
                "configured_patterns_present": bool(patterns),
                "exact_leaf_candidates_present": False,
                "exact_exclusions_serialized": False,
                "exact_exclusion_count": 0,
                "serialization_skipped": False,
                "serialized_exclusions_present": bool(patterns),
                "result": "configured_only",
            }, flow_id=flow_id)
            return configured_patterns
        trusted_patterns: list[ExactPathExclusion] = []
        remote_reconciled = getattr(self, "_Controller__reconciled_remote_path_pair_ids", set())
        # A newer scan in another pair does not invalidate this admitted root.
        # Use the same scoped proof for exclusion that authorizes Queue.
        _, local_session, local_generation = local_root_proof or (None, None, None)
        trusted_paths = self.__model_builder.get_trusted_final_leaf_paths(
            file_id,
            local_scan_session=local_session,
            local_scan_generation=local_generation,
            remote_path_pair_ready=isinstance(remote_reconciled, set) and path_pair_id in remote_reconciled,
        )
        serialization_skipped = 0
        for relative_path in trusted_paths:
            try:
                exact_path = ExactPathExclusion(relative_path)
            except (TypeError, ValueError):
                # A Linux filename can contain control characters which neither
                # transport can safely encode in its command grammar.  Keep
                # user globs and redownload that uncertain leaf instead.
                if trace_enabled:
                    serialization_skipped += 1
                continue
            if exact_path not in trusted_patterns:
                trusted_patterns.append(exact_path)
        if not trusted_patterns:
            _record_fractional_queue_trace(self, file_id, "queue_exclusion_serialization", lambda: {
                "schema": "fractional_mtime_redownload.queue_exclusion_serialization.v2",
                "configured_patterns_present": bool(patterns),
                "exact_leaf_candidates_present": bool(trusted_paths),
                "exact_exclusions_serialized": False,
                "exact_exclusion_count": 0,
                "serialization_skipped": serialization_skipped > 0,
                "serialized_exclusions_present": bool(patterns),
                "result": "configured_only",
            }, flow_id=flow_id)
            return configured_patterns
        result = [*patterns, *trusted_patterns]
        _record_fractional_queue_trace(self, file_id, "queue_exclusion_serialization", lambda: {
            "schema": "fractional_mtime_redownload.queue_exclusion_serialization.v2",
            "configured_patterns_present": bool(patterns),
            "exact_leaf_candidates_present": bool(trusted_paths),
            "exact_exclusions_serialized": bool(trusted_patterns),
            "exact_exclusion_count": len(trusted_patterns),
            "serialization_skipped": serialization_skipped > 0,
            "serialized_exclusions_present": bool(result),
            "result": "configured_plus_exact",
        }, flow_id=flow_id)
        return result

    def __queue_staging_plan(self, file: ModelFile) -> Optional[tuple[QueueStagingLeaf, ...]]:
        """Freeze complete leaves of this root before native mirror enumeration."""
        proof = self.__current_local_root_scan_proof(file, allow_reconciled=True)
        candidates = self.__model_builder.get_queue_staging_leaves(file.file_id, expected_source=proof[0] if proof else None)
        if candidates is None:
            return None
        if not isinstance(candidates, tuple) or not candidates:
            return ()
        if proof is None or not self.__has_current_lftp_ownership_census() or \
                not self.__queue_staging_scope_clear(file.full_path, file.path_pair_id, file.file_id, candidates):
            return None
        return candidates

    def __queue_staging_scope_clear(
            self, name: str, pair_id: Optional[str], file_id: str, leaves: tuple[QueueStagingLeaf, ...],
            *, own_dispatch: bool = False,
    ) -> bool:
        def overlaps(identifier: str) -> bool:
            if self.__file_id_targets_path_pair(identifier, pair_id):
                return self.__pending_completion_overlaps_scope(json.loads(identifier)[1], name)
            return isinstance(identifier, str) and not identifier.startswith("[") and \
                self.__pending_completion_overlaps_scope(identifier, name)

        queued_ids = set(self.__deferred_queue_intents_map()) | self.__pending_command_dispatch_file_ids
        queued_ids.discard(file_id)
        queued_ids.update(self.__queue_dispatch_pending())
        queued_ids.update(self.__accepted_child_resumes)
        if own_dispatch:
            queued_ids.discard(file_id)
        with self.__command_queue.mutex:
            for command in self.__command_queue.queue:
                if command.action in (Controller.Command.Action.QUEUE, Controller.Command.Action.STOP,
                                      Controller.Command.Action.DELETE_LOCAL, Controller.Command.Action.DELETE_REMOTE):
                    queued_ids.add(command.filename)
        queued_ids.update(wrapper.file_id for wrapper in self.__active_command_processes)
        if any(overlaps(file_id) for file_id in queued_ids) or \
                any(overlaps(status.file_id) for status in self.__last_lftp_statuses) or \
                any(operation.action != "status" and (operation.file_id is None or overlaps(operation.file_id)) and
                    not (own_dispatch and operation.action == "queue" and operation.file_id == file_id)
                    for operation in self.__lftp_operations):
            return False
        return not self.__is_explicitly_stopped(name, pair_id) and not any(
            self.__is_explicitly_stopped(name + "/" + leaf.relative_path, pair_id) for leaf in leaves
        )

    def __queue_staging_dispatch_current(
            self, file_id: str, pending: PendingQueueDispatch, remote_root: Optional[SystemFile],
            refresh_generation: Optional[int], leaves: tuple[QueueStagingLeaf, ...], deadline: Optional[float],
    ) -> _QueueStagingAuthority:
        # Only the small authority snapshot needs the work lock. The storage
        # checks and backend prompt run outside it.
        lock = self.__work_state_lock
        wait = HOLD_LIMIT_NS / 1_000_000_000
        if deadline is not None:
            wait = min(wait, deadline - time.monotonic())
        if wait <= 0:
            return _QueueStagingAuthority.EXPIRED
        if not lock.acquire(timeout=wait):
            return _QueueStagingAuthority.WORK_LOCK_BUSY
        try:
            if deadline is not None and time.monotonic() >= deadline:
                return _QueueStagingAuthority.EXPIRED
            current = self.__queue_dispatch_pending().get(file_id) is pending and \
                self.__lftp_operation_sequences.get(file_id) == pending.operation_sequence and \
                self.__path_pair_refresh_generation == refresh_generation and not self.__path_pair_refresh_requested and \
                not self.__lftp_executor_closing and \
                pending.path_pair_id in self.__reconciled_remote_path_pair_ids and \
                self.__model_builder.get_remote_source_root(file_id) is remote_root and \
                self.__queue_staging_scope_clear(pending.name, pending.path_pair_id, file_id, leaves, own_dispatch=True)
            return _QueueStagingAuthority.CURRENT if current else _QueueStagingAuthority.CHANGED
        finally:
            lock.release()

    def __queue_staging_plan_has_custody(
            self, staging: str, final: str, name: str, leaves: tuple[QueueStagingLeaf, ...],
    ) -> bool:
        """Check only planned paths in the transfer worker using no-follow descriptors."""
        if staging == final or os.name != "posix" or os.stat not in os.supports_dir_fd:
            return False
        flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW

        def stable_leaf(directory: str, parts: list[str], stage: bool) -> Optional[os.stat_result]:
            parent = os.open(directory, flags)
            leaf = parts[-1]
            opened = directory
            try:
                for component in parts[:-1]:
                    try:
                        child = os.open(component, flags, dir_fd=parent)
                    except FileNotFoundError:
                        # Only absence under the still-named, anchored parent
                        # is evidence that a placed child left this tree.
                        if os.path.samestat(os.fstat(parent), os.lstat(opened)):
                            return None
                        raise OSError("Queue plan parent changed")
                    os.close(parent)
                    parent = child
                    opened = os.path.join(opened, component)

                def named(entry: str) -> Optional[os.stat_result]:
                    try:
                        return os.stat(entry, dir_fd=parent, follow_symlinks=False)
                    except FileNotFoundError:
                        return None

                initial = named(leaf)
                if stage and any(named(leaf + suffix) is not None for suffix in (
                        Constants.LFTP_TEMP_FILE_SUFFIX, ".lftp-pget-status",
                        Constants.LFTP_TEMP_FILE_SUFFIX + ".lftp-pget-status",
                )):
                    raise OSError("Queue plan staging checkpoint changed")
                current = named(leaf)
                if initial != current or (initial is not None and current is not None and (
                        initial.st_mtime_ns != current.st_mtime_ns or initial.st_ctime_ns != current.st_ctime_ns
                )):
                    raise OSError("Queue plan leaf changed")
                if not os.path.samestat(os.fstat(parent), os.lstat(opened)):
                    raise OSError("Queue plan parent changed")
                return current
            finally:
                os.close(parent)

        try:
            for leaf in leaves:
                parts = [name, *leaf.relative_path.split("/")]
                if any(part in ("", ".", "..") or "/" in part or "\\" in part or "\x00" in part
                       for part in parts):
                    return False
                staged = stable_leaf(staging, parts, True)
                placed = stable_leaf(final, parts, False)
                if staged is not None:
                    if placed is not None or not stat.S_ISREG(staged.st_mode) or \
                            staged.st_nlink != 1 or staged.st_size != leaf.size or \
                            staged.st_mtime_ns != leaf.staging_mtime_ns or \
                            datetime.fromtimestamp(staged.st_ctime) != leaf.staging_created_at:
                        return False
                else:
                    if placed is None or not stat.S_ISREG(placed.st_mode) or placed.st_size != leaf.size or \
                            (placed.st_mtime_ns != leaf.remote_mtime_ns and (
                                placed.st_mtime_ns % 1_000_000_000 != 0 or
                                placed.st_mtime_ns // 1_000_000_000 != leaf.remote_mtime_ns // 1_000_000_000
                            )):
                        return False
        except (OSError, ValueError, OverflowError):
            return False
        return True

    @staticmethod
    def collect_missing_startup_fields(
        config: Config,
        args: Optional[Args] = None,
        path_pair_manager: Optional[PathPairManager] = None,
    ) -> List[str]:
        def _append_missing(section_name: str, field_name: str, value: object) -> None:
            if Controller._is_missing_startup_value(value):
                missing_fields.append("{}.{}".format(section_name, field_name))

        missing_fields: List[str] = []
        enabled_path_pairs = []
        if path_pair_manager is not None:
            try:
                enabled_path_pairs = list(path_pair_manager.get_enabled_pairs() or [])
            except Exception:
                enabled_path_pairs = []
        require_legacy_paths = len(enabled_path_pairs) == 0

        lftp_cfg = getattr(config, "lftp", None)
        controller_cfg = getattr(config, "controller", None)
        general_cfg = getattr(config, "general", None)
        autoqueue_cfg = getattr(config, "autoqueue", None)

        transfer_backend = getattr(lftp_cfg, "transfer_backend", "lftp")
        # The controller always starts Lftp, so the username remains required
        # even when key-based auth is enabled. Password auth is conditional.
        _append_missing("Lftp", "remote_address", getattr(lftp_cfg, "remote_address", None))
        _append_missing("Lftp", "remote_username", getattr(lftp_cfg, "remote_username", None))
        transfer_protocol = getattr(lftp_cfg, "protocol", "sftp")
        _append_missing("Lftp", "protocol", transfer_protocol)
        if getattr(lftp_cfg, "use_ssh_key", None) is False or (
            transfer_backend == "lftp" and transfer_protocol == "ftps"
        ):
            _append_missing("Lftp", "remote_password", getattr(lftp_cfg, "remote_password", None))
        if transfer_backend == "lftp" and transfer_protocol == "ftps":
            _append_missing("Lftp", "remote_ftp_port", getattr(lftp_cfg, "remote_ftp_port", None))
        for field_name in (
            "remote_port",
            "remote_path_to_scan_script",
            "use_ssh_key",
            "use_temp_file",
            "num_max_parallel_downloads",
            "num_max_parallel_files_per_download",
            "num_max_connections_per_root_file",
            "num_max_connections_per_dir_file",
            "num_max_total_connections",
        ):
            _append_missing("Lftp", field_name, getattr(lftp_cfg, field_name, None))

        if require_legacy_paths:
            for field_name in ("remote_path", "local_path"):
                _append_missing("Lftp", field_name, getattr(lftp_cfg, field_name, None))

        for field_name in (
            "interval_ms_remote_scan",
            "interval_ms_local_scan",
            "interval_ms_downloading_scan",
        ):
            _append_missing("Controller", field_name, getattr(controller_cfg, field_name, None))

        controller_use_local_path_as_extract_path = getattr(
            controller_cfg,
            "use_local_path_as_extract_path",
            None,
        )
        _append_missing(
            "Controller",
            "use_local_path_as_extract_path",
            controller_use_local_path_as_extract_path,
        )
        if controller_use_local_path_as_extract_path is False:
            _append_missing("Controller", "extract_path", getattr(controller_cfg, "extract_path", None))

        _append_missing("General", "verbose", getattr(general_cfg, "verbose", None))
        _append_missing("AutoQueue", "auto_delete_remote", getattr(autoqueue_cfg, "auto_delete_remote", None))

        if args is not None:
            _append_missing("Args", "local_path_to_scanfs", getattr(args, "local_path_to_scanfs", None))

        return missing_fields

    def __initialize_startup_validation_failure(self, missing_fields: List[str]) -> None:
        error_message = Localization.Error.SETTINGS_INCOMPLETE_FIELDS.format(", ".join(missing_fields))
        self.__initialize_startup_failure(error_message)

    def __initialize_startup_failure(self, error_message: str) -> None:
        self.__startup_validation_error = error_message
        self.__context.status.server.up = False
        self.__context.status.server.error_msg = error_message
        self.logger.error(error_message)
        self.__password = None
        self.__ssh_password = None
        self.__transfer_password = None
        self.__staging_path = ""
        self.__explicit_staging_path_configured = False
        # These attributes are unavailable only in the explicit failed-startup
        # state. Keep that exceptional runtime representation out of their
        # normal operational types; public lifecycle methods gate this state.
        failed_startup_attributes = (
            "__lftp",
            "__legacy_local_path",
            "__legacy_remote_path",
            "__active_scanner",
            "__local_scanner",
            "__remote_scanner",
            "__active_scan_process",
            "__local_scan_process",
            "__remote_scan_process",
            "__remote_scan_lease",
            "__extract_process",
            "__validate_process",
            "__mp_logger",
        )
        for attribute_name in failed_startup_attributes:
            object.__setattr__(self, "_Controller{}".format(attribute_name), None)
        self.__active_downloading_file_names = []
        self.__active_extracting_file_names = []
        self.__deferred_queue_intents = {}
        self.__scan_authority_tokens = {"local": {}, "remote": {}}
        self.__active_scan_force_file_ids = set()
        self.__active_scan_ready_file_ids = set()
        self.__next_active_scan_force_at = None
        self.__prev_downloading_file_names = set()
        self.__pending_completion_file_names = set()
        self.__pending_completion_authority_rebuild_ids = set()
        self.__active_scan_lftp_roots_awaiting = set()
        self.__active_scan_lftp_roots_seen = set()
        self.__pending_completion_progress_floors = {}
        self.__pending_completion_publications = {}
        self.__collision_compare_lock = Lock()
        self.__collision_compare_executor = None
        self.__collision_compare_future = None
        self.__collision_compare_key = None
        self.__collision_compare_result = None
        self.__collision_compare_claim = None
        self.__collision_compare_cancel_event = None
        self.__collision_compare_epoch = 0
        self.__move_retry_due = {}
        self.__child_final_move_retry_due = {}
        self.__child_final_move_failure_counts = {}
        self.__move_attempt_reservations = {}
        self.__move_attempt_lock = Lock()
        self.__deferred_move_file_ids = set()
        self.__malformed_status_only_file_ids = set()
        self.__pending_auto_purge_file_ids = set()
        self.__exclude_patterns = ""
        self.__last_lftp_statuses = []
        self.__status_diagnostic_cache = None
        self.__status_diagnostic_snapshot = None
        self.__next_lftp_status_poll_at = None
        self.__lftp_idle_status_authoritative = False
        self.__lftp_status_poll_retry_seconds = 1
        self.__lftp_status_cache_expires_at = None
        self.__lftp_status_poll_retry_active = False
        # Diagnostic-only lineage for the current PTY status poll.  It is
        # intentionally ephemeral and never participates in transfer state.
        self.__lftp_status_poll_correlation = None
        self.__active_command_processes = []
        self.__startup_recovery_done = False
        self.__startup_recovered_path_pair_ids = set()
        self.__startup_recovery_owners: dict[str, tuple[str, Optional[str]]] = {}
        self.__reported_dead_workers = set()
        self.__memory_monitor = ControllerMemoryMonitor(self.logger.getChild("MemoryMonitor"))
        self.__started = False
        self.__startup_failed = False
        self.__lftp_reconfigure_lock = Lock()
        self.__lftp_reconfigure_requested = False
        self.__lftp_executor: Optional[ThreadPoolExecutor] = None
        self.__lftp_executor_closing = False
        self.__lftp_operations: list[_LftpOperation] = []
        self.__lftp_operation_sequences: dict[str, int] = {}
        self.__lftp_failed_operation_sequences: set[tuple[str, int]] = set()
        self.__lftp_status_future: Optional[Future[object]] = None
        self.__lftp_status_future_correlation: Optional[str] = None
        self.__lftp_status_future_publication_epoch: Optional[int] = None

    def __init__(self,
                 context: Context,
                 persist: ControllerPersist, *,
                 persist_controller_state: Optional[Callable[[], None]] = None):
        self.__context = context
        self.__persist = persist
        self.__persist_controller_state = persist_controller_state
        self.logger = context.logger.getChild("Controller")
        self.__process_wake_condition = Condition()
        self.__process_wake_generation = 0
        self.__target_archive_trace_logger = self.logger.getChild("TargetArchiveTrace")
        self.__target_archive_trace_file_id = os.environ.get("SEEDSYNC_TARGET_ARCHIVE_TRACE_FILE_ID")
        if self.__target_archive_trace_file_id is not None and not self.__target_archive_trace_file_id.strip():
            self.__target_archive_trace_file_id = None
        self.__target_archive_trace_last_signature = None
        self.__temp_diag_file_id = os.environ.get("SEEDSYNC_TEMP_DIAG_FILE_ID")
        if self.__temp_diag_file_id is not None and not self.__temp_diag_file_id.strip():
            self.__temp_diag_file_id = None
        self.__temp_diag_last_signature = None
        trace = getattr(self.__context, "breadcrumb_trace", None)
        create_emitter = getattr(trace, "create_emitter", None)
        try:
            self.__queue_executor_info_emitter = create_emitter() if callable(create_emitter) else None
        except Exception:
            self.__queue_executor_info_emitter = None

        # The command queue
        self.__command_queue = Queue()
        self.__command_flow_sequence = 0
        self.__command_flow_lock = ObservedLock("command_flow", self.logger)
        self.__pending_queue_dispatches: Dict[str, PendingQueueDispatch] = {}
        # Runtime-only Queue intents waiting for collision comparison or a
        # generation-fenced scoped rescan.  The map is bounded by file id and
        # is never persisted as transfer intent.
        self.__deferred_queue_intents: dict[str, DeferredQueueIntent] = {}
        # A dequeued QUEUE command is briefly tracked here while its transport
        # handoff is being decided.  This closes the gap between checking a
        # relocation reservation and registering the durable queue dispatch.
        self.__pending_command_dispatch_file_ids: set[str] = set()
        self.__pending_extract_file_ids: set[str] = set()
        self.__pending_validation_file_ids: set[str] = set()
        self.__work_state_lock = ObservedLock("work_state", self.logger, reentrant=True)
        self.__retry_move_incarnation = secrets.token_hex(16)
        self.__retry_moves = self.__make_retry_moves()
        self.__path_pair_relocation_reservations: frozenset[str] = frozenset()
        self.__path_pair_relocation_identities: Dict[str, tuple[str, str, tuple[int, int]]] = {}

        # The model
        self.__model = Model(self.__persist.folder_resume_intents)
        self.__model.set_base_logger(self.logger)
        self.__model.set_completion_provenance_diagnostics(
            self._completion_provenance_trace_enabled,
            self._record_model_completion_provenance,
        )
        # Lock for the model. Listeners may re-enter controller model access
        # while the model updater is mutating the model, so this must be reentrant.
        self.__model_lock = ObservedLock("model", self.logger, reentrant=True)
        self.__lock_monitor = ControllerLockMonitor((self.__work_state_lock, self.__model_lock, self.__command_flow_lock))
        self.__progress_publication_epoch = 0
        # Immutable root identity snapshot for command resolution.  Readers
        # return this tuple without taking the model lock; the model updater
        # replaces it atomically after each authoritative publication.
        self.__model_file_command_identities = ()
        self.__model_file_command_identity_generation = None
        self.__model_summary_cache: Optional[dict[str, object]] = None
        self.__model_summary_cache_at = 0.0
        self.__model_summary_cache_inventory_revision = -1
        self.__model_summary_cache_unknown_local_path_pair_ids: frozenset[Optional[str]] = frozenset()
        # Monotonic diagnostic identity for the standing scan-authority
        # publication.  This is deliberately separate from scanner result
        # sequence numbers, which identify collector activity rather than the
        # authority snapshot exposed by the model summary.
        self.__scan_authority_publication_id = 0
        self.__scan_authority_snapshot: dict[str, object] = {
            "publication_id": 0,
            "model_version": 0,
            "final": False,
            "full": False,
            "scanned_pair_count": 0,
            "completed_pair_count": 0,
            "unknown_pair_count": 0,
            "joint_final": False,
            "joint_authoritative_after": False,
            "joint_authoritative": False,
            "publication_required": False,
            "outcome": "no_op",
            "reason": "no_scan_event",
            "comparison_proven_count": 0,
            "delta_count": 0,
            "staged_bucket_count": 0,
            "adopted_bucket_count": 0,
            "local_noop_count": 0,
            "unknown_overlay_after_count": 0,
            "raw_local_reconciliation_after_count": 0,
            "effective_local_reconciliation_after_count": 0,
            "pair_delta_allowed": False,
            "pair_delta_fallback": False,
        }
        self.__remote_delete_success_listeners = []
        self.__remote_delete_success_listeners_lock = Lock()
        self.__download_start_listeners = []
        self.__download_start_state = {}
        self.__download_start_lock = Lock()
        self.__path_pair_refresh_lock = Lock()
        self.__path_pair_refresh_requested = False
        self.__path_pair_refresh_generation = 0
        self.__path_pair_refresh_completed_generation = 0
        self.__reconciled_local_path_pair_ids: set[str | None] = set()
        self.__reconciled_remote_path_pair_ids: set[str | None] = set()
        self.__scan_authority_tokens: dict[
            str, dict[str | None, tuple[str, int]]
        ] = {"local": {}, "remote": {}}
        self.__path_pair_runtime_error = None
        self.__lftp_reconfigure_lock = Lock()
        self.__lftp_reconfigure_requested = False

        # Model builder
        self.__model_builder = ModelBuilder()
        self.__model_builder.set_base_logger(self.logger)
        self.__model_builder.set_performance_diagnostics(
            getattr(self.__context, "performance_diagnostics", None)
        )
        # Keep one shared emitter wired at all times; its process-safe gate
        # makes disabled tracing effectively free and enables hot settings
        # changes without restarting workers or selecting a file.
        self.__model_builder.set_stop_resume_trace_breadcrumb(
            self.__context.breadcrumb_trace.create_emitter()
        )
        self.__stop_resume_trace_cycle_id = 0

        self.__path_pairs_by_id: Dict[str, PathPair] = {}
        self.__path_pair_staging_paths: Dict[str, str] = {}

        config = self.__context.config
        self.__exclude_patterns = Controller.__get_exclude_patterns(config)
        startup_args = getattr(self.__context, "args", None)
        if startup_args is None:
            startup_args = Args()
        missing_startup_fields = Controller.collect_missing_startup_fields(
            config,
            startup_args,
            getattr(self.__context, "path_pair_manager", None),
        )
        self.__startup_validation_error = None
        if missing_startup_fields:
            self.__initialize_startup_validation_failure(missing_startup_fields)
            return

        # Decide the password here
        lftp_cfg = config.lftp
        controller_cfg = config.controller
        self.__ssh_password = lftp_cfg.remote_password if not lftp_cfg.use_ssh_key else None
        self.__transfer_password = (
            lftp_cfg.remote_password if lftp_cfg.transfer_backend == "lftp" and lftp_cfg.protocol == "ftps"
            else self.__ssh_password
        )
        self.__password = self.__ssh_password

        self.__remote_scan_lease = RemoteScanLease.create()

        # Preserve the configured legacy roots independently from the runtime
        # fallback. The latter follows the first enabled pair and must return
        # to these configured values when no pairs remain enabled.
        self.__configured_legacy_local_path = lftp_cfg.local_path
        self.__configured_legacy_remote_path = lftp_cfg.remote_path
        enabled_path_pairs = self.__get_enabled_path_pairs()
        self.__legacy_local_path, self.__legacy_remote_path = \
            self.__resolve_runtime_fallback_paths(enabled_path_pairs)

        self.__explicit_staging_path_configured = bool(
            isinstance(lftp_cfg.staging_path, str) and lftp_cfg.staging_path.strip()
        )
        self.__staging_path = self.__build_staging_path(
            self.__legacy_local_path,
            lftp_cfg.staging_path
        )

        # Lftp
        try:
            self.__lftp = create_transfer_backend(lftp_cfg, self.__transfer_password, self.__ssh_password)
            self.__lftp.set_base_logger(self.logger)
            breadcrumb_setter = getattr(self.__lftp, "set_breadcrumb_trace", None)
            if callable(breadcrumb_setter):
                breadcrumb_setter(self.__context.breadcrumb_trace.create_emitter())
            self.__lftp.set_base_remote_dir_path(self.__legacy_remote_path)
            self.__lftp.set_base_local_dir_path(self.__staging_path)
            self.__configure_lftp()
        except (LftpError, RcloneTransferError) as exc:
            self.__initialize_startup_failure(str(exc))
            return

        try:
            self.__refresh_path_pair_runtime_state()
        except Exception as exc:
            self.__record_path_pair_runtime_error(
                "Path pair runtime activation failed: {}".format(exc)
            )
            self.logger.exception(
                "Path pair runtime activation failed during controller initialization; "
                "continuing without enabled path pairs"
            )
            self.__refresh_path_pair_runtime_state([])

        # Auxiliary workers remain unstarted until their first real command.
        self.__extract_process = self.__build_extract_process()
        self.__validate_process = self.__build_validate_process()

        # Setup multiprocess logging
        self.__mp_logger = MultiprocessingLogger(self.logger)
        self.__active_scan_process.set_mp_log_queue(self.__mp_logger.queue, self.__mp_logger.log_level)
        self.__local_scan_process.set_mp_log_queue(self.__mp_logger.queue, self.__mp_logger.log_level)
        self.__remote_scan_process.set_mp_log_queue(self.__mp_logger.queue, self.__mp_logger.log_level)
        self.__extract_process.set_mp_log_queue(self.__mp_logger.queue, self.__mp_logger.log_level)
        self.__validate_process.set_mp_log_queue(self.__mp_logger.queue, self.__mp_logger.log_level)

        # Keep track of active files
        self.__active_downloading_file_names = []
        self.__active_extracting_file_names = []
        self.__active_scan_force_file_ids = set()
        self.__active_scan_ready_file_ids = set()
        self.__next_active_scan_force_at = None
        # Path-pair aware completion tracking so a finished download stays
        # visible until the model reaches a terminal state.
        self.__prev_downloading_file_names = set()
        self.__pending_completion_file_names = set()
        self.__pending_completion_authority_rebuild_ids = set()
        self.__pending_completion_progress_floors = {}
        self.__pending_completion_publications = {}
        self.__shutdown_collision_compare_worker()
        self.__collision_compare_epoch = getattr(self, "_Controller__collision_compare_epoch", 0) + 1
        self.__collision_compare_lock = Lock()
        self.__collision_compare_executor = None
        self.__collision_compare_future = None
        self.__collision_compare_key = None
        self.__collision_compare_result = None
        self.__collision_compare_claim = None
        self.__collision_compare_cancel_event = None
        self.__move_retry_due = {}
        self.__child_final_move_retry_due = {}
        self.__child_final_move_failure_counts = {}
        self.__move_attempt_reservations = {}
        self.__move_attempt_lock = Lock()
        self.__deferred_move_file_ids = set()
        self.__malformed_status_only_file_ids = set()
        self.__pending_auto_purge_file_ids = set()
        self.__last_lftp_statuses = []
        self.__status_diagnostic_cache = None
        self.__status_diagnostic_snapshot = None
        self.__next_lftp_status_poll_at = None
        self.__lftp_idle_status_authoritative = False
        (
            self.__lftp_status_poll_retry_seconds,
            self.__lftp_status_cache_max_age_seconds
        ) = Controller.__lftp_status_refresh_timing(Controller.__require_runtime_int(
            controller_cfg.interval_ms_downloading_scan, "Controller.interval_ms_downloading_scan"
        ))
        self.__lftp_status_cache_expires_at = None
        self.__lftp_status_poll_retry_active = False
        # Diagnostic-only lineage for the current PTY status poll.  It is
        # intentionally ephemeral and never participates in transfer state.
        self.__lftp_status_poll_correlation = None
        self.__lftp_executor = None
        self.__lftp_executor_closing = False
        self.__lftp_operations = []
        self.__lftp_operation_sequences = {}
        self.__accepted_child_resumes: dict[str, PendingQueueDispatch] = {}
        self.__lftp_failed_operation_sequences = set()
        self.__lftp_status_future = None
        self.__lftp_status_future_correlation = None

        # Keep track of active command processes
        self.__active_command_processes = []
        self.__startup_recovery_done = False
        self.__startup_recovered_path_pair_ids = set()
        self.__startup_recovery_owners = {}
        self.__reported_dead_workers = set()
        self.__extract_idle_deadline_monotonic = None
        self.__validate_idle_deadline_monotonic = None
        self.__memory_monitor = ControllerMemoryMonitor(self.logger.getChild("MemoryMonitor"))
        self.__detached_render = None
        self.__updater = ModelUpdater(self)
        self.__updater.sync_persist_to_all_builders()

        self.__started = False
        self.__startup_failed = False

    def __build_extract_process(self) -> ExtractProcess:
        controller_cfg = self.__context.config.controller
        out_dir_path = self.__legacy_local_path if controller_cfg.use_local_path_as_extract_path else \
            Controller.__require_runtime_path(controller_cfg.extract_path, "Controller.extract_path")
        return ExtractProcess(
            out_dir_path=out_dir_path,
            local_path=self.__legacy_local_path,
            local_path_fallback=self.__staging_path,
            managed_extract_folders_enabled=controller_cfg.managed_extract_folders_enabled,
            breadcrumb_trace=self.__context.breadcrumb_trace.create_emitter(),
        )

    def __build_validate_process(self) -> ValidateProcess:
        lftp_cfg = self.__context.config.lftp
        return ValidateProcess(
            remote_address=Controller.__require_runtime_path(lftp_cfg.remote_address, "Lftp.remote_address"),
            remote_username=Controller.__require_runtime_path(lftp_cfg.remote_username, "Lftp.remote_username"),
            remote_password=self.__ssh_password,
            remote_port=Controller.__require_runtime_int(lftp_cfg.remote_port, "Lftp.remote_port"),
            local_path=self.__legacy_local_path,
            remote_path=self.__legacy_remote_path,
            path_pairs_by_id=dict(self.__path_pairs_by_id),
        )

    def __configure_auxiliary_worker_logging(self, worker: AppProcess) -> None:
        worker.set_mp_log_queue(self.__mp_logger.queue, self.__mp_logger.log_level)

    def __ensure_extract_worker_started(self) -> None:
        if self.__extract_process.pid is not None:
            return
        self.__configure_auxiliary_worker_logging(self.__extract_process)
        self.__extract_process.start()
        self.__extract_idle_deadline_monotonic = None

    def __ensure_validate_worker_started(self) -> None:
        if self.__validate_process.pid is not None:
            return
        self.__configure_auxiliary_worker_logging(self.__validate_process)
        self.__validate_process.start()
        self.__validate_idle_deadline_monotonic = None

    def __replace_extract_process(self) -> None:
        self.__extract_process = self.__build_extract_process()
        self.__configure_auxiliary_worker_logging(self.__extract_process)

    def __replace_validate_process(self) -> None:
        self.__validate_process = self.__build_validate_process()
        self.__configure_auxiliary_worker_logging(self.__validate_process)

    def __reap_idle_auxiliary_workers(self) -> None:
        now = time.monotonic()
        with self.__work_state_lock:
            extract_pending = bool(self.__pending_extract_file_ids)
            validate_pending = bool(self.__pending_validation_file_ids)

        if extract_pending or self.__extract_process.pid is None:
            self.__extract_idle_deadline_monotonic = None
        elif self.__extract_idle_deadline_monotonic is None:
            self.__extract_idle_deadline_monotonic = now + self.__AUXILIARY_WORKER_IDLE_GRACE_IN_SECS
        elif now >= self.__extract_idle_deadline_monotonic:
            if self.__teardown_process("idle extract process", self.__extract_process):
                self.__replace_extract_process()
            self.__extract_idle_deadline_monotonic = None

        if validate_pending or self.__validate_process.pid is None:
            self.__validate_idle_deadline_monotonic = None
        elif self.__validate_idle_deadline_monotonic is None:
            self.__validate_idle_deadline_monotonic = now + self.__AUXILIARY_WORKER_IDLE_GRACE_IN_SECS
        elif now >= self.__validate_idle_deadline_monotonic:
            if self.__teardown_process("idle validate process", self.__validate_process):
                self.__replace_validate_process()
            self.__validate_idle_deadline_monotonic = None

    def __configure_lftp(self, runtime_reconfigure: bool = False):
        # Configure the active transfer backend while preserving the legacy lftp
        # runtime path unchanged when lftp remains selected.
        config = self.__context.config
        lftp_cfg = config.lftp
        validate_cfg = getattr(config, "validate", None)
        general_cfg = config.general
        self.__lftp.num_parallel_jobs = Controller.__runtime_int_or_default(
            lftp_cfg.num_max_parallel_downloads, 1
        )
        self.__lftp.num_parallel_files = Controller.__runtime_int_or_default(
            lftp_cfg.num_max_parallel_files_per_download, 1
        )
        self.__lftp.num_connections_per_root_file = Controller.__runtime_int_or_default(
            lftp_cfg.num_max_connections_per_root_file, 1
        )
        self.__lftp.num_connections_per_dir_file = Controller.__runtime_int_or_default(
            lftp_cfg.num_max_connections_per_dir_file, 1
        )
        self.__lftp.num_max_total_connections = Controller.__runtime_int_or_default(
            lftp_cfg.num_max_total_connections, 0
        )
        if not runtime_reconfigure:
            # Scanners capture this setting when they are built.  It is
            # restart-required, so a runtime reconfigure must not make the
            # transfer backend disagree with the existing scanners.
            self.__lftp.use_temp_file = Controller.__runtime_bool_or_default(lftp_cfg.use_temp_file, False)
        rate_limit = lftp_cfg.rate_limit
        self.__lftp.rate_limit = 0 if rate_limit in (None, "") else rate_limit
        net_socket_buffer = lftp_cfg.net_socket_buffer
        self.__lftp.net_socket_buffer = 0 if net_socket_buffer in (None, "") else net_socket_buffer
        if getattr(self.__lftp, "backend_name", "lftp") != "rclone":
            self.__lftp.temp_file_name = "*" + Constants.LFTP_TEMP_FILE_SUFFIX
            if getattr(validate_cfg, "xfer_verify", True):
                self.__lftp.xfer_verify = True
                self.__lftp.xfer_verify_command = ValidateProcess.HASH_COMMAND
            else:
                self.__lftp.xfer_verify = False
        self.__lftp.set_verbose_logging(Controller.__runtime_bool_or_default(general_cfg.verbose, False))

    def __uses_async_lftp_owner(self) -> bool:
        """Only the real LFTP backend owns its PTY through this executor."""
        backend_name = getattr(self.__lftp, "backend_name", None)
        return isinstance(self.__lftp, Lftp) or backend_name == "lftp"

    def __record_lftp_executor_observation(
            self,
            correlation: object,
            action: object,
            phase: object,
            outcome: object,
            *,
            error: object = None,
            exception_family: Optional[str] = None,
            flow_id: Optional[str] = None,
    ) -> None:
        """Record executor lifecycle without carrying transfer identities."""
        safe_correlation = _lftp_executor_correlation(correlation)
        if safe_correlation is None or phase not in _LFTP_EXECUTOR_PHASES:
            return
        level = "warning" if phase in {"enqueue_failed", "worker_exception"} else "debug"
        context = getattr(self, "_Controller__context", None)
        breadcrumb_trace = getattr(context, "breadcrumb_trace", None)
        if not _lftp_executor_trace_enabled(breadcrumb_trace, level):
            return
        try:
            if error is not None or exception_family is not None:
                exception_family = exception_family or _lftp_executor_exception_family(error)
                if exception_family not in _LFTP_EXECUTOR_EXCEPTION_FAMILIES:
                    exception_family = "unknown"
            recorder = getattr(breadcrumb_trace, "record", None)
            if not callable(recorder):
                return
            details = {
                "schema": _LFTP_EXECUTOR_TRACE_SCHEMA,
                "phase": phase,
                "action": _lftp_executor_action(action),
                "outcome": _lftp_executor_outcome(outcome),
            }
            if exception_family is not None:
                details["exception_family"] = exception_family
            recorder(
                "controller",
                "lftp_executor_observation",
                details,
                stage="lftp_executor",
                event_type="failure" if level == "warning" else "diagnostic",
                category=_LFTP_EXECUTOR_TRACE_CATEGORY,
                level=level,
                corr_id=safe_correlation,
                flow_id=flow_id,
                trace_scope="flow",
            )
        except Exception:
            # Executor diagnostics must never affect PTY ownership or transfer state.
            return

    def __record_queue_executor_info(
            self, flow_id: Optional[str], phase: str, outcome: str,
            *, monotonic_ns: Optional[int] = None,
            submit_return_monotonic_ns: Optional[int] = None,
            exception_family: Optional[str] = None,
    ) -> None:
        """Record one bounded Queue executor edge through the owned emitter."""
        if not isinstance(flow_id, str) or not flow_id:
            return
        if phase not in _QUEUE_EXECUTOR_INFO_PHASES or outcome not in _QUEUE_EXECUTOR_INFO_OUTCOMES:
            return
        try:
            source_monotonic_ns = time.monotonic_ns() if monotonic_ns is None else monotonic_ns
            if type(source_monotonic_ns) is not int or source_monotonic_ns < 0:
                return
            emitter = getattr(self, "_Controller__queue_executor_info_emitter", None)
            level = "warning" if outcome in {"rejected", "error", "cancelled"} else "info"
            if not _breadcrumb_effectively_enabled(emitter, _QUEUE_LIFECYCLE_TRACE_CATEGORY, level):
                return
            details: dict[str, object] = {
                "schema": _QUEUE_EXECUTOR_INFO_SCHEMA,
                "phase": phase,
                "outcome": outcome,
                "monotonic_ns": source_monotonic_ns,
            }
            if phase == "submit":
                if type(submit_return_monotonic_ns) is not int or submit_return_monotonic_ns < source_monotonic_ns:
                    return
                details["submit_return_monotonic_ns"] = submit_return_monotonic_ns
            if exception_family is not None:
                details["exception_family"] = (
                    exception_family if exception_family in _LFTP_EXECUTOR_EXCEPTION_FAMILIES else "unknown"
                )
            emitter.record(
                "controller", "queue_executor_edge", details,
                stage="queue_executor", event_type="failure" if level == "warning" else "state_transition",
                category=_QUEUE_LIFECYCLE_TRACE_CATEGORY, level=level,
                corr_id=flow_id, flow_id=flow_id, trace_scope="flow",
            )
        except Exception:
            # Queue diagnostics cannot affect executor admission or ownership.
            return

    def __ensure_lftp_executor(self) -> Optional[ThreadPoolExecutor]:
        if not self.__uses_async_lftp_owner() or getattr(self, "_Controller__lftp_executor_closing", False):
            return None
        executor = getattr(self, "_Controller__lftp_executor", None)
        if executor is None:
            executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="seedsync-lftp")
            self.__lftp_executor = executor
        return executor

    def __submit_lftp_operation(
            self,
            action: str,
            operation: Callable[[], object],
            file_id: Optional[str] = None,
            operation_sequence: int = 0,
            pending_dispatch: Optional[PendingQueueDispatch] = None,
            download_start_lifecycle_before: Optional[DownloadStartLifecycleEntry] = None,
            diagnostic_recorder: Optional[Callable[[str, dict[str, object]], None]] = None,
            diagnostic_admission_attempted: bool = False,
            stop_poll_correlation: Optional[str] = None,
            stop: Optional[StopSettlement] = None,
    ) -> bool:
        if action == "queue" and diagnostic_recorder is None and not diagnostic_admission_attempted:
            diagnostic_recorder = self.__incoming_recovery_flow_recorder(
                file_id, operation_sequence,
            )

        def record_lifecycle(event: str) -> None:
            if diagnostic_recorder is None:
                return
            try:
                fields = {"classification": "command_error"} if event == "executor_error" else {}
                diagnostic_recorder(event, fields)
            except Exception:
                # Optional evidence cannot change executor admission, receipts or wake-up.
                pass

        queue_flow_id = _fractional_queue_flow_id(
            self, file_id, operation_sequence,
        ) if action == "queue" and isinstance(file_id, str) else None
        executor = self.__ensure_lftp_executor()
        if executor is None:
            if action == "queue" and queue_flow_id is not None:
                try:
                    rejected_at = time.monotonic_ns()
                    self.__record_queue_executor_info(
                        queue_flow_id, "submit", "rejected",
                        monotonic_ns=rejected_at,
                        submit_return_monotonic_ns=rejected_at,
                    )
                except Exception:
                    pass
            record_lifecycle("executor_error")
            return False

        queue_correlation_flow_id = stop_poll_correlation if action == "stop" else queue_flow_id
        record_lifecycle("queue_admitted")

        submitted_operation = operation
        guarded_child = pending_dispatch.guarded_child if pending_dispatch is not None else None
        child_context = None
        if action == "queue" and isinstance(pending_dispatch, PendingQueueDispatch) and \
                pending_dispatch.child_resume_parent is not None:
            try:
                child_context = (self.__child_census_roots(), pending_dispatch.name,
                                 pending_dispatch.path_pair_id)
            except Exception:
                pass
        if action == "queue":
            def queue_operation() -> _LftpQueueResult:
                self.__record_queue_executor_info(queue_flow_id, "worker_start", "started")
                record_lifecycle("executor_start")
                if isinstance(file_id, str):
                    _record_fractional_queue_trace(
                        self, file_id, "queue_worker_start", lambda: {
                            "schema": "fractional_mtime_redownload.queue_worker.v1",
                            "phase": "executor_start",
                            "dispatch_mode": "async_future",
                            "operation_sequence_present": type(operation_sequence) is int and
                            operation_sequence > 0,
                        }, flow_id=queue_flow_id,
                    )
                pre_census_clear = False
                if child_context is not None and isinstance(self.__lftp, Lftp):
                    try:
                        statuses, healthy, complete = self.__lftp._status_with_private_census()
                        matches = _child_census_matches(statuses, *child_context)
                        pre_census_clear = healthy is True and complete is True and matches == []
                    except Exception:
                        pass
                if guarded_child is not None:
                    assert pending_dispatch is not None and file_id is not None
                    if not pre_census_clear:
                        return _LftpQueueResult(False, False, refusal=(
                            "a complete transfer census did not exclude this child and its ancestors"
                        ))
                    if not self.__guarded_child_queue_current(
                            file_id, pending_dispatch, guarded_child):
                        return _LftpQueueResult(False, False, refusal=(
                            "the child Queue was superseded or its authority expired"
                        ))
                try:
                    result = operation()
                except BaseException as exc:
                    try:
                        exception_family = _lftp_executor_exception_family(exc)
                    except BaseException:
                        exception_family = "unknown"
                    self.__record_queue_executor_info(
                        queue_flow_id, "worker_terminal", "error",
                        exception_family=exception_family,
                    )
                    record_lifecycle("executor_error")
                    raise
                self.__record_queue_executor_info(queue_flow_id, "worker_terminal", "returned")
                record_lifecycle("executor_return")
                if isinstance(result, _LftpQueueResult):
                    return result
                # Capture before this worker future completes. A later PTY
                # operation must not overwrite the Queue breadcrumb outcome.
                return _LftpQueueResult(
                    result,
                    getattr(self.__lftp, "last_command_timed_out", False) is True,
                    pre_census_clear,
                )
            submitted_operation = queue_operation

        # The default path submits the original callable unchanged.
        context = getattr(self, "_Controller__context", None)
        breadcrumb_trace = getattr(context, "breadcrumb_trace", None)
        executor_trace_enabled = _lftp_executor_trace_enabled(breadcrumb_trace)
        executor_correlation: Optional[str] = None
        submit_callable = submitted_operation
        if executor_trace_enabled:
            try:
                executor_correlation = "lftp-executor:{}".format(secrets.token_hex(8))
            except Exception:
                executor_trace_enabled = False
            if executor_trace_enabled:
                self.__record_lftp_executor_observation(
                    executor_correlation, action, "enqueue_attempt", "attempted",
                    flow_id=queue_correlation_flow_id,
                )

                def observed_operation() -> object:
                    self.__record_lftp_executor_observation(
                        executor_correlation, action, "worker_enter", "running",
                        flow_id=queue_correlation_flow_id,
                    )
                    try:
                        result = submitted_operation()
                    except BaseException as exc:
                        self.__record_lftp_executor_observation(
                            executor_correlation, action, "worker_exception", "exception", error=exc,
                            flow_id=queue_correlation_flow_id,
                        )
                        raise
                    self.__record_lftp_executor_observation(
                        executor_correlation, action, "worker_return", "returned",
                        flow_id=queue_correlation_flow_id,
                    )
                    return result

                submit_callable = observed_operation

        submit_monotonic_ns = None
        if action == "queue" and queue_flow_id is not None:
            try:
                submit_monotonic_ns = time.monotonic_ns()
            except Exception:
                pass
        try:
            future = executor.submit(submit_callable)
        except RuntimeError as exc:
            submit_return_monotonic_ns = None
            if action == "queue" and queue_flow_id is not None:
                try:
                    submit_return_monotonic_ns = time.monotonic_ns()
                except Exception:
                    pass
            if action == "queue" and queue_flow_id is not None and submit_monotonic_ns is not None and \
                    submit_return_monotonic_ns is not None:
                try:
                    exception_family = _lftp_executor_exception_family(exc)
                except BaseException:
                    exception_family = "unknown"
                self.__record_queue_executor_info(
                    queue_flow_id, "submit", "rejected",
                    monotonic_ns=submit_monotonic_ns,
                    submit_return_monotonic_ns=submit_return_monotonic_ns,
                    exception_family=exception_family,
                )
            if executor_trace_enabled:
                self.__record_lftp_executor_observation(
                    executor_correlation, action, "enqueue_failed", "failed", error=exc,
                    flow_id=queue_correlation_flow_id,
                )
            record_lifecycle("executor_error")
            return False
        submit_return_monotonic_ns = None
        if action == "queue" and queue_flow_id is not None:
            try:
                submit_return_monotonic_ns = time.monotonic_ns()
            except Exception:
                pass
        if action == "queue" and queue_flow_id is not None and submit_monotonic_ns is not None and \
                submit_return_monotonic_ns is not None:
            self.__record_queue_executor_info(
                queue_flow_id, "submit", "accepted",
                monotonic_ns=submit_monotonic_ns,
                submit_return_monotonic_ns=submit_return_monotonic_ns,
            )
        # A returned Future is the executor admission boundary for the Queue flow.
        record_lifecycle("operation_scheduled")
        if executor_trace_enabled:
            self.__record_lftp_executor_observation(
                executor_correlation, action, "enqueue_returned", "enqueued",
                flow_id=queue_correlation_flow_id,
            )

        def on_lftp_future_done(done_future: Future[object]) -> None:
            if action == "queue" and done_future.cancelled():
                self.__record_queue_executor_info(
                    queue_flow_id, "worker_terminal", "cancelled",
                    exception_family="cancelled",
                )
                record_lifecycle("executor_error")
            if action == "status" and executor_trace_enabled:
                harvest_error = None
                harvest_outcome = "accepted"
                if done_future.cancelled():
                    harvest_outcome = "cancelled"
                else:
                    try:
                        harvest_error = done_future.exception()
                        if harvest_error is not None:
                            harvest_outcome = "error"
                    except BaseException as exc:
                        harvest_error = exc
                        harvest_outcome = "error"
                self.__record_lftp_executor_observation(
                    executor_correlation,
                    action,
                    "harvest",
                    harvest_outcome,
                    error=harvest_error,
                    exception_family="cancelled" if harvest_outcome == "cancelled" else None,
                    flow_id=queue_correlation_flow_id,
                )
            self.wake_process()

        future.add_done_callback(on_lftp_future_done)

        def retry_staged_queue() -> Future[object]:
            retry = executor.submit(submit_callable)
            retry.add_done_callback(on_lftp_future_done)
            return retry

        if action == "status":
            self.__lftp_status_future = future
        else:
            operations = getattr(self, "_Controller__lftp_operations", None)
            if not isinstance(operations, list):
                operations = []
                self.__lftp_operations = operations
            operations.append(_LftpOperation(
                action,
                future,
                file_id,
                operation_sequence,
                pending_dispatch,
                download_start_lifecycle_before,
                executor_correlation,
                stop=stop,
                retry_staged_queue=(
                    retry_staged_queue if pending_dispatch is not None and
                    pending_dispatch.guarded_staging is not None else None
                ),
            ))
            if action == "queue":
                self.__invalidate_lftp_status_for_queue()
        return True

    def __invalidate_lftp_status_for_queue(self) -> None:
        # Let any old poll finish in PTY order, but use a poll submitted behind
        # this Queue to observe its lifecycle.
        self.__lftp_status_future = None
        self.__lftp_status_future_correlation = None
        self.__lftp_status_poll_correlation = None
        self.__next_lftp_status_poll_at = None
        self.__lftp_idle_status_authoritative = False

    def __incoming_recovery_flow_recorder(
            self, file_id: object, operation_sequence: object, create: bool = True,
            require_admission: bool = False,
    ) -> Optional[Callable[[str, dict[str, object]], None]]:
        del create, require_admission
        if not isinstance(file_id, str) or type(operation_sequence) is not int or operation_sequence < 1:
            return None
        try:
            flow_id = "fractional-queue:{}".format(
                opaque_trace_correlation("queue:{}:{}".format(file_id, operation_sequence))
            )
        except Exception:
            return None
        context = getattr(self, "_Controller__context", None)
        breadcrumb_trace = getattr(context, "breadcrumb_trace", None)
        if not any(
                _breadcrumb_effectively_enabled(
                    breadcrumb_trace, _QUEUE_LIFECYCLE_TRACE_CATEGORY, level,
                )
                for level in ("debug", "info", "warning")
        ):
            return None

        def record(event: str, fields: dict[str, object]) -> None:
            if not isinstance(event, str) or not isinstance(fields, dict):
                return
            detail_event = event in {"executor_start", "executor_return"}
            if event == "lftp_child" and fields.get("phase") != "status":
                detail_event = True
            initial_failure = event in {"executor_error", "controller_force_close"}
            try:
                details = _queue_lifecycle_project(event, fields)
                if details is None:
                    return
                failure = initial_failure or details["error_class"] not in {"none", "unknown"}
                if event == "lftp_child" and details["outcome"] == "error":
                    failure = True
                # Retirement is the normal successful end of a Queue lifecycle.
                # Keep it informational unless the handoff carries an actual
                # backend/transport failure classification.
                level = "warning" if failure else "debug" if detail_event else "info"
                breadcrumb_enabled = _breadcrumb_effectively_enabled(
                    breadcrumb_trace, _QUEUE_LIFECYCLE_TRACE_CATEGORY, level,
                )
                ordinary_log_enabled = _breadcrumb_effectively_enabled(
                    breadcrumb_trace,
                    _QUEUE_LIFECYCLE_TRACE_CATEGORY,
                    "warning" if failure else "info",
                )
                if not breadcrumb_enabled and not ordinary_log_enabled:
                    return
                recorder = getattr(breadcrumb_trace, "record", None)
                if breadcrumb_enabled and _breadcrumb_effectively_enabled(
                        breadcrumb_trace, _QUEUE_LIFECYCLE_TRACE_CATEGORY, level,
                ) and callable(recorder):
                    recorder(
                        "controller",
                        "queue_lifecycle_{}".format(event),
                        details,
                        stage="queue_lifecycle",
                        event_type="failure" if failure else "state_transition",
                        category=_QUEUE_LIFECYCLE_TRACE_CATEGORY,
                        level=level,
                        corr_id=flow_id,
                        flow_id=flow_id,
                        trace_scope="flow",
                    )
                # BreadcrumbTrace is intentionally bounded and in-memory. Keep
                # the same fixed projection in ordinary logs so historical log
                # collection can retain the sparse info/warning boundaries.
                ordinary_log_allowed = ordinary_log_enabled and _breadcrumb_effectively_enabled(
                    breadcrumb_trace,
                    _QUEUE_LIFECYCLE_TRACE_CATEGORY,
                    "warning" if failure else "info",
                )
                if ordinary_log_allowed and event == "status_membership":
                    # One historical status boundary is sufficient for a
                    # pending Queue lifecycle. Reuse the dispatch's existing
                    # diagnostic marker; no new registry or rate cache is
                    # introduced, and this marker never affects Queue state.
                    pending = getattr(self, "_Controller__pending_queue_dispatches", None)
                    dispatch = pending.get(file_id) if isinstance(pending, dict) else None
                    if isinstance(dispatch, PendingQueueDispatch):
                        ordinary_log_allowed = not dispatch.status_lifecycle_recorded
                        if ordinary_log_allowed:
                            dispatch.status_lifecycle_recorded = True
                if ordinary_log_allowed:
                    logger = getattr(self, "logger", None)
                    log_method = getattr(logger, "warning" if level == "warning" else "info", None)
                    if callable(log_method):
                        # Ordinary history retains only ``details``. Copy the
                        # already-opaque Queue flow correlation into that
                        # projection so restart-retrieved logs remain
                        # joinable without exposing the source file identity.
                        ordinary_details = dict(details)
                        ordinary_details["flow_id"] = flow_id
                        log_method("Queue lifecycle %s", ordinary_details)
            except Exception:
                # Breadcrumb evidence is strictly best effort and must not
                # affect Queue, LFTP, model, or teardown ownership.
                try:
                    self.logger.debug("Ignoring Queue lifecycle breadcrumb failure")
                except Exception:
                    pass

        return record

    def __next_lftp_operation_sequence(self, file_id: str) -> int:
        sequences = getattr(self, "_Controller__lftp_operation_sequences", None)
        if not isinstance(sequences, dict):
            sequences = {}
            self.__lftp_operation_sequences = sequences
        sequence = sequences.get(file_id, 0) + 1
        sequences[file_id] = sequence
        return sequence

    def __guarded_child_queue_current(
            self, file_id: str, dispatch: PendingQueueDispatch,
            guarded: _GuardedChildQueue,
    ) -> bool:
        # The controller owns source and lifecycle mutations under this lock.
        # Keep the check short and release it before the backend can block.
        # This is the dispatch boundary: no other operation can introduce
        # a job between this worker's complete census and its dispatch.
        # Later controls queue behind this operation on the same executor.
        with self.__persist.state_transaction():
            deadline = guarded.command.queue_deadline_monotonic
            return (
                self.__lftp_operation_sequences.get(file_id) == dispatch.operation_sequence
                and self.__pending_queue_dispatches.get(file_id) is dispatch
                and dispatch.guarded_child is guarded
                and dispatch.child_resume_parent is not None
                and self.__is_explicitly_stopped(dispatch.child_resume_parent, dispatch.path_pair_id)
                and self.__model_builder.get_remote_resume_source_identity(dispatch.name, dispatch.path_pair_id)
                    == dispatch.child_resume_source_identity
                and self.__allow_file_resume(file_id, False, dispatch.child_resume_source_identity)
                and guarded.boundary.run_if_scope_current()
                and not self.__lftp_executor_closing
                and (deadline is None or time.monotonic() < deadline)
            )

    def __lftp_operation_is_current(self, operation: _LftpOperation) -> bool:
        return operation.file_id is None or (
            self.__lftp_operation_sequences.get(operation.file_id, 0) == operation.operation_sequence
        )

    def __child_census_roots(self) -> dict:
        pairs = self.__path_pairs_by_id
        roots = {key: (getattr(pair, "remote_path", None), self.__get_staging_path(key))
                 for key, pair in pairs.items()}
        if not roots:
            roots = {None: (self.__legacy_remote_path, self.__staging_path)}
        if any(not isinstance(remote, str) or not posixpath.isabs(remote) or
               not isinstance(staging, str) or not posixpath.isabs(staging)
               for remote, staging in roots.values()):
            raise ValueError("Incomplete child census roots")
        return {key: (posixpath.normpath(remote), posixpath.normpath(staging))
                for key, (remote, staging) in roots.items()}

    def __observe_child_resume_census(self, statuses: object, healthy: object, complete: object) -> None:
        """Advance only receipts with an attributable running job then complete absence."""
        intents = getattr(self, "_Controller__accepted_child_resumes", None)
        if not isinstance(intents, dict) or not intents:
            return
        try:
            roots = self.__child_census_roots()
        except Exception:
            intents.clear()
            return
        inventory = _child_census_inventory(statuses, roots) if healthy is True and complete is True else None
        for file_id, dispatch in tuple(intents.items()):
            matches = _child_census_matches_from_inventory(inventory, dispatch.name, dispatch.path_pair_id) \
                if inventory is not None and dispatch.path_pair_id in roots else None
            if matches is None or self.__lftp_operation_sequences.get(file_id) != dispatch.operation_sequence or \
                    time.monotonic() - dispatch.accepted_at_monotonic > 3600:
                intents.pop(file_id, None)
                continue
            if dispatch.child_resume_phase == "admitted":
                if len(matches) == 1 and matches[0].type in (LftpJobStatus.Type.GET, LftpJobStatus.Type.PGET):
                    identity = (matches[0].id, matches[0].type.value)
                    if dispatch.child_resume_job is not None and dispatch.child_resume_job != identity:
                        intents.pop(file_id, None)
                        continue
                    dispatch.child_resume_job = identity
                    if matches[0].state == LftpJobStatus.State.RUNNING:
                        dispatch.child_resume_phase = "running"
                elif matches:
                    intents.pop(file_id, None)
            elif dispatch.child_resume_phase == "running":
                if not matches:
                    dispatch.child_resume_phase = "retired"
                    dispatch.child_resume_retired_at = datetime.now()
                elif len(matches) != 1 or matches[0].state != LftpJobStatus.State.RUNNING or \
                        (matches[0].id, matches[0].type.value) != dispatch.child_resume_job:
                    intents.pop(file_id, None)
            elif matches:
                intents.pop(file_id, None)

    def __accept_child_resume(self, file_id: str, dispatch: Optional[PendingQueueDispatch]) -> None:
        """Retain only an accepted, still-current explicit child Queue in memory."""
        if not isinstance(dispatch, PendingQueueDispatch) or dispatch.child_resume_parent is None or \
                type(dispatch.child_resume_parent_epoch) is not int or \
                dispatch.child_resume_source_identity is None:
            return
        epochs = getattr(self, "_Controller__transfer_lifecycle_epochs", {})
        parent_id = ModelFile.build_file_id(dispatch.child_resume_parent, dispatch.path_pair_id)
        if (self.__lftp_operation_sequences.get(file_id, 0) != dispatch.operation_sequence or
                self.__queue_dispatch_pending().get(file_id) is not dispatch or
                epochs.get(parent_id, 0) != dispatch.child_resume_parent_epoch or
                getattr(self, "_Controller__path_pair_refresh_generation", None) != dispatch.child_resume_refresh_generation or
                not self.__is_explicitly_stopped(dispatch.child_resume_parent, dispatch.path_pair_id)):
            return
        tokens = getattr(self, "_Controller__scan_authority_tokens", {})
        local_tokens = tokens.get("local") if isinstance(tokens, dict) else None
        remote_tokens = tokens.get("remote") if isinstance(tokens, dict) else None
        local = local_tokens.get(dispatch.path_pair_id) if isinstance(local_tokens, dict) else None
        remote = remote_tokens.get(dispatch.path_pair_id) if isinstance(remote_tokens, dict) else None
        if local is None:
            # A sibling scan error at startup can leave the pair without an
            # acknowledgement. An exact parent proof supplies the generation
            # floor. Finalization still requires a newer, post-retirement scan.
            try:
                root = self.__model.get_file(parent_id)
            except ModelError:
                return
            root_proof = self.__current_local_root_scan_proof(root)
            if root_proof is None:
                return
            local = root_proof[1:]
        if not all(isinstance(token, tuple) and len(token) == 2 and type(token[0]) is str and
                   bool(token[0]) and type(token[1]) is int for token in (local, remote)):
            return
        dispatch.child_resume_scan_tokens = (local, remote)
        dispatch.child_resume_accepted_at = datetime.now()
        intents = getattr(self, "_Controller__accepted_child_resumes", None)
        if not isinstance(intents, dict):
            intents = {}
            self.__accepted_child_resumes = intents
        now = time.monotonic()
        for old_id, old in tuple(intents.items()):
            if now - old.accepted_at_monotonic > 3600:
                intents.pop(old_id, None)
        if len(intents) >= 1024 and file_id not in intents:
            intents.pop(min(intents, key=lambda key: intents[key].accepted_at_monotonic), None)
        intents[file_id] = dispatch

    def __invalidate_child_resumes_for(self, file: ModelFile) -> None:
        """A later control supersedes matching accepted and pending child intent."""
        path = file.full_path
        pair_id = file.path_pair_id
        if not isinstance(path, str):
            return
        accepted = getattr(self, "_Controller__accepted_child_resumes", {})
        pending = getattr(self, "_Controller__pending_queue_dispatches", {})
        for mapping in (accepted, pending):
            if not isinstance(mapping, dict):
                continue
            for child_id, dispatch in tuple(mapping.items()):
                if (not isinstance(dispatch, PendingQueueDispatch) or dispatch.path_pair_id != pair_id or
                        not isinstance(dispatch.name, str)):
                    continue
                if dispatch.name == path or dispatch.name.startswith(path.rstrip("/") + "/"):
                    dispatch.child_resume_parent = None
                    if mapping is accepted:
                        mapping.pop(child_id, None)

    def __invalidate_child_resumes_for_command(self, command: "Controller.Command") -> None:
        """A dequeued control supersedes even if model resolution later fails."""
        if getattr(getattr(command, "action", None), "name", None) not in {
                "QUEUE", "STOP", "DELETE_LOCAL", "DELETE_REMOTE"}:
            return
        accepted = getattr(self, "_Controller__accepted_child_resumes", {})
        pending = getattr(self, "_Controller__pending_queue_dispatches", {})
        for mapping in (accepted, pending):
            if not isinstance(mapping, dict):
                continue
            for child_id, dispatch in tuple(mapping.items()):
                if not isinstance(dispatch, PendingQueueDispatch) or not isinstance(dispatch.child_resume_parent, str):
                    continue
                boundary = _ChildPublicationBoundary(self, dispatch.child_resume_parent,
                                                       dispatch.name, dispatch.path_pair_id)
                if boundary._overlaps(command):
                    dispatch.child_resume_parent = None
                    if mapping is accepted:
                        mapping.pop(child_id, None)

    def __child_resume_root_proof(
            self, root: str, pair_id: Optional[str], dispatch: PendingQueueDispatch,
    ) -> Optional[tuple[SystemFile, str, int, datetime]]:
        """Return the exact post-retirement root witness for a stopped child receipt."""
        baseline = dispatch.child_resume_scan_tokens
        retired = dispatch.child_resume_retired_at
        if (not isinstance(baseline, tuple) or len(baseline) != 2 or
                not isinstance(baseline[0], tuple) or len(baseline[0]) != 2 or
                not isinstance(retired, datetime)):
            return None
        try:
            parent_id = ModelFile.build_file_id(root, pair_id)
            parent = self.__model.get_file(parent_id)
            proof = self.__current_local_root_scan_proof(parent)
            if not isinstance(proof, tuple) or len(proof) != 3:
                return None
            source, session, generation = proof
            scanner = self.__local_scan_process
            if (session != baseline[0][0] or type(generation) is not int or
                    type(baseline[0][1]) is not int or generation <= baseline[0][1] or
                    scanner.session_token != session or scanner.generation != generation):
                return None
            current = self.__progressive_local_scan_state.current_root_scan_source_with_started_at(
                pair_id, root, session, generation,
            )
            if (not isinstance(current, tuple) or len(current) != 2 or current[0] is not source or
                    not isinstance(current[1], datetime) or current[1].tzinfo is not None or
                    current[1] > datetime.now() or current[1] <= retired):
                return None
            return source, session, generation, current[1]
        except Exception:
            return None

    def _has_retired_child_resume_route(
            self, root: str, child: str, pair_id: Optional[str],
    ) -> bool:
        """Route only an exact retired manual child receipt to the guarded finalizer."""
        dispatch = getattr(self, "_Controller__accepted_child_resumes", {}).get(
            ModelFile.build_file_id(child, pair_id),
        )
        return (isinstance(dispatch, PendingQueueDispatch) and
                dispatch.child_resume_parent == root and dispatch.name == child and
                dispatch.path_pair_id == pair_id and dispatch.child_resume_phase == "retired" and
                self.__is_explicitly_stopped(root, pair_id))

    def __child_resume_current(
            self, root: str, child: str, pair_id: Optional[str], dispatch: PendingQueueDispatch,
            *, require_candidate: bool,
    ) -> bool:
        """Fail closed unless accepted child ownership and source proof remain current."""
        file_id = ModelFile.build_file_id(child, pair_id)
        parent_id = ModelFile.build_file_id(root, pair_id)
        intents = getattr(self, "_Controller__accepted_child_resumes", {})
        epochs = getattr(self, "_Controller__transfer_lifecycle_epochs", {})
        pending = getattr(self, "_Controller__pending_queue_dispatches", {})
        deferred = getattr(self, "_Controller__deferred_queue_intents", {})
        command_pending = getattr(self, "_Controller__pending_command_dispatch_file_ids", set())
        statuses = getattr(self, "_Controller__last_lftp_statuses", None)
        census = getattr(self, "_Controller__private_status_census_snapshot", None)
        expires = getattr(self, "_Controller__lftp_status_cache_expires_at", None)
        if (not isinstance(intents, dict) or intents.get(file_id) is not dispatch or
                dispatch.child_resume_parent != root or dispatch.name != child or dispatch.path_pair_id != pair_id or
                self.__lftp_operation_sequences.get(file_id, 0) != dispatch.operation_sequence or
                epochs.get(parent_id, 0) != dispatch.child_resume_parent_epoch or
                getattr(self, "_Controller__path_pair_refresh_generation", None) != dispatch.child_resume_refresh_generation or
                not self.__is_explicitly_stopped(root, pair_id) or self.__is_explicitly_stopped(child, pair_id) or
                not isinstance(pending, dict) or file_id in pending or
                not isinstance(deferred, dict) or file_id in deferred or
                not isinstance(command_pending, set) or file_id in command_pending or statuses is None or
                pair_id not in self.__reconciled_remote_path_pair_ids or
                getattr(self.__lftp, "last_status_poll_healthy", False) is not True or
                getattr(self, "_Controller__lftp_status_poll_retry_active", False) or
                not isinstance(census, tuple) or len(census) != 5 or not isinstance(census[0], tuple) or
                census[1] is not True or census[2] is not True or
                census[3] != getattr(self, "_Controller__progress_publication_epoch", 0) or
                not isinstance(expires, datetime) or datetime.now() > expires):
            return False
        baseline = dispatch.child_resume_scan_tokens
        tokens = getattr(self, "_Controller__scan_authority_tokens", {})
        if not isinstance(baseline, tuple) or len(baseline) != 2 or not isinstance(tokens, dict):
            return False
        local = tokens.get("local", {}).get(pair_id)
        remote = tokens.get("remote", {}).get(pair_id)
        previous = baseline[0]
        pair_local = pair_id in self.__reconciled_local_path_pair_ids
        root_proof = None if pair_local else self.__child_resume_root_proof(root, pair_id, dispatch)
        if ((pair_local and (not isinstance(local, tuple) or len(local) != 2 or
                             local[0] != previous[0] or type(local[1]) is not int or
                             local[1] <= previous[1])) or
                (not pair_local and root_proof is None) or
                not isinstance(remote, tuple) or len(remote) != 2 or not isinstance(remote[0], str) or
                not remote[0] or type(remote[1]) is not int or
                dispatch.child_resume_phase != "retired" or
                not isinstance(dispatch.child_resume_retired_at, datetime) or
                time.monotonic() - dispatch.accepted_at_monotonic > 3600):
            return False
        matches = _child_census_matches(statuses, self.__child_census_roots(), child, pair_id)
        if matches != [] or self.__model_builder.get_remote_resume_source_identity(child, pair_id) != \
                dispatch.child_resume_source_identity:
            return False
        builder = self.__model_builder
        local_scanner = getattr(self, "_Controller__local_scan_process", None)
        session = getattr(local_scanner, "session_token", None)
        generation = getattr(local_scanner, "generation", None)
        accumulator = getattr(self, "_Controller__progressive_local_scan_state", None)
        read_source = getattr(accumulator, "current_root_scan_source_with_started_at", None)
        if (type(session) is not str or not session or type(generation) is not int or
                (pair_local and local != (session, generation)) or not callable(read_source)):
            return False
        source = read_source(pair_id, root, session, generation)
        if (not isinstance(source, tuple) or len(source) != 2 or
                not isinstance(source[1], datetime) or source[1].tzinfo is not None or
                source[1] > datetime.now() or source[1] <= dispatch.child_resume_retired_at or
                builder.has_current_local_root_scan_proof(parent_id, session, generation,
                                                          expected_source=source[0]) is not True):
            return False
        if require_candidate:
            relative = child[len(root) + 1:]
            if builder.get_finalizable_staging_leaf_candidate_reason(parent_id, relative) != "match":
                return False
        return True

    def __child_resume_receipt(self, child: str, pair_id: Optional[str], dispatch: PendingQueueDispatch) -> tuple:
        """Snapshot already-validated ownership and scan witnesses before copy."""
        tokens = self.__scan_authority_tokens
        scanner = self.__local_scan_process
        return (
            self.__private_status_census_snapshot, self.__last_lftp_statuses,
            self.__lftp_status_cache_expires_at, self.__progress_publication_epoch,
            tokens["local"].get(pair_id), tokens["remote"][pair_id],
            scanner.session_token, scanner.generation, dispatch.child_resume_retired_at,
            pair_id not in self.__reconciled_local_path_pair_ids,
            None if pair_id in self.__reconciled_local_path_pair_ids else
            self.__child_resume_root_proof(dispatch.child_resume_parent, pair_id, dispatch),
        )

    def __child_resume_receipt_current(
            self, root: str, child: str, pair_id: Optional[str],
            dispatch: PendingQueueDispatch, receipt: tuple,
    ) -> bool:
        """Recheck bounded identities under the publication lock without a census walk."""
        file_id = ModelFile.build_file_id(child, pair_id)
        parent_id = ModelFile.build_file_id(root, pair_id)
        (census, statuses, expires, epoch, local_token, remote_token,
         session, generation, retired_at, root_mode, root_proof) = receipt
        tokens = self.__scan_authority_tokens
        scanner = self.__local_scan_process
        if (self.__accepted_child_resumes.get(file_id) is not dispatch or
                self.__lftp_operation_sequences.get(file_id, 0) != dispatch.operation_sequence or
                self.__transfer_lifecycle_epochs.get(parent_id, 0) != dispatch.child_resume_parent_epoch or
                self.__path_pair_refresh_generation != dispatch.child_resume_refresh_generation or
                self.__private_status_census_snapshot is not census or self.__last_lftp_statuses is not statuses or
                self.__lftp_status_cache_expires_at != expires or datetime.now() > expires or
                self.__progress_publication_epoch != epoch or
                tokens["local"].get(pair_id) != local_token or tokens["remote"].get(pair_id) != remote_token or
                dispatch.child_resume_phase != "retired" or dispatch.child_resume_retired_at != retired_at or
                time.monotonic() - dispatch.accepted_at_monotonic > 3600 or
                scanner.session_token != session or scanner.generation != generation or
                file_id in self.__pending_queue_dispatches or file_id in self.__deferred_queue_intents or
                file_id in self.__pending_command_dispatch_file_ids or
                pair_id not in self.__reconciled_remote_path_pair_ids or
                getattr(self.__lftp, "last_status_poll_healthy", False) is not True or
                getattr(self, "_Controller__lftp_status_poll_retry_active", False)):
            return False
        if root_mode:
            current_proof = self.__child_resume_root_proof(root, pair_id, dispatch)
            if (root_proof is None or current_proof is None or current_proof[0] is not root_proof[0] or
                    current_proof[1:] != root_proof[1:]):
                return False
        elif pair_id not in self.__reconciled_local_path_pair_ids:
            return False
        source = self.__progressive_local_scan_state.current_root_scan_source_with_started_at(
            pair_id, root, session, generation,
        )
        return (isinstance(source, tuple) and len(source) == 2 and
                isinstance(source[1], datetime) and source[1] > retired_at and
                self.__model_builder.has_current_local_root_scan_proof(
                    parent_id, session, generation, expected_source=source[0],
                ) is True)

    def __download_start_lifecycle_snapshot(
            self, file_id: str
    ) -> Optional[DownloadStartLifecycleEntry]:
        with self.__download_start_lock:
            return self.__download_start_state.get(file_id)

    def __publish_accepted_queue(
            self, file: ModelFile, command: Command, operation_sequence: int,
            stopped_marked: bool, is_new_transfer_lifecycle: bool,
    ) -> None:
        # A successful Queue changes the transfer state even
        # when the previous idle poll is still within its
        # cooldown.  Retire that cached deadline so the next
        # model update observes the new LFTP state promptly.
        self.__next_lftp_status_poll_at = None
        self.__lftp_idle_status_authoritative = False
        # If the prior acknowledgement was never observable,
        # this successful explicit retry resets the bounded
        # ambiguity window. Beyond that window Queue is
        # intentionally at-least-once: LFTP acknowledgement is
        # not transactional with controller model observation.
        if is_new_transfer_lifecycle:
            self.__persist.move_failure_counts.pop(file.file_id, None)
            self._reset_move_retry_rebuild_gate(file.file_id)
            self.__move_retry_due.pop(file.file_id, None)
            self.__deferred_move_file_ids.discard(file.file_id)
            self.__consume_pending_completion_transaction(file.file_id)
            self.__model_builder.set_move_failed_files({
                file_id for file_id, count in self.__persist.move_failure_counts.items()
                if count >= Controller.__MAX_MOVE_FAILURES
            })
            self.__arm_download_start_lifecycle(
                file.file_id,
                file.full_path,
                file.path_pair_id,
                is_resume=stopped_marked,
            )
        Controller.__clear_persist_key(
            self.__persist.stopped_file_names,
            file.full_path,
            file.path_pair_id
        )
        descendant_stop_markers_cleared = 0
        if file.is_dir and getattr(command, "origin", "manual") == "manual":
            descendant_stop_markers_cleared = self.__clear_stopped_subtree(file)
            writer = getattr(self, "_Controller__persist_controller_state", None)
            if writer is not None and (stopped_marked or descendant_stop_markers_cleared) and \
                    file.file_id in getattr(self.__persist, "folder_resume_intents", {}):
                try:
                    writer()
                except (OSError, ValueError, TypeError):
                    self.logger.warning("Could not save folder restart after clearing Stop markers", exc_info=True)
        self.__record_transfer_stop_breadcrumb(
            file.file_id,
            source="queue",
            marker_before=stopped_marked,
            marker_after=self.__has_persist_key(
                self.__persist.stopped_file_names,
                file.full_path,
                file.path_pair_id,
            ),
            backend_outcome=(
                "pending" if self.__uses_async_lftp_owner() else "success"
            ),
            marker_observed=self.__has_persist_key(
                self.__persist.stopped_file_names,
                file.full_path,
                file.path_pair_id,
            ),
            operation_sequence=operation_sequence,
            descendant_stop_markers_cleared=descendant_stop_markers_cleared,
            rejection_reason="none",
            message="transfer_stop_queue_marker_clear",
        )
        if is_new_transfer_lifecycle:
            self.__reset_settled_retirement(file.full_path, file.path_pair_id)
            # A genuinely new queue invalidates all final-move
            # identity from the prior transfer lifecycle.
            final_move_marker_before = file.file_id in self.__persist.final_move_succeeded_file_names
            lifecycle_epoch_before = getattr(
                self, "_Controller__transfer_lifecycle_epochs", {}
            ).get(file.file_id)
            self.__persist.final_move_succeeded_file_names.discard(file.file_id)
            self.__advance_transfer_lifecycle(file.file_id, queued_file=file)
            final_move_marker_after = file.file_id in self.__persist.final_move_succeeded_file_names
            lifecycle_epoch_after = getattr(
                self, "_Controller__transfer_lifecycle_epochs", {}
            ).get(file.file_id)
            _record_fractional_queue_trace(
                self, file.file_id, "queue_lifecycle_reset", lambda: {
                    "schema": _QUEUE_LIFECYCLE_RESET_TRACE_SCHEMA,
                    "phase": "lifecycle_reset",
                    "outcome": "accepted",
                    "reason": "new_transfer_lifecycle",
                    "marker_name": "final_move_succeeded",
                    "target_correlation": "child:{}".format(
                        opaque_trace_correlation(file.file_id)
                    ),
                    "marker_before": final_move_marker_before,
                    "marker_after": final_move_marker_after,
                    "transfer_lifecycle_epoch_before": (
                        lifecycle_epoch_before
                        if type(lifecycle_epoch_before) is int and
                        0 <= lifecycle_epoch_before <= _QUEUE_TRACE_MAX_EPOCH
                        else None
                    ),
                    "transfer_lifecycle_epoch_after": (
                        lifecycle_epoch_after
                        if type(lifecycle_epoch_after) is int and
                        0 <= lifecycle_epoch_after <= _QUEUE_TRACE_MAX_EPOCH
                        else None
                    ),
                }, flow_id=_fractional_queue_flow_id(
                    self, file.file_id, operation_sequence,
                ),
            )
            getattr(self, "_Controller__current_process_final_publication_file_ids", set()).discard(file.file_id)
            self._sync_final_move_succeeded_files_to_model()

    def __restore_failed_queue_lifecycle(
            self,
            file_id: str,
            previous: Optional[DownloadStartLifecycleEntry],
    ) -> None:
        # Queue admission arms an eligible entry after submit.  On a current
        # worker failure, remove that newly-created eligibility so a retry can
        # arm a fresh lifecycle.  Preserve older suppressed/notified state.
        with self.__download_start_lock:
            if previous is not None and previous.state != "eligible":
                self.__download_start_state[file_id] = previous
            else:
                self.__download_start_state.pop(file_id, None)

    def __restore_failed_stop_lifecycle(
            self,
            file_id: str,
            previous: Optional[DownloadStartLifecycleEntry],
    ) -> None:
        if previous is None:
            return
        with self.__download_start_lock:
            self.__download_start_state[file_id] = previous

    def __record_transfer_stop_breadcrumb(
            self,
            file_id: Optional[str],
            *,
            source: str,
            marker_before: bool,
            marker_after: bool,
            backend_outcome: str,
            marker_observed: Optional[bool] = None,
            operation_sequence: Optional[int] = None,
            descendant_stop_markers_cleared: Optional[int] = None,
            rejection_reason: str = "none",
            message: str = "transfer_stop_transition",
            stop_poll_correlation: Optional[str] = None,
    ) -> None:
        """Record identity-free Stop/Queue marker ordering evidence."""
        breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
        level = "warning" if source == "rollback" else "info"
        if not _breadcrumb_effectively_enabled(
                breadcrumb_trace, _TRANSFER_STOP_TRACE_CATEGORY, level,
        ):
            return
        if source not in _TRANSFER_STOP_TRACE_SOURCES or \
                backend_outcome not in _TRANSFER_STOP_TRACE_OUTCOMES or \
                rejection_reason not in _TRANSFER_STOP_TRACE_REASONS:
            return
        try:
            # Correlation and all diagnostic payload work stay behind the
            # complete category/level gate.  The file identity is never
            # passed to the collector; only a process-local opaque digest is.
            operation_correlation = None
            if isinstance(file_id, str):
                correlation_seed = file_id
                if type(operation_sequence) is int and operation_sequence > 0:
                    correlation_seed = "{}:{}".format(file_id, operation_sequence)
                    operation_correlation = opaque_trace_correlation(correlation_seed)
                else:
                    operation_correlation = opaque_trace_correlation(correlation_seed)
            details = {
                "schema": _TRANSFER_STOP_TRACE_SCHEMA,
                "transition_source": source,
                "marker_before": bool(marker_before),
                "marker_after": bool(marker_after),
                "backend_outcome": backend_outcome,
                "marker_observed": (
                    marker_observed if isinstance(marker_observed, bool) else None
                ),
                "operation_correlation": operation_correlation,
                "operation_sequence": (
                    operation_sequence
                    if type(operation_sequence) is int and operation_sequence > 0
                    else None
                ),
                "rejection_reason": rejection_reason,
            }
            if type(descendant_stop_markers_cleared) is int and \
                    0 <= descendant_stop_markers_cleared <= 2_147_483_647:
                details["descendant_stop_markers_cleared"] = descendant_stop_markers_cleared
            self.__record_breadcrumb(
                stage="transfer_stop",
                message=message,
                details=details,
                event_type="state_transition",
                corr_id=(
                    "transfer-stop:{}".format(operation_correlation)
                    if operation_correlation is not None
                    else "transfer-stop:aggregate"
                ),
                flow_id=(stop_poll_correlation if isinstance(stop_poll_correlation, str) and
                         re.fullmatch(r"lftp-poll:[0-9a-f]{16}", stop_poll_correlation) else None),
                trace_scope="flow" if operation_correlation is not None else "aggregate",
                category=_TRANSFER_STOP_TRACE_CATEGORY,
                level=level,
            )
        except Exception:
            # Diagnostics must never affect marker/lifecycle or backend work.
            self.logger.debug("Ignoring transfer Stop breadcrumb failure", exc_info=True)

    def __notify_stop_callbacks(self, callbacks: Sequence[StopCallback], success: bool,
                                message: str = "", status: int = 409) -> None:
        for callback in callbacks:
            try:
                if success:
                    callback.on_success()
                else:
                    callback.on_failure(message, status)
            except Exception:
                self.logger.warning("Stop callback failed", exc_info=True)

    def __settle_stop_callbacks(self, operation: _LftpOperation, success: bool,
                                message: str = "", status: int = 409) -> None:
        stop = operation.stop
        callbacks = stop.take_callbacks() if stop is not None else None
        if callbacks is None:
            return
        if success and stop is not None and stop.pending_completion and operation.file_id is not None:
            try:
                self.__consume_pending_completion_transaction(operation.file_id)
            except Exception:
                self.logger.exception("Unable to finalize stopped completion transaction")
                success, message, status = False, "Stop outcome could not be finalized", 500
        self.__notify_stop_callbacks(callbacks, success, message, status)

    def __finish_immediate_stop(self, command: Command, file: ModelFile,
                                mode: Optional[str] = None) -> None:
        self.__validate_process.clear(file.file_id)
        self.__notify_stop_callbacks(command.callbacks, True)
        details = {"command": "STOP", "lifecycle_phase": "dispatch", "completion": "accepted"}
        if mode is not None:
            details["mode"] = mode
        self.__record_command_breadcrumb(command, "command_finished", details, file=file)

    def __finish_deferred_stop(self, intent: DeferredQueueIntent, command: Optional[Command] = None,
                               file: Optional[ModelFile] = None) -> None:
        self.__notify_deferred_queue_failure(intent, "stopped")
        stop = intent.stop_settlement
        if stop is None:
            return
        callbacks = stop.take_callbacks() or []
        epochs = getattr(self, "_Controller__transfer_lifecycle_epochs", {})
        if stop.refresh_generation != getattr(self, "_Controller__path_pair_refresh_generation", None) or \
                stop.lifecycle_epoch != epochs.get(intent.file_id, 0) or \
                getattr(self, "_Controller__path_pair_refresh_requested", False):
            self.__notify_stop_callbacks(callbacks, False, "Stop was superseded", 409)
            return
        self.__record_transfer_stop_breadcrumb(
            intent.file_id, source="stop", marker_before=stop.marker_before,
            marker_after=True, backend_outcome="success", marker_observed=True,
            rejection_reason="none", message="transfer_stop_marker_transition",
        )
        if command is not None and file is not None:
            self.__finish_immediate_stop(command, file)
        else:
            self.__validate_process.clear(intent.file_id)
            self.__notify_stop_callbacks(callbacks, True)

    def __expire_stop_observation(self, operation: _LftpOperation) -> None:
        if operation.pending_dispatch is not None and operation.file_id is not None:
            pending = self.__queue_dispatch_pending()
            pending.setdefault(operation.file_id, operation.pending_dispatch)
        self.__settle_stop_callbacks(operation, False, "Stop outcome remains unknown; retry Stop", 504)

    def __settle_stops_from_snapshot(self, rows: tuple, healthy: bool,
                                     epoch: int, membership_complete: object) -> None:
        if healthy is not True or membership_complete is not True or not isinstance(rows, tuple):
            return
        census = None
        census_bound = False
        for operation in getattr(self, "_Controller__lftp_operations", []):
            stop = getattr(operation, "stop", None)
            if stop is None or not stop.waiting or stop.callbacks is None:
                continue
            if not self.__lftp_operation_is_current(operation):
                self.__settle_stop_callbacks(operation, False, "Stop was superseded", 409)
                continue
            if stop.expired(time.monotonic()):
                self.__expire_stop_observation(operation)
                continue
            if stop.epoch is None or epoch < stop.epoch:
                continue
            if not rows:
                self.__settle_stop_callbacks(operation, True)
                continue
            if not census_bound:
                pairs = getattr(self, "_Controller__path_pairs_by_id", None)
                if isinstance(pairs, dict):
                    roots = {pair_id: (getattr(pair, "remote_path", None), self.__get_staging_path(pair_id))
                             for pair_id, pair in pairs.items()}
                    census = StopCensus.bind(rows, roots)
                census_bound = True
            if census is not None and census.proves_absence(stop):
                self.__settle_stop_callbacks(operation, True)

    def __drain_lftp_operations(self) -> None:
        failed_sequences = getattr(self, "_Controller__lftp_failed_operation_sequences", None)
        if not isinstance(failed_sequences, set):
            failed_sequences = self.__lftp_failed_operation_sequences = set()
        actions = LftpSettlementActions(
            is_current=self.__lftp_operation_is_current,
            read_pending=lambda file_id: self.__pending_queue_dispatches.get(file_id),
            read_dispatch=Controller.__lftp_completion_dispatch,
            executor_closing=lambda: self.__lftp_executor_closing,
            invalidate_queue_status=lambda: self.__invalidate_lftp_status_for_queue(),
            report=partial(Controller.__report_lftp_completion, self),
            publish_guarded=partial(Controller.__publish_lftp_guarded_queue, self),
            reject_guarded=partial(Controller.__reject_lftp_guarded_queue, self),
            accept_child=partial(Controller.__retain_lftp_child_resume, self),
            schedule_stop_poll=partial(Controller.__schedule_lftp_stop_poll, self),
            begin_stop_poll=partial(Controller.__begin_lftp_stop_poll, self),
            expire_stop=lambda operation: self.__expire_stop_observation(operation),
            settle_stop=lambda operation, success, message, status: self.__settle_stop_callbacks(
                operation, success, message, status,
            ),
            rollback=partial(Controller.__rollback_lftp_operation, self),
        )
        self.__lftp_operations, retired = drain_lftp_operations(
            getattr(self, "_Controller__lftp_operations", []), failed_sequences, actions,
        )
        for operation, completion in retired:
            dispatch = Controller.__lftp_completion_dispatch(operation)
            if (dispatch is not None and dispatch.final_folder is not None and completion.definitively_accepted
                    and self.__pending_queue_dispatches.get(operation.file_id) is dispatch
                    and self.__lftp_operation_is_current(operation)):
                dispatch.final_folder.acknowledged = True
            recorder = self.__incoming_recovery_flow_recorder(operation.file_id, operation.operation_sequence, create=False)
            if recorder is not None:
                recorder("operation_retired", completion.retirement_trace())

    @staticmethod
    def __lftp_completion_dispatch(operation: _LftpOperation) -> Optional[PendingQueueDispatch]:
        dispatch = getattr(operation, "pending_dispatch", None)
        return dispatch if isinstance(dispatch, PendingQueueDispatch) else None

    def __report_lftp_completion(self, operation: _LftpOperation, completion: LftpCompletion,
                                 authority: Optional[_QueueStagingAuthority]) -> None:
        action, file_id = operation.action, getattr(operation, "file_id", None)
        if completion.error is not None:
            self.logger.warning("Asynchronous lftp %s failed: %s", action, completion.error)
        if authority is not None:
            self.logger.info("Folder Queue declined before download: %s", authority.value)
        flow_id = _fractional_queue_flow_id(self, file_id, operation.operation_sequence) \
            if action == "queue" and isinstance(file_id, str) else None
        self.__record_lftp_executor_observation(
            getattr(operation, "executor_correlation", None), action, "harvest", completion.outcome,
            error=completion.error, exception_family=None, flow_id=flow_id,
        )
        if file_id is None or action not in ("queue", "stop"):
            return
        marked = file_id in self.__persist.stopped_file_names
        if action == "stop" or marked:
            self.__record_transfer_stop_breadcrumb(
                file_id, source=action, marker_before=marked, marker_after=marked, marker_observed=marked,
                backend_outcome=completion.outcome if completion.failed else "success",
                operation_sequence=getattr(operation, "operation_sequence", None),
                rejection_reason=completion.rejection_reason,
                message="transfer_stop_backend_outcome" if action == "stop" else "transfer_stop_queue_backend_outcome",
            )
        if action == "queue":
            _record_fractional_queue_trace(self, file_id, "queue_future_outcome", completion.queue_trace, flow_id=flow_id)

    def __publish_lftp_guarded_queue(self, operation: _LftpOperation, dispatch: PendingQueueDispatch,
                                     guarded: _GuardedChildQueue | _GuardedStagingQueue, staged_folder: bool) -> None:
        file_id = operation.file_id
        assert file_id is not None
        if staged_folder and dispatch.folder_resume_intent is not None and \
                not self.__write_folder_resume_intent(file_id, dispatch.folder_resume_intent):
            dispatch.folder_resume_intent = None
        self.__publish_accepted_queue(
            guarded.file, guarded.command, operation.operation_sequence, guarded.stopped_marked, guarded.new_lifecycle,
        )
        if not staged_folder:
            Controller.__retain_lftp_child_resume(self, file_id, dispatch)
        self.__validate_process.clear(file_id)
        self.__record_command_breadcrumb(
            command=guarded.command, message="command_finished", file=guarded.file,
            details={"command": "QUEUE", "lifecycle_phase": "dispatch", "completion": "accepted"},
        )
        for index, callback in enumerate(guarded.command.callbacks):
            self.__record_queue_callback_trace(guarded.command, index, "success")
            try:
                callback.on_success()
            except Exception:
                self.logger.warning("Guarded Queue callback failed", exc_info=True)

    def __reject_lftp_guarded_queue(self, operation: _LftpOperation, dispatch: PendingQueueDispatch,
                                    guarded: _GuardedChildQueue | _GuardedStagingQueue,
                                    completion: LftpCompletion, message: str, status: int) -> None:
        if completion.failed and self.__pending_queue_dispatches.get(operation.file_id) is dispatch:
            self.__pending_queue_dispatches.pop(operation.file_id, None)
        self.__notify_queue_failure_callbacks(guarded.command, message, status)

    def __retain_lftp_child_resume(self, file_id: str, dispatch: PendingQueueDispatch) -> None:
        try:
            self.__accept_child_resume(file_id, dispatch)
        except Exception:
            self.logger.warning("Unable to retain child resume authority", exc_info=True)

    def __schedule_lftp_stop_poll(self, stop: StopSettlement) -> None:
        self.__next_lftp_status_poll_at = stop.observation_retry_at(
            self.__next_lftp_status_poll_at, getattr(self, "_Controller__lftp_status_future", None) is not None,
            getattr(self, "_Controller__lftp_status_poll_retry_seconds", 1), datetime.now(),
        )

    def __begin_lftp_stop_poll(self, stop: StopSettlement) -> None:
        now = time.monotonic()
        with self.__model_lock:
            self.__progress_publication_epoch = getattr(self, "_Controller__progress_publication_epoch", 0) + 1
            self.__retire_lftp_status_future_locked()
            stop.begin_observing(self.__progress_publication_epoch, now)
        self.__next_lftp_status_poll_at = None
        self.__lftp_idle_status_authoritative = False

    def __rollback_lftp_operation(self, operation: _LftpOperation, completion: LftpCompletion,
                                  predecessor_failed: bool) -> None:
        file_id, stop = getattr(operation, "file_id", None), getattr(operation, "stop", None)
        previous_lifecycle = getattr(operation, "download_start_lifecycle_before", None)
        if operation.action == "queue" and file_id is not None:
            pending = self.__queue_dispatch_pending()
            dispatch = pending.get(file_id)
            if dispatch is not None and dispatch.operation_sequence == operation.operation_sequence:
                pending.pop(file_id, None)
                if completion.outcome == "rejected" and dispatch.folder_resume_intent is not None:
                    self.__write_folder_resume_intent(file_id, None)
            self.__restore_failed_queue_lifecycle(file_id, previous_lifecycle)
            if file_id in getattr(self, "_Controller__startup_recovery_owners", ()):
                self.__retire_startup_folder_presentation(file_id)
        elif operation.action == "stop" and file_id is not None:
            stopped = self.__persist.stopped_file_names
            marker_before = file_id in stopped
            if stop is None or not stop.marker_before:
                stopped.discard(file_id)
            folder = stop.folder_resume if stop is not None else None
            if completion.outcome == "rejected" and folder is not None and not predecessor_failed:
                folder_id, identity = folder
                if folder_id not in self.__persist.folder_resume_intents:
                    self.__write_folder_resume_intent(folder_id, identity)
            if operation.pending_dispatch is not None and not predecessor_failed:
                self.__queue_dispatch_pending().setdefault(file_id, operation.pending_dispatch)
            self.__restore_failed_stop_lifecycle(file_id, previous_lifecycle)
            self.__record_transfer_stop_breadcrumb(
                file_id, source="rollback", marker_before=marker_before, marker_after=file_id in stopped,
                backend_outcome=completion.outcome, marker_observed=file_id in stopped,
                operation_sequence=getattr(operation, "operation_sequence", None),
                rejection_reason=completion.rejection_reason, message="transfer_stop_marker_rollback",
            )
        elif operation.action == "reconfigure":
            self.__restore_lftp_reconfigure_request()
        if stop is not None and stop.callbacks is not None:
            self.__settle_stop_callbacks(operation, False, *completion.stop_failure(operation.future.cancelled()))
        self.__next_lftp_status_poll_at = None
        self.__lftp_status_poll_correlation = None
        self.__lftp_idle_status_authoritative = False

    def __lftp_status_lineage_enabled(self) -> bool:
        """Check diagnostic policy before creating a poll correlation."""
        trace = getattr(getattr(self, "_Controller__context", None), "breadcrumb_trace", None)
        return any(
            _breadcrumb_effectively_enabled(trace, category, level)
            for category, level in (
                ("model.progress", "debug"),
                (ACTIVE_PROGRESS_TRACE_CATEGORY, "info"),
                ("transfer.lftp.status", "debug"),
                ("transfer.lftp.status", "warning"),
                ("transfer.lftp", "debug"),
                ("transfer.lftp", "warning"),
                ("completion.gate", "info"),
            )
        )

    def __lftp_status_poll_command_trace_enabled(self) -> bool:
        """Keep PTY phase tracing opt-in independently from model lineage."""
        trace = getattr(getattr(self, "_Controller__context", None), "breadcrumb_trace", None)
        return any(
            _breadcrumb_effectively_enabled(trace, "transfer.lftp.status", level)
            for level in ("debug", "warning")
        )

    def __begin_lftp_status_poll_lineage(self) -> Optional[str]:
        """Start one bounded, opaque lineage for a submitted PTY status poll."""
        if getattr(self.__lftp, "backend_name", "lftp") == "rclone":
            self.__lftp_status_poll_correlation = None
            return None
        if not self.__lftp_status_lineage_enabled():
            self.__lftp_status_poll_correlation = None
            return None
        self.__lftp_status_poll_correlation = "lftp-poll:{}".format(secrets.token_hex(8))
        return self.__lftp_status_poll_correlation

    def __record_lftp_status_poll_lineage(
            self, correlation: object, phase: str, details: Optional[dict[str, object]] = None,
    ) -> None:
        """Best-effort timing marker; never participates in LFTP ownership."""
        if not isinstance(correlation, str) or not correlation.startswith("lftp-poll:") or \
                len(correlation) != len("lftp-poll:") + 16 or \
                any(character not in "0123456789abcdef" for character in correlation[len("lftp-poll:"):]):
            return
        trace = getattr(getattr(self, "_Controller__context", None), "breadcrumb_trace", None)
        recorder = getattr(trace, "record_progress_lineage", None)
        if callable(recorder):
            try:
                recorder(correlation, phase, details)
            except Exception:
                pass

    def _take_lftp_status_poll_correlation(self) -> Optional[str]:
        """Consume the current diagnostic-only status poll lineage."""
        correlation = getattr(self, "_Controller__lftp_status_poll_correlation", None)
        self.__lftp_status_poll_correlation = None
        return correlation if isinstance(correlation, str) and correlation else None

    def _get_lftp_status_snapshot(self) -> Optional[tuple[list[LftpJobStatus], bool]]:
        """Return a completed snapshot, or None while the one PTY poll is in flight."""
        def completed_snapshot(statuses, healthy, correlation, disposition="accepted"):
            if disposition == "accepted":
                issue = getattr(self.__lftp, "last_transfer_issue", None)
                if isinstance(issue, TransferIssue):
                    status = self.__context.status.controller
                    if status.latest_transfer_issue != issue:
                        status.latest_transfer_issue = issue
            # Read immutable diagnostic scalars inside this completion; never a later poll's state.
            if disposition == "accepted":
                self.__status_diagnostic_snapshot = {
                    "statuses": statuses, "poll": correlation,
                    "membership_census": getattr(self, "_Controller__private_status_census_snapshot", None),
                    "accepted_monotonic_ns": time.monotonic_ns(),
                    "epoch": getattr(self, "_Controller__progress_publication_epoch", None),
                }
            try:
                from lftp.lftp import _record_lftp_status_poll_breadcrumb, _lftp_trace_count_bucket
                observation = getattr(self.__lftp, "_last_status_diagnostic_input", {})
                observation = observation if isinstance(observation, dict) else {}
                input_known = observation.get("poll_correlation") == correlation
                input_phase = observation.get("input_phase") if input_known else "unknown"
                parser_outcome = observation.get("parser_outcome") if input_known else "not_attempted"
                trace = getattr(getattr(self, "_Controller__context", None), "breadcrumb_trace", None)
                if not _breadcrumb_effectively_enabled(trace, "transfer.lftp.status", "info" if healthy else "warning"):
                    return (statuses, healthy)
                signature = (healthy, _lftp_trace_count_bucket(len(statuses)), input_phase, parser_outcome, disposition)
                if signature != getattr(self, "_Controller__status_snapshot_witness_signature", None):
                    _record_lftp_status_poll_breadcrumb(
                        getattr(getattr(self, "_Controller__context", None), "breadcrumb_trace", None),
                        correlation, "snapshot", process_alive=None, status_count=len(statuses), healthy=healthy,
                        input_phase=input_phase, parser_outcome=parser_outcome, snapshot_disposition=disposition,
                    )
                    self.__status_snapshot_witness_signature = signature
            except Exception:
                pass
            return (statuses, healthy)

        begin_lineage = getattr(self, "_Controller__begin_lftp_status_poll_lineage", None)
        record_lineage = getattr(self, "_Controller__record_lftp_status_poll_lineage", None)
        if not self.__uses_async_lftp_owner():
            self.__private_status_census_snapshot = None
            self.__positive_status_rows = None
            if callable(begin_lineage):
                correlation = begin_lineage()
            else:
                correlation = None
            if callable(record_lineage):
                record_lineage(correlation, "status_submit")
            try:
                if callable(record_lineage):
                    record_lineage(correlation, "status_start")
                if isinstance(self.__lftp, Lftp):
                    status_kwargs: dict[str, object] = {}
                    if isinstance(correlation, str) and self.__lftp_status_poll_command_trace_enabled():
                        status_kwargs["trace_poll_correlation"] = correlation
                    statuses = self.__lftp.status(**status_kwargs)
                else:
                    statuses = self.__lftp.status()
                if callable(record_lineage):
                    record_lineage(correlation, "status_finish")
            except Exception:
                # A failed synchronous poll has no completed snapshot for the
                # updater to consume, so do not let its lineage leak into a
                # later cached tick.
                self.__lftp_status_poll_correlation = None
                raise
            return completed_snapshot(list(statuses or []), bool(getattr(self.__lftp, "last_status_poll_healthy", True)), correlation)
        future = getattr(self, "_Controller__lftp_status_future", None)
        if future is None:
            self.__private_status_census_snapshot = None
            self.__positive_status_rows = None
            if callable(begin_lineage):
                correlation = begin_lineage()
            else:
                correlation = None
            if callable(record_lineage):
                record_lineage(correlation, "status_submit")
            # Narrow controller fixtures bind this snapshot seam without the
            # diagnostic helper.  Missing instrumentation must retain the
            # legacy, argument-free status poll rather than failing a poll.
            trace_enabled = getattr(
                self, "_Controller__lftp_status_poll_command_trace_enabled", None,
            )
            command_trace_enabled = bool(trace_enabled()) if callable(trace_enabled) else False
            def poll() -> tuple[list[LftpJobStatus], bool, bool, tuple, bool]:
                if callable(record_lineage):
                    record_lineage(correlation, "status_start")
                try:
                    positive = False
                    if isinstance(self.__lftp, Lftp):
                        status_kwargs: dict[str, object] = {}
                        if isinstance(correlation, str) and command_trace_enabled:
                            status_kwargs["trace_poll_correlation"] = correlation
                        statuses, healthy, census = self.__lftp._status_with_private_census(
                            settle_timed_out_reply=True, **status_kwargs,
                        )
                        positive = (statuses is not None and len(statuses) == 2 and
                                    self.__lftp._running_row_provenance(statuses) is
                                    LftpRunningRowProvenance.UNAMBIGUOUS)
                    else:
                        statuses = self.__lftp.status()
                        healthy = bool(getattr(self.__lftp, "last_status_poll_healthy", True))
                        census = False
                    rows = ()
                    if census or positive:
                        try:
                            rows = tuple((status.file_id, status.path_pair_id, status.remote_path,
                                          status.local_path, status.type, status.state,
                                          status.job_correlation) for status in statuses)
                        except Exception:
                            census = positive = False
                    if callable(record_lineage):
                        record_lineage(correlation, "status_finish")
                    return (list(statuses or []), healthy, census, rows, positive)
                except Exception:
                    if callable(record_lineage):
                        record_lineage(correlation, "status_finish", {"outcome": "exception"})
                    raise
            with self.__model_lock:
                submission_epoch = getattr(self, "_Controller__progress_publication_epoch", 0)
            if not self.__submit_lftp_operation("status", poll):
                self.__lftp_status_poll_correlation = None
                return None
            self.__lftp_status_future_correlation = correlation if isinstance(correlation, str) else None
            self.__lftp_status_future_publication_epoch = submission_epoch
            return None
        if not future.done():
            return None
        # Read before claiming the result. A reconfiguration can retire even
        # a completed future while this thread is outside the publication lock.
        error = None
        try:
            result = future.result()
            complete = len(result) in (4, 5) and result[2] is True
            rows, healthy = result[3] if complete else (), result[1]
        except Exception as exc:
            error = exc
        with self.__model_lock:
            if self.__lftp_status_future is not future:
                return None
            self.__lftp_status_future = None
            completed_correlation = getattr(self, "_Controller__lftp_status_future_correlation", None)
            self.__lftp_status_future_correlation = None
            submitted_epoch = getattr(self, "_Controller__lftp_status_future_publication_epoch", None)
            self.__lftp_status_future_publication_epoch = None
            epoch = getattr(self, "_Controller__progress_publication_epoch", 0)
            if submitted_epoch is None:
                submitted_epoch = epoch
            epoch_matches = submitted_epoch == epoch
            if epoch_matches and error is None:
                self.__private_status_census_snapshot = (rows, healthy, complete, epoch, completed_correlation)
                self.__positive_status_rows = (
                    _PositiveStatusRows(result[0], result[3], epoch)
                    if len(result) == 5 and healthy is True and result[4] is True else None
                )
        if not epoch_matches:
            self.__private_status_census_snapshot = None
            self.__positive_status_rows = None
            intents = getattr(self, "_Controller__accepted_child_resumes", None)
            if isinstance(intents, dict):
                intents.clear()
            completed_snapshot([], False, completed_correlation, "epoch_rejected")
            self.__lftp_status_poll_correlation = None
            return None
        if completed_correlation != getattr(self, "_Controller__lftp_status_poll_correlation", None):
            # The reference may have been retired by Queue/reconfigure. The
            # snapshot remains useful, but it must not consume a newer token.
            self.__lftp_status_poll_correlation = None
        try:
            if error is not None:
                raise error
            try:
                self.__observe_child_resume_census(result[0], result[1], complete)
            except Exception:
                # Receipt bookkeeping is optional and must not suppress Stop settlement.
                intents = getattr(self, "_Controller__accepted_child_resumes", None)
                if isinstance(intents, dict):
                    intents.clear()
                self.logger.warning("Unable to update child receipt from status census", exc_info=True)
            try:
                self.__settle_stops_from_snapshot(
                    self.__private_status_census_snapshot[0], result[1], submitted_epoch,
                    self.__private_status_census_snapshot[2],
                )
            except Exception:
                self.logger.warning("Unable to settle Stop from status census", exc_info=True)
            return completed_snapshot(result[0], result[1], completed_correlation)
        except Exception as exc:
            self.__private_status_census_snapshot = None
            self.__positive_status_rows = None
            intents = getattr(self, "_Controller__accepted_child_resumes", None)
            if isinstance(intents, dict):
                intents.clear()
            # A worker-side status exception must become an unhealthy poll,
            # not an exception escaping the controller loop.  The updater
            # applies its normal bounded retry cadence to this snapshot.
            self.logger.warning("Asynchronous lftp status poll failed: %s", exc)
            return (list(getattr(self, "_Controller__last_lftp_statuses", None) or []), False)

    def _lftp_status_authority_context(self, poll_due: bool) -> dict[str, object]:
        """Return bounded, identity-free Queue/LFTP poll authority context."""
        status_future = getattr(self, "_Controller__lftp_status_future", None)
        if status_future is None:
            status_future_state = "none"
        else:
            try:
                status_future_state = "done" if status_future.done() is True else "pending"
            except Exception:
                # A future that cannot report completion is still not a safe
                # basis for claiming that the status poll completed.
                status_future_state = "pending"

        pending_dispatch_count = 0
        lftp_queue_operation_pending_count = 0
        lftp_queue_operation_done_count = 0

        def collect_counts() -> None:
            nonlocal pending_dispatch_count
            nonlocal lftp_queue_operation_pending_count
            nonlocal lftp_queue_operation_done_count
            pending_dispatches = getattr(self, "_Controller__pending_queue_dispatches", None)
            if isinstance(pending_dispatches, dict):
                for dispatch in pending_dispatches.values():
                    if isinstance(dispatch, PendingQueueDispatch):
                        pending_dispatch_count += 1
                        if pending_dispatch_count >= _LFTP_STATUS_AUTHORITY_COUNT_LIMIT:
                            break

            operations = getattr(self, "_Controller__lftp_operations", None)
            if not isinstance(operations, list):
                return
            for operation in operations:
                if getattr(operation, "action", None) != "queue":
                    continue
                future = getattr(operation, "future", None)
                try:
                    completed = future is not None and future.done() is True
                except Exception:
                    completed = False
                if completed:
                    if lftp_queue_operation_done_count < _LFTP_STATUS_AUTHORITY_COUNT_LIMIT:
                        lftp_queue_operation_done_count += 1
                elif lftp_queue_operation_pending_count < _LFTP_STATUS_AUTHORITY_COUNT_LIMIT:
                    lftp_queue_operation_pending_count += 1
                if (
                    lftp_queue_operation_pending_count >= _LFTP_STATUS_AUTHORITY_COUNT_LIMIT
                    and lftp_queue_operation_done_count >= _LFTP_STATUS_AUTHORITY_COUNT_LIMIT
                ):
                    break

        work_state_lock = getattr(self, "_Controller__work_state_lock", None)
        if work_state_lock is None:
            collect_counts()
        else:
            with work_state_lock:
                collect_counts()
        return {
            "poll_due": bool(poll_due),
            "status_future_state": status_future_state,
            "queue_dispatch_pending_count": pending_dispatch_count,
            "lftp_queue_operation_pending_count": lftp_queue_operation_pending_count,
            "lftp_queue_operation_done_count": lftp_queue_operation_done_count,
        }

    def _lftp_statuses_with_pending_dispatches(
            self, statuses: list[LftpJobStatus]
    ) -> list[LftpJobStatus]:
        """Make accepted queue intent visible before LFTP can acknowledge its prompt."""
        result = list(statuses)
        seen = {status.file_id for status in result}
        for file_id, dispatch in self.__queue_dispatch_pending().items():
            if file_id in seen or self.__is_explicitly_stopped(dispatch.name, dispatch.path_pair_id):
                continue
            status = LftpJobStatus(
                -dispatch.operation_sequence,
                LftpJobStatus.Type.MIRROR if dispatch.is_dir else LftpJobStatus.Type.PGET,
                LftpJobStatus.State.QUEUED,
                dispatch.name,
                "",
            )
            status.path_pair_id = dispatch.path_pair_id
            path_pair = self.__get_path_pair(dispatch.path_pair_id)
            status.path_pair_name = path_pair.name if path_pair is not None else None
            result.append(status)
        return result

    def __get_enabled_path_pairs(self) -> List[PathPair]:
        if self.__context.path_pair_manager is None:
            return []
        return self.__context.path_pair_manager.get_enabled_pairs()

    def __resolve_runtime_fallback_paths(self, enabled_path_pairs: Sequence[PathPair]) -> tuple[str, str]:
        first_path_pair = enabled_path_pairs[0] if enabled_path_pairs else None
        local_path = first_path_pair.local_path if first_path_pair is not None else self.__configured_legacy_local_path
        remote_path = first_path_pair.remote_path if first_path_pair is not None else self.__configured_legacy_remote_path
        return (
            Controller.__require_runtime_path(local_path, "Lftp.local_path"),
            Controller.__require_runtime_path(remote_path, "Lftp.remote_path"),
        )

    def __apply_runtime_fallback_paths(self,
                                       local_path: str,
                                       remote_path: str,
                                       staging_path: str) -> None:
        """Apply the no-path-pair fallback consistently across collaborators."""
        self.__legacy_local_path = local_path
        self.__legacy_remote_path = remote_path
        self.__staging_path = staging_path
        self.__lftp.set_base_remote_dir_path(remote_path)
        self.__lftp.set_base_local_dir_path(staging_path)

        extract_process = getattr(self, "_Controller__extract_process", None)
        if extract_process is not None:
            controller_cfg = self.__context.config.controller
            extract_out_dir = local_path if getattr(controller_cfg, "use_local_path_as_extract_path", True) else \
                Controller.__require_runtime_path(controller_cfg.extract_path, "Controller.extract_path")
            extract_process.set_base_paths(
                out_dir_path=extract_out_dir,
                local_path=local_path,
                local_path_fallback=staging_path,
            )

        validate_process = getattr(self, "_Controller__validate_process", None)
        if validate_process is not None:
            validate_process.set_base_paths(local_path, remote_path)

    def __preflight_runtime_storage_roots(
            self,
            enabled_path_pairs: Sequence[PathPair],
            path_pair_staging_paths: Dict[str, str],
            fallback_local_path: Optional[str] = None,
            fallback_staging_path: Optional[str] = None) -> None:
        """Fail before workers use configured storage roots.

        Staging and explicit extraction directories retain the existing
        controller/extractor creation behavior. Final roots are probed after
        those creation steps so a new pair's staging child can establish its
        previously-created parent root.
        """
        config = self.__context.config
        controller_cfg = config.controller
        roots: list[tuple[str, str, bool]] = []
        if enabled_path_pairs:
            for pair in enabled_path_pairs:
                roots.append((pair.local_path, "path pair '{}' local root".format(pair.name), False))
                roots.append((
                    path_pair_staging_paths[pair.id],
                    "path pair '{}' staging root".format(pair.name),
                    True,
                ))
        else:
            roots.extend((
                (fallback_local_path or self.__legacy_local_path, "legacy local root", False),
                (fallback_staging_path or self.__staging_path, "legacy staging root", True),
            ))

        if controller_cfg.use_local_path_as_extract_path is False:
            extract_path = Controller.__require_runtime_path(
                controller_cfg.extract_path,
                "Controller.extract_path",
            )
            roots.append((extract_path, "explicit extraction root", True))

        deduplicated_roots: dict[str, tuple[str, str, bool]] = {}
        for root, label, create_if_staging in roots:
            root_key = os.path.normcase(os.path.abspath(root))
            if root_key in deduplicated_roots:
                previous_root, previous_label, previous_create = deduplicated_roots[root_key]
                deduplicated_roots[root_key] = (previous_root, previous_label, previous_create or create_if_staging)
            else:
                deduplicated_roots[root_key] = (root, label, create_if_staging)

        for root, _, create_if_staging in deduplicated_roots.values():
            if create_if_staging:
                try:
                    os.makedirs(root, exist_ok=True)
                except OSError as exc:
                    raise ControllerError(
                        "Required runtime storage root '{}' is not creatable: {}".format(root, exc)
                    ) from exc

        for root, label, _ in deduplicated_roots.values():
            probe_path = None
            try:
                descriptor, probe_path = tempfile.mkstemp(prefix=".seedsync_write_test.", dir=root)
                os.close(descriptor)
                os.unlink(probe_path)
                probe_path = None
            except OSError as exc:
                raise ControllerError(
                    "Required runtime storage root '{}' ({}) is not writable: {}".format(root, label, exc)
                ) from exc
            finally:
                if probe_path is not None:
                    try:
                        os.unlink(probe_path)
                    except OSError:
                        pass

    def __refresh_path_pair_runtime_state(self, enabled_path_pairs: Optional[List[PathPair]] = None):
        if enabled_path_pairs is None:
            enabled_path_pairs = self.__get_enabled_path_pairs()

        config = self.__context.config
        controller_cfg = config.controller
        fallback_local_path, fallback_remote_path = self.__resolve_runtime_fallback_paths(enabled_path_pairs)
        fallback_staging_path = self.__build_staging_path(
            fallback_local_path,
            config.lftp.staging_path,
        )
        path_pairs_by_id: Dict[str, PathPair] = {pair.id: pair for pair in enabled_path_pairs}
        path_pair_staging_paths: Dict[str, str] = {
            pair.id: self.__build_path_pair_staging_path(pair)
            for pair in enabled_path_pairs
        }
        lftp_path_pairs: List[PathPair] = [
            PathPair(
                remote_path=pair.remote_path,
                local_path=path_pair_staging_paths[pair.id],
                name=pair.name,
                id=pair.id,
                enabled=pair.enabled,
                auto_queue=pair.auto_queue
            )
            for pair in enabled_path_pairs
        ]
        active_scanner = self.__build_active_scanner(
            enabled_path_pairs, path_pair_staging_paths, fallback_staging_path
        )
        local_scanner = self.__build_local_scanner(
            enabled_path_pairs, path_pair_staging_paths, fallback_local_path, fallback_staging_path
        )
        remote_scanner = self.__build_remote_scanner(enabled_path_pairs, fallback_remote_path)
        active_scan_process = ScannerProcess(
            scanner=active_scanner,
            interval_in_ms=Controller.__require_runtime_int(
                controller_cfg.interval_ms_downloading_scan, "Controller.interval_ms_downloading_scan"
            ),
            verbose=False,
            breadcrumb_trace=self.__context.breadcrumb_trace.create_emitter(),
            recycle_scan_worker=False,
            result_available_callback=self.wake_process,
        )
        local_scan_process = ScannerProcess(
            scanner=local_scanner,
            interval_in_ms=Controller.__require_runtime_int(
                controller_cfg.interval_ms_local_scan, "Controller.interval_ms_local_scan"
            ),
            breadcrumb_trace=self.__context.breadcrumb_trace.create_emitter(),
            # Local scanning builds its retained SystemFile graph directly and
            # has no large serialized scanfs response to discard.  Keeping it
            # inline avoids spawning/importing Python every ten seconds.
            recycle_scan_worker=False,
            result_available_callback=self.wake_process,
        )
        remote_scan_process = ScannerProcess(
            scanner=remote_scanner,
            interval_in_ms=Controller.__require_runtime_int(
                controller_cfg.interval_ms_remote_scan, "Controller.interval_ms_remote_scan"
            ),
            breadcrumb_trace=self.__context.breadcrumb_trace.create_emitter(),
            recycle_scan_worker=True,
            performance_diagnostics=getattr(self.__context, "performance_diagnostics", None),
            result_available_callback=self.wake_process,
        )

        old_path_pairs_by_id = self.__path_pairs_by_id
        old_path_pair_staging_paths = self.__path_pair_staging_paths
        old_fallback_paths = (
            self.__legacy_local_path,
            self.__legacy_remote_path,
            self.__staging_path,
        )
        old_runtime = (
            getattr(self, "_Controller__active_scanner", None),
            getattr(self, "_Controller__local_scanner", None),
            getattr(self, "_Controller__remote_scanner", None),
            getattr(self, "_Controller__active_scan_process", None),
            getattr(self, "_Controller__local_scan_process", None),
            getattr(self, "_Controller__remote_scan_process", None),
        )
        try:
            if getattr(self, "_Controller__started", False):
                self.__preflight_runtime_storage_roots(
                    enabled_path_pairs,
                    path_pair_staging_paths,
                    fallback_local_path,
                    fallback_staging_path,
                )
            # A path alias can be repointed after API preflight but before
            # asynchronous activation. Re-bind both configured paths to the
            # reserved directory identity immediately before collaborators see
            # the new roots.
            self.__validate_reserved_relocation_identities(path_pairs_by_id)
            self.__apply_runtime_fallback_paths(
                fallback_local_path,
                fallback_remote_path,
                fallback_staging_path,
            )
            self.__set_transfer_path_pairs(lftp_path_pairs)
            self.__refresh_model_builder_local_paths(path_pairs_by_id, path_pair_staging_paths)
            self.__path_pairs_by_id = path_pairs_by_id
            self.__path_pair_staging_paths = path_pair_staging_paths
            self.__active_scanner = active_scanner
            self.__local_scanner = local_scanner
            self.__remote_scanner = remote_scanner
            self.__active_scan_process = active_scan_process
            self.__local_scan_process = local_scan_process
            self.__remote_scan_process = remote_scan_process
            self.__sync_persist_to_model_builder_if_ready()
            self.__begin_local_inventory_runtime_generation(
                old_path_pairs_by_id, old_path_pair_staging_paths,
                path_pairs_by_id, path_pair_staging_paths,
            )
        except Exception as activation_exc:
            # Some builders mutate transfer/model configuration before they
            # fail. Restore every parent-owned reference and configuration so
            # activation is all-or-old rather than a partial new runtime.
            try:
                self.__set_transfer_path_pairs(self.__build_lftp_path_pairs(
                    old_path_pairs_by_id, old_path_pair_staging_paths
                ))
                self.__apply_runtime_fallback_paths(*old_fallback_paths)
                self.__refresh_model_builder_local_paths(old_path_pairs_by_id, old_path_pair_staging_paths)
                self.__sync_persist_to_model_builder_if_ready()
            except Exception as restore_exc:
                # Even a collaborator rollback can fail.  Restore the parent
                # references unconditionally and fail closed; callers must
                # not clear this more-specific consistency error.
                self.__path_pairs_by_id = old_path_pairs_by_id
                self.__path_pair_staging_paths = old_path_pair_staging_paths
                (
                    self.__active_scanner, self.__local_scanner, self.__remote_scanner,
                    self.__active_scan_process, self.__local_scan_process, self.__remote_scan_process,
                ) = old_runtime
                message = "Path pair runtime consistency restore failed: {}".format(restore_exc)
                self.__record_path_pair_runtime_error(message)
                raise ControllerError(message) from restore_exc
            self.__path_pairs_by_id = old_path_pairs_by_id
            self.__path_pair_staging_paths = old_path_pair_staging_paths
            (
                self.__active_scanner, self.__local_scanner, self.__remote_scanner,
                self.__active_scan_process, self.__local_scan_process, self.__remote_scan_process,
            ) = old_runtime
            raise activation_exc

    def __build_lftp_path_pairs(self,
                                path_pairs_by_id: Dict[str, PathPair],
                                path_pair_staging_paths: Dict[str, str]) -> List[PathPair]:
        return [
            PathPair(
                remote_path=pair.remote_path,
                local_path=path_pair_staging_paths[pair.id],
                name=pair.name,
                id=pair.id,
                enabled=pair.enabled,
                auto_queue=pair.auto_queue
            )
            for pair in path_pairs_by_id.values()
        ]

    def __refresh_model_builder_local_paths(
            self,
            path_pairs_by_id: Optional[Dict[str, PathPair]] = None,
            path_pair_staging_paths: Optional[Dict[str, str]] = None,
            fallback_local_path: Optional[str] = None,
            fallback_staging_path: Optional[str] = None):
        if path_pairs_by_id is None:
            path_pairs_by_id = self.__path_pairs_by_id
        if path_pair_staging_paths is None:
            path_pair_staging_paths = self.__path_pair_staging_paths

        local_root_paths: Dict[Optional[str], str] = {None: fallback_local_path or self.__legacy_local_path}
        local_staging_paths: Dict[Optional[str], str] = {None: fallback_staging_path or self.__staging_path}
        for pair_id, pair in path_pairs_by_id.items():
            local_root_paths[pair_id] = pair.local_path
            local_staging_paths[pair_id] = path_pair_staging_paths.get(
                pair_id, fallback_staging_path or self.__staging_path
            )
        self.__model_builder.set_local_root_paths(local_root_paths, local_staging_paths)

    @staticmethod
    def __local_inventory_path_identity(pair: PathPair, staging_path: Optional[str]) -> tuple[object, ...]:
        """The configured roots that make retained local scan evidence comparable."""
        return pair.remote_path, pair.local_path, staging_path

    def __begin_local_inventory_runtime_generation(
            self,
            old_path_pairs_by_id: Dict[str, PathPair], old_path_pair_staging_paths: Dict[str, str],
            path_pairs_by_id: Dict[str, PathPair], path_pair_staging_paths: Dict[str, str],
    ) -> None:
        """Delegate inventory freshness to the existing path-pair runtime transition."""
        builder = self.__model_builder
        begin = getattr(type(builder), "begin_local_inventory_runtime_generation", None)
        revision_getter = getattr(type(builder), "local_library_inventory_revision", None)
        if not callable(begin) or not callable(revision_getter):
            return
        enabled_scopes: set[Optional[str]] = set(path_pairs_by_id) or {None}
        changed_scopes = {
            path_pair_id for path_pair_id, pair in path_pairs_by_id.items()
            if path_pair_id not in old_path_pairs_by_id or
            self.__local_inventory_path_identity(pair, path_pair_staging_paths.get(path_pair_id)) !=
            self.__local_inventory_path_identity(
                old_path_pairs_by_id[path_pair_id], old_path_pair_staging_paths.get(path_pair_id),
            )
        }
        before = revision_getter(builder)
        begin(builder, enabled_scopes, changed_scopes)
        if revision_getter(builder) != before:
            self.notify_model_summary_changed()

    def __record_path_pair_runtime_error(self, error_msg: str):
        self.__path_pair_runtime_error = error_msg
        self.__context.status.server.up = False
        self.__context.status.server.error_msg = error_msg
        self.__record_breadcrumb(
            stage="path_pair_runtime",
            message="path_pair_runtime_error",
            details={
                "error_message": error_msg,
            },
            event_type="failure",
            corr_id="path_pair_runtime",
        )

    def __clear_path_pair_runtime_error(self):
        if self.__path_pair_runtime_error is None:
            return
        if self.__context.status.server.error_msg == self.__path_pair_runtime_error:
            self.__context.status.server.up = True
            self.__context.status.server.error_msg = None
        self.__path_pair_runtime_error = None

    def __build_active_scanner(
        self,
        enabled_path_pairs: List[PathPair],
        path_pair_staging_paths: dict[str, str],
        fallback_staging_path: Optional[str] = None,
    ) -> ActiveScannerRuntime:
        config = self.__context.config
        if enabled_path_pairs:
            return MultiPathActiveScanner({
                pair.id: path_pair_staging_paths[pair.id] for pair in enabled_path_pairs
            }, use_temp_file=Controller.__require_runtime_bool(config.lftp.use_temp_file, "Lftp.use_temp_file"))
        return ActiveScanner(
            fallback_staging_path or self.__staging_path,
            use_temp_file=Controller.__require_runtime_bool(config.lftp.use_temp_file, "Lftp.use_temp_file")
        )

    def __build_local_scanner(
        self,
        enabled_path_pairs: List[PathPair],
        path_pair_staging_paths: dict[str, str],
        fallback_local_path: Optional[str] = None,
        fallback_staging_path: Optional[str] = None,
    ) -> LocalScannerRuntime:
        config = self.__context.config
        performance_diagnostics = getattr(self.__context, "performance_diagnostics", None)
        if enabled_path_pairs:
            return MultiPathLocalScanner([
                LocalScanner(
                    local_path=pair.local_path,
                    use_temp_file=Controller.__require_runtime_bool(config.lftp.use_temp_file, "Lftp.use_temp_file"),
                    staging_path=path_pair_staging_paths[pair.id],
                    managed_extract_folders_enabled=Controller.__require_runtime_bool(
                        config.controller.managed_extract_folders_enabled,
                        "Controller.managed_extract_folders_enabled",
                    ),
                    path_pair_id=pair.id,
                    path_pair_name=pair.name,
                    performance_diagnostics=performance_diagnostics,
                ) for pair in enabled_path_pairs
            ], performance_diagnostics=performance_diagnostics)
        return LocalScanner(
            local_path=fallback_local_path or self.__legacy_local_path,
            use_temp_file=Controller.__require_runtime_bool(config.lftp.use_temp_file, "Lftp.use_temp_file"),
            staging_path=fallback_staging_path or self.__staging_path,
            managed_extract_folders_enabled=Controller.__require_runtime_bool(
                config.controller.managed_extract_folders_enabled,
                "Controller.managed_extract_folders_enabled",
            ),
            performance_diagnostics=performance_diagnostics,
        )

    def __build_remote_scanner(
            self,
            enabled_path_pairs: List[PathPair],
            fallback_remote_path: Optional[str] = None) -> RemoteScannerRuntime:
        config = self.__context.config
        performance_diagnostics = getattr(self.__context, "performance_diagnostics", None)
        remote_python_path = getattr(config.lftp, "remote_python_path", None)
        if not isinstance(remote_python_path, str):
            remote_python_path = None
        remote_scan_lease = getattr(self, "_Controller__remote_scan_lease", None)
        remote_scan_lease_kwargs = {} if remote_scan_lease is None else {
            "remote_scan_lease": remote_scan_lease,
        }
        if enabled_path_pairs:
            return MultiPathRemoteScanner([
                RemoteScanner(
                    remote_address=Controller.__require_runtime_path(config.lftp.remote_address, "Lftp.remote_address"),
                    remote_username=Controller.__require_runtime_path(config.lftp.remote_username, "Lftp.remote_username"),
                    remote_password=self.__ssh_password,
                    remote_port=Controller.__require_runtime_int(config.lftp.remote_port, "Lftp.remote_port"),
                    remote_path_to_scan=pair.remote_path,
                    local_path_to_scan_script=Controller.__require_runtime_path(
                        self.__context.args.local_path_to_scanfs, "Args.local_path_to_scanfs"
                    ),
                    remote_path_to_scan_script=Controller.__require_runtime_path(
                        config.lftp.remote_path_to_scan_script, "Lftp.remote_path_to_scan_script"
                    ),
                    remote_python_path=remote_python_path,
                    path_pair_id=pair.id,
                    path_pair_name=pair.name,
                    performance_diagnostics=performance_diagnostics,
                    **remote_scan_lease_kwargs,
                ) for pair in enabled_path_pairs
            ], performance_diagnostics=performance_diagnostics)
        return RemoteScanner(
            remote_address=Controller.__require_runtime_path(config.lftp.remote_address, "Lftp.remote_address"),
            remote_username=Controller.__require_runtime_path(config.lftp.remote_username, "Lftp.remote_username"),
            remote_password=self.__ssh_password,
            remote_port=Controller.__require_runtime_int(config.lftp.remote_port, "Lftp.remote_port"),
            remote_path_to_scan=fallback_remote_path or self.__legacy_remote_path,
            local_path_to_scan_script=Controller.__require_runtime_path(
                self.__context.args.local_path_to_scanfs, "Args.local_path_to_scanfs"
            ),
            remote_path_to_scan_script=Controller.__require_runtime_path(
                config.lftp.remote_path_to_scan_script, "Lftp.remote_path_to_scan_script"
            ),
            remote_python_path=remote_python_path,
            performance_diagnostics=performance_diagnostics,
            **remote_scan_lease_kwargs,
        )

    def __mark_path_pair_refresh_completed(self, generation: Optional[int] = None):
        if generation is None:
            generation = self.__path_pair_refresh_generation
        with self.__path_pair_refresh_lock:
            self.__path_pair_refresh_completed_generation = max(
                self.__path_pair_refresh_completed_generation,
                generation
            )

    def is_path_pair_reconciled(self, path_pair_id: Optional[str]) -> bool:
        """True only after scans covered this root and no local authority is unknown."""
        with self.__model_lock:
            local_reconciled = path_pair_id in getattr(
                self, "_Controller__reconciled_local_path_pair_ids", set()
            )
            remote_reconciled = path_pair_id in getattr(
                self, "_Controller__reconciled_remote_path_pair_ids", set()
            )
            if not local_reconciled or not remote_reconciled:
                return False
            unknown_snapshotter = getattr(
                getattr(self, "_Controller__model_builder", None),
                "unknown_local_path_pair_ids_snapshot",
                None,
            )
            unknown_path_pair_ids = unknown_snapshotter() if callable(unknown_snapshotter) else ()
            return path_pair_id not in unknown_path_pair_ids

    def __current_local_root_scan_proof(
            self, file: ModelFile, diagnostic: Optional[dict[str, object]] = None, *,
            allow_reconciled: bool = False,
    ) -> Optional[tuple[SystemFile, str, int]]:
        """Return exact current root proof only above its pair/full work floor."""
        def record_diagnostic(**facts: object) -> None:
            if diagnostic is None:
                return
            try:
                diagnostic.update(facts)
            except Exception:
                # Optional observation must never change the authority result.
                pass

        def reject(reason: str, result: str = "rejected") -> None:
            record_diagnostic(result=result, reason=reason)

        if not file.is_dir or file.full_path != file.name:
            reject("root_shape")
            return None
        remote_reconciled = getattr(self, "_Controller__reconciled_remote_path_pair_ids", set())
        remote_ready = isinstance(remote_reconciled, set) and file.path_pair_id in remote_reconciled
        record_diagnostic(remote_ready=remote_ready)
        if not remote_ready:
            reject("remote_not_ready")
            return None
        builder = getattr(self, "_Controller__model_builder", None)
        unknown_snapshotter = getattr(builder, "unknown_local_path_pair_ids_snapshot", None)
        checker = getattr(builder, "has_current_local_root_scan_proof", None)
        if not callable(unknown_snapshotter) or not callable(checker):
            reject("builder_reader_unavailable", "unknown")
            return None
        try:
            unknown_pairs = unknown_snapshotter()
            if not isinstance(unknown_pairs, (set, frozenset, list, tuple)):
                reject("overlay_unknown_unavailable", "unknown")
                return None
            overlay_unknown = file.path_pair_id in unknown_pairs
            record_diagnostic(overlay_unknown=overlay_unknown)
            if not overlay_unknown and not (allow_reconciled and
                    file.path_pair_id in self.__reconciled_local_path_pair_ids):
                reject("overlay_not_unknown")
                return None
            process = getattr(self, "_Controller__local_scan_process", None)
            snapshotter = getattr(process, "root_scan_authority_snapshot", None)
            accumulator = getattr(self, "_Controller__progressive_local_scan_state", None)
            source_reader = getattr(accumulator, "current_root_scan_source_with_proof", None)
            if not callable(snapshotter) or not callable(source_reader):
                reject("scan_reader_unavailable", "unknown")
                return None
            snapshot = snapshotter(file.path_pair_id)
            snapshot_valid = isinstance(snapshot, tuple) and len(snapshot) == 3 and \
                type(snapshot[0]) is str and bool(snapshot[0]) and \
                type(snapshot[1]) is int and snapshot[1] >= 0 and \
                type(snapshot[2]) is int and snapshot[2] >= 0
            if snapshot_valid and diagnostic is not None:
                record_diagnostic(
                    process_generation=snapshot[1] if snapshot[1] <= 2**63 - 1 else None,
                    effective_work_floor=snapshot[2] if snapshot[2] <= 2**63 - 1 else None,
                )
            source = source_reader(file.path_pair_id, file.name)
            if diagnostic is not None:
                try:
                    diagnostic_reader = getattr(
                        type(accumulator), "current_root_scan_source_with_proof_diagnostic", None,
                    )
                    if callable(diagnostic_reader):
                        _, companion_diagnostic = diagnostic_reader(
                            accumulator, file.path_pair_id, file.name,
                        )
                        if isinstance(companion_diagnostic, dict):
                            root_proof_gate = companion_diagnostic.get("root_proof_gate")
                            if isinstance(root_proof_gate, dict):
                                record_diagnostic(root_proof_gate=root_proof_gate)
                except Exception:
                    # Optional proof-gate detail cannot change source authority.
                    pass
            if not snapshot_valid:
                reject("scan_snapshot_unknown", "unknown")
                return None
            if source is None:
                record_diagnostic(source_present=False)
                reject("source_absent")
                return None
            if not isinstance(source, tuple) or len(source) != 3:
                reject("source_shape_unknown", "unknown")
                return None
            root, root_session, root_generation = source
            if not isinstance(root, SystemFile):
                reject("source_shape_unknown", "unknown")
                return None
            run_mismatch = root_session != snapshot[0]
            if run_mismatch:
                if diagnostic is not None:
                    valid_generation = type(root_generation) is int and 0 <= root_generation <= 2**63 - 1
                    record_diagnostic(
                        source_present=True,
                        run_matches_current=False,
                        root_generation=root_generation if valid_generation else None,
                        root_vs_work_floor=(
                            "at_or_above" if root_generation >= snapshot[2] else "below"
                        ) if valid_generation and snapshot[2] <= 2**63 - 1 else "unknown",
                        root_vs_process_generation=(
                            "at_or_below" if root_generation <= snapshot[1] else "ahead"
                        ) if valid_generation and snapshot[1] <= 2**63 - 1 else "unknown",
                    )
                reject("run_mismatch")
                return None
            if type(root_generation) is not int:
                if diagnostic is not None:
                    record_diagnostic(
                        source_present=True,
                        run_matches_current=True,
                        root_generation=None,
                        root_vs_work_floor="unknown",
                        root_vs_process_generation="unknown",
                    )
                reject("source_shape_unknown", "unknown")
                return None
            if diagnostic is not None:
                record_diagnostic(
                    source_present=True,
                    run_matches_current=True,
                    root_generation=root_generation if 0 <= root_generation <= 2**63 - 1 else None,
                    root_vs_work_floor=(
                        "at_or_above" if root_generation >= snapshot[2] else "below"
                    ) if 0 <= root_generation <= 2**63 - 1 and snapshot[2] <= 2**63 - 1 else "unknown",
                    root_vs_process_generation=(
                        "at_or_below" if root_generation <= snapshot[1] else "ahead"
                    ) if 0 <= root_generation <= 2**63 - 1 and snapshot[1] <= 2**63 - 1 else "unknown",
                )
            if root_generation < snapshot[2]:
                reject("below_work_floor")
                return None
            if root_generation > snapshot[1]:
                reject("ahead_of_process")
                return None
            builder_matches = checker(
                file.file_id, root_session, root_generation, expected_source=root,
            ) is True
            record_diagnostic(builder_proof_matches_source=builder_matches)
            if not builder_matches:
                reject("builder_proof_mismatch")
                return None
            record_diagnostic(result="accepted", reason="accepted")
            return root, root_session, root_generation
        except Exception:
            # Queue authority is fail-closed if optional proof inspection fails.
            reject("inspection_error", "unknown")
            return None

    def __has_current_local_root_scan_proof(self, file: ModelFile) -> bool:
        """Whether this exact directory root has current local and remote evidence."""
        return self.__current_local_root_scan_proof(file) is not None

    def __queue_missing_root_token(
            self, file: ModelFile, *, probe: bool,
    ) -> Optional[tuple[str, int]]:
        """Bind a fresh remote-only directory to exact local absence for manual Queue."""
        pair_id = file.path_pair_id
        if (
            not pair_id or not file.is_dir or file.full_path != file.name
            or "/" in file.name or "\\" in file.name
            or file.state != ModelFile.State.DEFAULT or file.local_size is not None or file.local_present
            or not file.remote_has_transferable_content or file.explicitly_stopped or file.final_move_pending
            or (file.name, pair_id, file.path_pair_name) in
            getattr(self, "_Controller__pending_completion_file_names", ())
            or pair_id not in getattr(self, "_Controller__reconciled_remote_path_pair_ids", ())
            or os.stat not in os.supports_dir_fd or not hasattr(os, "O_NOFOLLOW") or not hasattr(os, "O_DIRECTORY")
        ):
            return None
        scanner = getattr(self, "_Controller__local_scan_process", None)
        read_scope = getattr(scanner, "root_scan_authority_snapshot", None)
        scope = read_scope(pair_id) if callable(read_scope) else None
        if not isinstance(scope, tuple) or len(scope) != 3:
            return None
        # Use the current scanner identity to fence admission. Only the
        # no-follow filesystem checks below prove absence for the selected root.
        token = scope[:2]
        if not probe:
            return token
        try:
            paths = self.__resolve_safe_final_move_paths(file.name, pair_id)
            if paths is None:
                return None
            staging_root, final_root, staging, final = paths
            journal, _ = self.__retirement_binding(file.name, pair_id, staging, final, paths[:2])
            if retirement_journal.path_exists(journal):
                return None
            names = (file.name, file.name + Constants.LFTP_TEMP_FILE_SUFFIX,
                     file.name + ".lftp-pget-status",
                     file.name + Constants.LFTP_TEMP_FILE_SUFFIX + ".lftp-pget-status")
            for root in (staging_root, final_root):
                fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
                try:
                    for name in names:
                        try:
                            os.stat(name, dir_fd=fd, follow_symlinks=False)
                        except FileNotFoundError:
                            continue
                        return None
                finally:
                    os.close(fd)
            return token
        except OSError:
            return None

    def __has_fresh_local_root_scan_proof(
            self, file: ModelFile, intent: DeferredQueueIntent,
            diagnostic: Optional[dict[str, object]] = None,
    ) -> bool:
        """Whether the selected directory root was proved after this rescan began."""
        def record_diagnostic(**facts: object) -> None:
            if diagnostic is None:
                return
            try:
                diagnostic.update(facts)
            except Exception:
                # Optional observation must never change the authority result.
                pass

        def reject(reason: str) -> bool:
            record_diagnostic(result="rejected", reason=reason)
            return False

        if not isinstance(file, ModelFile) or file.file_id != intent.file_id or \
                file.path_pair_id != intent.path_pair_id or not file.is_dir or file.full_path != file.name:
            record_diagnostic(root_shape_ok=False)
            return reject("root_shape")
        record_diagnostic(root_shape_ok=True)
        generations = intent.rescan_generations
        if not isinstance(generations, tuple) or len(generations) != 2 or \
                not isinstance(generations[0], tuple) or len(generations[0]) != 2:
            return reject("baseline_unavailable")
        baseline_session, baseline_generation = generations[0]
        if type(baseline_session) is not str or not baseline_session or \
                type(baseline_generation) is not int or baseline_generation < 0:
            return reject("baseline_unavailable")
        proof = self.__current_local_root_scan_proof(file, diagnostic)
        token = proof[1:] if proof is not None else (
            self.__queue_missing_root_token(file, probe=True) if intent.phase == "initial_rescan" else None
        )
        if token is None:
            return False
        run_matches = token[0] == baseline_session
        if diagnostic is not None:
            record_diagnostic(
                run_matches_baseline=run_matches,
                generation_vs_baseline=(
                    "newer" if token[1] > baseline_generation else
                    "equal" if token[1] == baseline_generation else "older"
                ) if 0 <= token[1] <= 2**63 - 1 and 0 <= baseline_generation <= 2**63 - 1 else "unknown",
            )
        if not run_matches:
            return reject("baseline_run_mismatch")
        if token[1] <= baseline_generation:
            return reject("baseline_not_newer")
        record_diagnostic(result="accepted", reason="accepted")
        return True

    def is_remote_delete_eligible(self, file: ModelFile) -> bool:
        """Require final publication proof before deleting staged remote data."""
        if file.path_pair_id is None:
            staging_root = self.__staging_path
            final_root = self.__legacy_local_path
        else:
            path_pair = self.__get_path_pair(file.path_pair_id)
            staging_root = self.__get_staging_path(file.path_pair_id)
            final_root = path_pair.local_path if path_pair is not None else None
        try:
            requires_final_move = (
                not isinstance(staging_root, str) or not isinstance(final_root, str)
                or os.path.normcase(os.path.realpath(staging_root)) != os.path.normcase(os.path.realpath(final_root))
            )
        except OSError:
            requires_final_move = True
        return not requires_final_move or file.file_id in self.__persist.final_move_succeeded_file_names

    def has_current_process_final_publication(self, file: ModelFile) -> bool:
        return file.file_id in getattr(self, "_Controller__current_process_final_publication_file_ids", set())

    def remote_delete_lifecycle_token(self, file: ModelFile) -> tuple[int, int]:
        return (
            getattr(self, "_Controller__path_pair_refresh_generation", 0),
            getattr(self, "_Controller__transfer_lifecycle_epochs", {}).get(file.file_id, 0),
        )

    def _accept_ordinary_stop_display_status(self, statuses: Optional[list[LftpJobStatus]]) -> None:
        """Bind peer display evidence at the existing async status intake."""
        if not isinstance(self.__lftp, Lftp) or isinstance(
                getattr(self, "_Controller__detached_render", None), DetachedRender):
            return
        witness = getattr(self, "_Controller__ordinary_stop_peer_progress", None)
        evidence = getattr(self, "_Controller__positive_status_rows", None)
        if witness is None:
            if evidence is None:
                return
            witness = self.__ordinary_stop_peer_progress = OrdinaryStopPeerProgress(self)
        try:
            witness.accept_status(statuses, evidence)
        except Exception:
            witness.invalidate()

    def _accept_ordinary_stop_display_scan(self, result: object) -> None:
        witness = getattr(self, "_Controller__ordinary_stop_peer_progress", None)
        if witness is not None:
            try:
                witness.accept_active_scan(self.__active_scan_process, result)
            except Exception:
                witness.invalidate()

    def _ordinary_stop_display_overlays(self) -> dict:
        witness = getattr(self, "_Controller__ordinary_stop_peer_progress", None)
        if witness is not None:
            try:
                return witness.overlays(self.__model, self.__model_builder)
            except Exception:
                witness.invalidate()
        return {}

    def __queue_progress_peers(self, queued_file: ModelFile) -> set[str]:
        model = self.__model
        overlays = model.active_progress_overlays_snapshot()
        if not isinstance(overlays, dict) or not overlays:
            return set()

        def paths(file: ModelFile) -> Optional[tuple[str, str, str]]:
            pair_id = file.path_pair_id
            pair = self.__get_path_pair(pair_id)
            if pair is None and (pair_id is not None or self.__path_pairs_by_id):
                return None
            if pair is not None and not getattr(pair, "enabled", False):
                return None
            try:
                relative = self.__canonical_relative_transfer_path(file)
            except LftpError:
                return None
            return configured_transfer_paths(
                relative, self.__legacy_remote_path if pair is None else pair.remote_path,
                self.__get_staging_path(pair_id), self.__legacy_local_path if pair is None else pair.local_path,
            )

        target = paths(queued_file)
        if target is None:
            return set()
        identities = model.active_progress_overlay_job_identities_snapshot()
        snapshots = {}
        for file_id, overlay in overlays.items():
            peer = model.published_file(file_id)
            if peer is None or file_id not in identities or not self.is_path_pair_reconciled(peer.path_pair_id):
                continue
            source = paths(peer)
            if source is not None and not configured_transfers_overlap(target, source):
                snapshots[file_id] = (overlay, identities[file_id])
        epochs = getattr(self, "_Controller__transfer_lifecycle_epochs", {})
        return model.matching_active_progress_overlays(
            snapshots, lambda file_id: epochs.get(file_id, 0), counterless_base_file_ids=snapshots.keys(),
        )

    def __advance_transfer_lifecycle(
            self, file_id: str, *, explicit_stop: bool = False, queued_file: Optional[ModelFile] = None,
    ) -> None:
        owner = getattr(self, "_Controller__copy_ownership", None)
        if owner is not None:
            owner.discard(file_id)
        getattr(self, "_Controller__pending_regular_retirements", {}).pop(file_id, None)
        getattr(self, "_Controller__pending_regular_proofs", {}).pop(file_id, None)
        retained = getattr(self, "_Controller__transient_final_sources", None)
        if isinstance(retained, dict) and file_id in retained:
            retained.pop(file_id, None)
            setter = getattr(getattr(self, "_Controller__model_builder", None), "set_transient_final_sources", None)
            if callable(setter):
                try:
                    setter({key: item[0] for key, item in retained.items()})
                except Exception:
                    pass
        # Revoke the target immediately. Only an independently witnessed
        # peer may retain its last published counter.
        self.__persist.display_progress_floors.pop(file_id, None)
        evict_transfer_progress = getattr(
            getattr(self, "_Controller__model_builder", None), "evict_transfer_progress_for_lifecycle", None,
        )
        if callable(evict_transfer_progress):
            evict_transfer_progress({file_id})
        with self.__model_lock:
            lane = getattr(self, "_Controller__detached_render", None)
            peers = set()
            ordinary = getattr(self, "_Controller__ordinary_stop_peer_progress", None)
            if explicit_stop and isinstance(lane, DetachedRender):
                peers = lane.prepare_stop_peer(self.__model, self.__model_builder, file_id)
            elif ordinary is not None:
                try:
                    if explicit_stop:
                        peers = ordinary.prepare(self.__model, self.__model_builder, file_id)
                    else:
                        ordinary.invalidate()
                except Exception:
                    ordinary.invalidate()
            if explicit_stop:
                self.__model.withdraw_folder_progress_for_stop(
                    file_id, getattr(self, "_Controller__transfer_lifecycle_epochs", {}).get(file_id, 0),
                )
            elif queued_file is not None:
                peers = self.__queue_progress_peers(queued_file)
            if peers:
                self.__model.clear_active_progress_overlays_except(peers)
            else:
                self.__model.clear_active_progress_overlays()
            self.__progress_publication_epoch = getattr(self, "_Controller__progress_publication_epoch", 0) + 1
            self.__retire_lftp_status_future_locked()
        if not hasattr(self, "_Controller__transfer_lifecycle_epochs"):
            self.__transfer_lifecycle_epochs = {}
        self.__transfer_lifecycle_epochs[file_id] = self.__transfer_lifecycle_epochs.get(file_id, 0) + 1
        def belongs(child_id: str) -> bool:
            if child_id.startswith(file_id + "/"):
                return True
            try:
                root = json.loads(file_id)
                child = json.loads(child_id)
            except (TypeError, ValueError):
                return False
            return isinstance(root, list) and isinstance(child, list) and len(root) == len(child) == 2 and \
                root[0] == child[0] and isinstance(root[1], str) and isinstance(child[1], str) and \
                child[1].startswith(root[1] + "/")
        intents = getattr(self, "_Controller__accepted_child_resumes", {})
        if isinstance(intents, dict):
            for child_id in tuple(intents):
                if child_id == file_id or belongs(child_id):
                    intents.pop(child_id, None)
        counts = getattr(self, "_Controller__child_final_move_failure_counts", {})
        due = getattr(self, "_Controller__child_final_move_retry_due", {})
        if not isinstance(counts, dict) or not isinstance(due, dict):
            return
        for child_id in set(counts).union(due):
            if belongs(child_id):
                counts.pop(child_id, None)
                due.pop(child_id, None)

    def __retire_lftp_status_future_locked(self) -> None:
        """Invalidate the one in-flight status snapshot at a fence boundary."""
        self.__private_status_census_snapshot = None
        self.__positive_status_rows = None
        future = getattr(self, "_Controller__lftp_status_future", None)
        if future is not None:
            future.cancel()
        self.__lftp_status_future = None
        self.__lftp_status_future_correlation = None
        self.__lftp_status_future_publication_epoch = None
        self.__lftp_status_poll_correlation = None

    def _record_path_pair_reconciliation(
            self,
            local_path_pair_ids: Optional[set[str | None]],
            remote_path_pair_ids: Optional[set[str | None]],
    ) -> None:
        """Replace standing per-side authority after a scan-side event."""
        if not hasattr(self, "_Controller__reconciled_local_path_pair_ids"):
            self.__reconciled_local_path_pair_ids = set()
            self.__reconciled_remote_path_pair_ids = set()
        if local_path_pair_ids is not None:
            self.__reconciled_local_path_pair_ids = set(local_path_pair_ids)
        if remote_path_pair_ids is not None:
            self.__reconciled_remote_path_pair_ids = set(remote_path_pair_ids)

    def _record_path_pair_scan_tokens(
            self, local_result: Optional[object], remote_result: Optional[object],
    ) -> None:
        """Apply per-pair scan authority to the existing tokens and Queue intents."""
        tokens = getattr(self, "_Controller__scan_authority_tokens", None)
        if not isinstance(tokens, dict):
            tokens = {"local": {}, "remote": {}}
            self.__scan_authority_tokens = tokens

        for side, result in (("local", local_result), ("remote", remote_result)):
            if result is None:
                continue
            intake = ScanAuthorityIntake(side, result)
            current = tokens.get(side, {})
            if not isinstance(current, dict):
                current = {}
            if intake.updates is not None:
                current.update(intake.updates)
                tokens[side] = current

            handoff = None
            selected = {}
            try:
                if _authority_handoff_trace_enabled(self):
                    handoff = getattr(self, "_record_authority_handoff_breadcrumb", None)
                    intents = getattr(self, "_Controller__deferred_queue_intents", None)
                    for index, intent in enumerate(intents.values() if isinstance(intents, dict) else ()):
                        if index >= _AUTHORITY_HANDOFF_MAX_INTENTS:
                            break
                        if (isinstance(intent, DeferredQueueIntent) and type(intent.phase) is str and
                                intent.phase in ("initial_rescan", "rescan") and type(intent.file_id) is str):
                            selected[id(intent)] = intent
            except Exception:
                selected.clear()

            read_trace = None
            warning = None
            if intake.may_fail_intents:
                try:
                    if self.queue_http_wait_trace_enabled():
                        read_trace = self.__record_queue_readiness_trace
                        warning = self.logger.warning
                except Exception:
                    pass
                for intent in Controller.__deferred_queue_intents_map(self).values():
                    decision = intake.decide(
                        intent.path_pair_id, intent.phase, intent.rescan_generations,
                        intent.rescan_failure_reason,
                        current.get(intent.path_pair_id) if intake.missing and
                        (intent.path_pair_id is None or type(intent.path_pair_id) is str) else None,
                    )
                    if decision.failure_reason is not None:
                        intent.rescan_failure_reason = decision.failure_reason
                    target = selected.pop(id(intent), None)
                    if callable(read_trace) and (decision.failure_reason or decision.ignored_failure):
                        record_scan_readiness(intake, intent, decision, read_trace, warning)
                    if target is not None and callable(handoff):
                        record_scan_handoff(intake, target, decision, handoff)

            if callable(handoff):
                for intent in selected.values():
                    try:
                        decision = intake.decide(
                            intent.path_pair_id, intent.phase, intent.rescan_generations,
                            intent.rescan_failure_reason, current.get(intent.path_pair_id),
                        )
                        record_scan_handoff(intake, intent, decision, handoff)
                    except Exception:
                        # Optional handoff evidence cannot affect token admission.
                        pass

    def validate_path_pair_relocation(self, existing: PathPair, updated: PathPair) -> None:
        """Preflight an enabled-pair alias switch without moving user data."""
        if not existing.enabled or existing.local_path == updated.local_path:
            return
        try:
            same_directory = os.path.isdir(existing.local_path) and os.path.isdir(updated.local_path) and \
                os.path.samefile(existing.local_path, updated.local_path)
        except OSError:
            same_directory = False
        if not same_directory:
            raise PathPairError(
                "Enabled path pair local-path relocation requires existing old and new directories that resolve to the same directory"
            )
        if self.__path_pair_busy_file_ids(existing.id):
            raise PathPairError("Path pair '{}' is busy; wait for active work to finish before relocating".format(existing.name))

    def reserve_path_pair_relocation(self, existing: PathPair, updated: PathPair) -> None:
        """Atomically turn an idle alias-switch preflight into a work barrier."""
        if not existing.enabled or existing.local_path == updated.local_path:
            return
        self.validate_path_pair_relocation(existing, updated)
        with self.__work_state_lock:
            try:
                old_stat = os.stat(existing.local_path)
                new_stat = os.stat(updated.local_path)
                identity = (old_stat.st_dev, old_stat.st_ino)
                if identity != (new_stat.st_dev, new_stat.st_ino):
                    raise PathPairError("Enabled path pair relocation directory identity changed during preflight")
            except OSError as exc:
                raise PathPairError("Enabled path pair relocation directory identity could not be verified: {}".format(exc))
            if self.__path_pair_busy_file_ids_locked(existing.id):
                raise PathPairError("Path pair '{}' became busy during relocation preflight".format(existing.name))
            if existing.id in self.__path_pair_relocation_reservations:
                raise PathPairError("Path pair '{}' is already being relocated".format(existing.name))
            self.__path_pair_relocation_reservations |= {existing.id}
            self.__path_pair_relocation_identities[existing.id] = (
                existing.local_path, updated.local_path, identity,
            )

    def release_path_pair_relocation(self, pair_id: str) -> None:
        with self.__work_state_lock:
            self.__path_pair_relocation_reservations -= {pair_id}
            getattr(self, "_Controller__path_pair_relocation_identities", {}).pop(pair_id, None)

    def __validate_reserved_relocation_identities(self, path_pairs_by_id: Dict[str, PathPair]) -> None:
        with self.__work_state_lock:
            reservations = dict(getattr(self, "_Controller__path_pair_relocation_identities", {}))
        for pair_id, (old_path, new_path, identity) in reservations.items():
            pair = path_pairs_by_id.get(pair_id)
            # The handler retains the reservation while it compensates a
            # failed activation by persisting the old pair again. Accept only
            # that exact old path (never an arbitrary third path), and still
            # re-bind both aliases below before any runtime collaborator sees
            # them.
            if pair is None or pair.local_path not in (new_path, old_path):
                raise PathPairError("Path pair relocation activation no longer matches its reserved path")
            try:
                old_stat = os.stat(old_path)
            except OSError as exc:
                raise PathPairError("Path pair relocation directory identity could not be re-verified: {}".format(exc))
            if (old_stat.st_dev, old_stat.st_ino) != identity:
                raise PathPairError("Path pair relocation directory identity changed before activation")
            if pair.local_path == new_path:
                try:
                    new_stat = os.stat(new_path)
                except OSError as exc:
                    raise PathPairError("Path pair relocation directory identity could not be re-verified: {}".format(exc))
                if (new_stat.st_dev, new_stat.st_ino) != identity:
                    raise PathPairError("Path pair relocation directory identity changed before activation")

    def __path_pair_relocation_reserved(self, path_pair_id: Optional[str]) -> bool:
        # Admission reads a published snapshot. Dispatch still checks the
        # reservation atomically against work registration.
        return path_pair_id is not None and path_pair_id in self.__path_pair_relocation_reservations

    def __path_pair_busy_file_ids(self, pair_id: str) -> set[str]:
        """Snapshot controller-owned work before changing a pair root.

        Worker queues are intentionally not inspected: multiprocessing queue
        internals do not provide a parent-side atomic snapshot. Dispatches are
        registered here before handoff and cleared from worker result/status
        observations, making unknown/in-flight work fail closed.
        """
        with self.__work_state_lock:
            return self.__path_pair_busy_file_ids_locked(pair_id)

    @staticmethod
    def __pending_completion_overlaps_scope(name: object, scope: str) -> bool:
        def parts(path: object) -> Optional[tuple[str, ...]]:
            if not isinstance(path, str) or not path or re.match(r"[a-zA-Z]:", path) or \
                    any(ord(character) < 32 for character in path):
                return None
            components = path.replace("\\", "/").split("/")
            if any(not component or component in (".", "..") or component.endswith((" ", "."))
                   for component in components):
                return None
            return tuple(component.casefold() for component in components)

        pending, selected = parts(name), parts(scope)
        if pending is None or selected is None:
            return True
        length = min(len(pending), len(selected))
        return pending[:length] == selected[:length]

    def __path_pair_busy_file_ids_locked(
            self, pair_id: Optional[str], ignored_dispatch_file_id: Optional[str] = None,
            *, pending_completion_scope: Optional[str] = None,
            ignored_pending_completion_file_id: Optional[str] = None,
            ignored_move_attempt: Optional[_ManualRetryMove] = None) -> set[str]:
        file_ids: set[str] = set()
        for name, entry_pair_id, _ in (
            list(self.__active_downloading_file_names) +
            list(self.__active_extracting_file_names)
        ):
            if entry_pair_id == pair_id:
                file_ids.add(ModelFile.build_file_id(name, entry_pair_id))
        for name, entry_pair_id, _ in list(self.__pending_completion_file_names):
            if entry_pair_id == pair_id and (
                    pending_completion_scope is None or
                    self.__pending_completion_overlaps_scope(name, pending_completion_scope)):
                file_id = ModelFile.build_file_id(name, entry_pair_id)
                if file_id != ignored_pending_completion_file_id:
                    file_ids.add(file_id)
        file_ids.update(file_id for file_id in self.__queue_dispatch_pending() if self.__file_id_targets_path_pair(file_id, pair_id))
        file_ids.update(
            file_id for file_id in getattr(self, "_Controller__pending_command_dispatch_file_ids", set())
            if file_id != ignored_dispatch_file_id and self.__file_id_targets_path_pair(file_id, pair_id)
        )
        file_ids.update(file_id for file_id in getattr(self, "_Controller__pending_extract_file_ids", set()) if self.__file_id_targets_path_pair(file_id, pair_id))
        file_ids.update(file_id for file_id in getattr(self, "_Controller__pending_validation_file_ids", set()) if self.__file_id_targets_path_pair(file_id, pair_id))
        with self.__move_attempt_lock:
            pending_ids = {file_id for file_id, owner in self.__move_attempt_reservations.items()
                           if ignored_move_attempt is None or owner is not ignored_move_attempt}
            pending_ids.update(self.__deferred_move_file_ids)
            pending_ids.update(self.__pending_auto_purge_file_ids)
        file_ids.update(file_id for file_id in pending_ids if self.__file_id_targets_path_pair(file_id, pair_id))
        for status in self.__last_lftp_statuses or []:
            if getattr(status, "path_pair_id", None) == pair_id and getattr(status, "state", None) in (LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING):
                file_ids.add(status.file_id)
        with self.__command_state_lock():
            for wrapper in list(self.__active_command_processes):
                if getattr(wrapper.event_file, "path_pair_id", None) == pair_id or self.__file_id_targets_path_pair(wrapper.file_id, pair_id):
                    file_ids.add(wrapper.file_id)
            with self.__command_queue.mutex:
                queued_commands = list(self.__command_queue.queue)
            for command in queued_commands + self.__deferred_delete_commands():
                target = self.__command_target(command)
                if self.__command_targets_path_pair(target, pair_id):
                    file_ids.add(target)
        return file_ids

    def _record_worker_dispatch(self, kind: str, file_id: str) -> None:
        with self.__work_state_lock:
            if kind == "extract":
                self.__pending_extract_file_ids.add(file_id)
            elif kind == "validate":
                self.__pending_validation_file_ids.add(file_id)

    def _record_worker_terminal_ids(self, extract_ids: set[str], validation_ids: set[str]) -> None:
        with self.__work_state_lock:
            self.__pending_extract_file_ids.difference_update(extract_ids)
            self.__pending_validation_file_ids.difference_update(validation_ids)

    def __begin_command_dispatch(self, file_id: str, path_pair_id: Optional[str]) -> bool:
        """Atomically admit a dequeued command against a relocation barrier."""
        with self.__work_state_lock:
            if path_pair_id is not None and path_pair_id in self.__path_pair_relocation_reservations:
                return False
            if not hasattr(self, "_Controller__pending_command_dispatch_file_ids"):
                self.__pending_command_dispatch_file_ids = set()
            self.__pending_command_dispatch_file_ids.add(file_id)
            drain_ids = getattr(self, "_Controller__command_dispatch_drain_file_ids", None)
            if isinstance(drain_ids, set):
                drain_ids.add(file_id)
            return True

    def __end_command_dispatch(self, file_id: str) -> None:
        with self.__work_state_lock:
            getattr(self, "_Controller__pending_command_dispatch_file_ids", set()).discard(file_id)

    def __command_target(self, command: "Controller.Command") -> str:
        if self.__is_delete_command_action(command.action):
            return self.__delete_command_identity(command)
        return command.filename

    def __command_targets_path_pair(self, target: str, pair_id: Optional[str]) -> bool:
        if self.__file_id_targets_path_pair(target, pair_id):
            return True
        try:
            file = self.__model.get_file(target)
        except Exception:
            return False
        return getattr(file, "path_pair_id", None) == pair_id

    @staticmethod
    def __file_id_targets_path_pair(file_id: object, pair_id: Optional[str]) -> bool:
        if not isinstance(file_id, str):
            return False
        try:
            decoded = json.loads(file_id)
        except (TypeError, ValueError, json.JSONDecodeError):
            return False
        return isinstance(decoded, list) and len(decoded) == 2 and decoded[0] == pair_id

    def refresh_path_pairs(self, wait: bool = False, timeout_secs: Optional[float] = None):
        startup_validation_error = getattr(self, "_Controller__startup_validation_error", None)
        if startup_validation_error is not None:
            raise ControllerError(startup_validation_error)
        if getattr(self, "_Controller__startup_failed", False):
            raise ControllerError("Cannot refresh path pairs, controller startup failed")
        if not self.__started:
            self.__apply_path_pair_refresh()
            self.__mark_path_pair_refresh_completed(self.__path_pair_refresh_generation)
            if self.__path_pair_runtime_error is not None:
                raise ControllerError(self.__path_pair_runtime_error)
            return
        with self.__path_pair_refresh_lock:
            self.__path_pair_refresh_requested = True
            self.__path_pair_refresh_generation += 1
            requested_generation = self.__path_pair_refresh_generation
        self.wake_process()

        if not wait:
            return

        if timeout_secs is None:
            timeout_secs = Constants.CONTROLLER_SETUP_TIMEOUT_IN_SECS
        deadline = time.monotonic() + timeout_secs
        while time.monotonic() < deadline:
            with self.__path_pair_refresh_lock:
                if self.__path_pair_refresh_completed_generation >= requested_generation:
                    break
            time.sleep(Constants.MAIN_THREAD_SLEEP_INTERVAL_IN_SECS)
        else:
            raise ControllerError("Timed out waiting for path pair refresh")

        if self.__path_pair_runtime_error is not None:
            raise ControllerError(self.__path_pair_runtime_error)

    def request_lftp_reconfigure(self):
        with self.__model_lock:
            self.__model.clear_active_progress_overlays()
            self.__progress_publication_epoch = getattr(self, "_Controller__progress_publication_epoch", 0) + 1
            self.__retire_lftp_status_future_locked()
        with self.__lftp_reconfigure_lock:
            self.__lftp_reconfigure_requested = True
        self.__lftp_status_poll_correlation = None
        self.__lftp_idle_status_authoritative = False
        self.__next_lftp_status_poll_at = None
        self.wake_process()

    def wake_process(self) -> None:
        """Notify the controller job that new runtime work is available."""
        condition = getattr(self, "_Controller__process_wake_condition", None)
        if condition is None:
            condition = Condition()
            self.__process_wake_condition = condition
            self.__process_wake_generation = 0
        with condition:
            self.__process_wake_generation = getattr(self, "_Controller__process_wake_generation", 0) + 1
            condition.notify_all()

    def __sync_private_move_copies(self) -> None:
        config = getattr(getattr(self, "_Controller__context", None), "config", None)
        config_path = getattr(config, "file_path", None)
        if not isinstance(config_path, str) or not config_path:
            return
        staging = self.__path_pair_staging_paths
        pairs = {
            pair_id: (pair.local_path, staging[pair_id] if pair_id in staging else self.__get_staging_path(pair_id))
            for pair_id, pair in self.__path_pairs_by_id.items()
        }
        if not pairs and self.__legacy_local_path:
            pairs[None] = (self.__legacy_local_path, self.__staging_path)
        if self.__copy_ownership is None:
            self.__copy_ownership = MoveCopyOwnership(
                self.wake_process, self.__has_linux_mountpoint_at_or_below, self.logger,
            )
        self.__copy_ownership.configure(config_path, pairs)

    def _automatic_root_copy_attempt(self, pair_id: str, file_id: str) -> Optional[MoveCopyAttempt]:
        owner = self.__copy_ownership
        return owner.root_attempt(pair_id, file_id) if owner is not None else None

    def _has_active_root_copy(self, file: ModelFile, binding: tuple[object, ...],
                              source: tuple[object, ...]) -> bool:
        owner = self.__copy_ownership
        pair_id = file.path_pair_id
        return (owner is not None and pair_id is not None and
                owner.has_current_root(pair_id, file.file_id, binding, source) and
                not self.__is_explicitly_stopped(file.full_path, pair_id))

    def _take_root_copy_ready_signal(self, pair_id: Optional[str], file_id: str) -> bool:
        owner = self.__copy_ownership
        return owner is not None and owner.take_root_ready_signal(pair_id, file_id)

    def process_wake_generation(self) -> int:
        condition = getattr(self, "_Controller__process_wake_condition", None)
        if condition is None:
            self.__process_wake_condition = Condition()
            self.__process_wake_generation = 0
            return 0
        with condition:
            return getattr(self, "_Controller__process_wake_generation", 0)

    def wait_for_process_wake(self, observed_generation: int, timeout: float) -> bool:
        """Wait without losing a notification that races with controller work."""
        condition = getattr(self, "_Controller__process_wake_condition", None)
        if condition is None:
            condition = Condition()
            self.__process_wake_condition = condition
            self.__process_wake_generation = 0
        with condition:
            return condition.wait_for(
                lambda: getattr(self, "_Controller__process_wake_generation", 0) != observed_generation,
                timeout=max(0.0, timeout),
            )

    def has_active_runtime_work(self) -> bool:
        """Return whether progress or command state needs the 100 ms cadence."""
        try:
            with self.__work_state_lock:
                if self.__pending_completion_file_names or self.__pending_queue_dispatches or \
                        self.__pending_command_dispatch_file_ids or self.__pending_extract_file_ids or \
                        self.__pending_validation_file_ids or self.__move_attempt_reservations:
                    return True
            if self.__active_downloading_file_names or self.__active_extracting_file_names or \
                    self.__active_command_processes or not self.__command_queue.empty():
                return True
            for scan_process in (
                    self.__active_scan_process, self.__local_scan_process, self.__remote_scan_process):
                has_pending_results = getattr(scan_process, "has_pending_results", None)
                if callable(has_pending_results):
                    try:
                        pending = has_pending_results()
                    except Exception:
                        pending = False
                    if isinstance(pending, bool) and pending:
                        return True
            if any(
                status.state in (LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING)
                for status in (self.__last_lftp_statuses or [])
            ):
                return True
            # A real-LFTP status poll owns the PTY until its future settles.
            # Keep the controller on the bounded active cadence while it is
            # pending; the future completion callback wakes it immediately.
            status_future = getattr(self, "_Controller__lftp_status_future", None)
            if status_future is not None and not status_future.done():
                return True
            operations = getattr(self, "_Controller__lftp_operations", None)
            if isinstance(operations, list) and any(
                    getattr(operation, "future", None) is not None and
                    not operation.future.done()
                    for operation in operations
            ):
                return True
            future = self.__collision_compare_future
            if future is not None and not future.done():
                return True
            with self.__path_pair_refresh_lock:
                if self.__path_pair_refresh_requested:
                    return True
            with self.__lftp_reconfigure_lock:
                return self.__lftp_reconfigure_requested
        except Exception:
            return True

    def next_process_delay_seconds(self) -> float:
        """Return the nearest real runtime or bounded health deadline."""
        if self.has_active_runtime_work():
            delay = self._ACTIVE_PROCESS_INTERVAL_SECONDS
            deadline = min(
                (owner.result_deadline for owner in self.__active_command_processes
                 if isinstance(owner, CommandProcess) and owner.result_deadline is not None),
                default=None,
            )
            if deadline is not None:
                delay = min(delay, max(0.0, deadline - time.monotonic()))
            next_lftp_poll = self.__next_lftp_status_poll_at
            if next_lftp_poll is not None and not self.__lftp_idle_status_authoritative and \
                    not self.__lftp_status_poll_retry_active and not self.__lftp_reconfigure_requested and \
                    getattr(self, "_Controller__lftp_status_future", None) is None and self.__uses_async_lftp_owner():
                # Another active wake can arrive just before a healthy poll is
                # due. Wait only for the remaining time without spinning on
                # an overdue poll that the current turn could not service.
                remaining = (next_lftp_poll - datetime.now()).total_seconds()
                if 0 < remaining < delay:
                    delay = remaining
            return delay
        now = datetime.now()
        now_monotonic = time.monotonic()
        delays = [self._IDLE_HEALTH_INTERVAL_SECONDS]
        next_lftp_poll = self.__next_lftp_status_poll_at
        if next_lftp_poll is None:
            if not self.__lftp_idle_status_authoritative:
                delays.append(0.0)
        else:
            delays.append(max(0.0, (next_lftp_poll - now).total_seconds()))
        retry_moves = getattr(self, "_Controller__retry_moves", None)
        retry_poll = retry_moves.pending_poll_delay(now, now_monotonic) if retry_moves is not None else None
        if retry_poll is not None:
            delays.append(retry_poll)
        next_active_scan = getattr(self, "_Controller__next_active_scan_force_at", None)
        if isinstance(next_active_scan, datetime):
            delays.append(max(0.0, (next_active_scan - now).total_seconds()))
        retry_delays = [
            max(0.0, (due_at - now).total_seconds())
            for due_at in getattr(self, "_Controller__move_retry_due", {}).values()
            if isinstance(due_at, datetime)
        ]
        if retry_delays:
            delays.append(min(retry_delays))
        for deadline in (
            getattr(self, "_Controller__extract_idle_deadline_monotonic", None),
            getattr(self, "_Controller__validate_idle_deadline_monotonic", None),
            self.__updater.next_child_reconcile_deadline() if isinstance(
                getattr(self, "_Controller__updater", None), ModelUpdater,
            ) else None,
        ):
            if isinstance(deadline, (int, float)):
                delays.append(max(0.0, float(deadline) - now_monotonic))
        # Deferred initial rescans are runtime-only, but their retained Queue
        # callbacks still need a scheduler wake at the terminal deadline when
        # neither scanner publishes a result nor another command arrives.
        intents = getattr(self, "_Controller__deferred_queue_intents", None)
        if isinstance(intents, dict):
            for intent in intents.values():
                if not isinstance(intent, DeferredQueueIntent) or intent.phase != "initial_rescan":
                    continue
                deadline = getattr(intent, "rescan_deadline_monotonic", None)
                if type(deadline) is int or type(deadline) is float:
                    if math.isfinite(float(deadline)):
                        delays.append(max(0.0, float(deadline) - now_monotonic))
                elif intent.rescan_requested:
                    # Compatibility for an intent assembled by an older
                    # runtime/test before the field was introduced.
                    delays.append(self._DEFERRED_INITIAL_RESCAN_TIMEOUT_IN_SECS)
        return min(delays)

    def __consume_lftp_reconfigure_request(self) -> bool:
        with self.__lftp_reconfigure_lock:
            if not self.__lftp_reconfigure_requested:
                return False
            self.__lftp_reconfigure_requested = False
            return True

    def __restore_lftp_reconfigure_request(self):
        with self.__lftp_reconfigure_lock:
            self.__lftp_reconfigure_requested = True

    def __consume_path_pair_refresh_request(self):
        with self.__path_pair_refresh_lock:
            if not self.__path_pair_refresh_requested:
                return None
            self.__path_pair_refresh_requested = False
            return self.__path_pair_refresh_generation

    def __restore_path_pair_runtime_state(
            self,
            path_pairs_by_id: Dict[str, PathPair],
            path_pair_staging_paths: Dict[str, str],
            fallback_paths: tuple[str, str, str],
            active_scanner: ActiveScannerRuntime,
            local_scanner: LocalScannerRuntime,
            remote_scanner: RemoteScannerRuntime,
            active_scan_process: ScannerProcess,
            local_scan_process: ScannerProcess,
            remote_scan_process: ScannerProcess) -> None:
        self.__apply_runtime_fallback_paths(*fallback_paths)
        self.__set_transfer_path_pairs(self.__build_lftp_path_pairs(path_pairs_by_id, path_pair_staging_paths))
        self.__refresh_model_builder_local_paths(path_pairs_by_id, path_pair_staging_paths)
        validation_path_pairs: dict[str, object] = dict(path_pairs_by_id)
        self.__validate_process.set_path_pairs_by_id(validation_path_pairs)
        self.__path_pairs_by_id = path_pairs_by_id
        self.__path_pair_staging_paths = path_pair_staging_paths
        self.__active_scanner = active_scanner
        self.__local_scanner = local_scanner
        self.__remote_scanner = remote_scanner
        self.__active_scan_process = active_scan_process
        self.__local_scan_process = local_scan_process
        self.__remote_scan_process = remote_scan_process
        self.__sync_persist_to_model_builder_if_ready()
        self.__record_breadcrumb(
            stage="path_pair_runtime",
            message="path_pair_runtime_refreshed",
            details={
                "path_pair_count": len(path_pairs_by_id),
                "staging_path_count": len(path_pair_staging_paths),
            },
            event_type="state_transition",
            corr_id="path_pair_runtime",
        )

    def __sync_persist_to_model_builder_if_ready(self) -> None:
        """Refresh marker/timestamp overlays after runtime pair identity changes."""
        updater = getattr(self, "_Controller__updater", None)
        if updater is not None:
            updater.sync_persist_to_all_builders()

    def __apply_path_pair_refresh(self):
        with self.__model_lock:
            self.__model.clear_active_progress_overlays()
            self.__progress_publication_epoch = getattr(self, "_Controller__progress_publication_epoch", 0) + 1
            self.__retire_lftp_status_future_locked()
        if not self.__cancel_and_settle_collision_claim_for_refresh():
            raise ControllerError("Path-pair refresh deferred until collision comparison claim is restored")
        for file_id in list(self.__deferred_queue_intents_map()):
            intent = self.__deferred_queue_intents_map().get(file_id)
            if self.__retire_deferred_queue_intent(file_id, "path_pair_refresh") and intent is not None:
                self.__notify_deferred_queue_failure(intent, "path_pair_refresh")
        self.__collision_compare_epoch = getattr(self, "_Controller__collision_compare_epoch", 0) + 1
        runtime_error_before_refresh = self.__path_pair_runtime_error
        # A path-pair refresh starts a new scan generation. Any prior scan
        # health evidence belongs to the old roots and must not authorize
        # marker pruning before both refreshed scanners report healthy.
        self._Controller__last_remote_reconciliation_healthy = False
        self._Controller__last_local_reconciliation_healthy = False
        self.__reconciled_local_path_pair_ids = set()
        self.__reconciled_remote_path_pair_ids = set()
        self.__current_process_final_publication_file_ids = set()
        self.__active_scan_lftp_roots_awaiting = set()
        self.__active_scan_lftp_roots_seen = set()
        self.__begin_local_inventory_runtime_generation(
            self.__path_pairs_by_id, self.__path_pair_staging_paths,
            self.__path_pairs_by_id, self.__path_pair_staging_paths,
        )
        with self.__work_state_lock:
            active_files = list(
                getattr(self, "_Controller__active_downloading_file_names", []) +
                getattr(self, "_Controller__active_extracting_file_names", []) +
                list(getattr(self, "_Controller__pending_completion_file_names", []))
            )
        # The replacement scanner starts with a new root set; readiness from
        # the previous process must not authorize STOP before it reports a
        # fresh checkpoint for the active transfer.
        self.__active_scan_force_file_ids = set(
            getattr(self, "_Controller__active_scan_force_file_ids", set())
        )
        self.__active_scan_ready_file_ids = set(
            getattr(self, "_Controller__active_scan_ready_file_ids", set())
        )
        self.__active_scan_force_file_ids.clear()
        self.__active_scan_ready_file_ids.clear()
        self.__next_active_scan_force_at = None
        was_started = self.__started
        old_active_scan_process = self.__active_scan_process
        old_local_scan_process = self.__local_scan_process
        old_remote_scan_process = self.__remote_scan_process
        old_path_pairs_by_id = self.__path_pairs_by_id
        old_path_pair_staging_paths = self.__path_pair_staging_paths
        old_fallback_paths = (
            self.__legacy_local_path,
            self.__legacy_remote_path,
            self.__staging_path,
        )
        old_active_scanner = self.__active_scanner
        old_local_scanner = self.__local_scanner
        old_remote_scanner = self.__remote_scanner
        new_state_applied = False

        def stop_process(process: AppProcess) -> bool:
            return self.__teardown_process(
                "refresh process {}".format(getattr(process, "name", "?")),
                process,
            )

        def close_active_scanner(label: str, scanner: ActiveScannerRuntime) -> None:
            close = getattr(scanner, "close", None)
            if callable(close):
                self.__best_effort_teardown(label, close)

        try:
            self.__refresh_path_pair_runtime_state()
            new_state_applied = True
            refreshed_validation_pairs: dict[str, object] = dict(self.__path_pairs_by_id)
            self.__validate_process.set_path_pairs_by_id(refreshed_validation_pairs)
            if was_started:
                self.__active_scan_process.set_mp_log_queue(self.__mp_logger.queue, self.__mp_logger.log_level)
                self.__local_scan_process.set_mp_log_queue(self.__mp_logger.queue, self.__mp_logger.log_level)
                self.__remote_scan_process.set_mp_log_queue(self.__mp_logger.queue, self.__mp_logger.log_level)

            if was_started:
                self.__active_scan_process.start()
                self.__local_scan_process.start()
                self.__remote_scan_process.start()
                self.__set_active_scanner_files(active_files)
                self.__active_scan_process.force_scan()
                force_scan_with_caller(self.__local_scan_process, caller="path_pair_refresh")
                self.__remote_scan_process.force_scan()
                self.__next_lftp_status_poll_at = None
                self.__lftp_status_poll_correlation = None
                self.__lftp_idle_status_authoritative = False
                old_active_scan_process_stopped = stop_process(old_active_scan_process)
                stop_process(old_local_scan_process)
                stop_process(old_remote_scan_process)
                if old_active_scan_process_stopped:
                    close_active_scanner("old active scanner close", old_active_scanner)
            self.__clear_path_pair_runtime_error()
        except Exception as exc:
            if (
                    self.__path_pair_runtime_error is not None
                    and self.__path_pair_runtime_error != runtime_error_before_refresh
            ):
                # The inner activation rollback recorded a more precise,
                # fail-closed consistency failure.  Do not overwrite it.
                return
            if new_state_applied:
                new_active_scan_process_stopped = stop_process(self.__active_scan_process)
                stop_process(self.__local_scan_process)
                stop_process(self.__remote_scan_process)
                if new_active_scan_process_stopped:
                    close_active_scanner("new active scanner close", self.__active_scanner)
                try:
                    self.__restore_path_pair_runtime_state(
                        old_path_pairs_by_id, old_path_pair_staging_paths,
                        old_fallback_paths,
                        old_active_scanner, old_local_scanner, old_remote_scanner,
                        old_active_scan_process, old_local_scan_process, old_remote_scan_process
                    )
                except Exception as restore_exc:
                    # Keep the old parent references even if a collaborator
                    # cannot be restored.  The server remains down rather
                    # than continuing against an uncertain root mapping.
                    self.__path_pairs_by_id = old_path_pairs_by_id
                    self.__path_pair_staging_paths = old_path_pair_staging_paths
                    self.__active_scanner = old_active_scanner
                    self.__local_scanner = old_local_scanner
                    self.__remote_scanner = old_remote_scanner
                    self.__active_scan_process = old_active_scan_process
                    self.__local_scan_process = old_local_scan_process
                    self.__remote_scan_process = old_remote_scan_process
                    self.__record_path_pair_runtime_error(
                        "Path pair runtime consistency restore failed: {}".format(restore_exc)
                    )
                    self.logger.exception("Path pair runtime restoration failed")
                    return
            self.logger.exception("Path pair runtime activation failed")
            self.__record_path_pair_runtime_error("Path pair runtime activation failed: {}".format(exc))

    def start(self):
        """
        Start the controller
        Must be called after ctor and before process()
        :return:
        """
        startup_validation_error = getattr(self, "_Controller__startup_validation_error", None)
        if startup_validation_error is not None:
            raise ControllerError(startup_validation_error)
        self.logger.debug("Starting controller")
        # A restarted controller must not reuse scan authority from an earlier
        # process generation.
        self.__accepted_child_resumes = {}
        self.__reconciled_local_path_pair_ids = set()
        self.__reconciled_remote_path_pair_ids = set()
        self.__current_process_final_publication_file_ids = set()
        self.__active_scan_lftp_roots_awaiting = set()
        self.__active_scan_lftp_roots_seen = set()
        # The transfer backend already owns a child process before storage
        # validation. Job cleanup must release it even if no scanner starts.
        self.__startup_failed = False
        try:
            self.__begin_local_inventory_runtime_generation(
                self.__path_pairs_by_id, self.__path_pair_staging_paths,
                self.__path_pairs_by_id, self.__path_pair_staging_paths,
            )
            self.__preflight_runtime_storage_roots(
                list(self.__path_pairs_by_id.values()),
                self.__path_pair_staging_paths,
            )
            self.__active_scan_process.start()
            self.__local_scan_process.start()
            self.__remote_scan_process.start()
            self.__mp_logger.start()
        except Exception:
            self.__startup_failed = True
            raise
        self.__started = True
        lock_monitor = getattr(self, "_Controller__lock_monitor", None)
        if lock_monitor is not None:
            lock_monitor.start()
        if os.environ.get("SEEDSYNC_EXPERIMENTAL_DETACHED_RENDER") == "1" and self.__uses_async_lftp_owner():
            self.__detached_render = DetachedRender(self)
        # Startup configuration is intentionally synchronous. From here on,
        # every LFTP PTY interaction is serialized by this sole owner.
        self.__ensure_lftp_executor()
        self.__record_breadcrumb(
            stage="controller",
            message="start",
            details={
                "path_pair_count": len(self.__path_pairs_by_id),
                "staging_path_count": len(self.__path_pair_staging_paths),
            },
            event_type="state_transition",
            corr_id="controller",
        )

    def process(self):
        diagnostics = getattr(self.__context, "performance_diagnostics", None)
        lineage_correlation = getattr(self, "_Controller__lftp_status_poll_correlation", None)
        lineage_started_ns = time.monotonic_ns()
        try:
            started_at = diagnostics.begin_duration(DURATION_CONTROLLER_PROCESS) if diagnostics is not None else None
        except Exception:
            started_at = None
        try:
            persist_wait_started = time.monotonic()
            with self.__persist.state_transaction():
                persist_wait_ms = int((time.monotonic() - persist_wait_started) * 1000)
                if persist_wait_ms >= 100:
                    self.__record_breadcrumb(
                        stage="persist_transaction",
                        message="persist_transaction_lock_acquired",
                        details={"wait_ms": persist_wait_ms},
                        event_type="diagnostic",
                        corr_id="controller-persist",
                    )
                self.__process_persist_transaction()
        finally:
            trace = getattr(self.__context, "breadcrumb_trace", None)
            recorder = getattr(trace, "record_progress_lineage", None)
            enabled = getattr(trace, "is_effectively_enabled", None)
            if callable(recorder) and callable(enabled) and enabled("model.progress", "debug") and \
                    isinstance(lineage_correlation, str) and lineage_correlation.startswith("lftp-poll:") and \
                    len(lineage_correlation) == len("lftp-poll:") + 16 and \
                    all(character in "0123456789abcdef" for character in lineage_correlation[len("lftp-poll:"):]):
                elapsed_ms = max(0, (time.monotonic_ns() - lineage_started_ns) // 1_000_000)
                bucket = "0-4" if elapsed_ms <= 4 else "5-19" if elapsed_ms <= 19 else \
                    "20-99" if elapsed_ms <= 99 else "100-499" if elapsed_ms <= 499 else \
                    "500-1999" if elapsed_ms <= 1999 else "2000+"
                try:
                    recorder(lineage_correlation, "updater_decision", {"controller_cycle_duration_bucket": bucket})
                except Exception:
                    pass
            if diagnostics is not None:
                try:
                    diagnostics.finish_duration(DURATION_CONTROLLER_PROCESS, started_at)
                except Exception:
                    pass

    def __process_persist_transaction(self):
        """
        Advance the controller state
        This method should return relatively quickly as the heavy lifting is done by concurrent tasks
        :return:
        """
        diagnostics = getattr(self.__context, "performance_diagnostics", None)
        stage_timer = _ControllerProcessStageTimer(diagnostics)
        try:
            stage_timer.switch(DURATION_CONTROLLER_PROPAGATE_EXCEPTIONS)
            startup_validation_error = getattr(self, "_Controller__startup_validation_error", None)
            if startup_validation_error is not None:
                raise ControllerError(startup_validation_error)
            if getattr(self, "_Controller__startup_failed", False):
                raise ControllerError("Cannot process, controller startup failed")
            if not self.__started:
                raise ControllerError("Cannot process, controller is not started")
            self.__propagate_exceptions()
            self.__drain_lftp_operations()
            stage_timer.switch(DURATION_CONTROLLER_CLEANUP_COMMANDS)
            self.__cleanup_commands()
            stage_timer.switch(DURATION_CONTROLLER_PROCESS_COMMANDS)
            self.__process_commands()
            stage_timer.switch(DURATION_CONTROLLER_CONFIGURATION)
            refresh_generation = self.__consume_path_pair_refresh_request()
            if refresh_generation is not None:
                try:
                    self.__apply_path_pair_refresh()
                except Exception:
                    self.logger.exception("Ignoring path pair refresh failure")
                finally:
                    self.__mark_path_pair_refresh_completed(refresh_generation)
            lftp_reconfigure_requested = self.__consume_lftp_reconfigure_request()
            if lftp_reconfigure_requested:
                if self.__uses_async_lftp_owner():
                    def reconfigure_lftp() -> object:
                        # Publish the derived exclusion state only after all
                        # PTY-backed settings have been accepted.  A failure
                        # therefore leaves both runtime and controller state
                        # on the previous configuration until the request is
                        # retried.
                        self.__configure_lftp(runtime_reconfigure=True)
                        self.__exclude_patterns = Controller.__get_exclude_patterns(self.__context)
                        return None

                    if not self.__submit_lftp_operation("reconfigure", reconfigure_lftp):
                        self.__restore_lftp_reconfigure_request()
                else:
                    try:
                        self.__configure_lftp(runtime_reconfigure=True)
                        self.__exclude_patterns = Controller.__get_exclude_patterns(self.__context)
                    except Exception:
                        self.__restore_lftp_reconfigure_request()
                        self.logger.exception("Ignoring lftp reconfigure failure")
            stage_timer.switch(DURATION_MODEL_UPDATE)
            self.__sync_private_move_copies()
            diagnostic_roots = self.__incoming_recovery_downloading_roots()
            status_snapshot_before = self.__last_lftp_statuses
            self.__updater.update()
            self.__retire_verified_final_folder_resumes()
            # ModelUpdater replaces the controller's status list only when it
            # consumed a fresh poll; cached ticks retain the same list. Carry
            # that existing snapshot identity across this local boundary
            # without adding lifecycle state to Controller.
            status_snapshot_fresh = self.__last_lftp_statuses is not status_snapshot_before
            self.__record_incoming_recovery_root_defaults(
                diagnostic_roots, status_snapshot_fresh=status_snapshot_fresh,
            )
            stage_timer.switch(DURATION_CONTROLLER_AUXILIARY_REAP)
            self.__reap_idle_auxiliary_workers()
            stage_timer.switch(DURATION_CONTROLLER_DIAGNOSTICS)
            self.__log_memory_usage()
        finally:
            stage_timer.finish()

    def __best_effort_teardown(self, label: str, teardown: Callable[[], object]):
        try:
            teardown()
        except Exception:
            self.logger.exception(
                "Ignoring controller teardown failure during %s; continuing shutdown",
                label
            )

    __JOIN_TIMEOUT_IN_SECS = 2

    def __bounded_join(self, label: str, process: AppProcess) -> bool:
        self.__best_effort_teardown(label, lambda: process.join(self.__JOIN_TIMEOUT_IN_SECS))
        try:
            still_alive = process.is_alive()
        except (AssertionError, ValueError):
            still_alive = False
        if still_alive:
            self.logger.warning(
                "Worker %s did not exit within %ss; continuing teardown",
                getattr(process, "name", "?"),
                self.__JOIN_TIMEOUT_IN_SECS,
            )
        return not still_alive

    def __teardown_process(self,
                           label: str,
                           process: AppProcess | None,
                           *,
                           terminate: bool = True) -> bool:
        if process is None:
            return True
        if process.pid is None:
            # start() never succeeded; there is no child to terminate or join,
            # but parent-owned queues still need deterministic cleanup.
            self.__best_effort_teardown("{} close_queues".format(label), process.close_queues)
            return True
        if terminate:
            self.__best_effort_teardown("{} terminate".format(label), process.terminate)
        process_stopped = self.__bounded_join("{} join".format(label), process)
        if process_stopped:
            self.__best_effort_teardown("{} close_queues".format(label), process.close_queues)
        return process_stopped

    def __cleanup_active_command_processes_for_exit(self) -> None:
        active_command_processes = list(getattr(self, "_Controller__active_command_processes", []))
        if not active_command_processes:
            return

        for command_process in active_command_processes:
            self.__teardown_process(
                "active command process {}".format(getattr(command_process.process, "name", "?")),
                command_process.process,
            )
            if isinstance(command_process, CommandProcess):
                command_process.close_result_queue()

        with self.__command_state_lock():
            self.__active_command_processes = []

    def __report_dead_worker_once(self, worker: AppProcess | None, worker_name: str) -> None:
        if worker is None or worker.pid is None:
            return
        worker_id = id(worker)
        if worker_id in self.__reported_dead_workers:
            return
        try:
            alive = worker.is_alive()
        except (AssertionError, ValueError):
            alive = False
        if alive:
            return

        self.__reported_dead_workers.add(worker_id)
        self.logger.error(
            "%s worker has died; %s is disabled until restart.",
            worker_name,
            worker_name,
        )

    def exit(self):
        self.logger.debug("Exiting controller")
        lock_monitor = getattr(self, "_Controller__lock_monitor", None)
        if lock_monitor is not None:
            lock_monitor.stop()
        if self.__copy_ownership is not None:
            self.__copy_ownership.close()
        for command in self.__retry_moves.close(self.__manual_retry_moves()):
            for callback in command.callbacks:
                self.__best_effort_teardown(
                    "Retry Move callback",
                    lambda: callback.on_failure("Move retry outcome unavailable during shutdown", 503),
                )
        detached_render = getattr(self, "_Controller__detached_render", None)
        if isinstance(detached_render, DetachedRender):
            detached_render.close()
            self.__detached_render = None
        with self.__model_lock:
            # The web job can still serve the last published progress while Controller exits.
            self.__progress_publication_epoch = getattr(self, "_Controller__progress_publication_epoch", 0) + 1
            self.__retire_lftp_status_future_locked()
        self.__shutdown_collision_compare_worker()
        if self.__started or getattr(self, "_Controller__startup_failed", False):
            teardown_recorded = False

            def record_incoming_recovery_teardown(event: str) -> None:
                del event
                nonlocal teardown_recorded
                if teardown_recorded:
                    return
                teardown_recorded = True

            try:
                self.__lftp_executor_closing = True
                for intent in tuple(self.__deferred_queue_intents_map().values()):
                    if intent.stop_settlement is not None:
                        self.__notify_stop_callbacks(
                            intent.stop_settlement.take_callbacks() or [], False,
                            "Stop outcome unavailable during shutdown", 503,
                        )
                for operation in getattr(self, "_Controller__lftp_operations", []):
                    if getattr(operation, "stop", None) is not None:
                        self.__settle_stop_callbacks(operation, False, "Stop outcome unavailable during shutdown", 503)
                    dispatch = getattr(operation, "pending_dispatch", None)
                    if operation.action == "queue" and isinstance(dispatch, PendingQueueDispatch) and \
                            (guarded := dispatch.guarded_child or dispatch.guarded_staging) is not None:
                        dispatch.guarded_child = None
                        dispatch.guarded_staging = None
                        self.__notify_queue_failure_callbacks(guarded.command, "transfer backend is shutting down", 503)
                executor = getattr(self, "_Controller__lftp_executor", None)
                if executor is not None and self.__uses_async_lftp_owner():
                    # exit is queued behind any in-flight PTY operation. Do
                    # not wait indefinitely during process shutdown.
                    try:
                        try:
                            future = executor.submit(self.__lftp.exit)
                        except RuntimeError:
                            # A concurrent/previous teardown may have closed
                            # the pool between the state check and submit.
                            # There is no safe direct PTY fallback here.
                            self.logger.warning("Lftp executor was already closed during teardown")
                            record_incoming_recovery_teardown("controller_exit")
                        else:
                            try:
                                future.result(timeout=self.__JOIN_TIMEOUT_IN_SECS)
                            except TimeoutError:
                                self.logger.warning(
                                    "Lftp executor did not exit within %ss; continuing teardown",
                                    self.__JOIN_TIMEOUT_IN_SECS,
                                )
                                force_close = getattr(self.__lftp, "force_close", None)
                                if callable(force_close):
                                    record_incoming_recovery_teardown("controller_force_close")
                                    self.__best_effort_teardown(
                                        "lftp forced close",
                                        force_close,
                                    )
                                else:
                                    record_incoming_recovery_teardown("controller_exit")
                                try:
                                    future.result(timeout=0.5)
                                except TimeoutError:
                                    self.logger.warning(
                                        "Lftp executor remained blocked after forced close"
                                    )
                            else:
                                record_incoming_recovery_teardown("controller_exit")
                    finally:
                        executor.shutdown(wait=False, cancel_futures=True)
                        self.__lftp_executor = None
                else:
                    record_incoming_recovery_teardown("controller_exit")
                    self.__lftp.exit()
            except LftpError as exc:
                record_incoming_recovery_teardown("controller_exit")
                self.logger.warning("Ignoring lftp teardown failure: {}".format(exc))
            except Exception:
                record_incoming_recovery_teardown("controller_exit")
                self.logger.exception("Ignoring lftp teardown failure; continuing shutdown")
            finally:
                self.__cleanup_active_command_processes_for_exit()
                active_scan_process_stopped = self.__teardown_process("active scan process", self.__active_scan_process)
                self.__teardown_process("local scan process", self.__local_scan_process)
                self.__teardown_process("remote scan process", self.__remote_scan_process)
                self.__teardown_process("extract process", self.__extract_process)
                self.__teardown_process("validate process", self.__validate_process)
                if active_scan_process_stopped:
                    self.__best_effort_teardown("active scanner close", self.__active_scanner.close)
                self.__best_effort_teardown("mp logger stop", self.__mp_logger.stop)
                self.__started = False
                self.__startup_failed = False
                self.logger.info("Exited controller")

    def get_model_files(self) -> List[ModelFile]:
        """
        Returns a copy of all the model files
        :return:
        """
        with self.__model_lock:
            model_files = self.__get_model_files()
        return model_files

    def get_model_file_command_identities(self) -> tuple[ModelFileCommandIdentity, ...]:
        """Return immutable rendered identities needed to resolve commands.

        Unlike :meth:`get_model_files`, this API never copies a ``ModelFile``
        tree.  The tuple is replaced only after an authoritative model
        publication, so each HTTP read sees one coherent snapshot without
        retaining model references.
        """
        return getattr(self, "_Controller__model_file_command_identities", ())

    @staticmethod
    def _prepare_model_file_command_identities(shape, *, limit=None):
        """Read exactly the rendered shape; ordinary publication is unlimited."""
        identities: list[ModelFileCommandIdentity] = []
        roots = shape.iter_files_by_id()
        if limit is None:
            frontier = list(roots)
        else:
            frontier = []
            for root in roots:
                if len(frontier) >= limit:
                    return None
                frontier.append(root)
        seen = set()
        while frontier:
            file = frontier.pop()
            if limit is not None:
                if len(identities) + 1 + len(frontier) + file.child_count > limit or file.file_id in seen:
                    return None
                if file.file_id != ModelFile.build_file_id(file.full_path, file.path_pair_id):
                    return None
                seen.add(file.file_id)
            identities.append((file.file_id, file.name, file.path_pair_id))
            frontier.extend(file.get_children())
        return tuple(identities)

    def _prepare_owner_command_additions(self, additions: Model, live: Model):
        """Splice changed roots into the current immutable command order."""
        if getattr(self, "_Controller__model_file_command_identity_generation", None) != live.structure_generation:
            return None
        inserted = self._prepare_model_file_command_identities(additions, limit=64)
        if not inserted:
            return None
        previous = self.get_model_file_command_identities()

        def root_id(identity):
            file_id, _, pair_id = identity
            if pair_id is None:
                raise ModelPageCursorError("Detached commands require a path-pair identity")
            path = self.__scoped_file_path(pair_id, file_id)
            return ModelFile.build_file_id(path.split(os.sep, 1)[0], pair_id)

        # The ordinary snapshot visits canonical roots in descending order,
        # keeping all descendants of one root consecutive. Binary searches
        # find insertion points without revisiting unaffected model trees.
        try:
            branches = {}
            for identity in inserted:
                branches.setdefault(root_id(identity), []).append(identity)
            at = {}
            for root, branch in branches.items():
                low, high = 0, len(previous)
                while low < high:
                    position = (low + high) // 2
                    current = root_id(previous[position])
                    if current == root:
                        return None
                    if current > root:
                        low = position + 1
                    else:
                        high = position
                at.setdefault(low, []).extend(branch)
        except ModelPageCursorError:
            return None
        merged = []
        applied = 0
        for index, branch in sorted(at.items()):
            merged.extend(previous[applied:index])
            merged.extend(branch)
            applied = index
        merged.extend(previous[applied:])
        return tuple(merged)

    def _install_owner_model_file_command_identities_locked(self, identities) -> None:
        """Install an owner-prevalidated command snapshot before notifications."""
        self.__model_file_command_identities = identities
        self.__model_file_command_identity_generation = self.__model.structure_generation

    def _refresh_model_file_command_identities_locked(self) -> None:
        """Publish all rendered command identities while the model lock is held."""
        self.__model_file_command_identities = Controller._prepare_model_file_command_identities(self.__model)
        self.__model_file_command_identity_generation = self.__model.structure_generation

    def __get_command_model_file(self, file_id: str) -> ModelFile:
        """Resolve a root directly, or an exact rendered descendant for commands."""
        try:
            return self.__model.get_file(file_id)
        except ModelError:
            frontier = list(self.__model.iter_files_by_id())
            while frontier:
                file = frontier.pop()
                if file.file_id == file_id:
                    return file
                frontier.extend(file.get_children())
        raise ModelError("File does not exist in the model")

    def _get_model_root_references(self) -> List[ModelFile]:
        """Shallow, controller-internal root snapshot for same-process consumers.

        Callers must treat returned files as read-only.  Public model APIs
        continue to return deep copies for isolation across their boundary.
        """
        with self.__model_lock:
            return list(self.__model.iter_files_by_id())

    @staticmethod
    def _model_scope_id(path_pair_id: Optional[str]) -> str:
        return path_pair_id if path_pair_id is not None else MODEL_LEGACY_SCOPE_ID

    @staticmethod
    def _model_state_name(file: ModelFile) -> str:
        return file.state.name.lower()

    @staticmethod
    def _model_file_page_record(file: ModelFile) -> dict[str, object]:
        """Build one JSON-ready, shallow model record while the model is locked.

        Do not copy the ModelFile and, in particular, do not walk descendants
        here.  Children are fetched through the scoped child-page endpoint.
        """
        child_count = file.child_count
        return {
            "name": file.name,
            "is_dir": file.is_dir,
            "state": Controller._model_state_name(file),
            "remote_size": file.remote_size,
            "local_size": file.local_size,
            "remote_present": file.remote_present,
            "local_present": file.local_present,
            "remote_has_transferable_content": file.remote_has_transferable_content,
            "transferred_size": file.transferred_size,
            "display_size_total": file.display_size_total,
            "display_transferred_size": file.display_transferred_size,
            "download_progress": file.download_progress,
            "downloading_speed": file.downloading_speed,
            "eta": file.eta,
            "is_extractable": file.is_extractable,
            "is_stoppable": file.is_stoppable,
            "current_child_active": file.current_child_active,
            "explicitly_stopped": file.explicitly_stopped,
            "complete_local_coverage": file.complete_local_coverage,
            "local_created_timestamp": str(file.local_created_timestamp.timestamp()) if file.local_created_timestamp else None,
            "local_modified_timestamp": str(file.local_modified_timestamp.timestamp()) if file.local_modified_timestamp else None,
            "remote_created_timestamp": str(file.remote_created_timestamp.timestamp()) if file.remote_created_timestamp else None,
            "remote_modified_timestamp": str(file.remote_modified_timestamp.timestamp()) if file.remote_modified_timestamp else None,
            "downloaded_timestamp": str(file.downloaded_timestamp.timestamp()) if file.downloaded_timestamp else None,
            "full_path": file.full_path,
            "file_id": file.file_id,
            "path_pair_id": file.path_pair_id,
            "path_pair_name": file.path_pair_name,
            "validation_progress": file.validation_progress,
            "validation_error": file.validation_error,
            "corrupt_chunks": file.corrupt_chunks,
            "final_move_succeeded": file.final_move_succeeded,
            "final_move_pending": file.final_move_pending,
            "final_move_active": file.final_move_active,
            # Keep the established object shape without smuggling the tree
            # through a page response.
            "children": [],
            "child_count": child_count,
            "has_children": child_count > 0,
        }

    def _model_file_page_record_with_overlay(self, file: ModelFile) -> dict[str, object]:
        # Root publication is materialized by Model at the mutation/version
        # boundary.  Retain the live root's shallow structural fields while
        # applying only the already-committed effective counters.
        record = self._model_file_page_record(file)
        record.update(self._model_file_progress_presentation(file))
        return record

    def _model_file_progress_presentation(self, file: ModelFile) -> dict[str, object]:
        """Return the one live-progress projection shared by pages and summaries.

        LFTP counters do not grant command authority. A saved folder Queue can
        report its own waiting state while the restart scanner revalidates it.
        """
        published = self.__model.published_file(file.file_id)
        if published is None:
            return {
                "download_progress": file.download_progress,
                "transferred_size": file.transferred_size,
                "downloading_speed": file.downloading_speed,
                "eta": file.eta,
            }
        presentation = {
            "download_progress": published.download_progress,
            "transferred_size": published.transferred_size,
            "downloading_speed": published.downloading_speed,
            "eta": published.eta,
        }
        if Controller.__startup_folder_is_published_queued(self.__model, file, published):
            presentation["state"] = "queued"
        return presentation

    @staticmethod
    def __startup_folder_is_published_queued(model: Model, file: ModelFile, published: ModelFile) -> bool:
        return file.is_dir and file.state == ModelFile.State.DEFAULT and \
            model.has_startup_folder_queue(file.file_id) is True and published.state == ModelFile.State.QUEUED

    @staticmethod
    def _model_record_visible_state(file: ModelFile) -> str:
        if (file.final_move_active or file.final_move_pending and file.complete_local_coverage) and \
                not file.explicitly_stopped and not file.final_move_succeeded and \
                file.state in {
                    ModelFile.State.DEFAULT,
                    ModelFile.State.DOWNLOADING,
                    ModelFile.State.DOWNLOADED,
                }:
            return "moving"
        if file.local_present and not file.remote_has_transferable_content:
            if not (file.final_move_pending and file.complete_local_coverage):
                return "local_only"
        has_display_union = file.display_size_total is not None and \
            file.display_transferred_size is not None
        has_complete_display_union = file.display_size_total is not None and \
            file.display_transferred_size is not None and file.display_size_total > 0 and \
            file.display_transferred_size >= file.display_size_total
        progress_total = file.display_size_total if has_display_union else file.remote_size
        progress_transferred = file.display_transferred_size if has_display_union else file.transferred_size
        has_complete_progress = file.complete_local_coverage and \
            (not has_display_union or has_complete_display_union) and \
            not file.explicitly_stopped
        has_retained_progress = (
            file.remote_has_transferable_content
            and (progress_total or 0) > 0
            and ((progress_transferred or 0) > 0 or (file.download_progress or 0) > 0)
        )
        if file.state in (ModelFile.State.DEFAULT, ModelFile.State.DOWNLOADED) and \
                file.explicitly_stopped:
            return "stopped"
        if file.state == ModelFile.State.DEFAULT:
            if has_complete_progress:
                return "downloaded"
            if file.is_dir and file.current_child_active:
                return "downloading"
            if has_retained_progress:
                return "stopped"
        if file.state == ModelFile.State.DOWNLOADED:
            return "downloaded"
        return file.state.name.lower()

    @staticmethod
    def __scoped_file_path(scope_id: str, file_id: str) -> str:
        """Decode one canonical ModelFile identity without searching the model."""
        if scope_id == MODEL_LEGACY_SCOPE_ID:
            path = file_id
        else:
            try:
                payload = json.loads(file_id)
            except (TypeError, ValueError) as exc:
                raise ModelPageCursorError("File identity is malformed") from exc
            if (
                not isinstance(payload, list) or len(payload) != 2
                or payload[0] != scope_id or not isinstance(payload[1], str)
            ):
                raise ModelPageCursorError("File identity is outside this path-pair scope")
            path = payload[1]
        if not isinstance(path, str) or not path or os.path.isabs(path):
            raise ModelPageCursorError("File identity is malformed")
        normalized = os.path.normpath(path)
        if normalized in {".", ".."} or normalized.startswith(".." + os.sep):
            raise ModelPageCursorError("File identity is malformed")
        expected_path_pair_id = None if scope_id == MODEL_LEGACY_SCOPE_ID else scope_id
        if ModelFile.build_file_id(normalized, expected_path_pair_id) != file_id:
            raise ModelPageCursorError("File identity is not canonical")
        return normalized

    def __resolve_scoped_model_file(self, scope_id: str, file_id: str) -> ModelFile:
        path = self.__scoped_file_path(scope_id, file_id)
        components = path.split(os.sep)
        if not components or any(not component for component in components):
            raise ModelPageCursorError("File identity is malformed")
        expected_path_pair_id = None if scope_id == MODEL_LEGACY_SCOPE_ID else scope_id
        root_id = ModelFile.build_file_id(components[0], expected_path_pair_id)
        try:
            current = self.__model.get_file(root_id)
        except ModelError as exc:
            raise ModelPageCursorError("File does not exist in this path-pair scope") from exc
        if current.path_pair_id != expected_path_pair_id:
            raise ModelPageCursorError("File is outside this path-pair scope")
        for component in components[1:]:
            current = next((child for child in current.iter_children() if child.name == component), None)
            if current is None:
                raise ModelPageCursorError("File does not exist in this path-pair scope")
        if current.file_id != file_id:
            raise ModelPageCursorError("File identity is not canonical")
        return current

    def __scoped_model_file_candidates(
        self, scope_id: str, parent_file_id: Optional[str]
    ) -> Iterable[ModelFile]:
        if parent_file_id is not None:
            return self.__resolve_scoped_model_file(scope_id, parent_file_id).iter_children()
        expected_path_pair_id = None if scope_id == MODEL_LEGACY_SCOPE_ID else scope_id

        def roots() -> Iterable[ModelFile]:
            for candidate in self.__model.iter_files_by_id():
                if candidate.path_pair_id == expected_path_pair_id:
                    yield candidate
        return roots()

    def __bounded_model_page_files(
        self,
        candidates: Iterable[ModelFile],
        limit: int,
        cursor_file_id: Optional[str],
        cursor_sort_key: Optional[tuple[object, ...]],
        scope_id: str, parent_file_id: Optional[str],
    ) -> tuple[int, list[ModelFile], bool]:
        del scope_id
        after_id = cursor_file_id
        if cursor_sort_key is not None and len(cursor_sort_key) == 1 and isinstance(cursor_sort_key[0], str):
            after_id = cursor_sort_key[0]
        total = 0
        if parent_file_id is None:
            # Model.iter_files_by_id is a controller-lock-stable canonical
            # identity index. Root cursors never depend on mutable view state.
            selected: list[ModelFile] = []
            has_successor = False
            for candidate in candidates:
                total += 1
                if after_id is not None and candidate.file_id <= after_id:
                    continue
                if len(selected) < limit:
                    selected.append(candidate)
                else:
                    has_successor = True
            return total, selected, has_successor

        # Children are not part of the dashboard transport path, but retain a
        # bounded identity page for API symmetry without copying their list.
        selected_heap: list[tuple[_ReverseModelSortKey, int, ModelFile]] = []
        has_successor = False
        serial = 0
        for candidate in candidates:
            total += 1
            key = (candidate.file_id,)
            if after_id is not None and candidate.file_id <= after_id:
                continue
            entry = (_ReverseModelSortKey(key), serial, candidate)
            serial += 1
            if len(selected_heap) < limit:
                heapq.heappush(selected_heap, entry)
            elif key < selected_heap[0][0].key:
                heapq.heapreplace(selected_heap, entry)
                has_successor = True
            else:
                has_successor = True
        selected = [entry[2] for entry in selected_heap]
        selected.sort(key=lambda file: file.file_id)
        return total, selected, has_successor

    def __get_model_page_locked(
        self,
        scope_id: str,
        limit: int,
        cursor_file_id: Optional[str] = None,
        cursor_version: Optional[int] = None,
        cursor_sort_key: Optional[tuple[object, ...]] = None,
        parent_file_id: Optional[str] = None, sort_mode: int = 1, status_filter: Optional[str] = None,
        name_filter: Optional[str] = None,
    ) -> dict[str, object]:
        expected_path_pair_id = None if scope_id == MODEL_LEGACY_SCOPE_ID else scope_id
        version = self.__model.scope_version(expected_path_pair_id)
        total, page_files, has_successor = self.__bounded_model_page_files(
            self.__scoped_model_file_candidates(scope_id, parent_file_id),
            limit, cursor_file_id, cursor_sort_key, scope_id, parent_file_id,
        )
        next_cursor_file_id = None
        if has_successor and page_files:
            next_cursor_file_id = page_files[-1].file_id
        page = {
            "model_version": version,
            # Private handler correlation captured by the same model-lock
            # snapshot as this scoped page. It is stripped before transport.
            "_global_model_version": self.__model.version,
            "path_pair_id": scope_id,
            "parent_file_id": parent_file_id,
            "limit": limit,
            "total": total,
            "records": [self._model_file_page_record_with_overlay(file) for file in page_files],
            # The handler turns this identity/version pair into an opaque
            # cursor; keeping it primitive here lets the controller stay HTTP
            # agnostic and makes atomic setup reusable by SSE.
            "next_cursor_file_id": next_cursor_file_id,
            "next_cursor_sort_key": (page_files[-1].file_id,) if next_cursor_file_id else None,
        }
        breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
        if _breadcrumb_effectively_enabled(breadcrumb_trace, "model_stream", "debug"):
            # Capture only the standing aggregate authority projection while
            # this page still shares the controller model-lock snapshot.  It
            # remains an internal breadcrumb handoff and is never transported.
            page[_SCAN_AUTHORITY_STREAM_PROJECTION_KEY] = \
                _bounded_scan_authority_stream_projection(
                    getattr(self, "_Controller__scan_authority_snapshot", {}),
                )
        return page

    def get_model_page(
        self,
        scope_id: str,
        limit: int,
        cursor_file_id: Optional[str] = None,
        cursor_version: Optional[int] = None,
        cursor_sort_key: Optional[tuple[object, ...]] = None,
        parent_file_id: Optional[str] = None, sort_mode: int = 1, status_filter: Optional[str] = None,
        name_filter: Optional[str] = None, *, lock_timeout: Optional[float] = None,
    ) -> dict[str, object]:
        if not _model_page_snapshot_trace_enabled(self):
            acquired = self.__model_lock.acquire() if lock_timeout is None else self.__model_lock.acquire(timeout=lock_timeout)
            if not acquired:
                raise ModelPageBusyError("model lock acquisition timed out")
            try:
                return self.__get_model_page_locked(
                    scope_id, limit, cursor_file_id, cursor_version, cursor_sort_key,
                    parent_file_id, sort_mode, status_filter, name_filter,
                )
            finally:
                self.__model_lock.release()

        wait_started_ns = time.monotonic_ns()
        lock_acquired_ns: Optional[int] = None
        snapshot_started_ns: Optional[int] = None
        snapshot_finished_ns: Optional[int] = None
        lock_hold_finished_ns: Optional[int] = None
        page: Optional[dict[str, object]] = None
        scope_version: object = None
        global_version: object = None
        outcome = "success"
        error_class = "unknown"
        acquired = False
        try:
            try:
                acquired = bool(self.__model_lock.acquire() if lock_timeout is None else
                                self.__model_lock.acquire(timeout=lock_timeout))
            except BaseException as error:
                outcome = "error"
                error_class = _model_page_snapshot_error_class(error)
                raise
            if not acquired:
                outcome = "error"
                error_class = "unknown"
                if lock_timeout is not None:
                    raise ModelPageBusyError("model lock acquisition timed out")
                raise RuntimeError("model lock acquisition failed")
            lock_acquired_ns = time.monotonic_ns()
            snapshot_started_ns = lock_acquired_ns
            try:
                page = self.__get_model_page_locked(
                    scope_id, limit, cursor_file_id, cursor_version, cursor_sort_key,
                    parent_file_id, sort_mode, status_filter, name_filter,
                )
                if isinstance(page, dict):
                    scope_version = page.get("model_version")
                    global_version = page.get("_global_model_version")
                return page
            except BaseException as error:
                outcome = "error"
                error_class = _model_page_snapshot_error_class(error)
                raise
            finally:
                snapshot_finished_ns = time.monotonic_ns()
                lock_hold_finished_ns = snapshot_finished_ns
                self.__model_lock.release()
                acquired = False
        finally:
            if acquired:
                # A production RLock acquire is always successful. Keep this
                # fallback balanced for narrow test doubles without masking a
                # page failure with diagnostic cleanup.
                try:
                    lock_hold_finished_ns = time.monotonic_ns()
                    self.__model_lock.release()
                except Exception:
                    pass
            _record_model_page_snapshot(
                self, scope_id, scope_version, global_version,
                _model_page_snapshot_duration_ms(wait_started_ns, lock_acquired_ns),
                _model_page_snapshot_duration_ms(lock_acquired_ns, lock_hold_finished_ns),
                _model_page_snapshot_duration_ms(snapshot_started_ns, snapshot_finished_ns),
                outcome, error_class,
            )

    def get_model_page_and_add_listener(
        self,
        listener: IModelListener,
        scope_id: str,
        limit: int,
        cursor_file_id: Optional[str] = None,
        cursor_version: Optional[int] = None,
        cursor_sort_key: Optional[tuple[object, ...]] = None,
        parent_file_id: Optional[str] = None, sort_mode: int = 1, status_filter: Optional[str] = None,
        name_filter: Optional[str] = None,
    ) -> dict[str, object]:
        """Atomically register a scoped listener and return its initial page."""
        diagnostics = getattr(self.__context, "performance_diagnostics", None)
        if diagnostics is not None:
            diagnostics.increment("model_scoped_snapshot_registrations")
        with self.__model_lock:
            page = self.__get_model_page_locked(
                scope_id, limit, cursor_file_id, cursor_version, cursor_sort_key, parent_file_id, sort_mode, status_filter, name_filter
            )
            self.__model.add_listener(listener)
            return page

    def get_model_root_updates(self, scope_id: str, file_ids: Iterable[str]) -> dict[str, object]:
        """Map primitive changed identities to bounded shallow root patches.

        Listener queues deliberately retain no ModelFile references.  A child
        identity maps to its root at emission time so dashboard rows can patch
        without rescanning the selected scope.
        """
        expected_path_pair_id = None if scope_id == MODEL_LEGACY_SCOPE_ID else scope_id
        try:
            selected = _private_terminal_target()
        except Exception:
            selected = None
        diagnostic = None
        with self.__model_lock:
            root_ids: set[str] = set()
            for file_id in file_ids:
                try:
                    path = self.__scoped_file_path(scope_id, file_id)
                except ModelPageCursorError:
                    continue
                root_name = path.split(os.sep)[0]
                root_ids.add(ModelFile.build_file_id(root_name, expected_path_pair_id))
            records: list[dict[str, object]] = []
            removed_root_ids: list[str] = []
            for root_id in sorted(root_ids):
                try:
                    root = self.__model.get_file(root_id)
                except ModelError:
                    removed_root_ids.append(root_id)
                    continue
                if root.path_pair_id == expected_path_pair_id:
                    records.append(self._model_file_page_record_with_overlay(root))
                    if selected is not None and root_id == selected[0]:
                        try:
                            source = self.__model.private_selected_publication(root_id)
                            diagnostic = {"source": source or {"source": "omitted"},
                                          "projection_ref": secrets.token_hex(12)}
                        except Exception:
                            diagnostic = None
                else:
                    removed_root_ids.append(root_id)
            result = {
                "model_version": self.__model.scope_version(expected_path_pair_id),
                "_global_model_version": self.__model.version,
                "records": records,
                "removed_file_ids": removed_root_ids,
            }
            if diagnostic is not None:
                result["_private_projection_ref"] = diagnostic["projection_ref"]
        if diagnostic is not None and selected is not None:
            try:
                _private_terminal_emit(self, selected[0], "scoped_projection", {
                    **diagnostic, "scope_version": result["model_version"],
                    "global_version": result["_global_model_version"],
                })
            except Exception:
                pass
        return result

    def get_model_scope_version_snapshot(self, scope_id: str) -> dict[str, int]:
        """Capture scoped and global versions atomically for an SSE reset."""
        expected_path_pair_id = None if scope_id == MODEL_LEGACY_SCOPE_ID else scope_id
        with self.__model_lock:
            return {
                "model_version": self.__model.scope_version(expected_path_pair_id),
                "_global_model_version": self.__model.version,
            }

    def _publish_scan_authority_snapshot(self, snapshot: dict[str, object]) -> dict[str, object]:
        """Atomically publish the diagnostic scan-authority identity.

        The updater calls this after source adoption and the unknown overlay
        have settled.  Keeping the identity and model version assignment under
        the model lock makes a summary read either the prior authority
        snapshot or this complete publication, never a mixed projection.
        """
        with self.__model_lock:
            previous_id = getattr(self, "_Controller__scan_authority_publication_id", 0)
            if type(previous_id) is not int or previous_id < 0:
                previous_id = 0
            previous_snapshot = getattr(self, "_Controller__scan_authority_snapshot", {})
            if isinstance(previous_snapshot, dict):
                snapshot_id = previous_snapshot.get("publication_id")
                if type(snapshot_id) is int and snapshot_id > previous_id:
                    previous_id = snapshot_id
            publication_id = previous_id + 1
            model_version = getattr(self.__model, "version", None)
            if type(model_version) is not int or model_version < 0:
                model_version = previous_snapshot.get("model_version", 0) \
                    if isinstance(previous_snapshot, dict) else 0
            if type(model_version) is not int or model_version < 0:
                model_version = 0
            published = dict(snapshot)
            published["publication_id"] = publication_id
            published["model_version"] = model_version
            self.__scan_authority_publication_id = publication_id
            self.__scan_authority_snapshot = published
            return dict(published)

    def _record_authority_handoff_publication(
            self, snapshot: object,
            covered_path_pair_ids: object = None,
    ) -> None:
        """Link one final model publication to retained Queue authority intent."""
        if not isinstance(snapshot, dict) or snapshot.get("final") is not True:
            return
        if not _authority_handoff_trace_enabled(self):
            return
        if not isinstance(covered_path_pair_ids, (set, frozenset)):
            return
        deferred_intents = getattr(self, "_Controller__deferred_queue_intents", None)
        deferred_values = deferred_intents.values() if isinstance(deferred_intents, dict) else ()
        for index, intent in enumerate(deferred_values):
            if index >= _AUTHORITY_HANDOFF_MAX_INTENTS:
                break
            if not isinstance(intent, DeferredQueueIntent) or \
                    type(intent.phase) is not str or intent.phase not in ("initial_rescan", "rescan") or \
                    intent.path_pair_id not in covered_path_pair_ids:
                continue
            self._record_authority_handoff_breadcrumb(
                intent.file_id,
                event="publication",
                side="both",
                outcome="published",
                covered=True,
            )

    def get_model_summary(self, max_age_seconds: float = 0.0) -> dict[str, object]:
        """Return compact root-only counts; deliberately no file tree records."""
        with self.__model_lock:
            now = time.monotonic()
            inventory_snapshot = getattr(
                getattr(self, "_Controller__model_builder", None), "local_library_inventory_snapshot", None,
            )
            inventory_revision, local_inventory = inventory_snapshot() if callable(inventory_snapshot) else (0, {})
            unknown_snapshotter = getattr(
                getattr(self, "_Controller__model_builder", None),
                "unknown_local_path_pair_ids_snapshot",
                None,
            )
            unknown_snapshot = unknown_snapshotter() if callable(unknown_snapshotter) else ()
            if not isinstance(unknown_snapshot, (set, frozenset, list, tuple)):
                unknown_snapshot = ()
            unknown_local_path_pair_ids = frozenset(
                value for value in unknown_snapshot
                if value is None or isinstance(value, str)
            )
            cached_summary = getattr(self, "_Controller__model_summary_cache", None)
            cached_at = getattr(self, "_Controller__model_summary_cache_at", 0.0)
            scan_authority_snapshot = getattr(self, "_Controller__scan_authority_snapshot", {})
            if not isinstance(scan_authority_snapshot, dict):
                scan_authority_snapshot = {}
            scan_authority_semantic_snapshot = _scan_authority_semantic_snapshot(
                scan_authority_snapshot
            )
            if (
                max_age_seconds > 0 and isinstance(cached_summary, dict)
                and cached_summary.get("model_version") == self.__model.version
                and getattr(self, "_Controller__model_summary_cache_inventory_revision", -1) == inventory_revision
                and getattr(
                    self, "_Controller__model_summary_cache_unknown_local_path_pair_ids", frozenset()
                ) == unknown_local_path_pair_ids
                and getattr(
                    self, "_Controller__model_summary_cache_scan_authority_snapshot", {}
                ) == scan_authority_semantic_snapshot
                and now - cached_at < max_age_seconds
            ):
                # Keep the cached projection current for diagnostics-only
                # publication identity changes without rebuilding or
                # invalidating the semantic summary.
                cached_summary["scan_authority"] = dict(scan_authority_snapshot)
                self.__model_summary_cache_scan_authority_snapshot = dict(
                    scan_authority_semantic_snapshot
                )
                return cached_summary
            summaries: dict[str, dict[str, object]] = {}

            def summary_for(scope_id: str) -> dict[str, object]:
                inventory = local_inventory.get(None if scope_id == MODEL_LEGACY_SCOPE_ID else scope_id)
                path_pair = getattr(self, "_Controller__path_pairs_by_id", {}).get(scope_id)
                return summaries.setdefault(scope_id, {
                    "path_pair_id": scope_id,
                    "path_pair_name": getattr(path_pair, "name", None),
                    "root_count": 0,
                    "remote_size": 0,
                    "local_size": 0,
                    "transferred_size": 0,
                    "downloading_speed": 0,
                    "remaining_bytes": 0,
                    "active_eta_seconds_max": None,
                    "active_count": 0,
                    "queued_count": 0,
                    "completed_count": 0,
                    "state_counts": {},
                    "visible_state_counts": {},
                    "reconciled_local": scope_id in effective_reconciled_local_scopes,
                    "reconciled_remote": scope_id in reconciled_remote_scopes,
                    "local_library_file_count": getattr(inventory, "file_count", None),
                    "local_library_size": getattr(inventory, "size", None),
                    "local_library_state": getattr(inventory, "state", "waiting_for_scan"),
                })

            reconciled_local_scopes = {
                self._model_scope_id(value) for value in self.__reconciled_local_path_pair_ids
            }
            reconciled_remote_scopes = {
                self._model_scope_id(value) for value in self.__reconciled_remote_path_pair_ids
            }
            unknown_local_scopes = {
                self._model_scope_id(value)
                for value in unknown_local_path_pair_ids
            }
            effective_reconciled_local_scopes = reconciled_local_scopes - unknown_local_scopes
            for inventory_pair_id in local_inventory:
                summary_for(self._model_scope_id(inventory_pair_id))
            for file in self.__model.iter_files():
                scope_id = self._model_scope_id(file.path_pair_id)
                summary = summary_for(scope_id)
                presentation = self._model_file_progress_presentation(file)
                if summary["path_pair_name"] is None and file.path_pair_name is not None:
                    summary["path_pair_name"] = file.path_pair_name
                summary["root_count"] = int(summary["root_count"]) + 1
                # Match the legacy path-pair card: roots without a positive
                # remote size still contribute state counts, but not byte
                # totals. Completion prefers transferred bytes, then local.
                display_total = file.display_size_total if file.display_size_total is not None else file.remote_size
                display_completed = file.display_transferred_size if file.display_transferred_size is not None else presentation["transferred_size"]
                if display_total is not None and display_total > 0:
                    completed_bytes = display_completed
                    if completed_bytes is None:
                        completed_bytes = file.local_size
                    completed_bytes = min(max(completed_bytes or 0, 0), display_total)
                    summary["remote_size"] = int(summary["remote_size"]) + display_total
                    summary["transferred_size"] = int(summary["transferred_size"]) + completed_bytes
                    summary["local_size"] = int(summary["local_size"]) + completed_bytes
                state_counts = cast(dict[str, int], summary["state_counts"])
                state = presentation.get("state") or self._model_state_name(file)
                state_counts[state] = state_counts.get(state, 0) + 1
                visible_state_counts = cast(dict[str, int], summary["visible_state_counts"])
                visible_state = presentation.get("state") or self._model_record_visible_state(file)
                visible_state_counts[visible_state] = visible_state_counts.get(visible_state, 0) + 1
                if file.state == ModelFile.State.DOWNLOADING or visible_state == "moving":
                    summary["active_count"] = int(summary["active_count"]) + 1
                    if file.state == ModelFile.State.DOWNLOADING:
                        speed = presentation["downloading_speed"]
                        summary["downloading_speed"] = int(summary["downloading_speed"]) + (speed if isinstance(speed, int) else 0)
                        if file.remote_size is not None:
                            summary["remaining_bytes"] = int(summary["remaining_bytes"]) + max(
                                0, file.remote_size - (presentation["transferred_size"] or 0)
                            )
                        eta = presentation["eta"]
                        if isinstance(eta, int):
                            current_eta = summary["active_eta_seconds_max"]
                            summary["active_eta_seconds_max"] = max(
                                current_eta if isinstance(current_eta, int) else 0, eta
                            )
                elif state == "queued":
                    summary["queued_count"] = int(summary["queued_count"]) + 1
                elif visible_state in {"downloaded", "extracted"}:
                    summary["completed_count"] = int(summary["completed_count"]) + 1
            summary = {
                "model_version": self.__model.version,
                "path_pairs": [summaries[key] for key in sorted(summaries)],
                "scan_authority": dict(scan_authority_snapshot),
            }
            self.__model_summary_cache = summary
            self.__model_summary_cache_at = now
            self.__model_summary_cache_inventory_revision = inventory_revision
            self.__model_summary_cache_unknown_local_path_pair_ids = unknown_local_path_pair_ids
            self.__model_summary_cache_scan_authority_snapshot = dict(
                scan_authority_semantic_snapshot
            )
            return summary

    def notify_model_summary_changed(self) -> None:
        """Publish a bounded summary-only state change without altering roots."""
        with self.__model_lock:
            self.__model.notify_summary_changed()

    def get_model_summary_and_add_listener(self, listener: IModelListener) -> dict[str, object]:
        """Atomically subscribe a compact-summary stream after its snapshot."""
        diagnostics = getattr(self.__context, "performance_diagnostics", None)
        if diagnostics is not None:
            diagnostics.increment("model_summary_snapshot_registrations")
        with self.__model_lock:
            summary = self.get_model_summary()
            self.__model.add_listener(listener)
            return summary

    def is_scoped_model_stream_breadcrumb_enabled(self) -> bool:
        """Return the fail-closed gate for opt-in scoped-stream timing."""
        breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
        return _breadcrumb_effectively_enabled(breadcrumb_trace, "model_stream", "debug")

    def record_scoped_model_stream_breadcrumb(
            self, phase: str, scope_id: object, page: object = None,
            details: Optional[dict[str, object]] = None,
    ) -> None:
        """Record bounded, identity-free scoped-stream handshake/timing evidence.

        Timing records intentionally carry only an opaque scope correlation,
        the collector's UTC timestamp, bounded model versions, and monotonic
        duration buckets.  Browser joins therefore remain temporal and
        scope/version based, with ambiguity unresolved; no browser/session
        identity is accepted here.
        """
        breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
        if not _breadcrumb_effectively_enabled(breadcrumb_trace, "model_stream", "debug"):
            return
        if phase not in {"atomic_registered", "initial_page_emitted"} and \
                phase not in _SCOPED_MODEL_STREAM_TIMING_PHASES:
            return
        if phase in {"atomic_registered", "initial_page_emitted"} and not isinstance(page, dict):
            return
        if not isinstance(page, dict):
            page = {}
        records = page.get("records")
        record_count = len(records) if isinstance(records, list) else 0
        version = page.get("model_version")
        authority = _bounded_scan_authority_stream_projection(
            page.get(_SCAN_AUTHORITY_STREAM_PROJECTION_KEY),
        )
        try:
            if phase in {"atomic_registered", "initial_page_emitted"}:
                details = {
                    "phase": phase,
                    "scope_kind": "legacy" if scope_id == MODEL_LEGACY_SCOPE_ID else "scoped",
                    "record_count_bucket": "0" if record_count < 1 else "1" if record_count == 1 else "2-4" if record_count <= 4 else "5+",
                    "model_version": version if type(version) is int and version >= 0 else None,
                    "next_page": type(page.get("next_cursor")) is str,
                    # Preserve the scoped-page version separately from the
                    # aggregate scan publication, without retaining scope or
                    # record identities.
                    "stream_linkage": "linked" if type(version) is int and version >= 0 else "unlinked",
                    "scan_publication_id": authority["publication_id"],
                    "scan_global_version": authority["model_version"],
                    "scan_local_generation": authority["local_scan_generation"],
                    "scan_remote_generation": authority["remote_scan_generation"],
                    "scan_outcome": authority["outcome"],
                    "scan_reason": authority["reason"],
                }
            else:
                supplied = details if isinstance(details, dict) else {}
                supplied_outcome = supplied.get("outcome")
                outcome = supplied_outcome if (
                    type(supplied_outcome) is str and
                    supplied_outcome in _SCOPED_MODEL_STREAM_TIMING_OUTCOMES
                ) else "unknown"
                supplied_duration = supplied.get("duration_ms")
                duration_ms = (
                    min(_SCOPED_MODEL_STREAM_TIMING_DURATION_MAX_MS, supplied_duration)
                    if type(supplied_duration) is int and supplied_duration >= 0
                    else None
                )
                details = {
                    "phase": phase,
                    "outcome": outcome,
                    "duration_ms": duration_ms,
                    "duration_bucket": _scoped_model_stream_duration_bucket(duration_ms),
                    "scope_kind": "legacy" if scope_id == MODEL_LEGACY_SCOPE_ID else "scoped",
                    "record_count_bucket": "0" if record_count < 1 else "1" if record_count == 1 else "2-4" if record_count <= 4 else "5+",
                    "model_version": version if type(version) is int and 0 <= version <= _SCOPED_MODEL_STREAM_TIMING_DURATION_MAX_MS else None,
                    "scope_version": version if type(version) is int and 0 <= version <= _SCOPED_MODEL_STREAM_TIMING_DURATION_MAX_MS else None,
                    "next_page": type(page.get("next_cursor")) is str,
                    "browser_correlation": _SCOPED_MODEL_STREAM_TIMING_CORRELATION,
                    "correlation_ambiguity": "unresolved",
                    "timestamp_basis": "collector_utc",
                }
                if phase == "initial_sse_preparation":
                    details["delivery_semantic"] = "prepared_before_yield_not_sent"
            breadcrumb_trace.record(
                "model_stream", "scoped_stream_{}".format(phase), details,
                stage="scoped_model_stream", event_type="diagnostic",
                corr_id=opaque_trace_correlation(scope_id), trace_scope="flow",
                category="model_stream", level="debug",
            )
        except Exception:
            self.logger.debug("Ignoring scoped model stream breadcrumb failure", exc_info=True)

    def is_file_stopped(self, filename: str) -> bool:
        return filename in self.__persist.stopped_file_names

    def is_owned_incomplete_transfer(self, file: ModelFile) -> bool:
        """Return whether a partial directory belongs to a finished transfer.

        A pending completion identity is controller-owned evidence that an
        earlier LFTP lifecycle reached its end without publishing a complete
        local tree.  It is deliberately narrower than local presence: files,
        arbitrary partial directories, active transfers, and explicitly
        stopped subjects remain ineligible for automatic reconciliation.
        """
        if not isinstance(file, ModelFile) or not file.is_dir or \
                file.state != ModelFile.State.DEFAULT or \
                self.__is_explicitly_stopped(file.full_path, file.path_pair_id):
            return False
        pending_completion = getattr(self, "_Controller__pending_completion_file_names", set())
        if not any(
                ModelFile.build_file_id(name, path_pair_id) == file.file_id
                for name, path_pair_id, _ in pending_completion
        ):
            return False
        work_state_lock = getattr(self, "_Controller__work_state_lock", None)
        if work_state_lock is None:
            return True
        with work_state_lock:
            pending_dispatches = getattr(self, "_Controller__pending_queue_dispatches", {})
            return file.file_id not in pending_dispatches

    def get_stop_resume_trace_metadata(self, file: Optional[ModelFile]) -> Optional[dict[str, object]]:
        """Return active-transfer model stream metadata for this refresh cycle."""
        return self.__model_builder.stop_resume_trace_metadata_for_file(file)

    def is_stop_resume_trace_enabled(self) -> bool:
        """Return the current breadcrumb gate for late SSE emission checks."""
        try:
            return bool(self.__model_builder.is_stop_resume_trace_enabled())
        except Exception:
            return False

    def record_stop_resume_trace_breadcrumb(
        self,
        stage: str,
        file: Optional[ModelFile],
        details: Optional[dict[str, object]] = None,
    ) -> None:
        """Record stream breadcrumbs without exposing local/remote paths."""
        breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
        if not _breadcrumb_effectively_enabled(breadcrumb_trace, "model_stream", "info"):
            return
        metadata = self.get_stop_resume_trace_metadata(file)
        if not isinstance(metadata, dict):
            return
        supplied_details = details if isinstance(details, dict) else {}
        supplied_corr_id = supplied_details.get("corr_id")
        supplied_file_id = supplied_details.get("file_id")
        corr_id = supplied_corr_id if isinstance(supplied_corr_id, str) else (
            metadata.get("corr_id") if isinstance(metadata.get("corr_id"), str) else None
        )
        file_id = supplied_file_id if isinstance(supplied_file_id, str) else (
            metadata.get("file_id") if isinstance(metadata.get("file_id"), str) else None
        )
        safe_details: dict[str, object] = {
            "cycle": supplied_details.get("cycle", metadata.get("cycle")),
            "corr_id": corr_id,
            "file_id": file_id,
        }
        safe_details.update(supplied_details)
        try:
            breadcrumb_trace.record(
                "model_stream",
                "stop_resume_trace_{}".format(stage),
                safe_details,
                stage="model_stream_{}".format(stage),
                event_type="diagnostic",
                corr_id=corr_id,
                file_id=file_id,
                trace_scope="flow",
                category="model_stream",
                level="info",
            )
        except Exception:
            # Diagnostics must never affect SSE/model delivery.
            self.logger.debug("Ignoring model stream breadcrumb failure", exc_info=True)

    def add_model_listener(self, listener: IModelListener):
        """
        Adds a listener to the controller's model
        :param listener:
        :return:
        """
        with self.__model_lock:
            self.__model.add_listener(listener)

    def remove_model_listener(self, listener: IModelListener):
        """
        Removes a listener from the controller's model
        :param listener:
        :return:
        """
        with self.__model_lock:
            self.__model.remove_listener(listener)

    def request_full_scan(self) -> dict[str, object]:
        """Enqueue one gated local/remote full scan without asserting completion.

        The local scanner is dispatched before the remote scanner in a fixed
        order.  Both callables are checked before either one is invoked so a
        missing scanner cannot produce a one-sided request accidentally.
        """
        if not self._incoming_recovery_debug_enabled():
            return self._full_scan_result(False, None, None, "none", "debug_gate_off")

        local_scan_process = getattr(self, "_Controller__local_scan_process", None)
        remote_scan_process = getattr(self, "_Controller__remote_scan_process", None)
        try:
            local_force_scan = getattr(local_scan_process, "force_scan", None)
            remote_force_scan = getattr(remote_scan_process, "force_scan", None)
        except Exception:
            return self._full_scan_result(False, None, None, "none", "scanner_unavailable")
        if not callable(local_force_scan) or not callable(remote_force_scan):
            return self._full_scan_result(False, None, None, "none", "scanner_unavailable")

        local_dispatched = False
        remote_dispatched = False
        try:
            force_scan_with_caller(local_scan_process, None, caller="debug_full_scan")
            local_dispatched = True
        except Exception:
            pass

        try:
            remote_force_scan(None)
            remote_dispatched = True
        except Exception:
            pass

        dispatch = (
            "both" if local_dispatched and remote_dispatched else
            "local" if local_dispatched else
            "remote" if remote_dispatched else
            "none"
        )
        return self._full_scan_result(
            local_dispatched and remote_dispatched,
            self._full_scan_generation(local_scan_process),
            self._full_scan_generation(remote_scan_process),
            dispatch,
            "enqueued" if dispatch == "both" else (
                "partial_dispatch" if dispatch != "none" else "dispatch_failed"
            ),
        )

    def prioritize_path_pair_scan(self, path_pair_id: str) -> None:
        """Move the browser-selected pair ahead of an in-flight full scan."""
        path_pairs_by_id = getattr(self, "_Controller__path_pairs_by_id", {})
        if not isinstance(path_pair_id, str) or not path_pair_id or (
            path_pairs_by_id and path_pair_id not in path_pairs_by_id
        ):
            return
        scan_processes = (
            getattr(self, "_Controller__local_scan_process", None),
            getattr(self, "_Controller__remote_scan_process", None),
        )
        for scan_process in scan_processes:
            if scan_process is None:
                continue
            prioritize = getattr(scan_process, "prioritize_scan", None)
            if callable(prioritize):
                prioritize(path_pair_id)
            elif scan_process is scan_processes[0]:
                force_scan_with_caller(scan_process, path_pair_id, caller="priority_fallback")
            else:
                scan_process.force_scan(path_pair_id)

    def add_remote_delete_success_listener(self, listener: Callable[[ModelFile], None]):
        with self.__remote_delete_success_listeners_lock:
            if listener not in self.__remote_delete_success_listeners:
                self.__remote_delete_success_listeners.append(listener)

    def add_download_start_listener(self, listener: Callable[[ModelFile], None]):
        with self.__download_start_lock:
            if listener not in self.__download_start_listeners:
                self.__download_start_listeners.append(listener)

    def remove_download_start_listener(self, listener: Callable[[ModelFile], None]):
        with self.__download_start_lock:
            if listener in self.__download_start_listeners:
                self.__download_start_listeners.remove(listener)

    def __arm_download_start_lifecycle(
        self,
        file_id: str,
        file_name: Optional[str] = None,
        path_pair_id: Optional[str] = None,
        is_resume: bool = False,
    ) -> None:
        with self.__download_start_lock:
            entry = self.__download_start_state.get(file_id)
            if entry is not None and entry.state == "fresh_after_delete":
                self.__download_start_state[file_id] = DownloadStartLifecycleEntry(
                    "eligible", path_pair_id, datetime.now()
                )
                return
            if entry is not None or is_resume:
                return
            if file_name is not None and self.__is_previously_downloaded(file_name, path_pair_id):
                return
            self.__download_start_state[file_id] = DownloadStartLifecycleEntry(
                "eligible", path_pair_id, datetime.now()
            )

    def __suppress_download_start_lifecycle(self, file_id: str) -> None:
        with self.__download_start_lock:
            entry = self.__download_start_state.get(file_id)
            if entry is not None and entry.state == "eligible":
                self.__download_start_state[file_id] = DownloadStartLifecycleEntry(
                    "suppressed", entry.path_pair_id, datetime.now()
                )

    def _clear_download_start_lifecycle(self, file_id: str) -> None:
        with self.__download_start_lock:
            self.__download_start_state.pop(file_id, None)

    def _complete_download_start_lifecycle(self, file_id: str) -> None:
        with self.__download_start_lock:
            entry = self.__download_start_state.get(file_id)
            if entry is not None and entry.state in ("notified", "suppressed"):
                self.__download_start_state.pop(file_id, None)

    @staticmethod
    def _download_timestamp_clock() -> datetime:
        """Single clock source for persisted download-recency timestamps."""
        return datetime.now()

    def _record_download_start(self, file: ModelFile) -> None:
        """Record a confirmed fresh start using the canonical path-pair identity."""
        timestamp = self._download_timestamp_clock().timestamp()
        if not isinstance(getattr(self.__persist, "downloaded_timestamps", None), dict):
            self.__persist.downloaded_timestamps = {}
        self.__persist.downloaded_timestamps[file.file_id] = timestamp
        self.__model_builder.set_downloaded_timestamps(self.__persist.downloaded_timestamps)

    def _record_download_completion(self, file: ModelFile) -> None:
        """Backfill recency when a start was not observed before completion."""
        # This is the shared durable terminal boundary for direct moves,
        # child finalization, and ALREADY_COMPLETED outcomes.
        self.__persist.display_progress_floors.pop(file.file_id, None)
        if file.is_dir:
            self.__write_folder_resume_intent(file.file_id, None)
        if not isinstance(getattr(self.__persist, "downloaded_timestamps", None), dict):
            self.__persist.downloaded_timestamps = {}
        if file.file_id not in self.__persist.downloaded_timestamps:
            self.__persist.downloaded_timestamps[file.file_id] = self._download_timestamp_clock().timestamp()
        self.__model_builder.set_downloaded_timestamps(self.__persist.downloaded_timestamps)

    def _mark_successful_final_move_handoff(self, file_id: str) -> None:
        """Quarantine a stale active-scan root while a completed move settles."""
        if not hasattr(self, "_Controller__successful_final_move_handoff_file_ids"):
            self.__successful_final_move_handoff_file_ids = set()
        self.__successful_final_move_handoff_file_ids.add(file_id)

    def __request_local_scan_after_move(self, path_pair_id: Optional[str], caller: str) -> None:
        # A failed wake cannot undo the move or turn it into a retry.
        scope = () if path_pair_id is None else (path_pair_id,)
        try:
            force_scan_with_caller(self.__local_scan_process, *scope, caller=caller)
        except Exception:
            self.logger.warning("Local scan request failed after final publication", exc_info=True)

    def _mark_current_process_final_publication(self, file_id: str) -> None:
        if not hasattr(self, "_Controller__current_process_final_publication_file_ids"):
            self.__current_process_final_publication_file_ids = set()
        self.__current_process_final_publication_file_ids.add(file_id)
        evict_active_file_ids = getattr(self.__model_builder, "evict_active_file_ids", None)
        if callable(evict_active_file_ids):
            evict_active_file_ids({file_id})
        # Final is already published. A periodic Active scan can pick up
        # the change if the immediate wake fails during scanner shutdown.
        try:
            self.__active_scan_process.force_scan()
        except Exception:
            self.logger.warning("Active scan request failed after final publication", exc_info=True)

    def _final_move_succeeded_files_for_model(self) -> set[str]:
        """Return move markers that represent a user-selected staging workflow."""
        if not self.__explicit_staging_path_configured:
            return set()
        return set(self.__persist.final_move_succeeded_file_names)

    def _sync_final_move_succeeded_files_to_model(self) -> None:
        self.__model_builder.set_final_move_succeeded_files(
            self._final_move_succeeded_files_for_model()
        )

    def __reset_download_start_after_local_delete(
        self, file_id: str, path_pair_id: Optional[str]
    ) -> None:
        with self.__download_start_lock:
            self.__download_start_state[file_id] = DownloadStartLifecycleEntry(
                "fresh_after_delete", path_pair_id, datetime.now()
            )

    def _snapshot_delete_command_file_ids(self) -> Set[str]:
        with self.__command_state_lock():
            protected = {
                command_process.file_id
                for command_process in self.__active_command_processes
                if self.__is_delete_command_action(command_process.command.action)
            }
            with self.__command_queue.mutex:
                protected.update(
                    self.__delete_command_identity(command)
                    for command in self.__command_queue.queue
                    if self.__is_delete_command_action(command.action)
                )
            protected.update(
                self.__delete_command_identity(command)
                for command in self.__deferred_delete_commands()
                if self.__is_delete_command_action(command.action)
            )
        return protected

    def _prune_download_start_lifecycles(
        self,
        scan_timestamp: datetime,
        scanned_path_pair_ids: Set[Optional[str]],
        remote_file_ids: Set[str],
        protected_file_ids: Set[str],
    ) -> None:
        with self.__download_start_lock:
            stale_ids = [
                file_id
                for file_id, entry in self.__download_start_state.items()
                if entry.path_pair_id in scanned_path_pair_ids
                and file_id not in remote_file_ids
                and file_id not in protected_file_ids
                and scan_timestamp >= entry.transitioned_at
            ]
            for file_id in stale_ids:
                self.__download_start_state.pop(file_id, None)

    def _confirm_fresh_healthy_download_starts(self, statuses: List[LftpJobStatus]) -> None:
        notifications: list[ModelFile] = []
        with self.__download_start_lock:
            listeners = list(self.__download_start_listeners)
            for status in statuses:
                if status.state != LftpJobStatus.State.RUNNING:
                    continue
                entry = self.__download_start_state.get(status.file_id)
                if entry is None or entry.state != "eligible":
                    continue
                try:
                    file = self.__model.get_file(status.file_id).detached_snapshot()
                except ModelError:
                    continue
                # Commit the once-per-lifecycle decision before any listener
                # can re-enter controller or notification code.
                self.__download_start_state[status.file_id] = DownloadStartLifecycleEntry(
                    "notified", entry.path_pair_id, datetime.now()
                )
                self._record_download_start(file)
                notifications.append(file)
        for file in notifications:
            for listener in listeners:
                try:
                    listener(file)
                except Exception:
                    self.logger.warning("Download start listener failed", exc_info=True)

    @staticmethod
    def __resume_source_identity(remote_file: object) -> Optional[tuple[int, int]]:
        """Build the file-resume identity directly from a remote scan root."""
        size = getattr(remote_file, "size", None)
        mtime_ns = getattr(remote_file, "mtime_ns", None)
        if getattr(remote_file, "is_dir", False) or type(size) is not int or size < 0 or \
                type(mtime_ns) is not int or mtime_ns < 0:
            return None
        return size, mtime_ns // 1_000_000_000

    def __allow_file_resume(
            self, file_id: str, is_dir: bool, source_identity: Optional[tuple[int, int]],
    ) -> bool:
        if is_dir or not isinstance(source_identity, tuple) or len(source_identity) != 2 or \
                type(source_identity[0]) is not int or type(source_identity[1]) is not int:
            return False
        return self.__persist.resume_source_identities.get(file_id) == source_identity

    def __allow_legacy_file_resume(
            self, file_id: str, is_dir: bool, source_identity: Optional[tuple[int, int]],
    ) -> bool:
        """Allow one verified contiguous resume while migrating v0.9.2 starts.

        Older persistence recorded the time at which an LFTP start was observed,
        but not the source revision.  That evidence cannot authorize a pget
        segment map.  It can only authorize LFTP's separately guarded get -c
        path when the source has not become newer since that confirmed start.
        """
        if is_dir or file_id in self.__persist.resume_source_identities or \
                not isinstance(source_identity, tuple) or len(source_identity) != 2 or \
                type(source_identity[0]) is not int or type(source_identity[1]) is not int:
            return False
        start_timestamp = self.__persist.downloaded_timestamps.get(file_id)
        if type(start_timestamp) not in (int, float) or not math.isfinite(start_timestamp):
            return False
        return source_identity[1] <= start_timestamp

    def remove_remote_delete_success_listener(self, listener: Callable[[ModelFile], None]):
        with self.__remote_delete_success_listeners_lock:
            if listener in self.__remote_delete_success_listeners:
                self.__remote_delete_success_listeners.remove(listener)

    def __notify_remote_delete_success(self, file: Optional[ModelFile]):
        if file is None:
            return
        with self.__remote_delete_success_listeners_lock:
            listeners = list(self.__remote_delete_success_listeners)
        for listener in listeners:
            try:
                listener(file)
            except Exception:
                self.logger.warning("Remote delete success listener failed", exc_info=True)

    def get_model_files_and_add_listener(self, listener: IModelListener):
        """
        Adds a listener and returns the current state of model files in one atomic operation
        This guarantees that model update events are not missed or duplicated for the clients
        Without an atomic operation, the following scenarios can happen:
            1. get_model() -> model updated -> add_listener()
               The model update never propagates to client
            2. add_listener() -> model updated -> get_model()
               The model update is duplicated on client side (once through listener, and once
               through the model).
        :param listener:
        :return:
        """
        diagnostics = getattr(self.__context, "performance_diagnostics", None)
        if diagnostics is not None:
            diagnostics.increment("model_full_snapshot_listener_registrations")
        with self.__model_lock:
            self.__model.add_listener(listener)
            model_files = self.__get_model_files()
        return model_files

    def queue_command(self, command: Command):
        admission_entry_ns = self.__command_monotonic_ns()
        timing_enabled = self.command_timing_enabled()
        timing = self.__command_timing_context(command, create=timing_enabled)
        if timing is not None:
            try:
                timing["admission_attempt_ns"] = admission_entry_ns
            except BaseException:
                pass
        startup_validation_error = getattr(self, "_Controller__startup_validation_error", None)
        if startup_validation_error is not None:
            self.logger.warning("Rejecting command because controller startup config is incomplete: %s",
                                startup_validation_error)
            for callback_index, callback in enumerate(command.callbacks):
                self.__record_queue_callback_trace(command, callback_index, "failure", 400)
                callback.on_failure(startup_validation_error, 400)
            return
        if self.__path_pair_runtime_error is not None:
            for callback_index, callback in enumerate(command.callbacks):
                self.__record_queue_callback_trace(command, callback_index, "failure", 503)
                callback.on_failure(self.__path_pair_runtime_error, 503)
            return
        work_lock = getattr(self, "_Controller__work_state_lock", None)
        command_lock = getattr(self, "_Controller__command_flow_lock", None)
        if command.callbacks and any(isinstance(lock, ObservedLock) and lock.overdue_for_caller()
                                     for lock in (work_lock, command_lock)):
            self.__reject_busy_command(command)
            return
        if getattr(command, "flow_id", None) is None:
            command.flow_id = self.__next_command_flow_id(command)
            if command.flow_id is None:
                return
        path_pair_id: Optional[str] = None
        if isinstance(command.filename, str):
            try:
                decoded = json.loads(command.filename)
                if isinstance(decoded, list) and len(decoded) == 2 and isinstance(decoded[0], str):
                    path_pair_id = decoded[0]
            except (TypeError, ValueError, json.JSONDecodeError):
                pass
        if self.__path_pair_relocation_reserved(path_pair_id):
            for callback_index, callback in enumerate(command.callbacks):
                self.__record_queue_callback_trace(command, callback_index, "failure", 409)
                callback.on_failure("Path pair relocation is in progress", 409)
            return
        is_delete_command = self.__is_delete_command_action(command.action)
        duplicate_delete_command: Optional[Controller.Command] = None
        delete_backpressure = False
        duplicate_waiter_backpressure = False
        queued_delete_count = 0
        duplicate_waiter_count = 0
        queue_size = None

        if is_delete_command:
            delete_identity = self.__canonical_delete_command_identity(command)
            self.__command_timing_stamp(timing, "flow_lock_attempt_ns")
            with self.__command_admission_lock(command) as admitted:
                if not admitted:
                    return
                self.__command_timing_stamp(timing, "flow_lock_acquired_ns")
                duplicate_delete_command = self.__find_pending_delete_command_unlocked(
                    delete_identity,
                    command.action,
                    for_coalescing=True,
                )
                if not duplicate_delete_command:
                    queued_delete_count = self.__pending_delete_command_count_unlocked()
                    delete_backpressure = queued_delete_count >= Controller._MAX_PENDING_DELETE_COMMANDS
                if not duplicate_delete_command and not delete_backpressure:
                    self.__command_timing_stamp(timing, "queue_put_start_ns")
                    self.__command_queue.put(command)
                    self.__command_timing_stamp(timing, "queue_put_ns")
                    queue_size = self.__safe_command_queue_size()
                if duplicate_delete_command:
                    duplicate_waiter_count = getattr(duplicate_delete_command, "duplicate_waiter_count", 0)
                    requested_waiters = len(command.callbacks)
                    duplicate_waiter_backpressure = (
                        duplicate_waiter_count + requested_waiters >
                        Controller._MAX_DUPLICATE_DELETE_WAITERS
                    )
                    if not duplicate_waiter_backpressure:
                        # A user-initiated delete must not inherit an
                        # auto-queue command's lifecycle-only authority when
                        # the requests coalesce.  The pending command remains
                        # the queue representative, but its authority becomes
                        # manual.  An auto-queue request behind a manual one
                        # deliberately leaves that manual authority intact.
                        if (
                                command.action == Controller.Command.Action.DELETE_REMOTE
                                and getattr(command, "origin", "manual") != "auto_queue"
                                and getattr(duplicate_delete_command, "origin", "manual") == "auto_queue"
                        ):
                            duplicate_delete_command.origin = command.origin
                            duplicate_delete_command.lifecycle_token = None
                        duplicate_delete_command.callbacks.extend(command.callbacks)
                        duplicate_delete_command.duplicate_waiter_count = \
                            duplicate_waiter_count + requested_waiters
        else:
            self.__command_timing_stamp(timing, "queue_put_start_ns")
            self.__command_queue.put(command)
            if command.action == Controller.Command.Action.QUEUE:
                try:
                    self.record_queue_ingress_phase(getattr(command, "queue_ingress_token", None), "queue_put")
                except BaseException:
                    pass
            self.__command_timing_stamp(timing, "queue_put_ns")
            queue_size = self.__safe_command_queue_size()
            if command.action == Controller.Command.Action.QUEUE:
                readiness_started_ns = (
                    self.__command_monotonic_ns() if timing is not None else None
                )
                self.__command_timing_recording_started(
                    timing, "queue_readiness", readiness_started_ns,
                )
                try:
                    self.__record_queue_readiness_trace(command.filename, "queue_admission", {
                        "schema": "queue_readiness.v1",
                        "phase": "admission",
                        "origin": "auto_queue" if getattr(command, "origin", "manual") == "auto_queue" else "manual",
                        "accepted": True,
                        "queue_depth": queue_size if type(queue_size) is int else 0,
                        "queue_depth_known": type(queue_size) is int,
                    })
                finally:
                    self.__command_timing_recorded(
                        timing, "queue_readiness", readiness_started_ns,
                    )

        self.__command_timing_stamp(timing, "admission_complete_ns")

        if duplicate_waiter_backpressure:
            self.logger.warning(
                "Rejecting duplicate %s for '%s': %d duplicate delete waiters at limit %d",
                command.action,
                command.filename,
                duplicate_waiter_count,
                Controller._MAX_DUPLICATE_DELETE_WAITERS
            )
            self.__record_command_breadcrumb(
                command=command,
                message="command_failed",
                details={
                    "command": getattr(command.action, "name", str(command.action)),
                    "origin": getattr(command, "origin", "manual"),
                    "file_name": command.filename,
                    "queue_size": self.__safe_command_queue_size(),
                    "error_code": 429,
                    "reason": "duplicate_delete_waiters_full",
                    "duplicate_waiter_count": duplicate_waiter_count,
                    "limit": Controller._MAX_DUPLICATE_DELETE_WAITERS,
                },
                event_type="failure",
            )
            for callback in command.callbacks:
                callback.on_failure(
                    "Controller is busy with too many duplicate delete waiters",
                    429
                )
            return

        if duplicate_delete_command:
            self.logger.info(
                "Coalescing duplicate %s command for '%s'",
                command.action,
                command.filename
            )
            self.__record_command_breadcrumb(
                command=command,
                message="command_coalesced",
                details={
                    "command": getattr(command.action, "name", str(command.action)),
                    "origin": getattr(command, "origin", "manual"),
                    "file_name": command.filename,
                    "queue_size": self.__safe_command_queue_size(),
                    "reason": "duplicate_pending",
                },
                event_type="state_transition",
            )
            return

        if delete_backpressure:
            self.logger.warning(
                "Rejecting %s for '%s': %d queued delete commands at limit %d",
                command.action,
                command.filename,
                queued_delete_count,
                Controller._MAX_PENDING_DELETE_COMMANDS
            )
            self.__record_command_breadcrumb(
                command=command,
                message="command_failed",
                details={
                    "command": getattr(command.action, "name", str(command.action)),
                    "origin": getattr(command, "origin", "manual"),
                    "file_name": command.filename,
                    "queue_size": self.__safe_command_queue_size(),
                    "error_code": 429,
                    "reason": "delete_backlog_full",
                    "queued_delete_count": queued_delete_count,
                    "limit": Controller._MAX_PENDING_DELETE_COMMANDS,
                },
                event_type="failure",
            )
            for callback in command.callbacks:
                callback.on_failure(
                    "Controller is busy with too many pending delete commands",
                    429
                )
            return

        self.wake_process()
        self.__record_command_breadcrumb(
            command=command,
            message="command_queued",
            details={
                "command": getattr(command.action, "name", str(command.action)),
                "origin": getattr(command, "origin", "manual"),
                "file_name": command.filename,
                "queue_size": queue_size,
            },
            event_type="state_transition",
        )

    def __get_model_files(self) -> List[ModelFile]:
        diagnostics = getattr(self.__context, "performance_diagnostics", None)
        if diagnostics is not None:
            diagnostics.increment("model_full_snapshot_requests")
        model_files: list[ModelFile] = []
        identifiers = self.__model.get_file_ids()
        for identifier in identifiers:
            published = self.__model.published_file(identifier)
            snapshot = self.__model.get_file(identifier).detached_snapshot()
            if published is not None:
                snapshot.download_progress = published.download_progress
                snapshot.transferred_size = published.transferred_size
                snapshot.downloading_speed = published.downloading_speed
                snapshot.eta = published.eta
                if Controller.__startup_folder_is_published_queued(self.__model, snapshot, published):
                    snapshot.state = ModelFile.State.QUEUED
            model_files.append(snapshot)
        return model_files

    def __get_path_pair(self, path_pair_id: Optional[str]) -> Optional[PathPair]:
        if not path_pair_id:
            return None
        return getattr(self, "_Controller__path_pairs_by_id", {}).get(path_pair_id)

    @staticmethod
    def __build_staging_path(local_path: str, staging_path: Optional[str] = None) -> str:
        return staging_path or os.path.join(local_path, "incomplete")

    def __build_path_pair_staging_path(self, pair: PathPair) -> str:
        if not self.__explicit_staging_path_configured:
            return self.__build_staging_path(pair.local_path)
        # Keep pair staging roots stable across display-name changes and safely
        # contained even if an imported pair id contains path separators.
        pair_directory = hashlib.sha256(pair.id.encode("utf-8")).hexdigest()[:16]
        return os.path.join(self.__staging_path, pair_directory)

    @staticmethod
    def __persist_key_candidates(name: str, path_pair_id: Optional[str] = None) -> set[str]:
        return {ModelFile.build_file_id(name, path_pair_id)}

    @staticmethod
    def __has_persist_key(keys: set[str], name: str, path_pair_id: Optional[str] = None) -> bool:
        if not keys:
            return False
        return bool(keys.intersection(Controller.__persist_key_candidates(name, path_pair_id)))

    @staticmethod
    def __clear_persist_key(keys: set[str], name: str, path_pair_id: Optional[str] = None) -> None:
        keys.difference_update(Controller.__persist_key_candidates(name, path_pair_id))

    def __clear_stopped_subtree(self, root: ModelFile) -> int:
        """Clear canonical Stop markers within one explicitly queued directory."""
        root_path = root.full_path
        descendant_prefix = root_path + "/"
        path_pair_id = root.path_pair_id
        stopped = self.__persist.stopped_file_names
        cleared = 0
        for key in tuple(stopped):
            path: Optional[str] = None
            if path_pair_id is None:
                # Default-pair IDs are plain paths. Leave JSON-looking values
                # alone because they may be malformed or ambiguous identities.
                if key.startswith("["):
                    continue
                path = key
            else:
                try:
                    identity = json.loads(key)
                except (TypeError, ValueError):
                    continue
                if not isinstance(identity, list) or len(identity) != 2 or \
                        identity[0] != path_pair_id or not isinstance(identity[1], str) or \
                        ModelFile.build_file_id(identity[1], path_pair_id) != key:
                    continue
                path = identity[1]
            if not isinstance(path, str) or "\\" in path or any(
                    component in ("", ".", "..") for component in path.split("/")
            ):
                continue
            if path == root_path or path.startswith(descendant_prefix):
                stopped.discard(key)
                cleared += 1
        return cleared

    def __is_previously_downloaded(self, name: str, path_pair_id: Optional[str] = None) -> bool:
        return Controller.__has_persist_key(self.__persist.downloaded_file_names, name, path_pair_id)

    def __is_explicitly_stopped(self, name: str, path_pair_id: Optional[str] = None) -> bool:
        return Controller.__has_persist_key(self.__persist.stopped_file_names, name, path_pair_id)

    def __get_staging_path(self, path_pair_id: Optional[str] = None) -> Optional[str]:
        if path_pair_id:
            path_pair = self.__get_path_pair(path_pair_id)
            if path_pair is not None:
                return self.__path_pair_staging_paths.get(path_pair_id, self.__build_staging_path(path_pair.local_path))
            return self.__path_pair_staging_paths.get(path_pair_id)
        return self.__staging_path

    @staticmethod
    def __canonical_relative_transfer_path(file: ModelFile) -> str:
        """Return the model hierarchy as a safe, portable pair-relative path."""
        full_path = file.full_path
        if not isinstance(full_path, str) or not full_path or os.path.isabs(full_path) or \
                os.path.splitdrive(full_path)[0]:
            raise LftpError("Model file path must be relative")
        parts = full_path.replace("\\", "/").split("/")
        if any(not part or part in (".", "..") for part in parts):
            raise LftpError("Model file path must be a safe relative path")
        return "/".join(parts)

    def __build_extract_request(self, file: ModelFile) -> Optional[ExtractRequest]:
        path_pair = self.__get_path_pair(file.path_pair_id)
        if file.path_pair_id is not None and path_pair is None:
            return None

        controller_cfg = self.__context.config.controller
        staging_path = self.__get_staging_path(file.path_pair_id if path_pair is not None else None)
        if staging_path is None:
            return None

        final_local_path = path_pair.local_path if path_pair is not None else self.__legacy_local_path
        extract_out_dir = final_local_path if controller_cfg.use_local_path_as_extract_path else getattr(
            controller_cfg,
            "extract_path",
            final_local_path,
        )
        extract_out_dir = Controller.__require_runtime_path(extract_out_dir, "Controller.extract_path")
        local_path_fallback = final_local_path if os.path.normcase(os.path.abspath(final_local_path)) != os.path.normcase(os.path.abspath(staging_path)) else None
        out_dir_path_fallback = extract_out_dir if os.path.normcase(os.path.abspath(extract_out_dir)) != os.path.normcase(os.path.abspath(staging_path)) else None
        return ExtractRequest(
            model_file=file,
            local_path=staging_path,
            out_dir_path=staging_path,
            pair_id=file.path_pair_id,
            local_path_fallback=local_path_fallback,
            out_dir_path_fallback=out_dir_path_fallback,
        )

    def __get_stop_resume_trace_file_details(
        self, path: Optional[str], include_allocated_size: bool = False
    ) -> dict[str, object]:
        if path is None:
            return {
                "exists": False,
                "size": None,
                "mtime": None,
                "allocated_size": None
            }

        try:
            stat_result = os.stat(path)
        except (OSError, TypeError, ValueError):
            return {
                "exists": False,
                "size": None,
                "mtime": None,
                "allocated_size": None
            }

        details: dict[str, object] = {
            "exists": True,
            "size": stat_result.st_size,
            "mtime": stat_result.st_mtime,
            "allocated_size": None
        }
        if include_allocated_size:
            blocks = getattr(stat_result, "st_blocks", None)
            if blocks is not None:
                try:
                    details["allocated_size"] = int(blocks) * 512
                except (TypeError, ValueError, OverflowError):
                    details["allocated_size"] = None
        return details

    def __log_stop_resume_trace(self,
                                reason: str,
                                file_id: str,
                                file_name: str,
                                path_pair_id: Optional[str] = None,
                                is_dir: bool = False,
                                current_state: Optional[object] = None,
                                remote_base_dir_path: Optional[str] = None,
                                local_base_dir_path: Optional[str] = None,
                                stopped_marked: bool = False):
        breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
        if not _breadcrumb_effectively_enabled(breadcrumb_trace, "controller", "info"):
            return
        # Older test/compatibility traces can expose an unconfigured effective
        # gate alongside an explicit global gate.  Do not touch staging
        # artifacts solely to build this optional boundary diagnostic when the
        # latter has disabled tracing.
        effective_gate = getattr(breadcrumb_trace, "is_effectively_enabled", None)
        if callable(effective_gate):
            try:
                effective_result = effective_gate("controller", "info")
            except Exception:
                return
            if not isinstance(effective_result, bool):
                global_gate = getattr(breadcrumb_trace, "is_enabled", None)
                if callable(global_gate):
                    try:
                        global_result = global_gate()
                    except Exception:
                        return
                    if isinstance(global_result, bool) and not global_result:
                        return

        temp_path = None
        sidecar_path = None
        try:
            if local_base_dir_path is not None and not is_dir:
                temp_path = os.path.join(local_base_dir_path, file_name + Constants.LFTP_TEMP_FILE_SUFFIX)
                sidecar_path = temp_path + ".lftp-pget-status"
            temp_details = self.__get_stop_resume_trace_file_details(temp_path, include_allocated_size=True)
            sidecar_details = self.__get_stop_resume_trace_file_details(sidecar_path)
        except Exception:
            # A diagnostic probe must never interfere with the command path.
            return
        # Keep boundary records safe for post-hoc diagnostics: canonical file
        # identity and scalar filesystem facts are useful, while local/remote
        # paths, command data, and credentials are intentionally omitted.
        try:
            breadcrumb_trace.record(
                "controller",
                "stop_resume_boundary",
                {
                    "reason": reason,
                    "file_id": file_id,
                    "path_pair_id": path_pair_id,
                    "current_state": current_state,
                    "is_dir": is_dir,
                    "stopped_marked": stopped_marked,
                    "temp": temp_details,
                    "sidecar": sidecar_details,
                },
                stage="controller_boundary_{}".format(reason),
                event_type="diagnostic",
                corr_id="stop-resume:{}:{}".format(
                    file_id,
                    getattr(self, "_Controller__stop_resume_trace_cycle_id", 0),
                ),
                file_id=file_id,
                trace_scope="flow",
                category="controller",
                level="info",
            )
        except Exception:
            # Diagnostics must never alter transfer commands or model delivery.
            self.logger.debug("Ignoring stop/resume boundary breadcrumb failure", exc_info=True)

    @staticmethod
    def __extract_target_archive_trace_selector_name(identifier: Optional[str]) -> Optional[str]:
        if identifier is None:
            return None
        try:
            parsed_identifier = json.loads(identifier)
        except (TypeError, ValueError, json.JSONDecodeError):
            return identifier
        if isinstance(parsed_identifier, list):
            parsed_items = cast(list[object], parsed_identifier)
            if len(parsed_items) == 2 and isinstance(parsed_items[1], str):
                return parsed_items[1]
        return identifier

    def __is_target_archive_trace_enabled(self) -> bool:
        if self.__target_archive_trace_file_id is None:
            return False
        breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
        return breadcrumb_trace is None or _breadcrumb_effectively_enabled(
            breadcrumb_trace, "controller", "info",
        )

    def __target_archive_trace_selector_matches_file(self, file_id: str, file_name: str) -> bool:
        if not self.__is_target_archive_trace_enabled():
            return False
        if self.__target_archive_trace_file_id == file_id or self.__target_archive_trace_file_id == file_name:
            return True
        selector_name = self.__extract_target_archive_trace_selector_name(self.__target_archive_trace_file_id)
        return selector_name == file_name

    @staticmethod
    def __summarize_target_archive_file(file: ModelFile) -> dict[str, object]:
        return {
            "file_id": file.file_id,
            "name": file.name,
            "path_pair_id": file.path_pair_id,
            "path_pair_name": file.path_pair_name,
            "state": getattr(file.state, "name", file.state),
            "is_dir": file.is_dir,
            "local_size": file.local_size,
            "remote_size": file.remote_size,
            "is_extractable": file.is_extractable,
        }

    def __find_target_archive_model_file(
        self, file_name: str, file_id: Optional[str] = None
    ) -> Optional[ModelFile]:
        try:
            file_ids = self.__model.get_file_ids()
        except AttributeError:
            return None
        for candidate_file_id in file_ids:
            try:
                file = self.__model.get_file(candidate_file_id)
            except ModelError:
                continue
            if file_id is not None and file.file_id == file_id:
                return file
            if file.name == file_name and self.__target_archive_trace_selector_matches_file(file.file_id, file.name):
                return file
        return None

    def __trace_target_archive_event(
            self, event: str,
            payload: dict[str, object] | Callable[[], dict[str, object]],
    ) -> None:
        if not self.__is_target_archive_trace_enabled():
            return
        if callable(payload):
            payload = payload()
        trace_payload: dict[str, object] = {
            "event": event,
            "target_selector": self.__target_archive_trace_file_id,
        }
        trace_payload.update(payload)
        signature = json.dumps(trace_payload, sort_keys=True)
        if signature == self.__target_archive_trace_last_signature:
            return
        self.__target_archive_trace_last_signature = signature
        self.__target_archive_trace_logger.info("target_archive_trace %s", signature)

    def __record_breadcrumb(self,
                            stage: str,
                            message: str,
                            details: Optional[dict[str, object] | Callable[[], dict[str, object]]] = None,
                            event_type: str = "diagnostic",
                            file_id: Optional[str] = None,
                            path_pair_id: Optional[str] = None,
                            path_pair_name: Optional[str] = None,
                            corr_id: Optional[str] = None,
                            flow_id: Optional[str] = None,
                            trace_scope: str = "flow",
                            category: Optional[str] = None,
                            level: Optional[str] = None) -> None:
        breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
        effective_category = category if category is not None else "controller"
        effective_level = level if level is not None else "info"
        if not _breadcrumb_effectively_enabled(breadcrumb_trace, effective_category, effective_level):
            return
        try:
            if callable(details):
                details = details()
            metadata: dict[str, object] = {
                "stage": stage,
                "event_type": event_type,
                "corr_id": corr_id if corr_id is not None else (file_id if file_id is not None else stage),
                "flow_id": flow_id,
                "file_id": file_id,
                "path_pair_id": path_pair_id,
                "path_pair_name": path_pair_name,
                "trace_scope": trace_scope,
            }
            if category is not None:
                metadata["category"] = category
            if level is not None:
                metadata["level"] = level
            breadcrumb_trace.record(
                "controller",
                message,
                {} if details is None else details,
                **metadata,
            )
        except Exception:
            # Optional evidence must not interrupt lifecycle and progress work.
            pass

    def _record_completion_scan_join_breadcrumb(
            self, file_id: str, message: str, details: dict[str, object],
    ) -> None:
        """Emit a privacy-safe root scan/completion join through existing lanes."""
        try:
            if message in {"scan_root_adopted", "active_scan_root_adopted"}:
                category = "scan.authority"
            elif message == "downloaded_marker_added":
                category = "completion.gate"
            else:
                return
            if not _breadcrumb_effectively_enabled(
                    getattr(self.__context, "breadcrumb_trace", None), category, "info"):
                return
            correlation = opaque_trace_correlation(file_id)
            self.__record_breadcrumb(
                stage=("scan_authority" if message in {
                    "scan_root_adopted", "active_scan_root_adopted",
                } else "completion_gate"),
                message=message, event_type="state_transition",
                category=category, level="info", trace_scope="flow",
                corr_id="completion:{}".format(correlation),
                details={"schema": "completion_scan_join.v1", "root": True, **details},
            )
        except Exception:
            logger = getattr(self, "logger", None)
            if logger is not None:
                logger.debug("Ignoring completion scan-join breadcrumb failure", exc_info=True)

    def _completion_provenance_trace_enabled(self, level: str) -> bool:
        return _breadcrumb_effectively_enabled(
            getattr(self.__context, "breadcrumb_trace", None), "completion.gate", level,
        )

    def _record_model_completion_provenance(
            self,
            file_id: str,
            reason: str,
            previous_identity: Optional[tuple[int, str]],
            identity: Optional[tuple[int, str]],
            level: str,
            publication_snapshot: Optional[dict[str, object]] = None,
    ) -> None:
        """Record identity-only Model transitions with opaque root/job joins."""
        reasons = {
            "identity_bound", "retiring_identity_published", "equal_publication_preserved",
            "changed_unbound_publication", "identity_consumed", "identity_replaced",
            "published_root_removed", "published_state_rollback",
        }
        if reason not in reasons or level not in {"info", "debug"}:
            return
        if reason == "published_state_rollback":
            if not isinstance(publication_snapshot, dict):
                return
            expected_keys = {
                "schema", "caller", "basis", "raw_state", "before_state", "after_state",
                "before_download_progress", "after_download_progress",
                "before_display_transferred_size", "after_display_transferred_size",
                "before_display_size_total", "after_display_size_total", "before_local_size",
                "after_local_size", "before_coverage", "after_coverage", "explicit_stop",
                "overlay_present",
            }
            context_keys = expected_keys | {"publication_context"}
            callers = {
                "apply_with_active_progress_retained", "apply_authoritative_root_replacement",
                "clear_active_progress_overlays", "clear_active_progress_overlays_except",
                "restore_active_progress_overlays", "clear_active_progress_overlay_if_job_identity_matches",
                "replace_active_progress_overlays", "publish_active_lftp_root_counters", "add_file",
                "remove_file", "update_file_previous", "update_file_candidate",
            }
            states = {
                "default", "downloading", "queued", "downloaded", "deleted", "extracting",
                "extracted", "validating", "validated", "corrupt", "move_failed",
            }
            if set(publication_snapshot) not in (expected_keys, context_keys) or \
                    publication_snapshot.get("schema") != "model_published_snapshot_transition.v1" or \
                    publication_snapshot.get("caller") not in callers or \
                    publication_snapshot.get("basis") not in {"active", "structural", "retiring", "base"}:
                return
            for key in ("raw_state", "before_state", "after_state"):
                value = publication_snapshot.get(key)
                if value is not None and value not in states:
                    return
            for key in ("before_download_progress", "after_download_progress"):
                value = publication_snapshot.get(key)
                if value is not None and (type(value) is not int or value < 0 or value > 100):
                    return
            for key in (
                    "before_display_transferred_size", "after_display_transferred_size",
                    "before_display_size_total", "after_display_size_total",
                    "before_local_size", "after_local_size"):
                value = publication_snapshot.get(key)
                if value is not None and (type(value) is not int or value < 0 or value > 2**63 - 1):
                    return
            for key in ("before_coverage", "after_coverage", "explicit_stop"):
                value = publication_snapshot.get(key)
                if value is not None and type(value) is not bool:
                    return
            if type(publication_snapshot.get("overlay_present")) is not bool:
                return
            if "publication_context" in publication_snapshot:
                context = publication_snapshot.get("publication_context")
                context_expected = {
                    "schema", "route", "pending", "floor_present", "floor_identity_match",
                    "publication_present", "publication_identity_match", "floor_disposition",
                }
                if not isinstance(context, dict) or set(context) != context_expected or \
                        context.get("schema") != "model_route_floor_context.v1" or \
                        context.get("route") not in {
                            "progressive_root", "active_delta", "full_diff", "unknown",
                        } or context.get("floor_disposition") not in {
                            "applied", "missing_local", "reset_stop", "reset_zero", "invalidated",
                            "not_called", "unknown",
                        }:
                    return
                for key in (
                        "pending", "floor_present", "floor_identity_match", "publication_present",
                        "publication_identity_match"):
                    value = context.get(key)
                    if value is not None and type(value) is not bool:
                        return
        elif publication_snapshot is not None:
            return
        try:
            trace = getattr(self.__context, "breadcrumb_trace", None)
            if not _breadcrumb_effectively_enabled(trace, "completion.gate", level):
                return
            root_correlation = opaque_trace_correlation(file_id)

            def job_correlation(value: Optional[tuple[int, str]]) -> Optional[str]:
                if isinstance(value, tuple) and len(value) == 2 and \
                        type(value[0]) is int and value[0] >= 0 and \
                        isinstance(value[1], str) and value[1]:
                    return opaque_trace_correlation("{}:{}".format(value[0], value[1]))
                return None

            previous_correlation = job_correlation(previous_identity)
            identity_correlation = job_correlation(identity)
            if previous_correlation is None:
                relation = "bound" if identity_correlation is not None else "unknown"
            elif identity_correlation is None:
                relation = "cleared"
            else:
                relation = "same" if previous_correlation == identity_correlation else "changed"
            flow_correlation = identity_correlation or previous_correlation
            details: dict[str, object] = {
                "schema": "model_completion_provenance.v1",
                "reason": reason,
                "identity_relation": relation,
                "root_correlation": root_correlation,
                "previous_job_correlation": previous_correlation,
                "job_correlation": identity_correlation,
            }
            if reason == "published_state_rollback":
                snapshot = dict(publication_snapshot)
                context = snapshot.get("publication_context")
                if isinstance(context, dict):
                    snapshot["publication_context"] = dict(context)
                details["publication_snapshot"] = snapshot
            self.__record_breadcrumb(
                stage="completion_gate", message="model_completion_provenance",
                event_type="state_transition", corr_id="completion:" + root_correlation,
                flow_id=("completion-job:" + flow_correlation) if flow_correlation else None,
                trace_scope="flow", category="completion.gate", level=level,
                details=details,
            )
        except Exception:
            try:
                self.logger.debug("Ignoring Model completion provenance breadcrumb failure", exc_info=True)
            except Exception:
                pass

    def __record_child_completion_hook_breadcrumb(
            self,
            child_file_id: str,
            phase: str,
            hook_callable: bool,
            effective_gate: Optional[bool] = None,
            error: Optional[str] = None,
    ) -> None:
        """Record bounded completion-hook phases without affecting finalization."""
        breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
        if not _breadcrumb_effectively_enabled(breadcrumb_trace, "finalization.child", "info"):
            return
        if phase not in {"entered", "returned", "error"}:
            return
        if type(hook_callable) is not bool:
            return
        if error is not None and error != "hook_exception":
            return
        try:
            child_identity = opaque_trace_correlation(child_file_id)
            correlation = "child:{}".format(child_identity)
            details: dict[str, object] = {
                "schema": "finalization_child.v1",
                "phase": phase,
                "hook_callable": hook_callable,
            }
            if type(effective_gate) is bool:
                details["effective_gate"] = effective_gate
            if error is not None:
                details["error"] = error
            self.__record_breadcrumb(
                stage="finalization_child",
                message="completion_arbitration_hook",
                details=details,
                event_type="state_transition",
                category="finalization.child",
                level="info",
                corr_id=correlation,
                flow_id=correlation,
                trace_scope="flow",
            )
        except Exception:
            try:
                self.logger.debug("Ignoring completion hook breadcrumb failure", exc_info=True)
            except Exception:
                pass

    def __record_fractional_queue_trace(
            self, file_id: str, event: str,
            details: dict[str, object] | Callable[[], dict[str, object]],
            flow_id: Optional[str] = None,
    ) -> None:
        """Record identity-free Queue evidence for fractional-mtime diagnosis."""
        if not self.__fractional_queue_trace_is_enabled():
            return
        breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
        try:
            if callable(details):
                details = details()
            breadcrumb_trace.record(
                "controller",
                event,
                details,
                stage="queue_fractional_mtime",
                event_type="diagnostic",
                category="queue.exclusion",
                level="info",
                corr_id="fractional-mtime:{}".format(opaque_trace_correlation(file_id)),
                flow_id=flow_id,
                trace_scope="flow",
            )
        except Exception:
            # Diagnostic evidence must never alter Queue admission or status
            # reconciliation.
            self.logger.debug("Ignoring fractional-mtime Queue breadcrumb failure", exc_info=True)

    def __record_queue_readiness_trace(
            self, file_id: str, event: str,
            details: dict[str, object] | Callable[[], dict[str, object]],
            flow_id: Optional[str] = None,
    ) -> None:
        """Emit identity-free Queue admission/readiness evidence.

        Queue exclusion and future/status breadcrumbs already use the
        "fractional-mtime:<opaque>" correlation. Keep the admission and
        dispatch-boundary records on that same correlation so a single
        bounded query can prove whether a stopped collision was dispatched.
        No file or path identity is included in this diagnostic stream.
        """
        breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
        if not _breadcrumb_effectively_enabled(breadcrumb_trace, "queue.readiness", "info"):
            return
        try:
            if callable(details):
                details = details()
            outcome = details.get("outcome") if isinstance(details, dict) else None
            event_type = "failure" if outcome in ("rejected", "failed", "failure") else "diagnostic"
            breadcrumb_trace.record(
                "controller",
                event,
                details,
                stage="queue_readiness",
                event_type=event_type,
                category="queue.readiness",
                level="info",
                corr_id="fractional-mtime:{}".format(opaque_trace_correlation(file_id)),
                flow_id=flow_id,
                trace_scope="flow",
            )
        except Exception:
            # Diagnostics must never alter Queue admission or dispatch.
            self.logger.debug("Ignoring Queue readiness breadcrumb failure", exc_info=True)

    def _record_authority_handoff_breadcrumb(
            self,
            file_id: object,
            *,
            event: str,
            side: str = "none",
            outcome: str = "unknown",
            fresh: object = None,
            covered: object = None,
            scan_facts: Optional[Mapping[str, object]] = None,
    ) -> bool:
        """Record one fixed, identity-free Queue authority boundary."""
        if not isinstance(file_id, str):
            return False
        context = getattr(self, "_Controller__context", None)
        breadcrumb_trace = getattr(context, "breadcrumb_trace", None)
        if not _breadcrumb_effectively_enabled(
                breadcrumb_trace, _AUTHORITY_HANDOFF_TRACE_CATEGORY, "info",
        ):
            return False
        details = {
            "event": event,
            "side": side,
            "outcome": outcome,
            "fresh": fresh if type(fresh) is bool else None,
            "covered": covered if type(covered) is bool else None,
        }
        if scan_facts is not None:
            details["schema"] = "queue_authority_scan_intake.v1"
            details.update({
                "scan_final": scan_facts.get("scan_final") if type(scan_facts.get("scan_final")) is bool else None,
                "result_failed": scan_facts.get("result_failed") if type(scan_facts.get("result_failed")) is bool else None,
                "selected_scanned": scan_facts.get("selected_scanned") if type(scan_facts.get("selected_scanned")) is bool else None,
                "selected_completed": scan_facts.get("selected_completed") if type(scan_facts.get("selected_completed")) is bool else None,
                "selected_unknown": scan_facts.get("selected_unknown") if type(scan_facts.get("selected_unknown")) is bool else None,
                "selected_failed": scan_facts.get("selected_failed") if type(scan_facts.get("selected_failed")) is bool else None,
                "failed_root_is_selected": scan_facts.get("failed_root_is_selected")
                if type(scan_facts.get("failed_root_is_selected")) is bool else None,
                "selected_recoverable": scan_facts.get("selected_recoverable") if type(scan_facts.get("selected_recoverable")) is bool else None,
                "selected_terminal": scan_facts.get("selected_terminal") if type(scan_facts.get("selected_terminal")) is bool else None,
                "pair_marker_state": scan_facts.get("pair_marker_state")
                if scan_facts.get("pair_marker_state") in ("absent", "invalid", "valid", "unknown") else "unknown",
                "run_match": scan_facts.get("run_match") if type(scan_facts.get("run_match")) is bool else None,
                "generation_relation": scan_facts.get("generation_relation")
                if scan_facts.get("generation_relation") in ("newer", "equal", "older", "unknown") else "unknown",
                "record_disposition": scan_facts.get("record_disposition")
                if scan_facts.get("record_disposition") in _AUTHORITY_HANDOFF_INTAKE_DISPOSITIONS else "unknown",
            })
        selected_final_failure = (
            isinstance(scan_facts, Mapping) and
            scan_facts.get("scan_final") is True and
            scan_facts.get("result_failed") is True and
            scan_facts.get("selected_failed") is True
        )
        try:
            result = breadcrumb_trace.record(
                "controller",
                "queue_authority_handoff",
                details,
                stage="queue_authority_handoff",
                event_type="failure" if selected_final_failure else "state_transition",
                category=_AUTHORITY_HANDOFF_TRACE_CATEGORY,
                level="info",
                corr_id="fractional-mtime:{}".format(opaque_trace_correlation(file_id)),
                trace_scope="flow",
            )
            return result in {"retained", "enqueued"}
        except Exception:
            logger = getattr(self, "logger", None)
            debug = getattr(logger, "debug", None)
            if callable(debug):
                debug("Ignoring Queue authority handoff breadcrumb failure", exc_info=True)
            return False

    def __record_queue_callback_trace(
            self, command: "Controller.Command", callback_index: int,
            outcome: str, error_code: int = 0,
    ) -> None:
        """Record a bounded Queue callback entry without callback payloads."""
        if command.action != Controller.Command.Action.QUEUE:
            return
        if type(callback_index) is int and 0 <= callback_index < len(command.callbacks):
            try:
                token = getattr(command.callbacks[callback_index], "queue_ingress_token", None)
                self.record_queue_ingress_phase(token, "callback", outcome=outcome)
            except BaseException:
                pass
        callback_flow_id = getattr(command, "queue_trace_flow_id", None)
        if callback_flow_id is None:
            callback_flow_id = self.__queue_flow_id_for_pending_file(command.filename)
        if type(callback_index) is int and 0 <= callback_index < len(command.callbacks):
            try:
                # Web callbacks use this transient value to bind their HTTP
                # wait result to the same admitted Queue operation. Generic
                # callbacks may reject attributes; diagnostics stay best
                # effort in that case.
                setattr(command.callbacks[callback_index], "queue_trace_flow_id", callback_flow_id)
            except Exception:
                pass
        self.__record_queue_readiness_trace(command.filename, "queue_callback", {
            "schema": "queue_readiness.v1",
            "phase": "entry",
            "outcome": outcome,
            "callback_index": callback_index,
            "callback_count": len(command.callbacks),
            "error_code": error_code if type(error_code) is int else 0,
        }, flow_id=callback_flow_id)

    def record_queue_http_wait_trace(
            self, file_id: str, completed: bool, callback_success: object,
            flow_id: Optional[str] = None, duration_ms: object = None,
    ) -> None:
        """Record the Queue HTTP wait result without request identity."""
        outcome = "timeout"
        if completed:
            outcome = "success" if callback_success is True else \
                "failure" if callback_success is False else "unknown"
        details: dict[str, object] = {
            "schema": "queue_readiness.v1",
            "phase": "wait_return",
            "outcome": outcome,
        }
        if type(duration_ms) is int and 0 <= duration_ms <= 2**31 - 1:
            details["duration_ms"] = duration_ms
        self.__record_queue_readiness_trace(
            file_id, "queue_http_wait", details,
            flow_id=(flow_id if isinstance(flow_id, str) else
                     self.__queue_flow_id_for_pending_file(file_id)),
        )

    def queue_http_wait_trace_enabled(self) -> bool:
        """Return whether the existing Queue-readiness INFO trace is enabled."""
        breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
        return _breadcrumb_effectively_enabled(breadcrumb_trace, "queue.readiness", "info")

    def __queue_flow_id_for_pending_file(self, file_id: object) -> Optional[str]:
        """Reuse the existing pending dispatch identity when it is available."""
        if not isinstance(file_id, str):
            return None
        pending = getattr(self, "_Controller__pending_queue_dispatches", None)
        dispatch = pending.get(file_id) if isinstance(pending, dict) else None
        operation_sequence = getattr(dispatch, "operation_sequence", None)
        if dispatch is None or type(operation_sequence) is not int or operation_sequence < 1:
            return None
        return self.__fractional_queue_flow_id(file_id, operation_sequence)

    def __fractional_queue_trace_is_enabled(self) -> bool:
        breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
        return _breadcrumb_effectively_enabled(breadcrumb_trace, "queue.exclusion", "info")

    def __lftp_command_trace_is_enabled(self) -> bool:
        """Require an explicit command-boundary rule before forwarding Queue flow metadata."""
        breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
        explicitly_configured = getattr(breadcrumb_trace, "is_explicitly_configured", None)
        if not callable(explicitly_configured):
            return False
        try:
            if explicitly_configured("transfer.lftp.command") is not True:
                return False
        except Exception:
            return False
        return (
            _breadcrumb_effectively_enabled(breadcrumb_trace, "transfer.lftp.command", "debug") or
            _breadcrumb_effectively_enabled(breadcrumb_trace, "transfer.lftp.command", "warning")
        )

    def __queue_correlation_trace_is_enabled(self) -> bool:
        """Check ordinary Queue-flow consumers before deriving a flow token."""
        breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
        return any(
            _breadcrumb_effectively_enabled(breadcrumb_trace, category, level)
            for category, level in (
                (_QUEUE_LIFECYCLE_TRACE_CATEGORY, "info"),
                (_QUEUE_LIFECYCLE_TRACE_CATEGORY, "warning"),
                (_QUEUE_LIFECYCLE_TRACE_CATEGORY, "debug"),
                ("queue.readiness", "info"),
                ("lftp.sidecar", "info"),
                ("lftp.sidecar", "warning"),
                ("transfer.lftp.executor", "info"),
                ("transfer.lftp.executor", "warning"),
                ("transfer.lftp.membership", "info"),
                ("transfer.lftp.membership", "warning"),
                ("model.update", "info"),
            )
        )

    def __lftp_queue_flow_trace_is_enabled(self) -> bool:
        """Forward Queue flow metadata only to an enabled LFTP consumer."""
        breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
        return self.__lftp_command_trace_is_enabled() or any(
            _breadcrumb_effectively_enabled(breadcrumb_trace, "lftp.sidecar", level)
            for level in ("info", "warning")
        )

    def __fractional_queue_flow_id(self, file_id: str, operation_sequence: object) -> Optional[str]:
        if type(operation_sequence) is not int or operation_sequence < 1:
            return None
        legacy_trace_enabled = (
            self.__fractional_queue_trace_is_enabled() or
            self.__lftp_command_trace_is_enabled()
        )
        if not legacy_trace_enabled and not self.__queue_correlation_trace_is_enabled():
            return None
        return "fractional-queue:{}".format(
            opaque_trace_correlation("queue:{}:{}".format(file_id, operation_sequence))
        )

    def __command_state_lock(self):
        lock = getattr(self, "_Controller__command_flow_lock", None)
        if lock is None:
            lock = Lock()
            self.__command_flow_lock = lock
        return lock

    def __reject_busy_command(self, command: "Controller.Command") -> None:
        for callback_index, callback in enumerate(command.callbacks):
            self.__record_queue_callback_trace(command, callback_index, "failure", 503)
            callback.on_failure("Controller is busy", 503)

    @contextmanager
    def __command_admission_lock(self, command: "Controller.Command"):
        lock = self.__command_state_lock()
        if not isinstance(lock, ObservedLock) or not command.callbacks:
            with lock:
                yield True
            return
        if not lock.acquire(timeout=HOLD_LIMIT_NS / 1_000_000_000):
            self.__reject_busy_command(command)
            yield False
            return
        try:
            yield True
        finally:
            lock.release()

    def __next_command_flow_id(self, command: "Controller.Command") -> Optional[str]:
        timing = self.__command_timing_context(command)
        self.__command_timing_stamp(timing, "flow_id_lock_attempt_ns")
        with self.__command_admission_lock(command) as admitted:
            if not admitted:
                return None
            self.__command_timing_stamp(timing, "flow_id_lock_acquired_ns")
            sequence = getattr(self, "_Controller__command_flow_sequence", 0) + 1
            self.__command_flow_sequence = sequence
        action_name = getattr(command.action, "name", str(command.action)).lower()
        return "cmd:{}:{}:{}".format(action_name, command.filename, sequence)

    @staticmethod
    def __command_corr_id(command: "Controller.Command", file: Optional[ModelFile] = None):
        if file is not None:
            return file.path_pair_id or file.file_id or command.filename
        return command.filename

    def begin_queue_ingress_trace(self) -> Optional[str]:
        """Start an explicitly enabled, request-local diagnostic join."""
        try:
            trace = getattr(self.__context, "breadcrumb_trace", None)
            explicit = getattr(trace, "is_explicitly_configured", None)
            if not callable(explicit) or explicit("queue.admission") is not True or \
                    not _breadcrumb_effectively_enabled(trace, "queue.admission", "info"):
                return None
            token = secrets.token_hex(16)
            self.record_queue_ingress_phase(token, "handler_enter")
            return token
        except BaseException:
            return None

    def record_queue_ingress_phase(self, token: object, phase: str, *, outcome: Optional[str] = None) -> None:
        """Record one bounded ingress boundary without exposing request identity."""
        try:
            if type(token) is not str or re.fullmatch(r"[0-9a-f]{32}", token) is None or \
                    phase not in {"handler_enter", "queue_put", "before_wait", "dequeued", "callback", "wait_return"}:
                return
            if phase == "callback" and outcome not in {"success", "failure"} or \
                    phase == "wait_return" and outcome not in {"success", "failure", "timeout", "unknown"}:
                return
            trace = getattr(self.__context, "breadcrumb_trace", None)
            explicit = getattr(trace, "is_explicitly_configured", None)
            if not callable(explicit) or explicit("queue.admission") is not True or \
                    not _breadcrumb_effectively_enabled(trace, "queue.admission", "info"):
                return
            now = time.monotonic_ns()
            if type(now) is not int or now < 0:
                return
            details = {
                "schema": "queue_ingress.v1", "phase": phase, "monotonic_ns": now,
            }
            if phase in {"callback", "wait_return"}:
                details["outcome"] = outcome
            trace.record("controller", "queue_ingress", details,
                stage="queue_ingress", category="queue.admission", level="info",
                event_type="diagnostic", corr_id="queue-ingress:" + token, trace_scope="flow")
        except BaseException:
            pass

    def command_timing_enabled(self) -> bool:
        """Return the existing INFO gate used for command timing breadcrumbs."""
        return _breadcrumb_effectively_enabled(
            getattr(self.__context, "breadcrumb_trace", None), "controller", "info",
        )

    @staticmethod
    def __command_timing_context(
            command: "Controller.Command", *, create: bool = False,
    ) -> Optional[dict[str, object]]:
        try:
            timing = getattr(command, "diagnostic_timing", None)
            if timing is None and create:
                timing = {key: None for key in _COMMAND_ADMISSION_TIMING_FIELDS}
                command.diagnostic_timing = timing
            elif create and isinstance(timing, dict) and set(timing) == {"handler_entry_ns", "handler_resolved_ns"}:
                supplied = timing
                timing = {key: None for key in _COMMAND_ADMISSION_TIMING_FIELDS}
                timing.update({
                    key: value if type(value) is int and value >= 0 else None
                    for key, value in supplied.items()
                })
                command.diagnostic_timing = timing
            if not isinstance(timing, dict) or len(timing) != len(_COMMAND_ADMISSION_TIMING_FIELDS) or \
                    any(key not in timing for key in _COMMAND_ADMISSION_TIMING_FIELDS):
                return None
            return timing
        except Exception:
            return None

    @staticmethod
    def __command_timing_stamp(
            timing: Optional[dict[str, object]], field_name: str,
    ) -> None:
        if timing is None:
            return
        try:
            timing[field_name] = Controller.__command_monotonic_ns()
        except BaseException:
            timing[field_name] = None

    @staticmethod
    def __command_monotonic_ns() -> Optional[int]:
        try:
            return time.monotonic_ns()
        except BaseException:
            return None

    @staticmethod
    def __command_timing_recorded(
            timing: Optional[dict[str, object]], message: str,
            started_ns: Optional[int],
    ) -> None:
        if timing is None:
            return
        try:
            completed_ns = Controller.__command_monotonic_ns()
            if started_ns is None or completed_ns is None:
                timing["previous_record_timing"] = ("unknown", None, None, None)
            else:
                timing["previous_record_timing"] = (
                    message, started_ns, completed_ns, max(0, completed_ns - started_ns),
                )
        except BaseException:
            try:
                timing["previous_record_timing"] = ("unknown", None, None, None)
            except BaseException:
                pass

    @staticmethod
    def __command_timing_recording_started(
            timing: Optional[dict[str, object]], message: str,
            started_ns: Optional[int],
    ) -> None:
        if timing is None:
            return
        try:
            timing["previous_record_timing"] = (
                message if started_ns is not None else "unknown", started_ns, None, None,
            )
        except BaseException:
            pass

    def __record_command_breadcrumb(self,
                                    command: "Controller.Command",
                                    message: str,
                                    details: dict[str, object],
                                    event_type: str = "state_transition",
                                    file: Optional[ModelFile] = None) -> None:
        timing = self.__command_timing_context(command)
        timing_correlation = (
            opaque_trace_correlation(command.flow_id)
            if timing is not None and isinstance(getattr(command, "flow_id", None), str)
            else delete_local_timing_correlation(command)
        )
        record_started_ns = None
        if timing is not None:
            try:
                details = dict(details)
                details["admission_timing"] = {
                    "schema": "command_admission_timing.v1",
                    "correlation": timing_correlation,
                    **dict(timing),
                }
            except Exception:
                record_started_ns = None
        if timing_correlation is not None and message in {"command_dispatched", "command_finished"}:
            details = dict(details)
            details["timing_correlation"] = timing_correlation
        queue_operation_flow = getattr(command, "queue_trace_flow_id", None)
        if (
            message in {"command_dispatched", "command_finished"}
            and getattr(command, "action", None) == self.Command.Action.QUEUE
            and isinstance(queue_operation_flow, str)
            and re.fullmatch(r"fractional-queue:[0-9a-f]{16}", queue_operation_flow)
        ):
            details = dict(details)
            details["queue_operation_flow"] = queue_operation_flow
        try:
            if timing is not None:
                record_started_ns = self.__command_monotonic_ns()
            self.__command_timing_recording_started(timing, message, record_started_ns)
            self.__record_breadcrumb(
                stage="command",
                message=message,
                details=details,
                event_type=event_type,
                file_id=file.file_id if file is not None else None,
                path_pair_id=file.path_pair_id if file is not None else None,
                path_pair_name=file.path_pair_name if file is not None else None,
                corr_id=self.__command_corr_id(command, file),
                flow_id=getattr(command, "flow_id", None),
            )
        finally:
            self.__command_timing_recorded(timing, message, record_started_ns)

    def __safe_command_queue_size(self):
        try:
            return self.__command_queue.qsize()
        except (NotImplementedError, AttributeError):
            return None

    def __trace_corr_id_from_files(self, files: Optional[Sequence[object]], fallback: str) -> str:
        if files is not None:
            for file in files:
                path_pair_id = getattr(file, "path_pair_id", None)
                if path_pair_id is not None:
                    return path_pair_id
                file_id = getattr(file, "file_id", None)
                if file_id is not None:
                    return file_id
        return fallback

    def __extract_status_matches_failed_result(
        self, status: ExtractStatus, failed_results: list[ExtractFailedResult]
    ) -> bool:
        status_file_id = getattr(status, "file_id", None)
        status_path_pair_id = getattr(status, "path_pair_id", None)
        for result in failed_results or []:
            result_file_id = getattr(result, "file_id", None)
            if status_file_id is not None and result_file_id is not None:
                if status_file_id == result_file_id:
                    return True
                continue

            result_path_pair_id = getattr(result, "path_pair_id", None)
            if status_path_pair_id is not None and result_path_pair_id is not None:
                if status_path_pair_id == result_path_pair_id and status.name == result.name:
                    return True
                continue

            if status_path_pair_id is None and result_path_pair_id is None and status.name == result.name:
                return True
        return False

    def __active_extracting_file_tuple(
        self, status: ExtractStatus
    ) -> tuple[str, Optional[str], Optional[str]]:
        path_pair_id = getattr(status, "path_pair_id", None)
        path_pair_name = getattr(status, "path_pair_name", None)
        if path_pair_name is None:
            path_pair = self.__get_path_pair(path_pair_id)
            path_pair_name = getattr(path_pair, "name", None)
        return status.name, path_pair_id, path_pair_name

    def __temp_diag(self, stage: str, file_id: Optional[str] = None, **payload: object) -> None:
        self.__record_breadcrumb(
            stage=stage,
            message=stage,
            details=payload,
            event_type="diagnostic",
            file_id=file_id,
            corr_id=file_id if file_id is not None else stage
        )
        if self.__temp_diag_file_id is None:
            return
        if file_id is not None and file_id != self.__temp_diag_file_id:
            return
        payload["stage"] = stage
        if file_id is not None:
            payload["file_id"] = file_id
        signature = json.dumps(payload, sort_keys=True, default=str)
        if signature == self.__temp_diag_last_signature:
            return
        self.__temp_diag_last_signature = signature
        print("TEMP_DIAG {}".format(signature), flush=True)

    def clear_extracted_marker(self, file: ModelFile) -> None:
        with self.__persist.state_transaction():
            self.__clear_extracted_marker_in_state_transaction(file)

    def __clear_extracted_marker_in_state_transaction(self, file: ModelFile) -> None:
        stale_extracted_file_names: set[str] = set()
        if file.file_id in self.__persist.extracted_file_names:
            stale_extracted_file_names.add(file.file_id)
        if not stale_extracted_file_names:
            return

        self.logger.info(
            "Removing stale extracted list entries for blocked auto-extract: {}".format(
                stale_extracted_file_names
            )
        )
        self.__persist.extracted_file_names.difference_update(stale_extracted_file_names)
        self.__model_builder.set_extracted_files(self.__persist.extracted_file_names)

    @staticmethod
    def __safe_final_move_candidate(root: str, name: str) -> Optional[str]:
        normalized_name = name.replace("\\", "/")
        if not normalized_name or os.path.isabs(name) or ntpath.isabs(name):
            return None
        parts = normalized_name.split("/")
        if any(part in ("", ".", "..") for part in parts):
            return None
        try:
            canonical_root = os.path.realpath(root)
            candidate = os.path.normpath(os.path.join(root, *parts))
            resolved_candidate = os.path.realpath(candidate)
            if os.path.normcase(os.path.commonpath([canonical_root, resolved_candidate])) != os.path.normcase(canonical_root):
                return None
            current = os.path.normpath(root)
            for part in parts:
                current = os.path.join(current, part)
                try:
                    if stat.S_ISLNK(os.lstat(current).st_mode):
                        return None
                except FileNotFoundError:
                    continue
            return candidate
        except (OSError, ValueError):
            return None

    @staticmethod
    def __safe_recovery_staging_entry(root: str, name: str, is_dir: bool) -> Optional[str]:
        """Return one non-link staging artifact of the expected type, or None."""
        candidate = Controller.__safe_final_move_candidate(root, name)
        if candidate is None:
            return None
        try:
            root_stat = os.lstat(root)
            entry_stat = os.lstat(candidate)
        except OSError:
            return None
        reparse_point = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)
        if any((
                stat.S_ISLNK(root_stat.st_mode),
                stat.S_ISLNK(entry_stat.st_mode),
                reparse_point and getattr(root_stat, "st_file_attributes", 0) & reparse_point,
                reparse_point and getattr(entry_stat, "st_file_attributes", 0) & reparse_point,
        )):
            return None
        if bool(stat.S_ISDIR(entry_stat.st_mode)) != is_dir:
            return None
        return candidate

    def __resolve_safe_final_move_paths(
            self, name: str, path_pair_id: Optional[str] = None) -> Optional[Tuple[str, str, str, str]]:
        if path_pair_id:
            staging_path = self.__get_staging_path(path_pair_id)
            path_pair = self.__get_path_pair(path_pair_id)
            final_path = path_pair.local_path if path_pair is not None else None
        else:
            staging_path = self.__staging_path
            final_path = self.__legacy_local_path

        if not staging_path or not final_path:
            self.logger.warning(
                "Failed to move '%s' from staging to final path: missing move root "
                "(path_pair_id=%s, staging_path=%s, final_path=%s)",
                name,
                path_pair_id,
                staging_path,
                final_path,
            )
            return None

        src = Controller.__safe_final_move_candidate(staging_path, name)
        dst = Controller.__safe_final_move_candidate(final_path, name)
        if src is None or dst is None:
            self.logger.warning("Rejected unsafe final move path")
            return None
        return staging_path, final_path, src, dst

    @staticmethod
    def __safe_existing_directory(path: str) -> bool:
        try:
            path_stat = os.lstat(path)
        except OSError:
            return False
        return stat.S_ISDIR(path_stat.st_mode) and not stat.S_ISLNK(path_stat.st_mode)

    @staticmethod
    def __safe_merge_child(parent: str, child_name: str) -> Optional[str]:
        """Build one contained child path without following parent links."""
        separators = {os.sep}
        if os.altsep:
            separators.add(os.altsep)
        if not child_name or child_name in (".", "..") or any(
                separator in child_name for separator in separators):
            return None
        try:
            candidate = os.path.normpath(os.path.join(parent, child_name))
            if os.path.normcase(os.path.commonpath([os.path.abspath(parent), candidate])) != \
                    os.path.normcase(os.path.abspath(parent)):
                return None
            if not Controller.__safe_existing_directory(parent):
                return None
            return candidate
        except (OSError, ValueError):
            return None

    @staticmethod
    def __staging_collision_is_verified_equivalent(
            source_stat: os.stat_result, destination_stat: os.stat_result) -> bool:
        """Recognize the same portable source identity without overwriting.

        LFTP preserves mtimes at second precision.  Matching regular-file
        size and that precision is only a prefilter; claimed leaves receive a
        bounded descriptor-level byte comparison before staging cleanup.
        """
        return stat.S_ISREG(source_stat.st_mode) and stat.S_ISREG(destination_stat.st_mode) and \
            source_stat.st_size == destination_stat.st_size and \
            source_stat.st_mtime_ns // 1_000_000_000 == destination_stat.st_mtime_ns // 1_000_000_000

    def __merge_staging_directory_no_replace(
            self, src: str, dst: str, path_pair_id: Optional[str] = None,
            required_collision_sources: Optional[set[str]] = None,
            mutation_tracker: Optional[_MoveMutationTracker] = None,
            *, automatic_move_boundary: Optional[object] = None) -> bool:
        """Publish missing descendants and retain every collision in staging.

        A split-root directory is expected after an interrupted portable
        publication.  Descendants are individually published through the
        existing no-clobber primitive; collided leaves are deliberately left
        at the staging pathname so a later scan/recovery cannot erase either
        authoritative final data or unresolved residue.
        """
        if not self.__safe_existing_directory(src) or not self.__safe_existing_directory(dst):
            raise OSError(errno.ELOOP, "directory merge encountered unsafe path")
        owner_file_id = mutation_tracker.file_id if mutation_tracker is not None and \
            isinstance(mutation_tracker.file_id, str) else None
        self.__reject_nested_mounts_or_reparse_points(src)
        scratch_reader = getattr(automatic_move_boundary, "active_scratch_directory", None)
        scratch = scratch_reader() if callable(scratch_reader) else None
        self.__reject_nested_mounts_or_reparse_points(dst, ignored_private_directory=scratch if isinstance(scratch, str) else None)
        claim_before_settle = getattr(self, "_Controller__collision_compare_claim", None)
        settled_claim = self.__settle_collision_claim_for_tree(src, dst, mutation_tracker)
        if settled_claim == "equal" and required_collision_sources is not None and claim_before_settle is not None:
            required_collision_sources.discard(claim_before_settle[0])
        if settled_claim == "pending":
            self.__collision_merge_deferred = True
        elif settled_claim == "retry":
            self.__collision_merge_deferred = True
            return False
        elif settled_claim == "terminal" and claim_before_settle is self.__held_retry_move_claim():
            return False
        elif settled_claim == "failed":
            raise OSError(errno.EAGAIN, "collision claim could not be safely restored")
        if required_collision_sources is not None and any(
                self.__path_is_within(path, src) and not os.path.lexists(path)
                for path in required_collision_sources
        ):
            return False
        active_claim = getattr(self, "_Controller__collision_compare_claim", None)
        active_claimed_path = active_claim[1] if active_claim is not None else None
        active_sidecar_path = active_claim[4] if active_claim is not None and len(active_claim) > 4 else None
        private_claim_artifacts, recovery_overflow = self.__recover_collision_claims(
            src, path_pair_id, active_claimed_path, mutation_tracker,
        )
        if recovery_overflow:
            # No descendant publication has started.  Retain the whole
            # directory rather than allowing a second scandir to expose an
            # exact-token artifact that was beyond the bounded recovery scan.
            return False
        if active_claimed_path is not None and self.__path_is_within(active_claimed_path, src):
            private_claim_artifacts.add(active_claimed_path)
            if active_sidecar_path is not None:
                private_claim_artifacts.add(active_sidecar_path)
        for entry in sorted(os.scandir(src), key=lambda item: item.name):
            source_child = self.__safe_merge_child(src, entry.name)
            destination_child = self.__safe_merge_child(dst, entry.name)
            if source_child is None or destination_child is None:
                raise OSError(errno.ELOOP, "directory merge child escapes root", entry.name)
            if source_child in private_claim_artifacts:
                continue
            active_claim = getattr(self, "_Controller__collision_compare_claim", None)
            if active_claim is not None and os.path.normcase(os.path.abspath(source_child)) == \
                    os.path.normcase(os.path.abspath(active_claim[1])):
                continue
            try:
                source_stat = os.lstat(source_child)
            except FileNotFoundError:
                # A source can be atomically claimed or externally replaced
                # after scandir; never act on the stale directory entry.
                if required_collision_sources is not None and any(
                        os.path.normcase(os.path.abspath(path)) == os.path.normcase(os.path.abspath(source_child))
                        or self.__path_is_within(path, source_child)
                        for path in required_collision_sources
                ):
                    return False
                continue
            try:
                destination_stat = os.lstat(destination_child)
            except FileNotFoundError:
                self.__publish_staging_no_replace(
                    source_child, destination_child, mutation_tracker, automatic_move_boundary,
                    retirement_journal_enabled=False,
                )
                continue
            if stat.S_ISDIR(source_stat.st_mode) and not stat.S_ISLNK(source_stat.st_mode) and \
                    stat.S_ISDIR(destination_stat.st_mode) and not stat.S_ISLNK(destination_stat.st_mode):
                nested_merge_succeeded = self.__merge_staging_directory_no_replace(
                    source_child, destination_child, path_pair_id, required_collision_sources,
                    mutation_tracker, automatic_move_boundary=automatic_move_boundary,
                )
                if required_collision_sources is not None and not nested_merge_succeeded and any(
                        self.__path_is_within(path, source_child)
                        for path in required_collision_sources
                ):
                    return False
                continue
            if self.__staging_collision_is_verified_equivalent(source_stat, destination_stat):
                cached_outcome = self.__cached_collision_outcome(source_child, destination_child)
                if cached_outcome is not None:
                    continue
                outcome = self.__claim_and_compare_collision_leaf(
                    source_child, destination_child, path_pair_id, mutation_tracker,
                )
                if outcome == "pending":
                    self.__collision_merge_deferred = True
                    continue
                raise OSError(errno.EAGAIN, "collision claim could not be scheduled")
            # Non-equivalent file/type collisions are retained in staging.
            # A retry may still publish unrelated missing descendants, but
            # this root remains an actionable no-overwrite conflict.
        # Proof-mode retries may only remove the root once every required
        # collision leaf has been settled equal.  The set is reduced solely by
        # descriptor-level equal claim settlement above; keeping any path here
        # prevents an external disappearance between scandir and rmdir from
        # being mistaken for successful collision recovery.
        if required_collision_sources is not None and any(
                self.__path_is_within(path, src)
                for path in required_collision_sources
        ):
            return False
        try:
            os.rmdir(src)
            if mutation_tracker is not None:
                mutation_tracker.mutated()
        except OSError as error:
            if error.errno in (errno.ENOTEMPTY, errno.EEXIST):
                return False
            raise
        self.__sync_directory_if_supported(os.path.dirname(src))
        self.__sync_directory_if_supported(dst)
        return True

    def __collision_move_source_has_physical_proof(
            self, src: str, dst: str, file_id: str
    ) -> bool:
        required_sources = self.__collision_move_required_sources(src, file_id)
        if required_sources is None:
            return False
        for source_leaf in required_sources:
            relative_path = os.path.relpath(source_leaf, src)
            if relative_path == ".":
                destination_leaf = dst
            else:
                destination_leaf = self.__safe_final_move_candidate(dst, relative_path)
            if destination_leaf is None:
                return False
            try:
                source_stat = os.lstat(source_leaf)
                destination_stat = os.lstat(destination_leaf)
            except OSError:
                if self.__completed_owned_collision_claim_matches(source_leaf, destination_leaf):
                    continue
                return False
            if not self.__staging_collision_is_verified_equivalent(source_stat, destination_stat):
                return False
        return True

    def __collision_move_required_sources(self, src: str, file_id: str) -> Optional[set[str]]:
        collision_paths = getattr(self.__model_builder, "get_staging_collision_relative_paths", None)
        if not callable(collision_paths):
            return None
        try:
            required_paths = collision_paths(file_id)
        except Exception:
            return None
        if not isinstance(required_paths, tuple):
            return None
        required_sources: set[str] = set()
        for relative_path in required_paths:
            source_leaf = src if not relative_path else self.__safe_final_move_candidate(src, relative_path)
            if source_leaf is None:
                return None
            required_sources.add(source_leaf)
        claim = self.__completed_manual_retry_collision_claim(file_id)
        if claim is not None and self.__path_is_within(claim[0], src):
            required_sources.add(claim[0])
        return required_sources or None

    def __completed_manual_retry_collision_claim(self, file_id: str) -> Optional[tuple]:
        claim = getattr(self, "_Controller__collision_compare_claim", None)
        future = getattr(self, "_Controller__collision_compare_future", None)
        if claim is not None and claim is self.__held_retry_move_claim() and \
                len(claim) == 7 and claim[6] == file_id and future is not None and future.done():
            return claim
        return None

    def __manual_retry_collision_paths(self, file: ModelFile, claim: tuple) -> Optional[tuple[str, str, str]]:
        """Bind the original, private payload and sidecar to the current move roots."""
        resolved = self.__resolve_safe_final_move_paths(file.full_path, file.path_pair_id)
        if resolved is None or claim[5] != file.path_pair_id:
            return None
        _, _, source_root, destination_root = resolved
        source, private_path, destination, _, sidecar = claim[:5]
        if not self.__path_is_within(source, source_root) or os.path.lexists(source) or \
                os.path.dirname(private_path) != os.path.dirname(source) or \
                sidecar != self.__collision_claim_sidecar_path(private_path):
            return None
        relative = os.path.relpath(source, source_root).replace(os.sep, "/")
        private_relative = os.path.relpath(private_path, source_root).replace(os.sep, "/")
        if self.__safe_final_move_candidate(source_root, relative) != source or \
                self.__safe_final_move_candidate(destination_root, relative) != destination or \
                self.__safe_final_move_candidate(source_root, private_relative) != private_path or \
                not self.__completed_owned_collision_claim_matches(source, destination) or \
                self.__read_collision_claim_sidecar(sidecar) != (os.path.basename(source), file.path_pair_id):
            return None
        return (relative, private_relative,
                os.path.relpath(sidecar, source_root).replace(os.sep, "/"))

    def __completed_owned_collision_claim_matches(self, source: str, destination: str) -> bool:
        claim = getattr(self, "_Controller__collision_compare_claim", None)
        future = getattr(self, "_Controller__collision_compare_future", None)
        if claim is None or future is None or not future.done() or len(claim) < 5:
            return False
        claimed_source = claim[1]
        sidecar_path = claim[4]
        return os.path.normcase(os.path.abspath(claim[0])) == os.path.normcase(os.path.abspath(source)) \
            and os.path.normcase(os.path.abspath(claim[2])) == os.path.normcase(os.path.abspath(destination)) \
            and os.path.lexists(claimed_source) \
            and isinstance(sidecar_path, str) and os.path.lexists(sidecar_path)

    @staticmethod
    def __private_terminal_nofollow(path: str) -> dict[str, object]:
        try:
            value = os.lstat(path)
            return {"present": True, "device": str(value.st_dev), "inode": str(value.st_ino),
                    "mode": stat.S_IFMT(value.st_mode), "size": str(value.st_size)}
        except FileNotFoundError:
            return {"present": False}
        except OSError:
            return {"present": None}

    def __move_from_staging(
            self,
            name: str,
            path_pair_id: Optional[str] = None,
            require_collision_proof: bool = False,
            anchored_paths: Optional[Tuple[str, str, str, str]] = None,
            automatic_move_boundary: Optional[object] = None,
            *, retirement_journal_enabled: bool = True,
    ) -> MoveFromStagingResult:
        selected = _private_terminal_target()
        target = None
        capture = False
        operation = None
        try:
            target = ModelFile.build_file_id(name, path_pair_id) if selected is not None else None
            capture = selected is not None and selected[0] == target
            operation = secrets.token_hex(8) if capture else None
        except Exception:
            if selected is not None:
                _private_status_join_incomplete(self, selected[0], "terminal_move_begin")
        if capture:
            try:
                caller = sys._getframe(1).f_code.co_name
                owner = caller if caller in {"run_reserved_automatic_move", "_update_once_impl", "_finalize_staging_child",
                                             "__queue_collision_preflight", "__process_commands_impl"} else "other"
                _private_terminal_emit(self, target, "move_begin", {
                    "operation": operation, "owner": owner,
                    "automatic_boundary": automatic_move_boundary is not None,
                    "collision_proof": require_collision_proof,
                })
            except Exception:
                _private_status_join_incomplete(self, target, "terminal_move_begin")
        result = None
        returned = False
        terminal_paths: list[str] = []
        try:
            result = self.__move_from_staging_impl(
                name, path_pair_id, require_collision_proof, anchored_paths, automatic_move_boundary,
                retirement_journal_enabled=retirement_journal_enabled, terminal_operation=operation,
                terminal_paths=terminal_paths,
            )
            returned = True
            return result
        finally:
            if capture:
                try:
                    _private_terminal_emit(self, target, "move_result", {
                        "operation": operation, "result": getattr(result, "name", None),
                        "exception": not returned,
                        "source": self.__private_terminal_nofollow(terminal_paths[0]) if len(terminal_paths) == 2 else None,
                        "destination": self.__private_terminal_nofollow(terminal_paths[1]) if len(terminal_paths) == 2 else None,
                    })
                except Exception:
                    _private_status_join_incomplete(self, target, "terminal_move_result")

    def __move_from_staging_impl(
            self,
            name: str,
            path_pair_id: Optional[str] = None,
            require_collision_proof: bool = False,
            anchored_paths: Optional[Tuple[str, str, str, str]] = None,
            automatic_move_boundary: Optional[object] = None,
            *, retirement_journal_enabled: bool = True, terminal_operation: Optional[str] = None,
            terminal_paths: Optional[list[str]] = None,
    ) -> MoveFromStagingResult:
        if anchored_paths is None:
            resolved = self.__resolve_safe_final_move_paths(name, path_pair_id)
            if resolved is None:
                return Controller.MoveFromStagingResult.FAILED
            staging_path, final_path, src, dst = resolved
        else:
            staging_path, final_path, src, dst = anchored_paths

        if terminal_operation is not None:
            try:
                if terminal_paths is not None:
                    terminal_paths.extend((src, dst))
                _private_terminal_emit(self, ModelFile.build_file_id(name, path_pair_id), "move_identity_before", {
                    "operation": terminal_operation, "source": self.__private_terminal_nofollow(src),
                    "destination": self.__private_terminal_nofollow(dst),
                })
            except Exception:
                _private_status_join_incomplete(self, ModelFile.build_file_id(name, path_pair_id),
                                                "terminal_move_identity_before")

        trace_file_id = ModelFile.build_file_id(name, path_pair_id)
        required_collision_sources = None
        if require_collision_proof and not self.__collision_move_source_has_physical_proof(
                src, dst, trace_file_id
        ):
            self.logger.warning(
                "Deferring collision retry of '%s': physical staging collision proof is unavailable",
                name,
            )
            return Controller.MoveFromStagingResult.DEFERRED
        if require_collision_proof:
            required_collision_sources = self.__collision_move_required_sources(src, trace_file_id)
            if required_collision_sources is None:
                return Controller.MoveFromStagingResult.DEFERRED
        should_trace = self.__target_archive_trace_selector_matches_file(trace_file_id, name)
        if should_trace:
            self.__trace_target_archive_event("move_from_staging_attempt", {
                "file_id": trace_file_id,
                "file_name": name,
                "path_pair_id": path_pair_id,
                "staging_path": staging_path,
                "final_path": final_path,
                "source_path": src,
                "destination_path": dst,
                "source_exists": os.path.exists(src),
                "same_path": os.path.normcase(os.path.abspath(src)) == os.path.normcase(os.path.abspath(dst)),
            })
        manual_move = automatic_move_boundary if isinstance(automatic_move_boundary, _ManualRetryMove) else None
        pending_final = manual_move.pending_final_sync if manual_move is not None else None
        mutation_tracker = pending_final.tracker if pending_final is not None else _MoveMutationTracker(
            trace_file_id, getattr(self.__context, "breadcrumb_trace", None),
        )
        journal_path, retirement_context = None, None
        native_only = getattr(automatic_move_boundary, "native_only", False) is True
        if retirement_journal_enabled and pending_final is None:
            try:
                journal_path, retirement_context = self.__retirement_binding(
                    name, path_pair_id, src, dst, (staging_path, final_path),
                )
                operation = lambda: self.__settle_retirement_journal(
                    src, dst, journal_path, retirement_context, (staging_path, final_path), mutation_tracker,
                )
                result_holder = []
                if automatic_move_boundary is not None and retirement_journal.path_exists(journal_path):
                    if native_only:
                        return Controller.MoveFromStagingResult.DEFERRED
                    if automatic_move_boundary.publish_no_replace(lambda: result_holder.append(operation())) is not True:
                        return Controller.MoveFromStagingResult.DEFERRED
                    recovered = result_holder[0]
                else:
                    recovered = operation()
            except (OSError, ValueError, TypeError, KeyError):
                return Controller.MoveFromStagingResult.DEFERRED
            if recovered is not None:
                if recovered and mutation_tracker.published_regular_stat is not None and automatic_move_boundary is not None:
                    # Recovery already proved the final path. Fence any scan
                    # started before this recovered publication is observed.
                    token = None
                    finish = None
                    try:
                        updater = getattr(self, "_Controller__updater", None)
                        generation = getattr(self.__local_scan_process, "generation", None)
                        root_name = name.replace("\\", "/").split("/", 1)[0]
                        begin = getattr(updater, "begin_final_move_local_root_invalidation", None)
                        finish = getattr(updater, "finish_final_move_local_root_invalidation", None)
                        if callable(begin) and callable(finish) and type(generation) is int:
                            token = begin(root_name, path_pair_id, generation)
                            if type(token) is int:
                                automatic_move_boundary.bind_move_invalidation(path_pair_id, root_name, generation, token)
                                completed = datetime.now()
                                finish(root_name, path_pair_id, token, True, completed)
                                automatic_move_boundary.record_final_publication(
                                    mutation_tracker.published_regular_stat, completed, recovered=True)
                    except Exception:
                        # Cancel only an optional fence that is still pending;
                        # never remove one that may already have committed.
                        try:
                            accumulator = getattr(self, "_Controller__progressive_local_scan_state", None)
                            fences = getattr(accumulator, "_ProgressiveScanAccumulator__move_invalidations_by_root", {})
                            entry = fences.get((path_pair_id, root_name), {}).get(token)
                            if type(token) is int and callable(finish) and isinstance(entry, tuple) and entry[1] == "pending":
                                finish(root_name, path_pair_id, token, False)
                        except Exception:
                            pass
                return Controller.MoveFromStagingResult.COMPLETED if recovered else Controller.MoveFromStagingResult.DEFERRED
            if not native_only:
                self.__cleanup_empty_retired_source_claims(os.path.dirname(src))
        if not os.path.exists(src):
            if pending_final is not None:
                return Controller.MoveFromStagingResult.DEFERRED
            if require_collision_proof:
                if self.__completed_owned_collision_claim_matches(src, dst):
                    settled_claim = self.__settle_collision_claim_for_tree(src, dst)
                    if settled_claim == "equal":
                        return Controller.MoveFromStagingResult.ALREADY_COMPLETED
                    if settled_claim == "terminal":
                        return Controller.MoveFromStagingResult.CONFLICT
                return Controller.MoveFromStagingResult.DEFERRED
            destination_exists = os.path.exists(dst)
            if not destination_exists:
                self.logger.warning(
                    "Failed to move '%s' from staging '%s' to '%s': source does not exist",
                    name,
                    staging_path,
                    final_path,
                )
            if should_trace:
                self.__trace_target_archive_event("move_from_staging_result", {
                    "file_id": trace_file_id,
                    "file_name": name,
                    "result": "missing_source",
                    "destination_exists": destination_exists,
                })
            return Controller.MoveFromStagingResult.ALREADY_COMPLETED if destination_exists \
                else Controller.MoveFromStagingResult.FAILED
        if os.path.normcase(os.path.abspath(src)) == os.path.normcase(os.path.abspath(dst)):
            if should_trace:
                self.__trace_target_archive_event("move_from_staging_result", {
                    "file_id": trace_file_id,
                    "file_name": name,
                    "result": "same_path",
                })
            return Controller.MoveFromStagingResult.NO_MOVE_APPLICABLE
        # A published copy already passed this walk. Its settlement requires the
        # exact pre-publication Stage tree, including every nested entry, and the
        # continuation revalidates the remote source used to classify artifacts.
        if pending_final is None and self.__source_has_lftp_temp_artifact(staging_path, src, trace_file_id):
            self.logger.warning(
                "Deferring move of '%s' from staging '%s' to '%s': staging source still has an lftp temp artifact",
                name,
                staging_path,
                final_path,
            )
            if should_trace:
                self.__trace_target_archive_event("move_from_staging_result", {
                    "file_id": trace_file_id,
                    "file_name": name,
                    "result": "deferred_temp_files",
                })
            return Controller.MoveFromStagingResult.DEFERRED

        local_root_invalidation: Optional[tuple[str, int]] = None
        move_completed_at: Optional[datetime] = None
        if pending_final is None:
            mutation_tracker.retirement_journal_path = journal_path
            mutation_tracker.retirement_context = retirement_context
        try:
            # Re-resolve immediately before the mutation to narrow the window
            # for a path component to be replaced with a symlink.
            if anchored_paths is None:
                current = self.__resolve_safe_final_move_paths(name, path_pair_id)
                if current is None or current[2:] != (src, dst):
                    return Controller.MoveFromStagingResult.FAILED
                if not self.__ensure_safe_final_move_parent(final_path, name):
                    return Controller.MoveFromStagingResult.FAILED
            local_generation = getattr(self.__local_scan_process, "generation", None)
            updater = getattr(self, "_Controller__updater", None)
            invalidate = getattr(updater, "begin_final_move_local_root_invalidation", None)
            root_name = name.replace("\\", "/").split("/", 1)[0]
            if pending_final is not None:
                local_root_invalidation = pending_final.invalidation
                pending_final.invalidation = None
            elif callable(invalidate) and isinstance(local_generation, int) and root_name:
                token = invalidate(root_name, path_pair_id, local_generation)
                if isinstance(token, int):
                    local_root_invalidation = (root_name, token)
                    bind_invalidation = getattr(automatic_move_boundary, "bind_move_invalidation", None)
                    if callable(bind_invalidation):
                        bind_invalidation(path_pair_id, root_name, local_generation, token)
            if pending_final is not None:
                manual_move.settle_final_parent_sync(src, dst)
            elif self.__safe_existing_directory(src) and self.__safe_existing_directory(dst):
                if isinstance(automatic_move_boundary, _ManualRetryMove):
                    # The accepted route owns an absent destination. Leave a
                    # newly appeared tree for normal collision admission.
                    return Controller.MoveFromStagingResult.DEFERRED
                self.__collision_merge_deferred = False
                if not self.__merge_staging_directory_no_replace(
                        src, dst, path_pair_id, required_collision_sources, mutation_tracker,
                        automatic_move_boundary=automatic_move_boundary,
                ):
                    if self.__collision_merge_deferred:
                        return Controller.MoveFromStagingResult.DEFERRED
                    return Controller.MoveFromStagingResult.CONFLICT
            elif require_collision_proof and self.__staging_collision_is_verified_equivalent(
                    os.lstat(src), os.lstat(dst),
            ):
                cached_outcome = self.__cached_collision_outcome(src, dst)
                if cached_outcome is not None:
                    return Controller.MoveFromStagingResult.CONFLICT
                outcome = self.__claim_and_compare_collision_leaf(
                    src, dst, path_pair_id, mutation_tracker,
                )
                if outcome == "pending":
                    return Controller.MoveFromStagingResult.DEFERRED
                return Controller.MoveFromStagingResult.FAILED
            else:
                self.__publish_staging_no_replace(
                    src, dst, mutation_tracker, automatic_move_boundary,
                    retirement_journal_enabled=retirement_journal_enabled,
                    retirement_roots=(staging_path, final_path),
                )
                # The production primitive marks at each physical mutation;
                # retaining this successful-return mark keeps lightweight
                # adapters/mocks equally conservative.
                mutation_tracker.mutated()
            # Reaching this point means the complete file publication or
            # directory merge returned successfully. Finish the exact token
            # before force_scan can admit a scan whose start follows the move.
            move_completed_at = datetime.now()
            if local_root_invalidation is not None:
                finish = getattr(
                    getattr(self, "_Controller__updater", None),
                    "finish_final_move_local_root_invalidation",
                    None,
                )
                if callable(finish):
                    invalidated_root, invalidation_token = local_root_invalidation
                    finish(
                        invalidated_root, path_pair_id, invalidation_token, True, move_completed_at,
                    )
                    local_root_invalidation = None
            record_publication = getattr(automatic_move_boundary, "record_final_publication", None)
            if callable(record_publication):
                try:
                    folder = mutation_tracker.published_directory
                    if folder is not None and folder[0] == dst:
                        record_publication(folder[1], move_completed_at, directory_manifest=folder[2])
                    else:
                        record_publication(mutation_tracker.published_regular_stat, move_completed_at)
                except Exception:
                    pass
            scan_deferred = isinstance(automatic_move_boundary, _ChildPublicationBoundary) and \
                automatic_move_boundary.defer_completed_scan()
            self.logger.info("Moved '%s' from staging '%s' to '%s'", name, staging_path, final_path)
            breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
            trace_enabled = _breadcrumb_effectively_enabled(breadcrumb_trace, "controller", "info")
            if trace_enabled:
                try:
                    self.__record_breadcrumb(
                        stage="lifecycle",
                        message="final_move_before_local_scan",
                        details={
                            "scanner_side": "local",
                            "targeted": path_pair_id is not None,
                            "scan_deferred": scan_deferred,
                            "monotonic_ms": int(time.monotonic_ns() / 1_000_000),
                        },
                        event_type="diagnostic",
                        corr_id=opaque_trace_correlation(trace_file_id),
                        trace_scope="flow",
                    )
                except Exception:
                    self.logger.debug("Ignoring final-move lifecycle breadcrumb failure", exc_info=True)
            if should_trace:
                self.__trace_target_archive_event("move_from_staging_result", {
                    "file_id": trace_file_id,
                    "file_name": name,
                    "result": "moved",
                })
            if not scan_deferred:
                self.__request_local_scan_after_move(path_pair_id, "final_move")
            return Controller.MoveFromStagingResult.COMPLETED
        except _MovePublicationDeferred:
            if manual_move is not None and manual_move.pending_final_sync is not None:
                manual_move.pending_final_sync.invalidation = local_root_invalidation
                local_root_invalidation = None
            if should_trace:
                self.__trace_target_archive_event("move_from_staging_result", {
                    "file_id": trace_file_id,
                    "file_name": name,
                    "result": "deferred_before_publication",
                })
            return Controller.MoveFromStagingResult.DEFERRED
        except FileExistsError as error:
            self.logger.warning(
                "Refusing to overwrite existing final target for '%s': %s",
                name,
                error,
            )
            if should_trace:
                self.__trace_target_archive_event("move_from_staging_result", {
                    "file_id": trace_file_id,
                    "file_name": name,
                    "result": "destination_conflict",
                    "error": str(error),
                })
            return Controller.MoveFromStagingResult.CONFLICT
        except OSError as error:
            self.logger.warning(
                "Failed to move '%s' from staging '%s' to '%s': %s",
                name,
                staging_path,
                final_path,
                error
            )
            if should_trace:
                self.__trace_target_archive_event("move_from_staging_result", {
                    "file_id": trace_file_id,
                    "file_name": name,
                    "result": "failed",
                    "error": str(error),
                })
            return Controller.MoveFromStagingResult.FAILED
        finally:
            if local_root_invalidation is not None:
                finish = getattr(
                    getattr(self, "_Controller__updater", None),
                    "finish_final_move_local_root_invalidation",
                    None,
                )
                if callable(finish):
                    finish(
                        local_root_invalidation[0], path_pair_id, local_root_invalidation[1],
                        mutation_tracker.outcome != _MoveMutationOutcome.NO_MUTATION,
                    )

    @staticmethod
    def __ensure_safe_final_move_parent(final_root: str, name: str) -> bool:
        """Create only contained final parents, rejecting link substitution."""
        current = final_root
        try:
            for part in name.replace("\\", "/").split("/")[:-1]:
                if not part or part in (".", ".."):
                    return False
                current = os.path.join(current, part)
                try:
                    entry = os.lstat(current)
                except FileNotFoundError:
                    os.mkdir(current)
                    entry = os.lstat(current)
                if not stat.S_ISDIR(entry.st_mode) or stat.S_ISLNK(entry.st_mode):
                    return False
            return True
        except OSError:
            return False
    @staticmethod
    def __rename_no_replace(src: str, dst: str) -> None:
        """Atomically publish src at dst without replacing an existing target."""
        if os.name == "nt":
            # Windows rename fails when dst exists.  Its operation is the
            # no-clobber primitive; any unsupported filesystem fails closed.
            os.rename(src, dst)
            return
        if os.path.lexists(dst):
            raise FileExistsError(errno.EEXIST, "destination already exists", dst)
        try:
            import ctypes
            libc = ctypes.CDLL(None, use_errno=True)
            renameat2 = libc.renameat2
        except (AttributeError, OSError):
            raise OSError(errno.ENOTSUP, "atomic no-replace rename is unavailable")
        renameat2.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
        renameat2.restype = ctypes.c_int
        if renameat2(-100, os.fsencode(src), -100, os.fsencode(dst), 1) != 0:
            error_no = ctypes.get_errno()
            raise OSError(error_no, os.strerror(error_no), dst)

    @staticmethod
    def __is_no_replace_capability_error(error: OSError) -> bool:
        """Return whether a no-clobber primitive is unavailable, not failed."""
        unsupported_errors = {
            errno.EXDEV,
            errno.EINVAL,
            errno.ENOSYS,
            errno.ENOTSUP,
        }
        eopnotsupp = getattr(errno, "EOPNOTSUPP", None)
        if eopnotsupp is not None:
            unsupported_errors.add(eopnotsupp)
        return error.errno in unsupported_errors

    @staticmethod
    def __can_copy_instead_of_link(error: OSError) -> bool:
        """Whether a failed hardlink can safely fall back to exclusive copy."""
        fallback_errors = {
            errno.EXDEV,
            errno.EINVAL,
            errno.ENOSYS,
            errno.ENOTSUP,
            errno.EPERM,
            errno.EACCES,
            errno.EMLINK,
        }
        eopnotsupp = getattr(errno, "EOPNOTSUPP", None)
        if eopnotsupp is not None:
            fallback_errors.add(eopnotsupp)
        return error.errno in fallback_errors

    def __retirement_config_path(self) -> Optional[str]:
        return getattr(self.__context.config, "file_path", None)

    def __retirement_binding(
            self, name: str, path_pair_id: Optional[str], src: str, dst: str,
            retirement_roots: tuple[str, str]) -> tuple[str, list]:
        file_id = ModelFile.build_file_id(name, path_pair_id)
        path = retirement_journal.marker_path(self.__retirement_config_path(), file_id, src)
        pairs = getattr(self, "_Controller__path_pairs_by_id", {})
        pair = pairs.get(path_pair_id) if isinstance(pairs, dict) else None
        remote = getattr(pair, "remote_path", None) if pair is not None else getattr(self, "_Controller__legacy_remote_path", None)
        return path, [file_id, remote, os.path.realpath(src), os.path.realpath(dst),
                      [os.path.abspath(root) for root in retirement_roots]]

    def _has_retirement_journal(self, name: str, path_pair_id: Optional[str] = None) -> bool:
        resolved = self.__resolve_safe_final_move_paths(name, path_pair_id)
        if resolved is None:
            return False
        path, _context = self.__retirement_binding(name, path_pair_id, resolved[2], resolved[3], resolved[:2])
        return retirement_journal.path_exists(path)

    def _settled_regular_retirement_final_outcome(
            self, name: str, path_pair_id: Optional[str], size: int, scanned_final_mtime_ns: Optional[int],
    ) -> Optional[bool]:
        try:
            resolved = self.__resolve_safe_final_move_paths(name, path_pair_id)
            if resolved is None:
                return None
            roots, (src, dst) = resolved[:2], resolved[2:]
            path, context = self.__retirement_binding(name, path_pair_id, src, dst, roots)
            return retirement_journal.settled_regular_final(src, dst, path, context, roots, size, scanned_final_mtime_ns)
        except (OSError, ValueError, TypeError, KeyError, AttributeError):
            return None

    def _retirement_journal_names(self, *, max_entries=None):
        return retirement_journal.names(self.__retirement_config_path(), max_entries=max_entries)

    def _retirement_recovery_from_names(self, model, keys):
        """Classify a single inventory against the exact candidate model."""
        if keys is None:
            return None
        if not keys:
            return set()
        return {file_id for file_id in model.get_file_ids()
                if retirement_journal.marker_name(file_id) in keys
                and file_id not in self.__persist.final_move_succeeded_file_names}

    def _retirement_recovery_file_ids(self, model: object) -> Optional[set[str]]:
        """Discover keyed journals independently of staging scan presence."""
        return self._retirement_recovery_from_names(model, self._retirement_journal_names())

    def _empty_retirement_journal_witness(self):
        """Supply bounded absence evidence only from a completed current scan."""
        before = retirement_journal.directory_stamp(self.__retirement_config_path())
        if before is None:
            return None
        names = self._retirement_journal_names(max_entries=128)
        return before if names == set() and before == retirement_journal.directory_stamp(self.__retirement_config_path()) else None

    def _retirement_journal_witness_current(self, witness):
        return witness is not None and witness == retirement_journal.directory_stamp(self.__retirement_config_path())

    def __reset_settled_retirement(self, name: str, path_pair_id: Optional[str]) -> None:
        resolved = self.__resolve_safe_final_move_paths(name, path_pair_id)
        if resolved is None:
            return
        src, dst = resolved[2:]
        path, context = self.__retirement_binding(name, path_pair_id, src, dst, resolved[:2])
        retirement_journal.reset_settled(path, context, self.__sync_directory_if_supported)

    @classmethod
    def __settle_retirement_journal(
            cls, src: str, dst: str, journal_path: Optional[str] = None,
            context: Optional[list] = None,
            retirement_roots: Optional[tuple[str, str]] = None,
            tracker: Optional[_MoveMutationTracker] = None) -> Optional[bool]:
        return retirement_journal.recover(
            src, dst, journal_path, context, retirement_roots, tracker,
            require_owned_directory=cls.__reject_nested_mounts_or_reparse_points,
        )

    @staticmethod
    def __remove_published_source(
            src: str, expected_stat: os.stat_result, expected_snapshot: Optional[bytes],
            validate_before_delete: Optional[Callable[[str], None]] = None,
            publication_metrics: Optional[dict[str, Optional[int]]] = None,
            cleanup_private: Optional[Callable[[Callable[[], object]], object]] = None,
            retirement_diagnostics: Optional[dict[str, object]] = None,
            verified_destination: Optional[str] = None,
            retirement_journal_path: Optional[str] = None,
            retirement_context: Optional[list] = None,
            retirement_roots: Optional[tuple[str, str]] = None,
            expected_root_authority: Optional[dict[str, dict[str, object]]] = None) -> None:
        """Remove a source only after its replacement has been published.

        Claim the source into an unguessable private sibling before deletion.
        A noncooperating process can still race the claim rename itself, but a
        mismatched claim is retained rather than deleted; no replacement at
        the public source pathname is removed by cleanup.  If supplied,
        ``cleanup_private`` wraps only the validated claim deletion.
        """
        with _MoveMutationTracker.retirement_phase(retirement_diagnostics, "source_identity_check"):
            started_ns = _MoveMutationTracker.start_publication_phase(publication_metrics is not None)
            try:
                if not Controller.__same_path_identity(src, expected_stat):
                    raise OSError(errno.EAGAIN, "staging source changed before deletion", src)
            finally:
                _MoveMutationTracker.finish_publication_phase(
                    publication_metrics, "source_identity_check_ns", started_ns,
                )
        source_parent = os.path.dirname(src)
        with _MoveMutationTracker.retirement_phase(retirement_diagnostics, "claim_reserve"):
            for _ in range(16):
                claimed_path = os.path.join(source_parent, ".seedsync-retire-" + secrets.token_hex(24))
                if not os.path.lexists(claimed_path):
                    break
            else:
                raise OSError(errno.EEXIST, "could not reserve private source cleanup path", src)
        retirement_record = None
        if verified_destination is not None and (
                stat.S_ISDIR(expected_stat.st_mode) or stat.S_ISREG(expected_stat.st_mode)):
            retirement_journal_path, retirement_record = retirement_journal.plan_copy_claim(
                src, verified_destination, claimed_path, expected_stat.st_mode, expected_snapshot,
                retirement_journal_path, retirement_context, retirement_roots, expected_root_authority,
            )
        with _MoveMutationTracker.retirement_phase(retirement_diagnostics, "claim_rename"):
            started_ns = _MoveMutationTracker.start_publication_phase(publication_metrics is not None)
            try:
                os.rename(src, claimed_path)
            finally:
                _MoveMutationTracker.finish_publication_phase(
                    publication_metrics, "claim_rename_ns", started_ns,
                )
        try:
            # The public source name is gone after the claim rename.  Persist
            # the parent before validating or deleting so a crash cannot lose
            # both the public name and an unpersisted retained claim.
            with _MoveMutationTracker.retirement_phase(retirement_diagnostics, "claim_parent_sync"):
                started_ns = _MoveMutationTracker.start_publication_phase(publication_metrics is not None)
                try:
                    (retirement_journal.sync_directory if retirement_record is not None
                     else Controller.__sync_directory_if_supported)(source_parent)
                finally:
                    _MoveMutationTracker.finish_publication_phase(
                        publication_metrics, "claim_parent_sync_ns", started_ns,
                    )

            with _MoveMutationTracker.retirement_phase(retirement_diagnostics, "claimed_identity_tree_validation"):
                started_ns = _MoveMutationTracker.start_publication_phase(publication_metrics is not None)
                try:
                    if not Controller.__same_path_identity(claimed_path, expected_stat) or \
                            (expected_snapshot is not None and
                             retirement_journal.source_tree_snapshot(claimed_path, ignore_root_ctime=True) != expected_snapshot):
                        raise OSError(errno.EAGAIN, "staging source changed during cleanup claim", src)
                    if validate_before_delete is not None:
                        validate_before_delete(claimed_path)
                    claimed_is_directory = os.path.isdir(claimed_path) and not os.path.islink(claimed_path)
                    if claimed_is_directory:
                        Controller.__reject_nested_mounts_or_reparse_points(claimed_path)
                finally:
                    _MoveMutationTracker.finish_publication_phase(
                        publication_metrics, "claimed_identity_tree_validation_ns", started_ns,
                    )

            if retirement_record is not None:
                retirement_journal.admit_copy_deletion(
                    src, verified_destination, retirement_journal_path, retirement_record, retirement_roots,
                )

            def delete_claim() -> None:
                started_ns = _MoveMutationTracker.start_publication_phase(publication_metrics is not None)
                try:
                    if claimed_is_directory:
                        shutil.rmtree(claimed_path)
                    else:
                        os.unlink(claimed_path)
                finally:
                    _MoveMutationTracker.finish_publication_phase(
                        publication_metrics, "claim_delete_ns", started_ns,
                    )

            with _MoveMutationTracker.retirement_phase(retirement_diagnostics, "claim_delete", claimed_path):
                if cleanup_private is not None:
                    cleanup_private(delete_claim)
                else:
                    delete_claim()
        finally:
            # Also persist both retained mismatch claims and successful
            # deletions.  Capability-limited platforms keep their documented
            # best-effort behavior in __sync_directory_if_supported.
            with _MoveMutationTracker.retirement_phase(retirement_diagnostics, "claim_final_sync"):
                started_ns = _MoveMutationTracker.start_publication_phase(publication_metrics is not None)
                try:
                    (retirement_journal.sync_directory if retirement_record is not None
                     else Controller.__sync_directory_if_supported)(source_parent)
                finally:
                    _MoveMutationTracker.finish_publication_phase(
                        publication_metrics, "claim_final_sync_ns", started_ns,
                    )

    @staticmethod
    def __claimed_regular_file_matches_destination(
            claimed_source: str, expected_source_stat: os.stat_result,
            destination: str, expected_destination_stat: os.stat_result,
            cancel_event: Optional[Event] = None,
            compared_signatures: Optional[list[tuple[int, int, int, int, int, int]]] = None) -> bool:
        """Compare claimed and final regular leaves without trusting metadata.

        Both public leaves are opened without following symlinks where the
        platform supports it, and their full descriptor identities are checked
        before and after bounded byte reads.  A race or I/O error raises so no
        source leaf is consumed on uncertain evidence.
        """
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
        source_fd: Optional[int] = None
        destination_fd: Optional[int] = None
        try:
            source_fd = os.open(claimed_source, flags)
            destination_fd = os.open(destination, flags)
            source_before = os.fstat(source_fd)
            destination_before = os.fstat(destination_fd)
            source_before_signature = Controller.__regular_collision_stat_signature(source_before)
            destination_before_signature = Controller.__regular_collision_stat_signature(destination_before)
            if not Controller.__collision_stat_signatures_match(
                    source_before_signature,
                    Controller.__regular_collision_stat_signature(expected_source_stat),
            ) or not Controller.__collision_stat_signatures_match(
                    destination_before_signature,
                    Controller.__regular_collision_stat_signature(expected_destination_stat),
            ):
                raise OSError(errno.EAGAIN, "collision leaf changed before content comparison")
            if compared_signatures is not None:
                compared_signatures.extend((source_before_signature, destination_before_signature))
            if source_before.st_size != destination_before.st_size:
                return False

            remaining = source_before.st_size
            while remaining:
                if cancel_event is not None and cancel_event.is_set():
                    raise OSError(errno.ECANCELED, "collision comparison cancelled")
                read_size = min(_COLLISION_COMPARE_CHUNK_BYTES, remaining)
                source_chunk = Controller.__read_descriptor_chunk(source_fd, read_size)
                destination_chunk = Controller.__read_descriptor_chunk(destination_fd, read_size)
                if len(source_chunk) != read_size or len(destination_chunk) != read_size:
                    raise OSError(errno.EIO, "collision leaf changed during content comparison")
                if source_chunk != destination_chunk:
                    return False
                remaining -= read_size

            source_after = os.fstat(source_fd)
            destination_after = os.fstat(destination_fd)
            if not Controller.__collision_stat_signatures_match(
                    Controller.__regular_collision_stat_signature(source_after), source_before_signature,
            ) or not Controller.__collision_stat_signatures_match(
                    Controller.__regular_collision_stat_signature(destination_after), destination_before_signature,
            ):
                raise OSError(errno.EAGAIN, "collision leaf changed during content comparison")
            return True
        finally:
            if destination_fd is not None:
                os.close(destination_fd)
            if source_fd is not None:
                os.close(source_fd)

    @staticmethod
    def __read_descriptor_chunk(file_descriptor: int, size: int) -> bytes:
        """Read exactly one bounded regular-file comparison chunk."""
        chunks: list[bytes] = []
        remaining = size
        while remaining:
            chunk = os.read(file_descriptor, remaining)
            if not chunk:
                break
            chunks.append(chunk)
            remaining -= len(chunk)
        return b"".join(chunks)

    @staticmethod
    def __regular_collision_stat_signature(candidate: os.stat_result) -> tuple[int, int, int, int, int, int]:
        if not stat.S_ISREG(candidate.st_mode):
            raise OSError(errno.EAGAIN, "collision leaf is no longer regular")
        return (
            candidate.st_dev, candidate.st_ino, candidate.st_size,
            candidate.st_mtime_ns, candidate.st_ctime_ns, candidate.st_mode,
        )

    @staticmethod
    def __collision_signature(path: str) -> tuple[int, int, int, int, int, int]:
        return Controller.__regular_collision_stat_signature(os.lstat(path))

    @staticmethod
    def __collision_stat_signatures_match(
            actual: tuple[int, int, int, int, int, int],
            expected: tuple[int, int, int, int, int, int]) -> bool:
        """Compare stable descriptor evidence on every supported platform.

        Windows changes the ctime reported through an open descriptor even for
        a read-only open.  The job still captures and keys full lstat
        signatures before and after the read; only the descriptor-local check
        omits that platform artifact.
        """
        if os.name == "nt":
            return actual[:4] + actual[5:] == expected[:4] + expected[5:]
        return actual == expected

    @staticmethod
    def __collision_cache_signature(
            signature: tuple[int, int, int, int, int, int]) -> tuple[int, int, int, int, int, int]:
        """Keep the complete restored source identity in terminal cache keys."""
        return signature

    @staticmethod
    def __compare_collision_leaf_job(
            source: str, destination: str,
            source_signature: tuple[int, int, int, int, int, int],
            destination_signature: tuple[int, int, int, int, int, int],
            cancel_event: Event) -> tuple[str, tuple[int, int, int, int, int, int],
                                         tuple[int, int, int, int, int, int]]:
        if source_signature[2] > _COLLISION_COMPARE_MAX_BYTES:
            return "over_budget", source_signature, destination_signature
        try:
            source_stat = os.lstat(source)
            destination_stat = os.lstat(destination)
            if Controller.__regular_collision_stat_signature(source_stat) != source_signature or \
                    Controller.__regular_collision_stat_signature(destination_stat) != destination_signature:
                return "changed", source_signature, destination_signature
            compared_signatures: list[tuple[int, int, int, int, int, int]] = []
            outcome = "equal" if Controller.__claimed_regular_file_matches_destination(
                source, source_stat, destination, destination_stat, cancel_event, compared_signatures,
            ) else "mismatch"
            if len(compared_signatures) != 2:
                return "error", source_signature, destination_signature
            compared_source_signature, compared_destination_signature = compared_signatures
            if outcome == "equal" and (
                    not Controller.__collision_stat_signatures_match(
                        Controller.__collision_signature(source), compared_source_signature,
                    ) or not Controller.__collision_stat_signatures_match(
                        Controller.__collision_signature(destination), compared_destination_signature,
                    )
            ):
                return "changed", compared_source_signature, compared_destination_signature
            return outcome, compared_source_signature, compared_destination_signature
        except OSError:
            try:
                return "error", Controller.__collision_signature(source), Controller.__collision_signature(destination)
            except OSError:
                return "error", source_signature, destination_signature

    def __collision_cache_key(
            self, original_source: str, destination: str,
            source_signature: tuple[int, int, int, int, int, int],
            destination_signature: tuple[int, int, int, int, int, int]) -> tuple[str, str, tuple[int, int, int, int, int, int],
                                                                                tuple[int, int, int, int, int, int]]:
        return (
            original_source,
            destination,
            self.__collision_cache_signature(source_signature),
            destination_signature,
        )

    @staticmethod
    def __path_is_within(path: str, root: str) -> bool:
        try:
            return os.path.normcase(os.path.commonpath([os.path.abspath(path), os.path.abspath(root)])) == \
                os.path.normcase(os.path.abspath(root))
        except ValueError:
            return False

    def __cached_collision_outcome(self, source: str, destination: str) -> Optional[str]:
        try:
            key = self.__collision_cache_key(
                source, destination, self.__collision_signature(source), self.__collision_signature(destination),
            )
        except OSError:
            return None
        if getattr(self, "_Controller__collision_compare_key", None) == key:
            return getattr(self, "_Controller__collision_compare_result", None)
        return None

    @staticmethod
    def __collision_claim_sidecar_path(claimed_path: str) -> str:
        return claimed_path + ".json"

    @staticmethod
    def __collision_claim_basename_is_valid(value: object) -> bool:
        if not isinstance(value, str) or not value or len(value) > 255 or "\x00" in value:
            return False
        return value not in (".", "..") and "/" not in value and "\\" not in value

    @staticmethod
    def __collision_claim_owner_is_valid(value: object) -> bool:
        return value is None or (isinstance(value, str) and 0 < len(value) <= 512 and "\x00" not in value)

    @classmethod
    def __read_collision_claim_sidecar(cls, sidecar_path: str) -> Optional[tuple[str, Optional[str]]]:
        descriptor: Optional[int] = None
        try:
            sidecar_stat = os.lstat(sidecar_path)
            if not stat.S_ISREG(sidecar_stat.st_mode) or sidecar_stat.st_size > _COLLISION_CLAIM_SIDECAR_MAX_BYTES:
                return None
            flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0)
            descriptor = os.open(sidecar_path, flags)
            opened_stat = os.fstat(descriptor)
            if not stat.S_ISREG(opened_stat.st_mode) or \
                    opened_stat.st_size > _COLLISION_CLAIM_SIDECAR_MAX_BYTES or \
                    not retirement_journal.descriptor_identity_matches(sidecar_stat, opened_stat):
                return None
            payload = bytearray()
            read_limit = _COLLISION_CLAIM_SIDECAR_MAX_BYTES + 1
            while len(payload) < read_limit:
                chunk = os.read(descriptor, read_limit - len(payload))
                if not chunk:
                    break
                payload.extend(chunk)
            if len(payload) > _COLLISION_CLAIM_SIDECAR_MAX_BYTES:
                return None
            data = json.loads(payload.decode("utf-8"))
            if not isinstance(data, dict) or set(data) != {"version", "original_basename", "path_pair_id"} or \
                    data["version"] != 1 or not cls.__collision_claim_basename_is_valid(data["original_basename"]) or \
                    not cls.__collision_claim_owner_is_valid(data["path_pair_id"]):
                return None
            return data["original_basename"], data["path_pair_id"]
        except (OSError, UnicodeDecodeError, ValueError, TypeError):
            return None
        finally:
            if descriptor is not None:
                try:
                    os.close(descriptor)
                except OSError:
                    pass

    @classmethod
    def __write_collision_claim_sidecar(
            cls, sidecar_path: str, original_basename: str, path_pair_id: Optional[str],
            mutation_tracker: Optional[_MoveMutationTracker] = None,
    ) -> None:
        if not cls.__collision_claim_basename_is_valid(original_basename) or \
                not cls.__collision_claim_owner_is_valid(path_pair_id):
            raise OSError(errno.EINVAL, "invalid collision claim ownership")
        payload = json.dumps(
            {"version": 1, "original_basename": original_basename, "path_pair_id": path_pair_id},
            sort_keys=True, separators=(",", ":"), ensure_ascii=True,
        ).encode("ascii")
        if len(payload) > _COLLISION_CLAIM_SIDECAR_MAX_BYTES:
            raise OSError(errno.E2BIG, "collision claim ownership metadata is too large")
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0)
        descriptor: Optional[int] = None
        try:
            descriptor = os.open(sidecar_path, flags, 0o600)
            offset = 0
            while offset < len(payload):
                written = os.write(descriptor, payload[offset:])
                if written <= 0:
                    raise OSError(errno.EIO, "failed to write collision claim ownership metadata")
                offset += written
            os.fsync(descriptor)
        except BaseException:
            # The ownership sidecar may now be present but malformed or only
            # partly durable. Its subsequent recovery is deliberately
            # conservative, so this move cannot claim a proven no-mutation
            # outcome.
            if mutation_tracker is not None and descriptor is not None:
                mutation_tracker.uncertain()
            raise
        finally:
            if descriptor is not None:
                os.close(descriptor)
        try:
            cls.__sync_directory_if_supported(os.path.dirname(sidecar_path))
        except BaseException:
            if mutation_tracker is not None and descriptor is not None:
                mutation_tracker.uncertain()
            raise

    @classmethod
    def __remove_collision_claim_sidecar(
            cls, sidecar_path: Optional[str], mutation_tracker: Optional[_MoveMutationTracker] = None,
    ) -> None:
        if sidecar_path is None:
            return
        try:
            os.unlink(sidecar_path)
        except FileNotFoundError:
            return
        try:
            cls.__sync_directory_if_supported(os.path.dirname(sidecar_path))
        except BaseException:
            # ``unlink`` has changed the durable recovery record; a later
            # sync failure cannot prove an untouched collision attempt.
            if mutation_tracker is not None:
                mutation_tracker.uncertain()
            raise

    def __record_retirement_cleanup_breadcrumb(
            self, identity: str, outcome: str, reason: str,
            directory_count: int = 0, candidate_count: int = 1,
            sidecar_present: bool = False,
    ) -> None:
        """Record bounded, identity-free evidence for private claim cleanup."""
        if outcome not in _RETIREMENT_CLEANUP_OUTCOMES or reason not in _RETIREMENT_CLEANUP_REASONS:
            return
        if not isinstance(identity, str) or not identity:
            return
        if type(directory_count) is not int:
            directory_count = 0
        if type(candidate_count) is not int:
            candidate_count = 0
        directory_count = max(0, min(directory_count, _EMPTY_RETIRED_DIRECTORY_TREE_LIMIT))
        candidate_count = max(0, min(candidate_count, _EMPTY_RETIRED_DIRECTORY_SCAN_LIMIT))
        breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
        level = "info" if outcome == "removed" else "warning"
        if not _breadcrumb_effectively_enabled(breadcrumb_trace, "retirement.cleanup", level):
            return
        try:
            self.__record_breadcrumb(
                stage="retirement_cleanup",
                message="retirement_cleanup",
                details={
                    "schema": "retirement_cleanup.v1",
                    "outcome": outcome,
                    "reason": reason,
                    "directory_count": directory_count,
                    "candidate_count": candidate_count,
                    "sidecar_present": bool(sidecar_present),
                },
                event_type="diagnostic",
                corr_id=opaque_trace_correlation(identity),
                trace_scope="flow",
                category="retirement.cleanup",
                level=level,
            )
        except Exception:
            self.logger.debug("Ignoring retirement cleanup breadcrumb failure", exc_info=True)

    def __cleanup_empty_retired_source_claims(self, source_parent: str) -> None:
        """Remove only empty legacy publication claims left after final publish.

        ``__remove_published_source`` predates collision sidecars and can
        leave a private directory after a late ``rmtree`` ENOTEMPTY race.
        This recovery never traverses or removes content: a matching claim is
        eligible only when it has no sidecar and its entire tree is made of
        ordinary, same-device empty directories.
        """
        excluded_claims = retirement_journal.cleanup_exclusions(
            self.__retirement_config_path(), source_parent, _EMPTY_RETIRED_DIRECTORY_SCAN_LIMIT,
        )
        if excluded_claims is None:
            return
        try:
            retired: list[str] = []
            with os.scandir(source_parent) as entries:
                for entry in entries:
                    if re.fullmatch(r"\.seedsync-retire-[0-9a-f]{48}", entry.name):
                        retired.append(entry.path)
                        if len(retired) > _EMPTY_RETIRED_DIRECTORY_SCAN_LIMIT:
                            self.__record_retirement_cleanup_breadcrumb(
                                source_parent, "bounded", "scan_bound", candidate_count=len(retired),
                            )
                            self.logger.warning(
                                "Skipping empty retired-source cleanup in '%s': bounded scan limit reached", source_parent,
                            )
                            return
        except OSError:
            self.__record_retirement_cleanup_breadcrumb(
                source_parent, "skipped", "scan_error", candidate_count=0,
            )
            return
        for claim in retired:
            if os.path.normcase(os.path.abspath(claim)) in excluded_claims:
                continue
            sidecar_path = self.__collision_claim_sidecar_path(claim)
            if os.path.lexists(sidecar_path):
                self.__record_retirement_cleanup_breadcrumb(
                    claim, "skipped", "sidecar", sidecar_present=True,
                )
                continue
            directories: list[str] = []
            try:
                claim_stat = os.lstat(claim)
                reparse_point = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
                if not stat.S_ISDIR(claim_stat.st_mode):
                    self.__record_retirement_cleanup_breadcrumb(claim, "skipped", "not_directory")
                    continue
                if stat.S_ISLNK(claim_stat.st_mode) or \
                        (reparse_point and getattr(claim_stat, "st_file_attributes", 0) & reparse_point):
                    self.__record_retirement_cleanup_breadcrumb(claim, "skipped", "symlink_reparse")
                    continue
                if os.path.ismount(claim) or self.__has_linux_mountpoint_at_or_below(claim):
                    self.__record_retirement_cleanup_breadcrumb(claim, "skipped", "mount")
                    continue
                pending_directories = [claim]
                tree_is_empty = True
                tree_failure_reason = "nonempty"
                while pending_directories:
                    if len(directories) >= _EMPTY_RETIRED_DIRECTORY_TREE_LIMIT:
                        tree_is_empty = False
                        tree_failure_reason = "tree_bound"
                        break
                    directory = pending_directories.pop()
                    directory_stat = os.lstat(directory)
                    if not stat.S_ISDIR(directory_stat.st_mode):
                        tree_is_empty = False
                        tree_failure_reason = "not_directory"
                        break
                    if stat.S_ISLNK(directory_stat.st_mode) or \
                            (reparse_point and getattr(directory_stat, "st_file_attributes", 0) & reparse_point):
                        tree_is_empty = False
                        tree_failure_reason = "symlink_reparse"
                        break
                    if directory_stat.st_dev != claim_stat.st_dev:
                        tree_is_empty = False
                        tree_failure_reason = "cross_device"
                        break
                    if os.path.ismount(directory):
                        tree_is_empty = False
                        tree_failure_reason = "mount"
                        break
                    if self.__has_linux_mountpoint_at_or_below(directory):
                        tree_is_empty = False
                        tree_failure_reason = "mount"
                        break
                    directories.append(directory)
                    for child in os.scandir(directory):
                        child_stat = os.lstat(child.path)
                        if not stat.S_ISDIR(child_stat.st_mode):
                            tree_is_empty = False
                            tree_failure_reason = "nonempty"
                            break
                        if stat.S_ISLNK(child_stat.st_mode) or \
                                (reparse_point and getattr(child_stat, "st_file_attributes", 0) & reparse_point):
                            tree_is_empty = False
                            tree_failure_reason = "symlink_reparse"
                            break
                        if len(directories) + len(pending_directories) >= _EMPTY_RETIRED_DIRECTORY_TREE_LIMIT:
                            tree_is_empty = False
                            tree_failure_reason = "tree_bound"
                            break
                        pending_directories.append(child.path)
                    if not tree_is_empty:
                        break
                if not tree_is_empty:
                    self.__record_retirement_cleanup_breadcrumb(
                        claim,
                        "bounded" if tree_failure_reason == "tree_bound" else "retained",
                        tree_failure_reason,
                        directory_count=len(directories),
                    )
                    continue
                for directory in reversed(directories):
                    if self.__has_linux_mountpoint_at_or_below(claim):
                        raise OSError(errno.EXDEV, "Linux mount appeared during retired-source cleanup", claim)
                    os.rmdir(directory)
                self.__sync_directory_if_supported(source_parent)
                self.__record_retirement_cleanup_breadcrumb(
                    claim, "removed", "empty_tree", directory_count=len(directories),
                )
                self.logger.info("Removed empty retired staging claim '%s' after completed publication", claim)
            except OSError as error:
                # A concurrent writer turns the candidate into retained
                # residue; never retry recursively or remove its content.
                if error.errno == errno.EXDEV:
                    reason = "cross_device"
                elif error.errno in (errno.ENOTEMPTY, errno.EEXIST):
                    reason = "nonempty"
                elif error.errno in (errno.ENOENT, getattr(errno, "ESTALE", errno.ENOENT), errno.EAGAIN):
                    reason = "race"
                else:
                    reason = "rmdir_error"
                self.__record_retirement_cleanup_breadcrumb(
                    claim, "retained", reason, directory_count=len(directories),
                )
                self.logger.warning("Retained private source cleanup claim '%s': %s", claim, error)

    def __recover_collision_claims(
            self, source_directory: str, path_pair_id: Optional[str],
            active_claimed_path: Optional[str] = None,
            mutation_tracker: Optional[_MoveMutationTracker] = None) -> tuple[set[str], bool]:
        """Recover only complete, owned private claims before merge traversal.

        A claim name alone is deliberately never enough to infer a public name.
        Invalid, foreign, or unpaired metadata is retained and excluded from
        publication; exact-token sidecars are reserved private artifacts too.
        """
        artifacts: set[str] = set()
        claims: dict[str, str] = {}
        sidecars: dict[str, str] = {}
        with os.scandir(source_directory) as entries:
            for entry in entries:
                claim_match = re.fullmatch(r"\.seedsync-retire-([0-9a-f]{48})", entry.name)
                sidecar_match = re.fullmatch(r"\.seedsync-retire-([0-9a-f]{48})\.json", entry.name)
                if claim_match is None and sidecar_match is None:
                    continue
                # Do not materialize or sort a directory merely to discover an
                # overflow. The first exact-token artifact past the configured
                # cap retains the whole directory before any claim can publish.
                if len(claims) + len(sidecars) >= _COLLISION_CLAIM_SCAN_LIMIT:
                    self.logger.warning(
                        "Too many private collision claim artifacts in '%s'; retaining them", source_directory,
                    )
                    return artifacts, True
                if claim_match:
                    claims[claim_match.group(1)] = entry.path
                else:
                    assert sidecar_match is not None
                    sidecars[sidecar_match.group(1)] = entry.path
        for token in sorted(set(claims) | set(sidecars)):
            claim = claims.get(token)
            sidecar = sidecars.get(token)
            if claim is not None and claim == active_claimed_path:
                artifacts.add(claim)
                if sidecar:
                    artifacts.add(sidecar)
                continue
            metadata = self.__read_collision_claim_sidecar(sidecar) if sidecar else None
            if claim is None:
                self.logger.warning("Retaining unpaired private collision sidecar '%s'", sidecar)
                artifacts.add(cast(str, sidecar))
                continue
            try:
                if not stat.S_ISREG(os.lstat(claim).st_mode):
                    raise OSError(errno.EINVAL, "claim is not a regular file")
            except OSError:
                self.logger.warning("Retaining unsafe private collision claim '%s'", claim)
                artifacts.add(claim)
                if sidecar:
                    artifacts.add(sidecar)
                continue
            if metadata is None:
                self.logger.warning("Retaining private collision claim '%s' without valid ownership sidecar", claim)
                artifacts.add(claim)
                if sidecar:
                    artifacts.add(sidecar)
                continue
            original_basename, owner = metadata
            original = self.__safe_merge_child(source_directory, original_basename)
            if original is None or owner != path_pair_id:
                self.logger.warning("Retaining private collision claim '%s' with foreign or unsafe ownership", claim)
                artifacts.update((claim, cast(str, sidecar)))
                continue
            try:
                self.__restore_collision_source(claim, original, sidecar, owner, mutation_tracker)
                self.__sync_directory_if_supported(source_directory)
                self.__remove_collision_claim_sidecar(sidecar, mutation_tracker)
            except OSError as error:
                self.logger.warning("Retaining private collision claim '%s': restore failed: %s", claim, error)
                artifacts.update((claim, cast(str, sidecar)))
        return artifacts, False

    def __restore_collision_source(
            self, claim: str, original: str, sidecar: Optional[str], owner: Optional[str],
            mutation_tracker: Optional[_MoveMutationTracker] = None,
            *, claim_diagnostic: Optional[Callable[..., None]] = None) -> None:
        """Restore an owned regular claim without replacing a public name.

        Rename or link changes ctime; every other identity field must survive
        that operation. A crash after link creation leaves both names; only
        this exact owned inode may complete that interrupted restoration.
        There is deliberately no copy or ordinary public-rename fallback.
        """
        if sidecar != self.__collision_claim_sidecar_path(claim) or \
                os.path.dirname(claim) != os.path.dirname(original) or \
                self.__read_collision_claim_sidecar(sidecar) != (os.path.basename(original), owner):
            raise OSError(errno.EAGAIN, "collision claim ownership changed")
        sidecar_signature = self.__collision_signature(sidecar)
        before = self.__collision_signature(claim)
        if type(before[0]) is not int or type(before[1]) is not int or before[1] <= 0:
            raise OSError(errno.EAGAIN, "collision claim identity is unavailable")
        stable_before = before[:4] + before[5:]
        renamed = False
        if os.path.lexists(original):
            # An occupied foreign inode is never touched. The same inode is
            # the durable intermediate state of our earlier exclusive link.
            if self.__collision_signature(original)[:2] != before[:2]:
                raise FileExistsError(errno.EEXIST, "collision restore destination is occupied")
        else:
            try:
                self.__rename_no_replace(claim, original)
                renamed = True
                if mutation_tracker is not None:
                    mutation_tracker.mutated()
            except OSError as error:
                if not self.__is_no_replace_capability_error(error):
                    raise
                if not self.__collision_stat_signatures_match(self.__collision_signature(claim), before) or \
                        not self.__collision_stat_signatures_match(
                            self.__collision_signature(sidecar), sidecar_signature):
                    raise OSError(errno.EAGAIN, "collision claim changed before restore fallback")
                os.link(claim, original, follow_symlinks=False)
                if mutation_tracker is not None:
                    mutation_tracker.mutated()
        current_claim = self.__collision_signature(claim) if not renamed else None
        current_original = self.__collision_signature(original)
        if (current_claim is not None and current_claim[:4] + current_claim[5:] != stable_before) or \
                current_original[:4] + current_original[5:] != stable_before or \
                not self.__collision_stat_signatures_match(
                    self.__collision_signature(sidecar), sidecar_signature):
            raise OSError(errno.EAGAIN, "collision claim changed during restore")
        try:
            if claim_diagnostic is not None:
                claim_diagnostic("restore_sync")
        except Exception:
            pass
        self.__sync_directory_if_supported(os.path.dirname(original))
        # Keep the private name and sidecar if synchronization or identity
        # validation fails. No public replacement is removed by this cleanup.
        if (current_claim is not None and not self.__collision_stat_signatures_match(
                    self.__collision_signature(claim), current_claim)) or \
                not self.__collision_stat_signatures_match(self.__collision_signature(original), current_original) or \
                not self.__collision_stat_signatures_match(
                    self.__collision_signature(sidecar), sidecar_signature):
            raise OSError(errno.EAGAIN, "collision claim changed before restore cleanup")
        if not renamed:
            os.unlink(claim)
            if mutation_tracker is not None:
                mutation_tracker.mutated()
            self.__sync_directory_if_supported(os.path.dirname(original))

    def __claim_collision_source(
            self, source: str, mutation_tracker: Optional[_MoveMutationTracker] = None,
            *, claim_diagnostic: Optional[Callable[..., None]] = None,
    ) -> str:
        step = "reserve"

        def mark(value: str, error: Optional[Exception] = None, **outcomes) -> None:
            nonlocal step
            step = value
            try:
                if claim_diagnostic is not None:
                    claim_diagnostic(value, error, **outcomes)
            except Exception:
                pass

        mark("reserve")
        source_parent = os.path.dirname(source)
        for _ in range(16):
            claimed_path = os.path.join(source_parent, ".seedsync-retire-" + secrets.token_hex(24))
            sidecar_path = self.__collision_claim_sidecar_path(claimed_path)
            if not os.path.lexists(claimed_path) and not os.path.lexists(sidecar_path):
                break
        else:
            raise OSError(errno.EEXIST, "could not reserve private collision claim", source)
        mark("sidecar_create")
        self.__write_collision_claim_sidecar(
            sidecar_path, os.path.basename(source), getattr(self, "_Controller__collision_claim_path_pair_id", None),
            mutation_tracker,
        )
        try:
            mark("claim_rename")
            before = self.__collision_signature(source)
            sidecar_signature = self.__collision_signature(sidecar_path)
            try:
                self.__rename_no_replace(source, claimed_path)
            except OSError as error:
                if not self.__is_no_replace_capability_error(error):
                    raise
                if type(before[0]) is not int or type(before[1]) is not int or before[1] <= 0 or \
                        os.path.lexists(claimed_path) or \
                        not self.__collision_stat_signatures_match(self.__collision_signature(source), before) or \
                        not self.__collision_stat_signatures_match(
                            self.__collision_signature(sidecar_path), sidecar_signature):
                    raise OSError(errno.EAGAIN, "collision source changed before private claim")
                # This nonce sibling is private, with an exclusively created
                # ownership sidecar. As in retired-source cleanup, an external
                # noncooperating writer can race the rename; it is not kernel
                # no-clobber equivalence. Retain any mismatched moved object.
                os.rename(source, claimed_path)
            if mutation_tracker is not None:
                mutation_tracker.mutated()
            mark("claim_sync")
            self.__sync_directory_if_supported(source_parent)
            after = self.__collision_signature(claimed_path)
            if after[:4] + after[5:] != before[:4] + before[5:]:
                raise OSError(errno.EAGAIN, "collision source changed during private claim")
        except Exception as error:
            mark(step, error)
            if os.path.lexists(claimed_path):
                # Moved data must retain its durable recovery authority even
                # when identity validation or parent synchronization failed.
                raise
            mark("sidecar_cleanup", cleanup="pending")
            try:
                self.__remove_collision_claim_sidecar(sidecar_path, mutation_tracker)
            except Exception as cleanup_error:
                mark("sidecar_cleanup", cleanup_error, cleanup="failed")
                raise
            mark("sidecar_cleanup", cleanup="completed")
            raise
        return claimed_path

    def __claim_and_compare_collision_leaf(
            self, source: str, destination: str, path_pair_id: Optional[str] = None,
            mutation_tracker: Optional[_MoveMutationTracker] = None,
            *, expected_source_signature: Optional[tuple] = None,
            expected_destination_signature: Optional[tuple] = None,
            claim_diagnostic: Optional[Callable[..., None]] = None,
    ) -> str:
        step = "not_started"

        def mark(value: str, error: Optional[Exception] = None, **outcomes) -> None:
            nonlocal step
            step = value
            try:
                if claim_diagnostic is not None:
                    claim_diagnostic(value, error, **outcomes)
            except Exception:
                pass

        if not hasattr(self, "_Controller__collision_compare_lock"):
            self.__collision_compare_lock = Lock()
            self.__collision_compare_executor = None
            self.__collision_compare_future = None
            self.__collision_compare_key = None
            self.__collision_compare_result = None
            self.__collision_compare_claim = None
            self.__collision_compare_cancel_event = None
        with self.__collision_compare_lock:
            if self.__collision_compare_future is not None or self.__collision_compare_claim is not None:
                mark("busy")
                return "pending"
            mark("preclaim_source")
            if expected_source_signature is not None and not self.__collision_stat_signatures_match(
                    self.__collision_signature(source), expected_source_signature):
                raise OSError(errno.EAGAIN, "collision source changed before claim")
            mark("preclaim_destination")
            if expected_destination_signature is not None and not self.__collision_stat_signatures_match(
                    self.__collision_signature(destination), expected_destination_signature):
                raise OSError(errno.EAGAIN, "collision destination changed before claim")
            self.__collision_claim_path_pair_id = path_pair_id
            try:
                if claim_diagnostic is None:
                    claimed_source = self.__claim_collision_source(source, mutation_tracker)
                else:
                    claimed_source = self.__claim_collision_source(
                        source, mutation_tracker, claim_diagnostic=claim_diagnostic,
                    )
            finally:
                self.__collision_claim_path_pair_id = None
            sidecar_path = self.__collision_claim_sidecar_path(claimed_source)
            try:
                mark("postclaim_source")
                source_signature = self.__collision_signature(claimed_source)
                mark("postclaim_destination")
                destination_signature = self.__collision_signature(destination)
                # Claim rename changes ctime. All other source identity fields
                # must still be those authorized by the root batch snapshot.
                mark("postclaim_source_validation")
                if expected_source_signature is not None and \
                        source_signature[:4] + source_signature[5:] != \
                        expected_source_signature[:4] + expected_source_signature[5:]:
                    raise OSError(errno.EAGAIN, "collision source changed during claim")
                mark("postclaim_destination_validation")
                if expected_destination_signature is not None and not self.__collision_stat_signatures_match(
                        destination_signature, expected_destination_signature):
                    raise OSError(errno.EAGAIN, "collision destination changed during claim")
            except OSError as error:
                mark(step, error)
                try:
                    mark("restore_rename", restore="pending")
                    self.__restore_collision_source(
                        claimed_source, source, sidecar_path, path_pair_id, mutation_tracker,
                        claim_diagnostic=mark,
                    )
                    mark("restore_sync")
                    self.__sync_directory_if_supported(os.path.dirname(source))
                    mark("restore_sync", restore="completed")
                    mark("sidecar_cleanup", cleanup="pending")
                    self.__remove_collision_claim_sidecar(sidecar_path, mutation_tracker)
                    mark("sidecar_cleanup", cleanup="completed")
                except OSError as restore_error:
                    if step == "sidecar_cleanup":
                        mark(step, restore_error, cleanup="failed")
                    else:
                        mark(step, restore_error, restore="failed")
                    self.logger.error(
                        "Retained collision claim '%s' for '%s' versus '%s': %s",
                        claimed_source, source, destination, restore_error,
                    )
                raise
            mark("cache_key")
            key = self.__collision_cache_key(source, destination, source_signature, destination_signature)
            owner_file_id = mutation_tracker.file_id if mutation_tracker is not None and \
                isinstance(mutation_tracker.file_id, str) else None
            claim = self.__collision_compare_claim = (
                source, claimed_source, destination, key, sidecar_path, path_pair_id, owner_file_id,
            )
            self.__collision_compare_key = None
            self.__collision_compare_result = None
            self.__collision_compare_cancel_event = Event()
            cancel_event = self.__collision_compare_cancel_event
            compare_epoch = getattr(self, "_Controller__collision_compare_epoch", 0)
            mark("executor_create")
            if self.__collision_compare_executor is None:
                self.__collision_compare_executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="seedsync-collision")
            mark("executor_submit")
            self.__collision_compare_future = self.__collision_compare_executor.submit(
                Controller.__compare_collision_leaf_job,
                claimed_source, destination, source_signature, destination_signature,
                cancel_event,
            )
            mark("executor_callbacks")
            self.__collision_compare_future.add_done_callback(lambda _future: self.wake_process())
            self.__collision_compare_future.add_done_callback(
                lambda completed_future: self.__restore_cancelled_collision_claim(
                    completed_future,
                    source,
                    claimed_source,
                    destination,
                    cancel_event,
                    compare_epoch,
                    sidecar_path,
                    expected_claim=claim,
                )
            )
            return "pending"

    def __restore_cancelled_collision_claim(
            self, completed_future: Optional[Future], original_source: str, claimed_source: str,
            destination: str, cancel_event: Event, compare_epoch: int,
            sidecar_path: Optional[str] = None, *, expected_claim: Optional[tuple] = None) -> None:
        """Return a cancelled private claim without blocking controller exit."""
        if not cancel_event.is_set():
            return
        if not hasattr(self, "_Controller__collision_compare_lock"):
            self.__collision_compare_lock = Lock()
        with self.__collision_compare_lock:
            owns_current_generation = getattr(self, "_Controller__collision_compare_epoch", 0) == compare_epoch
            if not owns_current_generation:
                # A stale worker has no authority over a remapped generation.
                # Keep its durable pair private for owner-aware merge recovery.
                return
            current_claim = getattr(self, "_Controller__collision_compare_claim", None)
            if expected_claim is not None and current_claim is not expected_claim:
                return
            expected_source = None
            if expected_claim is not None:
                key = expected_claim[3]
                if not isinstance(key, tuple) or len(key) != 4 or not isinstance(key[2], tuple) or len(key[2]) != 6:
                    return
                expected_source = key[2]
            if completed_future is not None:
                try:
                    completed_future.result()
                except Exception:
                    pass
            try:
                owner = current_claim[5] if current_claim is not None and len(current_claim) > 5 else None
                if expected_source is not None:
                    claimed_identity = self.__collision_signature(claimed_source)
                    if claimed_identity[:2] != expected_source[:2]:
                        raise OSError(errno.EAGAIN, "collision claim source identity changed")
                self.__restore_collision_source(claimed_source, original_source, sidecar_path, owner)
                self.__sync_directory_if_supported(os.path.dirname(original_source))
                self.__remove_collision_claim_sidecar(sidecar_path)
                current_claim = getattr(self, "_Controller__collision_compare_claim", None)
                if current_claim is not None and current_claim[1] == claimed_source:
                    self.__collision_compare_future = None
                    self.__collision_compare_claim = None
                    self.__collision_compare_key = None
                    self.__collision_compare_result = None
                    self.__collision_compare_cancel_event = None
            except OSError as restore_error:
                returned = os.path.lexists(original_source) and not os.path.lexists(claimed_source)
                if returned and expected_source is not None:
                    try:
                        returned = self.__verify_returned_collision_claim(
                            original_source, claimed_source, sidecar_path, owner, expected_source,
                        )
                    except OSError:
                        returned = False
                if returned:
                    self.__collision_compare_future = None
                    self.__collision_compare_claim = None
                    self.__collision_compare_key = None
                    self.__collision_compare_result = None
                    self.__collision_compare_cancel_event = None
                    return
                self.logger.error(
                    "Retained cancelled collision claim '%s' for '%s' versus '%s': %s",
                    claimed_source, original_source, destination, restore_error,
                )

    def __verify_returned_collision_claim(
            self, original: str, claimed: str, sidecar: Optional[str], owner: Optional[str],
            expected: tuple[int, int, int, int, int, int],
    ) -> bool:
        # A previous restore may have renamed the source before its directory
        # sync failed. Only its exact stable identity authorizes completion.
        original_signature = self.__collision_signature(original)
        if original_signature[:4] + original_signature[5:] != expected[:4] + expected[5:]:
            return False
        if sidecar != self.__collision_claim_sidecar_path(claimed):
            return False
        sidecar_signature = None
        if os.path.lexists(sidecar):
            sidecar_signature = self.__collision_signature(sidecar)
            if self.__read_collision_claim_sidecar(sidecar) != (os.path.basename(original), owner):
                return False
        self.__sync_directory_if_supported(os.path.dirname(original))
        if os.path.lexists(claimed) or self.__collision_signature(original) != original_signature:
            return False
        if sidecar_signature is not None:
            if self.__collision_signature(sidecar) != sidecar_signature:
                return False
            self.__remove_collision_claim_sidecar(sidecar)
        elif os.path.lexists(sidecar):
            return False
        return True

    def __settle_collision_claim_for_tree(
            self, source_root: str, destination_root: str,
            mutation_tracker: Optional[_MoveMutationTracker] = None,
    ) -> Optional[str]:
        claim = getattr(self, "_Controller__collision_compare_claim", None)
        if claim is None:
            return None
        original_source, claimed_source, destination, _ = claim[:4]
        sidecar_path = claim[4] if len(claim) > 4 else None
        if not self.__path_is_within(original_source, source_root) or \
                not self.__path_is_within(destination, destination_root):
            return None
        with self.__collision_compare_lock:
            future = self.__collision_compare_future
            if future is not None and not future.done():
                return "pending"
            try:
                outcome, source_signature, destination_signature = future.result() if future is not None else (
                    "error", self.__collision_signature(claimed_source), self.__collision_signature(destination),
                )
            except Exception:
                outcome, source_signature, destination_signature = "error", None, None
            self.__collision_compare_future = None
            if outcome == "equal" and source_signature is not None and destination_signature is not None:
                try:
                    if not self.__collision_stat_signatures_match(
                            self.__collision_signature(claimed_source), source_signature,
                    ) or not self.__collision_stat_signatures_match(
                            self.__collision_signature(destination), destination_signature,
                    ):
                        outcome = "changed"
                    else:
                        os.unlink(claimed_source)
                        if mutation_tracker is not None:
                            mutation_tracker.mutated()
                        self.__sync_directory_if_supported(os.path.dirname(claimed_source))
                        self.__remove_collision_claim_sidecar(sidecar_path, mutation_tracker)
                        self.__collision_compare_claim = None
                        self.__collision_compare_key = None
                        self.__collision_compare_result = None
                        return "equal"
                except OSError:
                    outcome = "changed"
            try:
                owner = claim[5] if len(claim) > 5 else None
                self.__restore_collision_source(
                    claimed_source, original_source, sidecar_path, owner, mutation_tracker,
                )
                self.__sync_directory_if_supported(os.path.dirname(original_source))
                self.__remove_collision_claim_sidecar(sidecar_path, mutation_tracker)
                restored_signature = self.__collision_signature(original_source)
                current_destination_signature = self.__collision_signature(destination)
                if outcome in ("mismatch", "error", "over_budget"):
                    self.__collision_compare_key = self.__collision_cache_key(
                        original_source, destination, restored_signature, current_destination_signature,
                    )
                    self.__collision_compare_result = outcome
                else:
                    self.__collision_compare_key = None
                    self.__collision_compare_result = None
                self.__collision_compare_claim = None
                return "terminal" if outcome in ("mismatch", "error", "over_budget") else "retry"
            except OSError as restore_error:
                self.logger.error(
                    "Retained collision claim '%s' for '%s' versus '%s': %s",
                    claimed_source, original_source, destination, restore_error,
                )
                self.__collision_compare_claim = None
                self.__collision_compare_key = None
                self.__collision_compare_result = None
                return "failed"

    def __shutdown_collision_compare_worker(self) -> None:
        if not hasattr(self, "_Controller__collision_compare_lock"):
            self.__collision_compare_lock = Lock()
        with self.__collision_compare_lock:
            executor = getattr(self, "_Controller__collision_compare_executor", None)
            cancel_event = getattr(self, "_Controller__collision_compare_cancel_event", None)
            claim = getattr(self, "_Controller__collision_compare_claim", None)
            future = getattr(self, "_Controller__collision_compare_future", None)
            if cancel_event is not None:
                cancel_event.set()
            # Do not clear a running claim here.  Its callback holds the same
            # lock and either restores under this generation (ordinary exit)
            # or is fenced by reset's subsequent epoch change.
            settle_now = claim is not None and (future is None or future.done())
        if settle_now:
            original_source, claimed_source, destination, _ = claim[:4]
            sidecar_path = claim[4] if len(claim) > 4 else None
            restore_event = cancel_event if cancel_event is not None else Event()
            restore_event.set()
            self.__restore_cancelled_collision_claim(
                future,
                original_source, claimed_source, destination,
                restore_event,
                getattr(self, "_Controller__collision_compare_epoch", 0), sidecar_path,
                expected_claim=claim,
            )
        if executor is not None:
            executor.shutdown(wait=False, cancel_futures=True)
        with self.__collision_compare_lock:
            self.__collision_compare_executor = None
            if claim is None or settle_now:
                self.__collision_compare_future = None
                self.__collision_compare_key = None
                self.__collision_compare_result = None
                self.__collision_compare_claim = None
                self.__collision_compare_cancel_event = None

    def _has_active_collision_comparison(self, name: str, path_pair_id: Optional[str] = None) -> bool:
        claim = getattr(self, "_Controller__collision_compare_claim", None)
        if claim is None:
            return False
        resolved = self.__resolve_safe_final_move_paths(name, path_pair_id)
        return resolved is not None and self.__path_is_within(claim[0], resolved[2])

    has_active_collision_compare = _has_active_collision_comparison

    def __cancel_and_settle_collision_claim_for_refresh(self) -> bool:
        """Restore any active claim before path-pair roots can be remapped."""
        claim = getattr(self, "_Controller__collision_compare_claim", None)
        if claim is None:
            return True
        original_source, claimed_source, destination, _ = claim[:4]
        sidecar_path = claim[4] if len(claim) > 4 else None
        cancel_event = getattr(self, "_Controller__collision_compare_cancel_event", None)
        future = getattr(self, "_Controller__collision_compare_future", None)
        if cancel_event is not None:
            cancel_event.set()
        if future is not None:
            try:
                future.result(timeout=5)
            except TimeoutError:
                self.logger.error(
                    "Deferring path-pair refresh while collision claim '%s' for '%s' is still active",
                    claimed_source, original_source,
                )
                return False
            except Exception:
                pass
        with self.__collision_compare_lock:
            current_claim = getattr(self, "_Controller__collision_compare_claim", None)
            if current_claim is not claim:
                return current_claim is None
            try:
                if os.path.lexists(claimed_source):
                    owner = claim[5] if len(claim) > 5 else None
                    self.__restore_collision_source(claimed_source, original_source, sidecar_path, owner)
                    self.__sync_directory_if_supported(os.path.dirname(original_source))
                if os.path.lexists(original_source) and not os.path.lexists(claimed_source):
                    self.__remove_collision_claim_sidecar(sidecar_path)
            except OSError as restore_error:
                if os.path.lexists(original_source) and not os.path.lexists(claimed_source):
                    self.__collision_compare_future = None
                    self.__collision_compare_claim = None
                    self.__collision_compare_key = None
                    self.__collision_compare_result = None
                    self.__collision_compare_cancel_event = None
                    return True
                self.logger.error(
                    "Deferring path-pair refresh; retained collision claim '%s' for '%s' versus '%s': %s",
                    claimed_source, original_source, destination, restore_error,
                )
                return False
            self.__collision_compare_future = None
            self.__collision_compare_claim = None
            self.__collision_compare_key = None
            self.__collision_compare_result = None
            self.__collision_compare_cancel_event = None
            return True

    @staticmethod
    def __same_path_identity(path: str, expected: os.stat_result) -> bool:
        """Check that a published path still names the object we created."""
        try:
            return os.path.samestat(os.lstat(path), expected)
        except FileNotFoundError:
            return False

    @staticmethod
    def __reject_nested_mounts_or_reparse_points(path: str, *, ignored_private_directory: Optional[str] = None) -> None:
        """Fail closed before recursively copying or deleting a directory."""
        root_stat = os.lstat(path)
        reparse_point = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
        root_attributes = getattr(root_stat, "st_file_attributes", 0)
        if reparse_point and root_attributes & reparse_point:
            raise OSError(errno.EXDEV, "reparse point staging root", path)
        if not stat.S_ISDIR(root_stat.st_mode) or stat.S_ISLNK(root_stat.st_mode):
            return
        root_path = os.path.normcase(os.path.abspath(path))
        if sys.platform.startswith("linux"):
            try:
                mount_points = Controller.__linux_mountinfo_mountpoints()
            except (OSError, ValueError) as error:
                raise OSError(getattr(error, "errno", None) or errno.EIO,
                              "could not inspect Linux mount boundaries", path) from error
            for mount_point in mount_points:
                normalized_mount = os.path.normcase(os.path.abspath(mount_point))
                if ignored_private_directory is not None and Controller.__path_is_within(normalized_mount, ignored_private_directory):
                    continue
                try:
                    nested = os.path.commonpath([root_path, normalized_mount]) == root_path
                except ValueError:
                    nested = False
                if nested and normalized_mount != root_path:
                    raise OSError(errno.EXDEV, "nested Linux mount in staging tree", mount_point)

        def visit(candidate: str) -> None:
            with os.scandir(candidate) as entries:
                for entry in entries:
                    if entry.path == ignored_private_directory:
                        continue
                    child_stat = os.lstat(entry.path)
                    attributes = getattr(child_stat, "st_file_attributes", 0)
                    if reparse_point and attributes & reparse_point:
                        raise OSError(errno.EXDEV, "reparse point in staging tree", entry.path)
                    if stat.S_ISDIR(child_stat.st_mode) and not stat.S_ISLNK(child_stat.st_mode):
                        if child_stat.st_dev != root_stat.st_dev or os.path.ismount(entry.path):
                            raise OSError(errno.EXDEV, "nested mount in staging tree", entry.path)
                        visit(entry.path)

        visit(path)

    @staticmethod
    def __linux_mountinfo_roots() -> list[tuple[str, str, str]]:
        """Read each mount's device, filesystem-relative root and mount point."""
        escape_values = {"040": " ", "011": "\t", "012": "\n", "134": "\\"}

        def decode_mountinfo_path(value: str) -> str:
            return re.sub(r"\\(040|011|012|134)", lambda match: escape_values[match.group(1)], value)

        roots = []
        with open("/proc/self/mountinfo", encoding="utf-8") as mountinfo:
            for line in mountinfo:
                fields = line.rstrip("\n").split(" ")
                if len(fields) < 6:
                    raise ValueError("malformed /proc/self/mountinfo entry")
                roots.append((fields[2], decode_mountinfo_path(fields[3]), decode_mountinfo_path(fields[4])))
        return roots

    @staticmethod
    def __linux_mountinfo_mountpoints() -> List[str]:
        """Read Linux mount points, preserving kernel mountinfo path escapes."""
        return [point for _, _, point in Controller.__linux_mountinfo_roots()]

    @staticmethod
    def __has_linux_mountpoint_at_or_below(path: str) -> bool:
        """Fail closed for cleanup when Linux mountinfo names this tree.

        ``os.path.ismount`` cannot reliably see same-device bind mounts.
        Unlike publication's nested-mount check, cleanup rejects a mount at
        the claim root too because no external mounted tree is disposable.
        """
        if not sys.platform.startswith("linux"):
            return False
        root = os.path.normcase(os.path.abspath(path))
        try:
            for mount_point in Controller.__linux_mountinfo_mountpoints():
                candidate = os.path.normcase(os.path.abspath(mount_point))
                try:
                    if os.path.commonpath([root, candidate]) == root:
                        return True
                except ValueError:
                    continue
        except (OSError, ValueError) as error:
            raise OSError(getattr(error, "errno", None) or errno.EIO,
                          "could not inspect Linux mount boundaries", path) from error
        return False

    @staticmethod
    def __sync_publish_temporary(path: str) -> None:
        """Flush copied regular files before their names become final targets."""
        def sync_file(file_path: str) -> None:
            # Windows requires a writable descriptor for fsync even though the
            # copied temporary file is not modified here.  Private temporary
            # files are synced before their source mode is copied onto them.
            flags = os.O_RDWR if os.name == "nt" else os.O_RDONLY
            if hasattr(os, "O_NOFOLLOW"):
                flags |= os.O_NOFOLLOW
            fd = os.open(file_path, flags)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)

        path_stat = os.lstat(path)
        if stat.S_ISREG(path_stat.st_mode):
            sync_file(path)
            return
        if not stat.S_ISDIR(path_stat.st_mode):
            return
        for root, _directories, file_names in os.walk(path):
            for file_name in file_names:
                candidate = os.path.join(root, file_name)
                if stat.S_ISREG(os.lstat(candidate).st_mode):
                    sync_file(candidate)

    @staticmethod
    def __sync_directory_if_supported(path: str) -> None:
        """Flush a directory entry where the platform exposes directory fsync."""
        if os.name == "nt":
            return
        flags = os.O_RDONLY
        if hasattr(os, "O_DIRECTORY"):
            flags |= os.O_DIRECTORY
        try:
            fd = os.open(path, flags)
        except OSError as error:
            if Controller.__is_no_replace_capability_error(error):
                return
            raise
        try:
            try:
                os.fsync(fd)
            except OSError as error:
                if not Controller.__is_no_replace_capability_error(error):
                    raise
        finally:
            os.close(fd)

    @classmethod
    def __copy_to_publish_temporary(
            cls, src: str, destination_parent: str,
            mutation_tracker: Optional[_MoveMutationTracker] = None,
            destination_path: Optional[str] = None,
    ) -> Tuple[str, Optional[str]]:
        """Copy src to a private destination-side path without following links."""
        def record_copy_phase(
                phase: str, operation: str, temporary_path: Optional[str],
                residue_path: Optional[str] = None,
                copy_metrics: Optional[dict[str, int]] = None,
        ) -> None:
            if mutation_tracker is not None:
                mutation_tracker.record_publication(
                    phase, operation, "temporary",
                    source_path=src,
                    temporary_path=temporary_path,
                    destination_parent_path=destination_parent,
                    destination_path=destination_path,
                    temporary_created=True,
                    residue_path=residue_path,
                    copy_metrics=copy_metrics,
                )

        source_stat = os.lstat(src)
        if stat.S_ISDIR(source_stat.st_mode):
            cls.__reject_nested_mounts_or_reparse_points(src)
            temporary_root = tempfile.mkdtemp(prefix=".seedsync-publish-", dir=destination_parent)
            temporary_path = os.path.join(temporary_root, "payload")
            record_copy_phase(
                "temporary_reserved", "reserve", temporary_path,
                residue_path=temporary_root,
            )
            try:
                record_copy_phase(
                    "copy_start", "copy", temporary_path,
                    residue_path=temporary_root,
                )
                shutil.copytree(src, temporary_path, symlinks=True, copy_function=cls.__copy_regular_file_to_temporary)
                record_copy_phase("copy_complete", "copy", temporary_path)
            except BaseException:
                shutil.rmtree(temporary_root, ignore_errors=True)
                raise
            return temporary_path, temporary_root

        fd, temporary_path = tempfile.mkstemp(prefix=".seedsync-publish-", dir=destination_parent)
        os.close(fd)
        record_copy_phase("temporary_reserved", "reserve", temporary_path)
        try:
            record_copy_phase("copy_start", "copy", temporary_path)
            if stat.S_ISLNK(source_stat.st_mode):
                os.unlink(temporary_path)
                os.symlink(os.readlink(src), temporary_path)
            elif stat.S_ISREG(source_stat.st_mode):
                metrics_callback = None
                if mutation_tracker is not None and mutation_tracker.publication_diagnostics_enabled():
                    metrics_callback = lambda metrics: record_copy_phase(
                        "copy_complete", "copy", temporary_path, copy_metrics=metrics,
                    )
                cls.__copy_regular_file_to_temporary(
                    src, temporary_path,
                    mutation_tracker=mutation_tracker,
                    destination_path=destination_path,
                    metrics_callback=metrics_callback,
                )
                if metrics_callback is None:
                    record_copy_phase("copy_complete", "copy", temporary_path)
            else:
                raise OSError(errno.ENOTSUP, "unsupported staging source type", src)
            if not stat.S_ISREG(source_stat.st_mode):
                record_copy_phase("copy_complete", "copy", temporary_path)
        except BaseException:
            try:
                os.unlink(temporary_path)
            except FileNotFoundError:
                pass
            raise
        return temporary_path, None

    @classmethod
    def __copy_regular_file_to_temporary(
            cls, src: str, dst: str, *,
            mutation_tracker: Optional[_MoveMutationTracker] = None,
            destination_path: Optional[str] = None,
            metrics_callback: Optional[Callable[[Optional[dict[str, int]]], None]] = None,
            follow_source_descriptor: bool = False,
    ) -> str:
        """Copy and flush private content before source permissions are copied."""
        if not callable(metrics_callback) or mutation_tracker is None or \
                not mutation_tracker.publication_diagnostics_enabled():
            shutil.copyfile(src, dst, follow_symlinks=follow_source_descriptor)
            cls.__sync_publish_temporary(dst)
            shutil.copystat(src, dst, follow_symlinks=follow_source_descriptor)
            return dst

        operations = (
            ("copy", "copy_bytes_ns", lambda: shutil.copyfile(src, dst, follow_symlinks=False)),
            ("sync", "temporary_fsync_ns", lambda: cls.__sync_publish_temporary(dst)),
            ("metadata", "metadata_copy_ns", lambda: shutil.copystat(src, dst, follow_symlinks=False)),
        )
        metrics: dict[str, int] = {}
        timing_enabled = True

        def record_failure(operation: str, error: BaseException) -> None:
            if mutation_tracker is None:
                return
            try:
                mutation_tracker.record_publication(
                    "copy_failure", operation, "temporary", error,
                    source_path=src, temporary_path=dst,
                    destination_parent_path=os.path.dirname(dst),
                    destination_path=destination_path, temporary_created=True,
                )
            except Exception:
                pass

        for operation, metric_name, action in operations:
            started_ns = None
            if timing_enabled:
                try:
                    started_ns = time.perf_counter_ns()
                except Exception:
                    timing_enabled = False
                    metrics.clear()
            try:
                action()
            except BaseException as error:
                record_failure(operation, error)
                raise
            if started_ns is None:
                continue
            try:
                elapsed_ns = time.perf_counter_ns() - started_ns
            except Exception:
                timing_enabled = False
                metrics.clear()
                started_ns = None
            if started_ns is not None and type(elapsed_ns) is int and \
                    0 <= elapsed_ns <= 9_223_372_036_854_775_807:
                metrics[metric_name] = elapsed_ns
            elif started_ns is not None:
                timing_enabled = False
                metrics.clear()
        if callable(metrics_callback):
            try:
                metrics_callback(metrics if timing_enabled and len(metrics) == 3 else None)
            except Exception:
                pass
        return dst

    @staticmethod
    def __apply_owned_metadata(file_descriptor: int, source_stat: os.stat_result) -> None:
        """Apply metadata only through an owned descriptor, never a public path."""
        if os.name == "nt" or not hasattr(os, "fchmod"):
            return
        os.fchmod(file_descriptor, stat.S_IMODE(source_stat.st_mode))
        try:
            os.utime(file_descriptor, ns=(source_stat.st_atime_ns, source_stat.st_mtime_ns))
        except (AttributeError, NotImplementedError, TypeError, ValueError):
            # Some platforms do not expose fd-based utime.  Keep restrictive
            # creation metadata rather than race a public pathname.
            pass

    @classmethod
    def __publish_regular_file_exclusively(
            cls, temporary_path: str, dst: str,
            mutation_tracker: Optional[_MoveMutationTracker] = None,
            automatic_move_boundary: Optional[object] = None,
            *, expected_manifest: Optional[TreeManifest] = None,
    ) -> None:
        """Copy a temporary regular file with O_EXCL and verify its identity."""
        if getattr(automatic_move_boundary, "requires_atomic_publication", False) is True:
            raise _MovePublicationDeferred()
        if expected_manifest is None:
            expected_manifest = publication_tree_manifest(temporary_path)
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
        if hasattr(os, "O_BINARY"):
            flags |= os.O_BINARY
        fd: Optional[int] = None

        def reserve_destination() -> None:
            nonlocal fd
            fd = os.open(dst, flags, 0o600)

        if automatic_move_boundary is None:
            reserve_destination()
        elif automatic_move_boundary.publish_no_replace(reserve_destination) is not True:
            raise _MovePublicationDeferred()
        if fd is None:
            raise OSError(errno.EIO, "exclusive destination reservation did not return a descriptor", dst)
        if mutation_tracker is not None:
            mutation_tracker.mutated()
        published_stat = os.fstat(fd)
        try:
            with open(temporary_path, "rb") as source, os.fdopen(fd, "wb", closefd=False) as target:
                shutil.copyfileobj(source, target)
                target.flush()
                os.fsync(target.fileno())
            cls.__apply_owned_metadata(fd, os.lstat(temporary_path))
            if not cls.__same_path_identity(dst, published_stat):
                raise OSError(errno.EAGAIN, "final target changed during publication", dst)
            cls.__sync_directory_if_supported(os.path.dirname(dst))
            if not cls.__same_path_identity(dst, published_stat):
                raise OSError(errno.EAGAIN, "final target changed during publication", dst)
            if publication_tree_manifest(dst) != expected_manifest:
                raise OSError(errno.EAGAIN, "final target changed during publication", dst)
            if mutation_tracker is not None:
                try:
                    final_fd_stat = os.fstat(fd)
                    mutation_tracker.capture_regular_destination(
                        dst, final_fd_stat)
                except Exception:
                    pass
        except BaseException:
            # Retain a partial destination rather than unlinking a pathname
            # that an external process could have replaced after our check.
            raise
        finally:
            os.close(fd)

    @classmethod
    def __publish_temporary_directory(
            cls, temporary_path: str, dst: str,
            mutation_tracker: Optional[_MoveMutationTracker] = None,
            automatic_move_boundary: Optional[object] = None,
            *, expected_manifest: Optional[TreeManifest] = None,
    ) -> None:
        """Materialize a private directory through exclusive entries.

        No portable system call atomically renames a directory without replacing
        an existing destination.  Reserving the final directory with mkdir is
        no-clobber; if publication later fails the complete source is retained.
        The reserved partial directory is deliberately not removed because a
        concurrent writer could have added entries that do not belong to us.
        """
        if expected_manifest is None:
            expected_manifest = publication_tree_manifest(temporary_path)
        temporary_stat = os.lstat(temporary_path)
        reserve_directory = lambda: os.mkdir(dst, 0o700)
        if automatic_move_boundary is None:
            reserve_directory()
        elif automatic_move_boundary.publish_no_replace(reserve_directory) is not True:
            raise _MovePublicationDeferred()
        if mutation_tracker is not None:
            mutation_tracker.mutated()
        published_stat = os.lstat(dst)
        directory_fd: Optional[int] = None
        try:
            if os.name != "nt" and hasattr(os, "fchmod"):
                directory_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
                directory_fd = os.open(dst, directory_flags)
                if not os.path.samestat(os.fstat(directory_fd), published_stat):
                    raise OSError(errno.EAGAIN, "final directory changed during publication", dst)
            with os.scandir(temporary_path) as entries:
                for entry in entries:
                    destination_child = os.path.join(dst, entry.name)
                    try:
                        rename_child = lambda: cls.__rename_no_replace(entry.path, destination_child)
                        if automatic_move_boundary is None:
                            rename_child()
                        elif automatic_move_boundary.publish_no_replace(rename_child) is not True:
                            raise _MovePublicationDeferred()
                        if mutation_tracker is not None:
                            mutation_tracker.mutated()
                    except OSError as error:
                        if not cls.__is_no_replace_capability_error(error):
                            raise
                        cls.__publish_temporary_no_replace(
                            entry.path, destination_child, mutation_tracker,
                            automatic_move_boundary,
                        )
                    if not cls.__same_path_identity(dst, published_stat):
                        raise OSError(errno.EAGAIN, "final directory changed during publication", dst)
            if directory_fd is not None:
                cls.__apply_owned_metadata(directory_fd, temporary_stat)
            if not cls.__same_path_identity(dst, published_stat):
                raise OSError(errno.EAGAIN, "final directory changed during publication", dst)
            cls.__sync_directory_if_supported(dst)
            cls.__sync_directory_if_supported(os.path.dirname(dst))
            if not cls.__same_path_identity(dst, published_stat):
                raise OSError(errno.EAGAIN, "final directory changed during publication", dst)
            if publication_tree_manifest(dst) != expected_manifest:
                raise OSError(errno.EAGAIN, "final directory tree changed during publication", dst)
            os.rmdir(temporary_path)
            if mutation_tracker is not None and automatic_move_boundary is not None:
                mutation_tracker.published_directory = (dst, published_stat, expected_manifest)
        except BaseException:
            raise
        finally:
            if directory_fd is not None:
                os.close(directory_fd)

    @classmethod
    def __publish_temporary_no_replace(
            cls, temporary_path: str, dst: str,
            mutation_tracker: Optional[_MoveMutationTracker] = None,
            automatic_move_boundary: Optional[object] = None,
            *, expected_manifest: Optional[TreeManifest] = None,
    ) -> None:
        """Publish a destination-side temporary object without clobbering dst."""
        temporary_stat = os.lstat(temporary_path)
        observed_manifest = publication_tree_manifest(temporary_path)
        if expected_manifest is None:
            expected_manifest = observed_manifest
        elif observed_manifest != expected_manifest:
            raise OSError(errno.EAGAIN, "temporary tree changed before fallback publication", temporary_path)
        if stat.S_ISDIR(temporary_stat.st_mode):
            cls.__publish_temporary_directory(
                temporary_path, dst, mutation_tracker, automatic_move_boundary,
                expected_manifest=expected_manifest,
            )
            return
        if stat.S_ISLNK(temporary_stat.st_mode):
            link_target = os.readlink(temporary_path)
            publish_link = lambda: os.symlink(link_target, dst)
            if automatic_move_boundary is None:
                publish_link()
            elif automatic_move_boundary.publish_no_replace(publish_link) is not True:
                raise _MovePublicationDeferred()
            if mutation_tracker is not None:
                mutation_tracker.mutated()
            published_stat = os.lstat(dst)
            try:
                if not stat.S_ISLNK(published_stat.st_mode) or os.readlink(dst) != link_target:
                    raise OSError(errno.EAGAIN, "final symlink changed during publication", dst)
                cls.__sync_directory_if_supported(os.path.dirname(dst))
                if not cls.__same_path_identity(dst, published_stat):
                    raise OSError(errno.EAGAIN, "final symlink changed during publication", dst)
                if publication_tree_manifest(dst) != expected_manifest:
                    raise OSError(errno.EAGAIN, "final symlink changed during publication", dst)
            except BaseException:
                # Retain the destination on failure for the same reason as
                # regular-file fallback: cleanup must not delete a racer.
                raise
            os.unlink(temporary_path)
            return
        if not stat.S_ISREG(temporary_stat.st_mode):
            raise OSError(errno.ENOTSUP, "unsupported temporary publication type", temporary_path)
        try:
            publish_link = lambda: os.link(temporary_path, dst, follow_symlinks=False)
            if automatic_move_boundary is None:
                publish_link()
            elif automatic_move_boundary.publish_no_replace(publish_link) is not True:
                raise _MovePublicationDeferred()
            if mutation_tracker is not None:
                mutation_tracker.mutated()
            if not cls.__same_path_identity(dst, temporary_stat):
                raise OSError(errno.EAGAIN, "final target changed during publication", dst)
            cls.__sync_directory_if_supported(os.path.dirname(dst))
            if not cls.__same_path_identity(dst, temporary_stat):
                raise OSError(errno.EAGAIN, "final target changed during publication", dst)
            if publication_tree_manifest(dst) != expected_manifest:
                raise OSError(errno.EAGAIN, "final target changed during publication", dst)
            if mutation_tracker is not None:
                mutation_tracker.capture_regular_destination(
                    dst, temporary_stat)
        except OSError as error:
            if not cls.__can_copy_instead_of_link(error):
                raise
            cls.__publish_regular_file_exclusively(
                temporary_path, dst, mutation_tracker, automatic_move_boundary,
                expected_manifest=expected_manifest,
            )
        os.unlink(temporary_path)

    @classmethod
    def __rename_owned_directory(
            cls, src: str, dst: str,
            mutation_tracker: Optional[_MoveMutationTracker] = None,
    ) -> None:
        """Move a real directory over our empty, exclusively created directory.

        POSIX rename prevents replacing a file or a nonempty directory. A
        foreign empty directory substituted between mkdir, identity capture,
        checks, rename or empty cleanup can still lose its metadata. This
        accepted race is not atomic ownership or compare-and-rename. Kernel
        type/emptiness checks still protect files and nonempty directories.
        Keep the global no-replace primitive strict.
        """
        source = os.path.abspath(src)
        destination = os.path.abspath(dst)
        if os.path.realpath(source) != source or os.path.realpath(os.path.dirname(destination)) != os.path.dirname(destination):
            raise OSError(errno.EAGAIN, "directory move confinement changed")
        if os.path.commonpath([source, destination]) in (source, destination):
            raise OSError(errno.EAGAIN, "directory move paths overlap")
        source_stat = os.lstat(source)
        if not stat.S_ISDIR(source_stat.st_mode) or stat.S_ISLNK(source_stat.st_mode):
            raise OSError(errno.EAGAIN, "directory move source changed")
        cls.__reject_nested_mounts_or_reparse_points(source)
        source_snapshot = retirement_journal.source_tree_snapshot(source)
        flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
        source_parent = os.path.dirname(source)
        destination_parent = os.path.dirname(destination)
        source_name = os.path.basename(source)
        destination_name = os.path.basename(destination)
        source_parent_fd = os.open(source_parent, flags)
        destination_parent_fd: Optional[int] = None
        reservation_fd: Optional[int] = None
        reservation_stat: Optional[os.stat_result] = None
        reservation_created = False

        def check_reservation() -> None:
            if destination_parent_fd is None or reservation_fd is None or reservation_stat is None:
                raise OSError(errno.EAGAIN, "directory reservation identity unavailable")
            if not cls.__same_path_identity(destination_parent, os.fstat(destination_parent_fd)):
                raise OSError(errno.EAGAIN, "directory reservation confinement changed")
            current = os.stat(destination_name, dir_fd=destination_parent_fd, follow_symlinks=False)
            if not stat.S_ISDIR(current.st_mode) or not os.path.samestat(current, reservation_stat) or \
                    not os.path.samestat(os.fstat(reservation_fd), reservation_stat):
                raise OSError(errno.EAGAIN, "directory reservation changed")
            with os.scandir(reservation_fd) as entries:
                if next(entries, None) is not None:
                    raise OSError(errno.ENOTEMPTY, "directory reservation is no longer empty")

        try:
            destination_parent_fd = os.open(destination_parent, flags)
            os.mkdir(destination_name, 0o700, dir_fd=destination_parent_fd)
            reservation_created = True
            if mutation_tracker is not None:
                mutation_tracker.mutated()
            reservation_stat = os.stat(destination_name, dir_fd=destination_parent_fd, follow_symlinks=False)
            if not stat.S_ISDIR(reservation_stat.st_mode):
                raise OSError(errno.EAGAIN, "directory reservation changed")
            reservation_fd = os.open(destination_name, flags, dir_fd=destination_parent_fd)
            check_reservation()
            if not cls.__same_path_identity(source_parent, os.fstat(source_parent_fd)) or \
                    not cls.__same_path_identity(destination_parent, os.fstat(destination_parent_fd)) or \
                    not cls.__same_path_identity(source, source_stat) or \
                    retirement_journal.source_tree_snapshot(source) != source_snapshot:
                raise OSError(errno.EAGAIN, "directory move source or confinement changed")
            check_reservation()
            current_source = os.stat(source_name, dir_fd=source_parent_fd, follow_symlinks=False)
            if not stat.S_ISDIR(current_source.st_mode) or not os.path.samestat(current_source, source_stat) or \
                    not cls.__same_path_identity(source_parent, os.fstat(source_parent_fd)):
                raise OSError(errno.EAGAIN, "directory move source or confinement changed")
            os.rename(source_name, destination_name,
                      src_dir_fd=source_parent_fd, dst_dir_fd=destination_parent_fd)
            published = os.stat(destination_name, dir_fd=destination_parent_fd, follow_symlinks=False)
            if not os.path.samestat(published, source_stat) or \
                    not cls.__same_path_identity(source_parent, os.fstat(source_parent_fd)) or \
                    not cls.__same_path_identity(destination_parent, os.fstat(destination_parent_fd)):
                raise OSError(errno.EAGAIN, "directory move identity or confinement changed")
        except BaseException as error:
            if reservation_created:
                try:
                    check_reservation()
                    os.rmdir(destination_name, dir_fd=destination_parent_fd)
                except (OSError, ValueError):
                    # Preserve unknown/replaced/nonempty residue. In particular,
                    # a capability error cannot fall through to copy over it.
                    if isinstance(error, OSError) and cls.__is_no_replace_capability_error(error):
                        raise OSError(errno.EAGAIN, "directory reservation could not be released") from error
            raise
        finally:
            if reservation_fd is not None:
                os.close(reservation_fd)
            if destination_parent_fd is not None:
                os.close(destination_parent_fd)
            os.close(source_parent_fd)

    @classmethod
    def __rename_staging_no_replace(
            cls, src: str, dst: str,
            mutation_tracker: Optional[_MoveMutationTracker] = None,
    ) -> None:
        """Try strict native rename, then the explicitly bounded directory move."""
        enabled = mutation_tracker is not None and mutation_tracker.publication_diagnostics_enabled()

        def record(method: str, attempt: int, started: Optional[int], error: Optional[BaseException],
                   outcome: str, copy_fallback: bool) -> None:
            if not enabled or mutation_tracker is None:
                return
            duration = None
            if started is not None:
                try:
                    elapsed = time.perf_counter_ns() - started
                    if type(elapsed) is int and 0 <= elapsed < 2**63:
                        duration = elapsed
                except Exception:
                    pass
            mutation_tracker.record_publication(
                "rename_attempt", "publish", "destination", error,
                rename_diagnostics={"rename_method": method, "rename_attempt": attempt,
                                    "rename_outcome": outcome, "rename_duration_ns": duration,
                                    "copy_fallback": copy_fallback},
            )

        started = _MoveMutationTracker.start_publication_phase(enabled)
        try:
            cls.__rename_no_replace(src, dst)
        except OSError as error:
            capability = cls.__is_no_replace_capability_error(error)
            eligible = False
            if capability and os.name == "posix" and hasattr(os, "O_DIRECTORY") and hasattr(os, "O_NOFOLLOW"):
                source_stat = os.lstat(src)
                eligible = stat.S_ISDIR(source_stat.st_mode) and not stat.S_ISLNK(source_stat.st_mode)
            record("native_no_replace", 1, started, error,
                   "unsupported" if capability else "failed", capability and not eligible)
            if not eligible:
                raise
        else:
            record("native_no_replace", 1, started, None, "succeeded", False)
            return
        started = _MoveMutationTracker.start_publication_phase(enabled)
        try:
            cls.__rename_owned_directory(src, dst, mutation_tracker)
        except BaseException as error:
            capability = isinstance(error, OSError) and cls.__is_no_replace_capability_error(error)
            record("owned_directory_reservation", 2, started, error,
                   "unsupported" if capability else "failed", capability)
            raise
        else:
            record("owned_directory_reservation", 2, started, None, "succeeded", False)

    @classmethod
    def __publish_staging_no_replace(
            cls, src: str, dst: str,
            mutation_tracker: Optional[_MoveMutationTracker] = None,
            automatic_move_boundary: Optional[object] = None,
            *, retirement_journal_enabled: bool = False,
            retirement_roots: Optional[tuple[str, str]] = None,
    ) -> None:
        """Publish staging content once; preserve src on collision or failure.

        Native no-replace rename remains first. A capability-limited POSIX
        directory can move over an owned empty directory reservation; other
        unsupported moves use a private copy and exclusive publication.
        Permission, capacity, read-only,
        and I/O errors are intentionally not treated as capability fallbacks.
        """
        journal_path = getattr(mutation_tracker, "retirement_journal_path", None) if retirement_journal_enabled else None
        retirement_context = getattr(mutation_tracker, "retirement_context", None) if retirement_journal_enabled else None
        proof_reader = getattr(automatic_move_boundary, "pending_regular_proof", None)
        pending_regular = proof_reader() if callable(proof_reader) else None
        try:
            source_stat = os.lstat(src)
            source_kind = source_stat.st_mode
            if pending_regular is not None:
                source_identity = (source_stat.st_dev, source_stat.st_ino, source_stat.st_mode,
                                   source_stat.st_size, source_stat.st_mtime_ns, source_stat.st_ctime_ns)
                if not isinstance(pending_regular, dict) or pending_regular.get("source_identity") != source_identity:
                    raise OSError(errno.EAGAIN, "pending regular source changed", src)
        except FileNotFoundError:
            # Missing public staging still requires exact journal recovery.
            source_kind = None
        private_copy_root = getattr(automatic_move_boundary, "private_copy_root", None)
        prepared_root = private_copy_root(src, dst, source_kind) if source_kind is not None and (
            stat.S_ISDIR(source_kind) or stat.S_ISREG(source_kind)
        ) and callable(private_copy_root) else None
        prepare_copy = isinstance(prepared_root, str)
        journal_eligible = retirement_journal_enabled and (
            source_kind is None or stat.S_ISREG(source_kind) or stat.S_ISDIR(source_kind)
        )
        root_authority = None
        if journal_eligible:
            root_authority = retirement_journal.roots_proof(src, dst, retirement_roots)
            if pending_regular is not None and pending_regular.get("root_authority") != root_authority:
                raise OSError(errno.EAGAIN, "pending regular roots changed", src)
            if getattr(automatic_move_boundary, "native_only", False) is True and \
                    retirement_journal.path_exists(journal_path or retirement_journal.source_marker_path(src)):
                raise _MovePublicationDeferred()
            recovered = cls.__settle_retirement_journal(src, dst, journal_path, retirement_context, retirement_roots, mutation_tracker)
            if recovered is not None:
                if recovered:
                    return
                raise OSError(errno.EAGAIN, "source retirement remains pending", src)
        native_renamed = False
        reading_native_source = False
        native_error = None
        try:
            if prepare_copy and (automatic_move_boundary.owns_prepared_copy(src, dst) is True or
                                 source_stat.st_dev != os.stat(os.path.dirname(dst)).st_dev):
                # A cross-device directory cannot reach Final by rename. The
                # capability fallback would briefly create a public reservation.
                raise OSError(errno.EXDEV, "staging source requires private copy")
            reading_native_source = True
            source_manifest = publication_tree_manifest(src)
            reading_native_source = False
            rename_source = lambda: cls.__rename_staging_no_replace(src, dst, mutation_tracker)
            if automatic_move_boundary is None:
                rename_source()
            elif automatic_move_boundary.publish_no_replace(rename_source) is not True:
                raise _MovePublicationDeferred()
            native_renamed = True
            if mutation_tracker is not None:
                mutation_tracker.mutated()
            if mutation_tracker is not None:
                mutation_tracker.record_publication(
                    "publish", "publish", "destination",
                    source_path=src,
                    destination_parent_path=os.path.dirname(dst),
                    destination_path=dst,
                    temporary_created=False,
                )
            try:
                if os.path.lexists(src) or not os.path.lexists(dst):
                    raise OSError(errno.EIO, "native publication did not reach the expected final state", dst)
                published_stat = os.lstat(dst)
                cls.__sync_directory_if_supported(os.path.dirname(dst))
                cls.__sync_directory_if_supported(os.path.dirname(src))
                # A process which replaces dst after this check is outside this
                # pathname-only publication contract; it cannot be prevented once
                # this call has returned to an uncooperative external writer.
                if not cls.__same_path_identity(dst, published_stat):
                    raise OSError(errno.EAGAIN, "final target changed during native publication", dst)
                if publication_tree_manifest(dst) != source_manifest:
                    raise OSError(errno.EAGAIN, "final target changed during native publication", dst)
            except BaseException as error:
                if mutation_tracker is not None:
                    mutation_tracker.record_publication(
                        "verify", "verify", "destination", error,
                        source_path=src,
                        destination_parent_path=os.path.dirname(dst),
                        destination_path=dst,
                        temporary_created=False,
                    )
                raise
            if mutation_tracker is not None:
                mutation_tracker.record_publication(
                    "verify", "verify", "destination",
                    source_path=src,
                    destination_parent_path=os.path.dirname(dst),
                    destination_path=dst,
                    temporary_created=False,
                )
                mutation_tracker.capture_regular_destination(
                    dst, published_stat)
                if automatic_move_boundary is not None and stat.S_ISDIR(published_stat.st_mode):
                    mutation_tracker.published_directory = (dst, published_stat, source_manifest)
            return
        except OSError as error:
            if reading_native_source:
                # Stage verification is required only for a native rename. Its
                # failure still cannot authorize a capability fallback.
                raise
            native_error = error
            if native_renamed or not cls.__is_no_replace_capability_error(error):
                if mutation_tracker is not None:
                    mutation_tracker.record_publication(
                        "publish", "publish", "destination", error,
                        source_path=src,
                        destination_parent_path=os.path.dirname(dst),
                        destination_path=dst,
                        temporary_created=False,
                    )
                raise
            if getattr(automatic_move_boundary, "native_only", False) is True:
                # Scoped completion cannot copy payloads on the controller owner
                # while a peer still needs progress publication.
                raise _MovePublicationDeferred() from error
            if mutation_tracker is not None:
                # Capability fallback has begun destination-side private work.
                # A later failure cannot prove the move was untouched.
                if not prepare_copy:
                    mutation_tracker.uncertain()
                mutation_tracker.record_publication(
                    "fallback", "fallback", "destination", error,
                    source_path=src,
                    destination_parent_path=os.path.dirname(dst),
                    destination_path=dst,
                    temporary_created=False,
                )

        if journal_eligible and source_kind is not None and stat.S_ISREG(source_kind) and native_error is not None and native_error.errno != errno.EXDEV:
            def publish_link() -> None:
                retirement_journal.publish_regular_link(src, dst, journal_path, retirement_context, retirement_roots, mutation_tracker)
            try:
                if automatic_move_boundary is None:
                    publish_link()
                elif automatic_move_boundary.publish_no_replace(publish_link) is not True:
                    raise _MovePublicationDeferred()
                return
            except OSError as link_error:
                if not cls.__is_no_replace_capability_error(link_error) or retirement_journal.path_exists(
                        journal_path or retirement_journal.source_marker_path(src)):
                    raise

        destination_parent = os.path.dirname(dst)
        if mutation_tracker is not None:
            mutation_tracker.record_publication(
                "reserve_start", "reserve", "destination_parent",
                source_path=src,
                destination_parent_path=destination_parent,
                destination_path=dst,
                temporary_created=False,
            )
        source_stat = os.lstat(src)
        source_snapshot = retirement_journal.source_tree_snapshot(src)
        source_claim_snapshot = retirement_journal.source_tree_snapshot(src, ignore_root_ctime=True)
        temporary_path: Optional[str] = None
        temporary_root: Optional[str] = None
        prepared_copy: Optional[PreparedMoveCopy] = None
        prepared_directory_fallback = False
        temporary_created = False
        publication_error = False
        publication_metrics: Optional[dict[str, Optional[int]]] = None
        retirement_diagnostics: Optional[dict[str, object]] = None
        if mutation_tracker is not None and mutation_tracker.publication_diagnostics_enabled():
            publication_metrics = {key: None for key in _FINAL_MOVE_REMOVE_SOURCE_METRICS}
            retirement_diagnostics = {"retirement_failure_phase": "none"}
        final_sync_deferred = False

        def verify_copied_final(published_stat: os.stat_result, manifest: TreeManifest,
                                tree_identity: bytes | None = None) -> None:
            if not cls.__same_path_identity(dst, published_stat):
                raise OSError(errno.EAGAIN, "final target changed during native publication", dst)
            observed = publication_tree_identity(dst) if tree_identity is not None else (publication_tree_manifest(dst), None)
            if observed != (manifest, tree_identity):
                raise OSError(errno.EAGAIN, "final target changed during native publication", dst)
            if mutation_tracker is not None:
                mutation_tracker.capture_regular_destination(
                    dst, published_stat)
                if automatic_move_boundary is not None and stat.S_ISDIR(published_stat.st_mode):
                    mutation_tracker.published_directory = (dst, published_stat, manifest)
            if mutation_tracker is not None:
                mutation_tracker.record_publication(
                    "verify", "verify", "destination",
                    source_path=src,
                    temporary_path=temporary_path,
                    destination_parent_path=destination_parent,
                    destination_path=dst,
                    temporary_created=temporary_created,
                )

        def retire_copied_source(revalidate: Optional[Callable[[], None]] = None) -> None:
            try:
                with _MoveMutationTracker.retirement_phase(retirement_diagnostics, "outer_source_recheck"):
                    started_ns = _MoveMutationTracker.start_publication_phase(publication_metrics is not None)
                    try:
                        if retirement_journal.source_tree_snapshot(src) != source_snapshot:
                            raise OSError(errno.EAGAIN, "staging source changed during publication", src)
                    finally:
                        _MoveMutationTracker.finish_publication_phase(
                            publication_metrics, "outer_source_recheck_ns", started_ns,
                        )
                if revalidate is not None:
                    revalidate()
                cleanup_private = getattr(automatic_move_boundary, "cleanup_private", None) \
                    if automatic_move_boundary is not None else None
                if not callable(cleanup_private):
                    cleanup_private = None
                cls.__remove_published_source(
                    src, source_stat, source_claim_snapshot,
                    publication_metrics=publication_metrics,
                    cleanup_private=cleanup_private,
                    retirement_diagnostics=retirement_diagnostics,
                    verified_destination=dst if journal_eligible else None,
                    retirement_journal_path=journal_path,
                    retirement_context=retirement_context,
                    retirement_roots=retirement_roots,
                    expected_root_authority=root_authority,
                )
                if journal_eligible and cls.__settle_retirement_journal(
                        src, dst, journal_path, retirement_context, retirement_roots) is not True:
                    raise OSError(errno.EAGAIN, "source retirement remains pending", src)
                with _MoveMutationTracker.retirement_phase(retirement_diagnostics, "caller_parent_sync"):
                    started_ns = _MoveMutationTracker.start_publication_phase(publication_metrics is not None)
                    try:
                        cls.__sync_directory_if_supported(os.path.dirname(src))
                    finally:
                        _MoveMutationTracker.finish_publication_phase(
                            publication_metrics, "caller_parent_sync_ns", started_ns,
                        )
            except BaseException as error:
                if mutation_tracker is not None:
                    mutation_tracker.record_publication(
                        "remove_source", "remove_source", "source", error,
                        source_path=src,
                        destination_parent_path=destination_parent,
                        destination_path=dst,
                        temporary_created=temporary_created,
                        publication_metrics=publication_metrics,
                        retirement_diagnostics=retirement_diagnostics,
                    )
                raise
            if mutation_tracker is not None:
                mutation_tracker.record_publication(
                    "remove_source", "remove_source", "source",
                    source_path=src,
                    destination_parent_path=destination_parent,
                    destination_path=dst,
                    temporary_created=temporary_created,
                    publication_metrics=publication_metrics,
                    retirement_diagnostics=retirement_diagnostics,
                )

        try:
            try:
                if prepare_copy:
                    destination_parent_stat = os.lstat(prepared_root)

                    def source_is_current() -> bool:
                        return retirement_journal.source_tree_snapshot(src) == source_snapshot

                    if stat.S_ISDIR(source_stat.st_mode):
                        cls.__reject_nested_mounts_or_reparse_points(src)
                        copy_file = cls.__copy_regular_file_to_temporary
                    else:
                        def copy_file(source, temporary):
                            return cls.__copy_regular_file_to_temporary(
                                source, temporary, follow_source_descriptor=True,
                            )
                    try:
                        prepared_copy = automatic_move_boundary.prepare_copy(
                            src, dst, prepared_root, source_snapshot, source_stat, destination_parent_stat, copy_file,
                            source_is_current,
                        )
                    except (FileNotFoundError, BlockingIOError) as error:
                        raise _MovePublicationDeferred() from error
                    except OSError as error:
                        if error.errno == errno.EAGAIN:
                            raise _MovePublicationDeferred() from error
                        raise
                    if prepared_copy is None:
                        raise _MovePublicationDeferred()
                    temporary_path = prepared_copy.path

                    def prepared_source_current() -> bool:
                        try:
                            return (automatic_move_boundary.verify_prepared_copy() is True and
                                    (cls.__same_path_identity(prepared_copy.path, prepared_copy.identity)
                                     if prepared_directory_fallback else prepared_copy.is_current()) and
                                    cls.__same_path_identity(prepared_root, destination_parent_stat) and
                                    private_copy_root(src, dst, source_kind) == prepared_root and
                                    source_is_current() and
                                    (not journal_eligible or retirement_journal.roots_proof(src, dst, retirement_roots) == root_authority))
                        except OSError:
                            return False

                    automatic_move_boundary.bind_prepared_source(prepared_source_current)
                elif mutation_tracker is None:
                    copy_operation = lambda: cls.__copy_to_publish_temporary(src, destination_parent)
                else:
                    copy_operation = lambda: cls.__copy_to_publish_temporary(
                        src, destination_parent,
                        mutation_tracker=mutation_tracker,
                        destination_path=dst,
                    )
                if not prepare_copy:
                    if automatic_move_boundary is None:
                        temporary_path, temporary_root = copy_operation()
                    else:
                        temporary_path, temporary_root = automatic_move_boundary.copy_private(copy_operation)
            except _MovePublicationDeferred:
                raise
            except BaseException as error:
                if mutation_tracker is not None:
                    mutation_tracker.record_publication(
                        "create_temporary", "create_temporary", "destination_parent", error,
                        source_path=src,
                        destination_parent_path=destination_parent,
                        destination_path=dst,
                        temporary_created=False,
                    )
                raise
            temporary_created = True
            if mutation_tracker is not None:
                mutation_tracker.record_publication(
                    "create_temporary", "create_temporary", "destination_parent",
                    source_path=src,
                    temporary_path=temporary_path,
                    destination_parent_path=destination_parent,
                    destination_path=dst,
                    temporary_created=True,
                )
                mutation_tracker.record_publication(
                    "copy", "copy", "temporary",
                    source_path=src,
                    temporary_path=temporary_path,
                    destination_parent_path=destination_parent,
                    destination_path=dst,
                    temporary_created=True,
                )
            temporary_manifest = (
                prepared_copy.manifest if prepared_copy is not None else publication_tree_manifest(temporary_path)
            )
            temporary_rename_completed = False
            try:
                rename_temporary = lambda: cls.__rename_no_replace(temporary_path, dst)
                if automatic_move_boundary is None:
                    rename_temporary()
                elif automatic_move_boundary.publish_no_replace(rename_temporary) is not True:
                    raise _MovePublicationDeferred()
                temporary_rename_completed = True
                if mutation_tracker is not None:
                    mutation_tracker.mutated()
                    mutation_tracker.record_publication(
                        "publish", "publish", "destination",
                        source_path=src,
                        temporary_path=temporary_path,
                        destination_parent_path=destination_parent,
                        destination_path=dst,
                        temporary_created=temporary_created,
                    )
                if not os.path.lexists(dst) or os.path.lexists(temporary_path):
                    raise OSError(errno.EIO, "temporary publication did not reach the expected final state", dst)
                published_stat = os.lstat(dst)
                if (journal_eligible and isinstance(automatic_move_boundary, _ManualRetryMove) and prepared_copy is not None and
                        prepared_copy.tree_identity is not None and mutation_tracker is not None):
                    if not os.path.samestat(prepared_copy.identity, published_stat):
                        raise OSError(errno.EAGAIN, "prepared directory changed during publication", dst)

                    def revalidate() -> None:
                        if not automatic_move_boundary.run_if_scope_current():
                            raise _MovePublicationDeferred()

                    def settle_after_sync(future: Future[None]) -> None:
                        try:
                            future.result()
                            verify_copied_final(published_stat, temporary_manifest, prepared_copy.tree_identity)
                        except BaseException as error:
                            mutation_tracker.record_publication(
                                "verify", "verify", "destination", error,
                                source_path=src, temporary_path=temporary_path,
                                destination_parent_path=destination_parent, destination_path=dst,
                                temporary_created=True,
                            )
                            raise
                        retire_copied_source(revalidate)

                    def sync_bound_parent(descriptor: int) -> None:
                        cls.__sync_directory_if_supported(f"/proc/self/fd/{descriptor}")

                    if automatic_move_boundary.defer_final_parent_sync(
                            dst, published_stat, mutation_tracker, sync_bound_parent, settle_after_sync):
                        final_sync_deferred = True
                        raise _MovePublicationDeferred()
                cls.__sync_directory_if_supported(os.path.dirname(dst))
                verify_copied_final(published_stat, temporary_manifest)
            except OSError as error:
                if temporary_rename_completed or not cls.__is_no_replace_capability_error(error):
                    if mutation_tracker is not None:
                        mutation_tracker.record_publication(
                            "verify" if temporary_rename_completed else "publish",
                            "verify" if temporary_rename_completed else "publish",
                            "destination", error,
                            source_path=src,
                            temporary_path=temporary_path,
                            destination_parent_path=destination_parent,
                            destination_path=dst,
                            temporary_created=temporary_created,
                        )
                    raise
                try:
                    if prepared_copy is not None and stat.S_ISDIR(prepared_copy.identity.st_mode):
                        if not prepared_copy.is_current():
                            raise _MovePublicationDeferred()
                        # The fallback detaches children from this owned root.
                        # Its metadata will change, so keep checking its inode
                        # and verify the whole tree against the admitted manifest.
                        prepared_directory_fallback = True
                    cls.__publish_temporary_no_replace(
                        temporary_path, dst, mutation_tracker, automatic_move_boundary,
                        expected_manifest=temporary_manifest,
                    )
                except BaseException as fallback_error:
                    if mutation_tracker is not None:
                        mutation_tracker.record_publication(
                            "publish", "publish", "destination", fallback_error,
                            source_path=src,
                            temporary_path=temporary_path,
                            destination_parent_path=destination_parent,
                            destination_path=dst,
                            temporary_created=temporary_created,
                        )
                    raise
                if mutation_tracker is not None:
                    mutation_tracker.record_publication(
                        "publish", "publish", "destination",
                        source_path=src,
                        temporary_path=temporary_path,
                        destination_parent_path=destination_parent,
                        destination_path=dst,
                        temporary_created=temporary_created,
                    )
                    mutation_tracker.record_publication(
                        "verify", "verify", "destination",
                        source_path=src,
                        temporary_path=temporary_path,
                        destination_parent_path=destination_parent,
                        destination_path=dst,
                        temporary_created=temporary_created,
                    )
            temporary_path = None
            retire_copied_source()
        except BaseException:
            publication_error = True
            raise
        finally:
            cleanup_paths = []
            if prepared_copy is not None:
                if not final_sync_deferred:
                    automatic_move_boundary.finish_prepared_copy()
            else:
                if temporary_path is not None:
                    cleanup_paths.append(temporary_path)
                if temporary_root is not None:
                    cleanup_paths.append(temporary_root)
            cleanup_recorded = False
            for cleanup_path in cleanup_paths:
                try:
                    if os.path.isdir(cleanup_path) and not os.path.islink(cleanup_path):
                        shutil.rmtree(cleanup_path)
                    else:
                        os.unlink(cleanup_path)
                except FileNotFoundError as error:
                    if mutation_tracker is not None:
                        mutation_tracker.record_publication(
                            "cleanup", "cleanup", "temporary", error,
                            source_path=src,
                            temporary_path=cleanup_path,
                            destination_parent_path=destination_parent,
                            destination_path=dst,
                            temporary_created=temporary_created,
                            residue_path=cleanup_path,
                        )
                    cleanup_recorded = True
                    continue
                except OSError as error:
                    if mutation_tracker is not None:
                        mutation_tracker.record_publication(
                            "cleanup", "cleanup", "temporary", error,
                            source_path=src,
                            temporary_path=cleanup_path,
                            destination_parent_path=destination_parent,
                            destination_path=dst,
                            temporary_created=temporary_created,
                            residue_path=cleanup_path,
                        )
                    cleanup_recorded = True
                    # Keep uncertain private residue.  In a failure path it
                    # must not mask the error that controls source safety.
                    if not publication_error:
                        raise
                else:
                    if mutation_tracker is not None:
                        mutation_tracker.record_publication(
                            "cleanup", "cleanup", "temporary",
                            source_path=src,
                            temporary_path=cleanup_path,
                            destination_parent_path=destination_parent,
                            destination_path=dst,
                            temporary_created=temporary_created,
                            residue_path=cleanup_path,
                        )
                    cleanup_recorded = True
            if mutation_tracker is not None and not cleanup_recorded and prepared_copy is None:
                mutation_tracker.record_publication(
                    "cleanup", "cleanup", "temporary",
                    source_path=src,
                    temporary_path=temporary_path,
                    destination_parent_path=destination_parent,
                    destination_path=dst,
                    temporary_created=temporary_created,
                    residue_path=temporary_path,
                )

    @staticmethod
    def __retry_move_scope(owner: object) -> Optional[RootProofAuthority]:
        if isinstance(owner, _ManualRetryMove):
            return owner.authority
        return owner if isinstance(owner, RootProofAuthority) else None

    def __retry_root_overlaps(self, authority: RootProofAuthority, file_id: str) -> bool:
        target = authority.target
        if not self.__file_id_targets_path_pair(file_id, target.pair_id):
            return False
        path = json.loads(file_id)[1]
        return any(self.__pending_completion_overlaps_scope(path, name) for name in target.logical_scopes)

    def _reserve_move_attempt(self, file_id: str, *,
                              root_proof: Optional[RootProofAuthority | _ManualRetryMove] = None) -> Optional[object]:
        # Lock order is model_lock -> move_attempt_lock.
        requested_scope = self.__retry_move_scope(root_proof)
        with self.__move_attempt_lock:
            if file_id in self.__move_attempt_reservations or any(
                    ((scope := self.__retry_move_scope(token)) is not None and self.__retry_root_overlaps(scope, file_id))
                    or requested_scope is not None and self.__retry_root_overlaps(requested_scope, other_id)
                    for other_id, token in self.__move_attempt_reservations.items()):
                return None
            token = root_proof if root_proof is not None else object()
            self.__move_attempt_reservations[file_id] = token
            return token

    def __supersede_retry_root_proofs(self, file_id: str) -> None:
        with self.__move_attempt_lock:
            for token in self.__move_attempt_reservations.values():
                scope = self.__retry_move_scope(token)
                if scope is not None and self.__retry_root_overlaps(scope, file_id):
                    scope.invalidated.set()

    def _release_move_attempt(self, file_id: str, token: object) -> None:
        with self.__move_attempt_lock:
            if self.__move_attempt_reservations.get(file_id) is token:
                del self.__move_attempt_reservations[file_id]
            elif (scope := self.__retry_move_scope(token)) is not None:
                # The read completed after the reservation was replaced.
                scope.invalidated.set()

    def __manual_retry_moves(self) -> tuple[_ManualRetryMove, ...]:
        with self.__move_attempt_lock:
            return tuple(owner for owner in self.__move_attempt_reservations.values()
                         if isinstance(owner, _ManualRetryMove))

    def _prune_child_finalization_retry_state(self, candidate_file_ids: set[str]) -> None:
        """Forget retry state once scanner proof no longer names the child."""
        if self.__copy_ownership is not None:
            pending_ids = {ModelFile.build_file_id(name, pair_id) for name, pair_id, _ in
                           self.__pending_completion_file_names}
            manual_ids = {attempt.authority.target.file_id for attempt in self.__manual_retry_moves()}
            self.__copy_ownership.retain(pending_ids | candidate_file_ids | manual_ids)
        for attribute in ("_Controller__child_final_move_failure_counts", "_Controller__child_final_move_retry_due"):
            state = getattr(self, attribute, None)
            if isinstance(state, dict):
                for file_id in tuple(state):
                    if file_id not in candidate_file_ids:
                        state.pop(file_id, None)

    @staticmethod
    def __child_copy_source_identity(source: os.stat_result) -> tuple[int, ...]:
        return (source.st_dev, source.st_ino, source.st_mode, source.st_size,
                source.st_mtime_ns, source.st_ctime_ns)

    def _child_placement_source_proof(
            self, root_name: str, relative_path: str, path_pair_id: str,
    ) -> Optional[_ChildPlacementSource]:
        child_name = root_name + "/" + relative_path
        if self.__is_explicitly_stopped(root_name, path_pair_id) or self.__is_explicitly_stopped(child_name, path_pair_id):
            return None
        remote_identity = self.__model_builder.get_remote_resume_source_identity(child_name, path_pair_id)
        if remote_identity is None:
            return None
        epochs = getattr(self, "_Controller__transfer_lifecycle_epochs", {})
        return _ChildPlacementSource(
            remote_identity,
            (epochs.get(ModelFile.build_file_id(root_name, path_pair_id), 0),
             epochs.get(ModelFile.build_file_id(child_name, path_pair_id), 0)),
            self.__path_pair_refresh_generation,
        )

    def _finalize_staging_child(
            self, root_name: str, relative_path: str, path_pair_id: Optional[str] = None,
            *, expected_stage_source: Optional[_ChildPlacementSource] = None,
            defer_completed_scan: Optional[Callable[[], bool]] = None,
            batch_authority_current: Optional[Callable[[], bool]] = None,
    ) -> "Controller.MoveFromStagingResult":
        """Publish one proven directory leaf without completing its root."""
        child_name = root_name.rstrip("/\\") + "/" + relative_path
        child_file_id = ModelFile.build_file_id(child_name, path_pair_id)
        if not hasattr(self, "_Controller__child_final_move_retry_due"):
            self.__child_final_move_retry_due = {}
        if not hasattr(self, "_Controller__child_final_move_failure_counts"):
            self.__child_final_move_failure_counts = {}
        max_failures = getattr(self, "_Controller__MAX_MOVE_FAILURES", 4)
        if type(max_failures) is not int:
            max_failures = 4
        parent_stopped = self.__is_explicitly_stopped(root_name, path_pair_id)
        child_resumes = getattr(self, "_Controller__accepted_child_resumes", {})
        child_resume = child_resumes.get(child_file_id) if isinstance(child_resumes, dict) else None
        authority_unknown = False
        try:
            resume_authorized = parent_stopped and isinstance(child_resume, PendingQueueDispatch) and \
                self.__child_resume_current(root_name, child_name, path_pair_id, child_resume, require_candidate=True)
            resume_receipt = self.__child_resume_receipt(child_name, path_pair_id, child_resume) if resume_authorized else None
        except Exception:
            resume_authorized = False
            resume_receipt = None
            authority_unknown = True
        # Diagnostic only: expose the receipt already consulted above; never
        # repeat the authority check or let tracing alter the decision.
        if parent_stopped:
            try:
                trace = getattr(self.__context, "breadcrumb_trace", None)
                if _breadcrumb_effectively_enabled(trace, "finalization.child", "info"):
                    phase = getattr(child_resume, "child_resume_phase", None)
                    phase = phase if phase in ("admitted", "running", "retired") else (
                        "missing" if child_resume is None else "unknown")
                    correlation = "child:" + opaque_trace_correlation(child_file_id)
                    self.__record_breadcrumb(
                        stage="finalization_child", message="child_resume_authority",
                        event_type="state_transition", category="finalization.child", level="info",
                        corr_id=correlation, flow_id=correlation, trace_scope="flow",
                        details={"schema": "child_resume_authority.v1", "receipt_phase": phase,
                                 "decision": "unknown" if authority_unknown else (
                                     "accepted" if resume_authorized else "rejected")},
                    )
            except Exception:
                pass
        if (parent_stopped and not resume_authorized) or \
                self.__is_explicitly_stopped(child_name, path_pair_id):
            if self.__copy_ownership is not None:
                self.__copy_ownership.discard(child_file_id)
            return Controller.MoveFromStagingResult.DEFERRED
        if self.__child_final_move_failure_counts.get(child_file_id, 0) >= max_failures:
            return Controller.MoveFromStagingResult.DEFERRED
        retry_due = self.__child_final_move_retry_due.get(child_file_id)
        if retry_due is not None and datetime.now() < retry_due:
            return Controller.MoveFromStagingResult.DEFERRED
        move_token = self._reserve_move_attempt(child_file_id)
        if move_token is None:
            return Controller.MoveFromStagingResult.DEFERRED
        result = Controller.MoveFromStagingResult.FAILED
        try:
            if (self.__is_explicitly_stopped(root_name, path_pair_id) and not resume_authorized) or \
                    self.__is_explicitly_stopped(child_name, path_pair_id):
                result = Controller.MoveFromStagingResult.DEFERRED
                resolved = None
            else:
                resolved = self.__resolve_safe_final_move_paths(child_name, path_pair_id)
            if resolved is not None:
                staging_root, final_root, source_path, destination_path = resolved
                components = child_name.split("/")[:-1]
                source_parent_fd = self.__open_contained_finalization_parent(staging_root, components, False)
                destination_parent_fd = self.__open_contained_finalization_parent(final_root, components, True)
                if source_parent_fd is not None and destination_parent_fd is not None:
                    try:
                        leaf_name = child_name.split("/")[-1]
                        anchored_source = os.path.join("/proc/self/fd", str(source_parent_fd), leaf_name)
                        anchored_destination = os.path.join("/proc/self/fd", str(destination_parent_fd), leaf_name)
                        try:
                            source_stat = os.lstat(anchored_source)
                        except FileNotFoundError:
                            if expected_stage_source is None and not resume_authorized:
                                destination_stat = os.lstat(anchored_destination)
                                if stat.S_ISREG(destination_stat.st_mode):
                                    result = Controller.MoveFromStagingResult.ALREADY_COMPLETED
                            else:
                                result = Controller.MoveFromStagingResult.DEFERRED
                        else:
                            source_identity = self.__child_copy_source_identity(source_stat)
                            if expected_stage_source is not None and expected_stage_source.filesystem_identity is None and \
                                    stat.S_ISREG(source_stat.st_mode) and \
                                    (source_stat.st_size, source_stat.st_mtime_ns // 1_000_000_000) == \
                                    expected_stage_source.remote_identity:
                                # Reuse the native probe this normal move
                                # already needs, even while the copy slot is busy.
                                expected_stage_source.filesystem_identity = source_identity
                            if expected_stage_source is not None and \
                                    source_identity != expected_stage_source.filesystem_identity:
                                result = Controller.MoveFromStagingResult.DEFERRED
                            elif stat.S_ISREG(source_stat.st_mode):
                                def resume_still_authorized() -> bool:
                                    if not resume_authorized or child_resume is None or resume_receipt is None:
                                        return False
                                    try:
                                        current = os.lstat(anchored_source)
                                        actual = (current.st_dev, current.st_ino, current.st_mode,
                                                  current.st_size, current.st_mtime_ns, current.st_ctime_ns)
                                        for suffix in (Constants.LFTP_TEMP_FILE_SUFFIX, ".lftp-pget-status",
                                                       Constants.LFTP_TEMP_FILE_SUFFIX + ".lftp-pget-status"):
                                            try:
                                                os.lstat(anchored_source + suffix)
                                            except FileNotFoundError:
                                                continue
                                            return False
                                        return (actual == source_identity and
                                                (current.st_size, current.st_mtime_ns // 1_000_000_000) == child_resume.child_resume_source_identity and
                                                self.__child_resume_receipt_current(root_name, child_name, path_pair_id,
                                                                                    child_resume, resume_receipt))
                                    except Exception:
                                        return False
                                result = self.__move_from_staging(
                                    child_name, path_pair_id,
                                    anchored_paths=(staging_root, final_root, anchored_source, anchored_destination),
                                    retirement_journal_enabled=False,
                                    automatic_move_boundary=_ChildPublicationBoundary(
                                        self, root_name, child_name, path_pair_id,
                                        stopped_parent_authorized=resume_still_authorized if resume_authorized else None,
                                        copy_preparation=self.__copy_ownership.child_attempt(
                                            path_pair_id, root_name, child_file_id,
                                        ) if self.__copy_ownership is not None else None,
                                        copy_paths=(source_path, destination_path),
                                        copy_parents=(source_parent_fd, destination_parent_fd),
                                        defer_completed_scan=defer_completed_scan,
                                        expected_stage_source=expected_stage_source,
                                        batch_authority_current=batch_authority_current,
                                    ),
                                )
                                if (resume_authorized and result == Controller.MoveFromStagingResult.COMPLETED and
                                        child_resumes.get(child_file_id) is child_resume):
                                    child_resumes.pop(child_file_id, None)
                    finally:
                        os.close(source_parent_fd)
                        os.close(destination_parent_fd)
                else:
                    if source_parent_fd is not None:
                        os.close(source_parent_fd)
                    if destination_parent_fd is not None:
                        os.close(destination_parent_fd)
        except Exception:
            result = Controller.MoveFromStagingResult.FAILED
        try:
            if result in (Controller.MoveFromStagingResult.COMPLETED,
                          Controller.MoveFromStagingResult.ALREADY_COMPLETED):
                self.__child_final_move_failure_counts.pop(child_file_id, None)
                self.__child_final_move_retry_due.pop(child_file_id, None)
                child_file = ModelFile(child_name, False)
                child_file.path_pair_id = path_pair_id
                self._record_download_completion(child_file)
                self.__persist.downloaded_file_names.add(child_file_id)
                self.__model_builder.set_downloaded_files(self.__persist.downloaded_file_names)
                if result == Controller.MoveFromStagingResult.COMPLETED:
                    self.__persist.final_move_succeeded_file_names.add(child_file_id)
                    self._mark_successful_final_move_handoff(child_file_id)
                    self._mark_current_process_final_publication(child_file_id)
                    root_file_id = ModelFile.build_file_id(root_name, path_pair_id)
                    dispatch = getattr(self, "_Controller__pending_queue_dispatches", {}).get(root_file_id)
                    if dispatch is not None and dispatch.final_folder is not None:
                        dispatch.final_folder.child_placed = True
                self._sync_final_move_succeeded_files_to_model()
                record_completion_arbitration = getattr(
                    self.__model_builder, "record_lifecycle_completion_arbitration", None,
                )
                hook_callable = callable(record_completion_arbitration)
                effective_gate = None
                breadcrumb_trace = getattr(self.__context, "breadcrumb_trace", None)
                public_gate = getattr(breadcrumb_trace, "is_effectively_enabled", None)
                if callable(public_gate):
                    try:
                        public_gate_result = public_gate("finalization.child", "info")
                    except Exception:
                        public_gate_result = None
                    if type(public_gate_result) is bool:
                        effective_gate = public_gate_result
                self.__record_child_completion_hook_breadcrumb(
                    child_file_id,
                    "entered",
                    hook_callable,
                    effective_gate,
                )
                if hook_callable:
                    try:
                        record_completion_arbitration(
                            child_file_id,
                            "completed" if result == Controller.MoveFromStagingResult.COMPLETED
                            else "already_completed",
                            self.has_current_process_final_publication(child_file),
                        )
                    except Exception:
                        self.__record_child_completion_hook_breadcrumb(
                            child_file_id,
                            "error",
                            hook_callable,
                            effective_gate,
                            "hook_exception",
                        )
                    else:
                        self.__record_child_completion_hook_breadcrumb(
                            child_file_id,
                            "returned",
                            hook_callable,
                            effective_gate,
                        )
                else:
                    self.__record_child_completion_hook_breadcrumb(
                        child_file_id,
                        "returned",
                        hook_callable,
                        effective_gate,
                    )
            elif result in (Controller.MoveFromStagingResult.FAILED,
                            Controller.MoveFromStagingResult.CONFLICT):
                count = min(max_failures,
                            self.__child_final_move_failure_counts.get(child_file_id, 0) + 1)
                self.__child_final_move_failure_counts[child_file_id] = count
                if count < max_failures:
                    self.__child_final_move_retry_due[child_file_id] = datetime.now() + timedelta(
                        seconds=self.__MOVE_RETRY_DELAYS[count - 1]
                    )
            return result
        finally:
            self._release_move_attempt(child_file_id, move_token)

    @staticmethod
    def __open_contained_finalization_parent(root: str, components: list[str], create: bool) -> Optional[int]:
        """Hold a no-follow directory descriptor for a contained child parent."""
        if os.name != "posix" or not os.path.isdir("/proc/self/fd"):
            return None
        o_directory = getattr(os, "O_DIRECTORY", None)
        o_no_follow = getattr(os, "O_NOFOLLOW", None)
        if type(o_directory) is not int or type(o_no_follow) is not int or \
                os.open not in os.supports_dir_fd or os.mkdir not in os.supports_dir_fd:
            return None
        flags = os.O_RDONLY | o_directory | o_no_follow
        descriptor: Optional[int] = None
        try:
            descriptor = os.open(root, flags)
            for component in components:
                if not component or component in (".", ".."):
                    return None
                try:
                    child = os.open(component, flags, dir_fd=descriptor)
                except FileNotFoundError:
                    if not create:
                        return None
                    os.mkdir(component, dir_fd=descriptor)
                    child = os.open(component, flags, dir_fd=descriptor)
                parent_descriptor = descriptor
                descriptor = child
                os.close(parent_descriptor)
            result = descriptor
            descriptor = None
            return result
        except OSError:
            return None
        finally:
            if descriptor is not None:
                try:
                    os.close(descriptor)
                except OSError:
                    pass

    def _reset_move_retry_rebuild_gate(self, file_id: str) -> None:
        gate = getattr(self, "_Controller__move_retry_rebuild_gate", None)
        reset = getattr(gate, "reset", None)
        if callable(reset):
            reset(file_id)

    def __source_has_lftp_temp_artifact(self, staging_path: str, src: str, file_id: str) -> bool:
        suffix = Constants.LFTP_TEMP_FILE_SUFFIX
        try:
            resolved_staging_root = os.path.realpath(staging_path)
            resolved_src = os.path.realpath(src)
        except OSError:
            return False

        if os.path.islink(src):
            return False

        try:
            if os.path.normcase(os.path.commonpath([resolved_staging_root, resolved_src])) != os.path.normcase(resolved_staging_root):
                return False
        except ValueError:
            return False

        def is_contained(candidate: str) -> bool:
            try:
                return os.path.normcase(os.path.commonpath([
                    resolved_staging_root, os.path.realpath(candidate)
                ])) == os.path.normcase(resolved_staging_root)
            except (OSError, ValueError):
                return False

        def remote_leaf_exists(relative_path: str) -> bool:
            try:
                result = self.__model_builder.is_remote_leaf_path(file_id, relative_path)
            except Exception:
                return False
            return result if type(result) is bool else False

        def visit(candidate: str, relative_path: str) -> bool:
            if not is_contained(candidate):
                return True
            try:
                candidate_stat = os.lstat(candidate)
            except OSError:
                return True
            if stat.S_ISLNK(candidate_stat.st_mode):
                return True
            if not stat.S_ISDIR(candidate_stat.st_mode):
                name = os.path.basename(candidate)
                if name.endswith(".lftp-pget-status"):
                    return True
                if not relative_path or not name.endswith(suffix):
                    return False
                # A remote leaf really named ``foo.lftp`` is payload.  An
                # otherwise absent ``foo.lftp`` beside remote ``foo`` is the
                # pget artifact and must remain in staging.
                return not remote_leaf_exists(relative_path) and \
                    remote_leaf_exists(relative_path[:-len(suffix)])
            try:
                with os.scandir(candidate) as entries:
                    for entry in entries:
                        child_relative = entry.name if not relative_path else relative_path + "/" + entry.name
                        if visit(entry.path, child_relative):
                            return True
            except OSError:
                return True
            return False

        # A single file whose requested name itself ends in .lftp remains a
        # supported payload.  Directory descendants use the remote scan to
        # distinguish a real ``foo.lftp`` from a pget temporary for ``foo``.
        if os.path.isdir(src) and not os.path.islink(src):
            return visit(src, "")
        return os.path.lexists(src + suffix) or os.path.lexists(src + ".lftp-pget-status")

    def __get_delete_local_target(self, file: ModelFile) -> Tuple[str, str]:
        path_pair = self.__get_path_pair(file.path_pair_id)
        final_path = path_pair.local_path if path_pair is not None else self.__legacy_local_path
        staging_path = self.__get_staging_path(file.path_pair_id if path_pair is not None else None)
        relative_path = self.__canonical_relative_transfer_path(file)
        local_name = os.path.join(*relative_path.split("/"))
        final_target = os.path.join(final_path, local_name)

        if os.path.exists(final_target) or not staging_path:
            return final_path, local_name

        staging_target = os.path.join(staging_path, local_name)
        if os.path.exists(staging_target):
            return staging_path, local_name

        staging_target = os.path.join(staging_path, local_name + Constants.LFTP_TEMP_FILE_SUFFIX)
        if os.path.exists(staging_target):
            return staging_path, local_name + Constants.LFTP_TEMP_FILE_SUFFIX

        return final_path, local_name

    def __plan_delete_local_targets(
            self, file: ModelFile,
    ) -> tuple[tuple[str, str], tuple[tuple[str, str, bool], ...], int]:
        """Plan exact existing locations for the selected item, never descendants."""
        path_pair = self.__get_path_pair(file.path_pair_id)
        final_root = path_pair.local_path if path_pair is not None else self.__legacy_local_path
        staging_root = self.__get_staging_path(file.path_pair_id if path_pair is not None else None)
        relative_name = self.__canonical_relative_transfer_path(file)
        recursive = bool(file.is_dir)
        roots = [final_root]
        if isinstance(staging_root, str) and staging_root:
            roots.append(staging_root)
        suffix = Constants.LFTP_TEMP_FILE_SUFFIX
        targets: list[tuple[str, str, bool]] = []
        seen: set[str] = set()
        for root in roots:
            if not isinstance(root, str) or not root:
                continue
            names = [relative_name]
            if not recursive and root == staging_root:
                direct = Controller.__safe_final_move_candidate(root, relative_name)
                if direct is None:
                    raise LftpError("Delete Local target is unsafe")
                if not os.path.lexists(direct):
                    names.append(relative_name + suffix)
            for name in names:
                candidate = Controller.__safe_final_move_candidate(root, name)
                if candidate is None:
                    raise LftpError("Delete Local target is unsafe")
                try:
                    info = os.lstat(candidate)
                except FileNotFoundError:
                    continue
                except OSError as error:
                    raise LftpError("Delete Local target could not be verified") from error
                try:
                    root_info = os.lstat(root)
                except OSError as error:
                    raise LftpError("Delete Local root could not be verified") from error
                if stat.S_ISLNK(root_info.st_mode) or not stat.S_ISDIR(root_info.st_mode) or \
                        stat.S_ISLNK(info.st_mode) or bool(stat.S_ISDIR(info.st_mode)) != recursive or \
                        (not recursive and not stat.S_ISREG(info.st_mode)):
                    raise LftpError("Delete Local target type or root is unsafe")
                identity = os.path.normcase(os.path.realpath(candidate))
                if identity in seen:
                    continue
                seen.add(identity)
                targets.append((root, name, recursive))
                # A staging direct file owns its artifact form. Do not also
                # select its historical temporary sibling in the same root.
                if not recursive:
                    break
        if targets:
            primary = (targets[0][0], targets[0][1])
            return primary, tuple((root, name, kind) for root, name, kind in targets[1:]), len(targets)
        return self.__get_delete_local_target(file), (), 0

    def __revoke_absent_move_resume(self, file: ModelFile) -> Optional[tuple[str, int]]:
        """Keep restart custody if storage changed during the durable revocation."""
        prior = self.__folder_resume_for(file)
        if prior is None:
            return None
        folder_id, identity = prior
        unavailable = ("Folder restart intent could not be revoked", 503)
        with self.__persist.state_transaction():
            if self.__folder_resume_for(file) != prior or not self.__write_folder_resume_intent(
                    folder_id, None, retire_presentation=False):
                return unavailable

        # Do not keep the persistence lock across filesystem checks. A restored
        # target or checkpoint must never turn this request into a physical delete.
        try:
            _, _, count = self.__plan_delete_local_targets(file)
            artifacts, _ = self.__delete_local_artifact_plan(file)
            absent = count == 0 and not artifacts
        except (LftpError, OSError):
            absent = False
        with self.__persist.state_transaction():
            if folder_id in self.__persist.folder_resume_intents:
                return unavailable
            if not absent:
                if not self.__write_folder_resume_intent(folder_id, identity):
                    # Keep the original in memory for the periodic writer.
                    self.__persist.folder_resume_intents[folder_id] = identity
                    return unavailable
                return "Final move reset requires authoritative local absence", 409
        self.__retire_startup_folder_presentation(folder_id)
        return None

    def __absent_move_failure_repair_blocker(self, file: ModelFile) -> Optional[str]:
        """Return why an explicit metadata-only Delete Local repair is unsafe."""
        path_pair = self.__get_path_pair(file.path_pair_id)
        if file.path_pair_id is None or path_pair is None or getattr(path_pair, "enabled", False) is not True:
            return "Final move reset requires an enabled path pair"
        if file.state != ModelFile.State.MOVE_FAILED or file.local_present or file.local_size is not None:
            return "Final move reset requires authoritative local absence"
        if self.__persist.move_failure_counts.get(file.file_id, 0) < Controller.__MAX_MOVE_FAILURES:
            return "Final move reset requires a terminal failure marker"
        if not file.remote_present or file.remote_size is None or not file.remote_has_transferable_content:
            return "Final move reset requires transferable remote content"
        if not bool(getattr(self, "_Controller__last_local_reconciliation_healthy", False)) or \
                not bool(getattr(self, "_Controller__last_remote_reconciliation_healthy", False)) or \
                not self.is_path_pair_reconciled(file.path_pair_id):
            return "Final move reset requires current local and remote scans"

        status_cache_expires_at = getattr(self, "_Controller__lftp_status_cache_expires_at", None)
        current_status_authority = bool(getattr(self, "_Controller__lftp_idle_status_authoritative", False)) or (
            isinstance(status_cache_expires_at, datetime) and datetime.now() <= status_cache_expires_at
        )
        if getattr(self.__lftp, "last_status_poll_healthy", False) is not True or \
                bool(getattr(self, "_Controller__lftp_status_poll_retry_active", False)) or \
                not current_status_authority:
            return "Final move reset requires current transfer status"
        if file.file_id in self.__model_builder.get_unresolved_staging_collision_file_ids() or \
                self._has_active_collision_comparison(file.full_path, file.path_pair_id):
            return "Final move reset is blocked by unresolved staging work"

        if file.file_id in self.__path_pair_busy_file_ids_locked(
                file.path_pair_id, ignored_dispatch_file_id=file.file_id
        ) or file.file_id in getattr(self, "_Controller__move_retry_due", {}):
            return "Final move reset is blocked by active transfer work"
        return None

    def __has_current_lftp_ownership_census(self) -> bool:
        statuses = self.__last_lftp_statuses
        expiry = self.__lftp_status_cache_expires_at
        current = isinstance(expiry, datetime) and datetime.now() <= expiry
        # An empty same-epoch census remains authoritative while the single
        # backend owner is idle. Dispatch and lifecycle advance retire it.
        idle = self.__lftp_idle_status_authoritative and statuses == []
        return (isinstance(statuses, list) and (current or idle) and
                getattr(self.__lftp, "last_status_poll_healthy", False) is True and not self.__lftp_status_poll_retry_active and
                self.__lftp_status_future is None and
                (not isinstance(self.__lftp, Lftp) or self._has_current_complete_lftp_membership(statuses)) and
                all(status.path_pair_id in self.__path_pairs_by_id for status in statuses))

    def _pending_regular_completion_ownership_clear(self, file: ModelFile) -> bool:
        """Use the updater's work-state transaction to disprove overlapping work."""
        pair_id = file.path_pair_id
        if (file.is_dir or file.full_path != file.name or pair_id is None or pair_id not in self.__path_pairs_by_id or
                self.__path_pair_refresh_requested or pair_id in self.__path_pair_relocation_reservations or
                not isinstance(self.__lftp, Lftp) or not self.__has_current_lftp_ownership_census()):
            return False

        def overlaps_or_unknown(file_id: object) -> bool:
            try:
                scoped = json.loads(file_id) if isinstance(file_id, str) else None
            except ValueError:
                return True
            if not isinstance(scoped, list) or len(scoped) != 2 or not isinstance(scoped[0], str) or \
                    scoped[0] not in self.__path_pairs_by_id or not isinstance(scoped[1], str):
                return True
            return scoped[0] == pair_id and self.__pending_completion_overlaps_scope(scoped[1], file.name)

        busy = self.__path_pair_busy_file_ids_locked(
            pair_id, ignored_pending_completion_file_id=file.file_id,
        )
        # A queued command may still carry a relative alias instead of a
        # canonical ID. The pair-specific busy snapshot resolved its scope.
        if any(self.__pending_completion_overlaps_scope(
                json.loads(file_id)[1] if self.__file_id_targets_path_pair(file_id, pair_id) else file_id,
                file.name,
        ) for file_id in busy):
            return False
        if any(overlaps_or_unknown(file_id) for file_id in self.__deferred_queue_intents_map()) or \
                any(overlaps_or_unknown(file_id) for file_id in self.__accepted_child_resumes):
            return False
        if any(operation.action != "status" and overlaps_or_unknown(operation.file_id)
               for operation in self.__lftp_operations):
            return False
        return self.__pending_regular_scope_is_disjoint(pair_id)

    def __pending_regular_scope_is_disjoint(self, pair_id: str) -> bool:
        """Prove staging and Final separation, including Linux bind aliases."""
        if not sys.platform.startswith("linux"):
            return False
        try:
            roots = self.__child_census_roots()
            inventory = _child_census_inventory(self.__last_lftp_statuses, roots)
            if inventory is None:
                return False
            mounts = self.__linux_mountinfo_roots()
            locations = {
                key: (backing_directory(staging, mounts), backing_directory(self.__path_pairs_by_id[key].local_path, mounts))
                for key, (_, staging) in roots.items()
            }
            for key, location in locations.items():
                if key == pair_id:
                    continue
                for _, target_device, target_backing in locations[pair_id]:
                    if any(device != target_device or path_contains(target_backing.casefold(), backing.casefold()) or
                           path_contains(backing.casefold(), target_backing.casefold())
                           for _, device, backing in location):
                        return False
            for (key, relative), statuses in inventory.items():
                stage = locations[key][0][0]
                if not path_contains(stage, os.path.realpath(os.path.join(stage, relative))) or any(
                        not path_contains(stage, os.path.realpath(status.local_path)) for status in statuses):
                    return False
        except (OSError, ValueError, TypeError, KeyError, AttributeError):
            return False
        return True

    def _partial_local_scan_protected_roots(self, pair_id: Optional[str]) -> Optional[set[str]]:
        """Read exact root owners while the updater holds the work-state lock."""
        if self.__path_pair_refresh_requested or pair_id in self.__path_pair_relocation_reservations or \
                not self.__has_current_lftp_ownership_census():
            return None
        busy = self.__path_pair_busy_file_ids_locked(pair_id)
        for file_ids in (self.__deferred_queue_intents_map(), self.__accepted_child_resumes,
                         getattr(self, "_Controller__transient_final_sources", {}), self.__move_retry_due):
            busy.update(file_id for file_id in file_ids if self.__file_id_targets_path_pair(file_id, pair_id))
        for operation in self.__lftp_operations:
            if operation.action == "status":
                continue
            if operation.file_id is None:
                return None
            if self.__file_id_targets_path_pair(operation.file_id, pair_id):
                busy.add(operation.file_id)

        protected = set()
        for file_id in busy:
            if not self.__file_id_targets_path_pair(file_id, pair_id):
                return None
            path = json.loads(file_id)[1]
            if not isinstance(path, str) or not path:
                return None
            protected.add(path.replace("\\", "/").split("/", 1)[0])
        return protected

    def __finalized_retry_has_live_owner(
            self, file: ModelFile, names: tuple[str, ...],
            ignored_move_attempt: Optional[_ManualRetryMove] = None,
    ) -> bool:
        if not self.__has_current_lftp_ownership_census():
            return True

        def overlaps(file_id: str) -> bool:
            if not self.__file_id_targets_path_pair(file_id, file.path_pair_id):
                return False
            path = json.loads(file_id)[1]
            return any(self.__pending_completion_overlaps_scope(path, name) for name in names)

        busy = self.__path_pair_busy_file_ids_locked(
            file.path_pair_id, file.file_id, ignored_move_attempt=ignored_move_attempt,
        )
        busy.update(self.__deferred_queue_intents_map())
        busy.update(self.__accepted_child_resumes)
        if any(map(overlaps, busy)):
            return True
        return any(operation.action != "status" and (operation.file_id is None or overlaps(operation.file_id))
                   for operation in self.__lftp_operations)

    def __capture_retry_move_admission(self, command: Command, file: ModelFile) -> RetryMoveAdmissionSnapshot:
        pair_id = file.path_pair_id
        named_root = pair_id is not None and file.is_dir and file.full_path == file.name
        stopped = named_root and self.__is_explicitly_stopped(file.name, pair_id)
        stopped_root = stopped and command.retry_move_guard is None and self.__is_previously_downloaded(file.name, pair_id)
        receipt = command.retry_root_result
        coverage = self.__model_builder.has_complete_local_coverage
        if not stopped_root and receipt is None and coverage(file.file_id):
            return RetryMoveAdmissionSnapshot(covered=True)

        rejected = RetryMoveAdmissionSnapshot(stopped_root=stopped_root)
        if not named_root or stopped != stopped_root or pair_id not in self.__reconciled_remote_path_pair_ids or \
                self.__path_pair_refresh_requested:
            return rejected
        copy = command.retry_move_copy
        if copy is not None and self.__move_attempt_reservations.get(file.file_id) is not copy:
            return rejected
        if receipt is not None and (receipt[1] is None or receipt[0].invalidated.is_set()):
            return rejected
        pair = self.__get_path_pair(pair_id)
        if pair is None or not pair.enabled:
            return rejected
        staging = self.__get_staging_path(pair_id)
        if not staging or not pair.local_path:
            return rejected
        scopes = retry_root_logical_scopes(file.name, staging, pair.local_path)

        selected_scan = None
        if not stopped_root:
            proof = self.__current_local_root_scan_proof(file)
            if proof is None:
                return rejected
            _, session, generation = proof
            if not coverage(
                    file.file_id, local_scan_session=session, local_scan_generation=generation,
                    reconciled_remote_path_pair_ids={pair_id},
                    local_scan_scope_tokens={pair_id: (session, generation, generation)},
            ):
                return rejected
            selected_scan = session, generation
        deadline = min(command.retry_move_census_deadline, time.monotonic() + self._FINALIZED_RETRY_INSPECTION_SECONDS)
        remote = self.__model_builder.get_remote_source_root(file.file_id)
        token = self.__scan_authority_tokens.get("remote", {}).get(pair_id)
        if remote is None or not remote.is_dir or remote.name != file.name or token is None:
            return rejected
        target = RootProofTarget(
            file.file_id, file.name, staging, pair.local_path, getattr(self.__context.config, "file_path", None),
            pair_id, pair.remote_path, tuple(
                path for key, other in self.__path_pairs_by_id.items() if key != pair_id and other.enabled
                for path in (self.__get_staging_path(key), other.local_path)
            ),
            scopes, remote, token, self.remote_delete_lifecycle_token(file), stopped, selected_scan,
        )
        staged = stopped_root and receipt is not None and receipt[1] is not None and \
            receipt[1].kind in (RootProofKind.STAGED, RootProofKind.UNPROVEN_STORAGE_LAYOUT)
        covered = staged and coverage(file.file_id)
        # Queue ingress can introduce an overlap while the coverage tree is built.
        if self.__finalized_retry_has_live_owner(file, scopes, copy):
            return rejected
        return RetryMoveAdmissionSnapshot(covered, stopped_root, target, deadline)

    def __completed_root_inspection(self, authority: RootProofAuthority) -> Callable[[], Optional[RootProof]]:
        return partial(
            inspect_completed_root, authority.target, authority.deadline,
            max_entries=self._FINALIZED_RETRY_MAX_ENTRIES, max_depth=self._FINALIZED_RETRY_MAX_DEPTH,
            safe_candidate=Controller.__safe_final_move_candidate,
            journal_path=retirement_journal.marker_path,
            contains_mount=Controller.__has_linux_mountpoint_at_or_below,
            open_parent=Controller.__open_contained_finalization_parent,
        )

    def __bind_manual_retry_copy(
            self, command: Command, authority: RootProofAuthority, staging: str, final: str,
    ) -> Optional[_ManualRetryMove]:
        target = authority.target
        attempt = self._automatic_root_copy_attempt(target.pair_id, target.file_id)
        if attempt is None:
            return None

        def overlaps(relative: str) -> bool:
            return any(self.__pending_completion_overlaps_scope(relative, name) for name in target.logical_scopes)

        return _ManualRetryMove(self, command, authority, attempt, (staging, final), overlaps)

    def __make_retry_moves(self) -> RetryMoveCoordinator:
        return RetryMoveCoordinator(
            self.wake_process, self.logger,
            RetryMoveOperations(
                observe_claim=self.get_retry_move_claim_observation,
                has_failed_move=self.__retry_move_is_failed,
                inspect_collision=self.__retry_move_collision,
                collision_evidence=self.__retry_move_collision_evidence,
                complete_membership=self._has_current_complete_lftp_membership,
                idle_for_collision=self.__retry_move_idle_for_collision,
                explain_refusal=self.__retry_move_authority_details,
                request_poll=self.__request_retry_move_status_poll,
                target_snapshot=self.__capture_retry_move_admission,
                inspect_root=self.__completed_root_inspection,
                mounts=Controller.__linux_mountinfo_roots,
                root_scope_current=lambda file, lifecycle: not self.__path_pair_refresh_requested and
                self.remote_delete_lifecycle_token(file) == lifecycle,
                reserve_selected_scan=self.__reserve_retry_move_selected_scan,
                bind_copy=self.__bind_manual_retry_copy,
                reserve=lambda file_id, owner: self._reserve_move_attempt(file_id, root_proof=owner),
                release=self._release_move_attempt,
                place=self.__place_manual_retry_move,
                publish_completion=self.__publish_retry_move_completion,
                defer_collision=self.__hold_retry_move_collision,
            ),
        )

    def __retry_move_is_failed(self, file: ModelFile) -> bool:
        return (file.state == ModelFile.State.MOVE_FAILED and
                self.__persist.move_failure_counts.get(file.file_id, 0) >= self.__MAX_MOVE_FAILURES)

    def __reserve_retry_move_selected_scan(
            self, file: ModelFile, selected_scan: Optional[tuple[str, int]],
    ) -> tuple[bool, Optional[object]]:
        scanner = getattr(self, "_Controller__local_scan_process", None)
        lock = getattr(scanner, "root_scan_admission_lock", None)
        if not callable(getattr(lock, "__enter__", None)):
            return False, None
        # Move ownership is bound to the current scan. Native mutation uses its own fences.
        with lock:
            if selected_scan is None:
                # The guarded collision route retains its established current-scan gate.
                scan_current = self.__has_current_local_root_scan_proof(file)
            else:
                proof = self.__current_local_root_scan_proof(file)
                scan_current = proof is not None and proof[1:] == selected_scan
            if not scan_current:
                return False, None
            return True, self._reserve_move_attempt(file.file_id)

    def __retry_move_census_current(self, pair_id: str) -> bool:
        return pair_id in self.__reconciled_remote_path_pair_ids and self.__has_current_lftp_ownership_census()

    def __retry_move_collision(self, file: ModelFile) -> RetryMoveCollision:
        prior_claim = getattr(self, "_Controller__collision_compare_claim", None)
        in_scope = prior_claim is not None and self._has_active_collision_comparison(file.full_path, file.path_pair_id)
        owned_claim = self.__completed_manual_retry_collision_claim(file.file_id)
        claimed_paths = self.__manual_retry_collision_paths(file, owned_claim) \
            if owned_claim is not None and file.is_dir else None
        conflicts = in_scope and (owned_claim is None or file.is_dir and claimed_paths is None)
        unresolved = not conflicts and (
            claimed_paths is not None or self.__model_builder.has_unresolved_staging_collision(file.file_id)
        )
        return RetryMoveCollision(prior_claim, owned_claim, claimed_paths, conflicts, unresolved)

    def __retry_move_collision_evidence(
            self, file: ModelFile, collision: RetryMoveCollision, guard: Optional[str],
    ) -> RetryMoveCollisionEvidence:
        # A terminal collision needs scanner identity. Equally sized and
        # timestamped local leaves may both be stale relative to remote.
        terminalizable = self.__model_builder.get_terminalizable_staging_collision_file_ids()
        identity = getattr(self.__model_builder, "has_verified_staging_collision_remote_identity", None)
        paths = collision.claimed_paths
        verified = callable(identity) and (
            identity(file.file_id, claimed_paths=paths) is True if paths is not None else
            file.file_id in terminalizable and identity(file.file_id) is True
        )
        reconciled = self.is_path_pair_reconciled(file.path_pair_id)
        held_scan = (not reconciled and file.path_pair_id is not None and paths is not None and
                     collision.owned_claim is collision.prior_claim and verified and
                     self.__has_current_local_root_scan_proof(file))
        if held_scan and guard is None:
            subject = hashlib.sha256(file.file_id.encode("utf-8")).hexdigest()
            held_scan = self.get_retry_move_claim_observation(subject)["state"] == "equal"

        statuses = getattr(self, "_Controller__last_lftp_statuses", None)
        active = {
            ModelFile.build_file_id(name, pair) for name, pair, _ in
            (*self.__active_downloading_file_names, *self.__active_extracting_file_names)
        }
        active.update(status.file_id for status in statuses or [] if getattr(status, "state", None) in (
            LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING,
        ))
        active.update(process.file_id for process in self.__active_command_processes
                      if isinstance(getattr(process, "file_id", None), str))
        active.update(file_id for file_id in getattr(self, "_Controller__pending_command_dispatch_file_ids", set())
                      if isinstance(file_id, str) and file_id != file.file_id)
        for attribute in ("_Controller__pending_extract_file_ids", "_Controller__pending_validation_file_ids"):
            active.update(file_id for file_id in getattr(self, attribute, ()) if isinstance(file_id, str))
        pending_dispatches = getattr(self, "_Controller__pending_queue_dispatches", None)
        if isinstance(pending_dispatches, dict):
            active.update(file_id for file_id in pending_dispatches if isinstance(file_id, str))
        pending_intents = getattr(self, "_Controller__deferred_queue_intents", None)
        if isinstance(pending_intents, dict):
            active.update(pending_intents)
        refusal = None
        if not reconciled and not held_scan:
            refusal = "selected_scan_unreconciled"
        elif file.path_pair_id is None and (
                not getattr(self, "_Controller__last_local_reconciliation_healthy", False) or
                not getattr(self, "_Controller__last_remote_reconciliation_healthy", False)):
            refusal = "legacy_scan_unhealthy"
        elif not verified:
            refusal = "collision_identity_unverified"
        elif file.file_id in active:
            refusal = "target_work_active"
        elif self.__is_explicitly_stopped(file.full_path, file.path_pair_id):
            refusal = "target_stopped"

        expires_at = getattr(self, "_Controller__lftp_status_cache_expires_at", None)
        return RetryMoveCollisionEvidence(
            held_scan, refusal, active, statuses,
            getattr(self, "_Controller__lftp_status_future", None) is not None,
            getattr(self.__lftp, "last_status_poll_healthy", False) is True and
            not bool(getattr(self, "_Controller__lftp_status_poll_retry_active", False)),
            not isinstance(expires_at, datetime) or datetime.now() > expires_at,
            getattr(self, "_Controller__lftp_idle_status_authoritative", False) is True,
            self.__uses_async_lftp_owner(), self.remote_delete_lifecycle_token(file),
            getattr(self, "_Controller__progress_publication_epoch", 0),
            getattr(self, "_Controller__status_diagnostic_snapshot", None),
        )

    def __retry_move_idle_for_collision(self, file: ModelFile) -> bool:
        return not self.__path_pair_busy_file_ids_locked(
            file.path_pair_id, file.file_id,
            pending_completion_scope=file.full_path if file.path_pair_id is not None else None,
        ) and not any(operation.action != "status" for operation in getattr(self, "_Controller__lftp_operations", ()))

    def __request_retry_move_status_poll(self, now: datetime) -> None:
        self.__next_lftp_status_poll_at = now

    def __place_manual_retry_move(
            self, file: ModelFile, collision: bool, manual: Optional[_ManualRetryMove],
    ) -> MoveFromStagingResult:
        if collision:
            return self.__move_from_staging(file.full_path, file.path_pair_id, require_collision_proof=True)
        if manual is not None:
            return self.__move_from_staging(file.full_path, file.path_pair_id, automatic_move_boundary=manual)
        return self.__move_from_staging(file.full_path, file.path_pair_id)

    def __hold_retry_move_collision(self, command: Command, file: ModelFile, prior_claim: Optional[tuple]) -> None:
        claim = getattr(self, "_Controller__collision_compare_claim", None)
        if claim is None or claim is prior_claim or len(claim) != 7 or claim[5:] != (file.path_pair_id, file.file_id):
            return
        self.__retry_moves.collision_claim = claim
        if command.retry_move_guard is not None:
            self.__retry_moves.arm_guarded_poll(
                claim, self.__collision_compare_future, self.__retry_move_incarnation,
                self.__lftp_status_cache_expires_at, self.__lftp_status_poll_retry_seconds,
            )
        if file.path_pair_id is not None:
            try:
                force_scan_with_caller(self.__local_scan_process, file.path_pair_id, caller="manual_move_retry")
            except Exception:
                self.logger.warning("Unable to schedule the local scan for a held Retry Move claim")

    def __publish_retry_move_completion(
            self, file: ModelFile, result: MoveFromStagingResult, already_proved_final: bool,
    ) -> None:
        self.__persist.move_failure_counts.pop(file.file_id, None)
        self._reset_move_retry_rebuild_gate(file.file_id)
        self.__deferred_move_file_ids.discard(file.file_id)
        self.__move_retry_due.pop(file.file_id, None)
        if not already_proved_final:
            self._record_download_completion(file)
        self.__persist.downloaded_file_names.add(file.file_id)
        if file.parent is None:
            self._record_completion_scan_join_breadcrumb(
                file.file_id, "downloaded_marker_added",
                {"marker_mutation": "inserted", "captured_monotonic_ns": time.monotonic_ns()},
            )
        self.__persist.resume_source_identities.pop(file.file_id, None)
        if result == MoveFromStagingResult.COMPLETED:
            self.__persist.final_move_succeeded_file_names.add(file.file_id)
            self._mark_successful_final_move_handoff(file.file_id)
            self._mark_current_process_final_publication(file.file_id)
        self._complete_download_start_lifecycle(file.file_id)
        if not already_proved_final:
            self.clear_extracted_marker(file)
        self.__pending_completion_file_names = {
            entry for entry in self.__pending_completion_file_names
            if ModelFile.build_file_id(entry[0], entry[1]) != file.file_id
        }
        getattr(self, "_Controller__pending_completion_authority_rebuild_ids", set()).discard(file.file_id)
        getattr(self, "_Controller__pending_completion_progress_floors", {}).pop(
            file.file_id,
            None,
        )
        getattr(self, "_Controller__pending_completion_publications", {}).pop(
            file.file_id,
            None,
        )
        self.__model_builder.set_downloaded_files(self.__persist.downloaded_file_names)
        self._sync_final_move_succeeded_files_to_model()
        record_completion_arbitration = getattr(
            self.__model_builder, "record_lifecycle_completion_arbitration", None,
        )
        if callable(record_completion_arbitration):
            record_completion_arbitration(
                file.file_id,
                "completed" if result == MoveFromStagingResult.COMPLETED
                else "already_completed",
                self.has_current_process_final_publication(file),
            )
        self.__model_builder.set_move_failed_files({
            file_id for file_id, count in self.__persist.move_failure_counts.items()
            if count >= Controller.__MAX_MOVE_FAILURES
        })
        if not already_proved_final:
            self.__request_local_scan_after_move(file.path_pair_id, "manual_move_retry")

    def __complete_delete_local_lifecycle(
            self, file_id: str, path_pair_id: Optional[str], file_name: Optional[str] = None,
            file_path: Optional[str] = None,
    ) -> int:
        """Apply the shared metadata transition after a confirmed local delete."""
        self.__advance_transfer_lifecycle(file_id)
        confirm_local_delete = getattr(
            getattr(self, "_Controller__updater", None), "confirm_local_delete", None,
        )
        if callable(confirm_local_delete):
            confirm_local_delete(file_id, path_pair_id)
        confirm_local_deletions = getattr(
            self.__model_builder, "confirm_local_deletions", None,
        )
        if callable(confirm_local_deletions):
            confirm_local_deletions({file_id})
        self.__persist.move_failure_counts.pop(file_id, None)
        self._reset_move_retry_rebuild_gate(file_id)
        self.__deferred_move_file_ids.discard(file_id)
        self.__move_retry_due.pop(file_id, None)
        self.__consume_pending_completion_transaction(file_id)
        getattr(self, "_Controller__successful_final_move_handoff_file_ids", set()).discard(file_id)
        self.__persist.final_move_succeeded_file_names.discard(file_id)
        getattr(self, "_Controller__current_process_final_publication_file_ids", set()).discard(file_id)
        self._sync_final_move_succeeded_files_to_model()
        self.__model_builder.set_move_failed_files({
            failed_file_id for failed_file_id, count in self.__persist.move_failure_counts.items()
            if count >= Controller.__MAX_MOVE_FAILURES
        })
        self.__reset_download_start_after_local_delete(file_id, path_pair_id)
        if isinstance(file_name, str):
            self.__clear_resume_source_if_staging_absent(file_id, file_name, path_pair_id)
        return self.__invalidate_pending_completion_ancestor_contexts(file_path, path_pair_id)

    def __invalidate_pending_completion_ancestor_contexts(
            self, file_path: Optional[str], path_pair_id: Optional[str],
    ) -> int:
        """Invalidate only retained pending contexts for strict canonical ancestors."""
        if not isinstance(file_path, str) or not file_path:
            return 0
        floors = getattr(self, "_Controller__pending_completion_progress_floors", {})
        identities = getattr(self, "_Controller__pending_completion_progress_floor_identities", {})
        overlays = getattr(self, "_Controller__pending_completion_progress_floor_overlay_ids", set())
        publications = getattr(self, "_Controller__pending_completion_publications", {})
        if not isinstance(floors, dict) or not isinstance(identities, dict) or \
                not isinstance(overlays, set) or not isinstance(publications, dict):
            return 0

        invalidated = 0
        ancestor_path = os.path.dirname(file_path)
        while ancestor_path and ancestor_path != file_path:
            ancestor_id = ModelFile.build_file_id(ancestor_path, path_pair_id)
            has_context = ancestor_id in floors or \
                identities.get(ancestor_id) is not None or \
                ancestor_id in overlays or ancestor_id in publications
            if has_context:
                ModelUpdater._invalidate_pending_completion_progress_floor(self, ancestor_id)
                invalidated += 1
            file_path, ancestor_path = ancestor_path, os.path.dirname(ancestor_path)
        return invalidated

    def __has_pending_completion_transaction(self, file_id: str) -> bool:
        """Whether one exact retired-job publication still owns this row."""
        if not isinstance(file_id, str):
            return False
        pending = getattr(self, "_Controller__pending_completion_file_names", set())
        publications = getattr(self, "_Controller__pending_completion_publications", {})
        return isinstance(pending, set) and isinstance(publications, dict) and \
            any(ModelFile.build_file_id(entry[0], entry[1]) == file_id for entry in pending) and \
            file_id in publications

    def __consume_pending_completion_transaction(self, file_id: str) -> bool:
        """Clear exact retired-job lifecycle state at an explicit reset boundary."""
        if not isinstance(file_id, str):
            return False
        pending = getattr(self, "_Controller__pending_completion_file_names", set())
        had_pending_name = isinstance(pending, set) and any(
            ModelFile.build_file_id(entry[0], entry[1]) == file_id
            for entry in pending
        )
        if isinstance(pending, set):
            self.__pending_completion_file_names = {
                entry for entry in pending
                if ModelFile.build_file_id(entry[0], entry[1]) != file_id
            }
        getattr(self, "_Controller__pending_completion_authority_rebuild_ids", set()).discard(file_id)
        # Floors are generic retired-job lifecycle state.  The updater reads
        # any paired publication identity before clearing Model provenance, so
        # a later job's Model-owned overlay cannot be removed by this reset.
        ModelUpdater._clear_pending_completion_progress_floor(self, file_id)
        return had_pending_name

    def __clear_resume_source_if_staging_absent(
            self, file_id: str, file_name: str, path_pair_id: Optional[str],
    ) -> None:
        """Forget a binding only when its guarded staging artifacts are gone."""
        staging_path = self.__get_staging_path(path_pair_id)
        target = self.__safe_final_move_candidate(staging_path, file_name) \
            if isinstance(staging_path, str) else None
        if target is None:
            return
        candidates = (
            target,
            target + Constants.LFTP_TEMP_FILE_SUFFIX,
            target + ".lftp-pget-status",
            target + Constants.LFTP_TEMP_FILE_SUFFIX + ".lftp-pget-status",
        )
        try:
            if any(os.path.lexists(candidate) for candidate in candidates):
                return
        except OSError:
            return
        self.__persist.resume_source_identities.pop(file_id, None)

    @staticmethod
    def __is_delete_command_action(action: "Controller.Command.Action") -> bool:
        return action in (
            Controller.Command.Action.DELETE_LOCAL,
            Controller.Command.Action.DELETE_REMOTE,
        )

    def __canonical_delete_command_identity(self, command: "Controller.Command") -> str:
        if command.delete_guard_name is not None:
            return command.delete_identity
        identity = command.filename
        try:
            file = self.__model.get_file(command.filename)
        except Exception:
            file = None
        file_id = getattr(file, "file_id", None)
        if isinstance(file_id, str) and file_id:
            identity = file_id
        command.delete_identity = identity
        return identity

    @staticmethod
    def __delete_command_identity(command: "Controller.Command") -> str:
        return getattr(command, "delete_identity", command.filename)

    def __deferred_delete_commands(self) -> List["Controller.Command"]:
        commands = getattr(self, "_Controller__deferred_delete_command_refs", None)
        if not isinstance(commands, list):
            commands = []
            self.__deferred_delete_command_refs = commands
        command_items = cast(list[object], commands)
        if not all(isinstance(command, Controller.Command) for command in command_items):
            self.__deferred_delete_command_refs = []
            return self.__deferred_delete_command_refs
        return cast(list[Controller.Command], command_items)

    def __active_command_matches_delete(
        self,
        command_process: "Controller.CommandProcessWrapper",
        file_id: str,
        action: Optional["Controller.Command.Action"] = None
    ) -> bool:
        if action is not None and command_process.command.action != action:
            return False
        return command_process.file_id == file_id or \
            self.__delete_command_identity(command_process.command) == file_id

    def __queued_command_matches_delete(
        self,
        command: "Controller.Command",
        file_id: str,
        action: Optional["Controller.Command.Action"] = None
    ) -> bool:
        return self.__is_delete_command_action(command.action) and \
            (action is None or command.action == action) and \
            self.__delete_command_identity(command) == file_id

    def __find_pending_delete_command_unlocked(
        self,
        file_id: str,
        action: Optional["Controller.Command.Action"] = None,
        *,
        for_coalescing: bool = False,
    ) -> Optional["Controller.Command"]:
        for command_process in self.__active_command_processes:
            if for_coalescing and not getattr(command_process, "accepts_callback_waiters", True):
                continue
            if self.__active_command_matches_delete(command_process, file_id, action):
                return command_process.command

        with self.__command_queue.mutex:
            for command in self.__command_queue.queue:
                if self.__queued_command_matches_delete(command, file_id, action):
                    return command

        for command in self.__deferred_delete_commands():
            if self.__queued_command_matches_delete(command, file_id, action):
                return command
        return None

    def __has_active_command_for_file_unlocked(self, file_id: str, action: Optional["Controller.Command.Action"] = None) -> bool:
        return any(
            self.__active_command_matches_delete(command_process, file_id, action)
            for command_process in self.__active_command_processes
        )

    def _has_active_command_for_file(self, file_id: str, action: Optional["Controller.Command.Action"] = None) -> bool:
        with self.__command_state_lock():
            return self.__has_active_command_for_file_unlocked(file_id, action)

    __has_active_command_for_file = _has_active_command_for_file

    def __has_pending_delete_command_unlocked(
        self,
        file_id: str,
        action: Optional["Controller.Command.Action"] = None
    ) -> bool:
        return self.__find_pending_delete_command_unlocked(file_id, action) is not None

    def __has_pending_delete_command(
        self,
        file_id: str,
        action: Optional["Controller.Command.Action"] = None
    ) -> bool:
        with self.__command_state_lock():
            return self.__has_pending_delete_command_unlocked(file_id, action)

    def __has_pending_delete_local_command(self, file_id: str) -> bool:
        return self.__has_pending_delete_command(file_id, Controller.Command.Action.DELETE_LOCAL)

    def __local_delete_overlaps_transfer(self, file: ModelFile) -> bool:
        """A folder operation and a transfer underneath it share the same physical tree."""
        owned = self.__queue_dispatch_pending().keys() | self.__deferred_queue_intents_map().keys()
        owned.update(ModelFile.build_file_id(name, pair) for name, pair, _ in self.__active_downloading_file_names)
        owned.update(
            status.file_id for status in self.__last_lftp_statuses or ()
            if getattr(status, "state", None) in (LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING)
        )
        with self.__command_queue.mutex:
            owned.update(command.filename for command in self.__command_queue.queue
                         if command.action == Controller.Command.Action.QUEUE)
        return file.file_id in owned or any(
            self.__pending_completion_overlaps_scope(path, file.full_path)
            for path in self.__startup_recovery_relative_paths(owned, file.path_pair_id)
        )

    def __pending_delete_command_count_unlocked(self) -> int:
        with self.__command_queue.mutex:
            queued_count = sum(
                1
                for command in self.__command_queue.queue
                if self.__is_delete_command_action(command.action)
            )
        return queued_count + len(self.__deferred_delete_commands())

    def __defer_delete_command(
        self,
        command: "Controller.Command",
        deferred_commands: List["Controller.Command"]
    ) -> None:
        with self.__command_state_lock():
            deferred_commands.append(command)
            self.__deferred_delete_commands().append(command)

    def __requeue_deferred_commands(self, deferred_commands: List["Controller.Command"]) -> None:
        with self.__command_state_lock():
            deferred_refs = self.__deferred_delete_commands()
            for deferred_command in deferred_commands:
                if deferred_command in deferred_refs:
                    deferred_refs.remove(deferred_command)
                self.__command_queue.put(deferred_command)

    def __should_auto_purge_local_file(self, file: ModelFile) -> bool:
        if file.is_dir or file.remote_size is not None or file.local_size != 0:
            return False
        if file.state != ModelFile.State.DEFAULT:
            return False
        if self.__is_previously_downloaded(file.full_path, file.path_pair_id) or \
                self.__is_explicitly_stopped(file.full_path, file.path_pair_id):
            return False
        if file.file_id in self.__persist.extracted_file_names:
            return False
        return not self.__has_pending_delete_local_command(file.file_id)

    def __queue_delete_local_process(
        self,
        file: ModelFile,
        post_callback: Callable[[], None],
        command: Optional["Controller.Command"] = None,
        artifact_paths: tuple[str, ...] = (),
        artifact_root: Optional[str] = None,
        delete_primary: bool = True,
        additional_targets: tuple[tuple[str, str, bool], ...] = (),
        primary_target: Optional[tuple[str, str]] = None,
    ) -> "Controller.CommandProcessWrapper":
        delete_local_path, delete_local_name = primary_target or self.__get_delete_local_target(file)
        # A bounded one-result IPC slot reports physical selected-location
        # outcomes for the dual-root operation without retaining new state.
        planned_locations = (1 if delete_primary else 0) + len(additional_targets)
        result_queue = multiprocessing.Queue(maxsize=1) if planned_locations > 1 else None
        process_kwargs: dict[str, object] = {
            "local_path": delete_local_path,
            "file_name": delete_local_name,
            # Preserve the model/plan target kind across the process boundary;
            # DeleteLocalProcess rejects any later filesystem type change.
            "allow_recursive": file.is_dir,
        }
        if artifact_paths:
            process_kwargs["artifact_paths"] = artifact_paths
            process_kwargs["artifact_root"] = artifact_root
        if not delete_primary:
            process_kwargs["delete_primary"] = False
        if additional_targets:
            process_kwargs["additional_targets"] = additional_targets
        if result_queue is not None:
            process_kwargs["result_queue"] = result_queue
        process = DeleteLocalProcess(**process_kwargs)  # type: ignore[arg-type]
        process.set_mp_log_queue(self.__mp_logger.queue, self.__mp_logger.log_level)
        command_wrapper = Controller.CommandProcessWrapper(
            command=command or Controller.Command(Controller.Command.Action.DELETE_LOCAL, file.file_id),
            file_id=file.file_id,
            file_name=file.name,
            process=process,
            post_callback=post_callback,
            await_completion=True,
            event_file=file.detached_snapshot(),
        )
        command_wrapper.delete_local_result_queue = result_queue
        command_wrapper.delete_local_planned_location_count = planned_locations if result_queue is not None else None
        with self.__command_state_lock():
            self.__active_command_processes.append(command_wrapper)
        command_wrapper.process.start()
        return command_wrapper

    def __delete_local_artifact_plan(self, file: ModelFile) -> tuple[tuple[str, ...], Optional[str]]:
        staging_path = self.__get_staging_path(file.path_pair_id)
        if not isinstance(staging_path, str) or not staging_path or not os.path.exists(staging_path):
            return (), None
        return Lftp.get_safe_file_artifact_delete_paths(
            staging_path, self.__canonical_relative_transfer_path(file),
        ), staging_path

    @staticmethod
    def __startup_recovery_relative_paths(file_ids: Iterable[str], pair_id: Optional[str]) -> set[str]:
        if pair_id is None:
            return set(file_ids)
        paths = set()
        for file_id in file_ids:
            if Controller.__file_id_targets_path_pair(file_id, pair_id):
                path = json.loads(file_id)[1]
                if isinstance(path, str) and ModelFile.build_file_id(path, pair_id) == file_id:
                    paths.add(path)
        return paths

    def __startup_recovery_owned_paths(
            self, path_pair_id: Optional[str], ignored_dispatch_file_id: Optional[str] = None,
    ) -> set[str]:
        busy_ids = self.__path_pair_busy_file_ids_locked(path_pair_id, ignored_dispatch_file_id)
        busy_ids.update(self.__queue_dispatch_pending())
        busy_ids.update(self.__deferred_queue_intents_map())
        busy_ids.update(getattr(self, "_Controller__accepted_child_resumes", {}))
        busy_ids.update(
            operation.file_id for operation in getattr(self, "_Controller__lftp_operations", ())
            if operation.action != "status" and operation.file_id is not None
        )
        return self.__startup_recovery_relative_paths(busy_ids, path_pair_id)

    def __write_folder_resume_intent(
            self, file_id: str, identity: Optional[tuple[str, str]], *, stopped_id: Optional[str] = None,
            retire_presentation: bool = True,
    ) -> bool:
        writer = getattr(self, "_Controller__persist_controller_state", None)
        if writer is None:
            return False
        with self.__persist.state_transaction():
            intents = self.__persist.folder_resume_intents
            prior = intents.get(file_id)
            if prior == identity:
                return True
            if identity is None:
                intents.pop(file_id, None)
            else:
                intents[file_id] = identity
            stopped = self.__persist.stopped_file_names
            had_stop_marker = stopped_id is not None and stopped_id in stopped
            if stopped_id is not None:
                stopped.add(stopped_id)
            try:
                writer()
            except (OSError, ValueError, TypeError):
                if prior is None:
                    intents.pop(file_id, None)
                else:
                    intents[file_id] = prior
                if stopped_id is not None and not had_stop_marker:
                    stopped.discard(stopped_id)
                self.logger.warning("Could not save folder restart intent", exc_info=True)
                return False
        if identity is None and retire_presentation:
            self.__retire_startup_folder_presentation(file_id)
        return True

    def __retire_startup_folder_presentation(self, file_id: str) -> None:
        self.__model_builder.clear_startup_folder_progress(file_id)
        # Do not acquire another shared lock for ordinary transfers or Stop.
        if self.__model.has_startup_folder_queue(file_id) is True:
            with self.__model_lock:
                self.__model.retire_startup_folder_queue(file_id)

    def __cancel_folder_resume_for(self, file: ModelFile, *, stopped: bool = False) -> bool:
        prior = self.__folder_resume_for(file)
        if prior is None:
            return True
        folder_id, _ = prior
        return self.__write_folder_resume_intent(folder_id, None, stopped_id=file.file_id if stopped else None)

    def __folder_resume_for(self, file: ModelFile) -> Optional[tuple[str, tuple[str, str]]]:
        folder_id = ModelFile.build_file_id(file.full_path.split("/", 1)[0], file.path_pair_id)
        intents = getattr(self.__persist, "folder_resume_intents", None)
        intent = intents.get(folder_id) if isinstance(intents, dict) else None
        return (folder_id, intent) if intent is not None else None

    def __folder_resume_identity(
            self, file: ModelFile, source: Optional[SystemFile] = None,
    ) -> Optional[tuple[str, str]]:
        if not isinstance(self.__lftp, Lftp) or not file.is_dir or file.full_path != file.name:
            return None
        pair = self.__get_path_pair(file.path_pair_id)
        if file.path_pair_id is not None and pair is None:
            return None
        if source is None:
            source = self.__model_builder.get_remote_source_root(file.file_id)
        paths = self.__resolve_safe_final_move_paths(file.name, file.path_pair_id)
        if source is None or not source.is_dir or paths is None:
            return None
        staging_root, final_root, _, _ = paths
        custody = []
        for root in (staging_root, final_root):
            info = os.lstat(root)
            if not stat.S_ISDIR(info.st_mode):
                return None
            # Mount namespaces and synthetic mount roots can change device or
            # inode identity on replacement. Bind the configured and resolved
            # paths here, then verify every retained staging artifact on replay.
            custody.append((os.path.abspath(root), os.path.realpath(root)))
        config = self.__context.config.lftp
        binding = (
            file.file_id, config.protocol, config.remote_address, config.remote_port, config.remote_username,
            pair.remote_path if pair is not None else self.__legacy_remote_path,
            config.use_temp_file, Controller.__get_exclude_patterns(self), custody,
        )
        return stream_root_fingerprint(source), hashlib.sha256(json.dumps(binding).encode("utf-8")).hexdigest()

    def __retire_verified_final_folder_resumes(self) -> None:
        # Independently committed child moves can publish the folder as
        # Downloaded without routing it through the root move callback.
        intents = getattr(self.__persist, "folder_resume_intents", None)
        if not isinstance(intents, dict) or not intents:
            return
        for file_id, identity in tuple(intents.items()):
            try:
                # Only root Queue records are admitted. A stale record for a
                # disappeared root must not search every model descendant.
                file = self.__model.get_file(file_id)
                if file.state == ModelFile.State.DOWNLOADED and \
                        self.is_path_pair_reconciled(file.path_pair_id) and \
                        self.__model_builder.has_verified_final_folder_identity(file_id) and \
                        self.__folder_resume_identity(file) == identity:
                    self.__write_folder_resume_intent(file_id, None)
            except (ModelError, OSError):
                continue

    def __folder_resume_staging_bytes(
            self, file: ModelFile, source: SystemFile,
    ) -> Optional[dict[str, int]]:
        """Count verified retained Stage coverage while validating the restart."""
        paths = self.__resolve_safe_final_move_paths(file.name, file.path_pair_id)
        if paths is None:
            return None
        _, _, stage, _ = paths
        try:
            if not stat.S_ISDIR(os.lstat(stage).st_mode):
                return None
        except FileNotFoundError:
            # A committed Queue can precede its first staged write.
            return {}
        remote = {}
        pending = [("", source)]
        while pending:
            parent, node = pending.pop()
            remote[parent] = node
            if node.is_dir:
                pending.extend(((parent + "/" if parent else "") + child.name, child)
                               for child in node.iter_children())

        def propagate(error: OSError) -> None:
            raise error

        suffix = Constants.LFTP_TEMP_FILE_SUFFIX
        status_suffix = ".lftp-pget-status"
        lftp_config = self.__context.config.lftp
        single_stream_temp = lftp_config.use_temp_file is True and \
            lftp_config.num_max_connections_per_dir_file == 1
        retained_bytes: dict[str, int] = {}
        for directory, directories, filenames in os.walk(stage, onerror=propagate, followlinks=False):
            parent = os.path.relpath(directory, stage).replace(os.sep, "/")
            prefix = "" if parent == "." else parent + "/"
            filename_set = set(filenames)
            for name in directories:
                remote_dir = remote.get(prefix + name)
                if remote_dir is None or not remote_dir.is_dir or \
                        self.__safe_recovery_staging_entry(stage, prefix + name, True) is None:
                    return None
            for name in filenames:
                relative = prefix + name
                if self.__safe_recovery_staging_entry(stage, relative, False) is None:
                    return None
                location = os.path.join(directory, name)
                local = os.lstat(location)
                if not stat.S_ISREG(local.st_mode):
                    return None
                if name.endswith(suffix) and name[:-len(suffix)] in filename_set:
                    return None
                if relative not in remote and name.endswith(status_suffix):
                    payload = name[:-len(status_suffix)]
                    if payload not in filename_set:
                        return None
                    relative_payload = prefix + payload
                    remote_payload = remote.get(relative_payload)
                    if relative_payload.endswith(suffix):
                        alternate = remote.get(relative_payload[:-len(suffix)])
                        if remote_payload is not None and alternate is not None:
                            return None
                        if alternate is not None:
                            relative_payload = relative_payload[:-len(suffix)]
                            remote_payload = alternate
                    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
                    with os.fdopen(os.open(location, flags), "rb") as handle:
                        if not os.path.samestat(local, os.fstat(handle.fileno())):
                            return None
                        status = parse_lftp_pget_status_bytes(handle.read(MAX_LFTP_PGET_STATUS_BYTES + 1))
                    payload_info = os.lstat(os.path.join(directory, payload))
                    if remote_payload is None or remote_payload.is_dir or status is None or \
                            status.total_size != remote_payload.size or \
                            not stat.S_ISREG(payload_info.st_mode) or \
                            not status.covered_size <= payload_info.st_size <= status.total_size or \
                            (status.base_segment_overrun and payload_info.st_size != status.total_size):
                        return None
                    retained_bytes[relative_payload] = status.covered_size
                elif name + status_suffix in filename_set:
                    # The checkpoint's own entry verifies the exact payload.
                    if relative + status_suffix in remote:
                        return None
                elif single_stream_temp and relative not in remote and name.endswith(suffix):
                    # A one-connection mirror writes a contiguous .lftp partial
                    # without a pget map. The caller has already matched the
                    # saved source tree and the configured storage paths.
                    base_name = name[:-len(suffix)]
                    remote_payload = remote.get(prefix + base_name)
                    if remote_payload is None or remote_payload.is_dir or \
                            remote_payload.mtime_ns is None or local.st_nlink != 1 or \
                            not 0 <= local.st_size < remote_payload.size or \
                            base_name + status_suffix in filename_set or \
                            relative + status_suffix in remote or \
                            prefix + base_name + status_suffix in remote:
                        return None
                    if local.st_size and not Lftp.has_contiguous_prefix(location, local):
                        return None
                    retained_bytes[prefix + base_name] = local.st_size
                else:
                    remote_payload = remote.get(relative)
                    if remote_payload is None or remote_payload.is_dir or \
                            remote_payload.mtime_ns is None or local.st_size != remote_payload.size or \
                            local.st_mtime_ns // 1_000_000_000 != remote_payload.mtime_ns // 1_000_000_000:
                        return None
                    retained_bytes[relative] = remote_payload.size
        return retained_bytes

    def __recover_interrupted_downloads(
            self, remote_files: list[SystemFile], *, path_pair_ids: Optional[set[Optional[str]]] = None,
    ) -> None:
        enabled_scopes: set[Optional[str]] = set(self.__path_pairs_by_id) or {None}
        requested_scopes = enabled_scopes if path_pair_ids is None else path_pair_ids & enabled_scopes
        scopes = requested_scopes - self.__startup_recovered_path_pair_ids
        if not scopes:
            self.__startup_recovery_done = enabled_scopes.issubset(self.__startup_recovered_path_pair_ids)
            return
        retry_scopes: set[Optional[str]] = set()
        dispatched = stopped = owned = 0
        suffix = Constants.LFTP_TEMP_FILE_SUFFIX
        remote_files_by_pair: dict[Optional[str], dict[str, SystemFile]] = {}
        def add_remote_file(remote_file: SystemFile, relative_path: str, path_pair_id: Optional[str]) -> None:
            remote_files_by_pair.setdefault(path_pair_id, {})[relative_path] = remote_file
            iter_children = getattr(remote_file, "iter_children", None)
            if remote_file.is_dir and callable(iter_children):
                for child in iter_children():
                    add_remote_file(child, relative_path + "/" + child.name, path_pair_id)

        for remote_file in remote_files:
            pair_id = getattr(remote_file, "path_pair_id", None)
            if pair_id in scopes:
                add_remote_file(remote_file, remote_file.name, pair_id)

        staging_roots = self.__path_pair_staging_paths or {None: self.__staging_path}
        for path_pair_id in scopes:
            remote_files_for_pair = remote_files_by_pair.get(path_pair_id, {})
            folder_intents = self.__startup_recovery_relative_paths(
                getattr(self.__persist, "folder_resume_intents", {}), path_pair_id,
            )
            if not remote_files_for_pair:
                for folder in folder_intents:
                    self.__retire_startup_folder_presentation(ModelFile.build_file_id(folder, path_pair_id))
                continue
            staging_path = staging_roots.get(path_pair_id)
            if staging_path is None:
                continue
            try:
                staging_entries = os.listdir(staging_path)
            except OSError as error:
                self.logger.warning("Failed to inspect staging path '%s': %s", staging_path, error)
                retry_scopes.add(path_pair_id)
                continue
            owned_paths = self.__startup_recovery_owned_paths(path_pair_id)
            stopped_paths = self.__startup_recovery_relative_paths(self.__persist.stopped_file_names, path_pair_id)

            # Root entries retain the historical directory-MIRROR recovery
            # behavior.  Add only nested pget temporary files: an exact
            # recursive remote-file match is still required below, and the
            # safe-entry check validates every path component before use.
            nested_checkpoint_roots: set[str] = set()
            try:
                for current_root, directories, files in os.walk(staging_path, followlinks=False):
                    relative_root = os.path.relpath(current_root, staging_path)
                    if relative_root in (".", ""):
                        # The saved directory Queue will validate its own
                        # staging tree without the historical leaf launcher.
                        directories[:] = [name for name in directories if name not in folder_intents]
                        continue
                    for filename in files:
                        relative_file = os.path.join(relative_root, filename).replace(os.sep, "/")
                        sidecar_path = self.__safe_recovery_staging_entry(
                            staging_path, relative_file + ".lftp-pget-status", False,
                        )
                        if sidecar_path is not None and Lftp.is_valid_pget_status_file(sidecar_path):
                            staging_entries.append(relative_file)
                            nested_checkpoint_roots.add(relative_file.split("/", 1)[0])
            except OSError:
                pass

            for folder in folder_intents:
                remote_folder = remote_files_for_pair.get(folder)
                folder_id = ModelFile.build_file_id(folder, path_pair_id)
                if remote_folder is None or not remote_folder.is_dir or any(
                        self.__pending_completion_overlaps_scope(other, folder)
                        for other in owned_paths | stopped_paths
                ):
                    self.__retire_startup_folder_presentation(folder_id)
                    continue
                self.queue_command(Controller.Command(
                    Controller.Command.Action.QUEUE, folder_id,
                    origin="startup_recovery",
                ))

            for entry in staging_entries:
                if entry.split("/", 1)[0] in folder_intents:
                    # The normal directory Queue owns its retained children.
                    continue
                entry_path = self.__safe_recovery_staging_entry(staging_path, entry, False)
                if entry.endswith(suffix):
                    if entry_path is None:
                        continue
                    file_name = entry[:-len(suffix)]
                    remote_file = remote_files_for_pair.get(file_name)
                    if getattr(remote_file, "is_dir", None) is not False or \
                            remote_files_for_pair.get(entry) is not None:
                        continue
                    # A direct target beside its historical temp form is an
                    # ambiguous legacy partial. Let neither artifact reach a
                    # resume command; LFTP cannot prove which bytes belong to
                    # the observed v0.9.2 start.
                    if file_name in staging_entries:
                        continue
                    is_dir = False
                elif (directory_path := self.__safe_recovery_staging_entry(
                        staging_path, entry, True)) is not None:
                    if entry in nested_checkpoint_roots:
                        continue
                    entry_path = directory_path
                    try:
                        directory_children = os.listdir(entry_path)
                        has_temp_children = any(child.endswith(suffix) for child in directory_children)
                        # A nested PGET temp is never safe to flatten into an
                        # ancestor MIRROR.  A valid matching sidecar permits
                        # standalone resume; a missing or invalid sidecar is
                        # deliberately left untouched and fails closed.
                        has_nested_pget_temp = False
                        has_ambiguous_nested_suffix = False
                        for nested_root, _nested_dirs, nested_files in os.walk(entry_path, followlinks=False):
                            nested_relative_root = os.path.relpath(nested_root, staging_path)
                            for child in nested_files:
                                if not child.endswith(suffix):
                                    continue
                                has_temp_children = True
                                relative_file = os.path.join(
                                    nested_relative_root, child,
                                ).replace(os.sep, "/")
                                non_suffix_remote = remote_files_for_pair.get(
                                    relative_file[:-len(suffix)],
                                )
                                suffix_remote = remote_files_for_pair.get(relative_file)
                                is_non_suffix_leaf = non_suffix_remote is not None and \
                                    getattr(non_suffix_remote, "is_dir", None) is False
                                is_suffix_payload = suffix_remote is not None and \
                                    getattr(suffix_remote, "is_dir", None) is False
                                # A suffix local artifact is a PGET temp only
                                # when the exact non-suffix remote leaf exists.
                                # A suffix remote leaf alone is a real payload;
                                # every other association is ambiguous.
                                if is_non_suffix_leaf and suffix_remote is None:
                                    has_nested_pget_temp = True
                                elif not is_suffix_payload or non_suffix_remote is not None:
                                    has_ambiguous_nested_suffix = True
                                    break
                            if has_ambiguous_nested_suffix:
                                break
                    except OSError:
                        continue
                    if not has_temp_children or has_nested_pget_temp or has_ambiguous_nested_suffix:
                        continue
                    file_name = entry
                    is_dir = True
                else:
                    direct_sidecar = self.__safe_recovery_staging_entry(
                        staging_path, entry + ".lftp-pget-status", False,
                    )
                    if direct_sidecar is not None and Lftp.is_valid_pget_status_file(direct_sidecar):
                        file_name = entry
                        is_dir = False
                    else:
                    # v0.9.2 could leave a direct sidecarless get target.
                    # Discover it only when the persisted confirmed-start
                    # evidence already satisfies the legacy migration gate and
                    # its physical shape is one bounded regular partial. Any
                    # map or second target remains fail-closed.
                        if entry_path is None:
                            continue
                        remote_file = remote_files_for_pair.get(entry)
                        file_id = ModelFile.build_file_id(entry, path_pair_id)
                        source_identity = self.__resume_source_identity(remote_file) if remote_file is not None else None
                        if remote_file is None or not self.__allow_legacy_file_resume(
                                file_id, False, source_identity,
                        ) or any(candidate in staging_entries for candidate in (
                            entry + suffix,
                            entry + ".lftp-pget-status",
                            entry + suffix + ".lftp-pget-status",
                        )):
                            continue
                        try:
                            entry_stat = os.lstat(entry_path)
                        except OSError:
                            continue
                        if not stat.S_ISREG(entry_stat.st_mode) or \
                                entry_stat.st_size > source_identity[0]:
                            continue
                        file_name = entry
                        is_dir = False

                remote_file = remote_files_for_pair.get(file_name)
                if remote_file is None or \
                        not isinstance(getattr(remote_file, "is_dir", None), bool) or \
                        remote_file.is_dir != is_dir or \
                        self.__is_previously_downloaded(file_name, path_pair_id):
                    continue
                if any(file_name == path or file_name.startswith(path + "/") or
                       (is_dir and path.startswith(file_name + "/")) for path in stopped_paths):
                    stopped += 1
                    continue
                if any(self.__pending_completion_overlaps_scope(path, file_name) for path in owned_paths):
                    owned += 1
                    continue

                path_pair = self.__get_path_pair(path_pair_id)
                final_root = path_pair.local_path if path_pair is not None else self.__legacy_local_path
                final_path = os.path.join(final_root, file_name)
                try:
                    if not is_dir and os.path.isfile(final_path) and os.path.getsize(final_path) == remote_file.size:
                        # A completed final target wins over stale staging
                        # artifacts left by an interrupted previous process.
                        continue
                except OSError:
                    pass
                try:
                    file_id = ModelFile.build_file_id(file_name, path_pair_id)
                    operation_sequence = self.__next_lftp_operation_sequence(file_id)
                    source_identity = self.__resume_source_identity(remote_file)
                    allow_resume = self.__allow_file_resume(file_id, is_dir, source_identity)
                    allow_legacy_get_resume = self.__allow_legacy_file_resume(
                        file_id, is_dir, source_identity,
                    )
                    self.__log_stop_resume_trace(
                        "recover_interrupted_download",
                        file_id,
                        file_name,
                        path_pair_id,
                        is_dir,
                        None,
                        path_pair.remote_path if path_pair is not None else None,
                        staging_path,
                        False
                    )
                    queue_kwargs: dict[str, object] = {}
                    exclude_patterns = self.__transfer_exclude_patterns(
                        file_id, is_dir, None, path_pair_id=path_pair_id,
                    )
                    if exclude_patterns:
                        queue_kwargs["exclude_patterns"] = exclude_patterns
                    if self.__uses_async_lftp_owner() and not is_dir:
                        queue_kwargs["allow_resume"] = allow_resume
                        if source_identity is not None:
                            queue_kwargs["expected_size"] = source_identity[0]
                        if allow_legacy_get_resume:
                            queue_kwargs["allow_legacy_get_resume"] = True
                    # Startup recovery is outside the exact normal Queue
                    # breadcrumb path.  Preserve its transfer behavior while
                    # preventing the generic executor fallback from attaching
                    # diagnostic state to this lifecycle.
                    queue_diagnostic_recorder = None
                    def queue_lftp(
                            file_name: str = file_name,
                            is_dir: bool = is_dir,
                            remote_base_dir_path: Optional[str] =
                                path_pair.remote_path if path_pair is not None else None,
                            local_base_dir_path: Optional[str] = staging_path,
                            staging_entry: str = entry,
                            queue_kwargs: dict[str, object] = queue_kwargs,
                            diagnostic_recorder: Optional[Callable[[str, dict[str, object]], None]] =
                                queue_diagnostic_recorder,
                    ) -> object:
                        if self.__safe_recovery_staging_entry(
                                local_base_dir_path, staging_entry, is_dir) is None:
                            raise LftpError("Interrupted recovery staging artifact is unsafe")
                        diagnostic_kwargs = {
                            "diagnostic_recorder": diagnostic_recorder,
                        } if diagnostic_recorder is not None else {}
                        return self.__lftp.queue(
                            file_name,
                            is_dir,
                            remote_base_dir_path=remote_base_dir_path,
                            local_base_dir_path=local_base_dir_path,
                            **queue_kwargs,
                            **diagnostic_kwargs,
                        )
                    if self.__uses_async_lftp_owner():
                        pending = self.__queue_dispatch_pending()
                        dispatch = PendingQueueDispatch(
                            time.monotonic(), file_name, path_pair_id, is_dir, operation_sequence,
                            source_identity if not allow_resume else None,
                        )
                        pending[file_id] = dispatch
                        submitted = False
                        try:
                            submitted = self.__submit_lftp_operation(
                                "queue", queue_lftp, file_id, operation_sequence,
                                diagnostic_recorder=queue_diagnostic_recorder,
                                diagnostic_admission_attempted=True,
                            )
                        finally:
                            if not submitted and pending.get(file_id) is dispatch:
                                pending.pop(file_id, None)
                        if not submitted:
                            self.logger.warning(
                                "Failed to recover interrupted download '%s' from '%s': "
                                "transfer backend is shutting down",
                                file_name,
                                staging_path,
                            )
                            _record_fractional_queue_trace(self, file_id, "startup_recovery_queue_dispatch", lambda: {
                                "schema": "fractional_mtime_redownload.startup_recovery_queue_dispatch.v2",
                                "dispatch_mode": "async_future",
                                "outcome": "backend_rejection",
                                "future_outcome": "backend_rejection",
                                "status_acknowledgement": "not_applicable",
                                "result": "rejected",
                                "reason": "backend_shutting_down",
                            })
                            continue
                        _record_fractional_queue_trace(self, file_id, "startup_recovery_queue_dispatch", lambda: {
                            "schema": "fractional_mtime_redownload.startup_recovery_queue_dispatch.v2",
                            "dispatch_mode": "async_future",
                            "future_outcome": "pending",
                            "status_acknowledgement": "pending",
                            "result": "submitted",
                        })
                    else:
                        if queue_lftp() is False:
                            _record_fractional_queue_trace(self, file_id, "startup_recovery_queue_dispatch", lambda: {
                                "schema": "fractional_mtime_redownload.startup_recovery_queue_dispatch.v2",
                                "dispatch_mode": "sync_backend",
                                "future_outcome": "backend_rejection",
                                "status_acknowledgement": "not_applicable",
                                "result": "rejected",
                            })
                            continue
                        _record_fractional_queue_trace(self, file_id, "startup_recovery_queue_dispatch", lambda: {
                            "schema": "fractional_mtime_redownload.startup_recovery_queue_dispatch.v2",
                            "dispatch_mode": "sync_backend",
                            "future_outcome": "not_applicable",
                            "status_acknowledgement": "pending",
                            "result": "submitted",
                        })
                    owned_paths.add(file_name)
                    self.__startup_recovery_owners[file_id] = (file_name, path_pair_id)
                    self.__next_lftp_status_poll_at = None
                    self.__lftp_idle_status_authoritative = False
                    dispatched += 1
                    self.logger.info("Recovered interrupted download '%s' from '%s'", file_name, staging_path)
                except (LftpError, RcloneTransferError) as error:
                    _record_fractional_queue_trace(self, file_id, "startup_recovery_queue_dispatch", lambda: {
                        "schema": "fractional_mtime_redownload.startup_recovery_queue_dispatch.v2",
                        "dispatch_mode": "async_future" if self.__uses_async_lftp_owner() else "sync_backend",
                        "future_outcome": "error",
                        "status_acknowledgement": "not_applicable",
                        "result": "rejected",
                        "reason": "backend_error",
                    })
                    self.logger.warning(
                        "Failed to recover interrupted download '%s' from '%s': %s",
                        file_name,
                        staging_path,
                        error
                    )
        self.__startup_recovered_path_pair_ids.update(scopes - retry_scopes)
        self.__startup_recovery_done = enabled_scopes.issubset(self.__startup_recovered_path_pair_ids)
        self.logger.info(
            "Startup recovery attempted %d scope(s), submitted %d checkpoint(s), "
            "skipped %d stopped and %d owned candidate(s); %d scope(s) await reconciliation",
            len(scopes), dispatched, stopped, owned,
            len(enabled_scopes - self.__startup_recovered_path_pair_ids),
        )

    def __queue_dispatch_pending(self) -> Dict[str, PendingQueueDispatch]:
        with self.__work_state_lock:
            pending = getattr(self, "_Controller__pending_queue_dispatches", None)
            if not isinstance(pending, dict):
                pending = {}
                self.__pending_queue_dispatches = pending
            pending_items = cast(dict[object, object], pending)
            if not all(
                isinstance(file_id, str) and isinstance(dispatch, PendingQueueDispatch)
                for file_id, dispatch in pending_items.items()
            ):
                self.__pending_queue_dispatches = {}
                return self.__pending_queue_dispatches
            return cast(dict[str, PendingQueueDispatch], pending_items)

    def __reconcile_queue_dispatch_pending(self) -> None:
        pending = self.__queue_dispatch_pending()
        for file_id in list(pending):
            try:
                self.__model.get_file(file_id)
            except ModelError:
                dispatch = pending[file_id]
                # Model indexes roots only. Resolve a nested dispatch inside
                # its exact pair/root, rather than scanning unrelated trees.
                parts = dispatch.name.split("/")
                current = None
                if len(parts) > 1 and all(part not in ("", ".", "..") for part in parts) and \
                        "\\" not in dispatch.name and \
                        ModelFile.build_file_id(dispatch.name, dispatch.path_pair_id) == file_id:
                    try:
                        current = self.__model.get_file(ModelFile.build_file_id(parts[0], dispatch.path_pair_id))
                        for part in parts[1:]:
                            if not current.is_dir:
                                current = None
                                break
                            matches = [child for child in current.iter_children() if child.name == part]
                            if len(matches) != 1:
                                current = None
                                break
                            current = matches[0]
                    except ModelError:
                        current = None
                if current is not None and current.file_id == file_id:
                    continue
                del pending[file_id]
                _record_fractional_queue_trace(
                    self, file_id, "queue_pending_dispatch_retired", lambda: {
                        "schema": "fractional_mtime_redownload.queue_pending.v1",
                        "phase": "pending_dispatch_retired",
                        "retirement_reason": "model_missing",
                        "operation_sequence_present": type(
                            dispatch.operation_sequence
                        ) is int and dispatch.operation_sequence > 0,
                    }, flow_id=_fractional_queue_flow_id(
                        self, file_id, dispatch.operation_sequence,
                    ),
                )
                continue

    def __has_final_folder_queue_proof(self, file_id: str, dispatch: PendingQueueDispatch) -> bool:
        receipt = dispatch.final_folder
        pair_id = dispatch.path_pair_id
        if (receipt is None or not receipt.acknowledged or not receipt.child_placed
                or pair_id is None or self.__path_pair_refresh_requested
                or receipt.refresh_generation != self.__path_pair_refresh_generation
                or self.__lftp_operation_sequences.get(file_id) != dispatch.operation_sequence
                or self.__is_explicitly_stopped(dispatch.name, pair_id)
                or not self.is_path_pair_reconciled(pair_id)):
            return False
        try:
            root = self.__model.get_file(file_id)
        except ModelError:
            return False
        if (not root.is_dir or root.path_pair_id != pair_id or root.full_path != dispatch.name
                or self.__current_local_root_scan_proof(root, allow_reconciled=True) is None
                or not self.__model_builder.has_verified_final_folder_identity(file_id)):
            return False
        source = self.__model_builder.get_remote_source_root(file_id)
        if source is receipt.source:
            return True
        accepted = self.__progressive_remote_scan_state.accepted_root_source(pair_id, dispatch.name)
        if accepted is None or accepted[0] is not source:
            return False
        if receipt.fingerprint is not None:
            return accepted[1] == receipt.fingerprint
        # Queue can use a reconciled root before the accumulator has a
        # committed fingerprint for that same object. After verified child
        # placement and a current Final scan, compare that saved source once.
        return source == receipt.source

    def _reconcile_pending_queue_dispatches_from_fresh_status(
            self, statuses: Sequence[LftpJobStatus] | Set[str],
            idle_completion_proven_file_ids: Optional[Set[str]] = None,
            diagnostic_statuses: Optional[Sequence[LftpJobStatus]] = None,
            filtered_status_file_ids: Optional[Set[str]] = None,
            poll_correlation: Optional[str] = None,
            retired_final_folder_file_ids: Optional[Set[str]] = None,
    ) -> set[tuple[str, Optional[str], Optional[str]]]:
        """Retire acknowledged Queue intent when a fresh idle poll sees no job.

        A prompt can accept a small GET and complete it before its first status
        listing.  The dispatch still owns the optimistic Queue rendering until
        a fresh transport reconciliation; once that reconciliation is
        authoritatively idle, hand the identity to ModelUpdater's existing
        pending-completion owner.  This is intentionally not a download-start
        confirmation: only a RUNNING status may commit resume provenance or
        start-lifecycle effects.

        ``diagnostic_statuses`` is the raw fresh snapshot retained by
        ModelUpdater before malformed rows are filtered for model behavior.
        Membership is unknown when that raw evidence is unavailable or when a
        matching row was filtered; the operational ``statuses`` argument keeps
        its existing post-filter semantics. ``poll_correlation`` is the
        already-consumed opaque correlation for this exact status poll; it is
        projected only alongside one exact, retained target row.

        ``retired_final_folder_file_ids`` receives folders whose committed
        child placement is already covered by the current Final scan.
        """
        def record_ack(file_id: str, dispatch: PendingQueueDispatch, acknowledgement: str,
                       future_outcome: str, result: str, **evidence: str) -> None:
            _record_fractional_queue_trace(self, file_id, "queue_status_ack", lambda: {
                "schema": "fractional_mtime_redownload.queue_status_ack.v2",
                "status_acknowledgement": acknowledgement, "future_outcome": future_outcome,
                "result": result, **evidence,
            }, flow_id=_fractional_queue_flow_id(self, file_id, dispatch.operation_sequence))

        pending = self.__queue_dispatch_pending()
        recovery_owners = self.__startup_recovery_owners
        status_counts: dict[str, int] = {}
        membership_is_exact = diagnostic_statuses is not None
        membership_statuses = diagnostic_statuses if diagnostic_statuses is not None else statuses
        membership_statuses_by_file_id = {
            status.file_id: status for status in membership_statuses
            if isinstance(status, LftpJobStatus)
        }
        statuses_by_file_id = {
            status.file_id: status for status in statuses if isinstance(status, LftpJobStatus)
        }
        for status in membership_statuses:
            if isinstance(status, LftpJobStatus) and isinstance(status.file_id, str):
                status_counts[status.file_id] = status_counts.get(status.file_id, 0) + 1
        active_file_ids = set(statuses_by_file_id) if statuses_by_file_id else {
            file_id for file_id in statuses if isinstance(file_id, str)
        }
        retired_without_running: set[tuple[str, Optional[str], Optional[str]]] = set()
        for file_id in list(pending):
            if pending[file_id].guarded_staging is not None:
                # The staged-folder admission still owns its HTTP callback
                # and restart intent until the exact worker result is harvested.
                continue
            # This is the only Queue lifecycle status-membership attribution.
            # The caller invokes this method only after a fresh healthy poll,
            # and the file-specific pending dispatch supplies the exact flow.
            # Do not infer identity from a global status poll or oldest pending
            # dispatch.
            try:
                dispatch = pending[file_id]
                membership_recorder = self.__incoming_recovery_flow_recorder(
                    file_id, dispatch.operation_sequence, create=False,
                )
                if membership_recorder is not None:
                    status_count = status_counts.get(file_id, 1 if file_id in active_file_ids else 0)
                    filtered = isinstance(filtered_status_file_ids, set) and file_id in filtered_status_file_ids
                    if not membership_is_exact:
                        # A caller that has no raw snapshot cannot establish
                        # exact membership; the supplied status list may have
                        # already been filtered.
                        membership = "unknown"
                        status_state = "unknown"
                        membership_reason = "unknown"
                    elif filtered:
                        membership = "unknown"
                        status_state = "unknown"
                        membership_reason = "filtered"
                    elif status_count == 0:
                        membership = "absent"
                        status_state = "none"
                        membership_reason = "none"
                    elif status_count == 1:
                        status = membership_statuses_by_file_id.get(file_id)
                        status_state = (
                            "queued" if status is not None and status.state == LftpJobStatus.State.QUEUED
                            else "running" if status is not None and status.state == LftpJobStatus.State.RUNNING
                            else "unknown"
                        )
                        membership = "present" if status_state != "unknown" else "unknown"
                        membership_reason = "none" if membership == "present" else "unknown"
                    else:
                        membership = "ambiguous"
                        status_state = "unknown"
                        membership_reason = "unknown"
                    membership_fields: dict[str, object] = {
                        "phase": "status",
                        "status_health": "healthy",
                        "membership": membership,
                        "membership_reason": membership_reason,
                        "status_state": status_state,
                        "status_count_bucket": (
                            "unknown" if not membership_is_exact else
                            "0" if status_count == 0 else "1" if status_count == 1 else "2+"
                        ),
                        "fresh": True,
                        "healthy": True,
                    }
                    if membership == "present" and status_count == 1 and status is not None:
                        try:
                            status_type = status.type
                            if isinstance(status_type, LftpJobStatus.Type):
                                membership_fields["job_type"] = status_type.value
                            job_correlation = status.job_correlation
                        except Exception:
                            job_correlation = None
                        if type(job_correlation) is str and re.fullmatch(
                                r"lftp-job:[0-9a-f]{16}", job_correlation,
                        ):
                            membership_fields["job_correlation"] = job_correlation
                        if type(poll_correlation) is str and re.fullmatch(
                                r"lftp-poll:[0-9a-f]{16}", poll_correlation,
                        ):
                            membership_fields["poll_correlation"] = poll_correlation
                    membership_recorder("status_membership", membership_fields)
            except Exception:
                pass
            status = statuses_by_file_id.get(file_id)
            if file_id in active_file_ids:
                dispatch = pending[file_id]
                if status is not None and status.state == LftpJobStatus.State.QUEUED:
                    record_ack(file_id, dispatch, "queued", "not_observed", "pending")
                    # A raw QUEUED row is only acknowledgement that the
                    # backend accepted the operation.  Keep the accepted
                    # dispatch until RUNNING is authoritative or a fresh
                    # healthy idle snapshot transfers it to completion
                    # ownership, including dispatches without resume data.
                    continue
                if dispatch.resume_source_identity is not None:
                    if status is None or status.state != LftpJobStatus.State.RUNNING or status.type not in (
                            LftpJobStatus.Type.GET, LftpJobStatus.Type.PGET,
                    ):
                        record_ack(file_id, dispatch, "ambiguous", "not_observed", "pending",
                                   reason="running_identity_unproven")
                        # A queued status has not reset an old map yet. Keep
                        # this existing dispatch until a running GET/PGET is
                        # authoritative; otherwise a restart could trust the
                        # stale on-disk map under the replacement identity.
                        continue
                    # A replacement binding is durable only after LFTP has
                    # authoritatively started the fresh GET/PGET.  Recording
                    # it at prompt acknowledgement could authorize an old map
                    # after a crash before the queued job starts.
                    self.__persist.resume_source_identities[file_id] = dispatch.resume_source_identity
                # A fresh healthy transport snapshot has made the accepted
                # lifecycle authoritative. The model's active-state guard now
                # owns duplicate suppression.
                if file_id in recovery_owners and membership_is_exact and status_counts.get(file_id) == 1 and \
                        status is not None and status is membership_statuses_by_file_id.get(file_id):
                    self.__model_builder.confirm_startup_folder_progress(file_id, status)
                record_ack(file_id, dispatch, "running", "not_observed", "accepted",
                           retirement_reason="running_status_observed")
                del pending[file_id]
                continue

            if active_file_ids:
                # The snapshot is not idle, so an absent job remains
                # ambiguous until its next authoritative reconciliation.
                dispatch = pending[file_id]
                record_ack(file_id, dispatch, "ambiguous", "not_observed", "pending",
                           reason="other_active_work")
                continue
            dispatch = pending[file_id]
            matching_queue_operations = [
                operation for operation in getattr(self, "_Controller__lftp_operations", [])
                if operation.action == "queue" and operation.file_id == file_id and
                operation.operation_sequence == dispatch.operation_sequence
            ]
            future_outcome = "not_observed"
            if matching_queue_operations:
                operation = matching_queue_operations[-1]
                if not operation.future.done():
                    record_ack(file_id, dispatch, "future_pending", "pending", "pending")
                    continue
                completion = LftpCompletion.harvest(operation)
                future_outcome = completion.queue_future_outcome
                if completion.failed:
                    record_ack(file_id, dispatch, "rejected", future_outcome, "rejected",
                               retirement_reason="queue_future_rejected")
                    # Let the ordinary queue failure path restore its command
                    # lifecycle, but never let its stale intent become a
                    # completion candidate in the interim.
                    del pending[file_id]
                    if file_id in recovery_owners:
                        self.__model_builder.clear_startup_folder_progress(file_id)
                    continue
            if idle_completion_proven_file_ids is not None and file_id not in idle_completion_proven_file_ids:
                if (retired_final_folder_file_ids is not None and dispatch.final_folder is not None
                        and isinstance(diagnostic_statuses, list) and not diagnostic_statuses
                        and not filtered_status_file_ids and isinstance(self.__lftp, Lftp)
                        and self.__lftp_status_future is None
                        and self._has_current_complete_lftp_membership(diagnostic_statuses)
                        and self.__has_final_folder_queue_proof(file_id, dispatch)):
                    del pending[file_id]
                    retired_final_folder_file_ids.add(file_id)
                    if file_id in recovery_owners:
                        self.__model_builder.clear_startup_folder_progress(file_id)
                    record_ack(file_id, dispatch, "idle_completion", future_outcome, "accepted",
                               retirement_reason="fresh_idle_with_verified_final_folder")
                    continue
                record_ack(file_id, dispatch, "ambiguous", future_outcome, "pending",
                           reason="physical_completion_unproven")
                # An empty status alone cannot distinguish an accepted Queue
                # that never started from a fast completed GET. ModelUpdater
                # supplies exact reconciled staging proof for the latter.
                continue
            del pending[file_id]
            if file_id in recovery_owners:
                self.__model_builder.clear_startup_folder_progress(file_id)
            record_ack(file_id, dispatch, "idle_completion", future_outcome, "accepted",
                       retirement_reason="fresh_idle_without_active_status")
            if not self.__is_explicitly_stopped(dispatch.name, dispatch.path_pair_id):
                retired_without_running.add((
                    dispatch.name,
                    dispatch.path_pair_id,
                    self.__get_path_pair(dispatch.path_pair_id).name
                    if self.__get_path_pair(dispatch.path_pair_id) is not None else None,
                ))
        if recovery_owners and isinstance(diagnostic_statuses, list) and (
                not isinstance(self.__lftp, Lftp)
                or self._has_current_complete_lftp_membership(diagnostic_statuses)
        ) and all(
                row.path_pair_id in (self.__path_pairs_by_id or {None: None}) for row in diagnostic_statuses
        ):
            # A fresh complete poll can transfer a startup claim from the
            # dispatch to a running job, then to the completion owner. Keep
            # last tick's active names through that retirement handoff.
            owned_ids = set(pending) | set(status_counts) | (filtered_status_file_ids or set())
            owned_ids.update(operation.file_id for operation in getattr(self, "_Controller__lftp_operations", ())
                             if operation.action != "status" and operation.file_id is not None)
            owned_ids.update(
                ModelFile.build_file_id(name, pair_id)
                for names in (self.__active_downloading_file_names, self.__pending_completion_file_names,
                              retired_without_running)
                for name, pair_id, _ in names
            )
            for file_id in recovery_owners.keys() - owned_ids:
                del recovery_owners[file_id]
        return retired_without_running

    def __deferred_queue_intents_map(self) -> dict[str, DeferredQueueIntent]:
        intents = getattr(self, "_Controller__deferred_queue_intents", None)
        if not isinstance(intents, dict):
            intents = {}
            self.__deferred_queue_intents = intents
        if not all(
                isinstance(file_id, str) and isinstance(intent, DeferredQueueIntent)
                for file_id, intent in intents.items()
        ):
            self.__deferred_queue_intents = {}
            return self.__deferred_queue_intents
        return cast(dict[str, DeferredQueueIntent], intents)

    def __ensure_initial_rescan_deadline(
            self, intent: DeferredQueueIntent,
            now_monotonic: Optional[float] = None,
    ) -> Optional[float]:
        """Return a finite initial-rescan deadline, creating legacy state."""
        deadline = getattr(intent, "rescan_deadline_monotonic", None)
        if (type(deadline) is int or type(deadline) is float) and math.isfinite(float(deadline)):
            return float(deadline)
        if now_monotonic is None:
            now_monotonic = time.monotonic()
        if type(now_monotonic) not in (int, float) or not math.isfinite(float(now_monotonic)):
            return None
        deadline = float(now_monotonic) + self._initial_rescan_timeout_seconds()
        intent.rescan_deadline_monotonic = deadline
        return deadline

    def __queue_scoped_rescan(
            self, intent: DeferredQueueIntent, phase: str = "rescan", *, join_active: bool = True,
    ) -> bool:
        """Request new authority where an initial Queue cannot join current work."""
        if intent.rescan_requested:
            return intent.rescan_generations is not None
        pair_id = intent.path_pair_id
        scan_tokens = getattr(self, "_Controller__scan_authority_tokens", {})
        if not isinstance(scan_tokens, dict):
            scan_tokens = {}
        joined: dict[str, tuple[str, int]] = {}
        can_join = join_active and phase == "initial_rescan" and isinstance(pair_id, str) and \
            getattr(intent.command, "origin", "manual") == "manual"

        def baseline(side: str, process: object) -> Optional[tuple[str, int]]:
            if can_join and isinstance(process, ScannerProcess):
                current = process.current_targeted_scan_token(pair_id)
                if current is not None:
                    joined[side] = current
                    # The existing baseline excludes older results. This
                    # exact admitted generation is the first acceptable one.
                    return current[0], current[1] - 1
            if side == "local":
                snapshotter = getattr(process, "root_scan_authority_snapshot", None)
                snapshot = snapshotter(pair_id) if callable(snapshotter) else None
                if not isinstance(snapshot, tuple) or len(snapshot) != 3:
                    return None
                session_token, generation = snapshot[:2]
            else:
                session_token = getattr(process, "session_token", None)
                generation = getattr(process, "generation", None)
            if type(session_token) is not str or not session_token or type(generation) is not int:
                return None
            side_tokens = scan_tokens.get(side)
            prior = side_tokens.get(pair_id) if isinstance(side_tokens, dict) else None
            if isinstance(prior, tuple) and len(prior) == 2 and \
                    type(prior[0]) is str and type(prior[1]) is int and prior[0] == session_token:
                generation = max(generation, prior[1])
            return session_token, generation

        local_baseline = baseline("local", self.__local_scan_process)
        remote_baseline = baseline("remote", self.__remote_scan_process)
        if local_baseline is None or remote_baseline is None:
            self.__record_queue_readiness_trace(intent.file_id, "queue_rescan_readiness", {
                "schema": "queue_readiness.v1",
                "phase": "rescan_request",
                "origin": "auto_queue" if getattr(intent.command, "origin", "manual") == "auto_queue" else "manual",
                "outcome": "rejected",
                "reason": "scoped_rescan_token_unknown",
                "ready": False,
            })
            return False
        intent.rescan_generations = (
            local_baseline,
            remote_baseline,
        )
        intent.joined_rescan_tokens = joined
        if "local" not in joined:
            self.__reconciled_local_path_pair_ids.discard(pair_id)
            self.__last_local_reconciliation_healthy = False
        if "remote" not in joined:
            self.__reconciled_remote_path_pair_ids.discard(pair_id)
            self.__last_remote_reconciliation_healthy = False
        try:
            if pair_id is None:
                # The legacy root has no scoped identity to prioritize. Keep
                # its existing whole-root scan contract.
                force_scan_with_caller(self.__local_scan_process, pair_id, caller="queue_rescan")
                self.__remote_scan_process.force_scan(pair_id)
            else:
                # Post-mutation Queue and uncovered initial scans both need
                # a targeted successor ahead of ordinary full-scan work.
                if "local" not in joined:
                    self.__local_scan_process.prioritize_scan(pair_id, require_successor=True)
                if "remote" not in joined:
                    self.__remote_scan_process.prioritize_scan(pair_id, require_successor=True)
        except Exception:
            self.logger.debug("Queue collision scoped rescan request failed", exc_info=True)
            intent.rescan_generations = None
            intent.joined_rescan_tokens.clear()
            intent.rescan_requested = False
            intent.rescan_deadline_monotonic = None
            intent.phase = "collision"
            self.__record_queue_readiness_trace(intent.file_id, "queue_rescan_readiness", {
                "schema": "queue_readiness.v1",
                "phase": "rescan_request",
                "origin": "auto_queue" if getattr(intent.command, "origin", "manual") == "auto_queue" else "manual",
                "outcome": "rejected",
                "reason": "scoped_rescan_request_failed",
                "ready": False,
            })
            return False
        intent.phase = phase
        intent.rescan_requested = True
        if phase == "initial_rescan":
            self.__ensure_initial_rescan_deadline(intent)
            intent.rescan_deadline_grace_consumed = False
        if phase == "rescan":
            # Initial scan-authority readiness is not collision retry work.
            intent.scoped_rescan_attempts += 1
        self.__record_queue_readiness_trace(intent.file_id, "queue_rescan_readiness", {
            "schema": "queue_readiness.v1",
            "phase": "rescan_request",
            "origin": "auto_queue" if getattr(intent.command, "origin", "manual") == "auto_queue" else "manual",
            "outcome": "pending",
            "reason": "scoped_rescan_requested",
            "joined_local_scan": "local" in joined,
            "joined_remote_scan": "remote" in joined,
            "ready": False,
        })
        return True

    def __deferred_collision_claim_match(
            self, intent: DeferredQueueIntent,
    ) -> Optional[bool]:
        """Return exact claim ownership, or None when identity is ambiguous."""
        claim = getattr(self, "_Controller__collision_compare_claim", None)
        if claim is None:
            future = getattr(self, "_Controller__collision_compare_future", None)
            return None if future is not None and not future.done() else False
        if len(claim) < 4 or not all(isinstance(claim[index], str) for index in (0, 2)):
            return None
        claim_path_pair_id = claim[5] if len(claim) > 5 else None
        # Legacy/unscoped claims cannot be safely attributed to a deferred
        # intent, including another legacy intent.  Retain them fail-closed.
        if intent.path_pair_id is None or claim_path_pair_id is None:
            return None
        claim_owner_file_id = claim[6] if len(claim) > 6 else None
        if not isinstance(claim_owner_file_id, str):
            # Claims created before owner identity was recorded, or claims
            # assembled without it, are ambiguous when roots overlap.
            return None
        if claim_owner_file_id != intent.file_id:
            return False
        if claim_path_pair_id != intent.path_pair_id:
            return False
        move_name = intent.file_id
        try:
            decoded_file_id = json.loads(intent.file_id)
            if isinstance(decoded_file_id, list) and len(decoded_file_id) == 2 and \
                    decoded_file_id[0] == intent.path_pair_id and isinstance(decoded_file_id[1], str):
                move_name = decoded_file_id[1]
        except (TypeError, ValueError):
            pass
        try:
            resolved = self.__resolve_safe_final_move_paths(
                move_name, intent.path_pair_id,
            )
        except Exception:
            resolved = None
        if resolved is not None:
            source, destination = resolved[2], resolved[3]
            source_matches = self.__path_is_within(claim[0], source)
            destination_matches = self.__path_is_within(claim[2], destination)
            return source_matches and destination_matches
        return None

    def __cancel_matching_deferred_collision_claim(self, intent: DeferredQueueIntent) -> bool:
        """Restore only the active claim owned by this deferred Queue file."""
        claim = getattr(self, "_Controller__collision_compare_claim", None)
        claim_match = self.__deferred_collision_claim_match(intent)
        if claim_match is False:
            return True
        if claim_match is None:
            return False
        if intent.stop_settlement is not None:
            if claim is not None and claim is getattr(self, "_Controller__collision_compare_claim", None):
                self.__request_stop_collision_restore(intent, claim)
            return False
        return self.__cancel_and_settle_collision_claim_for_refresh()

    def __request_stop_collision_restore(self, intent: DeferredQueueIntent, claim: tuple) -> None:
        """Return the exact claim on its worker while retaining the Stop fence."""
        now = time.monotonic()
        if now < intent.stop_restore_retry_at or (intent.stop_restore is not None and not intent.stop_restore.done()):
            return
        # A failed restore can retain its original claim. Leave one worker
        # armed at a time and let the normal controller turn retry it.
        intent.stop_restore_retry_at = now + 0.25
        executor = getattr(self, "_Controller__collision_compare_executor", None)
        if executor is None:
            executor = self.__collision_compare_executor = ThreadPoolExecutor(
                max_workers=1, thread_name_prefix="seedsync-collision",
            )
        cancel_event = getattr(self, "_Controller__collision_compare_cancel_event", None) or Event()
        cancel_event.set()
        original, claimed, destination = claim[:3]
        sidecar = claim[4] if len(claim) > 4 else None
        epoch = getattr(self, "_Controller__collision_compare_epoch", 0)
        try:
            restore = executor.submit(
                self.__restore_cancelled_collision_claim, None, original, claimed, destination,
                cancel_event, epoch, sidecar, expected_claim=claim,
            )
        except RuntimeError:
            return
        intent.stop_restore = restore
        restore.add_done_callback(lambda _: self.wake_process())

    def __retire_deferred_queue_intent(
            self, file_id: str, reason: str, error_code: int = 409,
    ) -> bool:
        """Retire an intent only after its exact active claim is settled."""
        intents = self.__deferred_queue_intents_map()
        if file_id not in intents:
            return True
        retired = self.__cancel_deferred_queue_intent(file_id, reason, error_code) is not None
        if not retired:
            # Keep the entry bounded but terminal: later turns may finish
            # restoring the claim, never re-admit it to Queue/LFTP.
            intent = intents.get(file_id)
            if intent is not None:
                intent.stop_requested = True
        return retired

    def __take_queued_deferred_queue_waiters(self, file_id: str) -> list["Controller.Command"]:
        """Remove exact Queue waiters so a terminal intent cannot be retried."""
        waiters: list[Controller.Command] = []
        with self.__command_queue.mutex:
            for command in list(self.__command_queue.queue):
                if command.action == Controller.Command.Action.QUEUE and command.filename == file_id:
                    self.__command_queue.queue.remove(command)
                    waiters.append(command)
        return waiters

    def __notify_queue_failure_callbacks(
            self, command: "Controller.Command", reason: str, error_code: int = 409,
    ) -> None:
        """Deliver one terminal Queue failure to each callback on a command."""
        callbacks = list(command.callbacks)
        for callback_index, callback in enumerate(callbacks):
            self.__record_queue_callback_trace(command, callback_index, "failure", error_code)
            try:
                callback.on_failure("Queue preflight cancelled: {}".format(reason), error_code)
            except Exception:
                # A client callback must not prevent claim settlement or the
                # remaining deferred waiters from being notified.
                pass

    def __notify_deferred_queue_failure(
            self, intent: DeferredQueueIntent, reason: str, error_code: int = 409,
    ) -> None:
        """Notify a retired Queue intent exactly once at its caller boundary."""
        if intent.failure_notified:
            return
        intent.failure_notified = True
        self.__notify_queue_failure_callbacks(intent.command, reason, error_code)

    def __queue_scoped_rescan_ready(
            self, intent: DeferredQueueIntent, file: Optional[ModelFile] = None,
            *, allow_recoverable_local_root_proof: bool = False,
            diagnostic: Optional[dict[str, object]] = None,
            dispatch_reservation: Optional[tuple[dict[str, PendingQueueDispatch], PendingQueueDispatch]] = None,
    ) -> bool:
        proof_state = "not_checked"

        def reject(reason: str, *, side: Optional[str] = None,
                   baseline: Optional[tuple[str, int]] = None,
                   acknowledged: object = None, pair_ready: Optional[bool] = None) -> bool:
            if isinstance(diagnostic, dict):
                try:
                    diagnostic["reason"] = reason
                    diagnostic["proof"] = proof_state
                    if side is not None:
                        state = "missing" if acknowledged is None else "invalid"
                        ack_generation = None
                        if isinstance(acknowledged, tuple) and len(acknowledged) == 2 and \
                                type(acknowledged[0]) is str and type(acknowledged[1]) is int:
                            if baseline is not None and acknowledged[0] != baseline[0]:
                                state = "run_mismatch"
                            elif baseline is not None:
                                state = "newer" if acknowledged[1] > baseline[1] else \
                                    "equal" if acknowledged[1] == baseline[1] else "older"
                            ack_generation = acknowledged[1]
                        diagnostic[side + "_ack_state"] = state
                        diagnostic[side + "_ack_generation"] = ack_generation
                    if pair_ready is not None:
                        diagnostic["pair_ready"] = pair_ready
                except Exception:
                    # Optional observation cannot change the readiness result.
                    pass
            return False

        if not intent.rescan_requested:
            return reject("not_requested")
        generations = intent.rescan_generations
        if not isinstance(generations, tuple) or len(generations) != 2 or \
                any(
                    not isinstance(token, tuple) or len(token) != 2 or
                    type(token[0]) is not str or type(token[1]) is not int
                    for token in generations
                ):
            return reject("fence_unknown")
        if isinstance(diagnostic, dict):
            try:
                diagnostic["fence_known"] = True
                diagnostic["local_base"] = generations[0][1]
                diagnostic["remote_base"] = generations[1][1]
            except Exception:
                pass
        scan_tokens = getattr(self, "_Controller__scan_authority_tokens", None)
        if not isinstance(scan_tokens, dict):
            return reject("token_store_unknown")
        local_root_proof_fresh = False
        fresh_tokens: dict[str, tuple[str, int]] = {}
        if allow_recoverable_local_root_proof and \
                getattr(intent.command, "origin", "manual") == "manual":
            if file is None:
                try:
                    file = self.__model.get_file(intent.command.filename)
                except Exception:
                    file = None
            if isinstance(file, ModelFile):
                local_root_proof_fresh = self.__has_fresh_local_root_scan_proof(file, intent)
                proof_state = "fresh" if local_root_proof_fresh else "rejected"
        for side, baseline in zip(("local", "remote"), generations):
            side_tokens = scan_tokens.get(side)
            acknowledged = side_tokens.get(intent.path_pair_id) \
                if isinstance(side_tokens, dict) else None
            if side == "remote" and local_root_proof_fresh:
                process = getattr(self, "_Controller__remote_scan_process", None)
                current_session = getattr(process, "session_token", None)
                current_generation = getattr(process, "generation", None)
                if type(current_session) is not str or not current_session or \
                        current_session != baseline[0] or type(current_generation) is not int or \
                        current_generation < baseline[1] or not isinstance(acknowledged, tuple) or \
                        len(acknowledged) != 2 or acknowledged[0] != current_session:
                    return reject("remote_process_mismatch", side=side, baseline=baseline,
                                  acknowledged=acknowledged)
            token_is_fresh = isinstance(acknowledged, tuple) and len(acknowledged) == 2 and \
                type(acknowledged[0]) is str and type(acknowledged[1]) is int and \
                acknowledged[0] == baseline[0] and acknowledged[1] > baseline[1]
            if token_is_fresh:
                fresh_tokens[side] = acknowledged
            if not token_is_fresh and not (side == "local" and local_root_proof_fresh):
                if side == "remote" and acknowledged is None:
                    reason = "remote_ack_missing"
                elif acknowledged is None:
                    reason = "local_ack_missing"
                elif not isinstance(acknowledged, tuple) or len(acknowledged) != 2 or \
                        type(acknowledged[0]) is not str or type(acknowledged[1]) is not int:
                    reason = side + "_ack_invalid"
                elif acknowledged[0] != baseline[0]:
                    reason = side + "_run_mismatch"
                else:
                    relation = "newer" if acknowledged[1] > baseline[1] else \
                        "equal" if acknowledged[1] == baseline[1] else "older"
                    reason = side + "_ack_" + relation
                return reject(reason, side=side, baseline=baseline, acknowledged=acknowledged)
        try:
            pair_ready = self.is_path_pair_reconciled(intent.path_pair_id)
        except Exception:
            pair_ready = False
        ready = pair_ready
        if not ready and local_root_proof_fresh:
            remote_reconciled = getattr(
                self, "_Controller__reconciled_remote_path_pair_ids", set(),
            )
            ready = isinstance(remote_reconciled, set) and intent.path_pair_id in remote_reconciled
        if not ready:
            return reject("pair_unreconciled", pair_ready=False)
        if intent.joined_rescan_tokens:
            if not isinstance(file, ModelFile) or file.file_id != intent.file_id \
                    or file.path_pair_id != intent.path_pair_id:
                return reject("joined_file_identity_unproven", pair_ready=True)
            processes = (("local", self.__local_scan_process), ("remote", self.__remote_scan_process))
            with ExitStack() as locks:
                # Take both current floors at one boundary. Never wait here
                # while a scanner starts, and release before any Queue work.
                for side, process in processes:
                    if not isinstance(process, ScannerProcess) or \
                            not process.root_scan_admission_lock.acquire(blocking=False):
                        return reject(side + "_joined_scan_not_current")
                    locks.callback(process.root_scan_admission_lock.release)
                for (side, process), baseline in zip(processes, generations):
                    acknowledged = fresh_tokens.get(side)
                    if side == "local" and local_root_proof_fresh:
                        current_root = self.__current_local_root_scan_proof(file)
                        if current_root is not None and current_root[1] == baseline[0] and \
                                current_root[2] > baseline[1]:
                            continue
                        if not pair_ready:
                            return reject("pair_unreconciled", pair_ready=False)
                    snapshot = process.root_scan_authority_snapshot(intent.path_pair_id)
                    if snapshot is None or acknowledged is None or acknowledged[0] != snapshot[0] or \
                            not snapshot[2] <= acknowledged[1] <= snapshot[1]:
                        return reject(side + "_joined_scan_not_current", side=side, baseline=baseline,
                                      acknowledged=acknowledged)
                if "local" in intent.joined_rescan_tokens and file.local_present:
                    # The exact modeled root must still have its accepted
                    # source even after a completed pair result arrived.
                    proof = self.__current_local_root_scan_proof(file, allow_reconciled=True)
                    if proof is None or proof[1:] != scan_tokens.get("local", {}).get(intent.path_pair_id):
                        return reject("joined_local_root_unproven", pair_ready=True)
                if dispatch_reservation is not None:
                    pending, dispatch = dispatch_reservation
                    pending[file.file_id] = dispatch
        elif dispatch_reservation is not None:
            return reject("joined_scan_reservation_unavailable")
        if ready:
            self.__record_queue_readiness_trace(intent.file_id, "queue_rescan_readiness", {
                "schema": "queue_readiness.v1",
                "phase": "rescan_ready",
                "origin": "auto_queue" if getattr(intent.command, "origin", "manual") == "auto_queue" else "manual",
                "outcome": "ready",
                "reason": "authoritative_local_root" if local_root_proof_fresh
                    else "authoritative_scoped_scan",
                "local_scope_basis": "selected_root" if local_root_proof_fresh else "pair",
                "ready": True,
            })
            self._record_authority_handoff_breadcrumb(
                intent.file_id,
                event="readiness",
                side="both",
                outcome="ready",
            )
        return ready

    def __record_deferred_queue_wait(
            self, intent: DeferredQueueIntent, observation: Mapping[str, object],
    ) -> None:
        """Emit a bounded snapshot of an intent that remains deferred."""
        try:
            if not self.queue_http_wait_trace_enabled():
                return
        except Exception:
            return
        try:
            now = time.monotonic()
            last = intent.diagnostic_last_wait_monotonic
            if type(now) not in (int, float) or not math.isfinite(float(now)):
                return
            if type(last) in (int, float) and math.isfinite(float(last)) and \
                    now >= last and now - last < 10.0:
                return
            intent.diagnostic_last_wait_monotonic = float(now)
        except Exception:
            # Without a trustworthy throttle clock, omit diagnostics rather
            # than risk flooding the durable trace or changing Queue behavior.
            return
        try:
            claim = getattr(self, "_Controller__collision_compare_claim", None)
            claim_state = "unknown" if claim is not None and not isinstance(claim, tuple) else \
                "global_present" if claim is not None else "global_absent"
            callbacks = getattr(intent.command, "callbacks", None)
            callback_count = len(callbacks) if isinstance(callbacks, list) and len(callbacks) <= 2**31 - 1 else None
            failure_reason = intent.rescan_failure_reason
            allowed_failures = {
                "initial_local_scan_failed", "initial_local_scan_unknown",
                "initial_local_scan_session_changed", "initial_local_scan_generation_reset",
                "initial_remote_scan_failed", "initial_remote_scan_unknown",
                "initial_remote_scan_session_changed", "initial_remote_scan_generation_reset",
            }
            if failure_reason is not None:
                failure_reason = self.__external_initial_rescan_failure_reason(failure_reason)
            failure_reason = failure_reason if failure_reason in allowed_failures else "none"
            phase = intent.phase if intent.phase in {"collision", "rescan", "initial_rescan"} else "unknown"
            reason = observation.get("reason")
            allowed_reasons = {
                "not_requested", "fence_unknown", "token_store_unknown", "remote_process_mismatch",
                "local_ack_missing", "local_ack_invalid", "local_run_mismatch", "local_ack_newer",
                "local_ack_equal", "local_ack_older", "remote_ack_missing", "remote_ack_invalid",
                "remote_run_mismatch", "remote_ack_newer", "remote_ack_equal", "remote_ack_older",
                "local_joined_scan_not_current", "remote_joined_scan_not_current", "joined_local_root_unproven",
                "pair_unreconciled", "comparison_pending",
            }
            reason = reason if isinstance(reason, str) and reason in allowed_reasons else "unknown"
            generations = intent.rescan_generations
            fence_known = isinstance(generations, tuple) and len(generations) == 2 and all(
                isinstance(item, tuple) and len(item) == 2 and type(item[0]) is str and
                type(item[1]) is int and 0 <= item[1] <= 2**63 - 1 for item in generations
            )
            facts = {
                "phase": phase,
                "reason": reason,
                "decision": "waiting",
                "rescan_requested": intent.rescan_requested if type(intent.rescan_requested) is bool else None,
                "fence_known": observation.get("fence_known") if type(observation.get("fence_known")) is bool else fence_known,
                "local_base": observation.get("local_base"),
                "remote_base": observation.get("remote_base"),
                "local_ack_state": observation.get("local_ack_state", "unknown"),
                "remote_ack_state": observation.get("remote_ack_state", "unknown"),
                "local_ack_generation": observation.get("local_ack_generation"),
                "remote_ack_generation": observation.get("remote_ack_generation"),
                "proof": observation.get("proof", "unknown"),
                "pair_ready": observation.get("pair_ready"),
                "claim_state": claim_state,
                "callback_count": callback_count,
                "retry_count": intent.scoped_rescan_attempts
                if type(intent.scoped_rescan_attempts) is int and 0 <= intent.scoped_rescan_attempts <= 2**31 - 1
                else None,
                "failure": failure_reason,
                "stop_requested": intent.stop_requested if type(intent.stop_requested) is bool else None,
                "grace_consumed": intent.rescan_deadline_grace_consumed
                if type(intent.rescan_deadline_grace_consumed) is bool else None,
            }
            details = {
                "schema": "queue_readiness.v2", "phase": "retained_intent_wait",
                "origin": "auto_queue" if getattr(intent.command, "origin", "manual") == "auto_queue" else "manual",
                "outcome": "pending", "reason": "deferred_intent_waiting", "ready": False,
                "deferred_intent": facts,
            }
            fresh_root_proof = observation.get("fresh_root_proof")
            if isinstance(fresh_root_proof, dict):
                details["fresh_root_proof"] = fresh_root_proof
            self.__record_queue_readiness_trace(intent.file_id, "queue_rescan_readiness", details)
        except Exception:
            # Snapshot preparation and emission are strictly diagnostic-only.
            pass

    def __cancel_deferred_queue_intent(
            self, file_id: str, reason: str, error_code: int = 409,
    ) -> Optional[DeferredQueueIntent]:
        intents = self.__deferred_queue_intents_map()
        intent = intents.get(file_id)
        if intent is None:
            return None
        if reason in ("stopped", "file_missing", "stop_state_unknown"):
            intent.stop_requested = True
        if not self.__cancel_matching_deferred_collision_claim(intent):
            # Keep the intent while its matching claim remains private; the
            # next Controller turn can retry settlement without releasing a
            # source/sidecar belonging to another Queue file.
            return None
        intents.pop(file_id, None)
        if reason != "stopped" and intent.stop_settlement is not None:
            self.__notify_stop_callbacks(
                intent.stop_settlement.take_callbacks() or [], False, "Stop was superseded", 409,
            )
        self._record_authority_handoff_breadcrumb(
            intent.file_id,
            event="intent_terminal",
            side="none",
            outcome="terminal",
        )
        self.__record_queue_readiness_trace(file_id, "queue_final_decision", {
            "schema": "queue_readiness.v1",
            "phase": "final_decision",
            "origin": "auto_queue" if getattr(intent.command, "origin", "manual") == "auto_queue" else "manual",
            "outcome": "rejected",
            "reason": reason,
            "dispatch_attempted": False,
        })
        return intent

    def __initial_rescan_failure_reason(
            self, intent: DeferredQueueIntent,
    ) -> Optional[str]:
        failure_reason = intent.rescan_failure_reason
        recoverable_local_reasons = (
            "initial_local_scan_recoverable_failed",
            "initial_local_scan_recoverable_unknown",
        )
        if failure_reason is not None and failure_reason not in recoverable_local_reasons:
            return failure_reason
        generations = intent.rescan_generations
        if not isinstance(generations, tuple) or len(generations) != 2:
            return failure_reason
        for side, process, baseline in zip(
                ("local", "remote"),
                (self.__local_scan_process, self.__remote_scan_process),
                generations,
        ):
            if not isinstance(baseline, tuple) or len(baseline) != 2 or \
                    type(baseline[0]) is not str or type(baseline[1]) is not int:
                continue
            session_token = getattr(process, "session_token", None)
            if type(session_token) is str and session_token and session_token != baseline[0]:
                return "initial_{}_scan_session_changed".format(side)
            generation = getattr(process, "generation", None)
            earlier_generation = intent.joined_rescan_tokens.get(side, baseline)[1]
            if type(session_token) is str and session_token == baseline[0] and \
                    type(generation) is int and generation < earlier_generation:
                return "initial_{}_scan_generation_reset".format(side)
        return failure_reason

    __external_initial_rescan_failure_reason = staticmethod(external_scan_failure_reason)

    def __prepare_deferred_queue_retries(self) -> dict[Command, tuple[DeferredQueueIntent, bool]]:
        """Put only ready intents back into the normal command flow."""
        joined_commands = {}
        intents = self.__deferred_queue_intents_map()
        if not intents:
            return joined_commands
        with self.__command_queue.mutex:
            queued_stops = {
                command.filename
                for command in self.__command_queue.queue
                if command.action == Controller.Command.Action.STOP
            }
            queued_commands = {id(command) for command in self.__command_queue.queue}
        for file_id, intent in list(intents.items()):
            # Keep optional proof facts local to this retained-intent turn.
            # Ordinary rescan diagnostics may populate them later, while the
            # initial-rescan path can reuse its existing proof read.
            proof_diagnostic: Optional[dict[str, object]] = None
            if intent.stop_requested:
                # Restoration may complete on a later turn, but this intent
                # is terminal for Queue admission and must never re-enqueue.
                stop = intent.stop_settlement
                if stop is not None and stop.expired(time.monotonic()):
                    self.__notify_stop_callbacks(
                        stop.take_callbacks() or [], False, "Queue stop is waiting for collision cleanup", 409,
                    )
                if self.__retire_deferred_queue_intent(file_id, "stopped"):
                    self.__finish_deferred_stop(intent)
                continue
            try:
                deferred_file = self.__model.get_file(intent.command.filename)
            except ModelError:
                if self.__retire_deferred_queue_intent(file_id, "file_missing", 404):
                    self.__notify_deferred_queue_failure(intent, "file_missing", 404)
                continue
            if file_id in queued_stops or intent.command.filename in queued_stops:
                continue
            ready_phase = None
            try:
                if self.__is_explicitly_stopped(deferred_file.full_path, intent.path_pair_id) and \
                        not intent.stop_marker_at_defer:
                    if self.__retire_deferred_queue_intent(file_id, "stopped"):
                        self.__notify_deferred_queue_failure(intent, "stopped")
                    continue
            except Exception:
                if self.__retire_deferred_queue_intent(file_id, "stop_state_unknown"):
                    self.__notify_deferred_queue_failure(intent, "stop_state_unknown")
                continue
            if intent.phase == "initial_rescan":
                failure_reason = self.__initial_rescan_failure_reason(intent)
                allow_local_root_proof = False
                readiness_diagnostics_enabled = False
                try:
                    readiness_diagnostics_enabled = self.queue_http_wait_trace_enabled()
                except Exception:
                    pass
                if failure_reason in (
                        "initial_local_scan_recoverable_failed",
                        "initial_local_scan_recoverable_unknown",
                ) and getattr(intent.command, "origin", "manual") == "manual":
                    if readiness_diagnostics_enabled:
                        proof_diagnostic = {}
                    allow_local_root_proof = self.__has_fresh_local_root_scan_proof(
                        deferred_file, intent, proof_diagnostic,
                    )
                    if proof_diagnostic is not None:
                        try:
                            self.__record_queue_readiness_trace(
                                intent.file_id, "queue_rescan_readiness", {
                                    "schema": "queue_readiness.v1",
                                    "phase": "rescan_ready" if allow_local_root_proof else "rescan_unknown",
                                    "origin": "manual",
                                    "outcome": "ready" if allow_local_root_proof else "unknown",
                                    "reason": "authoritative_local_root" if allow_local_root_proof else
                                    self.__external_initial_rescan_failure_reason(failure_reason),
                                    "ready": allow_local_root_proof,
                                    "fresh_root_proof": proof_diagnostic,
                                },
                            )
                        except Exception:
                            # Predicate diagnostics never alter Queue retry behavior.
                            pass
                    if allow_local_root_proof:
                        failure_reason = None
                if failure_reason is not None:
                    if any(failure_reason.startswith(f"initial_{side}_scan_")
                           for side in intent.joined_rescan_tokens):
                        deadline = self.__ensure_initial_rescan_deadline(intent)
                        if deadline is not None and time.monotonic() < deadline:
                            # A joined scan was already underway. Fall back
                            # once to a new scan within this caller's deadline.
                            intent.rescan_requested = False
                            if self.__queue_scoped_rescan(intent, phase="initial_rescan", join_active=False):
                                intent.rescan_failure_reason = None
                                continue
                    external_reason = self.__external_initial_rescan_failure_reason(failure_reason)
                    if self.__retire_deferred_queue_intent(file_id, external_reason):
                        try:
                            if readiness_diagnostics_enabled:
                                proof = proof_diagnostic if isinstance(proof_diagnostic, dict) else {}
                                allowed_failure_reasons = {
                                    "initial_local_scan_failed", "initial_local_scan_recoverable_failed",
                                    "initial_local_scan_unknown", "initial_local_scan_recoverable_unknown",
                                    "initial_local_scan_session_changed", "initial_local_scan_generation_reset",
                                    "initial_remote_scan_failed", "initial_remote_scan_unknown",
                                    "initial_remote_scan_session_changed", "initial_remote_scan_generation_reset",
                                }
                                allowed_proof_reasons = {
                                    "root_shape", "remote_not_ready", "builder_reader_unavailable",
                                    "overlay_unknown_unavailable", "overlay_not_unknown",
                                    "scan_reader_unavailable", "scan_snapshot_unknown", "source_absent",
                                    "source_shape_unknown", "run_mismatch", "below_work_floor",
                                    "ahead_of_process", "builder_proof_mismatch", "inspection_error",
                                    "baseline_unavailable", "baseline_run_mismatch", "baseline_not_newer",
                                    "accepted",
                                }
                                allowed_accumulator_gates = {
                                    "invalid_root", "no_active_generation", "no_current_outcome",
                                    "outcome_generation_mismatch", "root_outcome_missing",
                                    "root_outcome_invalid", "root_incomplete", "confirmed_delete",
                                    "source_absent", "source_shape", "accepted",
                                }
                                generations = intent.rescan_generations
                                baseline_generation = None
                                if isinstance(generations, tuple) and len(generations) == 2 and \
                                        isinstance(generations[0], tuple) and len(generations[0]) == 2:
                                    candidate = generations[0][1]
                                    if type(candidate) is int and 0 <= candidate <= 2**63 - 1:
                                        baseline_generation = candidate

                                def bounded_generation(value: object) -> object:
                                    return value if type(value) is int and 0 <= value <= 2**63 - 1 else "unknown"

                                proof_result = proof.get("result")
                                proof_result = proof_result if proof_result in ("accepted", "rejected") else "unknown"
                                proof_reason = proof.get("reason")
                                proof_reason = proof_reason if proof_reason in allowed_proof_reasons else "unknown"
                                root_proof_gate = proof.get("root_proof_gate")
                                root_proof_gate = root_proof_gate if isinstance(root_proof_gate, dict) else {}
                                accumulator_gate = root_proof_gate.get("gate")
                                accumulator_gate = accumulator_gate if accumulator_gate in allowed_accumulator_gates else "unknown"
                                relation = proof.get("generation_vs_baseline")
                                relation = relation if relation in ("newer", "equal", "older", "unknown") else "unknown"
                                self.logger.warning(
                                    "Deferred Queue final rejection corr=%s reason=%s proof=%s proof_reason=%s "
                                    "accumulator_gate=%s accumulator_generation=%s outcome_generation=%s "
                                    "root_final_complete=%s root_staging_complete=%s delete_fence_generation=%s "
                                    "baseline_generation=%s root_generation=%s process_generation=%s "
                                    "work_floor=%s generation_vs_baseline=%s remote_ready=%s "
                                    "run_matches_current=%s builder_proof_matches_source=%s",
                                    "fractional-mtime:{}".format(opaque_trace_correlation(file_id)),
                                    failure_reason if failure_reason in allowed_failure_reasons else "unknown",
                                    proof_result,
                                    proof_reason,
                                    accumulator_gate,
                                    bounded_generation(root_proof_gate.get("active_generation")),
                                    bounded_generation(root_proof_gate.get("outcome_generation")),
                                    root_proof_gate.get("root_final_complete")
                                    if type(root_proof_gate.get("root_final_complete")) is bool else "unknown",
                                    root_proof_gate.get("root_staging_complete")
                                    if type(root_proof_gate.get("root_staging_complete")) is bool else "unknown",
                                    bounded_generation(root_proof_gate.get("confirmed_delete_generation")),
                                    baseline_generation if baseline_generation is not None else "unknown",
                                    bounded_generation(proof.get("root_generation")),
                                    bounded_generation(proof.get("process_generation")),
                                    bounded_generation(proof.get("effective_work_floor")),
                                    relation,
                                    proof.get("remote_ready") if type(proof.get("remote_ready")) is bool else "unknown",
                                    proof.get("run_matches_current")
                                    if type(proof.get("run_matches_current")) is bool else "unknown",
                                    proof.get("builder_proof_matches_source")
                                    if type(proof.get("builder_proof_matches_source")) is bool else "unknown",
                                )
                        except Exception:
                            # The final rejection mirror is diagnostic-only.
                            pass
                        self.__notify_deferred_queue_failure(intent, external_reason)
                    continue
                # A scan result that was published before the boundary is
                # authoritative even when this controller turn reached the
                # deadline.  Admit it into the ordinary collision preflight
                # rather than turning a healthy handoff into a timeout.
                # The exact native probe can supply local readiness while the
                # rest of the scan runs. Require the deferred action's fences.
                if not allow_local_root_proof and intent.command.origin == "manual":
                    allow_local_root_proof = self.__queue_missing_root_token(deferred_file, probe=False) is not None
                joined_wait_diagnostic = {} if intent.joined_rescan_tokens and readiness_diagnostics_enabled else None
                if self.__queue_scoped_rescan_ready(
                        intent,
                        deferred_file,
                        allow_recoverable_local_root_proof=allow_local_root_proof,
                        diagnostic=joined_wait_diagnostic,
                ):
                    if intent.joined_rescan_tokens:
                        joined_commands[intent.command] = (intent, allow_local_root_proof)
                    else:
                        intents.pop(file_id, None)
                        intent.phase = "collision"
                        intent.rescan_requested = False
                        intent.rescan_generations = None
                        intent.rescan_deadline_monotonic = None
                    if id(intent.command) not in queued_commands:
                        self.__command_queue.put(intent.command)
                    self._record_authority_handoff_breadcrumb(
                        intent.file_id,
                        event="intent_reenqueued",
                        side="both",
                        outcome="reenqueued",
                    )
                    continue
                deadline = self.__ensure_initial_rescan_deadline(intent)
                if deadline is not None and time.monotonic() >= deadline:
                    if not intent.rescan_deadline_grace_consumed:
                        intent.rescan_deadline_grace_consumed = True
                        intent.rescan_deadline_monotonic = (
                            time.monotonic() + self._ACTIVE_PROCESS_INTERVAL_SECONDS
                        )
                        self.__record_queue_readiness_trace(file_id, "queue_rescan_readiness", {
                            "schema": "queue_readiness.v1",
                            "phase": "rescan_deadline_grace",
                            "origin": "auto_queue" if getattr(intent.command, "origin", "manual") == "auto_queue" else "manual",
                            "outcome": "pending",
                            "reason": "awaiting_scan_publication",
                            "ready": False,
                        })
                        continue
                    self.__record_queue_readiness_trace(file_id, "queue_rescan_readiness", {
                        "schema": "queue_readiness.v1",
                        "phase": "rescan_deadline",
                        "origin": "auto_queue" if getattr(intent.command, "origin", "manual") == "auto_queue" else "manual",
                        "outcome": "timeout",
                        "reason": "initial_scan_authority_deadline",
                        "ready": False,
                    })
                    # Snapshot old waiters before callbacks. A callback may
                    # synchronously submit a new Queue request; that request
                    # belongs to the next attempt and must remain queued.
                    waiters = self.__take_queued_deferred_queue_waiters(file_id)
                    self.__retire_deferred_queue_intent(
                        file_id, "initial_scan_authority_deadline",
                    )
                    intent.rescan_deadline_monotonic = None
                    # Claim restoration can legitimately take later turns.
                    # The retained intent stays fail-closed in that case, but
                    # its caller still receives one terminal result now.
                    self.__notify_deferred_queue_failure(
                        intent, "initial_scan_authority_deadline",
                    )
                    for waiter in waiters:
                        self.__notify_queue_failure_callbacks(
                            waiter, "initial_scan_authority_deadline",
                        )
                    continue
                if intent.joined_rescan_tokens:
                    if joined_wait_diagnostic is not None:
                        self.__record_deferred_queue_wait(intent, joined_wait_diagnostic)
                    continue
            if intent.phase == "collision":
                future = getattr(self, "_Controller__collision_compare_future", None)
                if future is not None and not future.done():
                    readiness_diagnostics_enabled = False
                    try:
                        readiness_diagnostics_enabled = self.queue_http_wait_trace_enabled()
                    except Exception:
                        pass
                    if readiness_diagnostics_enabled:
                        self.__record_deferred_queue_wait(intent, {
                            "reason": "comparison_pending", "proof": "unknown",
                        })
                    continue
            elif intent.phase in ("rescan", "initial_rescan"):
                if intent.phase == "initial_rescan":
                    retained_trace_enabled = readiness_diagnostics_enabled
                else:
                    retained_trace_enabled = False
                    try:
                        retained_trace_enabled = self.queue_http_wait_trace_enabled()
                    except Exception:
                        pass
                readiness_observation: Optional[dict[str, object]] = (
                    {} if retained_trace_enabled else None
                )
                if readiness_observation is not None and isinstance(proof_diagnostic, dict):
                    readiness_observation["fresh_root_proof"] = proof_diagnostic
                if not self.__queue_scoped_rescan_ready(
                        intent,
                        allow_recoverable_local_root_proof=intent.phase == "rescan",
                        diagnostic=readiness_observation,
                ):
                    if readiness_observation is not None:
                        if intent.phase == "rescan":
                            try:
                                now = time.monotonic()
                                last_wait = intent.diagnostic_last_wait_monotonic
                                recent_wait = type(last_wait) in (int, float) and \
                                    math.isfinite(float(last_wait)) and now >= last_wait and \
                                    now - last_wait < 10.0
                                if type(now) in (int, float) and math.isfinite(float(now)) and \
                                        not recent_wait:
                                    proof_diagnostic = {}
                                    # This is an observation only. The
                                    # readiness decision above remains the
                                    # authority result.
                                    self.__has_fresh_local_root_scan_proof(
                                        deferred_file, intent, proof_diagnostic,
                                    )
                                    readiness_observation["fresh_root_proof"] = proof_diagnostic
                            except Exception:
                                # Optional proof observation cannot change
                                # whether this intent remains deferred.
                                proof_diagnostic = None
                        self.__record_deferred_queue_wait(intent, readiness_observation)
                    continue
                ready_phase = intent.phase
                if intent.phase == "initial_rescan":
                    # The initial scan fence only establishes a trustworthy
                    # model boundary. Consume it before normal collision
                    # preflight so any cleanup gets a fresh fence of its own.
                    intents.pop(file_id, None)
                    intent.phase = "collision"
                    intent.rescan_requested = False
                    intent.rescan_generations = None
            if id(intent.command) in queued_commands:
                continue
            self.__command_queue.put(intent.command)
            if ready_phase is not None:
                self._record_authority_handoff_breadcrumb(
                    intent.file_id,
                    event="intent_reenqueued",
                    side="both",
                    outcome="reenqueued",
                )
        return joined_commands

    def __queue_preflight_intent_with_stop_state(
            self, file: ModelFile, command: "Controller.Command",
            intent: Optional[DeferredQueueIntent],
    ) -> tuple[DeferredQueueIntent, bool]:
        """Create a candidate intent, fencing an unavailable stop read."""
        if intent is not None:
            return intent, False
        try:
            stop_marker = self.__is_explicitly_stopped(file.full_path, file.path_pair_id)
        except Exception:
            candidate = DeferredQueueIntent(
                command, file.file_id, file.path_pair_id,
            )
            candidate.stop_requested = True
            self.__deferred_queue_intents_map()[file.file_id] = candidate
            self.logger.warning(
                "Queue collision preflight stop-state lookup failed",
                exc_info=True,
            )
            return candidate, True
        return DeferredQueueIntent(
            command, file.file_id, file.path_pair_id,
            stop_marker_at_defer=stop_marker,
        ), False

    def __queue_collision_leaf_batch(
            self, file: ModelFile, intent: DeferredQueueIntent,
    ) -> tuple[str, str, Optional[DeferredQueueIntent]]:
        """Compare duplicates without publishing an incomplete staging tree."""
        gate = "owner_identity"
        paths = None
        paths_received = False
        path_count = None
        examined = checked = total_bytes = 0
        identity = source_signature = destination_signature = None
        exception_kind = "none"
        claim_facts: dict[str, object] = {
            "collision_claim_step": "not_started", "collision_claim_exception": "none",
            "collision_claim_errno": None, "collision_claim_cleanup": "not_attempted",
            "collision_claim_restore": "not_attempted", "collision_claim_cleanup_errno": None,
            "collision_claim_restore_errno": None,
        }

        def record_claim(step: str, error: Optional[Exception] = None,
                         *, cleanup: Optional[str] = None, restore: Optional[str] = None) -> None:
            # Local to this invocation. The primitive isolates this callback;
            # no error/path text or additional filesystem observations enter it.
            code = getattr(error, "errno", None) if error is not None else None
            code = code if type(code) is int and 0 <= code <= 65535 else None
            if cleanup is not None:
                claim_facts["collision_claim_cleanup"] = cleanup
                if error is not None:
                    claim_facts["collision_claim_cleanup_errno"] = code
            elif restore is not None:
                claim_facts["collision_claim_restore"] = restore
                if error is not None:
                    claim_facts["collision_claim_restore_errno"] = code
            elif claim_facts["collision_claim_exception"] == "none":
                claim_facts["collision_claim_step"] = step
                if error is not None:
                    claim_facts["collision_claim_errno"] = code
                    claim_facts["collision_claim_exception"] = \
                        "missing" if isinstance(error, FileNotFoundError) else \
                        "type" if isinstance(error, NotADirectoryError) else \
                        "permission" if isinstance(error, PermissionError) else \
                        "filesystem" if isinstance(error, OSError) else "other"

        def emit(outcome: str, reason: str) -> None:
            def details() -> dict[str, object]:
                # Evaluation is lazy and fail-isolated by the trace callsite.
                # Only already-consumed values are inspected; no paths, raw
                # mtimes, exception text or additional filesystem probes.
                count = path_count if path_count is not None else tuple.__len__(paths) if isinstance(paths, tuple) else None
                snapshot = "not_tuple" if paths_received and count is None else \
                    "unknown" if count is None else "empty" if count == 0 else \
                    "over_limit" if count > _COLLISION_CLAIM_SCAN_LIMIT else "valid"
                source_kind = identity[0] if isinstance(identity, tuple) and identity and \
                    identity[0] in ("file", "absent", "directory", "unknown") else "unknown"
                sizes_match = mtimes_match = None
                if source_kind == "file" and len(identity) >= 3 and \
                        type(identity[1]) is int and type(identity[2]) is int and \
                        source_signature is not None and destination_signature is not None:
                    sizes_match = all(signature[2] == identity[1]
                                      for signature in (source_signature, destination_signature))
                    mtimes_match = all(signature[3] // 1_000_000_000 == identity[2] // 1_000_000_000
                                       for signature in (source_signature, destination_signature))
                bounded = lambda value: value if type(value) is int and 0 <= value <= 2**63 - 1 else None
                return {
                    "schema": "queue_readiness.v1", "phase": "preflight",
                    "origin": "auto_queue" if getattr(intent.command, "origin", "manual") == "auto_queue" else "manual",
                    "outcome": outcome, "reason": reason, "collision_gate": gate,
                    "collision_snapshot": snapshot, "collision_source_kind": source_kind,
                    "collision_exception": exception_kind, "collision_path_count": bounded(count),
                    "collision_examined_count": bounded(examined), "collision_checked_count": bounded(checked),
                    "collision_total_bytes": bounded(total_bytes), "collision_sizes_match": sizes_match,
                    "collision_mtimes_match": mtimes_match,
                    **claim_facts,
                }
            try:
                self.__record_queue_readiness_trace(file.file_id, "queue_preflight_outcome", details)
            except Exception:
                pass

        def reject(reason: str):
            emit("rejected", reason)
            return "reject", reason, intent

        try:
            if intent.file_id != file.file_id or intent.path_pair_id != file.path_pair_id:
                return reject("collision_claim_identity_unknown")
            gate = "root_resolution"
            resolved = self.__resolve_safe_final_move_paths(file.full_path, file.path_pair_id)
            if resolved is None or file.path_pair_id is None:
                return reject("collision_claim_identity_unknown")
            staging_root, _, source_root, destination_root = resolved
            gate = "safe_roots"
            if not self.__safe_existing_directory(source_root) or \
                    not self.__safe_existing_directory(destination_root):
                return reject("collision_not_terminalizable")
            gate = "authority"
            authority = getattr(self, "_Controller__reconciled_remote_path_pair_ids", None)
            tokens = getattr(self, "_Controller__scan_authority_tokens", {})
            token = tokens.get("remote", {}).get(file.path_pair_id)
            if not isinstance(authority, set) or file.path_pair_id not in authority or \
                    not isinstance(token, tuple) or len(token) != 2 or \
                    type(token[0]) is not str or type(token[1]) is not int:
                return reject("collision_authority_unknown")
            source_identity = self.__model_builder.get_queue_collision_source_identity
            if intent.collision_leaf_batch is None:
                gate = "snapshot"
                paths = self.__model_builder.get_staging_collision_relative_paths(file.file_id)
                paths_received = True
                if not isinstance(paths, tuple) or not paths or (path_count := len(paths)) > _COLLISION_CLAIM_SCAN_LIMIT:
                    return reject("collision_not_terminalizable")
                gate = "mount_boundary"
                self.__reject_nested_mounts_or_reparse_points(source_root)
                self.__reject_nested_mounts_or_reparse_points(destination_root)
                batch = []
                total_bytes = 0
                for relative in paths:
                    examined += 1
                    identity = source_signature = destination_signature = None
                    gate = "relative_path"
                    if not isinstance(relative, str) or not relative:
                        return reject("collision_claim_identity_unknown")
                    gate = "candidate_path"
                    source = self.__safe_final_move_candidate(source_root, relative)
                    destination = self.__safe_final_move_candidate(destination_root, relative)
                    if source is None or destination is None:
                        return reject("collision_claim_identity_unknown")
                    gate = "source_signature"
                    source_signature = self.__collision_signature(source)
                    gate = "destination_signature"
                    destination_signature = self.__collision_signature(destination)
                    gate = "temp_artifact"
                    if self.__source_has_lftp_temp_artifact(staging_root, source, file.file_id):
                        return reject("collision_not_terminalizable")
                    gate = "source_identity"
                    identity = source_identity(file.file_id, relative, frozenset(authority))
                    if identity[0] not in ("file", "absent"):
                        return reject("collision_authority_unknown")
                    gate = "remote_signature"
                    if identity[0] == "file" and any(
                            signature[2] != identity[1] or
                            signature[3] // 1_000_000_000 != identity[2] // 1_000_000_000
                            for signature in (source_signature, destination_signature)):
                        return reject("collision_not_terminalizable")
                    gate = "byte_budget"
                    total_bytes += source_signature[2]
                    if total_bytes > _COLLISION_COMPARE_MAX_BYTES:
                        return reject("collision_not_terminalizable")
                    batch.append((relative, source_signature, destination_signature, identity))
                    checked += 1
                intent.collision_leaf_batch = tuple(batch)
                intent.collision_leaf_remote_token = token
                intent.phase = "collision"
                # An earlier scan classified the incomplete root; cleanup
                # gets its own single successor fence only after progress.
                intent.rescan_requested = False
                intent.rescan_generations = None
            elif intent.collision_leaf_rescan_requested:
                gate = "retained_batch"
                return reject("collision_authority_stale")
            gate = "remote_token"
            if token != intent.collision_leaf_remote_token:
                return reject("collision_authority_stale")
            batch = intent.collision_leaf_batch
            # Check all remaining snapshot members before touching any one.
            claim = getattr(self, "_Controller__collision_compare_claim", None)
            gate = "revalidation"
            for index, (relative, before_source, before_destination, identity) in enumerate(batch):
                source = self.__safe_final_move_candidate(source_root, relative)
                destination = self.__safe_final_move_candidate(destination_root, relative)
                if source is None or destination is None or \
                        source_identity(file.file_id, relative, frozenset(authority)) != identity or \
                        not self.__collision_stat_signatures_match(
                            self.__collision_signature(destination), before_destination):
                    return reject("collision_authority_stale")
                if index < intent.collision_leaf_index:
                    if os.path.lexists(source):
                        return reject("collision_authority_stale")
                    continue
                active_source = claim[1] if claim is not None and source == claim[0] else source
                expected_source = claim[3][2] if claim is not None and source == claim[0] else before_source
                if not self.__collision_stat_signatures_match(
                        self.__collision_signature(active_source), expected_source) or \
                        self.__source_has_lftp_temp_artifact(staging_root, source, file.file_id):
                    return reject("collision_authority_stale")
            if intent.collision_leaf_index == len(batch):
                gate = "scoped_rescan"
                if not self.__queue_scoped_rescan(intent):
                    return reject("scoped_rescan_request_failed")
                intent.collision_leaf_rescan_requested = True
                emit("deferred", "collision_equal_scoped_rescan")
                return "deferred", "collision_equal_scoped_rescan", intent
            tracker = _MoveMutationTracker(file.file_id, getattr(self.__context, "breadcrumb_trace", None))
            updater = getattr(self, "_Controller__updater", None)
            begin = getattr(updater, "begin_final_move_local_root_invalidation", None)
            finish = getattr(updater, "finish_final_move_local_root_invalidation", None)
            root_name = file.full_path.replace("\\", "/").split("/", 1)[0]
            generation = getattr(self.__local_scan_process, "generation", None)
            invalidation = begin(root_name, file.path_pair_id, generation) if \
                callable(begin) and type(generation) is int else None
            try:
                if claim is not None:
                    gate = "claim_owner"
                    relative = batch[intent.collision_leaf_index][0]
                    if self.__deferred_collision_claim_match(intent) is not True or \
                            claim[0] != self.__safe_final_move_candidate(source_root, relative) or \
                            claim[2] != self.__safe_final_move_candidate(destination_root, relative):
                        return reject("collision_claim_identity_unknown")
                    gate = "settlement"
                    outcome = self.__settle_collision_claim_for_tree(source_root, destination_root, tracker)
                    if outcome == "equal":
                        intent.collision_leaf_index += 1
                    elif outcome != "pending":
                        return reject("collision_conflict")
                else:
                    gate = "cached_conflict"
                    relative = batch[intent.collision_leaf_index][0]
                    source = self.__safe_final_move_candidate(source_root, relative)
                    destination = self.__safe_final_move_candidate(destination_root, relative)
                    if self.__cached_collision_outcome(source, destination) is not None:
                        return reject("collision_conflict")
                    gate = "claim"
                    self.__claim_and_compare_collision_leaf(
                        source, destination, file.path_pair_id, tracker,
                        expected_source_signature=batch[intent.collision_leaf_index][1],
                        expected_destination_signature=batch[intent.collision_leaf_index][2],
                        claim_diagnostic=record_claim,
                    )
            finally:
                if type(invalidation) is int and callable(finish):
                    finish(root_name, file.path_pair_id, invalidation,
                           tracker.outcome != _MoveMutationOutcome.NO_MUTATION)
            emit("deferred", "comparison_pending")
            return "deferred", "comparison_pending", intent
        except Exception as error:
            if gate == "claim":
                try:
                    record_claim(cast(str, claim_facts["collision_claim_step"]), error)
                except Exception:
                    pass
            try:
                exception_kind = "missing" if isinstance(error, FileNotFoundError) else \
                    "type" if isinstance(error, NotADirectoryError) else \
                    "permission" if isinstance(error, PermissionError) else \
                    "not_regular" if gate in ("source_signature", "destination_signature") and \
                    isinstance(error, OSError) and error.errno == errno.EAGAIN else \
                    "filesystem" if isinstance(error, OSError) else \
                    "shape" if isinstance(error, (TypeError, ValueError, IndexError, KeyError, AttributeError)) else "other"
            except Exception:
                exception_kind = "other"
            self.logger.warning("Queue leaf collision preflight failed")
            return reject("collision_preflight_error")

    def __queue_collision_preflight(
            self, file: ModelFile, command: "Controller.Command",
            intent: Optional[DeferredQueueIntent],
    ) -> tuple[str, str, Optional[DeferredQueueIntent]]:
        """Settle a stopped-root collision before exclusions or LFTP."""
        active_claim = getattr(self, "_Controller__collision_compare_claim", None)
        claim_match: Optional[bool] = False
        if active_claim is not None:
            candidate_intent, stop_state_unknown = self.__queue_preflight_intent_with_stop_state(
                file, command, intent,
            )
            if stop_state_unknown:
                return "reject", "stop_state_unknown", candidate_intent
            claim_match = self.__deferred_collision_claim_match(candidate_intent)
            if claim_match is None:
                return "reject", "collision_claim_identity_unknown", candidate_intent
            if claim_match:
                intent = candidate_intent
        elif getattr(self, "_Controller__collision_compare_future", None) is not None:
            # A future without its owner claim is stale/ambiguous; never
            # admit Queue against that unknown collision worker state.
            return "reject", "collision_claim_identity_unknown", intent
        if intent is not None and intent.phase in ("rescan", "initial_rescan"):
            rescan_ready = self.__queue_scoped_rescan_ready(
                intent,
                allow_recoverable_local_root_proof=intent.phase == "rescan",
            )
            if not rescan_ready:
                return "deferred", "scoped_rescan_pending", intent
            if intent.phase == "initial_rescan":
                # Initial readiness is only a model-authority gate. Remove
                # that intent before collision preflight so cleanup cannot
                # reuse its fence or consume its retry budget.
                self.__deferred_queue_intents_map().pop(intent.file_id, None)
                intent.phase = "collision"
                intent.rescan_requested = False
                intent.rescan_generations = None
                intent = None
            # A ready scan cannot authorize admission while the exact active
            # claim is still private.  Re-enter collision settlement first;
            # equal cleanup will request a new post-cleanup scan fence.
            if intent is not None and claim_match is True and (
                    getattr(self, "_Controller__collision_compare_claim", None) is not None or
                    getattr(self, "_Controller__collision_compare_future", None) is not None
            ):
                intent.phase = "collision"
        # A completed byte comparison still owns its claim until the normal
        # Controller-side merge helper retires it.  Do that before trusting a
        # model snapshot: a scan can briefly report no collision while the
        # claim is still private, and dispatching in that window would bypass
        # the required equal-cleanup/rescan boundary.
        if intent is not None and intent.collision_leaf_batch is not None and intent.phase == "collision":
            return self.__queue_collision_leaf_batch(file, intent)
        if intent is not None and intent.phase == "collision" and claim_match is True:
            claim = getattr(self, "_Controller__collision_compare_claim", None)
            future = getattr(self, "_Controller__collision_compare_future", None)
            if claim is not None or future is not None:
                if future is not None and not future.done():
                    self.__record_queue_readiness_trace(file.file_id, "queue_preflight_outcome", {
                        "schema": "queue_readiness.v1",
                        "phase": "preflight",
                        "origin": "auto_queue" if getattr(command, "origin", "manual") == "auto_queue" else "manual",
                        "outcome": "deferred",
                        "reason": "comparison_pending",
                    })
                    return "deferred", "comparison_pending", intent
                try:
                    settled_result = self.__move_from_staging(
                        file.full_path, file.path_pair_id, require_collision_proof=True,
                    )
                except Exception:
                    self.logger.warning("Queue collision claim settlement failed", exc_info=True)
                    return "reject", "collision_preflight_error", intent
                settled_name = getattr(settled_result, "name", "unknown").lower()
                if settled_result in (
                        Controller.MoveFromStagingResult.COMPLETED,
                        Controller.MoveFromStagingResult.ALREADY_COMPLETED,
                ):
                    if not self.__queue_scoped_rescan(intent):
                        return "reject", "scoped_rescan_request_failed", intent
                    return "deferred", "collision_equal_scoped_rescan", intent
                if settled_result == Controller.MoveFromStagingResult.DEFERRED:
                    future = getattr(self, "_Controller__collision_compare_future", None)
                    if future is not None:
                        self.__record_queue_readiness_trace(file.file_id, "queue_preflight_outcome", {
                            "schema": "queue_readiness.v1",
                            "phase": "preflight",
                            "origin": "auto_queue" if getattr(command, "origin", "manual") == "auto_queue" else "manual",
                            "outcome": "deferred",
                            "reason": "comparison_pending",
                        })
                        return "deferred", "comparison_pending", intent
                    return "reject", "collision_deferred_terminal", intent
                self.__record_queue_readiness_trace(file.file_id, "queue_preflight_outcome", {
                    "schema": "queue_readiness.v1",
                    "phase": "preflight",
                    "origin": "auto_queue" if getattr(command, "origin", "manual") == "auto_queue" else "manual",
                    "outcome": "rejected",
                    "reason": "collision_{}".format(settled_name),
                })
                return "reject", "collision_{}".format(settled_name), intent
        try:
            unresolved = self.__model_builder.has_unresolved_staging_collision(file.file_id)
            terminalizable_ids = self.__model_builder.get_terminalizable_staging_collision_file_ids()
            if type(unresolved) is not bool or not isinstance(terminalizable_ids, (set, frozenset)):
                raise TypeError("collision authority unavailable")
        except Exception:
            return "reject", "collision_authority_unknown", intent
        if not unresolved:
            if intent is not None and intent.collision_leaf_batch is not None:
                if not intent.collision_leaf_rescan_requested or \
                        intent.collision_leaf_index != len(intent.collision_leaf_batch):
                    return "reject", "collision_authority_stale", intent
                try:
                    resolved = self.__resolve_safe_final_move_paths(file.full_path, file.path_pair_id)
                    if resolved is None:
                        raise OSError(errno.EAGAIN, "collision roots changed")
                    for relative, _, destination_signature, identity in intent.collision_leaf_batch:
                        source = self.__safe_final_move_candidate(resolved[2], relative)
                        destination = self.__safe_final_move_candidate(resolved[3], relative)
                        if source is None or destination is None or os.path.lexists(source) or \
                                not self.__collision_stat_signatures_match(
                                    self.__collision_signature(destination), destination_signature) or \
                                self.__model_builder.get_queue_collision_source_identity(
                                    file.file_id, relative,
                                    frozenset(self.__reconciled_remote_path_pair_ids)) != identity:
                            raise OSError(errno.EAGAIN, "collision batch changed after rescan")
                except Exception:
                    return "reject", "collision_authority_stale", intent
            if intent is not None and intent.phase == "collision":
                if intent.scoped_rescan_attempts >= 1:
                    return "reject", "collision_authority_stale", intent
                if not self.__queue_scoped_rescan(intent):
                    return "reject", "scoped_rescan_request_failed", intent
                return "deferred", "collision_state_rescan_required", intent
            self.__record_queue_readiness_trace(file.file_id, "queue_preflight_outcome", {
                "schema": "queue_readiness.v1",
                "phase": "preflight",
                "origin": "auto_queue" if getattr(command, "origin", "manual") == "auto_queue" else "manual",
                "outcome": "clear",
                "reason": "no_unresolved_collision",
            })
            return "clear", "no_unresolved_collision", intent
        if intent is None:
            intent, stop_state_unknown = self.__queue_preflight_intent_with_stop_state(
                file, command, None,
            )
            if stop_state_unknown:
                return "reject", "stop_state_unknown", intent
        try:
            active_compare = self._has_active_collision_comparison(file.full_path, file.path_pair_id)
        except Exception:
            active_compare = False
        future = getattr(self, "_Controller__collision_compare_future", None)
        if active_compare and future is not None and not future.done():
            intent.phase = "collision"
            self.__record_queue_readiness_trace(file.file_id, "queue_preflight_outcome", {
                "schema": "queue_readiness.v1",
                "phase": "preflight",
                "origin": "auto_queue" if getattr(command, "origin", "manual") == "auto_queue" else "manual",
                "outcome": "deferred",
                "reason": "comparison_pending",
            })
            return "deferred", "comparison_pending", intent
        if file.file_id not in terminalizable_ids:
            if file.is_dir and intent.scoped_rescan_attempts >= 1:
                return self.__queue_collision_leaf_batch(file, intent)
            if intent is not None and intent.scoped_rescan_attempts >= 1:
                return "reject", "collision_not_terminalizable", intent
            if not self.__queue_scoped_rescan(intent):
                return "reject", "scoped_rescan_request_failed", intent
            return "deferred", "collision_scan_not_terminalizable", intent
        try:
            move_result = self.__move_from_staging(
                file.full_path, file.path_pair_id, require_collision_proof=True,
            )
        except Exception:
            self.logger.warning("Queue collision preflight failed", exc_info=True)
            return "reject", "collision_preflight_error", intent
        result_name = getattr(move_result, "name", "unknown").lower()
        if move_result in (
                Controller.MoveFromStagingResult.COMPLETED,
                Controller.MoveFromStagingResult.ALREADY_COMPLETED,
        ):
            if not self.__queue_scoped_rescan(intent):
                return "reject", "scoped_rescan_request_failed", intent
            return "deferred", "collision_equal_scoped_rescan", intent
        if move_result == Controller.MoveFromStagingResult.DEFERRED:
            future = getattr(self, "_Controller__collision_compare_future", None)
            # Keep a completed claim in the collision phase until the next
            # Controller turn settles it through the existing merge helper;
            # rescan must not observe a claim that has not yet been retired.
            if future is not None:
                intent.phase = "collision"
                self.__record_queue_readiness_trace(file.file_id, "queue_preflight_outcome", {
                    "schema": "queue_readiness.v1",
                    "phase": "preflight",
                    "origin": "auto_queue" if getattr(command, "origin", "manual") == "auto_queue" else "manual",
                    "outcome": "deferred",
                    "reason": "comparison_pending",
                })
                return "deferred", "comparison_pending", intent
            return "reject", "collision_deferred_terminal", intent
        self.__record_queue_readiness_trace(file.file_id, "queue_preflight_outcome", {
            "schema": "queue_readiness.v1",
            "phase": "preflight",
            "origin": "auto_queue" if getattr(command, "origin", "manual") == "auto_queue" else "manual",
            "outcome": "rejected",
            "reason": "collision_{}".format(result_name),
        })
        return "reject", "collision_{}".format(result_name), intent

    def __set_active_scanner_files(
        self, active_files: list[tuple[str, Optional[str], Optional[str]]]
    ) -> None:
        if isinstance(self.__active_scanner, MultiPathActiveScanner):
            self.__active_scanner.set_active_files(active_files)
        else:
            self.__active_scanner.set_active_files([name for name, _, _ in active_files])

    def _update_model_compat(self) -> None:
        updater = getattr(self, "_Controller__updater", None)
        if not isinstance(updater, ModelUpdater):
            updater = ModelUpdater(self)
            self.__updater = updater
        self.__sync_private_move_copies()
        updater.update()

    def __incoming_recovery_downloading_roots(self) -> list[tuple[str, int]]:
        snapshot: list[tuple[str, int]] = []
        try:
            pending = getattr(self, "_Controller__pending_queue_dispatches", None)
            candidates = tuple(
                (file_id, getattr(dispatch, "operation_sequence", None))
                for file_id, dispatch in pending.items()
            ) if isinstance(pending, dict) else ()
            with self.__model_lock:
                for file_id, sequence in candidates:
                    file = self.__model.get_file(file_id)
                    if getattr(file, "file_id", None) != file_id:
                        continue
                    if type(sequence) is int:
                        snapshot.append((file_id, sequence))
        except Exception:
            return []
        return snapshot

    def __record_incoming_recovery_root_defaults(
            self, roots: list[tuple[str, int]], *, status_snapshot_fresh: bool = False,
    ) -> None:
        del status_snapshot_fresh
        if not roots:
            return
        observations: list[tuple[str, int, dict[str, object]]] = []
        retirements: list[tuple[str, int]] = []
        try:
            pending = getattr(self, "_Controller__pending_queue_dispatches", None)
            pending_ids = set(pending) if isinstance(pending, dict) else set()
            with self.__model_lock:
                for file_id, sequence in roots:
                    # A retained Queue dispatch still owns this lifecycle;
                    # do not describe it as retired merely because the model
                    # rendered a queued/default row for the current tick.
                    if file_id in pending_ids:
                        continue
                    file = self.__model.get_file(file_id)
                    state_name = getattr(getattr(file, "state", None), "name", None)
                    if state_name == "DOWNLOADING":
                        continue
                    if state_name != "DEFAULT" or getattr(file, "complete_local_coverage", None) is not False:
                        retirements.append((file_id, sequence))
                        continue
                    observations.append((file_id, sequence, {
                        "root_state": "default",
                        "coverage": "incomplete",
                        "publication_outcome": "default_incomplete",
                    }))
        except Exception:
            return
        for file_id, sequence, fields in observations:
            try:
                recorder = self.__incoming_recovery_flow_recorder(file_id, sequence, create=False)
                if recorder is not None:
                    recorder("root_default", fields)
            except Exception:
                pass
        for file_id, sequence in retirements:
            try:
                recorder = self.__incoming_recovery_flow_recorder(
                    file_id, sequence, create=False,
                )
                if recorder is not None:
                    recorder("queue_retired", {
                        "phase": "retirement",
                        "root_state": "unknown",
                        "coverage": "unknown",
                    })
            except Exception:
                pass

    __update_model = _update_model_compat

    def __process_commands(self):
        """Fence every dequeued command until this drain has finished."""
        drain_file_ids: set[str] = set()
        self.__command_dispatch_drain_file_ids = drain_file_ids
        try:
            # The same outer lock protects the relocation busy snapshot and
            # all command-side lifecycle mutations in this drain.
            work_lock_attempt_ns = self.__command_monotonic_ns()
            with self.__work_state_lock:
                work_lock_acquired_ns = self.__command_monotonic_ns()
                self.__process_commands_impl(work_lock_attempt_ns, work_lock_acquired_ns)
        finally:
            with self.__work_state_lock:
                getattr(self, "_Controller__pending_command_dispatch_file_ids", set()).difference_update(
                    drain_file_ids
                )
            self.__command_dispatch_drain_file_ids = None

    def __process_commands_impl(
            self, work_lock_attempt_ns: Optional[int] = None,
            work_lock_acquired_ns: Optional[int] = None,
    ):
        def _notify_failure(_command: Controller.Command,
                            _msg: str,
                            _error_code: int = 400,
                            _file: Optional[ModelFile] = None,
                            *, retry_move_reason: Optional[str] = None,
                            retry_move_authority: Optional[dict[str, object]] = None):
            if _command.retry_move_copy is not None:
                self.__retry_moves.finish(_command)
            if _command.origin == "startup_recovery":
                self.__retire_startup_folder_presentation(_command.filename)
            if retry_move_reason is None:
                self.logger.warning("Command failed. {}".format(_msg))
            elif retry_move_authority is not None:
                self.logger.warning("Command failed. %s [retry_move_admission=%s retry_move_authority=%s]",
                                    _msg, retry_move_reason,
                                    json.dumps(retry_move_authority, sort_keys=True, separators=(",", ":")))
            else:
                self.logger.warning("Command failed. %s [retry_move_admission=%s]", _msg, retry_move_reason)
            if _command.action == Controller.Command.Action.QUEUE and _file is not None:
                deferred_intent = self.__deferred_queue_intents_map().get(_file.file_id)
                if deferred_intent is not None and deferred_intent.command is _command:
                    # The outer command boundary owns this failure when
                    # exact claim settlement is still pending.  Mark it so a
                    # later restoration turn cannot notify the same waiter.
                    deferred_intent.failure_notified = True
                    if not deferred_intent.stop_requested and _command not in joined_queue_commands:
                        self.__retire_deferred_queue_intent(_file.file_id, "queue_command_rejected", _error_code)
            joined_handoff = joined_queue_commands.get(_command)
            if joined_handoff is not None:
                intent, _ = joined_handoff
                intents = self.__deferred_queue_intents_map()
                if intents.get(intent.file_id) is intent:
                    intents.pop(intent.file_id)
            self.__record_command_breadcrumb(
                command=_command,
                message="command_failed",
                details={
                    "command": getattr(_command.action, "name", str(_command.action)),
                    "message": _msg,
                    "error_code": _error_code,
                    "file_name": _file.name if _file is not None else _command.filename,
                    "lifecycle_phase": "dispatch",
                    **({"retry_move_admission_reason": retry_move_reason} if retry_move_reason else {}),
                },
                event_type="failure",
                file=_file,
            )
            for _callback_index, _callback in enumerate(_command.callbacks):
                self.__record_queue_callback_trace(_command, _callback_index, "failure", _error_code)
                _callback.on_failure(_msg, _error_code)

        deferred_commands: list[Controller.Command] = []
        # Queue commands are drained before the next model refresh. Retain
        # accepted identities until their authoritative lifecycle is observed
        # (or bounded reconciliation expires an unobserved acknowledgement).
        self.__reconcile_queue_dispatch_pending()
        joined_queue_commands = self.__prepare_deferred_queue_retries()
        pending_queue_dispatches = self.__queue_dispatch_pending()

        def reject_pending_queue(command: Controller.Command, file_id: str) -> bool:
            pending = pending_queue_dispatches.get(file_id)
            if pending is None or (pending.guarded_child is None and pending.guarded_staging is None):
                return False
            target = "child" if pending.guarded_child is not None else "folder"
            _notify_failure(command, f"This {target} Queue is already awaiting transfer admission", 409)
            return True

        stopped_queue_lifecycle_ids: set[str] = set()
        # Commands already queued keep precedence over proof and copy settlement.
        retry_moves = self.__retry_moves
        for continuation in retry_moves.continuations(
                self.__manual_retry_moves(), self.__retry_move_census_current, self._take_root_copy_ready_signal,
        ):
            self.__command_queue.put(continuation)
        while not self.__command_queue.empty():
            command = self.__command_queue.get()
            if command.action == Controller.Command.Action.RETRY_MOVE and \
                    not retry_moves.dequeued(command, self.__retry_move_census_current):
                continue
            joined_handoff = joined_queue_commands.get(command)
            if joined_handoff is not None:
                joined_intent, allow_local_root_proof = joined_handoff
                if self.__deferred_queue_intents_map().get(joined_intent.file_id) is not joined_intent or \
                        joined_intent.stop_requested:
                    continue
            if command.action == Controller.Command.Action.QUEUE:
                if reject_pending_queue(command, command.filename):
                    continue
                try:
                    self.record_queue_ingress_phase(getattr(command, "queue_ingress_token", None), "dequeued")
                except BaseException:
                    pass
            timing = self.__command_timing_context(command)
            if timing is not None:
                try:
                    timing["work_lock_attempt_ns"] = work_lock_attempt_ns
                    timing["work_lock_acquired_ns"] = work_lock_acquired_ns
                    timing["queue_get_ns"] = self.__command_monotonic_ns()
                except Exception:
                    pass
            self.logger.info("Received command {} for file {}".format(str(command.action), command.filename))
            try:
                target = self.__command_target(command)
                file = self.__get_command_model_file(target)
                if self.__is_delete_command_action(command.action) and (
                        file.file_id != target or
                        (command.delete_guard_name is not None and file.name != command.delete_guard_name)):
                    raise ModelError("Delete target changed")
            except ModelError:
                self.__invalidate_child_resumes_for_command(command)
                self.__command_timing_stamp(timing, "model_resolved_ns")
                self.__record_command_breadcrumb(
                    command=command,
                    message="command_dequeued",
                    details={
                        "command": getattr(command.action, "name", str(command.action)),
                        "file_name": command.filename,
                        "queue_size": self.__safe_command_queue_size(),
                    },
                )
                _notify_failure(command, "File '{}' not found".format(command.filename), 404)
                continue
            # A legacy bare name can resolve to a guarded pair-qualified target.
            # Reject it before superseding the pending command's resume ownership.
            if (command.action == Controller.Command.Action.QUEUE and file.file_id != command.filename
                    and reject_pending_queue(command, file.file_id)):
                continue
            self.__invalidate_child_resumes_for_command(command)
            self.__command_timing_stamp(timing, "model_resolved_ns")
            if command.origin != "startup_recovery" and command.action in (
                    Controller.Command.Action.QUEUE, Controller.Command.Action.STOP,
                    Controller.Command.Action.DELETE_LOCAL, Controller.Command.Action.DELETE_REMOTE,
            ):
                self.__invalidate_child_resumes_for(file)
            self.__record_command_breadcrumb(
                command=command,
                message="command_dequeued",
                details={
                    "command": getattr(command.action, "name", str(command.action)),
                    "file_name": file.name,
                    "queue_size": self.__safe_command_queue_size(),
                    "origin": getattr(command, "origin", "manual"),
                },
                file=file,
            )
            if self.__path_pair_runtime_error is not None:
                _notify_failure(command, self.__path_pair_runtime_error, 503, file)
                continue
            if not self.__begin_command_dispatch(file.file_id, file.path_pair_id):
                _notify_failure(command, "Path pair relocation is in progress", 409, file)
                continue
            if command.action != Controller.Command.Action.RETRY_MOVE:
                self.__supersede_retry_root_proofs(file.file_id)
            self.__temp_diag(
                "command_received",
                file_id=file.file_id,
                file_name=file.name,
                command=getattr(command.action, "name", str(command.action)),
                state=getattr(file.state, "name", file.state),
                local_size=file.local_size,
                remote_size=file.remote_size,
                is_dir=file.is_dir,
            )

            if command.action == Controller.Command.Action.QUEUE:
                # Re-resolve immediately before any transport side effect. A
                # model refresh may have advanced this exact file since the
                # command was dequeued (for example, to QUEUED or
                # DOWNLOADING), and identity must remain file-id/path-pair
                # aware rather than falling back to a name match.
                try:
                    file = self.__get_command_model_file(command.filename)
                except ModelError:
                    _notify_failure(command, "File '{}' not found".format(command.filename), 404)
                    continue
                if file.file_id != command.filename and reject_pending_queue(command, file.file_id):
                    continue
                if joined_handoff is not None:
                    # A scanner can admit newer scoped work while this
                    # command waits in the drain. Keep the original intent
                    # and deadline until its selected root still proves ready.
                    if not self.__queue_scoped_rescan_ready(
                            joined_intent, file, allow_recoverable_local_root_proof=allow_local_root_proof,
                    ):
                        continue
                    self.__deferred_queue_intents_map().pop(file.file_id, None)
                folder_resume_progress = None
                if command.origin == "startup_recovery":
                    recovery_intent = self.__persist.folder_resume_intents.get(file.file_id)
                    source = self.__model_builder.get_remote_source_root(file.file_id)
                    stopped_paths = self.__startup_recovery_relative_paths(
                        self.__persist.stopped_file_names, file.path_pair_id,
                    )
                    busy_paths = self.__startup_recovery_owned_paths(file.path_pair_id, file.file_id)
                    try:
                        ready = recovery_intent is not None and source is not None and file.is_dir and \
                            self.is_path_pair_reconciled(file.path_pair_id) and \
                            not any(self.__pending_completion_overlaps_scope(other, file.full_path)
                                    for other in stopped_paths | busy_paths) and \
                            not self.__has_pending_completion_transaction(file.file_id) and \
                            not self.__model_builder.has_complete_local_coverage(file.file_id) and \
                            not self.__model_builder.has_unresolved_staging_collision(file.file_id) and \
                            self.__folder_resume_identity(file, source) == recovery_intent
                        staged_bytes = self.__folder_resume_staging_bytes(file, source) if ready else None
                    except OSError:
                        self.__startup_recovered_path_pair_ids.discard(file.path_pair_id)
                        self.__startup_recovery_done = False
                        continue
                    if staged_bytes is None:
                        self.__retire_startup_folder_presentation(file.file_id)
                        self.logger.info("Saved folder resume is waiting for verified source and staging")
                        continue
                    folder_resume_progress = _FolderResumeProgress(source, recovery_intent[0], staged_bytes)

                startup_recovery_owns_request = file.file_id in self.__startup_recovery_owners
                if any(
                        pair_id == file.path_pair_id and recovered_id != file.file_id
                        and self.__pending_completion_overlaps_scope(name, file.full_path)
                        for recovered_id, (name, pair_id) in self.__startup_recovery_owners.items()
                ):
                    _notify_failure(command, "Transfer is still pending or active; Queue was rejected", 409, file)
                    continue

                # A Delete Local process owns the physical target until it
                # settles.  Do not turn a retained completion publication
                # into a new LFTP lifecycle while that delete can still
                # succeed or fail for this exact canonical file identity.
                if self.__has_pending_delete_local_command(file.file_id):
                    _notify_failure(
                        command,
                        "Local deletion is still pending; Queue was rejected",
                        409,
                        file,
                    )
                    continue

                pending_completion_recovery = self.__has_pending_completion_transaction(file.file_id)
                already_active = not pending_completion_recovery and file.state in (
                    ModelFile.State.QUEUED,
                    ModelFile.State.DOWNLOADING,
                )
                deferred_queue_intent = self.__deferred_queue_intents_map().get(file.file_id)
                try:
                    stopped_marked = self.__is_explicitly_stopped(file.full_path, file.path_pair_id)
                except Exception:
                    # A stop marker lookup is part of Queue admission
                    # authority.  If it is unavailable, create a bounded
                    # terminal intent when needed so an exact active claim
                    # can be restored before this command is rejected.
                    self.logger.warning(
                        "Queue stop-state lookup failed; rejecting admission safely",
                        exc_info=True,
                    )
                    if deferred_queue_intent is None:
                        deferred_queue_intent = DeferredQueueIntent(
                            command, file.file_id, file.path_pair_id,
                        )
                        self.__deferred_queue_intents_map()[file.file_id] = deferred_queue_intent
                    elif command is not deferred_queue_intent.command:
                        deferred_queue_intent.command.callbacks.extend(command.callbacks)
                        command = deferred_queue_intent.command
                    deferred_queue_intent.stop_requested = True
                    retired = self.__retire_deferred_queue_intent(
                        file.file_id, "stop_state_unknown",
                    )
                    if retired:
                        self.__notify_deferred_queue_failure(
                            deferred_queue_intent, "stop_state_unknown",
                        )
                    else:
                        _notify_failure(
                            command,
                            "Queue stop state is unavailable; Queue was rejected",
                            409,
                            file,
                        )
                    continue
                stop_boundary = file.file_id in stopped_queue_lifecycle_ids or stopped_marked
                if stop_boundary:
                    pending_queue_dispatches.pop(file.file_id, None)
                if deferred_queue_intent is not None and command is not deferred_queue_intent.command:
                    # A duplicate Queue waiter inherits the one bounded
                    # preflight intent; it must never start a second compare,
                    # rescan, or LFTP admission.
                    if deferred_queue_intent.failure_notified:
                        self.__notify_queue_failure_callbacks(
                            command,
                            "preflight was already rejected",
                        )
                    else:
                        deferred_queue_intent.command.callbacks.extend(command.callbacks)
                    if getattr(command, "origin", "manual") != "auto_queue":
                        deferred_queue_intent.command.origin = command.origin
                    self.__record_queue_readiness_trace(file.file_id, "queue_final_decision", {
                        "schema": "queue_readiness.v1",
                        "phase": "final_decision",
                        "origin": "auto_queue" if getattr(command, "origin", "manual") == "auto_queue" else "manual",
                        "outcome": "deferred",
                        "reason": "duplicate_waiter_coalesced",
                        "dispatch_attempted": False,
                    })
                    continue
                pending_dispatch = pending_queue_dispatches.get(file.file_id)
                pending_timeout = max(
                    1, getattr(self, "_Controller__lftp_status_cache_max_age_seconds", 3)
                )
                retry_after_ambiguity = not startup_recovery_owns_request and pending_dispatch is not None and (
                    time.monotonic() - pending_dispatch.accepted_at_monotonic >= pending_timeout
                    and not any(
                        operation.action == "queue" and operation.file_id == file.file_id
                        and operation.operation_sequence == pending_dispatch.operation_sequence
                        and operation.pending_dispatch is pending_dispatch
                        for operation in getattr(self, "_Controller__lftp_operations", ())
                    )
                )
                already_dispatched = (startup_recovery_owns_request and not stop_boundary) or (
                    pending_dispatch is not None and not retry_after_ambiguity
                )
                collision_observed = False
                collision_terminalizable = False
                collision_observation = "not_applicable"
                try:
                    collision_observed = bool(
                        self.__model_builder.has_unresolved_staging_collision(file.file_id)
                    )
                    terminalizable_ids = self.__model_builder.get_terminalizable_staging_collision_file_ids()
                    collision_terminalizable = file.file_id in terminalizable_ids
                    collision_observation = "present" if collision_observed else "absent"
                except Exception:
                    collision_observation = "unknown"
                local_root_scan_proof_current = self.__has_current_local_root_scan_proof(file)
                if command.origin == "manual" and not local_root_scan_proof_current and file.is_dir and \
                        not self.is_path_pair_reconciled(file.path_pair_id):
                    local_root_scan_proof_current = self.__queue_missing_root_token(file, probe=True) is not None
                self.__record_queue_readiness_trace(file.file_id, "queue_model_boundary", {
                    "schema": "queue_readiness.v1",
                    "phase": "model_boundary",
                    "origin": "auto_queue" if getattr(command, "origin", "manual") == "auto_queue" else "manual",
                    "is_dir": file.is_dir,
                    "explicit_stop": stopped_marked,
                    "stop_boundary": stop_boundary,
                    "already_active": already_active,
                    "already_dispatched": already_dispatched,
                    "retry_after_ambiguity": retry_after_ambiguity,
                    "collision_observation": collision_observation,
                    "collision_unresolved": collision_observed,
                    "collision_terminalizable": collision_terminalizable,
                    "local_root_scan_proof_current": local_root_scan_proof_current,
                    "remote_available": file.remote_size is not None,
                    "transferable_remote_content": file.remote_has_transferable_content,
                })
                if (already_active and not stop_boundary and not retry_after_ambiguity) or already_dispatched:
                    if deferred_queue_intent is None and (
                            getattr(self, "_Controller__collision_compare_claim", None) is not None or
                            getattr(self, "_Controller__collision_compare_future", None) is not None
                    ):
                        candidate_intent = DeferredQueueIntent(
                            command,
                            file.file_id,
                            file.path_pair_id,
                            stop_marker_at_defer=stopped_marked,
                        )
                        claim_match = self.__deferred_collision_claim_match(candidate_intent)
                        if claim_match is not False:
                            # Preserve an exact or ambiguous owner claim as a
                            # terminal intent; only a known different owner
                            # may pass through this idempotent no-op branch.
                            deferred_queue_intent = candidate_intent
                            self.__deferred_queue_intents_map()[file.file_id] = candidate_intent
                    retired = self.__retire_deferred_queue_intent(file.file_id, "idempotent_queue")
                    if not retired:
                        # An idempotent Queue must not clear Stop or report
                        # success while its exact collision claim remains
                        # private.  The retained terminal intent owns any
                        # later settlement retry; this boundary owns the
                        # single immediate failure notification.
                        self.__record_queue_readiness_trace(file.file_id, "queue_final_decision", {
                            "schema": "queue_readiness.v1",
                            "phase": "final_decision",
                            "origin": "auto_queue" if getattr(command, "origin", "manual") == "auto_queue" else "manual",
                            "outcome": "rejected",
                            "reason": "idempotent_claim_settlement_pending",
                            "dispatch_attempted": False,
                        })
                        _notify_failure(
                            command,
                            "Queue collision cleanup is still pending; Queue was rejected",
                            409,
                            file,
                        )
                        continue
                    Controller.__clear_persist_key(
                        self.__persist.stopped_file_names,
                        file.name,
                        file.path_pair_id
                    )
                    self.__record_transfer_stop_breadcrumb(
                        file.file_id,
                        source="queue",
                        marker_before=stopped_marked,
                        marker_after=self.__has_persist_key(
                            self.__persist.stopped_file_names,
                            file.name,
                            file.path_pair_id,
                        ),
                        backend_outcome="success",
                        marker_observed=False,
                        rejection_reason="none",
                        message="transfer_stop_queue_marker_clear",
                    )
                    _record_fractional_queue_trace(self, file.file_id, "queue_dispatch", lambda: {
                        "schema": "fractional_mtime_redownload.queue_dispatch.v2",
                        "dispatch_mode": "idempotent_noop",
                        "future_outcome": "not_applicable",
                        "status_acknowledgement": "already_active" if already_active else "pending",
                        "result": "accepted",
                    })
                    self.__record_command_breadcrumb(
                        command=command,
                        message="command_dispatched",
                        details={
                            "command": "QUEUE",
                            "mode": "idempotent_noop",
                            "already_active": already_active,
                            "already_dispatched": already_dispatched,
                            "stopped_marked": stopped_marked,
                        },
                        file=file,
                    )
                elif file.remote_size is None:
                    self.__retire_deferred_queue_intent(file.file_id, "remote_unavailable")
                    _record_fractional_queue_trace(self, file.file_id, "queue_dispatch", lambda: {
                        "schema": "fractional_mtime_redownload.queue_dispatch.v2",
                        "dispatch_mode": "not_dispatched",
                        "future_outcome": "not_applicable",
                        "status_acknowledgement": "not_applicable",
                        "result": "rejected",
                        "reason": "remote_unavailable",
                    })
                    _notify_failure(command, "File '{}' does not exist remotely".format(command.filename), 404, file)
                    continue
                elif not file.remote_has_transferable_content:
                    self.__retire_deferred_queue_intent(file.file_id, "remote_content_unavailable")
                    _record_fractional_queue_trace(self, file.file_id, "queue_dispatch", lambda: {
                        "schema": "fractional_mtime_redownload.queue_dispatch.v2",
                        "dispatch_mode": "not_dispatched",
                        "future_outcome": "not_applicable",
                        "status_acknowledgement": "not_applicable",
                        "result": "rejected",
                        "reason": "remote_has_no_transferable_content",
                    })
                    _notify_failure(
                        command,
                        "File '{}' has no transferable remote content".format(command.filename),
                        409,
                        file,
                    )
                    continue
                # AutoQueue selects through the same effective predicate, and
                # controller-owned builder authority cannot change between
                # selection and this drain; rejecting its callback-free
                # command would lose the retained candidate.
                elif file.is_dir and command.origin != "auto_queue" and not self.is_path_pair_reconciled(
                        file.path_pair_id
                ) and not local_root_scan_proof_current:
                    # Manual directory Queue must wait for a trustworthy
                    # local+remote model boundary. Keep the caller's command
                    # and callbacks in the controller-owned intent map while
                    # the targeted two-sided scan establishes that boundary.
                    def scan_authority_deferred_details() -> dict[str, object]:
                        """Return bounded, identity-free scan readiness evidence."""
                        local_reconciled = file.path_pair_id in getattr(
                            self, "_Controller__reconciled_local_path_pair_ids", set(),
                        )
                        remote_reconciled = file.path_pair_id in getattr(
                            self, "_Controller__reconciled_remote_path_pair_ids", set(),
                        )
                        unknown_local_overlay: Optional[bool] = False
                        unknown_snapshotter = getattr(
                            getattr(self, "_Controller__model_builder", None),
                            "unknown_local_path_pair_ids_snapshot", None,
                        )
                        if callable(unknown_snapshotter):
                            try:
                                unknown_snapshot = unknown_snapshotter()
                                if isinstance(unknown_snapshot, (set, frozenset, list, tuple)):
                                    unknown_local_overlay = file.path_pair_id in unknown_snapshot
                                else:
                                    unknown_local_overlay = None
                            except Exception:
                                unknown_local_overlay = None
                        authority_snapshot = getattr(
                            self, "_Controller__scan_authority_snapshot", {},
                        )
                        if not isinstance(authority_snapshot, dict):
                            authority_snapshot = {}

                        def bounded_version(value: object) -> Optional[int]:
                            return value if type(value) is int and 0 <= value <= 2_147_483_647 else None

                        model_version = bounded_version(authority_snapshot.get("model_version"))
                        if model_version is None:
                            model_version = bounded_version(
                                getattr(getattr(self, "_Controller__model", None), "version", None),
                            )
                        return {
                            "schema": "queue_readiness.v2",
                            "phase": "final_decision",
                            "decision_boundary": "scan_authority",
                            "origin": "manual",
                            "outcome": "deferred",
                            "decision": "defer",
                            "reason": "initial_scan_authority_pending",
                            "dispatch_attempted": False,
                            "local_reconciled": local_reconciled,
                            "remote_reconciled": remote_reconciled,
                            "local_root_scan_proof_current": local_root_scan_proof_current,
                            "unknown_local_overlay": unknown_local_overlay,
                            "path_pair_scope_configured": file.path_pair_id in getattr(
                                self, "_Controller__path_pairs_by_id", {},
                            ),
                            "publication_id": bounded_version(
                                authority_snapshot.get("publication_id"),
                            ),
                            "model_version": model_version,
                        }

                    # Capture the authority boundary before invalidating the
                    # standing reconciliation sets for the targeted scan.
                    self.__record_queue_readiness_trace(
                        file.file_id,
                        "queue_final_decision",
                        scan_authority_deferred_details,
                    )
                    if deferred_queue_intent is None:
                        deferred_queue_intent = DeferredQueueIntent(
                            command,
                            file.file_id,
                            file.path_pair_id,
                            phase="initial_rescan",
                            stop_marker_at_defer=stopped_marked,
                        )
                        self.__deferred_queue_intents_map()[file.file_id] = deferred_queue_intent
                    if not deferred_queue_intent.rescan_requested:
                        if not self.__queue_scoped_rescan(
                                deferred_queue_intent, phase="initial_rescan",
                        ):
                            retired = self.__retire_deferred_queue_intent(
                                file.file_id, "scoped_rescan_request_failed",
                            )
                            if retired:
                                self.__notify_deferred_queue_failure(
                                    deferred_queue_intent,
                                    "scoped_rescan_request_failed",
                                )
                            continue
                    _record_fractional_queue_trace(self, file.file_id, "queue_dispatch", lambda: {
                        "schema": "fractional_mtime_redownload.queue_dispatch.v2",
                        "dispatch_mode": "not_dispatched",
                        "future_outcome": "not_applicable",
                        "status_acknowledgement": "pending",
                        "result": "deferred",
                        "reason": "initial_scan_authority_pending",
                    })
                    continue

                elif file.is_dir and file.full_path != file.name:
                    self.__retire_deferred_queue_intent(file.file_id, "directory_root_invalid")
                    _notify_failure(
                        command,
                        "Queue supports directory roots only; queue the containing directory",
                        409,
                        file,
                    )
                    continue
                else:
                    preflight_outcome, preflight_reason, deferred_queue_intent = self.__queue_collision_preflight(
                        file, command, deferred_queue_intent,
                    )
                    if preflight_outcome == "deferred":
                        self.__deferred_queue_intents_map()[file.file_id] = cast(
                            DeferredQueueIntent, deferred_queue_intent,
                        )
                        self.__record_queue_readiness_trace(file.file_id, "queue_final_decision", {
                            "schema": "queue_readiness.v1",
                            "phase": "final_decision",
                            "origin": "auto_queue" if getattr(command, "origin", "manual") == "auto_queue" else "manual",
                            "outcome": "deferred",
                            "reason": preflight_reason,
                            "dispatch_attempted": False,
                        })
                        continue
                    if preflight_outcome == "reject":
                        intent_map = self.__deferred_queue_intents_map()
                        intent_was_present = file.file_id in intent_map
                        intent_phase = deferred_queue_intent.phase if deferred_queue_intent is not None and \
                            deferred_queue_intent.phase in ("initial_rescan", "rescan", "collision") else "none"
                        intent_attempts = deferred_queue_intent.scoped_rescan_attempts \
                            if deferred_queue_intent is not None and \
                            type(deferred_queue_intent.scoped_rescan_attempts) is int and \
                            0 <= deferred_queue_intent.scoped_rescan_attempts <= 1_000_000 else None
                        collision_claim_present = (
                            self._Controller__collision_compare_claim is not None
                            if hasattr(self, "_Controller__collision_compare_claim") else None
                        )
                        collision_future_present = (
                            self._Controller__collision_compare_future is not None
                            if hasattr(self, "_Controller__collision_compare_future") else None
                        )
                        intent_settlement_succeeded = self.__retire_deferred_queue_intent(
                            file.file_id, preflight_reason,
                        )
                        intent_retired = intent_was_present and intent_settlement_succeeded
                        self.__record_queue_readiness_trace(file.file_id, "queue_final_decision", {
                            "schema": "queue_readiness.v1",
                            "phase": "final_decision",
                            "origin": "auto_queue" if getattr(command, "origin", "manual") == "auto_queue" else "manual",
                            "outcome": "rejected",
                            "reason": preflight_reason,
                            "dispatch_attempted": False,
                            "intent_was_present": intent_was_present,
                            "intent_retired": intent_retired,
                            "intent_settlement_succeeded": intent_settlement_succeeded,
                            "intent_phase": intent_phase,
                            "intent_scoped_rescan_attempts": intent_attempts,
                            "collision_claim_present": collision_claim_present,
                            "collision_future_present": collision_future_present,
                            "collision_observation": collision_observation
                            if collision_observation in ("absent", "not_applicable", "present", "unknown")
                            else "unknown",
                            "collision_unresolved": collision_observed
                            if collision_observation != "unknown" else None,
                            "collision_terminalizable": collision_terminalizable
                            if collision_observation != "unknown" else None,
                        })
                        _notify_failure(command, "Queue preflight is not safe", 409, file)
                        continue
                    operation_sequence = None
                    lifecycle_before_queue = None
                    dispatch = None
                    sync_backend_rejected = False
                    exclusions_present = False
                    try:
                        path_pair = self.__get_path_pair(file.path_pair_id)
                        local_base_dir_path = self.__get_staging_path(file.path_pair_id if path_pair else None)
                        relative_path = self.__canonical_relative_transfer_path(file)
                        try:
                            stopped_marked = self.__is_explicitly_stopped(file.full_path, file.path_pair_id)
                        except Exception:
                            # Recheck the stop boundary immediately before
                            # exclusion/LFTP admission.  An unavailable
                            # result is terminal for this Queue attempt; use
                            # the same exact-claim settlement path as the
                            # initial admission check.
                            self.logger.warning(
                                "Queue final stop-state lookup failed; rejecting admission safely",
                                exc_info=True,
                            )
                            if deferred_queue_intent is None:
                                deferred_queue_intent = DeferredQueueIntent(
                                    command, file.file_id, file.path_pair_id,
                                )
                                self.__deferred_queue_intents_map()[file.file_id] = deferred_queue_intent
                            elif command is not deferred_queue_intent.command:
                                deferred_queue_intent.command.callbacks.extend(command.callbacks)
                                command = deferred_queue_intent.command
                            deferred_queue_intent.stop_requested = True
                            retired = self.__retire_deferred_queue_intent(
                                file.file_id, "stop_state_unknown",
                            )
                            if retired:
                                self.__notify_deferred_queue_failure(
                                    deferred_queue_intent, "stop_state_unknown",
                                )
                            else:
                                _notify_failure(
                                    command,
                                    "Queue stop state is unavailable; Queue was rejected",
                                    409,
                                    file,
                                )
                            continue
                        self.__log_stop_resume_trace(
                            "queue_after_stop" if stopped_marked else "queue_fresh",
                            file.file_id,
                            file.name,
                            file.path_pair_id,
                            file.is_dir,
                            getattr(file.state, "name", file.state),
                            path_pair.remote_path if path_pair else None,
                            local_base_dir_path,
                            stopped_marked
                        )
                        queue_kwargs: dict[str, object] = {}
                        # Allocate the operation identity before exclusion
                        # serialization so its causal evidence joins the
                        # eventual manual Queue dispatch/future/status flow.
                        operation_sequence = self.__next_lftp_operation_sequence(file.file_id)
                        queue_trace_flow_id = _fractional_queue_flow_id(
                            self, file.file_id, operation_sequence,
                        )
                        completion_trace_correlation: Optional[str] = None
                        try:
                            completion_trace_correlation = "completion:{}".format(
                                opaque_trace_correlation(file.file_id)
                            )
                        except Exception:
                            # Diagnostic transport must never alter Queue
                            # admission or dispatch for an unusual identity.
                            self.logger.debug(
                                "Ignoring Queue completion correlation failure",
                                exc_info=True,
                            )
                        # Keep the existing operation flow available to the
                        # caller boundary even when a failed/cancelled Queue
                        # dispatch removes its pending registry entry before
                        # callbacks are delivered.
                        command.queue_trace_flow_id = queue_trace_flow_id
                        command.completion_trace_correlation = completion_trace_correlation
                        for callback in command.callbacks:
                            try:
                                setattr(callback, "queue_trace_flow_id", queue_trace_flow_id)
                            except Exception:
                                # Diagnostic transport must not reject Queue
                                # admission for callbacks with fixed slots.
                                pass
                            try:
                                setattr(callback, "completion_trace_correlation", completion_trace_correlation)
                            except Exception:
                                # Diagnostic transport must not reject Queue
                                # admission for callbacks with fixed slots.
                                pass
                        local_root_proof = self.__current_local_root_scan_proof(file) if local_root_scan_proof_current else None
                        exclude_patterns = self.__transfer_exclude_patterns(
                            file.file_id,
                            file.is_dir,
                            queue_trace_flow_id,
                            path_pair_id=file.path_pair_id,
                            local_root_proof=local_root_proof,
                        )
                        staged_leaves: tuple[QueueStagingLeaf, ...] = ()
                        staged_remote_root = None
                        staged_refresh_generation = None
                        if file.is_dir and command.origin == "manual" and not stopped_marked and \
                                path_pair is not None and isinstance(self.__lftp, Lftp) and self.__uses_async_lftp_owner():
                            staging_plan = self.__queue_staging_plan(file)
                            if staging_plan is None:
                                self.__retire_deferred_queue_intent(file.file_id, "staging_plan_unavailable")
                                _notify_failure(command, "Current staging custody is unavailable; Queue was rejected", 409, file)
                                continue
                            if staging_plan:
                                staged_leaves = staging_plan
                                staged_remote_root = self.__model_builder.get_remote_source_root(file.file_id)
                                staged_refresh_generation = self.__path_pair_refresh_generation
                                configured = parse_exclude_patterns(exclude_patterns) if isinstance(exclude_patterns, str) \
                                    else exclude_patterns
                                exclude_patterns = [*configured, *(ExactPathExclusion(leaf.relative_path)
                                                                   for leaf in staged_leaves)]
                        if exclude_patterns:
                            queue_kwargs["exclude_patterns"] = exclude_patterns
                        exclusions_present = bool(exclude_patterns)
                        source_identity = self.__model_builder.get_remote_resume_source_identity(
                            file.full_path, file.path_pair_id,
                        )
                        if not isinstance(source_identity, tuple) or len(source_identity) != 2 or \
                                type(source_identity[0]) is not int or type(source_identity[1]) is not int:
                            source_identity = None
                        allow_resume = self.__allow_file_resume(
                            file.file_id, file.is_dir, source_identity,
                        )
                        allow_legacy_get_resume = self.__allow_legacy_file_resume(
                            file.file_id, file.is_dir, source_identity,
                        )
                        if self.__uses_async_lftp_owner() and not file.is_dir:
                            queue_kwargs["allow_resume"] = allow_resume
                            if source_identity is not None:
                                queue_kwargs["expected_size"] = source_identity[0]
                            if allow_legacy_get_resume:
                                queue_kwargs["allow_legacy_get_resume"] = True
                        if self.__uses_async_lftp_owner() and queue_trace_flow_id is not None and \
                                self.__lftp_queue_flow_trace_is_enabled():
                            queue_kwargs["trace_flow_id"] = queue_trace_flow_id
                        queue_diagnostic_enabled = self.__uses_async_lftp_owner()
                        queue_diagnostic_recorder = self.__incoming_recovery_flow_recorder(
                            file.file_id, operation_sequence, require_admission=True,
                        ) if queue_diagnostic_enabled else None
                        lifecycle_before_queue = self.__download_start_lifecycle_snapshot(file.file_id)
                        dispatch = PendingQueueDispatch(
                            time.monotonic(), file.full_path, file.path_pair_id, file.is_dir, operation_sequence,
                            source_identity if not allow_resume else None,
                        )
                        if file.is_dir and file.path_pair_id is not None and isinstance(self.__lftp, Lftp):
                            folder_source = self.__model_builder.get_remote_source_root(file.file_id)
                            if isinstance(folder_source, SystemFile):
                                accepted = self.__progressive_remote_scan_state.accepted_root_source(
                                    file.path_pair_id, file.name,
                                )
                                dispatch.final_folder = _PendingFinalFolderQueue(
                                    folder_source, accepted[1] if accepted is not None and accepted[0] is folder_source else None,
                                    self.__path_pair_refresh_generation,
                                )
                        if (not file.is_dir and getattr(command, "origin", "manual") == "manual" and
                                isinstance(file.full_path, str) and "/" in file.full_path and
                                source_identity is not None):
                            try:
                                child_root = file.full_path.split("/", 1)[0]
                                if self.__is_explicitly_stopped(child_root, file.path_pair_id):
                                    child_root_id = ModelFile.build_file_id(child_root, file.path_pair_id)
                                    dispatch.child_resume_parent = child_root
                                    dispatch.child_resume_parent_epoch = getattr(
                                        self, "_Controller__transfer_lifecycle_epochs", {},
                                    ).get(child_root_id, 0)
                                    dispatch.child_resume_source_identity = source_identity
                                    dispatch.child_resume_refresh_generation = getattr(
                                        self, "_Controller__path_pair_refresh_generation", None,
                                    )
                            except Exception:
                                # Optional child authority must never change Queue admission.
                                dispatch.child_resume_parent = None
                        is_new_transfer_lifecycle = folder_resume_progress is None and (
                            pending_completion_recovery or stop_boundary or file.state not in (
                                ModelFile.State.QUEUED, ModelFile.State.DOWNLOADING,
                            )
                        )
                        if (isinstance(self.__lftp, Lftp) and self.__uses_async_lftp_owner() and allow_resume
                                and dispatch.child_resume_parent is not None):
                            dispatch.guarded_child = _GuardedChildQueue(
                                command, file,
                                _ChildPublicationBoundary(self, dispatch.child_resume_parent, dispatch.name,
                                                          dispatch.path_pair_id, lambda: True,
                                                          expected_child_stop=stopped_marked),
                                stopped_marked, is_new_transfer_lifecycle,
                            )
                        if staged_leaves:
                            dispatch.guarded_staging = _GuardedStagingQueue(
                                command, file, stopped_marked, is_new_transfer_lifecycle,
                            )
                        # Install the visible intent before submitting. This
                        # is deliberately local: Queue HTTP acknowledgement
                        # must not wait for the LFTP prompt.
                        root_proof_needed = file.is_dir and command.origin != "auto_queue" and \
                            not self.is_path_pair_reconciled(file.path_pair_id)
                        if joined_handoff is not None:
                            # Queue preflight can outlive a scanner generation.
                            # Reserve only while the same selected authority is
                            # current, then release before persistence or LFTP.
                            if not self.__queue_scoped_rescan_ready(
                                    joined_intent, file,
                                    allow_recoverable_local_root_proof=allow_local_root_proof,
                                    dispatch_reservation=(pending_queue_dispatches, dispatch),
                            ):
                                self.__deferred_queue_intents_map()[file.file_id] = joined_intent
                                self.__record_queue_readiness_trace(file.file_id, "queue_final_decision", {
                                    "schema": "queue_readiness.v1",
                                    "phase": "final_decision",
                                    "origin": "manual",
                                    "outcome": "deferred",
                                    "reason": "joined_scan_authority_changed_before_dispatch",
                                    "dispatch_attempted": False,
                                })
                                continue
                        elif root_proof_needed:
                            process = getattr(self, "_Controller__local_scan_process", None)
                            admission_lock = getattr(process, "root_scan_admission_lock", None)
                            proof_current = False
                            if callable(getattr(admission_lock, "__enter__", None)):
                                absence_token = self.__queue_missing_root_token(file, probe=True)
                                # Recheck only the O(1) proof immediately at
                                # in-memory dispatch admission; do not hold the
                                # scanner lock across collision work or LFTP.
                                with admission_lock:
                                    proof_current = self.__has_current_local_root_scan_proof(file) or (
                                        absence_token is not None and
                                        absence_token == self.__queue_missing_root_token(file, probe=False)
                                    )
                                    if proof_current:
                                        pending_queue_dispatches[file.file_id] = dispatch
                            # If work was admitted before this check, retain
                            # the command for the normal deferred-rescan path.
                            # Queue insertion happens after releasing the
                            # scanner lock to preserve the established lock
                            # order.
                            if not proof_current:
                                self.__command_queue.put(command)
                                self.__record_queue_readiness_trace(file.file_id, "queue_final_decision", {
                                    "schema": "queue_readiness.v1",
                                    "phase": "final_decision",
                                    "origin": "manual",
                                    "outcome": "deferred",
                                    "reason": "local_scan_authority_changed_before_dispatch",
                                    "dispatch_attempted": False,
                                })
                                self.wake_process()
                                continue
                        else:
                            pending_queue_dispatches[file.file_id] = dispatch
                        if command.origin == "manual" and file.is_dir and \
                                getattr(self, "_Controller__persist_controller_state", None) is not None:
                            try:
                                durable = self.__folder_resume_identity(file)
                            except (OSError, ValueError, TypeError):
                                durable = None
                            if durable is not None and (dispatch.guarded_staging is not None or
                                                       self.__write_folder_resume_intent(file.file_id, durable)):
                                dispatch.folder_resume_intent = durable
                        self.__record_queue_readiness_trace(file.file_id, "queue_dispatch_boundary", {
                            "schema": "queue_readiness.v1",
                            "phase": "dispatch_boundary",
                            "origin": (
                                "auto_queue"
                                if getattr(command, "origin", "manual") == "auto_queue"
                                else "manual"
                            ),
                            "dispatch_attempted": True,
                            "dispatch_mode": "async" if self.__uses_async_lftp_owner() else "sync",
                            "operation_sequence_present": type(operation_sequence) is int,
                            "explicit_stop": stopped_marked,
                            "collision_observation": collision_observation,
                            "collision_unresolved": collision_observed,
                            "collision_terminalizable": collision_terminalizable,
                            "exclusions_present": exclusions_present,
                        })
                        def queue_lftp(
                                file_name: str = relative_path,
                                is_dir: bool = file.is_dir,
                                remote_base_dir_path: Optional[str] = path_pair.remote_path if path_pair else None,
                                local_base_dir_path: Optional[str] = local_base_dir_path,
                                queue_kwargs: dict[str, object] = queue_kwargs,
                                staged_leaves: tuple[QueueStagingLeaf, ...] = staged_leaves,
                                staged_final_path: Optional[str] = path_pair.local_path if path_pair else None,
                                staged_remote_root: Optional[SystemFile] = staged_remote_root,
                                staged_refresh_generation: Optional[int] = staged_refresh_generation,
                                queue_deadline: Optional[float] = command.queue_deadline_monotonic,
                                file_id: str = file.file_id,
                                pending: PendingQueueDispatch = dispatch,
                                diagnostic_recorder: Optional[Callable[[str, dict[str, object]], None]] =
                                    queue_diagnostic_recorder,
                        ) -> object:
                            if staged_leaves:
                                if queue_deadline is not None and time.monotonic() >= queue_deadline:
                                    authority = _QueueStagingAuthority.EXPIRED
                                elif local_base_dir_path is not None and staged_final_path is not None and \
                                        self.__queue_staging_plan_has_custody(
                                            local_base_dir_path, staged_final_path, file_name, staged_leaves,
                                        ):
                                    authority = self.__queue_staging_dispatch_current(
                                        file_id, pending, staged_remote_root,
                                        staged_refresh_generation, staged_leaves, queue_deadline,
                                    )
                                else:
                                    authority = _QueueStagingAuthority.CHANGED
                                if authority is not _QueueStagingAuthority.CURRENT:
                                    return _LftpQueueResult(False, False, refusal=(
                                        "staging custody or controller authority changed; retry Queue"
                                        if authority is _QueueStagingAuthority.CHANGED else "Controller is busy"
                                    ), staging_authority=authority)
                            diagnostic_kwargs = {
                                "diagnostic_recorder": diagnostic_recorder,
                            } if diagnostic_recorder is not None else {}
                            return self.__lftp.queue(
                                file_name,
                                is_dir,
                                remote_base_dir_path=remote_base_dir_path,
                                local_base_dir_path=local_base_dir_path,
                                **queue_kwargs,
                                **diagnostic_kwargs,
                            )
                        if self.__uses_async_lftp_owner():
                            if not self.__submit_lftp_operation(
                                    "queue", queue_lftp, file.file_id, operation_sequence,
                                    pending_dispatch=dispatch,
                                    download_start_lifecycle_before=lifecycle_before_queue,
                                    diagnostic_recorder=queue_diagnostic_recorder,
                                    diagnostic_admission_attempted=queue_diagnostic_enabled):
                                pending_queue_dispatches.pop(file.file_id, None)
                                if dispatch.folder_resume_intent is not None and dispatch.guarded_staging is None:
                                    self.__write_folder_resume_intent(file.file_id, None)
                                self.__retire_deferred_queue_intent(file.file_id, "backend_shutting_down")
                                _record_fractional_queue_trace(self, file.file_id, "queue_dispatch", lambda: {
                                    "schema": "fractional_mtime_redownload.queue_dispatch.v2",
                                    "dispatch_mode": "async_future",
                                    "outcome": "backend_rejection",
                                    "future_outcome": "backend_rejection",
                                    "status_acknowledgement": "not_applicable",
                                    "exclusions_present": exclusions_present,
                                    "result": "rejected",
                                    "reason": "backend_shutting_down",
                                }, flow_id=_fractional_queue_flow_id(self,
                                    file.file_id, operation_sequence,
                                ))
                                self.__record_transfer_stop_breadcrumb(
                                    file.file_id,
                                    source="queue",
                                    marker_before=stopped_marked,
                                    marker_after=stopped_marked,
                                    backend_outcome="rejected",
                                    marker_observed=stopped_marked,
                                    operation_sequence=operation_sequence,
                                    rejection_reason="executor_unavailable",
                                    message="transfer_stop_queue_backend_outcome",
                                )
                                _notify_failure(command, "Transfer backend is shutting down", 503, file)
                                continue
                            _record_fractional_queue_trace(self, file.file_id, "queue_dispatch", lambda: {
                                "schema": "fractional_mtime_redownload.queue_dispatch.v2",
                                "dispatch_mode": "async_future",
                                "future_outcome": "pending",
                                "status_acknowledgement": "pending",
                                "exclusions_present": exclusions_present,
                                "result": "submitted",
                            }, flow_id=_fractional_queue_flow_id(self,
                                file.file_id, operation_sequence,
                            ))
                            self.__record_transfer_stop_breadcrumb(
                                file.file_id,
                                source="queue",
                                marker_before=stopped_marked,
                                marker_after=stopped_marked,
                                backend_outcome="pending",
                                marker_observed=stopped_marked,
                                operation_sequence=operation_sequence,
                                rejection_reason="none",
                                message="transfer_stop_queue_backend_outcome",
                            )
                        else:
                            if queue_lftp() is False:
                                sync_backend_rejected = True
                                raise LftpError("Transfer backend rejected queue request")
                            _record_fractional_queue_trace(self, file.file_id, "queue_dispatch", lambda: {
                                "schema": "fractional_mtime_redownload.queue_dispatch.v2",
                                "dispatch_mode": "sync_backend",
                                "future_outcome": "not_applicable",
                                "status_acknowledgement": "pending",
                                "exclusions_present": exclusions_present,
                                "result": "submitted",
                            }, flow_id=_fractional_queue_flow_id(self,
                                file.file_id, operation_sequence,
                            ))
                        if dispatch.guarded_child is not None or dispatch.guarded_staging is not None:
                            self.__retire_deferred_queue_intent(file.file_id, "queue_dispatched")
                            continue
                        stopped_queue_lifecycle_ids.discard(file.file_id)
                        if (resume := folder_resume_progress) is not None:
                            self.__startup_recovery_owners[file.file_id] = (file.full_path, file.path_pair_id)
                            glob_exclusions, exact_exclusions = partition_transfer_exclusions(exclude_patterns)
                            if not glob_exclusions:
                                excluded = {entry.relative_path for entry in exact_exclusions}
                                self.__model_builder.set_startup_folder_progress(
                                    file.file_id, resume.source, resume.fingerprint,
                                    sum(size for path, size in resume.stage_bytes.items() if path not in excluded),
                                )
                        self.__publish_accepted_queue(
                            file, command, operation_sequence, stopped_marked, is_new_transfer_lifecycle,
                        )
                        self.__retire_deferred_queue_intent(file.file_id, "queue_dispatched")
                        self.__record_queue_readiness_trace(file.file_id, "queue_final_decision", {
                            "schema": "queue_readiness.v1",
                            "phase": "final_decision",
                            "origin": "auto_queue" if getattr(command, "origin", "manual") == "auto_queue" else "manual",
                            "outcome": "dispatched",
                            "reason": "preflight_clear",
                            "dispatch_attempted": True,
                        })
                        self.__record_command_breadcrumb(
                            command=command,
                            message="command_dispatched",
                            details={
                                "command": "QUEUE",
                                "mode": "lftp_queue",
                                "stopped_marked": stopped_marked,
                            },
                            file=file,
                        )
                    except (LftpError, RcloneTransferError) as e:
                        self.__retire_deferred_queue_intent(file.file_id, "backend_error")
                        if dispatch is not None and pending_queue_dispatches.get(file.file_id) is dispatch:
                            pending_queue_dispatches.pop(file.file_id, None)
                            if sync_backend_rejected and dispatch.folder_resume_intent is not None:
                                self.__write_folder_resume_intent(file.file_id, None)
                            self.__restore_failed_queue_lifecycle(file.file_id, lifecycle_before_queue)
                        _record_fractional_queue_trace(self, file.file_id, "queue_dispatch", lambda: {
                            "schema": "fractional_mtime_redownload.queue_dispatch.v2",
                            "dispatch_mode": "async_future" if self.__uses_async_lftp_owner() else "sync_backend",
                            "outcome": (
                                "backend_rejection" if sync_backend_rejected else "exception"
                            ),
                            "future_outcome": "backend_rejection" if sync_backend_rejected else "error",
                            "status_acknowledgement": "not_applicable",
                            "exclusions_present": exclusions_present,
                            "result": "rejected",
                            "reason": "backend_rejected" if sync_backend_rejected else "backend_error",
                        }, flow_id=_fractional_queue_flow_id(self,
                            file.file_id, operation_sequence,
                        ))
                        _notify_failure(command, "Transfer backend error: {}".format(str(e)), 500, file)
                        continue

            elif command.action == Controller.Command.Action.STOP:
                deferred_stop_intent = self.__deferred_queue_intents_map().get(file.file_id)
                existing_stop = next((operation.stop for operation in getattr(self, "_Controller__lftp_operations", [])
                                      if operation.file_id == file.file_id and getattr(operation, "stop", None) is not None
                                      and operation.stop.callbacks is not None
                                      and self.__lftp_operation_is_current(operation)), None)
                if existing_stop is None and deferred_stop_intent is not None:
                    local_stop = deferred_stop_intent.stop_settlement
                    if local_stop is not None and local_stop.callbacks is not None:
                        existing_stop = local_stop
                accepted_callbacks, rejected = StopSettlement.admit_callbacks(command.callbacks, existing_stop)
                self.__notify_stop_callbacks(rejected, False, "Stop is already pending; retry later", 503)
                if existing_stop is not None:
                    continue
                if command.callbacks and not accepted_callbacks:
                    continue
                command.callbacks = accepted_callbacks
                pending_stop = file.file_id in pending_queue_dispatches
                retry_stopped = self.__is_explicitly_stopped(file.full_path, file.path_pair_id)
                pending_completion_recovery = self.__has_pending_completion_transaction(file.file_id)
                if deferred_stop_intent is not None:
                    pending_stop = True
                if not pending_stop and not pending_completion_recovery and not retry_stopped and file.state not in (
                    ModelFile.State.DOWNLOADING,
                    ModelFile.State.QUEUED,
                ):
                    _notify_failure(
                        command,
                        "File '{}' is not Queued or Downloading".format(command.filename),
                        409,
                        file
                    )
                    continue
                if deferred_stop_intent is not None and file.file_id not in pending_queue_dispatches:
                    marker_before_stop = file.file_id in self.__persist.stopped_file_names
                    if not self.__cancel_folder_resume_for(file, stopped=True):
                        _notify_failure(command, "Folder restart intent could not be revoked", 503, file)
                        continue
                    self.__persist.stopped_file_names.add(file.file_id)
                    stopped_queue_lifecycle_ids.add(file.file_id)
                    self.__suppress_download_start_lifecycle(file.file_id)
                    deferred_stop_intent.stop_requested = True
                    if deferred_stop_intent.stop_restore is not None and deferred_stop_intent.stop_restore.done():
                        # A new explicit Stop can retry a failed exact restore.
                        deferred_stop_intent.stop_restore = None
                        deferred_stop_intent.stop_restore_retry_at = 0.0
                    deferred_stop_intent.stop_settlement = StopSettlement(
                        list(command.callbacks) or None, marker_before=marker_before_stop,
                        deadline=time.monotonic() + 5.0,
                        refresh_generation=getattr(self, "_Controller__path_pair_refresh_generation", None),
                        lifecycle_epoch=getattr(self, "_Controller__transfer_lifecycle_epochs", {}).get(file.file_id, 0),
                    )
                    cancelled_deferred_intent = self.__retire_deferred_queue_intent(
                        file.file_id, "stopped",
                    )
                    if not cancelled_deferred_intent and deferred_stop_intent.stop_restore is None:
                        deferred_stop_intent.stop_settlement.take_callbacks()
                        _notify_failure(
                            command,
                            "Queue stop is waiting for collision cleanup",
                            409,
                            file,
                        )
                        continue
                    self.__record_command_breadcrumb(
                        command=command,
                        message="command_dispatched",
                        details={
                            "command": "STOP",
                            "mode": "deferred_queue_cancel",
                        },
                        file=file,
                    )
                    if cancelled_deferred_intent:
                        self.__finish_deferred_stop(deferred_stop_intent, command, file)
                    continue
                if pending_completion_recovery and \
                        self.__has_pending_delete_local_command(file.file_id):
                    _notify_failure(
                        command,
                        "Local deletion is still pending; Stop was rejected",
                        409,
                        file,
                    )
                    continue
                census = getattr(self, "_Controller__private_status_census_snapshot", None)
                no_lftp_proven = (not pending_stop and isinstance(census, tuple) and len(census) == 5 and
                                  census[0] == () and census[1] is True and census[2] is True and
                                  census[3] == getattr(self, "_Controller__progress_publication_epoch", 0) and
                                  getattr(self, "_Controller__lftp_idle_status_authoritative", False) is True)
                if pending_completion_recovery and no_lftp_proven:
                    marker_before_stop = file.file_id in self.__persist.stopped_file_names
                    if not self.__cancel_folder_resume_for(file, stopped=True):
                        _notify_failure(command, "Folder restart intent could not be revoked", 503, file)
                        continue
                    self.__persist.stopped_file_names.add(file.file_id)
                    pending_queue_dispatches.pop(file.file_id, None)
                    stopped_queue_lifecycle_ids.add(file.file_id)
                    self.__suppress_download_start_lifecycle(file.file_id)
                    self.__consume_pending_completion_transaction(file.file_id)
                    self.__advance_transfer_lifecycle(file.file_id)
                    self.__next_lftp_status_poll_at = None
                    self.__lftp_idle_status_authoritative = False
                    self.__record_transfer_stop_breadcrumb(
                        file.file_id,
                        source="stop",
                        marker_before=marker_before_stop,
                        marker_after=True,
                        backend_outcome="success",
                        marker_observed=True,
                        rejection_reason="none",
                        message="transfer_stop_pending_completion",
                    )
                    self.__finish_immediate_stop(command, file, "pending_completion_cancel")
                    continue
                active_scan_stop_ready = file.file_id in getattr(
                    self, "_Controller__active_scan_ready_file_ids", set()
                )
                if not pending_stop and not pending_completion_recovery and not retry_stopped and not file.is_stoppable and not active_scan_stop_ready:
                    _notify_failure(
                        command,
                        "File '{}' could not be stopped".format(command.filename),
                        409,
                        file
                    )
                    continue
                defer_stop_callback = False
                try:
                    path_pair = self.__get_path_pair(file.path_pair_id)
                    remote_path = None
                    local_path = None
                    local_base_dir_path = self.__get_staging_path(file.path_pair_id if path_pair else None)
                    if path_pair is not None:
                        assert file.path_pair_id is not None
                        relative_path = self.__canonical_relative_transfer_path(file)
                        remote_path = "/".join([path_pair.remote_path.rstrip("/"), relative_path])
                        local_root = self.__path_pair_staging_paths.get(file.path_pair_id, path_pair.local_path)
                        # PGET records its active target as ``<file>.lftp``.
                        # Filter nested jobs by their containing staging
                        # directory; the exact remote path and canonical
                        # status identity still select the requested file.
                        local_path = local_root if "/" not in relative_path else os.path.join(
                            local_root, *relative_path.split("/")[:-1],
                        )
                    stopped_marked = file.file_id in self.__persist.stopped_file_names
                    lifecycle_before_stop = self.__download_start_lifecycle_snapshot(file.file_id)
                    self.__log_stop_resume_trace(
                        "stop",
                        file.file_id,
                        file.name,
                        file.path_pair_id,
                        file.is_dir,
                        getattr(file.state, "name", file.state),
                        path_pair.remote_path if path_pair else None,
                        local_base_dir_path,
                        stopped_marked
                    )
                    previous_pending_dispatch = pending_queue_dispatches.get(file.file_id)
                    stopped_folder = self.__folder_resume_for(file)
                    if not self.__cancel_folder_resume_for(file, stopped=True):
                        _notify_failure(command, "Folder restart intent could not be revoked", 503, file)
                        continue
                    self.__persist.stopped_file_names.add(file.file_id)
                    pending_queue_dispatches.pop(file.file_id, None)
                    stopped_queue_lifecycle_ids.add(file.file_id)
                    self.__suppress_download_start_lifecycle(file.file_id)
                    operation_sequence = self.__next_lftp_operation_sequence(file.file_id)
                    stop_poll_correlation = None
                    try:
                        from lftp.lftp import _lftp_private_status_frame_capture_enabled
                        if isinstance(self.__lftp, Lftp) and _lftp_private_status_frame_capture_enabled(
                                "lftp-poll:" + "0" * 16,
                                getattr(self.__lftp, "_Lftp__breadcrumb_trace", None)):
                            stop_poll_correlation = "lftp-poll:" + secrets.token_hex(8)
                    except Exception:
                        pass
                    def kill_lftp(
                            file_name: str = file.full_path,
                            path_pair_id: Optional[str] = file.path_pair_id,
                            remote_path: Optional[str] = remote_path,
                            local_path: Optional[str] = local_path,
                            poll_correlation: Optional[str] = stop_poll_correlation,
                    ) -> object:
                        trace_kwargs = {"trace_poll_correlation": poll_correlation} if poll_correlation else {}
                        return self.__lftp.kill(
                            file_name,
                            path_pair_id=path_pair_id,
                            remote_path=remote_path,
                            local_path=local_path,
                            **trace_kwargs,
                        )

                    def rollback_stop(backend_outcome: str, reason: str) -> None:
                        if not stopped_marked:
                            self.__persist.stopped_file_names.discard(file.file_id)
                        if stopped_folder is not None:
                            self.__write_folder_resume_intent(*stopped_folder)
                        if previous_pending_dispatch is not None:
                            pending_queue_dispatches[file.file_id] = previous_pending_dispatch
                        self.__restore_failed_stop_lifecycle(file.file_id, lifecycle_before_stop)
                        marker_after = file.file_id in self.__persist.stopped_file_names
                        self.__record_transfer_stop_breadcrumb(
                            file.file_id,
                            source="rollback",
                            marker_before=True,
                            marker_after=marker_after,
                            backend_outcome=backend_outcome,
                            marker_observed=marker_after,
                            operation_sequence=operation_sequence,
                            rejection_reason=reason,
                            message="transfer_stop_marker_rollback",
                            stop_poll_correlation=stop_poll_correlation,
                        )

                    if self.__uses_async_lftp_owner():
                        if not self.__submit_lftp_operation(
                                "stop", kill_lftp, file.file_id, operation_sequence,
                                previous_pending_dispatch,
                                lifecycle_before_stop, stop_poll_correlation=stop_poll_correlation,
                                stop=StopSettlement(
                                    list(command.callbacks) or None, remote_path=remote_path,
                                    pair_id=file.path_pair_id, is_dir=file.is_dir,
                                    pending_completion=pending_completion_recovery,
                                    marker_before=stopped_marked, folder_resume=stopped_folder,
                                )):
                            rollback_stop("rejected", "executor_unavailable")
                            _notify_failure(command, "Transfer backend is shutting down", 503, file)
                            continue
                        defer_stop_callback = True
                        self.__record_transfer_stop_breadcrumb(
                            file.file_id,
                            source="stop",
                            marker_before=stopped_marked,
                            marker_after=True,
                            backend_outcome="pending",
                            marker_observed=True,
                            operation_sequence=operation_sequence,
                            rejection_reason="none",
                            message="transfer_stop_marker_transition",
                            stop_poll_correlation=stop_poll_correlation,
                        )
                    else:
                        try:
                            killed = kill_lftp()
                        except (LftpError, LftpJobStatusParserError, RcloneTransferError):
                            rollback_stop("error", "backend_error")
                            raise
                        if not killed:
                            rollback_stop("rejected", "backend_rejected")
                            _notify_failure(
                                command,
                                "File '{}' could not be stopped".format(command.filename),
                                409,
                                file
                            )
                            continue
                        self.__record_transfer_stop_breadcrumb(
                            file.file_id,
                            source="stop",
                            marker_before=stopped_marked,
                            marker_after=True,
                            backend_outcome="success",
                            marker_observed=True,
                            operation_sequence=operation_sequence,
                            rejection_reason="none",
                            message="transfer_stop_marker_transition",
                            stop_poll_correlation=stop_poll_correlation,
                        )
                    # Force the next model refresh to observe the post-stop lftp state
                    # instead of reusing the pre-stop running snapshot for one more cycle.
                    self.__advance_transfer_lifecycle(file.file_id, explicit_stop=True)
                    self.__next_lftp_status_poll_at = None
                    self.__lftp_idle_status_authoritative = False
                    self.__record_command_breadcrumb(
                        command=command,
                        message="command_dispatched",
                        details={
                            "command": "STOP",
                            "mode": "lftp_kill",
                        },
                        file=file,
                    )
                except (LftpError, LftpJobStatusParserError, RcloneTransferError) as e:
                    _notify_failure(command, "Transfer backend error: {}".format(str(e)), 500, file)
                    continue
                if defer_stop_callback:
                    self.__validate_process.clear(file.file_id)
                else:
                    self.__finish_immediate_stop(command, file)
                continue

            elif command.action == Controller.Command.Action.EXTRACT:
                self.__temp_diag(
                    "extract_command_evaluating",
                    file_id=file.file_id,
                    file_name=file.name,
                    state=getattr(file.state, "name", file.state),
                    local_size=file.local_size,
                    remote_size=file.remote_size,
                )
                # Note: We don't check the is_extractable flag because it's just a guess
                should_trace_target = self.__target_archive_trace_selector_matches_file(file.file_id, file.name)
                if file.state not in (
                        ModelFile.State.DEFAULT,
                        ModelFile.State.DOWNLOADED,
                        ModelFile.State.EXTRACTED
                ):
                    self.__temp_diag(
                        "extract_command_blocked",
                        file_id=file.file_id,
                        file_name=file.name,
                        state=getattr(file.state, "name", file.state),
                        reason="state_not_allowed",
                    )
                    if should_trace_target:
                        self.__trace_target_archive_event("extract_command_blocked", {
                            "file": self.__summarize_target_archive_file(file),
                            "reason": "state_not_allowed",
                        })
                    _notify_failure(
                        command,
                        "File '{}' in state {} cannot be extracted".format(
                            command.filename, str(file.state)
                        ),
                        409,
                        file
                    )
                    continue
                elif file.local_size is None:
                    self.__temp_diag(
                        "extract_command_blocked",
                        file_id=file.file_id,
                        file_name=file.name,
                        state=getattr(file.state, "name", file.state),
                        reason="missing_local_file",
                    )
                    if should_trace_target:
                        self.__trace_target_archive_event("extract_command_blocked", {
                            "file": self.__summarize_target_archive_file(file),
                            "reason": "missing_local_file",
                        })
                    _notify_failure(command, "File '{}' does not exist locally".format(command.filename), 404, file)
                    continue
                else:
                    self.__temp_diag(
                        "extract_command_queued",
                        file_id=file.file_id,
                        file_name=file.name,
                        state=getattr(file.state, "name", file.state),
                    )
                    if should_trace_target:
                        self.__trace_target_archive_event("extract_command_queued", {
                            "file": self.__summarize_target_archive_file(file),
                        })
                    try:
                        extract_request = self.__build_extract_request(file)
                        if extract_request is None:
                            _notify_failure(
                                command,
                                "Path pair '{}' is unavailable for extraction".format(file.path_pair_id),
                                404,
                                file
                            )
                            continue
                        self.__ensure_extract_worker_started()
                        self._record_worker_dispatch("extract", file.file_id)
                        self.__extract_process.extract(extract_request, flow_id=command.flow_id)
                    except Exception:
                        self._record_worker_terminal_ids({file.file_id}, set())
                        self.logger.warning(
                            "Extract worker dispatch failed for %s",
                            file.file_id,
                            exc_info=True
                        )
                        _notify_failure(
                            command,
                            "Extract worker unavailable",
                            500,
                            file
                        )
                        continue
                    self.__temp_diag(
                        "extract_command_dispatched",
                        file_id=file.file_id,
                        file_name=file.name,
                        state=getattr(file.state, "name", file.state),
                    )
                    self.__record_command_breadcrumb(
                        command=command,
                        message="command_dispatched",
                        details={
                            "command": "EXTRACT",
                            "mode": "extract_process_queue",
                        },
                        file=file,
                    )

            elif command.action == Controller.Command.Action.VALIDATE:
                if file.state not in (
                    ModelFile.State.DOWNLOADED,
                    ModelFile.State.EXTRACTED,
                    ModelFile.State.VALIDATED,
                    ModelFile.State.CORRUPT
                ):
                    _notify_failure(
                        command,
                        "File '{}' in state {} cannot be validated".format(
                            command.filename, str(file.state)
                        ),
                        409,
                        file
                    )
                    continue
                elif file.local_size is None:
                    _notify_failure(command, "File '{}' does not exist locally".format(command.filename), 404, file)
                    continue
                elif file.remote_size is None:
                    _notify_failure(command, "File '{}' does not exist remotely".format(command.filename), 404, file)
                    continue
                else:
                    try:
                        self.__ensure_validate_worker_started()
                        self._record_worker_dispatch("validate", file.file_id)
                        self.__validate_process.validate(file)
                    except Exception:
                        self._record_worker_terminal_ids(set(), {file.file_id})
                        self.logger.warning(
                            "Validate worker dispatch failed for %s",
                            file.file_id,
                            exc_info=True
                        )
                        _notify_failure(
                            command,
                            "Validate worker unavailable",
                            500,
                            file
                        )
                        continue
                    self.__record_command_breadcrumb(
                        command=command,
                        message="command_dispatched",
                        details={
                            "command": "VALIDATE",
                            "mode": "validate_process_queue",
                        },
                        file=file,
                    )

            elif command.action == Controller.Command.Action.DELETE_LOCAL:
                if self.__local_delete_overlaps_transfer(file):
                    _notify_failure(
                        command,
                        "Transfer is still pending or active; Delete Local was rejected",
                        409,
                        file,
                    )
                    continue
                pending_completion_recovery = self.__has_pending_completion_transaction(file.file_id)
                if not pending_completion_recovery and file.state not in (
                    ModelFile.State.DEFAULT,
                    ModelFile.State.DOWNLOADED,
                    ModelFile.State.EXTRACTED,
                    ModelFile.State.MOVE_FAILED,
                ):
                    _notify_failure(
                        command,
                        "Local file '{}' cannot be deleted in state {}".format(
                            command.filename, str(file.state)
                        ),
                        409,
                        file
                    )
                    continue
                # A collision worker may temporarily own the selected staging
                # path under a claimed name. Restore only this selected scope
                # before resolving exact physical delete targets.
                try:
                    if self._has_active_collision_comparison(file.full_path, file.path_pair_id) and \
                            not self.__cancel_and_settle_collision_claim_for_refresh():
                        _notify_failure(command, "Local file is still being compared; Delete Local was rejected", 409, file)
                        continue
                    primary_target, additional_targets, physical_target_count = \
                        self.__plan_delete_local_targets(file)
                except (LftpError, OSError) as error:
                    _notify_failure(command, str(error), 409, file)
                    continue

                if file.is_dir:
                    artifact_paths, artifact_root = (), None
                else:
                    try:
                        artifact_paths, artifact_root = self.__delete_local_artifact_plan(file)
                    except LftpError as error:
                        _notify_failure(command, str(error), 409, file)
                        continue
                    planned_physical_paths = {
                        os.path.normcase(os.path.realpath(os.path.join(root, name)))
                        for root, name, _recursive in (
                            (primary_target[0], primary_target[1], False),
                            *additional_targets,
                        )
                    } if physical_target_count else set()
                    artifact_paths = tuple(
                        artifact for artifact in artifact_paths
                        if os.path.normcase(os.path.realpath(artifact)) not in planned_physical_paths
                    )

                # Filesystem presence is authoritative for the destructive
                # choice. A stale local_size=None must not turn a restored
                # physical target into a metadata-only repair.
                delete_primary = physical_target_count > 0 or file.local_size is not None
                if file.local_size is None and physical_target_count == 0:
                    if file.state != ModelFile.State.MOVE_FAILED and not artifact_paths:
                        _notify_failure(command, "File '{}' does not exist locally".format(command.filename), 404, file)
                        continue
                    if file.state == ModelFile.State.MOVE_FAILED:
                        repair_blocker = self.__absent_move_failure_repair_blocker(file)
                        if repair_blocker is not None:
                            _notify_failure(command, repair_blocker, 409, file)
                            continue
                        if not artifact_paths:
                            failure = self.__revoke_absent_move_resume(file)
                            if failure is not None:
                                _notify_failure(command, *failure, file)
                                continue
                            self.__persist.stopped_file_names.add(file.file_id)
                            self.__validate_process.clear(file.file_id)
                            self.__complete_delete_local_lifecycle(file.file_id, file.path_pair_id, file.name)
                            for callback in command.callbacks:
                                callback.on_success()
                            self.__record_command_breadcrumb(
                                command=command,
                                message="command_finished",
                                details={
                                    "command": "DELETE_LOCAL",
                                    "mode": "failed_move_metadata_repair",
                                    "lifecycle_phase": "dispatch",
                                    "completion": "completed",
                                    "invalidated_ancestor_count": 0,
                                },
                                file=file,
                            )
                            continue
                if len(self.__active_command_processes) >= Controller._MAX_CONCURRENT_COMMAND_PROCESSES:
                    self.__defer_delete_command(command, deferred_commands)
                    self.logger.debug(
                        "Deferring %s for '%s': %d active processes at cap",
                        command.action,
                        command.filename,
                        len(self.__active_command_processes)
                    )
                    continue
                # Deletion changes the transfer lifecycle as soon as it
                # is admitted. A later auto-delete in this same drain cannot
                # retain authority captured before local deletion.
                if not self.__cancel_folder_resume_for(file):
                    _notify_failure(command, "Folder restart intent could not be revoked", 503, file)
                    continue
                self.__advance_transfer_lifecycle(file.file_id)
                delete_wrapper = self.__queue_delete_local_process(
                    file,
                    lambda path_pair_id=file.path_pair_id: (
                        force_scan_with_caller(self.__local_scan_process, caller="delete_local")
                        if path_pair_id is None
                        else force_scan_with_caller(self.__local_scan_process, path_pair_id, caller="delete_local")
                    ),
                    command=command,
                    artifact_paths=artifact_paths,
                    artifact_root=artifact_root,
                    delete_primary=delete_primary,
                    additional_targets=additional_targets,
                    primary_target=primary_target,
                )
                self.__persist.stopped_file_names.add(file.file_id)
                self.__validate_process.clear(file.file_id)
                dispatch_details: dict[str, object] = {
                    "command": "DELETE_LOCAL",
                    "mode": "delete_local_process",
                    "await_completion": True,
                }
                if delete_wrapper.delete_local_planned_location_count is not None:
                    dispatch_details.update({
                        "delete_local_planned_location_count": delete_wrapper.delete_local_planned_location_count,
                        "delete_local_removed_location_count": None,
                        "delete_local_result_known": False,
                        "delete_local_partial_failure": None,
                    })
                self.__record_command_breadcrumb(
                    command=command,
                    message="command_dispatched",
                    details=dispatch_details,
                    file=file,
                )

            elif command.action == Controller.Command.Action.RETRY_MOVE:
                def fail_retry(failure: RetryMoveFailure) -> None:
                    _notify_failure(command, failure.message, failure.status, file,
                                    retry_move_reason=failure.reason, retry_move_authority=failure.authority)

                if not retry_moves.run(command, file, deferred_commands, fail_retry):
                    continue

            elif command.action == Controller.Command.Action.DELETE_REMOTE:
                if getattr(command, "origin", "manual") == "auto_queue" and (
                        getattr(command, "lifecycle_token", None) != self.remote_delete_lifecycle_token(file)
                        or not self.is_remote_delete_eligible(file)
                ):
                    _notify_failure(
                        command,
                        "Auto-queue remote delete no longer has current lifecycle authority",
                        409,
                        file,
                    )
                    continue
                if file.state not in (
                    ModelFile.State.DEFAULT,
                    ModelFile.State.DOWNLOADED,
                    ModelFile.State.EXTRACTED,
                    ModelFile.State.DELETED
                ):
                    _notify_failure(
                        command,
                        "Remote file '{}' cannot be deleted in state {}".format(
                            command.filename, str(file.state)
                        ),
                        409,
                        file
                    )
                    continue
                elif file.remote_size is None:
                    _notify_failure(command, "File '{}' does not exist remotely".format(command.filename), 404, file)
                    continue
                else:
                    if len(self.__active_command_processes) >= Controller._MAX_CONCURRENT_COMMAND_PROCESSES:
                        self.__defer_delete_command(command, deferred_commands)
                        self.logger.debug(
                            "Deferring %s for '%s': %d active processes at cap",
                            command.action,
                            command.filename,
                            len(self.__active_command_processes)
                        )
                        continue
                    # This consumes an auto-queue token that passed the
                    # check above, invalidating subsequent stale commands
                    # while remote deletion is active.
                    if not self.__cancel_folder_resume_for(file):
                        _notify_failure(command, "Folder restart intent could not be revoked", 503, file)
                        continue
                    self.__advance_transfer_lifecycle(file.file_id)
                    config = self.__context.config
                    process = DeleteRemoteProcess(
                        remote_address=Controller.__runtime_str_or_default(
                            config.lftp.remote_address, ""
                        ),
                        remote_username=Controller.__runtime_str_or_default(
                            config.lftp.remote_username, ""
                        ),
                        remote_password=self.__ssh_password,
                        remote_port=Controller.__runtime_int_or_default(config.lftp.remote_port, 22),
                        remote_path=path_pair.remote_path if (path_pair := self.__get_path_pair(file.path_pair_id))
                        else self.__legacy_remote_path,
                        file_name=self.__canonical_relative_transfer_path(file)
                    )
                    process.set_mp_log_queue(self.__mp_logger.queue, self.__mp_logger.log_level)
                    post_callback = self.__remote_scan_process.force_scan
                    command_wrapper = Controller.CommandProcessWrapper(
                        command=command,
                        file_id=file.file_id,
                        file_name=file.name,
                        process=process,
                        post_callback=post_callback,
                        await_completion=False,
                        event_file=file.detached_snapshot(),
                    )
                    with self.__command_state_lock():
                        self.__active_command_processes.append(command_wrapper)
                    command_wrapper.process.start()
                    self.__validate_process.clear(file.file_id)
                    self.__record_command_breadcrumb(
                        command=command,
                        message="command_dispatched",
                        details={
                            "command": "DELETE_REMOTE",
                            "mode": "delete_remote_process",
                            "await_completion": False,
                        },
                        file=file,
                    )

            # If we get here, it was a success
            if command.action == Controller.Command.Action.QUEUE:
                self.__validate_process.clear(file.file_id)
            if not self.__is_delete_command_action(command.action):
                for callback_index, callback in enumerate(command.callbacks):
                    self.__record_queue_callback_trace(command, callback_index, "success")
                    callback.on_success()
                self.__record_command_breadcrumb(
                    command=command,
                    message="command_finished",
                    details={
                        "command": getattr(command.action, "name", str(command.action)),
                        "lifecycle_phase": "dispatch",
                        "completion": "accepted",
                        },
                        file=file,
                    )

        self.__requeue_deferred_commands(deferred_commands)

    def __log_memory_usage(self):
        with self.__model_lock:
            model_file_count = self.__model.file_count

        self.__memory_monitor.log_if_due(
            model_file_count=model_file_count,
            downloaded_file_count=len(self.__persist.downloaded_file_names),
            extracted_file_count=len(self.__persist.extracted_file_names),
            stopped_file_count=len(self.__persist.stopped_file_names),
            active_download_count=len(self.__active_downloading_file_names),
            active_extract_count=len(self.__active_extracting_file_names),
            active_command_count=len(self.__active_command_processes)
        )
        # This is deliberately independent of the legacy memory log interval.
        # The collector's own bounded interval keeps procfs reads cheap and any
        # diagnostic failure is isolated from the controller loop.
        try:
            self.__context.performance_diagnostics.sample_if_due(self.__performance_diagnostics_gauges)
        except Exception:
            pass

    def __performance_diagnostics_gauges(self) -> dict[str, int]:
        """Read existing ownership counts only when a diagnostics sample is due."""
        with self.__model_lock:
            model_root_count = self.__model.file_count
            model_listener_count = self.__model.listener_count
            model_tree_file_count = self.__model.tree_file_count
        return {
            "model_root_count": model_root_count,
            "model_tree_file_count": model_tree_file_count,
            "model_listener_count": model_listener_count,
            "path_pair_count": len(self.__path_pairs_by_id),
            "active_download_count": len(self.__active_downloading_file_names),
            "active_extract_count": len(self.__active_extracting_file_names),
            "active_command_count": len(self.__active_command_processes),
        }

    def __retry_move_authority_details(
            self, file: ModelFile, evidence: RetryMoveCollisionEvidence, renewal: Optional[RetryMoveCensus],
    ) -> dict[str, object]:
        """Explain a refused renewal without exposing file or pair identifiers."""
        file_id, pair_id = file.file_id, file.path_pair_id
        prefix = file.full_path + "/"

        def summarize(ids: set[str]) -> dict[str, int | bool]:
            same_pair = subtree = 0
            for candidate in ids:
                if not self.__file_id_targets_path_pair(candidate, pair_id):
                    continue
                same_pair += 1
                path = json.loads(candidate)[1]
                if isinstance(path, str) and path.startswith(prefix):
                    subtree += 1
            return {"total": len(ids), "same_pair": same_pair, "below_target": subtree, "exact": file_id in ids}

        pending_completion = {
            ModelFile.build_file_id(name, pair) for name, pair, _ in self.__pending_completion_file_names
        }
        with self.__move_attempt_lock:
            move_reservations = set(self.__move_attempt_reservations)
            deferred_moves = set(self.__deferred_move_file_ids)
            pending_auto_purge = set(self.__pending_auto_purge_file_ids)
        pair_busy = self.__path_pair_busy_file_ids_locked(
            pair_id, file_id, pending_completion_scope=file.full_path if pair_id is not None else None,
        )
        statuses = evidence.statuses
        cached_active = {
            status.file_id for status in statuses or []
            if status.state in (LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING)
        }
        status_witness = getattr(self, "_Controller__status_diagnostic_snapshot", None)
        return {
            "active_owners": summarize(evidence.active_file_ids),
            "cached_active": summarize(cached_active),
            "pair_busy": summarize(pair_busy),
            "pair_busy_outside_completion_registries": summarize(pair_busy - pending_completion - deferred_moves),
            "pending_completion": summarize(pending_completion),
            "deferred_move": summarize(deferred_moves),
            "reserved_move": summarize(move_reservations),
            "pending_auto_purge": summarize(pending_auto_purge),
            "pending_extract": summarize(set(self.__pending_extract_file_ids)),
            "pending_validation": summarize(set(self.__pending_validation_file_ids)),
            "non_status_lftp_operation": any(operation.action != "status" for operation in self.__lftp_operations),
            "poll_requested": renewal is not None,
            "poll_inflight": evidence.poll_pending,
            "poll_result_observed": renewal is not None and status_witness is not None
            and status_witness is not renewal.previous_status_witness,
            "replacement_complete_empty": renewal is not None and statuses is not renewal.previous_statuses
            and not statuses and self._has_current_complete_lftp_membership(statuses),
        }

    def __held_retry_move_claim(self) -> Optional[tuple]:
        retry_moves = getattr(self, "_Controller__retry_moves", None)
        return retry_moves.collision_claim if retry_moves is not None else None

    def take_manual_retry_status_refresh(self, now: datetime) -> bool:
        """Consume one native status poll request from the current guarded claim."""
        retry_moves = getattr(self, "_Controller__retry_moves", None)
        if retry_moves is None or not retry_moves.has_guarded_poll():
            return False
        cancelled = getattr(self, "_Controller__collision_compare_cancel_event", None)
        return retry_moves.take_guarded_poll(
            now, self.__collision_compare_claim, self.__collision_compare_future, self.__retry_move_incarnation,
            cancelled is not None and cancelled.is_set(), self._ACTIVE_PROCESS_INTERVAL_SECONDS,
            lambda subject: self.get_retry_move_claim_observation(subject, distinguish_busy=True)["state"],
        )

    def get_retry_move_claim_observation(
            self, subject_sha256: str, *, distinguish_busy: bool = False,
    ) -> dict[str, object]:
        """Observe an exact manual comparison without settling or waking it."""
        def result(state: str, token: Optional[str] = None) -> dict[str, object]:
            return {
                "schema": "seedsync.retry-move-claim.v1",
                "subject_sha256": subject_sha256,
                "incarnation": self.__retry_move_incarnation,
                "state": state,
                "claim_token": token,
                "sampled_at_utc": datetime.now(timezone.utc).isoformat(),
            }

        work_lock = getattr(self, "_Controller__work_state_lock", None)
        if work_lock is None or not work_lock.acquire(False):
            return result("unknown")
        try:
            claim = getattr(self, "_Controller__collision_compare_claim", None)
            future = getattr(self, "_Controller__collision_compare_future", None)
            if claim is None and future is None:
                return result("absent")
            if claim is not self.__held_retry_move_claim() or \
                    not isinstance(claim, tuple) or len(claim) != 7 or not isinstance(claim[6], str) or \
                    hashlib.sha256(claim[6].encode("utf-8")).hexdigest() != subject_sha256:
                return result("unknown")
            compare_lock = getattr(self, "_Controller__collision_compare_lock", None)
            if compare_lock is None:
                return result("unknown")
            if not compare_lock.acquire(False):
                return result("busy" if distinguish_busy else "unknown")
            try:
                if claim is not self.__collision_compare_claim or future is not self.__collision_compare_future or future is None:
                    return result("unknown")
                token = hashlib.sha256(os.fsencode(os.path.basename(claim[1]))).hexdigest()
                if not future.done():
                    return result("pending", token)
                outcome, claimed_stat, final_stat = future.result()
                if outcome in ("mismatch", "changed", "error", "over_budget"):
                    return result(outcome, token)
                if outcome != "equal" or os.path.lexists(claim[0]) or \
                        self.__read_collision_claim_sidecar(claim[4]) != (os.path.basename(claim[0]), claim[5]):
                    return result("unknown")
                current_claimed = self.__collision_signature(claim[1])
                current_final = self.__collision_signature(claim[2])
                if current_claimed != claim[3][2] or current_final != claim[3][3] or \
                        not self.__collision_stat_signatures_match(current_claimed, claimed_stat) or \
                        not self.__collision_stat_signatures_match(current_final, final_stat):
                    return result("changed", token)
                return result("equal", token)
            except Exception:
                return result("unknown")
            finally:
                compare_lock.release()
        finally:
            work_lock.release()

    def _has_current_complete_lftp_membership(self, statuses: Optional[list[LftpJobStatus]]) -> bool:
        """Require the real adapter's same-epoch census for a native membership claim."""
        census = getattr(self, "_Controller__private_status_census_snapshot", None)
        origin = getattr(self, "_Controller__status_diagnostic_snapshot", None)
        epoch = getattr(self, "_Controller__progress_publication_epoch", 0)
        if not isinstance(census, tuple) or len(census) != 5 or census[1] is not True or census[2] is not True or \
                census[3] != epoch or not isinstance(origin, dict) or origin.get("epoch") != epoch or \
                origin.get("poll") != census[4] or origin.get("statuses") is not statuses or \
                origin.get("membership_census") is not census:
            return False
        rows = census[0]
        if not isinstance(rows, tuple) or not isinstance(statuses, list) or len(rows) != len(statuses):
            return False
        return all(isinstance(row, tuple) and len(row) == 7 and row[0] == status.file_id and row[5] is status.state
                   for row, status in zip(rows, statuses))

    def get_performance_diagnostic_runtime_counts(self) -> dict[str, object]:
        """Return independently sampled, nonblocking controller counts."""
        def timestamp() -> str:
            return datetime.now(timezone.utc).isoformat()

        def unknown(fields: tuple[str, ...], reason: str, started: Optional[str] = None) -> dict[str, object]:
            return {
                "known": False, **{field: None for field in fields},
                "sample_started_at_utc": started, "sampled_at_utc": timestamp(),
                "reason": reason,
            }

        def sample(lock: object, fields: tuple[str, ...], reader: Callable[[], object],
                   busy_reason: str) -> dict[str, object]:
            started = timestamp()
            try:
                acquired = lock is not None and lock.acquire(False)
            except Exception:
                acquired = False
            if not acquired:
                return unknown(fields, busy_reason)
            try:
                values = reader()
                if isinstance(values, str):
                    return unknown(fields, values, started)
                if not isinstance(values, dict):
                    return unknown(fields, "read_failed", started)
                return {
                    "known": True, **values, "sample_started_at_utc": started,
                    "sampled_at_utc": timestamp(), "reason": None,
                }
            except Exception:
                return unknown(fields, "read_failed", started)
            finally:
                lock.release()

        queue = self.__command_queue
        command_queue = sample(
            getattr(queue, "mutex", None), ("queued",),
            lambda: {"queued": max(0, len(queue.queue))}, "queue_busy",
        )

        work_state_lock = getattr(self, "_Controller__work_state_lock", None)

        def read_dispatch() -> object:
            pending = getattr(self, "_Controller__pending_queue_dispatches", None)
            deferred = getattr(self, "_Controller__deferred_queue_intents", None)
            command_dispatches = getattr(self, "_Controller__pending_command_dispatch_file_ids", None)
            if not isinstance(pending, dict) or not isinstance(deferred, dict) or not isinstance(command_dispatches, set):
                return "dispatch_state_unavailable"
            return {
                "pending_queue_dispatches": len(pending),
                "deferred_queue_intents": len(deferred),
                "pending_command_dispatches": len(command_dispatches),
            }

        dispatch = sample(
            work_state_lock,
            ("pending_queue_dispatches", "deferred_queue_intents", "pending_command_dispatches"),
            read_dispatch, "work_state_busy",
        )

        def read_active_commands() -> object:
            active = getattr(self, "_Controller__active_command_processes", None)
            return {"count": len(active)} if isinstance(active, list) else "active_commands_unavailable"

        active_commands = sample(
            getattr(self, "_Controller__command_flow_lock", None), ("count",),
            read_active_commands, "command_state_busy",
        )

        def read_lftp_status() -> object:
            statuses = getattr(self, "_Controller__last_lftp_statuses", None)
            expires_at = getattr(self, "_Controller__lftp_status_cache_expires_at", None)
            if getattr(getattr(self, "_Controller__lftp", None), "last_status_poll_healthy", False) is not True:
                return "status_unhealthy"
            if getattr(self, "_Controller__lftp_status_poll_retry_active", None) is not False:
                return "status_unhealthy"
            # The controller stops polling an idle owner until work or a
            # lifecycle change invalidates its complete empty census.
            idle_empty = getattr(self, "_Controller__lftp_idle_status_authoritative", None) is True and statuses == []
            if not idle_empty and (not isinstance(expires_at, datetime) or expires_at <= datetime.now()):
                return "status_cache_expired_or_missing"
            if getattr(self, "_Controller__lftp_status_future", None) is not None:
                return "status_poll_inflight_or_unharvested"
            if not isinstance(statuses, list):
                return "status_cache_unavailable"
            if len(statuses) > _PERFORMANCE_DIAGNOSTIC_STATUS_SCAN_LIMIT:
                return "status_count_scan_limit_exceeded"
            if not self._has_current_complete_lftp_membership(statuses):
                return "status_membership_incomplete"
            return {
                "queued": sum(status.state == LftpJobStatus.State.QUEUED for status in statuses),
                "running": sum(status.state == LftpJobStatus.State.RUNNING for status in statuses),
            }

        lftp_status = sample(
            work_state_lock, ("queued", "running"), read_lftp_status, "work_state_busy",
        )

        def read_lftp_operations() -> object:
            if getattr(self, "_Controller__started", None) is not True or \
                    getattr(self, "_Controller__lftp_executor_closing", None) is not False:
                return "lftp_owner_unavailable"
            operations = getattr(self, "_Controller__lftp_operations", None)
            reconfigure = getattr(self, "_Controller__lftp_reconfigure_requested", None)
            if not isinstance(operations, list) or type(reconfigure) is not bool:
                return "lftp_registry_unavailable"
            # The registry retains completed futures until the controller
            # harvests them. Stop can stay registered until its callback settles.
            return {"count": len(operations) + int(reconfigure)}

        operation_fields = ("count",)
        persist = getattr(self, "_Controller__persist", None)
        if isinstance(persist, ControllerPersist):
            # Match the controller tick's lock order. Hold its transaction
            # through the reconfigure flag read so consuming a request and
            # registering its submitted operation cannot look like idle.
            with persist.try_state_transaction() as acquired:
                lftp_operations = sample(
                    getattr(self, "_Controller__lftp_reconfigure_lock", None),
                    operation_fields, read_lftp_operations, "lftp_reconfigure_busy",
                ) if acquired else unknown(operation_fields, "lftp_registry_busy")
        else:
            lftp_operations = unknown(operation_fields, "lftp_registry_unavailable")

        return {
            "command_queue": command_queue,
            "dispatch": dispatch,
            "active_commands": active_commands,
            "lftp_status": lftp_status,
            "lftp_operations": lftp_operations,
        }

    def get_memory_ownership_census(self) -> dict[str, object]:
        """Return an on-demand, bounded, privacy-safe ownership census."""
        general = getattr(getattr(self.__context, "config", None), "general", None)
        if type(getattr(general, "performance_diagnostics_enabled", None)) is not bool or \
                not general.performance_diagnostics_enabled:
            return disabled_ownership_census()
        roots: tuple[OwnershipRoot, ...] | None = None
        try:
            try:
                roots = self.__capture_memory_ownership_roots()
            except Exception as error:
                return unavailable_ownership_census("capture_roots", ownership_failure_kind(error))
            try:
                return build_ownership_census(roots)
            except Exception as error:
                return unavailable_ownership_census("build_census", ownership_failure_kind(error))
        except Exception as error:
            # A diagnostic request must never change normal controller behavior.
            return unavailable_ownership_census("build_census", ownership_failure_kind(error))
        finally:
            roots = None
            release_ownership_census_working_memory()

    def __capture_memory_ownership_roots(self) -> tuple[OwnershipRoot, ...]:
        """Capture only shallow references while honoring updater lock ordering."""
        # ModelUpdater holds work-state before model lock while it switches
        # scan/status state and applies a new model; preserve that ordering.
        with self.__work_state_lock:
            with self.__model_lock:
                live_model = self.__model
                live_files = tuple(live_model.iter_files())
                builder = self.__model_builder
                cached_model = getattr(builder, "_ModelBuilder__cached_model", None)
                cached_files = () if cached_model is None or cached_model is live_model else tuple(cached_model.iter_files())
                roots: list[OwnershipRoot] = [
                    OwnershipRoot("live_model_graph", live_files),
                    OwnershipRoot("builder_cached_model_graph", cached_files,
                                  aliases_live_model=cached_model is live_model),
                    OwnershipRoot("builder_local_system_file_graph", tuple(builder.local_source_roots_snapshot())),
                    snapshot_container("builder_active_system_file_graph", getattr(builder, "_ModelBuilder__active_files", None)),
                    OwnershipRoot("builder_remote_system_file_graph", tuple(builder.remote_source_roots_snapshot())),
                    snapshot_container("builder_active_file_ids", getattr(builder, "_ModelBuilder__active_file_ids", None)),
                    snapshot_container("builder_lftp_statuses", getattr(builder, "_ModelBuilder__lftp_statuses", None)),
                    snapshot_container("builder_extract_statuses", getattr(builder, "_ModelBuilder__extract_statuses", None)),
                    snapshot_container("builder_validation_statuses", getattr(builder, "_ModelBuilder__validation_statuses", None)),
                    snapshot_container("builder_recent_transfer_snapshots", getattr(builder, "_ModelBuilder__recent_live_transfer_snapshots", None)),
                    snapshot_container("builder_retained_transfer_snapshots", getattr(builder, "_ModelBuilder__retained_stopped_transfer_snapshots", None)),
                    snapshot_container("controller_active_downloads", getattr(self, "_Controller__active_downloading_file_names", None)),
                    snapshot_container("controller_active_extracts", getattr(self, "_Controller__active_extracting_file_names", None)),
                    snapshot_container("controller_pending_completion", getattr(self, "_Controller__pending_completion_file_names", None)),
                    snapshot_container("controller_pending_completion_authority_rebuild", getattr(self, "_Controller__pending_completion_authority_rebuild_ids", None)),
                    snapshot_container("controller_pending_extract", getattr(self, "_Controller__pending_extract_file_ids", None)),
                    snapshot_container("controller_pending_validation", getattr(self, "_Controller__pending_validation_file_ids", None)),
                    snapshot_container("controller_move_retries", getattr(self, "_Controller__move_retry_due", None)),
                    snapshot_container("controller_deferred_moves", getattr(self, "_Controller__deferred_move_file_ids", None)),
                    snapshot_container("controller_malformed_status_only", getattr(self, "_Controller__malformed_status_only_file_ids", None)),
                    snapshot_container("controller_pending_auto_purge", getattr(self, "_Controller__pending_auto_purge_file_ids", None)),
                ]
        return tuple(roots)

    def __propagate_exceptions(self):
        """
        Propagate any exceptions from child processes/threads to this thread
        :return:
        """
        try:
            self.__lftp.raise_pending_error()
        except (LftpError, RcloneTransferError) as e:
            self.logger.warning("Caught transfer backend error: {}".format(str(e)))
        self.__active_scan_process.propagate_exception()
        self.__local_scan_process.propagate_exception()
        try:
            self.__remote_scan_process.propagate_exception()
        except Exception as error:
            self.__record_first_remote_scan_failure(str(error))
            raise
        self.__mp_logger.propagate_exception()
        if self.__extract_process.pid is not None:
            try:
                self.__extract_process.propagate_exception()
            except Exception as exc:
                self.logger.warning(
                    "Ignoring extract worker failure during controller loop: {}".format(str(exc)),
                    exc_info=True
                )
            self.__report_dead_worker_once(self.__extract_process, "extract")
        if self.__validate_process.pid is not None:
            try:
                self.__validate_process.propagate_exception()
            except Exception as exc:
                self.logger.warning(
                    "Ignoring validate worker failure during controller loop: {}".format(str(exc)),
                    exc_info=True
                )
            self.__report_dead_worker_once(self.__validate_process, "validate")

    def __record_first_remote_scan_failure(self, error_message: str):
        self.logger.warning("Fatal remote scan failure recorded: {}".format(error_message))
        self.__context.status.controller.latest_remote_scan_time = datetime.now()
        self.__context.status.controller.latest_remote_scan_failed = True
        self.__context.status.controller.latest_remote_scan_error = error_message
        self.__record_breadcrumb(
            stage="scan",
            message="remote_scan_failure",
            details={
                "error_message": error_message,
            },
            event_type="failure",
            corr_id="remote_scan:aggregate",
            trace_scope="aggregate",
        )

    def __complete_delete_remote_lifecycle(self, file_id: str, event_file: Optional[ModelFile]) -> None:
        self.__advance_transfer_lifecycle(file_id)
        self._clear_download_start_lifecycle(file_id)
        if not isinstance(getattr(self.__persist, "downloaded_timestamps", None), dict):
            self.__persist.downloaded_timestamps = {}
        self.__persist.downloaded_timestamps.pop(file_id, None)
        self.__model_builder.set_downloaded_timestamps(self.__persist.downloaded_timestamps)
        self.__persist.resume_source_identities.pop(file_id, None)
        if event_file is not None:
            Controller.__clear_persist_key(
                self.__persist.downloaded_file_names, event_file.full_path, event_file.path_pair_id,
            )
            self.__model_builder.set_downloaded_files(self.__persist.downloaded_file_names)
            self.__persist.final_move_succeeded_file_names.discard(file_id)
            getattr(self, "_Controller__current_process_final_publication_file_ids", set()).discard(file_id)
            self._sync_final_move_succeeded_files_to_model()
        self.__notify_remote_delete_success(event_file)

    def __cleanup_commands(self) -> None:
        active = self.__active_command_processes
        self.__temp_diag("cleanup_commands", active_command_count=len(active))
        if active:
            CommandProcessCleanup(
                logger=self.logger,
                diagnostics=getattr(self.__context, "performance_diagnostics", None),
                command_lock=self.__command_state_lock(),
                stale_timeout=self._DELETE_COMMAND_STALE_TIMEOUT_IN_SECS,
                record_command=self.__record_command_breadcrumb,
                record_timing=self.__record_breadcrumb,
                complete_local=self.__complete_delete_local_lifecycle,
                complete_remote=self.__complete_delete_remote_lifecycle,
                clear_stopped=lambda file_id: self.__persist.stopped_file_names.discard(file_id),
                teardown=self.__teardown_process,
            ).run(active)

    _Controller__active_extracting_file_tuple = __active_extracting_file_tuple
    _Controller__extract_status_matches_failed_result = __extract_status_matches_failed_result
    _Controller__find_target_archive_model_file = __find_target_archive_model_file
    _Controller__get_path_pair = __get_path_pair
    _Controller__is_explicitly_stopped = __is_explicitly_stopped
    _Controller__is_target_archive_trace_enabled = __is_target_archive_trace_enabled
    _Controller__move_from_staging = __move_from_staging
    _Controller__queue_delete_local_process = __queue_delete_local_process
    _Controller__record_breadcrumb = __record_breadcrumb
    _Controller__recover_interrupted_downloads = __recover_interrupted_downloads
    _Controller__set_active_scanner_files = __set_active_scanner_files
    _Controller__should_auto_purge_local_file = __should_auto_purge_local_file
    _Controller__summarize_target_archive_file = __summarize_target_archive_file
    _Controller__target_archive_trace_selector_matches_file = __target_archive_trace_selector_matches_file
    _Controller__temp_diag = __temp_diag
    _Controller__trace_corr_id_from_files = __trace_corr_id_from_files
    _Controller__trace_target_archive_event = __trace_target_archive_event
