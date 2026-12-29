# Copyright 2017, Inderpreet Singh, All rights reserved.

import hashlib
import io
import json
import logging
import re
import os
import select
import stat
import sys
import time
import secrets
from threading import RLock
from functools import cached_property, wraps
from typing import Any, Callable, Union, List, Optional, Dict, Iterable, Concatenate, ParamSpec, Protocol, TypeVar

# 3rd party libs
import pexpect

# my libs
from common import AppError, native_poll
from model.transfer import TransferPoll
from common.breadcrumb_trace import opaque_trace_correlation
from common.config import Checkers
from common.exclude_patterns import ExactPathExclusion, partition_transfer_exclusions
from common.lftp_status import LftpPgetStatus, MAX_LFTP_PGET_STATUS_BYTES, parse_lftp_pget_status_bytes
from common.redaction import redact_sensitive_text
from common.status import TransferIssue
from .mirror_window import MirrorWindow
from .job_status_parser import (
    LftpJobStatus, LftpJobStatusParser, LftpJobStatusParserError, LftpRunningRowProvenance,
)


# How many status errors are allowed before error propagates out
MAX_CONSECUTIVE_STATUS_ERRORS = 10
MAX_KILL_MATCH_ATTEMPTS = 20
STATUS_POLL_PROMPT_READY_TIMEOUT_SECONDS = 1.0
STATUS_POLL_RESPONSE_MAX_SECONDS = 2.0
STATUS_POLL_PENDING_DRAIN_SECONDS = 2.0
STATUS_POLL_TERMINAL_DRAIN_MAX_BYTES = 256 * 1024
STATUS_POLL_TERMINAL_DRAIN_READ_BYTES = 64 * 1024
_SOURCE_FAILURE_PREFIX = r"(?:^|[\r\n])[ \t]*(?:get|pget|pget-chunk|mirror): Access failed:"
_SOURCE_READ_DENIED = re.compile(
    _SOURCE_FAILURE_PREFIX + r" Permission denied(?:[ \t]*\(|[ \t]*(?=[\r\n]|$))"
)
_SOURCE_FAILURE_TAIL = re.compile(_SOURCE_FAILURE_PREFIX + r"([^\r\n]*)\Z")
LFTP_STATUS_POLL_FAILURE_REASONS = frozenset({
    "timeout", "eof", "command_error", "parser_error", "terminal_backlog", "unhealthy_snapshot",
})
LFTP_SIDECAR_TRACE_CATEGORY = "lftp.sidecar"
LFTP_SIDECAR_TRACE_SCHEMA = "lftp.sidecar.v1"
LFTP_SIDECAR_TRACE_CLASSIFICATIONS = frozenset({
    "missing", "valid", "unsafe", "orphan", "ambiguous", "stale", "malformed",
})
LFTP_PATH_PAIR_TRACE_CATEGORY = "transfer.lftp"
LFTP_PATH_PAIR_TRACE_SCHEMA = "lftp.path_pair_annotation.v1"
LFTP_COMMAND_TRACE_CATEGORY = "transfer.lftp.command"
LFTP_COMMAND_TRACE_SCHEMA = "lftp.command_boundary.v1"
LFTP_COMMAND_TRACE_KINDS = frozenset({"get", "mirror", "pget"})
LFTP_COMMAND_TRACE_PHASES = frozenset({"submitted", "prompt_ready", "prompt_timeout", "process_eof", "backend_error"})
LFTP_PTY_TRACE_CATEGORY = "transfer.lftp.pty"
LFTP_PTY_TRACE_SCHEMA = "lftp.pty_boundary.v1"
LFTP_PTY_TRACE_PHASES = frozenset({"pre_write", "write", "prompt"})
LFTP_STATUS_POLL_TRACE_CATEGORY = "transfer.lftp.status"
# This opt-in is intentionally process-start configuration.  Its records are
# emitted to the container's stderr so a parser stall cannot prevent a host
# observer from recovering the pre-parse boundary through Docker logs.
_PREPARSE_STDERR_REMAINING = 256
_PRIVATE_STATUS_FRAME_CAPTURE_REMAINING = 6
_PRIVATE_STATUS_FRAME_ANOMALY_LIMIT = 4
_PRIVATE_STATUS_FRAME_ANOMALY_PATHS: dict[str, str] = {}
_PRIVATE_STATUS_FRAME_ANOMALY_ATTEMPTS: set[str] = set()
_PRIVATE_STATUS_FRAME_CAPTURE_ROLES: set[str] = set()
_PRIVATE_STATUS_FRAME_CAPTURE_PATHS: dict[str, str] = {}
_PRIVATE_STATUS_FRAME_CAPTURE_LOCK = RLock()
_PRIVATE_STATUS_FRAME_PRODUCER: Optional[dict[str, object]] = None
_PRIVATE_STATUS_FRAME_CAPTURE_MAX_BYTES = 64 * 1024
_PRIVATE_STATUS_FRAME_CAPTURE_MAX_JOB_REFS = 16
LFTP_STATUS_POLL_TRACE_SCHEMA = "lftp.status_poll.v1"
LFTP_STATUS_POLL_TRACE_PHASES = frozenset({
    "submitted", "jobs_read", "prompt_ready", "prompt_timeout", "process_eof", "command_error",
    "backend_error", "terminal_backlog", "parse_started", "parse_complete", "parse_error", "health", "snapshot",
})
LFTP_STATUS_POLL_TRACE_FAILURE_PHASES = frozenset({
    "prompt_timeout", "process_eof", "command_error", "backend_error", "parse_error",
    "terminal_backlog",
})
LFTP_STATUS_POLL_PROMPT_OUTCOMES = frozenset({
    "not_attempted", "ready", "empty", "timeout", "eof", "error", "unknown",
})
LFTP_STATUS_POLL_ERROR_CLASSES = frozenset({
    "none", "timeout", "eof", "command_error", "parser_error", "terminal_backlog",
    "unhealthy_snapshot", "unknown",
})
LFTP_STATUS_PARSE_OUTCOMES = frozenset({
    "complete_success", "blank_empty", "partial_queue", "hard_error", "not_attempted",
})
LFTP_STATUS_POLL_DRAIN_CLASSES = frozenset({
    "empty", "queue_done", "job_or_progress", "prompt_or_echo", "error", "eof",
    "terminal_backlog", "mixed", "unknown",
})
LFTP_STATUS_POLL_DRAIN_TERMINATIONS = frozenset({
    "quiet_timeout", "empty_read", "terminal_backlog", "eof", "command_error", "unknown",
})
LFTP_STATUS_POLL_BUFFER_PROGRESS = frozenset({"progress", "no_progress", "unknown"})
_LFTP_STATUS_POLL_METRIC_MAX = 2_147_483_647
_LFTP_TRACE_LINE_SCAN_MAX_BYTES = 64 * 1024
_LFTP_MIRROR_TERMINAL_MAX_BYTES = 16 * 1024
redact_credentials = redact_sensitive_text
_P = ParamSpec("_P")
_R = TypeVar("_R")
_INCOMING_RECOVERY_PHASES = frozenset({
    "precheck", "drain", "send", "prompt", "connecting", "error_recovery", "teardown", "unknown",
})
_INCOMING_RECOVERY_STATUS_RESULT_SHAPES = frozenset({
    "empty_or_prompt", "queue_done", "job_present", "ambiguous", "parse_error", "unknown",
})
_INCOMING_RECOVERY_STATUS_RECOVERIES = frozenset({"none", "connection_grace", "unknown"})
_INCOMING_RECOVERY_COMMAND_OUTCOMES = frozenset({
    "success", "prompt_timeout", "eof", "error", "unknown",
})
_INCOMING_RECOVERY_ERROR_CLASSES = frozenset({
    "none", "eof", "exit", "signal", "timeout", "command_error", "parser_error",
    "terminal_backlog", "unhealthy_snapshot", "unknown",
})


def _incoming_recovery_buffer_length(value: object) -> int | None:
    if isinstance(value, bytes):
        return len(value)
    if isinstance(value, str):
        return len(value)
    if isinstance(value, io.BytesIO):
        try:
            view = value.getbuffer()
            try:
                return view.nbytes
            finally:
                view.release()
        except Exception:
            return None
    return None


def _incoming_recovery_duration_bucket(started_at: object, ended_at: object) -> str:
    try:
        elapsed_ms = max(0, int((float(ended_at) - float(started_at)) * 1000))
    except (TypeError, ValueError, OverflowError):
        return "unknown"
    if elapsed_ms <= 4:
        return "0-4"
    if elapsed_ms <= 19:
        return "5-19"
    if elapsed_ms <= 99:
        return "20-99"
    if elapsed_ms <= 499:
        return "100-499"
    if elapsed_ms <= 1999:
        return "500-1999"
    return "2000+"


def _incoming_recovery_buffer_observation(process: object) -> tuple[str, str]:
    """Measure one unread PTY buffer source without combining matched frames."""
    try:
        attributes = vars(process)
    except Exception:
        return "unavailable", "unknown"
    # pexpect's public ``buffer`` compatibility property calls ``getvalue()``.
    # Read only raw instance attributes so this diagnostic cannot
    # materialize a large retained PTY frame.
    public_length = _incoming_recovery_buffer_length(attributes.get("buffer"))
    if public_length is not None:
        return "public_buffer", _lftp_trace_bytes_bucket(public_length)
    private_length = _incoming_recovery_buffer_length(attributes.get("_buffer"))
    if private_length is not None:
        return "private_buffer", _lftp_trace_bytes_bucket(private_length)
    return "unavailable", "unknown"


def _incoming_recovery_status_result_shape(output: object, statuses: object) -> str:
    """Classify a parsed status result without retaining its private frame."""
    if statuses is None:
        return "parse_error"
    if isinstance(statuses, list) and statuses:
        return "job_present"
    if not isinstance(output, str):
        return "ambiguous"
    lines = [line.strip() for line in output.splitlines() if line.strip()]
    if not lines:
        # ``before`` excludes a matched prompt, so this cannot distinguish a
        # genuinely idle queue from a prompt-only response.
        return "empty_or_prompt"
    if any(re.match(r"^\[\d+\]\s+(?:mirror|pget|get|put)\b", line) or
           re.search(r"\b\d+/\d+\s+\(\d+%\)", line) for line in lines):
        return "job_present"
    if any(re.match(r"^\[\d+\]\s+Done\s+\(queue\s+\(", line) for line in lines):
        return "queue_done"
    return "ambiguous"


def _incoming_recovery_child_record(
        recorder: object, process: object, error: object = None, classification: str = "unknown",
        *, phase: str = "unknown", started_at: object = None,
        alive_before: object = None, command_kind: object = "unknown",
        command_outcome: object = "unknown",
) -> None:
    if not callable(recorder):
        return
    try:
        alive_after = process.isalive() if process is not None else None
    except Exception:
        alive_after = None
    try:
        exitstatus = getattr(process, "exitstatus", None)
    except Exception:
        exitstatus = None
    try:
        signalstatus = getattr(process, "signalstatus", None)
    except Exception:
        signalstatus = None
    if isinstance(error, pexpect.exceptions.EOF):
        classification = "eof"
    elif isinstance(error, pexpect.exceptions.TIMEOUT):
        classification = "timeout"
    elif isinstance(error, (OSError, pexpect.exceptions.ExceptionPexpect, AppError)):
        classification = "command_error"
    if isinstance(signalstatus, int):
        classification = "signal"
    elif isinstance(exitstatus, int) and type(classification) is str and classification == "unknown":
        classification = "exit"
    safe_phase = phase if type(phase) is str and phase in _INCOMING_RECOVERY_PHASES else "unknown"
    safe_classification = classification if (
        type(classification) is str and classification in _INCOMING_RECOVERY_ERROR_CLASSES
    ) else "unknown"
    buffer_source, read_buffer_byte_length_bucket = _incoming_recovery_buffer_observation(process)
    reaped = (
        "signal" if isinstance(signalstatus, int) else
        "exit" if isinstance(exitstatus, int) else
        "alive" if alive_after is True else
        "not_alive" if alive_after is False else "unknown"
    )
    ended_at = time.monotonic()
    try:
        recorder("lftp_child", {
            "phase": safe_phase,
            "duration_bucket": _incoming_recovery_duration_bucket(started_at, ended_at),
            "process_alive_before": alive_before if type(alive_before) is bool else None,
            "process_alive_after": alive_after if type(alive_after) is bool else None,
            "process_alive": alive_after if type(alive_after) is bool else None,
            "reaped": reaped,
            "classification": safe_classification,
            "command_kind": command_kind
            if type(command_kind) is str and command_kind in {"queue", "status", "unknown"}
            else "unknown",
            "command_outcome": command_outcome
            if type(command_outcome) is str and command_outcome in _INCOMING_RECOVERY_COMMAND_OUTCOMES
            else "unknown",
            "read_buffer_source": buffer_source,
            "read_buffer_byte_length_bucket": read_buffer_byte_length_bucket,
        })
    except Exception:
        pass


def _breadcrumb_effectively_enabled(trace: object, category: str, level: str) -> bool:
    if trace is None:
        return False
    enabled = getattr(trace, "is_enabled", None)
    if callable(enabled):
        try:
            if not bool(enabled()):
                return False
        except Exception:
            return False
    gate = getattr(trace, "is_effectively_enabled", None)
    if callable(gate):
        try:
            return bool(gate(category, level))
        except Exception:
            return False
    return True


def _record_lftp_sidecar_breadcrumb(
        breadcrumb_trace: object,
        classification: str,
        target_identity: object,
        *,
        target_presence: str = "unknown",
        sidecar_presence: str = "unknown",
        sidecar_size: str = "unknown",
        flow_id: object = None,
) -> None:
    """Record one bounded queue-sidecar decision without runtime identities."""
    if classification not in LFTP_SIDECAR_TRACE_CLASSIFICATIONS:
        return
    level = "warning" if classification in {
        "unsafe", "orphan", "ambiguous", "stale", "malformed",
    } else "info"
    if not _breadcrumb_effectively_enabled(breadcrumb_trace, LFTP_SIDECAR_TRACE_CATEGORY, level):
        return
    try:
        recorder = getattr(breadcrumb_trace, "record", None)
        if not callable(recorder):
            return
        coverage = {
            "target": target_presence if target_presence in ("known", "unknown") else "unknown",
            "sidecar": sidecar_presence if sidecar_presence in ("known", "unknown") else "unknown",
            "sidecar_size": sidecar_size if sidecar_size in ("known", "unknown") else "unknown",
        }
        coalesce_key = opaque_trace_correlation(
            "lftp.sidecar|{}|{}|{}|{}|{}".format(
                target_identity,
                classification,
                coverage["target"],
                coverage["sidecar"],
                coverage["sidecar_size"],
            ),
        )
        recorder(
            "lftp",
            "lftp_sidecar_classified",
            {
                "schema": LFTP_SIDECAR_TRACE_SCHEMA,
                "classification": classification,
                "coverage": coverage,
            },
            stage="lftp_sidecar_validation",
            event_type="diagnostic",
            category=LFTP_SIDECAR_TRACE_CATEGORY,
            level=level,
            corr_id=opaque_trace_correlation(
                "lftp.sidecar|{}".format(target_identity),
            ),
            flow_id=_safe_lftp_queue_trace_flow(flow_id),
            _coalesce_key=coalesce_key,
            trace_scope="flow",
        )
    except Exception:
        # Breadcrumb diagnostics must never alter Queue admission.
        return


def _record_lftp_path_pair_annotation(
        breadcrumb_trace: object,
        status: LftpJobStatus,
        remote_match_count: int,
        local_match_count: int,
        result: str,
        reason: str,
) -> None:
    """Record a bounded path-pair selection outcome without runtime paths."""
    if not _breadcrumb_effectively_enabled(breadcrumb_trace, LFTP_PATH_PAIR_TRACE_CATEGORY, "info"):
        return
    try:
        recorder = getattr(breadcrumb_trace, "record", None)
        if not callable(recorder):
            return
        remote_match_count = min(max(int(remote_match_count), 0), 2)
        local_match_count = min(max(int(local_match_count), 0), 2)
        if result not in {"selected", "unscoped"}:
            result = "unscoped"
        if reason not in {
                "matched", "remote_only", "remote_no_match", "remote_multiple_matches",
                "local_conflict",
        }:
            reason = "unknown"
        job_correlation = getattr(status, "job_correlation", None)
        if not isinstance(job_correlation, str):
            job_correlation = None
        details = {
            "schema": LFTP_PATH_PAIR_TRACE_SCHEMA,
            "remote_match_count": remote_match_count,
            "remote_match_cardinality": "zero" if remote_match_count == 0 else
            "one" if remote_match_count == 1 else "multiple",
            "local_match_count": local_match_count,
            "local_match_cardinality": "zero" if local_match_count == 0 else
            "one" if local_match_count == 1 else "multiple",
            "result": result,
            "reason": reason,
        }
        recorder(
            "lftp",
            "lftp_path_pair_annotation",
            details,
            stage="lftp_path_pair_annotation",
            event_type="diagnostic",
            category=LFTP_PATH_PAIR_TRACE_CATEGORY,
            level="info",
            corr_id=job_correlation,
            _coalesce_key=opaque_trace_correlation(
                "lftp.path_pair_annotation|{}|{}|{}|{}|{}".format(
                    job_correlation or "none",
                    remote_match_count,
                    local_match_count,
                    result,
                    reason,
                ),
            ),
            trace_scope="flow",
        )
    except Exception:
        # Breadcrumb diagnostics must never alter status polling or annotation.
        return


def _safe_lftp_queue_trace_flow(value: object) -> Optional[str]:
    """Accept only the controller's opaque Queue-flow shape."""
    prefix = "fractional-queue:"
    if not isinstance(value, str) or not value.startswith(prefix):
        return None
    suffix = value[len(prefix):]
    if len(suffix) != 16 or any(character not in "0123456789abcdef" for character in suffix):
        return None
    return value


def _safe_lftp_pty_correlation(value: object) -> Optional[str]:
    prefix = "lftp-pty:"
    if not isinstance(value, str) or not value.startswith(prefix):
        return None
    suffix = value[len(prefix):]
    return value if len(suffix) == 16 and all(c in "0123456789abcdef" for c in suffix) else None


def _safe_lftp_status_poll_correlation(value: object) -> Optional[str]:
    """Accept the fixed opaque poll token shared with model lineage."""
    prefix = "lftp-poll:"
    if not isinstance(value, str) or not value.startswith(prefix):
        return None
    suffix = value[len(prefix):]
    if len(suffix) != 16 or any(character not in "0123456789abcdef" for character in suffix):
        return None
    return value


def _lftp_private_status_frame_capture_enabled(correlation: object, trace: object) -> bool:
    """Check all private-frame opt-ins before collecting optional status facts."""
    capture_dir = os.environ.get("SEEDSYNC_LFTP_PRIVATE_STATUS_FRAME_CAPTURE_DIR")
    return bool(
        capture_dir and _PRIVATE_STATUS_FRAME_CAPTURE_REMAINING > 0 and
        _safe_lftp_status_poll_correlation(correlation) is not None and
        _breadcrumb_effectively_enabled(trace, LFTP_STATUS_POLL_TRACE_CATEGORY, "debug")
    )


def _lftp_private_status_frame_job_facts(
        statuses: object, parse_outcome: object, poll_healthy: object,
) -> dict[str, object]:
    """Return a bounded, path-free summary of an actual parsed status list."""
    if not isinstance(statuses, list):
        return {}
    outcome = parse_outcome if isinstance(parse_outcome, str) and \
        parse_outcome in LFTP_STATUS_PARSE_OUTCOMES else "not_attempted"
    healthy = poll_healthy if type(poll_healthy) is bool else None
    job_refs = []
    for status in statuses[:_PRIVATE_STATUS_FRAME_CAPTURE_MAX_JOB_REFS]:
        job_correlation = "unknown"
        job_type = "unknown"
        job_state = "unknown"
        try:
            candidate_correlation = getattr(status, "job_correlation", None)
            if isinstance(candidate_correlation, str) and re.fullmatch(
                    r"lftp-job:[0-9a-f]{16}", candidate_correlation):
                job_correlation = candidate_correlation
            candidate_type = getattr(getattr(status, "type", None), "value", None)
            if candidate_type in {"get", "mirror", "pget"}:
                job_type = candidate_type
            candidate_state = getattr(status, "state", None)
            if candidate_state == LftpJobStatus.State.QUEUED:
                job_state = "queued"
            elif candidate_state == LftpJobStatus.State.RUNNING:
                job_state = "running"
        except Exception:
            # A malformed optional diagnostic value must not affect parsing.
            pass
        job_refs.append({
            "job_correlation": job_correlation,
            "job_type": job_type,
            "job_state": job_state,
        })
    return {
        "parse_outcome": outcome,
        "poll_healthy": healthy,
        "status_count_bucket": _lftp_trace_count_bucket(len(statuses)),
        "job_refs": job_refs,
        "job_refs_omitted": len(statuses) > len(job_refs),
    }


def _lftp_trace_count_bucket(value: object) -> str:
    if not isinstance(value, int) or value < 0:
        return "unknown"
    if value == 0:
        return "0"
    if value == 1:
        return "1"
    if value <= 4:
        return "2-4"
    if value <= 16:
        return "5-16"
    if value <= 64:
        return "17-64"
    if value <= 256:
        return "65-256"
    return "257+"


def _lftp_trace_bytes_bucket(value: object) -> str:
    if not isinstance(value, int) or value < 0:
        return "unknown"
    if value == 0:
        return "0"
    if value <= 127:
        return "1-127"
    if value <= 511:
        return "128-511"
    if value <= 2047:
        return "512-2047"
    if value <= 8191:
        return "2048-8191"
    if value <= 32767:
        return "8192-32767"
    return "32768+"


def _lftp_trace_line_count(value: object) -> int:
    """Count only enough lines to select the fixed diagnostic bucket.

    Status frames never cross the diagnostic boundary as text.  Bytes and
    string values can count newlines directly; a BytesIO view avoids calling
    pexpect's public ``buffer`` property (which materializes its full history).
    The scan stops as soon as the largest bucket is reached.
    """
    try:
        if isinstance(value, bytes):
            if len(value) > _LFTP_TRACE_LINE_SCAN_MAX_BYTES:
                value = value[:_LFTP_TRACE_LINE_SCAN_MAX_BYTES]
                bounded = True
            else:
                bounded = False
            newline_count = 0
            for byte in value:
                if byte == 10:
                    newline_count += 1
                    if newline_count >= 257:
                        return 257
            if bounded:
                return -1
            return min(257, newline_count + (1 if value and value[-1] != 10 else 0))
        if isinstance(value, str):
            if len(value) > _LFTP_TRACE_LINE_SCAN_MAX_BYTES:
                value = value[:_LFTP_TRACE_LINE_SCAN_MAX_BYTES]
                bounded = True
            else:
                bounded = False
            newline_count = 0
            for character in value:
                if character == "\n":
                    newline_count += 1
                    if newline_count >= 257:
                        return 257
            if bounded:
                return -1
            return min(257, newline_count + (1 if value and value[-1] != "\n" else 0))
        if isinstance(value, io.BytesIO):
            view = value.getbuffer()
            try:
                bounded = view.nbytes > _LFTP_TRACE_LINE_SCAN_MAX_BYTES
                newline_count = 0
                for byte in view[:_LFTP_TRACE_LINE_SCAN_MAX_BYTES]:
                    if byte == 10:
                        newline_count += 1
                        if newline_count >= 257:
                            return 257
                if bounded:
                    return -1
                last_byte = view[-1] if view.nbytes else None
                return min(257, newline_count + (1 if last_byte is not None and last_byte != 10 else 0))
            finally:
                view.release()
        if isinstance(value, io.StringIO):
            # StringIO is used by the unit-test pexpect doubles.  Production
            # pexpect uses BytesIO; retain this fallback for text-mode fakes.
            position = value.tell()
            if position > _LFTP_TRACE_LINE_SCAN_MAX_BYTES:
                return -1
            return _lftp_trace_line_count(value.getvalue())
    except (AttributeError, TypeError, ValueError):
        return -1
    return -1


def _lftp_trace_value_metrics(value: object) -> tuple[int, int]:
    """Return privacy-safe (byte count, line count), never the frame itself."""
    # A long Unicode string is already known to exceed the largest byte
    # bucket; avoid allocating an encoded copy merely to prove that fact.
    if isinstance(value, str) and len(value) > 32767:
        byte_count = 32768
    else:
        try:
            byte_count = _lftp_boundary_byte_count(value)
        except (UnicodeError, TypeError, ValueError):
            byte_count = -1
    if byte_count < 0 and isinstance(value, io.BytesIO):
        measured = _incoming_recovery_buffer_length(value)
        byte_count = measured if measured is not None else -1
    elif byte_count < 0 and isinstance(value, io.StringIO):
        try:
            byte_count = len(value.getvalue().encode("utf-8", "surrogateescape"))
        except (AttributeError, UnicodeEncodeError, ValueError):
            byte_count = -1
    return byte_count, _lftp_trace_line_count(value)


def _lftp_status_boundary_values(process: object) -> tuple[object, object]:
    """Read status ``before`` and retained history without public-buffer expansion."""
    try:
        before = getattr(process, "before", None)
    except Exception:
        before = None
    try:
        attributes = vars(process)
    except Exception:
        attributes = {}
    # pexpect's public ``buffer`` property calls getvalue() and can copy an
    # arbitrarily large retained frame.  The private buffer is the history
    # reader already owned by this process and is safe for structural sampling.
    retained = attributes.get("_buffer")
    return before, retained


def _lftp_status_structural_lengths(process: object) -> tuple[Optional[int], Optional[int]]:
    """Read O(1) structural lengths for the status loop without payload access."""
    try:
        before = _incoming_recovery_buffer_length(getattr(process, "before", None))
    except Exception:
        before = None
    try:
        attributes = vars(process)
        retained = attributes.get("_buffer")
    except Exception:
        retained = None
    retained_length = _incoming_recovery_buffer_length(retained)
    if retained_length is None and isinstance(retained, io.StringIO):
        try:
            position = retained.tell()
            retained.seek(0, io.SEEK_END)
            retained_length = retained.tell()
            retained.seek(position)
        except (AttributeError, OSError, TypeError, ValueError):
            retained_length = None
    return before, retained_length


def _lftp_status_buffer_progress(
        previous: object, current: object,
) -> str:
    """Classify structural before/buffer movement without reading content."""
    if not isinstance(previous, tuple) or len(previous) != 2 or \
            not isinstance(current, tuple) or len(current) != 2:
        return "unknown"
    if any(type(value) is not int or value < 0 for value in previous + current):
        return "unknown"
    if any(current_value < previous_value
           for previous_value, current_value in zip(previous, current)):
        return "unknown"
    if any(current_value > previous_value
           for previous_value, current_value in zip(previous, current)):
        return "progress"
    return "no_progress"


def _lftp_status_prompt_outcome(
        phase: object, output: object, prompt_outcome: object,
) -> str:
    if isinstance(prompt_outcome, str) and prompt_outcome in LFTP_STATUS_POLL_PROMPT_OUTCOMES:
        return prompt_outcome
    if phase == "prompt_ready":
        return "ready"
    if phase == "prompt_timeout":
        return "timeout"
    if phase == "process_eof":
        return "eof"
    if phase in {"command_error", "backend_error", "parse_error", "terminal_backlog"}:
        return "error"
    if phase in {"jobs_read", "parse_started", "parse_complete"}:
        return "empty" if output in (None, "", b"") else "ready"
    return "unknown"


def _lftp_status_error_class(
        phase: object, failure_reason: object, exception: object,
        error_class: object,
) -> str:
    if isinstance(error_class, str) and error_class in LFTP_STATUS_POLL_ERROR_CLASSES:
        return error_class
    if isinstance(failure_reason, str) and failure_reason in LFTP_STATUS_POLL_ERROR_CLASSES:
        return failure_reason
    if phase == "parse_error":
        return "parser_error"
    if phase == "terminal_backlog":
        return "terminal_backlog"
    if phase == "process_eof":
        return "eof"
    if phase == "prompt_timeout":
        return "timeout"
    if phase in {"command_error", "backend_error"}:
        return "command_error"
    if exception is not None:
        family = _lftp_diagnostic_exception_family(exception)
        return {"parser": "parser_error", "eof": "eof", "timeout": "timeout"}.get(
            family, "command_error",
        )
    return "none"


def _lftp_status_drain_class(
        drain_class: object, queue_done: object, job_or_progress: object,
        prompt_or_echo: object, error: object, byte_count: object,
) -> str:
    if isinstance(drain_class, str) and drain_class in LFTP_STATUS_POLL_DRAIN_CLASSES:
        return drain_class
    if type(byte_count) is int and byte_count == 0:
        return "empty"
    classes = [
        bool(queue_done), bool(job_or_progress), bool(prompt_or_echo), bool(error),
    ]
    if classes.count(True) > 1:
        return "mixed"
    if error:
        return "error"
    if queue_done:
        return "queue_done"
    if job_or_progress:
        return "job_or_progress"
    if prompt_or_echo:
        return "prompt_or_echo"
    return "unknown"


def _lftp_status_poll_trace_level(
        breadcrumb_trace: object, phase: object, healthy: object = None,
) -> str:
    if phase in LFTP_STATUS_POLL_TRACE_FAILURE_PHASES or \
            (phase in {"health", "snapshot"} and healthy is False):
        return "warning"
    if phase == "snapshot":
        return "info"
    if phase in {"jobs_read", "parse_complete"} and healthy is True:
        # Keep detailed loop metrics on DEBUG records. INFO-only policies get
        # the two healthy boundaries needed to join the status poll lifecycle.
        if _breadcrumb_effectively_enabled(
                breadcrumb_trace, LFTP_STATUS_POLL_TRACE_CATEGORY, "debug",
        ):
            return "debug"
        return "info"
    return "debug"


def _lftp_detect_errors_from_output(output: str) -> bool:
    """Use the class detector from module-level diagnostic helpers."""
    return Lftp._Lftp__detect_errors_from_output(output)


def _record_lftp_preparse_stderr(correlation: object, output: object, process_alive: object,
                                 trace: object) -> None:
    """Emit one bounded, host-retrievable parser-entry record when explicitly enabled.

    This deliberately shares the existing opt-in status category and opaque poll
    correlation.  It never serializes status content, commands, paths, or names.
    """
    global _PREPARSE_STDERR_REMAINING
    if os.environ.get("SEEDSYNC_LFTP_PREPARSE_STDERR") != "1" or \
            _PREPARSE_STDERR_REMAINING <= 0:
        return
    safe_correlation = _safe_lftp_status_poll_correlation(correlation)
    if safe_correlation is None or not _breadcrumb_effectively_enabled(
            trace, LFTP_STATUS_POLL_TRACE_CATEGORY, "debug"):
        return
    output_text = "" if output is None else str(output)
    try:
        byte_count = len(output_text.encode("utf-8", "surrogateescape"))
    except UnicodeEncodeError:
        byte_count = -1
    record = (
        "seedsync_lftp_preparse corr={} phase=parse_started bytes={} lines={} process_alive={}\n".format(
            safe_correlation,
            _lftp_trace_bytes_bucket(byte_count),
            _lftp_trace_count_bucket(len(output_text.splitlines())),
            1 if process_alive is True else 0,
        )
    ).encode("ascii")
    _PREPARSE_STDERR_REMAINING -= 1
    try:
        stderr_fd = sys.stderr.fileno()
        # Do not let a congested Docker log pipe become another status-poll
        # stall.  One small write is attempted only when immediately writable;
        # a missing record is an explicit diagnostic limitation, never a retry.
        if stderr_fd not in select.select([], [stderr_fd], [], 0)[1]:
            return
        os.write(stderr_fd, record)
    except (AttributeError, OSError, ValueError):
        # Independent diagnostics must never affect the poll or transfer.
        return


def _lftp_private_status_frame_capture(*args, **kwargs) -> bool:
    with _PRIVATE_STATUS_FRAME_CAPTURE_LOCK:
        return _lftp_private_status_frame_capture_body(*args, **kwargs)


def _lftp_private_status_frame_capture_body(
        correlation: object, output: object, process_alive: object, trace: object,
        boundary: dict[str, object], *, parsed_statuses: object = None,
        parse_outcome: object = None, poll_healthy: object = None,
        input_phase: str = "primary",
) -> bool:
    """Atomically publish a few parser inputs in an explicitly mounted private directory.

    This is an opt-in, local diagnosis path.  It intentionally emits no logger or
    breadcrumb record: status output can contain paths and credentials, while the
    paired JSON manifest holds only bounded structural framing facts.
    """
    global _PRIVATE_STATUS_FRAME_CAPTURE_REMAINING, _PRIVATE_STATUS_FRAME_PRODUCER
    try:
        capture_dir = os.environ.get("SEEDSYNC_LFTP_PRIVATE_STATUS_FRAME_CAPTURE_DIR")
        if not _lftp_private_status_frame_capture_enabled(correlation, trace):
            return False
        safe_correlation = _safe_lftp_status_poll_correlation(correlation)
        if safe_correlation is None:
            return False
        # Reserve one successful publication for each useful transition.
        healthy_nonempty = poll_healthy is True and isinstance(parsed_statuses, list) and bool(parsed_statuses)
        if poll_healthy is True and not parsed_statuses and "healthy_nonempty" not in _PRIVATE_STATUS_FRAME_CAPTURE_ROLES:
            return False
        role = ("healthy_nonempty" if healthy_nonempty and "healthy_nonempty" not in _PRIVATE_STATUS_FRAME_CAPTURE_ROLES else
                "anomaly" if poll_healthy is True and not parsed_statuses and "anomaly_healthy_empty" in _PRIVATE_STATUS_FRAME_CAPTURE_ROLES else
                "recovery" if poll_healthy is True and "anomaly" in _PRIVATE_STATUS_FRAME_CAPTURE_ROLES else
                "healthy_nonempty" if healthy_nonempty else "anomaly")
        if role == "anomaly":
            if safe_correlation in _PRIVATE_STATUS_FRAME_ANOMALY_ATTEMPTS or len(_PRIVATE_STATUS_FRAME_ANOMALY_ATTEMPTS) >= _PRIVATE_STATUS_FRAME_ANOMALY_LIMIT:
                return False
        elif role in _PRIVATE_STATUS_FRAME_CAPTURE_ROLES:
            return False
        if not os.path.isdir(capture_dir):
            return False
        if _PRIVATE_STATUS_FRAME_PRODUCER is None or _PRIVATE_STATUS_FRAME_PRODUCER["pid"] != str(os.getpid()):
            # Actual native producer identity, captured only after every private gate.
            start_ticks = None
            try:
                with open("/proc/self/stat", encoding="ascii") as process_stat:
                    start_ticks = process_stat.read().rsplit(") ", 1)[1].split()[19]
            except (OSError, IndexError):
                pass
            with open(__file__, "rb") as source_file:
                lftp_digest = hashlib.sha256(source_file.read()).hexdigest()
            with open(os.path.join(os.path.dirname(__file__), "job_status_parser.py"), "rb") as source_file:
                parser_digest = hashlib.sha256(source_file.read()).hexdigest()
            _PRIVATE_STATUS_FRAME_PRODUCER = {
                "pid": str(os.getpid()), "start_ticks": start_ticks,
                "uid": str(os.getuid()) if hasattr(os, "getuid") else None,
                "lftp_source_sha256": lftp_digest,
                "parser_source_sha256": parser_digest,
            }
        output_bytes = ("" if output is None else str(output)).encode("utf-8", "surrogateescape")
        token = "{}-{}".format(
            hashlib.sha256(safe_correlation.encode("ascii")).hexdigest()[:16],
            secrets.token_hex(4),
        )
        capture_path = os.path.join(capture_dir, "lftp-status-{}".format(token))
        temporary_path = os.path.join(capture_dir, ".lftp-status-{}.tmp".format(token))
        captured = output_bytes[:_PRIVATE_STATUS_FRAME_CAPTURE_MAX_BYTES]
        manifest = {
            "schema": "seedsync.lftp.private-status-frame.v1",
            "capture_role": role,
            "input_phase": "timeout_tail" if parsed_statuses is None and boundary.get("command_timed_out") is True else
            input_phase if input_phase in {"primary", "connection_grace", "timeout_tail"} else "unknown",
            "producer": _PRIVATE_STATUS_FRAME_PRODUCER,
            "wall_time_ns": str(time.time_ns()),
            "monotonic_time_ns": str(time.monotonic_ns()),
            "correlation": safe_correlation,
            "process_alive": process_alive is True,
            "original_byte_count": len(output_bytes),
            "captured_byte_count": len(captured),
            "truncated": len(captured) != len(output_bytes),
            "sha256": hashlib.sha256(output_bytes).hexdigest(),
            "boundary": boundary,
        }
        manifest.update(_lftp_private_status_frame_job_facts(
            parsed_statuses, parse_outcome, poll_healthy,
        ))
        # Count attempts before the first write: retained partial failures cannot exceed the raw cap.
        _PRIVATE_STATUS_FRAME_CAPTURE_REMAINING -= 1
        _PRIVATE_STATUS_FRAME_CAPTURE_ROLES.add(role)
        if role == "anomaly":
            _PRIVATE_STATUS_FRAME_ANOMALY_ATTEMPTS.add(safe_correlation)
            if poll_healthy is True and not parsed_statuses:
                _PRIVATE_STATUS_FRAME_CAPTURE_ROLES.add("anomaly_healthy_empty")
        os.mkdir(temporary_path, 0o700)
        raw_fd = os.open(os.path.join(temporary_path, "frame.bin"),
                         os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            offset = 0
            while offset < len(captured):
                written = os.write(raw_fd, captured[offset:])
                if written <= 0:
                    raise OSError("private frame capture write made no progress")
                offset += written
        finally:
            os.close(raw_fd)
        manifest_fd = os.open(os.path.join(temporary_path, "manifest.json"),
                              os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            manifest_bytes = json.dumps(manifest, sort_keys=True).encode("utf-8")
            offset = 0
            while offset < len(manifest_bytes):
                written = os.write(manifest_fd, manifest_bytes[offset:])
                if written <= 0:
                    raise OSError("private frame manifest write made no progress")
                offset += written
        finally:
            os.close(manifest_fd)
        os.replace(temporary_path, capture_path)
        _PRIVATE_STATUS_FRAME_CAPTURE_PATHS[role] = capture_path
        if role == "anomaly":
            _PRIVATE_STATUS_FRAME_ANOMALY_PATHS[safe_correlation] = capture_path
        return True
    except Exception:
        # Capture must never change polling, parsing, or transfer behavior.
        return False


def _lftp_private_status_relation_capture(*args, **kwargs) -> str:
    with _PRIVATE_STATUS_FRAME_CAPTURE_LOCK:
        return _lftp_private_status_relation_capture_body(*args, **kwargs)


def _lftp_private_status_relation_capture_body(
        predecessor_correlation: object, current_correlation: object,
        predecessor_monotonic_time_ns: object, observation: object,
        process_alive: object, trace: object,
) -> str:
    """Publish one bounded structural relation for a captured timeout tail.

    The relation reuses the captured anomaly directory and has
    no output payload or additional quota cost.  Its return value distinguishes a real write from an
    unavailable or exhausted diagnostic path; callers must never treat an
    attempted relation as evidence that it was persisted.
    """
    capture_dir = os.environ.get("SEEDSYNC_LFTP_PRIVATE_STATUS_FRAME_CAPTURE_DIR")
    if not capture_dir:
        return "unavailable"
    safe_predecessor = _safe_lftp_status_poll_correlation(predecessor_correlation)
    safe_current = _safe_lftp_status_poll_correlation(current_correlation)
    if safe_predecessor is None or safe_current is None or not _breadcrumb_effectively_enabled(
            trace, LFTP_STATUS_POLL_TRACE_CATEGORY, "debug"):
        return "unavailable"
    try:
        anomaly_path = _PRIVATE_STATUS_FRAME_ANOMALY_PATHS.get(safe_predecessor)
        if anomaly_path is None or os.path.dirname(anomaly_path) != capture_dir or not os.path.isdir(anomaly_path):
            return "unavailable"
        if not os.path.isdir(capture_dir):
            return "unavailable"
        now_ns = time.monotonic_ns()
        elapsed_ns = None
        if isinstance(predecessor_monotonic_time_ns, int) and predecessor_monotonic_time_ns >= 0:
            elapsed_ns = max(0, now_ns - predecessor_monotonic_time_ns)
        safe_observation = observation if isinstance(observation, dict) else {}
        drain_class = safe_observation.get("_pre_send_drain_class")
        if drain_class not in LFTP_STATUS_POLL_DRAIN_CLASSES:
            drain_class = "unknown"
        drain_bytes = safe_observation.get("_pre_send_drain_bytes")
        drain_lines = safe_observation.get("_pre_send_drain_lines")
        fresh_bytes = safe_observation.get("_pre_send_drain_fresh_bytes")
        fresh_lines = safe_observation.get("_pre_send_drain_fresh_lines")
        drain_termination = safe_observation.get("_pre_send_drain_termination")
        if drain_termination not in LFTP_STATUS_POLL_DRAIN_TERMINATIONS:
            drain_termination = "unknown"
        fresh_present = (
            "present" if type(fresh_bytes) is int and fresh_bytes > 0 else
            "none" if type(fresh_bytes) is int and fresh_bytes == 0 else
            "unknown"
        )
        quota_before = _PRIVATE_STATUS_FRAME_CAPTURE_REMAINING
        token = "{}-{}".format(
            hashlib.sha256((safe_predecessor + "|" + safe_current).encode("ascii")).hexdigest()[:16],
            secrets.token_hex(4),
        )
        capture_path = os.path.join(anomaly_path, "relation.json")
        temporary_path = os.path.join(anomaly_path, ".relation-{}.tmp".format(token))
        manifest = {
            "schema": "seedsync.lftp.private-status-relation.v1",
            "predecessor_correlation": safe_predecessor,
            "current_correlation": safe_current,
            "predecessor_monotonic_time_ns": predecessor_monotonic_time_ns
            if isinstance(predecessor_monotonic_time_ns, int) and predecessor_monotonic_time_ns >= 0
            else None,
            "current_monotonic_time_ns": now_ns,
            "monotonic_elapsed_ns": elapsed_ns,
            "process_alive": process_alive is True,
            "drain_class": drain_class,
            "drain_termination": drain_termination,
            "drain_byte_length_bucket": _lftp_trace_bytes_bucket(drain_bytes),
            "drain_line_count_bucket": _lftp_trace_count_bucket(drain_lines),
            "fresh_read_present": fresh_present,
            "fresh_read_byte_length_bucket": _lftp_trace_bytes_bucket(fresh_bytes),
            "fresh_read_line_count_bucket": _lftp_trace_count_bucket(fresh_lines),
            "fresh_read_queue_done": safe_observation.get(
                "_pre_send_drain_fresh_queue_done"
            ) is True,
            "fresh_read_job_or_progress": safe_observation.get(
                "_pre_send_drain_fresh_job_or_progress"
            ) is True,
            "fresh_read_command_echo": safe_observation.get(
                "_pre_send_drain_fresh_command_echo"
            ) is True,
            "fresh_read_prompt_match": safe_observation.get(
                "_pre_send_drain_fresh_prompt_match"
            ) is True,
            "fresh_read_prompt_or_echo": safe_observation.get(
                "_pre_send_drain_fresh_prompt_or_echo"
            ) is True,
            "fresh_read_error": safe_observation.get(
                "_pre_send_drain_fresh_error"
            ) is True,
            "capture_cap_bytes": _PRIVATE_STATUS_FRAME_CAPTURE_MAX_BYTES,
            "capture_quota_state": "reused_anomaly_slot",
            "capture_quota_remaining_before": quota_before,
            "capture_quota_remaining_after": quota_before,
        }
        if os.path.exists(capture_path):
            return "exhausted"
        manifest_fd = os.open(temporary_path,
                              os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            manifest_bytes = json.dumps(manifest, sort_keys=True).encode("utf-8")
            offset = 0
            while offset < len(manifest_bytes):
                written = os.write(manifest_fd, manifest_bytes[offset:])
                if written <= 0:
                    raise OSError("private relation manifest write made no progress")
                offset += written
        finally:
            os.close(manifest_fd)
        os.replace(temporary_path, capture_path)
        return "captured"
    except (OSError, TypeError, UnicodeError, ValueError):
        # Private relations must never affect PTY ownership or status behavior.
        return "unavailable"


def _lftp_boundary_byte_count(value: object) -> int:
    """Return a structural byte count without decoding status content."""
    if value is None:
        return 0
    if isinstance(value, bytes):
        return len(value)
    if isinstance(value, str):
        return len(value.encode("utf-8", "surrogateescape"))
    return -1


def _lftp_pty_trace_enabled(trace: object, level: str) -> bool:
    """PTY boundaries require their own explicit opt-in rule."""
    explicit = getattr(trace, "is_explicitly_configured", None)
    if not callable(explicit):
        return False
    try:
        return explicit(LFTP_PTY_TRACE_CATEGORY) is True and \
            _breadcrumb_effectively_enabled(trace, LFTP_PTY_TRACE_CATEGORY, level)
    except Exception:
        return False


def _lftp_diagnostic_exception_family(error: object) -> str:
    """Map known errors to the fixed privacy-safe diagnostic enum."""
    if isinstance(error, pexpect.exceptions.TIMEOUT):
        return "timeout"
    if isinstance(error, pexpect.exceptions.EOF):
        return "eof"
    if isinstance(error, OSError):
        return "os_error"
    if isinstance(error, LftpJobStatusParserError):
        return "parser"
    if isinstance(error, RuntimeError) or isinstance(error, LftpError):
        return "runtime"
    return "unknown"


def _record_lftp_pty_breadcrumb(trace: object, flow_id: object, phase: str, *,
                                readiness: str, send_mode: str, prompt_outcome: str,
                                process_alive: object, error: object = None) -> None:
    """Record a bounded PTY boundary; command bytes and content never leave this function."""
    safe_flow = _safe_lftp_pty_correlation(flow_id)
    if safe_flow is None or phase not in LFTP_PTY_TRACE_PHASES:
        return
    failure = prompt_outcome in {"send_error", "prompt_timeout", "process_eof", "runtime_error"}
    level = "warning" if failure else "debug"
    if not _lftp_pty_trace_enabled(trace, level):
        return
    try:
        recorder = getattr(trace, "record", None)
        if not callable(recorder):
            return
        details = {
            "schema": LFTP_PTY_TRACE_SCHEMA, "phase": phase,
            "pre_write_readiness": readiness if readiness in {"ready", "not_required", "unknown"} else "unknown",
            "send_mode": send_mode if send_mode in {"send", "sendline"} else "unknown",
            "prompt_outcome": prompt_outcome,
            "process_alive": process_alive is True,
        }
        if error is not None:
            details["exception_family"] = _lftp_diagnostic_exception_family(error)
        recorder("lftp", "lftp_pty_boundary", details, stage="lftp_pty_boundary",
           event_type="failure" if failure else "state_transition",
           category=LFTP_PTY_TRACE_CATEGORY, level=level, corr_id=safe_flow, flow_id=safe_flow,
           _coalesce_key=opaque_trace_correlation("lftp.pty|{}|{}|{}".format(safe_flow, phase, prompt_outcome)),
           trace_scope="flow")
    except Exception:
        return


def _record_lftp_command_breadcrumb(
        breadcrumb_trace: object,
        command_kind: object,
        phase: object,
        flow_id: object,
        *,
        process_alive: object,
        output: object = None,
        command_metrics: Optional[tuple[int, int, int]] = None,
) -> None:
    """Record the privacy-safe Queue/PTy boundary, never its command or output."""
    if command_kind not in LFTP_COMMAND_TRACE_KINDS or phase not in LFTP_COMMAND_TRACE_PHASES:
        return
    level = "warning" if phase in {"prompt_timeout", "process_eof", "backend_error"} else "debug"
    if not _breadcrumb_effectively_enabled(breadcrumb_trace, LFTP_COMMAND_TRACE_CATEGORY, level):
        return
    try:
        recorder = getattr(breadcrumb_trace, "record", None)
        if not callable(recorder):
            return
        safe_flow_id = _safe_lftp_queue_trace_flow(flow_id)
        output_text = "" if output is None else str(output)
        if not output_text:
            output_class = "empty"
        elif "Connecting..." in output_text:
            output_class = "connecting"
        elif _lftp_detect_errors_from_output(output_text):
            output_class = "backend_error"
        else:
            output_class = "other"
        corr_seed = safe_flow_id if safe_flow_id is not None else "{}:{}".format(command_kind, phase)
        argument_count, exclude_count, command_byte_length = command_metrics or (-1, -1, -1)
        recorder(
            "lftp",
            "lftp_command_boundary",
            {
                "schema": LFTP_COMMAND_TRACE_SCHEMA,
                # ``command_kind`` would be intentionally redacted by the
                # generic privacy sanitizer; this fixed transfer enum is safe.
                "transfer_kind": command_kind,
                "phase": phase,
                "process_alive": process_alive is True,
                "output_class": output_class,
                "argument_count_bucket": _lftp_trace_count_bucket(argument_count),
                "exclude_count_bucket": _lftp_trace_count_bucket(exclude_count),
                "exact_exclusion_count": exclude_count,
                # Do not use a ``command``-named key: the generic sanitizer
                # correctly treats that as command content rather than this safe bucket.
                "submission_byte_length_bucket": _lftp_trace_bytes_bucket(command_byte_length),
            },
            stage="lftp_command_boundary",
            event_type="failure" if level == "warning" else "state_transition",
            category=LFTP_COMMAND_TRACE_CATEGORY,
            level=level,
            corr_id="lftp-command:{}".format(opaque_trace_correlation(corr_seed)),
            flow_id=safe_flow_id,
            _coalesce_key=opaque_trace_correlation(
                "lftp.command|{}|{}|{}|{}".format(
                    safe_flow_id or "none", command_kind, phase, output_class,
                ),
            ),
            trace_scope="flow",
        )
    except Exception:
        # Diagnostics must not affect PTY ownership or transfer admission.
        return


def _record_lftp_status_poll_breadcrumb(
        breadcrumb_trace: object, correlation: object, phase: object, *,
        process_alive: object, output: object = None, failure_reason: object = None,
        status_count: object = None, healthy: object = None,
        exception: object = None, boundary: object = None,
        boundary_state: object = None,
        raw_before: object = None, retained: object = None,
        normalized: object = None, prompt_outcome: object = None,
        error_class: object = None, pre_send_drain_class: object = None,
        pre_send_drain_bytes: object = None,
        post_send_zero_timeout_expect_iterations: object = None,
        post_send_productive_count: object = None,
        post_send_no_progress_count: object = None,
        post_send_unknown_count: object = None,
        post_send_sleep_requested_ns: object = None,
        post_send_sleep_actual_ns: object = None,
        post_send_loop_elapsed_ns: object = None,
        post_send_buffer_progress: object = None,
        input_phase: object = None, parser_outcome: object = None, snapshot_disposition: object = None,
) -> None:
    """Record bounded PTY status phases without command, output, or path data.

    ``raw_before``, ``retained`` and ``normalized`` are sampled only as
    structural values.  The values themselves never enter the breadcrumb;
    this is intentionally a pre-collapse discriminator for prompt versus
    parser boundaries, not a second status-output transport.
    """
    safe_correlation = _safe_lftp_status_poll_correlation(correlation)
    if safe_correlation is None or phase not in LFTP_STATUS_POLL_TRACE_PHASES:
        return
    level = _lftp_status_poll_trace_level(breadcrumb_trace, phase, healthy)
    if not _breadcrumb_effectively_enabled(breadcrumb_trace, LFTP_STATUS_POLL_TRACE_CATEGORY, level):
        return
    try:
        if not isinstance(failure_reason, str) or failure_reason not in LFTP_STATUS_POLL_FAILURE_REASONS:
            failure_reason = "none"
        output_text = "" if output is None else str(output)
        if not output_text:
            output_class = "empty"
        elif "Connecting..." in output_text:
            output_class = "connecting"
        elif _lftp_detect_errors_from_output(output_text):
            output_class = "backend_error"
        else:
            output_class = "other"
        boundary = boundary if isinstance(boundary, str) and boundary in {
            "send", "read", "prompt", "parse", "health",
        } else {
            "submitted": "send",
            "jobs_read": "read",
            "prompt_ready": "prompt",
            "prompt_timeout": "prompt",
            "process_eof": "prompt",
            "command_error": "prompt",
            "backend_error": "read",
            "terminal_backlog": "read",
            "parse_started": "parse",
            "parse_complete": "parse",
            "parse_error": "parse",
            "health": "health",
        }.get(phase, "unknown")
        details = {
            "schema": LFTP_STATUS_POLL_TRACE_SCHEMA,
            "phase": phase,
            "boundary": boundary,
            "outcome": phase,
            "process_alive": process_alive if type(process_alive) is bool else None,
            "output_class": output_class,
            "read_buffer_byte_length_bucket": _lftp_trace_bytes_bucket(
                _lftp_trace_value_metrics(output_text)[0],
            ),
            "failure_reason": failure_reason,
            "status_count_bucket": _lftp_trace_count_bucket(status_count),
        }
        # Snapshot provenance belongs to the dedicated completion witness.
        # Adding it to every PTY phase evicts established boundary fields from
        # the collector's fixed 24-key envelope.
        if phase == "snapshot":
            details["snapshot_disposition"] = snapshot_disposition if snapshot_disposition in {"accepted", "epoch_rejected"} else None
            details["input_phase"] = input_phase if input_phase in {"primary", "connection_grace", "timeout_tail"} else "unknown"
            details["parser_outcome"] = parser_outcome if parser_outcome in LFTP_STATUS_PARSE_OUTCOMES else "not_attempted"
        raw_before_bytes, raw_before_lines = _lftp_trace_value_metrics(raw_before)
        retained_bytes, retained_lines = _lftp_trace_value_metrics(retained)
        normalized_value = output if normalized is None else normalized
        normalized_bytes, normalized_lines = _lftp_trace_value_metrics(normalized_value)
        details.update({
            "raw_before_byte_length_bucket": _lftp_trace_bytes_bucket(raw_before_bytes),
            "raw_before_line_count_bucket": _lftp_trace_count_bucket(raw_before_lines),
            "retained_byte_length_bucket": _lftp_trace_bytes_bucket(retained_bytes),
            "retained_line_count_bucket": _lftp_trace_count_bucket(retained_lines),
            "normalized_byte_length_bucket": _lftp_trace_bytes_bucket(normalized_bytes),
            "normalized_line_count_bucket": _lftp_trace_count_bucket(normalized_lines),
            "prompt_outcome": _lftp_status_prompt_outcome(phase, output, prompt_outcome),
            "error_class": _lftp_status_error_class(
                phase, failure_reason, exception, error_class,
            ),
            "pre_send_drain_class": _lftp_status_drain_class(
                pre_send_drain_class,
                (boundary_state or {}).get("pre_send_drain_queue_done")
                if isinstance(boundary_state, dict) else None,
                (boundary_state or {}).get("pre_send_drain_job_or_progress")
                if isinstance(boundary_state, dict) else None,
                (boundary_state or {}).get("pre_send_drain_prompt_or_echo")
                if isinstance(boundary_state, dict) else None,
                (boundary_state or {}).get("pre_send_drain_error")
                if isinstance(boundary_state, dict) else None,
                pre_send_drain_bytes,
            ),
            # The collector stamps the wall-clock ``created_ns`` on the
            # record; this explicit pair also helps callback/test recorders
            # that do not provide the collector's outer timestamp.
            "wall_time_ns": time.time_ns(),
        })
        if type(post_send_zero_timeout_expect_iterations) is int and \
                post_send_zero_timeout_expect_iterations >= 0:
            details["post_send_zero_timeout_expect_iterations"] = min(
                _LFTP_STATUS_POLL_METRIC_MAX,
                post_send_zero_timeout_expect_iterations,
            )
        if type(post_send_sleep_requested_ns) is int and post_send_sleep_requested_ns >= 0:
            details["post_send_sleep_requested_ns"] = min(
                _LFTP_STATUS_POLL_METRIC_MAX,
                post_send_sleep_requested_ns,
            )
        if type(post_send_sleep_actual_ns) is int and post_send_sleep_actual_ns >= 0:
            details["post_send_sleep_actual_ns"] = min(
                _LFTP_STATUS_POLL_METRIC_MAX,
                post_send_sleep_actual_ns,
            )
        for metric_name, metric_value in (
                ("post_send_productive_count", post_send_productive_count),
                ("post_send_no_progress_count", post_send_no_progress_count),
                ("post_send_unknown_count", post_send_unknown_count),
                ("post_send_loop_elapsed_ns", post_send_loop_elapsed_ns),
        ):
            if type(metric_value) is int and metric_value >= 0:
                details[metric_name] = min(_LFTP_STATUS_POLL_METRIC_MAX, metric_value)
        if post_send_buffer_progress is not None:
            details["post_send_buffer_progress"] = (
                post_send_buffer_progress
                if post_send_buffer_progress in LFTP_STATUS_POLL_BUFFER_PROGRESS
                else "unknown"
            )
        post_send_metric_details = {
            key: details.pop(key)
            for key in (
                "post_send_zero_timeout_expect_iterations",
                "post_send_productive_count",
                "post_send_no_progress_count",
                "post_send_unknown_count",
                "post_send_sleep_requested_ns",
                "post_send_sleep_actual_ns",
                "post_send_loop_elapsed_ns",
                "post_send_buffer_progress",
            )
            if key in details
        }
        if post_send_metric_details:
            # Keep the complete loop discriminator in one fixed nested map so
            # the collector's outer 24-key bound cannot evict later boundary
            # fields such as ``prompt_reached``.  The collector supports this
            # depth, and the private timeout manifest retains its separate
            # flat boundary payload.  Its outer timestamp is authoritative;
            # omit the redundant callback-only wall-clock pair here.
            details.pop("wall_time_ns", None)
            details["post_send_metrics"] = post_send_metric_details
        elif level == "info" and phase in {"jobs_read", "parse_complete"} and healthy is True:
            # Durable collectors stamp created_ns; leave room for healthy and
            # boundary fields in their bounded INFO envelope.
            details.pop("wall_time_ns", None)
        details["monotonic_time_ns"] = time.monotonic_ns()
        if isinstance(boundary_state, dict):
            details.update({key: value for key, value in boundary_state.items()
                            if key in {"prior_prompt", "send_admitted", "prompt_reached", "retained_before"}})
        if isinstance(healthy, bool):
            details["healthy"] = healthy
            if phase == "health":
                details["outcome"] = "healthy" if healthy else "unhealthy"
        if exception is not None:
            details["exception_family"] = _lftp_diagnostic_exception_family(exception)
        failure = phase in LFTP_STATUS_POLL_TRACE_FAILURE_PHASES or \
            (phase in {"health", "snapshot"} and healthy is False)
        recorder = getattr(breadcrumb_trace, "record", None)
        if not callable(recorder):
            return
        recorder(
            "lftp", "lftp_status_poll",
            details,
            stage="lftp_status_poll",
            event_type="failure" if failure else "state_transition",
            category=LFTP_STATUS_POLL_TRACE_CATEGORY,
            level=level,
            corr_id=safe_correlation,
            flow_id=safe_correlation,
            _coalesce_key=opaque_trace_correlation(
                "lftp.status|{}|{}|{}|{}|{}|{}|{}|{}".format(
                    safe_correlation, phase, output_class, failure_reason,
                    details.get("input_phase"), details.get("parser_outcome"), healthy, details.get("snapshot_disposition"),
                ),
            ),
            trace_scope="flow",
        )
    except Exception:
        # Diagnostics must not affect PTY ownership, status freshness, or transfer admission.
        return


def _record_lftp_mirror_terminal_evidence(
        trace: object, correlation: object, output: object, *, source: str,
        complete: bool, truncated_input: bool = False,
) -> Optional[dict[str, object]]:
    """Emit bounded per-mirror terminal facts without retaining status text."""
    safe_correlation = _safe_lftp_status_poll_correlation(correlation)
    if safe_correlation is None or source not in {"pre_send_drain", "post_command"} or \
            not _breadcrumb_effectively_enabled(trace, LFTP_STATUS_POLL_TRACE_CATEGORY, "debug"):
        return None
    try:
        text = output.decode("utf-8", "replace") if isinstance(output, bytes) else str(output or "")
        truncated = truncated_input or \
            len(text.encode("utf-8", "replace")) > _LFTP_MIRROR_TERMINAL_MAX_BYTES
        lines = text[:_LFTP_MIRROR_TERMINAL_MAX_BYTES].splitlines()
        count = 0
        candidate_count = 0
        for index, line in enumerate(lines):
            if re.match(r"\s*\[\d{1,9}\]\s+Done\s+\(", line):
                candidate_count = min(16, candidate_count + 1)
            match = re.fullmatch(r"\s*\[(\d{1,9})\]\s+Done\s+\(mirror(?:\s[^\r\n]*)?\)\s*", line)
            partial = re.match(r"\s*\[(\d{1,9})\]\s+Done\s+\(mirror(?:\s|\))", line)
            if not match and not partial:
                continue
            jobno = int((match or partial).group(1))
            final = []
            for item in lines[index + 1:]:
                if re.match(r"\s*\[\d+\]\s+", item):
                    break
                final.append(item.strip())
            total = next((re.fullmatch(
                r"Total:\s*(\d+)\s+director(?:y|ies),\s*(\d+)\s+files?,\s*(\d+)\s+symlinks?", item,
            ) for item in final if item.startswith("Total:")), None)
            error_match = next((re.fullmatch(r"(\d+) errors? detected", item) for item in final
                                if re.fullmatch(r"\d+ errors? detected", item)), None)
            final_complete = bool(match) and complete and not truncated and total is not None
            errors = int(error_match.group(1)) if error_match else (0 if final_complete else -1)
            job_correlation = "lftp-job:{}".format(
                opaque_trace_correlation("lftp.job.v1|{}|mirror".format(jobno)),
            ) if match else None
            details = {
                "schema": "lftp.mirror_terminal.v1", "source": source,
                "jobno": jobno, "job_type": "mirror",
                **({"job_correlation": job_correlation} if job_correlation is not None else {}),
                "result": "unknown" if not final_complete else ("error" if errors else "success"),
                "final_status_complete": final_complete,
                "directory_count": int(total.group(1)) if final_complete else -1,
                "file_count": int(total.group(2)) if final_complete else -1,
                "symlink_count": int(total.group(3)) if final_complete else -1,
                "error_count": errors,
            }
            _write_lftp_terminal_diagnostic_stderr(
                trace, safe_correlation, source, "mirror_terminal", details["result"],
                jobno=jobno, error_count=errors, truncated=truncated,
                complete=final_complete, job_correlation=job_correlation,
            )
            trace.record(
                "lftp", "lftp_mirror_terminal",
                {**details, "monotonic_time_ns": time.monotonic_ns()},
                stage="lftp_mirror_terminal", event_type="state_transition",
                category=LFTP_STATUS_POLL_TRACE_CATEGORY, level="debug",
                corr_id=safe_correlation, flow_id=safe_correlation, trace_scope="flow",
            )
            count += 1
            if count >= 16:
                break
        if truncated:
            _write_lftp_terminal_diagnostic_stderr(
                trace, safe_correlation, source, "evidence_lost", "unknown",
                truncated=True, complete=False,
            )
            trace.record(
                "lftp", "lftp_mirror_terminal_evidence_lost",
                {"schema": "lftp.mirror_terminal.v1", "source": source,
                 "job_id_known": False, "job_type": "unknown", "result": "unknown",
                 "final_status_complete": False, "evidence_lost": True,
                 "scan_cap_bytes": _LFTP_MIRROR_TERMINAL_MAX_BYTES,
                 "monotonic_time_ns": time.monotonic_ns()},
                stage="lftp_mirror_terminal", event_type="failure",
                category=LFTP_STATUS_POLL_TRACE_CATEGORY, level="debug",
                corr_id=safe_correlation, flow_id=safe_correlation, trace_scope="flow",
            )
        return {
            "mirror_done_count": min(16, count),
            "terminal_candidate_count": candidate_count,
            "scan_truncated": truncated,
            "scan_complete": complete and not truncated,
        }
    except Exception:
        return None


def _write_lftp_terminal_diagnostic_stderr(
        trace: object, correlation: str, source: str, event: str, result: str, *,
        jobno: int = -1, error_count: int = -1,
        terminal_seen: str = "unknown", truncated: bool = False,
        complete: bool = False, job_correlation: object = None,
        prior_parsed_job_set: str = "unknown",
) -> None:
    """Best-effort one-line Docker-log copy of sanitized terminal structure."""
    if source not in {"pre_send_drain", "post_command"} or event not in {
            "mirror_terminal", "evidence_lost", "empty_observation"} or result not in {
            "success", "error", "unknown"}:
        return
    safe_correlation = _safe_lftp_status_poll_correlation(correlation)
    if safe_correlation is None:
        return
    jobno = jobno if type(jobno) is int and 0 <= jobno <= 999999999 else -1
    error_count = error_count if type(error_count) is int and 0 <= error_count <= 999999999 else -1
    if terminal_seen not in {"yes", "no", "unknown"}:
        terminal_seen = "unknown"
    if not isinstance(job_correlation, str) or not re.fullmatch(
            r"lftp-job:[0-9a-f]{16}", job_correlation):
        job_correlation = "unknown"
    if prior_parsed_job_set not in {"nonempty", "empty", "unknown"}:
        prior_parsed_job_set = "unknown"
    line = (
        "seedsync_lftp_terminal corr={} source={} event={} result={} jobno={} job_corr={} "
        "errors={} terminal_seen={} prior_jobs={} truncated={} complete={}\n"
    ).format(
        safe_correlation, source, event, result, jobno, job_correlation,
        error_count, terminal_seen, prior_parsed_job_set,
        int(truncated is True), int(complete is True),
    ).encode("ascii")
    if len(line) > 320 or not _breadcrumb_effectively_enabled(
            trace, LFTP_STATUS_POLL_TRACE_CATEGORY, "debug"):
        return
    try:
        stderr_fd = sys.stderr.fileno()
        if stderr_fd not in select.select([], [stderr_fd], [], 0)[1]:
            return
        os.write(stderr_fd, line)
    except Exception:
        # Docker-log diagnostics must never stall or fail a status poll.
        return


def _record_lftp_empty_status_terminal_observation(
        trace: object, correlation: object, scan: object, *,
        healthy: bool, prompt_complete: bool, prior_parse_outcome: object,
) -> None:
    """Record only bounded terminal-like evidence accompanying an empty snapshot."""
    safe_correlation = _safe_lftp_status_poll_correlation(correlation)
    if safe_correlation is None or not isinstance(scan, dict):
        return
    prior_parse_outcome = prior_parse_outcome if prior_parse_outcome in LFTP_STATUS_PARSE_OUTCOMES else "unknown"
    if (prior_parse_outcome != "complete_success" and scan.get("terminal_candidate_count", 0) <= 0 and
            scan.get("scan_truncated") is not True) or \
            not _breadcrumb_effectively_enabled(trace, LFTP_STATUS_POLL_TRACE_CATEGORY, "debug"):
        return
    try:
        mirror_count = scan.get("mirror_done_count")
        scan_complete = scan.get("scan_complete") is True and prompt_complete is True and healthy is True
        terminal_seen = (
            "yes" if type(mirror_count) is int and mirror_count > 0 else
            "no" if scan_complete else "unknown"
        )
        _write_lftp_terminal_diagnostic_stderr(
            trace, safe_correlation, "post_command", "empty_observation", "unknown",
            terminal_seen=terminal_seen,
            truncated=scan.get("scan_truncated") is True, complete=scan_complete,
            prior_parsed_job_set=(
                "nonempty" if prior_parse_outcome == "complete_success" else
                "empty" if prior_parse_outcome == "blank_empty" else "unknown"
            ),
        )
        recorder = getattr(trace, "record", None)
        if not callable(recorder):
            return
        recorder(
            "lftp", "lftp_empty_status_terminal_observation",
            {"schema": "lftp.mirror_terminal.v1", "source": "post_command",
             "terminal_mirror_seen": terminal_seen,
             "mirror_done_count": mirror_count if type(mirror_count) is int else -1,
             "terminal_candidate_count": min(16, scan.get("terminal_candidate_count", 0)),
             "prior_parse_outcome": prior_parse_outcome,
             "prior_parsed_job_set": "nonempty" if prior_parse_outcome == "complete_success" else
             "empty" if prior_parse_outcome == "blank_empty" else "unknown",
             "observation_scope": "bounded_post_command_output",
             "scan_truncated": scan.get("scan_truncated") is True,
             "scan_complete": scan_complete, "prompt_complete": prompt_complete is True,
             "status_healthy": healthy is True, "monotonic_time_ns": time.monotonic_ns()},
            stage="lftp_empty_status_terminal_observation", event_type="state_transition",
            category=LFTP_STATUS_POLL_TRACE_CATEGORY, level="debug",
            corr_id=safe_correlation, flow_id=safe_correlation, trace_scope="flow",
        )
    except Exception:
        return


class _PathPair(Protocol):
    @property
    def id(self) -> str: ...
    @property
    def name(self) -> str: ...
    @property
    def remote_path(self) -> str: ...
    @property
    def local_path(self) -> str: ...


_STATUS_TERMINAL_FAILURE = "Lftp status terminal reported a backend error"


class LftpError(AppError):
    """
    Custom exception that describes the failure of the lftp command
    """
    def __init__(self, message: Any = ""):
        super().__init__(redact_sensitive_text("" if message is None else message))


class Lftp:
    """
    Lftp command utility
    """
    __SET_NUM_PARALLEL_FILES = "mirror:parallel-transfer-count"
    __SET_NUM_CONNECTIONS_PGET = "pget:default-n"
    __SET_NUM_CONNECTIONS_MIRROR = "mirror:use-pget-n"
    __SET_NUM_MAX_TOTAL_CONNECTIONS = "net:connection-limit"
    __SET_RATE_LIMIT = "net:limit-rate"
    __SET_NET_SOCKET_BUFFER = "net:socket-buffer"
    __SET_MIN_CHUNK_SIZE = "pget:min-chunk-size"
    __SET_PGET_SAVE_STATUS = "pget:save-status"
    __SET_NUM_PARALLEL_JOBS = "cmd:queue-parallel"
    __SET_MOVE_BACKGROUND_ON_EXIT = "cmd:move-background"
    __SET_COMMAND_AT_EXIT = "cmd:at-exit"
    __SET_USE_TEMP_FILE = "xfer:use-temp-file"
    __SET_TEMP_FILE_NAME = "xfer:temp-file-name"
    __SET_XFER_VERIFY = "xfer:verify"
    __SET_XFER_VERIFY_COMMAND = "xfer:verify-command"
    __SET_SFTP_AUTO_CONFIRM = "sftp:auto-confirm"
    __SET_SFTP_CONNECT_PROGRAM = "sftp:connect-program"
    __SET_SFTP_SET_PERMISSIONS = "sftp:set-permissions"
    __SET_FTP_SSL_FORCE = "ftp:ssl-force"
    __SET_FTP_SSL_PROTECT_DATA = "ftp:ssl-protect-data"
    __SET_SSL_VERIFY_CERTIFICATE = "ssl:verify-certificate"
    __SET_FTP_SSL_AUTH = "ftp:ssl-auth"
    __SET_FTP_PASSIVE_MODE = "ftp:passive-mode"
    __SET_CMD_SAVE_HISTORY = "cmd:save-rl-history"
    __SET_CMD_SAVE_CWD = "cmd:save-cwd-history"
    __INITIAL_PROMPT_PATTERN = r"lftp.*>[ \t]*"
    __PASSWORD_RESPONSE_PATTERN = r"(?im)^(?:password:|\S+@\S+'s password:)[ \t]*\Z"
    __PGET_STATUS_FILE_SUFFIX = ".lftp-pget-status"
    # Match MIRROR's two-chunk threshold with LFTP's default 1 MiB chunks.
    # A short PGET can finish with its initial unknown-size map still on disk.
    __fresh_get_limit = 2 * 1024 * 1024
    __LFTP_TEMP_FILE_SUFFIX = ".lftp"

    @staticmethod
    def __has_valid_umask() -> bool:
        umask_value = os.environ.get("UMASK", "")
        if not umask_value:
            return False

        return all(character in "01234567" for character in umask_value)

    @staticmethod
    def __decode_spawn_output(output: Any) -> str:
        if output is None or output is pexpect.EOF or output is pexpect.TIMEOUT:
            return ""
        if isinstance(output, bytes):
            return output.decode("utf8", "replace")
        return str(output)

    @staticmethod
    def __quote_command_argument(value: str) -> str:
        if any(ord(character) < 32 or ord(character) == 127 for character in value):
            raise LftpError("LFTP command arguments cannot contain control characters")
        escaped = value.replace("\\", "\\\\").replace("\"", "\\\"")
        return "\"{}\"".format(escaped)

    @staticmethod
    def __validate_password(password: Optional[str]) -> None:
        if password is not None and any(ord(character) < 32 or ord(character) == 127 for character in password):
            raise LftpError("LFTP password cannot contain control characters")

    @staticmethod
    def __endpoint_prompt_pattern(user: str, address: str) -> str:
        return r"lftp {}@{}:.*>[ \t]*".format(re.escape(user), re.escape(address))

    def __password_prompt_pattern(self, open_command: str) -> str:
        return (
            r"(?i)\A(?:[ \t]*{}\r\n(?:(?:\x1b\[\?2004[hl])+\r)?)?"
            r"(?:password:|\S+@\S+'s password:)[ \t]*\Z"
        ).format(re.escape(open_command))

    def __init__(self,
                 address: str,
                 port: int,
                 user: str,
                 password: Optional[str],
                 protocol: str = "sftp",
                 remote_ftp_port: Optional[int] = None,
                 ssl_verify_certificate: bool = False,
                 use_legacy_lftp_password_argv: bool = False):
        Lftp.__validate_password(password)
        self.__user = user
        self.__password = password
        self.__address = address
        self.__protocol = protocol.strip().lower()
        if self.__protocol not in ("sftp", "ftps"):
            raise ValueError("Invalid lftp protocol '{}': must be 'sftp' or 'ftps'".format(protocol))
        self.__scheme = "ftp" if self.__protocol == "ftps" else "sftp"
        self.__transfer_port = remote_ftp_port if self.__protocol == "ftps" and remote_ftp_port is not None else port
        self.__ssl_verify_certificate = ssl_verify_certificate
        self.__use_legacy_lftp_password_argv = use_legacy_lftp_password_argv
        self.__base_remote_dir_path = ""
        self.__base_local_dir_path = ""
        self.logger = logging.getLogger("Lftp")
        self.__expect_pattern = Lftp.__endpoint_prompt_pattern(self.__user, self.__address)
        self.__job_status_parser = LftpJobStatusParser()
        self.__timeout = 30  # in seconds
        self.__consecutive_status_errors = 0
        self.__path_pairs_by_id: Dict[str, Dict[str, str]] = {}
        self.__last_command_timed_out = False
        self.__response_pending = False
        self.__cancel_prompt: Optional[str] = None
        self.__status_timeout_predecessor_correlation: Optional[str] = None
        self.__status_timeout_predecessor_monotonic_time_ns: Optional[int] = None
        self.__last_status_poll_healthy = True
        # Per-poll diagnostic classification only; it is not transfer
        # authority, a cache, or a persisted lifecycle marker.
        self.__last_status_poll_failure_reason: Optional[str] = None
        self.__last_status_parse_outcome = "not_attempted"
        self.__last_incoming_recovery_status_observation: dict[str, object] | None = None
        self.__status_poll_needs_connection_grace = False
        self.__breadcrumb_trace: object = None

        self.__log_command_output = False
        self.__pending_error = None
        self.__last_transfer_issue: Optional[TransferIssue] = None

        spawn_env = os.environ.copy()
        spawn_env["COLUMNS"] = "10000"
        # Do not allow an ambient lftp variable to become a second credential channel.
        spawn_env.pop("LFTP_PASSWORD", None)
        args: list[str] = []
        password_in_argv = bool(self.__password) and self.__use_legacy_lftp_password_argv
        if password_in_argv:
            self.logger.warning(
                "Using legacy lftp password argv mode; the remote password is visible to same-host "
                "process inspection. Disable Lftp.use_legacy_lftp_password_argv after compatibility testing."
            )
            args = [
                "-p", str(self.__transfer_port),
                "-u", "{},{}".format(self.__user, self.__password if self.__password else ""),
                "{}://{}".format(self.__scheme, self.__address)
            ]
        if not self.__password:
            # Key/no-password auth must let lftp connect with its normal non-secret
            # user argv; `open --user` otherwise prompts for a password on lftp 4.9.
            args = [
                "-p", str(self.__transfer_port),
                "-u", "{},".format(self.__user),
                "{}://{}".format(self.__scheme, self.__address),
            ]
        # Echo must be disabled while pexpect creates the PTY.  Changing it after
        # lftp starts is too late: readline/background output can restore or use
        # the original terminal mode and splice control commands into status.
        self.__process = pexpect.spawn(
            "/usr/bin/lftp", args, env=spawn_env, dimensions=(24, 10000), echo=False
        )  # type: ignore[arg-type]
        try:
            if password_in_argv or not self.__password:
                try:
                    self.__process.expect(self.__expect_pattern)
                except pexpect.exceptions.TIMEOUT:
                    out = self.__decode_spawn_output(self.__process.before).strip()
                    if not self.__raise_lftp_error_for_ssh_host_key_prompt(out, "startup"):
                        raise
                self.__setup()
                self.__password = None
            else:
                self.__process.expect(Lftp.__INITIAL_PROMPT_PATTERN)
                self.__expect_pattern = Lftp.__INITIAL_PROMPT_PATTERN
                self.__setup()
                self.__connect_with_native_password_prompt()
        except Exception:
            self.__cleanup_failed_initialization()
            raise

    def __cleanup_failed_initialization(self) -> None:
        self.__clear_status_timeout_predecessor()
        self.__password = None
        try:
            if self.__process.isalive():
                self.__process.close(force=True)
        except (OSError, pexpect.exceptions.ExceptionPexpect):
            self.logger.warning("Unable to close lftp process after initialization failure")

    def __connect_with_native_password_prompt(self):
        """Open after protocol safeguards are set, answering a native password prompt without echo."""
        open_command = "open -p {} --user {} {}".format(
            self.__transfer_port,
            Lftp.__quote_command_argument(self.__user),
            Lftp.__quote_command_argument("{}://{}".format(self.__scheme, self.__address)),
        )
        self.__process.sendline(open_command)
        self.__expect_pattern = Lftp.__endpoint_prompt_pattern(self.__user, self.__address)
        try:
            match = self.__process.expect(
                [self.__password_prompt_pattern(open_command), self.__expect_pattern], timeout=self.__timeout
            )
        except pexpect.exceptions.TIMEOUT:
            out = self.__redact_password(self.__decode_spawn_output(self.__process.before).strip())
            if not self.__raise_lftp_error_for_ssh_host_key_prompt(out, "opening connection"):
                raise LftpError("Lftp process did not connect: {}".format(out))
            raise AssertionError("unreachable")
        except pexpect.exceptions.EOF:
            out = self.__redact_password(self.__decode_spawn_output(self.__process.before).strip())
            raise LftpError("Lftp process terminated while opening connection: {}".format(out))

        if match != 0:
            self.__password = None
            return
        if not self.__password:
            raise LftpError("Lftp requested a password but none is configured")

        password = self.__password
        try:
            # Spawn-time echo suppression is retained for the password response.
            # Do not toggle it here: the PTY's false baseline protects the secret
            # and also keeps later control commands out of status output.
            self.__process.sendline(password)
            match = self.__process.expect(
                [Lftp.__PASSWORD_RESPONSE_PATTERN, self.__expect_pattern], timeout=self.__timeout
            )
            if match == 0:
                raise LftpError("Lftp rejected the password")
        except pexpect.exceptions.TIMEOUT:
            out = self.__redact_password(self.__decode_spawn_output(self.__process.before).strip())
            if not self.__raise_lftp_error_for_ssh_host_key_prompt(out, "submitting password"):
                raise LftpError("Lftp process did not accept password: {}".format(out))
            raise AssertionError("unreachable")
        except pexpect.exceptions.EOF:
            out = self.__redact_password(self.__decode_spawn_output(self.__process.before).strip())
            raise LftpError("Lftp process terminated while submitting password: {}".format(out))
        finally:
            self.__password = None

    def __redact_password(self, value: str) -> str:
        redacted = redact_credentials(value)
        if self.__password:
            return redacted.replace(self.__password, "**REDACTED**")
        return redacted

    def set_verbose_logging(self, verbose: bool):
        self.__log_command_output = verbose

    def __setup(self):
        """
        Setup the lftp instance with default settings
        :return:
        """
        # Set to kill on exit to prevent a zombie process
        self.__set(Lftp.__SET_COMMAND_AT_EXIT, "\"kill all\"")
        # A prompt response is not a command, but disable lftp persistence before opening
        # the connection so no interactive state is written while credentials are in use.
        self.__set(Lftp.__SET_CMD_SAVE_HISTORY, "false")
        self.__set(Lftp.__SET_CMD_SAVE_CWD, "false")
        if self.__protocol == "ftps":
            self.__setup_ftps()
        else:
            self.__setup_sftp()
        # LFTP resumes segmented files from its last saved offsets. Killing a
        # running job does not flush them, so set the interval before it starts.
        self.__set(Lftp.__SET_PGET_SAVE_STATUS, "0.25")

    def __setup_sftp(self):
        # Auto-add server to known host file
        self.sftp_auto_confirm = True
        # A silent SSH greeting can strand a single pget range until LFTP's
        # network timeout. Bound only the stock connector's handshake, leaving
        # established transfers and custom connection programs untouched.
        default = 'set sftp:connect-program "ssh -a -x"'
        if default in self.__run_command("set -a | grep sftp:connect-program", require_prompt_ready=False).splitlines():
            self.sftp_connect_program = '"ssh -a -x -o ConnectTimeout=10"'
        # Let a valid explicit UMASK control downloaded file permissions.
        if Lftp.__has_valid_umask():
            self.__set(Lftp.__SET_SFTP_SET_PERMISSIONS, "false")

    def __setup_ftps(self):
        self.__set(Lftp.__SET_FTP_SSL_FORCE, "true")
        self.__set(Lftp.__SET_FTP_SSL_PROTECT_DATA, "true")
        self.__set(
            Lftp.__SET_SSL_VERIFY_CERTIFICATE,
            "true" if self.__ssl_verify_certificate else "false"
        )
        if not self.__ssl_verify_certificate:
            self.logger.warning(
                "FTPS TLS certificate verification is disabled; the connection is encrypted "
                "but not authenticated against man-in-the-middle attacks."
            )
        self.__set(Lftp.__SET_FTP_SSL_AUTH, "TLS")
        self.__set(Lftp.__SET_FTP_PASSIVE_MODE, "true")
        self.__verify_ftps_ssl_forced()

    def __verify_ftps_ssl_forced(self):
        try:
            ssl_force = Lftp.__to_bool(self.__get(Lftp.__SET_FTP_SSL_FORCE))
        except LftpError as e:
            raise LftpError("FTPS fail-closed check could not read ftp:ssl-force: {}".format(e)) from e
        if not ssl_force:
            raise LftpError(
                "FTPS fail-closed check failed: ftp:ssl-force is not enabled; "
                "refusing to transfer over cleartext FTP"
            )

    @staticmethod
    def with_check_process(
        method: Callable[Concatenate["Lftp", _P], _R]
    ) -> Callable[Concatenate["Lftp", _P], _R]:
        """
        Decorator that checks for a valid process before executing
        the decorated method
        :param method:
        :return:
        """
        @wraps(method)
        def wrapper(inst: "Lftp", *args: _P.args, **kwargs: _P.kwargs) -> _R:
            alive_before = inst.__process.isalive()
            if not alive_before:
                inst.__clear_status_timeout_predecessor()
                _incoming_recovery_child_record(
                    kwargs.get("diagnostic_recorder"), inst.__process,
                    phase="precheck", alive_before=alive_before,
                    command_kind="status" if kwargs.get("status_poll") is True else "queue",
                    command_outcome="unknown" if kwargs.get("status_poll") is True else "error",
                )
                raise LftpError("lftp process is not running")
            return method(inst, *args, **kwargs)
        return wrapper

    def set_base_logger(self, base_logger: logging.Logger):
        self.logger = base_logger.getChild("Lftp")
        self.__job_status_parser.set_base_logger(self.logger)

    def set_breadcrumb_trace(self, breadcrumb_trace: object) -> None:
        """Set the shared emitter used for bounded Queue sidecar diagnostics."""
        self.__clear_status_timeout_predecessor()
        self.__breadcrumb_trace = breadcrumb_trace

    def __clear_status_timeout_predecessor(self) -> None:
        self.__status_timeout_predecessor_correlation = None
        self.__status_timeout_predecessor_monotonic_time_ns = None

    def __remember_status_timeout_predecessor(self, correlation: object, captured: object) -> None:
        if captured is not True or self.__last_command_timed_out is not True:
            return
        safe_correlation = _safe_lftp_status_poll_correlation(correlation)
        if safe_correlation is None:
            return
        # The cleared parser input is not proof of an empty or idle queue;
        # retain only an opaque diagnostic predecessor after private capture.
        self.__status_timeout_predecessor_correlation = safe_correlation
        self.__status_timeout_predecessor_monotonic_time_ns = time.monotonic_ns()

    def __consume_status_timeout_predecessor(self, current_correlation: object) -> None:
        predecessor = getattr(self, "_Lftp__status_timeout_predecessor_correlation", None)
        predecessor_time_ns = getattr(self, "_Lftp__status_timeout_predecessor_monotonic_time_ns", None)
        self.__clear_status_timeout_predecessor()
        if predecessor is None:
            return
        safe_current = _safe_lftp_status_poll_correlation(current_correlation)
        if safe_current is None:
            return
        try:
            process_alive = self.__process.isalive()
        except Exception:
            process_alive = None
        observation = getattr(self, "_Lftp__last_incoming_recovery_status_observation", None)
        # Predecessor linkage is diagnostics-only and never participates in
        # parser, authority, retry, timeout, or Queue decisions.
        try:
            _lftp_private_status_relation_capture(
                predecessor, safe_current, predecessor_time_ns, observation,
                process_alive, getattr(self, "_Lftp__breadcrumb_trace", None),
            )
        except Exception:
            return

    def set_base_remote_dir_path(self, base_remote_dir_path: str):
        self.__base_remote_dir_path = base_remote_dir_path

    def set_base_local_dir_path(self, base_local_dir_path: str):
        self.__base_local_dir_path = base_local_dir_path

    def set_path_pairs(self, path_pairs: Iterable[_PathPair]):
        self.__path_pairs_by_id = {
            pair.id: {
                "name": pair.name,
                "remote_path": pair.remote_path,
                "local_path": pair.local_path
            } for pair in path_pairs
        }

    def raise_pending_error(self):
        """
        Raise any pending errors
        Errors show up late after a command is executed
        This method raises any errors that were detected while executing the next command
        :return:
        """
        if self.__pending_error:
            error = self.__pending_error
            self.__pending_error = None
            raise LftpError(error)

    @staticmethod
    def __detect_ssh_host_key_prompt(out: str) -> bool:
        prompt_fragments = [
            "The authenticity of host ",
            "Are you sure you want to continue connecting (yes/no",
        ]
        return any(fragment in out for fragment in prompt_fragments)

    def __raise_lftp_error_for_ssh_host_key_prompt(self, out: str, context: str) -> bool:
        if self.__detect_ssh_host_key_prompt(out):
            error = "Lftp stalled on SSH host-key prompt during {}: {}".format(context, out)
            self.logger.error(error)
            raise LftpError(error)
        return False

    @staticmethod
    def __normalize_output(out: str) -> str:
        # lftp in an interactive PTY can leak bracketed-paste toggle lines into command output.
        bracketed_paste_toggle_lines = {
            "\x1b[?2004h",
            "\x1b[?2004l",
        }
        lines = [
            line for line in out.splitlines()
            if line.strip() not in bracketed_paste_toggle_lines
        ]
        return "\n".join(lines).strip()

    def __ensure_prompt_ready(self, context: str):
        try:
            self.__process.expect(self.__expect_pattern, timeout=1)
        except pexpect.exceptions.TIMEOUT:
            out = self.__normalize_output(self.__decode_spawn_output(self.__process.before))
            if not self.__raise_lftp_error_for_ssh_host_key_prompt(out, context):
                self.__process.sendline()
                try:
                    self.__process.expect(self.__expect_pattern, timeout=3)
                except pexpect.exceptions.TIMEOUT:
                    retry_out = self.__normalize_output(self.__decode_spawn_output(self.__process.before))
                    if not self.__raise_lftp_error_for_ssh_host_key_prompt(retry_out, context):
                        self.logger.warning("Lftp timeout exception")
                        raise LftpError("Lftp process is not ready for {}: {}".format(context, retry_out))
                except pexpect.exceptions.EOF:
                    retry_out = self.__normalize_output(self.__decode_spawn_output(self.__process.before))
                    self.logger.error("Lftp process died unexpectedly (EOF) before {}".format(context))
                    raise LftpError("Lftp process terminated before {}: {}".format(context, retry_out))
        except pexpect.exceptions.EOF:
            out = self.__normalize_output(self.__decode_spawn_output(self.__process.before))
            self.logger.error("Lftp process died unexpectedly (EOF) before {}".format(context))
            raise LftpError("Lftp process terminated before {}: {}".format(context, out))

    def __drain_status_poll_terminal(self, diagnostic_enabled: bool = False,
                                     correlation: object = None) -> Optional[str]:
        """Discard stale PTY output before one authoritative status command.

        The single LFTP executor is the only reader.  A background mirror can
        otherwise fill its terminal between polls; pexpect then searches a
        retained prompt before it reads output produced by the new ``jobs -v``.
        Drain only from the existing owner, with a fixed per-poll cap.  A cap
        result is intentionally unhealthy and sends no command; the next
        scheduled poll resumes draining the same terminal rather than spinning.
        """
        process = self.__process
        remaining = STATUS_POLL_TERMINAL_DRAIN_MAX_BYTES
        evidence_tail = ""
        saw_backend_error = False
        saw_host_key_prompt = False
        saw_queue_done = False
        saw_job_or_progress = False
        saw_prompt_or_echo = False
        drained_byte_count = 0
        drained_line_count = 0
        retained_byte_count = 0
        retained_line_count = 0
        fresh_byte_count = 0
        fresh_line_count = 0
        # Pexpect replays retained ``_buffer`` before fresh PTY reads; retained-only drains
        # cannot evidence late tails; fresh bytes/markers do not prove a complete response or transfer progress.
        # The predecessor-to-next-drain link is diagnostic-only/unknown without a fresh read.
        fresh_evidence_tail = ""
        fresh_saw_queue_done = False
        fresh_saw_job_or_progress = False
        fresh_saw_command_echo = False
        fresh_saw_prompt_match = False
        fresh_saw_prompt_or_echo = False
        fresh_saw_error = False
        mirror_evidence = ""
        mirror_evidence_truncated = False
        saw_source_read_denied = False
        mirror_evidence_enabled = _safe_lftp_status_poll_correlation(correlation) is not None and \
            _breadcrumb_effectively_enabled(
                getattr(self, "_Lftp__breadcrumb_trace", None),
                LFTP_STATUS_POLL_TRACE_CATEGORY, "debug",
            )

        def observe(value: object, *, fresh: bool = False) -> None:
            nonlocal saw_source_read_denied
            nonlocal evidence_tail, fresh_evidence_tail, mirror_evidence, mirror_evidence_truncated, saw_backend_error, saw_host_key_prompt, saw_queue_done, \
                saw_job_or_progress, saw_prompt_or_echo, drained_byte_count, drained_line_count, \
                retained_byte_count, retained_line_count, fresh_byte_count, fresh_line_count, \
                fresh_saw_queue_done, fresh_saw_job_or_progress, fresh_saw_command_echo, \
                fresh_saw_prompt_match, fresh_saw_prompt_or_echo, fresh_saw_error
            if not isinstance(value, (str, bytes)):
                return
            text = self.__decode_spawn_output(value)
            if mirror_evidence_enabled and len(mirror_evidence) < _LFTP_MIRROR_TERMINAL_MAX_BYTES:
                remaining_evidence = _LFTP_MIRROR_TERMINAL_MAX_BYTES - len(mirror_evidence)
                mirror_evidence += text[:remaining_evidence]
                mirror_evidence_truncated = mirror_evidence_truncated or len(text) > remaining_evidence
            elif mirror_evidence_enabled and text:
                mirror_evidence_truncated = True
            # Detect first so a known marker at the head of a large chunk is
            # not hidden by the bounded cross-chunk tail retained below.
            combined = evidence_tail + text
            saw_host_key_prompt = saw_host_key_prompt or self.__detect_ssh_host_key_prompt(combined)
            saw_backend_error = saw_backend_error or self.__detect_errors_from_output(combined)
            saw_source_read_denied = saw_source_read_denied or _SOURCE_READ_DENIED.search(combined) is not None
            # Keep only enough private in-memory context to recognize an
            # existing error across a chunk boundary.  Never log this output.
            evidence_tail = combined[-1024:]
            if not diagnostic_enabled:
                return
            try:
                byte_count = len(text.encode("utf-8", "surrogateescape"))
            except UnicodeEncodeError:
                byte_count = -1
            line_count = _lftp_trace_line_count(text)
            if byte_count < 0:
                drained_byte_count = -1
                if fresh:
                    fresh_byte_count = -1
                else:
                    retained_byte_count = -1
            else:
                if drained_byte_count >= 0:
                    drained_byte_count += byte_count
                if fresh:
                    if fresh_byte_count >= 0:
                        fresh_byte_count += byte_count
                else:
                    if retained_byte_count >= 0:
                        retained_byte_count += byte_count
            if line_count < 0:
                drained_line_count = -1
                if fresh:
                    fresh_line_count = -1
                else:
                    retained_line_count = -1
            else:
                if drained_line_count >= 0:
                    drained_line_count = min(257, drained_line_count + line_count)
                if fresh:
                    if fresh_line_count >= 0:
                        fresh_line_count = min(257, fresh_line_count + line_count)
                else:
                    if retained_line_count >= 0:
                        retained_line_count = min(257, retained_line_count + line_count)
            lines = [line.strip() for line in combined.splitlines() if line.strip()]
            saw_queue_done = saw_queue_done or any(
                re.match(r"^\[\d+\]\s+Done\s+\(queue\s+\(", line) for line in lines
            )
            saw_job_or_progress = saw_job_or_progress or any(
                re.match(r"^\[\d+\]\s+(?:mirror|pget|get|put)\b", line) or
                re.search(r"\b\d+/\d+\s+\(\d+%\)", line) for line in lines
            )
            saw_prompt_or_echo = saw_prompt_or_echo or "jobs -v" in combined or bool(
                re.search(self.__expect_pattern, combined)
            )
            if fresh:
                fresh_combined = fresh_evidence_tail + text
                fresh_saw_queue_done = fresh_saw_queue_done or any(
                    re.match(r"^\[\d+\]\s+Done\s+\(queue\s+\(", line)
                    for line in [line.strip() for line in fresh_combined.splitlines() if line.strip()]
                )
                fresh_saw_job_or_progress = fresh_saw_job_or_progress or any(
                    re.match(r"^\[\d+\]\s+(?:mirror|pget|get|put)\b", line) or
                    re.search(r"\b\d+/\d+\s+\(\d+%\)", line)
                    for line in [line.strip() for line in fresh_combined.splitlines() if line.strip()]
                )
                fresh_command_echo = "jobs -v" in fresh_combined
                fresh_prompt_match = bool(re.search(self.__expect_pattern, fresh_combined))
                fresh_saw_command_echo = fresh_saw_command_echo or fresh_command_echo
                fresh_saw_prompt_match = fresh_saw_prompt_match or fresh_prompt_match
                fresh_saw_prompt_or_echo = fresh_saw_prompt_or_echo or fresh_command_echo or fresh_prompt_match
                fresh_saw_error = fresh_saw_error or self.__detect_errors_from_output(fresh_combined) or \
                    self.__detect_ssh_host_key_prompt(fresh_combined)
                fresh_evidence_tail = fresh_combined[-1024:]

        def finish(failure: Optional[str], termination: Optional[str] = None) -> Optional[str]:
            if mirror_evidence_enabled:
                _record_lftp_mirror_terminal_evidence(
                    getattr(self, "_Lftp__breadcrumb_trace", None), correlation, mirror_evidence,
                    source="pre_send_drain",
                    complete=False,
                    truncated_input=mirror_evidence_truncated,
                )
            if diagnostic_enabled:
                observation = getattr(self, "_Lftp__last_incoming_recovery_status_observation", None)
                observation = dict(observation) if isinstance(observation, dict) else {}
                previous_bytes = observation.get("_pre_send_drain_bytes", 0)
                total_bytes = previous_bytes + drained_byte_count \
                    if type(previous_bytes) is int and previous_bytes >= 0 and drained_byte_count >= 0 else -1
                previous_lines = observation.get("_pre_send_drain_lines", 0)
                total_lines = previous_lines + drained_line_count \
                    if type(previous_lines) is int and previous_lines >= 0 and drained_line_count >= 0 else -1
                previous_retained_bytes = observation.get("_pre_send_drain_retained_bytes", 0)
                total_retained_bytes = previous_retained_bytes + retained_byte_count \
                    if type(previous_retained_bytes) is int and previous_retained_bytes >= 0 and \
                    retained_byte_count >= 0 else -1
                previous_retained_lines = observation.get("_pre_send_drain_retained_lines", 0)
                total_retained_lines = previous_retained_lines + retained_line_count \
                    if type(previous_retained_lines) is int and previous_retained_lines >= 0 and \
                    retained_line_count >= 0 else -1
                previous_fresh_bytes = observation.get("_pre_send_drain_fresh_bytes", 0)
                total_fresh_bytes = previous_fresh_bytes + fresh_byte_count \
                    if type(previous_fresh_bytes) is int and previous_fresh_bytes >= 0 and \
                    fresh_byte_count >= 0 else -1
                previous_fresh_lines = observation.get("_pre_send_drain_fresh_lines", 0)
                total_fresh_lines = previous_fresh_lines + fresh_line_count \
                    if type(previous_fresh_lines) is int and previous_fresh_lines >= 0 and \
                    fresh_line_count >= 0 else -1
                queue_done = bool(observation.get("_pre_send_drain_queue_done")) or saw_queue_done
                job_or_progress = bool(observation.get("_pre_send_drain_job_or_progress")) or saw_job_or_progress
                prompt_or_echo = bool(observation.get("_pre_send_drain_prompt_or_echo")) or saw_prompt_or_echo
                drain_error = bool(observation.get("_pre_send_drain_error")) or \
                    saw_backend_error or saw_host_key_prompt
                fresh_queue_done = bool(observation.get("_pre_send_drain_fresh_queue_done")) or \
                    fresh_saw_queue_done
                fresh_job_or_progress = bool(observation.get("_pre_send_drain_fresh_job_or_progress")) or \
                    fresh_saw_job_or_progress
                fresh_command_echo = bool(observation.get("_pre_send_drain_fresh_command_echo")) or \
                    fresh_saw_command_echo
                fresh_prompt_match = bool(observation.get("_pre_send_drain_fresh_prompt_match")) or \
                    fresh_saw_prompt_match
                fresh_prompt_or_echo = bool(observation.get("_pre_send_drain_fresh_prompt_or_echo")) or \
                    fresh_saw_prompt_or_echo or fresh_command_echo or fresh_prompt_match
                fresh_error = bool(observation.get("_pre_send_drain_fresh_error")) or fresh_saw_error
                drain_class = _lftp_status_drain_class(
                    None, queue_done, job_or_progress, prompt_or_echo,
                    drain_error, total_bytes,
                )
                if failure == "eof":
                    drain_class = "eof"
                elif failure == "terminal_backlog":
                    drain_class = "terminal_backlog"
                elif failure == "command_error" and drain_class == "empty":
                    drain_class = "error"
                drain_termination = (
                    termination if termination in LFTP_STATUS_POLL_DRAIN_TERMINATIONS else
                    "unknown"
                )
                observation.update({
                    "_pre_send_drain_bytes": total_bytes,
                    "_pre_send_drain_lines": total_lines,
                    "_pre_send_drain_retained_bytes": total_retained_bytes,
                    "_pre_send_drain_retained_lines": total_retained_lines,
                    "_pre_send_drain_fresh_bytes": total_fresh_bytes,
                    "_pre_send_drain_fresh_lines": total_fresh_lines,
                    "_pre_send_drain_queue_done": queue_done,
                    "_pre_send_drain_job_or_progress": job_or_progress,
                    "_pre_send_drain_prompt_or_echo": prompt_or_echo,
                    "_pre_send_drain_error": drain_error,
                    "_pre_send_drain_fresh_queue_done": fresh_queue_done,
                    "_pre_send_drain_fresh_job_or_progress": fresh_job_or_progress,
                    "_pre_send_drain_fresh_command_echo": fresh_command_echo,
                    "_pre_send_drain_fresh_prompt_match": fresh_prompt_match,
                    "_pre_send_drain_fresh_prompt_or_echo": fresh_prompt_or_echo,
                    "_pre_send_drain_fresh_error": fresh_error,
                    "_pre_send_drain_class": drain_class,
                    "_pre_send_drain_termination": drain_termination,
                })
                self.__last_incoming_recovery_status_observation = observation
            return failure

        def terminal_error() -> Optional[str]:
            if saw_host_key_prompt:
                self.__pending_error = _STATUS_TERMINAL_FAILURE
                return "command_error"
            if saw_backend_error:
                # Keep the established redacted pending-error contract even
                # though this boundary intentionally discards the raw frame.
                self.logger.error(_STATUS_TERMINAL_FAILURE)
                self.__pending_error = _STATUS_TERMINAL_FAILURE
                if saw_source_read_denied:
                    self.__record_source_read_denied()
                return "command_error"
            return None

        def needs_source_error_tail() -> bool:
            if saw_host_key_prompt or not saw_backend_error or saw_source_read_denied:
                return False
            match = _SOURCE_FAILURE_TAIL.search(evidence_tail)
            return match is not None and " Permission denied".startswith(match.group(1))

        def replace_retained(value: Union[str, bytes]) -> None:
            """Keep pexpect's public and private retained input state aligned."""
            buffer_type = self.__process.buffer_type
            buffer = buffer_type()
            buffer.write(value)
            self.__process._buffer = buffer
            before = buffer_type()
            before.write(value)
            self.__process._before = before

        # ``expect`` searches its retained buffer before it reads the PTY.
        # Preserve ``before``: a prior timed status poll deliberately keeps a
        # partial Connecting/error response there for the existing recovery
        # path.  A matched prompt is retained in ``after`` and trailing output
        # in ``buffer``, so drain only that stale boundary plus the PTY fd.
        retained = getattr(process, "_buffer", None)
        buffered = retained.getvalue() if hasattr(retained, "getvalue") else ""
        if isinstance(buffered, (str, bytes)):
            consumed = buffered[:remaining]
            observe(consumed, fresh=False)
            remaining -= len(consumed)
            replace_retained(buffered[len(consumed):])
        else:
            replace_retained(process.buffer_type().getvalue())
        process.after = None
        if not needs_source_error_tail() and terminal_error() is not None:
            return finish("command_error", "command_error")
        if remaining <= 0:
            failure = terminal_error() or "terminal_backlog"
            return finish(failure, failure)

        while remaining > 0:
            try:
                chunk = process.read_nonblocking(
                    size=min(STATUS_POLL_TERMINAL_DRAIN_READ_BYTES, remaining), timeout=0,
                )
            except pexpect.exceptions.TIMEOUT:
                # A nonblocking read timeout only means no byte arrived during
                # this bounded drain; echo without a prompt is not proof of a
                # prompt mismatch.
                return finish(terminal_error(), "quiet_timeout")
            except pexpect.exceptions.EOF:
                return finish(terminal_error() or "eof", "eof")
            if not isinstance(chunk, (str, bytes)) or not chunk:
                return finish(terminal_error(), "empty_read")
            observe(chunk, fresh=True)
            remaining -= len(chunk)
            if needs_source_error_tail():
                continue
            error = terminal_error()
            if error is not None:
                return finish(error, "command_error")
        # Cap exhaustion proves only that this bounded drain ended at its
        # safety limit; it is not proof of root backpressure.
        failure = terminal_error() or "terminal_backlog"
        return finish(failure, failure)

    def __expect_owned_prompt(self, timeout: int | float) -> None:
        # A late cancellation must retire at its own acknowledgement, not
        # at a stray prompt left by the preceding command.
        marker = getattr(self, "_Lftp__cancel_prompt", None)
        if marker is not None:
            deadline = time.monotonic() + timeout
            self.__process.expect(marker, timeout=timeout)
            self.__cancel_prompt = None
            self.__check_cancel_output()
            timeout = max(0.0, deadline - time.monotonic())
        self.__process.expect(self.__expect_pattern, timeout=timeout)
        self.__response_pending = False
        if marker is not None:
            self.__check_cancel_output()

    def __check_cancel_output(self) -> None:
        reply = self.__normalize_output(self.__decode_spawn_output(self.__process.before))
        if self.__detect_ssh_host_key_prompt(reply) or self.__detect_errors_from_output(reply):
            self.__pending_error = _STATUS_TERMINAL_FAILURE
            if _SOURCE_READ_DENIED.search(reply):
                self.__record_source_read_denied()
            raise LftpError(self.__pending_error)

    @with_check_process
    def __run_command(self,
                      command: str,
                      timeout_seconds: float | None = None,
                      require_prompt_ready: bool = True,
                      status_poll: bool = False,
                      low_latency: bool = False,
                      trace_command_kind: Optional[str] = None,
                      trace_flow_id: Optional[str] = None,
                      trace_command_metrics: Optional[tuple[int, int, int]] = None,
                      trace_status_poll_correlation: Optional[str] = None,
                      trace_pty_correlation: Optional[str] = None,
                      diagnostic_recorder: object = None) -> str:
        self.__last_command_timed_out = False
        if not status_poll:
            self.__clear_status_timeout_predecessor()
        restore_delaybeforesend = None
        restore_delayafterread = None
        out = ""
        status_poll_timeout_seconds = None
        synchronized_response = False
        synchronization_deadline = None
        queue_command = command.startswith("queue ")
        log_command_output = self.__log_command_output and not status_poll
        command_trace_enabled = trace_command_kind in LFTP_COMMAND_TRACE_KINDS
        safe_status_poll_correlation = _safe_lftp_status_poll_correlation(trace_status_poll_correlation)
        pty_trace = getattr(self, "_Lftp__breadcrumb_trace", None)
        pty_flow_id = _safe_lftp_pty_correlation(trace_pty_correlation)
        status_trace_enabled = safe_status_poll_correlation is not None and (
            _breadcrumb_effectively_enabled(pty_trace, LFTP_STATUS_POLL_TRACE_CATEGORY, "debug") or
            _breadcrumb_effectively_enabled(pty_trace, LFTP_STATUS_POLL_TRACE_CATEGORY, "info") or
            _breadcrumb_effectively_enabled(pty_trace, LFTP_STATUS_POLL_TRACE_CATEGORY, "warning")
        )
        status_metrics_enabled = safe_status_poll_correlation is not None and \
            _breadcrumb_effectively_enabled(pty_trace, LFTP_STATUS_POLL_TRACE_CATEGORY, "debug")
        status_boundary = {
            "raw_before": None,
            "retained": None,
            "normalized": None,
            "prompt_outcome": None,
            "error_class": None,
            "pre_send_drain_class": None,
            "pre_send_drain_bytes": None,
            "post_send_zero_timeout_expect_iterations": None,
            "post_send_productive_count": None,
            "post_send_no_progress_count": None,
            "post_send_unknown_count": None,
            "post_send_sleep_requested_ns": None,
            "post_send_sleep_actual_ns": None,
            "post_send_loop_elapsed_ns": None,
            "post_send_buffer_progress": None,
        }
        if status_trace_enabled:
            status_boundary["raw_before"], status_boundary["retained"] = \
                _lftp_status_boundary_values(self.__process)
        diagnostic_started_at = time.monotonic() if callable(diagnostic_recorder) else None
        diagnostic_recorded = False
        try:
            diagnostic_alive_before = self.__process.isalive() if diagnostic_started_at is not None else None
        except Exception:
            diagnostic_alive_before = None

        def record_diagnostic_child(
                error: object = None, classification: str = "unknown", phase: str = "unknown",
                command_outcome: str = "unknown",
        ) -> None:
            nonlocal diagnostic_recorded
            if not status_poll and diagnostic_recorded:
                return
            if not status_poll:
                diagnostic_recorded = True
            _incoming_recovery_child_record(
                diagnostic_recorder, self.__process, error, classification,
                phase=phase, started_at=diagnostic_started_at,
                alive_before=diagnostic_alive_before,
                command_kind="status" if status_poll else "queue",
                command_outcome=command_outcome,
            )

        pty_debug_enabled = pty_flow_id is not None and _lftp_pty_trace_enabled(pty_trace, "debug")
        pty_warning_enabled = pty_flow_id is not None and _lftp_pty_trace_enabled(pty_trace, "warning")
        pty_readiness = "not_required" if not require_prompt_ready else "unknown"
        pty_send_mode = "send" if status_poll else "sendline"

        def record_pty_trace(phase: str, outcome: str = "not_attempted", error: object = None) -> None:
            if pty_flow_id is None or not (pty_debug_enabled or pty_warning_enabled):
                return
            try:
                alive = self.__process.isalive()
            except Exception:
                alive = False
            _record_lftp_pty_breadcrumb(
                pty_trace, pty_flow_id, phase, readiness=pty_readiness, send_mode=pty_send_mode,
                prompt_outcome=outcome, process_alive=alive, error=error,
            )

        def record_command_trace(phase: str, output: object = None) -> None:
            if not command_trace_enabled:
                return
            try:
                process_alive = self.__process.isalive()
            except Exception:
                process_alive = False
            _record_lftp_command_breadcrumb(
                getattr(self, "_Lftp__breadcrumb_trace", None), trace_command_kind,
                phase, trace_flow_id, process_alive=process_alive, output=output,
                command_metrics=trace_command_metrics,
            )

        def record_status_trace(phase: str, output: object = None,
                                failure_reason: object = None, status_count: object = None,
                                exception: object = None, healthy: object = None,
                                boundary: object = None, boundary_state: object = None,
                                prompt_outcome: object = None, error_class: object = None) -> None:
            if safe_status_poll_correlation is None:
                return
            trace = getattr(self, "_Lftp__breadcrumb_trace", None)
            level = _lftp_status_poll_trace_level(trace, phase, healthy)
            if not _breadcrumb_effectively_enabled(trace, LFTP_STATUS_POLL_TRACE_CATEGORY, level):
                return
            try:
                process_alive = self.__process.isalive()
            except Exception:
                process_alive = False
            _record_lftp_status_poll_breadcrumb(
                trace, safe_status_poll_correlation, phase,
                process_alive=process_alive, output=output, failure_reason=failure_reason,
                status_count=status_count, exception=exception, healthy=healthy,
                boundary=boundary, boundary_state=boundary_state,
                raw_before=status_boundary.get("raw_before"),
                retained=status_boundary.get("retained"),
                normalized=status_boundary.get("normalized"),
                prompt_outcome=(status_boundary.get("prompt_outcome")
                                if prompt_outcome is None else prompt_outcome),
                error_class=(status_boundary.get("error_class")
                             if error_class is None else error_class),
                pre_send_drain_class=status_boundary.get("pre_send_drain_class"),
                pre_send_drain_bytes=status_boundary.get("pre_send_drain_bytes"),
                post_send_zero_timeout_expect_iterations=status_boundary.get(
                    "post_send_zero_timeout_expect_iterations"
                ),
                post_send_productive_count=status_boundary.get("post_send_productive_count"),
                post_send_no_progress_count=status_boundary.get("post_send_no_progress_count"),
                post_send_unknown_count=status_boundary.get("post_send_unknown_count"),
                post_send_sleep_requested_ns=status_boundary.get("post_send_sleep_requested_ns"),
                post_send_sleep_actual_ns=status_boundary.get("post_send_sleep_actual_ns"),
                post_send_loop_elapsed_ns=status_boundary.get("post_send_loop_elapsed_ns"),
                post_send_buffer_progress=status_boundary.get("post_send_buffer_progress"),
            )
        if status_poll:
            status_poll_timeout_seconds = STATUS_POLL_PROMPT_READY_TIMEOUT_SECONDS if timeout_seconds == 0 else timeout_seconds
        if status_poll or low_latency:
            restore_delaybeforesend = getattr(self.__process, "delaybeforesend", None)
            restore_delayafterread = getattr(self.__process, "delayafterread", None)
            if restore_delaybeforesend is not None:
                self.__process.delaybeforesend = 0
            if restore_delayafterread is not None:
                self.__process.delayafterread = 0
        try:
            if getattr(self, "_Lftp__response_pending", False):
                # The executor still owns the old response. Consume its prompt
                # before another send; never adopt its output as a fresh poll.
                synchronization_deadline = time.monotonic() + STATUS_POLL_PROMPT_READY_TIMEOUT_SECONDS
                def reject_predecessor_error() -> None:
                    predecessor = self.__normalize_output(self.__decode_spawn_output(self.__process.before))
                    if self.__detect_ssh_host_key_prompt(predecessor) or self.__detect_errors_from_output(predecessor):
                        # Match the terminal-drain rejection contract, without
                        # publishing the predecessor's private output.
                        self.__pending_error = _STATUS_TERMINAL_FAILURE
                        if _SOURCE_READ_DENIED.search(predecessor):
                            self.__record_source_read_denied()
                        self.__last_command_timed_out = True
                        self.__last_status_poll_failure_reason = "command_error"
                        record_diagnostic_child(classification="command_error", phase="drain")
                        record_status_trace("backend_error", failure_reason="command_error",
                            boundary="read", boundary_state={"prior_prompt": "unknown",
                                "send_admitted": False, "prompt_reached": not self.__response_pending,
                                "retained_before": "unknown"})
                        raise LftpError(self.__pending_error)
                try:
                    self.__expect_owned_prompt(STATUS_POLL_PROMPT_READY_TIMEOUT_SECONDS)
                except pexpect.exceptions.TIMEOUT as exc:
                    reject_predecessor_error()
                    self.__last_command_timed_out = True
                    self.__last_status_poll_failure_reason = "timeout"
                    record_diagnostic_child(exc, classification="timeout", phase="prompt")
                    record_command_trace("prompt_timeout")
                    record_status_trace("prompt_timeout", failure_reason="timeout", exception=exc,
                        boundary_state={"prior_prompt": "unknown", "send_admitted": False,
                            "prompt_reached": False, "retained_before": "unknown"})
                    if status_poll:
                        return ""
                    raise LftpError("Lftp previous command response is still pending")
                except pexpect.exceptions.EOF as exc:
                    self.__last_status_poll_failure_reason = "eof"
                    record_diagnostic_child(exc, classification="eof", phase="prompt")
                    record_status_trace("process_eof", failure_reason="eof", exception=exc)
                    raise LftpError("Lftp process terminated before response synchronization")
                reject_predecessor_error()
                synchronized_response = True
                pty_readiness = "ready"
                if status_poll and time.monotonic() >= synchronization_deadline:
                    self.__last_command_timed_out = True
                    self.__last_status_poll_failure_reason = "timeout"
                    record_status_trace("prompt_timeout", failure_reason="timeout")
                    return ""
            if require_prompt_ready and not synchronized_response:
                self.__ensure_prompt_ready("running command")
                pty_readiness = "ready"
            if status_poll:
                terminal_failure = self.__drain_status_poll_terminal(
                    callable(diagnostic_recorder) or status_trace_enabled,
                    safe_status_poll_correlation,
                )
                if status_trace_enabled:
                    status_boundary["pre_send_drain_class"] = (
                        getattr(self, "_Lftp__last_incoming_recovery_status_observation", {}) or {}
                    ).get("_pre_send_drain_class")
                    status_boundary["pre_send_drain_bytes"] = (
                        getattr(self, "_Lftp__last_incoming_recovery_status_observation", {}) or {}
                    ).get("_pre_send_drain_bytes")
                self.__consume_status_timeout_predecessor(safe_status_poll_correlation)
                if terminal_failure is not None:
                    if status_trace_enabled:
                        status_boundary["pre_send_drain_class"] = (
                            "terminal_backlog" if terminal_failure == "terminal_backlog" else
                            "eof" if terminal_failure == "eof" else "error"
                        )
                    record_diagnostic_child(classification=terminal_failure, phase="drain")
                    self.__last_command_timed_out = True
                    self.__last_status_poll_failure_reason = terminal_failure
                    record_status_trace(
                        "terminal_backlog" if terminal_failure == "terminal_backlog" else
                        ("process_eof" if terminal_failure == "eof" else "command_error"),
                        failure_reason=terminal_failure,
                        boundary="read",
                        boundary_state={
                            "prior_prompt": pty_readiness,
                            "send_admitted": False,
                            "prompt_reached": "unknown",
                            "retained_before": "unknown",
                        },
                    )
                    return ""
            if pty_debug_enabled:
                record_pty_trace("pre_write")
            if log_command_output:
                self.logger.debug("command: {}".format(command.encode('utf8', 'surrogateescape')))
            cancellation = not status_poll and re.fullmatch(r"kill (?:all|[0-9]+)", command) is not None
            try:
                if status_poll:
                    self.__process.send(command + "\n")
                elif cancellation:
                    # Interrupting an SSH handshake can suppress LFTP's kill
                    # prompt. Submit a harmless acknowledgement in the same
                    # write. Its own prompt fences any subsequent command.
                    marker = "seedsync_cancel_" + secrets.token_hex(16)
                    self.__process.sendline(command + "\necho " + marker)
                    self.__cancel_prompt = marker + r"\r?\n"
                    if timeout_seconds is None:
                        timeout_seconds = STATUS_POLL_PROMPT_READY_TIMEOUT_SECONDS
                else:
                    self.__process.sendline(command)
                self.__response_pending = True
                if pty_debug_enabled:
                    record_pty_trace("write")
                record_command_trace("submitted")
                record_status_trace("submitted", boundary_state={
                    "prior_prompt": pty_readiness,
                    "send_admitted": True,
                    "prompt_reached": "unknown",
                    "retained_before": "unknown",
                })
            except pexpect.exceptions.TIMEOUT as exc:
                record_diagnostic_child(
                    exc,
                    classification="timeout",
                    phase="send",
                    command_outcome="prompt_timeout" if not status_poll else "unknown",
                )
                record_pty_trace("write", "send_error", exc)
                record_command_trace("prompt_timeout")
                record_status_trace("prompt_timeout", failure_reason="timeout", exception=exc, boundary="send")
                if status_poll:
                    self.__last_command_timed_out = True
                    self.__last_status_poll_failure_reason = "timeout"
                    self.logger.warning("Lftp timeout exception")
                    return ""
                raise
            except pexpect.exceptions.EOF as exc:
                record_diagnostic_child(
                    exc,
                    classification="eof",
                    phase="send",
                    command_outcome="eof" if not status_poll else "unknown",
                )
                record_pty_trace("write", "send_error", exc)
                record_command_trace("process_eof")
                record_status_trace("process_eof", failure_reason="eof", exception=exc, boundary="send")
                if status_poll:
                    self.__last_command_timed_out = True
                    self.__last_status_poll_failure_reason = "eof"
                    self.logger.error("Lftp process died unexpectedly (EOF) while sending status command")
                    return ""
                raise
            except Exception as exc:
                if status_poll:
                    self.__clear_status_timeout_predecessor()
                    record_diagnostic_child(exc, classification="command_error", phase="send")
                else:
                    record_diagnostic_child(
                        exc, classification="command_error", phase="send", command_outcome="error",
                    )
                record_pty_trace("write", "send_error", exc)
                raise
            timeout_seconds = self.__timeout if timeout_seconds is None else timeout_seconds
            prompt_reached = False
            final_prompt_reached = False
            recovered_output_preserved = False
            post_send_zero_timeout_expect_iterations = 0 if status_metrics_enabled else None
            post_send_productive_count = 0 if status_metrics_enabled else None
            post_send_no_progress_count = 0 if status_metrics_enabled else None
            post_send_unknown_count = 0 if status_metrics_enabled else None
            post_send_sleep_requested_ns = 0 if status_metrics_enabled else None
            post_send_sleep_actual_ns = 0 if status_metrics_enabled else None
            post_send_loop_elapsed_ns = 0 if status_metrics_enabled else None

            # The isolated fixture proves a possible throughput hazard only;
            # it is not live attribution or a desired sleep policy.
            try:
                if status_poll:
                    try:
                        status_poll_timeout_seconds = STATUS_POLL_PROMPT_READY_TIMEOUT_SECONDS if timeout_seconds == 0 else timeout_seconds
                        status_poll_loop_started = time.monotonic()
                        status_poll_loop_last_monotonic = status_poll_loop_started
                        status_poll_prompt_completed = False
                        status_poll_deadline = status_poll_loop_started + status_poll_timeout_seconds
                        response_deadline = None
                        if synchronization_deadline is not None:
                            status_poll_deadline = min(status_poll_deadline, synchronization_deadline)
                        elif timeout_seconds == 0:
                            response_deadline = status_poll_loop_started + STATUS_POLL_RESPONSE_MAX_SECONDS
                        while True:
                            structural_before = _lftp_status_structural_lengths(self.__process)
                            if status_metrics_enabled:
                                post_send_zero_timeout_expect_iterations += 1
                            try:
                                self.__process.expect(self.__expect_pattern, timeout=0)
                                if status_metrics_enabled:
                                    # A matching prompt may consume/reset the
                                    # buffer; that transition is unknown, not
                                    # evidence of zero progress.
                                    post_send_unknown_count += 1
                                prompt_reached = True
                                final_prompt_reached = True
                                self.__response_pending = False
                                status_poll_prompt_completed = True
                                break
                            except pexpect.exceptions.TIMEOUT:
                                structural_after = _lftp_status_structural_lengths(self.__process)
                                iteration_progress = _lftp_status_buffer_progress(
                                    structural_before, structural_after,
                                )
                                if status_metrics_enabled:
                                    if iteration_progress == "progress":
                                        post_send_productive_count += 1
                                    elif iteration_progress == "no_progress":
                                        post_send_no_progress_count += 1
                                    else:
                                        post_send_unknown_count += 1
                                status_poll_now = time.monotonic()
                                if status_metrics_enabled:
                                    status_poll_loop_last_monotonic = status_poll_now
                                if status_poll_now >= status_poll_deadline:
                                    break
                                if iteration_progress == "progress" and response_deadline is not None:
                                    # Preserve the quiet deadline while letting a bounded,
                                    # still-arriving response reach its original prompt.
                                    status_poll_deadline = min(
                                        status_poll_now + status_poll_timeout_seconds, response_deadline,
                                    )
                                # Structural movement is not response completeness or
                                # transfer/payload proof; quiet/unknown still yields to
                                # bound CPU.
                                if iteration_progress != "progress":
                                    if status_metrics_enabled:
                                        post_send_sleep_requested_ns += 10_000_000
                                        sleep_started_ns = None
                                        try:
                                            sleep_started_ns = time.monotonic_ns()
                                        except Exception:
                                            pass
                                        time.sleep(0.01)
                                        if type(sleep_started_ns) is int:
                                            try:
                                                sleep_ended_ns = time.monotonic_ns()
                                                if type(sleep_ended_ns) is int:
                                                    post_send_sleep_actual_ns += max(
                                                        0, sleep_ended_ns - sleep_started_ns,
                                                    )
                                            except Exception:
                                                pass
                                    else:
                                        time.sleep(0.01)
                            except pexpect.exceptions.EOF as exc:
                                if status_metrics_enabled:
                                    post_send_unknown_count += 1
                                record_diagnostic_child(exc, phase="prompt")
                                self.__last_command_timed_out = True
                                self.__last_status_poll_failure_reason = "eof"
                                if status_trace_enabled:
                                    status_boundary["prompt_outcome"] = "eof"
                                    status_boundary["error_class"] = "eof"
                                record_status_trace("process_eof", failure_reason="eof", exception=exc)
                                self.logger.error("Lftp process died unexpectedly (EOF)")
                                raise LftpError("Lftp process terminated: {}".format(
                                    self.__normalize_output(self.__decode_spawn_output(self.__process.before))
                                ))
                    except pexpect.exceptions.ExceptionPexpect as exc:
                        if status_metrics_enabled:
                            post_send_unknown_count += 1
                        record_diagnostic_child(exc, "command_error", "prompt")
                        self.__last_command_timed_out = True
                        self.__last_status_poll_failure_reason = "command_error"
                        if status_trace_enabled:
                            status_boundary["prompt_outcome"] = "error"
                            status_boundary["error_class"] = "command_error"
                        record_status_trace("command_error", failure_reason="command_error", exception=exc)
                        self.logger.warning("Ignoring status poll failure: {}".format(exc))
                        return ""
                    except OSError as exc:
                        if status_metrics_enabled:
                            post_send_unknown_count += 1
                        record_diagnostic_child(exc, "command_error", "prompt")
                        self.__last_command_timed_out = True
                        self.__last_status_poll_failure_reason = "command_error"
                        if status_trace_enabled:
                            status_boundary["prompt_outcome"] = "error"
                            status_boundary["error_class"] = "command_error"
                        record_status_trace("command_error", failure_reason="command_error", exception=exc)
                        self.logger.warning("Ignoring status poll failure: {}".format(exc))
                        return ""
                    if status_metrics_enabled:
                        if status_poll_prompt_completed:
                            status_poll_loop_ended = time.monotonic()
                        else:
                            status_poll_loop_ended = status_poll_loop_last_monotonic
                        post_send_loop_elapsed_ns = max(
                            0,
                            int((status_poll_loop_ended - status_poll_loop_started) * 1_000_000_000),
                        )
                        post_send_buffer_progress = (
                            "unknown" if post_send_unknown_count else
                            "progress" if post_send_productive_count else
                            "no_progress" if post_send_no_progress_count else "unknown"
                        )
                        status_boundary.update({
                            "post_send_zero_timeout_expect_iterations": post_send_zero_timeout_expect_iterations,
                            "post_send_productive_count": post_send_productive_count,
                            "post_send_no_progress_count": post_send_no_progress_count,
                            "post_send_unknown_count": post_send_unknown_count,
                            "post_send_sleep_requested_ns": post_send_sleep_requested_ns,
                            "post_send_sleep_actual_ns": post_send_sleep_actual_ns,
                            "post_send_loop_elapsed_ns": post_send_loop_elapsed_ns,
                            "post_send_buffer_progress": post_send_buffer_progress,
                        })
                    if not prompt_reached:
                        self.__last_command_timed_out = True
                        self.__last_status_poll_failure_reason = "timeout"
                else:
                    try:
                        self.__expect_owned_prompt(timeout_seconds)
                        record_pty_trace("prompt", "prompt_ready")
                        record_command_trace("prompt_ready")
                    except pexpect.exceptions.TIMEOUT as exc:
                        record_diagnostic_child(
                            exc,
                            classification="timeout",
                            phase="prompt",
                            command_outcome="prompt_timeout" if not status_poll else "unknown",
                        )
                        self.__last_command_timed_out = True
                        out = self.__normalize_output(self.__decode_spawn_output(self.__process.before))
                        record_pty_trace("prompt", "prompt_timeout", exc)
                        record_command_trace("prompt_timeout", out)
                        if cancellation and timeout_seconds:
                            raise LftpError("Lftp cancellation response is still pending") from exc
                        if not self.__raise_lftp_error_for_ssh_host_key_prompt(out, "running command"):
                            self.logger.warning("Lftp timeout exception")
                        pass
                    except pexpect.exceptions.EOF as exc:
                        record_diagnostic_child(
                            exc,
                            classification="eof",
                            phase="prompt",
                            command_outcome="eof" if not status_poll else "unknown",
                        )
                        record_pty_trace("prompt", "process_eof", exc)
                        record_command_trace("process_eof")
                        self.logger.error("Lftp process died unexpectedly (EOF)")
                        raise LftpError("Lftp process terminated: {}".format(
                            self.__normalize_output(self.__decode_spawn_output(self.__process.before))
                        ))
            finally:
                if status_poll and status_trace_enabled:
                    status_boundary["raw_before"], status_boundary["retained"] = \
                        _lftp_status_boundary_values(self.__process)
                out = self.__normalize_output(self.__decode_spawn_output(self.__process.before))
                if status_poll and status_trace_enabled:
                    status_boundary["normalized"] = out

                if log_command_output:
                    if queue_command and self.__detect_errors_from_output(out):
                        self.logger.debug("Queue error response ({} bytes)".format(len(out)))
                    else:
                        self.logger.debug("out ({} bytes):\n {}".format(len(out), redact_credentials(out)))
                    after = self.__decode_spawn_output(self.__process.after).strip()
                    self.logger.debug("after: {}".format(after))

            if status_poll:
                if status_trace_enabled:
                    status_boundary["prompt_outcome"] = (
                        "ready" if prompt_reached and out else
                        "empty" if prompt_reached else "timeout"
                    )
                record_status_trace("jobs_read", out, healthy=prompt_reached, boundary_state={
                    "prior_prompt": pty_readiness,
                    "send_admitted": True,
                    "prompt_reached": prompt_reached,
                    "retained_before": "unknown",
                })
                if prompt_reached:
                    record_status_trace("prompt_ready", out)
                else:
                    record_diagnostic_child(classification="timeout", phase="prompt")
                    record_status_trace("prompt_timeout", out, failure_reason="timeout")

            if status_poll and "Connecting..." in out:
                self.__status_poll_needs_connection_grace = True
            if status_poll and not prompt_reached and "Connecting..." in out:
                recovered_output_preserved = True
                try:
                    connecting_grace_timeout = max(status_poll_timeout_seconds or 0, 5.0)
                    self.__process.expect(self.__expect_pattern, timeout=connecting_grace_timeout)
                    final_prompt_reached = True
                    self.__response_pending = False
                    if status_trace_enabled:
                        status_boundary["raw_before"], status_boundary["retained"] = \
                            _lftp_status_boundary_values(self.__process)
                        status_boundary["prompt_outcome"] = "ready"
                    record_status_trace("prompt_ready")
                except pexpect.exceptions.TIMEOUT:
                    record_diagnostic_child(classification="timeout", phase="connecting")
                    pass
                except pexpect.exceptions.EOF as exc:
                    record_diagnostic_child(exc, phase="connecting")
                    self.__last_command_timed_out = True
                    self.__last_status_poll_failure_reason = "eof"
                    if status_trace_enabled:
                        status_boundary["prompt_outcome"] = "eof"
                        status_boundary["error_class"] = "eof"
                    record_status_trace("process_eof", failure_reason="eof", exception=exc)
                    self.logger.error("Lftp process died unexpectedly (EOF) during status poll recovery")
                    raise LftpError("Lftp process terminated during status poll recovery")
                finally:
                    out = self.__normalize_output(self.__decode_spawn_output(self.__process.before))
                    if status_trace_enabled:
                        status_boundary["raw_before"], status_boundary["retained"] = \
                            _lftp_status_boundary_values(self.__process)
                        status_boundary["normalized"] = out
                        status_boundary["prompt_outcome"] = "ready" if out else "empty"

            if status_poll and not prompt_reached and not recovered_output_preserved and not self.__detect_errors_from_output(out):
                timeout_frame_captured = False
                process_alive = None
                if out and _breadcrumb_effectively_enabled(
                        pty_trace, LFTP_STATUS_POLL_TRACE_CATEGORY, "debug",
                ):
                    try:
                        process_alive = self.__process.isalive()
                        before, retained = _lftp_status_boundary_values(self.__process)
                        retained_length = _incoming_recovery_buffer_length(retained)
                        timeout_frame_captured = _lftp_private_status_frame_capture(
                            safe_status_poll_correlation, out, process_alive, pty_trace,
                            {
                                "pexpect_version": str(getattr(pexpect, "__version__", "unknown")),
                                "command_timed_out": self.__last_command_timed_out is True,
                                "before_byte_count": _lftp_boundary_byte_count(before),
                                "after_byte_count": _lftp_boundary_byte_count(
                                    getattr(self.__process, "after", None),
                                ),
                                "buffer_byte_count": retained_length if retained_length is not None else -1,
                                "post_send_zero_timeout_expect_iterations": status_boundary.get(
                                    "post_send_zero_timeout_expect_iterations"
                                ),
                                "post_send_productive_count": status_boundary.get(
                                    "post_send_productive_count"
                                ),
                                "post_send_no_progress_count": status_boundary.get(
                                    "post_send_no_progress_count"
                                ),
                                "post_send_unknown_count": status_boundary.get(
                                    "post_send_unknown_count"
                                ),
                                "post_send_sleep_requested_ns": status_boundary.get(
                                    "post_send_sleep_requested_ns"
                                ),
                                "post_send_sleep_actual_ns": status_boundary.get(
                                    "post_send_sleep_actual_ns"
                                ),
                                "post_send_loop_elapsed_ns": status_boundary.get(
                                    "post_send_loop_elapsed_ns"
                                ),
                                "post_send_buffer_progress": status_boundary.get(
                                    "post_send_buffer_progress"
                                ),
                            },
                        )
                    except Exception:
                        # Private capture is independent of status ownership.
                        pass
                self.__remember_status_timeout_predecessor(
                    safe_status_poll_correlation,
                    timeout_frame_captured,
                )
                out = ""
            if status_poll and callable(diagnostic_recorder):
                observation = getattr(self, "_Lftp__last_incoming_recovery_status_observation", None)
                observation = dict(observation) if isinstance(observation, dict) else {}
                observation["_post_send_prompt"] = "reached" if final_prompt_reached else "not_reached"
                self.__last_incoming_recovery_status_observation = observation

            # let's try and detect some errors
            if self.__detect_errors_from_output(out):
                if _SOURCE_READ_DENIED.search(out):
                    self.__record_source_read_denied()
                if status_poll and status_trace_enabled:
                    status_boundary["prompt_outcome"] = "error"
                    status_boundary["error_class"] = "command_error"
                record_command_trace("backend_error", out)
                record_status_trace("backend_error", out, failure_reason="command_error")
                record_diagnostic_child(
                    classification="command_error",
                    phase="error_recovery",
                    command_outcome="error" if not status_poll else "unknown",
                )
                # Async failures can arrive in the Queue reply or a later poll.
                # Never retain their shared terminal frame as the error.
                error = _STATUS_TERMINAL_FAILURE if status_poll or queue_command else redact_credentials(out)
                self.__pending_error = error
                self.logger.error("Lftp detected error: {}".format(error))
                if queue_command:
                    # An unfinished response remains owned by the normal prompt
                    # fence. A completed Queue has no second prompt to wait for.
                    return ""
                try:
                    self.__process.expect(
                        self.__expect_pattern, timeout=0 if status_poll and final_prompt_reached else timeout_seconds,
                    )
                    self.__response_pending = False
                except pexpect.exceptions.TIMEOUT:
                    if status_poll:
                        record_diagnostic_child(classification="timeout", phase="error_recovery")
                    out = self.__normalize_output(self.__decode_spawn_output(self.__process.before))
                    if not self.__raise_lftp_error_for_ssh_host_key_prompt(out, "recovering from error"):
                        self.logger.warning("Lftp timeout exception")
                    pass
                except pexpect.exceptions.EOF as exc:
                    if status_poll:
                        record_diagnostic_child(exc, phase="error_recovery")
                        self.__last_status_poll_failure_reason = "eof"
                    self.logger.error("Lftp process died unexpectedly (EOF) during error recovery")
                    raise LftpError("Lftp process terminated during error recovery")
                finally:
                    out = self.__normalize_output(self.__decode_spawn_output(self.__process.before))
                    if log_command_output:
                        self.logger.debug("retry out ({} bytes):\n {}".format(len(out), redact_credentials(out)))
                        after = self.__decode_spawn_output(self.__process.after).strip()
                        self.logger.debug("retry after: {}".format(after))
                if status_poll:
                    # A prompt consumed during recovery does not prove idle.
                    raise LftpError(_STATUS_TERMINAL_FAILURE)
            if not status_poll:
                record_diagnostic_child(
                    classification="none", phase="prompt", command_outcome="success",
                )
            return out
        except pexpect.exceptions.TIMEOUT as exc:
            if status_poll:
                self.__clear_status_timeout_predecessor()
            if not status_poll:
                record_diagnostic_child(
                    exc, classification="timeout", phase="prompt", command_outcome="prompt_timeout",
                )
            raise
        except pexpect.exceptions.EOF as exc:
            if status_poll:
                self.__clear_status_timeout_predecessor()
            if not status_poll:
                record_diagnostic_child(exc, classification="eof", phase="prompt", command_outcome="eof")
            raise
        except Exception as exc:
            if status_poll:
                self.__clear_status_timeout_predecessor()
            if not status_poll:
                record_diagnostic_child(
                    exc, classification="command_error", phase="error_recovery", command_outcome="error",
                )
            raise
        finally:
            if restore_delaybeforesend is not None:
                self.__process.delaybeforesend = restore_delaybeforesend
            if restore_delayafterread is not None:
                self.__process.delayafterread = restore_delayafterread

    @staticmethod
    def __detect_errors_from_output(out: str) -> bool:
        errors = [
            "get: Access failed",
            "pget: Access failed",
            "pget-chunk: Access failed",
            "mirror: Access failed",
            "Login failed:",
            "Fatal error: gnutls_handshake",
            "Fatal error: SSL_connect",
            "TLS/SSL connection error",
            "Certificate verification",
            "certificate verification",
            "AUTH TLS failed",
        ]
        for error in errors:
            if error in out:
                return True
        return False

    def __set(self, setting: str, value: str):
        """
        Set a setting in the lftp runtime
        :param setting:
        :param value:
        :return:
        """
        self.__run_command("set {} {}".format(setting, value), require_prompt_ready=False)  # type: ignore[arg-type]

    def __get(self, setting: str) -> str:
        """
        Get a setting from the lftp runtime
        :param setting:
        :return:
        """
        out = self.__run_command("set -a | grep {}".format(setting))  # type: ignore[arg-type]
        m = re.search(r"^set {} (.*)$".format(re.escape(setting)), out, re.MULTILINE)
        if not m or not m.group(1):
            raise LftpError("Failed to get setting '{}'. Output: '{}'".format(setting, out))
        return m.group(1).strip()

    @staticmethod
    def __to_bool(value: str) -> bool:
        # sets are taken from LFTP manual
        if value.lower() in {"true", "on", "yes", "1", "+"}:
            return True
        elif value.lower() in {"false",  "off", "no", "0", "-"}:
            return False
        else:
            raise LftpError("Cannot convert value '{}' to boolean".format(value))

    @property
    def num_connections_per_dir_file(self) -> int:
        return int(self.__get(Lftp.__SET_NUM_CONNECTIONS_MIRROR))

    @num_connections_per_dir_file.setter
    def num_connections_per_dir_file(self, num_connections: int):
        if num_connections < 1:
            raise ValueError("Number of connections must be positive")
        self.__set(Lftp.__SET_NUM_CONNECTIONS_MIRROR, str(num_connections))

    @property
    def num_connections_per_root_file(self) -> int:
        return int(self.__get(Lftp.__SET_NUM_CONNECTIONS_PGET))

    @num_connections_per_root_file.setter
    def num_connections_per_root_file(self, num_connections: int):
        if num_connections < 1:
            raise ValueError("Number of connections must be positive")
        self.__set(Lftp.__SET_NUM_CONNECTIONS_PGET, str(num_connections))

    @property
    def num_max_total_connections(self) -> int:
        return int(self.__get(Lftp.__SET_NUM_MAX_TOTAL_CONNECTIONS))

    @num_max_total_connections.setter
    def num_max_total_connections(self, num_connections: int):
        if num_connections < 0:
            raise ValueError("Number of connections must be zero or greater")
        self.__set(Lftp.__SET_NUM_MAX_TOTAL_CONNECTIONS, str(num_connections))

    @property
    def num_parallel_files(self) -> int:
        return int(self.__get(Lftp.__SET_NUM_PARALLEL_FILES))

    @num_parallel_files.setter
    def num_parallel_files(self, num_parallel_files: int):
        if num_parallel_files < 1:
            raise ValueError("Number of parallel files must be positive")
        self.__set(Lftp.__SET_NUM_PARALLEL_FILES, str(num_parallel_files))

    @property
    def rate_limit(self) -> str:
        return self.__get(Lftp.__SET_RATE_LIMIT)

    @rate_limit.setter
    def rate_limit(self, rate_limit: Union[int, str]):
        self.__set(Lftp.__SET_RATE_LIMIT, str(rate_limit))

    @property
    def net_socket_buffer(self) -> str:
        return self.__get(Lftp.__SET_NET_SOCKET_BUFFER)

    @net_socket_buffer.setter
    def net_socket_buffer(self, net_socket_buffer: Union[int, str]):
        normalized = Checkers.byte_size_or_empty(Lftp, "net_socket_buffer", net_socket_buffer)
        if normalized == "":
            return
        self.__set(Lftp.__SET_NET_SOCKET_BUFFER, normalized)

    @property
    def min_chunk_size(self) -> str:
        return self.__get(Lftp.__SET_MIN_CHUNK_SIZE)

    @min_chunk_size.setter
    def min_chunk_size(self, min_chunk_size: Union[int, str]):
        self.__set(Lftp.__SET_MIN_CHUNK_SIZE, str(min_chunk_size))
        self.__fresh_get_limit = 0  # Leave explicit chunk tuning to the engine.

    @property
    def num_parallel_jobs(self) -> int:
        return int(self.__get(Lftp.__SET_NUM_PARALLEL_JOBS))

    @num_parallel_jobs.setter
    def num_parallel_jobs(self, num_parallel_jobs: int):
        if num_parallel_jobs < 1:
            raise ValueError("Number of parallel jobs must be positive")
        self.__applied_slots = None
        self.__set(Lftp.__SET_NUM_PARALLEL_JOBS, str(num_parallel_jobs))
        self.__applied_slots = num_parallel_jobs

    @property
    def uses_sftp(self) -> bool:
        """Read the protocol selected when this process was created."""
        return self.__protocol == "sftp"

    def writer_session(self):
        """Return the exact terminal owner and applied limit without issuing a command."""
        return self.__process, self.__applied_slots

    @property
    def move_background_on_exit(self) -> bool:
        return Lftp.__to_bool(self.__get(Lftp.__SET_MOVE_BACKGROUND_ON_EXIT))

    @move_background_on_exit.setter
    def move_background_on_exit(self, move_background_on_exit: bool):
        self.__set(Lftp.__SET_MOVE_BACKGROUND_ON_EXIT, str(int(move_background_on_exit)))

    @property
    def use_temp_file(self) -> bool:
        return Lftp.__to_bool(self.__get(Lftp.__SET_USE_TEMP_FILE))

    @use_temp_file.setter
    def use_temp_file(self, use_temp_file: bool):
        self.__set(Lftp.__SET_USE_TEMP_FILE, str(int(use_temp_file)))

    @property
    def xfer_verify(self) -> bool:
        return Lftp.__to_bool(self.__get(Lftp.__SET_XFER_VERIFY))

    @xfer_verify.setter
    def xfer_verify(self, value: bool):
        self.__set(Lftp.__SET_XFER_VERIFY, str(int(value)))

    @property
    def xfer_verify_command(self) -> str:
        return self.__get(Lftp.__SET_XFER_VERIFY_COMMAND)

    @xfer_verify_command.setter
    def xfer_verify_command(self, command: str):
        self.__set(Lftp.__SET_XFER_VERIFY_COMMAND, command)

    @property
    def temp_file_name(self) -> str:
        return self.__get(Lftp.__SET_TEMP_FILE_NAME)

    @temp_file_name.setter
    def temp_file_name(self, temp_file_name: str):
        self.__set(Lftp.__SET_TEMP_FILE_NAME, temp_file_name)

    @property
    def sftp_auto_confirm(self) -> bool:
        return Lftp.__to_bool(self.__get(Lftp.__SET_SFTP_AUTO_CONFIRM))

    @sftp_auto_confirm.setter
    def sftp_auto_confirm(self, auto_confirm: bool):
        self.__set(Lftp.__SET_SFTP_AUTO_CONFIRM, str(int(auto_confirm)))

    @property
    def last_status_poll_healthy(self) -> bool:
        return self.__last_status_poll_healthy

    @property
    def last_transfer_issue(self) -> Optional[TransferIssue]:
        return getattr(self, "_Lftp__last_transfer_issue", None)

    def __record_source_read_denied(self) -> None:
        self.__last_transfer_issue = TransferIssue("source_read_denied", time.time_ns() // 1_000_000)

    @property
    def last_command_timed_out(self) -> bool:
        """Expose the most recent command's prompt outcome for diagnostics."""
        return self.__last_command_timed_out

    @property
    def last_status_poll_failure_reason(self) -> Optional[str]:
        """Return the fixed safe category for the most recent status poll."""
        reason = getattr(self, "_Lftp__last_status_poll_failure_reason", None)
        return reason if reason in LFTP_STATUS_POLL_FAILURE_REASONS else None

    @property
    def last_status_parse_outcome(self) -> str:
        """Return the parser's fixed outcome for the current status poll."""
        outcome = getattr(self, "_Lftp__last_status_parse_outcome", None)
        return (
            outcome if isinstance(outcome, str) and outcome in LFTP_STATUS_PARSE_OUTCOMES
            else "not_attempted"
        )

    def __set_status_parse_outcome(self, statuses: object) -> None:
        """Copy only the parser's fixed outcome into the LFTP owner."""
        outcome = getattr(self.__job_status_parser, "last_parse_outcome", None)
        if not isinstance(outcome, str) or outcome not in LFTP_STATUS_PARSE_OUTCOMES:
            outcome = (
                "complete_success" if isinstance(statuses, list) and statuses
                else "blank_empty" if isinstance(statuses, list) else "not_attempted"
            )
        self.__last_status_parse_outcome = outcome

    @property
    def incoming_recovery_last_status_observation(self) -> dict[str, object]:
        """Return bounded last-poll metadata for Queue lifecycle diagnostics."""
        observation = getattr(self, "_Lftp__last_incoming_recovery_status_observation", None)
        if not isinstance(observation, dict):
            return {}
        fields = {
            "status_result_shape", "status_recovery", "status_preceded_timeout",
            "pre_send_drain_shape", "pre_send_drain_byte_length_bucket",
            "pre_send_drain_line_count_bucket", "pre_send_drain_class",
            "pre_send_drain_queue_done", "pre_send_drain_job_or_progress",
            "pre_send_drain_prompt_or_echo", "pre_send_drain_error",
            "post_send_prompt",
            "process_alive", "read_buffer_source", "read_buffer_byte_length_bucket",
            "raw_before_byte_length_bucket", "raw_before_line_count_bucket",
            "retained_byte_length_bucket", "retained_line_count_bucket",
            "normalized_byte_length_bucket", "normalized_line_count_bucket",
            "prompt_outcome", "error_class", "wall_time_ns", "monotonic_time_ns",
        }
        return {field: observation[field] for field in fields if field in observation}

    def __record_incoming_recovery_status_observation(
            self, output: object, statuses: object, *, preceded_timeout: object,
            used_connection_grace: object, enabled: bool = False,
    ) -> None:
        if enabled is not True:
            return
        try:
            process = self.__process
            alive = process.isalive()
        except Exception:
            process = None
            alive = None
        buffer_source, buffer_bucket = _incoming_recovery_buffer_observation(process)
        result_shape = _incoming_recovery_status_result_shape(output, statuses)
        recovery = "connection_grace" if used_connection_grace is True else \
            "none" if used_connection_grace is False else "unknown"
        prior = getattr(self, "_Lftp__last_incoming_recovery_status_observation", None)
        prior = prior if isinstance(prior, dict) else {}
        drain_bytes = prior.get("_pre_send_drain_bytes", -1)
        drain_lines = prior.get("_pre_send_drain_lines", -1)
        raw_before, retained = _lftp_status_boundary_values(process)
        raw_before_bytes, raw_before_lines = _lftp_trace_value_metrics(raw_before)
        retained_bytes, retained_lines = _lftp_trace_value_metrics(retained)
        normalized_bytes, normalized_lines = _lftp_trace_value_metrics(output)
        prompt_outcome = (
            "timeout" if preceded_timeout is True else
            "error" if statuses is None else
            "empty" if prior.get("_post_send_prompt") == "reached" and output in (None, "", b"") else
            "ready" if prior.get("_post_send_prompt") == "reached" else
            "unknown"
        )
        failure_reason = self.__last_status_poll_failure_reason
        error_class = _lftp_status_error_class(
            "parse_error" if statuses is None else "health",
            failure_reason, None, failure_reason,
        )
        drain_marked = any(prior.get(field) is True for field in (
            "_pre_send_drain_queue_done", "_pre_send_drain_job_or_progress",
            "_pre_send_drain_prompt_or_echo", "_pre_send_drain_error",
        ))
        self.__last_incoming_recovery_status_observation = {
            "status_result_shape": result_shape if result_shape in _INCOMING_RECOVERY_STATUS_RESULT_SHAPES else "unknown",
            "status_recovery": recovery if recovery in _INCOMING_RECOVERY_STATUS_RECOVERIES else "unknown",
            "status_preceded_timeout": preceded_timeout if type(preceded_timeout) is bool else None,
            "pre_send_drain_shape": "empty" if drain_bytes == 0 else "marked" if drain_marked else "unknown",
            "pre_send_drain_class": _lftp_status_drain_class(
                prior.get("_pre_send_drain_class"),
                prior.get("_pre_send_drain_queue_done"),
                prior.get("_pre_send_drain_job_or_progress"),
                prior.get("_pre_send_drain_prompt_or_echo"),
                prior.get("_pre_send_drain_error"),
                drain_bytes,
            ),
            "pre_send_drain_byte_length_bucket": _lftp_trace_bytes_bucket(drain_bytes),
            "pre_send_drain_line_count_bucket": _lftp_trace_count_bucket(drain_lines),
            "pre_send_drain_queue_done": prior.get("_pre_send_drain_queue_done") is True,
            "pre_send_drain_job_or_progress": prior.get("_pre_send_drain_job_or_progress") is True,
            "pre_send_drain_prompt_or_echo": prior.get("_pre_send_drain_prompt_or_echo") is True,
            "pre_send_drain_error": prior.get("_pre_send_drain_error") is True,
            "post_send_prompt": prior.get("_post_send_prompt")
            if prior.get("_post_send_prompt") in {"reached", "not_reached"} else "unknown",
            "process_alive": alive if type(alive) is bool else None,
            "read_buffer_source": buffer_source,
            "read_buffer_byte_length_bucket": buffer_bucket,
            "raw_before_byte_length_bucket": _lftp_trace_bytes_bucket(raw_before_bytes),
            "raw_before_line_count_bucket": _lftp_trace_count_bucket(raw_before_lines),
            "retained_byte_length_bucket": _lftp_trace_bytes_bucket(retained_bytes),
            "retained_line_count_bucket": _lftp_trace_count_bucket(retained_lines),
            "normalized_byte_length_bucket": _lftp_trace_bytes_bucket(normalized_bytes),
            "normalized_line_count_bucket": _lftp_trace_count_bucket(normalized_lines),
            "prompt_outcome": prompt_outcome,
            "error_class": error_class,
            "wall_time_ns": time.time_ns(),
            "monotonic_time_ns": time.monotonic_ns(),
        }

    def __record_incoming_recovery_status_completion(
            self, diagnostic_recorder: object, statuses: object,
    ) -> None:
        """Bind one completed post-Queue status poll to the existing active flow."""
        if not callable(diagnostic_recorder) or not isinstance(statuses, list) or \
                self.__last_status_poll_healthy is not True or \
                self.__last_status_poll_failure_reason is not None:
            return
        try:
            observation = self.incoming_recovery_last_status_observation
            healthy = self.__last_status_poll_healthy
            status_count = len(statuses)
            status_count_bucket = (
                "0" if status_count == 0 else "1" if status_count == 1 else
                "2-4" if status_count <= 4 else "5-16" if status_count <= 16 else "17+"
            )
            diagnostic_recorder("lftp_child", {
                "phase": "status", "command_kind": "status",
                "classification": "none", "status_health": "healthy" if healthy is True else "unknown",
                "status_count_bucket": status_count_bucket,
                **observation,
            })
        except Exception:
            # The existing diagnostic callback is never part of status ownership.
            return

    @property
    def sftp_connect_program(self) -> str:
        return self.__get(Lftp.__SET_SFTP_CONNECT_PROGRAM)

    @sftp_connect_program.setter
    def sftp_connect_program(self, program: str):
        self.__set(Lftp.__SET_SFTP_CONNECT_PROGRAM, program)

    def status(self, trace_poll_correlation: Optional[str] = None,
               diagnostic_recorder: object = None) -> Optional[List[LftpJobStatus]]:
        """
        Return a status list of queued and running jobs, or None when
        parsing failed but the error is still within the tolerated threshold.
        :return:
        """
        self.__last_status_poll_failure_reason = None
        # Retain only the prior parsed shape for bounded diagnostics; reset
        # the current outcome before this poll begins.
        prior_parse_outcome = getattr(self, "_Lftp__last_status_parse_outcome", "unknown")
        if prior_parse_outcome not in LFTP_STATUS_PARSE_OUTCOMES:
            prior_parse_outcome = "unknown"
        self.__last_status_parse_outcome = "not_attempted"
        self.__last_incoming_recovery_status_observation = None
        safe_trace_poll_correlation = _safe_lftp_status_poll_correlation(trace_poll_correlation)

        input_phase = "primary"
        def record_status_result(phase: str, output: object = None, status_count: object = None,
                                 exception: object = None, healthy: object = None,
                                 failure_reason: object = None) -> None:
            if safe_trace_poll_correlation is None:
                return
            trace = getattr(self, "_Lftp__breadcrumb_trace", None)
            level = _lftp_status_poll_trace_level(trace, phase, healthy)
            if not _breadcrumb_effectively_enabled(trace, LFTP_STATUS_POLL_TRACE_CATEGORY, level):
                return
            try:
                process_alive = self.__process.isalive()
            except Exception:
                process_alive = False
            raw_before, retained = _lftp_status_boundary_values(self.__process)
            observation = getattr(self, "_Lftp__last_incoming_recovery_status_observation", None)
            observation = observation if isinstance(observation, dict) else {}
            safe_failure_reason = (self.__last_status_poll_failure_reason
                                   if failure_reason is None else failure_reason)
            observed_prompt_outcome = (
                "timeout" if self.__last_command_timed_out is True else
                "error" if isinstance(exception, LftpJobStatusParserError) else None
            )
            _record_lftp_status_poll_breadcrumb(
                trace, safe_trace_poll_correlation, phase,
                process_alive=process_alive, output=output,
                failure_reason=safe_failure_reason,
                status_count=status_count, exception=exception, healthy=healthy,
                raw_before=raw_before, retained=retained, normalized=output,
                prompt_outcome=observed_prompt_outcome,
                error_class=safe_failure_reason,
                input_phase=input_phase, parser_outcome=self.last_status_parse_outcome,
                pre_send_drain_class=observation.get("_pre_send_drain_class"),
                pre_send_drain_bytes=observation.get("_pre_send_drain_bytes"),
                boundary_state={
                    "pre_send_drain_queue_done": observation.get("_pre_send_drain_queue_done") is True,
                    "pre_send_drain_job_or_progress": observation.get("_pre_send_drain_job_or_progress") is True,
                    "pre_send_drain_prompt_or_echo": observation.get("_pre_send_drain_prompt_or_echo") is True,
                    "pre_send_drain_error": observation.get("_pre_send_drain_error") is True,
                },
            )

        def capture_private_frame(
                output: object, process_alive: object, parsed_statuses: object = None,
        ) -> None:
            try:
                trace = getattr(self, "_Lftp__breadcrumb_trace", None)
                # The healthy success path is new and must remain inert unless all
                # private capture gates pass. Parser-error callers keep their existing
                # best-effort boundary collection behavior.
                if parsed_statuses is not None and not _lftp_private_status_frame_capture_enabled(
                        safe_trace_poll_correlation, trace):
                    return
                process = getattr(self, "_Lftp__process", None)
                before, retained = _lftp_status_boundary_values(process)
                retained_length = _incoming_recovery_buffer_length(retained)
                _lftp_private_status_frame_capture(
                    safe_trace_poll_correlation, output, process_alive, trace,
                    {
                        "pexpect_version": str(getattr(pexpect, "__version__", "unknown")),
                        "command_timed_out": self.__last_command_timed_out is True,
                        "before_byte_count": _lftp_boundary_byte_count(before),
                        "after_byte_count": _lftp_boundary_byte_count(getattr(process, "after", None)),
                        "buffer_byte_count": retained_length if retained_length is not None else -1,
                    },
                    input_phase=input_phase,
                    parsed_statuses=parsed_statuses,
                    parse_outcome=self.last_status_parse_outcome,
                    poll_healthy=self.__last_status_poll_healthy,
                )
            except Exception:
                # Optional frame collection must never affect status ownership.
                return

        def poll_response(timeout: float) -> str | None:
            try:
                options: dict[str, Any] = {}
                if safe_trace_poll_correlation is not None:
                    options["trace_status_poll_correlation"] = safe_trace_poll_correlation
                if callable(diagnostic_recorder):
                    options["diagnostic_recorder"] = diagnostic_recorder
                return self.__run_command(
                    "jobs -v", timeout_seconds=timeout, require_prompt_ready=False, status_poll=True, **options,
                )
            except (pexpect.exceptions.TIMEOUT, pexpect.exceptions.EOF, LftpError) as exc:
                self.__clear_status_timeout_predecessor()
                self.__consecutive_status_errors = 0
                self.__last_status_poll_healthy = False
                if isinstance(exc, pexpect.exceptions.TIMEOUT):
                    phase = "prompt_timeout"
                    self.__last_status_poll_failure_reason = "timeout"
                    self.logger.warning("Lftp timeout exception")
                elif isinstance(exc, pexpect.exceptions.EOF):
                    phase = "process_eof"
                    self.__last_status_poll_failure_reason = "eof"
                    self.logger.error("Lftp process died unexpectedly (EOF) during status poll")
                else:
                    phase = "command_error"
                    if self.__last_status_poll_failure_reason not in {"eof", "timeout"}:
                        self.__last_status_poll_failure_reason = "command_error"
                    self.logger.warning("Ignoring status poll failure: {}".format(exc))
                self.__last_command_timed_out = True
                record_status_result(phase, exception=exc)
                record_status_result("health", healthy=False, exception=exc)
                return None
            except Exception as exc:
                # Preserve unexpected status-worker propagation while leaving a
                # bounded, type-only breadcrumb for the independent poll lineage.
                self.__clear_status_timeout_predecessor()
                record_status_result(
                    "health", healthy=False, exception=exc,
                    failure_reason="unhealthy_snapshot",
                )
                raise

        out = poll_response(0)
        if out is None:
            return []
        timed_out = self.__last_command_timed_out
        preceded_timeout = timed_out is True
        used_connection_grace = False
        statuses: Optional[List[LftpJobStatus]] = None
        terminal_scan: Optional[dict[str, object]] = None
        try:
            try:
                preparse_process_alive = self.__process.isalive()
            except Exception:
                preparse_process_alive = False
            _record_lftp_preparse_stderr(
                safe_trace_poll_correlation, out, preparse_process_alive,
                getattr(self, "_Lftp__breadcrumb_trace", None),
            )
            terminal_scan = _record_lftp_mirror_terminal_evidence(
                getattr(self, "_Lftp__breadcrumb_trace", None), safe_trace_poll_correlation,
                out, source="post_command", complete=not self.__last_command_timed_out,
            )
            record_status_result("parse_started", out)
            statuses = self.__job_status_parser.parse(out)
            self.__set_status_parse_outcome(statuses)
            self.__consecutive_status_errors = 0
            # Tolerated queue prefixes remain useful results, but incomplete
            # membership cannot prove idle or retire the last running owner.
            self.__last_status_poll_healthy = not timed_out and self.last_status_parse_outcome != "partial_queue"
            record_status_result(
                "parse_complete", out, len(statuses), healthy=self.__last_status_poll_healthy,
            )
        except LftpJobStatusParserError as exc:
            self.__set_status_parse_outcome(statuses)
            self.__consecutive_status_errors += 1
            self.__last_status_poll_failure_reason = "parser_error"
            self.__last_status_poll_healthy = False
            capture_private_frame(out, preparse_process_alive)
            record_status_result("parse_error", out, exception=exc)
            if self.__consecutive_status_errors < MAX_CONSECUTIVE_STATUS_ERRORS:
                self.logger.warning(f"Ignoring status error (count={self.__consecutive_status_errors})")
            else:
                record_status_result("health", healthy=False, exception=exc)
                raise
        except Exception:
            self.__last_status_parse_outcome = "hard_error"
            raise
        if statuses is not None:
            self.__annotate_status_path_pairs(statuses)
            capture_private_frame(out, preparse_process_alive, statuses)
        if not statuses and getattr(self, "_Lftp__status_poll_needs_connection_grace", False) and not self.__pending_error:
            self.__status_poll_needs_connection_grace = False
            used_connection_grace = True
            input_phase = "connection_grace"
            connection_grace_timeout = max(STATUS_POLL_PROMPT_READY_TIMEOUT_SECONDS, 5.0)
            self.__last_status_parse_outcome = "not_attempted"
            out = poll_response(connection_grace_timeout)
            if out is None:
                return []
            try:
                try:
                    preparse_process_alive = self.__process.isalive()
                except Exception:
                    preparse_process_alive = False
                _record_lftp_preparse_stderr(
                    safe_trace_poll_correlation, out, preparse_process_alive,
                    getattr(self, "_Lftp__breadcrumb_trace", None),
                )
                terminal_scan = _record_lftp_mirror_terminal_evidence(
                    getattr(self, "_Lftp__breadcrumb_trace", None), safe_trace_poll_correlation,
                    out, source="post_command", complete=not self.__last_command_timed_out,
                )
                record_status_result("parse_started", out)
                statuses = self.__job_status_parser.parse(out)
                self.__set_status_parse_outcome(statuses)
                self.__consecutive_status_errors = 0
                self.__last_status_poll_healthy = not self.__last_command_timed_out and \
                    self.last_status_parse_outcome != "partial_queue"
                record_status_result(
                    "parse_complete", out, len(statuses), healthy=self.__last_status_poll_healthy,
                )
            except LftpJobStatusParserError as exc:
                self.__set_status_parse_outcome(statuses)
                self.__consecutive_status_errors += 1
                self.__last_status_poll_failure_reason = "parser_error"
                self.__last_status_poll_healthy = False
                capture_private_frame(out, preparse_process_alive)
                record_status_result("parse_error", out, exception=exc)
                if self.__consecutive_status_errors < MAX_CONSECUTIVE_STATUS_ERRORS:
                    self.logger.warning(f"Ignoring status error (count={self.__consecutive_status_errors})")
                else:
                    record_status_result("health", healthy=False, exception=exc)
                    raise
            except Exception:
                self.__last_status_parse_outcome = "hard_error"
                raise
            if statuses is not None:
                self.__annotate_status_path_pairs(statuses)
                capture_private_frame(out, preparse_process_alive, statuses)
        if isinstance(statuses, list) and not statuses and self.__last_status_poll_healthy is True and \
                self.__last_status_poll_failure_reason is None:
            _record_lftp_empty_status_terminal_observation(
                getattr(self, "_Lftp__breadcrumb_trace", None), safe_trace_poll_correlation,
                terminal_scan, healthy=True, prompt_complete=not self.__last_command_timed_out,
                prior_parse_outcome=prior_parse_outcome,
            )
        if not self.__last_status_poll_healthy and self.__last_status_poll_failure_reason is None:
            self.__last_status_poll_failure_reason = "unhealthy_snapshot"
        self.__record_incoming_recovery_status_observation(
            out, statuses, preceded_timeout=preceded_timeout,
            used_connection_grace=used_connection_grace,
            enabled=callable(diagnostic_recorder),
        )
        self.__record_incoming_recovery_status_completion(diagnostic_recorder, statuses)
        try:
            self._last_status_diagnostic_input = {
                "poll_correlation": safe_trace_poll_correlation,
                "input_phase": input_phase,
                "parser_outcome": self.last_status_parse_outcome,
            }
        except Exception:
            pass
        record_status_result(
            "health", status_count=(len(statuses) if statuses is not None else None),
            healthy=self.__last_status_poll_healthy,
        )
        return self._mirror_window.observe(
            statuses, self.__last_status_poll_healthy,
            trace=getattr(self, "_Lftp__breadcrumb_trace", None), poll=safe_trace_poll_correlation,
        )

    @cached_property
    def _mirror_window(self) -> MirrorWindow:
        return MirrorWindow()

    def __annotate_status_path_pairs(self, statuses: List[LftpJobStatus]):
        if not self.__path_pairs_by_id:
            return
        for status in statuses:
            remote_matches = {
                pair_id for pair_id, pair in self.__path_pairs_by_id.items()
                if Lftp.__path_is_within(status.remote_path, pair["remote_path"])
            }
            local_matches = {
                pair_id for pair_id, pair in self.__path_pairs_by_id.items()
                if Lftp.__path_is_within(status.local_path, pair["local_path"])
            }
            # Recovery resumes individual leaves beneath the staging root,
            # which is intentionally outside the final local Path Pair.
            # A unique remote match still supplies an exact pair-relative
            # identity in that case.  Retain the existing rejection when the
            # local path resolves to another configured pair.
            if len(remote_matches) == 0:
                annotation_result = "unscoped"
                annotation_reason = "remote_no_match"
            elif len(remote_matches) > 1:
                annotation_result = "unscoped"
                annotation_reason = "remote_multiple_matches"
            elif local_matches and remote_matches != local_matches:
                annotation_result = "unscoped"
                annotation_reason = "local_conflict"
            elif not local_matches:
                annotation_result = "selected"
                annotation_reason = "remote_only"
            else:
                annotation_result = "selected"
                annotation_reason = "matched"
            _record_lftp_path_pair_annotation(
                getattr(self, "_Lftp__breadcrumb_trace", None),
                status,
                len(remote_matches),
                len(local_matches),
                annotation_result,
                annotation_reason,
            )
            if annotation_result != "selected":
                continue
            pair_id = next(iter(remote_matches))
            pair = self.__path_pairs_by_id[pair_id]
            status.path_pair_id = pair_id
            status.path_pair_name = pair["name"]
            # Job output names only the basename.  Once a status is proven to
            # belong to one Path Pair, its remote path supplies the canonical
            # pair-relative identity used by the model and controller.
            relative_path = os.path.relpath(
                Lftp.__normalize_path(status.remote_path),
                Lftp.__normalize_path(pair["remote_path"]),
            )
            if relative_path not in ("", ".") and not relative_path.startswith(".." + os.sep):
                status.name = relative_path

    @staticmethod
    def __path_is_within(path: Optional[str], root: str) -> bool:
        if path is None:
            return False
        normalized_path = Lftp.__normalize_path(path)
        normalized_root = Lftp.__normalize_path(root)
        try:
            common = os.path.commonpath([normalized_path, normalized_root])
        except ValueError:
            return False
        return common == normalized_root

    @staticmethod
    def __normalize_path(path: str) -> str:
        return os.path.normpath(path)

    @staticmethod
    def __status_matches_paths(status: LftpJobStatus, remote_root: str, local_root: str) -> bool:
        remote_matches = Lftp.__path_is_within(status.remote_path, remote_root)
        local_matches = Lftp.__path_is_within(status.local_path, local_root)
        return remote_matches and local_matches

    @classmethod
    def __file_resume_artifacts(
            cls, local_dir: str, name: str, expected_size: Optional[int] = None,
            breadcrumb_trace: object = None, flow_id: object = None,
    ) -> tuple[bool, bool]:
        """Return (one target exists, it has a valid matching pget map).

        LFTP's multi-connection pget resume requires the segment map beside the
        target.  This snapshot is intentionally non-mutating: a map is either
        valid and authorizes pget, absent and authorizes contiguous get, or it
        is unsafe and fails before queueing.  Both the direct and historical
        ``.lftp`` forms are inspected so an ambiguous artifact cannot fall
        through to get -c.
        """
        local_root, target_paths = cls.__file_artifact_paths(local_dir, name)
        target_identity = "{}|{}".format(local_dir, name)

        def record(
                classification: str,
                *,
                target_presence: str = "unknown",
                sidecar_presence: str = "unknown",
                sidecar_size: str = "unknown",
        ) -> None:
            _record_lftp_sidecar_breadcrumb(
                breadcrumb_trace,
                classification,
                target_identity,
                target_presence=target_presence,
                sidecar_presence=sidecar_presence,
                sidecar_size=sidecar_size,
                flow_id=flow_id,
            )

        targets: list[tuple[int, Optional[str]]] = []
        status_paths: list[str] = []
        for target_path, status_path in target_paths:
            if not cls.__is_lexically_and_really_contained(target_path, local_root):
                record("unsafe")
                raise LftpError("LFTP queue target is outside the local directory")
            status_paths.append(status_path)
            if not cls.__is_lexically_and_really_contained(status_path, local_root):
                # The only ordinary reason a derived sibling escapes the
                # resolved root is that it is a link/reparse point. Do not
                # follow it or downgrade it to a get resume.
                record("unsafe")
                raise LftpError("LFTP queue status sidecar is unsafe; use Delete Local before Queue")
            try:
                target_info = os.stat(target_path, follow_symlinks=False)
            except FileNotFoundError:
                continue
            except OSError as error:
                record("unsafe")
                raise LftpError("LFTP queue target is unsafe; use Delete Local before Queue") from error
            if cls.__is_link_or_reparse(target_path, target_info):
                record("unsafe", target_presence="known")
                raise LftpError("LFTP queue target must be a regular file")
            if not stat.S_ISREG(target_info.st_mode):
                record("unsafe", target_presence="known")
                raise LftpError("LFTP queue target must be a regular file")
            try:
                status_info = os.stat(status_path, follow_symlinks=False)
            except FileNotFoundError:
                status_path = None
            except OSError as error:
                record("unsafe", target_presence="known")
                raise LftpError("LFTP queue status sidecar is unsafe; use Delete Local before Queue") from error
            targets.append((target_info.st_size, status_path))

        for status_path in status_paths:
            if any(target_status_path == status_path for _, target_status_path in targets):
                continue
            try:
                os.stat(status_path, follow_symlinks=False)
            except FileNotFoundError:
                continue
            except OSError as error:
                record("unsafe")
                raise LftpError("LFTP queue status sidecar is unsafe; use Delete Local before Queue") from error
            record("orphan", target_presence="known", sidecar_presence="known")
            raise LftpError("LFTP queue status sidecar is an orphan; use Delete Local before Queue")

        if not targets:
            record("missing", target_presence="known", sidecar_presence="known")
            return False, False
        if len(targets) != 1:
            record("ambiguous", target_presence="known", sidecar_presence="known")
            raise LftpError("LFTP queue has ambiguous local partial artifacts; use Delete Local before Queue")

        payload_size, status_path = targets[0]
        if status_path is None:
            record("valid", target_presence="known", sidecar_presence="known")
            return True, False
        try:
            status_info = os.stat(status_path, follow_symlinks=False)
        except OSError as error:
            record("unsafe", target_presence="known", sidecar_presence="unknown")
            raise LftpError("LFTP queue status sidecar is unsafe; use Delete Local before Queue") from error
        if cls.__is_link_or_reparse(status_path, status_info) or not stat.S_ISREG(status_info.st_mode):
            record("unsafe", target_presence="known", sidecar_presence="known")
            raise LftpError("LFTP queue status sidecar is unsafe; use Delete Local before Queue")
        checkpoint = cls.__read_pget_status_file(status_path)
        if checkpoint is None:
            record("malformed", target_presence="known", sidecar_presence="known")
            raise LftpError("LFTP queue status sidecar is invalid; use Delete Local before Queue")
        if type(expected_size) is int and expected_size >= 0 and \
                checkpoint.total_size != expected_size:
            record("stale", target_presence="known", sidecar_presence="known", sidecar_size="unknown")
            raise LftpError("LFTP queue status sidecar is stale; use Delete Local before Queue")
        if checkpoint.base_segment_overrun and payload_size != checkpoint.total_size:
            record("malformed", target_presence="known", sidecar_presence="known")
            raise LftpError("LFTP queue status sidecar is invalid for this payload; use Delete Local before Queue")
        record("valid", target_presence="known", sidecar_presence="known", sidecar_size="known")
        return True, True

    @classmethod
    def get_safe_file_artifact_delete_paths(cls, local_dir: str, name: str) -> tuple[str, ...]:
        """Return app-owned exact file/map paths that Delete Local may remove.

        This is deliberately distinct from queue resume validation: malformed
        maps are unsafe to resume, but a regular malformed map is safe for the
        user-authorized Delete Local repair to remove.  More than one direct or
        historical-temp form is ambiguous and remains fail-closed.
        """
        cls.__validate_queue_name(name)
        local_root, target_paths = cls.__file_artifact_paths(local_dir, name)
        try:
            root_info = os.lstat(local_root)
        except OSError as error:
            raise LftpError("Delete Local staging directory is unsafe") from error
        if cls.__is_link_or_reparse(local_root, root_info) or not stat.S_ISDIR(root_info.st_mode):
            raise LftpError("Delete Local staging directory is unsafe")

        forms: list[tuple[str, ...]] = []
        for target_path, status_path in target_paths:
            existing: list[str] = []
            for path in (target_path, status_path):
                if not cls.__is_lexically_and_really_contained(path, local_root):
                    raise LftpError("Delete Local staging artifact is unsafe")
                try:
                    info = os.lstat(path)
                except FileNotFoundError:
                    continue
                except OSError as error:
                    raise LftpError("Delete Local staging artifact is unsafe") from error
                if cls.__is_link_or_reparse(path, info) or not stat.S_ISREG(info.st_mode):
                    raise LftpError("Delete Local staging artifact is unsafe")
                existing.append(path)
            if existing:
                forms.append(tuple(existing))
        if len(forms) > 1:
            raise LftpError("Delete Local has ambiguous local partial artifacts")
        return forms[0] if forms else ()

    @classmethod
    def __file_artifact_paths(cls, local_dir: str, name: str) -> tuple[str, tuple[tuple[str, str], ...]]:
        local_root = os.path.abspath(os.path.normpath(local_dir))
        local_name = os.path.join(*name.split("/"))
        targets = (
            os.path.join(local_root, local_name),
            os.path.join(local_root, local_name + cls.__LFTP_TEMP_FILE_SUFFIX),
        )
        return local_root, tuple((target, target + cls.__PGET_STATUS_FILE_SUFFIX) for target in targets)

    @staticmethod
    def __read_pget_status_file(status_path: str) -> Optional[LftpPgetStatus]:
        try:
            with open(status_path, "rb") as handle:
                return parse_lftp_pget_status_bytes(
                    handle.read(MAX_LFTP_PGET_STATUS_BYTES + 1)
                )
        except (OSError, UnicodeError):
            return None

    @classmethod
    def __allow_legacy_get_resume(cls, local_dir: str, name: str, expected_size: int) -> bool:
        """Verify the physical constraints for a v0.9.2 contiguous upgrade.

        This is intentionally narrower than ordinary sidecarless get -c: a
        legacy timestamp cannot bind pget's non-contiguous segment map.  One
        contained regular target, no status map, and a bounded partial are the
        minimum physical evidence required before asking LFTP to continue it.
        """
        if type(expected_size) is not int or expected_size < 0:
            raise LftpError("Legacy resume requires a valid remote size")
        local_root = os.path.abspath(os.path.normpath(local_dir))
        local_name = os.path.join(*name.split("/"))
        targets: list[os.stat_result] = []
        for target_path in (
                os.path.join(local_root, local_name),
                os.path.join(local_root, local_name + cls.__LFTP_TEMP_FILE_SUFFIX),
        ):
            status_path = target_path + cls.__PGET_STATUS_FILE_SUFFIX
            if not cls.__is_lexically_and_really_contained(target_path, local_root) or \
                    not cls.__is_lexically_and_really_contained(status_path, local_root):
                raise LftpError("LFTP legacy resume target is outside the local directory")
            try:
                status_info = os.stat(status_path, follow_symlinks=False)
            except FileNotFoundError:
                status_info = None
            except OSError as error:
                raise LftpError("LFTP legacy resume status sidecar is unsafe") from error
            if status_info is not None:
                raise LftpError("Cannot migrate a legacy partial with an LFTP pget status map")
            try:
                target_info = os.stat(target_path, follow_symlinks=False)
            except FileNotFoundError:
                continue
            except OSError as error:
                raise LftpError("LFTP legacy resume target is unsafe") from error
            if cls.__is_link_or_reparse(target_path, target_info) or not stat.S_ISREG(target_info.st_mode):
                raise LftpError("LFTP legacy resume target must be a regular file")
            targets.append(target_info)
        if len(targets) != 1:
            raise LftpError("Legacy resume requires exactly one local partial")
        if targets[0].st_size > expected_size:
            raise LftpError("Legacy resume partial exceeds the remote size")
        return True

    @staticmethod
    def __is_lexically_and_really_contained(path: str, root: str) -> bool:
        try:
            path_abs = os.path.abspath(os.path.normpath(path))
            root_abs = os.path.abspath(os.path.normpath(root))
            lexical_common = os.path.commonpath([path_abs, root_abs])
            real_common = os.path.commonpath([
                os.path.realpath(path_abs),
                os.path.realpath(root_abs),
            ])
        except (OSError, ValueError):
            return False
        return (
            os.path.normcase(lexical_common) == os.path.normcase(root_abs)
            and os.path.normcase(real_common) == os.path.normcase(os.path.realpath(root_abs))
        )

    @staticmethod
    def __is_link_or_reparse(path: str, file_info: Optional[os.stat_result] = None) -> bool:
        try:
            file_info = file_info or os.stat(path, follow_symlinks=False)
        except FileNotFoundError:
            return False
        except OSError:
            return True
        if stat.S_ISLNK(file_info.st_mode):
            return True
        reparse_attribute = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)
        return bool(getattr(file_info, "st_file_attributes", 0) & reparse_attribute)

    @staticmethod
    def __validate_queue_name(name: str) -> None:
        if (
            not isinstance(name, str)
            or not name
            or os.path.isabs(name)
            or os.path.splitdrive(name)[0]
            or "\\" in name
            or any(part in {"", ".", ".."} for part in name.split("/"))
        ):
            raise LftpError("LFTP queue name must be a safe relative path")

    @classmethod
    def is_valid_pget_status_file(cls, status_path: str) -> bool:
        """Whether a PGET sidecar is a safe, resumable checkpoint.

        This accepts paired segment maps and conservative base-only maps.
        Neither form is completion proof; the sidecar remains resume metadata
        until a later physical scan observes completion without it.
        """
        return cls.__read_pget_status_file(status_path) is not None

    @staticmethod
    def has_contiguous_prefix(path: str, expected: os.stat_result) -> bool:
        """Reject a sparse or replaced partial before a sidecarless resume."""
        if not hasattr(os, "SEEK_HOLE") or not hasattr(os, "O_NOFOLLOW"):
            return False
        try:
            descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            try:
                current = os.fstat(descriptor)
                return os.path.samestat(expected, current) and stat.S_ISREG(current.st_mode) and \
                    expected.st_size == current.st_size and expected.st_ctime_ns == current.st_ctime_ns and \
                    os.lseek(descriptor, 0, os.SEEK_HOLE) == current.st_size
            finally:
                os.close(descriptor)
        except OSError:
            return False

    def queue(self,
              name: str,
              is_dir: bool,
              remote_base_dir_path: Optional[str] = None,
              local_base_dir_path: Optional[str] = None,
              exclude_patterns: str | Iterable[str | ExactPathExclusion] | None = None,
              allow_resume: bool = True,
              allow_legacy_get_resume: bool = False,
              expected_size: Optional[int] = None,
              trace_flow_id: Optional[str] = None,
              diagnostic_recorder: object = None):
        """
        Queues a job for download
        This method may cause an exception to be generated in a later method call:
          * Wrong type (is_dir) is specified
          * File/folder does not exist
        :param name: name of file or folder to download
        :param is_dir: true if folder, false if file
        :return:
        """
        self.__validate_queue_name(name)
        remote_dir = remote_base_dir_path if remote_base_dir_path is not None else self.__base_remote_dir_path
        local_dir = local_base_dir_path if local_base_dir_path is not None else self.__base_local_dir_path

        has_existing_target = False
        has_valid_pget_map = False
        if not is_dir:
            has_existing_target, has_valid_pget_map = self.__file_resume_artifacts(
                local_dir, name, expected_size if allow_resume else None,
                getattr(self, "_Lftp__breadcrumb_trace", None),
                trace_flow_id,
            )
        legacy_get_resume = False
        if allow_legacy_get_resume:
            if is_dir or allow_resume:
                raise LftpError("Legacy resume is only valid for a changed file without a source binding")
            # A timestamp alone is not a partial.  With an empty, already
            # validated artifact snapshot, choose the normal fresh transfer.
            if has_existing_target:
                legacy_get_resume = self.__allow_legacy_get_resume(local_dir, name, expected_size)  # type: ignore[arg-type]
        if not is_dir and not allow_resume and has_existing_target:
            # LFTP pget without -c does not clobber a pre-existing target.
            # Do not queue a transfer that will predictably fail, and do not
            # delete or rename a user's staging artifact outside the existing
            # Delete Local lifecycle.  In particular, get -e could leave a
            # pget map beside a differently configured temporary target.
            if not legacy_get_resume:
                raise LftpError(
                    "Cannot safely restart a changed remote file while a local partial exists; "
                    "use Delete Local before Queue"
                )
        small_fresh = (not has_existing_target and type(expected_size) is int
                       and 0 <= expected_size < self.__fresh_get_limit)
        use_get = not is_dir and not has_valid_pget_map and (has_existing_target or small_fresh)
        parts = [
            "queue",
            "mirror" if is_dir else ("get" if use_get else "pget"),
        ]
        if is_dir or allow_resume or not has_existing_target or legacy_get_resume:
            parts.append("-c")
        if is_dir:
            user_exclude_patterns, exact_exclude_paths = partition_transfer_exclusions(exclude_patterns)
            if user_exclude_patterns:
                parts.extend(
                    "--exclude-glob {}".format(Lftp.__quote_command_argument(pattern))
                    for pattern in user_exclude_patterns
                )
            # LFTP's glob exclusions match basenames at every depth.  Its
            # regex exclusion is evaluated against the source-root-relative
            # path, so anchors make this an exact leaf exclusion.
            parts.extend(
                "--exclude {}".format(Lftp.__quote_command_argument(
                    "^{}$".format(re.escape(exact_path.relative_path))
                ))
                for exact_path in exact_exclude_paths
            )

        parts.append(Lftp.__quote_command_argument("{remote_dir}/{filename}".format(
            remote_dir=remote_dir,
            filename=name,
        )))
        if is_dir:
            parts.append(Lftp.__quote_command_argument("{local_dir}/".format(local_dir=local_dir)))
        else:
            local_destination = "{local_dir}/".format(local_dir=local_dir)
            if "/" in name:
                local_destination = os.path.join(local_dir, *name.split("/"))
                if not self.__is_lexically_and_really_contained(local_destination, local_dir):
                    raise LftpError("LFTP queue target is outside the local directory")
                try:
                    os.makedirs(os.path.dirname(local_destination), exist_ok=True)
                except OSError as error:
                    raise LftpError("LFTP queue target directory is unsafe") from error
            parts.extend([
                "-o",
                Lftp.__quote_command_argument(local_destination),
            ])
        command = " ".join(parts)
        command_metrics = None
        if _safe_lftp_queue_trace_flow(trace_flow_id) is not None and _breadcrumb_effectively_enabled(
                getattr(self, "_Lftp__breadcrumb_trace", None), LFTP_COMMAND_TRACE_CATEGORY, "debug",
        ):
            try:
                command_byte_length = len(command.encode("utf-8", "surrogateescape"))
            except UnicodeEncodeError:
                command_byte_length = -1
            command_metrics = (
                len(parts), len(user_exclude_patterns) + len(exact_exclude_paths) if is_dir else 0,
                command_byte_length,
            )
        self.logger.debug("queue command: %s", command)
        trace_kwargs: dict[str, object] = {
                "require_prompt_ready": False,
                "low_latency": True,
        }
        if _safe_lftp_queue_trace_flow(trace_flow_id) is not None:
            trace_kwargs.update({
                "trace_command_kind": "mirror" if is_dir else ("get" if use_get else "pget"),
                "trace_flow_id": trace_flow_id,
            })
            if command_metrics is not None:
                trace_kwargs["trace_command_metrics"] = command_metrics
        if callable(diagnostic_recorder):
            trace_kwargs["diagnostic_recorder"] = diagnostic_recorder
        trace = getattr(self, "_Lftp__breadcrumb_trace", None)
        if _lftp_pty_trace_enabled(trace, "debug") or _lftp_pty_trace_enabled(trace, "warning"):
            try:
                trace_kwargs["trace_pty_correlation"] = "lftp-pty:" + secrets.token_hex(8)
            except Exception:
                # The Queue command must retain its original admission path
                # when optional breadcrumb setup is unavailable.
                pass
        self.__run_command(command, **trace_kwargs)

    def kill(self,
             name: str,
             path_pair_id: Optional[str] = None,
             remote_path: Optional[str] = None,
             local_path: Optional[str] = None,
             trace_poll_correlation: Optional[str] = None) -> bool:
        """
        Kill a queued or running job
        :param name:
        :return: True if job of given name was found, False otherwise
        """
        stop_correlation = _safe_lftp_status_poll_correlation(trace_poll_correlation)
        used_poll_correlations: set[str] = set()

        def find_matching_jobs() -> tuple[List[LftpJobStatus], List[LftpJobStatus], bool]:
            correlation = None
            try:
                trace = getattr(self, "_Lftp__breadcrumb_trace", None)
                if stop_correlation and _lftp_private_status_frame_capture_enabled(stop_correlation, trace):
                    candidate = "lftp-poll:" + secrets.token_hex(8)
                    if candidate != stop_correlation and candidate not in used_poll_correlations:
                        correlation = candidate
                        used_poll_correlations.add(candidate)
                        trace.record(
                            "lftp", "lftp_stop_poll_link",
                            {"schema": "lftp.stop_poll_link.v1"},
                            stage="lftp_status_poll", event_type="diagnostic",
                            category=LFTP_STATUS_POLL_TRACE_CATEGORY, level="debug",
                            corr_id=correlation, flow_id=stop_correlation,
                        )
            except Exception:
                # Optional correlation must not affect Stop or status semantics.
                pass
            statuses = self.status(trace_poll_correlation=correlation) if correlation else self.status()
            if statuses is None:
                # Parser failures come back as None; treat them as an empty
                # snapshot so the retry loop can keep probing safely.
                statuses = []
            status_poll_healthy = self.last_status_poll_healthy
            matching_jobs: List[LftpJobStatus] = []
            for status in statuses:
                if status.name != name:
                    continue
                if remote_path is not None and not self.__path_is_within(status.remote_path, remote_path):
                    continue
                if local_path is not None and not self.__path_is_within(status.local_path, local_path):
                    continue
                if remote_path is None and local_path is None and path_pair_id is not None and status.path_pair_id != path_pair_id:
                    continue
                matching_jobs.append(status)
            if not matching_jobs:
                self.logger.debug(
                    "Kill poll for '%s' saw statuses: %s",
                    name,
                    [
                        {
                            "id": status.id,
                            "name": status.name,
                            "state": getattr(status.state, "name", status.state),
                            "remote_path": status.remote_path,
                            "local_path": status.local_path,
                            "path_pair_id": status.path_pair_id,
                        }
                        for status in statuses
                    ]
                )
            return statuses, matching_jobs, status_poll_healthy

        killed_any = False
        attempts = 0
        while attempts < MAX_KILL_MATCH_ATTEMPTS:
            statuses, matching_jobs, status_poll_healthy = find_matching_jobs()
            if not matching_jobs:
                if statuses:
                    break
                if not status_poll_healthy:
                    attempts += 1
                    time.sleep(0.05)
                    continue
                break
            attempts += 1
            # The snapshot can contain duplicate jobs for the same file.  Send
            # every matching id before returning, while avoiding synchronous
            # convergence polls.  The next controller refresh remains
            # responsible for publishing the authoritative post-stop state.
            for job_to_kill in matching_jobs:
                killed_any = True
                # Note: there's a chance that job ids change between when we called status
                #       and when we execute the kill command.
                if job_to_kill.state == LftpJobStatus.State.RUNNING:
                    self.logger.debug("Killing running job '{}'...".format(name))
                    self.__run_command(
                        "kill {}".format(job_to_kill.id),
                        require_prompt_ready=False,
                        low_latency=True,
                    )  # type: ignore[arg-type]
                elif job_to_kill.state == LftpJobStatus.State.QUEUED:
                    self.logger.debug("Killing queued job '{}'...".format(name))
                    self.__run_command(
                        "queue --delete {}".format(job_to_kill.id),
                        require_prompt_ready=False,
                        low_latency=True,
                    )  # type: ignore[arg-type]
                else:
                    raise NotImplementedError("Unsupported state {}".format(str(job_to_kill.state)))
            break

        if not killed_any:
            self.logger.debug("Kill failed to find job '{}'".format(name))
            return False
        return True

    def kill_all(self):
        """
        Kills are jobs, queued or downloading
        :return:
        """
        # empty the queue and kill running jobs
        self.__run_command("queue -d *", require_prompt_ready=False)  # type: ignore[arg-type]
        self.__run_command("kill all", require_prompt_ready=False, timeout_seconds=0)  # type: ignore[arg-type]

    def exit(self):
        """
        Exit the lftp instance. It cannot be used after being killed
        :return:
        """
        self.__clear_status_timeout_predecessor()
        try:
            self.kill_all()
            if self.__response_pending:
                try:
                    self.__expect_owned_prompt(STATUS_POLL_PROMPT_READY_TIMEOUT_SECONDS)
                except (pexpect.exceptions.TIMEOUT, pexpect.exceptions.EOF):
                    raise LftpError("Lftp cancellation was not acknowledged during shutdown") from None
            self.__process.sendline("exit")
        finally:
            self.__clear_status_timeout_predecessor()
            self.__process.close(force=True)

    def __settle_timed_out_status_reply(self) -> None:
        """Drain the previously sent reply on its existing PTY owner."""
        if self.last_status_poll_failure_reason != "timeout" or not self.__response_pending:
            return
        try:
            self.__expect_owned_prompt(STATUS_POLL_PENDING_DRAIN_SECONDS)
        except (pexpect.exceptions.TIMEOUT, pexpect.exceptions.EOF, OSError, LftpError):
            return
        self.__clear_status_timeout_predecessor()
        reply = self.__normalize_output(self.__decode_spawn_output(self.__process.before))
        if self.__detect_ssh_host_key_prompt(reply) or self.__detect_errors_from_output(reply):
            self.__pending_error = _STATUS_TERMINAL_FAILURE
            if _SOURCE_READ_DENIED.search(reply):
                self.__record_source_read_denied()

    def poll_transfers(self, *, command_correlation: str | None = None) -> TransferPoll:
        """Read job measurements and membership on the same terminal turn."""
        kwargs = {"trace_poll_correlation": command_correlation} if command_correlation is not None else {}
        statuses, healthy, complete = self._status_with_private_census(settle_timed_out_reply=True, **kwargs)
        positive = self._running_row_provenance(statuses) is LftpRunningRowProvenance.UNAMBIGUOUS
        rows = ()
        if complete or positive:
            try:
                rows = tuple((status.file_id, status.path_pair_id, status.remote_path,
                              status.local_path, status.type, status.state, status.job_correlation)
                             for status in statuses or ())
            except Exception:
                native_poll.note("row_projection")
                complete = positive = False
        return TransferPoll(list(statuses or []), healthy, complete, rows, positive)

    def _status_with_private_census(
            self, *, settle_timed_out_reply: bool = False, **kwargs: object,
    ) -> tuple[Optional[List[LftpJobStatus]], bool, bool]:
        """Return membership authority with the exact poll result, fail closed."""
        self.__positive_running_rows = None
        statuses = self.status(**kwargs)
        healthy = self.last_status_poll_healthy is True
        if settle_timed_out_reply and not healthy:
            # Free the terminal even if the controller cannot schedule the next
            # poll. The discarded reply cannot make this snapshot authoritative.
            self.__settle_timed_out_status_reply()
        try:
            alive = self.__process.isalive() is True
            complete = self.__job_status_parser.last_census_complete is True
        except Exception:
            alive = complete = False
        usable = (statuses is not None and healthy and alive and
                  getattr(self, "_Lftp__last_command_timed_out", None) is False)
        if usable and getattr(self.__job_status_parser, "last_running_row_provenance", None) is \
                LftpRunningRowProvenance.UNAMBIGUOUS:
            self.__positive_running_rows = statuses
        if not usable:
            native_poll.note("unhealthy" if not healthy else "not_alive" if not alive else "unusable_reply")
        return statuses, healthy, usable and complete

    def _running_row_provenance(self, statuses: Optional[List[LftpJobStatus]]) -> LftpRunningRowProvenance:
        """Return display evidence only for the exact result of the same poll."""
        if statuses is not None and statuses is getattr(self, "_Lftp__positive_running_rows", None):
            return LftpRunningRowProvenance.UNAMBIGUOUS
        return LftpRunningRowProvenance.UNAVAILABLE

    def force_close(self) -> None:
        """Interrupt a blocked PTY operation during controller teardown only."""
        self.__clear_status_timeout_predecessor()
        try:
            self.__process.close(force=True)
        except (OSError, pexpect.exceptions.ExceptionPexpect):
            self.logger.debug("Lftp process was already closed during forced teardown")
        finally:
            self.__clear_status_timeout_predecessor()

    # Mark decorators as static (must be at end of class)
    # Source: https://stackoverflow.com/a/3422823
    with_check_process = staticmethod(with_check_process)  # type: ignore[arg-type]
