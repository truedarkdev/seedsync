"""Ordered, bounded JSONL output for the process-private status capture."""

from __future__ import annotations

import json
import logging
import os
import secrets
import time
from contextlib import suppress
from dataclasses import dataclass
from enum import Enum
from threading import Condition, Thread

from common import Constants


_SCHEMA = "seedsync.private-status-join.v1"
_TAIL_BYTES = 512
_MAX_PENDING_BYTES = 4 * 1024 * 1024
_SHUTDOWN_SECONDS = 1.0
_LOG = logging.getLogger(Constants.SERVICE_NAME + ".PrivateObservation")
_ENVELOPE_FIELDS = frozenset({"schema", "sequence", "phase", "target_ref", "monotonic_ns", "wall_ns"})


class CaptureResult(Enum):
    DRAINED = "drained"
    INCOMPLETE = "incomplete"
    FAILED = "failed"
    TIMED_OUT = "timed_out"

    def __bool__(self) -> bool:
        return self is CaptureResult.DRAINED


@dataclass(frozen=True)
class CaptureDestination:
    directory: str
    target_ref: str
    limit: int

    def __post_init__(self) -> None:
        if self.limit < _TAIL_BYTES or len(self.target_ref) > 64 or not self.target_ref.isascii() or not self.target_ref.isalnum():
            raise ValueError("invalid private capture destination")


def encode_record(record: dict[str, object]) -> bytes:
    return (json.dumps(record, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")


def _envelope(destination: CaptureDestination, sequence: int, phase: str) -> dict[str, object]:
    return {"schema": _SCHEMA, "sequence": sequence, "phase": phase, "target_ref": destination.target_ref,
            "monotonic_ns": str(time.monotonic_ns()), "wall_ns": str(time.time_ns())}


def _encode_payload(details: dict[str, object]) -> bytes:
    payload = {key: value for key, value in details.items() if key not in _ENVELOPE_FIELDS}
    if metadata := {key: details[key] for key in _ENVELOPE_FIELDS if key in details}:
        payload["payload_metadata"] = metadata
    return encode_record(payload)[1:-2]


def _append(fd: int, data: bytes | bytearray) -> None:
    remaining = memoryview(data)
    while remaining:
        written = os.write(fd, remaining)
        if written <= 0:
            raise OSError("private capture made no write progress")
        remaining = remaining[written:]


def _warn(message: str) -> None:
    with suppress(Exception):
        _LOG.warning(message)


class PrivateCapture:
    """One append owner per service episode. The condition guards only memory."""

    def __init__(self, *, pending_bytes: int = _MAX_PENDING_BYTES):
        self.pid = os.getpid()
        self._changed = Condition()
        self._pending_limit = pending_bytes
        self._reset()

    def _reset(self) -> None:
        self._destination: CaptureDestination | None = None
        self._thread: Thread | None = None
        self._pending = bytearray()
        self._in_flight = 0
        self._sequence = 0
        self._size = 0
        self._fingerprints: dict[str, bytes] = {}
        self._closing = self._warn_end = False
        self._coverage = CaptureResult.DRAINED
        self._episode = object()

    def begin(self) -> bool:
        """Begin a fresh episode once the previous writer has retired."""
        with self._changed:
            if self._thread is not None and self._thread.is_alive():
                return False
            self._reset()
            return True

    def _queue(self, data: bytes) -> None:
        self._pending.extend(data)
        self._size += len(data)
        self._sequence += 1

    def _end(self, data: bytes, *, incomplete: bool = False) -> None:
        self._queue(data)
        self._closing = True
        self._coverage = CaptureResult.INCOMPLETE
        self._warn_end = incomplete

    def _gap(self, destination: CaptureDestination, phase: str, reason: str) -> None:
        self._end(encode_record({**_envelope(destination, self._sequence, "capture_incomplete"),
                                 "failed_phase": phase, "reason": reason}), incomplete=True)

    def record(self, destination: CaptureDestination, phase: str, details: dict[str, object], *,
               fingerprint: bytes | None = None, end: bool = False) -> None:
        """Freeze producer data before taking the bounded admission lock."""
        episode = self._episode
        if self._closing:
            return
        if len(phase) > 64 or not phase.isascii() or not phase.isidentifier():
            raise ValueError("invalid private capture phase")
        payload = _encode_payload(details)
        with self._changed:
            if self._closing or self._episode is not episode:
                return
            if (active := self._destination) is not None:
                if (active.directory, active.target_ref) != (destination.directory, destination.target_ref):
                    self._gap(active, phase, "destination_changed")
                    self._changed.notify_all()
                    return
                destination = active
            if fingerprint is not None and self._fingerprints.get(phase) == fingerprint:
                return
            envelope = encode_record(_envelope(destination, self._sequence, phase))
            frame_bytes = len(envelope) + len(payload) + bool(payload)
            if self._size + frame_bytes > destination.limit - _TAIL_BYTES:
                self._end(encode_record({"schema": _SCHEMA, "phase": "capture_limit", "sequence": self._sequence,
                                         "later_events_omitted": True}))
            elif end and frame_bytes > _TAIL_BYTES:
                self._gap(destination, phase, "capture_terminal_size")
            elif not end and self._in_flight + len(self._pending) + frame_bytes > self._pending_limit:
                self._gap(destination, phase, "capture_backlog")
            else:
                data = envelope[:-2] + b"," + payload + b"}\n" if payload else envelope
                if end:
                    self._end(data, incomplete=True)
                else:
                    self._queue(data)
                    if fingerprint is not None:
                        self._fingerprints[phase] = fingerprint
            if self._thread is None:
                self._destination = destination
                try:
                    thread = Thread(target=self._write, args=(destination,), name="private-status-writer", daemon=True)
                    thread.start()
                except Exception:
                    self._pending.clear()
                    self._closing = True
                    self._coverage = CaptureResult.FAILED
                else:
                    self._thread = thread
            self._changed.notify_all()

    def flush(self, timeout: float = _SHUTDOWN_SECONDS) -> CaptureResult:
        """Wait for admitted bytes and report the current coverage explicitly."""
        with self._changed:
            if not self._changed.wait_for(lambda: not self._pending and not self._in_flight, timeout):
                return CaptureResult.TIMED_OUT
            return self._coverage

    def close(self, timeout: float = _SHUTDOWN_SECONDS) -> CaptureResult:
        """Stop admission and drain within the caller's shutdown budget."""
        with self._changed:
            self._closing = True
            thread = self._thread
            if thread is None:
                return self._coverage
            self._changed.notify_all()
        thread.join(timeout)
        with self._changed:
            if not thread.is_alive():
                return self._coverage
            if self._coverage is CaptureResult.DRAINED and (self._in_flight or self._pending):
                assert self._destination is not None
                self._gap(self._destination, "capture_shutdown", "drain_timeout")
            return CaptureResult.TIMED_OUT

    def _write(self, destination: CaptureDestination) -> None:
        fd: int | None = None
        size = sequence = 0
        try:
            while True:
                with self._changed:
                    self._changed.wait_for(lambda: self._pending or self._closing)
                    if not self._pending:
                        break
                    data, self._pending = self._pending, bytearray()
                    self._in_flight = len(data)
                    next_sequence = self._sequence
                    warn_end = self._warn_end
                if fd is None:
                    path = os.path.join(destination.directory, "status-join-{}.jsonl".format(secrets.token_hex(12)))
                    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_APPEND | getattr(os, "O_BINARY", 0)
                    fd = os.open(path, flags, 0o600)
                _append(fd, data)
                if warn_end:
                    _warn("Private status join capture incomplete")
                size += len(data)
                del data
                sequence = next_sequence
                with self._changed:
                    self._in_flight = 0
                    self._changed.notify_all()
        except Exception:
            with self._changed:
                self._closing = True
                self._coverage = CaptureResult.FAILED
                self._pending.clear()
            if fd is not None:
                with suppress(Exception):
                    self._recover(fd, destination, sequence, size)
            _warn("Private status join capture failed; coverage is incomplete")
        finally:
            if fd is not None:
                try:
                    os.close(fd)
                except OSError:
                    _warn("Private status join capture failed to close; coverage is incomplete")
                    with self._changed:
                        self._coverage = CaptureResult.FAILED
            with self._changed:
                self._in_flight = 0
                self._changed.notify_all()

    @staticmethod
    def _recover(fd: int, destination: CaptureDestination, sequence: int, size: int) -> None:
        """Remove a partial batch before attempting to persist its terminal gap."""
        os.ftruncate(fd, size)
        try:
            _append(fd, encode_record({**_envelope(destination, sequence, "capture_incomplete"),
                                       "failed_phase": "capture_write", "reason": "storage_error"}))
        except Exception:
            os.ftruncate(fd, size)


_process_capture = PrivateCapture()


def process_capture() -> PrivateCapture:
    global _process_capture
    if _process_capture.pid != os.getpid():
        _process_capture = PrivateCapture()
    return _process_capture
