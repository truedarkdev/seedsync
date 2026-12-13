from __future__ import annotations

import json
import os
import stat
import time
from pathlib import Path
from threading import Event, Thread, current_thread
from unittest.mock import patch

import pytest

from common import ServiceExit
from controller import private_observation, private_status_writer
from controller.private_status_writer import CaptureDestination, CaptureResult, PrivateCapture
from seedsync import Seedsync
from tests.private_capture_fixture import reset_private_capture


def read_files(directory: Path):
    return [path.read_text(encoding="utf-8").splitlines() for path in directory.glob("status-join-*.jsonl")]


def test_writer_keeps_immutable_order_and_bounds_held_append(tmp_path):
    writer = PrivateCapture(pending_bytes=480)
    destination = CaptureDestination(str(tmp_path), "opaque", 2 * 1024 * 1024)
    entered, release = Event(), Event()
    append = private_status_writer._append
    producer = current_thread()

    def hold(fd, data):
        assert current_thread() is not producer
        if not entered.is_set():
            entered.set()
            assert release.wait(5)
        append(fd, data)

    snapshot = {"values": [17], "reference": "first"}
    try:
        with patch.object(private_status_writer, "_append", side_effect=hold):
            before = time.monotonic_ns()
            writer.record(destination, "first", snapshot, fingerprint=b"same")
            after = time.monotonic_ns()
            assert entered.wait(5)
            snapshot["values"].append(18)
            writer.record(destination, "first", snapshot, fingerprint=b"same")
            writer.record(destination, "second", {"values": [19]})
            writer.record(destination, "overflow", {"text": "x" * 512})
            writer.record(destination, "too_late", {})
            assert writer.flush(0) is CaptureResult.TIMED_OUT
            release.set()
            assert writer.close(5) is CaptureResult.INCOMPLETE
    finally:
        release.set()
        writer.close(5)
    path, = tmp_path.glob("status-join-*.jsonl")
    if os.name == "posix":
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
    rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
    assert [row["sequence"] for row in rows] == [0, 1, 2]
    assert [row["phase"] for row in rows] == ["first", "second", "capture_incomplete"]
    assert rows[0]["values"] == [17]
    assert before <= int(rows[0]["monotonic_ns"]) <= after
    assert rows[2]["reason"] == "capture_backlog" and rows[2]["failed_phase"] == "overflow"


def test_shutdown_timeout_refuses_second_owner_until_retired(tmp_path):
    writer = PrivateCapture()
    entered, release = Event(), Event()
    destination = CaptureDestination(str(tmp_path), "opaque", 2 * 1024 * 1024)
    append = private_status_writer._append

    def hold(fd, data):
        entered.set()
        assert release.wait(5)
        append(fd, data)

    try:
        with patch.object(private_status_writer, "_append", side_effect=hold):
            writer.record(destination, "before_close", {})
            assert entered.wait(5)
            started = time.monotonic()
            assert writer.close(0.04) is CaptureResult.TIMED_OUT
            assert time.monotonic() - started < 0.6
            assert not writer.begin()
            writer.record(destination, "unadmitted_after_timeout", {})
            release.set()
            assert writer.close(5) is CaptureResult.INCOMPLETE
        assert writer.begin()
        writer.record(destination, "new_episode", {})
        assert writer.close(5)
    finally:
        release.set()
        writer.close(5)
    streams = [[json.loads(line) for line in lines] for lines in read_files(tmp_path)]
    assert len(streams) == 2
    before, after = sorted(streams, key=len, reverse=True)
    assert [row["phase"] for row in before] == ["before_close", "capture_incomplete"]
    assert before[-1]["reason"] == "drain_timeout"
    assert after[0]["sequence"] == 0 and after[0]["phase"] == "new_episode"


def test_partial_write_is_repaired_before_explicit_gap(tmp_path):
    writer = PrivateCapture()
    destination = CaptureDestination(str(tmp_path), "opaque", 2 * 1024 * 1024)
    append = private_status_writer._append

    def fail_partial(fd, data):
        if b'"phase":"partial"' in data:
            os.write(fd, data[:17])
            raise OSError("synthetic disk failure")
        append(fd, data)

    with patch.object(private_status_writer, "_append", side_effect=fail_partial):
        writer.record(destination, "prefix", {})
        assert writer.flush(5)
        writer.record(destination, "partial", {})
        assert writer.close(5) is CaptureResult.FAILED
        assert writer.flush(5) is CaptureResult.FAILED
    lines, = read_files(tmp_path)
    rows = [json.loads(line) for line in lines]
    assert [(row["sequence"], row["phase"]) for row in rows] == [(0, "prefix"), (1, "capture_incomplete")]
    assert rows[1]["reason"] == "storage_error"
    assert all("synthetic disk failure" not in line for line in lines)


def test_service_boundary_drains_private_capture_and_starts_fresh(tmp_path, monkeypatch):
    reset_private_capture()
    monkeypatch.setenv("SEEDSYNC_PRIVATE_STATUS_JOIN_DIR", str(tmp_path))
    monkeypatch.setenv("SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID", "opaque")
    monkeypatch.setenv("SEEDSYNC_PRIVATE_TERMINAL_JOIN", "0")
    capture = private_status_writer.process_capture()
    append = private_status_writer._append

    def runtime():
        private_observation.emit_status("opaque", "intake", {})
        raise ServiceExit()

    application = Seedsync.__new__(Seedsync)
    application._run_with_exclusion = runtime

    def service():
        try:
            application.run()
        except ServiceExit:
            finished.set()

    for _ in range(2):
        entered, release, finished = Event(), Event(), Event()

        def hold(fd, data):
            entered.set()
            assert release.wait(5)
            append(fd, data)

        thread = Thread(target=service)
        with patch.object(private_status_writer, "_append", side_effect=hold):
            thread.start()
            try:
                assert entered.wait(5)
                with capture._changed:
                    assert capture._changed.wait_for(lambda: capture._closing, timeout=5)
                assert not finished.is_set()
            finally:
                release.set()
                thread.join(5)
            assert finished.is_set()
    streams = [[json.loads(line) for line in lines] for lines in read_files(tmp_path)]
    assert len(streams) == 2
    assert [(rows[0]["phase"], rows[0]["sequence"]) for rows in streams] == [("intake", 0), ("intake", 0)]
    reset_private_capture()


def test_disabled_service_allocates_no_private_worker(monkeypatch):
    reset_private_capture()
    monkeypatch.delenv("SEEDSYNC_PRIVATE_STATUS_JOIN_DIR", raising=False)
    monkeypatch.delenv("SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID", raising=False)

    def runtime():
        private_observation.emit_status("absent", "intake", {})
        private_observation.emit_terminal("absent", "move_begin", {})
        raise ServiceExit()

    application = Seedsync.__new__(Seedsync)
    application._run_with_exclusion = runtime
    with patch.object(private_status_writer, "Thread", side_effect=AssertionError("unexpected worker")) as worker:
        with pytest.raises(ServiceExit):
            application.run()
    worker.assert_not_called()
    reset_private_capture()



def test_slow_encoding_cannot_block_close_or_enter_next_episode(tmp_path):
    writer = PrivateCapture()
    destination = CaptureDestination(str(tmp_path), "opaque", 2 * 1024 * 1024)
    entered, release = Event(), Event()
    encode = private_status_writer._encode_payload

    def hold(details):
        if details.get("owner") == "old":
            entered.set()
            assert release.wait(5)
        return encode(details)

    producer = Thread(target=writer.record, args=(destination, "stale", {"owner": "old"}))
    try:
        with patch.object(private_status_writer, "_encode_payload", side_effect=hold):
            producer.start()
            assert entered.wait(5)
            assert writer.close(0) is CaptureResult.DRAINED
            assert writer.begin()
            writer.record(destination, "current", {"owner": "new"})
            release.set()
            producer.join(5)
            assert not producer.is_alive()
            assert writer.close(5) is CaptureResult.DRAINED
    finally:
        release.set()
        producer.join(5)
        writer.close(5)
    lines, = read_files(tmp_path)
    row, = [json.loads(line) for line in lines]
    assert row["phase"] == "current" and row["sequence"] == 0


def test_failed_writer_start_reports_failure_and_service_exits_normally(tmp_path):
    reset_private_capture()
    destination = CaptureDestination(str(tmp_path), "opaque", 2 * 1024 * 1024)
    capture = private_status_writer.process_capture()

    def runtime():
        capture.record(destination, "first", {})
        assert capture.flush(0) is CaptureResult.FAILED
        raise ServiceExit()

    application = Seedsync.__new__(Seedsync)
    application._run_with_exclusion = runtime
    with patch.object(private_status_writer.Thread, "start", side_effect=RuntimeError("thread unavailable")):
        with pytest.raises(ServiceExit):
            application.run()
    assert capture.close(0) is CaptureResult.FAILED
    assert not list(tmp_path.iterdir())
    reset_private_capture()
