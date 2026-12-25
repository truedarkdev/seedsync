# Copyright 2017, Inderpreet Singh, All rights reserved.

import unittest
import inspect
import json
import multiprocessing
import logging
import os
import pickle
import queue
import threading
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import sys
import tempfile
import time
from types import SimpleNamespace
from unittest.mock import MagicMock, patch, call

import pytest

from common import Localization, MultiprocessingLogger
from common.breadcrumb_trace import (
    BreadcrumbTraceCollector, is_critical_breadcrumb, opaque_trace_correlation,
    trace_session_digest,
)
from common.performance_diagnostics import (
    DURATION_REMOTE_SCAN_AGGREGATION,
    DURATION_REMOTE_SCAN_PROGRESS_PUBLICATION,
    DURATION_REMOTE_SCAN_STREAM_PARSING,
    DURATION_REMOTE_SCAN_TRANSPORT_READ,
    PerformanceDiagnosticsCollector,
)
from controller import IScanner, ScannerProcess, ScannerError
from controller.scan import LocalScanner, MultiPathLocalScanner, MultiPathRemoteScanner, RemoteScanner
from controller.scan.scanner_process import (
    ScannerResult, _ScannerQueueReleaseMarker, _create_scanner_worker, _publish_bounded_result,
    _build_root_shape_details, _record_root_shape_breadcrumb, _record_scan_breadcrumb, _run_scanner_once,
)
from controller.extract import ExtractProcess
from model import ModelFile
from ssh import SshcpError
from system import SystemFile


pytestmark = pytest.mark.timeout(10)

class DummyScanner(IScanner):
    def scan(self):
        return []

    def set_base_logger(self, base_logger: logging.Logger):
        pass


class PairScanner(DummyScanner):
    path_pair_id = "spawn-pair-id"

    def scanned_path_pair_ids(self):
        return {self.path_pair_id}


class LocalPairScanner(PairScanner):
    path_pair_id = "request-result-pair"


class RemotePairScanner(PairScanner):
    path_pair_id = "request-result-pair"


class ProgressiveScanner(DummyScanner):
    path_pair_id = "pair"
    path_pair_name = "Pair"

    def __init__(self):
        self.callback = None

    def set_progress_callback(self, callback):
        self.callback = callback

    def scanned_path_pair_ids(self):
        return {self.path_pair_id}

    def scan(self):
        assert self.callback is not None
        self.callback([], self.path_pair_id, self.path_pair_name, {"a", "b"}, False)
        self.callback([SystemFile("a", 1)], self.path_pair_id, self.path_pair_name, None, False)
        self.callback([], self.path_pair_id, self.path_pair_name, None, True)
        return [SystemFile("a", 1), SystemFile("b", 2)]


class OverlappingPairScanner(ProgressiveScanner):
    """Complete one pair while the other still owns a partial scan."""

    def scanned_path_pair_ids(self):
        return {"first", "peer"}

    def scan(self):
        started = threading.Event()
        release = threading.Event()
        now = datetime.now()

        def emit(pair, root, complete):
            self.callback([], pair, pair, None, complete, {root: "digest"}, {root: (True, False)}, {root: now})

        def peer():
            emit("peer", "early", False)
            started.set()
            assert release.wait(3)
            emit("peer", "late", True)

        with ThreadPoolExecutor(max_workers=1) as pool:
            other = pool.submit(peer)
            try:
                assert started.wait(3)
                emit("first", "only", True)
            finally:
                release.set()
            other.result(timeout=3)
        return []


@pytest.mark.parametrize("recycled", [False, True])
def test_completed_pair_snapshot_is_independent_of_parallel_progress(recycled):
    scanner = OverlappingPairScanner()
    if recycled:
        messages = []
        control = SimpleNamespace(send=messages.append, close=lambda: None)
        _run_scanner_once(scanner, None, None, control, None, "scan", None, None, generation=1,
                          session_token="test", result_via_control=True)
        results = [message[1] for message in messages if message[0] == "result"]
    else:
        process = ScannerProcess(scanner=scanner, interval_in_ms=0, verbose=False)
        try:
            process.run_loop()
            results = process.pop_results()
        finally:
            process.close_queues()

    snapshots = [result for result in results if result.is_full_snapshot]
    assert [s.full_snapshot_path_pair_ids for s in snapshots] == [{"first"}, {"peer"}, {"first", "peer"}]
    expected = {"first": {"only"}, "peer": {"early", "late"}}
    for snapshot in snapshots:
        scope = snapshot.full_snapshot_path_pair_ids
        assert snapshot.scanned_path_pair_ids == snapshot.completed_path_pair_ids == scope
        for metadata in (snapshot.root_scan_outcomes_by_pair, snapshot.regular_root_observed_at_by_pair,
                         snapshot.unchanged_root_fingerprints_by_pair):
            assert {pair: set(values) for pair, values in metadata.items()} == {pair: expected[pair] for pair in scope}


class FingerprintProgressiveScanner(ProgressiveScanner):
    def __init__(self):
        super().__init__()
        self.accepted = {}

    def set_accepted_root_fingerprints(self, fingerprints):
        self.accepted = fingerprints

    def scan(self):
        assert self.callback is not None
        fingerprints = self.accepted.get(self.path_pair_id, {})
        self.callback([], self.path_pair_id, self.path_pair_name, {"a"}, False)
        self.callback([], self.path_pair_id, self.path_pair_name, None, False, fingerprints)
        self.callback([], self.path_pair_id, self.path_pair_name, None, True)
        return []


class BlockingFingerprintScanner(DummyScanner):
    """Expose whether a staged hint can mutate an already admitted scan."""
    def __init__(self):
        self.accepted = {}
        self.started = threading.Event()
        self.release = threading.Event()
        self.observed = []

    def set_accepted_root_fingerprints(self, fingerprints):
        self.accepted = fingerprints

    def scan(self):
        self.started.set()
        self.release.wait(timeout=2)
        self.observed.append(self.accepted)
        return []


class SpawnedFingerprintScanner(DummyScanner):
    """Report each spawned child's admitted hint while coordinating its scan."""
    def __init__(self):
        spawn_context = multiprocessing.get_context("spawn")
        self.accepted = {}
        self.started = spawn_context.Event()
        self.release = spawn_context.Event()
        self.observed = spawn_context.Queue()

    def set_accepted_root_fingerprints(self, fingerprints):
        self.accepted = fingerprints

    def scan(self):
        self.started.set()
        if not self.release.wait(timeout=5):
            raise AssertionError("spawned scan was not released")
        self.observed.put(self.accepted)
        return []


class BurstProgressiveScanner(ProgressiveScanner):
    def scan(self):
        assert self.callback is not None
        aggregate = []
        for index in range(512):
            root = SystemFile("root-{}".format(index), index)
            aggregate.append(root)
            self.callback(
                [root],
                self.path_pair_id,
                self.path_pair_name,
                None,
                False,
            )
        self.callback([], self.path_pair_id, self.path_pair_name, None, True)
        return aggregate


class LargeBurstProgressiveScanner(BurstProgressiveScanner):
    def scan(self):
        assert self.callback is not None
        aggregate = []
        for index in range(2048):
            root = SystemFile("large-root-{}".format(index), index)
            aggregate.append(root)
            self.callback([root], self.path_pair_id, self.path_pair_name, None, False)
        self.callback([], self.path_pair_id, self.path_pair_name, None, True)
        return aggregate


class PairBurstScanner(DummyScanner):
    def __init__(self, pair_id: str):
        self.path_pair_id = pair_id
        self.path_pair_name = pair_id
        self.callback = None

    def set_progress_callback(self, callback):
        self.callback = callback

    def scanned_path_pair_ids(self):
        return {self.path_pair_id}

    def scan(self):
        assert self.callback is not None
        aggregate = []
        for index in range(256):
            root = SystemFile("{}-root-{}".format(self.path_pair_id, index), index)
            root.path_pair_id = self.path_pair_id
            root.path_pair_name = self.path_pair_name
            aggregate.append(root)
            self.callback([root], self.path_pair_id, self.path_pair_name, None, False)
        self.callback([], self.path_pair_id, self.path_pair_name, set(), True)
        return aggregate

    def set_base_logger(self, base_logger: logging.Logger):
        pass

    def export_recycled_state(self):
        return None

    def apply_recycled_state(self, state):
        if state is not None:
            raise TypeError("unexpected burst scanner state")


class SixPairBurstScanner(MultiPathRemoteScanner):
    def __init__(self):
        super().__init__([PairBurstScanner("pair-{}".format(index)) for index in range(1, 7)])


class RecoverablePartialScanner(DummyScanner):
    def scan(self):
        raise ScannerError("recoverable child error", recoverable=True, files=[SystemFile("partial", 1)])


class RecoverableSelectedPairScanner(DummyScanner):
    def __init__(self):
        self.callback = None

    def set_progress_callback(self, callback):
        self.callback = callback

    def scanned_path_pair_ids(self):
        return {"pair-a", "pair-b"}

    def failed_path_pair_ids(self):
        return {"pair-b"}

    def scan(self):
        assert self.callback is not None
        self.callback([SystemFile("healthy", 1)], "pair-a", "Pair A", None, False)
        self.callback([], "pair-a", "Pair A", None, True)
        raise ScannerError("one pair failed", recoverable=True)


class RecoverableRootOutcomeScanner(DummyScanner):
    def __init__(self):
        self.callback = None

    def set_progress_callback(self, callback):
        self.callback = callback

    def scanned_path_pair_ids(self):
        return {"pair-a"}

    def failed_path_pair_ids(self):
        return {"pair-a"}

    def scan(self):
        assert self.callback is not None
        self.callback(
            [SystemFile("selected", 1, is_dir=True)],
            "pair-a", "Pair A", None, False, None, {"selected": (True, True)},
        )
        raise ScannerError("one sibling failed", recoverable=True)


class FatalScanner(DummyScanner):
    def scan(self):
        raise ScannerError("fatal child error", recoverable=False)


class StatefulRecycledScanner(DummyScanner):
    def __init__(self):
        self.first_run = True

    def scan(self):
        self.first_run = False
        return []

    def export_recycled_state(self):
        return self.first_run

    def apply_recycled_state(self, state):
        if type(state) is not bool:
            raise TypeError
        self.first_run = state


class RecoverableStatefulRecycledScanner(StatefulRecycledScanner):
    def scan(self):
        self.first_run = False
        raise ScannerError("recoverable stateful child error", recoverable=True)


class FatalStatefulRecycledScanner(StatefulRecycledScanner):
    def scan(self):
        self.first_run = False
        raise ScannerError("fatal stateful child error", recoverable=False)


class DiagnosticRecycledScanner(DummyScanner):
    path_pair_id = "pair"
    path_pair_name = "Pair"

    def __init__(self):
        self.__diagnostics = None

    def set_performance_diagnostics(self, diagnostics):
        self.__diagnostics = diagnostics

    def scan(self):
        for metric in (
            DURATION_REMOTE_SCAN_TRANSPORT_READ,
            DURATION_REMOTE_SCAN_STREAM_PARSING,
            DURATION_REMOTE_SCAN_AGGREGATION,
            DURATION_REMOTE_SCAN_PROGRESS_PUBLICATION,
        ):
            started = self.__diagnostics.begin_duration(metric)
            self.__diagnostics.finish_duration(metric, started)
        return [SystemFile("diagnostic", 1)]


class DelayedDiagnosticRecycledScanner(DiagnosticRecycledScanner):
    def scan(self):
        time.sleep(0.4)
        return super().scan()


class _InspectingWakeEvent:
    def __init__(self):
        self.run_loop_locals: set[str] = set()

    def wait(self, timeout: float) -> None:
        caller = inspect.currentframe().f_back
        assert caller is not None
        self.run_loop_locals = set(caller.f_locals)

    def clear(self) -> None:
        pass


class _DelayedExitWorker:
    def __init__(self):
        self.pid = 1
        self.alive = True

    def join(self, timeout=None) -> None:
        pass

    def is_alive(self) -> bool:
        return self.alive

    def close(self) -> None:
        pass


class _MessageConnection:
    def __init__(self, messages):
        self.messages = deque(messages)

    def poll(self, timeout=0.0) -> bool:
        return bool(self.messages)

    def recv(self):
        return self.messages.popleft()

    def close(self) -> None:
        pass


class _InlineScannerRunProcess:
    """Exercise coordinator behavior without requiring mock scanners to pickle."""
    def __init__(self, *args):
        self._args = args
        self.pid = 1

    def start(self) -> None:
        _run_scanner_once(*self._args)

    def join(self, timeout=None) -> None:
        pass

    def is_alive(self) -> bool:
        return False

    def terminate(self) -> None:
        pass

    def close(self) -> None:
        pass


class TestScannerProcess(unittest.TestCase):
    def setUp(self):
        logger = logging.getLogger()
        handler = logging.StreamHandler(sys.stdout)
        logger.addHandler(handler)
        self.addCleanup(logger.removeHandler, handler)
        logger.setLevel(logging.DEBUG)
        formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(name)s - %(message)s")
        handler.setFormatter(formatter)

        # Assign process to this variable so that it can be cleaned up
        # even after an error
        self.process = None
        self._scan_run_patcher = patch(
            "controller.scan.scanner_process._create_scanner_worker",
            _InlineScannerRunProcess,
        )
        self._scan_run_patcher.start()

    def tearDown(self):
        self._scan_run_patcher.stop()
        if self.process:
            self.process.terminate()

    def _wait_for_recycled_worker(self):
        deadline = time.monotonic() + 8
        while self.process._ScannerProcess__scan_worker is not None and time.monotonic() < deadline:
            self.process.run_loop()
            time.sleep(0.01)
        self.assertIsNone(self.process._ScannerProcess__scan_worker)
        self.assertIsNotNone(self.process.pop_latest_result())

    def test_result_publication_notifies_controller_wake_callback(self):
        wake = MagicMock()
        self.process = ScannerProcess(
            scanner=DummyScanner(),
            interval_in_ms=1000,
            result_available_callback=wake,
        )
        result = ScannerResult(datetime.now(), [])

        self.process._ScannerProcess__publish_result(result)

        wake.assert_called_once_with()
        self.assertIs(result, self.process.pop_latest_result())

    def test_latest_result_pop_is_bounded_when_queue_is_replenished(self):
        class ReplenishedQueue:
            def __init__(self):
                self.calls = 0

            def get(self, block=False):
                self.calls += 1
                return ScannerResult(
                    datetime.now(), [SystemFile("root-{}".format(self.calls), self.calls)],
                    generation=self.calls,
                )

        process = object.__new__(ScannerProcess)
        process.logger = MagicMock()
        queue = ReplenishedQueue()
        process._ScannerProcess__queue = queue

        latest = process.pop_latest_result(max_items=7)

        self.assertIsNotNone(latest)
        self.assertEqual(7, queue.calls)
        self.assertEqual(7, latest.generation)

        # The producer remains active, but each subsequent controller tick
        # still consumes only its own bounded window and sees that window's
        # newest snapshot.
        latest = process.pop_latest_result(max_items=7)
        self.assertEqual(14, queue.calls)
        self.assertEqual(14, latest.generation)

    def test_pending_results_tracks_drained_queue_during_put_get_interleaving(self):
        process = ScannerProcess(scanner=SimpleNamespace(), interval_in_ms=0, verbose=False)
        self.addCleanup(process.close_queues)
        result_queue = process._ScannerProcess__queue
        self.assertIsNotNone(result_queue)
        enqueued = threading.Event()
        allow_put_return = threading.Event()
        original_put = queue.Queue.put

        def delayed_put(instance, item, block=True, timeout=None):
            result = original_put(instance, item, block=block, timeout=timeout)
            if instance is result_queue:
                enqueued.set()
                self.assertTrue(allow_put_return.wait(2))
            return result

        result = ScannerResult(datetime.now(), [])
        with patch.object(queue.Queue, "put", delayed_put):
            producer = threading.Thread(target=result_queue.put, args=(result,))
            producer.start()
            self.assertTrue(enqueued.wait(2))
            self.assertIs(result, process.pop_latest_result())
            allow_put_return.set()
            producer.join(2)

        self.assertFalse(producer.is_alive())
        self.assertFalse(process.has_pending_results())

    def test_bounded_pop_results_keeps_final_snapshot_pending_until_later_tick(self):
        process = ScannerProcess(scanner=SimpleNamespace(), interval_in_ms=0, verbose=False)
        self.addCleanup(process.close_queues)
        process._ScannerProcess__queue.maxsize = 256
        ordinary = [
            ScannerResult(
                datetime.now(), [SystemFile("root-{}".format(index), index)],
                scanned_path_pair_ids={"pair"}, is_progress=True, is_scan_final=False,
            )
            for index in range(130)
        ]
        final = ScannerResult(
            datetime.now(), [SystemFile("final", 1)], scanned_path_pair_ids={"pair"},
            is_progress=True, is_full_snapshot=True, full_snapshot_path_pair_ids={"pair"},
        )
        for result in ordinary + [final]:
            process._ScannerProcess__publish_result(result)

        first_batch = process.pop_results()

        self.assertEqual(128, len(first_batch))
        self.assertTrue(process.has_pending_results())
        second_batch = process.pop_results()
        self.assertIn(final, second_batch)
        self.assertFalse(process.has_pending_results())

    def test_release_marker_counts_toward_bounded_pop_and_does_not_hide_final_snapshot(self):
        process = ScannerProcess(scanner=SimpleNamespace(), interval_in_ms=0, verbose=False)
        self.addCleanup(process.close_queues)
        process._ScannerProcess__queue.maxsize = 256
        process._ScannerProcess__queue.put_nowait(_ScannerQueueReleaseMarker())
        ordinary = [
            ScannerResult(
                datetime.now(), [SystemFile("root-{}".format(index), index)],
                scanned_path_pair_ids={"pair"}, is_progress=True, is_scan_final=False,
            )
            for index in range(128)
        ]
        final = ScannerResult(
            datetime.now(), [SystemFile("final", 1)], scanned_path_pair_ids={"pair"},
            is_progress=True, is_full_snapshot=True, full_snapshot_path_pair_ids={"pair"},
        )
        for result in ordinary + [final]:
            process._ScannerProcess__publish_result(result)

        first_batch = process.pop_results()

        self.assertEqual(127, len(first_batch))
        self.assertTrue(process.has_pending_results())
        second_batch = process.pop_results()
        self.assertIn(final, second_batch)
        self.assertFalse(process.has_pending_results())

    def test_real_spawn_with_production_breadcrumb_and_log_transport(self):
        self._scan_run_patcher.stop()
        collector = BreadcrumbTraceCollector(lambda: True)
        mp_logger = MultiprocessingLogger(logging.getLogger("scanner-spawn-boundary"))
        self.process = ScannerProcess(
            scanner=PairScanner(),
            interval_in_ms=1000,
            verbose=False,
            breadcrumb_trace=collector.create_emitter(),
            recycle_scan_worker=True,
        )
        self.process.set_mp_log_queue(mp_logger.queue, mp_logger.log_level)
        self.process.force_scan("spawn-pair-id")

        mp_logger.start()
        try:
            self.process.start()
            deadline = time.time() + 5
            result = None
            while result is None and time.time() < deadline:
                result = self.process.pop_latest_result()
                time.sleep(0.02)
            self.assertIsNotNone(result)
            self.process.terminate()
            self.process.join(timeout=5)
            self.assertFalse(self.process.is_alive())
            entries = collector.snapshot()["entries"]
            started = next(entry for entry in entries if entry["message"] == "scan_started")
            completed = next(entry for entry in entries if entry["message"] == "scan_completed")
            published = next(
                entry for entry in entries
                if entry["message"] == "scan_result_published"
                and "scanned_members" in entry["details"]
            )
            self.assertEqual(started["corr_id"], completed["corr_id"])
            self.assertEqual(started["corr_id"], published["corr_id"])
            shared = [opaque_trace_correlation("scan-pair|spawn-pair-id")]
            self.assertEqual(shared, started["details"]["requested_members"])
            self.assertEqual(shared, published["details"]["scanned_members"])
        finally:
            if self.process.is_alive():
                self.process.terminate()
                self.process.join()
            self.process.close_queues()
            self.process = None
            mp_logger.stop()

    def test_scan_breadcrumb_gate_skips_lazy_details_and_preserves_enabled_emission(self):
        scanner = DummyScanner()
        disabled = BreadcrumbTraceCollector(
            lambda: True, max_entries=16, policy={"default": "off"},
        )
        details = MagicMock(side_effect=AssertionError("disabled scan breadcrumb built details"))
        _record_scan_breadcrumb(scanner, disabled.create_emitter(), "flow-id", "scan_started", details)
        details.assert_not_called()
        self.assertEqual([], disabled.snapshot()["entries"])

        enabled = BreadcrumbTraceCollector(lambda: True, max_entries=16)
        _record_scan_breadcrumb(
            scanner, enabled.create_emitter(), "flow-id", "scan_started",
            lambda: {"generation": 1, "session_digest": "opaque"},
        )
        entry = enabled.snapshot()["entries"][0]
        self.assertEqual("scanner_process", entry["category"])
        self.assertEqual("scan_started", entry["message"])

        process = ScannerProcess(
            scanner=DummyScanner(), interval_in_ms=0, verbose=False,
            breadcrumb_trace=disabled.create_emitter(),
        )
        self.addCleanup(process.close_queues)
        process.run_init()
        with patch(
            "controller.scan.scanner_process.opaque_trace_correlation",
            side_effect=AssertionError("disabled scanner trace computed pair token"),
        ):
            process.force_scan("private-pair-id")
            process._ScannerProcess__run_inline_scan()

    def test_root_shape_breadcrumb_gate_skips_tree_walk_when_disabled(self):
        root = SimpleNamespace(
            is_dir=True,
            path_pair_id="private-pair-id",
            iter_children=MagicMock(side_effect=AssertionError("disabled root walk")),
        )
        disabled = BreadcrumbTraceCollector(
            lambda: True, max_entries=16, policy={"default": "off"},
        )
        _record_root_shape_breadcrumb(
            disabled.create_emitter(), [root], True, "progressive", "test",
        )
        root.iter_children.assert_not_called()
        self.assertEqual([], disabled.snapshot()["entries"])

    def test_root_shape_breadcrumb_contains_only_bounded_topology_fields(self):
        root = SystemFile("private-root", 0, True)
        root.path_pair_id = "private-pair"
        root.add_child(SystemFile("private-child", 1, False))
        nested = SystemFile("private-nested", 0, True)
        nested.add_child(SystemFile("private-leaf", 1, False))
        root.add_child(nested)
        details = _build_root_shape_details(
            [root], True, "progressive", scanner_side="remote", generation=7,
            session_token="private-session", progressive=True, phase="test",
        )
        self.assertEqual(1, details["pair_count"])
        self.assertEqual(0, details["unassigned_root_count"])
        self.assertEqual(1, details["explicit_path_pair_count"])
        self.assertEqual(1, details["root_count"])
        self.assertEqual(1, details["directory_root_count"])
        self.assertEqual(3, details["total_child_count"])
        self.assertEqual(2, details["max_depth"])
        self.assertRegex(details["root_shape_digest"], r"^[0-9a-f]{16}$")
        self.assertEqual(1, len(details["root_fingerprints"]))
        self.assertRegex(details["root_fingerprints"][0], r"^[0-9a-f]{16}$")
        self.assertNotIn("private-root", repr(details))
        self.assertNotIn("private-child", repr(details))
        self.assertNotIn("private-session", repr(details))

    def test_root_shape_keeps_leaf_evidence_without_opening_empty_child_iterators(self):
        root = SystemFile("folder", 3, True)
        root.add_child(SystemFile("leaf", 3))
        root.add_child(SystemFile("empty", 0, True))
        children = SystemFile.iter_children
        visited = []

        def observe(entry):
            visited.append(entry.name)
            return children(entry)

        with patch.object(SystemFile, "iter_children", observe):
            details = _build_root_shape_details([root], True, "progressive")
        self.assertEqual(["folder"], visited)
        self.assertEqual(2, details["total_child_count"])
        self.assertEqual(1, details["max_depth"])
        self.assertEqual(opaque_trace_correlation("1:2|0:0|1:0"), details["root_shape_digest"])

    def test_local_scanner_process_emits_root_shape_breadcrumb(self):
        class LocalShapeScanner(DummyScanner):
            def scan(self):
                root = SystemFile("local-root", 0, True)
                root.add_child(SystemFile("local-child", 1, False))
                return [root]

        collector = BreadcrumbTraceCollector(lambda: True, max_entries=16)
        self.process = ScannerProcess(
            scanner=LocalShapeScanner(),
            interval_in_ms=0,
            verbose=False,
            breadcrumb_trace=collector.create_emitter(),
        )
        self.process.run_loop()
        entries = []
        deadline = time.monotonic() + 1
        while not entries and time.monotonic() < deadline:
            entries = [
                entry for entry in collector.snapshot()["entries"]
                if entry["category"] == "scan.root_shape"
            ]
            if not entries:
                time.sleep(0.001)
        self.assertTrue(entries)
        self.assertEqual("local", entries[-1]["details"]["scanner_side"])

    def test_inline_scan_start_is_carried_by_progress_snapshot_and_final_results(self):
        class StartedProgressiveScanner(ProgressiveScanner):
            def scan(self):
                self.scan_entered_at = datetime.now()
                return super().scan()

        scanner = StartedProgressiveScanner()
        self.process = ScannerProcess(scanner=scanner, interval_in_ms=0, verbose=False)
        self.addCleanup(self.process.close_queues)

        self.process.run_loop()
        results = self.process.pop_results()

        self.assertEqual(5, len(results))
        starts = {result.scan_started_at for result in results}
        self.assertEqual(1, len(starts))
        self.assertIsInstance(next(iter(starts)), datetime)
        self.assertLessEqual(next(iter(starts)), scanner.scan_entered_at)
        self.assertTrue(any(result.is_full_snapshot for result in results))
        self.assertTrue(any(result.is_scan_final for result in results))

    def test_spawned_remote_duration_aggregates_reach_parent_collector(self):
        self._scan_run_patcher.stop()
        collector = PerformanceDiagnosticsCollector(lambda: True, sample_interval_seconds=1)
        self.process = ScannerProcess(
            scanner=DiagnosticRecycledScanner(),
            interval_in_ms=0,
            verbose=False,
            recycle_scan_worker=True,
            performance_diagnostics=collector,
        )

        self.process.run_loop()
        deadline = time.monotonic() + 8
        while self.process._ScannerProcess__scan_worker is not None and time.monotonic() < deadline:
            self.process.run_loop()
            time.sleep(0.01)
        self.assertIsNone(self.process._ScannerProcess__scan_worker)
        self.assertIsNotNone(self.process.pop_latest_result())

        self.assertTrue(collector.sample_if_due())
        sample = collector.snapshot()["samples"][-1]
        metrics = sample["stage_window"]["metrics"]
        for metric in (
            DURATION_REMOTE_SCAN_TRANSPORT_READ,
            DURATION_REMOTE_SCAN_STREAM_PARSING,
            DURATION_REMOTE_SCAN_AGGREGATION,
            DURATION_REMOTE_SCAN_PROGRESS_PUBLICATION,
        ):
            self.assertEqual(1, metrics[metric]["count"])

    def test_remote_scanner_spawn_pickle_strips_parent_collector(self):
        collector = PerformanceDiagnosticsCollector(lambda: True)
        first = RemoteScanner(
            remote_address="host",
            remote_username="user",
            remote_password=None,
            remote_port=22,
            remote_path_to_scan="/remote",
            local_path_to_scan_script="/scanfs",
            remote_path_to_scan_script="/scanfs",
            performance_diagnostics=collector,
        )
        second = RemoteScanner(
            remote_address="host",
            remote_username="user",
            remote_password=None,
            remote_port=22,
            remote_path_to_scan="/remote-two",
            local_path_to_scan_script="/scanfs",
            remote_path_to_scan_script="/scanfs",
            performance_diagnostics=collector,
        )

        restored = pickle.loads(pickle.dumps(MultiPathRemoteScanner(
            [first, second], performance_diagnostics=collector,
        )))

        self.assertIsNone(restored._MultiPathRemoteScanner__performance_diagnostics)
        for scanner in restored._MultiPathRemoteScanner__scanners:
            self.assertIsNone(scanner._RemoteScanner__performance_diagnostics)
            self.assertIsNone(scanner._RemoteScanner__ssh._Sshcp__performance_diagnostics)

    def test_disabled_spawned_remote_diagnostics_are_isolated(self):
        self._scan_run_patcher.stop()
        collector = PerformanceDiagnosticsCollector(lambda: False, sample_interval_seconds=1)
        self.process = ScannerProcess(
            scanner=DiagnosticRecycledScanner(),
            interval_in_ms=0,
            verbose=False,
            recycle_scan_worker=True,
            performance_diagnostics=collector,
        )

        self.process.run_loop()
        deadline = time.monotonic() + 8
        while self.process._ScannerProcess__scan_worker is not None and time.monotonic() < deadline:
            self.process.run_loop()
            time.sleep(0.01)
        self.assertIsNone(self.process._ScannerProcess__scan_worker)
        self.assertIsNotNone(self.process.pop_latest_result())
        self.assertFalse(collector.sample_if_due())
        self.assertEqual([], collector.snapshot()["samples"])

    def test_spawned_duration_aggregate_before_reset_is_fenced(self):
        self._scan_run_patcher.stop()
        collector = PerformanceDiagnosticsCollector(lambda: True, sample_interval_seconds=1)
        self.process = ScannerProcess(
            scanner=DelayedDiagnosticRecycledScanner(),
            interval_in_ms=0,
            verbose=False,
            recycle_scan_worker=True,
            performance_diagnostics=collector,
        )
        self.process.run_loop()
        collector.reset()
        self._wait_for_recycled_worker()
        self.assertTrue(collector.sample_if_due())
        metrics = collector.snapshot()["samples"][-1]["stage_window"]["metrics"]
        self.assertEqual(0, metrics[DURATION_REMOTE_SCAN_STREAM_PARSING]["count"])

        self.process.run_loop()
        self._wait_for_recycled_worker()
        deadline = time.monotonic() + 2
        sampled = collector.sample_if_due()
        while not sampled and time.monotonic() < deadline:
            time.sleep(0.01)
            sampled = collector.sample_if_due()
        self.assertTrue(sampled)
        metrics = collector.snapshot()["samples"][-1]["stage_window"]["metrics"]
        self.assertEqual(1, metrics[DURATION_REMOTE_SCAN_STREAM_PARSING]["count"])

    def test_spawned_duration_aggregate_is_fenced_across_disable_reenable(self):
        self._scan_run_patcher.stop()
        enabled = [True]
        collector = PerformanceDiagnosticsCollector(lambda: enabled[0], sample_interval_seconds=1)
        self.process = ScannerProcess(
            scanner=DelayedDiagnosticRecycledScanner(),
            interval_in_ms=0,
            verbose=False,
            recycle_scan_worker=True,
            performance_diagnostics=collector,
        )
        self.process.run_loop()
        enabled[0] = False
        self.assertFalse(collector.sample_if_due())
        self.assertFalse(collector.snapshot()["enabled"])
        enabled[0] = True
        self.assertTrue(collector.snapshot()["enabled"])
        self._wait_for_recycled_worker()
        self.assertTrue(collector.sample_if_due())
        metrics = collector.snapshot()["samples"][-1]["stage_window"]["metrics"]
        self.assertEqual(0, metrics[DURATION_REMOTE_SCAN_STREAM_PARSING]["count"])

    def test_bounded_progress_queue_does_not_deadlock_on_burst_termination(self):
        self.process = ScannerProcess(
            scanner=BurstProgressiveScanner(),
            interval_in_ms=0,
            verbose=False,
        )
        self.process.start()
        time.sleep(0.05)
        self.process.terminate()
        self.process.join(timeout=3)
        self.assertFalse(self.process.is_alive())

    def test_one_shot_scan_worker_is_gone_after_direct_result_delivery(self):
        self._scan_run_patcher.stop()
        process = ScannerProcess(scanner=DummyScanner(), interval_in_ms=0, verbose=False, recycle_scan_worker=True)
        self.addCleanup(process.close_queues)

        process.run_loop()
        result = None
        deadline = time.monotonic() + 5
        while result is None and time.monotonic() < deadline:
            process.run_loop()
            result = process.pop_latest_result()

        self.assertIsNotNone(result)
        while process._ScannerProcess__scan_worker is not None and time.monotonic() < deadline:
            process.run_loop()
        self.assertIsNone(process._ScannerProcess__scan_worker)
        self.assertFalse(any(child.name.endswith("ScanRun") for child in multiprocessing.active_children()))

    def test_spawned_worker_finishes_after_large_progressive_full_snapshot(self):
        self._scan_run_patcher.stop()
        process = ScannerProcess(scanner=LargeBurstProgressiveScanner(), interval_in_ms=0, verbose=False,
                                 recycle_scan_worker=True)
        self.addCleanup(process.close_queues)

        process.run_loop()
        deadline = time.monotonic() + 8
        while process._ScannerProcess__scan_worker is not None and time.monotonic() < deadline:
            process.run_loop()
            time.sleep(0.01)

        self.assertIsNone(process._ScannerProcess__scan_worker)
        result = process.pop_latest_result()
        self.assertIsNotNone(result)
        self.assertTrue(result.is_full_snapshot)

    def test_spawned_six_pair_progress_survives_slow_parent_drain(self):
        self._scan_run_patcher.stop()
        process = ScannerProcess(scanner=SixPairBurstScanner(), interval_in_ms=0, verbose=False,
                                 recycle_scan_worker=True)
        self.addCleanup(process.close_queues)

        process.run_loop()
        # Let the child publish while the model-facing consumer is paused.
        # The coordinator still drains the control pipe into its bounded
        # local queue, dropping only intermediate progress under pressure.
        pause_deadline = time.monotonic() + 0.5
        while time.monotonic() < pause_deadline:
            process.run_loop()
            time.sleep(0.01)

        deadline = time.monotonic() + 8
        while process._ScannerProcess__scan_worker is not None and time.monotonic() < deadline:
            process.run_loop()
            time.sleep(0.01)
        self.assertIsNone(process._ScannerProcess__scan_worker)

        results = process.pop_results()
        final = [result for result in results if result.is_full_snapshot]
        self.assertTrue(final)
        self.assertEqual(6 * 256, len(final[-1].files))
        self.assertEqual({"pair-{}".format(index) for index in range(1, 7)},
                         {file.path_pair_id for file in final[-1].files})
        progress_completed = set().union(*(
            result.completed_path_pair_ids for result in results if not result.is_full_snapshot
        ))
        self.assertTrue({"pair-5", "pair-6"}.issubset(progress_completed))
        self.assertLessEqual(len(results), 128)

    def test_terminal_status_received_while_worker_alive_is_applied_after_final(self):
        scanner = StatefulRecycledScanner()
        process = ScannerProcess(scanner=scanner, interval_in_ms=0, verbose=False, recycle_scan_worker=True)
        self.addCleanup(process.close_queues)
        worker = _DelayedExitWorker()
        final = ScannerResult(
            datetime.now(),
            [SystemFile("authoritative", 7)],
            scanned_path_pair_ids={"pair"},
            is_progress=True,
            is_full_snapshot=True,
            full_snapshot_path_pair_ids={"pair"},
            completed_path_pair_ids={"pair"},
        )
        connection = _MessageConnection([
            ("result", final),
            ("success", None, False),
        ])
        process._ScannerProcess__scan_worker = worker
        process._ScannerProcess__scan_worker_started_at = datetime.now()
        process._ScannerProcess__scan_worker_control_connection = connection
        process._ScannerProcess__wake_event = _InspectingWakeEvent()

        process._ScannerProcess__poll_scan_worker()
        self.assertTrue(worker.alive)
        self.assertIsNotNone(process._ScannerProcess__scan_worker_pending_status)

        worker.alive = False
        process._ScannerProcess__poll_scan_worker()

        self.assertIsNone(process._ScannerProcess__scan_worker)
        self.assertFalse(scanner.first_run)
        results = process.pop_results()
        self.assertEqual(["authoritative"], [file.name for file in results[-1].files])

    def test_terminal_fatal_status_received_while_worker_alive_is_reraised(self):
        process = ScannerProcess(scanner=DummyScanner(), interval_in_ms=0, verbose=False, recycle_scan_worker=True)
        self.addCleanup(process.close_queues)
        worker = _DelayedExitWorker()

        class RaisingWrapper:
            def re_raise(self):
                raise ScannerError("delayed fatal")

        connection = _MessageConnection([("fatal", RaisingWrapper(), None)])
        process._ScannerProcess__scan_worker = worker
        process._ScannerProcess__scan_worker_started_at = datetime.now()
        process._ScannerProcess__scan_worker_control_connection = connection
        process._ScannerProcess__wake_event = _InspectingWakeEvent()

        process._ScannerProcess__poll_scan_worker()
        worker.alive = False
        with self.assertRaisesRegex(ScannerError, "delayed fatal"):
            process._ScannerProcess__poll_scan_worker()

    def test_spawned_worker_returns_recoverable_partial_result_directly(self):
        self._scan_run_patcher.stop()
        process = ScannerProcess(scanner=RecoverablePartialScanner(), interval_in_ms=0, verbose=False,
                                 recycle_scan_worker=True)
        self.addCleanup(process.close_queues)

        process.run_loop()
        result = None
        deadline = time.monotonic() + 5
        while result is None and time.monotonic() < deadline:
            process.run_loop()
            result = process.pop_latest_result()

        self.assertIsNotNone(result)
        self.assertTrue(result.failed)
        self.assertEqual("recoverable child error", result.error_message)
        self.assertEqual(["partial"], [system_file.name for system_file in result.files])
        self.assertIsInstance(result.scan_started_at, datetime)

    def test_spawned_worker_propagates_fatal_scanner_error(self):
        self._scan_run_patcher.stop()
        process = ScannerProcess(scanner=FatalScanner(), interval_in_ms=0, verbose=False, recycle_scan_worker=True)
        self.addCleanup(process.close_queues)

        process.run_loop()
        deadline = time.monotonic() + 5
        with self.assertRaisesRegex(ScannerError, "fatal child error"):
            while time.monotonic() < deadline:
                process.run_loop()

    def test_spawned_worker_returns_mutable_scanner_state_to_coordinator(self):
        self._scan_run_patcher.stop()
        scanner = StatefulRecycledScanner()
        process = ScannerProcess(scanner=scanner, interval_in_ms=0, verbose=False, recycle_scan_worker=True)
        self.addCleanup(process.close_queues)

        process.run_loop()
        deadline = time.monotonic() + 5
        while scanner.first_run and time.monotonic() < deadline:
            process.run_loop()

        self.assertFalse(scanner.first_run)
        self.assertIsNone(process._ScannerProcess__scan_worker)

    def test_spawned_worker_returns_mutable_scanner_state_after_recoverable_error(self):
        self._scan_run_patcher.stop()
        scanner = RecoverableStatefulRecycledScanner()
        process = ScannerProcess(scanner=scanner, interval_in_ms=0, verbose=False, recycle_scan_worker=True)
        self.addCleanup(process.close_queues)

        process.run_loop()
        deadline = time.monotonic() + 5
        while scanner.first_run and time.monotonic() < deadline:
            process.run_loop()

        self.assertFalse(scanner.first_run)
        self.assertIsNone(process._ScannerProcess__scan_worker)

    def test_spawned_worker_returns_mutable_scanner_state_before_fatal_error(self):
        self._scan_run_patcher.stop()
        scanner = FatalStatefulRecycledScanner()
        process = ScannerProcess(scanner=scanner, interval_in_ms=0, verbose=False, recycle_scan_worker=True)
        self.addCleanup(process.close_queues)

        process.run_loop()
        deadline = time.monotonic() + 5
        with self.assertRaisesRegex(ScannerError, "fatal stateful child error"):
            while time.monotonic() < deadline:
                process.run_loop()

        self.assertFalse(scanner.first_run)

    def test_force_scan_wakes_completed_worker_without_waiting_full_cadence(self):
        process = ScannerProcess(scanner=DummyScanner(), interval_in_ms=1000, verbose=False)
        self.addCleanup(process.close_queues)

        process.force_scan()
        started_at = time.monotonic()
        process.run_loop()

        self.assertLess(time.monotonic() - started_at, 0.2)

    def test_force_scan_breadcrumb_records_coalescing_decision_after_queue_unlock(self):
        collector = BreadcrumbTraceCollector(lambda: True)
        process = ScannerProcess(
            scanner=DummyScanner(), interval_in_ms=0, verbose=False,
            breadcrumb_trace=collector.create_emitter(),
        )
        self.addCleanup(process.close_queues)
        target_queue = process._ScannerProcess__scan_target_queue
        decisions = []
        original_record = process._ScannerProcess__breadcrumb_trace.record

        def record(*args, **kwargs):
            self.assertFalse(target_queue.mutex.locked())
            self.assertTrue(process._ScannerProcess__wake_event.is_set())
            result = original_record(*args, **kwargs)
            if args[1] == "force_scan":
                decisions.append(args[2])
            return result

        process._ScannerProcess__breadcrumb_trace.record = record
        process.force_scan("private-pair-id")
        process.force_scan("private-pair-id")
        process.force_scan("other-pair-id")
        process.force_scan()
        process.force_scan()
        self.assertEqual(
            ["queued", "coalesced_pair", "queued", "full_replaced", "coalesced_full"],
            [item["decision"] for item in decisions],
        )
        expected = opaque_trace_correlation("scan-pair|private-pair-id")
        self.assertEqual(expected, decisions[0]["request_correlation"])
        self.assertNotIn("private-pair-id", repr(collector.snapshot()))
        self.assertEqual(5, len(decisions))
        persisted = [item for item in collector.snapshot()["entries"] if item["message"] == "force_scan"]
        self.assertEqual(expected, persisted[0]["details"]["request_correlation"])
        for item in decisions:
            self.assertIn("utc", item)
            self.assertIsInstance(item["monotonic_ms"], int)

    def test_scan_pair_trace_membership_is_bounded_and_persisted_for_actual_results(self):
        collector = BreadcrumbTraceCollector(lambda: True, max_entries=16)
        scanner = DummyScanner()
        scanner.path_pair_id = "private-pair-id"
        scanner.path_pair_name = "Private Pair Name"
        process = ScannerProcess(
            scanner=scanner, interval_in_ms=0, verbose=False,
            breadcrumb_trace=collector.create_emitter(),
        )
        self.addCleanup(process.close_queues)
        result = ScannerResult(
            datetime.now(), [], scanned_path_pair_ids={"private-pair-id", None} | {"pair-{}".format(i) for i in range(10)},
            completed_path_pair_ids={"private-pair-id"}, unknown_path_pair_ids={"pair-9"},
            failed=True, generation=7, session_token="private-session", is_progress=True,
            is_scan_final=False,
        )
        process._ScannerProcess__publish_result(result)
        persisted = collector.snapshot()["entries"][-1]
        details = persisted["details"]
        self.assertEqual(opaque_trace_correlation("scan-pair|private-pair-id"),
                         details["completed_members"][0])
        self.assertEqual(12, details["scanned_pair_count"])
        self.assertEqual(8, len(details["scanned_members"]))
        self.assertIn("full", details["scanned_members"])
        self.assertTrue(details["scanned_truncated"])
        self.assertEqual(1, details["unknown_pair_count"])
        self.assertTrue(details["failed"])
        self.assertFalse(details["final"])
        self.assertLessEqual(len(details), 24)
        self.assertNotIn("private-pair-id", repr(persisted))
        self.assertNotIn("Private Pair Name", repr(persisted))
        self.assertNotIn("private-session", repr(persisted))
        process._ScannerProcess__publish_result(ScannerResult(
            datetime.now(), [], scanned_path_pair_ids={None, "exact-a", "exact-b"},
            completed_path_pair_ids={None, "exact-b"}, unknown_path_pair_ids={"exact-a"},
            generation=8, session_token="private-session", is_full_snapshot=True,
            full_snapshot_path_pair_ids={None, "exact-a", "exact-b"},
        ))
        final_details = collector.snapshot()["entries"][-1]["details"]
        token_a = opaque_trace_correlation("scan-pair|exact-a")
        token_b = opaque_trace_correlation("scan-pair|exact-b")
        self.assertEqual(sorted(["full", token_a, token_b]), final_details["scanned_members"])
        self.assertEqual(sorted(["full", token_b]), final_details["completed_members"])
        self.assertEqual([token_a], final_details["unknown_members"])
        self.assertEqual(3, final_details["scanned_pair_count"])
        self.assertEqual(2, final_details["completed_pair_count"])
        self.assertEqual(1, final_details["unknown_pair_count"])
        self.assertTrue(final_details["full"])
        self.assertTrue(final_details["final"])
        self.assertFalse(final_details["targeted"])
        self.assertFalse(final_details["progress"])
        self.assertEqual(0, final_details["file_count"])
        self.assertLessEqual(len(final_details), 24)
        self.assertTrue(is_critical_breadcrumb(
            "scanner_process", "scan_result_published", category="scanner_process",
            details=final_details,
        ))

    def test_dropped_bounded_result_is_reported_without_claiming_publication(self):
        collector = BreadcrumbTraceCollector(lambda: True, max_entries=4)
        process = ScannerProcess(
            scanner=DummyScanner(), interval_in_ms=0, verbose=False,
            breadcrumb_trace=collector.create_emitter(),
        )
        self.addCleanup(process.close_queues)
        for index in range(128):
            process._ScannerProcess__queue.put_nowait(ScannerResult(
                datetime.now(), [], scanned_path_pair_ids={"retained-{}".format(index)},
                completed_path_pair_ids={"retained-{}".format(index)},
                is_progress=True, is_scan_final=False,
            ))
        incoming = ScannerResult(
            datetime.now(), [], scanned_path_pair_ids={"dropped-pair"},
            completed_path_pair_ids={"dropped-pair"}, is_progress=True, is_scan_final=False,
        )
        process._ScannerProcess__publish_result(incoming)
        details = collector.snapshot()["entries"][-1]["details"]
        self.assertEqual("scan_result_dropped", collector.snapshot()["entries"][-1]["message"])
        self.assertFalse(details["queue_published"])
        self.assertEqual(1, details["scanned_pair_count"])
        self.assertEqual(128, process._ScannerProcess__queue.qsize())

    def test_only_final_dropped_result_uses_persisted_critical_route(self):
        collector = BreadcrumbTraceCollector(lambda: True, max_entries=8)
        process = ScannerProcess(
            scanner=DummyScanner(), interval_in_ms=0, verbose=False,
            breadcrumb_trace=collector.create_emitter(),
        )
        self.addCleanup(process.close_queues)
        process._ScannerProcess__queue.put_nowait(ScannerResult(datetime.now(), []))
        with patch("controller.scan.scanner_process._publish_bounded_result", return_value=False):
            process._ScannerProcess__publish_result(ScannerResult(
                datetime.now(), [], scanned_path_pair_ids={"ordinary-drop"},
                is_scan_final=False, is_progress=True,
            ))
            process._ScannerProcess__publish_result(ScannerResult(
                datetime.now(), [], scanned_path_pair_ids={"final-drop"},
                is_scan_final=True,
            ))

        deadline = time.monotonic() + 1
        entries = collector.snapshot()["entries"]
        while len(entries) < 2 and time.monotonic() < deadline:
            time.sleep(0.001)
            entries = collector.snapshot()["entries"]
        dropped = [entry for entry in entries if entry["message"] == "scan_result_dropped"]
        self.assertEqual(2, len(dropped))
        by_final = {entry["details"]["final"]: entry for entry in dropped}
        self.assertEqual("state_transition", by_final[False]["event_type"])
        self.assertEqual("failure", by_final[True]["event_type"])
        ingress = collector.ingress_snapshot()
        self.assertGreaterEqual(ingress["critical_enqueued"], 1)
        self.assertGreaterEqual(ingress["normal_enqueued"], 1)

    def test_result_is_queued_and_wake_notified_before_collector_recording(self):
        collector = BreadcrumbTraceCollector(lambda: True)
        callbacks = []
        process = ScannerProcess(
            scanner=DummyScanner(), interval_in_ms=0, verbose=False,
            breadcrumb_trace=collector.create_emitter(),
            result_available_callback=lambda: callbacks.append("notified"),
        )
        self.addCleanup(process.close_queues)
        entered = threading.Event()
        release = threading.Event()
        emitter = process._ScannerProcess__breadcrumb_trace
        original_record = emitter.record

        def blocking_record(source, message, details=None, **metadata):
            if message == "scan_result_published":
                callbacks.append("record_started")
                entered.set()
                self.assertTrue(release.wait(2))
            return original_record(source, message, details, **metadata)

        emitter.record = blocking_record
        result = ScannerResult(datetime.now(), [], scanned_path_pair_ids={"pair"})
        publisher = threading.Thread(target=process._ScannerProcess__publish_result, args=(result,))
        publisher.start()
        self.assertTrue(entered.wait(2))
        self.assertEqual(["notified", "record_started"], callbacks)
        self.assertIs(result, process.pop_latest_result())
        release.set()
        publisher.join(2)
        self.assertFalse(publisher.is_alive())

    def test_scan_started_records_drained_target_for_inline_scan(self):
        collector = BreadcrumbTraceCollector(lambda: True)
        scanner = DummyScanner()
        scanner.scanned_path_pair_ids = lambda: {"private-pair-id"}
        scanner.path_pair_id = "private-pair-id"
        process = ScannerProcess(
            scanner=scanner, interval_in_ms=0, verbose=False,
            breadcrumb_trace=collector.create_emitter(),
        )
        self.addCleanup(process.close_queues)
        emitter = process._ScannerProcess__breadcrumb_trace
        original_record = emitter.record
        scan_started_dispositions = []

        def capture_scan_started_disposition(source, message, details=None, **metadata):
            disposition = original_record(source, message, details, **metadata)
            if message == "scan_started":
                scan_started_dispositions.append(disposition)
            return disposition

        emitter.record = capture_scan_started_disposition
        process.run_init()
        process.prioritize_scan("private-pair-id")
        process._ScannerProcess__run_inline_scan()
        process._ScannerProcess__run_inline_scan()
        self.assertEqual(["enqueued", "enqueued"], scan_started_dispositions)

        deadline = time.monotonic() + 1
        snapshot = collector.snapshot()
        entries = snapshot["entries"]
        started_entries = [entry for entry in entries if entry["message"] == "scan_started"]
        published_entries = [
            entry for entry in entries if entry["message"] == "scan_result_published"
        ]
        while (
                len(started_entries) < 2 or len(published_entries) < 2
        ) and time.monotonic() < deadline:
            time.sleep(0.001)
            snapshot = collector.snapshot()
            entries = snapshot["entries"]
            started_entries = [entry for entry in entries if entry["message"] == "scan_started"]
            published_entries = [
                entry for entry in entries if entry["message"] == "scan_result_published"
            ]

        self.assertEqual(2, len(started_entries))
        self.assertEqual(2, len(published_entries))
        started = started_entries[0]
        published = published_entries[0]
        expected = opaque_trace_correlation("scan-pair|private-pair-id")
        self.assertEqual([expected], started["details"]["requested_members"])
        self.assertEqual([expected], published["details"]["scanned_members"])
        self.assertEqual(started["corr_id"], published["corr_id"])
        self.assertLessEqual(started["details"]["monotonic_ms"], published["details"]["monotonic_ms"])
        self.assertEqual(["full"], started_entries[1]["details"]["requested_members"])
        self.assertEqual(started_entries[1]["corr_id"], published_entries[1]["corr_id"])
        self.assertLessEqual(
            started_entries[1]["details"]["monotonic_ms"],
            published_entries[1]["details"]["monotonic_ms"],
        )
        self.assertNotIn("private-pair-id", repr(entries))
        ingress = collector.ingress_snapshot()
        self.assertEqual(0, ingress["critical_rejected_count"])
        self.assertEqual(0, ingress["normal_rejected_count"])
        self.assertEqual(0, ingress["reservation_unknown"])
        self.assertEqual(0, snapshot["accounting"]["dropped_count"])
        self.assertEqual(0, snapshot["accounting"]["evicted_count"])

    def test_force_start_and_published_result_join_after_persistence_for_local_and_remote(self):
        collector = BreadcrumbTraceCollector(lambda: True, max_entries=32)
        expected = opaque_trace_correlation("scan-pair|request-result-pair")
        lifecycle_messages = {"force_scan", "scan_started", "scan_result_published"}
        admitted = []
        for scanner_type, expected_side in ((LocalPairScanner, "local"), (RemotePairScanner, "remote")):
            emitter = collector.create_emitter()
            original_record = emitter.record

            def capture_disposition(source, message, details=None, _record=original_record, **metadata):
                disposition = _record(source, message, details, **metadata)
                if message in lifecycle_messages:
                    admitted.append((details["scanner_side"], message, disposition))
                return disposition

            emitter.record = capture_disposition
            process = ScannerProcess(
                scanner=scanner_type(), interval_in_ms=0, verbose=False,
                breadcrumb_trace=emitter,
            )
            self.addCleanup(process.close_queues)
            process.run_init()
            process.force_scan("request-result-pair")
            process._ScannerProcess__run_inline_scan()

        expected_records = {
            (side, message) for side in ("local", "remote") for message in lifecycle_messages
        }
        self.assertEqual(6, len(admitted))
        self.assertEqual(expected_records, {(side, message) for side, message, _ in admitted})
        self.assertTrue(all(disposition == "enqueued" for _, _, disposition in admitted))
        deadline = time.monotonic() + 1
        while True:
            snapshot = collector.snapshot()
            entries = snapshot["entries"]
            retained = [
                entry for entry in entries if entry["message"] in lifecycle_messages
            ]
            retained_records = {
                (entry["details"].get("scanner_side"), entry["message"]) for entry in retained
            }
            if expected_records <= retained_records or time.monotonic() >= deadline:
                break
            time.sleep(0.001)
        self.assertEqual(expected_records, retained_records)
        self.assertEqual(6, len(retained))
        for expected_side in ("local", "remote"):
            side_entries = [
                entry for entry in entries
                if entry["details"].get("scanner_side") == expected_side
            ]
            request = next(entry for entry in side_entries if entry["message"] == "force_scan")
            started = next(entry for entry in side_entries if entry["message"] == "scan_started")
            result = next(entry for entry in side_entries if entry["message"] == "scan_result_published")
            request_details = request["details"]
            started_details = started["details"]
            result_details = result["details"]
            self.assertEqual(expected, request_details["request_correlation"])
            self.assertEqual([expected], started_details["requested_members"])
            self.assertEqual([expected], result_details["scanned_members"])
            self.assertEqual(expected_side, request_details["scanner_side"])
            self.assertEqual(request_details["scanner_side"], started_details["scanner_side"])
            self.assertEqual(started_details["scanner_side"], result_details["scanner_side"])
            self.assertEqual(request_details["session_digest"], started_details["session_digest"])
            self.assertEqual(started_details["session_digest"], result_details["session_digest"])
            self.assertEqual(0, request_details["current_generation"])
            self.assertEqual(1, started_details["generation"])
            self.assertEqual(started_details["generation"], result_details["generation"])
            self.assertTrue(result_details["final"])
            self.assertTrue(result_details["queue_published"])
            self.assertNotIn("request-result-pair", repr(side_entries))
        self.assertNotIn("request-result-pair", repr(entries))
        ingress = collector.ingress_snapshot()
        self.assertEqual(0, ingress["critical_rejected_count"])
        self.assertEqual(0, ingress["normal_rejected_count"])
        self.assertEqual(0, ingress["reservation_unknown"])
        self.assertEqual(0, snapshot["accounting"]["dropped_count"])
        self.assertEqual(0, snapshot["accounting"]["evicted_count"])

    def test_force_scan_coalesces_requests_during_active_scan(self):
        started = threading.Event()
        release = threading.Event()
        active_lock = threading.Lock()
        active_count = 0
        max_active_count = 0
        scan_calls = 0

        def scan():
            nonlocal active_count, max_active_count, scan_calls
            scan_calls += 1
            with active_lock:
                active_count += 1
                max_active_count = max(max_active_count, active_count)
            started.set()
            self.assertTrue(release.wait(2))
            with active_lock:
                active_count -= 1
            return []

        scanner = DummyScanner()
        scanner.scan = scan
        process = ScannerProcess(scanner=scanner, interval_in_ms=0, verbose=False)
        self.addCleanup(process.close_queues)
        process.force_scan()
        worker = threading.Thread(target=process.run_loop)
        worker.start()
        self.assertTrue(started.wait(2))
        for path_pair_id in (None, "pair-a", "pair-a", "pair-b", None, "pair-c"):
            process.force_scan(path_pair_id)
        with process._ScannerProcess__scan_target_queue.mutex:
            self.assertEqual([None], list(process._ScannerProcess__scan_target_queue.queue))
        release.set()
        worker.join(2)
        self.assertFalse(worker.is_alive())
        self.assertEqual(1, max_active_count)
        process.run_loop()
        self.assertEqual(2, scan_calls)

    def test_prioritize_scan_interrupts_full_worker_then_schedules_selected_pair_and_full_followup(self):
        process = ScannerProcess(
            scanner=DummyScanner(), interval_in_ms=1000, verbose=False,
            recycle_scan_worker=True,
        )
        self.addCleanup(process.close_queues)
        worker = MagicMock()
        worker.pid = 1
        worker.is_alive.side_effect = [True, True, False, False]
        process._ScannerProcess__scan_worker = worker
        process._ScannerProcess__scan_worker_started_at = datetime.now()
        process._ScannerProcess__scan_worker_control_connection = _MessageConnection([])
        process._ScannerProcess__scan_worker_target_path_pair_ids = None
        process._ScannerProcess__scan_generation = 1

        process.force_scan()
        process.prioritize_scan("pair-6")
        process._ScannerProcess__poll_scan_worker()

        worker.terminate.assert_called_once_with()
        self.assertEqual(({"pair-6"}, True), process._ScannerProcess__scan_target_queue.take())
        self.assertTrue(process._ScannerProcess__priority_requires_full_followup)

        completed_worker = MagicMock()
        completed_worker.pid = 2
        completed_worker.is_alive.return_value = False
        process._ScannerProcess__scan_worker = completed_worker
        process._ScannerProcess__scan_worker_started_at = datetime.now()
        process._ScannerProcess__scan_worker_control_connection = _MessageConnection([])
        process._ScannerProcess__scan_worker_target_path_pair_ids = {"pair-6"}
        process._ScannerProcess__poll_scan_worker()

        self.assertFalse(process._ScannerProcess__priority_requires_full_followup)
        self.assertEqual((None, False), process._ScannerProcess__scan_target_queue.take())

    def test_priority_target_is_drained_before_queued_full_scan(self):
        process = ScannerProcess(
            scanner=DummyScanner(), interval_in_ms=1000, verbose=False,
            recycle_scan_worker=True,
        )
        self.addCleanup(process.close_queues)

        process.force_scan()
        process.prioritize_scan("pair-6")

        self.assertEqual(({"pair-6"}, True), process._ScannerProcess__scan_target_queue.take())
        self.assertEqual((None, False), process._ScannerProcess__scan_target_queue.take())

    def test_inline_full_scan_queues_selected_pair_for_successor_generation(self):
        scanner = DummyScanner()
        scanner.prioritize_path_pair = MagicMock()
        process = ScannerProcess(scanner=scanner, interval_in_ms=1000, verbose=False)
        self.addCleanup(process.close_queues)
        process._ScannerProcess__inline_scan_active.set()
        process._ScannerProcess__inline_scan_target_path_pair_ids = None

        process.prioritize_scan("pair-6")

        scanner.prioritize_path_pair.assert_not_called()
        self.assertEqual("queued", process.priority_state("pair-6"))

    def test_inline_scoped_scan_coalesces_browser_priority_for_active_pair(self):
        process = ScannerProcess(scanner=DummyScanner(), interval_in_ms=1000, verbose=False)
        self.addCleanup(process.close_queues)
        process._ScannerProcess__inline_scan_active.set()
        process._ScannerProcess__inline_scan_target_path_pair_ids = {"pair-6"}

        process.prioritize_scan("pair-6")

        self.assertFalse(process._ScannerProcess__scan_target_queue.priority_pending())

    def test_inline_scoped_scan_queues_same_pair_when_successor_is_required(self):
        process = ScannerProcess(scanner=DummyScanner(), interval_in_ms=1000, verbose=False)
        self.addCleanup(process.close_queues)
        process._ScannerProcess__inline_scan_active.set()
        process._ScannerProcess__inline_scan_target_path_pair_ids = {"pair-6"}

        process.prioritize_scan("pair-6", require_successor=True)

        self.assertEqual(({"pair-6"}, True), process._ScannerProcess__scan_target_queue.take())

    def test_recycled_scoped_scan_coalesces_browser_priority_for_active_pair(self):
        process = ScannerProcess(
            scanner=DummyScanner(), interval_in_ms=1000, verbose=False,
            recycle_scan_worker=True,
        )
        self.addCleanup(process.close_queues)
        process._ScannerProcess__scan_worker_target_path_pair_ids = {"pair-6"}

        process.prioritize_scan("pair-6")

        self.assertFalse(process._ScannerProcess__scan_target_queue.priority_pending())

    def test_recycled_scoped_scan_queues_same_pair_when_successor_is_required(self):
        process = ScannerProcess(
            scanner=DummyScanner(), interval_in_ms=1000, verbose=False,
            recycle_scan_worker=True,
        )
        self.addCleanup(process.close_queues)
        process._ScannerProcess__scan_worker_target_path_pair_ids = {"pair-6"}

        process.prioritize_scan("pair-6", require_successor=True)

        self.assertEqual(({"pair-6"}, True), process._ScannerProcess__scan_target_queue.take())

    def test_priority_request_breadcrumb_records_queue_and_coalescing_with_opaque_identity(self):
        collector = BreadcrumbTraceCollector(lambda: True, max_entries=16)
        scanner = LocalPairScanner()
        scanner.path_pair_id = "private-pair-id"
        scanner.path_pair_name = "Private Pair Name"
        process = ScannerProcess(
            scanner=scanner, interval_in_ms=1000, verbose=False,
            breadcrumb_trace=collector.create_emitter(),
        )
        self.addCleanup(process.close_queues)
        process._ScannerProcess__scan_generation = 7
        process._ScannerProcess__session_token = "private-session-token"
        emitter = process._ScannerProcess__breadcrumb_trace
        original_record = emitter.record
        ingress_details = []

        def record(*args, **kwargs):
            if args[1] == "scan_priority_requested":
                ingress_details.append(args[2])
            return original_record(*args, **kwargs)

        emitter.record = record

        process.prioritize_scan("private-pair-id")
        process.prioritize_scan("private-pair-id")
        process._ScannerProcess__inline_scan_active.set()
        process._ScannerProcess__inline_scan_target_path_pair_ids = {"private-pair-id"}
        process._ScannerProcess__wake_event.clear()
        process.prioritize_scan("private-pair-id")
        self.assertFalse(process._ScannerProcess__wake_event.is_set())
        process.prioritize_scan("private-pair-id", require_successor=True)

        entries = [
            entry for entry in collector.snapshot()["entries"]
            if entry["message"] == "scan_priority_requested"
        ]
        self.assertEqual(
            ["queued", "coalesced_pending", "coalesced_active", "coalesced_pending"],
            [entry["details"]["decision"] for entry in entries],
        )
        expected_pair = opaque_trace_correlation("scan-pair|private-pair-id")
        self.assertEqual(4, len(ingress_details))
        self.assertTrue(all(
            details["scan_digest"] == trace_session_digest("private-session-token")
            for details in ingress_details
        ))
        expected_corr_id = "local:{}:7".format(trace_session_digest("private-session-token"))
        for entry in entries:
            details = entry["details"]
            self.assertEqual("scan_priority_request.v1", details["schema"])
            self.assertEqual(expected_pair, details["request_correlation"])
            self.assertEqual("local", details["scanner_side"])
            self.assertEqual(trace_session_digest("private-session-token"), details["scan_digest"])
            self.assertEqual(7, details["current_generation"])
            self.assertIsInstance(details["utc"], str)
            self.assertIsInstance(details["monotonic_ms"], int)
            self.assertEqual(9, len(details))
            self.assertEqual("scanner_process", entry["category"])
            self.assertEqual("scan", entry["stage"])
            self.assertEqual(expected_corr_id, entry["corr_id"])
        self.assertFalse(entries[2]["details"]["require_successor"])
        self.assertTrue(entries[3]["details"]["require_successor"])
        self.assertTrue(process._ScannerProcess__wake_event.is_set())
        serialized = repr(collector.snapshot())
        self.assertNotIn("private-pair-id", serialized)
        self.assertNotIn("Private Pair Name", serialized)
        self.assertNotIn("private-session-token", serialized)

    def test_priority_request_breadcrumb_joins_actual_scan_start_and_result(self):
        with tempfile.TemporaryDirectory() as spool_dir:
            collector = BreadcrumbTraceCollector(
                lambda: True, max_entries=16, policy={"default": "info"},
                durable_enabled=True, durable_path=spool_dir,
            )
            scanner = LocalPairScanner()
            scanner.path_pair_id = "private-pair-id"
            scanner.path_pair_name = "Private Pair Name"
            process = ScannerProcess(
                scanner=scanner, interval_in_ms=1000, verbose=False,
                breadcrumb_trace=collector.create_emitter(),
            )
            self.addCleanup(process.close_queues)
            process._ScannerProcess__session_token = "joinable-session"

            process.run_init()
            process.prioritize_scan("private-pair-id")
            process.run_loop()
            collector.close(timeout=2.0)

            with open(os.path.join(spool_dir, "breadcrumbs.jsonl"), encoding="utf-8") as handle:
                records = [json.loads(line) for line in handle if line.strip()]

        request = next(entry for entry in records if entry.get("message") == "scan_priority_requested")
        started = next(entry for entry in records if entry.get("message") == "scan_started")
        result = next(entry for entry in records if entry.get("message") == "scan_result_published")
        details = request["details"]
        expected_digest = trace_session_digest("joinable-session")
        self.assertEqual(0, details["current_generation"])
        self.assertEqual("queued", details["decision"])
        self.assertEqual(expected_digest, details["scan_digest"])
        self.assertEqual("local", details["scanner_side"])
        self.assertEqual("local:{}:0".format(expected_digest), request["corr_id"])
        self.assertEqual("local:{}:1".format(expected_digest), started["corr_id"])
        self.assertEqual(started["corr_id"], result["corr_id"])
        self.assertEqual(1, started["details"]["generation"])
        self.assertEqual(started["details"]["generation"], result["details"]["generation"])
        expected_pair = opaque_trace_correlation("scan-pair|private-pair-id")
        self.assertEqual(expected_pair, details["request_correlation"])
        self.assertEqual([expected_pair], started["details"]["requested_members"])
        self.assertEqual([expected_pair], result["details"]["scanned_members"])
        self.assertNotIn("private-pair-id", repr(records))
        self.assertNotIn("Private Pair Name", repr(records))
        self.assertNotIn("joinable-session", repr(records))

    def test_priority_request_breadcrumb_preserves_pre_wake_timestamps(self):
        collector = BreadcrumbTraceCollector(lambda: True, max_entries=8)
        process = ScannerProcess(
            scanner=DummyScanner(), interval_in_ms=1000, verbose=False,
            breadcrumb_trace=collector.create_emitter(),
        )
        self.addCleanup(process.close_queues)
        before_utc = datetime(2026, 9, 26, 1, 2, 3, tzinfo=timezone.utc)
        after_utc = datetime(2026, 9, 26, 4, 5, 6, tzinfo=timezone.utc)
        clock = {"utc": before_utc, "monotonic_ns": 123_000_000}
        wake_event = threading.Event()

        class AdvancingWakeEvent:
            def set(self):
                clock["utc"] = after_utc
                clock["monotonic_ns"] = 456_000_000
                wake_event.set()

            def is_set(self):
                return wake_event.is_set()

            def clear(self):
                wake_event.clear()

        process._ScannerProcess__wake_event = AdvancingWakeEvent()
        with patch(
            "controller.scan.scanner_process.datetime",
            SimpleNamespace(now=lambda _timezone: clock["utc"]),
        ), patch(
            "controller.scan.scanner_process.time.monotonic_ns",
            side_effect=lambda: clock["monotonic_ns"],
        ):
            process.prioritize_scan("pair-6")

        entry = next(
            item for item in collector.snapshot()["entries"]
            if item["message"] == "scan_priority_requested"
        )
        self.assertEqual(before_utc.isoformat(), entry["details"]["utc"])
        self.assertEqual(123, entry["details"]["monotonic_ms"])
        self.assertEqual(after_utc, clock["utc"])
        self.assertEqual(456_000_000, clock["monotonic_ns"])
        self.assertTrue(process._ScannerProcess__wake_event.is_set())

    def test_recycled_priority_request_breadcrumb_records_active_coalescing_without_wake(self):
        collector = BreadcrumbTraceCollector(lambda: True, max_entries=8)
        process = ScannerProcess(
            scanner=RemotePairScanner(), interval_in_ms=1000, verbose=False,
            recycle_scan_worker=True, breadcrumb_trace=collector.create_emitter(),
        )
        self.addCleanup(process.close_queues)
        process._ScannerProcess__scan_generation = 3
        process._ScannerProcess__scan_worker_target_path_pair_ids = {"pair-6"}
        process.prioritize_scan("pair-6")

        entry = next(
            item for item in collector.snapshot()["entries"]
            if item["message"] == "scan_priority_requested"
        )
        self.assertEqual("coalesced_active", entry["details"]["decision"])
        self.assertEqual("remote", entry["details"]["scanner_side"])
        self.assertEqual(3, entry["details"]["current_generation"])
        self.assertFalse(process._ScannerProcess__wake_event.is_set())
        self.assertFalse(process._ScannerProcess__scan_target_queue.priority_pending())

    def test_recycled_priority_request_breadcrumb_records_queued_successor(self):
        collector = BreadcrumbTraceCollector(lambda: True, max_entries=8)
        process = ScannerProcess(
            scanner=RemotePairScanner(), interval_in_ms=1000, verbose=False,
            recycle_scan_worker=True, breadcrumb_trace=collector.create_emitter(),
        )
        self.addCleanup(process.close_queues)
        process._ScannerProcess__scan_generation = 3
        process._ScannerProcess__scan_worker_target_path_pair_ids = {"pair-6"}

        process.prioritize_scan("pair-6", require_successor=True)

        entry = next(
            item for item in collector.snapshot()["entries"]
            if item["message"] == "scan_priority_requested"
        )
        self.assertEqual("queued", entry["details"]["decision"])
        self.assertTrue(entry["details"]["require_successor"])
        self.assertEqual(({"pair-6"}, True), process._ScannerProcess__scan_target_queue.take())
        self.assertTrue(process._ScannerProcess__priority_interrupt_event.is_set())
        self.assertTrue(process._ScannerProcess__wake_event.is_set())

    def test_priority_request_ingress_rejects_busy_collector_admission_without_waiting(self):
        collector = BreadcrumbTraceCollector(lambda: True, max_entries=8)
        process = ScannerProcess(
            scanner=DummyScanner(), interval_in_ms=1000, verbose=False,
            breadcrumb_trace=collector.create_emitter(),
        )
        self.addCleanup(process.close_queues)
        admission_lock = collector._BreadcrumbTraceCollector__ingress_admission_lock
        self.assertIsNotNone(admission_lock)
        admission_lock.acquire()
        try:
            started = time.monotonic()
            process.prioritize_scan("pair-6")
            elapsed = time.monotonic() - started
        finally:
            admission_lock.release()

        self.assertLess(elapsed, 0.2)
        self.assertTrue(process._ScannerProcess__wake_event.is_set())
        self.assertEqual(({"pair-6"}, True), process._ScannerProcess__scan_target_queue.take())

    def test_priority_request_ingress_does_not_wait_for_collector_retention_lock(self):
        collector = BreadcrumbTraceCollector(lambda: True, max_entries=8)
        process = ScannerProcess(
            scanner=DummyScanner(), interval_in_ms=1000, verbose=False,
            breadcrumb_trace=collector.create_emitter(),
        )
        self.addCleanup(process.close_queues)
        retention_lock = collector._BreadcrumbTraceCollector__lock
        lock_held = threading.Event()
        release_lock = threading.Event()

        def hold_retention_lock():
            with retention_lock:
                lock_held.set()
                self.assertTrue(release_lock.wait(2))

        holder = threading.Thread(target=hold_retention_lock)
        holder.start()
        self.assertTrue(lock_held.wait(2))
        try:
            started = time.monotonic()
            process.prioritize_scan("pair-6")
            elapsed = time.monotonic() - started
            self.assertLess(elapsed, 0.2)
            self.assertTrue(process._ScannerProcess__wake_event.is_set())
            self.assertEqual(({"pair-6"}, True), process._ScannerProcess__scan_target_queue.take())
        finally:
            release_lock.set()
            holder.join(2)
        self.assertFalse(holder.is_alive())

        deadline = time.monotonic() + 1
        entries = []
        while time.monotonic() < deadline:
            entries = [
                item for item in collector.snapshot()["entries"]
                if item["message"] == "scan_priority_requested"
            ]
            if entries:
                break
            time.sleep(0.001)
        self.assertEqual(1, len(entries))
        self.assertEqual("queued", entries[0]["details"]["decision"])

    def test_priority_request_diagnostic_clock_and_recorder_failures_do_not_change_scheduling(self):
        clock_process = ScannerProcess(scanner=DummyScanner(), interval_in_ms=1000, verbose=False)
        self.addCleanup(clock_process.close_queues)
        with patch("controller.scan.scanner_process.time.monotonic_ns", side_effect=RuntimeError("clock unavailable")):
            clock_process.prioritize_scan("clock-pair")

        self.assertTrue(clock_process._ScannerProcess__wake_event.is_set())
        self.assertEqual(({"clock-pair"}, True), clock_process._ScannerProcess__scan_target_queue.take())

        collector = BreadcrumbTraceCollector(lambda: True, max_entries=8)
        recorder_process = ScannerProcess(
            scanner=DummyScanner(), interval_in_ms=1000, verbose=False,
            breadcrumb_trace=collector.create_emitter(),
        )
        self.addCleanup(recorder_process.close_queues)
        recorder_process._ScannerProcess__breadcrumb_trace.record = MagicMock(
            side_effect=RuntimeError("recorder unavailable"),
        )
        recorder_process.prioritize_scan("recorder-pair")

        self.assertTrue(recorder_process._ScannerProcess__wake_event.is_set())
        self.assertEqual(({"recorder-pair"}, True), recorder_process._ScannerProcess__scan_target_queue.take())

    def test_disabled_priority_request_breadcrumb_preserves_enqueue(self):
        collector = BreadcrumbTraceCollector(lambda: False, max_entries=8)
        process = ScannerProcess(
            scanner=DummyScanner(), interval_in_ms=1000, verbose=False,
            breadcrumb_trace=collector.create_emitter(),
        )
        self.addCleanup(process.close_queues)

        process.prioritize_scan("pair-6")

        self.assertEqual(({"pair-6"}, True), process._ScannerProcess__scan_target_queue.take())
        self.assertTrue(process._ScannerProcess__wake_event.is_set())
        self.assertEqual([], collector.snapshot()["entries"])

    def test_priority_state_distinguishes_queued_active_and_absent_pairs(self):
        process = ScannerProcess(
            scanner=DummyScanner(), interval_in_ms=1000, verbose=False,
            recycle_scan_worker=True,
        )
        self.addCleanup(process.close_queues)
        self.assertEqual("absent", process.priority_state("pair-6"))
        process._ScannerProcess__scan_worker_target_path_pair_ids = {"pair-6"}
        self.assertEqual("active", process.priority_state("pair-6"))
        process.prioritize_scan("pair-6", require_successor=True)
        self.assertEqual("queued", process.priority_state("pair-6"))
        self.assertEqual("absent", process.priority_state(""))

    def test_inline_priority_state_distinguishes_active_and_queued_successor(self):
        process = ScannerProcess(scanner=DummyScanner(), interval_in_ms=1000, verbose=False)
        self.addCleanup(process.close_queues)
        process._ScannerProcess__inline_scan_active.set()
        process._ScannerProcess__inline_scan_target_path_pair_ids = {"pair-6"}

        self.assertEqual("active", process.priority_state("pair-6"))
        process.prioritize_scan("pair-6", require_successor=True)
        self.assertEqual("queued", process.priority_state("pair-6"))

    def test_recycled_same_pair_successor_finishing_between_polls_skips_cadence(self):
        """A queued Queue successor must not wait a full cadence after exit."""
        process = ScannerProcess(
            scanner=DummyScanner(), interval_in_ms=1000, verbose=False,
            recycle_scan_worker=True,
        )
        self.addCleanup(process.close_queues)
        worker = MagicMock()
        worker.pid = 1
        worker.is_alive.return_value = False
        process._ScannerProcess__scan_worker = worker
        process._ScannerProcess__scan_worker_started_at = datetime.now()
        process._ScannerProcess__scan_worker_control_connection = _MessageConnection([])
        process._ScannerProcess__scan_worker_target_path_pair_ids = {"pair-6"}
        process._ScannerProcess__scan_generation = 6

        # The request lands after the worker's last active poll.  The next
        # poll therefore sees only its terminal state and must still honor
        # the already-signalled successor without sleeping for 1000ms.
        process.prioritize_scan("pair-6", require_successor=True)
        started_at = time.monotonic()
        process._ScannerProcess__poll_scan_worker()

        self.assertLess(time.monotonic() - started_at, 0.2)
        self.assertEqual(({"pair-6"}, True), process._ScannerProcess__scan_target_queue.take())

    def test_inline_same_pair_successor_runs_after_active_scan_without_cadence_delay(self):
        """The local inline coordinator preserves the same successor contract."""
        started = threading.Event()
        successor_started = threading.Event()
        release = threading.Event()
        targets = []
        scan_count = 0
        scanner = DummyScanner()

        def set_target(target):
            targets.append(None if target is None else set(target))

        def scan():
            nonlocal scan_count
            scan_count += 1
            if scan_count == 1:
                started.set()
                self.assertTrue(release.wait(2))
            else:
                successor_started.set()
            return []

        scanner.set_scan_target_path_pair_ids = set_target
        scanner.scan = scan
        process = ScannerProcess(scanner=scanner, interval_in_ms=1000, verbose=False)
        self.addCleanup(process.close_queues)
        active = threading.Thread(target=process.run_loop)
        active.start()
        self.assertTrue(started.wait(2))
        process.prioritize_scan("pair-6", require_successor=True)
        release.set()
        active.join(2)
        self.assertFalse(active.is_alive())

        successor = threading.Thread(target=process.run_loop)
        successor.start()

        self.assertTrue(successor_started.wait(0.2))
        successor.join(2)
        self.assertFalse(successor.is_alive())
        self.assertEqual(1, targets.count({"pair-6"}))
        self.assertLess(targets.index({"pair-6"}), len(targets) - 1)

    def test_inline_initial_priority_runs_target_then_skips_interval_for_full_followup(self):
        process = ScannerProcess(scanner=DummyScanner(), interval_in_ms=1000, verbose=False)
        self.addCleanup(process.close_queues)
        process.prioritize_scan("pair-6")

        started_at = time.monotonic()
        process.run_loop()

        self.assertLess(time.monotonic() - started_at, 0.2)
        self.assertFalse(process._ScannerProcess__priority_requires_full_followup)
        self.assertFalse(process._ScannerProcess__scan_target_queue.empty())
        self.assertEqual((None, False), process._ScannerProcess__scan_target_queue.take())

    def test_create_scanner_worker_uses_explicit_spawn_context(self):
        spawn_context = MagicMock()
        worker = MagicMock()
        spawn_context.Process.return_value = worker
        with patch("controller.scan.scanner_process.multiprocessing.get_context", return_value=spawn_context) as get_context:
            created = _create_scanner_worker(
                DummyScanner(), MagicMock(), None, MagicMock(), None, "flow", None, None,
            )

        self.assertIs(worker, created)
        get_context.assert_called_once_with("spawn")
        spawn_context.Process.assert_called_once()
        self.assertIs(_run_scanner_once, spawn_context.Process.call_args.kwargs["target"])

    def test_default_inline_scan_does_not_create_recycled_worker(self):
        scanner = DummyScanner()
        scanner.scan = MagicMock(return_value=[])
        process = ScannerProcess(scanner=scanner, interval_in_ms=0, verbose=False)
        self.addCleanup(process.close_queues)

        with patch("controller.scan.scanner_process._create_scanner_worker") as create_worker:
            process.run_init()
            process.run_loop()

        create_worker.assert_not_called()
        scanner.scan.assert_called_once_with()

    def test_progressive_scan_keeps_manifest_and_root_events_in_order(self):
        process = ScannerProcess(scanner=ProgressiveScanner(), interval_in_ms=0, verbose=False)
        self.addCleanup(process.close_queues)

        process.run_loop()
        results = process.pop_results()

        self.assertGreaterEqual(len(results), 4)
        self.assertEqual({"a", "b"}, results[0].root_names)
        self.assertEqual(["a"], [file.name for file in results[1].files])
        self.assertEqual({"pair"}, results[-1].completed_path_pair_ids)
        self.assertTrue(all(result.generation == 1 for result in results))
        self.assertIsNone(process._ScannerProcess__scan_worker)

    def test_progressive_scan_carries_model_owned_unchanged_root_hint_to_full_snapshot(self):
        scanner = FingerprintProgressiveScanner()
        process = ScannerProcess(scanner=scanner, interval_in_ms=0, verbose=False)
        self.addCleanup(process.close_queues)
        fingerprint = "a" * 64

        process.set_accepted_root_fingerprints({"pair": {"a": fingerprint}})
        process.run_loop()
        results = process.pop_results()

        self.assertEqual({"pair": {"a": fingerprint}}, scanner.accepted)
        marker_events = [result for result in results if result.unchanged_root_fingerprints]
        self.assertTrue(marker_events)
        self.assertTrue(all(result.unchanged_root_fingerprints == {"a": fingerprint}
                            for result in marker_events))
        final = next(result for result in results if result.is_full_snapshot)
        self.assertEqual({"pair": {"a": fingerprint}}, final.unchanged_root_fingerprints_by_pair)

    def test_forced_successor_scan_uses_hint_staged_after_queued_scan_admission(self):
        scanner = BlockingFingerprintScanner()
        process = ScannerProcess(scanner=scanner, interval_in_ms=0, verbose=False)
        self.addCleanup(process.close_queues)
        old = {"pair": {"root": "old"}}
        current = {"pair": {"root": "current"}}
        process.set_accepted_root_fingerprints(old)

        admitted_scan = threading.Thread(target=process.run_loop)
        admitted_scan.start()
        self.assertTrue(scanner.started.wait(timeout=1))

        # ModelUpdater drains the queued result then stages its newly accepted
        # fingerprints while a forced successor is waiting to begin.  This
        # must not mutate the already-admitted scan's scanner instance.
        process.set_accepted_root_fingerprints(current)
        self.assertEqual(old, scanner.accepted)
        scanner.release.set()
        admitted_scan.join(timeout=1)
        self.assertFalse(admitted_scan.is_alive())

        process.force_scan()
        process.run_loop()

        self.assertEqual([old, current], scanner.observed)

    def test_spawned_scan_handoff_keeps_admitted_hint_and_updates_successor(self):
        self._scan_run_patcher.stop()
        scanner = SpawnedFingerprintScanner()
        self.addCleanup(scanner.observed.join_thread)
        self.addCleanup(scanner.observed.close)
        process = ScannerProcess(
            scanner=scanner,
            interval_in_ms=0,
            verbose=False,
            recycle_scan_worker=True,
        )
        self.addCleanup(process.close_queues)
        self.addCleanup(process.run_cleanup)
        old = {"pair": {"root": "old"}}
        current = {"pair": {"root": "current"}}
        process.set_accepted_root_fingerprints(old)

        # One budget covers cold spawn, both generations, and result reads.
        deadline = time.monotonic() + 8
        process.run_loop()
        self.assertTrue(scanner.started.wait(timeout=max(0.0, deadline - time.monotonic())))

        # The first child has already crossed the admission boundary.  A
        # concurrent model update must stage for the successor, not mutate it.
        process.set_accepted_root_fingerprints(current)
        self.assertEqual(old, scanner.accepted)
        scanner.release.set()

        while process._ScannerProcess__scan_worker is not None and time.monotonic() < deadline:
            process.run_loop()
        self.assertIsNone(process._ScannerProcess__scan_worker)
        self.assertEqual(old, scanner.observed.get(timeout=max(0.0, deadline - time.monotonic())))

        process.force_scan()
        process.run_loop()
        while process._ScannerProcess__scan_worker is not None and time.monotonic() < deadline:
            process.run_loop()
        self.assertIsNone(process._ScannerProcess__scan_worker)
        self.assertEqual(current, scanner.observed.get(timeout=max(0.0, deadline - time.monotonic())))

    def test_multi_path_scanner_routes_root_fingerprints_only_to_matching_pair(self):
        first = MagicMock()
        first.path_pair_id = "pair-a"
        second = MagicMock()
        second.path_pair_id = "pair-b"
        scanner = MultiPathRemoteScanner([first, second])
        fingerprints = {
            "pair-a": {"root-a": "a" * 64},
            "pair-b": {"root-b": "b" * 64},
            "unrelated": {"root-c": "c" * 64},
        }

        scanner.set_accepted_root_fingerprints(fingerprints)

        first.set_accepted_root_fingerprints.assert_called_once_with(fingerprints["pair-a"])
        second.set_accepted_root_fingerprints.assert_called_once_with(fingerprints["pair-b"])

    def test_burst_progressive_queue_preserves_lossless_final_snapshot(self):
        process = ScannerProcess(scanner=BurstProgressiveScanner(), interval_in_ms=0, verbose=False)
        self.addCleanup(process.close_queues)

        process.run_loop()
        results = process.pop_results()
        final_results = [result for result in results if result.is_full_snapshot]

        self.assertEqual(2, len(final_results))
        final = final_results[0]
        self.assertTrue(final.is_scan_final)
        self.assertEqual({"pair"}, final.full_snapshot_path_pair_ids)
        self.assertEqual({"root-{}".format(index) for index in range(512)},
                         {file.name for file in final.files})
        completion_index = next(
            index for index, result in enumerate(results)
            if result.completed_path_pair_ids == {"pair"} and not result.is_full_snapshot
        )
        self.assertLess(completion_index, results.index(final))

    def test_bounded_queue_preserves_pair_completion_markers_before_full_snapshot(self):
        bounded_queue = queue.Queue(maxsize=3)

        def ordinary(name):
            return ScannerResult(
                datetime.now(), [SystemFile(name, 1)], scanned_path_pair_ids={"pair"},
                is_progress=True, is_scan_final=False,
            )

        def completion(pair_id):
            return ScannerResult(
                datetime.now(), [], scanned_path_pair_ids={pair_id},
                is_progress=True, completed_path_pair_ids={pair_id}, is_scan_final=False,
            )

        for index in range(3):
            _publish_bounded_result(bounded_queue, ordinary("root-{}".format(index)))
        _publish_bounded_result(bounded_queue, completion("pair-a"))
        _publish_bounded_result(bounded_queue, completion("pair-b"))
        _publish_bounded_result(bounded_queue, ordinary("discarded-root"))

        retained = list(bounded_queue.queue)
        self.assertEqual(
            {"pair-a", "pair-b"},
            set().union(*(result.completed_path_pair_ids for result in retained)),
        )
        self.assertEqual(1, len([result for result in retained if result.files]))

        full_snapshot = ScannerResult(
            datetime.now(), [SystemFile("authoritative", 10)], scanned_path_pair_ids={"pair"},
            is_progress=True, completed_path_pair_ids={"pair"},
            is_full_snapshot=True, full_snapshot_path_pair_ids={"pair"},
        )
        _publish_bounded_result(bounded_queue, full_snapshot)
        _publish_bounded_result(bounded_queue, ordinary("still-discarded"))

        retained = list(bounded_queue.queue)
        self.assertIn(full_snapshot, retained)
        self.assertEqual(
            {"pair-a", "pair-b"},
            set().union(*(
                result.completed_path_pair_ids
                for result in retained if not result.is_full_snapshot
            )),
        )

        protected_only_queue = queue.Queue(maxsize=2)
        _publish_bounded_result(protected_only_queue, completion("pair-a"))
        _publish_bounded_result(protected_only_queue, completion("pair-b"))
        _publish_bounded_result(protected_only_queue, full_snapshot)

        retained = list(protected_only_queue.queue)
        self.assertIn(full_snapshot, retained)
        self.assertEqual(2, len(retained))

    def test_bounded_queue_retries_authoritative_publish_after_concurrent_drain(self):
        class FullThenDrainedQueue:
            def __init__(self):
                self.put_attempts = 0
                self.published = []

            def put_nowait(self, item):
                self.put_attempts += 1
                if self.put_attempts == 1:
                    raise queue.Full
                self.published.append(item)

            @staticmethod
            def get_nowait():
                # Simulate another consumer emptying the queue after the
                # producer observed Full but before it could inspect entries.
                raise queue.Empty

        output_queue = FullThenDrainedQueue()
        final = ScannerResult(
            datetime.now(), [SystemFile("authoritative", 10)], scanned_path_pair_ids={"pair"},
            is_progress=True, completed_path_pair_ids={"pair"},
            is_full_snapshot=True, full_snapshot_path_pair_ids={"pair"},
        )

        _publish_bounded_result(output_queue, final)

        self.assertEqual(2, output_queue.put_attempts)
        self.assertEqual([final], output_queue.published)

    def test_bounded_queue_keeps_unrelated_failure_through_repeated_targeted_full_snapshots(self):
        bounded_queue = queue.Queue(maxsize=128)
        failed_pair = ScannerResult(
            datetime.now(), [], scanned_path_pair_ids={"pair-b"}, generation=1,
            failed=True, unknown_path_pair_ids={"pair-b"}, is_progress=True,
            is_targeted_scan=True,
        )
        _publish_bounded_result(bounded_queue, failed_pair)

        for generation in range(1, 131):
            targeted_final = ScannerResult(
                datetime.now(), [SystemFile("pair-a-{}".format(generation), generation)],
                scanned_path_pair_ids={"pair-a"}, generation=generation,
                is_progress=True, completed_path_pair_ids={"pair-a"},
                is_full_snapshot=True, full_snapshot_path_pair_ids={"pair-a"},
                is_targeted_scan=True,
            )
            _publish_bounded_result(bounded_queue, targeted_final)

        retained = list(bounded_queue.queue)
        self.assertIn(failed_pair, retained)
        self.assertTrue(any(
            result.full_snapshot_path_pair_ids == {"pair-a"} and result.generation == 130
            for result in retained
        ))

    def test_thread_coordinator_starts_stops_and_surfaces_inline_fatal_error(self):
        process = ScannerProcess(scanner=FatalScanner(), interval_in_ms=0, verbose=False)
        self.addCleanup(process.close_queues)

        process.start()
        deadline = time.monotonic() + 2
        while process.is_alive() and time.monotonic() < deadline:
            time.sleep(0.01)
        process.join(1)

        self.assertFalse(process.is_alive())
        with self.assertRaisesRegex(ScannerError, "fatal child error"):
            process.propagate_exception()

    def test_thread_coordinator_terminates_promptly_during_interval_wait(self):
        process = ScannerProcess(scanner=DummyScanner(), interval_in_ms=10_000, verbose=False)
        self.addCleanup(process.close_queues)

        process.start()
        deadline = time.monotonic() + 2
        while process.pop_latest_result() is None and time.monotonic() < deadline:
            time.sleep(0.01)
        process.terminate()
        process.join(1)

        self.assertFalse(process.is_alive())

    def test_retrieves_scan_results(self):
        # Use this as a signal to mock to control which result to send
        self.scan_signal = multiprocessing.Value('i', 0)
        self.scan_counter = multiprocessing.Value('i', 0)

        a = SystemFile("a", 100, True)
        aa = SystemFile("aa", 60, False)
        a.add_child(aa)
        ab = SystemFile("ab", 40, False)
        a.add_child(ab)

        b = SystemFile("b", 10, True)
        ba = SystemFile("ba", 10, True)
        b.add_child(ba)
        baa = SystemFile("baa", 10, False)
        ba.add_child(baa)

        c = SystemFile("c", 1234, False)

        mock_scanner = DummyScanner()
        mock_scanner.scan = MagicMock()

        def _scan():
            ret = None
            if self.scan_signal.value == 0:
                ret = [a]
            elif self.scan_signal.value == 1:
                ret = [a, b]
            elif self.scan_signal.value == 2:
                ret = [c]
            elif self.scan_signal.value == 3:
                ret = []
            self.scan_counter.value += 1
            return ret
        mock_scanner.scan.side_effect = _scan

        process = ScannerProcess(scanner=mock_scanner,
                                 interval_in_ms=100)
        process.run_init()
        process.run_loop()

        # wait for the first queued scan result
        while self.scan_counter.value < 1:
            pass
        result = process.pop_latest_result()
        self.assertEqual(1, len(result.files))
        self.assertEqual("a", result.files[0].name)
        self.assertEqual(True, result.files[0].is_dir)
        self.assertEqual(100, result.files[0].size)
        self.assertEqual(2, len(result.files[0].children))
        self.assertEqual("aa", result.files[0].children[0].name)
        self.assertEqual(False, result.files[0].children[0].is_dir)
        self.assertEqual(60, result.files[0].children[0].size)
        self.assertEqual("ab", result.files[0].children[1].name)
        self.assertEqual(False, result.files[0].children[1].is_dir)
        self.assertEqual(40, result.files[0].children[1].size)

        # signal for scan #1 and wait scan fetch
        self.scan_signal.value = 1
        process.run_loop()
        while self.scan_counter.value < 2:
            pass
        result = process.pop_latest_result()
        self.assertEqual(2, len(result.files))
        self.assertEqual("a", result.files[0].name)
        self.assertEqual(True, result.files[0].is_dir)
        self.assertEqual(100, result.files[0].size)
        self.assertEqual(2, len(result.files[0].children))
        self.assertEqual("aa", result.files[0].children[0].name)
        self.assertEqual(False, result.files[0].children[0].is_dir)
        self.assertEqual(60, result.files[0].children[0].size)
        self.assertEqual("ab", result.files[0].children[1].name)
        self.assertEqual(False, result.files[0].children[1].is_dir)
        self.assertEqual(40, result.files[0].children[1].size)
        self.assertEqual("b", result.files[1].name)
        self.assertEqual(True, result.files[1].is_dir)
        self.assertEqual(10, result.files[1].size)
        self.assertEqual(1, len(result.files[1].children))
        self.assertEqual("ba", result.files[1].children[0].name)
        self.assertEqual(True, result.files[1].children[0].is_dir)
        self.assertEqual(10, result.files[1].children[0].size)
        self.assertEqual(1, len(result.files[1].children[0].children))
        self.assertEqual("baa", result.files[1].children[0].children[0].name)
        self.assertEqual(False, result.files[1].children[0].children[0].is_dir)
        self.assertEqual(10, result.files[1].children[0].children[0].size)

        # signal for scan #2 and wait scan fetch
        self.scan_signal.value = 2
        process.run_loop()
        while self.scan_counter.value < 3:
            pass
        result = process.pop_latest_result()
        self.assertEqual(1, len(result.files))
        self.assertEqual("c", result.files[0].name)
        self.assertEqual(False, result.files[0].is_dir)
        self.assertEqual(1234, result.files[0].size)

        # signal for scan #3 and wait scan fetch
        self.scan_signal.value = 3
        process.run_loop()
        while self.scan_counter.value < 4:
            pass
        result = process.pop_latest_result()
        self.assertEqual(0, len(result.files))

    def test_run_loop_releases_scan_graph_before_interval_wait(self):
        root = SystemFile("root", 1, is_dir=True)
        root.add_child(SystemFile("child", 1))
        scanner = DummyScanner()
        scanner.scan = MagicMock(return_value=[root])
        scanner.pop_malformed_status_only_file_ids = MagicMock(return_value=[])
        scanner.pop_managed_extract_file_ids = MagicMock(return_value=[])
        process = ScannerProcess(scanner=scanner, interval_in_ms=100, verbose=False)
        self.addCleanup(process.close_queues)
        wake_event = _InspectingWakeEvent()
        process._ScannerProcess__wake_event = wake_event

        process.run_loop()

        self.assertNotIn("result", wake_event.run_loop_locals)
        self.assertNotIn("files", wake_event.run_loop_locals)
        self.assertNotIn("malformed_status_only_file_ids", wake_event.run_loop_locals)
        self.assertNotIn("managed_extract_file_ids", wake_event.run_loop_locals)
        queued = None
        deadline = time.monotonic() + 1.0
        while queued is None and time.monotonic() < deadline:
            queued = process.pop_latest_result()
            if queued is None:
                time.sleep(0.01)
        self.assertIsNotNone(queued)
        self.assertEqual("root", queued.files[0].name)

    def test_sends_error_result_on_recoverable_error(self):
        mock_scanner = DummyScanner()
        mock_scanner.scan = MagicMock()
        mock_scanner.scan.side_effect = ScannerError("recoverable error", recoverable=True)

        process = ScannerProcess(scanner=mock_scanner,
                                 interval_in_ms=100,
                                 verbose=False)
        process.logger = MagicMock()

        process.run_loop()
        result = process.pop_latest_result()
        self.assertEqual(0, len(result.files))
        self.assertTrue(result.failed)
        self.assertEqual({None}, result.recoverable_failure_path_pair_ids)
        self.assertEqual("recoverable error", result.error_message)
        process.logger.warning.assert_called_once()
        warning_message = process.logger.warning.call_args[0][0]
        self.assertIn("recoverable error", warning_message)
        self.assertIn("failed result", warning_message.lower())

    def test_local_scan_failed_breadcrumb_carries_same_run_origin(self):
        with tempfile.TemporaryDirectory(prefix="scanner_failure_origin") as temp_dir:
            blocked_root = os.path.join(temp_dir, "blocked")
            os.mkdir(blocked_root)
            with open(os.path.join(blocked_root, "file.txt"), "w") as handle:
                handle.write("content")
            real_scandir = os.scandir
            scanner = MultiPathLocalScanner([
                LocalScanner(temp_dir, use_temp_file=False, path_pair_id="pair", path_pair_name="pair-name"),
            ])
            trace = BreadcrumbTraceCollector(
                lambda: True,
                policy={"default": "off", "rules": {"scanner_process": "info"}},
                max_entries=16,
            )
            process = ScannerProcess(
                scanner=scanner, interval_in_ms=1, verbose=False, breadcrumb_trace=trace,
            )

            def scandir(path):
                if os.path.normcase(os.path.abspath(path)) == os.path.normcase(os.path.abspath(blocked_root)):
                    raise PermissionError(13, "permission denied", path)
                return real_scandir(path)

            with patch("system.scanner.os.scandir", side_effect=scandir):
                process.run_loop()

            result = process.pop_latest_result()
            self.assertIsNotNone(result)
            self.assertTrue(result.failed)
            self.assertEqual("scan_had_errors", result.failure_origin["failure_site"])
            self.assertEqual(13, result.failure_origin["failure_errno"])
            self.assertEqual("permission_error", result.failure_origin["failure_exception"])
            entries = trace.snapshot(category_prefix="scanner_process")["entries"]
            event = next(entry for entry in entries if entry["message"] == "scan_failed")
            details = event["details"]
            self.assertEqual("scan_had_errors", details["failure_site"])
            self.assertTrue(details["failure_recoverable"])
            self.assertEqual(13, details["failure_errno"])
            self.assertEqual("permission_error", details["failure_exception"])
            self.assertEqual(result.generation, details["generation"])
            self.assertEqual("<redacted>", details["session_digest"])
            self.assertEqual(
                "local:{}:{}".format(trace_session_digest(result.session_token), result.generation),
                event["corr_id"],
            )
            self.assertEqual(
                opaque_trace_correlation("scan-root|" +
                                         ModelFile.build_file_id("blocked", "pair")),
                details["failure_root_ref"],
            )
            self.assertEqual(opaque_trace_correlation("scan-pair|pair"), details["failure_pair_ref"])
            self.assertNotIn("blocked", repr(details))

    def test_recycled_recoverable_failure_retains_root_outcomes_without_recreating_dropped_roots(self):
        self.process = ScannerProcess(
            scanner=RecoverableRootOutcomeScanner(),
            interval_in_ms=100,
            verbose=False,
        )

        self.process.run_loop()
        events = self.process.pop_results()

        self.assertGreaterEqual(len(events), 2)
        progress = next(event for event in events if event.is_progress and not event.failed)
        failure = events[-1]
        self.assertTrue(failure.failed)
        self.assertEqual([], failure.files)
        self.assertEqual({"pair-a": {"selected": (True, True)}}, failure.root_scan_outcomes_by_pair)
        self.assertEqual({"selected": (True, True)}, progress.root_scan_outcomes_by_pair["pair-a"])

    def test_remote_missing_path_error_is_published_as_recoverable_result(self):
        expected_error = "SystemScannerError: Path does not exist: /remote/path/to/scan"
        scanner = RemoteScanner(
            remote_address="host",
            remote_username="user",
            remote_password="password",
            remote_port=22,
            remote_path_to_scan="/remote/path/to/scan",
            local_path_to_scan_script=__file__,
            remote_path_to_scan_script="/remote/path/to/scan/script",
        )
        mock_ssh = MagicMock()
        mock_ssh.shell_stream = None
        mock_ssh.shell.side_effect = [b"not-installed", SshcpError(expected_error)]
        scanner._RemoteScanner__ssh = mock_ssh

        process = ScannerProcess(scanner=scanner, interval_in_ms=100, verbose=False)
        wake_event = MagicMock()
        process._ScannerProcess__wake_event = wake_event
        # Include the time spent reporting the failure without depending
        # on how long an active test host takes to flush its log handlers.
        started = datetime.now()
        with patch("controller.scan.scanner_process.datetime", wraps=datetime) as clock:
            clock.now.side_effect = [started, started + timedelta(milliseconds=30)]
            process.run_loop()
        result = process.pop_latest_result()

        self.assertIsNotNone(result)
        self.assertTrue(result.failed)
        self.assertEqual(
            Localization.Error.REMOTE_SERVER_SCAN.format(expected_error),
            result.error_message,
        )
        self.assertEqual({None}, result.unknown_path_pair_ids)
        self.assertEqual({None}, result.recoverable_failure_path_pair_ids)
        wake_event.wait.assert_called_once_with(timeout=0.07)

    def test_scanner_result_preserves_legacy_positional_error_message_binding(self):
        result = ScannerResult(
            datetime.now(), [], [], [], {"pair"}, True, "legacy error", 17,
        )

        self.assertEqual(set(), result.recoverable_failure_path_pair_ids)
        self.assertIsNone(result.terminal_failure_path_pair_ids)
        self.assertEqual("legacy error", result.error_message)
        self.assertEqual(17, result.generation)

    def test_sends_partial_files_on_recoverable_error(self):
        partial_file = SystemFile("partial", 42, False)
        mock_scanner = DummyScanner()
        mock_scanner.scan = MagicMock()
        mock_scanner.scan.side_effect = ScannerError(
            "recoverable error",
            recoverable=True,
            files=[partial_file]
        )

        process = ScannerProcess(scanner=mock_scanner,
                                 interval_in_ms=100,
                                 verbose=False)
        process.logger = MagicMock()

        process.run_loop()
        result = process.pop_latest_result()
        self.assertEqual([partial_file], result.files)
        self.assertTrue(result.failed)
        self.assertEqual("recoverable error", result.error_message)

    def test_recoverable_error_reports_only_failed_path_pairs(self):
        process = ScannerProcess(
            scanner=RecoverableSelectedPairScanner(),
            interval_in_ms=100,
            verbose=False,
        )
        process.run_loop()
        result = process.pop_latest_result()

        self.assertTrue(result.failed)
        self.assertEqual({"pair-b"}, result.scanned_path_pair_ids)
        self.assertEqual({"pair-b"}, result.unknown_path_pair_ids)

    def test_recoverable_multi_pair_scan_publishes_lossless_snapshot_for_completed_pair(self):
        process = ScannerProcess(
            scanner=RecoverableSelectedPairScanner(),
            interval_in_ms=100,
            verbose=False,
        )
        self.addCleanup(process.close_queues)

        process.run_loop()
        results = process.pop_results()

        healthy = [
            result for result in results
            if result.is_full_snapshot and result.full_snapshot_path_pair_ids == {"pair-a"}
        ]
        self.assertEqual(1, len(healthy))
        self.assertEqual(["healthy"], [file.name for file in healthy[0].files])
        failed = results[-1]
        self.assertTrue(failed.failed)
        self.assertEqual({"pair-b"}, failed.unknown_path_pair_ids)

    def test_propagates_malformed_status_only_file_ids_with_scan_result(self):
        mock_scanner = DummyScanner()
        mock_scanner.scan = MagicMock(return_value=[])
        mock_scanner.pop_malformed_status_only_file_ids = MagicMock(return_value=["a"])
        mock_scanner.pop_managed_extract_file_ids = MagicMock(return_value=["managed-1"])

        process = ScannerProcess(scanner=mock_scanner,
                                 interval_in_ms=100,
                                 verbose=False)

        process.run_loop()
        result = process.pop_latest_result()

        self.assertEqual([], result.files)
        self.assertEqual(["a"], result.malformed_status_only_file_ids)
        self.assertEqual(["managed-1"], result.managed_extract_file_ids)
        mock_scanner.pop_malformed_status_only_file_ids.assert_called_once()
        mock_scanner.pop_managed_extract_file_ids.assert_called_once()

    def test_propagates_malformed_status_only_file_ids_on_recoverable_error(self):
        mock_scanner = DummyScanner()
        mock_scanner.scan = MagicMock(side_effect=ScannerError("recoverable error", recoverable=True))
        mock_scanner.pop_malformed_status_only_file_ids = MagicMock(return_value=["a"])
        mock_scanner.pop_managed_extract_file_ids = MagicMock(return_value=["managed-1"])

        process = ScannerProcess(scanner=mock_scanner,
                                 interval_in_ms=100,
                                 verbose=False)

        process.run_loop()
        result = process.pop_latest_result()

        self.assertTrue(result.failed)
        self.assertEqual("recoverable error", result.error_message)
        self.assertEqual(["a"], result.malformed_status_only_file_ids)
        self.assertEqual(["managed-1"], result.managed_extract_file_ids)
        mock_scanner.pop_malformed_status_only_file_ids.assert_called_once()
        mock_scanner.pop_managed_extract_file_ids.assert_called_once()

    def test_pop_latest_result_returns_last_drained_result_when_queue_get_fails(self):
        process = ScannerProcess(scanner=DummyScanner(), interval_in_ms=100, verbose=False)
        process.logger = MagicMock()
        first_result = object()
        process._ScannerProcess__queue = MagicMock()
        process._ScannerProcess__queue.get.side_effect = [first_result, OSError("queue broken")]

        latest_result = process.pop_latest_result()

        self.assertIs(latest_result, first_result)
        process.logger.warning.assert_called_once()
        self.assertIn("Scanner queue read failed", process.logger.warning.call_args[0][0])

    def test_pop_latest_result_ignores_release_marker_after_result(self):
        process = ScannerProcess(scanner=DummyScanner(), interval_in_ms=100, verbose=False)
        result = ScannerResult(datetime.now(), [])
        process._ScannerProcess__queue = MagicMock()
        process._ScannerProcess__queue.get.side_effect = [
            result,
            _ScannerQueueReleaseMarker(),
            queue.Empty(),
        ]

        self.assertIs(result, process.pop_latest_result())

    def test_pop_latest_result_returns_none_for_release_marker_only(self):
        process = ScannerProcess(scanner=DummyScanner(), interval_in_ms=100, verbose=False)
        process._ScannerProcess__queue = MagicMock()
        process._ScannerProcess__queue.get.side_effect = [
            _ScannerQueueReleaseMarker(),
            queue.Empty(),
        ]

        self.assertIsNone(process.pop_latest_result())

    def test_pop_latest_result_keeps_latest_real_result_across_release_markers(self):
        process = ScannerProcess(scanner=DummyScanner(), interval_in_ms=100, verbose=False)
        first = ScannerResult(datetime.now(), [SystemFile("first", 1)])
        latest = ScannerResult(datetime.now(), [SystemFile("latest", 2)])
        process._ScannerProcess__queue = MagicMock()
        process._ScannerProcess__queue.get.side_effect = [
            first,
            _ScannerQueueReleaseMarker(),
            latest,
            _ScannerQueueReleaseMarker(),
            queue.Empty(),
        ]

        self.assertIs(latest, process.pop_latest_result())

    def test_pop_latest_result_returns_latest_real_result_when_marker_precedes_queue_error(self):
        process = ScannerProcess(scanner=DummyScanner(), interval_in_ms=100, verbose=False)
        process.logger = MagicMock()
        result = ScannerResult(datetime.now(), [])
        process._ScannerProcess__queue = MagicMock()
        process._ScannerProcess__queue.get.side_effect = [
            result,
            _ScannerQueueReleaseMarker(),
            OSError("queue broken"),
        ]

        self.assertIs(result, process.pop_latest_result())
        process.logger.warning.assert_called_once()

    def test_run_loop_applies_targeted_scan_request_to_scanner(self):
        mock_scanner = DummyScanner()
        mock_scanner.scan = MagicMock(return_value=[])
        mock_scanner.pop_malformed_status_only_file_ids = MagicMock(return_value=[])
        mock_scanner.pop_managed_extract_file_ids = MagicMock(return_value=[])
        mock_scanner.set_scan_target_path_pair_ids = MagicMock()

        process = ScannerProcess(scanner=mock_scanner, interval_in_ms=0, verbose=False)
        self.addCleanup(process.close_queues)

        process.force_scan("movies")
        time.sleep(0.05)
        process.run_loop()

        self.assertEqual(
            [call({"movies"}), call(None)],
            mock_scanner.set_scan_target_path_pair_ids.mock_calls,
        )
        mock_scanner.scan.assert_called_once_with()

    def test_admitted_pair_and_full_scan_floors_survive_unread_results(self):
        class ConfiguredScanner(DummyScanner):
            def __init__(self):
                self.target = None

            def scanned_path_pair_ids(self):
                return {"pair-a", "pair-b"} if self.target is None else set(self.target)

            def set_scan_target_path_pair_ids(self, target):
                self.target = None if target is None else set(target)

        scanner = ConfiguredScanner()
        process = ScannerProcess(scanner=scanner, interval_in_ms=0, verbose=False)
        self.addCleanup(process.close_queues)

        process.force_scan("pair-a")
        process.run_loop()
        process.force_scan("pair-a")
        process.run_loop()
        process.force_scan("pair-a")
        process.run_loop()  # Its accepted result remains unread in the bounded result queue.
        self.assertTrue(process.has_pending_results())
        process.force_scan("pair-b")
        before_start = process.root_scan_authority_snapshot("pair-a")
        self.assertEqual(3, process.root_scan_authority_snapshot("pair-b")[1])
        self.assertEqual((before_start[0], 3, 0), process.root_scan_authority_snapshot("pair-b"))
        process.run_loop()

        session, generation, pair_floor = process.root_scan_authority_snapshot("pair-a")
        self.assertEqual(4, generation)
        self.assertEqual(3, pair_floor)
        self.assertEqual((session, 4, 4), process.root_scan_authority_snapshot("pair-b"))
        self.assertEqual((session, 3, 3), before_start)

        process.force_scan()
        self.assertEqual(4, process.root_scan_authority_snapshot("pair-a")[1])
        process.run_loop()
        self.assertEqual(5, process.root_scan_authority_snapshot("pair-a")[2])
        process.force_scan("pair-a")
        process.run_loop()
        self.assertEqual(6, process.root_scan_authority_snapshot("pair-a")[2])
        self.assertEqual(5, process.root_scan_authority_snapshot("pair-b")[2])

        process.force_scan("not-configured")
        process.run_loop()
        self.assertEqual(7, process.root_scan_authority_snapshot("pair-a")[1])
        self.assertEqual(7, process.root_scan_authority_snapshot("pair-a")[2])
        self.assertEqual(7, process.root_scan_authority_snapshot("pair-b")[2])

        restarted = ScannerProcess(scanner=ConfiguredScanner(), interval_in_ms=0, verbose=False)
        self.addCleanup(restarted.close_queues)
        self.assertNotEqual(session, restarted.session_token)
        self.assertEqual((restarted.session_token, 0, 0), restarted.root_scan_authority_snapshot("pair-a"))

    def test_failed_worker_start_keeps_admitted_pair_floor(self):
        class ConfiguredScanner(DummyScanner):
            def scanned_path_pair_ids(self):
                return {"pair-a"}

        class FailedStart:
            daemon = False

            def start(self):
                raise RuntimeError("start failed")

        process = ScannerProcess(
            scanner=ConfiguredScanner(), interval_in_ms=0, verbose=False,
            recycle_scan_worker=True,
        )
        self.addCleanup(process.close_queues)
        process.force_scan("pair-a")

        with patch("controller.scan.scanner_process._create_scanner_worker", return_value=FailedStart()):
            with self.assertRaisesRegex(RuntimeError, "start failed"):
                process._ScannerProcess__run_recycled_scan()

        self.assertEqual(1, process.root_scan_authority_snapshot("pair-a")[1])
        self.assertEqual(1, process.root_scan_authority_snapshot("pair-a")[2])

    def test_run_loop_coalesces_multiple_targeted_scan_requests(self):
        mock_scanner = DummyScanner()
        mock_scanner.scan = MagicMock(return_value=[])
        mock_scanner.pop_malformed_status_only_file_ids = MagicMock(return_value=[])
        mock_scanner.pop_managed_extract_file_ids = MagicMock(return_value=[])
        mock_scanner.set_scan_target_path_pair_ids = MagicMock()

        process = ScannerProcess(scanner=mock_scanner, interval_in_ms=0, verbose=False)
        self.addCleanup(process.close_queues)

        process.force_scan("movies")
        process.force_scan("tv")
        time.sleep(0.05)
        process.run_loop()

        self.assertEqual(
            [call({"movies", "tv"}), call(None)],
            mock_scanner.set_scan_target_path_pair_ids.mock_calls,
        )
        mock_scanner.scan.assert_called_once_with()

    def test_run_loop_prefers_full_scan_over_targeted_requests_when_full_is_queued_first(self):
        mock_scanner = DummyScanner()
        mock_scanner.scan = MagicMock(return_value=[])
        mock_scanner.pop_malformed_status_only_file_ids = MagicMock(return_value=[])
        mock_scanner.pop_managed_extract_file_ids = MagicMock(return_value=[])
        mock_scanner.set_scan_target_path_pair_ids = MagicMock()

        process = ScannerProcess(scanner=mock_scanner, interval_in_ms=0, verbose=False)
        self.addCleanup(process.close_queues)

        process.force_scan()
        process.force_scan("movies")
        time.sleep(0.05)
        process.run_loop()

        self.assertEqual(
            [call(None), call(None)],
            mock_scanner.set_scan_target_path_pair_ids.mock_calls,
        )
        mock_scanner.scan.assert_called_once_with()

    def test_run_loop_prefers_full_scan_over_targeted_requests_when_full_is_queued_last(self):
        mock_scanner = DummyScanner()
        mock_scanner.scan = MagicMock(return_value=[])
        mock_scanner.pop_malformed_status_only_file_ids = MagicMock(return_value=[])
        mock_scanner.pop_managed_extract_file_ids = MagicMock(return_value=[])
        mock_scanner.set_scan_target_path_pair_ids = MagicMock()

        process = ScannerProcess(scanner=mock_scanner, interval_in_ms=0, verbose=False)
        self.addCleanup(process.close_queues)

        process.force_scan("movies")
        process.force_scan()
        time.sleep(0.05)
        process.run_loop()

        self.assertEqual(
            [call(None), call(None)],
            mock_scanner.set_scan_target_path_pair_ids.mock_calls,
        )
        mock_scanner.scan.assert_called_once_with()

    def test_run_loop_clears_targeted_scan_state_after_recoverable_exception(self):
        mock_scanner = DummyScanner()
        mock_scanner.scan = MagicMock(side_effect=ScannerError("recoverable error", recoverable=True))
        mock_scanner.pop_malformed_status_only_file_ids = MagicMock(return_value=[])
        mock_scanner.pop_managed_extract_file_ids = MagicMock(return_value=[])
        mock_scanner.set_scan_target_path_pair_ids = MagicMock()

        process = ScannerProcess(scanner=mock_scanner, interval_in_ms=0, verbose=False)
        self.addCleanup(process.close_queues)

        process.force_scan("movies")
        time.sleep(0.05)
        process.run_loop()

        time.sleep(0.05)
        result = process.pop_latest_result()
        self.assertIsNotNone(result)
        self.assertTrue(result.failed)
        self.assertEqual("recoverable error", result.error_message)
        self.assertEqual({"movies"}, result.scanned_path_pair_ids)
        self.assertEqual({"movies"}, result.unknown_path_pair_ids)
        self.assertEqual({"movies"}, result.recoverable_failure_path_pair_ids)
        self.assertEqual(
            [call({"movies"}), call(None)],
            mock_scanner.set_scan_target_path_pair_ids.mock_calls,
        )
        mock_scanner.scan.assert_called_once_with()

    def test_spawned_targeted_recoverable_error_reports_selected_pair_scope(self):
        self._scan_run_patcher.stop()
        scanner = RecoverablePartialScanner()

        process = ScannerProcess(
            scanner=scanner,
            interval_in_ms=0,
            verbose=False,
            recycle_scan_worker=True,
        )
        self.addCleanup(process.close_queues)
        self.addCleanup(process.run_cleanup)

        process.force_scan("movies")
        time.sleep(0.05)
        process.run_loop()

        result = None
        # Allow bounded spawn startup under full-suite load, within the
        # existing ten-second test timeout.
        deadline = time.monotonic() + 5
        while result is None and time.monotonic() < deadline:
            process.run_loop()
            result = process.pop_latest_result()
            if result is None:
                time.sleep(0.01)

        self.assertIsNotNone(result)
        self.assertTrue(result.failed)
        self.assertEqual({"movies"}, result.scanned_path_pair_ids)
        self.assertEqual({"movies"}, result.unknown_path_pair_ids)
        self.assertEqual({"movies"}, result.recoverable_failure_path_pair_ids)

    def test_run_loop_clears_targeted_scan_state_after_nonrecoverable_exception(self):
        mock_scanner = DummyScanner()
        mock_scanner.scan = MagicMock(side_effect=ScannerError("fatal error", recoverable=False))
        mock_scanner.set_scan_target_path_pair_ids = MagicMock()

        process = ScannerProcess(scanner=mock_scanner, interval_in_ms=0, verbose=False)
        self.addCleanup(process.close_queues)

        process.force_scan("movies")
        time.sleep(0.05)
        with self.assertRaises(ScannerError):
            process.run_loop()

        self.assertEqual(
            [call({"movies"}), call(None)],
            mock_scanner.set_scan_target_path_pair_ids.mock_calls,
        )
        mock_scanner.scan.assert_called_once_with()

    def test_close_queues_releases_owned_queue_and_is_idempotent(self):
        process = ScannerProcess(scanner=DummyScanner(), interval_in_ms=100, verbose=False, recycle_scan_worker=True)

        process.close_queues()
        process.close_queues()

        self.assertIsNone(process._ScannerProcess__queue)
        self.assertIsNone(process._ScannerProcess__scan_target_queue)
        self.assertIsNone(process._ScannerProcess__wake_event)
        self.assertIsNone(process._mp_log_queue)
        self.assertIsNone(process._mp_log_level)

    def test_recoverable_error_warning_resets_after_success(self):
        mock_scanner = DummyScanner()
        mock_scanner.scan = MagicMock()
        mock_scanner.scan.side_effect = [
            ScannerError("recoverable error", recoverable=True),
            ScannerError("recoverable error", recoverable=True),
            [],
            ScannerError("recoverable error", recoverable=True),
        ]

        process = ScannerProcess(scanner=mock_scanner,
                                 interval_in_ms=0,
                                 verbose=False)
        process.logger = MagicMock()

        def _pop_result():
            result = None
            for _ in range(100):
                result = process.pop_latest_result()
                if result is not None:
                    return result
                time.sleep(0.01)
            return result

        process.run_loop()
        result = _pop_result()
        self.assertTrue(result.failed)
        self.assertEqual("recoverable error", result.error_message)
        self.assertEqual(1, process.logger.warning.call_count)

        process.run_loop()
        result = _pop_result()
        self.assertTrue(result.failed)
        self.assertEqual("recoverable error", result.error_message)
        self.assertEqual(1, process.logger.warning.call_count)

        process.run_loop()
        result = _pop_result()
        self.assertFalse(result.failed)
        self.assertEqual([], result.files)
        self.assertEqual(1, process.logger.warning.call_count)

        process.run_loop()
        result = _pop_result()
        self.assertTrue(result.failed)
        self.assertEqual("recoverable error", result.error_message)
        self.assertEqual(2, process.logger.warning.call_count)
        self.assertIn("recoverable error", process.logger.warning.call_args_list[0][0][0])
        self.assertIn("recoverable error", process.logger.warning.call_args_list[1][0][0])

    def test_scan_and_extract_breadcrumbs_share_correlated_versions(self):
        collector = BreadcrumbTraceCollector(lambda: True, max_entries=8)
        emitter = collector.create_emitter()

        mock_scanner = DummyScanner()
        mock_scanner.path_pair_id = "movies"
        mock_scanner.path_pair_name = "Movies"
        mock_scanner.scan = MagicMock(return_value=[])

        process = ScannerProcess(
            scanner=mock_scanner,
            interval_in_ms=0,
            verbose=False,
            breadcrumb_trace=emitter
        )
        process.run_init()
        process.run_loop()

        extract_process = ExtractProcess(
            out_dir_path="/out",
            local_path="/local",
            breadcrumb_trace=emitter
        )
        listener = ExtractProcess._ExtractProcess__ExtractListener(
            logger=MagicMock(),
            completed_queue=MagicMock(),
            trace_owner=extract_process
        )
        listener.extract_completed(
            name="movie.mkv",
            is_dir=False,
            file_id="movie-id",
            path_pair_id="movies"
        )

        deadline = time.monotonic() + 1
        snapshot = collector.snapshot()
        while len(snapshot["entries"]) < 4 and time.monotonic() < deadline:
            time.sleep(0.001)
            snapshot = collector.snapshot()
        self.assertEqual(4, len(snapshot["entries"]))
        scan_entries = [
            entry for entry in snapshot["entries"]
            if entry["message"] in {"scan_started", "scan_completed", "scan_result_published"}
        ]
        self.assertEqual(3, len(scan_entries))
        self.assertEqual(1, len({entry["corr_id"] for entry in scan_entries}))
        extract_entry = next(entry for entry in snapshot["entries"] if entry["message"] == "extract_completed")
        self.assertEqual("movies", extract_entry["corr_id"])
        self.assertEqual([1, 2, 3, 4], [entry["version"] for entry in snapshot["entries"]])
        self.assertEqual(["scan", "scan", "scan", "extract"], [entry["stage"] for entry in snapshot["entries"]])
        self.assertCountEqual(
            ["scan_started", "scan_completed", "scan_result_published", "extract_completed"],
            [entry["message"] for entry in snapshot["entries"]],
        )

    def test_sends_fatal_exception_on_nonrecoverable_error(self):
        mock_scanner = DummyScanner()
        mock_scanner.scan = MagicMock()
        mock_scanner.scan.side_effect = ScannerError("non-recoverable error", recoverable=False)

        process = ScannerProcess(scanner=mock_scanner,
                                 interval_in_ms=100)
        process.run_init()
        with self.assertRaises(ScannerError) as ctx:
            process.run_loop()
        self.assertEqual("non-recoverable error", str(ctx.exception))
