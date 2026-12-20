"""Direct checks for measured work locks, independent of the model update."""

from functools import partial
import json
import os
import tempfile
from threading import Event, Lock as ThreadLock, RLock, Thread
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock

from common.breadcrumb_trace import BreadcrumbTraceCollector
from common.performance_diagnostics import DURATION_MODEL_UPDATE_LOCK_HOLD, DURATION_MODEL_UPDATE_LOCK_WAIT
from controller.measured_lock import MeasuredLock
from controller.poll_trace import PollTrace
from controller.update_timing import _ModelFinalizationBreadcrumbSpan


def _reporter(trace):
    return SimpleNamespace(
        _Controller__context=SimpleNamespace(breadcrumb_trace=trace),
        _poll_trace=PollTrace("lftp-poll:0123456789abcdef"),
        events=SimpleNamespace(record=partial(trace.record, "controller")),
        logger=MagicMock(),
    )


def _exercise(controller, operation=lambda: None):
    with MeasuredLock(
        controller.lock,
        getattr(controller._Controller__context, "performance_diagnostics", None),
        partial(_ModelFinalizationBreadcrumbSpan, controller),
        work=True, correlation_at_release=lambda: getattr(getattr(controller, "_poll_trace", None), "correlation", None),
    ):
        operation()


class TestMeasuredWorkLock(unittest.TestCase):
    def test_breadcrumbs_pair_after_correlation_rotation(self):
        trace = BreadcrumbTraceCollector(lambda: True)
        controller = _reporter(trace)
        controller.lock = RLock()

        def update_once(**kwargs):
            controller._poll_trace = PollTrace("lftp-poll:fedcba9876543210")
            return True

        _exercise(controller, update_once)

        events = trace.query_events(
            category="model.finalization", stage="model_finalization", limit=16,
        )["events"]
        sequence = [
            (event["details"]["stage"], event["details"]["phase"])
            for event in events
        ]
        self.assertLess(
            sequence.index(("update_lock_hold", "complete")),
            sequence.index(("update_lock_release", "entry")),
        )
        grouped = {}
        for event in events:
            details = event["details"]
            grouped.setdefault(details["stage"], []).append(event)
        for stage in ("update_lock_wait", "update_lock_hold", "update_lock_release"):
            self.assertEqual(["entry", "complete"], [
                event["details"]["phase"] for event in grouped[stage]
            ])
            self.assertEqual(1, len({event["corr_id"] for event in grouped[stage]}))
        self.assertEqual(
            "lftp-poll:0123456789abcdef",
            grouped["update_lock_hold"][0]["corr_id"],
        )
        self.assertEqual(
            "lftp-poll:fedcba9876543210",
            grouped["update_lock_release"][0]["corr_id"],
        )

    def test_deferred_breadcrumbs_do_not_block_lock_contenders(self):
        for blocked_stage, blocked_phase in (
                ("update_lock_wait", "complete"),
                ("update_lock_hold", "entry"),
                ("update_lock_hold", "complete"),
                ("update_lock_release", "entry")):
            with self.subTest(stage=blocked_stage, phase=blocked_phase):
                trace = BreadcrumbTraceCollector(lambda: True)
                controller = _reporter(trace)
                work_lock = ThreadLock()
                controller.lock = work_lock
                callback_blocked = Event()
                resume_callback = Event()
                original_recorder = controller.events.record

                def blocking_recorder(**kwargs):
                    details = kwargs["details"]
                    if (details.get("stage"), details.get("phase")) == (
                            blocked_stage, blocked_phase):
                        callback_blocked.set()
                        self.assertTrue(resume_callback.wait(2))
                    original_recorder(**kwargs)

                controller.events.record = blocking_recorder
                worker = Thread(target=_exercise, args=(controller,))
                worker.start()
                self.assertTrue(callback_blocked.wait(2))
                contender_acquired = work_lock.acquire(timeout=0.5)
                if contender_acquired:
                    work_lock.release()
                resume_callback.set()
                worker.join(2)
                self.assertFalse(worker.is_alive())
                self.assertTrue(contender_acquired)

    def test_release_uses_safe_fallback_for_invalid_rotated_correlation(self):
        trace = BreadcrumbTraceCollector(lambda: True)
        controller = _reporter(trace)
        controller.lock = RLock()
        _exercise(controller, lambda: setattr(controller, "_poll_trace", PollTrace("invalid-token")))
        events = trace.query_events(
            category="model.finalization", stage="model_finalization", limit=16,
        )["events"]
        release = [event for event in events if event["details"]["stage"] == "update_lock_release"]
        wait = [event for event in events if event["details"]["stage"] == "update_lock_wait"]
        self.assertTrue(release)
        self.assertTrue(wait)
        self.assertEqual({"model-update:aggregate"}, {event["corr_id"] for event in release})
        self.assertEqual({"lftp-poll:0123456789abcdef"}, {event["corr_id"] for event in wait})

    def test_breadcrumb_pairs_fit_saturated_bounded_collector(self):
        budget = 4096
        trace = BreadcrumbTraceCollector(lambda: True, memory_budget_bytes=budget)
        fill_index = 0
        while trace.retained_bytes < budget - 700:
            trace.record(
                "test", "budget_fill_{}".format(fill_index), {"payload": "x" * 200},
                category="test.budget_fill",
            )
            fill_index += 1
        self.assertLessEqual(trace.retained_bytes, budget)
        controller = _reporter(trace)
        controller.lock = RLock()

        _exercise(controller)

        events = trace.query_events(
            category="model.finalization", stage="model_finalization", limit=8,
        )["events"]
        lock_events = [event for event in events if event["details"]["stage"].startswith("update_lock_")]
        self.assertTrue(lock_events)
        self.assertLessEqual(len(lock_events), 6)
        for event in lock_events:
            self.assertIsInstance(event["details"]["boundary_monotonic_ns"], int)
        snapshot = trace.snapshot()
        self.assertLessEqual(snapshot["retained_bytes"], budget)
        self.assertGreater(snapshot["accounting"]["evicted_count"], 0)

    def test_boundary_stamp_survives_durable_writer_reader(self):
        if os.name == "nt":
            self.skipTest("Windows durable file acknowledgement is buffered/unverified")
        with tempfile.TemporaryDirectory() as path:
            trace = BreadcrumbTraceCollector(
                lambda: True,
                max_entries=1,
                durable_enabled=True,
                durable_path=path,
            )
            controller = _reporter(trace)
            controller.lock = RLock()
            try:
                _exercise(controller)
                self.assertTrue(trace.flush_durable(2.0))
                with open(os.path.join(path, "breadcrumbs.jsonl"), encoding="utf-8") as handle:
                    records = [json.loads(line) for line in handle if line.strip()]
                hold_terminal = [
                    record for record in records
                    if record.get("details", {}).get("stage") == "update_lock_hold"
                    and record.get("details", {}).get("phase") == "complete"
                ]
                self.assertEqual(1, len(hold_terminal))
                boundary_ns = hold_terminal[0]["details"]["boundary_monotonic_ns"]
                self.assertIs(type(boundary_ns), int)
                self.assertGreater(boundary_ns, 0)
            finally:
                trace.close()

    def test_release_survives_baseexception_breadcrumb_gate(self):
        class BreadcrumbFailure(BaseException):
            pass

        class RaisingFinalizationGate:
            def is_effectively_enabled(self, category, level):
                if category == "model.finalization":
                    raise BreadcrumbFailure("gate failure")
                return False

        class Lock:
            def __init__(self):
                self.events = []

            def acquire(self):
                self.events.append("acquire")

            def release(self):
                self.events.append("release")

        lock = Lock()
        controller = SimpleNamespace(
            _Controller__context=SimpleNamespace(
                breadcrumb_trace=RaisingFinalizationGate(),
            ),
            lock=lock,
            logger=MagicMock(),
        )

        _exercise(controller)

        self.assertEqual(["acquire", "release"], lock.events)

    def test_acquire_work_and_release_failures_preserve_errors(self):
        class OperationFailure(BaseException):
            pass

        class TrackingLock:
            def __init__(self, *, acquire_error=None, release_error=None):
                self.acquire_error = acquire_error
                self.release_error = release_error
                self.acquire_count = 0
                self.release_count = 0
                self.held = False

            def acquire(self):
                self.acquire_count += 1
                if self.acquire_error is not None:
                    raise self.acquire_error
                self.held = True

            def release(self):
                self.release_count += 1
                if self.release_error is not None:
                    raise self.release_error
                self.held = False

        def reporter_with_lock(lock, trace):
            controller = _reporter(trace)
            controller.lock = lock
            original_recorder = controller.events.record

            def assert_unlocked_recorder(**kwargs):
                self.assertFalse(lock.held)
                original_recorder(**kwargs)

            controller.events.record = assert_unlocked_recorder
            return controller

        acquire_error = OperationFailure("acquire")
        acquire_trace = BreadcrumbTraceCollector(lambda: True)
        acquire_lock = TrackingLock(acquire_error=acquire_error)
        acquire_controller = reporter_with_lock(acquire_lock, acquire_trace)
        with self.assertRaises(OperationFailure) as raised:
            _exercise(acquire_controller)
        self.assertIs(acquire_error, raised.exception)
        self.assertEqual(1, acquire_lock.acquire_count)
        self.assertEqual(0, acquire_lock.release_count)
        acquire_events = acquire_trace.query_events(
            category="model.finalization", stage="model_finalization", limit=8,
        )["events"]
        self.assertEqual(
            ["entry", "error"],
            [event["details"]["phase"] for event in acquire_events
             if event["details"]["stage"] == "update_lock_wait"],
        )

        work_error = OperationFailure("work")
        work_trace = BreadcrumbTraceCollector(lambda: True)
        work_lock = TrackingLock()
        work_controller = reporter_with_lock(work_lock, work_trace)

        def fail_work(*, child_trace=None):
            raise work_error

        with self.assertRaises(OperationFailure) as raised:
            _exercise(work_controller, fail_work)
        self.assertIs(work_error, raised.exception)
        self.assertEqual(1, work_lock.release_count)
        self.assertFalse(work_lock.held)
        work_events = work_trace.query_events(
            category="model.finalization", stage="model_finalization", limit=12,
        )["events"]
        phases = {
            event["details"]["stage"]: event["details"]["phase"]
            for event in work_events
        }
        self.assertEqual("error", phases["update_lock_hold"])
        self.assertEqual("complete", phases["update_lock_release"])

        release_error = OperationFailure("release")
        release_trace = BreadcrumbTraceCollector(lambda: True)
        release_lock = TrackingLock(release_error=release_error)
        release_controller = reporter_with_lock(release_lock, release_trace)
        with self.assertRaises(OperationFailure) as raised:
            _exercise(release_controller)
        self.assertIs(release_error, raised.exception)
        self.assertEqual(1, release_lock.release_count)
        self.assertTrue(release_lock.held)
        release_events = release_trace.query_events(
            category="model.finalization", stage="model_finalization", limit=8,
        )["events"]
        self.assertEqual(
            [("update_lock_wait", "entry")],
            [(event["details"]["stage"], event["details"]["phase"])
             for event in release_events],
        )

    def test_disabled_trace_keeps_update_and_records_nothing(self):
        trace = BreadcrumbTraceCollector(lambda: False)
        controller = _reporter(trace)
        lock = RLock()
        controller.lock = lock

        _exercise(controller)

        self.assertTrue(lock.acquire(blocking=False))
        lock.release()
        self.assertEqual(0, trace.snapshot()["entry_count"])

    def test_release_survives_baseexception_wait_finish_or_hold_begin(self):
        class DiagnosticFailure(BaseException):
            pass

        class Diagnostics:
            def __init__(self, failing_metric):
                self.failing_metric = failing_metric

            def begin_duration(self, metric):
                if self.failing_metric == DURATION_MODEL_UPDATE_LOCK_HOLD and metric == self.failing_metric:
                    raise DiagnosticFailure("begin failure")
                return metric

            def finish_duration(self, metric, token):
                if self.failing_metric == DURATION_MODEL_UPDATE_LOCK_WAIT and metric == self.failing_metric:
                    raise DiagnosticFailure("finish failure")

        for failing_metric in (DURATION_MODEL_UPDATE_LOCK_WAIT, DURATION_MODEL_UPDATE_LOCK_HOLD):
            lock = RLock()
            controller = SimpleNamespace(
                _Controller__context=SimpleNamespace(
                    breadcrumb_trace=BreadcrumbTraceCollector(lambda: False),
                    performance_diagnostics=Diagnostics(failing_metric),
                ),
                lock=lock,
                logger=MagicMock(),
            )

            with self.assertRaises(DiagnosticFailure):
                _exercise(controller)
            self.assertTrue(lock.acquire(blocking=False))
            lock.release()
