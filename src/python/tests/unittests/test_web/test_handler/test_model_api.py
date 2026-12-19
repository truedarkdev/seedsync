import json
import logging
import os
import tempfile
import unittest
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from wsgiref.util import setup_testing_defaults
from threading import RLock, Timer
from types import SimpleNamespace
from urllib.parse import quote
from unittest.mock import MagicMock, patch

from webtest import TestApp

from common import BreadcrumbTraceCollector, Config, Status
from common.completion_trace import CompletionTrace
from common.breadcrumb_trace import MODEL_TRACE_PROCESS_SCOPE, opaque_trace_correlation
from common.performance_diagnostics import PerformanceDiagnosticsCollector
from controller import Controller
from controller.controller import MODEL_LEGACY_SCOPE_ID, ModelPageBusyError
from controller.model_builder import ModelBuilder
from controller.model_summary import ModelSummary
from model.file_record import render_model_file_record
from controller.scan import LocalScanner, MultiPathLocalScanner
from lftp import LftpJobStatus
from model import ActiveProgressOverlay, Model, ModelError, ModelFile
from system import SystemFile, SystemScanner
from web.handler.model_api import ModelApiHandler, ScopedModelListener, SummaryModelListener
from web.auth_store import ApiKeyStore
from web.web_app import StreamShutdown, WebApp
import bottle


class TestModelApi(unittest.TestCase):
    def setUp(self):
        self.controller = Controller.__new__(Controller)
        from controller.native_child_placement import NativeChildRecovery
        self.controller._Controller__native_children = NativeChildRecovery(lambda: None)
        Controller._Controller__bind_model_reads(self.controller)
        self.controller.logger = logging.getLogger("test-model-api")
        self.model = Model()
        self.controller._Controller__model = self.model
        self.controller._Controller__model_lock = RLock()
        self.controller.scan_authority.local = set()
        self.controller.scan_authority.remote = set()

        config = Config()
        config.general.disable_browser_auth = True
        context = SimpleNamespace(
            logger=logging.getLogger("test-model-api-web"),
            args=SimpleNamespace(html_path=None), config=config, status=Status(),
        )
        self.controller._Controller__context = context
        self.app = WebApp(context, self.controller)
        ModelApiHandler(self.controller).add_routes(self.app)
        self.client = TestApp(self.app)

    def test_one_projection_serves_initial_stream_change_reconnect_and_summary(self):
        def sample(state):
            file = self._file("item", "pair-a")
            file.local_size = 100
            file.local_present = True
            file.state = state
            file.transferred_size = 100
            file.download_progress = 100
            return file

        def stream():
            environ = {}
            setup_testing_defaults(environ)
            bottle.request.bind(environ)
            bottle.response.bind()
            return ModelApiHandler(self.controller)._ModelApiHandler__handle_stream("pair-a")

        def read(iterator, expected):
            event = json.loads(next(iterator).split("data: ", 1)[1])
            page = self.client.get("/server/model/v1/pairs/pair-a/roots").json
            summary = self.client.get("/server/model/v1/summary").json
            self.assertEqual(page["model_version"], event["model_version"])
            self.assertEqual(page["model_version"], summary["model_version"])
            view = event["records"][0]["view"]
            self.assertEqual(page["records"][0]["view"], view)
            self.assertEqual(expected, view["visible_status"])
            self.assertEqual({expected: 1}, summary["path_pairs"][0]["visible_state_counts"])
            return view

        self.model.add_file(sample(ModelFile.State.QUEUED))
        initial = stream()
        try:
            read(initial, "queued")
            self.model.update_file(sample(ModelFile.State.DOWNLOADING))
            read(initial, "downloading")
            moving = sample(ModelFile.State.DOWNLOADED)
            moving.complete_local_coverage = True
            moving.final_move_pending = True
            moving.remote_has_transferable_content = moving.remote_present = True
            moving.remote_size = 100
            self.model.update_file(moving)
            view = read(initial, "moving")
            self.assertEqual((100, 100, []), (view["percent"], view["transferred"], view["actions"]))
            self.assertFalse(moving.final_move_succeeded)
        finally:
            initial.close()
        resumed = stream()
        try:
            self.assertEqual(view, read(resumed, "moving"))
        finally:
            resumed.close()

    def test_scoped_startup_queue_page_and_delta_use_committed_state(self):
        pending = ModelFile("work", True)
        pending.path_pair_id = "pair-a"
        pending.local_present = True
        pending.local_size = 0
        self.model = Model([pending.file_id])
        self.controller._Controller__model = self.model
        self.model.add_file(pending)

        page = self.client.get("/server/model/v1/pairs/pair-a/roots").json
        delta = self.controller.get_model_root_updates("pair-a", [pending.file_id])
        self.assertEqual("queued", page["records"][0]["state"])
        self.assertEqual("queued", delta["records"][0]["state"])
        self.assertEqual("queued", delta["records"][0]["view"]["visible_status"])
        self.assertEqual(page["records"][0]["view"], delta["records"][0]["view"])
        self.assertFalse(page["records"][0]["is_stoppable"])
        self.assertEqual(ModelFile.State.DEFAULT, self.model.get_file(pending.file_id).state)

        self.model.retire_startup_folder_queue(pending.file_id)
        refreshed = self.client.get("/server/model/v1/pairs/pair-a/roots").json
        self.assertEqual("default", refreshed["records"][0]["state"])
        self.assertGreater(refreshed["model_version"], page["model_version"])

    def test_scoped_roots_omit_only_empty_unowned_staging_retirement_claim(self):
        pair_id = "pair-a"

        def claim(token):
            return ".seedsync-retire-" + token * 48

        orphan, remote_match, final_match, nonempty, active, stopped = (
            claim(token) for token in "abcdef"
        )
        ordinary = "ordinary-empty"
        with tempfile.TemporaryDirectory() as directory:
            final = Path(directory, "final")
            stage = final / "incomplete"
            remote = Path(directory, "remote")
            (remote / remote_match).mkdir(parents=True)
            (remote / remote_match / "payload.bin").write_bytes(b"r")
            for name in (orphan, remote_match, final_match, nonempty, active, stopped, ordinary):
                (stage / name / "empty-child").mkdir(parents=True)
            (final / final_match).mkdir()
            (stage / nonempty / "zero-byte.bin").touch()

            local = LocalScanner(str(final), True, staging_path=str(stage), path_pair_id=pair_id)
            scanned = MultiPathLocalScanner([local]).scan()
            self.assertEqual({pair_id}, {file.path_pair_id for file in scanned})
            staging_roots = {file.name: file for file in scanned}
            self.assertTrue(staging_roots[orphan].is_staging)
            self.assertEqual(["empty-child"], [child.name for child in staging_roots[orphan].iter_children()])
            self.assertFalse(staging_roots[final_match].is_staging)
            remote_root = SystemScanner(str(remote)).scan_single(remote_match)
            remote_root.path_pair_id = pair_id
            builder = ModelBuilder()
            builder.set_local_files(scanned)
            builder.set_remote_files([remote_root])
            running = LftpJobStatus(1, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, active, "")
            running.path_pair_id = pair_id
            builder.set_lftp_statuses([running])
            builder.set_stopped_files({ModelFile.build_file_id(stopped, pair_id)})

            self.controller.scan_authority.local = {pair_id}
            self.controller.scan_authority.remote = {pair_id}
            self.controller._Controller__model = builder.build_model()
            page = self.client.get(f"/server/model/v1/pairs/{pair_id}/roots").json
            self.assertEqual(pair_id, page["path_pair_id"])
            listing = {record["name"]: record for record in page["records"]}
            self.assertTrue(listing[remote_match]["remote_present"])
            self.assertTrue(listing[stopped]["explicitly_stopped"])
            self.assertTrue({final_match, nonempty, active, ordinary} <= listing.keys())
            self.assertNotIn(orphan, listing)
            self.assertEqual([], list((stage / orphan / "empty-child").iterdir()))

    def test_model_sse_keepalive_matches_global_stream_closure_cadence(self):
        self.assertEqual(5.0, ModelApiHandler._KEEPALIVE_INTERVAL_SECONDS)

    def test_web_app_stop_wakes_both_idle_model_stream_routes_and_detaches_listeners(self):
        self.model.add_file(self._file("one", "pair-a"))
        routes = (
            ("/server/model/v1/pairs/pair-a/stream", b"event: model-page"),
            ("/server/model/v1/summary/stream", b"event: model-summary"),
        )

        def consume(path, event):
            environ = {}
            setup_testing_defaults(environ)
            environ["PATH_INFO"] = path
            start_response = MagicMock()
            response = self.app(environ, start_response)
            stream = iter(response)
            try:
                self.assertIn(event, next(stream))
                self.assertTrue(start_response.call_args.args[0].startswith("200 "))
                self.assertIsNone(next(stream, None))
            finally:
                response.close()

        def mark_wait(entered, wait):
            def observed_wait(listener, timeout):
                entered.set()
                return wait(listener, timeout)
            return observed_wait

        scoped_wait, summary_wait = threading.Event(), threading.Event()
        with patch.object(ScopedModelListener, "wait_for_event",
                          mark_wait(scoped_wait, ScopedModelListener.wait_for_event)), \
             patch.object(SummaryModelListener, "wait_for_event",
                          mark_wait(summary_wait, SummaryModelListener.wait_for_event)), \
             ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(consume, path, event) for path, event in routes]
            try:
                self.assertTrue(scoped_wait.wait(1))
                self.assertTrue(summary_wait.wait(1))
                self.assertEqual(2, len(self.model._Model__listeners))
            finally:
                self.app.stop()
            for finished in futures:
                finished.result(timeout=1)

        self.assertEqual([], self.model._Model__listeners)
        for path, _ in routes:
            self.client.get(path, status=503)
        self.assertEqual([], self.model._Model__listeners)

    def test_stop_racing_with_model_consumer_clear_cannot_leave_it_waiting(self):
        self.model.add_file(self._file("one", "pair-a"))
        for listener_type, route in (
            (ScopedModelListener, "/server/model/v1/pairs/pair-a/stream"),
            (SummaryModelListener, "/server/model/v1/summary/stream"),
        ):
            with self.subTest(listener=listener_type.__name__):
                app = WebApp(self.controller._Controller__context, self.controller)
                ModelApiHandler(self.controller).add_routes(app)
                environ = {}
                setup_testing_defaults(environ)
                environ["PATH_INFO"] = route
                response = app(environ, MagicMock())
                stream = iter(response)

                def stop_then_clear(listener):
                    app.stop()
                    self.assertTrue(listener.wake_event.is_set())
                    listener.wake_event.clear()
                    return None

                try:
                    next(stream)
                    with patch.object(listener_type, "take_next_event", stop_then_clear), \
                         patch.object(listener_type, "wait_for_event") as wait:
                        self.assertIsNone(next(stream, None))
                    wait.assert_not_called()
                finally:
                    response.close()
                self.assertEqual([], self.model._Model__listeners)

    def test_summary_fails_fast_while_model_publication_holds_lock(self):
        """A read request must not consume the admission client's whole budget."""
        entered = threading.Event()
        release = threading.Event()

        def hold_model_publication():
            with self.controller._Controller__model_lock:
                entered.set()
                release.wait(2)

        worker = threading.Thread(target=hold_model_publication)
        worker.start()
        self.assertTrue(entered.wait(1))
        try:
            started = time.monotonic()
            response = self.client.get("/server/model/v1/summary", status=503)
            self.assertLess(time.monotonic() - started, 0.5)
            self.assertEqual("model_summary_busy", response.json["error"])
        finally:
            release.set()
            worker.join(2)

    def test_roots_busy_then_release_preserves_pagination_and_invalid_cursor(self):
        for name in ("Alpha", "beta"):
            self.model.add_file(self._file(name, "pair-a"))
        entered = threading.Event()
        release = threading.Event()

        def hold_model_publication():
            with self.controller._Controller__model_lock:
                entered.set()
                release.wait(2)

        worker = threading.Thread(target=hold_model_publication)
        worker.start()
        self.assertTrue(entered.wait(1))
        try:
            response = self.client.get("/server/model/v1/pairs/pair-a/roots?limit=1", status=503)
            self.assertEqual({"error": "model_roots_busy"}, response.json)
        finally:
            release.set()
            worker.join(2)
        self.assertFalse(worker.is_alive())
        first = self.client.get("/server/model/v1/pairs/pair-a/roots?limit=1").json
        self.assertEqual(["Alpha"], [record["name"] for record in first["records"]])
        second = self.client.get(
            "/server/model/v1/pairs/pair-a/roots?limit=1&cursor={}".format(first["next_cursor"])
        ).json
        self.assertEqual(["beta"], [record["name"] for record in second["records"]])
        invalid = self.client.get("/server/model/v1/pairs/pair-a/roots?cursor=malformed", expect_errors=True)
        self.assertEqual(400, invalid.status_int)

    def test_summary_releases_model_lock_before_serialization(self):
        """JSON work must not extend the model publication critical section."""
        handler = ModelApiHandler(self.controller)
        self.controller.get_model_summary = MagicMock(return_value={"model_version": 1})
        acquired = []

        def serialize_after_release(*_args, **_kwargs):
            def acquire_from_other_thread():
                lock = self.controller._Controller__model_lock
                result = lock.acquire(timeout=0.1)
                acquired.append(result)
                if result:
                    lock.release()

            worker = threading.Thread(target=acquire_from_other_thread)
            worker.start()
            worker.join(1)
            self.assertFalse(worker.is_alive())
            return bottle.HTTPResponse(body="{}", status=200)

        with patch.object(handler, "_ModelApiHandler__json_response", side_effect=serialize_after_release):
            handler._ModelApiHandler__handle_summary()

        self.assertEqual([True], acquired)

    def test_summary_lock_timeout_records_one_fixed_breadcrumb(self):
        trace = BreadcrumbTraceCollector(
            lambda: True,
            max_entries=8,
            policy={"default": "off", "rules": {"model_api": "warning"}},
        )
        handler = ModelApiHandler(self.controller, breadcrumb_trace=trace)
        with (
            patch.object(self.controller, "_Controller__model_lock") as model_lock,
            patch("controller.model_query.ModelSummary.capture") as capture,
        ):
            model_lock.acquire.return_value = False
            response = handler._ModelApiHandler__handle_summary()

        self.assertEqual(503, response.status_code)
        self.assertEqual({"error": "model_summary_busy"}, json.loads(response.body))
        entries = trace.snapshot(category="model_api")["entries"]
        self.assertEqual(1, len(entries))
        entry = entries[0]
        self.assertEqual("model_api", entry["source"])
        self.assertEqual("model_api", entry["category"])
        self.assertEqual("warning", entry["level"])
        self.assertEqual("model_lock_timeout", entry["message"])
        self.assertEqual("model_summary", entry["stage"])
        self.assertEqual("diagnostic", entry["event_type"])
        self.assertEqual("aggregate", entry["trace_scope"])
        self.assertEqual({
            "operation": "summary_request",
            "outcome": "lock_acquire_timeout",
            "timestamp_basis": "breadcrumb_recorded_at",
            "wait_ms": 250,
        }, entry["details"])
        self.assertNotIn("/", str(entry))
        self.assertNotIn("secret", str(entry))
        capture.assert_not_called()
        model_lock.release.assert_not_called()

    def test_model_page_snapshot_is_default_off_and_keeps_public_page_unchanged(self):
        trace = BreadcrumbTraceCollector(lambda: True, policy={"default": "info"})
        self.controller._Controller__context.breadcrumb_trace = trace
        file = self._file("sample", "pair-a")
        self.model.add_file(file)

        with patch("controller.controller.time.monotonic_ns", side_effect=AssertionError("disabled trace clock")):
            page = self.controller.get_model_page("pair-a", 50)

        self.assertEqual([file.file_id], [record["file_id"] for record in page["records"]])
        self.assertIn("_global_model_version", page)
        self.assertEqual([], trace.snapshot(category="model_page_snapshot")["entries"])

    def test_model_page_snapshot_records_an_actual_model_lock_wait(self):
        trace = BreadcrumbTraceCollector(
            lambda: True,
            policy={"default": "off", "rules": {"model_page_snapshot": "debug"}},
        )
        self.controller._Controller__context.breadcrumb_trace = trace
        file = self._file("sample", "pair-a")
        self.model.add_file(file)

        real_lock = self.controller._Controller__model_lock
        reader_attempted = threading.Event()
        acquire_count_lock = threading.Lock()
        acquire_count = [0]
        release = threading.Event()

        class LockProbe:
            def acquire(self, *args, **kwargs):
                with acquire_count_lock:
                    acquire_count[0] += 1
                    if acquire_count[0] >= 2:
                        reader_attempted.set()
                return real_lock.acquire(*args, **kwargs)

            def release(self):
                return real_lock.release()

            def __enter__(self):
                self.acquire()
                return self

            def __exit__(self, *_args):
                self.release()

        self.controller._Controller__model_lock = LockProbe()
        holder_entered = threading.Event()
        holder_done = threading.Event()

        def hold_model_lock():
            with self.controller._Controller__model_lock:
                holder_entered.set()
                release.wait(2)
            holder_done.set()

        result = []
        reader_done = threading.Event()

        def read_page():
            result.append(self.controller.get_model_page("pair-a", 50))
            reader_done.set()

        holder = threading.Thread(target=hold_model_lock)
        reader = threading.Thread(target=read_page)
        holder.start()
        self.assertTrue(holder_entered.wait(1))
        reader.start()
        self.assertTrue(reader_attempted.wait(1))
        self.assertFalse(reader_done.is_set())
        release.set()
        self.assertTrue(reader_done.wait(1))
        self.assertTrue(holder_done.wait(1))
        reader.join(1)
        holder.join(1)

        self.assertEqual([file.file_id], [record["file_id"] for record in result[0]["records"]])
        entries = trace.snapshot(category="model_page_snapshot")["entries"]
        self.assertEqual(1, len(entries))
        entry = entries[0]
        self.assertEqual("model_page_snapshot", entry["message"])
        self.assertEqual("success", entry["details"]["outcome"])
        self.assertIsInstance(entry["details"]["scope_version"], int)
        self.assertIsInstance(entry["details"]["global_version"], int)
        self.assertIsInstance(entry["details"]["lock_wait_ms"], int)
        self.assertIsInstance(entry["details"]["lock_hold_ms"], int)
        self.assertIsInstance(entry["details"]["snapshot_elapsed_ms"], int)
        self.assertNotIn("pair-a", str(entry))

    def test_model_page_snapshot_failure_records_finally_without_swallowing_error(self):
        trace = BreadcrumbTraceCollector(
            lambda: True,
            policy={"default": "off", "rules": {"model_page_snapshot": "debug"}},
        )
        self.controller._Controller__context.breadcrumb_trace = trace
        failure = ModelError("page generation failed")
        with patch(
            "controller.model_query.capture_model_page", side_effect=failure,
        ):
            with self.assertRaisesRegex(ModelError, "page generation failed"):
                self.controller.get_model_page("pair-a", 50)

        entries = trace.snapshot(category="model_page_snapshot")["entries"]
        self.assertEqual(1, len(entries))
        self.assertEqual("error", entries[0]["details"]["outcome"])
        self.assertEqual("model_error", entries[0]["details"]["error_class"])

        trace.record = MagicMock(side_effect=RuntimeError("diagnostic failure"))
        with patch(
            "controller.model_query.capture_model_page", side_effect=failure,
        ):
            with self.assertRaisesRegex(ModelError, "page generation failed"):
                self.controller.get_model_page("pair-a", 50)
        trace.record.assert_called_once()

    def test_model_page_snapshot_lock_acquire_exception_is_not_reported_as_success(self):
        trace = BreadcrumbTraceCollector(
            lambda: True,
            policy={"default": "off", "rules": {"model_page_snapshot": "debug"}},
        )
        self.controller._Controller__context.breadcrumb_trace = trace

        class BrokenLock:
            def acquire(self):
                raise RuntimeError("private lock detail")

            def release(self):
                raise AssertionError("an unacquired lock must not be released")

        self.controller._Controller__model_lock = BrokenLock()
        with self.assertRaisesRegex(RuntimeError, "private lock detail"):
            self.controller.get_model_page("pair-a", 50)

        entries = trace.snapshot(category="model_page_snapshot")["entries"]
        self.assertEqual(1, len(entries))
        self.assertEqual("error", entries[0]["details"]["outcome"])
        self.assertEqual("runtime_error", entries[0]["details"]["error_class"])

    def test_model_page_snapshot_traces_once_after_release(self):
        trace = BreadcrumbTraceCollector(
            lambda: True, policy={"default": "off", "rules": {"model_page_snapshot": "debug"}},
        )
        self.controller._Controller__context.breadcrumb_trace = trace
        lock = self.controller._Controller__model_lock = MagicMock()
        lock.acquire.return_value = True
        emitted_after_releases = []

        def fail_emission(*_args, **_kwargs):
            emitted_after_releases.append(lock.release.call_count)
            raise RuntimeError("trace sink failed")

        trace.record = MagicMock(side_effect=fail_emission)
        with patch("controller.controller.time.monotonic_ns", side_effect=[10_000_000, 13_000_000, 19_000_000]):
            page = self.controller.get_model_page("pair-a", 50, lock_timeout=0.25)
        self.assertEqual([], page["records"])
        lock.acquire.assert_called_once_with(timeout=0.25)
        lock.release.assert_called_once_with()
        self.assertEqual([1], emitted_after_releases)
        self.assertEqual({
            "scope_version": 0, "global_version": 0, "lock_wait_ms": 3,
            "lock_hold_ms": 6, "snapshot_elapsed_ms": 6, "outcome": "success",
        }, trace.record.call_args.args[2])

    def test_model_page_snapshot_retains_the_acquire_adapter_contract(self):
        for traced in (False, True):
            for timeout in (None, 0.25):
                with self.subTest(traced=traced, timeout=timeout):
                    rules = {"model_page_snapshot": "debug"} if traced else {}
                    trace = BreadcrumbTraceCollector(lambda: True, policy={"default": "off", "rules": rules})
                    self.controller._Controller__context.breadcrumb_trace = trace
                    lock = self.controller._Controller__model_lock = MagicMock()
                    lock.acquire.return_value = False
                    expected = RuntimeError if traced and timeout is None else ModelPageBusyError
                    with self.assertRaises(expected):
                        self.controller.get_model_page("pair-a", 50, lock_timeout=timeout)
                    if timeout is None:
                        lock.acquire.assert_called_once_with()
                    else:
                        lock.acquire.assert_called_once_with(timeout=timeout)
                    lock.release.assert_not_called()
                    entries = trace.snapshot(category="model_page_snapshot")["entries"]
                    self.assertEqual(int(traced), len(entries))
                    if traced:
                        self.assertEqual({
                            "scope_version": None, "global_version": None, "lock_wait_ms": None,
                            "lock_hold_ms": None, "snapshot_elapsed_ms": None,
                            "outcome": "error", "error_class": "unknown",
                        }, entries[0]["details"])

    def test_model_page_snapshot_preserves_the_primary_error_with_one_release(self):
        for traced in (False, True):
            with self.subTest(traced=traced):
                rules = {"model_page_snapshot": "debug"} if traced else {}
                trace = BreadcrumbTraceCollector(lambda: True, policy={"default": "off", "rules": rules})
                self.controller._Controller__context.breadcrumb_trace = trace
                lock = self.controller._Controller__model_lock = MagicMock()
                lock.acquire.return_value = True
                release_error = RuntimeError("release failed")
                lock.release.side_effect = release_error
                primary = ModelError("capture failed")
                with patch("controller.model_query.capture_model_page", side_effect=primary):
                    with self.assertRaises(ModelError) as failed:
                        self.controller.get_model_page("pair-a", 50)
                self.assertIs(primary, failed.exception)
                lock.release.assert_called_once_with()
                lock.reset_mock()
                with self.assertRaises(RuntimeError) as failed:
                    self.controller.get_model_page("pair-a", 50)
                self.assertIs(release_error, failed.exception)
                lock.release.assert_called_once_with()
                entries = trace.snapshot(category="model_page_snapshot")["entries"]
                self.assertEqual(["model_error", "runtime_error"] if traced else [],
                                 [entry["details"].get("error_class") for entry in entries])

    def test_summary_lock_timeout_is_off_without_an_explicit_policy_rule(self):
        trace = BreadcrumbTraceCollector(lambda: True, policy={"default": "off"})
        handler = ModelApiHandler(self.controller, breadcrumb_trace=trace)
        with patch.object(self.controller, "_Controller__model_lock") as model_lock:
            model_lock.acquire.return_value = False
            response = handler._ModelApiHandler__handle_summary()

        self.assertEqual(503, response.status_code)
        self.assertEqual([], trace.snapshot(category="model_api")["entries"])

    def test_summary_lock_timeout_uses_default_info_policy_without_category_rule(self):
        trace = BreadcrumbTraceCollector(lambda: True, max_entries=8)
        handler = ModelApiHandler(self.controller, breadcrumb_trace=trace)
        with patch.object(self.controller, "_Controller__model_lock") as model_lock:
            model_lock.acquire.return_value = False
            response = handler._ModelApiHandler__handle_summary()

        self.assertEqual(503, response.status_code)
        entries = trace.snapshot(category="model_api")["entries"]
        self.assertEqual(1, len(entries))
        self.assertEqual("model_lock_timeout", entries[0]["message"])
        self.assertEqual("warning", entries[0]["level"])
        self.assertEqual(250, entries[0]["details"]["wait_ms"])
        model_lock.acquire.assert_called_once_with(timeout=0.25)

    def test_summary_lock_timeout_honors_explicit_verbosity_and_category_overrides(self):
        cases = (
            ({"default": "warning"}, True),
            ({"default": "error"}, False),
            ({"default": "info", "rules": {"model_api": "off"}}, False),
            ({"default": "off", "rules": {"model_api": "warning"}}, True),
        )
        for policy, expected_record in cases:
            with self.subTest(policy=policy):
                trace = BreadcrumbTraceCollector(lambda: True, max_entries=8, policy=policy)
                handler = ModelApiHandler(self.controller, breadcrumb_trace=trace)
                with patch.object(self.controller, "_Controller__model_lock") as model_lock:
                    model_lock.acquire.return_value = False
                    response = handler._ModelApiHandler__handle_summary()

                self.assertEqual(503, response.status_code)
                entries = trace.snapshot(category="model_api")["entries"]
                self.assertEqual(expected_record, len(entries) == 1)
                if expected_record:
                    self.assertEqual("model_lock_timeout", entries[0]["message"])

    def test_summary_success_does_not_record_lock_timeout_breadcrumb(self):
        trace = BreadcrumbTraceCollector(
            lambda: True,
            policy={"default": "off", "rules": {"model_api": "warning"}},
        )
        self.controller.get_model_summary = MagicMock(return_value={"model_version": 1})
        response = ModelApiHandler(self.controller, breadcrumb_trace=trace)._ModelApiHandler__handle_summary()

        self.assertEqual(200, response.status_code)
        self.assertEqual([], trace.snapshot(category="model_api")["entries"])
        self.controller.get_model_summary.assert_called_once_with(lock_timeout=0.25)

    def test_summary_lock_timeout_honors_disabled_policy(self):
        trace = BreadcrumbTraceCollector(
            lambda: True,
            policy={"default": "off", "rules": {"model_api": "off"}},
        )
        handler = ModelApiHandler(self.controller, breadcrumb_trace=trace)
        with patch.object(self.controller, "_Controller__model_lock") as model_lock:
            model_lock.acquire.return_value = False
            response = handler._ModelApiHandler__handle_summary()

        self.assertEqual(503, response.status_code)
        self.assertEqual([], trace.snapshot(category="model_api")["entries"])

    def test_summary_lock_timeout_breadcrumb_respects_existing_capacity_bound(self):
        trace = BreadcrumbTraceCollector(
            lambda: True,
            max_entries=1,
            policy={"default": "off", "rules": {"model_api": "warning"}},
        )
        handler = ModelApiHandler(self.controller, breadcrumb_trace=trace)
        with patch.object(self.controller, "_Controller__model_lock") as model_lock:
            model_lock.acquire.return_value = False
            for _ in range(3):
                response = handler._ModelApiHandler__handle_summary()
                self.assertEqual(503, response.status_code)

        entries = trace.snapshot(category="model_api")["entries"]
        self.assertLessEqual(len(entries), 1)
        self.assertEqual("model_lock_timeout", entries[0]["message"])

    def test_summary_lock_timeout_logger_failure_does_not_change_response(self):
        class FailingBreadcrumbTrace:
            @staticmethod
            def is_effectively_enabled(_category, _level):
                return True

            @staticmethod
            def record(*_args, **_kwargs):
                raise RuntimeError("private logger failure")

        handler = ModelApiHandler(self.controller, breadcrumb_trace=FailingBreadcrumbTrace())
        with patch.object(self.controller, "_Controller__model_lock") as model_lock:
            model_lock.acquire.return_value = False
            response = handler._ModelApiHandler__handle_summary()

        self.assertEqual(503, response.status_code)
        self.assertEqual({"error": "model_summary_busy"}, json.loads(response.body))

    def test_scoped_stream_breadcrumb_is_opt_in_and_identity_free(self):
        page = {"records": [{"private": "record"}] * 9, "model_version": 4, "next_cursor": "private"}
        disabled = BreadcrumbTraceCollector(lambda: True, policy={"default": "off"})
        self.controller._Controller__context.breadcrumb_trace = disabled
        with patch("controller.model_read_trace.opaque_trace_correlation") as correlation:
            self.controller.record_scoped_model_stream_breadcrumb("atomic_registered", "private-pair", page)
        correlation.assert_not_called()
        self.assertEqual([], disabled.snapshot()["entries"])

        enabled = BreadcrumbTraceCollector(
            lambda: True, policy={"default": "off", "rules": {"model_stream": "debug"}},
        )
        self.controller._Controller__context.breadcrumb_trace = enabled
        self.controller.record_scoped_model_stream_breadcrumb("atomic_registered", "private-pair", page)
        self.controller.record_scoped_model_stream_breadcrumb("initial_page_emitted", "private-pair", page)
        entries = enabled.snapshot()["entries"]
        self.assertEqual(["scoped_stream_atomic_registered", "scoped_stream_initial_page_emitted"],
                         [entry["message"] for entry in entries])
        self.assertEqual({
            "phase", "scope_kind", "record_count_bucket", "model_version", "next_page", "stream_linkage",
            "scan_publication_id", "scan_global_version", "scan_local_generation",
            "scan_remote_generation", "scan_outcome", "scan_reason",
        },
                         set(entries[0]["details"]))
        self.assertEqual("5+", entries[0]["details"]["record_count_bucket"])
        self.assertEqual("linked", entries[0]["details"]["stream_linkage"])
        self.assertEqual(None, entries[0]["details"]["scan_publication_id"])
        self.assertEqual(None, entries[0]["details"]["scan_global_version"])
        self.assertEqual("unknown", entries[0]["details"]["scan_outcome"])
        self.assertEqual("unknown", entries[0]["details"]["scan_reason"])
        self.assertNotIn("private-pair", str(entries))
        self.assertNotIn("private", str(entries))

    def test_scoped_stream_breadcrumb_atomically_joins_authority_without_transporting_it(self):
        self.model.add_file(self._file("root", "pair-a"))
        self.controller.scan_authority.snapshot = {
            "publication_id": 17, "model_version": 29,
            "local_scan_generation": 11, "remote_scan_generation": 13,
            "outcome": "adopt", "reason": "source_buckets_adopted",
            "path_pair_id": "private-pair", "private_path": "/private/path",
        }
        before = self.client.get("/server/model/v1/pairs/pair-a/roots").json
        baseline = ModelApiHandler(self.controller)._ModelApiHandler__handle_stream("pair-a")
        try:
            initial = next(baseline)
        finally:
            baseline.close()

        trace = BreadcrumbTraceCollector(
            lambda: True, policy={"default": "off", "rules": {"model_stream": "debug"}},
        )
        self.controller._Controller__context.breadcrumb_trace = trace

        stream = ModelApiHandler(self.controller)._ModelApiHandler__handle_stream("pair-a")
        body = next(stream)
        stream.close()

        entries = trace.snapshot()["entries"]
        handshake_entries = [
            entry for entry in entries
            if entry["message"] in {
                "scoped_stream_atomic_registered", "scoped_stream_initial_page_emitted",
            }
        ]
        self.assertEqual(["scoped_stream_atomic_registered", "scoped_stream_initial_page_emitted"],
                         [entry["message"] for entry in handshake_entries])
        authority = {
            "scan_publication_id": 17, "scan_global_version": 29,
            "scan_local_generation": 11, "scan_remote_generation": 13,
            "scan_outcome": "adopt", "scan_reason": "source_buckets_adopted",
        }
        self.assertEqual(authority, {
            key: handshake_entries[0]["details"][key] for key in authority
        })
        self.assertEqual(authority, {
            key: handshake_entries[1]["details"][key] for key in authority
        })
        self.assertNotIn("_scan_authority_projection", body)
        self.assertNotIn("private-pair", body)
        self.assertNotIn("private/path", body)
        rest = self.client.get("/server/model/v1/pairs/pair-a/roots").json
        self.assertNotIn("_scan_authority_projection", rest)
        self.assertNotIn("publication_id", rest)
        self.assertNotIn("private-pair", str(rest))

        with self.subTest(transport="roots"):
            self.assertEqual(before, rest)
        with self.subTest(transport="stream"):
            self.assertEqual(initial, body)

    def test_scoped_stream_authority_projection_is_gated_and_bounded(self):
        self.model.add_file(self._file("root", "pair-a"))
        self.controller.scan_authority.snapshot = {
            "publication_id": -1, "model_version": 2_147_483_648,
            "local_scan_generation": "invalid", "remote_scan_generation": -3,
            "outcome": "private-outcome", "reason": "private-reason",
        }
        disabled = BreadcrumbTraceCollector(lambda: True, policy={"default": "off"})
        self.controller._Controller__context.breadcrumb_trace = disabled
        with patch("controller.model_query.scan_authority_projection") as projection:
            stream = ModelApiHandler(self.controller)._ModelApiHandler__handle_stream("pair-a")
            next(stream)
            stream.close()
        projection.assert_not_called()

        enabled = BreadcrumbTraceCollector(
            lambda: True, policy={"default": "off", "rules": {"model_stream": "debug"}},
        )
        self.controller._Controller__context.breadcrumb_trace = enabled
        stream = ModelApiHandler(self.controller)._ModelApiHandler__handle_stream("pair-a")
        body = next(stream)
        stream.close()
        atomic_entry = next(
            entry for entry in enabled.snapshot()["entries"]
            if entry["message"] == "scoped_stream_atomic_registered"
        )
        self.assertEqual({
            "scan_publication_id": None, "scan_global_version": None,
            "scan_local_generation": None, "scan_remote_generation": None,
            "scan_outcome": "unknown", "scan_reason": "unknown",
        }, {
            key: atomic_entry["details"][key] for key in (
                "scan_publication_id", "scan_global_version",
                "scan_local_generation", "scan_remote_generation",
                "scan_outcome", "scan_reason",
            )
        })
        self.assertNotIn("private-outcome", str(enabled.snapshot()))
        self.assertNotIn("private-reason", str(enabled.snapshot()))
        self.assertNotIn("_scan_authority_projection", body)

    def test_scoped_stream_records_registration_before_initial_page_emission(self):
        self.model.add_file(self._file("root", "pair-a"))
        events = []
        self.controller.record_scoped_model_stream_breadcrumb = lambda phase, scope, page: events.append(phase)
        handler = ModelApiHandler(self.controller)
        stream = handler._ModelApiHandler__handle_stream("pair-a")
        self.assertEqual(["atomic_registered"], events)
        # Advancing to the first page executes the pre-yield handoff trace;
        # no second generator resume is needed to observe it.
        self.assertIn("event: model-page", next(stream))
        self.assertEqual(["atomic_registered", "initial_page_emitted"], events)
        stream.close()

    def test_scoped_stream_timing_breadcrumbs_cover_handler_to_initial_yield_and_close(self):
        self.model.add_file(self._file("root", "pair-a"))
        trace = BreadcrumbTraceCollector(
            lambda: True, policy={"default": "off", "rules": {"model_stream": "debug"}},
        )
        self.controller._Controller__context.breadcrumb_trace = trace

        stream = ModelApiHandler(self.controller)._ModelApiHandler__handle_stream("pair-a")
        self.assertIn("event: model-page", next(stream))
        stream.close()

        entries = trace.snapshot(category="model_stream")["entries"]
        messages = [entry["message"] for entry in entries]
        self.assertIn("scoped_stream_handler_entry", messages)
        self.assertIn("scoped_stream_priority", messages)
        self.assertIn("scoped_stream_page_listener_snapshot", messages)
        self.assertIn("scoped_stream_initial_sse_preparation", messages)
        self.assertIn("scoped_stream_generator_finally", messages)
        timing_entries = [
            entry for entry in entries
            if entry["message"] == "scoped_stream_priority"
        ]
        self.assertEqual(
            ["started", "completed"],
            [entry["details"]["outcome"] for entry in timing_entries],
        )
        final = next(
            entry for entry in entries
            if entry["message"] == "scoped_stream_generator_finally"
        )
        self.assertEqual("cancelled", final["details"]["outcome"])
        self.assertEqual("opaque_scope_time_version", final["details"]["browser_correlation"])
        self.assertEqual("unresolved", final["details"]["correlation_ambiguity"])
        self.assertEqual("collector_utc", final["details"]["timestamp_basis"])
        preparation = next(
            entry for entry in entries
            if entry["message"] == "scoped_stream_initial_sse_preparation"
            and entry["details"]["outcome"] == "completed"
        )
        self.assertEqual("prepared_before_yield_not_sent", preparation["details"]["delivery_semantic"])
        self.assertNotIn("pair-a", str(entries))

    def test_scoped_stream_timing_records_page_error_without_registering_stream(self):
        trace = BreadcrumbTraceCollector(
            lambda: True, policy={"default": "off", "rules": {"model_stream": "debug"}},
        )
        self.controller._Controller__context.breadcrumb_trace = trace
        handler = ModelApiHandler(self.controller)
        with patch.object(
            handler, "_ModelApiHandler__get_page", return_value={"error": "cursor_reset_required"},
        ):
            response = handler._ModelApiHandler__handle_stream("pair-a")

        self.assertEqual(409, response.status_code)
        entries = trace.snapshot(category="model_stream")["entries"]
        page_entries = [
            entry for entry in entries
            if entry["message"] == "scoped_stream_page_listener_snapshot"
        ]
        self.assertEqual(["started", "error"], [entry["details"]["outcome"] for entry in page_entries])
        self.assertNotIn("scoped_stream_atomic_registered", [entry["message"] for entry in entries])
        self.assertNotIn("scoped_stream_generator_finally", [entry["message"] for entry in entries])

    def test_scoped_stream_timing_records_generator_error_and_swallows_trace_failure(self):
        trace = BreadcrumbTraceCollector(
            lambda: True, policy={"default": "off", "rules": {"model_stream": "debug"}},
        )
        self.controller._Controller__context.breadcrumb_trace = trace
        handler = ModelApiHandler(self.controller)
        stream = handler._ModelApiHandler__handle_stream("pair-a")
        with patch.object(handler, "_ModelApiHandler__sse", side_effect=RuntimeError("private failure")):
            with self.assertRaises(RuntimeError):
                next(stream)
        final = next(
            entry for entry in trace.snapshot(category="model_stream")["entries"]
            if entry["message"] == "scoped_stream_generator_finally"
        )
        self.assertEqual("error", final["details"]["outcome"])

        # The diagnostic hook is deliberately the only failing surface; the
        # handler must still return and close a normal stream.
        with patch.object(
            self.controller, "record_scoped_model_stream_breadcrumb",
            side_effect=RuntimeError("diagnostic failure"),
        ):
            safe_stream = ModelApiHandler(self.controller)._ModelApiHandler__handle_stream("pair-a")
            self.assertIn("event: model-page", next(safe_stream))
            safe_stream.close()

    def test_scoped_stream_timing_is_disabled_without_timestamp_overhead(self):
        self.model.add_file(self._file("root", "pair-a"))
        disabled = BreadcrumbTraceCollector(lambda: True, policy={"default": "off"})
        self.controller._Controller__context.breadcrumb_trace = disabled
        handler = ModelApiHandler(self.controller)
        with patch("web.handler.model_api.time.monotonic_ns") as monotonic_ns:
            stream = handler._ModelApiHandler__handle_stream("pair-a")
        self.assertEqual([], disabled.snapshot(category="model_stream")["entries"])
        monotonic_ns.assert_not_called()
        stream.close()

    def test_scoped_stream_disable_recheck_suppresses_final_timing_after_yield(self):
        self.model.add_file(self._file("root", "pair-a"))
        for termination in ("close", "error"):
            with self.subTest(termination=termination):
                trace = BreadcrumbTraceCollector(
                    lambda: True,
                    policy={"default": "off", "rules": {"model_stream": "debug"}},
                )
                self.controller._Controller__context.breadcrumb_trace = trace
                stream = ModelApiHandler(self.controller)._ModelApiHandler__handle_stream("pair-a")
                self.assertIn("event: model-page", next(stream))
                before_disable = len(trace.snapshot(category="model_stream")["entries"])
                trace.apply_policy({"default": "off"})
                with patch("web.handler.model_api.time.monotonic_ns") as monotonic_ns:
                    if termination == "close":
                        stream.close()
                    else:
                        with self.assertRaises(RuntimeError):
                            stream.throw(RuntimeError("consumer cancelled"))
                monotonic_ns.assert_not_called()
                after_disable = trace.snapshot(category="model_stream")["entries"]
                self.assertEqual(before_disable, len(after_disable))
                self.assertNotIn(
                    "scoped_stream_generator_finally",
                    [entry["message"] for entry in after_disable[before_disable:]],
                )

    def test_scoped_stream_timing_fields_are_bounded_and_spool_composable(self):
        with tempfile.TemporaryDirectory() as spool_path:
            trace = BreadcrumbTraceCollector(
                lambda: True, durable_enabled=True, durable_path=spool_path,
                policy={"default": "off", "rules": {"model_stream": "debug"}},
            )
            self.controller._Controller__context.breadcrumb_trace = trace
            self.controller.record_scoped_model_stream_breadcrumb(
                "priority", "private-pair", {"model_version": -1},
                {
                    "outcome": "private-outcome",
                    "duration_ms": 10 ** 50,
                    "browser_correlation": "private-browser-id",
                },
            )
            entries = trace.snapshot(category="model_stream")["entries"]
            self.assertEqual(1, len(entries))
            details = entries[0]["details"]
            self.assertEqual("unknown", details["outcome"])
            self.assertEqual(2_147_483_647, details["duration_ms"])
            self.assertEqual("2000+", details["duration_bucket"])
            self.assertEqual("opaque_scope_time_version", details["browser_correlation"])
            self.assertEqual("unresolved", details["correlation_ambiguity"])
            self.assertEqual("collector_utc", details["timestamp_basis"])
            self.assertNotIn("private-pair", str(entries))
            self.assertNotIn("private-browser-id", str(entries))
            flushed = trace.flush_durable(1.0)
            if os.name != "nt":
                self.assertTrue(flushed)
                self.assertGreaterEqual(trace.durable_snapshot()["written"], 1)
            else:
                # Windows' existing spool implementation is buffered
                # best-effort and explicitly does not claim a durable write.
                self.assertEqual("buffered_best_effort", trace.durable_snapshot()["durability"])
            trace.close()
            self.assertTrue(os.path.isdir(spool_path))

    def test_sse_publication_uses_context_supplied_bounded_collectors_without_payload_metadata(self):
        diagnostics_enabled = [True]
        breadcrumbs_enabled = [True]
        diagnostics = PerformanceDiagnosticsCollector(lambda: diagnostics_enabled[0])
        breadcrumbs = BreadcrumbTraceCollector(lambda: breadcrumbs_enabled[0], max_entries=8)
        self.model.add_file(self._file("sample-root-name", "pair-a"))
        handler = ModelApiHandler(self.controller, diagnostics, breadcrumbs)
        environ: dict[str, object] = {}
        setup_testing_defaults(environ)
        environ["QUERY_STRING"] = "limit=1"
        bottle.request.bind(environ)
        bottle.response.bind()

        stream = handler._ModelApiHandler__handle_stream("pair-a")
        self.assertIn("event: model-page", next(stream))
        stream.close()

        snapshot = diagnostics.snapshot()
        self.assertEqual(1, snapshot["counters"]["model_scoped_sse_emissions"])
        self.assertEqual(1, snapshot["durations"]["model_scoped_serialization"]["count"])
        self.assertEqual(1, snapshot["durations"]["model_scoped_sse_emission"]["count"])
        trace = breadcrumbs.snapshot()
        self.assertEqual("model_api", trace["entries"][-1]["source"])
        self.assertEqual("model_scoped_sse_published", trace["entries"][-1]["message"])
        self.assertEqual({"model_version": 1, "scope_version": 1}, trace["entries"][-1]["details"])
        self.assertNotIn("sample-root-name", str(trace))

        diagnostics_enabled[0] = False
        breadcrumbs_enabled[0] = False
        disabled_handler = ModelApiHandler(self.controller, diagnostics, breadcrumbs)
        stream = disabled_handler._ModelApiHandler__handle_summary_stream()
        self.assertIn("event: model-summary", next(stream))
        stream.close()
        self.assertEqual(0, diagnostics.snapshot()["counters"]["model_summary_sse_emissions"])
        self.assertEqual(1, len(breadcrumbs.snapshot()["entries"]))

    def test_disabled_model_api_category_skips_breadcrumb_payload_construction(self):
        class FormattingInt(int):
            def __new__(cls, value):
                instance = super().__new__(cls, value)
                instance.format_calls = 0
                return instance

            def __format__(self, format_spec):
                self.format_calls += 1
                return super().__format__(format_spec)

        breadcrumbs = BreadcrumbTraceCollector(
            lambda: True, max_entries=8, policy={"rules": {"model_api": "off"}},
        )
        global_version = FormattingInt(2)
        with patch.object(breadcrumbs, "record", wraps=breadcrumbs.record) as record:
            rendered = ModelApiHandler(self.controller, breadcrumb_trace=breadcrumbs)._ModelApiHandler__sse(
                "scoped", "model-page", {}, 1, global_version,
            )

        self.assertIn("event: model-page", rendered)
        self.assertEqual(0, global_version.format_calls)
        self.assertEqual(0, record.call_count)
        self.assertEqual([], breadcrumbs.snapshot()["entries"])

    def test_disabled_model_api_info_level_skips_breadcrumb_payload_construction(self):
        class FormattingInt(int):
            def __new__(cls, value):
                instance = super().__new__(cls, value)
                instance.format_calls = 0
                return instance

            def __format__(self, format_spec):
                self.format_calls += 1
                return super().__format__(format_spec)

        breadcrumbs = BreadcrumbTraceCollector(
            lambda: True, max_entries=8, policy={"rules": {"model_api": "error"}},
        )
        global_version = FormattingInt(2)
        with patch.object(breadcrumbs, "record", wraps=breadcrumbs.record) as record:
            rendered = ModelApiHandler(self.controller, breadcrumb_trace=breadcrumbs)._ModelApiHandler__sse(
                "scoped", "model-page", {}, 1, global_version,
            )

        self.assertIn("event: model-page", rendered)
        self.assertEqual(0, global_version.format_calls)
        self.assertEqual(0, record.call_count)
        self.assertEqual([], breadcrumbs.snapshot()["entries"])

    def test_model_progress_is_independent_and_uses_explicit_scope_and_event(self):
        breadcrumbs = BreadcrumbTraceCollector(
            lambda: True,
            max_entries=16,
            policy={"default": "off", "rules": {"model.progress": "debug", "model_api": "off"}},
        )
        handler = ModelApiHandler(self.controller, breadcrumb_trace=breadcrumbs)
        handler._ModelApiHandler__sse(
            "scoped", "model-invalidate", {"path_pair_id": "must-not-be-read"},
            3, 8, "known-pair",
        )
        handler._ModelApiHandler__sse(
            "scoped", "model-reset", {}, 4, 9, "known-pair",
        )
        handler._ModelApiHandler__sse(
            "summary", "model-summary", {"path_pair_id": "must-not-be-read"}, 10, None,
        )

        progress_entries = breadcrumbs.snapshot(category="model.progress")["entries"]
        self.assertTrue(progress_entries)
        self.assertTrue(all(entry["category"] == "model.progress" for entry in progress_entries))
        events = {entry["details"].get("event") for entry in progress_entries}
        self.assertIn("model-invalidate", events)
        self.assertIn("model-reset", events)
        self.assertIn("model-summary", events)
        invalidate_sse = next(
            entry for entry in progress_entries
            if entry["stage"] == "root_progress_sse"
            and entry["details"].get("event") == "model-invalidate"
        )
        reset_serialization = next(
            entry for entry in progress_entries
            if entry["stage"] == "root_progress_serialization_end"
            and entry["details"].get("event") == "model-reset"
        )
        self.assertEqual(8, invalidate_sse["details"]["model_version"])
        self.assertEqual(3, invalidate_sse["details"]["scope_version"])
        self.assertEqual("scoped_sse", invalidate_sse["details"]["representation"])
        self.assertEqual(9, reset_serialization["details"]["model_version"])
        self.assertEqual(4, reset_serialization["details"]["scope_version"])
        self.assertNotIn("must-not-be-read", str(progress_entries))
        self.assertEqual([], breadcrumbs.snapshot(category="model_api")["entries"])

    def test_sse_serialization_timer_starts_after_start_admission(self):
        breadcrumbs = BreadcrumbTraceCollector(lambda: True, max_entries=8)
        calls = []

        class FakeProgressTrace:
            def enabled(self, level):
                return True

            def record(self, identity, stage, details):
                calls.append((stage, monotonic.call_count, dict(details)))
                return True

        handler = ModelApiHandler(self.controller, breadcrumb_trace=breadcrumbs)
        with patch("web.handler.model_api.root_progress_tracer", return_value=FakeProgressTrace()), \
                patch("web.handler.model_api.time.monotonic_ns", side_effect=[100, 101, 102, 103]) as monotonic:
            rendered = handler._ModelApiHandler__sse(
                "scoped", "model-page", {}, 3, 8, "known-pair",
            )

        self.assertIn("event: model-page", rendered)
        self.assertEqual("serialization_start", calls[0][0])
        self.assertEqual(0, calls[0][1])
        serialization_end = next(call for call in calls if call[0] == "serialization_end")
        self.assertEqual(0, serialization_end[2]["duration_ms"])
        self.assertEqual(8, serialization_end[2]["model_version"])
        self.assertEqual(3, serialization_end[2]["scope_version"])

    def test_json_scoped_serialization_uses_global_and_scope_versions(self):
        breadcrumbs = BreadcrumbTraceCollector(
            lambda: True,
            max_entries=8,
            policy={"default": "off", "rules": {"model.progress": "debug"}},
        )
        handler = ModelApiHandler(self.controller, breadcrumb_trace=breadcrumbs)
        response = handler._ModelApiHandler__json_response(
            {
                "model_version": 3,
                "_global_model_version": 8,
                "total": 0,
                "records": [],
            },
            scope_id="known-pair",
        )

        body = response.body.decode("utf-8") if isinstance(response.body, bytes) else response.body
        self.assertNotIn("_global_model_version", body)
        entries = breadcrumbs.snapshot(category="model.progress")["entries"]
        self.assertEqual(2, len(entries))
        self.assertEqual(8, entries[0]["details"]["model_version"])
        self.assertEqual(3, entries[0]["details"]["scope_version"])
        self.assertEqual(8, entries[1]["details"]["model_version"])
        self.assertEqual(3, entries[1]["details"]["scope_version"])

    def test_scoped_sse_correlates_to_global_version_without_exposing_scope_identity(self):
        breadcrumbs = BreadcrumbTraceCollector(lambda: True, max_entries=8)
        self.model.add_file(self._file("root-a", "pair-a"))
        self.model.add_file(self._file("root-b", "pair-b"))
        self.assertEqual(2, self.model.version)
        self.assertEqual(1, self.model.scope_version("pair-a"))

        ModelApiHandler(self.controller, breadcrumb_trace=breadcrumbs)._ModelApiHandler__sse(
            "scoped", "model-page", {}, self.model.scope_version("pair-a"), self.model.version,
        )

        entry = breadcrumbs.snapshot()["entries"][-1]
        self.assertEqual("model_version:2", entry["corr_id"])
        self.assertEqual("model_version:2", entry["flow_id"])
        self.assertEqual({"model_version": 2, "scope_version": 1}, entry["details"])
        self.assertNotIn("pair-a", str(entry))

    def test_scoped_sse_uses_snapshot_global_version_after_a_concurrent_advance(self):
        breadcrumbs = BreadcrumbTraceCollector(lambda: True, max_entries=8)
        self.model.add_file(self._file("root-a", "pair-a"))
        handler = ModelApiHandler(self.controller, breadcrumb_trace=breadcrumbs)
        environ: dict[str, object] = {}
        setup_testing_defaults(environ)
        environ["QUERY_STRING"] = "limit=1"
        bottle.request.bind(environ)
        bottle.response.bind()

        stream = handler._ModelApiHandler__handle_stream("pair-a")
        # The scoped page was captured at global version 1. A different scope
        # advances the live model before this generator serializes that page.
        self.model.add_file(self._file("root-b", "pair-b"))
        emitted = next(stream)
        stream.close()

        entry = breadcrumbs.snapshot()["entries"][-1]
        self.assertEqual("model_version:1", entry["corr_id"])
        self.assertEqual({"model_version": 1, "scope_version": 1}, entry["details"])
        self.assertNotIn("_global_model_version", emitted)

    def test_coalesced_scoped_reset_captures_global_version_without_transport_leak(self):
        breadcrumbs = BreadcrumbTraceCollector(lambda: True, max_entries=8)
        root = self._file("root-a", "pair-a")
        self.model.add_file(root)
        handler = ModelApiHandler(self.controller, breadcrumb_trace=breadcrumbs)
        environ: dict[str, object] = {}
        setup_testing_defaults(environ)
        environ["QUERY_STRING"] = "limit=1"
        bottle.request.bind(environ)
        bottle.response.bind()

        with patch.object(ScopedModelListener, "_MAX_IDENTITIES", 0):
            stream = handler._ModelApiHandler__handle_stream("pair-a")
            next(stream)
            changed = self._file("root-a", "pair-a")
            changed.local_size = 4
            self.model.update_file(changed)
            emitted = next(stream)
            stream.close()

        entry = breadcrumbs.snapshot()["entries"][-1]
        self.assertIn("event: model-reset", emitted)
        self.assertNotIn("_global_model_version", emitted)
        self.assertEqual("model_version:2", entry["corr_id"])
        self.assertEqual("model_version:2", entry["flow_id"])
        self.assertEqual({"model_version": 2, "scope_version": 2}, entry["details"])

    @staticmethod
    def _file(name: str, pair: str | None, directory: bool = False) -> ModelFile:
        file = ModelFile(name, directory)
        file.path_pair_id = pair
        return file

    def test_global_stream_has_no_model_listener_registration(self):
        # The model API installs explicit routes only; it must not re-add the
        # old global ModelStreamHandler to /server/stream.
        self.assertEqual([], self.app._WebApp__streaming_handlers)

    def test_pair_isolation_and_legacy_scope(self):
        self.model.add_file(self._file("one", "pair-a"))
        self.model.add_file(self._file("two", "pair-b"))
        self.model.add_file(self._file("legacy", None))

        response = self.client.get("/server/model/v1/pairs/pair-a/roots")
        data = response.json
        self.assertEqual("pair-a", data["path_pair_id"])
        self.assertEqual(["one"], [record["name"] for record in data["records"]])

        legacy = self.client.get("/server/model/v1/pairs/{}/roots".format(MODEL_LEGACY_SCOPE_ID)).json
        self.assertEqual(["legacy"], [record["name"] for record in legacy["records"]])
        self.assertEqual("legacy", legacy["records"][0]["file_id"])

    def test_completion_ack_is_admin_scoped_and_matches_model_producer_correlation(self):
        spool = tempfile.TemporaryDirectory(prefix="test_model_completion_ack_spool_")
        self.addCleanup(spool.cleanup)
        trace = BreadcrumbTraceCollector(
            lambda: True, durable_enabled=True, durable_path=spool.name,
            policy={"default": "off", "rules": {"completion.gate": "info"}},
        )
        self.controller._Controller__context.breadcrumb_trace = trace
        completion_trace = CompletionTrace(trace)
        self.model.set_completion_provenance_diagnostics(completion_trace.provenance_enabled, completion_trace.provenance)
        root = self._file("ack-root", "pair-a", directory=True)
        root.state = ModelFile.State.DOWNLOADING
        self.model.add_file(root)
        finished = self._file("ack-root", "pair-a", directory=True)
        finished.state = ModelFile.State.DEFAULT
        self.model.update_file(finished)
        secured, admin_secret, reader_secret = self._completion_ack_client()
        endpoint = "/server/admin/model/v1/pairs/pair-a/completion-ack"
        request = {
            "file_id": root.file_id,
            "expected_model_version": self.controller.get_model_root_updates(
                "pair-a", [root.file_id],
            )["model_version"],
        }
        unauthenticated = self.client.post_json(endpoint, request, expect_errors=True)
        self.assertEqual(401, unauthenticated.status_int)
        reader = secured.post_json(
            endpoint, request, expect_errors=True,
            extra_environ={"HTTP_AUTHORIZATION": "Bearer {}".format(reader_secret)},
        )
        self.assertEqual(403, reader.status_int)

        version_before_ack = self.model.version
        response = secured.post_json(
            endpoint, request,
            extra_environ={"HTTP_AUTHORIZATION": "Bearer {}".format(admin_secret)},
        )
        self.assertTrue(trace.flush_durable(2.0))
        trace.close()
        with open(os.path.join(spool.name, "breadcrumbs.jsonl"), encoding="utf-8") as handle:
            finalized_rows = [json.loads(line) for line in handle if line.strip()]
        finalized_producers = [
            row for row in finalized_rows
            if row.get("message") == "model_completion_provenance"
            and row.get("details", {}).get("reason") == "published_state_rollback"
        ]
        artifact_path = os.environ.get("SEEDSYNC_COMPLETION_FINALIZED_ROWS_PATH")
        if artifact_path:
            with open(artifact_path, "w", encoding="utf-8") as handle:
                for row in finalized_producers:
                    handle.write(json.dumps(row, sort_keys=True) + "\n")
            ack_path = os.path.splitext(artifact_path)[0] + ".ack.json"
            with open(ack_path, "w", encoding="utf-8") as handle:
                json.dump(response.json, handle, sort_keys=True)
        producer = finalized_producers[0]
        self.assertEqual(1, len(finalized_producers))
        self.assertEqual({
            "schema": "completion_root_ack.v1",
            "source": "current_model_root",
            "status": "acknowledged",
            "completion_correlation": producer["corr_id"],
            "model_version": request["expected_model_version"],
            "global_model_version": version_before_ack,
            "process_session": opaque_trace_correlation(MODEL_TRACE_PROCESS_SCOPE),
        }, response.json)
        self.assertNotIn(root.file_id, response.text)
        self.assertNotIn("file_id", response.json)
        self.assertEqual(version_before_ack, self.model.version)

    def test_completion_ack_accepts_fresh_progress_and_rejects_supplied_stale_versions(self):
        root = self._file("progress-root", "pair-a", directory=True)
        self.model.add_file(root)
        secured, admin_secret, _ = self._completion_ack_client()
        endpoint = "/server/admin/model/v1/pairs/pair-a/completion-ack"
        headers = {"HTTP_AUTHORIZATION": "Bearer {}".format(admin_secret)}

        first = secured.post_json(endpoint, {"file_id": root.file_id}, extra_environ=headers)
        old_version = first.json["model_version"]
        self.assertIs(type(old_version), int)

        progressed = self._file("progress-root", "pair-a", directory=True)
        progressed.local_size = 1
        self.model.update_file(progressed)
        current = self.controller.get_model_root_updates("pair-a", [root.file_id])
        accepted = secured.post_json(endpoint, {"file_id": root.file_id}, extra_environ=headers)
        self.assertEqual(current["model_version"], accepted.json["model_version"])
        self.assertGreater(accepted.json["model_version"], old_version)

        stale_version = secured.post_json(
            endpoint,
            {"file_id": root.file_id, "expected_model_version": old_version},
            expect_errors=True, extra_environ=headers,
        )
        self.assertEqual(409, stale_version.status_int)
        stale_process_session = "0" * 16
        if stale_process_session == first.json["process_session"]:
            stale_process_session = "1" * 16
        stale_session = secured.post_json(
            endpoint,
            {"file_id": root.file_id, "expected_process_session": stale_process_session},
            expect_errors=True, extra_environ=headers,
        )
        self.assertEqual(409, stale_session.status_int)
        for malformed_session in ("stale-process", "A" * 16, "0" * 15, True, None):
            malformed = secured.post_json(
                endpoint,
                {"file_id": root.file_id, "expected_process_session": malformed_session},
                expect_errors=True, extra_environ=headers,
            )
            self.assertEqual(400, malformed.status_int)
        valid_session = secured.post_json(
            endpoint,
            {
                "file_id": root.file_id,
                "expected_model_version": accepted.json["model_version"],
                "expected_process_session": first.json["process_session"],
            },
            extra_environ=headers,
        )
        self.assertEqual(200, valid_session.status_int)
        with patch("common.breadcrumb_trace._OPAQUE_TRACE_CORRELATION_KEY", b"changed-process-key"):
            restarted = secured.post_json(endpoint, {"file_id": root.file_id}, extra_environ=headers)
            old_session = secured.post_json(
                endpoint,
                {"file_id": root.file_id, "expected_process_session": first.json["process_session"]},
                expect_errors=True, extra_environ=headers,
            )
        self.assertEqual(200, restarted.status_int)
        self.assertNotEqual(first.json["process_session"], restarted.json["process_session"])
        self.assertEqual(409, old_session.status_int)

    def test_completion_ack_requires_exact_current_scoped_root_and_handles_lookup_failure(self):
        root = self._file("directory", "pair-a", directory=True)
        child = self._file("child.bin", "pair-a")
        root.add_child(child)
        other_pair_root = self._file("other", "pair-b", directory=True)
        legacy_root = self._file("legacy", None, directory=True)
        self.model.add_file(root)
        self.model.add_file(other_pair_root)
        self.model.add_file(legacy_root)
        secured, admin_secret, _ = self._completion_ack_client()
        endpoint = "/server/admin/model/v1/pairs/pair-a/completion-ack"
        headers = {"HTTP_AUTHORIZATION": "Bearer {}".format(admin_secret)}

        for requested_file_id in (
            child.file_id,
            other_pair_root.file_id,
            ModelFile.build_file_id("missing", "pair-a"),
        ):
            with self.subTest(file_id=requested_file_id):
                response = secured.post_json(
                    endpoint, {"file_id": requested_file_id},
                    expect_errors=True, extra_environ=headers,
                )
                self.assertEqual(404, response.status_int)

        malformed = secured.post_json(
            endpoint, {"file_id": root.file_id, "expected_model_version": True},
            expect_errors=True, extra_environ=headers,
        )
        self.assertEqual(400, malformed.status_int)
        with patch.object(self.controller, "get_model_root_updates", side_effect=RuntimeError("unavailable")):
            unavailable = secured.post_json(
                endpoint, {"file_id": root.file_id},
                expect_errors=True, extra_environ=headers,
            )
        self.assertEqual(503, unavailable.status_int)
        self.assertEqual({"error": "model_snapshot_unavailable"}, unavailable.json)
        legacy = secured.post_json(
            "/server/admin/model/v1/pairs/{}/completion-ack".format(MODEL_LEGACY_SCOPE_ID),
            {"file_id": legacy_root.file_id}, expect_errors=True, extra_environ=headers,
        )
        self.assertEqual(400, legacy.status_int)

    def _completion_ack_client(self):
        directory = tempfile.TemporaryDirectory(prefix="test_model_completion_ack_")
        self.addCleanup(directory.cleanup)
        store = ApiKeyStore(file_path=os.path.join(directory.name, "api-keys.json"))
        admin_secret = store.create_api_key("ack-admin", ["admin"])["secret"]
        reader_secret = store.create_api_key("ack-reader", ["read"])["secret"]
        app = WebApp(self.controller._Controller__context, self.controller, auth_store=store)
        ModelApiHandler(self.controller).add_routes(app)
        return TestApp(app), admin_secret, reader_secret

    def test_child_identity_must_be_canonical_and_in_scope(self):
        other = self._file("other", "pair-b", directory=True)
        self.model.add_file(other)
        cross_scope = self.client.get(
            "/server/model/v1/pairs/pair-a/children?parent_file_id={}".format(
                quote(other.file_id, safe="")
            ),
            expect_errors=True,
        )
        self.assertEqual(400, cross_scope.status_int)
        malformed = self.client.get(
            "/server/model/v1/pairs/pair-a/children?parent_file_id=not-a-canonical-id",
            expect_errors=True,
        )
        self.assertEqual(400, malformed.status_int)

    def test_pagination_is_deterministic_and_unrelated_mutation_does_not_stale_cursor(self):
        for name in ("zeta", "Alpha", "beta"):
            self.model.add_file(self._file(name, "pair-a"))

        first = self.client.get("/server/model/v1/pairs/pair-a/roots?limit=2").json
        self.assertEqual(["Alpha", "beta"], [record["name"] for record in first["records"]])
        self.assertIsNotNone(first["next_cursor"])
        second = self.client.get(
            "/server/model/v1/pairs/pair-a/roots?limit=2&cursor={}".format(first["next_cursor"])
        ).json
        self.assertEqual(["zeta"], [record["name"] for record in second["records"]])

        self.model.add_file(self._file("later", "pair-b"))
        continued = self.client.get(
            "/server/model/v1/pairs/pair-a/roots?limit=2&cursor={}".format(first["next_cursor"])
        )
        self.assertEqual(200, continued.status_int)
        self.assertEqual(["zeta"], [record["name"] for record in continued.json["records"]])

    def test_identity_cursor_chain_survives_same_scope_sort_boundary_mutation(self):
        for name in ("a", "b", "c"):
            file = self._file(name, "pair-a")
            file.remote_size = 100
            self.model.add_file(file)
        first = self.client.get("/server/model/v1/pairs/pair-a/roots?limit=1&sort=4").json
        changed = self._file("c", "pair-a")
        changed.remote_size = 1  # would cross a visual size-sort boundary
        self.model.update_file(changed)
        continued = self.client.get(
            "/server/model/v1/pairs/pair-a/roots?limit=1&sort=4&cursor={}".format(first["next_cursor"]),
        )
        self.assertEqual(200, continued.status_int)
        self.assertEqual(["b"], [record["name"] for record in continued.json["records"]])

    def test_root_transport_order_is_identity_canonical_not_visual_sort_or_filter(self):
        for name in ("z", "a", "m"):
            file = self._file(name, "pair-a")
            file.remote_size = 100 if name == "a" else 1
            file.state = ModelFile.State.DOWNLOADING if name == "m" else ModelFile.State.DEFAULT
            self.model.add_file(file)
        name_page = self.client.get("/server/model/v1/pairs/pair-a/roots?limit=3&sort=1").json
        smart_filtered_page = self.client.get(
            "/server/model/v1/pairs/pair-a/roots?limit=3&sort=10&status=downloading&name=m"
        ).json
        self.assertEqual(
            [record["file_id"] for record in name_page["records"]],
            [record["file_id"] for record in smart_filtered_page["records"]],
        )

    def test_child_page_is_bounded_and_shallow(self):
        root = self._file("root", "pair-a", directory=True)
        for name in ("c", "a", "b"):
            child = self._file(name, "pair-a")
            root.add_child(child)
        self.model.add_file(root)

        page = self.client.get(
            "/server/model/v1/pairs/pair-a/children?parent_file_id={}&limit=2".format(
                quote(root.file_id, safe="")
            )
        ).json
        self.assertEqual(["a", "b"], [record["name"] for record in page["records"]])
        self.assertEqual([], page["records"][0]["children"])
        self.assertFalse(page["records"][0]["has_children"])

    def test_high_cardinality_child_page_does_not_copy_or_sort_full_child_list(self):
        root = self._file("root", "pair-a", directory=True)
        for number in range(500, -1, -1):
            root.add_child(self._file("child-{:03d}".format(number), "pair-a"))
        self.model.add_file(root)

        with patch.object(ModelFile, "get_children", side_effect=AssertionError("full child copy")):
            page = self.client.get(
                "/server/model/v1/pairs/pair-a/children?parent_file_id={}&limit=3".format(
                    quote(root.file_id, safe="")
                )
            ).json
        self.assertEqual(
            ["child-000", "child-001", "child-002"],
            [record["name"] for record in page["records"]],
        )
        self.assertEqual(501, page["total"])
        self.assertIsNotNone(page["next_cursor"])

    def test_high_cardinality_root_page_uses_live_iteration_not_id_copy(self):
        for number in range(350):
            self.model.add_file(self._file("root-{:03d}".format(number), "pair-a"))
        with patch.object(Model, "get_file_ids", side_effect=AssertionError("root id copy")):
            page = self.client.get("/server/model/v1/pairs/pair-a/roots?limit=3").json
        self.assertEqual(["root-000", "root-001", "root-002"], [record["name"] for record in page["records"]])
        self.assertEqual(350, page["total"])

    def test_scoped_root_page_keeps_escaped_ids_separate_from_legacy_lookalikes(self):
        pair = 'pair"\\é'
        peer = pair + "-peer"
        names = ('z', '"quoted"', "éclair", "back\\slash")
        for scope in (peer, pair):
            for name in names:
                self.model.add_file(self._file(name, scope))
        lookalike = ModelFile.build_file_id("legacy-lookalike", pair)
        self.model.add_file(self._file(lookalike, None))
        self.model.add_file(self._file("legacy-peer", None))

        for scope, expected in (
                (pair, sorted(ModelFile.build_file_id(name, pair) for name in names)),
                (peer, sorted(ModelFile.build_file_id(name, peer) for name in names)),
                ("__legacy__", sorted((lookalike, "legacy-peer")))):
            with self.subTest(scope=scope):
                path = f"/server/model/v1/pairs/{quote(scope, safe='')}/roots?limit=1"
                actual = []
                cursor = None
                while len(actual) <= len(expected):
                    page = self.client.get(path + (f"&cursor={cursor}" if cursor else "")).json
                    self.assertEqual(len(expected), page["total"])
                    self.assertEqual(1, len(page["records"]))
                    actual.append(page["records"][0]["file_id"])
                    cursor = page["next_cursor"]
                    if cursor is None:
                        break
                self.assertEqual(expected, actual)
                self.assertIsNone(cursor)

    def test_identity_page_chain_remains_unique_through_continuous_progress_updates(self):
        for number in range(25):
            file = self._file("root-{:02d}".format(number), "pair-a")
            file.remote_size = 100
            self.model.add_file(file)
        cursor = None
        seen: list[str] = []
        while True:
            suffix = "&cursor={}".format(cursor) if cursor else ""
            page = self.client.get("/server/model/v1/pairs/pair-a/roots?limit=4" + suffix).json
            seen.extend(record["file_id"] for record in page["records"])
            # Mutating progress changes the frontend Smart/size presentation,
            # but never the immutable identity cursor boundary.
            if page["records"]:
                name = page["records"][-1]["name"]
                updated = self._file(name, "pair-a")
                updated.remote_size = 100
                updated.transferred_size = len(seen)
                updated.download_progress = min(100, len(seen))
                self.model.update_file(updated)
            cursor = page["next_cursor"]
            if cursor is None:
                break
        self.assertEqual(25, len(seen))
        self.assertEqual(25, len(set(seen)))

    def test_atomic_initial_page_and_scoped_coalescing(self):
        self.model.add_file(self._file("one", "pair-a"))
        listener = ScopedModelListener("pair-a")
        initial = self.controller.get_model_page_and_add_listener(listener, "pair-a", 10)
        self.assertEqual(1, initial["model_version"])
        self.assertEqual(["one"], [record["name"] for record in initial["records"]])

        changed = self._file("one", "pair-a")
        changed.local_size = 4
        self.model.update_file(changed)
        self.model.update_file(changed)
        event = listener.take_next_event()
        self.assertEqual("model-invalidate", event["event"])
        self.assertEqual([changed.file_id], event["file_ids"])
        self.controller.remove_model_listener(listener)
        listener.close()

    def test_scoped_listener_does_not_publish_before_atomic_origin_attachment(self):
        listener = ScopedModelListener("pair-a")
        # This models an interleaving immediately after Model's preserved
        # legacy callback. It cannot expose an event without its origin.
        listener.model_version_changed(4, "pair-a", "file-a")
        self.assertIsNone(listener.take_next_event())
        listener.model_version_published(4, 12, "pair-a", "file-a")
        event = listener.take_next_event()
        self.assertEqual(4, event["model_version"])
        self.assertEqual(12, event["_origin_global_model_version"])

    def test_add_delete_changes_coalesce_to_scoped_invalidation(self):
        existing = self._file("existing", "pair-a")
        self.model.add_file(existing)
        listener = ScopedModelListener("pair-a")
        self.controller.get_model_page_and_add_listener(listener, "pair-a", 10)
        added = self._file("added", "pair-a")
        self.model.add_file(added)
        self.model.remove_file(existing.file_id)
        event = listener.take_next_event()
        self.assertEqual("model-invalidate", event["event"])
        self.assertEqual({added.file_id, existing.file_id}, set(event["file_ids"]))
        self.controller.remove_model_listener(listener)
        listener.close()

    def test_page_render_releases_model_and_listener_keeps_following_updates(self):
        pair = "pair-a"
        original = self._file("same-root", pair)
        original.local_modified_timestamp = datetime.fromtimestamp(100, timezone.utc)
        self.model.add_file(original)
        listener = ScopedModelListener(pair)
        entered, release = threading.Event(), threading.Event()

        def held(record):
            entered.set()
            self.assertTrue(release.wait(3))
            return render_model_file_record(record)

        lock = self.controller._Controller__model_lock
        with patch("controller.model_query.render_model_file_record", side_effect=held), ThreadPoolExecutor(max_workers=1) as pool:
            result = pool.submit(self.controller.get_model_page_and_add_listener, listener, pair, 10)
            try:
                self.assertTrue(entered.wait(2))
                self.assertTrue(lock.acquire(blocking=False), "wire formatting held the live model lock")
                try:
                    replacement = self._file("same-root", pair)
                    replacement.local_modified_timestamp = datetime.fromtimestamp(200, timezone.utc)
                    self.model.update_file(replacement)
                finally:
                    lock.release()
                self.assertEqual([replacement.file_id], listener.take_next_event()["file_ids"])
            finally:
                release.set()
            initial = result.result(timeout=3)
        self.assertEqual("100.0", initial["records"][0]["local_modified_timestamp"])
        change = self.controller.get_model_root_updates(pair, [replacement.file_id])
        self.assertEqual("200.0", change["records"][0]["local_modified_timestamp"])
        self.assertGreater(change["model_version"], initial["model_version"])
        self.controller.remove_model_listener(listener)

    def test_failed_page_render_rolls_back_listener_on_captured_model_after_swap(self):
        original = self.model
        original.add_file(self._file("first", "pair-a"))
        listener = ScopedModelListener("pair-a")
        replacement = Model()

        def fail(_record):
            with self.controller._Controller__model_lock:
                self.controller._Controller__model = replacement
            raise RuntimeError("wire format failed")

        with patch("controller.model_query.render_model_file_record", side_effect=fail):
            with self.assertRaisesRegex(RuntimeError, "wire format failed"):
                self.controller.get_model_page_and_add_listener(listener, "pair-a", 10)
        original.add_file(self._file("late", "pair-a"))
        self.assertIsNone(listener.take_next_event())
        self.assertEqual([], original._Model__listeners)

    def test_unstarted_scoped_stream_close_releases_original_model_listener(self):
        original = self.model
        original.add_file(self._file("first", "pair-a"))
        stream = ModelApiHandler(self.controller)._ModelApiHandler__handle_stream("pair-a")
        self.assertEqual(1, len(original._Model__listeners))
        with self.controller._Controller__model_lock:
            self.controller._Controller__model = Model()
        stream.close()
        stream.close()
        self.assertEqual([], original._Model__listeners)

    def test_stream_page_preparation_failure_removes_eager_listener(self):
        self.model.add_file(self._file("first", "pair-a"))
        handler = ModelApiHandler(self.controller)
        with patch.object(handler, "_ModelApiHandler__public_page", side_effect=ValueError("cursor formatting failed")):
            with self.assertRaisesRegex(ValueError, "cursor formatting failed"):
                handler._ModelApiHandler__handle_stream("pair-a")
        self.assertEqual([], self.model._Model__listeners)

    def test_summary_does_not_reuse_prior_model_cache_at_same_version(self):
        self.model.add_file(self._file("old", "pair-a"))
        before = self.controller.get_model_summary(max_age_seconds=10)
        replacement = Model()
        replacement.add_file(self._file("new", "pair-b"))
        self.assertEqual(self.model.version, replacement.version)
        with self.controller._Controller__model_lock:
            self.controller._Controller__model = replacement
        after = self.controller.get_model_summary(max_age_seconds=10)
        self.assertEqual(before["model_version"], after["model_version"])
        self.assertEqual(["pair-a"], [row["path_pair_id"] for row in before["path_pairs"]])
        self.assertEqual(["pair-b"], [row["path_pair_id"] for row in after["path_pairs"]])

    def test_child_identity_maps_to_one_shallow_root_patch_and_root_removal(self):
        root = self._file("root", "pair-a", directory=True)
        child = self._file("child", "pair-a")
        root.add_child(child)
        self.model.add_file(root)
        updates = self.controller.get_model_root_updates("pair-a", [child.file_id])
        self.assertEqual([root.file_id], [record["file_id"] for record in updates["records"]])
        self.assertEqual([], updates["records"][0]["children"])
        self.assertEqual([], updates["removed_file_ids"])
        self.model.remove_file(root.file_id)
        removed = self.controller.get_model_root_updates("pair-a", [root.file_id])
        self.assertEqual([], removed["records"])
        self.assertEqual([root.file_id], removed["removed_file_ids"])

    def test_scoped_patch_reads_model_after_primitive_batch_preparation(self):
        pair = "pair-a"
        root = self._file("published-during-preparation", pair, directory=True)
        child = self._file("child", pair)
        root.add_child(child)
        missing = self._file("missing", pair)
        peer = self._file("unrelated", "pair-b")
        lock = self.controller._Controller__model_lock
        prepared, resume = threading.Event(), threading.Event()

        def updates():
            yield child.file_id
            prepared.set()
            self.assertTrue(resume.wait(3))
            yield from (root.file_id, peer.file_id, missing.file_id, "malformed")

        with ThreadPoolExecutor(max_workers=1) as pool:
            snapshot = pool.submit(self.controller.get_model_root_updates, pair, updates())
            try:
                self.assertTrue(prepared.wait(2))
                self.assertTrue(lock.acquire(blocking=False), "root identity preparation held the model lock")
                try:
                    self.model.add_file(root)
                    self.model.add_file(peer)
                finally:
                    lock.release()
            finally:
                resume.set()
            first = snapshot.result(timeout=2)
        self.assertEqual([root.file_id], [row["file_id"] for row in first["records"]])
        self.assertEqual([missing.file_id], first["removed_file_ids"])
        self.assertEqual(1, first["model_version"])
        self.assertEqual(2, first["_global_model_version"])

    def test_scoped_patch_name_fallback_uses_the_resolved_identity(self):
        pair = "pair-a"
        requested = ModelFile.build_file_id("missing", pair)
        lookalike = self._file(requested, pair)
        lookalike.state = ModelFile.State.DOWNLOADING
        lookalike.transferred_size = 27
        self.model.add_file(lookalike)
        self.assertFalse(self.model.has_root_file(requested))

        updates = self.controller.get_model_root_updates(pair, [requested])
        self.assertEqual([], updates["removed_file_ids"])
        self.assertEqual([lookalike.file_id], [row["file_id"] for row in updates["records"]])
        self.assertEqual(27, updates["records"][0]["transferred_size"])

    def test_scoped_stream_update_uses_root_patch_without_a_page_rescan(self):
        root = self._file("root", "pair-a")
        self.model.add_file(root)
        handler = ModelApiHandler(self.controller)
        environ: dict[str, object] = {}
        setup_testing_defaults(environ)
        environ["QUERY_STRING"] = "limit=1"
        bottle.request.bind(environ)
        bottle.response.bind()
        stream = handler._ModelApiHandler__handle_stream("pair-a")
        next(stream)  # atomic initial page
        changed = self._file("root", "pair-a")
        changed.local_size = 4
        with patch.object(self.controller, "get_model_page", side_effect=AssertionError("full page rescan")):
            self.model.update_file(changed)
            update = next(stream)
        self.assertIn("event: model-invalidate", update)
        self.assertIn('"records":[{', update)
        self.assertEqual(changed.file_id, json.loads(update.split("data: ", 1)[1])["records"][0]["file_id"])
        stream.close()

    def test_delayed_scoped_event_keeps_origin_lineage_not_later_cross_scope_version(self):
        trace = BreadcrumbTraceCollector(
            lambda: True, policy={"default": "off", "rules": {"model.progress": "debug"}},
        )
        self.controller._Controller__context.breadcrumb_trace = trace
        a_root = self._file("a-root", "pair-a")
        b_root = self._file("b-root", "pair-b")
        self.model.add_file(a_root)
        self.model.add_file(b_root)
        handler = ModelApiHandler(self.controller, breadcrumb_trace=trace)
        environ: dict[str, object] = {}
        setup_testing_defaults(environ)
        environ["QUERY_STRING"] = "limit=1"
        bottle.request.bind(environ)
        bottle.response.bind()
        stream = handler._ModelApiHandler__handle_stream("pair-a")
        next(stream)

        a_changed = self._file("a-root", "pair-a")
        a_changed.local_size = 1
        self.model.update_file(a_changed)
        a_version = self.model.version
        trace.record_progress_lineage(
            "lftp-poll:0123456789abcdef", "model_mutation",
            {"outcome": "mutated", "model_version": a_version},
        )
        b_changed = self._file("b-root", "pair-b")
        b_changed.local_size = 2
        self.model.update_file(b_changed)
        b_version = self.model.version
        trace.record_progress_lineage(
            "lftp-poll:fedcba9876543210", "model_mutation",
            {"outcome": "mutated", "model_version": b_version},
        )

        next(stream)
        spans = trace.snapshot()["progress_lineage"]["spans"]
        a_span = next(span for span in spans if span["correlation"] == "lftp-poll:0123456789abcdef")
        b_span = next(span for span in spans if span["correlation"] == "lftp-poll:fedcba9876543210")
        self.assertEqual("scoped_stream_emit", a_span["steps"][-1]["phase"])
        self.assertEqual("model_mutation", b_span["steps"][-1]["phase"])
        stream.close()

    def test_large_multi_scope_delayed_events_link_early_and_late_range_versions(self):
        trace = BreadcrumbTraceCollector(
            lambda: True, policy={"default": "off", "rules": {"model.progress": "debug"}},
        )
        correlation = "lftp-poll:0123456789abcdef"
        for phase in ("status_submit", "status_start", "status_finish", "status_consume", "updater_decision"):
            trace.record_progress_lineage(correlation, phase, {"outcome": "ok", "source": "fresh_healthy"})
        listeners = {"pair-a": ScopedModelListener("pair-a"), "pair-b": ScopedModelListener("pair-b")}
        for global_version in range(1, 41):
            scope = "pair-a" if global_version % 2 else "pair-b"
            scope_version = (global_version + 1) // 2 if scope == "pair-a" else global_version // 2
            listeners[scope].model_version_published(
                scope_version, global_version, scope, "file-{}".format(global_version),
            )
            trace.record_progress_lineage(
                correlation, "model_mutation",
                {"outcome": "mutated", "model_version": global_version, "scope_version": scope_version},
            )
        handler = ModelApiHandler(self.controller, breadcrumb_trace=trace)
        for scope, listener in listeners.items():
            event = listener.take_next_event()
            handler._ModelApiHandler__sse(
                "scoped", "model-invalidate", event, event["model_version"], 40, scope,
                event["_origin_global_model_version"],
            )
        span = trace.snapshot()["progress_lineage"]["spans"][0]
        self.assertEqual(1, next(step for step in span["steps"] if step["phase"] == "model_mutation")["details"]["model_version_first"])
        self.assertEqual(40, next(step for step in span["steps"] if step["phase"] == "model_mutation")["details"]["model_version_last"])
        emitted = next(step for step in span["steps"] if step["phase"] == "scoped_stream_emit")
        self.assertEqual("2-4", emitted["details"]["scoped_stream_count_bucket"])
        self.assertEqual(
            ["status_submit", "status_start", "status_finish", "status_consume", "updater_decision"],
            [step["phase"] for step in span["steps"][:5]],
        )

    def test_scoped_stream_prioritizes_selected_pair_before_initial_page(self):
        self.model.add_file(self._file("root", "pair-a"))
        handler = ModelApiHandler(self.controller)
        environ: dict[str, object] = {}
        setup_testing_defaults(environ)
        environ["QUERY_STRING"] = "limit=1"
        bottle.request.bind(environ)
        bottle.response.bind()

        with patch.object(self.controller.scans, "prioritize_path_pair_scan") as prioritize:
            stream = handler._ModelApiHandler__handle_stream("pair-a")
            prioritize.assert_called_once_with("pair-a")
            next(stream)
            stream.close()

    def test_listener_bounds_reset_and_cleanup(self):
        listener = ScopedModelListener("pair-a")
        for number in range(listener._MAX_IDENTITIES + 1):
            listener.model_version_published(number + 1, number + 1, "pair-a", "file-{}".format(number))
        reset = listener.take_next_event()
        self.assertEqual("model-reset", reset["event"])
        self.assertEqual("coalesced", reset["reason"])
        listener.close()
        listener.model_version_published(999, 999, "pair-a", "ignored")
        self.assertIsNone(listener.take_next_event())

    def test_coalesced_reset_retains_origin_for_lineage_but_synthetic_reset_does_not(self):
        trace = BreadcrumbTraceCollector(
            lambda: True, policy={"default": "off", "rules": {"model.progress": "debug"}},
        )
        listener = ScopedModelListener("pair-a")
        for number in range(listener._MAX_IDENTITIES + 1):
            listener.model_version_published(number + 1, number + 1, "pair-a", "file-{}".format(number))
        event = listener.take_next_event()
        self.assertEqual(listener._MAX_IDENTITIES + 1, event["_origin_global_model_version"])
        trace.record_progress_lineage(
            "lftp-poll:0123456789abcdef", "model_mutation",
            {"outcome": "mutated", "model_version": event["_origin_global_model_version"]},
        )
        handler = ModelApiHandler(self.controller, breadcrumb_trace=trace)
        handler._ModelApiHandler__sse(
            "scoped", "model-reset", event, event["model_version"], 999, "pair-a",
            event["_origin_global_model_version"],
        )
        span = trace.snapshot()["progress_lineage"]["spans"][0]
        self.assertEqual("scoped_stream_emit", span["steps"][-1]["phase"])
        # Reconnect-generated resets have no listener origin and are refused.
        handler._ModelApiHandler__sse(
            "scoped", "model-reset", {"model_version": 1}, 1, 999, "pair-a", None,
        )
        self.assertEqual(2, len(span["steps"]))

    def test_scoped_listener_waits_until_a_matching_event(self):
        listener = ScopedModelListener("pair-a")
        timer = Timer(0.01, lambda: listener.model_version_published(1, 1, "pair-a", "file-a"))
        timer.start()
        try:
            self.assertTrue(listener.wait_for_event(1.0))
            self.assertEqual(["file-a"], listener.take_next_event()["file_ids"])
        finally:
            timer.join()
            listener.close()

    def test_summary_listener_waits_until_an_event(self):
        listener = SummaryModelListener()
        timer = Timer(0.01, lambda: listener.model_version_changed(1, "pair-a", "file-a"))
        timer.start()
        try:
            self.assertTrue(listener.wait_for_event(1.0))
            self.assertEqual(["pair-a"], listener.take_next_event()["path_pair_ids"])
        finally:
            timer.join()
            listener.close()

    def test_scoped_patch_boundary_caps_enriched_roots_at_transport_limit(self):
        roots = []
        for number in range(201):
            root = self._file("root-{:03d}".format(number), "pair-a")
            self.model.add_file(root)
            roots.append(root)
        listener = ScopedModelListener("pair-a")
        for number, root in enumerate(roots[:200]):
            listener.model_version_published(number + 1, number + 1, "pair-a", root.file_id)
        event = listener.take_next_event()
        self.assertEqual("model-invalidate", event["event"])
        updates = self.controller.get_model_root_updates("pair-a", event["file_ids"])
        self.assertEqual(200, len(updates["records"]))
        self.assertEqual(0, len(updates["removed_file_ids"]))

        listener = ScopedModelListener("pair-a")
        for number, root in enumerate(roots):
            listener.model_version_published(number + 1, number + 1, "pair-a", root.file_id)
        reset = listener.take_next_event()
        self.assertEqual("model-reset", reset["event"])

    def test_stream_reconnect_resets_and_cleanup_unregisters_listener(self):
        self.model.add_file(self._file("one", "pair-a"))
        handler = ModelApiHandler(self.controller)
        environ: dict[str, object] = {}
        setup_testing_defaults(environ)
        environ["QUERY_STRING"] = "limit=1"
        environ["HTTP_LAST_EVENT_ID"] = "1"
        bottle.request.bind(environ)
        bottle.response.bind()

        stream = handler._ModelApiHandler__handle_stream("pair-a")
        first = next(stream)
        reset = next(stream)
        self.assertIn("event: model-page", first)
        self.assertIn("event: model-reset", reset)
        self.assertIn("replay_unavailable", reset)
        self.assertEqual(1, len(self.model._Model__listeners))
        stream.close()
        self.assertEqual([], self.model._Model__listeners)

    def test_stream_emits_injectable_idle_keepalive(self):
        self.model.add_file(self._file("one", "pair-a"))
        handler = ModelApiHandler(self.controller)
        environ: dict[str, object] = {}
        setup_testing_defaults(environ)
        environ["QUERY_STRING"] = "limit=1"
        bottle.request.bind(environ)
        bottle.response.bind()

        with patch.object(ModelApiHandler, "_KEEPALIVE_INTERVAL_SECONDS", 0):
            stream = handler._ModelApiHandler__handle_stream("pair-a")
            self.assertIn("event: model-page", next(stream))
            self.assertEqual(": keepalive\n\n", next(stream))
            stream.close()

    def test_summary_stream_is_compact_coalesced_and_cleans_up(self):
        root = self._file("root", "pair-a", directory=True)
        root.add_child(self._file("not-in-summary", "pair-a"))
        self.model.add_file(root)
        handler = ModelApiHandler(self.controller)
        environ: dict[str, object] = {}
        setup_testing_defaults(environ)
        bottle.request.bind(environ)
        bottle.response.bind()

        with patch.object(ModelApiHandler, "_SUMMARY_MIN_INTERVAL_SECONDS", 0):
            stream = handler._ModelApiHandler__handle_summary_stream()
            initial = next(stream)
            self.assertIn("event: model-summary", initial)
            self.assertNotIn("not-in-summary", initial)
            updated = self._file("root", "pair-a", directory=True)
            self.model.update_file(updated)
            update = next(stream)
            self.assertIn("event: model-summary", update)
            self.assertNotIn("event: model-summary-update", update)
            self.assertNotIn('"records"', update)
            self.assertEqual(1, len(self.model._Model__listeners))
            stream.close()
            self.assertEqual([], self.model._Model__listeners)

    def test_scoped_stream_delivers_summary_and_updates_on_one_listener(self):
        self.model.add_file(self._file("root", "pair-a"))
        handler = ModelApiHandler(self.controller)
        environ: dict[str, object] = {}
        setup_testing_defaults(environ)
        environ["QUERY_STRING"] = "summary=1"
        bottle.request.bind(environ)
        bottle.response.bind()

        with patch.object(ModelApiHandler, "_SUMMARY_MIN_INTERVAL_SECONDS", 0):
            stream = handler._ModelApiHandler__handle_stream("pair-a")
            try:
                self.assertIn("event: model-page", next(stream))
                summary = next(stream)
                self.assertIn("event: model-summary", summary)
                self.assertNotIn("id:", summary.splitlines()[0])
                self.assertNotIn('"records"', summary)
                listener, = self.model._Model__listeners
                listener.model_summary_changed()
                self.assertIn("event: model-summary", next(stream))

                self.model.add_file(self._file("new", "pair-a"))
                self.assertIn("event: model-invalidate", next(stream))
                self.assertIn("event: model-summary", next(stream))
            finally:
                stream.close()
        self.assertEqual([], self.model._Model__listeners)

    def test_summary_stream_emits_injectable_keepalive(self):
        handler = ModelApiHandler(self.controller)
        environ: dict[str, object] = {}
        setup_testing_defaults(environ)
        bottle.request.bind(environ)
        bottle.response.bind()
        with patch.object(ModelApiHandler, "_KEEPALIVE_INTERVAL_SECONDS", 0):
            stream = handler._ModelApiHandler__handle_summary_stream()
            self.assertIn("event: model-summary", next(stream))
            self.assertEqual(": keepalive\n\n", next(stream))
            stream.close()

    def test_summary_cache_bounds_burst_recomputation(self):
        self.model.add_file(self._file("one", "pair-a"))
        initial = self.controller.get_model_summary()
        with patch.object(Model, "iter_file_items", side_effect=AssertionError("summary rescan")):
            for _ in range(10):
                snapshot = self.controller.get_model_summary(max_age_seconds=0.5)
                self.assertEqual(initial, snapshot)
                self.assertIsNot(initial, snapshot)

    def test_summary_snapshot_subscription_delivers_publication_during_aggregation(self):
        self.model.add_file(self._file("one", "pair-a"))
        version = self.model.version
        handler = ModelApiHandler(self.controller)
        environ = {}
        setup_testing_defaults(environ)
        bottle.request.bind(environ)
        bottle.response.bind()
        stream = handler._ModelApiHandler__handle_summary_stream()
        lock = self.controller._Controller__model_lock
        capture_entered, release_capture = threading.Event(), threading.Event()
        render_entered, release_render = threading.Event(), threading.Event()
        publisher_blocked = threading.Event()
        iter_file_items = self.model.iter_file_items
        aggregate = ModelSummary.aggregate

        def held_capture():
            capture_entered.set()
            self.assertTrue(release_capture.wait(5))
            return iter_file_items()

        def held_aggregate(summary, inputs):
            if inputs.key.model_version == version:
                render_entered.set()
                self.assertTrue(release_render.wait(5))
            return aggregate(summary, inputs)

        def publish():
            acquired = lock.acquire(blocking=False)
            if acquired:
                lock.release()
            self.assertFalse(acquired)
            publisher_blocked.set()
            with lock:
                updated = self._file("one", "pair-a")
                updated.state = ModelFile.State.DOWNLOADING
                self.model.update_file(updated)

        with (
            patch.object(self.model, "iter_file_items", side_effect=held_capture),
            patch.object(ModelSummary, "aggregate", held_aggregate),
            patch.object(ModelApiHandler, "_SUMMARY_MIN_INTERVAL_SECONDS", 0),
            ThreadPoolExecutor(max_workers=2) as pool,
        ):
            snapshot = pool.submit(next, stream)
            try:
                self.assertTrue(capture_entered.wait(2))
                publication = pool.submit(publish)
                self.assertTrue(publisher_blocked.wait(2))
                release_capture.set()
                self.assertTrue(render_entered.wait(2))
                publication.result(timeout=2)
                self.assertFalse(snapshot.done())
                newer = pool.submit(self.controller.get_model_summary, max_age_seconds=60).result(timeout=2)
                self.assertGreater(newer["model_version"], version)
                self.assertEqual(1, newer["path_pairs"][0]["active_count"])
            finally:
                release_capture.set()
                release_render.set()
            try:
                initial = json.loads(snapshot.result(timeout=2).split("data: ", 1)[1])
                update = json.loads(next(stream).split("data: ", 1)[1])
            finally:
                stream.close()
        self.assertEqual(version, initial["model_version"])
        self.assertEqual(0, initial["path_pairs"][0]["active_count"])
        self.assertEqual(newer, update)
        self.assertEqual(newer, self.controller.get_model_summary(max_age_seconds=60))
        self.assertEqual([], self.model._Model__listeners)

    def test_summary_pending_move_capture_is_immutable_and_old_capture_cannot_refresh_cache(self):
        root = self._file("moving", "pair-a")
        root.state = ModelFile.State.DOWNLOADED
        root.complete_local_coverage = True
        self.model.add_file(root)
        render_entered, release_render = threading.Event(), threading.Event()
        aggregate = ModelSummary.aggregate

        def hold_first(summary, inputs):
            if not render_entered.is_set():
                render_entered.set()
                self.assertTrue(release_render.wait(4))
            return aggregate(summary, inputs)

        with patch.object(ModelSummary, "aggregate", hold_first), ThreadPoolExecutor(max_workers=1) as pool:
            delayed = pool.submit(self.controller.get_model_summary)
            try:
                self.assertTrue(render_entered.wait(2))
                with self.controller._Controller__model_lock:
                    self.model.retain_unpublished_move_pending(root.file_id, True)
            finally:
                release_render.set()
            old = delayed.result(timeout=2)
        current = self.controller.get_model_summary(max_age_seconds=60)
        self.assertEqual(old["model_version"], current["model_version"])
        self.assertEqual({"downloaded": 1}, old["path_pairs"][0]["visible_state_counts"])
        self.assertEqual({"moving": 1}, current["path_pairs"][0]["visible_state_counts"])

    def test_initial_summary_stream_releases_subscription_on_aggregation_failure(self):
        handler = ModelApiHandler(self.controller)
        environ = {}
        setup_testing_defaults(environ)
        bottle.request.bind(environ)
        bottle.response.bind()
        stream = handler._ModelApiHandler__handle_summary_stream()
        stream.close()
        self.assertEqual([], self.model._Model__listeners)

        with patch.object(ModelSummary, "aggregate", side_effect=RuntimeError("aggregation failed")):
            stream = handler._ModelApiHandler__handle_summary_stream()
            with self.assertRaisesRegex(RuntimeError, "aggregation failed"):
                next(stream)
        self.assertEqual([], self.model._Model__listeners)

    def test_initial_summary_stream_releases_subscription_if_shutdown_during_aggregation(self):
        handler = ModelApiHandler(self.controller)
        environ = {}
        setup_testing_defaults(environ)
        bottle.request.bind(environ)
        bottle.response.bind()
        shutdown = StreamShutdown()
        stream = handler._ModelApiHandler__handle_summary_stream(shutdown)
        entered, release = threading.Event(), threading.Event()
        aggregate = ModelSummary.aggregate

        def held_aggregate(summary, inputs):
            entered.set()
            self.assertTrue(release.wait(4))
            return aggregate(summary, inputs)

        with patch.object(ModelSummary, "aggregate", held_aggregate), ThreadPoolExecutor(max_workers=1) as pool:
            response = pool.submit(next, stream, None)
            try:
                self.assertTrue(entered.wait(2))
                self.assertEqual(1, shutdown.stop())
            finally:
                release.set()
            self.assertIsNone(response.result(timeout=2))
        self.assertEqual([], self.model._Model__listeners)
        self.assertEqual(0, shutdown.stop())

    def test_summary_reuses_indexed_identity_and_reads_live_unpublished_move(self):
        root = self._file("moving", "pair-a")
        root.state = ModelFile.State.DOWNLOADED
        root.complete_local_coverage = True
        self.model.add_file(root)
        file_id, version = root.file_id, self.model.version
        published = self.model.published_file(file_id)
        self.assertIsNotNone(published)
        self.assertFalse(published.final_move_pending)
        initial = self.controller.get_model_summary()

        self.model.retain_unpublished_move_pending(file_id, True)
        self.assertIs(published, self.model.published_file(file_id))
        with patch.object(ModelFile, "build_file_id", wraps=ModelFile.build_file_id) as build_id:
            moving = self.controller.get_model_summary()
        build_id.assert_not_called()
        self.assertEqual(version, moving["model_version"])
        self.assertEqual({"downloaded": 1}, initial["path_pairs"][0]["visible_state_counts"])
        self.assertEqual({"moving": 1}, moving["path_pairs"][0]["visible_state_counts"])

    def test_summary_stream_update_rebuilds_version_keyed_cache_after_one_mutation(self):
        initial_file = self._file("one", "pair-a")
        self.model.add_file(initial_file)
        cached = self.controller.get_model_summary()
        handler = ModelApiHandler(self.controller)
        environ: dict[str, object] = {}
        setup_testing_defaults(environ)
        bottle.request.bind(environ)
        bottle.response.bind()
        with patch.object(ModelApiHandler, "_SUMMARY_MIN_INTERVAL_SECONDS", 0):
            stream = handler._ModelApiHandler__handle_summary_stream()
            initial = json.loads(next(stream).split("data: ", 1)[1])
            changed = self._file("one", "pair-a")
            changed.state = ModelFile.State.DOWNLOADING
            self.model.update_file(changed)
            immediate = self.controller.get_model_summary(max_age_seconds=0.5)
            self.assertGreater(immediate["model_version"], cached["model_version"])
            update = json.loads(next(stream).split("data: ", 1)[1])
            self.assertGreater(update["model_version"], initial["model_version"])
            self.assertEqual(1, update["path_pairs"][0]["active_count"])
            stream.close()

    def test_invalid_cursor_is_explicit_and_does_not_register_listener(self):
        response = self.client.get(
            "/server/model/v1/pairs/pair-a/roots?cursor=malformed", expect_errors=True
        )
        self.assertEqual(400, response.status_int)
        self.assertEqual([], self.model._Model__listeners)

    def test_cursor_from_another_scope_requires_recoverable_reset(self):
        self.model.add_file(self._file("a", "pair-a"))
        self.model.add_file(self._file("b", "pair-a"))
        self.model.add_file(self._file("c", "pair-b"))
        self.model.add_file(self._file("d", "pair-b"))
        cursor = self.client.get("/server/model/v1/pairs/pair-a/roots?limit=1").json["next_cursor"]
        response = self.client.get(
            "/server/model/v1/pairs/pair-b/roots?limit=1&cursor={}".format(cursor),
            expect_errors=True,
        )
        self.assertEqual(409, response.status_int)
        self.assertEqual("cursor_reset_required", response.json["error"])

    def test_summary_has_no_file_records_or_children(self):
        root = self._file("root", "pair-a", directory=True)
        root.add_child(self._file("hidden-child", "pair-a"))
        root.path_pair_name = "Pair A"
        root.remote_size = 100
        root.local_size = 20
        root.transferred_size = 40
        root.downloading_speed = 5
        root.eta = 12
        root.state = ModelFile.State.DOWNLOADING
        self.model.add_file(root)

        summary = self.client.get("/server/model/v1/summary").json
        encoded = json.dumps(summary)
        self.assertNotIn("children", encoded)
        self.assertNotIn("hidden-child", encoded)
        self.assertEqual(1, summary["path_pairs"][0]["root_count"])
        path_pair = summary["path_pairs"][0]
        self.assertIn("transferred_size", path_pair)
        self.assertIn("downloading_speed", path_pair)
        self.assertIn("remaining_bytes", path_pair)
        self.assertIn("active_eta_seconds_max", path_pair)
        self.assertEqual("Pair A", path_pair["path_pair_name"])
        self.assertEqual(100, path_pair["remote_size"])
        self.assertEqual(40, path_pair["local_size"])
        self.assertEqual(40, path_pair["transferred_size"])
        self.assertEqual(5, path_pair["downloading_speed"])
        self.assertEqual(60, path_pair["remaining_bytes"])
        self.assertEqual(12, path_pair["active_eta_seconds_max"])
        self.assertEqual(1, path_pair["active_count"])

    def test_summary_exposes_scan_owned_local_inventory_without_walking_the_model_tree(self):
        root = SystemFile("sample-directory", 0, is_dir=True)
        root.path_pair_id = "pair-a"
        nested = SystemFile("nested", 0, is_dir=True)
        nested.add_child(SystemFile("first-file", 7))
        root.add_child(nested)
        standalone = SystemFile("second-file", 11)
        standalone.path_pair_id = "pair-a"
        builder = ModelBuilder()
        builder.set_local_files([root, standalone])
        builder.record_local_inventory_completion({"pair-a"})
        self.controller._Controller__model_builder = builder

        summary = self.client.get("/server/model/v1/summary").json["path_pairs"][0]
        self.assertEqual(2, summary["local_library_file_count"])
        self.assertEqual(18, summary["local_library_size"])
        self.assertEqual("up_to_date", summary["local_library_state"])

        builder.observe_local_scan_result({"pair-a"}, set(), set(), False)
        scanning = self.client.get("/server/model/v1/summary").json["path_pairs"][0]
        self.assertEqual(2, scanning["local_library_file_count"])
        self.assertEqual(18, scanning["local_library_size"])
        self.assertEqual("scanning", scanning["local_library_state"])

        builder.observe_local_scan_result({"pair-a"}, set(), {"pair-a"}, True,
                                          recoverable_failure_path_pair_ids={"pair-a"})
        retrying = self.client.get("/server/model/v1/summary").json["path_pairs"][0]
        self.assertEqual(2, retrying["local_library_file_count"])
        self.assertEqual(18, retrying["local_library_size"])
        self.assertEqual("scanning", retrying["local_library_state"])

        # Failed results without recoverable retry ownership remain stale.
        builder.observe_local_scan_result(
            {"pair-a"}, set(), {"pair-a"}, True,
            terminal_failure_path_pair_ids={"pair-a"},
        )
        stale = self.client.get("/server/model/v1/summary").json["path_pairs"][0]
        self.assertEqual("stale", stale["local_library_state"])

        # A retry/progress observation cannot turn failed evidence into a
        # healthy-looking scan; only an authoritative completion can.
        builder.observe_local_scan_result({"pair-a"}, set(), set(), False)
        stale_after_progress = self.client.get("/server/model/v1/summary").json["path_pairs"][0]
        self.assertEqual("stale", stale_after_progress["local_library_state"])
        builder.record_local_inventory_completion({"pair-a"})
        recovered = self.client.get("/server/model/v1/summary").json["path_pairs"][0]
        self.assertEqual("up_to_date", recovered["local_library_state"])

    def test_concrete_multi_pair_local_scan_failure_marks_each_scope_stale(self):
        builder = ModelBuilder()
        for pair_id, size in (("pair-a", 7), ("pair-b", 11)):
            file = SystemFile("file-{}".format(pair_id), size)
            file.path_pair_id = pair_id
            builder.set_local_files(list(builder.local_source_roots_snapshot()) + [file])
        builder.record_local_inventory_completion({"pair-a", "pair-b"})

        builder.observe_local_scan_result(
            {"pair-a", "pair-b"}, set(), {"pair-a", "pair-b"}, True,
            {"pair-a", "pair-b"},
        )
        _, inventory = builder.local_library_inventory_snapshot()
        self.assertEqual("stale", inventory["pair-a"].state)
        self.assertEqual("stale", inventory["pair-b"].state)
        self.assertEqual(7, inventory["pair-a"].size)
        self.assertEqual(11, inventory["pair-b"].size)

    def test_concrete_mixed_recoverable_failure_marks_only_uncompleted_scopes_scanning(self):
        builder = ModelBuilder()
        for pair_id, size in (("pair-a", 7), ("pair-b", 11)):
            file = SystemFile("file-{}".format(pair_id), size)
            file.path_pair_id = pair_id
            builder.set_local_files(list(builder.local_source_roots_snapshot()) + [file])
        builder.record_local_inventory_completion({"pair-a", "pair-b"})

        # Accumulator-normalized evidence completed pair-a and retained a
        # recoverable retry classification for pair-b.
        builder.observe_local_scan_result(
            {"pair-a"}, {"pair-a"}, {"pair-b"}, False, {"pair-a", "pair-b"}, {"pair-b"},
        )
        builder.record_local_inventory_completion({"pair-a"})
        _, inventory = builder.local_library_inventory_snapshot()

        self.assertEqual((1, 7, "up_to_date"), (
            inventory["pair-a"].file_count, inventory["pair-a"].size, inventory["pair-a"].state,
        ))
        self.assertEqual((1, 11, "scanning"), (
            inventory["pair-b"].file_count, inventory["pair-b"].size, inventory["pair-b"].state,
        ))
        self.assertNotIn(None, inventory)

    def test_concrete_mixed_terminal_failure_marks_only_uncompleted_scopes_stale(self):
        builder = ModelBuilder()
        for pair_id, size in (("pair-a", 7), ("pair-b", 11)):
            file = SystemFile("file-{}".format(pair_id), size)
            file.path_pair_id = pair_id
            builder.set_local_files(list(builder.local_source_roots_snapshot()) + [file])
        builder.record_local_inventory_completion({"pair-a", "pair-b"})

        builder.observe_local_scan_result(
            {"pair-a"}, {"pair-a"}, {"pair-b"}, False, {"pair-a", "pair-b"}, set(),
            {"pair-b"},
        )
        builder.record_local_inventory_completion({"pair-a"})
        _, inventory = builder.local_library_inventory_snapshot()

        self.assertEqual("up_to_date", inventory["pair-a"].state)
        self.assertEqual((1, 11, "stale"), (
            inventory["pair-b"].file_count, inventory["pair-b"].size, inventory["pair-b"].state,
        ))
        self.assertNotIn(None, inventory)

    def test_summary_bytes_and_speed_match_legacy_path_pair_card(self):
        downloading = self._file("down", "pair-a")
        downloading.state = ModelFile.State.DOWNLOADING
        downloading.remote_size = 100
        downloading.transferred_size = None
        downloading.local_size = 35
        downloading.display_size_total = 160
        downloading.display_transferred_size = 70
        downloading.downloading_speed = 7
        complete = self._file("complete", "pair-a")
        complete.state = ModelFile.State.DOWNLOADED
        complete.remote_size = 10
        complete.transferred_size = 99  # clamped to remote size
        complete.complete_local_coverage = True
        zero_remote = self._file("zero", "pair-a")
        zero_remote.state = ModelFile.State.EXTRACTED
        zero_remote.remote_size = 0
        zero_remote.local_size = 999
        zero_remote.downloading_speed = 100
        queued = self._file("queued", "pair-a")
        queued.state = ModelFile.State.QUEUED
        queued.remote_size = 0
        for file in (downloading, complete, zero_remote, queued):
            self.model.add_file(file)
        summary = self.client.get("/server/model/v1/summary").json["path_pairs"][0]
        self.assertEqual(170, summary["remote_size"])
        self.assertEqual(80, summary["transferred_size"])
        self.assertEqual(80, summary["local_size"])
        self.assertEqual(7, summary["downloading_speed"])
        self.assertEqual(1, summary["active_count"])
        self.assertEqual(1, summary["queued_count"])
        self.assertEqual(2, summary["completed_count"])

    def test_page_record_keeps_raw_and_display_progress_separate(self):
        file = self._file("sample", "pair-a")
        file.remote_size = 40
        file.transferred_size = 10
        file.display_size_total = 100
        file.display_transferred_size = 70

        record = Controller._model_file_page_record(file)

        self.assertEqual((40, 10), (record["remote_size"], record["transferred_size"]))
        self.assertEqual((100, 70), (
            record["display_size_total"], record["display_transferred_size"],
        ))
        self.assertFalse(record["explicitly_stopped"])
        self.assertFalse(record["complete_local_coverage"])
        self.assertFalse(record["final_move_pending"])

    def test_final_move_pending_is_visible_only_for_complete_eligible_roots(self):
        moving_default = self._file("moving-default", "pair-a")
        moving_default.remote_has_transferable_content = True
        moving_default.complete_local_coverage = True
        moving_default.final_move_pending = True
        self.assertEqual("moving", Controller._model_record_visible_state(moving_default))

        moving_downloaded = self._file("moving-downloaded", "pair-a")
        moving_downloaded.state = ModelFile.State.DOWNLOADED
        moving_downloaded.complete_local_coverage = True
        moving_downloaded.final_move_pending = True
        self.assertEqual("moving", Controller._model_record_visible_state(moving_downloaded))

        moving_downloading = self._file("moving-downloading", "pair-a")
        moving_downloading.state = ModelFile.State.DOWNLOADING
        moving_downloading.complete_local_coverage = True
        moving_downloading.final_move_pending = True
        self.assertEqual("moving", Controller._model_record_visible_state(moving_downloading))

        stopped = self._file("stopped-moving", "pair-a")
        stopped.state = ModelFile.State.DOWNLOADED
        stopped.complete_local_coverage = True
        stopped.explicitly_stopped = True
        stopped.final_move_pending = True
        self.assertEqual("stopped", Controller._model_record_visible_state(stopped))

        failed = self._file("failed-moving", "pair-a")
        failed.state = ModelFile.State.MOVE_FAILED
        failed.complete_local_coverage = True
        failed.final_move_pending = True
        self.assertEqual("move_failed", Controller._model_record_visible_state(failed))

        partial = self._file("partial-moving", "pair-a")
        partial.remote_size = 100
        partial.transferred_size = 90
        partial.complete_local_coverage = False
        partial.final_move_pending = True
        self.assertEqual("stopped", Controller._model_record_visible_state(partial))

    def test_scoped_page_resolves_immutable_active_progress_overlay(self):
        file = self._file("sample", "pair-a")
        file.remote_size = 100
        file.state = ModelFile.State.DOWNLOADING
        file.is_stoppable = True
        self.model.add_file(file)
        changed, outcome = self.model.publish_active_lftp_root_counters(
            {file.file_id: ActiveProgressOverlay(25, 25, 10, 8)},
            {file.file_id: (1, "get")}, lambda _: True,
        )
        self.assertEqual(({file.file_id}, "accepted"), (changed, outcome))

        page = self.client.get("/server/model/v1/pairs/pair-a/roots").json

        self.assertEqual("downloading", page["records"][0]["state"])
        self.assertEqual(25, page["records"][0]["download_progress"])
        self.assertEqual(25, page["records"][0]["transferred_size"])
        self.assertTrue(page["records"][0]["is_stoppable"])
        self.assertIsNone(self.model.get_file(file.file_id).transferred_size)
        summary = self.client.get("/server/model/v1/summary").json["path_pairs"][0]
        self.assertEqual(25, summary["transferred_size"])
        self.assertEqual(10, summary["downloading_speed"])
        self.assertEqual(1, summary["active_count"])
        listener = MagicMock()
        self.model.add_listener(listener)
        before_clear_version = self.model.version
        self.model.replace_active_progress_overlays({}, {file.file_id})
        self.assertIsNone(self.model.active_progress_overlay(file.file_id))
        self.assertEqual(before_clear_version + 1, self.model.version)
        listener.model_version_published.assert_called_once_with(
            self.model.scope_version("pair-a"), self.model.version, "pair-a", file.file_id,
        )
        # A normal lifecycle publication owns the root again and cannot retain
        # a former running projection.
        self.model.update_file(file)
        self.assertIsNone(self.model.active_progress_overlay(file.file_id))

    def test_clearing_multi_root_projection_publishes_each_base_root(self):
        first = self._file("first", "pair-a")
        second = self._file("second", "pair-a")
        for file in (first, second):
            file.remote_size = 100
            file.state = ModelFile.State.DOWNLOADING
            self.model.add_file(file)
        self.model.replace_active_progress_overlays(
            {
                first.file_id: ActiveProgressOverlay(25, 25, 10, 8),
                second.file_id: ActiveProgressOverlay(30, 30, 11, 7),
            },
            {first.file_id, second.file_id},
        )
        listener = MagicMock()
        self.model.add_listener(listener)
        before_version = self.model.version

        self.model.clear_active_progress_overlays()

        self.assertEqual({}, self.model.active_progress_overlays_snapshot())
        self.assertEqual(before_version + 2, self.model.version)
        self.assertEqual(2, listener.model_version_published.call_count)
        published_ids = {call.args[3] for call in listener.model_version_published.call_args_list}
        self.assertEqual({first.file_id, second.file_id}, published_ids)

    def test_visible_state_uses_display_union_then_raw_progress_fallback(self):
        mixed = self._file("mixed", "pair-a")
        mixed.remote_size = 40
        mixed.transferred_size = 0
        mixed.display_size_total = 100
        mixed.display_transferred_size = 60
        mixed.remote_has_transferable_content = True
        self.assertEqual("stopped", Controller._model_record_visible_state(mixed))

        raw = self._file("raw", "pair-a")
        raw.remote_size = 40
        raw.transferred_size = 10
        raw.remote_has_transferable_content = True
        self.assertEqual("stopped", Controller._model_record_visible_state(raw))

    def test_visible_state_requires_physical_completion_and_stop_authority_is_preserved(self):
        vectors = [
            (100, 100, 100, 100, True, False, "downloaded"),
            (40, 40, 100, 100, False, False, "stopped"),  # full bytes without physical proof
            (40, 40, 100, 100, True, False, "downloaded"),  # mixed root physical proof
            (40, 10, 100, 100, False, False, "stopped"),  # display complete cannot replace incomplete proof
            (100, 100, 100, 100, True, True, "stopped"),  # persisted stop authority wins
        ]
        for raw_total, raw_transferred, display_total, display_transferred, complete_local_coverage, explicitly_stopped, expected in vectors:
            with self.subTest(raw_total=raw_total, raw_transferred=raw_transferred,
                              explicitly_stopped=explicitly_stopped):
                complete = self._file("complete", "pair-a")
                complete.remote_size = raw_total
                complete.transferred_size = raw_transferred
                complete.display_size_total = display_total
                complete.display_transferred_size = display_transferred
                complete.remote_has_transferable_content = True
                complete.complete_local_coverage = complete_local_coverage
                complete.explicitly_stopped = explicitly_stopped
                self.assertEqual(expected, Controller._model_record_visible_state(complete))

        zero_display_only = self._file("zero-display-only", "pair-a", directory=True)
        zero_display_only.remote_size = 0
        zero_display_only.transferred_size = 0
        zero_display_only.display_size_total = 60
        zero_display_only.display_transferred_size = 60
        zero_display_only.remote_has_transferable_content = True
        zero_display_only.complete_local_coverage = False
        self.assertNotEqual("downloaded", Controller._model_record_visible_state(zero_display_only))

        complete_directory = self._file("complete-directory", "pair-a", directory=True)
        complete_directory.remote_size = 40
        complete_directory.transferred_size = 0
        complete_directory.display_size_total = 100
        complete_directory.display_transferred_size = 100
        complete_directory.remote_has_transferable_content = True
        complete_directory.complete_local_coverage = True
        self.assertEqual("downloaded", Controller._model_record_visible_state(complete_directory))

    def test_visible_state_preserves_terminal_downloaded_unless_explicitly_stopped(self):
        downloaded = self._file("downloaded", "pair-a")
        downloaded.state = ModelFile.State.DOWNLOADED
        downloaded.remote_has_transferable_content = True
        self.assertFalse(downloaded.complete_local_coverage)
        self.assertEqual("downloaded", Controller._model_record_visible_state(downloaded))

        stopped = self._file("stopped-downloaded", "pair-a")
        stopped.state = ModelFile.State.DOWNLOADED
        stopped.remote_has_transferable_content = True
        stopped.explicitly_stopped = True
        self.assertEqual("stopped", Controller._model_record_visible_state(stopped))

        moved = self._file("moved", "pair-a")
        moved.state = ModelFile.State.DOWNLOADED
        moved.remote_has_transferable_content = True
        moved.explicitly_stopped = True
        moved.final_move_succeeded = True
        self.assertEqual("stopped", Controller._model_record_visible_state(moved))

        extracted = self._file("extracted", "pair-a")
        extracted.state = ModelFile.State.EXTRACTED
        extracted.explicitly_stopped = True
        self.assertEqual("extracted", Controller._model_record_visible_state(extracted))

    def test_visible_state_leaves_untouched_default_without_progress(self):
        untouched = self._file("untouched", "pair-a")
        untouched.remote_size = 100
        untouched.transferred_size = 0
        untouched.remote_has_transferable_content = True
        self.assertEqual("default", Controller._model_record_visible_state(untouched))

    def test_visible_state_keeps_default_partial_progress_stopped(self):
        partial = self._file("partial", "pair-a")
        partial.remote_size = 100
        partial.transferred_size = 40
        partial.display_size_total = 100
        partial.display_transferred_size = 60
        partial.remote_has_transferable_content = True
        partial.complete_local_coverage = False
        self.assertEqual("stopped", Controller._model_record_visible_state(partial))

    def test_summary_card_counts_and_visible_states_match_view_contract(self):
        downloading = self._file("downloading", "pair-a")
        downloading.state = ModelFile.State.DOWNLOADING
        extracting = self._file("extracting", "pair-a")
        extracting.state = ModelFile.State.EXTRACTING
        downloaded = self._file("downloaded", "pair-a")
        downloaded.state = ModelFile.State.DOWNLOADED
        downloaded.complete_local_coverage = True
        downloaded.final_move_succeeded = True
        complete_default = self._file("complete-default", "pair-a")
        complete_default.remote_size = 100
        complete_default.transferred_size = 100
        complete_default.display_size_total = 100
        complete_default.display_transferred_size = 100
        complete_default.remote_has_transferable_content = True
        complete_default.complete_local_coverage = True
        moving = self._file("moving", "pair-a")
        moving.state = ModelFile.State.DOWNLOADED
        moving.complete_local_coverage = True
        moving.final_move_pending = True
        stopped_complete = self._file("stopped-complete", "pair-a")
        stopped_complete.remote_size = 100
        stopped_complete.transferred_size = 100
        stopped_complete.display_size_total = 100
        stopped_complete.display_transferred_size = 100
        stopped_complete.remote_has_transferable_content = True
        stopped_complete.explicitly_stopped = True
        unproven_complete = self._file("unproven-complete", "pair-a")
        unproven_complete.remote_size = 100
        unproven_complete.transferred_size = 100
        unproven_complete.display_size_total = 100
        unproven_complete.display_transferred_size = 100
        unproven_complete.remote_has_transferable_content = True
        unproven_complete.complete_local_coverage = False
        extracted = self._file("extracted", "pair-a")
        extracted.state = ModelFile.State.EXTRACTED
        validated = self._file("validated", "pair-a")
        validated.state = ModelFile.State.VALIDATED
        stopped = self._file("stopped", "pair-a")
        stopped.remote_size = 100
        stopped.transferred_size = 1
        stopped.remote_has_transferable_content = True
        local_only = self._file("local", "pair-a")
        local_only.local_present = True
        for file in (downloading, extracting, downloaded, complete_default, moving, stopped_complete,
                     unproven_complete,
                     extracted, validated, stopped, local_only):
            self.model.add_file(file)
        summary = self.client.get("/server/model/v1/summary").json["path_pairs"][0]
        self.assertEqual(2, summary["active_count"])
        self.assertEqual(3, summary["completed_count"])
        self.assertNotIn("move_succeeded", summary["visible_state_counts"])
        self.assertEqual(2, summary["visible_state_counts"]["downloaded"])
        self.assertEqual(1, summary["visible_state_counts"]["moving"])
        self.assertEqual(3, summary["visible_state_counts"]["stopped"])
        self.assertEqual(1, summary["visible_state_counts"]["local_only"])

    def test_summary_excludes_explicit_stop_from_ordinary_downloaded_completion(self):
        downloaded = self._file("downloaded-terminal", "pair-a")
        downloaded.state = ModelFile.State.DOWNLOADED
        downloaded.complete_local_coverage = True
        downloaded.explicitly_stopped = True
        extracted = self._file("extracted-terminal", "pair-a")
        extracted.state = ModelFile.State.EXTRACTED
        extracted.explicitly_stopped = True
        self.model.add_file(downloaded)
        self.model.add_file(extracted)

        summary = self.client.get("/server/model/v1/summary").json["path_pairs"][0]

        self.assertEqual(1, summary["completed_count"])
        self.assertEqual(0, summary["visible_state_counts"].get("downloaded", 0))
        self.assertEqual(1, summary["visible_state_counts"]["stopped"])
        self.assertEqual(1, summary["visible_state_counts"]["extracted"])
