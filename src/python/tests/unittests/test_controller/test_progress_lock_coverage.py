"""Exercise the controller writer, serial status executor and live admin projection."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import sys
from threading import Event
from unittest.mock import MagicMock, patch

import pytest
from webtest import TestApp as Client

from common import Config, PerformanceDiagnosticsCollector
from controller.observed_lock import ObservedLock, command_queue
from tests.unittests.test_controller.test_default_mirror_handoff import _default_mirror_controller
from tests.unittests.test_controller.test_deferred_regular_handoff import _running
from web.auth_store import ApiKeyStore
from web.handler.performance_diagnostics import PerformanceDiagnosticsHandler
from web.web_app import WebApp


def _reader(owner, metrics):
    context = MagicMock()
    context.config = Config()
    context.args.html_path = "/tmp"
    context.performance_diagnostics = metrics
    context.breadcrumb_trace = None
    auth = ApiKeyStore()
    token = auth.create_api_key("test", ["admin"])["secret"]
    app = WebApp(context, owner, auth_store=auth)
    PerformanceDiagnosticsHandler(context, owner).add_routes(app)
    client = Client(app, extra_environ={"HTTP_AUTHORIZATION": "Bearer " + token})
    return lambda: client.get("/server/admin/performance-diagnostics/v1").json


@pytest.mark.skipif(sys.platform != "linux", reason="requires native scanner runtime")
@pytest.mark.parametrize("target", [
    "transfer_settings", "path_refresh", "move_reservations", "command_queue", "status_start",
    "scanner_admission_remote", "disjoint",
])
def test_held_control_identifies_the_actual_wait_before_status_publication(tmp_path, target):
    metrics = PerformanceDiagnosticsCollector(lambda: True)
    metrics.duration_generation()
    with _default_mirror_controller(tmp_path, diagnostics=metrics) as fixture, patch(
        "controller.lftp_status_intake.accepted_status_poll_deadline", return_value=datetime.max,
    ):
        owner, remote, _, _, active, local, sources, poll, _ = fixture
        peer = _running(2, 60)
        (remote / peer.name).write_bytes(b"z" * 100)
        for process in active, local, sources:
            process._ScannerProcess__run_inline_scan()
        poll([])
        # Remote updates stage accepted fingerprints under scan admission
        # before polling. The relocation mutex is a disjoint control.
        sources._ScannerProcess__run_inline_scan()
        report = _reader(owner, metrics)
        history = owner.lock_observations
        native = owner._Controller__lftp_owner
        lock = {
            "transfer_settings": owner._transfer_settings.lock,
            "path_refresh": owner._path_pair_refresh.lock,
            "move_reservations": owner._move_attempts.lock,
            "command_queue": owner._Controller__command_queue.mutex,
            "status_start": native._start_fence,
            "scanner_admission_remote": sources.root_scan_admission_lock,
            "disjoint": owner._pair_work._reservations,
        }[target]
        entered = Event()
        start = history.start

        def observe(name, site, holder, blocking):
            waiting = start(name, site, holder, blocking)
            if name == target and blocking:
                entered.set()
            return waiting

        with patch.object(history, "start", side_effect=observe), ThreadPoolExecutor(1) as pool:
            with lock:
                future = pool.submit(poll, [peer])
                if target == "disjoint":
                    future.result(3)
                else:
                    assert entered.wait(2)
                    during = report()["controller_locks"]
                    assert not future.done()
                    wait, = [w for w in during["waits"] if w["sequence"] in during["active_wait_sequences"]]
                    assert wait["lock"] == target and wait["result"] == "waiting"
                    if target == "scanner_admission_remote":
                        assert target not in during["holds"]
                        assert "set_accepted_root_fingerprints" in wait["site"]
                    else:
                        assert wait["initial_owner"] == during["holds"][target]
                    assert "test_held_control" in wait["initial_owner"]["site"]
                    assert "Queue." not in wait["site"] and "Condition." not in wait["site"]
            future.result(3)
        data = report()
        polls = data["peer_placement"]["native_polls"]
        assert [p["rows"] for p in polls] == [0, 1]
        assert native.status_future is None
        locks = data["controller_locks"]
        assert not locks["active_wait_sequences"]
        row = locks["progress"][-1]
        assert row["accepted_ns"] == polls[-1]["accepted_ns"]
        assert row["worker_dispatch_us"] >= 0
        assert row["ready_to_harvest_us"] == row["ready_to_harvest_wait_us"] + row["handoff_unattributed_us"]
        if target == "disjoint":
            assert row["ready_to_harvest_wait_sequences"] == row["worker_fence_wait_sequences"] == []
            return
        completed, = [w for w in locks["waits"] if w["sequence"] == wait["sequence"]]
        assert completed["result"] == "acquired" and completed["wait_us"] > 0
        assert completed["initial_owner"]["end_ns"] is not None
        if target == "status_start":
            assert completed["role"] == "status_worker" and completed["writer_turn_ns"] is None
            assert completed["submitted_ns"] == polls[-1]["submitted_ns"]
            assert row["worker_fence_wait_sequences"] == [completed["sequence"]]
            assert row["worker_fence_us"] >= row["worker_fence_wait_us"] == completed["wait_us"]
            assert row["ready_to_harvest_wait_us"] == 0
        else:
            assert completed["role"] == "writer"
            assert row["ready_to_harvest_wait_sequences"] == [completed["sequence"]]
            assert row["ready_to_harvest_wait_us"] == completed["wait_us"]
            assert row["worker_fence_wait_us"] == 0
            if target in ("transfer_settings", "command_queue"):
                assert row["handoff_probes"] >= 1


@pytest.mark.skipif(sys.platform != "linux", reason="requires native scanner runtime")
def test_serial_executor_backlog_is_visible_without_claiming_a_lock_wait(tmp_path):
    metrics = PerformanceDiagnosticsCollector(lambda: True)
    metrics.duration_generation()
    with _default_mirror_controller(tmp_path, diagnostics=metrics) as fixture, patch(
        "controller.lftp_status_intake.accepted_status_poll_deadline", return_value=datetime.max,
    ):
        owner, _, _, _, active, local, sources, poll, _ = fixture
        for process in active, local, sources:
            process._ScannerProcess__run_inline_scan()
        poll([])
        report = _reader(owner, metrics)
        native = owner._Controller__lftp_owner
        entered, release, submitted = Event(), Event(), Event()

        def earlier_work():
            entered.set()
            assert release.wait(3)

        submit = native.submit

        def observe(*args, **kwargs):
            accepted = submit(*args, **kwargs)
            if accepted and args[0].action == "status":
                submitted.set()
            return accepted

        with patch.object(native, "submit", side_effect=observe), ThreadPoolExecutor(1) as pool:
            prior = native._executor.submit(earlier_work)
            try:
                assert entered.wait(1)
                future = pool.submit(poll, [])
                assert submitted.wait(1)
                assert not native.status_future.running()
                assert not report()["controller_locks"]["active_wait_sequences"]
                assert not release.wait(.03)
            finally:
                release.set()
            prior.result(2)
            future.result(3)
        data = report()
        row = data["controller_locks"]["progress"][-1]
        assert row["worker_dispatch_us"] >= 30_000
        assert row["worker_fence_wait_sequences"] == []
        assert row["worker_fence_wait_us"] == 0
        assert row["ready_to_harvest_wait_us"] == 0


def test_queue_wait_and_notify_share_mutex_without_false_contention():
    logger = MagicMock()
    lock = ObservedLock("command_queue", logger)
    queue = command_queue(lock)
    queue.put(1)
    assert queue.get_nowait() == 1
    queue.task_done()
    queue.join()
    logger.info.assert_not_called()
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(queue.get, timeout=2)
        queue.put(2)
        assert future.result(3) == 2
        queue.task_done()
        queue.join()
    assert queue.empty()
