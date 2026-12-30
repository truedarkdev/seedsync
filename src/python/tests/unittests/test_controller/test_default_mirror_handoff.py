"""Use the default per-pair staging path and inspect every revision of all three transfers."""

import os
import shutil
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from datetime import datetime, timedelta
from threading import Event
from unittest.mock import MagicMock, patch

import pytest

from common import PathPair
from controller import Controller, ControllerPersist
from controller.command_cleanup import DeleteCommand
from controller.model_query import render_model_records
from controller.scan import LocalScanner, MultiPathLocalScanner
from controller.scan.contract import ScannerError
from lftp import Lftp, LftpJobStatus
from model import VersionOnlyModelListener
from model.transfer import TransferPoll
from tests.unittests.test_controller import test_controller as startup
from tests.unittests.test_controller.test_deferred_regular_handoff import _record, _running
from tests.unittests.test_controller.test_independent_download_updates import _submit
from tests.unittests.test_controller.test_scan.test_partial_coverage import _during_local_scan


_PARTIAL = (
    "nonzero", "late", "nonzero_local", "refreshing", "remote_failed", "source_changed", "active_reset",
    "expired", "reconfigured", "wrong_session", "late_stale", "late_retimed", "late_active_reset",
    "late_replaced", "after_reset",
)


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Stage identity")
@pytest.mark.parametrize("event", [
    "held", "local", "active", "both", "partial", "replacement", "sparse", "sidecar", "temporary",
    "stale", "failed", "busy", "modified", "hardlink", "symlink", "reset", "pre_retirement", "retimed",
])
def test_default_mirror_retirement_never_displays_three_writers(tmp_path, event):
    _exercise_mirror_handoff(tmp_path, event)


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Stage identity")
@pytest.mark.parametrize("event", _PARTIAL)
def test_default_mirror_retirement_publishes_only_verified_stage_coverage(tmp_path, event):
    _exercise_mirror_handoff(tmp_path, event)


@contextmanager
def _default_mirror_controller(tmp_path, trace=None, *, diagnostics=None, additional=()):
    final, remote = tmp_path / "final", tmp_path / "remote"
    final.mkdir()
    remote.mkdir()
    pair = PathPair(str(remote), str(final), name="one", id="one")
    manager = MagicMock()
    manager.get_enabled_pairs.return_value = [pair, *additional]
    context = startup.TestController()._make_startup_context(
        local_path=None, remote_path=None, path_pair_manager=manager, use_local_path_as_extract_path=True,
    )
    context.config.file_path = str(tmp_path / "settings.cfg")
    if trace is not None:
        context.breadcrumb_trace = trace
    if diagnostics is not None:
        context.performance_diagnostics = diagnostics
    context.config.lftp.use_temp_file = True
    context.config.lftp.num_max_parallel_downloads = 2
    assert context.config.lftp.staging_path is None
    backend = MagicMock(spec=Lftp)
    backend.last_status_poll_healthy = True
    scanner = MultiPathLocalScanner([
        LocalScanner(item.remote_path, False, path_pair_id=item.id) for item in (pair, *additional)
    ])
    with patch("controller.controller.create_transfer_backend", return_value=backend), \
            patch("controller.path_pair_runtime.build_remote_scanner", return_value=scanner):
        owner = Controller(context, ControllerPersist())

    def start(runtime, config, logs, monitor, lftp):
        runtime.paths.preflight(config)
        if diagnostics is not None:
            monitor.start()
        for process in runtime._processes():
            process.run_init()

    def poll(rows):
        runtime = owner._Controller__lftp_owner
        census = backend._status_with_private_census
        assert runtime.status_future is None
        requests = census.call_count
        census.return_value = (rows, True, True)
        owner._lftp_status.refresh_at()
        assert owner._get_lftp_status_snapshot() is None
        future = runtime.status_future
        result = _completed_poll(future, rows)
        if diagnostics is not None:
            # Future.result may wake before the done callback. Exercise a
            # ready-to-harvest window with both producer boundaries present.
            timing = owner._lftp_status.native_observation
            deadline = time.monotonic() + 2
            while "callback_ns" not in timing and time.monotonic() < deadline:
                time.sleep(.001)
            assert "callback_ns" in timing
        # A long render must not submit another read of this scripted response.
        # Keep the actual worker, receipt expiry and adoption checks in effect.
        # The private render can pass this interval to a native timed wait.
        assert runtime.status_future is future
        with patch("controller.lftp_status_intake.accepted_status_poll_deadline",
                   return_value=datetime.now() + timedelta(minutes=1)):
            owner.process()
        assert runtime.status_future is None and census.call_count == requests + 1
        assert owner._lftp_status.adopted.statuses is result.statuses

    try:
        with patch.object(owner._shutdown, "start_runtime", start):
            owner.start()
        assert not owner._Controller__explicit_staging_path_configured
        stage = final / "incomplete"
        assert owner.path_runtime.paths().staging_paths["one"] == str(stage)
        active, local, sources = owner.path_runtime.capture()._processes()
        yield owner, remote, stage, final, active, local, sources, poll, scanner
    finally:
        owner.exit()


def _completed_poll(future, rows):
    assert future is not None
    result = future.result(timeout=3)
    assert isinstance(result, TransferPoll) and result.healthy and result.complete
    assert len(result.statuses) == len(rows)
    assert all(actual is requested for actual, requested in zip(result.statuses, rows))
    return result


@pytest.mark.skipif(sys.platform != "linux", reason="requires native scanner runtime")
def test_overdue_render_submits_and_adopts_one_distinct_peer_poll(tmp_path):
    with _default_mirror_controller(tmp_path) as fixture:
        owner, remote, stage, final, active, local, sources, poll, _ = fixture
        first, second = [_running(2, 60)], [_running(2, 72)]
        mirror = LftpJobStatus(1, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "folder", "")
        mirror.path_pair_id = "one"
        mirror.total_transfer_state = LftpJobStatus.TransferState(8, 10, 80, 8, 1)
        (remote / mirror.name).mkdir()
        (remote / mirror.name / "leaf").write_bytes(b"x" * 10)
        (remote / first[0].name).write_bytes(b"z" * 100)
        for process in active, local, sources:
            process._ScannerProcess__run_inline_scan()
        poll([])
        poll([mirror, first[0]])
        (stage / mirror.name).mkdir()
        leaf = stage / mirror.name / "leaf.lftp"
        leaf.write_bytes(b"x" * 8)
        active._ScannerProcess__run_inline_scan()
        poll([mirror, first[0]])

        backend = owner._Controller__lftp
        runtime = owner._Controller__lftp_owner
        state = owner._lftp_status
        census = backend._status_with_private_census
        requests = census.call_count
        census.side_effect = [(first, True, True), (second, True, True)]
        state.refresh_at()
        assert owner._get_lftp_status_snapshot() is None
        original = runtime.status_future
        reply = _completed_poll(original, first)
        builder = owner._Controller__model_builder
        builder.request_rebuild()
        build = builder.build_model

        def cross_deadline(*args, **kwargs):
            result = build(*args, **kwargs)
            remaining = (state.next_poll_at - datetime.now()).total_seconds()
            if remaining > 0:
                time.sleep(remaining)
            assert state.next_poll_at <= datetime.now() < state.expires_at
            return result

        with patch.object(builder, "build_model", side_effect=cross_deadline) as render:
            owner.process()
        render.assert_called_once()
        assert state.adopted.statuses is reply.statuses
        assert mirror.file_id in owner._pending_completions
        successor = runtime.status_future
        assert successor is not original
        fresh = _completed_poll(successor, second)
        with patch("controller.lftp_status_intake.accepted_status_poll_deadline",
                   return_value=datetime.now() + timedelta(minutes=1)):
            owner.process()
        assert state.adopted.statuses is fresh.statuses
        assert runtime.status_future is None and census.call_count == requests + 2
        assert leaf.read_bytes() == b"x" * 8 and not (final / mirror.name).exists()
        backend.queue.assert_not_called()
        backend.kill.assert_not_called()


@pytest.mark.skipif(sys.platform != "linux", reason="requires native scanner runtime")
def test_controller_joins_real_native_harvest_and_counter_attempt(tmp_path):
    from common.performance_diagnostics import PerformanceDiagnosticsCollector
    from controller.observed_lock import HOLD_LIMIT_NS

    metrics = PerformanceDiagnosticsCollector(lambda: True)
    generation = metrics.duration_generation()
    with _default_mirror_controller(tmp_path, diagnostics=metrics) as fixture:
        owner, remote, _, _, active, local, sources, poll, _ = fixture
        monitor = owner._Controller__lock_monitor
        assert monitor._thread.is_alive()
        peer = _running(2, 60)
        (remote / peer.name).write_bytes(b"z" * 100)
        for process in active, local, sources:
            process._ScannerProcess__run_inline_scan()
        poll([])
        poll([peer])
        assert owner._Controller__lftp_owner.status_future is None
        polls = owner.peer_observations.snapshot(generation)["native_polls"]
        assert [row["rows"] for row in polls] == [0, 1]
        snapshot = owner.lock_observations.snapshot(generation, polls, HOLD_LIMIT_NS)
        assert set(snapshot["holds"]) == {
            "work_state", "model", "model_listeners", "command_flow", "persist_state", "turn_admission",
            "path_refresh", "transfer_settings", "move_reservations", "command_queue", "status_start",
            "model_subscriptions",
        }
        progress = snapshot["progress"][-1]
        assert progress["accepted_ns"] == polls[-1]["accepted_ns"]
        assert progress["direct_us"] is not None
        assert progress["ready_to_harvest_us"] == (
            int(polls[-1]["harvest_ns"]) - int(polls[-1]["callback_ns"])
        ) // 1000
        assert progress["ready_to_harvest_wait_us"] == progress["direct_wait_us"] == 0
    monitor._thread.join(2)
    assert not monitor._thread.is_alive()


def _exercise_mirror_handoff(tmp_path, event, *, trace=None):
    with _default_mirror_controller(tmp_path, trace) as (owner, remote, stage, final, active, local, sources, poll, scanner):
        folder = "folder"
        (remote / folder).mkdir()
        for name in "abc":
            leaf = remote / folder / name
            leaf.write_bytes(b"x" * 1000)
            os.utime(leaf, (1700000000,) * 2)
        mirror = LftpJobStatus(1, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, folder, "")
        mirror.path_pair_id = "one"
        mirror.total_transfer_state = LftpJobStatus.TransferState(2987, 3000, 100, 8, 1)
        peer, successor = _running(2, 60), _running(3, 5)
        for job in peer, successor:
            (remote / job.name).write_bytes(b"z" * 100)
        for process in active, local, sources:
            process._ScannerProcess__run_inline_scan()
        poll([])
        queued = LftpJobStatus(3, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, successor.name, "")
        queued.path_pair_id = "one"
        before = [mirror, peer, queued] if event in _PARTIAL else [mirror, peer]
        poll(before)
        (stage / folder).mkdir()
        prior = event in _PARTIAL
        if prior:
            for name in "abc":
                (stage / folder / (name + ".lftp")).write_bytes(b"x" * 1000)
            (stage / folder / "a.lftp.lftp-pget-status").write_text("size=1000\n0.pos=66\n")
        active._ScannerProcess__run_inline_scan()
        mirror_start = active._ScannerProcess__queue.queue[-1].scan_started_at
        poll(before)
        key = mirror.file_id
        assert _record(owner, key)["local_size"] == (66 if prior else 0)
        if prior:
            assert _record(owner, successor.file_id)["view"]["status"] == "queued"
        assert owner._Controller__model_builder.get_local_source_root(key) is None
        if prior:
            (stage / folder / "a.lftp.lftp-pget-status").unlink()
            for name in "abc":
                (stage / folder / (name + ".lftp")).rename(stage / folder / name)
        for name in "abc":
            shutil.copy2(remote / folder / name, stage / folder / name)
        if event == "replacement":
            (stage / folder).rename(stage / "other")
            shutil.copytree(remote / folder, stage / folder)
        leaf = stage / folder / "a"
        if event == "partial":
            leaf.unlink()
        if event == "sparse":
            leaf.unlink()
            with leaf.open("wb") as stream:
                stream.truncate(1000)
            os.utime(leaf, (1700000000,) * 2)
        if event == "sidecar":
            (stage / folder / "a.lftp-pget-status").write_bytes(b"malformed")
        if event == "temporary":
            leaf.rename(stage / folder / "a.lftp")
        if event == "hardlink":
            os.link(leaf, stage / "alias")
        if event == "symlink":
            leaf.unlink()
            leaf.symlink_to(remote / folder / "a")
        if event == "modified":
            os.utime(leaf, (1600000000,) * 2)
        model = owner._Controller__model
        model.start_download_snapshots()
        revisions = []

        class Reader(VersionOnlyModelListener):
            def model_version_published(self, scope_version, version, pair, file_id):
                snapshot = model.downloads
                revisions.append([snapshot.lookup("one", job.file_id) for job in (mirror, peer, successor)])

        model.add_listener(Reader())
        builder = owner._Controller__model_builder
        build = builder.build_model

        def finish(*args, **kwargs):
            result = build(*args, **kwargs)
            if event in ("local", "both", "nonzero_local"):
                local._ScannerProcess__run_inline_scan()
            if event not in ("local", "nonzero_local") and not event.startswith("late"):
                if event == "reconfigured":
                    owner._path_pair_refresh.request(lambda: True)
                if event == "wrong_session":
                    sources._ScannerProcess__session_token = "another"
                active.run_loop()
                latest = active._ScannerProcess__queue.queue[-1]
                if event in ("reset", "active_reset"):
                    leaf.write_bytes(b"")
                    local._ScannerProcess__run_inline_scan()
                if event == "retimed":
                    os.utime(leaf, (1600000000,) * 2)
                    local._ScannerProcess__run_inline_scan()
                if event == "pre_retirement":
                    latest.scan_started_at = mirror_start
                if event == "stale":
                    latest.session_token = "previous"
                if event == "failed":
                    latest.failed = True
                if event == "busy":
                    active._ScannerProcess__queue.mutex.acquire()
            return result

        if event == "source_changed":
            os.utime(remote / folder / "a", (1600000000,) * 2)
            sources._ScannerProcess__run_inline_scan()
        elif event == "remote_failed":
            with patch.object(scanner, "scan", side_effect=ScannerError("unavailable", recoverable=True)):
                sources._ScannerProcess__run_inline_scan()

        if event in ("refreshing", "expired", "after_reset") or event.startswith("late"):
            with ExitStack() as stack:
                stack.enter_context(patch.object(sources, "run_loop", sources._ScannerProcess__run_inline_scan))
                (remote / "a-remote").write_bytes(b"other")
                stack.enter_context(_during_local_scan(sources, "a-remote"))
                if event == "expired":
                    snapshot = build

                    def expire(*args, **kwargs):
                        result = snapshot(*args, **kwargs)
                        stack.enter_context(patch("controller.pending_folder.monotonic", return_value=float("inf")))
                        return result

                    build = expire
                with patch.object(builder, "build_model", finish):
                    poll([peer, successor])
                state = owner.scans.evidence()
                assert "one" not in state.remote_pairs and state.remote_progressive.refreshing("one")
                if event == "after_reset":
                    assert _record(owner, key)["view"]["status"] == "moving"
                    leaf.write_bytes(b"")
                    active.run_loop()
                    builder.request_rebuild()
                    poll([_running(2, 72), _running(3, 17)])
                    assert not _record(owner, key)["complete_local_coverage"]
                if event == "refreshing":
                    assert _record(owner, key)["view"]["status"] == "moving"
                    assert not active._ScannerProcess__queue.empty()
                    builder.request_rebuild()
                    poll([_running(2, 72), _running(3, 17)])
                    assert _record(owner, key)["view"]["status"] == "moving"
                    assert _record(owner, peer.file_id)["view"]["percent"] == 72
                if event.startswith("late"):
                    assert _record(owner, key)["view"]["status"] == "downloading"
                    (stage / "z-peer").write_bytes(b"waiting")
                    if event == "late_replaced":
                        (stage / folder).rename(stage / "other")
                        shutil.copytree(remote / folder, stage / folder)
                    if event == "late_retimed":
                        os.utime(leaf, (1600000000,) * 2)
                    stack.enter_context(patch.object(local, "run_loop", local._ScannerProcess__run_inline_scan))
                    stack.enter_context(_during_local_scan(local, "z-peer"))
                    if event == "late_active_reset":
                        leaf.write_bytes(b"")
                    active.run_loop()
                    builder.request_rebuild()
                    poll([peer, successor])
                    if event == "late_stale":
                        with local.root_scan_admission_lock:
                            local._ScannerProcess__admit_scan_generation_locked({"one"})
                    builder.request_rebuild()
                    poll([peer, successor])
                    file = model.get_file(key)
                    assert owner.scans.proof(file, allow_reconciled=True) is None
                    if event == "late":
                        assert owner.scans.local_directory_receipt(file) is not None
                    if event == "late_stale":
                        for _ in range(3):
                            builder.request_rebuild()
                            poll([peer, successor])
        elif event == "held":
            started, release = Event(), Event()
            read = os.scandir

            def held(path):
                if path == str(stage / folder):
                    started.set()
                    assert release.wait(5)
                return read(path)

            with ThreadPoolExecutor(1) as pool, patch("os.scandir", held):
                pending = pool.submit(active.run_loop)
                try:
                    assert started.wait(2)
                    poll([peer, successor])
                    assert key in owner._pending_completions.folders
                    assert not pending.done()
                    assert _record(owner, key)["state"] == "default"
                    with patch.object(DeleteCommand, "start_worker") as launch:
                        reply = _submit(owner, Controller.Command.Action.DELETE_REMOTE, key)
                        owner._Controller__process_commands()
                        assert len(reply) == 1 and reply[0][1] == 409
                        launch.assert_not_called()
                finally:
                    release.set()
                    pending.result(timeout=2)
        else:
            try:
                with patch.object(builder, "build_model", finish):
                    poll([peer, successor])
            finally:
                if event == "busy":
                    active._ScannerProcess__queue.mutex.release()
        assert revisions
        views = []
        for revision in revisions:
            rows = [entry.record() for entry in revision]
            render_model_records({"records": rows})
            views.append(tuple(row["view"]["visible_status"] for row in rows))
        if event == "remote_failed":
            assert owner.scans.evidence().remote_progressive.failure_pending("one", folder)
        proved = event in ("active", "both", "refreshing", "nonzero", "nonzero_local")
        expected = "moving" if proved else "downloading" if prior else "default"
        handoff = [(expected, "downloading", "queued" if prior else "default"), (expected, "downloading", "downloading")]
        if event == "late":
            handoff.append(("moving", "downloading", "downloading"))
        if event == "after_reset":
            assert views[:2] == [("moving", "downloading", "queued"), ("moving", "downloading", "downloading")]
            assert views[-1] == ("downloading", "downloading", "downloading")
        elif event.startswith("late_"):
            # Additional peer revisions may publish while the root is fenced.
            assert views[:2] == handoff and all(view == handoff[-1] for view in views[2:]), views
        elif event == "refreshing":
            handoff += [("moving", "downloading", "downloading")] * 2
            assert views == handoff, views
        else:
            assert views == handoff, views

        if proved or event == "late":
            record = _record(owner, key)
            assert not record["view"]["actions"] and record["view"]["percent"] == 100
            assert record["transferred_size"] == 2987 and record["view"]["transferred"] == 3000
            if proved and event not in ("nonzero_local", "refreshing"):
                assert not active._ScannerProcess__queue.empty()
                assert all(not root.is_staging for root in active._ScannerProcess__queue.queue[-1].files)
        assert not (final / folder).exists() and key in owner._pending_completions
