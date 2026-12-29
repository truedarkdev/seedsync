"""Use the default per-pair staging path and inspect every revision of all three transfers."""

import os
import shutil
import sys
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from unittest.mock import MagicMock, patch

import pytest

from common import PathPair
from controller import Controller, ControllerPersist
from controller.command_cleanup import DeleteCommand
from controller.model_query import render_model_records
from controller.scan import LocalScanner, MultiPathLocalScanner
from lftp import Lftp, LftpJobStatus
from model import VersionOnlyModelListener
from tests.unittests.test_controller import test_controller as startup
from tests.unittests.test_controller.test_deferred_regular_handoff import _record, _running
from tests.unittests.test_controller.test_independent_download_updates import _submit


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Stage identity")
@pytest.mark.parametrize("event", [
    "held", "local", "active", "both", "partial", "replacement", "sparse", "sidecar", "temporary",
    "stale", "failed", "busy", "modified", "hardlink", "symlink", "reset", "pre_retirement", "retimed",
])
def test_default_mirror_retirement_never_displays_three_writers(tmp_path, event):
    final, remote = tmp_path / "final", tmp_path / "remote"
    final.mkdir()
    remote.mkdir()
    pair = PathPair(str(remote), str(final), name="one", id="one")
    manager = MagicMock()
    manager.get_enabled_pairs.return_value = [pair]
    context = startup.TestController()._make_startup_context(
        local_path=None, remote_path=None, path_pair_manager=manager, use_local_path_as_extract_path=True,
    )
    context.config.file_path = str(tmp_path / "settings.cfg")
    context.config.lftp.use_temp_file = True
    context.config.lftp.num_max_parallel_downloads = 2
    assert context.config.lftp.staging_path is None
    backend = MagicMock(spec=Lftp)
    backend.last_status_poll_healthy = True
    scanner = MultiPathLocalScanner([LocalScanner(str(remote), False, path_pair_id="one")])
    with patch("controller.controller.create_transfer_backend", return_value=backend), \
            patch("controller.path_pair_runtime.build_remote_scanner", return_value=scanner):
        owner = Controller(context, ControllerPersist())

    def start(runtime, config, logs, monitor, lftp):
        runtime.paths.preflight(config)
        for process in runtime._processes():
            process.run_init()

    def poll(rows):
        backend._status_with_private_census.return_value = (rows, True, True)
        owner._lftp_status.refresh_at()
        assert owner._get_lftp_status_snapshot() is None
        result = owner._Controller__lftp_owner.status_future.result(timeout=3)
        owner.process()
        assert owner._lftp_status.adopted.statuses is result.statuses and result.complete

    try:
        with patch.object(owner._shutdown, "start_runtime", start):
            owner.start()
        assert not owner._Controller__explicit_staging_path_configured
        stage = final / "incomplete"
        assert owner.path_runtime.paths().staging_paths["one"] == str(stage)
        active, local, sources = owner.path_runtime.capture()._processes()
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
        poll([mirror, peer])
        (stage / folder).mkdir()
        active._ScannerProcess__run_inline_scan()
        mirror_start = active._ScannerProcess__queue.queue[-1].scan_started_at
        poll([mirror, peer])
        key = mirror.file_id
        assert _record(owner, key)["local_size"] == 0
        assert owner._Controller__model_builder.get_local_source_root(key) is None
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
            if event in ("local", "both"):
                local._ScannerProcess__run_inline_scan()
            if event != "local":
                active.run_loop()
                latest = active._ScannerProcess__queue.queue[-1]
                if event == "reset":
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

        if event == "held":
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
        expected = "moving" if event in ("active", "both") else "default"
        assert views == [(expected, "downloading", "default"), (expected, "downloading", "downloading")], views
        if expected == "moving":
            record = _record(owner, key)
            assert not record["view"]["actions"] and record["view"]["percent"] == 100
            assert record["transferred_size"] == 2987 and record["view"]["transferred"] == 3000
            assert not active._ScannerProcess__queue.empty()
            assert all(not root.is_staging for root in active._ScannerProcess__queue.queue[-1].files)
        assert not (final / folder).exists() and key in owner._pending_completions
    finally:
        owner.exit()
