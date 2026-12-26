"""Run the shipped helper as the local test SSH account and consume its real protocol."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import hashlib
import json
import os
from wsgiref.util import setup_testing_defaults
from pathlib import Path
import tempfile
import time
from urllib.parse import urlencode
from unittest.mock import patch

import pytest

from controller.scan import MultiPathRemoteScanner, RemoteScanner, ScannerProcess
from controller.scan.intake import ProgressiveScanIntake, ScanSessionBinding
from controller.scan.progressive import _ProgressiveScanAccumulator
from lftp import Lftp
from model import ModelFile
from tests.integration.test_controller import test_controller_multi_path as fixtures
from tests.utils import requires_live_ssh


@requires_live_ssh
@pytest.mark.timeout(50)
@pytest.mark.parametrize("collision,finish_before_poll", [
    (True, False), (False, False), (False, True), (False, "trace_failure"),
])
def test_file_queue_checks_its_own_paths_before_reply_while_peer_scan_is_held(collision, finish_before_poll):
    from threading import Event, current_thread

    from controller import queue_staging
    from controller.queue_trace import QueueTrace
    from system import SystemScanner

    fixture = fixtures.TestControllerMultiPath()
    scan_started, release_scan = Event(), Event()
    proof_started, release_proof = Event(), Event()
    owner = current_thread()
    try:
        fixture.setUp()
        pair = fixture.movies_pair_id
        blocked = Path(fixture.local_movies, "inaccessible")
        blocked.mkdir()
        Path(fixture.local_movies, "unrelated").write_bytes(b"untouched")
        name = "fresh.bin"
        key = ModelFile.build_file_id(name, pair)
        final = Path(fixture.local_movies, name)
        source = Path(fixture.remote_movies, name)
        source.write_bytes(b"source" * 24)
        enumerate_dir, inspect, check = os.scandir, SystemScanner.scan_single_if_present, queue_staging.roots_absent

        def denied(path="."):
            if isinstance(path, str) and path == str(blocked):
                raise PermissionError(13, "permission denied", path)
            return enumerate_dir(path)

        def hold(scanner, entry):
            if entry == "unrelated":
                scan_started.set()
                assert release_scan.wait(35)
            return inspect(scanner, entry)

        def verify(staging, root, entry):
            if entry == name:
                assert current_thread() is not owner
                proof_started.set()
                assert release_proof.wait(8)
            return check(staging, root, entry)

        with patch("os.scandir", denied):
            fixture._start_controller()
            controller = fixture.controller
            app = fixture._authenticated_delete_app()
            fixture._process_until(lambda: controller.scans.observation("local", pair, name) is not None
                                   and pair in controller.scan_authority.remote, "First scan did not finish")
            stage = Path(controller._placement_paths.stage(pair), name)
            send, jobs = Lftp.queue, Lftp.status
            sent, running, evidence = [], [], []
            exclusion = QueueTrace.exclusion

            def observe(trace, file_id, event, details, **kwargs):
                if file_id == key and event == "queue_file_observation":
                    evidence.append(details["reason"])
                    if finish_before_poll == "trace_failure":
                        raise RuntimeError("trace unavailable")
                return exclusion(trace, file_id, event, details, **kwargs)

            def queue(backend, *args, **kwargs):
                sent.append(args[0])
                result = send(backend, *args, **kwargs)
                if finish_before_poll:
                    # Hold the reply while the real SSH transfer finishes. The
                    # controller never gets a RUNNING row for this attempt.
                    deadline = time.monotonic() + 5
                    while not stage.exists() and time.monotonic() < deadline:
                        time.sleep(0.01)
                    assert stage.read_bytes() == source.read_bytes()
                    # The payload rename may precede the native job exit.
                    # Observe the real terminal census here, outside the
                    # controller poll, so the first controller read is idle.
                    while time.monotonic() < deadline:
                        if jobs(backend) == [] and backend.last_status_poll_healthy:
                            break
                        time.sleep(0.01)
                    else:
                        pytest.fail("The native job did not finish before polling")
                return result

            def status(backend, *args, **kwargs):
                result = jobs(backend, *args, **kwargs)
                running.extend(row.id for row in result or () if row.file_id == key and row.state == row.State.RUNNING)
                return result

            with patch.object(QueueTrace, "exclusion", observe), \
                    patch.object(Lftp, "queue", queue), patch.object(Lftp, "status", status), \
                    patch.object(SystemScanner, "scan_single_if_present", hold), \
                    patch.object(queue_staging, "roots_absent", verify), ThreadPoolExecutor(1) as pool:
                controller._Controller__local_scan_process.force_scan(pair)
                row = controller._Controller__model.get_file(key)
                fixture._process_until(lambda: scan_started.is_set() and controller.scans.blocked(row),
                                       "Refresh did not supersede the prior partial scan")
                query = urlencode({"file_id": key, "path_pair_id": pair})
                request = pool.submit(app.post, f"/server/command/queue/{name}?{query}", expect_errors=True)
                try:
                    fixture._process_until(lambda: proof_started.is_set() or request.done(), "No path check")
                    assert proof_started.is_set() and not request.done()
                    if collision:
                        final.write_bytes(b"other owner")
                    release_proof.set()
                    fixture._process_until(request.done, "Queue waited for the unrelated scan")
                    if collision:
                        assert request.result().status_int == 409
                        assert final.read_bytes() == b"other owner" and not stage.exists()
                        return
                    assert request.result().status_int == 200
                    fixture._process_until(final.is_file, "Completion waited for the unrelated scan")
                    assert sent == [name] and not release_scan.is_set()
                    if finish_before_poll:
                        assert not running
                        # A concurrent Remote refresh can temporarily withhold
                        # the source before the scoped Stage probe is eligible.
                        assert "awaiting_probe" in evidence[:-1], evidence
                        assert set(evidence[:-1]) <= {"unavailable", "awaiting_probe"}, evidence
                        assert evidence[-1] == "verified", evidence
                        _scoped_row(app, pair, key)
                    assert final.read_bytes() == source.read_bytes() and not stage.exists()
                finally:
                    release_proof.set()
                    release_scan.set()
    finally:
        release_proof.set()
        release_scan.set()
        try:
            fixture.tearDown()
        finally:
            fixture.doCleanups()


@requires_live_ssh
def test_current_remote_traversal_through_ssh():
    helper = Path(__file__).resolve().parents[3] / "scan_fs.py"
    with tempfile.TemporaryDirectory() as work:
        parent = Path(work)
        parent.chmod(0o755)
        remote = parent / "remote"
        remote.mkdir()
        (remote / "root").mkdir()
        blocked = remote / "root" / "unknown"
        blocked.mkdir()
        (blocked / "previous").write_bytes(b"old")
        (remote / "root" / "readable").write_bytes(b"good")
        (remote / "unchanged").write_bytes(b"known")
        scanner = RemoteScanner("localhost", "seedsynctest", None, 22, str(remote), str(helper),
                                str(helper), path_pair_id="one")
        process = ScannerProcess(MultiPathRemoteScanner([scanner]), 0, False)
        progress = _ProgressiveScanAccumulator()

        def scan():
            process.run_loop()
            return ProgressiveScanIntake(process, "remote").apply(
                progress, ScanSessionBinding(process.session_token, progress.session_token), lambda: {"one"},
            )

        try:
            process.run_init()
            assert scan().completed_path_pair_ids == {"one"}
            blocked.chmod(0o700)
            assert scan().failed
            survey = progress.partial_inventory("one")
            assert survey is not None
            assert survey.observe("root") is None
            assert survey.observe("root/unknown/previous") is None
            assert survey.observe("root/readable").state == "present"
            assert survey.observe("root/missing").state == "absent"
            assert survey.observe("unchanged").state == "present"
            assert not progress.accepted_root_fingerprints()
            remote.chmod(0o700)
            assert scan().failed
            assert progress.partial_inventory("one") is None
            remote.chmod(0o755)
            blocked.chmod(0o755)
            assert scan().completed_path_pair_ids == {"one"}
            assert progress.partial_inventory("one") is None
        finally:
            process.close_queues()


def _scoped_row(app, pair, key):
    endpoint = f"/server/model/v1/pairs/{pair}"
    environ = {"PATH_INFO": endpoint + "/stream", **app.extra_environ}
    setup_testing_defaults(environ)
    statuses = []
    body = app.app(environ, lambda status, headers, exc_info=None: statuses.append(status))
    try:
        lines = next(iter(body)).decode().splitlines()
        assert statuses == ["200 OK"]
        assert "event: model-page" in lines
        data = json.loads(next(line[6:] for line in lines if line.startswith("data: ")))
        api = app.get(endpoint + "/roots").json
        rows = [next(row for row in page["records"] if row["file_id"] == key) for page in (data, api)]
        assert all(not row["final_move_pending"] and row["state"] == "downloaded" for row in rows), rows
    finally:
        body.close()


@requires_live_ssh
@pytest.mark.timeout(50)
@pytest.mark.parametrize("side", ["local", "remote"])
@pytest.mark.parametrize("folder", [True, False], ids=["folder", "regular"])
def test_queue_readable_root_past_denial(side, folder):
    fixture = fixtures.TestControllerMultiPath()
    resources = ExitStack()
    try:
        fixture.setUp()
        pair = fixture.movies_pair_id
        blocked = Path(fixture.remote_movies if side == "remote" else fixture.local_movies, "inaccessible")
        blocked.mkdir(mode=0o700)
        if side == "local":
            # The SSH container launches the app as root. The companion
            # non-root suite exercises the same call without this injection.
            original = os.scandir

            def denied(path="."):
                if isinstance(path, str) and path == str(blocked):
                    raise PermissionError(13, "permission denied", path)
                return original(path)

            resources.enter_context(patch("os.scandir", denied))
        fixture.context.config.lftp.staging_path = resources.enter_context(tempfile.TemporaryDirectory(dir="/dev/shm"))
        name = "mixed" if folder else "regular.bin"
        relative = Path(name, "payload.zip") if folder else Path(name)
        source = Path(fixture.remote_movies, relative)
        final = Path(fixture.local_movies, relative)
        if folder:
            source.parent.mkdir()
            final.parent.mkdir()
        source.write_bytes(b"source" * (32768 if folder else 24))
        keep = final.parent / "existing.bin"
        keep.write_bytes(b"untouched")
        key = ModelFile.build_file_id(name, pair)
        fixture.context.config.controller.interval_ms_remote_scan = 5000
        fixture.context.config.controller.interval_ms_local_scan = 1500
        fixture._start_controller()
        controller = fixture.controller
        app = fixture._authenticated_delete_app()
        fixture._process_until(lambda: controller.scans.observation(side, pair, name) is not None
                               and controller.scans.reconciled(fixture.tv_pair_id), "Scoped coverage was not admitted")
        assert not controller.scans.reconciled(pair)
        assert controller.scans.observation(side, pair, blocked.name) is None
        query = urlencode({"file_id": key, "path_pair_id": pair})
        send = Lftp.queue
        sends = []

        def observe(backend, target, is_dir, **kwargs):
            sends.append(target)
            return send(backend, target, is_dir, **kwargs)

        with patch.object(Lftp, "queue", observe), ThreadPoolExecutor(1) as pool:
            request = pool.submit(app.post, f"/server/command/queue/{name}?{query}", expect_errors=True)
            fixture._process_until(request.done, "Queue did not return")
            assert request.result().status_int == 200, request.result().text
            stage = Path(controller._placement_paths.stage(pair), relative)

            def settled():
                records = controller.get_model_root_updates(pair, [key])["records"]
                return (final.is_file() and not stage.exists() and records and not records[0]["final_move_pending"]
                        and records[0]["state"] == "downloaded")

            fixture._process_until(settled, "Queued leaf did not settle")
            assert sends == [name]
            assert hashlib.sha256(final.read_bytes()).digest() == hashlib.sha256(source.read_bytes()).digest()
            _scoped_row(app, pair, key)
            assert not controller.scans.reconciled(pair)
            assert keep.read_bytes() == b"untouched"
            assert blocked.stat().st_mode & 0o777 == 0o700
    finally:
        try:
            fixture.tearDown()
        finally:
            fixture.doCleanups()
            resources.close()
