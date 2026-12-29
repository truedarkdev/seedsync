"""The real admin reader must distinguish a rejected census from stale authority."""

from dataclasses import replace
import json
from unittest.mock import MagicMock

import pytest
from webtest import TestApp as Client

from common.performance_diagnostics import PerformanceDiagnosticsCollector
from controller.peer_observation import PeerObservations
from lftp.job_status_parser import LftpJobStatusParser
from tests.integration.test_web.test_web_app import BaseTestWebApp
from tests.unittests.test_controller.test_scan.test_partial_coverage import _controller
from tests.unittests.test_lftp import test_lftp, test_status_census as frames
from web import WebAppBuilder


@pytest.mark.parametrize("mode", ["enabled", "disabled", "broken", "complete", "mismatch"])
def test_poll_observation(tmp_path, monkeypatch, mode):
    web = BaseTestWebApp()
    web.setUp()
    try:
        with _controller(tmp_path, tmp_path / "final") as (owner, scan):
            scan()
            enabled = mode != "disabled"
            collector = PerformanceDiagnosticsCollector(lambda: enabled)
            web.context.performance_diagnostics = owner._Controller__context.performance_diagnostics = collector
            owner.peer_observations = PeerObservations()
            app = WebAppBuilder(web.context, owner, web.auto_queue_persist, web.auth_store).build()
            client = Client(app, extra_environ={"HTTP_AUTHORIZATION": "Bearer " + web.integration_admin_secret})
            endpoint = "/server/admin/performance-diagnostics/v1"
            assert client.get(endpoint).json["enabled"] is enabled
            backend = test_lftp.TestLftp._build_status_poll_test_lftp()
            backend._Lftp__job_status_parser = LftpJobStatusParser()
            lead = frames.PGET_LEAD
            rows = frames.PGET_ROWS
            if mode == "mismatch":
                lead = lead.replace("900.1", "900.2")
            elif mode != "complete":
                rows = rows.replace("@host", "@other")
            backend._Lftp__run_command = MagicMock(return_value=frames.PREFIX + lead + rows)
            monkeypatch.setattr(owner, "_Controller__lftp", backend)
            if mode == "broken":
                monkeypatch.setattr(owner.peer_observations, "append_poll", MagicMock(side_effect=RuntimeError))
            token = "lftp-poll:" + "1" * 16
            monkeypatch.setattr(owner._poll_trace, "begin", lambda *_: (token, None, None))
            state = owner._lftp_status
            state.refresh_at()
            assert owner._get_lftp_status_snapshot() is None
            future = owner._Controller__lftp_owner.status_future
            result = future.result(3)
            assert result.healthy and len(result.statuses) == 2
            assert result.complete is (mode == "complete")
            owner.process()
            receipt = state.latest
            assert receipt.statuses is state.rows and state.rows[0].name == "second"
            response = client.get(endpoint)
            saved = tmp_path / "sample.json"
            saved.write_bytes(response.body)
            assert b"third file" not in response.body
            if mode == "disabled":
                assert "peer_placement" not in response.json
                return
            payload = json.loads(saved.read_bytes())
            polls = payload["peer_placement"]["native_polls"]
            if mode == "broken":
                assert not polls
                return
            event, = polls
            assert event["poll_correlation"] == token and event["epoch"] == receipt.epoch
            assert event["accepted_ns"] == str(receipt.accepted_ns)
            stamps = [int(event[k]) for k in ("submitted_ns", "start_ns", "end_ns", "accepted_ns")]
            assert stamps == sorted(stamps)
            assert event["adopted"] and event["complete"] is result.complete
            if mode == "complete":
                assert event["absence"] and "reason" not in event
                return
            expected = "title_mismatch" if mode == "mismatch" else "title_endpoint_mismatch"
            assert event["reason"] == expected and not event["absence"]
            for reason, latest in (
                ("incomplete_census", receipt), ("missing_receipt", None),
                ("missing_census", replace(receipt, census=None)),
                ("unhealthy_census", replace(receipt, census=((), False, True, receipt.epoch, token))),
                ("census_binding", replace(receipt, census=((), True, True, receipt.epoch, None))),
                ("row_count", replace(receipt, census=((), True, True, receipt.epoch, token))),
                ("row_identity_or_state", replace(receipt, census=(((), ()), True, True, receipt.epoch, token))),
                ("epoch", replace(receipt, epoch=receipt.epoch + 1)),
                ("list_identity", replace(receipt, statuses=list(receipt.statuses))),
            ):
                state.latest = latest
                section = client.get(endpoint).json["runtime_counts"]["lftp_status"]
                assert section["reason"] == "status_membership_incomplete"
                assert section["membership_reason"] == reason
            for _ in range(70):
                owner.peer_observations.append_poll(event["generation"], event)
            assert len(client.get(endpoint).json["peer_placement"]["native_polls"]) == 64
            client.post(endpoint + "/reset")
            assert not client.get(endpoint).json["peer_placement"]["native_polls"]
    finally:
        web.tearDown()
        web.doCleanups()


@pytest.mark.parametrize("event", ["measured", "counterless", "partial", "held", "replacement", "last"])
def test_implicit_stage_handoff(tmp_path, event):
    import os
    import shutil
    import sys
    from contextlib import ExitStack
    from unittest.mock import patch

    import pexpect

    from common import Constants, PathPair
    from common.breadcrumb_trace import opaque_trace_correlation
    from controller import Controller, ControllerPersist
    from controller.scan import LocalScanner, MultiPathLocalScanner
    from lftp import Lftp
    from tests.unittests.test_controller.test_controller import TestController
    from tests.unittests.test_controller.test_deferred_regular_handoff import _observe, _record, _running

    if sys.platform != "linux":
        pytest.skip("requires native Linux descriptors")
    final, remote = tmp_path / "final", tmp_path / "remote"
    final.mkdir()
    remote.mkdir()
    pair = PathPair(str(remote), str(final), name="one", id="one")
    manager = MagicMock()
    # The affected pair is not the fallback pair.
    pairs = [pair]
    for index in range(5):
        local = tmp_path / f"local-{index}"
        source = tmp_path / f"remote-{index}"
        local.mkdir()
        source.mkdir()
        pairs.insert(0, PathPair(str(source), str(local), name=f"other-{index}", id=f"other-{index}"))
    manager.get_enabled_pairs.return_value = pairs
    context = TestController()._make_startup_context(
        local_path=None, remote_path=None, path_pair_manager=manager, use_local_path_as_extract_path=True,
    )
    context.config.file_path = str(tmp_path / "settings.cfg")
    context.config.lftp.use_temp_file = True
    context.config.lftp.num_max_parallel_downloads = 2
    assert context.config.lftp.staging_path is None
    context.performance_diagnostics = PerformanceDiagnosticsCollector(lambda: True)
    backend = MagicMock(spec=Lftp)
    backend.last_status_poll_healthy = True
    a, c, d = _running(1, 95), _running(3, 10), _running(4, 1)
    d.total_transfer_state = (d.TransferState(None, None, None, None, None) if event == "counterless"
                              else d.TransferState(1, 100, 0, None, None))
    for job in (a, c, d):
        source = remote / job.name
        source.write_bytes(b"x" * 100)
        os.utime(source, (1700000000,) * 2)
    stage = final / "incomplete"
    target = stage / a.name
    temp = stage / (a.name + Constants.LFTP_TEMP_FILE_SUFFIX)
    sidecar = stage / (temp.name + ".lftp-pget-status")
    with ExitStack() as stack:
        # Keep real runtime resolution and both local scanner roles. Supply
        # only the remote listing and private terminal response locally.
        peer_temp = stage / (d.name + Constants.LFTP_TEMP_FILE_SUFFIX)
        child = pexpect.spawn(sys.executable, ["-u", "-c",
            "import sys; input(); f=open(sys.argv[1], 'ab'); print('armed'); input(); "
            "sys.argv[3] != 'held' and f.close(); "
            "peer=open(sys.argv[2], 'ab') if sys.argv[3]=='counterless' else None; print('ready'); input()",
            str(temp), str(peer_temp), event], echo=False, timeout=5)
        stack.callback(child.close, force=True)
        backend.writer_session.return_value = child, 2
        remote_scanner = MultiPathLocalScanner([
            LocalScanner(entry.remote_path, False, path_pair_id=entry.id) for entry in pairs
        ])
        with patch("controller.controller.create_transfer_backend", return_value=backend), \
                patch("controller.path_pair_runtime.build_remote_scanner", return_value=remote_scanner):
            owner = Controller(context, ControllerPersist())
        stack.callback(owner.exit)
        assert not owner._shutdown.startup_error and owner.path_runtime.error is None
        assert not owner._Controller__explicit_staging_path_configured
        assert owner.path_runtime.paths().staging_paths["one"] == str(stage)
        assert backend.num_parallel_jobs == 2 and backend.use_temp_file is True

        # Run the production storage preflight and drive scanner turns
        # synchronously so the temporary read necessarily precedes rename.
        def start(runtime, config, logs, monitor, lftp):
            runtime.paths.preflight(config)
            for process in runtime._processes():
                process.run_init()

        with patch.object(owner._shutdown, "start_runtime", start):
            owner.start()
        web = BaseTestWebApp()
        web.setUp()
        stack.callback(web.doCleanups)
        stack.callback(web.tearDown)
        web.context.performance_diagnostics = context.performance_diagnostics
        app = WebAppBuilder(web.context, owner, web.auto_queue_persist, web.auth_store).build()
        client = Client(app, extra_environ={"HTTP_AUTHORIZATION": "Bearer " + web.integration_admin_secret})
        endpoint = "/server/admin/performance-diagnostics/v1?limit=4"
        assert client.get(endpoint).json["enabled"]
        versions, successor = _observe(owner, a.file_id), _observe(owner, d.file_id)
        active, local, sources = owner.path_runtime.capture()._processes()

        def poll(rows, complete=True):
            backend._status_with_private_census.return_value = (rows, True, complete)
            owner._lftp_status.refresh_at()
            assert owner._get_lftp_status_snapshot() is None
            result = owner._Controller__lftp_owner.status_future.result(timeout=3)
            owner.process()
            assert owner._lftp_status.adopted.statuses is result.statuses and result.complete == complete
            return result

        for process in (active, local, sources):
            process._ScannerProcess__run_inline_scan()
        poll([])
        running = [a] if event == "last" else [a, c]
        poll(running)
        shutil.copy2(remote / a.name, temp)
        sidecar.write_text("size=100\n0.pos=10\n")
        child.sendline(b"open")
        child.expect_exact(b"armed")
        active._ScannerProcess__run_inline_scan()
        poll(running)
        assert _record(owner, a.file_id)["local_size"] == 10
        witness = owner._Controller__model_builder.active_staging_custody(a.file_id)[0][1]
        assert witness[4] == "temporary_ctime"
        if event == "last":
            sidecar.unlink()
        else:
            sidecar.write_text("size=100\n0.pos=96\n")
        active._ScannerProcess__run_inline_scan()
        child.sendline(b"release")
        child.expect_exact(b"ready")
        sidecar.unlink(missing_ok=True)
        temp.rename(target)
        assert target.stat().st_ino == witness[1]
        if event == "replacement":
            target.rename(tmp_path / "previous")
            shutil.copy2(remote / a.name, target)
        versions.clear()
        successor.clear()
        result = poll([] if event == "last" else [c, d], complete=event != "partial")
        if event != "last":
            assert _record(owner, d.file_id)["view"]["status"] == "downloading"
        event_row = client.get(endpoint).json["peer_placement"]["native_polls"][-1]
        assert event_row["complete"] == (event != "partial")
        assert event_row["accepted_ns"] == str(owner._lftp_status.adopted.accepted_ns)
        assert (a.file_id in owner._pending_completions) == (event != "partial")
        row = _record(owner, a.file_id)
        assert target.exists() and not owner._pending_completions.regular.has_proof(a.file_id)
        check, = event_row["stage_checks"]
        assert check["completion_correlation"] == "completion:" + opaque_trace_correlation(a.file_id)
        assert int(event_row["end_ns"]) <= int(check["checked_ns"]) <= int(event_row["accepted_ns"])
        if event in ("held", "replacement"):
            assert check["outcome"] == ("still_open" if event == "held" else "stage_unverified")
            assert not result.staged_display and row["view"]["status"] != "moving"
            return
        assert check["outcome"] == ("verified_peer_writer" if event == "counterless" else "verified_measured")
        assert result.staged_display and row["view"]["status"] == "moving" and not row["view"]["actions"]
        assert versions[0][2].summary.project().visible_state == "moving"
        if event != "last":
            assert versions[0][0] < successor[0][0]
