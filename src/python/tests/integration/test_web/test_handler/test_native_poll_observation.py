"""The real admin reader must distinguish a rejected census from stale authority."""

from dataclasses import replace
from functools import partial
import gc
import json
from threading import Event
from unittest.mock import MagicMock

import pytest
from webtest import TestApp as Client

from common.performance_diagnostics import PerformanceDiagnosticsCollector
from controller import ModelBuilder, render_costs
from controller.peer_observation import PeerObservations
from lftp.job_status_parser import LftpJobStatusParser
from tests.integration.test_web.test_web_app import BaseTestWebApp
from tests.unittests.test_controller.test_scan.test_partial_coverage import _controller
from tests.unittests.test_lftp import test_lftp, test_status_census as frames
from web import WebAppBuilder


@pytest.mark.parametrize("mode", [
    "enabled", "disabled", "broken", "complete", "mismatch", "during_build", "stamp_error",
    "costs", "costs_error", "costs_disabled", "costs_gc", "costs_gc_error",
])
def test_poll_observation(tmp_path, monkeypatch, mode):
    web = BaseTestWebApp()
    web.setUp()
    try:
        populated = mode.startswith("costs")
        hold_build = populated or mode in ("during_build", "stamp_error")
        if populated:
            monkeypatch.setattr("tests.unittests.test_controller.test_private_copy_controller_isolation.ModelBuilder",
                                partial(ModelBuilder, publish_rendered_roots=False))
        with _controller(tmp_path, tmp_path / "final") as (owner, scan):
            if populated:
                for name, size in (("private-covered", 10), ("private-short", 5)):
                    for directory, count in ((tmp_path / "one" / "remote", 10), (tmp_path / "final" / "one", size)):
                        (directory / name).mkdir()
                        (directory / name / "leaf").write_bytes(b"x" * count)
                (tmp_path / "final" / "two" / "private-single").write_bytes(b"x")
            scan()
            if populated:
                # The first scan also commits markers. Warm the resulting
                # steady inputs before submitting the held worker.
                owner._Controller__model_builder.request_rebuild()
                owner.process()
            enabled = mode not in ("disabled", "costs_disabled")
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
            release = Event()
            if hold_build:
                if mode == "stamp_error":
                    monkeypatch.setattr("common.native_poll.stamp", MagicMock(side_effect=RuntimeError))
                native = backend._Lftp__run_command

                def hold(*args, **kwargs):
                    assert release.wait(5)
                    return native.return_value

                native.side_effect = hold
                builder = owner._Controller__model_builder
                build = builder.build_model

                def finish(*args, **kwargs):
                    release.set()
                    future.result(3)
                    return build(*args, **kwargs)

            try:
                assert owner._get_lftp_status_snapshot() is None
                future = owner._Controller__lftp_owner.status_future
                if hold_build:
                    callback = Event()
                    future.add_done_callback(lambda _: callback.set())
                    builder.request_rebuild()
                    with monkeypatch.context() as held:
                        held.setattr(builder, "build_model", finish)
                        callbacks = tuple(gc.callbacks)
                        if mode == "costs_gc":
                            lookup = render_costs._Costs.start_lookup

                            def collect_in_lookup(costs):
                                lookup(costs)
                                if not getattr(costs, "collected", False):
                                    costs.collected = True
                                    gc.collect(2)

                            held.setattr(render_costs._Costs, "start_lookup", collect_in_lookup)
                        if mode == "costs_gc_error":
                            held.setattr(render_costs._Pauses, "split", MagicMock(side_effect=RuntimeError))
                        if mode in ("costs_disabled", "costs_error"):
                            unavailable = MagicMock(side_effect=RuntimeError("optional timer unavailable"))
                            held.setattr(render_costs, "thread_time_ns", unavailable)
                        owner.process()
                        assert tuple(gc.callbacks) == callbacks
                    if mode in ("costs_disabled", "costs_error"):
                        assert unavailable.called is enabled
                    assert release.is_set() and callback.wait(2)
                    assert owner._Controller__lftp_owner.status_future is future
                    assert state.latest is None
                    if populated:
                        assert owner._Controller__model.file_count == 3
                    if enabled:
                        assert not client.get(endpoint).json["peer_placement"]["native_polls"]
            finally:
                release.set()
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
            if populated:
                assert b"private-" not in response.body
                assert owner._Controller__model.file_count == 5
            if not enabled:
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
            if mode == "during_build" or populated:
                assert event["cached_builds"] == 1 and event["cached_route"] == "full"
                times = [int(event[k]) for k in ("submitted_ns", "pending_ns", "cached_start_ns", "end_ns",
                                                 "worker_return_ns", "cached_rendered_ns", "cached_published_ns",
                                                 "harvest_ns", "accepted_ns")]
                assert times == sorted(times)
                assert int(event["callback_ns"]) >= int(event["worker_return_ns"])
                fields = {k: v for k, v in event.items() if k.startswith("render_")}
                if mode == "costs_error":
                    assert fields == {"render_detail": "unavailable"}
                elif populated:
                    assert fields.pop("render_detail") == "complete"
                    assert all(type(v) is int and v >= 0 for v in fields.values())
                    assert fields["render_regular"] == 1 and fields["render_folder"] == 2
                    assert fields["render_reused_children"] == fields["render_paired_children"] == 1, fields
                    assert fields["render_uncovered_children"] == 1 and fields["render_active_children"] == 0
                    for clock in ("wall", "cpu"):
                        assert all(f"render_{clock}_{p}_us" in fields for p in render_costs._PHASES)
                    elapsed = sum(fields["render_wall_" + p + "_us"] for p in render_costs._PHASES)
                    assert 0 < elapsed * 1000 <= int(event["cached_rendered_ns"]) - int(event["cached_start_ns"])
                    pauses = event["cached_gc"]
                    if mode == "costs_gc_error":
                        assert pauses == {"status": "unavailable"}
                    else:
                        assert pauses["status"] == "complete"
                        assert set(pauses["phases"]) == set(render_costs._PHASES)
                        for phase, values in pauses["phases"].items():
                            assert set(values) == {"count", "gen2", "wall_ns", "cpu_ns"}
                            assert all(type(v) is int and v >= 0 for v in values.values())
                            assert values["gen2"] <= values["count"]
                            for clock in ("wall", "cpu"):
                                assert values[clock + "_ns"] // 1000 <= fields[f"render_{clock}_{phase}_us"]
                        if mode == "costs_gc":
                            assert pauses["phases"]["lookup"]["gen2"] >= 1
                            assert pauses["phases"]["lookup"]["cpu_ns"] > 0
            elif mode == "stamp_error":
                assert "worker_return_ns" not in event and "harvest_ns" not in event
                assert "render_detail" not in event
            else:
                assert not any(key.startswith("render_") for key in event)
            if mode == "during_build":
                assert event["cached_gc"]["status"] == event["render_detail"] == "complete"
            if event.get("render_detail") != "complete":
                assert "cached_gc" not in event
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


@pytest.mark.parametrize("event", [
    "measured", "counterless", "partial", "held", "replacement", "last", "native", "disabled",
    "broken", "invalid_slots", "no_session", "reset",
    "precision_truncated", "precision_named", "precision_held", "precision_replaced",
    "precision_fraction", "precision_second", "precision_short", "precision_ftps", "precision_remote",
    "precision_new_read", "precision_remote_partial", "precision_growth",
])
def test_implicit_stage_handoff(tmp_path, event):
    import os
    import shutil
    import sys
    from contextlib import ExitStack
    from datetime import datetime, timedelta
    from unittest.mock import patch

    import pexpect

    from common import Constants, PathPair, native_poll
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
    precision = event.startswith("precision_")
    native = precision or event in ("native", "disabled", "broken")
    if event == "precision_ftps":
        context.config.lftp.protocol = "ftps"
    second = 1_700_000_000_000_000_000
    source_ns = second + 123_456_789
    enabled = event != "disabled"
    context.performance_diagnostics = PerformanceDiagnosticsCollector(lambda: enabled)
    backend = MagicMock(spec=Lftp)
    backend.last_status_poll_healthy = True
    a, c, d = _running(1, 95), _running(3, 10), _running(4, 1)
    d.total_transfer_state = (d.TransferState(None, None, None, None, None) if event == "counterless"
                              else d.TransferState(1, 100, 0, None, None))
    for job in (a, c, d):
        source = remote / job.name
        source.write_bytes(b"x" * 100)
        os.utime(source, (1700000000,) * 2)
    if precision:
        os.utime(remote / a.name, ns=(source_ns, source_ns))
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
            str(temp), str(peer_temp), event.removeprefix("precision_")], echo=False, timeout=5)
        stack.callback(child.close, force=True)
        if native:
            # Exercise the real transport selection and parser with a
            # local child in place of a connection to a remote server.
            with patch("lftp.lftp.pexpect.spawn", return_value=child), patch.object(child, "expect"), \
                    patch.object(Lftp, "_Lftp__setup"):
                backend = Lftp("host", 22, "user", None, protocol=context.config.lftp.protocol)
            backend._Lftp__run_command = MagicMock(return_value="")
            backend.exit = MagicMock()
        else:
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
        if native:
            assert backend.writer_session() == (child, 2)
        else:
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
        assert client.get(endpoint).json["enabled"] is enabled
        versions, successor = _observe(owner, a.file_id), _observe(owner, d.file_id)
        active, local, sources = owner.path_runtime.capture()._processes()

        def poll(rows, complete=True):
            runtime = owner._Controller__lftp_owner
            assert runtime.status_future is None
            read = backend._Lftp__run_command if native else backend._status_with_private_census
            requests = read.call_count
            if native:
                header = [f"[{row.id}] pget -c {remote / row.name} -o {stage}/" for row in rows]
                lead = "Now executing: " + "\n-".join(h + " -- 2.5 MiB/s" for h in header) + "\n"
                details = "".join(
                    f"{h}  -- 2.5 MiB/s\nsftp://user:@host/remote\n"
                    f"`{remote / row.name}', got {row.total_transfer_state.size_local} of 100 "
                    f"({row.total_transfer_state.percent_local}%) 1K/s eta:1s\n"
                    for h, row in zip(header, rows)
                )
                if not complete:
                    lead = lead.replace("2.5", "2.6")
                backend._Lftp__run_command.return_value = frames.PREFIX + lead + details if rows else ""
            else:
                backend._status_with_private_census.return_value = (rows, True, complete)
            owner._lftp_status.refresh_at()
            assert owner._get_lftp_status_snapshot() is None
            future = runtime.status_future
            assert future is not None
            result = future.result(timeout=3)
            assert result.healthy and read.call_count == requests + 1
            assert [(r.id, r.file_id) for r in result.statuses] == [(r.id, r.file_id) for r in rows]
            if event == "precision_new_read" and result.staged_display:
                os.utime(target, ns=(second + 1, second + 1))
                active._ScannerProcess__run_inline_scan()
            if event.startswith("precision_remote") and result.staged_display:
                changed = source_ns + 1
                os.utime(remote / a.name, ns=(changed, changed))
                sources._ScannerProcess__run_inline_scan()
            if event == "reset" and result.staged_display:
                target.rename(temp)
                sidecar.write_text("size=100\n0.pos=20\n")
                active._ScannerProcess__run_inline_scan()
            # Each response belongs to one explicit request. A slow handoff
            # must not submit another read of this same scripted frame.
            assert runtime.status_future is future
            with patch("controller.lftp_status_intake.accepted_status_poll_deadline",
                       return_value=datetime.now() + timedelta(minutes=1)):
                owner.process()
            assert runtime.status_future is None and read.call_count == requests + 1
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
        if event == "precision_growth":
            # The only Active snapshot before handoff races a growing transfer.
            temp.write_bytes(b"x" * 99)
            original = os.lstat
            grew = []

            def grow(path, *args, **kwargs):
                if path == str(temp) and not grew:
                    with temp.open("ab") as output:
                        output.write(b"x")
                    grew.append(path)
                return original(path, *args, **kwargs)

            with patch("os.lstat", grow):
                active._ScannerProcess__run_inline_scan()
            assert grew == [str(temp)]
        else:
            active._ScannerProcess__run_inline_scan()
        poll(running)
        assert _record(owner, a.file_id)["local_size"] == 10
        witness = owner._Controller__model_builder.active_staging_custody(a.file_id)[0][1]
        assert witness[4] == "temporary_ctime"
        if event == "last":
            sidecar.unlink()
        else:
            sidecar.write_text("size=100\n0.pos=96\n")
        if event != "precision_growth":
            active._ScannerProcess__run_inline_scan()
        child.sendline(b"release")
        child.expect_exact(b"ready")
        sidecar.unlink(missing_ok=True)
        temp.rename(target)
        assert target.stat().st_ino == witness[1]
        if precision:
            root = owner._Controller__model_builder.get_remote_source_root(a.file_id)
            assert root.mtime_ns == source_ns
            if event == "precision_short":
                target.write_bytes(b"x" * 99)
            if event == "precision_replaced":
                target.rename(tmp_path / "old")
                shutil.copy2(remote / a.name, target)
            stamp = {"precision_fraction": second + 1, "precision_second": second + 1_000_000_000}.get(event, second)
            os.utime(target, ns=(stamp, stamp))
            assert target.stat().st_mtime_ns == stamp
            if event == "precision_named":
                active._ScannerProcess__run_inline_scan()
        if event == "replacement":
            target.rename(tmp_path / "previous")
            shutil.copy2(remote / a.name, target)
        versions.clear()
        successor.clear()
        if event == "broken":
            candidate_failure = stack.enter_context(patch("common.native_poll.note_candidate", side_effect=RuntimeError))
            check_failure = stack.enter_context(patch("common.native_poll.note_stage", side_effect=RuntimeError))
            display_failure = stack.enter_context(patch.object(owner.peer_observations, "append_display", side_effect=RuntimeError))
        if event == "invalid_slots":
            backend.writer_session.return_value = child, None
        if event == "no_session":
            backend.writer_session.side_effect = RuntimeError
        # A partial listing retains the running owner while a fresh named
        # Active read must still agree exactly with the worker's Stage.
        complete = event not in ("partial", "precision_named", "precision_new_read", "precision_remote_partial")
        result = poll([] if event == "last" else [c, d], complete=complete)
        if event != "last":
            assert _record(owner, d.file_id)["view"]["status"] == "downloading"
        response = client.get(endpoint).json
        row = _record(owner, a.file_id)
        if event == "precision_growth":
            assert [_record(owner, job.file_id)["view"]["status"] for job in (a, c, d)] == [
                "moving", "downloading", "downloading",
            ], response["peer_placement"]["native_polls"][-1]["stage_candidates"]
        if event in ("disabled", "broken"):
            assert result.staged_display and row["view"]["status"] == "moving" and not row["view"]["actions"]
            assert versions[0][0] < successor[0][0] and target.exists()
            if event == "disabled":
                assert "peer_placement" not in response
            else:
                assert candidate_failure.called and check_failure.called and display_failure.called
            return
        section = response["peer_placement"]
        polls = section["native_polls"]
        assert polls[0]["stage_capture"] == "no_prior_receipt"
        assert polls[1]["stage_capture"] == "no_candidate"
        correlation = "completion:" + opaque_trace_correlation(a.file_id)
        assert {"completion_correlation": correlation, "outcome": "active_absent"} in polls[2]["stage_candidates"]
        event_row = polls[-1]
        assert event_row["stage_prior_ns"] == polls[-2]["accepted_ns"]
        if event in ("invalid_slots", "no_session"):
            assert event_row["stage_capture"] == ("invalid_slots" if event == "invalid_slots" else "session_unavailable")
            assert not result.staged_display and row["view"]["status"] != "moving"
            return
        assert event_row["stage_capture"] == "bound"
        assert {"completion_correlation": correlation, "outcome": "captured"} in event_row["stage_candidates"]
        assert event_row["complete"] == complete
        assert event_row["accepted_ns"] == str(owner._lftp_status.adopted.accepted_ns)
        assert (a.file_id in owner._pending_completions) == complete
        assert not owner._pending_completions.regular.has_proof(a.file_id)
        check, = event_row["stage_checks"]
        assert check["completion_correlation"] == "completion:" + opaque_trace_correlation(a.file_id)
        assert int(event_row["end_ns"]) <= int(check["checked_ns"]) <= int(event_row["accepted_ns"])
        if event in ("precision_fraction", "precision_second", "precision_short", "precision_ftps"):
            assert check["outcome"] == "source_changed" and not result.staged_display
            assert row["view"]["status"] != "moving"
            return
        if event in ("held", "replacement", "precision_held", "precision_replaced"):
            assert event_row["stage_worker"] == "no_proof"
            assert check["outcome"] == ("still_open" if event.endswith("held") else "stage_unverified")
            assert not result.staged_display and row["view"]["status"] != "moving"
            return
        assert event_row["stage_worker"] == "verified", check["outcome"]
        display, = section["stage_display"]
        assert display["completion_correlation"] == correlation and display["accepted_ns"] == event_row["accepted_ns"]
        assert int(display["checked_ns"]) >= int(event_row["accepted_ns"])
        assert set(display) == {"completion_correlation", "outcome", "accepted_ns", "checked_ns"}
        if event.startswith("precision_remote"):
            assert owner._Controller__model_builder.get_remote_source_root(a.file_id).mtime_ns == source_ns + 1
            assert result.staged_display[0].writer.source.modified == source_ns
            assert display["outcome"] == ("candidate_state" if complete else "omission_changed")
            assert row["view"]["status"] != "moving"
            return
        if event in ("reset", "precision_new_read"):
            assert display["outcome"] == "active_conflict" and row["view"]["status"] != "moving"
            return
        assert display["outcome"] == "offered" and target.exists()
        assert check["outcome"] == ("verified_peer_writer" if event == "counterless" else "verified_measured")
        assert result.staged_display and row["view"]["status"] == "moving" and not row["view"]["actions"]
        assert versions[0][2].summary.project().visible_state == "moving"
        if event != "last":
            assert versions[0][0] < successor[0][0]
        if event in ("precision_truncated", "precision_growth"):
            assert row["transferred_size"] == 95 and row["view"]["percent"] == 100
            assert not (final / a.name).exists()
            active._ScannerProcess__run_inline_scan()
            poll([c, d])
            assert (final / a.name).read_bytes() == (remote / a.name).read_bytes()
            assert not target.exists() and _record(owner, a.file_id)["view"]["status"] == "downloaded"
        if event == "native":
            assert str(tmp_path) not in json.dumps(section)
            for _ in range(130):
                owner.peer_observations.append_display(event_row["generation"], display)
            bounded = client.get(endpoint).json["peer_placement"]
            assert len(bounded["stage_display"]) == bounded["display_limit"] == 128
            client.post(endpoint.split("?")[0] + "/reset")
            owner.peer_observations.append_display(context.performance_diagnostics.duration_generation(), display)
            assert not client.get(endpoint).json["peer_placement"]["stage_display"]
            capped = {}
            for i in range(40):
                native_poll.note_candidate(capped, str(i), "captured")
            assert len(capped["stage_candidates"]) == 32 and capped["stage_candidates_truncated"]
