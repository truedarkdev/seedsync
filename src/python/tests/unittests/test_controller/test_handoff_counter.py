"""A newer Active result can confirm a peer while a retirement rebuild is held."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime, timedelta
import os
import shutil
import sys
from threading import Event
from unittest.mock import patch

import pexpect
import pytest

from common.breadcrumb_trace import opaque_trace_correlation
from common.performance_diagnostics import PerformanceDiagnosticsCollector
from controller import ModelBuilder, omitted_stage
from controller.render_progress import RenderProgress
from model import ActiveProgressOverlay
from tests.unittests.test_controller.test_default_mirror_handoff import _default_mirror_controller
from tests.unittests.test_controller.test_deferred_regular_handoff import _record, _running
from tests.unittests.test_controller.test_render_progress import _Subscriber


@pytest.mark.skipif(sys.platform != "linux", reason="requires native descriptor evidence")
@pytest.mark.parametrize("event", [
    "fresh", "same", "base", "reset", "behind", "malformed", "replaced", "newer", "late", "failed",
    "session", "overlap", "busy", "unlisted", "pending", "pending_disabled", "pending_broken",
])
def test_unread_checkpoint_beside_closed_writer(tmp_path, event):
    pending = event.startswith("pending")
    metrics = PerformanceDiagnosticsCollector(lambda: event != "pending_disabled") if pending else None
    generation = metrics.duration_generation() if metrics is not None else None
    startup_metrics = None if event == "pending_disabled" else metrics
    with _default_mirror_controller(tmp_path, diagnostics=startup_metrics) as fixture, ExitStack() as stack:
        owner, remote, stage, final, active, local, sources, poll, _ = fixture
        owner._Controller__context.performance_diagnostics = metrics
        engine = owner._Controller__lftp
        builder, model = owner._Controller__model_builder, owner._Controller__model
        state, runtime = owner._lftp_status, owner._Controller__lftp_owner

        def job(index, count):
            row = _running(index, count)
            row.remote_path, row.local_path = str(remote / row.name), str(stage) + "/"
            return row

        peer, closing = job(2, 71), job(3, 95)
        key, target = peer.file_id, closing.file_id
        for row in peer, closing:
            (remote / row.name).write_bytes(b"x" * 100)
            os.utime(remote / row.name, (1_700_000_000,) * 2)
        for scanner in active, local, sources:
            scanner._ScannerProcess__run_inline_scan()
        poll([])
        poll([peer, closing])
        for row, count in ((peer, 60), (closing, 80)):
            shutil.copy2(remote / row.name, stage / (row.name + ".lftp"))
            (stage / (row.name + ".lftp.lftp-pget-status")).write_text(f"size=100\n0.pos={count}\n")
        active._ScannerProcess__run_inline_scan()
        builder.request_rebuild()
        poll([job(2, 71), job(3, 95)])
        assert key in owner._Controller__updater._checkpoint_ownership._committed
        payload = stage / (peer.name + ".lftp")
        temp = stage / (closing.name + ".lftp")
        writer = pexpect.spawn(sys.executable, ["-u", "-c",
            "import sys; f=open(sys.argv[1],'ab'); g=open(sys.argv[2],'ab'); "
            "print('ready'); input(); g.close(); print('closed'); input()", str(payload), str(temp)],
            timeout=3, echo=False)
        stack.callback(writer.close, force=True)
        writer.expect_exact(b"ready")
        engine.writer_session.return_value = (writer, 2)
        if event != "base":
            assert model.publish_active_lftp_root_counters(
                {key: ActiveProgressOverlay(74, 74, 123, 2), target: ActiveProgressOverlay(99, 99, 123, 0)},
                {key: (2, "pget"), target: (3, "pget")}, lambda _: True, owner.transfer_lifecycle.epoch,
            )[1] == "accepted"
        writer.sendline(b"close")
        writer.expect_exact(b"closed")
        (stage / (closing.name + ".lftp.lftp-pget-status")).unlink()
        temp.rename(stage / closing.name)
        listener = _Subscriber(model, key)
        model.add_listener(listener)
        census = engine._status_with_private_census
        requests = census.call_count
        census.return_value = ([job(2, 77)], True, True)
        started, resume, observed = Event(), Event(), Event()
        probe, build, observe = omitted_stage._observe, ModelBuilder.build_model, RenderProgress.observe

        def delayed(backend, candidate, *args):
            if candidate.key == target:
                started.set()
                assert resume.wait(3)
            return probe(backend, candidate, *args)

        def cached(private, **kwargs):
            resume.set()
            assert observed.wait(3)
            return build(private, **kwargs)

        def capture(lane, pending):
            decision = observe(lane, pending)
            observed.set()
            assert not decision and len(pending.read().staged_display) == 1
            return decision

        # The cached render leaves the staged observation for authoritative intake.
        with patch.object(omitted_stage, "_observe", delayed), patch.object(ModelBuilder, "build_model", cached), \
                patch.object(RenderProgress, "observe", capture):
            state.refresh_at()
            assert owner._get_lftp_status_snapshot() is None
            future = runtime.status_future
            assert started.wait(2)
            builder.request_rebuild()
            owner.process()
        assert runtime.status_future is future and observed.is_set()
        result = future.result(timeout=2)
        assert result.complete and result.healthy and result.staged_display[0].writer.key == target
        assert _record(owner, key)["transferred_size"] == (71 if event == "base" else 74)
        builder.request_rebuild()
        updater = owner._Controller__updater
        prepare = updater._prepare_rebuild
        unread = []
        returns = []
        if pending:
            ready, deliver = Event(), Event()
            producer = stack.enter_context(ThreadPoolExecutor(1))
            stack.callback(deliver.set)
            emit = active._ScannerProcess__publish_result

            def delayed_result(snapshot):
                ready.set()
                assert deliver.wait(4)
                emit(snapshot)

            stack.enter_context(patch.object(active, "_ScannerProcess__publish_result", delayed_result))
            if event == "pending_broken":
                refused = stack.enter_context(patch.object(
                    owner.peer_observations, "append_display", side_effect=RuntimeError("unavailable"),
                ))

        def advance(*args, **kwargs):
            if event != "same":
                if event == "replaced":
                    payload.rename(tmp_path / "displaced")
                    shutil.copy2(remote / peer.name, payload)
                value = {"reset": 0, "behind": 76, "malformed": "bad"}.get(event, 83)
                (stage / (peer.name + ".lftp.lftp-pget-status")).write_text(f"size=100\n0.pos={value}\n")
                if pending:
                    returns.append(producer.submit(active._ScannerProcess__run_inline_scan))
                    assert ready.wait(2) and active._unread_results() == ()
                    return prepare(*args, **kwargs)
                active._ScannerProcess__run_inline_scan()
                snapshot, = active._unread_results()
                if event == "failed":
                    snapshot.failed = True
                if event == "unlisted":
                    snapshot.files = [f for f in snapshot.files if f.name != peer.name]
                if event == "newer":
                    active._ScannerProcess__run_inline_scan()
                if value == 83 and event != "unlisted":
                    leaf, = [f for f in snapshot.files if f.name == peer.name]
                    assert leaf.status_sidecar_coverage == (83, 100) and leaf.size == 83
                unread.append(snapshot)
            return prepare(*args, **kwargs)

        publish = model.publish_active_lftp_root_counters
        confirmations = []

        def overtake(overlays, *args, **kwargs):
            if key in overlays and overlays[key].transferred_size == 77:
                confirmations.append(key)
                if event == "late":
                    active._ScannerProcess__run_inline_scan()
                if event == "session":
                    with patch.object(engine, "writer_session", return_value=(writer, 3)):
                        return publish(overlays, *args, **kwargs)
                if event == "overlap":
                    with patch("controller.render_progress.configured_transfers_overlap", return_value=True):
                        return publish(overlays, *args, **kwargs)
                if event == "busy":
                    with active._ScannerProcess__queue.mutex:
                        return publish(overlays, *args, **kwargs)
            return publish(overlays, *args, **kwargs)

        entered, release = Event(), Event()

        def held(private, **kwargs):
            entered.set()
            assert release.wait(3)
            return build(private, **kwargs)

        stack.enter_context(patch.object(updater, "_prepare_rebuild", advance))
        stack.enter_context(patch.object(ModelBuilder, "build_model", held))
        late = event in ("late", "session", "overlap", "busy")
        if late:
            stack.enter_context(patch.object(model, "publish_active_lftp_root_counters", overtake))
        stack.enter_context(patch("controller.lftp_status_intake.accepted_status_poll_deadline",
                                  return_value=datetime.now() + timedelta(seconds=5)))
        with ThreadPoolExecutor(1) as pool:
            turn = pool.submit(owner.process)
            try:
                assert entered.wait(2)
                assert not turn.done() and state.latest is state.adopted and state.latest.statuses is result.statuses
                assert runtime.status_future is None and census.call_count == requests + 1
                assert _record(owner, key)["transferred_size"] == (77 if event in ("base", "same", "fresh") else 74)
                assert model.get_file(key).transferred_size == 71
                assert _record(owner, target)["view"]["status"] == "downloading"
                if unread:
                    assert active._unread_results()[0] is unread[0]
                if late:
                    assert confirmations == [key]
                if pending:
                    evidence = owner.peer_observations.snapshot(generation)["stage_display"]
                    if event == "pending":
                        entry, = evidence
                        assert entry["outcome"] == "peer_active_pending"
                        assert entry["accepted_ns"] == str(state.adopted.accepted_ns)
                        assert entry["completion_correlation"] == "completion:" + opaque_trace_correlation(target)
                    else:
                        assert not evidence
                        if event == "pending_broken":
                            refused.assert_called_once()
                    deliver.set()
                    returns[0].result(timeout=2)
                    assert len(active._unread_results()) == 1
                    assert _record(owner, key)["transferred_size"] == 74
            finally:
                release.set()
                turn.result(timeout=3)
        assert _record(owner, key)["transferred_size"] == 77
        assert _record(owner, target)["view"]["status"] == "moving"
        assert not _record(owner, target)["view"]["actions"] and not (final / closing.name).exists()
        assert state.adopted.statuses is result.statuses and census.call_count == requests + 1
        counts = [count for _, count in listener.records]
        assert counts and counts == sorted(counts) and counts[-1] == 77
