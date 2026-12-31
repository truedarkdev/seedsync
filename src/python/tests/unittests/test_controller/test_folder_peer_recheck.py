"""A separate folder can advance while a regular file awaits its first checkpoint."""

from contextlib import ExitStack
from dataclasses import replace
from datetime import datetime, timedelta
import json
from threading import Event
from unittest.mock import Mock, patch

import pytest

from common import Constants, PerformanceDiagnosticsCollector
from controller import Controller, render_progress
from controller.peer_observation import PeerObservations
from controller.queue_resets import JournalReset, QueueResets
from model import ModelFile
from tests.unittests.test_controller.test_during_folder_read import _running_folder
from tests.unittests.test_controller.test_independent_download_updates import _drive, _submit
from tests.unittests.test_controller.test_render_progress import _blocked, _stream, _Subscriber


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("case", [
    "initial", "repaired", "journal", "journal_repaired", "settled", "disabled", "broken",
    "new_scan", "busy", "session", "expired", "replaced_check", "wrong_job", "new_marker", "withdrawn",
    "new_epoch", "stop", "overlap", "replaced_file", "replaced_folder", "reset", "closing", "cancel",
    "no_projection", "missing_check", "after_intake", "after_scan", "changed_projection_path", "late_marker",
])
def test_folder_advances_during_peer_checkpoint_recheck(tmp_path, pair, case):
    waiting = case not in ("initial", "repaired", "settled")
    repair = case in ("repaired", "journal_repaired")
    advancing = case in ("initial", "repaired", "journal", "journal_repaired", "settled", "disabled", "broken")
    with _running_folder(tmp_path, pair) as setup, ExitStack() as stack:
        controller, key, peer, peer_id, engine, command, frame, settle = setup
        owner = controller._Controller__lftp_owner
        state = owner.status
        model, builder = controller._Controller__model, controller._Controller__model_builder
        scanner = controller._Controller__active_scanner
        process = controller._Controller__active_scan_process
        checks = controller._Controller__updater._checkpoint_ownership
        markers = controller._Controller__malformed_status_only_file_ids
        stage = tmp_path / pair / "stage"
        target = peer.parent / "last.bin"
        target_id = ModelFile.build_file_id(target.name, pair)

        def launch(file_id, entered=None):
            with patch.object(engine, "queue", return_value=True) as backend:
                reply = _submit(controller, Controller.Command.Action.QUEUE, file_id)
                with patch.object(controller, "_get_lftp_status_snapshot", return_value=None):
                    _drive(controller, lambda: reply if entered is None else entered.is_set())
                backend.assert_called_once()
            assert reply == (["ok"] if entered is None else [])
            return reply

        def jobs(size, more=False):
            payload = frame(size).splitlines(keepends=True)
            regular = f"[6] pget -c {peer} -o {stage}/"
            payload.insert(3, f"\t-{regular} -- 20.00 MiB/s\n")
            if more and (waiting or case == "settled"):
                payload.insert(4, f"\tCommands queued:\n\t1. pget -c {target} -o {stage}/\n")
            line = f"\t`{peer}', got 20 of 100 (20%) 1.0M/s eta:2s\n" if more else ""
            payload.append(f" {regular}  -- 20.00 MiB/s\n\tsftp://user@host/remote\n{line}")
            return "".join(payload)

        launch(peer_id)
        command.return_value = jobs(33)
        state.refresh_at()
        assert controller._get_lftp_status_snapshot() is None
        first = owner.status_future.result(timeout=2)
        assert first.healthy and first.complete and len(first.statuses) == 2
        with patch.object(state, "consume", settle):
            controller.runtime_turn.run()
        assert command.call_count == 3 and state.adopted.statuses is first.statuses
        assert model.published_file(key).transferred_size == 33
        assert model.published_file(peer_id).transferred_size is None
        controller._Controller__context.config.lftp.use_temp_file = True
        scanner._MultiPathActiveScanner__use_temp_file = True
        for source in scanner._MultiPathActiveScanner__scanners.values():
            source.set_lftp_temp_suffix(Constants.LFTP_TEMP_FILE_SUFFIX)

        def scan(ready):
            scanner.set_active_files([(peer.name, pair, pair)])
            if ready:
                (stage / "next.bin.lftp").write_bytes(b"x" * 75)
            (stage / "next.bin.lftp.lftp-pget-status").write_bytes(
                b"size=100\n0.pos=20\n" if ready else b"size=-2\n0.pos=0\n")
            process.run_loop()
            state.refresh_at(state.expires_at)
            builder.request_rebuild()
            with patch.object(controller, "_get_lftp_status_snapshot", return_value=None):
                controller.runtime_turn.run()

        scan(False)
        if repair:
            scan(True)
        started, finish = Event(), Event()

        def hold(check, current):
            started.set()
            assert finish.wait(7)

        if waiting:
            resets = controller._queue_resets = QueueResets(controller.wake_process)
            stack.callback(resets.close)
            stack.callback(finish.set)
            stack.enter_context(patch.object(JournalReset, "run", hold))
            answer = launch(target_id, started)
        elif case == "settled":
            launch(target_id)
        check = checks.rechecks[peer_id]
        assert markers == {peer_id} and check.recovered is repair
        prior = next(row for row in state.rows if row.file_id == peer_id)
        assert not controller._Controller__updater._continues_regular_counter(prior, False)
        assert builder.get_lftp_status(peer_id) is not prior
        assert model.published_file(key).transferred_size == 33
        metrics = PerformanceDiagnosticsCollector(lambda: case != "disabled")
        controller._Controller__context.performance_diagnostics = metrics
        generation = metrics.duration_generation()
        controller.peer_observations = observed = PeerObservations()
        if case == "broken":
            observed.append_admission = Mock(side_effect=RuntimeError("observation failed"))
        owner.request_observer = observed.request
        listener = _Subscriber(model, key)
        model.add_listener(listener)
        stream = _stream(controller, "one")
        stack.callback(stream.close)
        requested, deliver = Event(), Event()

        def delayed(*args, **kwargs):
            requested.set()
            assert deliver.wait(5)
            assert command.call_count == 4
            response = jobs(0 if case == "reset" else 42, more=True)
            if case == "replaced_file":
                return response.replace("[6]", "[7]")
            if case == "replaced_folder":
                return response.replace("[5]", "[7]")
            return response

        def alter():
            if case == "session":
                process._ScannerProcess__session_token = "new"
            elif case == "expired":
                check.owner = replace(check.owner, expiry=datetime.now() - timedelta(seconds=1))
            elif case == "replaced_check":
                checks.rechecks[peer_id] = replace(check)
            elif case == "wrong_job":
                check.owner = replace(check.owner, job=(7, "pget"))
            elif case == "no_projection":
                check.projection = None
            elif case == "missing_check":
                del checks.rechecks[peer_id]
            elif case == "changed_projection_path":
                check.projection.local_path = str(stage.parent / "other")
            elif case == "new_marker":
                markers.add(key)
            elif case == "withdrawn":
                markers.clear()
            elif case == "new_epoch":
                check.owner = replace(check.owner, lifecycle_epoch=check.owner.lifecycle_epoch + 1)
            elif case == "stop":
                controller._Controller__persist.stopped_file_names.add(peer_id)
            elif case == "new_scan":
                process.run_loop()
            elif case == "cancel":
                owner.discard_status()
            elif case == "closing":
                owner.begin_closing()

        routes = render_progress.queue_transfer_paths

        def paths(file, roots):
            route = routes(file, roots)
            if case == "overlap" and file.file_id == peer_id:
                return route[:2] + (routes(model.get_file(key), roots)[1],)
            return route

        intake_changed = Event()

        def consumed(*args, **kwargs):
            result = settle(*args, **kwargs)
            if result.fresh_healthy and case in ("after_intake", "after_scan", "late_marker"):
                if case == "after_intake":
                    checks.rechecks[peer_id] = replace(check)
                elif case == "after_scan":
                    process.run_loop()
                else:
                    markers.add(target_id)
                intake_changed.set()
            return result

        command.side_effect = delayed
        stack.enter_context(patch.object(render_progress, "queue_transfer_paths", paths))
        try:
            with patch.object(state, "consume", consumed), _blocked(controller) as turn:
                assert requested.wait(1)
                poll = owner.status_future
                assert poll is not None and not poll.done()
                alter()
                with ExitStack() as held:
                    if case == "busy":
                        held.enter_context(process.root_scan_admission_lock)
                    deliver.set()
                    result = poll.result(timeout=2)
                    assert command.call_count == 4 and result.healthy and result.complete and not turn.done()
                    if not advancing:
                        if case in ("after_intake", "after_scan", "late_marker"):
                            assert intake_changed.wait(1)
                        assert not listener.ready.wait(.15)
                        assert model.published_file(key).transferred_size == 33
                        return
                    assert listener.ready.wait(1), [(v["phase"], v["reason"], v.get("evidence"), v["skipped"])
                                                    for v in observed.snapshot(generation)["render_admissions"]]
                assert owner.status_future is None and state.adopted.statuses is result.statuses
                assert model.published_file(key).transferred_size == 42
                assert controller.get_model_root_updates("one", [key])["records"][0]["transferred_size"] == 42
                event = json.loads(next(stream).split("data: ", 1)[1])
                assert any(r["file_id"] == key and r["transferred_size"] == 42 for r in event["records"])
                if not repair:
                    assert markers == {peer_id} and checks.rechecks[peer_id] is check
                    assert model.published_file(peer_id).transferred_size is None
                if waiting:
                    assert not answer and not resets.pending[target_id].future.done()
                assert not turn.done() and command.call_count == 4
        finally:
            deliver.set()
        if waiting:
            finish.set()
            with patch.object(controller, "_get_lftp_status_snapshot", return_value=None):
                _drive(controller, lambda: answer)
            assert answer == ["ok"]
        assert command.call_count == 4 and model.published_file(key).transferred_size == 42
        assert (peer_id in markers) is not repair
        if case in ("journal", "initial"):
            entries = observed.snapshot(generation)["render_admissions"]
            assert any(r["reason"] == "folder_poll_ready" and r["skipped"].get("peer_recheck") == 1
                       for r in entries)
