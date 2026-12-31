"""A queued file can wait for its journal while a separate folder keeps updating."""

import json
from contextlib import ExitStack
from dataclasses import replace
from threading import Event
from unittest.mock import Mock, patch

import pytest

from common import PerformanceDiagnosticsCollector
from controller import Controller, render_progress
from controller.peer_observation import PeerObservations
from controller.queue_resets import JournalReset, QueueResets
from model import ModelFile
from tests.unittests.test_controller.test_during_folder_read import _running_folder
from tests.unittests.test_controller.test_independent_download_updates import _drive, _submit
from tests.unittests.test_controller.test_render_progress import _blocked, _stream, _Subscriber


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("case", [
    "settled", "journal", "disabled", "broken", "finished", "failed", "ownership", "missing",
    "replaced", "sequence", "withdrawn", "unacknowledged", "stop", "stop_peer", "overlap",
    "reset", "changed_job", "session", "cancel", "shutdown",
    "peer_running", "peer_waiting", "peer_changed",
])
def test_mirror_measurement_while_accepted_queue_waits(tmp_path, pair, case):
    pending = case != "settled"
    advancing = case in ("settled", "journal", "disabled", "broken", "finished", "peer_running", "peer_waiting")
    with _running_folder(tmp_path, pair) as setup, ExitStack() as stack:
        controller, key, second, other, engine, command, frame, settle = setup
        owner = controller._Controller__lftp_owner
        state = owner.status
        model = controller._Controller__model
        dispatches = controller._Controller__pending_queues
        entered, finish = Event(), Event()
        prior = 27
        expected_calls = 3
        stage = tmp_path / pair / "stage"
        target = second

        def jobs(size, additional):
            payload = frame(size).splitlines(keepends=True)
            waiting = []
            running = case in ("peer_running", "peer_changed")
            if running:
                job = f"[6] pget -c {second} -o {stage}/"
                payload.insert(3, f"\t-{job} -- 20.00 MiB/s\n")
                payload.append(f" {job}  -- 20.00 MiB/s\n\tsftp://user@host/remote\n"
                               f"\t`{second}', got 20 of 100 (20%) 1.0M/s eta:2s\n")
            elif case == "peer_waiting":
                waiting.append(second)
            if additional:
                waiting.append(target)
            if waiting:
                payload.insert(4 if running else 3, "\tCommands queued:\n" + "".join(
                    f"\t{i}. pget -c {path} -o {stage}/\n" for i, path in enumerate(waiting, 1)))
            return "".join(payload)

        if case.startswith("peer_"):
            with patch.object(engine, "queue", return_value=True) as launch:
                first = _submit(controller, Controller.Command.Action.QUEUE, other)
                with patch.object(controller, "_get_lftp_status_snapshot", return_value=None):
                    _drive(controller, lambda: first)
                assert first == ["ok"]
                launch.assert_called_once()
            command.return_value = jobs(33, False)
            state.refresh_at()
            assert controller._get_lftp_status_snapshot() is None
            initial = owner.status_future.result(timeout=2)
            assert initial.healthy and initial.complete and len(initial.statuses) == 2
            with patch.object(state, "consume", settle):
                controller.runtime_turn.run()
            assert command.call_count == 3 and state.adopted.statuses is initial.statuses
            target = second.parent / "last.bin"
            other = ModelFile.build_file_id(target.name, pair)
            prior = 33
            expected_calls = 4

        def hold(check, current):
            entered.set()
            assert finish.wait(7)
            if case == "failed":
                raise OSError("journal unavailable")

        if pending:
            resets = controller._queue_resets = QueueResets(controller.wake_process)
            stack.callback(resets.close)
            stack.callback(finish.set)
            stack.enter_context(patch.object(JournalReset, "run", hold))
        with patch.object(engine, "queue", return_value=True) as launch:
            answer = _submit(controller, Controller.Command.Action.QUEUE, other)
            with patch.object(controller, "_get_lftp_status_snapshot", return_value=None):
                _drive(controller, lambda: entered.is_set() if pending else answer)
            launch.assert_called_once()
        attempt = dispatches[other]
        assert attempt.acknowledged and attempt.awaiting_journal is pending
        assert answer == ([] if pending else ["ok"])
        assert state.adopted is None and state.latest is None
        assert model.published_file(key).transferred_size == prior
        metrics = PerformanceDiagnosticsCollector(lambda: case != "disabled")
        controller._Controller__context.performance_diagnostics = metrics
        generation = metrics.duration_generation()
        controller.peer_observations = observed = PeerObservations()
        if case == "broken":
            observed.append_admission = Mock(side_effect=RuntimeError("observation failed"))
        owner.request_observer = observed.request
        if pending:
            original = resets.pending[other]
            if case == "missing":
                del resets.pending[other]
                stack.callback(resets.pending.__setitem__, other, original)
        listener = _Subscriber(model, key)
        model.add_listener(listener)
        requested, deliver = Event(), Event()

        def delayed(*args, **kwargs):
            requested.set()
            assert deliver.wait(5)
            assert command.call_count == expected_calls
            response = jobs(0 if case == "reset" else 42, True)
            if case == "changed_job":
                return response.replace("[5]", "[9]")
            if case == "peer_changed":
                return response.replace("[6]", "[7]")
            return response

        def alter():
            if case in ("finished", "failed"):
                finish.set()
                if case == "failed":
                    assert isinstance(original.future.exception(timeout=2), OSError)
                else:
                    assert original.future.result(timeout=2) is None
            elif case == "ownership":
                resets.pending[other] = replace(original, current=lambda: False)
            elif case == "replaced":
                resets.pending[other] = replace(original)
            elif case == "sequence":
                dispatches.next_sequence(other)
            elif case == "withdrawn":
                attempt.awaiting_journal = False
            elif case == "unacknowledged":
                attempt.acknowledged = False
            elif case in ("stop", "stop_peer"):
                controller._Controller__persist.stopped_file_names.add(other if case == "stop" else key)
            elif case == "session":
                controller._Controller__active_scan_process._ScannerProcess__session_token = "new"
            elif case == "cancel":
                owner.discard_status()
            elif case == "shutdown":
                owner.begin_closing()

        routes = render_progress.queue_transfer_paths

        def paths(file, roots):
            route = routes(file, roots)
            if case == "overlap" and file.file_id == other:
                return route[:2] + (routes(model.get_file(key), roots)[1],)
            return route

        command.side_effect = delayed
        stack.enter_context(patch.object(render_progress, "queue_transfer_paths", paths))
        stream = _stream(controller, "one")
        stack.callback(stream.close)
        try:
            with _blocked(controller) as turn:
                assert requested.wait(1)
                poll = owner.status_future
                assert poll is not None and not poll.done()
                alter()
                deliver.set()
                response = poll.result(timeout=2)
                assert response.healthy and response.complete
                assert not turn.done() and command.call_count == expected_calls
                if not advancing:
                    assert not listener.ready.wait(.15)
                    assert model.published_file(key).transferred_size == prior and not answer
                    if case == "missing":
                        decisions = observed.snapshot(generation)["render_admissions"]
                        assert any(e["reason"] == "missing_queue_reset" for e in decisions)
                    return
                assert response.positive
                assert any(row.file_id == key and row.total_transfer_state.size_local == 42
                           for row in response.statuses)
                assert listener.ready.wait(.8)
                assert model.published_file(key).transferred_size == 42
                assert owner.status_future is None and state.adopted.statuses is response.statuses
                assert controller.get_model_root_updates("one", [key])["records"][0]["transferred_size"] == 42
                event = json.loads(next(stream).split("data: ", 1)[1])
                assert any(r["file_id"] == key and r["transferred_size"] == 42 for r in event["records"])
                if pending and case != "finished":
                    assert not answer and not resets.pending[other].future.done()
                    assert dispatches[other] is attempt and attempt.awaiting_journal and attempt.acknowledged
                    assert not dispatches.owns_file_check(other, attempt.operation_sequence)
                if case in ("journal", "settled"):
                    records = observed.snapshot(generation)
                    taken = records["native_requests"]
                    assert [x["phase"] for x in taken] == ["submitted", "taken"]
                    assert taken[0]["submitted_ns"] == taken[1]["submitted_ns"]
                    bound, = [e for e in records["render_admissions"] if e["reason"] == "folder_read"]
                    assert bound["evidence"] == {"journal_pending": pending}
                assert not turn.done() and command.call_count == expected_calls
                state.refresh_at(state.expires_at)
        finally:
            deliver.set()
            if case in ("ownership", "replaced"):
                resets.pending[other] = original
        if pending:
            finish.set()
            with patch.object(controller, "_get_lftp_status_snapshot", return_value=None):
                _drive(controller, lambda: answer)
        assert answer == ["ok"] and command.call_count == expected_calls
        children = controller.get_model_page("one", 10, parent_file_id=key)["records"]
        assert [(r["name"], r["transferred_size"]) for r in children] == [("payload.bin", 42)]
        assert all(size == 42 for _, size in listener.records)
