"""One Queue census can interrupt a private render without creating another poll owner."""

import json
from contextlib import ExitStack
from datetime import datetime
from threading import Event, get_ident
from unittest.mock import patch

import pytest

from common import PerformanceDiagnosticsCollector
from controller import Controller, ModelBuilder
from controller.peer_observation import PeerObservations
from controller.queue_resets import JournalReset, QueueResets
from controller.render_progress import RenderProgress
from model import ModelFile
from tests.unittests.test_controller.test_independent_download_updates import _downloads, _drive, _submit
from tests.unittests.test_controller.test_render_progress import _stage_backed_jobs, _blocked, _Subscriber, _stream


@pytest.mark.parametrize("pair,event", [
    ("one", "advance"), ("two", "advance"), ("one", "journal"), ("two", "journal"),
    ("one", "queue"), ("two", "stop"), ("one", "disabled"), ("two", "broken"),
    ("one", "scan"), ("two", "session"), ("one", "retired"), ("one", "sequence"),
    ("one", "expired"), ("two", "shutdown"), ("one", "pending"), ("one", "cancel"),
    ("one", "failed"), ("two", "replacement"), ("one", "reset"), ("two", "missing"),
])
def test_queue_render_serves_another_read_before_release(tmp_path, pair, event):
    with _downloads(tmp_path) as controller, ExitStack() as stack:
        (tmp_path / pair / "remote" / "extra.bin").write_bytes(b"extra")
        keys, command = _stage_backed_jobs(controller, tmp_path, pair, waiting=1)
        owner = controller._Controller__lftp_owner
        engine = controller._Controller__lftp
        state = owner.status
        model = controller._Controller__model
        frame = command.return_value

        def measured(n):
            return frame.replace("got 60 of 100 (60%)", f"got {n} of 100 ({n}%)")

        command.return_value = measured(30)
        state.refresh_at()
        assert controller._get_lftp_status_snapshot() is None
        prior = owner.status_future.result(timeout=2)
        consume = state.consume

        def settle(*args, **kwargs):
            intake = consume(*args, **kwargs)
            if intake.fresh_healthy:
                state.refresh_at(state.expires_at)
            return intake

        with patch.object(state, "consume", settle):
            controller.runtime_turn.run()
        assert state.adopted.statuses is prior.statuses and command.call_count == 1
        assert [model.get_file(k).transferred_size for k in keys] == [30, 30]
        epoch = state.adopted.epoch
        controller._Controller__context.performance_diagnostics = metrics = PerformanceDiagnosticsCollector(
            lambda: event != "disabled")
        generation = metrics.duration_generation()
        controller.peer_observations = records = PeerObservations()
        if event == "broken":
            stack.enter_context(patch.object(records, "append_admission", side_effect=RuntimeError))
        owner.request_observer = records.request
        target = ModelFile.build_file_id("next.bin", pair)
        journal, finish = Event(), Event()

        def held_reset(check, current):
            journal.set()
            assert finish.wait(5)

        if event == "journal":
            resets = controller._queue_resets = QueueResets(controller.wake_process)
            stack.callback(resets.close)
            stack.callback(finish.set)
            stack.enter_context(patch.object(JournalReset, "run", held_reset))
        with patch.object(engine, "queue", return_value=True) as launch:
            answer = _submit(controller, Controller.Command.Action.QUEUE, target)
            with patch.object(controller, "_get_lftp_status_snapshot", return_value=None):
                _drive(controller, lambda: answer or journal.is_set())
            assert answer == ([] if event == "journal" else ["ok"])
            launch.assert_called_once()
        assert state.adopted is None and state.latest is None
        assert controller._Controller__progress_publication_epoch == epoch + 1
        lines = frame.splitlines(keepends=True)
        lines.insert(6, f"\t2. pget -c {tmp_path / pair / 'remote' / 'next.bin'} -o {tmp_path / pair / 'stage'}/\n")
        frame = "".join(lines)
        command.reset_mock()
        readers = [_Subscriber(model, k) for k in keys]
        for listener in readers:
            model.add_listener(listener)
        stream = _stream(controller, "one")
        gates = [Event(), Event()]
        requested = Event()
        adopted = []
        refused = event in ("scan", "session", "retired", "sequence", "expired", "shutdown", "pending", "cancel")
        contrary = event in ("failed", "replacement", "reset", "missing")
        observed = Event()
        inspect = RenderProgress.observe
        visits = []

        def watch(lane, poll):
            accepted = inspect(lane, poll)
            visits.append(poll.future)
            if lane.receipt is None:
                if event == "scan":
                    controller._Controller__active_scan_process.run_loop()
                elif event == "session":
                    controller._Controller__active_scan_process._ScannerProcess__session_token = "restart"
                elif event == "retired":
                    controller.transfer_lifecycle.epochs[keys[-1]] = 42
                elif event == "sequence":
                    controller._Controller__pending_queues.next_sequence(target)
                elif event == "expired":
                    state.expires_at = datetime.min
                elif event == "shutdown":
                    owner.begin_closing()
                elif event == "pending":
                    controller._pending_completions.add(("waiting.bin", "one", None))
                elif event == "cancel":
                    owner.discard_status(cancel=True)
            else:
                # The second real read is the last scripted response.
                state.refresh_at(state.expires_at)
                observed.set()
            return accepted

        stack.enter_context(patch.object(RenderProgress, "observe", watch))

        def observe(*args, **kwargs):
            result = consume(*args, **kwargs)
            if result.fresh_healthy:
                adopted.append(result.rows)
            return result

        def read(*args, **kwargs):
            pos = command.call_count - 1
            if pos == 1:
                requested.set()
            assert gates[pos].wait(4)
            if pos == 1:
                if event == "failed":
                    raise RuntimeError("no response")
                if event == "replacement":
                    return measured(50).replace("[3]", "[9]")
                if event == "reset":
                    return measured(0)
                if event == "missing":
                    return ""
            return measured(40 + pos * 10)

        command.side_effect = read
        workers, committed = [], []
        build, adopt = ModelBuilder.build_model, ModelBuilder.adopt_render

        def private(builder, **kwargs):
            workers.append((get_ident(), builder))
            return build(builder, **kwargs)

        def publish(builder, source):
            committed.append(source)
            return adopt(builder, source)

        stack.enter_context(patch.object(ModelBuilder, "build_model", private))
        stack.enter_context(patch.object(ModelBuilder, "adopt_render", publish))
        try:
            with patch.object(state, "consume", observe), _blocked(controller) as turn:
                pending = owner.status_future
                gates[0].set()
                first = pending.result(timeout=2)
                assert first.complete and first.positive and len(first.statuses) == 4
                assert all(r.ready.wait(1) for r in readers)
                assert [model.published_file(k).transferred_size for k in keys] == [40, 40]
                for r in readers:
                    r.ready.clear()
                if refused:
                    assert not requested.wait(.23)
                    assert command.call_count == 1 and not adopted and visits == [pending]
                    return
                assert requested.wait(1), records.snapshot(generation)["render_admissions"]
                assert state.adopted.statuses is first.statuses
                second = owner.status_future
                assert second is not None and second is not pending
                gates[1].set()
                assert observed.wait(1)
                assert visits == [pending, second]
                if contrary:
                    assert owner.status_future is second
                    assert [model.published_file(k).transferred_size for k in keys] == [40, 40]
                    assert not controller._completion_custody().census_current()
                    return
                assert all(r.ready.wait(1) for r in readers), records.snapshot(generation)["render_admissions"]
                assert not turn.done() and datetime.now() < state.expires_at
                assert [model.published_file(k).transferred_size for k in keys] == [50, 50]
                response = json.loads(next(stream).split("data: ", 1)[1])
                assert next(r for r in response["records"] if r["file_id"] == keys[0])["transferred_size"] == 50
                if event in ("queue", "stop"):
                    sent = Event()
                    queue = event == "queue"
                    action = Controller.Command.Action.QUEUE if queue else Controller.Command.Action.STOP
                    subject = ModelFile.build_file_id("extra.bin", pair) if queue else keys[0]
                    terminal = stack.enter_context(patch.object(
                        engine, "queue" if queue else "kill", side_effect=lambda *a, **k: sent.set() or True))
                    _submit(controller, action, subject)
                    assert sent.wait(1)
                    terminal.assert_called_once()
                    assert not turn.done()
                    return
            assert command.call_count == 2 and len(adopted) == 1 and adopted[0] is first.statuses
            assert len(workers) == 2 and workers[0][0] == workers[1][0]
            assert workers[0][1] is not workers[1][1] and committed == [workers[1][1]]
            assert [model.published_file(k).transferred_size for k in keys] == [50, 50]
            assert all([v for _, v in r.records] == sorted(v for _, v in r.records) for r in readers)
            data = records.snapshot(generation)
            if event not in ("broken", "disabled"):
                assert [v["changed"] for v in data["render_previews"]] == [2, 2]
                assert [v["reason"] for v in data["render_admissions"]].count("queue_poll_ready") == 1
                assert [v["phase"] for v in data["native_requests"]] == ["submitted", "taken"] * 2
            if event == "journal":
                assert not answer
                finish.set()
                resets.pending[target].future.result(timeout=2)
                resets.settle()
                assert answer == ["ok"]
                launch.assert_called_once()
        finally:
            for gate in gates:
                gate.set()
            stream.close()
