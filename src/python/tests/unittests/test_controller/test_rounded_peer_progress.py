"""A whole-file checkpoint can round above the native PGET percentage."""

from dataclasses import replace
from datetime import datetime, timedelta
from threading import Event
from unittest.mock import patch

import pytest

from controller import Controller
from controller.render_progress import RenderProgress
from model import ModelFile
from tests.unittests.test_controller.test_independent_download_updates import _downloads, _drive, _submit
from tests.unittests.test_controller.test_regular_rebuild_counters import _frame
from tests.unittests.test_controller.test_render_progress import _blocked, _Subscriber


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("event", [
    "advance", "fresh", "reverse", "unchanged", "high", "regression", "unknown", "expired", "replacement",
    "wrong_total", "wrong_percent",
])
def test_rounded_peer_progress(tmp_path, pair, event):
    with _downloads(tmp_path) as controller:
        rows = [("one", "other.bin"), (pair, "second.bin")]
        keys = [ModelFile.build_file_id(name, p) for p, name in rows]
        model = controller._Controller__model
        builder = controller._Controller__model_builder
        scanner = controller._Controller__remote_scan_process
        for p, name in rows:
            (tmp_path / p / "remote" / name).write_bytes(b"x" * 10000)
        scanner.run_loop()
        _drive(controller, lambda: all(model.has_root_file(key) for key in keys))
        for key in keys:
            reply = _submit(controller, Controller.Command.Action.QUEUE, key)
            _drive(controller, lambda: reply)
            assert reply == ["ok"]
        for p, name in rows:
            stage = tmp_path / p / "stage" / name
            stage.write_bytes(b"x" * 2000)
            stage.with_name(name + ".lftp-pget-status").write_bytes(b"size=10000\n0.pos=2000\n")
        controller._Controller__local_scan_process.run_loop()
        backend, command = _frame(controller, tmp_path, pair)
        state = controller._lftp_status
        runtime = controller._Controller__lftp_owner
        template = command.return_value

        def ordered(ordinary, rounded):
            return [rounded, ordinary] if event == "reverse" else [ordinary, rounded]

        def frame(ordinary, rounded):
            value = template
            for count in ordered(ordinary, rounded):
                value = value.replace("got 20 of 100 (20%)", f"got {count} of 10000 ({count // 100}%)", 1)
            return value

        def poll():
            result = backend.poll_transfers()
            assert result.complete and result.healthy and result.positive
            state.accept_native(result, controller._Controller__progress_publication_epoch, "poll")
            return result.statuses, True

        def counters():
            return [(model.published_file(key).transferred_size, model.published_file(key).download_progress)
                    for key in keys]

        # Two ordinary builds let the first native count establish the
        # whole-file floor that the second one inherits.
        base = 9800 if event == "high" else 4500
        percent = base // 100
        with patch.object(controller, "_get_lftp_status_snapshot", poll):
            for counts in [(4010, base + 59), (4020, base + 61)]:
                command.return_value = frame(*counts)
                builder.request_rebuild()
                state.refresh_at()
                controller.runtime_turn.run()
        previous = ordered((4020, 40), (base + 61, percent + 1))
        assert counters() == previous
        prior = state.adopted
        assert [r.total_transfer_state.percent_local for r in prior.statuses] == ordered(40, percent)
        incoming = base + {"unchanged": 61, "regression": 60}.get(event, 65)
        response = frame(4025, incoming)
        if event == "replacement":
            response = response.replace("[4]", "[7]")
        if event == "wrong_total":
            response = response.replace(f"got {incoming} of 10000", f"got {incoming} of 10001")
        if event == "wrong_percent":
            response = response.replace(f"({percent}%)", f"({percent - 1}%)")
        ready, observed, issued = Event(), Event(), Event()
        listeners = [_Subscriber(model, key) for key in keys]
        for listener in listeners:
            model.add_listener(listener)

        def read(*args, **kwargs):
            issued.set()
            assert ready.wait(3)
            return response

        observe = RenderProgress.observe

        def preview(lane, request):
            result = observe(lane, request)
            observed.set()
            return result

        accepted = event in ("advance", "fresh", "reverse", "unchanged", "high")
        expected = ordered((4025, 40), (incoming, percent + 1)) if accepted else previous
        if event == "fresh":
            state.refresh_at()
            assert controller._get_lftp_status_snapshot() is None
            initial = runtime.status_future.result(timeout=2)
            assert initial.complete and initial.healthy
        command.reset_mock()
        command.side_effect = read
        with patch.object(RenderProgress, "observe", preview), _blocked(controller) as turn:
            assert issued.wait(2)
            if event == "fresh":
                prior = state.adopted
                assert prior.statuses is initial.statuses
            pending = runtime.status_future
            witnesses = controller._Controller__updater._checkpoint_ownership._committed
            if event == "unknown":
                witnesses.pop(keys[-1])
            if event == "expired":
                witnesses[keys[-1]] = replace(witnesses[keys[-1]], expiry=datetime.min)
            ready.set()
            result = pending.result(timeout=2)
            assert result.healthy and result.complete and result.positive
            assert [r.file_id for r in result.statuses] == keys
            assert [r.total_transfer_state.size_local for r in result.statuses] == ordered(4025, incoming)
            native_percent = percent - 1 if event == "wrong_percent" else percent
            assert [r.total_transfer_state.percent_local for r in result.statuses] == ordered(40, native_percent)
            assert observed.wait(1) and not turn.done()
            assert runtime.status_future is pending and state.adopted is prior
            assert counters() == expected
            assert command.call_count == 1
        assert counters() == expected and runtime.status_future is pending
        with patch("controller.lftp_status_intake.accepted_status_poll_deadline",
                   return_value=datetime.now() + timedelta(seconds=5)):
            controller.runtime_turn.run()
        assert state.adopted.statuses is result.statuses
        assert runtime.status_future is None and command.call_count == 1
        if accepted:
            assert counters() == expected
            for key, listener, (size, shown_percent) in zip(keys, listeners, expected):
                assert all(n == size for _, n in listener.records)
                row, = controller.get_model_root_updates(model.get_file(key).path_pair_id, [key])["records"]
                assert row["view"]["status"] == "downloading" and row["transferred_size"] == size
                assert row["view"]["percent"] == shown_percent
                assert not row["final_move_pending"] and not row["final_move_succeeded"]
