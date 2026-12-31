"""An unfinished native read must not stall unrelated regular counters."""

import json
from threading import Event
from time import monotonic
from unittest.mock import Mock

import pytest

from common import PerformanceDiagnosticsCollector
from controller.peer_observation import PeerObservations
from tests.unittests.test_controller.test_independent_download_updates import _downloads
from tests.unittests.test_controller.test_render_progress import (
    _blocked, _blocked_across_poll, _frame_with_count, _seed, _stream, _Subscriber,
)


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("case", [
    "steady", "disabled", "broken", "pending", "session", "request", "lifecycle", "replacement", "reset",
])
def test_unfinished_read_at_release_does_not_stall_the_next_render(tmp_path, pair, case):
    with _downloads(tmp_path) as controller:
        keys, command = _seed(controller, tmp_path, pair)
        owner = controller._Controller__lftp_owner
        state = owner.status
        context = controller._Controller__context
        context.performance_diagnostics = metrics = PerformanceDiagnosticsCollector(lambda: case != "disabled")
        generation = metrics.duration_generation()
        controller.peer_observations = records = PeerObservations()
        if case == "broken":
            records.append_admission = Mock(side_effect=RuntimeError("observation failed"))
        owner.request_observer = records.request
        model = controller._Controller__model
        frame = command.return_value
        entered, release = Event(), Event()
        listener = _Subscriber(model, keys[-1])
        model.add_listener(listener)
        advancing = case in ("steady", "disabled", "broken")

        def delayed(*args, **kwargs):
            if command.call_count == 1:
                entered.set()
                assert release.wait(5)
                response = _frame_with_count(frame, 0 if case == "reset" else 40)
                return response.replace("[4]", "[7]") if case == "replacement" else response
            return _frame_with_count(frame, min(80, 20 * (command.call_count + 1)))

        command.side_effect = delayed
        try:
            with _blocked_across_poll(controller):
                assert entered.wait(1)
            first = owner.status_future
            assert first is not None and not first.done() and owner.placement_turn_due
        finally:
            release.set()
        result = first.result(timeout=2)
        assert result.complete and result.healthy and command.call_count == 1
        assert not controller._pending_completions and not controller._Controller__pending_queues
        if case == "pending":
            controller._pending_completions.add(("outside", "one", None))
        elif case == "session":
            controller._Controller__active_scan_process._ScannerProcess__session_token = "new"
        elif case == "request":
            state._poll_started_ns += 1
        elif case == "lifecycle":
            controller.transfer_lifecycle.epochs[keys[-1]] += 1

        stream = _stream(controller, pair)
        try:
            with _blocked(controller) as turn:
                assert state.adopted.statuses is result.statuses
                assert not state.adopted.staged_display and state.adopted.stage_recheck is None
                end = monotonic() + (1.5 if advancing else .25)
                while monotonic() < end:
                    if model.published_file(keys[-1]).transferred_size == 80 and owner.status_future is None:
                        break
                    Event().wait(.005)
                assert not turn.done()
                proof = records.snapshot(generation)
                if advancing:
                    assert command.call_count >= 3, (
                        command.call_count, [(r["phase"], r["reason"]) for r in proof["render_admissions"]])
                    assert all(model.published_file(key).transferred_size == 80 for key in keys)
                    assert all(size in [value for _, value in listener.records] for size in (60, 80))
                    assert controller.get_model_root_updates(pair, [keys[-1]])["records"][0]["transferred_size"] == 80
                    event = json.loads(next(stream).split("data: ", 1)[1])
                    assert any(r["file_id"] == keys[-1] and r["transferred_size"] == 80 for r in event["records"])
                    if case == "steady":
                        decisions = proof["render_admissions"]
                        assert any((r["evidence"] or {}).get("poll_unobserved") for r in decisions)
                        assert any((r["evidence"] or {}).get("released_read") for r in decisions)
                        requests = proof["native_requests"]
                        taken = [r["submitted_ns"] for r in requests if r["phase"] == "taken"]
                        issued = [r["submitted_ns"] for r in requests if r["phase"] == "submitted"]
                        assert taken == issued[:len(taken)] and len(set(taken)) >= 3
                else:
                    assert command.call_count == 1 and owner.status_future is None
                    assert state.adopted is state.latest
                    refusal, = [r for r in proof["render_admissions"] if r["reason"] == "placement_turn"]
                    expected = {"pending": "pending_completion", "session": "scan_session",
                                "reset": "partial_census"}.get(case, "writer_changed")
                    assert refusal["evidence"] == {"blocked_by": expected}
        finally:
            stream.close()
        if advancing:
            values = [value for _, value in listener.records]
            assert values == sorted(values) and model.published_file(keys[-1]).transferred_size == 80
        elif case == "reset":
            assert model.published_file(keys[-1]).transferred_size == 0
