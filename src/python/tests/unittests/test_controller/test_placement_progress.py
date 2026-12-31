"""Keep independent regular writers observable while a placement gets its turn."""

from datetime import datetime
import json
import shutil
from threading import Event
from time import monotonic
from unittest.mock import Mock, patch

import pytest

from common import PerformanceDiagnosticsCollector
from controller import render_progress
from controller.automatic_placement import regular_authority
from controller.lftp_operation_settlement import LftpCompletion
from controller.peer_observation import PeerObservations
from model import ModelFile
from tests.unittests.test_controller.test_independent_download_updates import _downloads
from tests.unittests.test_controller.test_render_progress import (
    _blocked, _blocked_across_poll, _frame_with_count, _seed, _stream, _Subscriber,
)


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("case", [
    "steady", "disabled", "broken", "unknown", "overlap", "retired", "session", "superseded",
    "late_scan", "late_retirement", "job", "reset", "delayed",
])
@pytest.mark.parametrize("late", [False, True], ids=["waiting", "returning"])
def test_disjoint_progress_during_placement(tmp_path, pair, case, late):
    """The first read needs ordinary intake. Permit one more during a still-held rebuild."""
    with _downloads(tmp_path) as controller:
        waiting = not late
        keys, command = _seed(controller, tmp_path, "one", mirror=True, mirror_pair=pair,
                              starting_second=waiting, queued=waiting)
        queued = controller._Controller__pending_queues
        for key, dispatch in queued.items():
            queued.acknowledge_queue(key, dispatch, LftpCompletion("accepted"))
            assert queued.owns_file_check(key, dispatch.operation_sequence)
        metrics = PerformanceDiagnosticsCollector(lambda: case != "disabled")
        controller._Controller__context.performance_diagnostics = metrics
        generation = metrics.duration_generation()
        controller.peer_observations = records = PeerObservations()
        if case == "broken":
            records.append_admission = Mock(side_effect=RuntimeError("observation failed"))
        owner = controller._Controller__lftp_owner
        state = owner.status
        model = controller._Controller__model
        controller.placement_continuity.synchronize()
        mirror = ModelFile.build_file_id("peer", pair)
        lines = command.return_value.splitlines(keepends=True)
        frame = "".join(lines[:4] + lines[5:-3])
        command.return_value = frame
        state.refresh_at()
        assert controller._get_lftp_status_snapshot() is None
        retired = owner.status_future.result(timeout=2)
        assert retired.complete and len(retired.statuses) == (4 if waiting else 2)
        consume = state.consume

        def settle(*args, **kwargs):
            result = consume(*args, **kwargs)
            if result.fresh_healthy:
                state.refresh_at(state.expires_at)
            return result

        with patch.object(state, "consume", settle):
            controller.runtime_turn.run()
        assert state.adopted.statuses is retired.statuses and command.call_count == 1
        pending = controller._pending_completions
        assert mirror in pending and pending.folders.mirror(mirror) is not None
        if case == "unknown":
            pending.add(("unknown.bin", "one", None))
        if waiting:
            stage = tmp_path / "one" / "stage" / "second.bin"
            stage.write_bytes(b"x" * 20)
            stage.with_name("second.bin.lftp-pget-status").write_bytes(b"size=100\n0.pos=20\n")
            controller._Controller__local_scan_process.prioritize_scan("one")
            controller._Controller__local_scan_process.run_loop()
        listener = _Subscriber(model, keys[0])
        model.add_listener(listener)
        entered, release = Event(), Event()
        third, finish = Event(), Event()
        attempts = dict(queued)
        target = ModelFile.build_file_id("waiting.bin", "one") if waiting else mirror

        def delayed(*args, **kwargs):
            if command.call_count == 2:
                entered.set()
                if late:
                    assert release.wait(5)
                return _frame_with_count(frame, 40)
            assert command.call_count == 3
            third.set()
            assert finish.wait(5)
            response = _frame_with_count(frame, 0 if case == "reset" else 60)
            return response.replace("[4]", "[8]") if case == "job" else response

        configured = render_progress.queue_transfer_paths

        def paths(file, roots):
            route = configured(file, roots)
            if case == "overlap" and file.file_id == target:
                return route[:2] + (configured(model.get_file(keys[0]), roots)[1],)
            return route

        command.side_effect = delayed
        try:
            with patch.object(render_progress, "queue_transfer_paths", paths), _blocked_across_poll(controller):
                assert entered.wait(1)
                if waiting:
                    assert listener.ready.wait(1)
                first = owner.status_future
            assert first is not None and owner.placement_turn_due
        finally:
            release.set()
        result = first.result(timeout=2)
        assert result.complete and result.healthy and command.call_count == 2
        if case == "retired":
            pending.folders.discard(mirror)
        elif case == "session":
            controller._Controller__local_scan_process._ScannerProcess__session_token = "new"
        elif case == "superseded":
            if waiting:
                queued.next_sequence(target)
            else:
                controller.transfer_lifecycle.epochs[keys[-1]] += 1
        stream = _stream(controller, "one")
        try:
            with _blocked(controller) as turn:
                assert state.adopted.statuses is result.statuses
                if case in ("unknown", "overlap", "retired", "session", "superseded"):
                    assert not third.wait(.2) and command.call_count == 2
                    assert owner.status_future is None and state.latest is state.adopted
                    if case in ("unknown", "overlap"):
                        evidence = records.snapshot(generation)["render_admissions"]
                        reason = "retirement_path" if case == "unknown" else (
                            "placement_queue_path" if waiting else "placement_overlap")
                        assert any(r["skipped"].get(reason) for r in evidence)
                    return
                assert third.wait(1), records.snapshot(generation)["render_admissions"]
                # Normal intake publishes the first, previously delayed reading here.
                assert model.published_file(keys[0]).transferred_size == 40
                first_count = len(listener.records)
                listener.ready.clear()
                reading = owner.status_future
                assert reading is not first and state.latest is None
                assert not controller._completion_custody().census_current()
                if case == "late_scan":
                    controller._Controller__active_scan_process.run_loop()
                elif case == "late_retirement":
                    if waiting:
                        attempts[target].acknowledged = False
                    else:
                        pending.folders.discard(mirror)
                if case != "delayed":
                    finish.set()
                    reading.result(timeout=2)
                if case in ("steady", "disabled", "broken"):
                    assert listener.ready.wait(1)
                    assert any(size == 60 for _, size in listener.records[first_count:])
                    end = monotonic() + 1
                    while owner.status_future is not None and monotonic() < end:
                        Event().wait(.005)
                    assert owner.status_future is None and state.latest is state.adopted
                    assert controller._completion_custody().census_current()
                    assert [model.published_file(key).transferred_size for key in keys] == [60, 60]
                    update = controller.get_model_root_updates("one", [keys[0]])["records"][0]
                    assert update["transferred_size"] == 60
                    event = json.loads(next(stream).split("data: ", 1)[1])
                    assert any(r["file_id"] == keys[0] and r["transferred_size"] == 60 for r in event["records"])
                    assert dict(queued) == attempts and mirror in pending
                    if case == "steady":
                        decisions = records.snapshot(generation)["render_admissions"]
                        assert any((r["evidence"] or {}).get("disjoint") and
                                   r["evidence"]["released_read"] is late for r in decisions)
                    # No chained deferral even when another read becomes due.
                    Event().wait(.15)
                    assert state.next_poll_at <= datetime.now()
                    state.refresh_at(state.expires_at)
                else:
                    assert not listener.ready.wait(.12)
                    assert len(listener.records) == first_count
                    assert owner.status_future is reading and state.latest is None
                    assert model.published_file(keys[0]).transferred_size == 40
                assert not turn.done() and command.call_count == 3
        finally:
            finish.set()
            stream.close()
        if case in ("steady", "disabled", "broken"):
            assert not owner.placement_turn_due and owner.status_future is None
            assert model.published_file(keys[0]).transferred_size == 60
        elif case == "delayed":
            assert owner.placement_turn_due and owner.placement_preview is None
            assert owner.status_future is reading
            fresh = reading.result(timeout=2)
            with _blocked(controller):
                assert state.adopted.statuses is fresh.statuses
                assert command.call_count == 3
                third.clear()
                assert not third.wait(.15) and command.call_count == 3


@pytest.mark.parametrize("pair", ["one", "two"])
def test_late_poll_does_not_skip_the_next_regular_move(tmp_path, pair):
    with _downloads(tmp_path) as controller:
        keys, command = _seed(controller, tmp_path, pair)
        owner = controller._Controller__lftp_owner
        state = owner.status
        model = controller._Controller__model
        frame = command.return_value
        controller.placement_continuity.synchronize()
        pending = controller._pending_completions
        authority = regular_authority(controller, pending)
        key = ModelFile.build_file_id("waiting.bin", "one")
        pending.add(("waiting.bin", "one", None))
        pending.regular.retire(key, "waiting.bin", "one", (17, "pget"), authority.binding(key, "one"))
        entered, release = Event(), Event()

        def delayed(*args, **kwargs):
            if command.call_count == 1:
                entered.set()
                assert release.wait(5)
                return _frame_with_count(frame, 40)
            assert command.call_count == 2
            return _frame_with_count(frame, 60)

        command.side_effect = delayed
        try:
            with _blocked_across_poll(controller):
                assert entered.wait(1)
            first = owner.status_future
            assert not first.done() and owner.placement_turn_due
        finally:
            release.set()
        result = first.result(timeout=2)
        assert result.complete and result.healthy and command.call_count == 1
        payload = tmp_path / "one" / "stage" / "waiting.bin"
        final = tmp_path / "one" / "final" / "waiting.bin"
        shutil.copy2(tmp_path / "one" / "remote" / "waiting.bin", payload)
        active = controller._Controller__active_scan_process
        pending.regular.schedule(authority, controller._Controller__active_scanner.set_pending_regular_requests,
                                 active.force_scan)
        active.run_loop()
        pending.regular.observe(active.pop_latest_result(), active.generation, authority)
        assert pending.regular.current(key, authority)
        controller._Controller__local_scan_process.prioritize_scan("one")
        controller._Controller__local_scan_process.run_loop()
        with _blocked(controller) as turn:
            assert state.adopted.statuses is result.statuses
            end = monotonic() + 1
            while monotonic() < end and (command.call_count < 2 or owner.status_future is not None):
                Event().wait(.005)
            assert command.call_count == 2 and not turn.done() and payload.exists() and not final.exists()
            assert [model.published_file(k).transferred_size for k in keys] == [60, 60]
            assert controller._completion_custody().census_current()
            state.refresh_at(state.expires_at)
        assert final.read_bytes() == b"x" * 100 and not payload.exists()
        assert not owner.placement_turn_due and owner.status_future is None
