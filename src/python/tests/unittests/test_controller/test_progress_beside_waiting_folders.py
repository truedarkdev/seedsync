"""An idle folder owns its paths, but it does not own another transfer's progress."""

import json
import shutil
from threading import Event
from time import monotonic
from unittest.mock import Mock, patch

import pytest

from common import PerformanceDiagnosticsCollector
from controller import render_progress
from controller.peer_observation import PeerObservations
from model import ModelFile
from tests.unittests.test_controller.test_independent_download_updates import _downloads
from tests.unittests.test_controller.test_render_progress import (
    _blocked, _blocked_across_poll, _frame_with_count, _seed, _stream, _Subscriber,
)


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("late", [False, True], ids=["partial", "pending"])
@pytest.mark.parametrize("case", [
    "steady", "disabled", "broken", "overlap", "stop", "replaced", "session", "lifecycle",
    "late_stop", "late_lifecycle", "late_replaced", "reset", "job", "covered",
])
def test_writer_progress_beside_waiting_folder(tmp_path, pair, late, case):
    with _downloads(tmp_path) as controller:
        if case == "covered":
            # The final tree can cover the source while the pending move
            # has no corresponding verified staging directory.
            shutil.copytree(tmp_path / pair / "remote" / "peer", tmp_path / pair / "final" / "peer")
            controller._Controller__local_scan_process.run_loop()
        keys, command = _seed(controller, tmp_path, "one", starting_second=not late)
        model = controller._Controller__model
        owner = controller._Controller__lftp_owner
        pending = controller._pending_completions
        key = ModelFile.build_file_id("peer", pair)
        file = model.published_file(key)
        assert file.is_dir and file.complete_local_coverage is (case == "covered")
        assert file.state is (ModelFile.State.DOWNLOADED if case == "covered" else ModelFile.State.DEFAULT)
        assert key not in pending and not pending.folders.mirror(key)
        subject = (file.full_path, pair, file.path_pair_name)
        pending.add(subject)
        pending.acknowledge_authority(key)
        pending.await_source(key)
        controller.placement_continuity.synchronize()
        if not late:
            stage = tmp_path / "one" / "stage" / "second.bin"
            stage.write_bytes(b"x" * 20)
            stage.with_name("second.bin.lftp-pget-status").write_bytes(b"size=100\n0.pos=20\n")
            controller._Controller__local_scan_process.prioritize_scan("one")
            controller._Controller__local_scan_process.run_loop()
        metrics = PerformanceDiagnosticsCollector(lambda: case != "disabled")
        controller._Controller__context.performance_diagnostics = metrics
        generation = metrics.duration_generation()
        controller.peer_observations = records = PeerObservations()
        if case == "broken":
            records.append_admission = Mock(side_effect=RuntimeError("observation failed"))
        listener = _Subscriber(model, keys[0])
        model.add_listener(listener)
        entered, release = Event(), Event()
        started, finish = Event(), Event()
        frame = command.return_value

        def respond(*args, **kwargs):
            if command.call_count == 1:
                entered.set()
                if late:
                    assert release.wait(5)
                return _frame_with_count(frame, 40)
            assert command.call_count == 2
            started.set()
            assert finish.wait(5)
            response = _frame_with_count(frame, 0 if case == "reset" else 60)
            return response.replace("[4]", "[8]") if case == "job" else response

        def change(reason):
            if reason == "stop":
                controller._Controller__persist.stopped_file_names.add(key)
            elif reason == "lifecycle":
                controller.transfer_lifecycle.epochs[key] = controller.transfer_lifecycle.epoch(key) + 1
            elif reason == "replaced":
                pending.discard(key)
                pending.add(subject)
            elif reason == "session":
                controller._Controller__local_scan_process._ScannerProcess__session_token = "new"

        configured = render_progress.queue_transfer_paths

        def paths(item, roots):
            route = configured(item, roots)
            if case == "overlap" and item.file_id == key:
                return route[:2] + (configured(model.get_file(keys[0]), roots)[1],)
            return route

        command.side_effect = respond
        try:
            with patch.object(render_progress, "queue_transfer_paths", paths), _blocked_across_poll(controller):
                assert entered.wait(1)
                if not late:
                    assert listener.ready.wait(1) and model.published_file(keys[0]).transferred_size == 40
            first = owner.status_future
            assert first is not None and owner.placement_turn_due and first.done() == (not late)
        finally:
            release.set()
        result = first.result(timeout=2)
        assert result.complete and result.healthy and command.call_count == 1
        assert key in pending and pending.folders.mirror(key) is None
        # The same reservation must never stand in for retirement evidence.
        assert render_progress._disjoint_placements(controller, result.statuses) is None
        change(case)
        stream = _stream(controller, "one")
        try:
            with _blocked(controller) as turn:
                assert owner.status.adopted.statuses is result.statuses
                if case in ("stop", "replaced", "session", "lifecycle", "overlap"):
                    assert not started.wait(.18) and command.call_count == 1 and owner.status_future is None
                    if case == "overlap":
                        assert any(r["skipped"].get("placement_overlap")
                                   for r in records.snapshot(generation)["render_admissions"])
                    return
                assert started.wait(1), records.snapshot(generation)["render_admissions"]
                assert model.published_file(keys[0]).transferred_size == 40
                listener.ready.clear()
                second = owner.status_future
                assert second is not first and owner.status.latest is None
                if case.startswith("late_"):
                    change(case.removeprefix("late_"))
                finish.set()
                assert second.result(timeout=2).complete
                if case in ("steady", "disabled", "broken", "covered"):
                    assert listener.ready.wait(1)
                    end = monotonic() + 1
                    while owner.status_future is not None and monotonic() < end:
                        Event().wait(.005)
                    assert owner.status_future is None and owner.status.latest is owner.status.adopted
                    assert [model.published_file(k).transferred_size for k in keys] == [60, 60]
                    update = controller.get_model_root_updates("one", [keys[0]])["records"][0]
                    assert update["transferred_size"] == 60
                    event = json.loads(next(stream).split("data: ", 1)[1])
                    assert any(r["file_id"] == keys[0] and r["transferred_size"] == 60 for r in event["records"])
                    assert key in pending and pending.folders.mirror(key) is None
                    assert model.published_file(key).complete_local_coverage is (case == "covered")
                    if case in ("steady", "covered"):
                        decisions = records.snapshot(generation)["render_admissions"]
                        assert any((r["evidence"] or {}).get("waiting_folders") == 1
                                   and r["evidence"]["covered_folders"] == int(case == "covered")
                                   and r["evidence"]["released_read"] is late for r in decisions)
                    # Keep the existing limit on consecutive deferrals of a move.
                    Event().wait(.15)
                    owner.status.refresh_at(owner.status.expires_at)
                else:
                    assert not listener.ready.wait(.12)
                    assert owner.status_future is second and owner.status.latest is None
                    assert model.published_file(keys[0]).transferred_size == 40
                assert command.call_count == 2 and not turn.done()
        finally:
            finish.set()
            stream.close()


@pytest.mark.parametrize("event,reason", [
    ("complete", "folder_state"),
    ("queued", "folder_state"),
    ("child", "folder_command"),
    ("handoff", "folder_owner"),
    ("stop", "folder_command"),
    ("path", "folder_path"),
    ("session", "folder_binding"),
    ("missing", "folder_scope"),
    ("renewal", "folder_replaced"),
    ("admitted", "folder_moving"),
    ("moving", "folder_moving"),
    ("coverage_lost", "folder_state"),
    ("presentation", "folder_state"),
])
def test_idle_folder_reservation_expires_with_its_owner(tmp_path, event, reason):
    from controller.automatic_placement import regular_authority

    with _downloads(tmp_path) as controller:
        _seed(controller, tmp_path, "one")
        pending = controller._pending_completions
        model = controller._Controller__model
        key = ModelFile.build_file_id("peer", "two")
        row = model.published_file(key)
        pending.add((row.full_path, "two", row.path_pair_name))
        rows = controller._lftp_status.adopted.statuses
        assert render_progress._disjoint_placements(controller, rows, progress_only=True) is None
        pending.await_source(key)
        assert pending.source_wait_marker(key) is None
        pending.acknowledge_authority(key)
        pending.await_source(key)
        marker = pending.source_wait_marker(key)
        pending.invalidate_authority(key)
        if event in ("admitted", "moving", "coverage_lost", "presentation"):
            row.complete_local_coverage = True
        assert marker is not None and not pending.awaiting_source(key)
        proof = render_progress._disjoint_placements(controller, rows, progress_only=True)
        assert proof is not None and proof.current(controller)
        folder, = proof.folders
        assert not proof.mirrors and not proof.records
        assert render_progress._disjoint_placements(controller, rows) is None
        original = model.published_file
        route = render_progress.queue_transfer_paths

        def lookup(file_id):
            if file_id != key:
                return original(file_id)
            if event == "missing":
                return None
            if event == "complete":
                row.complete_local_coverage = True
            elif event == "queued":
                row.state = ModelFile.State.QUEUED
            elif event == "child":
                row.current_child_active = True
            elif event == "admitted":
                row.final_move_pending = True
            elif event == "moving":
                row.final_move_active = True
            elif event == "coverage_lost":
                row.complete_local_coverage = False
            elif event == "presentation":
                row.state = ModelFile.State.DOWNLOADED
            return row

        def configured(item, roots):
            paths = route(item, roots)
            if item.file_id == key and event == "path":
                return paths[:2] + (paths[2] + "/changed",)
            return paths

        if event == "session":
            controller._Controller__local_scan_process._ScannerProcess__session_token = "new"
        elif event == "stop":
            controller._Controller__persist.stopped_file_names.add(key)
        elif event == "renewal":
            snapshot = pending.snapshot()
            pending.register_retirements({(row.full_path, "two", row.path_pair_name): key})
            assert pending.snapshot() is snapshot and pending.source_wait_marker(key) is None
            pending.acknowledge_authority(key)
            pending.await_source(key)
            assert pending.source_wait_marker(key) is not marker
        elif event == "handoff":
            pending.folders._waiting[key] = (row.name, "two", ("other", 1), monotonic() + 1)
        with patch.object(model, "published_file", lookup), patch.object(
                render_progress, "queue_transfer_paths", configured):
            assert folder.blocker(controller, regular_authority(controller, pending)) == reason
            assert not proof.current(controller)
        assert key in pending and not pending.regular.record(key)
        pending.discard(key)
        assert pending.source_wait_marker(key) is None
