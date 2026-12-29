"""Queue acknowledgement and active reads share the same serial worker."""

from datetime import datetime
from threading import Event
from unittest.mock import patch

import pytest

from common.performance_diagnostics import PerformanceDiagnosticsCollector
from model import ModelFile
from tests.unittests.test_controller.test_independent_download_updates import Controller, _downloads, _drive, _submit
from tests.unittests.test_controller.test_rated_peer_storage import _poll


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("case", ["accepted", "held", "rejected", "late", "late_held", "late_reset", "late_stop"])
def test_regular_queue_avoids_pre_confirmation_read_without_starving_peers(tmp_path, pair, case):
    with _downloads(tmp_path) as controller:
        peer = ModelFile.build_file_id("other.bin", "one")
        target = ModelFile.build_file_id("next.bin", pair)
        (tmp_path / "one" / "remote" / "other.bin").write_bytes(b"x" * 100)
        (tmp_path / pair / "remote" / "next.bin").write_bytes(b"y" * 100)
        controller._Controller__remote_scan_process.run_loop()
        model = controller._Controller__model
        _drive(controller, lambda: model.has_root_file(target) and model.has_root_file(peer))
        first = _submit(controller, Controller.Command.Action.QUEUE, peer)
        _drive(controller, lambda: first)
        assert first == ["ok"]
        custody, _ = _poll(controller, tmp_path, "one", "20.00")
        engine = custody.backend
        controller._Controller__lftp = engine
        owner = controller._Controller__lftp_owner
        controller._lftp_status.refresh_at()
        controller.runtime_turn.run()
        owner.status_future.result(timeout=2)
        controller.runtime_turn.run()
        assert model.get_file(peer).transferred_size == 20
        started, release = Event(), Event()

        def send(*args, **kwargs):
            started.set()
            assert release.wait(5)
            return case != "rejected"

        engine.queue = send
        updater = controller._Controller__updater
        late = case.startswith("late")
        try:
            with patch.object(updater, "update", wraps=updater.update) as render:
                reply = _submit(controller, Controller.Command.Action.QUEUE, target)
                controller.runtime_turn.run()
                assert started.wait(1)
                render.assert_not_called()
                assert not reply and owner.status_future is None
                assert model.get_file(peer).transferred_size == 20
                operation, = owner.operations()
                if case != "held" and not late:
                    release.set()
                    operation.future.result(timeout=2)
                controller.runtime_turn.run()
                render.assert_called_once()
                if case == "held" or late:
                    assert not reply
                elif case == "accepted":
                    assert reply == ["ok"]
                else:
                    assert len(reply) == 1 and reply[0] != "ok"
                assert model.get_file(peer).transferred_size == 20
                if late:
                    with patch("controller.lftp_status_intake.accepted_status_poll_deadline", return_value=datetime.max):
                        _confirm_after_read(controller, tmp_path, pair, case, operation, reply, render, started, release)
        finally:
            release.set()


def _confirm_after_read(controller, tmp_path, pair, case, operation, reply, render, started, release):
    # The serial worker has a read behind Queue. It may complete before
    # confirmation, but only the replacement can advance the peer.
    owner = controller._Controller__lftp_owner
    engine = controller._Controller__lftp
    model = controller._Controller__model
    peer = ModelFile.build_file_id("other.bin", "one")
    target = ModelFile.build_file_id("next.bin", pair)
    before = owner.status_future
    assert before is not None
    native = engine._Lftp__run_command
    frame = native.return_value
    native.return_value = frame.replace("20 of 100 (20%)", "35 of 100 (35%)")
    release.set()
    operation.future.result(timeout=2)
    retired = before.result(timeout=2)
    assert retired.statuses[0].total_transfer_state.size_local == 35
    lines = frame.replace("20 of 100 (20%)", "50 of 100 (50%)").splitlines(keepends=True)
    source, stage = tmp_path / pair / "remote/next.bin", tmp_path / pair / "stage"
    lines.insert(3, f"\tCommands queued:\n\t1. pget -c {source} -o {stage}/\n")
    native.return_value = "".join(lines)
    native.reset_mock()
    (tmp_path / "one/stage/other.bin").write_bytes(b"x" * 18)
    active = controller._Controller__active_scan_process
    active._ScannerProcess__run_inline_scan()
    assert active.has_pending_results()
    if case == "late_held":
        release.clear()
        started.clear()

        def hold(*args, **kwargs):
            started.set()
            assert release.wait(5)
            return native.return_value

        native.side_effect = hold
    if case == "late_stop":
        controller._Controller__persist.stopped_file_names.add(peer)
    controller._Controller__context.performance_diagnostics = PerformanceDiagnosticsCollector(lambda: True)
    render.reset_mock()
    controller.runtime_turn.run()
    assert reply == ["ok"]
    if case == "late_stop":
        render.assert_called_once()
        assert not active.has_pending_results()
        return
    after = owner.status_future
    assert after is not None and after is not before
    timing = controller._lftp_status.native_observation
    assert int(timing["submitted_ns"]) <= int(timing["queue_refresh_ns"]) <= int(timing["handoff_ns"])
    assert model.get_file(peer).transferred_size == 20
    render.assert_not_called()
    assert active.has_pending_results()
    assert controller._lftp_status.latest is controller._lftp_status.adopted is None
    if case == "late_held":
        assert started.wait(2)
        controller.runtime_turn.run()
        render.assert_called_once()
        assert not active.has_pending_results() and owner.status_future is after
        assert controller._lftp_status.latest is None
        release.set()
        render.reset_mock()
    current = after.result(timeout=2)
    queued, measured = current.statuses
    assert queued.file_id == target and measured.file_id == peer
    assert measured.total_transfer_state.size_local == 50
    native.assert_called_once()
    if case == "late_reset":
        controller._Controller__invalidate_transfer_status_locked()
        assert owner.status_future is None
        assert controller._lftp_status.queue_refresh is None
        assert controller._lftp_status.adopted is None
        assert model.get_file(peer).transferred_size == 20
        return
    controller.runtime_turn.run()
    render.assert_called_once()
    assert not active.has_pending_results()
    assert owner.status_future is None
    assert controller._lftp_status.adopted.statuses is current.statuses
    assert int(timing["mandatory_ns"]) <= int(timing["harvest_ns"])
    assert model.get_file(peer).transferred_size == 50
