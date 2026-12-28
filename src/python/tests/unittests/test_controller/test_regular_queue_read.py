"""Queue acknowledgement and active reads share the same serial worker."""

from threading import Event
from unittest.mock import patch

import pytest

from model import ModelFile
from tests.unittests.test_controller.test_independent_download_updates import Controller, _downloads, _drive, _submit
from tests.unittests.test_controller.test_rated_peer_storage import _poll


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("case", ["accepted", "held", "rejected"])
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
        try:
            with patch.object(updater, "update", wraps=updater.update) as render:
                reply = _submit(controller, Controller.Command.Action.QUEUE, target)
                controller.runtime_turn.run()
                assert started.wait(1)
                render.assert_not_called()
                assert not reply and owner.status_future is None
                assert model.get_file(peer).transferred_size == 20
                operation, = owner.operations()
                if case != "held":
                    release.set()
                    operation.future.result(timeout=2)
                controller.runtime_turn.run()
                render.assert_called_once()
                if case == "held":
                    assert not reply
                elif case == "accepted":
                    assert reply == ["ok"]
                else:
                    assert len(reply) == 1 and reply[0] != "ok"
                assert model.get_file(peer).transferred_size == 20
        finally:
            release.set()
