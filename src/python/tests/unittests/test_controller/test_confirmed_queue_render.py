"""One Queue confirmation must fence earlier work without repainting a clean projected intent."""

from threading import Event
from unittest.mock import patch

import pytest

from model import ModelFile
from tests.unittests.test_controller.test_independent_download_updates import Controller, _downloads, _drive, _submit
from tests.unittests.test_controller.test_rated_peer_storage import _poll


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("case", ["same", "refresh", "progress", "new_attempt", "rejected"])
def test_confirmation_fences_prior_render_and_preserves_peer(tmp_path, pair, case):
    with _downloads(tmp_path) as controller:
        key = ModelFile.build_file_id("next.bin", pair)
        peer = ModelFile.build_file_id("other.bin", "one")
        (tmp_path / pair / "remote" / "next.bin").write_bytes(b"x" * 100)
        (tmp_path / "one" / "remote" / "other.bin").write_bytes(b"x" * 100)
        controller._Controller__remote_scan_process.run_loop()
        model = controller._Controller__model
        builder = controller._Controller__model_builder
        _drive(controller, lambda: model.has_root_file(key) and model.has_root_file(peer))
        first = _submit(controller, Controller.Command.Action.QUEUE, peer)
        _drive(controller, lambda: first)
        assert first == ["ok"]
        custody, _ = _poll(controller, tmp_path, "one", "20.00")
        engine = controller._Controller__lftp = custody.backend
        owner = controller._Controller__lftp_owner
        controller._lftp_status.refresh_at()
        controller.runtime_turn.run()
        owner.status_future.result(timeout=2)
        controller.runtime_turn.run()
        assert model.get_file(peer).transferred_size == 20
        release = Event()

        def send(*args, **kwargs):
            assert release.wait(5)
            return case != "rejected"

        engine.queue = send
        try:
            answer = _submit(controller, Controller.Command.Action.QUEUE, key)
            controller.runtime_turn.run()
            operation, = owner.operations()
            # A competing wake must still render the pending command.
            controller.runtime_turn.run()
            assert not answer and not builder.has_changes()
            shown = model.published_file(key)
            assert shown.fresh_queue and shown.state == ModelFile.State.QUEUED
            changes = builder._ModelBuilder__invalidations
            revision = changes.next_token
            epoch = controller.transfer_lifecycle.epoch(key)
            if case == "refresh":
                builder.request_rebuild()
            elif case == "progress":
                builder._ModelBuilder__pget_display.floors[key] = object()
            elif case == "new_attempt":
                builder.get_lftp_status(key).id -= 1
            release.set()
            operation.future.result(timeout=2)
            with patch.object(builder, "build_model", wraps=builder.build_model) as render:
                controller.runtime_turn.run()
            assert render.call_count == int(case != "same")
            assert model.get_file(peer).transferred_size == 20
            if case == "rejected":
                assert answer and answer != ["ok"] and not model.published_file(key).fresh_queue
                return
            assert answer == ["ok"] and controller.transfer_lifecycle.epoch(key) == epoch + 1
            assert not changes.current_for(revision, {key})
            assert key not in builder._ModelBuilder__pget_display.floors
            assert model.published_file(key).fresh_queue and owner.status_future is not None
        finally:
            release.set()
