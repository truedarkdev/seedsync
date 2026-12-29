"""A progress-only turn can spend its remaining poll interval placing a child."""

from datetime import datetime, timedelta
from threading import Event
import shutil
from unittest.mock import patch

import pytest

from model import ModelFile
from tests.unittests.test_controller.test_active_peer_handoff import _active, _downloads, _hold_startup


def _settle_once(state):
    consume = state.consume

    def settle(*args, **kwargs):
        intake = consume(*args, **kwargs)
        if intake.fresh_healthy:
            # Only the placement barrier may make this scripted poll due again.
            state.next_poll_at = datetime.now() + timedelta(seconds=5)
        return intake

    return settle


def _consume(controller):
    state = controller._lftp_status

    def snapshot():
        result = controller._Controller__lftp.poll_transfers()
        assert result.complete and result.healthy
        state.accept_native(result, controller._Controller__progress_publication_epoch, "initial")
        return result.statuses, True

    state.refresh_at()
    with patch.object(controller, "_get_lftp_status_snapshot", snapshot), \
            patch.object(state, "consume", _settle_once(state)):
        controller.runtime_turn.run()


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("case", [
    "ready", "held", "settled", "early", "expired", "epoch", "stop", "command", "settings", "no_child",
    "overlap", "no_pending", "changed",
])
def test_child_overrun_only_hands_off_the_current_due_read(tmp_path, pair, case):
    with _downloads(tmp_path) as controller:
        stage = tmp_path / "one" / "stage" / "peer"
        remote = tmp_path / "one" / "remote" / "peer"
        controller._Controller__explicit_staging_path_configured = True
        stage.mkdir()
        (remote / "other").write_bytes(b"unfinished")
        if case != "no_child":
            shutil.copy2(remote / "payload.bin", stage / "payload.bin")
        native = _active(controller, tmp_path, pair, mixed=False, scan=False)
        # A writer checkpoint appearing after the scan blocks publication.
        marker = stage / "payload.bin.lftp-pget-status"
        marker.write_bytes(b"sidecar")
        _consume(controller)
        _consume(controller)
        if case != "settled":
            _hold_startup(controller, "two")
        native.return_value = native.return_value.replace("got 35 of 100 (35%)", "got 45 of 100 (45%)")
        state = controller._lftp_status
        owner = controller._Controller__lftp_owner
        builder = controller._Controller__model_builder
        key = ModelFile.build_file_id("other.bin", pair)
        finalize = controller._finalize_staging_child
        entered, release = Event(), Event()
        attempts = []
        prior = []

        def cross_deadline():
            prior.append(state.latest)
            state.next_poll_at = datetime.now() + timedelta(seconds=5 if case == "early" else -1)
            if case == "expired":
                state.expires_at = datetime.now() - timedelta(seconds=1)
            elif case == "epoch":
                controller._Controller__progress_publication_epoch += 1
            elif case == "stop":
                controller._Controller__persist.stopped_file_names.add(key)
            elif case == "command":
                controller._Controller__command_queue.put(object())
            elif case == "settings":
                controller._transfer_settings.changed()
            elif case == "overlap":
                controller._pending_completions.add(("other.bin", pair, None))
            elif case == "no_pending":
                for file_id in controller._pending_completions.snapshot().file_ids:
                    controller._pending_completions.discard(file_id)
            elif case == "changed":
                state.begin_poll(asynchronous=True)

        def place(*args, **kwargs):
            result = finalize(*args, **kwargs)
            attempts.append((args[:3], result.name))
            cross_deadline()
            return result

        def read(*args, **kwargs):
            entered.set()
            assert release.wait(5)
            native.return_value = native.return_value.replace("got 45 of 100 (45%)", "got 55 of 100 (55%)")
            return controller._Controller__lftp.poll_transfers()

        updater = controller._Controller__updater
        retain = updater._retain_progress

        def finish(*args):
            retain(*args)
            if case == "no_child":
                cross_deadline()

        try:
            with patch("controller.transfer_status_runtime.poll_lftp_status", side_effect=read) as poll, \
                    patch.object(builder, "build_model", wraps=builder.build_model) as render:
                with patch.object(controller, "_finalize_staging_child", place), \
                        patch.object(updater, "_retain_progress", finish):
                    _consume(controller)
                render.assert_not_called()
                assert attempts == ([] if case == "no_child" else [(("peer", "payload.bin", "one"), "DEFERRED")])
                assert len(prior) == 1 and prior[0] is not None
                assert (stage / "payload.bin").exists() is (case != "no_child")
                assert not (tmp_path / "one" / "final" / "peer" / "payload.bin").exists()
                assert marker.read_bytes() == b"sidecar"
                if case not in ("ready", "held", "settled"):
                    poll.assert_not_called()
                    assert owner.status_future is None
                    if case in ("no_child", "no_pending"):
                        assert state.render_overrun is None
                    return
                assert entered.wait(1)
                future = owner.status_future
                assert future is not None and state.latest is None and state.adopted is prior[0]
                assert controller.get_model_root_updates(pair, [key])["records"][0]["transferred_size"] == 45
                builder.request_rebuild()
                if case == "held":
                    controller.runtime_turn.run()
                    render.assert_not_called()
                else:
                    release.set()
                    result = future.result(timeout=2)
                with patch.object(state, "consume", _settle_once(state)):
                    controller.runtime_turn.run()
                poll.assert_called_once()
                render.assert_called_once()
                if case == "held":
                    assert owner.status_future is future and state.latest is None
                else:
                    assert owner.status_future is None and state.latest.statuses is result.statuses
                    assert controller.get_model_root_updates(pair, [key])["records"][0]["transferred_size"] == 55
        finally:
            release.set()
            if case == "command" and prior:
                controller._Controller__command_queue.get_nowait()
