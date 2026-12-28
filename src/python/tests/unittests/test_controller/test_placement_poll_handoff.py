"""An unrelated wake must not spend the read handoff on a stale rebuild."""

from threading import Event
from unittest.mock import patch

import pytest

from tests.unittests.test_controller.test_independent_download_updates import _downloads
from tests.unittests.test_controller.test_overrun_poll import _render


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("condition", ["ready", "early", "held", "retired", "command", "settings", "overlap"])
def test_overdue_placement_read_keeps_one_handoff_and_rechecks_ownership(tmp_path, pair, condition):
    with _downloads(tmp_path) as controller:
        owner = controller._Controller__lftp_owner
        updater = controller._Controller__updater
        update = updater.update
        state = controller._lftp_status
        started, release = Event(), Event()
        current = []

        def render():
            update()
            current.append(state.latest)
            if condition == "overlap":
                controller._pending_completions.add(("other.bin", pair, None))
            else:
                controller._pending_completions.add(("peer", "one", None))
            if condition == "command":
                controller._Controller__command_queue.put(object())
            if condition == "settings":
                controller._transfer_settings.changed()

        def native(*args, **kwargs):
            started.set()
            assert release.wait(5)
            return result

        try:
            with patch("controller.transfer_status_runtime.poll_lftp_status", side_effect=native) as poll:
                with patch.object(updater, "update", side_effect=render):
                    result = _render(controller, tmp_path, pair)
                assert len(current) == 1 and current[0] is not None
                if condition in ("command", "settings", "overlap"):
                    if condition == "command":
                        controller._Controller__command_queue.get_nowait()
                    poll.assert_not_called()
                    assert owner.status_future is None and state.latest is current[0]
                    return

                assert started.wait(1)
                future = owner.status_future
                assert future is not None and state.latest is None
                before = state.healthy_lease
                if condition == "retired":
                    controller._Controller__invalidate_transfer_status_locked()
                    release.set()
                    future.result(timeout=2)
                    with patch.object(updater, "update") as render_again:
                        controller.runtime_turn.run()
                        render_again.assert_called_once()
                        assert owner.status_future is state.latest is None
                    return

                controller._Controller__model_builder.request_rebuild()
                with patch.object(updater, "update", wraps=update) as render_again:
                    if condition != "ready":
                        # A move or scanner wakes the controller before the read.
                        controller.runtime_turn.run()
                        render_again.assert_not_called()
                        assert owner.status_future is future and state.healthy_lease == before
                    if condition != "held":
                        release.set()
                        future.result(timeout=2)
                    controller.runtime_turn.run()
                    render_again.assert_called_once()
                    poll.assert_called_once()
                    if condition == "held":
                        assert state.latest is None and owner.status_future is future
                    else:
                        assert owner.status_future is None
                        assert state.latest is not None and state.latest is not current[0]
        finally:
            release.set()
