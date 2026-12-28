"""Incomplete startup cannot starve transfers already visible on a slow turn."""

from dataclasses import replace
from unittest.mock import patch

import pytest

from controller.startup_resume import StartupRecovery
from tests.unittests.test_controller.test_independent_download_updates import _downloads
from tests.unittests.test_controller.test_overrun_poll import _render


def _hold_startup(controller, blocked):
    recovery = StartupRecovery()
    recovery.inspect(("one", "two"), ())
    recovery.finish({"one", "two"} - {blocked})
    controller._startup_recovery = recovery
    assert not recovery.complete
    return recovery


@pytest.mark.parametrize("blocked", ["one", "two"])
@pytest.mark.parametrize("condition", ["due", "failed", "unseen", "peer", "changed", "partial", "retry",
                                       "ordinary", "stopped", "overlap"])
def test_overrun_read_does_not_authorize_startup_or_new_owners(tmp_path, blocked, condition):
    with _downloads(tmp_path) as controller:
        result = _render(controller, tmp_path, "one")
        recovery = _hold_startup(controller, blocked)
        state = controller._lftp_status
        owner = controller._Controller__lftp_owner
        key = result.statuses[0].file_id
        assert state.latest is not None and state.render_overrun is state.latest
        assert any(t[:2] == ("other.bin", "one") for t in controller._Controller__active_downloading_file_names)
        controller._pending_completions.add(("peer", blocked, None))

        if condition == "unseen":
            controller._Controller__active_downloading_file_names = []
        elif condition == "peer":
            controller._Controller__active_downloading_file_names = [("other.bin", "two", None)]
        elif condition == "changed":
            state.latest = replace(state.latest)
        elif condition == "partial":
            state.latest = state.adopted = state.render_overrun = replace(state.latest, complete=False)
        elif condition == "retry":
            state.retry_active = True
        elif condition == "ordinary":
            state.render_overrun = None
        elif condition == "stopped":
            controller._Controller__persist.stopped_file_names.add(key)
        elif condition == "overlap":
            controller._pending_completions.add(("other.bin", "one", None))

        with patch("controller.transfer_status_runtime.poll_lftp_status", return_value=result) as native, \
                patch.object(controller._Controller__updater, "update") as render:
            if condition == "failed":
                native.side_effect = RuntimeError("unavailable")
            lease = state.healthy_lease
            controller.runtime_turn.run()
            if condition in ("due", "failed"):
                render.assert_not_called()
                assert owner.status_future is not None and state.latest is None
                if condition == "failed":
                    with pytest.raises(RuntimeError, match="unavailable"):
                        owner.status_future.result(timeout=2)
                else:
                    owner.status_future.result(timeout=2)
                controller.runtime_turn.run()
                native.assert_called_once()
            else:
                native.assert_not_called()
                assert owner.status_future is None
            render.assert_called_once()
            assert state.healthy_lease == lease
            assert not recovery.complete and not recovery.recovered(blocked)
