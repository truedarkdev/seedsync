"""Only an actual slow structural render can request an extra read handoff."""

from datetime import datetime, timedelta
from threading import Event
from unittest.mock import patch

import pytest

from tests.unittests.test_controller.test_independent_download_updates import _downloads
from tests.unittests.test_controller.test_rated_peer_storage import _poll


def _render(controller, tmp_path, pair):
    custody, result = _poll(controller, tmp_path, pair, "20.00")
    controller._Controller__lftp = custody.backend
    state = controller._lftp_status
    builder = controller._Controller__model_builder
    original = builder.build_model

    def overrun(*args, **kwargs):
        model = original(*args, **kwargs)
        # Cross the already adopted cadence deadline without a timing race.
        assert state.latest is state.adopted and state.latest is not None
        state.next_poll_at = datetime.now() - timedelta(milliseconds=1)
        return model

    def read():
        state.accept_native(result, controller._Controller__progress_publication_epoch, "poll")
        return result.statuses, True

    state.refresh_at()
    builder.request_rebuild()
    with patch.object(controller, "_get_lftp_status_snapshot", read), patch.object(
            builder, "build_model", side_effect=overrun) as rendered:
        controller.runtime_turn.run()
    assert rendered.call_count == 1
    return result


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("change", ["scan", "disjoint", "overlap", "nested", "expired", "epoch", "stop"])
def test_slow_render_hands_off_due_read_once_without_consuming_the_next_scan(tmp_path, pair, change):
    with _downloads(tmp_path) as controller:
        result = _render(controller, tmp_path, pair)
        state = controller._lftp_status
        owner = controller._Controller__lftp_owner
        key = result.statuses[0].file_id
        if change == "disjoint":
            controller._pending_completions.add(("peer", "one", None))
        elif change in ("overlap", "nested"):
            name = "other.bin" if change == "overlap" else "other.bin/leaf"
            controller._pending_completions.add((name, pair, None))
        elif change == "expired":
            state.expires_at = datetime.now() - timedelta(seconds=1)
        elif change == "epoch":
            controller._Controller__progress_publication_epoch += 1
        elif change == "stop":
            controller._Controller__persist.stopped_file_names.add(key)

        if change not in ("scan", "disjoint"):
            with patch.object(controller._Controller__updater, "update") as render:
                controller.runtime_turn.run()
                render.assert_called_once()
                assert owner.status_future is None
            return

        started, release = Event(), Event()
        update = controller._Controller__updater.update
        before = state.healthy_lease
        controller._Controller__model_builder.request_rebuild()

        def native(*args, **kwargs):
            started.set()
            assert release.wait(5)
            return result

        try:
            with patch("controller.transfer_status_runtime.poll_lftp_status", side_effect=native) as poll, \
                    patch.object(controller._Controller__updater, "update", wraps=update) as renders:
                controller.runtime_turn.run()
                assert started.wait(1)
                renders.assert_not_called()
                assert state.latest is None and state.healthy_lease == before
                if change == "scan":
                    release.set()
                    owner.status_future.result(timeout=2)
                controller.runtime_turn.run()
                renders.assert_called_once()
                poll.assert_called_once()
                if change == "scan":
                    assert owner.status_future is None and state.latest is not None
                else:
                    assert owner.status_future is not None and state.latest is None
                    assert state.healthy_lease == before
        finally:
            release.set()

def test_late_poll_cannot_replace_a_new_writer_after_invalidation(tmp_path):
    with _downloads(tmp_path) as controller:
        retired = _render(controller, tmp_path, "one")
        state = controller._lftp_status
        owner = controller._Controller__lftp_owner
        started, release = Event(), Event()

        def native(*args, **kwargs):
            started.set()
            assert release.wait(5)
            return retired

        try:
            with patch("controller.transfer_status_runtime.poll_lftp_status", side_effect=native):
                controller.runtime_turn.run()
                assert started.wait(1)
                old = owner.status_future
                assert old is not None and not old.done()
                controller._Controller__invalidate_transfer_status_locked()
                assert state.latest is state.render_overrun is owner.status_future is None
                _, current = _poll(controller, tmp_path, "one", "30.00")
                receipt = state.latest
                assert receipt is not None and receipt.statuses is current.statuses
                release.set()
                old.result(timeout=2)
                assert owner.completed_status() is None
                assert state.latest is receipt and state.rows is current.statuses
                assert retired.statuses is not current.statuses
        finally:
            release.set()
