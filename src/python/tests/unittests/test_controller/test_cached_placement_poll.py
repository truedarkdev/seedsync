"""A cached placement turn can cross the next ordinary active poll deadline."""

from dataclasses import replace
from datetime import datetime, timedelta
from threading import Event
from unittest.mock import patch

import pytest

from tests.unittests.test_controller.test_independent_download_updates import _downloads
from tests.unittests.test_controller.test_rated_peer_storage import _poll
from tests.unittests.test_controller.test_startup_poll_handoff import _hold_startup


@pytest.mark.parametrize("case", ["due", "held", "early", "retry", "expired", "stale", "partial",
                                  "omitted", "stopped", "overlap", "epoch"])
def test_cached_turn_only_hands_off_an_unchanged_due_read(tmp_path, case):
    with _downloads(tmp_path) as controller:
        custody, result = _poll(controller, tmp_path, "one", "20.00")
        controller._Controller__lftp = custody.backend
        _hold_startup(controller, "two")
        owner = controller._Controller__lftp_owner
        state = owner.status
        builder = controller._Controller__model_builder
        original = builder.build_model
        state.next_poll_at = datetime.now() + timedelta(seconds=10)
        before = state.healthy_lease
        started, release = Event(), Event()
        observations = []
        consume = state.consume

        def observe(*args, **kwargs):
            intake = consume(*args, **kwargs)
            observations.append((intake.source, intake.observation.kind))
            return intake

        def render(*args, **kwargs):
            model = original(*args, **kwargs)
            assert observations == [("cached_retry", "not_due")]
            if case != "early":
                state.next_poll_at = datetime.now() - timedelta(milliseconds=1)
            if case == "retry":
                state.retry_active = True
            elif case == "expired":
                state.expires_at = datetime.now() - timedelta(seconds=1)
            elif case == "stale":
                state.latest = replace(state.latest)
            elif case == "partial":
                state.adopted = state.latest = replace(state.latest, complete=False)
            elif case == "omitted":
                state.adopted = state.latest = replace(state.latest, unobserved=tuple(result.statuses))
            elif case == "stopped":
                controller._Controller__persist.stopped_file_names.add(result.statuses[0].file_id)
            elif case == "epoch":
                controller._Controller__progress_publication_epoch += 1
            name = "other.bin" if case == "overlap" else "peer"
            controller._pending_completions.add((name, "one", None))
            return model

        def native(*args, **kwargs):
            started.set()
            assert release.wait(5)
            return result

        try:
            with patch("controller.transfer_status_runtime.poll_lftp_status", side_effect=native) as poll:
                builder.request_rebuild()
                with patch.object(state, "consume", side_effect=observe), \
                        patch.object(builder, "build_model", side_effect=render) as built:
                    controller.runtime_turn.run()
                    built.assert_called_once()
                assert state.healthy_lease == before
                if case not in ("due", "held"):
                    poll.assert_not_called()
                    assert owner.status_future is None
                    return
                assert started.wait(1)
                assert state.latest is None and owner.status_future is not None
                updater = controller._Controller__updater
                with patch.object(updater, "update", wraps=updater.update) as update:
                    if case == "held":
                        controller.runtime_turn.run()
                        update.assert_not_called()
                    else:
                        release.set()
                        owner.status_future.result(timeout=2)
                    controller.runtime_turn.run()
                    update.assert_called_once()
                    poll.assert_called_once()
                    if case == "held":
                        assert state.latest is None and state.healthy_lease == before
                    else:
                        assert state.latest is not None and owner.status_future is None
        finally:
            release.set()
