"""An asynchronous poll may consume one scheduling turn, never a scanner result."""

from dataclasses import replace
from datetime import datetime, timedelta
from threading import Event
from unittest.mock import patch

import pytest

from controller.lftp_operation_owner import LftpOperationOwner
from controller.placement_completion import MoveBinding
from model import ModelFile
from tests.unittests.test_controller.test_independent_download_updates import _downloads
from tests.unittests.test_controller.test_rated_peer_storage import _poll


def _retire(owner, name="finished.bin", pair="one"):
    key = ModelFile.build_file_id(name, pair)
    pending = owner._pending_completions
    pending.add((name, pair, None))
    pending.regular.retire(key, name, pair, (17, "pget"), MoveBinding(2, 4, "/final", "/staging"))
    assert pending.regular.record(key) is not None
    return key


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("held", [False, True])
def test_one_turn_combines_peer_poll_and_scan_without_waiting(tmp_path, pair, held):
    with _downloads(tmp_path) as controller:
        key = _retire(controller)
        custody, result = _poll(controller, tmp_path, pair, "20.00")
        controller._Controller__lftp = custody.backend
        owner = controller._Controller__lftp_owner
        state = owner.status
        state.next_poll_at = datetime.now() - timedelta(seconds=1)
        old = state.origin(controller._Controller__progress_publication_epoch)
        expiry = state.healthy_lease
        scanner = controller._Controller__active_scan_process
        scanner.run_loop()
        started, release = Event(), Event()
        update = controller._Controller__updater.update

        def native(*args, **kwargs):
            started.set()
            assert release.wait(5)
            return result

        try:
            with patch("controller.transfer_status_runtime.poll_lftp_status", side_effect=native) as poll, \
                    patch.object(controller._Controller__updater, "update", wraps=update) as renders:
                controller.runtime_turn.run()
                assert started.wait(1)
                assert renders.call_count == 0
                assert owner.status_future is not None and not owner.status_future.done()
                assert state.latest is None and state.healthy_lease == expiry
                assert key in controller._pending_completions
                if not held:
                    release.set()
                    owner.status_future.result(timeout=2)
                controller.runtime_turn.run()
                assert renders.call_count == 1
                assert poll.call_count == 1
                if held:
                    assert state.latest is None and state.healthy_lease == expiry
                    assert owner.status_future is not None
                else:
                    assert owner.status_future is None and state.latest is not None and state.latest is not old
        finally:
            release.set()


@pytest.mark.parametrize("change", [
    "none", "same", "unknown", "epoch", "expired", "retry", "early", "no_regular",
    "incomplete", "duplicate", "stopped", "not_latest", "failed_submit",
])
def test_handoff_requires_disjoint_due_current_jobs(tmp_path, change):
    with _downloads(tmp_path) as controller:
        custody, _ = _poll(controller, tmp_path, "one", "20.00")
        controller._Controller__lftp = custody.backend
        owner = controller._Controller__lftp_owner
        state = owner.status
        state.next_poll_at = datetime.now() - timedelta(seconds=1)
        if change != "none":
            key = _retire(controller, "other.bin" if change == "same" else "finished.bin")
        if change == "unknown":
            controller._pending_completions.add(("unscoped", None, None))
        elif change == "epoch":
            controller._Controller__progress_publication_epoch += 1
        elif change == "expired":
            state.expires_at = datetime.now() - timedelta(seconds=1)
        elif change == "retry":
            state.retry_active = True
        elif change == "early":
            state.next_poll_at = datetime.now() + timedelta(seconds=10)
        elif change == "no_regular":
            controller._pending_completions.regular.discard(key)
        elif change == "incomplete":
            state.adopted = state.latest = replace(state.latest, complete=False)
        elif change == "duplicate":
            state.rows.append(state.rows[0])
        elif change == "stopped":
            controller._Controller__persist.stopped_file_names.add(state.rows[0].file_id)
        elif change == "not_latest":
            state.latest = None
        elif change == "failed_submit":
            controller._Controller__submit_lftp_operation = lambda *a, **kw: False
        with patch.object(controller._Controller__updater, "update") as render:
            controller.runtime_turn.run()
            render.assert_called_once()
            assert owner.status_future is None


def test_guard_and_poll_cannot_reserve_consecutive_turns():
    owner = LftpOperationOwner(lambda: None)
    calls = []

    def start():
        calls.append(True)
        return True

    owner._guard_submitted = True
    assert owner.take_guarded_handoff(start)
    assert not owner.take_guarded_handoff(start)
    assert not calls
    assert owner.take_guarded_handoff(start)
    owner._guard_submitted = True
    assert not owner.take_guarded_handoff(start)
    assert calls == [True]
