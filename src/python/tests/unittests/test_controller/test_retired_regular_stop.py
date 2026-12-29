"""Exercise Stop while a measured regular waits for placement beside active peers."""

import os
import shutil
import sys
from datetime import datetime
from threading import Event
from unittest.mock import patch

import pytest

from controller import Controller
from controller.command_cleanup import DeleteCommand
from controller.command_completion import owns_completion_publication
from lftp import LftpError
from model import ActiveProgressOverlay
from tests.unittests.test_controller.test_default_mirror_handoff import _completed_poll, _default_mirror_controller
from tests.unittests.test_controller.test_deferred_regular_handoff import _observe, _record, _running
from tests.unittests.test_controller.test_independent_download_updates import _drive, _submit


def _refuse_replays(owner, key):
    actions = Controller.Command.Action
    with patch.object(DeleteCommand, "start_worker") as launch, \
            patch.object(DeleteCommand, "prepare_local", return_value=None) as prepare, \
            patch.object(owner._auxiliary.starts, "offer", return_value=None) as offer, \
            patch.object(owner._move_attempts, "supersede") as supersede:
        for action in (actions.DELETE_REMOTE, actions.DELETE_LOCAL, actions.QUEUE, actions.EXTRACT):
            reply = _submit(owner, action, key)
            owner._Controller__process_commands()
            assert len(reply) == 1 and reply[0][1] == 409, (action, reply)
        launch.assert_not_called()
        prepare.assert_not_called()
        offer.assert_not_called()
        supersede.assert_not_called()
    owner._Controller__lftp.queue.assert_not_called()
    assert key not in owner._Controller__deferred_queue_intents


@pytest.mark.skipif(sys.platform != "linux", reason="requires native scanner runtime")
@pytest.mark.parametrize("event", ["rejected", "error", "accepted", "takeover", "timeout", "peer", "replacement", "unrendered"])
def test_scoped_stop_keeps_retired_file_protected_until_confirmation(tmp_path, event):
    with _default_mirror_controller(tmp_path) as fixture:
        owner, remote, stage, final, active, local, sources, poll, _ = fixture
        job, peer, successor, other = [_running(i, count) for i, count in enumerate((90, 20, 10, 0), 1)]
        key = job.file_id
        for item in job, peer, successor, other:
            path = remote / item.name
            path.write_bytes(b"x" * 100)
            os.utime(path, (1700000000,) * 2)
            item.remote_path, item.local_path = str(path), str(stage / item.name)
        for scanner in active, local, sources:
            scanner._ScannerProcess__run_inline_scan()
        poll([])
        poll([job, peer])
        _observe(owner, key)
        temp = stage / (job.name + ".lftp")
        staged = stage / job.name
        sidecar = temp.with_name(temp.name + ".lftp-pget-status")
        shutil.copy2(remote / job.name, temp)
        sidecar.write_text("size=100\n0.pos=80\n")
        active._ScannerProcess__run_inline_scan()
        poll([job, peer])
        model = owner._Controller__model
        assert model.publish_active_lftp_root_counters(
            {key: ActiveProgressOverlay(99, 99, 123, 1)}, {key: (job.id, "pget")},
            lambda _: True, lambda _: owner._Controller__progress_publication_epoch,
        )[1] == "accepted"
        sidecar.unlink()
        temp.rename(staged)
        poll([peer, successor])
        pending = owner._pending_completions
        progress = owner._Controller__pending_completion_progress
        prior = pending.regular.record(key)
        assert prior.job == (job.id, "pget") and owns_completion_publication(pending, progress, key)
        assert _record(owner, key)["transferred_size"] == 99

        backend = owner._Controller__lftp
        sent, finish = Event(), Event()

        accepted = event in ("accepted", "takeover", "timeout")

        def kill(name, **kwargs):
            assert name == job.name and kwargs["path_pair_id"] == "one"
            sent.set()
            assert finish.wait(5)
            if event == "error":
                raise LftpError("fixture failure")
            return accepted

        backend.kill.side_effect = kill
        try:
            stop = _submit(owner, Controller.Command.Action.STOP, key)
            owner._Controller__process_commands()
            assert sent.wait(2) and stop == []
            operation, = owner._Controller__lftp_owner.operations()
            assert operation.stop.pending_completion and not operation.future.done()
            if event != "unrendered":
                following = [_running(2, 31), _running(3, 14)]
                backend._status_with_private_census.return_value = (following, True, True)
                requests = backend._status_with_private_census.call_count
                owner.process()
                future = owner._Controller__lftp_owner.status_future
                assert future is not None
                assert _record(owner, key)["view"]["status"] == "stopped"
            _refuse_replays(owner, key)
            duplicate = _submit(owner, Controller.Command.Action.STOP, key)
            owner._Controller__process_commands()
            assert duplicate == [] and backend.kill.call_count == 1
            if event == "peer":
                with patch.object(DeleteCommand, "start_worker") as launch:
                    _submit(owner, Controller.Command.Action.DELETE_REMOTE, other.file_id)
                    owner._Controller__process_commands()
                    launch.assert_called_once()
        finally:
            finish.set()
        if event == "error":
            with pytest.raises(LftpError):
                operation.future.result(timeout=2)
        else:
            assert operation.future.result(timeout=2) is accepted
        if event == "peer":
            # The disjoint Delete advances its own lifecycle and cancels
            # the queued pre-change census behind the held native call.
            assert future.cancelled() and backend._status_with_private_census.call_count == requests
        elif event != "unrendered":
            fresh = _completed_poll(future, following)
            assert backend._status_with_private_census.call_count == requests + 1
        owner._Controller__drain_lftp_operations()
        if accepted:
            assert owner._Controller__lftp_owner.status_future is None
            assert owner._lftp_status.adopted is None or owner._lftp_status.adopted.statuses is not fresh.statuses
            assert not stop and operation.stop.waiting
            _refuse_replays(owner, key)
            if event == "takeover":
                new = _running(1, 21)
                new.id = 7
                new.remote_path, new.local_path = job.remote_path, job.local_path
                poll([new, peer])
                assert not stop and operation.stop.waiting
                _refuse_replays(owner, key)
            if event == "timeout":
                operation.stop.deadline = 0
                owner._Controller__drain_lftp_operations()
                assert stop == duplicate and stop[0][1] == 504
                _refuse_replays(owner, key)
                stop = duplicate = _submit(owner, Controller.Command.Action.STOP, key)
                owner._Controller__process_commands()
                retry, = owner._Controller__lftp_owner.operations()
                assert retry.future.result(timeout=2) is True
                owner._Controller__drain_lftp_operations()
                assert not stop and retry.stop.waiting
            poll([peer, successor])
            assert stop == duplicate == ["ok"]
            assert key not in pending and not pending.regular.stopping(key)
            with patch.object(DeleteCommand, "start_worker") as launch:
                _submit(owner, Controller.Command.Action.DELETE_REMOTE, key)
                owner._Controller__process_commands()
                launch.assert_called_once()
            return
        assert len(stop) == 1 and duplicate == stop and stop[0][1] == (500 if event == "error" else 409)
        assert key not in owner._Controller__persist.stopped_file_names
        restored = pending.regular.record(key)
        assert key in pending and restored.job == prior.job and restored.lifecycle == prior.lifecycle + 1
        assert not pending.regular.has_proof(key) and not pending.regular.stopping(key)
        assert staged.exists() and not (final / job.name).exists()
        _refuse_replays(owner, key)
        if event in ("rejected", "replacement"):
            with patch("controller.lftp_status_intake.accepted_status_poll_deadline", return_value=datetime.max):
                owner.process()
            assert owner._lftp_status.adopted.statuses is fresh.statuses
            assert backend._status_with_private_census.call_count == requests + 1
            assert _record(owner, peer.file_id)["transferred_size"] == 31
        if event == "replacement":
            replacement = _running(1, 21)
            replacement.id = 7
            poll([replacement, peer])
            assert pending.regular.record(key) is None
            assert _record(owner, key)["transferred_size"] == 21
        if event == "rejected":
            active._ScannerProcess__run_inline_scan()
            local._ScannerProcess__run_inline_scan()
            poll([peer, successor])
            _drive(owner, lambda: _record(owner, key)["view"]["status"] == "downloaded")
            assert (final / job.name).read_bytes() == (remote / job.name).read_bytes()
            assert pending.regular.record(key) is None
