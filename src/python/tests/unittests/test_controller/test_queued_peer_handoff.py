"""An acknowledged Queue does not starve a disjoint active reader."""

from dataclasses import replace
from datetime import datetime
from time import monotonic
from unittest.mock import patch

import pytest

from controller.lftp_status_intake import LftpStatusObservation
from controller.queue_dispatch_registry import PendingQueueDispatch
from model.transfer import TransferStatus
from tests.unittests.test_controller.test_independent_download_updates import _downloads
from tests.unittests.test_controller.test_rated_peer_storage import _poll
from tests.unittests.test_controller.test_startup_poll_handoff import _hold_startup


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("case", ["due", "incomplete_startup", "unseen", "unacknowledged", "revoked",
                                  "ordinary", "stopped", "overlap", "omitted", "partial", "extra", "unbound"])
def test_render_overrun_with_queued_regular_peer(tmp_path, pair, case):
    with _downloads(tmp_path) as controller:
        custody, _ = _poll(controller, tmp_path, "one", "20.00")
        engine = custody.backend
        controller._Controller__lftp = engine
        native = engine._Lftp__run_command
        lines = native.return_value.splitlines(keepends=True)
        source = tmp_path / pair / "remote" / "next.bin"
        stage = tmp_path / pair / "stage"
        second = [line.replace("[3]", "[4]").replace("other.bin", "second.bin") for line in lines[2:]]
        lines.extend(second[1:])
        lines.insert(3, second[0].replace("Now executing: ", "-"))
        lines.insert(4, f"\tCommands queued:\n\t1. pget -c {source} -o {stage}/\n")
        native.return_value = "".join(lines)
        result = engine.poll_transfers()
        queued, active, peer = result.statuses
        assert result.complete and result.healthy and queued.state is TransferStatus.State.QUEUED
        assert active.state is TransferStatus.State.RUNNING and queued.path_pair_id == pair
        key = queued.file_id
        dispatches = controller._Controller__pending_queues
        dispatch = PendingQueueDispatch(monotonic(), queued.name, pair, submission_started=True,
                                        acknowledged=True, operation_sequence=dispatches.next_sequence(key))
        assert dispatches.reserve(key, dispatch)
        state = controller._lftp_status
        epoch = controller._Controller__progress_publication_epoch
        state.accept_native(result, epoch, "active")
        state.consume(LftpStatusObservation("healthy", result.statuses, True, datetime.now()),
                      epoch, current_epoch=epoch)
        state.render_overrun = state.latest
        state.next_poll_at = datetime.now()
        controller._Controller__active_downloading_file_names = [(active.name, "one", None), (peer.name, "one", None)]
        controller._pending_completions.add(("peer", "one", None))
        if case == "incomplete_startup":
            _hold_startup(controller, pair)
        elif case == "unseen":
            controller._Controller__active_downloading_file_names = []
        elif case == "unacknowledged":
            dispatch.acknowledged = False
        elif case == "revoked":
            dispatches.next_sequence(key)
        elif case == "ordinary":
            state.render_overrun = None
        elif case == "stopped":
            controller._Controller__persist.stopped_file_names.add(key)
        elif case == "overlap":
            controller._pending_completions.add((queued.name, pair, None))
        elif case in ("omitted", "partial", "unbound"):
            change = {"omitted": dict(unobserved=(queued,)), "partial": dict(complete=False),
                      "unbound": dict(census=None)}
            state.latest = state.adopted = state.render_overrun = replace(state.latest, **change[case])
        elif case == "extra":
            assert dispatches.reserve("unknown", PendingQueueDispatch(monotonic()))

        owner = controller._Controller__lftp_owner
        lease = state.healthy_lease
        start = controller._Controller__start_peer_poll
        with patch("controller.transfer_status_runtime.poll_lftp_status", return_value=result) as read:
            if case in ("due", "incomplete_startup"):
                assert owner.take_guarded_handoff(start)
                assert owner.status_future is not None
                owner.status_future.result(timeout=2)
                assert not owner.take_guarded_handoff(start)
                read.assert_called_once()
            else:
                assert not owner.take_guarded_handoff(start)
                read.assert_not_called()
                assert owner.status_future is None
            assert state.healthy_lease == lease
            assert dispatches[key] is dispatch
