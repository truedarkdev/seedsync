from threading import Lock
from unittest.mock import Mock

import pytest

from controller.active_progress_trace import direct_counter_details, retiring_counter
from controller.direct_progress import CounterPoll, DirectProgress
from lftp import LftpJobStatus
from model import ActiveProgressOverlay, Model, ModelFile


@pytest.mark.parametrize("change", ["none", "epoch", "stop", "generation", "publication", "late_failure", "projection", "retain"])
def test_counter_projection_rechecks_ownership_before_publication(change):
    model, lock = Model(), Lock()
    file = ModelFile("folder", True)
    file.path_pair_id = "one"
    file.state = ModelFile.State.DOWNLOADING
    file.remote_size = 100
    file.local_size = file.transferred_size = file.download_progress = 10
    file.is_stoppable = True
    model.add_file(file)
    key = file.file_id
    row = LftpJobStatus(7, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "folder", "")
    row.path_pair_id = "one"
    row.total_transfer_state = LftpJobStatus.TransferState(20, 100, 20, 4, 5)
    poll = CounterPoll(True, [row], {key: [row]}, 1, set())
    projected = ActiveProgressOverlay(20, 20, 4, 5)
    newer = ActiveProgressOverlay(33, 33, 5, 6)
    builder = Mock()
    builder.has_only_live_progress_with_active_scan.return_value = True
    retain = builder.record_read_only_lftp_root_counter_overlays
    retain.return_value = change != "retain"
    observation = []

    def project(known, safe):
        observation.append((lock.locked(), known(key), safe(key)))
        if change == "projection":
            raise ValueError("counter unavailable")
        if change in ("publication", "late_failure"):
            with lock:
                model.publish_active_lftp_root_counters({key: newer}, {key: (7, "mirror")}, lambda _: True, lambda _: 1)
        if change == "late_failure":
            raise ValueError("counter unavailable")
        return {key: projected}

    builder.build_read_only_lftp_root_counter_overlays.side_effect = project
    attempt = DirectProgress()
    attempt.publish(
        model, builder, lock, poll, known=model.has_root_file,
        stopped=lambda *_: bool(observation) and change == "stop",
        current=lambda: change != "generation",
        lifecycle=lambda _: 2 if observation and change == "epoch" else 1,
    )
    assert observation == [(False, True, True)]
    assert attempt.accepted == (change == "none")
    if change in ("none", "retain"):
        retain.assert_called_once_with({key: projected})
        assert model.active_progress_overlay(key) == projected
        assert attempt.clear_pending == (change == "retain")
    else:
        retain.assert_not_called()
        if change in ("publication", "late_failure"):
            assert model.active_progress_overlay(key) == newer
            assert not attempt.clear_pending
        else:
            assert model.active_progress_overlay(key) is None


def test_direct_observations_skip_busy_model_and_release_failed_read():
    attempt = DirectProgress(target="private", prior={"private": ActiveProgressOverlay(20, 20, 4, 5)})
    busy = Mock()
    busy.acquire.return_value = False
    read_model = Mock(side_effect=RuntimeError("optional read failed"))
    assert retiring_counter(read_model, busy) is None
    details = direct_counter_details(attempt, busy, read_model)
    assert busy.acquire.call_count == 2
    assert all(call.args == (False,) for call in busy.acquire.call_args_list)
    busy.release.assert_not_called()
    read_model.assert_not_called()
    assert details["destination"] == "unknown"
    assert details["monotonic_relation"] == "unknown"
    assert "private" not in repr(details)

    lock = Lock()
    with pytest.raises(RuntimeError):
        direct_counter_details(attempt, lock, read_model)
    assert not lock.locked()
