from concurrent.futures import Future, ThreadPoolExecutor
import os
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest

from controller.auxiliary_process import (
    AuxiliaryDispatchStatus, AuxiliaryProcess, AuxiliaryStartReceipt, IdleReapInProgress, PendingAuxiliaryStarts,
    auxiliary_preflight,
)
from controller.auxiliary_command_queue import AuxiliaryCommandQueue
from model import ModelFile


def _process():
    process = Mock(pid=None)
    process.start.side_effect = lambda: setattr(process, "pid", 123)
    process.is_alive.return_value = True
    return process


def _owner(*processes):
    build = Mock(side_effect=processes)
    logs = Mock(log_level=20)
    teardown = Mock(return_value=True)
    logger = Mock()
    return AuxiliaryProcess("extract", build, logs, teardown, logger, Mock()), logs, teardown, logger


def _start(owner):
    receipt = owner.ready(False)
    assert isinstance(receipt, AuxiliaryStartReceipt)
    assert receipt.finished.result(timeout=2)
    owner.observe()
    assert owner.started(receipt)
    return receipt.process


def test_parked_starts_keep_distinct_scope_receipts_and_release_exact_fences(monkeypatch):
    monkeypatch.setattr("controller.auxiliary_process.monotonic", lambda: 0.0)
    starts = PendingAuxiliaryStarts()
    selected = SimpleNamespace(file_id="selected", path_pair_id="pair-a", full_path="Archive/part.zip")
    peer = SimpleNamespace(file_id="peer", path_pair_id="pair-b", full_path=selected.full_path)
    sibling = SimpleNamespace(file_id="other", path_pair_id="pair-a", full_path="Archive2/part.zip")
    first, duplicate, other = (object() for _ in range(3))
    receipt = AuxiliaryStartReceipt(_process(), Future())
    worker = Mock()
    worker.dispatch.return_value = receipt
    worker.started.return_value = None
    pending = set()
    send, reject = Mock(), Mock()
    for command, file in ((first, selected), (duplicate, selected), (other, peer)):
        assert starts.offer(command, file, worker, pending, send, timeout=5) is None
    in_drain = {"unrelated"}
    assert starts.file_ids() == {selected.file_id, peer.file_id}
    assert list(starts.resume(3, in_drain, reject)) == []
    assert in_drain == {"unrelated"}
    ancestor = SimpleNamespace(path_pair_id="pair-a", full_path="archive")
    assert starts.control_scope(ancestor, in_drain, reject, stop=False)
    assert not starts.control_scope(sibling, in_drain, reject, stop=False)
    assert not starts.control_scope(ancestor, in_drain, reject, stop=True)
    assert reject.call_args_list == [call(first), call(duplicate)]
    assert in_drain == {"unrelated", selected.file_id}
    assert not starts.control_scope(ancestor, in_drain, reject, stop=False)
    assert starts.control_scope(peer, in_drain, reject, stop=False)
    worker.started.return_value = True
    assert list(starts.resume(4, in_drain, reject)) == [(other, peer.file_id)]
    assert in_drain == {"unrelated", selected.file_id, peer.file_id}
    assert list(starts.resume(4, in_drain, reject)) == []


def test_interrupted_receipt_iteration_keeps_unconsumed_commands():
    starts = PendingAuxiliaryStarts()
    worker = Mock()
    worker.dispatch.return_value = AuxiliaryStartReceipt(_process(), Future())
    worker.started.return_value = True
    for name in ("first", "second"):
        file = SimpleNamespace(file_id=name, path_pair_id="a", full_path=name)
        assert starts.offer(name, file, worker, set(), Mock(), timeout=10) is None
    ids = set()
    resumed = starts.resume(0, ids, Mock())
    assert next(resumed) == ("first", "first")
    assert ids == {"first"}
    assert starts.file_ids() == {"second"}
    assert list(starts.resume(0, ids, Mock())) == [("second", "second")]
    assert list(resumed) == []
    assert not starts.file_ids()


def test_parked_starts_report_expired_or_refused_before_resuming_ready_work(monkeypatch):
    monkeypatch.setattr("controller.auxiliary_process.monotonic", lambda: 0.0)
    starts = PendingAuxiliaryStarts()
    ready, failed, expired, pending = (object() for _ in range(4))
    file = SimpleNamespace(file_id="one", path_pair_id="a", full_path="file")
    next_file = SimpleNamespace(file_id="two", path_pair_id="b", full_path="file")
    receipt = AuxiliaryStartReceipt(_process(), Future())
    workers = [Mock() for _ in range(4)]
    for worker, command, target, timeout, allowed in zip(
            workers, (ready, failed, expired, pending), (file, file, file, next_file), (8, 8, 5, 8),
            (True, False, True, None), strict=True,
    ):
        worker.dispatch.return_value = receipt
        worker.started.return_value = allowed
        assert starts.offer(command, target, worker, set(), Mock(), timeout=timeout) is None
    in_drain = set()
    reject = Mock()
    resumed = starts.resume(5, in_drain, reject)
    assert reject.call_args_list == [call(failed), call(expired)]
    assert list(resumed) == [(ready, file.file_id)]
    assert in_drain == {file.file_id}
    for worker in (workers[0], workers[1], workers[3]):
        worker.started.assert_called_once_with(receipt)
    workers[2].started.assert_not_called()
    dispatch_ids = {file.file_id, next_file.file_id}
    assert starts.take_all(dispatch_ids) == (pending,)
    assert dispatch_ids == {file.file_id}
    assert not starts.file_ids()


@pytest.mark.parametrize(("extracting", "state", "local", "remote", "expected"), [
    (True, ModelFile.State.DEFAULT, 0, None, None),
    (True, ModelFile.State.QUEUED, None, None, (409, "state_not_allowed")),
    (False, ModelFile.State.DEFAULT, 5, 5, (409, "state_not_allowed")),
    (False, ModelFile.State.DOWNLOADED, None, None, (404, "missing_local_file")),
    (False, ModelFile.State.DOWNLOADED, 5, None, (404, "missing_remote_file")),
    (False, ModelFile.State.CORRUPT, 5, 5, None),
])
def test_auxiliary_preflight_preserves_state_and_presence_priority(extracting, state, local, remote, expected):
    file = ModelFile("target", False)
    file.state, file.local_size, file.remote_size = state, local, remote
    error = auxiliary_preflight(file, file.name, extracting=extracting)
    assert (error[1:] if error is not None else None) == expected


@pytest.mark.parametrize("extracting", [True, False])
@pytest.mark.parametrize("flag", ["final_move_active", "final_move_pending"])
def test_auxiliary_commands_wait_for_placement_even_when_all_bytes_arrived(extracting, flag):
    file = ModelFile("sample.zip", False)
    file.state = ModelFile.State.DOWNLOADED
    file.remote_size = file.local_size = 144
    setattr(file, flag, True)
    error = auxiliary_preflight(file, file.name, extracting=extracting)
    assert error is not None and error[1:] == (409, "state_not_allowed")
    setattr(file, flag, False)
    assert auxiliary_preflight(file, file.name, extracting=extracting) is None


def test_dispatch_reserves_an_id_only_when_sent_and_preserves_a_failed_duplicate():
    process = _process()
    owner, _, _, _ = _owner(process)
    pending = {"peer"}
    send = Mock()
    try:
        start = owner.dispatch("selected", pending, send)
        assert isinstance(start, AuxiliaryStartReceipt)
        assert owner.dispatch("selected", pending, send) is start
        assert pending == {"peer"}
        send.assert_not_called()
        assert start.finished.result(timeout=2)
        owner.observe()

        def fail_send(worker):
            assert worker is process
            assert pending == {"peer", "selected"}
            raise OSError("worker queue failed")

        assert owner.dispatch("selected", pending, fail_send) is AuxiliaryDispatchStatus.FAILED
        assert pending == {"peer"}
        assert owner.dispatch("selected", pending, send) is AuxiliaryDispatchStatus.DISPATCHED
        send.assert_called_once_with(process)
        assert owner.dispatch("selected", pending, fail_send) is AuxiliaryDispatchStatus.FAILED
        assert pending == {"peer", "selected"}
    finally:
        owner.close()


def test_starts_once_and_reaps_only_after_an_uninterrupted_idle_interval():
    initial, replacement = _process(), _process()
    owner, logs, teardown, _ = _owner(initial, replacement)
    owner.reap(False, 1, 2)
    assert owner.idle_deadline is None
    initial.start.assert_not_called()
    initial.set_mp_log_queue.assert_called_once_with(logs.queue, 20)
    assert _start(owner) is initial
    assert owner.ready(True) is initial
    initial.start.assert_called_once_with()
    owner.reap(False, 2, 2)
    assert owner.idle_deadline == 4
    owner.reap(True, 5, 2)
    assert owner.idle_deadline is None
    owner.reap(False, 6, 2)
    owner.reap(False, 7, 2)
    teardown.assert_not_called()
    owner.reap(False, 8, 2)
    owner._idle_reap.stop.result(timeout=2)
    teardown.assert_called_once_with("idle extract process", initial, close_queues=False)
    assert owner.process is initial
    assert owner.control_process is replacement
    initial.close_queues.assert_not_called()
    with pytest.raises(IdleReapInProgress):
        owner.ready(False)
    pending: set[str] = set()
    send = Mock()
    assert owner.dispatch("selected", pending, send) is AuxiliaryDispatchStatus.UNAVAILABLE
    assert not pending
    send.assert_not_called()
    owner.reap(False, 8, 2)
    initial.close_queues.assert_not_called()
    owner.observe()
    owner.reap(False, 8, 2)
    owner._idle_reap.disposal.result(timeout=2)
    owner.reap(False, 8, 2)
    assert owner.process is replacement
    assert owner.idle_deadline is None
    replacement.set_mp_log_queue.assert_called_once_with(logs.queue, 20)
    replacement.start.assert_not_called()
    assert _start(owner) is replacement
    initial.close_queues.assert_called_once_with()
    owner.close()


def test_shutdown_waits_for_exact_stop_and_disposes_each_generation_once():
    initial, replacement = _process(), _process()
    owner, _, teardown, _ = _owner(initial, replacement)
    entered, release, closed = Event(), Event(), Event()

    def held_stop(label, process, *, close_queues=True):
        if process is initial:
            assert not close_queues
            entered.set()
            assert release.wait(2)
        return True

    teardown.side_effect = held_stop
    _start(owner)
    owner.reap(False, 1, 1)
    owner.reap(False, 2, 1)
    with ThreadPoolExecutor(max_workers=1) as executor:
        def close_owner():
            owner.close()
            closed.set()

        finished = executor.submit(close_owner)
        try:
            assert entered.wait(1)
            assert not closed.is_set()
            initial.close_queues.assert_not_called()
        finally:
            release.set()
        finished.result(timeout=2)
    assert closed.is_set()
    initial.close_queues.assert_called_once_with()
    assert teardown.call_args_list == [
        call("idle extract process", initial, close_queues=False), call("extract process", replacement),
    ]


def test_timed_out_idle_stop_keeps_the_same_generation_until_a_retry_succeeds():
    initial, replacement = _process(), _process()
    owner, _, teardown, _ = _owner(initial, replacement)
    teardown.side_effect = [False, True, True]
    _start(owner)
    owner.reap(False, 1, 1)
    owner.reap(False, 2, 1)
    assert not owner._idle_reap.stop.result(timeout=2)
    owner.observe()
    owner.reap(False, 2, 1)
    assert owner.idle_deadline == 3
    assert owner.process is initial
    assert owner.control_process is replacement
    initial.close_queues.assert_not_called()
    with pytest.raises(IdleReapInProgress):
        _start(owner)
    owner.reap(False, 3, 1)
    assert owner._idle_reap.stop.result(timeout=2)
    owner.observe()
    owner.reap(False, 3, 1)
    owner._idle_reap.disposal.result(timeout=2)
    owner.reap(False, 3, 1)
    assert _start(owner) is replacement
    owner.close()
    initial.close_queues.assert_called_once_with()
    assert teardown.call_args_list[:2] == [call("idle extract process", initial, close_queues=False)] * 2


def test_failed_disposal_blocks_new_dispatch_until_same_old_generation_is_closed():
    initial, replacement = _process(), _process()
    owner, _, teardown, logger = _owner(initial, replacement)
    initial.close_queues.side_effect = [TimeoutError("still feeding"), None]
    _start(owner)
    owner.reap(False, 1, 1)
    owner.reap(False, 2, 1)
    assert owner._idle_reap.stop.result(timeout=2)
    owner.observe()
    owner.reap(False, 2, 1)
    assert not owner._idle_reap.disposal.result(timeout=2)
    owner.reap(False, 2, 1)
    with pytest.raises(IdleReapInProgress):
        _start(owner)
    replacement.start.assert_not_called()
    logger.exception.assert_called_once_with("Could not close idle %s process queues", "extract")

    owner.reap(False, 3, 1)
    assert owner._idle_reap.disposal.result(timeout=2)
    owner.reap(False, 3, 1)
    assert _start(owner) is replacement
    owner.close()
    assert initial.close_queues.call_count == 2
    teardown.assert_any_call("idle extract process", initial, close_queues=False)


@pytest.mark.skipif(os.name != "posix", reason="POSIX pipe saturation control")
def test_saturated_command_queue_closes_its_actual_feeder_and_endpoints():
    commands = AuxiliaryCommandQueue()
    for _ in range(32):
        commands.put("obsolete-path-" + "x" * 32768)
    feeder = commands._thread
    assert feeder is not None and feeder.is_alive()
    commands.close_after_consumer()
    assert not feeder.is_alive()
    assert commands._reader.closed and commands._writer.closed


@pytest.mark.skipif(os.name != "posix", reason="POSIX pipe endpoint control")
def test_command_queue_close_times_out_while_another_reader_holds_the_pipe():
    commands = AuxiliaryCommandQueue()
    extra_reader = os.dup(commands._reader.fileno())
    try:
        commands.put("obsolete-path-" + "x" * (4 * 1024 * 1024))
        with pytest.raises(TimeoutError, match="feeder did not exit"):
            commands.close_after_consumer()
        assert commands._thread.is_alive()
    finally:
        os.close(extra_reader)
    commands.close_after_consumer()
    assert not commands._thread.is_alive()
    assert commands._reader.closed and commands._writer.closed


def test_observed_death_keeps_pending_work_with_its_original_process():
    initial, replacement = _process(), _process()
    owner, _, teardown, logger = _owner(initial, replacement)
    _start(owner)
    initial.propagate_exception.reset_mock()
    initial.is_alive.return_value = False
    owner.observe()
    owner.observe()
    logger.error.assert_called_once_with("%s worker has died", "extract")
    assert initial.propagate_exception.call_count == 2
    with pytest.raises(RuntimeError, match="still owns pending work"):
        owner.ready(True)
    assert owner.process is initial
    teardown.assert_not_called()
    with pytest.raises(IdleReapInProgress):
        owner.ready(False)
    owner.reap(False, 1, 1)
    assert owner._idle_reap.stop.result(timeout=2)
    owner.observe()
    owner.reap(False, 1, 1)
    assert owner._idle_reap.disposal.result(timeout=2)
    owner.reap(False, 1, 1)
    assert _start(owner) is replacement
    teardown.assert_called_once_with("idle extract process", initial, close_queues=False)
    owner.close()


def test_start_failure_retires_the_same_generation_off_loop():
    initial, replacement = _process(), _process()
    owner, _, teardown, logger = _owner(initial, replacement)
    initial.start.side_effect = RuntimeError("native start failed")
    receipt = owner.ready(False)
    assert isinstance(receipt, AuxiliaryStartReceipt)
    assert not receipt.finished.result(timeout=2)
    owner.observe()
    assert not owner.started(receipt)
    logger.exception.assert_called_once_with("Could not start %s process", "extract")
    with pytest.raises(IdleReapInProgress):
        owner.ready(False)
    owner.reap(False, 1, 1)
    assert owner._idle_reap.stop.result(timeout=2)
    owner.observe()
    owner.reap(False, 1, 1)
    assert owner._idle_reap.disposal.result(timeout=2)
    owner.reap(False, 1, 1)
    assert _start(owner) is replacement
    owner.close()
    assert teardown.call_args_list == [
        call("idle extract process", initial, close_queues=False), call("extract process", replacement),
    ]


def test_native_start_applies_latest_configuration_before_receipt_is_accepted():
    process = _process()
    owner, _, _, _ = _owner(process)
    entered, release = Event(), Event()
    previous_paths, latest_paths, pairs = Mock(), Mock(), Mock()

    def held_start():
        entered.set()
        assert release.wait(2)
        process.pid = 123

    process.start.side_effect = held_start
    receipt = owner.ready(False)
    try:
        assert entered.wait(1)
        owner.configure("paths", previous_paths)
        owner.configure("pairs", pairs)
        owner.configure("paths", latest_paths)
        assert owner.ready(False) is receipt
        assert not owner.started(receipt)
        latest_paths.assert_not_called()
        pairs.assert_not_called()
    finally:
        release.set()
    assert receipt.finished.result(timeout=2)
    owner.observe()
    assert owner.started(receipt)
    previous_paths.assert_not_called()
    latest_paths.assert_called_once_with(process)
    pairs.assert_called_once_with(process)
    owner.close()
