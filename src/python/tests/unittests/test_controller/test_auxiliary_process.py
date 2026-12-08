from contextlib import contextmanager, nullcontext
from concurrent.futures import ThreadPoolExecutor
import os
from threading import Event
from unittest.mock import Mock, call

import pytest

from controller.auxiliary_process import AuxiliaryProcess, IdleReapInProgress
from controller.auxiliary_command_queue import AuxiliaryCommandQueue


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


def test_starts_once_and_reaps_only_after_an_uninterrupted_idle_interval():
    initial, replacement = _process(), _process()
    owner, logs, teardown, _ = _owner(initial, replacement)
    windows = []

    @contextmanager
    def unlocked():
        windows.append("enter")
        try:
            yield
        finally:
            windows.append("exit")

    owner.reap(False, 1, 2)
    assert owner.idle_deadline is None
    initial.start.assert_not_called()
    initial.set_mp_log_queue.assert_called_once_with(logs.queue, 20)
    assert owner.ready(False, unlocked) is initial
    assert owner.ready(True, unlocked) is initial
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
    assert windows == ["enter", "exit"]
    assert owner.process is initial
    assert owner.control_process is replacement
    initial.close_queues.assert_not_called()
    with pytest.raises(IdleReapInProgress):
        owner.ready(False, unlocked)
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
    assert owner.ready(False, unlocked) is replacement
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
    owner.ready(False, nullcontext)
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
    owner.ready(False, nullcontext)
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
        owner.ready(False, nullcontext)
    owner.reap(False, 3, 1)
    assert owner._idle_reap.stop.result(timeout=2)
    owner.observe()
    owner.reap(False, 3, 1)
    owner._idle_reap.disposal.result(timeout=2)
    owner.reap(False, 3, 1)
    assert owner.ready(False, nullcontext) is replacement
    owner.close()
    initial.close_queues.assert_called_once_with()
    assert teardown.call_args_list[:2] == [call("idle extract process", initial, close_queues=False)] * 2


def test_failed_disposal_blocks_new_dispatch_until_same_old_generation_is_closed():
    initial, replacement = _process(), _process()
    owner, _, teardown, logger = _owner(initial, replacement)
    initial.close_queues.side_effect = [TimeoutError("still feeding"), None]
    owner.ready(False, nullcontext)
    owner.reap(False, 1, 1)
    owner.reap(False, 2, 1)
    assert owner._idle_reap.stop.result(timeout=2)
    owner.observe()
    owner.reap(False, 2, 1)
    assert not owner._idle_reap.disposal.result(timeout=2)
    owner.reap(False, 2, 1)
    with pytest.raises(IdleReapInProgress):
        owner.ready(False, nullcontext)
    replacement.start.assert_not_called()
    logger.exception.assert_called_once_with("Could not close idle %s process queues", "extract")

    owner.reap(False, 3, 1)
    assert owner._idle_reap.disposal.result(timeout=2)
    owner.reap(False, 3, 1)
    assert owner.ready(False, nullcontext) is replacement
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
    owner.ready(False, nullcontext)
    initial.is_alive.return_value = False
    owner.observe()
    owner.observe()
    logger.error.assert_called_once_with("%s worker has died", "extract")
    assert initial.propagate_exception.call_count == 2
    with pytest.raises(RuntimeError, match="still owns pending work"):
        owner.ready(True, nullcontext)
    assert owner.process is initial
    teardown.assert_not_called()
    assert owner.ready(False, nullcontext) is replacement
    teardown.assert_called_once_with("extract process", initial)
    replacement.start.assert_called_once_with()


def test_start_failure_and_timed_out_teardown_do_not_reuse_the_old_generation():
    initial, unused, recovered = _process(), _process(), _process()
    owner, _, teardown, _ = _owner(initial, unused, recovered)
    initial.start.side_effect = RuntimeError("native start failed")
    teardown.side_effect = [False, True, True, True]
    with pytest.raises(RuntimeError, match="native start failed"):
        owner.ready(False, nullcontext)
    with pytest.raises(RuntimeError, match="has not exited"):
        owner.ready(False, nullcontext)
    assert owner.process is initial
    initial.start.assert_called_once_with()
    unused.start.assert_not_called()
    assert owner.ready(False, nullcontext) is recovered
    owner.close()
    assert teardown.call_args_list == [
        call("extract process", initial), call("extract replacement process", unused),
        call("extract process", initial), call("extract process", recovered),
    ]
