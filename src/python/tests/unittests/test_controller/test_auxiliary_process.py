from contextlib import contextmanager, nullcontext
from unittest.mock import Mock, call

import pytest

from controller.auxiliary_process import AuxiliaryProcess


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
    return AuxiliaryProcess("extract", build, logs, teardown, logger), logs, teardown, logger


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

    owner.reap(False, 1, 2, unlocked)
    assert owner.idle_deadline is None
    initial.start.assert_not_called()
    initial.set_mp_log_queue.assert_called_once_with(logs.queue, 20)
    assert owner.ready(False, unlocked) is initial
    assert owner.ready(True, unlocked) is initial
    initial.start.assert_called_once_with()
    owner.reap(False, 2, 2, unlocked)
    assert owner.idle_deadline == 4
    owner.reap(True, 5, 2, unlocked)
    assert owner.idle_deadline is None
    owner.reap(False, 6, 2, unlocked)
    owner.reap(False, 7, 2, unlocked)
    teardown.assert_not_called()
    owner.reap(False, 8, 2, unlocked)
    teardown.assert_called_once_with("idle extract process", initial)
    assert windows == ["enter", "exit", "enter", "exit"]
    assert owner.process is replacement
    assert owner.idle_deadline is None
    replacement.set_mp_log_queue.assert_called_once_with(logs.queue, 20)
    replacement.start.assert_not_called()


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
