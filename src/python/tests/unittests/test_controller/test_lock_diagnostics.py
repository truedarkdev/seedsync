"""Exercise the same deadline and reporting path used by the running monitor."""

from threading import Event, Thread
from unittest.mock import Mock, patch

import pytest

from controller.observed_lock import ObservedLock


@pytest.mark.parametrize("unavailable", [False, True])
def test_deadline_captures_owner_code_before_release_without_exposing_values(unavailable):
    log = Mock()
    lock = ObservedLock("work_state", log, reentrant=True)
    ready, finish = Event(), Event()
    namespace = {"__name__": "controller.lock_fixture"}
    exec(compile(
        "def blocked(lock, ready, finish, payload):\n"
        "    with lock, lock:\n"
        "        ready.set()\n"
        "        finish.wait(5)\n", "/private/location/example.py", "exec",
    ), namespace)
    worker = Thread(target=namespace["blocked"], args=(lock, ready, finish, "private-value"))
    with patch("controller.observed_lock.monotonic_ns", return_value=0) as clock:
        worker.start()
        try:
            assert ready.wait(2)
            assert not lock.acquire(False)
            log.info.assert_called_once()
            clock.return_value = 999_999_999
            lock.check_hold()
            log.error.assert_not_called()
            clock.return_value += 1
            if unavailable:
                with patch("controller.lock_diagnostics.sys._current_frames", side_effect=RuntimeError):
                    lock.check_hold()
            else:
                lock.check_hold()
            lock.check_hold()
            log.error.assert_called_once()
            message, *args = log.error.call_args.args
            report = message % tuple(args)
            assert "hold_ms=1000 limit_ms=1000" in report
            assert "private" not in report
            assert args[-1] == ("unavailable" if unavailable else "controller.lock_fixture:blocked:4")
            assert worker.is_alive()
        finally:
            finish.set()
            worker.join(3)
    log.error.assert_called_once()
    assert not worker.is_alive()
    with lock:
        assert not lock.overdue_for_caller()
