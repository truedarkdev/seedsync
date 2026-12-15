"""Exercise ownership and reporting with no controller or transfer model."""

from unittest.mock import Mock

import pytest

from controller.measured_lock import MeasuredLock


class Lock:
    held = False
    releases = 0

    def acquire(self):
        assert not self.held
        self.held = True
        return self

    def release(self):
        assert self.held
        self.held = False
        self.releases += 1

    def __enter__(self):
        return self.acquire()

    def __exit__(self, *error):
        self.release()


def observe(lock, *, work=False):
    events = []

    def span(name, **options):
        record = Mock()
        record.prepare.side_effect = lambda: events.append(("prepare", name, lock.held))
        record.flush.side_effect = lambda: events.append(("flush", name, lock.held))
        record.continuation.side_effect = span
        record.__enter__ = Mock()
        record.__exit__ = Mock()
        return record

    return MeasuredLock(lock, None, span, work=work), events


def test_repeated_model_yields_prepare_once_and_publish_segments_after_release():
    raw = Lock()
    guard, events = observe(raw)
    with guard as entered:
        assert entered is raw
        assert guard.run_unlocked(lambda: raw.held) is False
        with pytest.raises(OSError, match="copy"):
            guard.run_unlocked(Mock(side_effect=OSError("copy")))
        assert raw.held
        assert events == [("prepare", "model_lock_" + phase, False) for phase in ("wait", "hold", "release")]
    assert raw.releases == 3 and guard.released
    assert events[3:] == [("flush", "model_lock_" + phase, False)
                          for phase in ("wait", "hold") * 3 + ("release",)]


def test_work_lock_never_yields():
    raw = Lock()
    guard, _ = observe(raw, work=True)
    with guard:
        with pytest.raises(RuntimeError):
            guard.run_unlocked(lambda: pytest.fail("work state was exposed"))
        assert raw.held
    assert raw.releases == 1 and guard.released


@pytest.mark.parametrize("work", [False, True])
def test_failed_acquire_has_no_release(work):
    raw = Lock()
    raw.acquire = Mock(side_effect=InterruptedError)
    guard, events = observe(raw, work=work)
    with pytest.raises(InterruptedError), guard:
        pytest.fail("entered without ownership")
    assert raw.releases == 0 and not guard.released
    assert events[-1] == ("flush", ("update" if work else "model") + "_lock_wait", False)


def test_failed_reacquisition_does_not_unlock_a_successor():
    raw = Lock()
    guard, _ = observe(raw)

    def transfer():
        raw.acquire()
        raw.acquire = Mock(side_effect=InterruptedError)

    with pytest.raises(InterruptedError), guard:
        guard.run_unlocked(transfer)
    assert raw.held and raw.releases == 1 and not guard.released


def test_failed_release_does_not_start_private_work_or_retry():
    raw = Lock()
    guard, _ = observe(raw)

    def failed_report():
        Lock.release(raw)
        raw.acquire()
        raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt), guard:
        raw.release = failed_report
        guard.run_unlocked(lambda: pytest.fail("release did not return"))
    assert raw.held and raw.releases == 1 and not guard.released
