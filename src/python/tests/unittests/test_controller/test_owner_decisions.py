"""Controller decisions are resolved by the owner at a stable boundary."""

from concurrent.futures import ThreadPoolExecutor
from threading import Event, current_thread
from unittest.mock import Mock

import pytest

from controller.owner_decisions import OwnerDecisions


def test_foreign_request_uses_latest_value_and_the_controller_thread():
    wake = Event()
    owner = OwnerDecisions(wake.set)
    owner.start()
    value = 2
    with ThreadPoolExecutor() as pool:
        answer = pool.submit(owner.decide, lambda: (value, current_thread()), None)
        assert wake.wait(1) and not answer.done()
        value = 3
        owner.serve()
        assert answer.result(timeout=1) == (3, current_thread())
        assert owner.decide(lambda: 4, 0) == 4


@pytest.mark.parametrize("reason", ["expired", "closed", "wake_failure"])
def test_unserved_request_never_executes_late(reason):
    wake, action = Event(), Mock()

    def notify():
        wake.set()
        if reason == "wake_failure":
            raise ValueError("unavailable")

    owner = OwnerDecisions(notify)
    owner.start()
    with ThreadPoolExecutor() as pool:
        answer = pool.submit(owner.decide, action, "refused", 0.05 if reason == "expired" else 10)
        assert wake.wait(1)
        if reason == "closed":
            owner.close()
            assert owner.decide(action, "closed") == "closed"
        assert answer.result(timeout=1) == "refused"
    owner.serve()
    action.assert_not_called()


def test_a_failed_decision_does_not_consume_the_next_answer():
    wake = Event()
    owner = OwnerDecisions(wake.set)
    owner.start()
    failure = TimeoutError("decision failed")
    with ThreadPoolExecutor() as pool:
        bad = pool.submit(owner.decide, Mock(side_effect=failure), None)
        assert wake.wait(1)
        wake.clear()
        good = pool.submit(owner.decide, lambda: "ok", None)
        assert wake.wait(1)
        owner.serve()
        assert bad.exception(timeout=1) is failure
        assert good.result(timeout=1) == "ok"


def test_scheduled_owner_follows_the_turn_and_never_admits_two_writers():
    wake, entered, release = Event(), Event(), Event()
    owner = OwnerDecisions(wake.set)
    owner.start(scheduled=True)

    def serve():
        with owner.turn():
            entered.set()
            assert release.wait(5)
            owner.serve()
            return owner.decide(current_thread, None)

    with ThreadPoolExecutor(max_workers=2) as pool:
        driver = pool.submit(serve)
        try:
            assert entered.wait(1)
            assert owner.admission.acquire(blocking=False)
            owner.admission.release()
            with pytest.raises(RuntimeError, match="Concurrent controller"):
                with owner.turn():
                    pytest.fail("overlapping controller turn")
            result = pool.submit(owner.decide, current_thread, None)
            assert wake.wait(1) and not result.done()
            with pytest.raises(RuntimeError, match="Only the controller"):
                owner.serve()
        finally:
            release.set()
        driver_thread = driver.result(timeout=1)
        assert driver_thread is not current_thread()
        assert result.result(timeout=1) is driver_thread

    # A failure cannot leave the previous writer bound between updates.
    with pytest.raises(ValueError):
        with owner.turn():
            raise ValueError()
    with owner.turn():
        assert owner.decide(current_thread, None) is current_thread()
    owner.close()


def test_render_checkpoint_only_runs_leading_send_checks_on_the_writer():
    wake = Event()
    owner = OwnerDecisions(wake.set)
    owner.start()
    seen = []

    def enqueue(pool, name, pre_send):
        wake.clear()
        result = pool.submit(owner.decide, lambda: seen.append((name, current_thread())), False,
                             pre_send=pre_send)
        assert wake.wait(1)
        return result

    with ThreadPoolExecutor(4) as pool:
        first = enqueue(pool, "first", True)
        change = enqueue(pool, "change", False)
        second = enqueue(pool, "second", True)
        pool.submit(owner.serve_pre_send).result(timeout=1)
        assert not seen
        owner.serve_pre_send()
        assert seen == [("first", current_thread())]
        assert first.result(timeout=1) is None and not change.done() and not second.done()
        owner.serve()
        assert seen == [(name, current_thread()) for name in ("first", "change", "second")]
        assert change.result(timeout=1) is None and second.result(timeout=1) is None
    owner.close()


def test_expired_send_cannot_run_from_a_late_render_checkpoint():
    check = Mock()
    owner = OwnerDecisions(lambda: None)
    owner.start()
    with ThreadPoolExecutor(1) as pool:
        assert not pool.submit(owner.decide, check, False, 0.02, pre_send=True).result(timeout=1)
    owner.serve_pre_send()
    owner.serve()
    check.assert_not_called()
    owner.close()


def test_close_during_reserved_yield_cannot_strand_worker_or_admit_late():
    wake = Event()
    owner = OwnerDecisions(wake.set)
    owner.start(scheduled=True)
    check = Mock()

    def pending():
        # Close drained an empty queue while the writer held this check.
        owner.close()
        return True

    with ThreadPoolExecutor(1) as pool, owner.turn():
        answer = pool.submit(owner.decide_reserved, check, pending=pending)
        assert wake.wait(1)
        owner.serve()
        assert answer.result(timeout=1) is False
    check.assert_not_called()
    assert not owner._pending
