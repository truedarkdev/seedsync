from controller import queue_retry
from controller.queue_retry import InitialScanDeadline, InitialScanWait, classify_rescan_ack


def test_rescan_ack_preserves_ordinary_pair_order_and_legacy_token_shapes():
    assert classify_rescan_ack(("", 0), ("", -1)) == ("newer", ("", 0))
    assert classify_rescan_ack(("run", 2), ("run", 2)) == ("equal", ("run", 2))
    assert classify_rescan_ack(("run", 2), ("run", 3)) == ("older", ("run", 2))
    assert classify_rescan_ack(("other", 8), ("run", 2)) == ("run_mismatch", ("other", 8))
    assert classify_rescan_ack(("run", True), ("run", 0)) == ("invalid", None)
    assert classify_rescan_ack(None, ("run", 2)) == ("missing", None)


def test_initial_scan_deadline_reuses_the_budget_and_allows_one_grace_turn(monkeypatch):
    now = 10.0
    monkeypatch.setattr(queue_retry.time, "monotonic", lambda: now)
    deadline = InitialScanDeadline()
    assert deadline.wake_delay(now, 120.0, False) is None
    assert deadline.wake_delay(now, 120.0, True) == 120.0

    deadline.start(120.0)
    assert deadline.at == 130.0
    now = 80.0
    assert not deadline.can_retry_joined_failure("initial_local_scan_failed", {"remote"}, 120.0)
    assert deadline.can_retry_joined_failure("initial_local_scan_failed", {"local"}, 120.0)
    deadline.start(120.0)
    assert deadline.at == 130.0 and deadline.wake_delay(now, 120.0, True) == 50.0

    now = 130.0
    assert not deadline.can_retry_joined_failure("initial_local_scan_failed", {"local"}, 120.0)
    assert deadline.wait(120.0) is InitialScanWait.GRACE
    deadline.grant_grace(0.25)
    assert deadline.at == 130.25 and deadline.wake_delay(now, 120.0, True) == 0.25
    assert deadline.wait(120.0) is InitialScanWait.PENDING
    now = 130.25
    assert deadline.wait(120.0) is InitialScanWait.EXPIRED


def test_unusable_monotonic_clock_does_not_authorize_a_joined_retry(monkeypatch):
    monkeypatch.setattr(queue_retry.time, "monotonic", lambda: float("nan"))
    deadline = InitialScanDeadline(float("inf"))
    assert deadline.wake_delay(0.0, 120.0, True) is None
    assert deadline.wait(120.0) is InitialScanWait.PENDING
    assert not deadline.can_retry_joined_failure("initial_remote_scan_failed", {"remote"}, 120.0)
