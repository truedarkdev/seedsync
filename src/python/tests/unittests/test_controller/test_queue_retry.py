from controller import queue_retry
from controller.queue_retry import (
    DeferredQueueState, DeferredQueueWaiter, InitialScanDeadline, InitialScanHandoff, InitialScanWait, RescanRefusal,
    classify_rescan_ack, fresh_rescan_acknowledgements, read_rescan_baselines,
)


def test_rescan_ack_preserves_ordinary_pair_order_and_legacy_token_shapes():
    assert classify_rescan_ack(("", 0), ("", -1)) == ("newer", ("", 0))
    assert classify_rescan_ack(("run", 2), ("run", 2)) == ("equal", ("run", 2))
    assert classify_rescan_ack(("run", 2), ("run", 3)) == ("older", ("run", 2))
    assert classify_rescan_ack(("other", 8), ("run", 2)) == ("run_mismatch", ("other", 8))
    assert classify_rescan_ack(("run", True), ("run", 0)) == ("invalid", None)
    assert classify_rescan_ack(None, ("run", 2)) == ("missing", None)


def test_rescan_fence_requires_exact_pair_receipts_and_current_remote_for_selected_root():
    baselines = (("local", 4), ("remote", 7))
    receipts = {"local": {"a": ("local", 4), "b": ("local", 9)}, "remote": {"a": ("remote", 8)}}

    assert fresh_rescan_acknowledgements(baselines, receipts, "a", selected_root=False) == (
        RescanRefusal("local_ack_equal", "local", "equal", ("local", 4))
    )
    receipts["local"]["a"] = ("local", 5)
    assert fresh_rescan_acknowledgements(baselines, receipts, "a", selected_root=False) == {
        "local": ("local", 5), "remote": ("remote", 8),
    }

    receipts["local"].pop("a")
    assert fresh_rescan_acknowledgements(
        baselines, receipts, "a", selected_root=True, remote_process=("remote", 7),
    ) == {"remote": ("remote", 8)}
    for process in (None, ("remote", 6), ("new-remote", 70)):
        assert fresh_rescan_acknowledgements(
            baselines, receipts, "a", selected_root=True, remote_process=process,
        ) == RescanRefusal("remote_process_mismatch", "remote", "newer", ("remote", 8))
    assert fresh_rescan_acknowledgements(
        baselines, receipts, "b", selected_root=True, remote_process=("remote", 7),
    ) == RescanRefusal("remote_process_mismatch", "remote", "missing", None)
    receipts["remote"]["a"] = ("remote", True)
    assert fresh_rescan_acknowledgements(
        baselines, receipts, "a", selected_root=True, remote_process=("remote", 7),
    ) == RescanRefusal("remote_ack_invalid", "remote", "invalid", None)


def test_rescan_fence_retains_legacy_tokens_and_rejects_malformed_receipts():
    baselines = (("", -1), ("", 0))
    assert read_rescan_baselines(baselines) == baselines
    assert read_rescan_baselines((("local", False), ("remote", 0))) == (None, ("remote", 0))
    assert read_rescan_baselines([("local", 4), ("remote", 0)]) == (None, None)
    receipts = {"local": {None: ("", 0)}, "remote": {None: ("", 1)}}
    assert fresh_rescan_acknowledgements(baselines, receipts, None, selected_root=False) == {
        "local": ("", 0), "remote": ("", 1),
    }
    receipts["remote"] = [("", 1)]
    assert fresh_rescan_acknowledgements(baselines, receipts, None, selected_root=False) == (
        RescanRefusal("remote_ack_missing", "remote", "missing", None)
    )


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


def test_current_scan_proof_wins_over_soft_deadline_but_cannot_extend_http_cutoff(monkeypatch):
    now = 10.0
    monkeypatch.setattr(queue_retry.time, "monotonic", lambda: now)
    ordinary = InitialScanDeadline()
    guarded = InitialScanDeadline()
    ordinary.start(2.0)
    guarded.start(2.0, hard_at=12.1)

    now = 12.0
    assert ordinary.wait(2.0, ready=True) is InitialScanWait.READY
    assert guarded.wait(2.0, ready=True) is InitialScanWait.READY
    assert guarded.wait(2.0) is InitialScanWait.GRACE
    guarded.grant_grace(0.25)
    assert guarded.at == 12.1

    now = 12.1
    guarded.start(10.0, hard_at=20.0)
    assert guarded.wake_delay(now, 10.0, True) == 0.0
    assert guarded.wait(10.0, ready=True) is InitialScanWait.EXPIRED
    guarded.clear()
    guarded.start(2.0)
    assert guarded.at == 14.1
    assert guarded.wait(2.0, ready=True) is InitialScanWait.READY


def test_deferred_terminal_state_keeps_first_failure_and_reserves_one_delivery():
    original, replacement = DeferredQueueState(), DeferredQueueState()
    assert original.can_settle_initial_deadline(original)
    assert original.waiter_decision(owns_intent=False) is DeferredQueueWaiter.ATTACH
    assert original.waiter_decision(owns_intent=True) is DeferredQueueWaiter.OWNER
    assert not original.can_settle_initial_deadline(replacement)
    assert original.queue_failure == ("stopped", 409)

    original.begin_retirement("path_pair_refresh")
    assert not original.stop_requested
    original.retain_failure_for_restore("file_missing", 404)
    original.retain_failure_for_restore("stopped", 409)
    assert original.stop_requested
    assert original.queue_failure == ("file_missing", 404)
    assert not original.can_settle_initial_deadline(original)
    assert original.reserve_failure_delivery()
    assert original.waiter_decision(owns_intent=False) is DeferredQueueWaiter.ALREADY_REJECTED
    assert not original.reserve_failure_delivery()
    assert replacement.can_settle_initial_deadline(replacement)

    replacement.begin_retirement("stop_state_unknown")
    assert replacement.stop_requested
    assert replacement.queue_failure == ("stopped", 409)


def test_initial_handoff_retains_only_the_required_scan_state(monkeypatch):
    monkeypatch.setattr(queue_retry.time, "monotonic", lambda: 10.0)
    baselines = (("local", 2), ("remote", 4))
    joined = DeferredQueueState(rescan_generations=baselines, joined_rescan_tokens={"local": ("local", 3)})
    joined.accept_scan_request("initial_rescan", 120.0)
    assert joined.accept_initial_handoff(InitialScanHandoff(True))
    assert joined.rescan_requested and joined.rescan_generations == baselines
    assert not joined.retry_failed_joined_scan("initial_remote_scan_failed", 120.0)
    assert joined.retry_failed_joined_scan("initial_local_scan_failed", 120.0)
    assert not joined.rescan_requested and joined.initial_scan_deadline.at == 130.0
    joined.abort_scan_request()
    assert joined.phase == "collision" and joined.rescan_generations is None
    assert not joined.joined_rescan_tokens and joined.initial_scan_deadline.at is None

    for fallback in (False, True):
        scoped = DeferredQueueState(rescan_generations=baselines)
        scoped.accept_scan_request("initial_rescan", 120.0)
        assert scoped.scoped_rescan_attempts == 0
        assert not scoped.accept_initial_handoff(InitialScanHandoff(False, pair_fallback=fallback))
        assert scoped.phase == "collision" and scoped.rescan_generations is None
        assert not scoped.rescan_requested
        assert scoped.initial_scan_deadline.at == (130.0 if fallback else None)
        scoped.accept_scan_request("rescan", 0.0)
        assert scoped.phase == "rescan" and scoped.scoped_rescan_attempts == 1
