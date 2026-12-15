from queue import Queue
from unittest.mock import Mock

import pytest

from controller import queue_retry
from controller.command import Command
from controller.queue_retry import (
    DeferredQueueIntent, DeferredQueueOwner, DeferredQueueRetirement, DeferredQueueRetries, DeferredQueueWaiter,
    InitialScanDeadline, InitialScanHandoff, InitialScanWait,
    is_recoverable_initial_local_failure,
)
from controller.stop_settlement import StopSettlement
from controller.scan.queue_rescan import (
    RescanRefusal, ScopedRescanDecision, classify_rescan_ack, decide_scoped_rescan, read_rescan_baselines, scoped_rescan_ack,
)


def _intent(**state):
    return DeferredQueueIntent(Command(Command.Action.QUEUE, "selected"), "selected", None, **state)


def test_scheduler_uses_earliest_live_initial_scan_or_joined_waiter():
    later = _intent(phase="initial_rescan", initial_scan_deadline=InitialScanDeadline(at=30))
    earlier = DeferredQueueIntent(Command(Command.Action.QUEUE, "peer"), "peer", None, phase="initial_rescan")
    earlier.initial_scan_deadline.at = 20
    owner = DeferredQueueOwner((later, earlier))
    assert owner.initial_scan_delay(10, 90) == 10
    later.joined_waiter_deadline = 14
    assert owner.initial_scan_delay(10, 90) == 4
    assert owner.initial_scan_delay(15, 90) == 0
    later.phase = "collision"
    assert owner.initial_scan_delay(15, 90) == 5
    earlier.phase = "rescan"
    assert owner.initial_scan_delay(15, 90) is None


def test_callers_attached_before_scan_join_keep_their_own_deadlines():
    original = Command(Command.Action.QUEUE, "folder")
    original.queue_deadline_monotonic = 10.0
    old_callback = Mock()
    original.add_callback(old_callback)
    intent = DeferredQueueIntent(original, "folder", "pair")
    fresh = Command(Command.Action.QUEUE, "folder")
    fresh.queue_deadline_monotonic = 20.0
    fresh_callbacks = [Mock(), Mock()]
    for callback in fresh_callbacks:
        fresh.add_callback(callback)
    assert intent.join_waiter(fresh) is DeferredQueueWaiter.ATTACH
    assert original.queue_deadline_monotonic == 10.0

    intent.track_joined_waiters()
    assert original.queue_deadline_monotonic == 20.0
    live, expired = intent.expire_joined_waiters(10.0)
    assert live and expired.callbacks == [old_callback]
    assert original.callbacks == fresh_callbacks
    assert intent.joined_waiter_deadline == 20.0

    # Callbackless internal callers still supply unbounded demand after retry.
    unbounded = Command(Command.Action.QUEUE, "folder")
    assert intent.join_waiter(unbounded) is DeferredQueueWaiter.ATTACH
    intent.track_joined_waiters()
    assert original.queue_deadline_monotonic is None
    live, expired = intent.expire_joined_waiters(20.0)
    assert live and expired.callbacks == fresh_callbacks
    assert original.callbacks == []
    assert intent.expire_joined_waiters(100.0) == (True, None)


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

    def captured(pair):
        return scoped_rescan_ack(receipts, "local", pair), scoped_rescan_ack(receipts, "remote", pair)

    first = captured("a")
    receipts["local"]["a"] = ("local", 5)
    equal = RescanRefusal("local_ack_equal", "local", "equal", ("local", 4))
    assert decide_scoped_rescan(baselines, first, selected_root=False) == ScopedRescanDecision(
        None, ("remote", 8), equal, equal,
    )
    assert decide_scoped_rescan(baselines, captured("a"), selected_root=False) == ScopedRescanDecision(
        ("local", 5), ("remote", 8), None, None,
    )
    fallback = decide_scoped_rescan(baselines, captured("a"), selected_root=True, remote_process=("other", 8))
    assert fallback.pair_refusal is None and fallback.refusal.reason == "remote_process_mismatch"

    receipts["local"].pop("a")
    selected = decide_scoped_rescan(baselines, captured("a"), selected_root=True, remote_process=("remote", 7))
    assert selected.refusal is None and selected.pair_refusal.reason == "local_ack_missing"
    for process in (None, ("remote", 6), ("new-remote", 70)):
        assert decide_scoped_rescan(
            baselines, captured("a"), selected_root=True, remote_process=process,
        ).refusal == RescanRefusal("remote_process_mismatch", "remote", "newer", ("remote", 8))
    assert decide_scoped_rescan(
        baselines, captured("b"), selected_root=True, remote_process=("remote", 7),
    ).refusal == RescanRefusal("remote_process_mismatch", "remote", "missing", None)
    receipts["remote"]["a"] = ("remote", True)
    assert decide_scoped_rescan(
        baselines, captured("a"), selected_root=True, remote_process=("remote", 7),
    ).refusal == RescanRefusal("remote_ack_invalid", "remote", "invalid", None)


def test_rescan_fence_retains_legacy_tokens_and_rejects_malformed_receipts():
    baselines = (("", -1), ("", 0))
    assert read_rescan_baselines(baselines) == baselines
    assert read_rescan_baselines((("local", False), ("remote", 0))) == (None, ("remote", 0))
    assert read_rescan_baselines([("local", 4), ("remote", 0)]) == (None, None)
    receipts = {"local": {None: ("", 0)}, "remote": {None: ("", 1)}}
    local = scoped_rescan_ack(receipts, "local", None)
    assert decide_scoped_rescan(baselines, (local, scoped_rescan_ack(receipts, "remote", None)), selected_root=False) == (
        ScopedRescanDecision(("", 0), ("", 1), None, None)
    )
    receipts["remote"] = [("", 1)]
    assert decide_scoped_rescan(baselines, (local, scoped_rescan_ack(receipts, "remote", None)), selected_root=False).refusal == (
        RescanRefusal("remote_ack_missing", "remote", "missing", None)
    )


def test_initial_scan_turn_preserves_preferred_and_fallback_deadline_priority(monkeypatch):
    now = 15.0
    monkeypatch.setattr(queue_retry.time, "monotonic", lambda: now)
    attempt = _intent()
    attempt.initial_scan_deadline.start(2.0, hard_at=17.1)
    fallback = InitialScanHandoff(False, pair_fallback=True)
    preferred = InitialScanHandoff(True)
    assert attempt.initial_rescan_turn(fallback, 2.0) is fallback
    attempt.joined_rescan_tokens["local"] = ("local", 6)
    assert attempt.initial_rescan_turn(fallback, 2.0) is InitialScanWait.PENDING
    attempt.joined_rescan_tokens.clear()
    now = 17.0
    assert attempt.initial_rescan_turn(preferred, 2.0) is preferred
    assert attempt.initial_rescan_turn(fallback, 2.0) is InitialScanWait.GRACE
    now = 17.1
    assert attempt.initial_rescan_turn(preferred, 2.0) is InitialScanWait.EXPIRED


def test_initial_rescan_failure_checks_current_sessions_and_joined_generation():
    recoverable = "initial_local_scan_recoverable_failed"
    attempt = _intent(
        rescan_generations=(("local", 4), ("remote", 7)),
        joined_rescan_tokens={"local": ("local", 6)},
        rescan_failure_reason=recoverable,
    )
    local, remote = ("local", 6), ("remote", 8)
    assert is_recoverable_initial_local_failure(attempt.initial_rescan_failure(local, remote))
    assert attempt.initial_rescan_failure(local, ("replacement", None)) == "initial_remote_scan_session_changed"
    assert attempt.initial_rescan_failure(("local", 5), remote) == "initial_local_scan_generation_reset"
    attempt.rescan_failure_reason = "initial_remote_scan_failed"
    assert attempt.initial_rescan_failure(("local", 5), remote) == "initial_remote_scan_failed"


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
    original, replacement = _intent(), _intent()
    owner = DeferredQueueOwner((original,))
    ingress = Queue()
    waiter = Command(Command.Action.QUEUE, original.file_id)
    assert owner.start_deadline_settlement(original, InitialScanWait.EXPIRED, 1)
    assert original.join_waiter(waiter) is DeferredQueueWaiter.ATTACH
    assert original.join_waiter(original.command) is DeferredQueueWaiter.OWNER
    assert not owner.start_deadline_settlement(replacement, InitialScanWait.EXPIRED, 1)
    assert original.queue_failure == ("stopped", 409)

    original.begin_retirement("path_pair_refresh")
    assert not original.stop_requested
    original.retain_failure_for_restore("file_missing", 404)
    original.retain_failure_for_restore("stopped", 409)
    assert original.stop_requested
    assert original.queue_failure == ("file_missing", 404)
    assert not owner.start_deadline_settlement(original, InitialScanWait.EXPIRED, 1)
    assert owner.take_replies(ingress, (original,)) == (original.command,)
    assert original.join_waiter(waiter) is DeferredQueueWaiter.ALREADY_REJECTED
    assert owner.take_replies(ingress, (original,)) == ()
    owner.retain(replacement)
    assert owner.start_deadline_settlement(replacement, InitialScanWait.EXPIRED, 1)

    replacement.begin_retirement("stop_state_unknown")
    assert replacement.stop_requested
    assert replacement.queue_failure == ("stopped", 409)


def test_initial_handoff_retains_only_the_required_scan_state(monkeypatch):
    monkeypatch.setattr(queue_retry.time, "monotonic", lambda: 10.0)
    baselines = (("local", 2), ("remote", 4))
    joined = _intent(rescan_generations=baselines, joined_rescan_tokens={"local": ("local", 3)})
    joined.accept_scan_request("initial_rescan", 120.0)
    retries = DeferredQueueRetries(DeferredQueueOwner((joined,)), Queue())
    assert retries.ready(joined, joined.phase, InitialScanHandoff(True))
    assert retries.handoff(joined.command).intent is joined
    assert joined.rescan_requested and joined.rescan_generations == baselines
    assert not joined.retry_failed_joined_scan("initial_remote_scan_failed", 120.0)
    assert joined.retry_failed_joined_scan("initial_local_scan_failed", 120.0)
    assert not joined.rescan_requested and joined.initial_scan_deadline.at == 130.0
    joined.abort_scan_request()
    assert joined.phase == "collision" and joined.rescan_generations is None
    assert not joined.joined_rescan_tokens and joined.initial_scan_deadline.at is None

    for fallback in (False, True):
        scoped = _intent(rescan_generations=baselines)
        scoped.accept_scan_request("initial_rescan", 120.0)
        assert scoped.scoped_rescan_attempts == 0
        retries = DeferredQueueRetries(DeferredQueueOwner((scoped,)), Queue())
        assert retries.ready(scoped, scoped.phase, InitialScanHandoff(False, pair_fallback=fallback))
        assert retries.handoff(scoped.command) is None
        assert scoped.phase == "collision" and scoped.rescan_generations is None
        assert not scoped.rescan_requested
        assert scoped.initial_scan_deadline.at == (130.0 if fallback else None)
        scoped.accept_scan_request("rescan", 0.0)
        assert scoped.phase == "rescan" and scoped.scoped_rescan_attempts == 1


def test_deferred_owner_keeps_stopped_custody_and_rejects_stale_retirement():
    command = Command(Command.Action.QUEUE, "selected")
    intent = DeferredQueueIntent(command, command.filename, None)
    owner = DeferredQueueOwner((intent,))
    restore = Mock(return_value=DeferredQueueRetirement.RESTORING)
    assert owner.retire(intent, "stopped", 409, restore) is DeferredQueueRetirement.RESTORING
    restore.assert_called_once_with(intent)
    assert owner[intent.file_id] is intent and intent.stop_requested
    assert not owner.start_deadline_settlement(intent, InitialScanWait.EXPIRED, 1)

    replacement = DeferredQueueIntent(Command(Command.Action.QUEUE, intent.file_id), intent.file_id, None)
    assert not owner.claim(replacement)

    def finished(selected):
        assert selected is intent
        owner.retain(replacement)
        return DeferredQueueRetirement.RETIRED

    assert owner.retire(intent, "stopped", 409, finished) is DeferredQueueRetirement.BLOCKED
    assert not owner.discard(intent)
    assert owner[intent.file_id] is replacement and not replacement.stop_requested


def test_deferred_owner_expires_only_elapsed_ingress_and_reserves_replies_once():
    selected, peer = '["one","selected"]', '["two","selected"]'
    command = Command(Command.Action.QUEUE, selected)
    intent = DeferredQueueIntent(command, selected, "one")
    owner = DeferredQueueOwner((intent,))
    fresh = Command(Command.Action.QUEUE, selected)
    expired = Command(Command.Action.QUEUE, selected)
    expired.queue_deadline_monotonic = 10
    stale_peer = Command(Command.Action.QUEUE, peer)
    stale_peer.queue_deadline_monotonic = 10
    stop = Command(Command.Action.STOP, selected)
    ingress = Queue()
    for item in (command, expired, stop, stale_peer, expired, fresh):
        ingress.put(item)

    retries = DeferredQueueRetries(owner, ingress)
    assert retries.stop_queued(intent)
    assert not retries.ready(intent, "collision", None)  # Its original occurrence is already enqueued.
    assert owner.start_deadline_settlement(intent, InitialScanWait.EXPIRED, 1)
    waiters = owner.detach_expired(ingress, intent, 10)
    assert waiters == (expired,)
    assert owner.take_replies(ingress, (intent,), waiters=waiters) == (command, expired)
    assert owner.take_replies(ingress, (intent,)) == ()
    assert not owner.start_deadline_settlement(intent, InitialScanWait.EXPIRED, 1)
    assert tuple(ingress.queue) == (stop, stale_peer, fresh)


def test_retry_turn_keeps_multiple_joined_carriers_and_restoration_independent():
    selected, peer = '["one","selected"]', '["two","selected"]'
    first, second = (DeferredQueueIntent(Command(Command.Action.QUEUE, key), key, pair, phase="initial_rescan",
                                         joined_rescan_tokens={"local": ("local", 2)})
                     for key, pair in ((selected, "one"), (peer, "two")))
    owner = DeferredQueueOwner((first, second))
    ingress = Queue()
    ingress.put(first.command)
    turn = DeferredQueueRetries(owner, ingress)
    assert turn.ready(first, first.phase, InitialScanHandoff(True))
    assert turn.ready(second, second.phase, InitialScanHandoff(False))
    assert tuple(ingress.queue) == (first.command, second.command)
    assert turn.handoff(first.command).intent is first
    assert turn.handoff(second.command).intent is second
    assert DeferredQueueRetries(owner, ingress).handoff(first.command) is None

    replacement = DeferredQueueIntent(Command(Command.Action.QUEUE, selected), selected, "one")
    owner.retain(replacement)
    assert not owner.can_resume(first)
    turn.reject(first.command, None, 409, lambda *_: pytest.fail("stopped attempt retired twice"))
    assert first.failure_notified and owner[selected] is replacement and not replacement.failure_notified
    assert owner.can_resume(second)

    blocked = Mock(return_value=DeferredQueueRetirement.RESTORING)
    assert owner.retire(second, "stop_state_unknown", 409, blocked) is DeferredQueueRetirement.RESTORING
    turn.reject(second.command, peer, 409, lambda *_: pytest.fail("retired owner accepted"))
    assert second.failure_notified and owner[peer] is second
    assert not owner.can_resume(second)
    assert owner.take_replies(ingress, (second,)) == ()


def test_joined_reservation_transfers_only_the_current_unstopped_attempt():
    original, replacement = _intent(), _intent()
    owner = DeferredQueueOwner((original,))
    reserve = Mock(return_value=True)
    owner.retain(replacement)
    assert not owner.reserve_joined(original, reserve)
    assert owner[original.file_id] is replacement
    replacement.stop_requested = True
    assert not owner.reserve_joined(replacement, reserve)
    reserve.assert_not_called()
    replacement.stop_requested = False
    assert owner.reserve_joined(replacement, reserve)
    reserve.assert_called_once_with()
    assert replacement.file_id not in owner


def test_direct_failure_retires_only_the_exact_stage_wait_with_original_status():
    staged = _intent()
    staged.staging_scan_wait = Mock()
    owner = DeferredQueueOwner((staged,))
    turn = DeferredQueueRetries(owner, Queue())
    retire = Mock()
    turn.reject(Command(Command.Action.QUEUE, staged.file_id), staged.file_id, 409, retire)
    retire.assert_not_called()
    assert not staged.failure_notified
    turn.reject(staged.command, None, 404, retire)
    retire.assert_called_once_with(staged, "staging_wait_rejected", 404)
    assert staged.failure_notified and owner[staged.file_id] is staged


def test_deferred_owner_batches_refresh_until_stop_reply_order_matters():
    first = DeferredQueueIntent(Command(Command.Action.QUEUE, "first"), "first", None)
    second = DeferredQueueIntent(Command(Command.Action.QUEUE, "second"), "second", None)
    owner = DeferredQueueOwner((first, second))
    assert tuple(owner.refresh_groups()) == ((first, second),)
    second.stop_settlement = StopSettlement([Mock()])
    assert tuple(owner.refresh_groups()) == ((first,), (second,))
