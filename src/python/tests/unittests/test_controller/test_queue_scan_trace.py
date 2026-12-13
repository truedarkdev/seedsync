from unittest.mock import Mock

from controller.command import Command
from controller.queue_retry import DeferredQueueIntent, DeferredQueueWaiter
from controller.queue_scan_trace import record_authority, record_rejection, wait_fields


def test_pending_waiter_ownership_is_independent_of_trace_throttle(monkeypatch):
    first, later = (Command(Command.Action.QUEUE, "folder") for _ in range(2))
    first.callbacks.append(object())
    later.callbacks.append(object())
    intent = DeferredQueueIntent(first, "folder", None)
    ticks = iter([1.0, 10.99, 11.0, float("nan"), 0.0])
    monkeypatch.setattr("controller.queue_retry.time.monotonic", lambda: next(ticks))
    assert intent.join_waiter(first) is DeferredQueueWaiter.OWNER
    assert intent.due_for_wait_trace()
    assert intent.join_waiter(later) is DeferredQueueWaiter.ATTACH
    assert not intent.due_for_wait_trace()
    intent.failure_notified = True
    assert intent.due_for_wait_trace()
    assert not intent.due_for_wait_trace()
    assert intent.due_for_wait_trace()
    assert intent.join_waiter(later) is DeferredQueueWaiter.ALREADY_REJECTED
    assert first.callbacks[1:] == later.callbacks


def test_scan_observations_bound_unknown_reasons_and_non_integer_counts():
    intent = DeferredQueueIntent(Command(Command.Action.QUEUE, "folder"), "folder", None)
    intent.rescan_failure_reason = "initial_local_scan_recoverable_unknown"
    intent.scoped_rescan_attempts = True
    facts = wait_fields(intent, {"reason": "unrecognized"}, None)["deferred_intent"]
    assert facts["reason"] == "unknown" and facts["retry_count"] is None
    assert facts["failure"] == "initial_local_scan_unknown"
    logger = Mock()
    record_rejection(logger, intent, "unrecognized", {"result": "unrecognized", "root_generation": True})
    template, *values = logger.warning.call_args.args
    message = template % tuple(values)
    assert "unrecognized" not in message and "folder" not in message
    assert "root_generation=unknown" in message


def test_authority_reporting_survives_failed_recorder_and_debug_sink():
    trace, logger = Mock(), Mock()
    trace.record.side_effect = logger.debug.side_effect = RuntimeError()
    assert not record_authority(trace, logger, "folder", event="readiness", side="both",
                                outcome="ready", fresh=None, covered=None, scan_facts=None)
    trace.record.assert_called_once()
    logger.debug.assert_called_once()
