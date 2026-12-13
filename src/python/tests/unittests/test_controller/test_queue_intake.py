from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from controller.command import Command
from controller.queue_retry import DeferredQueueIntent
from controller.scan.queue_intake import admit_scan


def waiting(count):
    return {str(i): DeferredQueueIntent(
        Command(Command.Action.QUEUE, str(i)), str(i), str(i), phase="initial_rescan",
        rescan_generations=(("local", 4), ("remote", 7)),
    ) for i in range(count)}


@pytest.mark.parametrize("observer", ["off", "record", "throw"])
def test_failed_scope_reaches_waiters_beyond_the_diagnostic_sample(observer):
    intents = waiting(20)
    failed = SimpleNamespace(session_token="local", generation=5, scanned_path_pair_ids=set(intents),
                             is_scan_final=True, failed=True)
    handoff = Mock(side_effect=RuntimeError if observer == "throw" else None) if observer != "off" else None
    tokens = {"other": ("local", 2)}
    admit_scan("local", failed, tokens, intents, handoff=handoff, readiness=handoff)
    assert tokens == {"other": ("local", 2)}
    assert all(intent.rescan_failure_reason == "initial_local_scan_failed" for intent in intents.values())
    if handoff:
        assert handoff.call_count == 36


def test_partial_receipt_admits_only_exact_completed_token_and_fails_missing_peer():
    intents = waiting(3)
    result = SimpleNamespace(session_token="remote", generation=10, scanned_path_pair_ids=set(intents),
                             completed_path_pair_ids={"0", "1"}, is_scan_final=False,
                             _scan_authority_tokens_by_pair={"0": ("remote", 9)})
    tokens = {"2": ("remote", 7)}
    admit_scan("remote", result, tokens, intents)
    assert tokens == {"0": ("remote", 9), "2": ("remote", 7)}
    assert intents["0"].rescan_failure_reason is None
    assert intents["1"].rescan_failure_reason == "initial_remote_scan_token_missing"
    assert intents["2"].rescan_failure_reason is None


def test_success_does_not_inspect_any_waiter_when_tracing_is_off():
    class Unvisited(dict):
        def values(self):
            raise AssertionError("an ordinary receipt must not visit waiters")

    result = SimpleNamespace(session_token="local", generation=5, scanned_path_pair_ids={"0"}, is_scan_final=True)
    tokens = {}
    admit_scan("local", result, tokens, Unvisited(waiting(1)))
    assert tokens == {"0": ("local", 5)}


def test_broken_observer_truth_value_cannot_hide_a_missing_receipt():
    class Observer:
        def __bool__(self):
            raise RuntimeError("trace unavailable")

        def __call__(self, *args, **kwargs):
            raise RuntimeError("trace unavailable")

    intents = waiting(1)
    result = SimpleNamespace(session_token="remote", generation=9, completed_path_pair_ids={"0"},
                             is_scan_final=False, _scan_authority_tokens_by_pair={})
    admit_scan("remote", result, {}, intents, handoff=Observer(), readiness=Observer())
    assert intents["0"].rescan_failure_reason == "initial_remote_scan_token_missing"
