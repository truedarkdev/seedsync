"""Executor evidence has no authority over the submitted transfer."""

from unittest.mock import Mock

import pytest

from common.breadcrumb_trace import BreadcrumbTraceCollector
from controller import executor_trace


@pytest.mark.parametrize("level", ["off", "info", "debug", "warning"])
def test_executor_requires_explicit_policy_and_preserves_warning(level):
    trace = BreadcrumbTraceCollector(lambda: True, max_entries=8, policy={
        "default": "off", "rules": {"transfer.lftp.executor": level},
    })
    assert executor_trace.executor_enabled(trace) == (level != "off")
    assert executor_trace.executor_enabled(trace, "warning") == (level != "off")
    assert executor_trace.executor_enabled(trace, "debug") == (level == "debug")
    assert not executor_trace.executor_enabled(BreadcrumbTraceCollector(lambda: True, max_entries=8))


def test_unavailable_detailed_stream_preserves_queue_events(monkeypatch):
    trace = Mock()
    trace.is_explicitly_configured.return_value = True
    monkeypatch.setattr(executor_trace.secrets, "token_hex", Mock(side_effect=RuntimeError))
    recovery = Mock()
    events = executor_trace.queue_events(None, None, recovery)
    binding = executor_trace.bind(trace, "queue", None, events)
    assert binding.observe is None and binding.correlation is None
    binding.cancelled()
    recovery.assert_called_once_with("executor_error", {"classification": "command_error"})


def test_executor_rejects_nonopaque_ids_and_bounds_unknown_labels():
    trace = Mock()
    trace.is_explicitly_configured.return_value = True
    key = "lftp-executor:" + "a" * 16
    for bad in (None, "path", key + "0", key + "\n"):
        executor_trace.observe(trace, bad, "queue", "worker_enter", "running")
    trace.record.assert_not_called()
    executor_trace.observe(trace, key, "path", "worker_exception", "path", exception_family="path")
    assert trace.record.call_args.args[2] == {
        "schema": "lftp.executor.v1", "phase": "worker_exception",
        "action": "unknown", "outcome": "unknown", "exception_family": "unknown",
    }
