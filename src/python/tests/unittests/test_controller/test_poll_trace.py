"""Status timing must stay optional and bound to the exact submitted poll."""

from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest

from controller.poll_trace import PollTrace


@pytest.mark.parametrize("backend,policy", [("rclone", True), ("lftp", False), ("lftp", OSError())])
def test_unavailable_poll_tracing_never_reuses_previous_correlation(backend, policy):
    trace = Mock()
    trace.is_effectively_enabled.side_effect = [policy] * 8
    owner = PollTrace("lftp-poll:0123456789abcdef")
    assert owner.begin(SimpleNamespace(breadcrumb_trace=trace), SimpleNamespace(backend_name=backend)) == (None,) * 3
    assert owner.take() is None
    trace.record_progress_lineage.assert_not_called()


def test_lineage_callback_remains_bound_when_submit_observer_retires_token():
    owner = PollTrace()
    trace = Mock()
    trace.is_effectively_enabled.side_effect = lambda category, level: category == "model.progress"
    trace.record_progress_lineage.side_effect = lambda *_: owner.take()
    token, command, observe = owner.begin(SimpleNamespace(breadcrumb_trace=trace), SimpleNamespace(backend_name="lftp"))
    assert token and command is None and owner.take() is None
    observe("status_start")
    trace.record_progress_lineage.side_effect = OSError()
    observe("status_finish")
    assert trace.record_progress_lineage.call_args_list == [
        call(token, phase, None) for phase in ("status_submit", "status_start", "status_finish")
    ]
