from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from controller import command_trace


def test_each_command_keeps_its_own_timeline_across_handler_and_worker():
    first = SimpleNamespace(diagnostic_timing={"handler_entry_ns": 10, "handler_resolved_ns": False})
    second = SimpleNamespace(diagnostic_timing=None)
    with patch.object(command_trace, "now_ns", side_effect=[20, 30, 40, 50, 60]):
        timing = command_trace.begin_admission(first, lambda: True)
        peer = command_trace.begin_admission(second, lambda: True)
        assert timing["handler_entry_ns"] == 10
        assert timing["handler_resolved_ns"] is None
        with command_trace.recording(timing, "command_queued"):
            assert command_trace.dequeue(first, 31, 32) is timing
            snapshot = command_trace.event_details({}, timing, "command_dequeued", "flow", "QUEUE", None)
        assert snapshot["admission_timing"]["previous_record_timing"] == ("command_queued", 40, None, None)
        assert timing["previous_record_timing"] == ("command_queued", 40, 60, 20)
        assert timing["queue_get_ns"] == 50
        assert peer["previous_record_timing"] is None
        assert peer["work_lock_attempt_ns"] is None


def test_failed_recording_preserves_the_exception_and_settles_the_timing():
    timing = command_trace.begin_admission(SimpleNamespace(), lambda: True)
    with patch.object(command_trace, "now_ns", side_effect=[42, None]):
        with pytest.raises(RuntimeError, match="sink unavailable"), command_trace.recording(timing, "command_queued"):
            raise RuntimeError("sink unavailable")
    assert timing["previous_record_timing"] == ("unknown", None, None, None)


def test_ingress_rejects_unrecognized_fields_before_emitting_anything():
    trace = Mock()
    trace.is_explicitly_configured.return_value = True
    token = "a" * 32
    command_trace.record_ingress(trace, token, "callback", "private error text")
    command_trace.record_ingress(trace, token, "unexpected")
    command_trace.record_ingress(trace, "user file", "queue_put")
    trace.record.assert_not_called()
    command_trace.record_ingress(trace, token, "callback", "failure")
    trace.record.assert_called_once()
    assert trace.record.call_args.args[2]["outcome"] == "failure"
