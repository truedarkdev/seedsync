from unittest.mock import Mock, patch

from controller.completion_trace import CompletionTrace


def test_disabled_and_unavailable_collectors_skip_all_identity_work():
    sink = Mock()
    sink.is_effectively_enabled.return_value = False
    read = Mock(side_effect=[sink, RuntimeError("unavailable"), sink])
    trace = CompletionTrace(read)
    with patch("controller.completion_trace.opaque_trace_correlation") as correlation:
        trace.record("x", "completion_gate_decision", {})
        trace.record("x", "completion_gate_decision", {})
        assert not trace.enabled()
    correlation.assert_not_called()
    sink.record.assert_not_called()
    assert trace.retained_count == 0


def test_failed_record_does_not_consume_the_next_healthy_transition():
    sink = Mock()
    sink.is_effectively_enabled.return_value = True
    sink.record.side_effect = [RuntimeError("busy"), None]
    trace = CompletionTrace(lambda: sink)
    details = {"decision": "wait"}
    for index in range(3):
        trace.record("x", "pending_completion_move_decision", details, f"lftp-poll:{index:016x}")
        assert trace.retained_count == min(index, 1)
    assert sink.record.call_count == 2
    assert sink.record.call_args.kwargs["flow_id"] == "lftp-poll:0000000000000001"
    assert details == {"decision": "wait"}


def test_diagnostics_do_not_share_deduplication_across_instances():
    sink = Mock()
    sink.is_effectively_enabled.return_value = True
    for _ in range(2):
        trace = CompletionTrace(lambda: sink)
        for site in ("first", "second", "first"):
            trace.record("x", "staging_collision_admission", {"site": site})
        assert trace.retained_count == 2
    assert sink.record.call_count == 4
