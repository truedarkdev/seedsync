"""Bounded observation is independent of placement authority."""

from unittest.mock import Mock, patch

from controller.child_trace import ChildTrace, ChildTraceHistory


def test_candidate_trace_is_bounded_and_late_emission_is_isolated():
    history = ChildTraceHistory()
    emitter = Mock()
    emitter.is_effectively_enabled.return_value = True
    emitter.record.side_effect = RuntimeError("unavailable")
    trace = ChildTrace(history, None, None, emitter)
    pending = tuple((f"root/{index}", "pair", None) for index in range(12))
    reason = Mock(return_value="match")
    with patch("controller.child_trace.opaque_trace_correlation", side_effect=lambda file_id: str(hash(file_id))):
        for generation in range(10):
            trace.epochs(generation, 1, generation)
            def capture():
                return trace.gates(reason, (), lambda: pending, source="fresh_healthy", fresh=True, healthy=True)
            assert capture() == 4
            assert capture() == 4
            emitter.record.assert_not_called()
            trace.flush()
            trace.flush()
            assert emitter.record.call_count == 8
            emitter.record.reset_mock()
    assert reason.call_count == 160
    for index in range(100):
        history.changed(str(index), (index,))
    assert len(history.gates) == 64


def test_unavailable_emitter_never_queries_candidate_reasons():
    emitter = Mock()
    emitter.is_effectively_enabled.side_effect = RuntimeError("unavailable")
    trace = ChildTrace(ChildTraceHistory(), None, None, emitter)
    pending, query = Mock(), Mock()
    assert trace.gates(query, (), pending, source="unknown", fresh=False, healthy=False) == 0
    trace.flush()
    pending.assert_not_called()
    query.assert_not_called()
    emitter.record.assert_not_called()
