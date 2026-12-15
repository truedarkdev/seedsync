"""Queue observers are optional and cannot own the request outcome."""

from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import Mock, patch

from controller.queue_telemetry import QueueTelemetry
from controller.runtime_diagnostics import QueueRecoveryObservation


def test_minimal_authority_event_is_delivered_or_ignored_if_sink_fails():
    sink = Mock()
    events = QueueTelemetry(lambda: sink, None, dict, Mock())
    with patch("controller.queue_scan_trace.breadcrumb_effectively_enabled", return_value=True):
        events.handoff("key", event="publication", side="both", outcome="published")
        sink.record.assert_called_once()
        sink.record.side_effect = RuntimeError("trace unavailable")
        assert not events.handoff("key", event="publication", side="both", outcome="published")
    with patch("controller.queue_scan_trace.breadcrumb_effectively_enabled", return_value=False):
        assert not events.handoff("key", event="publication")


def test_retained_dispatch_is_not_reported_as_retired():
    model = Mock()
    model.get_file.return_value = SimpleNamespace(state=SimpleNamespace(name="DEFAULT"), complete_local_coverage=False)
    pending = {"retained": object()}
    events = QueueTelemetry(lambda: None, None, lambda: pending, Mock())
    with patch.object(events, "lifecycle") as recorder:
        observer = QueueRecoveryObservation(lambda: True, lambda: pending, lambda: model, nullcontext, recorder)
        observer.after_render([("retained", 1), ("released", 2)])
        recorder.assert_called_once_with("released", 2)
        assert recorder.return_value.call_args.args[0] == "root_default"
