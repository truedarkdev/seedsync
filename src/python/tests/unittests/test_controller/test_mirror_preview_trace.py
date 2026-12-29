"""Exercise the actual preview choices and finalized completion envelope."""

import json
import sys
from unittest.mock import patch

import pytest

from common.breadcrumb_trace import BreadcrumbTraceCollector, is_critical_breadcrumb, opaque_trace_correlation
from model import ModelFile
from tests.unittests.test_controller.test_default_mirror_handoff import _exercise_mirror_handoff
from tests.unittests.test_controller.test_deferred_mirror_handoff import _exercise_deferred_mirror


MESSAGE = "completion_mirror_preview"


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Stage identity")
@pytest.mark.parametrize("event,decision,previous,covered", [
    ("active", "unread_active", "zero", True),
    ("both", "unread_active", "zero", True),
    ("nonzero", "unread_active", "partial", True),
    ("nonzero_local", "unread_local", "partial", True),
    ("refreshing", "unread_active", "partial", False),
    ("late", "refresh_corroborated", "partial", False),
    ("late_stale", "declined", "partial", False),
    ("local", "declined", "zero", True),
    ("remote_failed", "retained_unverified", "partial", False),
    ("direct", "accepted_local", "other", True),
])
def test_preview_source_reaches_durable_completion_trace(tmp_path, monkeypatch, event, decision, previous, covered):
    spool = tmp_path / "trace"
    trace = BreadcrumbTraceCollector(
        lambda: True, durable_enabled=True, durable_path=str(spool),
        policy={"default": "off", "rules": {"completion.gate": "info"}},
    )
    try:
        if event == "direct":
            _exercise_deferred_mirror(tmp_path, monkeypatch, "verified", trace=trace)
        else:
            _exercise_mirror_handoff(tmp_path, event, trace=trace)
        assert trace.flush_durable(2)
        corr = "completion:" + opaque_trace_correlation(ModelFile.build_file_id("folder", "one"))
        memory = [e for e in trace.query_events(category="completion.gate", corr_id=corr)["events"]
                  if e["message"] == MESSAGE]
    finally:
        trace.close()
    recorded = [json.loads(line) for line in (spool / "breadcrumbs.jsonl").read_text().splitlines()]
    events = [e for e in recorded if e.get("message") == MESSAGE]
    assert events and [(e["version"], e["details"]) for e in events] == [
        (e["version"], e["details"]) for e in memory
    ]
    assert all(e["corr_id"] == corr and e["category"] == "completion.gate" for e in events)
    chosen = [e for e in events if e["details"]["decision"] == decision]
    assert len(chosen) == 1, [e["details"] for e in events]
    observation = chosen[0]
    facts = observation["details"]
    assert facts["schema"] == "completion_mirror_preview.v1"
    assert facts["previous_local"] == previous and facts["remote_covered"] is covered
    assert facts["retired_job_correlation"] == opaque_trace_correlation("1:mirror")
    assert 0 < facts["scope_version_before"] <= facts["model_version_before"]
    assert observation["flow_id"] == facts["poll_correlation"]
    assert observation["flow_id"].startswith("lftp-poll:")
    assert "folder" not in json.dumps(observation) and str(tmp_path) not in json.dumps(observation)
    assert is_critical_breadcrumb("model_updater", MESSAGE, category="completion.gate")
    assert not is_critical_breadcrumb("model_updater", MESSAGE, category="model.progress")
    if event.startswith("late"):
        assert events[0]["details"]["decision"] == "retained_unverified"
    if event == "late_stale":
        assert [e["details"]["decision"] for e in events] == ["retained_unverified", "declined"]


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Stage identity")
@pytest.mark.parametrize("enabled", [False, True])
def test_preview_does_not_depend_on_diagnostics(tmp_path, enabled):
    trace = BreadcrumbTraceCollector(lambda: enabled, policy={"default": "info" if enabled else "off"})
    attempts = []
    record = trace.record

    def fail(source, message, *args, **kwargs):
        if message == MESSAGE:
            attempts.append(message)
            raise RuntimeError("trace write refused")
        return record(source, message, *args, **kwargs)

    try:
        with patch.object(trace, "record", fail):
            _exercise_mirror_handoff(tmp_path, "refreshing", trace=trace)
        assert attempts == ([MESSAGE] if enabled else [])
    finally:
        trace.close()
