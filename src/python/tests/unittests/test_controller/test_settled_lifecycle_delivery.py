"""Lifecycle observations consume the render buffer, not the next native poll."""

from time import monotonic, sleep, time_ns
from unittest.mock import patch

import pytest

from common.breadcrumb_trace import BreadcrumbTraceCollector
from controller import ModelBuilder
from controller.render_diagnostics import render_observations
from model import ModelFile
from system import SystemFile


@pytest.mark.parametrize("observer", ["on", "off", "failure"])
def test_persist_observations_leave_the_render_with_original_metadata(observer):
    collector = BreadcrumbTraceCollector(lambda: observer != "off", max_entries=64)
    emitter = collector.create_emitter()
    builder = ModelBuilder(publish_rendered_roots=False)
    builder.set_stop_resume_trace_breadcrumb(emitter)
    local = SystemFile("item", 16)
    local.path_pair_id = "one"
    key = ModelFile.build_file_id("item", "one")
    builder.set_downloaded_files({key})
    builder.set_local_files([local])
    admitted = []
    record = emitter.record_observation
    captured = time_ns()

    def observe(when, component, message, details, metadata):
        if message in ("persist_authority_before", "persist_authority_after"):
            admitted.append((when, message))
            if observer == "failure":
                raise OSError("receiver unavailable")
        return record(when, component, message, details, metadata)

    try:
        with patch.object(emitter, "record_observation", side_effect=observe):
            with render_observations(), patch("controller.render_diagnostics.time_ns", return_value=captured):
                row = builder.build_model().get_file(key)
                assert row.local_size == 16 and row.state == ModelFile.State.DOWNLOADED
                assert not admitted
            assert admitted == ([] if observer == "off" else [
                (captured, "persist_authority_before"), (captured, "persist_authority_after"),
            ])
        assert row.local_present and not row.remote_present and not row.explicitly_stopped
        deadline = monotonic() + 2
        while True:
            events = [entry for entry in collector.snapshot()["entries"]
                      if entry["message"] in ("persist_authority_before", "persist_authority_after")]
            if observer != "on" or len(events) >= 2 or monotonic() >= deadline:
                break
            sleep(0.01)
        assert len(events) == (2 if observer == "on" else 0)
        assert all(event["created_ms"] == captured // 1_000_000 for event in events)
    finally:
        collector.close(timeout=2)
