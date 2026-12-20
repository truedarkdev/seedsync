"""A diagnostics reader must not stall unrelated controller publications."""

import copy
from concurrent.futures import ThreadPoolExecutor
from threading import Event

import pytest

from common.breadcrumb_trace import BreadcrumbTraceCollector
from controller.completion_trace import CompletionTrace


@pytest.mark.parametrize("copy_number", [1, 2])
def test_query_copies_both_views_without_blocking_completion(monkeypatch, copy_number):
    collector = BreadcrumbTraceCollector(lambda: True, max_entries=1)
    completion = CompletionTrace(lambda: collector)
    original = copy.deepcopy
    entered, release = Event(), Event()
    copies = 0

    def hold_view(value, *args, **kwargs):
        nonlocal copies
        if isinstance(value, list) and value and isinstance(value[0], dict) and value[0].get("message") == "first":
            copies += 1
            if copies == copy_number:
                entered.set()
                assert release.wait(5)
        return original(value, *args, **kwargs)

    def publish():
        collector.record("controller", "first", {"values": [1]})
        completion.record("scope", "completion_gate_decision", {"decision": "deferred"})

    try:
        collector.record("controller", "first", {"values": [1]})
        monkeypatch.setattr(copy, "deepcopy", hold_view)
        with ThreadPoolExecutor(max_workers=2) as pool:
            query = pool.submit(collector.query_events, since_version=0)
            try:
                assert entered.wait(3)
                pool.submit(publish).result(timeout=2)
            finally:
                release.set()
            before = query.result(timeout=3)
        assert before["version"] == 1
        assert before["gaps"] == [] and not before["gap"]
        assert before["events"] == before["entries"]
        assert before["events"][0]["repeat_count"] == 1
        before["events"][0]["details"]["values"].append(2)
        assert before["entries"][0]["details"]["values"] == [1]
        after = collector.query_events(since_version=0)
        assert after["version"] == 3 and after["gap"]
        assert after["events"][0]["message"] == "completion_gate_decision"
    finally:
        collector.close(timeout=2)
