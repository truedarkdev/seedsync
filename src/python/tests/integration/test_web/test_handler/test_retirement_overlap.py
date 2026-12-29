"""Verify the sampled admin counter at the actual scanner admission boundary."""

import sys

import pytest

from common.performance_diagnostics import PerformanceDiagnosticsCollector
from tests.integration.test_web.test_web_app import BaseTestWebApp
from tests.unittests.test_controller.test_scan.test_retirement_overlap import exercise_overlap


@pytest.mark.skipif(sys.platform != "linux", reason="requires native regular publication")
@pytest.mark.parametrize("event", ["link", "superseded", "disabled", "receipt_failure"])
def test_claim_retry_sample(tmp_path, monkeypatch, caplog, event):
    web = BaseTestWebApp()
    web.setUp()
    try:
        web.controller.runtime_counters.snapshot.return_value = {}
        diagnostics = PerformanceDiagnosticsCollector(lambda: event != "disabled")
        web.context.performance_diagnostics = diagnostics
        endpoint = "/server/admin/performance-diagnostics/v1?limit=4"
        counter = "local_retired_claim_scan_retries"
        assert web.test_app.get(endpoint).json["counters"][counter] == 0
        exercise_overlap(tmp_path, event, monkeypatch, caplog, diagnostics)
        response = web.test_app.get(endpoint)
        assert response.json["schema"] == "seedsync.performance-diagnostics.v1"
        assert response.json["enabled"] is (event != "disabled")
        assert response.json["counters"][counter] == int(event == "link")
        assert b".seedsync-retire-" not in response.body and str(tmp_path).encode() not in response.body
        diagnostics.reset()
        assert web.test_app.get(endpoint).json["counters"][counter] == 0
    finally:
        web.tearDown()
        web.doCleanups()
