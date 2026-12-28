"""The real admin reader must distinguish a rejected census from stale authority."""

from dataclasses import replace
import json
from unittest.mock import MagicMock

import pytest
from webtest import TestApp as Client

from common.performance_diagnostics import PerformanceDiagnosticsCollector
from controller.peer_observation import PeerObservations
from lftp.job_status_parser import LftpJobStatusParser
from tests.integration.test_web.test_web_app import BaseTestWebApp
from tests.unittests.test_controller.test_scan.test_partial_coverage import _controller
from tests.unittests.test_lftp import test_lftp, test_status_census as frames
from web import WebAppBuilder


@pytest.mark.parametrize("mode", ["enabled", "disabled", "broken", "complete", "mismatch"])
def test_poll_observation(tmp_path, monkeypatch, mode):
    web = BaseTestWebApp()
    web.setUp()
    try:
        with _controller(tmp_path, tmp_path / "final") as (owner, scan):
            scan()
            enabled = mode != "disabled"
            collector = PerformanceDiagnosticsCollector(lambda: enabled)
            web.context.performance_diagnostics = owner._Controller__context.performance_diagnostics = collector
            owner.peer_observations = PeerObservations()
            app = WebAppBuilder(web.context, owner, web.auto_queue_persist, web.auth_store).build()
            client = Client(app, extra_environ={"HTTP_AUTHORIZATION": "Bearer " + web.integration_admin_secret})
            endpoint = "/server/admin/performance-diagnostics/v1"
            assert client.get(endpoint).json["enabled"] is enabled
            backend = test_lftp.TestLftp._build_status_poll_test_lftp()
            backend._Lftp__job_status_parser = LftpJobStatusParser()
            lead = frames.PGET_LEAD
            rows = frames.PGET_ROWS
            if mode == "mismatch":
                lead = lead.replace("900.1", "900.2")
            elif mode != "complete":
                rows = rows.replace("@host", "@other")
            backend._Lftp__run_command = MagicMock(return_value=frames.PREFIX + lead + rows)
            monkeypatch.setattr(owner, "_Controller__lftp", backend)
            if mode == "broken":
                monkeypatch.setattr(owner.peer_observations, "append_poll", MagicMock(side_effect=RuntimeError))
            token = "lftp-poll:" + "1" * 16
            monkeypatch.setattr(owner._poll_trace, "begin", lambda *_: (token, None, None))
            state = owner._lftp_status
            state.refresh_at()
            assert owner._get_lftp_status_snapshot() is None
            future = owner._Controller__lftp_owner.status_future
            result = future.result(3)
            assert result.healthy and len(result.statuses) == 2
            assert result.complete is (mode == "complete")
            owner.process()
            receipt = state.latest
            assert receipt.statuses is state.rows and state.rows[0].name == "second"
            response = client.get(endpoint)
            saved = tmp_path / "sample.json"
            saved.write_bytes(response.body)
            assert b"third file" not in response.body
            if mode == "disabled":
                assert "peer_placement" not in response.json
                return
            payload = json.loads(saved.read_bytes())
            polls = payload["peer_placement"]["native_polls"]
            if mode == "broken":
                assert not polls
                return
            event, = polls
            assert event["poll_correlation"] == token and event["epoch"] == receipt.epoch
            assert event["accepted_ns"] == str(receipt.accepted_ns)
            stamps = [int(event[k]) for k in ("submitted_ns", "start_ns", "end_ns", "accepted_ns")]
            assert stamps == sorted(stamps)
            assert event["adopted"] and event["complete"] is result.complete
            if mode == "complete":
                assert event["absence"] and "reason" not in event
                return
            expected = "title_mismatch" if mode == "mismatch" else "title_endpoint_mismatch"
            assert event["reason"] == expected and not event["absence"]
            for reason, latest in (
                ("incomplete_census", receipt), ("missing_receipt", None),
                ("missing_census", replace(receipt, census=None)),
                ("unhealthy_census", replace(receipt, census=((), False, True, receipt.epoch, token))),
                ("census_binding", replace(receipt, census=((), True, True, receipt.epoch, None))),
                ("row_count", replace(receipt, census=((), True, True, receipt.epoch, token))),
                ("row_identity_or_state", replace(receipt, census=(((), ()), True, True, receipt.epoch, token))),
                ("epoch", replace(receipt, epoch=receipt.epoch + 1)),
                ("list_identity", replace(receipt, statuses=list(receipt.statuses))),
            ):
                state.latest = latest
                section = client.get(endpoint).json["runtime_counts"]["lftp_status"]
                assert section["reason"] == "status_membership_incomplete"
                assert section["membership_reason"] == reason
            for _ in range(70):
                owner.peer_observations.append_poll(event["generation"], event)
            assert len(client.get(endpoint).json["peer_placement"]["native_polls"]) == 64
            client.post(endpoint + "/reset")
            assert not client.get(endpoint).json["peer_placement"]["native_polls"]
    finally:
        web.tearDown()
        web.doCleanups()
