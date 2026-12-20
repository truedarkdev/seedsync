"""Exercise the real parser, folder measurement, policy and collector together."""

import json
from unittest.mock import patch

import pytest

from common.breadcrumb_trace import BreadcrumbTraceCollector
from lftp import LftpJobStatusParser
from tests.unittests.test_lftp import test_lftp as fixtures


@pytest.mark.parametrize("mode", ["enabled", "disabled", "failed"])
def test_folder_evidence_does_not_change_returned_measurements(mode):
    client = fixtures.TestLftp._build_status_poll_test_lftp()
    client._Lftp__job_status_parser = LftpJobStatusParser()
    trace = BreadcrumbTraceCollector(lambda: mode != "disabled", max_entries=64)
    emitter = trace.create_emitter()
    client._Lftp__breadcrumb_trace = emitter
    poll = "lftp-poll:0123456789abcdef"

    def read(count, sibling=False):
        lines = [
            "jobs -v", "[0] queue (sftp://someone:@localhost)", "sftp://someone:@localhost/remote",
            "Queue is running.", "[2] mirror -c /remote/private-set /local/  -- 3.2G/4.3G (73%) 5.0 MiB/s",
        ]
        if sibling:
            lines += ["\\transfer `private-a'", "`private-a', got 1310000000 of 1342177280 (97%)"]
        lines += ["\\transfer `private-b'", f"`private-b', got {count} of 2900000000 (63%)"]
        with patch.object(client, "_Lftp__run_command", return_value="\n".join(lines) + "\n"):
            row, = client.status(trace_poll_correlation=poll)
        return row.total_transfer_state.size_local

    def send(source, message, *args, **kwargs):
        if mode == "failed" and message == "mirror_measurement":
            raise ValueError("unavailable")
        return original(source, message, *args, **kwargs)

    original = emitter.record
    try:
        with patch.object(emitter, "record", side_effect=send):
            assert read(1820000000, True) == 3130000000
            assert read(1830000000) == 3140000000
            assert read(1840000000) == 3150000000
            assert read(1830000000) == 3100000001
        rows = trace.query_events(category="transfer.lftp.mirror")["events"]
        if mode != "enabled":
            assert not rows
            return
        assert [r["details"]["reason"] for r in rows] == ["new_window", "continuous", "regression"]
        assert rows[1]["details"]["carried_bytes"] == 1310000000
        assert rows[1]["details"]["observed_bytes"] == 3140000000
        assert rows[2]["details"]["prior_carried"] == 1310000000
        assert not rows[2]["details"]["more_precise"]
        assert all(r["flow_id"] == poll and r["corr_id"].startswith("lftp-job:") for r in rows)
        assert "private-" not in json.dumps(rows)
    finally:
        trace.close(timeout=2)


def test_last_child_makes_measurable_progress_after_an_offset_only_poll():
    client = fixtures.TestLftp._build_status_poll_test_lftp()
    client._Lftp__job_status_parser = LftpJobStatusParser()

    def poll(details):
        lines = [
            "jobs -v", "[0] queue (sftp://someone:@localhost)", "sftp://someone:@localhost/remote",
            "Queue is running.", "[2] mirror -c /remote/series /local/  -- 4.3G/4.3G (98%) 1.0 MiB/s",
            "\\transfer `part'", "`part'" + details,
        ]
        with patch.object(client, "_Lftp__run_command", return_value="\n".join(lines) + "\n"):
            row, = client.status()
        return row.total_transfer_state.size_local

    minimum = 4_200_000_001
    assert poll(" at 1342177279 (99%) [Receiving data]") == minimum
    assert poll(", got 1260000000 of 1342177280 (93%)") == minimum
    assert poll(", got 1261139200 of 1342177280 (93%)") == minimum + 1_139_200
    assert poll(", got 1261139200 of 1342177280 (93%)") == minimum + 1_139_200
    assert poll(", got 1280000000 of 1342177280 (95%)") == minimum + 20_000_000
