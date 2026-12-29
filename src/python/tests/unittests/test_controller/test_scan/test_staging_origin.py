"""Verify missing Stage evidence through the progressive producer and durable reader."""

import json
from unittest.mock import patch

import pytest

from common.breadcrumb_trace import BreadcrumbTraceCollector, opaque_trace_correlation, trace_session_digest
from controller.scan import LocalScanner, MultiPathLocalScanner, ScannerProcess
from controller.scan.execution import execute_scan
from model import ModelFile
from system import SystemScanner


@pytest.mark.parametrize("event", [
    "ordinary", "temporary", "retirement", "moved", "selected", "replaced", "base_missing", "disabled", "failed",
    "periodic", "priority", "ordinary_only",
])
def test_missing_stage_producer_keeps_private_scope_and_scan_failure(tmp_path, event):
    pair, name = "private-pair", "private-item"
    if event == "retirement":
        name = ".seedsync-retire-" + "0" * 48
    stage, final, spool = (tmp_path / d for d in ("stage", "final", "spool"))
    stage.mkdir()
    final.mkdir()
    payload = stage / (name + ".lftp" if event == "temporary" else name)
    payload.write_bytes(b"partial")
    scanner = MultiPathLocalScanner([
        LocalScanner(str(final), event != "ordinary_only", staging_path=str(stage), path_pair_id=pair),
    ])
    trace = BreadcrumbTraceCollector(
        lambda: True, policy={"default": "off", "rules": {
            "scanner_process": "info", "scan.authority": "off" if event == "disabled" else "info",
        }}, durable_enabled=True, durable_path=str(spool),
    )
    emitter = trace.create_emitter()
    process = ScannerProcess(scanner, 0, False, breadcrumb_trace=emitter)
    process.run_init()
    original = SystemScanner.scan_single_if_present

    def retire(owner, root):
        if owner.path_to_scan == str(stage) and root == name:
            if event == "moved":
                payload.rename(final / name)
            elif event in ("replaced", "base_missing"):
                stage.rename(tmp_path / "displaced")
                if event == "replaced":
                    stage.mkdir()
            else:
                payload.unlink()
        return original(owner, root)

    record = emitter.record

    def observe(source, message, *args, **kwargs):
        if message == "staging_visit_missing" and event == "failed":
            raise RuntimeError("unavailable")
        return record(source, message, *args, **kwargs)

    try:
        with patch.object(SystemScanner, "scan_single_if_present", retire), patch.object(emitter, "record", observe):
            if event == "selected":
                result = execute_scan(
                    scanner.selected_pair(pair, (name,)), lambda _: None, scan_target_path_pair_ids={pair},
                    generation=3, session_token=process.session_token, breadcrumb_trace=emitter,
                    flow_id="transfer-retirement:3",
                )
            else:
                if event == "priority":
                    process.prioritize_scan(pair)
                elif event != "periodic":
                    process.force_scan(pair, first=(name,), caller="final_move")
                    process.force_scan(pair, caller="private-caller")
                process.run_loop()
                result = process.pop_latest_result()
        assert result.failed and result.vanished_stage == {pair: name}
        assert result.recoverable_failure_path_pair_ids == {pair} and not result.completed_path_pair_ids
        assert result.failure_origin["failure_site"] == "missing_staging_root"
    finally:
        process.close_queues()
        trace.close(timeout=3)
    records = [json.loads(line) for line in (spool / "breadcrumbs.jsonl").read_bytes().splitlines()]
    assert any(e.get("message") == "scan_missing_root" for e in records)
    visits = [e for e in records if e.get("message") == "staging_visit_missing"]
    if event in ("disabled", "failed"):
        assert not visits
        return
    visit, = visits
    assert all(value not in repr(visit) for value in (pair, name, str(tmp_path), process.session_token, "private-caller"))
    d = visit["details"]
    digest = opaque_trace_correlation(ModelFile.build_file_id(name, pair))
    assert visit["category"] == "scan.authority" and visit["corr_id"] == "completion:" + digest
    assert d["root_id"] == digest and d["failure_root_ref"] == result.failure_origin["failure_root_ref"]
    assert d["failure_pair_ref"] == result.failure_origin["failure_pair_ref"]
    assert d["scan_digest"] == trace_session_digest(process.session_token) and d["generation"] == result.generation
    expected = {"selected": "selected_transfer_retirement", "priority": "priority", "periodic": "periodic"}
    assert d["trigger"] == expected.get(event, "final_move")
    assert d["targeted"] == (event != "periodic") and d["manifest_age_ms"] >= 0
    assert d["preferred"] == (event not in ("priority", "periodic"))
    assert d["listed_temporary"] == (event == "temporary") and d["listed_final"] is False
    assert d["operation"] == ("ordinary_stat" if event == "ordinary_only" else "temporary_stat")
    assert d["artifact"] == ("retirement" if event == "retirement" else "ordinary")
    assert d["stage_base"] == {
        "replaced": "unverified", "base_missing": "missing", "ordinary_only": "unknown",
    }.get(event, "same")
    assert d["ordinary_now"] == "absent" and d["temporary_now"] == (None if event == "ordinary_only" else "absent")
    assert d["final_now"] == ("file" if event == "moved" else "absent")
