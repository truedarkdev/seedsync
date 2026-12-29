"""Verify missing Stage evidence through the progressive producer and durable reader."""

import json
from threading import Event, current_thread
from unittest.mock import Mock, patch

import pytest

from common.breadcrumb_trace import BreadcrumbTraceCollector, opaque_trace_correlation, trace_session_digest
from controller.scan import LocalScanner, MultiPathLocalScanner, ScannerProcess
from controller.scan.dispatch import scan_retired_roots
from controller.scan.execution import execute_scan
from model import ModelFile
from system import SystemScanner
from tests.unittests.test_controller.test_scan.test_partial_coverage import _during_local_scan


@pytest.mark.parametrize("event", [
    "moved", "resumed", "other_pair", "missing", "moved_without_successor", "io_error", "inflight_error",
])
def test_retirement_reader_stops_only_after_same_pair_supersession(tmp_path, event, caplog, monkeypatch):
    final = tmp_path / "one"
    stage = final / "incomplete"
    scanners = []
    for pair in ("one", "two"):
        folder = tmp_path / pair
        (folder / "incomplete").mkdir(parents=True)
        scanners.append(LocalScanner(str(folder), True, staging_path=str(folder / "incomplete"), path_pair_id=pair))
    (tmp_path / "two/hold").mkdir()
    (tmp_path / "two/peer").write_bytes(b"peer")
    (final / "first").mkdir()
    (final / "second").write_bytes(b"readable")
    temp = stage / "transfer.lftp"
    temp.write_bytes(b"partial")
    trace = Mock()
    trace.is_effectively_enabled.return_value = event != "resumed"
    process = ScannerProcess(MultiPathLocalScanner(scanners), 0, False, source="local", breadcrumb_trace=trace)
    process.run_init()
    blocked, resume, admitted = Event(), Event(), Event()
    read = SystemScanner.scan_single_if_present
    old, visits = [], []

    def observe(scanner, name):
        if scanner.path_to_scan == str(final) and name == "first" and not old:
            old.append(current_thread())
            blocked.set()
            assert resume.wait(5)
            if event == "inflight_error":
                raise OSError(5, "in-flight read failed")
        if current_thread() in old:
            visits.append(name)
            if name == "transfer" and event == "io_error":
                raise OSError(5, "read failed")
        if name in ("second", "peer") and current_thread() not in old:
            admitted.set()
        return read(scanner, name)

    try:
        process.force_scan("two")
        monkeypatch.setattr(SystemScanner, "scan_single_if_present", observe)
        with _during_local_scan(process, "hold"):
            scan_retired_roots(process, [("first", "one", None)])
            try:
                assert blocked.wait(2)
                previous = process.generation
                if event in ("moved", "moved_without_successor"):
                    temp.rename(final / "transfer")
                elif event == "missing":
                    temp.unlink()
                else:
                    (stage / "transfer.lftp.lftp-pget-status").write_text("size=7\n0.pos=4\n")
                if event in ("moved", "resumed", "other_pair", "inflight_error"):
                    root, pair = ("peer", "two") if event == "other_pair" else ("second", "one")
                    scan_retired_roots(process, [(root, pair, None)])
                    assert admitted.wait(2)
                    assert process.generation > previous
            finally:
                resume.set()
        process.join(3)
        assert not process.is_alive()
        pair_events = [r for r in process.pop_results() if r.scanned_path_pair_ids == {"one"}]
        results = [r for r in pair_events if r.is_scan_final]
        result = results[-1]
        assert all(r.generation == result.generation for r in results)
        if event in ("missing", "moved_without_successor", "io_error"):
            assert result.failed and result.generation == previous
            assert result.failure_origin["failure_site"] == (
                "filesystem_error" if event == "io_error" else "missing_staging_root")
            assert "Failed to scan local path" in caplog.text
            return
        assert not result.failed
        assert (result.generation == previous) == (event == "other_pair")
        if result.generation != previous:
            assert not any(r.completed_path_pair_ids for r in pair_events if r.generation == previous)
        assert ("transfer" in visits) == (event == "other_pair")
        assert ("Failed to scan local path" in caplog.text) == (event == "inflight_error")
        assert "Selected Local scan failed" not in caplog.text
        rows = {r.name: r for r in result.files}
        assert rows["second"].size == 8
        assert rows["transfer"].is_staging == (event != "moved")
        assert rows["transfer"].size == (7 if event == "moved" else 4)
    finally:
        resume.set()
        process.terminate()
        process.join(3)
        process.close_queues()


@pytest.mark.parametrize("event", [
    "ordinary", "temporary", "retirement", "moved", "selected", "replaced", "base_missing", "disabled", "failed",
    "periodic", "priority", "ordinary_only", "failed_move",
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
            if event in ("moved", "failed_move"):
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
                elif event == "failed_move":
                    process.force_scan(pair, caller="failed_completion_move")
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
    expected = {"selected": "selected_transfer_retirement", "priority": "priority", "periodic": "periodic",
                "failed_move": "failed_completion_move"}
    assert d["trigger"] == expected.get(event, "final_move")
    assert d["targeted"] == (event != "periodic") and d["manifest_age_ms"] >= 0
    assert d["preferred"] == (event not in ("priority", "periodic", "failed_move"))
    assert d["listed_temporary"] == (event == "temporary") and d["listed_final"] is False
    assert d["operation"] == ("ordinary_stat" if event == "ordinary_only" else "temporary_stat")
    assert d["artifact"] == ("retirement" if event == "retirement" else "ordinary")
    assert d["stage_base"] == {
        "replaced": "unverified", "base_missing": "missing", "ordinary_only": "unknown",
    }.get(event, "same")
    assert d["ordinary_now"] == "absent" and d["temporary_now"] == (None if event == "ordinary_only" else "absent")
    assert d["final_now"] == ("file" if event in ("moved", "failed_move") else "absent")
