"""Verify missing Stage evidence through the progressive producer and durable reader."""

import json
from concurrent.futures import ThreadPoolExecutor
from threading import Event, current_thread
from unittest.mock import Mock, patch

import pytest

from common.breadcrumb_trace import BreadcrumbTraceCollector, opaque_trace_correlation, trace_session_digest
from controller.scan import LocalScanner, MultiPathLocalScanner, ScannerProcess
from controller.scan.dispatch import scan_retired_roots
from controller.scan.execution import execute_scan
from controller.scan.schedule import ScanSchedule
from model import ModelFile
from system import SystemScanner
from tests.unittests.test_controller.test_scan.test_partial_coverage import _during_local_scan


@pytest.mark.parametrize("event", ["moved", "explicit", "other_caller", "queue_reader", "late", "io_error"])
def test_queued_recovery_visits_a_newly_retired_root_before_a_slow_sibling(tmp_path, event, caplog):
    final = tmp_path / "one"
    stage = final / "incomplete"
    stage.mkdir(parents=True)
    (final / "hold").write_bytes(b"held")
    trace = Mock()
    trace.is_effectively_enabled.return_value = True
    scanner = LocalScanner(str(final), True, staging_path=str(stage), path_pair_id="one")
    process = ScannerProcess(MultiPathLocalScanner([scanner]), 0, False, source="local", breadcrumb_trace=trace)
    process.run_init()
    try:
        process.force_scan("one", caller="final_move")
        read = SystemScanner.scan_single_if_present
        caller = "final_move" if event == "other_caller" else "failed_completion_move"
        # Hold only the current ordinary reader, leaving the selected reader free.
        with _during_local_scan(process, "hold"), patch.object(SystemScanner, "scan_single_if_present", read):
            if event != "late":
                process.force_scan("one", caller=caller, first=("hold",) if event == "explicit" else ())
            (stage / "retired").write_bytes(b"ready")
            if event == "queue_reader":
                assert process.prioritize_roots("one", ("retired",), caller="queue-local")
            else:
                scan_retired_roots(process, [("retired", "one", None)])
            process.join(2)
            assert not process.is_alive() and process.generation == 2
            if event == "late":
                process.force_scan("one", caller=caller)
        assert any(row.is_scan_final and row.generation == 2 and not row.failed for row in process.pop_results())
        if event == "io_error":
            def deny(owner, name):
                if name == "retired":
                    raise OSError(5, "read failed")
                return read(owner, name)

            with patch.object(SystemScanner, "scan_single_if_present", deny):
                process.run_loop()
            failed = process.pop_latest_result()
            assert failed.failed and failed.failure_origin["failure_site"] == "filesystem_error"
            return
        with _during_local_scan(process, "hold"):
            assert process.root_scan_authority_snapshot("one")[1:] == (3, 3)
            (stage / "retired").rename(final / "retired")
        result = process.pop_latest_result()
        missing = [call.args[2] for call in trace.record.call_args_list if call.args[1] == "staging_visit_missing"]
        assert process.generation == result.generation == 3
        if event != "moved":
            visit, = missing
            assert visit["trigger"] == caller and visit["operation"] == "temporary_stat"
            assert visit["preferred"] == (event == "explicit")
            assert result.failed and result.failure_origin["failure_site"] == "missing_staging_root"
            return
        assert not missing and "Failed to scan local path" not in caplog.text
        assert not result.failed and result.completed_path_pair_ids == {"one"}
        # The pre-move snapshot cannot claim Final. Only a later scan observes it.
        assert {file.name: file.is_staging for file in result.files} == {"hold": False, "retired": True}
        process.force_scan("one", caller="final_move")
        process.run_loop()
        later = process.pop_latest_result()
        assert later.generation == 4 and not later.failed
        assert {file.name: file.is_staging for file in later.files} == {"hold": False, "retired": False}
    finally:
        process.close_queues()


@pytest.mark.parametrize("replacement", ["priority", "full", "unrelated"])
def test_recovery_preference_expires_with_its_request(replacement):
    schedule = ScanSchedule()
    names = tuple(str(i) for i in range(schedule.MAX_RECOVERY_ROOTS + 1))
    schedule.request("one", caller="failed_completion_move")
    schedule.prefer_queued_recovery("one", names)
    if replacement == "full":
        assert schedule.request(None) == "full_replaced"
        assert schedule.take() == (None, False)
    else:
        target = "two" if replacement == "unrelated" else "one"
        schedule.prioritize(target, None, successor=True)
        assert schedule.take() == ({target}, True)
        assert not schedule.visit_origin(target, names[0])[1]
    if replacement == "unrelated":
        assert schedule.take() == ({"one"}, False)
        assert schedule.visit_order("one", ["first", *names]) == [*names[:-1], "first", names[-1]]
    assert schedule.empty()
    schedule.request("one", caller="failed_completion_move")
    assert schedule.take() == ({"one"}, False)
    assert schedule.visit_order("one", ["first", *names]) == ["first", *names]


@pytest.mark.parametrize("event", [
    "manifest", "between", "other_pair", "revisit", "queued", "missing", "base_missing", "replaced",
    "io_error", "inflight_error", "new_failure", "other_caller", "multi",
])
def test_ordinary_retirement_yields_only_to_a_covering_pair_scan(tmp_path, event, caplog, monkeypatch):
    _check_covering_scan(tmp_path, "transfer_retirement", event, caplog, monkeypatch)


def test_retirement_superseded_before_placement(tmp_path, caplog, monkeypatch):
    _check_covering_scan(tmp_path, "transfer_retirement", "placed_after", caplog, monkeypatch)


@pytest.mark.parametrize("event", [
    "manifest", "between", "other_pair", "revisit", "queued", "missing", "base_missing", "replaced",
    "io_error", "inflight_error", "new_failure", "other_caller", "multi", "placed_after",
])
def test_active_recovery_yields_only_to_a_covering_pair_scan(tmp_path, event, caplog, monkeypatch):
    _check_covering_scan(tmp_path, "failed_completion_move", event, caplog, monkeypatch)


@pytest.mark.parametrize("event", [
    "manifest", "between", "other_pair", "revisit", "queued", "missing", "base_missing", "replaced",
    "io_error", "inflight_error", "new_failure", "multi", "linked", "linked_without_successor",
])
def test_retry_scan_yields_only_to_a_covering_pair_scan(tmp_path, event, caplog, monkeypatch):
    _check_covering_scan(tmp_path, "manual_move_retry", event, caplog, monkeypatch)


@pytest.mark.parametrize("event", [
    "placed_after", "other_pair", "revisit", "queued", "missing", "base_missing", "replaced",
    "io_error", "inflight_error", "multi", "other_caller", "peer_waiting",
])
def test_final_move_requires_admission_and_another_placement_scan(tmp_path, event, caplog, monkeypatch):
    _check_covering_scan(tmp_path, "final_move", event, caplog, monkeypatch)


def _check_covering_scan(tmp_path, caller, event, caplog, monkeypatch):
    final = tmp_path / "one"
    stage = final / "incomplete"
    scanners = []
    for pair in ("one", "two"):
        folder = tmp_path / pair
        (folder / "incomplete").mkdir(parents=True)
        scanners.append(LocalScanner(str(folder), True, staging_path=str(folder / "incomplete"), path_pair_id=pair))
    (final / "first").mkdir()
    (final / "hold").write_bytes(b"held")
    if event == "between":
        managed = final / "first" / "managed"
        managed.mkdir()
        marker_id = ModelFile.build_file_id("archive.zip", "one")
        (managed / ".seedsync-extract.json").write_text(json.dumps({
            "schema_version": 1, "archive_name": "archive.zip", "archive_file_id": marker_id,
            "path_pair_id": "one", "extracted_at": "2026-01-01T00:00:00",
        }))
    (tmp_path / "two" / "peer").write_bytes(b"other")
    temp = stage / "transfer.lftp"
    temp.write_bytes(b"partial")
    linked = event in ("linked", "linked_without_successor")
    if linked:
        temp.rename(stage / "transfer")
        (final / "transfer").hardlink_to(stage / "transfer")
    trace = Mock()
    trace.is_effectively_enabled.return_value = event != "manifest"
    process = ScannerProcess(MultiPathLocalScanner(scanners), 0, False, source="local", breadcrumb_trace=trace)
    process.run_init()
    blocked, resume = Event(), Event()
    visits, old = [], []
    list_names, read = SystemScanner.root_names, SystemScanner.scan_single_if_present

    def manifest(scanner, *args, **kwargs):
        names = list_names(scanner, *args, **kwargs)
        if scanner.path_to_scan == str(stage) and not old:
            old.append(current_thread())
            if event == "manifest":
                blocked.set()
                assert resume.wait(5)
        return names

    def observe(scanner, name):
        if current_thread() in old:
            visits.append(name)
            if name == "hold" and event != "manifest":
                blocked.set()
                assert resume.wait(5)
                if event == "inflight_error":
                    raise OSError(5, "in-flight read failed")
            if name == "transfer" and event == "io_error":
                raise OSError(5, "read failed")
        elif event == "new_failure" and name == "transfer":
            raise OSError(5, "successor read failed")
        return read(scanner, name)

    monkeypatch.setattr(SystemScanner, "root_names", manifest)
    monkeypatch.setattr(SystemScanner, "scan_single_if_present", observe)
    try:
        if event == "other_caller":
            process.force_scan("one", caller="final_move", first=("first",))
        elif caller in ("failed_completion_move", "manual_move_retry", "final_move"):
            process.force_scan("one", caller=caller)
        else:
            scan_retired_roots(process, [("first", "one", None)])
        if event == "multi":
            process.force_scan("two", caller=caller)
        with ThreadPoolExecutor(1) as pool:
            future = pool.submit(process.run_loop)
            try:
                assert blocked.wait(2)
                generation = process.generation
                assert generation == 1
                if linked:
                    # The older manifest saw both names. A different transfer
                    # can retire on this pair after the Stage link is removed.
                    (stage / "transfer").unlink()
                    if event == "linked":
                        scan_retired_roots(process, [("first", "one", None)])
                elif event in ("base_missing", "replaced"):
                    stage.rename(tmp_path / "displaced")
                    if event == "replaced":
                        stage.mkdir()
                elif event == "missing":
                    temp.unlink()
                elif event in ("placed_after", "peer_waiting"):
                    temp.rename(stage / "transfer")
                elif event not in ("io_error", "multi", "other_caller"):
                    temp.rename(final / "transfer")
                if event in ("manifest", "between", "inflight_error", "new_failure", "multi", "other_caller", "placed_after", "peer_waiting"):
                    scan_retired_roots(process, [("transfer", "one", None)])
                elif event == "other_pair":
                    scan_retired_roots(process, [("peer", "two", None)])
                elif event == "revisit":
                    process.revisit_after_child("one", "first", generation, 1)
                elif event == "queued":
                    process.force_scan("one", caller="final_move")
                process.join(2)
                assert not process.is_alive()
                if event in ("placed_after", "peer_waiting"):
                    assert process.root_scan_authority_snapshot("one")[1:] == (2, 2)
                    (stage / "transfer").rename(final / "transfer")
                    process.force_scan("two" if event == "peer_waiting" else "one", caller="final_move")
                elif caller == "final_move" and event in ("other_pair", "inflight_error", "multi"):
                    process.force_scan("one", caller="final_move")
            finally:
                resume.set()
            future.result(timeout=3)
        results = process.pop_results()
        original = [row for row in results if row.generation == generation]
        later = [row for row in results if row.generation > generation]
        visits_missing = [call.args[2] for call in trace.record.call_args_list if call.args[1] == "staging_visit_missing"]
        assert process.generation == (2 if later else 1)
        if event in ("manifest", "between", "new_failure", "placed_after", "linked"):
            assert "transfer" not in visits
            assert not visits_missing
            assert not any(row.failed or row.completed_path_pair_ids or row.is_scan_final for row in original)
            assert bool(original) == (event != "manifest")
            assert later[-1].generation == 2 and later[-1].scanned_path_pair_ids == {"one"}
            if event == "new_failure":
                assert later[-1].failed and not later[-1].completed_path_pair_ids
                assert "Failed to scan local path" in caplog.text
            else:
                assert not later[-1].failed and later[-1].completed_path_pair_ids == {"one"}
                assert {row.name for row in later[-1].files} == {"first", "hold", "transfer"}
                assert {row.name for row in later[-1].files if row.is_staging} == (
                    {"transfer"} if event == "placed_after" else set()
                )
                assert "Failed to scan local path" not in caplog.text
                assert "Local scanner missing root" not in caplog.text
            assert process.root_scan_authority_snapshot("one")[1:] == (2, 2)
            if event == "between":
                assert later[-1].managed_extract_file_ids == [marker_id]
                process.force_scan("two", caller="final_move")
                process.run_loop()
                unrelated = process.pop_latest_result()
                assert unrelated.scanned_path_pair_ids == {"two"}
                assert not unrelated.managed_extract_file_ids
        elif event in ("multi", "other_caller"):
            assert "transfer" in visits and original[-1].is_scan_final
            assert original[-1].completed_path_pair_ids == ({"one", "two"} if event == "multi" else {"one"})
        else:
            assert original[-1].failed and not original[-1].completed_path_pair_ids
            assert "Failed to scan local path" in caplog.text
            if event == "other_pair":
                assert process.root_scan_authority_snapshot("one")[1:] == (2, 1)
                assert later[-1].completed_path_pair_ids == {"two"}
            if event == "linked_without_successor":
                visit, = visits_missing
                assert visit["trigger"] == caller and visit["artifact"] == "ordinary"
                assert visit["listed_final"] and not visit["listed_temporary"]
                assert visit["operation"] == "temporary_stat" and visit["final_now"] == "file"
            if event in ("queued", "other_pair", "revisit", "peer_waiting"):
                visit, = visits_missing
                assert visit["trigger"] == caller and not visit["preferred"]
                assert visit["listed_temporary"] and not visit["listed_final"] and visit["final_now"] == "file"
                assert visit["operation"] == "temporary_stat" and visit["stage_base"] == "same"
        assert "Selected Local scan failed" not in caplog.text
    finally:
        resume.set()
        process.terminate()
        process.join(3)
        process.close_queues()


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
