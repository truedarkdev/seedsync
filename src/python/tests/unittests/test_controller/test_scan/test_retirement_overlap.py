"""A successful claim unlink can schedule a fresh scan, never bless the failed one."""

from pathlib import Path
import os
import sys
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from common.path_pair import PathPair
from common.performance_diagnostics import PerformanceDiagnosticsCollector
from controller import placement_publication, retirement_journal, retirement_overlap
from controller.path_pair_runtime import PathPairRuntimePaths, build_local_scanner
from controller.scan import ScannerProcess
from controller.scan.dispatch import scan_retired_roots
from system import SystemScanner
from tests.unittests.test_controller.test_private_copy_controller_isolation import _fixture_controller
from tests.unittests.test_controller.test_scan.test_partial_coverage import _during_local_scan


@pytest.mark.skipif(sys.platform != "linux", reason="requires native regular publication")
@pytest.mark.parametrize("event", [
    "link", "copy", "disabled", "fault", "queue", "shutdown", "superseded", "replaced", "alias",
    "retry_error", "receipt_failure", "unlinked_elsewhere", "observer_failure", "miss_error",
])
def test_selected_retirement_overlaps_regular_unlink(tmp_path, event, monkeypatch, caplog):
    diagnostics = PerformanceDiagnosticsCollector(lambda: event != "disabled")
    if event == "fault":
        monkeypatch.setattr(diagnostics, "increment", Mock(side_effect=RuntimeError("collector offline")))
    exercise_overlap(tmp_path, event, monkeypatch, caplog, diagnostics)
    expected = event in ("link", "copy", "retry_error")
    assert diagnostics.snapshot()["counters"]["local_retired_claim_scan_retries"] == int(expected)


def exercise_overlap(tmp_path, event, monkeypatch, caplog, diagnostics):
    controller = _fixture_controller(tmp_path)
    final, other = tmp_path / "final", tmp_path / "other"
    pairs = [PathPair("/remote", str(local), name=pair, id=pair) for pair, local in (("one", final), ("two", other))]
    runtime = PathPairRuntimePaths.resolve(pairs, (None, None), None, None)
    stage = Path(runtime.staging_paths["one"])
    final.mkdir()
    stage.mkdir()
    (other / "hold").mkdir(parents=True)
    Path(runtime.staging_paths["two"]).mkdir()
    (stage / "priority").write_bytes(b"ready")
    source, destination = stage / "transfer", final / "transfer"
    source.write_bytes(b"verified")
    paths = str(stage), str(final)
    marker, context = controller._placement_paths.journal(source.name, "one", str(source), str(destination), paths)
    trace = Mock()
    trace.is_effectively_enabled.return_value = event != "disabled"
    if event == "fault":
        trace.record.side_effect = RuntimeError("trace offline")
    if event == "receipt_failure":
        monkeypatch.setattr(retirement_overlap, "unlinked", Mock(side_effect=RuntimeError("unavailable")))
    if event in ("observer_failure", "miss_error"):
        monkeypatch.setattr(retirement_overlap.ClaimWatch, "observe" if event == "observer_failure" else "missing",
                            Mock(side_effect=RuntimeError("unavailable")))
    scanner = build_local_scanner(runtime, SimpleNamespace(managed_extract_folders_enabled=True), True, diagnostics)
    process = ScannerProcess(scanner, 0, False, source="local", breadcrumb_trace=trace)
    process.run_init()
    read, unlink = SystemScanner.scan_single_if_present, os.unlink
    listed, retired, successor = Event(), Event(), Event()

    def visit(owner, name):
        if name == "transfer" and event == "superseded":
            successor.set()
        if name == "priority" and not listed.is_set():
            listed.set()
            assert retired.wait(5)
        elif name == "priority" and event == "retry_error":
            raise OSError(5, "fresh traversal failed")
        return read(owner, name)

    def overlap(path, *args, **kwargs):
        claim = Path(path)
        if claim.parent == stage and claim.name.startswith(".seedsync-retire-"):
            if event == "alias":
                Path(path + ".lftp").write_bytes(b"alias")
            if event == "queue":
                assert process.prioritize_directory("one", "priority")
            else:
                scan_retired_roots(process, [("priority", "one", None)])
            assert listed.wait(3)
            if event == "alias":
                unlink(path + ".lftp")
            if event == "unlinked_elsewhere":
                unlink(path)
        return unlink(path, *args, **kwargs)

    try:
        # The ordinary traversal stays on an unrelated pair throughout.
        process.force_scan("two", caller="final_move")
        with _during_local_scan(process, "hold"), patch.object(
                SystemScanner, "scan_single_if_present", visit), patch.object(os, "unlink", overlap):
            try:
                if event == "copy":
                    destination.write_bytes(source.read_bytes())
                    placement_publication.remove_published_source(str(source), source.stat(), None)
                elif event == "unlinked_elsewhere":
                    with pytest.raises(FileNotFoundError):
                        retirement_journal.publish_regular_link(
                            str(source), str(destination), marker, context, paths, None)
                else:
                    assert retirement_journal.publish_regular_link(
                        str(source), str(destination), marker, context, paths, None) is None
                if event == "replaced":
                    stage.rename(tmp_path / "displaced")
                    stage.mkdir()
                    (stage / "priority").write_bytes(b"ready")
                if event == "shutdown":
                    process.terminate()
                if event == "superseded":
                    scan_retired_roots(process, [("transfer", "one", None)])
                    # The request alone does not supersede the first reader.
                    assert successor.wait(3)
                    assert process.root_scan_authority_snapshot("one")[2] == 3
            finally:
                retired.set()
            assert listed.is_set()
            process.join(3)
            assert not process.is_alive() and not retirement_overlap._waiting
            assert process.root_scan_authority_snapshot("two")[2] == 1
            rows = [row for row in process.pop_results() if row.generation > 1]
            assert destination.read_bytes() == b"verified" and not source.exists()
            if event == "shutdown":
                assert process.generation == 2
                return
            if event == "superseded":
                assert process.generation == 3 and not rows[-1].failed
                assert not any(row.is_scan_final and row.generation == 2 for row in rows)
                return
            failed, = [row for row in rows if row.generation == 2 and row.is_scan_final]
            assert failed.failed and failed.unknown_path_pair_ids == {"one"}
            assert not failed.completed_path_pair_ids
            assert "Failed to scan local path" in caplog.text
            if event in ("queue", "replaced", "alias", "receipt_failure", "unlinked_elsewhere",
                         "observer_failure", "miss_error"):
                assert process.generation == 2
                return
            assert process.generation == rows[-1].generation == 3
            if event == "retry_error":
                assert rows[-1].failed and not rows[-1].completed_path_pair_ids
                return
            assert not rows[-1].failed and rows[-1].completed_path_pair_ids == {"one"}
            assert {f.name: f.is_staging for f in rows[-1].files} == {"priority": True, "transfer": False}
            if event == "link":
                visit, = [c.args[2] for c in trace.record.call_args_list if c.args[1] == "staging_visit_missing"]
                assert visit["trigger"] == "selected_transfer_retirement" and visit["artifact"] == "retirement"
                assert visit["operation"] == "temporary_stat" and visit["generation"] == 2
    finally:
        retired.set()
        process.terminate()
        process.join(3)
        process.close_queues()
        controller.exit()


def test_claim_watch_rejects_impostors_and_expires(tmp_path):
    name = ".seedsync-retire-" + "0" * 48
    path = tmp_path / name
    path.write_bytes(b"observed")
    info = path.stat()
    watch = retirement_overlap.ClaimWatch()
    try:
        watch.observe(str(tmp_path), {name}, set())
        path.unlink()
        for target, inode in ((tmp_path / "other" / name, info.st_ino), (path, info.st_ino + 1)):
            retirement_overlap.unlinked(str(target), info.st_dev, inode, info.st_mode)
            watch.missing(str(tmp_path), name)
            assert watch.matched is None
        retirement_overlap.unlinked(str(path), info.st_dev, info.st_ino, info.st_mode)
        path.write_bytes(b"replacement")
        watch.missing(str(tmp_path), name)
        assert watch.matched is None
    finally:
        watch.close()
    assert not retirement_overlap._waiting


def test_claim_watch_is_bounded_even_on_failure(tmp_path):
    names = {".seedsync-retire-" + f"{i:048x}" for i in range(retirement_overlap._LIMIT + 1)}
    for name in names:
        (tmp_path / name).write_bytes(b"data")
    watch = retirement_overlap.ClaimWatch()
    try:
        watch.observe(str(tmp_path), names, set())
        assert len(watch._keys) == retirement_overlap._LIMIT
    finally:
        watch.close()
    assert not watch._keys and not retirement_overlap._waiting
