import json
import os
from unittest.mock import patch
from wsgiref.util import setup_testing_defaults

import bottle
import pytest

from controller.scan.multi_path_active_scanner import MultiPathActiveScanner
from controller.scan.scanner_process import ScannerProcess
import controller.model_updater as updater
from model import ActiveProgressOverlay, ModelFile
import tests.unittests.test_web.test_handler.test_model_api as web_fixture
from web.handler.model_api import ModelApiHandler


def test_scoped_timeline_uses_actual_materialization_and_serialization(tmp_path):
    outcomes = []
    for mode in ("disabled", "enabled", "failing", "unselected"):
        capture = tmp_path / mode
        capture.mkdir()
        fixture = web_fixture.TestModelApi()
        fixture.setUp()
        target = ModelFile.build_file_id("item.bin", "pair-a")
        env = {"SEEDSYNC_PRIVATE_TERMINAL_JOIN": "0" if mode == "disabled" else "1",
               "SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID":
                   ModelFile.build_file_id("item.bin", "pair-b") if mode == "unselected" else target,
               "SEEDSYNC_PRIVATE_STATUS_JOIN_DIR": str(capture if mode != "failing" else capture / "missing")}
        updater._PRIVATE_STATUS_JOIN_STATE.clear()
        with patch.dict(os.environ, env):
            root = fixture._file("item.bin", "pair-a")
            root.state = ModelFile.State.DOWNLOADING
            root.is_stoppable = True
            fixture.model.add_file(root)
            handler = ModelApiHandler(fixture.controller)
            environ = {}
            setup_testing_defaults(environ)
            environ["QUERY_STRING"] = "limit=1"
            bottle.request.bind(environ)
            bottle.response.bind()
            stream = handler._ModelApiHandler__handle_stream("pair-a")
            next(stream)
            changed, outcome = fixture.model.publish_active_lftp_root_counters(
                {target: ActiveProgressOverlay(99, 99, 1, 1)}, {target: (1, "pget")},
                lambda _id: True, lambda _id: 0)
            assert target in changed and outcome == "accepted"
            rendered = next(stream)
            data = json.loads(rendered.split("data: ", 1)[1])
            assert data["records"][0]["download_progress"] == 99
            assert data["records"][0]["transferred_size"] == 99
            outcomes.append(rendered)
            stream.close()
        if mode == "enabled":
            rows = [json.loads(line) for line in next(capture.glob("status-join-*.jsonl")).read_text().splitlines()]
            projection = next(row for row in rows if row["phase"] == "terminal_scoped_projection")
            emitted = next(row for row in rows if row["phase"] == "terminal_scoped_sse_produced" and
                           row.get("projection_ref") == projection["projection_ref"])
            assert projection["source"]["source"] == "overlay"
            assert projection["source"]["base_state"] == "DOWNLOADING"
            assert projection["source"]["job"].startswith("lftp-job:")
            assert projection["source"]["lifecycle_epoch"] == 0
            assert projection["source"]["materialization_ref"]
            assert projection["source"]["effective_progress"] == emitted["download_progress"] == 99
            assert projection["global_version"] == emitted["global_version"]
            assert emitted["selected_origin_global_version"] is not None
            assert any(row["phase"] == "terminal_scoped_enqueue" for row in rows)
            assert any(row["phase"] == "terminal_scoped_dequeue" for row in rows)
            enqueue = next(row for row in rows if row["phase"] == "terminal_scoped_enqueue")
            dequeue = next(row for row in rows if row["phase"] == "terminal_scoped_dequeue")
            assert int(enqueue["boundary_monotonic_ns"]) <= int(dequeue["boundary_monotonic_ns"])
            assert enqueue["origin_global_version"] == dequeue["origin_global_version"]
            assert target not in json.dumps(rows)
        if mode == "unselected":
            assert not list(capture.glob("status-join-*.jsonl"))
        updater._PRIVATE_STATUS_JOIN_STATE.clear()
    assert outcomes[0] == outcomes[1] == outcomes[2] == outcomes[3]


def test_active_scanner_transports_selected_sidecar_without_changing_result(tmp_path):
    leaf, pair = "item.bin", "pair-a"
    (tmp_path / (leaf + ".lftp")).write_bytes(b"x" * 10)
    (tmp_path / (leaf + ".lftp.lftp-pget-status")).write_text("size=10\n0.pos=7\n")
    target = ModelFile.build_file_id(leaf, pair)
    outcomes = []
    for enabled in (False, True):
        env = {"SEEDSYNC_PRIVATE_TERMINAL_JOIN": "1" if enabled else "0",
               "SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID": target,
               "SEEDSYNC_PRIVATE_STATUS_JOIN_DIR": str(tmp_path)}
        with patch.dict(os.environ, env):
            scanner = MultiPathActiveScanner({pair: str(tmp_path)}, use_temp_file=True)
            scanner.set_active_files([(leaf, pair, None)])
            process = ScannerProcess(scanner, 0, False)
            process._ScannerProcess__run_inline_scan()
            result = process.pop_latest_result()
            assert result is not None and len(result.files) == 1
            outcomes.append((result.files[0].name, result.files[0].size))
            if enabled:
                assert result.diagnostic_sidecar["classification"] == "valid"
                assert result.diagnostic_sidecar["covered_size"] == "7"
            else:
                assert result.diagnostic_sidecar is None
            scanner.close()
    assert outcomes[0] == outcomes[1]
