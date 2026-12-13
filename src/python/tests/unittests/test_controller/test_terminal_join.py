import json
import os
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from controller import ModelBuilder
from controller.model_updater import ModelUpdater
from controller.scan import LocalScanner, MultiPathLocalScanner, ScannerProcess, ScannerResult
from controller import private_observation
from model import ModelFile
from lftp import LftpJobStatus
from system.scanner import SystemScanner
from tests.unittests.test_controller.test_controller import TestController as _ControllerFixture
from tests.unittests.test_controller.test_model_updater import TestModelUpdater as _UpdaterFixture
from web.serialize.serialize_model import SerializeModel


def test_terminal_join_real_scan_publication_and_genuine_deletion(tmp_path):
    outcomes = []
    for mode in ("disabled", "enabled", "failing", "unselected", "producer_failure"):
        base = tmp_path / mode
        final, stage, remote, capture = (base / value for value in ("final", "stage", "remote", "capture"))
        for folder in (final, stage, remote, capture):
            folder.mkdir(parents=True)
        leaf, pair = "sample.bin", "pair-a"
        (remote / leaf).write_bytes(b"r" * 128)
        (final / leaf).write_bytes(b"l" * 128)
        file_id = ModelFile.build_file_id(leaf, pair)
        target = ModelFile.build_file_id(leaf, "pair-b") if mode == "unselected" else file_id
        env = {"SEEDSYNC_PRIVATE_TERMINAL_JOIN": "0" if mode == "disabled" else "1",
               "SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID": target,
               "SEEDSYNC_PRIVATE_STATUS_JOIN_DIR": str(capture / "missing" if mode == "failing" else capture)}
        private_observation._PRIVATE_STATUS_JOIN_STATE.clear()
        with patch.dict(os.environ, env), patch.object(
                private_observation, "emit_terminal",
                side_effect=OSError("synthetic failure") if mode == "producer_failure" else None,
                wraps=None if mode == "producer_failure" else private_observation.emit_terminal,
        ):
            local_scanner = LocalScanner(str(final), True, staging_path=str(stage), path_pair_id=pair)
            local = MultiPathLocalScanner([local_scanner])
            remote_file = SystemScanner(str(remote)).scan_single(leaf)
            remote_file.path_pair_id = pair
            builder = ModelBuilder()
            builder.set_remote_files([remote_file])
            builder.set_local_files(local.scan())
            builder.set_downloaded_files({file_id})
            builder.set_downloaded_timestamps({file_id: 1.0})
            builder.set_unknown_local_path_pair_ids(set())
            model = builder.build_model()
            assert model.published_file(file_id).state == ModelFile.State.DOWNLOADED
            controller, _ = _UpdaterFixture()._make_progressive_update_controller(
                None, local_scan=None, model_builder=builder, model=model)
            item_pair = SimpleNamespace(id=pair, name="Pair", local_path=str(final), remote_path=str(remote))
            controller._Controller__path_pairs_by_id = {pair: item_pair}
            controller._Controller__get_path_pair = lambda value: item_pair if value == pair else None
            controller._Controller__reconciled_local_path_pair_ids = {pair}
            controller._Controller__reconciled_remote_path_pair_ids = {pair}
            controller._Controller__persist.downloaded_file_names = {file_id}
            controller._Controller__persist.downloaded_timestamps = {file_id: 1.0}
            processes = {}

            def publish(side, files):
                process = processes.setdefault(side, ScannerProcess(SimpleNamespace(), 0, False))
                with process.root_scan_admission_lock:
                    generation = process._ScannerProcess__admit_scan_generation_locked(None)
                result = ScannerResult(datetime.now(), files, generation=generation,
                    session_token=process.session_token, scanned_path_pair_ids={pair},
                    completed_path_pair_ids={pair}, is_scan_final=True, is_full_snapshot=True,
                    full_snapshot_path_pair_ids={pair}, scan_started_at=datetime.now())
                process._ScannerProcess__publish_result(result)
                setattr(controller, "_Controller__{}_scan_process".format(side), process)

            states = []
            serialized_states = []
            hidden = final / ".fuse_hidden0000000000000001"
            (final / leaf).rename(hidden)
            for step in ("hidden", "restored", "deleted"):
                if step == "restored":
                    hidden.rename(final / leaf)
                elif step == "deleted":
                    (final / leaf).unlink()
                publish("local", local.scan())
                publish("remote", [remote_file])
                ModelUpdater(controller).update()
                published = controller._Controller__model.published_file(file_id)
                states.append(published.state.name)
                serialized_states.append(SerializeModel._SerializeModel__model_file_to_json_dict(published)["state"])
            outcomes.append(states)
        paths = list(capture.glob("status-join-*.jsonl"))
        if mode == "enabled":
            assert len(paths) == 1
            raw = paths[0].read_text(encoding="utf-8")
            assert leaf not in raw and pair not in raw and str(base) not in raw
            records = [json.loads(line) for line in raw.splitlines()]
            assert [row["sequence"] for row in records] == list(range(len(records)))
            phases = [row["phase"] for row in records]
            assert "terminal_local_scan_intake" in phases
            assert "terminal_local_adoption" in phases
            assert "terminal_builder_persist" in phases
            assert "terminal_publication" in phases
            retained = [row for row in records if row["phase"] == "terminal_retained_sources"]
            assert retained
            assert all("local" in row and "remote" in row and "model_view" in row for row in retained)
            scans = [row for row in records if row["phase"] == "terminal_local_scan_intake"]
            assert [row["generation"] for row in scans] == [1, 2, 3]
            assert [row["root_count"] for row in scans] == [0, 1, 0]
            assert all(row["producer_physical_identity"] == "not_captured" for row in scans)
            decisions = [row for row in records if row["phase"] == "terminal_builder_persist"]
            assert any(row["downloaded_marker"] and not row["unknown_local"] and
                       row["post_state"] == "DELETED" for row in decisions)
            publications = [row for row in records if row["phase"] == "terminal_publication"]
            assert [row["serialized_state"] for row in publications] == serialized_states
        elif mode == "failing":
            assert not paths
        elif mode == "disabled":
            assert not any(row["phase"].startswith("terminal_") for path in paths
                           for row in map(json.loads, path.read_text(encoding="utf-8").splitlines()))
        elif mode == "producer_failure":
            assert len(paths) == 1
            rows = [json.loads(line) for line in paths[0].read_text(encoding="utf-8").splitlines()]
            assert rows[-1]["phase"] == "capture_incomplete"
        else:
            assert not any("terminal_builder_persist" == row["phase"] for path in paths
                           for row in map(json.loads, path.read_text(encoding="utf-8").splitlines()))
    assert all(states == outcomes[0] for states in outcomes)
    assert outcomes[0] == ["DELETED", "DOWNLOADED", "DELETED"]
    private_observation._PRIVATE_STATUS_JOIN_STATE.clear()


def test_private_build_selection_failure_records_a_gap(tmp_path):
    target = ModelFile.build_file_id("synthetic", "pair-b")
    env = {"SEEDSYNC_PRIVATE_TERMINAL_JOIN": "1", "SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID": target,
           "SEEDSYNC_PRIVATE_STATUS_JOIN_DIR": str(tmp_path)}
    with patch.dict(os.environ, env), patch.dict(private_observation._PRIVATE_STATUS_JOIN_STATE, {}, clear=True), \
            patch.object(private_observation, "terminal_target", side_effect=OSError("synthetic selector failure")):
        assert private_observation.EffectiveBuildObservation.start() is None
    record = json.loads(next(tmp_path.glob("status-join-*.jsonl")).read_text(encoding="utf-8"))
    assert record["phase"] == "capture_incomplete" and record["failed_phase"] == "terminal_effective_build"


def test_private_status_intake_stops_after_first_omitted_selected_row(tmp_path):
    target = ModelFile.build_file_id("synthetic", "pair-b")
    selected = SimpleNamespace(file_id=target, state=LftpJobStatus.State.QUEUED)
    unrelated = SimpleNamespace(file_id="unselected")

    def active_rows():
        for _ in range(33):
            yield unrelated
            yield selected
        raise AssertionError("diagnostics continued through the status census after the cap")

    env = {"SEEDSYNC_PRIVATE_TERMINAL_JOIN": "0", "SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID": target,
           "SEEDSYNC_PRIVATE_STATUS_JOIN_DIR": str(tmp_path)}
    with patch.dict(os.environ, env), patch.dict(private_observation._PRIVATE_STATUS_JOIN_STATE, {}, clear=True):
        private_observation.record_status_intake(target, {}, previous=[selected] * 32,
                                                 raw=active_rows(), filtered=[unrelated])
    record = json.loads(next(tmp_path.glob("status-join-*.jsonl")).read_text(encoding="utf-8"))
    assert record["phase"] == "status_intake" and record["rows_capped"] is True
    assert len(record["previous"]) == len(record["raw"]) == 32
    assert all(row["state"] == "queued" for row in record["raw"])
    assert record["filtered"] == []


def test_terminal_join_retains_fifteen_minutes_of_actual_status_ticks(tmp_path):
    pair, leaf = "pair-b", "pending.bin"
    target = ModelFile.build_file_id(leaf, pair)
    final, stage, capture = (tmp_path / name for name in ("final", "stage", "capture"))
    for folder in (final, stage, capture):
        folder.mkdir()
    (final / leaf).write_bytes(b"x" * 128)
    env = {"SEEDSYNC_PRIVATE_TERMINAL_JOIN": "1", "SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID": target,
           "SEEDSYNC_PRIVATE_STATUS_JOIN_DIR": str(capture)}
    private_observation._PRIVATE_STATUS_JOIN_STATE.clear()
    with patch.dict(os.environ, env):
        from tests.unittests.test_controller.test_regular_root_proof import (
            test_regular_root_moves_while_unrelated_sibling_is_scanning as produce_regular_lineage,
        )
        begin = tmp_path / "begin"; begin.mkdir()
        produce_regular_lineage(begin)
        beginning_end_sequence = int(private_observation._PRIVATE_STATUS_JOIN_STATE["count"])
        scanner = MultiPathLocalScanner([LocalScanner(str(final), True, staging_path=str(stage), path_pair_id=pair)])
        remote = SystemScanner(str(final)).scan_single(leaf)
        remote.path_pair_id = pair
        builder = ModelBuilder()
        builder.set_remote_files([remote])
        model = builder.build_model()
        controller, _ = _UpdaterFixture()._make_progressive_update_controller(
            None, local_scan=None, model_builder=builder, model=model)
        path_pair = SimpleNamespace(id=pair, name="Pair", local_path=str(final), remote_path=str(final))
        controller._Controller__path_pairs_by_id = {pair: path_pair}
        controller._Controller__get_path_pair = lambda value: path_pair if value == pair else None
        local_process = ScannerProcess(SimpleNamespace(), 0, False)
        controller._Controller__local_scan_process = local_process

        def publish_scan():
            with local_process.root_scan_admission_lock:
                generation = local_process._ScannerProcess__admit_scan_generation_locked(None)
            result = ScannerResult(datetime.now(), scanner.scan(), generation=generation,
                session_token=local_process.session_token, scanned_path_pair_ids={pair},
                completed_path_pair_ids={pair}, is_scan_final=True, is_full_snapshot=True,
                full_snapshot_path_pair_ids={pair}, scan_started_at=datetime.now())
            local_process._ScannerProcess__publish_result(result)

        status = LftpJobStatus(7, LftpJobStatus.Type.GET, LftpJobStatus.State.RUNNING, leaf, "")
        status.path_pair_id = pair
        status.total_transfer_state = LftpJobStatus.TransferState(20, 128, 20, 1, 1)
        controller._Controller__lftp.status.return_value = [status]
        updater = ModelUpdater(controller)
        publish_scan()
        updater.update()
        # 9,000 real intake/update calls represent fifteen minutes at the
        # configured 100 ms active cadence, without waiting wall-clock time.
        for _ in range(9000):
            controller._Controller__next_lftp_status_poll_at = datetime.min
            updater.update()
        late_start_sequence = int(private_observation._PRIVATE_STATUS_JOIN_STATE["count"])
        late = tmp_path / "late"; late.mkdir()
        produce_regular_lineage(late)
        publish_scan()
        controller._Controller__next_lftp_status_poll_at = datetime.min
        updater.update()

        move_fixture = _ControllerFixture()
        move_fixture.setUp()
        move_stage, move_final = tmp_path / "move-stage", tmp_path / "move-final"
        move_stage.mkdir(); move_final.mkdir()
        src, dst = move_stage / leaf, move_final / leaf
        src.write_bytes(b"payload")
        result = move_fixture.controller._Controller__move_from_staging(
            leaf, pair, anchored_paths=(str(move_stage), str(move_final), str(src), str(dst)),
            retirement_journal_enabled=False)
        assert result.name == "COMPLETED"

    path = next(capture.glob("status-join-*.jsonl"))
    assert 2 * 1024 * 1024 < path.stat().st_size < 32 * 1024 * 1024
    rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
    statuses = [row for row in rows if row["phase"] == "status_intake"]
    assert len(statuses) >= 9000
    assert sum(row["fresh"] and bool(row["raw"]) for row in statuses) >= 9000
    assert all("record_shape" in row["raw"][0] and "parsed_percent" in row["raw"][0]
               for row in statuses if row["raw"])
    assert any(row["raw"][0]["parsed_local_size"] == "20" and
               row["raw"][0]["parsed_remote_size"] == "128" and
               row["raw"][0]["parsed_percent"] == 20 and
               row["raw"][0]["job_type"] == "get" and
               row["raw"][0]["job"].startswith("lftp-job:")
               for row in statuses if row["raw"])
    from common.breadcrumb_trace import trace_session_digest
    scans = [row for row in rows if row["phase"] == "terminal_local_scan_intake" and
             row.get("scan_session") == trace_session_digest(local_process.session_token)]
    assert [row["generation"] for row in scans] == [1, 2]
    assert any(row["phase"] == "terminal_publication" and row["sequence"] > scans[-1]["sequence"] for row in rows)
    assert any(row["phase"] == "terminal_move_result" and row["sequence"] > scans[-1]["sequence"] for row in rows)
    assert not any(row["phase"] in {"capture_limit", "capture_incomplete"} for row in rows)
    for segment in (rows[:beginning_end_sequence], rows[late_start_sequence:]):
        witness_rows = [row for row in segment if row["phase"] == "terminal_scan_event" and
                        isinstance(row.get("source"), dict) and
                        isinstance(row["source"].get("regular_lineage"), dict) and
                        row["source"]["regular_lineage"].get("witness_accepted") is True]
        assert witness_rows
        assert all(row["source"]["producer_lineage"]["order_basis"] == "producer_native_time"
                   for row in witness_rows)
        assert any(row["phase"] == "terminal_regular_admission" and row["proof_present"] is True and
                   row["proof_matches_authoritative_object"] is True for row in segment)
        assert any(row["phase"] == "terminal_regular_builder" and row["builder_object_match"] is True
                   for row in segment)
        assert any(row["phase"] == "terminal_regular_gate" and row["reason"] == "accepted" and
                   row["builder_object_match"] is True for row in segment)
    print("sustained_terminal_join_bytes={} status_ticks={} scan_generations={}".format(
        path.stat().st_size, len(statuses), [row["generation"] for row in scans]))
    private_observation._PRIVATE_STATUS_JOIN_STATE.clear()


def test_terminal_join_limit_reports_exhaustion(tmp_path):
    target = ModelFile.build_file_id("sample.bin", "pair-a")
    env = {"SEEDSYNC_PRIVATE_TERMINAL_JOIN": "1", "SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID": target,
           "SEEDSYNC_PRIVATE_STATUS_JOIN_DIR": str(tmp_path)}
    private_observation._PRIVATE_STATUS_JOIN_STATE.clear()
    assert private_observation._PRIVATE_STATUS_JOIN_LIMIT == 2 * 1024 * 1024
    assert private_observation._PRIVATE_TERMINAL_JOIN_LIMIT == 32 * 1024 * 1024
    with patch.dict(os.environ, env), patch.object(private_observation, "_PRIVATE_TERMINAL_JOIN_LIMIT", 1024):
        for _ in range(20):
            private_observation.emit_terminal(target, "test", {})
    path = next(tmp_path.glob("status-join-*.jsonl"))
    rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
    assert rows[-1]["phase"] == "capture_limit" and rows[-1]["later_events_omitted"] is True
    assert path.stat().st_size <= 1024
    private_observation._PRIVATE_STATUS_JOIN_STATE.clear()


def test_selected_pending_join_preserves_move_decisions_and_records_gate(tmp_path):
    pair, name = "pair-b", "pending.bin"
    target = ModelFile.build_file_id(name, pair)
    outcomes = []
    for mode in ("disabled", "enabled", "failing", "unselected"):
        directory = tmp_path / mode
        directory.mkdir()
        selected = ModelFile.build_file_id(name, "pair-other") if mode == "unselected" else target
        env = {"SEEDSYNC_PRIVATE_TERMINAL_JOIN": "0" if mode == "disabled" else "1",
               "SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID": selected,
               "SEEDSYNC_PRIVATE_STATUS_JOIN_DIR": str(directory / "missing" if mode == "failing" else directory)}
        private_observation._PRIVATE_STATUS_JOIN_STATE.clear()
        controller = _UpdaterFixture()._make_v092_pending_completion_controller(path_pair_id=pair)
        controller._Controller__reconciled_remote_path_pair_ids.clear()
        builder = controller._Controller__model_builder
        builder.has_verified_complete_staging_remote_identity = MagicMock(
            wraps=builder.has_verified_complete_staging_remote_identity)
        builder.has_complete_local_coverage = MagicMock(wraps=builder.has_complete_local_coverage)
        order = []
        controller._reserve_move_attempt.side_effect = lambda *_: order.append("reserve") or True
        controller._Controller__move_from_staging.side_effect = lambda *_: (
            order.append("move") or controller.MoveFromStagingResult.COMPLETED)
        controller._record_download_completion.side_effect = lambda *_: order.append("complete")
        controller._release_move_attempt.side_effect = lambda *_: order.append("release")
        updater = ModelUpdater(controller)
        with patch.dict(os.environ, env), patch("controller.model_updater.ModelDiffUtil.diff_models", return_value=[]):
            updater.update()
            first_moves = controller._Controller__move_from_staging.call_count
            controller._Controller__reconciled_remote_path_pair_ids.add(pair)
            updater.update()
            outcomes.append((first_moves, controller._Controller__move_from_staging.call_count,
                             bool(controller._Controller__pending_completion_file_names), tuple(order),
                             builder.has_verified_complete_staging_remote_identity.call_count,
                             builder.has_complete_local_coverage.call_count))
        paths = list(directory.glob("status-join-*.jsonl"))
        if mode == "enabled":
            rows = [json.loads(line) for line in paths[0].read_text(encoding="utf-8").splitlines()]
            assert [row["sequence"] for row in rows] == list(range(len(rows)))
            reports = [row for row in rows if row["phase"] == "terminal_pending_outcome"]
            assert any(any(event["reason"] == "remote_scope_unreconciled" for event in row["events"])
                       for row in reports)
            assert any(any(event["reason"] == "staging_authorized" for event in row["events"])
                       for row in reports)
            assert any(any(event["reason"] == "move_completed" for event in row["events"])
                       for row in reports)
            assert pair not in json.dumps(reports) and name not in json.dumps(reports)
        elif mode == "unselected":
            rows = [json.loads(line) for path in paths for line in path.read_text(encoding="utf-8").splitlines()]
            assert not any(row.get("authority_visited") or row.get("move_visited") for row in rows
                           if row["phase"] == "terminal_pending_outcome")
    assert all(outcome == outcomes[0] for outcome in outcomes)
    assert outcomes[0][:4] == (0, 1, False, ("reserve", "move", "complete", "release"))
    private_observation._PRIVATE_STATUS_JOIN_STATE.clear()


def test_selected_pending_join_reports_no_build_without_visiting_gate(tmp_path):
    pair, name = "pair-a", "pending-root"
    target = ModelFile.build_file_id(name, pair)
    controller, _ = _UpdaterFixture()._make_progressive_update_controller(None, local_scan=None)
    controller._Controller__pending_completion_file_names = {(name, pair, None)}
    env = {"SEEDSYNC_PRIVATE_TERMINAL_JOIN": "1", "SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID": target,
           "SEEDSYNC_PRIVATE_STATUS_JOIN_DIR": str(tmp_path)}
    private_observation._PRIVATE_STATUS_JOIN_STATE.clear()
    with patch.dict(os.environ, env):
        ModelUpdater(controller).update()
        ModelUpdater(controller).update()
    rows = [json.loads(line) for path in tmp_path.glob("status-join-*.jsonl")
            for line in path.read_text(encoding="utf-8").splitlines()]
    reports = [row for row in rows if row["phase"] == "terminal_pending_outcome"]
    assert len(reports) == 1
    report = reports[0]
    assert report["pending_present"] is True
    assert report["full_build"] is False
    assert report["candidate_visited"] is False
    assert report["authority_visited"] is False
    assert report["move_visited"] is False
    private_observation._PRIVATE_STATUS_JOIN_STATE.clear()


def test_pending_join_deduplicates_and_reports_capture_limit(tmp_path):
    target = ModelFile.build_file_id("pending", "pair")
    controller, _ = _UpdaterFixture()._make_progressive_update_controller(None, local_scan=None)
    env = {"SEEDSYNC_PRIVATE_TERMINAL_JOIN": "1", "SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID": target,
           "SEEDSYNC_PRIVATE_STATUS_JOIN_DIR": str(tmp_path)}
    private_observation._PRIVATE_STATUS_JOIN_STATE.clear()
    with patch.dict(os.environ, env), patch.object(private_observation, "_PRIVATE_TERMINAL_JOIN_LIMIT", 1400):
        for poll in range(8):
            private_observation.emit_terminal(target, "pending_outcome",
                                                       {"poll": str(poll), "state": "unchanged"}, deduplicate=True)
        for value in range(30):
            private_observation.emit_terminal(target, "pending_outcome",
                                                       {"poll": str(value), "state": str(value)}, deduplicate=True)
    rows = [json.loads(line) for path in tmp_path.glob("status-join-*.jsonl")
            for line in path.read_text(encoding="utf-8").splitlines()]
    assert sum(row.get("state") == "unchanged" for row in rows) == 1
    assert rows[-1]["phase"] == "capture_limit"
    assert rows[-1]["later_events_omitted"] is True
    private_observation._PRIVATE_STATUS_JOIN_STATE.clear()


def test_selected_pending_join_records_diff_prepublication_deferral(tmp_path):
    from system.scanner import SystemFile
    pair, name = "pair-b", "pending.bin"
    target = ModelFile.build_file_id(name, pair)
    controller = _UpdaterFixture()._make_v092_pending_completion_controller(complete=False, path_pair_id=pair)
    controller._Controller__reconciled_remote_path_pair_ids.clear()
    local = SystemFile(name, 10, False, is_staging=True, mtime_ns=1)
    local.path_pair_id = pair
    controller._Controller__model_builder.set_local_files([local])
    controller._Controller__model_builder.request_rebuild()
    env = {"SEEDSYNC_PRIVATE_TERMINAL_JOIN": "1", "SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID": target,
           "SEEDSYNC_PRIVATE_STATUS_JOIN_DIR": str(tmp_path)}
    private_observation._PRIVATE_STATUS_JOIN_STATE.clear()
    with patch.dict(os.environ, env):
        ModelUpdater(controller).update()
    rows = [json.loads(line) for path in tmp_path.glob("status-join-*.jsonl")
            for line in path.read_text(encoding="utf-8").splitlines()]
    report = next(row for row in rows if row["phase"] == "terminal_pending_outcome")
    assert report["diff_visited"] is True
    assert report["authority_visited"] is True
    assert any(event["reason"] == "remote_scope_unreconciled" for event in report["events"])
    assert any(event["reason"] == "completion_authority_missing" for event in report["events"])
    assert report["move_visited"] is False
    controller._Controller__move_from_staging.assert_not_called()
    private_observation._PRIVATE_STATUS_JOIN_STATE.clear()
