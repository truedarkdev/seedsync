import json
import os
from pathlib import Path
import subprocess
import sys
from unittest.mock import MagicMock, patch

import pytest
import controller.model_updater as updater
from controller.pending_completion import PendingCompletions
from controller.root_move_retries import RootMoveRetries
from controller.scan import LocalScanner, MultiPathLocalScanner, MultiPathRemoteScanner, RemoteScanner, ScannerProcess
from model import ModelFile
from tests.private_capture_fixture import private_capture_paths, reset_private_capture
from controller import ModelBuilder
from system import SystemFile


def rows(directory):
    return [json.loads(line) for path in private_capture_paths(directory)
            for line in path.read_text(encoding="utf-8").splitlines()]


@pytest.mark.parametrize("kind", ["empty", "regular", "collision", "staging_only_dir"])
def test_root_retry_gate(tmp_path, kind):
    from controller import Controller
    from common.path_pair import PathPair
    from tests.unittests.test_controller.test_model_updater import TestModelUpdater
    from types import MethodType
    pair = "fixture-pair"
    target = ModelFile.build_file_id("root", pair)
    final, stage, remote, capture = (tmp_path / name for name in ("final", "stage", "remote", "capture"))
    for path in (final, stage, remote, capture):
        path.mkdir()
    (final / "root").mkdir()
    (stage / "root").mkdir(parents=True)
    (remote / "root").mkdir()
    (final / "root" / "child.bin").write_bytes(b"payload")
    (remote / "root" / "child.bin").write_bytes(b"payload")
    if kind == "staging_only_dir":
        (stage / "root" / "extra").mkdir()
    elif kind == "regular":
        (stage / "root" / "extra.bin").write_bytes(b"partial")
    elif kind == "collision":
        (stage / "root" / "child.bin").write_bytes(b"partial")

    scan_fs = Path(updater.__file__).resolve().parent.parent / "scan_fs.py"
    remote_bytes = subprocess.check_output([
        sys.executable, str(scan_fs), str(remote), "--stream", "--stream-batch-size", "64",
    ])
    local_scanner = MultiPathLocalScanner([
        LocalScanner(str(final), False, str(stage), path_pair_id=pair, path_pair_name=pair),
    ])
    local_process = ScannerProcess(local_scanner, 0, False)
    local_admitted = []
    original_local_pop = local_process.pop_results
    def pop_local(*args, **kwargs):
        result = original_local_pop(*args, **kwargs)
        local_admitted.extend(result)
        return result
    local_process.pop_results = pop_local

    fixture = TestModelUpdater("test_joint_noop_successor_records_fresh_pair_authority_tokens")
    controller = fixture._make_v092_pending_completion_controller(path_pair_id=pair)
    builder = controller._Controller__model_builder
    from system import SystemScanner
    from datetime import datetime, timedelta
    root_id = ModelFile.build_file_id("root", pair)
    remote_initial = SystemScanner(str(remote)).scan()
    remote_initial[0].path_pair_id = pair
    builder.set_remote_files(remote_initial)
    controller._Controller__model = builder.build_model()
    controller._Controller__persist.move_failure_counts = {root_id: 1}
    controller._pending_completions = PendingCompletions({("root", pair, pair)})
    controller._root_retries = RootMoveRetries(due={root_id: datetime.now() + timedelta(hours=1)})
    controller._has_active_collision_comparison = MagicMock(return_value=False)
    controller._Controller__path_pairs_by_id = {pair: PathPair(str(remote), str(final), name=pair, id=pair)}
    controller._Controller__path_pair_staging_paths = {pair: str(stage)}
    controller._Controller__reconciled_local_path_pair_ids = set()
    controller._Controller__reconciled_remote_path_pair_ids = {pair}
    controller._Controller__local_scan_process = local_process
    controller._model_file_page_record = Controller._model_file_page_record
    controller._model_file_progress_presentation = MethodType(Controller._model_file_progress_presentation, controller)
    controller._model_file_page_record_with_overlay = MethodType(Controller._model_file_page_record_with_overlay, controller)
    env = {
        "SEEDSYNC_PRIVATE_TERMINAL_JOIN": "1",
        "SEEDSYNC_PRIVATE_STATUS_JOIN_DIR": str(capture),
        "SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID": target,
    }
    reset_private_capture()
    remote_process = None
    stream_calls = []
    try:
        with patch("controller.scan.remote_scanner.Sshcp") as ssh, patch.dict(os.environ, env):
            ssh.return_value.shell.return_value = b""

            def shell_stream(command, on_chunk, *, retain_output=True):
                assert "--stream" in command
                assert "--stream-batch-size 64" in command
                assert retain_output is False
                stream_calls.append(command)
                for offset in range(0, len(remote_bytes), 37):
                    on_chunk(remote_bytes[offset:offset + 37])
                return b""

            ssh.return_value.shell_stream = shell_stream
            remote_scanner = RemoteScanner("fixture", "fixture", None, 22, str(remote), str(scan_fs), "/tmp/scan_fs.py",
                                           path_pair_id=pair, path_pair_name=pair)
            remote_scanner._RemoteScanner__first_run = False
            remote_process = ScannerProcess(MultiPathRemoteScanner([remote_scanner]), 0, False)
            remote_admitted = []
            original_remote_pop = remote_process.pop_results
            def pop_remote(*args, **kwargs):
                result = original_remote_pop(*args, **kwargs)
                remote_admitted.extend(result)
                return result
            remote_process.pop_results = pop_remote
            controller._Controller__remote_scan_process = remote_process
            local_process.run_init()
            remote_process.run_init()
            local_process._ScannerProcess__run_inline_scan()
            remote_process._ScannerProcess__run_inline_scan()
            assert local_process.has_pending_results()
            assert remote_process.has_pending_results()
            builder.request_rebuild()
            updater.ModelUpdater(controller).update()
            assert len(stream_calls) == 1
    finally:
        local_process.close_queues()
        if remote_process is not None:
            remote_process.close_queues()

    records = rows(capture)
    selected = [r for r in records if r.get("phase") in ("terminal_pending_outcome", "terminal_effective_build", "terminal_effective_after")]
    root = controller._Controller__model.get_file(root_id)
    child = next(child for child in root.iter_children() if child.name == "child.bin")
    if kind == "empty":
        assert child.local_size == 7
        assert controller._Controller__persist.move_failure_counts[root_id] == 1
    elif kind in ("regular", "staging_only_dir"):
        assert child.local_size is None
        assert any(r.get("phase") == "terminal_pending_outcome" and r.get("diff_visited")
                   for r in selected), selected
    else:
        assert root.state == ModelFile.State.MOVE_FAILED
    controller._Controller__move_from_staging.assert_not_called()
    assert any(r.get("phase") == "terminal_pending_outcome" and r.get("full_build") for r in selected), selected


def test_candidate_origin_requires_final_leaf_provenance_and_no_sidecar():
    check = ModelBuilder._ModelBuilder__has_staging_ambiguity_descendant
    root = SystemFile("root", 7, True, has_staging_origin=True)
    leaf = SystemFile("child.bin", 7, False)
    root.add_child(leaf)
    assert check(root, candidate_final_provenance=True)
    leaf.has_staging_origin = False
    assert not check(root, candidate_final_provenance=True)
    leaf.status_sidecar_ready = True
    assert check(root, candidate_final_provenance=True)


def test_candidate_origin_preserves_cached_collision_and_incomplete_coverage(tmp_path):
    final, stage, remote = (tmp_path / name for name in ("final", "stage", "remote"))
    for base in (final, stage, remote):
        (base / "root").mkdir(parents=True)
    for base in (final, remote):
        (base / "root" / "child.bin").write_bytes(b"payload")
    (stage / "root" / "child.bin").write_bytes(b"partial")
    local = LocalScanner(str(final), False, str(stage)).scan()
    remote_files = __import__("system", fromlist=["SystemScanner"]).SystemScanner(str(remote)).scan()
    root_id = "root"
    builder = ModelBuilder()
    builder.set_local_files(local)
    builder.set_remote_files(remote_files)
    candidate = builder.build_model()
    assert builder.get_unresolved_staging_collision_file_ids() == {root_id}
    assert candidate._model_builder_candidate_local_source_origins[root_id] == "staging"
    (remote / "root" / "missing.bin").write_bytes(b"missing")
    builder.set_remote_files(__import__("system", fromlist=["SystemScanner"]).SystemScanner(str(remote)).scan())
    candidate = builder.build_model()
    assert candidate.get_file(root_id).complete_local_coverage is False
    assert candidate._model_builder_candidate_local_source_origins[root_id] == "staging"
