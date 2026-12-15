"""Real scanner coverage and automatic placement for sparse directory downloads."""

from datetime import datetime
import os
import shutil
import sys
import time
from unittest.mock import patch

import pytest

from common.path_pair import PathPair
from controller.queue_dispatch_registry import PendingQueueDispatch
from controller.scan.local_scanner import LocalScanner
from controller.scan.multi_path_active_scanner import MultiPathActiveScanner
from controller.scan.multi_path_scanner import MultiPathLocalScanner
from controller.scan.scanner_process import ScannerProcess
from model import ModelFile
from tests.unittests.test_controller.test_private_copy_controller_isolation import _fixture_controller


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Linux placement")
@pytest.mark.parametrize("request_scan", ["manual", "pending_queue"])
def test_fresh_scan_placement_preserves_large_mixed_folder(tmp_path, request_scan):
    pair_id = "sparse-pair"
    name = "sparse-folder"
    file_id = ModelFile.build_file_id(name, pair_id)
    stage, remote, final = (tmp_path / path for path in ("stage", "remote", "final"))
    for root in (stage, remote, final):
        (root / name).mkdir(parents=True)
    missing = tuple(f"remote-{index:04d}" for index in range(1092, 1096))
    original_inodes = {}
    for index in range(1096):
        leaf = f"remote-{index:04d}"
        source = remote / name / leaf
        source.write_bytes(f"remote {index}".encode())
        os.utime(source, ns=(1_700_000_000_123_456_789,) * 2)
        if leaf not in missing:
            destination = final / name / leaf
            shutil.copy2(source, destination)
            original_inodes[leaf] = destination.stat().st_ino
    for index in range(1388):
        leaf = f"local-only-{index:04d}"
        destination = final / name / leaf
        destination.write_bytes(b"keep this local file")
        original_inodes[leaf] = destination.stat().st_ino

    controller = _fixture_controller(tmp_path)
    controller._Controller__path_pairs_by_id = {
        pair_id: PathPair(str(remote), str(final), name=pair_id, id=pair_id),
    }
    staging_paths = {pair_id: str(stage)}
    controller._Controller__path_pair_staging_paths = staging_paths
    active = MultiPathActiveScanner(staging_paths, use_temp_file=False)
    local = MultiPathLocalScanner([
        LocalScanner(str(final), False, staging_path=str(stage), path_pair_id=pair_id),
    ])
    remote_scan = MultiPathLocalScanner([
        LocalScanner(str(remote), False, path_pair_id=pair_id),
    ])
    scans = [ScannerProcess(scanner, 0, False) for scanner in (active, local, remote_scan)]
    controller._Controller__active_scanner = active
    controller._Controller__active_scan_process, controller._Controller__local_scan_process, \
        controller._Controller__remote_scan_process = scans
    controller._Controller__lftp.status.return_value = []
    builder = controller._Controller__model_builder
    try:
        for scanner in scans:
            scanner.run_init()
            scanner.run_loop()
        controller.runtime_turn.run()
        assert controller.scans.reconciled(pair_id)
        assert not builder.has_complete_local_coverage(file_id)
        assert builder.get_finalizable_staging_leaf_candidates() == ()

        staged_inodes = {}
        for leaf in missing:
            staged = stage / name / leaf
            shutil.copy2(remote / name / leaf, staged)
            os.utime(staged, ns=(1_700_000_000_000_000_000,) * 2)
            staged_inodes[leaf] = staged.stat().st_ino
        assert not builder.has_verified_complete_staging_remote_identity(file_id)
        assert builder.get_finalizable_staging_leaf_candidates() == ()

        local_process = scans[1]
        local_force = local_process.force_scan
        with patch.object(local_process, "force_scan", wraps=local_force) as requested:
            if request_scan == "pending_queue":
                pending = controller._Controller__pending_queues
                dispatch = PendingQueueDispatch(time.monotonic() - 3, name, pair_id, True, pending.next_sequence(file_id))
                assert pending.reserve(file_id, dispatch)
                assert pending.begin_submission(file_id, dispatch)
                controller._lftp_status.refresh_at(datetime.now())
                controller.runtime_turn.run()
                requested.assert_any_call(pair_id, caller="queue_rescan")
                assert pending.owns(file_id, dispatch)
                assert builder.get_finalizable_staging_leaf_candidates() == ()
            else:
                local_process.force_scan(pair_id)
            seen_scan_requests = requested.call_count
            local_process.run_loop()
            controller.runtime_turn.run()
            assert builder.has_complete_local_coverage(file_id)
            assert builder.has_verified_complete_staging_remote_identity(file_id)
            assert builder.get_finalizable_staging_leaf_candidates() == tuple((file_id, leaf) for leaf in missing)

            deadline = time.monotonic() + 12
            while time.monotonic() < deadline:
                # The worker is driven explicitly in this fixture. A placement
                # fence may request another scan before any inode changes.
                if requested.call_count != seen_scan_requests:
                    seen_scan_requests = requested.call_count
                    local_process.run_loop()
                controller.runtime_turn.run()
                if all((final / name / leaf).is_file() for leaf in missing):
                    break
                time.sleep(.005)

        for leaf, inode in staged_inodes.items():
            destination = final / name / leaf
            assert destination.stat().st_ino == inode
            assert destination.read_bytes() == (remote / name / leaf).read_bytes()
            assert not (stage / name / leaf).exists()
        if request_scan == "pending_queue":
            assert file_id not in pending
        assert len(list((final / name).iterdir())) == 2484
        assert {leaf: (final / name / leaf).stat().st_ino for leaf in original_inodes} == original_inodes
    finally:
        controller.exit()
        for scanner in scans:
            scanner.close_queues()
