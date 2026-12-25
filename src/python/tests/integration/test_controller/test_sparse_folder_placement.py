"""Real scanner coverage and automatic placement for sparse directory downloads."""

from datetime import datetime
from threading import Event
import os
import shutil
import sys
import time
from unittest.mock import Mock, patch

import pytest

from common.path_pair import PathPair
from controller.command_completion import CompletionCustody
from controller.folder_storage import FolderStorageCheck
from controller.model_builder import ModelBuilder
from controller.queue_dispatch_registry import PendingQueueDispatch
from controller.scan.local_scanner import LocalScanner
from controller.scan.multi_path_active_scanner import MultiPathActiveScanner
from controller.scan.multi_path_scanner import MultiPathLocalScanner
from controller.scan.scanner_process import ScannerProcess
from lftp import Lftp
from model import ModelFile
from model.transfer import TransferKind, TransferPoll, TransferStatus
from tests.unittests.test_controller.test_independent_download_updates import _downloads
from tests.unittests.test_controller.test_private_copy_controller_isolation import _fixture_controller


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Linux placement")
def test_large_folder_finishes_across_fresh_scans_while_same_pair_progresses(tmp_path):
    with _downloads(tmp_path) as owner:
        base = tmp_path / "one"
        stage, remote, final = (base / role / "bulk" for role in ("stage", "remote", "final"))
        count = 2048
        remote.mkdir()
        for index in range(count):
            leaf = remote / f"{index:04d}.bin"
            leaf.write_bytes(index.to_bytes(4, "little"))
            os.utime(leaf, ns=(1_700_000_000_000_000_000,) * 2)
        local_scan = owner._Controller__local_scan_process
        remote_scan = owner._Controller__remote_scan_process
        remote_scan.run_loop()
        owner.runtime_turn.run()
        key, peer = (ModelFile.build_file_id(name, "one") for name in ("bulk", "peer"))
        published = owner._Controller__model.published_file
        assert published(key).remote_size == count * 4
        owner._Controller__lftp = Mock(spec=Lftp, last_status_poll_healthy=True)
        state = owner._lftp_status
        progress = []

        def good_poll():
            amount = len(progress) + 1
            row = TransferStatus(9, TransferKind.FOLDER_WORK, TransferStatus.State.RUNNING, "peer",
                                 str(base / "remote" / "peer"), str(base / "stage") + "/")
            row.path_pair_id = "one"
            row.total_transfer_state = TransferStatus.TransferState(amount, 100, amount, 10, 1)
            rows = [row]
            raw = (peer, "one", row.remote_path, row.local_path, row.type, row.state, row.job_correlation)
            state.accept_native(TransferPoll(rows, True, True, (raw,), True),
                                owner._Controller__progress_publication_epoch, f"poll-{amount}")
            return rows, True

        def turn():
            state.refresh_at()
            owner.runtime_turn.run()
            assert state.rows and state.rows[0].file_id == peer and owner._has_current_complete_lftp_membership(state.rows)
            progress.append(published(peer).transferred_size)

        owner._get_lftp_status_snapshot = good_poll
        turn()
        shutil.copytree(remote, stage)
        owner._pending_completions.add(("bulk", "one", "one"))
        local_scan.run_loop()
        first, release, finished = Event(), Event(), Event()
        checks, snapshots, reservations = [], [], []
        check = FolderStorageCheck.read
        capture = CompletionCustody.folder_storage_check
        reserve = ModelBuilder.has_complete_staging_folder_scan

        def held(request):
            checks.append(len(request.leaves))
            finished.clear()
            first.set()
            assert release.wait(12)
            result = check(request)
            finished.set()
            return result

        def snapshot(custody, *args, **kwargs):
            result = capture(custody, *args, **kwargs)
            snapshots.append(len(result.leaves) if result else None)
            return result

        def reservation(builder, name):
            if name == key:
                reservations.append(name)
            return reserve(builder, name)

        with patch.object(FolderStorageCheck, "read", held), \
                patch.object(CompletionCustody, "folder_storage_check", snapshot), \
                patch.object(ModelBuilder, "has_complete_staging_folder_scan", reservation):
            try:
                deadline = time.monotonic() + 12
                while not first.is_set() and time.monotonic() < deadline:
                    turn()
                    first.wait(.01)
                builder = owner._Controller__model_builder
                assert first.is_set() and checks == [count], (
                    snapshots, len(reservations), key in owner._pending_completions, published(key).state,
                    builder.has_complete_staging_folder_scan(key), builder.local_root_scan_proof_generation(key),
                    owner._completion_custody().root_ownership_clear(published(key)),
                )
                start = time.monotonic()
                before = len(snapshots), len(reservations)
                for _ in range(4):
                    turn()
                repeated = len(snapshots) - before[0], len(reservations) - before[1]
                assert not final.exists() and stage.is_dir()
                print("Held turns", time.monotonic() - start, "repeated walks", repeated, "progress", progress)
                history = owner._Controller__updater._ModelUpdater__retirement_history
                assert len(history.reserved_folders(owner, builder, {key})[key]) == count
                with patch.object(owner.scans, "unresolved", create=True, return_value=True) as denied:
                    assert not history.reserved_folders(owner, builder, {key})
                    denied.assert_called_once_with("one", "bulk")
                initial = local_scan.generation, remote_scan.generation
                generation = builder.local_root_scan_proof_generation(key)
                remote_token = owner.scan_authority.tokens["remote"]["one"]
                while len(checks) <= 4 and time.monotonic() < deadline:
                    prior = len(checks)
                    local_scan.force_scan("one")
                    remote_scan.force_scan("one")
                    local_scan.run_loop()
                    remote_scan.run_loop()
                    release.set()
                    assert finished.wait(3)
                    while len(checks) == prior and not final.exists() and time.monotonic() < deadline:
                        turn()
                        time.sleep(.005)
                    print("Scan", builder.local_root_scan_proof_generation(key), "poll", state.latest.poll,
                          "reads", len(checks), "Final", final.exists())
                    if final.exists():
                        break
                print("Physical reads", checks, "captures", snapshots, "progress", progress)
                assert local_scan.generation > initial[0] and remote_scan.generation > initial[1]
                assert generation is not None and builder.local_root_scan_proof_generation(key) > generation
                assert owner.scan_authority.tokens["remote"]["one"][1] > remote_token[1]
                assert state.latest.poll == f"poll-{len(progress)}"
                assert final.is_dir() and not stage.exists() and key not in owner._pending_completions
                assert published(peer).state == ModelFile.State.DOWNLOADING and progress == list(range(1, len(progress) + 1))
                assert repeated == (0, 0)
                assert checks == [count]
            finally:
                release.set()
        assert len(list(final.iterdir())) == count
        assert all((final / f"{index:04d}.bin").read_bytes() == index.to_bytes(4, "little") for index in range(count))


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
