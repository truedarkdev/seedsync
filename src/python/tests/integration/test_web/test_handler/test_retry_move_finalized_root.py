"""Exercise the normal Retry Move of an already-finalized, stopped folder."""

from datetime import datetime, timedelta
import os
from pathlib import Path
from threading import RLock
import time
from urllib.parse import urlencode
from unittest.mock import Mock, patch

import pytest

from controller import Controller
from controller.scan import LocalScanner, MultiPathLocalScanner, ScannerProcess
from lftp import Lftp
from model import Model, ModelFile
from tests.integration.test_web.test_handler import test_controller as controller_tests


@pytest.mark.skipif(os.name != "posix", reason="needs Linux no-follow directory inspection")
@pytest.mark.parametrize("case", [
    "empty-scaffold", "absent-scaffold", "expired-idle", "expired-unknown", "lost-census",
    "pending-child", "owner-during-inspection", "unrelated-owner", "staged-payload", "staged-link", "unknown-dir", "sidecar",
    "verified-staged", "mismatched-staged", "expired-command", "inspection-bound",
    "missing-final", "stale-final", "unreconciled-source",
])
def test_normal_retry_move_clears_only_proven_stale_folder_marker(case):
    fixture = controller_tests.TestControllerHandler()
    fixture.setUp()
    try:
        controller, _, app = fixture._build_real_authority_controller_composition()
        del controller.get_model_file_command_identities
        del controller.get_model_summary
        controller._Controller__model = Model()
        controller._Controller__model_lock = RLock()
        builder = controller._Controller__model_builder
        builder.set_base_logger(controller.logger)
        updater = controller._Controller__updater
        pair = "pair-a"
        name = "Already finalized"
        file_id = ModelFile.build_file_id(name, pair)
        sibling_id = ModelFile.build_file_id("Held sibling", pair)
        child_id = ModelFile.build_file_id(name + "/volume/one.bin", pair)
        paths = controller._Controller__path_pairs_by_id[pair]
        paths.enabled = True
        final_root = Path(fixture.temp_dir) / "finalized-root"
        remote_root = Path(fixture.temp_dir) / "source-root"
        stage_root = Path(fixture.temp_dir) / "stage-root"
        paths.local_path, paths.remote_path = str(final_root), str(remote_root)
        controller._Controller__path_pair_staging_paths[pair] = str(stage_root)
        final, remote, stage = (root / name for root in (final_root, remote_root, stage_root))
        for root in (final, remote):
            (root / "volume").mkdir(parents=True)
            (root.parent / "Held sibling").mkdir()
            (root.parent / "Held sibling" / "keep.bin").write_bytes(b"held sibling content")
            for leaf in ("one.bin", "two.bin"):
                path = root / "volume" / leaf
                path.write_bytes(leaf.encode())
                os.utime(path, ns=(1_700_000_000_000_000_000, 1_700_000_000_000_000_000))
        local_extra = final / "historical"
        local_extra.mkdir()
        (local_extra / "keep.bin").write_bytes(b"historic local-only content")
        if case == "absent-scaffold":
            stage_root.mkdir()
        else:
            (stage / "volume").mkdir(parents=True)
        if case in ("verified-staged", "mismatched-staged"):
            (final / "volume/one.bin").rename(stage / "volume/one.bin")

        def scanner(root, **kwargs):
            source = LocalScanner(str(root), use_temp_file=False, path_pair_id=pair, **kwargs)
            process = ScannerProcess(MultiPathLocalScanner([source]), interval_in_ms=0, verbose=False)
            fixture.addCleanup(process.close_queues)
            return process

        local = scanner(final_root, staging_path=str(stage_root))
        source = scanner(remote_root)
        controller._Controller__local_scan_process = local
        controller._Controller__remote_scan_process = source
        fixture.addCleanup(controller._Controller__shutdown_collision_compare_worker)
        persist = controller._Controller__persist
        count = Controller._Controller__MAX_MOVE_FAILURES
        persist.stopped_file_names.update({file_id, sibling_id})
        persist.downloaded_file_names.add(file_id)
        persist.downloaded_timestamps[file_id] = 1_767_225_600.0
        persist.move_failure_counts.update({file_id: count, sibling_id: count})
        builder.set_stopped_files(persist.stopped_file_names)
        builder.set_downloaded_files(persist.downloaded_file_names)
        builder.set_downloaded_timestamps(persist.downloaded_timestamps)
        builder.set_move_failed_files({file_id, sibling_id})

        backend = Lftp.__new__(Lftp)
        backend._Lftp__last_status_poll_healthy = True
        backend._Lftp__net_socket_buffer = ""
        backend._status_with_private_census = Mock(return_value=([], True, True))
        backend.queue = Mock()
        controller._Controller__lftp = backend
        controller._Controller__next_lftp_status_poll_at = datetime.now()
        source.run_loop()
        local.run_loop()
        updater.update()
        controller._Controller__lftp_status_future.result(timeout=3)
        for _ in range(5):
            updater.update()
        assert controller._has_current_complete_lftp_membership(controller._Controller__last_lftp_statuses)
        assert controller._Controller__lftp_idle_status_authoritative
        selected = controller._Controller__model.get_file(file_id)
        assert selected.state is ModelFile.State.MOVE_FAILED and selected.explicitly_stopped
        assert selected.complete_local_coverage and not builder.has_unresolved_staging_collision(file_id)
        assert len(tuple(builder.get_remote_source_root(file_id).iter_children())) == 1
        # A separate unreadable directory can leave pair-wide local authority
        # unavailable. The exact native final proof still has a complete roster.
        controller._Controller__reconciled_local_path_pair_ids.discard(pair)

        if case in ("expired-idle", "expired-unknown", "lost-census"):
            controller._Controller__lftp_status_cache_expires_at = datetime.now() - timedelta(seconds=1)
        if case == "expired-unknown":
            controller._Controller__lftp_idle_status_authoritative = False
        elif case == "lost-census":
            controller._Controller__private_status_census_snapshot = None
        elif case in ("pending-child", "unrelated-owner"):
            work = child_id if case == "pending-child" else ModelFile.build_file_id("Another root", pair)
            controller._Controller__pending_validation_file_ids.add(work)
        elif case == "staged-payload":
            (stage / "volume" / "new.bin").write_bytes(b"preserve staging")
        elif case == "mismatched-staged":
            os.utime(stage / "volume/one.bin", ns=(1_700_000_010_000_000_000,) * 2)
        elif case == "staged-link":
            (stage / "volume" / "link").symlink_to(final / "volume")
        elif case == "unknown-dir":
            (stage / "unknown").mkdir()
        elif case == "sidecar":
            (stage_root / (name + ".lftp-pget-status")).write_bytes(b"held sidecar")
        elif case == "missing-final":
            (final / "volume" / "one.bin").unlink()
        elif case == "stale-final":
            os.utime(final / "volume" / "one.bin", ns=(1_700_000_010_000_000_000,) * 2)
        elif case == "unreconciled-source":
            controller._Controller__reconciled_remote_path_pair_ids.discard(pair)
        elif case == "inspection-bound":
            controller._FINALIZED_RETRY_MAX_ENTRIES = 1

        def topology(root):
            rows = {}
            for path in (root, *sorted(root.rglob("*"))):
                info = path.lstat()
                rows[str(path)] = (info.st_ino, info.st_mode, info.st_size, info.st_mtime_ns, info.st_ctime_ns)
            return rows

        before = (topology(stage_root), topology(final_root))
        existing_time = persist.downloaded_timestamps[file_id]
        enqueue = controller.queue_command

        def drain(command):
            if case == "expired-command":
                command.retry_move_census_deadline = time.monotonic() - 0.1
            enqueue(command)
            controller._Controller__process_commands()

        controller.queue_command = drain
        if case == "owner-during-inspection":
            verify = controller._Controller__completed_root_retry_paths

            def inspect_and_add_owner(*args):
                proved = verify(*args)
                assert proved
                controller._Controller__pending_validation_file_ids.add(child_id)
                return proved

            controller._Controller__completed_root_retry_paths = inspect_and_add_owner
        with patch.object(controller, "_Controller__move_from_staging", wraps=controller._Controller__move_from_staging) as move:
            response = app.post("/server/command/retry_move/Already%20finalized?" + urlencode({"file_id": file_id}),
                                expect_errors=True)
            if case == "verified-staged":
                move.assert_called_once_with(name, pair)
            else:
                move.assert_not_called()
        success = case in ("empty-scaffold", "absent-scaffold", "expired-idle", "unrelated-owner", "verified-staged")
        assert (response.status_code, response.text) == ((200, "Move retry completed") if success else
                                                        (409, "Final move requires current collision-free coverage"))
        if case == "verified-staged":
            assert not stage.exists() and (final / "volume/one.bin").read_bytes() == b"one.bin"
            assert (final / "volume/two.bin").read_bytes() == b"two.bin"
            assert (local_extra / "keep.bin").read_bytes() == b"historic local-only content"
            assert file_id in persist.final_move_succeeded_file_names
        else:
            assert before == (topology(stage_root), topology(final_root))
            assert persist.downloaded_timestamps[file_id] == existing_time
            assert file_id not in persist.final_move_succeeded_file_names
        assert persist.stopped_file_names == {file_id, sibling_id}
        assert persist.move_failure_counts == ({sibling_id: count} if success else {file_id: count, sibling_id: count})
        assert file_id in persist.downloaded_file_names
        backend.queue.assert_not_called()
        if success:
            updater.update()
            current = controller._Controller__model.get_file(file_id)
            assert current.state is ModelFile.State.DOWNLOADED and current.explicitly_stopped
    finally:
        if "controller" in locals() and controller._Controller__lftp_executor is not None:
            controller._Controller__lftp_executor.shutdown(wait=True)
        fixture.tearDown()
        fixture.doCleanups()
