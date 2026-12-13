"""Concurrent scan batches must leave planned split-root merges with one owner."""

import shutil
import sys
import time
from unittest.mock import patch

import pytest

from controller import directory_merge, retirement_journal
from controller.model_updater import _AutomaticMoveBoundary, _ModelUpdateTimedModelLock
from model import ModelFile
from tests.integration.test_web.test_handler.test_native_child_retirement import PAIR, _inode_hash
from tests.unittests.test_controller.test_private_copy_controller_isolation import _collision_controller


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Linux placement")
def test_planned_merge_keeps_ownership_across_repeated_scanner_batches(tmp_path):
    controller, scanners, roots, *_ = _collision_controller(tmp_path, PAIR)
    stage, remote, final = (path / "split" for path in roots[PAIR])
    file_id = ModelFile.build_file_id("split", PAIR)
    owner = controller._Controller__native_children
    try:
        for folder in (stage, remote, final):
            (folder / "nested").mkdir(parents=True)
        (remote / "keep").write_bytes(b"already final")
        shutil.copy2(remote / "keep", final / "keep")
        kept = _inode_hash(final / "keep")
        leaves = ("nested/first", "nested/second")
        for name in leaves:
            (remote / name).write_bytes(name.encode())
        for scanner in scanners:
            scanner.run_init()
            scanner.run_loop()
        controller.process()
        for name in leaves:
            shutil.copy2(remote / name, stage / name)
        expected = [_inode_hash(stage / name) for name in leaves]

        def current():
            return next(row for row in controller.get_model_files() if row.file_id == file_id)

        selected = current()
        timed = _ModelUpdateTimedModelLock(controller._Controller__model_lock, None)
        with patch.object(directory_merge, "read_merge_preflight", wraps=directory_merge.read_merge_preflight) as read:
            observed = False
            stable = 0
            deadline = time.monotonic() + 10
            while stable < 2 and time.monotonic() < deadline:
                if not observed:
                    with controller._Controller__persist.state_transaction(), controller._Controller__work_state_lock, timed:
                        controller._Controller__pending_completion_file_names.add(("split", PAIR, selected.path_pair_name))
                        boundary = _AutomaticMoveBoundary(controller._Controller__updater, controller, timed, selected, None)
                        controller._Controller__move_from_staging("split", PAIR, automatic_move_boundary=boundary)
                controller.process()
                for scanner in scanners:
                    scanner.run_loop()
                planned = owner.merge_plan(PAIR, "split") is not None
                observed |= planned
                row = current()
                settled = (observed and not planned and not stage.exists() and not owner.snapshot()
                           and row.state == ModelFile.State.DOWNLOADED and not row.final_move_pending)
                stable = stable + 1 if settled else 0
                time.sleep(0.005)
            assert observed and stable == 2
            assert sum(call.args[0].source == str(stage) for call in read.call_args_list) == 1
        assert [_inode_hash(final / name) for name in leaves] == expected
        assert _inode_hash(final / "keep") == kept
        assert retirement_journal.native_pending_names(str(tmp_path / "settings.cfg")) == {}
    finally:
        controller.exit()
        for scanner in scanners:
            scanner.close_queues()
