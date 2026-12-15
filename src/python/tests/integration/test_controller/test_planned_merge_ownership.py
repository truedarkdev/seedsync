"""Repeated scans and unrelated roots must leave each planned merge with one owner."""

import os
import shutil
import sys
import time
from pathlib import Path
from threading import Event
from unittest.mock import patch

import pytest

from controller import directory_merge, retirement_journal
from controller.automatic_placement import _AutomaticMoveBoundary
from controller.update_timing import _ModelUpdateTimedModelLock
from model import ModelFile
from tests.integration.test_web.test_handler.test_native_child_retirement import PAIR, _inode_hash
from tests.unittests.test_controller.test_private_copy_controller_isolation import _collision_controller


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Linux placement")
@pytest.mark.parametrize("names", [("split",), ("split", "other")])
def test_planned_merge_keeps_ownership_across_repeated_scanner_batches(tmp_path, monkeypatch, names):
    controller, scanners, roots, *_ = _collision_controller(tmp_path, PAIR)
    staging, remote, final = roots[PAIR]
    owner = controller._Controller__native_children
    timed = _ModelUpdateTimedModelLock(controller._Controller__model_lock, None)
    held, release, expired = Event(), Event(), Event()
    leaves = ("nested/first", "nested/second")
    expected = {}
    fsync = os.fsync

    def hold_first(fd):
        if not held.is_set() and Path(os.readlink(f"/proc/self/fd/{fd}")) == final / "split" / "nested":
            held.set()
            if not release.wait(12):
                expired.set()
        return fsync(fd)

    def current(name):
        file_id = ModelFile.build_file_id(name, PAIR)
        return next(row for row in controller.get_model_files() if row.file_id == file_id)

    def start(name):
        for leaf in leaves:
            shutil.copy2(remote / name / leaf, staging / name / leaf)
            expected[name, leaf] = _inode_hash(staging / name / leaf)
        deadline = time.monotonic() + 6
        while not owner.merge_plan(PAIR, name) and (staging / name).exists() and time.monotonic() < deadline:
            row = current(name)
            with controller._Controller__persist.state_transaction(), controller._Controller__work_state_lock, timed:
                controller._pending_completions.add((name, PAIR, row.path_pair_name))
                boundary = _AutomaticMoveBoundary(controller._Controller__updater.completion_trace, controller, timed, row, None)
                controller.stage_execution.move_automatic(name, PAIR, boundary)
            controller.runtime_turn.run()
            time.sleep(.005)
        assert owner.merge_plan(PAIR, name) is not None

    try:
        for name in names:
            for folder in roots[PAIR]:
                (folder / name / "nested").mkdir(parents=True)
            (remote / name / "keep").write_bytes(b"already final")
            shutil.copy2(remote / name / "keep", final / name / "keep")
            expected[name, "keep"] = _inode_hash(final / name / "keep")
            for leaf in leaves:
                (remote / name / leaf).write_bytes((name + leaf).encode())
        for scanner in scanners:
            scanner.run_init()
            scanner.run_loop()
        controller.runtime_turn.run()
        with patch.object(directory_merge, "read_merge_preflight", wraps=directory_merge.read_merge_preflight) as read:
            if len(names) == 2:
                monkeypatch.setattr(os, "fsync", hold_first)
            start("split")
            if len(names) == 2:
                deadline = time.monotonic() + 6
                while not held.is_set() and time.monotonic() < deadline:
                    controller.runtime_turn.run()
                    time.sleep(.005)
                assert held.is_set()
                start("other")
            for name in reversed(names):
                deadline = time.monotonic() + 8
                stable = 0
                while stable < 2 and time.monotonic() < deadline:
                    controller.runtime_turn.run()
                    for scanner in scanners:
                        scanner.run_loop()
                    row = current(name)
                    settled = (not owner.merge_plan(PAIR, name) and not (staging / name).exists()
                               and row.state == ModelFile.State.DOWNLOADED and not row.final_move_pending)
                    stable = stable + 1 if settled else 0
                    time.sleep(.005)
                assert stable == 2 and not expired.is_set()
                assert sum(call.args[0].source == str(staging / name) for call in read.call_args_list) == 1
                for leaf in (*leaves, "keep"):
                    assert _inode_hash(final / name / leaf) == expected[name, leaf]
                release.set()
        assert not owner.snapshot()
        assert retirement_journal.native_pending_names(str(tmp_path / "settings.cfg")) == {}
    finally:
        release.set()
        controller.exit()
        for scanner in scanners:
            scanner.close_queues()
