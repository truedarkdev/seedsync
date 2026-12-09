"""Exercise the automatic child crash window with a fresh Linux process."""
import errno
import hashlib
import inspect
import json
import multiprocessing
import os
import sys
from pathlib import Path
from unittest.mock import patch

import pytest
from common.path_pair import PathPair
from controller import Controller, placement_publication, retirement_journal
from controller.controller_persist import ControllerPersist
from controller.scan import LocalScanner, MultiPathActiveScanner, MultiPathLocalScanner, ScannerProcess
from model import ModelFile
from tests.unittests.test_controller.test_private_copy_controller_isolation import _collision_controller, _fixture_controller


pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="requires Linux native rename and /proc descriptors")


CRASH_EXIT = 79
PAIR = "pair-a"
ROOT = "collision"
CHILD = "z-payload.bin"
CHILD_ID = ModelFile.build_file_id(ROOT + "/" + CHILD, PAIR)
ROOT_ID = ModelFile.build_file_id(ROOT, PAIR)


def _native_marker(sandbox):
    return sandbox / retirement_journal.native_marker_name(ROOT_ID, CHILD_ID)


def _inode_hash(path):
    info = path.stat()
    return [info.st_dev, info.st_ino, hashlib.sha256(path.read_bytes()).hexdigest()]


def _spawn_at_rename_boundary(sandbox, phase):
    # Nothing is inherited from the pytest process. All runtime objects are
    # created after this worker comes up in its own interpreter.
    controller, scanners, roots, staged_collision, final_collision, _, target, _ = _collision_controller(sandbox, PAIR)
    stage, remote, final = roots[PAIR]
    staged_parent, final_parent = stage / ROOT, final / ROOT
    remote_child = (remote / ROOT / "remaining.bin").rename(remote / ROOT / CHILD)
    staged_child = staged_parent / CHILD
    final_child = final_parent / CHILD
    source_rows = {}
    for directory in (staged_parent, remote / ROOT, final_parent):
        (directory / "untouched-dir").mkdir()
    for sibling in (staged_collision, final_collision):
        source_rows[str(sibling.relative_to(sandbox))] = _inode_hash(sibling)
    persist = controller._Controller__persist
    persist.move_failure_counts[target] = Controller._Controller__MAX_MOVE_FAILURES
    controller._Controller__model_builder.set_move_failed_files({target})
    persist.to_file(str(sandbox / "controller.persist"))
    for scanner in scanners:
        scanner.run_init()
        scanner.run_loop()
    controller.process()
    assert controller.is_path_pair_reconciled(PAIR)
    assert not staged_child.exists() and not final_child.exists()
    staged_child.write_bytes(remote_child.read_bytes())
    os.utime(staged_child, ns=(remote_child.stat().st_atime_ns, remote_child.stat().st_mtime_ns))
    expected = _inode_hash(staged_child)
    scanners[1].force_scan(PAIR)
    scanners[1].run_loop()
    native_sync = os.fsync

    native_write = retirement_journal.write
    native_sync_directory = retirement_journal.sync_directory
    marker = _native_marker(sandbox)

    def prove_and_exit(checkpoint, frames):
        moved = phase != "before_rename"
        assert staged_child.exists() is not moved
        assert final_child.exists() is moved
        assert _inode_hash(final_child if moved else staged_child) == expected
        assert (CHILD_ID in persist.downloaded_file_names) is (phase == "after_handoff")
        assert ROOT_ID not in persist.downloaded_file_names
        record = retirement_journal.read(str(marker))
        if phase == "after_handoff":
            assert record is None
        else:
            assert record is not None and record["version"] == 4
            assert record["phase"] == ("settled" if phase == "after_settled" else "intent")
        receipt = {
            "final": expected,
            "untouched": source_rows,
            "siblings": [staged_parent.joinpath("untouched-dir").stat().st_ino,
                         final_parent.joinpath("untouched-dir").stat().st_ino],
            "checkpoint": checkpoint,
            "journal_phase": record["phase"] if record is not None else None,
            "frames": frames[:20],
        }
        (sandbox / "crash-observation.json").write_text(json.dumps(receipt), encoding="utf-8")
        os._exit(CRASH_EXIT)

    def exit_after_durable_write(path, record):
        native_write(path, record)
        if record["version"] == 4 and (
                (phase == "before_rename" and record["phase"] == "intent") or
                (phase == "after_settled" and record["phase"] == "settled")):
            prove_and_exit(phase, [frame.function for frame in inspect.stack(context=0)])

    def exit_before_native_sync(descriptor):
        directory = Path(os.readlink(f"/proc/self/fd/{descriptor}"))
        if phase == "after_rename" and directory == final_parent and final_child.is_file():
            frames = [frame.function for frame in inspect.stack(context=0)]
            assert "_finalize_staging_child" in frames and "_try_publish_native_stage" in frames
            prove_and_exit(phase, frames)
        return native_sync(descriptor)

    def exit_after_handoff(path, **kwargs):
        native_sync_directory(path, **kwargs)
        if phase == "after_handoff" and path == str(sandbox) and CHILD_ID in persist.downloaded_file_names:
            assert not marker.exists()
            prove_and_exit(phase, [frame.function for frame in inspect.stack(context=0)])

    with patch.object(os, "fsync", side_effect=exit_before_native_sync), \
            patch.object(retirement_journal, "write", side_effect=exit_after_durable_write), \
            patch.object(retirement_journal, "sync_directory", side_effect=exit_after_handoff):
        controller.process()
    raise AssertionError("the exact native child never reached the crash boundary")


def _fresh_controller(sandbox):
    controller = _fixture_controller(sandbox)
    controller._Controller__persist = ControllerPersist.from_file(str(sandbox / "controller.persist"))
    controller._Controller__updater.sync_persist_to_all_builders()
    controller._Controller__startup_recovery_done = False
    controller._Controller__startup_recovered_path_pair_ids = set()
    stage, remote, final = (str(sandbox / location) for location in ("stage", "remote", "final"))
    controller._Controller__path_pairs_by_id = {PAIR: PathPair(remote, final, name=PAIR, id=PAIR)}
    controller._Controller__path_pair_staging_paths = {PAIR: stage}
    active = MultiPathActiveScanner({PAIR: stage}, use_temp_file=False)
    local = MultiPathLocalScanner([LocalScanner(final, False, staging_path=stage, path_pair_id=PAIR)])
    source = MultiPathLocalScanner([LocalScanner(remote, False, path_pair_id=PAIR)])
    scans = [ScannerProcess(scanner, 0, False) for scanner in (active, local, source)]
    controller._Controller__active_scanner = active
    controller._Controller__active_scan_process, controller._Controller__local_scan_process, \
        controller._Controller__remote_scan_process = scans
    controller._Controller__lftp.status.return_value = []
    return controller, scans


@pytest.mark.parametrize(("phase", "change"), [
    ("before_rename", None), ("after_rename", None), ("after_settled", None),
    ("after_handoff", None), ("after_rename", "final"), ("after_rename", "parent"),
    ("after_rename", "damage"), ("after_rename", "siblings"),
    ("after_rename", "inventory"),
])
def test_fresh_controller_recovers_only_the_exact_native_child(tmp_path, phase, change):
    spawned = multiprocessing.get_context("spawn").Process(target=_spawn_at_rename_boundary, args=(tmp_path, phase))
    spawned.start()
    try:
        spawned.join(8)
        assert spawned.exitcode == CRASH_EXIT
    finally:
        if spawned.is_alive():
            spawned.terminate()
            spawned.join(3)
    crash = json.loads((tmp_path / "crash-observation.json").read_text(encoding="utf-8"))
    assert crash["checkpoint"] == phase
    stage, final = tmp_path / "stage" / ROOT, tmp_path / "final" / ROOT
    staged_child, final_child = stage / CHILD, final / CHILD
    if phase == "before_rename":
        assert not final_child.exists() and _inode_hash(staged_child) == crash["final"]
    else:
        assert not staged_child.exists() and _inode_hash(final_child) == crash["final"]
    if change == "final":
        # Valid bytes with a different inode must not settle this receipt.
        copy = final / "fixture-replacement"
        copy.write_bytes(final_child.read_bytes())
        os.utime(copy, ns=(final_child.stat().st_atime_ns, final_child.stat().st_mtime_ns))
        os.replace(copy, final_child)
        assert _inode_hash(final_child)[1] != crash["final"][1]
        assert _inode_hash(final_child)[2] == crash["final"][2]
    elif change == "parent":
        old_parent = final.with_name("held-final-parent")
        final.rename(old_parent)
        final.mkdir()
        for entry in old_parent.iterdir():
            entry.rename(final / entry.name)
        assert _inode_hash(final_child) == crash["final"]
    elif change == "damage":
        _native_marker(tmp_path).write_text("invalid receipt")
    before_restart = _inode_hash(final_child if final_child.exists() else staged_child)
    controller, scans = _fresh_controller(tmp_path)
    persist = controller._Controller__persist
    if change == "siblings":
        sibling = ROOT + "/z-sibling.bin"
        sibling_id = ModelFile.build_file_id(sibling, PAIR)
        staged_sibling = tmp_path / "stage" / sibling
        final_sibling = tmp_path / "final" / sibling
        remote_sibling = tmp_path / "remote" / sibling
        remote_sibling.write_bytes(b"another ordinary child")
        staged_sibling.write_bytes(remote_sibling.read_bytes())
        os.utime(staged_sibling, ns=(remote_sibling.stat().st_atime_ns, remote_sibling.stat().st_mtime_ns))
        paths = controller._Controller__resolve_safe_final_move_paths(sibling, PAIR)
        binding = controller._Controller__native_child_binding(sibling, PAIR, paths)
        binding.prepare(str(staged_sibling), str(final_sibling), staged_sibling.stat())
        placement_publication.rename_no_replace(str(staged_sibling), str(final_sibling))
        replacement = final_sibling.with_suffix(".fixture")
        replacement.write_bytes(final_sibling.read_bytes())
        os.utime(replacement, ns=(final_sibling.stat().st_atime_ns, final_sibling.stat().st_mtime_ns))
        os.replace(replacement, final_sibling)
        sibling_final = _inode_hash(final_sibling)
    native_fsync = os.fsync
    relevant_parent_syncs = []

    def record_sync(descriptor):
        directory = os.readlink(f"/proc/self/fd/{descriptor}")
        if directory in (str(stage), str(final)):
            relevant_parent_syncs.append(directory)
        return native_fsync(descriptor)

    try:
        assert CHILD_ID not in persist.downloaded_file_names
        assert _native_marker(tmp_path).exists() is (phase != "after_handoff")
        with patch.object(os, "fsync", side_effect=record_sync):
            for scanner in scans:
                scanner.run_init()
                scanner.run_loop()
            if change == "inventory":
                with patch.object(retirement_journal, "native_pending_names", return_value=None):
                    controller.process()
                    assert not controller.is_path_pair_reconciled(PAIR)
                    assert CHILD_ID not in persist.downloaded_file_names
                    assert _native_marker(tmp_path).is_file() and not relevant_parent_syncs
                controller._Controller__native_child_inventory_due = 0.0
            for _ in range(3):
                controller.process()
                scans[1].run_loop()
        assert controller.is_path_pair_reconciled(PAIR)
        assert controller._Controller__startup_recovery_done
        assert not staged_child.exists() and _inode_hash(final_child) == before_restart
        assert all(_inode_hash(tmp_path / path) == identity for path, identity in crash["untouched"].items())
        assert [stage.joinpath("untouched-dir").stat().st_ino, final.joinpath("untouched-dir").stat().st_ino] == crash["siblings"]
        recovered = change in (None, "inventory", "siblings") and phase != "after_handoff"
        assert (CHILD_ID in persist.downloaded_file_names) is recovered
        assert ROOT_ID not in persist.downloaded_file_names
        assert (CHILD_ID in persist.final_move_succeeded_file_names) is recovered
        assert (set(relevant_parent_syncs) == {str(stage), str(final)}) is recovered
        assert _native_marker(tmp_path).exists() is (change in ("damage", "final", "parent"))
        published = controller._Controller__model.get_file(ROOT_ID)
        child = next(entry for entry in published.iter_children() if entry.name == CHILD)
        assert (child.state is ModelFile.State.DOWNLOADED) is (change in (None, "inventory"))
        if change == "siblings":
            assert sibling_id not in persist.downloaded_file_names
            assert _inode_hash(final_sibling) == sibling_final and not staged_sibling.exists()
            assert retirement_journal.read(binding.path)["phase"] == "intent"
        print(json.dumps({
            "phase": phase, "change": change,
            "fresh_model_state": child.state.name,
            "fresh_root_state": published.state.name,
            "native_final_still_exact": before_restart == crash["final"],
            "parent_syncs": len(relevant_parent_syncs),
            "child_downloaded_marker": CHILD_ID in persist.downloaded_file_names,
            "child_indexed_for_retirement_recovery": CHILD_ID in controller._Controller__model.get_file_ids(),
        }, sort_keys=True), flush=True)
    finally:
        controller.exit()
        for scanner in scans:
            scanner.close_queues()


@pytest.mark.parametrize("control", ["stop", "refresh", "unsupported", "foreign"])
def test_native_child_retirement_keeps_the_existing_publication_permit(tmp_path, control):
    controller, scans, roots, _, _, _, target, _ = _collision_controller(tmp_path, PAIR)
    stage, remote, final = roots[PAIR]
    staged_child = stage / ROOT / CHILD
    final_child = final / ROOT / CHILD
    remote_child = (remote / ROOT / "remaining.bin").rename(remote / ROOT / CHILD)
    persist = controller._Controller__persist
    persist.move_failure_counts[target] = Controller._Controller__MAX_MOVE_FAILURES
    controller._Controller__model_builder.set_move_failed_files({target})
    native_write = retirement_journal.write
    native_sync = retirement_journal.sync_directory

    def after_intent(path, record):
        native_write(path, record)
        if record["version"] != 4 or record["phase"] != "intent":
            return
        if control == "stop":
            controller.queue_command(Controller.Command(Controller.Command.Action.STOP, ROOT_ID))
        elif control == "refresh":
            controller.refresh_path_pairs(wait=False)
        elif control == "foreign":
            final_child.write_bytes(b"foreign file retained by no-replace")

    def directory_sync(path, **kwargs):
        if control == "unsupported" and path == str(tmp_path):
            raise OSError(errno.ENOTSUP, "fixture filesystem cannot sync the journal directory")
        native_sync(path, **kwargs)

    try:
        for scan in scans:
            scan.run_init()
            scan.run_loop()
        controller.process()
        staged_child.write_bytes(remote_child.read_bytes())
        os.utime(staged_child, ns=(remote_child.stat().st_atime_ns, remote_child.stat().st_mtime_ns))
        expected = _inode_hash(staged_child)
        scans[1].force_scan(PAIR)
        scans[1].run_loop()
        with patch.object(retirement_journal, "write", side_effect=after_intent), \
                patch.object(retirement_journal, "sync_directory", side_effect=directory_sync):
            controller.process()
        assert (CHILD_ID in persist.downloaded_file_names) is (control == "unsupported")
        if control == "unsupported":
            assert _inode_hash(final_child) == expected and not staged_child.exists()
        else:
            assert _inode_hash(staged_child) == expected
            if control == "foreign":
                assert final_child.read_bytes() == b"foreign file retained by no-replace"
            else:
                assert not final_child.exists()
        assert _native_marker(tmp_path).exists() is (control == "foreign")
    finally:
        controller.exit()
        for scan in scans:
            scan.close_queues()
