"""Exercise the automatic child crash window with a fresh Linux process."""
from concurrent.futures import ThreadPoolExecutor, TimeoutError
from copy import copy
import errno
import hashlib
import inspect
import json
import multiprocessing
import os
import shutil
import sys
import time
from pathlib import Path
from threading import Event, Thread, current_thread, get_ident
from urllib.parse import quote, urlencode
from unittest.mock import patch

from contextlib import contextmanager, nullcontext

import pytest
from webob import Request
from webtest import TestApp as WebTestApp
from common.path_pair import PathPair
from controller import Controller, placement_publication, retirement_journal
from controller.command_completion import CommandCompletions
from controller.controller_persist import ControllerPersist
from controller.model_updater import _PendingCompletionPublication
from controller.model_summary import model_record_visible_state
from controller.native_child_placement import NativeChildPlacement, NativeChildScope
from controller.scan import LocalScanner, MultiPathActiveScanner, MultiPathLocalScanner, ScannerProcess
from controller.startup_resume import SavedFolderRequest, SavedFolderSource, StartupRecovery
from model import ActiveProgressOverlay, ModelFile
from tests.integration.test_web.test_handler import test_controller as web_fixtures
from tests.integration.test_web.test_handler.test_retry_move_finalized_root import _settle_request
from tests.unittests.test_controller.test_private_copy_controller_isolation import (
    _collision_controller, _fixture_controller, _status,
)
from web import WebAppBuilder
from web.handler.controller import ControllerHandler
from tests.pending_completion_fixture import seed_completion_progress


pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="requires Linux native rename and /proc descriptors")


CRASH_EXIT = 79
SAVED_INTENT_BEFORE_REVOCATION = ("before-saved-settle", "after-saved-settle", "before-revoke")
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


def test_native_child_requires_a_settlement_owner_before_writing_an_intent(tmp_path):
    controller, scans, roots, _, _, _, _, _ = _collision_controller(tmp_path, PAIR)
    stage, remote, final = roots[PAIR]
    source = stage / ROOT / CHILD
    destination = final / ROOT / CHILD
    remote_file = (remote / ROOT / "remaining.bin").rename(remote / ROOT / CHILD)
    marker = _native_marker(tmp_path)
    try:
        for scanner in scans:
            scanner.run_init()
            scanner.run_loop()
        controller.process()
        assert controller.scans.reconciled(PAIR)
        shutil.copy2(remote_file, source)
        expected = _inode_hash(source)

        with patch.object(controller.placement_continuity, "copies", None):
            result = controller._finalize_staging_child(ROOT, CHILD, PAIR)
            assert result is Controller.MoveFromStagingResult.DEFERRED
            assert _inode_hash(source) == expected
            assert not destination.exists() and not marker.exists()
            assert CHILD_ID not in controller._Controller__persist.final_move_succeeded_file_names

        assert controller._finalize_staging_child(ROOT, CHILD, PAIR) is Controller.MoveFromStagingResult.DEFERRED
        owner = controller._Controller__native_children
        assert owner.find(CHILD_ID) is not None
        deadline = time.monotonic() + 3
        while owner.find(CHILD_ID) is not None and time.monotonic() < deadline:
            controller.process()
            time.sleep(0.005)
        assert owner.find(CHILD_ID) is None
        assert _inode_hash(destination) == expected
        assert not source.exists() and not marker.exists()
        assert CHILD_ID in controller._Controller__persist.final_move_succeeded_file_names
    finally:
        controller.exit()
        for scanner in scans:
            scanner.close_queues()


def test_native_child_preparation_bounds_ready_unharvested_parent_descriptors(tmp_path):
    controller, scans, roots, _, _, _, _, _ = _collision_controller(tmp_path, PAIR)
    stage, remote, final = roots[PAIR]
    folders = ("first-child-root", "second-child-root", "third-child-root")
    child = "fixture.bin"
    for folder in folders:
        (stage / folder).mkdir()
        (remote / folder).mkdir()
        (final / folder).mkdir()
        (remote / folder / child).write_bytes(folder.encode("ascii"))
    try:
        for scanner in scans:
            scanner.run_init()
            scanner.run_loop()
        controller.process()
        assert controller.scans.reconciled(PAIR)
        recovery = controller._Controller__native_children
        for folder in folders[:2]:
            source = stage / folder / child
            remote_leaf = remote / folder / child
            source.write_bytes(remote_leaf.read_bytes())
            os.utime(source, ns=(remote_leaf.stat().st_atime_ns, remote_leaf.stat().st_mtime_ns))
            assert controller._finalize_staging_child(folder, child, PAIR) is Controller.MoveFromStagingResult.DEFERRED
            file_id = ModelFile.build_file_id(folder + "/" + child, PAIR)
            owner = recovery.find(file_id).placement
            deadline = time.monotonic() + 2
            while not owner._preparation.done() and time.monotonic() < deadline:
                time.sleep(0.005)
            assert owner._preparation.result(timeout=0).record["phase"] == "intent"
            assert owner.has_rename_to_commit() and source.is_file() and not (final / folder / child).exists()

        third = folders[2]
        source = stage / third / child
        source.write_bytes((remote / third / child).read_bytes())
        assert controller._finalize_staging_child(third, child, PAIR) is Controller.MoveFromStagingResult.DEFERRED
        third_id = ModelFile.build_file_id(third + "/" + child, PAIR)
        assert len(recovery.snapshot()) == 2 and recovery.find(third_id) is None
        assert source.is_file() and not (final / third / child).exists()
        marker = retirement_journal.native_marker_name(ModelFile.build_file_id(third, PAIR), third_id)
        assert not (tmp_path / marker).exists()
    finally:
        controller.exit()
        for scanner in scans:
            scanner.close_queues()


@pytest.fixture
def native_web():
    """Each manual HTTP fixture must release its temporary root and logging handler."""
    web = web_fixtures.TestControllerHandler()
    try:
        web.setUp()
        try:
            yield web
        finally:
            web.tearDown()
    finally:
        web.doCleanups()


@pytest.mark.parametrize(("peer_pair", "control"), [
    (PAIR, "normal"), ("pair-b", "normal"), (PAIR, "stop-delete"), ("pair-b", "refresh"),
    (PAIR, "rename-error"), ("pair-b", "alias"), (PAIR, "shutdown"), ("pair-b", "hardlink"),
    ("pair-b", "late-hardlink"),
], ids=["same-pair", "cross-pair", "stop-delete", "refresh", "rename-error", "alias", "shutdown", "hardlink",
        "late-hardlink"])
def test_held_prepared_native_child_rename_releases_disjoint_work(tmp_path, peer_pair, control, native_web):
    controller, scans, roots, _, _, _, target_id, peer_id = _collision_controller(
        tmp_path, peer_pair, shared_final=control == "alias",
    )
    stage, remote, final = roots[PAIR]
    peer_stage, peer_remote, peer_final = roots[peer_pair]
    staged_child, final_child = stage / ROOT / CHILD, final / ROOT / CHILD
    remote_child = (remote / ROOT / "remaining.bin").rename(remote / ROOT / CHILD)
    next_name = "next-peer"
    (peer_remote / next_name).mkdir()
    (peer_remote / next_name / "payload.bin").write_bytes(b"next transfer")
    next_id = ModelFile.build_file_id(next_name, peer_pair)
    peer_payload = peer_stage / "peer" / "payload.bin"
    linked_source = peer_stage / "other-name.bin"
    other_parent = "other-placement"
    other_id = ModelFile.build_file_id(other_parent + "/part.bin", peer_pair)
    for root in (peer_stage, peer_remote, peer_final):
        (root / other_parent).mkdir()
    other_remote, other_stage, other_final = (root / other_parent / "part.bin"
                                            for root in (peer_remote, peer_stage, peer_final))
    other_remote.write_bytes(b"independent completed child")
    (other_remote.parent / "not-yet.bin").write_bytes(b"still remote")

    persist = controller._Controller__persist
    persist.move_failure_counts[target_id] = Controller._Controller__MAX_MOVE_FAILURES
    controller._Controller__model_builder.set_move_failed_files({target_id})
    fixture = native_web
    web = WebAppBuilder(fixture.context, controller, fixture.auto_queue_persist, fixture.auth_store)
    web.controller_handler = ControllerHandler(controller, local_path=str(tmp_path))
    wsgi = web.build()
    headers = {"HTTP_AUTHORIZATION": "Bearer " + fixture.integration_admin_secret}

    def command(action, name, file_id):
        app = WebTestApp(wsgi, extra_environ=headers)
        url = f"/server/command/{action}/{name}?{urlencode({'file_id': file_id})}"
        return app.delete(url, expect_errors=True) if action == "delete_local" else app.post(url, expect_errors=True)

    def peer_bytes():
        return controller.get_model_root_updates(peer_pair, [peer_id])["records"][0]["transferred_size"]

    def publish_peer_bytes(size):
        peer_payload.write_bytes(b"x" * size)
        controller._Controller__lftp.status.return_value = [_status(2, peer_pair, size)]
        controller._lftp_status.next_poll_at = None

    entered, release, queue_ingress, renamed = Event(), Event(), Event(), Event()
    late_link_refused = Event()
    timestamps = {}
    anchored_parents = []
    controller_closed = False
    native_rename = placement_publication.rename_no_replace
    source_current = retirement_journal.NativeRenameBinding.source_current
    queue_command = controller.queue_command

    def held_rename(source, destination):
        selected = os.path.realpath(destination) == str(final_child)
        if selected:
            assert _inode_hash(staged_child) == expected and not final_child.exists()
            assert retirement_journal.read(str(_native_marker(tmp_path)))["phase"] == "intent"
            if control == "late-hardlink":
                assert late_link_refused.is_set()
                assert current_thread().name == "SeedSyncNativeChild"
                assert controller._Controller__child_retries.failures(CHILD_ID) == 0
                assert _inode_hash(linked_source) == expected
                assert staged_child.stat().st_nlink == linked_source.stat().st_nlink == 2
            anchored_parents.extend((os.path.dirname(source), os.path.dirname(destination)))
            timestamps["rename_start"] = time.monotonic()
            entered.set()
            assert release.wait(7), "prepared child rename barrier expired"
            timestamps["rename_release"] = time.monotonic()
            if control == "rename-error":
                raise OSError(errno.EIO, "fixture rejected the native rename")
        result = native_rename(source, destination)
        if selected:
            renamed.set()
        return result

    def held_source_recheck(binding, record, source, destination, expected_source, **kwargs):
        if control == "late-hardlink" and kwargs.get("require_single_link") and binding.source == str(staged_child):
            assert _inode_hash(staged_child) == expected and staged_child.stat().st_nlink == 1
            entered.set()
            assert release.wait(7), "native source recheck barrier expired"
            assert retirement_journal.read(str(_native_marker(tmp_path)))["phase"] == "intent"
            try:
                return source_current(binding, record, source, destination, expected_source, **kwargs)
            except retirement_journal.NativeRenameHasMultipleLinks:
                late_link_refused.set()
                raise
        return source_current(binding, record, source, destination, expected_source, **kwargs)

    def capture_queue(command):
        if command.filename == next_id:
            timestamps["queue_ingress"] = time.monotonic()
            queue_ingress.set()
        return queue_command(command)

    def run_until_rename():
        deadline = time.monotonic() + 4
        while not entered.is_set() and time.monotonic() < deadline:
            controller.process()
            time.sleep(0.005)

    try:
        for scan in scans:
            scan.run_init()
            scan.run_loop()
        controller.process()
        assert all(controller.scans.reconciled(pair) for pair in roots)
        with ThreadPoolExecutor(max_workers=1) as processing, ThreadPoolExecutor(max_workers=1) as http:
            assert _settle_request(http.submit(command, "queue", "peer", peer_id), controller.process).status_code == 200
            peer_payload.parent.mkdir(exist_ok=True)
            publish_peer_bytes(20)
            deadline = time.monotonic() + 2
            while peer_bytes() != 20 and time.monotonic() < deadline:
                controller.process()
            assert peer_bytes() == 20
            staged_child.write_bytes(remote_child.read_bytes())
            remote_stat = remote_child.stat()
            os.utime(staged_child, ns=(remote_stat.st_atime_ns, remote_stat.st_mtime_ns))
            expected = _inode_hash(staged_child)
            if control == "hardlink":
                assert roots[PAIR][0] != roots[peer_pair][0] and roots[PAIR][2] != roots[peer_pair][2]
                os.link(staged_child, linked_source)
                assert _inode_hash(linked_source) == expected
                assert staged_child.stat().st_nlink == linked_source.stat().st_nlink == 2
            scans[1].force_scan(PAIR)
            scans[1].run_loop()
            with patch.object(placement_publication, "rename_no_replace", side_effect=held_rename), \
                    patch.object(retirement_journal.NativeRenameBinding, "source_current", held_source_recheck), \
                    patch.object(controller, "queue_command", side_effect=capture_queue):
                turn = processing.submit(run_until_rename)
                queue = None
                try:
                    assert entered.wait(4)
                    queue = http.submit(command, "queue", next_name, next_id)
                    assert queue_ingress.wait(1)
                    publish_peer_bytes(50)
                    try:
                        turn.result(timeout=0.35)
                    except TimeoutError:
                        held = []
                        for label, mutex in (
                            ("work_state", controller._Controller__work_state_lock),
                            ("model", controller._Controller__model_lock),
                            ("persist", persist._ControllerPersist__lock),
                            ("refresh", controller._path_pair_refresh.lock),
                            ("command_flow", controller._Controller__command_flow_lock),
                            ("command_queue", controller._Controller__command_queue.mutex),
                            ("scanner", scans[1].root_scan_admission_lock),
                        ):
                            if mutex.acquire(blocking=False):
                                mutex.release()
                            else:
                                held.append(label)
                        print(f"held rename {peer_pair} {control}: locks={held} "
                              f"ingress_ms={(time.monotonic()-timestamps['queue_ingress'])*1000:.1f} "
                              f"queue_done={queue.done()} bytes={peer_bytes() if 'model' not in held else None} "
                              f"stage={peer_payload.stat().st_size}", flush=True)
                        pytest.fail("The prepared native Final rename pinned ControllerJob")
                    if control in ("alias", "hardlink"):
                        conflicting = ModelFile(ROOT if control == "alias" else linked_source.name, control == "alias")
                        conflicting.path_pair_id = peer_pair
                        assert controller.native_recovery.blocks_file(conflicting)
                    if control == "alias":
                        assert controller._Controller__native_children.overlaps(
                            str(peer_stage / ROOT / CHILD), str(peer_final / ROOT / CHILD),
                        )
                    if control == "hardlink":
                        assert controller._Controller__native_children.overlaps(
                            str(linked_source), str(peer_final / linked_source.name),
                        )
                        assert _inode_hash(linked_source) == _inode_hash(staged_child) == expected
                    assert _settle_request(queue, controller.process).status_code == 200
                    queue_elapsed = time.monotonic() - timestamps["queue_ingress"]
                    for mutex in (controller._Controller__work_state_lock, controller._Controller__model_lock,
                                  persist._ControllerPersist__lock, controller._path_pair_refresh.lock,
                                  controller._Controller__command_flow_lock, controller._Controller__command_queue.mutex):
                        assert mutex.acquire(blocking=False), "a held rename retained a shared lock"
                        mutex.release()
                    published = []
                    for target in (50, 75):
                        publish_peer_bytes(target)
                        deadline = time.monotonic() + 1
                        while peer_bytes() != target and time.monotonic() < deadline:
                            controller.process()
                        assert peer_bytes() == target
                        published.append(round((time.monotonic() - timestamps["queue_ingress"]) * 1000, 1))

                    other_stage.write_bytes(other_remote.read_bytes())
                    os.utime(other_stage, ns=(other_remote.stat().st_atime_ns, other_remote.stat().st_mtime_ns))
                    other_expected = _inode_hash(other_stage)
                    scans[1].force_scan(peer_pair)
                    scans[1].run_loop()
                    deadline = time.monotonic() + 2
                    while other_id not in persist.final_move_succeeded_file_names and time.monotonic() < deadline:
                        controller.process()
                        time.sleep(0.005)
                    assert other_id in persist.final_move_succeeded_file_names
                    assert not other_stage.exists() and _inode_hash(other_final) == other_expected
                    if control == "stop-delete":
                        for action in ("delete_local", "queue"):
                            response = _settle_request(http.submit(command, action, ROOT, target_id), controller.process)
                            assert response.status_code == 409
                            assert "awaiting durable settlement" in response.text
                        controller._pending_completions.add((ROOT, PAIR, PAIR))
                        seed_completion_progress(controller, target_id, publications=_PendingCompletionPublication(
                            ActiveProgressOverlay(100, 100, None, None), (3, "MIRROR"),
                        ))
                        assert _settle_request(http.submit(command, "stop", ROOT, target_id), controller.process).status_code == 200
                        assert controller._Controller__is_explicitly_stopped(ROOT, PAIR)
                    elif control == "refresh":
                        generation = controller._path_pair_refresh.generation
                        controller.path_refresh.refresh(wait=False)
                        controller.process()
                        assert controller._path_pair_refresh.generation == generation
                        assert not controller._path_pair_refresh.requested
                        assert not controller._path_pair_refresh.deferred.done()
                    assert not release.is_set()
                    assert _inode_hash(staged_child) == expected and not final_child.exists()
                    print(f"held rename green {peer_pair} {control}: queue_ms={queue_elapsed*1000:.1f} "
                          f"published_ms={published} independent_final=True", flush=True)
                    if control == "shutdown":
                        processing.submit(controller.exit).result(timeout=3)
                        controller_closed = True
                        assert not release.is_set() and all(os.path.isdir(path) for path in anchored_parents)
                    elif control == "late-hardlink":
                        os.link(staged_child, linked_source)
                        assert not renamed.is_set() and _inode_hash(linked_source) == expected
                finally:
                    release.set()
                    turn.result(timeout=2)
                    if queue is not None and not queue.done():
                        _settle_request(queue, controller.process)
            if controller_closed:
                assert renamed.wait(2)
                deadline = time.monotonic() + 2
                while any(os.path.exists(path) for path in anchored_parents) and time.monotonic() < deadline:
                    time.sleep(0.005)
                assert not any(os.path.exists(path) for path in anchored_parents)
                assert not staged_child.exists() and _inode_hash(final_child) == expected
                assert CHILD_ID not in persist.downloaded_file_names
                assert retirement_journal.read(str(_native_marker(tmp_path)))["phase"] == "intent"
                return
            deadline = time.monotonic() + 3
            with patch.object(controller.path_refresh, "replace", return_value=None), \
                    patch.object(placement_publication, "rename_no_replace", side_effect=held_rename):
                while (controller._Controller__native_children.find(CHILD_ID) is not None or
                       control == "late-hardlink" and not final_child.exists()) and time.monotonic() < deadline:
                    controller.process()
                    scans[1].run_loop()
                    time.sleep(0.005)
            assert controller._Controller__native_children.find(CHILD_ID) is None
            if control == "rename-error":
                assert _inode_hash(staged_child) == expected and not final_child.exists()
            else:
                assert not staged_child.exists() and _inode_hash(final_child) == expected
            assert (CHILD_ID in persist.downloaded_file_names) is (control in ("normal", "alias", "hardlink", "late-hardlink"))
            if control == "late-hardlink":
                assert late_link_refused.is_set() and renamed.is_set()
            if control in ("hardlink", "late-hardlink"):
                assert _inode_hash(linked_source) == expected
                assert final_child.stat().st_nlink == linked_source.stat().st_nlink == 2
            if control == "refresh":
                assert controller._path_pair_refresh.completed == generation + 1
    finally:
        release.set()
        if not controller_closed:
            controller.exit()
        for scan in scans:
            scan.close_queues()


@pytest.mark.parametrize(("peer_pair", "control"), [
    (PAIR, "normal"), ("pair-b", "normal"), (PAIR, "eio"),
    (PAIR, "submission"), (PAIR, "post-rename-stop"), (PAIR, "post-rename-refresh"), (PAIR, "replacement"),
    (PAIR, "intent-file"), ("pair-b", "intent-config"), (PAIR, "stage-capability"), ("pair-b", "final-capability"),
    (PAIR, "publication-stat"), ("pair-b", "publication-stat"),
    (PAIR, "publication-stat-stop"), (PAIR, "publication-stat-refresh"), (PAIR, "publication-stat-replacement"),
    (PAIR, "publication-handoff-stop"), (PAIR, "publication-handoff-refresh"),
    (PAIR, "publication-effects-submission"), (PAIR, "handoff-config-sync-retry"),
])
def test_held_native_child_final_sync_keeps_authenticated_queue_stream_and_placement_live(tmp_path, peer_pair, control, native_web):
    controller, scans, roots, collided, retained, _, target_id, peer_id = _collision_controller(tmp_path, peer_pair)
    stage, remote, final = roots[PAIR]
    peer_stage, peer_remote, peer_final = roots[peer_pair]
    staged_child, final_child = stage / ROOT / CHILD, final / ROOT / CHILD
    remote_child = (remote / ROOT / "remaining.bin").rename(remote / ROOT / CHILD)
    peer_folder = "other-placement"
    (peer_remote / peer_folder).mkdir()
    (peer_final / peer_folder).mkdir()
    (peer_stage / peer_folder).mkdir()
    other_remote = peer_remote / peer_folder / "part.bin"
    other_stage = peer_stage / peer_folder / "part.bin"
    other_final = peer_final / peer_folder / "part.bin"
    other_id = ModelFile.build_file_id(peer_folder + "/part.bin", peer_pair)
    other_remote.write_bytes(b"independent completed child")
    (peer_remote / peer_folder / "not-yet.bin").write_bytes(b"still remote")

    persist = controller._Controller__persist
    persist.move_failure_counts[target_id] = Controller._Controller__MAX_MOVE_FAILURES
    controller._Controller__model_builder.set_move_failed_files({target_id})
    web_fixture = native_web
    web = WebAppBuilder(web_fixture.context, controller, web_fixture.auto_queue_persist, web_fixture.auth_store)
    web.controller_handler = ControllerHandler(controller, local_path=str(tmp_path))
    wsgi = web.build()
    headers = {"Authorization": "Bearer " + web_fixture.integration_admin_secret}
    entered, release, queue_ingress, sync_failed = Event(), Event(), Event(), Event()
    timestamps = {}
    publication_proof = control.startswith("publication-stat")
    publication_handoff = control.startswith("publication-handoff")
    replaced = control in ("replacement", "publication-stat-replacement")
    stopped = control.endswith("-stop")
    refreshed = control.endswith("-refresh")
    journal_sync_rejected = Event()
    native_sync_directory = retirement_journal.sync_directory
    native_sync = os.fsync
    native_rename = placement_publication.rename_staging_no_replace
    real_queue = controller.queue_command
    native_thread_start = Thread.start
    submission_rejected = Event()
    effects_submission = control == "publication-effects-submission"
    target_renames = []

    def stage_from_source(source, destination):
        destination.write_bytes(source.read_bytes())
        info = source.stat()
        os.utime(destination, ns=(info.st_atime_ns, info.st_mtime_ns))
        return _inode_hash(destination)

    def capture_queue(command):
        if command.filename == peer_id and command.action == Controller.Command.Action.QUEUE:
            queue_ingress.set()
        return real_queue(command)

    def post_queue():
        app = WebTestApp(wsgi, extra_environ={"HTTP_AUTHORIZATION": headers["Authorization"]})
        timestamps["queue_start"] = time.monotonic()
        response = app.post(f"/server/command/queue/peer?{urlencode({'file_id': peer_id})}", expect_errors=True)
        timestamps["queue_done"] = time.monotonic()
        return response

    def count_native_rename(source, destination, tracker):
        result = native_rename(source, destination, tracker)
        if os.path.realpath(destination) == str(final_child):
            target_renames.append(result)
        return result

    def reject_one_handoff_config_sync(path, **kwargs):
        if (path == str(tmp_path) and not journal_sync_rejected.is_set()
                and CHILD_ID in persist.downloaded_file_names and not _native_marker(tmp_path).exists()):
            frame = sys._getframe(1)
            while frame is not None:
                if frame.f_code is retirement_journal.NativeRenameBinding.handoff.__code__:
                    assert not staged_child.exists() and _inode_hash(final_child) == expected
                    assert CHILD_ID not in controller._final_moves.published
                    journal_sync_rejected.set()
                    raise OSError(errno.EIO, "one post-unlink directory sync failure")
                frame = frame.f_back
        return native_sync_directory(path, **kwargs)

    def reject_first_worker(thread):
        if thread.name == "SeedSyncNativeChild" and final_child.is_file() and not submission_rejected.is_set():
            marker = _native_marker(tmp_path)
            if control == "submission":
                assert _inode_hash(final_child) == expected and not staged_child.exists()
                assert CHILD_ID not in persist.downloaded_file_names
                assert retirement_journal.read(str(marker))["phase"] == "intent"
            elif (effects_submission and not marker.exists() and CHILD_ID in
                    controller._final_moves.published):
                assert _inode_hash(final_child) == expected and not staged_child.exists()
                assert CHILD_ID in persist.downloaded_file_names
            else:
                return native_thread_start(thread)
            submission_rejected.set()
            raise RuntimeError("fixture placement thread capacity")
        return native_thread_start(thread)

    lstat = os.lstat

    def hold_exact_publication_stat(path, *args, **kwargs):
        if path == str(final_child) and not entered.is_set():
            frame = sys._getframe(1)
            while frame is not None:
                if (frame.f_code.co_filename == NativeChildPlacement.__init__.__code__.co_filename
                        and frame.f_code.co_name in ("receipt_is_current", "verify_and_commit")):
                    info = lstat(path, *args, **kwargs)
                    assert info.st_ino == expected[1] and not staged_child.exists()
                    assert retirement_journal.read(str(_native_marker(tmp_path)))["phase"] == "settled"
                    timestamps["hold_start"] = time.monotonic()
                    entered.set()
                    assert release.wait(7), "native publication stat hold expired"
                    break
                frame = frame.f_back
        return lstat(path, *args, **kwargs)

    native_handoff = retirement_journal.NativeRenameBinding.handoff

    def hold_exact_handoff(binding, *args, **kwargs):
        if binding.final == str(final_child) and not entered.is_set():
            assert _inode_hash(final_child) == expected
            assert retirement_journal.read(binding.path)["phase"] == "settled"
            assert CHILD_ID in persist.downloaded_file_names
            timestamps["hold_start"] = time.monotonic()
            entered.set()
            assert release.wait(7), "native handoff hold expired"
        return native_handoff(binding, *args, **kwargs)

    def hold_exact_final_sync(descriptor):
        if publication_proof or publication_handoff:
            return native_sync(descriptor)
        path = Path(os.readlink(f"/proc/self/fd/{descriptor}"))
        marker = _native_marker(tmp_path)
        if control == "intent-file":
            hold = (path.parent == tmp_path and path.name.startswith(".seedsync-retirement-write-")
                    and staged_child.is_file() and not final_child.exists()
                    and json.loads(path.read_text(encoding="utf-8"))["context"][0] == CHILD_ID)
        elif control == "intent-config":
            hold = path == tmp_path and marker.is_file() and staged_child.is_file() and not final_child.exists()
        elif control == "stage-capability":
            hold = path == staged_child.parent and staged_child.is_file() and not marker.exists()
        elif control == "final-capability":
            hold = path == final_child.parent and staged_child.is_file() and not marker.exists()
        else:
            hold = path == final_child.parent and final_child.is_file()
        if hold and not entered.is_set():
            if control in ("intent-file", "intent-config", "stage-capability", "final-capability"):
                assert _inode_hash(staged_child) == expected and not final_child.exists()
            else:
                assert _inode_hash(final_child) == expected and not staged_child.exists()
                assert retirement_journal.read(str(marker))["phase"] == "intent"
            timestamps["hold_start"] = time.monotonic()
            entered.set()
            assert release.wait(7), "native settlement hold expired"
            if control == "eio":
                sync_failed.set()
                raise OSError(errno.EIO, "fixture native Final-parent sync failed")
        return native_sync(descriptor)

    def turn_until_start():
        deadline = time.monotonic() + 4
        while not entered.is_set() and time.monotonic() < deadline:
            controller.process()
            time.sleep(0.005)

    def next_stream_payload(stream):
        event = next(stream).decode("utf-8")
        return next((json.loads(line[6:]) for line in event.splitlines() if line.startswith("data: ")), {})

    try:
        for scanner in scans:
            scanner.run_init()
            scanner.run_loop()
        controller.process()
        assert all(controller.scans.reconciled(pair) for pair in roots)
        untouched = [_inode_hash(collided), _inode_hash(retained)]
        expected = stage_from_source(remote_child, staged_child)
        scans[1].force_scan(PAIR)
        scans[1].run_loop()
        hold_proof = patch.object(os, "lstat", side_effect=hold_exact_publication_stat) if publication_proof else nullcontext()
        hold_handoff = (patch.object(retirement_journal.NativeRenameBinding, "handoff", hold_exact_handoff)
                        if publication_handoff else nullcontext())
        with hold_proof, hold_handoff, patch.object(os, "fsync", side_effect=hold_exact_final_sync), \
                patch.object(Thread, "start", reject_first_worker), \
                patch.object(placement_publication, "rename_staging_no_replace", side_effect=count_native_rename), \
                patch.object(controller, "queue_command", side_effect=capture_queue), \
                ThreadPoolExecutor(max_workers=1) as processing, ThreadPoolExecutor(max_workers=1) as http:
            work = processing.submit(turn_until_start)
            try:
                assert entered.wait(4)
                queue = http.submit(post_queue)
                assert queue_ingress.wait(1)
                try:
                    work.result(timeout=0.35)
                except TimeoutError:
                    frame = controller.get_model_root_updates(peer_pair, [peer_id])
                    print(f"held red {peer_pair}: elapsed_ms={(time.monotonic()-timestamps['queue_start'])*1000:.1f} "
                          f"queue_done={queue.done()} bytes={frame['records'][0]['transferred_size']}", flush=True)
                    if publication_proof:
                        for lock in (controller._Controller__work_state_lock, persist._ControllerPersist__lock):
                            assert not lock.acquire(blocking=False), "legacy v4 proof released a shared lock"
                        assert not queue.done() and not release.is_set()
                        pytest.fail("held exact v4 publication verification blocked disjoint Queue")
                    pytest.fail("ControllerJob awaited native child parent sync")
                for mutex in (controller._Controller__work_state_lock, controller._Controller__model_lock,
                              persist._ControllerPersist__lock, scans[1].root_scan_admission_lock):
                    assert mutex.acquire(blocking=False), "worker retained shared authority"
                    mutex.release()
                assert controller.placement_continuity.copies.root_attempt(peer_pair, other_id).idle()
                assert _settle_request(queue, controller.process).status_code == 200

                route = f"/server/model/v1/pairs/{quote(peer_pair)}/stream"
                response = []
                app_iter = wsgi(Request.blank(route, headers=headers).environ,
                                lambda status, fields, exc_info=None: response.append((status, dict(fields))))
                try:
                    stream = iter(app_iter)
                    assert "records" in next_stream_payload(stream)
                    assert response[0][0].startswith("200") and "text/event-stream" in response[0][1]["Content-Type"]
                    observed = []
                    for transferred in (15, 35, 60):
                        if publication_proof or publication_handoff:
                            partial = peer_stage / "peer" / "payload.bin"
                            partial.parent.mkdir(exist_ok=True)
                            partial.write_bytes(b"x" * transferred)
                            assert partial.stat().st_size == transferred
                        controller._Controller__lftp.status.return_value = [_status(2, peer_pair, transferred)]
                        controller._lftp_status.next_poll_at = None
                        deadline = time.monotonic() + 1
                        while time.monotonic() < deadline:
                            controller.process()
                            frame = controller.get_model_root_updates(peer_pair, [peer_id])
                            if frame["records"][0]["transferred_size"] == transferred:
                                break
                            time.sleep(0.005)
                        else:
                            pytest.fail(f"controller did not publish {transferred} peer bytes")
                        for _ in range(10):
                            payload = next_stream_payload(stream)
                            if any(row["file_id"] == peer_id and row["transferred_size"] == transferred
                                   for row in payload.get("records", ())):
                                observed.append((payload["model_version"], time.monotonic()))
                                break
                        else:
                            pytest.fail(f"did not observe {transferred} peer bytes on the authenticated stream")
                finally:
                    app_iter.close()
                assert [version for version, _ in observed] == sorted({version for version, _ in observed})

                other_expected = stage_from_source(other_remote, other_stage)
                scans[1].force_scan(peer_pair)
                scans[1].run_loop()
                deadline = time.monotonic() + 2.0
                while time.monotonic() < deadline:
                    controller.process()
                    if (other_id in persist.final_move_succeeded_file_names
                            and controller._Controller__native_children.find(other_id) is None):
                        break
                    time.sleep(0.005)
                assert other_id in persist.final_move_succeeded_file_names
                assert controller._Controller__native_children.find(other_id) is None
                assert not other_stage.exists() and _inode_hash(other_final) == other_expected
                assert (CHILD_ID in persist.downloaded_file_names) is publication_handoff
                assert target_id not in persist.downloaded_file_names
                if publication_handoff:
                    row = controller._Controller__model.published_file(CHILD_ID)
                    assert row is None or row.state is not ModelFile.State.DOWNLOADED
                    assert CHILD_ID not in controller._final_moves.published
                assert not release.is_set()
                print(f"held green {peer_pair} {control}: queue_ms={(timestamps['queue_done']-timestamps['queue_start'])*1000:.1f} "
                      f"streamed_ms={[round((at-timestamps['queue_start'])*1000, 1) for _, at in observed]} "
                      f"peer_placement_ms={(time.monotonic()-timestamps['queue_start'])*1000:.1f}", flush=True)
                if stopped:
                    def post_stop():
                        app = WebTestApp(wsgi, extra_environ={"HTTP_AUTHORIZATION": headers["Authorization"]})
                        return app.post(f"/server/command/stop/{ROOT}?{urlencode({'file_id': target_id})}", expect_errors=True)

                    # The unrelated failed root has no live job. Exercise the
                    # existing retired-job Stop route with an exact owned receipt.
                    assert _settle_request(http.submit(post_stop), controller.process).status_code == 409
                    controller._pending_completions.add((ROOT, PAIR, PAIR))
                    seed_completion_progress(controller, target_id, publications=_PendingCompletionPublication(
                        ActiveProgressOverlay(100, 100, None, None), (3, "MIRROR"),
                    ))
                    assert _settle_request(http.submit(post_stop), controller.process).status_code == 200
                    assert controller._Controller__is_explicitly_stopped(ROOT, PAIR)
                elif refreshed:
                    previous_generation = controller._path_pair_refresh.generation
                    controller.path_refresh.refresh(wait=False)
                    # Preserve the mounted fixture's scanners while exercising the
                    # real refresh generation and publication cutover.
                    with patch.object(controller.path_refresh, "replace", return_value=None):
                        controller.process()
                    assert controller._path_pair_refresh.generation > previous_generation
                    assert not controller._path_pair_refresh.requested
                elif replaced:
                    backup = final_child.with_name("retained-original.bin")
                    final_child.rename(backup)
                    replacement = stage_from_source(backup, final_child)
                    assert replacement[1] != expected[1] and replacement[2] == expected[2]
                elif control == "normal":
                    scanner = scans[1]
                    previous_generation = scanner.generation
                    for _ in range(2):
                        scanner.force_scan(PAIR)
                        scanner.run_loop()
                        controller.process()
                    assert scanner is controller._Controller__local_scan_process
                    assert scanner.generation >= previous_generation + 2
                    fences = controller._Controller__progressive_local_scan_state
                    assert fences.has_root_move_invalidation(PAIR, ROOT)
                assert (CHILD_ID in persist.downloaded_file_names) is publication_handoff
                if control in ("intent-file", "intent-config", "stage-capability", "final-capability"):
                    assert not final_child.exists() and _inode_hash(staged_child) == expected
                else:
                    assert _native_marker(tmp_path).exists()
            finally:
                release.set()
                work.result(timeout=2)
                if "queue" in locals() and not queue.done():
                    _settle_request(queue, controller.process)
            if control == "eio":
                assert sync_failed.wait(2)
                deadline = time.monotonic() + 1
                attempt = controller._Controller__native_children.find(CHILD_ID)
                while not attempt.retry_at and time.monotonic() < deadline:
                    controller.process()
                    time.sleep(0.005)
                assert attempt.retry_at and CHILD_ID not in persist.downloaded_file_names
                assert retirement_journal.read(str(_native_marker(tmp_path)))["phase"] == "intent"
        effects_start = patch.object(Thread, "start", reject_first_worker) if effects_submission else nullcontext()
        fail_journal_sync = (patch.object(retirement_journal, "sync_directory", reject_one_handoff_config_sync)
                             if control == "handoff-config-sync-retry" else nullcontext())
        with effects_start, fail_journal_sync, \
                patch.object(placement_publication, "rename_staging_no_replace", side_effect=count_native_rename):
            deadline = time.monotonic() + 3
            while time.monotonic() < deadline:
                controller.process()
                scans[1].run_loop()
                attempt = controller._Controller__native_children.find(CHILD_ID)
                if replaced and attempt is not None and attempt.retry_at:
                    break
                if attempt is None and not _native_marker(tmp_path).exists() and final_child.exists():
                    break
                time.sleep(0.005)
        assert (CHILD_ID in persist.downloaded_file_names) is not (stopped or refreshed or replaced)
        if publication_handoff:
            assert CHILD_ID not in persist.final_move_succeeded_file_names
            assert CHILD_ID not in controller._final_moves.published
        assert submission_rejected.is_set() is (control == "submission" or effects_submission)
        if control == "handoff-config-sync-retry":
            assert journal_sync_rejected.is_set()
            assert not _native_marker(tmp_path).exists()
            assert not staged_child.exists() and _inode_hash(final_child) == expected
            assert controller._Controller__native_children.find(CHILD_ID) is None, "handoff failed to resume after post-unlink sync error"
            assert CHILD_ID in controller._final_moves.published
        if effects_submission:
            assert controller._Controller__native_children.find(CHILD_ID) is None
            scans[1].force_scan(PAIR)
            scans[1].run_loop()
            controller.process()
            assert not controller._Controller__progressive_local_scan_state.has_root_move_invalidation(PAIR, ROOT)
        assert target_id not in persist.downloaded_file_names and not staged_child.exists()
        assert _native_marker(tmp_path).exists() is replaced
        assert _inode_hash(final_child) == (replacement if replaced else expected)
        if replaced:
            assert _inode_hash(backup) == expected
        assert target_renames == [None]
        assert [_inode_hash(collided), _inode_hash(retained)] == untouched
        if control == "normal":
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline:
                controller.process()
                scans[1].run_loop()
                current = controller._Controller__model.get_file(target_id)
                child = next(entry for entry in current.iter_children() if entry.name == CHILD)
                if child.state is ModelFile.State.DOWNLOADED and not fences.has_root_move_invalidation(PAIR, ROOT):
                    break
                time.sleep(0.005)
            else:
                pytest.fail("the settled child scan left an old generation fence")
    finally:
        release.set()
        controller.exit()
        for scanner in scans:
            scanner.close_queues()


@pytest.mark.parametrize("supersede", [False, True])
def test_native_child_retains_ownership_between_rename_and_verification(tmp_path, supersede):
    controller, scanners, roots, duplicate, retained, _, _, _ = _collision_controller(tmp_path, "pair-b")
    stage, remote, final = roots[PAIR]
    duplicate.unlink()
    source, destination = stage / ROOT / CHILD, final / ROOT / CHILD
    remote_child = (remote / ROOT / "remaining.bin").rename(remote / ROOT / CHILD)
    model = controller._Controller__model
    builder = controller._Controller__model_builder
    owner = controller._Controller__native_children
    harvested = []
    harvest = NativeChildPlacement.harvest_rename

    def after_rename(placement, lock):
        result = harvest(placement, lock)
        assert result == (True, None)
        assert destination.read_bytes() == remote_child.read_bytes() and not source.exists()
        harvested.append(placement)
        if supersede:
            controller.transfer_lifecycle.advance(ROOT_ID)
        builder.request_rebuild()
        return result

    try:
        for scanner in scanners:
            scanner.run_init()
            scanner.run_loop()
        controller.process()
        baseline = model.get_file(ROOT_ID)
        assert baseline.local_size == retained.stat().st_size
        shutil.copy2(remote_child, source)
        expected = _inode_hash(source)
        moving = copy(baseline)
        moving.local_size = moving.transferred_size = moving.remote_size
        moving.download_progress = 100
        moving.state = ModelFile.State.DOWNLOADED
        moving.final_move_pending = moving.complete_local_coverage = True
        model.update_file(moving)
        controller._pending_completions.add((ROOT, PAIR, baseline.path_pair_name))
        with patch.object(NativeChildPlacement, "harvest_rename", after_rename):
            assert controller._finalize_staging_child(ROOT, CHILD, PAIR) is Controller.MoveFromStagingResult.DEFERRED
            deadline = time.monotonic() + 4
            while not harvested and time.monotonic() < deadline:
                controller.process()
                time.sleep(.005)
        attempt = owner.find(CHILD_ID)
        assert attempt is not None and harvested == [attempt.placement]
        assert attempt.fence is not None and attempt.fence.token is not None
        assert controller._Controller__progressive_local_scan_state.has_pending_root_move(PAIR, ROOT, attempt.fence.token)
        assert _inode_hash(destination) == expected
        assert CHILD_ID not in controller._Controller__persist.final_move_succeeded_file_names
        current = model.get_file(ROOT_ID)
        assert controller.placement_continuity.native_current(current) is not supersede
        assert current.final_move_active is not supersede
        assert not current.complete_local_coverage
        assert current.local_size == baseline.local_size
        if not supersede:
            assert model_record_visible_state(current) == "moving"
    finally:
        controller.exit()
        for scanner in scanners:
            scanner.close_queues()


@pytest.mark.parametrize("remote_reset", [False, True])
def test_held_child_settlement_cannot_replace_moving_with_stopped(tmp_path, remote_reset):
    controller, scanners, roots, duplicate_stage, retained, _, _, _ = _collision_controller(tmp_path, "pair-b")
    stage, remote, final = roots[PAIR]
    duplicate_stage.unlink()
    same_name_peer_pair = "pair-b"
    peer_remote = roots[same_name_peer_pair][1] / ROOT
    peer_remote.mkdir()
    (peer_remote / CHILD).write_bytes(b"same-name peer")
    peer_root_id = ModelFile.build_file_id(ROOT, same_name_peer_pair)
    remote_child = (remote / ROOT / "remaining.bin").rename(remote / ROOT / CHILD)
    source, destination = stage / ROOT / CHILD, final / ROOT / CHILD
    hold, release = Event(), Event()
    persist = controller._Controller__persist
    builder = controller._Controller__model_builder
    model = controller._Controller__model
    sync = os.fsync
    target = ROOT_ID

    def hold_final_sync(fd):
        if (os.readlink(f"/proc/self/fd/{fd}") == str(destination.parent)
                and destination.is_file() and not source.exists() and not hold.is_set()):
            assert _inode_hash(destination) == expected
            assert retirement_journal.read(str(_native_marker(tmp_path)))["phase"] == "intent"
            hold.set()
            assert release.wait(7), "held native fsync expired"
        return sync(fd)

    def process_until(predicate, message):
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            controller.process()
            if predicate():
                return
            time.sleep(.005)
        raise AssertionError(message)

    def view():
        row = controller.get_model_root_updates(PAIR, [target])["records"][0]
        current = model.get_file(target)
        return {
            "state": row["state"], "visible": model_record_visible_state(current),
            "active": row["final_move_active"], "pending": row["final_move_pending"],
            "complete": row["complete_local_coverage"], "local": row["local_size"],
            "transferred": row["transferred_size"], "explicit_stop": row["explicitly_stopped"],
            "raw_local_complete": builder.has_complete_local_coverage(target),
        }

    try:
        for scanner in scanners:
            scanner.run_init()
            scanner.run_loop()
        controller.process()
        assert controller.scans.reconciled(PAIR)
        baseline = model.get_file(target)
        assert baseline.local_size == retained.stat().st_size
        assert baseline.remote_size > baseline.local_size > 0
        shutil.copy2(remote_child, source)
        expected = _inode_hash(source)
        with patch.object(os, "fsync", side_effect=hold_final_sync):
            assert controller._finalize_staging_child(ROOT, CHILD, PAIR) is Controller.MoveFromStagingResult.DEFERRED
            process_until(hold.is_set, "the ordinary native child did not reach Final sync")
            recovery = controller._Controller__native_children
            attempt = recovery.find(CHILD_ID)
            assert attempt is not None and attempt.authority is not None and attempt.fence is not None
            assert attempt.fence.token is not None
            acc = controller._Controller__progressive_local_scan_state
            assert acc.has_root_move_invalidation(PAIR, ROOT)
            assert ROOT_ID not in persist.final_move_succeeded_file_names
            assert CHILD_ID not in persist.final_move_succeeded_file_names
            assert _inode_hash(destination) == expected and not source.exists()

            # Seed the already published Moving row from the exact complete
            # transfer and pending identity in the captured incident. The
            # subsequent structural diff, scanner proof and native owner are real.
            moving = copy(baseline)
            moving.local_size = moving.transferred_size = moving.remote_size
            moving.download_progress = 100
            moving.state = ModelFile.State.DOWNLOADED
            moving.final_move_pending = moving.complete_local_coverage = True
            model.update_file(moving)
            controller._pending_completions.add((ROOT, PAIR, baseline.path_pair_name))
            controller._Controller__pending_completion_progress.remember(
                target, (100, moving.remote_size), overlay_sourced=False,
            )
            entered = view()
            assert entered["visible"] == "moving" and entered["pending"] and entered["complete"], entered

            scanners[0].force_scan()
            scanners[0].run_loop()
            scanners[1].force_scan(PAIR, caller="final_move")
            scanners[1].run_loop()
            builder.request_rebuild()
            controller._Controller__lftp.status.return_value = [_status(2, "pair-b", 20)]
            controller._lftp_status.next_poll_at = None
            process_until(lambda: view()["local"] == baseline.local_size,
                          "no raw incomplete full-diff row was published under held settlement")
            held = view()
            assert not held["complete"] and not held["raw_local_complete"] and held["transferred"] == moving.remote_size
            assert not held["explicit_stop"] and controller._Controller__native_children.find(CHILD_ID) is attempt
            assert ROOT_ID not in persist.final_move_succeeded_file_names and CHILD_ID not in persist.final_move_succeeded_file_names
            assert not release.is_set() and _inode_hash(destination) == expected
            print("NATIVE_FOLDER_HELD_PHASE", json.dumps({"entry": entered, "held": held}))
            assert held["visible"] == "moving", held
            assert not controller.placement_continuity.native_current(model.get_file(peer_root_id))
            epochs = controller.transfer_lifecycle.epochs
            with patch.dict(epochs, {target: epochs.get(target, 0) + 1}):
                assert not controller.placement_continuity.native_current(model.get_file(target))
            assert controller.placement_continuity.native_current(model.get_file(target))
            persist.stopped_file_names.add(CHILD_ID)
            try:
                assert not controller.placement_continuity.native_current(model.get_file(target))
            finally:
                persist.stopped_file_names.remove(CHILD_ID)

            if remote_reset:
                root_stat = remote_child.parent.stat()
                remote_child.rename(remote_child.with_name("replacement.bin"))
                os.utime(remote_child.parent, ns=(root_stat.st_atime_ns, root_stat.st_mtime_ns))
                scanners[2].force_scan(PAIR, caller="queue_rescan")
                scanners[2].run_loop()

                def remote_changed():
                    root = builder.get_remote_source_root(target)
                    return root is not None and any(child.name == "replacement.bin" for child in root.iter_children())

                process_until(remote_changed, "the real same-size Remote substitution was not admitted")
                assert view()["visible"] != "moving" and not view()["active"]
                assert not view()["complete"] and _inode_hash(destination) == expected
                builder.request_rebuild()
                controller.process()
                assert not view()["active"], "a later build revived the replaced child"

            release.set()
            controller._Controller__lftp.status.return_value = []
            def child_retired():
                if not remote_reset:
                    assert view()["visible"] == "moving", view()
                return recovery.find(CHILD_ID) is None

            process_until(child_retired, "the native child did not complete its exact held receipt")
        assert _inode_hash(destination) == expected and not source.exists()
        assert not _native_marker(tmp_path).exists()
        if not remote_reset:
            assert view()["visible"] == "moving", view()
            builder.request_rebuild()
            controller.process()
            assert view()["visible"] == "moving", view()
            assert not view()["complete"] and not view()["explicit_stop"]
            scanners[1].force_scan(PAIR, caller="final_move")
            scanners[1].run_loop()
            process_until(lambda: view()["visible"] == "downloaded",
                          "authoritative Final is not visible after native receipt completion")
            assert view()["complete"] and not view()["active"] and not view()["pending"]
    finally:
        release.set()
        controller.exit()
        for scanner in scanners:
            scanner.close_queues()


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
    assert controller.scans.reconciled(PAIR)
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
            assert "settle_pending" in frames and "_finalize_staging_child" not in frames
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
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            controller.process()
            time.sleep(0.005)
    raise AssertionError("the exact native child never reached the crash boundary")


def _fresh_controller(sandbox, names=("stage", "remote", "final")):
    controller = _fixture_controller(sandbox)
    controller._Controller__persist = ControllerPersist.from_file(str(sandbox / "controller.persist"))
    controller._Controller__updater.sync_persist_to_all_builders()
    controller._startup_recovery = StartupRecovery()
    stage, remote, final = (str(sandbox / location) for location in names)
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


def _spawn_native_directory_at_rename_boundary(sandbox, phase):
    from tests.integration.test_web import test_web_app
    from tests.integration.test_web.test_handler.test_retry_move_finalized_root import (
        test_normal_retry_move_clears_only_proven_stale_folder_marker,
    )
    from controller.native_child_placement import NativeChildStep
    from controller.placement_recovery import NativeRecovery

    make_temp = test_web_app.tempfile.mkdtemp
    native_rename = placement_publication.strict_placement_rename
    owned_rename = os.rename
    native_fsync = os.fsync
    native_write = retirement_journal.write
    write_folder_intent = ControllerPersist.write_folder_intent
    try_commit = NativeRecovery.commit
    stage = sandbox / "stage-root" / "Already finalized"
    final = sandbox / "finalized-root" / stage.name
    scope = NativeChildScope(PAIR, stage.name)
    marker = sandbox / "config" / scope.marker_name
    durability = set()
    observed = {}
    persist_path = sandbox / "controller.persist"

    def fixed_fixture_dir(*args, **kwargs):
        return str(sandbox) if kwargs.get("prefix") == "test_web_app" else make_temp(*args, **kwargs)

    def record_sync(descriptor):
        path = Path(os.readlink(f"/proc/self/fd/{descriptor}"))
        native_fsync(descriptor)
        if path.parent == marker.parent and path.name.startswith(".seedsync-retirement-write-"):
            durability.add("file")
        if path == marker.parent and marker.is_file():
            durability.add("directory")

    def exit_after_settled(path, record):
        native_write(path, record)
        if phase == "after-settled" and path == str(marker) and record["phase"] == "settled":
            assert _inode_hash(final / "volume/one.bin") == observed["identity"]
            (sandbox / "directory-crash.json").write_text(json.dumps(observed), encoding="utf-8")
            os._exit(CRASH_EXIT)

    def exit_after_retirement(persist, path, edit):
        written = write_folder_intent(persist, path, edit)
        if phase == "after-resume-retirement" and Path(path) == persist_path and edit.file_id == scope.file_id:
            assert edit.identity is None
            saved = ControllerPersist.from_file(path)
            assert scope.file_id not in saved.folder_resume_intents
            assert scope.file_id not in saved.final_move_succeeded_file_names
            assert scope.file_id in persist.folder_resume_intents
            assert retirement_journal.read(str(marker))["phase"] == "settled"
            assert _inode_hash(final / "volume/one.bin") == observed["identity"]
            (sandbox / "directory-crash.json").write_text(json.dumps(observed), encoding="utf-8")
            os._exit(CRASH_EXIT)
        return written

    def exit_after_native_commit(recovery, attempt, expected):
        result = try_commit(recovery, attempt, expected)
        if phase == "after-native-commit" and attempt.scope == scope and result is NativeChildStep.PUBLISHED:
            persist = recovery.authority.persist
            assert attempt.has_projection() and attempt.directory_command is not None
            assert scope.file_id in persist.final_move_succeeded_file_names
            assert retirement_journal.read(str(marker))["phase"] == "settled"
            assert _inode_hash(final / "volume/one.bin") == observed["identity"]
            # A worker saving during a controller turn sees its preceding
            # snapshot. Let that turn publish before saving the crash state.
            # The worker still owns the receipt, so handoff cannot start.
            while persist.idle_revision() is None:
                time.sleep(0.001)
            persist.to_file(str(persist_path))
            assert scope.file_id in ControllerPersist.from_file(str(persist_path)).final_move_succeeded_file_names
            assert retirement_journal.read(str(marker))["phase"] == "settled"
            (sandbox / "directory-crash.json").write_text(json.dumps(observed), encoding="utf-8")
            os._exit(CRASH_EXIT)
        return result

    def observe_rename_boundary(rename, *, reserved=False):
        original = _inode_hash(stage / "volume/one.bin")
        directory = stage.stat().st_ino
        record = retirement_journal.read(str(marker))
        assert durability == {"file", "directory"}
        assert record["version"] == 5 and record["phase"] == "intent"
        assert record["source_identity"][1] == directory
        if reserved:
            assert final.is_dir() and not list(final.iterdir())
            observed["reservation_inode"] = final.stat().st_ino
        if phase in ("before-rename", "owned-after-reservation"):
            assert stage.exists() and final.exists() is reserved
        else:
            assert rename() is None
            assert not stage.exists() and final.stat().st_ino == directory
            assert _inode_hash(final / "volume/one.bin") == original
        observed.update({
            "identity": original, "directory_inode": directory, "phase": phase,
        })
        if phase in ("after-settled", "after-resume-retirement", "after-native-commit"):
            return None
        (sandbox / "directory-crash.json").write_text(json.dumps(observed), encoding="utf-8")
        os._exit(CRASH_EXIT)

    def cut_at_rename(src, dst):
        if (Path(os.path.realpath(src)), Path(os.path.realpath(dst))) != (stage, final):
            return native_rename(src, dst)
        if phase.startswith("owned-"):
            return OSError(errno.ENOSYS, "fixture requires the owned-directory fallback", dst)
        return observe_rename_boundary(lambda: native_rename(src, dst))

    def cut_at_owned_rename(src, dst, *, src_dir_fd=None, dst_dir_fd=None):
        def rename():
            return owned_rename(src, dst, src_dir_fd=src_dir_fd, dst_dir_fd=dst_dir_fd)

        if (phase.startswith("owned-") and src_dir_fd is not None and dst_dir_fd is not None
                and (Path(os.path.realpath(f"/proc/self/fd/{src_dir_fd}")) / src,
                     Path(os.path.realpath(f"/proc/self/fd/{dst_dir_fd}")) / dst) == (stage, final)):
            return observe_rename_boundary(rename, reserved=True)
        return rename()

    with patch.object(test_web_app.tempfile, "mkdtemp", fixed_fixture_dir), \
            patch.object(placement_publication, "strict_placement_rename", cut_at_rename), \
            patch.object(os, "rename", cut_at_owned_rename), \
            patch.object(retirement_journal, "write", exit_after_settled), \
            patch.object(ControllerPersist, "write_folder_intent", exit_after_retirement), \
            patch.object(NativeRecovery, "commit", exit_after_native_commit), \
            patch.object(os, "fsync", record_sync):
        case = (
            "held-native-payload-same-mount-final-proof-retirement-native-commit" if phase == "after-native-commit"
            else "held-native-payload-same-mount-final-proof-retirement" if phase == "after-resume-retirement"
            else "held-native-payload-same-mount-same-pair"
        )
        test_normal_retry_move_clears_only_proven_stale_folder_marker(case, persist_path)


def _exit_at_copy_retirement(sandbox, boundary, binding=None):
    if binding is None:
        source, destination = (sandbox / side / "selected" for side in ("stage", "final"))
        marker, context = sandbox / "retirement.json", None
        roots = str(source.parent), str(destination.parent)
    else:
        source_path, destination_path, journal, context, roots = binding
        source, destination, marker = map(Path, (source_path, destination_path, journal))
    witness = retirement_journal.source_tree_witness(str(source))
    write = retirement_journal.write
    sync_directory = retirement_journal.sync_directory

    def exit_after_write(path, record):
        write(path, record)
        if record["phase"] == boundary:
            os._exit(CRASH_EXIT)

    def exit_after_remaining_parent_sync(path, **kwargs):
        sync_directory(path, **kwargs)
        if path == roots[0] and boundary == "removed":
            record = retirement_journal.read(str(marker))
            if record["phase"] == "deleting" and not Path(record["claim"]).exists():
                os._exit(CRASH_EXIT)

    with patch.object(retirement_journal, "write", exit_after_write), \
            patch.object(retirement_journal, "sync_directory", exit_after_remaining_parent_sync):
        placement_publication.remove_published_source(
            str(source), witness.root_stat, witness.claim_snapshot,
            verified_destination=str(destination), retirement_journal_path=str(marker), retirement_context=context,
            retirement_roots=roots,
            expected_root_authority=retirement_journal.roots_proof(str(source), str(destination), roots),
            expected_final_snapshot=retirement_journal.source_tree_snapshot(str(destination)),
        )
        placement_publication.settle_retirement_journal(str(source), str(destination), str(marker), context, roots)
    raise AssertionError("copy retirement never reached its selected durable phase")


@pytest.mark.parametrize("boundary", ["planned", "deleting", "removed", "settled"])
def test_fresh_process_keeps_v2_copy_retirement_custody(tmp_path, boundary):
    source, destination = (tmp_path / side / "selected" for side in ("stage", "final"))
    for root in (source, destination):
        (root / "nested").mkdir(parents=True)
        (root / "nested" / "payload").write_bytes(b"synthetic copy retirement data")
    stage_identity = _inode_hash(source / "nested" / "payload")
    final_identity = _inode_hash(destination / "nested" / "payload")
    spawned = multiprocessing.get_context("spawn").Process(
        target=_exit_at_copy_retirement, args=(tmp_path, boundary),
    )
    spawned.start()
    try:
        spawned.join(8)
        assert spawned.exitcode == CRASH_EXIT
    finally:
        if spawned.is_alive():
            spawned.terminate()
            spawned.join(3)

    marker = str(tmp_path / "retirement.json")
    roots = str(source.parent), str(destination.parent)
    record = retirement_journal.read(marker)
    claim = Path(record["claim"])
    assert record["version"] == 2 and record["phase"] == ("deleting" if boundary == "removed" else boundary)
    if boundary == "planned":
        with pytest.raises(OSError, match="retirement publication identity changed"):
            placement_publication.settle_retirement_journal(str(source), str(destination), marker, None, roots)
        assert not claim.exists() and _inode_hash(source / "nested" / "payload") == stage_identity
    else:
        settled = placement_publication.settle_retirement_journal(str(source), str(destination), marker, None, roots)
        assert settled is (boundary != "deleting")
        assert not source.exists()
        if boundary == "deleting":
            assert _inode_hash(claim / "nested" / "payload") == stage_identity
        else:
            assert not claim.exists() and retirement_journal.read(marker)["phase"] == "settled"
    assert _inode_hash(destination / "nested" / "payload") == final_identity


def _exit_at_detached_v2_sync(sandbox, boundary):
    source, destination = (sandbox / side / "selected" for side in ("stage", "final"))
    marker = sandbox / "retirement.json"
    roots = str(source.parent), str(destination.parent)
    fsync = os.fsync

    @contextmanager
    def install(prepared, replace_marker):
        assert prepared.namespace_is_current()
        replace_marker()
        yield

    def interrupt_sync(descriptor):
        path = Path(os.readlink(f"/proc/self/fd/{descriptor}"))
        if boundary == "temporary" and path.parent == sandbox and path.name.startswith(".seedsync-retirement-write-"):
            assert retirement_journal.read(str(marker))["phase"] == "deleting"
            fsync(descriptor)
            os._exit(CRASH_EXIT)
        if boundary == "parent" and path == sandbox:
            assert retirement_journal.read(str(marker))["phase"] == "settled"
            os._exit(CRASH_EXIT)
        fsync(descriptor)

    with patch.object(os, "fsync", interrupt_sync):
        retirement_journal.prepare_copy_recovery(
            str(source), str(destination), str(marker), None, roots,
            lambda proof: proof.namespace_is_current(), install, lambda: True,
        )
    raise AssertionError("detached v2 replay never reached its selected sync")


@pytest.mark.parametrize("boundary", ["temporary", "parent", "marker-replaced", "parent-error"])
def test_detached_v2_marker_keeps_the_existing_recovery_contract(tmp_path, boundary):
    source, destination = (tmp_path / side / "selected" for side in ("stage", "final"))
    for folder in (source, destination):
        folder.mkdir(parents=True)
        (folder / "payload").write_bytes(b"fixture retirement payload")
    marker = str(tmp_path / "retirement.json")
    roots = str(source.parent), str(destination.parent)
    expected = _inode_hash(destination / "payload")
    witness = retirement_journal.source_tree_witness(str(source))
    placement_publication.remove_published_source(
        str(source), witness.root_stat, witness.claim_snapshot, verified_destination=str(destination),
        retirement_journal_path=marker, retirement_roots=roots,
        expected_root_authority=retirement_journal.roots_proof(str(source), str(destination), roots),
        expected_final_snapshot=retirement_journal.source_tree_snapshot(str(destination)),
    )
    deleting = retirement_journal.read(marker)
    if boundary in ("temporary", "parent"):
        spawned = multiprocessing.get_context("spawn").Process(
            target=_exit_at_detached_v2_sync, args=(tmp_path, boundary),
        )
        spawned.start()
        try:
            spawned.join(8)
            assert spawned.exitcode == CRASH_EXIT
        finally:
            if spawned.is_alive():
                spawned.terminate()
                spawned.join(3)
    else:
        replacement = None
        fsync = os.fsync

        @contextmanager
        def install(_, replace_marker):
            nonlocal replacement
            if boundary == "marker-replaced":
                retirement_journal.write(marker, deleting.copy())
                replacement = os.lstat(marker)
            replace_marker()
            yield

        def fail_parent_sync(descriptor):
            if (boundary == "parent-error" and Path(os.readlink(f"/proc/self/fd/{descriptor}")) == tmp_path):
                raise OSError(errno.EIO, "fixture parent sync failure")
            return fsync(descriptor)

        with patch.object(os, "fsync", fail_parent_sync), pytest.raises(OSError) as refusal:
            retirement_journal.prepare_copy_recovery(
                str(source), str(destination), marker, None, roots,
                lambda proof: proof.namespace_is_current(), install, lambda: True,
            )
        assert refusal.value.errno == (errno.EAGAIN if boundary == "marker-replaced" else errno.EIO)
        if boundary == "marker-replaced":
            assert replacement is not None and os.path.samestat(replacement, os.lstat(marker))

    phase = "deleting" if boundary in ("temporary", "marker-replaced") else "settled"
    assert retirement_journal.read(marker) == dict(deleting, phase=phase)
    assert not source.exists() and not Path(deleting["claim"]).exists()
    assert _inode_hash(destination / "payload") == expected
    assert placement_publication.settle_retirement_journal(str(source), str(destination), marker, None, roots)
    assert retirement_journal.read(marker) == dict(deleting, phase="settled")
    assert not source.exists() and _inode_hash(destination / "payload") == expected


def _add_balanced_retirement_entries(folder, over_budget):
    for group in range(16):
        directory = folder / f"group-{group}"
        directory.mkdir()
        subdirectories = [directory / f"subgroup-{index}" for index in range(4)] if over_budget else [directory]
        for subgroup in subdirectories:
            subgroup.mkdir(exist_ok=True)
            for index in range(32):
                payload = subgroup / f"payload-{index}"
                payload.write_bytes(b"fixture sibling payload")
                os.utime(payload, ns=(1_700_000_000_000_000_000,) * 2)


def _add_wide_retirement_frontier(folder):
    parent = folder
    for _ in range(33):
        for index in range(64):
            payload = parent / f"payload-{index}"
            payload.write_bytes(b"fixture sibling payload")
            os.utime(payload, ns=(1_700_000_000_000_000_000,) * 2)
        parent = parent / "a"
        parent.mkdir()


def _exit_at_automatic_copy_recovery_commit(sandbox, boundary, starting_phase, large):
    controller, scanners, roots, _, _, _, _, peer_id = _collision_controller(sandbox, PAIR)
    name = "recovered"
    file_id = ModelFile.build_file_id(name, PAIR)
    stage_root, remote_root, final_root = roots[PAIR]
    source, remote, destination = (root / name for root in (stage_root, remote_root, final_root))
    for folder in (source, remote, destination):
        (folder / "nested").mkdir(parents=True)
        (folder / "nested" / "payload").write_bytes(b"fixture settled directory")
        os.utime(folder / "nested" / "payload", ns=(1_700_000_000_000_000_000,) * 2)
        if large == "frontier":
            _add_wide_retirement_frontier(folder)
        elif large == "balanced":
            _add_balanced_retirement_entries(folder, over_budget=True)
        elif large:
            for index in range(retirement_journal.NATIVE_DIRECTORY_MANIFEST_LIMIT):
                sibling = folder / "nested" / f"payload-{index}"
                sibling.write_bytes(b"fixture sibling payload")
                os.utime(sibling, ns=(1_700_000_000_000_000_000,) * 2)
    binding = str(stage_root), str(final_root)
    marker, context = controller._placement_paths.journal(name, PAIR, str(source), str(destination), binding)
    witness = retirement_journal.source_tree_witness(str(source))
    placement_publication.remove_published_source(
        str(source), witness.root_stat, witness.claim_snapshot, verified_destination=str(destination),
        retirement_journal_path=marker, retirement_context=context, retirement_roots=binding,
        expected_root_authority=retirement_journal.roots_proof(str(source), str(destination), binding),
        expected_final_snapshot=retirement_journal.source_tree_snapshot(str(destination)),
    )
    if starting_phase == "settled":
        assert placement_publication.settle_retirement_journal(str(source), str(destination), marker, context, binding)
    assert retirement_journal.read(marker)["phase"] == starting_phase
    persist = controller._Controller__persist
    saved_identity = ("a" * 64, "b" * 64)
    has_saved_intent = boundary in SAVED_INTENT_BEFORE_REVOCATION + ("after-revoke", "after-saved-commit")
    if has_saved_intent:
        persist.folder_resume_intents[file_id] = saved_identity
    persist.stopped_file_names.add(file_id)
    persist.move_failure_counts.update({file_id: 1, peer_id: 1})
    persist.extracted_file_names.add(file_id)
    persist.resume_source_identities[file_id] = (1, 1)
    builder = controller._Controller__model_builder
    builder.set_stopped_files(persist.stopped_file_names)
    for scanner in scanners:
        scanner.run_init()
        scanner.run_loop()
    controller.process()
    persist.stopped_file_names.discard(file_id)
    builder.set_stopped_files(persist.stopped_file_names)
    builder.request_rebuild()
    persist_path = str(sandbox / "controller.persist")
    persist.to_file(persist_path)
    if has_saved_intent:
        controller._Controller__persist_controller_path = persist_path
        controller._Controller__persist_controller_state = lambda: persist.to_file(persist_path)
    first_read, start_worker, committed = Event(), Event(), Event()
    prepare = retirement_journal.prepare_copy_recovery
    commit = controller.copy_recovery.commit
    fsync = os.fsync
    settle = retirement_journal.PreparedCopyRecovery.settle
    replace_file = os.replace
    starting_phases = []

    def crash(expected_phase, *, completed):
        record = retirement_journal.read(marker)
        assert record["phase"] == expected_phase
        assert (file_id in persist.final_move_succeeded_file_names) is completed
        assert (file_id in persist.downloaded_file_names) is completed
        assert persist.move_failure_counts[peer_id] == 1
        assert not source.exists() and not Path(record["claim"]).exists()
        assert starting_phases == [starting_phase]
        if has_saved_intent:
            on_disk = ControllerPersist.from_file(persist_path)
            expected_intent = saved_identity if boundary in SAVED_INTENT_BEFORE_REVOCATION else None
            assert on_disk.folder_resume_intents.get(file_id) == expected_intent
            assert (file_id in on_disk.final_move_succeeded_file_names) is completed
        receipt = {"inode_hash": _inode_hash(destination / "nested" / "payload"),
                   "timestamp": persist.downloaded_timestamps.get(file_id), "marker": record}
        (sandbox / "copy-commit.json").write_text(json.dumps(receipt), encoding="utf-8")
        os._exit(CRASH_EXIT)

    def observe_prepare(*args, **kwargs):
        starting_phases.append(retirement_journal.read(marker)["phase"])
        first_read.set()
        assert start_worker.wait(4)
        return prepare(*args, **kwargs)

    def observe_commit(*args):
        result = commit(*args)
        if result:
            committed.set()
        return result

    def sync_temporary(descriptor):
        fsync(descriptor)
        if boundary in ("before-settle", "before-saved-settle"):
            path = Path(os.readlink(f"/proc/self/fd/{descriptor}"))
            if path.parent == sandbox and path.name.startswith(".seedsync-retirement-write-"):
                crash("deleting", completed=False)

    def after_durable_settle(proof, *args, **kwargs):
        settled = settle(proof, *args, **kwargs)
        if boundary in ("after-settle", "after-saved-settle"):
            crash("settled", completed=False)
        return settled

    def exit_before_projection(_):
        if not controller._Controller__settled_copies.projection_due:
            return
        assert not controller.transfer_authority.current_final_publication(controller._Controller__model.get_file(file_id))
        # Use the normal state-file writer to freeze the exact crash boundary.
        persist.to_file(persist_path)
        crash("settled", completed=True)

    def observe_revoke(source_path, target_path, *args, **kwargs):
        revoking = str(target_path) == persist_path and boundary in ("before-revoke", "after-revoke")
        if revoking and boundary == "before-revoke":
            crash("settled", completed=False)
        replace_file(source_path, target_path, *args, **kwargs)
        if revoking:
            crash("settled", completed=False)

    with patch.object(controller.copy_recovery, "project", exit_before_projection), \
            patch.object(retirement_journal, "prepare_copy_recovery", observe_prepare), \
            patch.object(controller.copy_recovery, "commit", observe_commit), \
            patch.object(os, "fsync", sync_temporary), \
            patch.object(os, "replace", observe_revoke), \
            patch.object(retirement_journal.PreparedCopyRecovery, "settle", after_durable_settle):
        deadline = time.monotonic() + 6
        while time.monotonic() < deadline:
            controller.process()
            if first_read.wait(0.02):
                # The worker makes its original attempt outside any later Controller turn.
                start_worker.set()
                assert committed.wait(4), f"v2 recovery did not reach {boundary}"
                controller.process()
    raise AssertionError(f"v2 recovery did not reach {boundary}")


@pytest.mark.parametrize(("boundary", "starting_phase", "large"), [
    ("after-commit", "settled", False), ("before-settle", "deleting", False),
    ("after-settle", "deleting", False), ("after-commit", "deleting", False),
    ("before-settle", "deleting", True), ("after-settle", "deleting", True),
    ("after-commit", "deleting", True),
    ("before-revoke", "settled", False), ("after-revoke", "settled", False),
    ("after-saved-commit", "settled", False),
    ("before-saved-settle", "deleting", False), ("after-saved-settle", "deleting", False),
    ("before-revoke", "deleting", False), ("after-revoke", "deleting", False),
    ("after-saved-commit", "deleting", False),
    ("before-saved-settle", "deleting", "balanced"), ("after-saved-settle", "deleting", "balanced"),
    ("after-revoke", "deleting", "balanced"), ("after-saved-commit", "deleting", "balanced"),
    ("before-saved-settle", "deleting", "frontier"), ("after-saved-settle", "deleting", "frontier"),
    ("after-revoke", "deleting", "frontier"), ("after-saved-commit", "deleting", "frontier"),
])
def test_fresh_controller_projects_durable_v2_copy_commit(tmp_path, boundary, starting_phase, large):
    child = multiprocessing.get_context("spawn").Process(
        target=_exit_at_automatic_copy_recovery_commit, args=(tmp_path, boundary, starting_phase, large),
    )
    child.start()
    try:
        child.join(16 if large in ("balanced", "frontier") else 9)
        assert child.exitcode == CRASH_EXIT
    finally:
        if child.is_alive():
            child.terminate()
            child.join(3)
    receipt = json.loads((tmp_path / "copy-commit.json").read_text(encoding="utf-8"))
    controller, scanners = _fresh_controller(tmp_path)
    file_id = ModelFile.build_file_id("recovered", PAIR)
    peer_id = ModelFile.build_file_id("peer", PAIR)
    persist = controller._Controller__persist
    committed = boundary in ("after-commit", "after-saved-commit")
    controller.decisions.start()
    project = controller.copy_recovery.project

    def observe_projection(publications):
        if controller._Controller__settled_copies.projection_due:
            assert file_id in persist.final_move_succeeded_file_names
            assert file_id not in controller._pending_completions, "retired copy still has an active completion"
        project(publications)

    controller.copy_recovery.project = observe_projection
    assert (file_id in persist.folder_resume_intents) is (boundary in SAVED_INTENT_BEFORE_REVOCATION)
    if boundary in SAVED_INTENT_BEFORE_REVOCATION:
        controller._Controller__persist_controller_path = str(tmp_path / "controller.persist")
        controller._Controller__persist_controller_state = lambda: persist.to_file(str(tmp_path / "controller.persist"))
    assert persist.downloaded_timestamps.get(file_id) == receipt["timestamp"]
    assert (file_id in persist.downloaded_file_names) is committed
    assert (file_id in persist.final_move_succeeded_file_names) is committed
    assert (file_id not in persist.resume_source_identities) is committed
    assert (file_id not in persist.extracted_file_names) is committed
    assert (file_id not in persist.move_failure_counts) is committed
    stage_root, final_root = (tmp_path / side for side in ("stage", "final"))
    source, final = str(stage_root / "recovered"), str(final_root / "recovered")
    marker, _ = controller._placement_paths.journal("recovered", PAIR, source, final,
                                                          (str(stage_root), str(final_root)))
    assert retirement_journal.read(marker) == receipt["marker"]
    try:
        for scanner in scanners:
            scanner.run_init()
            scanner.run_loop()
        deadline = time.monotonic() + (8 if large in ("balanced", "frontier") else 3)
        file = None
        saw_scanned_final = False
        while time.monotonic() < deadline:
            controller.process()
            file = controller._Controller__model.get_file(file_id)
            if file is not None and file.state is ModelFile.State.DOWNLOADED:
                if file_id in persist.final_move_succeeded_file_names:
                    break
                # The ordinary scan can recognize the already-present physical
                # Final before replay commits its explicit placement marker.
                saw_scanned_final = True
            time.sleep(0.005)
        assert file is not None and file.state is ModelFile.State.DOWNLOADED
        assert file_id in persist.downloaded_file_names and file_id in persist.final_move_succeeded_file_names
        assert file_id not in persist.resume_source_identities and file_id not in persist.extracted_file_names
        assert file_id not in persist.move_failure_counts
        assert file_id not in persist.folder_resume_intents
        assert file_id in persist.downloaded_timestamps
        if committed:
            assert persist.downloaded_timestamps[file_id] == receipt["timestamp"]
        assert persist.move_failure_counts[peer_id] == 1
        assert not any(name == "recovered" and pair == PAIR for name, pair, _ in
                       controller._pending_completions.snapshot().entries)
        assert not (tmp_path / "stage" / "recovered").exists()
        assert retirement_journal.read(marker) == dict(receipt["marker"], phase="settled")
        assert _inode_hash(tmp_path / "final" / "recovered" / "nested" / "payload") == receipt["inode_hash"]
        print(f"{boundary}/{starting_phase}: restart_downloaded_from_scan_first={saw_scanned_final}", flush=True)
    finally:
        controller.exit()
        for scanner in scanners:
            scanner.close_queues()


@pytest.mark.parametrize(("peer_pair", "case"), [
    (PAIR, "deleting"), ("pair-b", "deleting"), (PAIR, "settled"), ("pair-b", "stage-arrives"),
    (PAIR, "claim-arrives"), (PAIR, "final-changes"), ("pair-b", "final-changes-after-read"),
    ("pair-b", "final-changes-during-marker-sync"),
    ("pair-b", "stop"), (PAIR, "final-changes-after-accept"),
    (PAIR, "marker-temp-sync"), ("pair-b", "marker-parent-sync"), ("pair-b", "marker-temp-late"),
    (PAIR, "completion-proof"), ("pair-b", "completion-proof"),
    ("pair-b", "completion-proof-projecting-refresh"),
    (PAIR, "completion-saved-intent"), ("pair-b", "completion-saved-intent"),
    (PAIR, "settling-saved-intent"), ("pair-b", "settling-saved-intent"),
    ("pair-b", "settling-saved-intent-parent-sync"),
    (PAIR, "settling-saved-intent-before-stage"), (PAIR, "settling-saved-intent-before-rewrite"),
    (PAIR, "settling-saved-intent-before-new-intent"), (PAIR, "settling-saved-intent-stage"),
    ("pair-b", "settling-saved-intent-rewrite"), (PAIR, "settling-saved-intent-new-intent"),
    (PAIR, "settling-saved-intent-stop"), (PAIR, "settling-saved-intent-refresh"),
    ("pair-b", "completion-saved-intent-write"), (PAIR, "completion-saved-intent-replace"), (PAIR, "marker-replace"),
    (PAIR, "completion-saved-intent-queue"), (PAIR, "completion-saved-intent-stop"),
    (PAIR, "completion-saved-intent-refresh"), (PAIR, "completion-saved-intent-rewrite"),
    (PAIR, "completion-saved-intent-new-intent"), (PAIR, "completion-saved-intent-parked"), (PAIR, "completion-resume"),
    (PAIR, "completion-queue"), (PAIR, "completion-late-leaf"),
    (PAIR, "completion-permit-queue"), (PAIR, "completion-permit-rewrite"), (PAIR, "completion-permit-stage"),
    (PAIR, "completion-large"), (PAIR, "settling-large"), (PAIR, "settling-resume-owned"),
    (PAIR, "completion-large-proof"), ("pair-b", "settling-large-proof"), (PAIR, "settling-large-proof-late"),
    ("pair-b", "completion-large-proof-balanced"),
    (PAIR, "completion-large-proof-budget-balanced"), ("pair-b", "settling-large-proof-budget-balanced"),
    (PAIR, "settling-large-proof-budget-late-balanced"),
    (PAIR, "completion-large-proof-frontier"), ("pair-b", "settling-large-proof-frontier"),
    (PAIR, "settling-large-proof-late-frontier"), (PAIR, "settling-permit-frontier-stop"),
    (PAIR, "settling-permit-budget-balanced-queue"),
    (PAIR, "settling-proof"), ("pair-b", "settling-proof"), (PAIR, "settling-late-leaf"),
    (PAIR, "settling-permit-stage"), (PAIR, "settling-permit-stop"), (PAIR, "settling-permit-refresh"),
], ids=["same-pair", "cross-pair", "settled", "stage-arrives", "claim-arrives", "final-changes", "final-changes-after-read",
        "final-changes-during-marker-sync", "stop", "final-changes-after-accept",
        "marker-temp-sync", "marker-parent-sync", "marker-temp-late", "completion-proof", "completion-proof-cross-pair",
        "completion-proof-projecting-refresh",
        "completion-saved-intent-same-pair", "completion-saved-intent-cross-pair",
        "settling-saved-intent-same-pair", "settling-saved-intent-cross-pair",
        "settling-saved-intent-parent-sync",
        "settling-saved-intent-before-stage", "settling-saved-intent-before-rewrite",
        "settling-saved-intent-before-new-intent", "settling-saved-intent-stage",
        "settling-saved-intent-rewrite", "settling-saved-intent-new-intent",
        "settling-saved-intent-stop", "settling-saved-intent-refresh",
        "completion-saved-intent-write", "completion-saved-intent-replace", "marker-replace",
        "completion-saved-intent-queue", "completion-saved-intent-stop", "completion-saved-intent-refresh",
        "completion-saved-intent-rewrite", "completion-saved-intent-new-intent", "completion-saved-intent-parked",
        "completion-resume", "completion-queue", "completion-late-leaf", "completion-permit-queue",
        "completion-permit-rewrite", "completion-permit-stage", "completion-large", "settling-large",
        "settling-resume-owned", "completion-large-proof", "settling-large-proof-cross-pair",
        "settling-large-proof-late", "completion-large-proof-balanced", "completion-large-proof-budget-balanced",
        "settling-large-proof-budget-balanced", "settling-large-proof-budget-late-balanced",
        "completion-large-proof-frontier", "settling-large-proof-frontier",
        "settling-large-proof-late-frontier", "settling-permit-frontier-stop",
        "settling-permit-budget-balanced-queue", "settling-proof",
        "settling-proof-cross-pair", "settling-late-leaf", "settling-permit-stage", "settling-permit-stop",
        "settling-permit-refresh"])
def test_held_automatic_copy_journal_replay_allows_peer(tmp_path, peer_pair, case, monkeypatch):
    controller, scans, roots, _, _, _, _, peer_id = _collision_controller(tmp_path, peer_pair)
    stage_root, remote_root, final_root = roots[PAIR]
    recovery_name = "recovered"
    recovery_id = ModelFile.build_file_id(recovery_name, PAIR)
    large_proof = "-large-proof" in case
    balanced_proof = "-balanced" in case
    wide_frontier = "-frontier" in case
    over_budget = "-budget-" in case or wide_frontier
    late_large_replacement = large_proof and "-late" in case
    stage, remote, final = (parent / recovery_name for parent in (stage_root, remote_root, final_root))
    for folder in (stage, remote, final):
        (folder / "nested").mkdir(parents=True)
        leaf = folder / "nested" / "payload"
        leaf.write_bytes(b"fixture retirement data")
        os.utime(leaf, ns=(1_700_000_000_000_000_000,) * 2)
        if wide_frontier:
            _add_wide_retirement_frontier(folder)
        elif balanced_proof:
            _add_balanced_retirement_entries(folder, over_budget)
        elif case.endswith("-large") or large_proof:
            for index in range(retirement_journal.NATIVE_DIRECTORY_MANIFEST_LIMIT):
                sibling = folder / "nested" / f"payload-{index}"
                sibling.write_bytes(b"fixture sibling payload")
                os.utime(sibling, ns=(1_700_000_000_000_000_000,) * 2)
        if large_proof:
            tail = folder / "z-tail" / "payload"
            tail.parent.mkdir()
            tail.write_bytes(b"fixture late subtree")
            os.utime(tail, ns=(1_700_000_000_000_000_000,) * 2)
    source, destination = str(stage), str(final)
    if over_budget:
        entries = sum(1 + len(files) for _, _, files in os.walk(final))
        assert entries == (2148 if wide_frontier else 2131) + (2 if large_proof else 0)
    placement_roots = str(stage_root), str(final_root)
    marker, context = controller._placement_paths.journal(
        recovery_name, PAIR, source, destination, placement_roots,
    )
    expected = _inode_hash(final / "nested" / "payload")
    starts_settled = case in ("settled", "final-changes-after-accept") or case.startswith("completion-")
    saved_intent = case.startswith(("completion-saved-intent", "settling-saved-intent"))
    before_intent_settle = case.startswith("settling-saved-intent-before-")
    saved_intent_rewrite = saved_intent and case.endswith("-rewrite")
    saved_intent_write = case in ("completion-saved-intent-write", "completion-saved-intent-replace")
    saved_parent_sync = case == "settling-saved-intent-parent-sync"
    saved_intent_positive = case in ("completion-saved-intent", "settling-saved-intent")
    saved_intent_conflict = saved_intent and not (
        saved_intent_positive or saved_intent_rewrite or saved_intent_write or saved_parent_sync or before_intent_settle
    )
    projecting_refresh = case == "completion-proof-projecting-refresh"
    completion_proof = (case in ("completion-proof", "settling-proof") or projecting_refresh
                        or saved_intent_positive or saved_intent_write
                        or case.endswith("-large") or (large_proof and not late_large_replacement))
    child = multiprocessing.get_context("spawn").Process(
        target=_exit_at_copy_retirement,
        args=(tmp_path, "settled" if starts_settled else "removed",
              (source, destination, marker, context, placement_roots)),
    )
    child.start()
    try:
        child.join(8)
        assert child.exitcode == CRASH_EXIT
    finally:
        if child.is_alive():
            child.terminate()
            child.join(3)
    interrupted = retirement_journal.read(marker)
    assert interrupted["phase"] == ("settled" if starts_settled else "deleting")
    assert not stage.exists() and not Path(interrupted["claim"]).exists()
    persist = controller._Controller__persist
    if saved_intent:
        persisted_path = str(tmp_path / "controller.persist")
        controller._Controller__persist_controller_path = persisted_path
        controller._Controller__persist_controller_state = lambda: persist.to_file(persisted_path)
        identity = ("a" * 64, "b" * 64)
        persist.folder_resume_intents[recovery_id] = identity
        persist.to_file(persisted_path)
        assert ControllerPersist.from_file(persisted_path).folder_resume_intents[recovery_id] == identity
        assert recovery_id not in getattr(controller, "_Controller__folder_writes", ())
    if case == "settling-resume-owned":
        # The ineligible synchronous confirmation keeps its original path
        # even when this fixture exceeds the worker's independent buffer.
        monkeypatch.setattr(retirement_journal, "MAX_COPY_RECOVERY_PAGE_NAMES", 1)
        persist.folder_resume_intents[recovery_id] = ("a" * 64, "b" * 64)
        controller._Controller__persist_controller_state = lambda: persist.to_file(str(tmp_path / "controller.persist"))
    builder = controller._Controller__model_builder
    persist.stopped_file_names.add(recovery_id)
    builder.set_stopped_files(persist.stopped_file_names)
    controller.placement_continuity.synchronize()

    fixture = web_fixtures.TestControllerHandler()
    fixture.setUp()
    web = WebAppBuilder(fixture.context, controller, fixture.auto_queue_persist, fixture.auth_store)
    web.controller_handler = ControllerHandler(controller, local_path=str(tmp_path))
    app = WebTestApp(web.build(), extra_environ={"HTTP_AUTHORIZATION": "Bearer " + fixture.integration_admin_secret})
    peer_stage = roots[peer_pair][0] / "peer" / "payload.bin"
    temp_sync = case in ("marker-temp-sync", "marker-temp-late")
    parent_sync = case in ("marker-parent-sync", "final-changes-during-marker-sync") or saved_parent_sync
    entered, release = Event(), Event()
    replaced_tail = Event()
    changed_after_read = Event()
    checked_after_sync = Event()
    owners = []
    scandir = os.scandir
    fsync = os.fsync
    snapshot = retirement_journal.source_tree_snapshot
    prepare_recovery = retirement_journal.prepare_copy_recovery
    prepare_state_file = persist._prepare_file

    def lock_owners():
        locks = (controller._Controller__work_state_lock, controller._Controller__model_lock,
                 controller._Controller__command_flow_lock, persist._ControllerPersist__lock)
        return tuple(lock._hold is not None and lock._hold.thread_id == get_ident() for lock in locks)

    def hold(phase):
        owners.append(lock_owners())
        print(f"{peer_pair}: {phase}_work_model_flow_persist={owners[-1]}", flush=True)
        entered.set()
        assert release.wait(12 if over_budget else 7), "native v2 recovery barrier expired"

    def held_final_recovery_read(path):
        if large_proof:
            if (path == str(final / "z-tail") and not entered.is_set() and
                    any(frame.function in ("prepare_confirmation", "recover") for frame in inspect.stack(context=0))):
                hold("oversized_final_proof")
            return scandir(path)
        if case.startswith(("completion-", "settling-")):
            proof_caller = "prepare_copy_recovery" if before_intent_settle else "prepare_confirmation"
            if (path == str(final / "nested") and not saved_intent_write and not entered.is_set() and
                    any(frame.function == proof_caller for frame in inspect.stack(context=0))):
                hold("before_settle_proof" if before_intent_settle else "completion_proof")
            return scandir(path)
        if (case != "final-changes-after-accept" and path == str(final / "nested") and any(
                frame.function in ("publication_current", "prepare_copy_recovery", "prepare_confirmation", "confirm")
                for frame in inspect.stack(context=0)
        )):
            if not (temp_sync or parent_sync or case == "marker-replace") and not entered.is_set():
                hold("recovery")
            elif parent_sync and entered.is_set() and release.is_set():
                checked_after_sync.set()
        return scandir(path)

    @contextmanager
    def held_state_preparation(path, serialize):
        with prepare_state_file(path, serialize) as prepared:
            if (case == "completion-saved-intent-write" and path == persisted_path and not entered.is_set() and
                    any(frame.function == "try_folder_intent_write" for frame in inspect.stack(context=0))):
                hold("saved_intent_preparation")
            yield prepared

    replace_file = os.replace

    def held_replacement(source, target, *args, **kwargs):
        if not entered.is_set() and (
                case == "completion-saved-intent-replace" and target == persisted_path
                or case == "marker-replace" and target == os.path.basename(marker)):
            hold("physical_replace")
        return replace_file(source, target, *args, **kwargs)

    def held_after_accept(*args, **kwargs):
        prepared = prepare_recovery(*args, **kwargs)
        if case == "final-changes-after-accept" and prepared is not None and not entered.is_set():
            assert prepared.record["phase"] == "settled"
            entered.set()
            assert release.wait(7), "native v2 acceptance barrier expired"
        return prepared

    def held_marker_sync(descriptor):
        if (temp_sync or parent_sync) and not entered.is_set():
            path = Path(os.readlink(f"/proc/self/fd/{descriptor}"))
            if temp_sync and path.parent == tmp_path and path.name.startswith(".seedsync-retirement-write-"):
                hold("marker_temp_sync")
            elif parent_sync and path == tmp_path and any(
                    frame.function in ("settle", "_confirm_settled") for frame in inspect.stack(context=0)
            ):
                hold("marker_parent_sync")
        fsync(descriptor)

    def change_final():
        leaf = final / "nested" / "payload"
        info, root = leaf.stat(), final.stat()
        leaf.write_bytes(b"fixture updated content")
        os.utime(leaf, ns=(info.st_atime_ns, info.st_mtime_ns))
        assert final.stat() == root and os.path.samestat(info, leaf.stat())

    def change_after_read(path, *args, **kwargs):
        digest = snapshot(path, *args, **kwargs)
        witnessed = kwargs.get("observed") is not None or kwargs.get("max_pending_entries") is not None
        if (late_large_replacement and path == destination and witnessed
                and not replaced_tail.is_set() and any(frame.function == "prepare_confirmation" for frame in inspect.stack(context=0))):
            tail = final / "z-tail" / "payload"
            before, root = tail.stat(), final.stat()
            replacement = tmp_path / "replacement"
            replacement.write_bytes(tail.read_bytes())
            os.utime(replacement, ns=(before.st_atime_ns, before.st_mtime_ns))
            os.replace(replacement, tail)
            assert final.stat() == root and not os.path.samestat(before, tail.stat())
            replaced_tail.set()
        late_final_proof = case in ("completion-late-leaf", "settling-late-leaf") and any(
            frame.function == "prepare_confirmation" for frame in inspect.stack(context=0)
        )
        if (case == "final-changes-after-read" or late_final_proof) and path == destination and witnessed:
            change_final()
            changed_after_read.set()
        return digest

    def reach_recovery():
        deadline = time.monotonic() + 4
        while not entered.is_set() and time.monotonic() < deadline:
            controller.process()
            time.sleep(0.005)

    try:
        for scan in scans:
            scan.run_init()
            scan.run_loop()
        controller.process()
        assert all(controller.scans.reconciled(pair) for pair in roots)
        assert controller._Controller__model.get_file(peer_id).remote_size == 100
        assert retirement_journal.read(marker) == interrupted
        persist.stopped_file_names.remove(recovery_id)
        builder.set_stopped_files(persist.stopped_file_names)
        builder.request_rebuild()
        if case == "settling-resume-owned":
            commit = controller.copy_recovery.commit
            with patch.object(controller.copy_recovery, "commit", wraps=commit) as detached:
                deadline = time.monotonic() + 4
                while recovery_id not in persist.final_move_succeeded_file_names and time.monotonic() < deadline:
                    controller.process()
                    time.sleep(0.005)
                detached.assert_not_called()
            assert recovery_id in persist.downloaded_file_names
            assert recovery_id in persist.final_move_succeeded_file_names
            assert not stage.exists() and retirement_journal.read(marker) == dict(interrupted, phase="settled")
            assert retirement_journal.source_tree_snapshot(destination).hex() == interrupted["final_snapshot"]
            if case == "settling-resume-owned":
                assert recovery_id not in persist.folder_resume_intents
                assert recovery_id not in ControllerPersist.from_file(str(tmp_path / "controller.persist")).folder_resume_intents
            return
        if case == "final-changes-after-accept":
            with patch.object(retirement_journal, "prepare_copy_recovery", held_after_accept), \
                    ThreadPoolExecutor(max_workers=1) as processing:
                work = processing.submit(reach_recovery)
                try:
                    assert entered.wait(4)
                    assert recovery_id not in persist.final_move_succeeded_file_names
                    change_final()
                finally:
                    release.set()
                work.result(timeout=2)
            deadline = time.monotonic() + 0.5
            while time.monotonic() < deadline:
                controller.process()
                time.sleep(0.005)
            assert recovery_id not in persist.final_move_succeeded_file_names
            assert retirement_journal.read(marker) == interrupted
            assert not stage.exists() and (final / "nested" / "payload").read_bytes() == b"fixture updated content"
            return
        if before_intent_settle:
            with patch.object(os, "scandir", held_final_recovery_read), ThreadPoolExecutor(max_workers=1) as processing:
                work = processing.submit(reach_recovery)
                try:
                    assert entered.wait(4)
                    assert work.result(timeout=0.5) is None
                    assert owners == [(False, False, False, False)]
                    assert retirement_journal.read(marker) == interrupted
                    if case.endswith("stage"):
                        stage.mkdir()
                        (stage / "late").write_bytes(b"new staged payload")
                    elif saved_intent_rewrite:
                        change_final()
                    else:
                        identity = ("c" * 64, "d" * 64)
                        with persist.state_transaction():
                            persist.folder_resume_intents[recovery_id] = identity
                        persist.to_file(persisted_path)
                finally:
                    release.set()
                deadline = time.monotonic() + 2
                while not controller.placement_continuity.take_root_ready(PAIR, recovery_id):
                    assert time.monotonic() < deadline
                    time.sleep(0.005)
            assert recovery_id not in persist.final_move_succeeded_file_names
            assert retirement_journal.read(marker) == interrupted
            assert ControllerPersist.from_file(persisted_path).folder_resume_intents[recovery_id] == identity
            if case.endswith("stage"):
                assert (stage / "late").read_bytes() == b"new staged payload"
            if not saved_intent_rewrite:
                assert _inode_hash(final / "nested" / "payload") == expected
            return
        if case.startswith(("completion-permit-", "settling-permit-")) or saved_intent_conflict:
            confirmation = retirement_journal.PreparedCopyRecovery.prepare_confirmation
            permit = controller.placement_authority.try_commit
            observed = {}
            permit_done = Event()
            final_walks = []

            def measure_final_walk(path, *args, **kwargs):
                if path == destination and not entered.is_set():
                    final_walks.append(lock_owners())
                return snapshot(path, *args, **kwargs)

            def after_descendant_proof(proof, **kwargs):
                verified = confirmation(proof, **kwargs)
                if verified and proof.destination == destination and kwargs.get("checkpoint") and not entered.is_set():
                    observed["worker"] = get_ident()
                    observed["proof_ns"] = time.monotonic_ns()
                    hold("after_descendant_proof")
                    observed["resumed_ns"] = time.monotonic_ns()
                return verified

            @contextmanager
            def observe_permit():
                selected = (observed.get("worker") == get_ident() and "resumed_ns" in observed
                            and "permit_ns" not in observed)
                if selected:
                    observed["permit_ns"] = time.monotonic_ns()
                with permit() as controls:
                    if selected:
                        observed["granted"] = controls is not None
                    try:
                        yield controls
                    finally:
                        if selected:
                            observed["committed"] = recovery_id in persist.final_move_succeeded_file_names
                            permit_done.set()

            with patch.object(retirement_journal.PreparedCopyRecovery, "prepare_confirmation", after_descendant_proof), \
                    patch.object(retirement_journal, "source_tree_snapshot", measure_final_walk), \
                    patch.object(controller.placement_authority, "try_commit", observe_permit), \
                    ThreadPoolExecutor(max_workers=1) as processing, ThreadPoolExecutor(max_workers=1) as http:
                work = processing.submit(reach_recovery)
                request = None
                try:
                    assert entered.wait(4)
                    assert work.result(timeout=0.5) is None
                    assert owners == [(False, False, False, False)]
                    assert recovery_id not in persist.final_move_succeeded_file_names
                    if case.endswith(("queue", "stop")):
                        action = case.rsplit("-", 1)[1]
                        request = http.submit(app.post, f"/server/command/{action}/{recovery_name}?" +
                                              urlencode({"file_id": recovery_id}), expect_errors=True)
                        deadline = time.monotonic() + 1
                        while controller._Controller__command_queue.empty() and time.monotonic() < deadline:
                            time.sleep(0.005)
                        assert not controller._Controller__command_queue.empty()
                    elif case.endswith("refresh"):
                        prior_generation = controller._path_pair_refresh.generation
                        controller.path_refresh.refresh()
                        assert controller._path_pair_refresh.requested
                        assert controller._path_pair_refresh.generation == prior_generation + 1
                    elif case.endswith("new-intent"):
                        identity = ("c" * 64, "d" * 64)
                        with persist.state_transaction():
                            persist.folder_resume_intents[recovery_id] = identity
                        persist.to_file(persisted_path)
                    elif case.endswith("parked"):
                        builder = controller._Controller__model_builder
                        source = builder.get_remote_source_root(recovery_id)
                        assert source is not None
                        saved_source = SavedFolderSource(
                            recovery_id, recovery_name, source, str(remote_root), str(stage_root), str(final_root),
                            ("sftp", "localhost", 22, "fixture", True), "", True,
                        )
                        updater = controller._Controller__updater
                        scan_authority = updater.saved_folder_scan_authority(PAIR)
                        assert scan_authority is not None
                        parked_request = SavedFolderRequest(
                            saved_source, PAIR, identity, scan_authority, controller._path_pair_refresh.generation,
                            controller.transfer_lifecycle.epoch(recovery_id),
                        )
                        parked_command = Controller.Command(Controller.Command.Action.QUEUE, recovery_id,
                                                            origin="startup_recovery")
                        with controller._Controller__work_state_lock:
                            updater.startup_stage_reads.request_folder(parked_command, parked_request)
                        assert updater.startup_stage_reads.pending_folder(recovery_id) is parked_request
                    elif case.endswith("rewrite"):
                        payload = final / "nested" / "payload"
                        prior, parent = payload.stat(), final.stat()
                        payload.write_bytes(b"fixture updated content")
                        assert payload.stat().st_size == prior.st_size
                        assert os.path.samestat(prior, payload.stat()) and final.stat() == parent
                    else:
                        stage.mkdir()
                        (stage / "late").write_bytes(b"new staged payload")
                finally:
                    release.set()
                if case.endswith(("refresh", "-stage")):
                    # Refresh is rejected by the session check. A returning
                    # Stage fails the namespace proof before a permit is asked for.
                    deadline = time.monotonic() + 2
                    while not controller.placement_continuity.take_root_ready(PAIR, recovery_id):
                        assert time.monotonic() < deadline
                        time.sleep(0.005)
                    assert not permit_done.is_set()
                    observed["committed"] = recovery_id in persist.final_move_succeeded_file_names
                else:
                    assert permit_done.wait(2)
                    assert observed["granted"]
                    full_gap = (observed["permit_ns"] - observed["proof_ns"]) / 1e6
                    after_gate = (observed["permit_ns"] - observed["resumed_ns"]) / 1e6
                    print(f"{case}: proof_to_permit_ms={full_gap:.3f} resumed_to_permit_ms={after_gate:.3f} "
                          f"marker_committed={observed['committed']} final_walks={len(final_walks)}", flush=True)
                assert final_walks and all(locks == (False, False, False, False) for locks in final_walks)
                assert retirement_journal.read(marker) == dict(interrupted, phase="settled")
                if saved_intent:
                    assert not observed["committed"]
                    assert persist.folder_resume_intents[recovery_id] == identity
                    assert ControllerPersist.from_file(persisted_path).folder_resume_intents[recovery_id] == identity
                if request is not None:
                    assert not observed["committed"] and _inode_hash(final / "nested" / "payload") == expected
                    response = _settle_request(request, controller.process)
                    if case.endswith("stop"):
                        assert response.status_code == 409 and "not Queued or Downloading" in response.text
                elif case.endswith("refresh"):
                    assert not observed["committed"] and _inode_hash(final / "nested" / "payload") == expected
                    with patch.object(controller.path_refresh, "replace", return_value=None):
                        controller.process()
                    assert controller._path_pair_refresh.completed == prior_generation + 1
                elif case.endswith("rewrite"):
                    assert (final / "nested" / "payload").read_bytes() == b"fixture updated content"
                    deadline = time.monotonic() + 2
                    while not controller.placement_continuity.take_root_ready(PAIR, recovery_id):
                        assert time.monotonic() < deadline
                        time.sleep(0.005)
                    assert not observed["committed"]
                    assert recovery_id not in persist.final_move_succeeded_file_names, (
                        "accepted Final after a witnessed descendant changed"
                    )
                    assert not controller._Controller__settled_copies.projection_due
                elif case.endswith("parked"):
                    assert not stage.exists() and _inode_hash(final / "nested" / "payload") == expected
                elif not case.endswith("new-intent"):
                    assert not observed["committed"] and _inode_hash(final / "nested" / "payload") == expected
                    assert (stage / "late").read_bytes() == b"new staged payload"
            return
        if case in ("completion-resume", "completion-queue"):
            with patch.object(os, "scandir", held_final_recovery_read), \
                    ThreadPoolExecutor(max_workers=1) as processing, ThreadPoolExecutor(max_workers=1) as http:
                work = processing.submit(reach_recovery)
                try:
                    assert entered.wait(4)
                    assert work.result(timeout=0.5) is None
                    assert owners == [(False, False, False, False)]
                    if case == "completion-queue":
                        request = http.submit(app.post, f"/server/command/queue/{recovery_name}?" +
                                              urlencode({"file_id": recovery_id}), expect_errors=True)
                        deadline = time.monotonic() + 1
                        while controller._Controller__command_queue.empty() and time.monotonic() < deadline:
                            time.sleep(0.005)
                        assert not controller._Controller__command_queue.empty()
                    else:
                        identity = ("a" * 64, "b" * 64)
                        with persist.state_transaction():
                            persist.folder_resume_intents[recovery_id] = identity
                finally:
                    release.set()
                deadline = time.monotonic() + 2
                while not controller.placement_continuity.take_root_ready(PAIR, recovery_id):
                    assert time.monotonic() < deadline
                    time.sleep(0.005)
                assert recovery_id not in persist.final_move_succeeded_file_names
                assert recovery_id not in persist.downloaded_file_names
                assert retirement_journal.read(marker) == interrupted
                assert _inode_hash(final / "nested" / "payload") == expected and not stage.exists()
                if case == "completion-queue":
                    _settle_request(request, controller.process)
                else:
                    assert persist.folder_resume_intents[recovery_id] == identity
            return
        refresh_guard = patch.object(controller.path_refresh, "replace", return_value=None) \
            if parent_sync else nullcontext()
        committed = Event()
        projected = []
        completion_commit = controller.copy_recovery.commit
        if completion_proof:
            def observed_completion(*args):
                result = completion_commit(*args)
                if result:
                    committed.set()
                return result

            monkeypatch.setattr(controller.copy_recovery, "commit", observed_completion)
            projection = controller.copy_recovery.project

            def observe_refresh_after_commit(publications):
                owner = controller._Controller__settled_copies
                if not owner.projection_due:
                    return projection(publications)
                if saved_intent:
                    assert recovery_id not in ControllerPersist.from_file(persisted_path).folder_resume_intents
                generation = controller._path_pair_refresh.generation
                controller.path_refresh.refresh()
                assert not controller._path_pair_refresh.requested
                assert controller._path_pair_refresh.generation == generation
                assert controller._path_pair_refresh.deferred is not None
                if projecting_refresh:
                    publish_file = controller._command_completions().publish_placement

                    def refresh_during_projection(file, *args, **kwargs):
                        assert file.file_id == recovery_id
                        with ThreadPoolExecutor(max_workers=1) as refresh_thread:
                            refresh_thread.submit(controller.path_refresh.refresh).result(timeout=1)
                        assert controller._path_pair_refresh.generation == generation
                        assert not controller._path_pair_refresh.requested
                        return publish_file(file, *args, **kwargs)

                    with patch.object(CommandCompletions, "publish_placement", side_effect=refresh_during_projection):
                        projection(publications)
                else:
                    projection(publications)
                assert not owner.projection_due
                assert controller.transfer_authority.current_final_publication(controller._Controller__model.get_file(recovery_id))
                projected.append(generation)

            monkeypatch.setattr(controller.copy_recovery, "project", observe_refresh_after_commit)
            monkeypatch.setattr(controller.path_refresh, "replace", lambda: None)
        with patch.object(os, "scandir", held_final_recovery_read), patch.object(os, "fsync", held_marker_sync), \
                patch.object(persist, "_prepare_file", held_state_preparation), \
                patch.object(os, "replace", held_replacement), \
                patch.object(retirement_journal, "source_tree_snapshot", change_after_read), \
                refresh_guard, \
                patch.object(ControllerHandler, "_queue_action_timeout", return_value=3), \
                ThreadPoolExecutor(max_workers=1) as processing, ThreadPoolExecutor(max_workers=1) as http:
            turn = processing.submit(reach_recovery)
            try:
                if not entered.wait(4):
                    turn.result(timeout=1)
                    pytest.fail("automatic completion did not enter existing v2 replay")
                assert recovery_id not in persist.final_move_succeeded_file_names
                queued_at = time.monotonic()
                queue = http.submit(app.post, "/server/command/queue/peer?" + urlencode({"file_id": peer_id}),
                                    expect_errors=True)
                try:
                    turn.result(timeout=0.5)
                except TimeoutError:
                    assert not queue.done()
                    print(f"{peer_pair}: Queue pending {(time.monotonic() - queued_at) * 1000:.1f} ms", flush=True)
                    pytest.fail("startup v2 recovery still holds the disjoint Controller turn")
                assert owners == [(False, False, False, False)]
                assert _settle_request(queue, controller.process).status_code == 200
                print(f"{peer_pair}: Queue took {(time.monotonic() - queued_at) * 1000:.1f} ms", flush=True)
                peer_stage.parent.mkdir(exist_ok=True)
                versions = []
                for size in (20, 40, 60):
                    peer_stage.write_bytes(b"x" * size)
                    assert peer_stage.stat().st_size == size
                    controller._Controller__lftp.status.return_value = [_status(2, peer_pair, size)]
                    controller._lftp_status.next_poll_at = None
                    deadline = time.monotonic() + (3 if over_budget else 1)
                    while time.monotonic() < deadline:
                        controller.process()
                        page = app.get(f"/server/model/v1/pairs/{peer_pair}/roots").json
                        row, = (record for record in page["records"] if record["file_id"] == peer_id)
                        if row["transferred_size"] == size:
                            versions.append(page["model_version"])
                            break
                    else:
                        pytest.fail(f"peer did not publish {size} bytes during recovery")
                    assert not release.is_set()
                assert versions[0] < versions[1] < versions[2]
                if saved_intent:
                    assert ControllerPersist.from_file(persisted_path).folder_resume_intents[recovery_id] == identity
                current = retirement_journal.read(marker)
                assert current == (dict(interrupted, phase="settled")
                                   if parent_sync or case.startswith("settling-") else interrupted)
                if case in ("marker-replace", "completion-saved-intent-replace"):
                    child = ModelFile.build_file_id(recovery_name + "/nested", PAIR)
                    assert controller._reserve_move_attempt(child) is None
                if parent_sync:
                    child = ModelFile.build_file_id(recovery_name + "/nested", PAIR)
                    assert controller._reserve_move_attempt(child) is None
                    same = http.submit(app.post, f"/server/command/queue/{recovery_name}?" +
                                       urlencode({"file_id": recovery_id}), expect_errors=True)
                    blocked = _settle_request(same, controller.process)
                    assert blocked.status_code == 409 and "awaiting durable settlement" in blocked.text
                    prior = controller._path_pair_refresh.generation
                    controller.path_refresh.refresh()
                    assert not controller._path_pair_refresh.requested
                    assert controller._path_pair_refresh.generation == prior
                    assert controller._path_pair_refresh.deferred is not None
                if case in ("stage-arrives", "marker-temp-late"):
                    stage.mkdir()
                    (stage / "late").write_bytes(b"later Stage payload")
                elif case == "claim-arrives":
                    claim = Path(interrupted["claim"])
                    claim.mkdir()
                    (claim / "later").write_bytes(b"unowned Stage payload")
                elif case in ("final-changes", "final-changes-during-marker-sync") or saved_intent_rewrite:
                    change_final()
                elif case == "stop":
                    stop_url = f"/server/command/stop/{recovery_name}?" + urlencode({"file_id": recovery_id})
                    response = _settle_request(http.submit(app.post, stop_url, expect_errors=True), controller.process)
                    assert response.status_code == 409 and "not Queued or Downloading" in response.text
            finally:
                release.set()
                if "queue" in locals() and not queue.done():
                    turn.result(timeout=2)
                    _settle_request(queue, controller.process)
            turn.result(timeout=2)
            if late_large_replacement or case in ("final-changes-after-read", "completion-late-leaf", "settling-late-leaf"):
                # The Controller turn can finish while the proof worker is still
                # rewriting the fixture. Keep its hook installed until this root
                # has a result, then verify the intended mutation actually ran.
                deadline = time.monotonic() + 5
                while not controller.placement_continuity.take_root_ready(PAIR, recovery_id):
                    assert time.monotonic() < deadline, "late replacement proof did not finish"
                    time.sleep(0.005)
                assert (replaced_tail if late_large_replacement else changed_after_read).is_set()
            controller._Controller__lftp.status.return_value = []
            controller._lftp_status.next_poll_at = None
            if parent_sync:
                deadline = time.monotonic() + 2
                while (controller._path_pair_refresh.completed != prior + 1
                       and time.monotonic() < deadline):
                    controller.process()
                    time.sleep(0.005)
                assert controller._path_pair_refresh.completed == prior + 1
                for scan in scans[1:]:
                    scan.run_loop()
                builder.request_rebuild()
            if case == "final-changes-during-marker-sync":
                deadline = time.monotonic() + 2
                while not checked_after_sync.is_set() and time.monotonic() < deadline:
                    controller.process()
                    time.sleep(0.005)
                assert checked_after_sync.is_set()
        if case in ("stage-arrives", "marker-temp-late", "claim-arrives", "final-changes", "final-changes-after-read",
                    "final-changes-during-marker-sync", "completion-late-leaf", "settling-late-leaf") \
                or late_large_replacement or saved_intent_rewrite:
            for _ in range(10):
                controller.process()
            assert recovery_id not in persist.final_move_succeeded_file_names
            expected_phase = "settled" if case in (
                "final-changes-during-marker-sync", "completion-late-leaf", "settling-late-leaf",
            ) or late_large_replacement or saved_intent_rewrite else "deleting"
            assert retirement_journal.read(marker)["phase"] == expected_phase
            if case in ("stage-arrives", "marker-temp-late"):
                assert (stage / "late").read_bytes() == b"later Stage payload"
                assert _inode_hash(final / "nested" / "payload") == expected
            elif case == "claim-arrives":
                assert (claim / "later").read_bytes() == b"unowned Stage payload" and not stage.exists()
                assert _inode_hash(final / "nested" / "payload") == expected
            elif late_large_replacement:
                assert replaced_tail.is_set() and not stage.exists()
                assert (final / "z-tail" / "payload").read_bytes() == b"fixture late subtree"
                assert _inode_hash(final / "nested" / "payload") == expected
            else:
                assert not stage.exists() and (final / "nested" / "payload").read_bytes() == b"fixture updated content"
            if saved_intent_rewrite:
                assert persist.folder_resume_intents[recovery_id] == identity
                assert ControllerPersist.from_file(persisted_path).folder_resume_intents[recovery_id] == identity
            return
        deadline = time.monotonic() + (8 if over_budget else 3)
        while recovery_id not in persist.final_move_succeeded_file_names and time.monotonic() < deadline:
            controller.process()
            time.sleep(0.005)
        if completion_proof:
            assert committed.is_set()
            controller.process()
            generation, = projected
            if over_budget:
                deadline = time.monotonic() + 8
            while (controller._path_pair_refresh.completed != generation + 1
                   and time.monotonic() < deadline):
                controller.process()
                time.sleep(0.005)
            assert controller._path_pair_refresh.completed == generation + 1
        assert recovery_id in persist.final_move_succeeded_file_names
        assert retirement_journal.read(marker)["phase"] == "settled"
        assert not stage.exists() and _inode_hash(final / "nested" / "payload") == expected
        if saved_intent:
            assert recovery_id not in persist.folder_resume_intents
            assert recovery_id not in ControllerPersist.from_file(persisted_path).folder_resume_intents
    finally:
        fixture.doCleanups()
        fixture.tearDown()
        controller.exit()
        for scan in scans:
            scan.close_queues()


@pytest.mark.parametrize(("phase", "replacement"), [
    ("before-rename", None), ("after-rename", None), ("after-rename", "root"),
    ("after-rename", "leaf"), ("after-rename", "parent"), ("after-rename", "damaged"),
    ("after-settled", None), ("after-rename", "held-recovery"),
    ("after-resume-retirement", None), ("after-resume-retirement", "leaf"),
    ("after-native-commit", None), ("after-native-commit", "leaf"), ("after-native-commit", "refresh-handoff"),
    ("owned-after-reservation", None), ("owned-after-rename", None),
    ("owned-after-rename", "root"), ("owned-after-rename", "leaf"),
])
def test_fresh_controller_recovers_only_the_exact_native_directory(tmp_path, phase, replacement):
    spawned = multiprocessing.get_context("spawn").Process(
        target=_spawn_native_directory_at_rename_boundary, args=(tmp_path, phase),
    )
    spawned.start()
    try:
        spawned.join(8)
        assert spawned.exitcode == CRASH_EXIT
    finally:
        if spawned.is_alive():
            spawned.terminate()
            spawned.join(3)

    crash = json.loads((tmp_path / "directory-crash.json").read_text(encoding="utf-8"))
    target = "Already finalized"
    scope = NativeChildScope(PAIR, target)
    marker = tmp_path / "config" / scope.marker_name
    stage, final = (tmp_path / role / target for role in ("stage-root", "finalized-root"))
    reserved = phase == "owned-after-reservation"
    moved = phase != "before-rename" and not reserved
    conflicts = reserved or replacement in ("root", "leaf", "parent", "damaged")
    sibling = stage.parent / "Held sibling/keep.bin"
    untouched = _inode_hash(sibling)
    physical = final if moved else stage
    assert stage.exists() is not moved and final.exists() is (moved or reserved)
    assert physical.stat().st_ino == crash["directory_inode"]
    assert _inode_hash(physical / "volume/one.bin") == crash["identity"]
    if replacement == "root":
        retained = final.with_name("retained-original")
        final.rename(retained)
        shutil.copytree(retained, final, copy_function=shutil.copy2)
        assert final.stat().st_ino != crash["directory_inode"]
    elif replacement == "leaf":
        leaf = final / "volume/one.bin"
        old_leaf = leaf.with_suffix(".original")
        leaf.rename(old_leaf)
        shutil.copy2(old_leaf, leaf)
        old_leaf.unlink()
        assert final.stat().st_ino == crash["directory_inode"]
        assert _inode_hash(leaf)[1] != crash["identity"][1]
    elif replacement == "parent":
        old_parent = final.parent.with_name("original-final-parent")
        final.parent.rename(old_parent)
        final.parent.mkdir()
        (old_parent / target).rename(final)
        assert final.stat().st_ino == crash["directory_inode"]
    elif replacement == "damaged":
        marker.write_text("invalid v5 journal", encoding="utf-8")
    if moved:
        assert _inode_hash(final / "volume/one.bin")[2] == crash["identity"][2]
    if replacement == "held-recovery":
        peer_root = tmp_path / "source-root" / "Recovery peer"
        peer_root.mkdir()
        (peer_root / "one.bin").write_bytes(b"independent recovery peer")

    controller, scanners = _fresh_controller(tmp_path, ("stage-root", "source-root", "finalized-root"))
    controller._Controller__context.config.file_path = str(marker.parent / "settings.cfg")
    controller._Controller__updater.sync_persist_to_all_builders()
    owner = controller._Controller__native_children
    present_at_restart = _inode_hash(physical / "volume/one.bin")
    entered, release = Event(), Event()
    native_verify = retirement_journal._native_directory_matches
    native_handoff = retirement_journal.NativeRenameBinding.handoff

    def held_directory_proof(path, *args):
        if replacement == "held-recovery" and Path(path) == final and not entered.is_set():
            entered.set()
            assert release.wait(5)
        return native_verify(path, *args)

    def held_directory_handoff(binding, *args, **kwargs):
        if binding.path == str(marker):
            attempt = owner.find(scope.file_id)
            assert attempt is not None and attempt.has_projection() and not attempt.publication_confirmed
            assert scope.file_id in controller._Controller__persist.final_move_succeeded_file_names
            assert scope.file_id not in controller._final_moves.published
            entered.set()
            assert release.wait(5)
        return native_handoff(binding, *args, **kwargs)

    web_fixture = None
    try:
        for scanner in scanners:
            scanner.run_init()
            scanner.run_loop()
        if replacement == "refresh-handoff":
            with patch.object(retirement_journal.NativeRenameBinding, "handoff", held_directory_handoff):
                deadline = time.monotonic() + 3.0
                while not entered.is_set() and time.monotonic() < deadline:
                    controller.process()
                    entered.wait(0.005)
                assert entered.is_set()
                generation = controller._path_pair_refresh.generation
                controller.path_refresh.refresh(wait=False)
                with patch.object(controller.path_refresh, "replace", return_value=None):
                    controller.process()
                assert controller._path_pair_refresh.generation > generation
                assert not controller._path_pair_refresh.requested
                release.set()
                deadline = time.monotonic() + 3.0
                while owner.find(scope.file_id) is not None and time.monotonic() < deadline:
                    controller.process()
                    time.sleep(0.005)
                assert owner.find(scope.file_id) is None and not marker.exists()
                assert _inode_hash(final / "volume/one.bin") == present_at_restart
                assert _inode_hash(sibling) == untouched and not stage.exists()
                assert scope.file_id not in controller._final_moves.published
                persist = controller._Controller__persist
                assert scope.file_id in persist.final_move_succeeded_file_names
                assert scope.file_id in persist.downloaded_file_names
                assert scope.file_id in persist.stopped_file_names
                # The superseded attempt did not earn a new model publication or clear the prior failure.
                assert controller._Controller__model.get_file(scope.file_id).state is ModelFile.State.MOVE_FAILED
                return
        if replacement == "held-recovery":
            with patch.object(retirement_journal, "_native_directory_matches", held_directory_proof):
                deadline = time.monotonic() + 2.0
                while not entered.is_set() and time.monotonic() < deadline:
                    controller.process()
                    entered.wait(0.005)
                assert entered.is_set()
                web_fixture = web_fixtures.TestControllerHandler()
                web_fixture.setUp()
                web = WebAppBuilder(web_fixture.context, controller, web_fixture.auto_queue_persist, web_fixture.auth_store)
                web.controller_handler = ControllerHandler(controller, local_path=str(tmp_path))
                app = WebTestApp(web.build(), extra_environ={
                    "HTTP_AUTHORIZATION": "Bearer " + web_fixture.integration_admin_secret,
                })
                with ThreadPoolExecutor(max_workers=1) as network:
                    peer = ModelFile.build_file_id("Recovery peer", PAIR)
                    target_retry = _settle_request(network.submit(
                        app.post, f"/server/command/retry_move/Already%20finalized?{urlencode({'file_id': scope.file_id})}",
                        expect_errors=True,
                    ), controller.process)
                    assert target_retry.status_code == 409 and not release.is_set()
                    response = _settle_request(network.submit(
                        app.post, f"/server/command/queue/Recovery%20peer?{urlencode({'file_id': peer})}", expect_errors=True,
                    ), controller.process)
                    assert response.status_code == 200 and not release.is_set()
                    assert marker.is_file() and scope.file_id not in controller._Controller__persist.final_move_succeeded_file_names
                release.set()
        deadline = time.monotonic() + 3.0
        scans = 0
        first_generation = scanners[1].generation
        while time.monotonic() < deadline:
            controller.process()
            if replacement == "damaged":
                scanners[1].force_scan(PAIR)
                scanners[1].run_loop()
                scans += 1
            elif not scanners[1]._ScannerProcess__scan_target_queue.empty():
                scanners[1].run_loop()
            model = controller._Controller__model.get_file(scope.file_id)
            if not conflicts and not marker.exists() and model is not None:
                if not moved or model.state is ModelFile.State.DOWNLOADED:
                    break
            if conflicts and model is not None:
                assert model.state is not ModelFile.State.DOWNLOADED
                if replacement == "damaged" and scans >= 5 and owner.unresolved_root(PAIR, target):
                    break
                attempt = owner.find(scope.file_id)
                if attempt is not None and attempt.retry_at:
                    break
            time.sleep(0.005)
        persist = controller._Controller__persist
        assert _inode_hash(physical / "volume/one.bin") == present_at_restart
        assert _inode_hash(sibling) == untouched
        assert stage.exists() is not moved and final.exists() is (moved or reserved)
        if reserved:
            assert final.stat().st_ino == crash["reservation_inode"] and not list(final.iterdir())
            assert retirement_journal.read(str(marker))["phase"] == "intent"
            assert owner.unresolved_root(PAIR, target)
        assert marker.exists() is conflicts
        expected_marker = moved and (not conflicts or phase == "after-native-commit")
        assert (scope.file_id in persist.final_move_succeeded_file_names) is expected_marker
        assert scope.file_id in persist.stopped_file_names
        assert model is not None
        if moved:
            assert (model.state is ModelFile.State.DOWNLOADED) is not conflicts
        if replacement == "damaged":
            assert scanners[1].generation >= first_generation + 5
    finally:
        release.set()
        controller.exit()
        for scanner in scanners:
            scanner.close_queues()
        if web_fixture is not None:
            web_fixture.tearDown()
            web_fixture.doCleanups()


@pytest.mark.parametrize(("phase", "change"), [
    ("before_rename", None), ("after_rename", None), ("after_settled", None),
    ("after_handoff", None), ("after_rename", "final"), ("after_rename", "parent"),
    ("after_rename", "damage"), ("after_rename", "siblings"),
    ("after_rename", "inventory"), ("after_rename", "held-restart"), ("after_rename", "repaired-damage"),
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
    elif change in ("damage", "repaired-damage"):
        marker = _native_marker(tmp_path)
        receipt_bytes = marker.read_bytes()
        marker.write_text("invalid receipt")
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
        config_path = controller._placement_paths.config
        assert config_path is not None and paths is not None
        binding = NativeChildScope(PAIR, sibling).bind(config_path, controller._placement_paths.remote(PAIR), paths)
        prepared = binding.prepare(staged_sibling.stat())
        assert prepared.record is not None
        placement_publication.rename_no_replace(str(staged_sibling), str(final_sibling))
        replacement = final_sibling.with_suffix(".fixture")
        replacement.write_bytes(final_sibling.read_bytes())
        os.utime(replacement, ns=(final_sibling.stat().st_atime_ns, final_sibling.stat().st_mtime_ns))
        os.replace(replacement, final_sibling)
        sibling_final = _inode_hash(final_sibling)
    native_fsync = os.fsync
    relevant_parent_syncs = []
    replay_entered, release_replay = Event(), Event()

    def record_sync(descriptor):
        directory = os.readlink(f"/proc/self/fd/{descriptor}")
        if directory in (str(stage), str(final)):
            relevant_parent_syncs.append(directory)
            if change == "held-restart" and not replay_entered.is_set():
                replay_entered.set()
                assert release_replay.wait(5), "native recovery hold expired"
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
                    assert not controller.scans.reconciled(PAIR)
                    assert CHILD_ID not in persist.downloaded_file_names
                    assert _native_marker(tmp_path).is_file() and not relevant_parent_syncs
            if change == "repaired-damage":
                accumulator = controller._Controller__progressive_local_scan_state
                deadline = time.monotonic() + 2.0
                while not accumulator.has_root_move_invalidation(PAIR, ROOT) and time.monotonic() < deadline:
                    controller.process()
                    scans[1].run_loop()
                    time.sleep(0.005)
                assert accumulator.has_root_move_invalidation(PAIR, ROOT)
                previous = scans[1]
                replacement = ScannerProcess(MultiPathLocalScanner([
                    LocalScanner(str(final.parent), False, staging_path=str(stage.parent), path_pair_id=PAIR),
                ]), 0, False)
                scans[1] = controller._Controller__local_scan_process = replacement
                previous.close_queues()
                assert replacement.session_token != previous.session_token
                replacement.run_init()
                replacement.run_loop()
                controller.process()
                assert accumulator.session_token == replacement.session_token
                assert accumulator.has_root_move_invalidation(PAIR, ROOT)
                assert CHILD_ID not in persist.downloaded_file_names and not relevant_parent_syncs
                marker.write_bytes(receipt_bytes)
            if change == "held-restart":
                deadline = time.monotonic() + 2.0
                while not replay_entered.is_set() and time.monotonic() < deadline:
                    controller.process()
                    replay_entered.wait(0.005)
                assert replay_entered.is_set()
                peer = ModelFile.build_file_id("peer", PAIR)
                web_fixture = web_fixtures.TestControllerHandler()
                web_fixture.setUp()
                web = WebAppBuilder(web_fixture.context, controller, web_fixture.auto_queue_persist, web_fixture.auth_store)
                web.controller_handler = ControllerHandler(controller, local_path=str(tmp_path))
                app = WebTestApp(web.build(), extra_environ={
                    "HTTP_AUTHORIZATION": "Bearer " + web_fixture.integration_admin_secret,
                })
                with ThreadPoolExecutor(max_workers=1) as network:
                    try:
                        request = network.submit(app.post, f"/server/command/queue/peer?{urlencode({'file_id': peer})}",
                                                 expect_errors=True)
                        assert _settle_request(request, controller.process).status_code == 200
                        assert CHILD_ID not in persist.downloaded_file_names
                        assert retirement_journal.read(str(_native_marker(tmp_path)))["phase"] == "intent"
                    finally:
                        release_replay.set()
            deadline = time.monotonic() + 4.0
            while time.monotonic() < deadline:
                controller.process()
                # This manually driven scanner should consume requested work,
                # not invent a generation on every Controller tick. Startup
                # Stage listings must be adopted by the scan that requested them.
                if not scans[1]._ScannerProcess__scan_target_queue.empty():
                    scans[1].run_loop()
                pending = controller._Controller__native_children.find(CHILD_ID)
                ready = controller.scans.reconciled(PAIR) and controller._startup_recovery.complete
                if (ready
                        and final_child.is_file()
                        and (pending is None or pending.retry_at)
                        and (_native_marker(tmp_path).exists() is (change in ("damage", "final", "parent")))):
                    current_root = controller._Controller__model.get_file(ROOT_ID)
                    current_child = next((entry for entry in current_root.iter_children() if entry.name == CHILD), None)
                    downloaded = current_child is not None and current_child.state is ModelFile.State.DOWNLOADED
                    if downloaded is (change in (None, "inventory", "held-restart", "repaired-damage")):
                        break
                time.sleep(0.005)
        assert controller.scans.reconciled(PAIR)
        assert controller._startup_recovery.complete
        assert not staged_child.exists() and _inode_hash(final_child) == before_restart
        assert all(_inode_hash(tmp_path / path) == identity for path, identity in crash["untouched"].items())
        assert [stage.joinpath("untouched-dir").stat().st_ino, final.joinpath("untouched-dir").stat().st_ino] == crash["siblings"]
        recovered = change in (None, "inventory", "siblings", "held-restart", "repaired-damage") and phase != "after_handoff"
        assert (CHILD_ID in persist.downloaded_file_names) is recovered
        assert ROOT_ID not in persist.downloaded_file_names
        assert (CHILD_ID in persist.final_move_succeeded_file_names) is recovered
        assert (set(relevant_parent_syncs) == {str(stage), str(final)}) is recovered
        assert _native_marker(tmp_path).exists() is (change in ("damage", "final", "parent"))
        published = controller._Controller__model.get_file(ROOT_ID)
        child = next(entry for entry in published.iter_children() if entry.name == CHILD)
        assert (child.state is ModelFile.State.DOWNLOADED) is (change in (None, "inventory", "held-restart", "repaired-damage"))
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
        release_replay.set()
        controller.exit()
        for scanner in scans:
            scanner.close_queues()


@pytest.mark.parametrize("control", ["stop", "stop-clear-eio", "refresh", "unsupported", "rename-fallback", "foreign", "source-replaced"])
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
    native_rename = placement_publication.strict_placement_rename
    intent_ready, release_intent = Event(), Event()
    cleanup_error = Event()
    rename_rejections = []

    def after_intent(path, record):
        native_write(path, record)
        if record["version"] == 4 and record["phase"] == "intent" and not intent_ready.is_set():
            intent_ready.set()
            assert release_intent.wait(5), "native intent hold expired"

    def directory_sync(path, **kwargs):
        if control == "unsupported" and path == str(tmp_path):
            raise OSError(errno.ENOTSUP, "fixture filesystem cannot sync the journal directory")
        if (control == "stop-clear-eio" and path == str(tmp_path) and intent_ready.is_set()
                and not _native_marker(tmp_path).exists() and not cleanup_error.is_set()):
            cleanup_error.set()
            raise OSError(errno.EIO, "fixture sync failed after the untouched intent was unlinked")
        native_sync(path, **kwargs)

    def reject_native_capability(source, destination):
        if control == "rename-fallback" and os.path.realpath(source) == str(staged_child):
            rename_rejections.append(errno.EXDEV)
            return OSError(errno.EXDEV, "fixture native rename capability rejection")
        return native_rename(source, destination)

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
                patch.object(retirement_journal, "sync_directory", side_effect=directory_sync), \
                patch.object(placement_publication, "strict_placement_rename", side_effect=reject_native_capability):
            controller.process()
            try:
                if control != "unsupported":
                    assert intent_ready.wait(2)
                    assert _inode_hash(staged_child) == expected and not final_child.exists()
                if control in ("stop", "stop-clear-eio"):
                    web_fixture = web_fixtures.TestControllerHandler()
                    web_fixture.setUp()
                    web = WebAppBuilder(web_fixture.context, controller, web_fixture.auto_queue_persist, web_fixture.auth_store)
                    web.controller_handler = ControllerHandler(controller, local_path=str(tmp_path))
                    app = WebTestApp(web.build(), extra_environ={
                        "HTTP_AUTHORIZATION": "Bearer " + web_fixture.integration_admin_secret,
                    })
                    controller._pending_completions.add((ROOT, PAIR, PAIR))
                    seed_completion_progress(controller, ROOT_ID, publications=_PendingCompletionPublication(
                        ActiveProgressOverlay(100, 100, None, None), (3, "MIRROR"),
                    ))
                    with ThreadPoolExecutor(max_workers=1) as network:
                        request = network.submit(app.post, f"/server/command/stop/{ROOT}?{urlencode({'file_id': ROOT_ID})}",
                                                 expect_errors=True)
                        assert _settle_request(request, controller.process).status_code == 200
                    assert controller._Controller__is_explicitly_stopped(ROOT, PAIR)
                elif control == "refresh":
                    old_generation = controller._path_pair_refresh.generation
                    controller.path_refresh.refresh(wait=False)
                    replacement = tmp_path / "new-final"
                    replacement.mkdir()

                    def replace_fixture_root():
                        controller._Controller__path_pairs_by_id[PAIR] = PathPair(
                            str(remote), str(replacement), name=PAIR, id=PAIR, enabled=False,
                        )

                    with patch.object(controller.path_refresh, "replace", side_effect=replace_fixture_root):
                        controller.process()
                    assert controller._path_pair_refresh.generation > old_generation
                elif control == "foreign":
                    final_child.write_bytes(b"foreign file retained by no-replace")
                elif control == "source-replaced":
                    original = tmp_path / "retained-stage"
                    staged_child.rename(original)
                    staged_child.write_bytes(original.read_bytes())
                    os.utime(staged_child, ns=(original.stat().st_atime_ns, original.stat().st_mtime_ns))
                    assert _inode_hash(staged_child)[1] != expected[1]
            finally:
                release_intent.set()
            deadline = time.monotonic() + 3
            while time.monotonic() < deadline:
                controller.process()
                attempt = controller._Controller__native_children.find(CHILD_ID)
                if control in ("foreign", "source-replaced") and attempt is not None and attempt.retry_at:
                    break
                if attempt is None and (control in ("stop", "stop-clear-eio", "refresh")
                                        or CHILD_ID in persist.downloaded_file_names):
                    break
                time.sleep(0.005)
        assert (CHILD_ID in persist.downloaded_file_names) is (control in ("unsupported", "rename-fallback"))
        if control in ("unsupported", "rename-fallback"):
            assert _inode_hash(final_child)[2] == expected[2] and not staged_child.exists()
            if control == "unsupported":
                assert _inode_hash(final_child) == expected
            else:
                assert rename_rejections == [errno.EXDEV]
        else:
            assert _inode_hash(staged_child)[2] == expected[2]
            if control == "source-replaced":
                assert _inode_hash(original) == expected
            else:
                assert _inode_hash(staged_child) == expected
            if control == "foreign":
                assert final_child.read_bytes() == b"foreign file retained by no-replace"
            else:
                assert not final_child.exists()
        assert _native_marker(tmp_path).exists() is (control in ("foreign", "source-replaced"))
        assert cleanup_error.is_set() is (control == "stop-clear-eio")
        if control in ("stop", "stop-clear-eio", "refresh"):
            assert CHILD_ID not in controller._move_attempts.entries
        if control == "refresh":
            assert not (replacement / ROOT / CHILD).exists()
    finally:
        release_intent.set()
        controller.exit()
        for scan in scans:
            scan.close_queues()


def test_native_child_rebinds_after_only_final_parent_is_replaced(tmp_path):
    controller, scans, roots, _, _, _, target, _ = _collision_controller(tmp_path, PAIR)
    stage, remote, final = roots[PAIR]
    source = stage / ROOT / CHILD
    destination = final / ROOT / CHILD
    old_parent = final / "retained-original-parent"
    remote_child = (remote / ROOT / "remaining.bin").rename(remote / ROOT / CHILD)
    expected_final_root = final.stat()
    persist = controller._Controller__persist
    persist.move_failure_counts[target] = Controller._Controller__MAX_MOVE_FAILURES
    controller._Controller__model_builder.set_move_failed_files({target})
    native_write = retirement_journal.write
    intent_ready, release_intent = Event(), Event()

    def hold_first_intent(path, record):
        native_write(path, record)
        if path == str(_native_marker(tmp_path)) and record["phase"] == "intent" and not intent_ready.is_set():
            intent_ready.set()
            assert release_intent.wait(5), "Final parent replacement did not finish"

    try:
        for scanner in scans:
            scanner.run_init()
            scanner.run_loop()
        controller.runtime_turn.run()
        shutil.copy2(remote_child, source)
        expected_source = _inode_hash(source)
        expected_stage_parent = source.parent.stat()
        original_final_parent = destination.parent.stat()
        local_process = scans[1]
        local_process.force_scan(PAIR)
        local_process.run_loop()
        with patch.object(retirement_journal, "write", side_effect=hold_first_intent), \
                patch.object(local_process, "force_scan", wraps=local_process.force_scan) as requested:
            controller.runtime_turn.run()
            assert intent_ready.wait(3)
            marker = _native_marker(tmp_path)
            intent = retirement_journal.read(str(marker))
            assert intent is not None and intent["phase"] == "intent"
            destination.parent.rename(old_parent)
            destination.parent.mkdir()
            assert os.path.samestat(expected_final_root, final.stat())
            assert os.path.samestat(expected_stage_parent, source.parent.stat())
            assert os.path.samestat(original_final_parent, old_parent.stat())
            assert not os.path.samestat(original_final_parent, destination.parent.stat())
            assert _inode_hash(source) == expected_source
            assert not destination.exists()
            assert retirement_journal.read(str(marker)) == intent
            release_intent.set()

            seen_requests = requested.call_count
            deadline = time.monotonic() + 8
            while time.monotonic() < deadline:
                if requested.call_count != seen_requests:
                    seen_requests = requested.call_count
                    local_process.run_loop()
                controller.runtime_turn.run()
                if destination.is_file() and not source.exists() and not marker.exists():
                    break
                time.sleep(.005)
            assert not (old_parent / CHILD).exists()
            assert (old_parent / "completed.bin").is_file()
            if not destination.exists():
                assert _inode_hash(source) == expected_source
            remaining = retirement_journal.read(str(marker))
            attempts = controller._Controller__native_children.snapshot()
            assert destination.is_file(), (
                "Exact Stage remains untouched and Final is empty",
                remaining is not None and remaining["phase"],
                [(attempt.scope.file_id, bool(attempt.retry_at)) for attempt in attempts],
            )
            assert _inode_hash(destination)[2] == expected_source[2]
            assert not source.exists() and not marker.exists()
            assert CHILD_ID in persist.downloaded_file_names
    finally:
        release_intent.set()
        controller.exit()
        for scanner in scans:
            scanner.close_queues()
