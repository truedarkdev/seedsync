"""Exercise Retry Move collision custody through authenticated HTTP."""
from concurrent.futures import ThreadPoolExecutor, TimeoutError
from contextlib import ExitStack
from datetime import datetime, timedelta
import errno
import hashlib
import inspect
import json
import multiprocessing
import os
from pathlib import Path
import sys
from threading import Event
import time
from urllib.parse import quote, urlencode
from unittest.mock import Mock, patch

import pytest
from webtest import TestApp as WebTestApp

from controller import Controller, ControllerPersist, collision_claim
from controller.placement_artifacts import StagingArtifactBlocked, StagingArtifactScope
from lftp import Lftp
from model import ModelFile
from system import SystemFile
from tests.integration.test_web.test_handler import test_controller as web_fixtures
from tests.integration.test_web.test_handler.test_native_child_retirement import _fresh_controller, _inode_hash
from tests.integration.test_web.test_handler.test_retry_move_finalized_root import _settle_request
from tests.unittests.test_controller.test_private_copy_controller_isolation import _collision_controller, _status
from web import WebAppBuilder
from web.handler.controller import ControllerHandler


def test_native_stage_artifact_scope_uses_admitted_remote_names(tmp_path):
    source = tmp_path / "folder"
    source.mkdir()
    remote = SystemFile("folder", 3, is_dir=True)
    remote.children.extend(SystemFile(name, 1) for name in ("notes", "notes.lftp", "video"))
    scope = StagingArtifactScope(str(tmp_path), str(source), remote)
    guard = collision_claim.placement_publication.reject_nested_mounts_or_reparse_points
    (source / "notes.lftp").write_bytes(b"n")
    witness = guard(str(source), artifacts=scope)
    witness.require_current()

    (source / "video.lftp").write_bytes(b"v")
    with pytest.raises(StagingArtifactBlocked):
        witness.require_current()
    with pytest.raises(StagingArtifactBlocked):
        guard(str(source), artifacts=scope)
    (source / "video.lftp").unlink()
    (source / "notes.lftp-pget-status").write_bytes(b"s")
    with pytest.raises(StagingArtifactBlocked):
        guard(str(source), artifacts=scope)


def _crash_at_earlier_rmdir(sandbox, removed):
    native_rmdir = os.rmdir
    stage = sandbox / "stage" / "collision"
    final = sandbox / "final" / "collision"
    relative = Path("season/episodes/completed.bin")
    persist = ControllerPersist()
    persist.move_failure_counts[ModelFile.build_file_id("collision", "pair-a")] = Controller._Controller__MAX_MOVE_FAILURES
    persist.to_file(str(sandbox / "controller.persist"))

    def exit_at_rmdir(path, *, dir_fd=None):
        if path != "a-earlier" or dir_fd is None or os.readlink(f"/proc/self/fd/{dir_fd}") != str(stage):
            return native_rmdir(path, dir_fd=dir_fd)
        assert not list(stage.rglob(".seedsync-retire-*"))
        assert (stage / relative).read_bytes() == (final / relative).read_bytes()
        if removed:
            native_rmdir(path, dir_fd=dir_fd)
        assert (stage / path).exists() is not removed and (final / path).is_dir()
        (sandbox / "prefix-identities").write_text(
            json.dumps([_inode_hash(stage / relative), _inode_hash(final / relative)]), encoding="utf-8",
        )
        os._exit(79)

    with patch.object(os, "rmdir", side_effect=exit_at_rmdir) as wrapped, \
            patch.object(os, "supports_dir_fd", os.supports_dir_fd | {wrapped}):
        test_held_first_retry_move_claim_keeps_peer_http_queue_and_progress_live(
            sandbox, "pair-a", "first-merge-walk-sibling-earlier",
        )


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="requires descriptor-relative Stage removal")
@pytest.mark.parametrize("removed", (False, True))
def test_restart_on_either_side_of_earlier_empty_removal(tmp_path, removed):
    child = multiprocessing.get_context("spawn").Process(target=_crash_at_earlier_rmdir, args=(tmp_path, removed))
    child.start()
    try:
        child.join(10)
        assert child.exitcode == 79
    finally:
        if child.is_alive():
            child.terminate()
            child.join(3)

    stage = tmp_path / "stage" / "collision"
    final = tmp_path / "final" / "collision"
    relative = Path("season/episodes/completed.bin")
    assert (stage / "a-earlier").exists() is not removed and (final / "a-earlier").is_dir()
    identities = json.loads((tmp_path / "prefix-identities").read_text(encoding="utf-8"))
    assert [list(_inode_hash(stage / relative)), list(_inode_hash(final / relative))] == identities
    controller, scans = _fresh_controller(tmp_path)
    persist = controller._Controller__persist
    target = ModelFile.build_file_id("collision", "pair-a")
    try:
        for scan in scans:
            scan.run_init()
            scan.run_loop()
        controller.process()
        assert controller.is_path_pair_reconciled("pair-a")
        assert controller._Controller__model.get_file(target).state is not ModelFile.State.DOWNLOADED
        assert target not in persist.downloaded_file_names and not list(stage.rglob(".seedsync-retire-*"))
        assert [list(_inode_hash(stage / relative)), list(_inode_hash(final / relative))] == identities
    finally:
        controller.exit()
        for scan in scans:
            scan.close_queues()


@pytest.mark.skipif(os.name != "posix", reason="requires native collision custody")
@pytest.mark.parametrize(("peer_pair", "case"), (
    ("pair-a", "complete"), ("pair-b", "complete"), ("pair-a", "stop"),
    ("pair-a", "first-merge-walk"), ("pair-b", "first-merge-walk"),
    ("pair-a", "first-merge-walk-stop"), ("pair-a", "first-merge-walk-rename-stop"),
    ("pair-a", "first-merge-walk-refresh"), ("pair-a", "first-merge-walk-final-replaced"),
    ("pair-a", "first-merge-walk-late-mount"), ("pair-a", "first-merge-walk-late-stage"),
    ("pair-a", "first-merge-walk-sibling"), ("pair-b", "first-merge-walk-sibling"),
    ("pair-a", "first-merge-walk-sibling-stop"),
    ("pair-a", "first-merge-walk-sibling-multiple"),
    ("pair-a", "first-merge-walk-sibling-earlier"), ("pair-b", "first-merge-walk-sibling-earlier"),
    ("pair-a", "first-merge-walk-sibling-earlier-stop"),
    ("pair-a", "first-merge-walk-sibling-earlier-payload"),
    ("pair-a", "first-merge-walk-sibling-earlier-final-replaced"),
    ("pair-a", "first-merge-walk-sibling-earlier-native-rmdir"), ("pair-b", "first-merge-walk-sibling-earlier-native-rmdir"),
    ("pair-a", "first-merge-walk-sibling-earlier-native-rmdir-stop"),
    ("pair-a", "first-merge-walk-sibling-earlier-native-rmdir-payload"),
    ("pair-a", "first-merge-walk-sibling-earlier-artifact-walk"),
    ("pair-b", "first-merge-walk-sibling-earlier-artifact-walk"),
    ("pair-a", "first-merge-walk-sibling-earlier-artifact-walk-stop"),
    ("pair-a", "first-merge-walk-sibling-earlier-artifact-walk-arrival"),
    ("pair-a", "first-merge-walk-sibling-earlier-artifact-after-stage"),
    ("pair-a", "first-merge-walk-sibling-earlier-artifact-after-sidecar"),
    ("pair-a", "refresh"), ("pair-a", "shutdown"), ("pair-a", "rename-stop"),
    ("pair-a", "renew-census"), ("pair-a", "final-replaced"), ("pair-a", "unscoped-owner"),
    ("pair-a", "final-merge"), ("pair-b", "final-merge"),
    ("pair-a", "final-merge-error"), ("pair-a", "final-merge-replaced"),
    ("pair-a", "final-merge-refresh"), ("pair-a", "final-merge-stop"), ("pair-a", "final-merge-late-replaced"),
    ("pair-a", "final-merge-scan-failure"), ("pair-a", "final-merge-shutdown"),
    ("pair-a", "final-merge-nested"), ("pair-b", "final-merge-nested"),
    ("pair-a", "final-merge-nested-deep"), ("pair-a", "final-merge-nested-error"),
    ("pair-a", "final-merge-nested-replaced"), ("pair-a", "final-merge-nested-stop"),
    ("pair-a", "final-merge-nested-late-stage"),
    ("pair-a", "final-merge-nested-empty-sibling"),
    ("pair-a", "final-merge-nested-mount-scan-sibling"), ("pair-b", "final-merge-nested-mount-scan-sibling"),
    ("pair-a", "final-merge-nested-mount-scan-sibling-stop"),
    ("pair-a", "final-merge-nested-mount-scan-sibling-tree"),
    ("pair-a", "final-merge-nested-mount-scan-sibling-artifact-walk"),
    ("pair-b", "final-merge-nested-mount-scan-sibling-artifact-walk"),
    ("pair-a", "final-merge-nested-mount-scan-sibling-artifact-after-stage"),
    ("pair-a", "final-merge-nested-executor-rejected"), ("pair-a", "final-merge-nested-rejected-shutdown"),
    ("pair-a", "final-merge-nested-mount-scan"), ("pair-b", "final-merge-nested-mount-scan"),
    ("pair-a", "final-merge-nested-mount-scan-stage-arrived"), ("pair-a", "final-merge-nested-mount-scan-final-replaced"),
    ("pair-a", "final-merge-nested-mount-scan-stop"), ("pair-a", "final-merge-nested-mount-scan-refresh"),
    ("pair-a", "final-merge-nested-mount-scan-late-mount"),
    ("pair-a", "final-merge-nested-mount-scan-stage-replaced"),
    ("pair-a", "final-merge-nested-mount-scan-submit-rejected"),
    ("pair-a", "final-merge-nested-mount-scan-expired-admitted"),
    ("pair-a", "final-merge-nested-mount-scan-stop-before-commit"),
    ("pair-a", "final-merge-nested-mount-scan-stop-after-permit"),
    ("pair-a", "final-merge-nested-mount-scan-new-floor"),
    ("pair-a", "final-merge-nested-mount-scan-ancestor"),
    ("pair-b", "final-merge-nested-mount-scan-ancestor"),
    ("pair-a", "final-merge-nested-mount-scan-ancestor-new-stage"),
    ("pair-a", "final-merge-nested-mount-scan-ancestor-stop"),
    ("pair-a", "final-merge-nested-mount-scan-ancestor-late-mount"),
    ("pair-a", "final-merge-nested-mount-scan-ancestor-root"),
))
def test_held_first_retry_move_claim_keeps_peer_http_queue_and_progress_live(tmp_path, peer_pair, case):
    first_walk = case.startswith("first-merge-walk")
    if (first_walk or "mount-scan-sibling" in case) and not sys.platform.startswith("linux"):
        pytest.skip("worker topology proof requires Linux")
    controller, scans, roots, source, destination, contents, target, peer = _collision_controller(tmp_path, peer_pair)
    stage, remote, final = roots["pair-a"]
    first_walk_sibling = case.startswith("first-merge-walk-sibling")
    earlier_sibling = case.startswith("first-merge-walk-sibling-earlier")
    artifact_walk = "-artifact-walk" in case
    artifact_after_sidecar = case.endswith("-artifact-after-sidecar")
    artifact_after_stage = case.endswith("-artifact-after-stage") or artifact_after_sidecar
    multiple_collisions = case.endswith("-sibling-multiple")
    first_walk_rename = case == "first-merge-walk-rename-stop" or artifact_after_sidecar
    nested = first_walk or case.startswith("final-merge-nested")
    nested_error = case == "final-merge-nested-error"
    empty_sibling = case == "final-merge-nested-empty-sibling" or "mount-scan-sibling" in case
    sibling = first_walk_sibling or empty_sibling
    mount_scan = first_walk or case.startswith("final-merge-nested-mount-scan")
    nested_sibling = case.endswith("-sibling-tree")
    ancestor_scan = nested_sibling or case.startswith("final-merge-nested-mount-scan-ancestor")
    root_scan = case == "final-merge-nested-mount-scan-ancestor-root"
    empty_submit_rejection = case == "final-merge-nested-mount-scan-submit-rejected"
    stop_before_commit = case == "final-merge-nested-mount-scan-stop-before-commit"
    stop_after_permit = case == "final-merge-nested-mount-scan-stop-after-permit"
    final_tree = final / "collision"
    nested_syncs = []
    if nested:
        relative = Path("season/episodes" if mount_scan or case == "final-merge-nested-deep" else "season")

        def nest(leaf):
            nested_leaf = leaf.parent / relative / leaf.name
            nested_leaf.parent.mkdir(parents=True)
            return leaf.rename(nested_leaf)

        source, destination = nest(source), nest(destination)
        nest(remote / "collision" / source.name)
    if first_walk:
        for index in range(128):
            (destination.parent / f"wide-{index:03d}").mkdir()
    if nested_error or empty_sibling or first_walk_sibling or case in (
            "final-merge-nested-executor-rejected", "final-merge-nested-rejected-shutdown"):
        later_stage = stage / "collision" / ("a-earlier" if earlier_sibling else "z-later")
        later_remote = remote / "collision" / later_stage.name
        later_final = final_tree / later_stage.name
        for later in (later_stage, later_remote, later_final):
            later.mkdir()
            if nested_sibling:
                (later / "another").mkdir()
            if multiple_collisions:
                item = later / "next.bin"
                item.write_bytes(b"second collision")
                os.utime(item, ns=(1_700_000_000_000_000_000,) * 2)
        later_identity = later_stage.stat().st_ino, later_final.stat().st_ino
    if artifact_after_stage:
        for root in (stage, remote, final):
            (root / "collision" / "z-tail").mkdir()
    additional = remote / "collision" / "remaining.bin"
    additional_final = final / "collision" / additional.name
    additional_final.write_bytes(additional.read_bytes())
    os.utime(additional_final, ns=(additional.stat().st_atime_ns, additional.stat().st_mtime_ns))
    original_ino, final_ino = source.stat().st_ino, destination.stat().st_ino
    stage_parent_ino = source.parent.stat().st_ino
    digest = hashlib.sha256(destination.read_bytes()).hexdigest()
    persist = controller._Controller__persist
    builder = controller._Controller__model_builder
    persist.move_failure_counts[target] = Controller._Controller__MAX_MOVE_FAILURES
    builder.set_move_failed_files({target})
    status_deadline = datetime.now() + timedelta(seconds=30)
    controller._Controller__lftp_status_cache_expires_at = status_deadline
    controller._Controller__next_lftp_status_poll_at = status_deadline
    controller._Controller__last_lftp_statuses = []
    census_armed, census_entered, census_release = Event(), Event(), Event()
    if case in ("renew-census", "unscoped-owner"):
        backend = Lftp.__new__(Lftp)
        backend._Lftp__last_status_poll_healthy = True
        backend._Lftp__net_socket_buffer = ""
        backend.raise_pending_error = Mock()
        backend.queue = Mock(return_value=True)
        backend.exit = Mock()
        backend.force_close = Mock()
        backend.status = Mock(return_value=[])

        def native_census(**_kwargs):
            if census_armed.is_set():
                census_entered.set()
                assert census_release.wait(5)
            return backend.status.return_value, True, True

        backend._status_with_private_census = Mock(side_effect=native_census)
        controller._Controller__lftp = backend

    web_fixture = web_fixtures.TestControllerHandler()
    web_fixture.setUp()
    web = WebAppBuilder(web_fixture.context, controller, web_fixture.auto_queue_persist, web_fixture.auth_store)
    web.controller_handler = ControllerHandler(controller, local_path=str(tmp_path))
    wsgi = web.build()

    def post(action, name, file_id):
        app = WebTestApp(wsgi, extra_environ={"HTTP_AUTHORIZATION": "Bearer " + web_fixture.integration_admin_secret})
        url = f"/server/command/{action}/{quote(name)}?{urlencode({'file_id': file_id})}"
        return app.post(url, expect_errors=True)

    held, release, queue_ingress = Event(), Event(), Event()
    commit_entered, release_commit, stop_ingress = Event(), Event(), Event()
    times, queue_responses, retry_callbacks = [], [], []
    final_merge = case.startswith("final-merge")
    real_queue = controller.queue_command

    def detect_queue(command):
        if final_merge and command.filename == target and command.action == Controller.Command.Action.RETRY_MOVE:
            callback = command.callbacks[0]
            callback.on_success = Mock(wraps=callback.on_success)
            callback.on_failure = Mock(wraps=callback.on_failure)
            retry_callbacks.append(callback)
        real_queue(command)
        if command.filename == peer and command.action == Controller.Command.Action.QUEUE:
            queue_ingress.set()
        if command.filename == target and command.action == Controller.Command.Action.STOP:
            stop_ingress.set()

    def controller_turn():
        controller.process()
        settlement = getattr(controller, "_Controller__collision_settlement", None)
        if settlement is not None and getattr(settlement.scope, "scan_deadline", None) is not None:
            scans[1].run_loop()
            controller._Controller__updater.update()

    try:
        for scan in scans:
            scan.run_init()
            scan.run_loop()
        controller.process()
        assert all(controller.is_path_pair_reconciled(pair) for pair in roots)
        assert controller._Controller__model.get_file(target).state is ModelFile.State.MOVE_FAILED
        assert builder.has_verified_staging_collision_remote_identity(target)
        if multiple_collisions:
            assert len(builder.get_staging_collision_relative_paths(target)) == 2
        initial_peer_bytes = None
        if first_walk:
            controller._Controller__ensure_collision_worker_state()
            initial_peer_bytes = controller.get_model_root_updates(peer_pair, [peer])["records"][0]["transferred_size"]

        with patch.object(controller, "queue_command", side_effect=detect_queue), \
                ThreadPoolExecutor(max_workers=2) as requests, ThreadPoolExecutor(max_workers=1) as processing:
            native_fsync = os.fsync
            native_scandir = os.scandir
            rename = collision_claim.placement_publication.rename_no_replace
            if final_merge:
                first = _settle_request(requests.submit(post, "retry_move", "collision", target), controller_turn)
                assert (first.status_code, first.text) == (409, "Move retry is temporarily unavailable")
                prior = controller._Controller__collision_compare_claim
                assert isinstance(prior, collision_claim.CollisionClaim) and Path(prior.private).stat().st_ino == original_ino
                assert controller._Controller__collision_compare_future.result(timeout=2)[0] == "equal"
                scans[1].run_loop()
                controller_turn()

            rejected = Event()
            shutdown_on_rejection = case == "final-merge-nested-rejected-shutdown"
            executor_rejection = shutdown_on_rejection or case == "final-merge-nested-executor-rejected"
            if executor_rejection or empty_submit_rejection:
                used_executor = controller._Controller__collision_compare_executor
                normal_submit = used_executor.submit
                closed_executor = ThreadPoolExecutor(max_workers=1)
                closed_executor.shutdown()

                def reject_first_merge_submit(work, *args, **kwargs):
                    matches = (work.__name__ == "__perform_empty_retry_merge" if empty_submit_rejection else
                               isinstance(getattr(work, "__self__", None),
                                          collision_claim.placement_publication.MergedDirectorySync))
                    if not rejected.is_set() and matches:
                        rejected.set()
                        return closed_executor.submit(work, *args, **kwargs)
                    return normal_submit(work, *args, **kwargs)

            def hold():
                if final_merge:
                    assert not source.exists() and not Path(prior.private).exists()
                    assert source.parent.exists() is (mount_scan and not ancestor_scan)
                    if nested:
                        assert (stage / "collision").is_dir()
                    assert destination.stat().st_ino == final_ino
                    assert hashlib.sha256(destination.read_bytes()).hexdigest() == digest
                else:
                    assert source.stat().st_ino == original_ino
                times.append(time.monotonic())
                held.set()
                assert release.wait(5), "First Retry Move claim barrier expired"
                times.append(time.monotonic())

            def held_sidecar_sync(descriptor):
                try:
                    name = Path(os.readlink(f"/proc/self/fd/{descriptor}"))
                except OSError:
                    name = None
                if nested and name is not None and (name == final_tree or final_tree in name.parents):
                    if not (stage / name.relative_to(final)).exists():
                        nested_syncs.append(name)
                if not held.is_set():
                    merge_sync_path = destination.parent if nested or case == "final-merge-late-replaced" else stage
                    if final_merge and name == merge_sync_path and not source.parent.exists():
                        print(f"merge-sync frames={[frame.function for frame in inspect.stack(context=0)][:14]}")
                        hold()
                        if case == "final-merge-error" or nested_error:
                            raise OSError(errno.EIO, "fixture retry merge fsync failed")
                    if not final_merge and name is not None and name.parent == source.parent and name.name.startswith(".seedsync-retire-") and name.suffix == ".json":
                        assert "write_sidecar" in [frame.function for frame in inspect.stack(context=0)]
                        assert name.is_file()
                        hold()
                return native_fsync(descriptor)

            def held_rename(original, private):
                if original == str(source) and not held.is_set():
                    assert Path(collision_claim.claim_sidecar_path(private)).is_file()
                    hold()
                return rename(original, private)

            def held_final_mount_scan(path):
                previous_removal = source.parent.parent if root_scan else source.parent
                held_directory = stage / "collision" if artifact_walk else destination.parent
                if path == str(held_directory) and not held.is_set() and (
                        not ancestor_scan or not previous_removal.exists()):
                    frames = [frame.function for frame in inspect.stack(context=0)]
                    if "reject_nested_mounts_or_reparse_points" in frames or (
                            artifact_walk and "__source_has_lftp_temp_artifact" in frames):
                        if first_walk_rename and "begin_comparison" not in frames:
                            return native_scandir(path)
                        if not artifact_walk:
                            assert {"__merge_staging_directory_no_replace", "remove_and_sync", "verify"} & set(frames)
                        print(f"Held placement scan frames={frames[:14]}")
                        hold()
                return native_scandir(path)

            native_rmdir = os.rmdir

            def held_earlier_rmdir(path, *, dir_fd=None):
                if dir_fd is not None and path == later_stage.name and not held.is_set():
                    hold()
                return native_rmdir(path, dir_fd=dir_fd)

            def queue_peer():
                response = post("queue", "peer", peer)
                queue_responses.append(time.monotonic())
                return response

            def reach_admission():
                deadline = time.monotonic() + 2
                ready = rejected if shutdown_on_rejection or empty_submit_rejection else held
                while not ready.is_set() and (executor_rejection or not retry.done()) and time.monotonic() < deadline:
                    controller_turn()
                    ready.wait(0.01)

            with ExitStack() as barriers:
                if executor_rejection or empty_submit_rejection:
                    barriers.enter_context(patch.object(used_executor, "submit", side_effect=reject_first_merge_submit))
                if executor_rejection:
                    # Exercise rejection after an already committed legacy removal.
                    barriers.enter_context(patch.object(
                        collision_claim.placement_publication.EmptyDirectoryMerge, "bind", return_value=None,
                    ))
                if case == "rename-stop":
                    barriers.enter_context(patch.object(collision_claim.placement_publication, "rename_no_replace",
                                                        side_effect=held_rename))
                elif "-earlier-native-rmdir" in case:
                    replacement = barriers.enter_context(patch.object(os, "rmdir", side_effect=held_earlier_rmdir))
                    barriers.enter_context(patch.object(os, "supports_dir_fd", os.supports_dir_fd | {replacement}))
                elif mount_scan:
                    barriers.enter_context(patch.object(os, "scandir", side_effect=held_final_mount_scan))
                else:
                    barriers.enter_context(patch.object(os, "fsync", side_effect=held_sidecar_sync))
                retry = requests.submit(post, "retry_move", "collision", target)
                work = processing.submit(reach_admission)
                queue = None
                executor = None
                try:
                    if empty_submit_rejection:
                        assert rejected.wait(2)
                        work.result(timeout=1)
                        response = _settle_request(retry, controller_turn)
                        assert (response.status_code, response.text) == (409, "Move retry is temporarily unavailable")
                        assert not held.is_set()
                        assert source.parent.stat().st_ino == stage_parent_ino and not source.exists()
                        assert destination.stat().st_ino == final_ino
                        assert hashlib.sha256(destination.read_bytes()).hexdigest() == digest
                        assert [cb.on_success.call_count + cb.on_failure.call_count for cb in retry_callbacks] == [1, 1]
                        assert target not in controller._Controller__move_attempt_reservations
                        assert target not in persist.downloaded_file_names
                        return
                    if shutdown_on_rejection:
                        assert rejected.wait(2)
                        work.result(timeout=1)
                        settlement = controller._Controller__collision_settlement
                        assert settlement.attempt is None and settlement.scope.merge_sync.is_current()
                        assert not held.is_set() and not retry.done()
                        controller.exit()
                        assert retry.result(timeout=2).status_code == 503
                        assert [cb.on_success.call_count + cb.on_failure.call_count for cb in retry_callbacks] == [1, 1]
                        assert target not in controller._Controller__move_attempt_reservations
                        assert (stage / "collision").is_dir() and not source.parent.exists()
                        assert destination.stat().st_ino == final_ino
                        assert hashlib.sha256(destination.read_bytes()).hexdigest() == digest
                        assert target not in persist.downloaded_file_names
                        return
                    assert held.wait(2), f"Retry Move never reached its first claim sidecar fsync: {retry.done()}"
                    assert source.exists() is not final_merge and target not in persist.downloaded_file_names
                    if executor_rejection:
                        assert retry.result(timeout=1).status_code == 409
                        settlement = controller._Controller__collision_settlement
                        assert controller._Controller__move_attempt_reservations[target] is settlement.scope.retired.authority
                        assert controller._Controller__collision_compare_executor is not used_executor
                    else:
                        assert not retry.done()
                    peer_started = time.monotonic()
                    queue = requests.submit(queue_peer)
                    assert queue_ingress.wait(1), "Authenticated peer Queue never reached Controller ingress"
                    try:
                        work.result(timeout=0.25)
                    except TimeoutError:
                        pass
                    available = {}
                    for label, mutex in (
                        ("work_state", controller._Controller__work_state_lock),
                        ("model", controller._Controller__model_lock),
                        ("persist", persist._ControllerPersist__lock),
                        ("collision", controller._Controller__collision_compare_lock),
                        ("scanner", scans[1].root_scan_admission_lock),
                    ):
                        available[label] = mutex.acquire(blocking=False)
                        if available[label]:
                            mutex.release()
                    if not all(available.values()):
                        controller._Controller__lftp.status.return_value = [_status(2, peer_pair, 15)]
                        try:
                            queue.result(timeout=0.15)
                        except TimeoutError:
                            pass
                        byte_count = None
                        if available["model"]:
                            scoped = controller.get_model_root_updates(peer_pair, [peer])
                            byte_count = scoped["records"][0]["transferred_size"]
                        print(f"first-claim {peer_pair} elapsed_ms={(time.monotonic() - peer_started) * 1000:.1f} "
                              f"locks={available!r} queue_done={queue.done()} bytes={byte_count}")
                        if first_walk and available["model"]:
                            assert byte_count == initial_peer_bytes
                    if executor_rejection:
                        assert rejected.is_set()
                    assert all(available.values()), "native Retry Move retained shared state"
                    work.result(timeout=1)
                    versions, publications = [], []
                    for transferred in (15, 35, 60):
                        if sibling:
                            peer_stage = roots[peer_pair][0] / "peer" / "payload.bin"
                            peer_stage.parent.mkdir(exist_ok=True)
                            peer_stage.write_bytes(b"x" * transferred)
                        controller._Controller__lftp.status.return_value = [_status(2, peer_pair, transferred)]
                        controller._Controller__next_lftp_status_poll_at = None
                        deadline = time.monotonic() + 1
                        while time.monotonic() < deadline:
                            controller_turn()
                            scoped = controller.get_model_root_updates(peer_pair, [peer])
                            if scoped["records"][0]["transferred_size"] == transferred:
                                versions.append(scoped["model_version"])
                                publications.append(time.monotonic())
                                if sibling:
                                    assert peer_stage.stat().st_size == transferred
                                break
                            time.sleep(0.01)
                        else:
                            pytest.fail(f"peer progress {transferred} did not publish while Retry Move admission held")
                    response = queue.result(timeout=1)
                    assert response.status_code == 200 and versions[0] < versions[1] < versions[2]
                    assert (executor_rejection or not retry.done()) and not release.is_set()
                    assert target not in persist.downloaded_file_names
                    print(f"first-claim {peer_pair} {case} ack_ms={(queue_responses[0] - peer_started) * 1000:.1f} "
                          f"bytes_ms={[round((t - peer_started) * 1000, 1) for t in publications]} versions={versions}")
                    if final_merge:
                        assert controller._Controller__model.get_file(target).state is not ModelFile.State.DOWNLOADED
                    if case in ("final-merge-nested-mount-scan-expired-admitted",
                                "final-merge-nested-mount-scan-stop",
                                "final-merge-nested-mount-scan-refresh") or stop_before_commit or stop_after_permit:
                        settlement = controller._Controller__collision_settlement
                        authority = settlement.scope.retired.authority
                        # Model elapsed admission time without slowing the live worker or HTTP waiter.
                        object.__setattr__(authority, "deadline", time.monotonic() - 1)
                        assert authority.deadline < time.monotonic()
                    if stop_before_commit or stop_after_permit:
                        stage_inode = source.parent.stat().st_ino
                        publication = collision_claim.placement_publication
                        native_rmdir, native_mounts = os.rmdir, publication.linux_mountinfo_mountpoints

                        def hold_native_commit():
                            commit_entered.set()
                            assert release_commit.wait(5)

                        def held_mount_read():
                            if not commit_entered.is_set() and "remove" in [frame.function for frame in inspect.stack(context=0)]:
                                hold_native_commit()
                            return native_mounts()

                        def held_rmdir(path, *, dir_fd=None):
                            if dir_fd is not None and path == source.parent.name and not commit_entered.is_set():
                                hold_native_commit()
                            return native_rmdir(path, dir_fd=dir_fd)

                        if stop_before_commit:
                            barriers.enter_context(patch.object(publication, "linux_mountinfo_mountpoints", side_effect=held_mount_read))
                        else:
                            barriers.enter_context(patch.object(os, "rmdir", side_effect=held_rmdir))
                        release.set()
                        assert commit_entered.wait(2)
                        stop_request = requests.submit(post, "stop", "collision", target)
                        assert stop_ingress.wait(1), "Stop could not enter while the exact native commit was held"
                        assert source.parent.stat().st_ino == stage_inode and not retry.done() and not stop_request.done()
                        release_commit.set()
                        outcome = settlement.attempt.result(timeout=2)
                        if stop_after_permit:
                            assert isinstance(outcome, collision_claim.placement_publication.MergedDirectorySync)
                        else:
                            assert outcome is False
                        assert source.parent.exists() is stop_before_commit
                        _settle_request(stop_request, controller_turn)
                    if case in ("stop", "rename-stop", "first-merge-walk-stop", "first-merge-walk-rename-stop",
                                "first-merge-walk-sibling-stop",
                                "first-merge-walk-sibling-earlier-stop",
                                "first-merge-walk-sibling-earlier-native-rmdir-stop",
                                "first-merge-walk-sibling-earlier-artifact-walk-stop",
                                "final-merge-nested-mount-scan-sibling-stop",
                                "final-merge-stop", "final-merge-nested-stop",
                                "final-merge-nested-mount-scan-stop", "final-merge-nested-mount-scan-ancestor-stop"):
                        stop = _settle_request(requests.submit(post, "stop", "collision", target), controller_turn)
                        assert stop.status_code == 409 and not retry.done()
                    elif case in ("refresh", "first-merge-walk-refresh"):
                        assert not controller._Controller__cancel_and_settle_collision_claim_for_refresh()
                        assert not retry.done()
                    elif case in ("shutdown", "final-merge-shutdown"):
                        executor = controller._Controller__collision_compare_executor
                        controller.exit()
                        assert retry.result(timeout=2).status_code == 503
                    elif case in ("final-merge-replaced", "final-merge-late-replaced", "final-merge-nested-replaced",
                                  "final-merge-nested-mount-scan-final-replaced"):
                        saved_final = final / "retained-fixture-directory"
                        destination.parent.rename(saved_final)
                        destination.parent.mkdir()
                        destination.write_bytes(b"replacement Final must remain untouched")
                        final_ino = destination.stat().st_ino
                        digest = hashlib.sha256(destination.read_bytes()).hexdigest()
                    elif case == "final-merge-refresh":
                        assert not controller._Controller__cancel_and_settle_collision_claim_for_refresh()
                        assert not retry.done()
                    elif case == "final-merge-nested-mount-scan-refresh":
                        controller.refresh_path_pairs(wait=False)
                        assert controller._Controller__path_pair_refresh_requested and not retry.done()
                        release.set()
                        assert settlement.attempt.result(timeout=2) is False
                        assert source.parent.stat().st_ino == stage_parent_ino
                        # The isolated fixture has no persisted path-pair config to reapply.
                        barriers.enter_context(patch.object(controller, "_Controller__apply_path_pair_refresh"))
                    elif case == "final-merge-nested-mount-scan-new-floor":
                        settlement = controller._Controller__collision_settlement
                        scans[1].force_scan("pair-a")
                        scans[1].run_loop()
                        assert scans[1].root_scan_authority_snapshot("pair-a")[2] > settlement.scope.empty_merge_floor
                        release.set()
                        assert settlement.attempt.result(timeout=2) is False
                        assert source.parent.stat().st_ino == stage_parent_ino
                    elif case == "final-merge-nested-late-stage":
                        late_stage = stage / "collision" / "z-new.bin"
                        late_stage.write_bytes(b"synthetic Stage data arriving during sync")
                        late_final = final_tree / late_stage.name
                    elif case == "final-merge-nested-mount-scan-stage-arrived":
                        late_stage = source.parent / "new.bin"
                        late_stage.write_bytes(b"synthetic Stage data during Final traversal")
                    elif case == "final-merge-nested-mount-scan-ancestor-new-stage":
                        late_stage = source.parent.parent / "new.bin"
                        late_stage.write_bytes(b"synthetic Stage data during ancestor verification")
                    elif case in ("final-merge-nested-mount-scan-late-mount",
                                  "final-merge-nested-mount-scan-ancestor-late-mount", "first-merge-walk-late-mount"):
                        publication = collision_claim.placement_publication
                        initial_mountpoints = publication.linux_mountinfo_mountpoints()
                        barriers.enter_context(patch.object(
                            publication, "linux_mountinfo_mountpoints",
                            return_value=[*initial_mountpoints, str(destination.parent)],
                        ))
                    elif case == "final-merge-nested-mount-scan-stage-replaced":
                        saved_stage = stage / "retained-fixture-directory"
                        source.parent.rename(saved_stage)
                        source.parent.mkdir()
                        stage_identities = (saved_stage.stat().st_ino, source.parent.stat().st_ino)
                    elif case == "final-merge-scan-failure":
                        failed_scan = barriers.enter_context(patch.object(
                            scans[1], "force_scan", side_effect=OSError(errno.EIO, "fixture force-scan request failed"),
                        ))
                    elif case == "first-merge-walk-final-replaced":
                        saved_final = final / "retained-fixture-directory"
                        destination.parent.rename(saved_final)
                        destination.parent.mkdir()
                        destination.write_bytes(contents)
                        final_ino = destination.stat().st_ino
                    elif case.endswith("-earlier-final-replaced"):
                        replacement = destination.with_suffix(".replacement")
                        replacement.write_bytes(contents)
                        os.utime(replacement, ns=(destination.stat().st_atime_ns, destination.stat().st_mtime_ns))
                        replacement.replace(destination)
                        final_ino = destination.stat().st_ino
                    elif artifact_after_stage or case.endswith("-artifact-walk-arrival"):
                        artifact = (stage / "collision" / "z-tail" / "late.lftp-pget-status"
                                    if artifact_after_stage else source.with_suffix(source.suffix + ".lftp"))
                        artifact.write_bytes(b"synthetic active transfer residue")
                    elif earlier_sibling and case.endswith("-payload"):
                        late_stage = later_stage / "new.bin"
                        late_stage.write_bytes(b"synthetic new earlier Stage payload")
                    elif case == "first-merge-walk-late-stage":
                        late_stage = source.parent / "new.bin"
                        late_stage.write_bytes(b"synthetic Stage sibling during first collision verification")
                    elif case == "final-replaced":
                        changed = destination.with_suffix(".replacement")
                        changed.write_bytes(b"other final")
                        os.replace(changed, destination)
                        final_ino = destination.stat().st_ino
                        digest = hashlib.sha256(destination.read_bytes()).hexdigest()
                    elif case == "unscoped-owner":
                        active = _status(3, None, 15)
                        active.name = "collision/child"
                        backend.status.return_value = [active]
                        controller._Controller__next_lftp_status_poll_at = None
                        deadline = time.monotonic() + 2
                        while active not in controller._Controller__last_lftp_statuses and time.monotonic() < deadline:
                            controller_turn()
                            time.sleep(0.01)
                        assert active in controller._Controller__last_lftp_statuses
                        assert controller._has_current_complete_lftp_membership(controller._Controller__last_lftp_statuses)
                        assert source.stat().st_ino == original_ino
                    elif case == "renew-census":
                        controller._Controller__lftp_status_cache_expires_at = datetime.now() - timedelta(seconds=1)
                        census_armed.set()
                        release.set()
                        deadline = time.monotonic() + 2
                        while not census_entered.is_set() and time.monotonic() < deadline:
                            controller_turn()
                            census_entered.wait(0.01)
                        assert census_entered.is_set() and not retry.done()
                        assert source.stat().st_ino == original_ino
                        assert not [p for p in source.parent.glob(".seedsync-retire-*") if p.suffix != ".json"]
                finally:
                    release.set()
                    release_commit.set()
                    census_release.set()
                    work.result(timeout=5)
                    if executor is not None:
                        executor.shutdown(wait=True)
                    elif queue is not None:
                        _settle_request(queue, controller_turn)
                    if (first_walk or sibling) and not retry.done():
                        _settle_request(retry, controller_turn)
                if final_merge:
                    response = (retry.result(timeout=2) if case == "final-merge-shutdown" else
                                _settle_request(retry, controller_turn))
                    if executor_rejection:
                        deadline = time.monotonic() + 2
                        while controller._Controller__collision_settlement is not None and time.monotonic() < deadline:
                            controller_turn()
                            time.sleep(0.01)
                        assert controller._Controller__collision_settlement is None
                    expected_status = {
                        "final-merge": 200,
                        "final-merge-error": 500,
                        "final-merge-replaced": 500,
                        "final-merge-late-replaced": 409,
                        "final-merge-refresh": 409,
                        "final-merge-stop": 409,
                        "final-merge-scan-failure": 200,
                        "final-merge-shutdown": 503,
                        "final-merge-nested": 200,
                        "final-merge-nested-deep": 200,
                        "final-merge-nested-error": 500,
                        "final-merge-nested-replaced": 409,
                        "final-merge-nested-stop": 409,
                        "final-merge-nested-late-stage": 500,
                        "final-merge-nested-empty-sibling": 200,
                        "final-merge-nested-mount-scan-sibling": 200,
                        "final-merge-nested-mount-scan-sibling-stop": 409,
                        "final-merge-nested-mount-scan-sibling-tree": 200,
                        "final-merge-nested-mount-scan-sibling-artifact-walk": 200,
                        "final-merge-nested-mount-scan-sibling-artifact-after-stage": 409,
                        "final-merge-nested-executor-rejected": 409,
                        "final-merge-nested-mount-scan": 200,
                        "final-merge-nested-mount-scan-stage-arrived": 409,
                        "final-merge-nested-mount-scan-final-replaced": 409,
                        "final-merge-nested-mount-scan-stop": 409,
                        "final-merge-nested-mount-scan-refresh": 409,
                        "final-merge-nested-mount-scan-late-mount": 500,
                        "final-merge-nested-mount-scan-stage-replaced": 409,
                        "final-merge-nested-mount-scan-expired-admitted": 200,
                        "final-merge-nested-mount-scan-stop-before-commit": 409,
                        "final-merge-nested-mount-scan-stop-after-permit": 409,
                        "final-merge-nested-mount-scan-new-floor": 409,
                        "final-merge-nested-mount-scan-ancestor": 200,
                        "final-merge-nested-mount-scan-ancestor-new-stage": 409,
                        "final-merge-nested-mount-scan-ancestor-stop": 409,
                        "final-merge-nested-mount-scan-ancestor-late-mount": 500,
                        "final-merge-nested-mount-scan-ancestor-root": 200,
                    }
                    if case == "final-merge-nested-late-stage":
                        print(f"late-stage custody: Stage={late_stage.is_file()} Final={late_final.is_file()}")
                        assert late_stage.read_bytes() == b"synthetic Stage data arriving during sync"
                        assert not late_final.exists()
                    assert response.status_code == expected_status[case]
                    assert source.parent.exists() is (
                        mount_scan and response.status_code != 200 and not (stop_after_permit or ancestor_scan)
                    )
                    assert (target in persist.downloaded_file_names) is (response.status_code == 200)
                    assert [cb.on_success.call_count + cb.on_failure.call_count for cb in retry_callbacks] == [1, 1]
                    assert target not in controller._Controller__move_attempt_reservations
                    assert destination.stat().st_ino == final_ino
                    assert hashlib.sha256(destination.read_bytes()).hexdigest() == digest
                    if case in ("final-merge-replaced", "final-merge-late-replaced", "final-merge-nested-replaced",
                                "final-merge-nested-mount-scan-final-replaced"):
                        assert (saved_final / destination.name).read_bytes() == contents
                    if case == "final-merge-nested-mount-scan-stage-arrived":
                        assert late_stage.read_bytes() == b"synthetic Stage data during Final traversal"
                        assert not (destination.parent / late_stage.name).exists()
                    if case == "final-merge-nested-mount-scan-ancestor-new-stage":
                        assert late_stage.read_bytes() == b"synthetic Stage data during ancestor verification"
                        assert not (destination.parent.parent / late_stage.name).exists()
                    if case == "final-merge-nested-mount-scan-stage-replaced":
                        assert (saved_stage.stat().st_ino, source.parent.stat().st_ino) == stage_identities
                    if case == "final-merge-scan-failure":
                        failed_scan.assert_called_once()
                        progressive = controller._Controller__progressive_local_scan_state
                        assert progressive.has_root_move_invalidation("pair-a", "collision")
                        scans[1].run_loop()
                        controller_turn()
                        assert not progressive.has_root_move_invalidation("pair-a", "collision")
                    if nested:
                        assert (stage / "collision").exists() is (response.status_code != 200)
                        if response.status_code == 200 and not mount_scan:
                            expected_syncs = [p for p in destination.parents if p == final_tree or final_tree in p.parents]
                            if empty_sibling:
                                expected_syncs.insert(-1, later_final)
                            assert nested_syncs == expected_syncs
                    if empty_sibling:
                        assert later_final.stat().st_ino == later_identity[1]
                        assert later_stage.exists() is (response.status_code != 200)
                        if later_stage.exists():
                            assert later_stage.stat().st_ino == later_identity[0]
                    if artifact_after_stage:
                        assert artifact.read_bytes() == b"synthetic active transfer residue"
                    if nested_error:
                        assert (later_stage.stat().st_ino, later_final.stat().st_ino) == later_identity
                        assert later_final not in nested_syncs
                    return
                if not multiple_collisions and case not in (
                        "complete", "renew-census", "first-merge-walk", "first-merge-walk-sibling",
                        "first-merge-walk-sibling-earlier", "first-merge-walk-sibling-earlier-native-rmdir",
                        "first-merge-walk-sibling-earlier-artifact-walk",
                ):
                    response = retry.result(timeout=2) if case == "shutdown" else _settle_request(retry, controller_turn)
                    expected = {"shutdown": 503, "first-merge-walk-final-replaced": 500,
                                "first-merge-walk-late-mount": 500, "first-merge-walk-late-stage": 500,
                                "first-merge-walk-sibling-earlier-payload": 500,
                                "first-merge-walk-sibling-earlier-native-rmdir-payload": 500,
                                "first-merge-walk-sibling-earlier-final-replaced": 500}.get(case, 409)
                    assert response.status_code == expected
                    assert source.stat().st_ino == original_ino and source.read_bytes() == contents
                    assert not list(source.parent.glob(".seedsync-retire-*"))
                    assert target not in persist.downloaded_file_names
                    assert destination.stat().st_ino == final_ino
                    assert hashlib.sha256(destination.read_bytes()).hexdigest() == digest
                    if case == "first-merge-walk-final-replaced":
                        assert (saved_final / destination.name).read_bytes() == contents
                    if case == "first-merge-walk-late-stage":
                        assert late_stage.read_bytes() == b"synthetic Stage sibling during first collision verification"
                        assert not (destination.parent / late_stage.name).exists()
                    if first_walk_sibling:
                        assert later_final.stat().st_ino == later_identity[1]
                        if case.endswith("-earlier-native-rmdir-stop") or artifact_after_sidecar:
                            assert not later_stage.exists()
                        else:
                            assert later_stage.stat().st_ino == later_identity[0]
                    if earlier_sibling and case.endswith("-payload"):
                        assert late_stage.read_bytes() == b"synthetic new earlier Stage payload"
                        assert not (later_final / late_stage.name).exists()
                    if artifact_after_stage or case.endswith("-artifact-walk-arrival"):
                        assert artifact.read_bytes() == b"synthetic active transfer residue"
                    return

                retry_response = _settle_request(retry, controller_turn)
                assert (retry_response.status_code, retry_response.text) == (409, "Move retry is temporarily unavailable")
                claim = controller._Controller__collision_compare_claim
                assert isinstance(claim, collision_claim.CollisionClaim) and claim.file_id == target
                assert Path(claim.private).stat().st_ino == original_ino and Path(claim.sidecar).is_file()
                assert controller._Controller__collision_compare_future.result(timeout=2)[0] == "equal"
                if multiple_collisions:
                    assert not source.exists() and target not in persist.downloaded_file_names
                    assert (later_stage / "next.bin").read_bytes() == (later_final / "next.bin").read_bytes()
                    assert not list(later_stage.glob(".seedsync-retire-*"))
                    return
                controller._Controller__lftp.status.return_value = []
                controller._Controller__next_lftp_status_poll_at = None
                scans[1].run_loop()
                controller_turn()
                if case == "renew-census":
                    census_armed.clear()
                    deadline = time.monotonic() + 2
                    while controller._Controller__last_lftp_statuses != [] and time.monotonic() < deadline:
                        controller_turn()
                        time.sleep(0.01)
                    assert controller._Controller__last_lftp_statuses == []
                    assert controller._has_current_complete_lftp_membership(controller._Controller__last_lftp_statuses)
                    controller._Controller__lftp_status_cache_expires_at = datetime.now() - timedelta(seconds=1)
                    census_entered.clear()
                    census_release.clear()
                    census_armed.set()
                completion = requests.submit(post, "retry_move", "collision", target)
                if case == "renew-census":
                    try:
                        deadline = time.monotonic() + 2
                        while not census_entered.is_set() and time.monotonic() < deadline:
                            controller_turn()
                            census_entered.wait(0.01)
                        assert census_entered.is_set() and not completion.done()
                        assert Path(claim.private).stat().st_ino == original_ino
                        assert target not in persist.downloaded_file_names
                    finally:
                        census_release.set()
                completion = _settle_request(completion, controller_turn)
                assert (completion.status_code, completion.text) == (200, "Move retry completed")

        assert not (stage / "collision").exists() and target in persist.downloaded_file_names
        assert destination.stat().st_ino == final_ino and hashlib.sha256(destination.read_bytes()).hexdigest() == digest
        if first_walk_sibling:
            assert later_final.stat().st_ino == later_identity[1] and not later_stage.exists()
    finally:
        release.set()
        census_release.set()
        controller.exit()
        for scan in scans:
            scan.close_queues()
        try:
            web_fixture.doCleanups()
        finally:
            web_fixture.tearDown()
        if len(times) == 2:
            print(f"first-claim {peer_pair} held_at={times[0]:.6f} released_at={times[1]:.6f}")
