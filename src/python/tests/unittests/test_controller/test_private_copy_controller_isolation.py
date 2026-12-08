"""Exercise the normal controller during blocked staged-copy preparation."""

from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import tempfile
from threading import Event
import time
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from common.path_pair import PathPair
from controller import collision_claim, placement_publication
from controller import Controller, ControllerPersist
from controller.controller import DeferredQueueIntent, _MoveMutationTracker
from controller.model_builder import ModelBuilder
from controller.model_updater import ModelUpdater
from controller.observed_lock import ObservedLock
from controller.private_move_copy import PrivateMoveCopy
from controller.scan.local_scanner import LocalScanner
from controller.scan.multi_path_active_scanner import MultiPathActiveScanner
from controller.scan.multi_path_scanner import MultiPathLocalScanner
from controller.scan.scanner_process import ScannerProcess
from lftp import LftpJobStatus
from model import Model, ModelFile
from tests.unittests.test_controller import test_controller as controller_fixtures


def _status(job_id, pair_id, transferred):
    status = LftpJobStatus(job_id, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "peer", "")
    status.path_pair_id = pair_id
    status.total_transfer_state = LftpJobStatus.TransferState(transferred, 100, transferred, 100, 1)
    return status


def _place_fixture(stage, remote, folder, contents, *, staged):
    paths = [remote / folder / "completed.bin"]
    if staged:
        paths.append(stage / folder / "completed.bin")
    for leaf in paths:
        leaf.parent.mkdir(parents=True, exist_ok=True)
        leaf.write_bytes(contents)
        os.utime(leaf, ns=(1_700_000_000_000_000_000,) * 2)
    (paths[0].parent / "remaining.bin").write_bytes(b"not transferred")


def _fixture_controller(tmp_path):
    fixtures = controller_fixtures.TestController()
    fixtures.setUp()
    controller = fixtures.controller
    controller._Controller__persist = ControllerPersist()
    controller._Controller__context.config.file_path = str(tmp_path / "settings.cfg")
    controller._Controller__context.config.lftp.use_temp_file = False
    controller._Controller__context.breadcrumb_trace = None
    controller._Controller__started = True
    controller._Controller__startup_recovery_done = True
    controller._Controller__lftp.last_status_poll_healthy = True
    controller._Controller__lftp.queue.return_value = True
    controller._Controller__lftp.kill.return_value = True
    controller._Controller__work_state_lock = ObservedLock("work_state", controller.logger, reentrant=True)
    controller._Controller__model_lock = ObservedLock("model", controller.logger, reentrant=True)
    controller._Controller__command_flow_lock = ObservedLock("command_flow", controller.logger)
    controller._Controller__model_builder = ModelBuilder()
    controller._Controller__model = Model()
    controller._Controller__updater = ModelUpdater(controller)
    controller._Controller__updater.sync_persist_to_all_builders()
    return controller


@pytest.mark.skipif(not PrivateMoveCopy.supported() or not os.path.isdir("/dev/shm"),
                    reason="requires Linux descriptor leases and distinct filesystems")
@pytest.mark.parametrize("blocked_phase", [
    "ticket", "fsync", "payload", "stop_during_ticket", "source_replaced_during_ticket", "same_pair_child",
])
def test_held_preparation_keeps_folder_queue_and_scoped_progress_live(tmp_path, blocked_phase):
    entered, release = Event(), Event()
    controller = _fixture_controller(tmp_path)

    pairs = ("pair-a", "pair-b")
    same_pair = blocked_phase == "same_pair_child"
    second_pair = pairs[0] if same_pair else pairs[1]
    second_folder = "other-staged-folder" if same_pair else "staged-folder"
    folder_statuses = []
    if blocked_phase == "stop_during_ticket":
        running = LftpJobStatus(20, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "staged-folder", "")
        running.path_pair_id = pairs[0]
        running.total_transfer_state = LftpJobStatus.TransferState(20, 120, 16, 100, 1)
        folder_statuses.append(running)
    controller._Controller__lftp.status.return_value = folder_statuses
    peer_ids = [ModelFile.build_file_id("peer", pair_id) for pair_id in pairs]
    with tempfile.TemporaryDirectory(dir="/dev/shm") as output:
        assert tmp_path.stat().st_dev != os.stat(output).st_dev
        pair_roots, staging, local_scanners, remote_scanners = {}, {}, [], []
        for pair_id in pairs:
            stage, remote, final = tmp_path / pair_id / "stage", tmp_path / pair_id / "remote", Path(output) / pair_id
            for root in (stage, remote, final):
                root.mkdir(parents=True)
            (remote / "peer").mkdir()
            (remote / "peer" / "payload.bin").write_bytes(b"x" * 100)
            _place_fixture(stage, remote, "staged-folder", b"verified staged leaf", staged=pair_id == pairs[0])
            if same_pair and pair_id == second_pair:
                _place_fixture(stage, remote, second_folder, b"independent staged leaf", staged=False)
            pair_roots[pair_id] = PathPair(str(remote), str(final), name=pair_id, id=pair_id)
            staging[pair_id] = str(stage)
            local_scanners.append(LocalScanner(str(final), False, staging_path=str(stage), path_pair_id=pair_id))
            remote_scanners.append(LocalScanner(str(remote), False, path_pair_id=pair_id))

        first_stage = Path(staging[pairs[0]]) / "staged-folder" / "completed.bin"
        first_final = Path(output) / pairs[0] / "staged-folder" / "completed.bin"
        second_stage = Path(staging[second_pair]) / second_folder / "completed.bin"
        second_final = Path(output) / second_pair / second_folder / "completed.bin"
        second_bytes = b"independent staged leaf" if same_pair else b"verified staged leaf"
        controller._Controller__path_pairs_by_id = pair_roots
        controller._Controller__path_pair_staging_paths = staging
        active = MultiPathActiveScanner(staging, use_temp_file=False)
        scans = [ScannerProcess(scanner, 0, False) for scanner in (
            active, MultiPathLocalScanner(local_scanners), MultiPathLocalScanner(remote_scanners),
        )]
        controller._Controller__active_scanner = active
        controller._Controller__active_scan_process, controller._Controller__local_scan_process, \
            controller._Controller__remote_scan_process = scans
        originals = (PrivateMoveCopy._write_ticket, placement_publication.copy_regular_file_to_temporary)

        def held_ticket(owner, ticket):
            if (blocked_phase.endswith("ticket") or same_pair) and ticket["parent"] == str(first_final.parent):
                entered.set()
                assert release.wait(8), "ticket barrier expired"
            return originals[0](owner, ticket)

        native_fsync = os.fsync

        def held_fsync(fd):
            if blocked_phase == "fsync":
                path = Path(os.readlink(f"/proc/self/fd/{fd}"))
                if path.name == "lease" and path.parent.parent == first_final.parent:
                    entered.set()
                    assert release.wait(8), "scratch marker fsync barrier expired"
            return native_fsync(fd)

        first_identity = first_stage.stat()

        def held_payload(source, destination, **kwargs):
            if blocked_phase == "payload" and os.path.samestat(os.stat(source), first_identity):
                entered.set()
                assert release.wait(8), "payload barrier expired"
            return originals[1](source, destination, **kwargs)

        try:
            for scan in scans:
                scan.run_init()
                scan.run_loop()
            with patch.object(os, "fsync", held_fsync), patch.object(PrivateMoveCopy, "_write_ticket", held_ticket), \
                    patch.object(placement_publication, "copy_regular_file_to_temporary", side_effect=held_payload):
                with ThreadPoolExecutor(max_workers=1) as executor:
                    placement = executor.submit(controller.process)
                    try:
                        assert entered.wait(3), placement.exception(0)
                        assert first_stage.read_bytes() == b"verified staged leaf"
                        assert not first_final.exists()
                        if not placement.done():
                            # The update may still be returning after scheduling.
                            try:
                                placement.result(timeout=1)
                            except TimeoutError:
                                pytest.fail("a held private preparation pinned the controller tick")
                        placement.result()
                        for lock in (controller._Controller__work_state_lock, controller._Controller__model_lock,
                                     controller._Controller__command_flow_lock, controller._Controller__persist._ControllerPersist__lock,
                                     controller._Controller__path_pair_refresh_lock, controller._Controller__command_queue.mutex):
                            assert lock.acquire(blocking=False), "a held private preparation retained a shared lock"
                            lock.release()

                        acknowledgements = {}
                        queue_started = time.monotonic()
                        for file_id in peer_ids:
                            command = Controller.Command(Controller.Command.Action.QUEUE, file_id)
                            command.add_callback(SimpleNamespace(
                                on_success=lambda file_id=file_id: acknowledgements.update({file_id: time.monotonic()}),
                                on_failure=lambda message, code: pytest.fail(f"Queue rejected: {code} {message}"),
                            ))
                            controller.queue_command(command)

                        second_stage.parent.mkdir()
                        second_stage.write_bytes(second_bytes)
                        os.utime(second_stage, ns=(1_700_000_000_000_000_000,) * 2)
                        scans[1].run_loop()
                        samples = []
                        versions = [-1, -1]
                        for transferred in (15, 30, 50, 75):
                            produced_at = time.monotonic()
                            controller._Controller__lftp.status.return_value = folder_statuses + [
                                _status(index, pair_id, transferred) for index, pair_id in enumerate(pairs, 1)
                            ]
                            deadline = produced_at + 1
                            while time.monotonic() < deadline:
                                controller.process()
                                updates = [controller.get_model_root_updates(pair_id, [file_id])
                                           for pair_id, file_id in zip(pairs, peer_ids)]
                                if all(update["records"][0]["transferred_size"] == transferred for update in updates):
                                    break
                                time.sleep(0.01)
                            else:
                                pytest.fail(f"peer folder progress {transferred} did not publish: {updates}")
                            assert not release.is_set()
                            assert set(acknowledgements) == set(peer_ids)
                            for index, update in enumerate(updates):
                                assert update["model_version"] > versions[index]
                                versions[index] = update["model_version"]
                            samples.append(time.monotonic() - produced_at)
                        deadline = time.monotonic() + 2
                        while not second_final.exists() and time.monotonic() < deadline:
                            scans[1].run_loop()
                            controller.process()
                            time.sleep(0.01)
                        assert second_final.exists(), "independent child placement waited for the held copy"
                        assert second_final.read_bytes() == second_bytes
                        assert not second_stage.exists()
                        assert not release.is_set() and not first_final.exists()
                        print(f"Queue callbacks ms {[round((done - queue_started) * 1000, 1) for done in acknowledgements.values()]}; "
                              f"paired progress publication ms {[round(seconds * 1000, 1) for seconds in samples]}")
                        if blocked_phase == "stop_during_ticket":
                            parent_id = ModelFile.build_file_id("staged-folder", pairs[0])
                            stopped = Event()
                            command = Controller.Command(Controller.Command.Action.STOP, parent_id)
                            command.add_callback(SimpleNamespace(
                                on_success=stopped.set,
                                on_failure=lambda message, code: pytest.fail(f"Stop rejected: {code} {message}"),
                            ))
                            controller.queue_command(command)
                            controller.process()
                            assert stopped.is_set() and parent_id in controller._Controller__persist.stopped_file_names
                        if blocked_phase == "source_replaced_during_ticket":
                            replacement = first_stage.with_name("replacement")
                            replacement.write_bytes(b"new staged bytes at the same path")
                            replacement.replace(first_stage)
                    finally:
                        release.set()
                deadline = time.monotonic() + 2
                invalidated = blocked_phase in ("stop_during_ticket", "source_replaced_during_ticket")
                first_id = ModelFile.build_file_id("staged-folder/completed.bin", pairs[0])
                first_owner = controller._automatic_root_copy_attempt(pairs[0], first_id)
                assert first_owner is not None
                while time.monotonic() < deadline:
                    scans[1].run_loop()
                    controller.process()
                    if first_final.exists() or (invalidated and not first_owner.owns(())):
                        break
                    time.sleep(0.01)
                if invalidated:
                    assert not first_owner.owns(())
                    assert not first_final.exists()
                    expected = b"verified staged leaf" if blocked_phase == "stop_during_ticket" else b"new staged bytes at the same path"
                    assert first_stage.read_bytes() == expected
                else:
                    assert first_final.read_bytes() == b"verified staged leaf"
                    assert not first_stage.exists()
        finally:
            controller.exit()
            for scan in scans:
                scan.close_queues()


@pytest.mark.skipif(os.name != "posix", reason="requires native descriptor-anchored collision restore")
@pytest.mark.parametrize("held_phase", ["comparison", "restore_after_comparison", "superseded_while_restoring"])
@pytest.mark.parametrize("peer_pair", ["pair-a", "pair-b"], ids=["same-pair", "cross-pair"])
def test_stop_collision_custody_keeps_disjoint_queue_and_progress_live(tmp_path, held_phase, peer_pair):
    controller = _fixture_controller(tmp_path)
    entered, release = Event(), Event()
    stage, remote, final = (tmp_path / name for name in ("stage", "remote", "final"))
    for path in (stage, remote, final):
        path.mkdir()
    contents = b"fixture collision bytes"
    _place_fixture(stage, remote, "collision", contents, staged=True)
    source = stage / "collision" / "completed.bin"
    destination = final / "collision" / source.name
    destination.parent.mkdir()
    destination.write_bytes(contents)
    pair_id = "pair-a"
    roots = {pair_id: (stage, remote, final)}
    if peer_pair != pair_id:
        roots[peer_pair] = tuple(tmp_path / f"peer-{name}" for name in ("stage", "remote", "final"))
        for path in roots[peer_pair]:
            path.mkdir()
    peer_remote = roots[peer_pair][1]
    (peer_remote / "peer").mkdir()
    (peer_remote / "peer" / "payload.bin").write_bytes(b"x" * 100)

    target_id = ModelFile.build_file_id("collision", pair_id)
    peer_id = ModelFile.build_file_id("peer", peer_pair)
    controller._Controller__path_pairs_by_id = {
        pair: PathPair(str(pair_remote), str(pair_final), name=pair, id=pair)
        for pair, (_, pair_remote, pair_final) in roots.items()
    }
    staging_paths = {pair: str(pair_stage) for pair, (pair_stage, _, _) in roots.items()}
    controller._Controller__path_pair_staging_paths = staging_paths
    active = MultiPathActiveScanner(staging_paths, use_temp_file=False)
    local = MultiPathLocalScanner([
        LocalScanner(str(pair_final), False, staging_path=str(pair_stage), path_pair_id=pair)
        for pair, (pair_stage, _, pair_final) in roots.items()
    ])
    remote_scan = MultiPathLocalScanner([
        LocalScanner(str(pair_remote), False, path_pair_id=pair)
        for pair, (_, pair_remote, _) in roots.items()
    ])
    scans = [ScannerProcess(scanner, 0, False) for scanner in (active, local, remote_scan)]
    controller._Controller__active_scanner = active
    controller._Controller__active_scan_process, controller._Controller__local_scan_process, \
        controller._Controller__remote_scan_process = scans
    controller._Controller__lftp.status.return_value = []
    comparison = collision_claim.compare_leaf
    restore = collision_claim.restore_source
    queue_failures, stop_results, peer_results, blocked_queue = [], [], [], []

    def held_compare(*args):
        if held_phase == "comparison":
            entered.set()
            assert release.wait(8), "compare barrier expired"
        return comparison(*args)

    def held_restore(claim, original, *args, **kwargs):
        if held_phase != "comparison" and original == str(source):
            entered.set()
            assert release.wait(8), "restore barrier expired"
        return restore(claim, original, *args, **kwargs)

    def command(action, file_id, results):
        value = Controller.Command(action, file_id)
        value.add_callback(SimpleNamespace(
            on_success=lambda: results.append((200, time.monotonic())),
            on_failure=lambda _, code: results.append((code, time.monotonic())),
        ))
        return value

    try:
        for scan in scans:
            scan.run_init()
            scan.run_loop()
        controller.process()
        assert all(controller.is_path_pair_reconciled(pair) for pair in roots)
        source_id = source.stat()
        destination_id = destination.stat()
        with patch.object(collision_claim, "compare_leaf", side_effect=held_compare), \
                patch.object(collision_claim, "restore_source", held_restore):
            assert controller._Controller__claim_and_compare_collision_leaf(
                str(source), str(destination), pair_id, _MoveMutationTracker(target_id),
            ) == "pending"
            claim = controller._Controller__collision_compare_claim
            assert isinstance(claim, collision_claim.CollisionClaim) and claim.file_id == target_id
            assert not source.exists()
            if held_phase != "comparison":
                # The single worker has returned from both original compare
                # callbacks, before cancellation is requested.
                controller._Controller__collision_compare_executor.submit(lambda: None).result(timeout=2)
                assert controller._Controller__collision_compare_future.done()
                assert not entered.is_set()
            queue = command(Controller.Command.Action.QUEUE, target_id, queue_failures)
            controller._Controller__deferred_queue_intents[target_id] = DeferredQueueIntent(queue, target_id, pair_id)
            controller.queue_command(command(Controller.Command.Action.STOP, target_id, stop_results))
            with ThreadPoolExecutor(max_workers=1) as processing:
                work = processing.submit(controller.process)
                try:
                    assert entered.wait(2)
                    work.result(timeout=1)
                    assert not stop_results and target_id in controller._Controller__persist.stopped_file_names
                    assert Path(claim.private).read_bytes() == contents
                    for lock in (controller._Controller__work_state_lock, controller._Controller__model_lock,
                                 controller._Controller__command_flow_lock, controller._Controller__persist._ControllerPersist__lock):
                        assert lock.acquire(blocking=False), "a held Stop restore retained a shared lock"
                        lock.release()
                    controller.queue_command(command(Controller.Command.Action.QUEUE, target_id, blocked_queue))
                    peer_queue_started = time.monotonic()
                    controller.queue_command(command(Controller.Command.Action.QUEUE, peer_id, peer_results))
                    versions = []
                    progress_times = []
                    for transferred in (15, 35, 60):
                        produced = time.monotonic()
                        controller._Controller__lftp.status.return_value = [_status(2, peer_pair, transferred)]
                        due = produced + 1
                        while time.monotonic() < due:
                            controller.process()
                            scoped = controller.get_model_root_updates(peer_pair, [peer_id])
                            if scoped["records"][0]["transferred_size"] == transferred:
                                versions.append(scoped["model_version"])
                                progress_times.append(time.monotonic() - produced)
                                break
                            time.sleep(0.01)
                        else:
                            pytest.fail(f"peer progress {transferred} did not publish while Stop held")
                        assert [code for code, _ in peer_results] == [200]
                        assert not stop_results and not blocked_queue and not release.is_set()
                    assert versions[0] < versions[1] < versions[2]
                    print(f"{held_phase} {peer_pair} queue_ms={(peer_results[0][1] - peer_queue_started) * 1000:.1f} "
                          f"scoped_progress_ms={[round(span * 1000, 1) for span in progress_times]}")
                    if held_phase == "superseded_while_restoring":
                        controller._Controller__advance_transfer_lifecycle(target_id)
                finally:
                    release.set()
            due = time.monotonic() + 2
            while not stop_results and time.monotonic() < due:
                controller.process()
                time.sleep(0.01)
            expected_stop = 409 if held_phase == "superseded_while_restoring" else 200
            assert [code for code, _ in stop_results] == [expected_stop]
            assert [code for code, _ in queue_failures] == [409]
            assert [code for code, _ in blocked_queue] == [409]
            assert peer_results[0][1] < stop_results[0][1]
            assert os.path.samestat(source_id, source.stat()) and source.read_bytes() == contents
            assert os.path.samestat(destination_id, destination.stat()) and destination.read_bytes() == contents
            assert not Path(claim.private).exists() and not Path(claim.sidecar).exists()
            assert target_id not in controller._Controller__deferred_queue_intents
    finally:
        release.set()
        controller.exit()
        for scan in scans:
            scan.close_queues()
