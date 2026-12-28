"""Exercise the normal controller during blocked staged-copy preparation."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
import errno
import hashlib
import inspect
import json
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
from controller.queue_trace import QueueTrace
from controller.controller import DeferredQueueIntent, _MoveMutationTracker
from controller.model_builder import ModelBuilder
from controller.model_updater import ModelUpdater
from controller.observed_lock import ObservedLock
from controller.private_move_copy import PrivateMoveCopy
from controller.scan.active_scanner import ActiveScanner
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
    controller._shutdown.started = True
    recovery = controller._startup_recovery
    recovery.finish(recovery.inspect((), ()).keys())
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
    controller.process = lambda: controller.runtime_turn.run()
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
                    placement = executor.submit(controller.runtime_turn.run)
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
                                     controller._path_pair_refresh.lock, controller._Controller__command_queue.mutex):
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
                        scoped_updates = []
                        versions = [-1, -1]
                        for transferred in (15, 30, 50, 75):
                            produced_at = time.monotonic()
                            controller._Controller__lftp.status.return_value = folder_statuses + [
                                _status(index, pair_id, transferred) for index, pair_id in enumerate(pairs, 1)
                            ]
                            deadline = produced_at + 1
                            while time.monotonic() < deadline:
                                controller.runtime_turn.run()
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
                            scoped_updates.append(updates)
                        deadline = time.monotonic() + 2
                        while not second_final.exists() and time.monotonic() < deadline:
                            scans[1].run_loop()
                            controller.runtime_turn.run()
                            time.sleep(0.01)
                        assert second_final.exists(), "independent child placement waited for the held copy"
                        assert second_final.read_bytes() == second_bytes
                        assert not second_stage.exists()
                        assert not release.is_set() and not first_final.exists()
                        root_ids = {
                            ModelFile.build_file_id("staged-folder", pairs[0]),
                            ModelFile.build_file_id(second_folder, second_pair),
                        }
                        assert root_ids.isdisjoint(controller._Controller__persist.downloaded_file_names)
                        assert root_ids.isdisjoint(controller._Controller__persist.final_move_succeeded_file_names)
                        print(f"Queue callbacks ms {[round((done - queue_started) * 1000, 1) for done in acknowledgements.values()]}; "
                              f"paired progress publication ms {[round(seconds * 1000, 1) for seconds in samples]}")
                        print(json.dumps({
                            "held_phase": blocked_phase,
                            "scoped_updates": scoped_updates,
                            "held_leaf_stage_bytes": first_stage.stat().st_size,
                            "held_leaf_final_present": first_final.exists(),
                            "peer_leaf_stage_present": second_stage.exists(),
                            "peer_leaf_final_sha256": hashlib.sha256(second_final.read_bytes()).hexdigest(),
                        }))
                        if blocked_phase == "stop_during_ticket":
                            parent_id = ModelFile.build_file_id("staged-folder", pairs[0])
                            stopped = Event()
                            command = Controller.Command(Controller.Command.Action.STOP, parent_id)
                            command.add_callback(SimpleNamespace(
                                on_success=stopped.set,
                                on_failure=lambda message, code: pytest.fail(f"Stop rejected: {code} {message}"),
                            ))
                            controller.queue_command(command)
                            controller.runtime_turn.run()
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
                first_owner = controller.placement_continuity.root_attempt(pairs[0], first_id)
                assert first_owner is not None
                while time.monotonic() < deadline:
                    scans[1].run_loop()
                    controller.runtime_turn.run()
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


def _collision_controller(tmp_path, peer_pair, *, shared_final=False):
    controller = _fixture_controller(tmp_path)
    controller._Controller__progress_publication_epoch = 0
    stage, remote, final = (tmp_path / name for name in ("stage", "remote", "final"))
    for path in (stage, remote, final):
        path.mkdir()
    contents = b"fixture collision bytes"
    _place_fixture(stage, remote, "collision", contents, staged=True)
    source = stage / "collision" / "completed.bin"
    destination = final / "collision" / source.name
    destination.parent.mkdir()
    destination.write_bytes(contents)
    os.utime(destination, ns=(1_700_000_000_000_000_000,) * 2)
    pair_id = "pair-a"
    roots = {pair_id: (stage, remote, final)}
    if peer_pair != pair_id:
        peer_final = final if shared_final else tmp_path / "peer-final"
        roots[peer_pair] = (tmp_path / "peer-stage", tmp_path / "peer-remote", peer_final)
        for path in roots[peer_pair]:
            path.mkdir(exist_ok=True)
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
    return controller, scans, roots, source, destination, contents, target_id, peer_id


def _collision_command(action, file_id, results):
    value = Controller.Command(action, file_id)
    value.add_callback(SimpleNamespace(
        on_success=lambda: results.append((200, time.monotonic())),
        on_failure=lambda _, code: results.append((code, time.monotonic())),
    ))
    return value


@pytest.fixture
def retired_regular(tmp_path, peer_pair, request):
    from controller.automatic_placement import _AutomaticMoveBoundary, regular_authority
    from migration.runtime_exclusion import RuntimeExclusion

    controller, scans, roots, *_, peer_id = _collision_controller(tmp_path, peer_pair)
    stage, remote, final = roots["pair-a"]
    name, pair = "regular.bin", "pair-a"
    key = ModelFile.build_file_id(name, pair)
    source, destination = stage / name, final / name
    names = (name, *getattr(request, "param", ()))
    for selected in names:
        (remote / selected).write_bytes(b"selected")
    lease = RuntimeExclusion(tmp_path, "normal-runtime")
    controller._retain_runtime = lease.retain_posix

    def serve(*, complete=True, expired=False):
        from unittest.mock import MagicMock
        from controller.lftp_status_intake import StatusReceipt
        from lftp import Lftp

        peer_stage, peer_remote, _ = roots[peer_pair]
        status = LftpJobStatus(2, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "peer.bin", "",
                               remote_path=str(peer_remote / "peer.bin"), local_path=str(peer_stage))
        status.path_pair_id = peer_pair
        epoch = controller._Controller__progress_publication_epoch
        rows = ((status.file_id, peer_pair, status.remote_path, status.local_path, status.type, status.state, None),)
        statuses = [status]
        receipt = StatusReceipt(statuses, epoch, None, (rows, True, complete, epoch, None))
        with (controller.decisions.turn(),
              patch.object(controller, "_Controller__lftp", MagicMock(spec=Lftp, last_status_poll_healthy=True)),
              patch.object(controller._lftp_status, "latest", receipt),
              patch.object(controller._lftp_status, "rows", statuses),
              patch.object(controller._lftp_status, "expires_at", datetime.min if expired else datetime.now() + timedelta(seconds=2))):
            controller.decisions.serve()

    def place(*, wait=True, selected=name):
        key = ModelFile.build_file_id(selected, pair)
        file = controller._Controller__model.get_file(key)
        token = controller._reserve_move_attempt(key)
        assert token is not None
        try:
            boundary = _AutomaticMoveBoundary(controller._Controller__updater.completion_trace, controller, None,
                                              file, None, peer_regular=True, reservation=token)
            assert boundary.pending_regular_proof() is not None
            result = controller.stage_execution.move_automatic(selected, pair, boundary)
        finally:
            controller._release_move_attempt(key, token)
        if not wait or not controller._peer_links.owns(key):
            return result
        assert result is Controller.MoveFromStagingResult.DEFERRED
        job = controller._peer_links._jobs[key]
        deadline = time.monotonic() + 5
        while not job.future.done():
            assert time.monotonic() < deadline
            if controller.decisions._pending:
                serve()
            time.sleep(.002)
        return controller._peer_links.finish(key)

    try:
        for scan in scans:
            scan.run_init()
            scan.run_loop()
        controller.runtime_turn.run()
        assert all(controller.scans.reconciled(k) for k in roots)
        controller.placement_continuity.synchronize()
        pending = controller._pending_completions
        authority = regular_authority(controller, pending)
        for job_id, selected in enumerate(names, 17):
            selected_key = ModelFile.build_file_id(selected, pair)
            (stage / selected).write_bytes(b"selected")
            os.utime(stage / selected, ns=((remote / selected).stat().st_mtime_ns,) * 2)
            pending.add((selected, pair, None))
            pending.regular.retire(selected_key, selected, pair, (job_id, "get"), authority.binding(selected_key, pair))
        active = scans[0]
        pending.regular.schedule(authority, controller._Controller__active_scanner.set_pending_regular_requests,
                                 active.force_scan)
        active.run_loop()
        pending.regular.observe(active.pop_latest_result(), active.generation, authority)
        proof = pending.regular.current(key, authority)
        assert proof and controller._Controller__model_builder.has_verified_pending_regular_source(key, proof["root"])
        controller.decisions.start(scheduled=True)
        yield controller, peer_id, key, source, destination, place, serve
    finally:
        controller.exit()
        lease.release()
        for scan in scans:
            scan.close_queues()


@pytest.mark.skipif(not PrivateMoveCopy.supported(), reason="requires descriptor-anchored copies")
@pytest.mark.parametrize("peer_pair,change", [
    ("pair-a", "none"), ("pair-b", "none"), ("pair-a", "source"), ("pair-a", "conflict"), ("pair-a", "stop"),
])
def test_retired_regular_copy_yields_to_peer_and_rechecks_publication(retired_regular, peer_pair, change, monkeypatch):
    controller, peer_id, key, source, destination, place, _ = retired_regular
    pair = "pair-a"
    entered, release = Event(), Event()
    copy = placement_publication.copy_regular_file_to_temporary
    rename = placement_publication.rename_no_replace
    calls = []

    def hold(*args, **kwargs):
        calls.append(True)
        entered.set()
        assert release.wait(5)
        return copy(*args, **kwargs)

    def across_devices(src, dst):
        if src == str(source):
            raise OSError(errno.EXDEV, "separate volumes")
        return rename(src, dst)

    try:
        monkeypatch.setattr(placement_publication, "copy_regular_file_to_temporary", hold)
        monkeypatch.setattr(placement_publication, "rename_no_replace", across_devices)
        with controller._Controller__work_state_lock, controller._Controller__model_lock:
            assert place() is Controller.MoveFromStagingResult.DEFERRED
        assert entered.wait(2)
        assert place() is Controller.MoveFromStagingResult.DEFERRED
        if change == "none":
            results = []
            controller.queue_command(_collision_command(Controller.Command.Action.QUEUE, peer_id, results))
            for transferred in (15, 60):
                controller._Controller__lftp.status.return_value = [_status(2, peer_pair, transferred)]
                controller._lftp_status.next_poll_at = None
                deadline = time.monotonic() + 2
                while time.monotonic() < deadline:
                    controller.runtime_turn.run()
                    row = controller.get_model_root_updates(peer_pair, [peer_id])["records"][0]
                    if results and row["transferred_size"] == transferred:
                        break
                    time.sleep(0.01)
                else:
                    pytest.fail("peer did not progress during held copy")
            assert [code for code, _ in results] == [200]
        assert source.read_bytes() == b"selected" and not destination.exists()
        release.set()
        deadline = time.monotonic() + 2
        while not controller.placement_continuity.take_root_ready(pair, key):
            assert time.monotonic() < deadline
            time.sleep(0.01)
        if change == "source":
            source.write_bytes(b"replaced")
        elif change == "conflict":
            destination.write_bytes(b"existing")
        elif change == "stop":
            controller.queue_command(Controller.Command(Controller.Command.Action.STOP, key))
        result = place()
        assert calls == [True]
        if change == "none":
            assert result is Controller.MoveFromStagingResult.COMPLETED
            assert not source.exists() and destination.read_bytes() == b"selected"
        else:
            assert result is not Controller.MoveFromStagingResult.COMPLETED
            assert source.read_bytes() == (b"replaced" if change == "source" else b"selected")
            if change == "conflict":
                assert destination.read_bytes() == b"existing"
            else:
                assert not destination.exists()
    finally:
        release.set()


@pytest.mark.skipif(not PrivateMoveCopy.supported(), reason="requires descriptor-anchored copies")
@pytest.mark.parametrize("peer_pair,change", [
    ("pair-a", "none"), ("pair-b", "none"), ("pair-a", "stop"), ("pair-a", "source"),
    ("pair-a", "conflict"), ("pair-a", "sidecar"), ("pair-a", "link-unavailable"),
    ("pair-a", "after-source"), ("pair-a", "after-final"), ("pair-a", "after-stop"),
    ("pair-a", "after-interrupt"), ("pair-a", "interrupt"), ("pair-a", "refresh"),
    ("pair-a", "marker"), ("pair-a", "after-marker"), ("pair-a", "delete"),
])
def test_retired_regular_link_during_peer_transfer(retired_regular, peer_pair, change, monkeypatch):
    from controller import retirement_journal as journal

    controller, peer_id, key, source, destination, place, _ = retired_regular
    original = source.stat()
    write, link = journal._write_guarded_link, os.link
    entered, release = Event(), Event()
    markers, attempts = [], []

    def reject_rename(src, dst):
        assert (src, dst) == (str(source), str(destination))
        raise OSError(errno.EINVAL if peer_pair == "pair-a" else errno.ENOSYS, "unsupported")

    def hold():
        entered.set()
        assert release.wait(5)
        if change.endswith("interrupt"):
            raise InterruptedError("interrupted")

    def save(path, record, prior):
        write(path, record, prior)
        if record["phase"] == "intent":
            markers.append((path, record["context"], record["root_authority"]))
            if not change.startswith("after-"):
                hold()

    def publish(src, dst, **kwargs):
        if src != str(source):
            return link(src, dst, **kwargs)
        attempts.append(dst)
        if change == "link-unavailable":
            raise OSError(errno.ENOTSUP, "no link")
        link(src, dst, **kwargs)

    recover = journal._recover_regular_link

    def settle(*args, **kwargs):
        if change.startswith("after-"):
            hold()
        return recover(*args, **kwargs)

    monkeypatch.setattr(placement_publication, "rename_no_replace", reject_rename)
    monkeypatch.setattr(placement_publication, "copy_regular_file_to_temporary", lambda *a, **k: pytest.fail("copy"))
    monkeypatch.setattr(journal, "_write_guarded_link", save)
    monkeypatch.setattr(journal, "_recover_regular_link", settle)
    monkeypatch.setattr(os, "link", publish)
    results = []
    controller.queue_command(_collision_command(Controller.Command.Action.QUEUE, peer_id, results))
    controller._Controller__lftp.status.return_value = [_status(2, peer_pair, 15)]
    controller._lftp_status.next_poll_at = None
    controller.runtime_turn.run()
    assert [code for code, _ in results] == [200]
    assert controller.get_model_root_updates(peer_pair, [peer_id])["records"][0]["transferred_size"] == 15
    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(place)
        try:
            assert entered.wait(1), future.result(1)
            assert destination.exists() == change.startswith("after-")
            for lock in (controller._Controller__work_state_lock, controller._Controller__model_lock,
                         controller._Controller__command_flow_lock, controller._Controller__persist._ControllerPersist__lock,
                         controller._path_pair_refresh.lock, controller._Controller__command_queue.mutex):
                assert lock.acquire(blocking=False), "journal work retained a shared lock"
                lock.release()
            if change in ("stop", "after-stop"):
                controller.queue_command(Controller.Command(Controller.Command.Action.STOP, key))
            elif change == "delete":
                controller.queue_command(Controller.Command(Controller.Command.Action.DELETE_LOCAL, key))
            elif change == "refresh":
                controller._path_pair_refresh.requested = True
            elif change.endswith("marker"):
                marker = markers[0][0]
                record = journal.read(marker)
                record["context"] = ["foreign"]
                journal.write(marker, record)
            elif change in ("source", "after-source", "after-final"):
                replacement = source.with_suffix(".replacement")
                replacement.write_bytes(b"replaced")
                replacement.replace(destination if change == "after-final" else source)
            elif change == "conflict":
                destination.write_bytes(b"existing")
            elif change == "sidecar":
                source.with_name(source.name + ".lftp-pget-status").touch()
        finally:
            release.set()
        result = future.result(2)
    assert len(markers) == 1
    marker, context, roots = markers[0]
    if change in ("none", "after-stop"):
        assert result is Controller.MoveFromStagingResult.COMPLETED
        assert journal.read(marker)["phase"] == "settled"
        assert not source.exists() and destination.read_bytes() == b"selected"
        assert os.path.samestat(original, destination.stat())
    else:
        assert result is not Controller.MoveFromStagingResult.COMPLETED
        assert source.read_bytes() == (b"replaced" if change.endswith("source") else b"selected")
        if change.startswith("after-"):
            assert destination.read_bytes() == (b"replaced" if change == "after-final" else b"selected")
        elif change == "conflict":
            assert destination.read_bytes() == b"existing"
        else:
            assert not destination.exists()
        if change in ("stop", "delete", "sidecar", "link-unavailable", "refresh"):
            assert not os.path.exists(marker)
        elif change.endswith("marker"):
            assert journal.read(marker)["context"] == ["foreign"]
        else:
            assert journal.read(marker)["phase"] == "intent"
            monkeypatch.setattr(journal, "_recover_regular_link", recover)
            if not change.startswith("after-") and change != "conflict":
                assert place() is Controller.MoveFromStagingResult.DEFERRED
            outcome = journal.recover(str(source), str(destination), marker, context,
                                      tuple(roots[k]["configured_path"] for k in ("staging", "final")),
                                      require_owned_directory=lambda _: pytest.fail("directory"))
            if change == "after-interrupt":
                assert outcome is True and not source.exists() and destination.read_bytes() == b"selected"
            elif change == "interrupt":
                assert outcome is None and not os.path.exists(marker)
            else:
                assert outcome is False and source.exists()
    attempted = change.startswith("after-") or change in ("none", "link-unavailable", "conflict")
    assert attempts == ([str(destination)] if attempted else [])


@pytest.mark.skipif(not PrivateMoveCopy.supported(), reason="requires descriptor-anchored copies")
@pytest.mark.parametrize("peer_pair", ["pair-a", "pair-b"])
@pytest.mark.parametrize("window", ["intent", "link", "linked", "unlink", "displaced"])
def test_peer_link_owner_finishes_before_delete_can_dispatch(retired_regular, peer_pair, window, monkeypatch):
    from controller import retirement_journal as journal

    controller, peer_id, key, source, destination, place, _ = retired_regular
    entered, release = Event(), Event()
    sync, unlink, link = os.fsync, os.unlink, os.link
    claims = []

    def reject_rename(src, dst):
        assert (src, dst) == (str(source), str(destination))
        raise OSError(errno.EINVAL, "unsupported")

    def hold():
        entered.set()
        assert release.wait(5)

    def publish(src, dst, **kwargs):
        if window == "link" and src == str(source):
            hold()
        link(src, dst, **kwargs)

    def sync_file(fd):
        temp = Path(os.readlink(f"/proc/self/fd/{fd}"))
        if temp.name.startswith(".seedsync-retirement-write-"):
            phase = journal.read(str(temp))["phase"]
            if window == phase:
                hold()
            if window == "displaced" and phase == "deleting":
                claims.extend(source.parent.glob(".seedsync-retire-*"))
                hold()
        sync(fd)

    def remove(path, *args, **kwargs):
        if window == "unlink" and os.path.basename(path).startswith(".seedsync-retire-"):
            claims.append(Path(path))
            hold()
        unlink(path, *args, **kwargs)

    monkeypatch.setattr(placement_publication, "rename_no_replace", reject_rename)
    monkeypatch.setattr(os, "fsync", sync_file)
    monkeypatch.setattr(os, "link", publish)
    monkeypatch.setattr(os, "unlink", remove)
    admissions = controller._Controller__command_processes.admissions
    action = Controller.Command.Action.DELETE_LOCAL
    rejected = []
    command = _collision_command(action, key, rejected)
    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(place)
        try:
            assert entered.wait(2), future.result(1)
            assert destination.exists() == (window not in ("intent", "link"))
            assert (source if not claims else claims[0]).read_bytes() == b"selected"
            controller.queue_command(command)
            aliases = []
            for operation, target in (
                (Controller.Command.Action.STOP, key),
                (Controller.Command.Action.QUEUE, key),
                (Controller.Command.Action.QUEUE, ModelFile.build_file_id(source.name + "/child", "pair-a")),
                (Controller.Command.Action.STOP, source.name),
            ):
                controller.queue_command(_collision_command(operation, target, aliases))
            assert not controller._peer_links.blocks(ModelFile.build_file_id(source.name, "pair-b"))
            assert admissions.owns(command) and command in controller._Controller__command_queue.queue
            assert not admissions.matches(command, key) and not admissions.native_for(key)
            assert controller._reserve_move_attempt(key) is None
            results = []
            start = time.monotonic()
            controller.queue_command(_collision_command(Controller.Command.Action.QUEUE, peer_id, results))
            for transferred in (15, 60):
                controller._Controller__lftp.status.return_value = [_status(2, peer_pair, transferred)]
                controller._lftp_status.next_poll_at = None
                controller.runtime_turn.run()
                row = controller.get_model_root_updates(peer_pair, [peer_id])["records"][0]
                assert row["transferred_size"] == transferred
                assert not admissions.matches(command, key) and not admissions.native_for(key)
                assert [code for code, _ in aliases] == [503] * 4
                assert [code for code, _ in rejected] == [503]
                assert key not in controller._Controller__persist.final_move_succeeded_file_names
                assert controller._peer_links.owns(key) and not future.done()
            assert [code for code, _ in results] == [200]
            print(window, peer_pair, "queue_ms", (results[0][1] - start) * 1000,
                  "progress_ms", (time.monotonic() - start) * 1000)
            if window == "displaced":
                replacement = source.with_suffix(".replacement")
                replacement.write_bytes(b"replaced")
                replacement.replace(destination)
        finally:
            release.set()
        result = future.result(2)
    assert [code for code, _ in rejected] == [503]
    assert not admissions.owns(command) and command not in controller._Controller__command_queue.queue
    assert not admissions.matches(command, key) and not admissions.native_for(key)
    assert not controller._peer_links.owns(key) and key not in controller._move_attempts.entries
    if window == "intent":
        assert result is Controller.MoveFromStagingResult.DEFERRED
        assert source.read_bytes() == b"selected" and not destination.exists()
    elif window == "displaced":
        assert result is Controller.MoveFromStagingResult.FAILED
        assert destination.read_bytes() == b"replaced" and claims[0].read_bytes() == b"selected"
    else:
        assert result is Controller.MoveFromStagingResult.COMPLETED
        assert key in controller._Controller__persist.final_move_succeeded_file_names
        assert not source.exists() and destination.read_bytes() == b"selected"
        assert not any(source.parent.glob(".seedsync-retire-*"))


@pytest.mark.skipif(not PrivateMoveCopy.supported(), reason="requires descriptor-anchored copies")
@pytest.mark.parametrize("peer_pair", ["pair-a"])
@pytest.mark.parametrize("phase,restart", [
    ("intent", False), ("linked", False), ("deleting", False), ("settled", False),
    ("linked", True), ("deleting", True), ("settled", True),
])
def test_peer_link_preserves_intervening_journal_during_fsync(
        retired_regular, peer_pair, phase, restart, monkeypatch, tmp_path):
    from controller import retirement_journal as journal

    controller, peer_id, key, source, destination, place, _ = retired_regular
    marker = tmp_path / journal.marker_name(key)
    fsync = os.fsync
    replaced = []

    def reject_rename(src, dst):
        assert (src, dst) == (str(source), str(destination))
        raise OSError(errno.EINVAL, "unsupported")

    def displace(fd):
        fsync(fd)
        temp = Path(os.readlink(f"/proc/self/fd/{fd}"))
        if temp.name.startswith(".seedsync-retirement-write-") and journal.read(str(temp))["phase"] == phase:
            assert marker.exists() == (phase != "intent")
            foreign = tmp_path / "foreign"
            foreign.write_bytes(b"other owner")
            foreign.replace(marker)
            replaced.append(marker.stat())

    monkeypatch.setattr(placement_publication, "rename_no_replace", reject_rename)
    monkeypatch.setattr(os, "fsync", displace)
    if restart:
        with patch.object(journal, "_recover_regular_link", side_effect=InterruptedError("linked")):
            assert place() is Controller.MoveFromStagingResult.FAILED
        intent = journal.read(str(marker))
        assert intent["phase"] == "intent" and source.samefile(destination)
        with pytest.raises(OSError):
            placement_publication.settle_retirement_journal(
                str(source), str(destination), str(marker), intent["context"],
                (str(source.parent), str(destination.parent)),
            )
    else:
        assert place() is not Controller.MoveFromStagingResult.COMPLETED
    assert len(replaced) == 1 and os.path.samestat(marker.stat(), replaced[0])
    assert marker.read_bytes() == b"other owner"
    assert not list(tmp_path.glob(".seedsync-retirement-write-*"))
    assert source.exists() == (phase in ("intent", "linked"))
    assert destination.exists() == (phase != "intent")
    claims = list(source.parent.glob(".seedsync-retire-*"))
    assert len(claims) == int(phase == "deleting")
    for path in (source, destination, *claims):
        if path.exists():
            assert path.read_bytes() == b"selected"


@pytest.mark.skipif(not PrivateMoveCopy.supported(), reason="requires descriptor-anchored copies")
@pytest.mark.parametrize("peer_pair", ["pair-a"])
@pytest.mark.parametrize("failure", ["journal", "payload"])
def test_peer_link_unsupported_waits_for_idle_before_fallback(retired_regular, peer_pair, failure, monkeypatch):
    controller, peer_id, key, source, destination, place, _ = retired_regular
    link = os.link
    failures = []

    def reject_rename(src, dst):
        raise OSError(errno.EINVAL, "unsupported")

    def reject_link(src, dst, **kwargs):
        if (failure == "journal" and os.path.basename(src).startswith(".seedsync-retirement-write-")
                or failure == "payload" and src == str(source)):
            failures.append(src)
            raise OSError(errno.ENOTSUP, "unsupported")
        return link(src, dst, **kwargs)

    monkeypatch.setattr(placement_publication, "rename_no_replace", reject_rename)
    monkeypatch.setattr(os, "link", reject_link)
    with patch.object(placement_publication, "copy_to_publish_temporary", side_effect=AssertionError("inline copy")):
        assert place() is Controller.MoveFromStagingResult.DEFERRED
    assert len(failures) == 1 and not destination.exists() and source.read_bytes() == b"selected"
    assert controller.stage_execution.move(source.name, "pair-a") is Controller.MoveFromStagingResult.COMPLETED
    assert not source.exists() and destination.read_bytes() == b"selected"


@pytest.mark.skipif(not PrivateMoveCopy.supported(), reason="requires descriptor-anchored copies")
@pytest.mark.parametrize("peer_pair", ["pair-a"])
@pytest.mark.parametrize("stale", ["census", "reservation", "proof", "lifecycle", "root", "restart"])
def test_peer_link_writer_revalidates_current_owner(retired_regular, peer_pair, stale, monkeypatch):
    controller, _, key, source, destination, place, serve = retired_regular

    def reject_rename(*_):
        raise OSError(errno.ENOTSUP, "unsupported")

    monkeypatch.setattr(placement_publication, "rename_no_replace", reject_rename)
    with controller.decisions.turn():
        assert place(wait=False) is Controller.MoveFromStagingResult.DEFERRED
    job = controller._peer_links._jobs[key]
    deadline = time.monotonic() + 2
    while not controller.decisions._pending:
        assert time.monotonic() < deadline
        time.sleep(.002)
    foreign = object()
    if stale == "reservation":
        controller._move_attempts.entries[key] = foreign
    elif stale == "proof":
        controller._pending_completions.regular.discard(key)
    elif stale == "lifecycle":
        controller.transfer_lifecycle.advance(key)
    elif stale == "root":
        controller._Controller__path_pair_staging_paths["pair-a"] = str(source.parent / "other")
    elif stale == "restart":
        monkeypatch.setattr(controller._Controller__active_scan_process, "_ScannerProcess__session_token", "replacement")
    serve(complete=stale != "census")
    assert isinstance(job.future.exception(2), placement_publication.MovePublicationDeferred)
    controller._peer_links.harvest()
    assert not job.committed and not controller._peer_links.owns(key)
    assert source.read_bytes() == b"selected" and not destination.exists()
    if stale == "reservation":
        assert controller._move_attempts.entries.pop(key) is foreign


@pytest.mark.skipif(not PrivateMoveCopy.supported(), reason="requires descriptor-anchored copies")
@pytest.mark.parametrize("peer_pair", ["pair-a"])
@pytest.mark.parametrize("phase", ["intent", "linked", "deleting"])
def test_peer_link_shutdown_keeps_lease_until_worker_exits(
        retired_regular, peer_pair, phase, tmp_path, monkeypatch):
    import subprocess
    import sys
    from controller import retirement_journal as journal

    controller, _, key, source, destination, place, serve = retired_regular
    lease = controller._retain_runtime.__self__
    marker = tmp_path / journal.marker_name(key)
    entered, release = Event(), Event()
    sync = os.fsync

    def hold(fd):
        sync(fd)
        temp = Path(os.readlink(f"/proc/self/fd/{fd}"))
        if temp.name.startswith(".seedsync-retirement-write-") and journal.read(str(temp))["phase"] == phase:
            entered.set()
            assert release.wait(8)
            if phase != "intent":
                raise InterruptedError("interrupted before phase installation")

    def reject_rename(*_):
        raise OSError(errno.EINVAL, "unsupported")

    def contender():
        result = subprocess.run([sys.executable, "-c", """
from pathlib import Path
import sys
from migration.runtime_exclusion import RuntimeExclusion, RuntimeExclusionError
from controller import placement_publication as fs, retirement_journal as journal
root, src, dst, marker = sys.argv[1:]
try:
    lease = RuntimeExclusion(Path(root), "normal-runtime")
except RuntimeExclusionError:
    print("blocked")
else:
    with lease:
        record = journal.read(marker)
        if record:
            assert fs.settle_retirement_journal(src, dst, marker, record["context"],
                                               (str(Path(src).parent), str(Path(dst).parent))) is True
        print("recovered" if record else "absent")
""", str(tmp_path), str(source), str(destination), str(marker)],
                                timeout=5, capture_output=True, text=True)
        assert result.returncode == 0, result.stderr
        return result.stdout.strip()

    monkeypatch.setattr(placement_publication, "rename_no_replace", reject_rename)
    monkeypatch.setattr(os, "fsync", hold)
    with controller.decisions.turn():
        assert place(wait=False) is Controller.MoveFromStagingResult.DEFERRED
    job = controller._peer_links._jobs[key]
    try:
        deadline = time.monotonic() + 3
        while not entered.wait(.002):
            assert time.monotonic() < deadline
            if controller.decisions._pending:
                serve()
        started = time.monotonic()
        controller.exit()
        elapsed = time.monotonic() - started
        assert elapsed < 2 and not job.future.done()
        lease.release()
        assert lease.retain_posix() is None
        assert contender() == "blocked"
        assert controller._peer_links.owns(key) and controller._peer_links._closed
        print("shutdown", phase, "elapsed_ms", elapsed * 1000)
    finally:
        release.set()
    assert job.future.exception(2) is not None
    assert contender() == ("absent" if phase == "intent" else "recovered")
    assert source.exists() == (phase == "intent")
    assert destination.exists() == (phase != "intent")
    assert (source if source.exists() else destination).read_bytes() == b"selected"
    assert not list(source.parent.glob(".seedsync-retire-*"))


@pytest.mark.skipif(not PrivateMoveCopy.supported(), reason="requires descriptor-anchored copies")
@pytest.mark.parametrize("peer_pair", ["pair-a"])
@pytest.mark.parametrize("retired_regular", [("second.bin", "third.bin")], indirect=True)
def test_peer_link_uses_both_owned_slots_and_defers_only_when_full(retired_regular, peer_pair, monkeypatch):
    controller, _, key, source, destination, place, serve = retired_regular
    second, third = "second.bin", "third.bin"
    second_key, third_key = (ModelFile.build_file_id(name, peer_pair) for name in (second, third))
    entered = {name: Event() for name in (source.name, second)}
    release = {name: Event() for name in entered}
    link = os.link

    def reject_rename(*_):
        raise OSError(errno.EINVAL, "unsupported")

    def hold(src, dst, **kwargs):
        name = os.path.basename(src)
        if name in entered:
            entered[name].set()
            assert release[name].wait(5)
        link(src, dst, **kwargs)

    def start(name):
        with controller.decisions.turn():
            assert place(wait=False, selected=name) is Controller.MoveFromStagingResult.DEFERRED
        deadline = time.monotonic() + 2
        while not entered[name].wait(.002):
            assert time.monotonic() < deadline
            if controller.decisions._pending:
                serve()

    monkeypatch.setattr(placement_publication, "rename_no_replace", reject_rename)
    monkeypatch.setattr(os, "link", hold)
    try:
        start(source.name)
        assert controller.placement_continuity.copies.link_attempt(peer_pair, key) is None
        start(second)
        assert controller._peer_links.owns(key) and controller._peer_links.owns(second_key)
        assert place(wait=False, selected=third) is Controller.MoveFromStagingResult.DEFERRED
        assert not controller._peer_links.owns(third_key) and third_key not in controller._move_attempts.entries
        assert (source.parent / third).read_bytes() == b"selected"
        release[second].set()
        assert controller._peer_links._jobs[second_key].future.result(2) is None
        with controller.decisions.turn():
            controller._peer_links.harvest()
        assert second_key in controller._Controller__persist.final_move_succeeded_file_names
        assert (destination.parent / second).read_bytes() == b"selected"
        assert not (source.parent / second).exists()
        assert place(selected=third) is Controller.MoveFromStagingResult.COMPLETED
        assert (destination.parent / third).read_bytes() == b"selected"
        assert controller._peer_links.owns(key) and source.exists() and not destination.exists()
    finally:
        for gate in release.values():
            gate.set()
    assert controller._peer_links._jobs[key].future.result(2) is None
    controller.runtime_turn.run()
    assert not controller._peer_links and not source.exists() and destination.read_bytes() == b"selected"


@pytest.mark.skipif(not PrivateMoveCopy.supported(), reason="requires descriptor-anchored copies")
@pytest.mark.parametrize("peer_pair", ["pair-a"])
def test_peer_link_restart_waits_only_for_its_previous_worker(retired_regular, peer_pair, tmp_path, monkeypatch):
    from common import ServiceExit, ServiceRestart
    from controller import retirement_journal as journal
    from migration.runtime_exclusion import RuntimeExclusion
    from seedsync import _run_process_loop

    controller, _, key, source, destination, place, serve = retired_regular
    lease = controller._retain_runtime.__self__
    entered, release, stopped, rebuilt = Event(), Event(), Event(), Event()
    sync = os.fsync

    def reject_rename(*_):
        raise OSError(errno.EINVAL, "unsupported")

    def hold(fd):
        sync(fd)
        temp = Path(os.readlink(f"/proc/self/fd/{fd}"))
        if temp.name.startswith(".seedsync-retirement-write-") and journal.read(str(temp))["phase"] == "linked":
            entered.set()
            assert release.wait(6)

    def first():
        controller.exit()
        lease.release()
        stopped.set()
        raise ServiceRestart()

    def second():
        with RuntimeExclusion(tmp_path, "normal-runtime"):
            rebuilt.set()
            assert not source.exists() and destination.read_bytes() == b"selected"
            assert journal.read(str(tmp_path / journal.marker_name(key)))["phase"] == "settled"
        raise ServiceExit()

    instances = iter([SimpleNamespace(run=first, runtime_exclusion=lease), SimpleNamespace(run=second)])
    monkeypatch.setattr(placement_publication, "rename_no_replace", reject_rename)
    monkeypatch.setattr(os, "fsync", hold)
    with controller.decisions.turn():
        assert place(wait=False) is Controller.MoveFromStagingResult.DEFERRED
    deadline = time.monotonic() + 2
    while not entered.wait(.002):
        assert time.monotonic() < deadline
        if controller.decisions._pending:
            serve()
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(_run_process_loop, lambda: next(instances))
        try:
            assert stopped.wait(2)
            assert not rebuilt.wait(.1) and not future.done()
        finally:
            release.set()
        future.result(2)
    assert rebuilt.is_set()


@pytest.mark.skipif(not PrivateMoveCopy.supported(), reason="requires descriptor-anchored copies")
@pytest.mark.parametrize("peer_pair", ["pair-a"])
@pytest.mark.parametrize("error", [errno.EACCES, errno.EINVAL, errno.ENOTSUP])
def test_peer_link_rebuilds_do_not_spin_on_persistent_journal_failure(
        retired_regular, peer_pair, error, monkeypatch):
    from controller.automatic_move import AutomaticMoveAttempts, AutomaticMoveMarkers
    from controller.pending_completion_proof import CompletionRoute
    from controller.placement_completion import PlacementOutcome
    from controller.placement_cycle import PlacementCycle

    controller, _, key, source, destination, place, _ = retired_regular
    model = controller._Controller__model
    persist = controller._Controller__persist
    retries = controller._root_retries
    markers = AutomaticMoveMarkers(
        persist, retries, controller._pending_completions, controller._final_moves,
        controller._Controller__MAX_MOVE_FAILURES, controller._Controller__MOVE_RETRY_DELAYS,
    )
    calls = []

    def reject_rename(*_):
        raise OSError(errno.EINVAL, "unsupported")

    def reject_link(src, dst, **kwargs):
        assert os.path.basename(src).startswith(".seedsync-retirement-write-")
        calls.append(time.monotonic())
        raise OSError(error, "journal unavailable")

    monkeypatch.setattr(placement_publication, "rename_no_replace", reject_rename)
    monkeypatch.setattr(os, "link", reject_link)

    def rebuild():
        moves = AutomaticMoveAttempts(None, None, lambda *_: None, model.get_file, lambda *_: False, set())
        cycle = PlacementCycle(model, markers, moves, set(), lambda _: True, lambda _: True, lambda *_: False)
        for file, _ in cycle.pending_moves(route=lambda *a, **k: CompletionRoute.PEER,
                                           discard=lambda _: pytest.fail("lost pending owner"), decision=lambda *_: None):
            assert file.file_id == key
            assert place(wait=False) is Controller.MoveFromStagingResult.DEFERRED
            markers.retain(key, (file.name, file.path_pair_id, file.path_pair_name), PlacementOutcome.DEFER)
            if controller._peer_links.owns(key):
                controller._peer_links._jobs[key].future.exception(2)
                controller._peer_links.harvest()

    for _ in range(12):
        rebuild()
    print("journal errno", error, "attempts", len(calls), "counts", persist.move_failure_counts.get(key, 0))
    assert len(calls) == 1
    assert key in controller._pending_completions and source.read_bytes() == b"selected" and not destination.exists()
    assert key not in persist.final_move_succeeded_file_names and key not in persist.downloaded_file_names
    if error == errno.EACCES:
        for index, seconds in enumerate(controller._Controller__MOVE_RETRY_DELAYS, 1):
            assert persist.move_failure_counts[key] == index
            assert 0 < (retries.due[key] - datetime.now()).total_seconds() <= seconds
            retries.due[key] = datetime.min
            rebuild()
        rebuild()
        assert len(calls) == controller._Controller__MAX_MOVE_FAILURES and key in markers.failed_files()
    else:
        assert key not in persist.move_failure_counts and key not in retries.due


@pytest.mark.skipif(not PrivateMoveCopy.supported(), reason="requires descriptor-anchored copies")
@pytest.mark.parametrize("peer_pair", ["pair-a"])
@pytest.mark.parametrize("error", [errno.EACCES, errno.ENOTSUP])
@pytest.mark.parametrize("supersede", [True, False])
def test_peer_link_failure_is_charged_only_to_the_retired_owner(
        retired_regular, peer_pair, error, supersede, monkeypatch):
    from controller.automatic_placement import regular_authority

    controller, _, key, source, destination, place, serve = retired_regular
    pending = controller._pending_completions
    regular = pending.regular
    original = regular.record(key)
    link = os.link

    def reject_rename(*_):
        raise OSError(errno.EINVAL, "unsupported")

    def reject_payload(src, dst, **kwargs):
        if src == str(source):
            raise OSError(error, "payload unavailable")
        return link(src, dst, **kwargs)

    def replace_job():
        regular.retire(key, source.name, peer_pair, (29, "get"), regular_authority(controller, pending).binding(key, peer_pair))
        assert regular.record(key) is not original

    monkeypatch.setattr(placement_publication, "rename_no_replace", reject_rename)
    monkeypatch.setattr(os, "link", reject_payload)
    with controller.decisions.turn():
        assert place(wait=False) is Controller.MoveFromStagingResult.DEFERRED
    job = controller._peer_links._jobs[key]
    deadline = time.monotonic() + 2
    while not controller.decisions._pending:
        assert time.monotonic() < deadline
        time.sleep(.002)
    serve()
    assert job.future.result(2).errno == error
    if supersede:
        replace_job()
    controller._peer_links.harvest()
    counts = controller._Controller__persist.move_failure_counts
    assert counts.get(key, 0) == int(error == errno.EACCES and not supersede)
    assert (regular.link_candidate(key) is None) == (error == errno.ENOTSUP and not supersede)
    if not supersede:
        replace_job()
    assert regular.link_candidate(key) is regular.record(key) and regular.record(key).job == (29, "get")
    assert source.read_bytes() == b"selected" and not destination.exists()


@pytest.mark.skipif(not PrivateMoveCopy.supported(), reason="requires descriptor-anchored copies")
@pytest.mark.parametrize("peer_pair", ["pair-a"])
@pytest.mark.parametrize("change", ["current", "incomplete", "expired", "stop", "shutdown", "unserved"])
def test_reserved_peer_link_rechecks_authority_after_slow_writer(retired_regular, peer_pair, change, monkeypatch):
    from controller.owner_decisions import DECISION_TIMEOUT

    controller, _, key, source, destination, place, serve = retired_regular
    controller.scan_authority.local = set()
    controller._Controller__model_builder.set_unknown_local_path_pair_ids({peer_pair})

    def reject_rename(*_):
        raise OSError(errno.EINVAL, "unsupported")

    monkeypatch.setattr(placement_publication, "rename_no_replace", reject_rename)
    with controller.decisions.turn():
        assert place(wait=False) is Controller.MoveFromStagingResult.DEFERRED
        job = controller._peer_links._jobs[key]
        deadline = time.monotonic() + 2
        while not controller.decisions._pending:
            assert time.monotonic() < deadline
            time.sleep(.002)
        # No foreground caller or lock may be tied to the reserved wait.
        if change in ("current", "expired", "unserved"):
            time.sleep(DECISION_TIMEOUT + .15)
        assert not destination.exists() and source.read_bytes() == b"selected"
        if change == "stop":
            controller.queue_command(Controller.Command(Controller.Command.Action.STOP, key))
        assert not job.future.done()
        if change == "unserved":
            # This writer never serves the request. Shutdown must refuse
            # it even with a controller turn still bound.
            controller.decisions.close()
    if change in ("shutdown", "unserved"):
        before_close = time.monotonic()
        controller.exit()
        assert time.monotonic() - before_close < 1
    else:
        serve(complete=change != "incomplete", expired=change == "expired")
    error = job.future.exception(2)
    controller._peer_links.harvest()
    assert not controller._peer_links.owns(key)
    if change == "current":
        assert error is None and job.committed
        assert not source.exists() and destination.read_bytes() == b"selected"
        assert key in controller._Controller__persist.final_move_succeeded_file_names
    else:
        assert isinstance(error, placement_publication.MovePublicationDeferred) and not job.committed
        assert not destination.exists() and source.read_bytes() == b"selected"
        assert key not in controller._Controller__persist.final_move_succeeded_file_names


@pytest.mark.skipif(not PrivateMoveCopy.supported(), reason="requires descriptor-anchored copies")
@pytest.mark.parametrize("peer_pair,change", [
    ("pair-a", "current"), ("pair-b", "current"), ("pair-a", "incomplete"),
    ("pair-a", "resumed"), ("pair-a", "stop"), ("pair-a", "shutdown"), ("pair-a", "stalled"),
])
def test_prepared_link_uses_poll_harvest_without_restarting(retired_regular, peer_pair, change, monkeypatch):
    from controller.lftp_operation_owner import LftpCommand, LftpExecutionTrace
    from lftp import Lftp
    from model.transfer import TransferPoll
    from unittest.mock import MagicMock

    controller, _, key, source, destination, place, _ = retired_regular
    controller.scan_authority.local = set()
    controller._Controller__model_builder.set_unknown_local_path_pair_ids({"pair-a"})
    owner = controller._Controller__lftp_owner
    stage = controller._Controller__path_pair_staging_paths[peer_pair]
    remote = controller._Controller__path_pairs_by_id[peer_pair].remote_path
    name = source.name if change == "resumed" else "peer.bin"
    peer = LftpJobStatus(2, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, name, "",
                         remote_path=os.path.join(remote, name), local_path=stage)
    peer.path_pair_id = peer_pair
    rows = ((peer.file_id, peer_pair, peer.remote_path, peer.local_path, peer.type, peer.state, None),)
    poll = TransferPoll([peer], True, change != "incomplete", rows)

    def reject_rename(*_):
        raise OSError(errno.EINVAL, "unsupported")

    monkeypatch.setattr(placement_publication, "rename_no_replace", reject_rename)
    with controller.decisions.turn():
        assert place(wait=False) is Controller.MoveFromStagingResult.DEFERRED
        job = controller._peer_links._jobs[key]
        deadline = time.monotonic() + 2
        while not controller.decisions._pending:
            assert time.monotonic() < deadline
            time.sleep(.002)
        # A completed poll is still unavailable until the writer adopts it.
        owner.status.begin_poll(asynchronous=True)
        owner.status.refresh_at()
        assert owner.submit(LftpCommand("status", lambda: poll), LftpExecutionTrace())
        assert owner.status_future.result(2) is poll
        controller.decisions.serve()
        assert controller.decisions._pending and not job.committed
        assert source.exists() and not destination.exists()
    if change == "shutdown":
        controller.exit()
    elif change == "stalled":
        # The writer cannot collect this transport. Stop yielding after
        # one further turn, without starting a second worker or journal.
        for _ in range(2):
            with controller.decisions.turn():
                controller.decisions.serve()
        owner.discard_status()
    else:
        if change == "stop":
            controller.queue_command(Controller.Command(Controller.Command.Action.STOP, key))
        with patch.object(controller, "_Controller__lftp", MagicMock(spec=Lftp, last_status_poll_healthy=True)):
            controller.runtime_turn.run()
            assert owner.status_future is None and owner.status.adopted.statuses is poll.statuses
    if change != "current":
        assert isinstance(job.future.exception(2), placement_publication.MovePublicationDeferred)
        controller._peer_links.harvest()
        assert not job.committed and not destination.exists() and source.read_bytes() == b"selected"
        assert key not in controller._move_attempts.entries
        return
    assert job.future.result(2) is None
    controller._peer_links.harvest()
    assert job.committed and not source.exists() and destination.read_bytes() == b"selected"
    assert key in controller._Controller__persist.final_move_succeeded_file_names


@pytest.mark.skipif(not PrivateMoveCopy.supported(), reason="requires descriptor-anchored copies")
@pytest.mark.parametrize("peer_pair", ["pair-a", "pair-b"])
def test_peer_commands_during_queued_link_decision(retired_regular, peer_pair, monkeypatch):
    controller, peer_id, key, source, destination, place, serve = retired_regular
    controller.scan_authority.local = set()
    controller._Controller__model_builder.set_unknown_local_path_pair_ids({"pair-a"})

    def reject_rename(*_):
        raise OSError(errno.EINVAL, "unsupported")

    monkeypatch.setattr(placement_publication, "rename_no_replace", reject_rename)
    with controller.decisions.turn():
        assert place(wait=False) is Controller.MoveFromStagingResult.DEFERRED
        job = controller._peer_links._jobs[key]
        deadline = time.monotonic() + 2
        while not controller.decisions._pending:
            assert time.monotonic() < deadline
            time.sleep(.002)
        # A request queued during command dispatch waits for its next
        # service point. Disjoint work still runs and Stop cancels the grant.
        peer, stop = [], []
        start = time.monotonic()
        controller.queue_command(_collision_command(Controller.Command.Action.QUEUE, peer_id, peer))
        controller.queue_command(_collision_command(Controller.Command.Action.STOP, key, stop))
        controller._Controller__process_commands()
        assert [code for code, _ in peer] == [200]
        assert [code for code, _ in stop] == [503]
        assert job.cancelled and not job.committed and not job.future.done()
        print(peer_pair, "queue_ms", (peer[0][1] - start) * 1000, "stop_ms", (stop[0][1] - start) * 1000)
    serve()
    assert isinstance(job.future.exception(2), placement_publication.MovePublicationDeferred)
    controller._peer_links.harvest()
    assert key not in controller._move_attempts.entries
    assert source.read_bytes() == b"selected" and not destination.exists()


@pytest.mark.skipif(not PrivateMoveCopy.supported(), reason="requires descriptor-anchored copies")
@pytest.mark.parametrize("peer_pair", ["pair-a"])
@pytest.mark.parametrize("retired_regular", [("second.bin",)], indirect=True)
def test_reserved_peer_links_survive_repeated_slow_turns(retired_regular, peer_pair, monkeypatch):
    controller, _, _, source, destination, place, serve = retired_regular
    controller.scan_authority.local = set()
    controller._Controller__model_builder.set_unknown_local_path_pair_ids({peer_pair})
    attempts = []

    def reject_rename(src, dst):
        attempts.append(src)
        raise OSError(errno.EINVAL, "unsupported")

    monkeypatch.setattr(placement_publication, "rename_no_replace", reject_rename)
    for selected in (source.name, "second.bin"):
        key = ModelFile.build_file_id(selected, peer_pair)
        with controller.decisions.turn():
            assert place(wait=False, selected=selected) is Controller.MoveFromStagingResult.DEFERRED
            job = controller._peer_links._jobs[key]
            deadline = time.monotonic() + 2
            while not controller.decisions._pending:
                assert time.monotonic() < deadline
                time.sleep(.002)
            # Foreground work still times out when a writer cannot service
            # it. The prepared worker has no such caller waiting for it.
            with ThreadPoolExecutor(max_workers=1) as pool:
                began = time.monotonic()
                response = pool.submit(controller.decisions.decide, lambda: pytest.fail("late grant"), False)
                assert response.result(1.7) is False
                elapsed = time.monotonic() - began
                assert elapsed < 1.7
                time.sleep(max(0, 2.4 - elapsed))
            assert not job.future.done() and not job.committed
        serve()
        assert job.future.result(2) is None
        controller._peer_links.harvest()
        assert key in controller._Controller__persist.final_move_succeeded_file_names
        assert (destination.parent / selected).read_bytes() == b"selected"
        assert not (source.parent / selected).exists()
        print("slow_turn_ms", (time.monotonic() - began) * 1000, "foreground_ms", elapsed * 1000)
    assert attempts == [str(source), str(source.parent / "second.bin")]


@pytest.mark.skipif(os.name != "posix", reason="requires native collision custody")
@pytest.mark.parametrize(("peer_pair", "case"), [
    ("pair-a", "equal"), ("pair-b", "equal"), ("pair-a", "unequal"), ("pair-b", "unequal"),
    ("pair-a", "nested-equal"),
    ("pair-a", "stop"), ("pair-a", "refresh"), ("pair-a", "shutdown"),
    ("pair-a", "final-replaced"), ("pair-a", "stage-replaced"), ("pair-a", "remote-changed"),
])
def test_held_retry_move_collision_settlement_keeps_peer_progress_live(tmp_path, peer_pair, case):
    equal = case != "unequal"
    controller, scans, roots, source, destination, contents, target_id, peer_id = _collision_controller(tmp_path, peer_pair)
    stage_root, remote_root, final_root = roots["pair-a"]
    remaining = remote_root / "collision" / "remaining.bin"
    if case == "nested-equal":
        remaining.unlink()
        for root in (stage_root, remote_root, final_root):
            folder = root / "collision"
            nested = folder / "volume"
            nested.mkdir()
            (folder / source.name).rename(nested / source.name)
        source = source.parent / "volume" / source.name
        destination = destination.parent / "volume" / destination.name
    else:
        remaining_final = final_root / "collision" / remaining.name
        remaining_final.write_bytes(remaining.read_bytes())
        os.utime(remaining_final, ns=(remaining.stat().st_atime_ns, remaining.stat().st_mtime_ns))
    final_contents = contents if equal else b"z" * len(contents)
    if not equal:
        destination.write_bytes(final_contents)
        os.utime(destination, ns=(1_700_000_000_000_000_000,) * 2)
    original_inode, final_inode = source.stat().st_ino, destination.stat().st_ino
    destination_digest = hashlib.sha256(final_contents).hexdigest()
    persist = controller._Controller__persist
    persist.move_failure_counts[target_id] = Controller._Controller__MAX_MOVE_FAILURES
    builder = controller._Controller__model_builder
    builder.set_move_failed_files({target_id})
    status_deadline = datetime.now() + timedelta(seconds=30)
    controller._lftp_status.expires_at = status_deadline
    controller._lftp_status.next_poll_at = status_deadline
    controller._lftp_status.rows = []

    held, release = Event(), Event()
    first_results, retry_results, peer_results, stop_results, times = [], [], [], [], []
    operation = "_retire_equal" if equal else "restore_source"
    native = getattr(collision_claim, operation)

    def held_operation(*args, **kwargs):
        assert "settle_comparison" in [frame.function for frame in inspect.stack(context=0)]
        times.append(time.monotonic())
        held.set()
        assert release.wait(5), "native Retry Move barrier expired"
        times.append(time.monotonic())
        return native(*args, **kwargs)

    def reach_settlement():
        deadline = time.monotonic() + 2
        while not held.is_set() and not retry_results and time.monotonic() < deadline:
            controller.runtime_turn.run()
            held.wait(0.01)

    try:
        for scan in scans:
            scan.run_init()
            scan.run_loop()
        controller.runtime_turn.run()
        assert all(controller.scans.reconciled(pair) for pair in roots)
        assert controller._Controller__model.get_file(target_id).state is ModelFile.State.MOVE_FAILED
        assert builder.has_verified_staging_collision_remote_identity(target_id)
        controller.queue_command(_collision_command(Controller.Command.Action.RETRY_MOVE, target_id, first_results))
        deadline = time.monotonic() + 2
        while not first_results and time.monotonic() < deadline:
            controller.runtime_turn.run()
            time.sleep(0.01)
        assert [code for code, _ in first_results] == [409]
        claim = controller._collisions.claim
        assert isinstance(claim, collision_claim.CollisionClaim) and claim.file_id == target_id
        assert Path(claim.private).stat().st_ino == original_inode and Path(claim.sidecar).is_file()
        assert controller._collisions.comparison.result(timeout=2)[0] == ("equal" if equal else "mismatch")
        scans[1].run_loop()
        controller.runtime_turn.run()
        file = controller._Controller__model.get_file(target_id)
        paths = controller._retry_execution().inspect_collision(file, fallback=True).paths
        assert paths is not None and builder.has_verified_staging_collision_remote_identity(
            target_id, claimed_paths=paths.claimed,
        )

        with patch.object(collision_claim, operation, side_effect=held_operation), \
                ThreadPoolExecutor(max_workers=1) as processing:
            controller.queue_command(_collision_command(Controller.Command.Action.RETRY_MOVE, target_id, retry_results))
            work = processing.submit(reach_settlement)
            try:
                assert held.wait(2), f"Retry Move never reached terminal custody: {retry_results!r}"
                assert not retry_results and not source.exists() and target_id not in persist.downloaded_file_names
                assert controller._Controller__progressive_local_scan_state.has_root_move_invalidation("pair-a", "collision")
                start = time.monotonic()
                controller.queue_command(_collision_command(Controller.Command.Action.QUEUE, peer_id, peer_results))
                try:
                    work.result(timeout=0.25)
                except TimeoutError:
                    pass
                available = {}
                for label, mutex in (
                    ("work_state", controller._Controller__work_state_lock),
                    ("persist", persist._ControllerPersist__lock),
                    ("collision", controller._collisions.lock),
                    ("scanner", scans[1].root_scan_admission_lock),
                ):
                    available[label] = mutex.acquire(blocking=False)
                    if available[label]:
                        mutex.release()
                if not all(available.values()):
                    controller._Controller__lftp.status.return_value = [_status(2, peer_pair, 15)]
                    deadline = time.monotonic() + 0.15
                    while time.monotonic() < deadline and not peer_results:
                        time.sleep(0.01)
                    scoped = controller.get_model_root_updates(peer_pair, [peer_id])
                    print(f"retry {operation} {peer_pair} elapsed_ms={(time.monotonic() - start) * 1000:.1f} "
                          f"locks={available!r} callbacks={peer_results!r} bytes={scoped['records'][0]['transferred_size']}")
                assert all(available.values()), "native Retry Move terminal custody retained shared state"
                work.result(timeout=1)
                versions = []
                for transferred in (15, 35, 60):
                    controller._Controller__lftp.status.return_value = [_status(2, peer_pair, transferred)]
                    controller._lftp_status.next_poll_at = None
                    deadline = time.monotonic() + 1
                    while time.monotonic() < deadline:
                        controller.runtime_turn.run()
                        scoped = controller.get_model_root_updates(peer_pair, [peer_id])
                        if scoped["records"][0]["transferred_size"] == transferred:
                            versions.append(scoped["model_version"])
                            break
                        time.sleep(0.01)
                    else:
                        pytest.fail(f"peer progress {transferred} did not publish while Retry Move held")
                assert [code for code, _ in peer_results] == [200]
                assert versions[0] < versions[1] < versions[2]
                assert not retry_results and not release.is_set() and target_id not in persist.downloaded_file_names
                print(f"retry {case} {peer_pair} queue_ms={(peer_results[0][1] - start) * 1000:.1f} versions={versions}")
                if case == "stop":
                    controller.queue_command(_collision_command(Controller.Command.Action.STOP, target_id, stop_results))
                    controller.runtime_turn.run()
                    assert not retry_results and Path(claim.private).stat().st_ino == original_inode
                elif case == "refresh":
                    assert not controller._collisions.cancel_for_refresh()
                    assert not retry_results and Path(claim.private).stat().st_ino == original_inode
                elif case == "shutdown":
                    controller.exit()
                    assert [code for code, _ in retry_results] == [503]
                elif case == "final-replaced":
                    replacement = destination.with_suffix(".replacement")
                    replacement.write_bytes(b"other final")
                    os.replace(replacement, destination)
                    final_inode = destination.stat().st_ino
                    destination_digest = hashlib.sha256(b"other final").hexdigest()
                elif case == "stage-replaced":
                    source.write_bytes(b"independent staged bytes")
                elif case == "remote-changed":
                    remote_leaf = remote_root / source.relative_to(stage_root)
                    remote_leaf.write_bytes(b"new remote generation")
                    scans[2].run_loop()
                    controller._Controller__updater.update()
                    controller.runtime_turn.run()
                    assert controller._collisions.settlement.cancelled.is_set()
            finally:
                release.set()
                work.result(timeout=5)
            deadline = time.monotonic() + 2
            if case == "shutdown":
                settlement = controller._collisions.settlement
                assert settlement.attempt.result(timeout=2).disposition == "cancelled"
            while not retry_results and time.monotonic() < deadline:
                controller.runtime_turn.run()
                settlement = controller._collisions.settlement
                if settlement is not None and getattr(settlement.scope, "scan_deadline", None) is not None:
                    scans[1].run_loop()
                    controller._Controller__updater.update()
                time.sleep(0.01)
            expected_code = {"equal": 200, "nested-equal": 200, "unequal": 500,
                             "stage-replaced": 500, "shutdown": 503}.get(case, 409)
            assert [code for code, _ in retry_results] == [expected_code], retry_results
            if case == "stage-replaced":
                assert Path(claim.private).stat().st_ino == original_inode and Path(claim.sidecar).is_file()
                assert source.read_bytes() == b"independent staged bytes"
            else:
                assert not Path(claim.private).exists() and not Path(claim.sidecar).exists()
            if case in ("equal", "nested-equal"):
                scans[1].run_loop()
                controller.runtime_turn.run()
                assert not (stage_root / "collision").exists()
                assert target_id in persist.downloaded_file_names
                assert controller._Controller__model.get_file(target_id).state is ModelFile.State.DOWNLOADED
            elif case != "stage-replaced":
                assert source.stat().st_ino == original_inode and source.read_bytes() == contents
                assert target_id not in persist.downloaded_file_names
            if case == "stop":
                assert len(stop_results) == 1
            if case == "refresh":
                assert controller._collisions.cancel_for_refresh()
            assert destination.stat().st_ino == final_inode and hashlib.sha256(destination.read_bytes()).hexdigest() == destination_digest
    finally:
        release.set()
        controller.exit()
        for scan in scans:
            scan.close_queues()
        if len(times) == 2:
            print(f"retry {operation} {peer_pair} held_at={times[0]:.6f} released_at={times[1]:.6f}")


def test_collision_sidecar_is_hidden_only_from_staging_enumeration(tmp_path):
    staging, final = (tmp_path / name for name in ("stage", "final"))
    for path in (staging, final):
        (path / "folder").mkdir(parents=True)
    sidecar = ".seedsync-retire-" + "a" * 48 + ".json"
    lookalike = ".seedsync-retire-user.json"
    directory = ".seedsync-retire-" + "b" * 48 + ".json"
    collision_claim.write_sidecar(str(staging / "folder" / sidecar), "payload.bin", "pair-a")
    (staging / "folder" / lookalike).write_bytes(b"stage payload")
    (staging / "folder" / directory).mkdir()
    (final / "folder" / sidecar).write_bytes(b"final payload")
    local = LocalScanner(str(final), False, staging_path=str(staging), path_pair_id="pair-a")
    active = ActiveScanner(str(staging))
    multipath = MultiPathActiveScanner({"pair-a": str(staging)})
    try:
        active.set_active_files(["folder"])
        multipath.set_active_files([("folder", "pair-a", None)])
        for scanner in (active, multipath):
            folder, = scanner.scan()
            assert {child.name for child in folder.children} == {lookalike, directory}
        folder, = local.scan()
        assert {child.name for child in folder.children} == {lookalike, sidecar, directory}
    finally:
        active.close()
        multipath.close()


@pytest.mark.skipif(os.name != "posix", reason="requires native collision custody")
@pytest.mark.parametrize("peer_pair", ["pair-a", "pair-b"], ids=["same-pair", "cross-pair"])
@pytest.mark.parametrize("sidecar_ready", [False, True], ids=["before-sidecar", "after-sidecar"])
def test_held_collision_admission_keeps_peer_queue_and_progress_live(tmp_path, peer_pair, sidecar_ready):
    controller, scans, roots, source, destination, contents, target_id, peer_id = _collision_controller(tmp_path, peer_pair)
    held, release = Event(), Event()
    claim_times, target_results, peer_results, stop_results, joined_results = [], [], [], [], []
    write_sidecar = collision_claim.write_sidecar

    def held_write(path, basename, pair_id, tracker=None):
        assert basename == source.name and pair_id == "pair-a"
        if sidecar_ready:
            write_sidecar(path, basename, pair_id, tracker)
        claim_times.append(time.monotonic())
        print(f"admission {peer_pair} caller={[frame.function for frame in inspect.stack(context=0)[1:14]]}")
        held.set()
        assert release.wait(5), "sidecar barrier expired"
        claim_times.append(time.monotonic())
        if not sidecar_ready:
            write_sidecar(path, basename, pair_id, tracker)

    def admit():
        due = time.monotonic() + 2
        while not held.is_set() and not target_results and time.monotonic() < due:
            for scan in scans:
                scan.run_loop()
            controller.runtime_turn.run()

    try:
        for scan in scans:
            scan.run_init()
            scan.run_loop()
        controller.runtime_turn.run()
        assert all(controller.scans.reconciled(pair) for pair in roots)
        assert controller._Controller__model_builder.has_unresolved_staging_collision(target_id)
        target_before = controller.get_model_root_updates("pair-a", [target_id])["records"][0]
        with patch.object(collision_claim, "write_sidecar", side_effect=held_write), \
                ThreadPoolExecutor(max_workers=1) as processing:
            controller.queue_command(_collision_command(Controller.Command.Action.QUEUE, target_id, target_results))
            admission = processing.submit(admit)
            try:
                assert held.wait(2), f"target never reached claim custody, receipts={target_results!r}"
                assert not target_results and source.read_bytes() == destination.read_bytes() == contents
                before_peer = time.monotonic()
                controller.queue_command(_collision_command(Controller.Command.Action.QUEUE, peer_id, peer_results))
                try:
                    admission.result(timeout=0.25)
                except TimeoutError:
                    pass
                available = {}
                for label, mutex in (
                    ("work_state", controller._Controller__work_state_lock),
                    ("persist", controller._Controller__persist._ControllerPersist__lock),
                    ("collision", controller._collisions.lock),
                ):
                    available[label] = mutex.acquire(blocking=False)
                    if available[label]:
                        mutex.release()
                if not all(available.values()):
                    controller._Controller__lftp.status.return_value = [_status(2, peer_pair, 15)]
                    deadline = time.monotonic() + 0.15
                    while time.monotonic() < deadline and not peer_results:
                        time.sleep(0.01)
                    scoped = controller.get_model_root_updates(peer_pair, [peer_id])
                    print(f"admission {peer_pair} elapsed_ms={(time.monotonic() - before_peer)*1000:.1f} "
                          f"peer_callbacks={peer_results} peer_bytes={scoped['records'][0]['transferred_size']}")
                print(f"admission {peer_pair} held_at={claim_times[0]:.6f} locks={available}")
                assert all(available.values()), "native sidecar preparation is holding shared controller state"
                admission.result(timeout=1)
                queue_deadline = time.monotonic() + 1
                while not peer_results and time.monotonic() < queue_deadline:
                    controller.runtime_turn.run()
                    time.sleep(0.01)
                assert [code for code, _ in peer_results] == [200], peer_results
                versions = []
                for transferred in (15, 35, 60):
                    controller._Controller__lftp.status.return_value = [_status(2, peer_pair, transferred)]
                    controller._lftp_status.next_poll_at = None
                    due = time.monotonic() + 1
                    while time.monotonic() < due:
                        controller.runtime_turn.run()
                        scoped = controller.get_model_root_updates(peer_pair, [peer_id])
                        if scoped["records"][0]["transferred_size"] == transferred:
                            versions.append(scoped["model_version"])
                            break
                        time.sleep(0.01)
                    else:
                        cached = controller._lftp_status.rows or []
                        pytest.fail(f"peer progress {transferred} did not publish while admission held: "
                                    f"polls={controller._Controller__lftp.status.call_count}, "
                                    f"cached={[status.file_id for status in cached]}, "
                                    f"unknown={controller._Controller__model_builder.unknown_local_path_pair_ids_snapshot()}, "
                                    f"scoped={scoped}")
                assert len(set(versions)) == 3 and versions == sorted(versions)
                assert not release.is_set() and not target_results
                print(f"admission {peer_pair} peer_queue_ms={(peer_results[0][1] - before_peer)*1000:.1f} versions={versions}")
                assert controller._has_active_collision_comparison("collision/completed.bin", "pair-a")
                assert not controller._has_active_collision_comparison("peer", peer_pair)
                controller.queue_command(_collision_command(Controller.Command.Action.QUEUE, target_id, joined_results))
                controller.runtime_turn.run()
                assert not joined_results and len(claim_times) == 1
                if sidecar_ready:
                    sidecars = list(source.parent.glob(".seedsync-retire-*.json"))
                    assert len(sidecars) == 1 and sidecars[0].is_file()
                    scans[1].force_scan("pair-a", caller="collision_admission_test")
                    scans[1].run_loop()
                    controller.runtime_turn.run()
                    target = controller.get_model_root_updates("pair-a", [target_id])["records"][0]
                    page = controller.get_model_page("pair-a", 32, parent_file_id=target_id)
                    assert sidecars[0].name not in repr(page)
                    assert (target["child_count"], target["local_size"]) == (
                        target_before["child_count"], target_before["local_size"],
                    )
                controller.queue_command(_collision_command(Controller.Command.Action.STOP, target_id, stop_results))
                controller.runtime_turn.run()
                assert not stop_results
                assert not release.is_set() and source.exists()
            finally:
                release.set()
                admission.result(timeout=5)
            due = time.monotonic() + 2
            while not stop_results and time.monotonic() < due:
                controller.runtime_turn.run()
                time.sleep(0.01)
            assert [code for code, _ in stop_results] == [200]
            assert [code for code, _ in target_results] == [409]
            assert [code for code, _ in joined_results] == [409]
            assert source.read_bytes() == destination.read_bytes() == contents
            assert not list(source.parent.glob(".seedsync-retire-*"))
    finally:
        release.set()
        controller.exit()
        for scan in scans:
            scan.close_queues()
        if len(claim_times) > 1:
            print(f"admission {peer_pair} released_at={claim_times[1]:.6f}")


@pytest.mark.skipif(os.name != "posix", reason="requires native collision custody")
@pytest.mark.parametrize("request_refresh", [False, True], ids=["compare-and-queue", "refresh-restores-claim"])
def test_queue_collision_claim_settles_before_callback_or_refresh(tmp_path, request_refresh):
    controller, scans, roots, source, destination, contents, target_id, _ = _collision_controller(tmp_path, "pair-b")
    claimed, release = Event(), Event()
    results, receipts, refresh = [], [], []
    begin_comparison = collision_claim.begin_comparison

    def hold_after_rename(*args, **kwargs):
        receipt = begin_comparison(*args, **kwargs)
        receipts.append(receipt)
        claimed.set()
        assert release.wait(5), "claim barrier expired"
        return receipt

    def observe_refresh():
        assert source.stat().st_ino == original_inode and source.read_bytes() == contents
        assert not Path(receipts[0].private).exists() and not Path(receipts[0].sidecar).exists()
        refresh.append(time.monotonic())

    try:
        for scan in scans:
            scan.run_init()
            scan.run_loop()
        controller.runtime_turn.run()
        assert all(controller.scans.reconciled(pair) for pair in roots)
        original_inode = source.stat().st_ino
        destination_inode = destination.stat().st_ino
        with patch.object(collision_claim, "begin_comparison", side_effect=hold_after_rename), \
                patch.object(QueueTrace, "decision") as admission, \
                patch.object(controller.path_refresh, "apply", side_effect=observe_refresh) as apply:
            controller.queue_command(_collision_command(Controller.Command.Action.QUEUE, target_id, results))
            controller.runtime_turn.run()
            assert controller._Controller__deferred_queue_intents[target_id].rescan_requested
            scans[1].run_loop()
            scans[2].run_loop()
            due = time.monotonic() + 2
            while not claimed.is_set() and not results and time.monotonic() < due:
                controller.runtime_turn.run()
                claimed.wait(0.01)
            assert claimed.is_set() and not results and not source.exists(), [call.args[1:] for call in admission.call_args_list]
            receipt, = receipts
            assert Path(receipt.private).stat().st_ino == original_inode
            assert Path(receipt.sidecar).is_file() and destination.stat().st_ino == destination_inode
            if request_refresh:
                controller.path_refresh.refresh()
                controller.runtime_turn.run()
                apply.assert_not_called()
                assert controller._path_pair_refresh.requested
                assert not results and not source.exists()
            release.set()
            due = time.monotonic() + 2
            while not results and time.monotonic() < due:
                controller.runtime_turn.run()
                intent = controller._Controller__deferred_queue_intents.get(target_id)
                if not request_refresh and intent is not None and intent.rescan_requested:
                    scans[1].run_loop()
                    scans[2].run_loop()
                time.sleep(0.01)
            if request_refresh:
                apply.assert_called_once()
                assert len(refresh) == 1 and not controller._path_pair_refresh.requested
                assert [code for code, _ in results] == [409]
            else:
                apply.assert_not_called()
                assert [code for code, _ in results] == [200], [call.args[1:] for call in admission.call_args_list]
                assert not source.exists() and not Path(receipt.private).exists() and not Path(receipt.sidecar).exists()
            assert destination.stat().st_ino == destination_inode and destination.read_bytes() == contents
    finally:
        release.set()
        controller.exit()
        for scan in scans:
            scan.close_queues()


@pytest.mark.skipif(os.name != "posix", reason="requires native descriptor-anchored collision restore")
@pytest.mark.parametrize("held_phase", [
    "comparison", "restore_after_comparison", "superseded_while_restoring", "restore_retries_after_conflict",
])
@pytest.mark.parametrize("peer_pair", ["pair-a", "pair-b"], ids=["same-pair", "cross-pair"])
def test_stop_collision_custody_keeps_disjoint_queue_and_progress_live(tmp_path, held_phase, peer_pair):
    controller, scans, roots, source, destination, contents, target_id, peer_id = _collision_controller(tmp_path, peer_pair)
    entered, release = Event(), Event()
    pair_id = "pair-a"
    comparison = collision_claim.compare_leaf
    restore = collision_claim.restore_source
    queue_failures, stop_results, peer_results, blocked_queue = [], [], [], []
    restore_attempts = []
    restore_refused = Event()

    def held_compare(*args):
        if held_phase == "comparison":
            entered.set()
            assert release.wait(8), "compare barrier expired"
        return comparison(*args)

    def held_restore(claim, original, *args, **kwargs):
        if held_phase != "comparison" and original == str(source):
            restore_attempts.append(claim)
            entered.set()
            assert release.wait(8), "restore barrier expired"
        try:
            return restore(claim, original, *args, **kwargs)
        except OSError:
            restore_refused.set()
            raise

    try:
        for scan in scans:
            scan.run_init()
            scan.run_loop()
        controller.runtime_turn.run()
        assert all(controller.scans.reconciled(pair) for pair in roots)
        source_id = source.stat()
        destination_id = destination.stat()
        with patch.object(collision_claim, "compare_leaf", side_effect=held_compare), \
                patch.object(collision_claim, "restore_source", held_restore):
            assert controller._collisions.compare_leaf(
                str(source), str(destination), pair_id, _MoveMutationTracker(target_id),
            ) == "pending"
            claim = controller._collisions.claim
            assert isinstance(claim, collision_claim.CollisionClaim) and claim.file_id == target_id
            assert not source.exists()
            if held_phase != "comparison":
                # The single worker has returned from both original compare
                # callbacks, before cancellation is requested.
                controller._collisions._executor.submit(lambda: None).result(timeout=2)
                assert controller._collisions.comparison.done()
                assert not entered.is_set()
            queue = _collision_command(Controller.Command.Action.QUEUE, target_id, queue_failures)
            controller._Controller__deferred_queue_intents.retain(DeferredQueueIntent(queue, target_id, pair_id))
            controller.queue_command(_collision_command(Controller.Command.Action.STOP, target_id, stop_results))
            with ThreadPoolExecutor(max_workers=1) as processing:
                work = processing.submit(controller.runtime_turn.run)
                try:
                    assert entered.wait(2)
                    work.result(timeout=1)
                    assert not stop_results and target_id in controller._Controller__persist.stopped_file_names
                    assert Path(claim.private).read_bytes() == contents
                    collision_lock = controller._collisions.lock
                    collision_available = collision_lock.acquire(blocking=False)
                    if collision_available:
                        collision_lock.release()
                    print(f"{held_phase} {peer_pair} collision_state_lock_available={collision_available}")
                    assert collision_available, "held restoration retained the shared collision lock"
                    for lock in (controller._Controller__work_state_lock, controller._Controller__model_lock,
                                 controller._Controller__command_flow_lock, controller._Controller__persist._ControllerPersist__lock):
                        assert lock.acquire(blocking=False), "a held Stop restore retained a shared lock"
                        lock.release()
                    controller.queue_command(_collision_command(Controller.Command.Action.QUEUE, target_id, blocked_queue))
                    peer_queue_started = time.monotonic()
                    controller.queue_command(_collision_command(Controller.Command.Action.QUEUE, peer_id, peer_results))
                    versions = []
                    progress_times = []
                    for transferred in (15, 35, 60):
                        produced = time.monotonic()
                        controller._Controller__lftp.status.return_value = [_status(2, peer_pair, transferred)]
                        due = produced + 1
                        while time.monotonic() < due:
                            controller.runtime_turn.run()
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
                        controller.transfer_lifecycle.advance(target_id)
                    if held_phase == "restore_retries_after_conflict":
                        source.write_bytes(b"independent staged bytes")
                finally:
                    release.set()
            if held_phase == "restore_retries_after_conflict":
                assert restore_refused.wait(2)
                assert controller._collisions.claim is claim
                assert Path(claim.private).read_bytes() == contents and Path(claim.sidecar).is_file()
                assert source.read_bytes() == b"independent staged bytes" and not stop_results
                source.unlink()
            due = time.monotonic() + 2
            while not stop_results and time.monotonic() < due:
                controller.runtime_turn.run()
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
            if held_phase == "restore_retries_after_conflict":
                assert restore_attempts == [claim.private, claim.private]
    finally:
        release.set()
        controller.exit()
        for scan in scans:
            scan.close_queues()


@pytest.mark.skipif(os.name != "posix", reason="requires native descriptor-anchored collision restore")
@pytest.mark.parametrize("peer_pair", ["pair-a", "pair-b"], ids=["same-pair", "cross-pair"])
def test_refresh_waits_for_admitted_collision_on_worker_without_holding_peer_queue(tmp_path, peer_pair):
    controller, scans, roots, source, destination, contents, target_id, peer_id = _collision_controller(tmp_path, peer_pair)
    compare_entered, release_comparison, restore_entered, release_restore = (Event() for _ in range(4))
    apply_entered, refresh, queue_results, restores = Event(), [], [], []
    cancelled_queue, stop_results = [], []
    comparison = collision_claim.compare_leaf
    restore = collision_claim.restore_source

    def held_compare(*args):
        compare_entered.set()
        assert release_comparison.wait(8), "comparison barrier expired"
        return comparison(*args)

    def held_restore(claimed, original, *args, **kwargs):
        assert original == str(source)
        restores.append(time.monotonic())
        restore_entered.set()
        assert release_restore.wait(8), "restore barrier expired"
        return restore(claimed, original, *args, **kwargs)

    def apply_after_restore():
        apply_entered.set()
        assert controller._collisions.cancel_for_refresh()
        assert os.path.samestat(original_id, source.stat()) and source.read_bytes() == contents
        refresh.append(time.monotonic())

    try:
        for scan in scans:
            scan.run_init()
            scan.run_loop()
        controller.runtime_turn.run()
        assert all(controller.scans.reconciled(pair) for pair in roots)
        original_id, final_id = source.stat(), destination.stat()
        with patch.object(collision_claim, "compare_leaf", side_effect=held_compare), \
                patch.object(collision_claim, "restore_source", side_effect=held_restore), \
                patch.object(controller.path_refresh, "apply", side_effect=apply_after_restore), \
                ThreadPoolExecutor(max_workers=1) as processing:
            try:
                assert controller._collisions.compare_leaf(
                    str(source), str(destination), "pair-a", _MoveMutationTracker(target_id),
                ) == "pending"
                assert compare_entered.wait(2)
                claim = controller._collisions.claim
                assert not source.exists() and os.path.samestat(original_id, os.stat(claim.private))
                controller.path_refresh.refresh()
                first_turn = processing.submit(controller.runtime_turn.run)
                try:
                    first_turn.result(timeout=0.25)
                except TimeoutError:
                    start = time.monotonic()
                    controller.queue_command(_collision_command(Controller.Command.Action.QUEUE, peer_id, queue_results))
                    sleep_deadline = time.monotonic() + 0.15
                    while time.monotonic() < sleep_deadline and not queue_results:
                        time.sleep(0.01)
                    scoped = controller.get_model_root_updates(peer_pair, [peer_id])
                    print(f"refresh {peer_pair} elapsed_ms={(time.monotonic() - start) * 1000:.1f} "
                          f"apply_entered={apply_entered.is_set()} callbacks={queue_results} "
                          f"bytes={scoped['records'][0]['transferred_size']}")
                    pytest.fail("ControllerJob awaited an admitted comparison")
                assert not apply_entered.is_set() and controller._path_pair_refresh.requested
                release_comparison.set()
                assert restore_entered.wait(2)
                assert not release_restore.is_set() and not refresh and not source.exists()
                assert controller._has_active_collision_comparison("collision", "pair-a")
                for lock in (controller._collisions.lock, controller._Controller__work_state_lock,
                             controller._Controller__model_lock, controller._Controller__command_flow_lock,
                             controller._Controller__persist._ControllerPersist__lock):
                    assert lock.acquire(blocking=False), "held refresh restoration retained shared state"
                    lock.release()
                pending = _collision_command(Controller.Command.Action.QUEUE, target_id, cancelled_queue)
                intent = DeferredQueueIntent(
                    pending, target_id, "pair-a",
                )
                controller._Controller__deferred_queue_intents.retain(intent)
                controller.queue_command(_collision_command(Controller.Command.Action.STOP, target_id, stop_results))
                controller.runtime_turn.run()
                assert controller._collisions.settlement.claim is claim
                assert intent.stop_settlement.callbacks is not None
                assert not stop_results and not cancelled_queue
                start = time.monotonic()
                controller.queue_command(_collision_command(Controller.Command.Action.QUEUE, peer_id, queue_results))
                versions = []
                for transferred in (15, 35, 60):
                    controller._Controller__lftp.status.return_value = [_status(2, peer_pair, transferred)]
                    controller._lftp_status.next_poll_at = None
                    deadline = time.monotonic() + 1
                    while time.monotonic() < deadline:
                        controller.runtime_turn.run()
                        scoped = controller.get_model_root_updates(peer_pair, [peer_id])
                        if scoped["records"][0]["transferred_size"] == transferred:
                            versions.append(scoped["model_version"])
                            break
                        time.sleep(0.01)
                    else:
                        pytest.fail(f"peer progress {transferred} did not publish while refresh held")
                assert [code for code, _ in queue_results] == [200]
                assert not refresh and not release_restore.is_set() and versions[0] < versions[1] < versions[2]
                assert not stop_results and not cancelled_queue
                print(f"refresh {peer_pair} queue_ms={(queue_results[0][1] - start) * 1000:.1f} versions={versions}")
            finally:
                release_comparison.set()
                release_restore.set()
            deadline = time.monotonic() + 2
            while not refresh and time.monotonic() < deadline:
                controller.runtime_turn.run()
                time.sleep(0.01)
            assert queue_results[0][1] < refresh[0] and len(refresh) == len(restores) == 1
            assert not controller._path_pair_refresh.requested
            assert [code for code, _ in stop_results] == [409]
            assert [code for code, _ in cancelled_queue] == [409]
            assert not Path(claim.private).exists() and not Path(claim.sidecar).exists()
            assert os.path.samestat(final_id, destination.stat()) and destination.read_bytes() == contents
    finally:
        release_comparison.set()
        release_restore.set()
        controller.exit()
        for scan in scans:
            scan.close_queues()


@pytest.mark.skipif(os.name != "posix", reason="requires native descriptor-anchored collision restore")
def test_cancellation_joins_already_admitted_terminal_restore(tmp_path):
    controller, scans, _, source, destination, contents, target_id, _ = _collision_controller(tmp_path, "pair-a")
    destination.write_bytes(b"nonmatching Final bytes")
    entered, release = Event(), Event()
    native_restore = collision_claim.restore_source
    restore_attempts = []

    def held_restore(claimed, *args, **kwargs):
        restore_attempts.append(claimed)
        entered.set()
        assert release.wait(5), "native settlement barrier expired"
        return native_restore(claimed, *args, **kwargs)

    try:
        original_inode = source.stat().st_ino
        assert controller._collisions.compare_leaf(
            str(source), str(destination), "pair-a", _MoveMutationTracker(target_id),
        ) == "pending"
        claim = controller._collisions.claim
        assert controller._collisions.comparison.result(timeout=2)[0] == "mismatch"
        with patch.object(collision_claim, "restore_source", side_effect=held_restore), \
                ThreadPoolExecutor(max_workers=1) as processing:
            work = processing.submit(controller._collisions.settle_for_tree,
                                     str(source.parent), str(destination.parent))
            try:
                assert entered.wait(2)
                lock = controller._collisions.lock
                assert lock.acquire(blocking=False), "normal collision settlement retained shared state"
                lock.release()
                receipt = controller._collisions.request_restore(claim)
                assert not receipt.done() and not source.exists()
                assert controller._collisions.settlement.attempt is None
            finally:
                release.set()
            assert work.result(timeout=2) == "terminal"
            receipt.result(timeout=2)
        assert restore_attempts == [claim.private]
        assert source.stat().st_ino == original_inode and source.read_bytes() == contents
        assert destination.read_bytes() == b"nonmatching Final bytes"
        assert controller._collisions.claim is None
        assert not Path(claim.private).exists() and not Path(claim.sidecar).exists()
    finally:
        release.set()
        controller.exit()
        for scan in scans:
            scan.close_queues()


@pytest.mark.skipif(os.name != "posix", reason="requires native collision custody")
@pytest.mark.parametrize("peer_pair", ["pair-a", "pair-b"], ids=["same-pair", "cross-pair"])
@pytest.mark.parametrize("scenario", [
    "equal", "mismatch", "final-changed", "final-changed-after-retire", "stage-occupied", "stop", "refresh", "shutdown",
    "retire-sync-failure",
])
def test_held_queue_collision_settlement_keeps_peer_progress_live(tmp_path, peer_pair, scenario):
    controller, scans, roots, source, destination, contents, target_id, peer_id = _collision_controller(tmp_path, peer_pair)
    equal = scenario != "mismatch"
    final_contents = contents if equal else b"x" * len(contents)
    if not equal:
        destination.write_bytes(final_contents)
        os.utime(destination, ns=(1_700_000_000_000_000_000,) * 2)
    original_inode, final_inode = source.stat().st_ino, destination.stat().st_ino
    held, release = Event(), Event()
    target_results, peer_results, times, stop_results, refreshed = [], [], [], [], []
    operation = "_retire_equal" if equal else "restore_source"
    native = getattr(collision_claim, operation)
    retired_before_hold = scenario == "final-changed-after-retire"
    native_sync = placement_publication.sync_directory_if_supported
    failed_sync = Event()

    def held_operation(*args, **kwargs):
        assert "settle_comparison" in [frame.function for frame in inspect.stack(context=0)]
        if retired_before_hold:
            assert native(*args, **kwargs)
        times.append(time.monotonic())
        held.set()
        assert release.wait(5), "native settlement barrier expired"
        times.append(time.monotonic())
        return True if retired_before_hold else native(*args, **kwargs)

    def reach_settlement():
        due = time.monotonic() + 2
        while not held.is_set() and not target_results and time.monotonic() < due:
            controller.runtime_turn.run()
            held.wait(0.01)

    def apply_refresh():
        assert source.stat().st_ino == original_inode and source.read_bytes() == contents
        refreshed.append(time.monotonic())

    def sync_after_retirement(path):
        if scenario == "retire-sync-failure" and path == str(source.parent) and release.is_set() and \
                not failed_sync.is_set() and "_retire_equal" in [frame.function for frame in inspect.stack(context=0)]:
            failed_sync.set()
            raise OSError(errno.EIO, "fixture parent sync failed")
        return native_sync(path)

    try:
        for scan in scans:
            scan.run_init()
            scan.run_loop()
        controller.runtime_turn.run()
        assert all(controller.scans.reconciled(pair) for pair in roots)
        with patch.object(collision_claim, operation, side_effect=held_operation), \
                patch.object(placement_publication, "sync_directory_if_supported", side_effect=sync_after_retirement), \
                patch.object(controller.path_refresh, "apply", side_effect=apply_refresh), \
                ThreadPoolExecutor(max_workers=1) as processing:
            controller.queue_command(_collision_command(Controller.Command.Action.QUEUE, target_id, target_results))
            controller.runtime_turn.run()
            assert controller._Controller__deferred_queue_intents[target_id].rescan_requested
            scans[1].run_loop()
            scans[2].run_loop()
            work = processing.submit(reach_settlement)
            try:
                assert held.wait(2), f"target never reached terminal custody: {target_results!r}"
                claim = controller._collisions.claim
                if retired_before_hold:
                    assert not Path(claim.private).exists() and not Path(claim.sidecar).exists()
                    assert controller._Controller__move_from_staging("collision/completed.bin", "pair-a") \
                        is Controller.MoveFromStagingResult.DEFERRED
                else:
                    assert Path(claim.private).stat().st_ino == original_inode and Path(claim.sidecar).is_file()
                assert not source.exists() and not target_results
                assert controller._Controller__progressive_local_scan_state.has_root_move_invalidation("pair-a", "collision")
                start = time.monotonic()
                controller.queue_command(_collision_command(Controller.Command.Action.QUEUE, peer_id, peer_results))
                try:
                    work.result(timeout=0.25)
                except TimeoutError:
                    pass
                available = {}
                for label, mutex in (
                    ("work_state", controller._Controller__work_state_lock),
                    ("persist", controller._Controller__persist._ControllerPersist__lock),
                    ("collision", controller._collisions.lock),
                    ("scanner", scans[1].root_scan_admission_lock),
                ):
                    available[label] = mutex.acquire(blocking=False)
                    if available[label]:
                        mutex.release()
                if not all(available.values()):
                    controller._Controller__lftp.status.return_value = [_status(2, peer_pair, 15)]
                    deadline = time.monotonic() + 0.15
                    while time.monotonic() < deadline and not peer_results:
                        time.sleep(0.01)
                    scoped = controller.get_model_root_updates(peer_pair, [peer_id])
                    print(f"settlement {operation} {peer_pair} elapsed_ms={(time.monotonic() - start) * 1000:.1f} "
                          f"locks={available!r} callbacks={peer_results!r} bytes={scoped['records'][0]['transferred_size']}")
                assert all(available.values()), "native terminal operation retained shared controller state"
                work.result(timeout=1)
                versions = []
                for transferred in (15, 35, 60):
                    controller._Controller__lftp.status.return_value = [_status(2, peer_pair, transferred)]
                    controller._lftp_status.next_poll_at = None
                    due = time.monotonic() + 1
                    while time.monotonic() < due:
                        controller.runtime_turn.run()
                        scoped = controller.get_model_root_updates(peer_pair, [peer_id])
                        if scoped["records"][0]["transferred_size"] == transferred:
                            versions.append(scoped["model_version"])
                            break
                        time.sleep(0.01)
                    else:
                        pytest.fail(f"peer progress {transferred} did not publish while settlement held")
                assert [code for code, _ in peer_results] == [200]
                assert len(set(versions)) == 3 and versions == sorted(versions)
                assert not release.is_set() and not target_results and not source.exists()
                print(f"settlement {operation} {peer_pair} peer_queue_ms={(peer_results[0][1] - start) * 1000:.1f} "
                      f"versions={versions} locks={available!r}")
                settlement = controller._collisions.settlement
                fences = controller._Controller__progressive_local_scan_state._ProgressiveScanAccumulator__move_invalidations_by_root
                scans[1].force_scan("pair-a", caller="queue_rescan")
                scans[1].run_loop()
                controller.runtime_turn.run()
                assert fences[("pair-a", "collision")][settlement.scope.invalidation][1] == "pending"
                if scenario in ("final-changed", "final-changed-after-retire"):
                    saved_final = destination.with_name("retained-original.bin")
                    destination.rename(saved_final)
                    replacement = destination.with_name("independent-final.bin")
                    final_contents = b"independent Final bytes"
                    replacement.write_bytes(final_contents)
                    final_inode = replacement.stat().st_ino
                    replacement.replace(destination)
                if scenario == "stage-occupied":
                    source.write_bytes(b"independent Stage bytes")
                if scenario == "stop":
                    controller.queue_command(_collision_command(Controller.Command.Action.STOP, target_id, stop_results))
                    controller.runtime_turn.run()
                    assert not stop_results and not target_results and not source.exists()
                    assert controller._collisions.settlement is settlement
                    assert controller._Controller__deferred_queue_intents[target_id].stop_settlement.callbacks is not None
                if scenario == "refresh":
                    controller.path_refresh.refresh()
                    controller.runtime_turn.run()
                    assert not refreshed and not target_results and not source.exists()
                if scenario == "shutdown":
                    controller.exit()
                    assert not source.exists() and not settlement.attempt.done()
            finally:
                release.set()
                work.result(timeout=5)
            if scenario == "shutdown":
                assert settlement.attempt.result(timeout=2).disposition == "cancelled"
                assert source.stat().st_ino == original_inode and source.read_bytes() == contents
                assert destination.stat().st_ino == final_inode and destination.read_bytes() == final_contents
                assert not Path(claim.private).exists() and not Path(claim.sidecar).exists()
                return
            due = time.monotonic() + 2
            while time.monotonic() < due:
                controller.runtime_turn.run()
                intent = controller._Controller__deferred_queue_intents.get(target_id)
                if intent is not None and intent.rescan_requested:
                    scans[1].run_loop()
                    scans[2].run_loop()
                if target_results and (scenario != "stop" or stop_results) and (scenario != "refresh" or refreshed):
                    break
                time.sleep(0.01)
            assert [code for code, _ in target_results] == [200 if scenario == "equal" else 409]
            if scenario == "stage-occupied":
                assert source.read_bytes() == b"independent Stage bytes"
                assert Path(claim.private).stat().st_ino == original_inode and Path(claim.sidecar).is_file()
                assert not settlement.settled.done()
                source.unlink()
                due = time.monotonic() + 2
                while not settlement.settled.done() and time.monotonic() < due:
                    controller.runtime_turn.run()
                    time.sleep(0.01)
                assert settlement.settled.done()
                assert [code for code, _ in target_results] == [409]
            if scenario == "retire-sync-failure":
                assert failed_sync.is_set() and settlement.scope.retirement_pending
                assert not source.exists() and not Path(claim.private).exists()
                assert Path(claim.sidecar).is_file() and not settlement.settled.done()
                assert destination.stat().st_ino == final_inode and destination.read_bytes() == final_contents
                due = time.monotonic() + 2
                while not settlement.settled.done() and time.monotonic() < due:
                    controller.runtime_turn.run()
                    time.sleep(0.01)
                assert settlement.settled.done() and [code for code, _ in target_results] == [409]
            if scenario == "stop":
                assert [code for code, _ in stop_results] == [200]
            if scenario == "refresh":
                assert len(refreshed) == 1 and not controller._path_pair_refresh.requested
            assert not Path(claim.private).exists() and not Path(claim.sidecar).exists()
            if scenario in ("equal", "retire-sync-failure") or retired_before_hold:
                assert not source.exists()
            else:
                assert source.stat().st_ino == original_inode and source.read_bytes() == contents
            assert destination.stat().st_ino == final_inode and destination.read_bytes() == final_contents
            if scenario in ("final-changed", "final-changed-after-retire"):
                assert saved_final.read_bytes() == contents
    finally:
        release.set()
        controller.exit()
        for scan in scans:
            scan.close_queues()
        if len(times) == 2:
            print(f"settlement {operation} {peer_pair} held_at={times[0]:.6f} released_at={times[1]:.6f}")
