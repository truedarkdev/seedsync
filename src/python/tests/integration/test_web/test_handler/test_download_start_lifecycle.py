"""Exercise download-start confirmation through the authenticated Queue flow."""

from concurrent.futures import ThreadPoolExecutor
import inspect
from threading import Event, get_ident
import time
import tracemalloc
from urllib.parse import urlencode

import pytest
from webtest import TestApp as WebTestApp

from common import Config
from controller.controller_persist import ControllerPersist
from controller.download_start_lifecycle import DownloadStartMetadataListener
from controller.notifier import NotificationService
from lftp import LftpJobStatus
from model import ModelFile
from tests.integration.test_web.test_handler import test_controller as web_fixtures
from tests.integration.test_web.test_handler.test_retry_move_finalized_root import _settle_request
from tests.unittests.test_controller.test_private_copy_controller_isolation import _collision_controller, _status
from web import WebAppBuilder
from web.handler.controller import ControllerHandler


@pytest.mark.parametrize("listener_kind", ["none", "disabled-notifier", "enabled-notifier", "listener"])
def test_fresh_download_start_copy_and_lifecycle_lock(tmp_path, monkeypatch, listener_kind):
    pair, peer_pair = "pair-a", "pair-b"
    controller, scanners, roots, _, _, _, _, peer_id = _collision_controller(tmp_path, peer_pair)
    persist = controller._Controller__persist
    name = "start"
    file_id = ModelFile.build_file_id(name, pair)
    stage_root, remote_root, _ = roots[pair]
    for group in range(16):
        directory = remote_root / name / f"group-{group}"
        directory.mkdir(parents=True)
        for index in range(64):
            (directory / f"file-{index}.bin").write_bytes(b"abc")
    model = controller._Controller__model
    confirmation_copy = ModelFile.detached_snapshot
    confirm_starts = controller.download_starts.confirm_running
    entered, release = Event(), Event()
    copies, events, late_events, confirmation_samples = [], [], [], []
    notifier = None
    settings = Config()
    if listener_kind != "none":
        settings.notifications.enabled = listener_kind == "enabled-notifier"
        settings.notifications.download_start = True
        notifier = NotificationService(settings)
        controller.download_starts.add_listener(DownloadStartMetadataListener(notifier.download_started))
    if listener_kind == "listener":
        controller.download_starts.add_listener(events.append)

    def observe_copy(file):
        if file.file_id != file_id or not any(frame.function == "confirm_running"
                                               for frame in inspect.stack(context=0)):
            return confirmation_copy(file)
        locks = (controller._Controller__work_state_lock, controller._Controller__model_lock,
                 controller._Controller__command_flow_lock, persist._ControllerPersist__lock)
        owners = tuple(lock._hold is not None and lock._hold.thread_id == get_ident() for lock in locks)
        started = time.monotonic_ns()
        cpu = time.thread_time_ns()
        snapshot = confirmation_copy(file)
        wall_ms, cpu_ms = (time.monotonic_ns() - started) / 1e6, (time.thread_time_ns() - cpu) / 1e6
        assert snapshot is not file and snapshot.get_children()[0] is not file.get_children()[0]
        tracemalloc.start()
        confirmation_copy(file)
        _, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        copies.append(owners)
        print(f"{listener_kind}: copy_work_model_flow_persist={owners} wall_ms={wall_ms:.3f} "
              f"cpu_ms={cpu_ms:.3f} copy_python_peak_bytes={peak}", flush=True)
        if listener_kind == "listener":
            entered.set()
            assert release.wait(5)
        return snapshot

    def observe_confirmation(statuses, *args):
        if file_id in persist.downloaded_timestamps or not any(status.file_id == file_id for status in statuses):
            return confirm_starts(statuses, *args)
        started = time.monotonic_ns()
        cpu = time.thread_time_ns()
        confirm_starts(statuses, *args)
        wall_ms, cpu_ms = (time.monotonic_ns() - started) / 1e6, (time.thread_time_ns() - cpu) / 1e6
        confirmation_samples.append((wall_ms, cpu_ms))
        print(f"{listener_kind}: confirmation_wall_ms={wall_ms:.3f} confirmation_cpu_ms={cpu_ms:.3f} "
              f"graph_copies={len(copies)}", flush=True)

    fixture = web_fixtures.TestControllerHandler()
    fixture.setUp()
    web = WebAppBuilder(fixture.context, controller, fixture.auto_queue_persist, fixture.auth_store)
    web.controller_handler = ControllerHandler(controller, local_path=str(tmp_path))
    app = WebTestApp(web.build(), extra_environ={"HTTP_AUTHORIZATION": "Bearer " + fixture.integration_admin_secret})

    def queue(name, file_id):
        return app.post(f"/server/command/queue/{name}?" + urlencode({"file_id": file_id}), expect_errors=True)

    try:
        for scanner in scanners:
            scanner.run_init()
            scanner.run_loop()
        controller.runtime_turn.run()
        assert all(controller.scans.reconciled(route) for route in roots)
        root = model.get_file(file_id)
        assert root.child_count == 16 and root.remote_size == 16 * 64 * 3
        assert all(group.child_count == 64 for group in root.iter_children())
        with ThreadPoolExecutor(max_workers=3) as threads:
            assert _settle_request(threads.submit(queue, name, file_id), controller.runtime_turn.run).status_code == 200
            assert file_id not in persist.downloaded_timestamps
            status = LftpJobStatus(1, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, name, "")
            status.path_pair_id = pair
            status.total_transfer_state = LftpJobStatus.TransferState(20, root.remote_size, 20, root.remote_size, 1)
            staged = stage_root / name / "group-0" / "file-0.bin"
            staged.parent.mkdir(parents=True, exist_ok=True)
            staged.write_bytes(b"abc")
            controller._Controller__lftp.status.return_value = [status]
            controller._lftp_status.next_poll_at = None
            with monkeypatch.context() as patch:
                patch.setattr(ModelFile, "detached_snapshot", observe_copy)
                patch.setattr(controller.download_starts, "confirm_running", observe_confirmation)
                if listener_kind == "listener":
                    turn = threads.submit(controller.runtime_turn.run)
                    try:
                        assert entered.wait(4)
                        registration = threads.submit(controller.download_starts.add_listener, late_events.append)
                        peer_queue = threads.submit(queue, "peer", peer_id)
                        early_registration = False
                        try:
                            registration.result(timeout=0.25)
                            early_registration = True
                        except TimeoutError:
                            pass
                        assert not peer_queue.done()
                        assert notifier._queue.empty()
                        settings.notifications.enabled = True
                        notifier.reconfigure(settings)
                        print(f"listener: registration_finished_during_copy={early_registration} peer_pending=True", flush=True)
                    finally:
                        release.set()
                    turn.result(timeout=4)
                    registration.result(timeout=2)
                    assert _settle_request(peer_queue, controller.runtime_turn.run).status_code == 200
                    assert early_registration
                else:
                    assert _settle_request(threads.submit(queue, "peer", peer_id), controller.runtime_turn.run).status_code == 200
                timestamp = persist.downloaded_timestamps[file_id]
                controller._lftp_status.next_poll_at = None
                controller.runtime_turn.run()
                assert persist.downloaded_timestamps[file_id] == timestamp
            path = str(tmp_path / "controller.persist")
            persist.to_file(path)
            assert ControllerPersist.from_file(path).downloaded_timestamps[file_id] == timestamp
            assert len(confirmation_samples) == 1
            if listener_kind == "listener":
                assert copies == [(False, False, False, False)]
                event, = events
                assert not late_events
                assert event is not root and event.get_children()[0] is not root.get_children()[0]
                assert event.file_id == file_id and event.remote_size == root.remote_size
            else:
                assert not copies
            if listener_kind in ("enabled-notifier", "listener"):
                notice = notifier._queue.get_nowait()
                assert notice.event_type == "download_start"
                assert notice.file_name == name and notice.path_pair_id == pair
                assert notice.path_pair_name == pair
            if notifier is not None:
                assert notifier._queue.empty()
            peer_stage = roots[peer_pair][0] / "peer" / "payload.bin"
            peer_stage.parent.mkdir(exist_ok=True)
            peer_stage.write_bytes(b"x" * 20)
            controller._Controller__lftp.status.return_value = [status, _status(2, peer_pair, 20)]
            controller._lftp_status.next_poll_at = None
            controller.runtime_turn.run()
            scope = app.get(f"/server/model/v1/pairs/{peer_pair}/roots").json
            peer, = (row for row in scope["records"] if row["file_id"] == peer_id)
            assert peer["transferred_size"] == 20 == peer_stage.stat().st_size
    finally:
        fixture.doCleanups()
        fixture.tearDown()
        controller.exit()
        for scanner in scanners:
            scanner.close_queues()
