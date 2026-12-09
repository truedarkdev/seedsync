"""Exercise startup Stage enumeration through the real scanner and Queue routes."""

from concurrent.futures import ThreadPoolExecutor
import errno
import os
from threading import Event
import time
from unittest.mock import patch
from urllib.parse import urlencode

import pytest
from webtest import TestApp as WebTestApp

from controller.startup_resume import start_startup_stage_listing
from model import ModelFile
from tests.integration.test_web.test_handler import test_controller as web_fixtures
from tests.integration.test_web.test_handler.test_retry_move_finalized_root import _settle_request
from tests.unittests.test_controller.test_private_copy_controller_isolation import _collision_controller, _status
from web import WebAppBuilder
from web.handler.controller import ControllerHandler


@pytest.mark.parametrize("control", ["resume", "newer_scan", "read_failure", "user_queue"])
def test_held_startup_stage_read_keeps_peer_queue_and_progress_live(tmp_path, control):
    pair, peer = "pair-a", "pair-b"
    controller, scanners, roots, _, _, _, _, peer_id = _collision_controller(tmp_path, peer)
    stage, remote, final = roots[pair]
    _, peer_remote, _ = roots[peer]
    (remote / "recover.bin").write_bytes(b"complete contents")
    checkpoint = stage / "recover.bin.lftp"
    checkpoint.write_bytes(b"complete")
    original = checkpoint.stat()
    (peer_remote / "next").mkdir()
    (peer_remote / "next" / "payload.bin").write_bytes(b"another download")
    recovery_id = ModelFile.build_file_id("recover.bin", pair)
    peer_next = ModelFile.build_file_id("next", peer)
    backend = controller._Controller__lftp
    recovered = controller._Controller__startup_recovered_path_pair_ids
    controller._Controller__startup_recovery_done = False
    fixture = web_fixtures.TestControllerHandler()
    fixture.setUp()
    web = WebAppBuilder(fixture.context, controller, fixture.auto_queue_persist, fixture.auth_store)
    web.controller_handler = ControllerHandler(controller, local_path=str(tmp_path))
    wsgi = web.build()
    auth = "Bearer " + fixture.integration_admin_secret
    reading, release = Event(), Event()
    rereading, release_reread = Event(), Event()
    listdir = os.listdir
    selected_reads = 0

    def list_stage(path):
        nonlocal selected_reads
        if path == str(stage):
            selected_reads += 1
            if selected_reads == 1:
                reading.set()
                assert release.wait(5)
                if control == "read_failure":
                    raise OSError(errno.EIO, "fixture Stage listing failed")
            elif control == "newer_scan":
                rereading.set()
                assert release_reread.wait(5)
        return listdir(path)

    def selected_scan(scope, *sources):
        for scanner in sources:
            scanner.force_scan(scope)
            scanner.run_loop()

    def drive_until(predicate):
        deadline = time.monotonic() + 2
        while not predicate() and time.monotonic() < deadline:
            controller.process()
            time.sleep(0.005)
        assert predicate()

    def post(name, file_id):
        app = WebTestApp(wsgi, extra_environ={"HTTP_AUTHORIZATION": auth})
        return app.post(f"/server/command/queue/{name}?{urlencode({'file_id': file_id})}", expect_errors=True)

    def show_peer_bytes(transferred):
        backend.status.return_value = [_status(2, peer, transferred)]
        controller._Controller__next_lftp_status_poll_at = None
        drive_until(lambda: controller.get_model_root_updates(peer, [peer_id])["records"][0]["transferred_size"] == transferred)

    def a_queue_count():
        return sum(call.args[:1] == ("recover.bin",) for call in backend.queue.call_args_list)

    try:
        for scanner in scanners:
            scanner.run_init()
        selected_scan(peer, *scanners[1:])
        drive_until(lambda: peer in recovered)
        assert not controller.is_path_pair_reconciled(pair)
        with ThreadPoolExecutor(max_workers=1) as processing, ThreadPoolExecutor(max_workers=1) as http:
            assert _settle_request(http.submit(post, "peer", peer_id), controller.process).status_code == 200
            show_peer_bytes(15)
            selected_scan(pair, *scanners[1:])
            with patch.object(os, "listdir", side_effect=list_stage):
                try:
                    tick = processing.submit(controller.process)
                    assert reading.wait(2)
                    tick.result(timeout=0.5)
                    assert _settle_request(http.submit(post, "next", peer_next), controller.process).status_code == 200
                    show_peer_bytes(60)
                    assert pair not in recovered and a_queue_count() == 0
                    assert os.path.samestat(original, checkpoint.stat())
                    if control == "newer_scan":
                        selected_scan(pair, scanners[2])
                        controller.process()
                        release.set()
                        drive_until(rereading.is_set)
                        assert pair not in recovered and a_queue_count() == 0
                    elif control == "read_failure":
                        release.set()
                        drive_until(lambda: any("Failed to inspect staging path" in str(call.args[0])
                                                for call in controller.logger.warning.call_args_list))
                        assert pair not in recovered and a_queue_count() == 0
                        selected_scan(pair, scanners[1])
                    elif control == "user_queue":
                        assert _settle_request(http.submit(post, "recover.bin", recovery_id),
                                               controller.process).status_code == 200
                        assert a_queue_count() == 1
                finally:
                    release.set()
                    release_reread.set()
                drive_until(lambda: pair in recovered)
                assert a_queue_count() == 1
                assert (recovery_id in controller._Controller__startup_recovery_owners) is (control != "user_queue")
                assert selected_reads == (2 if control in ("newer_scan", "read_failure") else 1)
                assert os.path.samestat(original, checkpoint.stat()) and not (final / "recover.bin").exists()
    finally:
        controller.exit()
        for scanner in scanners:
            scanner.close_queues()
        fixture.doCleanups()
        fixture.tearDown()


def test_startup_stage_inventory_rejects_replaced_directory(tmp_path):
    stage, previous = (tmp_path / name for name in ("stage", "previous"))
    stage.mkdir()
    (stage / "part.lftp").write_bytes(b"first checkpoint")
    ready = Event()
    listing = start_startup_stage_listing(str(stage), ready.set).result(timeout=2)
    assert ready.wait(2)
    assert listing.current_entries(str(stage)) == ["part.lftp"]

    stage.rename(previous)
    stage.mkdir()
    (stage / "part.lftp").write_bytes(b"unrelated checkpoint")
    with pytest.raises(OSError) as replaced:
        listing.current_entries(str(stage))
    assert replaced.value.errno == errno.EAGAIN
    assert (previous / "part.lftp").read_bytes() == b"first checkpoint"
    assert (stage / "part.lftp").read_bytes() == b"unrelated checkpoint"
