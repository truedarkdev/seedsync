"""Exercise owned Retry Move admission through authenticated HTTP under a held native read."""
from concurrent.futures import ThreadPoolExecutor, TimeoutError
from datetime import datetime, timedelta
import hashlib
import inspect
import os
from pathlib import Path
from threading import Event
import time
from urllib.parse import quote, urlencode
from unittest.mock import patch

import pytest
from webtest import TestApp as WebTestApp

from controller import Controller, collision_claim
from model import ModelFile
from tests.integration.test_web.test_handler import test_controller as web_fixtures
from tests.integration.test_web.test_handler.test_retry_move_finalized_root import _settle_request
from tests.unittests.test_controller.test_private_copy_controller_isolation import _collision_controller, _status
from web import WebAppBuilder
from web.handler.controller import ControllerHandler


@pytest.mark.skipif(os.name != "posix", reason="requires native collision custody")
@pytest.mark.parametrize(("peer_pair", "case"), (
    ("pair-a", "complete"), ("pair-b", "complete"), ("pair-a", "stop"),
    ("pair-a", "refresh"), ("pair-a", "shutdown"), ("pair-a", "final-replaced"),
    ("pair-a", "invalid-sidecar"), ("pair-a", "remaining-leaf-changed"),
))
def test_held_retry_collision_sidecar_read_keeps_peer_http_queue_and_progress_live(tmp_path, peer_pair, case):
    controller, scans, roots, source, destination, contents, target, peer = _collision_controller(tmp_path, peer_pair)
    stage, remote, final = roots["pair-a"]
    additional = remote / "collision" / "remaining.bin"
    additional_final = final / "collision" / additional.name
    additional_final.write_bytes(additional.read_bytes())
    os.utime(additional_final, ns=(additional.stat().st_atime_ns, additional.stat().st_mtime_ns))
    additional_stage = stage / "collision" / additional.name
    if case == "remaining-leaf-changed":
        additional_stage.write_bytes(additional.read_bytes())
        os.utime(additional_stage, ns=(additional.stat().st_atime_ns, additional.stat().st_mtime_ns))
    original_ino, final_ino = source.stat().st_ino, destination.stat().st_ino
    digest = hashlib.sha256(destination.read_bytes()).hexdigest()
    persist = controller._Controller__persist
    builder = controller._Controller__model_builder
    persist.move_failure_counts[target] = Controller._Controller__MAX_MOVE_FAILURES
    builder.set_move_failed_files({target})
    status_deadline = datetime.now() + timedelta(seconds=30)
    controller._Controller__lftp_status_cache_expires_at = status_deadline
    controller._Controller__next_lftp_status_poll_at = status_deadline
    controller._Controller__last_lftp_statuses = []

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
    times = []
    real_queue = controller.queue_command

    def detect_queue(command):
        real_queue(command)
        if command.filename == peer and command.action == Controller.Command.Action.QUEUE:
            queue_ingress.set()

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

        with patch.object(controller, "queue_command", side_effect=detect_queue), \
                ThreadPoolExecutor(max_workers=2) as requests, ThreadPoolExecutor(max_workers=1) as processing:
            start = _settle_request(requests.submit(post, "retry_move", "collision", target), controller_turn)
            assert (start.status_code, start.text) == (409, "Move retry is temporarily unavailable")
            claim = controller._Controller__collision_compare_claim
            assert isinstance(claim, collision_claim.CollisionClaim) and claim.file_id == target
            assert Path(claim.private).stat().st_ino == original_ino and Path(claim.sidecar).is_file()
            assert controller._Controller__collision_compare_future.result(timeout=2)[0] == "equal"
            scans[1].run_loop()
            controller.process()
            real_read_sidecar = collision_claim.read_sidecar

            def held_sidecar(path):
                if os.fspath(path) == claim.sidecar and not held.is_set():
                    stack = [frame.function for frame in inspect.stack(context=0)]
                    assert any("manual_retry_collision_paths" in frame or "retry_collision_admission" in frame
                               for frame in stack), stack
                    times.append(time.monotonic())
                    held.set()
                    assert release.wait(5), "Sidecar admission barrier expired"
                    times.append(time.monotonic())
                return real_read_sidecar(path)

            def reach_admission():
                deadline = time.monotonic() + 2
                while not held.is_set() and not retry.done() and time.monotonic() < deadline:
                    controller_turn()
                    held.wait(0.01)

            with patch.object(collision_claim, "read_sidecar", side_effect=held_sidecar):
                retry = requests.submit(post, "retry_move", "collision", target)
                work = processing.submit(reach_admission)
                queue = None
                try:
                    assert held.wait(2), f"Retry Move never reached its sidecar proof: {retry.done()}"
                    assert not retry.done() and not source.exists() and target not in persist.downloaded_file_names
                    peer_started = time.monotonic()
                    queue = requests.submit(post, "queue", "peer", peer)
                    assert queue_ingress.wait(1), "Authenticated peer Queue never reached Controller ingress"
                    try:
                        work.result(timeout=0.25)
                    except TimeoutError:
                        pass
                    available = {}
                    for label, mutex in (
                        ("work_state", controller._Controller__work_state_lock),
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
                        scoped = controller.get_model_root_updates(peer_pair, [peer])
                        print(f"sidecar {peer_pair} elapsed_ms={(time.monotonic() - peer_started) * 1000:.1f} "
                              f"locks={available!r} queue_done={queue.done()} bytes={scoped['records'][0]['transferred_size']}")
                    assert all(available.values()), "native Retry Move admission retained shared state"
                    work.result(timeout=1)
                    versions = []
                    for transferred in (15, 35, 60):
                        controller._Controller__lftp.status.return_value = [_status(2, peer_pair, transferred)]
                        controller._Controller__next_lftp_status_poll_at = None
                        deadline = time.monotonic() + 1
                        while time.monotonic() < deadline:
                            controller_turn()
                            scoped = controller.get_model_root_updates(peer_pair, [peer])
                            if scoped["records"][0]["transferred_size"] == transferred:
                                versions.append(scoped["model_version"])
                                break
                            time.sleep(0.01)
                        else:
                            pytest.fail(f"peer progress {transferred} did not publish while Retry Move admission held")
                    response = queue.result(timeout=1)
                    assert response.status_code == 200 and versions[0] < versions[1] < versions[2]
                    assert not retry.done() and not release.is_set() and target not in persist.downloaded_file_names
                    print(f"sidecar {peer_pair} {case} queue_and_bytes_ms={(time.monotonic() - peer_started) * 1000:.1f} "
                          f"versions={versions}")
                    if case == "stop":
                        stop = _settle_request(requests.submit(post, "stop", "collision", target), controller_turn)
                        assert stop.status_code == 409
                        assert not retry.done() and Path(claim.private).stat().st_ino == original_ino
                    elif case == "refresh":
                        assert not controller._Controller__cancel_and_settle_collision_claim_for_refresh()
                        assert not retry.done() and Path(claim.private).stat().st_ino == original_ino
                    elif case == "shutdown":
                        controller.exit()
                        assert retry.result(timeout=2).status_code == 503
                    elif case == "final-replaced":
                        replacement = destination.with_suffix(".replacement")
                        replacement.write_bytes(b"other final")
                        os.replace(replacement, destination)
                        final_ino = destination.stat().st_ino
                        digest = hashlib.sha256(destination.read_bytes()).hexdigest()
                    elif case == "invalid-sidecar":
                        Path(claim.sidecar).write_bytes(b"[]")
                    elif case == "remaining-leaf-changed":
                        additional_stage.write_bytes(b"new staged payload")
                finally:
                    release.set()
                    work.result(timeout=5)
                    if queue is not None and case != "shutdown":
                        _settle_request(queue, controller_turn)
                    if case == "shutdown":
                        settlement = controller._Controller__collision_settlement
                        assert settlement.attempt.result(timeout=2).disposition == "cancelled"
                        retry_response = retry.result(timeout=2)
                    else:
                        retry_response = _settle_request(retry, controller_turn)
                expected_code = {"complete": 200, "shutdown": 503}.get(case, 409)
                assert retry_response.status_code == expected_code, retry_response.text

        if case == "complete":
            assert not (stage / "collision").exists() and target in persist.downloaded_file_names
        else:
            assert target not in persist.downloaded_file_names
            if case == "invalid-sidecar":
                assert not source.exists()
                assert Path(claim.private).stat().st_ino == original_ino
                assert Path(claim.sidecar).read_bytes() == b"[]"
            elif case == "remaining-leaf-changed":
                assert not source.exists()
                assert Path(claim.private).stat().st_ino == original_ino
                assert Path(claim.sidecar).is_file()
                assert additional_stage.read_bytes() == b"new staged payload"
                assert additional_final.read_bytes() == additional.read_bytes()
            else:
                assert source.stat().st_ino == original_ino and source.read_bytes() == contents
                assert not Path(claim.private).exists() and not Path(claim.sidecar).exists()
        assert destination.stat().st_ino == final_ino and hashlib.sha256(destination.read_bytes()).hexdigest() == digest
    finally:
        release.set()
        controller.exit()
        for scan in scans:
            scan.close_queues()
        try:
            web_fixture.doCleanups()
        finally:
            web_fixture.tearDown()
        if len(times) == 2:
            print(f"sidecar {peer_pair} held_at={times[0]:.6f} released_at={times[1]:.6f}")
