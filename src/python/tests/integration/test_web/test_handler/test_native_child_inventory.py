"""Exercise scoped Queue and physical Stage writes while a native receipt read is held."""

from concurrent.futures import ThreadPoolExecutor, TimeoutError
import os
import sys
from threading import Event
import time
from urllib.parse import quote, urlencode
from unittest.mock import patch

import pytest
from webtest import TestApp as WebTestApp

from controller import Controller, placement_publication, retirement_journal
from controller.model_updater import _PendingCompletionPublication
from controller.native_child_placement import NativeChildScope
from model import ActiveProgressOverlay, ModelFile
from tests.integration.test_web.test_handler import test_controller as web_fixtures
from tests.integration.test_web.test_handler.test_native_child_retirement import CHILD, CHILD_ID, PAIR, ROOT, _inode_hash
from tests.integration.test_web.test_handler.test_retry_move_finalized_root import _settle_request
from tests.unittests.test_controller.test_private_copy_controller_isolation import _collision_controller, _status
from web import WebAppBuilder
from web.handler.controller import ControllerHandler
from tests.pending_completion_fixture import seed_completion_progress


@pytest.mark.skipif(sys.platform != "linux", reason="requires native v4 rename and journal recovery")
@pytest.mark.parametrize(("peer_pair", "control"), [(PAIR, None), ("pair-b", None), (PAIR, "stop"), ("pair-b", "alias")],
                         ids=["same-pair", "cross-pair", "same-pair-stop", "cross-pair-alias"])
def test_held_native_inventory_read_does_not_block_independent_stage_growth(tmp_path, peer_pair, control):
    controller, scanners, roots, _, _, _, target, peer = _collision_controller(
        tmp_path, peer_pair, shared_final=control == "alias",
    )
    stage, remote, final = roots[PAIR]
    peer_stage, peer_remote, _ = roots[peer_pair]
    staged_child = stage / ROOT / CHILD
    final_child = final / ROOT / CHILD
    remote_child = (remote / ROOT / "remaining.bin").rename(remote / ROOT / CHILD)
    if control == "alias":
        alias_remote = peer_remote / ROOT / CHILD
        alias_remote.parent.mkdir()
        alias_remote.write_bytes(remote_child.read_bytes())
    staged_child.write_bytes(remote_child.read_bytes())
    info = remote_child.stat()
    os.utime(staged_child, ns=(info.st_atime_ns, info.st_mtime_ns))
    exact = _inode_hash(staged_child)
    scope = NativeChildScope(PAIR, ROOT + "/" + CHILD)
    marker = tmp_path / scope.marker_name
    config_path = controller._Controller__retirement_config_path()
    assert config_path is not None
    binding = scope.bind(config_path, controller._Controller__retirement_remote_path(PAIR),
                         (str(stage), str(final), str(staged_child), str(final_child)))
    prepared = binding.prepare(staged_child.stat())
    assert prepared.record is not None
    placement_publication.rename_no_replace(str(staged_child), str(final_child))
    exact_record = marker.read_bytes()
    marker.write_text("damaged native retirement receipt", encoding="utf-8")

    web_fixture = web_fixtures.TestControllerHandler()
    web_fixture.setUp()
    web = WebAppBuilder(web_fixture.context, controller, web_fixture.auto_queue_persist, web_fixture.auth_store)
    web.controller_handler = ControllerHandler(controller, local_path=str(tmp_path))
    wsgi = web.build()
    auth = {"HTTP_AUTHORIZATION": "Bearer " + web_fixture.integration_admin_secret}
    entered, release, queue_ingress, queued = Event(), Event(), Event(), Event()
    native_open = os.open
    original_queue = controller.queue_command
    persist = controller._Controller__persist
    target_scope_samples = []
    timings = {}
    output = peer_stage / "peer" / "payload.bin"

    def held_open(path, flags, *args, **kwargs):
        if os.fspath(path) == str(marker) and not entered.is_set():
            assert _inode_hash(final_child) == exact and not staged_child.exists()
            timings["hold_start"] = time.monotonic()
            entered.set()
            assert release.wait(5), "native inventory read barrier expired"
        return native_open(path, flags, *args, **kwargs)

    def queue_command(command):
        if command.filename == peer and command.action == Controller.Command.Action.QUEUE:
            queue_ingress.set()
        return original_queue(command)

    def start_fixture_transfer(*args, **kwargs):
        output.parent.mkdir(exist_ok=True)
        output.write_bytes(b"")
        queued.set()
        return True

    def command(action, name, file_id):
        app = WebTestApp(wsgi, extra_environ=auth)
        url = f"/server/command/{action}/{quote(name)}?{urlencode({'file_id': file_id})}"
        request = app.delete if action == "delete_local" else app.post
        return request(url, expect_errors=True)

    def run_until_held():
        deadline = time.monotonic() + 3
        while not entered.is_set() and time.monotonic() < deadline:
            controller.process()
            time.sleep(0.005)

    try:
        for scanner in scanners:
            scanner.run_init()
            scanner.run_loop()
        deadline = time.monotonic() + 2.0
        while not controller.is_path_pair_reconciled(peer_pair) and time.monotonic() < deadline:
            controller.process()
            scanners[1].run_loop()
            time.sleep(0.005)
        assert controller.is_path_pair_reconciled(peer_pair)
        assert not output.exists() and CHILD_ID not in persist.downloaded_file_names

        with patch.object(os, "open", side_effect=held_open), \
                patch.object(controller, "queue_command", side_effect=queue_command), \
                patch.object(controller._Controller__lftp, "queue", side_effect=start_fixture_transfer), \
                ThreadPoolExecutor(max_workers=1) as processing, ThreadPoolExecutor(max_workers=1) as requests:
            work = processing.submit(run_until_held)
            queue = None
            try:
                assert entered.wait(4)
                timings["post"] = time.monotonic()
                queue = requests.submit(command, "queue", "peer", peer)
                assert queue_ingress.wait(1)
                try:
                    work.result(timeout=0.35)
                except TimeoutError:
                    frame = controller.get_model_root_updates(peer_pair, [peer])
                    print(f"held native inventory red {peer_pair}: ms={(time.monotonic()-timings['post'])*1000:.1f} "
                          f"queue_done={queue.done()} bytes={frame['records'][0]['transferred_size']} stage={output.exists()}",
                          flush=True)
                    pytest.fail("Controller tick awaited the native receipt read")
                assert _settle_request(queue, controller.process).status_code == 200 and queued.is_set()
                timings["ack"] = time.monotonic()
                for count in (15, 35, 60):
                    with output.open("ab") as payload:
                        payload.write(b"x" * (count - output.stat().st_size))
                    observed = output.stat().st_size
                    assert observed == count
                    controller._Controller__lftp.status.return_value = [_status(2, peer_pair, observed)]
                    controller._lftp_status.next_poll_at = None
                    deadline = time.monotonic() + 1
                    while time.monotonic() < deadline:
                        controller.process()
                        frame = controller.get_model_root_updates(peer_pair, [peer])
                        if frame["records"][0]["transferred_size"] == observed:
                            target_scope_samples.append((observed, frame["model_version"]))
                            break
                        time.sleep(0.005)
                    else:
                        pytest.fail(f"Stage counter {observed} did not publish")
                assert not release.is_set() and _inode_hash(final_child) == exact
                assert CHILD_ID not in persist.downloaded_file_names
                assert [size for size, _ in target_scope_samples] == [15, 35, 60]
                versions = [version for _, version in target_scope_samples]
                assert versions == sorted(set(versions))
                print(f"held native inventory green {peer_pair}: ack_ms={(timings['ack']-timings['post'])*1000:.1f} "
                      f"stage_sizes={target_scope_samples} span_ms={(time.monotonic()-timings['post'])*1000:.1f}", flush=True)
                remove = _settle_request(requests.submit(command, "delete_local", ROOT, target), controller.process)
                assert remove.status_code == 409 and "awaiting durable settlement" in remove.text
                if control == "alias":
                    alias = ModelFile.build_file_id(ROOT, peer_pair)
                    remove = _settle_request(requests.submit(command, "delete_local", ROOT, alias), controller.process)
                    assert remove.status_code == 409 and "awaiting durable settlement" in remove.text
                if control == "stop":
                    controller._Controller__pending_completion_file_names.add((ROOT, PAIR, PAIR))
                    seed_completion_progress(controller, target, publications=_PendingCompletionPublication(
                        ActiveProgressOverlay(100, 100, None, None), (3, "MIRROR"),
                    ))
                    stop = _settle_request(requests.submit(command, "stop", ROOT, target), controller.process)
                    assert stop.status_code == 200 and controller._Controller__is_explicitly_stopped(ROOT, PAIR)
                assert not release.is_set() and _inode_hash(final_child) == exact
            finally:
                release.set()
                work.result(timeout=2)
                if queue is not None and not queue.done():
                    _settle_request(queue, controller.process)
            if control == "alias":
                owner = controller._Controller__native_children
                deadline = time.monotonic() + 2
                while owner._inventory is not None and time.monotonic() < deadline:
                    controller.process()
                    time.sleep(0.005)
                assert owner._inventory is None and owner.unresolved_root(PAIR, ROOT)
                scanners[1].run_loop()
                controller.process()
                accumulator = controller._Controller__progressive_local_scan_state
                assert accumulator.has_root_move_invalidation(peer_pair, ROOT)
                remove = _settle_request(requests.submit(command, "delete_local", ROOT, alias), controller.process)
                assert remove.status_code == 409 and "awaiting durable settlement" in remove.text
                assert _inode_hash(final_child) == exact
        marker.write_bytes(exact_record)
        deadline = time.monotonic() + 4
        while marker.exists() and time.monotonic() < deadline:
            controller.process()
            scanners[1].run_loop()
            time.sleep(0.005)
        assert (CHILD_ID in persist.downloaded_file_names) is (control != "stop")
        assert target not in persist.downloaded_file_names
        assert not marker.exists() and _inode_hash(final_child) == exact and not staged_child.exists()
    finally:
        release.set()
        controller.exit()
        for scanner in scanners:
            scanner.close_queues()
