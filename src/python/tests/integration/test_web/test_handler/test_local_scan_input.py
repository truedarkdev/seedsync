"""Exercise native local full-snapshot admission while a peer uses the Web API."""

from concurrent.futures import ThreadPoolExecutor, TimeoutError
import os
from threading import Event
import time
from urllib.parse import urlencode
from unittest.mock import patch

import pytest
from webtest import TestApp as WebTestApp

from common.path_pair import PathPair
from controller import Controller, model_updater
from controller.scan.local_scanner import LocalScanner
from controller.scan.multi_path_active_scanner import MultiPathActiveScanner
from controller.scan.multi_path_scanner import MultiPathLocalScanner
from controller.scan.scanner_process import ScannerProcess
from model import ModelFile
from tests.integration.test_web.test_handler import test_controller as web_fixtures
from tests.integration.test_web.test_handler.test_retry_move_finalized_root import _settle_request
from tests.unittests.test_controller.test_private_copy_controller_isolation import _fixture_controller, _place_fixture, _status
from web import WebAppBuilder
from web.handler.controller import ControllerHandler


def _scanner_fixture(tmp_path, pair, peer_pair):
    controller = _fixture_controller(tmp_path)
    roots, paths, local_scanners, remote_scanners = {}, {}, [], []
    for pair_id in dict.fromkeys((pair, peer_pair)):
        stage, remote, final = (tmp_path / pair_id / name for name in ("stage", "remote", "final"))
        for directory in (stage, remote, final):
            directory.mkdir(parents=True)
        roots[pair_id] = (stage, remote, final)
        paths[pair_id] = PathPair(str(remote), str(final), name=pair_id, id=pair_id)
        local_scanners.append(LocalScanner(str(final), False, staging_path=str(stage), path_pair_id=pair_id))
        remote_scanners.append(LocalScanner(str(remote), False, path_pair_id=pair_id))
    stage, remote, final = roots[pair]
    _place_fixture(stage, remote, "collision", b"verified local scanner leaf", staged=True)
    source = stage / "collision" / "completed.bin"
    retained = final / "collision" / source.name
    retained.parent.mkdir()
    retained.write_bytes(source.read_bytes())
    os.utime(retained, ns=(1_700_000_000_000_000_000,) * 2)
    peer_remote = roots[peer_pair][1] / "peer"
    peer_remote.mkdir()
    (peer_remote / "payload.bin").write_bytes(b"x" * 100)
    staging_paths = {key: str(value[0]) for key, value in roots.items()}
    controller._Controller__path_pairs_by_id = paths
    controller._Controller__path_pair_staging_paths = staging_paths
    active = MultiPathActiveScanner(staging_paths, use_temp_file=False)
    scanners = [ScannerProcess(scanner, 0, False) for scanner in (
        active, MultiPathLocalScanner(local_scanners), MultiPathLocalScanner(remote_scanners),
    )]
    controller._Controller__active_scanner = active
    controller._Controller__active_scan_process, controller._Controller__local_scan_process, \
        controller._Controller__remote_scan_process = scanners
    controller._Controller__lftp.status.return_value = []
    return controller, scanners, roots, source, retained, ModelFile.build_file_id("peer", peer_pair)


@pytest.mark.parametrize("peer_pair", ["pair-a", "pair-b"], ids=["same-pair", "cross-pair"])
def test_local_full_snapshot_admits_without_a_remote_tree_fingerprint(tmp_path, peer_pair):
    pair, root = "pair-a", "collision"
    controller, scanners, roots, source, final, peer = _scanner_fixture(tmp_path, pair, peer_pair)
    local_scan = scanners[1]
    output = roots[peer_pair][0] / "peer" / "payload.bin"
    fixture = web_fixtures.TestControllerHandler()
    fixture.setUp()
    builder = WebAppBuilder(fixture.context, controller, fixture.auto_queue_persist, fixture.auth_store)
    builder.controller_handler = ControllerHandler(controller, local_path=str(tmp_path))
    web = WebTestApp(builder.build(), extra_environ={
        "HTTP_AUTHORIZATION": "Bearer " + fixture.integration_admin_secret,
    })

    boundary, entered, release, queue_ingress, queued = (Event() for _ in range(5))
    fingerprint = model_updater.stream_root_fingerprint
    queue_command = controller.queue_command

    def held_fingerprint(file):
        if file.name == root and file.path_pair_id == pair and not release.is_set():
            entered.set()
            boundary.set()
            assert release.wait(5), "local snapshot fingerprint barrier expired"
        return fingerprint(file)

    def submit(command):
        if command.filename == peer and command.action == Controller.Command.Action.QUEUE:
            queue_ingress.set()
        return queue_command(command)

    def start_fixture_transfer(*args, **kwargs):
        output.parent.mkdir(exist_ok=True)
        output.write_bytes(b"")
        queued.set()
        return True

    def local_token():
        return getattr(controller, "_Controller__scan_authority_tokens", {}).get("local", {}).get(pair)

    def publish_new_snapshot(previous):
        try:
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline:
                controller.process()
                if local_token() != previous and local_token() is not None:
                    return
                time.sleep(0.005)
            pytest.fail("the ordinary local full snapshot did not advance its exact pair token")
        finally:
            boundary.set()

    try:
        for scanner in scanners:
            scanner.run_init()
            scanner.run_loop()
        deadline = time.monotonic() + 2.0
        while not all(controller.is_path_pair_reconciled(key) for key in roots) and time.monotonic() < deadline:
            controller.process()
            local_scan.run_loop()
            time.sleep(0.005)
        assert all(controller.is_path_pair_reconciled(key) for key in roots)
        previous = local_token()
        assert previous is not None and not output.exists()
        original_final = final.stat().st_ino, final.read_bytes()
        staged_bytes = source.read_bytes() + b" locally changed"
        source.write_bytes(staged_bytes)
        local_scan.force_scan(pair, caller="test_local_snapshot")
        local_scan.run_loop()

        with patch.object(model_updater, "stream_root_fingerprint", side_effect=held_fingerprint), \
                patch.object(controller, "queue_command", side_effect=submit), \
                patch.object(controller._Controller__lftp, "queue", side_effect=start_fixture_transfer), \
                ThreadPoolExecutor(max_workers=1) as controller_turn, ThreadPoolExecutor(max_workers=1) as requests:
            work = controller_turn.submit(publish_new_snapshot, previous)
            queue = None
            try:
                assert boundary.wait(3)
                started = time.monotonic()
                url = "/server/command/queue/peer?" + urlencode({"file_id": peer})
                queue = requests.submit(web.post, url, expect_errors=True)
                assert queue_ingress.wait(1)
                try:
                    work.result(timeout=0.35)
                except TimeoutError:
                    frame = controller.get_model_root_updates(peer_pair, [peer])
                    print(f"local fingerprint held {peer_pair}: ms={(time.monotonic()-started)*1000:.1f} "
                          f"queue_done={queue.done()} bytes={frame['records'][0]['transferred_size']} stage={output.exists()}",
                          flush=True)
                    pytest.fail("local snapshot paused the Controller in the remote fingerprint encoder")
                assert local_token() != previous and not entered.is_set()
                assert _settle_request(queue, controller.process).status_code == 200 and queued.is_set()
                ack_ms = (time.monotonic() - started) * 1000
                published_sizes = []
                for count in (15, 35, 60):
                    output.write_bytes(b"x" * count)
                    controller._Controller__lftp.status.return_value = [_status(2, peer_pair, output.stat().st_size)]
                    controller._Controller__next_lftp_status_poll_at = None
                    deadline = time.monotonic() + 1
                    while time.monotonic() < deadline:
                        controller.process()
                        frame = controller.get_model_root_updates(peer_pair, [peer])
                        if frame["records"][0]["transferred_size"] == count:
                            published_sizes.append((count, frame["model_version"]))
                            break
                        time.sleep(0.005)
                    else:
                        pytest.fail(f"peer staged bytes {count} were not published")
                assert not entered.is_set() and not release.is_set()
                assert [size for size, _ in published_sizes] == [15, 35, 60]
                versions = [version for _, version in published_sizes]
                assert versions == sorted(set(versions))
                assert source.read_bytes() == staged_bytes and (final.stat().st_ino, final.read_bytes()) == original_final
                print(f"local snapshot committed {peer_pair}: ack_ms={ack_ms:.1f} "
                      f"stage_sizes={published_sizes} span_ms={(time.monotonic()-started)*1000:.1f}", flush=True)
            finally:
                release.set()
                work.result(timeout=2)
                if queue is not None and not queue.done():
                    _settle_request(queue, controller.process)
    finally:
        release.set()
        controller.exit()
        for scanner in scanners:
            scanner.close_queues()
