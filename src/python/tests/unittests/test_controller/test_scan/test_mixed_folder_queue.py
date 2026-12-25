"""Manual folder Queue across overlapping Local and Remote pair refreshes."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import os
from threading import Event
from unittest.mock import patch

import pytest

from controller import Controller
from model import ModelFile
from system import SystemScanner
from tests.unittests.test_controller.test_independent_download_updates import _submit
from tests.unittests.test_controller.test_scan.test_partial_coverage import _controller, _denied, _during_local_scan


@contextmanager
def _added_directory(tmp_path):
    with _controller(tmp_path, tmp_path / "out") as (controller, scan):
        final = tmp_path / "out" / "one"
        remote = tmp_path / "one" / "remote"
        key = ModelFile.build_file_id("mixed", "one")
        with _denied(final / "denied"):
            scan()
            assert controller.scans.observation("local", "one", "mixed").state == "absent"
            (remote / "mixed").mkdir()
            (final / "mixed").mkdir()
            for n in range(1, 86):
                (final / "mixed" / f"local-{n:03d}.txt").write_bytes(f"Local-only test sibling {n:03d}\n".encode())
            with (remote / "mixed" / "download.zip").open("xb") as f:
                f.truncate(134217846)
            # Remote refreshes more often. The first page predates Local discovery.
            controller._Controller__remote_scan_process.run_loop()
            controller.process()
            controller.process()
            record, = controller.get_model_root_updates("one", [key])["records"]
            assert (record["local_present"], record["local_size"], record["child_count"]) == (False, None, 1)
            assert "queue" in record["view"]["actions"]
            (final / "a-local").mkdir()
            (final / "z-local").mkdir()
            (remote / "a-remote").mkdir()
            yield controller, key, final, remote


@contextmanager
def _pair_refresh(controller):
    # Hold both readers before discovery, and Local again after the selected
    # directory to distinguish a complete root from a complete pair.
    holds = {name: (Event(), Event()) for name in ("a-local", "a-remote", "z-local")}
    read = SystemScanner.scan_single_if_present

    def hold(owner, name):
        if name in holds:
            entered, release = holds[name]
            entered.set()
            assert release.wait(5)
        return read(owner, name)

    with patch.object(SystemScanner, "scan_single_if_present", hold), ThreadPoolExecutor(2) as pool:
        local = pool.submit(controller._Controller__local_scan_process.run_loop)
        remote = pool.submit(controller._Controller__remote_scan_process.run_loop)

        def advance(name):
            holds[name][1].set()
            if name == "a-local":
                assert holds["z-local"][0].wait(2)
            else:
                (local if name == "z-local" else remote).result(2)
            controller.process()
            controller.process()

        try:
            assert holds["a-local"][0].wait(2) and holds["a-remote"][0].wait(2)
            controller.process()
            yield advance
        finally:
            for _, release in holds.values():
                release.set()
            local.result(2)
            remote.result(2)


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
@pytest.mark.parametrize("order", ["local-first", "local-progress", "remote-first", "manual"])
def test_mixed_queue_uses_one_refresh_per_side(tmp_path, order):
    with _added_directory(tmp_path) as (controller, key, _, _):
        local = controller._Controller__local_scan_process
        remote = controller._Controller__remote_scan_process
        transfer = controller._Controller__lftp
        if order == "manual":
            replies = _submit(controller, Controller.Command.Action.QUEUE, key)
            controller.process()
        else:
            # Opening the browser stream prioritizes this pair before Queue.
            controller.scans.prioritize_path_pair_scan("one")
        with _pair_refresh(controller) as advance:
            if order != "manual":
                replies = _submit(controller, Controller.Command.Action.QUEUE, key)
                controller.process()
            intent = controller._Controller__deferred_queue_intents[key]
            assert set(intent.joined_rescan_tokens) == (set() if order == "manual" else {"local", "remote"})
            original = intent.rescan_generations
            assert not replies and not transfer.queue.called
            if order == "remote-first":
                advance("a-remote")
                assert not replies
            advance("a-local")
            if order != "local-progress":
                advance("z-local")
            if order != "remote-first":
                assert not transfer.queue.called and not replies
                assert intent.rescan_generations == original
                file = controller._Controller__model.get_file(key)
                assert file.local_size == 2380
                assert controller.scans.local_directory_receipt(file) == (local.session_token, local.generation)
                assert not controller.scans.has_proof(file)
                advance("a-remote")
            assert replies == ["ok"]
            assert not controller.scans.reconciled("one")
            assert local.priority_state("one") == ("active" if order == "local-progress" else "absent")
            assert remote.priority_state("one") == "absent"
        controller.process()
        assert replies == ["ok"] and transfer.queue.call_count == 1
        assert transfer.queue.call_args.args == ("mixed", True)


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
@pytest.mark.parametrize("change", ["stop", "duplicate", "stale", "local-denied", "remote-denied"])
def test_mixed_queue_rechecks_ownership_and_scan_evidence(tmp_path, change):
    with _added_directory(tmp_path) as (controller, key, final, remote):
        controller.scans.prioritize_path_pair_scan("one")
        transfer = controller._Controller__lftp
        local = controller._Controller__local_scan_process
        with _pair_refresh(controller) as advance:
            replies = _submit(controller, Controller.Command.Action.QUEUE, key)
            controller.process()
            advance("a-local")
            advance("z-local")
            file = controller._Controller__model.get_file(key)
            assert controller.scans.local_directory_receipt(file) == (local.session_token, local.generation)
            assert not transfer.queue.called and not replies
            if change in ("stop", "duplicate"):
                action = Controller.Command.Action.STOP if change == "stop" else Controller.Command.Action.QUEUE
                more = _submit(controller, action, key)
                controller.process()
                advance("a-remote")
                assert more == ["ok"]
                if change == "duplicate":
                    assert replies == ["ok"] and transfer.queue.call_count == 1
                    return
                assert len(replies) == 1 and replies[0][1] == 409
                assert key in controller._Controller__persist.stopped_file_names
            elif change == "stale":
                local.prioritize_scan("one")
                with _during_local_scan(local, "a-local"):
                    assert controller.scans.local_directory_receipt(file) is None
                    advance("a-remote")
                    assert not transfer.queue.called
            elif change == "local-denied":
                with _denied(final / "mixed"):
                    local.run_loop()
                    controller.process()
                    assert controller.scans.local_directory_receipt(file) is None
                    advance("a-remote")
            else:
                with _denied(remote / "mixed"):
                    advance("a-remote")
                    assert "one" not in controller.scan_authority.remote
            assert "ok" not in replies and not transfer.queue.called
