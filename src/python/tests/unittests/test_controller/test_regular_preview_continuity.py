"""Rebuild a retired regular while another file holds up the Active result."""

import os
import shutil
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from threading import Event
from unittest.mock import patch

import pytest

from controller import Controller
from controller.command_cleanup import DeleteCommand
from controller.scan import multi_path_active_scanner
from tests.unittests.test_controller.test_default_mirror_handoff import _default_mirror_controller
from tests.unittests.test_controller.test_deferred_regular_handoff import _observe, _record, _running
from tests.unittests.test_controller.test_independent_download_updates import _drive, _submit


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Active inode witnesses")
@pytest.mark.parametrize("event", [
    "real_stop", "missing_after", "blind_turnover", "blind_absence", "blind_partial", "blind_stale_partial",
    "blind_stop", "blind_DELETE_REMOTE", "blind_DELETE_LOCAL", "blind_QUEUE",
    "busy_admission", "slow", "repeat", "cached", "missing", "lost_identity", "settled", "expired", "session", "stopped", "changed", "replacement", "reset",
    "DELETE_REMOTE", "QUEUE", "EXTRACT", "DELETE_LOCAL", "lost_DELETE_REMOTE", "lost_QUEUE",
    "lost_EXTRACT", "lost_DELETE_LOCAL", "unverified",
])
def test_held_active_peer_does_not_restore_retired_zero(tmp_path, event):
    with _default_mirror_controller(tmp_path) as fixture:
        owner, remote, stage, final, active, local, sources, poll, _ = fixture
        job, peer, successor = _running(1, 99), _running(2, 60), _running(3, 5)
        key = job.file_id
        for item in job, peer, successor:
            path = remote / item.name
            path.write_bytes(b"x" * 100)
            os.utime(path, (1700000000,) * 2)
        for process in active, local, sources:
            process._ScannerProcess__run_inline_scan()
        poll([])
        poll([job, peer])
        target = stage / job.name
        temp = stage / (job.name + ".lftp")
        shutil.copy2(remote / job.name, temp)
        active._ScannerProcess__run_inline_scan()
        poll([job, peer])
        assert _record(owner, key)["local_size"] == 0
        builder = owner._Controller__model_builder
        prior = builder.get_active_source_root(key)
        assert prior.active_stat_witness[-1] == "temporary_ctime"
        assert builder.get_local_source_root(key) is None
        temp.rename(target)
        versions = _observe(owner, key)
        pending = owner._pending_completions.regular
        build, read = builder.build_model, multi_path_active_scanner.read_active_root
        entered, release = Event(), Event()
        scans = []

        def hold_peer(scanner, name, **kwargs):
            if name == peer.name:
                entered.set()
                assert release.wait(30)
            return read(scanner, name, **kwargs)

        def start_scan(*args, **kwargs):
            result = build(*args, **kwargs)
            assert pending.requested(pending.record(key))
            scans.append(worker.submit(active._ScannerProcess__run_inline_scan))
            assert entered.wait(5)
            return result

        blind = event.startswith("blind_")
        with ThreadPoolExecutor(max_workers=1) as worker, patch.object(
                multi_path_active_scanner, "read_active_root", hold_peer):
            try:
                def retire_with_contention(*args, **kwargs):
                    with local.root_scan_admission_lock:
                        with ThreadPoolExecutor(max_workers=1) as publisher:
                            future = publisher.submit(retire, *args, **kwargs)
                            try:
                                future.result(timeout=1)
                            finally:
                                local.root_scan_admission_lock.release()
                                future.result(timeout=2)
                                local.root_scan_admission_lock.acquire()

                with ExitStack() as initial:
                    if event == "busy_admission":
                        retire = pending.retire
                        initial.enter_context(patch.object(pending, "retire", retire_with_contention))
                    initial.enter_context(patch.object(builder, "build_model", start_scan))
                    if blind or event == "unverified":
                        initial.enter_context(patch.object(active, "published_regular_probe", return_value=None))
                    poll([peer, successor])
                assert len(scans) == 1
                first = _record(owner, key)
                assert first["view"]["status"] == ("downloading" if blind or event == "unverified" else "moving"), first
                assert not pending.has_proof(key) and not active.has_pending_results()
                assert active.published_regular_probe(key, pending.session)
                if event == "slow":
                    started = time.monotonic()
                    saved = active.published_regular_probe(key, pending.session)
                    seen = []
                    while time.monotonic() - started < 11:
                        time.sleep(.65)
                        builder.request_rebuild()
                        poll([_running(2, 60 + len(seen)), _running(3, 5 + len(seen))])
                        assert active.published_regular_probe(key, pending.session)[1] is saved[1]
                        assert not pending.has_proof(key) and target.stat().st_ino == saved[1]["source_identity"][1]
                        assert _record(owner, peer.file_id)["transferred_size"] == 60 + len(seen)
                        seen.append(_record(owner, key)["view"]["status"])
                    with patch.object(DeleteCommand, "start_worker") as launch:
                        reply = _submit(owner, Controller.Command.Action.DELETE_REMOTE, key)
                        owner._Controller__process_commands()
                        assert len(reply) == 1 and reply[0][1] == 409
                        launch.assert_not_called()
                    assert set(seen) == {"moving"}
                    return
                if event == "real_stop":
                    record = pending.record(key)
                    reply = _submit(owner, Controller.Command.Action.STOP, key)
                    owner._Controller__process_commands()
                    assert len(reply) == 1 and reply[0][1] == 409
                    owner._Controller__lftp.kill.assert_not_called()
                    assert pending.record(key) is record
                    with patch.object(DeleteCommand, "start_worker") as launch:
                        result = _submit(owner, Controller.Command.Action.DELETE_REMOTE, key)
                        owner._Controller__process_commands()
                        assert len(result) == 1 and result[0][1] == 409
                        launch.assert_not_called()
                    return
                if event == "missing_after":
                    target.unlink()
                    release.set()
                    scans[0].result(timeout=5)
                    active._ScannerProcess__run_inline_scan()
                    local._ScannerProcess__run_inline_scan()
                    builder.request_rebuild()
                    poll([_running(2, 70), _running(3, 8)])
                    assert pending.record(key) is None and key not in owner._pending_completions
                    assert _record(owner, peer.file_id)["transferred_size"] == 70
                    reply = _submit(owner, Controller.Command.Action.QUEUE, key)
                    _drive(owner, lambda: reply)
                    assert reply == ["ok"] and owner._Controller__lftp.queue.call_count == 1
                    return
                if blind:
                    if event in ("blind_turnover", "blind_absence", "blind_partial", "blind_stale_partial"):
                        target.rename(temp)
                        if event == "blind_absence":
                            temp.unlink()
                        elif event.endswith("partial"):
                            temp.with_name(temp.name + ".lftp-pget-status").write_text("size=100\n0.pos=46\n")
                        release.set()
                        scans[0].result(timeout=5)
                        active._ScannerProcess__run_inline_scan()
                        if event != "blind_turnover":
                            local._ScannerProcess__run_inline_scan()
                    with ExitStack() as stack:
                        if not release.is_set():
                            stack.enter_context(patch.object(active, "published_regular_probe", return_value=None))
                            stack.enter_context(patch("controller.pending_regular.monotonic", return_value=float("inf")))
                        builder.request_rebuild()
                        poll([_running(2, 70), _running(3, 8)])
                        row = _record(owner, key)
                        assert row["state"] == "default" and not pending.has_proof(key)
                        assert (key in owner._pending_completions) == (event != "blind_absence")
                        assert (pending.record(key) is None) == (event == "blind_absence")
                        if event.endswith("partial"):
                            assert row["local_size"] == 46
                            if event == "blind_stale_partial":
                                local._ScannerProcess__run_inline_scan()
                        with patch.object(DeleteCommand, "start_worker") as launch, \
                                patch.object(DeleteCommand, "prepare_local", return_value=None) as prepare:
                            action = {"blind_absence": "QUEUE", "blind_partial": "QUEUE", "blind_stale_partial": "QUEUE",
                                      "blind_turnover": "DELETE_REMOTE", "blind_stop": "STOP"}.get(
                                event, event.removeprefix("blind_"))
                            reply = _submit(owner, Controller.Command.Action[action], key)
                            owner._Controller__process_commands()
                            if event in ("blind_partial", "blind_absence"):
                                _drive(owner, lambda: reply)
                                assert reply == ["ok"] and owner._Controller__lftp.queue.call_count == 1
                            else:
                                assert len(reply) == 1 and reply[0][1] == 409
                                owner._Controller__lftp.queue.assert_not_called()
                                owner._Controller__lftp.kill.assert_not_called()
                                assert key not in owner._Controller__deferred_queue_intents
                            launch.assert_not_called()
                            prepare.assert_not_called()
                    return
                with ExitStack() as stack:
                    if event == "lost_identity":
                        generation, proof = active.published_regular_probe(key, pending.session)
                        changed = dict(proof, source_identity=(0,) * 6)
                        stack.enter_context(patch.object(active, "published_regular_probe", return_value=(generation, changed)))
                    elif event.startswith("lost_"):
                        stack.enter_context(patch.object(active, "published_regular_probe", return_value=None))
                    if event == "expired":
                        stack.enter_context(patch("controller.pending_regular.monotonic", return_value=float("inf")))
                    if event == "session":
                        stack.enter_context(patch.object(active, "_ScannerProcess__session_token", "new"))
                    if event == "stopped":
                        owner._Controller__persist.stopped_file_names.add(key)
                    if event == "changed":
                        os.utime(remote / job.name, (1700000100,) * 2)
                        sources._ScannerProcess__run_inline_scan()
                    if event == "missing":
                        target.unlink()
                        local._ScannerProcess__run_inline_scan()
                    if event == "reset":
                        target.write_bytes(b"")
                        local._ScannerProcess__run_inline_scan()
                    rows = [_running(2, 70), _running(3, 8)]
                    if event == "replacement":
                        replacement = _running(1, 21)
                        replacement.id = 7
                        rows = [replacement, rows[0]]
                    builder.request_rebuild()
                    if event == "cached":
                        owner.process()
                    else:
                        poll(rows)
                assert builder.get_active_source_root(key) is prior
                row = _record(owner, key)
                if event in ("expired", "session", "stopped", "changed", "replacement", "reset", "missing", "lost_identity"):
                    assert not row["final_move_pending"] and row["view"]["status"] != "moving", row
                    if event == "replacement":
                        assert pending.record(key) is None and row["view"]["percent"] == 21
                    if event in ("stopped", "expired", "session"):
                        with patch.object(DeleteCommand, "start_worker") as launch:
                            reply = _submit(owner, Controller.Command.Action.DELETE_REMOTE, key)
                            owner._Controller__process_commands()
                            if event == "stopped":
                                launch.assert_called_once()
                            else:
                                assert len(reply) == 1 and reply[0][1] == 409
                                launch.assert_not_called()
                    return
                assert active.published_regular_probe(key, pending.session)
                if event != "cached":
                    assert _record(owner, peer.file_id)["transferred_size"] == 70
                    assert _record(owner, successor.file_id)["transferred_size"] == 8
                if event not in ("busy_admission", "repeat", "cached", "settled"):
                    with patch.object(DeleteCommand, "start_worker") as launch, \
                            patch.object(DeleteCommand, "prepare_local", return_value=None) as prepare, \
                            patch.object(owner._auxiliary.starts, "offer", return_value=None) as offer:
                        action = (Controller.Command.Action.DELETE_REMOTE if event == "unverified" else
                                  Controller.Command.Action[event.removeprefix("lost_")])
                        original = pending.record(key)
                        for _ in range(2):
                            reply = _submit(owner, action, key)
                            owner._Controller__process_commands()
                            if event == "QUEUE":
                                assert reply == ["ok"]
                            else:
                                assert len(reply) == 1 and reply[0][1] == 409, reply
                            assert pending.record(key) is original
                        launch.assert_not_called()
                        prepare.assert_not_called()
                        offer.assert_not_called()
                        owner._Controller__lftp.queue.assert_not_called()
                        assert key not in owner._Controller__deferred_queue_intents
                    if event == "unverified":
                        assert not row["final_move_pending"]
                        return
                    if event.startswith("lost_"):
                        assert row["state"] == "default" and not row["final_move_pending"]
                        return
                assert row["view"]["status"] == "moving" and not row["view"]["actions"]
                assert row["view"]["percent"] == 100 and row["transferred_size"] == 99
                assert all(entry.summary.project().visible_state == "moving" for _, _, entry in versions)
                assert not pending.has_proof(key) and not owner._peer_links.owns(key)
                assert target.exists() and not (final / job.name).exists()
            finally:
                release.set()
            scans[0].result(timeout=5)
        poll([_running(2, 78), _running(3, 15)])
        assert _record(owner, key)["view"]["status"] in ("moving", "downloaded")
        if event == "settled":
            poll([])
            local._ScannerProcess__run_inline_scan()
            _drive(owner, lambda: _record(owner, key)["view"]["status"] == "downloaded")
            assert (final / job.name).read_bytes() == (remote / job.name).read_bytes()
            assert pending.record(key) is None
            with patch.object(DeleteCommand, "start_worker") as launch:
                _submit(owner, Controller.Command.Action.DELETE_REMOTE, key)
                owner._Controller__process_commands()
                launch.assert_called_once()
