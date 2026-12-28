"""A native poll can keep an omitted owner while its staged inode has closed."""

from contextlib import ExitStack, nullcontext
import os
import shutil
import sys
from unittest.mock import MagicMock, patch

import pexpect
import pytest

from common import Constants
from controller import Controller
from controller.model_query import render_model_records
from controller.omitted_stage import _no_writer
from lftp import Lftp
from model import ActiveProgressOverlay
from model.transfer import TransferPoll
from tests.unittests.test_controller.test_deferred_regular_handoff import _observe, _record, _running, _turn
from tests.unittests.test_controller.test_independent_download_updates import _submit
from tests.unittests.test_controller.test_scan.test_partial_coverage import _controller, _denied


@pytest.mark.skipif(sys.platform != "linux", reason="requires Linux descriptor metadata")
@pytest.mark.parametrize("case", [
    "closed", "overlay", "sibling", "late_sidecar", "later_reset", "temp", "held", "positive", "replacement", "new_job",
    "stopped", "short", "process_changed", "conflict", "same_job", "wrong_time", "stale",
    "fewer_peers", "unknown_owner", "sidecar", "denied", "missing",
    "complete_closed", "complete_late_sidecar", "complete_held", "complete_replacement",
    "complete_after_omission", "complete_later_reset", "complete_overlay", "complete_sibling",
    "complete_then_partial", "complete_process_changed", "complete_stale", "complete_invalid_census",
])
def test_native_omission_needs_verified_closed_stage(tmp_path, case):
    complete_poll = case.startswith("complete_")
    case = case.removeprefix("complete_")
    with _controller(tmp_path, tmp_path / "final") as (owner, scan), ExitStack() as stack:
        owner._Controller__explicit_staging_path_configured = True
        active = owner._Controller__active_scanner
        active._MultiPathActiveScanner__use_temp_file = True
        for scanner in active._MultiPathActiveScanner__scanners.values():
            scanner.set_lftp_temp_suffix(Constants.LFTP_TEMP_FILE_SUFFIX)
        a, b, c = (_running(i, count) for i, count in ((1, 95), (2, 99), (3, 4)))
        b.total_transfer_state = b.TransferState(99, 100, 99, 123, 0)
        c.total_transfer_state = c.TransferState(4, 100, 4, None, None)
        for job in (a, b, c):
            source = tmp_path / "one/remote" / job.name
            source.write_bytes(b"x" * 100)
            os.utime(source, (1700000000,) * 2)
        key = b.file_id
        versions = _observe(owner, key)
        successor = _observe(owner, c.file_id)
        if case == "sibling":
            stack.enter_context(_denied(tmp_path / "final/one/.unreadable"))
        scan()
        queued = _submit(owner, Controller.Command.Action.QUEUE, key)
        owner.process()
        assert queued == ["ok"]
        _turn(owner, a, b)
        stage = tmp_path / "one/stage" / b.name
        temp = stage.with_name(stage.name + Constants.LFTP_TEMP_FILE_SUFFIX)
        checkpoint = temp.with_name(temp.name + ".lftp-pget-status")
        source = tmp_path / "one/remote" / b.name
        shutil.copy2(source, temp)
        checkpoint.write_text("size=100\n0.pos=20\n")
        _turn(owner, a, b, active=True)
        old = _record(owner, key)
        assert old["downloading_speed"] == 123 and old["download_progress"] == 99 and "stop" in old["view"]["actions"]
        witness = owner._Controller__model_builder.active_staging_custody(key)[0][1]
        assert witness[4] == "temporary_ctime"
        child = pexpect.spawn(sys.executable, ["-u", "-c",
            "import sys; f=open(sys.argv[1], 'ab'); other=open(sys.argv[2], 'ab'); "
            "print('armed'); input(); f.close(); print('closed'); input()", str(temp), str(tmp_path / "other")],
            echo=False, timeout=3)
        stack.callback(child.close, force=True)
        child.expect_exact(b"armed")
        assert not _no_writer(child, witness)
        if case not in ("held", "temp"):
            child.sendline(b"release")
            child.expect_exact(b"closed")
            assert _no_writer(child, witness)
        if case == "late_sidecar":
            checkpoint.write_text("size=100\n0.pos=96\n")
            owner._Controller__active_scan_process._ScannerProcess__run_inline_scan()
        if case != "temp":
            checkpoint.unlink()
            temp.rename(stage)
            assert stage.stat().st_ino == witness[1]
        if case == "replacement":
            stage.rename(stage.with_suffix(".old"))
            shutil.copy2(source, stage)
            assert stage.stat().st_ino != witness[1]
        if case == "missing":
            stage.unlink()
        if case == "short":
            stage.write_bytes(b"x")
        if case == "wrong_time":
            os.utime(stage, (1700000001,) * 2)
        if case == "conflict":
            shutil.copy2(source, tmp_path / "final/one" / b.name)
        if case == "overlay":
            model = owner._Controller__model
            result = model.publish_active_lftp_root_counters(
                {key: ActiveProgressOverlay(99, 99, 123, 0)}, {key: (b.id, "pget")},
                lambda _: True, lambda _: owner._Controller__progress_publication_epoch,
            )
            assert result[1] == "accepted"
        if case == "sidecar":
            checkpoint.write_text("invalid")
        if case == "stopped":
            owner._Controller__persist.stopped_file_names.add(key)

        backend = MagicMock(spec=Lftp)
        backend.last_status_poll_healthy = True
        backend.writer_session.return_value = (child, 2)
        owner._Controller__lftp = backend
        state = owner._lftp_status
        runtime = owner._Controller__lftp_owner
        versions.clear()
        successor.clear()
        peers = [a] if case == "fewer_peers" else [a, c]
        if case == "positive":
            peers.append(b)
        if case == "same_job":
            c.id = b.id
        if case == "new_job":
            other = _running(2, 11)
            other.id = 44
            peers.append(other)

        def publish(rows, complete, *, active_scan):
            # Submit to the real serial worker, then harvest on the normal
            # controller turn. Only the transport response is synthetic.
            if complete_poll:
                for peer in rows:
                    peer.remote_path = str(tmp_path / "one/remote" / peer.name)
                    peer.local_path = str(tmp_path / "one/stage" / peer.name)
                backend._status_with_private_census.return_value = (rows, True, complete)
                transport = nullcontext()
                if case == "invalid_census":
                    transport = patch.object(Lftp, "poll_transfers", return_value=TransferPoll(rows, True, True))
            else:
                transport = patch.object(Lftp, "poll_transfers", return_value=TransferPoll(rows, True, complete))
            with transport:
                assert owner._get_lftp_status_snapshot() is None
                future = runtime.status_future
                assert future is not None
                reply = future.result(timeout=3)
                if case == "later_reset":
                    assert reply.staged_display
                    stage.rename(temp)
                    checkpoint.write_text("size=100\n0.pos=96\n")
                    owner._Controller__active_scan_process._ScannerProcess__run_inline_scan()
                if case == "unknown_owner":
                    backend.writer_session.return_value = (child, 3)
                if case == "process_changed":
                    backend.writer_session.return_value = (MagicMock(pid=child.pid), 2)
                if case == "stale":
                    assert reply.staged_display
                if active_scan:
                    owner._Controller__active_scan_process._ScannerProcess__run_inline_scan()
                state.next_poll_at = None
                owner.process()
            assert state.adopted is not None and state.adopted.complete == complete
            return reply

        if complete_poll:
            if case == "after_omission":
                publish(peers, False, active_scan=False)
                assert key not in owner._pending_completions and _record(owner, key)["view"]["status"] == "moving"
            if case == "stale":
                clock = stack.enter_context(patch("controller.omitted_stage.time"))
                clock.monotonic_ns.side_effect = [1, 10**18]
            reply = publish(peers, True, active_scan=False)
            assert reply.complete and reply.healthy
            if case == "invalid_census":
                assert reply.staged_display and not owner._completion_custody().census_current()
                assert _record(owner, key)["view"]["status"] != "moving"
                return
            assert len(reply.rows) == 2
            assert state.adopted.statuses is reply.statuses and not state.adopted.unobserved
            assert list(state.adopted.membership_states(reply.statuses, state.adopted.epoch)) == [
                a.State.RUNNING, c.State.RUNNING,
            ]
            assert all(_record(owner, peer.file_id)["view"]["status"] == "downloading" for peer in peers)
            pending = owner._pending_completions.regular
            assert pending.record(key).job == (b.id, "pget") and not pending.has_proof(key)
            assert not (tmp_path / "final/one" / b.name).exists()
            row = _record(owner, key)
            if case in ("process_changed", "stale"):
                assert reply.staged_display and row["view"]["status"] != "moving"
                return
            if case == "later_reset":
                assert temp.exists() and row["view"]["status"] != "moving"
                return
            assert stage.exists()
            if case in ("held", "replacement"):
                assert not reply.staged_display and row["view"]["status"] != "moving"
                return
            assert row["view"]["status"] == "moving", (row["transferred_size"], row["downloading_speed"])
            assert versions[0][2].summary.project().visible_state == "moving"
            assert versions[0][0] < successor[0][0]
            assert not row["view"]["actions"] and row["transferred_size"] == 99 and row["view"]["percent"] == 100
            with patch.object(owner, "_get_lftp_status_snapshot", return_value=None):
                state.begin_poll(asynchronous=True)
                _turn(owner)
            assert _record(owner, key)["view"]["status"] == "moving"
            if case == "then_partial":
                publish(peers, False, active_scan=False)
                assert _record(owner, key)["view"]["status"] == "moving"
            publish(peers, True, active_scan=False)
            assert not pending.has_proof(key) and _record(owner, key)["view"]["status"] == "moving"
            publish(peers, True, active_scan=True)
            # Only the independent post-retirement probe can admit placement.
            assert key not in owner._pending_completions and not stage.exists()
            assert (tmp_path / "final/one" / b.name).read_bytes() == source.read_bytes()
            records = [entry.record() for _, _, entry in versions]
            render_model_records({"records": records})
            assert records[-1]["view"]["status"] == "downloaded"
            assert all(r["view"]["status"] == "moving" and not r["view"]["actions"]
                       and r["downloading_speed"] is None and r["eta"] is None for r in records[:-1])
            return

        if case == "denied":
            stack.enter_context(patch("controller.omitted_stage.scandir", side_effect=PermissionError))
        if case == "stale":
            with patch("controller.omitted_stage.time") as clock:
                clock.monotonic_ns.side_effect = [1, 10**18]
                publish(peers, False, active_scan=False)
        else:
            publish(peers, False, active_scan=False)
        row = _record(owner, key)
        assert key not in owner._pending_completions and not owner._Controller__persist.downloaded_file_names
        assert (tmp_path / "final/one" / b.name).exists() is (case == "conflict")
        if case not in ("closed", "sibling", "overlay", "late_sidecar"):
            assert row["view"]["status"] != "moving" and not row["final_move_succeeded"]
            return
        assert state.adopted.unobserved == (b,) and not state.idle_authoritative
        assert versions[0][2].summary.project().visible_state == "moving"
        assert versions[0][0] < successor[0][0]
        assert row["view"]["status"] == "moving" and row["view"]["percent"] == 100
        assert row["transferred_size"] == 99 and row["state"] == "downloading"
        assert not row["view"]["actions"] and _record(owner, c.file_id)["view"]["status"] == "downloading"
        with patch.object(owner, "_get_lftp_status_snapshot", return_value=None):
            state.begin_poll(asynchronous=True)
            _turn(owner, active=True)
        assert _record(owner, key)["view"]["status"] == "moving"
        publish(peers, False, active_scan=True)
        assert key not in owner._pending_completions
        publish(peers, True, active_scan=True)
        assert key in owner._pending_completions and stage.read_bytes() == source.read_bytes()
        records = [entry.record() for _, _, entry in versions]
        render_model_records({"records": records})
        assert records and all(r["view"]["status"] == "moving" and not r["view"]["actions"]
                               and r["downloading_speed"] is None and r["eta"] is None for r in records)
