"""A retired mirror can have only the initial Active scan until the next Local visit."""

import os
import shutil
import sys
from unittest.mock import patch

import pytest

from controller import Controller
from controller.command_cleanup import DeleteCommand
from controller.model_query import render_model_records
from lftp import LftpJobStatus
from model import ModelFile
from tests.unittests.test_controller.test_deferred_regular_handoff import _running, _turn
from tests.unittests.test_controller.test_independent_download_updates import _submit
from tests.unittests.test_controller.test_mixed_folder_handoff import _controller, _denied, _observe, _queue, _record


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Active directory observations")
@pytest.mark.parametrize("event", [
    "handoff", "repeat", "cached", "missing", "replacement", "zero", "QUEUE", "DELETE_LOCAL", "DELETE_REMOTE",
    "stopped", "changed_remote", "new_job", "verified", "expired",
])
def test_waiting_mirror_retains_measurement_over_initial_active_zero(tmp_path, event):
    with _controller(tmp_path, tmp_path / "final", pair_ids=("one",)) as (owner, scan):
        owner._Controller__explicit_staging_path_configured = True
        remote, stage = tmp_path / "one/remote", tmp_path / "one/stage"
        folder = "folder"
        (remote / folder).mkdir()
        for n in "abc":
            payload = remote / folder / n
            payload.write_bytes(b"x" * 1000)
            os.utime(payload, (1_700_000_000,) * 2)
        peers = [_running(2, 60), _running(3, 5)]
        for job in peers:
            (remote / job.name).write_bytes(b"z" * 100)
        key = ModelFile.build_file_id(folder, "one")
        versions = _observe(owner, key)
        with _denied(tmp_path / "final/one/other"):
            _queue(owner, scan, key, folder, 3000, 2500)
        (stage / folder).mkdir()
        for n in "abc":
            (stage / folder / n).touch()
        mirror = owner._Controller__lftp.status.return_value[0]
        mirror.total_transfer_state = LftpJobStatus.TransferState(2987, 3000, 100, 8, 1)
        mirror.add_active_file_transfer_state("b", LftpJobStatus.TransferState(987, 1000, 99, 8, 1))
        _turn(owner, mirror, peers[0], active=True)
        builder = owner._Controller__model_builder
        assert builder.get_local_source_root(key) is None
        previous = _record(owner, key)
        assert previous["local_size"] == 0 and previous["transferred_size"] == 2987
        assert previous["view"]["percent"] == 100
        for n in "abc":
            shutil.copy2(remote / folder / n, stage / folder / n)
        if event in ("missing", "replacement"):
            (stage / folder).rename(stage / "displaced")
            if event == "replacement":
                (stage / folder).mkdir()
        if event == "zero":
            for n in "abc":
                (stage / folder / n).write_bytes(b"")
        if event == "stopped":
            owner._Controller__persist.stopped_file_names.add(key)
        if event == "changed_remote":
            os.utime(remote / folder, (1_600_000_000,) * 2)
            owner._Controller__remote_scan_process.run_loop()
        versions.clear()
        if event not in ("zero", "expired"):
            build = builder.build_model

            def finish(*args, **kwargs):
                result = build(*args, **kwargs)
                owner._Controller__active_scan_process._ScannerProcess__run_inline_scan()
                if event == "verified":
                    owner._Controller__local_scan_process._ScannerProcess__run_inline_scan()
                return result
            with patch.object(builder, "build_model", finish):
                _turn(owner, *peers)
        else:
            _turn(owner, *peers, active=event == "zero")
        if event == "stopped":
            assert _record(owner, key)["state"] != "downloading"
            with patch.object(DeleteCommand, "start_worker") as launch:
                _submit(owner, Controller.Command.Action.DELETE_REMOTE, key)
                owner._Controller__process_commands()
                assert launch.call_count == 1
            return
        assert key in owner._pending_completions and key in owner._pending_completions.folders
        assert all(_record(owner, job.file_id)["view"]["status"] == "downloading" for job in peers)
        if event in ("missing", "replacement", "zero", "changed_remote"):
            assert _record(owner, key)["view"]["transferred"] == 0
            return
        if event == "expired":
            with patch("controller.pending_folder.monotonic", return_value=float("inf")):
                _turn(owner, *peers)
            assert key not in owner._pending_completions.folders
            assert _record(owner, key)["view"]["transferred"] == 0
            with patch.object(DeleteCommand, "start_worker") as launch:
                _submit(owner, Controller.Command.Action.DELETE_REMOTE, key)
                owner._Controller__process_commands()
                assert launch.call_count == 1
            return
        if event == "new_job":
            replacement = LftpJobStatus(7, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, folder, "")
            replacement.path_pair_id = "one"
            replacement.total_transfer_state = LftpJobStatus.TransferState(450, 3000, 15, 50, 2)
            _turn(owner, replacement, peers[0])
            assert _record(owner, key)["view"]["percent"] == 15
            assert key not in owner._pending_completions.folders
            with patch.object(DeleteCommand, "start_worker") as launch:
                reply = _submit(owner, Controller.Command.Action.DELETE_REMOTE, key)
                owner._Controller__process_commands()
                assert len(reply) == 1 and reply[0][1] == 409
                launch.assert_not_called()
            return
        if event == "cached":
            with patch.object(owner, "_get_lftp_status_snapshot", return_value=None):
                _turn(owner, *peers)
        if event == "repeat":
            _turn(owner, _running(2, 72), _running(3, 17))
            assert _record(owner, peers[0].file_id)["view"]["percent"] == 72
        if event == "handoff":
            children = owner.get_model_page("one", 10, parent_file_id=key)["records"]
            assert len(children) == 3 and not any(child["view"]["actions"] for child in children), [
                child["view"] for child in children
            ]
        if event.isupper():
            action = Controller.Command.Action[event]
            dispatch = owner._Controller__dispatch_selected_command
            observed = []

            def at_dispatch(selected, *args):
                observed.append((selected.command.action, selected.file.state))
                return dispatch(selected, *args)

            backend = owner._Controller__lftp
            with patch.object(owner, "_Controller__dispatch_selected_command", at_dispatch), \
                    patch.object(DeleteCommand, "start_worker") as launch:
                reply = _submit(owner, action, key)
                owner._Controller__process_commands()
                assert observed == [(action, ModelFile.State.DOWNLOADING)]
                assert backend.queue.call_count == 1
                assert (key in owner._Controller__deferred_queue_intents) == (event == "QUEUE")
                if event == "DELETE_REMOTE":
                    assert len(reply) == 1 and reply[0][1] == 409
                # Manual Delete Local can cancel a pending completion.
                # Intercept the terminal after its lifecycle reservation.
                assert launch.call_count == int(event == "DELETE_LOCAL")
        assert versions
        rows = [entry.record() for _, _, entry in versions]
        render_model_records({"records": rows})
        for row in rows:
            assert row["view"]["visible_status"] == "moving", row["view"]
            assert row["transferred_size"] == 2987 and row["view"]["percent"] == 100
            assert not row["view"]["actions"] and row["downloading_speed"] is None and row["eta"] is None
            assert row["complete_local_coverage"] == row["final_move_pending"] is True
