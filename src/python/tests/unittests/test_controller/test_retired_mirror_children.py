"""A retired mirror can own staged children after the scan wait ends."""

import os
import shutil
import sys
from contextlib import ExitStack
from unittest.mock import patch

import pytest

from controller import Controller
from controller.command_cleanup import DeleteCommand
from lftp import LftpJobStatus
from model import ActiveProgressOverlay
from tests.unittests.test_controller.test_default_mirror_handoff import _default_mirror_controller
from tests.unittests.test_controller.test_deferred_regular_handoff import _record, _running
from tests.unittests.test_controller.test_independent_download_updates import _submit
from tests.unittests.test_controller.test_scan.test_partial_coverage import _during_local_scan


def _refuse_pending(owner, target):
    actions = Controller.Command.Action
    with patch.object(DeleteCommand, "start_worker") as launch, \
            patch.object(DeleteCommand, "prepare_local", return_value=None) as prepare, \
            patch.object(owner._auxiliary.starts, "offer", return_value=None) as offer:
        for action in (actions.DELETE_REMOTE, actions.DELETE_LOCAL, actions.EXTRACT, actions.VALIDATE, actions.QUEUE):
            reply = _submit(owner, action, target)
            owner._Controller__process_commands()
            assert len(reply) == 1 and reply[0][1] == 409, (action, reply)
        launch.assert_not_called()
        prepare.assert_not_called()
        offer.assert_not_called()
        owner._Controller__lftp.queue.assert_not_called()


def _remote(owner, target, allowed):
    with patch.object(DeleteCommand, "start_worker") as launch:
        reply = _submit(owner, Controller.Command.Action.DELETE_REMOTE, target)
        owner._Controller__process_commands()
        assert launch.call_count == int(allowed), reply
        if not allowed:
            assert len(reply) == 1 and reply[0][1] == 409


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Stage identity")
@pytest.mark.parametrize("event", [
    "plain", "overlay", "replacement", "modified", "sidecar", "split", "overlay_split", "rerender",
    "missing", "empty", "wrong_final", "stale", "sparse", "malformed", "temporary", "swapped",
])
def test_retired_mirror_children(tmp_path, event):
    with _default_mirror_controller(tmp_path) as (owner, remote, stage, final, active, local, sources, poll, _):
        folder = "folder"
        (remote / folder).mkdir()
        for name in "abc":
            payload = remote / folder / name
            payload.write_bytes(b"x" * 1000)
            os.utime(payload, (1_700_000_000,) * 2)
        peer, successor = _running(2, 60), _running(3, 5)
        for job in peer, successor:
            (remote / job.name).write_bytes(b"y" * 100)
        queued = LftpJobStatus(3, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, successor.name, "")
        queued.path_pair_id = "one"

        def mirror(names, job_id=1):
            job = LftpJobStatus(job_id, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, folder, "")
            job.path_pair_id = "one"
            job.total_transfer_state = LftpJobStatus.TransferState(2987, 3000, 100, 8, 1)
            for name in names:
                amount = 680 if name == "c" else 989
                job.add_active_file_transfer_state(name, LftpJobStatus.TransferState(amount, 1000, amount // 10, 8, 1))
            return job

        key = mirror("").file_id

        def children():
            return {row["name"]: row for row in owner.get_model_page("one", 10, parent_file_id=key)["records"]}

        for process in active, local, sources:
            process._ScannerProcess__run_inline_scan()
        poll([])
        stale = children()["b"]
        assert "delete_remote" in stale["view"]["actions"]
        poll([mirror("abc"), peer, queued])
        (stage / folder).mkdir()
        for name in "abc":
            (stage / folder / (name + ".lftp")).write_bytes(b"x" * 1000)
            (stage / folder / (name + ".lftp.lftp-pget-status")).write_text(
                "size=1000\n0.pos={}\n".format(66 if name == "c" else 0))
        active.run_loop()
        poll([mirror("abc"), peer, queued])
        builder = owner._Controller__model_builder
        builder.request_rebuild()
        poll([mirror("a"), peer, queued])
        previous = children()
        assert previous["b"]["view"]["visible_status"] == "queued"
        assert previous["b"]["transferred_size"] == 989 and previous["b"]["download_progress"] is None
        assert previous["b"]["view"]["percent"] == 99 and previous["c"]["view"]["percent"] == 68
        assert builder.get_local_source_root(key) is None
        if event not in ("plain", "split"):
            assert owner._Controller__model.publish_active_lftp_root_counters(
                {key: ActiveProgressOverlay(100, 2997, 8, 1)}, {key: (1, "mirror")},
                lambda _: True, owner.transfer_lifecycle.epoch,
            )[1] == "accepted"
        for name in "abc":
            (stage / folder / (name + ".lftp.lftp-pget-status")).unlink()
            (stage / folder / (name + ".lftp")).rename(stage / folder / name)
            shutil.copy2(remote / folder / name, stage / folder / name)
        if event == "modified":
            os.utime(stage / folder / "b", (1_600_000_000,) * 2)
        elif event == "sidecar":
            (stage / folder / "b.lftp-pget-status").write_text("size=1000\n0.pos=20\n")
        elif event == "malformed":
            (stage / folder / "b.lftp-pget-status").write_bytes(b"malformed")
        elif event == "sparse":
            leaf = stage / folder / "b"
            with leaf.open("wb") as stream:
                stream.truncate(1000)
            os.utime(leaf, (1_700_000_000,) * 2)
        elif event == "temporary":
            (stage / folder / "b").rename(stage / folder / "b.lftp")
        elif event == "swapped":
            (stage / folder).rename(tmp_path / "displaced")
            shutil.copytree(remote / folder, stage / folder)
        build = builder.build_model

        def finish(*args, **kwargs):
            result = build(*args, **kwargs)
            (stage / "z-held").write_bytes(b"other")
            stack.enter_context(patch.object(local, "run_loop", local._ScannerProcess__run_inline_scan))
            stack.enter_context(_during_local_scan(local, "z-held"))
            return result

        defer = Controller.MoveFromStagingResult.DEFERRED
        with ExitStack() as stack, patch.object(owner, "_finalize_staging_child", return_value=defer), \
                patch.object(owner, "_Controller__move_from_staging", return_value=defer):
            with patch.object(builder, "build_model", finish):
                poll([peer, successor])
            pending = owner._pending_completions
            assert key in pending and key in pending.folders
            preview = children()
            assert not any(c["view"]["actions"] for c in preview.values())
            active.run_loop()
            samples = []
            for _ in range(3):
                poll([peer, successor])
                samples.append(children())
                if event == "rerender":
                    builder.request_rebuild()
            assert key in pending and key not in pending.folders and pending.folders.mirror(key) is not None
            if event in ("modified", "sidecar", "malformed", "sparse", "temporary", "swapped"):
                assert all(page["b"]["view"]["percent"] != 100 for page in [preview, *samples])
                return
            assert _record(owner, key)["view"]["status"] == "moving"
            assert preview["b"]["view"]["percent"] == 99 and preview["c"]["view"]["percent"] == 68
            assert all((stage / folder / n).is_file() and not (final / folder / n).exists() for n in "abc")
            assert stale["file_id"] == samples[-1]["b"]["file_id"]
            for page in samples:
                for name in "abc":
                    row = page[name]
                    assert row["complete_local_coverage"] and row["local_size"] == row["remote_size"] == 1000
                    assert row["view"]["status"] == row["view"]["visible_status"] == "downloaded"
                    assert row["view"]["percent"] == 100 and row["view"]["transferred"] == 1000
                    assert row["state"] == "default" and row["download_progress"] is None
                    assert row["view"]["actions"] == ["extract", "delete_local", "delete_remote", "validate"]
                    assert not row["final_move_succeeded"] and row["downloaded_timestamp"] is None
            _remote(owner, key, False)
            _refuse_pending(owner, stale["file_id"])
            if event == "replacement":
                poll([mirror("b", job_id=7), peer])
                assert pending.folders.mirror(key) is None
                replacement = children()["b"]
                assert replacement["view"]["status"] == "downloading" and replacement["view"]["percent"] == 98
                assert replacement["downloading_speed"] == 8
                _remote(owner, stale["file_id"], False)
                return
        if event == "stale":
            receipt = owner.scans.local_directory_receipt(owner._Controller__model.get_file(key))
            assert receipt is not None
            (stage / folder).rename(tmp_path / "displaced")
            with local.root_scan_admission_lock:
                assert local._ScannerProcess__admit_scan_generation_locked({"one"}) > receipt[1]
            assert owner.scans.local_directory_receipt(owner._Controller__model.get_file(key)) is None
            assert key in pending and pending.folders.mirror(key) is not None
            _remote(owner, key, False)
            return
        if event in ("missing", "empty", "wrong_final"):
            (stage / folder).rename(tmp_path / "displaced")
            if event != "missing":
                (final / folder).mkdir()
            if event == "wrong_final":
                (final / folder / "b").write_bytes(b"short")
        elif event.endswith("split"):
            (final / folder).mkdir()
            (stage / folder / "b").rename(final / folder / "b")
        else:
            (stage / folder).rename(final / folder)
        for process in active, local:
            process._ScannerProcess__run_inline_scan()
        for _ in range(3):
            poll([peer, successor])
            if event in ("empty", "wrong_final"):
                assert key in pending and pending.folders.mirror(key).stage_adopted
                if event == "empty":
                    assert _record(owner, key)["state"] == "default"
                _remote(owner, key, False)
        if event == "missing":
            assert key not in pending and pending.folders.mirror(key) is None
            assert builder.get_local_source_root(key) is None
            _remote(owner, key, True)
            return
        if event in ("empty", "wrong_final"):
            return
        current = children()
        if event.endswith("split"):
            assert key in pending
            assert (stage / folder / "a").exists() and (final / folder / "b").exists()
            assert all(c["view"]["percent"] == 100 for c in current.values())
            _remote(owner, current["a"]["file_id"], False)
            _remote(owner, current["b"]["file_id"], True)
            return
        assert all(c["view"]["status"] == "downloaded" and c["view"]["percent"] == 100
                   and "delete_remote" in c["view"]["actions"] for c in current.values())
        _remote(owner, stale["file_id"], True)
