"""A mirror can finish before the first scanner visit to its staging directory."""

import os
import shutil
import sys
from contextlib import ExitStack
from unittest.mock import patch

import pytest

from controller import Controller
from lftp import LftpJobStatus, LftpJobStatusParser
from model import ModelFile
from tests.unittests.test_controller.test_default_mirror_handoff import _default_mirror_controller
from tests.unittests.test_controller.test_deferred_regular_handoff import _record
from tests.unittests.test_controller.test_retired_mirror_children import _refuse_pending
from tests.unittests.test_controller.test_scan.test_partial_coverage import _during_local_scan


@pytest.mark.skipif(sys.platform != "linux", reason="requires native staging")
@pytest.mark.parametrize("event", [
    "omitted", "reset", "changed_job", "source", "queued", "stopped", "lower", "new_counter", "revoked", "smaller_frame", "first_scan", "earlier_scan",
])
def test_unscanned_child_leaves_running_mirror(tmp_path, event):
    with _default_mirror_controller(tmp_path) as (owner, remote, stage, final, active, local, sources, poll, _):
        folder = remote / "batch"
        folder.mkdir()
        for name in "abc":
            path = folder / name
            path.write_bytes(b"x" * 1000)
            os.utime(path, (1700000000,) * 2)
        for process in active, local, sources:
            process._ScannerProcess__run_inline_scan()
        poll([])

        def sample(total, count=None, *, number=1, queued=False):
            status = LftpJobStatus.State.QUEUED if queued else LftpJobStatus.State.RUNNING
            job = LftpJobStatus(number, LftpJobStatus.Type.MIRROR, status, "batch", "")
            job.path_pair_id = "one"
            if not queued:
                job.total_transfer_state = job.TransferState(total, 3000, total // 30, 8, 1)
                job.add_active_file_transfer_state("a", job.TransferState(600, 1000, 60, 8, 1))
                if count is not None:
                    job.add_active_file_transfer_state("b", job.TransferState(count, 1000, count // 10, 8, 1))
            poll([job])
            rows = owner.get_model_page("one", 10, parent_file_id=job.file_id)["records"]
            return {r["name"]: r for r in rows}

        if event == "earlier_scan":
            (stage / "batch").mkdir()
            (stage / "batch/b").write_bytes(b"x" * 150)
            local._ScannerProcess__run_inline_scan()
        original = sample(1180, 580)
        previous = original["b"]
        assert previous["transferred_size"] == 580
        if event == "earlier_scan":
            assert previous["local_present"]
            (stage / "batch/b").unlink()
            (stage / "batch").rmdir()
            local._ScannerProcess__run_inline_scan()
            row = sample(1560)["b"]
            assert not row["local_present"] and row["transferred_size"] is None
            return
        assert not previous["local_present"]
        (stage / "batch").mkdir()
        shutil.copy2(folder / "b", stage / "batch/b")
        if event == "first_scan":
            local._ScannerProcess__run_inline_scan()
        if event == "source":
            os.utime(folder / "b", (1700000010,) * 2)
            sources._ScannerProcess__run_inline_scan()
        elif event == "revoked":
            owner._Controller__model_builder.evict_transfer_progress_for_lifecycle({previous["file_id"]})
        elif event == "stopped":
            owner._Controller__persist.stopped_file_names.add(previous["file_id"])
        rows = sample(400 if event == "lower" else 1560,
                      {"reset": 0, "new_counter": 680, "smaller_frame": 210}.get(event),
                      number=5 if event == "changed_job" else 1, queued=event == "queued")
        row = rows["b"]
        if event == "smaller_frame":
            # A lower nonzero frame alone keeps the existing same-job floor.
            assert row["transferred_size"] == 580
            return
        if event != "omitted":
            assert row["transferred_size"] != 580
            if event == "first_scan":
                assert row["local_present"] and row["complete_local_coverage"]
            if event == "new_counter":
                assert row["transferred_size"] == 680
            return
        assert row["transferred_size"] == 580 and row["view"]["percent"] == 58
        assert row["state"] == "queued" and not row["local_present"] and not row["complete_local_coverage"]
        assert row["downloading_speed"] is None and row["eta"] is None
        assert rows["a"]["transferred_size"] == 600 and rows["c"]["transferred_size"] is None
        assert row["view"]["actions"] == rows["c"]["view"]["actions"]
        assert _record(owner, ModelFile.build_file_id("batch", "one"))["transferred_size"] == 1560
        assert sample(1600)["b"]["transferred_size"] == 580
        assert not (final / "batch/b").exists()
        assert sample(1620, 0)["b"]["transferred_size"] == 0
        assert sample(1630, 140)["b"]["transferred_size"] == 140


@pytest.mark.skipif(sys.platform != "linux", reason="requires native staging")
@pytest.mark.parametrize("event", [
    "complete", "fresh", "refreshing", "new_job", "source", "missing", "restart", "stopped", "expired",
    "reset", "early_scan", "changed_owner", "unknown", "zero", "replaced",
    "rate_only", "rate_without_speed", "rate_changed_total", "rate_reset", "rate_replaced",
])
def test_mirror_child_precedes_first_scan(tmp_path, event):
    with _default_mirror_controller(tmp_path) as (owner, remote, stage, final, active, local, sources, poll, _):
        job = LftpJobStatus(1, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "folder", "")
        job.path_pair_id = "one"
        job.total_transfer_state = LftpJobStatus.TransferState(2997, 3000, 100, 8, 1)
        job.add_active_file_transfer_state("a", LftpJobStatus.TransferState(995, 1000, 99, 8, 1))
        key = job.file_id
        (remote / job.name).mkdir()
        for name in "abc":
            path = remote / job.name / name
            path.write_bytes(b"x" * 1000)
            os.utime(path, (1700000000,) * 2)
        for process in active, local, sources:
            process._ScannerProcess__run_inline_scan()
        poll([])

        def children():
            return {r["name"]: r for r in owner.get_model_page("one", 10, parent_file_id=key)["records"]}

        rate = event.startswith("rate_")
        if rate:
            header = f"[1] mirror -c {remote / 'folder'} {stage}/ -- 2997/3000 (99%) 8.0 KiB/s"
            frame = ("jobs -v\n[0] queue (sftp://user:@host)\nsftp://user:@host/remote\n"
                     f"Now executing: {header}\n{header}\n\\transfer `a'\n`a'")
            parser = LftpJobStatusParser()
            first, = parser.parse(frame + ", got 976 of 1000 (97%) 7.0K/s eta:1s\n")
            first.path_pair_id = "one"
            poll([first])
            assert children()["a"]["transferred_size"] == 976
            job, = parser.parse(frame + " at 999 (99%) 8.0K/s eta:0s [Receiving data]\n")
            job.path_pair_id = "one"
            sample = dict(job.get_active_file_transfer_states())["a"]
            assert sample.size_local is sample.size_remote is sample.percent_local is None
            assert sample.speed
        poll([job])
        previous = children()
        amount, percent = (976, 98) if rate else (995, 99)
        assert previous["a"]["transferred_size"] == amount
        assert previous["a"]["view"]["percent"] == percent
        assert previous["b"]["state"] == "queued"
        shutil.copytree(remote / job.name, stage / job.name)
        builder = owner._Controller__model_builder
        assert builder.get_local_source_root(key) is builder.get_active_source_root(key) is None
        model = owner._Controller__model
        assert model.published_file_job_identity(key) == (1, "mirror")
        if event == "changed_owner":
            job.id = 7
        elif event in ("unknown", "zero"):
            value = None if event == "unknown" else 0
            job.add_active_file_transfer_state("a", LftpJobStatus.TransferState(value, 1000, value, None, None))
        elif event in ("rate_without_speed", "rate_changed_total", "rate_reset"):
            counters = {
                "rate_without_speed": (None, None, None, None, None),
                "rate_changed_total": (None, 2000, None, 100, None),
                "rate_reset": (0, 1000, 0, 100, None),
            }[event]
            job.add_active_file_transfer_state("a", LftpJobStatus.TransferState(*counters))
        elif event == "early_scan":
            active._ScannerProcess__run_inline_scan()
        defer = Controller.MoveFromStagingResult.DEFERRED
        with patch.object(owner, "_finalize_staging_child", return_value=defer) as move_child, \
                patch.object(owner, "_Controller__move_from_staging", return_value=defer) as move_root:
            with ExitStack() as scans:
                if event == "refreshing":
                    (remote / "a-remote").write_bytes(b"other")
                    scans.enter_context(patch.object(sources, "run_loop", sources._ScannerProcess__run_inline_scan))
                    scans.enter_context(_during_local_scan(sources, "a-remote"))
                poll([])
                if event == "refreshing":
                    state = owner.scans.evidence()
                    assert "one" not in state.remote_pairs and state.remote_progressive.refreshing("one")
                row = _record(owner, key)
            if event in ("changed_owner", "unknown", "zero", "early_scan",
                         "rate_without_speed", "rate_changed_total", "rate_reset"):
                assert children()["a"]["transferred_size"] != amount
                return
            assert row["state"] == "downloading" and row["transferred_size"] == 2997
            handoff = children()
            assert handoff["b"]["transferred_size"] is handoff["c"]["transferred_size"] is None
            assert handoff["a"]["file_id"] == previous["a"]["file_id"]
            assert not handoff["a"]["local_present"] and not handoff["a"]["complete_local_coverage"]
            assert handoff["a"]["downloading_speed"] is handoff["a"]["eta"] is None
            _refuse_pending(owner, previous["a"]["file_id"])
            assert not move_child.called and not move_root.called
            assert handoff["a"]["transferred_size"] == amount
            assert handoff["a"]["view"]["percent"] == percent
            assert not handoff["a"]["view"]["actions"]
            assert not handoff["a"]["is_stoppable"] and not handoff["a"]["current_child_active"]
            assert key in owner._pending_completions.folders
            if event == "refreshing":
                return
            builder.request_rebuild()
            if event == "new_job":
                replacement = LftpJobStatus(7, job.type, job.state, job.name, "")
                replacement.path_pair_id = "one"
                replacement.total_transfer_state = LftpJobStatus.TransferState(10, 3000, 0, 8, 1)
                replacement.add_active_file_transfer_state("a", LftpJobStatus.TransferState(10, 1000, 1, 8, 1))
                poll([replacement])
                assert children()["a"]["transferred_size"] == 10
                return
            if event in ("replaced", "rate_replaced"):
                (stage / job.name).rename(tmp_path / "displaced")
                shutil.copytree(remote / job.name, stage / job.name)
            elif event == "missing":
                (stage / job.name).rename(tmp_path / "displaced")
            elif event == "restart":
                local._ScannerProcess__session_token = "new-session"
            elif event == "source":
                os.utime(remote / job.name / "a", (1600000000,) * 2)
                sources._ScannerProcess__run_inline_scan()
            elif event == "reset":
                (stage / job.name / "a").rename(stage / job.name / "a.lftp")
                (stage / job.name / "a.lftp.lftp-pget-status").write_text("size=1000\n0.pos=0\n")
                active._ScannerProcess__run_inline_scan()
            elif event == "stopped":
                owner._Controller__persist.stopped_file_names.add(key)
            if event == "expired":
                with patch("controller.pending_folder.monotonic", return_value=float("inf")):
                    owner.process()
            elif event == "fresh":
                poll([])
            else:
                owner.process()
            if event not in ("complete", "fresh", "rate_only"):
                assert children()["a"]["transferred_size"] != amount
                return
            assert children()["a"]["view"] == handoff["a"]["view"]
            assert not move_child.called and not move_root.called
            _refuse_pending(owner, previous["a"]["file_id"])
            assert not (final / job.name).exists()
            assert (stage / job.name / "a").read_bytes() == b"x" * 1000
            local._ScannerProcess__run_inline_scan()
            poll([])
            assert children()["a"]["view"]["visible_status"] == "downloaded"
            assert children()["a"]["view"]["percent"] == 100
            assert (final / job.name / "a").read_bytes() == b"x" * 1000
