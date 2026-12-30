"""Keep a verified retiring mirror visible while unrelated counters are due."""

import os
import shutil
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from threading import Event, TIMEOUT_MAX
from unittest.mock import patch

import pytest

from controller import ModelBuilder
from controller.candidate_diff import CandidateDiff
from controller.render_progress import RenderProgress
from lftp import LftpJobStatus
from model import VersionOnlyModelListener
from tests.unittests.test_controller.test_default_mirror_handoff import _completed_poll, _default_mirror_controller
from tests.unittests.test_controller.test_deferred_regular_handoff import _record, _running
from tests.unittests.test_controller.test_retired_mirror_children import _refuse_pending, _remote
from tests.unittests.test_controller.test_scan.test_partial_coverage import _during_local_scan


@pytest.mark.skipif(sys.platform != "linux", reason="requires native mirror observations")
@pytest.mark.parametrize("event", ["due", "on_time", "missing"])
def test_render_does_not_invalidate_retiring_mirror(tmp_path, event):
    _exercise(tmp_path, event)


@pytest.mark.skipif(sys.platform != "linux", reason="requires native mirror observations")
@pytest.mark.parametrize("event", [
    "late", "late_missing", "late_replaced", "late_stale", "late_reset", "late_expired",
    "late_local_busy", "late_active_busy", "late_active_newer", "late_earlier_active",
])
def test_late_local_receipt_before_adoption(tmp_path, event):
    _exercise(tmp_path, event)


def _exercise(tmp_path, event):
    with _default_mirror_controller(tmp_path) as fixture:
        owner, remote, stage, final, active, local, sources, poll, _ = fixture
        owner._Controller__context.performance_diagnostics = None
        name = "folder"
        (remote / name).mkdir()
        for child in "abc":
            path = remote / name / child
            path.write_bytes(b"x" * 1000)
            os.utime(path, (1700000000,) * 2)

        def regular(i, count):
            item = _running(i, count)
            item.remote_path, item.local_path = str(remote / item.name), str(stage / item.name)
            return item

        peer, successor = regular(2, 48), regular(3, 5)
        for job in peer, successor:
            (remote / job.name).write_bytes(b"y" * 100)
        queued = regular(3, 0)
        queued.state = queued.State.QUEUED

        def mirror(names):
            job = LftpJobStatus(1, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, name, "")
            job.path_pair_id = "one"
            job.total_transfer_state = LftpJobStatus.TransferState(2994, 3000, 100, 8, 1)
            for child in names:
                count = {"a": 998, "b": 890, "c": 995}[child]
                job.add_active_file_transfer_state(child, LftpJobStatus.TransferState(count, 1000, count // 10, 8, 1))
            return job

        key = mirror("").file_id
        for process in active, local, sources:
            process._ScannerProcess__run_inline_scan()
        poll([])
        poll([mirror("abc"), peer, queued])
        (stage / name).mkdir()
        for child in "abc":
            temp = stage / name / (child + ".lftp")
            shutil.copy2(remote / name / child, temp)
            temp.with_name(temp.name + ".lftp-pget-status").write_text("size=1000\n0.pos=150\n")
        other = stage / (peer.name + ".lftp")
        other.write_bytes(b"y" * 48)
        other.with_name(other.name + ".lftp-pget-status").write_text("size=100\n0.pos=48\n")
        active._ScannerProcess__run_inline_scan()
        poll([mirror("abc"), peer, queued])
        builder = owner._Controller__model_builder
        builder.request_rebuild()
        poll([mirror("c"), peer, queued])
        model = owner._Controller__model

        def children():
            rows = owner.get_model_page("one", 10, parent_file_id=key)["records"]
            return [(row["state"], row["transferred_size"], row["view"]["percent"]) for row in rows]

        previous = children()
        assert previous == [("queued", 998, 100), ("queued", 890, 89), ("downloading", 995, 99)]
        assert _record(owner, key)["local_size"] == 450
        assert model.published_file_job_identity(key) == (1, "mirror")
        assert model.active_progress_overlay(key) is None
        assert model.get_file(peer.file_id).is_stoppable
        revisions = []

        class Reader(VersionOnlyModelListener):
            def model_version_published(self, scope_version, version, pair, file_id):
                snapshot = model.downloads
                revisions.append(tuple(snapshot.lookup("one", target).summary.project().visible_state
                                       for target in (key, peer.file_id, successor.file_id)))

        model.add_listener(Reader())
        for child in "abc":
            temp = stage / name / (child + ".lftp")
            temp.with_name(temp.name + ".lftp-pget-status").unlink()
            temp.rename(stage / name / child)

        if event.startswith("late"):
            poll([peer, successor])
            assert _record(owner, key)["view"]["status"] == "downloading"
            assert children() == previous
            active._ScannerProcess__run_inline_scan()
            leaf = stage / name / "b"
            if event == "late_reset":
                leaf.write_bytes(b"")
            if event == "late_missing":
                leaf.unlink()
            if event == "late_replaced":
                leaf.rename(tmp_path / "displaced")
                shutil.copy2(remote / name / "b", leaf)
            (stage / "z-held").write_bytes(b"other")
            preview = CandidateDiff._mirror_preview
            observations = []

            def observe(diff, old, new, retired, remote_root, local_root, scans, **kwargs):
                observed = scans.progressing_local_root("one", name)
                observations.append((local_root is None, observed is not None, kwargs["terminal"], kwargs["covered"]))
                if event == "late_stale":
                    with local.root_scan_admission_lock:
                        local._ScannerProcess__admit_scan_generation_locked({"one"})
                if event == "late_active_newer":
                    active._ScannerProcess__run_inline_scan()
                if event == "late_earlier_active":
                    with patch.object(diff.candidate.scan_wave.drain.active, "scan_started_at", datetime.min):
                        return preview(diff, old, new, retired, remote_root, local_root, scans, **kwargs)
                if event in ("late_local_busy", "late_active_busy"):
                    scanner = local if event == "late_local_busy" else active
                    with ThreadPoolExecutor(max_workers=1) as pool, scanner.root_scan_admission_lock:
                        check = pool.submit(preview, diff, old, new, retired, remote_root, local_root, scans, **kwargs)
                        return check.result(timeout=1)
                if event == "late_expired":
                    with patch("controller.pending_folder.monotonic", return_value=float("inf")):
                        return preview(diff, old, new, retired, remote_root, local_root, scans, **kwargs)
                return preview(diff, old, new, retired, remote_root, local_root, scans, **kwargs)

            with patch.object(local, "run_loop", local._ScannerProcess__run_inline_scan), \
                    _during_local_scan(local, "z-held"), patch.object(CandidateDiff, "_mirror_preview", observe):
                builder.request_rebuild()
                if event == "late_active_newer":
                    # Exercise the actual timed wait even when a private
                    # render would normally finish before the owner yields.
                    release = Event()
                    build, wait = ModelBuilder.build_model, owner.wait_for_process_wake
                    waits = []

                    def held(private, **kwargs):
                        assert private is not builder and release.wait(2)
                        return build(private, **kwargs)

                    def wake(observed, timeout):
                        waits.append(timeout)
                        release.set()
                        return wait(observed, timeout)

                    with patch.object(ModelBuilder, "build_model", held), \
                            patch.object(owner, "wait_for_process_wake", wake):
                        poll([regular(2, 60), regular(3, 8)])
                    assert waits and all(0 < timeout <= TIMEOUT_MAX for timeout in waits)
                else:
                    poll([regular(2, 60), regular(3, 8)])
                row = _record(owner, key)
                assert observations == [(True, True, True, True)]
                assert _record(owner, peer.file_id)["transferred_size"] == 60
                assert key in owner._pending_completions
                if event == "late":
                    assert not (final / name).exists()
                    assert row["view"]["status"] == "moving" and not row["view"]["actions"]
                    assert row["complete_local_coverage"] and row["transferred_size"] == 2994
                    assert children() == previous
                    _remote(owner, key, False)
                    child = owner.get_model_page("one", 10, parent_file_id=key)["records"][0]
                    _refuse_pending(owner, child["file_id"])
                    assert owner.scans.local_directory_receipt(model.get_file(key)) is not None
                    # The normal adoption and rebuild still own child completion.
                    limit = time.monotonic() + 2
                    while time.monotonic() < limit and _record(owner, key)["view"]["status"] == "moving":
                        time.sleep(.005)
                        builder.request_rebuild()
                        poll([regular(2, 65), regular(3, 10)])
                        assert _record(owner, key)["view"]["status"] in ("moving", "downloaded")
                        assert all(row[2] is not None for row in children())
                    assert _record(owner, key)["view"]["status"] == "downloaded"
                    for child in "abc":
                        assert (final / name / child).read_bytes() == (remote / name / child).read_bytes()
                    assert [percent for _, _, percent in children()] == [100, 100, 100]
                else:
                    assert not row["final_move_pending"] and row["view"]["status"] != "moving"
                    if event in ("late_missing", "late_reset"):
                        # Independent verified siblings may still move.
                        assert not (final / name / "b").exists()
            return

        if event == "missing":
            (stage / name / "b").unlink()

        backend, state = owner._Controller__lftp, owner._lftp_status
        runtime = owner._Controller__lftp_owner
        census = backend._status_with_private_census
        count = census.call_count
        first = [peer, successor]
        next_rows = [regular(2, 60), regular(3, 8)]
        census.side_effect = [(first, True, True), (next_rows, True, True)]
        state.refresh_at()
        assert owner._get_lftp_status_snapshot() is None
        receipt = _completed_poll(runtime.status_future, first)
        builder.request_rebuild()
        release = Event()
        build, serve = ModelBuilder.build_model, RenderProgress.serve
        wait = owner.wait_for_process_wake
        observations = []

        def delayed(private, **kwargs):
            result = build(private, **kwargs)
            active._ScannerProcess__run_inline_scan()
            if event != "on_time":
                assert release.wait(2)
            return result

        def wake(*args, **kwargs):
            release.set()
            return wait(*args, **kwargs)

        def during(lane, future):
            observations.append(lane.deadline)
            with patch.object(owner, "wait_for_process_wake", wake):
                return serve(lane, future)

        deadline = datetime.now() if event != "on_time" else datetime.now() + timedelta(seconds=5)
        with patch("controller.lftp_status_intake.accepted_status_poll_deadline", return_value=deadline), \
                patch.object(ModelBuilder, "build_model", delayed), patch.object(RenderProgress, "serve", during):
            owner.process()
        row = _record(owner, key)
        assert observations == [None] and state.adopted.statuses is receipt.statuses
        status = "downloading" if event == "missing" else "moving"
        assert row["view"]["status"] == status and not row["view"]["actions"]
        assert row["transferred_size"] == 2994
        assert row["complete_local_coverage"] is (event != "missing")
        assert children() == previous
        assert revisions and revisions[-1] == (status, "downloading", "downloading")
        if event != "missing":
            assert all(states.count("downloading") <= 2 for states in revisions)
        assert not (final / name).exists() and key in owner._pending_completions
        if event == "on_time":
            assert census.call_count == count + 1 and runtime.status_future is None
            return
        # The due peer poll must still run once, on the ordinary intake path.
        if runtime.status_future is None:
            owner.process()
        following = _completed_poll(runtime.status_future, next_rows)
        assert census.call_count == count + 2
        with patch("controller.lftp_status_intake.accepted_status_poll_deadline",
                   return_value=datetime.now() + timedelta(seconds=5)):
            owner.process()
        assert state.adopted.statuses is following.statuses and runtime.status_future is None
        assert _record(owner, peer.file_id)["transferred_size"] == 60
        assert census.call_count == count + 2
