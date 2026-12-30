"""A retired mirror can own staged children after the scan wait ends."""

import json
import os
import shutil
import sys
from contextlib import ExitStack
from datetime import datetime
from unittest.mock import patch

import pytest

from common.breadcrumb_trace import BreadcrumbTraceCollector, is_critical_breadcrumb, opaque_trace_correlation
from controller import Controller
from controller.command_cleanup import DeleteCommand
from controller.pending_folder import retain_queued_measurement
from controller.update_scans import FolderPublication
from lftp import LftpJobStatus
from model import ActiveProgressOverlay, ModelFile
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
    "zero", "mode", "dir_mode", "late_poll", "late_equal",
])
def test_retired_mirror_children(tmp_path, event):
    _exercise_retirement(tmp_path, event)


def _exercise_retirement(tmp_path, event, trace=None):
    with _default_mirror_controller(tmp_path, trace) as (owner, remote, stage, final, active, local, sources, poll, _):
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
            if event == "late_equal":
                job.path_pair_name = "one"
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
                "size=1000\n0.pos={}\n".format(66 if name == "c" and event != "zero" else 0))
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
        if event in ("mode", "dir_mode"):
            path = stage / folder / "a" if event == "mode" else stage / folder
            os.chmod(path, (path.stat().st_mode & 0o777) ^ 0o040)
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
            for i in range(3):
                if event.startswith("late_") and i == 0:
                    # The accepted poll can expire between building and
                    # installing the delta. The next actual poll renews it.
                    observe = FolderPublication.retired_children

                    def expire(folders, row, **kwargs):
                        if row.file_id == key:
                            owner._lftp_status.expires_at = datetime.min
                        return observe(folders, row, **kwargs)

                    with patch.object(FolderPublication, "retired_children", expire):
                        poll([peer, successor])
                else:
                    poll([peer, successor])
                samples.append(children())
                if event in ("rerender", "late_poll", "late_equal"):
                    builder.request_rebuild()
            assert key in pending and key not in pending.folders and pending.folders.mirror(key) is not None
            if event in ("modified", "sidecar", "malformed", "sparse", "temporary", "swapped"):
                assert all(page["b"]["view"]["percent"] != 100 for page in [preview, *samples])
                return
            assert _record(owner, key)["view"]["status"] == "moving"
            assert preview["b"]["view"]["percent"] == 99 and preview["c"]["view"]["percent"] == 68
            assert all((stage / folder / n).is_file() and not (final / folder / n).exists() for n in "abc")
            assert stale["file_id"] == samples[-1]["b"]["file_id"]
            if event == "zero":
                assert preview["b"]["file_id"] == previous["b"]["file_id"]
                assert preview["b"]["transferred_size"] == previous["b"]["transferred_size"]
                assert preview["b"]["state"] == "downloading" and preview["b"]["download_progress"] is None
            if event in ("mode", "dir_mode"):
                assert all(page["b"]["state"] == "downloading" for page in samples)
                _refuse_pending(owner, stale["file_id"])
                return
            if event.startswith("late_"):
                assert samples[0]["b"]["state"] == "downloading"
            for page in samples[int(event.startswith("late_")):]:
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


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Stage identity")
@pytest.mark.parametrize("event", ["same", "replacement", "expired"])
def test_retired_partial_mirror_adopts_only_independently_verified_children(tmp_path, event):
    with _default_mirror_controller(tmp_path) as (owner, remote, stage, final, active, local, sources, poll, _):
        owner._Controller__context.performance_diagnostics = None
        name = "folder"
        peer = _running(2, 60)
        (remote / peer.name).write_bytes(b"y" * 100)
        (remote / name).mkdir()
        for child in "abc":
            path = remote / name / child
            path.write_bytes(b"x" * 1000)
            os.utime(path, (1_700_000_000,) * 2)

        def mirror(names, amount):
            job = LftpJobStatus(1, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, name, "")
            job.path_pair_id = "one"
            total = amount + 1974
            job.total_transfer_state = LftpJobStatus.TransferState(total, 3000, total // 30, 8, 1)
            for child in names:
                n = {"a": amount, "b": 985, "c": 989}[child]
                job.add_active_file_transfer_state(child, LftpJobStatus.TransferState(n, 1000, n // 10, 8, 1))
            return job

        key = mirror("", 0).file_id

        def children():
            return owner.get_model_page("one", 10, parent_file_id=key)["records"]

        def finish(child):
            (stage / name / (child + ".lftp.lftp-pget-status")).unlink()
            (stage / name / (child + ".lftp")).rename(stage / name / child)

        for process in active, local, sources:
            process._ScannerProcess__run_inline_scan()
        poll([])
        poll([mirror("abc", 600), peer])
        (stage / name).mkdir()
        for child in "abc":
            shutil.copy2(remote / name / child, stage / name / (child + ".lftp"))
            (stage / name / (child + ".lftp.lftp-pget-status")).write_text("size=1000\n0.pos=138\n")
        (stage / (peer.name + ".lftp")).write_bytes(b"y" * 60)
        (stage / (peer.name + ".lftp.lftp-pget-status")).write_text("size=100\n0.pos=60\n")
        active._ScannerProcess__run_inline_scan()
        builder = owner._Controller__model_builder
        builder.request_rebuild()
        poll([mirror("abc", 780), peer])
        assert all(row["state"] == "downloading" for row in children())
        for child in "bc":
            finish(child)
        builder.request_rebuild()
        poll([mirror("a", 840), peer])
        running = children()
        assert [row["state"] for row in running] == ["downloading", "queued", "queued"]
        assert [row["view"]["percent"] for row in running[1:]] == [99, 99]
        assert all(row["view"]["actions"] == ["stop"] for row in running)
        target = running[1]["file_id"]
        poll([mirror("a", 995), peer])
        finish("a")
        defer = Controller.MoveFromStagingResult.DEFERRED
        with ExitStack() as stack, patch.object(owner, "_finalize_staging_child", return_value=defer), \
                patch.object(owner, "_Controller__move_from_staging", return_value=defer):
            poll([peer])
            old = children()
            assert [row["transferred_size"] for row in old] == [995, 985, 989]
            assert all(not row["view"]["actions"] and row["local_size"] == 138 for row in old)
            assert key in owner._pending_completions
            for row in old:
                _refuse_pending(owner, row["file_id"])
            if event == "replacement":
                (stage / name / "b").rename(tmp_path / "displaced")
                shutil.copy2(remote / name / "b", stage / name / "b")
            if event == "expired":
                stack.enter_context(patch("controller.pending_folder.monotonic", return_value=float("inf")))
            for process in active, local:
                process._ScannerProcess__run_inline_scan()
            seen = False
            for count in range(61, 65):
                peer = _running(2, count)
                poll([peer])
                assert _record(owner, peer.file_id)["transferred_size"] == count
                root = _record(owner, key)
                if root["view"]["status"] != "moving":
                    assert not seen
                    continue
                seen = True
                assert not root["view"]["actions"] and root["transferred_size"] == 2969
                rows = children()
                for row in rows:
                    _refuse_pending(owner, row["file_id"])
                _remote(owner, key, False)
                if event == "same":
                    for row in rows:
                        assert row["view"]["status"] == "downloaded" and row["view"]["percent"] == 100
                        assert row["complete_local_coverage"] and row["local_size"] == 1000
                        assert not row["final_move_succeeded"] and row["downloaded_timestamp"] is None
                        assert row["view"]["actions"] == ["extract", "delete_local", "delete_remote", "validate"]
                else:
                    assert rows[1]["view"]["percent"] == 99 and not rows[1]["view"]["actions"]
            assert seen and not (final / name).exists()
        if event == "same":
            (stage / name).rename(final / name)
            for process in active, local:
                process._ScannerProcess__run_inline_scan()
            for _ in range(3):
                poll([peer])
            assert _record(owner, key)["view"]["status"] == "downloaded"
            assert all(row["view"]["status"] == "downloaded" and "delete_remote" in row["view"]["actions"]
                       for row in children())
            _remote(owner, target, True)


_MESSAGE = "completion_mirror_children"


@pytest.mark.parametrize("change", ["stop", "prior_stop", "remote", "local", "measurement", "pair", "active", "custody"])
def test_preview_does_not_inherit_a_changed_child_measurement(change):
    root = ModelFile("folder", True)
    root.path_pair_id = "one"
    prior = ModelFile("payload", False)
    prior.path_pair_id = "one"
    root.add_child(prior)
    prior.state = ModelFile.State.QUEUED
    prior.remote_size, prior.local_size, prior.transferred_size = 1000, 0, 989
    row = root.detached_snapshot()
    child = next(row.iter_children())
    child.state = ModelFile.State.DOWNLOADING
    child.download_progress = 98
    if change == "stop":
        child.explicitly_stopped = True
    elif change == "prior_stop":
        prior.explicitly_stopped = True
    elif change == "remote":
        child.remote_modified_timestamp = datetime(2026, 1, 1)
    elif change == "local":
        child.local_created_timestamp = datetime(2026, 1, 1)
    elif change == "measurement":
        child.transferred_size = 988
    elif change == "pair":
        child.path_pair_id = "other"
    elif change == "active":
        prior.state = ModelFile.State.DOWNLOADING
    name = "other" if change == "custody" else prior.name
    retain_queued_measurement(root, row, (((name,), ()),))
    assert child.download_progress == 98


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Stage identity")
@pytest.mark.parametrize("event,decision", [
    ("zero", "credited"), ("plain", "no_matching_measurement"), ("sparse", "unverified_payload"),
    ("modified", "active_metadata"), ("swapped", "directory_identity"), ("mode", "child_attributes"),
    ("dir_mode", "directory_attributes"), ("late_poll", "census_unavailable"),
])
def test_child_receipt_trace(tmp_path, event, decision):
    spool = tmp_path / "trace"
    trace = BreadcrumbTraceCollector(
        lambda: True, durable_enabled=True, durable_path=str(spool),
        policy={"default": "off", "rules": {"completion.gate": "info"}},
    )
    try:
        _exercise_retirement(tmp_path, event, trace)
        assert trace.flush_durable(2)
        corr = "completion:" + opaque_trace_correlation(ModelFile.build_file_id("folder", "one"))
        memory = [e for e in trace.query_events(category="completion.gate", corr_id=corr)["events"]
                  if e["message"] == _MESSAGE]
    finally:
        trace.close()
    durable = [json.loads(line) for line in (spool / "breadcrumbs.jsonl").read_text().splitlines()]
    events = [e for e in durable if e.get("message") == _MESSAGE]
    assert events and [(e["version"], e["details"]) for e in events] == [
        (e["version"], e["details"]) for e in memory
    ]
    assert [e["details"]["decision"] for e in events] == (
        [decision, "credited"] if event == "late_poll" else [decision]
    )
    assert is_critical_breadcrumb("model_updater", _MESSAGE, category="completion.gate")
    for entry in events:
        details = entry["details"]
        assert details["schema"] == "completion_mirror_children.v1"
        assert entry["corr_id"] == corr and details["retired_job_correlation"] == opaque_trace_correlation("1:mirror")
        assert entry["flow_id"] == details["poll_correlation"]
        assert 0 < details["scope_version_before"] <= details["model_version_before"]
        assert details["has_custody"] is True
        assert type(details["stage_adopted"]) is bool
        assert "folder" not in json.dumps(entry) and str(tmp_path) not in json.dumps(entry)


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Stage identity")
@pytest.mark.parametrize("enabled", [False, True])
def test_child_receipt_is_independent_of_trace(tmp_path, enabled):
    trace = BreadcrumbTraceCollector(lambda: enabled, policy={"default": "info" if enabled else "off"})
    attempts = []
    record = trace.record

    def fail(source, message, *args, **kwargs):
        if message == _MESSAGE:
            attempts.append(message)
            raise RuntimeError("trace write refused")
        return record(source, message, *args, **kwargs)

    try:
        with patch.object(trace, "record", fail):
            _exercise_retirement(tmp_path, "zero", trace)
        assert bool(attempts) is enabled
    finally:
        trace.close()
