"""Observe a running mirror through a real Local manifest and its successor."""

import os
import sys

import pytest

from controller.lftp_status_intake import PendingMeasurement
from controller.mirror_refresh import MirrorRefresh
from controller.model_builder import ModelBuilder
from controller.scan.contract import ScannerResult
from controller.scan.progressive import _ProgressiveScanAccumulator
from controller.stop_command import plan_stop, StopRefusal
from lftp import LftpJobStatus
from model import ModelFile
from system import SystemFile
from tests.unittests.test_controller.test_mixed_folder_handoff import _observe, _record
from tests.unittests.test_controller.test_scan.test_partial_coverage import _controller, _during_local_scan


STAMP = 1_700_000_000_000_000_000
KEY = ModelFile.build_file_id("split", "one")
CHILD = ModelFile.build_file_id("split/a", "one")


def _mirror(job=1):
    running = LftpJobStatus(job, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "split", "")
    running.path_pair_id = "one"
    running.add_active_file_transfer_state("d", LftpJobStatus.TransferState(78, 96, 81, 5, 4))
    running.total_transfer_state = LftpJobStatus.TransferState(270, 288, 94, 5, 4)
    return running


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Linux scanner")
@pytest.mark.parametrize("event", ["unchanged", "missing", "changed", "replacement", "new_job"])
def test_mirror_refresh_does_not_queue_completed_siblings(tmp_path, event):
    with _controller(tmp_path, tmp_path / "final") as (owner, scan):
        owner._Controller__explicit_staging_path_configured = True
        final = tmp_path / "final" / "one" / "split"
        stage = tmp_path / "one" / "stage" / "split"
        remote = tmp_path / "one" / "remote" / "split"
        for root in (final, stage, remote):
            root.mkdir()
        (final.parent / "a-hold").mkdir()
        _observe(owner, KEY)
        for i, name in enumerate("abcd"):
            data = name.encode() * ((i + 3) * 16)
            (remote / name).write_bytes(data)
            os.utime(remote / name, ns=(STAMP + 123456789,) * 2)
            if name != "d":
                (final / name).write_bytes(data)
                os.utime(final / name, ns=(STAMP,) * 2)
        (stage / "d").write_bytes(b"d" * 25)
        backend = owner._Controller__lftp
        backend.status.return_value = [_mirror()]
        owner._lftp_status.next_poll_at = None
        builder = owner._Controller__model_builder
        scanner = owner._Controller__local_scan_process
        for _ in range(2):
            owner._Controller__active_scanner.set_active_files([("split", "one", "one")])
            scan()
        # Seed the same settled journal markers a child placement publishes.
        for name in "abc":
            child = ModelFile.build_file_id("split/" + name, "one")
            owner._Controller__persist.downloaded_file_names.add(child)
            owner._Controller__persist.final_move_succeeded_file_names.add(child)
            owner._final_moves.published.add(child)
        owner._Controller__updater.sync_persist_to_all_builders()

        def page():
            return {r["name"]: r for r in owner.get_model_page("one", 20, parent_file_id=KEY)["records"]}

        def refresh():
            builder.request_rebuild()
            owner.process()

        def check_completed():
            records = page()
            for name, size in zip("abc", (48, 64, 80)):
                row = records[name]
                assert row["final_move_succeeded"] and row["view"]["visible_status"] == "downloaded"
                assert row["local_size"] == row["transferred_size"] == size
                assert "stop" not in row["view"]["actions"]
                target = owner.command_targets.resolve(row["file_id"])
                assert plan_stop(target, pending_dispatch=False, deferred_queue=False, pending_completion=False,
                                 retry_stopped=False, active_scan_ready=True, deletion_pending=pytest.fail,
                                 idle_proven=pytest.fail, saved_startup=pytest.fail) == StopRefusal.NOT_ACTIVE
            assert records["d"]["view"]["visible_status"] == "downloading"
            row = _record(owner, KEY)
            assert row["local_size"] == 217 and not row["complete_local_coverage"]
            assert not builder.has_complete_local_coverage(KEY)

        refresh()
        check_completed()
        previous = builder.get_local_source_root(KEY)
        with _during_local_scan(scanner, "a-hold"):
            refresh()
            assert "one" in builder.unknown_local_path_pair_ids_snapshot()
            assert not builder.has_current_local_root_scan_proof(KEY, scanner.session_token, scanner.generation)
            for _ in range(2):
                refresh()
                assert builder.get_local_source_root(KEY) is previous
                check_completed()
            if event == "missing":
                (final / "a").unlink()
            elif event == "changed":
                os.utime(final / "a", ns=(STAMP + 2_000_000_000,) * 2)
            elif event == "replacement":
                (stage / "a").write_bytes(b"new")
                owner._Controller__active_scan_process.run_loop()
                refresh()
                assert page()["a"]["local_size"] == 3
            elif event == "new_job":
                backend.status.return_value = [_mirror(2)]
                owner._lftp_status.next_poll_at = None
                refresh()
                assert page()["a"]["local_size"] is None
        owner.process()
        if event == "unchanged":
            check_completed()
        for _ in range(2):
            refresh()
            if event == "unchanged":
                check_completed()
        if event in ("missing", "changed"):
            assert page()["a"]["view"]["visible_status"] != "downloaded"
        assert not backend.queue.called


@pytest.mark.parametrize("event", [
    "healthy", "session", "epoch", "other_job", "child_epoch", "failed", "absent", "new_source", "fence",
    "live", "stopped", "unmarked", "wrong_time", "sidecar", "shadow", "other_pair",
])
def test_refresh_requires_unchanged_observation_and_unshadowed_final(event):
    from datetime import datetime

    def root():
        result = SystemFile("split", 48, True)
        result.path_pair_id = "one"
        return result

    scans = _ProgressiveScanAccumulator(retain_remote_fingerprints=False)
    scans.set_session_token("local")
    local, remote, active = root(), root(), root()
    active.is_staging = True
    leaf = SystemFile("a", 48, mtime_ns=STAMP)
    local.add_child(leaf)
    remote.add_child(SystemFile("a", 48, mtime_ns=STAMP + (2_000_000_000 if event == "wrong_time" else 123)))
    now = datetime.now()

    def observation(generation, files, **kwargs):
        return ScannerResult(now, files, generation=generation, session_token="local", is_progress=True,
                             scanned_path_pair_ids={"one"}, **kwargs)

    scans.apply([observation(1, [local], is_full_snapshot=True, completed_path_pair_ids={"one"},
                             full_snapshot_path_pair_ids={"one"})])
    jobs = {KEY: _mirror()}

    def sync(state, session="local", epoch=0):
        return state.sync({KEY: active}, jobs, lambda _: local, session, {"one"}, {KEY: epoch}, scans.standing_directory, {"one"}, {})

    state = sync(MirrorRefresh())
    assert KEY in state.bound and not state.refreshing
    scans.apply([observation(2, [], is_scan_final=False)])
    if event == "child_epoch":
        state = state.revoke({CHILD})
    if event == "other_job":
        jobs[KEY] = _mirror(2)
    if event == "failed":
        scans.apply([observation(2, [], failed=True, unknown_path_pair_ids={"one"}),
                     observation(3, [], is_scan_final=False)])
    if event == "absent":
        scans.apply([observation(2, [], is_full_snapshot=True, completed_path_pair_ids={"one"},
                                 full_snapshot_path_pair_ids={"one"})])
    if event == "new_source":
        scans.apply([observation(2, [local.copy([])], is_scan_final=False)])
    if event == "fence":
        scans.begin_root_invalidation("one", "split", 2)
    if event == "live":
        jobs[KEY].add_active_file_transfer_state("a", LftpJobStatus.TransferState(1, 48, 2, 1, 1))
    if event == "sidecar":
        leaf.status_sidecar_ready = True
    if event == "shadow":
        active.add_child(SystemFile("a", 1, is_staging=True))
    if event == "other_pair":
        remote.path_pair_id = "other"
    state = sync(state, "new" if event == "session" else "local", int(event == "epoch"))
    selected = state.project(KEY, remote, local, active, jobs, {CHILD}, set() if event == "unmarked" else {CHILD},
                             {CHILD} if event == "stopped" else set())
    if event == "healthy":
        assert selected.scan_incomplete and list(selected.iter_children()) == [leaf]
    else:
        assert selected is None


@pytest.mark.parametrize("placeholder", [True, False])
def test_revoked_mirror_cannot_rebind_the_old_job_on_later_turns(placeholder):
    root = SystemFile("split", 48, True)
    root.path_pair_id = "one"
    status = _mirror()
    jobs = {KEY: PendingMeasurement(status) if placeholder else status}
    revoked = {} if placeholder else {KEY: (status.id, status.type.value)}
    state = MirrorRefresh()
    for waiting in (False, False, True):
        state = state.sync({KEY: root}, jobs, lambda _: root, "local", {"one"}, {KEY: 1},
                           lambda _: (root, waiting), {"one"}, revoked)
        assert not state.bound and not state.refreshing


@pytest.mark.parametrize("operation", ["queue", "stop"])
def test_mirror_refresh_requires_new_job_after_lifecycle_replacement(operation):
    builder = ModelBuilder()
    root = SystemFile("split", 48, True)
    root.path_pair_id = "one"
    builder.set_remote_files([root.copy()])
    builder.set_local_files([root])
    builder.set_active_files([root.copy()])
    builder.set_lftp_statuses([_mirror()])

    def sync(epoch, waiting=False):
        builder.sync_mirror_refresh("local", {"one"}, {KEY: epoch}, lambda _: (root, waiting))
        return builder._ModelBuilder__mirror_refresh

    assert KEY in sync(0).bound
    if operation == "stop":
        builder.transition_folder_progress(KEY, True)
    else:
        builder.evict_transfer_progress_for_lifecycle({KEY})
    assert isinstance(builder.get_lftp_status(KEY), PendingMeasurement)
    for _ in range(2):
        assert KEY not in sync(1).bound
    builder.set_lftp_statuses([_mirror()])
    assert not isinstance(builder.get_lftp_status(KEY), PendingMeasurement)
    for _ in range(2):
        assert KEY not in sync(1).bound
    builder.set_lftp_statuses([_mirror(2)])
    assert sync(1).bound[KEY].job == 2
