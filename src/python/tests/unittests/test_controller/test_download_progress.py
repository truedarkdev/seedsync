"""Download histories through the same root renders and records used by the app."""

from datetime import datetime

import pytest

from controller import ModelBuilder
from controller.lftp_status_intake import LftpStatusObservation, LftpStatusState
from controller.model_summary import model_record_visible_state
from lftp import LftpJobStatus
from model import ModelFile
from model.file_record import model_file_record
from system import SystemFile


def source(pair="one", stamp=1, *, folder=False):
    root = SystemFile("item", 1000, folder, mtime_ns=stamp)
    root.path_pair_id = pair
    return root


def report(done, *, pair="one", job=7, total=1000, folder=False, queued=False):
    kind = LftpJobStatus.Type.MIRROR if folder else LftpJobStatus.Type.PGET
    state = LftpJobStatus.State.QUEUED if queued else LftpJobStatus.State.RUNNING
    row = LftpJobStatus(job, kind, state, "item", "")
    row.path_pair_id = pair
    if not queued:
        percent = None if done is None else round(done * 100 / total)
        row.total_transfer_state = LftpJobStatus.TransferState(done, total, percent, 10, 4)
    return row


def records(builder, pair="one"):
    key = ModelFile.build_file_id("item", pair)
    selected = builder.build_active_transfer_roots({key}).model.get_file(key)
    builder.request_rebuild()
    rebuilt = builder.build_model().get_file(key)
    for row in (selected, rebuilt):
        yield model_file_record(row), model_record_visible_state(row)


@pytest.mark.parametrize("route", ["full", "pair", "progressive"])
def test_source_replacement_drops_previous_bytes_only_for_replaced_pair(route):
    builder = ModelBuilder()
    builder.set_remote_files([source(), source("two")])
    builder.set_lftp_statuses([report(800), report(600, pair="two")])
    builder.build_model()
    replacement = source(stamp=2)
    builder.set_lftp_statuses([report(10), report(20, pair="two")])
    if route == "progressive":
        candidate = builder.build_progressive_roots([], [replacement], set())
        assert candidate.get_file(report(10).file_id).transferred_size == 10
        # A speculative scan does not retire the installed revision.
        expected = 800
    elif route == "pair":
        builder.replace_completed_pair_sources_for_full_rebuild("one", None, [replacement], None)
        expected = 10
    else:
        builder.set_remote_files([replacement, source("two")])
        expected = 10
    for pair, size in (("one", expected), ("two", 600)):
        for row, visible in records(builder, pair):
            assert visible == row["state"] == "downloading"
            assert row["transferred_size"] == size


@pytest.mark.parametrize("queued", [True, False])
def test_local_stage_does_not_hide_transfer_while_remote_scan_is_pending(queued):
    builder = ModelBuilder()
    local = SystemFile("item", 50, False, is_staging=True)
    local.path_pair_id = "one"
    builder.set_local_files([local])
    builder.set_lftp_statuses([report(50, queued=queued)])
    for row, visible in records(builder):
        assert row["local_present"] and not row["remote_has_transferable_content"]
        assert row["state"] == ("queued" if queued else "downloading")
        assert visible == row["state"]


def test_rounded_zero_and_missing_measurement_differ_from_raw_subset_reset():
    builder = ModelBuilder()
    builder.set_remote_files([source()])
    for done, total, expected in ((200, 400, 800), (1, 1000, 800), (None, 1000, 800), (0, 400, 0)):
        builder.set_lftp_statuses([report(done, total=total)])
        for row, visible in records(builder):
            assert visible == "downloading"
            assert row["transferred_size"] == expected
            assert row["download_progress"] == expected // 10


def test_resumed_folder_keeps_completed_file_once_across_zero_and_new_job():
    builder = ModelBuilder()
    remote = source(folder=True)
    remote.add_child(SystemFile("done", 300, False, mtime_ns=1))
    remote.add_child(SystemFile("partial", 700, False, mtime_ns=2))
    local = SystemFile("item", 300, True)
    local.path_pair_id = "one"
    local.add_child(SystemFile("done", 300, False, mtime_ns=1))
    local.add_child(SystemFile("partial", 0, False, is_staging=True))
    builder.set_remote_files([remote])
    builder.set_local_files([local])
    for job, done, expected in ((7, 100, 400), (7, 0, 300), (8, 50, 350)):
        builder.set_lftp_statuses([report(done, job=job, total=700, folder=True)])
        for row, visible in records(builder):
            assert visible == "downloading"
            assert row["transferred_size"] == expected
            assert not row["complete_local_coverage"]


@pytest.mark.parametrize("stamp, expected", [(1, 800), (2, 10)])
def test_stop_resume_keeps_only_the_same_source_across_a_scan_gap(stamp, expected):
    builder = ModelBuilder()
    builder.set_remote_files([source()])
    key = report(800).file_id
    builder.set_stopped_files({key})
    builder.set_lftp_statuses([report(800)])
    assert builder.build_model().get_file(key).transferred_size == 800
    builder.set_remote_files([])
    builder.set_lftp_statuses([report(None, queued=True)])
    assert builder.build_model().get_file(key).transferred_size == 800
    builder.set_remote_files([source(stamp=stamp)])
    builder.set_stopped_files(set())
    builder.set_lftp_statuses([report(10)])
    for row, _ in records(builder):
        assert row["transferred_size"] == expected


@pytest.mark.parametrize("replacement", ["new_job", "same_job", "new_attempt"])
def test_late_render_cannot_replace_newer_evidence_for_same_root(replacement):
    builder = ModelBuilder()
    builder.set_remote_files([source()])
    live = builder.build_model()
    roots = live.get_file_ids()
    builder.set_lftp_statuses([report(800)])
    stale = builder.build_active_transfer_roots(roots)
    assert builder.authorize_active_transfer_delta(roots, roots, stale, live)
    if replacement == "new_attempt":
        builder.evict_transfer_progress_for_lifecycle(roots)
    else:
        builder.set_lftp_statuses([report(900, job=8 if replacement == "new_job" else 7)])
    assert not builder.authorize_active_transfer_delta(roots, roots, stale, live)
    assert builder.has_changes()


def test_peer_lifecycle_does_not_cancel_an_unrelated_render():
    builder = ModelBuilder()
    builder.set_remote_files([source(), source("two")])
    live = builder.build_model()
    running = report(30)
    builder.set_lftp_statuses([running])
    selected = {running.file_id}
    prepared = builder.build_active_transfer_roots(selected)
    builder.evict_transfer_progress_for_lifecycle({report(0, pair="two").file_id})
    assert builder.authorize_active_transfer_delta(live.get_file_ids(), selected, prepared, live)


def test_late_poll_with_reused_job_number_cannot_overwrite_current_attempt():
    polls = LftpStatusState()
    current = report(10)
    polls.consume(LftpStatusObservation("healthy", [current], True, datetime.now()), 2, current_epoch=2)
    stale = polls.consume(LftpStatusObservation("healthy", [report(900)], True, datetime.now()), 1, current_epoch=2)
    assert not stale.fresh
    assert stale.rows == [current]
    builder = ModelBuilder()
    builder.set_remote_files([source()])
    builder.set_lftp_statuses(stale.rows)
    for row, _ in records(builder):
        assert row["transferred_size"] == 10


def test_replaced_folder_members_do_not_inherit_same_size_progress():
    def folder(leaf):
        directory = source(folder=True)
        directory.add_child(SystemFile(leaf, 1000, False, mtime_ns=1))
        return directory

    builder = ModelBuilder()
    builder.set_remote_files([folder("first")])
    builder.set_lftp_statuses([report(800, folder=True)])
    builder.build_model()
    builder.set_lftp_statuses([report(10, folder=True)])
    builder.set_remote_files([folder("second")])
    for row, _ in records(builder):
        assert row["transferred_size"] == 10


def test_duplicate_jobs_cannot_lend_counters_to_a_peer_or_pick_a_winner():
    builder = ModelBuilder()
    builder.set_remote_files([source(), source("two")])
    builder.set_lftp_statuses([report(800), report(600, pair="two")])
    builder.build_model()
    builder.set_lftp_statuses([report(10), report(900, job=8), report(700, pair="two")])
    for row, _ in records(builder):
        assert row["transferred_size"] in (None, 0)
    for row, _ in records(builder, "two"):
        assert row["transferred_size"] == 700


@pytest.mark.parametrize("route", ["full", "pair", "progressive"])
def test_cached_engine_measurement_cannot_repopulate_a_replaced_source(route):
    builder = ModelBuilder()
    builder.set_remote_files([source()])
    sample = report(800)
    builder.set_lftp_statuses([sample])
    assert builder.build_model().get_file(sample.file_id).transferred_size == 800
    incoming = source(stamp=2)
    if route == "progressive":
        preview = builder.build_progressive_roots([], [incoming], set())
        assert preview.get_file(sample.file_id).transferred_size is None
        assert builder.build_model().get_file(sample.file_id).transferred_size == 800
        return
    if route == "pair":
        builder.replace_completed_pair_sources_for_full_rebuild("one", None, [incoming], None)
    else:
        builder.set_remote_files([incoming])
    for _ in range(2):
        for row, visible in records(builder):
            assert visible == "downloading"
            assert row["transferred_size"] is None
            assert row["downloading_speed"] is None
        builder.set_lftp_statuses([sample])
    builder.set_lftp_statuses([report(10)])
    for row, _ in records(builder):
        assert row["transferred_size"] == 10
    assert sample.total_transfer_state.size_local == 800


def test_replacing_active_peer_keeps_independent_render_and_pending_peer_change():
    builder = ModelBuilder()
    builder.set_remote_files([source(), source("two")])
    peer = report(500, pair="two")
    builder.set_lftp_statuses([peer])
    live = builder.build_model()
    current = report(200)
    builder.set_lftp_statuses([current, peer])
    roots = {current.file_id}
    prepared = builder.build_active_transfer_roots(roots)
    assert builder.authorize_active_transfer_delta(live.get_file_ids(), roots, prepared, live)
    builder.evict_transfer_progress_for_lifecycle({peer.file_id})
    assert builder.authorize_active_transfer_delta(live.get_file_ids(), roots, prepared, live)
    live.update_file(prepared.model.get_file(current.file_id))
    builder.adopt_active_transfer_delta(live, roots, prepared)
    assert builder.has_changes()
    assert live.get_file(current.file_id).transferred_size == 200


def item_folder(stamp=1):
    root = source(folder=True)
    root.add_child(SystemFile("leaf", 1000, False, mtime_ns=stamp))
    return root


def child_report(done):
    row = LftpJobStatus(7, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "item/leaf", "")
    row.path_pair_id = "one"
    row.total_transfer_state = LftpJobStatus.TransferState(done, 1000, done // 10, 10, 4)
    return row


def test_independent_child_keeps_its_own_floor_only_until_its_source_changes():
    builder = ModelBuilder()
    builder.set_remote_files([item_folder()])
    child = child_report(800)
    builder.set_lftp_statuses([child])
    builder.set_current_child_ownership({child.file_id})
    key = ModelFile.build_file_id("item", "one")

    def count(model):
        return next(model.get_file(key).iter_children()).transferred_size

    assert count(builder.build_model()) == 800
    builder.set_lftp_statuses([child_report(100)])
    assert count(builder.build_active_transfer_roots({key}).model) == 800
    assert count(builder.build_model()) == 800
    builder.set_remote_files([item_folder(stamp=2)])
    assert count(builder.build_model()) is None
    builder.set_lftp_statuses([child_report(10)])
    assert count(builder.build_model()) == 10


@pytest.mark.parametrize("stamp, expected", [(1, 800), (2, 10)])
def test_folder_revision_survives_missing_scan_without_confusing_equal_totals(stamp, expected):
    builder = ModelBuilder()
    builder.set_remote_files([item_folder()])
    sample = report(800, folder=True)
    builder.set_lftp_statuses([sample])
    builder.set_stopped_files({sample.file_id})
    assert builder.build_model().get_file(sample.file_id).transferred_size == 800
    builder.set_remote_files([])
    builder.set_lftp_statuses([report(None, folder=True, queued=True)])
    builder.build_model()
    builder.set_remote_files([item_folder(stamp)])
    builder.set_stopped_files(set())
    builder.set_lftp_statuses([report(10, folder=True)])
    for row, _ in records(builder):
        assert row["transferred_size"] == expected


@pytest.mark.parametrize("job", [7, 8])
def test_verified_resume_rebinds_measurement_after_previous_attempt(job):
    builder = ModelBuilder()
    folder = item_folder()
    builder.set_remote_files([folder])
    old = report(800, folder=True)
    key = old.file_id
    builder.set_lftp_statuses([old])
    assert builder.build_model().get_file(key).transferred_size == 800
    builder.evict_transfer_progress_for_lifecycle({key})
    builder.set_lftp_statuses([old])
    for row, _ in records(builder):
        assert row["transferred_size"] is None

    # Only the recovered checkpoint belongs to this attempt.
    builder.set_startup_folder_progress(key, folder, "verified", 300)
    resumed = report(50, job=job, folder=True)
    builder.confirm_startup_folder_progress(key, resumed)
    builder.set_lftp_statuses([resumed])
    for row, _ in records(builder):
        assert row["transferred_size"] == 350
    assert builder.recent_live_transfer_snapshot_identities({key}) == {key: (job, "mirror")}
