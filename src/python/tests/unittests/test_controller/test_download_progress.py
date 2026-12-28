"""Download histories through the same root renders and records used by the app."""

from datetime import datetime

import pytest

from controller import ModelBuilder
from controller.lftp_status_intake import LftpStatusObservation, LftpStatusState
from controller.model_summary import model_record_visible_state
from lftp import LftpJobStatus
from model import ModelFile
from model.transfer import TransferCounters, TransferKind, TransferStatus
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


@pytest.mark.parametrize("folder", [True, False])
@pytest.mark.parametrize("measured", [True, False])
def test_engines_agree_on_whole_source_history_through_counter_and_root_publications(folder, measured):
    builder = ModelBuilder()
    builder.set_remote_files([item_folder() if folder else source()])
    builder.build_model()
    for done, expected in ((None, None), (0, 0), (1, 1), (600, 600), (None, 600), (700, 700), (1200, 1000)):
        if measured:
            kind = TransferKind.MEASURED_FOLDER if folder else TransferKind.MEASURED_FILE
            row = TransferStatus(7, kind, TransferStatus.State.RUNNING, "item")
            row.path_pair_id = "one"
            row.total_transfer_state = TransferCounters(done, None, None, None, None)
        else:
            row = report(done, folder=folder)
            if done is not None and done > 1000:
                row.total_transfer_state = TransferCounters(done, 1000, 100, 10, 4)
        builder.set_lftp_statuses([row])
        fast = builder.build_read_only_lftp_root_counter_overlays({row.file_id})
        if expected is not None:
            assert fast[row.file_id].transferred_size == expected
        for record, visible in records(builder):
            assert visible == "downloading"
            assert record["transferred_size"] == expected
            if measured:
                assert record["downloading_speed"] is None
                assert record["eta"] is None


def test_child_activity_changes_only_the_parent_label_and_never_grants_stop():
    root = ModelFile("folder", True)
    root.remote_size = 200
    root.remote_present = root.remote_has_transferable_content = True
    root.local_present = True
    root.local_size = root.transferred_size = 1
    root.is_stoppable = True
    before = model_file_record(root)["view"]
    root.current_child_active = True
    after = model_file_record(root)["view"]
    assert before["visible_status"] == "stopped"
    assert after["visible_status"] == model_record_visible_state(root) == "downloading"
    assert before["actions"] == after["actions"]
    assert "stop" not in after["actions"]
    assert root.state == ModelFile.State.DEFAULT


@pytest.mark.parametrize("remote", [source(), item_folder()], ids=["file", "folder"])
def test_remote_only_rows_start_at_zero_without_creating_transfer_counters(remote):
    builder = ModelBuilder()
    builder.set_remote_files([remote])
    root = builder.build_model().get_file(ModelFile.build_file_id("item", "one"))
    row = model_file_record(root)
    assert row["remote_has_transferable_content"] and not row["local_present"]
    assert row["transferred_size"] is row["download_progress"] is None
    view = row["view"]
    assert view["visible_status"] == "default"
    assert (view["transferred"], view["total"], view["percent"]) == (0, 1000, 0)
    assert view["actions"] == ["queue", "delete_remote"]


def test_remote_only_zero_does_not_replace_missing_or_retained_progress():
    root = ModelFile("folder", True)
    root.remote_size = 1000
    for state in (ModelFile.State.QUEUED, ModelFile.State.DOWNLOADING):
        root.state = state
        view = model_file_record(root)["view"]
        assert view["transferred"] is view["percent"] is None
    root.state = ModelFile.State.DEFAULT
    root.current_child_active = True
    view = model_file_record(root)["view"]
    assert view["visible_status"] == "downloading"
    assert view["transferred"] is view["percent"] is None
    root.current_child_active = False
    root.explicitly_stopped = True
    view = model_file_record(root)["view"]
    assert view["visible_status"] == "stopped"
    assert view["transferred"] is view["percent"] is None
    root.transferred_size = 300
    view = model_file_record(root)["view"]
    assert (view["visible_status"], view["transferred"], view["percent"]) == ("stopped", 300, 30)


def test_unknown_active_bytes_do_not_use_local_apparent_length():
    root = ModelFile("item", False)
    root.state = ModelFile.State.DOWNLOADING
    root.remote_size = root.local_size = 1000
    root.local_present = root.remote_present = root.remote_has_transferable_content = True
    view = model_file_record(root)["view"]
    assert view["transferred"] is view["percent"] is None
    root.download_progress = 43
    view = model_file_record(root)["view"]
    assert view["transferred"] is None and view["percent"] == 43
    root.download_progress = None
    root.state = ModelFile.State.DEFAULT
    idle = model_file_record(root)["view"]
    assert idle["visible_status"] == "default"
    assert idle["transferred"] is idle["percent"] is None
    root.state = ModelFile.State.DOWNLOADING
    root.transferred_size = 0
    view = model_file_record(root)["view"]
    assert view["transferred"] == view["percent"] == 0
    assert "delete_local" not in view["actions"]


def test_local_only_and_active_unknown_or_zero_totals_are_distinct():
    row = ModelFile("item", False)
    row.local_present = True
    row.local_size = 700
    view = model_file_record(row)["view"]
    assert view["visible_status"] == "local_only"
    assert (view["total"], view["transferred"], view["percent"]) == (700, 700, 100)
    row.state = ModelFile.State.DOWNLOADING
    row.transferred_size = 20
    view = model_file_record(row)["view"]
    assert view["visible_status"] == "downloading"
    assert view["total"] is None and view["transferred"] == 20
    row.remote_size = 0
    view = model_file_record(row)["view"]
    assert view["total"] == view["transferred"] == 0
    assert view["visible_status"] == "downloading"


def test_explicit_folder_stop_freezes_published_bytes_then_rebinds_only_verified_resume(tmp_path):
    from .test_private_copy_controller_isolation import _fixture_controller

    controller = _fixture_controller(tmp_path)
    builder = controller._Controller__model_builder
    root = item_folder()
    peer = source("two")
    stage = SystemFile("item", 0, True, is_staging=True)
    stage.path_pair_id = "one"
    builder.set_remote_files([root, peer])
    builder.set_active_files([stage])
    running = report(550, folder=True)
    key = running.file_id
    other = report(350, pair="two")
    builder.set_lftp_statuses([running, other])
    controller._Controller__model = builder.build_model()
    assert controller._Controller__model.published_file(key).transferred_size == 550
    try:
        controller.transfer_lifecycle.advance(key, explicit_stop=True)
        builder.set_stopped_files({key})
        for rows in ([other], [report(750, folder=True), other], [other]):
            builder.set_lftp_statuses(rows)
            builder.request_rebuild()
            stopped = builder.build_model().get_file(key)
            assert stopped.explicitly_stopped
            assert stopped.transferred_size == 550
            assert stopped.downloading_speed is stopped.eta is None
            assert model_file_record(stopped)["view"]["visible_status"] == "stopped"
        controller.transfer_lifecycle.advance(key, queued_file=stopped)
        builder.set_stopped_files(set())
        builder.set_lftp_statuses([report(None, job=-8, queued=True, folder=True), other])
        assert builder.build_model().get_file(key).transferred_size == 550
        builder.set_startup_folder_progress(key, root, "verified", 570)
        resumed = report(340, job=8, folder=True)
        builder.confirm_startup_folder_progress(key, resumed)
        builder.set_lftp_statuses([resumed, other])
        for record, visible in records(builder):
            assert visible == "downloading"
            assert record["transferred_size"] == 910
        assert builder.build_model().get_file(other.file_id).transferred_size == 350
        builder.set_remote_files([item_folder(stamp=99), peer])
        assert builder.build_model().get_file(key).transferred_size == 0  # empty Stage, no inherited bytes
    finally:
        controller.exit()


@pytest.mark.parametrize("change", ["none", "sparse", "replacement", "source", "sequence"])
def test_folder_resume_worker_credits_only_a_current_verified_prefix(tmp_path, change):
    from types import SimpleNamespace
    from threading import Event
    from unittest.mock import Mock
    from controller.controller_persist import FolderIntentWrite
    from controller.folder_commands import FolderWriteAuthority, FolderWriteScheduling
    from controller.folder_write_lifecycle import FolderWrites
    from controller.queue_admission import QueueStagingAuthority
    from controller.queue_dispatch import FolderQueueAuthority, QueueLaunch
    from controller.queue_dispatch_registry import PendingQueueDispatch, QueueDispatchRegistry
    from controller.owner_decisions import OwnerDecisions
    from controller.startup_resume import SavedFolderSource

    final, stage = tmp_path / "final", tmp_path / "stage"
    final.mkdir()
    folder = stage / "item"
    folder.mkdir(parents=True)
    file = folder / "leaf.lftp"
    if change == "sparse":
        with file.open("wb") as stream:
            stream.truncate(570)
    else:
        file.write_bytes(b"x" * 570)
    root = item_folder()
    key = ModelFile.build_file_id("item", "one")
    binding = SavedFolderSource(key, "item", root, "/source", str(stage), str(final), ("test", True), "", True)
    identity = binding.identity_for_current_roots()
    edit = FolderIntentWrite(key, identity)
    pending = QueueDispatchRegistry()
    dispatch = PendingQueueDispatch(0, "item", "one", True, pending.next_sequence(key))
    assert pending.reserve(key, dispatch)
    dispatch.folder_queue_authority = FolderQueueAuthority(binding, "one", edit, ([], []), False)
    dispatch.stopped_source = root if change != "source" else item_folder(stamp=2)
    launch = QueueLaunch(Mock(), Mock(), dispatch, Mock(), Mock(), True, Mock(), "")
    observed = Event()
    decisions = OwnerDecisions(lambda: None)
    decisions.start()
    persist = Mock()
    persist.write_folder_intent.return_value = None
    writes = FolderWrites(persist, observed.set, Mock())
    schedule = FolderWriteScheduling(writes, SimpleNamespace(dispatching=set()), "settings")
    try:
        # Storage observation must finish before the owner processes any decisions.
        assert schedule.schedule(launch, "settings", edit)
        assert observed.wait(3)
        if change == "replacement":
            replacement = folder / "new"
            replacement.write_bytes(b"y" * 570)
            replacement.replace(file)
        if change == "sequence":
            dispatch.operation_sequence += 1
        authority = SimpleNamespace(decisions=decisions, pending=pending,
                                    operations=SimpleNamespace(closing=False),
                                    plan_current=lambda candidate: candidate is dispatch.folder_queue_authority)
        expected = QueueStagingAuthority.CHANGED if change == "sequence" else QueueStagingAuthority.CURRENT
        assert FolderWriteAuthority.native_current(authority, dispatch) == expected
        if change == "none":
            assert dispatch.startup_folder_progress.stage_bytes == 570
            assert dispatch.startup_folder_progress.source is root
        else:
            assert dispatch.startup_folder_progress is None
        persist.write_folder_intent.assert_called_once_with("settings", edit)
    finally:
        writes.begin_shutdown()
        writes.shutdown(lambda _: True, lambda _: None)


@pytest.mark.parametrize("target_dir", [True, False])
@pytest.mark.parametrize("base", [0, 25])
@pytest.mark.parametrize("other", ["disjoint", "overlap", "unknown", "replaced"])
def test_stop_and_queue_never_republish_disjoint_peers_old_bases(tmp_path, target_dir, base, other):
    from common import PathPair
    from model import ActiveProgressOverlay
    from .test_private_copy_controller_isolation import _fixture_controller

    controller = _fixture_controller(tmp_path)
    model = controller._Controller__model
    pair = "one"
    pairs = {pair, "two"}
    controller._Controller__path_pairs_by_id = {
        scope: PathPair("/source/" + scope, "/final/" + scope, name=scope, id=scope) for scope in pairs
    }
    controller._Controller__path_pair_staging_paths = {scope: "/stage/" + scope for scope in pairs}
    controller.scan_authority.local = controller.scan_authority.remote = pairs
    if other == "overlap":
        controller._Controller__path_pair_staging_paths["two"] = "/stage/one"
    if other == "unknown":
        controller.scan_authority.remote = {pair}
    roots = []
    jobs, updates = {}, []
    try:
        for index, name in enumerate(("first", "second", "third", "first"), 1):
            root = ModelFile(name, target_dir if index == 1 else True)
            root.path_pair_id = pair if index < 4 else "two"
            root.state = ModelFile.State.DOWNLOADING
            root.remote_size = 100
            root.local_size = 0
            root.is_stoppable = True
            root.transferred_size = root.download_progress = base
            jobs[root.file_id] = (index, "mirror" if root.is_dir else "pget")
            model.add_file(root, structural_job_identity=jobs[root.file_id])
            roots.append(root)

        target, *peers = roots
        key = peers[0].file_id

        from model import VersionOnlyModelListener

        class Listener(VersionOnlyModelListener):
            def model_version_changed(self, version, pair_id, file_id):
                if file_id == key:
                    record = model_file_record(model.published_file(key))
                    updates.append((version, record["view"]["transferred"]))

        model.add_listener(Listener())
        overlays = {file_id: ActiveProgressOverlay(59, 59, 10, 4) for file_id in jobs}
        assert model.publish_active_lftp_root_counters(overlays, jobs, lambda _: True, lambda _: 0)[1] == "accepted"
        assert model.published_file(key).transferred_size == 59
        builder = controller._Controller__model_builder
        sources, rows = [], []
        for root in peers:
            remote = SystemFile(root.name, 100, True, mtime_ns=1)
            remote.path_pair_id = root.path_pair_id
            sources.append(remote)
            row = TransferStatus(jobs[root.file_id][0], TransferKind.FOLDER_WORK,
                                 TransferStatus.State.RUNNING, root.name)
            row.path_pair_id = root.path_pair_id
            row.total_transfer_state = TransferCounters(59, 100, 59, 10, 4)
            rows.append(row)
        builder.set_remote_files(sources)
        builder.set_lftp_statuses(rows)
        assert builder.record_read_only_lftp_root_counter_overlays({p.file_id: overlays[p.file_id] for p in peers})
        state = controller._lftp_status
        epoch = getattr(controller, "_Controller__progress_publication_epoch", 0)
        state.consume(LftpStatusObservation("healthy", rows, True, datetime.now()), epoch, current_epoch=epoch)
        cross_key = peers[-1].file_id
        if other == "replaced":
            assert model.clear_published_file_job_identity_if_matches(cross_key, jobs[cross_key])
        expected = [59, 59, 59 if other == "disjoint" else base]
        controller.transfer_lifecycle.advance(target.file_id, explicit_stop=True)
        assert [model.published_file(peer.file_id).transferred_size for peer in peers] == expected
        # A scan can replace the base after Stop but before a complete status arrives.
        from controller.transfer_poll import PollMembership
        from copy import copy
        updater = controller._Controller__updater
        scope = updater._capture_poll_scope(state)
        intake = state.consume(LftpStatusObservation("inflight"), scope.epoch, current_epoch=scope.epoch)
        publication = updater._progress_publication(
            scope, PollMembership.capture(intake, False), intake.rows, None, model, controller._pending_completions, builder,
        )
        publication.replace_scan_delta(
            lambda: model.update_file(copy(model.get_file(key))), after_full_build=False, selected={key},
        )
        assert [model.published_file(peer.file_id).transferred_size for peer in peers] == expected
        target.explicitly_stopped = True
        controller.transfer_lifecycle.advance(target.file_id, queued_file=target)
        assert [model.published_file(peer.file_id).transferred_size for peer in peers] == expected
        assert model.publish_active_lftp_root_counters(
            {peer.file_id: ActiveProgressOverlay(62, 62, 10, 4) for peer in peers},
            {peer.file_id: jobs[peer.file_id] for peer in peers}, lambda _: True, lambda _: 0,
        )[1] == "accepted"
        assert model.published_file(key).transferred_size == 62
        assert [done for _, done in updates] == [59, 59, 62]
        assert updates[0][0] < updates[1][0] < updates[2][0]
    finally:
        controller.exit()


def test_admitted_saved_folder_starts_verification_before_the_next_turn():
    from controller.startup_resume import StartupStageReads
    from threading import Event
    from unittest.mock import Mock

    reads = StartupStageReads()
    ready = Event()
    request = Mock()
    request.source.file_id = "item"
    command = Mock()
    reads.request_folder(command, request, ready.set)
    assert ready.wait(2)
    request.read.assert_called_once_with()
    (completed, result), = reads.advance_folders(ready.set)
    assert completed is command
    assert result.proof is request.read.return_value
    reads.close()


@pytest.mark.parametrize("with_map", [False, True])
def test_checkpoint_coverage_overlaps_only_segmented_mirror_counters(tmp_path, with_map):
    from unittest.mock import Mock

    from controller.command import Command
    from controller.pending_queue_progress import PendingQueueProgress
    from controller.queue_admission import QueueCollisionObservation, QueueSubmission, QueueTransportAdmission
    from controller.queue_dispatch import QueueLaunch, QueueTransfer
    from controller.queue_dispatch_registry import QueueDispatchRegistry
    from controller.startup_resume import (
        FileResumePermission, SavedFolderProof, SavedFolderRequest, SavedFolderSource, verify_folder_stage,
    )

    root = item_folder()
    partial = tmp_path / "leaf.lftp"
    if with_map:
        # The checkpoint describes 550 actual bytes in a preallocated file.
        partial.write_bytes(bytes(1000))
        (tmp_path / "leaf.lftp.lftp-pget-status").write_bytes(
            b"size=1000\n0.pos=320\n0.limit=500\n1.pos=730\n1.limit=1000\n"
        )
    else:
        partial.write_bytes(b"a" * 550)
    stage = verify_folder_stage(str(tmp_path), root, not with_map)
    assert stage is not None
    builder = ModelBuilder()
    builder.set_remote_files([root])
    job = report(0, folder=True)
    key = job.file_id
    file = ModelFile("item", True)
    file.path_pair_id = "one"
    pending = QueueDispatchRegistry()
    transfer = QueueTransfer("item", True, "/remote", str(tmp_path), None, FileResumePermission.NONE, True)
    dispatch = transfer.pending("one", pending.next_sequence(key))
    binding = SavedFolderSource(key, "item", root, "/remote", str(tmp_path), "/final", (), "", not with_map)
    request = SavedFolderRequest(binding, "one", ("verified", "binding"), ("session",), 1, 0)
    proof = SavedFolderProof(request, (), stage)
    admission = QueueTransportAdmission(proof, True, True, QueueCollisionObservation())
    launch = QueueLaunch(Command(Command.Action.QUEUE, key), file, dispatch, lambda: (QueueSubmission.ASYNC_SUBMITTED, None),
                         transfer, False, admission, [])
    assert pending.reserve(key, dispatch)
    assert launch.submit(pending, lambda: None, rollback=Mock(), retire=Mock()).submission.submitted
    saved = dispatch.startup_folder_progress
    assert saved is not None and saved.stage_bytes == 550
    bridge = PendingQueueProgress(pending, builder, Mock(), Mock(), Mock(), Mock())
    bridge.publish(key, dispatch, saved)
    builder.confirm_startup_folder_progress(key, job)
    for received, expected in [(0, 550), (610 if with_map else 60, 610), (735 if with_map else 185, 735)]:
        job = report(received, folder=True)
        builder.set_lftp_statuses([job])
        for record, visible in records(builder):
            assert visible == "downloading"
            assert record["transferred_size"] == record["view"]["transferred"] == expected
            assert not record["complete_local_coverage"]


@pytest.mark.parametrize("reported_total, excluded", [(700, 0), (1000, 0), (500, 200), (800, 200)])
def test_resumed_folder_does_not_count_a_placed_child_twice(reported_total, excluded):
    builder = ModelBuilder()
    folder = source(folder=True)
    folder.add_child(SystemFile("ready", 300, mtime_ns=1))
    folder.add_child(SystemFile("partial", 700 - excluded, mtime_ns=2))
    job = report(150, total=reported_total, folder=True)
    if excluded:
        folder.add_child(SystemFile("prior", excluded, mtime_ns=3))
        job.excluded_paths = frozenset({"prior"})
    builder.set_remote_files([folder])
    builder.set_startup_folder_progress(job.file_id, folder, "verified", 400, counted_stage_bytes=100,
                                        queued_final_bytes=excluded)
    builder.confirm_startup_folder_progress(job.file_id, job)
    builder.set_lftp_statuses([job])

    for moved in (False, True):
        # The 300-byte leaf was already credited in the saved Stage snapshot.
        local = SystemFile("item", 450 + excluded, True)
        local.path_pair_id = "one"
        if excluded:
            local.add_child(SystemFile("prior", excluded, mtime_ns=3))
        local.add_child(SystemFile("ready", 300, mtime_ns=1, is_staging=not moved))
        local.add_child(SystemFile("partial", 150, is_staging=True))
        builder.set_local_files([local])
        for record, visible in records(builder):
            assert visible == "downloading"
            assert record["transferred_size"] == record["view"]["transferred"] == 450 + excluded
            assert record["download_progress"] == (450 + excluded) // 10


@pytest.mark.parametrize("reported_total", [800, 1000])
@pytest.mark.parametrize("prior_bytes", [0, 100])
def test_running_folder_does_not_count_a_newly_placed_child_as_excluded(reported_total, prior_bytes):
    builder = ModelBuilder()
    folder = source(folder=True)
    folder.add_child(SystemFile("ready", 300, mtime_ns=1))
    folder.add_child(SystemFile("partial", 700 - prior_bytes, mtime_ns=2))
    if prior_bytes:
        folder.add_child(SystemFile("prior", prior_bytes, mtime_ns=3))
    builder.set_remote_files([folder])
    for received, moved in ((320, False), (380, True), (420, None), (460, True)):
        # The active scan sees Stage only. A complete scan can also see
        # the same job's first leaf in Final while the second is running.
        local = SystemFile("item", received + prior_bytes - (300 if moved is None else 0), True)
        local.path_pair_id = "one"
        if prior_bytes:
            local.add_child(SystemFile("prior", prior_bytes, mtime_ns=3))
        if moved is not None:
            local.add_child(SystemFile("ready", 300, mtime_ns=1, is_staging=not moved))
        local.add_child(SystemFile("partial", received - 300, is_staging=True))
        builder.set_local_files([local])
        job = report(received, total=reported_total, folder=True)
        builder.set_lftp_statuses([job])
        for record, visible in records(builder):
            assert visible == "downloading"
            assert record["transferred_size"] == record["view"]["transferred"] == received + prior_bytes
            assert record["download_progress"] == (received + prior_bytes) // 10
            assert not record["complete_local_coverage"]
        builder.set_lftp_statuses([report(received + 1, total=reported_total, folder=True)])
        counters = builder.build_read_only_lftp_root_counter_overlays({job.file_id})
        assert counters[job.file_id].transferred_size == received + 1 + prior_bytes


def test_mixed_folder_only_adds_completed_files_outside_the_live_counter():
    builder = ModelBuilder()
    folder = item_folder()
    builder.set_remote_files([folder])
    job = report(400, folder=True)
    builder.set_startup_folder_progress(job.file_id, folder, "verified", 550, counted_stage_bytes=350)
    builder.confirm_startup_folder_progress(job.file_id, job)
    builder.set_lftp_statuses([job])
    for record, _ in records(builder):
        assert record["transferred_size"] == 600


@pytest.mark.parametrize("filename,links,accepted", [
    (".fuse_hiddenabc0123400000001", 0, True),
    (".fuse_hiddenabc0123400000001", 1, False),
    (".fuse_hiddenabc01234", 0, False),
    ("unrelated", 0, False),
])
def test_unlinked_fuse_entry_has_no_stage_credit_or_queue_ownership(tmp_path, monkeypatch, filename, links, accepted):
    import os

    from controller.startup_resume import verify_folder_stage
    from system.scanner import SystemScanner

    root = item_folder()
    stage = tmp_path / "item"
    stage.mkdir()
    ghost = stage / filename
    ghost.write_bytes(b"held-open")
    (stage / "leaf.lftp").write_bytes(b"a" * 550)
    real_lstat = os.lstat

    def observe(path, *args, **kwargs):
        result = real_lstat(path, *args, **kwargs)
        if path == str(ghost):
            fields = list(result)
            fields[3] = links
            return os.stat_result(fields)
        return result

    monkeypatch.setattr(os, "lstat", observe)
    proof = verify_folder_stage(str(stage), root, True)
    assert (proof is not None) is accepted
    if proof:
        assert proof.bytes_by_path == (("leaf", 550),)
        assert proof.is_current()
    for staging in (True, False):
        item, = SystemScanner(str(tmp_path), staging=staging).scan()
        names = {child.name for child in item.iter_children()}
        assert (filename not in names) == (staging and accepted)
