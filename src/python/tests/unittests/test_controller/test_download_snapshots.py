"""Cross the former global model boundary with immutable, versioned rows."""

from concurrent.futures import ThreadPoolExecutor
from threading import Event
from unittest.mock import patch

from model import ActiveProgressOverlay, Model, ModelFile
from model.download_snapshot import DownloadRow
from tests.unittests.test_controller.test_independent_download_updates import _downloads


def _running(name, pair):
    item = ModelFile(name, True)
    item.path_pair_id = pair
    item.is_stoppable = True
    item.state = ModelFile.State.DOWNLOADING
    item.remote_present = True
    item.remote_size = 100
    item.transferred_size = 7
    item.download_progress = 7
    item.corrupt_chunks = [1]
    return item


def test_snapshot_survives_replacement_removal_and_response_mutation():
    model = Model()
    first, other = (_running("peer", pair) for pair in ("one", "two"))
    for item in (first, other):
        model.add_file(item)
    model.start_download_snapshots()
    before = model.downloads
    row = before.lookup("one", first.file_id)
    response = row.record()
    response["corrupt_chunks"].append(4)
    assert row.record()["corrupt_chunks"] == [1]
    model.publish_active_lftp_root_counters(
        {first.file_id: ActiveProgressOverlay(19, 19, 10, 8)},
        {first.file_id: (1, "mirror")}, lambda _: True, lambda _: 0,
    )
    after = model.downloads
    assert before.scope("two") is after.scope("two")
    assert before.scope("one").version == 1 and after.scope("one").version == 2
    assert after.scope("one").keys is before.scope("one").keys
    model.remove_file(first.file_id)
    assert model.downloads.lookup("one", first.file_id) is None
    assert row.record()["transferred_size"] == 7
    assert after.lookup("one", first.file_id).record()["transferred_size"] == 19
    assert after.lookup("two", other.file_id).record()["transferred_size"] == 7


def test_root_reads_never_wait_for_controller_or_persist(tmp_path):
    with _downloads(tmp_path) as controller:
        model = controller._Controller__model
        model.start_download_snapshots()
        pair = "one"
        key = ModelFile.build_file_id("peer", pair)
        page = controller.get_model_page(pair, 10)

        def read():
            patch_view = controller.get_model_root_updates(pair, [key])
            version = controller.get_model_scope_version_snapshot(pair)
            assert patch_view["records"] == page["records"]
            assert patch_view["model_version"] == version["model_version"] == page["model_version"]
            return controller.get_model_page(pair, 10, lock_timeout=0.1)

        with ThreadPoolExecutor(max_workers=1) as pool:
            with controller._Controller__persist.state_transaction(), controller._Controller__work_state_lock, \
                    controller._Controller__model_lock:
                assert pool.submit(read).result(timeout=1) == page


def test_slow_page_uses_one_version_and_never_owns_the_writer(tmp_path):
    with _downloads(tmp_path) as controller:
        model = controller._Controller__model
        model.start_download_snapshots()
        pair = "one"
        root = _running("other", pair)
        model.add_file(root)
        old = controller.get_model_page(pair, 10)
        entered, release = Event(), Event()
        record = DownloadRow.record

        def slow(row):
            entered.set()
            assert release.wait(3)
            return record(row)

        with ThreadPoolExecutor(max_workers=1) as pool:
            with patch.object(DownloadRow, "record", slow):
                pending = pool.submit(controller.get_model_page, pair, 10)
                try:
                    assert entered.wait(1)
                    assert controller._Controller__model_lock.acquire(False)
                    try:
                        model.remove_file(root.file_id)
                    finally:
                        controller._Controller__model_lock.release()
                finally:
                    release.set()
                assert pending.result(timeout=2) == old
        current = controller.get_model_page(pair, 10)
        assert current["model_version"] == old["model_version"] + 1
        assert current["total"] == 1 and old["total"] == 2


def test_scoped_pages_and_patches_match_before_and_after_snapshot_activation():
    from controller.model_query import capture_model_page, capture_model_root_updates, render_model_records
    from model.file_record import render_model_file_record

    pair = "one"
    key = ModelFile.build_file_id("folder", pair)
    model = Model([key])
    for name in ("other", "folder", "line\nbreak", 'quoted"root', "trailing ", "A"):
        row = _running(name, pair)
        if name == "folder":
            row.state = ModelFile.State.DEFAULT
            row.display_size_total = 233
            row.display_transferred_size = 61
        row.add_child(ModelFile("child", False))
        model.add_file(row)
    model.add_file(_running("other", "two"))
    missing = ModelFile.build_file_id("missing", pair)
    model.add_file(_running(missing, pair))

    def capture():
        pages = []
        cursor = None
        while True:
            page = render_model_records(capture_model_page(model, pair, 2, cursor, None, None))
            pages.append(page)
            cursor = page["next_cursor_file_id"]
            if not cursor:
                break
        ids = [row["file_id"] for page in pages for row in page["records"]]
        patch_view, _ = capture_model_root_updates(model, pair, [*ids, missing, "removed"], None)
        for record in patch_view["records"]:
            render_model_file_record(record)
        return pages, patch_view

    before = capture()
    model.start_download_snapshots()
    assert capture() == before
    model.retire_startup_folder_queue(key)
    assert model.downloads.scope(pair).get(key).record()["state"] == "default"


def test_snapshot_install_precedes_every_listener_notification():
    from model import VersionOnlyModelListener

    model = Model()
    model.start_download_snapshots()
    seen = []

    class Reader(VersionOnlyModelListener):
        def model_version_published(self, scope_version, version, pair, key):
            snapshot = model.downloads
            scope = snapshot.scope(pair)
            assert scope.version == scope_version and version == snapshot.version
            seen.append(scope.get(key))

    model.add_listener(Reader())
    file = _running("item", "one")
    model.add_file(file)
    model.update_file(_running("item", "one"))
    model.remove_file(file.file_id)
    assert seen[0] is not None and seen[1] is not seen[0] and seen[2] is None


def test_fallback_phase_change_preserves_counters_and_advances_its_own_version():
    file = _running("item", "one")
    model = Model()
    model.start_download_snapshots()
    model.add_file(file)
    original = model.downloads
    model.retain_unpublished_move_pending(file.file_id, True)
    waiting = model.downloads
    model.retain_unpublished_move_pending(file.file_id, True)
    assert model.downloads is waiting
    model.retain_unpublished_move_pending(file.file_id, False)
    for n, snapshot in enumerate((original, waiting, model.downloads), 1):
        assert snapshot.version == n and snapshot.scope("one").version == n
        row = snapshot.lookup("one", file.file_id).record()
        assert row["final_move_pending"] == (n == 2)
        assert row["transferred_size"] == 7


def test_summary_and_rows_are_readable_from_the_same_committed_revision_under_contention(tmp_path):
    with _downloads(tmp_path) as controller:
        model = controller._Controller__model
        model.start_download_snapshots()
        root = _running("test", "one")
        model.add_file(root)
        key = root.file_id
        prior = controller.get_model_summary()

        def read():
            summary = controller.get_model_summary(lock_timeout=0.1)
            patch_view = controller.get_model_root_updates("one", [key])
            assert patch_view["_global_model_version"] == summary["model_version"]
            return summary, patch_view["records"][0]

        with ThreadPoolExecutor(max_workers=1) as pool:
            with controller._Controller__persist.state_transaction(), controller._Controller__work_state_lock, \
                    controller._Controller__model_lock:
                summary, record = pool.submit(read).result(timeout=1)
                assert summary == prior and record["transferred_size"] == 7
                model.publish_active_lftp_root_counters(
                    {key: ActiveProgressOverlay(27, 27, 33, 2)}, {key: (1, "mirror")},
                    lambda _: True, lambda _: 0,
                )
                after, record = pool.submit(read).result(timeout=1)
        assert after["model_version"] > prior["model_version"]
        before_scope, after_scope = [
            next(row for row in view["path_pairs"] if row["path_pair_id"] == "one")
            for view in (prior, after)
        ]
        assert record["transferred_size"] == 27 and record["downloading_speed"] == 33
        assert after_scope["transferred_size"] - before_scope["transferred_size"] == 20
        assert after_scope["downloading_speed"] - before_scope["downloading_speed"] == 33


def test_summary_aggregation_can_pause_while_a_new_progress_revision_is_published(tmp_path):
    from controller.model_summary import ModelSummary

    with _downloads(tmp_path) as controller:
        model = controller._Controller__model
        model.start_download_snapshots()
        root = _running("work", "one")
        model.add_file(root)
        before = controller.get_model_summary()
        entered, release = Event(), Event()
        aggregate = ModelSummary.aggregate

        def pause(request, inputs):
            if inputs.key.model_version == before["model_version"]:
                entered.set()
                assert release.wait(5)
            return aggregate(request, inputs)

        with patch.object(ModelSummary, "aggregate", pause), ThreadPoolExecutor(max_workers=1) as pool:
            delayed = pool.submit(controller.get_model_summary)
            try:
                assert entered.wait(1)
                model.publish_active_lftp_root_counters(
                    {root.file_id: ActiveProgressOverlay(48, 48, 3, 10)},
                    {root.file_id: (7, "mirror")}, lambda _: True, lambda _: 0,
                )
                after = controller.get_model_summary(max_age_seconds=10)
                assert after["model_version"] > before["model_version"]
            finally:
                release.set()
            assert delayed.result(timeout=2) == before
        with patch.object(ModelSummary, "aggregate", side_effect=AssertionError("cache was lost")):
            assert controller.get_model_summary(max_age_seconds=10) == after


def test_summary_input_matches_the_committed_startup_queue_and_move_phase():
    from controller.model_query import _summary_roots

    pair = "one"
    key = ModelFile.build_file_id("folder", pair)
    model = Model([key])
    root = _running("folder", pair)
    root.state = ModelFile.State.DEFAULT
    root.display_size_total = 233
    root.display_transferred_size = 61
    model.add_file(root)
    model.start_download_snapshots()
    before = model.downloads
    assert list(before.summaries()) == list(_summary_roots(model))
    model.retire_startup_folder_queue(key)
    model.retain_unpublished_move_pending(key, True)
    assert list(model.downloads.summaries()) == list(_summary_roots(model))
    assert next(before.summaries()).startup_queued
    assert next(model.downloads.summaries()).final_move_pending


def test_full_tree_and_children_keep_one_structural_snapshot_across_progress_updates(tmp_path):
    with _downloads(tmp_path) as controller:
        model = controller._Controller__model
        root = _running("folder", "one")
        branch = _running("subdir", "one")
        leaf = _running("leaf", "one")
        branch.add_child(leaf)
        root.add_child(branch)
        model.add_file(root)
        original = model.downloads
        leaf.remote_size = 900
        # A writer can prepare changes in its own tree. Neither a stale
        # observer nor an unrelated progress update can publish those edits.
        with patch.object(ModelFile, "detached_snapshot", side_effect=AssertionError("copied tree on counter update")):
            model.publish_active_lftp_root_counters(
                {root.file_id: ActiveProgressOverlay(45, 45, 8, 7)},
                {root.file_id: (2, "mirror")}, lambda _: True, lambda _: 0,
            )

        def read():
            page = controller.get_model_page("one", 10, parent_file_id=branch.file_id)
            assert page["records"][0]["remote_size"] == 100
            assert page["_global_model_version"] == model.downloads.version
            return next(row for row in controller.get_model_files() if row.file_id == root.file_id)

        with ThreadPoolExecutor(max_workers=1) as pool, controller._Controller__model_lock:
            received = pool.submit(read).result(timeout=1)
        assert received.transferred_size == 45
        received.get_children()[0].get_children()[0].remote_size = 400
        assert read().get_children()[0].get_children()[0].remote_size == 100
        assert original.scope("one").get(root.file_id).detached_file().transferred_size == 7
        model.update_file(root)
        children = controller.get_model_page("one", 10, parent_file_id=branch.file_id)
        assert children["records"][0]["remote_size"] == 900


def test_full_listener_attaching_during_tree_construction_gets_exactly_one_change(tmp_path):
    from unittest.mock import Mock
    from model import IModelListener

    with _downloads(tmp_path) as controller:
        model = controller._Controller__model
        root = _running("join", "one")
        model.add_file(root)
        replacement = _running("join", "one")
        replacement.remote_size = 750
        entered, release = Event(), Event()
        materialize = ModelFile.detached_snapshot

        def pause(file):
            if file is replacement and not entered.is_set():
                entered.set()
                assert release.wait(5)
            return materialize(file)

        listener = Mock(spec=IModelListener)
        with patch.object(ModelFile, "detached_snapshot", pause), ThreadPoolExecutor(max_workers=2) as pool:
            writer = pool.submit(model.update_file, replacement)
            try:
                assert entered.wait(1)
                with controller._Controller__model_lock:
                    before = pool.submit(controller.get_model_files_and_add_listener, listener).result(timeout=1)
                assert next(row for row in before if row.file_id == root.file_id).remote_size == 100
            finally:
                release.set()
            writer.result(timeout=2)
        listener.file_updated.assert_called_once()
        old, new = listener.file_updated.call_args.args
        assert (old.remote_size, new.remote_size) == (100, 750)
        controller.remove_model_listener(listener)
        model.remove_file(root.file_id)
        listener.file_removed.assert_not_called()


def test_listener_registered_after_a_commit_does_not_repeat_the_initial_row(tmp_path):
    from unittest.mock import Mock
    from model import IModelListener

    with _downloads(tmp_path) as controller:
        model = controller._Controller__model
        root = _running("joined", "one")
        entered, release = Event(), Event()

        def pause(*_):
            entered.set()
            assert release.wait(5)

        listener = Mock(spec=IModelListener)
        model.set_version_publication_callback(pause)
        with ThreadPoolExecutor(max_workers=1) as pool:
            writer = pool.submit(model.add_file, root)
            try:
                assert entered.wait(1)
                files = controller.get_model_files_and_add_listener(listener)
                assert sum(row.file_id == root.file_id for row in files) == 1
            finally:
                release.set()
            writer.result(timeout=2)
        model.set_version_publication_callback(None)
        listener.file_added.assert_not_called()
        model.remove_file(root.file_id)
        listener.file_removed.assert_called_once()
        controller.remove_model_listener(listener)
