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
