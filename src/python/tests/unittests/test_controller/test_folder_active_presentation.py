import json
import unittest

from controller import ModelBuilder
from system import SystemFile
from lftp import LftpJobStatus
from model import ModelFile
from controller import Controller

PAIR = "pair-fixture"
ROOT_PATH = "Show"
SEASON_PATH = "Show/Season"
LEAF_PATH = "Show/Season/Episode.mkv"
ROOT_ID = ModelFile.build_file_id(ROOT_PATH, PAIR)
LEAF_ID = ModelFile.build_file_id(LEAF_PATH, PAIR)
REMOTE_SIZE = 1000
LIVE_BYTES = 700


def tree(size):
    root = SystemFile("Show", size, True)
    root.path_pair_id = PAIR
    season = SystemFile("Season", size, True)
    season.add_child(SystemFile("Episode.mkv", size, False))
    root.add_child(season)
    return root


def status(kind, state, name, size_local=None):
    item = LftpJobStatus(41, kind, state, name, "")
    item.path_pair_id = PAIR
    item.total_transfer_state = LftpJobStatus.TransferState(
        size_local, REMOTE_SIZE, 70, 12, 30,
    )
    return item


class NestedParentLeafState(unittest.TestCase):
    def setUp(self):
        self.builder = ModelBuilder()

    def publish_inputs(self, statuses):
        self.builder.set_remote_files([tree(REMOTE_SIZE)])
        self.builder.set_local_files([tree(600)])
        self.builder.set_lftp_statuses(statuses)
        self.builder.set_current_child_ownership({s.file_id for s in statuses if s.state == LftpJobStatus.State.RUNNING})
        return self.builder.build_model()

    def find(self, root, file_id):
        if root.file_id == file_id:
            return root
        for child in root.iter_children():
            found = self.find(child, file_id)
            if found is not None:
                return found
        return None

    def page_row(self, model, item):
        controller = object.__new__(Controller)
        controller._Controller__model = model
        return controller._model_file_page_record_with_overlay(item)

    def test_exact_child_status_vs_recent_snapshot_and_parent_mirror(self):
        # An exact child GET/PGET is authoritative without a separate root job.
        model = self.publish_inputs([status(
            LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, LEAF_PATH, LIVE_BYTES,
        )])
        parent = model.get_file(ROOT_ID)
        leaf = self.find(parent, LEAF_ID)
        self.assertIsNotNone(leaf)
        self.assertEqual(ModelFile.State.DEFAULT, parent.state)
        self.assertEqual(ModelFile.State.DOWNLOADING, leaf.state)
        self.assertTrue(parent.current_child_active)
        self.assertTrue(self.find(parent, ModelFile.build_file_id(SEASON_PATH, PAIR)).current_child_active)
        self.assertEqual(LIVE_BYTES, leaf.transferred_size)
        self.assertEqual(LIVE_BYTES, parent.transferred_size)
        self.assertEqual("downloading", Controller._model_record_visible_state(parent))
        self.assertEqual("downloading", Controller._model_record_visible_state(leaf))
        parent_page = self.page_row(model, parent)
        leaf_page = self.page_row(model, leaf)
        self.assertEqual("default", parent_page["state"])
        self.assertEqual("downloading", leaf_page["state"])
        self.assertEqual(parent.transferred_size, parent_page["transferred_size"])
        self.assertEqual(leaf.transferred_size, leaf_page["transferred_size"])
        exact_status_ids = sorted(self.builder._ModelBuilder__lftp_statuses)
        self.assertEqual([LEAF_ID], exact_status_ids)

        # When the current row vanishes, the same recent-live checkpoint can
        # keep the leaf rendered as downloading. The source status is absent.
        self.builder.set_lftp_statuses([])
        self.builder.set_current_child_ownership(set())
        stale_model = self.builder.build_model()
        stale_parent = stale_model.get_file(ROOT_ID)
        stale_leaf = self.find(stale_parent, LEAF_ID)
        self.assertNotIn(LEAF_ID, self.builder._ModelBuilder__lftp_statuses)
        self.assertIn(LEAF_ID, self.builder._ModelBuilder__recent_live_transfer_snapshots)
        self.assertEqual(ModelFile.State.DEFAULT, stale_parent.state)
        self.assertFalse(stale_parent.current_child_active)
        self.assertEqual(ModelFile.State.DOWNLOADING, stale_leaf.state)
        self.assertEqual(LIVE_BYTES, stale_leaf.transferred_size)
        self.assertEqual("stopped", Controller._model_record_visible_state(stale_parent))

        # A parent MIRROR with an active relative child path is another real
        # ownership shape; it has one parent row and no standalone child row.
        self.builder.clear()
        mirror = status(LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, ROOT_PATH, LIVE_BYTES)
        mirror.add_active_file_transfer_state(
            "Season/Episode.mkv",
            LftpJobStatus.TransferState(LIVE_BYTES, REMOTE_SIZE, 70, 12, 30),
        )
        mirror_model = self.publish_inputs([mirror])
        mirror_parent = mirror_model.get_file(ROOT_ID)
        mirror_leaf = self.find(mirror_parent, LEAF_ID)
        self.assertEqual(ModelFile.State.DOWNLOADING, mirror_parent.state)
        self.assertEqual(ModelFile.State.DOWNLOADING, mirror_leaf.state)
        self.assertEqual([ROOT_ID], sorted(self.builder._ModelBuilder__lftp_statuses))


    def test_partial_render_and_stop_scope(self):
        live = status(LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, LEAF_PATH, LIVE_BYTES)
        self.publish_inputs([live])
        progressive = self.builder.build_progressive_roots([tree(600)], [tree(REMOTE_SIZE)], set())
        self.assertTrue(progressive.get_file(ROOT_ID).current_child_active)
        # Existing pair safety rejects nested status-only identities; full
        # rendering remains authoritative for this case.
        pair = self.builder.build_authoritative_pair_roots(PAIR, [tree(600)], [tree(REMOTE_SIZE)], set())
        self.assertIsNone(pair)
        active = self.builder.build_active_transfer_roots({ROOT_ID})
        self.assertTrue(active.model.get_file(ROOT_ID).current_child_active)
        for name in (ROOT_PATH, SEASON_PATH, LEAF_PATH):
            self.builder.set_stopped_files({ModelFile.build_file_id(name, PAIR)})
            self.builder.set_current_child_ownership({live.file_id})
            self.assertFalse(self.builder.build_model().get_file(ROOT_ID).current_child_active)
        self.builder.set_stopped_files(set())
        live.path_pair_id = "other-pair"
        self.builder.set_lftp_statuses([live])
        self.builder.set_current_child_ownership({live.file_id})
        self.assertFalse(self.builder.build_model().get_file(ROOT_ID).current_child_active)

    def test_updater_fresh_then_cached_then_empty(self):
        from tempfile import TemporaryDirectory
        from datetime import datetime
        from controller.scan import ActiveScanner, ScannerProcess
        from controller.model_updater import ModelUpdater
        from tests.unittests.test_controller.test_model_updater import TestModelUpdater
        with TemporaryDirectory() as directory:
            scanner = ActiveScanner(directory, use_temp_file=True)
            process = ScannerProcess(scanner, 0, False)
            try:
                builder = ModelBuilder()
                builder.set_remote_files([tree(REMOTE_SIZE)])
                builder.set_local_files([tree(600)])
                model = builder.build_model()
                fixture = TestModelUpdater()
                controller, _ = fixture._make_progressive_update_controller(
                    None, local_scan=None, model_builder=builder, model=model)
                from types import SimpleNamespace
                controller._Controller__path_pairs_by_id = {PAIR: SimpleNamespace()}
                controller._Controller__active_scan_process = process
                controller._Controller__set_active_scanner_files = lambda entries: scanner.set_active_files(
                    [name for name, _pair, _pair_name in entries])
                current = status(LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, LEAF_PATH, LIVE_BYTES)
                controller._Controller__lftp.status.return_value = [current]
                controller._Controller__lftp_status_cache_max_age_seconds = 30
                updater = ModelUpdater(controller)
                updater.update()
                self.assertTrue(model.get_file(ROOT_ID).current_child_active)
                from unittest.mock import patch
                with patch.object(builder, "build_model", wraps=builder.build_model) as build:
                    controller._Controller__next_lftp_status_poll_at = datetime.min
                    updater.update()
                    self.assertEqual(0, build.call_count)
                changed = status(LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, LEAF_PATH, 800)
                controller._Controller__lftp.status.return_value = [changed]
                with patch.object(builder, "build_model", wraps=builder.build_model) as build:
                    controller._Controller__next_lftp_status_poll_at = datetime.min
                    updater.update()
                    # Nested-status fallback predates this indicator.
                    self.assertEqual(1, build.call_count)
                controller._get_lftp_status_snapshot = lambda: None
                controller._Controller__next_lftp_status_poll_at = datetime.min
                updater.update()
                self.assertTrue(model.get_file(ROOT_ID).current_child_active)
                controller._Controller__transfer_lifecycle_epochs = {current.file_id: 99}
                updater.update()
                self.assertFalse(model.get_file(ROOT_ID).current_child_active)
                controller._Controller__transfer_lifecycle_epochs = {}
                controller._get_lftp_status_snapshot = lambda: ([current], True)
                controller._Controller__next_lftp_status_poll_at = datetime.min
                updater.update()
                self.assertTrue(model.get_file(ROOT_ID).current_child_active)
                controller._get_lftp_status_snapshot = lambda: None
                controller._Controller__persist.stopped_file_names = {ROOT_ID}
                updater.update()
                self.assertFalse(model.get_file(ROOT_ID).current_child_active)
                controller._Controller__persist.stopped_file_names = set()
                controller._Controller__next_lftp_status_poll_at = datetime.min
                controller._get_lftp_status_snapshot = lambda: ([current], True)
                updater.update()
                self.assertTrue(model.get_file(ROOT_ID).current_child_active)
                controller._get_lftp_status_snapshot = lambda: None
                controller._Controller__lftp_status_cache_expires_at = datetime.min
                updater.update()
                self.assertFalse(model.get_file(ROOT_ID).current_child_active)
                controller._get_lftp_status_snapshot = lambda: ([current], True)
                controller._Controller__next_lftp_status_poll_at = datetime.min
                updater.update()
                self.assertTrue(model.get_file(ROOT_ID).current_child_active)
                controller._get_lftp_status_snapshot = lambda: ([current], False)
                controller._Controller__next_lftp_status_poll_at = datetime.min
                updater.update()
                self.assertFalse(model.get_file(ROOT_ID).current_child_active)
                controller._get_lftp_status_snapshot = lambda: ([], True)
                controller._Controller__next_lftp_status_poll_at = datetime.min
                updater.update()
                self.assertFalse(model.get_file(ROOT_ID).current_child_active)
            finally:
                scanner.close()
                process.close_queues()

    def test_same_ancestor_progress_identity_and_sibling_do_not_force_full(self):
        from common.performance_diagnostics import MODEL_BUILDER_INVALIDATION_EXPLICIT
        root = tree(REMOTE_SIZE)
        season = next(root.iter_children())
        season.add_child(SystemFile("Other.mkv", REMOTE_SIZE, False))
        self.builder.set_remote_files([root])
        first = status(LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, LEAF_PATH, LIVE_BYTES)
        self.builder.set_lftp_statuses([first])
        self.builder.set_current_child_ownership({first.file_id})
        self.builder.build_model()
        changed = status(LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, LEAF_PATH, 800)
        changed = LftpJobStatus(42, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, LEAF_PATH, "")
        changed.path_pair_id = PAIR
        changed.total_transfer_state = LftpJobStatus.TransferState(800, REMOTE_SIZE, 80, 12, 30)
        self.builder.set_lftp_statuses([changed])
        self.builder.set_current_child_ownership({changed.file_id})
        self.assertNotIn(MODEL_BUILDER_INVALIDATION_EXPLICIT, self.builder._ModelBuilder__invalidation_reasons)
        self.builder.build_model()
        sibling = status(LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, "Show/Season/Other.mkv", 100)
        self.builder.set_lftp_statuses([sibling])
        self.builder.set_current_child_ownership({sibling.file_id})
        self.assertNotIn(MODEL_BUILDER_INVALIDATION_EXPLICIT, self.builder._ModelBuilder__invalidation_reasons)

    def test_presentation_appears_and_clears_in_page_and_sse(self):
        from web.serialize.serialize_model import SerializeModel
        from tests.unittests.test_web.test_serialize.test_serialize import parse_stream
        status_row = status(LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, LEAF_PATH, LIVE_BYTES)
        model = self.publish_inputs([status_row])
        active = model.get_file(ROOT_ID)
        controller = object.__new__(Controller)
        controller._Controller__model = model
        page = controller._model_file_page_record_with_overlay(active)
        self.assertEqual("default", page["state"])
        self.assertTrue(page["current_child_active"])
        self.assertFalse(page["is_stoppable"])
        self.builder.set_current_child_ownership(set())
        inactive = self.builder.build_model().get_file(ROOT_ID)
        self.assertNotEqual(active, inactive)
        from web.handler.stream_model import WebResponseModelListener
        listener = WebResponseModelListener()
        model.add_listener(listener)
        model.update_file(inactive)
        event = listener.get_next_event()
        self.assertIsNotNone(event)
        data = json.loads(parse_stream(SerializeModel().update_event(event))["data"])
        self.assertTrue(data["old_file"]["current_child_active"])
        self.assertFalse(data["new_file"]["current_child_active"])
        self.assertEqual("default", data["new_file"]["state"])

    def test_unadopted_progressive_root_waits_for_adoption_and_clears(self):
        live = status(LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, LEAF_PATH, LIVE_BYTES)
        self.builder.set_lftp_statuses([live])
        self.builder.set_current_child_ownership({live.file_id})
        candidate = self.builder.build_progressive_roots([tree(600)], [tree(REMOTE_SIZE)], set())
        self.assertFalse(candidate.get_file(ROOT_ID).current_child_active)
        self.builder.set_remote_files([tree(REMOTE_SIZE)])
        self.builder.set_local_files([tree(600)])
        self.builder.set_current_child_ownership({live.file_id})
        self.assertTrue(self.builder.build_model().get_file(ROOT_ID).current_child_active)
        self.builder.set_lftp_statuses([])
        self.builder.set_current_child_ownership(set())
        self.assertFalse(self.builder.build_model().get_file(ROOT_ID).current_child_active)

    def test_updater_adopts_new_root_then_retires_child(self):
        from tempfile import TemporaryDirectory
        from datetime import datetime
        from types import SimpleNamespace
        from controller.scan import ActiveScanner, ScannerProcess, ScannerResult
        from controller.model_updater import ModelUpdater
        from tests.unittests.test_controller.test_model_updater import TestModelUpdater
        with TemporaryDirectory() as directory:
            scanner = ActiveScanner(directory, use_temp_file=True)
            active = ScannerProcess(scanner, 0, False)
            local = ScannerProcess(SimpleNamespace(), 0, False)
            remote = ScannerProcess(SimpleNamespace(), 0, False)
            try:
                builder = ModelBuilder()
                model = builder.build_model()
                fixture = TestModelUpdater()
                controller, _ = fixture._make_progressive_update_controller(
                    None, local_scan=None, authoritative=False, model_builder=builder, model=model)
                controller._Controller__path_pairs_by_id = {PAIR: SimpleNamespace()}
                controller._Controller__active_scan_process = active
                controller._Controller__local_scan_process = local
                controller._Controller__remote_scan_process = remote
                controller._Controller__set_active_scanner_files = lambda entries: scanner.set_active_files(
                    [name for name, _pair, _pair_name in entries])
                current = status(LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, LEAF_PATH, LIVE_BYTES)
                controller._Controller__lftp.status.return_value = [current]
                controller._Controller__lftp_status_cache_max_age_seconds = 30
                updater = ModelUpdater(controller)
                updater.update()
                for process, root in ((local, tree(600)), (remote, tree(REMOTE_SIZE))):
                    with process.root_scan_admission_lock:
                        generation = process._ScannerProcess__admit_scan_generation_locked(None)
                    process._ScannerProcess__publish_result(ScannerResult(datetime.now(), [root],
                        generation=generation, session_token=process.session_token,
                        scanned_path_pair_ids={PAIR}, completed_path_pair_ids={PAIR},
                        is_scan_final=True, is_full_snapshot=True, full_snapshot_path_pair_ids={PAIR},
                        scan_started_at=datetime.now()))
                controller._Controller__next_lftp_status_poll_at = datetime.min
                updater.update()
                controller._Controller__next_lftp_status_poll_at = datetime.min
                updater.update()
                self.assertTrue(model.get_file(ROOT_ID).current_child_active)
                controller._Controller__lftp.status.return_value = []
                controller._Controller__next_lftp_status_poll_at = datetime.min
                updater.update()
                self.assertFalse(model.get_file(ROOT_ID).current_child_active)
            finally:
                scanner.close()
                active.close_queues()
                local.close_queues()
                remote.close_queues()

    def test_presentation_traversal_skips_unmarked_subtrees(self):
        from unittest.mock import patch
        root = ModelFile("Show", True); root.path_pair_id = PAIR
        marked = ModelFile("Season", True); root.add_child(marked)
        marked.state = ModelFile.State.EXTRACTING
        deep = ModelFile("Nested", True); marked.add_child(deep)
        unrelated = ModelFile("Unrelated", True); root.add_child(unrelated)
        for i in range(100): unrelated.add_child(ModelFile("item%d" % i, False))
        self.builder._ModelBuilder__current_child_directories = {root.file_id, marked.file_id, deep.file_id}
        original = ModelFile.iter_children
        def children(item):
            if item is unrelated: raise AssertionError("walked unrelated subtree")
            return original(item)
        with patch.object(ModelFile, "iter_children", children):
            self.builder._ModelBuilder__apply_current_child_presentation(root)
        self.assertTrue(root.current_child_active)
        self.assertFalse(marked.current_child_active)
        self.assertTrue(deep.current_child_active)

    def test_shared_fresh_witness_fails_closed_for_epoch_expiry_and_stop(self):
        from datetime import datetime, timedelta
        from types import SimpleNamespace
        from controller.model_updater import _fresh_lftp_ownership_witnesses
        row = status(LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, LEAF_PATH, LIVE_BYTES)
        controller = SimpleNamespace(_Controller__active_scan_process=SimpleNamespace(session_token="session"),
            _Controller__progress_publication_epoch=4, _Controller__transfer_lifecycle_epochs={row.file_id: 2},
            _Controller__lftp_status_cache_expires_at=datetime.now() + timedelta(seconds=30),
            _Controller__prev_downloading_file_names={(row.name, PAIR, None)},
            _Controller__malformed_status_only_file_ids=set(),
            _Controller__is_explicitly_stopped=lambda *_: False)
        def witnesses(): return _fresh_lftp_ownership_witnesses(controller, [row], {row.file_id: 1}, 4)
        self.assertEqual(2, witnesses()[row.file_id].lifecycle_epoch)
        controller._Controller__progress_publication_epoch = 5
        self.assertEqual({}, witnesses())
        controller._Controller__progress_publication_epoch = 4
        controller._Controller__lftp_status_cache_expires_at = datetime.now() - timedelta(seconds=1)
        self.assertEqual({}, witnesses())
        controller._Controller__lftp_status_cache_expires_at = datetime.now() + timedelta(seconds=30)
        controller._Controller__is_explicitly_stopped = lambda *_: True
        self.assertEqual({}, witnesses())
