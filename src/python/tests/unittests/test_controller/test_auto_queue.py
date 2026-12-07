# Copyright 2017, Inderpreet Singh, All rights reserved.

import unittest
from unittest.mock import MagicMock
from unittest.mock import patch
import logging
import sys
import json
import threading

from common import overrides, PersistError, Config, PathPair
from common.breadcrumb_trace import BreadcrumbTraceCollector, opaque_trace_correlation
from controller import AutoQueue, AutoQueuePersist, IAutoQueuePersistListener, AutoQueuePattern
from controller.auto_queue import AutoQueuePersistListener
from controller import Controller
from model import IModelListener, Model, ModelFile


class TestAutoQueuePattern(unittest.TestCase):
    def test_pattern(self):
        aqp = AutoQueuePattern(pattern="file.one")
        self.assertEqual(aqp.pattern, "file.one")
        aqp = AutoQueuePattern(pattern="file.two")
        self.assertEqual(aqp.pattern, "file.two")

    def test_equality(self):
        aqp_1 = AutoQueuePattern(pattern="file.one")
        aqp_2 = AutoQueuePattern(pattern="file.two")
        aqp_1b = AutoQueuePattern(pattern="file.one")
        self.assertEqual(aqp_1, aqp_1b)
        self.assertNotEqual(aqp_1, aqp_2)

    def test_to_str(self):
        self.assertEqual(
            "{\"pattern\": \"file.one\"}",
            AutoQueuePattern(pattern="file.one").to_str()
        )
        self.assertEqual(
            "{\"pattern\": \"file'one\"}",
            AutoQueuePattern(pattern="file'one").to_str()
        )
        self.assertEqual(
            "{\"pattern\": \"file\\\"one\"}",
            AutoQueuePattern(pattern="file\"one").to_str()
        )
        self.assertEqual(
            "{\"pattern\": \"fil(eo)ne\"}",
            AutoQueuePattern(pattern="fil(eo)ne").to_str()
        )

    def test_from_str(self):
        self.assertEqual(
            AutoQueuePattern(pattern="file.one"),
            AutoQueuePattern.from_str("{\"pattern\": \"file.one\"}"),
        )
        self.assertEqual(
            AutoQueuePattern(pattern="file'one"),
            AutoQueuePattern.from_str("{\"pattern\": \"file'one\"}"),
        )
        self.assertEqual(
            AutoQueuePattern(pattern="file\"one"),
            AutoQueuePattern.from_str("{\"pattern\": \"file\\\"one\"}"),
        )
        self.assertEqual(
            AutoQueuePattern(pattern="fil(eo)ne"),
            AutoQueuePattern.from_str("{\"pattern\": \"fil(eo)ne\"}"),
        )

    def test_to_and_from_str(self):
        self.assertEqual(
            AutoQueuePattern(pattern="file.one"),
            AutoQueuePattern.from_str(AutoQueuePattern(pattern="file.one").to_str())
        )
        self.assertEqual(
            AutoQueuePattern(pattern="file'one"),
            AutoQueuePattern.from_str(AutoQueuePattern(pattern="file'one").to_str())
        )
        self.assertEqual(
            AutoQueuePattern(pattern="file\"one"),
            AutoQueuePattern.from_str(AutoQueuePattern(pattern="file\"one").to_str())
        )
        self.assertEqual(
            AutoQueuePattern(pattern="fil(eo)ne"),
            AutoQueuePattern.from_str(AutoQueuePattern(pattern="fil(eo)ne").to_str())
        )


class TestAutoQueuePersistListener(IAutoQueuePersistListener):
    @overrides(IAutoQueuePersistListener)
    def pattern_added(self, pattern: AutoQueuePattern):
        pass

    @overrides(IAutoQueuePersistListener)
    def pattern_removed(self, pattern: AutoQueuePattern):
        pass


class TestAutoQueuePersist(unittest.TestCase):
    def test_add_pattern(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="one"))
        persist.add_pattern(AutoQueuePattern(pattern="two"))
        self.assertEqual({
            AutoQueuePattern(pattern="one"),
            AutoQueuePattern(pattern="two")
        }, persist.patterns)
        persist.add_pattern(AutoQueuePattern(pattern="one"))
        persist.add_pattern(AutoQueuePattern(pattern="three"))
        self.assertEqual({
            AutoQueuePattern(pattern="one"),
            AutoQueuePattern(pattern="two"),
            AutoQueuePattern(pattern="three")
        }, persist.patterns)

    def test_add_blank_pattern_fails(self):
        persist = AutoQueuePersist()
        with self.assertRaises(ValueError):
            persist.add_pattern(AutoQueuePattern(pattern=""))
        with self.assertRaises(ValueError):
            persist.add_pattern(AutoQueuePattern(pattern=" "))
        with self.assertRaises(ValueError):
            persist.add_pattern(AutoQueuePattern(pattern="   "))

    def test_remove_pattern(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="one"))
        persist.add_pattern(AutoQueuePattern(pattern="two"))
        persist.remove_pattern(AutoQueuePattern(pattern="one"))
        self.assertEqual({AutoQueuePattern(pattern="two")}, persist.patterns)
        persist.add_pattern(AutoQueuePattern(pattern="one"))
        persist.add_pattern(AutoQueuePattern(pattern="three"))
        persist.remove_pattern(AutoQueuePattern(pattern="two"))
        self.assertEqual({
            AutoQueuePattern(pattern="one"),
            AutoQueuePattern(pattern="three")
        }, persist.patterns)

    def test_listener_pattern_added(self):
        listener = TestAutoQueuePersistListener()
        listener.pattern_added = MagicMock()
        persist = AutoQueuePersist()
        persist.add_listener(listener)
        persist.add_pattern(AutoQueuePattern(pattern="one"))
        listener.pattern_added.assert_called_once_with(AutoQueuePattern(pattern="one"))
        listener.pattern_added.reset_mock()
        persist.add_pattern(AutoQueuePattern(pattern="two"))
        listener.pattern_added.assert_called_once_with(AutoQueuePattern(pattern="two"))
        listener.pattern_added.reset_mock()

    def test_listener_pattern_added_duplicate(self):
        listener = TestAutoQueuePersistListener()
        listener.pattern_added = MagicMock()
        persist = AutoQueuePersist()
        persist.add_listener(listener)
        persist.add_pattern(AutoQueuePattern(pattern="one"))
        listener.pattern_added.assert_called_once_with(AutoQueuePattern(pattern="one"))
        listener.pattern_added.reset_mock()
        persist.add_pattern(AutoQueuePattern(pattern="one"))
        listener.pattern_added.assert_not_called()

    def test_listener_pattern_removed(self):
        listener = TestAutoQueuePersistListener()
        listener.pattern_removed = MagicMock()
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="one"))
        persist.add_pattern(AutoQueuePattern(pattern="two"))
        persist.add_pattern(AutoQueuePattern(pattern="three"))
        persist.add_listener(listener)
        persist.remove_pattern(AutoQueuePattern(pattern="one"))
        listener.pattern_removed.assert_called_once_with(AutoQueuePattern(pattern="one"))
        listener.pattern_removed.reset_mock()
        persist.remove_pattern(AutoQueuePattern(pattern="two"))
        listener.pattern_removed.assert_called_once_with(AutoQueuePattern(pattern="two"))
        listener.pattern_removed.reset_mock()

    def test_listener_pattern_removed_non_existing(self):
        listener = TestAutoQueuePersistListener()
        listener.pattern_removed = MagicMock()
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="one"))
        persist.add_pattern(AutoQueuePattern(pattern="two"))
        persist.add_pattern(AutoQueuePattern(pattern="three"))
        persist.add_listener(listener)
        persist.remove_pattern(AutoQueuePattern(pattern="four"))
        listener.pattern_removed.assert_not_called()

    def test_from_str(self):
        content = """
        {{
            "patterns": [
                "{}",
                "{}",
                "{}",
                "{}",
                "{}",
                "{}"
            ]
        }}
        """.format(
            AutoQueuePattern(pattern="one").to_str().replace("\\", "\\\\").replace("\"", "\\\""),
            AutoQueuePattern(pattern="two").to_str().replace("\\", "\\\\").replace("\"", "\\\""),
            AutoQueuePattern(pattern="th ree").to_str().replace("\\", "\\\\").replace("\"", "\\\""),
            AutoQueuePattern(pattern="fo.ur").to_str().replace("\\", "\\\\").replace("\"", "\\\""),
            AutoQueuePattern(pattern="fi\"ve").to_str().replace("\\", "\\\\").replace("\"", "\\\""),
            AutoQueuePattern(pattern="si'x").to_str().replace("\\", "\\\\").replace("\"", "\\\"")
        )
        print(content)
        print(AutoQueuePattern(pattern="fi\"ve").to_str())
        persist = AutoQueuePersist.from_str(content)
        golden_patterns = {
            AutoQueuePattern(pattern="one"),
            AutoQueuePattern(pattern="two"),
            AutoQueuePattern(pattern="th ree"),
            AutoQueuePattern(pattern="fo.ur"),
            AutoQueuePattern(pattern="fi\"ve"),
            AutoQueuePattern(pattern="si'x")
        }
        self.assertEqual(golden_patterns, persist.patterns)

    def test_to_str(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="one"))
        persist.add_pattern(AutoQueuePattern(pattern="two"))
        persist.add_pattern(AutoQueuePattern(pattern="th ree"))
        persist.add_pattern(AutoQueuePattern(pattern="fo.ur"))
        persist.add_pattern(AutoQueuePattern(pattern="fi\"ve"))
        persist.add_pattern(AutoQueuePattern(pattern="si'x"))
        print(persist.to_str())
        dct = json.loads(persist.to_str())
        self.assertTrue("patterns" in dct)
        self.assertEqual(
            [
                AutoQueuePattern(pattern="one").to_str(),
                AutoQueuePattern(pattern="two").to_str(),
                AutoQueuePattern(pattern="th ree").to_str(),
                AutoQueuePattern(pattern="fo.ur").to_str(),
                AutoQueuePattern(pattern="fi\"ve").to_str(),
                AutoQueuePattern(pattern="si'x").to_str()
            ],
            dct["patterns"]
        )

    def test_to_and_from_str(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="one"))
        persist.add_pattern(AutoQueuePattern(pattern="two"))
        persist.add_pattern(AutoQueuePattern(pattern="th ree"))
        persist.add_pattern(AutoQueuePattern(pattern="fo.ur"))
        persist.add_pattern(AutoQueuePattern(pattern="fi\"ve"))
        persist.add_pattern(AutoQueuePattern(pattern="si'x"))

        persist_actual = AutoQueuePersist.from_str(persist.to_str())
        self.assertEqual(
            persist.patterns,
            persist_actual.patterns
        )

    def test_persist_read_error(self):
        # bad pattern
        content = """
        {
            "patterns": [
                "bad string"
            ]
        }
        """
        with self.assertRaises(PersistError):
            AutoQueuePersist.from_str(content)

        # empty json
        content = ""
        with self.assertRaises(PersistError):
            AutoQueuePersist.from_str(content)

        # missing keys
        content = "{}"
        with self.assertRaises(PersistError):
            AutoQueuePersist.from_str(content)

        # malformed
        content = "{"
        with self.assertRaises(PersistError):
            AutoQueuePersist.from_str(content)

    def test_from_str_rejects_malformed_shapes(self):
        with self.assertRaises(PersistError):
            AutoQueuePersist.from_str("""
            {
                "patterns": null
            }
            """)

        with self.assertRaises(PersistError):
            AutoQueuePersist.from_str("[]")

    def _assert_blocks_until_lock_released(self, lock, op, op_name):
        started = threading.Event()
        done = threading.Event()
        errors = []

        def run():
            started.set()
            try:
                op()
            except BaseException as error:
                errors.append(error)
            finally:
                done.set()

        thread = threading.Thread(target=run)
        thread.daemon = True
        with lock:
            thread.start()
            self.assertTrue(started.wait(1), f"{op_name}: worker thread never started")
            self.assertFalse(done.wait(0.1), f"{op_name}: operation did not block on the shared lock")
        thread.join(1)
        self.assertTrue(done.is_set(), f"{op_name}: operation did not finish after lock release")
        self.assertEqual([], errors, f"{op_name}: raised {errors}")

    def test_persist_listener_mutations_block_while_listener_lock_is_held(self):
        persist = AutoQueuePersist()
        listener = MagicMock()
        persist.add_listener(listener)
        persist.add_pattern(AutoQueuePattern(pattern="seed"))
        lock = persist._AutoQueuePersist__listeners_lock

        cases = [
            ("add_pattern", lambda: persist.add_pattern(AutoQueuePattern(pattern="new"))),
            ("remove_pattern", lambda: persist.remove_pattern(AutoQueuePattern(pattern="seed"))),
            ("add_listener", lambda: persist.add_listener(MagicMock())),
        ]
        for op_name, op in cases:
            with self.subTest(op=op_name):
                self._assert_blocks_until_lock_released(lock, op, op_name)

    def test_patterns_returns_snapshot_copy(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="one"))

        snapshot = persist.patterns
        persist.add_pattern(AutoQueuePattern(pattern="two"))
        persist.remove_pattern(AutoQueuePattern(pattern="one"))

        self.assertEqual({AutoQueuePattern(pattern="one")}, snapshot)
        self.assertEqual({AutoQueuePattern(pattern="two")}, persist.patterns)

    def test_new_pattern_listener_mutations_block_while_listener_lock_is_held(self):
        listener = AutoQueuePersistListener()
        listener.pattern_added(AutoQueuePattern(pattern="seed"))
        lock = listener._AutoQueuePersistListener__lock

        cases = [
            ("pattern_added", lambda: listener.pattern_added(AutoQueuePattern(pattern="new"))),
            ("pattern_removed", lambda: listener.pattern_removed(AutoQueuePattern(pattern="seed"))),
            ("drain_new_patterns", listener.drain_new_patterns),
        ]
        for op_name, op in cases:
            with self.subTest(op=op_name):
                self._assert_blocks_until_lock_released(lock, op, op_name)

    def test_drain_new_patterns_returns_copy_and_clears(self):
        listener = AutoQueuePersistListener()
        listener.pattern_added(AutoQueuePattern(pattern="one"))

        drained = listener.drain_new_patterns()

        self.assertEqual({AutoQueuePattern(pattern="one")}, drained)
        listener.pattern_added(AutoQueuePattern(pattern="two"))
        listener.pattern_removed(AutoQueuePattern(pattern="one"))
        self.assertEqual({AutoQueuePattern(pattern="one")}, drained)
        self.assertEqual({AutoQueuePattern(pattern="two")}, listener.new_patterns)

    def test_drain_does_not_drop_pattern_added_after_drain(self):
        listener = AutoQueuePersistListener()
        listener.pattern_added(AutoQueuePattern(pattern="first"))

        self.assertEqual({AutoQueuePattern(pattern="first")}, listener.drain_new_patterns())

        # A pattern added after the drain must survive to the next cycle.
        listener.pattern_added(AutoQueuePattern(pattern="second"))
        self.assertEqual({AutoQueuePattern(pattern="second")}, listener.drain_new_patterns())


class TestAutoQueue(unittest.TestCase):
    def setUp(self):
        self.logger = logging.getLogger(TestAutoQueue.__name__)
        handler = logging.StreamHandler(sys.stdout)
        self.logger.addHandler(handler)
        self.addCleanup(self.logger.removeHandler, handler)
        self.logger.setLevel(logging.DEBUG)
        formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(name)s - %(message)s")
        handler.setFormatter(formatter)

        self.context = MagicMock()

        self.context.config = Config()
        self.context.config.autoqueue.enabled = True
        self.context.config.autoqueue.patterns_only = True
        self.context.config.autoqueue.auto_extract = True
        self.context.path_pair_manager = None
        self.context.logger = self.logger
        self.context.breadcrumb_trace = MagicMock()
        self.controller = MagicMock()
        self.controller.get_model_files_and_add_listener = MagicMock()
        self.controller.queue_command = MagicMock()
        self.model_listener = None
        self.initial_model = []
        self._include_listener_events_in_model = True

        def get_model():
            if self.initial_model or not self._include_listener_events_in_model or self.model_listener is None:
                return self.initial_model
            return self.model_listener.new_files + [new_file for _, new_file in self.model_listener.modified_files]

        def get_model_and_capture_listener(listener: IModelListener):
            self.model_listener = listener
            return get_model()

        self.controller.get_model_files.side_effect = get_model
        self.controller._get_model_root_references.side_effect = get_model
        self.controller.get_model_files_and_add_listener.side_effect = get_model_and_capture_listener
        self.controller.is_file_stopped.return_value = False
        self.controller.is_owned_incomplete_transfer.return_value = False
        self.controller.has_current_process_final_publication.return_value = False

    def test_idle_process_does_not_snapshot_model(self):
        auto_queue = AutoQueue(self.context, AutoQueuePersist(), self.controller)
        self.controller.get_model_files.reset_mock()

        auto_queue.process()
        auto_queue.process()

        self.controller.get_model_files.assert_not_called()

    def test_idle_process_emits_one_unchanged_cycle_breadcrumb(self):
        auto_queue = AutoQueue(self.context, AutoQueuePersist(), self.controller)

        auto_queue.process()
        auto_queue.process()

        cycle_calls = [
            call for call in self.context.breadcrumb_trace.record.call_args_list
            if len(call.args) >= 2 and call.args[1] == "auto_queue_cycle"
        ]
        self.assertEqual(1, len(cycle_calls))

    def test_idle_process_keeps_deferred_lineage_without_snapshot(self):
        auto_queue = AutoQueue(self.context, AutoQueuePersist(), self.controller)
        deferred_file_id = "deferred-file"
        initial_file_id = "initial-file"
        auto_queue._AutoQueue__deferred_remote_delete_file_ids.add(deferred_file_id)
        auto_queue._AutoQueue__initial_reconciliation_file_ids.add(initial_file_id)
        self.controller.get_model_files.reset_mock()

        auto_queue.process()

        self.controller.get_model_files.assert_not_called()
        self.assertEqual(
            {deferred_file_id},
            auto_queue._AutoQueue__deferred_remote_delete_file_ids,
        )
        self.assertEqual(
            {initial_file_id},
            auto_queue._AutoQueue__initial_reconciliation_file_ids,
        )

    def test_removed_file_clears_lineage_without_snapshot(self):
        auto_queue = AutoQueue(self.context, AutoQueuePersist(), self.controller)
        removed_file = ModelFile("Removed", False)
        auto_queue._AutoQueue__deferred_remote_delete_file_ids.add(removed_file.file_id)
        auto_queue._AutoQueue__initial_reconciliation_file_ids.add(removed_file.file_id)
        self.model_listener.file_removed(removed_file)
        self.controller.get_model_files.reset_mock()

        auto_queue.process()

        self.controller.get_model_files.assert_not_called()
        self.assertNotIn(
            removed_file.file_id,
            auto_queue._AutoQueue__deferred_remote_delete_file_ids,
        )
        self.assertNotIn(
            removed_file.file_id,
            auto_queue._AutoQueue__initial_reconciliation_file_ids,
        )

    def test_reintroduced_file_does_not_inherit_removed_lineage(self):
        self.context.config.autoqueue.patterns_only = False
        self.context.config.autoqueue.auto_delete_remote = True
        auto_queue = AutoQueue(self.context, AutoQueuePersist(), self.controller)

        removed_file = ModelFile("Release", False)
        auto_queue._AutoQueue__deferred_remote_delete_file_ids.add(removed_file.file_id)
        auto_queue._AutoQueue__initial_reconciliation_file_ids.add(removed_file.file_id)
        self.model_listener.file_removed(removed_file)
        auto_queue.process()

        old_file = ModelFile("Release", False)
        old_file.state = ModelFile.State.DEFAULT
        old_file.remote_size = 100
        new_file = ModelFile("Release", False)
        new_file.state = ModelFile.State.DOWNLOADED
        new_file.local_size = 100
        new_file.remote_size = 100
        self.model_listener.file_updated(old_file, new_file)

        auto_queue.process()

        self.controller.queue_command.assert_called_once_with(unittest.mock.ANY)
        command = self.controller.queue_command.call_args[0][0]
        self.assertEqual(Controller.Command.Action.DELETE_REMOTE, command.action)
        self.assertEqual(new_file.file_id, command.filename)

    def test_active_process_reuses_one_model_snapshot(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="File.One"))
        auto_queue = AutoQueue(self.context, persist, self.controller)

        file_one = ModelFile("File.One", True)
        file_one.remote_size = 100
        self.model_listener.file_added(file_one)
        self.controller.get_model_files.reset_mock()
        self.controller._get_model_root_references.reset_mock()

        auto_queue.process()

        self.controller.get_model_files.assert_not_called()
        self.controller._get_model_root_references.assert_called_once_with()

    def _set_enabled_path_pairs(self, *pairs):
        path_pair_manager = MagicMock()
        path_pair_manager.get_enabled_pairs.return_value = list(pairs)
        self.context.path_pair_manager = path_pair_manager
        return path_pair_manager

    def test_matching_new_files_are_queued(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="File.One"))
        persist.add_pattern(AutoQueuePattern(pattern="File.Two"))
        persist.add_pattern(AutoQueuePattern(pattern="File.Three"))

        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)

        file_one = ModelFile("File.One", True)
        file_one.remote_size = 100
        file_two = ModelFile("File.Two", True)
        file_two.remote_size = 200
        file_three = ModelFile("File.Three", True)
        file_three.remote_size = 300

        self.model_listener.file_added(file_one)
        auto_queue.process()
        command = self.controller.queue_command.call_args[0][0]
        self.assertEqual(Controller.Command.Action.QUEUE, command.action)
        self.assertEqual("File.One", command.filename)

        self.model_listener.file_added(file_two)
        auto_queue.process()
        command = self.controller.queue_command.call_args[0][0]
        self.assertEqual(Controller.Command.Action.QUEUE, command.action)
        self.assertEqual("File.Two", command.filename)

        self.model_listener.file_added(file_three)
        auto_queue.process()
        command = self.controller.queue_command.call_args[0][0]
        self.assertEqual(Controller.Command.Action.QUEUE, command.action)
        self.assertEqual("File.Three", command.filename)

        # All at once
        self.model_listener.file_added(file_one)
        self.model_listener.file_added(file_two)
        self.model_listener.file_added(file_three)
        auto_queue.process()
        calls = self.controller.queue_command.call_args_list[-3:]
        commands = [calls[i][0][0] for i in range(3)]
        self.assertEqual(set([Controller.Command.Action.QUEUE]*3), {c.action for c in commands})
        self.assertEqual({"File.One", "File.Two", "File.Three"}, {c.filename for c in commands})

    def test_empty_remote_directory_is_not_auto_queued_but_zero_byte_file_is(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="empty"))
        persist.add_pattern(AutoQueuePattern(pattern="zero"))
        auto_queue = AutoQueue(self.context, persist, self.controller)

        empty_dir = ModelFile("empty", True)
        empty_dir.remote_size = 0
        empty_dir.local_size = 0
        self.model_listener.file_added(empty_dir)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

        zero_file = ModelFile("zero", False)
        zero_file.remote_size = 0
        self.model_listener.file_added(zero_file)
        auto_queue.process()

        self.controller.queue_command.assert_called_once_with(unittest.mock.ANY)
        command = self.controller.queue_command.call_args[0][0]
        self.assertEqual(Controller.Command.Action.QUEUE, command.action)
        self.assertEqual("zero", command.filename)

    def test_present_zero_byte_local_file_is_not_auto_queued_against_nonzero_remote(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="zero-local"))
        auto_queue = AutoQueue(self.context, persist, self.controller)

        file = ModelFile("zero-local", False)
        file.local_size = 0
        file.remote_size = 10
        self.model_listener.file_added(file)

        auto_queue.process()

        self.assertTrue(file.local_present)
        self.controller.queue_command.assert_not_called()

    def test_empty_remote_directory_becoming_transferable_at_same_size_is_auto_queued(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="empty"))
        auto_queue = AutoQueue(self.context, persist, self.controller)

        old_dir = ModelFile("empty", True)
        old_dir.remote_present = True
        old_dir.remote_size = 0
        old_dir.remote_has_transferable_content = False

        new_dir = ModelFile("empty", True)
        new_dir.remote_present = True
        new_dir.remote_size = 0
        new_dir.remote_has_transferable_content = True

        self.model_listener.file_updated(old_dir, new_dir)
        auto_queue.process()

        self.controller.queue_command.assert_called_once_with(unittest.mock.ANY)
        command = self.controller.queue_command.call_args[0][0]
        self.assertEqual(Controller.Command.Action.QUEUE, command.action)
        self.assertEqual("empty", command.filename)

    def test_process_records_auto_queue_breadcrumb_summary(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="File.One"))

        auto_queue = AutoQueue(self.context, persist, self.controller)

        file_one = ModelFile("File.One", True)
        file_one.remote_size = 100
        self.model_listener.file_added(file_one)

        auto_queue.process()

        cycle_call = next(
            (
                call for call in self.context.breadcrumb_trace.record.call_args_list
                if len(call.args) >= 2 and call.args[1] == "auto_queue_cycle"
            ),
            None
        )
        self.assertIsNotNone(cycle_call)
        details = cycle_call.args[2]
        self.assertEqual(1, details["new_queue_candidates"])
        self.assertEqual(0, details["modified_queue_candidates"])
        self.assertEqual(1, details["queue_count"])
        self.assertEqual(0, details["extract_count"])
        self.assertEqual(True, details["patterns_only"])
        self.assertEqual(True, details["auto_extract_enabled"])
        self.assertEqual({}, details["queue_blocked_reason_counts"])
        self.assertEqual({"state_not_downloaded": 1}, details["extract_blocked_reason_counts"])
        self.assertEqual(1, len(details["blocked_samples"]))
        self.assertEqual("state_not_downloaded", details["blocked_samples"][0]["reason"])

    def test_auto_queue_candidate_breadcrumbs_are_opaque_and_correlated(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="show*"))
        trace = BreadcrumbTraceCollector(lambda: True, max_entries=32)
        self.context.breadcrumb_trace = trace
        auto_queue = AutoQueue(self.context, persist, self.controller)

        selected = ModelFile("show.s01e01.mkv", False)
        selected.remote_size = 100
        blocked = ModelFile("private-unmatched.mkv", False)
        blocked.remote_size = 100
        self.model_listener.file_added(selected)
        self.model_listener.file_added(blocked)

        auto_queue.process()

        events = trace.query_events(category="auto_queue")["events"]
        candidates = [
            event for event in events if event["message"] == "auto_queue_candidate"
            and event["details"]["lane"] == "queue"
        ]
        self.assertEqual(2, len(candidates))
        by_decision = {event["details"]["decision"]: event for event in candidates}
        self.assertEqual("eligible", by_decision["selected"]["details"]["reason"])
        self.assertEqual("pattern_no_match", by_decision["blocked"]["details"]["reason"])
        expected_correlation = "fractional-mtime:{}".format(
            opaque_trace_correlation(selected.file_id),
        )
        self.assertEqual(expected_correlation, by_decision["selected"]["corr_id"])
        self.assertTrue(by_decision["selected"]["flow_id"].startswith("autoq:1:queue:"))
        self.assertNotIn("show.s01e01.mkv", str(events))
        self.assertNotIn("private-unmatched.mkv", str(events))
        self.assertNotIn("file_id", by_decision["blocked"]["details"])
        self.assertNotIn("file_name", by_decision["blocked"]["details"])

    def test_auto_queue_candidate_breadcrumb_is_gated_before_identity_hashing(self):
        auto_queue = AutoQueue(self.context, AutoQueuePersist(), self.controller)
        disabled = BreadcrumbTraceCollector(
            lambda: True, max_entries=16, policy={"default": "off"},
        )
        auto_queue._AutoQueue__breadcrumb_trace = disabled.create_emitter()
        candidate = ModelFile("private-candidate.mkv", False)

        with patch(
                "controller.auto_queue.opaque_trace_correlation",
                side_effect=AssertionError("disabled candidate trace hashed identity"),
        ):
            auto_queue._AutoQueue__record_candidate_decision(
                "queue", candidate, "selected", "eligible",
            )

        self.assertEqual([], disabled.snapshot()["entries"])

    def test_auto_queue_breadcrumb_gate_skips_lazy_details_and_emits_when_enabled(self):
        auto_queue = AutoQueue(self.context, AutoQueuePersist(), self.controller)
        disabled = BreadcrumbTraceCollector(
            lambda: True, max_entries=16, policy={"default": "off"},
        )
        auto_queue._AutoQueue__breadcrumb_trace = disabled.create_emitter()
        details = MagicMock(side_effect=AssertionError("disabled auto-queue breadcrumb built details"))
        auto_queue._AutoQueue__record_breadcrumb("auto_queue_cycle", details)
        details.assert_not_called()
        self.assertEqual([], disabled.snapshot()["entries"])

        enabled = BreadcrumbTraceCollector(lambda: True, max_entries=16)
        auto_queue._AutoQueue__breadcrumb_trace = enabled.create_emitter()
        auto_queue._AutoQueue__record_breadcrumb(
            "auto_queue_cycle", lambda: {"sentinel": "emitted"},
        )
        entry = enabled.snapshot()["entries"][0]
        self.assertEqual("auto_queue", entry["category"])
        self.assertEqual("emitted", entry["details"]["sentinel"])

    def test_process_records_blocked_reason_counts_for_stopped_and_pattern_mismatch(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="show*"))

        auto_queue = AutoQueue(self.context, persist, self.controller)

        stopped_file = ModelFile("show.s01e01.mkv", False)
        stopped_file.remote_size = 100
        missing_pattern = ModelFile("movie.mkv", False)
        missing_pattern.remote_size = 100
        extract_miss = ModelFile("archive.zip", False)
        extract_miss.state = ModelFile.State.DOWNLOADED
        extract_miss.local_size = 500
        extract_miss.remote_size = 500
        extract_miss.is_extractable = True

        self.controller.is_file_stopped.side_effect = lambda file_id: file_id == stopped_file.file_id

        self.model_listener.file_added(stopped_file)
        self.model_listener.file_added(missing_pattern)
        self.model_listener.file_added(extract_miss)

        auto_queue.process()

        cycle_call = next(
            (
                call for call in self.context.breadcrumb_trace.record.call_args_list
                if len(call.args) >= 2 and call.args[1] == "auto_queue_cycle"
            ),
            None
        )
        self.assertIsNotNone(cycle_call)
        details = cycle_call.args[2]
        self.assertEqual(
            {"explicitly_stopped": 1, "pattern_no_match": 1, "state_not_default": 1},
            details["queue_blocked_reason_counts"]
        )
        self.assertEqual({"state_not_downloaded": 2, "pattern_no_match": 1}, details["extract_blocked_reason_counts"])
        self.assertTrue(any(sample["reason"] == "explicitly_stopped" for sample in details["blocked_samples"]))

    def test_auto_queue_commands_include_flow_id_and_origin(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="show*"))

        auto_queue = AutoQueue(self.context, persist, self.controller)

        file_one = ModelFile("show.s01e01.mkv", False)
        file_one.remote_size = 100

        self.model_listener.file_added(file_one)
        auto_queue.process()

        command = self.controller.queue_command.call_args[0][0]
        self.assertEqual("auto_queue", command.origin)
        self.assertTrue(command.flow_id.startswith("autoq:1:QUEUE:"))

    def test_process_failure_restores_drained_new_patterns_for_next_cycle(self):
        persist = AutoQueuePersist()

        file_one = ModelFile("File.One", True)
        file_one.remote_size = 100
        self.initial_model = [file_one]

        auto_queue = AutoQueue(self.context, persist, self.controller)
        persist.add_pattern(AutoQueuePattern(pattern="File.One"))
        self.controller.queue_command.side_effect = RuntimeError("queue boom")

        with self.assertRaises(RuntimeError):
            auto_queue.process()

        self.assertEqual(
            {AutoQueuePattern(pattern="File.One")},
            auto_queue._AutoQueue__persist_listener.new_patterns,
        )

        self.controller.queue_command.side_effect = None
        self.controller.queue_command.reset_mock()

        auto_queue.process()

        self.assertEqual(1, self.controller.queue_command.call_count)
        command = self.controller.queue_command.call_args[0][0]
        self.assertEqual(Controller.Command.Action.QUEUE, command.action)
        self.assertEqual("File.One", command.filename)

    def test_matching_initial_files_are_queued(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="File.One"))
        persist.add_pattern(AutoQueuePattern(pattern="File.Two"))
        persist.add_pattern(AutoQueuePattern(pattern="File.Three"))

        file_one = ModelFile("File.One", True)
        file_one.remote_size = 100
        file_two = ModelFile("File.Two", True)
        file_two.remote_size = 200
        file_three = ModelFile("File.Three", True)
        file_three.remote_size = 300
        file_four = ModelFile("File.Four", True)
        file_four.remote_size = 400
        file_five = ModelFile("File.Five", True)
        file_five.remote_size = 500

        self.initial_model = [file_one, file_two, file_three, file_four, file_five]

        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)

        auto_queue.process()

        calls = self.controller.queue_command.call_args_list
        self.assertEqual(3, len(calls))
        commands = [calls[i][0][0] for i in range(3)]
        self.assertEqual(set([Controller.Command.Action.QUEUE]*3), {c.action for c in commands})
        self.assertEqual({"File.One", "File.Two", "File.Three"}, {c.filename for c in commands})

    def test_non_matches(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="One"))
        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)
        file_one = ModelFile("Two", True)
        file_one.remote_size = 100
        self.model_listener.file_added(file_one)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

    def test_matching_is_case_insensitive(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="FiLe.oNe"))

        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)
        file_one = ModelFile("File.One", True)
        file_one.remote_size = 100
        self.model_listener.file_added(file_one)
        auto_queue.process()
        command = self.controller.queue_command.call_args[0][0]
        self.assertEqual(Controller.Command.Action.QUEUE, command.action)
        self.assertEqual("File.One", command.filename)

        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="File.One"))
        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)
        file_one = ModelFile("FiLe.oNe", True)
        file_one.remote_size = 100
        self.model_listener.file_added(file_one)
        auto_queue.process()
        command = self.controller.queue_command.call_args[0][0]
        self.assertEqual(Controller.Command.Action.QUEUE, command.action)
        self.assertEqual("FiLe.oNe", command.filename)

    def test_partial_matches(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="file"))
        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)
        file_one = ModelFile("fileone", True)  # at start
        file_one.remote_size = 100
        file_two = ModelFile("twofile", True)  # at end
        file_two.remote_size = 100
        file_three = ModelFile("onefiletwo", True)  # in middle
        file_three.remote_size = 100
        file_four = ModelFile("fionele", True)  # no match
        file_four.remote_size = 100
        self.model_listener.file_added(file_one)
        self.model_listener.file_added(file_two)
        self.model_listener.file_added(file_three)
        self.model_listener.file_added(file_four)
        auto_queue.process()
        self.assertEqual(3, self.controller.queue_command.call_count)
        commands = [call[0][0] for call in self.controller.queue_command.call_args_list]
        commands_dict = {command.filename: command for command in commands}
        self.assertTrue("fileone" in commands_dict)
        self.assertEqual(Controller.Command.Action.QUEUE, commands_dict["fileone"].action)
        self.assertTrue("twofile" in commands_dict)
        self.assertEqual(Controller.Command.Action.QUEUE, commands_dict["twofile"].action)
        self.assertTrue("onefiletwo" in commands_dict)
        self.assertEqual(Controller.Command.Action.QUEUE, commands_dict["onefiletwo"].action)

    def test_wildcard_at_start_matches(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="*.mkv"))
        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)
        file_one = ModelFile("File.One.mkv", True)
        file_one.remote_size = 100
        file_two = ModelFile("File.Two.jpg", True)
        file_two.remote_size = 100
        file_three = ModelFile(".mkvFile.Three", True)
        file_three.remote_size = 100
        file_four = ModelFile("FileFour.mkv", True)
        file_four.remote_size = 100
        file_five = ModelFile("FileFive.mkv.more", True)
        file_five.remote_size = 100
        self.model_listener.file_added(file_one)
        self.model_listener.file_added(file_two)
        self.model_listener.file_added(file_three)
        self.model_listener.file_added(file_four)
        self.model_listener.file_added(file_five)
        auto_queue.process()
        self.assertEqual(2, self.controller.queue_command.call_count)
        commands = [call[0][0] for call in self.controller.queue_command.call_args_list]
        commands_dict = {command.filename: command for command in commands}
        self.assertTrue("File.One.mkv" in commands_dict)
        self.assertEqual(Controller.Command.Action.QUEUE, commands_dict["File.One.mkv"].action)
        self.assertTrue("FileFour.mkv" in commands_dict)
        self.assertEqual(Controller.Command.Action.QUEUE, commands_dict["FileFour.mkv"].action)

    def test_wildcard_at_end_matches(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="File*"))
        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)
        file_one = ModelFile("File.One.mkv", True)
        file_one.remote_size = 100
        file_two = ModelFile("File.Two.jpg", True)
        file_two.remote_size = 100
        file_three = ModelFile(".mkvFile.Three", True)
        file_three.remote_size = 100
        file_four = ModelFile("FileFour.mkv", True)
        file_four.remote_size = 100
        file_five = ModelFile("FileFive.mkv.more", True)
        file_five.remote_size = 100
        self.model_listener.file_added(file_one)
        self.model_listener.file_added(file_two)
        self.model_listener.file_added(file_three)
        self.model_listener.file_added(file_four)
        self.model_listener.file_added(file_five)
        auto_queue.process()
        self.assertEqual(4, self.controller.queue_command.call_count)
        commands = [call[0][0] for call in self.controller.queue_command.call_args_list]
        commands_dict = {command.filename: command for command in commands}
        self.assertTrue("File.One.mkv" in commands_dict)
        self.assertEqual(Controller.Command.Action.QUEUE, commands_dict["File.One.mkv"].action)
        self.assertTrue("File.Two.jpg" in commands_dict)
        self.assertEqual(Controller.Command.Action.QUEUE, commands_dict["File.Two.jpg"].action)
        self.assertTrue("FileFour.mkv" in commands_dict)
        self.assertEqual(Controller.Command.Action.QUEUE, commands_dict["FileFour.mkv"].action)
        self.assertTrue("FileFive.mkv.more" in commands_dict)
        self.assertEqual(Controller.Command.Action.QUEUE, commands_dict["FileFive.mkv.more"].action)

    def test_wildcard_in_middle_matches(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="*mkv*"))
        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)
        file_one = ModelFile("File.One.mkv", True)
        file_one.remote_size = 100
        file_two = ModelFile("File.Two.jpg", True)
        file_two.remote_size = 100
        file_three = ModelFile(".mkvFile.Three", True)
        file_three.remote_size = 100
        file_four = ModelFile("FileFour.mkv", True)
        file_four.remote_size = 100
        file_five = ModelFile("FileFive.mkv.more", True)
        file_five.remote_size = 100
        self.model_listener.file_added(file_one)
        self.model_listener.file_added(file_two)
        self.model_listener.file_added(file_three)
        self.model_listener.file_added(file_four)
        self.model_listener.file_added(file_five)
        auto_queue.process()
        self.assertEqual(4, self.controller.queue_command.call_count)
        commands = [call[0][0] for call in self.controller.queue_command.call_args_list]
        commands_dict = {command.filename: command for command in commands}
        self.assertTrue("File.One.mkv" in commands_dict)
        self.assertEqual(Controller.Command.Action.QUEUE, commands_dict["File.One.mkv"].action)
        self.assertTrue(".mkvFile.Three" in commands_dict)
        self.assertEqual(Controller.Command.Action.QUEUE, commands_dict[".mkvFile.Three"].action)
        self.assertTrue("FileFour.mkv" in commands_dict)
        self.assertEqual(Controller.Command.Action.QUEUE, commands_dict["FileFour.mkv"].action)
        self.assertTrue("FileFive.mkv.more" in commands_dict)
        self.assertEqual(Controller.Command.Action.QUEUE, commands_dict["FileFive.mkv.more"].action)

    def test_wildcard_matches_are_case_insensitive(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="*.mkv"))
        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)
        file_one = ModelFile("File.One.mKV", True)
        file_one.remote_size = 100
        file_two = ModelFile("File.Two.jpg", True)
        file_two.remote_size = 100
        file_three = ModelFile(".mkvFile.Three", True)
        file_three.remote_size = 100
        file_four = ModelFile("FileFour.MKV", True)
        file_four.remote_size = 100
        file_five = ModelFile("FileFive.mkv.more", True)
        file_five.remote_size = 100
        self.model_listener.file_added(file_one)
        self.model_listener.file_added(file_two)
        self.model_listener.file_added(file_three)
        self.model_listener.file_added(file_four)
        self.model_listener.file_added(file_five)
        auto_queue.process()
        self.assertEqual(2, self.controller.queue_command.call_count)
        commands = [call[0][0] for call in self.controller.queue_command.call_args_list]
        commands_dict = {command.filename: command for command in commands}
        self.assertTrue("File.One.mKV" in commands_dict)
        self.assertEqual(Controller.Command.Action.QUEUE, commands_dict["File.One.mKV"].action)
        self.assertTrue("FileFour.MKV" in commands_dict)
        self.assertEqual(Controller.Command.Action.QUEUE, commands_dict["FileFour.MKV"].action)

    def test_matching_local_files_are_not_queued(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="File.One"))
        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)
        file_one = ModelFile("File.One", True)
        file_one.remote_size = None
        file_one.local_size = 100
        self.model_listener.file_added(file_one)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

    def test_matching_deleted_files_are_not_queued(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="File.One"))
        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)
        file_one = ModelFile("File.One", True)
        file_one.remote_size = 100
        file_one.local_size = None
        file_one.state = ModelFile.State.DELETED
        self.model_listener.file_added(file_one)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

    def test_matching_downloading_files_are_not_queued(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="File.One"))
        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)
        file_one = ModelFile("File.One", True)
        file_one.remote_size = 100
        file_one.local_size = 0
        file_one.state = ModelFile.State.DOWNLOADING
        self.model_listener.file_added(file_one)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()
        file_one_new = ModelFile("File.One", True)
        file_one_new.remote_size = 100
        file_one_new.local_size = 50
        file_one_new.state = ModelFile.State.DOWNLOADING
        self.model_listener.file_updated(file_one, file_one_new)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

    def test_matching_queued_files_are_not_queued(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="File.One"))
        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)
        file_one = ModelFile("File.One", True)
        file_one.remote_size = 100
        file_one.state = ModelFile.State.QUEUED
        self.model_listener.file_added(file_one)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

    def test_matching_downloaded_files_are_not_queued(self):
        # Disable auto-extract
        self.context.config.autoqueue.auto_extract = False

        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="File.One"))
        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)
        file_one = ModelFile("File.One", True)
        file_one.remote_size = 100
        file_one.state = ModelFile.State.DOWNLOADED
        self.model_listener.file_added(file_one)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

    def test_auto_queued_file_not_re_queued_after_stopping(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="File.One"))
        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)
        file_one = ModelFile("File.One", True)
        file_one.remote_size = 100
        self.model_listener.file_added(file_one)
        auto_queue.process()
        self.controller.queue_command.assert_called_once_with(unittest.mock.ANY)
        command = self.controller.queue_command.call_args[0][0]
        self.assertEqual(Controller.Command.Action.QUEUE, command.action)
        self.assertEqual("File.One", command.filename)

        file_one_updated = ModelFile("File.One", True)
        file_one_updated.remote_size = 100
        file_one_updated.local_size = 50
        self.model_listener.file_updated(file_one, file_one_updated)
        auto_queue.process()
        self.controller.queue_command.assert_called_once_with(unittest.mock.ANY)

    def test_partial_file_is_not_auto_queued_after_remote_discovery(self):
        # Test that a partial local file is not auto-queued when discovered on remote some time later
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="File.One"))
        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)

        # Local discovery
        file_one = ModelFile("File.One", True)
        file_one.local_size = 100
        self.model_listener.file_added(file_one)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

        # Remote discovery
        file_one_new = ModelFile("File.One", True)
        file_one_new.local_size = 100
        file_one_new.remote_size = 200
        self.model_listener.file_updated(file_one, file_one_new)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

    def test_partial_file_is_not_auto_queued_after_actual_remote_update(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="File.One"))
        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)

        file_one = ModelFile("File.One", True)
        file_one.local_size = 100
        file_one.remote_size = 150
        self.model_listener.file_added(file_one)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

        file_one_new = ModelFile("File.One", True)
        file_one_new.local_size = 100
        file_one_new.remote_size = 200
        self.model_listener.file_updated(file_one, file_one_new)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

    def test_actual_remote_update_queues_new_remote_only_branch_under_local_root(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="sample"))
        auto_queue = AutoQueue(self.context, persist, self.controller)

        old_root = ModelFile("sample", True)
        old_root.remote_size = 40
        old_root.local_size = 60
        old_root.remote_present = True
        old_root.local_present = True
        old_root.remote_has_transferable_content = True
        new_root = ModelFile("sample", True)
        new_root.remote_size = 80
        new_root.local_size = 60
        new_root.remote_present = True
        new_root.local_present = True
        new_root.remote_has_transferable_content = True
        new_branch = ModelFile("arrived", True)
        new_branch.remote_size = 40
        new_branch.remote_present = True
        new_branch.remote_has_transferable_content = True
        new_leaf = ModelFile("remote.bin", False)
        new_leaf.remote_size = 40
        new_leaf.remote_present = True
        new_leaf.remote_has_transferable_content = True
        new_branch.add_child(new_leaf)
        new_root.add_child(new_branch)

        model = Model()
        model.add_file(old_root)
        model.add_listener(self.model_listener)
        model.update_file(new_root)
        old_snapshot, new_snapshot = self.model_listener.modified_files[0]
        self.assertIsNot(old_root, old_snapshot)
        self.assertIsNot(new_root, new_snapshot)
        self.assertEqual([], old_snapshot.get_children())
        copied_leaf = new_snapshot.get_children()[0].get_children()[0]
        self.assertIsNot(new_leaf, copied_leaf)
        self.assertEqual(40, copied_leaf.remote_size)
        # Buffered delivery may include a later same-root update whose old
        # tree already contains the branch. The strongest proof must survive.
        later_root = ModelFile("sample", True)
        later_root.remote_size = 81
        later_root.local_size = 60
        later_root.remote_present = later_root.local_present = True
        later_root.remote_has_transferable_content = True
        later_branch = ModelFile("arrived", True)
        later_branch.remote_size = 40
        later_branch.remote_present = True
        later_branch.remote_has_transferable_content = True
        later_leaf = ModelFile("remote.bin", False)
        later_leaf.remote_size = 41
        later_leaf.remote_present = True
        later_leaf.remote_has_transferable_content = True
        later_branch.add_child(later_leaf)
        later_root.add_child(later_branch)
        model.update_file(later_root)
        auto_queue.process()
        self.controller.queue_command.assert_called_once_with(unittest.mock.ANY)
        self.assertEqual(new_root.file_id, self.controller.queue_command.call_args[0][0].filename)
        auto_queue.process()
        self.controller.queue_command.assert_called_once()

    def test_actual_remote_update_does_not_queue_same_path_growth_under_local_root(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="sample"))
        auto_queue = AutoQueue(self.context, persist, self.controller)

        old_root = ModelFile("sample", True)
        old_root.remote_size = 40
        old_root.local_size = 40
        old_root.remote_present = old_root.local_present = True
        old_root.remote_has_transferable_content = True
        old_leaf = ModelFile("same.bin", False)
        old_leaf.remote_size = old_leaf.local_size = 40
        old_leaf.remote_present = old_leaf.local_present = True
        old_leaf.remote_has_transferable_content = True
        old_root.add_child(old_leaf)
        new_root = ModelFile("sample", True)
        new_root.remote_size = 80
        new_root.local_size = 40
        new_root.remote_present = new_root.local_present = True
        new_root.remote_has_transferable_content = True
        new_leaf = ModelFile("same.bin", False)
        new_leaf.remote_size = 80
        new_leaf.local_size = 40
        new_leaf.remote_present = new_leaf.local_present = True
        new_leaf.remote_has_transferable_content = True
        new_root.add_child(new_leaf)

        self.model_listener.file_updated(old_root, new_root)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

    def test_remote_discovery_with_stale_size_and_local_root_does_not_bypass_queue_gate(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="sample"))
        auto_queue = AutoQueue(self.context, persist, self.controller)
        old_root = ModelFile("sample", True)
        old_root.remote_size = 40
        old_root.remote_present = False
        old_root.local_size = 60
        old_root.local_present = True
        new_root = ModelFile("sample", True)
        new_root.remote_size = 80
        new_root.remote_present = True
        new_root.local_size = 60
        new_root.local_present = True
        new_root.remote_has_transferable_content = True
        branch = ModelFile("arrived", False)
        branch.remote_size = 40
        branch.remote_present = True
        branch.remote_has_transferable_content = True
        new_root.add_child(branch)

        self.model_listener.file_updated(old_root, new_root)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

    def test_nested_new_branch_queues_but_local_or_type_collision_does_not(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="sample"))
        auto_queue = AutoQueue(self.context, persist, self.controller)
        old_root = ModelFile("sample", True)
        old_root.remote_size = 40
        old_root.local_size = 40
        old_root.remote_has_transferable_content = True
        old_dir = ModelFile("existing", True)
        old_dir.remote_size = 40
        old_dir.remote_has_transferable_content = True
        old_root.add_child(old_dir)
        new_root = ModelFile("sample", True)
        new_root.remote_size = 80
        new_root.local_size = 40
        new_root.remote_has_transferable_content = True
        new_dir = ModelFile("existing", True)
        new_dir.remote_size = 80
        new_dir.remote_has_transferable_content = True
        nested = ModelFile("arrived", False)
        nested.remote_size = 40
        nested.remote_has_transferable_content = True
        new_dir.add_child(nested)
        new_root.add_child(new_dir)
        self.model_listener.file_updated(old_root, new_root)
        auto_queue.process()
        self.controller.queue_command.assert_called_once_with(unittest.mock.ANY)

    def test_type_collision_with_local_present_branch_does_not_bypass_autoqueue(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="sample"))
        auto_queue = AutoQueue(self.context, persist, self.controller)
        old_root = ModelFile("sample", True)
        old_root.remote_size = 40
        old_root.local_size = 40
        old_root.remote_has_transferable_content = True
        old_child = ModelFile("collision", False)
        old_child.remote_size = 40
        old_child.remote_has_transferable_content = True
        old_root.add_child(old_child)
        new_root = ModelFile("sample", True)
        new_root.remote_size = 80
        new_root.local_size = 40
        new_root.remote_has_transferable_content = True
        collision = ModelFile("collision", True)
        collision.remote_size = 80
        collision.local_size = 40
        collision.remote_has_transferable_content = True
        nested = ModelFile("arrived", False)
        nested.remote_size = 40
        nested.remote_has_transferable_content = True
        collision.add_child(nested)
        new_root.add_child(collision)

        self.model_listener.file_updated(old_root, new_root)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

    def test_local_only_startup_then_remote_discovery_is_not_an_actual_update(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="sample"))
        auto_queue = AutoQueue(self.context, persist, self.controller)

        local_only = ModelFile("sample", True)
        local_only.local_size = 60
        local_only.local_present = True
        discovered = ModelFile("sample", True)
        discovered.local_size = 60
        discovered.local_present = True
        discovered.remote_size = 100
        discovered.remote_present = True
        discovered.remote_has_transferable_content = True

        self.model_listener.file_updated(local_only, discovered)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

    def test_local_only_size_change_is_not_remote_discovery(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="sample"))
        auto_queue = AutoQueue(self.context, persist, self.controller)

        old_file = ModelFile("sample", True)
        old_file.local_size = 60
        old_file.local_present = True
        new_file = ModelFile("sample", True)
        new_file.local_size = 80
        new_file.local_present = True

        self.model_listener.file_updated(old_file, new_file)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

    def test_owned_incomplete_directory_is_requeued_after_remote_subtree_growth(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="sample"))
        auto_queue = AutoQueue(self.context, persist, self.controller)

        active_root = ModelFile("sample", True)
        active_root.remote_size = 200
        active_root.local_size = 100
        active_root.state = ModelFile.State.DOWNLOADING
        active_subtree = ModelFile("subtree-c", True)
        active_subtree.remote_size = 100
        stable_leaf = ModelFile("stable-leaf", False)
        stable_leaf.remote_size = 100
        stable_leaf.local_size = 50
        active_subtree.add_child(stable_leaf)
        active_root.add_child(active_subtree)

        grown_root = ModelFile("sample", True)
        grown_root.remote_size = 200
        grown_root.local_size = 100
        grown_root.state = ModelFile.State.DOWNLOADING
        grown_subtree = ModelFile("subtree-c", True)
        grown_subtree.remote_size = 100
        grown_stable_leaf = ModelFile("stable-leaf", False)
        grown_stable_leaf.remote_size = 100
        grown_subtree.add_child(grown_stable_leaf)
        grown_root.add_child(grown_subtree)
        arrived_subtree = ModelFile("subtree-a", True)
        arrived_subtree.remote_size = 100
        arrived_leaf = ModelFile("arrived-leaf", False)
        arrived_leaf.remote_size = 100
        arrived_subtree.add_child(arrived_leaf)
        grown_root.add_child(arrived_subtree)

        partial_root = ModelFile("sample", True)
        partial_root.remote_size = 200
        partial_root.local_size = 150
        partial_root.state = ModelFile.State.DEFAULT
        partial_subtree = ModelFile("subtree-c", True)
        partial_subtree.remote_size = 100
        partial_stable_leaf = ModelFile("stable-leaf", False)
        partial_stable_leaf.remote_size = 100
        partial_stable_leaf.local_size = 100
        partial_subtree.add_child(partial_stable_leaf)
        partial_root.add_child(partial_subtree)
        partial_arrived_subtree = ModelFile("subtree-a", True)
        partial_arrived_subtree.remote_size = 100
        partial_arrived_leaf = ModelFile("arrived-leaf", False)
        partial_arrived_leaf.remote_size = 100
        partial_arrived_subtree.add_child(partial_arrived_leaf)
        partial_root.add_child(partial_arrived_subtree)

        self.controller.is_owned_incomplete_transfer.side_effect = (
            lambda file: file.file_id == partial_root.file_id
        )

        # A new remote subtree appears while the parent mirror is active.
        self.model_listener.file_updated(active_root, grown_root)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()
        self.assertEqual(1, len(auto_queue._AutoQueue__model_listener.modified_files))

        # The job then disappears.  The retained remote-growth event is
        # evaluated against the fresh pending-completion model state.
        self.model_listener.file_updated(grown_root, partial_root)
        auto_queue.process()

        self.controller.queue_command.assert_called_once_with(unittest.mock.ANY)
        command = self.controller.queue_command.call_args[0][0]
        self.assertEqual(Controller.Command.Action.QUEUE, command.action)
        self.assertEqual(partial_root.file_id, command.filename)
        self.assertEqual([], auto_queue._AutoQueue__model_listener.modified_files)
        auto_queue.process()
        self.controller.queue_command.assert_called_once_with(unittest.mock.ANY)

    def test_owned_incomplete_directory_ordinary_completion_does_not_requeue(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="sample"))
        auto_queue = AutoQueue(self.context, persist, self.controller)

        downloading_root = ModelFile("sample", True)
        downloading_root.remote_size = 200
        downloading_root.local_size = 100
        downloading_root.state = ModelFile.State.DOWNLOADING
        downloading_subtree = ModelFile("subtree-c", True)
        downloading_subtree.remote_size = 100
        downloading_leaf = ModelFile("stable-leaf", False)
        downloading_leaf.remote_size = 100
        downloading_leaf.local_size = 50
        downloading_subtree.add_child(downloading_leaf)
        downloading_root.add_child(downloading_subtree)

        partial_root = ModelFile("sample", True)
        partial_root.remote_size = 200
        partial_root.local_size = 150
        partial_root.state = ModelFile.State.DEFAULT
        partial_subtree = ModelFile("subtree-c", True)
        partial_subtree.remote_size = 100
        partial_leaf = ModelFile("stable-leaf", False)
        partial_leaf.remote_size = 100
        partial_leaf.local_size = 100
        partial_subtree.add_child(partial_leaf)
        partial_root.add_child(partial_subtree)
        self.controller.is_owned_incomplete_transfer.return_value = True

        self.model_listener.file_updated(downloading_root, partial_root)
        auto_queue.process()
        self.assertEqual(0, self.controller.queue_command.call_count)

        # Repeated delivery of an unchanged completion result must not create
        # a command while the same pending lineage is being reconciled.
        self.model_listener.file_updated(partial_root, partial_root)
        auto_queue.process()
        self.assertEqual(0, self.controller.queue_command.call_count)

    def test_owned_reconciliation_keeps_duplicate_path_pair_identities_isolated(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="sample"))
        auto_queue = AutoQueue(self.context, persist, self.controller)

        active_a = ModelFile("sample", True)
        active_a.path_pair_id = "pair-a"
        active_a.remote_size = 100
        active_a.state = ModelFile.State.DOWNLOADING
        grown_a = ModelFile("sample", True)
        grown_a.path_pair_id = "pair-a"
        grown_a.remote_size = 200
        grown_a.state = ModelFile.State.DOWNLOADING

        active_b = ModelFile("sample", True)
        active_b.path_pair_id = "pair-b"
        active_b.remote_size = 100
        active_b.state = ModelFile.State.DOWNLOADING
        grown_b = ModelFile("sample", True)
        grown_b.path_pair_id = "pair-b"
        grown_b.remote_size = 200
        grown_b.state = ModelFile.State.DOWNLOADING

        partial_a = ModelFile("sample", True)
        partial_a.path_pair_id = "pair-a"
        partial_a.remote_size = 200
        partial_a.local_size = 50
        partial_a.state = ModelFile.State.DEFAULT
        partial_b = ModelFile("sample", True)
        partial_b.path_pair_id = "pair-b"
        partial_b.remote_size = 200
        partial_b.local_size = 50
        partial_b.state = ModelFile.State.DEFAULT
        self.controller.is_owned_incomplete_transfer.side_effect = (
            lambda file: file.file_id == partial_a.file_id
        )

        self.model_listener.file_updated(active_a, grown_a)
        self.model_listener.file_updated(active_b, grown_b)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

        self.model_listener.file_updated(grown_a, partial_a)
        self.model_listener.file_updated(grown_b, partial_b)
        auto_queue.process()

        self.controller.queue_command.assert_called_once_with(unittest.mock.ANY)
        command = self.controller.queue_command.call_args[0][0]
        self.assertEqual(partial_a.file_id, command.filename)
        self.assertEqual([], auto_queue._AutoQueue__model_listener.modified_files)

    def test_stopped_owned_incomplete_directory_is_not_requeued(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="sample"))
        auto_queue = AutoQueue(self.context, persist, self.controller)

        running_root = ModelFile("sample", True)
        running_root.remote_size = 200
        running_root.local_size = 100
        running_root.state = ModelFile.State.DOWNLOADING
        grown_root = ModelFile("sample", True)
        grown_root.remote_size = 300
        grown_root.local_size = 100
        grown_root.state = ModelFile.State.DOWNLOADING
        partial_root = ModelFile("sample", True)
        partial_root.remote_size = 300
        partial_root.local_size = 100
        partial_root.state = ModelFile.State.DEFAULT
        self.controller.is_owned_incomplete_transfer.return_value = True
        self.controller.is_file_stopped.return_value = False

        self.model_listener.file_updated(running_root, grown_root)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()
        self.assertEqual(1, len(auto_queue._AutoQueue__model_listener.modified_files))

        self.controller.is_file_stopped.return_value = True
        self.model_listener.file_updated(grown_root, partial_root)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()
        self.assertEqual([], auto_queue._AutoQueue__model_listener.modified_files)

    def test_arbitrary_partial_directory_is_not_requeued(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="sample"))
        auto_queue = AutoQueue(self.context, persist, self.controller)

        old_root = ModelFile("sample", True)
        old_root.remote_size = 200
        old_root.local_size = 50
        new_root = ModelFile("sample", True)
        new_root.remote_size = 300
        new_root.local_size = 50
        self.model_listener.file_updated(old_root, new_root)
        auto_queue.process()

        self.controller.queue_command.assert_not_called()

    def test_duplicate_names_from_different_path_pairs_are_queued_separately(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="Release"))
        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)

        file_one = ModelFile("Release", True)
        file_one.remote_size = 100
        file_one.path_pair_id = "tv"

        file_two = ModelFile("Release", True)
        file_two.remote_size = 100
        file_two.path_pair_id = "movies"

        self.model_listener.file_added(file_one)
        self.model_listener.file_added(file_two)
        auto_queue.process()

        calls = self.controller.queue_command.call_args_list
        self.assertEqual(2, len(calls))
        commands = [calls[i][0][0] for i in range(2)]
        self.assertEqual(set([Controller.Command.Action.QUEUE] * 2), {c.action for c in commands})
        self.assertEqual({file_one.file_id, file_two.file_id}, {c.filename for c in commands})

    def test_remote_first_candidate_waits_for_reconciliation_and_uses_current_model(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="Release"))
        pair = PathPair(id="movies", name="Movies", remote_path="/remote", local_path="/local")
        self._set_enabled_path_pairs(pair)
        self.controller.is_path_pair_reconciled.side_effect = lambda pair_id: False
        auto_queue = AutoQueue(self.context, persist, self.controller)

        remote_first = ModelFile("Release", True)
        remote_first.path_pair_id = pair.id
        remote_first.remote_size = 100
        self.model_listener.file_added(remote_first)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

        complete = ModelFile("Release", True)
        complete.path_pair_id = pair.id
        complete.remote_size = 100
        complete.local_size = 100
        complete.state = ModelFile.State.DOWNLOADED
        self.initial_model = [complete]
        self.controller.is_path_pair_reconciled.side_effect = lambda pair_id: True
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

    def test_remote_only_candidate_queues_after_reconciliation(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="Release"))
        pair = PathPair(id="movies", name="Movies", remote_path="/remote", local_path="/local")
        self._set_enabled_path_pairs(pair)
        self.controller.is_path_pair_reconciled.side_effect = lambda pair_id: False
        auto_queue = AutoQueue(self.context, persist, self.controller)

        remote_only = ModelFile("Release", True)
        remote_only.path_pair_id = pair.id
        remote_only.remote_size = 100
        self.initial_model = [remote_only]
        self.model_listener.file_added(remote_only)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

        self.controller.is_path_pair_reconciled.side_effect = lambda pair_id: True
        auto_queue.process()
        self.controller.queue_command.assert_called_once_with(unittest.mock.ANY)

    def test_removed_before_reconciliation_never_queues_or_extracts(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="Release"))
        pair = PathPair(id="movies", name="Movies", remote_path="/remote", local_path="/local")
        self._set_enabled_path_pairs(pair)
        self.controller.is_path_pair_reconciled.side_effect = lambda pair_id: False
        auto_queue = AutoQueue(self.context, persist, self.controller)

        stale = ModelFile("Release", False)
        stale.path_pair_id = pair.id
        stale.remote_size = 100
        stale.local_size = 100
        stale.state = ModelFile.State.DOWNLOADED
        self.model_listener.file_added(stale)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

        self.initial_model = []
        self._include_listener_events_in_model = False
        self.controller.is_path_pair_reconciled.side_effect = lambda pair_id: True
        auto_queue.process()
        self.controller.queue_command.assert_not_called()
        self.assertEqual([], self.model_listener.new_files)

    def test_remote_first_completion_never_replays_as_remote_delete(self):
        persist = AutoQueuePersist()
        self.context.config.autoqueue.patterns_only = False
        self.context.config.autoqueue.auto_delete_remote = True
        pair = PathPair(id="movies", name="Movies", remote_path="/remote", local_path="/local")
        self._set_enabled_path_pairs(pair)
        self.controller.is_path_pair_reconciled.side_effect = lambda pair_id: False
        auto_queue = AutoQueue(self.context, persist, self.controller)

        old_file = ModelFile("Release", False)
        old_file.path_pair_id = pair.id
        old_file.remote_size = 100
        old_file.local_size = 100
        old_file.state = ModelFile.State.DEFAULT
        completed = ModelFile("Release", False)
        completed.path_pair_id = pair.id
        completed.remote_size = 100
        completed.local_size = 100
        completed.state = ModelFile.State.DOWNLOADED
        self.initial_model = [completed]
        self.model_listener.file_updated(old_file, completed)

        auto_queue.process()
        self.controller.queue_command.assert_not_called()
        self.controller.is_path_pair_reconciled.side_effect = lambda pair_id: True
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

    def test_remote_delete_follows_later_authoritative_transfer_completion(self):
        persist = AutoQueuePersist()
        self.context.config.autoqueue.patterns_only = False
        self.context.config.autoqueue.auto_delete_remote = True
        pair = PathPair(id="movies", name="Movies", remote_path="/remote", local_path="/local")
        self._set_enabled_path_pairs(pair)
        self.controller.is_path_pair_reconciled.side_effect = lambda pair_id: True
        self.controller.remote_delete_lifecycle_token.return_value = (3, 7)
        auto_queue = AutoQueue(self.context, persist, self.controller)
        old_file = ModelFile("Release", False)
        old_file.path_pair_id = pair.id
        old_file.remote_size = 100
        old_file.state = ModelFile.State.DOWNLOADING
        completed = ModelFile("Release", False)
        completed.path_pair_id = pair.id
        completed.remote_size = 100
        completed.local_size = 100
        completed.state = ModelFile.State.DOWNLOADED
        self.initial_model = [completed]
        self.model_listener.file_updated(old_file, completed)
        auto_queue.process()
        command = self.controller.queue_command.call_args.args[0]
        self.assertEqual(Controller.Command.Action.DELETE_REMOTE, command.action)
        self.assertEqual((3, 7), command.lifecycle_token)

    def test_remote_delete_respects_pair_auto_queue_opt_out(self):
        persist = AutoQueuePersist()
        self.context.config.autoqueue.patterns_only = False
        self.context.config.autoqueue.auto_delete_remote = True
        pair = PathPair(
            id="movies", name="Movies", remote_path="/remote", local_path="/local", auto_queue=False,
        )
        self._set_enabled_path_pairs(pair)
        self.controller.is_path_pair_reconciled.side_effect = lambda pair_id: True
        auto_queue = AutoQueue(self.context, persist, self.controller)

        old_file = ModelFile("Release", False)
        old_file.path_pair_id = pair.id
        old_file.remote_size = 100
        old_file.local_size = 100
        old_file.state = ModelFile.State.DEFAULT
        completed = ModelFile("Release", False)
        completed.path_pair_id = pair.id
        completed.remote_size = 100
        completed.local_size = 100
        completed.state = ModelFile.State.DOWNLOADED
        self.initial_model = [completed]
        self.model_listener.file_updated(old_file, completed)

        auto_queue.process()
        self.controller.queue_command.assert_not_called()

    def test_explicitly_stopped_file_is_not_auto_queued(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="Release"))
        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)

        stopped_file = ModelFile("Release", True)
        stopped_file.remote_size = 100
        stopped_file.path_pair_id = "tv"

        queued_file = ModelFile("Release", True)
        queued_file.remote_size = 100
        queued_file.path_pair_id = "movies"

        self.controller.is_file_stopped.side_effect = lambda file_id: file_id == stopped_file.file_id

        self.model_listener.file_added(stopped_file)
        self.model_listener.file_added(queued_file)
        auto_queue.process()

        self.controller.queue_command.assert_called_once_with(unittest.mock.ANY)
        command = self.controller.queue_command.call_args[0][0]
        self.assertEqual(Controller.Command.Action.QUEUE, command.action)
        self.assertEqual(queued_file.file_id, command.filename)

    def test_new_matching_pattern_queues_existing_files(self):
        persist = AutoQueuePersist()

        file_one = ModelFile("File.One", True)
        file_one.remote_size = 100
        file_two = ModelFile("File.Two", True)
        file_two.remote_size = 200
        file_three = ModelFile("File.Three", True)
        file_three.remote_size = 300
        file_four = ModelFile("File.Four", True)
        file_four.remote_size = 400
        file_five = ModelFile("File.Five", True)
        file_five.remote_size = 500

        self.initial_model = [file_one, file_two, file_three, file_four, file_five]

        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)

        auto_queue.process()
        self.controller.queue_command.assert_not_called()

        persist.add_pattern(AutoQueuePattern(pattern="File.One"))
        auto_queue.process()
        self.controller.queue_command.assert_called_once_with(unittest.mock.ANY)
        command = self.controller.queue_command.call_args[0][0]
        self.assertEqual(Controller.Command.Action.QUEUE, command.action)
        self.assertEqual("File.One", command.filename)
        self.controller.queue_command.reset_mock()

        persist.add_pattern(AutoQueuePattern(pattern="File.Two"))
        auto_queue.process()
        self.controller.queue_command.assert_called_once_with(unittest.mock.ANY)
        command = self.controller.queue_command.call_args[0][0]
        self.assertEqual(Controller.Command.Action.QUEUE, command.action)
        self.assertEqual("File.Two", command.filename)
        self.controller.queue_command.reset_mock()

        persist.add_pattern(AutoQueuePattern(pattern="File.Three"))
        auto_queue.process()
        self.controller.queue_command.assert_called_once_with(unittest.mock.ANY)
        command = self.controller.queue_command.call_args[0][0]
        self.assertEqual(Controller.Command.Action.QUEUE, command.action)
        self.assertEqual("File.Three", command.filename)
        self.controller.queue_command.reset_mock()

        auto_queue.process()
        self.controller.queue_command.assert_not_called()

    def test_new_matching_pattern_doesnt_queue_local_file(self):
        persist = AutoQueuePersist()

        file_one = ModelFile("File.One", True)
        file_one.local_size = 100

        self.initial_model = [file_one]

        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)

        auto_queue.process()
        self.controller.queue_command.assert_not_called()

        persist.add_pattern(AutoQueuePattern(pattern="File.One"))
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

    def test_removed_pattern_doesnt_queue_new_file(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="One"))
        persist.add_pattern(AutoQueuePattern(pattern="Two"))
        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)

        file_one = ModelFile("File.One", True)
        file_one.remote_size = 100
        self.model_listener.file_added(file_one)
        auto_queue.process()
        command = self.controller.queue_command.call_args[0][0]
        self.assertEqual(Controller.Command.Action.QUEUE, command.action)
        self.assertEqual("File.One", command.filename)
        self.controller.queue_command.reset_mock()

        persist.remove_pattern(AutoQueuePattern(pattern="Two"))

        file_two = ModelFile("File.Two", True)
        file_two.remote_size = 100
        self.model_listener.file_added(file_two)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

    def test_adding_then_removing_pattern_doesnt_queue_existing_file(self):
        persist = AutoQueuePersist()

        file_one = ModelFile("File.One", True)
        file_one.remote_size = 100
        file_two = ModelFile("File.Two", True)
        file_two.remote_size = 200
        file_three = ModelFile("File.Three", True)
        file_three.remote_size = 300
        file_four = ModelFile("File.Four", True)
        file_four.remote_size = 400
        file_five = ModelFile("File.Five", True)
        file_five.remote_size = 500

        self.initial_model = [file_one, file_two, file_three, file_four, file_five]

        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)

        auto_queue.process()
        self.controller.queue_command.assert_not_called()

        persist.add_pattern(AutoQueuePattern(pattern="File.One"))
        persist.remove_pattern(AutoQueuePattern(pattern="File.One"))
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

    def test_downloaded_file_with_changed_remote_size_is_not_auto_queued(self):
        # Disable auto-extract
        self.context.config.autoqueue.auto_extract = False

        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="File.One"))
        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)
        file_one = ModelFile("File.One", True)
        file_one.remote_size = 100
        file_one.local_size = 100
        file_one.state = ModelFile.State.DOWNLOADED
        self.model_listener.file_added(file_one)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

        file_one_updated = ModelFile("File.One", True)
        file_one_updated.remote_size = 200
        file_one_updated.local_size = 100
        file_one_updated.state = ModelFile.State.DEFAULT
        self.model_listener.file_updated(file_one, file_one_updated)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

    def test_no_files_are_queued_when_disabled(self):
        self.context.config.autoqueue.enabled = False

        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="File.One"))
        persist.add_pattern(AutoQueuePattern(pattern="File.Two"))
        persist.add_pattern(AutoQueuePattern(pattern="File.Three"))

        file_one = ModelFile("File.One", True)
        file_one.remote_size = 100
        file_two = ModelFile("File.Two", True)
        file_two.remote_size = 200
        file_three = ModelFile("File.Three", True)
        file_three.remote_size = 300
        file_four = ModelFile("File.Four", True)
        file_four.remote_size = 400
        file_five = ModelFile("File.Five", True)
        file_five.remote_size = 500

        self.initial_model = [file_one, file_two, file_three, file_four, file_five]

        # First with patterns_only ON
        self.context.config.autoqueue.patterns_only = True
        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

    def test_path_pair_auto_queue_overrides_global_autoqueue_setting(self):
        self.context.config.autoqueue.enabled = False
        movies_pair = PathPair(
            id="movies",
            name="Movies",
            remote_path="/remote/movies",
            local_path="/downloads/movies",
            enabled=True,
            auto_queue=True,
        )
        tv_pair = PathPair(
            id="tv",
            name="TV",
            remote_path="/remote/tv",
            local_path="/downloads/tv",
            enabled=True,
            auto_queue=False,
        )
        self._set_enabled_path_pairs(movies_pair, tv_pair)

        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="Release"))
        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)

        movie_file = ModelFile("Release", True)
        movie_file.remote_size = 100
        movie_file.path_pair_id = movies_pair.id

        tv_file = ModelFile("Release", True)
        tv_file.remote_size = 100
        tv_file.path_pair_id = tv_pair.id

        unpaired_file = ModelFile("Release", True)
        unpaired_file.remote_size = 100
        unpaired_file.path_pair_id = None

        self.model_listener.file_added(movie_file)
        self.model_listener.file_added(tv_file)
        self.model_listener.file_added(unpaired_file)
        auto_queue.process()

        calls = self.controller.queue_command.call_args_list
        self.assertEqual(1, len(calls))
        command = calls[0][0][0]
        self.assertEqual(Controller.Command.Action.QUEUE, command.action)
        self.assertEqual(movie_file.file_id, command.filename)

    def test_path_pair_auto_queue_respects_pair_level_opt_out(self):
        self.context.config.autoqueue.enabled = True
        movies_pair = PathPair(
            id="movies",
            name="Movies",
            remote_path="/remote/movies",
            local_path="/downloads/movies",
            enabled=True,
            auto_queue=False,
        )
        tv_pair = PathPair(
            id="tv",
            name="TV",
            remote_path="/remote/tv",
            local_path="/downloads/tv",
            enabled=True,
            auto_queue=False,
        )
        self._set_enabled_path_pairs(movies_pair, tv_pair)

        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="Release"))
        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)

        movie_file = ModelFile("Release", True)
        movie_file.remote_size = 100
        movie_file.path_pair_id = movies_pair.id

        tv_file = ModelFile("Release", True)
        tv_file.remote_size = 100
        tv_file.path_pair_id = tv_pair.id

        self.model_listener.file_added(movie_file)
        self.model_listener.file_added(tv_file)
        auto_queue.process()

        self.controller.queue_command.assert_not_called()

        # Second with patterns_only OFF
        self.context.config.autoqueue.patterns_only = False
        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

    def test_inactive_buffers_are_dropped_before_path_pair_enablement(self):
        self.context.config.autoqueue.enabled = False
        self.context.config.autoqueue.patterns_only = True
        path_pair_manager = self._set_enabled_path_pairs()
        path_pair_manager.get_enabled_pairs.return_value = []

        persist = AutoQueuePersist()
        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)

        stale_file = ModelFile("Release.Old", True)
        stale_file.remote_size = 100
        stale_file.path_pair_id = "movies"
        self.model_listener.file_added(stale_file)

        persist.add_pattern(AutoQueuePattern(pattern="Release"))
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

        active_pair = PathPair(
            id="movies",
            name="Movies",
            remote_path="/remote/movies",
            local_path="/downloads/movies",
            enabled=True,
            auto_queue=True,
        )
        path_pair_manager.get_enabled_pairs.return_value = [active_pair]

        new_file = ModelFile("Release.New", True)
        new_file.remote_size = 200
        new_file.path_pair_id = active_pair.id
        self.model_listener.file_added(new_file)
        auto_queue.process()

        calls = self.controller.queue_command.call_args_list
        self.assertEqual(1, len(calls))
        command = calls[0][0][0]
        self.assertEqual(Controller.Command.Action.QUEUE, command.action)
        self.assertEqual(new_file.file_id, command.filename)

    def test_all_files_are_queued_when_patterns_only_disabled(self):
        self.context.config.autoqueue.patterns_only = False

        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="File.One"))
        persist.add_pattern(AutoQueuePattern(pattern="File.Two"))
        persist.add_pattern(AutoQueuePattern(pattern="File.Three"))

        file_one = ModelFile("File.One", True)
        file_one.remote_size = 100
        file_two = ModelFile("File.Two", True)
        file_two.remote_size = 200
        file_three = ModelFile("File.Three", True)
        file_three.remote_size = 300
        file_four = ModelFile("File.Four", True)
        file_four.remote_size = 400
        file_five = ModelFile("File.Five", True)
        file_five.remote_size = 500

        self.initial_model = [file_one, file_two, file_three, file_four, file_five]

        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)
        auto_queue.process()
        calls = self.controller.queue_command.call_args_list
        self.assertEqual(5, len(calls))
        commands = [calls[i][0][0] for i in range(5)]
        self.assertEqual(set([Controller.Command.Action.QUEUE]*5), {c.action for c in commands})
        self.assertEqual({"File.One", "File.Two", "File.Three", "File.Four", "File.Five"},
                         {c.filename for c in commands})

    def test_all_files_are_queued_when_patterns_only_disabled_and_no_patterns_exist(self):
        self.context.config.autoqueue.patterns_only = False

        persist = AutoQueuePersist()

        file_one = ModelFile("File.One", True)
        file_one.remote_size = 100
        file_two = ModelFile("File.Two", True)
        file_two.remote_size = 200
        file_three = ModelFile("File.Three", True)
        file_three.remote_size = 300
        file_four = ModelFile("File.Four", True)
        file_four.remote_size = 400
        file_five = ModelFile("File.Five", True)
        file_five.remote_size = 500

        self.initial_model = [file_one, file_two, file_three, file_four, file_five]

        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)
        auto_queue.process()
        calls = self.controller.queue_command.call_args_list
        self.assertEqual(5, len(calls))
        commands = [calls[i][0][0] for i in range(5)]
        self.assertEqual(set([Controller.Command.Action.QUEUE]*5), {c.action for c in commands})
        self.assertEqual({"File.One", "File.Two", "File.Three", "File.Four", "File.Five"},
                         {c.filename for c in commands})

    def test_matching_new_files_are_extracted(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="File.One"))
        persist.add_pattern(AutoQueuePattern(pattern="File.Two"))
        persist.add_pattern(AutoQueuePattern(pattern="File.Three"))

        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)

        file_one = ModelFile("File.One", True)
        file_one.state = ModelFile.State.DOWNLOADED
        file_one.local_size = 100
        file_one.is_extractable = True
        file_two = ModelFile("File.Two", True)
        file_two.state = ModelFile.State.DOWNLOADED
        file_two.local_size = 200
        file_two.is_extractable = True
        file_three = ModelFile("File.Three", True)
        file_three.state = ModelFile.State.DOWNLOADED
        file_three.local_size = 300
        file_three.is_extractable = True

        self.model_listener.file_added(file_one)
        auto_queue.process()
        command = self.controller.queue_command.call_args[0][0]
        self.assertEqual(Controller.Command.Action.EXTRACT, command.action)
        self.assertEqual("File.One", command.filename)

        self.model_listener.file_added(file_two)
        auto_queue.process()
        command = self.controller.queue_command.call_args[0][0]
        self.assertEqual(Controller.Command.Action.EXTRACT, command.action)
        self.assertEqual("File.Two", command.filename)

        self.model_listener.file_added(file_three)
        auto_queue.process()
        command = self.controller.queue_command.call_args[0][0]
        self.assertEqual(Controller.Command.Action.EXTRACT, command.action)
        self.assertEqual("File.Three", command.filename)

        # All at once
        self.model_listener.file_added(file_one)
        self.model_listener.file_added(file_two)
        self.model_listener.file_added(file_three)
        auto_queue.process()
        calls = self.controller.queue_command.call_args_list[-3:]
        commands = [calls[i][0][0] for i in range(3)]
        self.assertEqual(set([Controller.Command.Action.EXTRACT]*3), {c.action for c in commands})
        self.assertEqual({"File.One", "File.Two", "File.Three"}, {c.filename for c in commands})

    def test_matching_initial_files_are_extracted(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="File.One"))
        persist.add_pattern(AutoQueuePattern(pattern="File.Two"))
        persist.add_pattern(AutoQueuePattern(pattern="File.Three"))

        file_one = ModelFile("File.One", True)
        file_one.state = ModelFile.State.DOWNLOADED
        file_one.local_size = 100
        file_one.is_extractable = True
        file_two = ModelFile("File.Two", True)
        file_two.state = ModelFile.State.DOWNLOADED
        file_two.local_size = 200
        file_two.is_extractable = True
        file_three = ModelFile("File.Three", True)
        file_three.state = ModelFile.State.DOWNLOADED
        file_three.local_size = 300
        file_three.is_extractable = True
        file_four = ModelFile("File.Four", True)
        file_four.state = ModelFile.State.DOWNLOADED
        file_four.local_size = 400
        file_four.is_extractable = True
        file_five = ModelFile("File.Five", True)
        file_five.state = ModelFile.State.DOWNLOADED
        file_five.local_size = 500
        file_five.is_extractable = True

        self.initial_model = [file_one, file_two, file_three, file_four, file_five]

        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)

        auto_queue.process()

        calls = self.controller.queue_command.call_args_list
        self.assertEqual(3, len(calls))
        commands = [calls[i][0][0] for i in range(3)]
        self.assertEqual(set([Controller.Command.Action.EXTRACT]*3), {c.action for c in commands})
        self.assertEqual({"File.One", "File.Two", "File.Three"}, {c.filename for c in commands})

    def test_downloaded_extractable_files_are_extracted_before_remote_deletion(self):
        self.context.config.autoqueue.auto_delete_remote = True

        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="archive.zip"))

        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)

        file_one = ModelFile("archive.zip", False)
        file_one.state = ModelFile.State.DOWNLOADED
        file_one.local_size = 100
        file_one.remote_size = 100
        file_one.is_extractable = True

        self.model_listener.file_added(file_one)
        auto_queue.process()

        calls = self.controller.queue_command.call_args_list
        self.assertEqual(1, len(calls))
        command = calls[0][0][0]
        self.assertEqual(Controller.Command.Action.EXTRACT, command.action)
        self.assertEqual("archive.zip", command.filename)

    def test_extracted_completion_transition_deletes_remote_when_enabled(self):
        self.context.config.autoqueue.auto_delete_remote = True

        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="archive.zip"))

        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)

        old_file = ModelFile("archive.zip", False)
        old_file.state = ModelFile.State.EXTRACTING
        old_file.local_size = 100
        old_file.remote_size = 100
        old_file.is_extractable = True

        new_file = ModelFile("archive.zip", False)
        new_file.state = ModelFile.State.EXTRACTED
        new_file.local_size = 100
        new_file.remote_size = 100
        new_file.is_extractable = True

        self.model_listener.file_updated(old_file, new_file)
        auto_queue.process()

        self.controller.queue_command.assert_called_once_with(unittest.mock.ANY)
        command = self.controller.queue_command.call_args[0][0]
        self.assertEqual(Controller.Command.Action.DELETE_REMOTE, command.action)
        self.assertEqual("archive.zip", command.filename)

    def test_marker_style_downloaded_to_extracted_transition_does_not_delete_remote(self):
        self.context.config.autoqueue.auto_delete_remote = True

        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="archive.zip"))

        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)

        old_file = ModelFile("archive.zip", False)
        old_file.state = ModelFile.State.DOWNLOADED
        old_file.local_size = 100
        old_file.remote_size = 100
        old_file.is_extractable = True

        new_file = ModelFile("archive.zip", False)
        new_file.state = ModelFile.State.EXTRACTED
        new_file.local_size = 100
        new_file.remote_size = 100
        new_file.is_extractable = True

        self.model_listener.file_updated(old_file, new_file)
        auto_queue.process()

        self.controller.queue_command.assert_not_called()

    def test_non_extract_download_completion_deletes_remote_when_enabled(self):
        self.context.config.autoqueue.auto_delete_remote = True

        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="archive.zip"))

        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)

        old_file = ModelFile("archive.zip", False)
        old_file.state = ModelFile.State.DEFAULT
        old_file.remote_size = None

        new_file = ModelFile("archive.zip", False)
        new_file.state = ModelFile.State.DOWNLOADED
        new_file.local_size = 100
        new_file.remote_size = 100
        new_file.is_extractable = False

        self.model_listener.file_updated(old_file, new_file)
        auto_queue.process()

        self.controller.queue_command.assert_called_once_with(unittest.mock.ANY)
        command = self.controller.queue_command.call_args[0][0]
        self.assertEqual(Controller.Command.Action.DELETE_REMOTE, command.action)
        self.assertEqual("archive.zip", command.filename)

    def test_disabled_auto_delete_does_not_queue_remote_delete(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="archive.zip"))

        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)

        old_file = ModelFile("archive.zip", False)
        old_file.state = ModelFile.State.DEFAULT

        new_file = ModelFile("archive.zip", False)
        new_file.state = ModelFile.State.DOWNLOADED
        new_file.local_size = 100
        new_file.remote_size = 100
        new_file.is_extractable = False

        self.model_listener.file_updated(old_file, new_file)
        auto_queue.process()

        self.controller.queue_command.assert_not_called()

    def test_remote_size_none_suppresses_remote_delete(self):
        self.context.config.autoqueue.auto_delete_remote = True

        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="archive.zip"))

        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)

        old_file = ModelFile("archive.zip", False)
        old_file.state = ModelFile.State.DEFAULT

        new_file = ModelFile("archive.zip", False)
        new_file.state = ModelFile.State.DOWNLOADED
        new_file.local_size = 100
        new_file.remote_size = None
        new_file.is_extractable = False

        self.model_listener.file_updated(old_file, new_file)
        auto_queue.process()

        self.controller.queue_command.assert_not_called()

    def test_empty_remote_directory_suppresses_auto_delete_but_zero_byte_file_deletes(self):
        self.context.config.autoqueue.auto_delete_remote = True
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="archive"))
        auto_queue = AutoQueue(self.context, persist, self.controller)

        old_dir = ModelFile("archive-dir", True)
        old_dir.state = ModelFile.State.EXTRACTING
        old_dir.local_size = 0
        old_dir.remote_size = 0
        new_dir = ModelFile("archive-dir", True)
        new_dir.state = ModelFile.State.EXTRACTED
        new_dir.local_size = 0
        new_dir.remote_size = 0
        self.model_listener.file_updated(old_dir, new_dir)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

        old_file = ModelFile("archive-zero", False)
        old_file.state = ModelFile.State.EXTRACTING
        old_file.local_size = 0
        old_file.remote_size = 0
        new_file = ModelFile("archive-zero", False)
        new_file.state = ModelFile.State.EXTRACTED
        new_file.local_size = 0
        new_file.remote_size = 0
        self.model_listener.file_updated(old_file, new_file)
        auto_queue.process()

        self.controller.queue_command.assert_called_once_with(unittest.mock.ANY)
        command = self.controller.queue_command.call_args[0][0]
        self.assertEqual(Controller.Command.Action.DELETE_REMOTE, command.action)
        self.assertEqual("archive-zero", command.filename)

    def test_initial_completed_model_files_do_not_auto_delete_remote(self):
        self.context.config.autoqueue.auto_delete_remote = True

        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="archive.zip"))

        file_one = ModelFile("archive.zip", False)
        file_one.state = ModelFile.State.EXTRACTED
        file_one.local_size = 100
        file_one.remote_size = 100
        file_one.is_extractable = True
        self.initial_model = [file_one]

        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)

        auto_queue.process()

        self.controller.queue_command.assert_not_called()

    def test_new_pattern_backfilled_completed_file_does_not_auto_delete_remote(self):
        self.context.config.autoqueue.auto_delete_remote = True
        self.context.config.autoqueue.patterns_only = True

        persist = AutoQueuePersist()

        file_one = ModelFile("archive.zip", False)
        file_one.state = ModelFile.State.EXTRACTED
        file_one.local_size = 100
        file_one.remote_size = 100
        file_one.is_extractable = True
        self.initial_model = [file_one]

        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)

        persist.add_pattern(AutoQueuePattern(pattern="archive.zip"))

        auto_queue.process()

        self.controller.queue_command.assert_not_called()

    def test_auto_extract_trace_logs_queued_decision_for_selected_file(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="archive.zip"))

        file_one = ModelFile("archive.zip", False)
        file_one.state = ModelFile.State.DOWNLOADED
        file_one.local_size = 100
        file_one.is_extractable = True
        self.initial_model = [file_one]

        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)
        auto_queue._AutoQueue__target_archive_trace_file_id = file_one.file_id
        trace_logger = auto_queue._AutoQueue__target_archive_trace_logger

        with patch.object(trace_logger, "info") as trace_info:
            auto_queue.process()

        self.assertEqual(1, trace_info.call_count)
        payload = json.loads(trace_info.call_args[0][1])
        self.assertEqual("auto_extract_decision", payload["event"])
        self.assertEqual("queued", payload["decision"])
        self.assertEqual(file_one.file_id, payload["file"]["file_id"])
        self.assertEqual("archive.zip", payload["file"]["name"])

    def test_auto_extract_trace_logs_null_pattern_for_selected_candidate(self):
        self.context.config.autoqueue.patterns_only = False

        persist = AutoQueuePersist()

        file_one = ModelFile("archive.zip", False)
        file_one.state = ModelFile.State.DOWNLOADED
        file_one.local_size = 100
        file_one.is_extractable = True
        self.initial_model = [file_one]

        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)
        auto_queue._AutoQueue__target_archive_trace_file_id = file_one.file_id
        trace_logger = auto_queue._AutoQueue__target_archive_trace_logger

        with patch.object(trace_logger, "info") as trace_info:
            auto_queue.process()

        self.controller.queue_command.assert_called_once_with(unittest.mock.ANY)
        self.assertEqual(1, trace_info.call_count)
        payload = json.loads(trace_info.call_args[0][1])
        self.assertEqual("auto_extract_decision", payload["event"])
        self.assertEqual("queued", payload["decision"])
        self.assertIsNone(payload["pattern"])
        self.assertEqual(file_one.file_id, payload["file"]["file_id"])

    def test_patterns_only_auto_extract_does_not_clear_startup_new_file_marker(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="different-pattern"))

        file_one = ModelFile("archive.zip", False)
        file_one.state = ModelFile.State.DOWNLOADED
        file_one.local_size = 100
        file_one.is_extractable = True
        self.initial_model = [file_one]

        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)

        auto_queue.process()

        self.controller.queue_command.assert_not_called()
        self.controller.clear_extracted_marker.assert_not_called()

    def test_patterns_only_auto_extract_clears_stale_extracted_marker_for_modified_candidate(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="different-pattern"))

        old_file = ModelFile("archive.zip", False)
        old_file.state = ModelFile.State.DEFAULT
        old_file.local_size = 50
        old_file.is_extractable = True
        new_file = ModelFile("archive.zip", False)
        new_file.state = ModelFile.State.DOWNLOADED
        new_file.local_size = 100
        new_file.is_extractable = True
        self.initial_model = []

        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)
        self.model_listener.file_updated(old_file, new_file)

        auto_queue.process()

        self.controller.queue_command.assert_not_called()
        self.controller.clear_extracted_marker.assert_called_once_with(new_file)

    def test_new_matching_pattern_extracts_existing_files(self):
        persist = AutoQueuePersist()

        file_one = ModelFile("File.One", True)
        file_one.local_size = 100
        file_one.state = ModelFile.State.DOWNLOADED
        file_one.is_extractable = True
        file_two = ModelFile("File.Two", True)
        file_two.local_size = 200
        file_two.state = ModelFile.State.DOWNLOADED
        file_two.is_extractable = True
        file_three = ModelFile("File.Three", True)
        file_three.local_size = 300
        file_three.state = ModelFile.State.DOWNLOADED
        file_three.is_extractable = True
        file_four = ModelFile("File.Four", True)
        file_four.local_size = 400
        file_four.state = ModelFile.State.DOWNLOADED
        file_four.is_extractable = True
        file_five = ModelFile("File.Five", True)
        file_five.local_size = 500
        file_five.state = ModelFile.State.DOWNLOADED
        file_five.is_extractable = True

        self.initial_model = [file_one, file_two, file_three, file_four, file_five]

        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)

        auto_queue.process()
        self.controller.queue_command.assert_not_called()

        persist.add_pattern(AutoQueuePattern(pattern="File.One"))
        auto_queue.process()
        self.controller.queue_command.assert_called_once_with(unittest.mock.ANY)
        command = self.controller.queue_command.call_args[0][0]
        self.assertEqual(Controller.Command.Action.EXTRACT, command.action)
        self.assertEqual("File.One", command.filename)
        self.controller.queue_command.reset_mock()

        persist.add_pattern(AutoQueuePattern(pattern="File.Two"))
        auto_queue.process()
        self.controller.queue_command.assert_called_once_with(unittest.mock.ANY)
        command = self.controller.queue_command.call_args[0][0]
        self.assertEqual(Controller.Command.Action.EXTRACT, command.action)
        self.assertEqual("File.Two", command.filename)
        self.controller.queue_command.reset_mock()

        persist.add_pattern(AutoQueuePattern(pattern="File.Three"))
        auto_queue.process()
        self.controller.queue_command.assert_called_once_with(unittest.mock.ANY)
        command = self.controller.queue_command.call_args[0][0]
        self.assertEqual(Controller.Command.Action.EXTRACT, command.action)
        self.assertEqual("File.Three", command.filename)
        self.controller.queue_command.reset_mock()

        auto_queue.process()
        self.controller.queue_command.assert_not_called()

    def test_non_extractable_files_are_not_extracted(self):
        persist = AutoQueuePersist()

        file_one = ModelFile("File.One", True)
        file_one.local_size = 100
        file_one.state = ModelFile.State.DOWNLOADED
        file_one.is_extractable = True
        file_two = ModelFile("File.Two", True)
        file_two.local_size = 200
        file_two.state = ModelFile.State.DOWNLOADED
        file_two.is_extractable = False

        self.initial_model = [file_one, file_two]

        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)

        auto_queue.process()
        self.controller.queue_command.assert_not_called()

        persist.add_pattern(AutoQueuePattern(pattern="File.One"))
        auto_queue.process()
        self.controller.queue_command.assert_called_once_with(unittest.mock.ANY)
        command = self.controller.queue_command.call_args[0][0]
        self.assertEqual(Controller.Command.Action.EXTRACT, command.action)
        self.assertEqual("File.One", command.filename)
        self.controller.queue_command.reset_mock()

        persist.add_pattern(AutoQueuePattern(pattern="File.Two"))
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

    def test_no_files_are_extracted_when_disabled(self):
        self.context.config.autoqueue.enabled = False

        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="File.One"))
        persist.add_pattern(AutoQueuePattern(pattern="File.Two"))
        persist.add_pattern(AutoQueuePattern(pattern="File.Three"))

        file_one = ModelFile("File.One", True)
        file_one.local_size = 100
        file_one.state = ModelFile.State.DOWNLOADED
        file_two = ModelFile("File.Two", True)
        file_two.local_size = 200
        file_two.state = ModelFile.State.DOWNLOADED
        file_three = ModelFile("File.Three", True)
        file_three.local_size = 300
        file_three.state = ModelFile.State.DOWNLOADED
        file_four = ModelFile("File.Four", True)
        file_four.local_size = 400
        file_four.state = ModelFile.State.DOWNLOADED
        file_five = ModelFile("File.Five", True)
        file_five.local_size = 500
        file_five.state = ModelFile.State.DOWNLOADED

        self.initial_model = [file_one, file_two, file_three, file_four, file_five]

        # First with patterns_only ON
        self.context.config.autoqueue.patterns_only = True
        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

        # Second with patterns_only OFF
        self.context.config.autoqueue.patterns_only = False
        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

    def test_no_files_are_extracted_when_auto_extract_disabled(self):
        self.context.config.autoqueue.enabled = True
        self.context.config.autoqueue.auto_extract = False

        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="File.One"))
        persist.add_pattern(AutoQueuePattern(pattern="File.Two"))
        persist.add_pattern(AutoQueuePattern(pattern="File.Three"))

        file_one = ModelFile("File.One", True)
        file_one.local_size = 100
        file_one.state = ModelFile.State.DOWNLOADED
        file_two = ModelFile("File.Two", True)
        file_two.local_size = 200
        file_two.state = ModelFile.State.DOWNLOADED
        file_three = ModelFile("File.Three", True)
        file_three.local_size = 300
        file_three.state = ModelFile.State.DOWNLOADED
        file_four = ModelFile("File.Four", True)
        file_four.local_size = 400
        file_four.state = ModelFile.State.DOWNLOADED
        file_five = ModelFile("File.Five", True)
        file_five.local_size = 500
        file_five.state = ModelFile.State.DOWNLOADED

        self.initial_model = [file_one, file_two, file_three, file_four, file_five]

        # First with patterns_only ON
        self.context.config.autoqueue.patterns_only = True
        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

        # Second with patterns_only OFF
        self.context.config.autoqueue.patterns_only = False
        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

    def test_all_files_are_extracted_when_patterns_only_disabled(self):
        self.context.config.autoqueue.patterns_only = False

        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="File.One"))
        persist.add_pattern(AutoQueuePattern(pattern="File.Two"))
        persist.add_pattern(AutoQueuePattern(pattern="File.Three"))

        file_one = ModelFile("File.One", True)
        file_one.local_size = 100
        file_one.state = ModelFile.State.DOWNLOADED
        file_one.is_extractable = True
        file_two = ModelFile("File.Two", True)
        file_two.local_size = 200
        file_two.state = ModelFile.State.DOWNLOADED
        file_two.is_extractable = True
        file_three = ModelFile("File.Three", True)
        file_three.local_size = 300
        file_three.state = ModelFile.State.DOWNLOADED
        file_three.is_extractable = True
        file_four = ModelFile("File.Four", True)
        file_four.local_size = 400
        file_four.state = ModelFile.State.DOWNLOADED
        file_four.is_extractable = True
        file_five = ModelFile("File.Five", True)
        file_five.local_size = 500
        file_five.state = ModelFile.State.DOWNLOADED
        file_five.is_extractable = True

        self.initial_model = [file_one, file_two, file_three, file_four, file_five]

        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)
        auto_queue.process()
        calls = self.controller.queue_command.call_args_list
        self.assertEqual(5, len(calls))
        commands = [calls[i][0][0] for i in range(5)]
        self.assertEqual(set([Controller.Command.Action.EXTRACT]*5), {c.action for c in commands})
        self.assertEqual({"File.One", "File.Two", "File.Three", "File.Four", "File.Five"},
                         {c.filename for c in commands})

    def test_all_files_are_extracted_when_patterns_only_disabled_and_no_patterns_exist(self):
        self.context.config.autoqueue.patterns_only = False

        persist = AutoQueuePersist()

        file_one = ModelFile("File.One", True)
        file_one.local_size = 100
        file_one.state = ModelFile.State.DOWNLOADED
        file_one.is_extractable = True
        file_two = ModelFile("File.Two", True)
        file_two.local_size = 200
        file_two.state = ModelFile.State.DOWNLOADED
        file_two.is_extractable = True
        file_three = ModelFile("File.Three", True)
        file_three.local_size = 300
        file_three.state = ModelFile.State.DOWNLOADED
        file_three.is_extractable = True
        file_four = ModelFile("File.Four", True)
        file_four.local_size = 400
        file_four.state = ModelFile.State.DOWNLOADED
        file_four.is_extractable = True
        file_five = ModelFile("File.Five", True)
        file_five.local_size = 500
        file_five.state = ModelFile.State.DOWNLOADED
        file_five.is_extractable = True

        self.initial_model = [file_one, file_two, file_three, file_four, file_five]

        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)
        auto_queue.process()
        calls = self.controller.queue_command.call_args_list
        self.assertEqual(5, len(calls))
        commands = [calls[i][0][0] for i in range(5)]
        self.assertEqual(set([Controller.Command.Action.EXTRACT]*5), {c.action for c in commands})
        self.assertEqual({"File.One", "File.Two", "File.Three", "File.Four", "File.Five"},
                         {c.filename for c in commands})

    def test_file_is_extracted_after_finishing_download(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="File.One"))
        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)

        # File exists remotely and is auto-queued
        file_one = ModelFile("File.One", True)
        file_one.remote_size = 100
        file_one.is_extractable = True
        self.model_listener.file_added(file_one)
        auto_queue.process()
        self.controller.queue_command.assert_called_once_with(unittest.mock.ANY)
        command = self.controller.queue_command.call_args[0][0]
        self.assertEqual(Controller.Command.Action.QUEUE, command.action)
        self.assertEqual("File.One", command.filename)
        self.controller.queue_command.reset_mock()

        # File starts downloading
        file_one_new = ModelFile("File.One", True)
        file_one_new.remote_size = 100
        file_one_new.local_size = 50
        file_one_new.state = ModelFile.State.DOWNLOADING
        file_one_new.is_extractable = True
        self.model_listener.file_updated(file_one, file_one_new)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

        # File finishes downloading
        file_one = file_one_new
        file_one_new = ModelFile("File.One", True)
        file_one_new.remote_size = 100
        file_one_new.local_size = 100
        file_one_new.state = ModelFile.State.DOWNLOADED
        file_one_new.is_extractable = True
        self.model_listener.file_updated(file_one, file_one_new)
        auto_queue.process()
        self.controller.queue_command.assert_called_once_with(unittest.mock.ANY)
        command = self.controller.queue_command.call_args[0][0]
        self.assertEqual(Controller.Command.Action.EXTRACT, command.action)
        self.assertEqual("File.One", command.filename)

    def test_downloaded_file_is_NOT_re_extracted_after_modified(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="File.One"))
        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)

        # File is auto-extracted
        file_one = ModelFile("File.One", True)
        file_one.local_size = 100
        file_one.state = ModelFile.State.DOWNLOADED
        file_one.is_extractable = True
        self.model_listener.file_added(file_one)
        auto_queue.process()
        self.controller.queue_command.assert_called_once_with(unittest.mock.ANY)
        command = self.controller.queue_command.call_args[0][0]
        self.assertEqual(Controller.Command.Action.EXTRACT, command.action)
        self.assertEqual("File.One", command.filename)
        self.controller.queue_command.reset_mock()

        # File is modified
        file_one_new = ModelFile("File.One", True)
        file_one_new.local_size = 101
        file_one_new.state = ModelFile.State.DOWNLOADED
        file_one_new.is_extractable = True
        self.model_listener.file_updated(file_one, file_one_new)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

    def test_downloaded_file_is_NOT_re_extracted_after_failed_extraction(self):
        persist = AutoQueuePersist()
        persist.add_pattern(AutoQueuePattern(pattern="File.One"))
        # noinspection PyTypeChecker
        auto_queue = AutoQueue(self.context, persist, self.controller)

        # File is auto-extracted
        file_one = ModelFile("File.One", True)
        file_one.local_size = 100
        file_one.state = ModelFile.State.DOWNLOADED
        file_one.is_extractable = True
        self.model_listener.file_added(file_one)
        auto_queue.process()
        self.controller.queue_command.assert_called_once_with(unittest.mock.ANY)
        command = self.controller.queue_command.call_args[0][0]
        self.assertEqual(Controller.Command.Action.EXTRACT, command.action)
        self.assertEqual("File.One", command.filename)
        self.controller.queue_command.reset_mock()

        # File is extracting
        file_one_new = ModelFile("File.One", True)
        file_one_new.local_size = 101
        file_one_new.state = ModelFile.State.EXTRACTING
        file_one_new.is_extractable = True
        self.model_listener.file_updated(file_one, file_one_new)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()

        # Extraction fails and file goes back to DOWNLOADED
        file_one_newer = ModelFile("File.One", True)
        file_one_newer.local_size = 101
        file_one_newer.state = ModelFile.State.DOWNLOADED
        file_one_newer.is_extractable = True
        self.model_listener.file_updated(file_one_new, file_one_newer)
        auto_queue.process()
        self.controller.queue_command.assert_not_called()
